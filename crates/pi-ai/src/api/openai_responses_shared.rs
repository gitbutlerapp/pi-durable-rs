//! Port of packages/ai/src/api/openai-responses-shared.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The OpenAI SDK types are JSON: input items, tools and stream events are `serde_json::Value`s with the SDK's field
//!   names, built in upstream's key order. Stored text (`thinkingSignature`, `textSignature`, function call
//!   `arguments`) comes from `pi_js::stringify`, as `JSON.stringify` writes it.
//! - `processResponsesStream` mutates the `output` it borrows, as upstream mutates the object it is passed; events
//!   carry a clone of it as `partial`, which shares the streamed text and arguments with it (types.rs, `SharedText`
//!   and `ToolCallArguments`). The source stream yields `Result`s, so a transport error ends
//!   the processing as a throwing async iterator does. A wire field upstream reads from a missing `response` reads as
//!   absent instead of throwing a `TypeError`.
//! - The output slots are keyed by the `output_index` as JavaScript's `Map` compares it (an absent index is one key,
//!   `undefined`), and they name content blocks by their index in `output.content`, since Rust can't hold references
//!   into it. Unfinished tool calls are content indexes, in insertion order like upstream's `Set`.
//! - Errors are [`OpenAIResponsesError`]; `throw new Error(message)` is its `Error` variant with the same message.
//! - Upstream's object writes the keys it is given (`responseId`, `rawStopReason`, `errorMessage`, `diagnostics`) in
//!   the order they are first set. The output's `MessageJson` records each assignment and deletion with `set_key` and
//!   `delete_key`, so an output that started with a key order (read from JSON, or built with
//!   `MessageJson::with_keys`) writes upstream's order; one without writes declaration order (types.rs).
//! - Rust only: [`OpenAIResponsesStreamOptions::source_writes`] stands for a source stream that writes to `output`
//!   while yielding an event (Codex sets `endTurn`), since Rust can't lend `output` to the source and to this function.
//! - A custom tool call's arguments hold its input as a `SharedText` that grows by each delta, so a partial shares the
//!   input streamed so far instead of copying it, and streaming costs time and memory linear in its length, as
//!   upstream's assignment of the same string does.

use std::collections::{HashMap, HashSet};
use std::pin::pin;
use std::sync::Arc;

use futures::{Stream, StreamExt};
use indexmap::{IndexMap, IndexSet};
use serde_json::{Map, Value, json};

use crate::api::constrained_sampling::{
    ConstrainedSamplingError, GrammarToolInputJsonBuffer, UnsupportedStrictJsonSchemaError,
    append_grammar_tool_input_json_delta, close_grammar_tool_input_json, get_grammar_tool_input,
    get_json_schema_tool_parameters, resolve_grammar_constrained_sampling,
    resolve_json_schema_strict_sampling,
};
use crate::api::transform_messages::transform_messages;
use crate::models::calculate_cost;
use crate::types::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    ImageContent, JsonObject, Message, Model, ModelInputModality, OnProviderStreamEvent,
    ProviderError, SharedText, StopReason, SystemMessage, TextContent, TextOrImageContent,
    ThinkingContent, Tool, ToolCall, ToolCallArguments, TranscriptContext, Usage, UsageCost,
    UsageKeyOrder, UserMessageContent,
};
use crate::utils::diagnostics::{AssistantMessageDiagnostic, append_assistant_message_diagnostic};
use crate::utils::hash::short_hash;
use crate::utils::json_parse::{JsonSyntaxError, json_parse};
use crate::utils::sanitize_unicode::sanitize_surrogates;
use crate::utils::streaming_json::{
    SharedJson, SharedObject, SharedString, ToolCallArgumentsStream,
};
use crate::utils::text::{get_system_message_text, render_system_message_update};
use crate::utils::transcript::{
    TranscriptToolSupport, resolve_transcript, resolve_transcript_tools,
};

/// `ResponseInputItem`: one item of a Responses request's `input`.
pub type ResponseInputItem = Value;
/// `ResponseInput`.
pub type ResponseInput = Vec<ResponseInputItem>;
/// `Tool` of the OpenAI SDK: a tool as a Responses request declares it.
pub type OpenAITool = Value;
/// `ResponseStreamEvent`: one event of a Responses stream.
pub type ResponseStreamEvent = Value;
/// `ResponseCreateParamsStreaming["service_tier"]`.
pub type ServiceTier = String;

/// What this module throws.
#[derive(Debug, thiserror::Error)]
pub enum OpenAIResponsesError {
    #[error(transparent)]
    ConstrainedSampling(#[from] ConstrainedSamplingError),
    #[error(transparent)]
    UnsupportedStrictJsonSchema(#[from] UnsupportedStrictJsonSchemaError),
    /// `JSON.parse` of a stored signature failed.
    #[error(transparent)]
    Json(#[from] JsonSyntaxError),
    /// `throw new Error(message)`.
    #[error("{0}")]
    Error(String),
    /// The `RangeError` `JSON.stringify` throws for a value nested deeper than the stack holds.
    #[error(transparent)]
    StackOverflow(#[from] pi_js::StackOverflow),
}

// =============================================================================
// Utilities
// =============================================================================

/// `Date.now()`.
fn now_ms() -> f64 {
    pi_js::globals::date_now()
}

/// JavaScript truthiness of a wire field; an absent field is `undefined`.
fn truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(Value::Number(number)) => number.as_f64().is_some_and(|number| number != 0.0),
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(_) | Value::Object(_)) => true,
    }
}

/// `${value}` of a wire field in a template literal; an absent field is `undefined`.
fn template(value: Option<&Value>) -> String {
    match value {
        None => "undefined".to_owned(),
        Some(Value::String(text)) => text.clone(),
        Some(Value::Object(_)) => "[object Object]".to_owned(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                item => template(Some(item)),
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(other) => pi_js::stringify(other),
    }
}

/// `value || 0` of a token count.
fn count_or_zero(value: Option<&Value>) -> f64 {
    value
        .and_then(Value::as_f64)
        .filter(|count| *count != 0.0 && !count.is_nan())
        .unwrap_or(0.0)
}

/// The string of a wire field, or `""` when it has none.
fn str_field<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn encode_text_signature_v1(id: Option<&Value>, phase: Option<&Value>) -> String {
    let mut payload = Map::new();
    payload.insert("v".to_owned(), json!(1));
    if let Some(id) = id {
        payload.insert("id".to_owned(), id.clone());
    }
    if truthy(phase) {
        payload.insert("phase".to_owned(), phase.cloned().unwrap_or_default());
    }
    pi_js::stringify(&Value::Object(payload))
}

/// The `id` and `phase` of a text signature.
struct ParsedTextSignature {
    id: String,
    phase: Option<String>,
}

fn parse_text_signature(signature: Option<&str>) -> Option<ParsedTextSignature> {
    let signature = signature.filter(|signature| !signature.is_empty())?;
    if signature.starts_with('{') {
        // Fall through to legacy plain-string handling when the text is not JSON.
        // The signature nests as deep as `JSON.parse` reads; a `DropDeep` drops it without recursion.
        if let Ok(parsed) = json_parse(signature).map(pi_js::DropDeep)
            && parsed.get("v").and_then(Value::as_f64) == Some(1.0)
            && let Some(id) = parsed.get("id").and_then(Value::as_str)
        {
            let phase = parsed.get("phase").and_then(Value::as_str);
            if matches!(phase, Some("commentary" | "final_answer")) {
                return Some(ParsedTextSignature {
                    id: id.to_owned(),
                    phase: phase.map(str::to_owned),
                });
            }
            return Some(ParsedTextSignature {
                id: id.to_owned(),
                phase: None,
            });
        }
    }
    Some(ParsedTextSignature {
        id: signature.to_owned(),
        phase: None,
    })
}

/// `string | ToolResultOutputContent`: the output of a tool result item.
fn convert_tool_result_output(model: &Model, content: &[TextOrImageContent]) -> Value {
    let text_result = content
        .iter()
        .filter_map(|block| match block {
            TextOrImageContent::Text(text) => Some(text.text.as_str()),
            TextOrImageContent::Image(_) | TextOrImageContent::Unknown(_) => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    let images: Vec<_> = content
        .iter()
        .filter_map(|block| match block {
            TextOrImageContent::Image(image) => Some(image),
            TextOrImageContent::Text(_) | TextOrImageContent::Unknown(_) => None,
        })
        .collect();
    let has_text = !pi_js::trim(&text_result).is_empty();

    if images.is_empty() || !model.input.contains(&ModelInputModality::Image) {
        return Value::String(sanitize_surrogates(if has_text {
            &text_result
        } else if !images.is_empty() {
            "(see attached image)"
        } else {
            "(no tool output)"
        }));
    }

    let mut output = Vec::new();
    if has_text {
        output.push(json!({ "type": "input_text", "text": sanitize_surrogates(&text_result) }));
    }
    for image in images {
        output.push(json!({
            "type": "input_image",
            "detail": "auto",
            "image_url": format!("data:{};base64,{}", image.mime_type, image_data(image)),
        }));
    }
    Value::Array(output)
}

/// `${image.data}` in a template literal: an image read without `data` interpolates `undefined`.
fn image_data(image: &ImageContent) -> &str {
    image.data.as_deref().unwrap_or("undefined")
}

/// `resolveServiceTier(responseServiceTier, requestServiceTier)`.
pub type ResolveServiceTier =
    Arc<dyn Fn(Option<&str>, Option<&str>) -> Option<ServiceTier> + Send + Sync>;
/// `applyServiceTierPricing(usage, serviceTier)`.
pub type ApplyServiceTierPricing = Arc<dyn Fn(&mut Usage, Option<&str>) + Send + Sync>;

#[derive(Clone, Default)]
pub struct OpenAIResponsesStreamOptions {
    pub on_provider_stream_event: Option<OnProviderStreamEvent>,
    pub service_tier: Option<ServiceTier>,
    pub grammar_tool_input_properties: Option<IndexMap<String, String>>,
    pub resolve_service_tier: Option<ResolveServiceTier>,
    pub apply_service_tier_pricing: Option<ApplyServiceTierPricing>,
    /// Rust only: the writes the source stream makes to `output` as it yields `event`, run before the event is
    /// handled.
    pub source_writes: Option<SourceWrites>,
}

/// What a source stream writes to the output as it yields an event.
pub type SourceWrites = Arc<dyn Fn(&mut AssistantMessage, &ResponseStreamEvent) + Send + Sync>;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConvertResponsesMessagesOptions {
    pub grammar_tool_input_properties: Option<IndexMap<String, String>>,
    /// Whether later system messages are sent in place; otherwise they are folded into the leading prompt.
    pub supports_mid_convo_system_messages: Option<bool>,
    pub supports_additional_tools: Option<bool>,
    pub supports_tool_search: Option<bool>,
    pub tool_options: Option<ConvertResponsesToolsOptions>,
    /// Effort for the reply being generated. When set, the thinking level is sent as
    /// configuration_update items instead of a changing reasoning.effort, which would invalidate the
    /// prompt cache. Each item sets the effort from that point on: one goes before every earlier
    /// reply with the level recorded on it (`providerThinkingLevel`), and one with this effort goes
    /// at the end. Earlier input therefore never changes. OpenAI documents the item before user
    /// messages only. After tool results it was verified on gpt-6-luna (October 2026) to be accepted
    /// and to apply to the next reply.
    pub configuration_update_effort: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConvertResponsesToolsOptions {
    /// `strict?: boolean | null`: `None` is undefined, `Some(None)` is null.
    pub strict: Option<Option<bool>>,
    pub supports_strict_mode: Option<bool>,
    pub supports_openai_grammar_tools: Option<bool>,
    pub tool_search_result: Option<bool>,
}

/// `effortBaseline?: "initial"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffortBaseline {
    Initial,
}

/// `ConvertResponsesMessagesOptions & { effortBaseline?: "initial" }`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PrepareResponsesPromptOptions {
    pub base: ConvertResponsesMessagesOptions,
    pub effort_baseline: Option<EffortBaseline>,
}

// =============================================================================
// Message conversion
// =============================================================================

/// The `supports*` flags of [`get_responses_tool_support`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResponsesToolSupportOptions {
    pub supports_mid_convo_system_messages: Option<bool>,
    pub supports_additional_tools: Option<bool>,
    pub supports_tool_search: Option<bool>,
}

/// How a Responses transport expresses tool changes.
///
/// `additional_tools` items accumulate: a later item adds tools and replaces same-name
/// definitions from earlier items, but it cannot replace a top-level tool and cannot remove any
/// tool (verified with strict schemas on the OpenAI, Codex, and Copilot backends, October 2026).
/// Like Codex, every tool is therefore declared in `additional_tools` items, starting with one
/// at the head of the input, and removals are announced as text. Synthetic tool search can
/// only add tools. Without mid-conversation system messages there is nothing to anchor.
pub fn get_responses_tool_support(options: ResponsesToolSupportOptions) -> TranscriptToolSupport {
    if options.supports_mid_convo_system_messages == Some(true)
        && options.supports_additional_tools == Some(true)
    {
        return TranscriptToolSupport::Changes;
    }
    if options.supports_tool_search == Some(true) {
        TranscriptToolSupport::Additions
    } else {
        TranscriptToolSupport::None
    }
}

/// Precedes every additional_tools item after the first. Without it, models read the latest item as
/// the complete tool set once a removal was announced; Codex precedes its incremental tool batches
/// with the same guidance. Restating the tools that are still unavailable keeps smaller models
/// (gpt-5.6-luna, gpt-6-luna) from calling them again after later loads (verified October 2026).
fn render_incremental_tools_notice(unavailable: &IndexSet<String>) -> String {
    let notice = "This is an incremental tools update. Previously declared tools remain available unless explicitly marked unavailable. A tool declared again here is available again, and its latest definition replaces the earlier one.";
    if unavailable.is_empty() {
        notice.to_owned()
    } else {
        format!(
            "{notice}\nStill unavailable: {}.",
            unavailable.iter().cloned().collect::<Vec<_>>().join(", ")
        )
    }
}

fn render_tool_removal_notice(names: &[String]) -> String {
    format!(
        "The following tools are no longer available. Do not call them:\n{}",
        names
            .iter()
            .map(|name| format!("- {name}"))
            .collect::<Vec<_>>()
            .join("\n")
    )
}

/// Render input items for replay, as used by Codex WebSocket continuation. Use `prepareResponsesPrompt` to build a request.
pub fn convert_responses_messages(
    model: &Model,
    context: &TranscriptContext,
    allowed_tool_call_providers: &HashSet<String>,
    options: Option<&ConvertResponsesMessagesOptions>,
) -> Result<ResponseInput, OpenAIResponsesError> {
    let options = options.map(|base| PrepareResponsesPromptOptions {
        base: base.clone(),
        effort_baseline: None,
    });
    Ok(render_responses_transcript(
        model,
        context,
        allowed_tool_call_providers,
        options.as_ref(),
    )?
    .input)
}

/// What [`prepare_responses_prompt`] returns.
#[derive(Clone, Debug, PartialEq)]
pub struct ResponsesPrompt {
    pub input: ResponseInput,
    pub request_tools: Vec<OpenAITool>,
    pub request_effort_baseline: Option<String>,
}

/// Place transcript-derived declarations and effort changes consistently in input and top-level request fields.
pub fn prepare_responses_prompt(
    model: &Model,
    context: &TranscriptContext,
    allowed_tool_call_providers: &HashSet<String>,
    options: Option<&PrepareResponsesPromptOptions>,
) -> Result<ResponsesPrompt, OpenAIResponsesError> {
    let RenderedResponsesTranscript {
        input,
        request_tools,
        request_effort_baseline,
    } = render_responses_transcript(model, context, allowed_tool_call_providers, options)?;
    Ok(ResponsesPrompt {
        input,
        request_tools: convert_responses_tools(
            &request_tools,
            options.and_then(|options| options.base.tool_options.as_ref()),
        )?,
        request_effort_baseline,
    })
}

/// What `renderResponsesTranscript` returns.
struct RenderedResponsesTranscript {
    input: ResponseInput,
    request_tools: Vec<Tool>,
    request_effort_baseline: Option<String>,
}

fn normalize_id_part(part: &str) -> String {
    // `part.replace(/[^a-zA-Z0-9_-]/g, "_")` replaces each UTF-16 code unit.
    let mut sanitized = String::with_capacity(part.len());
    for char in part.chars() {
        if char.is_ascii_alphanumeric() || char == '_' || char == '-' {
            sanitized.push(char);
        } else {
            for _ in 0..char.len_utf16() {
                sanitized.push('_');
            }
        }
    }
    // Only ASCII is left, so bytes are code units.
    sanitized.truncate(64);
    sanitized.trim_end_matches('_').to_owned()
}

fn build_foreign_responses_item_id(item_id: &str) -> String {
    let mut normalized = format!("fc_{}", short_hash(item_id));
    normalized.truncate(64);
    normalized
}

/// The state of `pushConfigurationUpdate`.
#[derive(Default)]
struct ConfigurationUpdates {
    request_effort_baseline: Option<String>,
    previous_effort: Option<String>,
}

impl ConfigurationUpdates {
    fn push(
        &mut self,
        messages: &mut ResponseInput,
        effort_baseline: Option<EffortBaseline>,
        effort: &str,
    ) {
        if effort_baseline == Some(EffortBaseline::Initial) {
            if self.previous_effort.as_deref() == Some(effort) {
                return;
            }
            self.previous_effort = Some(effort.to_owned());
            if self.request_effort_baseline.is_none() {
                self.request_effort_baseline = Some(effort.to_owned());
                return;
            }
        }
        messages.push(json!({
            "type": "configuration_update",
            "reasoning": { "effort": effort },
        }));
    }
}

fn render_responses_transcript(
    model: &Model,
    context: &TranscriptContext,
    allowed_tool_call_providers: &HashSet<String>,
    options: Option<&PrepareResponsesPromptOptions>,
) -> Result<RenderedResponsesTranscript, OpenAIResponsesError> {
    let base = options.map(|options| &options.base);
    let normalized_context = resolve_transcript(
        context,
        base.and_then(|base| base.supports_mid_convo_system_messages),
    );
    let mut messages: ResponseInput = Vec::new();

    let normalize_tool_call_id =
        |id: &str, _target_model: &Model, source: &AssistantMessage| -> String {
            if !allowed_tool_call_providers.contains(&model.provider) {
                return normalize_id_part(id);
            }
            if !id.contains('|') {
                return normalize_id_part(id);
            }
            let mut parts = id.split('|');
            let call_id = parts.next().unwrap_or_default();
            let item_id = parts.next().unwrap_or_default();
            let normalized_call_id = normalize_id_part(call_id);
            let is_foreign_tool_call = source.provider != model.provider || source.api != model.api;
            let mut normalized_item_id = if is_foreign_tool_call {
                build_foreign_responses_item_id(item_id)
            } else {
                normalize_id_part(item_id)
            };
            // OpenAI Responses API requires item id to start with "fc"
            if !normalized_item_id.starts_with("fc_") {
                normalized_item_id = normalize_id_part(&format!("fc_{normalized_item_id}"));
            }
            format!("{normalized_call_id}|{normalized_item_id}")
        };

    let transformed_messages = transform_messages(
        &normalized_context.messages,
        model,
        Some(&normalize_tool_call_id),
    );
    let tool_support = get_responses_tool_support(ResponsesToolSupportOptions {
        supports_mid_convo_system_messages: base
            .and_then(|base| base.supports_mid_convo_system_messages),
        supports_additional_tools: base.and_then(|base| base.supports_additional_tools),
        supports_tool_search: base.and_then(|base| base.supports_tool_search),
    });
    let transcript_tools = resolve_transcript_tools(&normalized_context.messages, tool_support);
    let tool_options = base.and_then(|base| base.tool_options.as_ref());
    let compat_supports_developer_role = model
        .compat
        .as_ref()
        .and_then(|compat| compat.get("supportsDeveloperRole"));
    let instruction_role =
        if model.reasoning && compat_supports_developer_role != Some(&Value::Bool(false)) {
            "developer"
        } else {
            "system"
        };
    let mut declared_additional_tools = false;
    // Tools announced as removed and not declared again since.
    let mut unavailable_tools: IndexSet<String> = IndexSet::new();
    let mut append_system_tool_additions = |messages: &mut ResponseInput,
                                            unavailable_tools: &mut IndexSet<String>,
                                            message: &SystemMessage,
                                            seed: &str|
     -> Result<(), OpenAIResponsesError> {
        let tools = message.tools_added.as_deref().unwrap_or_default();
        for tool in tools {
            unavailable_tools.shift_remove(&tool.name);
        }
        if tools.is_empty() {
            return Ok(());
        }
        if tool_support == TranscriptToolSupport::Changes {
            if declared_additional_tools {
                messages.push(json!({
                    "role": instruction_role,
                    "content": render_incremental_tools_notice(unavailable_tools),
                }));
            }
            declared_additional_tools = true;
            messages.push(json!({
                "type": "additional_tools",
                "role": "developer",
                "tools": convert_responses_tools(tools, tool_options)?,
            }));
            return Ok(());
        }
        if tool_support != TranscriptToolSupport::Additions {
            return Ok(());
        }
        let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
        let call_id = format!(
            "pi_tool_load_{}",
            short_hash(&format!("{seed}:{}", names.join(",")))
        );
        messages.push(json!({
            "type": "tool_search_call",
            "call_id": call_id,
            "execution": "client",
            "status": "completed",
            "arguments": { "query": names.join(" "), "limit": names.len() },
        }));
        let search_options = ConvertResponsesToolsOptions {
            tool_search_result: Some(true),
            ..tool_options.cloned().unwrap_or_default()
        };
        messages.push(json!({
            "type": "tool_search_output",
            "call_id": call_id,
            "execution": "client",
            "status": "completed",
            "tools": convert_responses_tools(tools, Some(&search_options))?,
        }));
        Ok(())
    };
    let effort_baseline = options.and_then(|options| options.effort_baseline);
    let configuration_update_effort =
        base.and_then(|base| base.configuration_update_effort.as_deref());
    let grammar_tool_input_properties =
        base.and_then(|base| base.grammar_tool_input_properties.as_ref());
    let mut configuration_updates = ConfigurationUpdates::default();

    let mut msg_index = 0;
    let mut system_index = 0;
    for (source_index, msg) in transformed_messages.iter().enumerate() {
        let is_leading_system_message = source_index == 0 && matches!(msg, Message::System(_));
        match msg {
            Message::System(msg) => {
                // transformMessages keeps system messages in order, so their position matches the transcript.
                let anchors_tool_changes = system_index >= transcript_tools.folded_system_messages;
                system_index += 1;
                if anchors_tool_changes {
                    append_system_tool_additions(
                        &mut messages,
                        &mut unavailable_tools,
                        msg,
                        &format!("system:{msg_index}"),
                    )?;
                }
                let mut parts = vec![if is_leading_system_message {
                    get_system_message_text(msg)
                } else {
                    render_system_message_update(msg)
                }];
                if anchors_tool_changes {
                    // A redefinition is a removal plus an addition of the same name; only true removals are announced.
                    let added: HashSet<&str> = msg
                        .tools_added
                        .iter()
                        .flatten()
                        .map(|tool| tool.name.as_str())
                        .collect();
                    let removed: Vec<String> = msg
                        .tools_removed
                        .iter()
                        .flatten()
                        .map(|tool| tool.name.clone())
                        .filter(|name| !added.contains(name.as_str()))
                        .collect();
                    if !removed.is_empty() {
                        parts.push(render_tool_removal_notice(&removed));
                    }
                    // Recorded after this message's additions, whose notice precedes this removal notice.
                    for name in removed {
                        unavailable_tools.insert(name);
                    }
                }
                let text = parts
                    .into_iter()
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join("\n\n");
                if !text.is_empty() {
                    messages.push(
                        json!({ "role": instruction_role, "content": sanitize_surrogates(&text) }),
                    );
                }
            }
            Message::User(msg) => match &msg.content {
                UserMessageContent::Text(text) => {
                    messages.push(json!({
                        "role": "user",
                        "content": [{ "type": "input_text", "text": sanitize_surrogates(text) }],
                    }));
                }
                UserMessageContent::Blocks(blocks) => {
                    let content: Vec<Value> = blocks
                        .iter()
                        .map(|item| match item {
                            TextOrImageContent::Text(text) => json!({
                                "type": "input_text",
                                "text": sanitize_surrogates(&text.text),
                            }),
                            TextOrImageContent::Image(image) => json!({
                                "type": "input_image",
                                "detail": "auto",
                                "image_url": format!("data:{};base64,{}", image.mime_type, image_data(image)),
                            }),
                            // Upstream sends every block that is not text as an image, such as the agent app's
                            // `file` blocks, which have no `data`: `data:text/csv;base64,undefined`.
                            TextOrImageContent::Unknown(block) => json!({
                                "type": "input_image",
                                "detail": "auto",
                                "image_url": format!(
                                    "data:{};base64,{}",
                                    pi_js::abort::property_string(block.get("mimeType")),
                                    pi_js::abort::property_string(block.get("data")),
                                ),
                            }),
                        })
                        .collect();
                    if content.is_empty() {
                        continue;
                    }
                    messages.push(json!({ "role": "user", "content": content }));
                }
            },
            Message::Assistant(assistant_msg) => {
                let mut output: ResponseInput = Vec::new();
                let is_same_provider_and_api =
                    assistant_msg.provider == model.provider && assistant_msg.api == model.api;
                let is_same_model = is_same_provider_and_api && assistant_msg.model == model.id;
                let is_different_model =
                    is_same_provider_and_api && assistant_msg.model != model.id;
                let mut text_block_index = 0;

                for block in &assistant_msg.content {
                    match block {
                        AssistantContent::Thinking(block) => {
                            if let Some(signature) = block
                                .thinking_signature
                                .as_deref()
                                .filter(|signature| !signature.is_empty())
                            {
                                let reasoning_item = json_parse(signature)?;
                                // Rust-only: upstream's `JSON.stringify` of the request body throws its RangeError
                                // for an item nested deeper than V8's stack holds, after `onPayload` got the body.
                                // Past `MAX_DEPTH` levels the item fails the request here instead, dropped without
                                // recursion: `onPayload` and the transports clone and drop the body recursively.
                                // The turn fails with upstream's error; the codex tests compare them.
                                if let Err(overflow) = pi_js::depth::check_depth(&reasoning_item) {
                                    pi_js::drop_deep(reasoning_item);
                                    return Err(overflow.into());
                                }
                                output.push(reasoning_item);
                            }
                        }
                        AssistantContent::Text(text_block) => {
                            let parsed_signature =
                                parse_text_signature(text_block.text_signature.as_deref());
                            let fallback_message_id = if text_block_index == 0 {
                                format!("msg_pi_{msg_index}")
                            } else {
                                format!("msg_pi_{msg_index}_{text_block_index}")
                            };
                            text_block_index += 1;
                            // OpenAI requires id to be max 64 characters
                            let msg_id = match parsed_signature.as_ref().map(|parsed| &parsed.id) {
                                None => fallback_message_id,
                                Some(id) if id.is_empty() => fallback_message_id,
                                Some(id) if pi_js::utf16_len(id) > 64 => {
                                    format!("msg_{}", short_hash(id))
                                }
                                Some(id) => id.clone(),
                            };
                            let mut item = json!({
                                "type": "message",
                                "role": "assistant",
                                "content": [{
                                    "type": "output_text",
                                    "text": sanitize_surrogates(&text_block.text),
                                    "annotations": [],
                                }],
                                "status": "completed",
                                "id": msg_id,
                            });
                            if let Some(phase) = parsed_signature.and_then(|parsed| parsed.phase) {
                                item["phase"] = Value::String(phase);
                            }
                            output.push(item);
                        }
                        AssistantContent::ToolCall(tool_call) => {
                            let mut id_parts = tool_call.id.split('|');
                            let call_id = id_parts.next().unwrap_or_default();
                            let item_id_raw = id_parts.next();
                            let custom_input_property = grammar_tool_input_properties
                                .and_then(|properties| properties.get(&tool_call.name));
                            let mut item_id = item_id_raw;

                            // For different-model messages, set id to undefined to avoid pairing validation.
                            // OpenAI tracks which item IDs were paired with rs_xxx reasoning items.
                            // By omitting the id, we avoid triggering that validation (like cross-provider does).
                            // Also drop ids that do not match the replayed item type: function_call ids must be fc_*
                            // and custom_tool_call ids must be ctc_*. Foreign tool call ids are normalized to fc_*, and
                            // a call can switch between the two types when grammar tool support differs.
                            let item_id_prefix = if custom_input_property.is_none() {
                                "fc_"
                            } else {
                                "ctc_"
                            };
                            if is_different_model
                                || !item_id
                                    .is_some_and(|item_id| item_id.starts_with(item_id_prefix))
                            {
                                item_id = None;
                            }

                            // OpenAI returns tool calls with status "completed", so replay them the same way. Over the Codex WebSocket,
                            // OpenAI keeps the previous response's items itself, and later reasoning is generated after calls that have
                            // the status. After 5 idle minutes the connection closes and pi sends the whole history again. If a call
                            // lacks the status there, the history no longer matches, and from GPT-6.2 on OpenAI drops the reasoning
                            // that follows it (`prefix_mismatch`, #12367).
                            // Always "completed": a stream that ends with an unfinished tool call fails, and failed messages are not replayed.
                            // `status` is spread in because the SDK declares it only on returned custom tool calls; the API accepts it on input too.
                            let mut replayed_call = Map::new();
                            replayed_call.insert(
                                "type".to_owned(),
                                Value::String(
                                    if custom_input_property.is_some() {
                                        "custom_tool_call"
                                    } else {
                                        "function_call"
                                    }
                                    .to_owned(),
                                ),
                            );
                            if let Some(item_id) = item_id {
                                replayed_call
                                    .insert("id".to_owned(), Value::String(item_id.to_owned()));
                            }
                            replayed_call
                                .insert("call_id".to_owned(), Value::String(call_id.to_owned()));
                            replayed_call
                                .insert("name".to_owned(), Value::String(tool_call.name.clone()));
                            replayed_call
                                .insert("status".to_owned(), Value::String("completed".to_owned()));
                            if is_same_model && let Some(namespace) = &tool_call.namespace {
                                replayed_call.insert(
                                    "namespace".to_owned(),
                                    Value::String(namespace.clone()),
                                );
                            }
                            if let Some(custom_input_property) = custom_input_property {
                                replayed_call.insert(
                                    "input".to_owned(),
                                    Value::String(sanitize_surrogates(&get_grammar_tool_input(
                                        &tool_call.name,
                                        &tool_call.arguments.to_object(),
                                        custom_input_property,
                                    )?)),
                                );
                            } else {
                                replayed_call.insert(
                                    "arguments".to_owned(),
                                    Value::String(pi_js::stringify(
                                        &tool_call.arguments.to_value(),
                                    )),
                                );
                            }
                            output.push(Value::Object(replayed_call));
                        }
                        // A block of another type matches none of upstream's `if`s and is not replayed.
                        AssistantContent::Unknown(_) => {}
                    }
                }
                if output.is_empty() {
                    continue;
                }
                if configuration_update_effort.is_some()
                    && is_same_model
                    && let Some(level) = &assistant_msg.provider_thinking_level
                {
                    configuration_updates.push(&mut messages, effort_baseline, level);
                }
                messages.extend(output);
            }
            Message::ToolResult(msg) => {
                let call_id = msg.tool_call_id.split('|').next().unwrap_or_default();
                let output = convert_tool_result_output(model, &msg.content);

                let r#type = if grammar_tool_input_properties
                    .is_some_and(|properties| properties.contains_key(&msg.tool_name))
                {
                    "custom_tool_call_output"
                } else {
                    "function_call_output"
                };
                messages.push(json!({ "type": r#type, "call_id": call_id, "output": output }));
            }
        }
        if !is_leading_system_message {
            msg_index += 1;
        }
    }
    if let Some(effort) = configuration_update_effort {
        configuration_updates.push(&mut messages, effort_baseline, effort);
    }

    Ok(RenderedResponsesTranscript {
        input: messages,
        request_tools: transcript_tools.request_tools,
        request_effort_baseline: configuration_updates.request_effort_baseline,
    })
}

// =============================================================================
// Tool conversion
// =============================================================================

pub fn convert_responses_tools(
    tools: &[Tool],
    options: Option<&ConvertResponsesToolsOptions>,
) -> Result<Vec<OpenAITool>, OpenAIResponsesError> {
    let default_strict = match options.and_then(|options| options.strict) {
        None => Some(false),
        Some(strict) => strict,
    };
    let supports_strict_mode = options
        .and_then(|options| options.supports_strict_mode)
        .unwrap_or(true);
    let supports_openai_grammar_tools = options
        .and_then(|options| options.supports_openai_grammar_tools)
        .unwrap_or(false);
    let tool_search_result = options
        .and_then(|options| options.tool_search_result)
        .unwrap_or(false);

    tools
        .iter()
        .map(|tool| {
            let grammar =
                resolve_grammar_constrained_sampling(tool, supports_openai_grammar_tools)?;
            if let Some(grammar) = grammar {
                let mut custom = json!({
                    "type": "custom",
                    "name": tool.name,
                    "description": tool.description,
                    "format": {
                        "type": "grammar",
                        "syntax": grammar.format,
                        "definition": grammar.definition,
                    },
                });
                if tool_search_result {
                    custom["defer_loading"] = Value::Bool(true);
                }
                return Ok(custom);
            }

            let constrained_strict =
                resolve_json_schema_strict_sampling(tool, supports_strict_mode, None)?;
            let strict = constrained_strict.or(default_strict);
            let mut function_tool = json!({
                "type": "function",
                "name": tool.name,
                "description": tool.description,
                "parameters": get_json_schema_tool_parameters(tool, Some(strict == Some(true)))?,
            });
            if tool_search_result {
                function_tool["defer_loading"] = Value::Bool(true);
            }
            if supports_strict_mode {
                function_tool["strict"] = strict.map_or(Value::Null, Value::Bool);
            }
            Ok(function_tool)
        })
        .collect()
}

// =============================================================================
// Stream processing
// =============================================================================

/// Stream state of a tool call, kept in its output slot and never on the content block, so it never reaches partials:
/// the JSON arguments of a function call, or the input of a custom (grammar) tool call.
enum ToolCallInput {
    Json {
        arguments: Box<ToolCallArgumentsStream>,
    },
    Custom(CustomInput),
}

/// A slot names its content block by its index in `output.content`.
enum ResponsesOutputSlot {
    Thinking {
        content_index: usize,
    },
    Text {
        content_index: usize,
    },
    ToolCall {
        content_index: usize,
        input: ToolCallInput,
    },
}

/// `ResponsesOutputSlot["type"]`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotType {
    Thinking,
    Text,
    ToolCall,
}

impl ResponsesOutputSlot {
    fn r#type(&self) -> SlotType {
        match self {
            Self::Thinking { .. } => SlotType::Thinking,
            Self::Text { .. } => SlotType::Text,
            Self::ToolCall { .. } => SlotType::ToolCall,
        }
    }

    fn content_index(&self) -> usize {
        match self {
            Self::Thinking { content_index }
            | Self::Text { content_index }
            | Self::ToolCall { content_index, .. } => *content_index,
        }
    }
}

/// The key of a slot in `outputSlots`: the `output_index` as a `Map` key, where an absent index is `undefined`.
fn output_index_key(event: &Value) -> String {
    match event.get("output_index") {
        None => "undefined".to_owned(),
        Some(index) => pi_js::stringify(index),
    }
}

fn thinking_block(output: &mut AssistantMessage, index: usize) -> &mut ThinkingContent {
    match &mut output.content[index] {
        AssistantContent::Thinking(block) => block,
        _ => unreachable!("a thinking slot names a thinking block"),
    }
}

fn text_block(output: &mut AssistantMessage, index: usize) -> &mut TextContent {
    match &mut output.content[index] {
        AssistantContent::Text(block) => block,
        _ => unreachable!("a text slot names a text block"),
    }
}

fn tool_call_block(output: &mut AssistantMessage, index: usize) -> &mut ToolCall {
    match &mut output.content[index] {
        AssistantContent::ToolCall(block) => block,
        _ => unreachable!("a tool call slot names a tool call block"),
    }
}

fn shared_arguments(arguments: &Arc<SharedObject>) -> ToolCallArguments {
    ToolCallArguments::from(Arc::clone(arguments))
}

/// The state of one `processResponsesStream` call.
struct ResponsesStreamState<'a> {
    output: &'a mut AssistantMessage,
    stream: &'a AssistantMessageEventStream,
    model: &'a Model,
    options: Option<&'a OpenAIResponsesStreamOptions>,
    saw_terminal_response_event: bool,
    output_slots: HashMap<String, ResponsesOutputSlot>,
    /// Tool calls whose output_item.done has not arrived yet.
    unfinished_tool_calls: IndexSet<usize>,
    reasoning_blocks_by_id: HashMap<Option<String>, usize>,
}

impl ResponsesStreamState<'_> {
    fn apply_message_phase_stop_reason(&mut self, item: &Value) {
        if item.get("type").is_some_and(|kind| kind == "message")
            && item
                .get("phase")
                .is_some_and(|phase| phase == "final_answer")
        {
            self.output.stop_reason = StopReason::Stop;
        }
    }

    fn get_slot(
        &mut self,
        output_index: &str,
        r#type: SlotType,
    ) -> Option<&mut ResponsesOutputSlot> {
        self.output_slots
            .get_mut(output_index)
            .filter(|slot| slot.r#type() == r#type)
    }

    fn push_tool_call_delta(&self, content_index: usize, delta: Option<String>) {
        let Some(delta) = delta else {
            return;
        };
        self.stream.push(AssistantMessageEvent::ToolcallDelta {
            content_index,
            delta,
            partial: self.output.clone(),
        });
    }

    fn grammar_tool_input_property(&self, name: &str) -> Option<&String> {
        self.options
            .and_then(|options| options.grammar_tool_input_properties.as_ref())
            .and_then(|properties| properties.get(name))
    }

    fn create_slot(
        &mut self,
        output_index: &str,
        item: &Value,
    ) -> Result<Option<SlotType>, OpenAIResponsesError> {
        match item.get("type").and_then(Value::as_str) {
            Some("reasoning") => {
                self.output
                    .content
                    .push(AssistantContent::Thinking(ThinkingContent::new("")));
                let content_index = self.output.content.len() - 1;
                self.output_slots.insert(
                    output_index.to_owned(),
                    ResponsesOutputSlot::Thinking { content_index },
                );
                self.stream.push(AssistantMessageEvent::ThinkingStart {
                    content_index,
                    partial: self.output.clone(),
                });
                Ok(Some(SlotType::Thinking))
            }
            Some("message") => {
                self.apply_message_phase_stop_reason(item);
                self.output
                    .content
                    .push(AssistantContent::Text(TextContent::new("")));
                let content_index = self.output.content.len() - 1;
                self.output_slots.insert(
                    output_index.to_owned(),
                    ResponsesOutputSlot::Text { content_index },
                );
                self.stream.push(AssistantMessageEvent::TextStart {
                    content_index,
                    partial: self.output.clone(),
                });
                Ok(Some(SlotType::Text))
            }
            Some("function_call") => {
                let mut args = ToolCallArgumentsStream::new();
                let arguments = if truthy(item.get("arguments")) {
                    shared_arguments(&args.append(str_field(item, "arguments")))
                } else {
                    ToolCallArguments::new()
                };
                let mut block = ToolCall::new(
                    format!(
                        "{}|{}",
                        template(item.get("call_id")),
                        template(item.get("id"))
                    ),
                    str_field(item, "name"),
                    arguments,
                );
                if let Some(namespace) = item.get("namespace") {
                    block.namespace = namespace.as_str().map(str::to_owned);
                }
                self.output.content.push(AssistantContent::ToolCall(block));
                let content_index = self.output.content.len() - 1;
                self.unfinished_tool_calls.insert(content_index);
                self.output_slots.insert(
                    output_index.to_owned(),
                    ResponsesOutputSlot::ToolCall {
                        content_index,
                        input: ToolCallInput::Json {
                            arguments: Box::new(args),
                        },
                    },
                );
                self.stream.push(AssistantMessageEvent::ToolcallStart {
                    content_index,
                    partial: self.output.clone(),
                });
                Ok(Some(SlotType::ToolCall))
            }
            Some("custom_tool_call") => {
                let name = str_field(item, "name");
                let input_property = self
                    .grammar_tool_input_property(name)
                    .cloned()
                    .unwrap_or_else(|| "input".to_owned());
                let input = if truthy(item.get("input")) {
                    str_field(item, "input")
                } else {
                    ""
                };
                let mut arguments = JsonObject::new();
                arguments.insert(input_property.clone(), Value::String(input.to_owned()));
                let mut block = ToolCall::new(
                    format!(
                        "{}|{}",
                        template(item.get("call_id")),
                        template(item.get("id"))
                    ),
                    name,
                    arguments,
                );
                if let Some(namespace) = item.get("namespace") {
                    block.namespace = namespace.as_str().map(str::to_owned);
                }
                self.output.content.push(AssistantContent::ToolCall(block));
                let content_index = self.output.content.len() - 1;
                self.unfinished_tool_calls.insert(content_index);
                let input = custom_input(&input_property, input)?;
                self.output_slots.insert(
                    output_index.to_owned(),
                    ResponsesOutputSlot::ToolCall {
                        content_index,
                        input: ToolCallInput::Custom(input),
                    },
                );
                self.stream.push(AssistantMessageEvent::ToolcallStart {
                    content_index,
                    partial: self.output.clone(),
                });
                Ok(Some(SlotType::ToolCall))
            }
            _ => Ok(None),
        }
    }

    fn get_or_create_slot(
        &mut self,
        output_index: &str,
        item: &Value,
    ) -> Result<Option<SlotType>, OpenAIResponsesError> {
        if let Some(slot) = self.output_slots.get(output_index) {
            return Ok(Some(slot.r#type()));
        }
        self.create_slot(output_index, item)
    }

    /// Azure OpenAI can omit reasoning.encrypted_content from response.output_item.done
    /// and provide it only in response.completed.response.output. Backfill the
    /// persisted reasoning signature from the terminal response to keep store:false
    /// multi-turn replay stateless. See https://github.com/earendil-works/pi/issues/6409.
    fn backfill_reasoning_signatures(
        &mut self,
        response_output: &[Value],
    ) -> Result<(), OpenAIResponsesError> {
        for item in response_output {
            if item.get("type").and_then(Value::as_str) != Some("reasoning")
                || !truthy(item.get("encrypted_content"))
            {
                continue;
            }
            let id = item.get("id").and_then(Value::as_str).map(str::to_owned);
            let Some(&index) = self.reasoning_blocks_by_id.get(&id) else {
                continue;
            };
            let block = thinking_block(self.output, index);
            let Some(signature) = block
                .thinking_signature
                .as_deref()
                .filter(|signature| !signature.is_empty())
            else {
                continue;
            };

            let mut stored_item = json_parse(signature)?;
            if truthy(stored_item.get("encrypted_content")) {
                continue;
            }
            let encrypted_content = item
                .get("encrypted_content")
                .map(pi_js::depth::clone_value)
                .unwrap_or_default();
            match &mut stored_item {
                Value::Object(stored) => {
                    stored.insert("encrypted_content".to_owned(), encrypted_content);
                }
                // `{ ...storedItem }` of a non-object keeps nothing of it.
                other => *other = json!({ "encrypted_content": encrypted_content }),
            }
            let signature = pi_js::try_stringify(&stored_item);
            pi_js::drop_deep(stored_item);
            block.thinking_signature = Some(signature?.into());
        }
        Ok(())
    }

    fn finalize_response(&mut self, response: &Value) -> Result<(), OpenAIResponsesError> {
        self.saw_terminal_response_event = true;
        let response_output = response
            .get("output")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();
        self.backfill_reasoning_signatures(response_output)?;
        append_reasoning_removals(self.output, response.get("input_transformations"));
        if truthy(response.get("id")) {
            self.output.response_id = response
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            self.output.json.set_key("responseId");
        }
        if let Some(usage) = response.get("usage").filter(|usage| truthy(Some(usage))) {
            let input_details = usage.get("input_tokens_details");
            let cached_tokens =
                count_or_zero(input_details.and_then(|details| details.get("cached_tokens")));
            let cache_write_tokens =
                count_or_zero(input_details.and_then(|details| details.get("cache_write_tokens")));
            self.output.usage = Usage {
                // OpenAI includes cached and cache-write tokens in input_tokens, so subtract both.
                input: (count_or_zero(usage.get("input_tokens"))
                    - cached_tokens
                    - cache_write_tokens)
                    .max(0.0),
                output: count_or_zero(usage.get("output_tokens")),
                cache_read: cached_tokens,
                cache_write: cache_write_tokens,
                reasoning: Some(count_or_zero(
                    usage
                        .get("output_tokens_details")
                        .and_then(|details| details.get("reasoning_tokens")),
                )),
                total_tokens: count_or_zero(usage.get("total_tokens")),
                cost: UsageCost::default(),
                key_order: UsageKeyOrder::splits_before_total(),
                ..Usage::default()
            };
        }
        calculate_cost(self.model, &mut self.output.usage);
        if let Some(options) = self.options
            && let Some(apply_service_tier_pricing) = &options.apply_service_tier_pricing
        {
            let response_service_tier = response.get("service_tier").and_then(Value::as_str);
            let service_tier = match &options.resolve_service_tier {
                Some(resolve_service_tier) => {
                    resolve_service_tier(response_service_tier, options.service_tier.as_deref())
                }
                None => response_service_tier
                    .map(str::to_owned)
                    .or_else(|| options.service_tier.clone()),
            };
            apply_service_tier_pricing(&mut self.output.usage, service_tier.as_deref());
        }
        // Map status to stop reason. For incomplete responses, retain the provider's
        // specific reason so max-output truncation and content filtering stay distinct.
        let status = response.get("status");
        let incomplete_reason = response
            .get("incomplete_details")
            .and_then(|details| details.get("reason"))
            .and_then(Value::as_str);
        self.output.raw_stop_reason = match incomplete_reason {
            Some(reason) if !reason.is_empty() => Some(format!("{}.{reason}", template(status))),
            _ => status.and_then(Value::as_str).map(str::to_owned),
        };
        self.output.json.set_key("rawStopReason");
        let mapped_stop = map_stop_reason(status, incomplete_reason)?;
        self.output.stop_reason = mapped_stop.stop_reason;
        self.output.error_message = mapped_stop.error_message;
        if self.output.error_message.is_some() {
            self.output.json.set_key("errorMessage");
        } else {
            self.output.json.delete_key("errorMessage");
        }
        if self.output.stop_reason == StopReason::Stop
            && self
                .output
                .content
                .iter()
                .any(|block| matches!(block, AssistantContent::ToolCall(_)))
        {
            self.output.stop_reason = StopReason::ToolUse;
        }
        Ok(())
    }

    fn push_thinking_delta(&mut self, output_index: &str, delta: &str) {
        let Some(slot) = self.get_slot(output_index, SlotType::Thinking) else {
            return;
        };
        let content_index = slot.content_index();
        thinking_block(self.output, content_index)
            .thinking
            .push_str(delta);
        self.stream.push(AssistantMessageEvent::ThinkingDelta {
            content_index,
            delta: delta.to_owned(),
            partial: self.output.clone(),
        });
    }

    fn push_text_delta(&mut self, output_index: &str, delta: &str) {
        let Some(slot) = self.get_slot(output_index, SlotType::Text) else {
            return;
        };
        let content_index = slot.content_index();
        text_block(self.output, content_index).text.push_str(delta);
        self.stream.push(AssistantMessageEvent::TextDelta {
            content_index,
            delta: delta.to_owned(),
            partial: self.output.clone(),
        });
    }

    async fn handle_event(&mut self, event: ResponseStreamEvent) -> Result<(), ProviderError> {
        // An event nests as deep as `JSON.parse` reads; copied and dropped without overflowing the stack.
        let event = pi_js::depth::DropDeep(event);
        if let Some(source_writes) = self
            .options
            .and_then(|options| options.source_writes.as_ref())
        {
            source_writes(self.output, &event);
        }
        if let Some(options) = self.options
            && let Some(on_provider_stream_event) = &options.on_provider_stream_event
        {
            on_provider_stream_event(
                pi_js::DropDeep(pi_js::depth::clone_value(&event)),
                self.model,
            )
            .await?;
        }
        let output_index = output_index_key(&event);
        let delta = str_field(&event, "delta");
        match event
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
        {
            "response.created" => {
                self.output.response_id = event
                    .get("response")
                    .and_then(|response| response.get("id"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                self.output.json.set_key("responseId");
            }
            "response.output_item.added" => {
                self.create_slot(&output_index, event.get("item").unwrap_or(&Value::Null))?;
            }
            "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                self.push_thinking_delta(&output_index, delta);
            }
            "response.reasoning_summary_part.done" => {
                self.push_thinking_delta(&output_index, "\n\n");
            }
            "response.output_text.delta" | "response.refusal.delta" => {
                self.push_text_delta(&output_index, delta);
            }
            "response.function_call_arguments.delta" => {
                let Some(ResponsesOutputSlot::ToolCall {
                    content_index,
                    input: ToolCallInput::Json { arguments },
                }) = self.get_slot(&output_index, SlotType::ToolCall)
                else {
                    return Ok(());
                };
                let content_index = *content_index;
                let partial = shared_arguments(&arguments.append(delta));
                tool_call_block(self.output, content_index).arguments = partial;
                self.push_tool_call_delta(content_index, Some(delta.to_owned()));
            }
            "response.function_call_arguments.done" => {
                let Some(ResponsesOutputSlot::ToolCall {
                    content_index,
                    input: ToolCallInput::Json { arguments },
                }) = self.get_slot(&output_index, SlotType::ToolCall)
                else {
                    return Ok(());
                };
                let content_index = *content_index;
                let replaced = arguments.replace(str_field(&event, "arguments"));
                tool_call_block(self.output, content_index).arguments =
                    shared_arguments(&replaced.arguments);
                if let Some(delta) = replaced.delta.filter(|delta| !delta.is_empty()) {
                    self.push_tool_call_delta(content_index, Some(delta));
                }
            }
            "response.custom_tool_call_input.delta" => {
                let Some(ResponsesOutputSlot::ToolCall {
                    content_index,
                    input: ToolCallInput::Custom(input),
                }) = self.output_slots.get_mut(&output_index)
                else {
                    return Ok(());
                };
                let content_index = *content_index;
                let block = tool_call_block(self.output, content_index);
                let json_delta = append_custom_input(block, input, delta)?;
                self.push_tool_call_delta(content_index, json_delta);
            }
            "response.custom_tool_call_input.done" => {
                let Some(ResponsesOutputSlot::ToolCall {
                    content_index,
                    input: ToolCallInput::Custom(input),
                }) = self.output_slots.get_mut(&output_index)
                else {
                    return Ok(());
                };
                let content_index = *content_index;
                let block = tool_call_block(self.output, content_index);
                let json_delta =
                    close_custom_input(block, input, event.get("input").and_then(Value::as_str))?;
                self.push_tool_call_delta(content_index, json_delta);
            }
            "response.output_item.done" => {
                let item = event.get("item").unwrap_or(&Value::Null);
                self.apply_message_phase_stop_reason(item);
                let slot = self.get_or_create_slot(&output_index, item)?;
                self.finish_output_item(&output_index, item, slot)?;
            }
            "response.completed" | "response.incomplete" => {
                self.finalize_response(event.get("response").unwrap_or(&Value::Null))?;
            }
            "error" => {
                return Err(Box::new(OpenAIResponsesError::Error(format!(
                    "Error Code {}: {}",
                    template(event.get("code")),
                    template(event.get("message"))
                ))));
            }
            "response.failed" => {
                self.saw_terminal_response_event = true;
                let response = event.get("response");
                self.output.raw_stop_reason = response
                    .and_then(|response| response.get("status"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                self.output.json.set_key("rawStopReason");
                let error = response.and_then(|response| response.get("error"));
                let details = response.and_then(|response| response.get("incomplete_details"));
                let reason = details.and_then(|details| details.get("reason"));
                let msg = if let Some(error) = error.filter(|error| truthy(Some(error))) {
                    let code = error.get("code").filter(|code| truthy(Some(code)));
                    let message = error.get("message").filter(|message| truthy(Some(message)));
                    format!(
                        "{}: {}",
                        code.map_or_else(|| "unknown".to_owned(), |code| template(Some(code))),
                        message.map_or_else(
                            || "no message".to_owned(),
                            |message| template(Some(message))
                        )
                    )
                } else if truthy(reason) {
                    format!("incomplete: {}", template(reason))
                } else {
                    "Unknown error (no error details in response)".to_owned()
                };
                return Err(Box::new(OpenAIResponsesError::Error(msg)));
            }
            _ => {}
        }
        Ok(())
    }

    /// The `response.output_item.done` branches after the slot is found or created.
    fn finish_output_item(
        &mut self,
        output_index: &str,
        item: &Value,
        slot: Option<SlotType>,
    ) -> Result<(), OpenAIResponsesError> {
        let item_type = item.get("type").and_then(Value::as_str);
        let content_index = match self.output_slots.get(output_index) {
            Some(slot) => slot.content_index(),
            None => return Ok(()),
        };
        if item_type == Some("reasoning") && slot == Some(SlotType::Thinking) {
            let join = |key: &str| {
                item.get(key)
                    .and_then(Value::as_array)
                    .map(|parts| {
                        parts
                            .iter()
                            .map(|part| match part.get("text") {
                                None | Some(Value::Null) => String::new(),
                                text => template(text),
                            })
                            .collect::<Vec<_>>()
                            .join("\n\n")
                    })
                    .unwrap_or_default()
            };
            let summary_text = join("summary");
            let content_text = join("content");
            let block = thinking_block(self.output, content_index);
            if !summary_text.is_empty() {
                block.thinking = summary_text.into();
            } else if !content_text.is_empty() {
                block.thinking = content_text.into();
            }
            block.thinking_signature = Some(pi_js::try_stringify(item)?.into());
            let thinking = block.thinking.to_string();
            self.reasoning_blocks_by_id.insert(
                item.get("id").and_then(Value::as_str).map(str::to_owned),
                content_index,
            );
            self.stream.push(AssistantMessageEvent::ThinkingEnd {
                content_index,
                content: thinking,
                partial: self.output.clone(),
            });
            self.output_slots.remove(output_index);
        } else if item_type == Some("message") && slot == Some(SlotType::Text) {
            let text = item
                .get("content")
                .and_then(Value::as_array)
                .map(|parts| {
                    parts
                        .iter()
                        .map(|part| {
                            let value =
                                if part.get("type").is_some_and(|kind| kind == "output_text") {
                                    part.get("text")
                                } else {
                                    part.get("refusal")
                                };
                            match value {
                                None | Some(Value::Null) => String::new(),
                                value => template(value),
                            }
                        })
                        .collect::<String>()
                })
                .unwrap_or_default();
            let block = text_block(self.output, content_index);
            block.text = text.into();
            let phase = item.get("phase").filter(|phase| !phase.is_null());
            block.text_signature = Some(encode_text_signature_v1(item.get("id"), phase).into());
            let text = block.text.to_string();
            self.stream.push(AssistantMessageEvent::TextEnd {
                content_index,
                content: text,
                partial: self.output.clone(),
            });
            self.output_slots.remove(output_index);
        } else if item_type == Some("function_call") && slot == Some(SlotType::ToolCall) {
            let Some(ResponsesOutputSlot::ToolCall {
                input: ToolCallInput::Json { arguments },
                ..
            }) = self.output_slots.get_mut(output_index)
            else {
                return Ok(());
            };
            if truthy(item.get("arguments")) {
                arguments.replace(str_field(item, "arguments"));
            }
            let finished = arguments.finish();
            let block = tool_call_block(self.output, content_index);
            block.arguments = finished.arguments.into();
            if finished.arguments_error.is_some() {
                block.arguments_error = finished.arguments_error;
            }
            if let Some(namespace) = item.get("namespace") {
                block.namespace = namespace.as_str().map(str::to_owned);
            }
            let tool_call = block.clone();
            self.unfinished_tool_calls.shift_remove(&content_index);
            self.stream.push(AssistantMessageEvent::ToolcallEnd {
                content_index,
                tool_call,
                partial: self.output.clone(),
            });
            self.output_slots.remove(output_index);
        } else if item_type == Some("custom_tool_call") && slot == Some(SlotType::ToolCall) {
            let Some(ResponsesOutputSlot::ToolCall {
                input: ToolCallInput::Custom(input),
                ..
            }) = self.output_slots.get_mut(output_index)
            else {
                return Ok(());
            };
            let block = tool_call_block(self.output, content_index);
            let json_delta =
                close_custom_input(block, input, item.get("input").and_then(Value::as_str))?;
            self.push_tool_call_delta(content_index, json_delta);
            let block = tool_call_block(self.output, content_index);
            if let Some(namespace) = item.get("namespace") {
                block.namespace = namespace.as_str().map(str::to_owned);
            }
            let tool_call = block.clone();
            self.unfinished_tool_calls.shift_remove(&content_index);
            self.stream.push(AssistantMessageEvent::ToolcallEnd {
                content_index,
                tool_call,
                partial: self.output.clone(),
            });
            self.output_slots.remove(output_index);
        }
        Ok(())
    }
}

pub async fn process_responses_stream<S>(
    openai_stream: S,
    output: &mut AssistantMessage,
    stream: &AssistantMessageEventStream,
    model: &Model,
    options: Option<&OpenAIResponsesStreamOptions>,
) -> Result<(), ProviderError>
where
    S: Stream<Item = Result<ResponseStreamEvent, ProviderError>>,
{
    let mut state = ResponsesStreamState {
        output,
        stream,
        model,
        options,
        saw_terminal_response_event: false,
        output_slots: HashMap::new(),
        unfinished_tool_calls: IndexSet::new(),
        reasoning_blocks_by_id: HashMap::new(),
    };

    let mut openai_stream = pin!(openai_stream);
    while let Some(event) = openai_stream.next().await {
        state.handle_event(event?).await?;
    }
    if !state.saw_terminal_response_event {
        return Err(Box::new(OpenAIResponsesError::Error(
            "OpenAI Responses stream ended before a terminal response event".to_owned(),
        )));
    }
    // The agent runs every tool call in the final message. Refuse to hand over calls whose
    // output_item.done never arrived: their arguments may be cut off or mixed up, e.g. when a
    // non-compliant server omits output_index.
    if state.output.stop_reason == StopReason::ToolUse
        && let Some(&index) = state.unfinished_tool_calls.first()
    {
        let tool_call = tool_call_block(state.output, index);
        return Err(Box::new(OpenAIResponsesError::Error(format!(
            "OpenAI Responses stream completed with an unfinished tool call: {} ({})",
            tool_call.name, tool_call.id
        ))));
    }
    Ok(())
}

/// Record the replayed reasoning items the API withheld from the model, with the reason for each.
/// From GPT-6.2 on, OpenAI removes reasoning that follows an edit of earlier input (`prefix_mismatch`)
/// and reasoning created under another organization, end user, or model. A removal is reported again
/// on every later request that replays the item.
///
/// `turn_boundary` removals are left out: models that use only current-turn reasoning (all models
/// before GPT-5.6) report every earlier turn's reasoning item on every request. That is their normal
/// behavior, and storing it would grow the session quadratically with the conversation.
fn append_reasoning_removals(output: &mut AssistantMessage, transformations: Option<&Value>) {
    // Wire input: older servers and proxies omit the field, and Codex tolerates malformed entries too.
    let Some(Value::Array(transformations)) = transformations else {
        return;
    };
    let removals: Vec<&Value> = transformations
        .iter()
        .filter(|transformation| {
            transformation
                .get("type")
                .is_some_and(|kind| kind == "reasoning")
                && transformation
                    .get("action")
                    .is_some_and(|action| action == "removed")
                && !transformation
                    .get("reason")
                    .is_some_and(|reason| reason == "turn_boundary")
        })
        .collect();
    if removals.is_empty() {
        return;
    }
    let transformations: Vec<Value> = removals
        .into_iter()
        .map(|removal| {
            let mut picked = Map::new();
            for key in ["type", "id", "action", "reason"] {
                if let Some(value) = removal.get(key) {
                    picked.insert(key.to_owned(), pi_js::depth::clone_value(value));
                }
            }
            Value::Object(picked)
        })
        .collect();
    let mut details = JsonObject::new();
    details.insert("transformations".to_owned(), Value::Array(transformations));
    append_assistant_message_diagnostic(
        output,
        AssistantMessageDiagnostic {
            r#type: "openai_input_transformations".to_owned(),
            timestamp: now_ms(),
            error: None,
            details: Some(pi_js::DropDeep(details)),
        },
    );
}

/// `Extract<ToolCallInput, { kind: "custom" }>`.
struct CustomInput {
    property: String,
    buffer: GrammarToolInputJsonBuffer,
    /// `buffer.input` as the content block's arguments show it, sharing its buffer with every partial.
    shown: SharedText,
    /// JSON text of the item's initial input, sent with the first delta.
    unsent: String,
}

/// Stream state of a custom tool call that starts with `initialInput`.
fn custom_input(property: &str, initial_input: &str) -> Result<CustomInput, OpenAIResponsesError> {
    let mut buffer = GrammarToolInputJsonBuffer::default();
    let unsent = append_grammar_tool_input_json_delta(&mut buffer, property, initial_input)?
        .unwrap_or_default();
    Ok(CustomInput {
        property: property.to_owned(),
        shown: SharedText::from(buffer.input.as_str()),
        buffer,
        unsent,
    })
}

/// Append to a streaming custom tool input; returns the matching piece of its JSON arguments text.
fn append_custom_input(
    block: &mut ToolCall,
    input: &mut CustomInput,
    delta: &str,
) -> Result<Option<String>, OpenAIResponsesError> {
    let json_delta =
        append_grammar_tool_input_json_delta(&mut input.buffer, &input.property, delta)?;
    Ok(send_custom_input(block, input, json_delta))
}

/// Close a custom tool input with the provider's complete input, if it sent one.
fn close_custom_input(
    block: &mut ToolCall,
    input: &mut CustomInput,
    final_input: Option<&str>,
) -> Result<Option<String>, OpenAIResponsesError> {
    let json_delta =
        close_grammar_tool_input_json(&mut input.buffer, &input.property, final_input)?;
    Ok(send_custom_input(block, input, json_delta))
}

fn send_custom_input(
    block: &mut ToolCall,
    input: &mut CustomInput,
    json_delta: Option<String>,
) -> Option<String> {
    set_custom_input_arguments(block, input);
    if input.unsent.is_empty() {
        return json_delta;
    }
    let sent = std::mem::take(&mut input.unsent) + json_delta.as_deref().unwrap_or_default();
    Some(sent)
}

/// `block.arguments = { [property]: input }`. Upstream's assignment shares the input string, so the arguments get a
/// `SharedText` that grows by what the input gained: the grammar buffer only ever extends its input.
fn set_custom_input_arguments(block: &mut ToolCall, input: &mut CustomInput) {
    input
        .shown
        .push_str(&input.buffer.input[input.shown.len()..]);
    let mut arguments = SharedObject::new();
    arguments.insert(
        Arc::from(input.property.as_str()),
        SharedJson::String(SharedString::from(input.shown.clone())),
    );
    block.arguments = arguments.into();
}

/// What `mapStopReason` returns.
struct MappedStopReason {
    stop_reason: StopReason,
    error_message: Option<String>,
}

fn map_stop_reason(
    status: Option<&Value>,
    incomplete_reason: Option<&str>,
) -> Result<MappedStopReason, OpenAIResponsesError> {
    let stop = |stop_reason| MappedStopReason {
        stop_reason,
        error_message: None,
    };
    if !truthy(status) {
        return Ok(stop(StopReason::Stop));
    }
    match status.and_then(Value::as_str) {
        Some("completed") => Ok(stop(StopReason::Stop)),
        Some("incomplete") => {
            if incomplete_reason == Some("max_output_tokens") {
                return Ok(stop(StopReason::Length));
            }
            Ok(MappedStopReason {
                stop_reason: StopReason::Error,
                error_message: Some(match incomplete_reason {
                    Some(reason) if !reason.is_empty() => format!("Response incomplete: {reason}"),
                    _ => "Response incomplete without a provider reason".to_owned(),
                }),
            })
        }
        Some("failed" | "cancelled") => Ok(stop(StopReason::Error)),
        // These two are wonky ...
        Some("in_progress" | "queued") => Ok(stop(StopReason::Stop)),
        _ => Err(OpenAIResponsesError::Error(format!(
            "Unhandled stop reason: {}",
            template(status)
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::transcript::normalize_context;

    /// Canned inputs. `EXPECTED` holds what upstream at the pin returns for each, recorded with Node from the oracle's
    /// build (`processResponsesStream` events without their `partial`, the output as `JSON.stringify` writes it, with
    /// diagnostic timestamps set to 0).
    const CASES: &str = r#"{
 "messages": {
  "replays_a_transcript": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":true,"input":["text","image"],"cost":{"input":1,"output":2,"cacheRead":0.5,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"allowed":["openai"],"context":{"systemPrompt":"Be brief.","messages":[{"role":"user","content":"Hi 😀","timestamp":1},{"role":"user","content":[{"type":"text","text":"Look"},{"type":"image","data":"AAAA","mimeType":"image/png"}],"timestamp":2},{"role":"user","content":[],"timestamp":3},{"role":"assistant","api":"openai-responses","provider":"openai","model":"gpt-test","providerThinkingLevel":"high","content":[{"type":"thinking","thinking":"hmm","thinkingSignature":"{\"type\":\"reasoning\",\"id\":\"rs_1\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"hmm\"}],\"encrypted_content\":\"enc\"}"},{"type":"thinking","thinking":"unsigned"},{"type":"text","text":"First","textSignature":"{\"v\":1,\"id\":\"msg_1\",\"phase\":\"commentary\"}"},{"type":"text","text":"Second"},{"type":"text","text":"Legacy","textSignature":"msg_legacy_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},{"type":"toolCall","id":"call_1|fc_1","name":"read","arguments":{"path":"a.txt","n":1.5},"namespace":"files"}],"usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"toolUse","timestamp":4},{"role":"toolResult","toolCallId":"call_1|fc_1","toolName":"read","content":[{"type":"text","text":"file"},{"type":"image","data":"BBBB","mimeType":"image/jpeg"}],"isError":false,"timestamp":5},{"role":"assistant","api":"anthropic-messages","provider":"anthropic","model":"claude","content":[{"type":"thinking","thinking":"foreign thoughts","thinkingSignature":"sig"},{"type":"toolCall","id":"toolu_1|item+/x","name":"read","arguments":{}}],"usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"toolUse","timestamp":6},{"role":"toolResult","toolCallId":"toolu_1|item+/x","toolName":"read","content":[],"isError":false,"timestamp":7},{"role":"assistant","api":"openai-responses","provider":"openai","model":"gpt-other","content":[{"type":"toolCall","id":"call_2|fc_2","name":"read","arguments":{},"namespace":"files"}],"usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"toolUse","timestamp":8},{"role":"toolResult","toolCallId":"call_2|fc_2","toolName":"read","content":[{"type":"image","data":"CCCC","mimeType":"image/png"}],"isError":false,"timestamp":9}]},"options":{"configurationUpdateEffort":"low"}},
  "replays_for_a_text_only_model": {"model":{"id":"gpt-text","name":"GPT Text","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":true,"compat":{"supportsDeveloperRole":false},"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"allowed":[],"context":{"systemPrompt":"Sys","messages":[{"role":"user","content":[{"type":"image","data":"AAAA","mimeType":"image/png"}],"timestamp":1},{"role":"assistant","api":"openai-responses","provider":"openai","model":"gpt-text","content":[{"type":"toolCall","id":"call 1|fc_9","name":"read","arguments":{}}],"usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"toolUse","timestamp":2},{"role":"toolResult","toolCallId":"call 1|fc_9","toolName":"read","content":[{"type":"image","data":"BBBB","mimeType":"image/png"}],"isError":false,"timestamp":3},{"role":"toolResult","toolCallId":"call_x","toolName":"read","content":[{"type":"text","text":"  "}],"isError":false,"timestamp":4}]}},
  "declares_tool_changes_in_place": {"prepare":true,"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":true,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"allowed":["openai"],"context":{"messages":[{"role":"system","content":"Base","toolsAdded":[{"name":"a","description":"A","parameters":{"type":"object","properties":{}}},{"name":"b","description":"B","parameters":{"type":"object","properties":{}}}],"timestamp":1},{"role":"user","content":"one","timestamp":2},{"role":"system","content":"","toolsRemoved":[{"name":"a"},{"name":"b"}],"toolsAdded":[{"name":"b","description":"B2","parameters":{"type":"object","properties":{}}}],"timestamp":3},{"role":"user","content":"two","timestamp":4},{"role":"system","content":"","sections":{"style":"terse","old":null},"toolsAdded":[{"name":"c","description":"C","parameters":{"type":"object","properties":{}}}],"timestamp":5},{"role":"assistant","api":"openai-responses","provider":"openai","model":"gpt-test","providerThinkingLevel":"high","content":[{"type":"text","text":"ok"}],"usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":6},{"role":"assistant","api":"openai-responses","provider":"openai","model":"gpt-test","providerThinkingLevel":"high","content":[{"type":"text","text":"again"}],"usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":7}]},"options":{"supportsMidConvoSystemMessages":true,"supportsAdditionalTools":true,"configurationUpdateEffort":"medium","effortBaseline":"initial","toolOptions":{"strict":null}}},
  "loads_tools_through_tool_search": {"prepare":true,"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":false,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"allowed":["openai"],"context":{"messages":[{"role":"system","content":"Base","toolsAdded":[{"name":"a","description":"A","parameters":{"type":"object","properties":{}}}],"timestamp":1},{"role":"user","content":"one","timestamp":2},{"role":"system","content":"More","toolsAdded":[{"name":"b","description":"B","parameters":{"type":"object","properties":{}}},{"name":"c","description":"C","parameters":{"type":"object","properties":{}}}],"timestamp":3},{"role":"user","content":"two","timestamp":4}]},"options":{"supportsMidConvoSystemMessages":true,"supportsToolSearch":true,"configurationUpdateEffort":"low"}}
 },
 "tools": {
  "converts_tools_with_options": {"tools":[{"name":"plain","description":"Plain","parameters":{"type":"object","properties":{"x":{"type":"string"}}}},{"name":"strict","description":"Strict","parameters":{"type":"object","properties":{"x":{"type":"string"}}},"constrainedSampling":{"type":"json_schema","strict":"prefer"}},{"name":"regex","description":"Regex","parameters":{"type":"object","required":["value"],"properties":{"value":{"type":"string"}}},"constrainedSampling":{"type":"grammar","variants":{"openai_regex":"[0-9]+"}}}],"options":{"strict":true,"supportsOpenAIGrammarTools":true,"toolSearchResult":true}},
  "converts_tools_without_strict_mode": {"tools":[{"name":"plain","description":"Plain","parameters":{"type":"object","properties":{"x":{"type":"string"}}}}],"options":{"supportsStrictMode":false}},
  "rejects_strict_defaults_for_unsupported_schemas": {"tools":[{"name":"bad","description":"Bad","parameters":{"type":"object","properties":{"x":{}}}}],"options":{"strict":true}}
 },
 "streams": {
  "maps_a_completed_response": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":true,"input":["text"],"cost":{"input":1.25,"output":10,"cacheRead":0.125,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"output":{"role":"assistant","content":[],"api":"openai-responses","provider":"openai","model":"gpt-test","usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":1},"events":[{"type":"response.created","response":{"id":"resp_1"}},{"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[]}},{"type":"response.reasoning_summary_text.delta","output_index":0,"delta":"Think"},{"type":"response.reasoning_summary_part.done","output_index":0},{"type":"response.reasoning_summary_text.delta","output_index":0,"delta":"More"},{"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"Think"},{"type":"summary_text","text":"More"}]}},{"type":"response.output_item.added","output_index":1,"item":{"type":"message","id":"msg_1","role":"assistant","content":[],"phase":"commentary"}},{"type":"response.output_text.delta","output_index":1,"delta":"Hel"},{"type":"response.output_text.delta","output_index":1,"delta":"lo"},{"type":"response.refusal.delta","output_index":9,"delta":"ignored"},{"type":"response.output_item.done","output_index":1,"item":{"type":"message","id":"msg_1","role":"assistant","content":[{"type":"output_text","text":"Hello"},{"type":"refusal","refusal":"!"}],"phase":"commentary"}},{"type":"response.output_item.added","output_index":2,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","arguments":""}},{"type":"response.function_call_arguments.delta","output_index":2,"delta":"{\"pa"},{"type":"response.function_call_arguments.delta","output_index":2,"delta":"th\":\"a"},{"type":"response.function_call_arguments.done","output_index":2,"arguments":"{\"path\":\"a.txt\"}"},{"type":"response.output_item.done","output_index":2,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","arguments":"{\"path\":\"a.txt\"}","namespace":"files"}},{"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[{"type":"reasoning","id":"rs_1","encrypted_content":"enc_1"}],"input_transformations":[{"type":"reasoning","id":"rs_0","action":"removed","reason":"prefix_mismatch","extra":1},{"type":"reasoning","id":"rs_t","action":"removed","reason":"turn_boundary"},null],"usage":{"input_tokens":1000,"input_tokens_details":{"cached_tokens":400},"output_tokens":50,"output_tokens_details":{"reasoning_tokens":20},"total_tokens":1050}}}]},
  "maps_max_output_truncation_to_length": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":false,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"output":{"role":"assistant","content":[],"api":"openai-responses","provider":"openai","model":"gpt-test","usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","errorMessage":"old","timestamp":1},"events":[{"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_1","content":[{"type":"output_text","text":"Cut"}],"phase":"final_answer"}},{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}]},
  "maps_other_incomplete_reasons_to_errors": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":false,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"output":{"role":"assistant","content":[],"api":"openai-responses","provider":"openai","model":"gpt-test","usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":1},"events":[{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"content_filter"},"usage":{"input_tokens":10,"input_tokens_details":{"cached_tokens":4,"cache_write_tokens":8},"output_tokens":0,"total_tokens":10}}}]},
  "fails_on_an_unfinished_tool_call": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":false,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"output":{"role":"assistant","content":[],"api":"openai-responses","provider":"openai","model":"gpt-test","usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":1},"events":[{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","arguments":"{\"a\":"}},{"type":"response.output_item.added","output_index":1,"item":{"type":"custom_tool_call","id":"ctc_1","call_id":"call_2","name":"apply","input":""}},{"type":"response.custom_tool_call_input.delta","output_index":1,"delta":"x"},{"type":"response.output_item.done","output_index":1,"item":{"type":"custom_tool_call","id":"ctc_1","call_id":"call_2","name":"apply","input":"xy"}},{"type":"response.completed","response":{"status":"completed"}}]},
  "fails_on_a_stream_without_a_terminal_event": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":false,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"output":{"role":"assistant","content":[],"api":"openai-responses","provider":"openai","model":"gpt-test","usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":1},"events":[{"type":"response.output_text.delta","output_index":0,"delta":"lost"}]},
  "fails_on_an_error_event": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":false,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"output":{"role":"assistant","content":[],"api":"openai-responses","provider":"openai","model":"gpt-test","usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":1},"events":[{"type":"error","code":null,"message":"rate limited"}]},
  "fails_on_a_failed_response": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":false,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"output":{"role":"assistant","content":[],"api":"openai-responses","provider":"openai","model":"gpt-test","usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":1},"events":[{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":""}}}]},
  "fails_on_an_unknown_status": {"model":{"id":"gpt-test","name":"GPT Test","api":"openai-responses","provider":"openai","baseUrl":"https://api.openai.com/v1","reasoning":false,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":128000,"maxTokens":4096},"output":{"role":"assistant","content":[],"api":"openai-responses","provider":"openai","model":"gpt-test","usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":1},"events":[{"type":"response.completed","response":{"status":"paused"}}]}
 }
}"#;
    const EXPECTED: &str = r#"{
 "replays_a_transcript": [{"role":"developer","content":"Be brief."},{"role":"user","content":[{"type":"input_text","text":"Hi 😀"}]},{"role":"user","content":[{"type":"input_text","text":"Look"},{"type":"input_image","detail":"auto","image_url":"data:image/png;base64,AAAA"}]},{"type":"configuration_update","reasoning":{"effort":"high"}},{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"hmm"}],"encrypted_content":"enc"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"First","annotations":[]}],"status":"completed","id":"msg_1","phase":"commentary"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Second","annotations":[]}],"status":"completed","id":"msg_pi_2_1"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Legacy","annotations":[]}],"status":"completed","id":"msg_1hto6n4uxnlk5"},{"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","status":"completed","namespace":"files","arguments":"{\"path\":\"a.txt\",\"n\":1.5}"},{"type":"function_call_output","call_id":"call_1","output":[{"type":"input_text","text":"file"},{"type":"input_image","detail":"auto","image_url":"data:image/jpeg;base64,BBBB"}]},{"type":"function_call","id":"fc_1l2v7du1gnwpc8","call_id":"toolu_1","name":"read","status":"completed","arguments":"{}"},{"type":"function_call_output","call_id":"toolu_1","output":"(no tool output)"},{"type":"function_call","call_id":"call_2","name":"read","status":"completed","arguments":"{}"},{"type":"function_call_output","call_id":"call_2","output":[{"type":"input_image","detail":"auto","image_url":"data:image/png;base64,CCCC"}]},{"type":"configuration_update","reasoning":{"effort":"low"}}],
 "replays_for_a_text_only_model": [{"role":"system","content":"Sys"},{"role":"user","content":[{"type":"input_text","text":"(image omitted: model does not support images)"}]},{"type":"function_call","id":"fc_9","call_id":"call 1","name":"read","status":"completed","arguments":"{}"},{"type":"function_call_output","call_id":"call 1","output":"(tool image omitted: model does not support images)"},{"type":"function_call_output","call_id":"call_x","output":"(no tool output)"}],
 "declares_tool_changes_in_place": {"input":[{"type":"additional_tools","role":"developer","tools":[{"type":"function","name":"a","description":"A","parameters":{"type":"object","properties":{}},"strict":null},{"type":"function","name":"b","description":"B","parameters":{"type":"object","properties":{}},"strict":null}]},{"role":"developer","content":"Base"},{"role":"user","content":[{"type":"input_text","text":"one"}]},{"role":"developer","content":"This is an incremental tools update. Previously declared tools remain available unless explicitly marked unavailable. A tool declared again here is available again, and its latest definition replaces the earlier one."},{"type":"additional_tools","role":"developer","tools":[{"type":"function","name":"b","description":"B2","parameters":{"type":"object","properties":{}},"strict":null}]},{"role":"developer","content":"The following tools are no longer available. Do not call them:\n- a"},{"role":"user","content":[{"type":"input_text","text":"two"}]},{"role":"developer","content":"This is an incremental tools update. Previously declared tools remain available unless explicitly marked unavailable. A tool declared again here is available again, and its latest definition replaces the earlier one.\nStill unavailable: a."},{"type":"additional_tools","role":"developer","tools":[{"type":"function","name":"c","description":"C","parameters":{"type":"object","properties":{}},"strict":null}]},{"role":"developer","content":"Updated system prompt section \"style\":\n\nterse\n\nRemoved system prompt section \"old\"."},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok","annotations":[]}],"status":"completed","id":"msg_pi_4"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"again","annotations":[]}],"status":"completed","id":"msg_pi_5"},{"type":"configuration_update","reasoning":{"effort":"medium"}}],"requestTools":[],"requestEffortBaseline":"high"},
 "loads_tools_through_tool_search": {"input":[{"role":"system","content":"Base"},{"role":"user","content":[{"type":"input_text","text":"one"}]},{"type":"tool_search_call","call_id":"pi_tool_load_1c7h9gx1oaixj5","execution":"client","status":"completed","arguments":{"query":"b c","limit":2}},{"type":"tool_search_output","call_id":"pi_tool_load_1c7h9gx1oaixj5","execution":"client","status":"completed","tools":[{"type":"function","name":"b","description":"B","parameters":{"type":"object","properties":{}},"defer_loading":true,"strict":false},{"type":"function","name":"c","description":"C","parameters":{"type":"object","properties":{}},"defer_loading":true,"strict":false}]},{"role":"system","content":"More"},{"role":"user","content":[{"type":"input_text","text":"two"}]},{"type":"configuration_update","reasoning":{"effort":"low"}}],"requestTools":[{"type":"function","name":"a","description":"A","parameters":{"type":"object","properties":{}},"strict":false}]},
 "converts_tools_with_options": [{"type":"function","name":"plain","description":"Plain","parameters":{"type":"object","properties":{"x":{"anyOf":[{"type":"string"},{"type":"null"}]}},"required":["x"],"additionalProperties":false},"defer_loading":true,"strict":true},{"type":"function","name":"strict","description":"Strict","parameters":{"type":"object","properties":{"x":{"anyOf":[{"type":"string"},{"type":"null"}]}},"required":["x"],"additionalProperties":false},"defer_loading":true,"strict":true},{"type":"custom","name":"regex","description":"Regex","format":{"type":"grammar","syntax":"regex","definition":"[0-9]+"},"defer_loading":true}],
 "converts_tools_without_strict_mode": [{"type":"function","name":"plain","description":"Plain","parameters":{"type":"object","properties":{"x":{"type":"string"}}}}],
 "rejects_strict_defaults_for_unsupported_schemas": {"error":"schemas without a type are unsupported"},
 "maps_a_completed_response": {"events":[{"type":"thinking_start","contentIndex":0},{"type":"thinking_delta","contentIndex":0,"delta":"Think"},{"type":"thinking_delta","contentIndex":0,"delta":"\n\n"},{"type":"thinking_delta","contentIndex":0,"delta":"More"},{"type":"thinking_end","contentIndex":0,"content":"Think\n\nMore"},{"type":"text_start","contentIndex":1},{"type":"text_delta","contentIndex":1,"delta":"Hel"},{"type":"text_delta","contentIndex":1,"delta":"lo"},{"type":"text_end","contentIndex":1,"content":"Hello!"},{"type":"toolcall_start","contentIndex":2},{"type":"toolcall_delta","contentIndex":2,"delta":"{\"pa"},{"type":"toolcall_delta","contentIndex":2,"delta":"th\":\"a"},{"type":"toolcall_delta","contentIndex":2,"delta":".txt\"}"},{"type":"toolcall_end","contentIndex":2,"toolCall":{"type":"toolCall","id":"call_1|fc_1","name":"read","arguments":{"path":"a.txt"},"namespace":"files"}}],"output":"{\"role\":\"assistant\",\"content\":[{\"type\":\"thinking\",\"thinking\":\"Think\\n\\nMore\",\"thinkingSignature\":\"{\\\"type\\\":\\\"reasoning\\\",\\\"id\\\":\\\"rs_1\\\",\\\"summary\\\":[{\\\"type\\\":\\\"summary_text\\\",\\\"text\\\":\\\"Think\\\"},{\\\"type\\\":\\\"summary_text\\\",\\\"text\\\":\\\"More\\\"}],\\\"encrypted_content\\\":\\\"enc_1\\\"}\"},{\"type\":\"text\",\"text\":\"Hello!\",\"textSignature\":\"{\\\"v\\\":1,\\\"id\\\":\\\"msg_1\\\",\\\"phase\\\":\\\"commentary\\\"}\"},{\"type\":\"toolCall\",\"id\":\"call_1|fc_1\",\"name\":\"read\",\"arguments\":{\"path\":\"a.txt\"},\"namespace\":\"files\"}],\"api\":\"openai-responses\",\"provider\":\"openai\",\"model\":\"gpt-test\",\"usage\":{\"input\":600,\"output\":50,\"cacheRead\":400,\"cacheWrite\":0,\"reasoning\":20,\"totalTokens\":1050,\"cost\":{\"input\":0.00075,\"output\":0.0005,\"cacheRead\":0.000049999999999999996,\"cacheWrite\":0,\"total\":0.0013,\"totalFromProvider\":false}},\"stopReason\":\"toolUse\",\"timestamp\":1,\"responseId\":\"resp_1\",\"diagnostics\":[{\"type\":\"openai_input_transformations\",\"timestamp\":0,\"details\":{\"transformations\":[{\"type\":\"reasoning\",\"id\":\"rs_0\",\"action\":\"removed\",\"reason\":\"prefix_mismatch\"}]}}],\"rawStopReason\":\"completed\"}"},
 "maps_max_output_truncation_to_length": {"events":[{"type":"text_start","contentIndex":0},{"type":"text_end","contentIndex":0,"content":"Cut"}],"output":"{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"Cut\",\"textSignature\":\"{\\\"v\\\":1,\\\"id\\\":\\\"msg_1\\\",\\\"phase\\\":\\\"final_answer\\\"}\"}],\"api\":\"openai-responses\",\"provider\":\"openai\",\"model\":\"gpt-test\",\"usage\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"totalTokens\":0,\"cost\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"total\":0,\"totalFromProvider\":false}},\"stopReason\":\"length\",\"timestamp\":1,\"rawStopReason\":\"incomplete.max_output_tokens\"}"},
 "maps_other_incomplete_reasons_to_errors": {"events":[],"output":"{\"role\":\"assistant\",\"content\":[],\"api\":\"openai-responses\",\"provider\":\"openai\",\"model\":\"gpt-test\",\"usage\":{\"input\":0,\"output\":0,\"cacheRead\":4,\"cacheWrite\":8,\"reasoning\":0,\"totalTokens\":10,\"cost\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"total\":0,\"totalFromProvider\":false}},\"stopReason\":\"error\",\"timestamp\":1,\"rawStopReason\":\"incomplete.content_filter\",\"errorMessage\":\"Response incomplete: content_filter\"}"},
 "fails_on_an_unfinished_tool_call": {"error":"OpenAI Responses stream completed with an unfinished tool call: read (call_1|fc_1)","events":[{"type":"toolcall_start","contentIndex":0},{"type":"toolcall_start","contentIndex":1},{"type":"toolcall_delta","contentIndex":1,"delta":"{\"input\":\"x"},{"type":"toolcall_delta","contentIndex":1,"delta":"y\"}"},{"type":"toolcall_end","contentIndex":1,"toolCall":{"type":"toolCall","id":"call_2|ctc_1","name":"apply","arguments":{"input":"xy"}}}],"output":"{\"role\":\"assistant\",\"content\":[{\"type\":\"toolCall\",\"id\":\"call_1|fc_1\",\"name\":\"read\",\"arguments\":{}},{\"type\":\"toolCall\",\"id\":\"call_2|ctc_1\",\"name\":\"apply\",\"arguments\":{\"input\":\"xy\"}}],\"api\":\"openai-responses\",\"provider\":\"openai\",\"model\":\"gpt-test\",\"usage\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"totalTokens\":0,\"cost\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"total\":0,\"totalFromProvider\":false}},\"stopReason\":\"toolUse\",\"timestamp\":1,\"rawStopReason\":\"completed\"}"},
 "fails_on_a_stream_without_a_terminal_event": {"error":"OpenAI Responses stream ended before a terminal response event","events":[],"output":"{\"role\":\"assistant\",\"content\":[],\"api\":\"openai-responses\",\"provider\":\"openai\",\"model\":\"gpt-test\",\"usage\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"totalTokens\":0,\"cost\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"total\":0}},\"stopReason\":\"stop\",\"timestamp\":1}"},
 "fails_on_an_error_event": {"error":"Error Code null: rate limited","events":[],"output":"{\"role\":\"assistant\",\"content\":[],\"api\":\"openai-responses\",\"provider\":\"openai\",\"model\":\"gpt-test\",\"usage\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"totalTokens\":0,\"cost\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"total\":0}},\"stopReason\":\"stop\",\"timestamp\":1}"},
 "fails_on_a_failed_response": {"error":"server_error: no message","events":[],"output":"{\"role\":\"assistant\",\"content\":[],\"api\":\"openai-responses\",\"provider\":\"openai\",\"model\":\"gpt-test\",\"usage\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"totalTokens\":0,\"cost\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"total\":0}},\"stopReason\":\"stop\",\"timestamp\":1,\"rawStopReason\":\"failed\"}"},
 "fails_on_an_unknown_status": {"error":"Unhandled stop reason: paused","events":[],"output":"{\"role\":\"assistant\",\"content\":[],\"api\":\"openai-responses\",\"provider\":\"openai\",\"model\":\"gpt-test\",\"usage\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"totalTokens\":0,\"cost\":{\"input\":0,\"output\":0,\"cacheRead\":0,\"cacheWrite\":0,\"total\":0,\"totalFromProvider\":false}},\"stopReason\":\"stop\",\"timestamp\":1,\"rawStopReason\":\"paused\"}"}
}"#;

    fn case(group: &str, name: &str) -> Value {
        let cases: Value = serde_json::from_str(CASES).unwrap();
        cases[group][name].clone()
    }

    fn expected(name: &str) -> Value {
        let expected: Value = serde_json::from_str(EXPECTED).unwrap();
        expected[name].clone()
    }

    fn string_map(value: &Value) -> Option<IndexMap<String, String>> {
        value.as_object().map(|map| {
            map.iter()
                .map(|(key, value)| (key.clone(), value.as_str().unwrap().to_owned()))
                .collect()
        })
    }

    fn tools_options(options: &Value) -> Option<ConvertResponsesToolsOptions> {
        options.as_object()?;
        Some(ConvertResponsesToolsOptions {
            strict: options.get("strict").map(Value::as_bool),
            supports_strict_mode: options.get("supportsStrictMode").and_then(Value::as_bool),
            supports_openai_grammar_tools: options
                .get("supportsOpenAIGrammarTools")
                .and_then(Value::as_bool),
            tool_search_result: options.get("toolSearchResult").and_then(Value::as_bool),
        })
    }

    fn prepare_options(options: &Value) -> Option<PrepareResponsesPromptOptions> {
        options.as_object()?;
        let flag = |key: &str| options.get(key).and_then(Value::as_bool);
        Some(PrepareResponsesPromptOptions {
            base: ConvertResponsesMessagesOptions {
                grammar_tool_input_properties: string_map(&options["grammarToolInputProperties"]),
                supports_mid_convo_system_messages: flag("supportsMidConvoSystemMessages"),
                supports_additional_tools: flag("supportsAdditionalTools"),
                supports_tool_search: flag("supportsToolSearch"),
                tool_options: tools_options(&options["toolOptions"]),
                configuration_update_effort: options["configurationUpdateEffort"]
                    .as_str()
                    .map(str::to_owned),
            },
            effort_baseline: (options["effortBaseline"] == "initial")
                .then_some(EffortBaseline::Initial),
        })
    }

    /// Runs a `messages` case as upstream's recorder does: `prepareResponsesPrompt` when it says `prepare`, otherwise
    /// `convertResponsesMessages`.
    fn run_messages_case(name: &str) -> Value {
        let case = case("messages", name);
        let model: Model = pi_js::from_value(case["model"].clone()).unwrap();
        let context = normalize_context(&pi_js::from_value(case["context"].clone()).unwrap());
        let allowed: HashSet<String> = case["allowed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|provider| provider.as_str().unwrap().to_owned())
            .collect();
        let options = prepare_options(&case["options"]);
        let result = if case["prepare"] == true {
            prepare_responses_prompt(&model, &context, &allowed, options.as_ref()).map(|prompt| {
                let mut value =
                    json!({ "input": prompt.input, "requestTools": prompt.request_tools });
                if let Some(baseline) = prompt.request_effort_baseline {
                    value["requestEffortBaseline"] = Value::String(baseline);
                }
                value
            })
        } else {
            convert_responses_messages(
                &model,
                &context,
                &allowed,
                options.as_ref().map(|o| &o.base),
            )
            .map(Value::Array)
        };
        result.unwrap_or_else(|error| json!({ "error": error.to_string() }))
    }

    fn run_tools_case(name: &str) -> Value {
        let case = case("tools", name);
        let tools: Vec<Tool> = pi_js::from_value(case["tools"].clone()).unwrap();
        convert_responses_tools(&tools, tools_options(&case["options"]).as_ref())
            .map(Value::Array)
            .unwrap_or_else(|error| json!({ "error": error.to_string() }))
    }

    async fn run_stream_case(name: &str) -> Value {
        let case = case("streams", name);
        let model: Model = pi_js::from_value(case["model"].clone()).unwrap();
        let mut output: AssistantMessage = pi_js::from_value(case["output"].clone()).unwrap();
        let events: Vec<Value> = pi_js::from_value(case["events"].clone()).unwrap();
        let stream = AssistantMessageEventStream::new();
        let result = process_responses_stream(
            futures::stream::iter(events.into_iter().map(Ok)),
            &mut output,
            &stream,
            &model,
            None,
        )
        .await;
        stream.end(None);
        let mut pushed = Vec::new();
        let mut iter = stream.iter();
        while let Some(event) = iter.next().await {
            let mut event = serde_json::to_value(event).unwrap();
            event.as_object_mut().unwrap().remove("partial");
            pushed.push(event);
        }
        for diagnostic in output.diagnostics.iter_mut().flatten() {
            diagnostic.timestamp = 0.0;
        }
        let mut value = Map::new();
        if let Err(error) = result {
            value.insert("error".to_owned(), Value::String(error.to_string()));
        }
        value.insert("events".to_owned(), Value::Array(pushed));
        value.insert(
            "output".to_owned(),
            Value::String(pi_js::stringify(&serde_json::to_value(&output).unwrap())),
        );
        Value::Object(value)
    }

    #[track_caller]
    fn assert_same(name: &str, actual: Value) {
        assert_eq!(
            pi_js::stringify(&actual),
            pi_js::stringify(&expected(name)),
            "{name}"
        );
    }

    #[test]
    fn replays_a_transcript() {
        assert_same(
            "replays_a_transcript",
            run_messages_case("replays_a_transcript"),
        );
    }

    #[test]
    fn replays_for_a_text_only_model() {
        assert_same(
            "replays_for_a_text_only_model",
            run_messages_case("replays_for_a_text_only_model"),
        );
    }

    #[test]
    fn declares_tool_changes_in_place() {
        assert_same(
            "declares_tool_changes_in_place",
            run_messages_case("declares_tool_changes_in_place"),
        );
    }

    #[test]
    fn loads_tools_through_tool_search() {
        assert_same(
            "loads_tools_through_tool_search",
            run_messages_case("loads_tools_through_tool_search"),
        );
    }

    #[test]
    fn converts_tools_with_options() {
        assert_same(
            "converts_tools_with_options",
            run_tools_case("converts_tools_with_options"),
        );
    }

    #[test]
    fn converts_tools_without_strict_mode() {
        assert_same(
            "converts_tools_without_strict_mode",
            run_tools_case("converts_tools_without_strict_mode"),
        );
    }

    #[test]
    fn rejects_strict_defaults_for_unsupported_schemas() {
        assert_same(
            "rejects_strict_defaults_for_unsupported_schemas",
            run_tools_case("rejects_strict_defaults_for_unsupported_schemas"),
        );
    }

    #[tokio::test]
    async fn maps_a_completed_response() {
        assert_same(
            "maps_a_completed_response",
            run_stream_case("maps_a_completed_response").await,
        );
    }

    #[tokio::test]
    async fn maps_max_output_truncation_to_length() {
        assert_same(
            "maps_max_output_truncation_to_length",
            run_stream_case("maps_max_output_truncation_to_length").await,
        );
    }

    #[tokio::test]
    async fn maps_other_incomplete_reasons_to_errors() {
        // Upstream appends `rawStopReason` and then `errorMessage` to the message object; a Rust message writes the
        // fields it did not read in declaration order, `errorMessage` first. The values are the same.
        let name = "maps_other_incomplete_reasons_to_errors";
        let actual = run_stream_case(name).await;
        let expected = expected(name);
        assert_eq!(actual["events"], expected["events"]);
        let output = |value: &Value| json_parse(value["output"].as_str().unwrap()).unwrap();
        assert_eq!(output(&actual), output(&expected));
    }

    #[tokio::test]
    async fn fails_on_an_unfinished_tool_call() {
        assert_same(
            "fails_on_an_unfinished_tool_call",
            run_stream_case("fails_on_an_unfinished_tool_call").await,
        );
    }

    #[tokio::test]
    async fn fails_on_a_stream_without_a_terminal_event() {
        assert_same(
            "fails_on_a_stream_without_a_terminal_event",
            run_stream_case("fails_on_a_stream_without_a_terminal_event").await,
        );
    }

    #[tokio::test]
    async fn fails_on_an_error_event() {
        assert_same(
            "fails_on_an_error_event",
            run_stream_case("fails_on_an_error_event").await,
        );
    }

    #[tokio::test]
    async fn fails_on_a_failed_response() {
        assert_same(
            "fails_on_a_failed_response",
            run_stream_case("fails_on_a_failed_response").await,
        );
    }

    #[tokio::test]
    async fn fails_on_an_unknown_status() {
        assert_same(
            "fails_on_an_unknown_status",
            run_stream_case("fails_on_an_unknown_status").await,
        );
    }

    #[test]
    fn normalizes_id_parts_per_utf16_code_unit() {
        assert_eq!(normalize_id_part("a\u{1F600}b"), "a__b");
        assert_eq!(normalize_id_part("call.1__"), "call_1");
        assert_eq!(normalize_id_part(&"x".repeat(70)), "x".repeat(64));
    }

    /// The request input for a transcript holding blocks of types pi-ai does not model is upstream's: a user block
    /// that is not text goes as an image, such as the agent app's `file` attachment without `data`, a tool result
    /// leaves it out of its text and images, and an assistant block of another type is not replayed. An image block
    /// without `data`, as the agent app stores an image it keeps in a file, sends `base64,undefined`.
    #[test]
    fn blocks_of_unknown_types_convert_as_upstream() {
        let file = serde_json::json!({
            "type": "file", "file": "594f5228.csv", "name": "Visa.csv", "mimeType": "text/csv", "size": 83080,
            "number": 1,
        });
        let stored_image = serde_json::json!({
            "type": "image", "file": "6120a32e.png", "mimeType": "image/png", "width": 1200, "height": 830,
        });
        let usage = serde_json::json!({
            "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        });
        let model = serde_json::json!({
            "id": "gpt-test", "name": "GPT Test", "api": "openai-responses", "provider": "openai",
            "baseUrl": "https://api.openai.com/v1", "reasoning": true, "input": ["text", "image"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }, "contextWindow": 128000,
            "maxTokens": 4096,
        });
        let context = serde_json::json!({
            "systemPrompt": "Be brief.",
            "messages": [
                { "role": "user", "content": [{ "type": "text", "text": "see" }, file, stored_image], "timestamp": 1 },
                {
                    "role": "assistant", "api": "openai-responses", "provider": "openai", "model": "gpt-test",
                    "content": [
                        { "type": "serverToolUse", "id": "s1" },
                        { "type": "toolCall", "id": "call_1|fc_1", "name": "read", "arguments": {} },
                    ],
                    "usage": usage, "stopReason": "toolUse", "timestamp": 2,
                },
                {
                    "role": "toolResult", "toolCallId": "call_1|fc_1", "toolName": "read",
                    "content": [{ "type": "text", "text": "read" }, file, stored_image], "isError": false,
                    "timestamp": 3,
                },
            ],
        });
        let oracle = pi_oracle::Oracle::shared();
        let transcript = oracle
            .call(
                "packages/ai/dist/utils/transcript.js",
                "normalizeContext",
                std::slice::from_ref(&context),
            )
            .unwrap();
        let expected = oracle
            .call(
                "packages/ai/dist/api/openai-responses-shared.js",
                "convertResponsesMessages",
                &[
                    model.clone(),
                    transcript,
                    serde_json::json!({ "$oracle": "Set", "values": ["openai"] }),
                ],
            )
            .unwrap();
        let model: Model = pi_js::from_value(model).unwrap();
        let context = normalize_context(&pi_js::from_value(context).unwrap());
        let allowed = HashSet::from(["openai".to_owned()]);
        let input = convert_responses_messages(&model, &context, &allowed, None).unwrap();
        assert_eq!(
            pi_js::to_string(&input).unwrap(),
            pi_js::stringify(&expected)
        );
    }

    /// Partials share the text and arguments their stream grows: every delta's partial shows a prefix of one buffer,
    /// so streaming costs time and memory linear in the length (upstream's events share one message object).
    #[tokio::test]
    async fn partials_share_the_text_and_tool_input_they_stream() {
        let model: Model = pi_js::from_value(json!({
            "id": "gpt-test", "name": "GPT Test", "api": "openai-responses", "provider": "openai",
            "baseUrl": "https://api.openai.com/v1", "reasoning": false, "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 128000, "maxTokens": 4096,
        }))
        .unwrap();
        let mut output: AssistantMessage = pi_js::from_value(json!({
            "role": "assistant", "content": [], "api": "openai-responses", "provider": "openai", "model": "gpt-test",
            "usage": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 } },
            "stopReason": "stop", "timestamp": 1,
        }))
        .unwrap();
        let mut events = vec![json!({
            "type": "response.output_item.added", "output_index": 0,
            "item": { "type": "message", "id": "msg_1", "role": "assistant", "content": [] },
        })];
        events.extend((0..100).map(|index| {
            json!({ "type": "response.output_text.delta", "output_index": 0, "delta": format!("t{index} ") })
        }));
        events.push(json!({
            "type": "response.output_item.added", "output_index": 1,
            "item": { "type": "custom_tool_call", "call_id": "call_1", "id": "ctc_1", "name": "apply", "input": "" },
        }));
        events.extend((0..100).map(|index| {
            json!({ "type": "response.custom_tool_call_input.delta", "output_index": 1, "delta": format!("i{index} ") })
        }));
        events.push(json!({
            "type": "response.output_item.added", "output_index": 2,
            "item": { "type": "function_call", "id": "fc_1", "call_id": "call_2", "name": "write", "arguments": "" },
        }));
        events.push(json!({
            "type": "response.function_call_arguments.delta", "output_index": 2, "delta": "{\"content\":\"",
        }));
        events.extend((0..100).map(|index| {
            json!({ "type": "response.function_call_arguments.delta", "output_index": 2, "delta": format!("a{index} ") })
        }));
        let stream = AssistantMessageEventStream::new();
        process_responses_stream(
            futures::stream::iter(events.into_iter().map(Ok)),
            &mut output,
            &stream,
            &model,
            None,
        )
        .await
        .unwrap_err();
        stream.end(None);

        // The address of the text each partial shows, per streamed string.
        let mut texts = Vec::new();
        let mut inputs = Vec::new();
        let mut contents = Vec::new();
        let mut iter = stream.iter();
        while let Some(event) = iter.next().await {
            match event {
                AssistantMessageEvent::TextDelta { partial, .. } => {
                    let AssistantContent::Text(block) = &partial.content[0] else {
                        panic!("a text block");
                    };
                    texts.push((block.text.as_ptr(), block.text.len()));
                }
                AssistantMessageEvent::ToolcallDelta {
                    content_index,
                    partial,
                    ..
                } => {
                    let AssistantContent::ToolCall(block) = &partial.content[content_index] else {
                        panic!("a tool call block");
                    };
                    let (key, collect) = if content_index == 1 {
                        ("input", &mut inputs)
                    } else {
                        ("content", &mut contents)
                    };
                    let Some(text) = block.arguments.get(key).and_then(SharedJson::as_string)
                    else {
                        continue;
                    };
                    let shown = text.shared_text();
                    collect.push((shown.as_ptr(), shown.len()));
                }
                _ => {}
            }
        }
        for streamed in [&texts, &inputs, &contents] {
            assert!(streamed.len() >= 99, "{}", streamed.len());
            // Each partial shows a longer prefix; buffers move only when they double.
            let buffers = streamed
                .windows(2)
                .filter(|pair| pair[0].0 != pair[1].0)
                .count();
            assert!(streamed.windows(2).all(|pair| pair[0].1 < pair[1].1));
            assert!(buffers <= 10, "{buffers} buffers");
        }
    }
}
