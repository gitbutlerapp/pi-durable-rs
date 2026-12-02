//! Port of packages/ai/src/api/anthropic-messages.ts at upstream 0b251093e.
//!
//! Deviations:
//! - No Anthropic SDK. Upstream uses `@anthropic-ai/sdk` 0.129.0 only to send the request (`client.beta.messages
//!   .create(body).asResponse()`) and parses the SSE body itself. [`AnthropicClient`] at the end of this file sends the
//!   request the SDK sends: `POST <baseUrl>/v1/messages?beta=true`, the body without `betas`, `user_profile_id` and
//!   `workspace_id` as `JSON.stringify` writes it, `betas` joined with "," in `anthropic-beta`, and the SDK's default
//!   headers (`accept`, `user-agent`, `x-stainless-*`, `anthropic-version`, `anthropic-dangerous-direct-browser-access`,
//!   `content-type`) merged as its `buildHeaders` merges them. Its HTTP errors are [`AnthropicApiError`] with the SDK's
//!   message (`makeMessage`), a failed fetch is the SDK's `APIConnectionError` (`SdkError::connection_error`), and a
//!   timed out fetch its `APIConnectionTimeoutError`.
//! - `X-Stainless-Runtime` is `node` and `X-Stainless-Runtime-Version` the Node version of the port's dev shell
//!   ([`NODE_RUNTIME_VERSION`]): requests with a Claude subscription must look like Claude Code, which runs on Node.
//! - `options.client` (a pre-built SDK client such as `AnthropicVertex`) does not exist: there is no SDK.
//! - Workload identity federation (`getAnthropicFederation`) is resolved as upstream resolves it, but the token
//!   exchange the SDK performs is not ported: a request that would use it fails with [`FEDERATION_NOT_PORTED`].
//! - `AnthropicOptions` is `ProviderStreamOptions` with the Anthropic options in `extra` under upstream's names
//!   (`thinkingEnabled`, `thinkingBudgetTokens`, `effort`, `thinkingDisplay`, `interleavedThinking`, `toolChoice`);
//!   [`AnthropicOptions::from_provider_options`] reads them.
//! - Request params, messages, tools and stream events are `serde_json::Value`s with the API's field names, built in
//!   upstream's key order. A wire field upstream reads from a missing object reads as absent instead of throwing a
//!   `TypeError`.
//! - `streamSimple` throws synchronously when request auth is missing; Rust returns a stream that ends with that
//!   error, as the lazy wrapper upstream's callers go through turns the throw into one.
//! - The final message writes its keys in the order upstream's object gets them (`role` ... `timestamp`, then the
//!   fields in the order the stream sets them): [`OutputKeys`] records each key the stream sets in the message's
//!   `MessageJson` (types.rs).
//! - An aborted body read fails with the `AbortError` undici gives (`This operation was aborted`).
//! - `hasCopilotVisionInput` and `buildCopilotDynamicHeaders` come from api/github-copilot-headers.ts, and
//!   `isOpenRouterModel` and `applyOpenRouterReportedCost` from utils/openrouter-cost.ts; sync/paths.toml has no task
//!   for either file yet (phase 7), so the parts this file needs are at its end.
//! - Content blocks of a type the unions do not name (`Unknown`) go down the branches upstream's code gives them: an
//!   unknown user or tool result block is sent as an image block without `media_type` and `data` (they are
//!   `undefined`), its `text` joins a text-only tool result as `undefined` joins (empty), and an unknown assistant
//!   block is skipped.

use std::collections::{HashMap, HashSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use bytes::Bytes;
use futures::{Stream, StreamExt};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::abort::{AbortReason, AbortSignal, DomException};
use serde_json::{Map, Value, json};

use crate::api::constrained_sampling::{
    get_json_schema_tool_parameters, prefers_json_schema_strict_sampling,
    resolve_json_schema_strict_sampling,
};
use crate::api::simple_options::{
    adjust_max_tokens_for_thinking, build_base_options, clamp_max_tokens_to_context,
};
use crate::api::strict_tool_limits::{
    has_exceeded_strict_tool_limits, is_strict_tool_limit_error_message,
    mark_strict_tool_limits_exceeded,
};
use crate::api::transform_messages::{split_error_tool_result_images, transform_messages};
use crate::env_api_keys::{
    ANTHROPIC_FEDERATION_RULE_ID_ENV, ANTHROPIC_IDENTITY_TOKEN_FILE_ENV,
    ANTHROPIC_ORGANIZATION_ID_ENV, ANTHROPIC_SERVICE_ACCOUNT_ID_ENV, ANTHROPIC_WORKSPACE_ID_ENV,
};
use crate::models::calculate_cost;
use crate::providers::model_schema::{CacheRetention, ModelCost, ThinkingLevel};
use crate::session_resources::register_session_resource_cleanup;
use crate::types::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    FetchFunction, ImageContent, JsonObject, Message, MessageJson, Model, ProviderEnv,
    ProviderError, ProviderHeaders, ProviderResponse, ProviderStreamOptions, SimpleStreamOptions,
    StopReason, StreamOptions, TextContent, TextOrImageContent, ThinkingContent, Tool, ToolCall,
    ToolCallArguments, ToolChoice, ToolResultMessage, TranscriptContext, Usage, UsageCost,
    UserMessageContent, global_fetch,
};
use crate::utils::diagnostics::{AssistantMessageDiagnostic, DiagnosticErrorInfo};
use crate::utils::error_body::{SdkError, with_cause_detail};
use crate::utils::event_stream::lazy_stream;
use crate::utils::hash::short_hash;
use crate::utils::headers::headers_to_record;
use crate::utils::identity::{ClientIdentity, ClientIdentityTarget, get_identity_headers};
use crate::utils::json_parse::{json_parse, parse_json_with_repair};
use crate::utils::provider_env::get_provider_env_value;
use crate::utils::provider_retry::{
    AsProviderError, ProviderErrorFields, ProviderRetryError, ProviderRetryOptions,
    retry_provider_request,
};
use crate::utils::sanitize_unicode::sanitize_surrogates;
use crate::utils::sse::{ServerSentEvent, SseDecoder};
use crate::utils::streaming_json::ToolCallArgumentsStream;
use crate::utils::text::{get_system_message_text, render_system_message_update};
use crate::utils::transcript::{get_current_tools, get_initial_system_message, resolve_transcript};

/// `CacheControlEphemeral`: `{ type: "ephemeral", ttl? }`.
type CacheControlEphemeral = Value;
/// `MessageCreateParamsStreaming`: the request params as pi builds them.
type MessageCreateParamsStreaming = JsonObject;
/// `BetaMessageParam`.
type MessageParam = Value;
/// `BetaContentBlockParam`.
type ContentBlockParam = Value;
/// `BetaTool`.
type BetaTool = Value;
/// `BetaRawMessageStreamEvent`.
type RawMessageStreamEvent = Value;

/// `throw new Error(message)` of this module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnthropicError(pub String);

impl fmt::Display for AnthropicError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for AnthropicError {}

fn error(message: impl Into<String>) -> ProviderError {
    Box::new(AnthropicError(message.into()))
}

/// The message of a request that needs workload identity federation, whose token exchange the SDK performs.
pub const FEDERATION_NOT_PORTED: &str =
    "Anthropic workload identity federation is not supported by the Rust port";

/// JavaScript truthiness of a JSON value.
fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0 && !n.is_nan()),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// `model.compat?.[key]`, `None` for `undefined` and `null` (what `??` replaces).
fn compat_value<'a>(model: &'a Model, key: &str) -> Option<&'a Value> {
    model
        .compat
        .as_ref()
        .and_then(|compat| compat.get(key))
        .filter(|value| !value.is_null())
}

/// `model.compat?.[key] === true`.
fn compat_is_true(model: &Model, key: &str) -> bool {
    compat_value(model, key) == Some(&Value::Bool(true))
}

/// `model.compat?.[key] ?? fallback`, as a condition.
fn compat_flag(model: &Model, key: &str, fallback: bool) -> bool {
    compat_value(model, key).map_or(fallback, truthy)
}

/// `Date.now()`.
fn now_ms() -> f64 {
    pi_js::globals::date_now()
}

/// Resolve cache retention preference.
/// Defaults to "short" and uses PI_CACHE_RETENTION for backward compatibility.
fn resolve_cache_retention(
    cache_retention: Option<CacheRetention>,
    env: Option<&ProviderEnv>,
) -> CacheRetention {
    if let Some(cache_retention) = cache_retention {
        return cache_retention;
    }
    if get_provider_env_value("PI_CACHE_RETENTION", env).as_deref() == Some("long") {
        return CacheRetention::Long;
    }
    CacheRetention::Short
}

struct CacheControl {
    #[allow(
        dead_code,
        reason = "upstream returns it; this file reads only the cache control"
    )]
    retention: CacheRetention,
    cache_control: Option<CacheControlEphemeral>,
}

fn get_cache_control(
    model: &Model,
    cache_retention: Option<CacheRetention>,
    env: Option<&ProviderEnv>,
) -> CacheControl {
    let retention = resolve_cache_retention(cache_retention, env);
    if retention == CacheRetention::None {
        return CacheControl {
            retention,
            cache_control: None,
        };
    }
    let ttl = retention == CacheRetention::Long
        && get_anthropic_compat(model).supports_long_cache_retention;
    let mut cache_control = json!({ "type": "ephemeral" });
    if ttl {
        cache_control["ttl"] = json!("1h");
    }
    CacheControl {
        retention,
        cache_control: Some(cache_control),
    }
}

// Stealth mode: Mimic Claude Code's tool naming exactly
const CLAUDE_CODE_VERSION: &str = "2.1.322";

// Claude Code 2.x tool names (canonical casing)
// Source: https://cchistory.mariozechner.at/data/prompts-2.1.11.md
// To update: https://github.com/badlogic/cchistory
const CLAUDE_CODE_TOOLS: [&str; 17] = [
    "Read",
    "Write",
    "Edit",
    "Bash",
    "Grep",
    "Glob",
    "AskUserQuestion",
    "EnterPlanMode",
    "ExitPlanMode",
    "KillShell",
    "NotebookEdit",
    "Skill",
    "Task",
    "TaskOutput",
    "TodoWrite",
    "WebFetch",
    "WebSearch",
];

static CC_TOOL_LOOKUP: LazyLock<HashMap<String, &'static str>> = LazyLock::new(|| {
    CLAUDE_CODE_TOOLS
        .iter()
        .map(|tool| (tool.to_lowercase(), *tool))
        .collect()
});

// Convert tool name to CC canonical casing if it matches (case-insensitive)
fn to_claude_code_name(name: &str) -> String {
    CC_TOOL_LOOKUP
        .get(&name.to_lowercase())
        .map_or_else(|| name.to_owned(), |tool| (*tool).to_owned())
}

fn from_claude_code_name(name: &str, tools: Option<&[Tool]>) -> String {
    if let Some(tools) = tools
        && !tools.is_empty()
    {
        let lower_name = name.to_lowercase();
        if let Some(matched_tool) = tools
            .iter()
            .find(|tool| tool.name.to_lowercase() == lower_name)
        {
            return matched_tool.name.clone();
        }
    }
    name.to_owned()
}

/// `{ type: "image", source: { type: "base64", media_type, data } }` from an image block's `mimeType` and `data`;
/// `None` is `undefined`, which `JSON.stringify` leaves out.
fn image_block(media_type: Option<Value>, data: Option<Value>) -> ContentBlockParam {
    let mut source = Map::new();
    source.insert("type".to_owned(), json!("base64"));
    if let Some(media_type) = media_type {
        source.insert("media_type".to_owned(), media_type);
    }
    if let Some(data) = data {
        source.insert("data".to_owned(), data);
    }
    json!({ "type": "image", "source": Value::Object(source) })
}

fn convert_image_block(image: &ImageContent) -> ContentBlockParam {
    image_block(
        Some(Value::String(image.mime_type.clone())),
        // `data: block.data`: an image read without `data` sends a source without it.
        image.data.clone().map(Value::String),
    )
}

/// `convertImageBlock(block)` of a block that is no text block: an image, or a block of an unknown type, whose
/// `mimeType` and `data` are whatever it holds.
fn convert_non_text_block(block: &TextOrImageContent) -> ContentBlockParam {
    match block {
        TextOrImageContent::Image(image) => convert_image_block(image),
        TextOrImageContent::Unknown(value) => {
            image_block(value.get("mimeType").cloned(), value.get("data").cloned())
        }
        // Callers send text blocks as text.
        TextOrImageContent::Text(_) => image_block(None, None),
    }
}

/// `(c as TextContent).text` in `Array.prototype.join`: `undefined` and `null` join as empty strings.
fn join_text(block: &TextOrImageContent) -> String {
    match block {
        TextOrImageContent::Text(text) => text.text.to_string(),
        TextOrImageContent::Image(_) => String::new(),
        TextOrImageContent::Unknown(value) => match value.get("text") {
            None | Some(Value::Null) => String::new(),
            Some(text) => pi_js::abort::json_string(text),
        },
    }
}

/// Convert content blocks to Anthropic API format
fn convert_content_blocks(content: &[TextOrImageContent]) -> Value {
    // If only text blocks, return as concatenated string for simplicity
    let has_images = content
        .iter()
        .any(|c| matches!(c, TextOrImageContent::Image(_)));
    if !has_images {
        return Value::String(sanitize_surrogates(
            &content.iter().map(join_text).collect::<Vec<_>>().join("\n"),
        ));
    }

    // If we have images, convert to content block array
    let mut blocks: Vec<Value> = content
        .iter()
        .map(|block| match block {
            TextOrImageContent::Text(text) => {
                json!({ "type": "text", "text": sanitize_surrogates(&text.text) })
            }
            other => convert_non_text_block(other),
        })
        .collect();

    // If only images (no text), add placeholder text block
    let has_text = blocks.iter().any(|b| b["type"] == "text");
    if !has_text {
        blocks.insert(0, json!({ "type": "text", "text": "(see attached image)" }));
    }

    Value::Array(blocks)
}

/// `"low" | "medium" | "high" | "xhigh" | "max"`. A string: a model's `thinkingLevelMap` may map a level to any
/// string, which upstream sends as it is.
pub type AnthropicEffort = String;

/// `"summarized" | "omitted"`.
pub type AnthropicThinkingDisplay = String;

const FINE_GRAINED_TOOL_STREAMING_BETA: &str = "fine-grained-tool-streaming-2025-05-14";
const INTERLEAVED_THINKING_BETA: &str = "interleaved-thinking-2025-05-14";
const SERVER_SIDE_FALLBACK_BETA: &str = "server-side-fallback-2026-07-01";
const MID_CONVERSATION_OUTPUT_CONFIG_BETA: &str = "mid-conversation-output-config-2026-07-01";
const THINKING_BINDING_CONTROLS_BETA: &str = "thinking-binding-controls-2026-08-01";
const INLINE_TOOLS_BETA: &str = "inline-tools-2026-09-15";
const MESSAGE_THREADS_BETA: &str = "message-threads-2026-08-12";

/// Stable deferred tool declared whenever native tool changes are in use. Anthropic adds
/// hidden prompt scaffolding for mid-conversation tool changes; declaring this placeholder
/// from the first request keeps that scaffolding in the cached prefix, so the first tool
/// change does not invalidate the cache (measured: full miss without it). It is never
/// activated and the model cannot see it.
fn deferred_tool_placeholder() -> BetaTool {
    json!({
        "name": "__pi_deferred_placeholder__",
        "description": "Reserved placeholder. Never available. Never call this.",
        "input_schema": { "type": "object", "properties": {}, "required": [] },
        "defer_loading": true,
    })
}

/// `model.compat?.allowedFallbackModels`, when it is a list.
fn allowed_fallback_models(model: &Model) -> &[Value] {
    compat_value(model, "allowedFallbackModels")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn should_use_server_side_fallback_beta(model: &Model) -> bool {
    !allowed_fallback_models(model).is_empty()
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AnthropicCompat {
    supports_eager_tool_input_streaming: bool,
    supports_long_cache_retention: bool,
    send_session_affinity_headers: bool,
    session_affinity_format: Option<String>,
    supports_cache_control_on_tools: bool,
    supports_temperature: bool,
    allow_empty_signature: bool,
    supports_strict_tools: bool,
    supports_mid_convo_system_messages: bool,
    supports_mid_convo_tool_changes: bool,
    supports_message_threads: bool,
}

fn get_anthropic_compat(model: &Model) -> AnthropicCompat {
    let is_open_router = model.provider == "openrouter" || model.base_url.contains("openrouter.ai");
    AnthropicCompat {
        supports_eager_tool_input_streaming: compat_flag(
            model,
            "supportsEagerToolInputStreaming",
            true,
        ),
        supports_long_cache_retention: compat_flag(model, "supportsLongCacheRetention", true),
        send_session_affinity_headers: compat_flag(
            model,
            "sendSessionAffinityHeaders",
            is_open_router,
        ),
        session_affinity_format: match compat_value(model, "sessionAffinityFormat") {
            Some(value) => Some(pi_js::abort::json_string(value)),
            None => is_open_router.then(|| "openrouter".to_owned()),
        },
        supports_cache_control_on_tools: compat_flag(model, "supportsCacheControlOnTools", true),
        supports_temperature: compat_flag(model, "supportsTemperature", true),
        allow_empty_signature: compat_flag(model, "allowEmptySignature", false),
        supports_strict_tools: compat_flag(model, "supportsStrictTools", false),
        supports_mid_convo_system_messages: compat_flag(
            model,
            "supportsMidConvoSystemMessages",
            false,
        ),
        supports_mid_convo_tool_changes: compat_flag(model, "supportsMidConvoToolChanges", false),
        // Gateways that drop unknown request fields would silently turn a `continue` into a request
        // without the earlier conversation, so the default is limited to Anthropic's own endpoint.
        // Widen or remove this restriction once proxies generally forward the `thread` field.
        supports_message_threads: compat_flag(
            model,
            "supportsMessageThreads",
            model.base_url.contains("api.anthropic.com"),
        ),
    }
}

// Message threads: the server keeps the conversation of a thread, so a request can continue
// from the previous reply and send only the new messages. pi still builds the full request;
// `prepareThreadRequest()` compares it with the previous request of the session and sends
// only the new part when nothing earlier changed.
//
// `ThreadParam` is `{ type: "create" } | { type: "continue", previous_message_id }`, and `ThreadedParams` the params
// with an optional `thread`: both are JSON here.
type ThreadedParams = JsonObject;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ThreadEntry {
    /// Number of messages in the last full request as sent plus the converted reply.
    prefix_count: usize,
    /// `hashThreadPrefix()` of the request's settings and those messages.
    prefix_hash: String,
    /// Id of the reply to continue from.
    reply_id: String,
}

/// `ThreadEntry | "off"`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum ThreadState {
    Entry(ThreadEntry),
    Off,
}

/// Per session: where the next request can continue, or "off" after the endpoint rejected threads.
static THREAD_STATE: LazyLock<Mutex<IndexMap<String, ThreadState>>> = LazyLock::new(|| {
    // `registerSessionResourceCleanup` at module load: registered with the state's first use, when there is
    // first something to clean up.
    let _unregister = register_session_resource_cleanup(Arc::new(|session_id| {
        let mut state = THREAD_STATE.lock();
        match session_id {
            Some(session_id) if !session_id.is_empty() => {
                state.shift_remove(session_id);
            }
            _ => state.clear(),
        }
        Ok(())
    }));
    Mutex::new(IndexMap::new())
});
const MAX_THREAD_STATE_ENTRIES: usize = 10_000;

/// Rejections of a `continue` that a new thread fixes: expired, raced, or a fixed setting changed.
const NEW_THREAD_ERRORS: [&str; 4] = [
    "thread_not_found",
    "thread_already_continued",
    "thread_continue_in_flight",
    "thread_fingerprint_mismatch",
];

/// Sets a session's thread state, keeping at most `MAX_THREAD_STATE_ENTRIES` sessions.
///
/// State is normally freed by `cleanupSessionResources(sessionId)` when a session ends, as pi's
/// coding agent does. The cap bounds memory for library users that never call it, for example a
/// server passing a new `sessionId` per conversation. Dropping the least recently updated session
/// is cheap: its thread has most likely expired on the server already (after a few minutes idle),
/// and otherwise its next request just starts a new thread.
fn set_thread_state(session_id: &str, value: ThreadState) {
    let mut state = THREAD_STATE.lock();
    // Re-insert so Map order stays oldest-first for the cap.
    state.shift_remove(session_id);
    state.insert(session_id.to_owned(), value);
    if state.len() > MAX_THREAD_STATE_ENTRIES {
        state.shift_remove_index(0);
    }
}

/// The value `JSON.stringify(messages, replacer)` of `hashThreadPrefix` writes: without `cache_control`, and string
/// `content` as one text block.
fn normalize_thread_messages(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(normalize_thread_messages).collect()),
        Value::Object(object) => Value::Object(
            object
                .iter()
                .filter(|(key, _)| key.as_str() != "cache_control")
                .map(|(key, value)| {
                    let value = match value {
                        Value::String(text) if key == "content" => {
                            json!([{ "type": "text", "text": text }])
                        }
                        value => normalize_thread_messages(value),
                    };
                    (key.clone(), value)
                })
                .collect(),
        ),
        value => value.clone(),
    }
}

/// Hash of everything a `continue` builds on: the settings that must stay the same within a thread
/// and the messages the server already holds.
///
/// - Settings, as sent: the endpoint (a thread exists on one endpoint only), and the fixed request
///   fields. A `continue` omits `system` and `tools` and the server keeps the thread's own, so only
///   this check can notice a change to them, including their cache markers. The server rejects
///   changes to the other fields with `thread_fingerprint_mismatch`; checking them here saves that
///   rejected request. A fixed field missing here costs only that rejection, which also starts a
///   new thread.
/// - Messages, normalized so messages that mean the same to the API hash the same.
fn hash_thread_prefix(
    model: &Model,
    params: &MessageCreateParamsStreaming,
    messages: &[Value],
) -> String {
    let field = |key: &str| params.get(key).cloned().unwrap_or(Value::Null);
    let settings = pi_js::stringify(&json!([
        model.provider,
        model.base_url,
        field("model"),
        field("system"),
        field("tools"),
        field("thinking"),
        field("output_config"),
        field("tool_choice"),
        field("betas"),
        field("fallbacks"),
    ]));
    // Cache markers don't change what a message means, but they move: pi puts one on the newest
    // message, so the message that had it in the last request has none in this one. Extensions
    // may add markers anywhere too.
    // To attach that marker, the newest user message's string content is sent as one text block;
    // the next request sends the same message as a string: "hi" vs [{ type: "text", text: "hi" }].
    let conversation =
        pi_js::stringify(&normalize_thread_messages(&Value::Array(messages.to_vec())));
    short_hash(&(settings + &conversation))
}

#[derive(Clone, Debug)]
struct PreparedThreadRequest {
    session_id: String,
    body: ThreadedParams,
}

fn params_messages(params: &MessageCreateParamsStreaming) -> &[Value] {
    params
        .get("messages")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn create_thread_request(
    session_id: &str,
    params: &MessageCreateParamsStreaming,
) -> PreparedThreadRequest {
    let mut body = params.clone();
    body.insert("thread".to_owned(), json!({ "type": "create" }));
    PreparedThreadRequest {
        session_id: session_id.to_owned(),
        body,
    }
}

fn prepare_thread_request(
    model: &Model,
    session_id: &str,
    params: &MessageCreateParamsStreaming,
) -> Option<PreparedThreadRequest> {
    // Checked and removed under one lock, as upstream does in one synchronous step, so a concurrent
    // request cannot continue the same reply.
    let mut state = THREAD_STATE.lock();
    match state.get(session_id) {
        Some(ThreadState::Off) => return None,
        Some(ThreadState::Entry(entry)) => {
            let messages = params_messages(params);
            if messages.len() > entry.prefix_count
                && hash_thread_prefix(model, params, &messages[..entry.prefix_count])
                    == entry.prefix_hash
            {
                let entry = entry.clone();
                // Each reply can be continued once; deleting also keeps a concurrent request from trying.
                state.shift_remove(session_id);
                drop(state);
                let mut body = params.clone();
                body.shift_remove("system");
                body.shift_remove("tools");
                body.insert(
                    "messages".to_owned(),
                    Value::Array(messages[entry.prefix_count..].to_vec()),
                );
                body.insert(
                    "thread".to_owned(),
                    json!({ "type": "continue", "previous_message_id": entry.reply_id }),
                );
                return Some(PreparedThreadRequest {
                    body,
                    session_id: session_id.to_owned(),
                });
            }
        }
        None => {}
    }
    Some(create_thread_request(session_id, params))
}

/// The `error_code` Anthropic puts in `error.details` of thread rejections.
fn get_thread_error_code(error: &AnthropicApiError) -> Option<String> {
    error
        .error
        .as_ref()?
        .get("error")?
        .get("details")?
        .get("error_code")?
        .as_str()
        .map(str::to_owned)
}

/// The response of a sent request and the thread request that produced it, if any.
struct SentRequest {
    response: reqwest::Response,
    thread: Option<PreparedThreadRequest>,
}

/// Sends a thread request. A rejection about the thread (never a started stream) is resent once in
/// full: as a new thread when the old one can't be continued, or without `thread` when the endpoint
/// can't use threads, which also turns threads off for the session. Other errors are passed on.
/// Returns the response and the thread request that produced it, if any.
async fn send_thread_request(
    thread: PreparedThreadRequest,
    params: &MessageCreateParamsStreaming,
    send: &Sender<'_>,
    output: &mut AssistantMessage,
    keys: &mut OutputKeys,
    signal: Option<&AbortSignal>,
) -> Result<SentRequest, ProviderError> {
    let error = match send.send(&thread.body).await {
        Ok(response) => {
            return Ok(SentRequest {
                response,
                thread: Some(thread),
            });
        }
        Err(error) => error,
    };
    if signal.is_some_and(AbortSignal::aborted) {
        return Err(error);
    }
    let Some(api_error) = error.downcast_ref::<AnthropicApiError>() else {
        return Err(error);
    };
    let error_code = get_thread_error_code(api_error);
    let start_new_thread = error_code
        .as_deref()
        .is_some_and(|code| NEW_THREAD_ERRORS.contains(&code));
    // The endpoint can't use threads: it can't thread this request, or it doesn't know the
    // `thread` field and rejects it without a code ("thread: Extra inputs are not permitted"),
    // e.g. with an `anthropic-beta` header that lacks the threads beta.
    let threads_unsupported = error_code.as_deref() == Some("thread_unsupported_request")
        || (error_code.is_none()
            && api_error.status == Some(400.0)
            && api_error.message.contains("thread"));
    // Any other error (prompt too long, unknown model, strict tool limits, ...) is not about the
    // thread, and resending would only fail again.
    if !start_new_thread && !threads_unsupported {
        return Err(error);
    }
    // Recorded before the resend, so a failed resend keeps it.
    let reason = error_code.clone().unwrap_or_else(|| {
        api_error
            .status
            .map_or_else(|| "undefined".to_owned(), pi_js::number_to_string)
    });
    append_diagnostic(
        output,
        keys,
        AssistantMessageDiagnostic {
            r#type: "anthropic_thread_fallback".to_owned(),
            timestamp: now_ms(),
            error: Some(DiagnosticErrorInfo {
                message: api_error.message.clone(),
                ..DiagnosticErrorInfo::default()
            }),
            details: Some(pi_js::DropDeep(object(json!({ "reason": reason })))),
        },
    );
    if start_new_thread {
        let created = create_thread_request(&thread.session_id, params);
        let response = send.send(&created.body).await?;
        return Ok(SentRequest {
            response,
            thread: Some(created),
        });
    }
    // With the threads beta, a request without `thread` is a normal request.
    let response = send.send(params).await?;
    set_thread_state(&thread.session_id, ThreadState::Off);
    Ok(SentRequest {
        response,
        thread: None,
    })
}

/// Records where the session's next request can continue: after `output`, the clean reply to the
/// thread request `thread`, whose full request was `params`.
fn record_thread_reply(
    model: &Model,
    thread: &PreparedThreadRequest,
    params: &MessageCreateParamsStreaming,
    output: &AssistantMessage,
    is_oauth: bool,
    allow_empty_signature: bool,
) -> Result<(), ProviderError> {
    // `responseModel` is set only when a fallback model answered; the server does not store those
    // replies, so they cannot be continued.
    let (Some(response_id), None) = (&output.response_id, &output.response_model) else {
        return Ok(());
    };
    // Convert the reply like the next request will, keeping only the assistant message
    // (transformMessages adds placeholder results for trailing tool calls).
    let transformed = transform_messages(
        &[Message::Assistant(output.clone())],
        model,
        Some(&normalize_tool_call_id_for),
    );
    let reply: Vec<Value> = convert_messages(
        &transformed,
        is_oauth,
        None,
        allow_empty_signature,
        None,
        None,
    )?
    .messages
    .into_iter()
    .filter(|message| message["role"] == "assistant")
    .collect();
    let mut prefix = params_messages(params).to_vec();
    prefix.extend(reply);
    set_thread_state(
        &thread.session_id,
        ThreadState::Entry(ThreadEntry {
            prefix_count: prefix.len(),
            prefix_hash: hash_thread_prefix(model, params, &prefix),
            reply_id: response_id.clone(),
        }),
    );
    Ok(())
}

/// `AnthropicOptions extends StreamOptions`.
#[derive(Clone, Default)]
pub struct AnthropicOptions {
    pub base: StreamOptions,
    /// Enable extended thinking.
    /// For adaptive thinking models: the model decides when/how much to think.
    /// For older models: uses budget-based thinking with thinkingBudgetTokens.
    /// Default: undefined (thinking is omitted unless `streamSimple()` maps
    /// a simple reasoning level to this option, or callers set it explicitly).
    pub thinking_enabled: Option<bool>,
    /// Token budget for extended thinking (older models only).
    /// Ignored for adaptive thinking models.
    /// Default: 1024 when `thinkingEnabled` is true and no budget is provided.
    pub thinking_budget_tokens: Option<f64>,
    /// Effort level for adaptive thinking models.
    /// Controls how much thinking Claude allocates:
    /// - "max": Always thinks with no constraints (Opus 4.6 only)
    /// - "xhigh": Highest reasoning level (Opus 4.7+, Fable 5)
    /// - "high": Always thinks, deep reasoning
    /// - "medium": Moderate thinking, may skip for simple queries
    /// - "low": Minimal thinking, skips for simple tasks
    ///
    /// Ignored for older models.
    /// Default: omitted unless `streamSimple()` maps a simple reasoning
    /// level to this option.
    pub effort: Option<AnthropicEffort>,
    /// Controls how thinking content is returned in API responses.
    /// - "summarized": Thinking blocks contain summarized thinking text.
    /// - "omitted": Thinking blocks return an empty thinking field; the encrypted
    ///   signature still travels back for multi-turn continuity. Use for faster
    ///   time-to-first-text-token when your UI does not surface thinking.
    ///
    /// Note: Anthropic's API default for Claude Opus 4.7 and Claude Mythos Preview
    /// is "omitted". We default to "summarized" here to keep behavior consistent
    /// with older Claude 4 models. Set this explicitly to "omitted" to opt in.
    /// Default: "summarized" when thinking is enabled.
    pub thinking_display: Option<AnthropicThinkingDisplay>,
    /// Whether to request the interleaved thinking beta header for non-adaptive
    /// thinking models. Adaptive thinking models have interleaved thinking built in,
    /// so the header is skipped for them regardless of this setting.
    /// Default: true.
    pub interleaved_thinking: Option<bool>,
    /// Anthropic tool choice behavior. String values map to Anthropic's built-in
    /// choices; `{ type: "tool", name }` forces a specific tool.
    /// Default: omitted (Anthropic default behavior, currently equivalent to auto).
    pub tool_choice: Option<Value>,
}

impl std::ops::Deref for AnthropicOptions {
    type Target = StreamOptions;

    fn deref(&self) -> &StreamOptions {
        &self.base
    }
}

impl AnthropicOptions {
    /// The Anthropic options of `options.extra`, under upstream's names.
    pub fn from_provider_options(options: ProviderStreamOptions) -> Self {
        let extra = &options.extra;
        let string = |key: &str| extra.get(key).and_then(Value::as_str).map(str::to_owned);
        let flag = |key: &str| extra.get(key).and_then(Value::as_bool);
        Self {
            thinking_enabled: flag("thinkingEnabled"),
            thinking_budget_tokens: extra.get("thinkingBudgetTokens").and_then(Value::as_f64),
            effort: string("effort"),
            thinking_display: string("thinkingDisplay"),
            interleaved_thinking: flag("interleavedThinking"),
            tool_choice: extra
                .get("toolChoice")
                .filter(|value| !value.is_null())
                .cloned(),
            base: options.base,
        }
    }
}

fn merge_headers(header_sources: &[Option<&ProviderHeaders>]) -> ProviderHeaders {
    let mut merged = ProviderHeaders::new();
    for headers in header_sources.iter().flatten() {
        for (name, value) in headers.iter() {
            merged.insert(name.clone(), value.clone());
        }
    }
    merged
}

fn to_provider_headers<'a>(
    headers: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> ProviderHeaders {
    headers
        .into_iter()
        .map(|(name, value)| (name.clone(), Some(value.clone())))
        .collect()
}

fn has_header(headers: Option<&ProviderHeaders>, name: &str) -> bool {
    let Some(headers) = headers else {
        return false;
    };
    let expected = name.to_lowercase();
    headers.iter().any(|(key, value)| {
        key.to_lowercase() == expected
            && value
                .as_deref()
                .is_some_and(|value| !pi_js::trim(value).is_empty())
    })
}

fn has_request_auth(api_key: Option<&str>, headers: Option<&ProviderHeaders>) -> bool {
    api_key.is_some_and(|api_key| !api_key.is_empty())
        || has_header(headers, "authorization")
        || has_header(headers, "x-api-key")
        || has_header(headers, "cf-aig-authorization")
}

fn assert_request_auth(
    provider: &str,
    api_key: Option<&str>,
    headers: Option<&ProviderHeaders>,
) -> Result<(), ProviderError> {
    if !has_request_auth(api_key, headers) {
        return Err(error(format!("No API key for provider: {provider}")));
    }
    Ok(())
}

/// `AnthropicFederationConfig`: the SDK's `config` option.
pub type AnthropicFederationConfig = Value;

/// Workload identity federation config from the ANTHROPIC_* variables the
/// Anthropic SDK documents; the SDK performs the token exchange and refresh.
/// Only for the anthropic provider, since the exchange is an Anthropic API
/// endpoint, and only when no key or auth header was resolved.
///
/// Public because the SDK client that would receive the config is not ported: tests read the config here.
pub fn get_anthropic_federation(
    model: &Model,
    api_key: Option<&str>,
    headers: Option<&ProviderHeaders>,
    env: Option<&ProviderEnv>,
) -> Option<AnthropicFederationConfig> {
    if model.provider != "anthropic" || has_request_auth(api_key, headers) {
        return None;
    }
    let federation_rule_id = get_provider_env_value(ANTHROPIC_FEDERATION_RULE_ID_ENV, env)
        .filter(|value| !value.is_empty())?;
    let organization_id = get_provider_env_value(ANTHROPIC_ORGANIZATION_ID_ENV, env)
        .filter(|value| !value.is_empty())?;
    let identity_token_file = get_provider_env_value(ANTHROPIC_IDENTITY_TOKEN_FILE_ENV, env)
        .filter(|value| !value.is_empty())?;
    let mut config = Map::new();
    config.insert("organization_id".to_owned(), json!(organization_id));
    if let Some(workspace_id) = get_provider_env_value(ANTHROPIC_WORKSPACE_ID_ENV, env) {
        config.insert("workspace_id".to_owned(), json!(workspace_id));
    }
    let mut authentication = Map::new();
    authentication.insert("type".to_owned(), json!("oidc_federation"));
    authentication.insert("federation_rule_id".to_owned(), json!(federation_rule_id));
    if let Some(service_account_id) = get_provider_env_value(ANTHROPIC_SERVICE_ACCOUNT_ID_ENV, env)
    {
        authentication.insert("service_account_id".to_owned(), json!(service_account_id));
    }
    authentication.insert(
        "identity_token".to_owned(),
        json!({ "source": "file", "path": identity_token_file }),
    );
    config.insert("authentication".to_owned(), Value::Object(authentication));
    Some(Value::Object(config))
}

const ANTHROPIC_MESSAGE_EVENTS: [&str; 6] = [
    "message_start",
    "message_delta",
    "message_stop",
    "content_block_start",
    "content_block_delta",
    "content_block_stop",
];

type BodyStream = Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;

/// `iterateSseMessages` and `iterateAnthropicEvents`: the Anthropic events of a response's SSE body, one per
/// [`AnthropicEvents::next`] call.
struct AnthropicEvents {
    body: BodyStream,
    sse: SseDecoder,
    /// The events of the last chunk not yet yielded, as `yield* sse.push(value)` yields them one by one.
    pending: VecDeque<ServerSentEvent>,
    body_ended: bool,
    finished: bool,
    signal: Option<AbortSignal>,
    saw_message_start: bool,
    saw_message_end: bool,
}

impl AnthropicEvents {
    fn new(response: reqwest::Response, signal: Option<AbortSignal>) -> Self {
        Self {
            body: Box::pin(response.bytes_stream()),
            sse: SseDecoder::new(),
            pending: VecDeque::new(),
            body_ended: false,
            finished: false,
            signal,
            saw_message_start: false,
            saw_message_end: false,
        }
    }

    async fn next(&mut self) -> Result<Option<RawMessageStreamEvent>, ProviderError> {
        loop {
            while let Some(sse) = self.pending.pop_front() {
                if sse.event.as_deref() == Some("error") {
                    return Err(error(sse.data));
                }

                if !ANTHROPIC_MESSAGE_EVENTS.contains(&sse.event.as_deref().unwrap_or("")) {
                    continue;
                }

                return match parse_json_with_repair(&sse.data) {
                    Ok(event) => {
                        if event["type"] == "message_start" {
                            self.saw_message_start = true;
                        } else if event["type"] == "message_stop" {
                            self.saw_message_end = true;
                        }
                        Ok(Some(event))
                    }
                    Err(parse_error) => Err(error(format!(
                        "Could not parse Anthropic SSE event {}: {}; data={}; raw={}",
                        sse.event.as_deref().unwrap_or("undefined"),
                        parse_error,
                        sse.data,
                        sse.raw.join("\\n"),
                    ))),
                };
            }

            if self.body_ended {
                if self.finished {
                    return Ok(None);
                }
                self.finished = true;
                if self.saw_message_start && !self.saw_message_end {
                    return Err(error("Anthropic stream ended before message_stop"));
                }
                return Ok(None);
            }

            if self.signal.as_ref().is_some_and(AbortSignal::aborted) {
                return Err(error("Request was aborted"));
            }

            let chunk = match &self.signal {
                None => self.body.next().await,
                Some(signal) => tokio::select! {
                    chunk = self.body.next() => chunk,
                    () = signal.wait() => {
                        return Err(Box::new(DomException::new(
                            "This operation was aborted",
                            "AbortError",
                        )));
                    }
                },
            };
            match chunk {
                Some(Ok(bytes)) => self.pending.extend(self.sse.push(&bytes)),
                Some(Err(body_error)) => {
                    return Err(Box::new(SdkError::terminated(&body_error)));
                }
                None => {
                    self.pending.extend(self.sse.end());
                    self.body_ended = true;
                }
            }
        }
    }
}

/// The keys of the message a stream builds, in the order upstream's object gets them (crate docs, deviations).
struct OutputKeys(Vec<&'static str>);

impl OutputKeys {
    fn new() -> Self {
        Self(vec![
            "role",
            "content",
            "api",
            "provider",
            "model",
            "usage",
            "stopReason",
            "timestamp",
        ])
    }

    /// Records that `key` is set on `output`; a key it did not have goes last.
    fn set(&mut self, output: &mut AssistantMessage, key: &'static str) {
        if !self.0.contains(&key) {
            self.0.push(key);
        }
        output.json = MessageJson::with_key_order(self.0.iter().copied());
    }
}

fn append_diagnostic(
    output: &mut AssistantMessage,
    keys: &mut OutputKeys,
    diagnostic: AssistantMessageDiagnostic,
) {
    crate::utils::diagnostics::append_assistant_message_diagnostic(output, diagnostic);
    keys.set(output, "diagnostics");
}

fn object(value: Value) -> JsonObject {
    match value {
        Value::Object(object) => object,
        _ => JsonObject::new(),
    }
}

/// `value || 0` of a token count.
fn tokens_or_zero(value: Option<&Value>) -> f64 {
    value
        .and_then(Value::as_f64)
        .filter(|n| *n != 0.0 && !n.is_nan())
        .unwrap_or(0.0)
}

/// `value != null` of a token count.
fn tokens(value: Option<&Value>) -> Option<f64> {
    value.and_then(Value::as_f64)
}

/// The abort reason `signal.throwIfAborted()` throws, as a thrown error.
#[derive(Debug)]
struct AbortReasonError(AbortReason);

impl fmt::Display for AbortReasonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_error() {
            return fmt::Display::fmt(&self.0, f);
        }
        // `JSON.stringify(error)` of a thrown value that is no error.
        if let Some(text) = self.0.downcast_ref::<String>() {
            return f.write_str(&pi_js::stringify(&Value::String(text.clone())));
        }
        if let Some(text) = self.0.downcast_ref::<&str>() {
            return f.write_str(&pi_js::stringify(&Value::String((*text).to_owned())));
        }
        if let Some(value) = self.0.downcast_ref::<Value>() {
            return f.write_str(&pi_js::stringify(value));
        }
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for AbortReasonError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0.as_error().and_then(|error| error.source())
    }
}

fn throw_if_aborted(signal: Option<&AbortSignal>) -> Result<(), ProviderError> {
    match signal.map(AbortSignal::throw_if_aborted) {
        Some(Err(reason)) => Err(Box::new(AbortReasonError(reason))),
        _ => Ok(()),
    }
}

/// `send(body)`: one request through the provider retries.
struct Sender<'a> {
    client: &'a AnthropicClient,
    request_options: RequestOptions,
    options: Option<&'a AnthropicOptions>,
    model: &'a Model,
}

impl Sender<'_> {
    async fn send(&self, body: &ThreadedParams) -> Result<reqwest::Response, ProviderError> {
        let on_response = self.options.and_then(|options| options.on_response.clone());
        let model = self.model.clone();
        let retry_options = ProviderRetryOptions {
            max_retries: self.options.and_then(|options| options.max_retries),
            max_retry_delay_ms: self.options.and_then(|options| options.max_retry_delay_ms),
            signal: self.options.and_then(|options| options.signal.clone()),
            no_retry_statuses: None,
            on_error_response: Some(Box::new(move |error_response| {
                let on_response = on_response.clone();
                let model = model.clone();
                Box::pin(async move {
                    match on_response {
                        Some(on_response) => on_response(error_response, &model).await,
                        None => Ok(()),
                    }
                })
            })),
        };
        retry_provider_request(
            || self.client.create_message(body, &self.request_options),
            &retry_options,
        )
        .await
        .map_err(|error| match error {
            ProviderRetryError::Request(error) => error.into_provider_error(),
            ProviderRetryError::Aborted => Box::new(SdkError {
                name: "AbortError".to_owned(),
                ..SdkError::new("Request aborted")
            }) as ProviderError,
            ProviderRetryError::RetryDelay(message) => error_box(message),
            ProviderRetryError::OnErrorResponse(error) => error,
        })
    }
}

fn error_box(message: String) -> ProviderError {
    error(message)
}

/// An open content block of the stream, by Anthropic block index.
struct OpenBlock {
    content_index: usize,
    arguments: Option<ToolCallArgumentsStream>,
}

/// The key of an Anthropic block index in `openBlocks`, as a `Map` compares numbers.
fn block_key(index: &Value) -> String {
    match index {
        Value::Number(number) => pi_js::number_to_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::Null => "null".to_owned(),
        other => pi_js::stringify(other),
    }
}

fn string_field(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_owned)
}

pub fn stream(
    model: &Model,
    context: &TranscriptContext,
    options: Option<ProviderStreamOptions>,
) -> AssistantMessageEventStream {
    stream_anthropic(
        model,
        context,
        options.map(AnthropicOptions::from_provider_options),
    )
}

/// `stream` with typed Anthropic options.
pub fn stream_anthropic(
    model: &Model,
    context: &TranscriptContext,
    options: Option<AnthropicOptions>,
) -> AssistantMessageEventStream {
    let stream = AssistantMessageEventStream::new();
    let compat = get_anthropic_compat(model);
    let normalized_context =
        resolve_transcript(context, Some(compat.supports_mid_convo_system_messages));
    let current_tools = get_current_tools(&normalized_context.messages);

    let events = stream.clone();
    let model = model.clone();
    tokio::spawn(async move {
        let mut output = AssistantMessage {
            api: model.api.clone(),
            provider: model.provider.clone(),
            model: model.id.clone(),
            usage: Usage {
                cost: UsageCost::default(),
                ..Usage::default()
            },
            stop_reason: StopReason::Pending,
            timestamp: now_ms(),
            ..AssistantMessage::default()
        };
        let mut keys = OutputKeys::new();
        keys.set(&mut output, "timestamp");

        let result = run_stream(
            &model,
            &normalized_context,
            &current_tools,
            &compat,
            options.as_ref(),
            &mut output,
            &mut keys,
            &events,
        )
        .await;
        if let Err(error) = result {
            let signal = options.as_ref().and_then(|options| options.signal.as_ref());
            output.stop_reason = if signal.is_some_and(AbortSignal::aborted) {
                StopReason::Aborted
            } else {
                StopReason::Error
            };
            output.error_message = Some(with_cause_detail(&*error));
            keys.set(&mut output, "errorMessage");
            events.push(AssistantMessageEvent::Error {
                reason: output.stop_reason,
                error: output,
            });
            events.end(None);
        }
    });

    stream
}

#[allow(
    clippy::too_many_arguments,
    reason = "the state upstream's closure shares"
)]
async fn run_stream(
    model: &Model,
    normalized_context: &TranscriptContext,
    current_tools: &[Tool],
    compat: &AnthropicCompat,
    options: Option<&AnthropicOptions>,
    output: &mut AssistantMessage,
    keys: &mut OutputKeys,
    stream: &AssistantMessageEventStream,
) -> Result<(), ProviderError> {
    let signal = options.and_then(|options| options.signal.as_ref());
    let mut usage_model = model.clone();
    // The transformations the response lists, which nest as deep as `JSON.parse` reads.
    let mut input_transformations: Option<pi_js::DropDeep> = None;
    let cache_retention = resolve_cache_retention(
        options.and_then(|options| options.cache_retention),
        options.and_then(|options| options.env.as_ref()),
    );
    let cache_session_id = if cache_retention == CacheRetention::None {
        None
    } else {
        options.and_then(|options| options.session_id.clone())
    };
    // Session whose requests may use threads; undefined when threads don't apply. Sessions where
    // the endpoint rejected threads ("off") still send the threads beta, which the resend that
    // turned them off was accepted with; `prepareThreadRequest()` just sends no `thread`.
    let thread_session_id = if compat.supports_message_threads {
        cache_session_id.clone()
    } else {
        None
    };

    let api_key = options.and_then(|options| options.api_key.clone());
    let headers = options.and_then(|options| options.headers.as_ref());
    let env = options.and_then(|options| options.env.as_ref());
    let federation = get_anthropic_federation(model, api_key.as_deref(), headers, env);
    if federation.is_none() {
        assert_request_auth(&model.provider, api_key.as_deref(), headers)?;
    }

    let mut copilot_dynamic_headers = None;
    if model.provider == "github-copilot" {
        let has_images = has_copilot_vision_input(&normalized_context.messages);
        copilot_dynamic_headers = Some(build_copilot_dynamic_headers(
            &normalized_context.messages,
            has_images,
        ));
    }

    let created = create_client(
        model,
        api_key.as_deref(),
        headers,
        options.and_then(|options| options.fetch.clone()),
        copilot_dynamic_headers.as_ref(),
        cache_session_id.as_deref(),
        federation,
        options.and_then(|options| options.identity.as_ref()),
    );
    let client = created.client;
    let is_oauth = created.is_oauth_token;
    let send = Sender {
        client: &client,
        request_options: RequestOptions {
            signal: signal.cloned(),
            timeout: options.and_then(|options| options.timeout_ms),
        },
        options,
        model,
    };
    let session_id = options.and_then(|options| options.session_id.as_deref());
    let mut disable_preferred_strict_tools = has_exceeded_strict_tool_limits(session_id);
    let response;
    let mut params;
    // The thread request that produced the response; undefined when no `thread` was sent.
    let thread;
    loop {
        throw_if_aborted(signal)?;
        let built = build_params(
            model,
            normalized_context,
            is_oauth,
            options,
            BuildParamsFlags {
                disable_preferred_strict_tools,
                message_threads: thread_session_id.is_some(),
            },
        )?;
        if let Some(level) = built
            .provider_thinking_level
            .filter(|level| !level.is_empty())
        {
            output.provider_thinking_level = Some(level);
            keys.set(output, "providerThinkingLevel");
        }
        params = built.params;
        if let Some(on_payload) = options.and_then(|options| options.on_payload.as_ref())
            && let Some(next_params) = on_payload(Value::Object(params.clone()), model).await?
        {
            params = object(next_params);
            params.insert("stream".to_owned(), Value::Bool(true));
        }
        let prepared = match &thread_session_id {
            Some(thread_session_id)
                if options.and_then(|options| options.disable_continuation) != Some(true) =>
            {
                prepare_thread_request(model, thread_session_id, &params)
            }
            _ => None,
        };
        let sent = match prepared {
            Some(prepared) => {
                send_thread_request(prepared, &params, &send, output, keys, signal).await
            }
            None => send.send(&params).await.map(|response| SentRequest {
                response,
                thread: None,
            }),
        };
        match sent {
            Ok(sent) => {
                response = sent.response;
                thread = sent.thread;
                break;
            }
            Err(error) => {
                // Only downgrade a rejected request, never an already-started stream.
                let downgrade = match error.downcast_ref::<AnthropicApiError>() {
                    Some(api_error)
                        if !signal.is_some_and(AbortSignal::aborted)
                            && !disable_preferred_strict_tools
                            && built.has_preferred_strict_tools
                            && api_error.status == Some(400.0)
                            && api_error.r#type.as_deref() == Some("invalid_request_error")
                            && is_strict_tool_limit_error_message(&api_error.message) =>
                    {
                        api_error.message.clone()
                    }
                    _ => return Err(error),
                };
                disable_preferred_strict_tools = true;
                mark_strict_tool_limits_exceeded(session_id);
                append_diagnostic(
                    output,
                    keys,
                    AssistantMessageDiagnostic {
                        r#type: "anthropic_strict_tools_fallback".to_owned(),
                        timestamp: now_ms(),
                        error: Some(DiagnosticErrorInfo {
                            message: downgrade,
                            ..DiagnosticErrorInfo::default()
                        }),
                        details: Some(pi_js::DropDeep(object(
                            json!({ "reason": "strict_tool_limits_exceeded" }),
                        ))),
                    },
                );
            }
        }
    }
    if let Some(on_response) = options.and_then(|options| options.on_response.as_ref()) {
        on_response(
            ProviderResponse {
                status: f64::from(response.status().as_u16()),
                headers: headers_to_record(response.headers()),
            },
            model,
        )
        .await?;
    }
    stream.push(AssistantMessageEvent::Start {
        partial: output.clone(),
    });

    // Stream state per Anthropic block index, kept off the content blocks so it never reaches partials.
    let mut open_blocks: HashMap<String, OpenBlock> = HashMap::new();

    let mut events = AnthropicEvents::new(response, signal.cloned());
    while let Some(event) = events.next().await? {
        // An event nests as deep as `JSON.parse` reads; copied and dropped without overflowing the stack.
        let event = pi_js::depth::DropDeep(event);
        if let Some(on_provider_stream_event) =
            options.and_then(|options| options.on_provider_stream_event.as_ref())
        {
            on_provider_stream_event(pi_js::DropDeep(pi_js::depth::clone_value(&event)), model)
                .await?;
        }
        match event["type"].as_str() {
            Some("message_start") => {
                let message = &event["message"];
                output.response_id = string_field(message, "id");
                keys.set(output, "responseId");
                if let Some(transformations) = message["input_transformations"].as_array() {
                    input_transformations = Some(pi_js::DropDeep(Value::Array(
                        transformations
                            .iter()
                            .map(pi_js::depth::clone_value)
                            .collect(),
                    )));
                }
                let response_model = string_field(message, "model");
                if response_model.as_deref() != Some(model.id.as_str()) {
                    output.response_model = response_model.clone();
                    keys.set(output, "responseModel");
                }
                let fallback_cost = if response_model.as_deref() == Some(model.id.as_str()) {
                    None
                } else {
                    allowed_fallback_models(model)
                        .iter()
                        .find(|fallback| {
                            fallback["provider"].as_str() == Some(model.provider.as_str())
                                && fallback["model"].as_str() == response_model.as_deref()
                        })
                        .and_then(|fallback| fallback.get("cost"))
                        .filter(|cost| truthy(cost))
                        .and_then(|cost| pi_js::from_value::<ModelCost>(cost.clone()).ok())
                };
                usage_model = match fallback_cost {
                    Some(cost) => Model {
                        id: response_model.clone().unwrap_or_default(),
                        cost,
                        ..model.clone()
                    },
                    None => model.clone(),
                };
                // Capture initial token usage from message_start event
                // This ensures we have input token counts even if the stream is aborted early
                let usage = &message["usage"];
                output.usage.input = tokens_or_zero(usage.get("input_tokens"));
                output.usage.output = tokens_or_zero(usage.get("output_tokens"));
                output.usage.cache_read = tokens_or_zero(usage.get("cache_read_input_tokens"));
                output.usage.cache_write = tokens_or_zero(usage.get("cache_creation_input_tokens"));
                output.usage.cache_write_1h =
                    Some(tokens_or_zero(usage.get("cache_creation").and_then(
                        |cache_creation| cache_creation.get("ephemeral_1h_input_tokens"),
                    )));
                // Anthropic doesn't provide total_tokens, compute from components
                output.usage.total_tokens = output.usage.input
                    + output.usage.output
                    + output.usage.cache_read
                    + output.usage.cache_write;
                calculate_cost(&usage_model, &mut output.usage);
            }
            Some("content_block_start") => {
                let content_block = &event["content_block"];
                let index = block_key(&event["index"]);
                match content_block["type"].as_str() {
                    Some("fallback") => {
                        if !output.content.is_empty() {
                            return Err(error(
                                "Anthropic performed an unsupported mid-output model fallback",
                            ));
                        }
                        continue;
                    }
                    Some("text") => {
                        output.content.push(AssistantContent::Text(TextContent::new(
                            string_field(content_block, "text").unwrap_or_default(),
                        )));
                        let content_index = output.content.len() - 1;
                        open_blocks.insert(
                            index,
                            OpenBlock {
                                content_index,
                                arguments: None,
                            },
                        );
                        stream.push(AssistantMessageEvent::TextStart {
                            content_index,
                            partial: output.clone(),
                        });
                    }
                    Some("thinking") => {
                        output
                            .content
                            .push(AssistantContent::Thinking(ThinkingContent {
                                thinking_signature: Some(
                                    string_field(content_block, "signature")
                                        .unwrap_or_default()
                                        .into(),
                                ),
                                ..ThinkingContent::new(
                                    string_field(content_block, "thinking").unwrap_or_default(),
                                )
                            }));
                        let content_index = output.content.len() - 1;
                        open_blocks.insert(
                            index,
                            OpenBlock {
                                content_index,
                                arguments: None,
                            },
                        );
                        stream.push(AssistantMessageEvent::ThinkingStart {
                            content_index,
                            partial: output.clone(),
                        });
                    }
                    Some("redacted_thinking") => {
                        output
                            .content
                            .push(AssistantContent::Thinking(ThinkingContent {
                                thinking_signature: string_field(content_block, "data")
                                    .map(Into::into),
                                redacted: Some(true),
                                ..ThinkingContent::new("[Reasoning redacted]")
                            }));
                        let content_index = output.content.len() - 1;
                        open_blocks.insert(
                            index,
                            OpenBlock {
                                content_index,
                                arguments: None,
                            },
                        );
                        stream.push(AssistantMessageEvent::ThinkingStart {
                            content_index,
                            partial: output.clone(),
                        });
                    }
                    Some("tool_use") => {
                        let name = content_block["name"].as_str().unwrap_or_default();
                        let arguments = match &content_block["input"] {
                            Value::Object(input) => ToolCallArguments::from(input),
                            _ => ToolCallArguments::new(),
                        };
                        output
                            .content
                            .push(AssistantContent::ToolCall(ToolCall::new(
                                content_block["id"].as_str().unwrap_or_default(),
                                if is_oauth {
                                    from_claude_code_name(name, Some(current_tools))
                                } else {
                                    name.to_owned()
                                },
                                arguments,
                            )));
                        let content_index = output.content.len() - 1;
                        open_blocks.insert(
                            index,
                            OpenBlock {
                                content_index,
                                arguments: Some(ToolCallArgumentsStream::new()),
                            },
                        );
                        stream.push(AssistantMessageEvent::ToolcallStart {
                            content_index,
                            partial: output.clone(),
                        });
                    }
                    _ => {}
                }
            }
            Some("content_block_delta") => {
                let index = block_key(&event["index"]);
                let Some(open) = open_blocks.get_mut(&index) else {
                    continue;
                };
                let content_index = open.content_index;
                let delta = &event["delta"];
                match delta["type"].as_str() {
                    Some("text_delta") => {
                        if let Some(AssistantContent::Text(block)) =
                            output.content.get_mut(content_index)
                        {
                            let text = delta["text"].as_str().unwrap_or_default();
                            block.text.push_str(text);
                            stream.push(AssistantMessageEvent::TextDelta {
                                content_index,
                                delta: text.to_owned(),
                                partial: output.clone(),
                            });
                        }
                    }
                    Some("thinking_delta") => {
                        if let Some(AssistantContent::Thinking(block)) =
                            output.content.get_mut(content_index)
                        {
                            let thinking = delta["thinking"].as_str().unwrap_or_default();
                            block.thinking.push_str(thinking);
                            stream.push(AssistantMessageEvent::ThinkingDelta {
                                content_index,
                                delta: thinking.to_owned(),
                                partial: output.clone(),
                            });
                        }
                    }
                    Some("input_json_delta") => {
                        if let (Some(AssistantContent::ToolCall(block)), Some(arguments)) =
                            (output.content.get_mut(content_index), &mut open.arguments)
                        {
                            let partial_json = delta["partial_json"].as_str().unwrap_or_default();
                            let next = arguments.append(partial_json);
                            if !Arc::ptr_eq(block.arguments.shared(), &next) {
                                block.arguments = ToolCallArguments::from(next);
                            }
                            stream.push(AssistantMessageEvent::ToolcallDelta {
                                content_index,
                                delta: partial_json.to_owned(),
                                partial: output.clone(),
                            });
                        }
                    }
                    Some("signature_delta") => {
                        if let Some(AssistantContent::Thinking(block)) =
                            output.content.get_mut(content_index)
                        {
                            block
                                .thinking_signature
                                .get_or_insert_with(Default::default)
                                .push_str(delta["signature"].as_str().unwrap_or_default());
                        }
                    }
                    _ => {}
                }
            }
            Some("content_block_stop") => {
                let index = block_key(&event["index"]);
                let Some(open) = open_blocks.remove(&index) else {
                    continue;
                };
                let content_index = open.content_index;
                match output.content.get_mut(content_index) {
                    Some(AssistantContent::Text(block)) => {
                        let content = block.text.to_string();
                        stream.push(AssistantMessageEvent::TextEnd {
                            content_index,
                            content,
                            partial: output.clone(),
                        });
                    }
                    Some(AssistantContent::Thinking(block)) => {
                        let content = block.thinking.to_string();
                        stream.push(AssistantMessageEvent::ThinkingEnd {
                            content_index,
                            content,
                            partial: output.clone(),
                        });
                    }
                    Some(AssistantContent::ToolCall(block)) => {
                        if let Some(arguments) = &open.arguments {
                            let finished = arguments.finish();
                            block.arguments = ToolCallArguments::from(finished.arguments);
                            if let Some(arguments_error) = finished.arguments_error {
                                block.arguments_error = Some(arguments_error);
                            }
                            let tool_call = block.clone();
                            stream.push(AssistantMessageEvent::ToolcallEnd {
                                content_index,
                                tool_call,
                                partial: output.clone(),
                            });
                        }
                    }
                    _ => {}
                }
            }
            Some("message_delta") => {
                if let Some(transformations) = event["input_transformations"].as_array() {
                    input_transformations = Some(pi_js::DropDeep(Value::Array(
                        transformations
                            .iter()
                            .map(pi_js::depth::clone_value)
                            .collect(),
                    )));
                }
                let delta = &event["delta"];
                if let Some(stop_reason) = delta.get("stop_reason").filter(|value| truthy(value)) {
                    let stop_reason = pi_js::abort::json_string(stop_reason);
                    output.raw_stop_reason = Some(stop_reason.clone());
                    keys.set(output, "rawStopReason");
                    let stop_reason_result =
                        map_stop_reason(&stop_reason, delta.get("stop_details"))?;
                    output.stop_reason = stop_reason_result.stop_reason;
                    if let Some(error_message) = stop_reason_result.error_message {
                        output.error_message = Some(error_message);
                        keys.set(output, "errorMessage");
                    }
                }
                // Only update usage fields if present (not null).
                // Preserves input_tokens from message_start when proxies omit it in message_delta.
                let usage = event.get("usage").filter(|usage| truthy(usage));
                if let Some(usage) = usage {
                    if let Some(input) = tokens(usage.get("input_tokens")) {
                        output.usage.input = input;
                    }
                    if let Some(output_tokens) = tokens(usage.get("output_tokens")) {
                        output.usage.output = output_tokens;
                    }
                    if let Some(cache_read) = tokens(usage.get("cache_read_input_tokens")) {
                        output.usage.cache_read = cache_read;
                    }
                    if let Some(cache_write) = tokens(usage.get("cache_creation_input_tokens")) {
                        output.usage.cache_write = cache_write;
                    }
                    // Vercel AI Gateway includes the TTL breakdown in deltas, though the SDK only types it on message_start.
                    if let Some(cache_write_1h) =
                        tokens(usage.get("cache_creation").and_then(|cache_creation| {
                            cache_creation.get("ephemeral_1h_input_tokens")
                        }))
                    {
                        output.usage.cache_write_1h = Some(cache_write_1h);
                    }
                    // Anthropic reports reasoning tokens as a subset of output tokens.
                    if let Some(thinking_tokens) = tokens(
                        usage
                            .get("output_tokens_details")
                            .and_then(|details| details.get("thinking_tokens")),
                    ) {
                        output.usage.reasoning = Some(thinking_tokens);
                    }
                }
                // Anthropic doesn't provide total_tokens, compute from components
                output.usage.total_tokens = output.usage.input
                    + output.usage.output
                    + output.usage.cache_read
                    + output.usage.cache_write;
                calculate_cost(&usage_model, &mut output.usage);
                if is_open_router_model(model)
                    && let Some(usage) = usage
                {
                    // OpenRouter adds billing fields to streamed message_delta usage at runtime,
                    // although its OpenAPI schema and the Anthropic SDK do not type those fields.
                    apply_open_router_reported_cost(&mut output.usage, usage);
                }
            }
            _ => {}
        }
    }

    if signal.is_some_and(AbortSignal::aborted) {
        return Err(error("Request was aborted"));
    }

    if output.stop_reason == StopReason::Pending {
        return Err(error("Anthropic stream ended without a stop reason"));
    }
    if matches!(output.stop_reason, StopReason::Aborted | StopReason::Error) {
        return Err(error(
            output
                .error_message
                .clone()
                .filter(|message| !message.is_empty())
                .unwrap_or_else(|| "An unknown error occurred".to_owned()),
        ));
    }
    if let Some(thread) = &thread {
        record_thread_reply(
            model,
            thread,
            &params,
            output,
            is_oauth,
            compat.allow_empty_signature,
        )?;
    }
    if let Some(input_transformations) = input_transformations
        .as_ref()
        .and_then(|list| list.as_array())
        .filter(|list| !list.is_empty())
    {
        let transformations: Vec<Value> = input_transformations
            .iter()
            .map(|transformation| {
                // `?? undefined`: absent and null fields are left out.
                let mut entry = Map::new();
                for key in ["type", "path", "reason"] {
                    if let Some(value) = transformation.get(key).filter(|value| !value.is_null()) {
                        entry.insert(key.to_owned(), pi_js::depth::clone_value(value));
                    }
                }
                Value::Object(entry)
            })
            .collect();
        let mut details = JsonObject::new();
        details.insert("transformations".to_owned(), Value::Array(transformations));
        append_diagnostic(
            output,
            keys,
            AssistantMessageDiagnostic {
                r#type: "anthropic_input_transformations".to_owned(),
                timestamp: now_ms(),
                error: None,
                details: Some(pi_js::DropDeep(details)),
            },
        );
    }

    stream.push(AssistantMessageEvent::Done {
        reason: output.stop_reason,
        message: output.clone(),
    });
    stream.end(None);
    Ok(())
}

/// `model.thinkingLevelMap?.[level]`.
fn mapped_thinking_level(model: &Model, level: ThinkingLevel) -> Option<&Option<String>> {
    let map = model.thinking_level_map.as_ref()?;
    match level {
        ThinkingLevel::Minimal => map.minimal.as_ref(),
        ThinkingLevel::Low => map.low.as_ref(),
        ThinkingLevel::Medium => map.medium.as_ref(),
        ThinkingLevel::High => map.high.as_ref(),
        ThinkingLevel::Xhigh => map.xhigh.as_ref(),
        ThinkingLevel::Max => map.max.as_ref(),
    }
}

/// Map ThinkingLevel to Anthropic effort levels for adaptive thinking.
/// Note: effort "max" is available on all adaptive-thinking Claude models, while native
/// "xhigh" is only available on Opus 4.7/4.8, Sonnet 5, and Fable 5.
fn map_thinking_level_to_effort(model: &Model, level: Option<ThinkingLevel>) -> AnthropicEffort {
    if let Some(Some(mapped)) = level.and_then(|level| mapped_thinking_level(model, level)) {
        return mapped.clone();
    }

    match level {
        Some(ThinkingLevel::Minimal | ThinkingLevel::Low) => "low",
        Some(ThinkingLevel::Medium) => "medium",
        Some(ThinkingLevel::High) => "high",
        _ => "high",
    }
    .to_owned()
}

pub fn stream_simple(
    model: &Model,
    context: &TranscriptContext,
    options: Option<SimpleStreamOptions>,
) -> AssistantMessageEventStream {
    let api_key = options.as_ref().and_then(|options| options.api_key.clone());
    let headers = options
        .as_ref()
        .and_then(|options| options.headers.as_ref());
    let env = options.as_ref().and_then(|options| options.env.as_ref());
    if get_anthropic_federation(model, api_key.as_deref(), headers, env).is_none()
        && let Err(error) = assert_request_auth(&model.provider, api_key.as_deref(), headers)
    {
        // Upstream throws synchronously; callers' lazy wrappers turn the throw into an error stream.
        let signal = options.as_ref().and_then(|options| options.signal.clone());
        return lazy_stream(model, async move { Err(error) }, None, signal);
    }

    let base = AnthropicOptions {
        base: build_base_options(model, context, options.as_ref(), api_key.as_deref()),
        tool_choice: options
            .as_ref()
            .and_then(|options| options.tool_choice)
            .map(|tool_choice| {
                json!(match tool_choice {
                    ToolChoice::Auto => "auto",
                    ToolChoice::None => "none",
                })
            }),
        ..AnthropicOptions::default()
    };
    let Some(reasoning) = options.as_ref().and_then(|options| options.reasoning) else {
        return stream_anthropic(
            model,
            context,
            Some(AnthropicOptions {
                thinking_enabled: Some(false),
                ..base
            }),
        );
    };

    // For models with adaptive thinking: use an effort level.
    // For older models: use budget-based thinking.
    if compat_is_true(model, "forceAdaptiveThinking") {
        let effort = map_thinking_level_to_effort(model, Some(reasoning));
        return stream_anthropic(
            model,
            context,
            Some(AnthropicOptions {
                thinking_enabled: Some(true),
                effort: Some(effort),
                ..base
            }),
        );
    }

    // Undefined means the caller did not request an output cap; let the helper use the model cap.
    // Do not coerce to 0 here, or the thinking budget would become the entire max_tokens value.
    let adjusted = adjust_max_tokens_for_thinking(
        base.max_tokens,
        model.max_tokens,
        reasoning,
        options
            .as_ref()
            .and_then(|options| options.thinking_budgets.as_ref()),
    );

    let max_tokens = clamp_max_tokens_to_context(model, context, adjusted.max_tokens);

    let mut base = base;
    base.base.max_tokens = Some(max_tokens);
    stream_anthropic(
        model,
        context,
        Some(AnthropicOptions {
            thinking_enabled: Some(true),
            thinking_budget_tokens: Some(
                adjusted.thinking_budget.min(0f64.max(max_tokens - 1024.0)),
            ),
            ..base
        }),
    )
}

fn is_oauth_token(api_key: &str) -> bool {
    api_key.contains("sk-ant-oat")
}

struct CreatedClient {
    client: AnthropicClient,
    is_oauth_token: bool,
}

fn accept_headers() -> ProviderHeaders {
    ProviderHeaders::from([
        ("accept".to_owned(), Some("application/json".to_owned())),
        (
            "anthropic-dangerous-direct-browser-access".to_owned(),
            Some("true".to_owned()),
        ),
    ])
}

#[allow(
    clippy::too_many_arguments,
    reason = "upstream's createClient takes these arguments"
)]
fn create_client(
    model: &Model,
    api_key: Option<&str>,
    options_headers: Option<&ProviderHeaders>,
    fetch: Option<FetchFunction>,
    dynamic_headers: Option<&ProviderHeaders>,
    session_id: Option<&str>,
    federation: Option<AnthropicFederationConfig>,
    identity: Option<&ClientIdentity>,
) -> CreatedClient {
    let target = ClientIdentityTarget {
        provider: &model.provider,
        base_url: &model.base_url,
    };
    let model_headers = model.headers.as_ref().map(to_provider_headers);
    // Copilot: Bearer auth.
    if model.provider == "github-copilot" {
        let client = AnthropicClient {
            api_key: None,
            auth_token: api_key.map(str::to_owned),
            base_url: model.base_url.clone(),
            fetch,
            federation: None,
            default_headers: merge_headers(&[
                Some(&to_provider_headers(&get_identity_headers(
                    &target, identity,
                ))),
                Some(&accept_headers()),
                model_headers.as_ref(),
                dynamic_headers,
                options_headers,
            ]),
        };

        return CreatedClient {
            client,
            is_oauth_token: false,
        };
    }

    // OAuth: Bearer auth, Claude Code identity headers instead of the client identity.
    if let Some(api_key) = api_key
        && is_oauth_token(api_key)
    {
        let mut claude_code_headers = accept_headers();
        claude_code_headers.insert(
            "user-agent".to_owned(),
            Some(format!("claude-cli/{CLAUDE_CODE_VERSION}")),
        );
        claude_code_headers.insert("x-app".to_owned(), Some("cli".to_owned()));
        let client = AnthropicClient {
            api_key: None,
            auth_token: Some(api_key.to_owned()),
            base_url: model.base_url.clone(),
            fetch,
            federation: None,
            default_headers: merge_headers(&[
                Some(&claude_code_headers),
                model_headers.as_ref(),
                options_headers,
            ]),
        };

        return CreatedClient {
            client,
            is_oauth_token: true,
        };
    }

    // API key, header-owned auth, or workload identity federation.
    let compat = get_anthropic_compat(model);
    let mut session_affinity_headers = ProviderHeaders::new();
    if let Some(session_id) = session_id.filter(|session_id| !session_id.is_empty())
        && compat.send_session_affinity_headers
    {
        let header = if compat.session_affinity_format.as_deref() == Some("openrouter") {
            "x-session-id"
        } else {
            "x-session-affinity"
        };
        session_affinity_headers.insert(header.to_owned(), Some(session_id.to_owned()));
    }
    let default_headers = merge_headers(&[
        Some(&to_provider_headers(&get_identity_headers(
            &target, identity,
        ))),
        Some(&accept_headers()),
        Some(&session_affinity_headers),
        model_headers.as_ref(),
        options_headers,
    ]);
    if let Some(federation) = federation {
        return CreatedClient {
            client: AnthropicClient {
                api_key: None,
                auth_token: None,
                base_url: model.base_url.clone(),
                fetch,
                federation: Some(federation),
                default_headers,
            },
            is_oauth_token: false,
        };
    }

    let client = AnthropicClient {
        api_key: api_key.map(str::to_owned),
        auth_token: None,
        base_url: model.base_url.clone(),
        fetch,
        federation: None,
        default_headers,
    };

    CreatedClient {
        client,
        is_oauth_token: false,
    }
}

#[derive(Clone, Copy)]
struct BetaFeatureFlags {
    is_oauth_token: bool,
    /// Tool changes are sent as native `tool_addition` / `tool_removal` blocks.
    native_tool_changes: bool,
    /// The session uses message threads.
    message_threads: bool,
}

fn get_beta_features(
    model: &Model,
    context: &TranscriptContext,
    options: Option<&AnthropicOptions>,
    flags: BetaFeatureFlags,
) -> Vec<String> {
    // `undefined`: not configured; `Some(None)`: configured as null.
    let mut configured_features: Option<Option<String>> = None;
    for (name, value) in model.headers.iter().flatten() {
        if name.to_lowercase() == "anthropic-beta" {
            configured_features = Some(Some(value.clone()));
        }
    }
    for (name, value) in options
        .and_then(|options| options.headers.as_ref())
        .into_iter()
        .flatten()
    {
        if name.to_lowercase() == "anthropic-beta" {
            configured_features = Some(value.clone());
        }
    }
    match configured_features {
        Some(None) => return Vec::new(),
        Some(Some(configured_features)) => {
            return dedupe(
                configured_features
                    .split(',')
                    .map(|feature| pi_js::trim(feature).to_owned())
                    .filter(|feature| !feature.is_empty()),
            );
        }
        None => {}
    }

    let mut features: Vec<String> = Vec::new();
    if flags.is_oauth_token {
        features.push("claude-code-20250219".to_owned());
        features.push("oauth-2025-04-20".to_owned());
    }
    if should_use_fine_grained_tool_streaming_beta(model, context) {
        features.push(FINE_GRAINED_TOOL_STREAMING_BETA.to_owned());
    }
    if model.reasoning
        && options.and_then(|options| options.thinking_enabled) == Some(true)
        && options
            .and_then(|options| options.interleaved_thinking)
            .unwrap_or(true)
        && !compat_is_true(model, "forceAdaptiveThinking")
    {
        features.push(INTERLEAVED_THINKING_BETA.to_owned());
    }
    if should_use_server_side_fallback_beta(model) {
        features.push(SERVER_SIDE_FALLBACK_BETA.to_owned());
    }
    if compat_is_true(model, "supportsMidConvoEffort") {
        features.push(MID_CONVERSATION_OUTPUT_CONFIG_BETA.to_owned());
        features.push(THINKING_BINDING_CONTROLS_BETA.to_owned());
    }
    if flags.native_tool_changes {
        features.push(INLINE_TOOLS_BETA.to_owned());
    }
    if flags.message_threads {
        features.push(MESSAGE_THREADS_BETA.to_owned());
    }
    dedupe(features)
}

/// `[...new Set(items)]`.
fn dedupe(items: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut seen = HashSet::new();
    items
        .into_iter()
        .filter(|item| seen.insert(item.clone()))
        .collect()
}

#[derive(Clone, Copy)]
struct BuildParamsFlags {
    /// Send `strict: "prefer"` tools without strict schemas, after Anthropic rejected them in this request or session.
    disable_preferred_strict_tools: bool,
    /// The session uses message threads, so the threads beta is sent.
    message_threads: bool,
}

struct BuiltParams {
    params: MessageCreateParamsStreaming,
    has_preferred_strict_tools: bool,
    /// Effort of the final effort marker, recorded on the reply so later requests can replay it.
    provider_thinking_level: Option<AnthropicEffort>,
}

fn build_params(
    model: &Model,
    context: &TranscriptContext,
    is_oauth_token: bool,
    options: Option<&AnthropicOptions>,
    flags: BuildParamsFlags,
) -> Result<BuiltParams, ProviderError> {
    let CacheControl { cache_control, .. } = get_cache_control(
        model,
        options.and_then(|options| options.cache_retention),
        options.and_then(|options| options.env.as_ref()),
    );
    let compat = get_anthropic_compat(model);
    let initial_system_message = get_initial_system_message(&context.messages);
    let initial_system_text = initial_system_message
        .map(get_system_message_text)
        .unwrap_or_default();
    let transformed_messages =
        transform_messages(&context.messages, model, Some(&normalize_tool_call_id_for));
    let conversation_messages = if initial_system_message.is_some() {
        transformed_messages.get(1..).unwrap_or_default()
    } else {
        &transformed_messages[..]
    };
    // Native tool changes keep the request-level tool list fixed and define every later tool
    // by value in a `tool_addition` block, which also expresses same-name redefinitions.
    // Anthropic rejects a tool list where every tool is deferred, so there must be an initial
    // active tool to anchor the placeholder. Otherwise the current tool list is sent.
    let has_preferred_strict_tools = std::cell::Cell::new(false);
    let convert_tool_definitions = |tools: &[Tool],
                                    tool_cache_control: Option<&CacheControlEphemeral>|
     -> Result<Vec<BetaTool>, ProviderError> {
        let definitions = convert_tools(
            tools,
            is_oauth_token,
            compat.supports_eager_tool_input_streaming,
            compat.supports_strict_tools,
            tool_cache_control,
            flags.disable_preferred_strict_tools,
        )?;
        if definitions.iter().enumerate().any(|(index, definition)| {
            definition["strict"] == Value::Bool(true)
                && tools
                    .get(index)
                    .is_some_and(prefers_json_schema_strict_sampling)
        }) {
            has_preferred_strict_tools.set(true);
        }
        Ok(definitions)
    };
    let initial_tools: &[Tool] = initial_system_message
        .and_then(|message| message.tools_added.as_deref())
        .unwrap_or_default();
    let native_tool_changes = compat.supports_mid_convo_system_messages
        && compat.supports_mid_convo_tool_changes
        && !initial_tools.is_empty();
    let thinking_disabled = model.reasoning
        && options.and_then(|options| options.thinking_enabled) == Some(false)
        && !matches!(
            model
                .thinking_level_map
                .as_ref()
                .and_then(|map| map.off.as_ref()),
            Some(None)
        );
    // Effort cannot change between messages while thinking is disabled, so "off" sends no effort markers.
    let effort_messages = compat_is_true(model, "supportsMidConvoEffort") && !thinking_disabled;
    let inline_definitions = |tools: &[Tool]| convert_tool_definitions(tools, None);
    let converted = convert_messages(
        conversation_messages,
        is_oauth_token,
        cache_control.as_ref(),
        compat.allow_empty_signature,
        effort_messages.then_some(model.provider.as_str()),
        native_tool_changes.then_some(&inline_definitions as &ConvertToolDefinitions<'_>),
    )?;
    let active_effort: AnthropicEffort = options
        .and_then(|options| options.effort.clone())
        .unwrap_or_else(|| "high".to_owned());
    let beta_features = get_beta_features(
        model,
        context,
        options,
        BetaFeatureFlags {
            is_oauth_token,
            native_tool_changes,
            message_threads: flags.message_threads,
        },
    );
    let mut params = MessageCreateParamsStreaming::new();
    params.insert("model".to_owned(), json!(model.id));
    params.insert(
        "messages".to_owned(),
        Value::Array(if effort_messages {
            insert_thinking_level_messages(&converted, &active_effort)
        } else {
            converted.messages
        }),
    );
    params.insert(
        "max_tokens".to_owned(),
        json!(
            options
                .and_then(|options| options.max_tokens)
                .unwrap_or(model.max_tokens)
        ),
    );
    params.insert("stream".to_owned(), Value::Bool(true));
    if !beta_features.is_empty() {
        params.insert("betas".to_owned(), json!(beta_features));
    }

    let system_block = |text: &str| {
        let mut block = json!({ "type": "text", "text": text });
        if let Some(cache_control) = &cache_control {
            block["cache_control"] = cache_control.clone();
        }
        block
    };
    // For OAuth tokens, we MUST include Claude Code identity
    if is_oauth_token {
        let mut system = vec![system_block(
            "You are Claude Code, Anthropic's official CLI for Claude.",
        )];
        if !initial_system_text.is_empty() {
            system.push(system_block(&sanitize_surrogates(&initial_system_text)));
        }
        params.insert("system".to_owned(), Value::Array(system));
    } else if !initial_system_text.is_empty() {
        // Add cache control to system prompt for non-OAuth tokens
        params.insert(
            "system".to_owned(),
            json!([system_block(&sanitize_surrogates(&initial_system_text))]),
        );
    }

    // Temperature is incompatible with extended thinking and unsupported on Claude Opus 4.7+.
    if let Some(temperature) = options.and_then(|options| options.temperature)
        && options.and_then(|options| options.thinking_enabled) != Some(true)
        && !compat_is_true(model, "supportsMidConvoEffort")
        && compat.supports_temperature
    {
        params.insert("temperature".to_owned(), json!(temperature));
    }

    let tool_cache_control = if compat.supports_cache_control_on_tools {
        cache_control.as_ref()
    } else {
        None
    };
    if native_tool_changes {
        // Initial tools stay active with the cache breakpoint on the last one, followed by the
        // placeholder. The list never changes afterwards: later tools are defined by value in
        // `tool_addition` blocks and withdrawn by `tool_removal`, so the cached prefix survives
        // every tool change.
        let mut tools = convert_tool_definitions(initial_tools, tool_cache_control)?;
        tools.push(deferred_tool_placeholder());
        params.insert("tools".to_owned(), Value::Array(tools));
    } else {
        let tools = get_current_tools(&context.messages);
        if !tools.is_empty() {
            params.insert(
                "tools".to_owned(),
                Value::Array(convert_tool_definitions(&tools, tool_cache_control)?),
            );
        }
    }

    let thinking_display = || {
        options
            .and_then(|options| options.thinking_display.clone())
            .unwrap_or_else(|| "summarized".to_owned())
    };
    if thinking_disabled {
        // No effort is sent, so the model default applies. Anthropic rejects `block_binding`
        // with disabled thinking.
        params.insert("thinking".to_owned(), json!({ "type": "disabled" }));
    } else if effort_messages {
        // Managed effort models use adaptive thinking so prefix mismatches can
        // be dropped instead of surfacing as persistent 400 responses.
        params.insert(
            "thinking".to_owned(),
            json!({
                "type": "adaptive",
                "display": thinking_display(),
                "block_binding": { "prefix_mismatch_behavior": "drop_block" },
            }),
        );
        // Effort markers set the level for every reply. The top-level effort is part of the cached
        // prompt, so it stays fixed. It is "low" because organizations can cap effort and reject
        // requests containing any level above the cap.
        params.insert("output_config".to_owned(), json!({ "effort": "low" }));
    } else if model.reasoning && options.and_then(|options| options.thinking_enabled) == Some(true)
    {
        // Default to "summarized" so Opus 4.7 and Mythos Preview behave like
        // older Claude 4 models (whose API default is also "summarized").
        let display = thinking_display();
        if compat_is_true(model, "forceAdaptiveThinking") {
            // Adaptive thinking: Claude decides when and how much to think.
            params.insert(
                "thinking".to_owned(),
                json!({ "type": "adaptive", "display": display }),
            );
            if let Some(effort) = options
                .and_then(|options| options.effort.as_ref())
                .filter(|effort| !effort.is_empty())
            {
                params.insert("output_config".to_owned(), json!({ "effort": effort }));
            }
        } else {
            // Budget-based thinking for older models
            params.insert(
                "thinking".to_owned(),
                json!({
                    "type": "enabled",
                    "budget_tokens": options
                        .and_then(|options| options.thinking_budget_tokens)
                        .filter(|budget| *budget != 0.0 && !budget.is_nan())
                        .unwrap_or(1024.0),
                    "display": display,
                }),
            );
        }
    }

    if let Some(metadata) = options.and_then(|options| options.metadata.as_ref())
        && let Some(Value::String(user_id)) = metadata.get("user_id")
    {
        params.insert("metadata".to_owned(), json!({ "user_id": user_id }));
    }

    if let Some(tool_choice) = options
        .and_then(|options| options.tool_choice.as_ref())
        .filter(|tool_choice| truthy(tool_choice))
    {
        if let Value::String(tool_choice) = tool_choice {
            params.insert("tool_choice".to_owned(), json!({ "type": tool_choice }));
        } else {
            params.insert("tool_choice".to_owned(), tool_choice.clone());
        }
    }

    let allowed_fallback_models = allowed_fallback_models(model);
    if !allowed_fallback_models.is_empty() {
        params.insert(
            "fallbacks".to_owned(),
            Value::Array(
                allowed_fallback_models
                    .iter()
                    .map(|fallback| {
                        let mut entry = Map::new();
                        if let Some(model) = fallback.get("model") {
                            entry.insert("model".to_owned(), model.clone());
                        }
                        Value::Object(entry)
                    })
                    .collect(),
            ),
        );
    }

    Ok(BuiltParams {
        params,
        has_preferred_strict_tools: has_preferred_strict_tools.get(),
        provider_thinking_level: effort_messages.then_some(active_effort),
    })
}

// Normalize tool call IDs to match Anthropic's required pattern and length
fn normalize_tool_call_id(id: &str) -> String {
    let replaced: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c.to_string()
            } else {
                // `/[^a-zA-Z0-9_-]/g` matches each UTF-16 code unit of a character outside the BMP.
                "_".repeat(c.len_utf16())
            }
        })
        .collect();
    // `.slice(0, 64)`: the result is ASCII, so code units are bytes.
    replaced.chars().take(64).collect()
}

/// [`normalize_tool_call_id`] in the shape `transformMessages` calls it.
fn normalize_tool_call_id_for(id: &str, _model: &Model, _source: &AssistantMessage) -> String {
    normalize_tool_call_id(id)
}

fn convert_tool_result(msg: &ToolResultMessage, content: Option<&[TextOrImageContent]>) -> Value {
    json!({
        "type": "tool_result",
        "tool_use_id": msg.tool_call_id,
        "content": convert_content_blocks(content.unwrap_or(&msg.content)),
        "is_error": msg.is_error,
    })
}

struct ConvertedAnthropicMessages {
    messages: Vec<MessageParam>,
    assistant_levels: HashMap<usize, AnthropicEffort>,
}

/// Converts tool definitions for native `tool_addition` blocks.
type ConvertToolDefinitions<'a> = dyn Fn(&[Tool]) -> Result<Vec<BetaTool>, ProviderError> + 'a;

fn convert_messages(
    transformed_messages: &[Message],
    is_oauth_token: bool,
    cache_control: Option<&CacheControlEphemeral>,
    allow_empty_signature: bool,
    managed_provider: Option<&str>,
    // Converts tool definitions for native `tool_addition` blocks; undefined when tool changes are not native.
    convert_tool_definitions: Option<&ConvertToolDefinitions<'_>>,
) -> Result<ConvertedAnthropicMessages, ProviderError> {
    let mut params: Vec<MessageParam> = Vec::new();
    let mut assistant_levels = HashMap::new();
    // Later system messages are held back and emitted directly before the next assistant
    // message that is sent (or at the end of the transcript). Assistant messages that convert to
    // no blocks are dropped, so holding past them keeps an update from landing before a user
    // message (#11091). Anthropic requires `tool_result` blocks to
    // immediately follow their `tool_use`, so a system message between them is rejected; this
    // also mirrors where the managed-effort system messages are inserted. As a result an
    // update placed before a user message in the transcript lands after it on the wire.
    let mut pending_system_messages: Vec<MessageParam> = Vec::new();

    let mut i = 0;
    while i < transformed_messages.len() {
        let msg = &transformed_messages[i];

        match msg {
            Message::System(msg) => {
                // Later system messages only reach this point when the model accepts them natively;
                // otherwise the transcript was collapsed into the leading message before conversion.
                let text = render_system_message_update(msg);
                let mut blocks: Vec<ContentBlockParam> = Vec::new();
                if !text.is_empty() {
                    blocks.push(json!({ "type": "text", "text": sanitize_surrogates(&text) }));
                }
                if let Some(convert_tool_definitions) = convert_tool_definitions {
                    let added = msg.tools_added.as_deref().unwrap_or_default();
                    let redefined: HashSet<&str> =
                        added.iter().map(|tool| tool.name.as_str()).collect();
                    for tool in msg.tools_removed.iter().flatten() {
                        // A new definition under the same name replaces the old one, so no removal is needed.
                        if redefined.contains(tool.name.as_str()) {
                            continue;
                        }
                        blocks.push(json!({
                            "type": "tool_removal",
                            "tool": {
                                "type": "tool_reference",
                                "name": if is_oauth_token { to_claude_code_name(&tool.name) } else { tool.name.clone() },
                            },
                        }));
                    }
                    for definition in convert_tool_definitions(added)? {
                        blocks.push(json!({
                            "type": "tool_addition",
                            "tool": { "type": "tool_definition", "definition": definition },
                        }));
                    }
                }
                if !blocks.is_empty() {
                    pending_system_messages.push(json!({ "role": "system", "content": blocks }));
                }
            }
            Message::User(msg) => match &msg.content {
                UserMessageContent::Text(content) => {
                    if !pi_js::trim(content).is_empty() {
                        params.push(json!({
                            "role": "user",
                            "content": sanitize_surrogates(content),
                        }));
                    }
                }
                UserMessageContent::Blocks(content) => {
                    let blocks: Vec<ContentBlockParam> = content
                        .iter()
                        .map(|item| match item {
                            TextOrImageContent::Text(item) => {
                                json!({ "type": "text", "text": sanitize_surrogates(&item.text) })
                            }
                            other => convert_non_text_block(other),
                        })
                        .collect();
                    let filtered_blocks: Vec<ContentBlockParam> = blocks
                        .into_iter()
                        .filter(|b| {
                            if b["type"] == "text" {
                                return !pi_js::trim(b["text"].as_str().unwrap_or_default())
                                    .is_empty();
                            }
                            true
                        })
                        .collect();
                    if !filtered_blocks.is_empty() {
                        params.push(json!({ "role": "user", "content": filtered_blocks }));
                    }
                }
            },
            Message::Assistant(msg) => {
                let mut blocks: Vec<ContentBlockParam> = Vec::new();

                for block in &msg.content {
                    match block {
                        AssistantContent::Text(block) => {
                            if pi_js::trim(&block.text).is_empty() {
                                continue;
                            }
                            blocks.push(
                                json!({ "type": "text", "text": sanitize_surrogates(&block.text) }),
                            );
                        }
                        AssistantContent::Thinking(block) => {
                            // Redacted thinking: pass the opaque payload back as redacted_thinking
                            if block.redacted == Some(true) {
                                let mut redacted = Map::new();
                                redacted.insert("type".to_owned(), json!("redacted_thinking"));
                                if let Some(signature) = &block.thinking_signature {
                                    redacted.insert("data".to_owned(), json!(signature.as_str()));
                                }
                                blocks.push(Value::Object(redacted));
                                continue;
                            }
                            let thinking_signature = block.thinking_signature.as_ref();
                            let has_thinking_signature = thinking_signature
                                .is_some_and(|signature| !pi_js::trim(signature).is_empty());
                            if pi_js::trim(&block.thinking).is_empty() && !has_thinking_signature {
                                continue;
                            }
                            // If thinking signature is missing/empty (e.g., from aborted stream),
                            // convert to plain text for Anthropic. Some compatible providers emit
                            // and accept empty signatures, so let marked models preserve the block.
                            if !has_thinking_signature {
                                blocks.push(if allow_empty_signature {
                                    json!({
                                        "type": "thinking",
                                        "thinking": sanitize_surrogates(&block.thinking),
                                        "signature": "",
                                    })
                                } else {
                                    json!({
                                        "type": "text",
                                        "text": sanitize_surrogates(&block.thinking),
                                    })
                                });
                            } else {
                                blocks.push(json!({
                                    "type": "thinking",
                                    "thinking": sanitize_surrogates(&block.thinking),
                                    "signature": thinking_signature.map(|signature| signature.as_str()),
                                }));
                            }
                        }
                        AssistantContent::ToolCall(block) => {
                            blocks.push(json!({
                                "type": "tool_use",
                                "id": block.id,
                                "name": if is_oauth_token { to_claude_code_name(&block.name) } else { block.name.clone() },
                                "input": block.arguments.to_value(),
                            }));
                        }
                        AssistantContent::Unknown(_) => {}
                    }
                }
                if blocks.is_empty() {
                    i += 1;
                    continue;
                }
                params.append(&mut pending_system_messages);
                let message_index = params.len();
                params.push(json!({ "role": "assistant", "content": blocks }));
                if let Some(managed_provider) = managed_provider
                    && msg.api == "anthropic-messages"
                    && msg.provider == managed_provider
                    && let Some(level) = msg
                        .provider_thinking_level
                        .as_deref()
                        .filter(|level| is_anthropic_effort(level))
                {
                    assistant_levels.insert(message_index, level.to_owned());
                }
            }
            Message::ToolResult(_) => {
                // Collect all consecutive toolResult messages, needed for z.ai Anthropic endpoint.
                let mut tool_results: Vec<ContentBlockParam> = Vec::new();
                // Anthropic rejects error tool results that contain anything but text, so their images follow
                // all tool results of the turn, which must come first in the user message (#10794).
                let mut error_images: Vec<ContentBlockParam> = Vec::new();
                let mut j = i;
                while let Some(Message::ToolResult(tool_msg)) = transformed_messages.get(j) {
                    let split = split_error_tool_result_images(tool_msg);
                    tool_results.push(convert_tool_result(
                        tool_msg,
                        split.as_ref().map(|split| split.content.as_slice()),
                    ));
                    if let Some(split) = split {
                        error_images.push(json!({ "type": "text", "text": split.caption }));
                        error_images.extend(split.images.iter().map(convert_image_block));
                    }
                    j += 1;
                }

                // Skip the messages we've already processed.
                i = j - 1;

                tool_results.extend(error_images);
                params.push(json!({ "role": "user", "content": tool_results }));
            }
        }
        i += 1;
    }

    params.append(&mut pending_system_messages);

    // Add cache_control to the last user or system message to cache conversation history
    if let Some(cache_control) = cache_control
        && let Some(last_message) = params.last_mut()
        && (last_message["role"] == "user" || last_message["role"] == "system")
    {
        match &mut last_message["content"] {
            Value::Array(content) => {
                if let Some(last_block) = content.last_mut()
                    && matches!(
                        last_block["type"].as_str(),
                        Some("text" | "image" | "tool_result" | "tool_addition" | "tool_removal")
                    )
                {
                    last_block["cache_control"] = cache_control.clone();
                }
            }
            content @ Value::String(_) => {
                let text = content.take();
                *content =
                    json!([{ "type": "text", "text": text, "cache_control": cache_control }]);
            }
            _ => {}
        }
    }

    Ok(ConvertedAnthropicMessages {
        messages: params,
        assistant_levels,
    })
}

fn is_anthropic_effort(value: &str) -> bool {
    matches!(value, "low" | "medium" | "high" | "xhigh" | "max")
}

fn insert_thinking_level_messages(
    converted: &ConvertedAnthropicMessages,
    active_effort: &str,
) -> Vec<MessageParam> {
    let mut messages: Vec<MessageParam> = Vec::new();
    for (index, message) in converted.messages.iter().enumerate() {
        if let Some(historical_effort) = converted.assistant_levels.get(&index) {
            messages.push(json!({
                "role": "system",
                "content": [],
                "output_config": { "effort": historical_effort },
            }));
        }
        messages.push(message.clone());
    }
    messages.push(json!({
        "role": "system",
        "content": [],
        "output_config": { "effort": active_effort },
    }));
    messages
}

fn should_use_fine_grained_tool_streaming_beta(model: &Model, context: &TranscriptContext) -> bool {
    !get_current_tools(&context.messages).is_empty()
        && !get_anthropic_compat(model).supports_eager_tool_input_streaming
}

// Keywords Anthropic strict tool use rejects with a 400 for the whole request.
// https://platform.claude.com/docs/en/build-with-claude/structured-outputs#json-schema-limitations
const ANTHROPIC_STRICT_UNSUPPORTED_KEYWORDS: [&str; 11] = [
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
    "maxItems",
    "uniqueItems",
    "minContains",
    "maxContains",
    "minProperties",
    "maxProperties",
];
const ANTHROPIC_STRICT_STRING_FORMATS: [&str; 10] = [
    "date-time",
    "time",
    "date",
    "duration",
    "email",
    "hostname",
    "uri",
    "ipv4",
    "ipv6",
    "uuid",
];

fn is_anthropic_strict_unsupported_keyword(key: &str, value: &Value) -> bool {
    if ANTHROPIC_STRICT_UNSUPPORTED_KEYWORDS.contains(&key) {
        return true;
    }
    if key == "minItems" {
        return value.as_f64() != Some(0.0) && value.as_f64() != Some(1.0);
    }
    if key == "format" {
        return !value
            .as_str()
            .is_some_and(|format| ANTHROPIC_STRICT_STRING_FORMATS.contains(&format));
    }
    false
}

fn convert_tools(
    tools: &[Tool],
    is_oauth_token: bool,
    supports_eager_tool_input_streaming: bool,
    supports_strict_tools: bool,
    cache_control: Option<&CacheControlEphemeral>,
    disable_preferred_strict_tools: bool,
) -> Result<Vec<BetaTool>, ProviderError> {
    let mut definitions = Vec::new();
    for (index, tool) in tools.iter().enumerate() {
        let strict = if disable_preferred_strict_tools && prefers_json_schema_strict_sampling(tool)
        {
            None
        } else {
            resolve_json_schema_strict_sampling(
                tool,
                supports_strict_tools,
                Some(&is_anthropic_strict_unsupported_keyword),
            )?
        };
        let parameters = get_json_schema_tool_parameters(tool, strict)?;
        let schema = &parameters;
        let present = |key: &str| schema.get(key).filter(|value| !value.is_null()).cloned();
        // Keep the declared dialect so nested keywords (such as Draft 7 tuple items) are read correctly.
        // Keep shared definitions for property $refs and additionalProperties for extra arguments.
        // Other root keywords stay out: Anthropic rejects root anyOf/oneOf/allOf with a 400.
        let mut legacy_input_schema = Map::new();
        legacy_input_schema.insert("type".to_owned(), json!("object"));
        legacy_input_schema.insert(
            "properties".to_owned(),
            present("properties").unwrap_or_else(|| json!({})),
        );
        legacy_input_schema.insert(
            "required".to_owned(),
            present("required").unwrap_or_else(|| json!([])),
        );
        for key in ["additionalProperties", "$schema", "$defs", "definitions"] {
            if let Some(value) = schema.get(key) {
                legacy_input_schema.insert(key.to_owned(), value.clone());
            }
        }
        let input_schema = if strict == Some(true) {
            let mut merged = match &parameters {
                Value::Object(parameters) => parameters.clone(),
                _ => Map::new(),
            };
            for (key, value) in legacy_input_schema {
                merged.insert(key, value);
            }
            merged
        } else {
            legacy_input_schema
        };

        let mut definition = Map::new();
        definition.insert(
            "name".to_owned(),
            json!(if is_oauth_token {
                to_claude_code_name(&tool.name)
            } else {
                tool.name.clone()
            }),
        );
        definition.insert("description".to_owned(), json!(tool.description));
        if supports_eager_tool_input_streaming {
            definition.insert("eager_input_streaming".to_owned(), Value::Bool(true));
        }
        if strict == Some(true) {
            definition.insert("strict".to_owned(), Value::Bool(true));
        }
        definition.insert("input_schema".to_owned(), Value::Object(input_schema));
        if let Some(cache_control) = cache_control
            && index == tools.len() - 1
        {
            definition.insert("cache_control".to_owned(), cache_control.clone());
        }
        definitions.push(Value::Object(definition));
    }
    Ok(definitions)
}

struct StopReasonResult {
    stop_reason: StopReason,
    error_message: Option<String>,
}

fn map_stop_reason(
    reason: &str,
    stop_details: Option<&Value>,
) -> Result<StopReasonResult, ProviderError> {
    let stop = |stop_reason| -> Result<StopReasonResult, ProviderError> {
        Ok(StopReasonResult {
            stop_reason,
            error_message: None,
        })
    };
    match reason {
        "end_turn" => stop(StopReason::Stop),
        "max_tokens" => stop(StopReason::Length),
        "tool_use" => stop(StopReason::ToolUse),
        "refusal" => Ok(StopReasonResult {
            stop_reason: StopReason::Error,
            error_message: Some(
                stop_details
                    .and_then(|details| details.get("explanation"))
                    .filter(|explanation| truthy(explanation))
                    .map(pi_js::abort::json_string)
                    .unwrap_or_else(|| "The model refused to complete the request".to_owned()),
            ),
        }),
        "pause_turn" => stop(StopReason::Stop), // Stop is good enough -> resubmit
        "stop_sequence" => stop(StopReason::Stop), // We don't supply stop sequences, so this should never happen
        // Content flagged by safety filters (not yet in SDK types)
        "sensitive" => Ok(StopReasonResult {
            stop_reason: StopReason::Error,
            error_message: Some("Provider stopped with: sensitive".to_owned()),
        }),
        // Handle unknown stop reasons gracefully (API may add new values)
        _ => Err(error(format!("Unhandled stop reason: {reason}"))),
    }
}

// From packages/ai/src/api/github-copilot-headers.ts (phase 7): the parts this file needs.

// Copilot expects X-Initiator to indicate whether the request is user-initiated
// or agent-initiated (e.g. follow-up after assistant/tool messages).
fn infer_copilot_initiator(messages: &[Message]) -> &'static str {
    match messages.last() {
        Some(last) if !matches!(last, Message::User(_)) => "agent",
        _ => "user",
    }
}

// Copilot requires Copilot-Vision-Request header when sending images
fn has_copilot_vision_input(messages: &[Message]) -> bool {
    messages.iter().any(|msg| match msg {
        Message::User(msg) => match &msg.content {
            UserMessageContent::Blocks(content) => content
                .iter()
                .any(|c| matches!(c, TextOrImageContent::Image(_))),
            UserMessageContent::Text(_) => false,
        },
        Message::ToolResult(msg) => msg
            .content
            .iter()
            .any(|c| matches!(c, TextOrImageContent::Image(_))),
        _ => false,
    })
}

fn build_copilot_dynamic_headers(messages: &[Message], has_images: bool) -> ProviderHeaders {
    let mut headers = ProviderHeaders::from([
        (
            "X-Initiator".to_owned(),
            Some(infer_copilot_initiator(messages).to_owned()),
        ),
        (
            "Openai-Intent".to_owned(),
            Some("conversation-edits".to_owned()),
        ),
    ]);

    if has_images {
        headers.insert("Copilot-Vision-Request".to_owned(), Some("true".to_owned()));
    }

    headers
}

// From packages/ai/src/utils/openrouter-cost.ts (phase 7): the parts this file needs.

fn is_valid_cost(value: Option<&Value>) -> Option<f64> {
    value
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && *value >= 0.0)
}

/// OpenRouter by provider ID, which survives baseUrl overrides, or by host, which covers regional endpoints.
fn is_open_router_model(model: &Model) -> bool {
    model.provider == "openrouter" || model.base_url.contains("openrouter.ai")
}

/// Replace the catalog total with OpenRouter's billed cost when the response contains complete, valid accounting.
fn apply_open_router_reported_cost(usage: &mut Usage, reported: &Value) {
    let Some(cost) = is_valid_cost(reported.get("cost")) else {
        return;
    };

    match reported.get("is_byok") {
        Some(Value::Bool(false)) => {
            usage.cost.total = cost;
            usage.cost.total_from_provider = Some(true);
        }
        Some(Value::Bool(true)) => {
            let Some(details) = reported
                .get("cost_details")
                .filter(|details| truthy(details))
            else {
                return;
            };
            let upstream_cost = match details.get("upstream_inference_cost") {
                Some(Value::Null) => {
                    let (Some(prompt), Some(completions)) = (
                        is_valid_cost(details.get("upstream_inference_prompt_cost")),
                        is_valid_cost(details.get("upstream_inference_completions_cost")),
                    ) else {
                        return;
                    };
                    Some(prompt + completions)
                }
                value => is_valid_cost(value),
            };
            let Some(upstream_cost) = upstream_cost.filter(|cost| cost.is_finite() && *cost >= 0.0)
            else {
                return;
            };
            usage.cost.total = cost + upstream_cost;
            usage.cost.total_from_provider = Some(true);
        }
        _ => {}
    }
}

// What @anthropic-ai/sdk 0.129.0 does for `client.beta.messages.create(body, options).asResponse()` (crate docs,
// deviations).

/// The SDK version the request names.
const SDK_VERSION: &str = "0.129.0";
/// `process.version` of the Node the requests claim to come from: the dev shell's Node.
pub const NODE_RUNTIME_VERSION: &str = "v24.22.3";
/// The SDK's `DEFAULT_TIMEOUT`: 10 minutes.
const DEFAULT_TIMEOUT_MS: f64 = 600_000.0;

/// The SDK client pi builds per request (`new PiAnthropic({ ... })`).
struct AnthropicClient {
    api_key: Option<String>,
    auth_token: Option<String>,
    base_url: String,
    fetch: Option<FetchFunction>,
    /// `config` for workload identity federation, whose token exchange is not ported.
    federation: Option<AnthropicFederationConfig>,
    default_headers: ProviderHeaders,
}

/// `requestOptions`: `{ signal?, timeout?, maxRetries: 0 }`.
#[derive(Clone)]
struct RequestOptions {
    signal: Option<AbortSignal>,
    timeout: Option<f64>,
}

/// The SDK's `APIError` for a response with an error status.
#[derive(Clone, Debug)]
pub struct AnthropicApiError {
    /// The SDK class name: `BadRequestError`, `RateLimitError`, ...
    pub name: &'static str,
    /// `APIError.makeMessage(status, error, message)`.
    pub message: String,
    pub status: Option<f64>,
    pub headers: Option<http::HeaderMap>,
    /// The JSON body of the response, which nests as deep as `JSON.parse` reads, so it is held in a `DropDeep`.
    pub error: Option<pi_js::DropDeep>,
    /// The `error.type` from the API response body, e.g. `"rate_limit_error"`.
    pub r#type: Option<String>,
}

impl fmt::Display for AnthropicApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for AnthropicApiError {}

impl AnthropicApiError {
    /// `APIError.generate(status, errorResponse, message, headers)` for a response with an error status.
    pub fn generate(
        status: f64,
        error: Option<Value>,
        message: Option<String>,
        headers: http::HeaderMap,
    ) -> Self {
        let name = match status as u16 {
            400 => "BadRequestError",
            401 => "AuthenticationError",
            403 => "PermissionDeniedError",
            404 => "NotFoundError",
            409 => "ConflictError",
            422 => "UnprocessableEntityError",
            429 => "RateLimitError",
            status if status >= 500 => "InternalServerError",
            _ => "APIError",
        };
        let r#type = error
            .as_ref()
            .and_then(|error| error.get("error"))
            .and_then(|error| error.get("type"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        Self {
            name,
            message: make_message(Some(status), error.as_ref(), message.as_deref()),
            status: Some(status),
            headers: Some(headers),
            error: error.map(pi_js::DropDeep),
            r#type,
        }
    }
}

/// `APIError.makeMessage`.
fn make_message(status: Option<f64>, error: Option<&Value>, message: Option<&str>) -> String {
    let msg = match error {
        Some(error) if error.get("message").is_some_and(truthy) => match &error["message"] {
            Value::String(message) => Some(message.clone()),
            message => Some(pi_js::stringify(message)),
        },
        Some(error) if truthy(error) => Some(pi_js::stringify(error)),
        _ => message.map(str::to_owned),
    }
    .filter(|msg| !msg.is_empty());

    match (status.filter(|status| *status != 0.0), msg) {
        (Some(status), Some(msg)) => format!("{} {msg}", pi_js::number_to_string(status)),
        (Some(status), None) => {
            format!("{} status code (no body)", pi_js::number_to_string(status))
        }
        (None, Some(msg)) => msg,
        (None, None) => "(no status code or body)".to_owned(),
    }
}

/// What a request of the client fails with.
#[derive(Debug)]
enum SendError {
    /// An `APIError` with a status.
    Api(Box<AnthropicApiError>),
    /// `APIConnectionError` or `APIConnectionTimeoutError`: a provider error without status and headers.
    Connection(Box<SdkError>),
    /// Any other error, which is no provider error.
    Other(ProviderError),
}

impl SendError {
    fn into_provider_error(self) -> ProviderError {
        match self {
            SendError::Api(error) => error,
            SendError::Connection(error) => error,
            SendError::Other(error) => error,
        }
    }
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SendError::Api(error) => fmt::Display::fmt(error, f),
            SendError::Connection(error) => fmt::Display::fmt(error, f),
            SendError::Other(error) => fmt::Display::fmt(error, f),
        }
    }
}

impl AsProviderError for SendError {
    fn as_provider_error(&self) -> Option<ProviderErrorFields<'_>> {
        match self {
            SendError::Api(error) => Some(ProviderErrorFields {
                status: error.status,
                headers: error.headers.as_ref(),
            }),
            SendError::Connection(_) => Some(ProviderErrorFields {
                status: None,
                headers: None,
            }),
            SendError::Other(_) => None,
        }
    }
}

/// The SDK's `buildHeaders`: names compare case-insensitively, a later value replaces an earlier one, and `null`
/// removes the header and is remembered.
#[derive(Default)]
struct NullableHeaders {
    /// Lower-case names.
    values: IndexMap<String, String>,
    nulls: HashSet<String>,
}

impl NullableHeaders {
    fn apply<'a>(&mut self, headers: impl IntoIterator<Item = (&'a str, Option<&'a str>)>) {
        for (name, value) in headers {
            let lower_name = name.to_lowercase();
            match value {
                None => {
                    self.values.shift_remove(&lower_name);
                    self.nulls.insert(lower_name);
                }
                Some(value) => {
                    self.values.insert(lower_name.clone(), value.to_owned());
                    self.nulls.remove(&lower_name);
                }
            }
        }
    }
}

/// `getPlatformHeaders()` on Node.
fn platform_headers() -> [(&'static str, String); 6] {
    let os = match std::env::consts::OS {
        "macos" => "MacOS".to_owned(),
        "linux" => "Linux".to_owned(),
        "windows" => "Windows".to_owned(),
        "freebsd" => "FreeBSD".to_owned(),
        "openbsd" => "OpenBSD".to_owned(),
        "android" => "Android".to_owned(),
        "ios" => "iOS".to_owned(),
        other => format!("Other:{other}"),
    };
    let arch = match std::env::consts::ARCH {
        "x86_64" => "x64".to_owned(),
        "aarch64" => "arm64".to_owned(),
        "arm" => "arm".to_owned(),
        "x86" => "other:ia32".to_owned(),
        other => format!("other:{other}"),
    };
    [
        ("X-Stainless-Lang", "js".to_owned()),
        ("X-Stainless-Package-Version", SDK_VERSION.to_owned()),
        ("X-Stainless-OS", os),
        ("X-Stainless-Arch", arch),
        ("X-Stainless-Runtime", "node".to_owned()),
        (
            "X-Stainless-Runtime-Version",
            NODE_RUNTIME_VERSION.to_owned(),
        ),
    ]
}

/// `ANTHROPIC_CUSTOM_HEADERS`: `Name: value` lines the SDK adds below the client's default headers.
fn custom_headers_env() -> Vec<(String, String)> {
    let Ok(custom_headers) = std::env::var("ANTHROPIC_CUSTOM_HEADERS") else {
        return Vec::new();
    };
    let mut parsed: IndexMap<String, String> = IndexMap::new();
    for line in custom_headers.split('\n') {
        if let Some(colon) = line.find(':') {
            parsed.insert(
                pi_js::trim(&line[..colon]).to_owned(),
                pi_js::trim(&line[colon + 1..]).to_owned(),
            );
        }
    }
    parsed.into_iter().collect()
}

/// `transformOutputFormat`: the deprecated `output_format` moves to `output_config.format`.
fn transform_output_format(params: &JsonObject) -> Result<JsonObject, SendError> {
    let Some(output_format) = params.get("output_format").filter(|format| truthy(format)) else {
        return Ok(params.clone());
    };

    if params
        .get("output_config")
        .and_then(|config| config.get("format"))
        .is_some_and(truthy)
    {
        return Err(SendError::Other(error(
            "Both output_format and output_config.format were provided. Please use only output_config.format (output_format is deprecated).",
        )));
    }

    let mut rest = params.clone();
    rest.shift_remove("output_format");
    let mut output_config = match params.get("output_config") {
        Some(Value::Object(config)) => config.clone(),
        _ => Map::new(),
    };
    output_config.insert("format".to_owned(), output_format.clone());
    rest.insert("output_config".to_owned(), Value::Object(output_config));
    Ok(rest)
}

/// `betas?.toString()`: an array joins its items with ",".
fn to_string_value(value: &Value) -> String {
    pi_js::abort::json_string(value)
}

impl AnthropicClient {
    /// `client.beta.messages.create(params, options).asResponse()` with `maxRetries: 0`.
    async fn create_message(
        &self,
        params: &JsonObject,
        options: &RequestOptions,
    ) -> Result<reqwest::Response, SendError> {
        // Transform deprecated output_format to output_config.format
        let mut body = transform_output_format(params)?;
        let betas = body.shift_remove("betas");
        let user_profile_id = body.shift_remove("user_profile_id");
        let workspace_id = body.shift_remove("workspace_id");

        if self.federation.is_some() {
            return Err(SendError::Other(error(FEDERATION_NOT_PORTED)));
        }

        let timeout = options.timeout.unwrap_or(DEFAULT_TIMEOUT_MS);
        let retry_count = "0".to_owned();
        let timeout_seconds = pi_js::number_to_string((timeout / 1000.0).trunc());

        let mut headers = NullableHeaders::default();
        let mut sdk_headers: Vec<(&str, String)> = vec![
            ("Accept", "application/json".to_owned()),
            ("User-Agent", format!("Anthropic/JS {SDK_VERSION}")),
            ("X-Stainless-Retry-Count", retry_count),
            ("X-Stainless-Timeout", timeout_seconds),
        ];
        sdk_headers.extend(platform_headers());
        sdk_headers.push((
            "anthropic-dangerous-direct-browser-access",
            "true".to_owned(),
        ));
        sdk_headers.push(("anthropic-version", "2023-06-01".to_owned()));
        headers.apply(
            sdk_headers
                .iter()
                .map(|(name, value)| (*name, Some(value.as_str()))),
        );
        // authHeaders
        if let Some(api_key) = &self.api_key {
            headers.apply([("X-Api-Key", Some(api_key.as_str()))]);
        }
        let authorization = self
            .auth_token
            .as_ref()
            .map(|auth_token| format!("Bearer {auth_token}"));
        if let Some(authorization) = &authorization {
            headers.apply([("Authorization", Some(authorization.as_str()))]);
        }
        let custom_headers = custom_headers_env();
        headers.apply(
            custom_headers
                .iter()
                .filter(|(name, _)| !self.default_headers.contains_key(name))
                .map(|(name, value)| (name.as_str(), Some(value.as_str()))),
        );
        headers.apply(
            self.default_headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_deref())),
        );
        // The encoder's body headers.
        headers.apply([("content-type", Some("application/json"))]);
        let betas = betas
            .filter(|betas| !betas.is_null())
            .map(|betas| to_string_value(&betas));
        let user_profile_id = user_profile_id
            .filter(|value| !value.is_null())
            .map(|value| to_string_value(&value));
        let workspace_id = workspace_id
            .filter(|value| !value.is_null())
            .map(|value| to_string_value(&value));
        headers.apply(
            [
                ("anthropic-beta", betas.as_deref()),
                ("anthropic-user-profile-id", user_profile_id.as_deref()),
                ("anthropic-workspace-id", workspace_id.as_deref()),
            ]
            .into_iter()
            .filter_map(|(name, value)| value.map(|value| (name, Some(value)))),
        );

        // validateHeaders
        let has_value = |name: &str| {
            headers
                .values
                .get(name)
                .is_some_and(|value| !value.is_empty())
        };
        if !has_value("x-api-key")
            && !has_value("authorization")
            && !headers.nulls.contains("x-api-key")
            && !headers.nulls.contains("authorization")
        {
            return Err(SendError::Other(error(
                "Could not resolve authentication method. Expected one of apiKey, authToken, credentials, config, or profile to be set. Or for one of the \"X-Api-Key\" or \"Authorization\" headers to be explicitly omitted",
            )));
        }

        if options.signal.as_ref().is_some_and(AbortSignal::aborted) {
            return Err(SendError::Api(Box::new(AnthropicApiError {
                name: "APIUserAbortError",
                message: "Request was aborted.".to_owned(),
                status: None,
                headers: None,
                error: None,
                r#type: None,
            })));
        }

        let base_url = if self.base_url.is_empty() {
            "https://api.anthropic.com"
        } else {
            &self.base_url
        };
        let path = "/v1/messages?beta=true";
        let url_text = if base_url.ends_with('/') {
            format!("{base_url}{}", &path[1..])
        } else {
            format!("{base_url}{path}")
        };
        // The SDK's `new URL(...)` throws a TypeError whose message is "Invalid URL" whatever the reason.
        let url = url::Url::parse(&url_text).map_err(|_| SendError::Other(error("Invalid URL")))?;

        let mut request = reqwest::Request::new(reqwest::Method::POST, url);
        let mut names: Vec<&String> = headers.values.keys().collect();
        names.sort();
        for name in names {
            let value = &headers.values[name];
            let header_name = http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|header_error| SendError::Other(Box::new(header_error)))?;
            let header_value = http::HeaderValue::from_str(value)
                .map_err(|header_error| SendError::Other(Box::new(header_error)))?;
            request.headers_mut().append(header_name, header_value);
        }
        *request.body_mut() = Some(pi_js::stringify(&Value::Object(body)).into());

        let fetch = self.fetch.clone().unwrap_or_else(global_fetch);
        let sleep = tokio::time::sleep(Duration::from_millis(timeout.max(0.0) as u64));
        let fetched = async {
            match &options.signal {
                None => tokio::select! {
                    response = fetch(request) => Some(response),
                    () = sleep => None,
                },
                Some(signal) => tokio::select! {
                    response = fetch(request) => Some(response),
                    () = sleep => None,
                    () = signal.wait() => Some(Err(Box::new(DomException::new(
                        "This operation was aborted",
                        "AbortError",
                    )) as Box<dyn Error + Send + Sync>)),
                },
            }
        }
        .await;
        let response = match fetched {
            None => {
                return Err(SendError::Connection(Box::new(SdkError {
                    name: "APIConnectionTimeoutError".to_owned(),
                    ..SdkError::new("Request timed out.")
                })));
            }
            Some(Err(fetch_error)) => {
                if options.signal.as_ref().is_some_and(AbortSignal::aborted) {
                    return Err(SendError::Api(Box::new(AnthropicApiError {
                        name: "APIUserAbortError",
                        message: "Request was aborted.".to_owned(),
                        status: None,
                        headers: None,
                        error: None,
                        r#type: None,
                    })));
                }
                let connection_error = match fetch_error.downcast::<reqwest::Error>() {
                    Ok(reqwest_error) if reqwest_error.is_timeout() => SdkError {
                        name: "APIConnectionTimeoutError".to_owned(),
                        ..SdkError::new("Request timed out.")
                    },
                    Ok(reqwest_error) => SdkError::connection_error(&reqwest_error),
                    Err(other) => SdkError {
                        name: "APIConnectionError".to_owned(),
                        cause: Some(Arc::from(other)),
                        ..SdkError::new("Connection error.")
                    },
                };
                return Err(SendError::Connection(Box::new(connection_error)));
            }
            Some(Ok(response)) => response,
        };

        if !response.status().is_success() {
            let status = f64::from(response.status().as_u16());
            let response_headers = response.headers().clone();
            let err_text = match response.text().await {
                Ok(text) => text,
                Err(read_error) => read_error.to_string(),
            };
            let err_json = json_parse(&err_text).ok();
            let err_message = if err_json.as_ref().is_some_and(truthy) {
                None
            } else {
                Some(err_text)
            };
            return Err(SendError::Api(Box::new(AnthropicApiError::generate(
                status,
                err_json,
                err_message,
                response_headers,
            ))));
        }

        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Context;
    use crate::utils::streaming_json::SharedJson;
    use crate::utils::transcript::normalize_context;
    use pi_js::abort::AbortController;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// One request of a test: what the fake fetch answers.
    #[derive(Clone)]
    struct CannedResponse {
        status: u16,
        chunks: Vec<String>,
    }

    /// One `stream` or `streamSimple` call, run the same way against upstream's dist and this port.
    #[derive(Clone)]
    struct Scenario {
        model: Value,
        context: Value,
        /// The options object upstream gets; the port reads `apiKey`, `sessionId`, `maxRetries`, `cacheRetention`,
        /// `reasoning` and `toolChoice` from it and puts the rest in `extra`.
        options: Value,
        simple: bool,
        responses: Vec<CannedResponse>,
        /// Abort the signal when the stream reports its n-th provider event.
        abort_after_events: Option<usize>,
    }

    fn model(overrides: Value) -> Value {
        let mut model = json!({
            "id": "claude-x", "name": "Claude X", "api": "anthropic-messages", "provider": "anthropic",
            "baseUrl": "https://api.anthropic.com", "reasoning": true, "input": ["text", "image"],
            "cost": { "input": 3, "output": 15, "cacheRead": 0.3, "cacheWrite": 3.75 },
            "contextWindow": 200000, "maxTokens": 8000,
        });
        for (key, value) in overrides.as_object().unwrap() {
            model[key] = value.clone();
        }
        model
    }

    fn sse(events: &[Value]) -> Vec<String> {
        events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {}\n\n",
                    event["type"].as_str().unwrap(),
                    pi_js::stringify(event)
                )
            })
            .collect()
    }

    fn ok(events: &[Value]) -> Vec<CannedResponse> {
        vec![CannedResponse {
            status: 200,
            chunks: sse(events),
        }]
    }

    fn message_start(id: &str) -> Value {
        json!({ "type": "message_start", "message": { "id": id, "model": "claude-x",
            "usage": { "input_tokens": 10, "output_tokens": 1, "cache_read_input_tokens": 2,
                "cache_creation_input_tokens": 3 } } })
    }

    fn message_delta(stop_reason: &str) -> Value {
        json!({ "type": "message_delta", "delta": { "stop_reason": stop_reason }, "usage": { "output_tokens": 5 } })
    }

    fn text_events(id: &str) -> Vec<Value> {
        vec![
            message_start(id),
            json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
            json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "Hel" } }),
            json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "lo" } }),
            json!({ "type": "content_block_stop", "index": 0 }),
            message_delta("end_turn"),
            json!({ "type": "message_stop" }),
        ]
    }

    fn hi() -> Value {
        json!({ "systemPrompt": "sys", "messages": [{ "role": "user", "content": "hi", "timestamp": 1 }] })
    }

    fn scenario(options: Value, responses: Vec<CannedResponse>) -> Scenario {
        Scenario {
            model: model(json!({})),
            context: hi(),
            options,
            simple: false,
            responses,
            abort_after_events: None,
        }
    }

    /// What one scenario gives: the requests sent, the event types, and the final message as JSON text with
    /// `timestamp` and `durationMs` (and diagnostic timestamps) set to 0.
    fn normalized_message(mut message: AssistantMessage) -> String {
        message.timestamp = 0.0;
        message.duration_ms = Some(0.0);
        for diagnostic in message.diagnostics.iter_mut().flatten() {
            diagnostic.timestamp = 0.0;
        }
        pi_js::to_string(&message).unwrap()
    }

    /// Runs the scenarios in order with upstream's dist at the pin.
    fn run_upstream(scenarios: &[Scenario]) -> Vec<Value> {
        let wire: Vec<Value> = scenarios
            .iter()
            .map(|scenario| {
                json!({
                    "model": scenario.model,
                    "context": scenario.context,
                    "options": scenario.options,
                    "simple": scenario.simple,
                    "responses": scenario.responses.iter().map(|response| json!({
                        "status": response.status, "chunks": response.chunks,
                    })).collect::<Vec<_>>(),
                    "abortAfterEvents": scenario.abort_after_events,
                })
            })
            .collect();
        let script = format!(
            r#"(async () => {{
                const {{ stream, streamSimple }} = await import("@earendil-works/pi-ai/api/anthropic-messages");
                const {{ normalizeContext }} = await import("@earendil-works/pi-ai/utils/transcript");
                const results = [];
                for (const s of {scenarios}) {{
                    const requests = [];
                    const encoder = new TextEncoder();
                    const fetch = async (url, init) => {{
                        requests.push({{ url: String(url), headers: Object.fromEntries(new Headers(init.headers).entries()), body: init.body }});
                        const response = s.responses[Math.min(requests.length, s.responses.length) - 1];
                        const body = new ReadableStream({{ start(controller) {{
                            for (const chunk of response.chunks) controller.enqueue(encoder.encode(chunk));
                            controller.close();
                        }} }});
                        return new Response(body, {{ status: response.status, headers: {{
                            "content-type": response.status === 200 ? "text/event-stream" : "application/json",
                        }} }});
                    }};
                    const controller = new AbortController();
                    let seen = 0;
                    const options = {{ ...s.options, fetch, signal: controller.signal, onProviderStreamEvent: () => {{
                        seen += 1;
                        if (seen === s.abortAfterEvents) controller.abort();
                    }} }};
                    const result = (s.simple ? streamSimple : stream)(s.model, normalizeContext(s.context), options);
                    const events = [];
                    for await (const event of result) events.push(event.type);
                    const message = await result.result();
                    const normalized = {{ ...message, timestamp: 0, durationMs: 0 }};
                    if (normalized.diagnostics) normalized.diagnostics = normalized.diagnostics.map((d) => ({{ ...d, timestamp: 0 }}));
                    results.push({{ requests, events, message: JSON.stringify(normalized) }});
                }}
                return results;
            }})()"#,
            scenarios = pi_js::stringify(&Value::Array(wire)),
        );
        let results = pi_oracle::Oracle::shared()
            .call("", "eval", &[Value::String(script)])
            .unwrap();
        results.as_array().unwrap().clone()
    }

    fn header_map(headers: &http::HeaderMap) -> Value {
        let mut names: Vec<&str> = headers.keys().map(http::HeaderName::as_str).collect();
        names.sort();
        names.dedup();
        Value::Object(
            names
                .into_iter()
                .map(|name| {
                    let values: Vec<&str> = headers
                        .get_all(name)
                        .iter()
                        .map(|value| value.to_str().unwrap())
                        .collect();
                    (name.to_owned(), json!(values.join(", ")))
                })
                .collect(),
        )
    }

    /// A fetch that records each request and answers with the next canned response, one body chunk per string.
    fn fake_fetch(
        responses: Vec<CannedResponse>,
        requests: Arc<Mutex<Vec<Value>>>,
    ) -> FetchFunction {
        Arc::new(move |request: reqwest::Request| {
            let body = request
                .body()
                .and_then(reqwest::Body::as_bytes)
                .map(|bytes| String::from_utf8(bytes.to_vec()).unwrap());
            let mut requests_lock = requests.lock();
            requests_lock.push(json!({
                "url": request.url().as_str(),
                "headers": header_map(request.headers()),
                "body": body,
            }));
            let response = responses[requests_lock.len().min(responses.len()) - 1].clone();
            drop(requests_lock);
            Box::pin(async move {
                let chunks = response
                    .chunks
                    .into_iter()
                    .map(|chunk| Ok::<_, std::io::Error>(Bytes::from(chunk)));
                let response = http::Response::builder()
                    .status(response.status)
                    .header(
                        "content-type",
                        if response.status == 200 {
                            "text/event-stream"
                        } else {
                            "application/json"
                        },
                    )
                    .body(reqwest::Body::wrap_stream(futures::stream::iter(chunks)))
                    .unwrap();
                Ok(reqwest::Response::from(response))
            })
        })
    }

    fn stream_options(options: &Value) -> StreamOptions {
        let mut base = StreamOptions::default();
        base.base.api_key = string_field(options, "apiKey");
        base.base.max_retries = options.get("maxRetries").and_then(Value::as_f64);
        base.session_id = string_field(options, "sessionId");
        base.cache_retention = options
            .get("cacheRetention")
            .map(|retention| pi_js::from_value(retention.clone()).unwrap());
        base.max_tokens = options.get("maxTokens").and_then(Value::as_f64);
        base.temperature = options.get("temperature").and_then(Value::as_f64);
        base.metadata = options.get("metadata").and_then(Value::as_object).cloned();
        base
    }

    /// The event's `type`, read without serializing its partial message, which may nest too deep to write.
    fn event_type(event: &AssistantMessageEvent) -> &'static str {
        match event {
            AssistantMessageEvent::Start { .. } => "start",
            AssistantMessageEvent::TextStart { .. } => "text_start",
            AssistantMessageEvent::TextDelta { .. } => "text_delta",
            AssistantMessageEvent::TextEnd { .. } => "text_end",
            AssistantMessageEvent::ThinkingStart { .. } => "thinking_start",
            AssistantMessageEvent::ThinkingDelta { .. } => "thinking_delta",
            AssistantMessageEvent::ThinkingEnd { .. } => "thinking_end",
            AssistantMessageEvent::ToolcallStart { .. } => "toolcall_start",
            AssistantMessageEvent::ToolcallDelta { .. } => "toolcall_delta",
            AssistantMessageEvent::ToolcallEnd { .. } => "toolcall_end",
            AssistantMessageEvent::Done { .. } => "done",
            AssistantMessageEvent::Error { .. } => "error",
        }
    }

    /// Runs the scenarios in order with this port, in the shape `run_upstream` returns.
    async fn run_rust(scenarios: &[Scenario]) -> Vec<Value> {
        let mut results = Vec::new();
        for scenario in scenarios {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let controller = AbortController::new();
            let seen = Arc::new(AtomicUsize::new(0));
            let mut base = stream_options(&scenario.options);
            base.base.fetch = Some(fake_fetch(scenario.responses.clone(), requests.clone()));
            base.base.signal = Some(controller.signal().clone());
            let abort_after = scenario.abort_after_events;
            let abort = controller.clone();
            base.on_provider_stream_event = Some(Arc::new(move |_event, _model| {
                if Some(seen.fetch_add(1, Ordering::SeqCst) + 1) == abort_after {
                    abort.abort(None);
                }
                Box::pin(async { Ok(()) })
            }));
            let model: Model = pi_js::from_value(scenario.model.clone()).unwrap();
            let context: Context = pi_js::from_value(scenario.context.clone()).unwrap();
            let context = normalize_context(&context);
            let result = if scenario.simple {
                let options = SimpleStreamOptions {
                    base,
                    reasoning: scenario
                        .options
                        .get("reasoning")
                        .map(|level| pi_js::from_value(level.clone()).unwrap()),
                    tool_choice: scenario
                        .options
                        .get("toolChoice")
                        .map(|choice| pi_js::from_value(choice.clone()).unwrap()),
                    ..SimpleStreamOptions::default()
                };
                stream_simple(&model, &context, Some(options))
            } else {
                let mut extra = object(scenario.options.clone());
                for key in [
                    "apiKey",
                    "maxRetries",
                    "sessionId",
                    "cacheRetention",
                    "maxTokens",
                ] {
                    extra.shift_remove(key);
                }
                stream(
                    &model,
                    &context,
                    Some(ProviderStreamOptions { base, extra }),
                )
            };
            let mut events = Vec::new();
            let mut iter = result.iter();
            while let Some(event) = iter.next().await {
                events.push(json!(event_type(&event)));
            }
            let message = result.result().await;
            results.push(json!({
                "requests": requests.lock().clone(),
                "events": events,
                "message": normalized_message(message),
            }));
        }
        results
    }

    /// Compares the port with upstream: the requests byte for byte (headers apart from the ones that name the
    /// client), the event types, and the final message's JSON text.
    async fn assert_matches_upstream(scenarios: &[Scenario]) -> Vec<Value> {
        let expected = run_upstream(scenarios);
        let actual = run_rust(scenarios).await;
        assert_eq!(actual.len(), expected.len());
        for (index, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            let strip = |result: &Value| {
                let mut result = result.clone();
                for request in result["requests"].as_array_mut().unwrap() {
                    let headers = request["headers"].as_object_mut().unwrap();
                    // pi's identity names the runtime it runs on.
                    if headers
                        .get("user-agent")
                        .and_then(Value::as_str)
                        .is_some_and(|agent| agent.starts_with("pi/"))
                    {
                        headers.remove("user-agent");
                    }
                }
                result
            };
            assert_eq!(strip(actual), strip(expected), "scenario {index}");
        }
        actual
    }

    #[tokio::test]
    async fn events_nested_1_000_and_100_000_levels_deep_stream_as_upstream() {
        for depth in [1_000, 100_000] {
            let deep = format!("{}{}", "[".repeat(depth - 2), "]".repeat(depth - 2));
            let mut chunks = sse(&text_events("msg_deep"));
            chunks[2] = format!(
                "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":\"Hel\"}},\"deep\":{deep}}}\n\n"
            );
            let mut malformed = chunks.clone();
            malformed[3] = format!(
                "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"deep\":{deep},\n\n"
            );
            let results = assert_matches_upstream(&[
                scenario(
                    json!({ "apiKey": "sk-ant-api" }),
                    vec![CannedResponse {
                        status: 200,
                        chunks,
                    }],
                ),
                scenario(
                    json!({ "apiKey": "sk-ant-api", "maxRetries": 0 }),
                    vec![CannedResponse {
                        status: 200,
                        chunks: malformed,
                    }],
                ),
            ])
            .await;
            assert!(
                results[0]["message"].as_str().unwrap().contains("Hello"),
                "{depth}"
            );
            assert!(
                results[1]["message"]
                    .as_str()
                    .unwrap()
                    .contains("Could not parse Anthropic SSE event"),
                "{depth}"
            );
        }
    }

    /// A tool call whose `content_block_start` input nests 100,000 levels deep, which upstream keeps as the call's
    /// arguments until the streamed arguments replace them, read on a thread with a 2 MiB stack by a hook that
    /// keeps every event it sees and then lets them go.
    #[test]
    fn a_tool_call_started_with_input_nested_100_000_levels_deep_streams_as_upstream() {
        let deep = format!("{}{}", "[".repeat(99_998), "]".repeat(99_998));
        let mut chunks = sse(&[
            message_start("msg_tool"),
            json!({ "type": "content_block_start", "index": 0,
                "content_block": { "type": "tool_use", "id": "toolu_1", "name": "get", "input": {} } }),
            json!({ "type": "content_block_delta", "index": 0,
                "delta": { "type": "input_json_delta", "partial_json": "{\"a\":1}" } }),
            json!({ "type": "content_block_stop", "index": 0 }),
            message_delta("tool_use"),
            json!({ "type": "message_stop" }),
        ]);
        chunks[1] = format!(
            "event: content_block_start\ndata: {{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"get\",\"input\":{{\"deep\":{deep}}}}}}}\n\n"
        );
        let scenarios = [scenario(
            json!({ "apiKey": "sk-ant-api" }),
            vec![CannedResponse {
                status: 200,
                chunks,
            }],
        )];
        let expected = run_upstream(&scenarios);
        let actual = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(run_rust(&scenarios))
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(actual[0]["events"], expected[0]["events"]);
        assert_eq!(actual[0]["message"], expected[0]["message"]);
        assert!(
            actual[0]["message"]
                .as_str()
                .unwrap()
                .contains(r#""arguments":{"a":1}"#)
        );
    }

    /// A content block of a type upstream does not know, nested 100,000 levels deep in its `content_block_start`,
    /// and in a delta for it, before a text block, read on a thread with a 2 MiB stack with a hook that is passed
    /// every event.
    #[test]
    fn an_unknown_content_block_nested_100_000_levels_deep_streams_as_upstream() {
        let deep = format!("{}{}", "[".repeat(99_999), "]".repeat(99_999));
        let mut chunks = sse(&[
            message_start("msg_unknown"),
            json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "mystery" } }),
            json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "mystery_delta" } }),
            json!({ "type": "content_block_stop", "index": 0 }),
            json!({ "type": "content_block_start", "index": 1, "content_block": { "type": "text", "text": "" } }),
            json!({ "type": "content_block_delta", "index": 1, "delta": { "type": "text_delta", "text": "Hello" } }),
            json!({ "type": "content_block_stop", "index": 1 }),
            message_delta("end_turn"),
            json!({ "type": "message_stop" }),
        ]);
        chunks[1] = format!(
            "event: content_block_start\ndata: {{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{{\"type\":\"mystery\",\"payload\":{deep}}}}}\n\n"
        );
        chunks[2] = format!(
            "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"mystery_delta\",\"payload\":{deep}}}}}\n\n"
        );
        let scenarios = [scenario(
            json!({ "apiKey": "sk-ant-api" }),
            vec![CannedResponse {
                status: 200,
                chunks,
            }],
        )];
        let expected = run_upstream(&scenarios);
        let actual = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(run_rust(&scenarios))
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(actual[0]["events"], expected[0]["events"]);
        assert_eq!(actual[0]["message"], expected[0]["message"]);
        assert!(actual[0]["message"].as_str().unwrap().contains("Hello"));
    }

    #[tokio::test]
    async fn text_stream_matches_upstream() {
        let results = assert_matches_upstream(&[scenario(
            json!({ "apiKey": "sk-ant-api" }),
            ok(&text_events("msg_text")),
        )])
        .await;
        assert_eq!(
            results[0]["requests"][0]["url"],
            "https://api.anthropic.com/v1/messages?beta=true"
        );
    }

    #[tokio::test]
    async fn oauth_request_looks_like_claude_code() {
        let results = assert_matches_upstream(&[Scenario {
            context: json!({ "systemPrompt": "sys", "messages": [{ "role": "user", "content": "hi", "timestamp": 1 }],
                "tools": [{ "name": "read", "description": "Read a file",
                    "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] } }] }),
            ..scenario(
                json!({ "apiKey": "sk-ant-oat-token", "sessionId": "anthropic-test-oauth" }),
                ok(&[
                    message_start("msg_oauth"),
                    json!({ "type": "content_block_start", "index": 0,
                        "content_block": { "type": "tool_use", "id": "toolu_1", "name": "Read", "input": {} } }),
                    json!({ "type": "content_block_delta", "index": 0,
                        "delta": { "type": "input_json_delta", "partial_json": "{\"path\":" } }),
                    json!({ "type": "content_block_delta", "index": 0,
                        "delta": { "type": "input_json_delta", "partial_json": "\"a.txt\"}" } }),
                    json!({ "type": "content_block_stop", "index": 0 }),
                    message_delta("tool_use"),
                    json!({ "type": "message_stop" }),
                ]),
            )
        }])
        .await;
        let headers = &results[0]["requests"][0]["headers"];
        assert_eq!(
            headers["user-agent"],
            format!("claude-cli/{CLAUDE_CODE_VERSION}")
        );
        assert_eq!(headers["authorization"], "Bearer sk-ant-oat-token");
        assert_eq!(headers["x-app"], "cli");
    }

    #[tokio::test]
    async fn tool_call_thinking_and_usage_match_upstream() {
        assert_matches_upstream(&[Scenario {
            model: model(json!({ "headers": { "x-model": "m" } })),
            context: json!({ "systemPrompt": "sys", "messages": [
                { "role": "user", "content": [{ "type": "text", "text": "look" },
                    { "type": "image", "data": "aGk=", "mimeType": "image/png" }], "timestamp": 1 },
                { "role": "assistant", "content": [
                    { "type": "thinking", "thinking": "hmm", "thinkingSignature": "sig" },
                    { "type": "toolCall", "id": "call|1", "name": "write", "arguments": { "path": "a" } }],
                    "api": "anthropic-messages", "provider": "anthropic", "model": "claude-x",
                    "usage": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 } },
                    "stopReason": "toolUse", "timestamp": 2 },
                { "role": "toolResult", "toolCallId": "call|1", "toolName": "write",
                    "content": [{ "type": "text", "text": "failed" }, { "type": "image", "data": "aGk=", "mimeType": "image/png" }],
                    "isError": true, "timestamp": 3 }],
                "tools": [{ "name": "write", "description": "Write a file",
                    "parameters": { "type": "object", "properties": { "path": { "type": "string" } } } }] }),
            ..scenario(
                json!({ "apiKey": "sk-ant-api", "thinkingEnabled": true, "thinkingBudgetTokens": 2048,
                    "toolChoice": "auto", "cacheRetention": "long" }),
                ok(&[
                    json!({ "type": "message_start", "message": { "id": "msg_tool", "model": "claude-y",
                        "usage": { "input_tokens": 100, "output_tokens": 1,
                            "cache_creation": { "ephemeral_1h_input_tokens": 7 } } } }),
                    json!({ "type": "content_block_start", "index": 0,
                        "content_block": { "type": "thinking", "thinking": "" } }),
                    json!({ "type": "content_block_delta", "index": 0,
                        "delta": { "type": "thinking_delta", "thinking": "Let me" } }),
                    json!({ "type": "content_block_delta", "index": 0,
                        "delta": { "type": "signature_delta", "signature": "c2ln" } }),
                    json!({ "type": "content_block_stop", "index": 0 }),
                    json!({ "type": "content_block_start", "index": 1,
                        "content_block": { "type": "redacted_thinking", "data": "opaque" } }),
                    json!({ "type": "content_block_stop", "index": 1 }),
                    json!({ "type": "content_block_start", "index": 2,
                        "content_block": { "type": "tool_use", "id": "toolu_2", "name": "write", "input": {} } }),
                    json!({ "type": "content_block_delta", "index": 2,
                        "delta": { "type": "input_json_delta", "partial_json": "{\"path\": \"b\", \"n\": [1," } }),
                    json!({ "type": "content_block_stop", "index": 2 }),
                    json!({ "type": "message_delta", "delta": { "stop_reason": "max_tokens" },
                        "usage": { "output_tokens": 50, "cache_read_input_tokens": 4,
                            "output_tokens_details": { "thinking_tokens": 20 } } }),
                    json!({ "type": "message_stop" }),
                ]),
            )
        }])
        .await;
    }

    #[tokio::test]
    async fn errors_match_upstream() {
        let error_body = |text: &str| {
            vec![CannedResponse {
                status: 400,
                chunks: vec![text.to_owned()],
            }]
        };
        let refusal = vec![
            message_start("msg_refusal"),
            json!({ "type": "message_delta", "delta": { "stop_reason": "refusal",
                "stop_details": { "explanation": "Not allowed" } }, "usage": { "output_tokens": 0 } }),
            json!({ "type": "message_stop" }),
        ];
        let mut unknown_stop = text_events("msg_unknown");
        unknown_stop[5] = message_delta("new_reason");
        let mut no_stop = text_events("msg_no_stop");
        no_stop.pop();
        let mut no_stop_reason = text_events("msg_no_reason");
        no_stop_reason.remove(5);
        let mut sse_error = sse(&text_events("msg_sse_error")[..3]);
        sse_error.push("event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n".to_owned());
        let options = json!({ "apiKey": "sk-ant-api", "maxRetries": 0 });
        assert_matches_upstream(&[
            scenario(
                options.clone(),
                error_body(r#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long"}}"#),
            ),
            scenario(options.clone(), error_body("plain text error")),
            scenario(options.clone(), error_body("")),
            scenario(options.clone(), ok(&refusal)),
            scenario(options.clone(), ok(&unknown_stop)),
            scenario(options.clone(), ok(&no_stop)),
            scenario(options.clone(), ok(&no_stop_reason)),
            scenario(options.clone(), vec![CannedResponse { status: 200, chunks: sse_error }]),
            scenario(
                options.clone(),
                vec![CannedResponse {
                    status: 200,
                    chunks: vec!["event: message_start\ndata: {not json\n\n".to_owned()],
                }],
            ),
        ])
        .await;
    }

    /// Upstream's `streamSimple` throws without auth; the port's stream ends with the error the lazy wrapper makes
    /// of the throw.
    #[tokio::test]
    async fn stream_simple_without_auth_ends_with_the_error() {
        let model: Model = pi_js::from_value(model(json!({}))).unwrap();
        let context = normalize_context(&pi_js::from_value(hi()).unwrap());
        let message = stream_simple(&model, &context, None).result().await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some("No API key for provider: anthropic")
        );
        let expected = pi_oracle::Oracle::shared()
            .call(
                "",
                "eval",
                &[Value::String(format!(
                    r#"(async () => {{
                        const {{ streamSimple }} = await import("@earendil-works/pi-ai/api/anthropic-messages");
                        const {{ normalizeContext }} = await import("@earendil-works/pi-ai/utils/transcript");
                        try {{ streamSimple({model}, normalizeContext({context})); return "no throw"; }}
                        catch (error) {{ return error.message; }}
                    }})()"#,
                    model = pi_js::stringify(&super::tests::model(json!({}))),
                    context = pi_js::stringify(&hi()),
                ))],
            )
            .unwrap();
        assert_eq!(expected, "No API key for provider: anthropic");
    }

    #[tokio::test]
    async fn request_variants_match_upstream() {
        let history = json!({ "systemPrompt": "sys", "messages": [
            { "role": "user", "content": "hi", "timestamp": 1 },
            { "role": "assistant", "content": [{ "type": "text", "text": "Hello" }, { "type": "thinking", "thinking": "", "thinkingSignature": "" }],
                "api": "anthropic-messages", "provider": "anthropic", "model": "claude-x", "providerThinkingLevel": "medium",
                "usage": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                    "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 } },
                "stopReason": "stop", "timestamp": 2 },
            { "role": "user", "content": [{ "type": "image", "data": "aGk=", "mimeType": "image/png" }], "timestamp": 3 }],
            "tools": [{ "name": "grep", "description": "Search",
                "parameters": { "type": "object", "properties": { "n": { "type": "integer", "minimum": 1 } }, "required": ["n"],
                    "additionalProperties": false },
                "constrainedSampling": { "type": "json_schema", "strict": "prefer" } }] });
        let mut fallback = text_events("msg_fallback");
        fallback[0]["message"]["model"] = json!("claude-small");
        assert_matches_upstream(&[
            Scenario {
                model: model(json!({ "compat": { "supportsMidConvoEffort": true, "supportsStrictTools": true } })),
                context: history.clone(),
                ..scenario(json!({ "apiKey": "sk-ant-api", "effort": "xhigh", "temperature": 0.5,
                    "metadata": { "user_id": "u1", "other": 1 } }), ok(&text_events("msg_effort")))
            },
            Scenario {
                model: model(json!({ "provider": "github-copilot", "baseUrl": "https://api.githubcopilot.com" })),
                context: history.clone(),
                ..scenario(json!({ "apiKey": "copilot-token", "sessionId": "anthropic-test-copilot" }), ok(&text_events("msg_copilot")))
            },
            Scenario {
                model: model(json!({ "provider": "openrouter", "baseUrl": "https://openrouter.ai/api",
                    "compat": { "allowEmptySignature": true } })),
                context: history.clone(),
                ..scenario(json!({ "apiKey": "or-key", "sessionId": "anthropic-test-openrouter", "temperature": 0.2,
                    "thinkingEnabled": false }), ok(&text_events("msg_openrouter")))
            },
            Scenario {
                model: model(json!({ "compat": { "allowedFallbackModels": [
                    { "provider": "anthropic", "model": "claude-small", "cost": { "input": 1, "output": 2, "cacheRead": 0, "cacheWrite": 0 } }] } })),
                ..scenario(json!({ "apiKey": "sk-ant-api", "cacheRetention": "none", "sessionId": "anthropic-test-fallback" }), ok(&fallback))
            },
            Scenario {
                model: model(json!({ "headers": { "anthropic-beta": "a, b,a" } })),
                context: history.clone(),
                ..scenario(json!({ "apiKey": "sk-ant-oat-x", "thinkingEnabled": true, "interleavedThinking": false,
                    "thinkingDisplay": "omitted", "toolChoice": { "type": "tool", "name": "grep" } }), ok(&text_events("msg_betas")))
            },
        ])
        .await;
    }

    #[tokio::test]
    async fn abort_matches_upstream() {
        let results = assert_matches_upstream(&[Scenario {
            abort_after_events: Some(3),
            ..scenario(
                json!({ "apiKey": "sk-ant-api" }),
                ok(&text_events("msg_abort")),
            )
        }])
        .await;
        assert!(
            results[0]["message"]
                .as_str()
                .unwrap()
                .contains(r#""stopReason":"aborted""#)
        );
    }

    #[tokio::test]
    async fn unknown_content_blocks_are_sent_as_upstream_sends_them() {
        let file = json!({ "type": "file", "file": "x.csv", "name": "x.csv", "mimeType": "text/csv", "size": 1, "number": 1 });
        // The agent app's stored image: an image block without `data`.
        let stored_image = json!({ "type": "image", "file": "a.png", "mimeType": "image/png", "width": 1, "height": 1 });
        let results = assert_matches_upstream(&[Scenario {
            context: json!({ "messages": [
                { "role": "user", "content": [{ "type": "text", "text": "see file" }, file, stored_image], "timestamp": 1 },
                { "role": "assistant", "content": [{ "type": "text", "text": "ok" }, { "type": "mystery", "text": "x" }],
                    "api": "anthropic-messages", "provider": "anthropic", "model": "claude-x",
                    "usage": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 } },
                    "stopReason": "stop", "timestamp": 2 },
                { "role": "user", "content": [file], "timestamp": 3 }] }),
            ..scenario(json!({ "apiKey": "sk-ant-api" }), ok(&text_events("msg_file")))
        }])
        .await;
        let body: Value =
            serde_json::from_str(results[0]["requests"][0]["body"].as_str().unwrap()).unwrap();
        assert_eq!(
            body["messages"][0]["content"][1],
            json!({ "type": "image", "source": { "type": "base64", "media_type": "text/csv" } })
        );
        assert_eq!(
            body["messages"][0]["content"][2],
            json!({ "type": "image", "source": { "type": "base64", "media_type": "image/png" } })
        );
    }

    #[tokio::test]
    async fn stream_simple_thinking_and_threads_match_upstream() {
        let reply = json!({ "role": "assistant", "content": [{ "type": "text", "text": "Hello" }],
            "api": "anthropic-messages", "provider": "anthropic", "model": "claude-x",
            "usage": { "input": 10, "output": 5, "cacheRead": 2, "cacheWrite": 3, "totalTokens": 20,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 } },
            "stopReason": "stop", "timestamp": 2, "responseId": "msg_thread_1" });
        let options = json!({ "apiKey": "sk-ant-api", "sessionId": "anthropic-test-thread", "reasoning": "medium" });
        let results = assert_matches_upstream(&[
            Scenario {
                simple: true,
                ..scenario(options.clone(), ok(&text_events("msg_thread_1")))
            },
            Scenario {
                simple: true,
                context: json!({ "systemPrompt": "sys", "messages": [
                    { "role": "user", "content": "hi", "timestamp": 1 }, reply,
                    { "role": "user", "content": "again", "timestamp": 3 }] }),
                ..scenario(options.clone(), ok(&text_events("msg_thread_2")))
            },
            Scenario {
                simple: true,
                model: model(json!({ "compat": { "forceAdaptiveThinking": true } })),
                ..scenario(
                    json!({ "apiKey": "sk-ant-api", "reasoning": "low", "toolChoice": "none" }),
                    ok(&text_events("msg_adaptive")),
                )
            },
        ])
        .await;
        let second: Value =
            serde_json::from_str(results[1]["requests"][0]["body"].as_str().unwrap()).unwrap();
        assert_eq!(
            second["thread"],
            json!({ "type": "continue", "previous_message_id": "msg_thread_1" })
        );
    }

    #[tokio::test]
    async fn rejected_thread_is_resent_as_a_new_thread_as_upstream_does() {
        let reply = json!({ "role": "assistant", "content": [{ "type": "text", "text": "Hello" }],
            "api": "anthropic-messages", "provider": "anthropic", "model": "claude-x",
            "usage": { "input": 10, "output": 5, "cacheRead": 2, "cacheWrite": 3, "totalTokens": 20,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 } },
            "stopReason": "stop", "timestamp": 2, "responseId": "msg_reject_1" });
        let options = json!({ "apiKey": "sk-ant-api", "sessionId": "anthropic-test-reject", "maxRetries": 0 });
        let mut responses = vec![CannedResponse {
            status: 400,
            chunks: vec![r#"{"type":"error","error":{"type":"invalid_request_error","message":"expired","details":{"error_code":"thread_not_found"}}}"#.to_owned()],
        }];
        responses.extend(ok(&text_events("msg_reject_2")));
        let results = assert_matches_upstream(&[
            scenario(options.clone(), ok(&text_events("msg_reject_1"))),
            Scenario {
                context: json!({ "systemPrompt": "sys", "messages": [
                    { "role": "user", "content": "hi", "timestamp": 1 }, reply,
                    { "role": "user", "content": "again", "timestamp": 3 }] }),
                ..scenario(options.clone(), responses)
            },
        ])
        .await;
        assert_eq!(results[1]["requests"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn invalid_base_url_fails_with_the_url_constructor_message() {
        let model: Model = pi_js::from_value(model(json!({ "baseUrl": "not a url" }))).unwrap();
        let context = normalize_context(&pi_js::from_value(hi()).unwrap());
        let mut base = StreamOptions::default();
        base.base.api_key = Some("sk-ant-api".to_owned());
        base.base.max_retries = Some(0.0);
        let message = stream_anthropic(
            &model,
            &context,
            Some(AnthropicOptions {
                base,
                ..AnthropicOptions::default()
            }),
        )
        .result()
        .await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(message.error_message.as_deref(), Some("Invalid URL"));
    }

    /// A response body that breaks off mid-stream fails with undici's `TypeError: terminated`, whose cause is the
    /// socket error.
    #[tokio::test]
    async fn body_that_breaks_off_is_terminated() {
        let base_url = crate::utils::error_body::raw_http_server(concat!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 1000\r\n\r\n",
            "event: ping\ndata: {\"type\":\"ping\"}\n\n",
        ));
        let model: Model = pi_js::from_value(model(json!({ "baseUrl": base_url }))).unwrap();
        let context = normalize_context(&pi_js::from_value(hi()).unwrap());
        let mut base = StreamOptions::default();
        base.base.api_key = Some("sk-ant-api".to_owned());
        base.base.max_retries = Some(0.0);
        let message = stream_anthropic(
            &model,
            &context,
            Some(AnthropicOptions {
                base,
                ..AnthropicOptions::default()
            }),
        )
        .result()
        .await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some("terminated: other side closed (UND_ERR_SOCKET)")
        );
    }

    #[tokio::test]
    async fn connection_failure_names_the_address() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let model: Model = pi_js::from_value(model(
            json!({ "baseUrl": format!("http://127.0.0.1:{port}") }),
        ))
        .unwrap();
        let context = normalize_context(&pi_js::from_value(hi()).unwrap());
        let mut base = StreamOptions::default();
        base.base.api_key = Some("sk-ant-api".to_owned());
        base.base.max_retries = Some(0.0);
        let message = stream_anthropic(
            &model,
            &context,
            Some(AnthropicOptions {
                base,
                ..AnthropicOptions::default()
            }),
        )
        .result()
        .await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some(format!("Connection error.: connect ECONNREFUSED 127.0.0.1:{port}").as_str())
        );
    }

    #[tokio::test]
    async fn partials_share_the_text_and_tool_input_they_stream() {
        let mut events = vec![
            message_start("msg_share"),
            json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
        ];
        events.extend((0..100).map(|index| {
            json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": format!("t{index} ") } })
        }));
        events.push(json!({ "type": "content_block_stop", "index": 0 }));
        events.push(json!({ "type": "content_block_start", "index": 1,
            "content_block": { "type": "tool_use", "id": "toolu_1", "name": "write", "input": {} } }));
        events.push(json!({ "type": "content_block_delta", "index": 1,
            "delta": { "type": "input_json_delta", "partial_json": "{\"content\":\"" } }));
        events.extend((0..100).map(|index| {
            json!({ "type": "content_block_delta", "index": 1,
                "delta": { "type": "input_json_delta", "partial_json": format!("a{index} ") } })
        }));
        events.push(json!({ "type": "content_block_stop", "index": 1 }));
        events.push(message_delta("tool_use"));
        events.push(json!({ "type": "message_stop" }));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut base = StreamOptions::default();
        base.base.api_key = Some("sk-ant-api".to_owned());
        base.base.fetch = Some(fake_fetch(ok(&events), requests));
        let model: Model = pi_js::from_value(model(json!({}))).unwrap();
        let context = normalize_context(&pi_js::from_value(hi()).unwrap());
        let result = stream_anthropic(
            &model,
            &context,
            Some(AnthropicOptions {
                base,
                ..AnthropicOptions::default()
            }),
        );

        // The address of the text each partial shows, per streamed string.
        let mut texts = Vec::new();
        let mut contents = Vec::new();
        let mut iter = result.iter();
        while let Some(event) = iter.next().await {
            match event {
                AssistantMessageEvent::TextDelta { partial, .. } => {
                    let AssistantContent::Text(block) = &partial.content[0] else {
                        panic!("a text block");
                    };
                    texts.push((block.text.as_ptr(), block.text.len()));
                }
                AssistantMessageEvent::ToolcallDelta { partial, .. } => {
                    let AssistantContent::ToolCall(block) = &partial.content[1] else {
                        panic!("a tool call block");
                    };
                    let Some(text) = block
                        .arguments
                        .get("content")
                        .and_then(SharedJson::as_string)
                    else {
                        continue;
                    };
                    let shown = text.shared_text();
                    contents.push((shown.as_ptr(), shown.len()));
                }
                _ => {}
            }
        }
        assert_eq!(result.result().await.stop_reason, StopReason::ToolUse);
        for streamed in [&texts, &contents] {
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

    #[test]
    fn normalizes_tool_call_ids_as_upstream() {
        assert_eq!(normalize_tool_call_id("call|1.x"), "call_1_x");
        assert_eq!(normalize_tool_call_id("a😀b"), "a__b");
        assert_eq!(normalize_tool_call_id(&"x".repeat(70)).len(), 64);
    }

    #[test]
    fn make_message_follows_the_sdk() {
        assert_eq!(
            make_message(Some(400.0), Some(&json!({ "message": "bad" })), None),
            "400 bad"
        );
        assert_eq!(
            make_message(Some(500.0), None, None),
            "500 status code (no body)"
        );
        assert_eq!(make_message(None, None, None), "(no status code or body)");
        assert_eq!(
            make_message(Some(429.0), None, Some("slow down")),
            "429 slow down"
        );
    }
}
