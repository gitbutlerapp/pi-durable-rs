//! Port of packages/ai/src/providers/faux.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The objects `createFauxCore` and `fauxProvider` return are the structs [`FauxCore`] and [`FauxProviderHandle`];
//!   their function members are methods. `getModel()` and `getModel(modelId)` are [`FauxCore::get_model`] and
//!   [`FauxCore::get_model_by_id`].
//! - `state` is shared as `Arc<Mutex<FauxProviderState>>`. A response factory gets a snapshot of it taken when the
//!   response resolves, so it never holds the lock across its own awaits.
//! - A response factory returns a boxed future of `Result<AssistantMessage, ProviderError>`: a factory that throws and
//!   one whose promise rejects are both `Err`. [`FauxResponseStep::factory`] and [`FauxResponseStep::async_factory`]
//!   wrap plain closures.
//! - `queueMicrotask` is `tokio::spawn`, so `stream`, `fetchDeferred` and `cancelDeferred` run inside a tokio runtime.
//!   An unpaced chunk waits with `tokio::task::yield_now`.
//! - Upstream passes one options object to both `stream` and `streamSimple`. Here `stream` takes
//!   `ProviderStreamOptions` and reads the simple options (`deferred`, `reasoning`, `toolChoice`, `thinkingBudgets`)
//!   from its `extra` members.
//! - A chunk boundary that would split a surrogate pair moves past the pair's second half: a Rust string can't hold a
//!   lone surrogate, and JavaScript rejoins the halves when it appends the next chunk.
//! - `FauxProviderState` counts are `usize`.
//! - A content block of a type pi-ai does not model (`TextOrImageContent::Unknown`, `AssistantContent::Unknown`) goes
//!   down the branch upstream's `if`s give it: a user or tool result block renders as an image,
//!   `[image:${block.mimeType}:${block.data.length}]`, and fails the response with JavaScript's TypeError message
//!   when it has no `data` (such as the agent app's `file` blocks); an assistant block renders as a tool call. When
//!   `streamWithDeltas` streams a response, such an assistant block goes into the partial as it is without events,
//!   because the tool call events carry a `ToolCall`.
//!
//! Not ported:
//! - `FauxProviderRegistration`: the return type of compat.ts `registerFauxProvider`, which sync/paths.toml leaves out
//!   with compat.ts (the legacy global API). Tests that need it build it on [`FauxCore`].

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_js::abort::AbortSignal;
use pi_js::{number_to_radix_string, number_to_string, utf16_len};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::auth::types::{ApiKeyAuth, AuthResult, ProviderAuth};
use crate::models::{CreateProviderOptions, Provider, ProviderApi, create_provider};
use crate::types::{
    AnyModel, AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantRole,
    CacheRetention, CancelDeferredFunction, DeferredCancelOptions, DeferredFetchOptions,
    DeferredHandle, DeferredOption, FetchDeferredFunction, JsonObject, Message, Model, ModelCost,
    ModelInputLimits, ModelInputModality, ProviderError, ProviderResponse, ProviderStreamOptions,
    ProviderStreams, SharedText, SimpleStreamOptions, StopReason, StreamFunction, StreamOptions,
    TextContent, TextOrImageContent, ThinkingContent, ToolCall, ToolCallArguments,
    ToolResultMessage, TranscriptContext, Usage, UsageCost, UserMessageContent,
};
use crate::utils::event_stream::{
    AssistantMessageEventStream, create_assistant_message_event_stream,
};
use crate::utils::streaming_json::ToolCallArgumentsStream;
use crate::utils::text::get_system_message_text;

const DEFAULT_API: &str = "faux";
const DEFAULT_PROVIDER: &str = "faux";
const DEFAULT_MODEL_ID: &str = "faux-1";
const DEFAULT_MODEL_NAME: &str = "Faux Model";
const DEFAULT_BASE_URL: &str = "http://localhost:0";
const DEFAULT_MIN_TOKEN_SIZE: f64 = 3.0;
const DEFAULT_MAX_TOKEN_SIZE: f64 = 5.0;

/// `DEFAULT_USAGE`.
fn default_usage() -> Usage {
    Usage {
        input: 0.0,
        output: 0.0,
        cache_read: 0.0,
        cache_write: 0.0,
        total_tokens: 0.0,
        cost: UsageCost {
            input: 0.0,
            output: 0.0,
            cache_read: 0.0,
            cache_write: 0.0,
            total: 0.0,
            ..UsageCost::default()
        },
        ..Usage::default()
    }
}

/// Errors the faux provider reports in its streams.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FauxError {
    #[error("No more faux responses queued")]
    NoMoreResponses,
    #[error("Faux response ended without a stop reason")]
    MissingStopReason,
    #[error("Unknown faux deferred response: {0}")]
    UnknownDeferred(String),
    #[error("Faux deferred response was cancelled: {0}")]
    CancelledDeferred(String),
    /// The TypeError JavaScript throws when the usage estimate reads a property of `undefined` or `null`, such as
    /// `block.data.length` of a content block without `data`.
    #[error("{0}")]
    TypeError(String),
    /// The RangeError `JSON.stringify` throws for tool call arguments nested deeper than V8's stack holds.
    #[error(transparent)]
    StackOverflow(#[from] pi_js::StackOverflow),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FauxModelDefinition {
    pub id: String,
    pub name: Option<String>,
    pub reasoning: Option<bool>,
    pub input: Option<Vec<ModelInputModality>>,
    pub input_limits: Option<ModelInputLimits>,
    pub cost: Option<ModelCost>,
    pub context_window: Option<f64>,
    pub max_tokens: Option<f64>,
}

impl FauxModelDefinition {
    /// A definition with only its `id`.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            ..Self::default()
        }
    }
}

pub type FauxContentBlock = AssistantContent;

impl From<TextContent> for FauxContentBlock {
    fn from(block: TextContent) -> Self {
        AssistantContent::Text(block)
    }
}

impl From<ThinkingContent> for FauxContentBlock {
    fn from(block: ThinkingContent) -> Self {
        AssistantContent::Thinking(block)
    }
}

impl From<ToolCall> for FauxContentBlock {
    fn from(block: ToolCall) -> Self {
        AssistantContent::ToolCall(block)
    }
}

pub fn faux_text(text: impl Into<SharedText>) -> TextContent {
    TextContent::new(text)
}

pub fn faux_thinking(thinking: impl Into<SharedText>) -> ThinkingContent {
    ThinkingContent::new(thinking)
}

/// The options of `fauxToolCall`.
#[derive(Clone, Debug, Default)]
pub struct FauxToolCallOptions {
    pub id: Option<String>,
}

pub fn faux_tool_call(
    name: impl Into<String>,
    arguments: JsonObject,
    options: FauxToolCallOptions,
) -> ToolCall {
    ToolCall::new(
        options.id.unwrap_or_else(|| random_id("tool")),
        name,
        arguments,
    )
}

/// `string | FauxContentBlock | FauxContentBlock[]`.
pub enum FauxAssistantContent {
    Text(String),
    Block(FauxContentBlock),
    Blocks(Vec<FauxContentBlock>),
}

impl From<&str> for FauxAssistantContent {
    fn from(text: &str) -> Self {
        FauxAssistantContent::Text(text.to_owned())
    }
}

impl From<String> for FauxAssistantContent {
    fn from(text: String) -> Self {
        FauxAssistantContent::Text(text)
    }
}

impl From<FauxContentBlock> for FauxAssistantContent {
    fn from(block: FauxContentBlock) -> Self {
        FauxAssistantContent::Block(block)
    }
}

impl From<TextContent> for FauxAssistantContent {
    fn from(block: TextContent) -> Self {
        FauxAssistantContent::Block(block.into())
    }
}

impl From<ThinkingContent> for FauxAssistantContent {
    fn from(block: ThinkingContent) -> Self {
        FauxAssistantContent::Block(block.into())
    }
}

impl From<ToolCall> for FauxAssistantContent {
    fn from(block: ToolCall) -> Self {
        FauxAssistantContent::Block(block.into())
    }
}

impl From<Vec<FauxContentBlock>> for FauxAssistantContent {
    fn from(blocks: Vec<FauxContentBlock>) -> Self {
        FauxAssistantContent::Blocks(blocks)
    }
}

fn normalize_faux_assistant_content(content: FauxAssistantContent) -> Vec<FauxContentBlock> {
    match content {
        FauxAssistantContent::Text(text) => vec![AssistantContent::Text(faux_text(text))],
        FauxAssistantContent::Block(block) => vec![block],
        FauxAssistantContent::Blocks(blocks) => blocks,
    }
}

/// The options of `fauxAssistantMessage`.
#[derive(Clone, Debug, Default)]
pub struct FauxAssistantMessageOptions {
    pub stop_reason: Option<StopReason>,
    pub deferred: Option<DeferredHandle>,
    pub error_message: Option<String>,
    pub response_id: Option<String>,
    pub timestamp: Option<f64>,
}

pub fn faux_assistant_message(
    content: impl Into<FauxAssistantContent>,
    options: FauxAssistantMessageOptions,
) -> AssistantMessage {
    AssistantMessage {
        role: AssistantRole::default(),
        content: normalize_faux_assistant_content(content.into()),
        api: DEFAULT_API.to_owned(),
        provider: DEFAULT_PROVIDER.to_owned(),
        model: DEFAULT_MODEL_ID.to_owned(),
        usage: default_usage(),
        stop_reason: options.stop_reason.unwrap_or(StopReason::Stop),
        deferred: options.deferred,
        error_message: options.error_message,
        response_id: options.response_id,
        timestamp: options.timestamp.unwrap_or_else(date_now),
        ..AssistantMessage::default()
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FauxProviderState {
    pub call_count: usize,
    pub deferred_fetch_count: usize,
    pub cancelled_deferred: Vec<DeferredHandle>,
}

pub type FauxResponseFactory = Arc<
    dyn Fn(
            &TranscriptContext,
            Option<&SimpleStreamOptions>,
            &FauxProviderState,
            &Model,
        ) -> BoxFuture<'static, Result<AssistantMessage, ProviderError>>
        + Send
        + Sync,
>;

#[derive(Clone)]
#[allow(
    clippy::large_enum_variant,
    reason = "messages are passed by value as upstream passes objects"
)]
pub enum FauxResponseStep {
    Message(AssistantMessage),
    Factory(FauxResponseFactory),
}

impl From<AssistantMessage> for FauxResponseStep {
    fn from(message: AssistantMessage) -> Self {
        FauxResponseStep::Message(message)
    }
}

impl FauxResponseStep {
    /// A factory that returns its message, or throws with `Err`, without awaiting.
    pub fn factory<F>(factory: F) -> Self
    where
        F: Fn(
                &TranscriptContext,
                Option<&SimpleStreamOptions>,
                &FauxProviderState,
                &Model,
            ) -> Result<AssistantMessage, ProviderError>
            + Send
            + Sync
            + 'static,
    {
        FauxResponseStep::Factory(Arc::new(move |context, options, state, model| {
            let result = factory(context, options, state, model);
            async move { result }.boxed()
        }))
    }

    /// An async factory. The future it returns owns what it needs from the arguments.
    pub fn async_factory<F, Fut>(factory: F) -> Self
    where
        F: Fn(&TranscriptContext, Option<&SimpleStreamOptions>, &FauxProviderState, &Model) -> Fut
            + Send
            + Sync
            + 'static,
        Fut: Future<Output = Result<AssistantMessage, ProviderError>> + Send + 'static,
    {
        FauxResponseStep::Factory(Arc::new(move |context, options, state, model| {
            factory(context, options, state, model).boxed()
        }))
    }
}

/// The `deferred` option of `RegisterFauxProviderOptions`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FauxDeferredOptions {
    /// Number of fetches that return the original handle before the scripted response becomes ready.
    pub pending_fetches: Option<f64>,
    pub poll_after_ms: Option<f64>,
}

/// The `tokenSize` option of `RegisterFauxProviderOptions`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FauxTokenSize {
    pub min: Option<f64>,
    pub max: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RegisterFauxProviderOptions {
    pub api: Option<String>,
    pub provider: Option<String>,
    pub models: Option<Vec<FauxModelDefinition>>,
    pub deferred: Option<FauxDeferredOptions>,
    pub tokens_per_second: Option<f64>,
    pub token_size: Option<FauxTokenSize>,
}

#[derive(Clone)]
pub struct FauxProviderHandle {
    pub provider: Provider,
    pub api: String,
    pub models: Vec<Model>,
    pub state: Arc<Mutex<FauxProviderState>>,
    core: FauxCore,
}

impl FauxProviderHandle {
    pub fn get_model(&self) -> &Model {
        &self.models[0]
    }

    pub fn get_model_by_id(&self, model_id: &str) -> Option<&Model> {
        self.models
            .iter()
            .find(|candidate| candidate.id == model_id)
    }

    pub fn set_responses(&self, responses: Vec<FauxResponseStep>) {
        self.core.set_responses(responses);
    }

    pub fn append_responses(&self, responses: Vec<FauxResponseStep>) {
        self.core.append_responses(responses);
    }

    pub fn get_pending_response_count(&self) -> usize {
        self.core.get_pending_response_count()
    }
}

fn estimate_tokens(text: &str) -> f64 {
    (utf16_len(text) as f64 / 4.0).ceil()
}

/// `Date.now()`.
fn date_now() -> f64 {
    pi_js::globals::date_now()
}

/// `Math.random().toString(36).slice(2)`: the base 36 digits of a random fraction, as many as V8 writes.
fn random_base36() -> String {
    let text = number_to_radix_string(pi_js::globals::math_random(), 36);
    text.get(2..).unwrap_or_default().to_owned()
}

fn random_id(prefix: &str) -> String {
    format!(
        "{prefix}:{}:{}",
        number_to_string(date_now()),
        random_base36()
    )
}

fn content_to_text(content: &[TextOrImageContent]) -> Result<String, FauxError> {
    Ok(content
        .iter()
        .map(|block| match block {
            TextOrImageContent::Text(block) => Ok(block.text.to_string()),
            // `block.data.length` throws on an image read without `data`.
            TextOrImageContent::Image(block) => Ok(format!(
                "[image:{}:{}]",
                block.mime_type,
                utf16_len(block.data.as_deref().ok_or_else(|| {
                    FauxError::TypeError(
                        "Cannot read properties of undefined (reading 'length')".to_owned(),
                    )
                })?)
            )),
            TextOrImageContent::Unknown(block) => Ok(format!(
                "[image:{}:{}]",
                pi_js::abort::property_string(block.get("mimeType")),
                pi_js::abort::property_string(property_length(block.get("data"))?.as_ref())
            )),
        })
        .collect::<Result<Vec<_>, FauxError>>()?
        .join("\n"))
}

/// `value.length` of a property of a block read from JSON: a string's UTF-16 length, an array's length, an object's
/// `length` property, and `undefined` (`None`) for numbers and booleans. A missing or null value throws JavaScript's
/// TypeError.
fn property_length(value: Option<&Value>) -> Result<Option<Value>, FauxError> {
    match value {
        None => Err(FauxError::TypeError(
            "Cannot read properties of undefined (reading 'length')".to_owned(),
        )),
        Some(Value::Null) => Err(FauxError::TypeError(
            "Cannot read properties of null (reading 'length')".to_owned(),
        )),
        Some(Value::String(text)) => Ok(Some(Value::from(utf16_len(text)))),
        Some(Value::Array(items)) => Ok(Some(Value::from(items.len()))),
        Some(Value::Object(object)) => Ok(object.get("length").cloned()),
        Some(Value::Bool(_) | Value::Number(_)) => Ok(None),
    }
}

fn assistant_content_to_text(content: &[AssistantContent]) -> Result<String, FauxError> {
    Ok(content
        .iter()
        .map(|block| {
            Ok(match block {
                AssistantContent::Text(block) => block.text.to_string(),
                AssistantContent::Thinking(block) => block.thinking.to_string(),
                AssistantContent::ToolCall(block) => {
                    format!("{}:{}", block.name, arguments_text(&block.arguments)?)
                }
                // `${block.name}:${JSON.stringify(block.arguments)}`: `JSON.stringify(undefined)` is `undefined`.
                AssistantContent::Unknown(block) => format!(
                    "{}:{}",
                    pi_js::abort::property_string(block.get("name")),
                    match block.get("arguments") {
                        None => "undefined".to_owned(),
                        Some(arguments) => pi_js::try_stringify(arguments)?,
                    }
                ),
            })
        })
        .collect::<Result<Vec<_>, FauxError>>()?
        .join("\n"))
}

/// `JSON.stringify(arguments)`, which throws a RangeError for arguments nested deeper than V8's stack holds. The copy
/// is dropped without recursion, since such arguments may nest 100,000 levels deep.
fn arguments_text(arguments: &ToolCallArguments) -> Result<String, pi_js::StackOverflow> {
    let value = arguments.to_value();
    let text = pi_js::try_stringify(&value);
    pi_js::drop_deep(value);
    text
}

fn tool_result_to_text(message: &ToolResultMessage) -> Result<String, FauxError> {
    Ok(std::iter::once(Ok(message.tool_name.clone()))
        .chain(
            message
                .content
                .iter()
                .map(|block| content_to_text(std::slice::from_ref(block))),
        )
        .collect::<Result<Vec<_>, FauxError>>()?
        .join("\n"))
}

fn message_to_text(message: &Message) -> Result<String, FauxError> {
    Ok(match message {
        Message::System(message) => {
            let mut parts = vec![get_system_message_text(message)];
            for tool in message.tools_removed.iter().flatten() {
                parts.push(format!("tool-:{}", json_text(tool)));
            }
            for tool in message.tools_added.iter().flatten() {
                parts.push(format!("tool+:{}", json_text(tool)));
            }
            parts
                .into_iter()
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>()
                .join("\n")
        }
        Message::User(message) => match &message.content {
            UserMessageContent::Text(text) => text.clone(),
            UserMessageContent::Blocks(blocks) => content_to_text(blocks)?,
        },
        Message::Assistant(message) => assistant_content_to_text(&message.content)?,
        Message::ToolResult(message) => tool_result_to_text(message)?,
    })
}

/// `JSON.stringify(value)` of a value that always serializes.
fn json_text<T: serde::Serialize>(value: &T) -> String {
    pi_js::to_string(value).unwrap_or_default()
}

fn role_of(message: &Message) -> &'static str {
    match message {
        Message::System(_) => "system",
        Message::User(_) => "user",
        Message::Assistant(_) => "assistant",
        Message::ToolResult(_) => "toolResult",
    }
}

/// Length of the prompt text that joins `messages` with blank lines.
fn joined_length(messages: &[String], count: usize) -> usize {
    let mut length = if count > 0 { (count - 1) * 2 } else { 0 };
    for message in &messages[..count] {
        length += utf16_len(message);
    }
    length
}

/// Length of the common prefix of the two joined prompts. Equal messages are compared whole; characters are compared
/// only from the first message that differs.
fn common_prompt_prefix_length(previous: &[String], current: &[String]) -> usize {
    let mut index = 0;
    while index < previous.len() && index < current.len() && previous[index] == current[index] {
        index += 1;
    }
    let rest = |messages: &[String]| {
        if index == messages.len() {
            String::new()
        } else {
            let separator = if index > 0 { "\n\n" } else { "" };
            format!("{separator}{}", messages[index..].join("\n\n"))
        }
    };
    joined_length(previous, index) + common_prefix_length(&rest(previous), &rest(current))
}

fn common_prefix_length(a: &str, b: &str) -> usize {
    a.encode_utf16()
        .zip(b.encode_utf16())
        .take_while(|(a, b)| a == b)
        .count()
}

fn with_usage_estimate(
    message: AssistantMessage,
    context: &TranscriptContext,
    options: Option<&StreamOptions>,
    prompt_cache: &Mutex<HashMap<String, Vec<String>>>,
) -> Result<AssistantMessage, FauxError> {
    // One text per message; the whole prompt joins them with blank lines.
    let prompt: Vec<String> = context
        .messages
        .iter()
        .map(|message| {
            Ok(format!(
                "{}:{}",
                role_of(message),
                message_to_text(message)?
            ))
        })
        .collect::<Result<_, FauxError>>()?;
    let prompt_length = joined_length(&prompt, prompt.len());
    let prompt_tokens = (prompt_length as f64 / 4.0).ceil();
    let output_tokens = estimate_tokens(&assistant_content_to_text(&message.content)?);
    let mut input = prompt_tokens;
    let mut cache_read = 0.0;
    let mut cache_write = 0.0;
    let session_id = options.and_then(|options| options.session_id.as_deref());

    if let Some(session_id) = session_id.filter(|session_id| !session_id.is_empty())
        && options.and_then(|options| options.cache_retention) != Some(CacheRetention::None)
    {
        let mut prompt_cache = prompt_cache.lock();
        if let Some(previous_prompt) = prompt_cache.get(session_id) {
            let cached_chars = common_prompt_prefix_length(previous_prompt, &prompt);
            cache_read = (cached_chars as f64 / 4.0).ceil();
            cache_write = (prompt_tokens - cache_read).max(0.0);
        } else {
            cache_write = prompt_tokens;
        }
        // Every prompt token is either read from or written to the simulated cache.
        input = 0.0;
        prompt_cache.insert(session_id.to_owned(), prompt);
    }

    Ok(AssistantMessage {
        usage: Usage {
            input,
            output: output_tokens,
            cache_read,
            cache_write,
            total_tokens: input + output_tokens + cache_read + cache_write,
            cost: UsageCost {
                input: 0.0,
                output: 0.0,
                cache_read: 0.0,
                cache_write: 0.0,
                total: 0.0,
                ..UsageCost::default()
            },
            ..Usage::default()
        },
        ..message
    })
}

fn is_high_surrogate(unit: u16) -> bool {
    (0xd800..0xdc00).contains(&unit)
}

fn split_string_by_token_size(text: &str, min_token_size: f64, max_token_size: f64) -> Vec<String> {
    let units: Vec<u16> = text.encode_utf16().collect();
    let length = units.len() as f64;
    let mut chunks = Vec::new();
    let mut index = 0.0;
    // Where the previous chunk ended, past a surrogate pair it would have split.
    let mut start = 0;
    while index < length {
        let token_size = min_token_size
            + (pi_js::globals::math_random() * (max_token_size - min_token_size + 1.0)).floor();
        let char_size = (token_size * 4.0).max(1.0);
        let mut end = ((index + char_size).trunc() as usize).min(units.len());
        if end > 0 && end < units.len() && is_high_surrogate(units[end - 1]) {
            end += 1;
        }
        let end = end.max(start);
        chunks.push(String::from_utf16_lossy(&units[start..end]));
        start = end;
        index += char_size;
    }
    if chunks.is_empty() {
        vec![String::new()]
    } else {
        chunks
    }
}

fn clone_message(
    message: AssistantMessage,
    api: &str,
    provider: &str,
    model_id: &str,
) -> AssistantMessage {
    AssistantMessage {
        api: api.to_owned(),
        provider: provider.to_owned(),
        model: model_id.to_owned(),
        ..message
    }
}

fn create_deferred_message(model: &Model, handle: DeferredHandle) -> AssistantMessage {
    AssistantMessage {
        role: AssistantRole::default(),
        content: Vec::new(),
        api: model.api.clone(),
        provider: model.provider.clone(),
        model: model.id.clone(),
        usage: default_usage(),
        stop_reason: StopReason::Deferred,
        deferred: Some(handle),
        timestamp: date_now(),
        ..AssistantMessage::default()
    }
}

fn create_error_message(
    error: &(dyn std::error::Error + Send + Sync),
    api: &str,
    provider: &str,
    model_id: &str,
) -> AssistantMessage {
    AssistantMessage {
        role: AssistantRole::default(),
        content: Vec::new(),
        api: api.to_owned(),
        provider: provider.to_owned(),
        model: model_id.to_owned(),
        usage: default_usage(),
        stop_reason: StopReason::Error,
        error_message: Some(error.to_string()),
        timestamp: date_now(),
        ..AssistantMessage::default()
    }
}

fn create_aborted_message(partial: &AssistantMessage) -> AssistantMessage {
    AssistantMessage {
        stop_reason: StopReason::Aborted,
        error_message: Some("Request was aborted".to_owned()),
        timestamp: date_now(),
        ..partial.clone()
    }
}

async fn schedule_chunk(chunk: &str, tokens_per_second: Option<f64>) {
    match tokens_per_second {
        Some(tokens_per_second) if tokens_per_second > 0.0 => {
            let delay_ms = estimate_tokens(chunk) / tokens_per_second * 1000.0;
            tokio::time::sleep(Duration::from_secs_f64(delay_ms / 1000.0)).await;
        }
        _ => tokio::task::yield_now().await,
    }
}

/// Ends `stream` with the aborted form of `partial`.
fn push_aborted(stream: &AssistantMessageEventStream, partial: &AssistantMessage) {
    let aborted = create_aborted_message(partial);
    stream.push(AssistantMessageEvent::Error {
        reason: StopReason::Aborted,
        error: aborted.clone(),
    });
    stream.end(Some(aborted));
}

async fn stream_with_deltas(
    stream: &AssistantMessageEventStream,
    message: &AssistantMessage,
    min_token_size: f64,
    max_token_size: f64,
    tokens_per_second: Option<f64>,
    signal: Option<&AbortSignal>,
) -> Result<(), FauxError> {
    let aborted = || signal.is_some_and(AbortSignal::aborted);
    let mut partial = AssistantMessage {
        content: Vec::new(),
        stop_reason: StopReason::Pending,
        ..message.clone()
    };
    if aborted() {
        push_aborted(stream, &partial);
        return Ok(());
    }

    stream.push(AssistantMessageEvent::Start {
        partial: partial.clone(),
    });

    for (index, block) in message.content.iter().enumerate() {
        if aborted() {
            push_aborted(stream, &partial);
            return Ok(());
        }

        match block {
            AssistantContent::Thinking(block) => {
                partial
                    .content
                    .push(AssistantContent::Thinking(ThinkingContent::new("")));
                stream.push(AssistantMessageEvent::ThinkingStart {
                    content_index: index,
                    partial: partial.clone(),
                });
                for chunk in
                    split_string_by_token_size(&block.thinking, min_token_size, max_token_size)
                {
                    schedule_chunk(&chunk, tokens_per_second).await;
                    if aborted() {
                        push_aborted(stream, &partial);
                        return Ok(());
                    }
                    if let AssistantContent::Thinking(content) = &mut partial.content[index] {
                        content.thinking.push_str(&chunk);
                    }
                    stream.push(AssistantMessageEvent::ThinkingDelta {
                        content_index: index,
                        delta: chunk,
                        partial: partial.clone(),
                    });
                }
                stream.push(AssistantMessageEvent::ThinkingEnd {
                    content_index: index,
                    content: block.thinking.to_string(),
                    partial: partial.clone(),
                });
            }
            AssistantContent::Text(block) => {
                partial
                    .content
                    .push(AssistantContent::Text(TextContent::new("")));
                stream.push(AssistantMessageEvent::TextStart {
                    content_index: index,
                    partial: partial.clone(),
                });
                for chunk in split_string_by_token_size(&block.text, min_token_size, max_token_size)
                {
                    schedule_chunk(&chunk, tokens_per_second).await;
                    if aborted() {
                        push_aborted(stream, &partial);
                        return Ok(());
                    }
                    if let AssistantContent::Text(content) = &mut partial.content[index] {
                        content.text.push_str(&chunk);
                    }
                    stream.push(AssistantMessageEvent::TextDelta {
                        content_index: index,
                        delta: chunk,
                        partial: partial.clone(),
                    });
                }
                stream.push(AssistantMessageEvent::TextEnd {
                    content_index: index,
                    content: block.text.to_string(),
                    partial: partial.clone(),
                });
            }
            AssistantContent::ToolCall(block) => {
                partial
                    .content
                    .push(AssistantContent::ToolCall(ToolCall::new(
                        block.id.clone(),
                        block.name.clone(),
                        JsonObject::new(),
                    )));
                stream.push(AssistantMessageEvent::ToolcallStart {
                    content_index: index,
                    partial: partial.clone(),
                });
                // Partial arguments come from the same parser real providers use, so consumers see them grow.
                let mut tool_arguments = ToolCallArgumentsStream::new();
                let arguments_text = arguments_text(&block.arguments)?;
                for chunk in
                    split_string_by_token_size(&arguments_text, min_token_size, max_token_size)
                {
                    schedule_chunk(&chunk, tokens_per_second).await;
                    if aborted() {
                        push_aborted(stream, &partial);
                        return Ok(());
                    }
                    let arguments = ToolCallArguments::from(tool_arguments.append(&chunk));
                    if let AssistantContent::ToolCall(content) = &mut partial.content[index] {
                        content.arguments = arguments;
                    }
                    stream.push(AssistantMessageEvent::ToolcallDelta {
                        content_index: index,
                        delta: chunk,
                        partial: partial.clone(),
                    });
                }
                if let AssistantContent::ToolCall(content) = &mut partial.content[index] {
                    content.arguments = block.arguments.clone();
                }
                stream.push(AssistantMessageEvent::ToolcallEnd {
                    content_index: index,
                    tool_call: block.clone(),
                    partial: partial.clone(),
                });
            }
            // Upstream streams it as a tool call; the tool call events carry a `ToolCall` (crate docs).
            AssistantContent::Unknown(_) => partial.content.push(block.clone()),
        }
    }

    match message.stop_reason {
        StopReason::Pending => Err(FauxError::MissingStopReason),
        StopReason::Error | StopReason::Aborted => {
            stream.push(AssistantMessageEvent::Error {
                reason: message.stop_reason,
                error: message.clone(),
            });
            stream.end(Some(message.clone()));
            Ok(())
        }
        reason => {
            stream.push(AssistantMessageEvent::Done {
                reason,
                message: message.clone(),
            });
            stream.end(Some(message.clone()));
            Ok(())
        }
    }
}

/// An entry of `deferredResponses`.
struct DeferredResponse {
    handle: DeferredHandle,
    step: FauxResponseStep,
    context: TranscriptContext,
    options: Option<SimpleStreamOptions>,
    model: Model,
    pending_fetches: f64,
    cancelled: bool,
    final_: Option<AssistantMessage>,
}

/// What the closures of `createFauxCore` share.
struct FauxInner {
    api: String,
    provider: String,
    min_token_size: f64,
    max_token_size: f64,
    pending_responses: Mutex<VecDeque<FauxResponseStep>>,
    tokens_per_second: Option<f64>,
    deferred: Option<FauxDeferredOptions>,
    state: Arc<Mutex<FauxProviderState>>,
    prompt_cache: Mutex<HashMap<String, Vec<String>>>,
    deferred_responses: Mutex<HashMap<String, DeferredResponse>>,
}

/// What `createFauxCore` returns.
#[derive(Clone)]
pub struct FauxCore {
    pub api: String,
    pub provider: String,
    pub models: Vec<Model>,
    pub stream: StreamFunction<ProviderStreamOptions>,
    pub stream_simple: StreamFunction<SimpleStreamOptions>,
    pub fetch_deferred: FetchDeferredFunction,
    pub cancel_deferred: CancelDeferredFunction,
    pub state: Arc<Mutex<FauxProviderState>>,
    inner: Arc<FauxInner>,
}

impl FauxCore {
    pub fn get_model(&self) -> &Model {
        &self.models[0]
    }

    pub fn get_model_by_id(&self, requested_model_id: &str) -> Option<&Model> {
        if requested_model_id.is_empty() {
            return Some(self.get_model());
        }
        self.models
            .iter()
            .find(|candidate| candidate.id == requested_model_id)
    }

    pub fn set_responses(&self, responses: Vec<FauxResponseStep>) {
        *self.inner.pending_responses.lock() = responses.into();
    }

    pub fn append_responses(&self, responses: Vec<FauxResponseStep>) {
        self.inner.pending_responses.lock().extend(responses);
    }

    pub fn get_pending_response_count(&self) -> usize {
        self.inner.pending_responses.lock().len()
    }
}

/// Reads a simple stream option that `ProviderStreamOptions` carries by name.
fn extra_option<T: DeserializeOwned>(extra: &JsonObject, key: &str) -> Option<T> {
    extra
        .get(key)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

/// The `SimpleStreamOptions` view of the options `stream` receives.
fn simple_stream_options(options: ProviderStreamOptions) -> SimpleStreamOptions {
    SimpleStreamOptions {
        tool_choice: extra_option(&options.extra, "toolChoice"),
        reasoning: extra_option(&options.extra, "reasoning"),
        deferred: extra_option(&options.extra, "deferred"),
        thinking_budgets: extra_option(&options.extra, "thinkingBudgets"),
        base: options.base,
    }
}

/// `if (streamOptions?.deferred)`: `false` is the only falsy value the option takes.
fn is_deferred(options: Option<&SimpleStreamOptions>) -> bool {
    match options.and_then(|options| options.deferred) {
        None | Some(DeferredOption::Enabled(false)) => false,
        Some(DeferredOption::Enabled(true) | DeferredOption::Window { .. }) => true,
    }
}

impl FauxInner {
    async fn resolve_response(
        &self,
        step: &FauxResponseStep,
        context: &TranscriptContext,
        stream_options: Option<&SimpleStreamOptions>,
        request_model: &Model,
    ) -> Result<AssistantMessage, ProviderError> {
        let resolved = match step {
            FauxResponseStep::Message(message) => message.clone(),
            FauxResponseStep::Factory(factory) => {
                let state = self.state.lock().clone();
                factory(context, stream_options, &state, request_model).await?
            }
        };
        Ok(with_usage_estimate(
            clone_message(resolved, &self.api, &self.provider, &request_model.id),
            context,
            stream_options.map(|options| &options.base),
            &self.prompt_cache,
        )?)
    }

    fn stream(
        self: &Arc<Self>,
        request_model: &Model,
        context: &TranscriptContext,
        stream_options: Option<SimpleStreamOptions>,
    ) -> AssistantMessageEventStream {
        let outer = create_assistant_message_event_stream();
        let step = self.pending_responses.lock().pop_front();
        self.state.lock().call_count += 1;

        let inner = Arc::clone(self);
        let request_model = request_model.clone();
        let context = context.clone();
        let stream = outer.clone();
        tokio::spawn(async move {
            let result = inner
                .run_stream(&stream, step, &request_model, &context, stream_options)
                .await;
            if let Err(error) = result {
                let message =
                    create_error_message(&*error, &inner.api, &inner.provider, &request_model.id);
                stream.push(AssistantMessageEvent::Error {
                    reason: StopReason::Error,
                    error: message.clone(),
                });
                stream.end(Some(message));
            }
        });

        outer
    }

    /// The body of `stream`'s microtask, up to its `catch`.
    async fn run_stream(
        &self,
        outer: &AssistantMessageEventStream,
        step: Option<FauxResponseStep>,
        request_model: &Model,
        context: &TranscriptContext,
        stream_options: Option<SimpleStreamOptions>,
    ) -> Result<(), ProviderError> {
        if let Some(on_response) = stream_options
            .as_ref()
            .and_then(|options| options.on_response.clone())
        {
            on_response(
                ProviderResponse {
                    status: 200.0,
                    headers: Default::default(),
                },
                request_model,
            )
            .await?;
        }
        let Some(step) = step else {
            let mut message = create_error_message(
                &FauxError::NoMoreResponses,
                &self.api,
                &self.provider,
                &request_model.id,
            );
            message = with_usage_estimate(
                message,
                context,
                stream_options.as_ref().map(|options| &options.base),
                &self.prompt_cache,
            )?;
            outer.push(AssistantMessageEvent::Error {
                reason: StopReason::Error,
                error: message.clone(),
            });
            outer.end(Some(message));
            return Ok(());
        };

        if is_deferred(stream_options.as_ref()) {
            let handle = DeferredHandle {
                provider: request_model.provider.clone(),
                model_id: request_model.id.clone(),
                api: request_model.api.clone(),
                id: random_id("deferred"),
                poll_after_ms: self
                    .deferred
                    .as_ref()
                    .and_then(|deferred| deferred.poll_after_ms),
                ..DeferredHandle::default()
            };
            let pending_fetches = self
                .deferred
                .as_ref()
                .and_then(|deferred| deferred.pending_fetches)
                .unwrap_or(0.0)
                .floor()
                .max(0.0);
            let signal = stream_options
                .as_ref()
                .and_then(|options| options.signal.clone());
            self.deferred_responses.lock().insert(
                handle.id.clone(),
                DeferredResponse {
                    handle: handle.clone(),
                    step,
                    context: context.clone(),
                    options: stream_options,
                    model: request_model.clone(),
                    pending_fetches,
                    cancelled: false,
                    final_: None,
                },
            );
            stream_with_deltas(
                outer,
                &create_deferred_message(request_model, handle),
                self.min_token_size,
                self.max_token_size,
                self.tokens_per_second,
                signal.as_ref(),
            )
            .await?;
            return Ok(());
        }

        let message = self
            .resolve_response(&step, context, stream_options.as_ref(), request_model)
            .await?;
        stream_with_deltas(
            outer,
            &message,
            self.min_token_size,
            self.max_token_size,
            self.tokens_per_second,
            stream_options
                .as_ref()
                .and_then(|options| options.signal.as_ref()),
        )
        .await?;
        Ok(())
    }

    fn fetch_deferred(
        self: &Arc<Self>,
        request_model: &Model,
        handle: &DeferredHandle,
        fetch_options: Option<DeferredFetchOptions>,
    ) -> AssistantMessageEventStream {
        let outer = create_assistant_message_event_stream();
        self.state.lock().deferred_fetch_count += 1;

        let inner = Arc::clone(self);
        let request_model = request_model.clone();
        let handle = handle.clone();
        let stream = outer.clone();
        tokio::spawn(async move {
            let result = inner
                .run_fetch_deferred(&stream, &request_model, &handle, fetch_options)
                .await;
            if let Err(error) = result {
                let message =
                    create_error_message(&*error, &inner.api, &inner.provider, &request_model.id);
                stream.push(AssistantMessageEvent::Error {
                    reason: StopReason::Error,
                    error: message.clone(),
                });
                stream.end(Some(message));
            }
        });

        outer
    }

    /// The body of `fetchDeferred`'s microtask, up to its `catch`.
    async fn run_fetch_deferred(
        &self,
        outer: &AssistantMessageEventStream,
        request_model: &Model,
        handle: &DeferredHandle,
        fetch_options: Option<DeferredFetchOptions>,
    ) -> Result<(), ProviderError> {
        if let Some(on_response) = fetch_options
            .as_ref()
            .and_then(|options| options.on_response.clone())
        {
            on_response(
                ProviderResponse {
                    status: 200.0,
                    headers: Default::default(),
                },
                request_model,
            )
            .await?;
        }
        let signal = fetch_options
            .as_ref()
            .and_then(|options| options.signal.clone());

        // What the entry asks for, read under the lock: a pending handle, the final message, or its resolution.
        #[allow(
            clippy::large_enum_variant,
            reason = "one value per fetch, moved out at once"
        )]
        enum Next {
            Pending(DeferredHandle),
            Final(AssistantMessage),
            Resolve(
                FauxResponseStep,
                TranscriptContext,
                Option<SimpleStreamOptions>,
                Model,
            ),
        }
        let next = {
            let mut entries = self.deferred_responses.lock();
            let entry = entries.get_mut(&handle.id).filter(|entry| {
                entry.handle.provider == handle.provider
                    && entry.handle.model_id == handle.model_id
                    && entry.handle.api == handle.api
            });
            let Some(entry) = entry else {
                return Err(FauxError::UnknownDeferred(handle.id.clone()).into());
            };
            if entry.cancelled {
                return Err(FauxError::CancelledDeferred(handle.id.clone()).into());
            }
            if entry.pending_fetches > 0.0 {
                entry.pending_fetches -= 1.0;
                Next::Pending(entry.handle.clone())
            } else if let Some(final_) = &entry.final_ {
                Next::Final(final_.clone())
            } else {
                Next::Resolve(
                    entry.step.clone(),
                    entry.context.clone(),
                    entry.options.clone(),
                    entry.model.clone(),
                )
            }
        };

        let final_ = match next {
            Next::Pending(handle) => {
                stream_with_deltas(
                    outer,
                    &create_deferred_message(request_model, handle),
                    self.min_token_size,
                    self.max_token_size,
                    self.tokens_per_second,
                    signal.as_ref(),
                )
                .await?;
                return Ok(());
            }
            Next::Final(final_) => final_,
            Next::Resolve(step, context, options, model) => {
                let mut submission_options = options.unwrap_or_default();
                submission_options.deferred = None;
                submission_options.signal = None;
                submission_options.on_response = None;
                let final_ = match self
                    .resolve_response(&step, &context, Some(&submission_options), &model)
                    .await
                {
                    Ok(message) => message,
                    Err(error) => {
                        create_error_message(&*error, &self.api, &self.provider, &model.id)
                    }
                };
                if let Some(entry) = self.deferred_responses.lock().get_mut(&handle.id) {
                    entry.final_ = Some(final_.clone());
                }
                final_
            }
        };
        stream_with_deltas(
            outer,
            &final_,
            self.min_token_size,
            self.max_token_size,
            self.tokens_per_second,
            signal.as_ref(),
        )
        .await?;
        Ok(())
    }

    async fn cancel_deferred(
        &self,
        request_model: Model,
        handle: DeferredHandle,
        cancel_options: Option<DeferredCancelOptions>,
    ) -> Result<(), ProviderError> {
        self.state.lock().cancelled_deferred.push(handle.clone());
        if let Some(entry) = self.deferred_responses.lock().get_mut(&handle.id) {
            entry.cancelled = true;
        }
        if let Some(on_response) = cancel_options.and_then(|options| options.on_response) {
            on_response(
                ProviderResponse {
                    status: 200.0,
                    headers: Default::default(),
                },
                &request_model,
            )
            .await?;
        }
        Ok(())
    }
}

pub fn create_faux_core(options: RegisterFauxProviderOptions) -> FauxCore {
    let api = options.api.unwrap_or_else(|| random_id(DEFAULT_API));
    let provider = options
        .provider
        .unwrap_or_else(|| DEFAULT_PROVIDER.to_owned());
    let token_size = options.token_size.unwrap_or_default();
    let min_token_size = token_size
        .min
        .unwrap_or(DEFAULT_MIN_TOKEN_SIZE)
        .min(token_size.max.unwrap_or(DEFAULT_MAX_TOKEN_SIZE))
        .max(1.0);
    let max_token_size = min_token_size.max(token_size.max.unwrap_or(DEFAULT_MAX_TOKEN_SIZE));
    let state = Arc::new(Mutex::new(FauxProviderState::default()));

    let model_definitions = match options.models {
        Some(models) if !models.is_empty() => models,
        _ => vec![FauxModelDefinition {
            id: DEFAULT_MODEL_ID.to_owned(),
            name: Some(DEFAULT_MODEL_NAME.to_owned()),
            reasoning: Some(false),
            input: Some(vec![ModelInputModality::Text, ModelInputModality::Image]),
            cost: Some(ModelCost::default()),
            context_window: Some(128000.0),
            max_tokens: Some(16384.0),
            ..FauxModelDefinition::default()
        }],
    };
    let models: Vec<Model> = model_definitions
        .into_iter()
        .map(|definition| Model {
            name: definition.name.unwrap_or_else(|| definition.id.clone()),
            id: definition.id,
            api: api.clone(),
            provider: provider.clone(),
            base_url: DEFAULT_BASE_URL.to_owned(),
            reasoning: definition.reasoning.unwrap_or(false),
            input: definition
                .input
                .unwrap_or_else(|| vec![ModelInputModality::Text, ModelInputModality::Image]),
            input_limits: definition.input_limits,
            cost: definition.cost.unwrap_or_default(),
            context_window: definition.context_window.unwrap_or(128000.0),
            max_tokens: definition.max_tokens.unwrap_or(16384.0),
            ..Model::default()
        })
        .collect();

    let inner = Arc::new(FauxInner {
        api: api.clone(),
        provider: provider.clone(),
        min_token_size,
        max_token_size,
        pending_responses: Mutex::new(VecDeque::new()),
        tokens_per_second: options.tokens_per_second,
        deferred: options.deferred,
        state: Arc::clone(&state),
        prompt_cache: Mutex::new(HashMap::new()),
        deferred_responses: Mutex::new(HashMap::new()),
    });

    let stream: StreamFunction<ProviderStreamOptions> = {
        let inner = Arc::clone(&inner);
        Arc::new(move |request_model, context, stream_options| {
            inner.stream(
                request_model,
                context,
                stream_options.map(simple_stream_options),
            )
        })
    };
    let stream_simple: StreamFunction<SimpleStreamOptions> = {
        let inner = Arc::clone(&inner);
        Arc::new(move |stream_model, context, stream_options| {
            inner.stream(stream_model, context, stream_options)
        })
    };
    let fetch_deferred: FetchDeferredFunction = {
        let inner = Arc::clone(&inner);
        Arc::new(move |request_model, handle, fetch_options| {
            inner.fetch_deferred(request_model, handle, fetch_options)
        })
    };
    let cancel_deferred: CancelDeferredFunction = {
        let inner = Arc::clone(&inner);
        Arc::new(move |request_model, handle, cancel_options| {
            let inner = Arc::clone(&inner);
            let request_model = request_model.clone();
            let handle = handle.clone();
            async move {
                inner
                    .cancel_deferred(request_model, handle, cancel_options)
                    .await
            }
            .boxed()
        })
    };

    FauxCore {
        api,
        provider,
        models,
        stream,
        stream_simple,
        fetch_deferred,
        cancel_deferred,
        state,
        inner,
    }
}

/// Faux provider for tests built on explicit `Models` collections:
///
/// ```ignore
/// let faux = faux_provider(RegisterFauxProviderOptions::default());
/// let models = create_models(None);
/// models.set_provider(faux.provider.clone());
/// faux.set_responses(vec![faux_assistant_message("hi", Default::default()).into()]);
/// ```
pub fn faux_provider(options: RegisterFauxProviderOptions) -> FauxProviderHandle {
    let core = create_faux_core(options);
    let provider = create_provider(CreateProviderOptions {
        id: core.provider.clone(),
        auth: ProviderAuth {
            api_key: Some(ApiKeyAuth {
                name: "Faux".to_owned(),
                login: None,
                check: None,
                resolve: Arc::new(|_| async { Ok(Some(AuthResult::default())) }.boxed()),
            }),
            oauth: None,
        },
        models: core.models.iter().cloned().map(AnyModel::Chat).collect(),
        api: Some(ProviderApi::Single(ProviderStreams {
            stream: Arc::clone(&core.stream),
            stream_simple: Arc::clone(&core.stream_simple),
            fetch_deferred: Some(Arc::clone(&core.fetch_deferred)),
            cancel_deferred: Some(Arc::clone(&core.cancel_deferred)),
        })),
        ..CreateProviderOptions::default()
    })
    .expect("the faux provider has an api");
    FauxProviderHandle {
        provider,
        api: core.api.clone(),
        models: core.models.clone(),
        state: Arc::clone(&core.state),
        core,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    use crate::types::Context;
    use crate::utils::transcript::normalize_context;

    #[test]
    fn chunks_keep_surrogate_pairs_whole() {
        let text = "a😀b😀c😀d😀e😀f";
        for _ in 0..50 {
            let chunks = split_string_by_token_size(text, 1.0, 1.0);
            assert_eq!(chunks.concat(), text);
            assert!(chunks.iter().all(|chunk| !chunk.contains('\u{fffd}')));
        }
    }

    #[tokio::test]
    async fn deferred_responses_fetch_after_pending_fetches_and_cancel() {
        let faux = faux_provider(RegisterFauxProviderOptions {
            deferred: Some(FauxDeferredOptions {
                pending_fetches: Some(1.0),
                poll_after_ms: Some(250.0),
            }),
            ..RegisterFauxProviderOptions::default()
        });
        faux.set_responses(vec![
            faux_assistant_message("later", FauxAssistantMessageOptions::default()).into(),
            faux_assistant_message("cancelled", FauxAssistantMessageOptions::default()).into(),
        ]);
        let model = faux.get_model().clone();
        let context = normalize_context(&Context::default());
        let options = SimpleStreamOptions {
            deferred: Some(DeferredOption::Enabled(true)),
            ..SimpleStreamOptions::default()
        };

        let submitted = (faux.core.stream_simple)(&model, &context, Some(options.clone()))
            .result()
            .await;
        assert_eq!(submitted.stop_reason, StopReason::Deferred);
        let handle = submitted.deferred.clone().unwrap();
        assert_eq!(handle.poll_after_ms, Some(250.0));
        assert_eq!(handle.model_id, model.id);

        let pending = (faux.core.fetch_deferred)(&model, &handle, None)
            .result()
            .await;
        assert_eq!(pending.stop_reason, StopReason::Deferred);
        let done = (faux.core.fetch_deferred)(&model, &handle, None)
            .result()
            .await;
        assert_eq!(done.stop_reason, StopReason::Stop);
        assert_eq!(assistant_content_to_text(&done.content).unwrap(), "later");
        assert_eq!(faux.state.lock().deferred_fetch_count, 2);

        let second = (faux.core.stream_simple)(&model, &context, Some(options))
            .result()
            .await;
        let second_handle = second.deferred.unwrap();
        (faux.core.cancel_deferred)(&model, &second_handle, None)
            .await
            .unwrap();
        assert_eq!(
            faux.state.lock().cancelled_deferred,
            vec![second_handle.clone()]
        );
        let cancelled = (faux.core.fetch_deferred)(&model, &second_handle, None)
            .result()
            .await;
        assert_eq!(cancelled.stop_reason, StopReason::Error);
        assert_eq!(
            cancelled.error_message,
            Some(format!(
                "Faux deferred response was cancelled: {}",
                second_handle.id
            ))
        );
    }

    /// The faux usage estimate renders blocks of types pi-ai does not model as upstream's `if`s do: a user or tool
    /// result block as an image, which throws a TypeError without `data` (the agent app's `file` blocks), and an
    /// assistant block as a tool call. An image block without `data` (the agent app's stored images) throws the same.
    /// The final messages match upstream's, up to the timestamp and duration.
    #[tokio::test]
    async fn blocks_of_unknown_types_estimate_usage_as_upstream() {
        let file = json!({
            "type": "file", "file": "594f5228.csv", "name": "Visa.csv", "mimeType": "text/csv", "size": 83080,
            "number": 1,
        });
        let usage = json!({
            "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        });
        let stored_image = json!({
            "type": "image", "file": "6120a32e.png", "mimeType": "image/png", "width": 1200, "height": 830,
        });
        let contexts = json!([
            [{ "role": "user", "content": [{ "type": "text", "text": "see" }, file], "timestamp": 1 }],
            [{ "role": "user", "content": [{ "type": "text", "text": "see" }, stored_image], "timestamp": 1 }],
            [
                {
                    "role": "user",
                    "content": [{ "type": "audio", "data": "abcd", "mimeType": "audio/wav" }],
                    "timestamp": 1,
                },
                {
                    "role": "assistant",
                    "content": [{ "type": "serverToolUse", "name": "search", "arguments": { "q": 1 } }],
                    "api": "faux", "provider": "faux", "model": "m", "usage": usage, "stopReason": "stop",
                    "timestamp": 2,
                },
                {
                    "role": "toolResult", "toolCallId": "c1", "toolName": "read",
                    "content": [{ "type": "audio", "data": [1, 2], "mimeType": 5 }], "isError": false,
                    "timestamp": 3,
                },
            ],
        ]);
        let script = format!(
            r#"(async () => {{
                const faux = await import("@earendil-works/pi-ai/providers/faux");
                const {{ normalizeContext }} = await import("@earendil-works/pi-ai/utils/transcript");
                const core = faux.createFauxCore({{ api: "faux", provider: "faux" }});
                const model = core.getModel();
                const results = [];
                for (const messages of {contexts}) {{
                    core.setResponses([faux.fauxAssistantMessage("ok")]);
                    const message = await core.stream(model, normalizeContext({{ messages }})).result();
                    results.push({{ ...message, timestamp: 0, durationMs: 0 }});
                }}
                return results;
            }})()"#
        );
        let expected = pi_oracle::Oracle::shared()
            .call("", "eval", &[Value::String(script)])
            .unwrap();
        let faux = create_faux_core(RegisterFauxProviderOptions {
            api: Some("faux".to_owned()),
            provider: Some("faux".to_owned()),
            ..RegisterFauxProviderOptions::default()
        });
        let model = faux.get_model().clone();
        for (messages, expected) in contexts
            .as_array()
            .unwrap()
            .iter()
            .zip(expected.as_array().unwrap())
        {
            faux.set_responses(vec![
                faux_assistant_message("ok", FauxAssistantMessageOptions::default()).into(),
            ]);
            let context = normalize_context(&Context {
                messages: serde_json::from_value(messages.clone()).unwrap(),
                ..Context::default()
            });
            let message = AssistantMessage {
                timestamp: 0.0,
                duration_ms: Some(0.0),
                ..(faux.stream)(&model, &context, None).result().await
            };
            assert_eq!(
                pi_js::to_string(&message).unwrap(),
                pi_js::stringify(expected)
            );
        }
    }
}
