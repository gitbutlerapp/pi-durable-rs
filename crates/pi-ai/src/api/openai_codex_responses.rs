//! Port of packages/ai/src/api/openai-codex-responses.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `OpenAICodexResponsesOptions` extends `StreamOptions` through its `base` field. `stream` takes the registry's
//!   `ProviderStreamOptions` and reads the Codex options by name from its `extra` (`reasoningEffort`,
//!   `reasoningSummary`, `serviceTier`, `textVerbosity`, `toolChoice`), as upstream reads them from the one options
//!   object; [`stream_codex`] takes them typed.
//! - `streamSimple` throws synchronously when the request has no API key. A Rust stream function can't throw, so it
//!   returns a stream that ends with that error, as `lazy_stream` reports a setup failure.
//! - The request body is a JSON object built in upstream's key order; `prompt_cache_key: undefined` is a missing key.
//! - The thrown error classes (`CodexApiError`, `CodexProtocolError`, `WebSocketCloseError`,
//!   `RetryDelayExceededError`, and `new Error(message)`) are the variants of [`CodexError`]; diagnostics read their
//!   `name` and `code` from it. `onProviderStreamEvent` can't fail in Rust, so `ProviderStreamEventCallbackError` does
//!   not exist.
//! - `fetch` takes no signal in Rust: the request races the caller's signal and the header timeout until the response
//!   headers arrive, as upstream's combined signal covers only that call. A failed `fetch` is undici's
//!   `TypeError: fetch failed` with the system error as its cause (`SdkError::fetch_failed`), and a body that breaks
//!   off while it is read is undici's `TypeError: terminated` with the socket error as its cause
//!   (`SdkError::terminated`). `response.statusText` is `response_status_text`.
//! - `mapCodexEvents` sets `output.endTurn` as it yields a completion. Rust can't lend `output` to the source stream
//!   and to `processResponsesStream` at once, so the write is the `source_writes` option of `processResponsesStream`,
//!   which runs as the event is handled, before any other write of that event.
//! - The `start` event of the WebSocket path is pushed from inside the source stream on its first event; its partial is
//!   a clone of the output taken before `processResponsesStream` ran, which is the output at that point, since
//!   `processResponsesStream` writes nothing before it handles the first event.
//! - The output message records the order upstream's object gets its keys (`MessageJson::with_keys`), so its JSON text
//!   equals upstream's: `responseId`, `endTurn`, `rawStopReason`, `errorMessage` and `diagnostics` go where upstream
//!   first sets them.
//! - WebSocket is tokio-tungstenite. A socket is a task that owns the connection and reports its messages, errors and
//!   close over a channel; `readyState` is an atomic the task updates. JavaScript drops the events a socket fires while
//!   no listener is attached; Rust drops the ones queued between two requests before sending the next request. Node's
//!   global `WebSocket` does not use proxy variables (only Bun's does, through `resolveHttpProxyUrlForTarget`), so
//!   neither does Rust. A failed handshake reports undici's message, `Received network error or non-101 status
//!   code.`.
//! - Timers (idle expiry, the connect and idle timeouts) use tokio's clock, so tests can pause it. The connection age
//!   reads `Date.now()` (`pi_js::globals::date_now`) as upstream does.
//! - `globalThis.WebSocket` is `types::global_web_socket` with the `test-hooks` feature: a test's stub hands out the
//!   client end of an in-memory connection, and the handshake and frames run over it as they would over the network.
//!   Without the feature, sockets always connect over the network.
//! - `registerSessionResourceCleanup(closeOpenAICodexWebSocketSessions)` runs when the first stream starts instead of
//!   when the module loads; there are no sessions to close before.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, LazyLock, Once};
use std::time::Duration;

use base64::Engine;
use futures::{SinkExt, Stream, StreamExt};
use http::{HeaderMap, HeaderName, HeaderValue};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::abort::AbortSignal;
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tokio_tungstenite::tungstenite;

use crate::api::constrained_sampling::create_grammar_tool_input_properties;
use crate::api::openai_prompt_cache::clamp_openai_prompt_cache_key;
use crate::api::openai_responses_shared::{
    ApplyServiceTierPricing, ConvertResponsesMessagesOptions, ConvertResponsesToolsOptions,
    EffortBaseline, OpenAIResponsesStreamOptions, PrepareResponsesPromptOptions,
    ResolveServiceTier, ResponseInput, ServiceTier, SourceWrites, convert_responses_messages,
    prepare_responses_prompt, process_responses_stream,
};
use crate::api::simple_options::build_base_options;
use crate::models::clamp_thinking_level;
use crate::session_resources::register_session_resource_cleanup;
use crate::types::{
    AssistantMessage, AssistantMessageEvent, Context, JsonObject, Message, MessageJson, Model,
    ModelThinkingLevel, ProviderError, ProviderHeaders, ProviderResponse, ProviderStreamOptions,
    SimpleStreamOptions, StopReason, StreamOptions, ThinkingLevel, TranscriptContext, Transport,
    Usage, UsageCost, global_fetch,
};
use crate::utils::diagnostics::{
    append_assistant_message_diagnostic, create_assistant_message_diagnostic, format_thrown_value,
};
use crate::utils::error_body::{
    SdkError, format_provider_error, normalize_provider_error, response_status_text,
};
use crate::utils::event_stream::{AssistantMessageEventStream, lazy_stream};
use crate::utils::headers::headers_to_record;
use crate::utils::identity::{ClientIdentityTarget, get_identity_headers};
use crate::utils::json_parse::json_parse;
use crate::utils::sse::SseDecoder;
use crate::utils::transcript::{get_declared_tools, normalize_context, resolve_transcript};
use crate::utils::uuid::uuidv7;

// ============================================================================
// Configuration
// ============================================================================

const DEFAULT_CODEX_BASE_URL: &str = "https://chatgpt.com/backend-api";
const JWT_CLAIM_PATH: &str = "https://api.openai.com/auth";
const DEFAULT_MAX_RETRIES: f64 = 0.0;
const BASE_DELAY_MS: f64 = 1000.0;
const DEFAULT_MAX_RETRY_DELAY_MS: f64 = 60_000.0;
const DEFAULT_WEBSOCKET_CONNECT_TIMEOUT_MS: f64 = 15_000.0;
// The Codex backend accepts zstd-compressed request bodies on the SSE responses
// endpoint (the same endpoint the official Codex client compresses against).
const REQUEST_COMPRESSION_ZSTD_LEVEL: i32 = 3;
const CODEX_TOOL_CALL_PROVIDERS: [&str; 3] = ["openai", "openai-codex", "opencode"];
const WEBSOCKET_MESSAGE_TOO_BIG_CLOSE_CODE: u16 = 1009;
const WEBSOCKET_CONNECTION_LIMIT_REACHED_CODE: &str = "websocket_connection_limit_reached";
const PREVIOUS_RESPONSE_NOT_FOUND_CODE: &str = "previous_response_not_found";
// The Responses API rejects max_output_tokens below 16: https://github.com/earendil-works/pi/issues/6265
const MIN_OUTPUT_TOKENS: f64 = 16.0;

const CODEX_RESPONSE_STATUSES: [&str; 6] = [
    "completed",
    "incomplete",
    "failed",
    "cancelled",
    "queued",
    "in_progress",
];

fn codex_tool_call_providers() -> HashSet<String> {
    CODEX_TOOL_CALL_PROVIDERS
        .iter()
        .map(|provider| (*provider).to_owned())
        .collect()
}

// ============================================================================
// Types
// ============================================================================

#[derive(Clone, Default)]
pub struct OpenAICodexResponsesOptions {
    pub base: StreamOptions,
    /// `"none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"`.
    pub reasoning_effort: Option<String>,
    /// `"auto" | "concise" | "detailed" | "off" | "on" | null`; null reads as absent.
    pub reasoning_summary: Option<String>,
    pub service_tier: Option<ServiceTier>,
    /// `"low" | "medium" | "high"`.
    pub text_verbosity: Option<String>,
    /// `"auto" | "none" | "required"`.
    pub tool_choice: Option<String>,
}

impl std::ops::Deref for OpenAICodexResponsesOptions {
    type Target = StreamOptions;

    fn deref(&self) -> &StreamOptions {
        &self.base
    }
}

impl std::ops::DerefMut for OpenAICodexResponsesOptions {
    fn deref_mut(&mut self) -> &mut StreamOptions {
        &mut self.base
    }
}

impl From<ProviderStreamOptions> for OpenAICodexResponsesOptions {
    fn from(options: ProviderStreamOptions) -> Self {
        let text = |key: &str| {
            options
                .extra
                .get(key)
                .and_then(Value::as_str)
                .map(str::to_owned)
        };
        Self {
            reasoning_effort: text("reasoningEffort"),
            reasoning_summary: text("reasoningSummary"),
            service_tier: text("serviceTier"),
            text_verbosity: text("textVerbosity"),
            tool_choice: text("toolChoice"),
            base: options.base,
        }
    }
}

/// `RequestBody`: a JSON object with the Responses request fields.
type RequestBody = Value;

fn assert_successful_output(output: &AssistantMessage) -> Result<(), CodexError> {
    if output.stop_reason == StopReason::Pending {
        return Err(CodexError::error(
            "Codex stream ended without a stop reason",
        ));
    }
    if matches!(output.stop_reason, StopReason::Error | StopReason::Aborted) {
        return Err(CodexError::error(
            output
                .error_message
                .clone()
                .filter(|message| !message.is_empty())
                .unwrap_or_else(|| "An unknown error occurred".to_owned()),
        ));
    }
    Ok(())
}

/// What this module throws.
#[derive(Clone, Debug)]
pub enum CodexError {
    /// `new Error(message)`.
    Error(String),
    /// `CodexApiError`. `payload` is the event from the wire, which nests as deep as `JSON.parse` reads, so it is
    /// held in a `DropDeep`.
    Api {
        message: String,
        code: Option<String>,
        payload: pi_js::DropDeep,
    },
    /// `CodexProtocolError`; `payload` is the text that failed to parse.
    Protocol {
        message: String,
        payload: pi_js::DropDeep,
    },
    /// `WebSocketCloseError`.
    WebSocketClose {
        message: String,
        code: Option<u16>,
        reason: Option<String>,
        was_clean: Option<bool>,
    },
    /// `RetryDelayExceededError`, a subclass of `Error` that keeps the name `Error`.
    RetryDelayExceeded(String),
}

impl CodexError {
    fn error(message: impl Into<String>) -> Self {
        Self::Error(message.into())
    }

    fn aborted() -> Self {
        Self::error("Request was aborted")
    }

    /// `error.name`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Error(_) | Self::RetryDelayExceeded(_) => "Error",
            Self::Api { .. } => "CodexApiError",
            Self::Protocol { .. } => "CodexProtocolError",
            Self::WebSocketClose { .. } => "WebSocketCloseError",
        }
    }

    /// `error.code`, when it is a string or a number.
    pub fn code(&self) -> Option<crate::utils::diagnostics::DiagnosticErrorCode> {
        use crate::utils::diagnostics::DiagnosticErrorCode;
        match self {
            Self::Api {
                code: Some(code), ..
            } => Some(DiagnosticErrorCode::String(code.clone())),
            Self::WebSocketClose {
                code: Some(code), ..
            } => Some(DiagnosticErrorCode::Number(f64::from(*code))),
            _ => None,
        }
    }

    fn message(&self) -> &str {
        match self {
            Self::Error(message) | Self::RetryDelayExceeded(message) => message,
            Self::Api { message, .. }
            | Self::Protocol { message, .. }
            | Self::WebSocketClose { message, .. } => message,
        }
    }
}

impl fmt::Display for CodexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for CodexError {}

fn codex_error(error: &ProviderError) -> Option<&CodexError> {
    error.downcast_ref::<CodexError>()
}

// ============================================================================
// Retry Helpers
// ============================================================================

fn is_terminal_rate_limit_error(error_text: &str) -> bool {
    static PATTERN: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)GoUsageLimitError|FreeUsageLimitError|Monthly usage limit reached|available balance|insufficient_quota|out of budget|quota exceeded|billing",
        )
        .unwrap()
    });
    PATTERN.is_match(error_text)
}

fn is_retryable_error(status: u16, error_text: &str) -> bool {
    static PATTERN: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)rate.?limit|overloaded|service.?unavailable|upstream.?connect|connection.?refused",
        )
        .unwrap()
    });
    if status == 429 && is_terminal_rate_limit_error(error_text) {
        return false;
    }
    if matches!(status, 429 | 500 | 502 | 503 | 504) {
        return true;
    }
    PATTERN.is_match(error_text)
}

fn get_retry_after_delay_ms(headers: &HeaderMap) -> Option<f64> {
    let header = |name: &str| {
        headers
            .get(name)
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
    };
    if let Some(retry_after_ms) = header("retry-after-ms") {
        let millis = pi_js::string_to_number(&retry_after_ms);
        if millis.is_finite() {
            return Some(millis.max(0.0));
        }
    }

    let retry_after = header("retry-after").filter(|value| !value.is_empty())?;

    let seconds = pi_js::string_to_number(&retry_after);
    if seconds.is_finite() {
        return Some((seconds * 1000.0).max(0.0));
    }

    let date = crate::utils::provider_retry::date_parse(&retry_after);
    if !date.is_nan() {
        return Some((date - now_ms()).max(0.0));
    }

    None
}

fn validate_retry_delay_ms(
    delay_ms: f64,
    options: Option<&OpenAICodexResponsesOptions>,
) -> Result<f64, CodexError> {
    let max_retry_delay_ms = options
        .and_then(|options| options.max_retry_delay_ms)
        .unwrap_or(DEFAULT_MAX_RETRY_DELAY_MS);
    if max_retry_delay_ms > 0.0 && delay_ms > max_retry_delay_ms {
        return Err(CodexError::RetryDelayExceeded(format!(
            "Server requested {}s retry delay (max: {}s)",
            pi_js::number_to_string((delay_ms / 1000.0).ceil()),
            pi_js::number_to_string((max_retry_delay_ms / 1000.0).ceil())
        )));
    }
    Ok(delay_ms)
}

async fn sleep(ms: f64, signal: Option<&AbortSignal>) -> Result<(), CodexError> {
    if signal.is_some_and(AbortSignal::aborted) {
        return Err(CodexError::aborted());
    }
    let delay = if ms.is_finite() && ms > 0.0 {
        Duration::from_secs_f64(ms / 1000.0)
    } else {
        Duration::ZERO
    };
    match signal {
        Some(signal) => tokio::select! {
            () = tokio::time::sleep(delay) => Ok(()),
            () = signal.wait() => Err(CodexError::aborted()),
        },
        None => {
            tokio::time::sleep(delay).await;
            Ok(())
        }
    }
}

fn normalize_timeout_ms(value: Option<f64>) -> Result<Option<f64>, CodexError> {
    let Some(value) = value else {
        return Ok(None);
    };
    if !value.is_finite() || value < 0.0 {
        return Err(CodexError::error(format!(
            "Invalid timeoutMs: {}",
            pi_js::number_to_string(value)
        )));
    }
    Ok(Some(value.floor()))
}

// ============================================================================
// Request Compression
// ============================================================================

// Returns the zstd-compressed body bytes, or None when compression fails.
// Callers fall back to sending the uncompressed JSON when this returns None.
fn compress_request_body_zstd(body_json: &str) -> Option<Vec<u8>> {
    zstd::bulk::compress(body_json.as_bytes(), REQUEST_COMPRESSION_ZSTD_LEVEL).ok()
}

// ============================================================================
// Main Stream Function
// ============================================================================

/// `Date.now()`.
fn now_ms() -> f64 {
    pi_js::globals::date_now()
}

/// `model.compat?.<key>` as a boolean.
fn compat_flag(model: &Model, key: &str) -> Option<bool> {
    model
        .compat
        .as_ref()
        .and_then(|compat| compat.get(key))
        .and_then(Value::as_bool)
}

pub fn stream(
    model: &Model,
    context: &TranscriptContext,
    options: Option<ProviderStreamOptions>,
) -> AssistantMessageEventStream {
    stream_codex(
        model,
        context,
        options.map(OpenAICodexResponsesOptions::from),
    )
}

/// `stream` with typed Codex options.
pub fn stream_codex(
    model: &Model,
    context: &TranscriptContext,
    options: Option<OpenAICodexResponsesOptions>,
) -> AssistantMessageEventStream {
    register_websocket_session_cleanup();
    let stream = AssistantMessageEventStream::new();
    let normalized_context = resolve_transcript(
        context,
        compat_flag(model, "supportsMidConvoSystemMessages"),
    );
    let model = model.clone();
    let target = stream.clone();
    tokio::spawn(async move {
        run_stream(model, normalized_context, options, target).await;
    });
    stream
}

async fn run_stream(
    model: Model,
    context: TranscriptContext,
    options: Option<OpenAICodexResponsesOptions>,
    stream: AssistantMessageEventStream,
) {
    let configuration_update_effort = get_configuration_update_effort(&model, options.as_ref());
    let mut keys = vec!["role", "content", "api", "provider", "model"];
    if configuration_update_effort.is_some() {
        keys.push("providerThinkingLevel");
    }
    keys.extend(["usage", "stopReason", "timestamp"]);
    let mut output = AssistantMessage {
        content: Vec::new(),
        api: "openai-codex-responses".to_owned(),
        provider: model.provider.clone(),
        model: model.id.clone(),
        provider_thinking_level: configuration_update_effort.clone(),
        usage: Usage {
            input: 0.0,
            output: 0.0,
            cache_read: 0.0,
            cache_write: 0.0,
            total_tokens: 0.0,
            cost: UsageCost::default(),
            ..Usage::default()
        },
        stop_reason: StopReason::Pending,
        timestamp: now_ms(),
        json: MessageJson::with_keys(&keys),
        ..AssistantMessage::default()
    };

    if let Err(error) = run_request(
        &model,
        &context,
        options.as_ref(),
        configuration_update_effort,
        &mut output,
        &stream,
    )
    .await
    {
        let aborted = options
            .as_ref()
            .and_then(|options| options.signal.as_ref())
            .is_some_and(AbortSignal::aborted);
        output.stop_reason = if aborted {
            StopReason::Aborted
        } else {
            StopReason::Error
        };
        output.error_message = Some(format_provider_error(
            &normalize_provider_error(error.as_ref()),
            None,
        ));
        output.json.set_key("errorMessage");
        stream.push(AssistantMessageEvent::Error {
            reason: output.stop_reason,
            error: output.clone(),
        });
        stream.end(None);
    }
}

async fn run_request(
    model: &Model,
    context: &TranscriptContext,
    options: Option<&OpenAICodexResponsesOptions>,
    configuration_update_effort: Option<String>,
    output: &mut AssistantMessage,
    stream: &AssistantMessageEventStream,
) -> Result<(), ProviderError> {
    let signal = options.and_then(|options| options.signal.as_ref());
    let aborted = || signal.is_some_and(AbortSignal::aborted);
    let Some(api_key) = options
        .and_then(|options| options.api_key.clone())
        .filter(|api_key| !api_key.is_empty())
    else {
        return Err(Box::new(CodexError::error(format!(
            "No API key for provider: {}",
            model.provider
        ))));
    };

    let account_id = extract_account_id(&api_key)?;
    let grammar_tool_input_properties = create_grammar_tool_input_properties(
        Some(&get_declared_tools(&context.messages)),
        compat_flag(model, "supportsOpenAIGrammarTools").unwrap_or(false),
    )?;
    let cache_session_id = if options.and_then(|options| options.cache_retention)
        == Some(crate::types::CacheRetention::None)
    {
        None
    } else {
        options.and_then(|options| options.session_id.clone())
    };
    let codex_session_id = clamp_openai_prompt_cache_key(cache_session_id.as_deref());
    let mut body = build_request_body(
        model,
        context,
        options,
        codex_session_id.as_deref(),
        &grammar_tool_input_properties,
        configuration_update_effort,
    )?;
    if let Some(on_payload) = options.and_then(|options| options.on_payload.as_ref())
        && let Some(next_body) = on_payload(body.clone(), model).await?
    {
        body = next_body;
    }
    let websocket_request_id = match &codex_session_id {
        Some(session_id) if !session_id.is_empty() => session_id.clone(),
        _ => uuidv7(None)?,
    };
    // Codex expects an originator on every request; it is not attribution.
    let mut identity_headers = IndexMap::from([("originator".to_owned(), "pi".to_owned())]);
    identity_headers.extend(get_identity_headers(
        &ClientIdentityTarget {
            provider: &model.provider,
            base_url: &model.base_url,
        },
        options.and_then(|options| options.identity.as_ref()),
    ));
    let mut sse_headers = build_sse_headers(
        &identity_headers,
        model.headers.as_ref(),
        options.and_then(|options| options.headers.as_ref()),
        &account_id,
        &api_key,
        codex_session_id.as_deref(),
    );
    let websocket_headers = build_websocket_headers(
        &identity_headers,
        model.headers.as_ref(),
        options.and_then(|options| options.headers.as_ref()),
        &account_id,
        &api_key,
        &websocket_request_id,
    );
    let body_json = pi_js::stringify(&body);
    let http_timeout_ms = normalize_timeout_ms(options.and_then(|options| options.timeout_ms))?;
    let websocket_connect_timeout_ms =
        normalize_timeout_ms(options.and_then(|options| options.websocket_connect_timeout_ms))?;
    let transport = options
        .and_then(|options| options.transport)
        .unwrap_or(Transport::Auto);
    let start_emitted = Arc::new(AtomicBool::new(false));
    let websocket_disabled_for_session = transport != Transport::Sse
        && is_websocket_sse_fallback_active(cache_session_id.as_deref());
    if websocket_disabled_for_session {
        record_websocket_sse_fallback(cache_session_id.as_deref());
    }

    if transport != Transport::Sse && !websocket_disabled_for_session {
        let mut retried_websocket_connection_limit = false;
        let mut retried_missing_websocket_continuation = false;
        loop {
            let websocket_started = Arc::new(AtomicBool::new(false));
            let on_start: OnStart = {
                let websocket_started = websocket_started.clone();
                let start_emitted = start_emitted.clone();
                let stream = stream.clone();
                let partial = output.clone();
                Box::new(move || {
                    websocket_started.store(true, Ordering::SeqCst);
                    if !start_emitted.swap(true, Ordering::SeqCst) {
                        stream.push(AssistantMessageEvent::Start { partial });
                    }
                })
            };
            let result = async {
                process_websocket_stream(
                    &resolve_codex_websocket_url(Some(&model.base_url)),
                    &body,
                    &websocket_headers,
                    output,
                    stream,
                    model,
                    on_start,
                    http_timeout_ms,
                    websocket_connect_timeout_ms,
                    cache_session_id.as_deref(),
                    &account_id,
                    &grammar_tool_input_properties,
                    options,
                )
                .await?;

                if aborted() {
                    return Err(Box::new(CodexError::aborted()) as ProviderError);
                }
                assert_successful_output(output)?;
                Ok(())
            }
            .await;
            match result {
                Ok(()) => {
                    stream.push(AssistantMessageEvent::Done {
                        reason: output.stop_reason,
                        message: output.clone(),
                    });
                    stream.end(None);
                    return Ok(());
                }
                Err(error) => {
                    let websocket_started = websocket_started.load(Ordering::SeqCst);
                    let aborted = aborted();
                    let connection_limit_before_start =
                        !websocket_started && is_websocket_connection_limit_reached_error(&error);
                    let previous_response_not_found = is_previous_response_not_found_error(&error);
                    if !aborted
                        && previous_response_not_found
                        && !retried_missing_websocket_continuation
                    {
                        retried_missing_websocket_continuation = true;
                        continue;
                    }
                    if !aborted
                        && connection_limit_before_start
                        && !retried_websocket_connection_limit
                    {
                        retried_websocket_connection_limit = true;
                        continue;
                    }
                    if aborted
                        || (is_codex_non_transport_error(&error) && !connection_limit_before_start)
                    {
                        return Err(error);
                    }
                    let mut details = JsonObject::new();
                    details.insert(
                        "configuredTransport".to_owned(),
                        Value::String(transport_name(transport).to_owned()),
                    );
                    if !websocket_started {
                        details.insert("fallbackTransport".to_owned(), json!("sse"));
                    }
                    details.insert("eventsEmitted".to_owned(), Value::Bool(websocket_started));
                    details.insert(
                        "phase".to_owned(),
                        json!(if websocket_started {
                            "after_message_stream_start"
                        } else {
                            "before_message_stream_start"
                        }),
                    );
                    details.insert("requestBytes".to_owned(), json!(body_json.len()));
                    append_assistant_message_diagnostic(
                        output,
                        create_assistant_message_diagnostic(
                            "provider_transport_failure",
                            error.as_ref(),
                            Some(details),
                        ),
                    );
                    record_websocket_failure(cache_session_id.as_deref(), error.as_ref());
                    if websocket_started {
                        return Err(error);
                    }
                    record_websocket_sse_fallback(cache_session_id.as_deref());
                    break;
                }
            }
        }
    }

    // Compress the request body once for the SSE path. The Codex backend
    // decodes Content-Encoding: zstd; the WebSocket transport above sends the
    // uncompressed JSON frame, matching the official Codex client.
    let compressed_body = compress_request_body_zstd(&body_json);
    if compressed_body.is_some() {
        sse_headers.insert(
            HeaderName::from_static("content-encoding"),
            HeaderValue::from_static("zstd"),
        );
    }
    let sse_body: Vec<u8> = compressed_body.unwrap_or_else(|| body_json.clone().into_bytes());

    // Fetch with retry logic for rate limits and transient errors
    let mut response: Option<reqwest::Response> = None;
    let mut last_error: Option<ProviderError> = None;
    let max_retries = options
        .and_then(|options| options.max_retries)
        .unwrap_or(DEFAULT_MAX_RETRIES);
    let fetch = options
        .and_then(|options| options.fetch.clone())
        .unwrap_or_else(global_fetch);

    let mut attempt = 0.0;
    while attempt <= max_retries {
        if aborted() {
            return Err(Box::new(CodexError::aborted()));
        }

        let result: Result<Option<reqwest::Response>, ProviderError> = async {
            let request = build_fetch_request(
                &resolve_codex_url(Some(&model.base_url)),
                &sse_headers,
                sse_body.clone(),
            )?;
            let fetched = fetch_with_signals(&fetch, request, signal, http_timeout_ms).await?;
            if let Some(on_response) = options.and_then(|options| options.on_response.as_ref()) {
                on_response(
                    ProviderResponse {
                        status: f64::from(fetched.status().as_u16()),
                        headers: headers_to_record(fetched.headers()),
                    },
                    model,
                )
                .await?;
            }

            if fetched.status().is_success() {
                return Ok(Some(fetched));
            }

            let status = fetched.status();
            let status_text = response_status_text(&fetched);
            let headers = fetched.headers().clone();
            let error_text = read_response_text(fetched, signal).await?;
            if attempt < max_retries && is_retryable_error(status.as_u16(), &error_text) {
                let retry_after_delay_ms = get_retry_after_delay_ms(&headers);
                let delay_ms = match retry_after_delay_ms {
                    None => BASE_DELAY_MS * 2f64.powf(attempt),
                    Some(delay) => validate_retry_delay_ms(delay, options)?,
                };

                sleep(delay_ms, signal).await?;
                return Ok(None);
            }

            // Parse error for friendly message on final attempt or non-retryable error
            let info = parse_error_response(&error_text, status.as_u16(), &status_text);
            Err(Box::new(CodexError::error(
                info.friendly_message
                    .filter(|message| !message.is_empty())
                    .unwrap_or(info.message),
            )) as ProviderError)
        }
        .await;

        match result {
            Ok(Some(fetched)) => {
                response = Some(fetched);
                break;
            }
            Ok(None) => {
                attempt += 1.0;
                continue;
            }
            Err(error) => {
                if is_abort_error(&error) || error.to_string() == "Request was aborted" {
                    return Err(Box::new(CodexError::aborted()));
                }
                let retry_delay_exceeded =
                    matches!(codex_error(&error), Some(CodexError::RetryDelayExceeded(_)));
                let usage_limit = error.to_string().contains("usage limit");
                last_error = Some(error);
                // Network errors are retryable
                if attempt < max_retries && !retry_delay_exceeded && !usage_limit {
                    let delay_ms = BASE_DELAY_MS * 2f64.powf(attempt);
                    sleep(delay_ms, signal).await?;
                    attempt += 1.0;
                    continue;
                }
                return Err(last_error.take().expect("the error was just set"));
            }
        }
    }

    let Some(response) = response else {
        return Err(
            last_error.unwrap_or_else(|| Box::new(CodexError::error("Failed after retries")))
        );
    };

    if !start_emitted.swap(true, Ordering::SeqCst) {
        stream.push(AssistantMessageEvent::Start {
            partial: output.clone(),
        });
    }
    process_stream(
        response,
        output,
        stream,
        model,
        &grammar_tool_input_properties,
        options,
    )
    .await?;

    if aborted() {
        return Err(Box::new(CodexError::aborted()));
    }

    assert_successful_output(output)?;
    stream.push(AssistantMessageEvent::Done {
        reason: output.stop_reason,
        message: output.clone(),
    });
    stream.end(None);
    Ok(())
}

fn transport_name(transport: Transport) -> &'static str {
    match transport {
        Transport::Sse => "sse",
        Transport::Websocket => "websocket",
        Transport::WebsocketCached => "websocket-cached",
        Transport::Auto => "auto",
    }
}

/// `error.name === "AbortError"`.
fn is_abort_error(error: &ProviderError) -> bool {
    error
        .downcast_ref::<pi_js::abort::DomException>()
        .is_some_and(|exception| exception.name == "AbortError")
}

fn build_fetch_request(
    url: &str,
    headers: &HeaderMap,
    body: Vec<u8>,
) -> Result<reqwest::Request, ProviderError> {
    let url = reqwest::Url::parse(url).map_err(|_| {
        Box::new(SdkError {
            name: "TypeError".to_owned(),
            ..SdkError::new("Failed to parse URL from ".to_owned() + url)
        }) as ProviderError
    })?;
    let mut request = reqwest::Request::new(reqwest::Method::POST, url);
    *request.headers_mut() = headers.clone();
    *request.body_mut() = Some(reqwest::Body::from(body));
    Ok(request)
}

/// `fetch(url, { signal: combineAbortSignals([signal, AbortSignal.timeout(timeoutMs)]) })` until the response
/// headers arrive.
async fn fetch_with_signals(
    fetch: &crate::types::FetchFunction,
    request: reqwest::Request,
    signal: Option<&AbortSignal>,
    http_timeout_ms: Option<f64>,
) -> Result<reqwest::Response, ProviderError> {
    let timeout = async {
        match http_timeout_ms {
            Some(ms) if ms > 0.0 => tokio::time::sleep(Duration::from_millis(ms as u64)).await,
            _ => std::future::pending().await,
        }
    };
    let aborted = async {
        match signal {
            Some(signal) => signal.wait().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        result = fetch(request) => result.map_err(|error| match error.downcast::<reqwest::Error>() {
            Ok(error) => Box::new(SdkError::fetch_failed(&error)) as ProviderError,
            Err(error) => error as ProviderError,
        }),
        () = aborted => Err(Box::new(pi_js::abort::DomException::new(
            "This operation was aborted",
            "AbortError",
        ))),
        () = timeout => Err(Box::new(CodexError::error(format!(
            "Codex SSE response headers timed out after {}ms",
            pi_js::number_to_string(http_timeout_ms.unwrap_or_default())
        )))),
    }
}

/// `await response.text()`, racing the caller's signal.
async fn read_response_text(
    response: reqwest::Response,
    signal: Option<&AbortSignal>,
) -> Result<String, ProviderError> {
    let aborted = async {
        match signal {
            Some(signal) => signal.wait().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        bytes = response.bytes() => {
            let bytes = bytes.map_err(|error| Box::new(SdkError::terminated(&error)) as ProviderError)?;
            Ok(pi_js::TextDecoder::default().decode(&bytes, false))
        }
        () = aborted => Err(Box::new(CodexError::aborted())),
    }
}

pub fn stream_simple(
    model: &Model,
    context: &TranscriptContext,
    options: Option<SimpleStreamOptions>,
) -> AssistantMessageEventStream {
    let api_key = options
        .as_ref()
        .and_then(|options| options.api_key.clone())
        .filter(|api_key| !api_key.is_empty());
    let Some(api_key) = api_key else {
        let message = format!("No API key for provider: {}", model.provider);
        return lazy_stream(
            model,
            async move { Err(Box::new(CodexError::error(message)) as _) },
            None,
            options.and_then(|options| options.signal.clone()),
        );
    };

    let base = build_base_options(model, context, options.as_ref(), Some(&api_key));
    let tool_choice = options
        .as_ref()
        .and_then(|options| options.tool_choice)
        .map(|tool_choice| match tool_choice {
            crate::types::ToolChoice::Auto => "auto".to_owned(),
            crate::types::ToolChoice::None => "none".to_owned(),
        });
    let clamped_reasoning = options
        .as_ref()
        .and_then(|options| options.reasoning)
        .map_or(ModelThinkingLevel::Off, |reasoning| {
            clamp_thinking_level(model, model_thinking_level(reasoning))
        });
    // Off is sent as effort none, so with configuration_update items switching to it keeps the cache.
    let reasoning_effort = if clamped_reasoning != ModelThinkingLevel::Off {
        Some(thinking_level_name(clamped_reasoning).to_owned())
    } else if model.reasoning {
        Some("none".to_owned())
    } else {
        None
    };

    stream_codex(
        model,
        context,
        Some(OpenAICodexResponsesOptions {
            base,
            tool_choice,
            reasoning_effort,
            ..OpenAICodexResponsesOptions::default()
        }),
    )
}

fn model_thinking_level(level: ThinkingLevel) -> ModelThinkingLevel {
    match level {
        ThinkingLevel::Minimal => ModelThinkingLevel::Minimal,
        ThinkingLevel::Low => ModelThinkingLevel::Low,
        ThinkingLevel::Medium => ModelThinkingLevel::Medium,
        ThinkingLevel::High => ModelThinkingLevel::High,
        ThinkingLevel::Xhigh => ModelThinkingLevel::Xhigh,
        ThinkingLevel::Max => ModelThinkingLevel::Max,
    }
}

fn thinking_level_name(level: ModelThinkingLevel) -> &'static str {
    match level {
        ModelThinkingLevel::Off => "off",
        ModelThinkingLevel::Minimal => "minimal",
        ModelThinkingLevel::Low => "low",
        ModelThinkingLevel::Medium => "medium",
        ModelThinkingLevel::High => "high",
        ModelThinkingLevel::Xhigh => "xhigh",
        ModelThinkingLevel::Max => "max",
    }
}

// ============================================================================
// Request Building
// ============================================================================

/// `model.thinkingLevelMap?.[level]`: `None` when the map or the key is missing, `Some(None)` when it is null.
fn thinking_level_map_entry(model: &Model, level: &str) -> Option<Option<String>> {
    let map = serde_json::to_value(model.thinking_level_map.as_ref()?).ok()?;
    match map.get(level)? {
        Value::String(value) => Some(Some(value.clone())),
        _ => Some(None),
    }
}

/// Effort to send in configuration_update items, or undefined to send it as reasoning.effort.
fn get_configuration_update_effort(
    model: &Model,
    options: Option<&OpenAICodexResponsesOptions>,
) -> Option<String> {
    let reasoning_effort = options.and_then(|options| options.reasoning_effort.as_deref())?;
    if compat_flag(model, "supportsMidConvoEffort") != Some(true) {
        return None;
    }
    resolve_reasoning_effort(model, reasoning_effort)
}

/// Provider-native effort for a requested level; null when the model takes no reasoning field for it.
fn resolve_reasoning_effort(model: &Model, reasoning_effort: &str) -> Option<String> {
    if reasoning_effort == "none" {
        return match thinking_level_map_entry(model, "off") {
            None => Some("none".to_owned()),
            Some(off) => off,
        };
    }
    thinking_level_map_entry(model, reasoning_effort)
        .flatten()
        .or_else(|| Some(reasoning_effort.to_owned()))
}

fn build_request_body(
    model: &Model,
    context: &TranscriptContext,
    options: Option<&OpenAICodexResponsesOptions>,
    cache_session_id: Option<&str>,
    grammar_tool_input_properties: &IndexMap<String, String>,
    configuration_update_effort: Option<String>,
) -> Result<RequestBody, ProviderError> {
    let supports_strict_mode = compat_flag(model, "supportsStrictMode").unwrap_or(true);
    let supports_openai_grammar_tools =
        compat_flag(model, "supportsOpenAIGrammarTools").unwrap_or(false);
    let supports_additional_tools = compat_flag(model, "supportsAdditionalTools").unwrap_or(false);
    let supports_tool_search = compat_flag(model, "supportsToolSearch").unwrap_or(false);
    // Keep the system prompt in a leading developer item, not top-level instructions: GPT-6.2+
    // appends instructions after input, preventing cache reuse across turns (#12273).
    // On the Codex backend, medium + a high update can reason less than request-level high (#12361).
    // Pin the initial effort instead. The public OpenAI Responses API was not implicated.
    let prompt = prepare_responses_prompt(
        model,
        context,
        &codex_tool_call_providers(),
        Some(&PrepareResponsesPromptOptions {
            base: ConvertResponsesMessagesOptions {
                grammar_tool_input_properties: Some(grammar_tool_input_properties.clone()),
                supports_mid_convo_system_messages: Some(
                    compat_flag(model, "supportsMidConvoSystemMessages").unwrap_or(false),
                ),
                supports_additional_tools: Some(supports_additional_tools),
                supports_tool_search: Some(supports_tool_search),
                tool_options: Some(ConvertResponsesToolsOptions {
                    strict: Some(None),
                    supports_strict_mode: Some(supports_strict_mode),
                    supports_openai_grammar_tools: Some(supports_openai_grammar_tools),
                    tool_search_result: None,
                }),
                configuration_update_effort,
            },
            effort_baseline: Some(EffortBaseline::Initial),
        }),
    )?;

    let mut body = Map::new();
    body.insert("model".to_owned(), json!(model.id));
    body.insert("store".to_owned(), json!(false));
    body.insert("stream".to_owned(), json!(true));
    body.insert("input".to_owned(), Value::Array(prompt.input));
    body.insert(
        "text".to_owned(),
        json!({
            "verbosity": options
                .and_then(|options| options.text_verbosity.clone())
                .filter(|verbosity| !verbosity.is_empty())
                .unwrap_or_else(|| "low".to_owned())
        }),
    );
    body.insert("include".to_owned(), json!(["reasoning.encrypted_content"]));
    if let Some(cache_session_id) = cache_session_id {
        body.insert("prompt_cache_key".to_owned(), json!(cache_session_id));
    }
    body.insert(
        "tool_choice".to_owned(),
        json!(
            options
                .and_then(|options| options.tool_choice.clone())
                .unwrap_or_else(|| "auto".to_owned())
        ),
    );
    body.insert("parallel_tool_calls".to_owned(), json!(true));

    if let Some(max_tokens) = options
        .and_then(|options| options.max_tokens)
        .filter(|max_tokens| *max_tokens != 0.0 && !max_tokens.is_nan())
        && compat_flag(model, "supportsMaxOutputTokens").unwrap_or(true)
    {
        body.insert(
            "max_output_tokens".to_owned(),
            json!(max_tokens.max(MIN_OUTPUT_TOKENS)),
        );
    }

    if let Some(temperature) = options.and_then(|options| options.temperature) {
        body.insert("temperature".to_owned(), json!(temperature));
    }

    if let Some(service_tier) = options.and_then(|options| options.service_tier.clone()) {
        body.insert("service_tier".to_owned(), json!(service_tier));
    }

    if !prompt.request_tools.is_empty() {
        body.insert("tools".to_owned(), Value::Array(prompt.request_tools));
    }

    if let Some(reasoning_effort) = options.and_then(|options| options.reasoning_effort.as_deref())
    {
        let effort = prompt
            .request_effort_baseline
            .or_else(|| resolve_reasoning_effort(model, reasoning_effort));
        if let Some(effort) = effort {
            body.insert(
                "reasoning".to_owned(),
                json!({
                    "effort": effort,
                    "summary": options
                        .and_then(|options| options.reasoning_summary.clone())
                        .unwrap_or_else(|| "auto".to_owned()),
                }),
            );
        }
    } else if model.reasoning {
        match thinking_level_map_entry(model, "off") {
            Some(None) => {}
            off => {
                body.insert(
                    "reasoning".to_owned(),
                    json!({ "effort": off.flatten().unwrap_or_else(|| "none".to_owned()) }),
                );
            }
        }
    }

    Ok(Value::Object(body))
}

fn get_service_tier_cost_multiplier(model_id: &str, service_tier: Option<&str>) -> f64 {
    match service_tier {
        Some("flex") => 0.5,
        Some("priority") => {
            if model_id == "gpt-5.5" {
                2.5
            } else {
                2.0
            }
        }
        _ => 1.0,
    }
}

fn apply_service_tier_pricing(usage: &mut Usage, service_tier: Option<&str>, model_id: &str) {
    let multiplier = get_service_tier_cost_multiplier(model_id, service_tier);
    if multiplier == 1.0 {
        return;
    }

    usage.cost.input *= multiplier;
    usage.cost.output *= multiplier;
    usage.cost.cache_read *= multiplier;
    usage.cost.cache_write *= multiplier;
    usage.cost.total =
        usage.cost.input + usage.cost.output + usage.cost.cache_read + usage.cost.cache_write;
}

fn resolve_codex_service_tier(
    response_service_tier: Option<&str>,
    request_service_tier: Option<&str>,
) -> Option<ServiceTier> {
    if response_service_tier == Some("default")
        && matches!(request_service_tier, Some("flex" | "priority"))
    {
        return request_service_tier.map(str::to_owned);
    }
    response_service_tier
        .or(request_service_tier)
        .map(str::to_owned)
}

fn resolve_codex_url(base_url: Option<&str>) -> String {
    let raw = match base_url {
        Some(base_url) if !pi_js::trim(base_url).is_empty() => base_url,
        _ => DEFAULT_CODEX_BASE_URL,
    };
    let normalized = raw.trim_end_matches('/');
    if normalized.ends_with("/codex/responses") {
        return normalized.to_owned();
    }
    if normalized.ends_with("/codex") {
        return format!("{normalized}/responses");
    }
    format!("{normalized}/codex/responses")
}

fn resolve_codex_websocket_url(base_url: Option<&str>) -> String {
    let resolved = resolve_codex_url(base_url);
    let Ok(url) = url::Url::parse(&resolved) else {
        return resolved;
    };
    let scheme = match url.scheme() {
        "https" => "wss",
        "http" => "ws",
        other => other,
    };
    // `url.toString()` with the scheme replaced; both schemes are special, so the rest serializes the same.
    format!("{scheme}{}", &url.as_str()[url.scheme().len()..])
}

// ============================================================================
// Response Processing
// ============================================================================

/// The `processResponsesStream` options both transports pass.
fn codex_stream_options(
    model: &Model,
    grammar_tool_input_properties: &IndexMap<String, String>,
    options: Option<&OpenAICodexResponsesOptions>,
) -> OpenAIResponsesStreamOptions {
    let model_id = model.id.clone();
    let resolve_service_tier: ResolveServiceTier = Arc::new(resolve_codex_service_tier);
    let apply_pricing: ApplyServiceTierPricing = Arc::new(move |usage, service_tier| {
        apply_service_tier_pricing(usage, service_tier, &model_id);
    });
    OpenAIResponsesStreamOptions {
        on_provider_stream_event: None,
        service_tier: options.and_then(|options| options.service_tier.clone()),
        grammar_tool_input_properties: Some(grammar_tool_input_properties.clone()),
        resolve_service_tier: Some(resolve_service_tier),
        apply_service_tier_pricing: Some(apply_pricing),
        source_writes: Some(codex_source_writes()),
    }
}

/// `mapCodexEvents`' write: `output.endTurn = response.end_turn` as it yields a completion.
fn codex_source_writes() -> SourceWrites {
    Arc::new(|output, event| {
        if event.get("type").and_then(Value::as_str) != Some("response.completed") {
            return;
        }
        if let Some(end_turn) = event
            .get("response")
            .and_then(|response| response.get("end_turn"))
            .and_then(Value::as_bool)
        {
            output.end_turn = Some(end_turn);
            output.json.set_key("endTurn");
        }
    })
}

async fn process_stream(
    response: reqwest::Response,
    output: &mut AssistantMessage,
    stream: &AssistantMessageEventStream,
    model: &Model,
    grammar_tool_input_properties: &IndexMap<String, String>,
    options: Option<&OpenAICodexResponsesOptions>,
) -> Result<(), ProviderError> {
    let stream_options = codex_stream_options(model, grammar_tool_input_properties, options);
    process_responses_stream(
        map_codex_events(
            parse_sse(response, options.and_then(|options| options.signal.clone())),
            model,
            options.and_then(|options| options.on_provider_stream_event.clone()),
        ),
        output,
        stream,
        model,
        Some(&stream_options),
    )
    .await
}

fn is_codex_non_transport_error(error: &ProviderError) -> bool {
    matches!(
        codex_error(error),
        Some(CodexError::Api { .. } | CodexError::Protocol { .. })
    )
}

fn is_websocket_connection_limit_reached_error(error: &ProviderError) -> bool {
    matches!(
        codex_error(error),
        Some(CodexError::Api { code: Some(code), .. }) if code == WEBSOCKET_CONNECTION_LIMIT_REACHED_CODE
    )
}

fn is_previous_response_not_found_error(error: &ProviderError) -> bool {
    matches!(
        codex_error(error),
        Some(CodexError::Api { code: Some(code), .. }) if code == PREVIOUS_RESPONSE_NOT_FOUND_CODE
    )
}

struct CodexEventError {
    code: Option<String>,
    message: Option<String>,
}

fn extract_codex_event_error(event: &Value) -> CodexEventError {
    let nested = event.get("error").filter(|error| error.is_object());
    let field = |key: &str| {
        event
            .get(key)
            .and_then(Value::as_str)
            .or_else(|| {
                nested
                    .and_then(|nested| nested.get(key))
                    .and_then(Value::as_str)
            })
            .map(str::to_owned)
    };
    CodexEventError {
        code: field("code"),
        message: field("message"),
    }
}

type EventStream = Pin<Box<dyn Stream<Item = Result<Value, ProviderError>> + Send>>;

fn map_codex_events(
    events: EventStream,
    model: &Model,
    on_provider_stream_event: Option<crate::types::OnProviderStreamEvent>,
) -> EventStream {
    let model = model.clone();
    Box::pin(futures::stream::unfold(Some(events), move |events| {
        let model = model.clone();
        let on_provider_stream_event = on_provider_stream_event.clone();
        async move {
            let mut events = events?;
            loop {
                let event = match events.next().await? {
                    Ok(event) => event,
                    Err(error) => return Some((Err(error), None)),
                };
                // An event nests as deep as `JSON.parse` reads; copied without overflowing the stack.
                if let Some(on_provider_stream_event) = &on_provider_stream_event
                    && let Err(error) = on_provider_stream_event(
                        pi_js::DropDeep(pi_js::depth::clone_value(&event)),
                        &model,
                    )
                    .await
                {
                    return Some((Err(error), None));
                }
                let Some(r#type) = event
                    .get("type")
                    .and_then(Value::as_str)
                    .filter(|r#type| !r#type.is_empty())
                else {
                    pi_js::drop_deep(event);
                    continue;
                };

                if r#type == "error" {
                    let CodexEventError { code, message } = extract_codex_event_error(&event);
                    let text = message
                        .filter(|message| !message.is_empty())
                        .or_else(|| code.clone().filter(|code| !code.is_empty()))
                        .unwrap_or_else(|| pi_js::stringify(&event));
                    let error = CodexError::Api {
                        message: format!("Codex error: {text}"),
                        code,
                        payload: pi_js::DropDeep(event),
                    };
                    return Some((Err(Box::new(error) as ProviderError), None));
                }

                if r#type == "response.failed" {
                    let error = event
                        .get("response")
                        .and_then(|response| response.get("error"));
                    let code = error
                        .and_then(|error| error.get("code"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let message = error
                        .and_then(|error| error.get("message"))
                        .and_then(Value::as_str)
                        .filter(|message| !message.is_empty())
                        .unwrap_or("Codex response failed")
                        .to_owned();
                    let error = CodexError::Api {
                        message,
                        code,
                        payload: pi_js::DropDeep(event),
                    };
                    return Some((Err(Box::new(error) as ProviderError), None));
                }

                if matches!(
                    r#type,
                    "response.done" | "response.completed" | "response.incomplete"
                ) {
                    let mut mapped = event;
                    if let Value::Object(object) = &mut mapped {
                        object.insert("type".to_owned(), json!("response.completed"));
                        if let Some(Value::Object(response)) = object.get_mut("response") {
                            let status = normalize_codex_status(response.get("status"));
                            match status {
                                Some(status) => {
                                    response.insert("status".to_owned(), json!(status));
                                }
                                None => {
                                    response.shift_remove("status");
                                }
                            }
                        }
                    }
                    // The completion ends the stream.
                    return Some((Ok(mapped), None));
                }

                return Some((Ok(event), Some(events)));
            }
        }
    }))
}

fn normalize_codex_status(status: Option<&Value>) -> Option<&'static str> {
    let status = status?.as_str()?;
    CODEX_RESPONSE_STATUSES
        .iter()
        .find(|known| **known == status)
        .copied()
}

// ============================================================================
// SSE Parsing
// ============================================================================

fn parse_sse(response: reqwest::Response, signal: Option<AbortSignal>) -> EventStream {
    struct State {
        body: Pin<Box<dyn Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>,
        sse: SseDecoder,
        pending: std::collections::VecDeque<String>,
        done: bool,
        signal: Option<AbortSignal>,
    }
    let state = State {
        body: Box::pin(response.bytes_stream()),
        sse: SseDecoder::new(),
        pending: std::collections::VecDeque::new(),
        done: false,
        signal,
    };
    Box::pin(futures::stream::unfold(Some(state), |state| async move {
        let mut state = state?;
        loop {
            if let Some(data) = state.pending.pop_front() {
                return Some(match json_parse(&data) {
                    Ok(event) => (Ok(event), Some(state)),
                    Err(cause) => (
                        Err(Box::new(CodexError::Protocol {
                            message: format!("Invalid Codex SSE JSON: {cause}"),
                            payload: pi_js::DropDeep(Value::String(data)),
                        }) as ProviderError),
                        None,
                    ),
                });
            }
            if state.done {
                return None;
            }
            if state.signal.as_ref().is_some_and(AbortSignal::aborted) {
                return Some((Err(Box::new(CodexError::aborted()) as ProviderError), None));
            }
            let chunk = match &state.signal {
                Some(signal) => tokio::select! {
                    chunk = state.body.next() => chunk,
                    () = signal.wait() => {
                        return Some((Err(Box::new(CodexError::aborted()) as ProviderError), None));
                    }
                },
                None => state.body.next().await,
            };
            if state.signal.as_ref().is_some_and(AbortSignal::aborted) {
                return Some((Err(Box::new(CodexError::aborted()) as ProviderError), None));
            }
            let events = match chunk {
                None => {
                    state.done = true;
                    state.sse.end()
                }
                Some(Ok(bytes)) => state.sse.push(&bytes),
                Some(Err(error)) => {
                    let error: ProviderError = Box::new(SdkError::terminated(&error));
                    return Some((Err(error), None));
                }
            };
            for event in events {
                let data = pi_js::trim(&event.data);
                if !data.is_empty() && data != "[DONE]" {
                    state.pending.push_back(data.to_owned());
                }
            }
        }
    }))
}

// ============================================================================
// WebSocket Parsing
// ============================================================================

const OPENAI_BETA_RESPONSES_WEBSOCKETS: &str = "responses_websockets=2026-02-06";
const SESSION_WEBSOCKET_CACHE_TTL_MS: u64 = 5 * 60 * 1000;
// The server closes a socket after 60 minutes, even mid-response, and the in-flight response is lost.
// New requests open a fresh socket after 45 minutes, leaving 15 minutes for long responses.
const SESSION_WEBSOCKET_MAX_AGE_MS: u64 = 45 * 60 * 1000;

/// `WebSocket.readyState` values.
const OPEN: u8 = 1;
const CLOSING: u8 = 2;
const CLOSED: u8 = 3;

/// What a socket reports: the events upstream listens for after `open`.
#[derive(Debug)]
enum SocketEvent {
    Message(SocketData),
    Error(String),
    Close {
        code: Option<u16>,
        reason: String,
        was_clean: bool,
    },
}

#[derive(Debug)]
enum SocketData {
    Text(String),
    Binary(Vec<u8>),
}

/// What a socket is told to do.
enum SocketCommand {
    Send(String),
    Close(u16, String),
}

/// `WebSocketLike`: a connected socket, run by a task that owns the connection.
#[derive(Clone)]
struct WebSocketLike {
    commands: mpsc::UnboundedSender<SocketCommand>,
    events: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<SocketEvent>>>,
    ready_state: Arc<AtomicU8>,
}

impl WebSocketLike {
    fn spawn<S>(socket: tokio_tungstenite::WebSocketStream<S>) -> Self
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let (commands, mut command_receiver) = mpsc::unbounded_channel::<SocketCommand>();
        let (event_sender, events) = mpsc::unbounded_channel();
        let ready_state = Arc::new(AtomicU8::new(OPEN));
        let state = ready_state.clone();
        tokio::spawn(async move {
            let (mut sink, mut source) = socket.split();
            let mut closing = false;
            loop {
                tokio::select! {
                    command = command_receiver.recv(), if !closing => match command {
                        Some(SocketCommand::Send(text)) => {
                            if let Err(error) = sink.send(tungstenite::Message::text(text)).await {
                                let _ = event_sender.send(SocketEvent::Error(error.to_string()));
                            }
                        }
                        Some(SocketCommand::Close(code, reason)) => {
                            closing = true;
                            state.store(CLOSING, Ordering::SeqCst);
                            let _ = sink
                                .send(tungstenite::Message::Close(Some(tungstenite::protocol::CloseFrame {
                                    code: code.into(),
                                    reason: reason.into(),
                                })))
                                .await;
                        }
                        // Every handle is gone: nobody can read or send any more.
                        None => {
                            closing = true;
                            state.store(CLOSING, Ordering::SeqCst);
                            let _ = sink.close().await;
                        }
                    },
                    message = source.next() => match message {
                        Some(Ok(tungstenite::Message::Text(text))) => {
                            let _ = event_sender.send(SocketEvent::Message(SocketData::Text(text.to_string())));
                        }
                        Some(Ok(tungstenite::Message::Binary(bytes))) => {
                            let _ = event_sender.send(SocketEvent::Message(SocketData::Binary(bytes.to_vec())));
                        }
                        Some(Ok(tungstenite::Message::Close(frame))) => {
                            state.store(CLOSED, Ordering::SeqCst);
                            let (code, reason) = frame.map_or((Some(1005), String::new()), |frame| {
                                (Some(u16::from(frame.code)), frame.reason.to_string())
                            });
                            let _ = event_sender.send(SocketEvent::Close { code, reason, was_clean: true });
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(error)) => {
                            state.store(CLOSED, Ordering::SeqCst);
                            let _ = event_sender.send(SocketEvent::Error(error.to_string()));
                            let _ = event_sender.send(SocketEvent::Close {
                                code: Some(1006),
                                reason: String::new(),
                                was_clean: false,
                            });
                            break;
                        }
                        None => {
                            state.store(CLOSED, Ordering::SeqCst);
                            let _ = event_sender.send(SocketEvent::Close {
                                code: Some(1006),
                                reason: String::new(),
                                was_clean: closing,
                            });
                            break;
                        }
                    },
                }
            }
        });
        Self {
            commands,
            events: Arc::new(tokio::sync::Mutex::new(events)),
            ready_state,
        }
    }

    fn send(&self, data: String) {
        let _ = self.commands.send(SocketCommand::Send(data));
    }

    fn close(&self, code: u16, reason: &str) {
        if self
            .ready_state
            .compare_exchange(OPEN, CLOSING, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            let _ = self
                .commands
                .send(SocketCommand::Close(code, reason.to_owned()));
        }
    }
}

#[derive(Clone)]
struct CachedWebSocketContinuationState {
    last_request_body: RequestBody,
    last_response_id: String,
    last_response_items: ResponseInput,
}

struct CachedWebSocketConnection {
    socket: WebSocketLike,
    /// `Date.now()` when the socket connected.
    created_at: f64,
    state: Mutex<CachedWebSocketState>,
}

#[derive(Default)]
struct CachedWebSocketState {
    busy: bool,
    idle_timer: Option<AbortHandle>,
    continuation: Option<CachedWebSocketContinuationState>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenAICodexWebSocketDebugStats {
    pub requests: f64,
    pub connections_created: f64,
    pub connections_reused: f64,
    pub cached_context_requests: f64,
    pub store_true_requests: f64,
    pub full_context_requests: f64,
    pub delta_requests: f64,
    pub last_input_items: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_delta_input_items: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_previous_response_id: Option<String>,
    pub websocket_failures: f64,
    pub sse_fallbacks: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub websocket_fallback_active: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_web_socket_error: Option<String>,
}

type AccountEntries = IndexMap<String, Arc<CachedWebSocketConnection>>;

static WEBSOCKET_SESSION_CACHE: LazyLock<Mutex<HashMap<String, AccountEntries>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static WEBSOCKET_DEBUG_STATS: LazyLock<Mutex<HashMap<String, OpenAICodexWebSocketDebugStats>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static WEBSOCKET_SSE_FALLBACK_SESSIONS: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

fn with_websocket_debug_stats<T>(
    session_id: &str,
    update: impl FnOnce(&mut OpenAICodexWebSocketDebugStats) -> T,
) -> T {
    let mut stats = WEBSOCKET_DEBUG_STATS.lock();
    update(stats.entry(session_id.to_owned()).or_default())
}

pub fn get_open_ai_codex_web_socket_debug_stats(
    session_id: &str,
) -> Option<OpenAICodexWebSocketDebugStats> {
    WEBSOCKET_DEBUG_STATS.lock().get(session_id).cloned()
}

pub fn reset_open_ai_codex_web_socket_debug_stats(session_id: Option<&str>) {
    // Both maps change under both locks, taken in the order the fallback records take them.
    let mut fallback_sessions = WEBSOCKET_SSE_FALLBACK_SESSIONS.lock();
    let mut stats = WEBSOCKET_DEBUG_STATS.lock();
    if let Some(session_id) = session_id.filter(|session_id| !session_id.is_empty()) {
        stats.remove(session_id);
        fallback_sessions.remove(session_id);
        return;
    }
    stats.clear();
    fallback_sessions.clear();
}

pub fn close_open_ai_codex_web_socket_sessions(session_id: Option<&str>) {
    let close_entry = |entry: &CachedWebSocketConnection| {
        if let Some(idle_timer) = entry.state.lock().idle_timer.take() {
            idle_timer.abort();
        }
        close_websocket_silently(&entry.socket, 1000, "debug_close");
    };
    let mut cache = WEBSOCKET_SESSION_CACHE.lock();
    if let Some(session_id) = session_id.filter(|session_id| !session_id.is_empty()) {
        if let Some(entries) = cache.remove(session_id) {
            for entry in entries.values() {
                close_entry(entry);
            }
        }
        return;
    }
    for entries in cache.values() {
        for entry in entries.values() {
            close_entry(entry);
        }
    }
    cache.clear();
}

/// `registerSessionResourceCleanup(closeOpenAICodexWebSocketSessions)` at module load.
fn register_websocket_session_cleanup() {
    static REGISTERED: Once = Once::new();
    REGISTERED.call_once(|| {
        let unregister = register_session_resource_cleanup(Arc::new(|session_id| {
            close_open_ai_codex_web_socket_sessions(session_id);
            Ok(())
        }));
        // The module stays loaded: the cleanup is never unregistered.
        std::mem::forget(unregister);
    });
}

fn is_websocket_sse_fallback_active(session_id: Option<&str>) -> bool {
    session_id
        .filter(|session_id| !session_id.is_empty())
        .is_some_and(|session_id| WEBSOCKET_SSE_FALLBACK_SESSIONS.lock().contains(session_id))
}

fn record_websocket_sse_fallback(session_id: Option<&str>) {
    let Some(session_id) = session_id.filter(|session_id| !session_id.is_empty()) else {
        return;
    };
    // The fallback set stays locked until the stats record what it holds, as upstream reads and writes both in one
    // synchronous step.
    let fallback_sessions = WEBSOCKET_SSE_FALLBACK_SESSIONS.lock();
    let active = fallback_sessions.contains(session_id);
    with_websocket_debug_stats(session_id, |stats| {
        stats.sse_fallbacks += 1.0;
        stats.websocket_fallback_active = Some(active);
    });
}

fn record_websocket_failure(session_id: Option<&str>, error: &(dyn std::error::Error + 'static)) {
    let Some(session_id) = session_id.filter(|session_id| !session_id.is_empty()) else {
        return;
    };
    let message = format_thrown_value(error);
    let mut fallback_sessions = WEBSOCKET_SSE_FALLBACK_SESSIONS.lock();
    fallback_sessions.insert(session_id.to_owned());
    with_websocket_debug_stats(session_id, |stats| {
        stats.websocket_failures += 1.0;
        stats.last_web_socket_error = Some(message);
        stats.websocket_fallback_active = Some(true);
    });
}

fn is_websocket_reusable(socket: &WebSocketLike) -> bool {
    socket.ready_state.load(Ordering::SeqCst) == OPEN
}

fn is_websocket_session_expired(entry: &CachedWebSocketConnection) -> bool {
    now_ms() - entry.created_at >= SESSION_WEBSOCKET_MAX_AGE_MS as f64
}

fn close_websocket_silently(socket: &WebSocketLike, code: u16, reason: &str) {
    socket.close(code, reason);
}

/// Removes `entry` from the locked cache when it is still the session's entry for the account.
fn remove_cached_entry(
    cache: &mut HashMap<String, AccountEntries>,
    session_id: &str,
    account_id: &str,
    entry: &Arc<CachedWebSocketConnection>,
) {
    let Some(account_entries) = cache.get_mut(session_id) else {
        return;
    };
    if account_entries
        .get(account_id)
        .is_some_and(|current| Arc::ptr_eq(current, entry))
    {
        account_entries.shift_remove(account_id);
    }
    if account_entries.is_empty() {
        cache.remove(session_id);
    }
}

/// `state` is `entry`'s state, locked by the caller while it holds the cache lock.
fn schedule_session_websocket_expiry(
    session_id: &str,
    account_id: &str,
    entry: &Arc<CachedWebSocketConnection>,
    state: &mut CachedWebSocketState,
) {
    if let Some(idle_timer) = state.idle_timer.take() {
        idle_timer.abort();
    }
    let session_id = session_id.to_owned();
    let account_id = account_id.to_owned();
    let timer_entry = entry.clone();
    let timer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(SESSION_WEBSOCKET_CACHE_TTL_MS)).await;
        expire_idle_websocket(&session_id, &account_id, &timer_entry, tokio::task::id());
    });
    state.idle_timer = Some(timer.abort_handle());
}

/// The callback of the idle timer `timer`. `clearTimeout` keeps upstream's callback from ever running, but a task
/// aborted after its sleep ended still runs. Under the cache lock, the timer acts only while it is still the entry's
/// timer, so a request that took the entry, or released it again with a new timer, keeps its socket.
fn expire_idle_websocket(
    session_id: &str,
    account_id: &str,
    entry: &Arc<CachedWebSocketConnection>,
    timer: tokio::task::Id,
) {
    let mut cache = WEBSOCKET_SESSION_CACHE.lock();
    {
        let mut state = entry.state.lock();
        let current = state
            .idle_timer
            .as_ref()
            .is_some_and(|idle_timer| idle_timer.id() == timer);
        if !current || state.busy {
            return;
        }
        state.idle_timer = None;
    }
    close_websocket_silently(&entry.socket, 1000, "idle_timeout");
    remove_cached_entry(&mut cache, session_id, account_id, entry);
}

async fn connect_websocket(
    url: &str,
    headers: &HeaderMap,
    signal: Option<&AbortSignal>,
    connect_timeout_ms: Option<f64>,
) -> Result<WebSocketLike, ProviderError> {
    use tungstenite::client::IntoClientRequest;

    let connect_timeout_ms = connect_timeout_ms.unwrap_or(DEFAULT_WEBSOCKET_CONNECT_TIMEOUT_MS);
    let ws_headers = headers_to_record(headers);

    let mut request = url
        .into_client_request()
        .map_err(|error| Box::new(CodexError::error(error.to_string())) as ProviderError)?;
    for (name, value) in &ws_headers {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            request.headers_mut().insert(name, value);
        }
    }

    if signal.is_some_and(AbortSignal::aborted) {
        return Err(Box::new(CodexError::aborted()));
    }
    let timeout = async {
        if connect_timeout_ms > 0.0 {
            tokio::time::sleep(Duration::from_millis(connect_timeout_ms as u64)).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let aborted = async {
        match signal {
            Some(signal) => signal.wait().await,
            None => std::future::pending().await,
        }
    };
    let connect = async {
        #[cfg(feature = "test-hooks")]
        if let Some(connector) = crate::types::global_web_socket() {
            let stream = connector(url);
            return tokio_tungstenite::client_async(request, stream)
                .await
                .map(|(socket, _response)| WebSocketLike::spawn(socket));
        }
        tokio_tungstenite::connect_async(request)
            .await
            .map(|(socket, _response)| WebSocketLike::spawn(socket))
    };
    tokio::select! {
        connected = connect => connected.map_err(|error| Box::new(extract_connect_error(&error)) as ProviderError),
        () = timeout => Err(Box::new(CodexError::error(format!(
            "WebSocket connect timeout after {}ms",
            pi_js::number_to_string(connect_timeout_ms)
        )))),
        () = aborted => Err(Box::new(CodexError::aborted())),
    }
}

/// The error a failed handshake reports, as undici's `WebSocket` fires it.
fn extract_connect_error(error: &tungstenite::Error) -> CodexError {
    match error {
        tungstenite::Error::Http(_) | tungstenite::Error::Io(_) | tungstenite::Error::Tls(_) => {
            CodexError::error("Received network error or non-101 status code.")
        }
        other => extract_websocket_error(&other.to_string()),
    }
}

/// What [`acquire_websocket`] hands out.
struct AcquiredWebSocket {
    socket: WebSocketLike,
    entry: Option<Arc<CachedWebSocketConnection>>,
    reused: bool,
    release: Release,
}

/// `release({ keep })` of an acquired socket.
enum Release {
    /// Close the socket.
    Close(WebSocketLike),
    /// Keep the cached entry for the next request when `keep` and the socket is open; otherwise close and drop it.
    Cached {
        session_id: String,
        account_id: String,
        entry: Arc<CachedWebSocketConnection>,
        /// The entry was created for this request, so a closed one also cancels its idle timer.
        created: bool,
    },
}

impl Release {
    fn release(self, keep: bool) {
        match self {
            Self::Close(socket) => close_websocket_silently(&socket, 1000, "done"),
            Self::Cached {
                session_id,
                account_id,
                entry,
                created,
            } => {
                // The cache and the entry change under the cache lock, as upstream changes them in one synchronous
                // step.
                let mut cache = WEBSOCKET_SESSION_CACHE.lock();
                if !keep || !is_websocket_reusable(&entry.socket) {
                    close_websocket_silently(&entry.socket, 1000, "done");
                    if created && let Some(idle_timer) = entry.state.lock().idle_timer.take() {
                        idle_timer.abort();
                    }
                    remove_cached_entry(&mut cache, &session_id, &account_id, &entry);
                    return;
                }
                let mut state = entry.state.lock();
                state.busy = false;
                schedule_session_websocket_expiry(&session_id, &account_id, &entry, &mut state);
            }
        }
    }
}

async fn acquire_websocket(
    url: &str,
    headers: &HeaderMap,
    session_id: Option<&str>,
    account_id: &str,
    signal: Option<&AbortSignal>,
    connect_timeout_ms: Option<f64>,
) -> Result<AcquiredWebSocket, ProviderError> {
    let Some(session_id) = session_id.filter(|session_id| !session_id.is_empty()) else {
        let socket = connect_websocket(url, headers, signal, connect_timeout_ms).await?;
        return Ok(AcquiredWebSocket {
            release: Release::Close(socket.clone()),
            socket,
            entry: None,
            reused: false,
        });
    };

    // Upstream checks and takes the cached socket in one synchronous step. The cache lock is held from the lookup
    // until the entry is marked busy or dropped, so two requests can't both take the same socket.
    let cached_busy = {
        let mut cache = WEBSOCKET_SESSION_CACHE.lock();
        let cached = cache
            .get(session_id)
            .and_then(|entries| entries.get(account_id))
            .cloned();
        match cached {
            None => false,
            Some(cached) => {
                let mut state = cached.state.lock();
                if let Some(idle_timer) = state.idle_timer.take() {
                    idle_timer.abort();
                }
                let busy = state.busy;
                if !busy && is_websocket_session_expired(&cached) {
                    drop(state);
                    close_websocket_silently(&cached.socket, 1000, "connection_age_limit");
                    remove_cached_entry(&mut cache, session_id, account_id, &cached);
                } else if !busy && is_websocket_reusable(&cached.socket) {
                    state.busy = true;
                    drop(state);
                    return Ok(AcquiredWebSocket {
                        socket: cached.socket.clone(),
                        entry: Some(cached.clone()),
                        reused: true,
                        release: Release::Cached {
                            session_id: session_id.to_owned(),
                            account_id: account_id.to_owned(),
                            entry: cached,
                            created: false,
                        },
                    });
                } else {
                    drop(state);
                }
                if !busy && !is_websocket_reusable(&cached.socket) {
                    close_websocket_silently(&cached.socket, 1000, "done");
                    remove_cached_entry(&mut cache, session_id, account_id, &cached);
                }
                busy
            }
        }
    };
    if cached_busy {
        let socket = connect_websocket(url, headers, signal, connect_timeout_ms).await?;
        return Ok(AcquiredWebSocket {
            release: Release::Close(socket.clone()),
            socket,
            entry: None,
            reused: false,
        });
    }

    let socket = connect_websocket(url, headers, signal, connect_timeout_ms).await?;
    let entry = Arc::new(CachedWebSocketConnection {
        socket: socket.clone(),
        created_at: now_ms(),
        state: Mutex::new(CachedWebSocketState {
            busy: true,
            ..CachedWebSocketState::default()
        }),
    });
    WEBSOCKET_SESSION_CACHE
        .lock()
        .entry(session_id.to_owned())
        .or_default()
        .insert(account_id.to_owned(), entry.clone());
    Ok(AcquiredWebSocket {
        socket,
        entry: Some(entry.clone()),
        reused: false,
        release: Release::Cached {
            session_id: session_id.to_owned(),
            account_id: account_id.to_owned(),
            entry,
            created: true,
        },
    })
}

/// `extractWebSocketError` of an error event with this message.
fn extract_websocket_error(message: &str) -> CodexError {
    if message.is_empty() {
        CodexError::error("WebSocket error")
    } else {
        CodexError::error(message)
    }
}

fn extract_websocket_close_error(code: Option<u16>, reason: &str, was_clean: bool) -> CodexError {
    let code_text = code.map_or_else(String::new, |code| format!(" {code}"));
    let mut reason_text = if reason.is_empty() {
        String::new()
    } else {
        format!(" {reason}")
    };
    if reason_text.is_empty() && code == Some(WEBSOCKET_MESSAGE_TOO_BIG_CLOSE_CODE) {
        reason_text = " message too big".to_owned();
    }
    CodexError::WebSocketClose {
        message: pi_js::trim(&format!("WebSocket closed{code_text}{reason_text}")).to_owned(),
        code,
        reason: (!reason.is_empty()).then(|| reason.to_owned()),
        was_clean: Some(was_clean),
    }
}

fn decode_websocket_data(data: SocketData) -> String {
    match data {
        SocketData::Text(text) => text,
        SocketData::Binary(bytes) => pi_js::TextDecoder::default().decode(&bytes, false),
    }
}

fn parse_websocket(
    socket: &WebSocketLike,
    signal: Option<AbortSignal>,
    idle_timeout_ms: Option<f64>,
) -> EventStream {
    struct State {
        socket: WebSocketLike,
        events: Option<tokio::sync::OwnedMutexGuard<mpsc::UnboundedReceiver<SocketEvent>>>,
        signal: Option<AbortSignal>,
        idle_timeout_ms: Option<f64>,
        saw_completion: bool,
    }
    let state = State {
        socket: socket.clone(),
        events: None,
        signal,
        idle_timeout_ms,
        saw_completion: false,
    };
    let fail = |error: CodexError| Some((Err(Box::new(error) as ProviderError), None));
    Box::pin(futures::stream::unfold(
        Some(state),
        move |state| async move {
            let mut state = state?;
            if state.events.is_none() {
                state.events = Some(state.socket.events.clone().lock_owned().await);
            }
            loop {
                if state.signal.as_ref().is_some_and(AbortSignal::aborted) {
                    return fail(CodexError::aborted());
                }
                let idle = async {
                    match state.idle_timeout_ms {
                        Some(ms) if ms > 0.0 => {
                            tokio::time::sleep(Duration::from_millis(ms as u64)).await;
                        }
                        _ => std::future::pending().await,
                    }
                };
                let aborted = async {
                    match &state.signal {
                        Some(signal) => signal.wait().await,
                        None => std::future::pending().await,
                    }
                };
                let events = state.events.as_mut().expect("the receiver is locked");
                let event = tokio::select! {
                    event = events.recv() => event,
                    () = aborted => return fail(CodexError::aborted()),
                    () = idle => {
                        close_websocket_silently(&state.socket, 1000, "idle_timeout");
                        return fail(CodexError::error(format!(
                            "WebSocket idle timeout after {}ms",
                            pi_js::number_to_string(state.idle_timeout_ms.unwrap_or_default())
                        )));
                    }
                };
                match event {
                    Some(SocketEvent::Message(data)) => {
                        let text = decode_websocket_data(data);
                        if text.is_empty() {
                            continue;
                        }
                        let parsed = match json_parse(&text) {
                            Ok(parsed) => parsed,
                            Err(cause) => {
                                return fail(CodexError::Protocol {
                                    message: format!("Invalid Codex WebSocket JSON: {cause}"),
                                    payload: pi_js::DropDeep(Value::String(text)),
                                });
                            }
                        };
                        let r#type = parsed.get("type").and_then(Value::as_str).unwrap_or("");
                        if matches!(
                            r#type,
                            "response.completed" | "response.done" | "response.incomplete"
                        ) {
                            state.saw_completion = true;
                            // The completion ends the stream.
                            return Some((Ok(parsed), None));
                        }
                        return Some((Ok(parsed), Some(state)));
                    }
                    Some(SocketEvent::Error(message)) => {
                        return fail(extract_websocket_error(&message));
                    }
                    Some(SocketEvent::Close {
                        code,
                        reason,
                        was_clean,
                    }) => {
                        return fail(extract_websocket_close_error(code, &reason, was_clean));
                    }
                    None => {
                        return fail(CodexError::error(
                            "WebSocket stream closed before response.completed",
                        ));
                    }
                }
            }
        },
    ))
}

// max_output_tokens only limits the new response: the clamp to the context window changes it as the input grows,
// and OpenAI applies a changed limit to a continued response (#12444).
fn request_body_without_input(body: &RequestBody) -> RequestBody {
    let mut rest = body.as_object().cloned().unwrap_or_default();
    rest.shift_remove("input");
    rest.shift_remove("previous_response_id");
    rest.shift_remove("max_output_tokens");
    Value::Object(rest)
}

fn response_inputs_equal(a: &[Value], b: &[Value]) -> bool {
    pi_js::stringify(&Value::Array(a.to_vec())) == pi_js::stringify(&Value::Array(b.to_vec()))
}

fn request_bodies_match_except_input(a: &RequestBody, b: &RequestBody) -> bool {
    pi_js::stringify(&request_body_without_input(a))
        == pi_js::stringify(&request_body_without_input(b))
}

fn body_input(body: &RequestBody) -> &[Value] {
    body.get("input")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

fn get_cached_websocket_input_delta(
    body: &RequestBody,
    continuation: &CachedWebSocketContinuationState,
) -> Option<ResponseInput> {
    if !request_bodies_match_except_input(body, &continuation.last_request_body) {
        return None;
    }

    let current_input = body_input(body);
    let mut baseline = body_input(&continuation.last_request_body).to_vec();
    baseline.extend(continuation.last_response_items.iter().cloned());
    if current_input.len() < baseline.len() {
        return None;
    }

    let prefix = &current_input[..baseline.len()];
    if !response_inputs_equal(prefix, &baseline) {
        return None;
    }

    Some(current_input[baseline.len()..].to_vec())
}

fn build_cached_websocket_request_body(
    entry: &CachedWebSocketConnection,
    body: &RequestBody,
) -> RequestBody {
    let mut state = entry.state.lock();
    let Some(continuation) = &state.continuation else {
        return body.clone();
    };

    let delta = get_cached_websocket_input_delta(body, continuation);
    let (Some(delta), false) = (delta, continuation.last_response_id.is_empty()) else {
        state.continuation = None;
        return body.clone();
    };

    let mut next = body.as_object().cloned().unwrap_or_default();
    next.insert(
        "previous_response_id".to_owned(),
        Value::String(continuation.last_response_id.clone()),
    );
    next.insert("input".to_owned(), Value::Array(delta));
    Value::Object(next)
}

/// `onStart` of `processWebSocketStream`.
type OnStart = Box<dyn FnOnce() + Send>;

/// `startWebSocketOutputOnFirstEvent`.
fn start_websocket_output_on_first_event(events: EventStream, on_start: OnStart) -> EventStream {
    let mut on_start = Some(on_start);
    Box::pin(events.inspect(move |event| {
        // A failed source throws before it yields an event.
        if event.is_ok()
            && let Some(on_start) = on_start.take()
        {
            on_start();
        }
    }))
}

#[allow(clippy::too_many_arguments)]
async fn process_websocket_stream(
    url: &str,
    body: &RequestBody,
    headers: &HeaderMap,
    output: &mut AssistantMessage,
    stream: &AssistantMessageEventStream,
    model: &Model,
    on_start: OnStart,
    idle_timeout_ms: Option<f64>,
    websocket_connect_timeout_ms: Option<f64>,
    cache_session_id: Option<&str>,
    account_id: &str,
    grammar_tool_input_properties: &IndexMap<String, String>,
    options: Option<&OpenAICodexResponsesOptions>,
) -> Result<(), ProviderError> {
    let signal = options.and_then(|options| options.signal.clone());
    let AcquiredWebSocket {
        socket,
        entry,
        reused,
        release,
    } = acquire_websocket(
        url,
        headers,
        cache_session_id,
        account_id,
        signal.as_ref(),
        websocket_connect_timeout_ms,
    )
    .await?;
    let mut keep_connection = true;
    let transport = options.and_then(|options| options.transport);
    let use_cached_context = matches!(
        transport,
        Some(Transport::WebsocketCached | Transport::Auto)
    );
    // ChatGPT Codex Responses rejects `store: true` ("Store must be set to false").
    // WebSocket continuation still works via connection-scoped previous_response_id state.
    let full_body = body;
    let request_body = match &entry {
        Some(entry) if use_cached_context => build_cached_websocket_request_body(entry, full_body),
        _ => full_body.clone(),
    };
    if let Some(cache_session_id) = cache_session_id.filter(|session_id| !session_id.is_empty()) {
        with_websocket_debug_stats(cache_session_id, |stats| {
            stats.requests += 1.0;
            if reused {
                stats.connections_reused += 1.0;
            } else {
                stats.connections_created += 1.0;
            }
            if use_cached_context {
                stats.cached_context_requests += 1.0;
            }
            if request_body.get("store") == Some(&Value::Bool(true)) {
                stats.store_true_requests += 1.0;
            }
            let input_items = body_input(&request_body).len() as f64;
            stats.last_input_items = input_items;
            match request_body
                .get("previous_response_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            {
                Some(previous_response_id) => {
                    stats.delta_requests += 1.0;
                    stats.last_delta_input_items = Some(input_items);
                    stats.last_previous_response_id = Some(previous_response_id.to_owned());
                }
                None => {
                    stats.full_context_requests += 1.0;
                    stats.last_delta_input_items = None;
                    stats.last_previous_response_id = None;
                }
            }
        });
    }
    let result: Result<(), ProviderError> = async {
        // Events a socket fired while no request listened are dropped, as JavaScript drops events without a
        // listener.
        if let Ok(mut events) = socket.events.try_lock() {
            while events.try_recv().is_ok() {}
        }
        let mut message = Map::new();
        message.insert("type".to_owned(), json!("response.create"));
        if let Value::Object(request_body) = &request_body {
            for (key, value) in request_body {
                message.insert(key.clone(), value.clone());
            }
        }
        socket.send(pi_js::stringify(&Value::Object(message)));
        let stream_options = codex_stream_options(model, grammar_tool_input_properties, options);
        process_responses_stream(
            start_websocket_output_on_first_event(
                map_codex_events(
                    parse_websocket(&socket, signal.clone(), idle_timeout_ms),
                    model,
                    options.and_then(|options| options.on_provider_stream_event.clone()),
                ),
                on_start,
            ),
            output,
            stream,
            model,
            Some(&stream_options),
        )
        .await?;
        if signal.as_ref().is_some_and(AbortSignal::aborted) {
            keep_connection = false;
        } else if let (true, Some(entry), Some(response_id)) = (
            use_cached_context,
            &entry,
            output.response_id.clone().filter(|id| !id.is_empty()),
        ) {
            let response_items = convert_responses_messages(
                model,
                &normalize_context(&Context {
                    messages: vec![Message::Assistant(output.clone())],
                    ..Context::default()
                }),
                &codex_tool_call_providers(),
                Some(&ConvertResponsesMessagesOptions {
                    grammar_tool_input_properties: Some(grammar_tool_input_properties.clone()),
                    ..ConvertResponsesMessagesOptions::default()
                }),
            )?
            .into_iter()
            .filter(|item| {
                !matches!(
                    item.get("type").and_then(Value::as_str),
                    Some("function_call_output" | "custom_tool_call_output")
                )
            })
            .collect();
            entry.state.lock().continuation = Some(CachedWebSocketContinuationState {
                last_request_body: full_body.clone(),
                last_response_id: response_id,
                last_response_items: response_items,
            });
        }
        Ok(())
    }
    .await;
    if result.is_err() {
        if let Some(entry) = &entry {
            entry.state.lock().continuation = None;
        }
        keep_connection = false;
    }
    release.release(keep_connection);
    result
}

// ============================================================================
// Error Handling
// ============================================================================

/// What `parseErrorResponse` returns.
struct ErrorResponseInfo {
    message: String,
    friendly_message: Option<String>,
}

fn parse_error_response(raw: &str, status: u16, status_text: &str) -> ErrorResponseInfo {
    let mut message = if !raw.is_empty() {
        raw.to_owned()
    } else if !status_text.is_empty() {
        status_text.to_owned()
    } else {
        "Request failed".to_owned()
    };
    let mut friendly_message = None;

    static USAGE_LIMIT: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)usage_limit_reached|usage_not_included|rate_limit_exceeded")
            .unwrap()
    });
    if let Ok(parsed) = json_parse(raw)
        && let Some(err) = parsed.get("error").filter(|error| truthy(error))
    {
        let text = |key: &str| {
            err.get(key)
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
        };
        let code = text("code").or_else(|| text("type")).unwrap_or("");
        if USAGE_LIMIT.is_match(code) || status == 429 {
            let plan = text("plan_type")
                .map(|plan| format!(" ({} plan)", plan.to_lowercase()))
                .unwrap_or_default();
            let mins = err
                .get("resets_at")
                .and_then(Value::as_f64)
                .filter(|resets_at| *resets_at != 0.0 && !resets_at.is_nan())
                .map(|resets_at| ((resets_at * 1000.0 - now_ms()) / 60000.0).round().max(0.0));
            let when = mins.map_or_else(String::new, |mins| {
                format!(" Try again in ~{} min.", pi_js::number_to_string(mins))
            });
            friendly_message = Some(
                pi_js::trim(&format!(
                    "You have hit your ChatGPT usage limit{plan}.{when}"
                ))
                .to_owned(),
            );
        }
        message = text("message")
            .map(str::to_owned)
            .or_else(|| {
                friendly_message
                    .clone()
                    .filter(|message| !message.is_empty())
            })
            .unwrap_or(message);
    }

    ErrorResponseInfo {
        message,
        friendly_message,
    }
}

/// JavaScript truthiness of a JSON value.
fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0 && !n.is_nan()),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

// ============================================================================
// Auth & Headers
// ============================================================================

fn extract_account_id(token: &str) -> Result<String, CodexError> {
    let failed = || CodexError::error("Failed to extract accountId from token");
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(failed());
    }
    let payload = atob(parts[1]).ok_or_else(failed)?;
    let payload = json_parse(&payload).map_err(|_| failed())?;
    let account_id = payload
        .get(JWT_CLAIM_PATH)
        .and_then(|claim| claim.get("chatgpt_account_id"))
        .filter(|account_id| truthy(account_id))
        .ok_or_else(failed)?;
    Ok(match account_id {
        Value::String(account_id) => account_id.clone(),
        other => pi_js::stringify(other),
    })
}

/// `atob(text)`: forgiving base64, decoded to a string of one character per byte.
fn atob(text: &str) -> Option<String> {
    use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
    const ENGINE: GeneralPurpose = GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    );
    let compact: String = text
        .chars()
        .filter(|char| !matches!(char, '\t' | '\n' | '\u{c}' | '\r' | ' '))
        .collect();
    let bytes = ENGINE.decode(compact).ok()?;
    Some(bytes.into_iter().map(char::from).collect())
}

fn set_header(headers: &mut HeaderMap, name: &str, value: &str) {
    if let (Ok(name), Ok(value)) = (
        HeaderName::from_bytes(name.as_bytes()),
        HeaderValue::from_str(value),
    ) {
        headers.insert(name, value);
    }
}

fn delete_header(headers: &mut HeaderMap, name: &str) {
    if let Ok(name) = HeaderName::from_bytes(name.as_bytes()) {
        headers.remove(name);
    }
}

fn build_base_codex_headers(
    default_headers: &IndexMap<String, String>,
    init_headers: Option<&IndexMap<String, String>>,
    additional_headers: Option<&ProviderHeaders>,
    account_id: &str,
    token: &str,
) -> HeaderMap {
    // Defaults first so model and caller headers can override them, matching the other providers.
    let mut headers = HeaderMap::new();
    for (key, value) in default_headers {
        set_header(&mut headers, key, value);
    }
    for (key, value) in init_headers.into_iter().flatten() {
        set_header(&mut headers, key, value);
    }
    for (key, value) in additional_headers.into_iter().flatten() {
        match value {
            None => delete_header(&mut headers, key),
            Some(value) => set_header(&mut headers, key, value),
        }
    }
    set_header(&mut headers, "Authorization", &format!("Bearer {token}"));
    set_header(&mut headers, "chatgpt-account-id", account_id);
    headers
}

fn build_sse_headers(
    default_headers: &IndexMap<String, String>,
    init_headers: Option<&IndexMap<String, String>>,
    additional_headers: Option<&ProviderHeaders>,
    account_id: &str,
    token: &str,
    session_id: Option<&str>,
) -> HeaderMap {
    let mut headers = build_base_codex_headers(
        default_headers,
        init_headers,
        additional_headers,
        account_id,
        token,
    );
    set_header(&mut headers, "OpenAI-Beta", "responses=experimental");
    set_header(&mut headers, "accept", "text/event-stream");
    set_header(&mut headers, "content-type", "application/json");

    if let Some(session_id) = session_id.filter(|session_id| !session_id.is_empty()) {
        set_header(&mut headers, "session-id", session_id);
        set_header(&mut headers, "x-client-request-id", session_id);
    }

    headers
}

fn build_websocket_headers(
    default_headers: &IndexMap<String, String>,
    init_headers: Option<&IndexMap<String, String>>,
    additional_headers: Option<&ProviderHeaders>,
    account_id: &str,
    token: &str,
    request_id: &str,
) -> HeaderMap {
    let mut headers = build_base_codex_headers(
        default_headers,
        init_headers,
        additional_headers,
        account_id,
        token,
    );
    delete_header(&mut headers, "accept");
    delete_header(&mut headers, "content-type");
    delete_header(&mut headers, "OpenAI-Beta");
    delete_header(&mut headers, "openai-beta");
    set_header(
        &mut headers,
        "OpenAI-Beta",
        OPENAI_BETA_RESPONSES_WEBSOCKETS,
    );
    set_header(&mut headers, "x-client-request-id", request_id);
    set_header(&mut headers, "session-id", request_id);
    headers
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{AssistantContent, Context};
    use pi_js::AbortController;

    /// Default options with the changes `set` makes.
    fn options_with(
        set: impl FnOnce(&mut OpenAICodexResponsesOptions),
    ) -> OpenAICodexResponsesOptions {
        let mut options = OpenAICodexResponsesOptions::default();
        set(&mut options);
        options
    }

    fn mock_token() -> String {
        let payload = base64::engine::general_purpose::STANDARD.encode(
            pi_js::stringify(&json!({ JWT_CLAIM_PATH: { "chatgpt_account_id": "acc_test" } }))
                .as_bytes(),
        );
        format!("aaa.{payload}.bbb")
    }

    fn model_json() -> Value {
        json!({
            "id": "gpt-5.5", "name": "GPT-5.5", "api": "openai-codex-responses", "provider": "openai-codex",
            "baseUrl": "https://chatgpt.com/backend-api", "reasoning": true, "input": ["text", "image"],
            "cost": { "input": 1.25, "output": 10, "cacheRead": 0.125, "cacheWrite": 0 },
            "contextWindow": 272000, "maxTokens": 128000,
        })
    }

    fn context_json() -> Value {
        json!({
            "systemPrompt": "Be brief.",
            "messages": [{ "role": "user", "content": "Hi", "timestamp": 1 }],
            "tools": [{
                "name": "read", "description": "Read a file",
                "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] },
            }],
        })
    }

    fn sse(events: &[Value]) -> String {
        events
            .iter()
            .map(|event| format!("data: {}\n\n", pi_js::stringify(event)))
            .collect()
    }

    fn usage() -> Value {
        json!({
            "input_tokens": 1000, "input_tokens_details": { "cached_tokens": 400 }, "output_tokens": 50,
            "output_tokens_details": { "reasoning_tokens": 20 }, "total_tokens": 1050,
        })
    }

    fn text_events() -> Vec<Value> {
        vec![
            json!({ "type": "response.created", "response": { "id": "resp_1" } }),
            json!({ "type": "response.output_item.added", "output_index": 0,
                "item": { "type": "message", "id": "msg_1", "role": "assistant", "content": [] } }),
            json!({ "type": "response.output_text.delta", "output_index": 0, "delta": "Hel" }),
            json!({ "type": "response.output_text.delta", "output_index": 0, "delta": "lo" }),
            json!({ "type": "response.output_item.done", "output_index": 0,
                "item": { "type": "message", "id": "msg_1", "role": "assistant",
                    "content": [{ "type": "output_text", "text": "Hello" }], "phase": "final_answer" } }),
            json!({ "type": "response.completed", "response": { "id": "resp_1", "status": "completed",
                "end_turn": true, "service_tier": "default", "usage": usage() } }),
        ]
    }

    fn tool_events() -> Vec<Value> {
        vec![
            json!({ "type": "response.created", "response": { "id": "resp_2" } }),
            json!({ "type": "response.output_item.added", "output_index": 0,
                "item": { "type": "reasoning", "id": "rs_1", "summary": [] } }),
            json!({ "type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "Think" }),
            json!({ "type": "response.output_item.done", "output_index": 0,
                "item": { "type": "reasoning", "id": "rs_1", "summary": [{ "type": "summary_text", "text": "Think" }],
                    "encrypted_content": "enc" } }),
            json!({ "type": "response.output_item.added", "output_index": 1,
                "item": { "type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "read", "arguments": "" } }),
            json!({ "type": "response.function_call_arguments.delta", "output_index": 1, "delta": "{\"pa" }),
            json!({ "type": "response.function_call_arguments.delta", "output_index": 1, "delta": "th\":\"a.txt\"}" }),
            json!({ "type": "response.output_item.done", "output_index": 1,
                "item": { "type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "read",
                    "arguments": "{\"path\":\"a.txt\"}" } }),
            json!({ "type": "response.done", "response": { "id": "resp_2", "status": "completed", "usage": usage() } }),
        ]
    }

    /// The cases the SSE transport runs against upstream's dist. Each has a response (`body` and `status`) and
    /// options; `abort` aborts the request before it starts (`before`) or on the first event of a type.
    fn sse_cases() -> Vec<(&'static str, Value)> {
        let created = json!({ "type": "response.created", "response": { "id": "resp_x" } });
        let file = json!({ "type": "file", "file": "x.csv", "name": "x.csv", "mimeType": "text/csv", "size": 1, "number": 1 });
        vec![
            (
                "text",
                json!({ "body": sse(&text_events()), "options": {
                "sessionId": "sess-1", "reasoningEffort": "high", "textVerbosity": "medium", "serviceTier": "priority",
                "maxTokens": 8, "temperature": 0.5 } }),
            ),
            (
                "tool_calls",
                json!({ "body": sse(&tool_events()), "options": { "cacheRetention": "none", "sessionId": "s" } }),
            ),
            (
                "failed_response",
                json!({ "body": sse(&[created.clone(), json!({ "type": "response.failed",
                "response": { "status": "failed", "error": { "code": "server_error", "message": "Boom" } } })]), "options": {} }),
            ),
            (
                "error_event",
                json!({ "body": sse(&[created.clone(), json!({ "type": "error", "code": "rate_limit", "message": "" })]), "options": {} }),
            ),
            (
                "usage_limit",
                json!({ "status": 429, "body": "{\"error\":{\"code\":\"usage_limit_reached\",\"plan_type\":\"PLUS\",\"message\":\"\"}}", "options": {} }),
            ),
            (
                "server_error",
                json!({ "status": 500, "body": "upstream exploded", "options": {} }),
            ),
            // `new Response("", { status })` has the status text `""`, so the message is "Request failed".
            (
                "empty_error_body",
                json!({ "status": 400, "body": "", "options": {} }),
            ),
            // An event whose type is the empty string is skipped like one without a type.
            (
                "empty_event_type",
                json!({ "body": sse(&[&[json!({ "type": "" })][..], &text_events()].concat()), "options": {} }),
            ),
            (
                "aborted_before_start",
                json!({ "body": sse(&text_events()), "abort": "before", "options": {} }),
            ),
            (
                "aborted_mid_stream",
                json!({ "body": sse(&text_events()), "abort": "response.output_text.delta", "options": {} }),
            ),
            (
                "max_output_tokens",
                json!({ "body": sse(&[created.clone(), json!({ "type": "response.incomplete",
                "response": { "status": "incomplete", "incomplete_details": { "reason": "max_output_tokens" } } })]), "options": {} }),
            ),
            (
                "content_filter",
                json!({ "body": sse(&[created.clone(), json!({ "type": "response.incomplete",
                "response": { "status": "incomplete", "incomplete_details": { "reason": "content_filter" } } })]), "options": {} }),
            ),
            (
                "unknown_status",
                json!({ "body": sse(&[json!({ "type": "response.completed", "response": { "status": "paused" } })]), "options": {} }),
            ),
            (
                "no_completion",
                json!({ "body": sse(std::slice::from_ref(&created)), "options": {} }),
            ),
            (
                "invalid_json",
                json!({ "body": "data: {nope\n\n", "options": {} }),
            ),
            ("no_stop_reason", json!({ "body": "", "options": {} })),
            (
                "file_block",
                json!({ "body": sse(&text_events()), "options": {}, "context": {
                "messages": [
                    { "role": "user", "content": [{ "type": "text", "text": "see" }, file], "timestamp": 1 },
                ] } }),
            ),
            (
                "mid_convo_effort",
                json!({ "body": sse(&text_events()), "options": { "reasoningEffort": "none" },
                "model": { "compat": { "supportsMidConvoEffort": true }, "thinkingLevelMap": { "off": "minimal" } } }),
            ),
        ]
    }

    fn case_model(case: &Value) -> Value {
        let mut model = model_json();
        if let Some(Value::Object(fields)) = case.get("model") {
            for (key, value) in fields {
                model[key] = value.clone();
            }
        }
        model
    }

    fn case_context(case: &Value) -> Value {
        case.get("context").cloned().unwrap_or_else(context_json)
    }

    /// What upstream at the pin produces for each case: the payload, the request headers (without `user-agent`,
    /// which names the runtime), the event types and the final message as JSON text, with its times set to 0. A case
    /// with `payloadText` gets the payload as its JSON text, or `{threw: message}` when `JSON.stringify` throws, since
    /// the oracle's reply holds no value nested deeper than serde_json reads.
    fn upstream_results(cases: &[(&str, Value)]) -> Vec<Value> {
        let cases: Vec<Value> = cases
            .iter()
            .map(|(_, case)| {
                let mut case = case.clone();
                case["model"] = case_model(&case);
                case["context"] = case_context(&case);
                case
            })
            .collect();
        let script = format!(
            r#"(async () => {{
                const {{ stream }} = await import("@earendil-works/pi-ai/api/openai-codex-responses");
                const {{ normalizeContext }} = await import("@earendil-works/pi-ai/utils/transcript");
                const results = [];
                for (const c of {cases}) {{
                    const controller = new AbortController();
                    let payload;
                    let headers;
                    const options = {{
                        ...c.options,
                        apiKey: {token},
                        transport: "sse",
                        signal: controller.signal,
                        onPayload: (body) => {{
                            if (!c.payloadText) payload = JSON.parse(JSON.stringify(body));
                            else try {{ payload = JSON.stringify(body); }} catch (e) {{ payload = {{ threw: e.message }}; }}
                            return undefined;
                        }},
                        onProviderStreamEvent: (event) => {{ if (event.type === c.abort) controller.abort(); }},
                        fetch: async (url, init) => {{
                            headers = Object.fromEntries(init.headers.entries());
                            delete headers["user-agent"];
                            return new Response(c.body, {{ status: c.status ?? 200 }});
                        }},
                    }};
                    if (c.abort === "before") controller.abort();
                    const s = stream(c.model, normalizeContext(c.context), options);
                    const events = [];
                    for await (const event of s) events.push(event.type);
                    const message = await s.result();
                    message.timestamp = 0;
                    if ("durationMs" in message) message.durationMs = 0;
                    for (const diagnostic of message.diagnostics ?? []) diagnostic.timestamp = 0;
                    results.push({{ payload: payload ?? null, headers: headers ?? null, events, message: JSON.stringify(message) }});
                }}
                return results;
            }})()"#,
            cases = pi_js::stringify(&Value::Array(cases)),
            token = pi_js::stringify(&Value::String(mock_token())),
        );
        let results = pi_oracle::Oracle::shared()
            .call("", "eval", &[Value::String(script)])
            .unwrap();
        results.as_array().unwrap().clone()
    }

    fn codex_options(options: &Value) -> OpenAICodexResponsesOptions {
        let text = |key: &str| options.get(key).and_then(Value::as_str).map(str::to_owned);
        let mut codex = OpenAICodexResponsesOptions {
            reasoning_effort: text("reasoningEffort"),
            reasoning_summary: text("reasoningSummary"),
            service_tier: text("serviceTier"),
            text_verbosity: text("textVerbosity"),
            tool_choice: text("toolChoice"),
            ..OpenAICodexResponsesOptions::default()
        };
        codex.session_id = text("sessionId");
        codex.max_tokens = options.get("maxTokens").and_then(Value::as_f64);
        codex.temperature = options.get("temperature").and_then(Value::as_f64);
        codex.cache_retention = options
            .get("cacheRetention")
            .map(|retention| pi_js::from_value(retention.clone()).unwrap());
        codex
    }

    /// A `fetch` that answers every request with `body` and records the request headers.
    fn fake_fetch(
        status: u16,
        body: String,
        headers: Arc<Mutex<Option<Value>>>,
    ) -> crate::types::FetchFunction {
        Arc::new(move |request: reqwest::Request| {
            let mut record = headers_to_record(request.headers());
            record.shift_remove("user-agent");
            *headers.lock() = Some(serde_json::to_value(record).unwrap());
            let response = http::Response::builder()
                .status(status)
                .body(body.clone())
                .unwrap();
            Box::pin(async move { Ok(reqwest::Response::from(response)) })
        })
    }

    async fn rust_result(case: &Value) -> Value {
        let model: Model = pi_js::from_value(case_model(case)).unwrap();
        let context = normalize_context(&pi_js::from_value(case_context(case)).unwrap());
        let controller = Arc::new(AbortController::new());
        let payload: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
        let headers: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
        let mut options = codex_options(&case["options"]);
        options.api_key = Some(mock_token());
        options.transport = Some(Transport::Sse);
        options.signal = Some(controller.signal().clone());
        let captured = payload.clone();
        options.on_payload = Some(Arc::new(move |body, _model| {
            *captured.lock() = Some(body);
            Box::pin(async { Ok(None) })
        }));
        let abort_on = case.get("abort").and_then(Value::as_str).map(str::to_owned);
        let stop = controller.clone();
        let abort_type = abort_on.clone();
        options.on_provider_stream_event = Some(Arc::new(move |event, _model| {
            if event.get("type").and_then(Value::as_str) == abort_type.as_deref() {
                stop.abort(None);
            }
            Box::pin(async { Ok(()) })
        }));
        options.fetch = Some(fake_fetch(
            case.get("status")
                .and_then(Value::as_u64)
                .map_or(200, |status| status as u16),
            case["body"].as_str().unwrap().to_owned(),
            headers.clone(),
        ));
        if abort_on.as_deref() == Some("before") {
            controller.abort(None);
        }
        let stream = stream_codex(&model, &context, Some(options));
        let mut events = Vec::new();
        let mut iter = stream.iter();
        while let Some(event) = iter.next().await {
            let event = serde_json::to_value(&event).unwrap();
            events.push(event["type"].clone());
        }
        let mut message = stream.result().await;
        message.timestamp = 0.0;
        if message.duration_ms.is_some() {
            message.duration_ms = Some(0.0);
        }
        for diagnostic in message.diagnostics.iter_mut().flatten() {
            diagnostic.timestamp = 0.0;
        }
        let mut result = Map::new();
        result.insert(
            "payload".to_owned(),
            payload.lock().take().unwrap_or(Value::Null),
        );
        result.insert(
            "headers".to_owned(),
            headers.lock().take().unwrap_or(Value::Null),
        );
        result.insert("events".to_owned(), Value::Array(events));
        result.insert(
            "message".to_owned(),
            Value::String(pi_js::to_string(&message).unwrap()),
        );
        Value::Object(result)
    }

    /// SSE data lines nested 1,000 and 100,000 levels deep: in a text delta, in an event without a type, in an event
    /// of an unknown type, and in a line that is no JSON. Upstream's `JSON.parse` reads them all.
    #[tokio::test]
    async fn sse_lines_nested_1_000_and_100_000_levels_deep_stream_as_upstream() {
        for depth in [1_000, 100_000] {
            let deep = format!("{}{}", "[".repeat(depth - 1), "]".repeat(depth - 1));
            let mut lines: Vec<String> = text_events()
                .iter()
                .map(|event| format!("data: {}\n\n", pi_js::stringify(event)))
                .collect();
            lines.insert(
                3,
                format!(
                    "data: {{\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"\",\"deep\":{deep}}}\n\n\
                     data: {{\"deep\":{deep}}}\n\n\
                     data: {{\"type\":\"response.x\",\"deep\":{deep}}}\n\n"
                ),
            );
            let mut malformed = lines.clone();
            malformed.insert(3, format!("data: [{deep}\n\n"));
            // A deep member in every item and response of a tool call stream, which upstream reads past.
            let nested: String = tool_events()
                .into_iter()
                .map(|mut event| {
                    for key in ["item", "response"] {
                        if let Some(object) = event.get_mut(key).and_then(Value::as_object_mut) {
                            object.insert("deep".to_owned(), json!("__DEEP__"));
                        }
                    }
                    format!("data: {}\n\n", pi_js::stringify(&event)).replace("\"__DEEP__\"", &deep)
                })
                .collect();
            let cases = [
                ("deep", json!({ "body": lines.concat(), "options": {} })),
                ("deep_items", json!({ "body": nested, "options": {} })),
                (
                    "deep_malformed",
                    json!({ "body": malformed.concat(), "options": {} }),
                ),
            ];
            let expected = upstream_results(&cases);
            for ((name, case), expected) in cases.iter().zip(expected) {
                let actual = rust_result(case).await;
                assert_eq!(
                    actual["events"], expected["events"],
                    "{depth} {name}: events"
                );
                assert_eq!(
                    actual["message"], expected["message"],
                    "{depth} {name}: message"
                );
            }
        }
    }

    /// An output item of a type upstream does not know and a message part of one, each nested 100,000 levels deep,
    /// around a text message, read on a thread with a 2 MiB stack.
    #[test]
    fn unknown_output_items_and_parts_nested_100_000_levels_deep_stream_as_upstream() {
        let deep = format!("{}{}", "[".repeat(99_999), "]".repeat(99_999));
        let mut events = text_events();
        events.insert(
            1,
            json!({ "type": "response.output_item.added", "output_index": 1,
                "item": { "type": "mystery", "id": "my_1", "payload": "__DEEP__" } }),
        );
        events.insert(
            2,
            json!({ "type": "response.output_item.done", "output_index": 1,
                "item": { "type": "mystery", "id": "my_1", "payload": "__DEEP__" } }),
        );
        for event in &mut events {
            if event["type"] == "response.output_item.done" && event["item"]["type"] == "message" {
                event["item"]["content"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({ "type": "mystery_part", "payload": "__DEEP__" }));
            }
        }
        let body: String = events
            .iter()
            .map(|event| {
                format!("data: {}\n\n", pi_js::stringify(event)).replace("\"__DEEP__\"", &deep)
            })
            .collect();
        let cases = [("deep_unknown", json!({ "body": body, "options": {} }))];
        let expected = upstream_results(&cases);
        let case = cases[0].1.clone();
        let actual = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(rust_result(&case))
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(actual["events"], expected[0]["events"]);
        assert_eq!(actual["message"], expected[0]["message"]);
        assert!(actual["message"].as_str().unwrap().contains("Hello"));
    }

    /// A conversation whose thinking block's signature, the reasoning item replayed as request input, nests 1,000,
    /// 5,000 and 100,000 levels deep, run on a thread with a 2 MiB stack. Upstream's `JSON.parse` reads any of them;
    /// the request body holding the item reaches `onPayload` and then `JSON.stringify`, which throws its RangeError
    /// for the 100,000-level item, so the turn fails with "Maximum call stack size exceeded" before any request.
    ///
    /// Rust refuses an item nested more than `MAX_DEPTH` levels deep when it renders the input, before `onPayload`,
    /// which would get a value deeper than a recursive drop has stack for. The 1,000-level item is sent as upstream
    /// sends it, and the 100,000-level one fails the turn with upstream's events and message. The 5,000-level item
    /// lies between `MAX_DEPTH` and the depth where V8's `JSON.stringify` runs out of stack (6,035 levels with an
    /// empty stack, less with the stack in use), where pi-js's module docs record that Rust refuses what upstream
    /// may still write: upstream sends it, Rust fails the turn as for the 100,000-level one.
    #[test]
    fn reasoning_signatures_nested_1_000_5_000_and_100_000_levels_deep_replay_as_upstream() {
        let cases: Vec<(&str, Value)> = [1_000, 5_000, 100_000]
            .into_iter()
            .map(|depth: usize| {
                // The item is an object holding `depth - 1` arrays nested inside one another.
                let signature = format!(
                    "{{\"type\":\"reasoning\",\"id\":\"rs_1\",\"summary\":[],\"deep\":{}{}}}",
                    "[".repeat(depth - 1),
                    "]".repeat(depth - 1)
                );
                let context = json!({
                    "messages": [
                        { "role": "user", "content": "Hi", "timestamp": 1 },
                        { "role": "assistant", "api": "openai-codex-responses", "provider": "openai-codex",
                            "model": "gpt-5.5",
                            "content": [
                                { "type": "thinking", "thinking": "t", "thinkingSignature": signature },
                                { "type": "text", "text": "ok" },
                            ],
                            "usage": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 } },
                            "stopReason": "stop", "timestamp": 2 },
                        { "role": "user", "content": "again", "timestamp": 3 },
                    ],
                });
                let name = match depth {
                    1_000 => "1_000",
                    5_000 => "5_000",
                    _ => "100_000",
                };
                (
                    name,
                    json!({ "body": sse(&text_events()), "options": {}, "context": context, "payloadText": true }),
                )
            })
            .collect();
        let expected = upstream_results(&cases);
        let rust_cases: Vec<Value> = cases.iter().map(|(_, case)| case.clone()).collect();
        let actual = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rust_cases
                    .iter()
                    .map(|case| {
                        let mut result = runtime.block_on(rust_result(case));
                        // The payload as JSON text, as the upstream case reports it.
                        if let Some(payload) = result.get_mut("payload")
                            && !payload.is_null()
                        {
                            let text = pi_js::stringify(payload);
                            pi_js::drop_deep(std::mem::replace(payload, Value::String(text)));
                        }
                        result
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap()
            .join()
            .unwrap();
        let failed = r#""errorMessage":"Maximum call stack size exceeded""#;
        for ((name, _), (actual, expected)) in cases.iter().zip(actual.iter().zip(&expected)) {
            match *name {
                "1_000" => {
                    for key in ["payload", "headers", "events", "message"] {
                        assert_eq!(actual[key], expected[key], "{name}: {key}");
                    }
                    assert!(
                        actual["payload"]
                            .as_str()
                            .unwrap()
                            .contains(r#""deep":[[["#)
                    );
                    assert!(actual["message"].as_str().unwrap().contains("Hello"));
                }
                "5_000" => {
                    assert_eq!(
                        expected["events"],
                        json!([
                            "start",
                            "text_start",
                            "text_delta",
                            "text_delta",
                            "text_end",
                            "done"
                        ])
                    );
                    assert_eq!(actual["events"], json!(["error"]), "{name}: events");
                    assert!(
                        actual["message"].as_str().unwrap().contains(failed),
                        "{name}: {}",
                        actual["message"]
                    );
                }
                _ => {
                    // Upstream's `onPayload` got the body, whose `JSON.stringify` throws; Rust's was not called.
                    assert_eq!(
                        expected["payload"],
                        json!({ "threw": "Maximum call stack size exceeded" })
                    );
                    assert_eq!(actual["payload"], Value::Null);
                    for key in ["headers", "events", "message"] {
                        assert_eq!(actual[key], expected[key], "{name}: {key}");
                    }
                    assert!(
                        actual["message"].as_str().unwrap().contains(failed),
                        "{name}: {}",
                        actual["message"]
                    );
                }
            }
        }
    }

    /// The payload, request headers, events and final message JSON text equal upstream's for every SSE case: text,
    /// tool calls, API errors, HTTP errors, aborts, incomplete responses, protocol errors and an unknown content block.
    #[tokio::test]
    async fn sse_requests_and_final_messages_match_upstream() {
        let cases = sse_cases();
        let expected = upstream_results(&cases);
        assert_eq!(expected.len(), cases.len());
        for ((name, case), expected) in cases.iter().zip(expected) {
            let actual = rust_result(case).await;
            for key in ["payload", "headers", "events"] {
                assert_eq!(
                    pi_js::stringify(&actual[key]),
                    pi_js::stringify(&expected[key]),
                    "{name}: {key}"
                );
            }
            assert_eq!(
                actual["message"].as_str().unwrap(),
                expected["message"].as_str().unwrap(),
                "{name}: message"
            );
        }
    }

    #[test]
    fn resolves_codex_urls() {
        assert_eq!(
            resolve_codex_url(None),
            "https://chatgpt.com/backend-api/codex/responses"
        );
        assert_eq!(
            resolve_codex_url(Some("  ")),
            "https://chatgpt.com/backend-api/codex/responses"
        );
        assert_eq!(
            resolve_codex_url(Some("https://x.test/codex/")),
            "https://x.test/codex/responses"
        );
        assert_eq!(
            resolve_codex_url(Some("https://x.test/codex/responses//")),
            "https://x.test/codex/responses"
        );
        assert_eq!(
            resolve_codex_websocket_url(Some("https://x.test")),
            "wss://x.test/codex/responses"
        );
        assert_eq!(
            resolve_codex_websocket_url(Some("http://127.0.0.1:9/api")),
            "ws://127.0.0.1:9/api/codex/responses"
        );
    }

    #[test]
    fn extracts_the_account_id() {
        assert_eq!(extract_account_id(&mock_token()).unwrap(), "acc_test");
        for token in ["a.b", "a.!!.c", "a.e30.c"] {
            assert_eq!(
                extract_account_id(token).unwrap_err().to_string(),
                "Failed to extract accountId from token"
            );
        }
    }

    #[test]
    fn classifies_retryable_errors_and_delays() {
        assert!(is_retryable_error(429, "slow down"));
        assert!(!is_retryable_error(429, "insufficient_quota"));
        assert!(is_retryable_error(400, "Service Unavailable"));
        assert!(!is_retryable_error(400, "bad request"));
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("2"));
        assert_eq!(get_retry_after_delay_ms(&headers), Some(2000.0));
        headers.insert("retry-after-ms", HeaderValue::from_static("150"));
        assert_eq!(get_retry_after_delay_ms(&headers), Some(150.0));
        assert_eq!(
            validate_retry_delay_ms(120_000.0, None)
                .unwrap_err()
                .to_string(),
            "Server requested 120s retry delay (max: 60s)"
        );
    }

    #[test]
    fn parses_error_responses() {
        let info = parse_error_response(
            r#"{"error":{"code":"usage_limit_reached","plan_type":"PRO"}}"#,
            400,
            "Bad Request",
        );
        assert_eq!(
            info.friendly_message.as_deref(),
            Some("You have hit your ChatGPT usage limit (pro plan).")
        );
        assert_eq!(
            info.message,
            "You have hit your ChatGPT usage limit (pro plan)."
        );
        let info = parse_error_response("", 502, "Bad Gateway");
        assert_eq!(info.message, "Bad Gateway");
        assert_eq!(info.friendly_message, None);
    }

    /// Partials share the text the Codex stream grows: every delta's partial shows a prefix of one buffer.
    #[tokio::test]
    async fn partials_share_the_text_they_stream() {
        let model: Model = pi_js::from_value(model_json()).unwrap();
        let context = normalize_context(&pi_js::from_value(context_json()).unwrap());
        let mut events = vec![
            json!({ "type": "response.output_item.added", "output_index": 0,
            "item": { "type": "message", "id": "msg_1", "role": "assistant", "content": [] } }),
        ];
        events.extend((0..100).map(|index| {
            json!({ "type": "response.output_text.delta", "output_index": 0, "delta": format!("t{index} ") })
        }));
        events.push(json!({ "type": "response.completed", "response": { "status": "completed" } }));
        let options = options_with(|options| {
            options.api_key = Some(mock_token());
            options.transport = Some(Transport::Sse);
            options.fetch = Some(fake_fetch(200, sse(&events), Arc::default()));
        });
        let stream = stream_codex(&model, &context, Some(options));
        let mut texts = Vec::new();
        let mut iter = stream.iter();
        while let Some(event) = iter.next().await {
            if let AssistantMessageEvent::TextDelta { partial, .. } = event {
                let AssistantContent::Text(block) = &partial.content[0] else {
                    panic!("a text block");
                };
                texts.push((block.text.as_ptr(), block.text.len()));
            }
        }
        assert_eq!(texts.len(), 100);
        assert!(texts.windows(2).all(|pair| pair[0].1 < pair[1].1));
        let buffers = texts
            .windows(2)
            .filter(|pair| pair[0].0 != pair[1].0)
            .count();
        assert!(buffers <= 10, "{buffers} buffers");
    }

    /// A WebSocket server on localhost that answers each `response.create` with the events `respond` returns, and
    /// records the requests it got.
    async fn websocket_server(
        respond: impl Fn(usize, &Value) -> Vec<Value> + Send + Sync + 'static,
    ) -> (String, Arc<Mutex<Vec<Value>>>, Arc<Mutex<usize>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests: Arc<Mutex<Vec<Value>>> = Arc::default();
        let connections: Arc<Mutex<usize>> = Arc::default();
        let respond = Arc::new(respond);
        let recorded = requests.clone();
        let counted = connections.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                *counted.lock() += 1;
                let requests = recorded.clone();
                let respond = respond.clone();
                tokio::spawn(async move {
                    let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
                    while let Some(Ok(message)) = socket.next().await {
                        let tungstenite::Message::Text(text) = message else {
                            continue;
                        };
                        let request: Value = serde_json::from_str(&text).unwrap();
                        let index = {
                            let mut requests = requests.lock();
                            requests.push(request.clone());
                            requests.len() - 1
                        };
                        for event in respond(index, &request) {
                            socket
                                .send(tungstenite::Message::text(pi_js::stringify(&event)))
                                .await
                                .unwrap();
                        }
                    }
                });
            }
        });
        (format!("http://{address}"), requests, connections)
    }

    fn websocket_model(base_url: &str) -> Model {
        let mut model = model_json();
        model["baseUrl"] = json!(base_url);
        pi_js::from_value(model).unwrap()
    }

    /// A second request on the same session reuses the socket and sends only the new input after
    /// `previous_response_id`, as the cached context of `auto` transport does.
    #[tokio::test]
    async fn websocket_requests_continue_on_a_cached_connection() {
        let (base_url, requests, connections) = websocket_server(|index, _| {
            let id = format!("resp_{index}");
            vec![
                json!({ "type": "response.created", "response": { "id": id } }),
                json!({ "type": "response.output_item.added", "output_index": 0,
                    "item": { "type": "message", "id": "msg_1", "role": "assistant", "content": [] } }),
                json!({ "type": "response.output_text.delta", "output_index": 0, "delta": "Hi" }),
                json!({ "type": "response.output_item.done", "output_index": 0,
                    "item": { "type": "message", "id": "msg_1", "role": "assistant",
                        "content": [{ "type": "output_text", "text": "Hi" }] } }),
                json!({ "type": "response.completed", "response": { "id": id, "status": "completed", "end_turn": true } }),
            ]
        })
        .await;
        let session_id = "ws-session-continue";
        reset_open_ai_codex_web_socket_debug_stats(Some(session_id));
        let model = websocket_model(&base_url);
        let mut context: Context = pi_js::from_value(context_json()).unwrap();
        let options = || {
            options_with(|options| {
                options.api_key = Some(mock_token());
                options.session_id = Some(session_id.to_owned());
                // Only an explicit `auto` or `websocket-cached` continues on the cached context.
                options.transport = Some(Transport::Auto);
            })
        };

        let first = stream_codex(&model, &normalize_context(&context), Some(options()))
            .result()
            .await;
        assert_eq!(first.stop_reason, StopReason::Stop, "{first:?}");
        assert_eq!(first.response_id.as_deref(), Some("resp_0"));
        assert_eq!(first.end_turn, Some(true));
        let json = pi_js::to_string(&first).unwrap();
        assert!(json.contains(r#""timestamp":"#), "{json}");
        assert!(
            json.find(r#""responseId""#).unwrap() < json.find(r#""endTurn""#).unwrap()
                && json.find(r#""endTurn""#).unwrap() < json.find(r#""rawStopReason""#).unwrap(),
            "{json}"
        );

        context.messages.push(Message::Assistant(first));
        context.messages.push(
            pi_js::from_value(json!({ "role": "user", "content": "Again", "timestamp": 2 }))
                .unwrap(),
        );
        let second = stream_codex(&model, &normalize_context(&context), Some(options()))
            .result()
            .await;
        assert_eq!(second.stop_reason, StopReason::Stop, "{second:?}");
        assert_eq!(second.response_id.as_deref(), Some("resp_1"));

        let requests = requests.lock().clone();
        assert_eq!(requests.len(), 2);
        assert_eq!(*connections.lock(), 1);
        assert_eq!(requests[0]["type"], "response.create");
        assert_eq!(requests[0].get("previous_response_id"), None);
        assert_eq!(requests[1]["previous_response_id"], "resp_0");
        assert_eq!(
            requests[1]["input"],
            json!([{ "role": "user", "content": [{ "type": "input_text", "text": "Again" }] }])
        );
        let stats = get_open_ai_codex_web_socket_debug_stats(session_id).unwrap();
        assert_eq!(stats.requests, 2.0);
        assert_eq!(stats.connections_created, 1.0);
        assert_eq!(stats.connections_reused, 1.0);
        assert_eq!(stats.delta_requests, 1.0);
        assert_eq!(stats.last_previous_response_id.as_deref(), Some("resp_0"));
        close_open_ai_codex_web_socket_sessions(Some(session_id));
    }

    /// A connection limit before any event is retried once; a second one falls back to SSE with a transport
    /// diagnostic, and the session keeps using SSE.
    #[tokio::test]
    async fn websocket_connection_limit_falls_back_to_sse() {
        let (base_url, requests, _) = websocket_server(|_, _| {
            vec![json!({ "type": "error", "error": { "code": WEBSOCKET_CONNECTION_LIMIT_REACHED_CODE, "message": "Too many" } })]
        })
        .await;
        let session_id = "ws-session-limit";
        reset_open_ai_codex_web_socket_debug_stats(Some(session_id));
        let model = websocket_model(&base_url);
        let context = normalize_context(&pi_js::from_value(context_json()).unwrap());
        let options = options_with(|options| {
            options.api_key = Some(mock_token());
            options.session_id = Some(session_id.to_owned());
            options.fetch = Some(fake_fetch(200, sse(&text_events()), Arc::default()));
        });
        let message = stream_codex(&model, &context, Some(options.clone()))
            .result()
            .await;
        assert_eq!(message.stop_reason, StopReason::Stop, "{message:?}");
        assert_eq!(requests.lock().len(), 2);
        let diagnostics = message.diagnostics.clone().unwrap();
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].r#type, "provider_transport_failure");
        let error = diagnostics[0].error.clone().unwrap();
        assert_eq!(error.name.as_deref(), Some("CodexApiError"));
        assert_eq!(error.message, "Codex error: Too many");
        assert_eq!(
            pi_js::stringify(&Value::Object(
                diagnostics[0].details.clone().unwrap().into_inner()
            )),
            pi_js::stringify(&json!({
                "configuredTransport": "auto", "fallbackTransport": "sse", "eventsEmitted": false,
                "phase": "before_message_stream_start",
                "requestBytes": pi_js::stringify(&requests.lock()[0]).len() - r#""type":"response.create","#.len(),
            }))
        );
        let stats = get_open_ai_codex_web_socket_debug_stats(session_id).unwrap();
        assert_eq!(stats.websocket_failures, 1.0);
        assert_eq!(stats.sse_fallbacks, 1.0);
        assert_eq!(stats.websocket_fallback_active, Some(true));

        // The session now goes straight to SSE.
        let message = stream_codex(&model, &context, Some(options)).result().await;
        assert_eq!(message.stop_reason, StopReason::Stop);
        assert_eq!(message.diagnostics, None);
        assert_eq!(requests.lock().len(), 2);
        assert_eq!(
            get_open_ai_codex_web_socket_debug_stats(session_id)
                .unwrap()
                .sse_fallbacks,
            2.0
        );
        reset_open_ai_codex_web_socket_debug_stats(Some(session_id));
    }

    /// An API error after the stream started is not a transport failure: it ends the message without SSE.
    #[tokio::test]
    async fn websocket_api_errors_end_the_message() {
        let (base_url, _, _) = websocket_server(|_, _| {
            vec![
                json!({ "type": "response.created", "response": { "id": "resp_1" } }),
                json!({ "type": "response.failed", "response": { "status": "failed", "error": { "code": "server_error", "message": "Boom" } } }),
            ]
        })
        .await;
        let model = websocket_model(&base_url);
        let context = normalize_context(&pi_js::from_value(context_json()).unwrap());
        let options = options_with(|options| {
            options.api_key = Some(mock_token());
            options.transport = Some(Transport::Websocket);
        });
        let stream = stream_codex(&model, &context, Some(options));
        let mut types = Vec::new();
        let mut iter = stream.iter();
        while let Some(event) = iter.next().await {
            types.push(serde_json::to_value(&event).unwrap()["type"].clone());
        }
        assert_eq!(types, [json!("start"), json!("error")]);
        let message = stream.result().await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(message.error_message.as_deref(), Some("Boom"));
        assert_eq!(message.diagnostics, None);
    }

    /// An event whose type is the empty string is skipped (`if (!type) continue`): it does not start the WebSocket
    /// stream, so a connection limit after it still falls back to SSE as a failure before any event.
    #[tokio::test]
    async fn websocket_event_with_an_empty_type_does_not_start_the_stream() {
        let (base_url, requests, _) = websocket_server(|_, _| {
            vec![
                json!({ "type": "" }),
                json!({ "type": "error", "error": { "code": WEBSOCKET_CONNECTION_LIMIT_REACHED_CODE, "message": "Too many" } }),
            ]
        })
        .await;
        let session_id = "ws-session-empty-type";
        reset_open_ai_codex_web_socket_debug_stats(Some(session_id));
        let model = websocket_model(&base_url);
        let context = normalize_context(&pi_js::from_value(context_json()).unwrap());
        let options = options_with(|options| {
            options.api_key = Some(mock_token());
            options.session_id = Some(session_id.to_owned());
            options.fetch = Some(fake_fetch(200, sse(&text_events()), Arc::default()));
        });
        let stream = stream_codex(&model, &context, Some(options));
        let mut types = Vec::new();
        let mut iter = stream.iter();
        while let Some(event) = iter.next().await {
            types.push(serde_json::to_value(&event).unwrap()["type"].clone());
        }
        assert_eq!(types.iter().filter(|r#type| *r#type == "start").count(), 1);
        let message = stream.result().await;
        assert_eq!(message.stop_reason, StopReason::Stop, "{message:?}");
        assert_eq!(requests.lock().len(), 2);
        let diagnostics = message.diagnostics.clone().unwrap();
        assert_eq!(diagnostics.len(), 1);
        let details = diagnostics[0].details.clone().unwrap();
        assert_eq!(details["eventsEmitted"], json!(false));
        assert_eq!(details["phase"], json!("before_message_stream_start"));
        close_open_ai_codex_web_socket_sessions(Some(session_id));
        reset_open_ai_codex_web_socket_debug_stats(Some(session_id));
    }

    use crate::utils::error_body::raw_http_server;

    /// A `fetch` that sends every request over a fresh reqwest client, so a stub of the global fetch in another test
    /// can't answer it.
    fn network_fetch() -> crate::types::FetchFunction {
        Arc::new(|request: reqwest::Request| {
            Box::pin(async move {
                reqwest::Client::new()
                    .execute(request)
                    .await
                    .map_err(|error| Box::new(error) as _)
            })
        })
    }

    async fn sse_result_from(base_url: &str) -> AssistantMessage {
        let model = websocket_model(base_url);
        let context = normalize_context(&pi_js::from_value(context_json()).unwrap());
        let options = options_with(|options| {
            options.api_key = Some(mock_token());
            options.transport = Some(Transport::Sse);
            options.max_retries = Some(0.0);
            options.fetch = Some(network_fetch());
        });
        stream_codex(&model, &context, Some(options)).result().await
    }

    /// An error response whose body breaks off while it is read fails with undici's `TypeError: terminated`, whose
    /// cause is the socket error.
    #[tokio::test]
    async fn error_body_that_breaks_off_is_terminated() {
        let base_url =
            raw_http_server("HTTP/1.1 400 Bad Request\r\ncontent-length: 100\r\n\r\nbroken");
        let message = sse_result_from(&base_url).await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some("terminated: other side closed (UND_ERR_SOCKET)")
        );
    }

    /// An SSE body that breaks off mid-stream fails with undici's `TypeError: terminated`.
    #[tokio::test]
    async fn sse_body_that_breaks_off_is_terminated() {
        let base_url = raw_http_server(concat!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 1000\r\n\r\n",
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\"}}\n\n",
        ));
        let message = sse_result_from(&base_url).await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some("terminated: other side closed (UND_ERR_SOCKET)")
        );
    }

    /// An empty error body reads as the server's own reason phrase, as `response.statusText` gives it.
    #[tokio::test]
    async fn empty_error_body_uses_the_reason_phrase() {
        let base_url = raw_http_server("HTTP/1.1 400 Nope\r\ncontent-length: 0\r\n\r\n");
        let message = sse_result_from(&base_url).await;
        assert_eq!(message.error_message.as_deref(), Some("Nope"));

        let base_url = raw_http_server("HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n");
        let message = sse_result_from(&base_url).await;
        assert_eq!(message.error_message.as_deref(), Some("Bad Request"));

        let base_url = raw_http_server("HTTP/1.1 400 \r\ncontent-length: 0\r\n\r\n");
        let message = sse_result_from(&base_url).await;
        assert_eq!(message.error_message.as_deref(), Some("Request failed"));
    }

    /// Requests racing for a session's idle cached socket: exactly one takes it, the others open sockets of their
    /// own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_requests_take_a_cached_socket_once() {
        let (base_url, _, _) = websocket_server(|_, _| Vec::new()).await;
        let url = base_url.replacen("http", "ws", 1);
        let session_id = "ws-session-race";
        for _ in 0..20 {
            let first =
                acquire_websocket(&url, &HeaderMap::new(), Some(session_id), "acc", None, None)
                    .await
                    .unwrap();
            first.release.release(true);
            let tasks: Vec<_> = (0..8)
                .map(|_| {
                    let url = url.clone();
                    tokio::spawn(async move {
                        let acquired = acquire_websocket(
                            &url,
                            &HeaderMap::new(),
                            Some(session_id),
                            "acc",
                            None,
                            None,
                        )
                        .await
                        .unwrap();
                        let reused = acquired.reused;
                        (reused, acquired)
                    })
                })
                .collect();
            let mut reused = 0;
            let mut acquired = Vec::new();
            for task in tasks {
                let (was_reused, socket) = task.await.unwrap();
                reused += usize::from(was_reused);
                acquired.push(socket);
            }
            assert_eq!(reused, 1);
            for socket in acquired {
                socket.release.release(false);
            }
            close_open_ai_codex_web_socket_sessions(Some(session_id));
        }
    }

    /// An idle timer that a request cleared after its sleep ended does nothing when it runs: not while the request
    /// holds the socket, and not after the request released it again with a new timer.
    #[tokio::test]
    async fn cleared_idle_timer_does_not_close_the_socket() {
        let (base_url, _, _) = websocket_server(|_, _| Vec::new()).await;
        let url = base_url.replacen("http", "ws", 1);
        let session_id = "ws-session-idle";
        let first = acquire_websocket(&url, &HeaderMap::new(), Some(session_id), "acc", None, None)
            .await
            .unwrap();
        let entry = first.entry.clone().unwrap();
        first.release.release(true);
        let stale_timer = entry.state.lock().idle_timer.as_ref().unwrap().id();

        let second =
            acquire_websocket(&url, &HeaderMap::new(), Some(session_id), "acc", None, None)
                .await
                .unwrap();
        assert!(second.reused);
        let cached = || {
            WEBSOCKET_SESSION_CACHE
                .lock()
                .get(session_id)
                .and_then(|entries| entries.get("acc"))
                .is_some_and(|cached| Arc::ptr_eq(cached, &entry))
        };
        expire_idle_websocket(session_id, "acc", &entry, stale_timer);
        assert!(is_websocket_reusable(&entry.socket));
        assert!(cached());

        second.release.release(true);
        expire_idle_websocket(session_id, "acc", &entry, stale_timer);
        assert!(is_websocket_reusable(&entry.socket));
        assert!(cached());

        // The current timer still expires the idle socket.
        let current_timer = entry.state.lock().idle_timer.as_ref().unwrap().id();
        expire_idle_websocket(session_id, "acc", &entry, current_timer);
        assert!(!cached());
        close_open_ai_codex_web_socket_sessions(Some(session_id));
    }

    /// Without an API key the stream ends with the error upstream throws.
    #[tokio::test]
    async fn stream_simple_requires_an_api_key() {
        let model: Model = pi_js::from_value(model_json()).unwrap();
        let context = normalize_context(&pi_js::from_value(context_json()).unwrap());
        let message = stream_simple(&model, &context, None).result().await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some("No API key for provider: openai-codex")
        );
    }
}
