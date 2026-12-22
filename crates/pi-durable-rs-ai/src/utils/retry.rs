//! - The patterns are `regex` crate patterns that match what the TypeScript pi-ai's JavaScript patterns match, as in
//!   `overflow.rs`: JavaScript `\s`, `\S` and `.` are written as explicit classes, because the `regex` crate's are
//!   Unicode-aware and its `.` matches `\r`, U+2028 and U+2029. The `regex` crate has no lookaround, so a lookbehind
//!   becomes the neighbouring character or the string's start, and a lookahead the neighbouring character or the
//!   string's end; for `test()` that is the same. Case-insensitive matching follows Unicode simple case folding, which
//!   also folds U+212A (Kelvin sign) and U+017F (long s) into ASCII letters, where JavaScript's non-Unicode `/i` does
//!   not.
//! - `RetryCallbacks` holds boxed async closures. `retry_assistant_call` returns a callback's `Err` at once.
//! - `produce` returns a `Result`: `retry_assistant_call` returns its `Err` at once, without retrying and without
//!   calling `on_retry_finished`.

use std::sync::LazyLock;
use std::time::Duration;

use futures::future::BoxFuture;
use regex::Regex;
use serde::{Deserialize, Serialize};

use pi_durable_rs_js::abort::AbortSignal;

use crate::types::{AssistantMessage, ProviderError, StopReason};

/// JavaScript `\s`.
const S: &str = pi_durable_rs_js::REGEX_WHITESPACE;
/// JavaScript `\S`.
const NOT_S: &str = pi_durable_rs_js::REGEX_NOT_WHITESPACE;
/// JavaScript `.` without the `s` flag.
const DOT: &str = r"[^\n\r\u{2028}\u{2029}]";

fn build_provider_error_pattern(patterns: &[&str]) -> Regex {
    let source = patterns
        .iter()
        .map(|pattern| {
            pattern
                .replace(r"\s", S)
                .replace(r"\S", NOT_S)
                .replace(".*", &format!("{DOT}*"))
                .replace(".?", &format!("{DOT}?"))
        })
        .collect::<Vec<_>>()
        .join("|");
    Regex::new(&format!("(?i){source}")).expect("provider error pattern compiles")
}

static NON_RETRYABLE_PROVIDER_LIMIT_ERROR_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    build_provider_error_pattern(&[
        // OpenCode Go/free-tier limits returned as 429 JSON error types by OpenCode's
        // Zen API. These are subscription/account limits, not transient throttles.
        "GoUsageLimitError",
        "FreeUsageLimitError",
        // OpenCode Go subscription-limit text asks users to enable available-balance
        // usage after rolling/weekly/monthly limits are reached.
        "Monthly usage limit reached",
        "available balance",
        // Generic quota/budget/billing exhaustion. `insufficient_quota` is OpenAI's
        // quota/billing error code; the other strings cover common gateway wording.
        "insufficient_quota",
        "out of budget",
        "quota exceeded",
        "billing",
        // Sign in with ChatGPT: the subscription's shared usage limit, which resets
        // after hours rather than seconds.
        "subscription_sharing_usage_limit_exceeded",
        // Sign in with ChatGPT on a ChatGPT Business plan: a usage limit set by the
        // workspace admin. Only the admin can raise it.
        "subscription_sharing_workplace_individual_usage_limit_exceeded",
        // Zhipu/Z.ai (open.bigmodel.cn) error code 1308: the plan's usage limit is
        // reached, sent as HTTP 429. It resets after hours, not seconds (#11537).
        // (Rust: `(?![0-9])` is the next character or the end.)
        r#""code"\s*:\s*"?1308(?:[^0-9]|$)"#,
        // Google AI Ultra plan: the monthly allowance shared by all plan models, and a model the plan does not
        // include (a 429 with a limit of zero). The first is Google's own allowance text; the others are hints
        // that the provider adds to Google's error text, which may read "429 ... rate limit exceeded".
        "reached (?:your monthly|today's) .*?(?:allowance|limit)",
        "Monthly Google AI Ultra allowance reached",
        "is not available on the Google AI Ultra plan",
    ])
});

static RETRYABLE_PROVIDER_ERROR_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    build_provider_error_pattern(&[
        // Generic provider load, HTTP status, and server-side transient failures.
        "overloaded",
        "server_busy",
        "servers are currently busy",
        "currently experiencing high demand",
        "model is at capacity",
        // A request that waited too long in the provider's queue, e.g. sference's "waited 73.4s in
        // queue, reaching this model's admission ceiling of 60s; retry after the hinted delay".
        "admission ceiling",
        "rate.?limit",
        "too many requests",
        // formatBedrockError uses this prefix for ThrottlingException.
        "^throttling error:",
        // OpenAI 429 `slow_down` (Codex) and Alibaba Qwen throttle wording (#12240, #2952).
        "rate increased too quickly",
        // Status codes must not be part of a longer word or number, e.g. a request id or byte count (#11057).
        // 520, 524 and 525 are Cloudflare's: an unknown error, a timeout, and a failed TLS
        // handshake between Cloudflare and the provider's origin, usually while it restarts.
        // (Rust: the lookbehind and lookahead are the neighbouring characters or the string's edges.)
        "(?:^|[^a-z0-9])(?:429|500|502|503|504|520|524|525)(?:[^a-z0-9]|$)",
        // Also matches "The service is temporarily unavailable" (#10965).
        "service.?(?:is.?)?(?:temporarily.?)?unavailable",
        // Gateway wording such as "The provider is temporarily unavailable. Retry shortly." (#12227).
        // "temporarily" is required: a plain "provider unavailable" is often a lasting routing error.
        "provider.?(?:is.?)?temporarily.?unavailable",
        "server.?error",
        "internal.?error",
        // Wrapper/provider text for transient upstream failures, including OpenRouter
        // "Provider returned error" responses (#2264) and gateway wording such as
        // "The upstream provider returned an error" (#10842).
        "provider.?returned.?(?:an.?)?error",
        // Anthropic's internal error, which it sends as HTTP 500 before streaming and as an event
        // without a status once the stream has started, e.g. {"type":"error","error":{"type":
        // "api_error","message":"Unable to complete this request right now. Please try again."}}.
        // Gateways that copy Anthropic's format use it for their own upstream failures as well.
        r#""type"\s*:\s*"api_error""#,
        "exceeded request buffer limit while retrying upstream",
        // Gateway failure relaying the upstream response stream, sent as an OpenAI
        // Responses `response.failed` event without an error code (#10920).
        "unable to forward upstream",
        // Other gateway upstream failures relayed as `response.failed` error codes (#10920).
        "upstream.?request.?failed",
        "upstream_stream_read_error",
        "stream was interrupted",
        "http/?2 stream failed",
        // e.g. "upstream_error: upstream SSE stream failed" (#12605).
        "upstream.?sse.?stream.?failed",
        // Network, proxy, and fetch transport failures. This includes OpenAI Codex
        // raw-fetch failures such as "upstream connect", "connection refused", and
        // "reset before headers" (#733), plus OpenRouter connection drops (#3317).
        "network.?error",
        "connection.?error",
        "connection.?refused",
        "connection.?lost",
        // A gateway's mid-stream drop, e.g. "Connection closed." (#12064).
        "connection.?closed",
        "other side closed",
        "fetch failed",
        // node-fetch system errors, e.g. the Google ADC OAuth token refresh used by
        // google-vertex. The reason is often empty (#10996).
        r"request to \S+ failed, reason:",
        "getaddrinfo",
        // Bare Node socket error codes, e.g. "read ECONNRESET", "write EPIPE", or
        // "connect ETIMEDOUT 1.2.3.4:443" when a transport reports only the code (#12128).
        // The codes must not be part of a longer identifier.
        // (Rust: the lookbehind and lookahead are the neighbouring characters or the string's edges.)
        "(?:^|[^a-z0-9_])(?:ECONNRESET|ECONNABORTED|ECONNREFUSED|ETIMEDOUT|EPIPE)(?:[^a-z0-9_]|$)",
        "connection reset by peer",
        "ENOTFOUND",
        "EAI_AGAIN",
        "upstream.?connect",
        "reset before headers",
        "socket hang up",
        "socket connection was closed",
        "timed? out",
        "timeout",
        "terminated",
        // Claude 5.6 and later output that never matched a strict schema. The request is valid and a new
        // attempt can succeed; `stream_anthropic` also sends the session's preferred strict tools non-strict.
        "schema_enforcement_failed",
        // WebSocket transports can report close/error text instead of HTTP/fetch text.
        "websocket.?closed",
        "websocket.?error",
        // Codex 60-minute WebSocket lifetime limit, as code `websocket_connection_limit_reached` or as
        // text "Responses websocket connection limit reached". A retry opens a fresh connection (#12124).
        "websocket.?connection.?limit.?reached",
        // Premature stream endings from SDKs and transports. Anthropic can throw
        // "stream ended without ..." and "Anthropic stream ended before message_stop"
        // (#4433); Bedrock/Smithy can throw an HTTP/2 no-response error (#3594).
        "ended without",
        "stream ended before message_stop",
        "stream ended before a terminal response event",
        "http2 request did not get a response",
        // An OpenAI-compatible stream that ended with `finish_reason: "error"`, which OpenRouter
        // sends when its provider fails mid-stream.
        "provider finish_reason: error",
        // Mistral's `finish_reason: "error"` for a transient server failure (#10487).
        "provider stopped with: error",
        // Gemini's transient `MALFORMED_RESPONSE` stop on native google-generative-ai and google-vertex
        // adapters (#12622).
        "provider stopped with: malformed_response",
        // OpenRouter: "Provider returned an empty response", and its wrapper for a provider that
        // gave up, e.g. "Upstream error from Relace: The model stopped before completing the response."
        "returned an empty response",
        "stopped before completing the response",
        // Codex CLI mid-stream disconnect, relayed by proxies that wrap the Codex CLI,
        // e.g. "stream disconnected before completion: stream closed before response.completed" (#11057).
        "stream disconnected before completion",
        // Magpie gateway relaying a dropped upstream Anthropic stream, e.g.
        // "Claude Code's stream from Anthropic was cut short after the reply had begun" (#11879).
        "cut short after the reply had begun",
        // Gateway mid-stream failures relayed as SSE `event: error` frames without a
        // status code, e.g. "The provider ended the response before it was complete." (#12227).
        "ended the response before it was complete",
        "connection to the provider was reset",
        "reported a failure while generating the response",
        // Node ERR_HTTP2_STREAM_CANCEL: the HTTP/2 session died before the request was
        // sent, e.g. after the Bedrock SDK's 5-minute session timeout (#10379).
        "pending stream has been canceled",
        // Provider-requested retry delay cap failures should flow through the outer
        // retry policy so callers can surface/abort the backoff (#1123).
        "retry delay",
        // Explicit retry guidance emitted mid-stream by OpenAI Responses and Bedrock
        // stream exceptions (#6019).
        "you can retry your request",
        "try your request again",
        "please retry your request",
        // recursive: "Unable to process request. Repeat the request later."
        "repeat the request later",
        // gRPC based providers (e.g. NVIDIA NIM)
        "ResourceExhausted",
        // Sign in with ChatGPT: usage or user data temporarily unavailable. Usage
        // failures can arrive mid-stream without an HTTP 503 in the message.
        "subscription_sharing_usage_unavailable",
        "subscription_sharing_user_unavailable",
    ])
});

/// Retry policy: bounded attempts with exponential backoff (`baseDelayMs * 2^(attempt-1)`).
/// `maxAgentDelayMs` caps each computed delay and defaults to 60 seconds.
/// Matches `settings.retry` (`enabled`, `maxRetries`, `baseDelayMs`, `maxAgentDelayMs`) in coding-agent; kept
/// here so the classifier and the policy-driven retry loop live together and stay reusable
/// by the SDK and other callers.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryPolicy {
    pub enabled: bool,
    /// Max retry attempts (0 = no retries). The initial call never counts as a retry.
    pub max_retries: f64,
    /// Base delay in ms. Per-attempt delay is `baseDelayMs * 2^(attempt-1)` before jitter.
    pub base_delay_ms: f64,
    /// Optional cap for agent-level retry delays in ms. Defaults to 60 seconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_agent_delay_ms: Option<f64>,
}

pub const DEFAULT_MAX_AGENT_RETRY_DELAY_MS: f64 = 60_000.0;

/// `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// `Number.isSafeInteger`.
fn is_safe_integer(value: f64) -> bool {
    value.is_finite() && value.trunc() == value && value.abs() <= MAX_SAFE_INTEGER
}

/// The delay before retry `attempt` (1-indexed). `enabled` and `maxRetries` are not read.
pub fn retry_delay_ms(policy: &RetryPolicy, attempt: f64) -> f64 {
    let delay = policy.base_delay_ms * 2f64.powf(0f64.max(attempt - 1.0));
    let safe_delay = if is_safe_integer(delay) {
        delay
    } else {
        MAX_SAFE_INTEGER
    };
    safe_delay.min(
        policy
            .max_agent_delay_ms
            .unwrap_or(DEFAULT_MAX_AGENT_RETRY_DELAY_MS),
    )
}

/// `onRetryScheduled(attempt, maxAttempts, delayMs, errorMessage)`.
pub type OnRetryScheduled = Box<
    dyn Fn(f64, f64, f64, String) -> BoxFuture<'static, Result<(), ProviderError>> + Send + Sync,
>;
/// `onRetryAttemptStart()`.
pub type OnRetryAttemptStart =
    Box<dyn Fn() -> BoxFuture<'static, Result<(), ProviderError>> + Send + Sync>;
/// `onRetryFinished(success, attempt, finalError)`.
pub type OnRetryFinished = Box<
    dyn Fn(bool, f64, Option<String>) -> BoxFuture<'static, Result<(), ProviderError>>
        + Send
        + Sync,
>;

/// Optional callbacks emitted by [`retry_assistant_call`] around each retry.
#[derive(Default)]
pub struct RetryCallbacks {
    /// Emitted before the backoff sleep of each retry attempt (1-indexed).
    pub on_retry_scheduled: Option<OnRetryScheduled>,
    /// Emitted after the backoff sleep, immediately before the retried call starts.
    pub on_retry_attempt_start: Option<OnRetryAttemptStart>,
    /// Emitted once when the loop ends: success if a later call completed normally.
    pub on_retry_finished: Option<OnRetryFinished>,
}

impl RetryCallbacks {
    async fn retry_finished(
        &self,
        success: bool,
        attempt: f64,
        final_error: Option<String>,
    ) -> Result<(), ProviderError> {
        match &self.on_retry_finished {
            Some(callback) => callback(success, attempt, final_error).await,
            None => Ok(()),
        }
    }
}

/// Waits `ms` milliseconds; `Err(())` when the signal aborts first or already has.
async fn sleep(ms: f64, signal: Option<&AbortSignal>) -> Result<(), ()> {
    if signal.is_some_and(AbortSignal::aborted) {
        return Err(());
    }
    // setTimeout treats a negative or NaN delay as 0.
    let delay = if ms > 0.0 {
        Duration::try_from_secs_f64(ms / 1000.0).unwrap_or(Duration::MAX)
    } else {
        Duration::ZERO
    };
    match signal {
        None => {
            tokio::time::sleep(delay).await;
            Ok(())
        }
        Some(signal) => tokio::select! {
            () = tokio::time::sleep(delay) => Ok(()),
            () = signal.wait() => Err(()),
        },
    }
}

/// Run a single assistant-producing call with bounded retry on transient errors.
///
/// Behavior:
/// - A successful response is returned immediately. Aborts are terminal and never
///   retried, but reported as unsuccessful if they happen after a retry was scheduled.
///   Aborts during the backoff sleep are normalized to an aborted `AssistantMessage`
///   too, so callers do not need to care when cancellation happened.
/// - A non-retryable error (per [`is_retryable_assistant_error`], including quota/
///   billing exhaustion) is returned immediately so deterministic errors fail fast.
/// - Otherwise retries up to `maxRetries` times with exponential backoff, emitting
///   `onRetryScheduled` before each sleep, `onRetryAttemptStart` after each sleep before
///   the retried call starts, and `onRetryFinished` once at the end (whether the loop
///   ends in success, exhausted retries, or an aborted backoff).
///
/// When `policy` is undefined or disabled, the first response is returned unchanged
/// (equivalent to calling `produce()` directly).
pub async fn retry_assistant_call<F, Fut>(
    mut produce: F,
    policy: Option<&RetryPolicy>,
    signal: Option<&AbortSignal>,
    callbacks: Option<&RetryCallbacks>,
) -> Result<AssistantMessage, ProviderError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<AssistantMessage, ProviderError>>,
{
    let no_callbacks = RetryCallbacks::default();
    let callbacks = callbacks.unwrap_or(&no_callbacks);
    let max_attempts = match policy {
        Some(policy) if policy.enabled => policy.max_retries,
        _ => 0.0,
    };

    let mut attempt = 0.0;
    // (attempt, errorMessage) of the last retry scheduled.
    let mut last_retry: Option<(f64, String)> = None;
    loop {
        let response = produce().await?;

        // Abort: terminal but not successful. Never retry an aborted message.
        if response.stop_reason == StopReason::Aborted {
            if let Some((last_attempt, _)) = &last_retry {
                callbacks.retry_finished(false, *last_attempt, None).await?;
            }
            return Ok(response);
        }

        // Success: non-error, non-abort responses return as-is.
        if response.stop_reason != StopReason::Error {
            if let Some((last_attempt, _)) = &last_retry {
                callbacks.retry_finished(true, *last_attempt, None).await?;
            }
            return Ok(response);
        }

        // Non-retryable, or budget exhausted: return the final error message.
        if attempt >= max_attempts || !is_retryable_assistant_error(&response) {
            if let Some((last_attempt, _)) = &last_retry {
                callbacks
                    .retry_finished(false, *last_attempt, response.error_message.clone())
                    .await?;
            }
            return Ok(response);
        }

        attempt += 1.0;
        let error_message = response
            .error_message
            .clone()
            .filter(|message| !message.is_empty())
            .unwrap_or_else(|| "Unknown error".to_owned());
        last_retry = Some((attempt, error_message.clone()));
        let policy = policy.expect("retries happen only with a policy");
        let delay_ms = retry_delay_ms(policy, attempt);
        if let Some(callback) = &callbacks.on_retry_scheduled {
            callback(attempt, max_attempts, delay_ms, error_message.clone()).await?;
        }

        // Normalize aborts during retry backoff to the same AssistantMessage shape as
        // provider stream aborts, so callers do not need to care when cancellation happened.
        if sleep(delay_ms, signal).await.is_err() {
            callbacks
                .retry_finished(false, attempt, Some(error_message))
                .await?;
            return Ok(AssistantMessage {
                stop_reason: StopReason::Aborted,
                error_message: None,
                ..response
            });
        }
        if let Some(callback) = &callbacks.on_retry_attempt_start {
            callback().await?;
        }
    }
}

/// Classifies whether a failed assistant message looks like a transient provider
/// or transport error, so callers can decide if the last assistant turn should be
/// restarted.
///
/// This does not implement retry policy. Callers should first handle context
/// overflow separately, then apply their own retry budget, backoff, and reporting
/// before restarting the assistant turn.
pub fn is_retryable_assistant_error(message: &AssistantMessage) -> bool {
    let Some(error_message) = message
        .error_message
        .as_deref()
        .filter(|message| !message.is_empty())
    else {
        return false;
    };
    if message.stop_reason != StopReason::Error {
        return false;
    }
    if NON_RETRYABLE_PROVIDER_LIMIT_ERROR_PATTERN.is_match(error_message) {
        return false;
    }
    RETRYABLE_PROVIDER_ERROR_PATTERN.is_match(error_message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookarounds_take_the_neighbouring_character_or_the_edge() {
        let retryable = |message: &str| RETRYABLE_PROVIDER_ERROR_PATTERN.is_match(message);
        assert!(retryable("429"));
        assert!(retryable("error 503: busy"));
        assert!(!retryable("req_5034"));
        assert!(retryable("read ECONNRESET"));
        assert!(!retryable("MY_ECONNRESET_CODE"));
        let limited = |message: &str| NON_RETRYABLE_PROVIDER_LIMIT_ERROR_PATTERN.is_match(message);
        assert!(limited(r#"{"code":"1308"}"#));
        assert!(limited(r#"{"code": 1308"#));
        assert!(!limited(r#"{"code":13080}"#));
    }

    #[test]
    fn white_space_is_javascripts() {
        // JavaScript's `\s` takes U+FEFF and not U+0085, unlike the `regex` crate's; expected values from Node 24.
        let retryable = |message: &str| RETRYABLE_PROVIDER_ERROR_PATTERN.is_match(message);
        assert!(retryable("\"type\"\u{feff}:\"api_error\""));
        assert!(!retryable("\"type\"\u{85}:\"api_error\""));
        assert!(retryable("request to a\u{85}b failed, reason:"));
        assert!(!retryable("request to a\u{feff}b failed, reason:"));
    }

    /// A rejected attempt is not retried, even after a retry was scheduled, and `onRetryFinished` is not called.
    #[tokio::test(start_paused = true)]
    async fn a_rejected_produce_rejects_at_once() {
        let calls = std::sync::Arc::new(parking_lot::Mutex::new(0));
        let finished = std::sync::Arc::new(parking_lot::Mutex::new(0));
        let callbacks = RetryCallbacks {
            on_retry_finished: Some(Box::new({
                let finished = finished.clone();
                move |_, _, _| {
                    *finished.lock() += 1;
                    Box::pin(async { Ok(()) })
                }
            })),
            ..RetryCallbacks::default()
        };
        let policy = RetryPolicy {
            enabled: true,
            max_retries: 3.0,
            base_delay_ms: 1.0,
            max_agent_delay_ms: None,
        };
        let result = retry_assistant_call(
            || {
                let call = {
                    let mut calls = calls.lock();
                    *calls += 1;
                    *calls
                };
                async move {
                    if call == 1 {
                        let mut message: AssistantMessage = pi_durable_rs_js::from_value(serde_json::json!({
                            "role": "assistant",
                            "content": [],
                            "api": "test-api",
                            "provider": "test-provider",
                            "model": "test-model",
                            "usage": {
                                "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
                            },
                            "stopReason": "error",
                            "timestamp": 0,
                        }))
                        .expect("an assistant message");
                        message.error_message = Some("terminated".to_owned());
                        return Ok(message);
                    }
                    Err::<AssistantMessage, ProviderError>("produce failed".into())
                }
            },
            Some(&policy),
            None,
            Some(&callbacks),
        )
        .await;
        assert_eq!(
            result.map(|_| ()).map_err(|error| error.to_string()),
            Err("produce failed".to_owned())
        );
        assert_eq!(*calls.lock(), 2);
        assert_eq!(*finished.lock(), 0);
    }
}
