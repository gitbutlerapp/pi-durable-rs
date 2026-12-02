//! Port of packages/ai/src/utils/provider-retry.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream recognizes a provider error by its shape: an `Error` with a `status` (a number or undefined) and
//!   `headers` (a `Headers` or undefined). In Rust the request's error type says so through [`AsProviderError`]. An
//!   error a hook throws (`onPayload`, `onResponse`) is a boxed `ProviderError`, which
//!   [`thrown_provider_error_fields`] recognizes by its type: the provider error types of this crate.
//! - The errors this module throws itself (the abort, the retry delay above the limit, the error of the
//!   `onErrorResponse` callback) and the request's own error are the variants of [`ProviderRetryError`].
//! - `Number.parseFloat` and `Date.parse` are ported for the header values they read: `Date.parse` takes the HTTP date
//!   format (RFC 2822) that `retry-after` uses and ISO 8601 (RFC 3339) dates.

use std::fmt;
use std::sync::LazyLock;
use std::time::Duration;

use futures::future::BoxFuture;
use regex::Regex;

use pi_js::abort::AbortSignal;

use crate::types::ProviderResponse;
use crate::utils::headers::headers_to_record;

const DEFAULT_MAX_RETRY_DELAY_MS: f64 = 60_000.0;

/// The error an `onErrorResponse` callback fails with.
pub type ProviderRetryCallbackError = Box<dyn std::error::Error + Send + Sync>;

/// `onErrorResponse(response)`.
pub type OnErrorResponse = Box<
    dyn Fn(ProviderResponse) -> BoxFuture<'static, Result<(), ProviderRetryCallbackError>>
        + Send
        + Sync,
>;

#[derive(Default)]
pub struct ProviderRetryOptions {
    pub max_retries: Option<f64>,
    pub max_retry_delay_ms: Option<f64>,
    pub signal: Option<AbortSignal>,
    /// HTTP statuses that fail at once although the default policy would retry them.
    pub no_retry_statuses: Option<Vec<f64>>,
    /// Called for each attempt that failed with an HTTP status, before the retry decision. SDKs reject non-2xx
    /// responses, so this is the only place their status and headers reach the caller's `onResponse`.
    pub on_error_response: Option<OnErrorResponse>,
}

/// The `status` and `headers` fields of a provider error.
#[derive(Clone, Copy, Debug)]
pub struct ProviderErrorFields<'a> {
    pub status: Option<f64>,
    pub headers: Option<&'a http::HeaderMap>,
}

/// `isProviderError`: an error type whose values may carry an HTTP status and headers.
pub trait AsProviderError: fmt::Display {
    /// The fields of a provider error; `None` for an error that is no provider error (upstream: has no `status` or
    /// no `headers` field). A provider error may have neither set, as an SDK connection error has.
    fn as_provider_error(&self) -> Option<ProviderErrorFields<'_>>;
}

/// Why [`retry_provider_request`] failed.
#[derive(Debug, thiserror::Error)]
pub enum ProviderRetryError<E> {
    /// The last attempt's error, which was not retried.
    #[error("{0}")]
    Request(E),
    /// The signal aborted; upstream's `Error` named `AbortError`.
    #[error("Request aborted")]
    Aborted,
    /// The provider asked for a retry delay above `maxRetryDelayMs`.
    #[error("{0}")]
    RetryDelay(String),
    /// The `onErrorResponse` callback failed.
    #[error("{0}")]
    OnErrorResponse(ProviderRetryCallbackError),
}

impl<E> ProviderRetryError<E> {
    /// The thrown error's `name`.
    pub fn name(&self) -> &'static str {
        match self {
            ProviderRetryError::Aborted => "AbortError",
            _ => "Error",
        }
    }
}

/// `isProviderError(error)` for a thrown error of any type, such as one a hook threw: the fields of this crate's
/// provider error types, which have upstream's `status` and `headers` shape. [`JsonHttpError`] and
/// [`AnthropicApiError`] (the SDK's `APIError`) carry a status and headers; the SDK's connection errors
/// ([`SdkError`] named `APIConnectionError` or `APIConnectionTimeoutError`) have neither. Any other error is no
/// provider error.
///
/// [`JsonHttpError`]: crate::api::json_request::JsonHttpError
/// [`AnthropicApiError`]: crate::api::anthropic_messages::AnthropicApiError
/// [`SdkError`]: crate::utils::error_body::SdkError
pub fn thrown_provider_error_fields<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<ProviderErrorFields<'a>> {
    use crate::api::anthropic_messages::AnthropicApiError;
    use crate::api::json_request::{JsonHttpError, JsonRequestError};
    use crate::utils::error_body::SdkError;

    if let Some(error) = error.downcast_ref::<JsonRequestError>() {
        return error.as_provider_error();
    }
    if let Some(error) = error.downcast_ref::<JsonHttpError>() {
        return Some(ProviderErrorFields {
            status: error.status,
            headers: error.headers.as_ref(),
        });
    }
    if let Some(error) = error.downcast_ref::<AnthropicApiError>() {
        return Some(ProviderErrorFields {
            status: error.status,
            headers: error.headers.as_ref(),
        });
    }
    if let Some(error) = error.downcast_ref::<SdkError>()
        && matches!(
            error.name(),
            "APIConnectionError" | "APIConnectionTimeoutError"
        )
    {
        return Some(ProviderErrorFields {
            status: None,
            headers: None,
        });
    }
    None
}

/// Mirrors the pinned OpenAI/Anthropic SDK retry policy; review when either SDK is upgraded.
fn is_retryable_provider_error(error: &ProviderErrorFields<'_>) -> bool {
    let should_retry = error
        .headers
        .and_then(|headers| headers.get("x-should-retry"))
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
    match should_retry.as_deref() {
        Some("true") => return true,
        Some("false") => return false,
        _ => {}
    }

    let Some(status) = error.status else {
        return true;
    };
    status == 408.0 || status == 409.0 || status == 429.0 || status >= 500.0
}

fn validate_server_retry_delay_ms(
    delay_ms: f64,
    max_retry_delay_ms: Option<f64>,
    provider_error_message: &str,
) -> Result<f64, String> {
    let max_delay_ms = max_retry_delay_ms.unwrap_or(DEFAULT_MAX_RETRY_DELAY_MS);
    if max_delay_ms > 0.0 && delay_ms > max_delay_ms {
        return Err(format!(
            "Server requested {}s retry delay (max: {}s). {provider_error_message}",
            pi_js::number_to_string((delay_ms / 1000.0).ceil()),
            pi_js::number_to_string((max_delay_ms / 1000.0).ceil()),
        ));
    }
    Ok(delay_ms)
}

fn header(headers: Option<&http::HeaderMap>, name: &str) -> Option<String> {
    headers
        .and_then(|headers| headers.get(name))
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
}

fn get_retry_delay_ms(
    error: &ProviderErrorFields<'_>,
    message: &str,
    retry_index: f64,
    max_retry_delay_ms: Option<f64>,
) -> Result<f64, String> {
    if let Some(retry_after_ms) =
        header(error.headers, "retry-after-ms").filter(|value| !value.is_empty())
    {
        let value = parse_float(&retry_after_ms);
        if value.is_finite() {
            return validate_server_retry_delay_ms(value, max_retry_delay_ms, message);
        }
    }

    if let Some(retry_after) =
        header(error.headers, "retry-after").filter(|value| !value.is_empty())
    {
        let seconds = parse_float(&retry_after);
        let delay_ms = if seconds.is_nan() {
            date_parse(&retry_after) - date_now()
        } else {
            seconds * 1000.0
        };
        if delay_ms.is_finite() {
            return validate_server_retry_delay_ms(delay_ms, max_retry_delay_ms, message);
        }
    }

    let exponential_delay = (0.5 * 2f64.powf(retry_index)).min(8.0) * 1000.0;
    Ok(exponential_delay * (1.0 - pi_js::globals::math_random() * 0.25))
}

/// Waits `ms` milliseconds; fails with the abort error when the signal aborts first or already has.
async fn abortable_sleep<E>(
    ms: f64,
    signal: Option<&AbortSignal>,
) -> Result<(), ProviderRetryError<E>> {
    if signal.is_some_and(AbortSignal::aborted) {
        return Err(ProviderRetryError::Aborted);
    }
    // Math.max(0, ms); setTimeout also treats NaN as 0.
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
            () = signal.wait() => Err(ProviderRetryError::Aborted),
        },
    }
}

/// Reproduce the retry behavior used by the OpenAI and Anthropic SDKs while making
/// their backoff sleep interruptible. Their built-in retry timers ignore the
/// request AbortSignal, so callers must invoke the SDK with `maxRetries: 0` and
/// wrap the request with this helper. Provider-requested delays above
/// `maxRetryDelayMs` fail immediately (60 seconds by default); set it to zero to
/// disable the limit.
pub async fn retry_provider_request<T, E, F, Fut>(
    mut request: F,
    options: &ProviderRetryOptions,
) -> Result<T, ProviderRetryError<E>>
where
    E: AsProviderError,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let max_retries = options.max_retries.unwrap_or(0.0);
    let mut retries_remaining = max_retries;
    let signal = options.signal.as_ref();

    loop {
        // Each retry is a fresh SDK request, so X-Stainless-Retry-Count remains zero.
        let error = match request().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if signal.is_some_and(AbortSignal::aborted) {
            return Err(ProviderRetryError::Aborted);
        }
        let fields = error.as_provider_error();
        if let Some(ProviderErrorFields {
            status: Some(status),
            headers,
        }) = fields
        {
            let headers = headers.map(headers_to_record).unwrap_or_default();
            if let Some(on_error_response) = &options.on_error_response {
                on_error_response(ProviderResponse { status, headers })
                    .await
                    .map_err(ProviderRetryError::OnErrorResponse)?;
            }
        }
        let Some(fields) =
            fields.filter(|fields| retries_remaining > 0.0 && is_retryable_provider_error(fields))
        else {
            return Err(ProviderRetryError::Request(error));
        };
        if let Some(status) = fields.status
            && options
                .no_retry_statuses
                .as_ref()
                .is_some_and(|statuses| statuses.contains(&status))
        {
            return Err(ProviderRetryError::Request(error));
        }

        let retry_index = max_retries - retries_remaining;
        retries_remaining -= 1.0;
        let delay_ms = get_retry_delay_ms(
            &fields,
            &error.to_string(),
            retry_index,
            options.max_retry_delay_ms,
        )
        .map_err(ProviderRetryError::RetryDelay)?;
        abortable_sleep(delay_ms, signal).await?;
    }
}

/// `Number.parseFloat`: the longest prefix of `value` (after JavaScript's leading white space) that is a decimal
/// literal or `Infinity`, NaN when there is none.
fn parse_float(value: &str) -> f64 {
    static DECIMAL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^[+-]?(?:Infinity|(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)")
            .expect("decimal pattern compiles")
    });
    let trimmed = pi_js::trim_start(value);
    let Some(literal) = DECIMAL.find(trimmed) else {
        return f64::NAN;
    };
    let literal = literal.as_str();
    match literal.trim_start_matches(['+', '-']) {
        "Infinity" if literal.starts_with('-') => f64::NEG_INFINITY,
        "Infinity" => f64::INFINITY,
        _ => literal.parse().unwrap_or(f64::NAN),
    }
}

/// `Date.parse` for an HTTP date (`Wed, 21 Oct 2015 07:28:00 GMT`) or an ISO 8601 date; NaN for anything else.
/// V8 skips JavaScript's white space around an HTTP date and takes none around an ISO 8601 date.
pub(crate) fn date_parse(value: &str) -> f64 {
    chrono::DateTime::parse_from_rfc2822(pi_js::trim(value))
        .or_else(|_| chrono::DateTime::parse_from_rfc3339(value))
        .map_or(f64::NAN, |date| date.timestamp_millis() as f64)
}

/// `Date.now()`.
fn date_now() -> f64 {
    pi_js::globals::date_now()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_floats_as_javascript_does() {
        assert_eq!(parse_float("1000"), 1000.0);
        assert_eq!(parse_float("  2.5s"), 2.5);
        assert_eq!(parse_float("1e3x"), 1000.0);
        assert_eq!(parse_float("-Infinity"), f64::NEG_INFINITY);
        assert!(parse_float("Wed, 21 Oct 2015 07:28:00 GMT").is_nan());
        assert_eq!(
            date_parse("Wed, 21 Oct 2015 07:28:00 GMT"),
            1_445_412_480_000.0
        );
    }

    #[test]
    fn skips_white_space_as_javascript_does() {
        // `Number.parseFloat` skips U+FEFF and not U+0085, unlike `char::is_whitespace`.
        assert_eq!(parse_float("\u{feff} 2.5"), 2.5);
        assert!(parse_float("\u{85}2.5").is_nan());
        // V8's `Date.parse`, as Node 24 gives it.
        let http = "Wed, 21 Oct 2015 07:28:00 GMT";
        assert_eq!(
            date_parse(&format!("\u{feff} {http}\u{feff}\u{3000}")),
            1_445_412_480_000.0
        );
        assert!(date_parse(&format!("{http}\u{85}")).is_nan());
        assert_eq!(date_parse("2015-10-21T07:28:00Z"), 1_445_412_480_000.0);
        assert!(date_parse(" 2015-10-21T07:28:00Z").is_nan());
        assert!(date_parse("2015-10-21T07:28:00Z\u{feff}").is_nan());
    }
}
