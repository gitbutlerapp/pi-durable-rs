//! Port of packages/coding-agent/src/utils/management-http.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `fetch(input, init)` is pi-ai's `globalThis.fetch` ([`global_fetch`]), which tests replace with
//!   `stub_global_fetch`. The input and the `RequestInit` other than its signal are a `reqwest::Request`, cloned for
//!   each attempt (`try_clone`), and the init's signal is the `signal` argument.
//! - A rejection is a [`FetchError`]. A request ended by a signal fails with pi-ai's `AbortedError` holding the
//!   signal's reason, as `fetch` rejects with `signal.reason`; `AbortSignal.timeout()` aborts with a
//!   `DOMException` named `TimeoutError`.
//! - `response.body?.cancel()` is dropping the response.

use std::error::Error;
use std::time::Duration;

use pi_ai::auth::types::{AbortedError, aborted_error};
use pi_ai::types::global_fetch;
use pi_js::abort::{AbortController, AbortReason, AbortSignal, DomException};

/// A rejection of `fetchWithRetry`: what `fetch` rejected with, or the reason of an aborted signal.
pub type FetchError = Box<dyn Error + Send + Sync>;

const RETRYABLE_STATUS_CODES: [u16; 7] = [408, 425, 429, 500, 502, 503, 504];

#[derive(Clone, Debug, Default)]
pub struct FetchRetryOptions {
    /// Number of additional attempts after the initial request. Defaults to two.
    pub max_retries: Option<f64>,
    /// Retry transient HTTP responses as well as transport failures. Defaults to true.
    pub retry_on_status: Option<bool>,
    /// Overall time budget shared by all attempts.
    pub timeout_ms: Option<f64>,
    /// Per-attempt timeout. A new timeout is created for every attempt.
    pub attempt_timeout_ms: Option<f64>,
}

/// `AbortSignal.timeout(ms)`: a signal that aborts with a `TimeoutError` after `ms` milliseconds.
fn timeout_signal(ms: f64) -> AbortSignal {
    let controller = AbortController::new();
    let signal = controller.signal().clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(ms.max(0.0) as u64)).await;
        controller.abort(Some(AbortReason::error(DomException::new(
            "The operation was aborted due to timeout",
            "TimeoutError",
        ))));
    });
    signal
}

/// `signal.throwIfAborted()`.
fn throw_if_aborted(signal: Option<&AbortSignal>) -> Result<(), FetchError> {
    match signal {
        Some(signal) => signal.throw_if_aborted().map_err(aborted_error),
        None => Ok(()),
    }
}

/// `error instanceof Error && error.name === "AbortError"`.
fn is_abort_error(error: &FetchError) -> bool {
    let Some(aborted) = error.downcast_ref::<AbortedError>() else {
        return false;
    };
    match aborted.0.as_error() {
        Some(reason) => reason
            .downcast_ref::<DomException>()
            .is_some_and(|exception| exception.name == "AbortError"),
        None => false,
    }
}

/// `fetch(input, signal ? { ...init, signal } : init)`: the fetch rejects with the signal's reason once it aborts.
async fn fetch(
    request: reqwest::Request,
    signal: Option<&AbortSignal>,
) -> Result<reqwest::Response, FetchError> {
    let fetch = global_fetch();
    let Some(signal) = signal else {
        return fetch(request).await;
    };
    throw_if_aborted(Some(signal))?;
    tokio::select! {
        biased;
        () = signal.wait() => Err(aborted_error(signal.reason().unwrap_or_else(|| {
            AbortReason::error(DomException::new("This operation was aborted", "AbortError"))
        }))),
        result = fetch(request) => result,
    }
}

/// Fetch a management HTTP resource with a bounded immediate retry.
///
/// This is intentionally a transport-level helper for idempotent management
/// requests (version checks, catalogs, and downloads). It must not be used for
/// agent/model operations: those can fail after the HTTP request starts and are
/// retried by their semantic caller instead.
///
/// Caller cancellation and timeoutMs are terminal. attemptTimeoutMs aborts
/// only the current attempt so a hung connection can be retried.
pub async fn fetch_with_retry(
    input: reqwest::Request,
    signal: Option<AbortSignal>,
    options: FetchRetryOptions,
) -> Result<reqwest::Response, FetchError> {
    let max_retries = match options.max_retries {
        Some(max_retries) if max_retries.is_finite() => max_retries.floor().max(0.0),
        _ => 2.0,
    };
    let retry_on_status = options.retry_on_status.unwrap_or(true);
    let parent_signal = signal;
    let timeout_signal_ = options
        .timeout_ms
        .filter(|timeout_ms| *timeout_ms > 0.0)
        .map(timeout_signal);
    let attempt_timeout_ms = options
        .attempt_timeout_ms
        .filter(|attempt_timeout_ms| *attempt_timeout_ms > 0.0);

    let mut attempt = 0.0;
    loop {
        throw_if_aborted(parent_signal.as_ref())?;
        throw_if_aborted(timeout_signal_.as_ref())?;
        let attempt_timeout_signal = attempt_timeout_ms.map(timeout_signal);
        let signals: Vec<AbortSignal> = [
            parent_signal.clone(),
            timeout_signal_.clone(),
            attempt_timeout_signal.clone(),
        ]
        .into_iter()
        .flatten()
        .collect();
        let signal = if signals.len() > 1 {
            Some(AbortSignal::any(&signals))
        } else {
            signals.into_iter().next()
        };

        let request = input
            .try_clone()
            .ok_or_else(|| FetchError::from("Request body cannot be sent again"))?;
        match fetch(request, signal.as_ref()).await {
            Ok(response) => {
                let should_retry = retry_on_status
                    && RETRYABLE_STATUS_CODES.contains(&response.status().as_u16())
                    && attempt < max_retries;
                if !should_retry {
                    return Ok(response);
                }
                // The response is being discarded before a retry. There is nothing useful to
                // do if cancelling its body also fails.
                drop(response);
            }
            Err(error) => {
                let parent_aborted = parent_signal.as_ref().is_some_and(AbortSignal::aborted);
                let timeout_aborted = timeout_signal_.as_ref().is_some_and(AbortSignal::aborted);
                let attempt_timed_out = attempt_timeout_signal
                    .as_ref()
                    .is_some_and(AbortSignal::aborted)
                    && !parent_aborted
                    && !timeout_aborted;
                if parent_aborted
                    || timeout_aborted
                    || (is_abort_error(&error) && !attempt_timed_out && timeout_signal_.is_none())
                    || attempt >= max_retries
                {
                    return Err(error);
                }
            }
        }
        attempt += 1.0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::FutureExt;
    use pi_ai::types::{FetchFunction, stub_global_fetch};

    fn response(status: u16) -> reqwest::Response {
        reqwest::Response::from(
            http::Response::builder()
                .status(status)
                .body(String::new())
                .unwrap(),
        )
    }

    fn request() -> reqwest::Request {
        reqwest::Request::new(
            reqwest::Method::GET,
            "http://127.0.0.1:1/catalog".parse().unwrap(),
        )
    }

    fn counting_fetch(statuses: Vec<u16>) -> (FetchFunction, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let fetch: FetchFunction = Arc::new(move |_request| {
            let call = counter.fetch_add(1, Ordering::SeqCst);
            let status = statuses[call.min(statuses.len() - 1)];
            async move {
                if status == 0 {
                    return Err(FetchError::from("fetch failed"));
                }
                Ok(response(status))
            }
            .boxed()
        });
        (fetch, calls)
    }

    #[tokio::test]
    async fn retries_transient_statuses_and_transport_failures() {
        let (fetch, calls) = counting_fetch(vec![503, 0, 200]);
        let _stub = stub_global_fetch(fetch);
        let response = fetch_with_retry(request(), None, FetchRetryOptions::default())
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn returns_the_last_response_once_retries_are_spent() {
        let (fetch, calls) = counting_fetch(vec![503]);
        let _stub = stub_global_fetch(fetch);
        let options = FetchRetryOptions {
            max_retries: Some(1.0),
            ..FetchRetryOptions::default()
        };
        let response = fetch_with_retry(request(), None, options).await.unwrap();
        assert_eq!(response.status(), 503);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let (fetch, calls) = counting_fetch(vec![503]);
        drop(_stub);
        let _stub = stub_global_fetch(fetch);
        let options = FetchRetryOptions {
            retry_on_status: Some(false),
            ..FetchRetryOptions::default()
        };
        let response = fetch_with_retry(request(), None, options).await.unwrap();
        assert_eq!(response.status(), 503);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn caller_cancellation_is_terminal() {
        let (fetch, calls) = counting_fetch(vec![200]);
        let _stub = stub_global_fetch(fetch);
        let controller = AbortController::new();
        controller.abort(None);
        let error = fetch_with_retry(
            request(),
            Some(controller.signal().clone()),
            FetchRetryOptions::default(),
        )
        .await
        .unwrap_err();
        assert!(is_abort_error(&error));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_attempt_timeout_retries_a_hung_request() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let fetch: FetchFunction = Arc::new(move |_request| {
            let call = counter.fetch_add(1, Ordering::SeqCst);
            async move {
                if call == 0 {
                    std::future::pending::<()>().await;
                }
                Ok(response(200))
            }
            .boxed()
        });
        let _stub = stub_global_fetch(fetch);
        let options = FetchRetryOptions {
            attempt_timeout_ms: Some(20.0),
            ..FetchRetryOptions::default()
        };
        let response = fetch_with_retry(request(), None, options).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
