//! Port of packages/ai/test/provider-retry.test.ts at upstream 0b251093e.
//!
//! The errors are [`TestError`]: `providerError(status, headers)` is a provider error with those fields, a plain
//! `new Error(message)` has none. `rejects.toBe(error)` compares the `Arc` the error holds. `vi.useFakeTimers()` is
//! tokio's paused clock, and `vi.advanceTimersByTimeAsync(ms)` polls the request once and advances the clock.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::poll;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::types::ProviderResponse;
use pi_ai::utils::provider_retry::{
    AsProviderError, ProviderErrorFields, ProviderRetryError, ProviderRetryOptions,
    retry_provider_request,
};
use pi_js::abort::AbortController;

#[derive(Debug)]
struct TestErrorInner {
    message: String,
    /// `status` and `headers`, for a provider error.
    provider: Option<(Option<f64>, http::HeaderMap)>,
}

#[derive(Clone, Debug)]
struct TestError(Arc<TestErrorInner>);

impl fmt::Display for TestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.message)
    }
}

impl AsProviderError for TestError {
    fn as_provider_error(&self) -> Option<ProviderErrorFields<'_>> {
        self.0
            .provider
            .as_ref()
            .map(|(status, headers)| ProviderErrorFields {
                status: *status,
                headers: Some(headers),
            })
    }
}

fn provider_error(status: Option<f64>, headers: &[(&str, &str)]) -> TestError {
    let mut header_map = http::HeaderMap::new();
    for (name, value) in headers {
        header_map.insert(
            http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            http::HeaderValue::from_str(value).unwrap(),
        );
    }
    let shown = status.map_or("undefined".to_owned(), pi_js::number_to_string);
    TestError(Arc::new(TestErrorInner {
        message: format!("Provider error: {shown}"),
        provider: Some((status, header_map)),
    }))
}

/// `new Error(message)`.
fn plain_error(message: &str) -> TestError {
    TestError(Arc::new(TestErrorInner {
        message: message.to_owned(),
        provider: None,
    }))
}

/// `vi.fn<() => Promise<string>>()` with `mockRejectedValueOnce`/`mockResolvedValue`: each call takes the next
/// queued result, the last one repeating.
#[derive(Clone)]
struct Request {
    results: Arc<Mutex<Vec<Result<String, TestError>>>>,
    calls: Arc<Mutex<usize>>,
}

impl Request {
    fn new(results: Vec<Result<String, TestError>>) -> Self {
        Request {
            results: Arc::new(Mutex::new(results)),
            calls: Arc::default(),
        }
    }

    fn call(&self) -> impl FnMut() -> std::future::Ready<Result<String, TestError>> + use<> {
        let results = self.results.clone();
        let calls = self.calls.clone();
        move || {
            *calls.lock() += 1;
            let mut results = results.lock();
            let result = if results.len() > 1 {
                results.remove(0)
            } else {
                results[0].clone()
            };
            std::future::ready(result)
        }
    }

    fn times(&self) -> usize {
        *self.calls.lock()
    }
}

fn is_same(result: &ProviderRetryError<TestError>, error: &TestError) -> bool {
    matches!(result, ProviderRetryError::Request(thrown) if Arc::ptr_eq(&thrown.0, &error.0))
}

fn record(
    responses: &Arc<Mutex<Vec<ProviderResponse>>>,
) -> Option<pi_ai::utils::provider_retry::OnErrorResponse> {
    let responses = responses.clone();
    Some(Box::new(move |response| {
        responses.lock().push(response);
        Box::pin(async { Ok(()) })
    }))
}

fn response(status: f64, headers: &[(&str, &str)]) -> ProviderResponse {
    ProviderResponse {
        status,
        headers: headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect::<IndexMap<_, _>>(),
    }
}

async fn advance(ms: u64) {
    tokio::time::advance(Duration::from_millis(ms)).await;
}

mod provider_request_retries {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn retries_retryable_provider_errors() {
        let request = Request::new(vec![
            Err(provider_error(Some(429.0), &[("retry-after-ms", "1000")])),
            Ok("ok".to_owned()),
        ]);

        let options = ProviderRetryOptions {
            max_retries: Some(1.0),
            ..ProviderRetryOptions::default()
        };
        let mut result = Box::pin(retry_provider_request(request.call(), &options));
        assert!(poll!(&mut result).is_pending());
        advance(999).await;
        assert!(poll!(&mut result).is_pending());
        assert_eq!(request.times(), 1);
        advance(1).await;

        assert_eq!(result.await.unwrap(), "ok");
        assert_eq!(request.times(), 2);
    }

    #[tokio::test]
    async fn does_not_retry_errors_the_provider_marks_as_non_retryable() {
        let error = provider_error(Some(429.0), &[("x-should-retry", "false")]);
        let request = Request::new(vec![Err(error.clone())]);

        let options = ProviderRetryOptions {
            max_retries: Some(2.0),
            ..ProviderRetryOptions::default()
        };
        let result = retry_provider_request(request.call(), &options).await;
        assert!(is_same(&result.unwrap_err(), &error));
        assert_eq!(request.times(), 1);
    }

    #[tokio::test]
    async fn does_not_retry_statuses_listed_in_noretrystatuses() {
        let error = provider_error(Some(504.0), &[("retry-after-ms", "0")]);
        let request = Request::new(vec![Err(error.clone())]);

        let options = ProviderRetryOptions {
            max_retries: Some(2.0),
            no_retry_statuses: Some(vec![504.0]),
            ..ProviderRetryOptions::default()
        };
        let result = retry_provider_request(request.call(), &options).await;
        assert!(is_same(&result.unwrap_err(), &error));
        assert_eq!(request.times(), 1);
    }

    #[tokio::test]
    async fn rejects_a_provider_requested_retry_delay_above_the_limit() {
        let request = Request::new(vec![Err(provider_error(
            Some(429.0),
            &[("retry-after", "277403")],
        ))]);

        let options = ProviderRetryOptions {
            max_retries: Some(1.0),
            max_retry_delay_ms: Some(1000.0),
            ..ProviderRetryOptions::default()
        };
        let error = retry_provider_request(request.call(), &options)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Server requested 277403s retry delay (max: 1s)"),
            "{error}"
        );
        assert_eq!(request.times(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn allows_disabling_the_provider_requested_retry_delay_cap() {
        let request = Request::new(vec![
            Err(provider_error(Some(429.0), &[("retry-after", "2")])),
            Ok("ok".to_owned()),
        ]);

        let options = ProviderRetryOptions {
            max_retries: Some(1.0),
            max_retry_delay_ms: Some(0.0),
            ..ProviderRetryOptions::default()
        };
        let mut result = Box::pin(retry_provider_request(request.call(), &options));
        assert!(poll!(&mut result).is_pending());
        advance(1999).await;
        assert!(poll!(&mut result).is_pending());
        assert_eq!(request.times(), 1);
        advance(1).await;

        assert_eq!(result.await.unwrap(), "ok");
        assert_eq!(request.times(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn aborts_a_provider_requested_retry_delay() {
        let controller = AbortController::new();
        let request = Request::new(vec![Err(provider_error(
            Some(429.0),
            &[("retry-after", "277403")],
        ))]);

        let options = ProviderRetryOptions {
            max_retries: Some(2.0),
            max_retry_delay_ms: Some(0.0),
            signal: Some(controller.signal().clone()),
            ..ProviderRetryOptions::default()
        };
        let mut result = Box::pin(retry_provider_request(request.call(), &options));
        assert!(poll!(&mut result).is_pending());
        advance(0).await;
        assert_eq!(request.times(), 1);
        // Upstream also checks `vi.getTimerCount()` is 1 here and 0 after the abort. Tokio has no timer count; the
        // pending future is the one timer, and it ends with the abort.
        assert!(poll!(&mut result).is_pending());

        controller.abort(None);

        let error = result.await.unwrap_err();
        assert_eq!(error.name(), "AbortError");
        assert_eq!(request.times(), 1);
    }
}

// #12376
mod provider_request_error_responses {
    use super::*;

    #[tokio::test]
    async fn reports_each_failed_attempt_s_status_and_headers_before_retrying() {
        let responses: Arc<Mutex<Vec<ProviderResponse>>> = Arc::default();
        let request = Request::new(vec![
            Err(provider_error(Some(429.0), &[("retry-after-ms", "0")])),
            Err(provider_error(Some(503.0), &[("retry-after-ms", "0")])),
            Ok("ok".to_owned()),
        ]);

        let options = ProviderRetryOptions {
            max_retries: Some(2.0),
            on_error_response: record(&responses),
            ..ProviderRetryOptions::default()
        };
        let result = retry_provider_request(request.call(), &options).await;

        assert_eq!(result.unwrap(), "ok");
        assert_eq!(
            *responses.lock(),
            [
                response(429.0, &[("retry-after-ms", "0")]),
                response(503.0, &[("retry-after-ms", "0")]),
            ]
        );
    }

    #[tokio::test]
    async fn reports_the_final_non_retryable_failure() {
        let responses: Arc<Mutex<Vec<ProviderResponse>>> = Arc::default();
        let error = provider_error(Some(400.0), &[("x-request-id", "req-1")]);
        let request = Request::new(vec![Err(error.clone())]);

        let options = ProviderRetryOptions {
            max_retries: Some(2.0),
            on_error_response: record(&responses),
            ..ProviderRetryOptions::default()
        };
        let result = retry_provider_request(request.call(), &options).await;
        assert!(is_same(&result.unwrap_err(), &error));
        assert_eq!(
            *responses.lock(),
            [response(400.0, &[("x-request-id", "req-1")])]
        );
    }

    #[tokio::test]
    async fn does_not_report_failures_without_an_http_status() {
        let responses: Arc<Mutex<Vec<ProviderResponse>>> = Arc::default();
        let request = Request::new(vec![Err(plain_error("Connection error."))]);

        let options = ProviderRetryOptions {
            on_error_response: record(&responses),
            ..ProviderRetryOptions::default()
        };
        let error = retry_provider_request(request.call(), &options)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Connection error."));
        assert!(responses.lock().is_empty());
    }

    #[tokio::test]
    async fn fails_the_request_with_the_callback_s_error_when_the_callback_throws() {
        let request = Request::new(vec![Err(provider_error(
            Some(429.0),
            &[("retry-after-ms", "0")],
        ))]);

        let options = ProviderRetryOptions {
            max_retries: Some(2.0),
            on_error_response: Some(Box::new(|_| {
                Box::pin(async { Err("callback failed".into()) })
            })),
            ..ProviderRetryOptions::default()
        };
        let error = retry_provider_request(request.call(), &options)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("callback failed"));
        assert_eq!(request.times(), 1);
    }

    #[tokio::test]
    async fn does_not_report_a_failure_after_the_request_was_aborted() {
        let controller = Arc::new(AbortController::new());
        let responses: Arc<Mutex<Vec<ProviderResponse>>> = Arc::default();
        let request_controller = controller.clone();
        let request = move || {
            request_controller.abort(None);
            std::future::ready(Err::<String, _>(provider_error(Some(429.0), &[])))
        };

        let options = ProviderRetryOptions {
            signal: Some(controller.signal().clone()),
            on_error_response: record(&responses),
            ..ProviderRetryOptions::default()
        };
        let error = retry_provider_request(request, &options).await.unwrap_err();
        assert_eq!(error.name(), "AbortError");
        assert!(responses.lock().is_empty());
    }
}
