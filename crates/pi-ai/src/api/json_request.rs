//! Port of packages/ai/src/api/json-request.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream throws an `Error` with `status`, `headers` and `body` fields for an HTTP failure or a timeout, and lets
//!   any other error through. Rust returns a [`JsonRequestError`]: [`JsonHttpError`] carries the fields, and the
//!   other variants are the missing API key, a failed `fetch` or body read, a body that is no JSON, a throwing
//!   `onPayload` or `onResponse`, and the errors of `retryProviderRequest`. A hook's error is retried when its type is
//!   one of this crate's provider errors with a retryable status (`thrown_provider_error_fields`), as upstream
//!   retries a thrown error by its `status` and `headers`.
//! - `fetch` takes no signal in Rust: each attempt races the request and its body against the combined signal.
//! - `isRecord(unknown)` takes a JSON value.

use std::fmt;

use serde_json::Value;

use crate::auth::resolve::timeout_signal;
use crate::models::calculate_cost;
use crate::types::{
    BaseModel, ProviderError, ProviderHeaders, ProviderRequestOptions, ProviderResponse, Usage,
    UsageCost, UsageKeyOrder, global_fetch,
};
use crate::utils::headers::{headers_to_record, provider_headers_to_record};
use crate::utils::identity::{ClientIdentityTarget, get_identity_headers};
use crate::utils::json_parse::{JsonSyntaxError, json_parse};
use crate::utils::provider_retry::{
    AsProviderError, ProviderErrorFields, ProviderRetryError, ProviderRetryOptions,
    retry_provider_request, thrown_provider_error_fields,
};

/// An HTTP failure in the shape `retryProviderRequest` and `normalizeProviderError` understand.
#[derive(Clone, Debug)]
pub struct JsonHttpError {
    /// The error's `name`: `Error`, or `TimeoutError` for a timed out attempt.
    pub name: &'static str,
    pub message: String,
    pub status: Option<f64>,
    pub headers: Option<http::HeaderMap>,
    pub body: String,
}

impl fmt::Display for JsonHttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JsonHttpError {}

/// Why [`post_json_request`] failed.
#[derive(Debug, thiserror::Error)]
pub enum JsonRequestError {
    #[error("No API key for provider: {0}")]
    MissingApiKey(String),
    #[error("{0}")]
    Http(Box<JsonHttpError>),
    /// `fetch` rejected, or the response body could not be read.
    #[error("{0}")]
    Fetch(ProviderError),
    /// The response body is no JSON: the `SyntaxError` of `response.json()`.
    #[error("{0}")]
    Json(JsonSyntaxError),
    /// The caller's signal aborted.
    #[error("Request aborted")]
    Aborted,
    /// The provider asked for a retry delay above `maxRetryDelayMs`.
    #[error("{0}")]
    RetryDelay(String),
    /// `onPayload` or `onResponse` threw.
    #[error("{0}")]
    Hook(ProviderError),
}

impl AsProviderError for JsonRequestError {
    fn as_provider_error(&self) -> Option<ProviderErrorFields<'_>> {
        match self {
            JsonRequestError::Http(error) => Some(ProviderErrorFields {
                status: error.status,
                headers: error.headers.as_ref(),
            }),
            // A hook's throw is retried as upstream retries it: by the shape of the thrown error, such as an SDK
            // `APIError` with status 429 thrown from `onResponse`.
            JsonRequestError::Hook(error) => thrown_provider_error_fields(error.as_ref()),
            _ => None,
        }
    }
}

/// `isRecord(value)`: a JSON object.
pub fn is_record(value: &Value) -> bool {
    value.is_object()
}

fn http_error(label: &str, status: f64, headers: http::HeaderMap, body: String) -> JsonHttpError {
    JsonHttpError {
        name: "Error",
        message: format!("{label} returned {}", pi_js::number_to_string(status)),
        status: Some(status),
        headers: Some(headers),
        body,
    }
}

fn timeout_error(timeout_ms: f64) -> JsonHttpError {
    JsonHttpError {
        name: "TimeoutError",
        message: format!(
            "Request timed out after {}ms",
            pi_js::number_to_string(timeout_ms)
        ),
        status: None,
        headers: None,
        body: String::new(),
    }
}

fn finite_non_negative(value: Option<&Value>) -> f64 {
    match value.and_then(Value::as_f64) {
        Some(value) if value.is_finite() && value >= 0.0 => value,
        _ => 0.0,
    }
}

fn to_provider_headers<'a>(
    headers: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> ProviderHeaders {
    headers
        .into_iter()
        .map(|(name, value)| (name.clone(), Some(value.clone())))
        .collect()
}

/// Posts one JSON provider request with bearer auth, `onPayload`/`onResponse` hooks, a fresh
/// timeout per attempt, and provider retries. Returns the parsed response body; throws on failure.
/// `noRetryStatuses` lists HTTP statuses that fail at once although they are normally retried.
pub async fn post_json_request<TModel: BaseModel>(
    label: &str,
    url: &url::Url,
    model: &TModel,
    body: Value,
    options: Option<&ProviderRequestOptions<TModel>>,
    no_retry_statuses: Option<&[f64]>,
) -> Result<Value, JsonRequestError> {
    let Some(options) = options.filter(|options| {
        options
            .api_key
            .as_deref()
            .is_some_and(|api_key| !api_key.is_empty())
    }) else {
        return Err(JsonRequestError::MissingApiKey(model.provider().to_owned()));
    };
    let api_key = options.api_key.clone().unwrap_or_default();
    let mut payload = body;
    if let Some(on_payload) = &options.on_payload
        && let Some(transformed) = on_payload(payload.clone(), model)
            .await
            .map_err(JsonRequestError::Hook)?
    {
        payload = transformed;
    }
    let request_fetch = options.fetch.clone().unwrap_or_else(global_fetch);
    let identity_headers = to_provider_headers(&get_identity_headers(
        &ClientIdentityTarget {
            provider: model.provider(),
            base_url: model.base_url(),
        },
        options.identity.as_ref(),
    ));
    let auth_headers: ProviderHeaders = [
        (
            "authorization".to_owned(),
            Some(format!("Bearer {api_key}")),
        ),
        (
            "content-type".to_owned(),
            Some("application/json".to_owned()),
        ),
    ]
    .into_iter()
    .collect();
    let model_headers = model.headers().map(to_provider_headers);
    let headers = provider_headers_to_record(&[
        Some(&identity_headers),
        Some(&auth_headers),
        model_headers.as_ref(),
        options.headers.as_ref(),
    ])
    .unwrap_or_default();
    let body_text = pi_js::stringify(&payload);

    let attempt = || {
        let request_fetch = request_fetch.clone();
        let headers = headers.clone();
        let body_text = body_text.clone();
        async move {
            let timeout_signal = options
                .timeout_ms
                .map(|timeout_ms| timeout_signal(timeout_ms.max(0.0) as u64));
            let signal = match (&options.signal, &timeout_signal) {
                (Some(signal), Some(timeout_signal)) => Some(pi_js::AbortSignal::any(&[
                    signal.clone(),
                    timeout_signal.clone(),
                ])),
                (signal, timeout_signal) => signal.clone().or_else(|| timeout_signal.clone()),
            };
            let send = async {
                let mut request = reqwest::Request::new(reqwest::Method::POST, url.clone());
                for (name, value) in &headers {
                    let name = http::HeaderName::from_bytes(name.as_bytes())
                        .map_err(|error| JsonRequestError::Fetch(Box::new(error)))?;
                    let value = http::HeaderValue::from_str(value)
                        .map_err(|error| JsonRequestError::Fetch(Box::new(error)))?;
                    request.headers_mut().append(name, value);
                }
                *request.body_mut() = Some(body_text.into());
                let next = request_fetch(request)
                    .await
                    .map_err(JsonRequestError::Fetch)?;
                let status = f64::from(next.status().as_u16());
                let response_headers = next.headers().clone();
                // Reported before the body is read, so a body that fails to arrive still reports its status.
                if let Some(on_response) = &options.on_response {
                    on_response(
                        ProviderResponse {
                            status,
                            headers: headers_to_record(&response_headers),
                        },
                        model,
                    )
                    .await
                    .map_err(JsonRequestError::Hook)?;
                }
                let ok = next.status().is_success();
                let text = next
                    .text()
                    .await
                    .map_err(|error| JsonRequestError::Fetch(Box::new(error)))?;
                if !ok {
                    return Err(JsonRequestError::Http(Box::new(http_error(
                        label,
                        status,
                        response_headers,
                        text,
                    ))));
                }
                json_parse(&text).map_err(JsonRequestError::Json)
            };
            let result = match &signal {
                None => send.await,
                Some(signal) => tokio::select! {
                    result = send => result,
                    () = signal.wait() => Err(JsonRequestError::Aborted),
                },
            };
            result.map_err(|error| {
                if timeout_signal
                    .as_ref()
                    .is_some_and(pi_js::AbortSignal::aborted)
                    && !options
                        .signal
                        .as_ref()
                        .is_some_and(pi_js::AbortSignal::aborted)
                {
                    return JsonRequestError::Http(Box::new(timeout_error(
                        options.timeout_ms.unwrap_or_default(),
                    )));
                }
                error
            })
        }
    };
    retry_provider_request(
        attempt,
        &ProviderRetryOptions {
            max_retries: Some(options.max_retries.unwrap_or(2.0)),
            max_retry_delay_ms: options.max_retry_delay_ms,
            signal: options.signal.clone(),
            no_retry_statuses: no_retry_statuses.map(<[f64]>::to_vec),
            on_error_response: None,
        },
    )
    .await
    .map_err(|error| match error {
        ProviderRetryError::Request(error) => error,
        ProviderRetryError::Aborted => JsonRequestError::Aborted,
        ProviderRetryError::RetryDelay(message) => JsonRequestError::RetryDelay(message),
        ProviderRetryError::OnErrorResponse(error) => JsonRequestError::Fetch(error),
    })
}

/// Parses a canonical pi `Usage` object returned by `pi-decision` / `pi-image` backends.
/// Trusts a provider-reported `cost.total` when present; otherwise computes cost from the model catalog.
pub fn parse_pi_usage<M: BaseModel + ?Sized>(value: &Value, model: &M) -> Option<Usage> {
    let value = value.as_object()?;
    let has_tokens = value.get("input").is_some_and(Value::is_number)
        || value.get("output").is_some_and(Value::is_number);
    let raw_cost = value.get("cost").and_then(Value::as_object);
    let has_provider_cost = raw_cost.is_some_and(|raw_cost| {
        raw_cost
            .get("total")
            .and_then(Value::as_f64)
            .is_some_and(f64::is_finite)
    });
    if !has_tokens && !has_provider_cost {
        return None;
    }
    let input = finite_non_negative(value.get("input"));
    let output = finite_non_negative(value.get("output"));
    let cache_read = finite_non_negative(value.get("cacheRead"));
    let cache_write = finite_non_negative(value.get("cacheWrite"));
    let total_tokens = match value.get("totalTokens").and_then(Value::as_f64) {
        Some(total_tokens) if total_tokens.is_finite() && total_tokens >= 0.0 => total_tokens,
        _ => input + output + cache_read + cache_write,
    };
    let optional_split = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_f64)
            .filter(|split| split.is_finite() && *split >= 0.0)
    };
    let mut usage = Usage {
        input,
        output,
        cache_read,
        cache_write,
        // Optional splits stay undefined when the backend does not report them.
        reasoning: optional_split("reasoning"),
        image_output: optional_split("imageOutput"),
        total_tokens,
        cost: UsageCost::default(),
        key_order: UsageKeyOrder::splits_before_total(),
        ..Usage::default()
    };
    match raw_cost.filter(|_| has_provider_cost) {
        Some(raw_cost) => {
            usage.cost = UsageCost {
                input: finite_non_negative(raw_cost.get("input")),
                output: finite_non_negative(raw_cost.get("output")),
                cache_read: finite_non_negative(raw_cost.get("cacheRead")),
                cache_write: finite_non_negative(raw_cost.get("cacheWrite")),
                total: finite_non_negative(raw_cost.get("total")),
                total_from_provider: raw_cost.get("totalFromProvider").and_then(Value::as_bool),
            };
        }
        None => {
            calculate_cost(model, &mut usage);
        }
    }
    Some(usage)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parking_lot::Mutex;
    use serde_json::json;

    use super::*;
    use crate::types::{FetchFunction, Model};

    fn model() -> Model {
        serde_json::from_value(json!({
            "id": "pi-test",
            "name": "Pi Test",
            "api": "pi-decision",
            "provider": "pi",
            "baseUrl": "http://127.0.0.1:9",
            "reasoning": false,
            "input": ["text"],
            "cost": { "input": 1, "output": 2, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 1000,
            "maxTokens": 100,
            "headers": { "X-Model": "m" },
        }))
        .unwrap()
    }

    fn respond(
        responses: Vec<(u16, &'static str)>,
    ) -> (FetchFunction, Arc<Mutex<Vec<reqwest::Request>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let remaining = Arc::new(Mutex::new(responses));
        let seen_by_fetch = seen.clone();
        let fetch: FetchFunction = Arc::new(move |request: reqwest::Request| {
            seen_by_fetch.lock().push(request);
            let (status, body) = remaining.lock().remove(0);
            Box::pin(async move {
                let response = http::Response::builder()
                    .status(status)
                    .header("retry-after-ms", "0")
                    .body(body)
                    .unwrap();
                Ok(reqwest::Response::from(response))
            })
        });
        (fetch, seen)
    }

    #[tokio::test]
    async fn posts_json_with_bearer_auth_and_retries_server_errors() {
        let (fetch, seen) = respond(vec![(500, "busy"), (200, r#"{"ok":true}"#)]);
        let options = ProviderRequestOptions::<Model> {
            api_key: Some("key".to_owned()),
            fetch: Some(fetch),
            ..ProviderRequestOptions::default()
        };
        let url = url::Url::parse("http://127.0.0.1:9/v1/decide").unwrap();
        let value = post_json_request(
            "Pi",
            &url,
            &model(),
            json!({ "a": 1.0 }),
            Some(&options),
            None,
        )
        .await
        .unwrap();
        assert_eq!(value, json!({ "ok": true }));
        let seen = seen.lock();
        assert_eq!(seen.len(), 2);
        let headers = seen[0].headers();
        assert_eq!(headers["authorization"], "Bearer key");
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["x-model"], "m");
        assert_eq!(
            seen[0].body().and_then(reqwest::Body::as_bytes),
            Some(&b"{\"a\":1}"[..])
        );
    }

    #[tokio::test]
    async fn fails_with_the_status_and_body_and_without_a_key() {
        let (fetch, _) = respond(vec![(400, "bad")]);
        let options = ProviderRequestOptions::<Model> {
            api_key: Some("key".to_owned()),
            fetch: Some(fetch),
            ..ProviderRequestOptions::default()
        };
        let url = url::Url::parse("http://127.0.0.1:9/v1/decide").unwrap();
        let JsonRequestError::Http(error) =
            post_json_request("Pi", &url, &model(), json!({}), Some(&options), None)
                .await
                .unwrap_err()
        else {
            panic!("expected an HTTP error");
        };
        assert_eq!(error.message, "Pi returned 400");
        assert_eq!(error.status, Some(400.0));
        assert_eq!(error.body, "bad");

        let error = post_json_request("Pi", &url, &model(), json!({}), None, None)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "No API key for provider: pi");
    }

    /// Upstream retries an error `onResponse` throws when its shape is a provider error with a retryable status, such
    /// as the Anthropic SDK's `RateLimitError`; a throw of any other error fails at once.
    #[tokio::test]
    async fn retries_a_hook_error_with_a_retryable_status() {
        use crate::api::anthropic_messages::AnthropicApiError;

        let url = url::Url::parse("http://127.0.0.1:9/v1/decide").unwrap();
        let hook_calls = Arc::new(Mutex::new(0));
        let on_response = |rate_limited: bool| -> crate::types::OnResponse<Model> {
            let hook_calls = hook_calls.clone();
            Arc::new(move |_response, _model| {
                let call = {
                    let mut calls = hook_calls.lock();
                    *calls += 1;
                    *calls
                };
                Box::pin(async move {
                    if call > 1 {
                        return Ok(());
                    }
                    if !rate_limited {
                        return Err("hook failed".into());
                    }
                    let mut headers = http::HeaderMap::new();
                    headers.insert("retry-after-ms", http::HeaderValue::from_static("0"));
                    Err(Box::new(AnthropicApiError::generate(
                        429.0,
                        Some(
                            json!({ "type": "error", "error": { "type": "rate_limit_error", "message": "slow down" } }),
                        ),
                        None,
                        headers,
                    )) as crate::types::ProviderError)
                })
            })
        };

        let (fetch, seen) = respond(vec![(200, r#"{"ok":1}"#), (200, r#"{"ok":2}"#)]);
        let options = ProviderRequestOptions::<Model> {
            api_key: Some("key".to_owned()),
            fetch: Some(fetch),
            on_response: Some(on_response(true)),
            ..ProviderRequestOptions::default()
        };
        let value = post_json_request("Pi", &url, &model(), json!({}), Some(&options), None)
            .await
            .unwrap();
        assert_eq!(value, json!({ "ok": 2 }));
        assert_eq!(seen.lock().len(), 2);

        *hook_calls.lock() = 0;
        let (fetch, seen) = respond(vec![(200, r#"{"ok":1}"#), (200, r#"{"ok":2}"#)]);
        let options = ProviderRequestOptions::<Model> {
            api_key: Some("key".to_owned()),
            fetch: Some(fetch),
            on_response: Some(on_response(false)),
            ..ProviderRequestOptions::default()
        };
        let error = post_json_request("Pi", &url, &model(), json!({}), Some(&options), None)
            .await
            .unwrap_err();
        assert!(matches!(error, JsonRequestError::Hook(_)));
        assert_eq!(error.to_string(), "hook failed");
        assert_eq!(seen.lock().len(), 1);
    }

    #[test]
    fn parses_pi_usage() {
        let usage =
            parse_pi_usage(&json!({ "input": 1000000, "output": 1000000 }), &model()).unwrap();
        assert_eq!(usage.total_tokens, 2_000_000.0);
        assert_eq!(usage.cost.total, 3.0);
        assert_eq!(usage.reasoning, None);

        let usage = parse_pi_usage(
            &json!({ "input": 1, "reasoning": 2, "cost": { "total": 0.5, "totalFromProvider": true } }),
            &model(),
        )
        .unwrap();
        assert_eq!(usage.reasoning, Some(2.0));
        assert_eq!(usage.cost.total, 0.5);
        assert_eq!(usage.cost.total_from_provider, Some(true));
        assert_eq!(parse_pi_usage(&json!({ "cost": {} }), &model()), None);
        assert_eq!(parse_pi_usage(&json!([1]), &model()), None);
    }
}
