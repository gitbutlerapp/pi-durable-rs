//! Port of packages/ai/src/api/classifier-shared.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream throws an `Error` with a message where a response is malformed. Rust returns a [`ClassifierError`]:
//!   [`ClassifierError::Message`] for those, [`ClassifierError::Request`] for what `postJsonRequest` throws.
//! - Rust only: [`normalize_classifier_error`] is `normalizeProviderError` of the thrown error. A
//!   [`JsonHttpError`] carries upstream's `status` and `body` fields, which `normalizeProviderError` reads from any
//!   error object; Rust reads them only from an [`SdkError`], so it is converted to one.
//! - `requiredNumber(label, value: unknown, field)` and the parsers take a JSON value, `None` for `undefined`.

use serde_json::Value;

use crate::api::json_request::{JsonHttpError, JsonRequestError, post_json_request};
use crate::models::calculate_cost;
use crate::types::{ClassifierModel, ClassifierOptions, Usage, UsageCost};
use crate::utils::error_body::{
    NormalizedProviderError, SdkError, SdkErrorValue, normalize_provider_error,
};

pub use crate::api::json_request::is_record;

/// An HTTP failure in the shape `retryProviderRequest` and `normalizeProviderError` understand.
pub type ClassifierHttpError = JsonHttpError;

/// What a classifier request throws.
#[derive(Debug, thiserror::Error)]
pub enum ClassifierError {
    /// `throw new Error(message)`.
    #[error("{0}")]
    Message(String),
    /// What `postClassifierRequest` throws.
    #[error("{0}")]
    Request(#[from] JsonRequestError),
}

impl From<String> for ClassifierError {
    fn from(message: String) -> Self {
        Self::Message(message)
    }
}

/// `normalizeProviderError(error)` for an error a classifier request threw.
pub fn normalize_classifier_error(error: &ClassifierError) -> NormalizedProviderError {
    match error {
        ClassifierError::Request(JsonRequestError::Http(error)) => {
            let sdk_error = SdkError {
                name: error.name.to_owned(),
                message: error.message.clone(),
                status: error.status,
                body: Some(SdkErrorValue::Json(Value::String(error.body.clone()))),
                ..SdkError::default()
            };
            normalize_provider_error(&sdk_error)
        }
        ClassifierError::Request(
            JsonRequestError::Fetch(error) | JsonRequestError::Hook(error),
        ) => normalize_provider_error(error.as_ref()),
        error => normalize_provider_error(error as &(dyn std::error::Error + 'static)),
    }
}

pub fn required_number(
    label: &str,
    value: Option<&Value>,
    field: &str,
) -> Result<f64, ClassifierError> {
    match value.and_then(Value::as_f64) {
        Some(value) if value.is_finite() => Ok(value),
        _ => Err(ClassifierError::Message(format!(
            "{label} returned an invalid {field}"
        ))),
    }
}

/// Posts one JSON classifier request with bearer auth, `onPayload`/`onResponse` hooks, a fresh
/// timeout per attempt, and provider retries. Returns the parsed response body; throws on failure.
/// `noRetryStatuses` lists HTTP statuses that fail at once although they are normally retried.
pub async fn post_classifier_request(
    label: &str,
    url: &url::Url,
    model: &ClassifierModel,
    body: Value,
    options: Option<&ClassifierOptions>,
    no_retry_statuses: Option<&[f64]>,
) -> Result<Value, ClassifierError> {
    Ok(post_json_request(
        label,
        url,
        model,
        body,
        options.map(|options| &options.base),
        no_retry_statuses,
    )
    .await?)
}

fn token_count(value: Option<&Value>) -> f64 {
    match value.and_then(Value::as_f64) {
        Some(value) if value.is_finite() && value > 0.0 => value,
        _ => 0.0,
    }
}

/// Usage from a `{ input_tokens, output_tokens }` object, priced from the model catalog like chat
/// usage. A missing or malformed usage object leaves the result without usage instead of failing it.
/// `input_tokens_details.cached_tokens` and `cache_write_tokens` are included in `input_tokens`, as
/// in the Responses API, so they are split out of `input`.
pub fn parse_classifier_usage(value: Option<&Value>, model: &ClassifierModel) -> Option<Usage> {
    let value = value.filter(|value| is_record(value))?;
    if value.get("input_tokens").is_none() && value.get("output_tokens").is_none() {
        return None;
    }
    let total_input = token_count(value.get("input_tokens"));
    let output = token_count(value.get("output_tokens"));
    let details = value
        .get("input_tokens_details")
        .filter(|details| is_record(details));
    let cache_read =
        token_count(details.and_then(|details| details.get("cached_tokens"))).min(total_input);
    let cache_write = token_count(details.and_then(|details| details.get("cache_write_tokens")))
        .min(total_input - cache_read);
    let mut usage = Usage {
        input: total_input - cache_read - cache_write,
        output,
        cache_read,
        cache_write,
        total_tokens: total_input + output,
        cost: UsageCost::default(),
        ..Usage::default()
    };
    calculate_cost(model, &mut usage);
    Some(usage)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn splits_cached_tokens_out_of_the_input() {
        let usage = parse_classifier_usage(
            Some(&json!({
                "input_tokens": 100,
                "output_tokens": 5,
                "input_tokens_details": { "cached_tokens": 30, "cache_write_tokens": 90 },
            })),
            &ClassifierModel::default(),
        )
        .unwrap();
        assert_eq!(
            (
                usage.input,
                usage.cache_read,
                usage.cache_write,
                usage.total_tokens
            ),
            (0.0, 30.0, 70.0, 105.0)
        );
        assert_eq!(
            parse_classifier_usage(Some(&json!({ "cost": 1 })), &ClassifierModel::default()),
            None
        );
        assert_eq!(
            required_number("API", Some(&json!("1")), "score")
                .unwrap_err()
                .to_string(),
            "API returned an invalid score"
        );
    }
}
