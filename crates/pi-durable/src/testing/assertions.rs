//! Port of packages/durable/src/testing/assertions.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `ExpectLike` is a trait with the matchers the adapter calls, each taking the actual value, instead of a function
//!   that returns a matcher object. [`AssertExpect`] implements it for Rust's test harness: a failed matcher panics,
//!   as `assert!` does.
//! - Values are JSON (`testing/types.rs`). `toBe` compares primitives as `Object.is` does and containers by value,
//!   since JSON values have no identity; `toEqual` and `toMatchObject` compare numbers by value, so `1` equals `1.0`.

use std::sync::Arc;

use async_trait::async_trait;
use chord::json::JsonValue;
use futures::future::BoxFuture;
use pi_js::AbortReason;

use crate::errors::error_message;
use crate::testing::types::StorageConformanceAssertions;

/// The matchers of a Vitest/Jest-compatible `expect(actual, message)` that the adapter uses.
#[async_trait]
pub trait ExpectLike: Send + Sync {
    fn to_be_truthy(&self, actual: bool, message: Option<&str>);
    fn to_be(&self, actual: &JsonValue, expected: &JsonValue);
    fn to_be_greater_than(&self, actual: f64, expected: f64);
    fn to_equal(&self, actual: &JsonValue, expected: &JsonValue);
    fn to_match_object(&self, actual: &JsonValue, expected: &JsonValue);
    /// `expect(operation).rejects.toThrow(expected)`: the operation fails with an error whose message includes
    /// `expected`, or with any error when `expected` is `None`.
    async fn rejects_to_throw(
        &self,
        operation: BoxFuture<'_, Result<(), AbortReason>>,
        expected: Option<&str>,
    );
}

/// JSON equality with numbers compared by value, as JavaScript compares them.
pub fn json_equal(actual: &JsonValue, expected: &JsonValue) -> bool {
    match (actual, expected) {
        (JsonValue::Number(actual), JsonValue::Number(expected)) => {
            actual.as_f64() == expected.as_f64()
        }
        (JsonValue::Array(actual), JsonValue::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| json_equal(actual, expected))
        }
        (JsonValue::Object(actual), JsonValue::Object(expected)) => {
            actual.len() == expected.len()
                && expected.iter().all(|(key, expected)| {
                    actual
                        .get(key)
                        .is_some_and(|actual| json_equal(actual, expected))
                })
        }
        (actual, expected) => actual == expected,
    }
}

/// `toMatchObject`: every property of an expected object is in the actual object and matches, recursively; arrays
/// match element by element and have the same length; other values are equal.
pub fn matches_object(actual: &JsonValue, expected: &JsonValue) -> bool {
    match (actual, expected) {
        (JsonValue::Object(actual), JsonValue::Object(expected)) => {
            expected.iter().all(|(key, expected)| {
                actual
                    .get(key)
                    .is_some_and(|actual| matches_object(actual, expected))
            })
        }
        (JsonValue::Array(actual), JsonValue::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches_object(actual, expected))
        }
        (actual, expected) => json_equal(actual, expected),
    }
}

fn show(value: &JsonValue) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

/// `expect` of Rust's test harness: a failed matcher panics with both values.
#[derive(Debug, Clone, Copy, Default)]
pub struct AssertExpect;

#[async_trait]
impl ExpectLike for AssertExpect {
    fn to_be_truthy(&self, actual: bool, message: Option<&str>) {
        assert!(
            actual,
            "{}",
            message.unwrap_or("expected value to be truthy")
        );
    }

    fn to_be(&self, actual: &JsonValue, expected: &JsonValue) {
        assert!(
            json_equal(actual, expected),
            "expected {} to be {}",
            show(actual),
            show(expected)
        );
    }

    fn to_be_greater_than(&self, actual: f64, expected: f64) {
        assert!(
            actual > expected,
            "expected {actual} to be greater than {expected}"
        );
    }

    fn to_equal(&self, actual: &JsonValue, expected: &JsonValue) {
        assert!(
            json_equal(actual, expected),
            "expected {} to equal {}",
            show(actual),
            show(expected)
        );
    }

    fn to_match_object(&self, actual: &JsonValue, expected: &JsonValue) {
        assert!(
            matches_object(actual, expected),
            "expected {} to match object {}",
            show(actual),
            show(expected)
        );
    }

    async fn rejects_to_throw(
        &self,
        operation: BoxFuture<'_, Result<(), AbortReason>>,
        expected: Option<&str>,
    ) {
        match operation.await {
            Ok(()) => panic!("promise resolved instead of rejecting"),
            Err(error) => {
                if let Some(expected) = expected {
                    let message = error_message(&error);
                    assert!(
                        message.contains(expected),
                        "expected error message {message:?} to include {expected:?}"
                    );
                }
            }
        }
    }
}

struct ExpectAssertions {
    expect: Arc<dyn ExpectLike>,
}

#[async_trait]
impl StorageConformanceAssertions for ExpectAssertions {
    fn ok(&self, value: bool, message: Option<&str>) {
        self.expect.to_be_truthy(value, message);
    }

    fn strict_equal(&self, actual: &JsonValue, expected: &JsonValue) {
        self.expect.to_be(actual, expected);
    }

    fn deep_equal(&self, actual: &JsonValue, expected: &JsonValue) {
        self.expect.to_equal(actual, expected);
    }

    fn partial_deep_equal(&self, actual: &JsonValue, expected: &JsonValue) {
        self.expect.to_match_object(actual, expected);
    }

    fn greater_than(&self, actual: f64, expected: f64) {
        self.expect.to_be_greater_than(actual, expected);
    }

    async fn rejects(
        &self,
        operation: BoxFuture<'_, Result<(), AbortReason>>,
        message_includes: &str,
    ) {
        self.expect
            .rejects_to_throw(operation, Some(message_includes))
            .await;
    }
}

/// Adapts a Vitest/Jest-compatible `expect` function without importing either runner.
pub fn create_expect_assertions(
    expect: Arc<dyn ExpectLike>,
) -> Arc<dyn StorageConformanceAssertions> {
    Arc::new(ExpectAssertions { expect })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::StorageRequestError;
    use futures::FutureExt;
    use serde_json::json;

    #[test]
    fn json_equal_compares_numbers_by_value() {
        assert!(json_equal(
            &json!({ "a": [1, 2.0] }),
            &json!({ "a": [1.0, 2] })
        ));
        assert!(!json_equal(
            &json!({ "a": 1 }),
            &json!({ "a": 1, "b": null })
        ));
        assert!(!json_equal(&json!([1]), &json!([1, 2])));
    }

    #[test]
    fn matches_object_checks_a_subset_of_properties() {
        let actual = json!({ "id": 2, "kind": "m", "data": { "x": 1, "y": [{ "z": 1, "w": 2 }] } });
        assert!(matches_object(&actual, &json!({ "kind": "m" })));
        assert!(matches_object(
            &actual,
            &json!({ "data": { "y": [{ "z": 1 }] } })
        ));
        assert!(!matches_object(&actual, &json!({ "data": { "y": [] } })));
        assert!(!matches_object(&actual, &json!({ "missing": null })));
    }

    #[tokio::test]
    async fn the_adapter_passes_matching_values() {
        let assertions = create_expect_assertions(Arc::new(AssertExpect));
        assertions.ok(true, Some("is true"));
        assertions.strict_equal(&json!(3), &json!(3.0));
        assertions.deep_equal(&json!({ "a": [1] }), &json!({ "a": [1] }));
        assertions.partial_deep_equal(&json!({ "a": 1, "b": 2 }), &json!({ "b": 2 }));
        assertions.greater_than(2.0, 1.0);
        assertions
            .rejects(
                async {
                    Err(AbortReason::error(StorageRequestError::new(
                        "Unknown conversation: 9",
                    )))
                }
                .boxed(),
                "Unknown conversation",
            )
            .await;
    }

    #[test]
    #[should_panic(expected = "Expected value to be defined")]
    fn ok_fails_with_its_message() {
        create_expect_assertions(Arc::new(AssertExpect))
            .ok(false, Some("Expected value to be defined"));
    }

    #[test]
    #[should_panic(expected = "to equal")]
    fn deep_equal_fails_on_a_difference() {
        create_expect_assertions(Arc::new(AssertExpect))
            .deep_equal(&json!({ "a": 1 }), &json!({ "a": 2 }));
    }

    #[tokio::test]
    #[should_panic(expected = "promise resolved instead of rejecting")]
    async fn rejects_fails_when_the_operation_succeeds() {
        create_expect_assertions(Arc::new(AssertExpect))
            .rejects(async { Ok(()) }.boxed(), "anything")
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "to include")]
    async fn rejects_fails_on_another_message() {
        create_expect_assertions(Arc::new(AssertExpect))
            .rejects(
                async { Err(AbortReason::error(StorageRequestError::new("other"))) }.boxed(),
                "Unknown conversation",
            )
            .await;
    }
}
