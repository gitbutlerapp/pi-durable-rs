//! Port of packages/ai/src/utils/openrouter-cost.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `OpenRouterUsageAccounting` is the response's `usage` JSON value: upstream casts the untyped response body to it
//!   and checks every field before it trusts it, so the checks read the JSON as upstream reads the cast object.
//! - `isOpenRouterModel({ provider, baseUrl })` takes any model ([`BaseModel`]).

use serde_json::Value;

use crate::types::{BaseModel, Usage};

/// A finite, non-negative number.
fn is_valid_cost(value: Option<&Value>) -> Option<f64> {
    value
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && *value >= 0.0)
}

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

/// OpenRouter by provider ID, which survives baseUrl overrides, or by host, which covers regional endpoints.
pub fn is_open_router_model<M: BaseModel + ?Sized>(model: &M) -> bool {
    model.provider() == "openrouter" || model.base_url().contains("openrouter.ai")
}

/// Replace the catalog total with OpenRouter's billed cost when the response contains complete, valid accounting.
pub fn apply_open_router_reported_cost(usage: &mut Usage, reported: &Value) {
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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::types::ClassifierModel;

    #[test]
    fn ignores_accounting_without_a_valid_cost() {
        let mut usage = Usage::default();
        usage.cost.total = 1.0;
        apply_open_router_reported_cost(&mut usage, &json!({ "cost": -1, "is_byok": false }));
        apply_open_router_reported_cost(&mut usage, &json!({ "cost": 1, "is_byok": "no" }));
        assert_eq!(usage.cost.total, 1.0);
        assert_eq!(usage.cost.total_from_provider, None);
        let model = ClassifierModel {
            provider: "openrouter".to_owned(),
            ..ClassifierModel::default()
        };
        assert!(is_open_router_model(&model));
    }
}
