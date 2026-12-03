//! Port of packages/ai/test/openrouter-cost.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `isOpenRouterModel({ provider, baseUrl })` takes any model in Rust (`BaseModel`), so the cases pass a classifier
//!   model with only `provider` and `baseUrl` set.
//! - `applyOpenRouterReportedCost` reads the response's `usage` as JSON (openrouter_cost.rs), so the reported
//!   accounting is a JSON literal in upstream's shape.

use pi_ai::types::{ClassifierModel, Usage, UsageCost};
use pi_ai::utils::openrouter_cost::{apply_open_router_reported_cost, is_open_router_model};
use serde_json::json;

fn usage(total: f64) -> Usage {
    Usage {
        input: 1.0,
        output: 1.0,
        cache_read: 0.0,
        cache_write: 0.0,
        total_tokens: 2.0,
        cost: UsageCost {
            input: 0.25,
            output: 0.75,
            cache_read: 0.0,
            cache_write: 0.0,
            total,
            total_from_provider: None,
        },
        ..Usage::default()
    }
}

/// `{ provider, baseUrl }`.
fn model(provider: &str, base_url: &str) -> ClassifierModel {
    ClassifierModel {
        provider: provider.to_owned(),
        base_url: base_url.to_owned(),
        ..ClassifierModel::default()
    }
}

mod isopenroutermodel {
    use super::*;

    #[test]
    fn recognizes_both_the_built_in_provider_and_custom_providers_using_openrouter_s_endpoint() {
        assert!(is_open_router_model(&model(
            "openrouter",
            "https://example.com"
        )));
        assert!(is_open_router_model(&model(
            "openrouter-work",
            "https://openrouter.ai/api/v1"
        )));
        assert!(!is_open_router_model(&model(
            "custom",
            "https://example.com/v1"
        )));
    }
}

mod applyopenrouterreportedcost {
    use super::*;

    #[test]
    fn uses_openrouter_s_reported_cost_for_non_byok_requests() {
        let mut value = usage(1.0);
        apply_open_router_reported_cost(
            &mut value,
            &json!({
                "cost": 0,
                "is_byok": false,
                "cost_details": {
                    "upstream_inference_cost": 0,
                    "upstream_inference_prompt_cost": 0,
                    "upstream_inference_completions_cost": 0,
                },
            }),
        );
        assert_eq!(value.cost.total, 0.0);
        assert_eq!(value.cost.total_from_provider, Some(true));
    }

    #[test]
    fn adds_the_upstream_inference_cost_for_byok_requests() {
        let mut value = usage(1.0);
        apply_open_router_reported_cost(
            &mut value,
            &json!({
                "cost": 0.1,
                "is_byok": true,
                "cost_details": {
                    "upstream_inference_cost": 0.9,
                    "upstream_inference_prompt_cost": 0.6,
                    "upstream_inference_completions_cost": 0.3,
                },
            }),
        );
        assert_eq!(value.cost.total, 1.0);
        assert_eq!(value.cost.total_from_provider, Some(true));
    }

    #[test]
    fn uses_upstream_cost_components_when_openrouter_omits_their_total() {
        let mut value = usage(1.0);
        apply_open_router_reported_cost(
            &mut value,
            &json!({
                "cost": 0.1,
                "is_byok": true,
                "cost_details": {
                    "upstream_inference_cost": null,
                    "upstream_inference_prompt_cost": 0.6,
                    "upstream_inference_completions_cost": 0.3,
                },
            }),
        );
        // `toBeCloseTo(1)`: two decimal digits.
        assert!(
            (value.cost.total - 1.0).abs() < 0.005,
            "{}",
            value.cost.total
        );
        assert_eq!(value.cost.total_from_provider, Some(true));
    }

    #[test]
    fn keeps_the_catalog_total_when_openrouter_s_accounting_is_incomplete() {
        let mut value = usage(1.0);
        value.cost.total_from_provider = Some(false);
        apply_open_router_reported_cost(
            &mut value,
            &json!({ "cost": null, "is_byok": false, "cost_details": null }),
        );
        apply_open_router_reported_cost(
            &mut value,
            &json!({ "cost": 0.1, "is_byok": true, "cost_details": null }),
        );
        assert_eq!(value.cost.total, 1.0);
        assert_eq!(value.cost.total_from_provider, Some(false));
    }
}
