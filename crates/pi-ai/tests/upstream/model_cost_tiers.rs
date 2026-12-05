//! Port of packages/ai/test/model-cost-tiers.test.ts at upstream 0b251093e.
//!
//! The test imports `buildOpenRouterCatalog` (packages/ai/catalog/sources/openrouter.ts) and `getAiGatewayCost`
//! (packages/ai/catalog/sources/vercel-ai-gateway.ts). sync/paths.toml leaves the catalog generator out, and
//! `openRouterCost` (packages/ai/src/providers/openrouter-api.ts) comes in phase 7, so the `catalog` module below has
//! the part of them these tests read: the cost of a chat model in OpenRouter's catalog and the AI Gateway cost. Both
//! read pricing as the parsed JSON the catalogs send. sync/paths.toml maps the declarations they copy to this file, so
//! the sync follows upstream's changes to them.

use pi_ai::{ModelCost, ModelCostTier};
use serde_json::{Value, json};

mod catalog {
    use super::*;

    /// `parseFloat(text)`: the longest prefix of `text`, after leading white space, that is a decimal number, or NaN.
    fn parse_float(text: &str) -> f64 {
        let text = text.trim_start();
        (1..=text.len())
            .rev()
            .filter(|end| text.is_char_boundary(*end))
            .find_map(|end| {
                let prefix = &text[..end];
                // Rust also reads "inf", "nan" and "infinity" in any case, which parseFloat does not.
                let numeric = prefix
                    .chars()
                    .all(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '+' | '-'));
                numeric.then(|| prefix.parse::<f64>().ok()).flatten()
            })
            .or_else(|| text.starts_with("Infinity").then_some(f64::INFINITY))
            .or_else(|| text.starts_with("+Infinity").then_some(f64::INFINITY))
            .or_else(|| text.starts_with("-Infinity").then_some(f64::NEG_INFINITY))
            .unwrap_or(f64::NAN)
    }

    /// `Number(value.toFixed(6))`. Rust rounds the exact binary value to 6 decimals as `toFixed` does; the two differ
    /// only on an exact tie, which no price times 1,000,000 can produce.
    fn to_fixed_6(value: f64) -> f64 {
        format!("{value:.6}").parse().unwrap_or(f64::NAN)
    }

    /// `String(value)` of a JSON string, or `undefined`.
    fn string(value: Option<&Value>) -> Option<&str> {
        value.and_then(Value::as_str)
    }

    /// `perMillion` of providers/openrouter-api.ts.
    fn open_router_per_million(value: Option<&str>, fallback: f64) -> f64 {
        let per_token = parse_float(value.unwrap_or(""));
        if per_token >= 0.0 {
            to_fixed_6(per_token * 1_000_000.0)
        } else {
            fallback
        }
    }

    /// `openRouterCost` of providers/openrouter-api.ts.
    pub fn open_router_cost(pricing: Option<&Value>) -> ModelCost {
        let field = |name: &str| string(pricing.and_then(|pricing| pricing.get(name)));
        let mut base = ModelCost {
            input: open_router_per_million(field("prompt"), 0.0),
            output: open_router_per_million(field("completion"), 0.0),
            cache_read: open_router_per_million(field("input_cache_read"), 0.0),
            cache_write: open_router_per_million(field("input_cache_write"), 0.0),
            ..ModelCost::default()
        };
        let overrides = pricing
            .and_then(|pricing| pricing.get("overrides"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let tiers: Vec<ModelCostTier> = overrides
            .iter()
            .filter_map(|override_| {
                let min_prompt_tokens = override_.get("min_prompt_tokens")?.as_f64()?;
                if override_.get("utc_start").is_some()
                    || override_.get("utc_end").is_some()
                    || override_.get("utc_days").is_some()
                {
                    return None;
                }
                let field = |name: &str| string(override_.get(name));
                Some(ModelCostTier {
                    input_tokens_above: min_prompt_tokens,
                    input: open_router_per_million(field("prompt"), base.input),
                    output: open_router_per_million(field("completion"), base.output),
                    cache_read: open_router_per_million(field("input_cache_read"), base.cache_read),
                    cache_write: open_router_per_million(
                        field("input_cache_write"),
                        base.cache_write,
                    ),
                })
            })
            .collect();
        if !tiers.is_empty() {
            base.tiers = Some(tiers);
        }
        base
    }

    /// `buildOpenRouterCatalog` of catalog/sources/openrouter.ts, as `buildOpenRouterCatalog(listed, [], []).chat`,
    /// reduced to what these tests read: the tool-capable models and their cost.
    pub fn build_open_router_catalog_chat_costs(listed: &[Value]) -> Vec<ModelCost> {
        listed
            .iter()
            .filter(|model| {
                model
                    .get("supported_parameters")
                    .and_then(Value::as_array)
                    .is_some_and(|parameters| parameters.iter().any(|p| p == "tools"))
            })
            .map(|model| open_router_cost(model.get("pricing")))
            .collect()
    }

    /// `perMillion` of catalog/sources/vercel-ai-gateway.ts.
    fn ai_gateway_per_million(value: Option<&Value>) -> f64 {
        let parsed = match value {
            Some(Value::Number(number)) => number.as_f64().unwrap_or(f64::NAN),
            Some(Value::String(text)) => parse_float(text),
            _ => parse_float("0"),
        };
        if parsed.is_finite() {
            to_fixed_6(parsed * 1_000_000.0)
        } else {
            0.0
        }
    }

    /// `RATE_FIELDS` of catalog/sources/vercel-ai-gateway.ts: each rate and the field of its prompt-length brackets.
    const RATE_FIELDS: [(&str, &str); 4] = [
        ("input", "input_tiers"),
        ("output", "output_tiers"),
        ("cacheRead", "input_cache_read_tiers"),
        ("cacheWrite", "input_cache_write_tiers"),
    ];

    fn set_rate(tier: &mut ModelCostTier, rate: &str, value: f64) {
        match rate {
            "input" => tier.input = value,
            "output" => tier.output = value,
            "cacheRead" => tier.cache_read = value,
            _ => tier.cache_write = value,
        }
    }

    /// `getAiGatewayCost` of catalog/sources/vercel-ai-gateway.ts.
    pub fn get_ai_gateway_cost(pricing: Option<&Value>) -> ModelCost {
        let field = |name: &str| pricing.and_then(|pricing| pricing.get(name));
        let brackets = |name: &str| -> Vec<Value> {
            field(name)
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        };
        let mut base = ModelCost {
            input: ai_gateway_per_million(field("input")),
            output: ai_gateway_per_million(field("output")),
            cache_read: ai_gateway_per_million(field("input_cache_read")),
            cache_write: ai_gateway_per_million(field("input_cache_write")),
            ..ModelCost::default()
        };

        let mut starts: Vec<f64> = Vec::new();
        for (_, tiers) in RATE_FIELDS {
            for bracket in brackets(tiers) {
                if let Some(min) = bracket.get("min").and_then(Value::as_f64)
                    && min > 0.0
                    && !starts.contains(&min)
                {
                    starts.push(min);
                }
            }
        }
        starts.sort_by(f64::total_cmp);

        let tiers: Vec<ModelCostTier> = starts
            .into_iter()
            .map(|start| {
                let mut tier = ModelCostTier {
                    input_tokens_above: start - 1.0,
                    input: base.input,
                    output: base.output,
                    cache_read: base.cache_read,
                    cache_write: base.cache_write,
                };
                for (rate, tiers) in RATE_FIELDS {
                    let bracket = brackets(tiers).into_iter().find(|candidate| {
                        let min = candidate.get("min").and_then(Value::as_f64).unwrap_or(0.0);
                        let max = candidate.get("max").and_then(Value::as_f64);
                        min <= start && max.is_none_or(|max| start < max)
                    });
                    if let Some(cost) = bracket.as_ref().and_then(|bracket| bracket.get("cost")) {
                        set_rate(&mut tier, rate, ai_gateway_per_million(Some(cost)));
                    }
                }
                tier
            })
            .collect();

        if !tiers.is_empty() {
            base.tiers = Some(tiers);
        }
        base
    }
}

use catalog::{build_open_router_catalog_chat_costs, get_ai_gateway_cost};

fn open_router_chat_cost(pricing: Value) -> Option<ModelCost> {
    let costs = build_open_router_catalog_chat_costs(&[json!({
        "id": "anthropic/claude-haiku-5.5",
        "name": "Claude Haiku 5.5",
        "supported_parameters": ["tools"],
        "pricing": pricing,
    })]);
    costs.into_iter().next()
}

fn tier(input_tokens_above: f64, rates: [f64; 4]) -> ModelCostTier {
    let [input, output, cache_read, cache_write] = rates;
    ModelCostTier {
        input_tokens_above,
        input,
        output,
        cache_read,
        cache_write,
    }
}

fn cost(rates: [f64; 4], tiers: Option<Vec<ModelCostTier>>) -> ModelCost {
    let [input, output, cache_read, cache_write] = rates;
    ModelCost {
        input,
        output,
        cache_read,
        cache_write,
        image_output: None,
        tiers,
    }
}

mod openrouter_pricing_overrides {
    use super::*;

    #[test]
    fn turns_prompt_length_overrides_into_tiers() {
        assert_eq!(
            open_router_chat_cost(json!({
                "prompt": "0.0000001",
                "completion": "0.0000005",
                "input_cache_read": "0.00000001",
                "input_cache_write": "0.000000125",
                "overrides": [
                    {
                        "min_prompt_tokens": 100000,
                        "prompt": "0.0000005",
                        "completion": "0.0000025",
                        "input_cache_read": "0.00000005",
                        "input_cache_write": "0.000000625",
                    },
                ],
            })),
            Some(cost(
                [0.1, 0.5, 0.01, 0.125],
                Some(vec![tier(100000.0, [0.5, 2.5, 0.05, 0.625])]),
            ))
        );
    }

    #[test]
    fn keeps_base_rates_missing_from_an_override() {
        assert_eq!(
            open_router_chat_cost(json!({
                "prompt": "0.000002",
                "completion": "0.000012",
                "input_cache_read": "0.0000002",
                "input_cache_write": "0.000000375",
                "overrides": [{ "min_prompt_tokens": 200000, "prompt": "0.000004", "completion": "0.000018" }],
            }))
            .and_then(|cost| cost.tiers),
            Some(vec![tier(200000.0, [4.0, 18.0, 0.2, 0.375])])
        );
    }

    #[test]
    fn skips_time_of_day_overrides() {
        assert_eq!(
            open_router_chat_cost(json!({
                "prompt": "0.000000132",
                "completion": "0.000000528",
                "overrides": [
                    { "utc_start": 0, "utc_end": 1600, "prompt": "0.000000132", "completion": "0.000000528" },
                    { "utc_days": ["saturday"], "min_prompt_tokens": 1000, "prompt": "0.0000001" },
                ],
            })),
            Some(cost([0.132, 0.528, 0.0, 0.0], None))
        );
    }
}

mod vercel_ai_gateway_pricing_tiers {
    use super::*;

    #[test]
    fn turns_bracket_starts_into_tiers_with_the_rates_in_effect_there() {
        assert_eq!(
            get_ai_gateway_cost(Some(&json!({
                "input": "0.000001",
                "output": "0.000005",
                "input_cache_read": "0.0000002",
                "input_tiers": [
                    { "cost": "0.000001", "min": 0, "max": 32001 },
                    { "cost": "0.0000018", "min": 32001, "max": 128001 },
                    { "cost": "0.000003", "min": 128001 },
                ],
                "output_tiers": [
                    { "cost": "0.000005", "min": 0, "max": 32001 },
                    { "cost": "0.000009", "min": 32001, "max": 128001 },
                    { "cost": "0.000015", "min": 128001 },
                ],
            }))),
            cost(
                [1.0, 5.0, 0.2, 0.0],
                Some(vec![
                    tier(32000.0, [1.8, 9.0, 0.2, 0.0]),
                    tier(128000.0, [3.0, 15.0, 0.2, 0.0]),
                ]),
            )
        );
    }

    #[test]
    fn returns_base_rates_without_tiers() {
        assert_eq!(
            get_ai_gateway_cost(Some(&json!({ "input": "0.000003", "output": 0.000015 }))),
            cost([3.0, 15.0, 0.0, 0.0], None)
        );
    }
}
