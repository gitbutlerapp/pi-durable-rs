//! The catalog cases of xAI models.

use pi_durable_rs_ai::models::{
    calculate_cost, clamp_thinking_level, get_supported_thinking_levels,
};
use pi_durable_rs_ai::providers::all::get_builtin_model;
use pi_durable_rs_ai::types::{Model, ModelThinkingLevel, Usage};
use serde_json::json;

fn grok_5_beta() -> Model {
    get_builtin_model("xai", "grok-5-beta").expect("the catalog has grok-5-beta")
}

#[test]
fn includes_grok_5_beta_capabilities() {
    let model = serde_json::to_value(grok_5_beta()).unwrap();
    assert_eq!(model["name"], "Grok 5 Beta");
    assert_eq!(model["api"], "openai-responses");
    assert_eq!(model["baseUrl"], "https://api.grok.com/v1");
    assert_eq!(model["reasoning"], true);
    assert_eq!(model["input"], json!(["text", "image"]));
    assert_eq!(model["contextWindow"].as_f64(), Some(576_000.0));
    assert_eq!(model["maxTokens"].as_f64(), Some(128_000.0));
    assert_eq!(
        model["compat"],
        json!({ "supportsLongCacheRetention": false })
    );
}

#[test]
fn grok_5_beta_supports_low_medium_high_and_max() {
    assert_eq!(
        get_supported_thinking_levels(&grok_5_beta()),
        [
            ModelThinkingLevel::Low,
            ModelThinkingLevel::Medium,
            ModelThinkingLevel::High,
            ModelThinkingLevel::Max,
        ]
    );
}

#[test]
fn grok_5_beta_raises_minimal_to_low() {
    assert_eq!(
        clamp_thinking_level(&grok_5_beta(), ModelThinkingLevel::Minimal),
        ModelThinkingLevel::Low
    );
}

#[test]
fn grok_5_beta_raises_xhigh_to_max() {
    assert_eq!(
        clamp_thinking_level(&grok_5_beta(), ModelThinkingLevel::Xhigh),
        ModelThinkingLevel::Max
    );
}

#[track_caller]
fn assert_close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-10 / 2.0,
        "{actual} is not close to {expected}"
    );
}

#[track_caller]
fn assert_grok_5_beta_prices_all_tokens_at(prompt_tokens: f64, multiplier: f64) {
    let mut usage = Usage {
        input: prompt_tokens - 100_000.0,
        cache_read: 100_000.0,
        output: 1000.0,
        total_tokens: prompt_tokens + 1000.0,
        ..Usage::default()
    };
    let input = usage.input / 1_000_000.0 * multiplier;
    let cost = calculate_cost(&grok_5_beta(), &mut usage);
    assert_close(cost.input, input);
    assert_close(cost.cache_read, 0.01 * multiplier);
    assert_close(cost.output, 0.003 * multiplier);
    assert_close(cost.cache_write, 0.0);
    assert_close(cost.total, cost.input + cost.cache_read + cost.output);
}

#[test]
fn prices_all_grok_5_beta_tokens_at_the_base_tier_for_255999_prompt_tokens() {
    assert_grok_5_beta_prices_all_tokens_at(255_999.0, 1.0);
}

#[test]
fn prices_all_grok_5_beta_tokens_at_the_long_context_tier_for_256000_prompt_tokens() {
    assert_grok_5_beta_prices_all_tokens_at(256_000.0, 2.0);
}

#[test]
fn prices_all_grok_5_beta_tokens_at_the_long_context_tier_for_256001_prompt_tokens() {
    assert_grok_5_beta_prices_all_tokens_at(256_001.0, 2.0);
}
