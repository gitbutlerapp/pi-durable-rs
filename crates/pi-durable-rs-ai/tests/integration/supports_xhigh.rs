//! `it.each` cases are one test per input, named after it.

use pi_durable_rs_ai::models::get_supported_thinking_levels;
use pi_durable_rs_ai::providers::all::get_builtin_model;
use pi_durable_rs_ai::types::Model;
use serde_json::{Value, json};

fn get_model(provider: &str, id: &str) -> Option<Model> {
    get_builtin_model(provider, id)
}

fn model(provider: &str, id: &str) -> Model {
    get_model(provider, id).unwrap_or_else(|| panic!("no model {provider}/{id}"))
}

fn levels(model: &Model) -> Vec<String> {
    get_supported_thinking_levels(model)
        .into_iter()
        .map(|level| {
            serde_json::to_value(level)
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

fn contains(model: &Model, level: &str) -> bool {
    levels(model).iter().any(|candidate| candidate == level)
}

/// `expect(actual).toMatchObject(expected)`; numbers compare by value.
fn matches_object(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => {
            expected.iter().all(|(key, expected)| {
                actual
                    .get(key)
                    .is_some_and(|actual| matches_object(actual, expected))
            })
        }
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches_object(actual, expected))
        }
        (Value::Number(actual), Value::Number(expected)) => actual.as_f64() == expected.as_f64(),
        _ => actual == expected,
    }
}

#[track_caller]
fn assert_match_object(model: &Model, expected: Value) {
    let actual = serde_json::to_value(model).unwrap();
    assert!(
        matches_object(&actual, &expected),
        "{actual:#} does not match {expected:#}"
    );
}

mod getsupportedthinkinglevels {
    use super::*;

    #[test]
    fn includes_max_but_not_xhigh_for_anthropic_opus_4_6_on_anthropic_messages_api() {
        let model = model("anthropic", "claude-opus-4-6");
        assert!(contains(&model, "max"));
        assert!(!contains(&model, "xhigh"));
    }

    #[test]
    fn includes_xhigh_and_max_for_anthropic_opus_4_8_on_anthropic_messages_api() {
        let model = model("anthropic", "claude-opus-4-8");
        assert!(contains(&model, "xhigh"));
        assert!(contains(&model, "max"));
    }

    #[test]
    fn includes_xhigh_and_max_for_anthropic_opus_5_on_anthropic_messages_api() {
        let model = model("anthropic", "claude-opus-5");
        assert!(contains(&model, "xhigh"));
        assert!(contains(&model, "max"));
    }

    #[test]
    fn includes_claude_opus_5_5_with_its_always_on_effort_levels_and_official_pricing() {
        let model = model("anthropic", "claude-opus-5-5");
        assert_match_object(
            &model,
            json!({
                "cost": { "input": 4, "output": 20, "cacheRead": 0.2, "cacheWrite": 5 },
                "contextWindow": 1_000_000,
                "maxTokens": 128_000,
                "compat": {
                    "forceAdaptiveThinking": true,
                    "supportsMidConvoEffort": true,
                    "supportsMidConvoSystemMessages": true,
                    "supportsMidConvoToolChanges": true,
                },
            }),
        );
        assert_eq!(levels(&model), ["low", "medium", "high", "xhigh", "max"]);
    }

    #[test]
    fn includes_claude_sonnet_5_5_with_managed_effort_levels_and_official_pricing() {
        let model = model("anthropic", "claude-sonnet-5-5");
        assert_match_object(
            &model,
            json!({
                "cost": { "input": 2, "output": 10, "cacheRead": 0.1, "cacheWrite": 2.5 },
                "contextWindow": 1_000_000,
                "maxTokens": 128_000,
                "compat": {
                    "forceAdaptiveThinking": true,
                    "supportsMidConvoEffort": true,
                    "supportsMidConvoSystemMessages": true,
                    "supportsMidConvoToolChanges": true,
                    "supportsTemperature": false,
                },
            }),
        );
        assert_eq!(levels(&model), ["low", "medium", "high", "xhigh", "max"]);
    }

    #[track_caller]
    fn assert_always_on_managed_effort_levels_and_official_pricing(id: &str, cost: Value) {
        let model = model("anthropic", id);
        assert_match_object(
            &model,
            json!({
                "cost": cost,
                "contextWindow": 1_000_000,
                "maxTokens": 128_000,
                "compat": {
                    "forceAdaptiveThinking": true,
                    "supportsMidConvoEffort": true,
                    "supportsMidConvoSystemMessages": true,
                    "supportsMidConvoToolChanges": true,
                    "supportsTemperature": false,
                },
            }),
        );
        assert_eq!(levels(&model), ["low", "medium", "high", "xhigh", "max"]);
    }

    #[test]
    fn includes_claude_opus_5_6_with_always_on_managed_effort_levels_and_official_pricing() {
        assert_always_on_managed_effort_levels_and_official_pricing(
            "claude-opus-5-6",
            json!({ "input": 4, "output": 20, "cacheRead": 0.2, "cacheWrite": 5 }),
        );
    }

    #[test]
    fn includes_claude_sonnet_5_6_with_always_on_managed_effort_levels_and_official_pricing() {
        assert_always_on_managed_effort_levels_and_official_pricing(
            "claude-sonnet-5-6",
            json!({ "input": 2, "output": 10, "cacheRead": 0.1, "cacheWrite": 2.5 }),
        );
    }

    #[test]
    fn includes_max_but_not_xhigh_for_anthropic_sonnet_4_6_on_anthropic_messages_api() {
        let model = model("anthropic", "claude-sonnet-4-6");
        assert!(contains(&model, "max"));
        assert!(!contains(&model, "xhigh"));
    }

    #[test]
    fn includes_xhigh_and_max_for_anthropic_sonnet_5_on_anthropic_messages_api() {
        let model = model("anthropic", "claude-sonnet-5");
        assert!(contains(&model, "xhigh"));
        assert!(contains(&model, "max"));
    }

    #[test]
    fn includes_xhigh_and_max_but_not_off_for_anthropic_claude_fable_5_on_anthropic_messages_api() {
        let model = model("anthropic", "claude-fable-5");
        assert!(contains(&model, "xhigh"));
        assert!(contains(&model, "max"));
        assert!(!contains(&model, "off"));
    }

    #[test]
    fn does_not_include_xhigh_or_max_for_claude_haiku_4_5() {
        let model = model("anthropic", "claude-haiku-4-5");
        assert!(!contains(&model, "xhigh"));
        assert!(!contains(&model, "max"));
    }

    fn includes_xhigh_for_openai_codex_models(model_id: &str) {
        let model = model("openai-codex", model_id);
        assert!(contains(&model, "xhigh"));
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_5_6_sol_models() {
        includes_xhigh_for_openai_codex_models("gpt-5.6-sol");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_5_6_terra_models() {
        includes_xhigh_for_openai_codex_models("gpt-5.6-terra");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_5_6_luna_models() {
        includes_xhigh_for_openai_codex_models("gpt-5.6-luna");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_6_astra_models() {
        includes_xhigh_for_openai_codex_models("gpt-6-astra");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_6_sol_models() {
        includes_xhigh_for_openai_codex_models("gpt-6-sol");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_6_luna_models() {
        includes_xhigh_for_openai_codex_models("gpt-6-luna");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_6_1_sol_models() {
        includes_xhigh_for_openai_codex_models("gpt-6.1-sol");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_6_1_terra_models() {
        includes_xhigh_for_openai_codex_models("gpt-6.1-terra");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_6_2_astra_models() {
        includes_xhigh_for_openai_codex_models("gpt-6.2-astra");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_6_2_sol_models() {
        includes_xhigh_for_openai_codex_models("gpt-6.2-sol");
    }

    #[test]
    fn includes_xhigh_for_openai_codex_gpt_6_3_astra_models() {
        includes_xhigh_for_openai_codex_models("gpt-6.3-astra");
    }

    fn includes_xhigh_and_max_for_openai_models(model_id: &str) {
        let model = model("openai", model_id);
        assert_eq!(
            levels(&model),
            ["off", "low", "medium", "high", "xhigh", "max"]
        );
    }

    #[test]
    fn includes_xhigh_and_max_for_openai_gpt_5_6_sol_models() {
        includes_xhigh_and_max_for_openai_models("gpt-5.6-sol");
    }

    #[test]
    fn includes_xhigh_and_max_for_openai_gpt_5_6_terra_models() {
        includes_xhigh_and_max_for_openai_models("gpt-5.6-terra");
    }

    #[test]
    fn includes_xhigh_and_max_for_openai_gpt_5_6_luna_models() {
        includes_xhigh_and_max_for_openai_models("gpt-5.6-luna");
    }

    #[test]
    fn includes_xhigh_and_max_for_openai_gpt_6_sol_models() {
        includes_xhigh_and_max_for_openai_models("gpt-6-sol");
    }

    #[test]
    fn includes_xhigh_and_max_for_openai_gpt_6_luna_models() {
        includes_xhigh_and_max_for_openai_models("gpt-6-luna");
    }

    #[test]
    fn includes_xhigh_and_max_for_openai_gpt_6_1_terra_models() {
        includes_xhigh_and_max_for_openai_models("gpt-6.1-terra");
    }

    // OpenAI and Codex reject reasoning.effort "none" for GPT-6.1 Sol, GPT-6.2, and GPT-6.3 Astra.
    fn does_not_support_off(model_id: &str) {
        let expected: [(&str, &[&str]); 3] = [
            ("openai", &["low", "medium", "high", "xhigh", "max"]),
            ("azure", &["low", "medium", "high", "xhigh", "max"]),
            (
                "openai-codex",
                &["minimal", "low", "medium", "high", "xhigh", "max"],
            ),
        ];
        for (provider, expected_levels) in expected {
            let model = model(provider, model_id);
            assert_eq!(levels(&model), expected_levels, "{provider}");
            assert_eq!(
                model
                    .thinking_level_map
                    .as_ref()
                    .and_then(|map| map.off.clone()),
                Some(None),
                "{provider}"
            );
        }
    }

    #[test]
    fn does_not_support_off_for_gpt_6_1_sol() {
        does_not_support_off("gpt-6.1-sol");
    }

    #[test]
    fn does_not_support_off_for_gpt_6_2_astra() {
        does_not_support_off("gpt-6.2-astra");
    }

    #[test]
    fn does_not_support_off_for_gpt_6_2_sol() {
        does_not_support_off("gpt-6.2-sol");
    }

    #[test]
    fn does_not_support_off_for_gpt_6_3_astra() {
        does_not_support_off("gpt-6.3-astra");
    }

    // GPT-6.1 Terra accepts reasoning.effort "none" but, like GPT-6.1 Sol, rejects "minimal".
    #[test]
    fn supports_off_but_not_minimal_for_gpt_6_1_terra() {
        for provider in ["openai", "azure", "openai-codex"] {
            let model = model(provider, "gpt-6.1-terra");
            let map = model.thinking_level_map.clone().unwrap_or_default();
            assert_eq!(map.off, Some(Some("none".to_owned())), "{provider}");
            let expected_minimal = if provider == "openai-codex" {
                Some("low".to_owned())
            } else {
                None
            };
            assert_eq!(map.minimal, Some(expected_minimal), "{provider}");
        }
    }

    fn includes_official_metadata_for_openai_and_codex(
        model_id: &str,
        cost: [f64; 4],
        codex_context_window: f64,
    ) {
        let [input, output, cache_read, cache_write] = cost;
        for provider in ["openai", "openai-codex"] {
            let model = model(provider, model_id);
            assert_match_object(
                &model,
                json!({
                    "input": ["text", "image"],
                    "cost": {
                        "input": input,
                        "output": output,
                        "cacheRead": cache_read,
                        "cacheWrite": cache_write,
                        "tiers": [
                            {
                                "inputTokensAbove": 272000,
                                "input": input * 2.0,
                                "output": output * 1.5,
                                "cacheRead": cache_read * 2.0,
                                "cacheWrite": cache_write * 2.0,
                            },
                        ],
                    },
                    "contextWindow": if provider == "openai-codex" { codex_context_window } else { 272000.0 },
                    "maxTokens": 128000,
                    "compat": {
                        "supportsAdditionalTools": true,
                        "supportsMidConvoSystemMessages": true,
                        "supportsOpenAIGrammarTools": true,
                        "supportsToolSearch": true,
                    },
                }),
            );
        }
    }

    #[test]
    fn includes_official_metadata_for_openai_and_codex_gpt_6_sol() {
        includes_official_metadata_for_openai_and_codex(
            "gpt-6-sol",
            [2.0, 10.0, 0.2, 2.5],
            272000.0,
        );
    }

    #[test]
    fn includes_official_metadata_for_openai_and_codex_gpt_6_luna() {
        includes_official_metadata_for_openai_and_codex(
            "gpt-6-luna",
            [0.1, 0.5, 0.01, 0.125],
            272000.0,
        );
    }

    // Codex serves GPT-6.1 Sol with a 500K default context window (#10840)
    #[test]
    fn includes_official_metadata_for_openai_and_codex_gpt_6_1_sol() {
        includes_official_metadata_for_openai_and_codex(
            "gpt-6.1-sol",
            [2.0, 10.0, 0.1, 2.5],
            500000.0,
        );
    }

    #[test]
    fn includes_official_metadata_for_openai_and_codex_gpt_6_1_terra() {
        includes_official_metadata_for_openai_and_codex(
            "gpt-6.1-terra",
            [1.0, 5.0, 0.05, 1.25],
            500000.0,
        );
    }

    #[test]
    fn includes_official_metadata_for_openai_and_codex_gpt_6_2_astra() {
        includes_official_metadata_for_openai_and_codex(
            "gpt-6.2-astra",
            [8.0, 40.0, 0.4, 10.0],
            272000.0,
        );
    }

    #[test]
    fn includes_official_metadata_for_openai_and_codex_gpt_6_2_sol() {
        includes_official_metadata_for_openai_and_codex(
            "gpt-6.2-sol",
            [2.0, 10.0, 0.1, 2.5],
            500000.0,
        );
    }

    #[test]
    fn includes_official_metadata_for_openai_and_codex_gpt_6_3_astra() {
        includes_official_metadata_for_openai_and_codex(
            "gpt-6.3-astra",
            [8.0, 40.0, 0.4, 10.0],
            272000.0,
        );
    }

    fn uses_the_azure_foundry_context_window(model_id: &str) {
        assert_eq!(
            get_model("azure", model_id).map(|model| model.context_window),
            Some(1050000.0)
        );
    }

    #[test]
    fn uses_the_azure_foundry_1_05m_context_window_for_gpt_6_astra() {
        uses_the_azure_foundry_context_window("gpt-6-astra");
    }

    #[test]
    fn uses_the_azure_foundry_1_05m_context_window_for_gpt_6_luna() {
        uses_the_azure_foundry_context_window("gpt-6-luna");
    }

    #[test]
    fn uses_the_azure_foundry_1_05m_context_window_for_gpt_6_sol() {
        uses_the_azure_foundry_context_window("gpt-6-sol");
    }

    #[test]
    fn uses_the_azure_foundry_1_05m_context_window_for_gpt_6_1_sol() {
        uses_the_azure_foundry_context_window("gpt-6.1-sol");
    }

    #[test]
    fn uses_the_azure_foundry_1_05m_context_window_for_gpt_6_1_terra() {
        uses_the_azure_foundry_context_window("gpt-6.1-terra");
    }

    #[test]
    fn uses_the_azure_foundry_1_05m_context_window_for_gpt_6_2_astra() {
        uses_the_azure_foundry_context_window("gpt-6.2-astra");
    }

    #[test]
    fn uses_the_azure_foundry_1_05m_context_window_for_gpt_6_2_sol() {
        uses_the_azure_foundry_context_window("gpt-6.2-sol");
    }

    #[test]
    fn includes_only_medium_high_xhigh_for_openai_gpt_5_5_pro() {
        let model = model("openai", "gpt-5.5-pro");
        assert_eq!(levels(&model), ["medium", "high", "xhigh"]);
    }

    #[test]
    fn includes_only_medium_high_xhigh_for_openrouter_gpt_5_5_pro() {
        let model = model("openrouter", "openai/gpt-5.5-pro");
        assert_eq!(levels(&model), ["medium", "high", "xhigh"]);
    }

    #[test]
    fn includes_low_high_max_plus_off_for_deepseek_v4_1_flash_on_the_deepseek_provider() {
        let model = model("deepseek", "deepseek-flash");
        assert_eq!(levels(&model), ["off", "low", "high", "max"]);
    }

    #[test]
    fn preserves_low_high_max_metadata_for_deepseek_v4_1_flash_on_openrouter() {
        let model = model("openrouter", "deepseek/deepseek-v4.1-flash");
        assert_eq!(levels(&model), ["off", "low", "high", "max"]);
    }

    #[test]
    fn preserves_low_high_max_metadata_for_deepseek_v4_1_flash_on_opencode_go() {
        let model = model("opencode-go", "deepseek-v4.1-flash");
        assert_eq!(levels(&model), ["low", "high", "max"]);
    }

    #[test]
    fn excludes_thinking_off_for_moonshot_china_kimi_k2_7_code() {
        let model = model("moonshotai-cn", "kimi-k2.7-code");
        assert_eq!(levels(&model), ["minimal", "low", "medium", "high"]);
    }

    #[test]
    fn excludes_thinking_off_for_moonshot_china_kimi_k2_7_code_highspeed() {
        let model = model("moonshotai-cn", "kimi-k2.7-code-highspeed");
        assert_eq!(levels(&model), ["minimal", "low", "medium", "high"]);
    }

    fn uses_the_verified_effort_options_for_kimi_k3(provider: &str) {
        let model = model(provider, "kimi-k3");
        assert_eq!(levels(&model), ["low", "high", "max"]);
    }

    #[test]
    fn uses_the_verified_effort_options_for_moonshotai_kimi_k3() {
        uses_the_verified_effort_options_for_kimi_k3("moonshotai");
    }

    #[test]
    fn uses_the_verified_effort_options_for_moonshotai_cn_kimi_k3() {
        uses_the_verified_effort_options_for_kimi_k3("moonshotai-cn");
    }

    #[test]
    fn includes_only_low_high_max_for_kimi_coding_k3() {
        let model = model("kimi-coding", "k3");
        assert_eq!(levels(&model), ["low", "high", "max"]);
    }

    #[test]
    fn excludes_off_for_always_thinking_kimi_coding_highspeed() {
        let model = model("kimi-coding", "kimi-for-coding-highspeed");
        assert!(!contains(&model, "off"));
    }

    #[test]
    fn includes_only_high_for_opencode_grok_build() {
        let model = model("opencode", "grok-build-0.1");
        assert_eq!(levels(&model), ["high"]);
    }

    #[test]
    fn includes_only_high_xhigh_plus_off_for_deepseek_v4_flash_on_openrouter() {
        let model = model("openrouter", "deepseek/deepseek-v4-flash");
        assert_eq!(levels(&model), ["off", "high", "xhigh"]);
    }

    #[test]
    fn includes_max_but_not_xhigh_for_openrouter_opus_4_6_openai_completions_api() {
        let model = model("openrouter", "anthropic/claude-opus-4.6");
        assert!(contains(&model, "max"));
        assert!(!contains(&model, "xhigh"));
    }

    #[test]
    fn includes_xhigh_and_max_for_bedrock_claude_opus_5() {
        let model = model("amazon-bedrock", "global.anthropic.claude-opus-5");
        assert!(contains(&model, "xhigh"));
        assert!(contains(&model, "max"));
    }

    #[test]
    fn includes_xhigh_but_not_off_or_max_for_xai_grok_4_6() {
        let model = model("xai", "grok-4.6");
        assert_eq!(levels(&model), ["low", "medium", "high", "xhigh"]);
    }

    #[test]
    fn includes_xhigh_and_max_but_not_off_for_bedrock_claude_fable_5() {
        let model = model("amazon-bedrock", "global.anthropic.claude-fable-5");
        assert!(contains(&model, "xhigh"));
        assert!(contains(&model, "max"));
        assert!(!contains(&model, "off"));
    }
}
