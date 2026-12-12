//! The catalog cases of Qwen Token Plan models. The payload cases need the
//! openai-completions API, which pi-durable-rs-ai doesn't have.

use pi_durable_rs_ai::models::{clamp_thinking_level, get_supported_thinking_levels};
use pi_durable_rs_ai::providers::all::get_builtin_model;
use pi_durable_rs_ai::types::{Model, ModelThinkingLevel};

const QWEN38_MODEL_CASES: [(&str, &str); 8] = [
    ("qwen-token-plan", "qwen3.8-flash"),
    ("qwen-token-plan", "qwen3.8-max"),
    ("qwen-token-plan-cn", "qwen3.8-flash"),
    ("qwen-token-plan-cn", "qwen3.8-max"),
    ("qwen-token-plan-individual", "qwen3.8-flash"),
    ("qwen-token-plan-individual", "qwen3.8-max"),
    ("qwen-token-plan-individual-cn", "qwen3.8-flash"),
    ("qwen-token-plan-individual-cn", "qwen3.8-max"),
];

fn get_qwen_model(provider: &str, model_id: &str) -> Model {
    get_builtin_model(provider, model_id)
        .unwrap_or_else(|| panic!("Missing model: {provider}/{model_id}"))
}

// #12996
#[test]
fn turns_qwen3_8_thinking_off() {
    for (provider, model_id) in QWEN38_MODEL_CASES {
        let model = get_qwen_model(provider, model_id);
        assert_eq!(
            clamp_thinking_level(&model, ModelThinkingLevel::Off),
            ModelThinkingLevel::Off,
            "{provider}/{model_id}"
        );
    }
}

// #12996: models.dev lists no thinking toggle for these, so off stays unavailable.
#[test]
fn keeps_thinking_on_for_qwen_token_plan_individual_glm() {
    for model_id in ["glm-5.2", "glm-5.3"] {
        let model = get_qwen_model("qwen-token-plan-individual", model_id);
        assert!(
            !get_supported_thinking_levels(&model).contains(&ModelThinkingLevel::Off),
            "{model_id}"
        );
    }
}
