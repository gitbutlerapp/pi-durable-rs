//! The catalog cases of Qwen Token Plan models.

use pi_durable_rs_ai::models::{clamp_thinking_level, get_supported_thinking_levels};
use pi_durable_rs_ai::providers::all::get_builtin_model;
use pi_durable_rs_ai::types::{Model, ModelThinkingLevel};

fn get_qwen_model(provider: &str, model_id: &str) -> Model {
    get_builtin_model(provider, model_id)
        .unwrap_or_else(|| panic!("Missing model: {provider}/{model_id}"))
}

// #12996
#[track_caller]
fn assert_turns_thinking_off(provider: &str, model_id: &str) {
    let model = get_qwen_model(provider, model_id);
    assert_eq!(
        clamp_thinking_level(&model, ModelThinkingLevel::Off),
        ModelThinkingLevel::Off
    );
}

#[test]
fn turns_qwen3_8_thinking_off_for_qwen_token_plan_qwen3_8_flash() {
    assert_turns_thinking_off("qwen-token-plan", "qwen3.8-flash");
}

#[test]
fn turns_qwen3_8_thinking_off_for_qwen_token_plan_qwen3_8_max() {
    assert_turns_thinking_off("qwen-token-plan", "qwen3.8-max");
}

#[test]
fn turns_qwen3_8_thinking_off_for_qwen_token_plan_cn_qwen3_8_flash() {
    assert_turns_thinking_off("qwen-token-plan-cn", "qwen3.8-flash");
}

#[test]
fn turns_qwen3_8_thinking_off_for_qwen_token_plan_cn_qwen3_8_max() {
    assert_turns_thinking_off("qwen-token-plan-cn", "qwen3.8-max");
}

#[test]
fn turns_qwen3_8_thinking_off_for_qwen_token_plan_individual_qwen3_8_flash() {
    assert_turns_thinking_off("qwen-token-plan-individual", "qwen3.8-flash");
}

#[test]
fn turns_qwen3_8_thinking_off_for_qwen_token_plan_individual_qwen3_8_max() {
    assert_turns_thinking_off("qwen-token-plan-individual", "qwen3.8-max");
}

#[test]
fn turns_qwen3_8_thinking_off_for_qwen_token_plan_individual_cn_qwen3_8_flash() {
    assert_turns_thinking_off("qwen-token-plan-individual-cn", "qwen3.8-flash");
}

#[test]
fn turns_qwen3_8_thinking_off_for_qwen_token_plan_individual_cn_qwen3_8_max() {
    assert_turns_thinking_off("qwen-token-plan-individual-cn", "qwen3.8-max");
}

// #12996: models.dev lists no thinking toggle for these, so off stays unavailable.
#[track_caller]
fn assert_keeps_thinking_on(model_id: &str) {
    let model = get_qwen_model("qwen-token-plan-individual", model_id);
    assert!(!get_supported_thinking_levels(&model).contains(&ModelThinkingLevel::Off));
}

#[test]
fn keeps_thinking_on_for_qwen_token_plan_individual_glm_5_2() {
    assert_keeps_thinking_on("glm-5.2");
}

#[test]
fn keeps_thinking_on_for_qwen_token_plan_individual_glm_5_3() {
    assert_keeps_thinking_on("glm-5.3");
}
