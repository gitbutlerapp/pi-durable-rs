//! Port of packages/ai/test/clamp-max-tokens.test.ts at upstream 0b251093e.

use pi_ai::api::simple_options::clamp_max_tokens_to_context;
use pi_ai::providers::all::get_builtin_model;
use pi_ai::types::{Context, Message, Model, TranscriptContext};
use pi_ai::utils::transcript::normalize_context;
use serde_json::json;

const WINDOW: f64 = 1_048_576.0;

fn model_with(max_tokens: f64, context_window: Option<f64>) -> Model {
    let base = get_builtin_model("openai", "gpt-4o-mini").unwrap();
    Model {
        compat: None,
        api: "openai-completions".to_owned(),
        context_window: context_window.unwrap_or(WINDOW),
        max_tokens,
        ..base
    }
}

// The last assistant usage anchors the estimate, so the estimated input is exactly `inputTokens`.
fn context_with_input(input_tokens: f64) -> TranscriptContext {
    let assistant: Message = serde_json::from_value(json!({
        "role": "assistant",
        "content": [{ "type": "text", "text": "ok" }],
        "api": "openai-completions",
        "provider": "openai",
        "model": "gpt-4o-mini",
        "usage": {
            "input": input_tokens,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": input_tokens,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        },
        "stopReason": "stop",
        "timestamp": 2,
    }))
    .unwrap();
    let user: Message =
        serde_json::from_value(json!({ "role": "user", "content": "hi", "timestamp": 1 })).unwrap();
    normalize_context(&Context {
        messages: vec![user, assistant],
        ..Context::default()
    })
}

mod clampmaxtokenstocontext {
    use super::*;

    #[test]
    fn leaves_15_of_the_input_unused_so_an_openrouter_overcount_still_fits_10497() {
        // The failing request from #10497: OpenRouter counted 229,747 input tokens where pi estimated 220,815.
        let max_tokens = clamp_max_tokens_to_context(
            &model_with(943_718.0, None),
            &context_with_input(220_815.0),
            943_718.0,
        );
        assert_eq!(max_tokens, WINDOW - 220_815.0 - 33_123.0);
        assert!(229_747.0 + max_tokens <= WINDOW);
    }

    #[test]
    fn leaves_at_least_4096_tokens_unused_for_small_inputs() {
        assert_eq!(
            clamp_max_tokens_to_context(
                &model_with(WINDOW, None),
                &context_with_input(10_000.0),
                WINDOW
            ),
            WINDOW - 10_000.0 - 4096.0
        );
    }

    #[test]
    fn keeps_the_model_output_limit_when_it_already_fits() {
        assert_eq!(
            clamp_max_tokens_to_context(
                &model_with(64_000.0, None),
                &context_with_input(100_000.0),
                64_000.0
            ),
            64_000.0
        );
    }

    #[test]
    fn sends_up_to_32768_tokens_when_the_proportional_margin_leaves_no_room() {
        assert_eq!(
            clamp_max_tokens_to_context(
                &model_with(943_718.0, None),
                &context_with_input(912_000.0),
                943_718.0
            ),
            32_768.0
        );
    }

    #[test]
    fn uses_the_real_room_minus_4096_when_less_than_32768_tokens_fit() {
        assert_eq!(
            clamp_max_tokens_to_context(
                &model_with(943_718.0, None),
                &context_with_input(1_030_000.0),
                943_718.0
            ),
            WINDOW - 1_030_000.0 - 4096.0
        );
    }

    #[test]
    fn keeps_only_the_fixed_4096_margin_for_small_windows() {
        assert_eq!(
            clamp_max_tokens_to_context(
                &model_with(32_768.0, Some(32_768.0)),
                &context_with_input(20_000.0),
                32_768.0
            ),
            32_768.0 - 20_000.0 - 4096.0
        );
    }

    #[test]
    fn sends_1_token_when_the_input_already_exceeds_the_window() {
        assert_eq!(
            clamp_max_tokens_to_context(
                &model_with(943_718.0, None),
                &context_with_input(1_050_000.0),
                943_718.0
            ),
            1.0
        );
    }
}
