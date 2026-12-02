//! Port of packages/ai/test/max-thinking.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `getModel` of `src/compat.ts` is `getBuiltinModel` (providers/all). `it.each` cases are one test per input.
//! - `onPayload` cannot throw in Rust, so [`capture_codex_max_request`] records the payload and aborts the request's
//!   signal, which stops the request before it is sent as upstream's throw does.
//! - The cases that build a Codex request need the OpenAI Codex Responses API (task ai-codex-src, which depends on
//!   this task). They are ported and ignored until it lands.

use std::sync::Arc;

use base64::Engine;
use parking_lot::Mutex;
use pi_ai::api::openai_codex_responses::stream_simple as stream_simple_openai_codex_responses;
use pi_ai::models::{clamp_thinking_level, get_supported_thinking_levels};
use pi_ai::providers::all::get_builtin_model;
use pi_ai::types::{Context, Model, ModelThinkingLevel, SimpleStreamOptions, ThinkingLevel};
use pi_ai::utils::transcript::normalize_context;
use pi_js::AbortController;
use serde_json::{Value, json};

fn get_model(provider: &str, id: &str) -> Option<Model> {
    get_builtin_model(provider, id)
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

fn mock_token() -> String {
    let payload = base64::engine::general_purpose::STANDARD.encode(
        pi_js::stringify(
            &json!({ "https://api.openai.com/auth": { "chatgpt_account_id": "acc_test" } }),
        )
        .as_bytes(),
    );
    format!("aaa.{payload}.bbb")
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

/// Builds the Codex request for the max thinking level without sending it.
async fn capture_codex_max_request(model: &Model) -> Option<Value> {
    let context = normalize_context(&Context {
        system_prompt: Some("You are a helpful assistant.".to_owned()),
        messages: vec![
            serde_json::from_value(
                json!({ "role": "user", "content": "Hello", "timestamp": now() }),
            )
            .unwrap(),
        ],
        ..Context::default()
    });
    let payload: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let controller = Arc::new(AbortController::new());
    let mut options = SimpleStreamOptions {
        reasoning: Some(ThinkingLevel::Max),
        ..SimpleStreamOptions::default()
    };
    options.api_key = Some(mock_token());
    options.signal = Some(controller.signal().clone());
    let captured = payload.clone();
    let stop = controller.clone();
    options.on_payload = Some(Arc::new(move |request, _model| {
        *captured.lock() = Some(request);
        stop.abort(None);
        Box::pin(async { None })
    }));
    stream_simple_openai_codex_responses(model, &context, Some(options))
        .result()
        .await;
    payload.lock().take()
}

fn ordinary_model(fields: Value) -> Model {
    let mut model = json!({
        "id": "ordinary-reasoning",
        "name": "Ordinary Reasoning",
        "api": "openai-completions",
        "provider": "test",
        "baseUrl": "https://example.com/v1",
        "reasoning": true,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 128000,
        "maxTokens": 4096,
    });
    for (key, value) in fields.as_object().unwrap() {
        model[key] = value.clone();
    }
    serde_json::from_value(model).unwrap()
}

mod max_thinking_level {
    use super::*;

    #[test]
    fn is_opt_in_for_ordinary_reasoning_models() {
        let model = ordinary_model(json!({}));

        assert_eq!(levels(&model), ["off", "minimal", "low", "medium", "high"]);
        assert_eq!(
            clamp_thinking_level(&model, ModelThinkingLevel::Max),
            ModelThinkingLevel::High
        );
    }

    fn exposes_xhigh_and_max_for_openai_codex(model_id: &str) {
        let model = get_model("openai-codex", model_id).expect("model is defined");
        let map = model.thinking_level_map.clone().unwrap_or_default();
        assert_eq!(map.xhigh, Some(Some("xhigh".to_owned())));
        assert_eq!(map.max, Some(Some("max".to_owned())));
        assert_eq!(
            levels(&model),
            ["off", "minimal", "low", "medium", "high", "xhigh", "max"]
        );
    }

    #[test]
    fn exposes_xhigh_and_max_for_openai_codex_gpt_5_6_luna() {
        exposes_xhigh_and_max_for_openai_codex("gpt-5.6-luna");
    }

    #[test]
    fn exposes_xhigh_and_max_for_openai_codex_gpt_5_6_sol() {
        exposes_xhigh_and_max_for_openai_codex("gpt-5.6-sol");
    }

    #[test]
    fn exposes_xhigh_and_max_for_openai_codex_gpt_5_6_terra() {
        exposes_xhigh_and_max_for_openai_codex("gpt-5.6-terra");
    }

    #[test]
    fn exposes_xhigh_and_max_for_openai_codex_gpt_6_luna() {
        exposes_xhigh_and_max_for_openai_codex("gpt-6-luna");
    }

    #[test]
    fn exposes_xhigh_and_max_for_openai_codex_gpt_6_sol() {
        exposes_xhigh_and_max_for_openai_codex("gpt-6-sol");
    }

    #[test]
    fn supports_a_hole_between_high_and_max() {
        let model = ordinary_model(json!({
            "id": "high-and-max",
            "name": "High and Max",
            "thinkingLevelMap": { "xhigh": null, "max": "max" },
        }));

        assert_eq!(
            levels(&model),
            ["off", "minimal", "low", "medium", "high", "max"]
        );
        assert_eq!(
            clamp_thinking_level(&model, ModelThinkingLevel::Xhigh),
            ModelThinkingLevel::Max
        );
    }

    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex(model_id: &str) {
        let model = get_model("openai-codex", model_id).expect("model is defined");
        let request = capture_codex_max_request(&model)
            .await
            .expect("the request payload is captured");
        assert_eq!(request["reasoning"]["effort"], "max");
        assert_eq!(request["reasoning"]["summary"], "auto");
        let input = request["input"].as_array().expect("input is an array");
        assert!(
            !input
                .iter()
                .any(|item| item["type"] == "configuration_update"),
            "{request:#}"
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: needs OpenAI Codex Responses request building (task ai-codex-src, which depends on this task)"]
    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex_gpt_5_6_sol() {
        sends_max_as_the_initial_reasoning_effort_for_openai_codex("gpt-5.6-sol").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: needs OpenAI Codex Responses request building (task ai-codex-src, which depends on this task)"]
    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex_gpt_6_astra() {
        sends_max_as_the_initial_reasoning_effort_for_openai_codex("gpt-6-astra").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: needs OpenAI Codex Responses request building (task ai-codex-src, which depends on this task)"]
    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex_gpt_6_sol() {
        sends_max_as_the_initial_reasoning_effort_for_openai_codex("gpt-6-sol").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: needs OpenAI Codex Responses request building (task ai-codex-src, which depends on this task)"]
    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex_gpt_6_luna() {
        sends_max_as_the_initial_reasoning_effort_for_openai_codex("gpt-6-luna").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: needs OpenAI Codex Responses request building (task ai-codex-src, which depends on this task)"]
    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex_gpt_6_1_sol() {
        sends_max_as_the_initial_reasoning_effort_for_openai_codex("gpt-6.1-sol").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: needs OpenAI Codex Responses request building (task ai-codex-src, which depends on this task)"]
    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex_gpt_6_1_terra() {
        sends_max_as_the_initial_reasoning_effort_for_openai_codex("gpt-6.1-terra").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: needs OpenAI Codex Responses request building (task ai-codex-src, which depends on this task)"]
    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex_gpt_6_2_astra() {
        sends_max_as_the_initial_reasoning_effort_for_openai_codex("gpt-6.2-astra").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: needs OpenAI Codex Responses request building (task ai-codex-src, which depends on this task)"]
    async fn sends_max_as_the_initial_reasoning_effort_for_openai_codex_gpt_6_2_sol() {
        sends_max_as_the_initial_reasoning_effort_for_openai_codex("gpt-6.2-sol").await;
    }
}
