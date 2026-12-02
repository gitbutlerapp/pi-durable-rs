//! Port of packages/ai/test/anthropic-force-adaptive-thinking.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `getModel` and `streamSimple` from compat.ts are `get_builtin_model` of providers/all.rs and the Anthropic
//!   Messages `stream_simple` on the normalized context, which is what compat.ts calls for these models.
//! - The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::stream_simple;
use pi_ai::providers::all::get_builtin_model;
use pi_ai::providers::model_schema::ThinkingLevel;
use pi_ai::types::{Context, Model, SimpleStreamOptions};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

fn make_context() -> Context {
    serde_json::from_value(json!({
        "messages": [{ "role": "user", "content": "Hello", "timestamp": 1 }],
    }))
    .unwrap()
}

fn make_custom_model(compat: Option<Value>) -> Model {
    let mut model = json!({
        // Id intentionally does not match any built-in adaptive substring. This
        // mirrors corporate proxy schemes such as `anthropic--claude-opus-latest`.
        "id": "vendor--claude-opus-latest",
        "name": "Vendor Proxy Opus Latest",
        "api": "anthropic-messages",
        "provider": "vendor-proxy",
        "baseUrl": "http://127.0.0.1:9",
        "reasoning": true,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 200000,
        "maxTokens": 32000,
    });
    if let Some(compat) = compat {
        model["compat"] = compat;
    }
    serde_json::from_value(model).unwrap()
}

fn get_model(provider: &str, id: &str) -> Model {
    get_builtin_model(provider, id).unwrap_or_else(|| panic!("no model {provider}/{id}"))
}

fn reasoning(level: ThinkingLevel) -> SimpleStreamOptions {
    SimpleStreamOptions {
        reasoning: Some(level),
        ..SimpleStreamOptions::default()
    }
}

async fn capture_payload(model: &Model, options: Option<SimpleStreamOptions>) -> Value {
    let captured: Arc<Mutex<Option<Value>>> = Arc::default();
    let capture = captured.clone();

    let mut payload_capture_model = model.clone();
    payload_capture_model.base_url = "http://127.0.0.1:9".to_owned();

    let mut options = options.unwrap_or_default();
    options.api_key = Some("fake-key".to_owned());
    options.on_payload = Some(Arc::new(move |payload, _model| {
        *capture.lock() = Some(payload);
        Box::pin(async { Err("payload captured".into()) })
    }));
    stream_simple(
        &payload_capture_model,
        &normalize_context(&make_context()),
        Some(options),
    )
    .result()
    .await;

    let payload = captured.lock().take();
    payload.expect("Expected payload to be captured before request failure")
}

mod anthropic_forceadaptivethinking_compat_override {
    use super::*;

    #[tokio::test]
    async fn sends_legacy_thinking_payload_for_custom_model_ids_by_default() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &make_custom_model(None),
            Some(reasoning(ThinkingLevel::Medium)),
        )
        .await;

        assert_eq!(payload["thinking"]["type"], "enabled");
        assert!(payload.get("output_config").is_none());
    }

    #[tokio::test]
    async fn sends_adaptive_thinking_payload_when_compat_forceadaptivethinking_is_true() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &make_custom_model(Some(json!({ "forceAdaptiveThinking": true }))),
            Some(reasoning(ThinkingLevel::Medium)),
        )
        .await;

        assert_eq!(
            payload["thinking"],
            json!({ "type": "adaptive", "display": "summarized" })
        );
        assert_eq!(payload["output_config"], json!({ "effort": "medium" }));
    }

    #[tokio::test]
    async fn uses_adaptive_thinking_with_native_xhigh_effort_for_claude_fable_5() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-fable-5"),
            Some(reasoning(ThinkingLevel::Xhigh)),
        )
        .await;

        assert_eq!(
            payload["thinking"],
            json!({ "type": "adaptive", "display": "summarized" })
        );
        assert_eq!(payload["output_config"], json!({ "effort": "xhigh" }));
    }

    #[tokio::test]
    async fn allows_built_in_adaptive_models_to_opt_out_with_compat_forceadaptivethinking_false() {
        let _env = lock_env_async().await;
        let mut model = get_model("anthropic", "claude-opus-4-8");
        model.compat = Some(
            json!({ "forceAdaptiveThinking": false })
                .as_object()
                .unwrap()
                .clone(),
        );
        let payload = capture_payload(&model, Some(reasoning(ThinkingLevel::Medium))).await;

        assert_eq!(payload["thinking"]["type"], "enabled");
        assert!(payload.get("output_config").is_none());
    }

    #[tokio::test]
    async fn preserves_thinking_type_disabled_when_reasoning_is_off_regardless_of_override() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &make_custom_model(Some(json!({ "forceAdaptiveThinking": true }))),
            None,
        )
        .await;

        assert_eq!(payload["thinking"], json!({ "type": "disabled" }));
        assert!(payload.get("output_config").is_none());
    }
}
