//! Port of packages/ai/test/anthropic-temperature-compat.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `getModel` and `streamSimple` from compat.ts are `get_builtin_model` of providers/all.rs and the Anthropic
//!   Messages `stream_simple` on the normalized context, which is what compat.ts calls for these models.
//! - The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::stream_simple;
use pi_ai::providers::all::get_builtin_model;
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
        "id": "vendor--claude-opus-4-7",
        "name": "Vendor Proxy Opus 4.7",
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

fn temperature(value: f64) -> SimpleStreamOptions {
    let mut options = SimpleStreamOptions::default();
    options.base.temperature = Some(value);
    options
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

mod anthropic_temperature_compatibility {
    use super::*;

    #[tokio::test]
    async fn omits_temperature_for_claude_opus_4_7() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-opus-4-7"),
            Some(temperature(0.0)),
        )
        .await;

        assert!(payload.get("temperature").is_none());
    }

    #[tokio::test]
    async fn omits_temperature_for_claude_opus_4_8() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-opus-4-8"),
            Some(temperature(0.0)),
        )
        .await;

        assert!(payload.get("temperature").is_none());
    }

    #[tokio::test]
    async fn omits_default_temperature_for_claude_opus_4_7() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-opus-4-7"),
            Some(temperature(1.0)),
        )
        .await;

        assert!(payload.get("temperature").is_none());
    }

    #[tokio::test]
    async fn omits_temperature_for_claude_sonnet_5() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-sonnet-5"),
            Some(temperature(0.0)),
        )
        .await;

        assert!(payload.get("temperature").is_none());
    }

    #[tokio::test]
    async fn keeps_temperature_for_claude_opus_4_6() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-opus-4-6"),
            Some(temperature(0.0)),
        )
        .await;

        assert_eq!(payload["temperature"].as_f64(), Some(0.0));
    }

    #[tokio::test]
    async fn keeps_temperature_for_claude_sonnet_4_6() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &get_model("anthropic", "claude-sonnet-4-6"),
            Some(temperature(0.0)),
        )
        .await;

        assert_eq!(payload["temperature"].as_f64(), Some(0.0));
    }

    #[tokio::test]
    async fn omits_temperature_for_custom_models_with_supportstemperature_disabled() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &make_custom_model(Some(json!({ "supportsTemperature": false }))),
            Some(temperature(0.0)),
        )
        .await;

        assert!(payload.get("temperature").is_none());
    }
}
