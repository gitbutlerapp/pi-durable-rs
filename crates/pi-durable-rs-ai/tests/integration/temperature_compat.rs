//! The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use base64::Engine;
use parking_lot::Mutex;
use pi_durable_rs_ai::api::openai_codex_responses::stream_simple;
use pi_durable_rs_ai::providers::all::get_builtin_model;
use pi_durable_rs_ai::types::{Context, Model, SimpleStreamOptions, ThinkingLevel};
use pi_durable_rs_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

fn make_context() -> Context {
    serde_json::from_value(json!({
        "messages": [{ "role": "user", "content": "Hello", "timestamp": 1 }],
    }))
    .unwrap()
}

async fn capture_payload(model: &Model, options: SimpleStreamOptions) -> Value {
    let captured: Arc<Mutex<Option<Value>>> = Arc::default();
    let capture = captured.clone();

    let mut payload_capture_model = model.clone();
    payload_capture_model.base_url = "http://127.0.0.1:9".to_owned();

    let mut options = options;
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

mod temperature_compatibility_across_apis {
    use super::*;

    #[tokio::test]
    async fn never_sends_temperature_on_openai_codex_responses_which_the_chatgpt_codex_backend_rejects()
     {
        let _env = lock_env_async().await;
        let model = get_builtin_model("openai-codex", "gpt-6-luna").unwrap();
        assert!(
            model
                .compat
                .as_ref()
                .is_none_or(|compat| !compat.contains_key("supportsTemperature"))
        );

        // Codex reads the account ID from the token before building the request.
        let claims = base64::engine::general_purpose::STANDARD.encode(
            pi_durable_rs_js::stringify(
                &json!({ "https://api.openai.com/auth": { "chatgpt_account_id": "acc_test" } }),
            )
            .as_bytes(),
        );
        let api_key = format!("aaa.{claims}.bbb");
        let options = |reasoning: Option<ThinkingLevel>| {
            let mut options = SimpleStreamOptions::default();
            options.base.temperature = Some(0.5);
            options.api_key = Some(api_key.clone());
            options.reasoning = reasoning;
            options
        };
        let off_payload = capture_payload(&model, options(None)).await;
        assert_eq!(off_payload["reasoning"]["effort"], "none");
        assert!(off_payload.get("temperature").is_none());

        let on_payload = capture_payload(&model, options(Some(ThinkingLevel::High))).await;
        assert!(on_payload.get("temperature").is_none());

        // Custom Codex models without compat get the same treatment.
        let mut custom = model.clone();
        custom.id = "custom-codex".to_owned();
        custom.compat = None;
        let custom_payload = capture_payload(&custom, options(None)).await;
        assert!(custom_payload.get("temperature").is_none());
    }
}
