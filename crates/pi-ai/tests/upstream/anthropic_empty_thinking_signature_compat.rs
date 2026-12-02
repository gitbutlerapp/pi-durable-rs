//! Port of packages/ai/test/anthropic-empty-thinking-signature-compat.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `getModel`, `getModels` and `streamSimple` from compat.ts are `get_builtin_model` and `get_builtin_models` of
//!   providers/all.rs, and the Anthropic Messages `stream_simple` on the normalized context, which is what compat.ts
//!   calls for these models.
//! - `it.each` cases are one test per row, named after the row.
//! - The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::stream_simple;
use pi_ai::providers::all::{get_builtin_model, get_builtin_models};
use pi_ai::types::{Context, Model, SimpleStreamOptions};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

fn make_model(allow_empty_signature: Option<bool>) -> Model {
    let mut model = json!({
        "id": "mimo-v2.6-pro",
        "name": "MiMo-V2.5-Pro",
        "api": "anthropic-messages",
        "provider": "xiaomi-token-plan-ams",
        "baseUrl": "http://127.0.0.1:9/anthropic",
        "reasoning": true,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 1048576,
        "maxTokens": 1024,
    });
    if let Some(allow_empty_signature) = allow_empty_signature {
        model["compat"] = json!({ "allowEmptySignature": allow_empty_signature });
    }
    serde_json::from_value(model).unwrap()
}

fn assistant_json(thinking_signature: &str, thinking: &str, provider: &str, model: &str) -> Value {
    json!({
        "role": "assistant",
        "content": [{ "type": "thinking", "thinking": thinking, "thinkingSignature": thinking_signature }],
        "provider": provider,
        "api": "anthropic-messages",
        "model": model,
        "timestamp": 1,
        "usage": {
            "input": 0,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        },
        "stopReason": "stop",
    })
}

fn context_of(assistant: Value) -> Context {
    serde_json::from_value(json!({
        "messages": [
            { "role": "user", "content": "first", "timestamp": 1 },
            assistant,
            { "role": "user", "content": "second", "timestamp": 1 },
        ],
    }))
    .unwrap()
}

fn make_context(thinking_signature: &str, thinking: &str) -> Context {
    context_of(assistant_json(
        thinking_signature,
        thinking,
        "xiaomi-token-plan-ams",
        "mimo-v2.6-pro",
    ))
}

async fn capture_payload(model: &Model, context: &Context) -> Value {
    let captured: Arc<Mutex<Option<Value>>> = Arc::default();
    let capture = captured.clone();
    let mut options = SimpleStreamOptions::default();
    options.base.api_key = Some("fake-key".to_owned());
    options.base.on_payload = Some(Arc::new(move |payload, _model| {
        *capture.lock() = Some(payload);
        Box::pin(async { Err("payload captured".into()) })
    }));
    stream_simple(model, &normalize_context(context), Some(options))
        .result()
        .await;
    let payload = captured.lock().take();
    payload.expect("Expected payload capture before request")
}

fn assistant_content(payload: &Value) -> &Value {
    let assistant = payload["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "assistant")
        .expect("assistant message");
    &assistant["content"]
}

mod anthropic_empty_thinking_signature_compat {
    use super::*;

    #[tokio::test]
    async fn converts_empty_signature_thinking_to_text_by_default() {
        let _env = lock_env_async().await;
        let payload =
            capture_payload(&make_model(None), &make_context("", "internal reasoning")).await;
        assert_eq!(
            assistant_content(&payload),
            &json!([{ "type": "text", "text": "internal reasoning" }])
        );
    }

    #[tokio::test]
    async fn preserves_empty_thinking_text_when_the_signature_is_present() {
        let _env = lock_env_async().await;
        let payload =
            capture_payload(&make_model(None), &make_context("signed-thinking", "")).await;
        assert_eq!(
            assistant_content(&payload),
            &json!([{ "type": "thinking", "thinking": "", "signature": "signed-thinking" }])
        );
    }

    #[tokio::test]
    async fn preserves_empty_signature_thinking_when_allowemptysignature_is_enabled() {
        let _env = lock_env_async().await;
        let payload = capture_payload(
            &make_model(Some(true)),
            &make_context(" ", "internal reasoning"),
        )
        .await;
        assert_eq!(
            assistant_content(&payload),
            &json!([{ "type": "thinking", "thinking": "internal reasoning", "signature": "" }])
        );
    }

    // Regression for #9676: Vercel AI Gateway emits unsigned thinking for translated models.
    #[test]
    fn allows_empty_thinking_signatures_for_every_vercel_ai_gateway_model() {
        let models = get_builtin_models("vercel-ai-gateway");
        assert!(!models.is_empty());
        assert!(models.iter().all(|model| {
            model
                .compat
                .as_ref()
                .and_then(|compat| compat.get("allowEmptySignature"))
                == Some(&json!(true))
        }));
    }

    // Regression for #9323: Fireworks emits unsigned thinking that must survive replay.
    /// `it.each(...)("preserves unsigned thinking for Fireworks %s")`.
    async fn preserves_unsigned_thinking_for_fireworks(model_id: &str) {
        let _env = lock_env_async().await;
        let model = get_builtin_model("fireworks", model_id).unwrap();
        assert_eq!(
            model
                .compat
                .as_ref()
                .and_then(|compat| compat.get("allowEmptySignature")),
            Some(&json!(true))
        );
        let mut assistant = assistant_json("", "internal reasoning", "fireworks", model_id);
        assistant["content"]
            .as_array_mut()
            .unwrap()
            .push(json!({ "type": "text", "text": "answer" }));
        let context = context_of(assistant);
        let payload = capture_payload(&model, &context).await;
        assert_eq!(
            assistant_content(&payload),
            &json!([
                { "type": "thinking", "thinking": "internal reasoning", "signature": "" },
                { "type": "text", "text": "answer" },
            ])
        );
    }

    #[tokio::test]
    async fn preserves_unsigned_thinking_for_fireworks_deepseek_v4p1_flash() {
        preserves_unsigned_thinking_for_fireworks("accounts/fireworks/models/deepseek-v4p1-flash")
            .await;
    }

    #[tokio::test]
    async fn preserves_unsigned_thinking_for_fireworks_qwen3p8_max() {
        preserves_unsigned_thinking_for_fireworks("accounts/fireworks/models/qwen3p8-max").await;
    }

    #[tokio::test]
    async fn preserves_unsigned_thinking_for_fireworks_qwen3p8_2p4t_a95b() {
        preserves_unsigned_thinking_for_fireworks("accounts/fireworks/models/qwen3p8-2p4t-a95b")
            .await;
    }

    #[tokio::test]
    async fn preserves_unsigned_thinking_for_fireworks_ember_1() {
        preserves_unsigned_thinking_for_fireworks("accounts/fireworks/models/ember-1").await;
    }
}
