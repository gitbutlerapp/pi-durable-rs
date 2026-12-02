//! Port of packages/ai/test/anthropic-error-tool-result-images.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `streamSimple` from compat.ts is the Anthropic Messages `stream_simple` on the normalized context, which is what
//!   compat.ts calls for this model.
//! - The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::stream_simple;
use pi_ai::providers::model_schema::CacheRetention;
use pi_ai::types::{Context, Model, SimpleStreamOptions};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

fn model() -> Model {
    serde_json::from_value(json!({
        "id": "claude-test",
        "name": "Claude Test",
        "api": "anthropic-messages",
        "provider": "anthropic",
        "baseUrl": "http://127.0.0.1:9",
        "reasoning": false,
        "input": ["text", "image"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 200000,
        "maxTokens": 1024,
    }))
    .unwrap()
}

fn assistant() -> Value {
    json!({
        "role": "assistant",
        "content": [
            { "type": "toolCall", "id": "call-1", "name": "codemode", "arguments": {} },
            { "type": "toolCall", "id": "call-2", "name": "read", "arguments": {} },
        ],
        "api": "anthropic-messages",
        "provider": "anthropic",
        "model": "claude-test",
        "usage": {
            "input": 0,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        },
        "stopReason": "toolUse",
        "timestamp": 1,
    })
}

async fn capture_payload(context: Value) -> Value {
    let context: Context = serde_json::from_value(context).unwrap();
    let captured: Arc<Mutex<Option<Value>>> = Arc::default();
    let capture = captured.clone();
    let mut options = SimpleStreamOptions::default();
    options.base.api_key = Some("fake-key".to_owned());
    options.base.cache_retention = Some(CacheRetention::None);
    options.base.on_payload = Some(Arc::new(move |payload, _model| {
        *capture.lock() = Some(payload);
        Box::pin(async { Err("payload captured".into()) })
    }));
    stream_simple(&model(), &normalize_context(&context), Some(options))
        .result()
        .await;
    let payload = captured.lock().take();
    payload.expect("Expected payload capture before request")
}

fn image(data: &str) -> Value {
    json!({ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": data } })
}

mod anthropic_error_tool_results_with_images {
    use super::*;

    // Regression for #10794: Anthropic rejects error tool results that contain images.
    #[tokio::test]
    async fn moves_the_images_after_the_tool_results_of_the_turn() {
        let _env = lock_env_async().await;
        let payload = capture_payload(json!({
            "messages": [
                { "role": "user", "content": "Show the screenshots", "timestamp": 1 },
                assistant(),
                {
                    "role": "toolResult",
                    "toolCallId": "call-1",
                    "toolName": "codemode",
                    "content": [
                        { "type": "text", "text": "Script failed" },
                        { "type": "image", "data": "AAAA", "mimeType": "image/png" },
                        { "type": "image", "data": "CCCC", "mimeType": "image/png" },
                        { "type": "text", "text": "Script error" },
                    ],
                    "isError": true,
                    "timestamp": 1,
                },
                {
                    "role": "toolResult",
                    "toolCallId": "call-2",
                    "toolName": "read",
                    "content": [{ "type": "image", "data": "BBBB", "mimeType": "image/png" }],
                    "isError": false,
                    "timestamp": 1,
                },
            ],
        }))
        .await;

        assert_eq!(
            payload["messages"][2],
            json!({
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "call-1",
                        "content": "Script failed\n(image attached after the tool results)\nScript error",
                        "is_error": true,
                    },
                    {
                        "type": "tool_result",
                        "tool_use_id": "call-2",
                        "content": [{ "type": "text", "text": "(see attached image)" }, image("BBBB")],
                        "is_error": false,
                    },
                    { "type": "text", "text": "Images from the error result of tool call call-1 (codemode):" },
                    image("AAAA"),
                    image("CCCC"),
                ],
            })
        );
    }

    #[tokio::test]
    async fn keeps_error_tool_results_without_images_unchanged() {
        let _env = lock_env_async().await;
        let mut assistant = assistant();
        assistant["content"].as_array_mut().unwrap().truncate(1);
        let payload = capture_payload(json!({
            "messages": [
                { "role": "user", "content": "Run it", "timestamp": 1 },
                assistant,
                {
                    "role": "toolResult",
                    "toolCallId": "call-1",
                    "toolName": "codemode",
                    "content": [{ "type": "text", "text": "Script failed" }],
                    "isError": true,
                    "timestamp": 1,
                },
            ],
        }))
        .await;

        assert_eq!(
            payload["messages"][2],
            json!({
                "role": "user",
                "content": [{ "type": "tool_result", "tool_use_id": "call-1", "content": "Script failed", "is_error": true }],
            })
        );
    }
}
