//! Port of packages/ai/test/anthropic-eager-tool-input-compat.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream listens on 127.0.0.1 with `node:http` and reads the request the SDK sends there. Here a `fetch` reads
//!   the same request (its headers and JSON body) and answers with the empty event stream the server writes.
//! - `Type.Object({ value: Type.String() })` is its JSON schema.
//! - The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_ai::providers::model_schema::CacheRetention;
use pi_ai::types::{AssistantMessageEvent, Context, Model, Tool};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

use crate::env_lock::lock_env_async;

/// `CapturedRequest`.
struct CapturedRequest {
    headers: http::HeaderMap,
    body: Value,
}

fn create_model(base_url: &str, compat: Option<Value>) -> Model {
    let mut all_compat = json!({ "forceAdaptiveThinking": true });
    if let Some(Value::Object(compat)) = compat {
        all_compat.as_object_mut().unwrap().extend(compat);
    }
    serde_json::from_value(json!({
        "id": "claude-opus-4-8",
        "name": "Claude Opus 4.8",
        "api": "anthropic-messages",
        "provider": "test-anthropic",
        "baseUrl": base_url,
        "reasoning": true,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 200000,
        "maxTokens": 32000,
        "compat": all_compat,
    }))
    .unwrap()
}

fn tool() -> Tool {
    serde_json::from_value(json!({
        "name": "lookup",
        "description": "Look up a value",
        "parameters": {
            "type": "object",
            "properties": { "value": { "type": "string" } },
            "required": ["value"],
        },
    }))
    .unwrap()
}

fn create_context(tools: Vec<Tool>) -> Context {
    let mut context = Context {
        messages: vec![
            serde_json::from_value(
                json!({ "role": "user", "content": "Use the tool", "timestamp": 1 }),
            )
            .unwrap(),
        ],
        ..Context::default()
    };
    if !tools.is_empty() {
        context.tools = Some(tools);
    }
    context
}

async fn capture_anthropic_request(compat: Option<Value>, context: Context) -> CapturedRequest {
    let captured: Arc<Mutex<Option<CapturedRequest>>> = Arc::default();
    let capture = captured.clone();
    let mut options = AnthropicOptions::default();
    options.base.api_key = Some("test-key".to_owned());
    options.base.cache_retention = Some(CacheRetention::None);
    options.base.fetch = Some(Arc::new(move |request: reqwest::Request| {
        *capture.lock() = Some(CapturedRequest {
            headers: request.headers().clone(),
            body: serde_json::from_slice(request.body().and_then(|body| body.as_bytes()).unwrap())
                .unwrap(),
        });
        // writeEmptySseResponse
        let response: reqwest::Response = http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(String::new())
            .unwrap()
            .into();
        async move { Ok(response) }.boxed()
    }));

    let stream = stream_anthropic(
        &create_model("http://127.0.0.1:9", compat),
        &normalize_context(&context),
        Some(options),
    );
    let mut events = stream.iter();
    while let Some(event) = events.next().await {
        if matches!(
            event,
            AssistantMessageEvent::Done { .. } | AssistantMessageEvent::Error { .. }
        ) {
            break;
        }
    }

    captured
        .lock()
        .take()
        .expect("Anthropic request was not captured")
}

fn get_first_tool(body: &Value) -> &Value {
    let first = body["tools"]
        .as_array()
        .and_then(|tools| tools.first())
        .filter(|tool| tool.is_object());
    first.expect("Expected first tool in request body")
}

mod anthropic_eager_tool_input_streaming_compatibility {
    use super::*;

    #[tokio::test]
    async fn sends_per_tool_eager_input_streaming_by_default() {
        let _env = lock_env_async().await;
        let request = capture_anthropic_request(None, create_context(vec![tool()])).await;

        assert_eq!(get_first_tool(&request.body)["eager_input_streaming"], true);
        assert!(request.headers.get("anthropic-beta").is_none());
    }

    #[tokio::test]
    async fn uses_the_legacy_fine_grained_tool_streaming_beta_when_eager_tool_input_streaming_is_disabled()
     {
        let _env = lock_env_async().await;
        let request = capture_anthropic_request(
            Some(json!({ "supportsEagerToolInputStreaming": false })),
            create_context(vec![tool()]),
        )
        .await;

        assert!(
            get_first_tool(&request.body)
                .get("eager_input_streaming")
                .is_none()
        );
        assert_eq!(
            request.headers.get("anthropic-beta").unwrap(),
            "fine-grained-tool-streaming-2025-05-14"
        );
    }

    #[tokio::test]
    async fn does_not_send_the_legacy_fine_grained_tool_streaming_beta_when_there_are_no_tools() {
        let _env = lock_env_async().await;
        let request = capture_anthropic_request(
            Some(json!({ "supportsEagerToolInputStreaming": false })),
            create_context(Vec::new()),
        )
        .await;

        assert!(request.body.get("tools").is_none());
        assert!(request.headers.get("anthropic-beta").is_none());
    }
}
