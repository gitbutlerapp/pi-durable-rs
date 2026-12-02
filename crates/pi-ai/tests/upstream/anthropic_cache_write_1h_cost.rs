//! Port of packages/ai/test/anthropic-cache-write-1h-cost.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - There is no Anthropic SDK client to inject (api/anthropic_messages.rs, deviations). `createFakeAnthropicClient`
//!   is a `fetch` that answers every request with the given SSE body, and the options carry an API key, which an
//!   injected client upstream does not need.
//! - `getModel` and `normalizeContext` from compat.ts are `get_builtin_model` of providers/all.rs and
//!   `normalize_context` of utils/transcript.rs.
//! - The cases read the process environment through pi-ai, so they hold the target's environment lock (env_lock.rs).

use std::sync::Arc;

use futures::FutureExt;
use pi_ai::api::anthropic_messages::{AnthropicOptions, stream_anthropic};
use pi_ai::providers::all::get_builtin_model;
use pi_ai::types::{AssistantMessage, Context, FetchFunction, Model, TranscriptContext};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Map, Value, json};

use crate::env_lock::lock_env_async;

struct SseEvent {
    event: &'static str,
    data: String,
}

fn sse_event(event: &'static str, data: Value) -> SseEvent {
    SseEvent {
        event,
        data: pi_js::stringify(&data),
    }
}

/// The body of `createSseResponse(events)`.
fn create_sse_response(events: &[SseEvent]) -> String {
    events
        .iter()
        .map(|SseEvent { event, data }| format!("event: {event}\ndata: {data}\n"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// `createFakeAnthropicClient(response)`: a fetch that answers with `body`.
fn create_fake_anthropic_client(body: String) -> FetchFunction {
    Arc::new(move |_request| {
        let response: reqwest::Response = http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(body.clone())
            .unwrap()
            .into();
        async move { Ok(response) }.boxed()
    })
}

fn events_with_cache_creation(cache_creation: Option<Value>) -> Vec<SseEvent> {
    let mut start_usage = Map::new();
    start_usage.insert("input_tokens".to_owned(), json!(100));
    start_usage.insert("output_tokens".to_owned(), json!(0));
    start_usage.insert("cache_read_input_tokens".to_owned(), json!(0));
    start_usage.insert("cache_creation_input_tokens".to_owned(), json!(1_000_000));
    if let Some(cache_creation) = cache_creation {
        start_usage.insert("cache_creation".to_owned(), cache_creation);
    }
    vec![
        sse_event(
            "message_start",
            json!({ "type": "message_start", "message": { "id": "msg_test", "usage": start_usage } }),
        ),
        sse_event(
            "content_block_start",
            json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
        ),
        sse_event(
            "content_block_delta",
            json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "Hi" } }),
        ),
        sse_event(
            "content_block_stop",
            json!({ "type": "content_block_stop", "index": 0 }),
        ),
        sse_event(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": { "stop_reason": "end_turn" },
                "usage": {
                    "input_tokens": 100,
                    "output_tokens": 5,
                    "cache_read_input_tokens": 0,
                    "cache_creation_input_tokens": 1_000_000,
                },
            }),
        ),
        sse_event("message_stop", json!({ "type": "message_stop" })),
    ]
}

// claude-opus-4-8: input 5, cacheWrite (5m) 6.25 per Mtok. 1h write = 2x input = 10.
fn context() -> TranscriptContext {
    normalize_context(
        &serde_json::from_value::<Context>(
            json!({ "messages": [{ "role": "user", "content": "hi", "timestamp": 1 }] }),
        )
        .unwrap(),
    )
}

fn get_model(provider: &str, id: &str) -> Model {
    get_builtin_model(provider, id).unwrap_or_else(|| panic!("no model {provider}/{id}"))
}

async fn stream_with_client(model: &Model, body: String) -> AssistantMessage {
    let mut options = AnthropicOptions::default();
    options.base.api_key = Some("test-key".to_owned());
    options.base.fetch = Some(create_fake_anthropic_client(body));
    stream_anthropic(model, &context(), Some(options))
        .result()
        .await
}

/// `expect(actual).toBeCloseTo(expected, digits)`.
#[track_caller]
fn assert_close(actual: f64, expected: f64, digits: i32) {
    assert!(
        (actual - expected).abs() < 10f64.powi(-digits) / 2.0,
        "{actual} is not close to {expected}"
    );
}

mod anthropic_1h_cache_write_cost {
    use super::*;

    #[tokio::test]
    async fn prices_the_1h_portion_at_2x_input_and_the_rest_at_the_5m_rate() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-opus-4-8");
        let response = create_sse_response(&events_with_cache_creation(Some(json!({
            "ephemeral_5m_input_tokens": 600_000,
            "ephemeral_1h_input_tokens": 400_000,
        }))));
        let result = stream_with_client(&model, response).await;

        assert_eq!(result.usage.cache_write, 1_000_000.0);
        assert_eq!(result.usage.cache_write_1h, Some(400_000.0));
        // 600k * 6.25/Mtok + 400k * 10/Mtok = 3.75 + 4.0 = 7.75
        assert_close(result.usage.cost.cache_write, 7.75, 10);
    }

    // Regression for #9210: Vercel AI Gateway sends cache usage in message_delta, not message_start.
    #[tokio::test]
    async fn prices_1h_cache_writes_reported_only_in_message_delta() {
        let _env = lock_env_async().await;
        let model = get_model("vercel-ai-gateway", "anthropic/claude-haiku-4.5");
        let response = create_sse_response(&[
            sse_event(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": { "id": "msg_test", "usage": { "input_tokens": 0, "output_tokens": 0 } },
                }),
            ),
            sse_event(
                "message_delta",
                json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "end_turn" },
                    "usage": {
                        "input_tokens": 3,
                        "output_tokens": 4,
                        "cache_creation_input_tokens": 6535,
                        "cache_creation": { "ephemeral_5m_input_tokens": 0, "ephemeral_1h_input_tokens": 6535 },
                    },
                }),
            ),
            sse_event("message_stop", json!({ "type": "message_stop" })),
        ]);
        let result = stream_with_client(&model, response).await;

        assert_eq!(result.usage.cache_write, 6535.0);
        assert_eq!(result.usage.cache_write_1h, Some(6535.0));
        assert_close(
            result.usage.cost.cache_write,
            (6535.0 * model.cost.input * 2.0) / 1_000_000.0,
            10,
        );
    }

    #[tokio::test]
    async fn falls_back_to_the_5m_rate_when_no_breakdown_is_reported() {
        let _env = lock_env_async().await;
        let model = get_model("anthropic", "claude-opus-4-8");
        let response = create_sse_response(&events_with_cache_creation(None));
        let result = stream_with_client(&model, response).await;

        assert_eq!(result.usage.cache_write, 1_000_000.0);
        assert_eq!(result.usage.cache_write_1h.unwrap_or(0.0), 0.0);
        // 1M * 6.25/Mtok = 6.25
        assert_close(result.usage.cost.cache_write, 6.25, 10);
    }
}
