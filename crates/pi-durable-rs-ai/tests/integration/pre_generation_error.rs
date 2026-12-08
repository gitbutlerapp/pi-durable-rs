//! When auth is missing, the adapters return a stream that ends with that error at once, before any request, so
//! [`expect_missing_auth_throws`] checks the stream's error message and that it is an error result.

use pi_durable_rs_ai::types::{
    AssistantMessageEventStream, Context, Model, SimpleStreamOptions, StopReason, TranscriptContext,
};
use pi_durable_rs_ai::utils::transcript::normalize_context;
use serde_json::json;

fn model(api: &str) -> Model {
    serde_json::from_value(json!({
        "id": "test-model",
        "name": "Test",
        "api": api,
        "provider": "test-provider",
        "baseUrl": "https://example.invalid",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 1_000,
        "maxTokens": 100,
    }))
    .unwrap()
}

/// `streamSimple` of the API module of `model.api`.
fn stream_simple(
    model: &Model,
    context: &TranscriptContext,
    options: SimpleStreamOptions,
) -> AssistantMessageEventStream {
    match model.api.as_str() {
        "anthropic-messages" => {
            pi_durable_rs_ai::api::anthropic_messages::stream_simple(model, context, Some(options))
        }
        "openai-codex-responses" => pi_durable_rs_ai::api::openai_codex_responses::stream_simple(
            model,
            context,
            Some(options),
        ),
        api => panic!("unsupported API: {api}"),
    }
}

async fn expect_missing_auth_throws(create: impl FnOnce() -> AssistantMessageEventStream) {
    let result = create().result().await;
    assert_eq!(result.stop_reason, StopReason::Error);
    assert_eq!(
        result.error_message.as_deref(),
        Some("No API key for provider: test-provider")
    );
}

/// One row of the case: `expectMissingAuthThrows(() => streamX(model(api), context, {}))`.
async fn expect_missing_auth_throws_for(api: &str) {
    let context = normalize_context(&Context::default());
    expect_missing_auth_throws(|| {
        stream_simple(&model(api), &context, SimpleStreamOptions::default())
    })
    .await;
}

mod direct_api_authentication {
    use super::*;

    #[tokio::test]
    async fn throws_synchronously_when_auth_is_missing_anthropic_messages() {
        expect_missing_auth_throws_for("anthropic-messages").await;
    }

    #[tokio::test]
    async fn throws_synchronously_when_auth_is_missing_openai_codex_responses() {
        expect_missing_auth_throws_for("openai-codex-responses").await;
    }
}
