//! Port of packages/ai/test/pre-generation-error.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream's `streamSimple` throws synchronously when auth is missing. The Rust adapters return a stream that ends
//!   with that error at once, before any request (api/anthropic_messages.rs and api/openai_codex_responses.rs,
//!   deviations), so `expectMissingAuthThrows` checks the stream's error message and that it is an error result.
//! - The Azure OpenAI Responses, Google Generative AI, Mistral, OpenAI Completions and OpenAI Responses adapters come
//!   in phase 7, and [`stream_simple`] panics for them. The case is split by adapter: the Anthropic and Codex rows
//!   run as `throws_synchronously_when_auth_is_missing_<api>`, and the case under upstream's name keeps the phase-7
//!   rows and is ignored until they land.

use pi_ai::types::{
    AssistantMessageEventStream, Context, Model, SimpleStreamOptions, StopReason, TranscriptContext,
};
use pi_ai::utils::transcript::normalize_context;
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
            pi_ai::api::anthropic_messages::stream_simple(model, context, Some(options))
        }
        "openai-codex-responses" => {
            pi_ai::api::openai_codex_responses::stream_simple(model, context, Some(options))
        }
        api => panic!("the {api} API comes in phase 7"),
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
    #[ignore = "phase 7: azure-openai-responses, google-generative-ai, mistral-conversations, openai-completions, openai-responses; port with their provider tasks; the anthropic and openai-codex rows run"]
    async fn throws_synchronously_when_auth_is_missing() {
        expect_missing_auth_throws_for("azure-openai-responses").await;
        expect_missing_auth_throws_for("google-generative-ai").await;
        expect_missing_auth_throws_for("mistral-conversations").await;
        expect_missing_auth_throws_for("openai-completions").await;
        expect_missing_auth_throws_for("openai-responses").await;
    }

    #[tokio::test]
    async fn throws_synchronously_when_auth_is_missing_anthropic_messages() {
        expect_missing_auth_throws_for("anthropic-messages").await;
    }

    #[tokio::test]
    async fn throws_synchronously_when_auth_is_missing_openai_codex_responses() {
        expect_missing_auth_throws_for("openai-codex-responses").await;
    }
}
