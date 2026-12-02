//! Port of packages/ai/test/pre-generation-error.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream's `streamSimple` throws synchronously when auth is missing. The Rust adapters return a stream that ends
//!   with that error at once, before any request (api/anthropic_messages.rs and api/openai_codex_responses.rs,
//!   deviations), so `expectMissingAuthThrows` checks the stream's error message and that it is an error result.
//! - The Azure OpenAI Responses, Google Generative AI, Mistral, OpenAI Completions and OpenAI Responses adapters come
//!   in phase 7. The case is ignored until they land; its Anthropic and Codex checks pass with `--ignored`.

use pi_ai::types::{AssistantMessageEventStream, Context, Model, SimpleStreamOptions, StopReason};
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

async fn expect_missing_auth_throws(create: impl FnOnce() -> AssistantMessageEventStream) {
    let result = create().result().await;
    assert_eq!(result.stop_reason, StopReason::Error);
    assert_eq!(
        result.error_message.as_deref(),
        Some("No API key for provider: test-provider")
    );
}

mod direct_api_authentication {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: azure-openai-responses, google-generative-ai, mistral-conversations, openai-completions, openai-responses"]
    async fn throws_synchronously_when_auth_is_missing() {
        let context = normalize_context(&Context::default());
        let options = || Some(SimpleStreamOptions::default());
        expect_missing_auth_throws(|| {
            pi_ai::api::anthropic_messages::stream_simple(
                &model("anthropic-messages"),
                &context,
                options(),
            )
        })
        .await;
        // phase 7: streamAzure(model("azure-openai-responses"), context, {})
        // phase 7: streamGoogle(model("google-generative-ai"), context, {})
        // phase 7: streamMistral(model("mistral-conversations"), context, {})
        expect_missing_auth_throws(|| {
            pi_ai::api::openai_codex_responses::stream_simple(
                &model("openai-codex-responses"),
                &context,
                options(),
            )
        })
        .await;
        // phase 7: streamOpenAICompletions(model("openai-completions"), context, {})
        // phase 7: streamOpenAIResponses(model("openai-responses"), context, {})
    }
}
