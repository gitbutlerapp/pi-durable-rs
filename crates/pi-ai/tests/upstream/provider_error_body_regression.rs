//! Port of packages/ai/test/provider-error-body-regression.test.ts at upstream 0b251093e.
//!
//! Per-tier provider regression for issues/provider-error-body-passthrough.
//!
//! Routes a 403-with-body error through the real provider catch path for one
//! representative per tier (Success Criterion 7): a body-blind text provider
//! (openai-completions), a status-only provider (openai-responses), and a
//! body-blind Bedrock provider. Each asserts the resulting errorMessage carries
//! both the HTTP status and the body reason. The image-provider tier is covered
//! by provider-error-body-passthrough.test.ts; the already-correct happy path
//! (no double body / no duplicated status) is asserted via the shared helper in
//! error-body.test.ts.
//!
//! Deviations:
//! - Upstream mocks the `openai` SDK, whose `create` throws an `APIError` with the parsed body on `.error`, and the
//!   Bedrock SDK, whose `send` rejects with `bedrockMock.sendError`. Rust providers call HTTP directly, so the OpenAI
//!   mock is a `fetch` that answers 403 with the parsed body under `error`, which is where the SDK reads `.error`
//!   from, and the Bedrock mock's error is an [`SdkError`] with the same fields, handed to [`stream_simple_bedrock`].
//! - The OpenAI Completions, OpenAI Responses and Bedrock Converse Stream APIs come in phase 7, so every case is
//!   ported and ignored; [`stream_openai_completions`], [`stream_openai_responses`] and [`stream_simple_bedrock`]
//!   panic until those APIs land.

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::providers::all::get_builtin_model;
use pi_ai::types::{
    AssistantMessage, AssistantMessageEventStream, Context, FetchFunction, Model,
    ProviderRequestOptions, ProviderStreamOptions, StopReason, StreamOptions, TranscriptContext,
};
use pi_ai::utils::error_body::{SdkError, SdkErrorMetadata, SdkErrorResponse, SdkErrorValue};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

/// `openaiMock.parsedBody`: the default parsed body; individual tests may override before invoking.
struct OpenAIMock {
    parsed_body: Arc<Mutex<Value>>,
}

impl OpenAIMock {
    /// `beforeEach(() => { openaiMock.parsedBody = { error: "blocked by gateway WAF" } })`.
    fn new() -> Self {
        Self {
            parsed_body: Arc::new(Mutex::new(json!({ "error": "blocked by gateway WAF" }))),
        }
    }

    /// `throwingCreate()`: every request fails with status 403 and the parsed body.
    fn fetch(&self) -> FetchFunction {
        let parsed_body = self.parsed_body.clone();
        Arc::new(move |_request| {
            let body = pi_js::stringify(&json!({ "error": parsed_body.lock().clone() }));
            async move {
                let response = http::Response::builder()
                    .status(403)
                    .header("content-type", "application/json")
                    .body(body)
                    .unwrap();
                Ok(reqwest::Response::from(response))
            }
            .boxed()
        })
    }
}

fn context() -> TranscriptContext {
    normalize_context(
        &serde_json::from_value::<Context>(json!({
            "systemPrompt": "",
            "messages": [{ "role": "user", "content": [{ "type": "text", "text": "hi" }], "timestamp": 0 }],
            "tools": [],
        }))
        .unwrap(),
    )
}

fn completions_model() -> Model {
    serde_json::from_value(json!({
        "id": "test-model",
        "name": "Test Model",
        "api": "openai-completions",
        "provider": "openrouter",
        "baseUrl": "https://openrouter.ai/api/v1",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 1000,
        "maxTokens": 100,
    }))
    .unwrap()
}

fn responses_model() -> Model {
    serde_json::from_value(json!({
        "id": "gpt-test",
        "name": "GPT Test",
        "api": "openai-responses",
        "provider": "openai",
        "baseUrl": "https://api.openai.com/v1",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 1000,
        "maxTokens": 100,
    }))
    .unwrap()
}

fn options(fetch: FetchFunction) -> ProviderStreamOptions {
    ProviderStreamOptions {
        base: StreamOptions {
            base: ProviderRequestOptions {
                api_key: Some("test".to_owned()),
                fetch: Some(fetch),
                ..ProviderRequestOptions::default()
            },
            ..StreamOptions::default()
        },
        ..ProviderStreamOptions::default()
    }
}

/// `stream` of api/openai-completions.ts.
fn stream_openai_completions(
    _model: &Model,
    _context: &TranscriptContext,
    _options: ProviderStreamOptions,
) -> AssistantMessageEventStream {
    panic!("the openai-completions API comes in phase 7")
}

/// `stream` of api/openai-responses.ts.
fn stream_openai_responses(
    _model: &Model,
    _context: &TranscriptContext,
    _options: ProviderStreamOptions,
) -> AssistantMessageEventStream {
    panic!("the openai-responses API comes in phase 7")
}

/// `streamSimple` of api/bedrock-converse-stream.ts, with a client whose `send` rejects with `send_error`.
fn stream_simple_bedrock(
    _model: &Model,
    _context: &TranscriptContext,
    _send_error: SdkError,
) -> AssistantMessageEventStream {
    panic!("the bedrock-converse-stream API comes in phase 7")
}

async fn drain_result(stream: AssistantMessageEventStream) -> AssistantMessage {
    let mut events = stream.iter();
    while events.next().await.is_some() {}
    stream.result().await
}

fn get_model(provider: &str, id: &str) -> Model {
    get_builtin_model(provider, id).unwrap_or_else(|| panic!("no model {provider}/{id}"))
}

fn bedrock_context() -> TranscriptContext {
    normalize_context(&Context {
        messages: context().messages,
        ..Context::default()
    })
}

mod provider_error_body_passthrough_per_tier_regression {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn openai_completions_body_blind_text_surfaces_status_body() {
        let openai_mock = OpenAIMock::new();
        let output = drain_result(stream_openai_completions(
            &completions_model(),
            &context(),
            options(openai_mock.fetch()),
        ))
        .await;

        assert_eq!(output.stop_reason, StopReason::Error);
        let error_message = output.error_message.unwrap_or_default();
        assert!(error_message.contains("403"), "{error_message}");
        assert!(
            error_message.contains("blocked by gateway WAF"),
            "{error_message}"
        );
        assert_ne!(error_message, "403 status code (no body)");
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn openai_completions_does_not_double_print_the_openrouter_metadata_raw_extra() {
        // OpenRouter returns the extra reason under error.error.metadata.raw, which
        // is part of the parsed body normalizeProviderError already surfaces. The
        // manual append must not duplicate it.
        let openai_mock = OpenAIMock::new();
        *openai_mock.parsed_body.lock() = json!({
            "message": "Provider returned error",
            "code": 403,
            "metadata": { "raw": "upstream WAF blocked policy XYZ" },
        });

        let output = drain_result(stream_openai_completions(
            &completions_model(),
            &context(),
            options(openai_mock.fetch()),
        ))
        .await;

        let error_message = output.error_message.unwrap_or_default();
        assert!(
            error_message.contains("upstream WAF blocked policy XYZ"),
            "{error_message}"
        );
        assert_eq!(
            error_message
                .matches("upstream WAF blocked policy XYZ")
                .count(),
            1
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the app streams only anthropic and openai-codex"]
    async fn openai_responses_status_only_keeps_the_prefix_and_surfaces_the_body() {
        let openai_mock = OpenAIMock::new();
        let output = drain_result(stream_openai_responses(
            &responses_model(),
            &context(),
            options(openai_mock.fetch()),
        ))
        .await;

        assert_eq!(output.stop_reason, StopReason::Error);
        let error_message = output.error_message.unwrap_or_default();
        assert!(
            error_message.contains("OpenAI API error (403)"),
            "{error_message}"
        );
        assert!(
            error_message.contains("blocked by gateway WAF"),
            "{error_message}"
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: bedrock-converse-stream; port with a provider task: api/bedrock-converse-stream.ts, 1,489 lines; the app streams only anthropic and openai-codex"]
    async fn bedrock_body_blind_surfaces_the_gateway_body_instead_of_unknown_unknownerror() {
        let send_error = SdkError {
            name: "UnknownError".to_owned(),
            metadata: Some(SdkErrorMetadata {
                http_status_code: Some(403.0),
            }),
            response: Some(SdkErrorResponse {
                status_code: Some(403.0),
                body: Some(SdkErrorValue::Json(json!(
                    "{\"message\":\"blocked by gateway WAF\"}"
                ))),
            }),
            ..SdkError::new("UnknownError")
        };

        let model = get_model("amazon-bedrock", "us.anthropic.claude-opus-4-8");
        let output = drain_result(stream_simple_bedrock(
            &model,
            &bedrock_context(),
            send_error,
        ))
        .await;

        assert_eq!(output.stop_reason, StopReason::Error);
        let error_message = output.error_message.unwrap_or_default();
        assert!(error_message.contains("403"), "{error_message}");
        assert!(
            error_message.contains("blocked by gateway WAF"),
            "{error_message}"
        );
        assert!(
            !error_message.contains("Unknown: UnknownError"),
            "{error_message}"
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: bedrock-converse-stream; port with a provider task: api/bedrock-converse-stream.ts, 1,489 lines; the app streams only anthropic and openai-codex"]
    async fn bedrock_preserves_the_sdk_validation_message_when_the_response_body_is_a_stream() {
        let send_error = SdkError {
            name: "ValidationException".to_owned(),
            metadata: Some(SdkErrorMetadata {
                http_status_code: Some(400.0),
            }),
            response: Some(SdkErrorResponse {
                status_code: Some(400.0),
                // { pipe: () => undefined, _readableState: { buffer: [], length: 0 } }
                body: Some(SdkErrorValue::Stream),
            }),
            ..SdkError::new(
                "Invocation of model ID anthropic.claude-opus-5 with on-demand throughput isn't supported. Retry with an inference profile.",
            )
        };

        let model = get_model("amazon-bedrock", "global.anthropic.claude-opus-5");
        let output = drain_result(stream_simple_bedrock(
            &model,
            &bedrock_context(),
            send_error,
        ))
        .await;

        assert_eq!(output.stop_reason, StopReason::Error);
        let error_message = output.error_message.unwrap_or_default();
        assert!(
            error_message.contains("on-demand throughput isn't supported"),
            "{error_message}"
        );
        assert!(
            error_message.contains("inference profile"),
            "{error_message}"
        );
        assert!(!error_message.contains("_readableState"), "{error_message}");
    }
}
