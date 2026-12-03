//! Port of packages/ai/test/sampling-options.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream's `stream` and `streamSimple` come from `src/compat.ts`, which dispatches on `model.api`. The port
//!   leaves compat.ts out; [`capture_payload`] and [`capture_simple_payload`] call the API modules directly. The
//!   OpenAI Completions, OpenAI Responses and Azure OpenAI Responses APIs come in phase 7, so their cases are ported
//!   and ignored until their APIs land.
//!   `buildBaseOptions` and `resolveSamplingParams`, which give the sampling params these payloads carry, have unit
//!   tests in api/simple_options.rs.
//! - `DirectSamplingOptions` is `ProviderStreamOptions` with `reasoningEffort` and `reasoningSummary` in `extra`.
//! - `it.each` cases are one test per API.

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::types::{
    AssistantMessageEventStream, Context, Model, OnPayload, ProviderStreamOptions,
    SimpleStreamOptions, ThinkingLevel, TranscriptContext,
};
use pi_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

fn make_context() -> TranscriptContext {
    normalize_context(&Context {
        messages: vec![
            serde_json::from_value(json!({ "role": "user", "content": "Hello", "timestamp": 1 }))
                .unwrap(),
        ],
        ..Context::default()
    })
}

fn make_model(api: &str, sampling_params: Option<Value>, overrides: Value) -> Model {
    let mut model = json!({
        "id": "custom-model",
        "name": "Custom Model",
        "api": api,
        "provider": "custom-provider",
        "baseUrl": "http://127.0.0.1:9/v1",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 128000,
        "maxTokens": 16384,
    });
    if let Some(sampling_params) = sampling_params {
        model["samplingParams"] = sampling_params;
    }
    for (key, value) in overrides.as_object().unwrap() {
        model[key] = value.clone();
    }
    serde_json::from_value(model).unwrap()
}

fn object(value: Value) -> serde_json::Map<String, Value> {
    value.as_object().unwrap().clone()
}

/// The payload `onPayload` recorded.
type Captured = Arc<Mutex<Option<Value>>>;

/// `capturingOptions(onCapture)`: the API key and an `onPayload` that records the payload and throws to stop the
/// request.
fn capturing_options() -> (Option<String>, OnPayload<Model>, Captured) {
    let captured: Captured = Arc::new(Mutex::new(None));
    let on_capture = captured.clone();
    let on_payload: OnPayload<Model> = Arc::new(move |payload, _model| {
        *on_capture.lock() = Some(payload);
        Box::pin(async { Err("payload captured".into()) })
    });
    (Some("fake-key".to_owned()), on_payload, captured)
}

/// `stream(model, context, options)` of compat.ts: the API module of `model.api`.
fn stream(
    model: &Model,
    context: &TranscriptContext,
    options: ProviderStreamOptions,
) -> AssistantMessageEventStream {
    match model.api.as_str() {
        "anthropic-messages" => {
            pi_ai::api::anthropic_messages::stream(model, context, Some(options))
        }
        api => panic!("the {api} API comes in phase 7"),
    }
}

/// `streamSimple(model, context, options)` of compat.ts: the API module of `model.api`.
fn stream_simple(
    model: &Model,
    context: &TranscriptContext,
    options: SimpleStreamOptions,
) -> AssistantMessageEventStream {
    match model.api.as_str() {
        "anthropic-messages" => {
            pi_ai::api::anthropic_messages::stream_simple(model, context, Some(options))
        }
        api => panic!("the {api} API comes in phase 7"),
    }
}

async fn capture_payload(model: &Model, mut options: ProviderStreamOptions) -> Value {
    let (api_key, on_payload, captured) = capturing_options();
    options.api_key = api_key;
    options.on_payload = Some(on_payload);

    stream(model, &make_context(), options).result().await;

    captured
        .lock()
        .take()
        .expect("Expected payload to be captured before request failure")
}

async fn capture_simple_payload(model: &Model, mut options: SimpleStreamOptions) -> Value {
    let (api_key, on_payload, captured) = capturing_options();
    options.api_key = api_key;
    options.on_payload = Some(on_payload);

    stream_simple(model, &make_context(), options)
        .result()
        .await;

    captured
        .lock()
        .take()
        .expect("Expected payload to be captured before request failure")
}

fn direct(sampling_params: Option<Value>, extra: Value) -> ProviderStreamOptions {
    let mut options = ProviderStreamOptions {
        extra: object(extra),
        ..ProviderStreamOptions::default()
    };
    options.sampling_params = sampling_params.map(object);
    options
}

fn simple(reasoning: Option<ThinkingLevel>, sampling_params: Option<Value>) -> SimpleStreamOptions {
    let mut options = SimpleStreamOptions {
        reasoning,
        ..SimpleStreamOptions::default()
    };
    options.sampling_params = sampling_params.map(object);
    options
}

mod sampling_params {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn merges_request_sampling_params_into_the_request_body() {
        let payload = capture_payload(
            &make_model("openai-completions", None, json!({})),
            direct(
                Some(json!({ "top_p": 0.95, "top_k": 0, "min_p": 0 })),
                json!({}),
            ),
        )
        .await;

        assert_eq!(payload["top_p"], 0.95);
        assert_eq!(payload["top_k"], 0);
        assert_eq!(payload["min_p"], 0);
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn omits_sampling_params_when_neither_options_nor_model_set_them() {
        let payload = capture_payload(
            &make_model("openai-completions", None, json!({})),
            ProviderStreamOptions::default(),
        )
        .await;

        assert!(payload.get("temperature").is_none());
        assert!(payload.get("top_p").is_none());
    }

    // Model defaults must apply to direct stream()/complete() calls, not only streamSimple() (#9506)
    async fn applies_model_level_sampling_params_with_request_keys_taking_precedence(api: &str) {
        let payload = capture_payload(
            &make_model(
                api,
                Some(json!({ "top_p": 0.95, "min_p": 0.05 })),
                json!({}),
            ),
            direct(Some(json!({ "top_p": 0.5 })), json!({})),
        )
        .await;

        assert_eq!(payload["top_p"], 0.5);
        assert_eq!(payload["min_p"], 0.05);
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn applies_model_level_sampling_params_with_request_keys_taking_precedence_for_openai_completions()
     {
        applies_model_level_sampling_params_with_request_keys_taking_precedence(
            "openai-completions",
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Anthropic and Codex send no sampling params"]
    async fn applies_model_level_sampling_params_with_request_keys_taking_precedence_for_openai_responses()
     {
        applies_model_level_sampling_params_with_request_keys_taking_precedence("openai-responses")
            .await;
    }

    #[tokio::test]
    #[ignore = "phase 7: azure-openai-responses; port with a provider task: api/azure-openai-responses.ts, 239 lines, with azure-openai-config.ts, 107; Anthropic and Codex send no sampling params"]
    async fn applies_model_level_sampling_params_with_request_keys_taking_precedence_for_azure_openai_responses()
     {
        applies_model_level_sampling_params_with_request_keys_taking_precedence(
            "azure-openai-responses",
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn passes_request_sampling_params_through_streamsimple() {
        let payload = capture_simple_payload(
            &make_model("openai-completions", None, json!({})),
            simple(None, Some(json!({ "top_p": 0.5 }))),
        )
        .await;

        assert_eq!(payload["top_p"], 0.5);
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn applies_sampling_params_for_the_effective_thinking_level_over_model_defaults() {
        let payload = capture_simple_payload(
            &make_model(
                "openai-completions",
                Some(json!({ "temperature": 1, "top_p": 0.95 })),
                json!({
                    "reasoning": true,
                    "thinkingLevelMap": { "low": null, "medium": null },
                    "samplingParamsByThinkingLevel": { "high": { "temperature": 0.8, "top_k": 64 } },
                }),
            ),
            simple(Some(ThinkingLevel::Low), None),
        )
        .await;

        assert_eq!(payload["temperature"], 0.8);
        assert_eq!(payload["top_p"], 0.95);
        assert_eq!(payload["top_k"], 64);
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn applies_off_sampling_params_when_reasoning_is_disabled() {
        let payload = capture_simple_payload(
            &make_model(
                "openai-completions",
                None,
                json!({ "samplingParamsByThinkingLevel": { "off": { "temperature": 0.7 } } }),
            ),
            SimpleStreamOptions::default(),
        )
        .await;

        assert_eq!(payload["temperature"], 0.7);
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn merges_stream_option_keys_over_thinking_level_keys() {
        let payload = capture_simple_payload(
            &make_model(
                "openai-completions",
                None,
                json!({
                    "reasoning": true,
                    "samplingParamsByThinkingLevel": { "low": { "temperature": 0.6, "top_p": 0.95 } },
                }),
            ),
            simple(Some(ThinkingLevel::Low), Some(json!({ "top_p": 0.5 }))),
        )
        .await;

        assert_eq!(payload["temperature"], 0.6);
        assert_eq!(payload["top_p"], 0.5);
    }

    async fn applies_thinking_level_params_between_model_and_request_params(api: &str) {
        let payload = capture_payload(
            &make_model(
                api,
                Some(json!({ "temperature": 1, "top_p": 0.95 })),
                json!({
                    "reasoning": true,
                    "samplingParamsByThinkingLevel": { "low": { "temperature": 0.6, "top_k": 64 } },
                }),
            ),
            direct(
                Some(json!({ "top_p": 0.5 })),
                json!({ "reasoningEffort": "low" }),
            ),
        )
        .await;

        assert_eq!(payload["temperature"], 0.6);
        assert_eq!(payload["top_p"], 0.5);
        assert_eq!(payload["top_k"], 64);
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn applies_thinking_level_params_between_model_and_request_params_for_openai_completions()
    {
        applies_thinking_level_params_between_model_and_request_params("openai-completions").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Anthropic and Codex send no sampling params"]
    async fn applies_thinking_level_params_between_model_and_request_params_for_openai_responses() {
        applies_thinking_level_params_between_model_and_request_params("openai-responses").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: azure-openai-responses; port with a provider task: api/azure-openai-responses.ts, 239 lines, with azure-openai-config.ts, 107; Anthropic and Codex send no sampling params"]
    async fn applies_thinking_level_params_between_model_and_request_params_for_azure_openai_responses()
     {
        applies_thinking_level_params_between_model_and_request_params("azure-openai-responses")
            .await;
    }

    async fn uses_medium_sampling_params_for_summary_only_requests(api: &str) {
        let payload = capture_payload(
            &make_model(
                api,
                None,
                json!({
                    "reasoning": true,
                    "samplingParamsByThinkingLevel": {
                        "off": { "temperature": 0.7 },
                        "medium": { "temperature": 0.8 },
                    },
                }),
            ),
            direct(None, json!({ "reasoningSummary": "auto" })),
        )
        .await;

        assert_eq!(payload["reasoning"]["effort"], "medium");
        assert_eq!(payload["temperature"], 0.8);
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; Anthropic and Codex send no sampling params"]
    async fn uses_medium_sampling_params_for_summary_only_openai_responses_requests() {
        uses_medium_sampling_params_for_summary_only_requests("openai-responses").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: azure-openai-responses; port with a provider task: api/azure-openai-responses.ts, 239 lines, with azure-openai-config.ts, 107; Anthropic and Codex send no sampling params"]
    async fn uses_medium_sampling_params_for_summary_only_azure_openai_responses_requests() {
        uses_medium_sampling_params_for_summary_only_requests("azure-openai-responses").await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; Anthropic and Codex send no sampling params"]
    async fn overrides_named_request_fields() {
        let mut options = direct(Some(json!({ "temperature": 1 })), json!({}));
        options.temperature = Some(0.0);
        let payload =
            capture_payload(&make_model("openai-completions", None, json!({})), options).await;

        assert_eq!(payload["temperature"], 1);
    }

    #[tokio::test]
    async fn is_ignored_by_non_openai_compatible_apis() {
        let payload = capture_payload(
            &make_model("anthropic-messages", None, json!({})),
            direct(Some(json!({ "top_p": 0.9, "top_k": 40 })), json!({})),
        )
        .await;

        assert!(payload.get("top_p").is_none());
        assert!(payload.get("top_k").is_none());
    }
}
