use std::sync::Arc;

use parking_lot::Mutex;
use pi_durable_rs_ai::types::{
    AssistantMessageEventStream, Context, Model, OnPayload, ProviderStreamOptions,
    TranscriptContext,
};
use pi_durable_rs_ai::utils::transcript::normalize_context;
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

/// Streams with the API module of `model.api`.
fn stream(
    model: &Model,
    context: &TranscriptContext,
    options: ProviderStreamOptions,
) -> AssistantMessageEventStream {
    match model.api.as_str() {
        "anthropic-messages" => {
            pi_durable_rs_ai::api::anthropic_messages::stream(model, context, Some(options))
        }
        api => panic!("unsupported API: {api}"),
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

fn direct(sampling_params: Option<Value>, extra: Value) -> ProviderStreamOptions {
    let mut options = ProviderStreamOptions {
        extra: object(extra),
        ..ProviderStreamOptions::default()
    };
    options.sampling_params = sampling_params.map(object);
    options
}

mod sampling_params {
    use super::*;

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
