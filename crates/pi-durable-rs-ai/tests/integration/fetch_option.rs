//! The `fetch` option is the HTTP client function [`FetchFunction`]. `stub_global_fetch` replaces the global fetch,
//! and the cases compare the global with `Arc::ptr_eq`.

use std::sync::Arc;

use base64::Engine as _;
use parking_lot::Mutex;
use pi_durable_rs_ai::types::{
    AssistantMessage, Context, FetchFunction, Model, ProviderRequestOptions, SimpleStreamOptions,
    StreamOptions, TranscriptContext, Transport, global_fetch, stub_global_fetch,
};
use pi_durable_rs_ai::utils::transcript::normalize_context;
use serde_json::{Value, json};

fn context() -> TranscriptContext {
    normalize_context(
        &serde_json::from_value::<Context>(
            json!({ "messages": [{ "role": "user", "content": "hello", "timestamp": 1 }] }),
        )
        .unwrap(),
    )
}

fn create_model_json(api: &str) -> Value {
    json!({
        "id": "test-model",
        "name": "Test Model",
        "api": api,
        "provider": "test-provider",
        "baseUrl": "https://upstream.test/v1",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 10_000,
        "maxTokens": 1_000,
    })
}

fn create_model(api: &str) -> Model {
    serde_json::from_value(create_model_json(api)).unwrap()
}

/// A fetch that records the URL of each call.
#[derive(Clone)]
struct MockFetch {
    fetch: FetchFunction,
    calls: Arc<Mutex<Vec<String>>>,
}

impl MockFetch {
    fn new(respond: fn() -> Result<reqwest::Response, String>) -> Self {
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let recorded = calls.clone();
        let fetch: FetchFunction = Arc::new(move |request: reqwest::Request| {
            recorded.lock().push(request.url().to_string());
            Box::pin(async move { respond().map_err(Into::into) })
        });
        Self { fetch, calls }
    }

    fn times(&self) -> usize {
        self.calls.lock().len()
    }
}

fn rejected_response() -> Result<reqwest::Response, String> {
    let response = http::Response::builder()
        .status(401)
        .header("content-type", "application/json")
        .body(pi_durable_rs_js::stringify(
            &json!({ "error": { "message": "upstream rejected request" } }),
        ))
        .unwrap();
    Ok(reqwest::Response::from(response))
}

/// The custom fetch, and the fallback stubbed as the global fetch. The stub lasts as long as the returned guard.
fn mock_fetches() -> (
    MockFetch,
    MockFetch,
    pi_durable_rs_ai::types::GlobalFetchStub,
) {
    let fallback = MockFetch::new(|| Err("ambient fetch must not be called".to_owned()));
    let custom = MockFetch::new(rejected_response);
    let stub = stub_global_fetch(fallback.fetch.clone());
    (custom, fallback, stub)
}

fn expect_only_custom_fetch(custom: &MockFetch, fallback: &MockFetch) {
    assert!(custom.times() > 0);
    assert_eq!(fallback.times(), 0);
    assert!(Arc::ptr_eq(&global_fetch(), &fallback.fetch));
}

fn options(
    api_key: &str,
    fetch: Option<&MockFetch>,
    max_retries: Option<f64>,
) -> SimpleStreamOptions {
    SimpleStreamOptions {
        base: StreamOptions {
            base: ProviderRequestOptions {
                api_key: Some(api_key.to_owned()),
                fetch: fetch.map(|fetch| fetch.fetch.clone()),
                max_retries,
                ..ProviderRequestOptions::default()
            },
            ..StreamOptions::default()
        },
        ..SimpleStreamOptions::default()
    }
}

/// The `stream_simple` of the API module of `model.api`.
async fn stream_simple(model: &Model, options: SimpleStreamOptions) -> AssistantMessage {
    let context = context();
    let stream = match model.api.as_str() {
        "anthropic-messages" => {
            pi_durable_rs_ai::api::anthropic_messages::stream_simple(model, &context, Some(options))
        }
        "openai-codex-responses" => pi_durable_rs_ai::api::openai_codex_responses::stream_simple(
            model,
            &context,
            Some(options),
        ),
        api => panic!("no stream_simple for the {api} API"),
    };
    stream.result().await
}

mod fetch_stream_option {
    use super::*;

    #[tokio::test]
    async fn passes_fetch_through_streamsimple_to_the_anthropic_sdk() {
        let (custom, fallback, _stub) = mock_fetches();
        stream_simple(
            &create_model("anthropic-messages"),
            options("test-key", Some(&custom), Some(0.0)),
        )
        .await;
        expect_only_custom_fetch(&custom, &fallback);
    }

    #[tokio::test]
    async fn uses_fetch_for_mistral_codex_sse_and_pi_messages_http_requests_openai_codex_responses()
    {
        let (custom, fallback, _stub) = mock_fetches();
        let payload =
            base64::engine::general_purpose::STANDARD.encode(pi_durable_rs_js::stringify(
                &json!({ "https://api.openai.com/auth": { "chatgpt_account_id": "account" } }),
            ));
        let mut codex_options = options(
            &format!("header.{payload}.signature"),
            Some(&custom),
            Some(0.0),
        );
        codex_options.transport = Some(Transport::Sse);
        stream_simple(&create_model("openai-codex-responses"), codex_options).await;
        assert_eq!(custom.times(), 1);
        assert_eq!(fallback.times(), 0);
        assert!(Arc::ptr_eq(&global_fetch(), &fallback.fetch));
    }
}
