//! Port of packages/ai/test/fetch-option.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The `fetch` option is the HTTP client function [`FetchFunction`]; there are no SDKs to inject it into
//!   (PORTING.md, "Deviations from upstream"). `vi.stubGlobal("fetch", fallback)` is `stub_global_fetch`, and
//!   `expect(globalThis.fetch).toBe(fallback)` compares the global with `Arc::ptr_eq`.
//! - The OpenAI Completions, OpenAI Responses, Azure OpenAI Responses, Mistral, pi-messages, Google Generative AI,
//!   Google Vertex and OpenRouter image APIs come in phase 7. [`stream_simple`] dispatches on `model.api` and
//!   panics for those, so the cases that use them are ported in full and ignored until they land. "uses fetch for
//!   Mistral, Codex SSE, and pi-messages HTTP requests" is split by adapter: its Codex row runs as
//!   `..._openai_codex_responses` and expects one of upstream's three calls, and the case under upstream's name keeps
//!   the Mistral and pi-messages rows and the other two calls.
//! - "keeps the global dispatcher for Google adapters when no fetch is given" checks that the request's `init` has no
//!   `dispatcher`, an undici option that a Rust request does not have; the port checks the calls of the global fetch.

use std::sync::Arc;

use base64::Engine as _;
use parking_lot::Mutex;
use pi_ai::images::generate_images;
use pi_ai::types::{
    AssistantMessage, Context, FetchFunction, ImageModel, ImagesContext, ImagesOptions, Model,
    ProviderImagesOptions, ProviderRequestOptions, SimpleStreamOptions, StreamOptions,
    TranscriptContext, Transport, global_fetch, stub_global_fetch,
};
use pi_ai::utils::transcript::normalize_context;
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

/// `vi.fn<FetchFunction>(impl)`: a fetch that records the URL of each call.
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
        .body(pi_js::stringify(
            &json!({ "error": { "message": "upstream rejected request" } }),
        ))
        .unwrap();
    Ok(reqwest::Response::from(response))
}

/// `mockFetches()`: the custom fetch, and the fallback stubbed as the global fetch. The stub lasts as long as the
/// returned guard (`afterEach(() => vi.unstubAllGlobals())`).
fn mock_fetches() -> (MockFetch, MockFetch, pi_ai::types::GlobalFetchStub) {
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

/// `streamSimple` of the API module of `model.api`.
async fn stream_simple(model: &Model, options: SimpleStreamOptions) -> AssistantMessage {
    let context = context();
    let stream = match model.api.as_str() {
        "anthropic-messages" => {
            pi_ai::api::anthropic_messages::stream_simple(model, &context, Some(options))
        }
        "openai-codex-responses" => {
            pi_ai::api::openai_codex_responses::stream_simple(model, &context, Some(options))
        }
        api => panic!("the {api} API comes in phase 7"),
    };
    stream.result().await
}

fn image_model(api: &str) -> ImageModel {
    let mut model = create_model_json(api);
    model["type"] = json!("image");
    model["provider"] = json!("openrouter");
    model["output"] = json!(["image"]);
    serde_json::from_value(model).unwrap()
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
    #[ignore = "phase 7: openai-completions, openai-responses, azure-openai-responses; port with their provider tasks; the app streams only anthropic and openai-codex"]
    async fn passes_fetch_through_streamsimple_to_openai_sdk_adapters() {
        let (custom, fallback, _stub) = mock_fetches();
        let adapters = [
            "openai-completions",
            "openai-responses",
            "azure-openai-responses",
        ];
        for api in adapters {
            stream_simple(
                &create_model(api),
                options("test-key", Some(&custom), Some(0.0)),
            )
            .await;
        }
        assert_eq!(custom.times(), adapters.len());
        assert_eq!(fallback.times(), 0);
        assert!(Arc::ptr_eq(&global_fetch(), &fallback.fetch));
    }

    #[tokio::test]
    #[ignore = "phase 7: mistral-conversations, pi-messages; port with their provider tasks; the Codex row runs as _openai_codex_responses"]
    async fn uses_fetch_for_mistral_codex_sse_and_pi_messages_http_requests() {
        let (custom, fallback, _stub) = mock_fetches();
        stream_simple(
            &create_model("mistral-conversations"),
            options("test-key", Some(&custom), None),
        )
        .await;
        // The Codex SSE row is uses_fetch_for_mistral_codex_sse_and_pi_messages_http_requests_openai_codex_responses.
        stream_simple(
            &create_model("pi-messages"),
            options("test-key", Some(&custom), None),
        )
        .await;
        assert_eq!(custom.times(), 2);
        assert_eq!(fallback.times(), 0);
        assert!(Arc::ptr_eq(&global_fetch(), &fallback.fetch));
    }

    #[tokio::test]
    async fn uses_fetch_for_mistral_codex_sse_and_pi_messages_http_requests_openai_codex_responses()
    {
        let (custom, fallback, _stub) = mock_fetches();
        let payload = base64::engine::general_purpose::STANDARD.encode(pi_js::stringify(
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

    // Regression test for #12097: the Google adapters rejected a custom fetch.
    #[tokio::test]
    #[ignore = "phase 7: google-generative-ai, google-vertex; port with a provider task: api/google-generative-ai.ts, 441 lines, google-vertex.ts, 551, google-shared.ts, 644; the app streams only anthropic and openai-codex"]
    async fn passes_fetch_through_streamsimple_to_the_google_genai_sdk_adapters() {
        let (custom, fallback, _stub) = mock_fetches();
        let google = stream_simple(
            &create_model("google-generative-ai"),
            options("test-key", Some(&custom), Some(0.0)),
        )
        .await;
        let vertex = stream_simple(
            &create_model("google-vertex"),
            options("test-key", Some(&custom), Some(0.0)),
        )
        .await;

        for result in [&google, &vertex] {
            let error_message = result.error_message.as_deref().unwrap_or_default();
            assert!(
                error_message.contains("upstream rejected request"),
                "{error_message}"
            );
        }
        assert_eq!(custom.times(), 2);
        let calls = custom.calls.lock();
        assert!(
            calls[0].contains("https://upstream.test/v1"),
            "{}",
            calls[0]
        );
        assert!(
            calls[1].contains("https://upstream.test/v1"),
            "{}",
            calls[1]
        );
        assert_eq!(fallback.times(), 0);
        assert!(Arc::ptr_eq(&global_fetch(), &fallback.fetch));
    }

    // #12097: without a fetch, @google/genai adds a per-request dispatcher that disables the
    // global dispatcher's header and body timeouts.
    #[tokio::test]
    #[ignore = "phase 7: google-generative-ai, google-vertex; port with a provider task: api/google-generative-ai.ts, 441 lines, google-vertex.ts, 551, google-shared.ts, 644; the app streams only anthropic and openai-codex"]
    async fn keeps_the_global_dispatcher_for_google_adapters_when_no_fetch_is_given() {
        let ambient = MockFetch::new(rejected_response);
        let _stub = stub_global_fetch(ambient.fetch.clone());
        stream_simple(
            &create_model("google-generative-ai"),
            options("test-key", None, None),
        )
        .await;
        stream_simple(
            &create_model("google-vertex"),
            options("test-key", None, None),
        )
        .await;

        // Every request went through the global fetch; a Rust request has no `dispatcher` to check.
        assert_eq!(ambient.times(), 2);
    }

    #[tokio::test]
    #[ignore = "phase 7: openrouter-chat-images, openrouter-images; port with a provider task: api/openrouter-chat-images.ts, openrouter-images.ts, openrouter-images-shared.ts, 302 lines; the app's providers have no image models"]
    async fn uses_fetch_for_image_generation() {
        let (custom, fallback, _stub) = mock_fetches();
        let images_options = || ProviderImagesOptions {
            base: ImagesOptions {
                base: ProviderRequestOptions {
                    api_key: Some("test-key".to_owned()),
                    fetch: Some(custom.fetch.clone()),
                    max_retries: Some(0.0),
                    ..ProviderRequestOptions::default()
                },
                ..ImagesOptions::default()
            },
            ..ProviderImagesOptions::default()
        };
        let images_context = || -> ImagesContext {
            serde_json::from_value(json!({ "input": [{ "type": "text", "text": "draw" }] }))
                .unwrap()
        };
        generate_images(
            image_model("openrouter-chat-images"),
            images_context(),
            Some(images_options()),
        )
        .await
        .unwrap();
        generate_images(
            image_model("openrouter-images"),
            images_context(),
            Some(images_options()),
        )
        .await
        .unwrap();
        assert_eq!(custom.times(), 2);
        assert_eq!(fallback.times(), 0);
        assert!(Arc::ptr_eq(&global_fetch(), &fallback.fetch));
    }
}
