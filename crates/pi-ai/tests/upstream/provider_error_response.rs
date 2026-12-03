//! Port of packages/ai/test/provider-error-response.test.ts at upstream 0b251093e.
//!
//! #12376: SDK-based adapters report HTTP error responses to `onResponse`, like the fetch-based adapters do.
//!
//! Deviations:
//! - The `for (const adapter of adapters)` cases are one test per adapter, named after its API. The OpenAI
//!   Completions, OpenAI Responses, Azure OpenAI Responses and Google Generative AI APIs come in phase 7; their
//!   cases are ported and ignored, and [`Adapter::stream`] panics for them until they land.
//! - The server is hyper on `127.0.0.1:0`. Requests go through the global fetch, which each case stubs with a reqwest
//!   client that ignores the proxy variables: the stub keeps other modules' global fetch stubs out while the case
//!   runs, as vitest runs each file in its own worker.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use http_body_util::Full;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use pi_ai::types::{
    AssistantMessageEventStream, Context, GlobalFetchStub, Model, OnResponse,
    ProviderRequestOptions, ProviderResponse, ProviderStreamOptions, StopReason, StreamOptions,
    TranscriptContext, stub_global_fetch,
};
use pi_ai::utils::transcript::normalize_context;
use serde_json::json;

fn context() -> TranscriptContext {
    normalize_context(
        &serde_json::from_value::<Context>(
            json!({ "messages": [{ "role": "user", "content": "hi", "timestamp": 0 }] }),
        )
        .unwrap(),
    )
}

/// The running server; `afterEach` closes it, here dropping it aborts its task.
struct RateLimitServer {
    base_url: String,
    requests: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl RateLimitServer {
    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

impl Drop for RateLimitServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Answers every request with 429 and `retry-after: 0`, counting requests.
async fn start_rate_limit_server() -> RateLimitServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = requests.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let counted = counted.clone();
            tokio::spawn(async move {
                let service = service_fn(move |_request| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    async {
                        let body = pi_js::stringify(&json!({
                            "error": { "message": "rate limited", "type": "rate_limit_error", "code": 429 },
                        }));
                        Ok::<_, Infallible>(
                            hyper::Response::builder()
                                .status(429)
                                .header("content-type", "application/json")
                                .header("retry-after", "0")
                                .header("x-request-id", "req-1")
                                .body(Full::new(bytes::Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    RateLimitServer {
        base_url: format!("http://127.0.0.1:{}", address.port()),
        requests,
        task,
    }
}

/// The global fetch for the case: a client that ignores the proxy variables.
fn stub_native_fetch() -> GlobalFetchStub {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    stub_global_fetch(Arc::new(move |request| {
        let client = client.clone();
        async move { Ok(client.execute(request).await?) }.boxed()
    }))
}

fn test_model(api: &str, base_url: &str) -> Model {
    serde_json::from_value(json!({
        "id": "test-model",
        "name": "Test Model",
        "api": api,
        "provider": "test",
        "baseUrl": base_url,
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 1000,
        "maxTokens": 100,
    }))
    .unwrap()
}

struct Adapter {
    api: &'static str,
    headers: bool,
}

impl Adapter {
    fn stream(&self, model: &Model, options: ProviderStreamOptions) -> AssistantMessageEventStream {
        match self.api {
            "anthropic-messages" => {
                pi_ai::api::anthropic_messages::stream(model, &context(), Some(options))
            }
            api => panic!("the {api} API comes in phase 7"),
        }
    }
}

async fn reports_each_failed_attempt_to_on_response(adapter: Adapter) {
    let _fetch = stub_native_fetch();
    let server = start_rate_limit_server().await;
    let responses: Arc<Mutex<Vec<ProviderResponse>>> = Arc::default();
    let recorded = responses.clone();
    let on_response: OnResponse<Model> = Arc::new(move |response, _model| {
        recorded.lock().push(response);
        Box::pin(async { Ok(()) })
    });

    let result = adapter
        .stream(
            &test_model(adapter.api, &server.base_url),
            ProviderStreamOptions {
                base: StreamOptions {
                    base: ProviderRequestOptions {
                        api_key: Some("test-key".to_owned()),
                        max_retries: Some(1.0),
                        on_response: Some(on_response),
                        ..ProviderRequestOptions::default()
                    },
                    ..StreamOptions::default()
                },
                ..ProviderStreamOptions::default()
            },
        )
        .result()
        .await;

    assert_eq!(result.stop_reason, StopReason::Error);
    assert_eq!(server.requests(), 2);
    let responses = responses.lock();
    assert_eq!(
        responses
            .iter()
            .map(|response| response.status)
            .collect::<Vec<_>>(),
        vec![429.0, 429.0]
    );
    if adapter.headers {
        assert_eq!(
            responses[0].headers.get("retry-after").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            responses[0].headers.get("x-request-id").map(String::as_str),
            Some("req-1")
        );
    } else {
        assert!(responses[0].headers.is_empty());
    }
}

mod provider_error_responses {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn openai_completions_reports_each_failed_attempt_to_onresponse() {
        reports_each_failed_attempt_to_on_response(Adapter {
            api: "openai-completions",
            headers: true,
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-responses; port with a provider task: api/openai-responses.ts, 445 lines, with providers/openai.ts, 35; the app streams only anthropic and openai-codex"]
    async fn openai_responses_reports_each_failed_attempt_to_onresponse() {
        reports_each_failed_attempt_to_on_response(Adapter {
            api: "openai-responses",
            headers: true,
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "phase 7: azure-openai-responses; port with a provider task: api/azure-openai-responses.ts, 239 lines, with azure-openai-config.ts, 107; the app streams only anthropic and openai-codex"]
    async fn azure_openai_responses_reports_each_failed_attempt_to_onresponse() {
        reports_each_failed_attempt_to_on_response(Adapter {
            api: "azure-openai-responses",
            headers: true,
        })
        .await;
    }

    #[tokio::test]
    async fn anthropic_messages_reports_each_failed_attempt_to_onresponse() {
        reports_each_failed_attempt_to_on_response(Adapter {
            api: "anthropic-messages",
            headers: true,
        })
        .await;
    }

    // @google/genai's ApiError carries no headers.
    #[tokio::test]
    #[ignore = "phase 7: google-generative-ai; port with a provider task: api/google-generative-ai.ts, 441 lines, google-vertex.ts, 551, google-shared.ts, 644; the app streams only anthropic and openai-codex"]
    async fn google_generative_ai_reports_each_failed_attempt_to_onresponse() {
        reports_each_failed_attempt_to_on_response(Adapter {
            api: "google-generative-ai",
            headers: false,
        })
        .await;
    }
}
