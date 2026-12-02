//! Port of packages/ai/test/openai-codex-stream.test.ts at upstream 0b251093e.
//!
//! Partial: task ai-codex-tests-1 ported the cases up to the middle of the file, the SSE transport cases from
//! "streams SSE responses and forwards raw provider events" (line 157) through "does not set
//! session-id/x-client-request-id headers when sessionId is not provided" (line 1476). Task ai-codex-tests-2 appends
//! the rest, from "forwards auto transport and raw provider events from streamSimple" (line 1575) on, at the end of
//! the `openai_codex_streaming` module.
//!
//! Deviations:
//! - `vi.stubGlobal("fetch", ...)` is `stub_global_fetch`; the stub is removed when its guard drops at the end of the
//!   test, as upstream's `afterEach` calls `vi.unstubAllGlobals()`. A `fetch` stub is a closure over a
//!   `reqwest::Request`; `Response` bodies built from a `ReadableStream` are `reqwest::Body::wrap_stream`.
//! - Upstream's fetch mocks also answer the GitHub release and raw prompt URLs, which the Codex provider at the pin
//!   no longer requests. The Rust mocks answer only the Codex responses URL and 404 for every other URL.
//! - Upstream sets `PI_CODING_AGENT_DIR` to a temporary directory in some cases. Nothing in pi-ai at the pin reads
//!   it, so the Rust cases leave the environment alone.
//! - `expect` calls inside upstream's fetch mocks run in the provider's task in Rust, where a panic would not fail the
//!   test. The mocks record the request and the test asserts on it after the stream ends.
//! - `decodeCodexRequestBody` tells a JSON string from zstd bytes by the request's `content-encoding` header, since a
//!   Rust request body is always bytes.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::StreamExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::api::openai_codex_responses::{
    OpenAICodexResponsesOptions, stream_codex, stream_simple,
};
use pi_ai::types::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, CacheRetention, Context,
    FetchFunction, GlobalFetchStub, Message, Model, SimpleStreamOptions, StopReason, StreamOptions,
    ThinkingLevel, Transport, stub_global_fetch,
};
use pi_ai::utils::identity::format_user_agent;
use pi_ai::utils::transcript::normalize_context;
use pi_js::AbortController;
use serde_json::{Value, json};

const CODEX_RESPONSES_URL: &str = "https://chatgpt.com/backend-api/codex/responses";

type FetchResult = Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>>;

fn mock_token(account_id: &str) -> String {
    use base64::Engine;
    let payload = base64::engine::general_purpose::STANDARD.encode(
        pi_js::stringify(
            &json!({ "https://api.openai.com/auth": { "chatgpt_account_id": account_id } }),
        )
        .as_bytes(),
    );
    format!("aaa.{payload}.bbb")
}

fn decode_codex_request_body(request: &reqwest::Request) -> Option<Value> {
    let body = request.body()?.as_bytes()?;
    let zstd = request
        .headers()
        .get("content-encoding")
        .is_some_and(|encoding| encoding == "zstd");
    if zstd {
        let decoded = zstd::stream::decode_all(body).ok()?;
        return serde_json::from_slice(&decoded).ok();
    }
    serde_json::from_slice(body).ok()
}

fn build_codex_model(id: &str, compat: Option<Value>, thinking_level_map: Option<Value>) -> Model {
    let mut model = json!({
        "id": id,
        "name": id,
        "api": "openai-codex-responses",
        "provider": "openai-codex",
        "baseUrl": "https://chatgpt.com/backend-api",
        "reasoning": true,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 400000,
        "maxTokens": 128000,
    });
    if let Some(compat) = compat {
        model["compat"] = compat;
    }
    if let Some(thinking_level_map) = thinking_level_map {
        model["thinkingLevelMap"] = thinking_level_map;
    }
    serde_json::from_value(model).unwrap()
}

/// The `Model<"openai-codex-responses">` literal most upstream cases write out: GPT-5.1 Codex with `changes` set on it.
fn gpt_5_1_codex_model(changes: Value) -> Model {
    let mut model = json!({
        "id": "gpt-5.1-codex",
        "name": "GPT-5.1 Codex",
        "api": "openai-codex-responses",
        "provider": "openai-codex",
        "baseUrl": "https://chatgpt.com/backend-api",
        "reasoning": true,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 400000,
        "maxTokens": 128000,
    });
    if let Value::Object(changes) = changes {
        for (key, value) in changes {
            model[key] = value;
        }
    }
    serde_json::from_value(model).unwrap()
}

/// `normalizeContext({ systemPrompt, messages, tools })` from JSON.
fn normalized(context: Value) -> pi_ai::types::TranscriptContext {
    let context: Context = serde_json::from_value(context).unwrap();
    normalize_context(&context)
}

fn now_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

/// The context most upstream cases use.
fn say_hello_context() -> pi_ai::types::TranscriptContext {
    normalized(json!({
        "systemPrompt": "You are a helpful assistant.",
        "messages": [{ "role": "user", "content": "Say hello", "timestamp": now_ms() }],
    }))
}

/// Codex options with an API key, the SSE transport and the changes `set` makes.
fn sse_options(
    api_key: &str,
    set: impl FnOnce(&mut OpenAICodexResponsesOptions),
) -> OpenAICodexResponsesOptions {
    let mut options = OpenAICodexResponsesOptions {
        base: StreamOptions {
            transport: Some(Transport::Sse),
            ..StreamOptions::default()
        },
        ..OpenAICodexResponsesOptions::default()
    };
    options.api_key = Some(api_key.to_owned());
    set(&mut options);
    options
}

fn simple_sse_options(
    api_key: &str,
    set: impl FnOnce(&mut SimpleStreamOptions),
) -> SimpleStreamOptions {
    let mut options = SimpleStreamOptions {
        base: StreamOptions::default(),
        tool_choice: None,
        reasoning: None,
        deferred: None,
        thinking_budgets: None,
    };
    options.api_key = Some(api_key.to_owned());
    options.transport = Some(Transport::Sse);
    set(&mut options);
    options
}

/// `new Response(body, { status, headers })`.
fn response(
    status: u16,
    headers: &[(&str, &str)],
    body: impl Into<reqwest::Body>,
) -> reqwest::Response {
    let mut builder = http::Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    reqwest::Response::from(builder.body(body.into()).unwrap())
}

/// A 200 `text/event-stream` response with `body`, closed after it.
fn sse_response(body: String) -> reqwest::Response {
    response(200, &[("content-type", "text/event-stream")], body)
}

/// A 200 `text/event-stream` response whose stream enqueues `body` and never closes.
fn open_sse_response(body: String) -> reqwest::Response {
    let chunks =
        futures::stream::once(async move { Ok::<_, std::io::Error>(bytes::Bytes::from(body)) })
            .chain(futures::stream::pending());
    response(
        200,
        &[("content-type", "text/event-stream")],
        reqwest::Body::wrap_stream(chunks),
    )
}

/// A `fetch` that hands every request to `handler`.
fn fetch_fn(
    handler: impl Fn(reqwest::Request) -> BoxFuture<'static, FetchResult> + Send + Sync + 'static,
) -> FetchFunction {
    Arc::new(handler)
}

/// A `fetch` that answers the Codex responses URL with `respond` and every other URL with 404.
fn codex_fetch(
    respond: impl Fn(&reqwest::Request) -> reqwest::Response + Send + Sync + 'static,
) -> FetchFunction {
    fetch_fn(move |request| {
        let answer = if request.url().as_str() == CODEX_RESPONSES_URL {
            respond(&request)
        } else {
            response(404, &[], "not found")
        };
        Box::pin(async move { Ok(answer) })
    })
}

/// Answers every SSE request with a short completed response and records the decoded request bodies.
fn capture_sse_request_bodies() -> (GlobalFetchStub, Arc<Mutex<Vec<Option<Value>>>>) {
    let request_bodies: Arc<Mutex<Vec<Option<Value>>>> = Arc::default();
    let bodies = request_bodies.clone();
    let stub = stub_global_fetch(fetch_fn(move |request| {
        bodies.lock().push(decode_codex_request_body(&request));
        Box::pin(async { Ok(sse_response(build_sse_payload("completed", false, None))) })
    }));
    (stub, request_bodies)
}

/// Input items as roles, with configuration_update items shown with their effort.
fn summarize_input(body: Option<&Value>) -> Vec<String> {
    let input = body
        .and_then(|body| body.get("input"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    input
        .iter()
        .map(|item| {
            let field = |key: &str| match item.get(key) {
                Some(Value::String(text)) => text.clone(),
                _ => "undefined".to_owned(),
            };
            if item.get("type").and_then(Value::as_str) == Some("configuration_update") {
                let effort = match item.pointer("/reasoning/effort") {
                    Some(Value::String(effort)) => effort.clone(),
                    _ => "undefined".to_owned(),
                };
                format!("configuration_update:{effort}")
            } else if item.get("role").is_some_and(|role| !role.is_null()) {
                field("role")
            } else {
                field("type")
            }
        })
        .collect()
}

/// `buildSSEPayload({ status, includeDone, endTurn })`.
fn build_sse_payload(status: &str, include_done: bool, end_turn: Option<bool>) -> String {
    let terminal_type = if status == "incomplete" {
        "response.incomplete"
    } else {
        "response.completed"
    };
    let mut response = serde_json::Map::new();
    response.insert("status".to_owned(), json!(status));
    // `end_turn: undefined` is left out by JSON.stringify.
    if let Some(end_turn) = end_turn {
        response.insert("end_turn".to_owned(), json!(end_turn));
    }
    response.insert(
        "incomplete_details".to_owned(),
        if status == "incomplete" {
            json!({ "reason": "max_output_tokens" })
        } else {
            Value::Null
        },
    );
    response.insert(
        "usage".to_owned(),
        json!({
            "input_tokens": 5,
            "output_tokens": 3,
            "total_tokens": 8,
            "input_tokens_details": { "cached_tokens": 0 },
        }),
    );
    let mut events = vec![
        format!(
            "data: {}",
            pi_js::stringify(&json!({
                "type": "response.output_item.added",
                "item": { "type": "message", "id": "msg_1", "role": "assistant", "status": "in_progress", "content": [] },
            }))
        ),
        format!(
            "data: {}",
            pi_js::stringify(
                &json!({ "type": "response.content_part.added", "part": { "type": "output_text", "text": "" } })
            )
        ),
        format!(
            "data: {}",
            pi_js::stringify(&json!({ "type": "response.output_text.delta", "delta": "Hello" }))
        ),
        format!(
            "data: {}",
            pi_js::stringify(&json!({
                "type": "response.output_item.done",
                "item": {
                    "type": "message",
                    "id": "msg_1",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{ "type": "output_text", "text": "Hello" }],
                },
            }))
        ),
        format!(
            "data: {}",
            pi_js::stringify(
                &json!({ "type": terminal_type, "response": Value::Object(response) })
            )
        ),
    ];

    if include_done {
        events.push("data: [DONE]".to_owned());
    }

    format!("{}\n\n", events.join("\n\n"))
}

/// The hello SSE stream several upstream cases write out, with `response` as the `response.completed` event's
/// response.
fn hello_sse(response: Value) -> String {
    let events = [
        json!({
            "type": "response.output_item.added",
            "item": { "type": "message", "id": "msg_1", "role": "assistant", "status": "in_progress", "content": [] },
        }),
        json!({ "type": "response.content_part.added", "part": { "type": "output_text", "text": "" } }),
        json!({ "type": "response.output_text.delta", "delta": "Hello" }),
        json!({
            "type": "response.output_item.done",
            "item": {
                "type": "message",
                "id": "msg_1",
                "role": "assistant",
                "status": "completed",
                "content": [{ "type": "output_text", "text": "Hello" }],
            },
        }),
        json!({ "type": "response.completed", "response": response }),
    ];
    let events: Vec<String> = events
        .iter()
        .map(|event| format!("data: {}", pi_js::stringify(event)))
        .collect();
    format!("{}\n\n", events.join("\n\n"))
}

fn hello_usage() -> Value {
    json!({
        "input_tokens": 5,
        "output_tokens": 3,
        "total_tokens": 8,
        "input_tokens_details": { "cached_tokens": 0 },
    })
}

/// `result.content.find((c) => c.type === "text")?.text`.
fn first_text(message: &AssistantMessage) -> Option<String> {
    message.content.iter().find_map(|content| match content {
        AssistantContent::Text(text) => Some(text.text.to_string()),
        _ => None,
    })
}

fn event_type(event: &AssistantMessageEvent) -> String {
    serde_json::to_value(event).unwrap()["type"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// The request a `fetch` mock saw: its headers and decoded body.
#[derive(Clone, Default)]
struct Captured {
    headers: Option<http::HeaderMap>,
    body: Option<Value>,
}

/// A fetch mock that answers the Codex URL with the hello SSE stream and records the request.
fn capturing_hello_fetch(captured: Arc<Mutex<Option<Captured>>>, sse: String) -> FetchFunction {
    codex_fetch(move |request| {
        *captured.lock() = Some(Captured {
            headers: Some(request.headers().clone()),
            body: decode_codex_request_body(request),
        });
        sse_response(sse.clone())
    })
}

mod openai_codex_streaming {
    use super::*;

    #[tokio::test]
    async fn streams_sse_responses_and_forwards_raw_provider_events() {
        let token = mock_token("acc_test");
        let sse = hello_sse(json!({ "status": "completed", "usage": hello_usage() }));

        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let _fetch = stub_global_fetch(capturing_hello_fetch(captured.clone(), sse));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        let provider_events: Arc<Mutex<Vec<Value>>> = Arc::default();
        let provider_event_models: Arc<Mutex<Vec<Model>>> = Arc::default();
        let (events, models) = (provider_events.clone(), provider_event_models.clone());
        let stream_result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.on_provider_stream_event = Some(Arc::new(move |event, event_model| {
                    events.lock().push(event);
                    models.lock().push(event_model.clone());
                    Box::pin(async { Ok(()) })
                }));
            })),
        );
        let mut saw_text_delta = false;
        let mut saw_done = false;

        let mut iter = stream_result.iter();
        while let Some(event) = iter.next().await {
            if let AssistantMessageEvent::TextDelta { .. } = event {
                saw_text_delta = true;
            }
            if let AssistantMessageEvent::Done { message, .. } = &event {
                saw_done = true;
                assert_eq!(first_text(message).as_deref(), Some("Hello"));
            }
        }

        let captured = captured
            .lock()
            .take()
            .expect("the Codex responses URL was requested");
        let headers = captured.headers.unwrap();
        assert_eq!(
            headers.get("Authorization").unwrap(),
            &format!("Bearer {token}")
        );
        assert_eq!(headers.get("chatgpt-account-id").unwrap(), "acc_test");
        assert_eq!(
            headers.get("OpenAI-Beta").unwrap(),
            "responses=experimental"
        );
        assert_eq!(headers.get("originator").unwrap(), "pi");
        assert_eq!(headers.get("User-Agent").unwrap(), &format_user_agent(None));
        assert_eq!(headers.get("accept").unwrap(), "text/event-stream");
        assert!(!headers.contains_key("x-api-key"));

        assert!(saw_text_delta);
        assert!(saw_done);
        let types: Vec<Value> = provider_events
            .lock()
            .iter()
            .map(|event| event["type"].clone())
            .collect();
        assert_eq!(
            types,
            vec![
                json!("response.output_item.added"),
                json!("response.content_part.added"),
                json!("response.output_text.delta"),
                json!("response.output_item.done"),
                json!("response.completed"),
            ]
        );
        assert_eq!(*provider_event_models.lock(), vec![model.clone(); 5]);
    }

    // Regression test for https://github.com/earendil-works/pi/issues/9047
    #[tokio::test]
    async fn processes_a_terminal_sse_event_without_a_trailing_blank_line() {
        let token = mock_token("acc_test");
        let sse = build_sse_payload("completed", false, None)
            .trim_end()
            .to_owned();
        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();
        let result_stream = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.fetch = Some(fetch_fn(move |_| {
                    let sse = sse.clone();
                    Box::pin(async move { Ok(sse_response(sse)) })
                }));
            })),
        );
        let result = result_stream.result().await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(first_text(&result).as_deref(), Some("Hello"));
    }

    #[tokio::test]
    async fn completes_after_response_completed_even_when_the_sse_body_stays_open() {
        let token = mock_token("acc_test");
        let sse = build_sse_payload("completed", true, Some(false));

        let _fetch = stub_global_fetch(codex_fetch(move |_| open_sse_response(sse.clone())));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        let result = tokio::time::timeout(
            Duration::from_millis(1000),
            stream_codex(&model, &context, Some(sse_options(&token, |_| {}))).result(),
        )
        .await
        .expect("Timed out waiting for completed SSE stream");

        assert_eq!(first_text(&result).as_deref(), Some("Hello"));
        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(result.end_turn, Some(false));
    }

    // Regression test for #11708
    #[tokio::test]
    async fn removes_sse_retry_backoff_abort_listeners_after_the_retry_succeeds() {
        let token = mock_token("acc_test");
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |request| {
            let answer = if request.url().as_str() != CODEX_RESPONSES_URL {
                response(404, &[], "not found")
            } else if counter.fetch_add(1, Ordering::SeqCst) < 3 {
                response(
                    429,
                    &[("retry-after", "0")],
                    pi_js::stringify(&json!({ "error": { "message": "rate limited" } })),
                )
            } else {
                sse_response(build_sse_payload("completed", false, None))
            };
            Box::pin(async move { Ok(answer) })
        }));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        let controller = AbortController::new();
        let result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.max_retries = Some(3.0);
                options.signal = Some(controller.signal().clone());
            })),
        )
        .result()
        .await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(controller.signal().listener_count(), 0);
    }

    #[tokio::test]
    async fn maps_response_incomplete_to_stopreason_length_even_when_the_sse_body_stays_open() {
        let token = mock_token("acc_test");
        let sse = build_sse_payload("incomplete", false, None);

        let _fetch = stub_global_fetch(codex_fetch(move |_| open_sse_response(sse.clone())));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        let result = tokio::time::timeout(
            Duration::from_millis(1000),
            stream_codex(&model, &context, Some(sse_options(&token, |_| {}))).result(),
        )
        .await
        .expect("Timed out waiting for incomplete SSE stream");

        assert_eq!(first_text(&result).as_deref(), Some("Hello"));
        assert_eq!(result.stop_reason, StopReason::Length);
    }

    #[tokio::test]
    async fn aborts_sse_fetch_after_the_configured_http_timeout_when_response_headers_do_not_arrive()
     {
        let token = mock_token("acc_test");

        // Rust's fetch takes no signal: the provider stops waiting for the never-resolving future at its timeout.
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |request| {
            assert_eq!(
                request.url().as_str(),
                CODEX_RESPONSES_URL,
                "Unexpected URL"
            );
            counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures::future::pending())
        }));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        let result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.timeout_ms = Some(10.0);
            })),
        )
        .result()
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(
            result.error_message.as_deref(),
            Some("Codex SSE response headers timed out after 10ms")
        );
    }

    #[tokio::test]
    async fn aborts_sse_body_reads_after_response_headers_arrive() {
        let token = mock_token("acc_test");

        /// Sets `cancelled` when the body stream is dropped before it closed, as a `ReadableStream`'s `cancel()`.
        struct CancelGuard {
            cancelled: Arc<AtomicBool>,
            closed: bool,
        }
        impl CancelGuard {
            fn close(&mut self) {
                self.closed = true;
            }
        }
        impl Drop for CancelGuard {
            fn drop(&mut self) {
                if !self.closed {
                    self.cancelled.store(true, Ordering::SeqCst);
                }
            }
        }

        let cancelled = Arc::new(AtomicBool::new(false));
        let first = [
            pi_js::stringify(&json!({
                "type": "response.output_item.added",
                "item": { "type": "message", "id": "msg_1", "role": "assistant", "status": "in_progress", "content": [] },
            })),
            pi_js::stringify(&json!({ "type": "response.content_part.added", "part": { "type": "output_text", "text": "" } })),
            pi_js::stringify(&json!({ "type": "response.output_text.delta", "delta": "one" })),
        ]
        .map(|event| format!("data: {event}"))
        .join("\n\n");
        let chunks = vec![
            (Duration::ZERO, format!("{first}\n\n")),
            (
                Duration::from_millis(10),
                format!(
                    "data: {}\n\n",
                    pi_js::stringify(
                        &json!({ "type": "response.output_text.delta", "delta": "two" })
                    )
                ),
            ),
            (
                Duration::from_millis(10),
                format!(
                    "{}\n\n",
                    [
                        pi_js::stringify(&json!({
                            "type": "response.output_item.done",
                            "item": {
                                "type": "message",
                                "id": "msg_1",
                                "role": "assistant",
                                "status": "completed",
                                "content": [{ "type": "output_text", "text": "onetwo" }],
                            },
                        })),
                        pi_js::stringify(&json!({
                            "type": "response.completed",
                            "response": { "status": "completed", "usage": hello_usage() },
                        })),
                    ]
                    .map(|event| format!("data: {event}"))
                    .join("\n\n")
                ),
            ),
        ];

        let flag = cancelled.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |_| {
            let guard = CancelGuard {
                cancelled: flag.clone(),
                closed: false,
            };
            let body = futures::stream::unfold(
                (chunks.clone().into_iter(), guard),
                |(mut chunks, mut guard)| async move {
                    let Some((delay, chunk)) = chunks.next() else {
                        guard.close();
                        return None;
                    };
                    tokio::time::sleep(delay).await;
                    Some((
                        Ok::<_, std::io::Error>(bytes::Bytes::from(chunk)),
                        (chunks, guard),
                    ))
                },
            );
            Box::pin(async move {
                Ok(response(
                    200,
                    &[("content-type", "text/event-stream")],
                    reqwest::Body::wrap_stream(body),
                ))
            })
        }));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();
        let controller = AbortController::new();
        let mut events: Vec<String> = Vec::new();

        let result_stream = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.signal = Some(controller.signal().clone());
            })),
        );
        let mut iter = result_stream.iter();
        while let Some(event) = iter.next().await {
            if let AssistantMessageEvent::TextDelta { delta, .. } = &event {
                events.push(format!("text_delta:{delta}"));
                if delta == "one" {
                    controller.abort(None);
                }
            } else {
                events.push(event_type(&event));
            }
        }

        let result = result_stream.result().await;
        assert_eq!(result.stop_reason, StopReason::Aborted);
        assert_eq!(result.error_message.as_deref(), Some("Request was aborted"));
        assert!(events.contains(&"text_delta:one".to_owned()));
        assert!(!events.contains(&"text_delta:two".to_owned()));
        assert!(cancelled.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn sets_session_id_x_client_request_id_headers_and_prompt_cache_key_when_sessionid_is_provided()
     {
        let token = mock_token("acc_test");
        let sse = hello_sse(json!({ "status": "completed", "usage": hello_usage() }));

        let session_id = "test-session-123";
        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let _fetch = stub_global_fetch(capturing_hello_fetch(captured.clone(), sse));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        let stream_result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.session_id = Some(session_id.to_owned());
            })),
        );
        stream_result.result().await;

        let captured = captured
            .lock()
            .take()
            .expect("the Codex responses URL was requested");
        let headers = captured.headers.unwrap();
        // Verify sessionId is set in headers
        assert_eq!(headers.get("session-id").unwrap(), session_id);
        assert!(!headers.contains_key("session_id"));
        assert_eq!(headers.get("x-client-request-id").unwrap(), session_id);

        // Verify sessionId is set in request body as prompt_cache_key
        assert_eq!(
            captured.body.unwrap()["prompt_cache_key"],
            json!(session_id)
        );
    }

    #[tokio::test]
    async fn omits_sse_cache_affinity_when_cacheretention_is_none() {
        let token = mock_token("acc_test");
        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let _fetch = stub_global_fetch(capturing_hello_fetch(
            captured.clone(),
            build_sse_payload("completed", false, None),
        ));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.cache_retention = Some(CacheRetention::None);
                options.session_id = Some("one-off-summary".to_owned());
            })),
        )
        .result()
        .await;

        let captured = captured.lock().take().unwrap();
        let headers = captured.headers.unwrap();
        assert!(!headers.contains_key("session-id"));
        assert!(!headers.contains_key("x-client-request-id"));
        assert!(captured.body.unwrap().get("prompt_cache_key").is_none());
    }

    #[tokio::test]
    async fn clamps_prompt_cache_key_to_openai_s_64_character_limit() {
        let token = mock_token("acc_test");
        let session_id = "x".repeat(67);
        let captured_payload: Arc<Mutex<Option<Value>>> = Arc::default();
        let _fetch = stub_global_fetch(fetch_fn(|_| {
            Box::pin(async { Ok(sse_response(build_sse_payload("completed", false, None))) })
        }));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        let payload_slot = captured_payload.clone();
        stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.session_id = Some(session_id);
                options.on_payload = Some(Arc::new(move |payload, _model| {
                    *payload_slot.lock() = Some(payload);
                    Box::pin(async { Ok(None) })
                }));
            })),
        )
        .result()
        .await;

        assert_eq!(
            captured_payload.lock().as_ref().unwrap()["prompt_cache_key"],
            json!("x".repeat(64))
        );
    }

    #[tokio::test]
    async fn clamps_codex_session_id_header_to_64_characters() {
        let token = mock_token("acc_test");
        let session_id = "x".repeat(67);
        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let _fetch = stub_global_fetch(capturing_hello_fetch(
            captured.clone(),
            build_sse_payload("completed", false, None),
        ));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.session_id = Some(session_id);
            })),
        )
        .result()
        .await;

        let headers = captured.lock().take().unwrap().headers.unwrap();
        assert_eq!(headers.get("session-id").unwrap(), &"x".repeat(64));
        assert_eq!(headers.get("x-client-request-id").unwrap(), &"x".repeat(64));
    }

    #[tokio::test]
    async fn lets_model_and_caller_headers_override_originator_and_user_agent() {
        let token = mock_token("acc_test");
        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let _fetch = stub_global_fetch(capturing_hello_fetch(
            captured.clone(),
            build_sse_payload("completed", false, None),
        ));

        let model = gpt_5_1_codex_model(json!({ "headers": { "originator": "my-app" } }));
        let context = say_hello_context();

        stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.headers = Some(
                    [
                        ("user-agent".to_owned(), Some("my-app/1.0".to_owned())),
                        (
                            "Authorization".to_owned(),
                            Some("Bearer ignored".to_owned()),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                );
            })),
        )
        .result()
        .await;

        let headers = captured.lock().take().unwrap().headers.unwrap();
        assert_eq!(headers.get("originator").unwrap(), "my-app");
        assert_eq!(headers.get("User-Agent").unwrap(), "my-app/1.0");
        assert_eq!(
            headers.get("Authorization").unwrap(),
            &format!("Bearer {token}")
        );
    }

    #[tokio::test]
    async fn preserves_gpt_5_5_xhigh_reasoning_effort_from_simple_options() {
        let token = mock_token("acc_test");
        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let _fetch = stub_global_fetch(capturing_hello_fetch(
            captured.clone(),
            build_sse_payload("completed", false, None),
        ));

        let model = gpt_5_1_codex_model(json!({
            "id": "gpt-5.5",
            "name": "GPT-5.5",
            "thinkingLevelMap": { "xhigh": "xhigh" },
        }));
        let context = say_hello_context();

        stream_simple(
            &model,
            &context,
            Some(simple_sse_options(&token, |options| {
                options.reasoning = Some(ThinkingLevel::Xhigh);
            })),
        )
        .result()
        .await;

        let requested_reasoning =
            captured.lock().take().unwrap().body.unwrap()["reasoning"].clone();
        assert_eq!(
            requested_reasoning,
            json!({ "effort": "xhigh", "summary": "auto" })
        );
    }

    #[tokio::test]
    async fn forwards_required_tool_choice() {
        let token = mock_token("acc_test");
        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let captured_body = captured.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |request| {
            *captured_body.lock() = Some(Captured {
                headers: None,
                body: decode_codex_request_body(&request),
            });
            Box::pin(async { Ok(sse_response(build_sse_payload("completed", false, None))) })
        }));

        let model = gpt_5_1_codex_model(json!({ "id": "gpt-5.5", "name": "GPT-5.5" }));

        stream_codex(
            &model,
            &normalized(json!({
                "messages": [
                    { "role": "user", "content": "Do not call ping. Respond with text instead.", "timestamp": now_ms() },
                ],
                "tools": [
                    {
                        "name": "ping",
                        "description": "Ping",
                        "parameters": {
                            "type": "object",
                            "properties": { "value": { "type": "string" } },
                            "required": ["value"],
                        },
                    },
                ],
            })),
            Some(sse_options(&token, |options| {
                options.tool_choice = Some("required".to_owned());
            })),
        )
        .result()
        .await;

        let requested_tool_choice =
            captured.lock().take().unwrap().body.unwrap()["tool_choice"].clone();
        assert_eq!(requested_tool_choice, json!("required"));
    }

    // Regression test for https://github.com/earendil-works/pi/issues/12273
    #[tokio::test]
    async fn sends_the_system_prompt_as_a_leading_developer_item_instead_of_instructions() {
        let token = mock_token("acc_test");
        let (_fetch, request_bodies) = capture_sse_request_bodies();
        let model = build_codex_model("gpt-6.2-sol", None, None);
        let messages = json!([{ "role": "user", "content": "Say hello", "timestamp": 1 }]);

        stream_codex(
            &model,
            &normalized(json!({ "systemPrompt": "Be terse.", "messages": messages })),
            Some(sse_options(&token, |_| {})),
        )
        .result()
        .await;
        stream_codex(
            &model,
            &normalized(json!({ "messages": messages })),
            Some(sse_options(&token, |_| {})),
        )
        .result()
        .await;

        let user_item =
            json!({ "role": "user", "content": [{ "type": "input_text", "text": "Say hello" }] });
        let request_bodies = request_bodies.lock();
        let first = request_bodies[0].as_ref().unwrap();
        let second = request_bodies[1].as_ref().unwrap();
        assert!(first.get("instructions").is_none());
        assert_eq!(
            first["input"],
            json!([{ "role": "developer", "content": "Be terse." }, user_item])
        );
        assert!(second.get("instructions").is_none());
        assert_eq!(second["input"], json!([user_item]));
    }

    // Regressions for #12269 (cache preservation) and #12361 (request-level starting effort).
    #[tokio::test]
    async fn reconstructs_the_initial_request_effort_and_emits_only_level_changes() {
        let (_fetch, request_bodies) = capture_sse_request_bodies();
        let model = build_codex_model(
            "gpt-6.2-sol",
            Some(json!({ "supportsMidConvoEffort": true })),
            None,
        );
        let mut messages: Vec<Value> = Vec::new();
        for reasoning_effort in ["high", "high", "low", "low"] {
            messages.push(json!({ "role": "user", "content": "Again", "timestamp": 1 }));
            let reply = stream_codex(
                &model,
                &normalized(json!({ "messages": messages })),
                Some(sse_options(&mock_token("acc_test"), |options| {
                    options.reasoning_effort = Some(reasoning_effort.to_owned());
                })),
            )
            .result()
            .await;
            assert_eq!(
                reply.provider_thinking_level.as_deref(),
                Some(reasoning_effort)
            );
            messages.push(serde_json::to_value(Message::Assistant(reply)).unwrap());
        }
        let request_bodies = request_bodies.lock();
        let reasoning: Vec<Value> = request_bodies
            .iter()
            .map(|body| body.as_ref().unwrap()["reasoning"].clone())
            .collect();
        assert_eq!(
            reasoning,
            vec![json!({ "effort": "high", "summary": "auto" }); 4]
        );
        let inputs: Vec<Vec<String>> = request_bodies
            .iter()
            .map(|body| summarize_input(body.as_ref()))
            .collect();
        assert_eq!(
            inputs,
            vec![
                vec!["user"],
                vec!["user", "assistant", "user"],
                vec![
                    "user",
                    "assistant",
                    "user",
                    "assistant",
                    "user",
                    "configuration_update:low"
                ],
                vec![
                    "user",
                    "assistant",
                    "user",
                    "assistant",
                    "user",
                    "configuration_update:low",
                    "assistant",
                    "user"
                ],
            ]
        );
    }

    #[tokio::test]
    async fn uses_only_retained_replies_from_the_requested_model_to_establish_the_baseline() {
        let (_fetch, request_bodies) = capture_sse_request_bodies();
        let model = build_codex_model(
            "gpt-6-sol",
            Some(json!({ "supportsMidConvoEffort": true })),
            None,
        );
        let other = build_codex_model(
            "gpt-6-luna",
            Some(json!({ "supportsMidConvoEffort": true })),
            None,
        );
        let user = json!({ "role": "user", "content": "Again", "timestamp": 1 });
        let token = mock_token("acc_test");
        let options = |reasoning_effort: &str| {
            sse_options(&token, |options| {
                options.reasoning_effort = Some(reasoning_effort.to_owned());
            })
        };
        let first = stream_codex(
            &other,
            &normalized(json!({ "messages": [user] })),
            Some(options("low")),
        )
        .result()
        .await;
        let history = vec![
            user.clone(),
            serde_json::to_value(Message::Assistant(first)).unwrap(),
            user.clone(),
        ];
        let second = stream_codex(
            &model,
            &normalized(json!({ "messages": history })),
            Some(options("high")),
        )
        .result()
        .await;
        // Resume from serialized history, then simulate compaction dropping both replies.
        let mut resumed = history.clone();
        resumed.push(serde_json::to_value(Message::Assistant(second)).unwrap());
        resumed.push(user.clone());
        let resumed: Value =
            serde_json::from_str(&pi_js::stringify(&Value::Array(resumed))).unwrap();
        for messages in [resumed, json!([user])] {
            stream_codex(
                &model,
                &normalized(json!({ "messages": messages })),
                Some(options("low")),
            )
            .result()
            .await;
        }
        let reasoning: Vec<Value> = request_bodies
            .lock()
            .iter()
            .map(|body| body.as_ref().unwrap()["reasoning"].clone())
            .collect();
        let expected: Vec<Value> = ["low", "high", "high", "low"]
            .iter()
            .map(|effort| json!({ "effort": effort, "summary": "auto" }))
            .collect();
        assert_eq!(reasoning, expected);
    }

    #[tokio::test]
    async fn sends_the_off_level_an_omitted_reasoning_option_as_the_request_baseline() {
        let token = mock_token("acc_test");
        let (_fetch, request_bodies) = capture_sse_request_bodies();
        let model = build_codex_model(
            "gpt-6-sol",
            Some(json!({ "supportsMidConvoEffort": true })),
            Some(json!({ "off": "none" })),
        );

        let result = stream_simple(
            &model,
            &normalized(
                json!({ "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }] }),
            ),
            Some(simple_sse_options(&token, |_| {})),
        )
        .result()
        .await;

        assert_eq!(result.provider_thinking_level.as_deref(), Some("none"));
        let request_bodies = request_bodies.lock();
        assert_eq!(
            request_bodies[0].as_ref().unwrap()["reasoning"],
            json!({ "effort": "none", "summary": "auto" })
        );
        assert_eq!(summarize_input(request_bodies[0].as_ref()), vec!["user"]);
    }

    #[tokio::test]
    async fn sends_thinking_levels_as_reasoning_effort_without_supportsmidconvoeffort() {
        let token = mock_token("acc_test");
        let (_fetch, request_bodies) = capture_sse_request_bodies();
        let model = build_codex_model("gpt-5.6-sol", None, None);

        let result = stream_codex(
            &model,
            &normalized(
                json!({ "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }] }),
            ),
            Some(sse_options(&token, |options| {
                options.reasoning_effort = Some("high".to_owned());
            })),
        )
        .result()
        .await;

        assert_eq!(result.provider_thinking_level, None);
        let request_bodies = request_bodies.lock();
        assert_eq!(
            request_bodies[0].as_ref().unwrap()["reasoning"],
            json!({ "effort": "high", "summary": "auto" })
        );
        assert_eq!(summarize_input(request_bodies[0].as_ref()), vec!["user"]);
    }

    #[tokio::test]
    async fn sends_maxtokens_as_max_output_tokens_unless_the_model_opts_out() {
        let token = mock_token("acc_test");
        let (_fetch, request_bodies) = capture_sse_request_bodies();
        let context = normalized(
            json!({ "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }] }),
        );

        stream_simple(
            &build_codex_model("gpt-6.2-sol", None, None),
            &context,
            Some(simple_sse_options(&token, |options| {
                options.max_tokens = Some(5000.0);
            })),
        )
        .result()
        .await;
        stream_codex(
            &build_codex_model("gpt-6.2-sol", None, None),
            &context,
            Some(sse_options(&token, |options| {
                options.max_tokens = Some(4.0);
            })),
        )
        .result()
        .await;
        stream_codex(
            &build_codex_model(
                "gpt-6.2-sol",
                Some(json!({ "supportsMaxOutputTokens": false })),
                None,
            ),
            &context,
            Some(sse_options(&token, |options| {
                options.max_tokens = Some(5000.0);
            })),
        )
        .result()
        .await;

        let request_bodies = request_bodies.lock();
        assert_eq!(
            request_bodies[0].as_ref().unwrap()["max_output_tokens"],
            json!(5000)
        );
        assert_eq!(
            request_bodies[1].as_ref().unwrap()["max_output_tokens"],
            json!(16)
        );
        assert!(
            request_bodies[2]
                .as_ref()
                .unwrap()
                .get("max_output_tokens")
                .is_none()
        );
    }

    #[tokio::test]
    async fn sets_codex_strict_mode_explicitly_and_honors_constrained_sampling() {
        let token = mock_token("acc_test");
        let requested_tools: Arc<Mutex<Option<Value>>> = Arc::default();
        let _fetch = stub_global_fetch(fetch_fn(|_| {
            Box::pin(async { Ok(sse_response(build_sse_payload("completed", false, None))) })
        }));

        let model = gpt_5_1_codex_model(json!({ "id": "gpt-5.5", "name": "GPT-5.5" }));

        let tools_slot = requested_tools.clone();
        stream_codex(
            &model,
            &normalized(json!({
                "messages": [{ "role": "user", "content": "Use a tool", "timestamp": now_ms() }],
                "tools": [
                    {
                        "name": "optional",
                        "description": "Optional constrained sampling",
                        "parameters": {
                            "type": "object",
                            "properties": { "value": { "type": "string" } },
                            "required": ["value"],
                        },
                        "constrainedSampling": false,
                    },
                    {
                        "name": "strict",
                        "description": "Strict constrained sampling",
                        "parameters": {
                            "additionalProperties": false,
                            "type": "object",
                            "properties": { "value": { "type": "string" } },
                            "required": ["value"],
                        },
                        "constrainedSampling": { "type": "json_schema", "strict": "prefer" },
                    },
                ],
            })),
            Some(sse_options(&token, |options| {
                options.on_payload = Some(Arc::new(move |payload, _model| {
                    *tools_slot.lock() = payload.get("tools").cloned();
                    Box::pin(async { Ok(None) })
                }));
            })),
        )
        .result()
        .await;

        // toMatchObject: each tool has at least these fields with these values.
        let requested_tools = requested_tools.lock().clone().unwrap();
        let requested_tools = requested_tools.as_array().unwrap();
        let expected = [
            json!({ "type": "function", "name": "optional", "strict": null }),
            json!({ "type": "function", "name": "strict", "strict": true }),
        ];
        assert_eq!(requested_tools.len(), expected.len());
        for (tool, expected) in requested_tools.iter().zip(expected) {
            for (key, value) in expected.as_object().unwrap() {
                assert_eq!(tool.get(key), Some(value), "tools[].{key} of {tool}");
            }
        }
    }

    /// `it.each(["gpt-5.3-codex", "gpt-5.4", "gpt-5.5"])("clamps %s minimal reasoning effort to low", ...)`.
    async fn clamps_minimal_reasoning_effort_to_low(model_id: &str) {
        let token = mock_token("acc_test");
        let sse = hello_sse(json!({ "status": "completed", "usage": hello_usage() }));

        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let _fetch = stub_global_fetch(capturing_hello_fetch(captured.clone(), sse));

        let model = gpt_5_1_codex_model(json!({
            "id": model_id,
            "name": model_id,
            "thinkingLevelMap": { "minimal": "low" },
        }));
        let context = say_hello_context();

        let stream_result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.reasoning_effort = Some("minimal".to_owned());
            })),
        );
        stream_result.result().await;
        let requested_reasoning =
            captured.lock().take().unwrap().body.unwrap()["reasoning"].clone();
        assert_eq!(
            requested_reasoning,
            json!({ "effort": "low", "summary": "auto" })
        );
    }

    #[tokio::test]
    async fn clamps_gpt_5_3_codex_minimal_reasoning_effort_to_low() {
        clamps_minimal_reasoning_effort_to_low("gpt-5.3-codex").await;
    }

    #[tokio::test]
    async fn clamps_gpt_5_4_minimal_reasoning_effort_to_low() {
        clamps_minimal_reasoning_effort_to_low("gpt-5.4").await;
    }

    #[tokio::test]
    async fn clamps_gpt_5_5_minimal_reasoning_effort_to_low() {
        clamps_minimal_reasoning_effort_to_low("gpt-5.5").await;
    }

    /// `it.each([...])("uses the client-sent %s service tier for %s when Codex echoes default", ...)`.
    async fn uses_the_client_sent_service_tier_when_codex_echoes_default(
        model_id: &str,
        service_tier: &str,
        multiplier: f64,
    ) {
        let token = mock_token("acc_test");
        let sse = hello_sse(json!({
            "status": "completed",
            "service_tier": "default",
            "usage": {
                "input_tokens": 1000000,
                "output_tokens": 1000000,
                "total_tokens": 2000000,
                "input_tokens_details": { "cached_tokens": 0 },
            },
        }));

        let _fetch = stub_global_fetch(codex_fetch(move |_| sse_response(sse.clone())));

        let model = gpt_5_1_codex_model(json!({
            "id": model_id,
            "name": if model_id == "gpt-5.5" { "GPT-5.5" } else { "GPT-5.1 Codex" },
            "cost": { "input": 1, "output": 2, "cacheRead": 0, "cacheWrite": 0 },
        }));
        let context = say_hello_context();

        let result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.service_tier = Some(service_tier.to_owned());
            })),
        )
        .result()
        .await;

        assert_eq!(result.usage.cost.input, 1.0 * multiplier);
        assert_eq!(result.usage.cost.output, 2.0 * multiplier);
        assert_eq!(result.usage.cost.total, 3.0 * multiplier);
    }

    #[tokio::test]
    async fn uses_the_client_sent_flex_service_tier_for_gpt_5_1_codex_when_codex_echoes_default() {
        uses_the_client_sent_service_tier_when_codex_echoes_default("gpt-5.1-codex", "flex", 0.5)
            .await;
    }

    #[tokio::test]
    async fn uses_the_client_sent_priority_service_tier_for_gpt_5_1_codex_when_codex_echoes_default()
     {
        uses_the_client_sent_service_tier_when_codex_echoes_default(
            "gpt-5.1-codex",
            "priority",
            2.0,
        )
        .await;
    }

    #[tokio::test]
    async fn uses_the_client_sent_flex_service_tier_for_gpt_5_5_when_codex_echoes_default() {
        uses_the_client_sent_service_tier_when_codex_echoes_default("gpt-5.5", "flex", 0.5).await;
    }

    #[tokio::test]
    async fn uses_the_client_sent_priority_service_tier_for_gpt_5_5_when_codex_echoes_default() {
        uses_the_client_sent_service_tier_when_codex_echoes_default("gpt-5.5", "priority", 2.5)
            .await;
    }

    #[tokio::test]
    async fn does_not_set_session_id_x_client_request_id_headers_when_sessionid_is_not_provided() {
        let token = mock_token("acc_test");
        let sse = hello_sse(json!({ "status": "completed", "usage": hello_usage() }));

        let captured: Arc<Mutex<Option<Captured>>> = Arc::default();
        let _fetch = stub_global_fetch(capturing_hello_fetch(captured.clone(), sse));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        // No sessionId provided
        let stream_result = stream_codex(&model, &context, Some(sse_options(&token, |_| {})));
        stream_result.result().await;

        let headers = captured
            .lock()
            .take()
            .expect("the Codex responses URL was requested")
            .headers
            .unwrap();
        // Verify headers are not set when sessionId is not provided
        assert!(!headers.contains_key("session-id"));
        assert!(!headers.contains_key("session_id"));
        assert!(!headers.contains_key("x-client-request-id"));
    }

    // ai-codex-tests-2 continues here, with "forwards auto transport and raw provider events from streamSimple".
}
