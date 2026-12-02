//! Port of packages/ai/test/openai-codex-stream.test.ts at upstream 0b251093e.
//!
//! Ported in two tasks: ai-codex-tests-1 ported the SSE transport cases from "streams SSE responses and forwards raw
//! provider events" (line 157) through "does not set session-id/x-client-request-id headers when sessionId is not
//! provided" (line 1476), and ai-codex-tests-2 the rest, from "forwards auto transport and raw provider events from
//! streamSimple" (line 1575) on.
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
//! - `vi.stubGlobal("WebSocket", MockWebSocket)` is `stub_web_socket`: each connection is an in-memory duplex whose
//!   far end runs a tokio-tungstenite server. It records the handshake headers, the requests and the close frames, and
//!   answers each request with the events the upstream mock's `send` dispatches. A mock `error` event is the server
//!   dropping the connection. The guard closes the cached sockets and resets the debug stats when it drops, as
//!   upstream's `afterEach` does. A client's close frame reaches the server after `result()` resolves, so cases that
//!   count closes wait for them.
//! - `vi.useFakeTimers()` is tokio's paused clock (`start_paused`). Where upstream advances the timers step by step and
//!   checks in between, Rust lets the paused clock run to the end and checks afterwards: the retry delays are the
//!   times between the requests on tokio's clock, where upstream reads them from a `setTimeout` spy.
//! - `vi.setSystemTime` is `FakeSystemTime`, which replaces `Date.now()` for the test's thread only
//!   (`pi_js::globals::set_thread_globals`), so tests running at the same time keep the real clock.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{SinkExt, StreamExt};
use parking_lot::Mutex;
use pi_ai::api::openai_codex_responses::{
    OpenAICodexResponsesOptions, close_open_ai_codex_web_socket_sessions,
    get_open_ai_codex_web_socket_debug_stats, reset_open_ai_codex_web_socket_debug_stats,
    stream_codex, stream_simple,
};
use pi_ai::types::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, CacheRetention, Context,
    FetchFunction, GlobalFetchStub, GlobalWebSocketStub, Message, Model, SimpleStreamOptions,
    StopReason, StreamOptions, ThinkingLevel, Transport, WebSocketConnector, stub_global_fetch,
    stub_global_web_socket,
};
use pi_ai::utils::identity::format_user_agent;
use pi_ai::utils::retry::{RetryPolicy, retry_assistant_call};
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

/// What a mock socket does with a request it receives, as the `send` of upstream's `MockWebSocket` classes.
enum Reply {
    /// Sends these events as messages.
    Messages(Vec<Value>),
    /// Sends nothing.
    Silent,
    /// Drops the connection without a close frame, which the client reports as an `error` event.
    Error,
}

/// `(connection id, request body, requests sent so far)` to what the socket answers.
type OnSend = Arc<dyn Fn(usize, &Value, usize) -> Reply + Send + Sync>;

/// What the mock sockets saw. Connection ids count from 1, as upstream's `++connections`.
#[derive(Default)]
struct MockWebSockets {
    connections: AtomicUsize,
    urls: Mutex<Vec<String>>,
    /// The handshake headers of each connection, in the order the connections opened.
    headers: Mutex<Vec<http::HeaderMap>>,
    /// Each request as `(connection id, body)`.
    sent: Mutex<Vec<(usize, Value)>>,
    /// The ids of the connections the client closed.
    closed: Mutex<Vec<usize>>,
}

impl MockWebSockets {
    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    fn sent_bodies(&self) -> Vec<Value> {
        self.sent
            .lock()
            .iter()
            .map(|(_, body)| body.clone())
            .collect()
    }

    /// Waits until the client closed `count` connections: its close frame reaches the server after `result()`.
    async fn wait_for_closed(&self, count: usize) {
        for _ in 0..1000 {
            if self.closed.lock().len() >= count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// `vi.stubGlobal("WebSocket", MockWebSocket)` with the module state reset when it drops, as upstream's `afterEach`
/// calls `closeOpenAICodexWebSocketSessions()` and `resetOpenAICodexWebSocketDebugStats()`.
struct WebSocketMock {
    state: Arc<MockWebSockets>,
    _stub: GlobalWebSocketStub,
}

impl Drop for WebSocketMock {
    fn drop(&mut self) {
        close_open_ai_codex_web_socket_sessions(None);
        reset_open_ai_codex_web_socket_debug_stats(None);
    }
}

impl std::ops::Deref for WebSocketMock {
    type Target = MockWebSockets;

    fn deref(&self) -> &MockWebSockets {
        &self.state
    }
}

/// A `WebSocket` whose connections open at once and answer each request with `on_send`.
fn stub_web_socket(
    on_send: impl Fn(usize, &Value, usize) -> Reply + Send + Sync + 'static,
) -> WebSocketMock {
    stub_web_socket_with(true, Arc::new(on_send))
}

/// A `WebSocket` whose connections never open.
fn stub_web_socket_never_open() -> WebSocketMock {
    stub_web_socket_with(
        false,
        Arc::new(|_, _, _| panic!("send should not be called before websocket open")),
    )
}

fn stub_web_socket_with(open: bool, on_send: OnSend) -> WebSocketMock {
    let state = Arc::new(MockWebSockets::default());
    let sockets = state.clone();
    let connector: WebSocketConnector = Arc::new(move |url| {
        let (client, server) = tokio::io::duplex(1 << 20);
        let id = sockets.connections.fetch_add(1, Ordering::SeqCst) + 1;
        sockets.urls.lock().push(url.to_owned());
        tokio::spawn(serve_mock_web_socket(
            server,
            id,
            open,
            sockets.clone(),
            on_send.clone(),
        ));
        client
    });
    WebSocketMock {
        state,
        _stub: stub_global_web_socket(connector),
    }
}

async fn serve_mock_web_socket(
    stream: tokio::io::DuplexStream,
    id: usize,
    open: bool,
    sockets: Arc<MockWebSockets>,
    on_send: OnSend,
) {
    use tokio_tungstenite::tungstenite::Message;

    if !open {
        // Holds the connection without answering the handshake.
        let _stream = stream;
        std::future::pending::<()>().await;
        return;
    }
    let handshake_sockets = sockets.clone();
    let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(
        stream,
        move |request: &tokio_tungstenite::tungstenite::handshake::server::Request, response| {
            handshake_sockets
                .headers
                .lock()
                .push(request.headers().clone());
            Ok(response)
        },
    )
    .await
    else {
        return;
    };
    while let Some(message) = socket.next().await {
        match message {
            Ok(Message::Text(text)) => {
                let body: Value = serde_json::from_str(&text).unwrap();
                let count = {
                    let mut sent = sockets.sent.lock();
                    sent.push((id, body.clone()));
                    sent.len()
                };
                match on_send(id, &body, count) {
                    Reply::Messages(events) => {
                        for event in events {
                            if socket
                                .send(Message::text(pi_js::stringify(&event)))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                    Reply::Silent => {}
                    Reply::Error => return,
                }
            }
            Ok(Message::Close(_)) => {
                sockets.closed.lock().push(id);
                return;
            }
            Ok(_) => {}
            Err(_) => return,
        }
    }
}

/// `[...firstContext.messages, first, next]`: the normalized messages, with the system message `normalizeContext` put
/// first, then the reply and the next message.
fn continue_messages(
    first_context: &pi_ai::types::TranscriptContext,
    first: &AssistantMessage,
    next: Value,
) -> Vec<Value> {
    let mut messages: Vec<Value> = first_context
        .messages
        .iter()
        .map(|message| serde_json::to_value(message).unwrap())
        .collect();
    messages.push(serde_json::to_value(first).unwrap());
    messages.push(next);
    messages
}

/// `expect(actual).toMatchObject(expected)`: every key of an expected object matches, arrays match item by item.
fn assert_match_object(actual: &Value, expected: &Value) {
    fn matches(actual: &Value, expected: &Value) -> bool {
        match (actual, expected) {
            (Value::Object(actual), Value::Object(expected)) => expected
                .iter()
                .all(|(key, value)| actual.get(key).is_some_and(|actual| matches(actual, value))),
            (Value::Array(actual), Value::Array(expected)) => {
                actual.len() == expected.len()
                    && actual
                        .iter()
                        .zip(expected)
                        .all(|(actual, expected)| matches(actual, expected))
            }
            _ => pi_js::stringify(actual) == pi_js::stringify(expected),
        }
    }
    assert!(
        matches(actual, expected),
        "{actual} does not match {expected}"
    );
}

/// `expect(getOpenAICodexWebSocketDebugStats(sessionId)).toMatchObject(expected)`.
fn assert_debug_stats_match(session_id: &str, expected: Value) {
    let stats = get_open_ai_codex_web_socket_debug_stats(session_id)
        .unwrap_or_else(|| panic!("no debug stats for {session_id}"));
    let stats = serde_json::to_value(stats).unwrap();
    for (key, value) in expected.as_object().unwrap() {
        assert_eq!(
            stats.get(key).map(pi_js::stringify),
            Some(pi_js::stringify(value)),
            "debug stats {key} of {session_id}: {stats}"
        );
    }
}

/// `vi.useFakeTimers()` with `vi.setSystemTime(...)` for `Date.now()`: the calling thread's `Date.now()` starts at the
/// set time and moves with tokio's clock, as fake timers move it. Removed when dropped (`vi.useRealTimers()`).
struct FakeSystemTime {
    clock: Arc<FakeClock>,
}

struct FakeClock {
    /// `(Date.now() at origin, origin)`.
    base: Mutex<(f64, tokio::time::Instant)>,
}

impl FakeClock {
    fn elapsed_ms(origin: tokio::time::Instant) -> f64 {
        origin.elapsed().as_nanos() as f64 / 1e6
    }
}

impl pi_js::globals::Globals for FakeClock {
    fn date_now(&self) -> f64 {
        let (now, origin) = *self.base.lock();
        (now + Self::elapsed_ms(origin)).floor()
    }

    fn performance_now(&self) -> f64 {
        let (_, origin) = *self.base.lock();
        Self::elapsed_ms(origin)
    }

    fn math_random(&self) -> f64 {
        rand::random::<f64>()
    }

    fn get_random_values(&self, bytes: &mut [u8]) {
        rand::fill(bytes);
    }
}

impl FakeSystemTime {
    fn new(iso: &str) -> Self {
        let clock = Arc::new(FakeClock {
            base: Mutex::new((parse_iso_ms(iso), tokio::time::Instant::now())),
        });
        pi_js::globals::set_thread_globals(Some(clock.clone()));
        Self { clock }
    }

    /// `vi.setSystemTime(ms)`.
    fn set_system_time(&self, ms: f64) {
        *self.clock.base.lock() = (ms, tokio::time::Instant::now());
    }
}

impl Drop for FakeSystemTime {
    fn drop(&mut self) {
        pi_js::globals::set_thread_globals(None);
    }
}

fn parse_iso_ms(iso: &str) -> f64 {
    chrono::DateTime::parse_from_rfc3339(iso)
        .unwrap()
        .timestamp_millis() as f64
}

/// `new Date(ms).toUTCString()`.
fn to_utc_string(ms: f64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

/// A `fetch` that answers the Codex responses URL with the completed hello SSE payload, counts the requests it gets,
/// and fails on any other URL, as upstream's mock throws.
fn counting_hello_fetch(calls: Arc<AtomicUsize>) -> FetchFunction {
    fetch_fn(move |request| {
        let url = request.url().to_string();
        let calls = calls.clone();
        Box::pin(async move {
            if url != CODEX_RESPONSES_URL {
                return Err(format!("Unexpected URL: {url}").into());
            }
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(sse_response(build_sse_payload("completed", false, None)))
        })
    })
}

/// A `fetch` that answers every request with 500 "unexpected fetch" and counts the requests.
fn unexpected_fetch(calls: Arc<AtomicUsize>) -> FetchFunction {
    fetch_fn(move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(response(500, &[], "unexpected fetch")) })
    })
}

/// Codex options with an API key and `set`'s changes, without a transport, for the WebSocket cases.
fn codex_options(
    api_key: &str,
    set: impl FnOnce(&mut OpenAICodexResponsesOptions),
) -> OpenAICodexResponsesOptions {
    sse_options(api_key, |options| {
        options.transport = None;
        set(options);
    })
}

/// The events of a completed response with `id` and no output.
fn completed_response(id: &str, usage: Value) -> Value {
    json!({
        "type": "response.completed",
        "response": { "id": id, "status": "completed", "usage": usage },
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
                    events.lock().push(event.into_inner());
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

    #[tokio::test]
    async fn forwards_auto_transport_and_raw_provider_events_from_streamsimple() {
        let token = mock_token("acc_test");
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let _fetch = stub_global_fetch(unexpected_fetch(fetch_calls.clone()));

        let sockets = stub_web_socket(|_, _, _| {
            Reply::Messages(vec![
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
                json!({
                    "type": "response.done",
                    "response": {
                        "status": "completed",
                        "end_turn": false,
                        "usage": hello_usage(),
                    },
                }),
            ])
        });

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }],
        }));

        let provider_events: Arc<Mutex<Vec<Value>>> = Arc::default();
        let provider_event_models: Arc<Mutex<Vec<Model>>> = Arc::default();
        let (events, models) = (provider_events.clone(), provider_event_models.clone());
        let result = stream_simple(
            &model,
            &context,
            Some(simple_sse_options(&token, |options| {
                options.session_id = Some("session-auto".to_owned());
                options.transport = Some(Transport::Auto);
                options.on_provider_stream_event = Some(Arc::new(move |event, event_model| {
                    events.lock().push(event.into_inner());
                    models.lock().push(event_model.clone());
                    Box::pin(async { Ok(()) })
                }));
            })),
        )
        .result()
        .await;

        assert_eq!(result.end_turn, Some(false));
        assert_eq!(sockets.sent_bodies().len(), 1);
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
                json!("response.done"),
            ]
        );
        assert_eq!(*provider_event_models.lock(), vec![model.clone(); 5]);
        let headers = sockets.headers.lock()[0].clone();
        assert_eq!(headers.get("session-id").unwrap(), "session-auto");
        assert!(headers.get("session_id").is_none());
        assert_eq!(headers.get("x-client-request-id").unwrap(), "session-auto");
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
        assert_debug_stats_match(
            "session-auto",
            json!({ "cachedContextRequests": 1, "fullContextRequests": 1 }),
        );
    }

    #[tokio::test]
    async fn scopes_cached_websockets_to_the_authenticated_account() {
        // Regression for #7284: rotating accounts must not reuse a socket authenticated by another account.
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let _fetch = stub_global_fetch(unexpected_fetch(fetch_calls.clone()));
        let response_id = AtomicUsize::new(0);
        let sockets = stub_web_socket(move |_, _, _| {
            let id = response_id.fetch_add(1, Ordering::SeqCst) + 1;
            Reply::Messages(vec![completed_response(
                &format!("resp_{id}"),
                json!({ "input_tokens": 1, "output_tokens": 1, "total_tokens": 2 }),
            )])
        });

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({ "systemPrompt": "", "messages": [] }));
        let options = |account_id: &str| {
            codex_options(&mock_token(account_id), |options| {
                options.session_id = Some("shared-session".to_owned());
                options.transport = Some(Transport::WebsocketCached);
            })
        };

        stream_codex(&model, &context, Some(options("account-a")))
            .result()
            .await;
        stream_codex(&model, &context, Some(options("account-b")))
            .result()
            .await;
        stream_codex(&model, &context, Some(options("account-a")))
            .result()
            .await;

        let connected_headers = sockets.headers.lock().clone();
        let header = |headers: &http::HeaderMap, name: &str| {
            headers.get(name).unwrap().to_str().unwrap().to_owned()
        };
        assert_eq!(
            connected_headers
                .iter()
                .map(|headers| header(headers, "chatgpt-account-id"))
                .collect::<Vec<_>>(),
            vec!["account-a", "account-b"]
        );
        assert_eq!(
            connected_headers
                .iter()
                .map(|headers| header(headers, "authorization"))
                .collect::<Vec<_>>(),
            vec![
                format!("Bearer {}", mock_token("account-a")),
                format!("Bearer {}", mock_token("account-b")),
            ]
        );
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
        assert_debug_stats_match(
            "shared-session",
            json!({ "connectionsCreated": 2, "connectionsReused": 1 }),
        );
    }

    #[tokio::test]
    async fn closes_one_shot_websockets_when_cacheretention_is_none() {
        let token = mock_token("acc_test");
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let _fetch = stub_global_fetch(unexpected_fetch(fetch_calls.clone()));
        // The connections open one after the other, so a connection's id is the connection count when it answers.
        let sockets = stub_web_socket(|connection, _, _| {
            Reply::Messages(vec![completed_response(
                &format!("resp_{connection}"),
                json!({ "input_tokens": 5, "output_tokens": 3, "total_tokens": 8 }),
            )])
        });

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }],
        }));
        let options = || {
            codex_options(&token, |options| {
                options.cache_retention = Some(CacheRetention::None);
                options.session_id = Some("one-off-summary".to_owned());
                options.transport = Some(Transport::Auto);
            })
        };

        stream_codex(&model, &context, Some(options()))
            .result()
            .await;
        stream_codex(&model, &context, Some(options()))
            .result()
            .await;
        sockets.wait_for_closed(2).await;

        assert_eq!(sockets.connections(), 2);
        assert_eq!(sockets.closed.lock().len(), 2);
        let sent_bodies = sockets.sent_bodies();
        assert_eq!(sent_bodies.len(), 2);
        assert!(
            sent_bodies
                .iter()
                .all(|body| body.get("prompt_cache_key").is_none())
        );
        assert_eq!(
            get_open_ai_codex_web_socket_debug_stats("one-off-summary"),
            None
        );
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn falls_back_to_sse_when_websocket_connect_does_not_open_before_the_connect_timeout() {
        let token = mock_token("acc_test");
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let _fetch = stub_global_fetch(counting_hello_fetch(fetch_calls.clone()));
        let sockets = stub_web_socket_never_open();

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }],
        }));

        // Tokio's paused clock moves to the connect timeout once the handshake waits for an answer.
        let result = stream_codex(
            &model,
            &context,
            Some(codex_options(&token, |options| {
                options.session_id = Some("ws-connect-timeout".to_owned());
                options.transport = Some(Transport::Auto);
                options.timeout_ms = Some(300_000.0);
                options.websocket_connect_timeout_ms = Some(50.0);
            })),
        )
        .result()
        .await;

        assert_eq!(first_text(&result).as_deref(), Some("Hello"));
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);
        assert!(sockets.sent_bodies().is_empty());
        assert_debug_stats_match(
            "ws-connect-timeout",
            json!({
                "websocketFailures": 1,
                "sseFallbacks": 1,
                "websocketFallbackActive": true,
                "lastWebSocketError": "WebSocket connect timeout after 50ms",
            }),
        );
    }

    #[tokio::test]
    async fn reconnects_once_when_the_websocket_connection_limit_is_reached_before_output_starts() {
        let token = mock_token("acc_test");
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let _fetch = stub_global_fetch(unexpected_fetch(fetch_calls.clone()));
        let sockets = stub_web_socket(|connection, _, _| {
            let limit_reached = connection == 1;
            Reply::Messages(vec![if limit_reached {
                json!({ "type": "error", "error": { "code": "websocket_connection_limit_reached" } })
            } else {
                completed_response(
                    "resp_1",
                    json!({ "input_tokens": 5, "output_tokens": 3, "total_tokens": 8 }),
                )
            }])
        });

        let model = gpt_5_1_codex_model(json!({}));

        let result = stream_codex(
            &model,
            &normalized(json!({ "systemPrompt": "", "messages": [] })),
            Some(codex_options(&token, |_| {})),
        )
        .result()
        .await;

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_eq!(sockets.connections(), 2);
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
    }

    // Regression for #12124: metadata and thinking already mark the provider stream as started.
    async fn retries_a_connection_lifetime_limit_on_a_fresh_websocket(
        name: &str,
        events: Vec<Value>,
    ) {
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let _fetch = stub_global_fetch(unexpected_fetch(fetch_calls.clone()));
        let sockets = stub_web_socket(move |connection, _, _| {
            Reply::Messages(if connection == 1 {
                let mut response_events = events.clone();
                response_events.push(json!({
                    "type": "error",
                    "error": {
                        "code": "websocket_connection_limit_reached",
                        "message":
                            "Responses websocket connection limit reached (60 minutes). Create a new websocket connection to continue.",
                    },
                }));
                response_events
            } else {
                vec![
                    json!({
                        "type": "response.output_item.added",
                        "item": { "type": "message", "id": "msg_2", "role": "assistant", "content": [] },
                    }),
                    json!({
                        "type": "response.output_item.done",
                        "item": {
                            "type": "message",
                            "id": "msg_2",
                            "role": "assistant",
                            "content": [{ "type": "output_text", "text": "Recovered" }],
                        },
                    }),
                    completed_response(
                        "resp_2",
                        json!({ "input_tokens": 5, "output_tokens": 3, "total_tokens": 8 }),
                    ),
                ]
            })
        });

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({ "messages": [] }));
        let attempts: Arc<Mutex<Vec<AssistantMessage>>> = Arc::default();
        let result = retry_assistant_call(
            || {
                let attempts = attempts.clone();
                let stream = stream_codex(
                    &model,
                    &context,
                    Some(codex_options(&mock_token("acc_test"), |options| {
                        options.session_id = Some(format!("connection-limit-{name}"));
                        options.transport = Some(Transport::WebsocketCached);
                    })),
                );
                async move {
                    let message = stream.result().await;
                    attempts.lock().push(message.clone());
                    Ok(message)
                }
            },
            Some(&RetryPolicy {
                enabled: true,
                max_retries: 1.0,
                base_delay_ms: 0.0,
                max_agent_delay_ms: None,
            }),
            None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(result.stop_reason, StopReason::Stop);
        assert_match_object(
            &serde_json::to_value(&result.content).unwrap(),
            &json!([{ "type": "text", "text": "Recovered" }]),
        );
        let attempts = attempts.lock().clone();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0].stop_reason, StopReason::Error);
        if name == "partial thinking" {
            assert_match_object(
                &serde_json::to_value(&attempts[0].content).unwrap(),
                &json!([{ "type": "thinking", "thinking": "unfinished thinking" }]),
            );
        }
        assert_eq!(sockets.connections(), 2);
        sockets.wait_for_closed(1).await;
        assert!(sockets.closed.lock().contains(&1));
        let sent_bodies = sockets.sent_bodies();
        assert_eq!(sent_bodies.len(), 2);
        assert!(sent_bodies[1].get("previous_response_id").is_none());
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn retries_a_connection_lifetime_limit_after_response_metadata_on_a_fresh_websocket() {
        retries_a_connection_lifetime_limit_on_a_fresh_websocket(
            "response metadata",
            vec![json!({ "type": "response.created", "response": { "id": "resp_expired" } })],
        )
        .await;
    }

    #[tokio::test]
    async fn retries_a_connection_lifetime_limit_after_rate_limit_metadata_on_a_fresh_websocket() {
        retries_a_connection_lifetime_limit_on_a_fresh_websocket(
            "rate-limit metadata",
            vec![
                json!({ "type": "codex.rate_limits", "rate_limits": { "allowed": true, "limit_reached": false } }),
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn retries_a_connection_lifetime_limit_after_partial_thinking_on_a_fresh_websocket() {
        retries_a_connection_lifetime_limit_on_a_fresh_websocket(
            "partial thinking",
            vec![
                json!({ "type": "response.output_item.added", "item": { "type": "reasoning", "id": "rs_1", "summary": [] } }),
                json!({ "type": "response.reasoning_summary_part.added", "part": { "type": "summary_text", "text": "" } }),
                json!({ "type": "response.reasoning_summary_text.delta", "delta": "unfinished thinking" }),
            ],
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn falls_back_to_sse_when_a_websocket_is_idle_before_the_first_event() {
        let token = mock_token("acc_test");
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let _fetch = stub_global_fetch(counting_hello_fetch(fetch_calls.clone()));
        let sockets = stub_web_socket(|_, _, _| Reply::Silent);

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }],
        }));

        // Tokio's paused clock moves to the idle timeout once the socket got the request and waits.
        let result = stream_codex(
            &model,
            &context,
            Some(codex_options(&token, |options| {
                options.session_id = Some("ws-idle-before-start".to_owned());
                options.transport = Some(Transport::Auto);
                options.timeout_ms = Some(50.0);
            })),
        )
        .result()
        .await;

        assert_eq!(sockets.sent_bodies().len(), 1);
        assert_eq!(first_text(&result).as_deref(), Some("Hello"));
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);
        assert_debug_stats_match(
            "ws-idle-before-start",
            json!({ "websocketFailures": 1, "sseFallbacks": 1, "websocketFallbackActive": true }),
        );
    }

    #[tokio::test(start_paused = true)]
    async fn errors_when_a_websocket_is_idle_after_the_stream_started() {
        let token = mock_token("acc_test");
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let _fetch = stub_global_fetch(unexpected_fetch(fetch_calls.clone()));
        let _sockets = stub_web_socket(|_, _, _| {
            Reply::Messages(vec![json!({
                "type": "response.output_item.added",
                "item": { "type": "message", "id": "msg_1", "role": "assistant", "status": "in_progress", "content": [] },
            })])
        });

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }],
        }));

        let result = stream_codex(
            &model,
            &context,
            Some(codex_options(&token, |options| {
                options.transport = Some(Transport::Auto);
                options.timeout_ms = Some(50.0);
            })),
        )
        .result()
        .await;

        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(
            result.error_message.as_deref(),
            Some("WebSocket idle timeout after 50ms")
        );
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn opens_a_fresh_cached_websocket_before_the_backend_connection_age_limit() {
        let started_at = "2026-07-03T00:00:00Z";
        let clock = FakeSystemTime::new(started_at);
        let token = mock_token("acc_test");
        let sockets = stub_web_socket(|connection, _, _| {
            Reply::Messages(vec![completed_response(
                &format!("resp_{connection}"),
                json!({ "input_tokens": 5, "output_tokens": 3, "total_tokens": 8 }),
            )])
        });

        let model = gpt_5_1_codex_model(json!({}));
        let session_id = "aged-ws-session";
        let first_context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }],
        }));
        let options = || {
            codex_options(&token, |options| {
                options.session_id = Some(session_id.to_owned());
                options.transport = Some(Transport::WebsocketCached);
            })
        };

        let first = stream_codex(&model, &first_context, Some(options()))
            .result()
            .await;
        // Only `Date.now()` moves, as with `vi.setSystemTime`: the five minute idle timer does not fire.
        clock.set_system_time(parse_iso_ms(started_at) + 46.0 * 60.0 * 1000.0);
        let second_context = normalized(json!({
            "messages": continue_messages(
                &first_context,
                &first,
                json!({ "role": "user", "content": "Now finish", "timestamp": 2 }),
            ),
        }));

        stream_codex(&model, &second_context, Some(options()))
            .result()
            .await;

        assert_eq!(sockets.connections(), 2);
        let sent_connection_ids: Vec<usize> =
            sockets.sent.lock().iter().map(|(id, _)| *id).collect();
        assert_eq!(sent_connection_ids, vec![1, 2]);
        assert_debug_stats_match(
            session_id,
            json!({ "connectionsCreated": 2, "connectionsReused": 0 }),
        );
    }

    // Regression test for https://github.com/earendil-works/pi/issues/12269
    #[tokio::test]
    async fn keeps_sending_input_deltas_in_websocket_cached_mode_when_the_thinking_level_changes() {
        let token = mock_token("acc_test");
        let sockets = stub_web_socket(|_, _, count| {
            let response_id = format!("resp_{count}");
            let item = json!({
                "type": "message",
                "id": format!("msg_{count}"),
                "role": "assistant",
                "status": "completed",
                "content": [{ "type": "output_text", "text": "OK" }],
            });
            let mut added = item.clone();
            added["status"] = json!("in_progress");
            added["content"] = json!([]);
            Reply::Messages(vec![
                json!({ "type": "response.created", "response": { "id": response_id } }),
                json!({ "type": "response.output_item.added", "item": added }),
                json!({ "type": "response.content_part.added", "part": { "type": "output_text", "text": "" } }),
                json!({ "type": "response.output_text.delta", "delta": "OK" }),
                json!({ "type": "response.output_item.done", "item": item }),
                completed_response(
                    &response_id,
                    json!({ "input_tokens": 5, "output_tokens": 1, "total_tokens": 6 }),
                ),
            ])
        });

        let model = build_codex_model(
            "gpt-6.2-sol",
            Some(json!({ "supportsMidConvoEffort": true })),
            None,
        );
        let session_id = "session-effort-deltas";
        let mut messages: Vec<Value> = Vec::new();
        for (turn, reasoning_effort) in ["low", "high", "high"].into_iter().enumerate() {
            messages.push(
                json!({ "role": "user", "content": format!("Turn {}", turn + 1), "timestamp": turn }),
            );
            let reply = stream_codex(
                &model,
                &normalized(json!({ "messages": messages })),
                Some(codex_options(&token, |options| {
                    options.session_id = Some(session_id.to_owned());
                    options.transport = Some(Transport::WebsocketCached);
                    options.reasoning_effort = Some(reasoning_effort.to_owned());
                })),
            )
            .result()
            .await;
            messages.push(serde_json::to_value(&reply).unwrap());
        }

        let sent_bodies = sockets.sent_bodies();
        assert_eq!(
            sent_bodies
                .iter()
                .map(|body| body.get("reasoning").cloned())
                .collect::<Vec<_>>(),
            vec![Some(json!({ "effort": "low", "summary": "auto" })); 3]
        );
        assert_eq!(
            sent_bodies
                .iter()
                .map(|body| body.get("previous_response_id").cloned())
                .collect::<Vec<_>>(),
            vec![None, Some(json!("resp_1")), Some(json!("resp_2"))]
        );
        assert_eq!(
            sent_bodies
                .iter()
                .map(|body| summarize_input(Some(body)))
                .collect::<Vec<_>>(),
            vec![
                vec!["user"],
                vec!["user", "configuration_update:high"],
                vec!["user"],
            ]
        );
        assert_debug_stats_match(
            session_id,
            json!({ "fullContextRequests": 1, "deltaRequests": 2 }),
        );
    }

    #[tokio::test]
    async fn sends_only_response_input_deltas_in_websocket_cached_mode() {
        let token = mock_token("acc_test");
        let sockets = stub_web_socket(|_, _, count| {
            let response_id = format!("resp_{count}");
            let mut events =
                vec![json!({ "type": "response.created", "response": { "id": response_id } })];
            if count == 1 {
                events.extend([
                    json!({
                        "type": "response.output_item.added",
                        "item": {
                            "type": "custom_tool_call",
                            "id": "ctc_1",
                            "call_id": "call_1",
                            "name": "sample_tool",
                            "input": "",
                        },
                    }),
                    json!({ "type": "response.custom_tool_call_input.delta", "item_id": "ctc_1", "delta": "abc" }),
                    json!({ "type": "response.custom_tool_call_input.done", "item_id": "ctc_1", "input": "abc" }),
                    json!({
                        "type": "response.output_item.done",
                        "item": {
                            "type": "custom_tool_call",
                            "id": "ctc_1",
                            "call_id": "call_1",
                            "name": "sample_tool",
                            "input": "abc",
                        },
                    }),
                ]);
            }
            events.push(completed_response(&response_id, hello_usage()));
            Reply::Messages(events)
        });

        let model =
            gpt_5_1_codex_model(json!({ "compat": { "supportsOpenAIGrammarTools": true } }));
        let tools = json!([
            {
                "name": "sample_tool",
                "description": "Sample tool",
                "parameters": {
                    "type": "object",
                    "properties": { "payload": { "type": "string" } },
                    "required": ["payload"],
                },
                "constrainedSampling": { "type": "grammar", "variants": { "openai_lark": "start: /[a-z]+/" } },
            },
        ]);
        let first_messages = json!([{ "role": "user", "content": "Use the tool", "timestamp": 1 }]);
        let options = || {
            codex_options(&token, |options| {
                options.session_id = Some("session-1".to_owned());
                options.transport = Some(Transport::WebsocketCached);
            })
        };

        let first = stream_codex(
            &model,
            &normalized(json!({
                "systemPrompt": "You are a helpful assistant.",
                "messages": first_messages,
                "tools": tools,
            })),
            Some(options()),
        )
        .result()
        .await;

        let second_context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [
                first_messages[0],
                serde_json::to_value(&first).unwrap(),
                {
                    "role": "toolResult",
                    "toolCallId": "call_1|ctc_1",
                    "toolName": "sample_tool",
                    "content": [{ "type": "text", "text": "real result" }],
                    "isError": false,
                    "timestamp": 2,
                },
                { "role": "user", "content": "Now finish", "timestamp": 3 },
            ],
            "tools": tools,
        }));
        stream_codex(&model, &second_context, Some(options()))
            .result()
            .await;

        let sent_bodies = sockets.sent_bodies();
        assert_eq!(sent_bodies.len(), 2);
        let (first_body, second_body) = (&sent_bodies[0], &sent_bodies[1]);
        assert_eq!(first_body["store"], json!(false));
        assert!(first_body.get("previous_response_id").is_none());
        assert_eq!(
            first_body["input"],
            json!([
                { "role": "developer", "content": "You are a helpful assistant." },
                { "role": "user", "content": [{ "type": "input_text", "text": "Use the tool" }] },
            ])
        );
        assert_eq!(second_body["store"], json!(false));
        assert_eq!(second_body["previous_response_id"], json!("resp_1"));
        assert_eq!(
            second_body["input"],
            json!([
                { "type": "custom_tool_call_output", "call_id": "call_1", "output": "real result" },
                { "role": "user", "content": [{ "type": "input_text", "text": "Now finish" }] },
            ])
        );
        assert_debug_stats_match(
            "session-1",
            json!({
                "requests": 2,
                "connectionsCreated": 1,
                "connectionsReused": 1,
                "cachedContextRequests": 2,
                "storeTrueRequests": 0,
                "fullContextRequests": 1,
                "deltaRequests": 1,
                "lastDeltaInputItems": 2,
                "lastPreviousResponseId": "resp_1",
            }),
        );
    }

    async fn recovers_a_missing_cached_websocket_continuation_via(recovery_transport: &str) {
        let token = mock_token("acc_test");
        let session_id = format!("missing-continuation-{recovery_transport}");
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let counter = fetch_calls.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(sse_response(build_sse_payload("completed", false, None))) })
        }));
        let sse_recovery = recovery_transport == "sse";
        let sockets = stub_web_socket(move |_, _, count| {
            if count == 2 {
                return Reply::Messages(vec![
                    json!({
                        "type": "codex.rate_limits",
                        "plan_type": "plus",
                        "rate_limits": {
                            "allowed": true,
                            "limit_reached": false,
                            "primary": {
                                "used_percent": 7,
                                "window_minutes": 10080,
                                "reset_after_seconds": 556112,
                                "reset_at": 1785269351,
                            },
                            "secondary": null,
                        },
                        "code_review_rate_limits": null,
                        "additional_rate_limits": null,
                        "credits": { "has_credits": false, "unlimited": false, "balance": "0" },
                        "promo": null,
                    }),
                    json!({
                        "type": "error",
                        "status": 400,
                        "error": {
                            "code": "previous_response_not_found",
                            "message": "Previous response with id 'resp_1' not found.",
                            "param": "previous_response_id",
                        },
                    }),
                ]);
            }
            if count == 3 && sse_recovery {
                return Reply::Error;
            }

            let (response_id, message_id, text) = if count == 1 {
                ("resp_1", "msg_1", "Hello")
            } else {
                ("resp_2", "msg_2", "Recovered")
            };
            Reply::Messages(vec![
                json!({ "type": "response.created", "response": { "id": response_id } }),
                json!({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {
                        "type": "message",
                        "id": message_id,
                        "role": "assistant",
                        "status": "in_progress",
                        "content": [],
                    },
                }),
                json!({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "type": "message",
                        "id": message_id,
                        "role": "assistant",
                        "status": "completed",
                        "content": [{ "type": "output_text", "text": text }],
                    },
                }),
                completed_response(
                    response_id,
                    json!({ "input_tokens": 5, "output_tokens": 3, "total_tokens": 8 }),
                ),
            ])
        });

        let model = gpt_5_1_codex_model(json!({}));
        let first_context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": 1 }],
        }));
        let options = || {
            codex_options(&token, |options| {
                options.session_id = Some(session_id.clone());
                options.transport = Some(Transport::WebsocketCached);
            })
        };

        let first = stream_codex(&model, &first_context, Some(options()))
            .result()
            .await;
        let second_context = normalized(json!({
            "messages": continue_messages(
                &first_context,
                &first,
                json!({ "role": "user", "content": "Now finish", "timestamp": 2 }),
            ),
        }));
        let mut event_types: Vec<String> = Vec::new();
        let second_stream = stream_codex(&model, &second_context, Some(options()));
        let mut iter = second_stream.iter();
        while let Some(event) = iter.next().await {
            event_types.push(event_type(&event));
        }
        let second = second_stream.result().await;

        assert_eq!(second.stop_reason, StopReason::Stop);
        assert_eq!(
            first_text(&second).as_deref(),
            Some(if sse_recovery { "Hello" } else { "Recovered" })
        );
        assert_eq!(
            event_types.iter().filter(|event| *event == "start").count(),
            1
        );
        assert!(!event_types.contains(&"error".to_owned()));
        assert_eq!(sockets.connections(), 2);
        let sent = sockets.sent.lock().clone();
        assert_eq!(sent.len(), 3);
        assert_eq!(
            sent.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![1, 1, 2]
        );
        assert_eq!(sent[1].1["previous_response_id"], json!("resp_1"));
        assert_eq!(
            sent[1].1["input"],
            json!([{ "role": "user", "content": [{ "type": "input_text", "text": "Now finish" }] }])
        );
        assert!(sent[2].1.get("previous_response_id").is_none());
        let input = sent[2].1["input"].as_array().unwrap();
        assert_eq!(input.len(), 4);
        assert_eq!(
            input.last().unwrap(),
            &json!({ "role": "user", "content": [{ "type": "input_text", "text": "Now finish" }] })
        );
        assert_eq!(
            fetch_calls.load(Ordering::SeqCst),
            if sse_recovery { 1 } else { 0 }
        );
        let fallbacks = if sse_recovery { 1 } else { 0 };
        assert_debug_stats_match(
            &session_id,
            json!({
                "requests": 3,
                "connectionsCreated": 2,
                "connectionsReused": 1,
                "fullContextRequests": 2,
                "deltaRequests": 1,
                "websocketFailures": fallbacks,
                "sseFallbacks": fallbacks,
            }),
        );
    }

    #[tokio::test]
    async fn recovers_a_missing_cached_websocket_continuation_via_websocket() {
        recovers_a_missing_cached_websocket_continuation_via("websocket").await;
    }

    #[tokio::test]
    async fn recovers_a_missing_cached_websocket_continuation_via_sse() {
        recovers_a_missing_cached_websocket_continuation_via("sse").await;
    }

    /// `uses %s for SSE retries`: the delay between the 429 and the retried request, measured on tokio's paused clock
    /// where upstream spies on `setTimeout`.
    async fn uses_retry_headers_for_sse_retries(
        make_headers: impl Fn() -> Vec<(&'static str, String)> + Send + Sync + 'static,
        expected_delay: u64,
    ) {
        let _clock = FakeSystemTime::new("2026-05-13T00:00:00Z");
        let token = mock_token("acc_test");
        let requests: Arc<Mutex<Vec<tokio::time::Instant>>> = Arc::default();
        let codex_requests = requests.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |request| {
            let url = request.url().to_string();
            if url != CODEX_RESPONSES_URL {
                return Box::pin(async move { Err(format!("Unexpected URL: {url}").into()) });
            }

            let answer = {
                let mut requests = codex_requests.lock();
                requests.push(tokio::time::Instant::now());
                if requests.len() == 1 {
                    let headers = make_headers();
                    let headers: Vec<(&str, &str)> = headers
                        .iter()
                        .map(|(name, value)| (*name, value.as_str()))
                        .collect();
                    response(
                        429,
                        &headers,
                        pi_js::stringify(
                            &json!({ "error": { "code": "rate_limit_exceeded", "message": "rate limited" } }),
                        ),
                    )
                } else {
                    sse_response(build_sse_payload("completed", false, None))
                }
            };
            Box::pin(async move { Ok(answer) })
        }));

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": pi_js::globals::date_now() }],
        }));

        let result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.max_retries = Some(1.0);
            })),
        )
        .result()
        .await;

        let requests = requests.lock().clone();
        assert_eq!(
            (requests[1] - requests[0]).as_millis(),
            u128::from(expected_delay)
        );
        assert_eq!(first_text(&result).as_deref(), Some("Hello"));
        assert_eq!(requests.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn uses_retry_after_ms_for_sse_retries() {
        uses_retry_headers_for_sse_retries(
            || {
                vec![
                    ("content-type", "application/json".to_owned()),
                    ("retry-after-ms", "1500".to_owned()),
                ]
            },
            1500,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn uses_retry_after_seconds_for_sse_retries() {
        uses_retry_headers_for_sse_retries(
            || {
                vec![
                    ("content-type", "application/json".to_owned()),
                    ("retry-after", "60".to_owned()),
                ]
            },
            60_000,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn uses_retry_after_http_date_for_sse_retries() {
        uses_retry_headers_for_sse_retries(
            || {
                vec![
                    ("content-type", "application/json".to_owned()),
                    (
                        "retry-after",
                        to_utc_string(pi_js::globals::date_now() + 45_000.0),
                    ),
                ]
            },
            45_000,
        )
        .await;
    }

    async fn fails_immediately_when_a_retry_delay_exceeds_the_limit(status: u16) {
        let token = mock_token("acc_test");
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let counter = fetch_calls.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(response(
                    status,
                    &[("content-type", "application/json"), ("retry-after", "2")],
                    pi_js::stringify(
                        &json!({ "error": { "code": "temporarily_unavailable", "message": "retry later" } }),
                    ),
                ))
            })
        }));

        let model = gpt_5_1_codex_model(json!({}));
        let context = say_hello_context();

        let result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.max_retries = Some(3.0);
                options.max_retry_delay_ms = Some(1000.0);
            })),
        )
        .result()
        .await;

        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(
            result.error_message.as_deref(),
            Some("Server requested 2s retry delay (max: 1s)")
        );
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fails_immediately_when_a_429_retry_delay_exceeds_the_limit() {
        fails_immediately_when_a_retry_delay_exceeds_the_limit(429).await;
    }

    #[tokio::test]
    async fn fails_immediately_when_a_503_retry_delay_exceeds_the_limit() {
        fails_immediately_when_a_retry_delay_exceeds_the_limit(503).await;
    }

    #[tokio::test]
    async fn zstd_compresses_sse_request_bodies() {
        let token = mock_token("acc_test");
        // The `content-encoding` header and the body bytes of the last request.
        type CapturedRequest = (Option<String>, Option<Vec<u8>>);
        let captured: Arc<Mutex<CapturedRequest>> = Arc::default();
        let slot = captured.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |request| {
            let url = request.url().to_string();
            if url != CODEX_RESPONSES_URL {
                return Box::pin(async move { Err(format!("Unexpected URL: {url}").into()) });
            }
            *slot.lock() = (
                request
                    .headers()
                    .get("content-encoding")
                    .map(|value| value.to_str().unwrap().to_owned()),
                request
                    .body()
                    .and_then(reqwest::Body::as_bytes)
                    .map(<[u8]>::to_vec),
            );
            Box::pin(async { Ok(sse_response(build_sse_payload("completed", false, None))) })
        }));

        let model = gpt_5_1_codex_model(json!({}));

        let large_text = "compress me ".repeat(400);
        stream_codex(
            &model,
            &normalized(json!({
                "systemPrompt": "You are a helpful assistant.",
                "messages": [{ "role": "user", "content": large_text, "timestamp": 1 }],
            })),
            Some(sse_options(&token, |_| {})),
        )
        .result()
        .await;

        let (encoding, body) = std::mem::take(&mut *captured.lock());
        assert_eq!(encoding.as_deref(), Some("zstd"));
        // A Rust request body is always bytes: `toBeInstanceOf(Uint8Array)` is that it decodes as zstd.
        let decoded: Value =
            serde_json::from_slice(&zstd::stream::decode_all(body.unwrap().as_slice()).unwrap())
                .unwrap();
        assert_eq!(decoded["input"][1]["content"][0]["text"], json!(large_text));

        stream_codex(
            &model,
            &normalized(json!({
                "systemPrompt": "You are a helpful assistant.",
                "messages": [{ "role": "user", "content": "hi", "timestamp": 1 }],
            })),
            Some(sse_options(&token, |_| {})),
        )
        .result()
        .await;

        let (encoding, body) = std::mem::take(&mut *captured.lock());
        assert_eq!(encoding.as_deref(), Some("zstd"));
        assert!(zstd::stream::decode_all(body.unwrap().as_slice()).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn uses_exponential_backoff_across_repeated_sse_retries_without_retry_headers() {
        let _clock = FakeSystemTime::new("2026-05-13T00:00:00Z");
        let token = mock_token("acc_test");
        let requests: Arc<Mutex<Vec<tokio::time::Instant>>> = Arc::default();
        let codex_requests = requests.clone();
        let _fetch = stub_global_fetch(fetch_fn(move |request| {
            let url = request.url().to_string();
            if url != CODEX_RESPONSES_URL {
                return Box::pin(async move { Err(format!("Unexpected URL: {url}").into()) });
            }

            let answer = {
                let mut requests = codex_requests.lock();
                requests.push(tokio::time::Instant::now());
                if requests.len() <= 3 {
                    response(
                        429,
                        &[("content-type", "application/json")],
                        pi_js::stringify(
                            &json!({ "error": { "code": "rate_limit_exceeded", "message": "rate limited" } }),
                        ),
                    )
                } else {
                    sse_response(build_sse_payload("completed", false, None))
                }
            };
            Box::pin(async move { Ok(answer) })
        }));

        let model = gpt_5_1_codex_model(json!({}));
        let context = normalized(json!({
            "systemPrompt": "You are a helpful assistant.",
            "messages": [{ "role": "user", "content": "Say hello", "timestamp": pi_js::globals::date_now() }],
        }));

        let result = stream_codex(
            &model,
            &context,
            Some(sse_options(&token, |options| {
                options.max_retries = Some(3.0);
            })),
        )
        .result()
        .await;

        // The delays between the requests, as upstream reads them from the `setTimeout` spy.
        let requests = requests.lock().clone();
        let retry_timeout_delays: Vec<u128> = requests
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).as_millis())
            .collect();
        assert_eq!(retry_timeout_delays, vec![1000, 2000, 4000]);
        assert_eq!(first_text(&result).as_deref(), Some("Hello"));
        assert_eq!(requests.len(), 4);
    }
}
