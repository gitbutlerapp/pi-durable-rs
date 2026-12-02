//! Port of packages/mcp/test/streamable-http.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The test server reads each request's body before the handler runs; handlers get it as text.
//! - `ReadableStream`s are `ByteStream`s. Cancelling one is dropping it before it ended.
//! - `vi.spyOn(Buffer, "byteLength")` has no counterpart: the linear time case checks the event and a time bound.
//! - "calls fetch without a receiver": the receiver of a call has no Rust meaning. The case checks that the
//!   transport and the auth context call the given fetch, and that a transport without one connects too.
//! - `vi.waitFor` is `wait_for`, which polls every 10 milliseconds for up to 5 seconds.

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use hyper::header::HeaderMap;
use hyper::{Request, Response};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::helpers::{HttpBody, close_servers, full_body, listen, read_body};

#[derive(Clone, Debug)]
pub struct RecordedRequest {
    pub method: String,
    pub headers: HeaderMap,
    pub message: Option<Value>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .get(name)
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
    }

    fn message_method(&self) -> Option<String> {
        self.message
            .as_ref()
            .and_then(|message| message["method"].as_str())
            .map(str::to_string)
    }
}

pub type Requests = Arc<Mutex<Vec<RecordedRequest>>>;

/// A request the test server got, with its body read.
#[derive(Clone, Debug)]
pub struct Req {
    pub method: String,
    pub headers: HeaderMap,
    pub body: String,
}

impl Req {
    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .get(name)
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body).expect("request body is JSON")
    }
}

type TestHandler =
    Arc<dyn Fn(Req, Requests) -> BoxFuture<'static, Response<HttpBody>> + Send + Sync>;

fn handler<F, Fut>(f: F) -> TestHandler
where
    F: Fn(Req, Requests) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response<HttpBody>> + Send + 'static,
{
    Arc::new(move |req, requests| Box::pin(f(req, requests)))
}

async fn start_server(handler: TestHandler) -> (String, Requests) {
    let requests: Requests = Arc::default();
    let recorded = requests.clone();
    let origin = listen(Arc::new(
        move |mut request: Request<hyper::body::Incoming>, _origin| {
            let handler = handler.clone();
            let requests = recorded.clone();
            Box::pin(async move {
                let body = read_body(&mut request).await;
                let req = Req {
                    method: request.method().as_str().to_string(),
                    headers: request.headers().clone(),
                    body,
                };
                Ok(handler(req, requests).await)
            })
        },
    ))
    .await;
    (format!("{origin}/mcp"), requests)
}

fn respond(status: u16, headers: &[(&str, &str)], body: impl Into<Bytes>) -> Response<HttpBody> {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(full_body(body.into())).unwrap()
}

/// The open body of a streamed response: `response.write`, `response.end` and `response.on("close")`.
pub struct BodyWriter {
    sender: mpsc::UnboundedSender<Bytes>,
}

impl BodyWriter {
    fn write(&self, text: impl Into<String>) {
        let _ = self.sender.send(Bytes::from(text.into()));
    }

    /// Resolves once the client closed the connection.
    fn closed(&self) -> impl Future<Output = ()> + Send + 'static {
        let sender = self.sender.clone();
        async move { sender.closed().await }
    }
}

fn stream_response(status: u16, headers: &[(&str, &str)]) -> (Response<HttpBody>, BodyWriter) {
    let (sender, receiver) = mpsc::unbounded_channel::<Bytes>();
    let stream = futures::stream::unfold(receiver, |mut receiver| async move {
        let bytes = receiver.recv().await?;
        Some((Ok::<_, Infallible>(Frame::data(bytes)), receiver))
    });
    let body = StreamBody::new(stream)
        .map_err(|never: Infallible| match never {})
        .boxed();
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    (builder.body(body).unwrap(), BodyWriter { sender })
}

fn sse(status: u16, text: impl Into<String>) -> Response<HttpBody> {
    respond(
        status,
        &[("content-type", "text/event-stream")],
        text.into(),
    )
}

async fn protocol_handler(
    req: &Req,
    requests: &Requests,
    body: Option<Value>,
) -> Response<HttpBody> {
    if req.method == "GET" {
        requests.lock().push(RecordedRequest {
            method: "GET".to_string(),
            headers: req.headers.clone(),
            message: None,
        });
        return respond(405, &[], "");
    }
    if req.method == "DELETE" {
        requests.lock().push(RecordedRequest {
            method: "DELETE".to_string(),
            headers: req.headers.clone(),
            message: None,
        });
        return respond(200, &[], "");
    }
    let message = body.unwrap_or_else(|| req.json());
    requests.lock().push(RecordedRequest {
        method: req.method.clone(),
        headers: req.headers.clone(),
        message: Some(message.clone()),
    });
    if !message
        .as_object()
        .is_some_and(|message| message.contains_key("id"))
    {
        return respond(202, &[], "");
    }
    if message["method"] == "initialize" {
        return respond(
            200,
            &[
                ("content-type", "application/json"),
                ("mcp-session-id", "session-1"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": message["id"],
                "result": {
                    "protocolVersion": pi_mcp::protocol::types::LATEST_PROTOCOL_VERSION,
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "http-fixture", "version": "1.0.0" },
                },
            })
            .to_string(),
        );
    }
    if message["method"] == "tools/list" {
        return respond(
            200,
            &[("content-type", "application/json")],
            json!({
                "jsonrpc": "2.0",
                "id": message["id"],
                "result": { "tools": [{ "name": "echo", "inputSchema": { "type": "object" } }] },
            })
            .to_string(),
        );
    }
    sse(
        200,
        format!(
            "id: tool-result\ndata: {}\n\n",
            json!({ "jsonrpc": "2.0", "id": message["id"], "result": { "content": [{ "type": "text", "text": "hello" }] } })
        ),
    )
}

/// A server that only speaks MCP 2026-07-28, answering like SDK servers without legacy support:
/// `initialize` gets a 400 with an `UnsupportedProtocolVersionError`.
async fn stateless_handler(
    req: &Req,
    requests: &Requests,
    body: Option<Value>,
) -> Response<HttpBody> {
    if req.method != "POST" {
        requests.lock().push(RecordedRequest {
            method: req.method.clone(),
            headers: req.headers.clone(),
            message: None,
        });
        return respond(405, &[], "");
    }
    let message = body.unwrap_or_else(|| req.json());
    requests.lock().push(RecordedRequest {
        method: "POST".to_string(),
        headers: req.headers.clone(),
        message: Some(message.clone()),
    });
    let reply = |status: u16, payload: Value| {
        // A session header the client must not send back.
        let mut body =
            json!({ "jsonrpc": "2.0", "id": message.get("id").cloned().unwrap_or(Value::Null) });
        for (key, value) in payload.as_object().unwrap() {
            body[key] = value.clone();
        }
        respond(
            status,
            &[
                ("content-type", "application/json"),
                ("mcp-session-id", "ignored"),
            ],
            body.to_string(),
        )
    };
    match message["method"].as_str() {
        Some("initialize") => reply(
            400,
            json!({ "error": { "code": -32022, "message": "Unsupported protocol version", "data": { "supported": ["2026-07-28"] } } }),
        ),
        Some("server/discover") => reply(
            200,
            json!({ "result": { "supportedVersions": ["2026-07-28"], "capabilities": { "tools": {} } } }),
        ),
        Some("tools/list") => reply(
            200,
            json!({
                "result": {
                    "tools": [{
                        "name": "deploy",
                        "inputSchema": {
                            "type": "object",
                            "properties": { "region": { "type": "string", "x-mcp-header": "Region" } },
                        },
                    }],
                },
            }),
        ),
        Some("resources/read") => reply(
            404,
            json!({ "error": { "code": -32602, "message": "Unknown resource" } }),
        ),
        _ => sse(
            200,
            format!(
                "id: 1\ndata: {}\n\n",
                json!({ "jsonrpc": "2.0", "id": message["id"], "result": { "content": [{ "type": "text", "text": "done" }] } })
            ),
        ),
    }
}

async fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "condition not met in time");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn client() -> pi_mcp::client::McpClient {
    pi_mcp::client::McpClient::new(pi_mcp::client::McpClientOptions::new("http-test", "1.0.0"))
}

fn transport(
    options: pi_mcp::transports::streamable_http::StreamableHttpTransportOptions,
) -> Arc<pi_mcp::transports::streamable_http::StreamableHttpTransport> {
    Arc::new(pi_mcp::transports::streamable_http::StreamableHttpTransport::new(options).unwrap())
}

/// A stream of `chunks` that then ends.
fn chunk_stream(chunks: Vec<Vec<u8>>) -> pi_mcp::transports::streamable_http::ByteStream {
    futures::stream::iter(chunks.into_iter().map(|chunk| Ok(Bytes::from(chunk)))).boxed()
}

/// Sets its flag when dropped: a stream that owns one was cancelled once it is dropped before its end.
struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

mod consumessestream {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use futures::StreamExt;
    use pi_mcp::transports::streamable_http::{ConsumeSseOptions, SseEvent, consume_sse_stream};
    use pretty_assertions::assert_eq;

    use super::{DropFlag, chunk_stream};

    fn event(id: Option<&str>, data: &str) -> SseEvent {
        SseEvent {
            event: None,
            data: data.to_string(),
            id: id.map(str::to_string),
        }
    }

    async fn parse(chunks: Vec<Vec<u8>>) -> Vec<SseEvent> {
        let mut events = Vec::new();
        consume_sse_stream(
            chunk_stream(chunks),
            ConsumeSseOptions::new(|event| events.push(event)),
        )
        .await
        .unwrap();
        events
    }

    #[tokio::test]
    async fn parses_chunked_crlf_events_comments_ids_and_multiline_data() {
        let chunks = [
            ": keepalive\r\nid: 7\r\ndata: {\"one\":\r\n",
            "data: 1}\r\n\r\n",
        ];
        let events = parse(
            chunks
                .iter()
                .map(|chunk| chunk.as_bytes().to_vec())
                .collect(),
        )
        .await;
        assert_eq!(events, vec![event(Some("7"), "{\"one\":\n1}")]);
    }

    #[tokio::test]
    async fn recognizes_cr_lf_and_crlf_line_endings_including_crlf_split_across_chunks() {
        let expected = vec![event(Some("1"), "a\nb"), event(None, "c")];
        for separator in ["\n", "\r\n", "\r"] {
            let text = ["id: 1", "data: a", "data: b", "", "data: c", "", ""].join(separator);
            assert_eq!(parse(vec![text.as_bytes().to_vec()]).await, expected);
            // One character per chunk splits every CRLF between chunks.
            let chars = text
                .chars()
                .map(|char| char.to_string().into_bytes())
                .collect();
            assert_eq!(parse(chars).await, expected);
        }
        assert_eq!(
            parse(vec![
                b"id: 1\rdata: a\r\ndata: b\n\r".to_vec(),
                b"\ndata: c\r\r".to_vec()
            ])
            .await,
            expected
        );
    }

    // Regression test for #12224: a large event split across many chunks is measured and scanned once.
    #[tokio::test]
    async fn reads_a_large_event_split_across_many_chunks_in_linear_time() {
        let text = format!("data: {}\n\n", "x".repeat(1024 * 1024));
        let chunks = text.as_bytes().chunks(4096).map(<[u8]>::to_vec).collect();
        let started = Instant::now();
        let events = parse(chunks).await;
        assert_eq!(events, vec![event(None, &"x".repeat(1024 * 1024))]);
        // Scanning the pending line again for each chunk would take far longer than this.
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn dispatches_cr_terminated_events_while_the_stream_stays_open() {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
        let stream = futures::stream::unfold(receiver, |mut receiver| async move {
            let bytes = receiver.recv().await?;
            Some((Ok(bytes), receiver))
        })
        .boxed();
        let (resolve, received) = tokio::sync::oneshot::channel::<SseEvent>();
        let mut resolve = Some(resolve);
        tokio::spawn(async move {
            let _ = consume_sse_stream(
                stream,
                ConsumeSseOptions::new(move |event| {
                    if let Some(resolve) = resolve.take() {
                        let _ = resolve.send(event);
                    }
                }),
            )
            .await;
        });
        sender.send(Bytes::from_static(b"data: first\r\r")).unwrap();
        assert_eq!(received.await.unwrap(), event(None, "first"));
        drop(sender);
    }

    #[tokio::test]
    async fn rejects_events_whose_data_lines_exceed_the_limit_without_a_blank_line() {
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        let stream = futures::stream::poll_fn(move |_| {
            // Never sends a blank line, so the event is never dispatched.
            if counter.fetch_add(1, Ordering::SeqCst) > 1000 {
                std::task::Poll::Ready(None)
            } else {
                std::task::Poll::Ready(Some(Ok(Bytes::from_static(b"data: xxxxxxxxxxxxxxxx\n"))))
            }
        })
        .boxed();
        let mut options = ConsumeSseOptions::new(|_| {});
        options.max_event_bytes = Some(256);
        let error = consume_sse_stream(stream, options).await.unwrap_err();
        assert_eq!(error.to_string(), "MCP SSE event exceeds 256 bytes");
        assert!(sent.load(Ordering::SeqCst) < 100);
    }

    #[tokio::test]
    async fn rejects_a_line_that_exceeds_the_limit_before_its_line_ending_arrives() {
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        let stream = futures::stream::poll_fn(move |_| {
            // One data line that never ends.
            let count = counter.fetch_add(1, Ordering::SeqCst) + 1;
            if count > 1001 {
                std::task::Poll::Ready(None)
            } else if count == 1 {
                std::task::Poll::Ready(Some(Ok(Bytes::from_static(b"data: "))))
            } else {
                std::task::Poll::Ready(Some(Ok(Bytes::from_static(b"xxxxxxxxxxxxxxxx"))))
            }
        })
        .boxed();
        let mut options = ConsumeSseOptions::new(|_| {});
        options.max_event_bytes = Some(256);
        let error = consume_sse_stream(stream, options).await.unwrap_err();
        assert_eq!(error.to_string(), "MCP SSE event exceeds 256 bytes");
        assert!(sent.load(Ordering::SeqCst) < 100);
    }

    // Regression test for #11729: a failed stream must be cancelled, not left open.
    #[tokio::test]
    async fn cancels_the_stream_when_an_event_exceeds_the_limit() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(cancelled.clone());
        // The server keeps the response open after the oversized event.
        let stream =
            futures::stream::iter([Ok(Bytes::from(format!("data: {}\n\n", "x".repeat(512))))])
                .chain(futures::stream::pending())
                .map(move |chunk| {
                    let _ = &flag;
                    chunk
                })
                .boxed();
        let mut options = ConsumeSseOptions::new(|_| {});
        options.max_event_bytes = Some(128);
        let error = consume_sse_stream(stream, options).await.unwrap_err();
        assert_eq!(error.to_string(), "MCP SSE event exceeds 128 bytes");
        assert!(cancelled.load(Ordering::SeqCst));
    }
}

mod streamablehttptransport {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use futures::StreamExt;
    use parking_lot::Mutex;
    use pi_js::AbortController;
    use pi_mcp::auth_provider::{AuthProvider, McpFetch};
    use pi_mcp::protocol::jsonrpc::{JsonRpcId, JsonRpcMessage, JsonRpcRequest, JsonRpcVersion};
    use pi_mcp::protocol::types::LATEST_PROTOCOL_VERSION;
    use pi_mcp::transports::streamable_http::{
        McpHttpErrorKind, StreamableHttpReconnectOptions, StreamableHttpTransportOptions,
    };
    use pi_mcp::transports::transport::{McpTransport, McpTransportError, McpTransportSendOptions};
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};

    use super::{
        DropFlag, Req, Requests, client, close_servers, handler, protocol_handler, respond, sse,
        start_server, stream_response, transport,
    };
    use pi_mcp::client::McpRequestOptions;
    use pi_mcp::protocol::content::CallToolResult;

    fn options(url: &str) -> StreamableHttpTransportOptions {
        StreamableHttpTransportOptions::new(url)
    }

    fn no_get(url: &str) -> StreamableHttpTransportOptions {
        StreamableHttpTransportOptions {
            open_get_stream: Some(false),
            ..StreamableHttpTransportOptions::new(url)
        }
    }

    fn hello() -> CallToolResult {
        serde_json::from_value(json!({ "content": [{ "type": "text", "text": "hello" }] })).unwrap()
    }

    fn tools_list_request() -> JsonRpcMessage {
        JsonRpcMessage::Request(JsonRpcRequest {
            jsonrpc: JsonRpcVersion::V2,
            id: JsonRpcId::from(1),
            method: "tools/list".to_string(),
            params: None,
        })
    }

    /// `new Response(body, init)` from a fake fetch.
    fn fake_response(
        status: u16,
        content_type: Option<&str>,
        body: reqwest::Body,
    ) -> reqwest::Response {
        let mut builder = http::Response::builder().status(status);
        if let Some(content_type) = content_type {
            builder = builder.header("content-type", content_type);
        }
        reqwest::Response::from(builder.body(body).unwrap())
    }

    fn token_provider(token: Arc<Mutex<String>>) -> pi_mcp::auth_provider::AuthTokenFn {
        Arc::new(move || {
            let token = token.lock().clone();
            Box::pin(async move { Ok(Some(token)) })
        })
    }

    #[tokio::test]
    async fn handles_json_and_sse_responses_with_session_and_protocol_headers() {
        let (url, requests) = start_server(handler(|req: Req, requests: Requests| async move {
            protocol_handler(&req, &requests, None).await
        }))
        .await;
        let transport = transport(options(&url));
        let client = client();
        client.connect(transport.clone()).await.unwrap();
        assert_eq!(transport.session_id().as_deref(), Some("session-1"));
        assert_eq!(
            serde_json::to_value(
                client
                    .list_tools(McpRequestOptions::default())
                    .await
                    .unwrap()
            )
            .unwrap(),
            json!([{ "name": "echo", "inputSchema": { "type": "object" } }])
        );
        assert_eq!(
            client
                .call_tool(
                    "echo",
                    json!({ "text": "hello" }).as_object().cloned(),
                    McpRequestOptions::default()
                )
                .await
                .unwrap(),
            hello()
        );
        client.close().await;

        let requests = requests.lock().clone();
        let list_request = requests
            .iter()
            .find(|entry| entry.message_method().as_deref() == Some("tools/list"))
            .unwrap();
        assert_eq!(
            list_request.header("mcp-session-id").as_deref(),
            Some("session-1")
        );
        assert_eq!(
            list_request.header("mcp-protocol-version").as_deref(),
            Some(LATEST_PROTOCOL_VERSION)
        );
        assert!(requests.iter().any(|entry| entry.method == "GET"));
        assert!(requests.iter().any(|entry| entry.method == "DELETE"));
        close_servers().await;
    }

    #[tokio::test]
    async fn classifies_authentication_failures() {
        let (url, _) = start_server(handler(|_req: Req, _requests: Requests| async move {
            respond(
                401,
                &[(
                    "www-authenticate",
                    "Bearer resource_metadata=\"https://example.com/meta\"",
                )],
                "login required",
            )
        }))
        .await;
        let client = client();
        let error = client.connect(transport(options(&url))).await.unwrap_err();
        let McpTransportError::Http(error) = &error else {
            panic!("expected McpAuthRequiredError, got {error:?}");
        };
        assert_eq!(error.name(), "McpAuthRequiredError");
        assert_eq!(error.status, 401);
        assert_eq!(error.body, "login required");
        assert_eq!(
            error.www_authenticate(),
            Some("Bearer resource_metadata=\"https://example.com/meta\"")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn fails_only_the_request_whose_sse_stream_breaks() {
        let slow_gate = Arc::new(tokio::sync::Notify::new());
        let gate = slow_gate.clone();
        let (url, _) = start_server(handler(move |req: Req, requests: Requests| {
            let gate = gate.clone();
            async move {
                if req.method != "POST" {
                    return protocol_handler(&req, &requests, None).await;
                }
                let message = req.json();
                let name = message["params"]["name"].as_str().map(str::to_string);
                if name.as_deref() == Some("broken") {
                    return sse(200, "data: not json\n\n");
                }
                if name.as_deref() == Some("slow") {
                    gate.notified().await;
                }
                protocol_handler(&req, &requests, Some(message)).await
            }
        }))
        .await;
        let client = Arc::new(client());
        let errors = Arc::new(Mutex::new(Vec::new()));
        let recorded = errors.clone();
        let _ = client.on_error(Arc::new(move |error| recorded.lock().push(error)));
        client.connect(transport(no_get(&url))).await.unwrap();

        let slow_client = client.clone();
        let slow = tokio::spawn(async move {
            slow_client
                .call_tool("slow", None, McpRequestOptions::default())
                .await
        });
        let error = client
            .call_tool("broken", None, McpRequestOptions::default())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("MCP response stream failed"),
            "{error}"
        );
        slow_gate.notify_one();
        assert_eq!(slow.await.unwrap().unwrap(), hello());
        assert_eq!(errors.lock().len(), 1);
        client.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn opens_the_get_stream_after_initialization_and_sends_last_event_id_only_when_resuming()
    {
        let order = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen = order.clone();
        let (url, requests) = start_server(handler(move |req: Req, requests: Requests| {
            let order = seen.clone();
            async move {
                if req.method == "POST" {
                    let message = req.json();
                    order.lock().push(
                        message["method"]
                            .as_str()
                            .unwrap_or("undefined")
                            .to_string(),
                    );
                    return protocol_handler(&req, &requests, Some(message)).await;
                }
                order.lock().push(req.method.clone());
                protocol_handler(&req, &requests, None).await
            }
        }))
        .await;
        let client = client();
        client.connect(transport(options(&url))).await.unwrap();
        client
            .call_tool("echo", None, McpRequestOptions::default())
            .await
            .unwrap();
        client
            .list_tools(McpRequestOptions::default())
            .await
            .unwrap();
        client.close().await;
        let order = order.lock().clone();
        let index = |name: &str| order.iter().position(|entry| entry == name);
        assert!(index("GET").is_some_and(|get| Some(get) > index("notifications/initialized")));
        assert!(
            requests
                .lock()
                .iter()
                .all(|entry| entry.header("last-event-id").is_none())
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn resumes_a_response_stream_the_server_closed_before_answering() {
        let resume_headers = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen = resume_headers.clone();
        let (url, _) = start_server(handler(move |req: Req, requests: Requests| {
            let resume_headers = seen.clone();
            async move {
                if req.method == "GET"
                    && let Some(last_event_id) = req.header("last-event-id").filter(|id| !id.is_empty())
                {
                    resume_headers.lock().push(last_event_id);
                    return sse(
                        200,
                        format!(
                            "id: 2\ndata: {}\n\n",
                            json!({ "jsonrpc": "2.0", "id": 2, "result": { "content": [{ "type": "text", "text": "resumed" }] } })
                        ),
                    );
                }
                if req.method != "POST" {
                    return protocol_handler(&req, &requests, None).await;
                }
                let message = req.json();
                if message["method"] != "tools/call" {
                    return protocol_handler(&req, &requests, Some(message)).await;
                }
                // Priming event (ID, no data) and a retry hint, then the server drops the stream.
                sse(200, "id: 1\nretry: 5\ndata:\n\n")
            }
        }))
        .await;
        let client = client();
        let errors = Arc::new(Mutex::new(Vec::new()));
        let recorded = errors.clone();
        let _ = client.on_error(Arc::new(move |error| {
            recorded.lock().push(error.to_string())
        }));
        client.connect(transport(no_get(&url))).await.unwrap();
        assert_eq!(
            client
                .call_tool("echo", None, McpRequestOptions::default())
                .await
                .unwrap(),
            serde_json::from_value::<CallToolResult>(
                json!({ "content": [{ "type": "text", "text": "resumed" }] })
            )
            .unwrap()
        );
        assert_eq!(*resume_headers.lock(), vec!["1".to_string()]);
        assert_eq!(*errors.lock(), Vec::<String>::new());
        client.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn matches_a_streamed_response_that_echoes_the_request_id_as_a_string() {
        let (url, requests) = start_server(handler(|req: Req, requests: Requests| async move {
            if req.method != "POST" {
                return protocol_handler(&req, &requests, None).await;
            }
            let message = req.json();
            if message["method"] != "tools/call" {
                return protocol_handler(&req, &requests, Some(message)).await;
            }
            let id = pi_js::number_to_string(message["id"].as_f64().unwrap());
            sse(
                200,
                format!(
                    "id: e1\nretry: 5\ndata: {}\n\n",
                    json!({ "jsonrpc": "2.0", "id": id, "result": { "content": [{ "type": "text", "text": "hello" }] } })
                ),
            )
        }))
        .await;
        let client = client();
        let errors = Arc::new(Mutex::new(Vec::new()));
        let recorded = errors.clone();
        let _ = client.on_error(Arc::new(move |error| {
            recorded.lock().push(error.to_string())
        }));
        client.connect(transport(no_get(&url))).await.unwrap();
        assert_eq!(
            client
                .call_tool(
                    "echo",
                    json!({}).as_object().cloned(),
                    McpRequestOptions {
                        timeout_ms: Some(2_000.0),
                        ..McpRequestOptions::default()
                    }
                )
                .await
                .unwrap(),
            hello()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*errors.lock(), Vec::<String>::new());
        assert!(!requests.lock().iter().any(|entry| entry.method == "GET"));
        client.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn fails_a_request_whose_response_stream_ends_without_an_answer() {
        let (url, _) = start_server(handler(|req: Req, requests: Requests| async move {
            if req.method != "POST" {
                return protocol_handler(&req, &requests, None).await;
            }
            let message = req.json();
            if message["method"] != "tools/call" {
                return protocol_handler(&req, &requests, Some(message)).await;
            }
            sse(200, ": nothing here\n\n")
        }))
        .await;
        let client = client();
        client.connect(transport(no_get(&url))).await.unwrap();
        let error = client
            .call_tool(
                "echo",
                json!({}).as_object().cloned(),
                McpRequestOptions {
                    timeout_ms: Some(5_000.0),
                    ..McpRequestOptions::default()
                },
            )
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("MCP response stream failed: stream ended without a response"),
            "{error}"
        );
        client.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn reconnects_the_get_stream_after_it_drops() {
        let gets = Arc::new(AtomicUsize::new(0));
        let last_event_ids = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let open_streams = Arc::new(Mutex::new(Vec::new()));
        let (counter, seen, streams) = (gets.clone(), last_event_ids.clone(), open_streams.clone());
        let (url, _) = start_server(handler(move |req: Req, requests: Requests| {
            let (gets, last_event_ids, open_streams) =
                (counter.clone(), seen.clone(), streams.clone());
            async move {
                if req.method != "GET" {
                    return protocol_handler(&req, &requests, None).await;
                }
                let gets = gets.fetch_add(1, Ordering::SeqCst) + 1;
                last_event_ids.lock().push(req.header("last-event-id"));
                let notification =
                    json!({ "jsonrpc": "2.0", "method": "notifications/tools/list_changed" });
                if gets == 1 {
                    return sse(200, format!("id: g1\ndata: {notification}\n\n"));
                }
                let (response, writer) =
                    stream_response(200, &[("content-type", "text/event-stream")]);
                writer.write(format!("id: g2\ndata: {notification}\n\n"));
                open_streams.lock().push(writer);
                response
            }
        }))
        .await;
        let client = client();
        let changes = Arc::new(AtomicUsize::new(0));
        let (second_change, second) = tokio::sync::oneshot::channel::<()>();
        let second_change = Mutex::new(Some(second_change));
        let counter = changes.clone();
        let _ = client.on_notification(
            "notifications/tools/list_changed",
            Arc::new(move |_| {
                if counter.fetch_add(1, Ordering::SeqCst) + 1 == 2
                    && let Some(resolve) = second_change.lock().take()
                {
                    let _ = resolve.send(());
                }
            }),
        );
        client
            .connect(transport(StreamableHttpTransportOptions {
                reconnect: Some(StreamableHttpReconnectOptions {
                    initial_delay_ms: Some(1.0),
                    ..StreamableHttpReconnectOptions::default()
                }),
                ..options(&url)
            }))
            .await
            .unwrap();
        second.await.unwrap();
        assert_eq!(*last_event_ids.lock(), vec![None, Some("g1".to_string())]);
        client.close().await;
        close_servers().await;
    }

    #[tokio::test]
    async fn rejects_a_request_the_server_accepts_without_a_response() {
        let (url, _) = start_server(handler(|req: Req, requests: Requests| async move {
            if req.method != "POST" {
                return protocol_handler(&req, &requests, None).await;
            }
            let message = req.json();
            if message["method"] != "tools/call" {
                return protocol_handler(&req, &requests, Some(message)).await;
            }
            respond(202, &[], "")
        }))
        .await;
        let client = client();
        client.connect(transport(no_get(&url))).await.unwrap();
        let error = client
            .call_tool("echo", None, McpRequestOptions::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("without a response"), "{error}");
        client.close().await;
        close_servers().await;
    }

    // #11335
    #[tokio::test]
    async fn applies_maxmessagebytes_to_json_responses() {
        async fn send(description_bytes: usize) -> Result<Vec<JsonRpcMessage>, McpTransportError> {
            let body = json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": { "tools": [{ "name": "echo", "description": "x".repeat(description_bytes), "inputSchema": {} }] },
            })
            .to_string();
            let fetch: McpFetch = Arc::new(move |_request| {
                let body = body.clone();
                Box::pin(async move {
                    Ok(fake_response(
                        200,
                        Some("application/json"),
                        reqwest::Body::from(body),
                    ))
                })
            });
            let transport = transport(StreamableHttpTransportOptions {
                max_message_bytes: Some(512),
                open_get_stream: Some(false),
                fetch: Some(fetch),
                ..options("http://127.0.0.1/mcp")
            });
            let messages = Arc::new(Mutex::new(Vec::new()));
            let recorded = messages.clone();
            let _ = transport.on_message(Arc::new(move |message| recorded.lock().push(message)));
            transport.start().await?;
            let result = transport
                .send(&tools_list_request(), McpTransportSendOptions::default())
                .await;
            transport.close().await;
            result?;
            Ok(messages.lock().clone())
        }

        assert_eq!(send(32).await.unwrap().len(), 1);
        assert_eq!(
            send(2048).await.unwrap_err().to_string(),
            "MCP JSON response exceeds 512 bytes"
        );
    }

    #[tokio::test]
    async fn decodes_json_responses_split_inside_a_bom_and_a_multi_byte_character() {
        let bytes = format!(
            "\u{feff}{}",
            json!({ "jsonrpc": "2.0", "id": 1, "result": { "text": "é€" } })
        )
        .into_bytes();
        let fetch: McpFetch = Arc::new(move |_request| {
            let chunks: Vec<Result<Bytes, std::io::Error>> = bytes
                .iter()
                .map(|byte| Ok(Bytes::from(vec![*byte])))
                .collect();
            Box::pin(async move {
                Ok(fake_response(
                    200,
                    Some("application/json"),
                    reqwest::Body::wrap_stream(futures::stream::iter(chunks)),
                ))
            })
        });
        let transport = transport(StreamableHttpTransportOptions {
            open_get_stream: Some(false),
            fetch: Some(fetch),
            ..options("http://127.0.0.1/mcp")
        });
        let messages = Arc::new(Mutex::new(Vec::new()));
        let recorded = messages.clone();
        let _ = transport.on_message(Arc::new(move |message| recorded.lock().push(message)));
        transport.start().await.unwrap();
        transport
            .send(&tools_list_request(), McpTransportSendOptions::default())
            .await
            .unwrap();
        transport.close().await;
        let messages: Vec<Value> = messages
            .lock()
            .iter()
            .map(|message| serde_json::to_value(message).unwrap())
            .collect();
        assert_eq!(
            messages,
            vec![json!({ "jsonrpc": "2.0", "id": 1, "result": { "text": "é€" } })]
        );
    }

    #[tokio::test]
    async fn reads_only_an_excerpt_of_http_error_bodies_and_cancels_the_rest() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = cancelled.clone();
        let fetch: McpFetch = Arc::new(move |_request| {
            let flag = DropFlag(flag.clone());
            // An endless error body: reading it whole would never finish.
            let body = futures::stream::repeat_with(|| {
                Ok::<_, std::io::Error>(Bytes::from("x".repeat(1024)))
            })
            .map(move |chunk| {
                let _ = &flag;
                chunk
            });
            Box::pin(async move { Ok(fake_response(500, None, reqwest::Body::wrap_stream(body))) })
        });
        let transport = transport(StreamableHttpTransportOptions {
            open_get_stream: Some(false),
            fetch: Some(fetch),
            ..options("http://127.0.0.1/mcp")
        });
        transport.start().await.unwrap();
        let error = transport
            .send(&tools_list_request(), McpTransportSendOptions::default())
            .await
            .unwrap_err();
        transport.close().await;
        let McpTransportError::Http(error) = error else {
            panic!("expected McpHttpError, got {error:?}");
        };
        assert_eq!(error.body.len(), 8 * 1024);
        assert!(cancelled.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn includes_the_response_body_in_http_errors() {
        let (url, _) = start_server(handler(|_req: Req, _requests: Requests| async move {
            respond(400, &[], "Invalid Accept header")
        }))
        .await;
        let client = client();
        let error = client.connect(transport(options(&url))).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("MCP HTTP request failed with status 400: Invalid Accept header"),
            "{error}"
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn hands_401_and_insufficient_scope_403_responses_to_the_auth_provider_with_the_rejected_token()
     {
        let seen = Arc::new(Mutex::new(Vec::<(u16, Option<String>)>::new()));
        let token = Arc::new(Mutex::new("old".to_string()));
        let (url, _) = start_server(handler(|req: Req, requests: Requests| async move {
            if req.method != "POST" {
                return protocol_handler(&req, &requests, None).await;
            }
            let message = req.json();
            if req.header("authorization").as_deref() == Some("Bearer old") {
                return respond(401, &[("www-authenticate", "Bearer")], "");
            }
            if message["method"] == "tools/call"
                && req.header("authorization").as_deref() == Some("Bearer new")
            {
                return respond(
                    403,
                    &[(
                        "www-authenticate",
                        "Bearer error=\"insufficient_scope\", scope=\"admin\"",
                    )],
                    "",
                );
            }
            protocol_handler(&req, &requests, Some(message)).await
        }))
        .await;
        let client = client();
        let (recorded, current) = (seen.clone(), token.clone());
        client
            .connect(transport(StreamableHttpTransportOptions {
                auth_provider: Some(AuthProvider {
                    token: token_provider(token.clone()),
                    on_unauthorized: Some(Arc::new(move |context| {
                        let status = context.response.status().as_u16();
                        recorded.lock().push((status, context.token.clone()));
                        *current.lock() = if status == 401 { "new" } else { "admin" }.to_string();
                        Box::pin(async { Ok(()) })
                    })),
                }),
                ..no_get(&url)
            }))
            .await
            .unwrap();
        assert_eq!(
            client
                .call_tool("echo", None, McpRequestOptions::default())
                .await
                .unwrap(),
            hello()
        );
        assert_eq!(
            *seen.lock(),
            vec![
                (401, Some("old".to_string())),
                (403, Some("new".to_string()))
            ]
        );
        client.close().await;
        close_servers().await;
    }

    // #10598: a request cancelled or timed out while waiting for a shared refresh must not be retried.
    #[tokio::test]
    async fn does_not_retry_requests_that_were_cancelled_while_authorization_was_recovering() {
        let token = Arc::new(Mutex::new("old".to_string()));
        let executed = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen = executed.clone();
        let (url, _) = start_server(handler(move |req: Req, requests: Requests| {
            let executed = seen.clone();
            async move {
                if req.method != "POST" {
                    return protocol_handler(&req, &requests, None).await;
                }
                let message = req.json();
                if message["method"] == "tools/call"
                    && req.header("authorization").as_deref() == Some("Bearer old")
                {
                    return respond(401, &[("www-authenticate", "Bearer")], "");
                }
                if message["method"] == "tools/call" {
                    executed
                        .lock()
                        .push(message["params"]["name"].as_str().unwrap().to_string());
                }
                protocol_handler(&req, &requests, Some(message)).await
            }
        }))
        .await;
        let refresh_gate = Arc::new(tokio::sync::Notify::new());
        let refresh: Arc<
            Mutex<Option<futures::future::Shared<futures::future::BoxFuture<'static, ()>>>>,
        > = Arc::default();
        let refreshes = Arc::new(AtomicUsize::new(0));
        let waiting = Arc::new(AtomicUsize::new(0));
        let all_waiting = Arc::new(tokio::sync::Notify::new());
        let client = Arc::new(client());
        let on_unauthorized = {
            let (refresh_gate, refresh, refreshes, waiting, all_waiting, token) = (
                refresh_gate.clone(),
                refresh.clone(),
                refreshes.clone(),
                waiting.clone(),
                all_waiting.clone(),
                token.clone(),
            );
            Arc::new(move |_context| {
                let shared = {
                    let mut refresh = refresh.lock();
                    if refresh.is_none() {
                        refreshes.fetch_add(1, Ordering::SeqCst);
                        let (gate, token) = (refresh_gate.clone(), token.clone());
                        let future: futures::future::BoxFuture<'static, ()> =
                            Box::pin(async move {
                                gate.notified().await;
                                *token.lock() = "new".to_string();
                            });
                        *refresh = Some(futures::FutureExt::shared(future));
                    }
                    refresh.clone().unwrap()
                };
                if waiting.fetch_add(1, Ordering::SeqCst) + 1 == 3 {
                    all_waiting.notify_one();
                }
                Box::pin(async move {
                    shared.await;
                    Ok(())
                })
                    as futures::future::BoxFuture<'static, Result<(), McpTransportError>>
            })
        };
        client
            .connect(transport(StreamableHttpTransportOptions {
                auth_provider: Some(AuthProvider {
                    token: token_provider(token.clone()),
                    on_unauthorized: Some(on_unauthorized),
                }),
                ..no_get(&url)
            }))
            .await
            .unwrap();
        let controller = AbortController::new();
        let call = |name: &'static str, options: McpRequestOptions| {
            let client = client.clone();
            tokio::spawn(async move {
                client
                    .call_tool(name, json!({}).as_object().cloned(), options)
                    .await
            })
        };
        let aborted = call(
            "aborted",
            McpRequestOptions {
                signal: Some(controller.signal().clone()),
                ..McpRequestOptions::default()
            },
        );
        let timed_out = call(
            "timed-out",
            McpRequestOptions {
                timeout_ms: Some(200.0),
                ..McpRequestOptions::default()
            },
        );
        let kept = call("kept", McpRequestOptions::default());
        all_waiting.notified().await;
        controller.abort(None);
        assert_eq!(aborted.await.unwrap().unwrap_err().name(), "AbortError");
        assert_eq!(
            timed_out.await.unwrap().unwrap_err().name(),
            "McpTimeoutError"
        );
        refresh_gate.notify_one();
        assert_eq!(kept.await.unwrap().unwrap(), hello());
        assert_eq!(*executed.lock(), vec!["kept".to_string()]);
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        client.close().await;
        close_servers().await;
    }

    // #10565: the auth provider may refresh over the network, which closing must not wait for.
    #[tokio::test]
    async fn closes_the_session_with_the_last_request_s_token_without_asking_the_auth_provider() {
        let (url, requests) = start_server(handler(|req: Req, requests: Requests| async move {
            protocol_handler(&req, &requests, None).await
        }))
        .await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let client = client();
        client
            .connect(transport(StreamableHttpTransportOptions {
                auth_provider: Some(AuthProvider {
                    token: Arc::new(move || {
                        let call = counter.fetch_add(1, Ordering::SeqCst) + 1;
                        Box::pin(async move { Ok(Some(format!("token-{call}"))) })
                    }),
                    on_unauthorized: None,
                }),
                ..no_get(&url)
            }))
            .await
            .unwrap();
        let before = calls.load(Ordering::SeqCst);
        client.close().await;
        assert_eq!(calls.load(Ordering::SeqCst), before);
        let requests = requests.lock().clone();
        let deletes: Vec<_> = requests
            .iter()
            .filter(|entry| entry.method == "DELETE")
            .collect();
        assert_eq!(
            deletes
                .iter()
                .map(|entry| entry.header("authorization"))
                .collect::<Vec<_>>(),
            vec![Some(format!("Bearer token-{before}"))]
        );
        assert_eq!(
            deletes[0].header("mcp-session-id").as_deref(),
            Some("session-1")
        );
        close_servers().await;
    }

    // #10188: Cloudflare Workers reject the platform fetch when called with a receiver other than globalThis.
    #[tokio::test]
    async fn calls_fetch_without_a_receiver() {
        let (url, _) = start_server(handler(|req: Req, requests: Requests| async move {
            if req.method == "POST" && req.header("authorization").is_none() {
                return respond(401, &[("www-authenticate", "Bearer")], "");
            }
            protocol_handler(&req, &requests, None).await
        }))
        .await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let client_for_fetch = reqwest::Client::new();
        let counting_fetch: McpFetch = Arc::new(move |request| {
            counter.fetch_add(1, Ordering::SeqCst);
            let client = client_for_fetch.clone();
            Box::pin(async move {
                client
                    .execute(request)
                    .await
                    .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
            })
        });
        let connect = |fetch: Option<McpFetch>| {
            let url = url.clone();
            async move {
                let token = Arc::new(Mutex::new(None::<String>));
                let context_fetches = Arc::new(AtomicUsize::new(0));
                let client = client();
                let (current, fetched, server) =
                    (token.clone(), context_fetches.clone(), url.clone());
                client
                    .connect(transport(StreamableHttpTransportOptions {
                        fetch,
                        auth_provider: Some(AuthProvider {
                            token: Arc::new(move || {
                                let token = current.lock().clone();
                                Box::pin(async move { Ok(token) })
                            }),
                            on_unauthorized: Some(Arc::new(move |context| {
                                let (token, fetched, server) =
                                    (token.clone(), fetched.clone(), server.clone());
                                Box::pin(async move {
                                    let request = reqwest::Request::new(
                                        reqwest::Method::GET,
                                        reqwest::Url::parse(&server).unwrap(),
                                    );
                                    drop((context.fetch)(request).await);
                                    fetched.fetch_add(1, Ordering::SeqCst);
                                    *token.lock() = Some("token".to_string());
                                    Ok(())
                                })
                            })),
                        }),
                        ..no_get(&url)
                    }))
                    .await
                    .unwrap();
                assert_eq!(
                    serde_json::to_value(
                        client
                            .list_tools(McpRequestOptions::default())
                            .await
                            .unwrap()
                    )
                    .unwrap(),
                    json!([{ "name": "echo", "inputSchema": { "type": "object" } }])
                );
                client.close().await;
                assert_eq!(context_fetches.load(Ordering::SeqCst), 1);
            }
        };

        connect(Some(counting_fetch)).await;
        // initialize twice (401, then with the token), the auth context's GET, initialized, tools/list, DELETE.
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        connect(None).await;
        close_servers().await;
    }

    #[tokio::test]
    async fn classifies_an_expired_established_session() {
        let posts = Arc::new(AtomicUsize::new(0));
        let counter = posts.clone();
        let (url, _) = start_server(handler(move |req: Req, requests: Requests| {
            let posts = counter.clone();
            async move {
                if req.method == "POST" && posts.fetch_add(1, Ordering::SeqCst) >= 2 {
                    return respond(404, &[], "gone");
                }
                protocol_handler(&req, &requests, None).await
            }
        }))
        .await;
        let client = client();
        client.connect(transport(no_get(&url))).await.unwrap();
        let error = client
            .list_tools(McpRequestOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error,
                McpTransportError::Http(error) if error.kind == McpHttpErrorKind::SessionExpired
            ),
            "{error:?}"
        );
        client.close().await;
        close_servers().await;
    }
}

mod streamablehttptransport_on_the_stateless_revision_2026_07_28 {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use parking_lot::Mutex;
    use pi_js::{AbortController, AbortReason};
    use pi_mcp::transports::streamable_http::StreamableHttpTransportOptions;
    use pi_mcp::transports::transport::McpTransportError;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::{
        RecordedRequest, Req, Requests, client, close_servers, handler, respond, start_server,
        stateless_handler, stream_response, transport, wait_for,
    };
    use pi_mcp::client::{McpListenOptions, McpRequestOptions};
    use pi_mcp::protocol::content::CallToolResult;
    use pi_mcp::protocol::types::SubscriptionFilter;

    fn options(url: &str) -> StreamableHttpTransportOptions {
        StreamableHttpTransportOptions::new(url)
    }

    fn methods(requests: &Requests) -> Vec<String> {
        requests
            .lock()
            .iter()
            .map(|entry| {
                entry
                    .message_method()
                    .unwrap_or_else(|| entry.method.clone())
            })
            .collect()
    }

    #[tokio::test]
    async fn falls_back_from_a_rejected_initialize_and_sends_requests_without_a_session() {
        let (url, requests) = start_server(handler(|req: Req, requests: Requests| async move {
            stateless_handler(&req, &requests, None).await
        }))
        .await;
        let transport = transport(options(&url));
        let client = client();
        client.connect(transport.clone()).await.unwrap();
        assert_eq!(client.protocol_version().as_deref(), Some("2026-07-28"));
        client
            .list_tools(McpRequestOptions::default())
            .await
            .unwrap();
        assert_eq!(
            client
                .call_tool(
                    "deploy",
                    json!({ "region": "Zürich" }).as_object().cloned(),
                    McpRequestOptions::default()
                )
                .await
                .unwrap(),
            serde_json::from_value::<CallToolResult>(
                json!({ "content": [{ "type": "text", "text": "done" }] })
            )
            .unwrap()
        );
        let error = client
            .read_resource("file:///missing", McpRequestOptions::default())
            .await
            .unwrap_err();
        let McpTransportError::Mcp(error) = &error else {
            panic!("expected McpError, got {error:?}");
        };
        assert_eq!(error.name(), "McpError");
        assert_eq!(error.code, -32602);
        assert_eq!(error.message, "Unknown resource");
        client.close().await;
        assert_eq!(transport.session_id(), None);

        // No GET stream, no session to delete, no handshake notification.
        assert_eq!(
            methods(&requests),
            vec![
                "initialize",
                "server/discover",
                "tools/list",
                "tools/call",
                "resources/read"
            ]
        );
        let requests = requests.lock().clone();
        let (initialize, stateless) = requests.split_first().unwrap();
        assert_eq!(initialize.header("mcp-method"), None);
        for entry in stateless {
            assert_eq!(
                entry.header("mcp-protocol-version").as_deref(),
                Some("2026-07-28")
            );
            assert_eq!(entry.header("mcp-method"), entry.message_method());
            assert_eq!(entry.header("mcp-session-id"), None);
        }
        let call = requests
            .iter()
            .find(|entry| entry.message_method().as_deref() == Some("tools/call"))
            .unwrap();
        assert_eq!(call.header("mcp-name").as_deref(), Some("deploy"));
        assert_eq!(
            call.header("mcp-param-region").as_deref(),
            Some("=?base64?WsO8cmljaA==?=")
        );
        assert_eq!(
            requests
                .iter()
                .find(|entry| entry.message_method().as_deref() == Some("resources/read"))
                .unwrap()
                .header("mcp-name")
                .as_deref(),
            Some("file:///missing")
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn drops_the_session_of_an_initialize_answered_with_the_stateless_revision() {
        let (url, requests) = start_server(handler(|req: Req, requests: Requests| async move {
            if req.method != "POST" {
                return stateless_handler(&req, &requests, None).await;
            }
            let message = req.json();
            if message["method"] != "initialize" {
                return stateless_handler(&req, &requests, Some(message)).await;
            }
            requests.lock().push(RecordedRequest {
                method: "POST".to_string(),
                headers: req.headers.clone(),
                message: Some(message.clone()),
            });
            respond(
                200,
                &[("content-type", "application/json"), ("mcp-session-id", "session-1")],
                json!({
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "result": { "protocolVersion": "2026-07-28", "capabilities": {}, "serverInfo": { "name": "s", "version": "1" } },
                })
                .to_string(),
            )
        }))
        .await;
        let transport = transport(options(&url));
        let client = client();
        client.connect(transport.clone()).await.unwrap();
        client
            .list_tools(McpRequestOptions::default())
            .await
            .unwrap();
        client.close().await;
        assert_eq!(
            methods(&requests),
            vec!["initialize", "server/discover", "tools/list"]
        );
        assert!(
            requests.lock()[1..]
                .iter()
                .all(|entry| entry.header("mcp-session-id").is_none())
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn reports_a_sign_in_a_stateless_server_requires_after_rejecting_initialize() {
        let (url, _) = start_server(handler(|req: Req, _requests: Requests| async move {
            let message = req.json();
            if message["method"] == "initialize" {
                return respond(
                    400,
                    &[("content-type", "application/json")],
                    json!({
                        "jsonrpc": "2.0",
                        "id": message["id"],
                        "error": { "code": -32020, "message": "Missing MCP-Protocol-Version header" },
                    })
                    .to_string(),
                );
            }
            respond(
                401,
                &[("www-authenticate", "Bearer resource_metadata=\"https://example.com/meta\"")],
                "",
            )
        }))
        .await;
        let client = client();
        let error = client.connect(transport(options(&url))).await.unwrap_err();
        let McpTransportError::Http(error) = &error else {
            panic!("expected McpAuthRequiredError, got {error:?}");
        };
        assert_eq!(error.name(), "McpAuthRequiredError");
        assert_eq!(error.status, 401);
        close_servers().await;
    }

    #[tokio::test]
    async fn keeps_a_subscription_on_its_response_stream_and_ends_it_by_closing_the_stream() {
        let stream_closed = Arc::new(AtomicBool::new(false));
        let closed_flag = stream_closed.clone();
        let (url, requests) = start_server(handler(move |req: Req, requests: Requests| {
            let stream_closed = closed_flag.clone();
            async move {
                if req.method != "POST" {
                    return stateless_handler(&req, &requests, None).await;
                }
                let message = req.json();
                if message["method"] != "subscriptions/listen" {
                    return stateless_handler(&req, &requests, Some(message)).await;
                }
                requests.lock().push(RecordedRequest {
                    method: "POST".to_string(),
                    headers: req.headers.clone(),
                    message: Some(message.clone()),
                });
                let (response, writer) = stream_response(200, &[("content-type", "text/event-stream")]);
                let meta = json!({ "io.modelcontextprotocol/subscriptionId": message["id"] });
                let ack = json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/subscriptions/acknowledged",
                    "params": { "_meta": meta, "notifications": { "toolsListChanged": true } },
                });
                let changed = json!({ "jsonrpc": "2.0", "method": "notifications/tools/list_changed", "params": { "_meta": meta } });
                writer.write(format!("data: {ack}\n\ndata: {changed}\n\n"));
                let closed = writer.closed();
                tokio::spawn(async move {
                    closed.await;
                    stream_closed.store(true, Ordering::SeqCst);
                    drop(writer);
                });
                response
            }
        }))
        .await;
        let client = client();
        client.connect(transport(options(&url))).await.unwrap();
        let changes = Arc::new(AtomicUsize::new(0));
        let counter = changes.clone();
        let _ = client.on_notification(
            "notifications/tools/list_changed",
            Arc::new(move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
            }),
        );
        let subscription = client
            .listen(
                SubscriptionFilter {
                    tools_list_changed: Some(true),
                    ..SubscriptionFilter::default()
                },
                McpListenOptions::default(),
            )
            .await
            .unwrap();
        wait_for(|| changes.load(Ordering::SeqCst) == 1).await;
        subscription.close();
        subscription.closed.clone().await.unwrap();
        wait_for(|| stream_closed.load(Ordering::SeqCst)).await;
        client.close().await;
        let requests = requests.lock().clone();
        assert_eq!(
            requests
                .iter()
                .find(|entry| entry.message_method().as_deref() == Some("subscriptions/listen"))
                .unwrap()
                .header("mcp-method")
                .as_deref(),
            Some("subscriptions/listen")
        );
        assert!(
            !requests
                .iter()
                .any(|entry| entry.message_method().as_deref() == Some("notifications/cancelled"))
        );
        close_servers().await;
    }

    #[tokio::test]
    async fn cancels_a_request_by_closing_its_response_stream_and_does_not_resume_streams() {
        let closed = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen = closed.clone();
        let (url, requests) = start_server(handler(move |req: Req, requests: Requests| {
            let closed = seen.clone();
            async move {
                if req.method != "POST" {
                    return stateless_handler(&req, &requests, None).await;
                }
                let message = req.json();
                let name = message["params"]["name"]
                    .as_str()
                    .unwrap_or("undefined")
                    .to_string();
                if message["method"] != "tools/call" {
                    return stateless_handler(&req, &requests, Some(message)).await;
                }
                requests.lock().push(RecordedRequest {
                    method: "POST".to_string(),
                    headers: req.headers.clone(),
                    message: Some(message.clone()),
                });
                if name == "dropped" {
                    // An event id would let a legacy client resume; this stream ends without an answer.
                    return super::sse(200, "id: 1\nretry: 5\ndata:\n\n");
                }
                let (response, writer) =
                    stream_response(200, &[("content-type", "text/event-stream")]);
                writer.write(": waiting\n\n");
                let on_close = writer.closed();
                tokio::spawn(async move {
                    on_close.await;
                    closed.lock().push(name);
                    drop(writer);
                });
                response
            }
        }))
        .await;
        let client = Arc::new(client());
        client.connect(transport(options(&url))).await.unwrap();

        let controller = AbortController::new();
        let waiting = {
            let client = client.clone();
            let signal = controller.signal().clone();
            tokio::spawn(async move {
                client
                    .call_tool(
                        "wait",
                        json!({}).as_object().cloned(),
                        McpRequestOptions {
                            signal: Some(signal),
                            ..McpRequestOptions::default()
                        },
                    )
                    .await
            })
        };
        wait_for(|| {
            requests
                .lock()
                .iter()
                .any(|entry| entry.message_method().as_deref() == Some("tools/call"))
        })
        .await;
        controller.abort(Some(AbortReason::value("stop".to_string())));
        let error = waiting.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("MCP request aborted"), "{error}");
        wait_for(|| *closed.lock() == vec!["wait".to_string()]).await;

        let error = client
            .call_tool(
                "dropped",
                json!({}).as_object().cloned(),
                McpRequestOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("MCP response stream failed: stream ended without a response"),
            "{error}"
        );
        client.close().await;
        let requests = requests.lock().clone();
        assert!(!requests.iter().any(|entry| entry.method == "GET"));
        assert!(
            !requests
                .iter()
                .any(|entry| entry.message_method().as_deref() == Some("notifications/cancelled"))
        );
        close_servers().await;
    }
}
