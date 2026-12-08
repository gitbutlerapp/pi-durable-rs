//! - `settle()` lets the in-memory transports deliver what was sent. The client's methods start their requests at
//!   the call, so a request a test starts and awaits later is a future created at the same point.
//! - The test server's handlers return `Result<Value, McpError>`.
//! - Tests with timers use `#[tokio::test(start_paused = true)]`: tokio moves the paused clock to the next timer
//!   when every task waits.
//! - `wait_for` polls every 10 milliseconds for up to 5 seconds.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs_mcp::client::{McpClient, McpClientOptions, McpRoots};
use pi_durable_rs_mcp::protocol::jsonrpc::{JsonRpcMessage, McpError, parse_json_rpc_message};
use pi_durable_rs_mcp::protocol::types::{
    ClientCapabilities, LATEST_PROTOCOL_VERSION, LoggingLevel, McpProtocolMode, Root,
};
use pi_durable_rs_mcp::testing::{InMemoryTransport, create_in_memory_transport_pair};
use pi_durable_rs_mcp::transports::transport::{
    McpTransport, McpTransportCloseListener, McpTransportError, McpTransportErrorListener,
    McpTransportMessageListener, McpTransportSendOptions, McpTransportUnsubscribe,
};
use serde_json::{Map, Value, json};

type Handler = Arc<dyn Fn(Value) -> BoxFuture<'static, Result<Value, McpError>> + Send + Sync>;

#[derive(Clone)]
pub struct TestServer {
    pub transport: Arc<InMemoryTransport>,
    pub messages: Arc<Mutex<Vec<Value>>>,
    handlers: Arc<Mutex<HashMap<String, Handler>>>,
}

impl TestServer {
    /// A handler that answers at once.
    pub fn set_handler(
        &self,
        method: &str,
        handler: impl Fn(&Value) -> Result<Value, McpError> + Send + Sync + 'static,
    ) {
        self.set_async_handler(method, move |request| {
            let result = handler(&request);
            Box::pin(async move { result })
        });
    }

    pub fn set_async_handler(
        &self,
        method: &str,
        handler: impl Fn(Value) -> BoxFuture<'static, Result<Value, McpError>> + Send + Sync + 'static,
    ) {
        self.handlers
            .lock()
            .insert(method.to_string(), Arc::new(handler));
    }

    /// A handler that never answers.
    pub fn set_silent_handler(&self, method: &str) {
        self.set_async_handler(method, |_| Box::pin(std::future::pending()));
    }

    pub fn messages(&self) -> Vec<Value> {
        self.messages.lock().clone()
    }
}

fn message(value: Value) -> JsonRpcMessage {
    parse_json_rpc_message(&value).unwrap()
}

fn object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(object) => object,
        other => panic!("not an object: {other}"),
    }
}

async fn send(transport: &InMemoryTransport, value: Value) {
    transport
        .send(&message(value), McpTransportSendOptions::default())
        .await
        .unwrap();
}

/// Lets the transports deliver what was sent and the tasks they started run.
async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

async fn wait_for(mut check: impl FnMut() -> bool) {
    for _ in 0..500 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("wait_for timed out");
}

pub async fn create_server() -> (Arc<InMemoryTransport>, TestServer) {
    let pair = create_in_memory_transport_pair();
    let server = TestServer {
        transport: pair.server.clone(),
        messages: Arc::default(),
        handlers: Arc::default(),
    };
    let listener = server.clone();
    let _ = pair.server.on_message(Arc::new(move |received| {
        let value = serde_json::to_value(&received).unwrap();
        listener.messages.lock().push(value.clone());
        let JsonRpcMessage::Request(request) = received else {
            return;
        };
        let handler = listener.handlers.lock().get(&request.method).cloned();
        let transport = listener.transport.clone();
        tokio::spawn(async move {
            let result = match handler {
                Some(handler) => handler(value).await,
                None => Err(McpError::new(
                    -32601,
                    format!("Method not found: {}", request.method),
                    None,
                )),
            };
            let id = request.id.to_value();
            let response = match result {
                Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                Err(error) => {
                    let mut error_object = json!({ "code": error.code, "message": error.message });
                    if let Some(data) = error.data {
                        error_object["data"] = data.into_inner();
                    }
                    json!({ "jsonrpc": "2.0", "id": id, "error": error_object })
                }
            };
            let _ = transport
                .send(&message(response), McpTransportSendOptions::default())
                .await;
        });
    }));
    pair.server.start().await.unwrap();
    server.set_handler("initialize", |_| {
        Ok(json!({
            "protocolVersion": LATEST_PROTOCOL_VERSION,
            "capabilities": { "tools": { "listChanged": true } },
            "serverInfo": { "name": "test-server", "version": "1.0.0" },
            "instructions": "Use test tools.",
        }))
    });
    (pair.client, server)
}

pub async fn connect() -> (Arc<McpClient>, TestServer) {
    let (client_transport, server) = create_server().await;
    let client = McpClient::new(McpClientOptions::new("test-client", "2.0.0"));
    client.connect(client_transport).await.unwrap();
    (Arc::new(client), server)
}

fn workspace_roots() -> Option<McpRoots> {
    Some(McpRoots::List(vec![Root {
        uri: "file:///workspace".to_string(),
        name: Some("workspace".to_string()),
    }]))
}

mod mcpclient {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use parking_lot::Mutex;
    use pi_durable_rs_js::AbortController;
    use pi_durable_rs_js::abort::AbortReason;
    use pi_durable_rs_mcp::client::{ClientState, McpClient, McpClientOptions, McpRequestOptions};
    use pi_durable_rs_mcp::protocol::jsonrpc::McpError;
    use pi_durable_rs_mcp::protocol::types::LATEST_PROTOCOL_VERSION;
    use pi_durable_rs_mcp::transports::transport::{McpTransport, McpTransportError};
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};
    use tokio::sync::oneshot;

    use super::{connect, create_server, object, send, settle, workspace_roots};

    #[tokio::test]
    async fn initializes_the_connection_before_exposing_server_information() {
        let (client, server) = connect().await;
        settle().await;
        assert_eq!(client.connection_state(), ClientState::Connected);
        assert_eq!(
            client.protocol_version().as_deref(),
            Some(LATEST_PROTOCOL_VERSION)
        );
        assert_eq!(
            serde_json::to_value(client.server_info()).unwrap(),
            json!({ "name": "test-server", "version": "1.0.0" })
        );
        assert_eq!(
            serde_json::to_value(client.server_capabilities()).unwrap(),
            json!({ "tools": { "listChanged": true } })
        );
        assert_eq!(client.instructions().as_deref(), Some("Use test tools."));
        assert_eq!(
            server.messages(),
            vec![
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": LATEST_PROTOCOL_VERSION,
                        "capabilities": {},
                        "clientInfo": { "name": "test-client", "version": "2.0.0" },
                    },
                }),
                json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
            ]
        );
        client.close().await;
    }

    #[tokio::test]
    async fn paginates_tools_and_preserves_protocol_tool_definitions() {
        let (client, server) = connect().await;
        server.set_handler("tools/list", |request| {
            let cursor = request["params"]["cursor"].as_str();
            Ok(match cursor {
                None => json!({
                    "tools": [{ "name": "search", "description": "Search", "inputSchema": { "type": "object" } }],
                    "nextCursor": "page-2",
                }),
                Some(_) => json!({
                    "tools": [{
                        "name": "read",
                        "inputSchema": { "type": "object" },
                        "outputSchema": { "type": "object" },
                        "annotations": { "readOnlyHint": true },
                    }],
                    // Some servers end pagination with an empty cursor instead of omitting it.
                    "nextCursor": "",
                }),
            })
        });
        assert_eq!(
            serde_json::to_value(
                client
                    .list_tools(McpRequestOptions::default())
                    .await
                    .unwrap()
            )
            .unwrap(),
            json!([
                { "name": "search", "description": "Search", "inputSchema": { "type": "object" } },
                {
                    "name": "read",
                    "inputSchema": { "type": "object" },
                    "outputSchema": { "type": "object" },
                    "annotations": { "readOnlyHint": true },
                },
            ])
        );
        client.close().await;
    }

    #[tokio::test]
    async fn lists_and_reads_resources() {
        let (client, server) = connect().await;
        server.set_handler("resources/list", |request| {
            Ok(match request["params"]["cursor"].as_str() {
                None => json!({
                    "resources": [{ "uri": "file:///a", "name": "a", "mimeType": "text/plain" }],
                    "nextCursor": "2",
                }),
                Some(_) => json!({ "resources": [{ "uri": "file:///b" }] }),
            })
        });
        server.set_handler("resources/templates/list", |_| {
            Ok(json!({
                "resourceTemplates": [{ "uriTemplate": "repo://{owner}/{repo}", "name": "repo" }],
            }))
        });
        server.set_handler("resources/read", |request| {
            Ok(json!({ "contents": [{ "uri": request["params"]["uri"], "text": "hello" }] }))
        });
        let options = McpRequestOptions::default;
        // A missing name falls back to the URI.
        assert_eq!(
            serde_json::to_value(client.list_resources(options()).await.unwrap()).unwrap(),
            json!([
                { "uri": "file:///a", "name": "a", "mimeType": "text/plain" },
                { "uri": "file:///b", "name": "file:///b" },
            ])
        );
        assert_eq!(
            serde_json::to_value(client.list_resource_templates(options()).await.unwrap()).unwrap(),
            json!([{ "uriTemplate": "repo://{owner}/{repo}", "name": "repo" }])
        );
        // Single pages pass the cursor through.
        assert_eq!(
            serde_json::to_value(client.list_resources_page(None, options()).await.unwrap())
                .unwrap(),
            json!({
                "resources": [{ "uri": "file:///a", "name": "a", "mimeType": "text/plain" }],
                "nextCursor": "2",
            })
        );
        assert_eq!(
            serde_json::to_value(
                client
                    .list_resources_page(Some("2"), options())
                    .await
                    .unwrap()
            )
            .unwrap(),
            json!({ "resources": [{ "uri": "file:///b", "name": "file:///b" }] })
        );
        assert_eq!(
            serde_json::to_value(client.read_resource("file:///a", options()).await.unwrap())
                .unwrap(),
            json!({ "contents": [{ "uri": "file:///a", "text": "hello" }] })
        );

        server.set_handler("resources/read", |_| {
            Ok(json!({ "contents": [{ "uri": "file:///a" }] }))
        });
        assert!(
            client
                .read_resource("file:///a", options())
                .await
                .unwrap_err()
                .to_string()
                .contains("Invalid contents in MCP resources/read result")
        );
        server.set_handler("resources/list", |_| {
            Ok(json!({ "resources": [{ "name": "no uri" }] }))
        });
        assert!(
            client
                .list_resources(options())
                .await
                .unwrap_err()
                .to_string()
                .contains("Invalid entry in MCP resources/list result")
        );
        client.close().await;
    }

    #[tokio::test]
    async fn returns_structured_tool_content_and_surfaces_json_rpc_errors() {
        let (client, server) = connect().await;
        server.set_handler("tools/call", |request| {
            let params = &request["params"];
            if params["name"] == "fail" {
                return Err(McpError::new(
                    1234,
                    "tool failed",
                    Some(json!({ "retryable": false })),
                ));
            }
            let count = params["arguments"].get("count").cloned();
            let mut structured = json!({});
            if let Some(count) = count {
                structured["count"] = count;
            }
            Ok(json!({
                "content": [{ "type": "text", "text": "ok" }],
                "structuredContent": structured,
            }))
        });
        assert_eq!(
            serde_json::to_value(
                client
                    .call_tool(
                        "count",
                        Some(object(json!({ "count": 3 }))),
                        McpRequestOptions::default()
                    )
                    .await
                    .unwrap()
            )
            .unwrap(),
            json!({
                "content": [{ "type": "text", "text": "ok" }],
                "structuredContent": { "count": 3 },
            })
        );
        let error = client
            .call_tool("fail", None, McpRequestOptions::default())
            .await
            .unwrap_err();
        assert_eq!(error.name(), "McpError");
        let McpTransportError::Mcp(error) = error else {
            panic!("not an McpError: {error:?}");
        };
        assert_eq!(error.code, 1234);
        assert_eq!(error.message, "tool failed");
        assert_eq!(
            error.data,
            Some(pi_durable_rs_js::DropDeep(json!({ "retryable": false })))
        );
        client.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn renews_the_timeout_on_progress() {
        let (client, server) = connect().await;
        let transport = server.transport.clone();
        server.set_async_handler("tools/call", move |request| {
            let token = request["params"]["_meta"]["progressToken"].clone();
            let transport = transport.clone();
            Box::pin(async move {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    send(
                        &transport,
                        json!({
                            "jsonrpc": "2.0",
                            "method": "notifications/progress",
                            "params": { "progressToken": token, "progress": 1, "total": 2 },
                        }),
                    )
                    .await;
                });
                tokio::time::sleep(Duration::from_millis(80)).await;
                Ok(json!({ "content": [{ "type": "text", "text": "done" }] }))
            })
        });
        let progress: Arc<Mutex<Vec<Value>>> = Arc::default();
        let sink = progress.clone();
        let result = client
            .call_tool(
                "slow",
                Some(object(json!({}))),
                McpRequestOptions {
                    timeout_ms: Some(50.0),
                    on_progress: Some(Arc::new(move |progress| sink.lock().push(progress.into()))),
                    ..McpRequestOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(result).unwrap(),
            json!({ "content": [{ "type": "text", "text": "done" }] })
        );
        assert_eq!(
            *progress.lock(),
            vec![json!({ "progressToken": 2, "progress": 1, "total": 2 })]
        );
        client.close().await;
    }

    #[tokio::test]
    async fn cancels_aborted_and_timed_out_requests() {
        let (client, server) = connect().await;
        server.set_silent_handler("tools/call");
        let controller = AbortController::new();
        let aborted = client.call_tool(
            "wait",
            Some(super::object(json!({}))),
            McpRequestOptions {
                signal: Some(controller.signal().clone()),
                ..McpRequestOptions::default()
            },
        );
        controller.abort(Some(AbortReason::value("stop")));
        assert!(matches!(aborted.await, Err(McpTransportError::Abort(_))));
        settle().await;
        assert!(server.messages().contains(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": 2, "reason": "stop" },
        })));

        assert!(matches!(
            client
                .call_tool(
                    "wait",
                    Some(super::object(json!({}))),
                    McpRequestOptions {
                        timeout_ms: Some(5.0),
                        ..McpRequestOptions::default()
                    }
                )
                .await,
            Err(McpTransportError::Timeout(_))
        ));
        client.close().await;
    }

    #[tokio::test]
    async fn reports_transport_errors_without_failing_pending_requests() {
        let (client_transport, server) = create_server().await;
        let client = Arc::new(McpClient::new(McpClientOptions::new(
            "test-client",
            "1.0.0",
        )));
        client.connect(client_transport.clone()).await.unwrap();
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = errors.clone();
        let _ = client.on_error(Arc::new(move |error| sink.lock().push(error.to_string())));
        let respond: Arc<Mutex<Option<oneshot::Sender<()>>>> = Arc::default();
        let responder = respond.clone();
        server.set_async_handler("tools/call", move |_| {
            let (sender, receiver) = oneshot::channel();
            *responder.lock() = Some(sender);
            Box::pin(async move {
                let _ = receiver.await;
                Ok(json!({ "content": [] }))
            })
        });
        let call = client.call_tool("wait", None, McpRequestOptions::default());
        settle().await;
        client_transport.emit_error(McpTransportError::message("stray log line"));
        let _ = respond.lock().take().unwrap().send(());
        assert_eq!(
            serde_json::to_value(call.await.unwrap()).unwrap(),
            json!({ "content": [] })
        );
        assert_eq!(*errors.lock(), vec!["stray log line".to_string()]);
        client.close().await;
    }

    #[tokio::test]
    async fn accepts_servers_that_answer_with_an_older_protocol_version() {
        let (client_transport, server) = create_server().await;
        server.set_handler("initialize", |_| {
            Ok(json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "serverInfo": { "name": "old-server", "version": "0.1.0" },
            }))
        });
        let client = McpClient::new(McpClientOptions::new("test-client", "1.0.0"));
        client.connect(client_transport).await.unwrap();
        assert_eq!(client.protocol_version().as_deref(), Some("2024-11-05"));
        client.close().await;

        let (unsupported_transport, unsupported) = create_server().await;
        unsupported.set_handler("initialize", |_| {
            Ok(json!({
                "protocolVersion": "1999-01-01",
                "capabilities": {},
                "serverInfo": { "name": "ancient-server", "version": "0.1.0" },
            }))
        });
        let rejected = McpClient::new(McpClientOptions::new("test-client", "1.0.0"));
        let error = rejected.connect(unsupported_transport).await.unwrap_err();
        assert!(error.to_string().contains("unsupported protocol version"));
        assert_eq!(rejected.connection_state(), ClientState::Closed);
    }

    #[tokio::test]
    async fn defaults_missing_tool_result_content_to_an_empty_list() {
        let (client, server) = connect().await;
        server.set_handler("tools/call", |_| {
            Ok(json!({ "structuredContent": { "ok": true } }))
        });
        assert_eq!(
            serde_json::to_value(
                client
                    .call_tool("structured", None, McpRequestOptions::default())
                    .await
                    .unwrap()
            )
            .unwrap(),
            json!({ "content": [], "structuredContent": { "ok": true } })
        );
        server.set_handler("tools/call", |_| Ok(json!({ "content": "not a list" })));
        assert!(
            client
                .call_tool("broken", None, McpRequestOptions::default())
                .await
                .unwrap_err()
                .to_string()
                .contains("Invalid MCP tools/call result")
        );
        client.close().await;
    }

    // #10416: MCP 2026-07-28 allows any JSON value as structured content.
    #[tokio::test]
    async fn accepts_structured_content_that_is_not_an_object() {
        let (client, server) = connect().await;
        for structured_content in [
            json!([{ "id": 1 }, { "id": 2 }]),
            Value::Null,
            json!("text"),
            json!(3),
            json!(false),
        ] {
            let answer = structured_content.clone();
            server.set_handler("tools/call", move |_| {
                Ok(json!({ "content": [], "structuredContent": answer }))
            });
            assert_eq!(
                serde_json::to_value(
                    client
                        .call_tool("structured", None, McpRequestOptions::default())
                        .await
                        .unwrap()
                )
                .unwrap(),
                json!({ "content": [], "structuredContent": structured_content })
            );
        }
        client.close().await;
    }

    #[tokio::test]
    async fn does_not_send_notifications_cancelled_for_a_timed_out_initialize() {
        let (client_transport, server) = create_server().await;
        server.set_silent_handler("initialize");
        let client = McpClient::new(McpClientOptions {
            request_timeout_ms: Some(5.0),
            ..McpClientOptions::new("test-client", "1.0.0")
        });
        assert!(matches!(
            client.connect(client_transport).await,
            Err(McpTransportError::Timeout(_))
        ));
        settle().await;
        assert!(
            !server
                .messages()
                .iter()
                .any(|message| message["method"] == "notifications/cancelled")
        );
    }

    #[tokio::test]
    async fn notifies_close_listeners_once_when_the_transport_drops() {
        let (client, server) = connect().await;
        let closed = Arc::new(AtomicUsize::new(0));
        let counter = closed.clone();
        let _ = client.on_close(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        server.set_silent_handler("tools/call");
        let pending = client.call_tool("wait", None, McpRequestOptions::default());
        settle().await;
        server.transport.close().await;
        assert!(
            pending
                .await
                .unwrap_err()
                .to_string()
                .contains("MCP connection closed")
        );
        assert_eq!(client.connection_state(), ClientState::Closed);
        client.close().await;
        assert_eq!(closed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn answers_roots_list_and_dispatches_notifications() {
        let (client_transport, server) = create_server().await;
        let client = McpClient::new(McpClientOptions {
            roots: workspace_roots(),
            ..McpClientOptions::new("test-client", "1.0.0")
        });
        client.connect(client_transport).await.unwrap();
        let changed: Arc<Mutex<Vec<Option<Value>>>> = Arc::default();
        let sink = changed.clone();
        let _ = client.on_notification(
            "notifications/tools/list_changed",
            Arc::new(move |params| {
                sink.lock()
                    .push(params.map(pi_durable_rs_js::DropDeep::into_inner))
            }),
        );
        send(
            &server.transport,
            json!({ "jsonrpc": "2.0", "id": "roots", "method": "roots/list" }),
        )
        .await;
        send(
            &server.transport,
            json!({ "jsonrpc": "2.0", "method": "notifications/tools/list_changed" }),
        )
        .await;
        settle().await;
        assert!(server.messages().contains(&json!({
            "jsonrpc": "2.0",
            "id": "roots",
            "result": { "roots": [{ "uri": "file:///workspace", "name": "workspace" }] },
        })));
        assert_eq!(*changed.lock(), vec![None]);
        client.close().await;
    }
}

fn stateless_meta() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientInfo": { "name": "test-client", "version": "1.0.0" },
        "io.modelcontextprotocol/clientCapabilities": { "roots": {} },
    })
}

/// A server that only speaks MCP 2026-07-28: it rejects `initialize` as SDK servers without legacy support do.
async fn create_stateless_server() -> (Arc<InMemoryTransport>, TestServer) {
    let (client_transport, server) = create_server().await;
    server.set_handler("initialize", |_| {
        Err(McpError::new(
            -32022,
            "Unsupported protocol version: 2025-11-25",
            Some(json!({ "supported": ["2026-07-28"], "requested": "2025-11-25" })),
        ))
    });
    server.set_handler("server/discover", |_| {
        Ok(json!({
            "supportedVersions": ["2026-07-28"],
            "capabilities": { "tools": {} },
            "instructions": "Stateless tools.",
            "resultType": "complete",
            "_meta": { "io.modelcontextprotocol/serverInfo": { "name": "stateless-server", "version": "3.0.0" } },
        }))
    });
    (client_transport, server)
}

fn requests_of(server: &TestServer) -> Vec<Value> {
    server
        .messages()
        .into_iter()
        .filter(|message| message.get("method").is_some() && message.get("id").is_some())
        .collect()
}

fn methods_of(requests: &[Value]) -> Vec<String> {
    requests
        .iter()
        .map(|request| request["method"].as_str().unwrap_or_default().to_string())
        .collect()
}

/// A message the client sent with a method, and the headers it asked for.
#[derive(Clone, Debug, PartialEq)]
pub struct Sent {
    pub method: String,
    pub headers: Option<IndexMap<String, String>>,
}

impl Sent {
    fn new(method: &str, headers: Option<Value>) -> Sent {
        Sent {
            method: method.to_string(),
            headers: headers.map(|headers| serde_json::from_value(headers).unwrap()),
        }
    }
}

/// Stands in for HTTP and records the headers the client asks for; the in-memory transport carries none.
struct RecordingTransport {
    inner: Arc<InMemoryTransport>,
    sends_headers: bool,
    sent: Arc<Mutex<Vec<Sent>>>,
}

#[async_trait]
impl McpTransport for RecordingTransport {
    async fn start(&self) -> Result<(), McpTransportError> {
        self.inner.start().await
    }

    async fn send(
        &self,
        message: &JsonRpcMessage,
        options: McpTransportSendOptions,
    ) -> Result<(), McpTransportError> {
        let method = match message {
            JsonRpcMessage::Request(request) => Some(request.method.clone()),
            JsonRpcMessage::Notification(notification) => Some(notification.method.clone()),
            JsonRpcMessage::Response(_) => None,
        };
        if let Some(method) = method {
            self.sent.lock().push(Sent {
                method,
                headers: options.headers,
            });
        }
        self.inner
            .send(message, McpTransportSendOptions::default())
            .await
    }

    async fn close(&self) {
        self.inner.close().await;
    }

    fn on_message(&self, listener: McpTransportMessageListener) -> McpTransportUnsubscribe {
        self.inner.on_message(listener)
    }

    fn on_error(&self, listener: McpTransportErrorListener) -> McpTransportUnsubscribe {
        self.inner.on_error(listener)
    }

    fn on_close(&self, listener: McpTransportCloseListener) -> McpTransportUnsubscribe {
        self.inner.on_close(listener)
    }

    fn sends_headers(&self) -> bool {
        self.sends_headers
    }
}

#[derive(Default)]
struct StatelessOptions {
    protocol: Option<McpProtocolMode>,
    log_level: Option<LoggingLevel>,
    sends_headers: Option<bool>,
    capabilities: Option<ClientCapabilities>,
}

struct StatelessConnection {
    client: Arc<McpClient>,
    server: TestServer,
    sent: Arc<Mutex<Vec<Sent>>>,
}

/// A client connected to `create_stateless_server`.
async fn connect_stateless(options: StatelessOptions) -> StatelessConnection {
    let (client_transport, server) = create_stateless_server().await;
    let sent: Arc<Mutex<Vec<Sent>>> = Arc::default();
    let transport = Arc::new(RecordingTransport {
        inner: client_transport,
        sends_headers: options.sends_headers.unwrap_or(true),
        sent: sent.clone(),
    });
    let client = McpClient::new(McpClientOptions {
        roots: workspace_roots(),
        protocol: options.protocol,
        log_level: options.log_level,
        capabilities: options.capabilities,
        ..McpClientOptions::new("test-client", "1.0.0")
    });
    client.connect(transport).await.unwrap();
    StatelessConnection {
        client: Arc::new(client),
        server,
        sent,
    }
}

mod mcpclient_on_the_stateless_revision_2026_07_28 {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::FutureExt;
    use indexmap::IndexMap;
    use parking_lot::Mutex;
    use pi_durable_rs_mcp::client::{
        McpClient, McpClientOptions, McpExtensionResultAnswer, McpRequestOptions,
    };
    use pi_durable_rs_mcp::protocol::jsonrpc::McpError;
    use pi_durable_rs_mcp::protocol::types::{ClientCapabilities, LoggingLevel, McpProtocolMode};
    use pi_durable_rs_mcp::transports::transport::{McpTransport, McpTransportError};
    use pretty_assertions::assert_eq;
    use serde_json::{Map, Value, json};

    use super::{
        Sent, StatelessConnection, StatelessOptions, connect_stateless, create_server,
        create_stateless_server, methods_of, object, requests_of, stateless_meta,
    };

    fn options() -> McpRequestOptions {
        McpRequestOptions::default()
    }

    fn message<T: std::fmt::Debug>(result: Result<T, McpTransportError>) -> String {
        result.unwrap_err().to_string()
    }

    #[tokio::test]
    async fn asks_with_server_discover_only_when_the_server_rejects_initialize() {
        let StatelessConnection { client, server, .. } = connect_stateless(StatelessOptions {
            log_level: Some(LoggingLevel::Info),
            ..StatelessOptions::default()
        })
        .await;
        assert_eq!(client.protocol_version().as_deref(), Some("2026-07-28"));
        assert_eq!(
            serde_json::to_value(client.server_info()).unwrap(),
            json!({ "name": "stateless-server", "version": "3.0.0" })
        );
        assert_eq!(
            serde_json::to_value(client.server_capabilities()).unwrap(),
            json!({ "tools": {} })
        );
        assert_eq!(client.instructions().as_deref(), Some("Stateless tools."));
        server.set_handler("tools/list", |_| Ok(json!({ "tools": [] })));
        client.list_tools(options()).await.unwrap();
        let requests = requests_of(&server);
        assert_eq!(
            methods_of(&requests),
            ["initialize", "server/discover", "tools/list"]
        );
        // No handshake notification; every request names the version, the client, and the log level.
        assert_eq!(server.messages().len(), requests.len());
        let mut meta = stateless_meta();
        meta["io.modelcontextprotocol/logLevel"] = json!("info");
        assert_eq!(requests[1]["params"], json!({ "_meta": meta }));
        assert_eq!(requests[2]["params"], json!({ "_meta": meta }));
        client.close().await;
    }

    #[tokio::test]
    async fn speaks_only_the_stateless_revision_when_pinned() {
        let StatelessConnection { client, server, .. } = connect_stateless(StatelessOptions {
            protocol: Some(McpProtocolMode::Stateless),
            ..StatelessOptions::default()
        })
        .await;
        assert_eq!(client.protocol_version().as_deref(), Some("2026-07-28"));
        assert_eq!(methods_of(&requests_of(&server)), ["server/discover"]);
        client.close().await;

        let (legacy_transport, legacy) = create_server().await;
        let pinned = McpClient::new(McpClientOptions {
            protocol: Some(McpProtocolMode::Stateless),
            ..McpClientOptions::new("test-client", "1.0.0")
        });
        let error = pinned.connect(legacy_transport).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Method not found: server/discover")
        );
        assert_eq!(methods_of(&requests_of(&legacy)), ["server/discover"]);
    }

    #[tokio::test]
    async fn reports_the_initialize_error_when_server_discover_fails_too() {
        let (client_transport, server) = create_server().await;
        server.set_handler("initialize", |_| {
            Err(McpError::new(-32600, "bad initialize", None))
        });
        let client = McpClient::new(McpClientOptions::new("test-client", "1.0.0"));
        let error = client.connect(client_transport).await.unwrap_err();
        assert!(error.to_string().contains("bad initialize"));
        assert_eq!(
            methods_of(&requests_of(&server)),
            ["initialize", "server/discover"]
        );

        // A server that ignores the request does not hold up the error for longer than the request timeout.
        let (silent_transport, silent) = create_server().await;
        silent.set_handler("initialize", |_| {
            Err(McpError::new(-32600, "bad initialize", None))
        });
        silent.set_silent_handler("server/discover");
        let waiting = McpClient::new(McpClientOptions {
            request_timeout_ms: Some(20.0),
            ..McpClientOptions::new("test-client", "1.0.0")
        });
        let error = waiting.connect(silent_transport).await.unwrap_err();
        assert!(error.to_string().contains("bad initialize"));
    }

    #[tokio::test]
    async fn asks_with_server_discover_when_initialize_is_answered_with_the_stateless_revision() {
        let (client_transport, server) = create_stateless_server().await;
        server.set_handler("initialize", |_| {
            Ok(json!({
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "serverInfo": { "name": "stateless-server", "version": "3.0.0" },
            }))
        });
        let client = McpClient::new(McpClientOptions::new("test-client", "1.0.0"));
        client.connect(client_transport).await.unwrap();
        assert_eq!(client.protocol_version().as_deref(), Some("2026-07-28"));
        let methods: Vec<String> = server
            .messages()
            .iter()
            .map(|message| message["method"].as_str().unwrap_or_default().to_string())
            .collect();
        assert_eq!(methods, ["initialize", "server/discover"]);
        client.close().await;
    }

    #[tokio::test]
    async fn reports_the_server_discover_error_when_the_rejection_proved_a_stateless_server() {
        let (client_transport, server) = create_stateless_server().await;
        server.set_handler("server/discover", |_| {
            Err(McpError::new(
                -32021,
                "Missing required client capability: elicitation",
                None,
            ))
        });
        let client = McpClient::new(McpClientOptions::new("test-client", "1.0.0"));
        let error = client.connect(client_transport).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Missing required client capability: elicitation")
        );
    }

    #[tokio::test]
    async fn reports_the_initialize_rejection_when_the_server_is_gone_after_it() {
        let (client_transport, server) = create_stateless_server().await;
        let transport = server.transport.clone();
        server.set_async_handler("server/discover", move |_| {
            let transport = transport.clone();
            Box::pin(async move {
                transport.close().await;
                std::future::pending().await
            })
        });
        let client = McpClient::new(McpClientOptions::new("test-client", "1.0.0"));
        let error = client.connect(client_transport).await.unwrap_err();
        assert_eq!(error.name(), "McpInitializeRejectedError");
        assert_eq!(
            error.to_string(),
            "Unsupported protocol version: 2025-11-25"
        );
        let McpTransportError::InitializeRejected(error) = error else {
            panic!("not an McpInitializeRejectedError: {error:?}");
        };
        assert!(
            matches!(&*error.rejection, McpTransportError::Mcp(rejection) if rejection.code == -32022)
        );
        assert_eq!(error.discover_error.name(), "McpConnectionClosedError");
    }

    #[tokio::test]
    async fn bounds_the_request_that_opens_the_connection_with_connecttimeoutms() {
        let (client_transport, server) = create_stateless_server().await;
        server.set_silent_handler("server/discover");
        let client = McpClient::new(McpClientOptions {
            protocol: Some(McpProtocolMode::Stateless),
            request_timeout_ms: Some(60_000.0),
            connect_timeout_ms: Some(20.0),
            ..McpClientOptions::new("test-client", "1.0.0")
        });
        let error = client.connect(client_transport).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("MCP request timed out after 20ms")
        );
    }

    #[tokio::test]
    async fn does_not_ask_with_server_discover_when_initialize_fails_without_an_answer() {
        let (client_transport, server) = create_server().await;
        server.set_silent_handler("initialize");
        let client = McpClient::new(McpClientOptions {
            request_timeout_ms: Some(5.0),
            ..McpClientOptions::new("test-client", "1.0.0")
        });
        assert!(matches!(
            client.connect(client_transport).await,
            Err(McpTransportError::Timeout(_))
        ));
        assert_eq!(methods_of(&requests_of(&server)), ["initialize"]);
    }

    #[tokio::test]
    async fn rejects_a_discover_result_without_this_client_s_version() {
        let (client_transport, server) = create_stateless_server().await;
        server.set_handler("server/discover", |_| {
            Ok(json!({ "supportedVersions": ["2027-01-01"], "capabilities": {} }))
        });
        let client = McpClient::new(McpClientOptions {
            protocol: Some(McpProtocolMode::Stateless),
            ..McpClientOptions::new("test-client", "1.0.0")
        });
        let error = client.connect(client_transport).await.unwrap_err();
        assert!(
            error.to_string().contains(
                "MCP server supports none of this client's protocol versions: 2027-01-01"
            )
        );
    }

    #[tokio::test]
    async fn answers_input_requests_and_sends_the_request_again_until_it_completes() {
        let StatelessConnection { client, server, .. } =
            connect_stateless(StatelessOptions::default()).await;
        server.set_handler("tools/call", |request| {
            let params = &request["params"];
            if params.get("requestState").is_none() {
                return Ok(json!({
                    "resultType": "input_required",
                    "inputRequests": { "roots": { "method": "roots/list" } },
                    "requestState": "state-1",
                }));
            }
            Ok(json!({
                "resultType": "complete",
                "content": [{ "type": "text", "text": pi_durable_rs_js::stringify(&params["inputResponses"]) }],
            }))
        });
        let result = client
            .call_tool("needs-roots", Some(object(json!({ "a": 1 }))), options())
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(result.content()).unwrap(),
            json!([{
                "type": "text",
                "text": pi_durable_rs_js::stringify(&json!({ "roots": { "roots": [{ "uri": "file:///workspace", "name": "workspace" }] } })),
            }])
        );
        let calls: Vec<Value> = requests_of(&server)
            .into_iter()
            .filter(|request| request["method"] == "tools/call")
            .collect();
        assert_eq!(
            calls
                .iter()
                .map(|request| request["params"].clone())
                .collect::<Vec<_>>(),
            vec![
                json!({ "name": "needs-roots", "arguments": { "a": 1 }, "_meta": stateless_meta() }),
                json!({
                    "name": "needs-roots",
                    "arguments": { "a": 1 },
                    "inputResponses": { "roots": { "roots": [{ "uri": "file:///workspace", "name": "workspace" }] } },
                    "requestState": "state-1",
                    "_meta": stateless_meta(),
                }),
            ]
        );
        // Every attempt is a new request.
        assert_ne!(calls[0]["id"], calls[1]["id"]);
        client.close().await;
    }

    #[tokio::test]
    async fn fails_requests_that_ask_for_input_the_client_does_not_provide_or_that_never_complete()
    {
        let StatelessConnection { client, server, .. } =
            connect_stateless(StatelessOptions::default()).await;
        server.set_handler("tools/call", |request| {
            Ok(if request["params"]["name"] == "form" {
                json!({ "resultType": "input_required", "inputRequests": { "form": { "method": "elicitation/create", "params": {} } } })
            } else {
                json!({ "resultType": "input_required", "requestState": "again" })
            })
        });
        assert!(
            message(client.call_tool("form", None, options()).await).contains(
                "MCP server asked for input this client does not provide: elicitation/create"
            )
        );
        assert!(
            message(client.call_tool("loop", None, options()).await)
                .contains("MCP tools/call still asks for input after 16 rounds")
        );
        server.set_handler("tools/list", |_| {
            Ok(json!({ "resultType": "input_required", "requestState": "x" }))
        });
        assert!(
            message(client.list_tools(options()).await)
                .contains("MCP tools/list result asks for input, which it may not")
        );
        server.set_handler("tools/list", |_| {
            Ok(json!({ "resultType": "task", "tools": [] }))
        });
        assert!(
            message(client.list_tools(options()).await)
                .contains("Unsupported MCP tools/list result type: task")
        );
        server.set_handler("tools/list", |_| {
            Ok(json!({ "resultType": 1, "tools": [] }))
        });
        assert!(
            message(client.list_tools(options()).await)
                .contains("Unsupported MCP tools/list result type: 1")
        );
        server.set_handler("tools/call", |_| {
            Ok(json!({ "resultType": "upload_required", "uploads": [], "requestState": "s" }))
        });
        assert!(
            message(client.call_tool("upload", None, options()).await)
                .contains("Unsupported MCP tools/call result type: upload_required")
        );
        client.close().await;
    }

    #[tokio::test]
    async fn declares_extensions_and_reads_the_server_s() {
        let extensions = json!({ "io.modelcontextprotocol/files": { "upload": {} } });
        let StatelessConnection { client, server, .. } = connect_stateless(StatelessOptions {
            capabilities: Some(ClientCapabilities {
                extensions: Some(serde_json::from_value(extensions.clone()).unwrap()),
                ..ClientCapabilities::default()
            }),
            ..StatelessOptions::default()
        })
        .await;
        server.set_handler("tools/list", |_| Ok(json!({ "tools": [] })));
        client.list_tools(options()).await.unwrap();
        let mut meta = stateless_meta();
        meta["io.modelcontextprotocol/clientCapabilities"] =
            json!({ "extensions": extensions, "roots": {} });
        assert_eq!(
            requests_of(&server).last().unwrap()["params"],
            json!({ "_meta": meta })
        );
        client.close().await;

        let (client_transport, advertising) = create_stateless_server().await;
        advertising.set_handler("server/discover", |_| {
            Ok(json!({
                "supportedVersions": ["2026-07-28"],
                "capabilities": { "tools": {}, "extensions": { "io.modelcontextprotocol/files": { "maxInlineBytes": 1024 } } },
            }))
        });
        let discovering = McpClient::new(McpClientOptions {
            protocol: Some(McpProtocolMode::Stateless),
            ..McpClientOptions::new("test-client", "1.0.0")
        });
        discovering.connect(client_transport).await.unwrap();
        assert_eq!(
            discovering
                .server_capabilities()
                .unwrap()
                .extensions()
                .cloned(),
            Some(json!({ "io.modelcontextprotocol/files": { "maxInlineBytes": 1024 } }))
        );
        discovering.close().await;
    }

    #[tokio::test]
    async fn answers_extension_results_with_onextensionresult_and_sends_the_same_request_again() {
        let StatelessConnection {
            client,
            server,
            sent,
        } = connect_stateless(StatelessOptions::default()).await;
        server.set_handler("tools/list", |_| {
            Ok(json!({
                "tools": [{
                    "name": "save",
                    "inputSchema": { "type": "object", "properties": { "folder": { "type": "string", "x-mcp-header": "Folder" } } },
                }],
            }))
        });
        client.list_tools(options()).await.unwrap();
        let upload = json!({ "resultType": "upload_required", "uploads": [{ "fileId": "f1" }], "requestState": "uploaded" });
        let answer = upload.clone();
        server.set_handler("tools/call", move |request| {
            let params = &request["params"];
            match params.get("requestState") {
                None => Ok(answer.clone()),
                // A later round of the same request may still ask for input.
                Some(state) if state == "uploaded" => Ok(json!({
                    "resultType": "input_required",
                    "inputRequests": { "roots": { "method": "roots/list" } },
                    "requestState": "r",
                })),
                Some(_) => Ok(json!({ "content": [{ "type": "text", "text": "saved" }] })),
            }
        });
        let args = json!({ "folder": "docs", "file": { "id": "f1", "mimeType": "text/plain", "size": 3 } });
        let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
        let sink = seen.clone();
        let result = client
            .call_tool(
                "save",
                Some(object(args.clone())),
                McpRequestOptions {
                    on_extension_result: Some(Arc::new(move |result, _| {
                        sink.lock().push(Value::Object(result.into_inner()));
                        async {
                            Ok(McpExtensionResultAnswer {
                                request_state: "uploaded".to_string(),
                            })
                        }
                        .boxed()
                    })),
                    ..options()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(result.content()).unwrap(),
            json!([{ "type": "text", "text": "saved" }])
        );
        assert_eq!(*seen.lock(), vec![upload]);

        let calls: Vec<Value> = requests_of(&server)
            .into_iter()
            .filter(|request| request["method"] == "tools/call")
            .collect();
        assert_eq!(
            calls
                .iter()
                .map(|request| request["params"].clone())
                .collect::<Vec<_>>(),
            vec![
                json!({ "name": "save", "arguments": args, "_meta": stateless_meta() }),
                json!({ "name": "save", "arguments": args, "requestState": "uploaded", "_meta": stateless_meta() }),
                json!({
                    "name": "save",
                    "arguments": args,
                    "inputResponses": { "roots": { "roots": [{ "uri": "file:///workspace", "name": "workspace" }] } },
                    "requestState": "r",
                    "_meta": stateless_meta(),
                }),
            ]
        );
        let ids: std::collections::HashSet<String> = calls
            .iter()
            .map(|request| request["id"].to_string())
            .collect();
        assert_eq!(ids.len(), 3);
        let headers: IndexMap<String, String> =
            IndexMap::from([("Mcp-Param-Folder".to_string(), "docs".to_string())]);
        let sent = sent.lock().clone();
        assert_eq!(
            sent[sent.len() - 3..]
                .iter()
                .map(|entry| entry.headers.clone())
                .collect::<Vec<_>>(),
            vec![Some(headers.clone()), Some(headers.clone()), Some(headers)]
        );
        client.close().await;
    }

    #[tokio::test]
    async fn does_not_send_the_request_again_when_the_handler_throws_or_the_next_attempt_fails() {
        let StatelessConnection { client, server, .. } =
            connect_stateless(StatelessOptions::default()).await;
        server.set_async_handler("tools/call", |request| {
            if request["params"].get("requestState").is_none() {
                Box::pin(async {
                    Ok(json!({ "resultType": "upload_required", "uploads": [], "requestState": "s" }))
                })
            } else {
                Box::pin(std::future::pending())
            }
        });
        let tool_calls = || {
            requests_of(&server)
                .iter()
                .filter(|request| request["method"] == "tools/call")
                .count()
        };
        let error = client
            .call_tool(
                "save",
                Some(object(json!({}))),
                McpRequestOptions {
                    on_extension_result: Some(Arc::new(|_, _| {
                        async { Err(McpTransportError::message("upload failed")) }.boxed()
                    })),
                    ..options()
                },
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("upload failed"));
        assert_eq!(tool_calls(), 1);

        // The outcome of an attempt that gets no answer is unknown: the tool may have run.
        let answered = Arc::new(AtomicUsize::new(0));
        let counter = answered.clone();
        let result = client
            .call_tool(
                "save",
                Some(object(json!({}))),
                McpRequestOptions {
                    timeout_ms: Some(20.0),
                    on_extension_result: Some(Arc::new(move |_, _| {
                        counter.fetch_add(1, Ordering::SeqCst);
                        async {
                            Ok(McpExtensionResultAnswer {
                                request_state: "s".to_string(),
                            })
                        }
                        .boxed()
                    })),
                    ..options()
                },
            )
            .await;
        assert!(matches!(result, Err(McpTransportError::Timeout(_))));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(tool_calls(), 3);
        client.close().await;
    }

    #[tokio::test]
    async fn mirrors_x_mcp_header_arguments_into_headers_and_leaves_out_tools_with_invalid_annotations()
     {
        let StatelessConnection {
            client,
            server,
            sent,
        } = connect_stateless(StatelessOptions::default()).await;
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = errors.clone();
        let _ = client.on_error(Arc::new(move |error| sink.lock().push(error.to_string())));
        let region_tool = json!({
            "name": "deploy",
            "inputSchema": { "type": "object", "properties": { "region": { "type": "string", "x-mcp-header": "Region" } } },
        });
        let invalid_tool = json!({
            "name": "broken",
            "inputSchema": { "type": "object", "properties": { "data": { "type": "object", "x-mcp-header": "Data" } } },
        });
        server.set_handler("tools/list", move |_| {
            Ok(json!({ "tools": [region_tool, invalid_tool] }))
        });
        let names: Vec<String> = client
            .list_tools(options())
            .await
            .unwrap()
            .into_iter()
            .map(|tool| tool.name().to_string())
            .collect();
        assert_eq!(names, ["deploy"]);
        assert_eq!(
            *errors.lock(),
            vec![
                "Excluded MCP tool \"broken\": x-mcp-header \"Data\" must be on a string, integer, or boolean property"
                    .to_string()
            ]
        );

        server.set_handler("tools/call", |_| Ok(json!({ "content": [] })));
        client
            .call_tool(
                "deploy",
                Some(object(json!({ "region": "us-west1" }))),
                options(),
            )
            .await
            .unwrap();
        assert_eq!(
            sent.lock().last().cloned(),
            Some(Sent::new(
                "tools/call",
                Some(json!({ "Mcp-Param-Region": "us-west1" }))
            ))
        );
        client.close().await;
    }

    #[tokio::test]
    async fn keeps_tools_with_invalid_x_mcp_header_annotations_on_transports_without_headers() {
        let StatelessConnection {
            client,
            server,
            sent,
        } = connect_stateless(StatelessOptions {
            sends_headers: Some(false),
            ..StatelessOptions::default()
        })
        .await;
        let tool = json!({
            "name": "broken",
            "inputSchema": { "type": "object", "properties": { "data": { "type": "object", "x-mcp-header": "Data" } } },
        });
        server.set_handler("tools/list", move |_| Ok(json!({ "tools": [tool] })));
        let names: Vec<String> = client
            .list_tools(options())
            .await
            .unwrap()
            .into_iter()
            .map(|listed| listed.name().to_string())
            .collect();
        assert_eq!(names, ["broken"]);
        server.set_handler("tools/call", |_| Ok(json!({ "content": [] })));
        client
            .call_tool("broken", Some(object(json!({ "data": {} }))), options())
            .await
            .unwrap();
        assert_eq!(
            sent.lock().last().cloned(),
            Some(Sent::new("tools/call", None))
        );
        client.close().await;
    }

    #[tokio::test]
    async fn pings_with_server_discover_as_the_stateless_revision_has_no_ping() {
        let StatelessConnection { client, server, .. } =
            connect_stateless(StatelessOptions::default()).await;
        client.ping(options()).await.unwrap();
        assert_eq!(
            requests_of(&server).last().unwrap()["method"],
            "server/discover"
        );
        client.close().await;
    }

    #[tokio::test]
    async fn lists_the_tools_again_and_retries_once_when_the_server_reports_mismatching_headers() {
        let StatelessConnection {
            client,
            server,
            sent,
        } = connect_stateless(StatelessOptions::default()).await;
        server.set_handler("tools/list", |_| {
            Ok(json!({
                "tools": [{
                    "name": "deploy",
                    "inputSchema": { "type": "object", "properties": { "region": { "type": "string", "x-mcp-header": "Region" } } },
                }],
            }))
        });
        let calls = Arc::new(AtomicUsize::new(0));
        server.set_handler("tools/call", move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
                return Err(McpError::new(
                    -32020,
                    "Header mismatch: Mcp-Param-Region",
                    None,
                ));
            }
            Ok(json!({ "content": [{ "type": "text", "text": "ok" }] }))
        });
        // Called before the tools were listed: no bindings yet.
        let args: Map<String, Value> = object(json!({ "region": "eu" }));
        assert_eq!(
            serde_json::to_value(
                client
                    .call_tool("deploy", Some(args.clone()), options())
                    .await
                    .unwrap()
            )
            .unwrap(),
            json!({ "content": [{ "type": "text", "text": "ok" }] })
        );
        let sent = sent.lock().clone();
        let last = sent[sent.len() - 3..].to_vec();
        assert_eq!(
            last,
            vec![
                Sent::new("tools/call", None),
                Sent::new("tools/list", None),
                Sent::new("tools/call", Some(json!({ "Mcp-Param-Region": "eu" }))),
            ]
        );

        server.set_handler("tools/call", |_| {
            Err(McpError::new(-32020, "Header mismatch", None))
        });
        assert!(
            client
                .call_tool("deploy", Some(args), options())
                .await
                .unwrap_err()
                .to_string()
                .contains("Header mismatch")
        );
        client.close().await;
    }
}

mod mcpclient_subscriptions_2026_07_28 {
    use std::sync::Arc;

    use parking_lot::Mutex;
    use pi_durable_rs_mcp::client::{McpListenOptions, McpRequestOptions};
    use pi_durable_rs_mcp::protocol::types::SubscriptionFilter;
    use pi_durable_rs_mcp::transports::transport::McpTransport;
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};

    use super::{
        StatelessConnection, StatelessOptions, connect, connect_stateless, send, stateless_meta,
        wait_for,
    };

    struct Listening {
        connection: StatelessConnection,
        listens: Arc<Mutex<Vec<Value>>>,
    }

    /// A stateless server whose `subscriptions/listen` acknowledges with `agreed` and stays open.
    async fn listening(agreed: Value) -> Listening {
        let connection = connect_stateless(StatelessOptions::default()).await;
        let listens: Arc<Mutex<Vec<Value>>> = Arc::default();
        let recorded = listens.clone();
        let transport = connection.server.transport.clone();
        connection
            .server
            .set_async_handler("subscriptions/listen", move |request| {
                recorded.lock().push(request.clone());
                let transport = transport.clone();
                let agreed = agreed.clone();
                Box::pin(async move {
                    send(
                        &transport,
                        json!({
                            "jsonrpc": "2.0",
                            "method": "notifications/subscriptions/acknowledged",
                            "params": { "_meta": { "io.modelcontextprotocol/subscriptionId": request["id"] }, "notifications": agreed },
                        }),
                    )
                    .await;
                    std::future::pending().await
                })
            });
        Listening {
            connection,
            listens,
        }
    }

    fn tools_list_changed() -> SubscriptionFilter {
        SubscriptionFilter {
            tools_list_changed: Some(true),
            ..SubscriptionFilter::default()
        }
    }

    #[tokio::test]
    async fn opens_a_stream_delivers_its_notifications_and_ends_it_when_closed() {
        let Listening {
            connection: StatelessConnection { client, server, .. },
            listens,
        } = listening(json!({ "toolsListChanged": true, "bogus": 1 })).await;
        let changed: Arc<Mutex<Vec<Option<Value>>>> = Arc::default();
        let sink = changed.clone();
        let _ = client.on_notification(
            "notifications/tools/list_changed",
            Arc::new(move |params| {
                sink.lock()
                    .push(params.map(pi_durable_rs_js::DropDeep::into_inner))
            }),
        );
        let subscription = client
            .listen(
                SubscriptionFilter {
                    tools_list_changed: Some(true),
                    prompts_list_changed: Some(true),
                    ..SubscriptionFilter::default()
                },
                McpListenOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&subscription.notifications).unwrap(),
            json!({ "toolsListChanged": true })
        );
        let listen = listens.lock()[0].clone();
        assert_eq!(
            listen["params"],
            json!({
                "notifications": { "toolsListChanged": true, "promptsListChanged": true },
                "_meta": stateless_meta(),
            })
        );

        let meta = json!({ "io.modelcontextprotocol/subscriptionId": listen["id"] });
        send(
            &server.transport,
            json!({
                "jsonrpc": "2.0",
                "method": "notifications/tools/list_changed",
                "params": { "_meta": meta },
            }),
        )
        .await;
        wait_for(|| changed.lock().contains(&Some(json!({ "_meta": meta })))).await;

        subscription.close();
        subscription.closed.clone().await.unwrap();
        // Over stdio, a client ends a subscription with notifications/cancelled.
        wait_for(|| {
            server.messages().iter().any(|message| {
                message["method"] == "notifications/cancelled"
                    && message["params"]["requestId"] == listen["id"]
            })
        })
        .await;
        client.close().await;
    }

    #[tokio::test]
    async fn ends_when_the_server_ends_it_with_a_result_or_notifications_cancelled() {
        let Listening {
            connection: StatelessConnection { client, server, .. },
            listens,
        } = listening(json!({ "toolsListChanged": true })).await;
        let first = client
            .listen(tools_list_changed(), McpListenOptions::default())
            .await
            .unwrap();
        let first_id = listens.lock()[0]["id"].clone();
        send(
            &server.transport,
            json!({ "jsonrpc": "2.0", "id": first_id, "result": { "resultType": "complete" } }),
        )
        .await;
        assert!(first.closed.clone().await.is_ok());

        let second = client
            .listen(tools_list_changed(), McpListenOptions::default())
            .await
            .unwrap();
        let second_id = listens.lock()[1]["id"].clone();
        send(
            &server.transport,
            json!({
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": second_id, "reason": "shutdown" },
            }),
        )
        .await;
        assert!(second.closed.clone().await.is_ok());
        // The client does not cancel a subscription the server already ended.
        assert!(!server.messages().iter().any(|message| {
            message["method"] == "notifications/cancelled"
                && message["params"]["requestId"] == second_id
        }));
        client.close().await;
    }

    #[tokio::test]
    async fn fails_when_the_stream_ends_before_it_is_acknowledged_or_the_connection_closes() {
        let StatelessConnection { client, server, .. } =
            connect_stateless(StatelessOptions::default()).await;
        server.set_handler("subscriptions/listen", |_| {
            Ok(json!({ "resultType": "complete" }))
        });
        assert!(
            client
                .listen(tools_list_changed(), McpListenOptions::default())
                .await
                .unwrap_err()
                .to_string()
                .contains("MCP subscription ended before the server acknowledged it")
        );

        let open = listening(json!({ "toolsListChanged": true })).await;
        let subscription = open
            .connection
            .client
            .listen(tools_list_changed(), McpListenOptions::default())
            .await
            .unwrap();
        open.connection.server.transport.close().await;
        assert!(
            subscription
                .closed
                .clone()
                .await
                .unwrap_err()
                .to_string()
                .contains("MCP connection closed")
        );
        client.close().await;
    }

    #[tokio::test]
    async fn is_only_for_servers_on_the_stateless_revision() {
        let (client, _server) = connect().await;
        assert!(
            client
                .listen(tools_list_changed(), McpListenOptions::default())
                .await
                .unwrap_err()
                .to_string()
                .contains("subscriptions/listen needs a server on the stateless revision")
        );
        let _ = McpRequestOptions::default();
        client.close().await;
    }
}

/// The results the client returns keep the server's object as sent, the methods start their work at the call, and
/// requests racing a close on another thread settle.
mod mcpclient_as_typescript_s_casts_and_synchronous_starts {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use parking_lot::Mutex;
    use pi_durable_rs_js::AbortController;
    use pi_durable_rs_js::abort::AbortReason;
    use pi_durable_rs_mcp::client::{
        ClientState, McpClient, McpClientOptions, McpHandlerContext, McpRequestOptions,
    };
    use pi_durable_rs_mcp::protocol::content::{ContentAnnotations, ResourceContents, Role};
    use pi_durable_rs_mcp::protocol::jsonrpc::JsonRpcMessage;
    use pi_durable_rs_mcp::protocol::types::{ToolAnnotations, ToolExecution};
    use pi_durable_rs_mcp::testing::InMemoryTransport;
    use pi_durable_rs_mcp::transports::transport::{
        McpTransport, McpTransportCloseListener, McpTransportError, McpTransportErrorListener,
        McpTransportMessageListener, McpTransportSendOptions, McpTransportUnsubscribe,
    };
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};

    use super::{connect, create_server, message, object, send, settle};

    /// Answers every request of `method` with `result`.
    async fn connect_answering(method: &str, result: Value) -> (Arc<McpClient>, super::TestServer) {
        let (client, server) = connect().await;
        server.set_handler(method, move |_| Ok(result.clone()));
        (client, server)
    }

    #[tokio::test]
    async fn keeps_every_member_of_a_tool_result_and_reads_is_error_as_javascript_does() {
        let sent = json!({
            "content": [{ "type": "text", "text": "x" }],
            "isError": "true",
            "x-extension": { "a": 1 },
            "_meta": "not an object",
        });
        let (client, server) = connect_answering("tools/call", sent.clone()).await;
        let result = client
            .call_tool("t", None, McpRequestOptions::default())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&result).unwrap(), sent);
        assert!(result.is_error());
        assert_eq!(result.meta(), None);
        for (is_error, failed) in [
            (json!(1), true),
            (json!(true), true),
            (json!(0), false),
            (json!(""), false),
            (json!(null), false),
        ] {
            let answer = json!({ "content": [], "isError": is_error });
            server.set_handler("tools/call", move |_| Ok(answer.clone()));
            let result = client
                .call_tool("t", None, McpRequestOptions::default())
                .await
                .unwrap();
            assert_eq!(result.is_error(), failed, "isError {is_error}");
        }
        client.close().await;
    }

    #[tokio::test]
    async fn keeps_every_member_of_the_tools_it_lists() {
        let tool = json!({
            "name": "t",
            "title": 5,
            "description": null,
            "inputSchema": { "type": "object" },
            "outputSchema": "not an object",
            "icons": [{ "src": "https://example.com/t.png" }],
            "annotations": { "title": 5, "readOnlyHint": true },
            "execution": { "taskSupport": "sometimes" },
        });
        let (client, _server) =
            connect_answering("tools/list", json!({ "tools": [tool.clone()] })).await;
        let tools = client
            .list_tools(McpRequestOptions::default())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&tools).unwrap(), json!([tool]));
        let listed = &tools[0];
        assert_eq!(listed.title(), None);
        assert_eq!(listed.description(), None);
        assert_eq!(listed.output_schema(), None);
        assert_eq!(
            listed.annotations(),
            Some(ToolAnnotations {
                read_only_hint: Some(true),
                ..ToolAnnotations::default()
            })
        );
        assert_eq!(listed.execution(), Some(ToolExecution::default()));
        client.close().await;
    }

    #[tokio::test]
    async fn keeps_every_member_of_the_resources_and_templates_it_lists() {
        let resource = json!({
            "uri": "file:///a",
            "size": "big",
            "mimeType": 3,
            "annotations": { "audience": ["user", "robot"], "priority": 1 },
            "_meta": 5,
            "x-extension": true,
        });
        let template = json!({
            "uriTemplate": "repo://{name}",
            "title": false,
            "annotations": { "audience": ["assistant"], "lastModified": 7 },
        });
        let (client, server) =
            connect_answering("resources/list", json!({ "resources": [resource.clone()] })).await;
        server.set_handler("resources/templates/list", move |_| {
            Ok(json!({ "resourceTemplates": [template.clone()] }))
        });
        let resources = client
            .list_resources(McpRequestOptions::default())
            .await
            .unwrap();
        let mut named = resource.clone();
        named["name"] = json!("file:///a");
        assert_eq!(serde_json::to_value(&resources).unwrap(), json!([named]));
        assert_eq!(resources[0].size(), None);
        assert_eq!(resources[0].mime_type(), None);
        assert_eq!(resources[0].meta(), None);
        assert_eq!(
            resources[0].annotations(),
            Some(ContentAnnotations {
                priority: Some(1.0),
                ..ContentAnnotations::default()
            })
        );
        let templates = client
            .list_resource_templates(McpRequestOptions::default())
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&templates).unwrap(),
            json!([{
                "uriTemplate": "repo://{name}",
                "title": false,
                "annotations": { "audience": ["assistant"], "lastModified": 7 },
                "name": "repo://{name}",
            }])
        );
        assert_eq!(templates[0].title(), None);
        assert_eq!(
            templates[0].annotations(),
            Some(ContentAnnotations {
                audience: Some(vec![Role::Assistant]),
                ..ContentAnnotations::default()
            })
        );
        client.close().await;
    }

    #[tokio::test]
    async fn keeps_every_member_of_a_read_resource_result() {
        let sent = json!({
            "contents": [{ "uri": "file:///a", "text": "hello", "blob": "aGk=", "mimeType": 1, "x": 2 }],
            "_meta": "not an object",
            "x-extension": [1],
        });
        let (client, _server) = connect_answering("resources/read", sent.clone()).await;
        let result = client
            .read_resource("file:///a", McpRequestOptions::default())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&result).unwrap(), sent);
        assert_eq!(result.meta(), None);
        assert!(matches!(
            &result.contents()[..],
            [ResourceContents::Text(text)] if text.text == "hello" && text.mime_type.is_none()
        ));
        client.close().await;
    }

    #[tokio::test]
    async fn keeps_every_member_of_the_initialize_result_and_the_server_info() {
        let server_info = json!({
            "name": "s",
            "version": "1",
            "title": 3,
            "websiteUrl": "https://example.com",
            "icons": [],
        });
        let sent = json!({
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "serverInfo": server_info,
            "_meta": { "trace": "t" },
            "x-extension": 1,
        });
        let (transport, server) = create_server().await;
        let answer = sent.clone();
        server.set_handler("initialize", move |_| Ok(answer.clone()));
        let client = McpClient::new(McpClientOptions::new("test-client", "1.0.0"));
        let result = client.connect(transport).await.unwrap();
        assert_eq!(serde_json::to_value(&result).unwrap(), sent);
        assert_eq!(result.meta(), json!({ "trace": "t" }).as_object());
        let info = client.server_info().unwrap();
        assert_eq!(serde_json::to_value(&info).unwrap(), server_info);
        assert_eq!(
            (info.name(), info.version(), info.title()),
            ("s", "1", None)
        );
        client.close().await;
    }

    #[tokio::test]
    async fn passes_on_progress_the_notification_params_as_sent() {
        let (client, server) = connect().await;
        let transport = server.transport.clone();
        server.set_async_handler("tools/call", move |request| {
            let token = request["params"]["_meta"]["progressToken"].clone();
            let transport = transport.clone();
            Box::pin(async move {
                send(
                    &transport,
                    json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/progress",
                        "params": {
                            "progressToken": token,
                            "progress": 1,
                            "total": "many",
                            "message": 5,
                            "_meta": { "step": "a" },
                            "x-extension": true,
                        },
                    }),
                )
                .await;
                Ok(json!({ "content": [] }))
            })
        });
        let progress: Arc<Mutex<Vec<Value>>> = Arc::default();
        let sink = progress.clone();
        client
            .call_tool(
                "slow",
                None,
                McpRequestOptions {
                    on_progress: Some(Arc::new(move |progress| {
                        assert_eq!(progress.total(), None);
                        assert_eq!(progress.message(), None);
                        sink.lock().push(progress.into());
                    })),
                    ..McpRequestOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            *progress.lock(),
            vec![json!({
                "progressToken": 2,
                "progress": 1,
                "total": "many",
                "message": 5,
                "_meta": { "step": "a" },
                "x-extension": true,
            })]
        );
        client.close().await;
    }

    #[tokio::test]
    async fn sends_the_request_and_its_cancellation_when_the_signal_aborts_before_the_first_poll() {
        let (client, server) = connect().await;
        server.set_silent_handler("tools/call");
        let controller = AbortController::new();
        let call = client.call_tool(
            "wait",
            None,
            McpRequestOptions {
                signal: Some(controller.signal().clone()),
                ..McpRequestOptions::default()
            },
        );
        controller.abort(Some(AbortReason::value("stop")));
        settle().await;
        let methods: Vec<Value> = server
            .messages()
            .into_iter()
            .skip(2)
            .map(|message| {
                json!([
                    message["method"],
                    message.get("id"),
                    message["params"]["requestId"]
                ])
            })
            .collect();
        assert_eq!(
            methods,
            vec![
                json!(["tools/call", 2, null]),
                json!(["notifications/cancelled", null, 2]),
            ]
        );
        assert!(matches!(call.await, Err(McpTransportError::Abort(_))));
        client.close().await;
    }

    #[tokio::test]
    async fn assigns_request_ids_in_the_order_of_the_calls() {
        let (client, server) = connect().await;
        server.set_handler("tools/call", |request| {
            Ok(json!({ "content": [], "structuredContent": request["id"] }))
        });
        let first = client.call_tool("a", None, McpRequestOptions::default());
        let second = client.call_tool("b", None, McpRequestOptions::default());
        let second = second.await.unwrap();
        let first = first.await.unwrap();
        assert_eq!(first.structured_content(), Some(&json!(2)));
        assert_eq!(second.structured_content(), Some(&json!(3)));
        client.close().await;
    }

    #[tokio::test]
    async fn connects_and_closes_at_the_call() {
        let (transport, _server) = create_server().await;
        let client = McpClient::new(McpClientOptions::new("test-client", "1.0.0"));
        let connecting = client.connect(transport);
        assert_eq!(client.connection_state(), ClientState::Connecting);
        connecting.await.unwrap();
        let pending = client.request("wait", None, McpRequestOptions::default());
        let closing = client.close();
        assert_eq!(client.connection_state(), ClientState::Closed);
        assert!(
            pending
                .await
                .unwrap_err()
                .to_string()
                .contains("MCP connection closed")
        );
        closing.await;
    }

    /// Runs `left` and `right` on two threads that start them at the same moment, the one `delay` names after
    /// its turns of a spin loop (`left` for a positive one, `right` for a negative one), so that a test that
    /// sweeps `delay` meets the interleavings around a window.
    fn race<L: Send + 'static, R: Send + 'static>(
        delay: isize,
        left: impl FnOnce() -> L + Send + 'static,
        right: impl FnOnce() -> R + Send + 'static,
    ) -> (L, R) {
        let arrived = Arc::new(AtomicUsize::new(0));
        let start = |arrived: &AtomicUsize, turns: isize| {
            arrived.fetch_add(1, Ordering::SeqCst);
            while arrived.load(Ordering::SeqCst) < 2 {
                std::hint::spin_loop();
            }
            for _ in 0..turns.max(0) {
                std::hint::spin_loop();
            }
        };
        let other = arrived.clone();
        let right = std::thread::spawn(move || {
            start(&other, -delay);
            right()
        });
        start(&arrived, delay);
        let left = left();
        (left, right.join().unwrap())
    }

    /// The delays the race tests sweep: 400 races, from `right` well after `left` to `left` well after `right`.
    fn delays() -> impl Iterator<Item = isize> {
        (-200..200).map(|delay| delay * 10)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_racing_close_on_another_thread_fails_or_is_rejected_by_the_close() {
        for delay in delays() {
            let (client, server) = connect().await;
            server.set_silent_handler("wait");
            let (requesting, closing) = (client.clone(), client.clone());
            let (request, closed) = race(
                delay,
                move || {
                    requesting.request(
                        "wait",
                        None,
                        McpRequestOptions {
                            timeout_ms: Some(f64::INFINITY),
                            ..McpRequestOptions::default()
                        },
                    )
                },
                move || closing.close(),
            );
            let settled = tokio::time::timeout(Duration::from_secs(5), request).await;
            assert!(matches!(
                settled,
                Ok(Err(McpTransportError::ConnectionClosed(_)))
            ));
            closed.await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_signal_aborting_on_another_thread_cancels_only_a_request_already_sent() {
        for delay in delays() {
            let (client, server) = connect().await;
            server.set_silent_handler("wait");
            let controller = AbortController::new();
            let signal = controller.signal().clone();
            let requesting = client.clone();
            let (request, ()) = race(
                delay,
                move || {
                    requesting.request(
                        "wait",
                        None,
                        McpRequestOptions {
                            signal: Some(signal),
                            ..McpRequestOptions::default()
                        },
                    )
                },
                move || controller.abort(Some(AbortReason::value("stop"))),
            );
            assert!(matches!(request.await, Err(McpTransportError::Abort(_))));
            // The server gets messages in the order they were sent, so the marker comes after what the race sent.
            client.notify("marker", None).await.unwrap();
            let delivered = async {
                while !server
                    .messages()
                    .last()
                    .is_some_and(|last| last["method"] == "marker")
                {
                    tokio::time::sleep(Duration::from_micros(100)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(5), delivered)
                .await
                .unwrap();
            let methods: Vec<Value> = server
                .messages()
                .into_iter()
                .skip(2)
                .map(|message| message["method"].clone())
                .collect();
            assert!(
                methods == [json!("marker")]
                    || methods
                        == [
                            json!("wait"),
                            json!("notifications/cancelled"),
                            json!("marker")
                        ],
                "{methods:?}"
            );
            client.close().await;
        }
    }

    /// The in-memory transport, with the client's message listener at hand to deliver messages on any thread.
    struct InjectingTransport {
        inner: Arc<InMemoryTransport>,
        listener: Mutex<Option<McpTransportMessageListener>>,
    }

    #[async_trait]
    impl McpTransport for InjectingTransport {
        async fn start(&self) -> Result<(), McpTransportError> {
            self.inner.start().await
        }

        async fn send(
            &self,
            message: &JsonRpcMessage,
            options: McpTransportSendOptions,
        ) -> Result<(), McpTransportError> {
            self.inner.send(message, options).await
        }

        async fn close(&self) {
            self.inner.close().await;
        }

        fn on_message(&self, listener: McpTransportMessageListener) -> McpTransportUnsubscribe {
            *self.listener.lock() = Some(listener.clone());
            self.inner.on_message(listener)
        }

        fn on_error(&self, listener: McpTransportErrorListener) -> McpTransportUnsubscribe {
            self.inner.on_error(listener)
        }

        fn on_close(&self, listener: McpTransportCloseListener) -> McpTransportUnsubscribe {
            self.inner.on_close(listener)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_server_request_racing_close_on_another_thread_sees_its_signal_abort() {
        for delay in delays() {
            let (client_transport, _server) = create_server().await;
            let transport = Arc::new(InjectingTransport {
                inner: client_transport,
                listener: Mutex::new(None),
            });
            let client = Arc::new(McpClient::new(McpClientOptions::new(
                "test-client",
                "1.0.0",
            )));
            client.connect(transport.clone()).await.unwrap();
            let called = Arc::new(AtomicBool::new(false));
            let (report, reported) = tokio::sync::oneshot::channel::<bool>();
            let report = Arc::new(Mutex::new(Some(report)));
            let flag = called.clone();
            let _ = client.set_request_handler(
                "sample",
                Arc::new(move |_, McpHandlerContext { signal }| {
                    flag.store(true, Ordering::SeqCst);
                    let report = report.lock().take();
                    Box::pin(async move {
                        let aborted = tokio::time::timeout(Duration::from_secs(5), signal.wait())
                            .await
                            .is_ok();
                        if let Some(report) = report {
                            let _ = report.send(aborted);
                        }
                        Ok(None)
                    })
                }),
            );
            let listener = transport.listener.lock().clone().unwrap();
            let closing = client.clone();
            let ((), closed) = race(
                delay,
                move || {
                    listener(message(
                        json!({ "jsonrpc": "2.0", "id": "s", "method": "sample" }),
                    ))
                },
                move || closing.close(),
            );
            closed.await;
            if called.load(Ordering::SeqCst) {
                assert_eq!(reported.await, Ok(true));
            }
        }
    }

    #[test]
    fn reads_wire_objects_only_when_they_pass_typescript_s_checks() {
        use pi_durable_rs_mcp::protocol::content::CallToolResult;
        use pi_durable_rs_mcp::protocol::types::{Resource, Tool};
        assert!(Tool::try_from(object(json!({ "name": "t" }))).is_err());
        assert!(Resource::try_from(object(json!({ "uri": "u", "name": 1 }))).is_err());
        assert!(CallToolResult::try_from(json!({ "content": {} })).is_err());
        assert_eq!(
            serde_json::to_value(CallToolResult::try_from(json!({ "isError": 1 })).unwrap())
                .unwrap(),
            json!({ "isError": 1, "content": [] })
        );
    }
}
