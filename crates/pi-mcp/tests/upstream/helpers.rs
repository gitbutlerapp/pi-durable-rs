//! Port of packages/mcp/test/helpers.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Handlers get the request and the origin and return the response, whose body may stream; an `Err` is a
//!   500 response with the error's text, as a rejected handler is upstream.
//! - The servers `listen` started are kept per thread, the test's own under `#[tokio::test]`, so tests that run
//!   in parallel close only their own servers.
//! - `StandInClient` is not in helpers.ts. It stands in for `McpClient` (task mcp-client, not ported yet) in the
//!   transport tests: it sends `initialize`, `notifications/initialized`, `tools/list` and `tools/call` as
//!   `McpClient` does and returns what those calls return.

use std::cell::RefCell;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use pi_mcp::protocol::jsonrpc::{
    JsonRpcId, JsonRpcMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, JsonRpcVersion,
};
use pi_mcp::transports::transport::{McpTransport, McpTransportSendOptions};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};

pub type HttpBody = BoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>;

pub type HttpHandler = Arc<
    dyn Fn(Request<Incoming>, String) -> BoxFuture<'static, Result<Response<HttpBody>, String>>
        + Send
        + Sync,
>;

thread_local! {
    static SERVERS: RefCell<Vec<JoinHandle<()>>> = const { RefCell::new(Vec::new()) };
}

/// A complete body of text.
pub fn full_body(text: impl Into<Bytes>) -> HttpBody {
    Full::new(text.into())
        .map_err(|never: Infallible| match never {})
        .boxed()
}

pub async fn read_body(request: &mut Request<Incoming>) -> String {
    let bytes = request
        .body_mut()
        .collect()
        .await
        .map(|body| body.to_bytes())
        .unwrap_or_default();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Starts a loopback HTTP server and returns its origin. Call `close_servers` at the end of the test.
pub async fn listen(handler: HttpHandler) -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("HTTP test server did not bind to TCP");
    let port = listener.local_addr().unwrap().port();
    let origin = format!("http://127.0.0.1:{port}");
    let server_origin = origin.clone();
    let server = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            while connections.try_join_next().is_some() {}
            let handler = handler.clone();
            let origin = server_origin.clone();
            connections.spawn(async move {
                let service = service_fn(move |request| {
                    let response = handler(request, origin.clone());
                    async move {
                        Ok::<_, Infallible>(response.await.unwrap_or_else(|error| {
                            let mut response = Response::new(full_body(error));
                            *response.status_mut() = hyper::StatusCode::INTERNAL_SERVER_ERROR;
                            response
                        }))
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    SERVERS.with(|servers| servers.borrow_mut().push(server));
    origin
}

/// Closes the servers this thread started, with their connections.
pub async fn close_servers() {
    let servers = SERVERS.with(|servers| std::mem::take(&mut *servers.borrow_mut()));
    for server in servers {
        server.abort();
        let _ = server.await;
    }
}

/// Stands in for `McpClient` until task mcp-client ports it.
pub struct StandInClient {
    name: String,
    version: String,
    transport: Mutex<Option<Arc<dyn McpTransport>>>,
    pending: Arc<Mutex<HashMap<i64, oneshot::Sender<JsonRpcResponse>>>>,
    next_request_id: AtomicI64,
    state: Arc<Mutex<&'static str>>,
}

impl StandInClient {
    pub fn new(name: &str, version: &str) -> StandInClient {
        StandInClient {
            name: name.to_string(),
            version: version.to_string(),
            transport: Mutex::new(None),
            pending: Arc::default(),
            next_request_id: AtomicI64::new(1),
            state: Arc::new(Mutex::new("idle")),
        }
    }

    /// `connection_state`: idle, connecting, connected or closed.
    pub fn connection_state(&self) -> &'static str {
        *self.state.lock()
    }

    /// Starts the transport and runs the `initialize` handshake; returns the `initialize` result.
    pub async fn connect(&self, transport: Arc<dyn McpTransport>) -> Result<Value, String> {
        *self.state.lock() = "connecting";
        *self.transport.lock() = Some(transport.clone());
        let pending = self.pending.clone();
        let _ = transport.on_message(Arc::new(move |message| {
            if let JsonRpcMessage::Response(response) = message {
                let id = match &response {
                    JsonRpcResponse::Success(success) => &success.id,
                    JsonRpcResponse::Error(error) => &error.id,
                };
                if let JsonRpcId::Number(id) = id
                    && let Some(waiter) = pending.lock().remove(&(*id as i64))
                {
                    let _ = waiter.send(response);
                }
            }
        }));
        let pending = self.pending.clone();
        let state = self.state.clone();
        let _ = transport.on_close(Arc::new(move || {
            *state.lock() = "closed";
            pending.lock().clear();
        }));
        transport.start().await.map_err(|error| error.to_string())?;
        let result = self
            .request(
                "initialize",
                json!({
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": { "name": self.name, "version": self.version },
                }),
            )
            .await?;
        transport
            .send(
                &JsonRpcMessage::Notification(JsonRpcNotification {
                    jsonrpc: JsonRpcVersion::V2,
                    method: "notifications/initialized".to_string(),
                    params: None,
                }),
                McpTransportSendOptions::default(),
            )
            .await
            .map_err(|error| error.to_string())?;
        *self.state.lock() = "connected";
        Ok(result)
    }

    pub async fn list_tools(&self) -> Result<Value, String> {
        let result = self.request("tools/list", json!({})).await?;
        Ok(result["tools"].clone())
    }

    pub async fn call_tool(&self, name: &str, arguments: Value) -> Result<Value, String> {
        self.request(
            "tools/call",
            json!({ "name": name, "arguments": arguments }),
        )
        .await
    }

    pub async fn close(&self) {
        let transport = self.transport.lock().take();
        if let Some(transport) = transport {
            transport.close().await;
        }
        *self.state.lock() = "closed";
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value, String> {
        let transport = self
            .transport
            .lock()
            .clone()
            .ok_or_else(|| "MCP client is not connected".to_string())?;
        let id = self.next_request_id.fetch_add(1, Ordering::SeqCst);
        let (waiter, response) = oneshot::channel();
        self.pending.lock().insert(id, waiter);
        transport
            .send(
                &JsonRpcMessage::Request(JsonRpcRequest {
                    jsonrpc: JsonRpcVersion::V2,
                    id: JsonRpcId::from(id),
                    method: method.to_string(),
                    params: Some(params),
                }),
                McpTransportSendOptions::default(),
            )
            .await
            .map_err(|error| error.to_string())?;
        match response.await {
            Ok(JsonRpcResponse::Success(success)) => Ok(success.result),
            Ok(JsonRpcResponse::Error(error)) => Err(error.error.message),
            Err(_) => Err("MCP connection closed".to_string()),
        }
    }
}
