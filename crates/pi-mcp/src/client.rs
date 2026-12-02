//! Port of packages/mcp/src/client.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The client is `Send + Sync` and its methods take `&self`. Transport events arrive through the transport's
//!   listeners, which run synchronously as upstream's do. What upstream starts without awaiting (`transport.send`
//!   of a request, `void this.handleRequest(message)`, the `subscriptions/listen` request behind `closed`) runs
//!   at once up to its first wait and then goes on as a tokio task, so messages leave in the order upstream sends
//!   them. Timers are tokio tasks on the runtime `connect` ran on.
//! - Errors are `McpTransportError`, the `Error` the transports use, with `McpInitializeRejectedError` as one of
//!   its variants. Handlers and listeners that upstream lets throw return `Result`s where upstream catches what
//!   they throw (request handlers, `onExtensionResult`); notification, progress, error and close listeners are
//!   plain functions, as a Rust closure has nothing to throw.
//! - Results are typed values (`Tool`, `Resource`, `CallToolResult`, ...). Upstream checks a few members of each
//!   and casts the rest; Rust reads the rest with serde and leaves out a member that does not have its declared
//!   type (`read_lenient`), so it accepts every result upstream accepts. Members the types do not name are not
//!   kept. `ServerCapabilities` keeps the JSON the server sent. `serverInfo` keeps `name`, `version`, and `title`
//!   when it is a string.
//! - `roots` is `McpRoots`: a list or a function. `setRequestHandler`, `onNotification`, `onError` and `onClose`
//!   return a function that removes what they added.
//! - `request<Result>` returns the result as JSON; callers read it with serde.
//! - `McpSubscription.closed` is a shared future that settles as upstream's promise does; it runs whether or not
//!   anybody waits for it.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use futures::task::noop_waker_ref;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::abort::{AbortListenerId, AbortReason, DomException};
use pi_js::{AbortController, AbortSignal};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::protocol::content::{CallToolResult, ResourceContents};
use crate::protocol::http_headers::{
    ToolHeaderBinding, ToolHeaderBindings, tool_header_bindings, tool_param_headers,
};
use crate::protocol::jsonrpc::{
    JSON_RPC_ERROR_CODES, JsonRpcErrorObject, JsonRpcErrorResponse, JsonRpcId, JsonRpcMessage,
    JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, JsonRpcSuccessResponse, JsonRpcVersion,
    McpAbortError, McpConnectionClosedError, McpError, McpTimeoutError, is_json_rpc_id, is_object,
    js_string, normalize_own_request_id,
};
use crate::protocol::stateless::{
    HEADER_MISMATCH_ERROR_CODE, STATELESS_ERROR_CODES, StatelessRequestMeta, StatelessResult,
    read_stateless_result, read_subscription_filter, subscription_id_of, validate_discover_result,
    with_stateless_meta,
};
use crate::protocol::types::{
    ClientCapabilities, Implementation, InitializeResult, InputRequest, LATEST_PROTOCOL_VERSION,
    ListChangedCapability, ListResourceTemplatesResult, ListResourcesResult, LoggingLevel,
    McpProtocolMode, ProgressNotification, ReadResourceResult, Resource, ResourceTemplate, Root,
    STATELESS_PROTOCOL_VERSION, SUPPORTED_PROTOCOL_VERSIONS, ServerCapabilities,
    SubscriptionFilter, SupportedProtocolVersion, Tool,
};
use crate::transports::streamable_http::json_rpc_error_in;
use crate::transports::transport::{
    McpTransport, McpTransportError, McpTransportSendOptions, McpTransportUnsubscribe,
    set_timeout_duration,
};

const DEFAULT_REQUEST_TIMEOUT_MS: f64 = 30_000.0;
const MAX_LIST_PAGES: usize = 1_000;
/// Bounds `server/discover` after a rejected `initialize`. The server already answered once, so a
/// stateless server answers quickly; a legacy server that ignores the request must not hold up the error.
const DISCOVER_AFTER_INITIALIZE_TIMEOUT_MS: f64 = 10_000.0;
/// Rounds of input a server may ask for before one request completes. Servers may ask again until they
/// have what they need; this bounds a server that never does.
const MAX_INPUT_ROUNDS: usize = 16;
/// Methods whose results may ask for input in MCP 2026-07-28 (multi round-trip requests).
const INPUT_METHODS: [&str; 3] = ["tools/call", "resources/read", "prompts/get"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientState {
    Idle,
    Connecting,
    Connected,
    Closed,
}

impl ClientState {
    pub fn as_str(self) -> &'static str {
        match self {
            ClientState::Idle => "idle",
            ClientState::Connecting => "connecting",
            ClientState::Connected => "connected",
            ClientState::Closed => "closed",
        }
    }
}

impl fmt::Display for ClientState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub type NotificationListener = Arc<dyn Fn(Option<Value>) + Send + Sync>;
pub type ErrorListener = Arc<dyn Fn(McpTransportError) + Send + Sync>;
pub type CloseListener = Arc<dyn Fn() + Send + Sync>;
pub type ProgressListener = Arc<dyn Fn(ProgressNotification) + Send + Sync>;

/// The `{ signal }` handlers get.
#[derive(Clone, Debug)]
pub struct McpHandlerContext {
    pub signal: AbortSignal,
}

/// `(params, { signal }) => unknown`: the result, where `None` (upstream's `undefined`) answers `{}`.
pub type RequestHandler = Arc<
    dyn Fn(
            Option<Value>,
            McpHandlerContext,
        ) -> BoxFuture<'static, Result<Option<Value>, McpTransportError>>
        + Send
        + Sync,
>;

/// Removes what `set_request_handler`, `on_notification`, `on_error` or `on_close` added.
pub type McpClientUnsubscribe = Box<dyn Fn() + Send + Sync>;

/// `() => readonly Root[] | Promise<readonly Root[]>`.
pub type RootsProvider =
    Arc<dyn Fn() -> BoxFuture<'static, Result<Vec<Root>, McpTransportError>> + Send + Sync>;

/// `readonly Root[] | (() => readonly Root[] | Promise<readonly Root[]>)`.
#[derive(Clone)]
pub enum McpRoots {
    List(Vec<Root>),
    Provider(RootsProvider),
}

impl fmt::Debug for McpRoots {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            McpRoots::List(roots) => f.debug_tuple("List").field(roots).finish(),
            McpRoots::Provider(_) => f.write_str("Provider(..)"),
        }
    }
}

/// `McpClientOptions extends Implementation`: `name`, `version` and `title` are the client's.
#[derive(Clone, Debug, Default)]
pub struct McpClientOptions {
    pub name: String,
    pub version: String,
    pub title: Option<String>,
    pub capabilities: Option<ClientCapabilities>,
    /// Version the `initialize` handshake asks for. Default: [`LATEST_PROTOCOL_VERSION`].
    pub protocol_version: Option<SupportedProtocolVersion>,
    /// How the protocol is picked (see [`McpProtocolMode`]). Default: `auto`.
    pub protocol: Option<McpProtocolMode>,
    /// Servers on the stateless revision send log messages (`notifications/message`) only for requests
    /// that name a level, so every such request names this one. Without it, they send none.
    pub log_level: Option<LoggingLevel>,
    pub request_timeout_ms: Option<f64>,
    /// Timeout of the request that opens the connection (`initialize` or `server/discover`). Default: `request_timeout_ms`.
    pub connect_timeout_ms: Option<f64>,
    pub roots: Option<McpRoots>,
}

impl McpClientOptions {
    pub fn new(name: impl Into<String>, version: impl Into<String>) -> McpClientOptions {
        McpClientOptions {
            name: name.into(),
            version: version.into(),
            ..McpClientOptions::default()
        }
    }
}

/// What `onExtensionResult` resolves to: the `requestState` to send the request again with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpExtensionResultAnswer {
    pub request_state: String,
}

/// Answers a result whose `resultType` an MCP extension defines (`upload_required`, say) and returns the
/// `requestState` to send the request again with. Failing fails the request without sending it again.
/// Its first argument is the whole result, including `resultType`, as the server sent it (unchecked).
pub type McpExtensionResultHandler = Arc<
    dyn Fn(
            Map<String, Value>,
            McpHandlerContext,
        ) -> BoxFuture<'static, Result<McpExtensionResultAnswer, McpTransportError>>
        + Send
        + Sync,
>;

#[derive(Clone, Default)]
pub struct McpRequestOptions {
    pub signal: Option<AbortSignal>,
    pub timeout_ms: Option<f64>,
    pub on_progress: Option<ProgressListener>,
    pub on_extension_result: Option<McpExtensionResultHandler>,
}

impl fmt::Debug for McpRequestOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpRequestOptions")
            .field("signal", &self.signal)
            .field("timeout_ms", &self.timeout_ms)
            .field("on_progress", &self.on_progress.is_some())
            .field("on_extension_result", &self.on_extension_result.is_some())
            .finish()
    }
}

/// The options of [`McpClient::listen`].
#[derive(Clone, Debug, Default)]
pub struct McpListenOptions {
    pub signal: Option<AbortSignal>,
}

/// An open `subscriptions/listen` stream of a server on the stateless revision.
pub struct McpSubscription {
    /// The notification types the server agreed to send.
    pub notifications: SubscriptionFilter,
    /// Settles when the subscription ends: `Ok` when the server ended it or `close()` was called, an error
    /// when the connection or the stream failed.
    pub closed: Shared<BoxFuture<'static, Result<(), McpTransportError>>>,
    controller: AbortController,
}

impl McpSubscription {
    pub fn close(&self) {
        self.controller.abort(None);
    }
}

impl fmt::Debug for McpSubscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpSubscription")
            .field("notifications", &self.notifications)
            .finish_non_exhaustive()
    }
}

/// `connect()` failed after the server rejected `initialize`: `server/discover` on the same connection
/// failed too. Some stdio servers that only speak the stateless revision exit after rejecting
/// `initialize`, or refuse it on a process that saw `initialize`; a new process connected with
/// `protocol: "2026-07-28"` may still work.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct McpInitializeRejectedError {
    pub message: String,
    /// The server's answer to `initialize`.
    pub rejection: Arc<McpTransportError>,
    /// Why `server/discover` failed.
    pub discover_error: Arc<McpTransportError>,
}

impl McpInitializeRejectedError {
    pub fn new(
        message: impl Into<String>,
        rejection: McpTransportError,
        discover_error: McpTransportError,
    ) -> McpInitializeRejectedError {
        McpInitializeRejectedError {
            message: message.into(),
            rejection: Arc::new(rejection),
            discover_error: Arc::new(discover_error),
        }
    }

    pub fn name(&self) -> &'static str {
        "McpInitializeRejectedError"
    }
}

struct PendingRequest {
    resolve: oneshot::Sender<Result<Value, McpTransportError>>,
    timeout_ms: f64,
    timer: Option<JoinHandle<()>>,
    /// The caller's signal and the listener that cancels this request when it aborts.
    abort_listener: Option<(AbortSignal, AbortListenerId)>,
    /// Aborted when the request settles, so the transport does not dispatch (or retry) it afterwards.
    send_controller: AbortController,
    cancellable: bool,
    on_progress: Option<ProgressListener>,
    progress_token: Option<i64>,
}

impl PendingRequest {
    /// The part of `removePending` that happens outside the client's lock.
    fn release(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
        if let Some((signal, listener)) = self.abort_listener.take() {
            signal.remove_abort_listener(listener);
        }
        self.send_controller.abort(None);
    }
}

struct SubscriptionEntry {
    acknowledge: Option<oneshot::Sender<SubscriptionFilter>>,
    ended_by_server: Arc<AtomicBool>,
}

struct Fields {
    state: ClientState,
    transport: Option<Arc<dyn McpTransport>>,
    /// The runtime `connect` ran on, for timers and for work started from transport events.
    runtime: Option<Handle>,
    next_request_id: i64,
    server_info: Option<Implementation>,
    server_capabilities: Option<ServerCapabilities>,
    instructions: Option<String>,
    protocol_version: Option<String>,
    /// Whether the connection speaks the stateless revision: every request carries `meta`.
    stateless: bool,
    /// `Mcp-Param-*` bindings of the tools last listed, for servers on the stateless revision.
    tool_headers: HashMap<String, Vec<ToolHeaderBinding>>,
    /// Open `subscriptions/listen` requests by id.
    subscriptions: HashMap<i64, SubscriptionEntry>,
    /// By id, which grows, so in the order the requests were made.
    pending: BTreeMap<i64, PendingRequest>,
    progress_requests: HashMap<i64, i64>,
    incoming: Vec<(JsonRpcId, AbortController)>,
    disposers: Vec<McpTransportUnsubscribe>,
}

#[derive(Default)]
struct Listeners {
    next_id: u64,
    request_handlers: HashMap<String, (u64, RequestHandler)>,
    notification_listeners: HashMap<String, Vec<(u64, NotificationListener)>>,
    error_listeners: Vec<(u64, ErrorListener)>,
    close_listeners: Vec<(u64, CloseListener)>,
}

impl Listeners {
    fn next_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }
}

struct ClientInner {
    options: McpClientOptions,
    this: Weak<ClientInner>,
    meta: StatelessRequestMeta,
    fields: Mutex<Fields>,
    listeners: Mutex<Listeners>,
}

/// What a failed `initialize` tells about the server (see `initialize_rejection`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rejection {
    Stateless,
    Unknown,
}

/// Why `initialize` failed: `StatelessInitializeError`, thrown for an `initialize` answered with the stateless
/// revision, which has no handshake, or any other error.
enum InitializeFailure {
    Stateless(McpTransportError),
    Failed(McpTransportError),
}

impl From<McpTransportError> for InitializeFailure {
    fn from(error: McpTransportError) -> InitializeFailure {
        InitializeFailure::Failed(error)
    }
}

impl From<McpError> for InitializeFailure {
    fn from(error: McpError) -> InitializeFailure {
        InitializeFailure::Failed(error.into())
    }
}

fn validate_initialize_result(value: &Value) -> Result<InitializeResult, McpError> {
    let invalid_result = || {
        McpError::new(
            JSON_RPC_ERROR_CODES.invalid_request,
            "Invalid MCP initialize result",
            None,
        )
    };
    let object = is_object(value).ok_or_else(invalid_result)?;
    let protocol_version = object.get("protocolVersion").and_then(Value::as_str);
    let capabilities = object.get("capabilities").and_then(is_object);
    let server_info = object.get("serverInfo").and_then(is_object);
    let name = server_info
        .and_then(|info| info.get("name"))
        .and_then(Value::as_str);
    let version = server_info
        .and_then(|info| info.get("version"))
        .and_then(Value::as_str);
    let instructions = match object.get("instructions") {
        None => Some(None),
        Some(Value::String(instructions)) => Some(Some(instructions.clone())),
        Some(_) => None,
    };
    let (
        Some(protocol_version),
        Some(capabilities),
        Some(server_info),
        Some(name),
        Some(version),
        Some(instructions),
    ) = (
        protocol_version,
        capabilities,
        server_info,
        name,
        version,
        instructions,
    )
    else {
        return Err(invalid_result());
    };
    Ok(InitializeResult {
        protocol_version: protocol_version.to_string(),
        capabilities: ServerCapabilities(capabilities.clone()),
        server_info: Implementation {
            name: name.to_string(),
            version: version.to_string(),
            title: server_info
                .get("title")
                .and_then(Value::as_str)
                .map(str::to_string),
        },
        instructions,
    })
}

fn invalid(message: String) -> McpError {
    McpError::new(JSON_RPC_ERROR_CODES.invalid_request, message, None)
}

/// One page of a paginated list: the items under `key`, each checked by `is_item`.
struct ListPage {
    items: Vec<Map<String, Value>>,
    next_cursor: Option<String>,
}

fn validate_list_page(
    method: &str,
    key: &str,
    value: &Value,
    is_item: fn(&Map<String, Value>) -> bool,
) -> Result<ListPage, McpError> {
    let object = is_object(value);
    let items = object
        .and_then(|object| object.get(key))
        .and_then(Value::as_array);
    let (Some(object), Some(items)) = (object, items) else {
        return Err(invalid(format!("Invalid MCP {method} result")));
    };
    let mut checked = Vec::with_capacity(items.len());
    for item in items {
        match is_object(item) {
            Some(item) if is_item(item) => checked.push(item.clone()),
            Some(_) | None => {
                return Err(invalid(format!("Invalid entry in MCP {method} result")));
            }
        }
    }
    // Some servers end pagination with `null` or `""` instead of omitting the cursor.
    let next_cursor = match object.get("nextCursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(cursor)) if cursor.is_empty() => None,
        Some(Value::String(cursor)) => Some(cursor.clone()),
        Some(_) => return Err(invalid(format!("Invalid MCP {method} cursor"))),
    };
    Ok(ListPage {
        items: checked,
        next_cursor,
    })
}

fn is_tool(tool: &Map<String, Value>) -> bool {
    tool.get("name").is_some_and(Value::is_string)
        && tool.get("inputSchema").is_some_and(Value::is_object)
}

// `name` is required by the spec, but some servers omit it; the URI stands in.
fn is_resource(resource: &Map<String, Value>) -> bool {
    resource.get("uri").is_some_and(Value::is_string)
        && resource.get("name").is_none_or(Value::is_string)
}

fn is_resource_template(template: &Map<String, Value>) -> bool {
    template.get("uriTemplate").is_some_and(Value::is_string)
        && template.get("name").is_none_or(Value::is_string)
}

/// The typed value of a checked wire object. Upstream casts it; serde would reject a member upstream does not
/// check that has another type than declared, so such members are left out. `checked` names the members the
/// caller checked, which the type reads as they are.
fn read_lenient<T: DeserializeOwned>(item: &Map<String, Value>, checked: &[&str]) -> Option<T> {
    if let Ok(value) = serde_json::from_value(Value::Object(item.clone())) {
        return Some(value);
    }
    let mut kept: Map<String, Value> = item
        .iter()
        .filter(|(key, _)| checked.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    for (key, value) in item {
        if checked.contains(&key.as_str()) {
            continue;
        }
        let mut trial = kept.clone();
        trial.insert(key.clone(), value.clone());
        if serde_json::from_value::<T>(Value::Object(trial)).is_ok() {
            kept.insert(key.clone(), value.clone());
        }
    }
    serde_json::from_value(Value::Object(kept)).ok()
}

fn read_item<T: DeserializeOwned>(
    method: &str,
    item: &Map<String, Value>,
    checked: &[&str],
) -> Result<T, McpError> {
    read_lenient(item, checked)
        .ok_or_else(|| invalid(format!("Invalid entry in MCP {method} result")))
}

fn to_tool(item: &Map<String, Value>) -> Result<Tool, McpError> {
    read_item("tools/list", item, &["name", "inputSchema"])
}

fn to_resource(item: &Map<String, Value>) -> Result<Resource, McpError> {
    let mut item = item.clone();
    if !item.contains_key("name")
        && let Some(uri) = item.get("uri").cloned()
    {
        item.insert("name".to_string(), uri);
    }
    read_item("resources/list", &item, &["uri", "name"])
}

fn to_resource_template(item: &Map<String, Value>) -> Result<ResourceTemplate, McpError> {
    let mut item = item.clone();
    if !item.contains_key("name")
        && let Some(uri_template) = item.get("uriTemplate").cloned()
    {
        item.insert("name".to_string(), uri_template);
    }
    read_item("resources/templates/list", &item, &["uriTemplate", "name"])
}

fn validate_read_resource_result(value: &Value) -> Result<ReadResourceResult, McpError> {
    let object = is_object(value);
    let Some(contents) = object
        .and_then(|object| object.get("contents"))
        .and_then(Value::as_array)
    else {
        return Err(invalid("Invalid MCP resources/read result".to_string()));
    };
    let invalid_contents = || invalid("Invalid contents in MCP resources/read result".to_string());
    let mut read = Vec::with_capacity(contents.len());
    for contents in contents {
        let contents = is_object(contents).ok_or_else(invalid_contents)?;
        let uri = contents.get("uri").is_some_and(Value::is_string);
        let text = contents.get("text").is_some_and(Value::is_string);
        let blob = contents.get("blob").is_some_and(Value::is_string);
        if !uri || (!text && !blob) {
            return Err(invalid_contents());
        }
        let checked: &[&str] = if text {
            &["uri", "text"]
        } else {
            &["uri", "blob"]
        };
        read.push(
            read_lenient::<ResourceContents>(contents, checked).ok_or_else(invalid_contents)?,
        );
    }
    Ok(ReadResourceResult {
        contents: read,
        meta: object
            .and_then(|object| object.get("_meta"))
            .and_then(is_object)
            .cloned(),
    })
}

/// `content` is required by the spec, but servers that only return `structuredContent` omit it (the SDK defaults it too).
/// `structuredContent` may be any JSON value, as MCP 2026-07-28 allows.
fn validate_call_tool_result(value: &Value) -> Result<CallToolResult, McpError> {
    let invalid_result = || {
        McpError::new(
            JSON_RPC_ERROR_CODES.invalid_request,
            "Invalid MCP tools/call result",
            None,
        )
    };
    let object = is_object(value).ok_or_else(invalid_result)?;
    if object
        .get("content")
        .is_some_and(|content| !content.is_array())
    {
        return Err(invalid_result());
    }
    read_lenient(object, &["content"]).ok_or_else(invalid_result)
}

/// What a failed `initialize` tells about the server. Servers that only speak the stateless revision
/// reject it with a JSON-RPC error, over HTTP with a 400: `stateless` when the error has a code only that
/// revision uses, `unknown` for other such rejections, and `None` for failures that are no answer
/// (timeouts, closed connections, authorization).
fn initialize_rejection(error: &McpTransportError) -> Option<Rejection> {
    let code = match error {
        McpTransportError::Mcp(error) => Some(error.code),
        McpTransportError::Http(error) if error.status == 400 => {
            json_rpc_error_in(&error.body).map(|error| error.code)
        }
        _ => return None,
    };
    match code {
        Some(code) if STATELESS_ERROR_CODES.contains(&code) => Some(Rejection::Stateless),
        Some(_) | None => Some(Rejection::Unknown),
    }
}

/// The connection closed under a request: the transport closed, or the stdio server was gone when written to.
fn is_connection_lost(error: &McpTransportError) -> bool {
    // Node's write errors are the trust boundary here: `code` is all they carry.
    matches!(error, McpTransportError::ConnectionClosed(_)) || error.code() == Some("EPIPE")
}

/// The client's own request ids are integers: the key of a (normalized) id that names one.
fn own_id(id: &JsonRpcId) -> Option<i64> {
    match normalize_own_request_id(id.clone()) {
        JsonRpcId::Number(id) if id.fract() == 0.0 && id.abs() < 9_007_199_254_740_992.0 => {
            Some(id as i64)
        }
        JsonRpcId::Number(_) | JsonRpcId::String(_) => None,
    }
}

/// `String(signal.reason ?? "Aborted")`.
fn abort_reason_string(signal: Option<&AbortSignal>) -> String {
    let Some(reason) = signal.and_then(AbortSignal::reason) else {
        return "Aborted".to_string();
    };
    if let Some(exception) = reason.downcast_ref::<DomException>() {
        return format!("{}: {}", exception.name, exception.message);
    }
    if let Some(error) = reason.downcast_ref::<McpTransportError>() {
        return format!("{}: {error}", error.name());
    }
    if reason.is_error() {
        return format!("Error: {reason}");
    }
    reason.to_string()
}

/// Runs `future` at once up to its first wait, as JavaScript runs an async function it does not await, and the
/// rest as a task on `runtime`. The returned future resolves to its output; dropping it does not stop the work.
fn start_now<T: Send + 'static>(
    runtime: &Handle,
    future: impl Future<Output = T> + Send + 'static,
) -> BoxFuture<'static, T> {
    let _entered = runtime.enter();
    let mut future: Pin<Box<dyn Future<Output = T> + Send>> = Box::pin(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(noop_waker_ref()))
    {
        Poll::Ready(value) => Box::pin(std::future::ready(value)),
        Poll::Pending => {
            let task = runtime.spawn(future);
            Box::pin(async move {
                match task.await {
                    Ok(value) => value,
                    Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                    // The runtime shut down under the task: nothing settles it any more.
                    Err(_) => std::future::pending().await,
                }
            })
        }
    }
}

pub struct McpClient {
    inner: Arc<ClientInner>,
}

impl fmt::Debug for McpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpClient")
            .field("options", &self.inner.options)
            .field("state", &self.connection_state())
            .finish_non_exhaustive()
    }
}

impl McpClient {
    pub fn new(options: McpClientOptions) -> McpClient {
        let mut capabilities = options.capabilities.clone().unwrap_or_default();
        if options.roots.is_some() && capabilities.roots.is_none() {
            capabilities.roots = Some(ListChangedCapability::default());
        }
        let meta = StatelessRequestMeta {
            protocol_version: STATELESS_PROTOCOL_VERSION.to_string(),
            client_info: Implementation {
                name: options.name.clone(),
                version: options.version.clone(),
                title: options.title.clone(),
            },
            client_capabilities: capabilities,
            log_level: options.log_level,
        };
        let mut listeners = Listeners::default();
        let ping: RequestHandler =
            Arc::new(|_, _| Box::pin(async { Ok(Some(Value::Object(Map::new()))) }));
        let id = listeners.next_id();
        listeners
            .request_handlers
            .insert("ping".to_string(), (id, ping));
        if let Some(roots) = options.roots.clone() {
            let handler: RequestHandler = Arc::new(move |_, _| {
                let roots = roots.clone();
                Box::pin(async move {
                    let roots = match roots {
                        McpRoots::List(roots) => roots,
                        McpRoots::Provider(provider) => provider().await?,
                    };
                    let mut result = Map::new();
                    result.insert(
                        "roots".to_string(),
                        serde_json::to_value(roots).unwrap_or(Value::Null),
                    );
                    Ok(Some(Value::Object(result)))
                })
            });
            let id = listeners.next_id();
            listeners
                .request_handlers
                .insert("roots/list".to_string(), (id, handler));
        }
        let inner = Arc::new_cyclic(|this| ClientInner {
            options,
            this: this.clone(),
            meta,
            fields: Mutex::new(Fields {
                state: ClientState::Idle,
                transport: None,
                runtime: None,
                next_request_id: 1,
                server_info: None,
                server_capabilities: None,
                instructions: None,
                protocol_version: None,
                stateless: false,
                tool_headers: HashMap::new(),
                subscriptions: HashMap::new(),
                pending: BTreeMap::new(),
                progress_requests: HashMap::new(),
                incoming: Vec::new(),
                disposers: Vec::new(),
            }),
            listeners: Mutex::new(listeners),
        });
        McpClient { inner }
    }

    pub fn options(&self) -> &McpClientOptions {
        &self.inner.options
    }

    pub fn connection_state(&self) -> ClientState {
        self.inner.fields.lock().state
    }

    pub fn server_info(&self) -> Option<Implementation> {
        self.inner.fields.lock().server_info.clone()
    }

    pub fn server_capabilities(&self) -> Option<ServerCapabilities> {
        self.inner.fields.lock().server_capabilities.clone()
    }

    pub fn instructions(&self) -> Option<String> {
        self.inner.fields.lock().instructions.clone()
    }

    pub fn protocol_version(&self) -> Option<String> {
        self.inner.fields.lock().protocol_version.clone()
    }

    /// Connect over `transport`. Resolves to what the server reported about itself; for servers on the
    /// stateless revision, a result in the shape of `initialize` built from `server/discover`.
    pub async fn connect(
        &self,
        transport: Arc<dyn McpTransport>,
    ) -> Result<InitializeResult, McpTransportError> {
        let inner = &self.inner;
        {
            let mut fields = inner.fields.lock();
            if fields.state != ClientState::Idle {
                return Err(McpTransportError::message(format!(
                    "Cannot connect MCP client in {} state",
                    fields.state
                )));
            }
            fields.state = ClientState::Connecting;
            fields.transport = Some(transport.clone());
            fields.runtime = Some(Handle::current());
        }
        let on_message = {
            let this = inner.this.clone();
            transport.on_message(Arc::new(move |message| {
                if let Some(inner) = this.upgrade() {
                    inner.handle_message(message);
                }
            }))
        };
        // Transport errors are reported only. Pending requests fail when the transport closes.
        let on_error = {
            let this = inner.this.clone();
            transport.on_error(Arc::new(move |error| {
                if let Some(inner) = this.upgrade() {
                    inner.emit_error(error);
                }
            }))
        };
        let on_close = {
            let this = inner.this.clone();
            transport.on_close(Arc::new(move || {
                if let Some(inner) = this.upgrade() {
                    inner.handle_transport_close();
                }
            }))
        };
        inner.fields.lock().disposers = vec![on_message, on_error, on_close];

        let result = async {
            transport.start().await?;
            if inner.options.protocol == Some(McpProtocolMode::Stateless) {
                inner.discover(&transport, inner.connect_timeout_ms()).await
            } else {
                inner.initialize_or_discover(&transport).await
            }
        }
        .await;
        match result {
            Ok(result) => {
                inner.fields.lock().state = ClientState::Connected;
                Ok(result)
            }
            Err(error) => {
                self.close().await;
                Err(error)
            }
        }
    }

    pub async fn request(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        options: McpRequestOptions,
    ) -> Result<Value, McpTransportError> {
        self.inner
            .request_connected(method, params, &options, None)
            .await
    }

    pub async fn notify(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
    ) -> Result<(), McpTransportError> {
        self.inner.notify_internal(method, params, false).await
    }

    /// Answer requests of `method` from the server: requests a legacy server sends, and the input requests
    /// of the same method that results of the stateless revision ask for (`roots/list`, say).
    pub fn set_request_handler(
        &self,
        method: &str,
        handler: RequestHandler,
    ) -> McpClientUnsubscribe {
        let id = {
            let mut listeners = self.inner.listeners.lock();
            let id = listeners.next_id();
            listeners
                .request_handlers
                .insert(method.to_string(), (id, handler));
            id
        };
        let this = self.inner.this.clone();
        let method = method.to_string();
        Box::new(move || {
            let Some(inner) = this.upgrade() else { return };
            let mut listeners = inner.listeners.lock();
            if listeners
                .request_handlers
                .get(&method)
                .is_some_and(|(current, _)| *current == id)
            {
                listeners.request_handlers.remove(&method);
            }
        })
    }

    pub fn on_notification(
        &self,
        method: &str,
        listener: NotificationListener,
    ) -> McpClientUnsubscribe {
        let id = {
            let mut listeners = self.inner.listeners.lock();
            let id = listeners.next_id();
            listeners
                .notification_listeners
                .entry(method.to_string())
                .or_default()
                .push((id, listener));
            id
        };
        let this = self.inner.this.clone();
        let method = method.to_string();
        Box::new(move || {
            let Some(inner) = this.upgrade() else { return };
            let mut listeners = inner.listeners.lock();
            if let Some(entries) = listeners.notification_listeners.get_mut(&method) {
                entries.retain(|(entry, _)| *entry != id);
                if entries.is_empty() {
                    listeners.notification_listeners.remove(&method);
                }
            }
        })
    }

    pub fn on_error(&self, listener: ErrorListener) -> McpClientUnsubscribe {
        let id = {
            let mut listeners = self.inner.listeners.lock();
            let id = listeners.next_id();
            listeners.error_listeners.push((id, listener));
            id
        };
        let this = self.inner.this.clone();
        Box::new(move || {
            if let Some(inner) = this.upgrade() {
                inner
                    .listeners
                    .lock()
                    .error_listeners
                    .retain(|(entry, _)| *entry != id);
            }
        })
    }

    /// Called once when the connection closes, whether the transport dropped or `close()` was called.
    pub fn on_close(&self, listener: CloseListener) -> McpClientUnsubscribe {
        let id = {
            let mut listeners = self.inner.listeners.lock();
            let id = listeners.next_id();
            listeners.close_listeners.push((id, listener));
            id
        };
        let this = self.inner.this.clone();
        Box::new(move || {
            if let Some(inner) = this.upgrade() {
                inner
                    .listeners
                    .lock()
                    .close_listeners
                    .retain(|(entry, _)| *entry != id);
            }
        })
    }

    /// Check that the server answers: `ping`, or `server/discover` on the stateless revision, which has no `ping`.
    pub async fn ping(&self, options: McpRequestOptions) -> Result<(), McpTransportError> {
        let method = if self.inner.fields.lock().stateless {
            "server/discover"
        } else {
            "ping"
        };
        self.request(method, None, options).await.map(|_| ())
    }

    /// Every tool, following `nextCursor` through all pages. On the stateless revision over HTTP, tools
    /// whose `x-mcp-header` annotations are invalid are left out and reported through `on_error`.
    pub async fn list_tools(
        &self,
        options: McpRequestOptions,
    ) -> Result<Vec<Tool>, McpTransportError> {
        self.inner.list_tools(&options).await
    }

    /// Every resource, following `nextCursor` through all pages.
    pub async fn list_resources(
        &self,
        options: McpRequestOptions,
    ) -> Result<Vec<Resource>, McpTransportError> {
        let items = self
            .inner
            .list_all("resources/list", "resources", is_resource, &options)
            .await?;
        Ok(items
            .iter()
            .map(to_resource)
            .collect::<Result<Vec<_>, _>>()?)
    }

    /// One page of resources, starting at `cursor`.
    pub async fn list_resources_page(
        &self,
        cursor: Option<&str>,
        options: McpRequestOptions,
    ) -> Result<ListResourcesResult, McpTransportError> {
        let page = self
            .inner
            .list_page("resources/list", "resources", is_resource, cursor, &options)
            .await?;
        Ok(ListResourcesResult {
            resources: page
                .items
                .iter()
                .map(to_resource)
                .collect::<Result<Vec<_>, _>>()?,
            next_cursor: page.next_cursor,
            meta: None,
        })
    }

    /// Every resource template, following `nextCursor` through all pages.
    pub async fn list_resource_templates(
        &self,
        options: McpRequestOptions,
    ) -> Result<Vec<ResourceTemplate>, McpTransportError> {
        let templates = self
            .inner
            .list_all(
                "resources/templates/list",
                "resourceTemplates",
                is_resource_template,
                &options,
            )
            .await?;
        Ok(templates
            .iter()
            .map(to_resource_template)
            .collect::<Result<Vec<_>, _>>()?)
    }

    /// One page of resource templates, starting at `cursor`.
    pub async fn list_resource_templates_page(
        &self,
        cursor: Option<&str>,
        options: McpRequestOptions,
    ) -> Result<ListResourceTemplatesResult, McpTransportError> {
        let page = self
            .inner
            .list_page(
                "resources/templates/list",
                "resourceTemplates",
                is_resource_template,
                cursor,
                &options,
            )
            .await?;
        Ok(ListResourceTemplatesResult {
            resource_templates: page
                .items
                .iter()
                .map(to_resource_template)
                .collect::<Result<Vec<_>, _>>()?,
            next_cursor: page.next_cursor,
            meta: None,
        })
    }

    pub async fn read_resource(
        &self,
        uri: &str,
        options: McpRequestOptions,
    ) -> Result<ReadResourceResult, McpTransportError> {
        let mut params = Map::new();
        params.insert("uri".to_string(), Value::String(uri.to_string()));
        let result = self
            .request("resources/read", Some(params), options)
            .await?;
        Ok(validate_read_resource_result(&result)?)
    }

    /// Call a tool. On the stateless revision, arguments the tool marks with `x-mcp-header` go into
    /// `Mcp-Param-*` headers too; when the server reports that they do not match, the tools are listed
    /// again for their current annotations and the call is sent once more.
    pub async fn call_tool(
        &self,
        name: &str,
        args: Option<Map<String, Value>>,
        options: McpRequestOptions,
    ) -> Result<CallToolResult, McpTransportError> {
        let mut params = Map::new();
        params.insert("name".to_string(), Value::String(name.to_string()));
        if let Some(args) = &args {
            params.insert("arguments".to_string(), Value::Object(args.clone()));
        }
        let call = || async {
            let bindings = self.inner.fields.lock().tool_headers.get(name).cloned();
            let headers = bindings.map(|bindings| tool_param_headers(&bindings, args.as_ref()));
            let result = self
                .inner
                .request_connected("tools/call", Some(params.clone()), &options, headers)
                .await?;
            Ok::<_, McpTransportError>(validate_call_tool_result(&result)?)
        };
        match call().await {
            Ok(result) => Ok(result),
            Err(error) => {
                let stateless = self.inner.fields.lock().stateless;
                let mismatch = matches!(&error, McpTransportError::Mcp(error) if error.code == HEADER_MISMATCH_ERROR_CODE);
                if !(stateless && mismatch) {
                    return Err(error);
                }
                self.inner
                    .list_tools(&McpRequestOptions {
                        signal: options.signal.clone(),
                        ..McpRequestOptions::default()
                    })
                    .await?;
                call().await
            }
        }
    }

    /// Open a `subscriptions/listen` stream of a server on the stateless revision, which delivers the
    /// notifications `filter` names to `on_notification` listeners. Resolves once the server acknowledged
    /// it; servers of earlier revisions send their notifications without one.
    pub async fn listen(
        &self,
        filter: SubscriptionFilter,
        options: McpListenOptions,
    ) -> Result<McpSubscription, McpTransportError> {
        let runtime = {
            let fields = self.inner.fields.lock();
            if !fields.stateless {
                return Err(McpTransportError::message(
                    "subscriptions/listen needs a server on the stateless revision",
                ));
            }
            fields.runtime.clone().unwrap_or_else(Handle::current)
        };
        let controller = AbortController::new();
        let outer = options.signal.clone().map(|signal| {
            let close = controller.clone();
            let listener = signal.add_abort_listener(move || close.abort(None));
            (signal, listener)
        });
        let id = Arc::new(Mutex::new(None::<i64>));
        let ended_by_server = Arc::new(AtomicBool::new(false));
        let (acknowledge, acknowledged) = oneshot::channel::<SubscriptionFilter>();
        let mut params = Map::new();
        params.insert(
            "notifications".to_string(),
            serde_json::to_value(&filter).unwrap_or(Value::Null),
        );
        let request_options = McpRequestOptions {
            signal: Some(controller.signal().clone()),
            timeout_ms: Some(f64::INFINITY),
            ..McpRequestOptions::default()
        };
        let on_id: Box<dyn FnOnce(i64) + Send> = {
            let (id, ended_by_server) = (id.clone(), ended_by_server.clone());
            let this = self.inner.this.clone();
            Box::new(move |request_id| {
                *id.lock() = Some(request_id);
                if let Some(inner) = this.upgrade() {
                    inner.fields.lock().subscriptions.insert(
                        request_id,
                        SubscriptionEntry {
                            acknowledge: Some(acknowledge),
                            ended_by_server,
                        },
                    );
                }
            })
        };
        // The server ends a subscription with a result or `notifications/cancelled`; the client by aborting it.
        let closed = {
            let inner = self.inner.clone();
            let signal = controller.signal().clone();
            start_now(&runtime, async move {
                let result = inner
                    .request_internal(
                        "subscriptions/listen",
                        Some(params),
                        &request_options,
                        false,
                        None,
                        Some(on_id),
                    )
                    .await;
                let outcome = match result {
                    Ok(_) => Ok(()),
                    Err(_) if ended_by_server.load(Ordering::SeqCst) || signal.aborted() => Ok(()),
                    Err(error) => Err(error),
                };
                if let Some(id) = *id.lock() {
                    inner.fields.lock().subscriptions.remove(&id);
                }
                if let Some((signal, listener)) = outer {
                    signal.remove_abort_listener(listener);
                }
                outcome
            })
        }
        .shared();
        let ended_early = closed.clone().map(|closed| match closed {
            Ok(()) => McpTransportError::message(
                "MCP subscription ended before the server acknowledged it",
            ),
            Err(error) => error,
        });
        let acknowledged = async {
            match acknowledged.await {
                Ok(notifications) => notifications,
                // The entry went away unacknowledged, so the request has settled.
                Err(_) => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            notifications = acknowledged => Ok(McpSubscription { notifications, closed, controller }),
            error = ended_early => Err(error),
        }
    }

    pub async fn close(&self) {
        let transport = self.inner.fields.lock().transport.take();
        self.inner.dispose_transport_listeners();
        self.inner
            .mark_closed(McpConnectionClosedError::default().into());
        if let Some(transport) = transport {
            transport.close().await;
        }
    }
}

impl ClientInner {
    fn arc(&self) -> Option<Arc<ClientInner>> {
        self.this.upgrade()
    }

    /// `initialize` first, so servers of every earlier revision see what they always saw. Only a server
    /// that rejects it is asked with `server/discover`. When that fails too, the error is an
    /// [`McpInitializeRejectedError`] with the rejection's message, or with the message of
    /// `server/discover` when the rejection proved a stateless server that is still there. Such a server
    /// failing `server/discover` without answering it (sign-in required, say) fails with that error.
    async fn initialize_or_discover(
        &self,
        transport: &Arc<dyn McpTransport>,
    ) -> Result<InitializeResult, McpTransportError> {
        let failure = match self.initialize(transport).await {
            Ok(result) => return Ok(result),
            Err(failure) => failure,
        };
        let (rejection, error) = match failure {
            InitializeFailure::Stateless(error) => (Some(Rejection::Stateless), error),
            InitializeFailure::Failed(error) => (initialize_rejection(&error), error),
        };
        let Some(rejection) = rejection else {
            return Err(error);
        };
        let timeout_ms = if rejection == Rejection::Stateless {
            self.connect_timeout_ms()
        } else {
            self.connect_timeout_ms()
                .min(DISCOVER_AFTER_INITIALIZE_TIMEOUT_MS)
        };
        match self.discover(transport, timeout_ms).await {
            Ok(result) => Ok(result),
            Err(discover_error) => {
                let answered = matches!(discover_error, McpTransportError::Mcp(_));
                if rejection == Rejection::Stateless
                    && !answered
                    && !is_connection_lost(&discover_error)
                {
                    return Err(discover_error);
                }
                let message = if rejection == Rejection::Stateless && answered {
                    discover_error.to_string()
                } else {
                    error.to_string()
                };
                Err(McpInitializeRejectedError::new(message, error, discover_error).into())
            }
        }
    }

    async fn initialize(
        &self,
        transport: &Arc<dyn McpTransport>,
    ) -> Result<InitializeResult, InitializeFailure> {
        let mut params = Map::new();
        params.insert(
            "protocolVersion".to_string(),
            Value::String(
                self.options
                    .protocol_version
                    .unwrap_or(LATEST_PROTOCOL_VERSION)
                    .to_string(),
            ),
        );
        params.insert(
            "capabilities".to_string(),
            serde_json::to_value(&self.meta.client_capabilities).unwrap_or(Value::Null),
        );
        params.insert(
            "clientInfo".to_string(),
            serde_json::to_value(&self.meta.client_info).unwrap_or(Value::Null),
        );
        let options = McpRequestOptions {
            timeout_ms: Some(self.connect_timeout_ms()),
            ..McpRequestOptions::default()
        };
        let result = validate_initialize_result(
            &self
                .request_internal("initialize", Some(params), &options, true, None, None)
                .await?,
        )?;
        if result.protocol_version == STATELESS_PROTOCOL_VERSION {
            return Err(InitializeFailure::Stateless(McpTransportError::message(
                "MCP server answered initialize with the stateless protocol revision",
            )));
        }
        if !SUPPORTED_PROTOCOL_VERSIONS.contains(&result.protocol_version.as_str()) {
            return Err(McpTransportError::message(format!(
                "MCP server selected unsupported protocol version {}",
                result.protocol_version
            ))
            .into());
        }
        {
            let mut fields = self.fields.lock();
            fields.protocol_version = Some(result.protocol_version.clone());
            fields.server_info = Some(result.server_info.clone());
            fields.server_capabilities = Some(result.capabilities.clone());
            fields.instructions = result.instructions.clone();
        }
        transport.set_protocol_version(&result.protocol_version);
        self.notify_internal("notifications/initialized", None, true)
            .await?;
        Ok(result)
    }

    /// Speak the stateless revision: no handshake, `server/discover` tells what the server offers.
    async fn discover(
        &self,
        transport: &Arc<dyn McpTransport>,
        timeout_ms: f64,
    ) -> Result<InitializeResult, McpTransportError> {
        self.fields.lock().stateless = true;
        transport.set_protocol_version(STATELESS_PROTOCOL_VERSION);
        let options = McpRequestOptions {
            timeout_ms: Some(timeout_ms),
            ..McpRequestOptions::default()
        };
        let discovered = validate_discover_result(
            &self
                .request_internal("server/discover", None, &options, true, None, None)
                .await?,
        )?;
        let result = discovered.result;
        if !result
            .supported_versions
            .iter()
            .any(|version| version == STATELESS_PROTOCOL_VERSION)
        {
            return Err(McpTransportError::message(format!(
                "MCP server supports none of this client's protocol versions: {}",
                result.supported_versions.join(",")
            )));
        }
        {
            let mut fields = self.fields.lock();
            fields.protocol_version = Some(STATELESS_PROTOCOL_VERSION.to_string());
            fields.server_info = discovered.server_info.clone();
            fields.server_capabilities = Some(result.capabilities.clone());
            fields.instructions = result.instructions.clone();
        }
        Ok(InitializeResult {
            protocol_version: STATELESS_PROTOCOL_VERSION.to_string(),
            capabilities: result.capabilities,
            server_info: discovered.server_info.unwrap_or_default(),
            instructions: result.instructions,
        })
    }

    async fn list_tools(
        &self,
        options: &McpRequestOptions,
    ) -> Result<Vec<Tool>, McpTransportError> {
        let tools = self
            .list_all("tools/list", "tools", is_tool, options)
            .await?
            .iter()
            .map(to_tool)
            .collect::<Result<Vec<_>, _>>()?;
        let (stateless, sends_headers) = {
            let fields = self.fields.lock();
            let sends_headers = fields
                .transport
                .as_ref()
                .is_some_and(|transport| transport.sends_headers());
            (fields.stateless, sends_headers)
        };
        if !stateless || !sends_headers {
            return Ok(tools);
        }
        let mut kept = Vec::with_capacity(tools.len());
        let mut headers = HashMap::new();
        for tool in tools {
            match tool_header_bindings(&tool.input_schema) {
                ToolHeaderBindings::Invalid { reason } => {
                    self.emit_error(McpTransportError::message(format!(
                        "Excluded MCP tool \"{}\": {reason}",
                        tool.name
                    )));
                    continue;
                }
                ToolHeaderBindings::Valid { bindings } => {
                    if !bindings.is_empty() {
                        headers.insert(tool.name.clone(), bindings);
                    }
                }
            }
            kept.push(tool);
        }
        self.fields.lock().tool_headers = headers;
        Ok(kept)
    }

    async fn list_page(
        &self,
        method: &str,
        key: &str,
        is_item: fn(&Map<String, Value>) -> bool,
        cursor: Option<&str>,
        options: &McpRequestOptions,
    ) -> Result<ListPage, McpTransportError> {
        let params = cursor.map(|cursor| {
            let mut params = Map::new();
            params.insert("cursor".to_string(), Value::String(cursor.to_string()));
            params
        });
        let result = self
            .request_connected(method, params, options, None)
            .await?;
        Ok(validate_list_page(method, key, &result, is_item)?)
    }

    /// Every item of a paginated list method.
    async fn list_all(
        &self,
        method: &str,
        key: &str,
        is_item: fn(&Map<String, Value>) -> bool,
        options: &McpRequestOptions,
    ) -> Result<Vec<Map<String, Value>>, McpTransportError> {
        let mut items = Vec::new();
        let mut cursors = std::collections::HashSet::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_LIST_PAGES {
            let page = self
                .list_page(method, key, is_item, cursor.as_deref(), options)
                .await?;
            items.extend(page.items);
            let Some(next_cursor) = page.next_cursor else {
                return Ok(items);
            };
            if cursors.contains(&next_cursor) {
                return Err(McpTransportError::message(format!(
                    "MCP {method} returned duplicate cursor: {next_cursor}"
                )));
            }
            cursors.insert(next_cursor.clone());
            cursor = Some(next_cursor);
        }
        Err(McpTransportError::message(format!(
            "MCP {method} exceeded {MAX_LIST_PAGES} pages"
        )))
    }

    /// A request on the connection. On the stateless revision, a result that asks for input is answered
    /// with the handlers of the input requests' methods, and one of an extension result type with
    /// `on_extension_result`; the request is sent again with the answers until it completes. Every attempt
    /// is a new JSON-RPC request.
    async fn request_connected(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        options: &McpRequestOptions,
        headers: Option<IndexMap<String, String>>,
    ) -> Result<Value, McpTransportError> {
        if !self.fields.lock().stateless {
            return self
                .request_internal(method, params, options, false, headers, None)
                .await;
        }
        let mut input = Map::new();
        let mut round = 0;
        loop {
            let mut attempt = params.clone().unwrap_or_default();
            attempt.extend(input);
            let result = read_stateless_result(
                method,
                &self
                    .request_internal(method, Some(attempt), options, false, headers.clone(), None)
                    .await?,
            )?;
            if let StatelessResult::Complete { result } = result {
                return Ok(result);
            }
            if round + 1 >= MAX_INPUT_ROUNDS {
                return Err(McpTransportError::message(format!(
                    "MCP {method} still asks for input after {MAX_INPUT_ROUNDS} rounds"
                )));
            }
            input = self.answer_result(method, result, options).await?;
            round += 1;
        }
    }

    /// The params that answer a result asking for more, which the request is sent again with.
    async fn answer_result(
        &self,
        method: &str,
        result: StatelessResult,
        options: &McpRequestOptions,
    ) -> Result<Map<String, Value>, McpTransportError> {
        let signal = options
            .signal
            .clone()
            .unwrap_or_else(|| AbortController::new().signal().clone());
        let mut answer = Map::new();
        match result {
            StatelessResult::Complete { .. } => {}
            StatelessResult::Extension {
                result_type,
                result,
            } => {
                let Some(on_extension_result) = &options.on_extension_result else {
                    return Err(invalid(format!(
                        "Unsupported MCP {method} result type: {result_type}"
                    ))
                    .into());
                };
                let McpExtensionResultAnswer { request_state } =
                    on_extension_result(result, McpHandlerContext { signal }).await?;
                answer.insert("requestState".to_string(), Value::String(request_state));
            }
            StatelessResult::InputRequired {
                input_requests,
                request_state,
            } => {
                if !INPUT_METHODS.contains(&method) {
                    return Err(McpTransportError::message(format!(
                        "MCP {method} result asks for input, which it may not"
                    )));
                }
                answer.insert(
                    "inputResponses".to_string(),
                    Value::Object(self.answer_input_requests(input_requests, signal).await?),
                );
                if let Some(request_state) = request_state {
                    answer.insert("requestState".to_string(), Value::String(request_state));
                }
            }
        }
        Ok(answer)
    }

    async fn answer_input_requests(
        &self,
        requests: IndexMap<String, InputRequest>,
        signal: AbortSignal,
    ) -> Result<Map<String, Value>, McpTransportError> {
        let mut responses = Map::new();
        for (key, request) in requests {
            let handler = self
                .listeners
                .lock()
                .request_handlers
                .get(&request.method)
                .map(|(_, handler)| handler.clone());
            let Some(handler) = handler else {
                return Err(McpTransportError::message(format!(
                    "MCP server asked for input this client does not provide: {}",
                    request.method
                )));
            };
            let response = handler(
                request.params.map(Value::Object),
                McpHandlerContext {
                    signal: signal.clone(),
                },
            )
            .await?;
            responses.insert(key, response_or_empty(response));
        }
        Ok(responses)
    }

    fn request_timeout_ms(&self) -> f64 {
        self.options
            .request_timeout_ms
            .unwrap_or(DEFAULT_REQUEST_TIMEOUT_MS)
    }

    fn connect_timeout_ms(&self) -> f64 {
        self.options
            .connect_timeout_ms
            .unwrap_or_else(|| self.request_timeout_ms())
    }

    async fn request_internal(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        options: &McpRequestOptions,
        allow_connecting: bool,
        headers: Option<IndexMap<String, String>>,
        on_id: Option<Box<dyn FnOnce(i64) + Send>>,
    ) -> Result<Value, McpTransportError> {
        let response =
            self.start_request(method, params, options, allow_connecting, headers, on_id)?;
        response
            .await
            .unwrap_or_else(|_| Err(McpConnectionClosedError::default().into()))
    }

    /// The part of `requestInternal` before it waits: registers the request and starts sending it.
    fn start_request(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        options: &McpRequestOptions,
        allow_connecting: bool,
        headers: Option<IndexMap<String, String>>,
        on_id: Option<Box<dyn FnOnce(i64) + Send>>,
    ) -> Result<oneshot::Receiver<Result<Value, McpTransportError>>, McpTransportError> {
        let transport = self.require_transport(allow_connecting)?;
        if options.signal.as_ref().is_some_and(AbortSignal::aborted) {
            return Err(McpAbortError::default().into());
        }
        let (id, stateless, runtime) = {
            let mut fields = self.fields.lock();
            let id = fields.next_request_id;
            fields.next_request_id += 1;
            (id, fields.stateless, fields.runtime.clone())
        };
        let runtime = runtime.unwrap_or_else(Handle::current);
        if let Some(on_id) = on_id {
            on_id(id);
        }
        let progress_token = options.on_progress.as_ref().map(|_| id);
        let meta_params = if stateless {
            Some(with_stateless_meta(params.as_ref(), &self.meta))
        } else {
            params
        };
        let request_params = match progress_token {
            None => meta_params,
            Some(progress_token) => {
                let mut params = meta_params.unwrap_or_default();
                let mut meta = params
                    .get("_meta")
                    .and_then(is_object)
                    .cloned()
                    .unwrap_or_default();
                meta.insert("progressToken".to_string(), Value::from(progress_token));
                params.insert("_meta".to_string(), Value::Object(meta));
                Some(params)
            }
        };
        let message = JsonRpcMessage::Request(JsonRpcRequest {
            jsonrpc: JsonRpcVersion::V2,
            id: JsonRpcId::from(id),
            method: method.to_string(),
            params: request_params.map(Value::Object),
        });
        let (resolve, response) = oneshot::channel();
        let send_controller = AbortController::new();
        let send_signal = send_controller.signal().clone();
        // The spec forbids cancelling `initialize`.
        let cancellable = method != "initialize";
        {
            let mut fields = self.fields.lock();
            fields.pending.insert(
                id,
                PendingRequest {
                    resolve,
                    timeout_ms: options
                        .timeout_ms
                        .unwrap_or_else(|| self.request_timeout_ms()),
                    timer: None,
                    abort_listener: None,
                    send_controller,
                    cancellable,
                    on_progress: options.on_progress.clone(),
                    progress_token,
                },
            );
            if let Some(progress_token) = progress_token {
                fields.progress_requests.insert(progress_token, id);
            }
        }
        if let Some(signal) = &options.signal {
            let this = self.this.clone();
            let reason_signal = signal.downgrade();
            let listener = signal.add_abort_listener_or_run(move || {
                let reason = abort_reason_string(reason_signal.upgrade().as_ref());
                if let Some(inner) = this.upgrade() {
                    inner.cancel_pending(
                        id,
                        McpAbortError::default().into(),
                        cancellable,
                        Some(reason),
                    );
                }
            });
            if let Some(listener) = listener {
                let mut fields = self.fields.lock();
                match fields.pending.get_mut(&id) {
                    Some(entry) => entry.abort_listener = Some((signal.clone(), listener)),
                    None => signal.remove_abort_listener(listener),
                }
            }
        }
        self.arm_timeout(id);
        let this = self.this.clone();
        let _detached = start_now(&runtime, async move {
            let options = McpTransportSendOptions {
                signal: Some(send_signal),
                headers,
            };
            if let Err(error) = transport.send(&message, options).await
                && let Some(inner) = this.upgrade()
            {
                inner.cancel_pending(id, error, false, None);
            }
        });
        Ok(response)
    }

    async fn notify_internal(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        allow_connecting: bool,
    ) -> Result<(), McpTransportError> {
        let transport = self.require_transport(allow_connecting)?;
        transport
            .send(
                &JsonRpcMessage::Notification(JsonRpcNotification {
                    jsonrpc: JsonRpcVersion::V2,
                    method: method.to_string(),
                    params: params.map(Value::Object),
                }),
                McpTransportSendOptions::default(),
            )
            .await
    }

    fn require_transport(
        &self,
        allow_connecting: bool,
    ) -> Result<Arc<dyn McpTransport>, McpTransportError> {
        let fields = self.fields.lock();
        if let Some(transport) = &fields.transport
            && (fields.state == ClientState::Connected
                || (allow_connecting && fields.state == ClientState::Connecting))
        {
            return Ok(transport.clone());
        }
        Err(McpConnectionClosedError::new(Some(format!("MCP client is {}", fields.state))).into())
    }

    fn handle_message(&self, message: JsonRpcMessage) {
        match message {
            JsonRpcMessage::Response(response) => self.handle_response(response),
            JsonRpcMessage::Request(request) => {
                let Some(inner) = self.arc() else { return };
                let Some(runtime) = self.fields.lock().runtime.clone() else {
                    return;
                };
                let _detached =
                    start_now(&runtime, async move { inner.handle_request(request).await });
            }
            JsonRpcMessage::Notification(notification) => {
                self.handle_notification(&notification.method, notification.params)
            }
        }
    }

    fn handle_response(&self, message: JsonRpcResponse) {
        let (id, outcome) = match message {
            JsonRpcResponse::Success(JsonRpcSuccessResponse { id, result, .. }) => (id, Ok(result)),
            JsonRpcResponse::Error(JsonRpcErrorResponse { id, error, .. }) => (
                id,
                Err(McpError::new(error.code, error.message, error.data).into()),
            ),
        };
        let entry = own_id(&id).and_then(|own| self.remove_pending(own));
        let Some(entry) = entry else {
            self.emit_error(McpTransportError::message(format!(
                "Received response for unknown MCP request {}",
                js_string(&id.to_value())
            )));
            return;
        };
        let _ = entry.resolve.send(outcome);
    }

    async fn handle_request(&self, message: JsonRpcRequest) {
        let Some(transport) = self.fields.lock().transport.clone() else {
            return;
        };
        let handler = self
            .listeners
            .lock()
            .request_handlers
            .get(&message.method)
            .map(|(_, handler)| handler.clone());
        let Some(handler) = handler else {
            let response = error_response(
                message.id.clone(),
                JsonRpcErrorObject {
                    code: JSON_RPC_ERROR_CODES.method_not_found,
                    message: format!("Method not found: {}", message.method),
                    data: None,
                },
            );
            if let Err(error) = transport
                .send(&response, McpTransportSendOptions::default())
                .await
            {
                self.emit_error(error);
            }
            return;
        };
        let controller = AbortController::new();
        self.fields
            .lock()
            .incoming
            .push((message.id.clone(), controller.clone()));
        let answered = async {
            let result = handler(
                message.params.clone(),
                McpHandlerContext {
                    signal: controller.signal().clone(),
                },
            )
            .await?;
            let response =
                JsonRpcMessage::Response(JsonRpcResponse::Success(JsonRpcSuccessResponse {
                    jsonrpc: JsonRpcVersion::V2,
                    id: message.id.clone(),
                    result: response_or_empty(result),
                }));
            transport
                .send(&response, McpTransportSendOptions::default())
                .await
        }
        .await;
        if let Err(error) = answered {
            let response_error = match error {
                McpTransportError::Mcp(error) => JsonRpcErrorObject {
                    code: error.code,
                    message: error.message,
                    data: error.data,
                },
                error => JsonRpcErrorObject {
                    code: JSON_RPC_ERROR_CODES.internal_error,
                    message: error.to_string(),
                    data: None,
                },
            };
            if let Err(send_error) = transport
                .send(
                    &error_response(message.id.clone(), response_error),
                    McpTransportSendOptions::default(),
                )
                .await
            {
                self.emit_error(send_error);
            }
        }
        self.fields
            .lock()
            .incoming
            .retain(|(id, _)| *id != message.id);
    }

    fn handle_notification(&self, method: &str, params: Option<Value>) {
        if method == "notifications/progress" {
            self.handle_progress(params.as_ref());
        } else if method == "notifications/cancelled" {
            self.handle_cancelled(params.as_ref());
        } else if method == "notifications/subscriptions/acknowledged" {
            let acknowledge = self.subscription_of(params.as_ref()).and_then(|id| {
                self.fields
                    .lock()
                    .subscriptions
                    .get_mut(&id)
                    .and_then(|entry| entry.acknowledge.take())
            });
            if let Some(acknowledge) = acknowledge {
                let _ = acknowledge.send(read_subscription_filter(params.as_ref()));
            }
        }
        let listeners: Vec<NotificationListener> = self
            .listeners
            .lock()
            .notification_listeners
            .get(method)
            .map(|entries| {
                entries
                    .iter()
                    .map(|(_, listener)| listener.clone())
                    .collect()
            })
            .unwrap_or_default();
        for listener in listeners {
            listener(params.clone());
        }
    }

    fn handle_progress(&self, params: Option<&Value>) {
        let Some(params) = params.and_then(is_object) else {
            return;
        };
        let Some(token) = params
            .get("progressToken")
            .filter(|token| is_json_rpc_id(token))
        else {
            return;
        };
        if !params.get("progress").is_some_and(Value::is_number) {
            return;
        }
        let Some(token) = JsonRpcId::from_value(token).as_ref().and_then(own_id) else {
            return;
        };
        let (request_id, on_progress) = {
            let fields = self.fields.lock();
            let Some(&request_id) = fields.progress_requests.get(&token) else {
                return;
            };
            let Some(entry) = fields.pending.get(&request_id) else {
                return;
            };
            (request_id, entry.on_progress.clone())
        };
        self.arm_timeout(request_id);
        if let Some(on_progress) = on_progress
            && let Some(progress) =
                read_lenient::<ProgressNotification>(params, &["progressToken", "progress"])
        {
            on_progress(progress);
        }
    }

    /// Servers cancel requests they sent, and on the stateless revision end subscriptions this way.
    fn handle_cancelled(&self, params: Option<&Value>) {
        let Some(params) = params.and_then(is_object) else {
            return;
        };
        let Some(request_id) = params.get("requestId").and_then(JsonRpcId::from_value) else {
            return;
        };
        let incoming = self
            .fields
            .lock()
            .incoming
            .iter()
            .find(|(id, _)| *id == request_id)
            .map(|(_, controller)| controller.clone());
        if let Some(controller) = incoming {
            controller.abort(
                params
                    .get("reason")
                    .map(|reason| AbortReason::value(reason.clone())),
            );
        }
        let Some(id) = own_id(&request_id) else {
            return;
        };
        let ended_by_server = self
            .fields
            .lock()
            .subscriptions
            .get(&id)
            .map(|entry| entry.ended_by_server.clone());
        if let Some(ended_by_server) = ended_by_server {
            ended_by_server.store(true, Ordering::SeqCst);
            self.cancel_pending(
                id,
                McpConnectionClosedError::new(Some("MCP subscription ended".to_string())).into(),
                false,
                None,
            );
        }
    }

    fn subscription_of(&self, params: Option<&Value>) -> Option<i64> {
        let id = subscription_id_of(params)?;
        if !is_json_rpc_id(id) {
            return None;
        }
        JsonRpcId::from_value(id).as_ref().and_then(own_id)
    }

    fn arm_timeout(&self, id: i64) {
        let mut fields = self.fields.lock();
        let runtime = fields.runtime.clone();
        let Some(entry) = fields.pending.get_mut(&id) else {
            return;
        };
        if let Some(timer) = entry.timer.take() {
            timer.abort();
        }
        let timeout_ms = entry.timeout_ms;
        if !timeout_ms.is_finite() || timeout_ms <= 0.0 {
            return;
        }
        let Some(runtime) = runtime else { return };
        let this = self.this.clone();
        let cancellable = entry.cancellable;
        entry.timer = Some(runtime.spawn(async move {
            tokio::time::sleep(set_timeout_duration(timeout_ms)).await;
            if let Some(inner) = this.upgrade() {
                inner.cancel_pending(
                    id,
                    McpTimeoutError::new(timeout_ms).into(),
                    cancellable,
                    Some("Request timed out".to_string()),
                );
            }
        }));
    }

    fn cancel_pending(
        &self,
        id: i64,
        error: McpTransportError,
        notify_server: bool,
        reason: Option<String>,
    ) {
        let Some(entry) = self.remove_pending(id) else {
            return;
        };
        let _ = entry.resolve.send(Err(error));
        if !notify_server {
            return;
        }
        let (transport, runtime) = {
            let fields = self.fields.lock();
            (fields.transport.clone(), fields.runtime.clone())
        };
        let (Some(transport), Some(runtime)) = (transport, runtime) else {
            return;
        };
        let mut params = Map::new();
        params.insert("requestId".to_string(), Value::from(id));
        if let Some(reason) = reason.filter(|reason| !reason.is_empty()) {
            params.insert("reason".to_string(), Value::String(reason));
        }
        let message = JsonRpcMessage::Notification(JsonRpcNotification {
            jsonrpc: JsonRpcVersion::V2,
            method: "notifications/cancelled".to_string(),
            params: Some(Value::Object(params)),
        });
        let this = self.this.clone();
        let _detached = start_now(&runtime, async move {
            if let Err(error) = transport
                .send(&message, McpTransportSendOptions::default())
                .await
                && let Some(inner) = this.upgrade()
            {
                inner.emit_error(error);
            }
        });
    }

    /// Removes the request and releases its timer, abort listener and send signal.
    fn remove_pending(&self, id: i64) -> Option<PendingRequest> {
        let mut entry = {
            let mut fields = self.fields.lock();
            let entry = fields.pending.remove(&id)?;
            if let Some(progress_token) = entry.progress_token {
                fields.progress_requests.remove(&progress_token);
            }
            entry
        };
        entry.release();
        Some(entry)
    }

    fn handle_transport_close(&self) {
        self.mark_closed(McpConnectionClosedError::default().into());
    }

    /// Idempotent: rejects in-flight requests, aborts server requests we are serving, and flips the state.
    fn mark_closed(&self, error: McpTransportError) {
        let (was_closed, pending, incoming) = {
            let mut fields = self.fields.lock();
            let was_closed = fields.state == ClientState::Closed;
            fields.state = ClientState::Closed;
            fields.progress_requests.clear();
            (
                was_closed,
                std::mem::take(&mut fields.pending),
                std::mem::take(&mut fields.incoming),
            )
        };
        for (_, mut entry) in pending {
            entry.release();
            let _ = entry.resolve.send(Err(error.clone()));
        }
        for (_, controller) in incoming {
            controller.abort(Some(AbortReason::error(error.clone())));
        }
        if was_closed {
            return;
        }
        let listeners: Vec<CloseListener> = self
            .listeners
            .lock()
            .close_listeners
            .iter()
            .map(|(_, listener)| listener.clone())
            .collect();
        for listener in listeners {
            listener();
        }
    }

    fn emit_error(&self, error: McpTransportError) {
        let listeners: Vec<ErrorListener> = self
            .listeners
            .lock()
            .error_listeners
            .iter()
            .map(|(_, listener)| listener.clone())
            .collect();
        for listener in listeners {
            listener(error.clone());
        }
    }

    fn dispose_transport_listeners(&self) {
        let disposers = std::mem::take(&mut self.fields.lock().disposers);
        for dispose in disposers {
            dispose();
        }
    }
}

/// `result ?? {}`.
fn response_or_empty(result: Option<Value>) -> Value {
    match result {
        None | Some(Value::Null) => Value::Object(Map::new()),
        Some(result) => result,
    }
}

fn error_response(id: JsonRpcId, error: JsonRpcErrorObject) -> JsonRpcMessage {
    JsonRpcMessage::Response(JsonRpcResponse::Error(JsonRpcErrorResponse {
        jsonrpc: JsonRpcVersion::V2,
        id,
        error,
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::{Value, json};

    use super::{
        McpClient, McpClientOptions, read_lenient, validate_call_tool_result,
        validate_initialize_result,
    };
    use crate::protocol::jsonrpc::{JsonRpcMessage, parse_json_rpc_message};
    use crate::protocol::types::{McpProtocolMode, Tool};
    use crate::testing::create_in_memory_transport_pair;
    use crate::transports::transport::{McpTransport, McpTransportSendOptions};

    /// Connects to a server that answers every request with `result`.
    async fn connect_to(protocol: Option<McpProtocolMode>, result: Value) -> McpClient {
        let pair = create_in_memory_transport_pair();
        let server = pair.server.clone();
        let _ = pair.server.on_message(Arc::new(move |message| {
            let JsonRpcMessage::Request(request) = message else {
                return;
            };
            let response =
                json!({ "jsonrpc": "2.0", "id": request.id.to_value(), "result": result });
            let server = server.clone();
            tokio::spawn(async move {
                let response = parse_json_rpc_message(&response).unwrap();
                let _ = server
                    .send(&response, McpTransportSendOptions::default())
                    .await;
            });
        }));
        pair.server.start().await.unwrap();
        let client = McpClient::new(McpClientOptions {
            protocol,
            ..McpClientOptions::new("client", "1.0.0")
        });
        client.connect(pair.client).await.unwrap();
        client
    }

    // Upstream checks only that capabilities is an object, so mistyped members connect.
    #[tokio::test]
    async fn connects_to_servers_whose_capabilities_have_mistyped_members() {
        let capabilities =
            json!({ "tools": true, "logging": [], "resources": { "subscribe": "yes" } });
        let initialized = connect_to(
            None,
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": capabilities,
                "serverInfo": { "name": "s", "version": "1" },
            }),
        )
        .await;
        assert_eq!(
            initialized.server_capabilities().unwrap().0,
            *capabilities.as_object().unwrap()
        );
        initialized.close().await;
        let discovered = connect_to(
            Some(McpProtocolMode::Stateless),
            json!({
                "supportedVersions": ["2026-07-28"],
                "capabilities": capabilities,
                "_meta": "not an object",
            }),
        )
        .await;
        assert_eq!(
            discovered.server_capabilities().unwrap().tools(),
            Some(&json!(true))
        );
        discovered.close().await;
    }

    #[test]
    fn reads_results_upstream_casts_without_failing_on_mistyped_members() {
        let tool = json!({ "name": "t", "inputSchema": {}, "description": null, "annotations": { "readOnlyHint": "yes" } });
        let tool: Tool = read_lenient(tool.as_object().unwrap(), &["name", "inputSchema"]).unwrap();
        assert_eq!(
            serde_json::to_value(tool).unwrap(),
            json!({ "name": "t", "inputSchema": {} })
        );
        let result = validate_initialize_result(&json!({
            "protocolVersion": "2025-06-18",
            "capabilities": { "tools": true, "logging": [] },
            "serverInfo": { "name": "s", "version": "1", "title": 3 },
        }))
        .unwrap();
        assert_eq!(result.capabilities.tools(), Some(&json!(true)));
        assert_eq!(result.server_info.title, None);
        assert!(validate_call_tool_result(&json!({ "content": "x" })).is_err());
    }
}
