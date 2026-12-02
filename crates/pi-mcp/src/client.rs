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
//! - Results (`Tool`, `Resource`, `CallToolResult`, `InitializeResult`, ...) keep the object the server sent,
//!   every member in its order, as upstream's casts do. Reading one as its type checks what upstream checks
//!   (`isTool`, `validateCallToolResult`, ...); their accessors read the other members leniently. The checks
//!   of `isTool`, `isResource` and `isResourceTemplate`, and the `name` that `toResource` and
//!   `toResourceTemplate` fill in, are in those types' constructors (protocol/types.rs).
//! - The public methods upstream declares `async` are plain functions that return a future. What upstream
//!   does before its first `await` (checking the state, assigning the request id, registering the request,
//!   starting its send, `close`'s `markClosed`) happens at the call; the future does the rest.
//! - `roots` is `McpRoots`: a list or a function. `setRequestHandler`, `onNotification`, `onError` and `onClose`
//!   return a function that removes what they added.
//! - `request<Result>` returns the result as JSON; callers read it with serde.
//! - `onProgress` gets the notification's params as the server sent them (`ProgressNotification`).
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
use pi_js::{AbortController, AbortSignal, DropDeep};
use serde_json::{Map, Value};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::protocol::content::CallToolResult;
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
    ClientCapabilities, Implementation, InitializeResult, InputRequest, InvalidObject,
    LATEST_PROTOCOL_VERSION, ListChangedCapability, ListResourceTemplatesResult,
    ListResourcesResult, LoggingLevel, McpProtocolMode, ProgressNotification, ReadResourceResult,
    Resource, ResourceTemplate, Root, STATELESS_PROTOCOL_VERSION, SUPPORTED_PROTOCOL_VERSIONS,
    ServerCapabilities, SubscriptionFilter, SupportedProtocolVersion, Tool,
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

/// Gets the notification's params, which nest as deep as `JSON.parse` reads, in a `DropDeep`.
pub type NotificationListener = Arc<dyn Fn(Option<DropDeep>) + Send + Sync>;
pub type ErrorListener = Arc<dyn Fn(McpTransportError) + Send + Sync>;
pub type CloseListener = Arc<dyn Fn() + Send + Sync>;
pub type ProgressListener = Arc<dyn Fn(ProgressNotification) + Send + Sync>;

/// The `{ signal }` handlers get.
#[derive(Clone, Debug)]
pub struct McpHandlerContext {
    pub signal: AbortSignal,
}

/// `(params, { signal }) => unknown`: the result, where `None` (upstream's `undefined`) answers `{}`.
///
/// The params come from the server and nest as deep as `JSON.parse` reads, so they come in a `DropDeep`.
pub type RequestHandler = Arc<
    dyn Fn(
            Option<DropDeep>,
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
            DropDeep<Map<String, Value>>,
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
    InitializeResult::try_from(pi_js::depth::clone_value(value)).map_err(|_| {
        McpError::new(
            JSON_RPC_ERROR_CODES.invalid_request,
            "Invalid MCP initialize result",
            None,
        )
    })
}

fn invalid(message: String) -> McpError {
    McpError::new(JSON_RPC_ERROR_CODES.invalid_request, message, None)
}

/// One page of a paginated list: the items under `key`, each read as `T`, which checks it as upstream's
/// `isItem` does.
struct ListPage<T> {
    items: Vec<T>,
    next_cursor: Option<String>,
}

fn validate_list_page<T: TryFrom<Map<String, Value>, Error = InvalidObject>>(
    method: &str,
    key: &str,
    value: &Value,
) -> Result<ListPage<T>, McpError> {
    let object = is_object(value);
    let items = object
        .and_then(|object| object.get(key))
        .and_then(Value::as_array);
    let (Some(object), Some(items)) = (object, items) else {
        return Err(invalid(format!("Invalid MCP {method} result")));
    };
    let mut checked = Vec::with_capacity(items.len());
    for item in items {
        let item = is_object(item)
            .and_then(|item| T::try_from(pi_js::depth::clone_object(item)).ok())
            .ok_or_else(|| invalid(format!("Invalid entry in MCP {method} result")))?;
        checked.push(item);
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

fn validate_read_resource_result(value: &Value) -> Result<ReadResourceResult, McpError> {
    if !is_object(value)
        .and_then(|object| object.get("contents"))
        .is_some_and(Value::is_array)
    {
        return Err(invalid("Invalid MCP resources/read result".to_string()));
    }
    ReadResourceResult::try_from(pi_js::depth::clone_value(value))
        .map_err(|_| invalid("Invalid contents in MCP resources/read result".to_string()))
}

/// `content` is required by the spec, but servers that only return `structuredContent` omit it (the SDK defaults it too).
/// `structuredContent` may be any JSON value, as MCP 2026-07-28 allows.
fn validate_call_tool_result(value: &Value) -> Result<CallToolResult, McpError> {
    CallToolResult::try_from(pi_js::depth::clone_value(value)).map_err(|_| {
        McpError::new(
            JSON_RPC_ERROR_CODES.invalid_request,
            "Invalid MCP tools/call result",
            None,
        )
    })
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
            client_info: Implementation::new(
                options.name.clone(),
                options.version.clone(),
                options.title.clone(),
            ),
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
    /// stateless revision, a result in the shape of `initialize` built from `server/discover`. Call it on a
    /// tokio runtime: timers and the work transport events start run on it.
    pub fn connect(
        &self,
        transport: Arc<dyn McpTransport>,
    ) -> BoxFuture<'static, Result<InitializeResult, McpTransportError>> {
        let inner = self.inner.clone();
        let runtime = Handle::current();
        {
            let mut fields = inner.fields.lock();
            if fields.state != ClientState::Idle {
                let error = McpTransportError::message(format!(
                    "Cannot connect MCP client in {} state",
                    fields.state
                ));
                return Box::pin(std::future::ready(Err(error)));
            }
            fields.state = ClientState::Connecting;
            fields.transport = Some(transport.clone());
            fields.runtime = Some(runtime.clone());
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

        // Runs at once up to its first wait, so `transport.start()` and the first request of the handshake
        // start at the call, as upstream's do.
        start_now(&runtime, async move {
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
                    inner.close().await;
                    Err(error)
                }
            }
        })
    }

    pub fn request(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<Value, McpTransportError>> {
        self.inner.request_connected(method, params, &options, None)
    }

    pub fn notify(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
    ) -> BoxFuture<'static, Result<(), McpTransportError>> {
        self.inner.notify_internal(method, params, false)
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
    pub fn ping(
        &self,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<(), McpTransportError>> {
        let method = if self.inner.fields.lock().stateless {
            "server/discover"
        } else {
            "ping"
        };
        let request = self.request(method, None, options);
        Box::pin(async move { request.await.map(|_| ()) })
    }

    /// Every tool, following `nextCursor` through all pages. On the stateless revision over HTTP, tools
    /// whose `x-mcp-header` annotations are invalid are left out and reported through `on_error`.
    pub fn list_tools(
        &self,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<Vec<Tool>, McpTransportError>> {
        self.inner.list_tools(&options)
    }

    /// Every resource, following `nextCursor` through all pages.
    pub fn list_resources(
        &self,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<Vec<Resource>, McpTransportError>> {
        self.inner.list_all("resources/list", "resources", &options)
    }

    /// One page of resources, starting at `cursor`.
    pub fn list_resources_page(
        &self,
        cursor: Option<&str>,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<ListResourcesResult, McpTransportError>> {
        let page =
            self.inner
                .list_page::<Resource>("resources/list", "resources", cursor, &options);
        Box::pin(async move {
            let page = page.await?;
            Ok(ListResourcesResult {
                resources: page.items,
                next_cursor: page.next_cursor,
                meta: None,
            })
        })
    }

    /// Every resource template, following `nextCursor` through all pages.
    pub fn list_resource_templates(
        &self,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<Vec<ResourceTemplate>, McpTransportError>> {
        self.inner
            .list_all("resources/templates/list", "resourceTemplates", &options)
    }

    /// One page of resource templates, starting at `cursor`.
    pub fn list_resource_templates_page(
        &self,
        cursor: Option<&str>,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<ListResourceTemplatesResult, McpTransportError>> {
        let page = self.inner.list_page::<ResourceTemplate>(
            "resources/templates/list",
            "resourceTemplates",
            cursor,
            &options,
        );
        Box::pin(async move {
            let page = page.await?;
            Ok(ListResourceTemplatesResult {
                resource_templates: page.items,
                next_cursor: page.next_cursor,
                meta: None,
            })
        })
    }

    pub fn read_resource(
        &self,
        uri: &str,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<ReadResourceResult, McpTransportError>> {
        let mut params = Map::new();
        params.insert("uri".to_string(), Value::String(uri.to_string()));
        let request = self.request("resources/read", Some(params), options);
        Box::pin(async move { Ok(validate_read_resource_result(&DropDeep(request.await?))?) })
    }

    /// Call a tool. On the stateless revision, arguments the tool marks with `x-mcp-header` go into
    /// `Mcp-Param-*` headers too; when the server reports that they do not match, the tools are listed
    /// again for their current annotations and the call is sent once more.
    pub fn call_tool(
        &self,
        name: &str,
        args: Option<Map<String, Value>>,
        options: McpRequestOptions,
    ) -> BoxFuture<'static, Result<CallToolResult, McpTransportError>> {
        let mut params = Map::new();
        params.insert("name".to_string(), Value::String(name.to_string()));
        if let Some(args) = &args {
            params.insert("arguments".to_string(), Value::Object(args.clone()));
        }
        let inner = self.inner.clone();
        let name = name.to_string();
        let first = inner.call_tool_once(&name, args.as_ref(), &params, &options);
        Box::pin(async move {
            match first.await {
                Ok(result) => Ok(result),
                Err(error) => {
                    let stateless = inner.fields.lock().stateless;
                    let mismatch = matches!(&error, McpTransportError::Mcp(error) if error.code == HEADER_MISMATCH_ERROR_CODE);
                    if !(stateless && mismatch) {
                        return Err(error);
                    }
                    inner
                        .list_tools(&McpRequestOptions {
                            signal: options.signal.clone(),
                            ..McpRequestOptions::default()
                        })
                        .await?;
                    inner
                        .call_tool_once(&name, args.as_ref(), &params, &options)
                        .await
                }
            }
        })
    }

    /// Open a `subscriptions/listen` stream of a server on the stateless revision, which delivers the
    /// notifications `filter` names to `on_notification` listeners. Resolves once the server acknowledged
    /// it; servers of earlier revisions send their notifications without one.
    pub fn listen(
        &self,
        filter: SubscriptionFilter,
        options: McpListenOptions,
    ) -> BoxFuture<'static, Result<McpSubscription, McpTransportError>> {
        let runtime = {
            let fields = self.inner.fields.lock();
            if !fields.stateless {
                let error = McpTransportError::message(
                    "subscriptions/listen needs a server on the stateless revision",
                );
                return Box::pin(std::future::ready(Err(error)));
            }
            fields.runtime.clone().unwrap_or_else(Handle::current)
        };
        let controller = AbortController::new();
        let outer = options.signal.clone().map(|signal| {
            let close = controller.clone();
            signal.add_abort_listener_guard(move || close.abort(None))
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
        let request = self.inner.request_internal(
            "subscriptions/listen",
            Some(params),
            &request_options,
            false,
            None,
            Some(on_id),
        );
        // The server ends a subscription with a result or `notifications/cancelled`; the client by aborting it.
        let closed = {
            let inner = self.inner.clone();
            let signal = controller.signal().clone();
            start_now(&runtime, async move {
                let outcome = match request.await {
                    Ok(_) => Ok(()),
                    Err(_) if ended_by_server.load(Ordering::SeqCst) || signal.aborted() => Ok(()),
                    Err(error) => Err(error),
                };
                if let Some(id) = *id.lock() {
                    inner.fields.lock().subscriptions.remove(&id);
                }
                // Upstream's `finally { removeEventListener(...) }`. The guard also removes it when the runtime
                // cancels this task as it shuts down.
                drop(outer);
                outcome
            })
        }
        .shared();
        Box::pin(async move {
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
        })
    }

    /// Closes the connection: what is pending fails and the close listeners run at the call; the future
    /// waits for the transport to close.
    pub fn close(&self) -> BoxFuture<'static, ()> {
        self.inner.close()
    }
}

impl ClientInner {
    fn arc(&self) -> Option<Arc<ClientInner>> {
        self.this.upgrade()
    }

    fn close(&self) -> BoxFuture<'static, ()> {
        let transport = self.fields.lock().transport.take();
        self.dispose_transport_listeners();
        self.mark_closed(McpConnectionClosedError::default().into());
        Box::pin(async move {
            if let Some(transport) = transport {
                transport.close().await;
            }
        })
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
        let result = validate_initialize_result(&DropDeep(
            self.request_internal("initialize", Some(params), &options, true, None, None)
                .await?,
        ))?;
        if result.protocol_version() == STATELESS_PROTOCOL_VERSION {
            return Err(InitializeFailure::Stateless(McpTransportError::message(
                "MCP server answered initialize with the stateless protocol revision",
            )));
        }
        if !SUPPORTED_PROTOCOL_VERSIONS.contains(&result.protocol_version()) {
            return Err(McpTransportError::message(format!(
                "MCP server selected unsupported protocol version {}",
                result.protocol_version()
            ))
            .into());
        }
        {
            let mut fields = self.fields.lock();
            fields.protocol_version = Some(result.protocol_version().to_string());
            fields.server_info = Some(result.server_info());
            fields.server_capabilities = Some(result.capabilities());
            fields.instructions = result.instructions().map(str::to_string);
        }
        transport.set_protocol_version(result.protocol_version());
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
        let discovered = validate_discover_result(&DropDeep(
            self.request_internal("server/discover", None, &options, true, None, None)
                .await?,
        ))?;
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
        Ok(InitializeResult::new(
            STATELESS_PROTOCOL_VERSION,
            result.capabilities,
            discovered.server_info.unwrap_or_default(),
            result.instructions,
        ))
    }

    fn list_tools(
        self: &Arc<Self>,
        options: &McpRequestOptions,
    ) -> BoxFuture<'static, Result<Vec<Tool>, McpTransportError>> {
        let listed = self.list_all::<Tool>("tools/list", "tools", options);
        let inner = self.clone();
        Box::pin(async move {
            let tools = listed.await?;
            let (stateless, sends_headers) = {
                let fields = inner.fields.lock();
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
                match tool_header_bindings(tool.input_schema()) {
                    ToolHeaderBindings::Invalid { reason } => {
                        inner.emit_error(McpTransportError::message(format!(
                            "Excluded MCP tool \"{}\": {reason}",
                            tool.name()
                        )));
                        continue;
                    }
                    ToolHeaderBindings::Valid { bindings } => {
                        if !bindings.is_empty() {
                            headers.insert(tool.name().to_string(), bindings);
                        }
                    }
                }
                kept.push(tool);
            }
            inner.fields.lock().tool_headers = headers;
            Ok(kept)
        })
    }

    fn list_page<T: TryFrom<Map<String, Value>, Error = InvalidObject> + Send + 'static>(
        self: &Arc<Self>,
        method: &str,
        key: &str,
        cursor: Option<&str>,
        options: &McpRequestOptions,
    ) -> BoxFuture<'static, Result<ListPage<T>, McpTransportError>> {
        let params = cursor.map(|cursor| {
            let mut params = Map::new();
            params.insert("cursor".to_string(), Value::String(cursor.to_string()));
            params
        });
        let request = self.request_connected(method, params, options, None);
        let (method, key) = (method.to_string(), key.to_string());
        Box::pin(async move {
            Ok(validate_list_page(
                &method,
                &key,
                &DropDeep(request.await?),
            )?)
        })
    }

    /// Every item of a paginated list method.
    fn list_all<T: TryFrom<Map<String, Value>, Error = InvalidObject> + Send + 'static>(
        self: &Arc<Self>,
        method: &'static str,
        key: &'static str,
        options: &McpRequestOptions,
    ) -> BoxFuture<'static, Result<Vec<T>, McpTransportError>> {
        let first = self.list_page::<T>(method, key, None, options);
        let inner = self.clone();
        let options = options.clone();
        Box::pin(async move {
            let mut items = Vec::new();
            let mut cursors = std::collections::HashSet::new();
            let mut next = first;
            for _ in 0..MAX_LIST_PAGES {
                let page = next.await?;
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
                next = inner.list_page::<T>(method, key, Some(&next_cursor), &options);
            }
            Err(McpTransportError::message(format!(
                "MCP {method} exceeded {MAX_LIST_PAGES} pages"
            )))
        })
    }

    /// One `tools/call` with the `Mcp-Param-*` headers of the tool's current bindings (`callTool`'s `call`).
    fn call_tool_once(
        self: &Arc<Self>,
        name: &str,
        args: Option<&Map<String, Value>>,
        params: &Map<String, Value>,
        options: &McpRequestOptions,
    ) -> BoxFuture<'static, Result<CallToolResult, McpTransportError>> {
        let bindings = self.fields.lock().tool_headers.get(name).cloned();
        let headers = bindings.map(|bindings| tool_param_headers(&bindings, args));
        let request = self.request_connected("tools/call", Some(params.clone()), options, headers);
        Box::pin(async move { Ok(validate_call_tool_result(&DropDeep(request.await?))?) })
    }

    /// A request on the connection. On the stateless revision, a result that asks for input is answered
    /// with the handlers of the input requests' methods, and one of an extension result type with
    /// `on_extension_result`; the request is sent again with the answers until it completes. Every attempt
    /// is a new JSON-RPC request.
    fn request_connected(
        self: &Arc<Self>,
        method: &str,
        params: Option<Map<String, Value>>,
        options: &McpRequestOptions,
        headers: Option<IndexMap<String, String>>,
    ) -> BoxFuture<'static, Result<Value, McpTransportError>> {
        if !self.fields.lock().stateless {
            return self.request_internal(method, params, options, false, headers, None);
        }
        let params = params.unwrap_or_default();
        let first = self.request_internal(
            method,
            Some(params.clone()),
            options,
            false,
            headers.clone(),
            None,
        );
        let inner = self.clone();
        let method = method.to_string();
        let options = options.clone();
        Box::pin(async move {
            let mut response = DropDeep(first.await?);
            let mut round = 0;
            loop {
                let result = read_stateless_result(&method, &response)?;
                if let StatelessResult::Complete { result } = result {
                    return Ok(result.into_inner());
                }
                if round + 1 >= MAX_INPUT_ROUNDS {
                    return Err(McpTransportError::message(format!(
                        "MCP {method} still asks for input after {MAX_INPUT_ROUNDS} rounds"
                    )));
                }
                let input = inner.answer_result(&method, result, &options).await?;
                let mut attempt = params.clone();
                attempt.extend(input);
                response = DropDeep(
                    inner
                        .request_internal(
                            &method,
                            Some(attempt),
                            &options,
                            false,
                            headers.clone(),
                            None,
                        )
                        .await?,
                );
                round += 1;
            }
        })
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
                request
                    .params
                    .map(|params| DropDeep(Value::Object(params.into_inner()))),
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

    fn request_internal(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        options: &McpRequestOptions,
        allow_connecting: bool,
        headers: Option<IndexMap<String, String>>,
        on_id: Option<Box<dyn FnOnce(i64) + Send>>,
    ) -> BoxFuture<'static, Result<Value, McpTransportError>> {
        let started = self.start_request(method, params, options, allow_connecting, headers, on_id);
        Box::pin(async move {
            started?
                .await
                .unwrap_or_else(|_| Err(McpConnectionClosedError::default().into()))
        })
    }

    /// The part of `requestInternal` before it waits: registers the request and starts sending it. The
    /// state check and the registration share one hold of the lock `mark_closed` takes, so a request either
    /// fails as closed or is rejected by the close.
    fn start_request(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        options: &McpRequestOptions,
        allow_connecting: bool,
        headers: Option<IndexMap<String, String>>,
        on_id: Option<Box<dyn FnOnce(i64) + Send>>,
    ) -> Result<oneshot::Receiver<Result<Value, McpTransportError>>, McpTransportError> {
        let progress_requested = options.on_progress.is_some();
        let (resolve, response) = oneshot::channel();
        let send_controller = AbortController::new();
        let send_signal = send_controller.signal().clone();
        // The spec forbids cancelling `initialize`.
        let cancellable = method != "initialize";
        let (transport, id, stateless, runtime) = {
            let mut fields = self.fields.lock();
            let transport = Self::connected_transport(&fields, allow_connecting)?;
            if options.signal.as_ref().is_some_and(AbortSignal::aborted) {
                return Err(McpAbortError::default().into());
            }
            let id = fields.next_request_id;
            fields.next_request_id += 1;
            let progress_token = progress_requested.then_some(id);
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
            (transport, id, fields.stateless, fields.runtime.clone())
        };
        let runtime = runtime.unwrap_or_else(Handle::current);
        if let Some(on_id) = on_id {
            on_id(id);
        }
        let progress_token = progress_requested.then_some(id);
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
            params: request_params.map(|params| DropDeep(Value::Object(params))),
        });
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
        // After the send started: a signal that aborts from another thread from here on cancels a request
        // that is already on its way, as an abort after upstream's synchronous start does.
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
        Ok(response)
    }

    fn notify_internal(
        &self,
        method: &str,
        params: Option<Map<String, Value>>,
        allow_connecting: bool,
    ) -> BoxFuture<'static, Result<(), McpTransportError>> {
        let (transport, runtime) = {
            let fields = self.fields.lock();
            match Self::connected_transport(&fields, allow_connecting) {
                Ok(transport) => (transport, fields.runtime.clone()),
                Err(error) => return Box::pin(std::future::ready(Err(error))),
            }
        };
        let message = JsonRpcMessage::Notification(JsonRpcNotification {
            jsonrpc: JsonRpcVersion::V2,
            method: method.to_string(),
            params: params.map(|params| DropDeep(Value::Object(params))),
        });
        let send = async move {
            transport
                .send(&message, McpTransportSendOptions::default())
                .await
        };
        match runtime {
            Some(runtime) => start_now(&runtime, send),
            None => Box::pin(send),
        }
    }

    /// `requireTransport`, under the hold of the client's lock that the caller has.
    fn connected_transport(
        fields: &Fields,
        allow_connecting: bool,
    ) -> Result<Arc<dyn McpTransport>, McpTransportError> {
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
            JsonRpcResponse::Success(JsonRpcSuccessResponse { id, result, .. }) => {
                (id, Ok(result.into_inner()))
            }
            JsonRpcResponse::Error(JsonRpcErrorResponse { id, error, .. }) => (
                id,
                Err(McpError {
                    code: error.code,
                    message: error.message,
                    data: error.data,
                }
                .into()),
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
        // A request that settled before its response leaves the result to drop, as deep as `JSON.parse` reads.
        if let Err(Ok(result)) = entry.resolve.send(outcome) {
            pi_js::drop_deep(result);
        }
    }

    async fn handle_request(&self, mut message: JsonRpcRequest) {
        // The params may nest as deep as `JSON.parse` reads; dropped without recursion on every path out.
        let mut params = message.params.take();
        let handler = self
            .listeners
            .lock()
            .request_handlers
            .get(&message.method)
            .map(|(_, handler)| handler.clone());
        let controller = AbortController::new();
        // The transport check and the controller's registration share one hold of the lock `mark_closed`
        // takes, so a close either comes first (no transport) or aborts the controller.
        let transport = {
            let mut fields = self.fields.lock();
            let Some(transport) = fields.transport.clone() else {
                return;
            };
            if handler.is_some() {
                fields
                    .incoming
                    .push((message.id.clone(), controller.clone()));
            }
            transport
        };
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
        let answered = async {
            let result = handler(
                params.take(),
                McpHandlerContext {
                    signal: controller.signal().clone(),
                },
            )
            .await?;
            let response =
                JsonRpcMessage::Response(JsonRpcResponse::Success(JsonRpcSuccessResponse {
                    jsonrpc: JsonRpcVersion::V2,
                    id: message.id.clone(),
                    result: DropDeep(response_or_empty(result)),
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

    fn handle_notification(&self, method: &str, params: Option<DropDeep>) {
        if method == "notifications/progress" {
            self.handle_progress(params.as_deref());
        } else if method == "notifications/cancelled" {
            self.handle_cancelled(params.as_deref());
        } else if method == "notifications/subscriptions/acknowledged" {
            let acknowledge = self.subscription_of(params.as_deref()).and_then(|id| {
                self.fields
                    .lock()
                    .subscriptions
                    .get_mut(&id)
                    .and_then(|entry| entry.acknowledge.take())
            });
            if let Some(acknowledge) = acknowledge {
                let _ = acknowledge.send(read_subscription_filter(params.as_deref()));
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
            && let Ok(progress) = ProgressNotification::try_from(params.clone())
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
            params: Some(DropDeep(Value::Object(params))),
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
        McpClient, McpClientOptions, validate_call_tool_result, validate_initialize_result,
    };
    use crate::protocol::jsonrpc::{JsonRpcMessage, parse_json_rpc_message};
    use crate::protocol::types::McpProtocolMode;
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
            *initialized.server_capabilities().unwrap().0,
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
    fn reads_results_upstream_casts_keeping_every_member() {
        let result = validate_initialize_result(&json!({
            "protocolVersion": "2025-06-18",
            "capabilities": { "tools": true, "logging": [] },
            "serverInfo": { "name": "s", "version": "1", "title": 3, "websiteUrl": "https://s" },
            "_meta": { "x": 1 },
        }))
        .unwrap();
        assert_eq!(result.capabilities().tools(), Some(&json!(true)));
        assert_eq!(result.server_info().title(), None);
        assert_eq!(
            serde_json::to_value(result.server_info()).unwrap(),
            json!({ "name": "s", "version": "1", "title": 3, "websiteUrl": "https://s" })
        );
        assert_eq!(result.meta(), json!({ "x": 1 }).as_object());
        assert!(validate_call_tool_result(&json!({ "content": "x" })).is_err());
        let called = validate_call_tool_result(&json!({ "isError": "true", "x-ext": 1 })).unwrap();
        assert!(called.is_error());
        assert_eq!(
            serde_json::to_value(called).unwrap(),
            json!({ "isError": "true", "x-ext": 1, "content": [] })
        );
    }

    /// A program on a `PipeTransport` that answers each request with the JSON text `results` holds for its method,
    /// and a JSON-RPC error for other methods, as `mcpClient` in oracle/adapters/json-depth.mjs does.
    struct AnsweringPipe {
        handlers: crate::transports::pipe::McpPipeHandlers,
        results: Arc<std::collections::HashMap<String, String>>,
        exited: tokio::sync::watch::Sender<bool>,
    }

    impl crate::transports::pipe::McpPipe for AnsweringPipe {
        fn write(&self, data: &[u8]) {
            let message = pi_js::json_parse(std::str::from_utf8(data).unwrap()).unwrap();
            let (Some(id), Some(method)) = (message.get("id"), message["method"].as_str()) else {
                return;
            };
            let id = pi_js::stringify(id);
            let line = match self.results.get(method) {
                Some(result) => format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{result}}}"#),
                None => format!(
                    r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32601,"message":"Method not found"}}}}"#
                ),
            } + "\n";
            let handlers = self.handlers.clone();
            tokio::spawn(async move { handlers.on_stdout(line.as_bytes()) });
        }

        fn close_stdin(&self) {
            self.exited.send_replace(true);
        }

        fn close(&self) {
            self.exited.send_replace(true);
        }

        fn exited(
            &self,
        ) -> futures::future::BoxFuture<
            'static,
            Result<(), crate::transports::transport::McpTransportError>,
        > {
            let mut exited = self.exited.subscribe();
            Box::pin(async move {
                let _ = exited.wait_for(|exited| *exited).await;
                Ok(())
            })
        }
    }

    /// What `mcpClient` in oracle/adapters/json-depth.mjs reports, from the Rust client.
    async fn mcp_client_report(results: std::collections::HashMap<String, String>) -> Value {
        let results = Arc::new(results);
        let transport = crate::transports::pipe::PipeTransport::new(
            crate::transports::pipe::PipeTransportOptions::new(Box::new(move |handlers| {
                let results = results.clone();
                Box::pin(async move {
                    let pipe: Arc<dyn crate::transports::pipe::McpPipe> = Arc::new(AnsweringPipe {
                        handlers,
                        results,
                        exited: tokio::sync::watch::Sender::new(false),
                    });
                    Ok(pipe)
                })
            })),
        );
        let client = McpClient::new(McpClientOptions::new("client", "1.0.0"));
        let mut report = serde_json::Map::new();
        let steps = async {
            client.connect(Arc::new(transport)).await?;
            let capabilities = pi_js::DropDeep(Value::Object(
                client
                    .server_capabilities()
                    .unwrap_or_default()
                    .0
                    .into_inner(),
            ));
            let info = pi_js::DropDeep(Value::from(client.server_info().unwrap_or_default()));
            report.insert(
                "server".to_owned(),
                json!({
                    "capabilities": pi_js::depth::depth_of(&capabilities),
                    "info": pi_js::depth::depth_of(&info),
                    "instructions": client.instructions(),
                }),
            );
            let tools = client.list_tools(Default::default()).await?;
            report.insert(
                "tools".to_owned(),
                tools
                    .iter()
                    .map(|tool| {
                        let schema = Value::Object(pi_js::depth::clone_object(tool.input_schema()));
                        let report = json!({ "name": tool.name(), "depth": pi_js::depth::depth_of(&schema) });
                        pi_js::drop_deep(schema);
                        report
                    })
                    .collect(),
            );
            let result = client
                .call_tool(
                    tools[0].name(),
                    Some(serde_json::Map::new()),
                    Default::default(),
                )
                .await?;
            report.insert(
                "call".to_owned(),
                json!({
                    "content": result.content().len(),
                    "depth": result.structured_content().map_or(0, pi_js::depth::depth_of),
                }),
            );
            Ok::<_, crate::transports::transport::McpTransportError>(())
        };
        if let Err(error) = steps.await {
            report.insert(
                "error".to_owned(),
                json!({ "name": "Error", "message": error.to_string() }),
            );
        }
        client.close().await;
        Value::Object(report)
    }

    /// An `initialize` result whose capabilities and server info nest 1,000 and 100,000 levels deep, tools whose
    /// input schema does and a call whose structured content does, read by a client on a thread with a 2 MiB stack,
    /// as upstream's client reads them.
    #[test]
    fn results_nested_1_000_and_100_000_levels_deep_arrive_as_upstream_delivers_them() {
        for depth in [1_000, 100_000] {
            let deep = format!("{}{}", "[".repeat(depth - 1), "]".repeat(depth - 1));
            let results: std::collections::HashMap<String, String> = [
                (
                    "initialize",
                    format!(
                        r#"{{"protocolVersion":"2025-06-18","capabilities":{{"tools":{{}},"x":{deep}}},"serverInfo":{{"name":"s","version":"1","x":{deep}}},"instructions":"i","x":{deep}}}"#
                    ),
                ),
                (
                    "tools/list",
                    format!(
                        r#"{{"tools":[{{"name":"deep","inputSchema":{{"type":"object","x":{deep}}},"x":{deep}}},{{"name":"flat","inputSchema":{{}}}}],"x":{deep}}}"#
                    ),
                ),
                (
                    "tools/call",
                    format!(
                        r#"{{"content":[{{"type":"text","text":"ok","x":{deep}}}],"structuredContent":{deep},"x":{deep}}}"#
                    ),
                ),
            ]
            .into_iter()
            .map(|(method, result)| (method.to_owned(), result))
            .collect();
            let expected = pi_oracle::Oracle::shared()
                .call(
                    "./adapters/json-depth.mjs",
                    "mcpClient",
                    &[serde_json::to_value(&results).unwrap()],
                )
                .unwrap();
            let actual = std::thread::Builder::new()
                .stack_size(2 * 1024 * 1024)
                .spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(mcp_client_report(results))
                })
                .unwrap()
                .join()
                .unwrap();
            assert_eq!(actual["call"]["depth"], json!(depth - 1), "{depth}");
            assert_eq!(actual["server"]["capabilities"], json!(depth), "{depth}");
            assert_eq!(actual, expected, "{depth}");
        }
    }
}
