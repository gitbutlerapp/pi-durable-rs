//! Port of packages/mcp/src/transports/streamable-http.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `fetch` is `McpFetch` (auth_provider.rs), which takes a `reqwest::Request` without a signal. The transport
//!   races each fetch and each body read against the fetch's signal, and drops the response to cancel its body,
//!   which closes the connection as `reader.cancel()` does.
//! - Without `options.fetch`, requests go through one shared reqwest client (`default_fetch`), where upstream calls
//!   `globalThis.fetch`. Calling fetch "without a receiver" has no Rust meaning.
//! - Response bodies are streams of `Bytes` (`ByteStream`). `consume_sse_stream` takes one and drops it when it
//!   fails, as upstream cancels the reader.
//! - `McpHttpError` covers upstream's three classes: `McpHttpErrorKind` says which, and `name()` returns its
//!   `error.name`. `instanceof McpHttpError` is a match on `McpTransportError::Http`.
//! - A failed fetch or body read (`TypeError` from `fetch`) is `McpFetchError`, `McpTransportError::Fetch`.
//!   `isRetryable` treats it as upstream treats a `TypeError`. A fetch aborted by its signal fails with
//!   `McpAbortError` ("This operation was aborted").
//! - The transport's state lives behind an `Arc`, so the response and GET streams run as tokio tasks
//!   (`void this.consumeResponseStream(...)`, `void this.runGetStream()`).

use std::error::Error;
use std::fmt;
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::{AbortController, AbortSignal, TextDecoder};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Serialize;
use serde_json::Value;
use url::Url;

use crate::auth_provider::{AuthProvider, McpFetch, UnauthorizedContext};
use crate::protocol::http_headers::standard_request_headers;
use crate::protocol::jsonrpc::{
    JSON_RPC_ERROR_CODES, JsonRpcErrorObject, JsonRpcErrorResponse, JsonRpcId, JsonRpcMessage,
    JsonRpcResponse, JsonRpcVersion, McpAbortError, McpConnectionClosedError, is_object,
    normalize_own_request_id, parse_json_rpc_message,
};
use crate::protocol::types::STATELESS_PROTOCOL_VERSION;
use crate::transports::transport::{
    DEFAULT_MAX_MESSAGE_BYTES, McpTransport, McpTransportCloseListener, McpTransportError,
    McpTransportErrorListener, McpTransportMessageListener, McpTransportSendOptions,
    McpTransportUnsubscribe, TransportEvents, set_timeout_duration,
};

const MAX_ERROR_BODY_BYTES: usize = 8 * 1024;
const ERROR_MESSAGE_BODY_CHARS: usize = 500;
const DEFAULT_RECONNECT_INITIAL_DELAY_MS: f64 = 1_000.0;
const DEFAULT_RECONNECT_MAX_DELAY_MS: f64 = 30_000.0;
const DEFAULT_RECONNECT_MAX_RETRIES: u32 = 5;

/// A response body: its chunks as they arrive. Dropping it cancels the rest.
pub type ByteStream = BoxStream<'static, Result<Bytes, McpTransportError>>;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct SseEvent {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    pub data: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// `onId(id)`.
pub type SseIdListener<'a> = Box<dyn FnMut(&str) + Send + 'a>;

pub struct ConsumeSseOptions<'a> {
    pub max_event_bytes: Option<usize>,
    pub on_event: Box<dyn FnMut(SseEvent) + Send + 'a>,
    /// Called for every `id` field, including events without data (for example resumption priming events).
    pub on_id: Option<SseIdListener<'a>>,
    /// Called for every valid `retry` field, in milliseconds.
    pub on_retry: Option<Box<dyn FnMut(f64) + Send + 'a>>,
}

impl<'a> ConsumeSseOptions<'a> {
    /// Options with only `onEvent`.
    pub fn new(on_event: impl FnMut(SseEvent) + Send + 'a) -> ConsumeSseOptions<'a> {
        ConsumeSseOptions {
            max_event_bytes: None,
            on_event: Box::new(on_event),
            on_id: None,
            on_retry: None,
        }
    }
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static SSE_BYTES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Bytes the SSE parsers on this thread read so far: each chunk scanned for line ends, then each complete line.
/// Upstream's test counts the same with a spy on `Buffer.byteLength`.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn sse_bytes_read() -> usize {
    SSE_BYTES_READ.with(std::cell::Cell::get)
}

fn count_bytes_read(_bytes: usize) {
    #[cfg(feature = "test-hooks")]
    SSE_BYTES_READ.with(|read| read.set(read.get() + _bytes));
}

/// The parser state of `consumeSseStream`.
struct SseParser<'o, 'a> {
    options: &'o mut ConsumeSseOptions<'a>,
    max_event_bytes: usize,
    // The incomplete last line. Only new text is scanned and the line is read once when it ends, so a large
    // line arriving in many chunks costs time linear in its size.
    pending_line: String,
    pending_line_bytes: usize,
    event_name: Option<String>,
    event_id: Option<String>,
    data_lines: Vec<String>,
    // Bytes of the pending event's data, including the "\n" joins, so events streamed as many
    // short `data:` lines without a terminating blank line cannot grow without bound.
    data_bytes: usize,
    skip_leading_lf: bool,
}

impl SseParser<'_, '_> {
    fn exceeds(&self) -> McpTransportError {
        McpTransportError::message(format!(
            "MCP SSE event exceeds {} bytes",
            self.max_event_bytes
        ))
    }

    fn dispatch(&mut self) {
        if self.data_lines.is_empty() {
            self.event_name = None;
            self.event_id = None;
            return;
        }
        let data = self.data_lines.join("\n");
        let event = SseEvent {
            event: self.event_name.take().filter(|name| !name.is_empty()),
            data,
            id: self.event_id.take().filter(|id| !id.is_empty()),
        };
        (self.options.on_event)(event);
        self.data_lines = Vec::new();
        self.data_bytes = 0;
    }

    fn process_line(&mut self, line: &str) -> Result<(), McpTransportError> {
        count_bytes_read(line.len());
        if line.is_empty() {
            self.dispatch();
            return Ok(());
        }
        if line.starts_with(':') {
            return Ok(());
        }
        let colon = line.find(':');
        let field = match colon {
            Some(colon) => &line[..colon],
            None => line,
        };
        let mut value = match colon {
            Some(colon) => &line[colon + 1..],
            None => "",
        };
        if let Some(rest) = value.strip_prefix(' ') {
            value = rest;
        }
        if field == "data" {
            self.data_bytes += value.len() + usize::from(!self.data_lines.is_empty());
            if self.data_bytes > self.max_event_bytes {
                return Err(self.exceeds());
            }
            self.data_lines.push(value.to_string());
        } else if field == "event" {
            self.event_name = Some(value.to_string());
        } else if field == "id" && !value.contains('\0') {
            self.event_id = Some(value.to_string());
            if let Some(on_id) = self.options.on_id.as_mut() {
                on_id(value);
            }
        } else if field == "retry"
            && !value.is_empty()
            && value.bytes().all(|byte| byte.is_ascii_digit())
            && let Some(on_retry) = self.options.on_retry.as_mut()
        {
            on_retry(pi_js::string_to_number(value));
        }
        Ok(())
    }

    // SSE lines end with CRLF, LF, or a lone CR.
    fn consume_lines(&mut self, text: &str) -> Result<(), McpTransportError> {
        let bytes = text.as_bytes();
        count_bytes_read(bytes.len());
        let mut start = 0;
        let mut i = 0;
        while i < bytes.len() {
            let char = bytes[i];
            if char != b'\r' && char != b'\n' {
                i += 1;
                continue;
            }
            let line = if self.pending_line.is_empty() {
                self.process_line(&text[start..i])
            } else {
                let mut line = std::mem::take(&mut self.pending_line);
                line.push_str(&text[start..i]);
                self.process_line(&line)
            };
            line?;
            self.pending_line = String::new();
            self.pending_line_bytes = 0;
            if char == b'\r' {
                if i + 1 < bytes.len() {
                    if bytes[i + 1] == b'\n' {
                        i += 1;
                    }
                } else {
                    self.skip_leading_lf = true;
                }
            }
            i += 1;
            start = i;
        }
        let rest = &text[start..];
        self.pending_line.push_str(rest);
        self.pending_line_bytes += rest.len();
        Ok(())
    }

    fn consume_chunk(&mut self, mut text: &str) -> Result<(), McpTransportError> {
        // A CRLF split across chunks: the CR already ended the line, so drop the LF.
        if self.skip_leading_lf && !text.is_empty() {
            if let Some(rest) = text.strip_prefix('\n') {
                text = rest;
            }
            self.skip_leading_lf = false;
        }
        self.consume_lines(text)?;
        if self.pending_line_bytes > self.max_event_bytes {
            return Err(self.exceeds());
        }
        Ok(())
    }

    fn finish(&mut self, mut tail: &str) -> Result<(), McpTransportError> {
        if self.skip_leading_lf
            && let Some(rest) = tail.strip_prefix('\n')
        {
            tail = rest;
        }
        self.consume_lines(tail)?;
        if !self.pending_line.is_empty() {
            let line = std::mem::take(&mut self.pending_line);
            self.process_line(&line)?;
        }
        self.dispatch();
        Ok(())
    }
}

/// Reads server-sent events from `stream` until it ends. On an error, `stream` is dropped, which cancels it.
pub async fn consume_sse_stream(
    mut stream: ByteStream,
    mut options: ConsumeSseOptions<'_>,
) -> Result<(), McpTransportError> {
    let mut decoder = TextDecoder::default();
    let max_event_bytes = options.max_event_bytes.unwrap_or(DEFAULT_MAX_MESSAGE_BYTES);
    let mut parser = SseParser {
        options: &mut options,
        max_event_bytes,
        pending_line: String::new(),
        pending_line_bytes: 0,
        event_name: None,
        event_id: None,
        data_lines: Vec::new(),
        data_bytes: 0,
        skip_leading_lf: false,
    };
    while let Some(chunk) = stream.next().await {
        let text = decoder.decode(&chunk?, true);
        parser.consume_chunk(&text)?;
    }
    let tail = decoder.decode(&[], false);
    parser.finish(&tail)
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StreamableHttpReconnectOptions {
    /// Delay before the first reconnection attempt, unless the server sent a `retry` field. Default: 1000.
    pub initial_delay_ms: Option<f64>,
    /// Upper bound for the exponential backoff. Default: 30000.
    pub max_delay_ms: Option<f64>,
    /// Consecutive failed attempts before giving up on a stream. Default: 5.
    pub max_retries: Option<u32>,
}

#[derive(Clone, Default)]
pub struct StreamableHttpTransportOptions {
    /// `string | URL`.
    pub url: String,
    pub headers: Option<IndexMap<String, String>>,
    pub fetch: Option<McpFetch>,
    /// Open the server-to-client GET stream after initialization. Default: true.
    pub open_get_stream: Option<bool>,
    pub max_message_bytes: Option<usize>,
    pub auth_provider: Option<AuthProvider>,
    /// Reconnection of dropped SSE streams (the GET stream, and response streams that carry event IDs).
    pub reconnect: Option<StreamableHttpReconnectOptions>,
}

impl StreamableHttpTransportOptions {
    pub fn new(url: impl Into<String>) -> StreamableHttpTransportOptions {
        StreamableHttpTransportOptions {
            url: url.into(),
            ..StreamableHttpTransportOptions::default()
        }
    }
}

impl fmt::Debug for StreamableHttpTransportOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamableHttpTransportOptions")
            .field("url", &self.url)
            .field("headers", &self.headers)
            .field("fetch", &self.fetch.is_some())
            .field("open_get_stream", &self.open_get_stream)
            .field("max_message_bytes", &self.max_message_bytes)
            .field("auth_provider", &self.auth_provider)
            .field("reconnect", &self.reconnect)
            .finish()
    }
}

/// Which of upstream's HTTP error classes an `McpHttpError` is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpHttpErrorKind {
    /// `McpHttpError`.
    Http,
    /// `McpAuthRequiredError`, with the response's `WWW-Authenticate` header.
    AuthRequired { www_authenticate: Option<String> },
    /// `McpSessionExpiredError`.
    SessionExpired,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct McpHttpError {
    pub kind: McpHttpErrorKind,
    pub status: u16,
    pub message: String,
    pub body: String,
}

impl McpHttpError {
    pub fn new(status: u16, message: impl Into<String>, body: impl Into<String>) -> McpHttpError {
        McpHttpError {
            kind: McpHttpErrorKind::Http,
            status,
            message: message.into(),
            body: body.into(),
        }
    }

    /// `new McpAuthRequiredError(response, body)`.
    pub fn auth_required(response: &reqwest::Response, body: impl Into<String>) -> McpHttpError {
        McpHttpError {
            kind: McpHttpErrorKind::AuthRequired {
                www_authenticate: header(response.headers(), "www-authenticate"),
            },
            status: 401,
            message: "MCP server requires authentication".to_string(),
            body: body.into(),
        }
    }

    /// `new McpSessionExpiredError(body)`.
    pub fn session_expired(body: impl Into<String>) -> McpHttpError {
        McpHttpError {
            kind: McpHttpErrorKind::SessionExpired,
            status: 404,
            message: "MCP session expired".to_string(),
            body: body.into(),
        }
    }

    pub fn name(&self) -> &'static str {
        match self.kind {
            McpHttpErrorKind::Http => "McpHttpError",
            McpHttpErrorKind::AuthRequired { .. } => "McpAuthRequiredError",
            McpHttpErrorKind::SessionExpired => "McpSessionExpiredError",
        }
    }

    /// `wwwAuthenticate` of an `McpAuthRequiredError`.
    pub fn www_authenticate(&self) -> Option<&str> {
        match &self.kind {
            McpHttpErrorKind::AuthRequired { www_authenticate } => www_authenticate.as_deref(),
            McpHttpErrorKind::Http | McpHttpErrorKind::SessionExpired => None,
        }
    }
}

/// The `TypeError` `fetch` fails with when the request or its body fails on the network.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct McpFetchError {
    pub message: String,
    pub cause: Option<Arc<dyn Error + Send + Sync>>,
}

impl McpFetchError {
    pub fn new(
        message: impl Into<String>,
        cause: Option<Arc<dyn Error + Send + Sync>>,
    ) -> McpFetchError {
        McpFetchError {
            message: message.into(),
            cause,
        }
    }

    pub fn name(&self) -> &'static str {
        "TypeError"
    }
}

/// `headers.get(name)`: the values of `name` joined with ", ".
fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    let values: Vec<String> = headers
        .get_all(name)
        .iter()
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
        .collect();
    if values.is_empty() {
        None
    } else {
        Some(values.join(", "))
    }
}

/// A response with the signal its fetch ran under, which also aborts reading its body.
struct HttpResponse {
    response: reqwest::Response,
    signal: AbortSignal,
}

impl HttpResponse {
    fn status(&self) -> u16 {
        self.response.status().as_u16()
    }

    fn ok(&self) -> bool {
        (200..=299).contains(&self.status())
    }

    fn header(&self, name: &str) -> Option<String> {
        header(self.response.headers(), name)
    }

    fn body(self) -> ByteStream {
        body_stream(self.response, self.signal)
    }
}

/// The body of `response` as a stream that fails once `signal` aborts.
fn body_stream(response: reqwest::Response, signal: AbortSignal) -> ByteStream {
    futures::stream::unfold(Some(response), move |state| {
        let signal = signal.clone();
        async move {
            let mut response = state?;
            tokio::select! {
                biased;
                () = signal.wait() => Some((Err(fetch_abort_error()), None)),
                chunk = response.chunk() => match chunk {
                    Ok(Some(bytes)) => Some((Ok(bytes), Some(response))),
                    Ok(None) => None,
                    Err(error) => Some((
                        Err(McpFetchError::new("terminated", Some(Arc::new(error))).into()),
                        None,
                    )),
                },
            }
        }
    })
    .boxed()
}

/// The `AbortError` a fetch or body read rejects with once its signal aborts.
fn fetch_abort_error() -> McpTransportError {
    McpAbortError::new(Some("This operation was aborted".to_string())).into()
}

/// The error a fetch function failed with, as the transport reports it.
fn fetch_failure(error: Box<dyn Error + Send + Sync>) -> McpTransportError {
    match error.downcast::<McpTransportError>() {
        Ok(error) => *error,
        Err(error) => McpFetchError::new("fetch failed", Some(Arc::from(error))).into(),
    }
}

/// `globalThis.fetch`: a shared reqwest client. Node's fetch ignores the proxy environment variables, so the
/// client does too.
pub fn default_fetch() -> McpFetch {
    static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap_or_default()
    });
    Arc::new(|request| {
        Box::pin(async move {
            CLIENT
                .execute(request)
                .await
                .map_err(|error| Box::new(error) as Box<dyn Error + Send + Sync>)
        })
    })
}

/// `fetch(request, { signal })`.
async fn fetch_with_signal(
    fetch: &McpFetch,
    request: reqwest::Request,
    signal: &AbortSignal,
) -> Result<reqwest::Response, McpTransportError> {
    if signal.aborted() {
        return Err(fetch_abort_error());
    }
    tokio::select! {
        biased;
        () = signal.wait() => Err(fetch_abort_error()),
        response = fetch(request) => response.map_err(fetch_failure),
    }
}

fn content_type(response: &HttpResponse) -> Option<String> {
    let value = response.header("content-type")?;
    let first = value.split(';').next().unwrap_or("");
    Some(pi_js::trim(first).to_lowercase())
}

/// 401, or 403 with an `insufficient_scope` bearer challenge (step-up authorization).
fn needs_authorization(response: &reqwest::Response) -> bool {
    let status = response.status().as_u16();
    if status == 401 {
        return true;
    }
    if status != 403 {
        return false;
    }
    insufficient_scope(&header(response.headers(), "www-authenticate").unwrap_or_default())
}

/// `/(?:^|[\s,])error="?insufficient_scope"?/i`.
fn insufficient_scope(challenge: &str) -> bool {
    let lower = challenge.to_ascii_lowercase();
    lower.match_indices("error=").any(|(index, _)| {
        let preceded = lower[..index]
            .chars()
            .next_back()
            .is_none_or(|char| char == ',' || pi_js::is_js_whitespace(char));
        let rest = &lower[index + "error=".len()..];
        let rest = rest.strip_prefix('"').unwrap_or(rest);
        preceded && rest.starts_with("insufficient_scope")
    })
}

/// Statuses worth retrying when a stream fails to (re)open.
fn is_transient_status(status: u16) -> bool {
    status == 408 || status == 429 || status >= 500
}

/// Cancels the body of `response`.
fn discard(response: HttpResponse) {
    drop(response);
}

struct BodyText {
    text: String,
    truncated: bool,
}

/// Reads a response body as text, decoding chunks as they arrive. Once the body exceeds `max_bytes`, the rest is
/// cancelled and the text holds only the first `max_bytes` bytes.
async fn read_body_text(
    response: HttpResponse,
    max_bytes: usize,
) -> Result<BodyText, McpTransportError> {
    let mut body = response.body();
    let mut decoder = TextDecoder::default();
    let mut text = String::new();
    let mut remaining = max_bytes;
    while let Some(chunk) = body.next().await {
        let chunk = chunk?;
        if chunk.len() > remaining {
            drop(body);
            text.push_str(&decoder.decode(&chunk[..remaining], true));
            return Ok(BodyText {
                text,
                truncated: true,
            });
        }
        remaining -= chunk.len();
        text.push_str(&decoder.decode(&chunk, true));
    }
    text.push_str(&decoder.decode(&[], false));
    Ok(BodyText {
        text,
        truncated: false,
    })
}

fn describe_http_failure(status: u16, body: &str) -> String {
    let text = pi_js::trim(body);
    let snippet = if pi_js::utf16_len(text) > ERROR_MESSAGE_BODY_CHARS {
        format!(
            "{}...",
            pi_js::utf16_slice(text, 0, Some((ERROR_MESSAGE_BODY_CHARS - 3) as isize))
        )
    } else {
        text.to_string()
    };
    if snippet.is_empty() {
        format!("MCP HTTP request failed with status {status}")
    } else {
        format!("MCP HTTP request failed with status {status}: {snippet}")
    }
}

/// The JSON-RPC error in an HTTP error body, which servers on the stateless revision send with 4xx statuses.
pub fn json_rpc_error_in(body: &str) -> Option<JsonRpcErrorObject> {
    // The body nests as deep as `JSON.parse` reads; a `DropDeep` drops it without recursion.
    let parsed = pi_js::DropDeep(pi_js::json_parse(body).ok()?);
    let parsed = is_object(&parsed)?;
    if parsed.get("jsonrpc") != Some(&Value::String("2.0".to_string())) {
        return None;
    }
    let error = is_object(parsed.get("error")?)?;
    let code = error.get("code")?.as_f64()?;
    let message = error.get("message")?.as_str()?;
    Some(JsonRpcErrorObject {
        code: code as i64,
        message: message.to_string(),
        data: error
            .get("data")
            .map(|data| pi_js::DropDeep(pi_js::depth::clone_value(data))),
    })
}

#[derive(Default)]
struct StreamCursor {
    last_event_id: Option<String>,
    retry_ms: Option<f64>,
    /// Whether the stream delivered any event since it was (re)opened.
    received: bool,
}

#[derive(Default)]
struct State {
    started: bool,
    closed: bool,
    session_id_value: Option<String>,
    protocol_version: Option<String>,
    /// MCP 2026-07-28: no session, `Mcp-Method` and `Mcp-Name` headers, response streams that cannot be
    /// resumed, and closing a request's response stream cancels it.
    stateless: bool,
    get_stream_started: bool,
    /// Access token of the latest request, which `close()` reuses instead of asking the auth provider.
    last_token: Option<String>,
}

struct Inner {
    events: TransportEvents,
    url: Url,
    options: StreamableHttpTransportOptions,
    fetch: McpFetch,
    controller: AbortController,
    state: Mutex<State>,
}

pub struct StreamableHttpTransport {
    inner: Arc<Inner>,
}

impl fmt::Debug for StreamableHttpTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamableHttpTransport")
            .field("url", &self.inner.url.as_str())
            .finish_non_exhaustive()
    }
}

impl StreamableHttpTransport {
    /// Fails as `new URL(options.url)` does for an invalid URL.
    pub fn new(
        options: StreamableHttpTransportOptions,
    ) -> Result<StreamableHttpTransport, url::ParseError> {
        let url = Url::parse(&options.url)?;
        let fetch = options.fetch.clone().unwrap_or_else(default_fetch);
        Ok(StreamableHttpTransport {
            inner: Arc::new(Inner {
                events: TransportEvents::new(),
                url,
                options,
                fetch,
                controller: AbortController::new(),
                state: Mutex::new(State::default()),
            }),
        })
    }

    pub fn url(&self) -> &Url {
        &self.inner.url
    }

    pub fn options(&self) -> &StreamableHttpTransportOptions {
        &self.inner.options
    }

    pub fn session_id(&self) -> Option<String> {
        self.inner.state.lock().session_id_value.clone()
    }
}

#[async_trait]
impl McpTransport for StreamableHttpTransport {
    async fn start(&self) -> Result<(), McpTransportError> {
        let mut state = self.inner.state.lock();
        if state.started {
            return Err(McpTransportError::message(
                "MCP Streamable HTTP transport already started",
            ));
        }
        if state.closed {
            return Err(McpConnectionClosedError::default().into());
        }
        state.started = true;
        Ok(())
    }

    fn set_protocol_version(&self, version: &str) {
        let mut state = self.inner.state.lock();
        state.protocol_version = Some(version.to_string());
        state.stateless = version == STATELESS_PROTOCOL_VERSION;
        // A server that answered `initialize` with the stateless revision may have started a session.
        if state.stateless {
            state.session_id_value = None;
        }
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
        self.inner.events.on_message(listener)
    }

    fn on_error(&self, listener: McpTransportErrorListener) -> McpTransportUnsubscribe {
        self.inner.events.on_error(listener)
    }

    fn on_close(&self, listener: McpTransportCloseListener) -> McpTransportUnsubscribe {
        self.inner.events.on_close(listener)
    }

    fn sends_headers(&self) -> bool {
        true
    }
}

impl Inner {
    fn closed(&self) -> bool {
        self.state.lock().closed
    }

    async fn send(
        self: &Arc<Self>,
        message: &JsonRpcMessage,
        McpTransportSendOptions { signal, headers }: McpTransportSendOptions,
    ) -> Result<(), McpTransportError> {
        let stateless = {
            let state = self.state.lock();
            if !state.started || state.closed {
                return Err(McpConnectionClosedError::default().into());
            }
            state.stateless
        };
        let request = match message {
            JsonRpcMessage::Request(request) => Some(request),
            JsonRpcMessage::Notification(_) | JsonRpcMessage::Response(_) => None,
        };
        let stateless_request = stateless && request.is_some();
        // Aborting the request's response stream already cancelled it.
        if stateless
            && let JsonRpcMessage::Notification(notification) = message
            && notification.method == "notifications/cancelled"
        {
            return Ok(());
        }
        let mut request_headers = IndexMap::from([
            (
                "accept".to_string(),
                "application/json, text/event-stream".to_string(),
            ),
            ("content-type".to_string(), "application/json".to_string()),
        ]);
        if stateless_request && let Some(request) = request {
            request_headers.extend(headers.unwrap_or_default());
            request_headers.extend(standard_request_headers(
                &request.method,
                request.params.as_deref(),
            ));
        }
        let body = pi_js::to_string(message).map_err(McpTransportError::other)?;
        let response = self
            .authorized_fetch(
                reqwest::Method::POST,
                request_headers,
                Some(body),
                // Closing the connection cancels a stateless request, also before its response arrives.
                if stateless_request {
                    signal.clone()
                } else {
                    None
                },
                signal.as_ref(),
            )
            .await?;
        let status = response.status();
        if stateless_request
            && let Some(request) = request
            && (400..500).contains(&status)
            && status != 401
        {
            let body = read_body_text(response, MAX_ERROR_BODY_BYTES)
                .await
                .map(|body| body.text)
                .unwrap_or_default();
            let Some(error) = json_rpc_error_in(&body) else {
                return Err(
                    McpHttpError::new(status, describe_http_failure(status, &body), body).into(),
                );
            };
            self.events
                .emit_message(JsonRpcMessage::Response(JsonRpcResponse::Error(
                    JsonRpcErrorResponse {
                        jsonrpc: JsonRpcVersion::V2,
                        id: request.id.clone(),
                        error,
                    },
                )));
            return Ok(());
        }
        let response = self.check_response(response).await?;
        self.capture_session(&response);

        let Some(request) = request else {
            // Notifications and responses are acknowledged with 202 and carry no reply; ignore any body.
            discard(response);
            // The server-to-client stream may only open once the session is initialized.
            if let JsonRpcMessage::Notification(notification) = message
                && notification.method == "notifications/initialized"
            {
                self.start_get_stream();
            }
            return Ok(());
        };
        if status == 202 || status == 204 {
            return Err(McpHttpError::new(
                status,
                format!(
                    "MCP server accepted request {} without a response",
                    request.method
                ),
                "",
            )
            .into());
        }
        let content_type = content_type(&response);
        if content_type.as_deref() == Some("application/json") {
            let max_bytes = self
                .options
                .max_message_bytes
                .unwrap_or(DEFAULT_MAX_MESSAGE_BYTES);
            let BodyText { text, truncated } = read_body_text(response, max_bytes).await?;
            if truncated {
                return Err(McpTransportError::message(format!(
                    "MCP JSON response exceeds {max_bytes} bytes"
                )));
            }
            let body = pi_js::json_parse(&text)?;
            let items = match body {
                Value::Array(items) => items,
                body => vec![body],
            };
            let mut items = items.into_iter();
            while let Some(item) = items.next() {
                let message = parse_json_rpc_message(&item);
                // The body may nest deeper than `Value`'s recursive drop fits on the stack.
                pi_js::drop_deep(item);
                match message {
                    Ok(message) => self.events.emit_message(message),
                    Err(error) => {
                        items.for_each(pi_js::drop_deep);
                        return Err(error.into());
                    }
                }
            }
            return Ok(());
        }
        if content_type.as_deref() == Some("text/event-stream") {
            let inner = self.clone();
            let id = request.id.clone();
            tokio::spawn(async move {
                inner
                    .consume_response_stream(response.body(), id, signal)
                    .await;
            });
            return Ok(());
        }
        discard(response);
        Err(McpHttpError::new(
            status,
            format!(
                "Unsupported MCP response content type: {}",
                content_type.as_deref().unwrap_or("missing")
            ),
            "",
        )
        .into())
    }

    async fn close(self: &Arc<Self>) {
        let (started, session) = {
            let mut state = self.state.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            (state.started, state.session_id_value.is_some())
        };
        self.controller.abort(None);
        if started && session {
            // Best effort: the session expires on the server anyway. The auth provider may refresh tokens
            // over the network, so it is not asked here and closing never waits for a refresh.
            let last_token = self.state.lock().last_token.clone();
            if let Ok(headers) = self.build_headers(&IndexMap::new(), last_token.as_deref()) {
                let mut request = reqwest::Request::new(reqwest::Method::DELETE, self.url.clone());
                *request.headers_mut() = headers;
                let fetch = self.fetch.clone();
                let _ = tokio::time::timeout(std::time::Duration::from_secs(1), async move {
                    // Dropping the response discards it.
                    drop(fetch(request).await);
                })
                .await;
            }
        }
        self.events.emit_close();
    }

    /// Fetch with auth headers. A 401 (or a 403 asking for more scope) is handed to the auth provider
    /// once, and the request is retried with whatever credentials it left behind. `init_signal` aborts
    /// the fetch itself.
    ///
    /// `signal` only stops dispatch: getting a token or the authorization recovery can take a while, and a
    /// request its sender gave up on in the meantime must not reach the server. It does not abort the shared
    /// recovery, which other requests may wait for.
    async fn authorized_fetch(
        &self,
        method: reqwest::Method,
        init_headers: IndexMap<String, String>,
        body: Option<String>,
        init_signal: Option<AbortSignal>,
        signal: Option<&AbortSignal>,
    ) -> Result<HttpResponse, McpTransportError> {
        let on_unauthorized = self
            .options
            .auth_provider
            .as_ref()
            .and_then(|provider| provider.on_unauthorized.clone());
        let fetch_signal = match init_signal {
            Some(init_signal) => AbortSignal::any(&[self.controller.signal().clone(), init_signal]),
            None => self.controller.signal().clone(),
        };
        let mut attempt = 0;
        loop {
            let (headers, token) = self.headers(&init_headers).await?;
            if signal.is_some_and(AbortSignal::aborted) {
                return Err(McpAbortError::default().into());
            }
            let mut request = reqwest::Request::new(method.clone(), self.url.clone());
            *request.headers_mut() = headers;
            if let Some(body) = &body {
                *request.body_mut() = Some(body.clone().into());
            }
            let response = fetch_with_signal(&self.fetch, request, &fetch_signal).await?;
            let Some(on_unauthorized) = on_unauthorized.as_ref().filter(|_| attempt == 0) else {
                return Ok(HttpResponse {
                    response,
                    signal: fetch_signal,
                });
            };
            if !needs_authorization(&response) {
                return Ok(HttpResponse {
                    response,
                    signal: fetch_signal,
                });
            }
            // The context owns the response, so it is discarded once `onUnauthorized` settles.
            on_unauthorized(UnauthorizedContext {
                response,
                server_url: self.url.clone(),
                fetch: self.fetch.clone(),
                token,
            })
            .await?;
            attempt += 1;
        }
    }

    async fn headers(
        &self,
        extra: &IndexMap<String, String>,
    ) -> Result<(HeaderMap, Option<String>), McpTransportError> {
        let token = match &self.options.auth_provider {
            Some(provider) => (provider.token)().await?,
            None => None,
        };
        self.state.lock().last_token = token.clone();
        let headers = self.build_headers(extra, token.as_deref())?;
        Ok((headers, token.filter(|token| !token.is_empty())))
    }

    fn build_headers(
        &self,
        extra: &IndexMap<String, String>,
        token: Option<&str>,
    ) -> Result<HeaderMap, McpTransportError> {
        let mut headers = HeaderMap::new();
        for (name, value) in self.options.headers.iter().flatten() {
            set_header(&mut headers, name, value)?;
        }
        for (name, value) in extra {
            set_header(&mut headers, name, value)?;
        }
        let (session_id, protocol_version) = {
            let state = self.state.lock();
            (
                state.session_id_value.clone(),
                state.protocol_version.clone(),
            )
        };
        if let Some(session_id) = session_id.filter(|id| !id.is_empty()) {
            set_header(&mut headers, "Mcp-Session-Id", &session_id)?;
        }
        if let Some(protocol_version) = protocol_version.filter(|version| !version.is_empty()) {
            set_header(&mut headers, "MCP-Protocol-Version", &protocol_version)?;
        }
        if let Some(token) = token.filter(|token| !token.is_empty()) {
            set_header(&mut headers, "Authorization", &format!("Bearer {token}"))?;
        }
        Ok(headers)
    }

    fn capture_session(&self, response: &HttpResponse) {
        let session_id = response.header("mcp-session-id");
        let mut state = self.state.lock();
        if let Some(session_id) = session_id.filter(|id| !id.is_empty())
            && !state.stateless
        {
            state.session_id_value = Some(session_id);
        }
    }

    async fn check_response(
        &self,
        response: HttpResponse,
    ) -> Result<HttpResponse, McpTransportError> {
        if response.ok() {
            return Ok(response);
        }
        let status = response.status();
        let www_authenticate = header(response.response.headers(), "www-authenticate");
        // Reads only the excerpt the error keeps and cancels the rest, so a huge error body is never buffered.
        let body = read_body_text(response, MAX_ERROR_BODY_BYTES)
            .await
            .map(|body| body.text)
            .unwrap_or_default();
        if status == 401 {
            return Err(McpHttpError {
                kind: McpHttpErrorKind::AuthRequired { www_authenticate },
                status: 401,
                message: "MCP server requires authentication".to_string(),
                body,
            }
            .into());
        }
        let has_session = self.state.lock().session_id_value.is_some();
        if status == 404 && has_session {
            return Err(McpHttpError::session_expired(body).into());
        }
        Err(McpHttpError::new(status, describe_http_failure(status, &body), body).into())
    }

    async fn consume_sse(
        &self,
        stream: ByteStream,
        cursor: &Mutex<StreamCursor>,
        on_message: Option<&(dyn Fn(&JsonRpcMessage) + Send + Sync)>,
    ) -> Result<(), McpTransportError> {
        consume_sse_stream(
            stream,
            ConsumeSseOptions {
                max_event_bytes: Some(
                    self.options
                        .max_message_bytes
                        .unwrap_or(DEFAULT_MAX_MESSAGE_BYTES),
                ),
                on_id: Some(Box::new(|id| {
                    cursor.lock().last_event_id = Some(id.to_string());
                })),
                on_retry: Some(Box::new(|delay_ms| {
                    cursor.lock().retry_ms = Some(delay_ms);
                })),
                on_event: Box::new(|event| {
                    cursor.lock().received = true;
                    // Events without data prime resumption; other event types are not JSON-RPC.
                    if pi_js::trim(&event.data).is_empty()
                        || event.event.as_deref().is_some_and(|name| name != "message")
                    {
                        return;
                    }
                    let message = match pi_js::json_parse(&event.data)
                        .map_err(McpTransportError::from)
                        .and_then(|value| {
                            let message = parse_json_rpc_message(&value);
                            // The text may nest deeper than `Value`'s recursive drop fits on the stack.
                            pi_js::drop_deep(value);
                            message.map_err(McpTransportError::from)
                        }) {
                        Ok(message) => message,
                        Err(error) => {
                            self.events.emit_error(error);
                            return;
                        }
                    };
                    if let Some(on_message) = on_message {
                        on_message(&message);
                    }
                    self.events.emit_message(message);
                }),
            },
        )
        .await
    }

    /// Read the SSE stream answering one request. When the stream ends or breaks before the response
    /// arrives and the server assigned event IDs, resume it with GET and `Last-Event-ID`, as the
    /// server may close response streams at will. Otherwise, and always on the stateless revision,
    /// only this request fails.
    async fn consume_response_stream(
        self: Arc<Self>,
        body: ByteStream,
        request_id: JsonRpcId,
        signal: Option<AbortSignal>,
    ) {
        let cursor = Mutex::new(StreamCursor::default());
        let answered = std::sync::atomic::AtomicBool::new(false);
        let on_message = |message: &JsonRpcMessage| {
            if let JsonRpcMessage::Response(response) = message {
                let id = match response {
                    JsonRpcResponse::Success(success) => &success.id,
                    JsonRpcResponse::Error(error) => &error.id,
                };
                if normalize_own_request_id(id.clone()) == request_id {
                    answered.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
        };
        let mut stream = Some(body);
        let mut failure: Option<McpTransportError> = None;
        let mut attempt: u32 = 0;
        loop {
            if let Some(body) = stream.take() {
                match self.consume_sse(body, &cursor, Some(&on_message)).await {
                    Ok(()) => failure = None,
                    Err(error) => failure = Some(error),
                }
            }
            // An aborted `signal`: the request settled without this stream (timed out, cancelled).
            if answered.load(std::sync::atomic::Ordering::SeqCst)
                || self.closed()
                || signal.as_ref().is_some_and(AbortSignal::aborted)
            {
                return;
            }
            if failure
                .as_ref()
                .is_some_and(|error| !self.is_retryable(error))
            {
                break;
            }
            let (last_event_id, retry_ms) = {
                let mut cursor = cursor.lock();
                let stateless = self.state.lock().stateless;
                if stateless || cursor.last_event_id.is_none() || attempt >= self.max_retries() {
                    break;
                }
                if cursor.received {
                    attempt = 0;
                }
                cursor.received = false;
                (cursor.last_event_id.clone(), cursor.retry_ms)
            };
            let delay = self.reconnect_delay(attempt, retry_ms);
            attempt += 1;
            if !self.sleep(delay).await {
                return;
            }
            match self.open_sse_stream(last_event_id.as_deref()).await {
                Ok(opened) => stream = opened.map(HttpResponse::body),
                Err(error) => {
                    let retryable = self.is_retryable(&error);
                    failure = Some(error);
                    if !retryable {
                        break;
                    }
                    stream = None;
                }
            }
        }
        if self.closed() {
            return;
        }
        let reason = match &failure {
            None => "stream ended without a response".to_string(),
            Some(error) => error.to_string(),
        };
        self.events
            .emit_message(JsonRpcMessage::Response(JsonRpcResponse::Error(
                JsonRpcErrorResponse {
                    jsonrpc: JsonRpcVersion::V2,
                    id: request_id,
                    error: JsonRpcErrorObject {
                        code: JSON_RPC_ERROR_CODES.internal_error,
                        message: format!("MCP response stream failed: {reason}"),
                        data: None,
                    },
                },
            )));
    }

    fn start_get_stream(self: &Arc<Self>) {
        {
            let mut state = self.state.lock();
            if self.options.open_get_stream == Some(false)
                || state.get_stream_started
                || state.closed
            {
                return;
            }
            state.get_stream_started = true;
        }
        let inner = self.clone();
        tokio::spawn(async move { inner.run_get_stream().await });
    }

    /// Keep the server-to-client stream open, reconnecting with backoff when it drops.
    async fn run_get_stream(self: Arc<Self>) {
        let cursor = Mutex::new(StreamCursor::default());
        let mut attempt: u32 = 0;
        while !self.closed() {
            let last_event_id = cursor.lock().last_event_id.clone();
            let result = async {
                let Some(stream) = self.open_sse_stream(last_event_id.as_deref()).await? else {
                    // The server does not offer a GET stream.
                    return Ok(false);
                };
                let opened_at = Instant::now();
                self.consume_sse(stream.body(), &cursor, None).await?;
                // A stream that stayed up for a while counts as healthy, even if it was idle.
                if cursor.lock().received
                    || opened_at.elapsed().as_secs_f64() * 1000.0 > self.max_delay()
                {
                    attempt = 0;
                }
                Ok::<bool, McpTransportError>(true)
            }
            .await;
            match result {
                Ok(false) => return,
                Ok(true) => {}
                Err(error) => {
                    if self.closed() {
                        return;
                    }
                    if !self.is_retryable(&error) {
                        self.events.emit_error(error);
                        return;
                    }
                }
            }
            let retry_ms = {
                let mut cursor = cursor.lock();
                cursor.received = false;
                cursor.retry_ms
            };
            if attempt >= self.max_retries() {
                self.events.emit_error(McpTransportError::message(
                    "MCP server-to-client stream dropped and could not be reopened",
                ));
                return;
            }
            let delay = self.reconnect_delay(attempt, retry_ms);
            attempt += 1;
            if !self.sleep(delay).await {
                return;
            }
        }
    }

    /// Open a GET SSE stream. Resolves to `None` when the server answers 405 (no GET stream).
    async fn open_sse_stream(
        &self,
        last_event_id: Option<&str>,
    ) -> Result<Option<HttpResponse>, McpTransportError> {
        let mut headers = IndexMap::from([("accept".to_string(), "text/event-stream".to_string())]);
        if let Some(last_event_id) = last_event_id {
            headers.insert("last-event-id".to_string(), last_event_id.to_string());
        }
        let response = self
            .authorized_fetch(reqwest::Method::GET, headers, None, None, None)
            .await?;
        if response.status() == 405 {
            discard(response);
            return Ok(None);
        }
        let response = self.check_response(response).await?;
        self.capture_session(&response);
        let content_type = content_type(&response);
        if content_type.as_deref() != Some("text/event-stream") {
            let status = response.status();
            discard(response);
            return Err(McpHttpError::new(
                status,
                format!(
                    "Unsupported MCP GET response content type: {}",
                    content_type.as_deref().unwrap_or("missing")
                ),
                "",
            )
            .into());
        }
        Ok(Some(response))
    }

    /// Network failures and transient statuses are retried; auth, session, and protocol errors are not.
    /// `fetch` reports network failures, including a connection dropped mid-body, as `McpFetchError`.
    fn is_retryable(&self, error: &McpTransportError) -> bool {
        match error {
            McpTransportError::Http(error) => is_transient_status(error.status),
            McpTransportError::Fetch(_) => true,
            error => error
                .code()
                .is_some_and(|code| code.starts_with('E') || code.starts_with("UND_ERR")),
        }
    }

    fn reconnect_delay(&self, attempt: u32, server_delay_ms: Option<f64>) -> f64 {
        if let Some(server_delay_ms) = server_delay_ms {
            return server_delay_ms;
        }
        let initial = self
            .options
            .reconnect
            .and_then(|reconnect| reconnect.initial_delay_ms)
            .unwrap_or(DEFAULT_RECONNECT_INITIAL_DELAY_MS);
        (initial * 2f64.powi(attempt as i32)).min(self.max_delay())
    }

    fn max_delay(&self) -> f64 {
        self.options
            .reconnect
            .and_then(|reconnect| reconnect.max_delay_ms)
            .unwrap_or(DEFAULT_RECONNECT_MAX_DELAY_MS)
    }

    fn max_retries(&self) -> u32 {
        self.options
            .reconnect
            .and_then(|reconnect| reconnect.max_retries)
            .unwrap_or(DEFAULT_RECONNECT_MAX_RETRIES)
    }

    /// Resolves false when the transport closed while waiting.
    async fn sleep(&self, ms: f64) -> bool {
        let signal = self.controller.signal();
        if signal.aborted() {
            return false;
        }
        tokio::select! {
            biased;
            () = signal.wait() => false,
            () = tokio::time::sleep(set_timeout_duration(ms)) => true,
        }
    }
}

/// `headers.set(name, value)`, which fails as `Headers` does on an invalid name or value.
fn set_header(headers: &mut HeaderMap, name: &str, value: &str) -> Result<(), McpTransportError> {
    let invalid = || {
        McpTransportError::from(McpFetchError::new(
            format!("Headers.set: \"{name}\" is an invalid header"),
            None,
        ))
    };
    let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
    let value = HeaderValue::from_str(value.trim_matches([' ', '\t', '\r', '\n']))
        .map_err(|_| invalid())?;
    headers.insert(name, value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{describe_http_failure, insufficient_scope, json_rpc_error_in};

    #[test]
    fn recognizes_insufficient_scope_challenges() {
        assert!(insufficient_scope(
            r#"Bearer error="insufficient_scope", scope="admin""#
        ));
        assert!(insufficient_scope(
            "Bearer realm=x,ERROR=insufficient_scope"
        ));
        assert!(!insufficient_scope(r#"Bearer xerror="insufficient_scope""#));
        assert!(!insufficient_scope("Bearer"));
    }

    #[test]
    fn describes_http_failures_with_an_excerpt() {
        assert_eq!(
            describe_http_failure(400, "  bad  "),
            "MCP HTTP request failed with status 400: bad"
        );
        assert_eq!(
            describe_http_failure(500, ""),
            "MCP HTTP request failed with status 500"
        );
        let long = describe_http_failure(500, &"x".repeat(600));
        assert!(long.ends_with(&format!("{}...", "x".repeat(497))));
        assert!(
            json_rpc_error_in(r#"{"jsonrpc":"2.0","error":{"code":-1,"message":"m"}}"#).is_some()
        );
        assert!(json_rpc_error_in("nope").is_none());
    }
}
