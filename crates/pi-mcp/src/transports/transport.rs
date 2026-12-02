//! Port of packages/mcp/src/transports/transport.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `McpTransport` is an `async_trait` trait object. `close()` cannot fail, as no upstream transport rejects it.
//!   `setProtocolVersion?` is a provided method that does nothing, and `sendsHeaders?` one that returns false.
//! - Listeners receive what JavaScript passes as one shared object as a clone per listener. Each call of `on_*`
//!   adds its own entry, where a JavaScript `Set` keeps a listener added twice once.
//! - `McpTransportError` is the `Error` a transport reports or rejects with: the errors of `protocol/jsonrpc.rs`,
//!   `JSON.parse`'s `SyntaxError`, Node's system errors (`McpSystemError`, with their `code`), `new Error(message)`,
//!   and any other error. `toError` has no counterpart: every error is already one of these. The Streamable HTTP
//!   transport adds `McpHttpError` and fetch's `TypeError` (`McpFetchError`). The client (client.rs) fails `connect`
//!   with `McpInitializeRejectedError`, so the errors of a client call are this type too.
//! - `set_timeout_duration` is the delay Node gives `setTimeout`, shared by the transports.

use std::fmt;
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::AbortSignal;

use crate::client::McpInitializeRejectedError;
use crate::protocol::jsonrpc::{
    JsonRpcMessage, McpAbortError, McpConnectionClosedError, McpError, McpTimeoutError,
};
use crate::transports::streamable_http::{McpFetchError, McpHttpError};

pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

pub type McpTransportMessageListener = Arc<dyn Fn(JsonRpcMessage) + Send + Sync>;
pub type McpTransportErrorListener = Arc<dyn Fn(McpTransportError) + Send + Sync>;
pub type McpTransportCloseListener = Arc<dyn Fn() + Send + Sync>;

/// Removes the listener an `on_*` call added; returns whether it was still there, as `Set.delete` does.
pub type McpTransportUnsubscribe = Box<dyn Fn() -> bool + Send + Sync>;

#[derive(Clone, Debug, Default)]
pub struct McpTransportSendOptions {
    /// Aborted once the sender no longer waits for a reply (the request was cancelled, timed out, answered,
    /// or the client closed). A transport must not dispatch the message after that, for example when
    /// retrying it after an authorization refresh. It does not undo a message already dispatched.
    pub signal: Option<AbortSignal>,
    /// HTTP headers for this message (`Mcp-Param-*` of MCP 2026-07-28), for transports with `sends_headers`.
    pub headers: Option<IndexMap<String, String>>,
}

#[async_trait]
pub trait McpTransport: Send + Sync {
    async fn start(&self) -> Result<(), McpTransportError>;
    async fn send(
        &self,
        message: &JsonRpcMessage,
        options: McpTransportSendOptions,
    ) -> Result<(), McpTransportError>;
    async fn close(&self);
    fn on_message(&self, listener: McpTransportMessageListener) -> McpTransportUnsubscribe;
    fn on_error(&self, listener: McpTransportErrorListener) -> McpTransportUnsubscribe;
    fn on_close(&self, listener: McpTransportCloseListener) -> McpTransportUnsubscribe;
    /// True for transports whose messages are HTTP requests, which send [`McpTransportSendOptions::headers`].
    /// On MCP 2026-07-28, the client then also leaves out tools whose `x-mcp-header` annotations are invalid.
    fn sends_headers(&self) -> bool {
        false
    }
    /// The negotiated protocol version, for transports that send it with every message. Also called with
    /// `2026-07-28` before the first request of the stateless revision, which some transports carry
    /// differently (no session over HTTP).
    fn set_protocol_version(&self, _version: &str) {}
}

/// Listener bookkeeping shared by transports. `emit_close` fires at most once per transport. Clones share the
/// same listeners.
#[derive(Clone, Default)]
pub struct TransportEvents {
    inner: Arc<Mutex<EventsState>>,
}

struct EventsState {
    next_id: u64,
    message_listeners: Vec<(u64, McpTransportMessageListener)>,
    error_listeners: Vec<(u64, McpTransportErrorListener)>,
    close_listeners: Vec<(u64, McpTransportCloseListener)>,
    close_emitted: bool,
}

impl Default for EventsState {
    fn default() -> EventsState {
        EventsState {
            next_id: 1,
            message_listeners: Vec::new(),
            error_listeners: Vec::new(),
            close_listeners: Vec::new(),
            close_emitted: false,
        }
    }
}

impl fmt::Debug for TransportEvents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportEvents").finish_non_exhaustive()
    }
}

impl TransportEvents {
    pub fn new() -> TransportEvents {
        TransportEvents::default()
    }

    pub fn on_message(&self, listener: McpTransportMessageListener) -> McpTransportUnsubscribe {
        self.add(listener, |state| &mut state.message_listeners)
    }

    pub fn on_error(&self, listener: McpTransportErrorListener) -> McpTransportUnsubscribe {
        self.add(listener, |state| &mut state.error_listeners)
    }

    pub fn on_close(&self, listener: McpTransportCloseListener) -> McpTransportUnsubscribe {
        self.add(listener, |state| &mut state.close_listeners)
    }

    /// Every listener gets a copy of the message, the last one the message itself, which may nest too deep for
    /// `Value`'s recursive drop (`JsonRpcMessage::drop_deep`).
    pub fn emit_message(&self, message: JsonRpcMessage) {
        let mut listeners = snapshot(&self.inner.lock().message_listeners);
        let Some(last) = listeners.pop() else {
            message.drop_deep();
            return;
        };
        for listener in listeners {
            listener(message.clone());
        }
        last(message);
    }

    pub fn emit_error(&self, error: McpTransportError) {
        let listeners = snapshot(&self.inner.lock().error_listeners);
        for listener in listeners {
            listener(error.clone());
        }
    }

    pub fn emit_close(&self) {
        let listeners = {
            let mut state = self.inner.lock();
            if state.close_emitted {
                return;
            }
            state.close_emitted = true;
            snapshot(&state.close_listeners)
        };
        for listener in listeners {
            listener();
        }
    }

    fn add<L: Send + Sync + 'static>(
        &self,
        listener: L,
        listeners: fn(&mut EventsState) -> &mut Vec<(u64, L)>,
    ) -> McpTransportUnsubscribe {
        let id = {
            let mut state = self.inner.lock();
            let id = state.next_id;
            state.next_id += 1;
            listeners(&mut state).push((id, listener));
            id
        };
        let inner: Weak<Mutex<EventsState>> = Arc::downgrade(&self.inner);
        Box::new(move || {
            let Some(inner) = inner.upgrade() else {
                return false;
            };
            let mut state = inner.lock();
            let listeners = listeners(&mut state);
            let before = listeners.len();
            listeners.retain(|(entry, _)| *entry != id);
            listeners.len() != before
        })
    }
}

fn snapshot<L: Clone>(listeners: &[(u64, L)]) -> Vec<L> {
    listeners
        .iter()
        .map(|(_, listener)| listener.clone())
        .collect()
}

/// The `Error` a transport reports to its error listeners or fails a call with.
#[derive(Clone, Debug, thiserror::Error)]
pub enum McpTransportError {
    #[error(transparent)]
    ConnectionClosed(#[from] McpConnectionClosedError),
    #[error(transparent)]
    Mcp(#[from] McpError),
    #[error(transparent)]
    Timeout(#[from] McpTimeoutError),
    #[error(transparent)]
    Abort(#[from] McpAbortError),
    /// `JSON.parse` rejected a message.
    #[error(transparent)]
    Syntax(#[from] pi_js::JsonSyntaxError),
    /// A Node system error, such as `write EPIPE` or `spawn foo ENOENT`.
    #[error(transparent)]
    System(#[from] McpSystemError),
    /// `McpHttpError` and its subclasses.
    #[error(transparent)]
    Http(#[from] McpHttpError),
    /// The `TypeError` `fetch` fails with.
    #[error(transparent)]
    Fetch(#[from] McpFetchError),
    /// `McpInitializeRejectedError`, which `McpClient.connect` fails with.
    #[error(transparent)]
    InitializeRejected(#[from] McpInitializeRejectedError),
    /// `new Error(message)`.
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Other(Arc<dyn std::error::Error + Send + Sync>),
}

impl McpTransportError {
    /// `new Error(message)`.
    pub fn message(message: impl Into<String>) -> McpTransportError {
        McpTransportError::Message(message.into())
    }

    pub fn other(error: impl std::error::Error + Send + Sync + 'static) -> McpTransportError {
        McpTransportError::Other(Arc::new(error))
    }

    /// `error.name`.
    pub fn name(&self) -> &str {
        match self {
            McpTransportError::ConnectionClosed(error) => error.name(),
            McpTransportError::Mcp(error) => error.name(),
            McpTransportError::Timeout(error) => error.name(),
            McpTransportError::Abort(error) => error.name(),
            McpTransportError::Syntax(_) => "SyntaxError",
            McpTransportError::Http(error) => error.name(),
            McpTransportError::Fetch(error) => error.name(),
            McpTransportError::InitializeRejected(error) => error.name(),
            McpTransportError::System(_)
            | McpTransportError::Message(_)
            | McpTransportError::Other(_) => "Error",
        }
    }

    /// `error.code` of a Node system error, such as `EPIPE`.
    pub fn code(&self) -> Option<&str> {
        match self {
            McpTransportError::System(error) => error.code.as_deref(),
            McpTransportError::ConnectionClosed(_)
            | McpTransportError::Mcp(_)
            | McpTransportError::Timeout(_)
            | McpTransportError::Abort(_)
            | McpTransportError::Syntax(_)
            | McpTransportError::Http(_)
            | McpTransportError::Fetch(_)
            | McpTransportError::InitializeRejected(_)
            | McpTransportError::Message(_)
            | McpTransportError::Other(_) => None,
        }
    }
}

/// An error of an operating system call, with the message and `code` Node gives it: `<syscall> <code>`.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct McpSystemError {
    pub message: String,
    /// The errno name, such as `ENOENT`, when there is one.
    pub code: Option<String>,
    pub syscall: String,
    pub source: Arc<std::io::Error>,
}

impl McpSystemError {
    pub fn new(syscall: impl Into<String>, error: std::io::Error) -> McpSystemError {
        let syscall = syscall.into();
        let code = errno_code(&error).map(str::to_string);
        let message = match &code {
            Some(code) => format!("{syscall} {code}"),
            None => format!("{syscall} {error}"),
        };
        McpSystemError {
            message,
            code,
            syscall,
            source: Arc::new(error),
        }
    }
}

/// The errno name Node puts in `error.code`, for the errors a child process's spawn and pipes report.
fn errno_code(error: &std::io::Error) -> Option<&'static str> {
    let code = error.raw_os_error()?;
    let name = match code {
        libc::EPERM => "EPERM",
        libc::ENOENT => "ENOENT",
        libc::ESRCH => "ESRCH",
        libc::EINTR => "EINTR",
        libc::EIO => "EIO",
        libc::E2BIG => "E2BIG",
        libc::ENOEXEC => "ENOEXEC",
        libc::EBADF => "EBADF",
        libc::EAGAIN => "EAGAIN",
        libc::ENOMEM => "ENOMEM",
        libc::EACCES => "EACCES",
        libc::ENOTDIR => "ENOTDIR",
        libc::EISDIR => "EISDIR",
        libc::EINVAL => "EINVAL",
        libc::ENFILE => "ENFILE",
        libc::EMFILE => "EMFILE",
        libc::ETXTBSY => "ETXTBSY",
        libc::EPIPE => "EPIPE",
        libc::ECONNRESET => "ECONNRESET",
        libc::ELOOP => "ELOOP",
        libc::ENAMETOOLONG => "ENAMETOOLONG",
        _ => return None,
    };
    Some(name)
}

/// The delay Node's `setTimeout(callback, ms)` waits: below 1, above 2147483647 or NaN is 1 millisecond.
pub(crate) fn set_timeout_duration(ms: f64) -> Duration {
    if (1.0..=2_147_483_647.0).contains(&ms) {
        Duration::from_secs_f64(ms.trunc() / 1000.0)
    } else {
        Duration::from_millis(1)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{McpSystemError, TransportEvents, set_timeout_duration};

    #[test]
    fn emits_close_once_and_unsubscribes() {
        let events = TransportEvents::new();
        let closes = Arc::new(AtomicUsize::new(0));
        let counter = closes.clone();
        let unsubscribe = events.on_close(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        events.emit_close();
        events.emit_close();
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        assert!(unsubscribe());
        assert!(!unsubscribe());
    }

    #[test]
    fn formats_system_errors_as_node_does() {
        let error = McpSystemError::new("write", std::io::Error::from_raw_os_error(libc::EPIPE));
        assert_eq!(error.to_string(), "write EPIPE");
        assert_eq!(error.code.as_deref(), Some("EPIPE"));
        assert_eq!(set_timeout_duration(0.0).as_millis(), 1);
        assert_eq!(set_timeout_duration(2_000.0).as_millis(), 2_000);
    }
}
