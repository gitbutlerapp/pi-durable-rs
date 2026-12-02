//! Port of packages/mcp/src/transports/pipe.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `McpPipe` is a trait. `exited` is a method that returns a new future each call; every one settles the same
//!   way, as awaiting one promise twice does. A rejection is `Err`.
//! - `McpPipeHandlers` is a struct whose `on_stdout` and `on_stderr` feed the transport's line reader.
//! - `exited.then(exit, fail)` runs in a task spawned by `start()`. `close()` also handles the end of the program
//!   it waited for, so the transport has closed when `close()` returns, as it has in JavaScript, where the
//!   handlers `start()` attached run before `close()` resumes. The end is handled once.
//! - `closeTimeoutMs` is the delay Node gives `setTimeout` (`set_timeout_duration`).

use std::sync::Arc;

use async_trait::async_trait;
use futures::future::BoxFuture;
use parking_lot::Mutex;

use crate::protocol::jsonrpc::{JsonRpcMessage, McpConnectionClosedError};
use crate::transports::lines::{
    JsonRpcLineReader, JsonRpcLineReaderOptions, JsonRpcLineStderrListener,
};
use crate::transports::transport::{
    McpTransport, McpTransportCloseListener, McpTransportError, McpTransportErrorListener,
    McpTransportMessageListener, McpTransportSendOptions, McpTransportUnsubscribe, TransportEvents,
    set_timeout_duration,
};

const DEFAULT_CLOSE_TIMEOUT_MS: f64 = 2_000.0;

/// A running program's stdio, as `@earendil-works/pi-env`'s `RemoteProcess` provides it.
pub trait McpPipe: Send + Sync {
    fn write(&self, data: &[u8]);
    fn close_stdin(&self);
    /// Kill the program (and what it started). The pipe owns cleaning up what the program started.
    fn close(&self);
    /// Settles when the program has ended, whatever the reason; it must also settle after `close()`.
    fn exited(&self) -> BoxFuture<'static, Result<(), McpTransportError>>;
}

/// Handlers `PipeTransportOptions::open` connects to the program's output.
#[derive(Clone)]
pub struct McpPipeHandlers {
    lines: Arc<JsonRpcLineReader>,
}

impl McpPipeHandlers {
    pub fn on_stdout(&self, bytes: &[u8]) {
        self.lines.read_stdout(bytes);
    }

    pub fn on_stderr(&self, bytes: &[u8]) {
        self.lines.read_stderr(bytes);
    }
}

/// Starts the program; the handlers receive its output from then on.
pub type McpPipeOpen = Box<
    dyn Fn(McpPipeHandlers) -> BoxFuture<'static, Result<Arc<dyn McpPipe>, McpTransportError>>
        + Send
        + Sync,
>;

pub struct PipeTransportOptions {
    /// Start the program; `on_stdout`/`on_stderr` receive its output from then on.
    pub open: McpPipeOpen,
    pub max_message_bytes: Option<usize>,
    pub max_stderr_bytes: Option<usize>,
    pub on_stderr: Option<JsonRpcLineStderrListener>,
    /// After closing stdin, how long the program may take to exit before `close()` kills it. Default 2000.
    pub close_timeout_ms: Option<f64>,
}

impl PipeTransportOptions {
    pub fn new(open: McpPipeOpen) -> PipeTransportOptions {
        PipeTransportOptions {
            open,
            max_message_bytes: None,
            max_stderr_bytes: None,
            on_stderr: None,
            close_timeout_ms: None,
        }
    }
}

/// MCP's stdio transport over a program that something else runs, for example on another machine through pi-env.
/// The transport closes when the program ends; a rejected `exited` that `close()` did not cause is reported as an
/// error first.
pub struct PipeTransport {
    pub options: PipeTransportOptions,
    shared: Arc<PipeShared>,
}

struct PipeShared {
    lines: Arc<JsonRpcLineReader>,
    events: TransportEvents,
    state: Mutex<PipeState>,
}

#[derive(Default)]
struct PipeState {
    pipe: Option<Arc<dyn McpPipe>>,
    started: bool,
    closed: bool,
    ended: bool,
    /// Whether the end of the program was handled, by the task `start()` spawned or by `close()`.
    exit_handled: bool,
}

impl PipeTransport {
    pub fn new(options: PipeTransportOptions) -> PipeTransport {
        let events = TransportEvents::new();
        let on_message = events.clone();
        let on_error = events.clone();
        let lines = Arc::new(JsonRpcLineReader::new(JsonRpcLineReaderOptions {
            max_message_bytes: options.max_message_bytes,
            max_stderr_bytes: options.max_stderr_bytes,
            on_stderr: options.on_stderr.clone(),
            on_message: Box::new(move |message| on_message.emit_message(message)),
            on_error: Box::new(move |error| on_error.emit_error(error)),
        }));
        PipeTransport {
            options,
            shared: Arc::new(PipeShared {
                lines,
                events,
                state: Mutex::new(PipeState::default()),
            }),
        }
    }

    /// The last `max_stderr_bytes` (default 64 KiB) of the program's stderr.
    pub fn stderr(&self) -> String {
        self.shared.lines.stderr()
    }
}

impl PipeShared {
    /// `exited` settled.
    fn settle(&self, result: Result<(), McpTransportError>) {
        {
            let mut state = self.state.lock();
            if state.exit_handled {
                return;
            }
            state.exit_handled = true;
        }
        match result {
            Ok(()) => self.exit(),
            Err(error) => self.fail(error),
        }
    }

    /// The program ended: report an unfinished message, then close.
    fn exit(&self) {
        self.state.lock().ended = true;
        self.lines.end();
        self.events.emit_close();
    }

    /// `exited` rejected: an error unless `close()` caused it, then the same as an exit.
    fn fail(&self, error: McpTransportError) {
        let closed = self.state.lock().closed;
        if !closed {
            self.events.emit_error(error);
        }
        self.exit();
    }
}

#[async_trait]
impl McpTransport for PipeTransport {
    async fn start(&self) -> Result<(), McpTransportError> {
        {
            let mut state = self.shared.state.lock();
            if state.started {
                return Err(McpTransportError::message(
                    "MCP pipe transport already started",
                ));
            }
            if state.closed {
                return Err(McpConnectionClosedError::default().into());
            }
            state.started = true;
        }
        let pipe = (self.options.open)(McpPipeHandlers {
            lines: self.shared.lines.clone(),
        })
        .await?;
        {
            let mut state = self.shared.state.lock();
            if state.closed {
                drop(state);
                // close() ran while the program was starting and found nothing to shut down. Nobody awaits
                // `exited`, which a pipe may reject after a kill.
                pipe.close();
                return Err(McpConnectionClosedError::default().into());
            }
            state.pipe = Some(pipe.clone());
        }
        let shared = self.shared.clone();
        let exited = pipe.exited();
        tokio::spawn(async move {
            let result = exited.await;
            shared.settle(result);
        });
        Ok(())
    }

    async fn send(
        &self,
        message: &JsonRpcMessage,
        _options: McpTransportSendOptions,
    ) -> Result<(), McpTransportError> {
        let pipe = {
            let state = self.shared.state.lock();
            match &state.pipe {
                Some(pipe) if !state.closed && !state.ended => pipe.clone(),
                Some(_) | None => return Err(McpConnectionClosedError::default().into()),
            }
        };
        let payload = pi_js::to_string(message).map_err(McpTransportError::other)?;
        pipe.write(format!("{payload}\n").as_bytes());
        Ok(())
    }

    async fn close(&self) {
        let pipe = {
            let mut state = self.shared.state.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            let Some(pipe) = state.pipe.clone() else {
                drop(state);
                self.shared.events.emit_close();
                return;
            };
            if state.ended {
                return;
            }
            pipe
        };
        // Shutdown per the spec: close stdin and let the program exit, then kill it.
        pipe.close_stdin();
        let timeout = set_timeout_duration(
            self.options
                .close_timeout_ms
                .unwrap_or(DEFAULT_CLOSE_TIMEOUT_MS),
        );
        let exited = tokio::time::timeout(timeout, pipe.exited()).await;
        if let Ok(result) = exited {
            self.shared.settle(result);
            return;
        }
        pipe.close();
        let result = pipe.exited().await;
        self.shared.settle(result);
    }

    fn on_message(&self, listener: McpTransportMessageListener) -> McpTransportUnsubscribe {
        self.shared.events.on_message(listener)
    }

    fn on_error(&self, listener: McpTransportErrorListener) -> McpTransportUnsubscribe {
        self.shared.events.on_error(listener)
    }

    fn on_close(&self, listener: McpTransportCloseListener) -> McpTransportUnsubscribe {
        self.shared.events.on_close(listener)
    }
}
