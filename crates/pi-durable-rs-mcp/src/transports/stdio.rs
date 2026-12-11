//! - The server starts through pi-spawn, which on macOS gives it only its stdio and no socket or pipe another thread is
//!   making. Windows program lookup (PATHEXT, shebangs, `.cmd` shims) is left out.
//! - Node's `close` event of the child (it exited and its stdout and stderr ended or were destroyed) is a task that
//!   waits for all three, then sends on a `watch` channel that `close()` waits for. Destroying stdout and stderr ends
//!   their reader tasks.
//! - `child.stdin.write(payload, callback)` and `stdin.end()` are a writer task fed by a channel: writes run in
//!   order, `send` waits for its own, and dropping the channel ends stdin after the queued writes, as `end()`
//!   does. A failed write is reported like the stdin `error` event, and stdin is no longer writable after it.
//! - Signals go out with `libc::kill` by pid, so the task that waits for the child keeps it. `child.kill` after
//!   the child was reaped does nothing, as in Node.
//! - The `process.once("exit")` hook is a `libc::atexit` handler. On Windows `std::process::exit` ends the process
//!   with `ExitProcess`, which runs no such handler, so a Windows host should return from `main` instead.
//! - A spawn error Node emits as the child's `error` event (EACCES, EAGAIN, EMFILE, ENFILE, ENOENT, such as
//!   `spawn foo ENOENT`) rejects `start()`, and the transport then emits close, as Node's child emits `close` after
//!   its `error`. Any other spawn error (`spawn ENOEXEC`) Node throws from `spawn`, so `start()` rejects with it and
//!   no close follows, as no child exists.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs_spawn::{Command, Stdio};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, watch};

use crate::protocol::jsonrpc::{JsonRpcMessage, McpConnectionClosedError};
use crate::transports::lines::{
    JsonRpcLineReader, JsonRpcLineReaderOptions, JsonRpcLineStderrListener,
};
use crate::transports::transport::{
    McpSystemError, McpTransport, McpTransportCloseListener, McpTransportError,
    McpTransportErrorListener, McpTransportMessageListener, McpTransportSendOptions,
    McpTransportUnsubscribe, TransportEvents, set_timeout_duration,
};

const DEFAULT_CLOSE_TIMEOUT_MS: f64 = 2_000.0;
/// How long a server gets to exit on its own after stdin closes, before it is sent SIGTERM.
const STDIN_CLOSE_GRACE_MS: f64 = 500.0;
const USE_PROCESS_GROUPS: bool = cfg!(unix);

/// Running servers, killed if the host exits without closing them: process group ids, on Windows the servers' pids.
static LIVE_SERVERS: Mutex<BTreeSet<u32>> = Mutex::new(BTreeSet::new());
static EXIT_HOOK_INSTALLED: std::sync::Once = std::sync::Once::new();

/// Hides a console program's window by giving it a console of its own.
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Signal {
    Term,
    Kill,
}

/// The server's pid and whether it has been reaped, which the signals need.
#[derive(Clone)]
struct ChildHandle {
    pid: u32,
    exited: Arc<AtomicBool>,
}

fn kill_process_tree(child: &ChildHandle, signal: Signal) {
    #[cfg(windows)]
    {
        let _ = signal;
        if child.exited.load(Ordering::SeqCst) {
            return;
        }
        // Windows has no graceful signals, and cross-spawn runs `.cmd` shims through cmd.exe; killing only
        // that would leave the server running.
        let _ = taskkill_tree([child.pid]).spawn_blocking();
    }
    #[cfg(unix)]
    {
        let signal = match signal {
            Signal::Term => libc::SIGTERM,
            Signal::Kill => libc::SIGKILL,
        };
        let Ok(pid) = libc::pid_t::try_from(child.pid) else {
            return;
        };
        if USE_PROCESS_GROUPS {
            // Negative pid: the whole group, so wrappers like `npx` or `uvx` do not leave the server behind.
            // SAFETY: kill has no memory effects.
            if unsafe { libc::kill(-pid, signal) } == 0 {
                return;
            }
            // The group is gone or was never created; fall back to the direct child.
        }
        if !child.exited.load(Ordering::SeqCst) {
            // SAFETY: kill has no memory effects.
            unsafe {
                libc::kill(pid, signal);
            }
        }
    }
}

/// `taskkill /F /T` for `pids`: ends each process with everything it started.
#[cfg(windows)]
fn taskkill_tree(pids: impl IntoIterator<Item = u32>) -> Command {
    let mut command = Command::new("taskkill");
    command.args(["/F", "/T"]);
    for pid in pids {
        command.arg("/PID").arg(pid.to_string());
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW);
    command
}

extern "C" fn kill_live_servers() {
    let Some(servers) = LIVE_SERVERS.try_lock() else {
        return;
    };
    if servers.is_empty() {
        return;
    }
    #[cfg(windows)]
    {
        // Once this process exits, a job object it runs in may end the servers, after which taskkill /T no longer
        // finds what a wrapper such as cmd.exe started, so wait for it. Its own console, from CREATE_NO_WINDOW,
        // keeps a console close from ending it too.
        let Ok(mut taskkill) = taskkill_tree(servers.iter().copied()).spawn_blocking() else {
            return;
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while matches!(taskkill.try_wait(), Ok(None)) {
            if std::time::Instant::now() >= deadline {
                let _ = taskkill.kill();
                // Reaping it here leaves its drop nothing to do. A drop that spawns a thread to reap it could panic,
                // and a panic inside atexit aborts the process.
                let _ = taskkill.wait();
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    #[cfg(unix)]
    for &pid in servers.iter() {
        let Ok(pid) = libc::pid_t::try_from(pid) else {
            continue;
        };
        // SAFETY: kill has no memory effects.
        unsafe {
            libc::kill(-pid, libc::SIGTERM);
        }
    }
}

fn install_exit_hook() {
    EXIT_HOOK_INSTALLED.call_once(|| {
        // SAFETY: the handler is an `extern "C"` function that lives as long as the process.
        unsafe {
            libc::atexit(kill_live_servers);
        }
    });
}

/// Where the server's stderr goes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StdioStderr {
    #[default]
    Pipe,
    Inherit,
}

#[derive(Clone, Default)]
pub struct StdioTransportOptions {
    pub command: String,
    pub args: Option<Vec<String>>,
    pub cwd: Option<String>,
    pub env: Option<IndexMap<String, String>>,
    pub inherit_env: Option<bool>,
    pub stderr: Option<StdioStderr>,
    pub on_stderr: Option<JsonRpcLineStderrListener>,
    pub max_message_bytes: Option<usize>,
    pub max_stderr_bytes: Option<usize>,
    /// Time to wait for the server to exit after SIGTERM before sending SIGKILL. Default: 2000.
    pub close_timeout_ms: Option<f64>,
}

type WriteRequest = (Vec<u8>, oneshot::Sender<Result<(), McpTransportError>>);

/// An MCP server started as a child process, spoken to over its stdin and stdout.
///
/// Servers still running when the host exits are killed with their children. A Windows host should return from `main`
/// rather than call `std::process::exit`, whose `ExitProcess` skips that and leaves the servers' trees running.
pub struct StdioTransport {
    pub options: StdioTransportOptions,
    shared: Arc<StdioShared>,
}

struct StdioShared {
    lines: JsonRpcLineReader,
    events: TransportEvents,
    state: Mutex<StdioState>,
    /// True once the child's `close` event happened.
    child_closed: watch::Sender<bool>,
    /// True once `close()` gave up on the child's stdout and stderr, which then stop being read.
    pipes_destroyed: watch::Sender<bool>,
}

#[derive(Default)]
struct StdioState {
    child: Option<ChildHandle>,
    /// The writer task's queue while stdin is writable.
    stdin: Option<mpsc::UnboundedSender<WriteRequest>>,
    started: bool,
    closed: bool,
}

impl StdioTransport {
    pub fn new(options: StdioTransportOptions) -> StdioTransport {
        let events = TransportEvents::new();
        let on_message = events.clone();
        let on_error = events.clone();
        let lines = JsonRpcLineReader::new(JsonRpcLineReaderOptions {
            max_message_bytes: options.max_message_bytes,
            max_stderr_bytes: options.max_stderr_bytes,
            on_stderr: options.on_stderr.clone(),
            on_message: Box::new(move |message| on_message.emit_message(message)),
            on_error: Box::new(move |error| on_error.emit_error(error)),
        });
        StdioTransport {
            options,
            shared: Arc::new(StdioShared {
                lines,
                events,
                state: Mutex::new(StdioState::default()),
                child_closed: watch::Sender::new(false),
                pipes_destroyed: watch::Sender::new(false),
            }),
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.shared
            .state
            .lock()
            .child
            .as_ref()
            .map(|child| child.pid)
    }

    pub fn stderr(&self) -> String {
        self.shared.lines.stderr()
    }

    fn command(&self) -> Command {
        let options = &self.options;
        let mut command = Command::new(&options.command);
        command.args(options.args.iter().flatten());
        if let Some(cwd) = &options.cwd {
            command.current_dir(cwd);
        }
        if options.inherit_env == Some(false) {
            command.env_clear();
        }
        command.envs(options.env.iter().flatten());
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(match options.stderr {
                Some(StdioStderr::Inherit) => Stdio::inherit(),
                Some(StdioStderr::Pipe) | None => Stdio::piped(),
            });
        // Own process group, so closing the transport can terminate the server's children too.
        #[cfg(unix)]
        command.process_group(0);
        #[cfg(windows)]
        command.creation_flags(CREATE_NO_WINDOW);
        command
    }
}

impl StdioShared {
    /// Node's `close` event of the child.
    fn child_close(&self) {
        {
            let mut state = self.state.lock();
            state.child = None;
            state.stdin = None;
        }
        self.lines.end();
        self.events.emit_close();
        self.child_closed.send_replace(true);
    }

    /// The stdin `error` event.
    fn stdin_error(&self, error: McpTransportError) {
        let closed = {
            let mut state = self.state.lock();
            state.stdin = None;
            state.closed
        };
        if !closed {
            self.events.emit_error(error);
        }
    }
}

/// Whether Node's `ChildProcess.prototype.spawn` throws `error` as `ErrnoException(err, "spawn")` rather than
/// emitting it as the child's `error` event: any error but EACCES, EAGAIN, EMFILE, ENFILE and ENOENT, such as
/// ENOEXEC, ELOOP, ENOTDIR for a `cwd` that is a file and ENAMETOOLONG. No child exists then, so none closes.
fn node_throws_from_spawn(error: &std::io::Error) -> bool {
    error.raw_os_error().is_some_and(|errno| {
        !matches!(
            errno,
            libc::EACCES | libc::EAGAIN | libc::EMFILE | libc::ENFILE | libc::ENOENT
        )
    })
}

/// Reads a child's stdout or stderr into `read` until it ends or `close()` destroys the pipes; a read error is
/// reported like the stream's `error` event.
async fn read_stream(
    mut stream: impl AsyncRead + Unpin,
    shared: Arc<StdioShared>,
    read: fn(&JsonRpcLineReader, &[u8]),
) {
    let mut buffer = vec![0u8; 64 * 1024];
    let mut destroyed = shared.pipes_destroyed.subscribe();
    loop {
        let result = tokio::select! {
            result = stream.read(&mut buffer) => result,
            _ = destroyed.wait_for(|destroyed| *destroyed) => return,
        };
        match result {
            Ok(0) => return,
            Ok(count) => read(&shared.lines, &buffer[..count]),
            Err(error) => {
                shared
                    .events
                    .emit_error(McpSystemError::new("read", error).into());
                return;
            }
        }
    }
}

#[async_trait]
impl McpTransport for StdioTransport {
    async fn start(&self) -> Result<(), McpTransportError> {
        {
            let mut state = self.shared.state.lock();
            if state.started {
                return Err(McpTransportError::message(
                    "MCP stdio transport already started",
                ));
            }
            if state.closed {
                return Err(McpConnectionClosedError::default().into());
            }
            state.started = true;
        }
        let mut child = match self.command().spawn() {
            Ok(child) => child,
            Err(error) if node_throws_from_spawn(&error) => {
                return Err(McpSystemError::new("spawn", error).into());
            }
            Err(error) => {
                let shared = self.shared.clone();
                tokio::spawn(async move { shared.child_close() });
                return Err(
                    McpSystemError::new(format!("spawn {}", self.options.command), error).into(),
                );
            }
        };
        let live = child.id();
        let handle = ChildHandle {
            pid: live.unwrap_or_default(),
            exited: Arc::new(AtomicBool::new(false)),
        };
        if let Some(pid) = live {
            install_exit_hook();
            LIVE_SERVERS.lock().insert(pid);
        }
        let stdout = child.stdout.take().map(|stdout| {
            tokio::spawn(read_stream(
                stdout,
                self.shared.clone(),
                JsonRpcLineReader::read_stdout,
            ))
        });
        let stderr = child.stderr.take().map(|stderr| {
            tokio::spawn(read_stream(
                stderr,
                self.shared.clone(),
                JsonRpcLineReader::read_stderr,
            ))
        });
        let (stdin_queue, mut writes) = mpsc::unbounded_channel::<WriteRequest>();
        if let Some(mut stdin) = child.stdin.take() {
            let shared = self.shared.clone();
            tokio::spawn(async move {
                while let Some((payload, done)) = writes.recv().await {
                    let written = match stdin.write_all(&payload).await {
                        Ok(()) => stdin.flush().await,
                        Err(error) => Err(error),
                    };
                    match written {
                        Ok(()) => {
                            let _ = done.send(Ok(()));
                        }
                        Err(error) => {
                            let error: McpTransportError =
                                McpSystemError::new("write", error).into();
                            shared.stdin_error(error.clone());
                            let _ = done.send(Err(error));
                            return;
                        }
                    }
                }
                // The queue was dropped: end stdin.
                drop(stdin);
            });
        }
        {
            let mut state = self.shared.state.lock();
            state.child = Some(handle.clone());
            state.stdin = Some(stdin_queue);
        }
        let shared = self.shared.clone();
        tokio::spawn(async move {
            let wait = async {
                let _ = child.wait().await;
                handle.exited.store(true, Ordering::SeqCst);
                // taskkill /T reaches nothing through an exited pid, which Windows may also give to another process.
                if !USE_PROCESS_GROUPS && let Some(pid) = live {
                    LIVE_SERVERS.lock().remove(&pid);
                }
            };
            let stdout = async {
                if let Some(task) = stdout {
                    let _ = task.await;
                }
            };
            let stderr = async {
                if let Some(task) = stderr {
                    let _ = task.await;
                }
            };
            tokio::join!(wait, stdout, stderr);
            // A server that ended on its own can leave children behind (a wrapper's server, a helper with pipes of
            // its own); `close()` signals the group only while it knows the child.
            if USE_PROCESS_GROUPS && !shared.state.lock().closed {
                kill_process_tree(&handle, Signal::Term);
            }
            // A group outlives its leader: children of the server can still hold its pipes, so not on exit.
            if USE_PROCESS_GROUPS && let Some(pid) = live {
                LIVE_SERVERS.lock().remove(&pid);
            }
            shared.child_close();
        });
        Ok(())
    }

    async fn send(
        &self,
        message: &JsonRpcMessage,
        _options: McpTransportSendOptions,
    ) -> Result<(), McpTransportError> {
        let stdin = {
            let state = self.shared.state.lock();
            match &state.stdin {
                Some(stdin) if state.started && !state.closed => stdin.clone(),
                Some(_) | None => return Err(McpConnectionClosedError::default().into()),
            }
        };
        let payload = format!(
            "{}\n",
            pi_durable_rs_js::to_string(message).map_err(McpTransportError::other)?
        );
        let (done, written) = oneshot::channel();
        stdin
            .send((payload.into_bytes(), done))
            .map_err(|_| McpConnectionClosedError::default())?;
        written
            .await
            .unwrap_or_else(|_| Err(McpConnectionClosedError::default().into()))
    }

    async fn close(&self) {
        let child = {
            let mut state = self.shared.state.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            let Some(child) = state.child.clone() else {
                drop(state);
                self.shared.events.emit_close();
                return;
            };
            // With process groups, a server that already exited can leave children holding its pipes; the
            // group cleanup below still has to run for them.
            if !USE_PROCESS_GROUPS && child.exited.load(Ordering::SeqCst) {
                state.stdin = None;
                return;
            }
            child
        };
        // Shutdown per the spec: close stdin and let the server exit, then SIGTERM, then SIGKILL.
        let close_timeout_ms = self
            .options
            .close_timeout_ms
            .unwrap_or(DEFAULT_CLOSE_TIMEOUT_MS);
        let grace = set_timeout_duration(STDIN_CLOSE_GRACE_MS.min(close_timeout_ms));
        let kill_after: Duration = grace + set_timeout_duration(close_timeout_ms);
        let started = tokio::time::Instant::now();
        let mut child_closed = self.shared.child_closed.subscribe();
        self.shared.state.lock().stdin = None;
        let closed = child_closed.wait_for(|closed| *closed);
        tokio::pin!(closed);
        let mut terminated = false;
        let mut killed = false;
        loop {
            tokio::select! {
                _ = &mut closed => break,
                () = tokio::time::sleep_until(started + grace), if !terminated => {
                    terminated = true;
                    kill_process_tree(&child, Signal::Term);
                }
                () = tokio::time::sleep_until(started + kill_after), if !killed => {
                    killed = true;
                    kill_process_tree(&child, Signal::Kill);
                    // A process no kill reaches (another process group; on Windows, the child of a server that
                    // already exited) can hold the pipes open forever, and the child's close waits for them.
                    self.shared.pipes_destroyed.send_replace(true);
                }
            }
        }
        // Children of the server that ignored stdin closing would otherwise outlive it.
        kill_process_tree(&child, Signal::Term);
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

#[cfg(test)]
mod tests {
    use super::{StdioTransport, StdioTransportOptions};
    use crate::transports::transport::McpTransport;

    #[tokio::test]
    async fn rejects_start_for_a_missing_command() {
        let transport = StdioTransport::new(StdioTransportOptions {
            command: "pi-mcp-no-such-command".to_string(),
            ..StdioTransportOptions::default()
        });
        let error = transport.start().await.unwrap_err();
        assert_eq!(error.to_string(), "spawn pi-mcp-no-such-command ENOENT");
        assert_eq!(error.code(), Some("ENOENT"));
    }

    // Node's `ChildProcess.prototype.spawn` emits EACCES, EAGAIN, EMFILE, ENFILE and ENOENT as the child's `error`
    // event, after which the child closes, and throws any other error as `ErrnoException(err, "spawn")`, with no
    // child to close: ENOEXEC, ELOOP, ENOTDIR for a `cwd` that is a file, ENAMETOOLONG. The program errors are
    // libuv's on macOS.
    #[cfg(target_vendor = "apple")]
    #[tokio::test]
    async fn a_spawn_error_node_throws_names_no_command_and_closes_nothing_and_one_it_emits_does() {
        use std::os::unix::fs::PermissionsExt as _;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::transports::transport::McpTransportError;

        let root = tempfile::tempdir().unwrap();
        let path_of = |name: &str| root.path().join(name).to_string_lossy().into_owned();
        let (not_executable, no_interpreter, looped, file) = (
            path_of("not-executable"),
            path_of("no-interpreter"),
            path_of("looped"),
            path_of("file"),
        );
        std::fs::write(&not_executable, "#!/bin/sh\n").unwrap();
        std::fs::write(&no_interpreter, "echo ran\n").unwrap();
        std::fs::set_permissions(&no_interpreter, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::os::unix::fs::symlink(&looped, &looped).unwrap();
        std::fs::write(&file, "").unwrap();
        let missing = "/definitely/missing/program".to_owned();
        let cases = [
            (missing.clone(), None, "ENOENT", true),
            (not_executable.clone(), None, "EACCES", true),
            (no_interpreter, None, "ENOEXEC", false),
            (looped, None, "ELOOP", false),
            ("/bin/sh".to_owned(), Some(file), "ENOTDIR", false),
            ("x".repeat(256), None, "ENAMETOOLONG", false),
        ];
        for (command, cwd, code, emitted) in cases {
            let transport = StdioTransport::new(StdioTransportOptions {
                command: command.clone(),
                cwd,
                ..StdioTransportOptions::default()
            });
            let closes = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&closes);
            let _unsubscribe = transport.on_close(Arc::new(move || {
                counted.fetch_add(1, Ordering::SeqCst);
            }));
            let error = transport.start().await.unwrap_err();
            let syscall = if emitted {
                format!("spawn {command}")
            } else {
                "spawn".to_owned()
            };
            assert_eq!(error.to_string(), format!("{syscall} {code}"));
            assert_eq!(error.code(), Some(code));
            let McpTransportError::System(error) = error else {
                panic!("{code} is a system error");
            };
            assert_eq!(error.syscall, syscall);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert_eq!(
                closes.load(Ordering::SeqCst),
                usize::from(emitted),
                "{code}"
            );
            if !emitted {
                transport.close().await;
                assert_eq!(
                    closes.load(Ordering::SeqCst),
                    1,
                    "close() emits close: {code}"
                );
            }
        }
    }
}
