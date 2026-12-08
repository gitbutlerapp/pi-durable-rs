//! - `Promise.withResolvers` is `Deferred`, settled once over a `watch` channel.
//! - Where a test calls `close()` or `start()` and checks state before awaiting it, it polls the future once, which
//!   runs it up to its first wait.
//! - Fake timers are a paused tokio clock.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs_mcp::protocol::jsonrpc::{JsonRpcMessage, parse_json_rpc_message};
use pi_durable_rs_mcp::transports::lines::JsonRpcLineStderrListener;
use pi_durable_rs_mcp::transports::pipe::{
    McpPipe, McpPipeHandlers, PipeTransport, PipeTransportOptions,
};
use pi_durable_rs_mcp::transports::transport::{McpTransport, McpTransportError};
use serde_json::{Value, json};
use tokio::sync::watch;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/integration/fixtures/stdio-server.sh"
);

/// `Promise.withResolvers`: settles once, and every `promise()` settles with that value.
#[derive(Clone)]
struct Deferred<T: Clone + Send + Sync + 'static> {
    value: Arc<watch::Sender<Option<T>>>,
}

impl<T: Clone + Send + Sync + 'static> Deferred<T> {
    fn new() -> Deferred<T> {
        Deferred {
            value: Arc::new(watch::Sender::new(None)),
        }
    }

    fn settle(&self, value: T) {
        self.value.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(value);
            true
        });
    }

    fn promise(&self) -> BoxFuture<'static, T> {
        let mut settled = self.value.subscribe();
        // Kept so the channel stays open while the future waits.
        let value = self.value.clone();
        async move {
            let _value = value;
            let settled = settled.wait_for(Option::is_some).await;
            settled.ok().and_then(|value| value.clone()).unwrap()
        }
        .boxed()
    }
}

type Exited = Deferred<Result<(), McpTransportError>>;

struct FakePipe {
    calls: Arc<Mutex<Vec<String>>>,
    written: Arc<Mutex<Vec<String>>>,
    exited: Exited,
}

impl McpPipe for FakePipe {
    fn write(&self, data: &[u8]) {
        self.written
            .lock()
            .push(String::from_utf8_lossy(data).into_owned());
    }

    fn close_stdin(&self) {
        self.calls.lock().push("closeStdin".to_string());
    }

    fn close(&self) {
        self.calls.lock().push("close".to_string());
        self.exited
            .settle(Err(McpTransportError::message("aborted")));
    }

    fn exited(&self) -> BoxFuture<'static, Result<(), McpTransportError>> {
        self.exited.promise()
    }
}

#[derive(Default)]
struct FakeOptions {
    max_message_bytes: Option<usize>,
    max_stderr_bytes: Option<usize>,
    on_stderr: Option<JsonRpcLineStderrListener>,
    close_timeout_ms: Option<f64>,
}

struct FakeProgram {
    transport: PipeTransport,
    /// Calls of `closeStdin` and `close`, in order.
    calls: Arc<Mutex<Vec<String>>>,
    written: Arc<Mutex<Vec<String>>>,
    messages: Arc<Mutex<Vec<JsonRpcMessage>>>,
    errors: Arc<Mutex<Vec<McpTransportError>>>,
    closed: Arc<AtomicBool>,
    handlers: Arc<Mutex<Option<McpPipeHandlers>>>,
    exited: Exited,
}

impl FakeProgram {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().clone()
    }

    fn written(&self) -> Vec<String> {
        self.written.lock().clone()
    }

    fn messages(&self) -> Value {
        serde_json::to_value(&*self.messages.lock()).unwrap()
    }

    fn error_messages(&self) -> Vec<String> {
        self.errors
            .lock()
            .iter()
            .map(|error| error.to_string())
            .collect()
    }

    fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn stdout(&self, text: &str) {
        let handlers = self.handlers.lock().clone();
        if let Some(handlers) = handlers {
            handlers.on_stdout(text.as_bytes());
        }
    }

    fn stderr(&self, text: &str) {
        let handlers = self.handlers.lock().clone();
        if let Some(handlers) = handlers {
            handlers.on_stderr(text.as_bytes());
        }
    }

    fn exit(&self) {
        self.exited.settle(Ok(()));
    }

    fn fail(&self, error: McpTransportError) {
        self.exited.settle(Err(error));
    }
}

/// A `PipeTransport` over an in-memory program that exits only when told to, or when killed.
async fn start_fake(options: FakeOptions) -> FakeProgram {
    let exited = Exited::new();
    let calls: Arc<Mutex<Vec<String>>> = Arc::default();
    let written: Arc<Mutex<Vec<String>>> = Arc::default();
    let handlers: Arc<Mutex<Option<McpPipeHandlers>>> = Arc::default();
    let pipe: Arc<dyn McpPipe> = Arc::new(FakePipe {
        calls: calls.clone(),
        written: written.clone(),
        exited: exited.clone(),
    });
    let opened = handlers.clone();
    let transport = PipeTransport::new(PipeTransportOptions {
        max_message_bytes: options.max_message_bytes,
        max_stderr_bytes: options.max_stderr_bytes,
        on_stderr: options.on_stderr,
        close_timeout_ms: options.close_timeout_ms,
        ..PipeTransportOptions::new(Box::new(move |open_handlers| {
            *opened.lock() = Some(open_handlers);
            let pipe = pipe.clone();
            async move { Ok(pipe) }.boxed()
        }))
    });
    let messages: Arc<Mutex<Vec<JsonRpcMessage>>> = Arc::default();
    let errors: Arc<Mutex<Vec<McpTransportError>>> = Arc::default();
    let closed = Arc::new(AtomicBool::new(false));
    let sink = messages.clone();
    let _ = transport.on_message(Arc::new(move |message| sink.lock().push(message)));
    let sink = errors.clone();
    let _ = transport.on_error(Arc::new(move |error| sink.lock().push(error)));
    let flag = closed.clone();
    let _ = transport.on_close(Arc::new(move || flag.store(true, Ordering::SeqCst)));
    transport.start().await.unwrap();
    FakeProgram {
        transport,
        calls,
        written,
        messages,
        errors,
        closed,
        handlers,
        exited,
    }
}

/// Let the transport's reactions to `exited` run.
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

fn ping_json(id: i64) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "method": "ping" })
}

fn ping(id: i64) -> JsonRpcMessage {
    parse_json_rpc_message(&ping_json(id)).unwrap()
}

mod pipetransport_framing {
    use std::sync::Arc;

    use parking_lot::Mutex;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::{FakeOptions, ping_json, start_fake};

    #[tokio::test]
    async fn joins_messages_split_across_chunks_and_splits_several_messages_in_one_chunk() {
        let program = start_fake(FakeOptions::default()).await;
        let [first, second, third] =
            [ping_json(1), ping_json(2), ping_json(3)].map(|message| message.to_string());
        program.stdout(&first[..10]);
        program.stdout(&format!("{}\n{second}", &first[10..]));
        program.stdout(&format!("\n{third}\n"));
        assert_eq!(
            program.messages(),
            json!([ping_json(1), ping_json(2), ping_json(3)])
        );
        assert!(program.errors.lock().is_empty());
    }

    #[tokio::test]
    async fn strips_a_trailing_carriage_return_and_skips_blank_lines() {
        let program = start_fake(FakeOptions::default()).await;
        program.stdout(&format!("\n\r\n   \n{}\r\n\n", ping_json(1)));
        assert_eq!(program.messages(), json!([ping_json(1)]));
        assert!(program.errors.lock().is_empty());
    }

    #[tokio::test]
    async fn reports_invalid_messages_and_keeps_reading() {
        let program = start_fake(FakeOptions::default()).await;
        program.stdout(&format!(
            "not json\n{{\"jsonrpc\":\"1.0\"}}\n{}\n",
            ping_json(1)
        ));
        assert_eq!(program.messages(), json!([ping_json(1)]));
        assert_eq!(program.errors.lock().len(), 2);
    }

    #[tokio::test]
    async fn drops_messages_over_maxmessagebytes_complete_or_not() {
        let program = start_fake(FakeOptions {
            max_message_bytes: Some(48),
            ..FakeOptions::default()
        })
        .await;
        program.stdout(&format!(
            "{}\n{}\n",
            json!({ "jsonrpc": "2.0", "method": "x".repeat(48) }),
            ping_json(1)
        ));
        program.stdout(&"y".repeat(49));
        program.stdout(&format!("\n{}\n", ping_json(2)));
        assert_eq!(program.messages(), json!([ping_json(1), ping_json(2)]));
        assert_eq!(
            program.error_messages(),
            vec![
                "MCP stdio message exceeds 48 bytes".to_string(),
                "MCP stdio message exceeds 48 bytes".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn keeps_a_bounded_stderr_tail_and_passes_every_chunk_to_onstderr() {
        let chunks: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = chunks.clone();
        let program = start_fake(FakeOptions {
            max_stderr_bytes: Some(8),
            on_stderr: Some(Arc::new(move |chunk: &str| {
                sink.lock().push(chunk.to_string())
            })),
            ..FakeOptions::default()
        })
        .await;
        program.stderr("starting\n");
        program.stderr("ready\n");
        assert_eq!(
            *chunks.lock(),
            vec!["starting\n".to_string(), "ready\n".to_string()]
        );
        assert_eq!(program.transport.stderr(), "g\nready\n");
    }
}

mod pipetransport_lifecycle {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::FutureExt;
    use pi_durable_rs_mcp::transports::pipe::{McpPipe, PipeTransport, PipeTransportOptions};
    use pi_durable_rs_mcp::transports::transport::{
        McpTransport, McpTransportError, McpTransportSendOptions,
    };
    use pretty_assertions::assert_eq;

    use super::{Deferred, Exited, FakeOptions, ping, ping_json, settle, start_fake};

    fn is_connection_closed(result: Result<(), McpTransportError>) -> bool {
        matches!(result, Err(McpTransportError::ConnectionClosed(_)))
    }

    #[tokio::test]
    async fn writes_each_message_as_one_line() {
        let program = start_fake(FakeOptions::default()).await;
        program
            .transport
            .send(&ping(1), McpTransportSendOptions::default())
            .await
            .unwrap();
        assert_eq!(program.written(), vec![format!("{}\n", ping_json(1))]);
    }

    #[tokio::test]
    async fn reports_an_incomplete_message_when_the_program_exits_then_closes() {
        let program = start_fake(FakeOptions::default()).await;
        program.stdout(r#"{"jsonrpc":"2.0""#);
        program.exit();
        settle().await;
        assert_eq!(
            program.error_messages(),
            vec!["MCP stdio server closed with an incomplete JSON-RPC message".to_string()]
        );
        assert!(program.closed());
    }

    #[tokio::test]
    async fn reports_a_failed_exit_it_did_not_cause_then_closes() {
        let program = start_fake(FakeOptions::default()).await;
        program.fail(McpTransportError::message("connection lost"));
        settle().await;
        assert_eq!(
            program.error_messages(),
            vec!["connection lost".to_string()]
        );
        assert!(program.closed());
    }

    #[tokio::test]
    async fn rejects_send_after_close_and_after_the_program_ended() {
        let closed_by_us = start_fake(FakeOptions::default()).await;
        closed_by_us.exit();
        closed_by_us.transport.close().await;
        assert!(is_connection_closed(
            closed_by_us
                .transport
                .send(&ping(1), McpTransportSendOptions::default())
                .await
        ));

        let ended = start_fake(FakeOptions::default()).await;
        ended.exit();
        settle().await;
        assert!(is_connection_closed(
            ended
                .transport
                .send(&ping(1), McpTransportSendOptions::default())
                .await
        ));
        assert_eq!(ended.written(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn closes_stdin_and_does_not_kill_a_program_that_exits_in_time() {
        let program = start_fake(FakeOptions::default()).await;
        let mut closing = program.transport.close();
        assert!(futures::poll!(&mut closing).is_pending());
        assert_eq!(program.calls(), vec!["closeStdin".to_string()]);
        assert!(is_connection_closed(
            program
                .transport
                .send(&ping(1), McpTransportSendOptions::default())
                .await
        ));
        assert_eq!(program.written(), Vec::<String>::new());
        program.exit();
        closing.await;
        assert_eq!(program.calls(), vec!["closeStdin".to_string()]);
        assert!(program.closed());
        assert!(program.errors.lock().is_empty());
    }

    #[tokio::test]
    async fn shuts_down_once_when_closed_twice() {
        let program = start_fake(FakeOptions::default()).await;
        let mut first = program.transport.close();
        assert!(futures::poll!(&mut first).is_pending());
        let second = program.transport.close();
        program.exit();
        futures::join!(first, second);
        program.transport.close().await;
        assert_eq!(program.calls(), vec!["closeStdin".to_string()]);
        assert!(program.closed());
    }

    #[tokio::test(start_paused = true)]
    async fn kills_a_program_only_after_closetimeoutms() {
        let program = start_fake(FakeOptions {
            close_timeout_ms: Some(1_000.0),
            ..FakeOptions::default()
        })
        .await;
        let mut closing = program.transport.close();
        assert!(futures::poll!(&mut closing).is_pending());
        tokio::time::advance(Duration::from_millis(999)).await;
        assert!(futures::poll!(&mut closing).is_pending());
        assert_eq!(program.calls(), vec!["closeStdin".to_string()]);
        tokio::time::advance(Duration::from_millis(1)).await;
        closing.await;
        assert_eq!(
            program.calls(),
            vec!["closeStdin".to_string(), "close".to_string()]
        );
        assert!(program.closed());
        // The rejection of `exited` that killing caused is not an error.
        assert!(program.errors.lock().is_empty());
    }

    #[tokio::test]
    async fn rejects_start_when_open_rejects() {
        let transport = PipeTransport::new(PipeTransportOptions::new(Box::new(|_| {
            async { Err(McpTransportError::message("not_supported")) }.boxed()
        })));
        let error = transport.start().await.unwrap_err();
        assert!(error.to_string().contains("not_supported"));
    }

    struct KilledPipe {
        close: Arc<AtomicUsize>,
        exited: Exited,
    }

    impl McpPipe for KilledPipe {
        fn write(&self, _data: &[u8]) {}

        fn close_stdin(&self) {}

        fn close(&self) {
            self.close.fetch_add(1, Ordering::SeqCst);
            self.exited
                .settle(Err(McpTransportError::message("aborted")));
        }

        fn exited(&self) -> futures::future::BoxFuture<'static, Result<(), McpTransportError>> {
            self.exited.promise()
        }
    }

    #[tokio::test]
    async fn kills_a_program_that_finished_starting_after_close() {
        let opened: Deferred<Arc<dyn McpPipe>> = Deferred::new();
        let open = opened.clone();
        let transport = PipeTransport::new(PipeTransportOptions::new(Box::new(move |_| {
            let pipe = open.promise();
            async move { Ok(pipe.await) }.boxed()
        })));
        let mut starting = transport.start();
        assert!(futures::poll!(&mut starting).is_pending());
        transport.close().await;
        let exited = Exited::new();
        // Like pi-env's RemoteProcess: killing rejects `exited`.
        let close = Arc::new(AtomicUsize::new(0));
        opened.settle(Arc::new(KilledPipe {
            close: close.clone(),
            exited,
        }));
        assert!(is_connection_closed(starting.await));
        assert_eq!(close.load(Ordering::SeqCst), 1);
        settle().await;
    }
}

/// Runs a program with `tokio::process`, standing in for pi-env's `openProcess`.
struct ChildPipe {
    pid: u32,
    stdin: Mutex<Option<tokio::sync::mpsc::UnboundedSender<Vec<u8>>>>,
    exited: Exited,
}

impl McpPipe for ChildPipe {
    fn write(&self, data: &[u8]) {
        if let Some(stdin) = &*self.stdin.lock() {
            let _ = stdin.send(data.to_vec());
        }
    }

    fn close_stdin(&self) {
        self.stdin.lock().take();
    }

    fn close(&self) {
        // SAFETY: kill has no memory effects.
        unsafe {
            libc::kill(self.pid as libc::pid_t, libc::SIGKILL);
        }
    }

    fn exited(&self) -> BoxFuture<'static, Result<(), McpTransportError>> {
        self.exited.promise()
    }
}

async fn spawn_pipe(
    argv: &[&str],
    handlers: McpPipeHandlers,
) -> Result<Arc<dyn McpPipe>, McpTransportError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (command, args) = argv.split_first().unwrap();
    let mut child = pi_durable_rs_spawn::Command::new(command)
        .args(args)
        .stdin(pi_durable_rs_spawn::Stdio::piped())
        .stdout(pi_durable_rs_spawn::Stdio::piped())
        .stderr(pi_durable_rs_spawn::Stdio::piped())
        .spawn()
        .map_err(McpTransportError::other)?;
    let pid = child.id().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let (queue, mut writes) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    // Writes racing the program's exit fail with EPIPE; `exited` reports the end.
    tokio::spawn(async move {
        while let Some(data) = writes.recv().await {
            if stdin.write_all(&data).await.is_err() {
                return;
            }
        }
    });
    let exited = Exited::new();
    let settled = exited.clone();
    let stdout_handlers = handlers.clone();
    tokio::spawn(async move {
        let read_stdout = async {
            let mut buffer = vec![0u8; 65536];
            while let Ok(count) = stdout.read(&mut buffer).await {
                if count == 0 {
                    break;
                }
                stdout_handlers.on_stdout(&buffer[..count]);
            }
        };
        let read_stderr = async {
            let mut buffer = vec![0u8; 65536];
            while let Ok(count) = stderr.read(&mut buffer).await {
                if count == 0 {
                    break;
                }
                handlers.on_stderr(&buffer[..count]);
            }
        };
        let _ = futures::join!(child.wait(), read_stdout, read_stderr);
        settled.settle(Ok(()));
    });
    Ok(Arc::new(ChildPipe {
        pid,
        stdin: Mutex::new(Some(queue)),
        exited,
    }))
}

mod pipetransport_with_a_real_program {
    use std::sync::Arc;

    use futures::FutureExt;
    use pi_durable_rs_mcp::transports::pipe::{PipeTransport, PipeTransportOptions};
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::{FIXTURE, spawn_pipe};
    use pi_durable_rs_mcp::client::{ClientState, McpClient, McpClientOptions, McpRequestOptions};

    #[tokio::test]
    async fn runs_initialize_tools_list_and_tools_call() {
        let transport = Arc::new(PipeTransport::new(PipeTransportOptions::new(Box::new(
            |handlers| async move { spawn_pipe(&["sh", FIXTURE], handlers).await }.boxed(),
        ))));
        let client = McpClient::new(McpClientOptions::new("pipe-test", "1.0.0"));
        let result = client.connect(transport.clone()).await.unwrap();
        assert_eq!(
            serde_json::to_value(result.server_info()).unwrap(),
            json!({ "name": "stdio-fixture", "version": "1.0.0" })
        );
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
            serde_json::to_value(
                client
                    .call_tool(
                        "echo",
                        json!({ "text": "hello" }).as_object().cloned(),
                        McpRequestOptions::default()
                    )
                    .await
                    .unwrap()
            )
            .unwrap(),
            json!({ "content": [{ "type": "text", "text": "hello" }] })
        );
        assert!(transport.stderr().contains("stdio fixture ready"));
        client.close().await;
        assert_eq!(client.connection_state(), ClientState::Closed);
    }
}
