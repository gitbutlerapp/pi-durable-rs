//! Rust-only: no upstream test. Children the port starts get no descriptor another thread is making at that moment.
//!
//! On macOS a socket or pipe gets close-on-exec only after it is made, so a child that std or tokio starts on
//! another thread in that window inherits it (PORTING.md, "Deviations from upstream", the pi-spawn row). Upstream
//! never hits this: Node runs JavaScript on one thread. Here threads make sockets and pipes in a loop while children
//! start through the port's real spawn paths, and each child lists the descriptors it holds. With std's and tokio's
//! spawn a child held a stray one within the first few dozen starts; with pi-spawn none does.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use chord::context::BACKGROUND_CONTEXT;
use parking_lot::Mutex;
use pi_coding_agent::utils::child_process::{SpawnSyncOptions, StdioOption, spawn_process_sync};
use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
use pi_durable::env::{ExecCommand, Shell, ShellExecOptions, ShellOutputInfo};
use pi_mcp::transports::stdio::{StdioTransport, StdioTransportOptions};
use pi_mcp::transports::transport::McpTransport;

/// Children each path starts while the other threads make descriptors.
const STARTS: usize = 150;
/// Threads that make sockets and pipes.
const MAKERS: usize = 2;
/// Lists the child's descriptors, one number per line. `ls` opens `/dev/fd` as its lowest free descriptor, which
/// shows up too, so every run of one command lists the same set unless the child inherited something.
const LIST_DESCRIPTORS: &str = "ls /dev/fd";

/// Threads that make sockets and pipes and close them again, as fast as they can, until dropped.
struct DescriptorMakers {
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl DescriptorMakers {
    fn start() -> DescriptorMakers {
        let stop = Arc::new(AtomicBool::new(false));
        let threads = (0..MAKERS)
            .map(|_| {
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        let listener = std::net::TcpListener::bind("127.0.0.1:0");
                        let pipe = std::io::pipe();
                        let pair = std::os::unix::net::UnixStream::pair();
                        drop((listener, pipe, pair));
                    }
                })
            })
            .collect();
        DescriptorMakers { stop, threads }
    }
}

impl Drop for DescriptorMakers {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

fn descriptors(listing: &str) -> Vec<String> {
    let mut descriptors: Vec<String> = listing.split_whitespace().map(str::to_owned).collect();
    descriptors.sort();
    descriptors
}

/// Starts `STARTS` children with `list` while the makers run and checks that each lists what one started before
/// them listed.
async fn holds_only_its_own_descriptors<F, Fut>(path: &str, list: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = String>,
{
    let alone = descriptors(&list().await);
    assert!(
        alone.iter().any(|fd| fd == "0"),
        "{path}: the listing names the child's descriptors: {alone:?}"
    );
    let makers = DescriptorMakers::start();
    for start in 0..STARTS {
        let listed = descriptors(&list().await);
        assert_eq!(
            listed, alone,
            "{path}: start {start} held a descriptor another thread was making"
        );
    }
    drop(makers);
}

fn node_env() -> NodeExecutionEnv {
    NodeExecutionEnv::new(NodeExecutionEnvOptions {
        cwd: std::env::temp_dir().to_string_lossy().into_owned(),
        ..NodeExecutionEnvOptions::default()
    })
}

async fn exec_output(env: &NodeExecutionEnv, command: ExecCommand) -> String {
    let output = Arc::new(Mutex::new(String::new()));
    let sink = Arc::clone(&output);
    let result = env
        .exec(
            command,
            Some(ShellExecOptions {
                on_output: Some(Arc::new(move |text: &str, _, _: &ShellOutputInfo| {
                    sink.lock().push_str(text);
                    Ok(())
                })),
                ..ShellExecOptions::default()
            }),
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0);
    output.lock().clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shell_command_holds_only_its_own_descriptors() {
    let env = node_env();
    holds_only_its_own_descriptors("NodeExecutionEnv exec, shell", || {
        exec_output(&env, LIST_DESCRIPTORS.into())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_direct_command_holds_only_its_own_descriptors() {
    let env = node_env();
    holds_only_its_own_descriptors("NodeExecutionEnv exec, direct", || {
        exec_output(
            &env,
            ExecCommand::Direct(vec!["ls".to_owned(), "/dev/fd".to_owned()]),
        )
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_mcp_stdio_server_holds_only_its_own_descriptors() {
    holds_only_its_own_descriptors("MCP stdio transport", || async {
        let transport = StdioTransport::new(StdioTransportOptions {
            command: "/bin/sh".to_owned(),
            args: Some(vec!["-c".to_owned(), format!("{LIST_DESCRIPTORS} >&2")]),
            ..StdioTransportOptions::default()
        });
        let (closed, on_close) = tokio::sync::watch::channel(false);
        let _unsubscribe = transport.on_close(Arc::new(move || {
            closed.send_replace(true);
        }));
        transport.start().await.unwrap();
        let mut on_close = on_close;
        tokio::time::timeout(Duration::from_secs(30), on_close.wait_for(|closed| *closed))
            .await
            .expect("the server exits")
            .unwrap();
        transport.stderr()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spawn_sync_child_holds_only_its_own_descriptors() {
    holds_only_its_own_descriptors("pi-coding-agent spawn_process_sync", || async {
        tokio::task::spawn_blocking(|| {
            let result = spawn_process_sync(
                "ls",
                &["/dev/fd"],
                &SpawnSyncOptions {
                    stdio: [StdioOption::Ignore, StdioOption::Pipe, StdioOption::Pipe],
                    ..SpawnSyncOptions::default()
                },
            );
            assert_eq!(result.status, Some(0), "{result:?}");
            result.stdout
        })
        .await
        .unwrap()
    })
    .await;
}
