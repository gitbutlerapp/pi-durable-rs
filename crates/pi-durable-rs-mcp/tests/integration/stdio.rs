use std::time::{Duration, Instant};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/integration/fixtures/stdio-server.sh"
);
const STUBBORN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/integration/fixtures/stubborn-server.sh"
);
const EXITING_PARENT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/integration/fixtures/exiting-parent-server.sh"
);
const EXITING_WRAPPER: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/integration/fixtures/exiting-wrapper-server.sh"
);
const ESCAPING_LAUNCHER: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/integration/fixtures/escaping-launcher-server.sh"
);
const HELPER_SERVER: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/integration/fixtures/helper-server.sh"
);
/// The file [`exiting_host`] writes the helper's pid to. Without it, that test does nothing.
const EXITING_HOST_OUTPUT: &str = "PI_MCP_EXITING_HOST_OUTPUT";

fn is_alive(pid: u32) -> bool {
    // SAFETY: kill with signal 0 only checks the process.
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

async fn wait_for(mut condition: impl FnMut() -> bool, timeout_ms: u64) -> bool {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    while !condition() {
        if Instant::now() > deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}

/// The number after `<label> ` in `text`, as `/<label> (\d+)/` matches it.
fn pid_after(text: &str, label: &str) -> Option<u32> {
    let needle = format!("{label} ");
    text.match_indices(&needle).find_map(|(at, _)| {
        let digits: String = text[at + needle.len()..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        digits.parse().ok()
    })
}

/// A host that starts helper-server.sh, writes `helper <pid>` to the file `EXITING_HOST_OUTPUT` names once the helper's
/// pid is known, then exits without closing the transport. The test of that runs the test binary with only this test
/// selected.
#[tokio::test]
#[ignore = "a host that exits, run by kills_the_server_s_tree_when_the_host_exits_without_closing_it"]
async fn exiting_host() {
    use std::sync::Arc;

    use pi_durable_rs_mcp::transports::stdio::{StdioTransport, StdioTransportOptions};
    use pi_durable_rs_mcp::transports::transport::McpTransport;

    let Ok(output) = std::env::var(EXITING_HOST_OUTPUT) else {
        return;
    };
    let transport = StdioTransport::new(StdioTransportOptions {
        command: "sh".to_string(),
        args: Some(vec![HELPER_SERVER.to_string()]),
        on_stderr: Some(Arc::new(move |chunk: &str| {
            let Some(helper) = pid_after(chunk, "helper") else {
                return;
            };
            std::fs::write(&output, format!("helper {helper}"))
                .expect("the host writes its output");
            std::process::exit(0);
        })),
        ..StdioTransportOptions::default()
    });
    transport.start().await.unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    panic!("the server did not report its helper");
}

mod stdiotransport {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use parking_lot::Mutex;
    use pi_durable_rs_mcp::transports::stdio::{StdioTransport, StdioTransportOptions};
    use pi_durable_rs_mcp::transports::transport::McpTransport;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::{
        ESCAPING_LAUNCHER, EXITING_HOST_OUTPUT, EXITING_PARENT, EXITING_WRAPPER, FIXTURE, STUBBORN,
        is_alive, pid_after, wait_for,
    };
    use pi_durable_rs_mcp::client::{ClientState, McpClient, McpClientOptions, McpRequestOptions};

    #[tokio::test]
    async fn connects_to_a_newline_delimited_mcp_server_and_captures_stderr() {
        let stderr: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = stderr.clone();
        let transport = Arc::new(StdioTransport::new(StdioTransportOptions {
            command: "sh".to_string(),
            args: Some(vec![FIXTURE.to_string()]),
            on_stderr: Some(Arc::new(move |chunk: &str| {
                sink.lock().push(chunk.to_string())
            })),
            ..StdioTransportOptions::default()
        }));
        let client = McpClient::new(McpClientOptions::new("stdio-test", "1.0.0"));
        client.connect(transport.clone()).await.unwrap();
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
        assert!(transport.pid().is_some());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(stderr.lock().concat().contains("stdio fixture ready"));
        assert!(transport.stderr().contains("stdio fixture ready"));
        client.close().await;
        assert_eq!(client.connection_state(), ClientState::Closed);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn kills_a_server_that_ignores_shutdown_including_its_children() {
        let close_timeout_ms = 100.0;
        let transport = Arc::new(StdioTransport::new(StdioTransportOptions {
            command: "sh".to_string(),
            args: Some(vec![STUBBORN.to_string()]),
            close_timeout_ms: Some(close_timeout_ms),
            ..StdioTransportOptions::default()
        }));
        let client = McpClient::new(McpClientOptions::new("stdio-test", "1.0.0"));
        client.connect(transport.clone()).await.unwrap();
        let mut grandchild = None;
        for _ in 0..100 {
            grandchild = pid_after(&transport.stderr(), "grandchild");
            if grandchild.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let grandchild = grandchild.expect("the stubborn server reports its grandchild");

        let started_at = Instant::now();
        client.close().await;
        // The server ignores stdin EOF and SIGTERM, so close() returns only once it sent SIGKILL after the close
        // timeout. The limit catches a close that waits for the server instead, with slack for a loaded machine: it
        // allows 100 times the close timeout.
        assert!(
            started_at.elapsed() < Duration::from_secs_f64(close_timeout_ms * 100.0 / 1000.0),
            "{:?}",
            started_at.elapsed()
        );
        let mut alive = true;
        for _ in 0..100 {
            if !is_alive(grandchild) {
                alive = false;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!alive);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn kills_children_still_holding_the_pipes_after_the_server_process_exited() {
        let transport = StdioTransport::new(StdioTransportOptions {
            command: "sh".to_string(),
            args: Some(vec![EXITING_PARENT.to_string()]),
            close_timeout_ms: Some(100.0),
            ..StdioTransportOptions::default()
        });
        let close_events = Arc::new(AtomicUsize::new(0));
        let counter = close_events.clone();
        let _ = transport.on_close(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        transport.start().await.unwrap();
        let server_pid = transport.pid().unwrap();
        let mut helper = None;
        wait_for(
            || {
                helper = pid_after(&transport.stderr(), "helper");
                helper.is_some()
            },
            2_000,
        )
        .await;
        let helper = helper.expect("the server reports its helper");
        assert!(wait_for(|| !is_alive(server_pid), 2_000).await);
        let result = async {
            assert!(is_alive(helper));

            transport.close().await;
            assert!(wait_for(|| !is_alive(helper), 2_000).await);
            assert_eq!(close_events.load(Ordering::SeqCst), 1);
        };
        let outcome = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
        // SAFETY: kill has no memory effects.
        unsafe {
            libc::kill(helper as libc::pid_t, libc::SIGKILL);
        }
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    // The helper is outside every kill's reach: it has a process group of its own.
    #[cfg(unix)]
    #[tokio::test]
    async fn finishes_closing_at_the_deadline_when_an_unreachable_helper_keeps_the_pipes_open() {
        let transport = StdioTransport::new(StdioTransportOptions {
            command: "sh".to_string(),
            args: Some(vec![ESCAPING_LAUNCHER.to_string()]),
            close_timeout_ms: Some(100.0),
            ..StdioTransportOptions::default()
        });
        let close_events = Arc::new(AtomicUsize::new(0));
        let counter = close_events.clone();
        let _ = transport.on_close(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        transport.start().await.unwrap();
        let mut helper = None;
        wait_for(
            || {
                helper = pid_after(&transport.stderr(), "helper");
                helper.is_some()
            },
            2_000,
        )
        .await;
        let helper = helper.expect("the launcher reports its helper");
        let result = async {
            let started_at = Instant::now();
            let closed = tokio::time::timeout(Duration::from_secs(3), transport.close()).await;
            assert!(closed.is_ok(), "close() is still pending after 3 s");
            // The deadline: the stdin grace (capped at close_timeout_ms) plus close_timeout_ms.
            assert!(
                started_at.elapsed() >= Duration::from_millis(200),
                "{:?}",
                started_at.elapsed()
            );
            assert_eq!(close_events.load(Ordering::SeqCst), 1);
            assert!(is_alive(helper));
        };
        let outcome = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
        // SAFETY: kill has no memory effects.
        unsafe {
            libc::kill(helper as libc::pid_t, libc::SIGKILL);
        }
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    #[tokio::test]
    async fn kills_the_server_s_tree_when_the_host_exits_without_closing_it() {
        let directory = tempfile::tempdir().unwrap();
        let output_path = directory.path().join("helper");
        let status = pi_durable_rs_spawn::Command::new(std::env::current_exe().unwrap())
            .args([
                "stdio::exiting_host",
                "--exact",
                "--ignored",
                "--quiet",
                "--test-threads=1",
            ])
            .env(EXITING_HOST_OUTPUT, &output_path)
            .stdout(pi_durable_rs_spawn::Stdio::null())
            .status()
            .await
            .unwrap();
        // Read whatever the host wrote, even when it failed, so the cleanup below knows the helper.
        let helper = std::fs::read_to_string(&output_path)
            .ok()
            .and_then(|output| pid_after(&output, "helper"));
        let result = async {
            assert!(status.success());
            let helper = helper.expect("the host reports the helper");
            assert!(wait_for(|| !is_alive(helper), 2_000).await);
        };
        let outcome = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
        if let Some(helper) = helper {
            kill_group_of_live(helper);
        }
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    /// SIGKILLs the process group of `pid`, which helper-server.sh's helper shares with its `sh` loop, if `pid` is
    /// still alive. A pid that is gone may already belong to another process.
    fn kill_group_of_live(pid: u32) {
        if !is_alive(pid) {
            return;
        }
        // SAFETY: getpgid and getpgrp have no memory effects.
        let (group, own_group) = unsafe { (libc::getpgid(pid as libc::pid_t), libc::getpgrp()) };
        if group > 0 && group != own_group {
            // SAFETY: kill has no memory effects.
            unsafe {
                libc::kill(-group, libc::SIGKILL);
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn kills_the_children_of_a_server_that_exited_on_its_own_before_any_close() {
        let transport = StdioTransport::new(StdioTransportOptions {
            command: "sh".to_string(),
            args: Some(vec![EXITING_WRAPPER.to_string()]),
            ..StdioTransportOptions::default()
        });
        let close_events = Arc::new(AtomicUsize::new(0));
        let counter = close_events.clone();
        let _ = transport.on_close(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        transport.start().await.unwrap();
        let mut helper = None;
        wait_for(
            || {
                helper = pid_after(&transport.stderr(), "helper");
                helper.is_some()
            },
            2_000,
        )
        .await;
        let helper = helper.expect("the server reports its helper");
        let result = async {
            assert!(wait_for(|| close_events.load(Ordering::SeqCst) == 1, 2_000).await);
            assert!(wait_for(|| !is_alive(helper), 2_000).await);
        };
        let outcome = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
        // SAFETY: kill has no memory effects.
        unsafe {
            libc::kill(helper as libc::pid_t, libc::SIGKILL);
        }
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }
}
