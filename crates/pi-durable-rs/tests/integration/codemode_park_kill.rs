//! A parked script survives real process deaths on SQLite: a child process parks it and is killed, a second one
//! answers and is killed inside the woken call's replay, and this process finishes it. The child processes run this
//! same test with `PHASE_VAR` set, as the park process.

use std::path::Path;
use std::sync::Arc;

use pi_durable_rs::signals::SignalResult;
use pi_durable_rs::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable_rs::types::Storage;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::codemode_park_support::{
    ParkChatOptions, answer, done, input, nested_by_label, open_park, park_chat, script,
    script_result, script_task, until_parked,
};
use crate::env_node::test_name;
use crate::session_support::context;
use crate::task_support::TEST_TIMEOUT;

/// Set in a child process to its phase: it runs as the park process instead of the test.
const PHASE_VAR: &str = "PI_DURABLE_CODEMODE_PARK_PHASE";

/// Set in a child process to the path of the SQLite session it opens.
const PATH_VAR: &str = "PI_DURABLE_CODEMODE_PARK_PATH";

/// The prefix of the line a park process reports on.
const REPORT: &str = "pi-durable-codemode-park-report: ";

const KILL_SCRIPT: &str = r#"const p = await tools.fast({ label: "p" });
const a = await tools.gated({ label: "a" });
const b = await tools.gated({ label: "b" });
return [p, a, b];"#;

async fn sqlite(path: &Path) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .unwrap(),
    )
}

/// The park process: it opens the SQLite session at `path` and runs the script of the park chat, then reports where it
/// is and waits there to be killed.
/// - `first`: submits the script and reports `parked` once the code mode call is parked on its first gated call;
/// - `replay`: answers that call, and reports `replaying` from inside the woken code mode call's attempt, which never
///   goes on.
///
/// Each report carries the effects this process ran and its pid.
async fn park_process(phase: &str, path: &Path) {
    let chat = park_chat(ParkChatOptions::default());
    let counters = chat.counters.clone();
    let report = move |state: &str| {
        let report =
            json!({ "state": state, "pid": std::process::id(), "effects": counters.effects() });
        println!("{REPORT}{report}");
    };
    chat.setup
        .faux
        .set_responses(vec![script(KILL_SCRIPT), done()]);
    if phase == "replay" {
        let report = report.clone();
        chat.hooks.before_attempt.set(move |()| {
            report("replaying");
            std::future::pending::<()>()
        });
    }
    let opened = open_park(&chat, sqlite(path).await).await;
    if phase == "first" {
        opened.root.submit(input("go"), &context()).await.unwrap();
        until_parked(opened.harness.as_ref(), 1).await;
        report("parked");
    } else {
        answer(opened.harness.as_ref(), "a", true).await;
    }
    std::future::pending::<()>().await;
}

/// Run the park process in `phase`, wait for its report, and kill it; returns once it exited.
async fn run_and_kill(test: &str, path: &Path, phase: &str) -> Value {
    let mut child = pi_durable_rs_spawn::Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(PHASE_VAR, phase)
        .env(PATH_VAR, path)
        .stdout(pi_durable_rs_spawn::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let report = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let Some(line) = lines.next_line().await.unwrap() else {
                panic!("the {phase} process exited before it reported");
            };
            // libtest's own `test <name> ...` may come first on the line.
            if let Some((_, report)) = line.split_once(REPORT) {
                break serde_json::from_str::<Value>(report).unwrap();
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the {phase} process reports within the test's timeout"));
    child.start_kill().unwrap();
    let status = child.wait().await.unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(libc::SIGKILL));
    }
    #[cfg(not(unix))]
    assert!(!status.success());
    report
}

mod a_parked_script_and_sigkill {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn is_parked_by_one_process_woken_by_another_killed_in_its_replay_and_finished_by_a_third_each_effect_once()
     {
        if let Ok(phase) = std::env::var(PHASE_VAR) {
            let path = std::env::var_os(PATH_VAR).unwrap();
            park_process(&phase, Path::new(&path)).await;
            return;
        }
        let test = test_name!(
            is_parked_by_one_process_woken_by_another_killed_in_its_replay_and_finished_by_a_third_each_effect_once
        );
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-codemode-kill-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");

        let parked = run_and_kill(test, &path, "first").await;
        assert_eq!(parked["state"], "parked");
        assert_eq!(parked["effects"]["p"], 1);
        let replaying = run_and_kill(test, &path, "replay").await;
        // The answered call ran in the second process, which died before the script got its result.
        assert_eq!(replaying["state"], "replaying");
        assert_eq!(replaying["effects"]["a"], 1);

        let chat = park_chat(ParkChatOptions::default());
        chat.setup.faux.set_responses(vec![done()]);
        let opened = open_park(&chat, sqlite(&path).await).await;
        let harness = opened.harness.as_ref();
        let task = script_task(harness).await;
        // Cut off once, while it ran in the second process: counted once.
        let record = harness.get_task(task, &context()).await.unwrap().unwrap();
        assert_eq!(record.restarts, Some(1));
        until_parked(harness, 1).await;
        assert_eq!(answer(harness, "b", true).await, SignalResult::Delivered);
        harness.wait_for_task(task, &context()).await.unwrap();
        let result = script_result(harness).await;
        assert_eq!(result.text, r#"["fast p","gated a","gated b"]"#);
        assert!(!result.is_error);
        // Here only `b` ran: `p` and `a` came from their stored results.
        assert_eq!(chat.counters.effects(), json!({ "b": 1 }));
        let mut labels: Vec<String> = nested_by_label(harness).await.into_keys().collect();
        labels.sort();
        assert_eq!(labels, vec!["fast:p", "gated:a", "gated:b"]);
        harness.close(&context()).await.unwrap();
    }
}
