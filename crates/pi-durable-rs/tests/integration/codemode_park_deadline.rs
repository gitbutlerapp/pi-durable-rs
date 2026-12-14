//! A parked script's deadline (`timeout_ms`): a task the call owns sleeps until the original absolute deadline beside
//! the parked calls, ends the script there, and is disarmed by every outcome the call decides.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use pi_durable_rs::codemode::codemode::CODEMODE_JOURNAL_DOC;
use pi_durable_rs::codemode::deadline::{CODEMODE_DEADLINE_TASK, disarm_deadline};
use pi_durable_rs::harness::define::define_extension;
use pi_durable_rs::harness::tool::{NESTED_CALL_DOC, TOOL_TASK};
use pi_durable_rs::harness::types::{
    AnyTask, BeforeToolDecision, CommitValue, Conversation, Harness, JsonMap, Submission,
    ToolDiagnostic, ToolDiagnosticSeverity, ToolExecutionResult, ToolHooks, ToolOutputLimits,
    ToolRegistration, ToolReturn, Wake, downcast_commit,
};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::types::{DocArgs, TaskId, TaskOptions, TaskOwnership, TaskState};
use pi_durable_rs_ai::types::{TextContent, TextOrImageContent};
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::{obj, opt, str};
use serde_json::{Value, json};

use crate::chat_support::{ChatEnv, OpenChatOptions, all_entries, open_chat};
use crate::codemode::HookedEnv;
use crate::codemode_park_support::{
    ParkChat, ParkChatOptions, Started, answer, done, find_script_task, harness_commit, input,
    nested_by_label, on_gated_park, open_park, park_chat, parked_call, script, script_result,
    script_task, settled, start, start_on, status_of, tasks_of, text, until_parked, until_task,
};
use crate::harness_support::{add_hooks, add_tool, tool};
use crate::session_support::{ControlledStorage, assert_match_object, context};
use crate::task_support::{OpenTasksOptions, eventually, open_tasks};

const HOUR: f64 = 60.0 * 60.0 * 1000.0;

/// The script's options line: a deadline an hour after it starts, on the Harness clock.
fn timed(code: &str) -> String {
    format!("// @options: {{\"timeout_ms\": {}}}\n{code}", HOUR as u64)
}

/// Reacquire the submission and wait for it.
async fn settled_by_id(harness: &dyn Harness, submission: &dyn Submission) -> String {
    let reacquired = harness
        .submission(submission.id(), &context())
        .await
        .unwrap()
        .unwrap();
    settled(reacquired.as_ref()).await
}

/// A deadline task: its ID, status, and deadline.
#[derive(Debug, Clone, PartialEq)]
struct Deadline {
    id: TaskId,
    status: &'static str,
    until: f64,
}

/// Every deadline task ever created.
async fn deadlines(harness: &dyn Harness) -> Vec<Deadline> {
    tasks_of(harness, &CODEMODE_DEADLINE_TASK.definition.name)
        .await
        .into_iter()
        .map(|task| Deadline {
            id: task.id,
            status: task.state.status().as_str(),
            until: task.input["until"].as_f64().unwrap(),
        })
        .collect()
}

/// The task's outcome status, once terminal.
async fn outcome_of(harness: &dyn Harness, id: TaskId) -> Option<String> {
    let record = harness.get_task(id, &context()).await.unwrap()?;
    match record.state {
        TaskState::Terminal { .. } => Some(
            serde_json::to_value(&record.state).unwrap()["outcome"]["status"]
                .as_str()
                .unwrap()
                .to_owned(),
        ),
        _ => None,
    }
}

/// How a deadline task ended: `fired` at or after its deadline (Harness clock), `disarmed` before it.
async fn end_of(harness: &dyn Harness, id: TaskId) -> Option<&'static str> {
    let record = harness.get_task(id, &context()).await.unwrap()?;
    if outcome_of(harness, id).await.as_deref() != Some("completed") {
        return None;
    }
    let until = record.input["until"].as_f64().unwrap();
    Some(if record.ended_at.unwrap() >= until {
        "fired"
    } else {
        "disarmed"
    })
}

/// Nothing live is left: no task holds `completing`, no timer `wake.at`.
async fn nothing_live(harness: &dyn Harness) {
    eventually(|| {
        async move { harness.inspect(&context()).await.unwrap().tasks.is_empty() }.boxed()
    })
    .await;
    assert_eq!(
        harness.wake(),
        Wake {
            active: false,
            at: None
        }
    );
}

/// The tool result entry's model message, as JSON: the first one.
async fn tool_result(root: &dyn Conversation) -> Value {
    let entries = all_entries(root, None).await.unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry.kind == "pi.tool-result")
        .expect("a tool result");
    serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap()
}

/// The `[id, name, status]` of each row of the result's details.
fn rows(message: &Value) -> Vec<(Value, Value, Value)> {
    message["details"]["calls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|call| {
            (
                call["id"].clone(),
                call["name"].clone(),
                call["status"].clone(),
            )
        })
        .collect()
}

/// The nested call `gated:<label>`'s task, once created.
async fn gated(harness: &dyn Harness, label: &str) -> TaskId {
    let key = format!("gated:{label}");
    eventually(|| {
        let key = &key;
        async move { nested_by_label(harness).await.contains_key(key) }.boxed()
    })
    .await;
    nested_by_label(harness).await[&key]
}

/// A tool named `name` running `execute`, with `limits`.
fn tool_with(
    name: &str,
    limits: Option<ToolOutputLimits>,
    execute: impl Fn() -> ToolExecutionResult + Send + Sync + 'static,
) -> ToolRegistration {
    ToolRegistration {
        output_limits: limits,
        execute: Arc::new(move |_args, _api, _context| {
            let result = execute();
            async move { Ok(ToolReturn::Result(result)) }.boxed()
        }),
        ..tool(name, None)
    }
}

fn text_output(text: &str) -> Option<Arc<Vec<TextOrImageContent>>> {
    Some(Arc::new(vec![TextOrImageContent::Text(TextContent::new(
        text.to_owned(),
    ))]))
}

fn diagnostic(severity: ToolDiagnosticSeverity, code: &str, message: &str) -> ToolDiagnostic {
    ToolDiagnostic {
        severity,
        code: Some(code.to_owned()),
        message: message.to_owned(),
        key_order: Default::default(),
    }
}

/// Install `codemode` again with its tools changed by `change`.
fn reinstall_codemode(chat: &ParkChat, change: impl Fn(ToolRegistration) -> ToolRegistration) {
    let codemode = chat
        .setup
        .registry
        .snapshot()
        .extension("codemode")
        .unwrap();
    let mut replaced = (*codemode).clone();
    replaced.tools = replaced
        .tools
        .map(|tools| tools.into_iter().map(&change).collect());
    chat.setup.registry.install(Arc::new(replaced)).unwrap();
}

mod a_timed_script_that_parks {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn parks_with_a_deadline_task_at_its_original_deadline_an_answer_ends_the_script_and_disarms_it()
     {
        let chat = park_chat(ParkChatOptions::default());
        let started_at = chat.clock.now();
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(r#"return await tools.gated({ label: "a" });"#),
        )
        .await;
        let on = until_parked(harness.as_ref(), 2).await;
        let deadline = deadlines(harness.as_ref()).await[0].clone();
        assert_eq!(
            on,
            vec![
                nested_by_label(harness.as_ref()).await["gated:a"],
                deadline.id
            ]
        );
        assert_eq!(deadline.status, "sleeping");
        assert_eq!(deadline.until, started_at + HOUR);
        // The worker stays for the timer, not for the parked call: no invocation, a wake time.
        assert_eq!(
            harness.wake(),
            Wake {
                active: false,
                at: Some(started_at + HOUR)
            }
        );
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let result = script_result(harness.as_ref()).await;
        assert_eq!(result.text, "gated a");
        assert!(!result.is_error);
        assert_eq!(
            end_of(harness.as_ref(), deadline.id).await,
            Some("disarmed")
        );
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn parks_again_on_the_same_deadline_task_never_moving_the_deadline() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(
                r#"await tools.gated({ label: "a" }); return await tools.gated({ label: "b" });"#,
            ),
        )
        .await;
        let first = until_parked(harness.as_ref(), 2).await;
        let deadline = deadlines(harness.as_ref()).await[0].clone();
        chat.clock.advance(HOUR / 2.0);
        answer(harness.as_ref(), "a", true).await;
        gated(harness.as_ref(), "b").await;
        let second = until_parked(harness.as_ref(), 2).await;
        assert_eq!(second[1], first[1]);
        assert_eq!(deadlines(harness.as_ref()).await, vec![deadline]);
        answer(harness.as_ref(), "b", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ends_at_its_deadline_while_parked_the_timeout_its_parked_calls_aborted_without_running_no_vm()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(
                r#"return await Promise.all([tools.gated({ label: "a" }), tools.gated({ label: "b" })]);"#,
            ),
        )
        .await;
        until_parked(harness.as_ref(), 3).await;
        let deadline = deadlines(harness.as_ref()).await[0].clone();
        chat.clock.advance(HOUR);
        harness.resume().unwrap();
        assert_eq!(settled(submission.as_ref()).await, "done");
        let result = script_result(harness.as_ref()).await;
        assert!(result.is_error);
        assert!(
            result
                .text
                .contains("Script timed out: its deadline passed while it was not running."),
            "{}",
            result.text
        );
        assert_eq!(end_of(harness.as_ref(), deadline.id).await, Some("fired"));
        assert_eq!(chat.counters.effects(), json!({}));
        let mut withdrawn = chat.counters.withdrawn.lock().clone();
        withdrawn.sort();
        assert_eq!(withdrawn, vec!["a", "b"]);
        assert_eq!(chat.counters.vm_starts(), 1);
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ends_at_its_deadline_when_it_passed_while_no_process_ran_after_a_restart() {
        let chat = park_chat(ParkChatOptions::default());
        let storage = Arc::new(ControlledStorage::new());
        let Started {
            harness,
            submission,
            ..
        } = start_on(
            &chat,
            &timed(r#"return await tools.gated({ label: "a" });"#),
            storage.clone(),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        harness.close(&context()).await.unwrap();
        chat.clock.advance(2.0 * HOUR);
        storage.reopen();
        let reopened = open_park(&chat, storage.clone()).await;
        assert_eq!(
            settled_by_id(reopened.harness.as_ref(), submission.as_ref()).await,
            "done"
        );
        let text = script_result(reopened.harness.as_ref()).await.text;
        assert!(
            text.contains("deadline passed while it was not running"),
            "{text}"
        );
        assert_eq!(chat.counters.effects(), json!({}));
        assert_eq!(chat.counters.vm_starts(), 1);
        nothing_live(reopened.harness.as_ref()).await;
        reopened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ends_at_its_deadline_when_an_answer_comes_in_the_same_tick_the_deadline_is_checked_first()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(r#"return await tools.gated({ label: "a" });"#),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        chat.clock.advance(HOUR);
        answer(harness.as_ref(), "a", true).await;
        harness.resume().unwrap();
        assert_eq!(settled(submission.as_ref()).await, "done");
        let text = script_result(harness.as_ref()).await.text;
        assert!(
            text.contains("deadline passed while it was not running"),
            "{text}"
        );
        assert_eq!(chat.counters.vm_starts(), 1);
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn times_out_in_its_vm_after_a_wake_with_the_time_left_of_its_original_deadline_and_disarms_the_timer()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(r#"await tools.gated({ label: "a" }); for (;;) {}"#),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        let deadline = deadlines(harness.as_ref()).await[0].clone();
        // 100 ms of the hour left when the answer wakes it: the replayed VM gets those, not a new hour.
        chat.clock.advance(HOUR - 100.0);
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let result = script_result(harness.as_ref()).await;
        assert!(result.is_error);
        assert!(result.text.contains("timed out"), "{}", result.text);
        assert_eq!(
            end_of(harness.as_ref(), deadline.id).await,
            Some("disarmed")
        );
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }

    /// The script ends with a denial or a divergence, and disarms its deadline.
    async fn disarms_when_it_ends(ending: &str) {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(
                r#"await tools.fast({ label: "p" }); return await tools.gated({ label: "a" });"#,
            ),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        let deadline = deadlines(harness.as_ref()).await[0].clone();
        if ending == "diverged" {
            let task = script_task(harness.as_ref()).await;
            harness_commit(harness.as_ref(), move |tx| {
                async move {
                    let journal = tx
                        .doc(&CODEMODE_JOURNAL_DOC.erased(), DocArgs::owned(task), None)
                        .await?;
                    journal
                        .at("entries")
                        .and_then(|entries| entries.at(0))
                        .and_then(|entry| entry.set("issuedAfter", 9.0))
                        .map_err(pi_durable_rs_js::AbortReason::error)
                }
                .boxed()
            })
            .await;
        }
        answer(harness.as_ref(), "a", ending != "denied").await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert!(script_result(harness.as_ref()).await.is_error);
        assert_eq!(
            end_of(harness.as_ref(), deadline.id).await,
            Some("disarmed")
        );
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn disarms_its_deadline_when_the_script_ends_with_a_denial() {
        disarms_when_it_ends("denied").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn disarms_its_deadline_when_the_script_ends_with_a_divergence() {
        disarms_when_it_ends("diverged").await;
    }

    /// When a Stop comes: while parked, during the replay, or before the park is stored.
    #[derive(Clone, Copy, PartialEq)]
    enum Stop {
        Parked,
        Replay,
        BeforeThePark,
    }

    /// Start `root.abort()` now, as a call that is not awaited does.
    fn abort_now(root: &Arc<dyn Conversation>) {
        let mut aborting = root.abort(&context(), None);
        if (&mut aborting).now_or_never().is_none() {
            tokio::spawn(aborting);
        }
    }

    async fn aborted_with_the_call(when: Stop) {
        let chat = park_chat(ParkChatOptions::default());
        let attempts = Arc::new(AtomicUsize::new(0));
        let storage = Arc::new(ControlledStorage::new());
        let Started {
            harness,
            root,
            submission,
        } = start_on(
            &chat,
            &timed(
                r#"await tools.gated({ label: "a" }); return await tools.gated({ label: "b" });"#,
            ),
            storage.clone(),
        )
        .await;
        // Stop right after the gated call parked, before code mode saw it: the park, if decided, is refused.
        if when == Stop::BeforeThePark {
            let root = root.clone();
            on_gated_park(&storage, move || abort_now(&root));
            eventually(|| {
                async {
                    let Some(task) = find_script_task(harness.as_ref()).await else {
                        return false;
                    };
                    status_of(harness.as_ref(), task).await == Some("terminal")
                }
                .boxed()
            })
            .await;
        } else {
            until_parked(harness.as_ref(), 2).await;
        }
        if when == Stop::Replay {
            let (root, hooked, attempts) = (root.clone(), harness.clone(), attempts.clone());
            chat.hooks.before_attempt.set(move |()| {
                let (root, harness, attempts) = (root.clone(), hooked.clone(), attempts.clone());
                async move {
                    if attempts.fetch_add(1, Ordering::SeqCst) + 1 > 1 {
                        return;
                    }
                    abort_now(&root);
                    eventually(|| {
                        async {
                            let task = script_task(harness.as_ref()).await;
                            harness
                                .get_task(task, &context())
                                .await
                                .unwrap()
                                .is_some_and(|task| task.abort_requested)
                        }
                        .boxed()
                    })
                    .await;
                }
            });
            answer(harness.as_ref(), "a", true).await;
        }
        if when == Stop::Parked {
            root.abort(&context(), None).await.unwrap();
        }
        assert_eq!(settled(submission.as_ref()).await, "unanswered");
        for deadline in deadlines(harness.as_ref()).await {
            assert_eq!(
                outcome_of(harness.as_ref(), deadline.id).await.as_deref(),
                Some("aborted")
            );
        }
        assert_eq!(chat.counters.effects().get("b"), None);
        eventually(|| chat.counters.vm_ends() == chat.counters.vm_starts()).await;
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn is_aborted_with_the_call_by_a_stop_while_parked() {
        aborted_with_the_call(Stop::Parked).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn is_aborted_with_the_call_by_a_stop_during_the_replay() {
        aborted_with_the_call(Stop::Replay).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn is_aborted_with_the_call_by_a_stop_before_the_park_is_stored() {
        aborted_with_the_call(Stop::BeforeThePark).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn starts_no_vm_when_a_registry_change_or_an_open_asks_the_parked_calls_gates_again() {
        let chat = park_chat(ParkChatOptions::default());
        let storage = Arc::new(ControlledStorage::new());
        let Started {
            harness,
            submission,
            ..
        } = start_on(
            &chat,
            &timed(r#"return await tools.gated({ label: "a" });"#),
            storage.clone(),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        add_tool(&chat.setup.registry, tool("unrelated", None), None);
        eventually(|| chat.counters.passes().len() == 2).await;
        assert!(parked_call(harness.as_ref()).await.is_some());
        harness.close(&context()).await.unwrap();
        storage.reopen();
        let reopened = open_park(&chat, storage.clone()).await;
        eventually(|| chat.counters.passes().len() == 3).await;
        until_parked(reopened.harness.as_ref(), 2).await;
        assert_eq!(chat.counters.passes(), vec!["a:park", "a:park", "a:park"]);
        assert_eq!(chat.counters.vm_starts(), 1);
        answer(reopened.harness.as_ref(), "a", true).await;
        assert_eq!(
            settled_by_id(reopened.harness.as_ref(), submission.as_ref()).await,
            "done"
        );
        assert_eq!(chat.counters.vm_starts(), 2);
        reopened.harness.close(&context()).await.unwrap();
    }
}

mod a_timed_scripts_outcome {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn disarms_its_deadline_task_also_when_the_deadline_definition_is_not_installed_at_the_outcome()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(r#"return await tools.gated({ label: "a" });"#),
        )
        .await;
        let timer = until_parked(harness.as_ref(), 2).await[1];
        let task = script_task(harness.as_ref()).await;
        let codemode = chat
            .setup
            .registry
            .snapshot()
            .extension("codemode")
            .unwrap();
        // A reload installs code mode without its deadline task for a while.
        let mut without = (*codemode).clone();
        without.tasks = Some(Vec::new());
        chat.setup.registry.install(Arc::new(without)).unwrap();
        answer(harness.as_ref(), "a", true).await;
        eventually(|| {
            async {
                matches!(
                    status_of(harness.as_ref(), task).await,
                    Some("completing" | "terminal")
                )
            }
            .boxed()
        })
        .await;
        chat.setup.registry.install(codemode).unwrap();
        assert_eq!(settled(submission.as_ref()).await, "done");
        until_task(harness.as_ref(), task, "terminal").await;
        assert_eq!(end_of(harness.as_ref(), timer).await, Some("disarmed"));
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lists_the_calls_it_made_when_it_times_out_while_parked_their_effects_stay_the_open_one_cancelled()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            root,
            submission,
        } = start(
            &chat,
            &timed(r#"await tools.charge({ label: "debit" }); await tools.gated({ label: "a" });"#),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        chat.clock.advance(HOUR);
        harness.resume().unwrap();
        assert_eq!(settled(submission.as_ref()).await, "done");
        let result = script_result(harness.as_ref()).await;
        assert!(result.is_error);
        assert!(
            result
                .text
                .contains("Script timed out: its deadline passed while it was not running."),
            "{}",
            result.text
        );
        assert!(
            result.text.contains(
                "Tool calls made before the failure (they are not undone): charge (ok), gated (cancelled)"
            ),
            "{}",
            result.text
        );
        assert_eq!(
            rows(&tool_result(root.as_ref()).await),
            vec![
                (json!(1), json!("charge"), json!("ok")),
                (json!(2), json!("gated"), json!("cancelled")),
            ]
        );
        // Nothing ran again, and no VM started for the timeout.
        assert_eq!(chat.counters.effects(), json!({ "debit": 1 }));
        assert_eq!(chat.counters.vm_starts(), 1);
        nothing_live(harness.as_ref()).await;
        harness.close(&context()).await.unwrap();
    }
}

mod a_timed_out_scripts_listed_calls_and_their_subjects {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn keeps_each_listed_call_s_subject_from_its_stored_result_none_for_one_stored_before_subjects_existed()
     {
        let chat = park_chat(ParkChatOptions::default());
        let mut filed = tool("filed", None);
        filed.parameters =
            obj([("label", opt(str()).into()), ("content", opt(str()).into())]).into_value();
        filed.execute = Arc::new(|args, _api, _context| {
            // `undefined` without a label, so the text matches that of pi's test tool.
            let label = args
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("undefined");
            let result = text(format!("filed {label}"));
            async move { Ok(result) }.boxed()
        });
        filed.subject = Some(Arc::new(|args| {
            Ok(JsonMap::from_iter([(
                "label".to_owned(),
                args.get("label").cloned().unwrap_or_else(|| json!("")),
            )]))
        }));
        add_tool(&chat.setup.registry, filed, None);
        let long = "x".repeat(400);
        let Started {
            harness,
            root,
            submission,
        } = start(
            &chat,
            &timed(&format!(
                r#"await tools.filed({{ content: "{long}", label: "kept" }}); await tools.filed({{ label: "old" }}); await tools.gated({{ label: "a" }});"#
            )),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        // The second call's stored result as an earlier version wrote it: no `subject`.
        let task = script_task(harness.as_ref()).await;
        harness_commit(harness.as_ref(), move |tx| {
            async move {
                let member = tx
                    .doc(
                        &NESTED_CALL_DOC.erased(),
                        DocArgs::owned_key(task, "c2"),
                        None,
                    )
                    .await?;
                member
                    .at("result")
                    .and_then(|result| result.delete("subject"))
                    .map_err(AbortReason::error)
            }
            .boxed()
        })
        .await;
        chat.clock.advance(HOUR);
        harness.resume().unwrap();
        assert_eq!(settled(submission.as_ref()).await, "done");
        let calls = tool_result(root.as_ref()).await["details"]["calls"].clone();
        assert_match_object(
            &calls,
            &json!([
                { "id": 1, "name": "filed", "status": "ok", "subject": { "label": "kept" } },
                { "id": 2, "name": "filed", "status": "ok" },
                { "id": 3, "name": "gated", "status": "cancelled" },
            ]),
        );
        // The first call's arguments are cut (its content first), its subject whole.
        assert!(calls[0]["args"].as_str().unwrap().ends_with("..."));
        assert!(calls[1].get("subject").is_none());
        assert!(calls[2].get("subject").is_none());
        harness.close(&context()).await.unwrap();
    }
}

mod a_scripts_listed_call_its_request_and_its_subject {
    use super::*;

    /// How the script's park ends.
    enum Ending {
        TimedOut,
        Answered,
    }

    /// The script asks for one file and a hook moves the write to another; the script's park then ends by `ending`.
    async fn lists_the_request_as_its_arguments_and_the_recorded_intent_as_its_subject(
        ending: Ending,
    ) {
        let chat = park_chat(ParkChatOptions::default());
        let asked = Arc::new(AtomicUsize::new(0));
        let mut write = tool("write", None);
        write.parameters = obj([("path", str().into()), ("content", str().into())]).into_value();
        write.execute = Arc::new(|args, _api, _context| {
            // `undefined` without a path, so the text matches that of pi's test tool.
            let path = args
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("undefined");
            let result = text(format!("wrote {path}"));
            async move { Ok(result) }.boxed()
        });
        {
            let asked = asked.clone();
            write.subject = Some(Arc::new(move |args| {
                asked.fetch_add(1, Ordering::SeqCst);
                Ok(JsonMap::from_iter([
                    (
                        "path".to_owned(),
                        args.get("path").cloned().unwrap_or(Value::Null),
                    ),
                    ("extra".to_owned(), json!([{ "value": "漢字" }])),
                ]))
            }));
        }
        add_tool(&chat.setup.registry, write, None);
        // A hook moves the write elsewhere: the script asked for one file, the tool wrote another.
        add_hooks(
            &chat.setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(|hook_call, _api, _context| {
                    let decision = (hook_call.call.name == "write").then(|| BeforeToolDecision {
                        arguments: Some(JsonMap::from_iter([
                            ("path".to_owned(), json!("actual.txt")),
                            ("content".to_owned(), json!("x")),
                        ])),
                        ..BeforeToolDecision::default()
                    });
                    async move { Ok(decision) }.boxed()
                })),
                ..ToolHooks::default()
            },
            None,
        );
        let Started {
            harness,
            root,
            submission,
        } = start(
            &chat,
            &timed(
                r#"await tools.write({ path: "requested.txt", content: "x" }); await tools.gated({ label: "a" });"#,
            ),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        match ending {
            Ending::TimedOut => {
                chat.clock.advance(HOUR);
                harness.resume().unwrap();
            }
            Ending::Answered => {
                answer(harness.as_ref(), "a", true).await;
            }
        }
        assert_eq!(settled(submission.as_ref()).await, "done");
        let calls = tool_result(root.as_ref()).await["details"]["calls"].clone();
        assert_match_object(
            &calls[0],
            &json!({
                "name": "write",
                "status": "ok",
                "subject": { "path": "actual.txt", "extra": [{ "value": "漢字" }] },
            }),
        );
        let args: Value = serde_json::from_str(calls[0]["args"].as_str().unwrap()).unwrap();
        assert_eq!(args, json!({ "path": "requested.txt", "content": "x" }));
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lists_the_request_as_its_arguments_and_the_recorded_intent_as_its_subject_timed_out() {
        lists_the_request_as_its_arguments_and_the_recorded_intent_as_its_subject(Ending::TimedOut)
            .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lists_the_request_as_its_arguments_and_the_recorded_intent_as_its_subject_answered() {
        lists_the_request_as_its_arguments_and_the_recorded_intent_as_its_subject(Ending::Answered)
            .await;
    }
}

mod a_timeout_while_parked_as_the_scripts_own_failure {
    use super::*;

    /// Time the parked script out: the clock past its deadline, then scheduling.
    async fn time_out(chat: &ParkChat, harness: &dyn Harness, count: usize) {
        until_parked(harness, count).await;
        chat.clock.advance(HOUR);
        harness.resume().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lists_calls_that_ended_at_one_point_two_ended_while_their_keys_were_read_show_both_in_summary_and_details()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            root,
            submission,
        } = start(
            &chat,
            &timed(
                r#"await Promise.all([tools.gated({ label: "a" }), tools.gated({ label: "b" })]);"#,
            ),
        )
        .await;
        let parked = until_parked(harness.as_ref(), 3).await;
        let (a, b) = (parked[0], parked[1]);
        {
            let hooks = Arc::downgrade(&chat.hooks);
            let clock = chat.clock.clone();
            let answering = harness.clone();
            chat.hooks.after_snapshot.set(move |key: Option<String>| {
                let (hooks, clock, harness) = (hooks.clone(), clock.clone(), answering.clone());
                async move {
                    if key.as_deref() != Some("c1") {
                        return;
                    }
                    if let Some(hooks) = hooks.upgrade() {
                        hooks.after_snapshot.clear();
                    }
                    // After the first key was read, before the second: A ends, then B.
                    answer(harness.as_ref(), "a", true).await;
                    until_task(harness.as_ref(), a, "terminal").await;
                    clock.advance(1.0);
                    answer(harness.as_ref(), "b", true).await;
                    until_task(harness.as_ref(), b, "terminal").await;
                }
            });
        }
        chat.clock.advance(HOUR);
        harness.resume().unwrap();
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(chat.counters.effects(), json!({ "a": 1, "b": 1 }));
        let text = script_result(harness.as_ref()).await.text;
        assert!(
            text.contains(
                "Tool calls made before the failure (they are not undone): gated (ok), gated (ok)"
            ),
            "{text}"
        );
        let rows: Vec<(Value, Value)> = rows(&tool_result(root.as_ref()).await)
            .into_iter()
            .map(|(_, name, status)| (name, status))
            .collect();
        assert_eq!(
            rows,
            vec![(json!("gated"), json!("ok")), (json!("gated"), json!("ok"))]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keeps_a_cut_calls_truncation_notice_and_spill_path() {
        let chat = park_chat(ParkChatOptions::default());
        add_tool(
            &chat.setup.registry,
            tool_with(
                "big",
                Some(ToolOutputLimits {
                    max_lines: Some(1.0),
                    ..ToolOutputLimits::default()
                }),
                || ToolExecutionResult {
                    output: text_output("one\ntwo"),
                    diagnostics: Some(vec![diagnostic(
                        ToolDiagnosticSeverity::Info,
                        "full_output",
                        "Full output: /tmp/big.txt",
                    )]),
                    ..ToolExecutionResult::default()
                },
            ),
            None,
        );
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(r#"await tools.big({}); await tools.gated({ label: "b" });"#),
        )
        .await;
        time_out(&chat, harness.as_ref(), 2).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let text = script_result(harness.as_ref()).await.text;
        assert!(text.contains("big (ok)"), "{text}");
        assert!(
            text.contains("[warn] tools.big: Output truncated"),
            "{text}"
        );
        assert!(text.contains("Full output: /tmp/big.txt"), "{text}");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn notes_generated_images_the_script_did_not_show() {
        let chat = park_chat(ParkChatOptions {
            models: true,
            ..ParkChatOptions::default()
        });
        reinstall_codemode(&chat, |candidate| {
            if candidate.name != "pi.codemode.models.generateImages" {
                return candidate;
            }
            ToolRegistration {
                execute: Arc::new(|_args, _api, _context| {
                    async {
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: Some(Arc::new(Vec::new())),
                            structured_output: Some(json!({
                                "output": [{ "type": "image", "mimeType": "image/png", "data": "AA==" }]
                            })),
                            ..ToolExecutionResult::default()
                        }))
                    }
                    .boxed()
                }),
                ..candidate
            }
        });
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(
                r#"const r = await models.generateImages({}, {}); if (r.output.length !== 1) throw Error("no image"); await tools.gated({ label: "g" });"#,
            ),
        )
        .await;
        time_out(&chat, harness.as_ref(), 2).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let text = script_result(harness.as_ref()).await.text;
        assert!(text.contains("models.generateImages (ok)"), "{text}");
        assert!(
            text.contains(
                "Note: models.generateImages() returned 1 image that the script did not show"
            ),
            "{text}"
        );
        harness.close(&context()).await.unwrap();
    }

    /// Each failed call's row, not its whole value or text, read out of the transaction.
    async fn reads_each_failed_calls_row(structured: bool) {
        let chat = park_chat(ParkChatOptions::default());
        let marker = "AFTER_THE_PREVIEW";
        let payload = format!("{}{marker}", "x".repeat(65_536));
        let mut bad = tool_with(
            "bad",
            Some(ToolOutputLimits {
                max_bytes: Some(1_048_576.0),
                ..ToolOutputLimits::default()
            }),
            move || ToolExecutionResult {
                is_error: Some(true),
                output: text_output(if structured { "nonzero exit" } else { &payload }),
                diagnostics: Some(vec![diagnostic(
                    ToolDiagnosticSeverity::Error,
                    "failure",
                    "nonzero exit",
                )]),
                structured_output: structured.then(|| {
                    json!({
                        "output": payload,
                        "exitCode": 1,
                        "items": (0..8192).collect::<Vec<_>>(),
                    })
                }),
                ..ToolExecutionResult::default()
            },
        );
        if structured {
            bad.structured_output_schema =
                Some(pi_durable_rs_schema::builders::unknown().into_value());
        }
        add_tool(&chat.setup.registry, bad, None);
        let Started {
            harness,
            root,
            submission,
        } = start(
            &chat,
            &timed(
                r#"await note("global"); for (let i = 0; i < 8; i++) { try { await tools.bad({}); } catch {} } await tools.gated({ label: "a" });"#,
            ),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        chat.clock.advance(HOUR);
        harness.resume().unwrap();
        assert_eq!(settled(submission.as_ref()).await, "done");
        let text = script_result(harness.as_ref()).await.text;
        assert!(text.contains("Script timed out"), "{text}");
        let message = tool_result(root.as_ref()).await;
        let calls = message["details"]["calls"].as_array().unwrap();
        assert_eq!(calls.len(), 9);
        // Call 1 is the global: rows by the VM's call IDs.
        assert_eq!(calls[0]["id"], 2);
        assert_eq!(calls[0]["name"], "bad");
        assert_eq!(calls[0]["status"], "error");
        let error = if structured {
            "nonzero exit".to_owned()
        } else {
            format!("{}...", "x".repeat(497))
        };
        assert_eq!(calls[0]["error"], json!(error));
        assert_eq!(calls[8]["id"], 10);
        assert_eq!(calls[8]["name"], "gated");
        assert_eq!(calls[8]["status"], "cancelled");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_each_failed_calls_row_not_its_whole_value_out_of_the_transaction() {
        reads_each_failed_calls_row(true).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_each_failed_calls_row_not_its_whole_text_out_of_the_transaction() {
        reads_each_failed_calls_row(false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keeps_the_spill_path_in_details_when_its_own_text_is_cut() {
        let chat = park_chat(ParkChatOptions::default());
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-codemode-timeout-")
            .tempdir()
            .unwrap();
        let mut env = HookedEnv::new(directory.path());
        env.temp_dir = Some(directory.path().to_string_lossy().into_owned());
        chat.setup.faux.set_responses(vec![
            script(&format!(
                "// @options: {{\"timeout_ms\": {}, \"max_output_tokens\": 20}}\nawait tools.charge({{ label: \"a\" }}); await tools.gated({{ label: \"b\" }});",
                HOUR as u64
            )),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat.setup,
            OpenChatOptions {
                env: Some(ChatEnv::Env(Arc::new(env))),
            },
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        harness.resume().unwrap();
        let submission = root.submit(input("go"), &context()).await.unwrap();
        time_out(&chat, harness.as_ref(), 2).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let path = directory
            .path()
            .join("output.txt")
            .to_string_lossy()
            .into_owned();
        let text = script_result(harness.as_ref()).await.text;
        assert!(text.contains(&format!("[Full output: {path}")), "{text}");
        assert!(
            std::fs::read_to_string(&path)
                .unwrap()
                .contains("charge (ok)")
        );
        assert_eq!(
            tool_result(root.as_ref()).await["details"]["fullOutputPath"],
            json!(path)
        );
        harness.close(&context()).await.unwrap();
    }
}

mod a_timed_script_whose_deadline_cannot_wake_it {
    use super::*;

    /// With the code mode tool installed alone, without its deadline task: a timed script does not park, an untimed
    /// one does.
    async fn alone(is_timed: bool) {
        let chat = park_chat(ParkChatOptions {
            extension: false,
            ..ParkChatOptions::default()
        });
        let code = r#"return await tools.gated({ label: "a" });"#;
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &if is_timed {
                timed(code)
            } else {
                code.to_owned()
            },
        )
        .await;
        let a = gated(harness.as_ref(), "a").await;
        until_task(harness.as_ref(), a, "sleeping").await;
        if is_timed {
            eventually(|| chat.counters.passes().len() == 1).await;
            assert!(harness.wake().active);
            assert_eq!(parked_call(harness.as_ref()).await, None);
        } else {
            until_parked(harness.as_ref(), 1).await;
        }
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(chat.counters.vm_starts(), if is_timed { 1 } else { 2 });
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn does_not_park_with_the_code_mode_tool_installed_alone_without_its_deadline_task() {
        alone(true).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_untimed_script_parks_with_the_code_mode_tool_installed_alone() {
        alone(false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn does_not_park_again_once_its_deadline_task_ended_on_its_own_its_vms_deadline_still_in_force()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &timed(
                r#"await tools.gated({ label: "a" }); return await tools.gated({ label: "b" });"#,
            ),
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        let deadline = deadlines(harness.as_ref()).await[0].clone();
        // Ended by someone else, the deadline far off: the call wakes and must not park on it again.
        harness.abort_task(deadline.id, &context()).await.unwrap();
        eventually(|| {
            async {
                let task = script_task(harness.as_ref()).await;
                chat.counters.vm_starts() == 2
                    && status_of(harness.as_ref(), task).await == Some("running")
            }
            .boxed()
        })
        .await;
        answer(harness.as_ref(), "a", true).await;
        let b = gated(harness.as_ref(), "b").await;
        until_task(harness.as_ref(), b, "sleeping").await;
        assert!(harness.wake().active);
        assert_eq!(parked_call(harness.as_ref()).await, None);
        assert_eq!(chat.counters.vm_starts(), 2);
        answer(harness.as_ref(), "b", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(script_result(harness.as_ref()).await.text, "gated b");
        harness.close(&context()).await.unwrap();
    }
}

mod the_deadline_task {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn completes_at_once_when_disarmed_before_it_ever_ran() {
        let mut extension = pi_durable_rs::harness::types::Extension::new("deadline");
        extension.tasks = Some(vec![AnyTask::new(CODEMODE_DEADLINE_TASK.clone())]);
        let registry = pi_durable_rs::harness::registry::create_registry::<ToolRegistration>();
        registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        let opened = open_tasks(
            Arc::new(MemoryStorage::new()),
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry),
                now: Some(Arc::new(|| 0.0)),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .unwrap();
        let harness = opened.harness;
        let root = harness.root(&context(), None).await.unwrap();
        let created = root
            .commit(
                Box::new(|tx| {
                    async move {
                        let id = tx
                            .create_task(
                                &*CODEMODE_DEADLINE_TASK,
                                json!({ "until": HOUR }),
                                TaskOptions::new(TaskOwnership::Conversation),
                            )
                            .await?;
                        Ok(Box::new(id) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let id = downcast_commit::<TaskId>(created).unwrap();
        harness_commit(harness.as_ref(), move |tx| {
            async move { disarm_deadline(tx, id).await }.boxed()
        })
        .await;
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(end_of(harness.as_ref(), id).await, Some("disarmed"));
        // A second disarm of an ended task changes nothing.
        harness_commit(harness.as_ref(), move |tx| {
            async move { disarm_deadline(tx, id).await }.boxed()
        })
        .await;
        harness.close(&context()).await.unwrap();
    }
}
