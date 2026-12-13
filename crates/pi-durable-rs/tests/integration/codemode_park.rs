//! Code mode parks while its script waits on nothing but parked nested calls: the VM stops, no outcome is written, and
//! the call waits on its nested calls' tasks with policy `any`; a wake replays the script from its journal and
//! reattaches the calls by key. Restarts: codemode_park_restart.rs; deadlines: codemode_park_deadline.rs.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable_rs::codemode::codemode::{
    CODEMODE_JOURNAL_DOC, CODEMODE_RUN_DOC, CODEMODE_STORE_DOC,
};
use pi_durable_rs::codemode::models::CLASSIFY_TOOL;
use pi_durable_rs::harness::live::LIVE_DOC;
use pi_durable_rs::harness::tool::TOOL_TASK;
use pi_durable_rs::harness::types::{
    BeforeToolDecision, Conversation, GateSleep, Harness, Submission, ToolExecutionMode, ToolHooks,
    Wake,
};
use pi_durable_rs::signals::SignalResult;
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::types::{ConversationId, DocArgs, DocumentId, StorageWrite, TaskId, TaskState};
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxContentBlock, faux_assistant_message, faux_tool_call,
};
use pi_durable_rs_ai::types::StopReason;
use serde_json::{Value, json};

use crate::chat_support::all_entries;
use crate::codemode_park_support::{
    ANSWER, GO, ParkChat, ParkChatOptions, answer, done, harness_commit, has_result, input,
    journal_ids, nested_by_label, on_gated_park, open_park, park_chat, parked_call, script,
    script_call, script_result, script_task, signal, snapshot, status_of, tasks_of,
    tool_result_message, until_parked,
};
use crate::harness_support::{add_hooks, add_tool, tool};
use crate::session_support::{ControlledStorage, context, flush};
use crate::task_support::{deferred, eventually};

/// What `start()` opened, and the submission it made.
struct Started {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    submission: Arc<dyn Submission>,
}

async fn start(chat: &ParkChat, code: &str) -> Started {
    chat.setup.faux.set_responses(vec![script(code), done()]);
    let opened = open_park(chat, Arc::new(MemoryStorage::new())).await;
    let submission = opened.root.submit(input("go"), &context()).await.unwrap();
    Started {
        harness: opened.harness,
        root: opened.root,
        submission,
    }
}

/// The settled submission's status: `done` or `unanswered`.
async fn settled(submission: &dyn Submission) -> String {
    let settled = submission.wait(&context()).await.unwrap();
    serde_json::to_value(&settled).unwrap()["status"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// The labelled nested call's task.
async fn child(harness: &dyn Harness, name: &str, label: &str) -> TaskId {
    let key = format!("{name}:{label}");
    let found: Mutex<Option<TaskId>> = Mutex::new(None);
    eventually(|| {
        let (found, key) = (&found, &key);
        async move {
            let id = nested_by_label(harness).await.get(key).copied();
            *found.lock() = id;
            id.is_some()
        }
        .boxed()
    })
    .await;
    found.into_inner().unwrap()
}

/// Wait until the labelled nested call's task has `status`.
async fn until_status(harness: &dyn Harness, name: &str, label: &str, status: &str) -> TaskId {
    let id = child(harness, name, label).await;
    eventually(|| async move { status_of(harness, id).await == Some(status) }.boxed()).await;
    id
}

/// Wait until the task has `status`.
async fn until_task(harness: &dyn Harness, id: TaskId, status: &str) {
    eventually(|| async move { status_of(harness, id).await == Some(status) }.boxed()).await;
}

/// Wait until the code mode call runs (an invocation) and the Session is active: no park.
async fn running(harness: &dyn Harness) {
    eventually(|| {
        async move {
            let task = script_task(harness).await;
            status_of(harness, task).await == Some("running")
        }
        .boxed()
    })
    .await;
    assert!(harness.wake().active);
    assert_eq!(parked_call(harness).await, None);
}

/// The root conversation's `pi.live`.
async fn live(harness: &dyn Harness) -> Value {
    snapshot(harness, LIVE_DOC.erased(), ConversationId(1))
        .await
        .unwrap_or(Value::Null)
}

/// The root conversation's nested slots.
async fn nested_tools(harness: &dyn Harness) -> Vec<Value> {
    live(harness).await["nestedTools"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// How many nested slots are `sleeping`.
async fn sleeping(harness: &dyn Harness) -> usize {
    nested_tools(harness)
        .await
        .iter()
        .filter(|slot| slot["status"] == "sleeping")
        .count()
}

/// The root conversation's nested slots' statuses, by task.
async fn slot_statuses(harness: &dyn Harness) -> HashMap<TaskId, String> {
    nested_tools(harness)
        .await
        .iter()
        .map(|slot| {
            (
                TaskId(slot["taskId"].as_u64().unwrap()),
                slot["status"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// The task's outcome status.
async fn outcome(harness: &dyn Harness, id: TaskId) -> Value {
    let record = harness.get_task(id, &context()).await.unwrap().unwrap();
    serde_json::to_value(&record.state).unwrap()["outcome"]["status"].clone()
}

/// The JSON of the script's result.
async fn result_json(harness: &dyn Harness) -> Value {
    serde_json::from_str(&script_result(harness).await.text).unwrap()
}

async fn flush_turns(turns: usize) {
    for _ in 0..turns {
        flush().await;
    }
}

mod the_park {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn stops_the_vm_without_an_outcome_waits_on_the_gated_call_and_an_answer_resumes_the_script_by_replay()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"const before = await tools.fast({ label: "p" }); return [before, await tools.gated({ label: "a" })];"#,
        )
        .await;
        let on = until_parked(harness.as_ref(), 1).await;
        let task = script_task(harness.as_ref()).await;
        let gated = child(harness.as_ref(), "gated", "a").await;
        assert_eq!(on, vec![gated]);
        assert_eq!(status_of(harness.as_ref(), gated).await, Some("sleeping"));
        assert_eq!(
            harness.wake(),
            Wake {
                active: false,
                at: None
            }
        );
        assert!(!has_result(harness.as_ref(), task).await);
        assert_eq!(journal_ids(harness.as_ref(), task).await, Some(vec![1]));
        // The slot shows the call parked; the nested call's slot stays.
        let live = live(harness.as_ref()).await;
        assert_eq!(live["tools"][0]["status"], "waiting");
        let slots: Vec<(String, String)> = live["nestedTools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|slot| {
                (
                    slot["name"].as_str().unwrap().to_owned(),
                    slot["status"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            slots,
            vec![
                ("fast".to_owned(), "done".to_owned()),
                ("gated".to_owned(), "sleeping".to_owned())
            ]
        );
        assert_eq!(chat.counters.vm_starts(), 1);
        eventually(|| chat.counters.vm_ends() == 1).await;
        assert_eq!(chat.counters.watches(), 1);
        assert_eq!(chat.counters.passes(), vec!["a:park"]);
        assert_eq!(chat.counters.effects(), json!({ "p": 1 }));

        assert_eq!(
            answer(harness.as_ref(), "a", true).await,
            SignalResult::Delivered
        );
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            script_result(harness.as_ref()).await.text,
            r#"["fast p","gated a"]"#
        );
        assert!(!script_result(harness.as_ref()).await.is_error);
        assert_eq!(chat.counters.vm_starts(), 2);
        eventually(|| chat.counters.vm_ends() == 2).await;
        assert_eq!(chat.counters.passes(), vec!["a:park", "a:allow"]);
        assert_eq!(chat.counters.effects(), json!({ "p": 1, "a": 1 }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lists_every_call_in_the_results_details_after_a_park_with_the_whole_span_of_the_parked_one()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"await tools.fast({ label: "p" }); await tools.gated({ label: "a" }); return "ok";"#,
        )
        .await;
        until_parked(harness.as_ref(), 1).await;
        chat.clock.advance(60_000.0);
        answer(harness.as_ref(), "a", true).await;
        settled(submission.as_ref()).await;
        let message = tool_result_message(harness.as_ref()).await;
        let calls = message["details"]["calls"].as_array().unwrap();
        let names: Vec<(&str, &str)> = calls
            .iter()
            .map(|call| {
                (
                    call["name"].as_str().unwrap(),
                    call["status"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(names, vec![("fast", "ok"), ("gated", "ok")]);
        assert!(calls[1]["durationMs"].as_f64().unwrap() >= 60_000.0);
        harness.close(&context()).await.unwrap();
    }
}

mod no_park {
    use super::*;

    /// One VM, no replay, one watch at most.
    async fn runs_once(code: &str, expected: &str, watches: usize, slot_reads: usize) {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(&chat, code).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(script_result(harness.as_ref()).await.text, expected);
        assert_eq!(chat.counters.vm_starts(), 1);
        eventually(|| chat.counters.vm_ends() == 1).await;
        assert_eq!(chat.counters.watches(), watches);
        assert_eq!(chat.counters.slot_reads(), slot_reads);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn for_a_script_without_calls() {
        runs_once("return 1", "1", 0, 0).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn for_a_fast_script_and_many_fast_calls() {
        // One status read per call the script waited on alone (when it was admitted): a call that starts or ends reads
        // nothing, and 20 parallel calls cost one read, not one per call.
        runs_once(
            r#"let n = 0; for (let i = 0; i < 20; i++) n += (await tools.fast({ label: "s" + i })).length;
				const all = await Promise.all(Array.from({ length: 20 }, (_, i) => tools.fast({ label: "p" + i })));
				return n + all.length;"#,
            &(20 * "fast s0".len() + 10 + 20).to_string(),
            1,
            20 + 1,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn for_a_script_that_returns_while_a_gated_call_it_never_awaited_is_outstanding_the_call_is_aborted()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"tools.gated({ label: "a" }); await tools.slow({ label: "s" }); return "left";"#,
        )
        .await;
        until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        chat.release("s");
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(script_result(harness.as_ref()).await.text, "left");
        let gated = chat.counters.gated("a").unwrap();
        assert_eq!(outcome(harness.as_ref(), gated).await, "aborted");
        assert_eq!(chat.counters.effects(), json!({ "s": 1 }));
        assert_eq!(chat.counters.vm_starts(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn for_a_script_that_waits_on_a_promise_nothing_resolves_it_fails_as_stalled() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(&chat, "await new Promise(() => {}); return 1;").await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert!(script_result(harness.as_ref()).await.is_error);
        assert_eq!(chat.counters.vm_starts(), 1);
        assert_eq!(chat.counters.watches(), 0);
        assert_eq!(chat.counters.slot_reads(), 0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn while_a_call_runs_beside_a_parked_one_then_parks_once_only_parked_calls_are_left() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"return await Promise.all([tools.gated({ label: "a" }), tools.slow({ label: "s" }), tools.fast({ label: "f" })]);"#,
        )
        .await;
        until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        until_status(harness.as_ref(), "slow", "s", "running").await;
        running(harness.as_ref()).await;
        chat.release("s");
        let on = until_parked(harness.as_ref(), 1).await;
        assert_eq!(on, vec![child(harness.as_ref(), "gated", "a").await]);
        assert_eq!(chat.counters.vm_starts(), 1);
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            script_result(harness.as_ref()).await.text,
            r#"["gated a","slow s","fast f"]"#
        );
        assert_eq!(chat.counters.vm_starts(), 2);
        assert_eq!(chat.counters.effects(), json!({ "a": 1, "s": 1, "f": 1 }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn while_a_global_is_answered_then_parks_the_global_is_journaled_not_run_again() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"const a = tools.gated({ label: "a" }); const g = await hold(); return [g, await a];"#,
        )
        .await;
        until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        running(harness.as_ref()).await;
        // Armed only once the script could park: the global kept it from that until now.
        assert_eq!(chat.counters.watches(), 0);
        chat.unhold("held");
        until_parked(harness.as_ref(), 1).await;
        // The gated call parked before the watch existed: the first check read it.
        assert_eq!(chat.counters.watches(), 1);
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            script_result(harness.as_ref()).await.text,
            r#"["held","gated a"]"#
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn while_a_model_call_waits_for_its_slot_four_gated_model_calls_parked_a_fifth_waiting_keep_the_script_running()
     {
        let chat = park_chat(ParkChatOptions {
            models: true,
            ..ParkChatOptions::default()
        });
        chat.gated_names.lock().insert(CLASSIFY_TOOL.to_owned());
        let Started {
            harness,
            root,
            submission,
        } = start(
            &chat,
            "return await Promise.all(Array.from({ length: 5 }, (_, i) => models.classify({ id: i }, {})));",
        )
        .await;
        eventually(|| async { sleeping(harness.as_ref()).await == 4 }.boxed()).await;
        running(harness.as_ref()).await;
        root.abort(&context(), None).await.unwrap();
        assert_eq!(settled(submission.as_ref()).await, "unanswered");
        assert_eq!(chat.counters.vm_starts(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn while_one_call_runs_beside_ten_parked_ones_each_check_reads_the_running_one_first_not_every_call()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            root,
            submission,
        } = start(
            &chat,
            r#"return (await Promise.all([...Array.from({ length: 10 }, (_, i) => tools.gated({ label: "g" + i })), tools.slow({ label: "s" })])).length;"#,
        )
        .await;
        eventually(|| async { sleeping(harness.as_ref()).await == 10 }.boxed()).await;
        running(harness.as_ref()).await;
        // Each call is read until it is seen parked, and each check stops at the first one not parked: the ten parked
        // calls once each, and the running one once per check.
        assert!(chat.counters.slot_reads() <= 11 + 10);
        root.abort(&context(), None).await.unwrap();
        assert_eq!(settled(submission.as_ref()).await, "unanswered");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn while_a_nested_call_streams_output_its_output_commits_read_no_task() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"const a = tools.gated({ label: "a" }); return [await tools.slow({ label: "s" }), await a];"#,
        )
        .await;
        let slow = until_status(harness.as_ref(), "slow", "s", "running").await;
        running(harness.as_ref()).await;
        let reads = chat.counters.slot_reads();
        // Progress of the slow call: 50 output commits to `pi.live`.
        for index in 0..50 {
            harness_commit(harness.as_ref(), move |tx| {
                async move {
                    let live = tx
                        .doc(&LIVE_DOC.erased(), DocArgs::owned(ConversationId(1)), None)
                        .await?;
                    let slots = live.at("nestedTools").map_err(error)?;
                    for at in 0..slots.len().map_err(error)? {
                        let slot = slots.at(at).map_err(error)?;
                        let id = slot
                            .get("taskId")
                            .map_err(error)?
                            .and_then(|id| id.as_f64());
                        if id == Some(slow.0 as f64) {
                            let output = slot
                                .get("output")
                                .map_err(error)?
                                .and_then(|output| output.as_str().map(str::to_owned))
                                .unwrap_or_default();
                            slot.set("output", format!("{output}line {index}\n"))
                                .map_err(error)?;
                        }
                    }
                    Ok(())
                }
                .boxed()
            })
            .await;
        }
        flush_turns(5).await;
        assert_eq!(chat.counters.slot_reads(), reads);
        running(harness.as_ref()).await;
        chat.release("s");
        until_parked(harness.as_ref(), 1).await;
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        harness.close(&context()).await.unwrap();
    }
}

fn error(error: pi_durable_rs_chord::json::TypeError) -> pi_durable_rs_js::AbortReason {
    pi_durable_rs_js::AbortReason::error(error)
}

mod timing_of_the_park {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn parks_when_the_gated_call_parked_before_its_handle_reached_code_mode() {
        let chat = park_chat(ParkChatOptions::default());
        let parked = deferred::<()>();
        let gate = parked.promise.clone();
        chat.hooks.before_handle.set(move |name: String| {
            let gate = gate.clone();
            async move {
                if name == "gated" {
                    gate.await.unwrap();
                }
            }
        });
        let Started {
            harness,
            submission,
            ..
        } = start(&chat, r#"return await tools.gated({ label: "a" });"#).await;
        until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        parked.resolve(());
        until_parked(harness.as_ref(), 1).await;
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(script_result(harness.as_ref()).await.text, "gated a");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn parks_on_a_call_answered_as_the_park_is_decided_the_wait_ends_at_once_and_the_replay_delivers_it()
     {
        let chat = park_chat(ParkChatOptions::default());
        // Code mode gets the call's result only once its first VM ended: the call ends under the park's feet.
        let counters = chat.counters.clone();
        chat.hooks.before_result.set(move |_| {
            let counters = counters.clone();
            async move { eventually(move || counters.vm_ends() >= 1).await }
        });
        let Started {
            harness,
            submission,
            ..
        } = start(&chat, r#"return await tools.gated({ label: "a" });"#).await;
        eventually(|| chat.counters.vm_ends() == 1).await;
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(script_result(harness.as_ref()).await.text, "gated a");
        assert_eq!(chat.counters.vm_starts(), 2);
        assert_eq!(chat.counters.effects(), json!({ "a": 1 }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn parks_two_scripts_of_one_round_each_on_its_own_calls_and_wakes_only_the_one_whose_call_ended()
     {
        let chat = park_chat(ParkChatOptions::default());
        chat.setup.faux.set_responses(vec![
            faux_assistant_message(
                vec![
                    FauxContentBlock::from(script_call(
                        r#"return await tools.gated({ label: "x" });"#,
                        "s1",
                    )),
                    FauxContentBlock::from(script_call(
                        r#"return await tools.gated({ label: "y" });"#,
                        "s2",
                    )),
                ],
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..FauxAssistantMessageOptions::default()
                },
            )
            .into(),
            done(),
        ]);
        let opened = open_park(&chat, Arc::new(MemoryStorage::new())).await;
        let harness = opened.harness;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        let scripts = || async {
            tasks_of(harness.as_ref(), &TOOL_TASK.definition.name)
                .await
                .into_iter()
                .filter(|task| task.input["kind"] == "model")
                .collect::<Vec<_>>()
        };
        eventually(|| {
            async {
                let found = scripts().await;
                found.len() == 2
                    && found
                        .iter()
                        .all(|task| matches!(task.state, TaskState::Waiting { .. }))
                    && !harness.wake().active
            }
            .boxed()
        })
        .await;
        let found = scripts().await;
        let (s1, s2) = (&found[0], &found[1]);
        let x = child(harness.as_ref(), "gated", "x").await;
        let y = child(harness.as_ref(), "gated", "y").await;
        let waits = |state: &TaskState| match state {
            TaskState::Waiting { on, policy, .. } => {
                (on.clone(), serde_json::to_value(policy).unwrap())
            }
            other => panic!("not waiting: {other:?}"),
        };
        assert_eq!(waits(&s1.state), (vec![x], json!("any")));
        assert_eq!(waits(&s2.state), (vec![y], json!("any")));
        assert_eq!(chat.counters.vm_starts(), 2);
        answer(harness.as_ref(), "y", true).await;
        until_task(harness.as_ref(), s2.id, "terminal").await;
        assert_eq!(status_of(harness.as_ref(), s1.id).await, Some("waiting"));
        assert_eq!(chat.counters.vm_starts(), 3);
        answer(harness.as_ref(), "x", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(chat.counters.vm_starts(), 4);
        harness.close(&context()).await.unwrap();
    }
}

mod scripts_with_several_calls {
    use super::*;

    fn ordered(join: &str) -> String {
        format!(
            r#"const order = []; const calls = ["a", "b"].map((label) => tools.gated({{ label }}).then((value) => {{ order.push(label); return value; }}));
		const result = await Promise.{join}(calls); return {{ result, order }};"#
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn promise_all_answered_b_then_a_a_park_after_b_callbacks_b_then_a_results_a_then_b() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(&chat, &ordered("all")).await;
        let a = child(harness.as_ref(), "gated", "a").await;
        let b = child(harness.as_ref(), "gated", "b").await;
        assert_eq!(until_parked(harness.as_ref(), 2).await, vec![a, b]);
        answer(harness.as_ref(), "b", true).await;
        until_task(harness.as_ref(), b, "terminal").await;
        // Woken, replayed, B delivered: parked again on A alone.
        assert_eq!(until_parked(harness.as_ref(), 1).await, vec![a]);
        let task = script_task(harness.as_ref()).await;
        assert_eq!(journal_ids(harness.as_ref(), task).await, Some(vec![2]));
        assert_eq!(chat.counters.vm_starts(), 2);
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!({ "result": ["gated a", "gated b"], "order": ["b", "a"] })
        );
        assert_eq!(chat.counters.vm_starts(), 3);
        assert_eq!(chat.counters.effects(), json!({ "a": 1, "b": 1 }));
        assert_eq!(
            chat.counters.passes(),
            vec!["a:park", "b:park", "b:allow", "a:allow"]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn promise_race_won_by_b_the_script_ends_a_is_aborted_without_running_and_as_late_answer_is_closed()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(&chat, &ordered("race")).await;
        until_parked(harness.as_ref(), 2).await;
        let a = child(harness.as_ref(), "gated", "a").await;
        answer(harness.as_ref(), "b", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!({ "result": "gated b", "order": ["b"] })
        );
        assert_eq!(outcome(harness.as_ref(), a).await, "aborted");
        assert_eq!(chat.counters.effects(), json!({ "b": 1 }));
        assert_eq!(*chat.counters.withdrawn.lock(), vec!["a"]);
        assert_eq!(
            answer(harness.as_ref(), "a", true).await,
            SignalResult::Closed
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn promise_race_whose_script_goes_on_to_await_the_loser_keeps_it_and_parks_on_it_again() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"const calls = ["a", "b"].map((label) => tools.gated({ label }));
			const first = await Promise.race(calls); return [first, await calls[0]];"#,
        )
        .await;
        let a = child(harness.as_ref(), "gated", "a").await;
        until_parked(harness.as_ref(), 2).await;
        answer(harness.as_ref(), "b", true).await;
        assert_eq!(until_parked(harness.as_ref(), 1).await, vec![a]);
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!(["gated b", "gated a"])
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn promise_all_settled_with_one_denied_both_settle_the_denied_one_never_runs() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"const settled = await Promise.allSettled(["a", "b"].map((label) => tools.gated({ label })));
			return settled.map((s) => s.status === "fulfilled" ? s.value : "rejected: " + s.reason.message);"#,
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        answer(harness.as_ref(), "a", false).await;
        until_parked(harness.as_ref(), 1).await;
        answer(harness.as_ref(), "b", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!(["rejected: Tool call blocked: denied", "gated b"])
        );
        assert_eq!(chat.counters.effects(), json!({ "b": 1 }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn promise_all_whose_first_answer_is_a_denial_the_script_fails_at_once_and_the_other_call_is_aborted()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(&chat, &ordered("all")).await;
        until_parked(harness.as_ref(), 2).await;
        let b = child(harness.as_ref(), "gated", "b").await;
        answer(harness.as_ref(), "a", false).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let result = script_result(harness.as_ref()).await;
        assert!(result.is_error);
        assert!(result.text.contains("denied"), "{}", result.text);
        assert_eq!(outcome(harness.as_ref(), b).await, "aborted");
        assert_eq!(chat.counters.effects(), json!({}));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_callback_that_starts_a_third_gated_call_it_parks_on_the_first_and_the_third() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"const a = tools.gated({ label: "a" });
			const b = tools.gated({ label: "b" }).then(async (value) => [value, await tools.gated({ label: "c" })]);
			return await Promise.all([a, b]);"#,
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        let a = child(harness.as_ref(), "gated", "a").await;
        answer(harness.as_ref(), "b", true).await;
        let c = child(harness.as_ref(), "gated", "c").await;
        assert_eq!(until_parked(harness.as_ref(), 2).await, vec![a, c]);
        answer(harness.as_ref(), "c", true).await;
        assert_eq!(until_parked(harness.as_ref(), 1).await, vec![a]);
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!(["gated a", ["gated b", "gated c"]])
        );
        assert_eq!(chat.counters.vm_starts(), 4);
        harness.close(&context()).await.unwrap();
    }

    /// A nested call that awaits its own gated call keeps the script running; one that parks on it lets it park.
    async fn nested_gated_call(tool: &str) {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &format!(r#"return await tools.{tool}({{ label: "g" }});"#),
        )
        .await;
        let outer = child(harness.as_ref(), tool, "g").await;
        let inner = until_status(harness.as_ref(), "gated", "g", "sleeping").await;
        if tool == "nesting" {
            assert_eq!(status_of(harness.as_ref(), outer).await, Some("running"));
            running(harness.as_ref()).await;
        } else {
            assert_eq!(until_parked(harness.as_ref(), 1).await, vec![outer]);
            assert_eq!(status_of(harness.as_ref(), outer).await, Some("waiting"));
        }
        signal(
            harness.as_ref(),
            inner,
            &ANSWER,
            "ok",
            json!({ "allow": true }),
        )
        .await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            script_result(harness.as_ref()).await.text,
            format!("{tool} gated g")
        );
        assert_eq!(
            chat.counters.vm_starts(),
            if tool == "nesting" { 1 } else { 2 }
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_nested_call_that_awaits_its_own_gated_call_keeps_the_script_running() {
        nested_gated_call("nesting").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_nested_call_that_parks_on_its_own_gated_call_lets_it_park() {
        nested_gated_call("parking").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn parks_on_a_call_that_parks_in_execute_a_sleep_and_a_nested_call_parked_at_its_gates_alike()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"return await Promise.all([tools.parker({ label: "p" }), tools.gated({ label: "a" })]);"#,
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        let parker = child(harness.as_ref(), "parker", "p").await;
        assert_eq!(status_of(harness.as_ref(), parker).await, Some("sleeping"));
        signal(
            harness.as_ref(),
            parker,
            &GO,
            "go",
            json!({ "text": "went" }),
        )
        .await;
        until_parked(harness.as_ref(), 1).await;
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!(["parker went", "gated a"])
        );
        harness.close(&context()).await.unwrap();
    }
}

mod calls_that_ended_while_no_vm_ran {
    use super::*;

    /// Hold every attempt after the first until both calls ended, so both end before the replay; `deliver` answers
    /// them. Returns the open Harness and the script's result.
    async fn both_ended_first<F, Fut>(chat: &ParkChat, deliver: F) -> (Arc<dyn Harness>, Value)
    where
        F: FnOnce(Arc<dyn Harness>, TaskId, TaskId) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let attempts = Arc::new(AtomicUsize::new(0));
        let both = deferred::<()>();
        let gate = both.promise.clone();
        chat.hooks.before_attempt.set(move |()| {
            let attempts = attempts.clone();
            let gate = gate.clone();
            async move {
                if attempts.fetch_add(1, Ordering::SeqCst) + 1 > 1 {
                    gate.await.unwrap();
                }
            }
        });
        let Started {
            harness,
            submission,
            ..
        } = start(
            chat,
            r#"const order = []; const calls = ["a", "b"].map((label) => tools.gated({ label }).then((value) => { order.push(label); return value; }));
			return { first: await Promise.race(calls), all: await Promise.all(calls), order };"#,
        )
        .await;
        until_parked(harness.as_ref(), 2).await;
        let a = child(harness.as_ref(), "gated", "a").await;
        let b = child(harness.as_ref(), "gated", "b").await;
        deliver(harness.clone(), a, b).await;
        until_task(harness.as_ref(), a, "terminal").await;
        until_task(harness.as_ref(), b, "terminal").await;
        both.resolve(());
        assert_eq!(settled(submission.as_ref()).await, "done");
        let result = result_json(harness.as_ref()).await;
        (harness, result)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn are_delivered_in_the_order_they_ended_b_before_a_in_one_batch() {
        let chat = park_chat(ParkChatOptions::default());
        let clock = chat.clock.clone();
        let (harness, result) = both_ended_first(&chat, |harness, a, b| async move {
            signal(harness.as_ref(), b, &ANSWER, "ok", json!({ "allow": true })).await;
            until_task(harness.as_ref(), b, "terminal").await;
            clock.advance(1.0);
            signal(harness.as_ref(), a, &ANSWER, "ok", json!({ "allow": true })).await;
        })
        .await;
        assert_eq!(result["first"], "gated b");
        assert_eq!(result["order"], json!(["b", "a"]));
        assert_eq!(chat.counters.vm_starts(), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn that_ended_at_the_same_time_b_answered_first_are_delivered_in_call_order() {
        let chat = park_chat(ParkChatOptions::default());
        let (harness, result) = both_ended_first(&chat, |harness, a, b| async move {
            // The clock stands still: both end at the same time.
            signal(harness.as_ref(), b, &ANSWER, "ok", json!({ "allow": true })).await;
            until_task(harness.as_ref(), b, "terminal").await;
            signal(harness.as_ref(), a, &ANSWER, "ok", json!({ "allow": true })).await;
        })
        .await;
        assert_eq!(result["first"], "gated a");
        assert_eq!(result["order"], json!(["a", "b"]));
        harness.close(&context()).await.unwrap();
    }
}

mod replay_after_a_wake {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn keeps_the_scripts_clock_randomness_globals_and_store_and_publishes_store_writes_once_on_success()
     {
        let chat = park_chat(ParkChatOptions::default());
        chat.setup
            .faux
            .set_responses(vec![script(r#"store("pre", 7); return 0;"#), done()]);
        let opened = open_park(&chat, Arc::new(MemoryStorage::new())).await;
        let (harness, root) = (opened.harness, opened.root);
        root.submit(input("first"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        chat.setup.faux.set_responses(vec![
            script(
                r#"const t0 = Date.now(); const r0 = Math.random(); store("x", r0);
				// A global's arguments are compared on replay: another clock, seed, or load() would diverge.
				await note({ t0, r0, pre: load("pre") });
				const a = await tools.gated({ label: "a" });
				store("y", a);
				return { same: load("x") === r0, t1: Date.now() > t0 };"#,
            ),
            done(),
        ]);
        let submission = root.submit(input("second"), &context()).await.unwrap();
        until_parked(harness.as_ref(), 1).await;
        let store = snapshot(harness.as_ref(), CODEMODE_STORE_DOC.erased(), root.id()).await;
        assert_eq!(store.unwrap()["values"], json!({ "pre": 7 }));
        chat.clock.advance(5_000.0);
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let last = entries
            .iter()
            .rev()
            .find(|entry| entry.kind == "pi.tool-result")
            .expect("a tool result");
        let message = serde_json::to_string(&last.model.as_ref().unwrap()[0]).unwrap();
        assert!(
            message.contains(r#"{\"same\":true,\"t1\":true}"#),
            "{message}"
        );
        assert_eq!(chat.notes.lock().len(), 1);
        let store = snapshot(harness.as_ref(), CODEMODE_STORE_DOC.erased(), root.id()).await;
        let values = &store.unwrap()["values"];
        assert_eq!(values["pre"], 7);
        assert_eq!(values["y"], "gated a");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ends_with_the_divergence_error_admitting_no_call_when_the_journal_no_longer_matches_the_script()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"await tools.fast({ label: "p" }); await tools.gated({ label: "a" }); return await tools.fast({ label: "q" });"#,
        )
        .await;
        until_parked(harness.as_ref(), 1).await;
        let task = script_task(harness.as_ref()).await;
        harness_commit(harness.as_ref(), move |tx| {
            async move {
                let journal = tx
                    .doc(&CODEMODE_JOURNAL_DOC.erased(), DocArgs::owned(task), None)
                    .await?;
                journal
                    .at("entries")
                    .and_then(|entries| entries.at(0))
                    .and_then(|entry| entry.set("issuedAfter", 5.0))
                    .map_err(error)
            }
            .boxed()
        })
        .await;
        let nested = nested_by_label(harness.as_ref()).await.len();
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let result = script_result(harness.as_ref()).await;
        assert!(result.is_error);
        assert!(
            result.text.contains("took a different path"),
            "{}",
            result.text
        );
        assert_eq!(nested_by_label(harness.as_ref()).await.len(), nested);
        assert_eq!(chat.counters.effects().get("q"), None);
        harness.close(&context()).await.unwrap();
    }

    /// The code mode version or the sandbox changed while the call was parked.
    async fn changed_while_parked(change: &'static str) {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"await tools.gated({ label: "a" }); return await tools.fast({ label: "q" });"#,
        )
        .await;
        until_parked(harness.as_ref(), 1).await;
        let task = script_task(harness.as_ref()).await;
        harness_commit(harness.as_ref(), move |tx| {
            async move {
                let run = tx
                    .doc(&CODEMODE_RUN_DOC.erased(), DocArgs::owned(task), None)
                    .await?;
                let start = run.at("start").map_err(error)?;
                if change == "version" {
                    start.set("version", 1.0).map_err(error)
                } else {
                    start.set("fingerprint", "another sandbox").map_err(error)
                }
            }
            .boxed()
        })
        .await;
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let result = script_result(harness.as_ref()).await;
        assert!(result.is_error);
        assert!(result.text.contains("cannot resume"), "{}", result.text);
        assert_eq!(
            chat.counters.vm_starts(),
            if change == "version" { 1 } else { 2 }
        );
        assert_eq!(chat.counters.effects().get("q"), None);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ends_without_a_vm_when_the_code_mode_version_changed_while_it_was_parked() {
        changed_while_parked("version").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ends_with_a_vm_when_the_sandbox_changed_while_it_was_parked() {
        changed_while_parked("fingerprint").await;
    }
}

mod stock_calls_the_model_makes_gated_directly {
    use super::*;

    fn round(labels: &[&str]) -> pi_durable_rs_ai::providers::faux::FauxResponseStep {
        faux_assistant_message(
            labels
                .iter()
                .enumerate()
                .map(|(index, label)| {
                    let mut args = serde_json::Map::new();
                    args.insert("label".to_owned(), json!(label));
                    FauxContentBlock::from(faux_tool_call(
                        "gated",
                        args,
                        pi_durable_rs_ai::providers::faux::FauxToolCallOptions {
                            id: Some(format!("t{index}")),
                        },
                    ))
                })
                .collect::<Vec<_>>(),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::ToolUse),
                ..FauxAssistantMessageOptions::default()
            },
        )
        .into()
    }

    /// The gated call `label` once its gate parked it, and the Session inactive.
    async fn parked(chat: &ParkChat, harness: &dyn Harness, label: &str) -> TaskId {
        eventually(|| {
            async move {
                let Some(id) = chat.counters.gated(label) else {
                    return false;
                };
                status_of(harness, id).await == Some("sleeping") && !harness.wake().active
            }
            .boxed()
        })
        .await;
        chat.counters.gated(label).unwrap()
    }

    /// A round of two gated calls holds no invocation while they wait, answered B then A.
    async fn round_of_two(mode: ToolExecutionMode) {
        let chat = park_chat(ParkChatOptions::default());
        chat.setup.settings.lock().tool_execution = Some(mode);
        chat.setup
            .faux
            .set_responses(vec![round(&["a", "b"]), done()]);
        let opened = open_park(&chat, Arc::new(MemoryStorage::new())).await;
        let (harness, root) = (opened.harness, opened.root);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let a = parked(&chat, harness.as_ref(), "a").await;
        if mode == ToolExecutionMode::Parallel {
            let b = parked(&chat, harness.as_ref(), "b").await;
            signal(harness.as_ref(), b, &ANSWER, "ok", json!({ "allow": true })).await;
            until_task(harness.as_ref(), b, "terminal").await;
            eventually(|| !harness.wake().active).await;
        } else {
            assert_eq!(chat.counters.gated("b"), None);
        }
        // The run stays busy while its process may go.
        assert!(live(harness.as_ref()).await.get("run").is_some());
        signal(harness.as_ref(), a, &ANSWER, "ok", json!({ "allow": true })).await;
        if mode == ToolExecutionMode::Sequential {
            let b = parked(&chat, harness.as_ref(), "b").await;
            signal(harness.as_ref(), b, &ANSWER, "ok", json!({ "allow": true })).await;
        }
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(chat.counters.effects(), json!({ "a": 1, "b": 1 }));
        assert_eq!(chat.counters.vm_starts(), 0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_parallel_round_of_two_gated_calls_holds_no_invocation_while_they_wait_answered_b_then_a()
     {
        round_of_two(ToolExecutionMode::Parallel).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_sequential_round_of_two_gated_calls_holds_no_invocation_while_they_wait_answered_b_then_a()
     {
        round_of_two(ToolExecutionMode::Sequential).await;
    }
}

/// Memory storage that holds the `count`th commit changing a code mode journal until released.
fn journal_hold(count: usize) -> (Arc<ControlledStorage>, crate::session_support::Gate) {
    let storage = Arc::new(ControlledStorage::new());
    let mut kinds: HashMap<DocumentId, String> = HashMap::new();
    let mut journal_commits = 0;
    let gate = storage.hold_commit_when(Box::new(move |batches| {
        for writes in batches {
            for write in writes {
                if let StorageWrite::DocumentCreate { record, .. } = write {
                    kinds.insert(record.id, record.kind.clone());
                }
            }
        }
        let journal = batches.iter().any(|writes| {
            writes.iter().any(|write| {
                matches!(write, StorageWrite::DocumentChange { id, .. }
                    if kinds.get(id).map(String::as_str) == Some(CODEMODE_JOURNAL_DOC.definition.kind.as_str()))
            })
        });
        if journal {
            journal_commits += 1;
        }
        journal && journal_commits == count
    }));
    (storage, gate)
}

mod parking_and_the_journal {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn waits_for_the_count_of_a_results_drain_to_be_recorded_before_it_parks() {
        let chat = park_chat(ParkChatOptions::default());
        // Journal commits: the first run's count, the slow call's result, then the count after it (held). The status
        // watch is armed already: it was while the slow call ran.
        let (storage, gate) = journal_hold(3);
        chat.setup.faux.set_responses(vec![
            script(
                r#"const a = tools.gated({ label: "a" }); await tools.slow({ label: "p" }); return await a;"#,
            ),
            done(),
        ]);
        let opened = open_park(&chat, storage.clone()).await;
        let (harness, root) = (opened.harness, opened.root);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        chat.release("p");
        gate.entered().await;
        // The gated call is parked and the VM idle, the count's commit held (every Session read waits behind it): the
        // VM keeps running until the count is recorded.
        flush_turns(20).await;
        assert_eq!(chat.counters.vm_ends(), 0);
        gate.release();
        until_parked(harness.as_ref(), 1).await;
        // Parked with every count recorded: a replay checks it.
        let task = script_task(harness.as_ref()).await;
        let journal = snapshot(harness.as_ref(), CODEMODE_JOURNAL_DOC.erased(), task)
            .await
            .unwrap();
        let counts: Vec<Value> = journal["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["issuedAfter"].clone())
            .collect();
        assert_eq!(counts, vec![json!(2)]);
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        harness.close(&context()).await.unwrap();
    }
}

mod the_park_decided_at_one_point {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_global_the_script_starts_while_the_status_watch_is_acquired_keeps_it_running_and_runs_once()
     {
        let chat = park_chat(ParkChatOptions::default());
        let acquired = deferred::<()>();
        let release = deferred::<()>();
        {
            let (acquired, release) = (acquired.clone(), release.promise.clone());
            chat.hooks.after_watch.set(move |()| {
                let (acquired, release) = (acquired.clone(), release.clone());
                async move {
                    acquired.resolve(());
                    release.await.unwrap();
                }
            });
        }
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"const a = tools.gated({ label: "a" }); await tools.slow({ label: "b" }); return [await hold(), await a];"#,
        )
        .await;
        acquired.promise.clone().await.unwrap();
        // While the watch is on its way: B ends, the script goes on and starts the global, which acts and waits.
        chat.release("b");
        eventually(|| chat.counters.holds() == 1).await;
        until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        release.resolve(());
        flush_turns(10).await;
        running(harness.as_ref()).await;
        answer(harness.as_ref(), "a", true).await;
        chat.unhold("held");
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            script_result(harness.as_ref()).await.text,
            r#"["held","gated a"]"#
        );
        assert_eq!(chat.counters.holds(), 1);
        assert_eq!(chat.counters.vm_starts(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_sandbox_closed_after_the_call_parked_before_code_mode_saw_it_no_park_the_next_process_resumes_the_script()
     {
        let chat = park_chat(ParkChatOptions::default());
        let storage = Arc::new(ControlledStorage::new());
        // After the gated call's park commit, before code mode sees it: closing finishes the run at once, as a host's
        // shutdown does.
        let sandbox = chat.sandbox.clone();
        on_gated_park(&storage, move || {
            // Polled once here, which aborts the runs; what is left of the close runs later.
            let mut close = Box::pin(async move { sandbox.close().await });
            if (&mut close).now_or_never().is_none() {
                tokio::spawn(close);
            }
        });
        // The closed run's result reaches code mode only after the gated call's park has: the park check sees the run
        // finished, and must not park.
        let later = deferred::<()>();
        let gate = later.promise.clone();
        chat.hooks.before_run_result.set(move |()| {
            let gate = gate.clone();
            async move { gate.await.unwrap() }
        });
        chat.setup.faux.set_responses(vec![
            script(r#"return await tools.gated({ label: "a" });"#),
            done(),
        ]);
        let first = open_park(&chat, storage.clone()).await;
        let submission = first.root.submit(input("go"), &context()).await.unwrap();
        eventually(|| chat.counters.vm_ends() == 1).await;
        until_status(first.harness.as_ref(), "gated", "a", "sleeping").await;
        flush_turns(10).await;
        later.resolve(());
        flush_turns(10).await;
        // The run ended without the call deciding anything: it stays running until the Harness closes.
        let task = script_task(first.harness.as_ref()).await;
        assert_eq!(
            status_of(first.harness.as_ref(), task).await,
            Some("running")
        );
        first.harness.close(&context()).await.unwrap();

        let next = park_chat(ParkChatOptions::default());
        next.setup.faux.set_responses(vec![done()]);
        storage.reopen();
        let second = open_park(&next, storage.clone()).await;
        until_parked(second.harness.as_ref(), 1).await;
        answer(second.harness.as_ref(), "a", true).await;
        let reacquired = second
            .harness
            .submission(submission.id(), &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled(reacquired.as_ref()).await, "done");
        assert_eq!(script_result(second.harness.as_ref()).await.text, "gated a");
        second.harness.close(&context()).await.unwrap();
    }
}

/// Until the code mode call is parked, whatever else runs (a gate asked again keeps the Session active).
async fn until_waiting(harness: &dyn Harness) -> Vec<TaskId> {
    let found: Mutex<Option<Vec<TaskId>>> = Mutex::new(None);
    eventually(|| {
        let found = &found;
        async move {
            let parked = parked_call(harness).await;
            let holds = parked.is_some();
            *found.lock() = parked;
            holds
        }
        .boxed()
    })
    .await;
    found.into_inner().unwrap()
}

mod a_gate_asked_again_counts_as_parked_by_its_slot {
    use super::*;

    /// A second gate on `gated`: after the first answer it waits for `hold`, then sleeps on `second` until answered.
    fn second_gate(
        chat: &ParkChat,
    ) -> (crate::task_support::Deferred, crate::task_support::Deferred) {
        let entered = deferred::<()>();
        let hold = deferred::<()>();
        let (on_entered, held) = (entered.clone(), hold.promise.clone());
        add_hooks(
            &chat.setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(move |call, api, hook_context| {
                    let (entered, held) = (on_entered.clone(), held.clone());
                    async move {
                        if call.call.name != "gated"
                            || api
                                .read_signal(&ANSWER, "ok", &hook_context)
                                .await?
                                .is_none()
                        {
                            return Ok(None);
                        }
                        if api
                            .read_signal(&ANSWER, "second", &hook_context)
                            .await?
                            .is_some()
                        {
                            return Ok(None);
                        }
                        entered.resolve(());
                        held.await?;
                        Ok(Some(BeforeToolDecision {
                            sleep: Some(GateSleep {
                                until: None,
                                signals: Some(vec![ANSWER.key("second").unwrap()]),
                            }),
                            ..BeforeToolDecision::default()
                        }))
                    }
                    .boxed()
                })),
                after_tool: None,
            },
            None,
        );
        (entered, hold)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn parks_while_an_answered_calls_gates_run_again_and_stays_parked_when_a_second_gate_sleeps()
     {
        let chat = park_chat(ParkChatOptions::default());
        let (entered, hold) = second_gate(&chat);
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"return await Promise.all([tools.gated({ label: "a" }), tools.slow({ label: "b" })]);"#,
        )
        .await;
        let a = until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        answer(harness.as_ref(), "a", true).await;
        entered.promise.clone().await.unwrap();
        // A's gates run again (its task runs, its slot still `sleeping`); B ends: the script waits on A alone.
        chat.release("b");
        assert_eq!(until_waiting(harness.as_ref()).await, vec![a]);
        assert_eq!(
            nested_tools(harness.as_ref()).await[0]["status"],
            "sleeping"
        );
        hold.resolve(());
        eventually(|| {
            async {
                status_of(harness.as_ref(), a).await == Some("sleeping") && !harness.wake().active
            }
            .boxed()
        })
        .await;
        assert_eq!(parked_call(harness.as_ref()).await, Some(vec![a]));
        assert_eq!(chat.counters.vm_ends(), chat.counters.vm_starts());
        signal(
            harness.as_ref(),
            a,
            &ANSWER,
            "second",
            json!({ "allow": true }),
        )
        .await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!(["gated a", "slow b"])
        );
        harness.close(&context()).await.unwrap();
    }

    /// A `before_gate` hook that, once `blocking` is set, signals `asked` and waits for `hold` once.
    fn blocking_gate(
        chat: &ParkChat,
    ) -> (
        Arc<AtomicBool>,
        crate::task_support::Deferred,
        crate::task_support::Deferred,
    ) {
        let blocking = Arc::new(AtomicBool::new(false));
        let asked = deferred::<()>();
        let hold = deferred::<()>();
        let (flag, on_asked, held) = (blocking.clone(), asked.clone(), hold.promise.clone());
        chat.hooks.before_gate.set(move |_label: String| {
            let (flag, asked, held) = (flag.clone(), on_asked.clone(), held.clone());
            async move {
                if !flag.swap(false, Ordering::SeqCst) {
                    return;
                }
                asked.resolve(());
                held.await.unwrap();
            }
        });
        (blocking, asked, hold)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn parks_while_a_registry_publication_asks_a_parked_calls_gates_again() {
        let chat = park_chat(ParkChatOptions::default());
        let (blocking, asked, hold) = blocking_gate(&chat);
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"return await Promise.all([tools.gated({ label: "a" }), tools.slow({ label: "b" })]);"#,
        )
        .await;
        let a = until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        blocking.store(true, Ordering::SeqCst);
        add_tool(&chat.setup.registry, tool("unrelated", None), None);
        asked.promise.clone().await.unwrap();
        chat.release("b");
        assert_eq!(until_waiting(harness.as_ref()).await, vec![a]);
        hold.resolve(());
        eventually(|| {
            chat.counters
                .passes()
                .iter()
                .filter(|pass| *pass == "a:park")
                .count()
                == 2
        })
        .await;
        eventually(|| !harness.wake().active).await;
        assert_eq!(parked_call(harness.as_ref()).await, Some(vec![a]));
        answer(harness.as_ref(), "a", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn starts_no_vm_while_open_asks_a_parked_calls_gates_again() {
        let chat = park_chat(ParkChatOptions::default());
        let storage = Arc::new(ControlledStorage::new());
        let (blocking, asked, hold) = blocking_gate(&chat);
        chat.setup.faux.set_responses(vec![
            script(r#"return await tools.gated({ label: "a" });"#),
            done(),
        ]);
        let first = open_park(&chat, storage.clone()).await;
        let submission = first.root.submit(input("go"), &context()).await.unwrap();
        until_parked(first.harness.as_ref(), 1).await;
        first.harness.close(&context()).await.unwrap();
        blocking.store(true, Ordering::SeqCst);
        storage.reopen();
        let second = open_park(&chat, storage.clone()).await;
        asked.promise.clone().await.unwrap();
        assert!(second.harness.wake().active);
        assert!(parked_call(second.harness.as_ref()).await.is_some());
        hold.resolve(());
        eventually(|| chat.counters.passes().len() == 2 && !second.harness.wake().active).await;
        assert_eq!(chat.counters.vm_starts(), 1);
        answer(second.harness.as_ref(), "a", true).await;
        let reacquired = second
            .harness
            .submission(submission.id(), &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled(reacquired.as_ref()).await, "done");
        assert_eq!(chat.counters.vm_starts(), 2);
        second.harness.close(&context()).await.unwrap();
    }
}

mod a_call_seen_parked_that_runs_again {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn keeps_the_script_running_when_another_call_parks_every_call_is_read_again_before_the_park()
     {
        let chat = park_chat(ParkChatOptions::default());
        let b_gate = deferred::<()>();
        let a_body = deferred::<()>();
        {
            let gate = b_gate.promise.clone();
            chat.hooks.before_gate.set(move |label: String| {
                let gate = gate.clone();
                async move {
                    if label == "b" {
                        gate.await.unwrap();
                    }
                }
            });
            let body = a_body.promise.clone();
            chat.hooks.gated_body.set(move |label: String| {
                let body = body.clone();
                async move {
                    if label == "a" {
                        body.await.unwrap();
                    }
                }
            });
        }
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"return await Promise.all([tools.gated({ label: "a" }), tools.gated({ label: "b" })]);"#,
        )
        .await;
        let a = until_status(harness.as_ref(), "gated", "a", "sleeping").await;
        // A was seen parked (B's gate still runs). A is answered and runs its body; then B parks.
        eventually(|| chat.counters.slot_reads() > 0).await;
        answer(harness.as_ref(), "a", true).await;
        eventually(|| {
            async {
                slot_statuses(harness.as_ref())
                    .await
                    .get(&a)
                    .map(String::as_str)
                    == Some("running")
            }
            .boxed()
        })
        .await;
        b_gate.resolve(());
        until_status(harness.as_ref(), "gated", "b", "sleeping").await;
        flush_turns(10).await;
        assert_eq!(parked_call(harness.as_ref()).await, None);
        assert_eq!(chat.counters.vm_ends(), 0);
        a_body.resolve(());
        until_parked(harness.as_ref(), 1).await;
        answer(harness.as_ref(), "b", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(chat.counters.vm_starts(), 2);
        harness.close(&context()).await.unwrap();
    }
}

mod slots_that_move {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn finds_a_calls_slot_after_a_removal_before_it_moved_it_within_one_run_of_the_script() {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            // Slots: nesting p (it runs, waiting on its own gated call), that call, then gated q. P's end removes its
            // call's slot, so q moves up while the script runs; it then waits on q alone.
            r#"const p = tools.nesting({ label: "p" }); await hold(); const q = tools.gated({ label: "q" }); return [await p, await q];"#,
        )
        .await;
        let inner = until_status(harness.as_ref(), "gated", "p", "sleeping").await;
        chat.unhold("held");
        let q = until_status(harness.as_ref(), "gated", "q", "sleeping").await;
        running(harness.as_ref()).await;
        signal(
            harness.as_ref(),
            inner,
            &ANSWER,
            "ok",
            json!({ "allow": true }),
        )
        .await;
        assert_eq!(until_parked(harness.as_ref(), 1).await, vec![q]);
        assert_eq!(chat.counters.vm_starts(), 1);
        let names: Vec<Value> = nested_tools(harness.as_ref())
            .await
            .iter()
            .map(|slot| slot["name"].clone())
            .collect();
        assert_eq!(names, vec![json!("nesting"), json!("gated")]);
        answer(harness.as_ref(), "q", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!(["nesting gated p", "gated q"])
        );
        harness.close(&context()).await.unwrap();
    }
}

mod costs_and_the_reattached_batch {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_which_held_calls_ended_at_one_point_calls_that_end_while_the_keys_are_read_are_one_batch()
     {
        let chat = park_chat(ParkChatOptions::default());
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            r#"const a = tools.gated({ label: "a" }), b = tools.gated({ label: "b" }), x = tools.gated({ label: "x" });
			const win = Promise.race([a, b]); await x; return await win;"#,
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
                    if key.as_deref() != Some("c3") {
                        return;
                    }
                    if let Some(hooks) = hooks.upgrade() {
                        hooks.after_snapshot.clear();
                    }
                    // After the keys were read, before which of them ended is: A ends, then B.
                    clock.advance(1.0);
                    answer(harness.as_ref(), "a", true).await;
                    until_task(harness.as_ref(), a, "terminal").await;
                    clock.advance(1.0);
                    answer(harness.as_ref(), "b", true).await;
                    until_task(harness.as_ref(), b, "terminal").await;
                }
            });
        }
        answer(harness.as_ref(), "x", true).await;
        assert_eq!(settled(submission.as_ref()).await, "done");
        let ended = |id| {
            let harness = harness.clone();
            async move {
                harness
                    .get_task(id, &context())
                    .await
                    .unwrap()
                    .unwrap()
                    .ended_at
                    .unwrap()
            }
        };
        assert!(ended(a).await < ended(b).await);
        // X, A and B ended before the one read: A is delivered before B and wins.
        assert_eq!(script_result(harness.as_ref()).await.text, "gated a");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_each_of_32_calls_parking_one_after_another_about_once_not_the_parked_ones_again_on_every_park()
     {
        let chat = park_chat(ParkChatOptions::default());
        let n = 32;
        let opens: Vec<crate::task_support::Deferred> = (0..n).map(|_| deferred()).collect();
        // A gate on `fast` that parks each call once the test lets it, one after another.
        let gates: Vec<_> = opens.iter().map(|open| open.promise.clone()).collect();
        add_hooks(
            &chat.setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(move |call, _api, _context| {
                    let gate = (call.call.name == "fast").then(|| {
                        let label = call.call.arguments.to_value()["label"]
                            .as_str()
                            .unwrap()
                            .parse::<usize>()
                            .unwrap();
                        gates[label].clone()
                    });
                    async move {
                        let Some(gate) = gate else {
                            return Ok(None);
                        };
                        gate.await?;
                        Ok(Some(BeforeToolDecision {
                            sleep: Some(GateSleep {
                                until: None,
                                signals: Some(vec![ANSWER.key("ok").unwrap()]),
                            }),
                            ..BeforeToolDecision::default()
                        }))
                    }
                    .boxed()
                })),
                after_tool: None,
            },
            None,
        );
        let Started { harness, root, .. } = start(
            &chat,
            &format!(
                "return (await Promise.all(Array.from({{ length: {n} }}, (_, i) => tools.fast({{ label: String(i) }})))).length;"
            ),
        )
        .await;
        eventually(|| async { nested_tools(harness.as_ref()).await.len() == n }.boxed()).await;
        for (index, open) in opens.iter().enumerate() {
            open.resolve(());
            eventually(|| async { sleeping(harness.as_ref()).await == index + 1 }.boxed()).await;
            flush_turns(3).await;
        }
        until_parked(harness.as_ref(), n).await;
        // Each call read until seen parked, each check stopping at the first not parked, and one last read of all.
        assert!(
            chat.counters.slot_reads() <= 3 * n,
            "{}",
            chat.counters.slot_reads()
        );
        root.abort(&context(), None).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reattaches_32_calls_that_ended_while_no_vm_ran_with_one_key_read_each_in_one_batch_in_call_order()
     {
        let chat = park_chat(ParkChatOptions::default());
        let n = 32;
        let release = deferred::<()>();
        {
            let counters = chat.counters.clone();
            let gate = release.promise.clone();
            chat.hooks.before_attempt.set(move |()| {
                let (counters, gate) = (counters.clone(), gate.clone());
                async move {
                    if counters.attempts() == 2 {
                        gate.await.unwrap();
                    }
                }
            });
        }
        let Started {
            harness,
            submission,
            ..
        } = start(
            &chat,
            &format!(
                "const order = []; await Promise.all(Array.from({{ length: {n} }}, (_, i) => tools.gated({{ label: String(i) }}).then(() => order.push(i)))); return order;"
            ),
        )
        .await;
        let ids = until_parked(harness.as_ref(), n).await;
        // They all end at the same time, last first: ties go by call order.
        for id in ids.iter().rev() {
            signal(
                harness.as_ref(),
                *id,
                &ANSWER,
                "ok",
                json!({ "allow": true }),
            )
            .await;
        }
        for id in &ids {
            until_task(harness.as_ref(), *id, "terminal").await;
        }
        let keys = Arc::new(AtomicUsize::new(0));
        {
            let keys = keys.clone();
            chat.hooks.after_snapshot.set(move |key: Option<String>| {
                if key.is_some_and(|key| key.starts_with('c')) {
                    keys.fetch_add(1, Ordering::SeqCst);
                }
                async {}
            });
        }
        release.resolve(());
        assert_eq!(settled(submission.as_ref()).await, "done");
        assert_eq!(
            result_json(harness.as_ref()).await,
            json!((0..n).collect::<Vec<_>>())
        );
        assert_eq!(keys.load(Ordering::SeqCst), n);
        assert_eq!(chat.counters.vm_starts(), 2);
        harness.close(&context()).await.unwrap();
    }
}
