//! Port of packages/durable/test/harness-hook-tasks.test.ts at upstream 0b251093e.
//!
//! Hooks that start tasks (spec suspendable §6): `afterTools` tasks that end the run or answer it with a steer, and
//! `onYield` tasks that decide whether an answer stands while the run's inputs stay open.
//!
//! Deviations from upstream:
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).
//! - A plan's result, the `LiveDoc`, settled submissions and report infos are JSON; `run.yield.answer` is compared with
//!   the entry ID as JSON.
//! - The `afterTools` handler of `setupWith()` returns `{ tasks }`, as `HookTasks` has no `kind`; the `onYield` one
//!   returns `{ kind: "tasks", tasks }`.
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle; `tx as Transaction` downcasts the
//!   transaction.
//! - `Go` is a function `go()` that defines the same signal token at each use.
//! - The record cut off in `yield` is written as a `running` state with upstream's checkpoint and `restarts: 5`, as
//!   upstream's spread does.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::StopReason;
use pi_durable::harness::define::{define_extension, define_tool, hook, hook_task};
use pi_durable::harness::generation::GENERATION_TASK;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::{LIVE_DOC, settle_scheduler_outcome};
use pi_durable::harness::types::{
    AnyTask, Extension, GenerationHooks, Harness, HookTasks, SubmissionDraft, ToolExecutionResult,
    ToolRegistration, ToolReturn, YieldHookResult,
};
use pi_durable::session::transaction::Transaction;
use pi_durable::signals::{SignalDefinition, SignalToken, define_signal};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    DocArgs, NextTaskState, PhaseHandler, Session, Storage, StorageWrite, Task, TaskDefinition,
    TaskId, TaskOutcome, TaskState,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, text_of, wait_for,
};
use crate::session_support::context;
use crate::task_support::{Deferred, aborted, completed, deferred};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-hook-tasks-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

async fn sqlite(path: &std::path::Path) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .expect("the storage opens"),
    )
}

fn call() -> FauxResponseStep {
    faux_assistant_message(
        faux_tool_call(
            "noop",
            Default::default(),
            FauxToolCallOptions {
                id: Some("c1".to_owned()),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    )
    .into()
}

fn text(text: &str) -> FauxResponseStep {
    faux_assistant_message(faux_text(text), FauxAssistantMessageOptions::default()).into()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

fn noop() -> ToolRegistration {
    define_tool(ToolRegistration {
        name: "noop".to_owned(),
        description: "noop".to_owned(),
        parameters: obj(Vec::<(String, Property)>::new()).into_value(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(|_, _, _| {
            async { Ok(ToolReturn::Result(ToolExecutionResult::default())) }.boxed()
        }),
        cancel: None,
    })
}

/// `{ status: "terminal", outcome: { status: "aborted" } }`.
fn aborted_outcome() -> NextTaskState<JsonValue, JsonValue> {
    NextTaskState::Terminal {
        outcome: TaskOutcome::Aborted {
            reason: None,
            result: None,
        },
    }
}

/// What a hook task completes with, and an optional steer it submits in its terminal commit.
#[derive(Clone, Default)]
struct Plan {
    result: JsonValue,
    steer: Option<String>,
    gate: Option<Deferred>,
}

/// What the deciders saw, and how often the hook asked.
#[derive(Default)]
struct Seen {
    yields: Mutex<Vec<Option<JsonValue>>>,
    asked: AtomicUsize,
}

/// A task that waits for its plan's gate, submits its steer, and completes with its plan's result.
fn decider_task(plan: Plan, seen: Arc<Seen>) -> JsonTask {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert(
        "decide".to_owned(),
        Arc::new(move |_task, runtime, ctx| {
            let (plan, seen) = (plan.clone(), seen.clone());
            async move {
                if let Some(gate) = &plan.gate {
                    tokio::select! {
                        settled = gate.promise.clone() => settled?,
                        rejected = aborted::<()>(runtime.signal()) => rejected?,
                    }
                }
                // The answer a yield task decides about is in `run.yield`.
                let live = runtime
                    .snapshot(
                        &LIVE_DOC.erased(),
                        DocArgs::owned(runtime.conversation_id()),
                        &ctx,
                    )
                    .await?
                    .map(|live| live.to_value());
                seen.yields
                    .lock()
                    .push(live.and_then(|live| live.pointer("/run/yield/answer").cloned()));
                let handle = runtime
                    .conversation(runtime.conversation_id(), &ctx)
                    .await?
                    .expect("the task's conversation");
                let Plan { result, steer, .. } = plan;
                runtime
                    .commit(
                        Box::new(move |tx, _current| {
                            async move {
                                if let Some(steer) = steer {
                                    let draft = serde_json::from_value(json!({
                                        "type": "input",
                                        "content": steer,
                                        "whenBusy": "steer",
                                    }))
                                    .expect("a steer draft");
                                    handle.admit(tx, draft).await?;
                                }
                                Ok(Some(completed(result)))
                            }
                            .boxed()
                        }),
                        &ctx,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    );
    define_task(TaskDefinition {
        name: "test.decider".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "decide" }))),
        phases,
        abort: Arc::new(|_task, runtime, ctx| {
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| async { Ok(Some(aborted_outcome())) }.boxed()),
                        &ctx,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

#[derive(Clone, Copy)]
enum HookName {
    AfterTools,
    OnYield,
}

fn setup_with(hook_name: HookName, plan: Plan) -> (ChatSetup, Arc<Seen>) {
    let setup = chat_setup(RegisterFauxProviderOptions::default());
    let seen = Arc::new(Seen::default());
    let decider = decider_task(plan, seen.clone());
    // Only the first ask starts a task.
    let tasks = {
        let (seen, decider) = (seen.clone(), decider.clone());
        move || {
            (seen.asked.fetch_add(1, Ordering::SeqCst) == 0)
                .then(|| vec![hook_task(decider.clone(), JsonValue::Null).unwrap()])
        }
    };
    let hooks = match hook_name {
        HookName::AfterTools => GenerationHooks {
            after_tools: Some(Arc::new(move |_answer, _results, _api, _ctx| {
                let tasks = tasks().map(|tasks| HookTasks { tasks });
                async move { Ok(tasks) }.boxed()
            })),
            ..GenerationHooks::default()
        },
        HookName::OnYield => GenerationHooks {
            on_yield: Some(Arc::new(move |_answer, _api, _ctx| {
                let tasks = tasks().map(|tasks| YieldHookResult::Tasks { tasks });
                async move { Ok(tasks) }.boxed()
            })),
            ..GenerationHooks::default()
        },
    };
    let mut extension = Extension::new("deciders");
    extension.tools = Some(vec![noop()]);
    extension.tasks = Some(vec![AnyTask::new(decider)]);
    extension.hooks = Some(vec![hook(&GENERATION_TASK, hooks)]);
    setup
        .registry
        .install(Arc::new(define_extension(extension)))
        .unwrap();
    (setup, seen)
}

async fn open(setup: &ChatSetup) -> OpenedChat {
    let opened = open_chat(
        Arc::new(MemoryStorage::new()),
        setup,
        OpenChatOptions::default(),
    )
    .await
    .unwrap();
    opened.harness.resume().unwrap();
    opened
}

async fn texts(opened: &OpenedChat) -> Vec<String> {
    all_entries(opened.root.as_ref(), None)
        .await
        .unwrap()
        .iter()
        .filter_map(|entry| text_of(entry.model.as_ref().and_then(|model| model.first())))
        .collect()
}

async fn live(harness: &dyn Harness, opened: &OpenedChat) -> Option<JsonValue> {
    harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(opened.root.id()),
            &context(),
        )
        .await
        .unwrap()
        .map(|live| live.to_value())
}

async fn has_yield(opened: &OpenedChat) -> bool {
    live(opened.harness.as_ref(), opened)
        .await
        .and_then(|live| live.pointer("/run/yield").cloned())
        .is_some()
}

/// A settled submission's answer when it is a `done` input, as JSON.
fn answer_of(settled: &JsonValue) -> Option<JsonValue> {
    (settled["status"] == "done" && settled["type"] == "input")
        .then(|| settled.get("answer").cloned())
        .flatten()
}

async fn submit_and_wait(opened: &OpenedChat, content: &str) -> JsonValue {
    let settled = opened
        .root
        .submit(input(content), &context())
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
    serde_json::to_value(settled).unwrap()
}

mod aftertools_tasks {
    use super::*;

    #[tokio::test]
    async fn end_the_run_with_terminate_true_as_a_round_whose_calls_all_asked_to_terminate() {
        let (setup, _) = setup_with(
            HookName::AfterTools,
            Plan {
                result: json!({ "terminate": true }),
                ..Plan::default()
            },
        );
        setup.faux.set_responses(vec![call()]);
        let opened = open(&setup).await;
        let settled = submit_and_wait(&opened, "go").await;
        assert_eq!(settled["status"], "done");
        // Answered with the tool-calling answer; no further request.
        let answer = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .into_iter()
            .find(|entry| entry.kind == "pi.assistant")
            .map(|entry| json!(entry.id));
        assert_eq!(answer_of(&settled), answer);
        assert_eq!(setup.faux.state.lock().call_count, 1);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answer_the_run_with_a_steer_the_next_request_sees() {
        let (setup, _) = setup_with(
            HookName::AfterTools,
            Plan {
                result: JsonValue::Null,
                steer: Some("also check the tests".to_owned()),
                ..Plan::default()
            },
        );
        setup.faux.set_responses(vec![call(), text("checked")]);
        let opened = open(&setup).await;
        assert_eq!(submit_and_wait(&opened, "go").await["status"], "done");
        assert_eq!(
            texts(&opened).await,
            ["go", "also check the tests", "checked"]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn report_a_result_that_is_no_aftertoolsdecision_and_go_on() {
        let (setup, _) = setup_with(
            HookName::AfterTools,
            Plan {
                result: json!({ "continue": "x" }),
                ..Plan::default()
            },
        );
        setup.faux.set_responses(vec![call(), text("done")]);
        let opened = open(&setup).await;
        assert_eq!(submit_and_wait(&opened, "go").await["status"], "done");
        let infos: Vec<JsonValue> = setup
            .infos
            .lock()
            .iter()
            .map(|info| serde_json::to_value(info).unwrap())
            .collect();
        assert!(
            infos
                .iter()
                .any(|info| info["kind"] == "extension_error" && info["extension"] == "deciders"),
            "no extension_error of deciders in {infos:?}"
        );
        assert_eq!(setup.faux.state.lock().call_count, 2);
        opened.harness.close(&context()).await.unwrap();
    }
}

mod onyield_tasks {
    use super::*;

    #[tokio::test]
    async fn keep_the_inputs_open_while_they_decide_and_continue_the_run_with_continue() {
        let gate = deferred();
        let (setup, seen) = setup_with(
            HookName::OnYield,
            Plan {
                result: json!({ "continue": "review: add a test" }),
                gate: Some(gate.clone()),
                ..Plan::default()
            },
        );
        setup
            .faux
            .set_responses(vec![text("first"), text("second")]);
        let opened = open(&setup).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        wait_for(|| has_yield(&opened).boxed(), None).await;
        // The answer is appended, the input not yet answered.
        assert_eq!(
            serde_json::to_value(submission.status(&context()).await.unwrap()).unwrap()["status"],
            "placed"
        );
        gate.resolve(());
        let settled = serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap();
        assert_eq!(
            texts(&opened).await,
            ["go", "first", "review: add a test", "second"]
        );
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let second = entries.last().unwrap().id;
        assert_eq!(answer_of(&settled), Some(json!(second)));
        let first = entries
            .iter()
            .find(|entry| {
                text_of(entry.model.as_ref().and_then(|model| model.first())).as_deref()
                    == Some("first")
            })
            .unwrap()
            .id;
        assert_eq!(*seen.yields.lock(), [Some(json!(first))]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ignore_a_continuation_that_holds_no_valid_user_input() {
        for input in [
            json!(5),
            json!([]),
            json!([{ "type": "text" }]),
            json!([{ "type": "image", "data": "x" }]),
        ] {
            let (setup, _) = setup_with(
                HookName::OnYield,
                Plan {
                    result: json!({ "continue": input }),
                    ..Plan::default()
                },
            );
            setup.faux.set_responses(vec![text("first")]);
            let opened = open(&setup).await;
            assert_eq!(submit_and_wait(&opened, "go").await["status"], "done");
            assert_eq!(texts(&opened).await, ["go", "first"]);
            opened.harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn let_an_answer_that_stands_run_its_afterrun_tasks_next_without_run_yield() {
        let (setup, _) = setup_with(
            HookName::OnYield,
            Plan {
                result: JsonValue::Null,
                ..Plan::default()
            },
        );
        let asked: Arc<Mutex<Vec<Option<JsonValue>>>> = Arc::default();
        let kept = asked.clone();
        let mut extension = Extension::new("after-run");
        extension.hooks = Some(vec![hook(
            &GENERATION_TASK,
            GenerationHooks {
                after_run: Some(Arc::new(move |_run, api, ctx| {
                    let asked = kept.clone();
                    async move {
                        let live = api
                            .snapshot(
                                &LIVE_DOC.erased(),
                                DocArgs::owned(api.conversation_id()),
                                &ctx,
                            )
                            .await?
                            .map(|live| live.to_value());
                        asked
                            .lock()
                            .push(live.and_then(|live| live.pointer("/run/yield").cloned()));
                        Ok(None)
                    }
                    .boxed()
                })),
                ..GenerationHooks::default()
            },
        )]);
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        setup.faux.set_responses(vec![text("first")]);
        let opened = open(&setup).await;
        assert_eq!(submit_and_wait(&opened, "go").await["status"], "done");
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(*asked.lock(), [None]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn let_the_answer_stand_without_a_continuation() {
        let (setup, _) = setup_with(
            HookName::OnYield,
            Plan {
                result: JsonValue::Null,
                ..Plan::default()
            },
        );
        setup.faux.set_responses(vec![text("first")]);
        let opened = open(&setup).await;
        let settled = submit_and_wait(&opened, "go").await;
        assert_eq!(settled["status"], "done");
        assert_eq!(texts(&opened).await, ["go", "first"]);
        assert_eq!(
            live(opened.harness.as_ref(), &opened)
                .await
                .and_then(|live| live.get("run").cloned()),
            None
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lose_their_continuation_to_a_user_message_queued_meanwhile() {
        let gate = deferred();
        let (setup, _) = setup_with(
            HookName::OnYield,
            Plan {
                result: json!({ "continue": "review: add a test" }),
                gate: Some(gate.clone()),
                ..Plan::default()
            },
        );
        setup
            .faux
            .set_responses(vec![text("first"), text("to you")]);
        let opened = open(&setup).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        wait_for(|| has_yield(&opened).boxed(), None).await;
        let queued = opened
            .root
            .submit(
                serde_json::from_value(json!({
                    "type": "input",
                    "content": "a question",
                    "whenBusy": "followUp",
                }))
                .unwrap(),
                &context(),
            )
            .await
            .unwrap();
        gate.resolve(());
        let settled = serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap();
        assert_eq!(settled["status"], "done");
        let settled = serde_json::to_value(queued.wait(&context()).await.unwrap()).unwrap();
        assert_eq!(settled["status"], "done");
        assert_eq!(
            texts(&opened).await,
            ["go", "first", "a question", "to you"]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settle_the_inputs_done_with_the_answer_when_the_run_is_aborted_while_they_decide() {
        let gate = deferred();
        let (setup, _) = setup_with(
            HookName::OnYield,
            Plan {
                result: json!({ "continue": "never" }),
                gate: Some(gate.clone()),
                ..Plan::default()
            },
        );
        setup.faux.set_responses(vec![text("first")]);
        let opened = open(&setup).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        wait_for(|| has_yield(&opened).boxed(), None).await;
        opened.root.abort(&context(), None).await.unwrap();
        let settled = serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap();
        assert_eq!(settled["status"], "done");
        let live = live(opened.harness.as_ref(), &opened).await;
        assert_eq!(live.as_ref().and_then(|live| live.get("run")), None);
        assert_eq!(live.as_ref().and_then(|live| live.get("runFailure")), None);
        opened.harness.close(&context()).await.unwrap();
    }
}

mod recovery {
    use super::*;

    /// A decider that parks on `Go` until a delivery.
    fn go() -> SignalToken {
        define_signal(SignalDefinition {
            name: "test.go".to_owned(),
            version: 1,
            schema: obj(Vec::<(String, Property)>::new()).typed::<JsonValue>(),
            migrate: None,
        })
        .expect("a valid signal")
    }

    /// A decider that parks on `Go` until a delivery, then completes with `result`.
    fn parking_decider(result: JsonValue) -> JsonTask {
        let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
            IndexMap::new();
        phases.insert(
            "park".to_owned(),
            Arc::new(|_task, runtime, ctx| {
                async move {
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async {
                                    Ok(Some(NextTaskState::Sleeping {
                                        checkpoint: json!({ "phase": "done" }),
                                        until: None,
                                        signals: Some(vec![go().key("go").unwrap()]),
                                    }))
                                }
                                .boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        phases.insert(
            "done".to_owned(),
            Arc::new(move |_task, runtime, ctx| {
                let result = result.clone();
                async move {
                    runtime
                        .commit(
                            Box::new(|_tx, _current| async { Ok(Some(completed(result))) }.boxed()),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        define_task(TaskDefinition {
            name: "test.parking-decider".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "park" }))),
            phases,
            abort: Arc::new(|_task, runtime, ctx| {
                async move {
                    runtime
                        .commit(
                            Box::new(|_tx, _current| async { Ok(Some(aborted_outcome())) }.boxed()),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    }

    async fn open_sqlite(path: &std::path::Path, setup: &ChatSetup) -> OpenedChat {
        let opened = open_chat(sqlite(path).await, setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        opened
    }

    #[tokio::test]
    async fn asks_the_aftertools_hooks_again_after_a_crash_before_their_tasks_exist_not_after() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let decider = parking_decider(JsonValue::Null);
        let gate: Deferred = deferred();
        let asked = Arc::new(AtomicUsize::new(0));
        let mut extension = Extension::new("deciders");
        extension.tools = Some(vec![noop()]);
        extension.tasks = Some(vec![AnyTask::new(decider.clone())]);
        extension.hooks = Some(vec![hook(
            &GENERATION_TASK,
            GenerationHooks {
                after_tools: Some(Arc::new({
                    let (asked, gate, decider) = (asked.clone(), gate.clone(), decider.clone());
                    move |_answer, _results, _api, _ctx| {
                        let (asked, gate, decider) = (asked.clone(), gate.clone(), decider.clone());
                        async move {
                            // The first process dies while its hook runs.
                            if asked.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
                                gate.promise.clone().await?;
                            }
                            Ok(Some(HookTasks {
                                tasks: vec![
                                    hook_task(decider, JsonValue::Null)
                                        .map_err(AbortReason::error)?,
                                ],
                            }))
                        }
                        .boxed()
                    }
                })),
                ..GenerationHooks::default()
            },
        )]);
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        setup.faux.set_responses(vec![call(), text("done")]);
        let crashed = open_sqlite(&path, &setup).await;
        let id = crashed
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        wait_for(|| asked.load(Ordering::SeqCst) == 1, None).await;
        let next = open_sqlite(&path, &setup).await;
        // Asked again: nothing was created before the crash.
        wait_for(|| asked.load(Ordering::SeqCst) == 2, None).await;
        let decider_id: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let kind = decider.definition.name.clone();
        wait_for(
            || {
                let (harness, kind) = (next.harness.clone(), kind.clone());
                let decider_id = decider_id.clone();
                async move {
                    let found = harness
                        .inspect(&context())
                        .await
                        .unwrap()
                        .tasks
                        .into_iter()
                        .find(|task| task.record.kind == kind)
                        .map(|task| task.record.id);
                    *decider_id.lock() = found;
                    let Some(id) = found else {
                        return false;
                    };
                    matches!(
                        harness
                            .get_task(id, &context())
                            .await
                            .unwrap()
                            .map(|task| task.state),
                        Some(TaskState::Sleeping { .. })
                    )
                }
                .boxed()
            },
            None,
        )
        .await;
        let decider_id = decider_id.lock().expect("the decider");
        // With the task waiting, the next process resumes the wait without asking.
        next.harness.close(&context()).await.unwrap();
        let third = open_sqlite(&path, &setup).await;
        third
            .harness
            .signal(decider_id, &go(), "go", json!({}), &context())
            .await
            .unwrap();
        let settled = third
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("the submission")
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(settled).unwrap()["status"], "done");
        assert_eq!(asked.load(Ordering::SeqCst), 2);
        third.harness.close(&context()).await.unwrap();
        gate.resolve(());
        crashed.harness.close(&context()).await.unwrap();
    }

    fn on_yield_deciders(setup: &ChatSetup, decider: JsonTask) {
        let mut extension = Extension::new("deciders");
        extension.tasks = Some(vec![AnyTask::new(decider.clone())]);
        extension.hooks = Some(vec![hook(
            &GENERATION_TASK,
            GenerationHooks {
                on_yield: Some(Arc::new(move |_answer, _api, _ctx| {
                    let decider = decider.clone();
                    async move {
                        Ok(Some(YieldHookResult::Tasks {
                            tasks: vec![
                                hook_task(decider, JsonValue::Null).map_err(AbortReason::error)?,
                            ],
                        }))
                    }
                    .boxed()
                })),
                ..GenerationHooks::default()
            },
        )]);
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
    }

    #[tokio::test]
    async fn settles_a_yield_s_inputs_done_with_its_answer_at_the_restart_limit_without_a_runfailure()
     {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        on_yield_deciders(&setup, parking_decider(json!({ "continue": "never" })));
        setup.faux.set_responses(vec![text("first")]);
        let opened = open_sqlite(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let answer: Arc<Mutex<Option<JsonValue>>> = Arc::default();
        wait_for(
            || {
                let answer = answer.clone();
                let opened = &opened;
                async move {
                    let found = live(opened.harness.as_ref(), opened)
                        .await
                        .and_then(|live| live.pointer("/run/yield/answer").cloned());
                    *answer.lock() = found.clone();
                    found.is_some()
                }
                .boxed()
            },
            None,
        )
        .await;
        let generation: TaskId = serde_json::from_value(
            live(opened.harness.as_ref(), &opened)
                .await
                .unwrap()
                .pointer("/run/taskId")
                .cloned()
                .unwrap(),
        )
        .unwrap();
        opened.harness.close(&context()).await.unwrap();
        // Cut off in `yield` as often as the limit allows: as a dead process leaves it, `running` with its count.
        let storage = sqlite(&path).await;
        let mut record = storage.task(generation, &context()).await.unwrap().unwrap();
        let checkpoint = serde_json::to_value(&record.state).unwrap()["checkpoint"].clone();
        record.state = TaskState::Running {
            checkpoint,
            wake: None,
        };
        record.restarts = Some(5);
        commit_writes(
            storage.as_ref(),
            vec![StorageWrite::Task {
                value: Box::new(record),
            }],
            &context(),
        )
        .await
        .unwrap();
        let opened = open_chat(storage, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        let settled = opened
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("the submission")
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(
            answer_of(&serde_json::to_value(settled).unwrap()),
            *answer.lock()
        );
        let live = live(opened.harness.as_ref(), &opened).await;
        assert_eq!(
            [
                live.as_ref().and_then(|live| live.get("run")),
                live.as_ref().and_then(|live| live.get("runFailure"))
            ],
            [None, None]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_a_yield_s_inputs_done_with_its_answer_when_the_scheduler_ends_the_generation()
    {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        on_yield_deciders(&setup, parking_decider(json!({ "continue": "never" })));
        setup.faux.set_responses(vec![text("first")]);
        let opened = open(&setup).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        wait_for(|| has_yield(&opened).boxed(), None).await;
        let live_doc = live(opened.harness.as_ref(), &opened).await.unwrap();
        let task_id: TaskId =
            serde_json::from_value(live_doc.pointer("/run/taskId").cloned().unwrap()).unwrap();
        let generation = opened
            .harness
            .get_task(task_id, &context())
            .await
            .unwrap()
            .unwrap();
        // The Harness cleanup the scheduler stages with a `faulted` outcome it writes.
        harness_impl(opened.harness.as_ref())
            .expect("a Harness")
            .commit(
                Box::new(move |tx| {
                    async move {
                        let tx = tx
                            .as_any()
                            .downcast_ref::<Transaction>()
                            .expect("a Session transaction");
                        let outcome: TaskOutcome = serde_json::from_value(json!({
                            "status": "faulted",
                            "error": { "message": "broken" },
                        }))
                        .unwrap();
                        settle_scheduler_outcome(tx, &generation, &outcome).await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let settled = serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap();
        assert_eq!(
            answer_of(&settled),
            live_doc.pointer("/run/yield/answer").cloned()
        );
        assert_eq!(
            live(opened.harness.as_ref(), &opened)
                .await
                .and_then(|live| live.get("runFailure").cloned()),
            None
        );
        opened.harness.close(&context()).await.unwrap();
    }
}
