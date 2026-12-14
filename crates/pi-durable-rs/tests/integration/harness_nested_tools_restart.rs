use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs::entries::TOOL_RESULT_ENTRY;
use pi_durable_rs::harness::define::{define_extension, define_tool};
use pi_durable_rs::harness::harness::harness_impl;
use pi_durable_rs::harness::live::LIVE_DOC;
use pi_durable_rs::harness::tool::TOOL_TASK;
use pi_durable_rs::harness::types::{
    CommitValue, Extension, Harness, NestedCallOptions, NestedToolExecutionResult, OutputChunk,
    Scheduling, SubmissionDraft, TaskInspectionState, ToolExecute, ToolExecutionApi,
    ToolExecutionResult, ToolHooks, ToolNamespace, ToolPark, ToolRegistration, ToolReplay,
    ToolReturn, ToolTaskOptions, downcast_commit,
};
use pi_durable_rs::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable_rs::tasks::define_task;
use pi_durable_rs::types::{
    AbortReasonKind, CommitChange, CommitObserver, CommitPublication, ConversationOwnership,
    DocArgs, DocumentCommitChange, EntryRecord, PhaseHandler, Session, TableCommitChange, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, Tx,
};
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_durable_rs_ai::types::{Message, StopReason, ToolResultMessage};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::{obj, opt, str};
use serde_json::json;
use tempfile::TempDir;

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat,
};
use crate::harness_support::{add_hooks, add_tool};
use crate::live_support::{nested_result_of, nested_results, view_history};
use crate::session_support::{assert_match_object, context};
use crate::task_support::{aborted, aborted_without_reason, deferred, eventually};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

fn parameters() -> JsonValue {
    obj([("text", opt(str()).into())]).into_value()
}

/// A tool's `execute` from an async closure.
fn execute<F, Fut>(f: F) -> ToolExecute
where
    F: Fn(JsonValue, Arc<dyn ToolExecutionApi>, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<ToolReturn, AbortReason>> + Send + 'static,
{
    Arc::new(move |args, api, call_context| f(args, api, call_context).boxed())
}

fn tool(name: &str, execute: ToolExecute, replay: Option<ToolReplay>) -> ToolRegistration {
    define_tool(ToolRegistration {
        namespace: None,
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: parameters(),
        constrained_sampling: None,
        replay,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        subject: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute,
        cancel: None,
    })
}

fn safe() -> Option<ToolReplay> {
    Some(ToolReplay::Safe)
}

/// `{}`.
fn empty() -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult::default()))
}

/// `{ output: [{ type: "text", text }] }`.
fn text_output(text: impl Into<String>) -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(
        serde_json::from_value(json!({ "output": [{ "type": "text", "text": text.into() }] }))
            .expect("a tool execution result"),
    ))
}

fn call(name: &str) -> FauxResponseStep {
    faux_assistant_message(
        faux_tool_call(
            name,
            Default::default(),
            FauxToolCallOptions {
                id: Some("c1".to_owned()),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
    .into()
}

fn done() -> FauxResponseStep {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

fn sqlite_path() -> (TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-nested-restart-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

/// Open the SQLite Harness without starting scheduling.
async fn open(path: &PathBuf, setup: &ChatSetup) -> OpenedChat {
    let storage = open_node_sqlite_storage(path, Default::default())
        .await
        .unwrap();
    open_chat(Arc::new(storage), setup, OpenChatOptions::default())
        .await
        .unwrap()
}

async fn nested_tasks(harness: &dyn Harness) -> Vec<TaskRecord> {
    let tasks = harness_impl(harness)
        .expect("a Harness")
        .commit(
            Box::new(|tx: &dyn Tx| {
                async move {
                    let query = TaskQuery {
                        kind: Some(TOOL_TASK.definition.name.clone()),
                        ..TaskQuery::default()
                    };
                    Ok(tx.scan_tasks(query, 100, None).await?.items)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap();
    tasks
        .into_iter()
        .filter(|task| task.input["kind"] == "nested")
        .collect()
}

fn results(entries: &[EntryRecord]) -> Vec<ToolResultMessage> {
    entries
        .iter()
        .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
        .map(
            |entry| match entry.model.as_ref().and_then(|model| model.first()) {
                Some(Message::ToolResult(result)) => result.clone(),
                other => panic!("expected a tool result, got {other:?}"),
            },
        )
        .collect()
}

fn codes(result: Option<&NestedToolExecutionResult>) -> Vec<String> {
    result
        .map(|result| {
            result
                .diagnostics
                .iter()
                .filter_map(|diagnostic| diagnostic.code.clone())
                .collect()
        })
        .unwrap_or_default()
}

fn as_json(value: &impl serde::Serialize) -> JsonValue {
    serde_json::to_value(value).expect("a JSON value")
}

fn signal_of(call_context: &Context) -> pi_durable_rs_js::abort::AbortSignal {
    call_context
        .abort_signal()
        .expect("a call context has a signal")
        .clone()
}

/// Reacquire submission `id`, wait for it, and return its status.
async fn wait_submission(
    harness: &dyn Harness,
    id: pi_durable_rs::types::SubmissionId,
) -> JsonValue {
    let settled = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("the submission")
        .wait(&context())
        .await
        .unwrap();
    as_json(&settled)["status"].clone()
}

/// What a worker's `work` phase runs before it blocks until aborted.
type OnWork = Arc<dyn Fn() + Send + Sync>;
/// What a worker's abort handler runs before it commits `aborted`, with the task's `abortReason`.
type OnAbort = Arc<dyn Fn(Option<AbortReasonKind>) + Send + Sync>;

/// A task with one phase, `work`, that runs `on_work` and blocks until its run is aborted, and an abort handler that
/// runs `on_abort` and commits `{ status: "aborted" }`.
fn worker(name: &str, on_work: OnWork, on_abort: OnAbort) -> JsonTask {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert(
        "work".to_owned(),
        Arc::new(move |_task, runtime, _context| {
            on_work();
            async move { aborted(runtime.signal()).await }.boxed()
        }),
    );
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "work" }))),
        phases,
        abort: Arc::new(move |task, runtime, abort_context| {
            on_abort(task.abort_reason);
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async { Ok(Some(aborted_without_reason())) }.boxed()
                        }),
                        &abort_context,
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

fn install(setup: &ChatSetup, name: &str, task: &JsonTask) -> Arc<Extension<ToolRegistration>> {
    let mut extension = Extension::new(name);
    extension.tasks = Some(vec![task.clone().into()]);
    let extension = Arc::new(define_extension(extension));
    setup
        .registry
        .install(extension.clone())
        .expect("the extension installs");
    extension
}

/// `spawn`: creates `task` owned by its call and waits for it; the created task's ID goes to `created`.
fn spawn_tool(task: &JsonTask, created: &Arc<Mutex<Option<TaskId>>>) -> ToolRegistration {
    let (task, created) = (task.clone(), created.clone());
    tool(
        "spawn",
        execute(move |_args, api, call_context| {
            let (task, created) = (task.clone(), created.clone());
            async move {
                let id = api
                    .create_task(
                        &task,
                        JsonValue::Null,
                        ToolTaskOptions {
                            task: TaskOptions::new(TaskOwnership::Task {
                                task_id: api.task_id(),
                            }),
                            key: None,
                        },
                        &call_context,
                    )
                    .await?;
                *created.lock() = Some(id);
                api.wait_for_task(id, &call_context).await?;
                empty()
            }
        }),
        None,
    )
}

/// `batch`: calls `spawn` as a nested call.
fn batch_spawn() -> ToolRegistration {
    tool(
        "batch",
        execute(|_args, api, call_context| async move {
            api.execute_tool("spawn", json!({}), &call_context, None)
                .await?;
            empty()
        }),
        None,
    )
}

mod nested_tool_calls_across_a_restart {
    use super::*;

    #[tokio::test]
    async fn abandons_a_replay_unsafe_caller_s_unfinished_nested_calls_before_they_run_again() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let runs_started: Arc<AtomicUsize> = Arc::default();
        let runs_gated: Arc<AtomicUsize> = Arc::default();
        let running = deferred::<()>();
        let gated = deferred::<()>();
        // Replay-safe, so only the abandonment keeps it from rerunning.
        {
            let (runs_started, running) = (runs_started.clone(), running.clone());
            add_tool(
                &setup.registry,
                tool(
                    "started",
                    execute(move |_args, api, call_context| {
                        runs_started.fetch_add(1, Ordering::SeqCst);
                        let running = running.clone();
                        async move {
                            api.output(OutputChunk::Text("partial\n"), None)?;
                            api.details(json!({ "step": 1 }), &call_context).await?;
                            running.resolve(());
                            aborted(signal_of(&call_context)).await
                        }
                    }),
                    safe(),
                ),
                None,
            );
        }
        {
            let runs_gated = runs_gated.clone();
            add_tool(
                &setup.registry,
                tool(
                    "gated",
                    execute(move |_args, _api, _call_context| {
                        runs_gated.fetch_add(1, Ordering::SeqCst);
                        async { empty() }
                    }),
                    None,
                ),
                None,
            );
        }
        // Holds `gated` in its `call` phase, before intent, until the Harness closes.
        {
            let gated = gated.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: Some(Arc::new(move |hook_call, _api, hook_context| {
                        let gated = gated.clone();
                        async move {
                            if hook_call.call.name != "gated" {
                                return Ok(None);
                            }
                            gated.resolve(());
                            aborted(signal_of(&hook_context)).await
                        }
                        .boxed()
                    })),
                    after_tool: None,
                },
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    let (first, second) = futures::join!(
                        api.execute_tool("started", json!({}), &call_context, None),
                        api.execute_tool("gated", json!({}), &call_context, None),
                    );
                    first?;
                    second?;
                    empty()
                }),
                None,
            ),
            None,
        );
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let (a, b) = futures::join!(running.promise.clone(), gated.promise.clone());
        a.unwrap();
        b.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        let history = view_history(opened.harness.as_ref(), opened.root.id())
            .await
            .unwrap();
        let nested = nested_results(opened.harness.as_ref());
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        opened.harness.wait_for_idle(&context()).await.unwrap();
        history.detach();
        assert_eq!(
            (
                runs_started.load(Ordering::SeqCst),
                runs_gated.load(Ordering::SeqCst)
            ),
            (1, 0)
        );
        let tasks = nested_tasks(opened.harness.as_ref()).await;
        assert_eq!(tasks.len(), 2);
        for task in &tasks {
            assert_match_object(
                &as_json(task),
                &json!({ "abandonOnRestart": true, "abortRequested": true, "abortReason": "restart" }),
            );
            assert_match_object(
                &as_json(&task.state),
                &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
            );
        }
        let live = history.live();
        let end = |call_id: &str| nested_result_of(&live, &nested.lock(), call_id);
        assert_eq!(codes(end("c1/1").as_ref()), ["interrupted"]);
        let first = as_json(&end("c1/1"));
        assert_match_object(
            &first,
            &json!({ "isError": true, "details": { "step": 1 } }),
        );
        assert!(first.get("structuredOutput").is_none());
        assert_eq!(codes(end("c1/2").as_ref()), ["abandoned"]);
        // The caller reports the interruption.
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_match_object(
            &as_json(&results(&entries).first()),
            &json!({ "toolCallId": "c1", "isError": true }),
        );
        let live = opened
            .harness
            .snapshot(
                &LIVE_DOC.erased(),
                DocArgs::owned(opened.root.id()),
                &context(),
            )
            .await
            .unwrap()
            .map(|value| value.to_value());
        assert_eq!(live, Some(json!({})));
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn abandons_the_work_an_abandoned_nested_call_owns_which_never_runs_a_phase_again() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let phases: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        let aborts: Arc<Mutex<Vec<Option<AbortReasonKind>>>> = Arc::default();
        let started = deferred::<()>();
        let task = {
            let (phases, aborts, started) = (phases.clone(), aborts.clone(), started.clone());
            worker(
                "test.worker",
                Arc::new(move || {
                    phases.lock().push("work");
                    started.resolve(());
                }),
                Arc::new(move |reason| aborts.lock().push(reason)),
            )
        };
        install(&setup, "worker", &task);
        let created: Arc<Mutex<Option<TaskId>>> = Arc::default();
        add_tool(&setup.registry, spawn_tool(&task, &created), None);
        add_tool(&setup.registry, batch_spawn(), None);
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        started.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        opened.harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(phases.lock().clone(), ["work"]);
        // The cascade passed the restart reason on.
        assert_eq!(aborts.lock().clone(), [Some(AbortReasonKind::Restart)]);
        let worker_id = created.lock().expect("the worker task");
        let record = opened
            .harness
            .get_task(worker_id, &context())
            .await
            .unwrap()
            .expect("the worker task");
        assert_match_object(
            &as_json(&record.state),
            &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_an_abandoned_task_whose_definition_is_missing_waiting_until_it_is_installed_then_runs_its_abort()
     {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let aborts: Arc<Mutex<Vec<Option<AbortReasonKind>>>> = Arc::default();
        let started = deferred::<()>();
        let task = {
            let (aborts, started) = (aborts.clone(), started.clone());
            worker(
                "test.late",
                Arc::new(move || started.resolve(())),
                Arc::new(move |reason| aborts.lock().push(reason)),
            )
        };
        let extension = install(&setup, "late", &task);
        let created: Arc<Mutex<Option<TaskId>>> = Arc::default();
        add_tool(&setup.registry, spawn_tool(&task, &created), None);
        add_tool(&setup.registry, batch_spawn(), None);
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        started.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        setup.registry.uninstall(&extension);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let worker_id = created.lock().expect("the worker task");
        {
            let harness = opened.harness.clone();
            crate::task_support::eventually(move || {
                let harness = harness.clone();
                async move {
                    let inspection = harness.inspect(&context()).await.unwrap();
                    inspection
                        .tasks
                        .iter()
                        .find(|task| task.record.id == worker_id)
                        .is_some_and(|task| {
                            matches!(task.state, TaskInspectionState::Blocked { .. })
                        })
                }
                .boxed()
            })
            .await;
        }
        let record = opened
            .harness
            .get_task(worker_id, &context())
            .await
            .unwrap()
            .expect("the worker task");
        assert_ne!(as_json(&record.state)["status"], "terminal");
        assert!(aborts.lock().is_empty());
        setup
            .registry
            .install(extension.clone())
            .expect("the extension installs");
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        assert_eq!(aborts.lock().clone(), [Some(AbortReasonKind::Restart)]);
        let record = opened
            .harness
            .get_task(worker_id, &context())
            .await
            .unwrap()
            .expect("the worker task");
        assert_match_object(
            &as_json(&record.state),
            &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn orphans_an_abandoned_task_whose_definition_is_missing_once_an_abort_is_requested() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let started = deferred::<()>();
        let task = {
            let started = started.clone();
            worker(
                "test.gone",
                Arc::new(move || started.resolve(())),
                Arc::new(|_| {}),
            )
        };
        let extension = install(&setup, "gone", &task);
        let created: Arc<Mutex<Option<TaskId>>> = Arc::default();
        add_tool(&setup.registry, spawn_tool(&task, &created), None);
        add_tool(&setup.registry, batch_spawn(), None);
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        started.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        setup.registry.uninstall(&extension);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let worker_id = created.lock().expect("the worker task");
        {
            let harness = opened.harness.clone();
            crate::task_support::eventually(move || {
                let harness = harness.clone();
                async move {
                    let record = harness.get_task(worker_id, &context()).await.unwrap();
                    record
                        .is_some_and(|record| record.abort_reason == Some(AbortReasonKind::Restart))
                }
                .boxed()
            })
            .await;
        }
        opened.root.abort(&context(), None).await.unwrap();
        let record = opened
            .harness
            .get_task(worker_id, &context())
            .await
            .unwrap()
            .expect("the worker task");
        assert_match_object(
            &as_json(&record.state),
            &json!({
                "status": "terminal",
                "outcome": { "status": "orphaned", "reason": "missing_task" },
            }),
        );
        assert_eq!(
            wait_submission(opened.harness.as_ref(), id).await,
            "unanswered"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn marks_nothing_when_the_reopened_harness_never_starts_scheduling() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let running = deferred::<()>();
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "hang",
                    execute(move |_args, _api, call_context| {
                        running.resolve(());
                        aborted(signal_of(&call_context))
                    }),
                    None,
                ),
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    api.execute_tool("hang", json!({}), &call_context, None)
                        .await?;
                    empty()
                }),
                None,
            ),
            None,
        );
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        opened.root.submit(input("go"), &context()).await.unwrap();
        running.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        // An inspection-only open: no resume, no submission.
        let opened = open(&path, &setup).await;
        let inspected = opened.harness.inspect(&context()).await.unwrap();
        assert_eq!(inspected.scheduling, Scheduling::Paused);
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        let tasks = nested_tasks(opened.harness.as_ref()).await;
        let nested = tasks.first().expect("a nested task");
        assert_match_object(
            &as_json(nested),
            &json!({ "abandonOnRestart": true, "abortRequested": false }),
        );
        assert_eq!(as_json(&nested.state)["status"], "pending");
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_a_replay_safe_caller_s_unfinished_nested_calls_recover_and_reattaches_to_them_by_key()
     {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let runs_safe: Arc<AtomicUsize> = Arc::default();
        let runs_unsafe: Arc<AtomicUsize> = Arc::default();
        let runs_caller: Arc<AtomicUsize> = Arc::default();
        let running_safe = deferred::<()>();
        let running_unsafe = deferred::<()>();
        {
            let (runs_safe, running_safe) = (runs_safe.clone(), running_safe.clone());
            add_tool(
                &setup.registry,
                tool(
                    "safe",
                    execute(move |_args, _api, call_context| {
                        let run = runs_safe.fetch_add(1, Ordering::SeqCst) + 1;
                        let running_safe = running_safe.clone();
                        async move {
                            if run == 1 {
                                running_safe.resolve(());
                                aborted::<()>(signal_of(&call_context)).await?;
                            }
                            text_output(format!("safe run {run}"))
                        }
                    }),
                    safe(),
                ),
                None,
            );
        }
        {
            let (runs_unsafe, running_unsafe) = (runs_unsafe.clone(), running_unsafe.clone());
            add_tool(
                &setup.registry,
                tool(
                    "unsafe",
                    execute(move |_args, _api, call_context| {
                        runs_unsafe.fetch_add(1, Ordering::SeqCst);
                        running_unsafe.resolve(());
                        aborted(signal_of(&call_context))
                    }),
                    None,
                ),
                None,
            );
        }
        let results_: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        {
            let (runs_caller, results_) = (runs_caller.clone(), results_.clone());
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        runs_caller.fetch_add(1, Ordering::SeqCst);
                        let results_ = results_.clone();
                        async move {
                            let (first, second) = futures::join!(
                                api.execute_tool("safe", json!({}), &call_context, None),
                                api.execute_tool("unsafe", json!({}), &call_context, None),
                            );
                            *results_.lock() = vec![first?, second?];
                            empty()
                        }
                    }),
                    safe(),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let (a, b) = futures::join!(running_safe.promise.clone(), running_unsafe.promise.clone());
        a.unwrap();
        b.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        assert_eq!(
            (
                runs_safe.load(Ordering::SeqCst),
                runs_unsafe.load(Ordering::SeqCst),
                runs_caller.load(Ordering::SeqCst)
            ),
            (2, 1, 2)
        );
        // Default keys follow call order, so the rerun found both calls.
        let tasks = nested_tasks(opened.harness.as_ref()).await;
        assert_eq!(tasks.len(), 2);
        for task in &tasks {
            assert_eq!(task.abandon_on_restart, None);
            assert_eq!(task.abort_reason, None);
        }
        let results_ = results_.lock().clone();
        assert_eq!(
            results_
                .first()
                .and_then(|result| result.structured_output.clone()),
            Some(json!("safe run 2"))
        );
        assert_eq!(codes(results_.get(1)), ["interrupted"]);
        opened.harness.close(&context()).await.unwrap();
    }

    /// Records, at the commit that ends the model-issued call, how many nested slots `pi.live` keeps.
    struct SlotsAfterCaller(Arc<Mutex<Option<usize>>>);

    impl CommitObserver for SlotsAfterCaller {
        fn advance(
            &self,
            publication: &CommitPublication,
            _context: &Context,
        ) -> pi_durable_rs::types::ObserverAdvance {
            for change in &publication.changes {
                let CommitChange::Table(TableCommitChange::Task { value }) = change else {
                    continue;
                };
                if value.kind != TOOL_TASK.definition.name {
                    continue;
                }
                if value.input["kind"] != "model" || as_json(&value.state)["status"] != "terminal" {
                    continue;
                }
                let live = publication.changes.iter().find_map(|each| match each {
                    CommitChange::Document(DocumentCommitChange::Change {
                        record, value, ..
                    }) if record.kind == "pi.live" => Some(value.to_value()),
                    _ => None,
                });
                let count = live
                    .and_then(|live| live.get("nestedTools").cloned())
                    .and_then(|slots| slots.as_array().map(Vec::len))
                    .unwrap_or(0);
                *self.0.lock() = Some(count);
            }
            Ok(None)
        }

        fn end(&self, _end: pi_durable_rs_chord::watch::WatchEnd) -> Result<(), AbortReason> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn clears_the_slots_of_nested_calls_an_earlier_attempt_finished_when_the_rerun_makes_none()
     {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let finished = deferred::<()>();
        let attempts: Arc<AtomicUsize> = Arc::default();
        add_tool(
            &setup.registry,
            tool(
                "quick",
                execute(|_args, _api, _call_context| async { text_output("ok") }),
                None,
            ),
            None,
        );
        {
            let (finished, attempts) = (finished.clone(), attempts.clone());
            add_tool(
                &setup.registry,
                tool(
                    "caller",
                    execute(move |_args, api, call_context| {
                        let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        let finished = finished.clone();
                        async move {
                            if attempt == 1 {
                                api.execute_tool("quick", json!({}), &call_context, None)
                                    .await?;
                                finished.resolve(());
                                return aborted(signal_of(&call_context)).await;
                            }
                            text_output("done")
                        }
                    }),
                    safe(),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("caller"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        finished.promise.await.unwrap();
        // The finished nested call's slot is still listed, below its running caller.
        let live = opened
            .harness
            .snapshot(
                &LIVE_DOC.erased(),
                DocArgs::owned(opened.root.id()),
                &context(),
            )
            .await
            .unwrap()
            .map(|value| value.to_value())
            .expect("a live document");
        assert_eq!(live["nestedTools"].as_array().map(Vec::len), Some(1));
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        let slots_after_caller: Arc<Mutex<Option<usize>>> = Arc::default();
        let _observation = opened
            .harness
            .observe_commits(Arc::new(SlotsAfterCaller(slots_after_caller.clone())));
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        // The caller's terminal commit removed the slot, though the rerun made no nested call.
        assert_eq!(*slots_after_caller.lock(), Some(0));
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_a_nested_call_an_earlier_attempt_of_a_replay_safe_caller_left_running_and_the_rerun_never_made_again()
     {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let running = deferred::<()>();
        let attempts: Arc<AtomicUsize> = Arc::default();
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "slow",
                    execute(move |_args, _api, call_context| {
                        running.resolve(());
                        aborted(signal_of(&call_context))
                    }),
                    safe(),
                ),
                None,
            );
        }
        {
            let attempts = attempts.clone();
            add_tool(
                &setup.registry,
                tool(
                    "caller",
                    execute(move |_args, api, call_context| {
                        let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        async move {
                            // Only the first attempt calls `slow`; the rerun after the restart returns at once.
                            if attempt == 1 {
                                api.execute_tool(
                                    "slow",
                                    json!({}),
                                    &call_context,
                                    Some(pi_durable_rs::harness::types::NestedCallOptions {
                                        key: Some("slow".to_owned()),
                                        progress: None,
                                        namespace: None,
                                    }),
                                )
                                .await?;
                            }
                            text_output("done")
                        }
                    }),
                    safe(),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("caller"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        running.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        // The rerun's settlement found the leftover call among the tasks it owns and aborted it.
        let tasks = nested_tasks(opened.harness.as_ref()).await;
        let leftover = tasks.first().expect("the leftover nested call");
        assert_match_object(
            &as_json(&leftover.state),
            &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reattaches_a_replay_safe_caller_by_default_and_explicit_keys_and_rejects_a_rerun_that_calls_differently()
     {
        for order in ["same", "swapped"] {
            let (_directory, path) = sqlite_path();
            let setup = chat_setup(RegisterFauxProviderOptions::default());
            let runs: Arc<Mutex<Vec<String>>> = Arc::default();
            {
                let runs = runs.clone();
                add_tool(
                    &setup.registry,
                    tool(
                        "echo",
                        execute(move |args, _api, _call_context| {
                            let text = args
                                .get("text")
                                .and_then(JsonValue::as_str)
                                .unwrap_or("")
                                .to_owned();
                            runs.lock().push(text.clone());
                            async move { text_output(format!("echo {text}")) }
                        }),
                        None,
                    ),
                    None,
                );
            }
            let blocked = deferred::<()>();
            let caller_runs: Arc<AtomicUsize> = Arc::default();
            let seen: Arc<Mutex<Vec<String>>> = Arc::default();
            {
                let (blocked, caller_runs, seen) =
                    (blocked.clone(), caller_runs.clone(), seen.clone());
                add_tool(
                    &setup.registry,
                    tool(
                        "batch",
                        execute(move |_args, api, call_context| {
                            let caller_run = caller_runs.fetch_add(1, Ordering::SeqCst) + 1;
                            let (blocked, seen) = (blocked.clone(), seen.clone());
                            async move {
                                let first = if caller_run == 2 && order == "swapped" {
                                    "b"
                                } else {
                                    "a"
                                };
                                let one = api
                                    .execute_tool(
                                        "echo",
                                        json!({ "text": first }),
                                        &call_context,
                                        None,
                                    )
                                    .await?;
                                let named = api
                                    .execute_tool(
                                        "echo",
                                        json!({ "text": "named" }),
                                        &call_context,
                                        Some(pi_durable_rs::harness::types::NestedCallOptions {
                                            key: Some("named".to_owned()),
                                            progress: None,
                                            namespace: None,
                                        }),
                                    )
                                    .await?;
                                if caller_run == 1 {
                                    blocked.resolve(());
                                    aborted::<()>(signal_of(&call_context)).await?;
                                }
                                *seen.lock() = [one, named]
                                    .iter()
                                    .map(|result| {
                                        result
                                            .structured_output
                                            .as_ref()
                                            .and_then(JsonValue::as_str)
                                            .unwrap_or("")
                                            .to_owned()
                                    })
                                    .collect();
                                empty()
                            }
                        }),
                        safe(),
                    ),
                    None,
                );
            }
            setup.faux.set_responses(vec![call("batch"), done()]);
            let opened = open(&path, &setup).await;
            let id = opened
                .root
                .submit(input("go"), &context())
                .await
                .unwrap()
                .id();
            blocked.promise.await.unwrap();
            opened.harness.close(&context()).await.unwrap();

            let opened = open(&path, &setup).await;
            opened.harness.resume().unwrap();
            assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
            let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
            let result = results(&entries).into_iter().next().expect("a result");
            if order == "same" {
                assert_eq!(runs.lock().clone(), ["a", "named"]);
                assert_eq!(seen.lock().clone(), ["echo a", "echo named"]);
                assert!(!result.is_error);
            } else {
                // Key 1 was made with other arguments: the rerun throws instead of reusing a different call's result.
                assert_eq!(runs.lock().clone(), ["a", "named"]);
                assert!(result.is_error);
                let content = pi_durable_rs_js::stringify(&as_json(&result.content));
                assert!(
                    content.contains("Nested call c1/1 was already made with another tool"),
                    "unexpected content {content}"
                );
            }
            opened.harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn abandons_the_child_tasks_a_replay_unsafe_tool_created_and_awaited_in_memory() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let phases: Arc<Mutex<Vec<String>>> = Arc::default();
        let started = deferred::<()>();
        let task = {
            let (work_phases, abort_phases, started) =
                (phases.clone(), phases.clone(), started.clone());
            worker(
                "test.direct-worker",
                Arc::new(move || {
                    work_phases.lock().push("work".to_owned());
                    started.resolve(());
                }),
                Arc::new(move |reason| {
                    let reason = reason.map_or_else(
                        || "undefined".to_owned(),
                        |reason| as_json(&reason).as_str().unwrap_or("").to_owned(),
                    );
                    abort_phases.lock().push(format!("abort {reason}"));
                }),
            )
        };
        install(&setup, "direct-worker", &task);
        {
            let task = task.clone();
            add_tool(
                &setup.registry,
                tool(
                    "work",
                    execute(move |_args, api, call_context| {
                        let task = task.clone();
                        async move {
                            let id = api
                                .create_task(
                                    &task,
                                    JsonValue::Null,
                                    ToolTaskOptions {
                                        task: TaskOptions::new(TaskOwnership::Task {
                                            task_id: api.task_id(),
                                        }),
                                        key: None,
                                    },
                                    &call_context,
                                )
                                .await?;
                            api.wait_for_task(id, &call_context).await?;
                            empty()
                        }
                    }),
                    None,
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("work"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        started.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        assert_eq!(phases.lock().clone(), ["work", "abort restart"]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_background_work_under_an_abandoned_nested_call_running_and_settles_without_it()
    {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let started = deferred::<()>();
        let background_task = {
            let started = started.clone();
            worker(
                "test.background",
                Arc::new(move || started.resolve(())),
                Arc::new(|_| {}),
            )
        };
        install(&setup, "background", &background_task);
        let background: Arc<Mutex<Option<TaskId>>> = Arc::default();
        {
            let (background_task, background) = (background_task.clone(), background.clone());
            add_tool(
                &setup.registry,
                tool(
                    "spawn",
                    execute(move |_args, api, call_context| {
                        let (background_task, background) =
                            (background_task.clone(), background.clone());
                        async move {
                            // A conversation the call owns, with background work in it, as a persistent subagent has.
                            let owner = api.task_id();
                            let value = api
                                .commit(
                                    Box::new(move |tx: &dyn Tx| {
                                        async move {
                                            let child = tx
                                                .create_conversation(ConversationOwnership::Task {
                                                    task_id: owner,
                                                })
                                                .await?;
                                            let id = tx
                                                .create_task(
                                                    &background_task,
                                                    JsonValue::Null,
                                                    TaskOptions {
                                                        conversation_id: Some(child.id),
                                                        background: Some(true),
                                                        ..TaskOptions::new(
                                                            TaskOwnership::Conversation,
                                                        )
                                                    },
                                                )
                                                .await?;
                                            Ok(Box::new(id) as CommitValue)
                                        }
                                        .boxed()
                                    }),
                                    &call_context,
                                    None,
                                )
                                .await?;
                            *background.lock() =
                                Some(downcast_commit::<TaskId>(value).expect("the task ID"));
                            aborted(signal_of(&call_context)).await
                        }
                    }),
                    None,
                ),
                None,
            );
        }
        add_tool(&setup.registry, batch_spawn(), None);
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        started.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        let tasks = nested_tasks(opened.harness.as_ref()).await;
        let spawn = tasks.first().expect("the spawn call's task");
        assert_match_object(
            &as_json(spawn),
            &json!({ "abortReason": "restart", "state": { "status": "terminal" } }),
        );
        let background_id = background.lock().expect("the background task");
        let record = opened
            .harness
            .get_task(background_id, &context())
            .await
            .unwrap()
            .expect("the background task");
        assert_match_object(
            &as_json(&record),
            &json!({ "abortRequested": false, "state": { "status": "running" } }),
        );
        opened
            .harness
            .abort_task(background_id, &context())
            .await
            .unwrap();
        opened.harness.close(&context()).await.unwrap();
    }
}

mod nested_namespace_calls_across_a_restart {
    use super::*;

    fn docs(pending: bool) -> ToolNamespace {
        ToolNamespace {
            name: "docs".to_owned(),
            description: "Docs".to_owned(),
            instructions: None,
            pending,
        }
    }

    fn install_docs(setup: &ChatSetup, namespace: ToolNamespace, tools: Vec<ToolRegistration>) {
        let mut extension = Extension::new("docs");
        extension.namespace = Some(namespace);
        extension.tools = (!tools.is_empty()).then_some(tools);
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .expect("the extension installs");
    }

    /// `batch`: calls `docs__Search` in namespace `docs`, a spelling of `docs__search`, and keeps its result.
    fn batch_searching_docs(
        result: &Arc<Mutex<Option<NestedToolExecutionResult>>>,
    ) -> ToolRegistration {
        let result = result.clone();
        tool(
            "batch",
            execute(move |_args, api, call_context| {
                let result = result.clone();
                async move {
                    let options = NestedCallOptions {
                        namespace: Some("docs".to_owned()),
                        ..NestedCallOptions::default()
                    };
                    let searched = api
                        .execute_tool("docs__Search", json!({}), &call_context, Some(options))
                        .await?;
                    *result.lock() = Some(searched);
                    empty()
                }
            }),
            safe(),
        )
    }

    /// The names `afterTool` hooks see nested calls under.
    fn hooked_names(setup: &ChatSetup) -> Arc<Mutex<Vec<String>>> {
        let names: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen = names.clone();
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: None,
                after_tool: Some(Arc::new(move |hook_call, _result, _api, _context| {
                    if hook_call.parent.is_some() {
                        seen.lock().push(hook_call.call.name.clone());
                    }
                    async { Ok(None) }.boxed()
                })),
            },
            None,
        );
        names
    }

    /// The checkpoint of the only nested call.
    async fn nested_checkpoint(harness: &dyn Harness) -> JsonValue {
        let tasks = nested_tasks(harness).await;
        assert_eq!(tasks.len(), 1);
        as_json(&tasks[0].state)["checkpoint"].clone()
    }

    #[tokio::test]
    async fn runs_the_tool_a_namespace_call_resolved_to_when_it_recovers_from_a_crash_in_execute() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let runs: Arc<AtomicUsize> = Arc::default();
        let running = deferred::<()>();
        let search = {
            let (runs, running) = (runs.clone(), running.clone());
            tool(
                "docs__search",
                execute(move |_args, _api, call_context| {
                    let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                    let running = running.clone();
                    async move {
                        if run == 1 {
                            running.resolve(());
                            aborted::<()>(signal_of(&call_context)).await?;
                        }
                        text_output(format!("found on run {run}"))
                    }
                }),
                safe(),
            )
        };
        install_docs(&setup, docs(false), vec![search]);
        let result: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        add_tool(&setup.registry, batch_searching_docs(&result), None);
        let hooked = hooked_names(&setup);
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        running.promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        assert_match_object(
            &nested_checkpoint(opened.harness.as_ref()).await,
            &json!({ "phase": "execute", "tool": "docs__search" }),
        );
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(
            result
                .lock()
                .as_ref()
                .and_then(|result| result.structured_output.clone()),
            Some(json!("found on run 2"))
        );
        assert_eq!(*hooked.lock(), ["docs__search"]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_the_tool_a_namespace_call_resolved_to_when_it_wakes_from_a_park_after_a_restart()
    {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let clock = Arc::new(Mutex::new(1_000_000.0));
        {
            let clock = clock.clone();
            setup.set_now(move || *clock.lock());
        }
        let search = tool(
            "docs__search",
            execute(|_args, api, _call_context| async move {
                match api.wake() {
                    None => Ok(ToolReturn::park(ToolPark::Sleep {
                        checkpoint: None,
                        until: Some(api.now()? + 500.0),
                        signals: None,
                    })),
                    Some(_) => text_output("found after waking"),
                }
            }),
            safe(),
        );
        install_docs(&setup, docs(false), vec![search]);
        let result: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        add_tool(&setup.registry, batch_searching_docs(&result), None);
        let hooked = hooked_names(&setup);
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        sleeping_nested_call(&opened.harness).await;
        opened.harness.close(&context()).await.unwrap();

        *clock.lock() += 500.0;
        let opened = open(&path, &setup).await;
        assert_match_object(
            &nested_checkpoint(opened.harness.as_ref()).await,
            &json!({ "phase": "parked", "tool": "docs__search" }),
        );
        opened.harness.resume().unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        assert_eq!(
            result
                .lock()
                .as_ref()
                .and_then(|result| result.structured_output.clone()),
            Some(json!("found after waking"))
        );
        assert_eq!(*hooked.lock(), ["docs__search"]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_waiting_for_a_pending_namespace_s_tool_a_minute_from_its_first_wait_across_a_restart()
     {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let clock = Arc::new(Mutex::new(1_000_000.0));
        {
            let clock = clock.clone();
            setup.set_now(move || *clock.lock());
        }
        install_docs(&setup, docs(true), Vec::new());
        let result: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        add_tool(&setup.registry, batch_searching_docs(&result), None);
        setup.faux.set_responses(vec![call("batch"), done()]);
        let opened = open(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        sleeping_nested_call(&opened.harness).await;
        opened.harness.close(&context()).await.unwrap();

        // Restarted halfway through the wait, the call still stops waiting a minute after its first wait began.
        *clock.lock() += 30_000.0;
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        *clock.lock() += 31_000.0;
        // Any registry change wakes the parked call to look again.
        setup
            .registry
            .install(Arc::new(define_extension(Extension::new("other"))))
            .unwrap();
        assert_eq!(wait_submission(opened.harness.as_ref(), id).await, "done");
        let messages: Vec<String> = result
            .lock()
            .iter()
            .flat_map(|result| &result.diagnostics)
            .map(|diagnostic| diagnostic.message.clone())
            .collect();
        assert_eq!(
            messages,
            ["Tool docs__Search is not available: docs is still connecting after a minute"]
        );
        opened.harness.close(&context()).await.unwrap();
    }
}

/// Waits until the only nested call sleeps.
async fn sleeping_nested_call(harness: &Arc<dyn Harness>) {
    let harness = harness.clone();
    eventually(move || -> futures::future::BoxFuture<'static, bool> {
        let harness = harness.clone();
        async move {
            let inspection = harness.inspect(&context()).await.unwrap();
            inspection.tasks.iter().any(|task| {
                matches!(task.state, TaskInspectionState::Sleeping { .. })
                    && task.record.input["kind"] == "nested"
            })
        }
        .boxed()
    })
    .await;
}
