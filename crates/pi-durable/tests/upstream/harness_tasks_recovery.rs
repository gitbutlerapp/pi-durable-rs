//! Port of packages/durable/test/harness-tasks-recovery.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).
//! - Calls upstream starts without awaiting (`void harness.abortTask(...)`, a `close()` awaited later) are spawned on
//!   the test's runtime, so they run on as a promise does.
//! - Task records are compared as their JSON, with numbers written as JavaScript writes them ([`js_of`]).
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle ([`harness_commit`]).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use chord::context::Context;
use chord::delta::Json;
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_durable::documents::define_doc;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AbortTaskResult, AnyTask, CommitValue, Conversation, Harness, HarnessModels, HarnessOptions,
    ToolRegistration, downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommonDocDefinition, DocArgs, DocDefinition, DocumentSemantics, EntryDraft, NextTaskState,
    PhaseHandler, Session, Storage, StorageWrite, Task, TaskDefinition, TaskId, TaskMigrate,
    TaskMigration, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, TaskRuntime, TaskStatus, Tx,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::harness_support::{add_task, add_tool, tool};
use crate::session_support::{
    ControlledStorage, Gate, assert_match_object, context, flush, message, plain_error,
};
use crate::task_support::{
    OpenTasksOptions, OpenedTasks, Promise, aborted, aborted_with, aborted_without_reason,
    completed, counting_reader, deferred, eventually, open_tasks,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// A SQLite file in a temporary directory, removed when dropped.
struct Sqlite {
    _directory: tempfile::TempDir,
    path: PathBuf,
}

fn sqlite_path() -> Sqlite {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-tasks-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    Sqlite {
        _directory: directory,
        path,
    }
}

async fn sqlite(path: &Sqlite) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(&path.path, Default::default())
            .await
            .expect("the storage opens"),
    )
}

/// `value` with its numbers as JavaScript writes them, so `2000.0` equals `2000`.
fn js_of<T: serde::Serialize>(value: &T) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(&serde_json::to_value(value).unwrap())).unwrap()
}

fn handler<F, Fut>(f: F) -> Handler
where
    F: Fn(TaskRecord, Runtime, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |task, runtime, phase_context| f(task, runtime, phase_context).boxed())
}

/// `runtime.commit(() => next, ctx)`.
async fn commit_next(
    runtime: &Runtime,
    commit_context: &Context,
    next: NextTaskState,
) -> Result<(), AbortReason> {
    runtime
        .commit(
            Box::new(move |_tx, _current| async move { Ok(Some(next)) }.boxed()),
            commit_context,
            None,
        )
        .await
}

fn running(checkpoint: JsonValue) -> NextTaskState {
    NextTaskState::Running { checkpoint }
}

fn define(
    name: &str,
    version: u32,
    initial: &str,
    phases: Vec<(&str, Handler)>,
    abort: Handler,
    migrate: Option<TaskMigrate<JsonValue, JsonValue>>,
) -> JsonTask {
    let initial = initial.to_owned();
    let phases: IndexMap<String, Handler> = phases
        .into_iter()
        .map(|(name, handler)| (name.to_owned(), handler))
        .collect();
    define_task(TaskDefinition {
        name: name.to_owned(),
        version,
        initial: Arc::new(move |_| Ok(json!({ "phase": initial }))),
        phases,
        abort,
        migrate,
        hooks: None,
    })
    .expect("a valid task")
}

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// `harness.commit(change, context)`; the commit takes its place on the line at the call.
fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
}

async fn create_in(harness: &dyn Harness, task: &JsonTask) -> TaskId {
    let root = harness.root(&context(), None).await.unwrap();
    let task = task.clone();
    commit(root.as_ref(), move |tx| {
        async move {
            tx.create_task(
                &task,
                JsonValue::Null,
                TaskOptions::new(TaskOwnership::Conversation),
            )
            .await
        }
        .boxed()
    })
    .await
    .unwrap()
}

fn tasks(tasks: &[&JsonTask]) -> Vec<AnyTask> {
    tasks
        .iter()
        .map(|task| AnyTask::new((*task).clone()))
        .collect()
}

async fn open(storage: Arc<dyn Storage>, list: &[&JsonTask]) -> OpenedTasks {
    open_tasks(storage, tasks(list), OpenTasksOptions::default())
        .await
        .unwrap()
}

async fn get_task(harness: &dyn Harness, id: TaskId) -> Option<TaskRecord> {
    harness.get_task(id, &context()).await.unwrap()
}

async fn task_json(harness: &dyn Harness, id: TaskId) -> JsonValue {
    js_of(&get_task(harness, id).await.expect("the task"))
}

async fn outcome(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let receipt = harness.wait_for_task(id, &context()).await.unwrap();
    js_of(&receipt)["state"]["outcome"].clone()
}

fn status(record: &Option<TaskRecord>) -> Option<TaskStatus> {
    record.as_ref().map(|record| record.state.status())
}

fn strings(log: &Mutex<Vec<String>>) -> Vec<String> {
    log.lock().clone()
}

fn push(log: &Mutex<Vec<String>>, text: &str) {
    log.lock().push(text.to_owned());
}

/// Fake external service whose operations are idempotent by request key.
#[derive(Default)]
struct TransferService {
    applied: Mutex<HashMap<String, f64>>,
    calls: AtomicUsize,
}

impl TransferService {
    async fn apply(&self, key: &str, amount: f64) -> f64 {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self
            .applied
            .lock()
            .entry(key.to_owned())
            .or_insert(amount * 10.0)
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

/// Intent/effect/outcome task: `prepare` commits the intent, `apply` performs the effect and commits the outcome.
/// While `interrupt` is set, the first `apply` blocks after the effect until the invocation is signalled.
fn transfer_task(service: Arc<TransferService>, interrupt: Arc<AtomicBool>) -> JsonTask {
    define(
        "test.transfer",
        1,
        "prepare",
        vec![
            (
                "prepare",
                handler(|task, runtime, ctx| async move {
                    runtime
                        .memo_or("requested", task.input["amount"].clone(), &ctx)
                        .await?;
                    let key = format!("transfer-{}", task.id);
                    commit_next(
                        &runtime,
                        &ctx,
                        running(json!({ "phase": "apply", "key": key })),
                    )
                    .await
                }),
            ),
            (
                "apply",
                handler(move |task, runtime, ctx| {
                    let (service, interrupt) = (service.clone(), interrupt.clone());
                    async move {
                        let key = task.state.checkpoint().unwrap()["key"]
                            .as_str()
                            .unwrap()
                            .to_owned();
                        let amount = task.input["amount"].as_f64().unwrap();
                        let receipt = service.apply(&key, amount).await;
                        if interrupt.swap(false, Ordering::SeqCst) {
                            aborted::<()>(runtime.signal()).await?;
                        }
                        commit_next(&runtime, &ctx, completed(json!({ "receipt": receipt }))).await
                    }
                }),
            ),
        ],
        handler(|_task, runtime, ctx| async move {
            commit_next(&runtime, &ctx, aborted_without_reason()).await
        }),
        None,
    )
}

/// A migration that throws or returns its record, given as `migrate`.
type Migrate =
    Arc<dyn Fn(JsonValue, JsonValue, u32) -> Result<JsonValue, AbortReason> + Send + Sync>;

/// A versioned one-phase task that completes with `result`, optionally migrating older records.
fn versioned(version: u32, result: &str, migrate: Option<Migrate>) -> JsonTask {
    let (done, stopped) = (result.to_owned(), result.to_owned());
    define(
        "test.versioned",
        version,
        "run",
        vec![(
            "run",
            handler(move |_task, runtime, ctx| {
                let done = done.clone();
                async move { commit_next(&runtime, &ctx, completed(json!(done))).await }
            }),
        )],
        handler(move |_task, runtime, ctx| {
            let stopped = stopped.clone();
            async move { commit_next(&runtime, &ctx, aborted_with(&stopped)).await }
        }),
        migrate.map(|migrate| {
            Arc::new(move |input, checkpoint, from_version| {
                let checkpoint = migrate(input, checkpoint, from_version)?;
                Ok(TaskMigration {
                    input: JsonValue::Null,
                    checkpoint,
                })
            }) as TaskMigrate<JsonValue, JsonValue>
        }),
    )
}

fn no_abort() -> Handler {
    handler(|_task, _runtime, _ctx| async { Ok(()) })
}

mod task_recovery {
    use super::*;

    #[tokio::test]
    async fn resumes_an_intent_effect_outcome_task_interrupted_after_its_intent_across_close_and_reopen()
     {
        let path = sqlite_path();
        let service = Arc::new(TransferService::default());
        let transfer = transfer_task(service.clone(), Arc::new(AtomicBool::new(true)));

        let first = open(sqlite(&path).await, &[&transfer]).await;
        let root = first.harness.root(&context(), None).await.unwrap();
        let created = transfer.clone();
        let id = commit(root.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &created,
                    json!({ "amount": 7 }),
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        first.harness.resume().unwrap();
        eventually(|| service.calls() == 1).await;
        first.harness.close(&context()).await.unwrap();

        let second = open(sqlite(&path).await, &[&transfer]).await;
        // Open reconciled `running` to `pending` and kept the checkpoint and memos; nothing ran yet.
        assert_match_object(
            &task_json(second.harness.as_ref(), id).await,
            &json!({
                "abortRequested": false,
                "memos": { "requested": 7 },
                "state": { "status": "pending", "checkpoint": { "phase": "apply", "key": format!("transfer-{id}") } },
            }),
        );
        assert_eq!(service.calls(), 1);
        second.harness.resume().unwrap();
        let receipt = second.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            js_of(&receipt)["state"]["outcome"],
            json!({ "status": "completed", "result": { "receipt": 70 } })
        );
        assert_eq!(service.calls(), 2);
        assert_eq!(service.applied.lock().len(), 1);
        second.harness.close(&context()).await.unwrap();

        let third = open(sqlite(&path).await, &[&transfer]).await;
        assert_eq!(task_json(third.harness.as_ref(), id).await, js_of(&receipt));
        third.harness.close(&context()).await.unwrap();
    }

    // #10549
    #[tokio::test]
    async fn keeps_a_task_s_startedat_across_close_and_reopen_and_stamps_endedat_when_it_settles() {
        let path = sqlite_path();
        let service = Arc::new(TransferService::default());
        let transfer = transfer_task(service.clone(), Arc::new(AtomicBool::new(true)));
        let clock = Arc::new(Mutex::new(2_000.0));
        let now = {
            let clock = clock.clone();
            move || -> OpenTasksOptions {
                let clock = clock.clone();
                OpenTasksOptions {
                    now: Some(Arc::new(move || *clock.lock())),
                    ..Default::default()
                }
            }
        };

        let first = open_tasks(sqlite(&path).await, tasks(&[&transfer]), now())
            .await
            .unwrap();
        let root = first.harness.root(&context(), None).await.unwrap();
        let created = transfer.clone();
        let id = commit(root.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &created,
                    json!({ "amount": 7 }),
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        first.harness.resume().unwrap();
        eventually(|| service.calls() == 1).await;
        *clock.lock() = 3_000.0;
        first.harness.close(&context()).await.unwrap();

        *clock.lock() = 9_000.0;
        let second = open_tasks(sqlite(&path).await, tasks(&[&transfer]), now())
            .await
            .unwrap();
        let reopened = get_task(second.harness.as_ref(), id).await.unwrap();
        assert_eq!(
            (
                reopened.state.status(),
                reopened.started_at,
                reopened.ended_at
            ),
            (TaskStatus::Pending, Some(2_000.0), None)
        );
        second.harness.resume().unwrap();
        let receipt = second.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            (receipt.started_at, receipt.ended_at),
            (Some(2_000.0), Some(9_000.0))
        );
        second.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_abort_work_after_close_at_every_direct_task_abort_stage() {
        let path = sqlite_path();
        let log: Arc<Mutex<Vec<String>>> = Arc::default();
        let abort_gate = Arc::new(AtomicBool::new(true));
        let abort_reached = deferred::<()>();
        let run_release = deferred::<()>();
        let abortable = {
            let (log, release) = (log.clone(), run_release.clone());
            let (abort_log, gate, reached) =
                (log.clone(), abort_gate.clone(), abort_reached.clone());
            define(
                "test.abortable",
                1,
                "run",
                vec![(
                    "run",
                    handler(move |_task, _runtime, _ctx| {
                        let (log, release) = (log.clone(), release.clone());
                        async move {
                            push(&log, "run");
                            // Ignores the abort signal until released, so the mark is durable while the run is active.
                            let _ = release.promise.await;
                            Ok(())
                        }
                    }),
                )],
                handler(move |_task, runtime, ctx| {
                    let (log, gate, reached) = (abort_log.clone(), gate.clone(), reached.clone());
                    async move {
                        push(&log, "abort");
                        if gate.load(Ordering::SeqCst) {
                            reached.resolve(());
                            aborted::<()>(runtime.signal()).await?;
                        }
                        commit_next(&runtime, &ctx, aborted_with("stop")).await
                    }
                }),
                None,
            )
        };

        // Stage 1: the mark is committed while the run invocation is still active.
        let opened = open(sqlite(&path).await, &[&abortable]).await;
        let id = create_in(opened.harness.as_ref(), &abortable).await;
        opened.harness.resume().unwrap();
        eventually(|| log.lock().len() == 1).await;
        let aborting = tokio::spawn(opened.harness.abort_task(id, &context()));
        while !get_task(opened.harness.as_ref(), id)
            .await
            .is_some_and(|task| task.abort_requested)
        {
            flush().await;
        }
        let closing = tokio::spawn(opened.harness.close(&context()));
        run_release.resolve(());
        closing.await.unwrap().unwrap();
        assert_eq!(aborting.await.unwrap().unwrap(), AbortTaskResult::Marked);
        assert_eq!(strings(&log), ["run"]);

        // Stage 2: reopen dispatches the abort invocation, never the run; close while it is active.
        let opened = open(sqlite(&path).await, &[&abortable]).await;
        assert_match_object(
            &task_json(opened.harness.as_ref(), id).await,
            &json!({ "abortRequested": true, "state": { "status": "pending" } }),
        );
        opened.harness.resume().unwrap();
        abort_reached.promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        assert_eq!(strings(&log), ["run", "abort"]);

        // Stage 3: a fresh abort invocation settles the task.
        abort_gate.store(false, Ordering::SeqCst);
        let opened = open(sqlite(&path).await, &[&abortable]).await;
        opened.harness.resume().unwrap();
        assert_eq!(
            outcome(opened.harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "stop" })
        );
        opened.harness.close(&context()).await.unwrap();
        assert_eq!(strings(&log), ["run", "abort", "abort"]);

        // Stage 4: the terminal receipt survives reopen and nothing runs again.
        let opened = open(sqlite(&path).await, &[&abortable]).await;
        opened.harness.resume().unwrap();
        flush().await;
        assert_eq!(
            opened.harness.abort_task(id, &context()).await.unwrap(),
            AbortTaskResult::Terminal
        );
        opened.harness.close(&context()).await.unwrap();
        assert_eq!(strings(&log), ["run", "abort", "abort"]);
    }
}

/// Crash simulation: the crashed Harness is abandoned without close, its held storage commit never lands, and its
/// blocked handlers never return. A new Harness then opens the same storage.
mod task_crash_recovery {
    use super::*;

    type Log = Arc<Mutex<Vec<String>>>;

    /// A task whose run ignores its signal and whose abort handler blocks while `block_abort` is set.
    fn crash_task(log: &Log, block_abort: bool) -> JsonTask {
        let (run_log, abort_log) = (log.clone(), log.clone());
        define(
            "test.crash",
            1,
            "run",
            vec![(
                "run",
                handler(move |_task, _runtime, _ctx| {
                    let log = run_log.clone();
                    async move {
                        push(&log, "run");
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                }),
            )],
            handler(move |_task, runtime, ctx| {
                let log = abort_log.clone();
                async move {
                    push(&log, "abort");
                    if block_abort {
                        std::future::pending::<()>().await;
                    }
                    commit_next(&runtime, &ctx, aborted_with("recovered")).await
                }
            }),
            None,
        )
    }

    async fn recover(storage: &Arc<ControlledStorage>, log: &Log) -> (Arc<dyn Harness>, TaskId) {
        storage.crash();
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&crash_task(log, false)]).await;
        let page = harness_commit(harness.as_ref(), |tx| {
            async move {
                tx.scan_tasks(
                    TaskQuery {
                        kind: Some("test.crash".to_owned()),
                        ..Default::default()
                    },
                    1,
                    None,
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        let id = page.items[0].id;
        (harness, id)
    }

    async fn crashed_run(log: &Log) -> (Arc<ControlledStorage>, Arc<dyn Harness>, TaskId) {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&crash_task(log, true)]).await;
        let id = create_in(harness.as_ref(), &crash_task(log, true)).await;
        harness.resume().unwrap();
        eventually(|| log.lock().len() == 1).await;
        (storage, harness, id)
    }

    #[tokio::test]
    async fn crash_while_the_mark_commit_is_in_storage_the_run_resumes() {
        let log: Log = Arc::default();
        let (storage, harness, id) = crashed_run(&log).await;
        let held = storage.hold_commits();
        tokio::spawn(harness.abort_task(id, &context()));
        held.entered().await;
        let (recovered, _) = recover(&storage, &log).await;
        assert_match_object(
            &task_json(recovered.as_ref(), id).await,
            &json!({ "abortRequested": false, "state": { "status": "pending" } }),
        );
        recovered.resume().unwrap();
        eventually(|| log.lock().len() == 2).await;
        assert_eq!(strings(&log), ["run", "run"]);
    }

    #[tokio::test]
    async fn crash_after_the_mark_before_the_run_joins_only_the_abort_handler_runs() {
        let log: Log = Arc::default();
        let (storage, harness, id) = crashed_run(&log).await;
        // The run ignores its signal, so abortTask never finishes joining it.
        let joined = Arc::new(AtomicBool::new(false));
        let aborting = harness.abort_task(id, &context());
        let set = joined.clone();
        tokio::spawn(async move {
            // Upstream's `.then`: only a resolved abortTask counts as joined.
            if aborting.await.is_ok() {
                set.store(true, Ordering::SeqCst);
            }
        });
        while !get_task(harness.as_ref(), id)
            .await
            .is_some_and(|task| task.abort_requested)
        {
            flush().await;
        }
        flush().await;
        assert!(!joined.load(Ordering::SeqCst));
        let (recovered, _) = recover(&storage, &log).await;
        assert_match_object(
            &task_json(recovered.as_ref(), id).await,
            &json!({ "abortRequested": true, "state": { "status": "pending" } }),
        );
        recovered.resume().unwrap();
        assert_eq!(
            outcome(recovered.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "recovered" })
        );
        assert_eq!(strings(&log), ["run", "abort"]);
        recovered.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn crash_while_the_abort_handler_runs_a_fresh_abort_invocation_settles_the_task() {
        let log: Log = Arc::default();
        let storage = Arc::new(ControlledStorage::new());
        let crash = crash_task(&log, true);
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&crash]).await;
        let id = create_in(harness.as_ref(), &crash).await;
        harness.abort_task(id, &context()).await.unwrap();
        harness.resume().unwrap();
        eventually(|| log.lock().len() == 1).await;
        assert_eq!(strings(&log), ["abort"]);
        assert_match_object(
            &task_json(harness.as_ref(), id).await,
            &json!({ "state": { "status": "running" } }),
        );
        let (recovered, _) = recover(&storage, &log).await;
        recovered.resume().unwrap();
        assert_eq!(
            outcome(recovered.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "recovered" })
        );
        assert_eq!(strings(&log), ["abort", "abort"]);
        recovered.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn crash_while_the_abort_outcome_is_in_storage_the_abort_handler_runs_again() {
        let log: Log = Arc::default();
        let storage = Arc::new(ControlledStorage::new());
        let reached = deferred::<()>();
        let proceed = deferred::<()>();
        let crash = {
            let (log, reached, proceed) = (log.clone(), reached.clone(), proceed.clone());
            define(
                "test.crash",
                1,
                "run",
                vec![("run", handler(|_task, _runtime, _ctx| async { Ok(()) }))],
                handler(move |_task, runtime, ctx| {
                    let (log, reached, proceed) = (log.clone(), reached.clone(), proceed.clone());
                    async move {
                        push(&log, "abort");
                        reached.resolve(());
                        let _ = proceed.promise.await;
                        commit_next(&runtime, &ctx, aborted_with("lost")).await
                    }
                }),
                None,
            )
        };
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&crash]).await;
        let id = create_in(harness.as_ref(), &crash).await;
        harness.abort_task(id, &context()).await.unwrap();
        harness.resume().unwrap();
        reached.promise.clone().await.unwrap();
        let held = storage.hold_commits();
        proceed.resolve(());
        held.entered().await;
        let (recovered, _) = recover(&storage, &log).await;
        recovered.resume().unwrap();
        assert_eq!(
            outcome(recovered.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "recovered" })
        );
        assert_eq!(strings(&log), ["abort", "abort"]);
        recovered.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn crash_after_the_terminal_outcome_nothing_runs_again() {
        let log: Log = Arc::default();
        let storage = Arc::new(ControlledStorage::new());
        let crash = crash_task(&log, false);
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&crash]).await;
        let id = create_in(harness.as_ref(), &crash).await;
        harness.abort_task(id, &context()).await.unwrap();
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        let (recovered, _) = recover(&storage, &log).await;
        recovered.resume().unwrap();
        flush().await;
        assert_eq!(strings(&log), ["abort"]);
        assert_eq!(
            task_json(recovered.as_ref(), id).await["state"],
            json!({ "status": "terminal", "outcome": { "status": "aborted", "reason": "recovered" } })
        );
        recovered.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn crash_while_the_reservation_commit_is_in_storage_the_task_is_still_pending() {
        let log: Log = Arc::default();
        let storage = Arc::new(ControlledStorage::new());
        let crash = crash_task(&log, false);
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&crash]).await;
        let id = create_in(harness.as_ref(), &crash).await;
        let held = storage.hold_commits();
        harness.resume().unwrap();
        held.entered().await;
        let (recovered, _) = recover(&storage, &log).await;
        assert_eq!(
            status(&get_task(recovered.as_ref(), id).await),
            Some(TaskStatus::Pending)
        );
        assert!(strings(&log).is_empty());
        recovered.abort_task(id, &context()).await.unwrap();
        recovered.resume().unwrap();
        recovered.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(strings(&log), ["abort"]);
        recovered.close(&context()).await.unwrap();
    }
}

mod blocked_tasks {
    use super::*;

    #[tokio::test]
    async fn keeps_a_task_with_a_missing_definition_pending_and_live_for_idle_waits_until_registration()
     {
        let v1 = versioned(1, "v1", None);
        let OpenedTasks {
            harness, registry, ..
        } = open(Arc::new(MemoryStorage::new()), &[]).await;
        let id = create_in(harness.as_ref(), &v1).await;
        harness.resume().unwrap();
        flush().await;
        assert_eq!(
            status(&get_task(harness.as_ref(), id).await),
            Some(TaskStatus::Pending)
        );
        let idle = tokio::spawn(harness.wait_for_idle(&context()));
        flush().await;
        add_task(&registry, AnyTask::new(v1), None);
        idle.await.unwrap().unwrap();
        assert_eq!(
            task_json(harness.as_ref(), id).await["state"],
            json!({ "status": "terminal", "outcome": { "status": "completed", "result": "v1" } })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_task_stored_by_a_newer_version_pending_until_a_fitting_definition_is_registered()
     {
        let registry = create_registry::<ToolRegistration>();
        add_task(&registry, AnyTask::new(versioned(1, "old", None)), None);
        let OpenedTasks { harness, .. } = open_tasks(
            Arc::new(MemoryStorage::new()),
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let id = create_in(harness.as_ref(), &versioned(2, "new", None)).await;
        harness.resume().unwrap();
        flush().await;
        assert_eq!(
            status(&get_task(harness.as_ref(), id).await),
            Some(TaskStatus::Pending)
        );
        // The same extension name replaces the old one in place.
        add_task(&registry, AnyTask::new(versioned(2, "new", None)), None);
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "completed", "result": "new" })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn migrates_at_reservation_leaves_the_record_unchanged_when_migration_fails_and_retries_only_for_a_new_definition()
     {
        let path = sqlite_path();
        let opened = open(sqlite(&path).await, &[]).await;
        let id = create_in(opened.harness.as_ref(), &versioned(1, "v1", None)).await;
        opened.harness.close(&context()).await.unwrap();

        let registry = create_registry::<ToolRegistration>();
        let failures = Arc::new(AtomicUsize::new(0));
        let counted = failures.clone();
        add_task(
            &registry,
            AnyTask::new(versioned(
                2,
                "v2",
                Some(Arc::new(move |_, _, _| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Err(plain_error("cannot migrate"))
                })),
            )),
            None,
        );
        let opened = open_tasks(
            sqlite(&path).await,
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        opened.harness.resume().unwrap();
        eventually(|| opened.reports.lock().len() == 1).await;
        // An unrelated registry change wakes the scheduler without retrying the same failed definition.
        add_tool(&registry, tool("unrelated", Some("unrelated")), None);
        flush().await;
        assert_eq!(failures.load(Ordering::SeqCst), 1);
        assert_eq!(opened.reports.lock().len(), 1);
        assert!(message(&opened.reports.lock()[0]).contains("cannot migrate"));
        assert_match_object(
            &task_json(opened.harness.as_ref(), id).await,
            &json!({ "version": 1, "state": { "status": "pending", "checkpoint": { "phase": "run" } } }),
        );

        let migrations: Arc<Mutex<Vec<u32>>> = Arc::default();
        let seen = migrations.clone();
        // The same extension name replaces the old one in place.
        add_task(
            &registry,
            AnyTask::new(versioned(
                2,
                "v2",
                Some(Arc::new(move |_input, checkpoint, from_version| {
                    seen.lock().push(from_version);
                    Ok(checkpoint)
                })),
            )),
            None,
        );
        let receipt = opened.harness.wait_for_task(id, &context()).await.unwrap();
        assert_match_object(
            &js_of(&receipt),
            &json!({ "version": 2, "state": { "outcome": { "status": "completed", "result": "v2" } } }),
        );
        assert_eq!(*migrations.lock(), [1]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn blocks_an_older_record_whose_newer_definition_has_no_migration() {
        let path = sqlite_path();
        let opened = open(sqlite(&path).await, &[]).await;
        let id = create_in(opened.harness.as_ref(), &versioned(1, "v1", None)).await;
        opened.harness.close(&context()).await.unwrap();
        let opened = open(sqlite(&path).await, &[&versioned(2, "v2", None)]).await;
        opened.harness.resume().unwrap();
        eventually(|| opened.reports.lock().len() == 1).await;
        assert!(message(&opened.reports.lock()[0]).contains("has no migration from 1"));
        assert_match_object(
            &task_json(opened.harness.as_ref(), id).await,
            &json!({ "version": 1, "state": { "status": "pending" } }),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_an_aborted_blocked_task_as_orphaned_and_retires_its_documents() {
        let scratch = define_doc(DocDefinition::<JsonValue> {
            common: CommonDocDefinition {
                kind: "test.orphan-scratch".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: DocumentSemantics::Task,
            initial: Arc::new(|| Ok(Json::from(json!({ "n": 0 })))),
            _value: std::marker::PhantomData,
        })
        .unwrap()
        .erased();
        let OpenedTasks { harness, .. } = open(Arc::new(MemoryStorage::new()), &[]).await;
        let root = harness.root(&context(), None).await.unwrap();
        let (task, token) = (versioned(1, "x", None), scratch.clone());
        let id = commit(root.as_ref(), move |tx| {
            async move {
                let created = tx
                    .create_task(
                        &task,
                        JsonValue::Null,
                        TaskOptions::new(TaskOwnership::Conversation),
                    )
                    .await?;
                tx.doc(&token, DocArgs::owned(created), None)
                    .await?
                    .set("n", Json::from(json!(1)))
                    .map_err(AbortReason::error)?;
                Ok(created)
            }
            .boxed()
        })
        .await
        .unwrap();
        // Before resume: the marking commit settles the blocked task directly.
        assert_eq!(
            harness.abort_task(id, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(
            task_json(harness.as_ref(), id).await["state"],
            json!({ "status": "terminal", "outcome": { "status": "orphaned", "reason": "missing_task" } })
        );
        assert!(
            harness
                .snapshot(&scratch, DocArgs::owned(id), &context())
                .await
                .unwrap()
                .is_none()
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn orphans_a_marked_task_whose_definition_disappeared_while_its_run_was_active() {
        let reached = deferred::<()>();
        let running_task = {
            let reached = reached.clone();
            define(
                "test.vanishing",
                1,
                "run",
                vec![(
                    "run",
                    handler(move |_task, runtime, _ctx| {
                        let reached = reached.clone();
                        async move {
                            reached.resolve(());
                            aborted::<()>(runtime.signal()).await
                        }
                    }),
                )],
                handler(|_task, _runtime, _ctx| async { Err(plain_error("must not run")) }),
                None,
            )
        };
        let registry = create_registry::<ToolRegistration>();
        let registration = add_task(&registry, AnyTask::new(running_task.clone()), None);
        let OpenedTasks { harness, .. } = open_tasks(
            Arc::new(MemoryStorage::new()),
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let id = create_in(harness.as_ref(), &running_task).await;
        harness.resume().unwrap();
        reached.promise.clone().await.unwrap();
        registration.dispose();
        // An active run means the mark does not orphan directly; the scheduler orphans once the run has ended.
        assert_eq!(
            harness.abort_task(id, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "orphaned", "reason": "missing_task" })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn orphans_a_reopened_abort_marked_task_without_a_definition_once_scheduling_resumes() {
        let path = sqlite_path();
        let x = versioned(1, "x", None);
        let opened = open(sqlite(&path).await, &[&x]).await;
        let id = create_in(opened.harness.as_ref(), &x).await;
        assert_eq!(
            opened.harness.abort_task(id, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        opened.harness.close(&context()).await.unwrap();

        let opened = open(sqlite(&path).await, &[]).await;
        assert_match_object(
            &task_json(opened.harness.as_ref(), id).await,
            &json!({ "abortRequested": true, "state": { "status": "pending" } }),
        );
        let idle = tokio::spawn(opened.harness.wait_for_idle(&context()));
        opened.harness.resume().unwrap();
        idle.await.unwrap().unwrap();
        assert_eq!(
            task_json(opened.harness.as_ref(), id).await["state"],
            json!({ "status": "terminal", "outcome": { "status": "orphaned", "reason": "missing_task" } })
        );
        opened.harness.close(&context()).await.unwrap();
    }
}

mod definition_handover {
    use super::*;

    type Log = Arc<Mutex<Vec<String>>>;

    #[derive(Clone, Default)]
    struct Gates {
        a: Option<Promise<()>>,
        b: Option<Promise<()>>,
        on_end: Option<Arc<dyn Fn() + Send + Sync>>,
    }

    #[derive(Default)]
    struct HandoverOptions {
        gates: Option<Gates>,
        migrate: Option<Migrate>,
    }

    fn handover_task(label: &str, version: u32, log: &Log, options: HandoverOptions) -> JsonTask {
        let gates = options.gates.unwrap_or_default();
        let advance = |phase: &'static str, next: &'static str| -> Handler {
            let (label, log, gates) = (label.to_owned(), log.clone(), gates.clone());
            handler(move |_task, runtime, ctx| {
                let (label, log, gates) = (label.clone(), log.clone(), gates.clone());
                async move {
                    push(&log, &format!("{label}:{phase} start"));
                    let gate = if phase == "a" { gates.a } else { gates.b };
                    if let Some(gate) = gate {
                        let _ = gate.await;
                    }
                    commit_next(&runtime, &ctx, running(json!({ "phase": next }))).await?;
                    // Leave room for a wrongly dispatched successor before this invocation ends.
                    flush().await;
                    if let Some(on_end) = &gates.on_end {
                        on_end();
                    }
                    push(&log, &format!("{label}:{phase} end"));
                    Ok(())
                }
            })
        };
        let (c_label, c_log) = (label.to_owned(), log.clone());
        let (abort_label, abort_log) = (label.to_owned(), log.clone());
        define(
            "test.handover",
            version,
            "a",
            vec![
                ("a", advance("a", "b")),
                ("b", advance("b", "c")),
                (
                    "c",
                    handler(move |_task, runtime, ctx| {
                        let (label, log) = (c_label.clone(), c_log.clone());
                        async move {
                            push(&log, &format!("{label}:c"));
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }
                    }),
                ),
            ],
            handler(move |_task, runtime, ctx| {
                let (label, log) = (abort_label.clone(), abort_log.clone());
                async move {
                    push(&log, &format!("{label}:abort"));
                    commit_next(&runtime, &ctx, aborted_with(&label)).await
                }
            }),
            options.migrate.map(|migrate| {
                Arc::new(move |input, checkpoint, from_version| {
                    let checkpoint = migrate(input, checkpoint, from_version)?;
                    Ok(TaskMigration {
                        input: JsonValue::Null,
                        checkpoint,
                    })
                }) as TaskMigrate<JsonValue, JsonValue>
            }),
        )
    }

    struct Started {
        opened: OpenedTasks,
        old: crate::harness_support::Installed,
        id: TaskId,
    }

    async fn start_handover(
        log: &Log,
        gates: Gates,
        storage: Option<Arc<dyn Storage>>,
        version: Option<u32>,
    ) -> Started {
        let storage = storage.unwrap_or_else(|| Arc::new(MemoryStorage::new()));
        let version = version.unwrap_or(1);
        let registry = create_registry::<ToolRegistration>();
        let old = add_task(
            &registry,
            AnyTask::new(handover_task(
                "old",
                version,
                log,
                HandoverOptions {
                    gates: Some(gates),
                    migrate: None,
                },
            )),
            None,
        );
        let opened = open_tasks(
            storage,
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let id = create_in(
            opened.harness.as_ref(),
            &handover_task("old", version, log, HandoverOptions::default()),
        )
        .await;
        opened.harness.resume().unwrap();
        eventually(|| log.lock().len() == 1).await;
        Started { opened, old, id }
    }

    fn gate_a(gate: &crate::task_support::Deferred) -> Gates {
        Gates {
            a: Some(gate.promise.clone()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn hands_over_at_the_next_phase_boundary_to_a_same_version_replacement_without_overlap() {
        let log: Log = Arc::default();
        let gate = deferred::<()>();
        let Started { opened, id, .. } = start_handover(&log, gate_a(&gate), None, None).await;
        // The same extension name replaces the old one in place.
        add_task(
            &opened.registry,
            AnyTask::new(handover_task("new", 1, &log, HandoverOptions::default())),
            None,
        );
        gate.resolve(());
        opened.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            strings(&log),
            [
                "old:a start",
                "old:a end",
                "new:b start",
                "new:b end",
                "new:c"
            ]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_memos_across_a_handover() {
        let log: Log = Arc::default();
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        let memo_task = |label: &str| -> JsonTask {
            let (gate, reached) = (gate.clone(), reached.clone());
            let (a_label, b_label, log) = (label.to_owned(), label.to_owned(), log.clone());
            define(
                "test.handover-memo",
                1,
                "a",
                vec![
                    (
                        "a",
                        handler(move |_task, runtime, ctx| {
                            let (label, gate, reached) =
                                (a_label.clone(), gate.clone(), reached.clone());
                            async move {
                                runtime.memo_or("picked", json!(label), &ctx).await?;
                                reached.resolve(());
                                let _ = gate.promise.await;
                                commit_next(&runtime, &ctx, running(json!({ "phase": "b" }))).await
                            }
                        }),
                    ),
                    (
                        "b",
                        handler(move |_task, runtime, ctx| {
                            let (label, log) = (b_label.clone(), log.clone());
                            async move {
                                // The candidate loses to the memo the old definition stored.
                                let picked = runtime.memo_or("picked", json!(label), &ctx).await?;
                                push(&log, &format!("{label}:b {}", picked.as_str().unwrap()));
                                commit_next(&runtime, &ctx, completed(picked)).await
                            }
                        }),
                    ),
                ],
                no_abort(),
                None,
            )
        };
        let registry = create_registry::<ToolRegistration>();
        add_task(&registry, AnyTask::new(memo_task("old")), None);
        let OpenedTasks { harness, .. } = open_tasks(
            Arc::new(MemoryStorage::new()),
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let id = create_in(harness.as_ref(), &memo_task("old")).await;
        harness.resume().unwrap();
        reached.promise.clone().await.unwrap();
        add_task(&registry, AnyTask::new(memo_task("new")), None);
        gate.resolve(());
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "completed", "result": "old" })
        );
        assert_eq!(strings(&log), ["new:b old"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn hands_over_to_a_newer_version_with_a_migration() {
        let log: Log = Arc::default();
        let gate = deferred::<()>();
        let Started { opened, id, .. } = start_handover(&log, gate_a(&gate), None, None).await;
        // The same extension name replaces the old one in place.
        add_task(
            &opened.registry,
            AnyTask::new(handover_task(
                "v2",
                2,
                &log,
                HandoverOptions {
                    gates: None,
                    migrate: Some(Arc::new(|_, _, _| Ok(json!({ "phase": "c" })))),
                },
            )),
            None,
        );
        gate.resolve(());
        let receipt = opened.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(receipt.version, 2);
        assert_eq!(strings(&log), ["old:a start", "old:a end", "v2:c"]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn hands_over_to_a_newer_version_whose_migration_fails_and_leaves_the_task_blocked() {
        let log: Log = Arc::default();
        let gate = deferred::<()>();
        let Started { opened, id, .. } = start_handover(&log, gate_a(&gate), None, None).await;
        // The same extension name replaces the old one in place.
        add_task(
            &opened.registry,
            AnyTask::new(handover_task(
                "broken",
                2,
                &log,
                HandoverOptions {
                    gates: None,
                    migrate: Some(Arc::new(|_, _, _| Err(plain_error("broken migration")))),
                },
            )),
            None,
        );
        gate.resolve(());
        eventually(|| opened.infos.lock().len() == 1).await;
        assert_match_object(
            &serde_json::to_value(&*opened.infos.lock()).unwrap(),
            &json!([{ "kind": "migration_failed", "task": { "id": id } }]),
        );
        flush().await;
        assert_match_object(
            &task_json(opened.harness.as_ref(), id).await,
            &json!({ "version": 1, "state": { "status": "pending", "checkpoint": { "phase": "b" } } }),
        );
        assert_eq!(strings(&log), ["old:a start", "old:a end"]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_running_under_the_old_definition_when_the_replacement_is_missing_or_cannot_take_the_task()
     {
        let log: Log = Arc::default();
        let gate_a = deferred::<()>();
        let gate_b = deferred::<()>();
        let Started { opened, old, id } = start_handover(
            &log,
            Gates {
                a: Some(gate_a.promise.clone()),
                b: Some(gate_b.promise.clone()),
                on_end: None,
            },
            None,
            None,
        )
        .await;
        old.dispose();
        gate_a.resolve(());
        eventually(|| log.lock().iter().any(|line| line == "old:b start")).await;
        // A newer definition without a migration cannot take the task either.
        add_task(
            &opened.registry,
            AnyTask::new(handover_task(
                "unmigratable",
                2,
                &log,
                HandoverOptions::default(),
            )),
            None,
        );
        gate_b.resolve(());
        opened.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            strings(&log),
            [
                "old:a start",
                "old:a end",
                "old:b start",
                "old:b end",
                "old:c"
            ]
        );
        assert_match_object(
            &serde_json::to_value(&*opened.infos.lock()).unwrap(),
            &json!([
                { "kind": "task_outdated", "task": { "id": id }, "reason": "missing_task" },
                { "kind": "task_outdated", "task": { "id": id }, "reason": "migration_failed" },
            ]),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_replacement_older_than_the_running_task_as_task_too_old_and_keeps_the_old_definition()
     {
        let log: Log = Arc::default();
        let gate = deferred::<()>();
        let Started { opened, id, .. } = start_handover(
            &log,
            gate_a(&gate),
            Some(Arc::new(MemoryStorage::new())),
            Some(2),
        )
        .await;
        // The same extension name replaces the running definition with an older version.
        add_task(
            &opened.registry,
            AnyTask::new(handover_task("older", 1, &log, HandoverOptions::default())),
            None,
        );
        gate.resolve(());
        opened.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            strings(&log),
            [
                "old:a start",
                "old:a end",
                "old:b start",
                "old:b end",
                "old:c"
            ]
        );
        assert_match_object(
            &serde_json::to_value(&*opened.infos.lock()).unwrap(),
            &json!([{ "kind": "task_outdated", "task": { "id": id }, "reason": "task_too_old" }]),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_runtime_commit_of_the_old_invocation_queued_behind_its_handover_commit() {
        let log: Log = Arc::default();
        let gate = deferred::<()>();
        let storage = Arc::new(ControlledStorage::new());
        let held: Arc<Mutex<Option<Arc<Gate>>>> = Arc::default();
        let old_runtime: Arc<Mutex<Option<Runtime>>> = Arc::default();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let registry = create_registry::<ToolRegistration>();
        let old = {
            let (gate, storage, held) = (gate.clone(), storage.clone(), held.clone());
            let (old_runtime, harness_ref) = (old_runtime.clone(), harness_ref.clone());
            define(
                "test.handover",
                1,
                "a",
                vec![
                    (
                        "a",
                        handler(move |task, runtime, ctx| {
                            let (gate, storage, held) =
                                (gate.clone(), storage.clone(), held.clone());
                            let (old_runtime, harness_ref) =
                                (old_runtime.clone(), harness_ref.clone());
                            async move {
                                *old_runtime.lock() = Some(runtime.clone());
                                let _ = gate.promise.await;
                                commit_next(&runtime, &ctx, running(json!({ "phase": "b" })))
                                    .await?;
                                // Hold the line with an unrelated commit so the handover commit queues behind it.
                                *held.lock() = Some(Arc::new(storage.hold_commits()));
                                let harness = harness_ref.lock().clone().unwrap();
                                let conversation_id = task.conversation_id;
                                let blocker = harness_commit(harness.as_ref(), move |tx| {
                                    async move {
                                        tx.append_entry(
                                            conversation_id,
                                            EntryDraft::new("blocker"),
                                        )
                                        .await?;
                                        Ok(())
                                    }
                                    .boxed()
                                });
                                tokio::spawn(blocker);
                                Ok(())
                            }
                        }),
                    ),
                    ("b", no_abort()),
                    ("c", no_abort()),
                ],
                no_abort(),
                None,
            )
        };
        add_task(&registry, AnyTask::new(old.clone()), None);
        let OpenedTasks { harness, .. } = open_tasks(
            storage.clone(),
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        *harness_ref.lock() = Some(harness.clone());
        let id = create_in(harness.as_ref(), &old).await;
        harness.resume().unwrap();
        eventually(|| old_runtime.lock().is_some()).await;
        // The same extension name replaces the old one in place.
        add_task(
            &registry,
            AnyTask::new(handover_task("new", 1, &log, HandoverOptions::default())),
            None,
        );
        gate.resolve(());
        eventually(|| held.lock().is_some()).await;
        let gate = held.lock().clone().unwrap();
        gate.entered().await;
        flush().await;
        // Queued behind the handover commit while the invocation has not ended yet.
        let runtime = old_runtime.lock().clone().unwrap();
        let late = runtime.commit(
            Box::new(|_tx, _current| async { Ok(Some(completed(JsonValue::Null))) }.boxed()),
            &context(),
            None,
        );
        gate.release();
        match late.await {
            Ok(()) => panic!("expected the late commit to reject"),
            Err(error) => assert!(message(&error).contains("invocation has ended"), "{error}"),
        }
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(strings(&log), ["new:b start", "new:b end", "new:c"]);
        *harness_ref.lock() = None;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn preserves_an_abort_mark_that_races_the_handover_commit_the_new_definition_aborts() {
        let log: Log = Arc::default();
        let gate = deferred::<()>();
        let storage = Arc::new(ControlledStorage::new());
        let held: Arc<Mutex<Option<Arc<Gate>>>> = Arc::default();
        // The progress commit landed; hold the next commit, the handover, and queue the abort mark behind it.
        let gates = {
            let (storage, held) = (storage.clone(), held.clone());
            Gates {
                a: Some(gate.promise.clone()),
                b: None,
                on_end: Some(Arc::new(move || {
                    let mut held = held.lock();
                    if held.is_none() {
                        *held = Some(Arc::new(storage.hold_commits()));
                    }
                })),
            }
        };
        let Started { opened, id, .. } =
            start_handover(&log, gates, Some(storage.clone()), None).await;
        // The same extension name replaces the old one in place.
        add_task(
            &opened.registry,
            AnyTask::new(handover_task("new", 1, &log, HandoverOptions::default())),
            None,
        );
        gate.resolve(());
        eventually(|| held.lock().is_some()).await;
        let gate = held.lock().clone().unwrap();
        gate.entered().await;
        let aborting = tokio::spawn(opened.harness.abort_task(id, &context()));
        gate.release();
        assert_eq!(aborting.await.unwrap().unwrap(), AbortTaskResult::Marked);
        assert_eq!(
            outcome(opened.harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "new" })
        );
        let states: Vec<String> = storage
            .commits
            .lock()
            .iter()
            .flat_map(|writes| {
                writes.iter().filter_map(|write| match write {
                    StorageWrite::Task { value } if value.id == id => Some(format!(
                        "{}{}",
                        js_of(&value.state)["status"].as_str().unwrap(),
                        if value.abort_requested { "+mark" } else { "" }
                    )),
                    _ => None,
                })
            })
            .collect();
        // created, reserved, progress, handover, mark, abort reservation, aborted
        assert_eq!(
            states,
            [
                "pending",
                "running",
                "running",
                "pending",
                "pending+mark",
                "running+mark",
                "terminal+mark",
            ]
        );
        assert_eq!(strings(&log), ["old:a start", "old:a end", "new:abort"]);
        opened.harness.close(&context()).await.unwrap();
    }
}

mod harness_open {
    use super::*;

    #[tokio::test]
    async fn releases_its_registry_subscription_and_closes_the_session_when_open_fails() {
        let storage = Arc::new(ControlledStorage::new());
        let log: Arc<Mutex<Vec<String>>> = Arc::default();
        let stuck = {
            let log = log.clone();
            define(
                "test.stuck",
                1,
                "run",
                vec![(
                    "run",
                    handler(move |_task, _runtime, _ctx| {
                        let log = log.clone();
                        async move {
                            push(&log, "run");
                            std::future::pending::<()>().await;
                            Ok(())
                        }
                    }),
                )],
                no_abort(),
                None,
            )
        };
        // Leave a running task behind so open has a reconciliation commit to fail.
        let first = open(storage.clone(), &[&stuck]).await;
        create_in(first.harness.as_ref(), &stuck).await;
        first.harness.resume().unwrap();
        eventually(|| log.lock().len() == 1).await;

        let registry = create_registry::<ToolRegistration>();
        let reader = counting_reader(registry);
        storage.fail_next_commit(plain_error("disk full"));
        let opening = <dyn Harness>::open(
            storage.clone(),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(create_models(None)),
                identity: None,
                registry: reader.clone(),
                settings: None,
                env: None,
                conversation_created: None,
                now: None,
                set_timer: None,
                on_wake: None,
                on_report: None,
                read_only: None,
            },
            &context(),
        )
        .await;
        match opening {
            Ok(_) => panic!("expected open to fail"),
            Err(error) => assert!(message(&error).contains("disk full"), "{error}"),
        }
        assert_eq!(reader.subscriptions(), 0);
        assert!(
            storage
                .task(pi_durable::ids::id_from_number(1), &context())
                .await
                .is_err()
        );
    }
}
