//! Port of packages/durable/test/harness-tasks.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, H>`); `null` input is `JsonValue::Null`.
//! - Calls upstream starts without awaiting (`harness.abortTask(...)` awaited later, `void harness.commit(...)`) are
//!   spawned on the test's runtime, so they run on as a promise does. Each takes its place on the line at the call.
//! - Task records and outcomes are compared as their JSON, with numbers written as JavaScript writes them ([`js_of`]).
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle ([`harness_commit`]), and
//!   `(harness as SessionImpl).documentCacheSizes` reads the Harness's Session.
//! - Rust hands each phase a typed runtime of its own over the invocation's one runtime, so `toBe` on runtimes compares
//!   their invocations' signals ([`add_runtime`]). `runtime.agent()` returns a copy of the phase's one resolution, so
//!   "the same agent" compares the agents' extensions by pointer and their thinking levels.
//! - `CountingStorage extends MemoryStorage` and the `publishing` override are [`HookedStorage`], which wraps a
//!   `ControlledStorage` and delegates every Storage method.
//! - "observes a failed agent resolution whose only caller stopped waiting" fails the resolution through its read of
//!   `pi.agent`, which `HookedStorage` reports one version newer than stored, with a document retention of 0 so the
//!   read goes to storage. Upstream's settings getter that throws has no Rust counterpart: a settings source returns
//!   a value.
//! - `setTimeout(..., 0)` in a handler is a spawned task that yields once before it runs, and `queueMicrotask` a
//!   spawned task. Replacing `session.touch` is `SessionImpl::set_touch_hook`.
//! - "signals and joins the run before returning, then runs the abort handler" runs its body after the open through
//!   `Harness::run_on_core`, as upstream's runs on the Harness's event loop: a caller off the core is only resumed
//!   before the core's next step (PORTING.md, "Runtime"), and the `close()` after the awaited `abortTask()` must seal
//!   before the drain starts the abort handler. "fails the Harness on a failed reservation commit; reopening runs the
//!   task" runs the part with its first Harness that way too, so the storage failure is armed before the core goes on
//!   after the task's start. "signals a newly marked run after host listeners saw the mark, outside the storage's
//!   adopt" runs its body after the open that way, so the order is read before the abort handler's terminal commit.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::{Context, with_abort_signal, with_cancel};
use chord::delta::Json;
use chord::json::JsonValue;
use chord::watch::WatchEnd;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::model_schema::ModelThinkingLevel;
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::entries::define_entry;
use pi_durable::errors::SessionFailed;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::types::{
    AbortTaskResult, AgentChange, AnyTask, CommitValue, Conversation, ConversationCreateOptions,
    Harness, downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitResult, CommonDocDefinition, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, Cursor, DocArgs, DocDefinition, DocumentAddress, DocumentPoint,
    DocumentQuery, DocumentRecord, DocumentScope, DocumentSemantics, EntryDraft, EntryId,
    EntryQuery, EntryRecord, HeadMarker, JoinPolicy, NextTaskState, Page, PhaseHandler, Seq,
    Session, SessionEnd, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId,
    SubmissionQuery, SubmissionRecord, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership,
    TaskQuery, TaskRecord, TaskRuntime, TaskStatus, Tx,
};
use pi_js::AbortController;
use pi_js::AbortReason;
use serde_json::json;

use crate::harness_support::{add_hooks, add_tool, tool, user};
use crate::session_support::{
    ControlledStorage, Gate, ValueCall, assert_match_object, assert_throws, context, flush,
    message, on_value, plain_error,
};
use crate::task_support::{
    OpenTasksOptions, Promise, aborted, aborted_with, completed, deferred, eventually, open_tasks,
};

type JsonTask<H = ()> = Task<JsonValue, JsonValue, JsonValue, H>;
type Runtime<H = ()> = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, H>>;
type Handler<H = ()> = PhaseHandler<JsonValue, JsonValue, JsonValue, H>;

/// `value` with its numbers as JavaScript writes them, so `2000.0` equals `2000`.
fn js_of<T: serde::Serialize>(value: &T) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(&serde_json::to_value(value).unwrap())).unwrap()
}

fn handler<H, F, Fut>(f: F) -> Handler<H>
where
    H: Send + Sync + 'static,
    F: Fn(TaskRecord, Runtime<H>, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |task, runtime, phase_context| f(task, runtime, phase_context).boxed())
}

/// `runtime.commit(() => next, ctx)`.
fn commit_next<H: Send + Sync + 'static>(
    runtime: &Runtime<H>,
    commit_context: &Context,
    next: NextTaskState,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    runtime.commit(
        Box::new(move |_tx, _current| async move { Ok(Some(next)) }.boxed()),
        commit_context,
        None,
    )
}

/// `runtime.commit(() => undefined, ctx)`: a commit that returns no state.
fn commit_nothing<H: Send + Sync + 'static>(
    runtime: &Runtime<H>,
    commit_context: &Context,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    runtime.commit(
        Box::new(|_tx, _current| async { Ok(None) }.boxed()),
        commit_context,
        None,
    )
}

fn running(checkpoint: JsonValue) -> NextTaskState {
    NextTaskState::Running { checkpoint }
}

fn waiting(checkpoint: JsonValue, on: Vec<TaskId>) -> NextTaskState {
    NextTaskState::Waiting {
        checkpoint,
        on,
        policy: JoinPolicy::AllSettled,
    }
}

fn define<H: Send + Sync + 'static>(
    name: &str,
    initial: JsonValue,
    phases: Vec<(&str, Handler<H>)>,
    abort: Handler<H>,
) -> JsonTask<H> {
    let phases: IndexMap<String, Handler<H>> = phases
        .into_iter()
        .map(|(name, handler)| (name.to_owned(), handler))
        .collect();
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(move |_| Ok(initial.clone())),
        phases,
        abort,
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// The default abort handler of [`one_step`]: settles `aborted` with reason "test".
fn abort_test() -> Handler {
    handler(|_task, runtime, ctx| commit_next(&runtime, &ctx, aborted_with("test")))
}

fn no_abort<H: Send + Sync + 'static>() -> Handler<H> {
    handler(|_task, _runtime, _ctx| async { Ok(()) })
}

/// A one-phase task; the default abort handler settles `aborted` with reason "test".
fn one_step(name: &str, run: Handler, abort: Option<Handler>) -> JsonTask {
    define(
        name,
        json!({ "phase": "run" }),
        vec![("run", run)],
        abort.unwrap_or_else(abort_test),
    )
}

/// A one-phase task that waits for `gate` and completes with null.
fn gated(name: &str, gate: Promise<()>) -> JsonTask {
    one_step(
        name,
        handler(move |_task, runtime, ctx| {
            let gate = gate.clone();
            async move {
                let _ = gate.await;
                commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
            }
        }),
        None,
    )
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

async fn create<H: Send + Sync + 'static>(
    conversation: &dyn Conversation,
    task: &JsonTask<H>,
    input: JsonValue,
    background: bool,
) -> Result<TaskId, AbortReason> {
    let task = task.clone();
    commit(conversation, move |tx| {
        async move {
            let mut options = TaskOptions::new(TaskOwnership::Conversation);
            if background {
                options.background = Some(true);
            }
            tx.create_task(&task, input, options).await
        }
        .boxed()
    })
    .await
}

async fn start(conversation: &dyn Conversation, task: &JsonTask) -> TaskId {
    create(conversation, task, JsonValue::Null, false)
        .await
        .unwrap()
}

fn tasks(tasks: &[&JsonTask]) -> Vec<AnyTask> {
    tasks
        .iter()
        .map(|task| AnyTask::new((*task).clone()))
        .collect()
}

/// What [`open_root`] opened.
struct Root {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    registry: Arc<dyn pi_durable::harness::types::Registry>,
    reports: Arc<Mutex<Vec<AbortReason>>>,
    infos: Arc<Mutex<Vec<pi_durable::types::ReportInfo>>>,
}

async fn open_root_with(
    storage: Arc<dyn Storage>,
    list: Vec<AnyTask>,
    options: OpenTasksOptions,
) -> Root {
    let opened = open_tasks(storage, list, options).await.unwrap();
    let root = opened.harness.root(&context(), None).await.unwrap();
    Root {
        harness: opened.harness,
        root,
        registry: opened.registry,
        reports: opened.reports,
        infos: opened.infos,
    }
}

async fn open_root(list: &[&JsonTask]) -> Root {
    open_root_with(
        Arc::new(MemoryStorage::new()),
        tasks(list),
        OpenTasksOptions::default(),
    )
    .await
}

async fn open_root_in(storage: Arc<dyn Storage>, list: &[&JsonTask]) -> Root {
    open_root_with(storage, tasks(list), OpenTasksOptions::default()).await
}

async fn get_task(harness: &dyn Harness, id: TaskId) -> Option<TaskRecord> {
    harness.get_task(id, &context()).await.unwrap()
}

fn status(record: &Option<TaskRecord>) -> Option<TaskStatus> {
    record.as_ref().map(|record| record.state.status())
}

async fn task_status(harness: &dyn Harness, id: TaskId) -> Option<TaskStatus> {
    status(&get_task(harness, id).await)
}

async fn outcome(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let receipt = harness.wait_for_task(id, &context()).await.unwrap();
    js_of(&receipt)["state"]["outcome"].clone()
}

/// `await eventually(async () => (await harness.getTask(id, context))?.state.status === status)`.
async fn eventually_status(harness: &Arc<dyn Harness>, id: TaskId, expected: TaskStatus) {
    let harness = harness.clone();
    eventually(move || {
        let harness = harness.clone();
        async move { task_status(harness.as_ref(), id).await == Some(expected) }.boxed()
    })
    .await;
}

type Spawned<T> = tokio::task::JoinHandle<Result<T, AbortReason>>;

/// Start `abortTask()` and resolve once its mark is durable, before it has joined the run.
async fn mark_durably(harness: &Arc<dyn Harness>, id: TaskId) -> Spawned<AbortTaskResult> {
    let aborting = tokio::spawn(harness.abort_task(id, &context()));
    while !get_task(harness.as_ref(), id)
        .await
        .is_some_and(|task| task.abort_requested)
    {
        flush().await;
    }
    aborting
}

fn with_signal(controller: &AbortController) -> Context {
    with_abort_signal(controller.signal(), &context())
}

/// The held line of [`hold_line`].
struct HeldLine {
    entered: crate::task_support::Deferred<()>,
    release: crate::task_support::Deferred<()>,
}

impl HeldLine {
    async fn entered(&self) {
        let _ = self.entered.promise.clone().await;
    }

    fn release(&self) {
        self.release.resolve(());
    }
}

/// Hold the Session line with a commit whose callback waits: the jobs queued after it start once it is released.
fn hold_line(harness: &dyn Harness) -> HeldLine {
    let entered = deferred::<()>();
    let release = deferred::<()>();
    let (on_entered, on_release) = (entered.clone(), release.clone());
    tokio::spawn(harness_commit(harness, move |_tx| {
        async move {
            on_entered.resolve(());
            let _ = on_release.promise.await;
            Ok(())
        }
        .boxed()
    }));
    HeldLine { entered, release }
}

/// `runtimes.add(runtime)`: a set of runtimes by their invocation, which each phase's runtime shares.
fn add_runtime<H>(runtimes: &Mutex<Vec<pi_js::abort::AbortSignal>>, runtime: &Runtime<H>) {
    let signal = runtime.signal();
    let mut runtimes = runtimes.lock();
    if !runtimes.iter().any(|known| known.ptr_eq(&signal)) {
        runtimes.push(signal);
    }
}

fn strings(log: &Mutex<Vec<String>>) -> Vec<String> {
    log.lock().clone()
}

fn push(log: &Mutex<Vec<String>>, text: &str) {
    log.lock().push(text.to_owned());
}

fn doc(kind: &str, semantics: DocumentSemantics, initial: JsonValue) -> AnyDocToken {
    define_doc(DocDefinition::<JsonValue> {
        common: CommonDocDefinition {
            kind: kind.to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics,
        initial: Arc::new(move || Ok(Json::from(initial.clone()))),
        _value: std::marker::PhantomData,
    })
    .unwrap()
    .erased()
}

/// `(await tx.doc(Notes)).text = text` on a session document.
async fn set_text(tx: &dyn Tx, token: &AnyDocToken, text: &str) -> Result<(), AbortReason> {
    let draft = tx.doc(token, DocArgs::session(), None).await?;
    draft
        .set("text", Json::from(json!(text)))
        .map_err(AbortReason::error)
}

async fn set_session_text(harness: &dyn Harness, token: &AnyDocToken, text: &str) {
    let (token, text) = (token.clone(), text.to_owned());
    harness_commit(harness, move |tx| {
        async move { set_text(tx, &token, &text).await }.boxed()
    })
    .await
    .unwrap();
}

/// `{ ownership: { kind: "ownerless" } }`.
fn ownerless() -> ConversationCreateOptions {
    ConversationCreateOptions {
        ownership: ConversationOwnership::Ownerless,
        agent: None,
        init: None,
    }
}

/// `{ kind: "blocker" }`.
fn blocker() -> EntryDraft {
    EntryDraft::new("blocker")
}

/// `void harness.commit(tx => tx.appendEntry(conversationId, { kind: "blocker" }))`.
fn append_blocker(
    harness: &dyn Harness,
    conversation_id: ConversationId,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    harness_commit(harness, move |tx| {
        async move {
            tx.append_entry(conversation_id, blocker()).await?;
            Ok(())
        }
        .boxed()
    })
}

/// `setTimeout(callback, 0)`: runs `callback` on the runtime after the current turn.
fn set_timeout_0(callback: impl FnOnce() + Send + 'static) {
    tokio::spawn(async move {
        tokio::task::yield_now().await;
        callback();
    });
}

/// `expect(end).toEqual({ kind: "failed", error })`.
#[track_caller]
fn assert_failed_end(end: SessionEnd, error: &AbortReason) {
    match end {
        SessionEnd::Failed { error: actual } => {
            assert!(actual.ptr_eq(error), "expected {error:?}, got {actual:?}")
        }
        SessionEnd::Closed => panic!("expected a failed end, got closed"),
    }
}

/// `expect(end).toEqual({ kind: "failed", error: new Error(message) })`.
#[track_caller]
fn assert_failed_with(end: SessionEnd, expected: &str) {
    match end {
        SessionEnd::Failed { error } => assert_eq!(message(&error), expected),
        SessionEnd::Closed => panic!("expected a failed end, got closed"),
    }
}

/// `rejects.toMatchObject({ name: "SessionFailed", cause })`; without `cause`, any cause.
#[track_caller]
fn assert_session_failed<T: std::fmt::Debug>(
    result: Result<T, AbortReason>,
    cause: Option<&AbortReason>,
) {
    match result {
        Ok(value) => panic!("expected SessionFailed, got {value:?}"),
        Err(error) => {
            let failed = error
                .downcast_ref::<SessionFailed>()
                .unwrap_or_else(|| panic!("expected SessionFailed, got {error:?}"));
            if let Some(cause) = cause {
                assert!(
                    failed.cause.ptr_eq(cause),
                    "expected cause {cause:?}, got {:?}",
                    failed.cause
                );
            }
        }
    }
}

mod task_phases {
    use super::*;

    #[tokio::test]
    async fn continues_one_invocation_through_checkpoint_progress_and_completes_with_a_typed_result()
     {
        let seen: Arc<Mutex<Vec<f64>>> = Arc::default();
        let runtimes: Arc<Mutex<Vec<pi_js::abort::AbortSignal>>> = Arc::default();
        let counter = {
            let (seen, runtimes) = (seen.clone(), runtimes.clone());
            define(
                "test.counter",
                json!({ "phase": "count", "n": 0 }),
                vec![(
                    "count",
                    handler(move |task, runtime, ctx| {
                        let (seen, runtimes) = (seen.clone(), runtimes.clone());
                        async move {
                            seen.lock()
                                .push(task.state.checkpoint().unwrap()["n"].as_f64().unwrap());
                            add_runtime(&runtimes, &runtime);
                            let to = task.input["to"].as_f64().unwrap();
                            runtime
                                .commit(
                                    Box::new(move |_tx, current| {
                                        async move {
                                            let n = current.state.checkpoint().unwrap()["n"]
                                                .as_f64()
                                                .unwrap()
                                                + 1.0;
                                            Ok(Some(if n == to {
                                                completed(json!(n))
                                            } else {
                                                running(json!({ "phase": "count", "n": n }))
                                            }))
                                        }
                                        .boxed()
                                    }),
                                    &ctx,
                                    None,
                                )
                                .await
                        }
                    }),
                )],
                no_abort(),
            )
        };
        let Root { harness, root, .. } = open_root(&[&counter]).await;
        let id = create(root.as_ref(), &counter, json!({ "to": 3 }), false)
            .await
            .unwrap();
        harness.resume().unwrap();
        let receipt = harness.wait_for_task(id, &context()).await.unwrap();
        let receipt = js_of(&receipt);
        let result = (receipt["state"]["outcome"]["status"] == "completed")
            .then(|| receipt["state"]["outcome"]["result"].clone());
        assert_eq!(result, Some(json!(3)));
        assert_eq!(*seen.lock(), [0.0, 1.0, 2.0]);
        assert_eq!(runtimes.lock().len(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn faults_a_phase_without_durable_progress_and_a_throwing_phase() {
        let idle = one_step(
            "test.idle",
            handler(|_task, _runtime, _ctx| async { Ok(()) }),
            None,
        );
        let document_only = one_step(
            "test.document-only",
            // A commit that returns no state is not progress.
            handler(|_task, runtime, ctx| commit_nothing(&runtime, &ctx)),
            None,
        );
        let throws = one_step(
            "test.throws",
            handler(|_task, _runtime, _ctx| async { Err(plain_error("boom")) }),
            None,
        );
        let Root { harness, root, .. } = open_root(&[&idle, &document_only, &throws]).await;
        let ids = [
            start(root.as_ref(), &idle).await,
            start(root.as_ref(), &document_only).await,
            start(root.as_ref(), &throws).await,
        ];
        harness.resume().unwrap();
        let outcomes = futures::future::join_all(
            ids.iter()
                .map(|id| outcome(harness.as_ref(), *id))
                .collect::<Vec<_>>(),
        )
        .await;
        assert_eq!(
            outcomes,
            [
                json!({ "status": "faulted", "error": { "message": "Task test.idle phase run returned without durable progress" } }),
                json!({
                    "status": "faulted",
                    "error": { "message": "Task test.document-only phase run returned without durable progress" },
                }),
                json!({ "status": "faulted", "error": { "message": "boom" } }),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_committed_terminal_outcome_when_the_handler_throws_afterwards() {
        let late_commit: Arc<Mutex<Option<String>>> = Arc::default();
        let done = {
            let late_commit = late_commit.clone();
            one_step(
                "test.done",
                handler(move |_task, runtime, ctx| {
                    let late_commit = late_commit.clone();
                    async move {
                        commit_next(&runtime, &ctx, completed(json!("ok"))).await?;
                        let late = commit_nothing(&runtime, &ctx).await;
                        *late_commit.lock() = Some(match late {
                            Ok(()) => "undefined".to_owned(),
                            Err(error) => message(&error),
                        });
                        Err(plain_error("after terminal"))
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root(&[&done]).await;
        let id = start(root.as_ref(), &done).await;
        harness.resume().unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "completed", "result": "ok" })
        );
        eventually(|| late_commit.lock().is_some()).await;
        let late = late_commit.lock().clone().unwrap();
        assert!(late.contains(&format!("Task {id} is terminal")), "{late}");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn compares_checkpoints_by_value_including_arrays() {
        let collect = define(
            "test.collect",
            json!({ "phase": "collect", "items": [] }),
            vec![(
                "collect",
                handler(|task, runtime, ctx| async move {
                    let items = task.state.checkpoint().unwrap()["items"]
                        .as_array()
                        .unwrap()
                        .clone();
                    // Two rounds of progress, then an equal copy of the checkpoint, which is no progress.
                    let mut next = items.clone();
                    if items.len() < 2 {
                        next.push(json!(format!("item{}", items.len())));
                    }
                    commit_next(
                        &runtime,
                        &ctx,
                        running(json!({ "phase": "collect", "items": next })),
                    )
                    .await
                }),
            )],
            no_abort(),
        );
        let Root { harness, root, .. } = open_root(&[&collect]).await;
        let id = create(root.as_ref(), &collect, JsonValue::Null, false)
            .await
            .unwrap();
        harness.resume().unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({
                "status": "faulted",
                "error": { "message": "Task test.collect phase collect returned without durable progress" },
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn commits_results_with_entries_atomically_keeps_memos_until_terminal_and_retires_task_documents()
     {
        let progress = doc(
            "test.task-progress",
            DocumentSemantics::Task,
            json!({ "lines": [] }),
        );
        let answer = define_entry::<JsonValue>("answer").unwrap();
        let child = one_step(
            "test.child",
            handler(|_task, runtime, ctx| commit_next(&runtime, &ctx, completed(JsonValue::Null))),
            None,
        );
        let child_id: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let progress_seen: Arc<Mutex<Option<JsonValue>>> = Arc::default();
        let writer = {
            let (write_progress, answer_progress) = (progress.clone(), progress.clone());
            let (child, child_id, progress_seen) =
                (child.clone(), child_id.clone(), progress_seen.clone());
            define(
                "test.writer",
                json!({ "phase": "write" }),
                vec![
                    (
                        "write",
                        handler(move |task, runtime, ctx| {
                            let (progress, child, child_id) =
                                (write_progress.clone(), child.clone(), child_id.clone());
                            async move {
                                assert_eq!(runtime.memo("choice", &ctx).await?, None);
                                let winners = futures::future::try_join(
                                    runtime.memo_or("choice", json!("a"), &ctx),
                                    runtime.memo_or("choice", json!("b"), &ctx),
                                )
                                .await?;
                                assert_eq!(winners, (json!("a"), json!("a")));
                                assert_eq!(runtime.memo("choice", &ctx).await?, Some(json!("a")));
                                // Memo names never resolve to inherited object properties.
                                assert_eq!(runtime.memo("toString", &ctx).await?, None);
                                assert_eq!(
                                    runtime.memo_or("toString", json!("own"), &ctx).await?,
                                    json!("own")
                                );
                                let task_id = task.id;
                                runtime
                                    .commit(
                                        Box::new(move |tx, _current| {
                                            async move {
                                                tx.doc(&progress, DocArgs::owned(task_id), None)
                                                    .await?
                                                    .at("lines")
                                                    .map_err(AbortReason::error)?
                                                    .push([Json::from(json!("wrote"))])
                                                    .map_err(AbortReason::error)?;
                                                // Task creation defaults to the task's own conversation.
                                                *child_id.lock() = Some(
                                                    tx.create_task(
                                                        &child,
                                                        JsonValue::Null,
                                                        TaskOptions::new(
                                                            TaskOwnership::Conversation,
                                                        ),
                                                    )
                                                    .await?,
                                                );
                                                Ok(Some(running(json!({ "phase": "answer" }))))
                                            }
                                            .boxed()
                                        }),
                                        &ctx,
                                        None,
                                    )
                                    .await
                            }
                        }),
                    ),
                    (
                        "answer",
                        handler(move |task, runtime, ctx| {
                            let (progress, progress_seen) =
                                (answer_progress.clone(), progress_seen.clone());
                            async move {
                                assert_eq!(
                                    serde_json::to_value(&task.memos).unwrap(),
                                    json!({ "choice": "a", "toString": "own" })
                                );
                                let task_id = task.id;
                                runtime
                                    .commit(
                                        Box::new(move |tx, _current| {
                                            async move {
                                                let lines = tx
                                                    .doc(&progress, DocArgs::owned(task_id), None)
                                                    .await?
                                                    .at("lines")
                                                    .map_err(AbortReason::error)?
                                                    .value()
                                                    .map_err(AbortReason::error)?;
                                                *progress_seen.lock() =
                                                    Some(JsonValue::from(&lines));
                                                Ok(None)
                                            }
                                            .boxed()
                                        }),
                                        &ctx,
                                        None,
                                    )
                                    .await?;
                                runtime
                                    .commit(
                                        Box::new(move |tx, current| {
                                            async move {
                                                let entry = tx
                                                    .append_entry(
                                                        current.conversation_id,
                                                        EntryDraft {
                                                            model: Some(vec![user("done").into()]),
                                                            ..EntryDraft::new("answer")
                                                        },
                                                    )
                                                    .await?;
                                                Ok(Some(completed(json!({ "entryId": entry.id }))))
                                            }
                                            .boxed()
                                        }),
                                        &ctx,
                                        None,
                                    )
                                    .await
                            }
                        }),
                    ),
                ],
                no_abort(),
            )
        };
        let storage = Arc::new(HookedStorage::default());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&writer, &child]).await;
        let conversation = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        let id = create(conversation.as_ref(), &writer, JsonValue::Null, false)
            .await
            .unwrap();
        harness.resume().unwrap();
        let receipt = harness.wait_for_task(id, &context()).await.unwrap();
        let receipt_json = js_of(&receipt);
        assert!(receipt_json["state"].get("checkpoint").is_none());
        assert!(receipt_json.get("memos").is_none());
        let outcome = &receipt_json["state"]["outcome"];
        assert_eq!(outcome["status"], "completed", "expected completion");
        let entry_id: EntryId =
            serde_json::from_value(outcome["result"]["entryId"].clone()).unwrap();
        let entry = harness_commit(harness.as_ref(), move |tx| {
            async move { tx.entry(entry_id).await }.boxed()
        })
        .await
        .unwrap();
        assert!(answer.is(entry.as_ref()));
        assert_eq!(
            entry.as_ref().map(|entry| entry.conversation_id),
            Some(conversation.id())
        );
        assert_eq!(*progress_seen.lock(), Some(json!(["wrote"])));
        assert!(
            harness
                .snapshot(&progress, DocArgs::owned(id), &context())
                .await
                .unwrap()
                .is_none()
        );
        // The Session indexed the documents of the tasks it created, so no terminal commit scanned for them, and it dropped
        // each task's entry at its end.
        assert_eq!(storage.document_scans.load(Ordering::SeqCst), 0);
        assert_eq!(
            harness_impl(harness.as_ref())
                .unwrap()
                .session()
                .document_cache_sizes()
                .task_documents,
            0
        );
        assert_eq!(js_of(&get_task(harness.as_ref(), id).await), receipt_json);
        let child_id = child_id.lock().unwrap();
        assert_eq!(
            harness
                .wait_for_task(child_id, &context())
                .await
                .unwrap()
                .conversation_id,
            conversation.id()
        );
        assert_ne!(root.id(), conversation.id());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_a_waiting_task_once_every_task_in_on_is_terminal_whatever_the_outcome() {
        let gate = deferred::<()>();
        let order: Arc<Mutex<Vec<String>>> = Arc::default();
        let on: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let outcomes: Arc<Mutex<Vec<String>>> = Arc::default();
        let waiter = {
            let (wait_order, resume_order) = (order.clone(), order.clone());
            let (wait_on, resume_on, outcomes) = (on.clone(), on.clone(), outcomes.clone());
            define(
                "test.waiter",
                json!({ "phase": "wait" }),
                vec![
                    (
                        "wait",
                        handler(move |_task, runtime, ctx| {
                            let (order, on) = (wait_order.clone(), wait_on.clone());
                            async move {
                                push(&order, "wait");
                                let on = on.lock().clone();
                                commit_next(
                                    &runtime,
                                    &ctx,
                                    waiting(json!({ "phase": "resume" }), on),
                                )
                                .await
                            }
                        }),
                    ),
                    (
                        "resume",
                        handler(move |_task, runtime, ctx| {
                            let (order, on, outcomes) =
                                (resume_order.clone(), resume_on.clone(), outcomes.clone());
                            async move {
                                push(&order, "resume");
                                let on = on.lock().clone();
                                *outcomes.lock() = runtime
                                    .outcomes(&on, &ctx)
                                    .await?
                                    .iter()
                                    .map(|outcome| {
                                        js_of(outcome)["status"].as_str().unwrap().to_owned()
                                    })
                                    .collect();
                                commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                            }
                        }),
                    ),
                ],
                abort_test(),
            )
        };
        let first = {
            let (order, gate) = (order.clone(), gate.clone());
            one_step(
                "test.first",
                handler(move |_task, runtime, ctx| {
                    let (order, gate) = (order.clone(), gate.clone());
                    async move {
                        push(&order, "first");
                        let _ = gate.promise.await;
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
                None,
            )
        };
        let faulting = {
            let order = order.clone();
            one_step(
                "test.faulting",
                handler(move |_task, _runtime, _ctx| {
                    let order = order.clone();
                    async move {
                        push(&order, "faulting");
                        Err(plain_error("fails"))
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root(&[&first, &faulting, &waiter]).await;
        let first_id = start(root.as_ref(), &first).await;
        let faulting_id = start(root.as_ref(), &faulting).await;
        *on.lock() = vec![first_id, faulting_id];
        let waiter_id = create(root.as_ref(), &waiter, JsonValue::Null, false)
            .await
            .unwrap();
        harness.resume().unwrap();
        eventually(|| order.lock().len() == 3).await;
        flush().await;
        let mut sorted = strings(&order);
        sorted.sort();
        assert_eq!(sorted, ["faulting", "first", "wait"]);
        assert_match_object(
            &js_of(&get_task(harness.as_ref(), waiter_id).await)["state"],
            &json!({ "status": "waiting", "on": js_of(&*on.lock()) }),
        );
        gate.resolve(());
        harness.wait_for_task(waiter_id, &context()).await.unwrap();
        assert_eq!(order.lock().last().unwrap(), "resume");
        assert_eq!(*outcomes.lock(), ["completed", "faulted"]);
        harness.close(&context()).await.unwrap();
    }

    // #10549
    #[tokio::test]
    async fn stamps_startedat_at_the_first_run_and_endedat_when_terminal_keeping_startedat_through_a_wait()
     {
        let clock = Arc::new(Mutex::new(1_000.0));
        let gate = deferred::<()>();
        let on: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let waiter = {
            let on = on.clone();
            define(
                "test.timed-waiter",
                json!({ "phase": "wait" }),
                vec![
                    (
                        "wait",
                        handler(move |_task, runtime, ctx| {
                            let on = on.lock().clone();
                            commit_next(&runtime, &ctx, waiting(json!({ "phase": "resume" }), on))
                        }),
                    ),
                    (
                        "resume",
                        handler(|_task, runtime, ctx| {
                            commit_next(&runtime, &ctx, completed(JsonValue::Null))
                        }),
                    ),
                ],
                abort_test(),
            )
        };
        let held = gated("test.timed-held", gate.promise.clone());
        let now = clock.clone();
        let Root { harness, root, .. } = open_root_with(
            Arc::new(MemoryStorage::new()),
            tasks(&[&waiter, &held]),
            OpenTasksOptions {
                now: Some(Arc::new(move || *now.lock())),
                ..Default::default()
            },
        )
        .await;
        let held_id = start(root.as_ref(), &held).await;
        *on.lock() = vec![held_id];
        let waiter_id = create(root.as_ref(), &waiter, JsonValue::Null, false)
            .await
            .unwrap();
        let times = || async {
            harness
                .inspect(&context())
                .await
                .unwrap()
                .tasks
                .iter()
                .map(|task| (task.record.id, task.record.started_at, task.record.ended_at))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            times().await,
            [(held_id, None, None), (waiter_id, None, None)]
        );

        *clock.lock() = 2_000.0;
        harness.resume().unwrap();
        let polled = harness.clone();
        eventually(move || {
            let harness = polled.clone();
            async move { task_status(harness.as_ref(), waiter_id).await == Some(TaskStatus::Waiting) }
                .boxed()
        })
        .await;
        assert_eq!(
            times().await,
            [
                (held_id, Some(2_000.0), None),
                (waiter_id, Some(2_000.0), None)
            ]
        );

        // The waiter runs again at 5_000; its start stays the first run.
        *clock.lock() = 5_000.0;
        gate.resolve(());
        let settled_waiter = harness.wait_for_task(waiter_id, &context()).await.unwrap();
        let settled_held = get_task(harness.as_ref(), held_id).await.unwrap();
        assert_eq!(
            (settled_held.started_at, settled_held.ended_at),
            (Some(2_000.0), Some(5_000.0))
        );
        assert_eq!(
            (settled_waiter.started_at, settled_waiter.ended_at),
            (Some(2_000.0), Some(5_000.0))
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_one_registry_snapshot_per_phase_and_refreshes_it_at_the_phase_boundary() {
        /// Per phase: its name, the tools it saw, and whether its snapshot stayed the same.
        type Seen = Arc<Mutex<Vec<(String, Vec<String>, bool)>>>;
        let seen: Seen = Arc::default();
        let phase_gate = deferred::<()>();
        let entered = deferred::<()>();
        fn tools(snapshot: &dyn pi_durable::harness::types::RegistrySnapshot) -> Vec<String> {
            snapshot
                .tools()
                .iter()
                .map(|tool| tool.tool.name.clone())
                .collect()
        }
        let snapshots = {
            let (a_seen, b_seen) = (seen.clone(), seen.clone());
            let (phase_gate, entered) = (phase_gate.clone(), entered.clone());
            define(
                "test.snapshots",
                json!({ "phase": "a" }),
                vec![
                    (
                        "a",
                        handler(move |_task, runtime, ctx| {
                            let (seen, phase_gate, entered) =
                                (a_seen.clone(), phase_gate.clone(), entered.clone());
                            async move {
                                let before = runtime.registry();
                                entered.resolve(());
                                let _ = phase_gate.promise.await;
                                let after = runtime.registry();
                                seen.lock().push((
                                    "a".to_owned(),
                                    tools(after.as_ref()),
                                    Arc::ptr_eq(&after, &before),
                                ));
                                commit_next(&runtime, &ctx, running(json!({ "phase": "b" }))).await
                            }
                        }),
                    ),
                    (
                        "b",
                        handler(move |_task, runtime, ctx| {
                            let seen = b_seen.clone();
                            async move {
                                seen.lock().push((
                                    "b".to_owned(),
                                    tools(runtime.registry().as_ref()),
                                    true,
                                ));
                                commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                            }
                        }),
                    ),
                ],
                no_abort(),
            )
        };
        let Root {
            harness,
            registry,
            root,
            ..
        } = open_root(&[&snapshots]).await;
        let id = create(root.as_ref(), &snapshots, JsonValue::Null, false)
            .await
            .unwrap();
        harness.resume().unwrap();
        let _ = entered.promise.clone().await;
        add_tool(&registry, tool("late", Some("late")), None);
        phase_gate.resolve(());
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            *seen.lock(),
            [
                ("a".to_owned(), Vec::<String>::new(), true),
                ("b".to_owned(), vec!["late".to_owned()], true),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resolves_the_agent_at_first_use_in_a_phase_from_its_snapshot_keeps_it_for_the_phase_and_anew_at_the_next()
     {
        /// `{ ping(): void }`.
        struct PingHooks {
            ping: Box<dyn Fn() + Send + Sync>,
        }
        #[derive(Debug, PartialEq)]
        struct Seen {
            phase: &'static str,
            pings: Vec<String>,
            thinking: ModelThinkingLevel,
            same: Option<bool>,
        }
        let pings: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
        let before_use = deferred::<()>();
        let after_use = deferred::<()>();
        let waiting_before_use = deferred::<()>();
        let waiting_after_use = deferred::<()>();
        async fn ping(
            runtime: &Runtime<PingHooks>,
            pings: &Mutex<Vec<String>>,
        ) -> Result<Vec<String>, AbortReason> {
            pings.lock().clear();
            runtime
                .hooks()
                .each(
                    "ping",
                    Box::new(|handlers: &PingHooks| {
                        (handlers.ping)();
                        async { Ok(()) }.boxed()
                    }),
                    None,
                )
                .await?;
            Ok(pings.lock().clone())
        }
        let phases_task = {
            let (a_pings, b_pings, a_seen, b_seen) =
                (pings.clone(), pings.clone(), seen.clone(), seen.clone());
            let (before_use, after_use, waiting_before_use, waiting_after_use) = (
                before_use.clone(),
                after_use.clone(),
                waiting_before_use.clone(),
                waiting_after_use.clone(),
            );
            define::<PingHooks>(
                "test.agent-phases",
                json!({ "phase": "a" }),
                vec![
                    (
                        "a",
                        handler(move |_task, runtime: Runtime<PingHooks>, ctx| {
                            let (pings, seen) = (a_pings.clone(), a_seen.clone());
                            let (before_use, after_use, waiting_before_use, waiting_after_use) = (
                                before_use.clone(),
                                after_use.clone(),
                                waiting_before_use.clone(),
                                waiting_after_use.clone(),
                            );
                            async move {
                                waiting_before_use.resolve(());
                                let _ = before_use.promise.await;
                                let first = runtime.agent(&ctx).await?;
                                let pinged = ping(&runtime, &pings).await?;
                                seen.lock().push(Seen {
                                    phase: "a",
                                    pings: pinged,
                                    thinking: first.thinking_level,
                                    same: None,
                                });
                                waiting_after_use.resolve(());
                                let _ = after_use.promise.await;
                                let second = runtime.agent(&ctx).await?;
                                let pinged = ping(&runtime, &pings).await?;
                                let same = second.thinking_level == first.thinking_level
                                    && second.extensions.len() == first.extensions.len()
                                    && second
                                        .extensions
                                        .iter()
                                        .zip(&first.extensions)
                                        .all(|(a, b)| Arc::ptr_eq(a, b));
                                seen.lock().push(Seen {
                                    phase: "a",
                                    pings: pinged,
                                    thinking: second.thinking_level,
                                    same: Some(same),
                                });
                                commit_next(&runtime, &ctx, running(json!({ "phase": "b" }))).await
                            }
                        }),
                    ),
                    (
                        "b",
                        handler(move |_task, runtime: Runtime<PingHooks>, ctx| {
                            let (pings, seen) = (b_pings.clone(), b_seen.clone());
                            async move {
                                let agent = runtime.agent(&ctx).await?;
                                let pinged = ping(&runtime, &pings).await?;
                                seen.lock().push(Seen {
                                    phase: "b",
                                    pings: pinged,
                                    thinking: agent.thinking_level,
                                    same: None,
                                });
                                commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                            }
                        }),
                    ),
                ],
                no_abort(),
            )
        };
        let Root {
            harness,
            registry,
            root,
            ..
        } = open_root_with(
            Arc::new(MemoryStorage::new()),
            vec![AnyTask::new(phases_task.clone())],
            OpenTasksOptions::default(),
        )
        .await;
        let before_pings = pings.clone();
        add_hooks(
            &registry,
            &phases_task,
            PingHooks {
                ping: Box::new(move || push(&before_pings, "before")),
            },
            None,
        );
        let id = create(root.as_ref(), &phases_task, JsonValue::Null, false)
            .await
            .unwrap();
        harness.resume().unwrap();

        // Configured during the phase but before its first use: the lazy resolution reads it.
        let _ = waiting_before_use.promise.clone().await;
        root.configure(
            AgentChange {
                thinking_level: Some(Some(ModelThinkingLevel::Low)),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        before_use.resolve(());
        // Configured and installed after the first use: not seen until the next phase.
        let _ = waiting_after_use.promise.clone().await;
        let late_pings = pings.clone();
        add_hooks(
            &registry,
            &phases_task,
            PingHooks {
                ping: Box::new(move || push(&late_pings, "late")),
            },
            None,
        );
        root.configure(
            AgentChange {
                thinking_level: Some(Some(ModelThinkingLevel::High)),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        after_use.resolve(());

        harness.wait_for_task(id, &context()).await.unwrap();
        let strings = |items: &[&str]| items.iter().map(|item| (*item).to_owned()).collect();
        assert_eq!(
            *seen.lock(),
            [
                Seen {
                    phase: "a",
                    pings: strings(&["before"]),
                    thinking: ModelThinkingLevel::Low,
                    same: None
                },
                Seen {
                    phase: "a",
                    pings: strings(&["before"]),
                    thinking: ModelThinkingLevel::Low,
                    same: Some(true)
                },
                Seen {
                    phase: "b",
                    pings: strings(&["before", "late"]),
                    thinking: ModelThinkingLevel::High,
                    same: None
                },
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_an_agent_wait_whose_caller_context_is_cancelled_without_affecting_the_phase_s_resolution()
     {
        let cancelled: Arc<Mutex<Option<String>>> = Arc::default();
        let resolved: Arc<Mutex<Option<ModelThinkingLevel>>> = Arc::default();
        let agent = {
            let (cancelled, resolved) = (cancelled.clone(), resolved.clone());
            one_step(
                "test.agent-cancel",
                handler(move |_task, runtime, ctx| {
                    let (cancelled, resolved) = (cancelled.clone(), resolved.clone());
                    async move {
                        let caller = with_cancel(&ctx);
                        caller.cancel(Some(plain_error("caller gone")));
                        *cancelled.lock() = runtime
                            .agent(&caller.context)
                            .await
                            .err()
                            .map(|error| message(&error));
                        *resolved.lock() = Some(runtime.agent(&ctx).await?.thinking_level);
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root(&[&agent]).await;
        let id = start(root.as_ref(), &agent).await;
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(cancelled.lock().as_deref(), Some("caller gone"));
        assert_eq!(*resolved.lock(), Some(ModelThinkingLevel::Off));
        harness.close(&context()).await.unwrap();
    }

    /// Upstream fails the resolution through a settings getter that throws once `fail` is set. A Rust settings source
    /// returns a value and cannot fail, so here the resolution's read of `pi.agent` fails instead: documents go right
    /// after use, as the app's ten-minute retention lets an idle one go, and the reload finds a newer stored version.
    #[tokio::test]
    async fn observes_a_failed_agent_resolution_whose_only_caller_stopped_waiting() {
        let storage = Arc::new(HookedStorage::default());
        let resolved: Arc<Mutex<Option<String>>> = Arc::default();
        let agent = {
            let (storage, resolved) = (storage.clone(), resolved.clone());
            one_step(
                "test.agent-failure",
                handler(move |_task, runtime, ctx| {
                    let (storage, resolved) = (storage.clone(), resolved.clone());
                    async move {
                        let caller = with_cancel(&ctx);
                        caller.cancel(Some(plain_error("caller gone")));
                        *storage.newer_documents.lock() = Some("pi.agent".to_owned());
                        let _ = runtime.agent(&caller.context).await;
                        // Let an unobserved failure surface before the task ends.
                        let (timer, fired) = futures::channel::oneshot::channel();
                        set_timeout_0(move || {
                            let _ = timer.send(());
                        });
                        let _ = fired.await;
                        *resolved.lock() =
                            runtime.agent(&ctx).await.err().map(|error| message(&error));
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
                None,
            )
        };
        let settings = pi_durable::harness::types::HarnessSettings {
            document_retention_ms: Some(0.0),
            ..Default::default()
        };
        let Root { harness, root, .. } = open_root_with(
            storage.clone(),
            tasks(&[&agent]),
            OpenTasksOptions {
                settings: Some(settings),
                ..OpenTasksOptions::default()
            },
        )
        .await;
        root.configure(
            AgentChange {
                thinking_level: Some(Some(ModelThinkingLevel::Low)),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        let id = start(root.as_ref(), &agent).await;
        harness.wait_for_task(id, &context()).await.unwrap();
        let agent_documents = storage
            .controlled
            .scan_documents(
                &DocumentQuery {
                    scope: DocumentScope::Conversation {
                        conversation_id: root.id(),
                    },
                    at: DocumentPoint::Current,
                    kind: Some("pi.agent".to_owned()),
                },
                10,
                None,
                &context(),
            )
            .await
            .unwrap()
            .items;
        let [agent_document] = agent_documents.as_slice() else {
            panic!("one pi.agent document: {agent_documents:?}");
        };
        assert_eq!(
            resolved.lock().clone(),
            Some(format!(
                "Document {} (pi.agent) has newer version 2 than 1",
                agent_document.id
            ))
        );
        harness.close(&context()).await.unwrap();
    }
}

mod task_runtime {
    use super::*;
    use pi_durable::types::{DocumentFork, DocumentHistory};

    type Captured = Arc<Mutex<Option<Runtime>>>;

    fn captured(slot: &Captured) -> Runtime {
        slot.lock().clone().expect("the handler ran")
    }

    #[tokio::test]
    async fn rejects_runtime_operations_after_the_invocation_ends_and_stops_its_watches() {
        let notes = doc(
            "test.task-notes",
            DocumentSemantics::Session,
            json!({ "text": "" }),
        );
        let runtime_slot: Captured = Arc::default();
        let watch_closed: Arc<Mutex<Option<BoxFuture<'static, WatchEnd>>>> = Arc::default();
        let delivered: Arc<Mutex<Vec<String>>> = Arc::default();
        let absent_doc = doc(
            "test.task-absent",
            DocumentSemantics::Session,
            json!({ "text": "" }),
        );
        let absent: Arc<Mutex<Option<bool>>> = Arc::default();
        let handler_context: Arc<Mutex<Option<Context>>> = Arc::default();
        let watcher = {
            let (runtime_slot, watch_closed, delivered, absent, handler_context) = (
                runtime_slot.clone(),
                watch_closed.clone(),
                delivered.clone(),
                absent.clone(),
                handler_context.clone(),
            );
            let (notes, absent_doc) = (notes.clone(), absent_doc.clone());
            one_step(
                "test.watcher",
                handler(move |_task, runtime, ctx| {
                    let (runtime_slot, watch_closed, delivered, absent, handler_context) = (
                        runtime_slot.clone(),
                        watch_closed.clone(),
                        delivered.clone(),
                        absent.clone(),
                        handler_context.clone(),
                    );
                    let (notes, absent_doc) = (notes.clone(), absent_doc.clone());
                    async move {
                        *runtime_slot.lock() = Some(runtime.clone());
                        *handler_context.lock() = Some(ctx.clone());
                        *absent.lock() = Some(
                            runtime
                                .watch_doc(&absent_doc, DocArgs::session(), &ctx)
                                .await?
                                .is_none(),
                        );
                        let watch = runtime
                            .watch_doc(&notes, DocArgs::session(), &ctx)
                            .await?
                            .expect("the document exists");
                        watch
                            .start(Arc::new(on_value(move |call: ValueCall<Json>, _| {
                                let delivered = delivered.clone();
                                async move {
                                    let text = JsonValue::from(&call.value)["text"]
                                        .as_str()
                                        .unwrap()
                                        .to_owned();
                                    delivered.lock().push(text);
                                    Ok(())
                                }
                            })))
                            .unwrap();
                        *watch_closed.lock() = Some(watch.closed().boxed());
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root(&[&watcher]).await;
        set_session_text(harness.as_ref(), &notes, "hello").await;
        let id = start(root.as_ref(), &watcher).await;
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(*absent.lock(), Some(true));
        // The watch stops when the step after the phase ends the invocation; later commits deliver nothing.
        let closed = watch_closed.lock().take().unwrap();
        assert!(matches!(closed.await, WatchEnd::Stopped));
        set_session_text(harness.as_ref(), &notes, "after").await;
        flush().await;
        assert!(delivered.lock().is_empty());
        let runtime = captured(&runtime_slot);
        assert_throws(
            commit_nothing(&runtime, &context()).await,
            "invocation has ended",
        );
        assert_throws(runtime.memo("x", &context()).await, "invocation has ended");
        assert_throws(
            runtime.memo_or("x", json!(1), &context()).await,
            "invocation has ended",
        );
        assert_throws(
            runtime
                .sleep_until(0.0, json!({ "phase": "run" }), &context())
                .await,
            "invocation has ended",
        );
        assert_throws(
            runtime
                .watch_doc(&notes, DocArgs::session(), &context())
                .await
                .map(|watch| watch.is_some()),
            "invocation has ended",
        );
        // The handler's own context is cancelled by now; the ended invocation still wins.
        let handler_context = handler_context.lock().clone().unwrap();
        assert_throws(
            runtime
                .agent(&handler_context)
                .await
                .map(|agent| agent.thinking_level),
            "invocation has ended",
        );
        assert_throws(runtime.now(), "invocation has ended");
        assert_throws(
            runtime.report(plain_error("late"), None),
            "invocation has ended",
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_committed_documents_and_context_through_the_runtime_and_forwards_the_clock_and_reports()
     {
        let notes = doc(
            "test.runtime-notes",
            DocumentSemantics::Conversation {
                history: DocumentHistory::Rewindable,
                fork: DocumentFork::AsOf,
            },
            json!({ "text": "" }),
        );
        let runtime_slot: Captured = Arc::default();
        let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let reader = {
            let (runtime_slot, seen, notes) = (runtime_slot.clone(), seen.clone(), notes.clone());
            one_step(
                "test.reader",
                handler(move |_task, runtime, ctx| {
                    let (runtime_slot, seen, notes) =
                        (runtime_slot.clone(), seen.clone(), notes.clone());
                    async move {
                        *runtime_slot.lock() = Some(runtime.clone());
                        let conversation_id = runtime.conversation_id();
                        let ids: Vec<EntryId> = runtime
                            .context(conversation_id, &ctx, None)
                            .await?
                            .entries
                            .iter()
                            .map(|entry| entry.id)
                            .collect();
                        let (first, second) = (ids[0], ids[1]);
                        let text = |value: Option<pi_durable::types::JsonObject>| {
                            value.map_or(JsonValue::Null, |value| {
                                JsonValue::from(&value)["text"].clone()
                            })
                        };
                        let snapshot = runtime
                            .snapshot(&notes, DocArgs::owned(conversation_id), &ctx)
                            .await?;
                        seen.lock().push(text(snapshot));
                        let as_of = runtime
                            .snapshot_as_of(&notes, DocArgs::owned(conversation_id), first, &ctx)
                            .await?;
                        seen.lock().push(text(as_of));
                        let at_first = runtime.context(conversation_id, &ctx, Some(first)).await?;
                        seen.lock().push(json!(at_first.entries.len()));
                        let at_second =
                            runtime.context(conversation_id, &ctx, Some(second)).await?;
                        seen.lock().push(json!(at_second.messages.len()));
                        seen.lock().push(json!(runtime.now()?));
                        runtime.report(plain_error("reported"), None)?;
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
                None,
            )
        };
        let Root {
            harness,
            root,
            reports,
            ..
        } = open_root_with(
            Arc::new(MemoryStorage::new()),
            tasks(&[&reader]),
            OpenTasksOptions {
                now: Some(Arc::new(|| 1234.0)),
                ..Default::default()
            },
        )
        .await;
        for text in ["one", "two"] {
            let (notes, root_id) = (notes.clone(), root.id());
            commit(root.as_ref(), move |tx| {
                async move {
                    tx.doc(&notes, DocArgs::owned(root_id), None)
                        .await?
                        .set("text", Json::from(json!(text)))
                        .map_err(AbortReason::error)?;
                    tx.append_entry(
                        root_id,
                        EntryDraft {
                            model: Some(vec![user(text).into()]),
                            ..EntryDraft::new("message")
                        },
                    )
                    .await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let id = start(root.as_ref(), &reader).await;
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(js_of(&*seen.lock()), json!(["two", "one", 1, 2, 1234]));
        assert_eq!(
            reports.lock().iter().map(message).collect::<Vec<_>>(),
            ["reported"]
        );
        // The step after the phase ends the invocation.
        flush().await;
        let runtime = captured(&runtime_slot);
        assert_throws(
            runtime
                .snapshot(&notes, DocArgs::owned(root.id()), &context())
                .await,
            "invocation has ended",
        );
        assert_throws(
            runtime
                .context(root.id(), &context(), None)
                .await
                .map(|view| view.entries.len()),
            "invocation has ended",
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn orders_runtime_commits_against_the_step_one_queued_before_it_lands_one_after_it_rejects()
     {
        let storage = Arc::new(ControlledStorage::new());
        let before: Arc<Mutex<Option<Spawned<()>>>> = Arc::default();
        let after: Arc<Mutex<Option<Spawned<()>>>> = Arc::default();
        let held: Arc<Mutex<Option<Arc<Gate>>>> = Arc::default();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let detached = {
            let (storage, before, after, held, harness_ref) = (
                storage.clone(),
                before.clone(),
                after.clone(),
                held.clone(),
                harness_ref.clone(),
            );
            one_step(
                "test.detached",
                handler(move |_task, runtime, _ctx| {
                    let (storage, before, after, held, harness_ref) = (
                        storage.clone(),
                        before.clone(),
                        after.clone(),
                        held.clone(),
                        harness_ref.clone(),
                    );
                    async move {
                        // Hold the line, queue a commit without awaiting it, and return; the step queues behind that
                        // commit.
                        *held.lock() = Some(Arc::new(storage.hold_commits()));
                        let harness = harness_ref.lock().clone().unwrap();
                        tokio::spawn(append_blocker(harness.as_ref(), runtime.conversation_id()));
                        *before.lock() = Some(tokio::spawn(commit_next(
                            &runtime,
                            &context(),
                            completed(json!("before")),
                        )));
                        // Queued after the handler returned, so after the step.
                        set_timeout_0(move || {
                            *after.lock() = Some(tokio::spawn(commit_next(
                                &runtime,
                                &context(),
                                completed(json!("after")),
                            )));
                        });
                        Ok(())
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&detached]).await;
        *harness_ref.lock() = Some(harness.clone());
        let id = start(root.as_ref(), &detached).await;
        harness.resume().unwrap();
        eventually(|| held.lock().is_some()).await;
        let gate = held.lock().clone().unwrap();
        gate.entered().await;
        eventually(|| after.lock().is_some()).await;
        gate.release();
        let before = before.lock().take().unwrap();
        before.await.unwrap().unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "completed", "result": "before" })
        );
        let after = after.lock().take().unwrap();
        let rejected = message(&after.await.unwrap().unwrap_err());
        assert!(
            rejected.contains("invocation has ended") || rejected.contains("is terminal"),
            "{rejected}"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stops_a_watch_whose_acquisition_finishes_after_the_invocation_ended() {
        let notes = doc(
            "test.late-watch",
            DocumentSemantics::Session,
            json!({ "text": "" }),
        );
        let storage = Arc::new(ControlledStorage::new());
        let watching: Arc<Mutex<Option<tokio::task::JoinHandle<String>>>> = Arc::default();
        let held: Arc<Mutex<Option<Arc<Gate>>>> = Arc::default();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let late = {
            let (storage, watching, held, harness_ref, notes) = (
                storage.clone(),
                watching.clone(),
                held.clone(),
                harness_ref.clone(),
                notes.clone(),
            );
            one_step(
                "test.late-watch",
                handler(move |_task, runtime, _ctx| {
                    let (storage, watching, held, harness_ref, notes) = (
                        storage.clone(),
                        watching.clone(),
                        held.clone(),
                        harness_ref.clone(),
                        notes.clone(),
                    );
                    async move {
                        *held.lock() = Some(Arc::new(storage.hold_commits()));
                        let harness = harness_ref.lock().clone().unwrap();
                        tokio::spawn(append_blocker(harness.as_ref(), runtime.conversation_id()));
                        // Starts after the handler returned, so its line job queues behind the step that ends the
                        // invocation.
                        set_timeout_0(move || {
                            let acquiring =
                                runtime.watch_doc(&notes, DocArgs::session(), &context());
                            *watching.lock() = Some(tokio::spawn(async move {
                                match acquiring.await {
                                    Ok(watch) => format!("acquired: {}", watch.is_some()),
                                    Err(error) => message(&error),
                                }
                            }));
                        });
                        Ok(())
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&late]).await;
        *harness_ref.lock() = Some(harness.clone());
        set_session_text(harness.as_ref(), &notes, "x").await;
        let id = start(root.as_ref(), &late).await;
        harness.resume().unwrap();
        eventually(|| held.lock().is_some()).await;
        let gate = held.lock().clone().unwrap();
        gate.entered().await;
        eventually(|| watching.lock().is_some()).await;
        gate.release();
        let watching = watching.lock().take().unwrap();
        let ended = watching.await.unwrap();
        assert!(ended.contains("invocation has ended"), "{ended}");
        assert_match_object(
            &outcome(harness.as_ref(), id).await,
            &json!({ "status": "faulted" }),
        );
        harness.close(&context()).await.unwrap();
    }
}

mod task_scheduling {
    use super::*;
    use pi_durable::harness::types::SubmissionDraft;
    use pi_durable::ids::id_from_number;
    use pi_durable::types::ScanOrder;

    fn input(content: &str) -> SubmissionDraft {
        serde_json::from_value(json!({ "type": "input", "content": content }))
            .expect("a submission draft")
    }

    /// The publication a test holds back, and whether it let it go.
    #[derive(Default)]
    struct Held {
        publication: Option<Publish>,
        released: bool,
    }

    /// `queueMicrotask(publish)`: runs it once the current job yields.
    fn queue_microtask(publish: Publish) {
        tokio::spawn(async move { publish() });
    }

    /// `session.touch = (key) => { ...; return touch(key) }`: call `hook` with every key the Session touches.
    fn on_touch(harness: &dyn Harness, hook: impl Fn(&str) + Send + Sync + 'static) {
        harness_impl(harness)
            .unwrap()
            .session()
            .set_touch_hook(Some(Arc::new(hook)));
    }

    /// The batch makes a task terminal whose record `matches`.
    fn ends(writes: &[StorageWrite], matches: impl Fn(&TaskRecord) -> bool) -> bool {
        writes.iter().any(|write| {
            matches!(write, StorageWrite::Task { value }
                if value.state.status() == TaskStatus::Terminal && matches(value))
        })
    }

    /// A one-phase task that creates `child` owned by itself and completes while it lives, held as `completing`.
    fn holder(name: &str, child: &JsonTask) -> JsonTask {
        let child = child.clone();
        one_step(
            name,
            handler(move |task, runtime, ctx| {
                let child = child.clone();
                async move {
                    let task_id = task.id;
                    runtime
                        .commit(
                            Box::new(move |tx, _current| {
                                async move {
                                    tx.create_task(
                                        &child,
                                        JsonValue::Null,
                                        TaskOptions::new(TaskOwnership::Task { task_id }),
                                    )
                                    .await?;
                                    Ok(None)
                                }
                                .boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await?;
                    // The child is still live: the outcome is held as `completing` until a reconcile pass finalizes
                    // it.
                    commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                }
            }),
            None,
        )
    }

    // #11892
    #[tokio::test]
    async fn finalizes_a_holder_whose_last_child_is_published_while_a_finalize_pass_plans_other_holders()
     {
        let storage = Arc::new(HookedStorage::default());
        let gate = deferred::<()>();
        let held_child = gated("test.held-child", gate.promise.clone());
        let other_child = gated("test.other-child", gate.promise.clone());
        let held_task = holder("test.held", &held_child);
        let other_task = holder("test.other", &other_child);
        let Root { harness, root, .. } = open_root_in(
            storage.clone(),
            &[&held_child, &other_child, &held_task, &other_task],
        )
        .await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: `gate.resolve()` queues both
        // children's continuations at once, so the other child's publication comes first, as the hooks expect. Off the
        // core each wakeup enters the core on its own, and the held child could run ahead of the other one.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let other = start(root.as_ref(), &other_task).await;
                let held = start(root.as_ref(), &held_task).await;
                harness.resume().unwrap();
                {
                    let harness = harness.clone();
                    eventually(move || {
                        let harness = harness.clone();
                        async move {
                            task_status(harness.as_ref(), other).await
                                == Some(TaskStatus::Completing)
                                && task_status(harness.as_ref(), held).await
                                    == Some(TaskStatus::Completing)
                        }
                        .boxed()
                    })
                    .await;
                }
                flush().await;
                // Both children end together. The other child's publication asks for a finalize pass over its holder alone; the
                // held child's terminal record is published from that pass's decision region, after the pass took its checks.
                let state: Arc<Mutex<Held>> = Arc::default();
                {
                    let state = state.clone();
                    *storage.publishing.lock() =
                        Some(Arc::new(Box::new(move |storage, publish| {
                            let held_child_ended =
                                storage.commits.lock().last().is_some_and(|writes| {
                                    ends(writes, |task| task.kind == "test.held-child")
                                });
                            let mut state = state.lock();
                            if !state.released && state.publication.is_none() && held_child_ended {
                                state.publication = Some(publish);
                            } else {
                                drop(state);
                                publish();
                            }
                        })));
                }
                {
                    let state = state.clone();
                    let other_key = format!("task:{other}");
                    on_touch(harness.as_ref(), move |key| {
                        let mut state = state.lock();
                        if state.publication.is_some() && key == other_key {
                            queue_microtask(state.publication.take().unwrap());
                            state.released = true;
                        }
                    });
                }
                gate.resolve(());
                eventually(|| state.lock().released).await;
                eventually_status(&harness, held, TaskStatus::Terminal).await;
                assert_eq!(
                    task_status(harness.as_ref(), other).await,
                    Some(TaskStatus::Terminal)
                );
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    // #11892
    #[tokio::test]
    async fn runs_a_waiter_whose_last_dependency_is_published_while_a_reservation_pass_plans() {
        let storage = Arc::new(HookedStorage::default());
        let gate = deferred::<()>();
        let on: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let child = gated("test.held-child", gate.promise.clone());
        let parent_task = {
            let (child, on) = (child.clone(), on.clone());
            one_step(
                "test.held-parent",
                handler(move |task, runtime, ctx| {
                    let (child, on) = (child.clone(), on.clone());
                    async move {
                        let task_id = task.id;
                        runtime
                            .commit(
                                Box::new(move |tx, _current| {
                                    async move {
                                        let child = tx
                                            .create_task(
                                                &child,
                                                JsonValue::Null,
                                                TaskOptions::new(TaskOwnership::Task { task_id }),
                                            )
                                            .await?;
                                        *on.lock() = vec![task_id, child];
                                        Ok(None)
                                    }
                                    .boxed()
                                }),
                                &ctx,
                                None,
                            )
                            .await?;
                        // The child is still live: the outcome is held as `completing` until a reconcile pass
                        // finalizes it.
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
                None,
            )
        };
        let waiter_task = {
            let on = on.clone();
            define(
                "test.waiter",
                json!({ "phase": "wait" }),
                vec![
                    (
                        "wait",
                        handler(move |_task, runtime, ctx| {
                            let on = on.lock().clone();
                            commit_next(&runtime, &ctx, waiting(json!({ "phase": "resume" }), on))
                        }),
                    ),
                    (
                        "resume",
                        handler(|_task, runtime, ctx| {
                            commit_next(&runtime, &ctx, completed(JsonValue::Null))
                        }),
                    ),
                ],
                abort_test(),
            )
        };
        let Root { harness, root, .. } =
            open_root_in(storage.clone(), &[&parent_task, &child, &waiter_task]).await;
        let parent = start(root.as_ref(), &parent_task).await;
        harness.resume().unwrap();
        eventually_status(&harness, parent, TaskStatus::Completing).await;
        let waiter = start(root.as_ref(), &waiter_task).await;
        eventually_status(&harness, waiter, TaskStatus::Waiting).await;
        flush().await;
        // The waiter waits on the parent and its child. The child's publication makes the waiter a candidate and asks for
        // the reconcile pass that finalizes the parent, admitted before the reservation pass. The parent's terminal record
        // is held until that pass, which still sees the parent live, has decided to drop the waiter; it is published before
        // the pass applies that decision.
        let state: Arc<Mutex<Held>> = Arc::default();
        {
            let state = state.clone();
            *storage.publishing.lock() = Some(Arc::new(Box::new(move |storage, publish| {
                let parent_ended = storage
                    .commits
                    .lock()
                    .iter()
                    .any(|writes| ends(writes, |task| task.id == parent));
                let mut state = state.lock();
                if !state.released && state.publication.is_none() && parent_ended {
                    state.publication = Some(publish);
                } else {
                    drop(state);
                    publish();
                }
            })));
        }
        {
            let state = state.clone();
            let waiter_key = format!("task:{waiter}");
            on_touch(harness.as_ref(), move |key| {
                let mut state = state.lock();
                if state.publication.is_some() && key == waiter_key {
                    let publish = state.publication.take().unwrap();
                    state.released = true;
                    queue_microtask(publish);
                }
            });
        }
        gate.resolve(());
        eventually(|| state.lock().released).await;
        eventually_status(&harness, waiter, TaskStatus::Terminal).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_the_harness_on_a_failed_reservation_commit_reopening_runs_the_task() {
        let runs = Arc::new(AtomicUsize::new(0));
        let once = {
            let runs = runs.clone();
            one_step(
                "test.once",
                handler(move |_task, runtime, ctx| {
                    runs.fetch_add(1, Ordering::SeqCst);
                    commit_next(&runtime, &ctx, completed(JsonValue::Null))
                }),
                None,
            )
        };
        let storage = Arc::new(ControlledStorage::new());
        let Root {
            harness,
            root,
            reports,
            ..
        } = open_root_in(storage.clone(), &[&once]).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the storage failure is armed
        // before the core goes on after the task's start, so the reservation commit is the one that fails.
        let on_core = harness.clone();
        let id = on_core
            .run_on_core({
                let (storage, runs, once) = (storage.clone(), runs.clone(), once.clone());
                move || async move {
                    let id = start(root.as_ref(), &once).await;
                    let waiting = harness.wait_for_task(id, &context());
                    let failure = plain_error("disk gone");
                    storage.fail_next_commit(failure.clone());
                    harness.resume().unwrap();
                    let end = harness.closed().await;
                    assert_failed_end(end, &failure);
                    {
                        let reports = reports.lock();
                        assert_eq!(reports.len(), 1);
                        assert!(reports[0].ptr_eq(&failure));
                    }
                    // The pending wait and every later call get SessionFailed with the storage error.
                    assert_session_failed(waiting.await, Some(&failure));
                    assert_session_failed(harness.get_task(id, &context()).await, Some(&failure));
                    assert_session_failed(
                        root.submit(input("x"), &context()).await.map(|_| ()),
                        None,
                    );
                    assert_eq!(runs.load(Ordering::SeqCst), 0);
                    harness.close(&context()).await.unwrap();
                    id
                }
            })
            .await;

        storage.reopen();
        let reopened = open_root_in(storage.clone(), &[&once]).await;
        reopened.harness.resume().unwrap();
        assert_eq!(
            outcome(reopened.harness.as_ref(), id).await["status"],
            "completed"
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        reopened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_the_harness_instead_of_running_a_task_again_when_its_fault_write_fails() {
        let runs = Arc::new(AtomicUsize::new(0));
        let storage = Arc::new(ControlledStorage::new());
        let failure = plain_error("disk gone");
        let throws = {
            let (runs, storage, failure) = (runs.clone(), storage.clone(), failure.clone());
            one_step(
                "test.failed-fault",
                handler(move |_task, _runtime, _ctx| {
                    // The next commit is the step's fault write.
                    if runs.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
                        storage.fail_next_commit(failure.clone());
                    }
                    async { Err(plain_error("boom")) }
                }),
                None,
            )
        };
        let Root {
            harness,
            root,
            reports,
            ..
        } = open_root_in(storage.clone(), &[&throws]).await;
        let id = start(root.as_ref(), &throws).await;
        harness.resume().unwrap();
        assert_failed_end(harness.closed().await, &failure);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        {
            let reports = reports.lock();
            assert_eq!(reports.len(), 1);
            assert!(reports[0].ptr_eq(&failure));
        }
        harness.close(&context()).await.unwrap();

        // Reopening recovers the task as after a crash: still running, so its phase runs again.
        storage.reopen();
        let reopened = open_root_in(storage.clone(), &[&throws]).await;
        reopened.harness.resume().unwrap();
        assert_eq!(
            outcome(reopened.harness.as_ref(), id).await,
            json!({ "status": "faulted", "error": { "message": "boom" } })
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        reopened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn waits_for_harness_and_conversation_idleness_counting_blocked_work_and_ignoring_background_tasks()
     {
        type Gates = Arc<Mutex<Vec<(TaskId, crate::task_support::Deferred<()>)>>>;
        let gates: Gates = Arc::default();
        let open_gate = |gates: &Gates, id: TaskId| {
            let gates = gates.lock();
            let (_, gate) = gates.iter().find(|(known, _)| *known == id).unwrap();
            gate.resolve(());
        };
        let gated_task = {
            let gates = gates.clone();
            one_step(
                "test.gated",
                handler(move |task, runtime, ctx| {
                    let gates = gates.clone();
                    async move {
                        let gate = deferred::<()>();
                        gates.lock().push((task.id, gate.clone()));
                        let _ = gate.promise.await;
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root(&[&gated_task]).await;
        harness.wait_for_idle(&context()).await.unwrap();
        let other = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        let foreground = start(root.as_ref(), &gated_task).await;
        let background = create(root.as_ref(), &gated_task, JsonValue::Null, true)
            .await
            .unwrap();
        let elsewhere = start(other.as_ref(), &gated_task).await;
        // Work that has not started yet is live; cancelling a wait only rejects that wait.
        let cancelled = AbortController::new();
        let cancelled_wait = tokio::spawn(harness.wait_for_idle(&with_signal(&cancelled)));
        cancelled.abort(Some(plain_error("stop waiting")));
        assert_throws(cancelled_wait.await.unwrap(), "stop waiting");
        let aborted = AbortController::new();
        aborted.abort(Some(plain_error("already cancelled")));
        assert_throws(
            root.wait_for_idle(&with_signal(&aborted)).await,
            "already cancelled",
        );
        harness.resume().unwrap();
        eventually(|| gates.lock().len() == 3).await;
        let root_idle = tokio::spawn(root.wait_for_idle(&context()));
        let harness_idle = tokio::spawn(harness.wait_for_idle(&context()));
        open_gate(&gates, foreground);
        root_idle.await.unwrap().unwrap();
        flush().await;
        assert!(!harness_idle.is_finished());
        open_gate(&gates, elsewhere);
        harness_idle.await.unwrap().unwrap();
        assert_eq!(
            task_status(harness.as_ref(), background).await,
            Some(TaskStatus::Running)
        );
        open_gate(&gates, background);
        harness.wait_for_task(background, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
        assert_throws(harness.wait_for_idle(&context()).await, "closed");
        assert_throws(root.wait_for_idle(&context()).await, "closed");
    }

    // #10546
    #[tokio::test]
    async fn pages_the_newest_tasks_first_without_scanning_older_ones() {
        let idle = one_step(
            "test.idle",
            handler(|_task, _runtime, _ctx| async { Ok(()) }),
            None,
        );
        let Root { harness, root, .. } = open_root(&[&idle]).await;
        let mut ids: Vec<TaskId> = Vec::new();
        for _index in 0..5 {
            ids.push(start(root.as_ref(), &idle).await);
        }
        let first = harness_commit(harness.as_ref(), |tx| {
            async move {
                tx.scan_tasks(
                    TaskQuery {
                        order: Some(ScanOrder::Descending),
                        ..Default::default()
                    },
                    2,
                    None,
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            first.items.iter().map(|task| task.id).collect::<Vec<_>>(),
            [ids[4], ids[3]]
        );
        let next = first.next.clone();
        let second = harness_commit(harness.as_ref(), move |tx| {
            async move { tx.scan_tasks(TaskQuery::default(), 2, next).await }.boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            second.items.iter().map(|task| task.id).collect::<Vec<_>>(),
            [ids[2], ids[1]]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_unknown_tasks_and_reports_terminal_tasks() {
        let done = one_step(
            "test.quick",
            handler(|_task, runtime, ctx| commit_next(&runtime, &ctx, completed(JsonValue::Null))),
            None,
        );
        let Root { harness, root, .. } = open_root(&[&done]).await;
        let unknown: TaskId = id_from_number(999_999);
        assert!(get_task(harness.as_ref(), unknown).await.is_none());
        assert_throws(
            harness.wait_for_task(unknown, &context()).await,
            "does not exist",
        );
        assert_throws(
            harness.abort_task(unknown, &context()).await,
            "does not exist",
        );
        let id = start(root.as_ref(), &done).await;
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_match_object(
            &js_of(&harness.wait_for_task(id, &context()).await.unwrap()),
            &json!({ "state": { "status": "terminal" } }),
        );
        assert_eq!(
            harness.abort_task(id, &context()).await.unwrap(),
            AbortTaskResult::Terminal
        );
        harness.close(&context()).await.unwrap();
        assert_throws(harness.resume(), "closed");
    }

    #[tokio::test]
    async fn rejects_task_waits_cancelled_or_closed_while_queued_on_the_line_and_pending_waits_on_close()
     {
        let gate = deferred::<()>();
        let blocking = gated("test.wait-close", gate.promise.clone());
        let storage = Arc::new(ControlledStorage::new());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&blocking]).await;
        let id = start(root.as_ref(), &blocking).await;

        // Hold the line with a commit, then queue waits behind it.
        let held = storage.hold_commits();
        let blocker = tokio::spawn(append_blocker(harness.as_ref(), root.id()));
        held.entered().await;
        let controller = AbortController::new();
        let cancelled_while_queued =
            tokio::spawn(harness.wait_for_task(id, &with_signal(&controller)));
        controller.abort(Some(plain_error("wait cancelled")));
        held.release();
        blocker.await.unwrap().unwrap();
        assert_throws(cancelled_while_queued.await.unwrap(), "wait cancelled");

        let pending = tokio::spawn(harness.wait_for_task(id, &context()));
        let idle = tokio::spawn(harness.wait_for_idle(&context()));
        let conversation_idle = tokio::spawn(root.wait_for_idle(&context()));
        flush().await;
        let held_again = storage.hold_commits();
        let blocker_again = tokio::spawn(append_blocker(harness.as_ref(), root.id()));
        held_again.entered().await;
        let closed_while_queued = tokio::spawn(harness.wait_for_task(id, &context()));
        let closing = tokio::spawn(harness.close(&context()));
        held_again.release();
        blocker_again.await.unwrap().unwrap();
        assert_throws(closed_while_queued.await.unwrap(), "closed");
        assert_throws(pending.await.unwrap(), "closed");
        assert_throws(idle.await.unwrap(), "closed");
        assert_throws(conversation_idle.await.unwrap(), "closed");
        gate.resolve(());
        closing.await.unwrap().unwrap();
    }
}

mod task_abort {
    use super::*;

    #[tokio::test]
    async fn rejects_the_run_s_commits_and_memo_writes_after_the_mark_and_settles_through_a_fresh_abort_invocation()
     {
        let reached = deferred::<()>();
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        let memo_read: Arc<Mutex<Option<JsonValue>>> = Arc::default();
        let abort_runtimes: Arc<Mutex<Vec<pi_js::abort::AbortSignal>>> = Arc::default();
        let run_runtime: Arc<Mutex<Option<pi_js::abort::AbortSignal>>> = Arc::default();
        let marked = {
            let (reached, errors, memo_read, run_runtime) = (
                reached.clone(),
                errors.clone(),
                memo_read.clone(),
                run_runtime.clone(),
            );
            let abort_runtimes = abort_runtimes.clone();
            one_step(
                "test.marked",
                handler(move |_task, runtime, ctx| {
                    let (reached, errors, memo_read, run_runtime) = (
                        reached.clone(),
                        errors.clone(),
                        memo_read.clone(),
                        run_runtime.clone(),
                    );
                    async move {
                        *run_runtime.lock() = Some(runtime.signal());
                        runtime.memo_or("kept", json!(1), &ctx).await?;
                        reached.resolve(());
                        // Keep working after the signal: every later write of this run must reject.
                        let _ = aborted::<()>(runtime.signal()).await;
                        *memo_read.lock() = runtime.memo("kept", &context()).await?;
                        if let Err(error) = runtime.memo_or("late", json!(2), &context()).await {
                            errors.lock().push(message(&error));
                        }
                        if let Err(error) =
                            commit_next(&runtime, &context(), completed(JsonValue::Null)).await
                        {
                            errors.lock().push(message(&error));
                        }
                        Ok(())
                    }
                }),
                Some(handler(move |_task, runtime, ctx| {
                    add_runtime(&abort_runtimes, &runtime);
                    runtime.commit(
                        Box::new(|_tx, current| {
                            async move {
                                assert!(current.abort_requested);
                                assert_eq!(
                                    serde_json::to_value(&current.memos).unwrap(),
                                    json!({ "kept": 1 })
                                );
                                Ok(Some(aborted_with("mark")))
                            }
                            .boxed()
                        }),
                        &ctx,
                        None,
                    )
                })),
            )
        };
        let Root { harness, root, .. } = open_root(&[&marked]).await;
        let id = start(root.as_ref(), &marked).await;
        harness.resume().unwrap();
        let _ = reached.promise.clone().await;
        assert_eq!(
            harness.abort_task(id, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "mark" })
        );
        assert_eq!(*memo_read.lock(), Some(json!(1)));
        let mark = format!("Task {id} has a durable abort mark");
        assert_eq!(strings(&errors), [mark.clone(), mark]);
        {
            let abort_runtimes = abort_runtimes.lock();
            assert_eq!(abort_runtimes.len(), 1);
            assert!(!abort_runtimes[0].ptr_eq(run_runtime.lock().as_ref().unwrap()));
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn starts_no_further_phase_after_a_mark_that_lands_during_a_phase_with_progress() {
        let reached = deferred::<()>();
        let proceed = deferred::<()>();
        let phases: Arc<Mutex<Vec<String>>> = Arc::default();
        let two = {
            let (one_phases, two_phases, abort_phases) =
                (phases.clone(), phases.clone(), phases.clone());
            let (reached, proceed) = (reached.clone(), proceed.clone());
            define(
                "test.mark-boundary",
                json!({ "phase": "one" }),
                vec![
                    (
                        "one",
                        handler(move |_task, runtime, ctx| {
                            let (phases, reached, proceed) =
                                (one_phases.clone(), reached.clone(), proceed.clone());
                            async move {
                                push(&phases, "one");
                                commit_next(&runtime, &ctx, running(json!({ "phase": "two" })))
                                    .await?;
                                reached.resolve(());
                                // Ignores the signal and returns normally after the mark.
                                let _ = proceed.promise.await;
                                Ok(())
                            }
                        }),
                    ),
                    (
                        "two",
                        handler(move |_task, _runtime, _ctx| {
                            push(&two_phases, "two");
                            async { Ok(()) }
                        }),
                    ),
                ],
                handler(move |_task, runtime, ctx| {
                    push(&abort_phases, "abort");
                    commit_next(&runtime, &ctx, aborted_with("boundary"))
                }),
            )
        };
        let Root { harness, root, .. } = open_root(&[&two]).await;
        let id = start(root.as_ref(), &two).await;
        harness.resume().unwrap();
        let _ = reached.promise.clone().await;
        let aborting = mark_durably(&harness, id).await;
        proceed.resolve(());
        assert_eq!(aborting.await.unwrap().unwrap(), AbortTaskResult::Marked);
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "boundary" })
        );
        assert_eq!(strings(&phases), ["one", "abort"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn signals_and_joins_the_run_before_returning_then_runs_the_abort_handler() {
        let reached = deferred::<()>();
        let run_ended = Arc::new(AtomicBool::new(false));
        let signalled = {
            let (reached, run_ended) = (reached.clone(), run_ended.clone());
            one_step(
                "test.signalled",
                handler(move |_task, runtime, _ctx| {
                    let (reached, run_ended) = (reached.clone(), run_ended.clone());
                    async move {
                        reached.resolve(());
                        let result = aborted::<()>(runtime.signal()).await;
                        run_ended.store(true, Ordering::SeqCst);
                        result
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root(&[&signalled]).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the `close()` after the awaited
        // `abortTask()` seals before the drain starts the abort handler.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let id = start(root.as_ref(), &signalled).await;
                harness.resume().unwrap();
                let _ = reached.promise.clone().await;
                assert_eq!(
                    harness.abort_task(id, &context()).await.unwrap(),
                    AbortTaskResult::Marked
                );
                assert!(run_ended.load(Ordering::SeqCst));
                assert_eq!(
                    harness.abort_task(id, &context()).await.unwrap(),
                    AbortTaskResult::Marked
                );
                assert_eq!(
                    outcome(harness.as_ref(), id).await,
                    json!({ "status": "aborted", "reason": "test" })
                );
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn aborts_waiting_work_before_its_wait_ends_and_faults_abort_handlers_that_throw_or_settle_nothing()
     {
        let gate = deferred::<()>();
        let first_task = gated("test.dependency", gate.promise.clone());
        let first: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let wait = |first: &Arc<Mutex<Option<TaskId>>>| {
            let first = first.clone();
            handler(move |_task, runtime, ctx| {
                let on = vec![first.lock().unwrap()];
                commit_next(&runtime, &ctx, waiting(json!({ "phase": "run" }), on))
            })
        };
        let lazy = one_step(
            "test.lazy-abort",
            wait(&first),
            Some(handler(|_task, _runtime, _ctx| async { Ok(()) })),
        );
        let throwing = one_step(
            "test.throwing-abort",
            wait(&first),
            Some(handler(|_task, _runtime, _ctx| async {
                Err(plain_error("abort failed"))
            })),
        );
        let Root { harness, root, .. } = open_root(&[&first_task, &lazy, &throwing]).await;
        let first_id = start(root.as_ref(), &first_task).await;
        *first.lock() = Some(first_id);
        let lazy_id = start(root.as_ref(), &lazy).await;
        let throwing_id = start(root.as_ref(), &throwing).await;
        harness.resume().unwrap();
        eventually_status(&harness, throwing_id, TaskStatus::Waiting).await;
        eventually_status(&harness, lazy_id, TaskStatus::Waiting).await;
        harness.abort_task(lazy_id, &context()).await.unwrap();
        harness.abort_task(throwing_id, &context()).await.unwrap();
        assert_eq!(
            outcome(harness.as_ref(), lazy_id).await,
            json!({
                "status": "faulted",
                "error": { "message": format!("Abort handler of task {lazy_id} returned without a terminal outcome") },
            })
        );
        assert_eq!(
            outcome(harness.as_ref(), throwing_id).await,
            json!({ "status": "faulted", "error": { "message": "abort failed" } })
        );
        assert_eq!(
            task_status(harness.as_ref(), first_id).await,
            Some(TaskStatus::Running)
        );
        gate.resolve(());
        harness.wait_for_task(first_id, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn does_not_signal_a_running_abort_handler_when_aborted_again_and_a_cancelled_caller_leaves_the_mark_durable()
     {
        let reached = deferred::<()>();
        let proceed = deferred::<()>();
        let run_release = deferred::<()>();
        let abort_signalled: Arc<Mutex<Option<bool>>> = Arc::default();
        let aborts = Arc::new(AtomicUsize::new(0));
        let run = {
            let run_release = run_release.clone();
            let (reached, proceed, abort_signalled, aborts) = (
                reached.clone(),
                proceed.clone(),
                abort_signalled.clone(),
                aborts.clone(),
            );
            one_step(
                "test.abort-again",
                handler(move |_task, _runtime, _ctx| {
                    let run_release = run_release.clone();
                    async move {
                        // Ignores the signal, so the first caller is still joining when it gives up.
                        let _ = run_release.promise.await;
                        Ok(())
                    }
                }),
                Some(handler(move |_task, runtime, ctx| {
                    let (reached, proceed, abort_signalled, aborts) = (
                        reached.clone(),
                        proceed.clone(),
                        abort_signalled.clone(),
                        aborts.clone(),
                    );
                    async move {
                        aborts.fetch_add(1, Ordering::SeqCst);
                        reached.resolve(());
                        let _ = proceed.promise.await;
                        *abort_signalled.lock() = Some(runtime.signal().aborted());
                        commit_next(&runtime, &ctx, aborted_with("once")).await
                    }
                })),
            )
        };
        let Root { harness, root, .. } = open_root(&[&run]).await;
        let id = start(root.as_ref(), &run).await;
        harness.resume().unwrap();
        flush().await;
        // This caller gives up while joining; the mark and the abort invocation are unaffected.
        let controller = AbortController::new();
        let cancelled = tokio::spawn(harness.abort_task(id, &with_signal(&controller)));
        while !get_task(harness.as_ref(), id)
            .await
            .is_some_and(|task| task.abort_requested)
        {
            flush().await;
        }
        controller.abort(Some(plain_error("caller gave up")));
        assert_throws(cancelled.await.unwrap(), "caller gave up");
        run_release.resolve(());
        let _ = reached.promise.clone().await;
        assert_eq!(
            harness.abort_task(id, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        proceed.resolve(());
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "once" })
        );
        assert_eq!(*abort_signalled.lock(), Some(false));
        assert_eq!(aborts.load(Ordering::SeqCst), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_terminal_outcome_committed_by_an_abort_handler_that_throws_afterwards() {
        let run = one_step(
            "test.abort-then-throw",
            handler(|_task, runtime, _ctx| aborted::<()>(runtime.signal())),
            Some(handler(|_task, runtime, ctx| async move {
                commit_next(&runtime, &ctx, aborted_with("done")).await?;
                Err(plain_error("after terminal"))
            })),
        );
        let Root { harness, root, .. } = open_root(&[&run]).await;
        let id = start(root.as_ref(), &run).await;
        harness.resume().unwrap();
        flush().await;
        harness.abort_task(id, &context()).await.unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "done" })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_starts_phase_one_when_the_abort_lands_while_the_reservation_settles() {
        let ran = Arc::new(AtomicBool::new(false));
        let reserved = {
            let ran = ran.clone();
            one_step(
                "test.reserved",
                handler(move |_task, runtime, _ctx| {
                    ran.store(true, Ordering::SeqCst);
                    aborted::<()>(runtime.signal())
                }),
                None,
            )
        };
        let storage = Arc::new(ControlledStorage::new());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&reserved]).await;
        let id = start(root.as_ref(), &reserved).await;
        let held = storage.hold_commits();
        harness.resume().unwrap();
        held.entered().await;
        // The reservation commit is in storage; the abort mark commit queues behind it.
        let aborting = tokio::spawn(harness.abort_task(id, &context()));
        held.release();
        assert_eq!(aborting.await.unwrap().unwrap(), AbortTaskResult::Marked);
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "test" })
        );
        assert!(!ran.load(Ordering::SeqCst));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_an_abort_mark_win_over_a_fault_that_races_it() {
        let storage = Arc::new(ControlledStorage::new());
        let marking: Arc<Mutex<Option<Spawned<AbortTaskResult>>>> = Arc::default();
        let held: Arc<Mutex<Option<Arc<Gate>>>> = Arc::default();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let racing = {
            let (storage, marking, held, harness_ref) = (
                storage.clone(),
                marking.clone(),
                held.clone(),
                harness_ref.clone(),
            );
            one_step(
                "test.racing-fault",
                handler(move |task, _runtime, _ctx| {
                    let (storage, marking, held, harness_ref) = (
                        storage.clone(),
                        marking.clone(),
                        held.clone(),
                        harness_ref.clone(),
                    );
                    async move {
                        let gate = Arc::new(storage.hold_commits());
                        *held.lock() = Some(gate.clone());
                        let harness = harness_ref.lock().clone().unwrap();
                        *marking.lock() =
                            Some(tokio::spawn(harness.abort_task(task.id, &context())));
                        gate.entered().await;
                        // The mark is in storage but not committed when the handler throws, so the fault commit
                        // queues behind it.
                        Err(plain_error("would fault"))
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&racing]).await;
        *harness_ref.lock() = Some(harness.clone());
        let id = start(root.as_ref(), &racing).await;
        harness.resume().unwrap();
        eventually(|| held.lock().is_some()).await;
        let gate = held.lock().clone().unwrap();
        gate.entered().await;
        flush().await;
        gate.release();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "test" })
        );
        let marking = marking.lock().take().unwrap();
        assert_eq!(marking.await.unwrap().unwrap(), AbortTaskResult::Marked);
        harness.close(&context()).await.unwrap();
    }
}

mod task_close {
    use super::*;
    use pi_ai::models::create_models;
    use pi_durable::harness::registry::create_registry;
    use pi_durable::harness::types::{
        HarnessModels, HarnessOptions, Registry, RegistryListener, RegistryReader,
        RegistrySnapshot, ToolRegistration, Unsubscribe,
    };

    use crate::harness_support::add_task;

    /// The statuses of every write of task `id` that reached storage, in order.
    fn task_writes(storage: &ControlledStorage, id: TaskId) -> Vec<JsonValue> {
        storage
            .commits
            .lock()
            .iter()
            .flatten()
            .filter_map(|write| match write {
                StorageWrite::Task { value } if value.id == id => {
                    Some(js_of(&value)["state"]["status"].clone())
                }
                _ => None,
            })
            .collect()
    }

    /// `storage.commits.at(-n)` as JSON.
    fn commit_at(storage: &ControlledStorage, from_end: usize) -> JsonValue {
        let commits = storage.commits.lock();
        js_of(&commits[commits.len() - from_end])
    }

    /// The task writes of `storage.commits.at(-n)` as JSON.
    fn task_writes_at(storage: &ControlledStorage, from_end: usize) -> JsonValue {
        let commits = storage.commits.lock();
        js_of(
            &commits[commits.len() - from_end]
                .iter()
                .filter(|write| matches!(write, StorageWrite::Task { .. }))
                .collect::<Vec<_>>(),
        )
    }

    #[tokio::test]
    async fn stops_without_outcomes_and_starts_no_fresh_phase_or_abort_invocation_while_closing() {
        let reached = deferred::<()>();
        let proceed = deferred::<()>();
        let phases: Arc<Mutex<Vec<String>>> = Arc::default();
        let abort_ran = Arc::new(AtomicBool::new(false));
        let two = {
            let (one_phases, two_phases) = (phases.clone(), phases.clone());
            let (reached, proceed, abort_ran) =
                (reached.clone(), proceed.clone(), abort_ran.clone());
            define(
                "test.two",
                json!({ "phase": "one" }),
                vec![
                    (
                        "one",
                        handler(move |_task, runtime, ctx| {
                            let (phases, reached, proceed) =
                                (one_phases.clone(), reached.clone(), proceed.clone());
                            async move {
                                push(&phases, "one");
                                commit_next(&runtime, &ctx, running(json!({ "phase": "two" })))
                                    .await?;
                                reached.resolve(());
                                // Ignores signals and returns normally once released; the closing rule wins over the
                                // next phase.
                                let _ = proceed.promise.await;
                                Ok(())
                            }
                        }),
                    ),
                    (
                        "two",
                        handler(move |_task, _runtime, _ctx| {
                            push(&two_phases, "two");
                            async { Ok(()) }
                        }),
                    ),
                ],
                handler(move |_task, _runtime, _ctx| {
                    abort_ran.store(true, Ordering::SeqCst);
                    async { Ok(()) }
                }),
            )
        };
        let storage = Arc::new(ControlledStorage::new());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&two]).await;
        let id = start(root.as_ref(), &two).await;
        harness.resume().unwrap();
        let _ = reached.promise.clone().await;
        let aborting = mark_durably(&harness, id).await;
        let record = get_task(harness.as_ref(), id).await;
        let commits = storage.commit_count();
        let closing = tokio::spawn(harness.close(&context()));
        proceed.resolve(());
        closing.await.unwrap().unwrap();
        assert_eq!(aborting.await.unwrap().unwrap(), AbortTaskResult::Marked);
        // No outcome: close writes only the stopped task back as pending, so a reopen counts no restart.
        assert_eq!(storage.commit_count(), commits + 1);
        assert_match_object(
            &commit_at(&storage, 1),
            &json!([{
                "type": "task",
                "value": {
                    "id": js_of(&id),
                    "abortRequested": true,
                    "state": { "status": "pending", "checkpoint": { "phase": "two" } },
                },
            }]),
        );
        assert_eq!(strings(&phases), ["one"]);
        assert!(!abort_ran.load(Ordering::SeqCst));
        assert_match_object(
            &js_of(&record),
            &json!({
                "abortRequested": true,
                "state": { "status": "running", "checkpoint": { "phase": "two" } },
            }),
        );
        assert_throws(
            harness_commit(harness.as_ref(), |_tx| async { Ok(()) }.boxed()).await,
            "closed",
        );
    }

    #[tokio::test]
    async fn seals_admission_before_signalling_handlers_and_stops_watches_before_joining_them() {
        let notes = doc(
            "test.close-notes",
            DocumentSemantics::Session,
            json!({ "text": "" }),
        );
        let reached = deferred::<()>();
        type Pending = Arc<Mutex<Option<BoxFuture<'static, Result<(), AbortReason>>>>>;
        let from_listener: Pending = Arc::default();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let watch_end: Arc<Mutex<Option<WatchEnd>>> = Arc::default();
        let stubborn = {
            let (reached, from_listener, harness_ref, watch_end, notes) = (
                reached.clone(),
                from_listener.clone(),
                harness_ref.clone(),
                watch_end.clone(),
                notes.clone(),
            );
            one_step(
                "test.stubborn",
                handler(move |_task, runtime, _ctx| {
                    let (reached, from_listener, harness_ref, watch_end, notes) = (
                        reached.clone(),
                        from_listener.clone(),
                        harness_ref.clone(),
                        watch_end.clone(),
                        notes.clone(),
                    );
                    async move {
                        // Uses a context close does not cancel, then waits for the watch to close.
                        let watch = runtime
                            .watch_doc(&notes, DocArgs::session(), &context())
                            .await?
                            .expect("the document exists");
                        runtime.signal().add_abort_listener(move || {
                            let harness = harness_ref.lock().clone().unwrap();
                            *from_listener.lock() = Some(harness_commit(harness.as_ref(), |_tx| {
                                async { Ok(()) }.boxed()
                            }));
                        });
                        reached.resolve(());
                        *watch_end.lock() = Some(watch.closed().await);
                        Ok(())
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root(&[&stubborn]).await;
        *harness_ref.lock() = Some(harness.clone());
        set_session_text(harness.as_ref(), &notes, "x").await;
        start(root.as_ref(), &stubborn).await;
        harness.resume().unwrap();
        let _ = reached.promise.clone().await;
        harness.close(&context()).await.unwrap();
        let from_listener = from_listener.lock().take().expect("the listener ran");
        assert_throws(from_listener.await, "closed");
        assert!(matches!(*watch_end.lock(), Some(WatchEnd::Ended)));
    }

    #[tokio::test]
    async fn writes_no_fault_when_close_seals_while_the_step_after_a_failed_phase_is_queued() {
        let storage = Arc::new(ControlledStorage::new());
        let held: Arc<Mutex<Option<Arc<HeldLine>>>> = Arc::default();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let throws = {
            let (held, harness_ref) = (held.clone(), harness_ref.clone());
            one_step(
                "test.close-fault",
                handler(move |_task, _runtime, _ctx| {
                    // The step after this phase queues behind a job that holds the line.
                    let harness = harness_ref.lock().clone().unwrap();
                    *held.lock() = Some(Arc::new(hold_line(harness.as_ref())));
                    async { Err(plain_error("would fault")) }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&throws]).await;
        *harness_ref.lock() = Some(harness.clone());
        let id = start(root.as_ref(), &throws).await;
        harness.resume().unwrap();
        eventually(|| held.lock().is_some()).await;
        let line = held.lock().clone().unwrap();
        line.entered().await;
        flush().await;
        let closing = tokio::spawn(harness.close(&context()));
        line.release();
        closing.await.unwrap().unwrap();
        // Created, reserved, and written back as pending by close: no fault.
        assert_eq!(
            task_writes(&storage, id),
            [json!("pending"), json!("running"), json!("pending")]
        );
    }

    #[tokio::test]
    async fn starts_no_abort_handler_whose_reservation_settles_while_closing() {
        let ran = Arc::new(AtomicBool::new(false));
        let marked = {
            let ran = ran.clone();
            one_step(
                "test.close-abort-reservation",
                handler(|_task, _runtime, _ctx| async { Ok(()) }),
                Some(handler(move |_task, _runtime, _ctx| {
                    ran.store(true, Ordering::SeqCst);
                    async { Ok(()) }
                })),
            )
        };
        let storage = Arc::new(ControlledStorage::new());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&marked]).await;
        let id = start(root.as_ref(), &marked).await;
        assert_eq!(
            harness.abort_task(id, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        let held = storage.hold_commits();
        harness.resume().unwrap();
        held.entered().await;
        let closing = tokio::spawn(harness.close(&context()));
        held.release();
        closing.await.unwrap().unwrap();
        assert!(!ran.load(Ordering::SeqCst));
        // The reservation landed; close wrote the task back as pending.
        assert_match_object(
            &task_writes_at(&storage, 2),
            &json!([{ "value": { "id": js_of(&id), "abortRequested": true, "state": { "status": "running" } } }]),
        );
        assert_match_object(
            &commit_at(&storage, 1),
            &json!([
                { "type": "task", "value": { "id": js_of(&id), "abortRequested": true, "state": { "status": "pending" } } },
            ]),
        );
    }

    #[tokio::test]
    async fn rejects_a_runtime_commit_that_was_queued_on_the_line_when_close_sealed_it() {
        let storage = Arc::new(ControlledStorage::new());
        let queued: Arc<Mutex<Option<tokio::task::JoinHandle<String>>>> = Arc::default();
        let held: Arc<Mutex<Option<Arc<HeldLine>>>> = Arc::default();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let proceed = deferred::<()>();
        let queued_task = {
            let (queued, held, harness_ref, proceed) = (
                queued.clone(),
                held.clone(),
                harness_ref.clone(),
                proceed.clone(),
            );
            one_step(
                "test.close-queued-commit",
                handler(move |_task, runtime, _ctx| {
                    let (queued, held, harness_ref, proceed) = (
                        queued.clone(),
                        held.clone(),
                        harness_ref.clone(),
                        proceed.clone(),
                    );
                    async move {
                        let harness = harness_ref.lock().clone().unwrap();
                        *held.lock() = Some(Arc::new(hold_line(harness.as_ref())));
                        let committing =
                            commit_next(&runtime, &context(), completed(JsonValue::Null));
                        *queued.lock() = Some(tokio::spawn(async move {
                            match committing.await {
                                Ok(()) => "committed".to_owned(),
                                Err(error) => message(&error),
                            }
                        }));
                        // Ignores the close signal, so the invocation is still alive when the queued commit reaches
                        // the line.
                        let _ = proceed.promise.await;
                        Ok(())
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&queued_task]).await;
        *harness_ref.lock() = Some(harness.clone());
        let id = start(root.as_ref(), &queued_task).await;
        harness.resume().unwrap();
        eventually(|| held.lock().is_some()).await;
        let line = held.lock().clone().unwrap();
        line.entered().await;
        flush().await;
        let closing = tokio::spawn(harness.close(&context()));
        line.release();
        let queued = queued.lock().take().unwrap();
        let rejected = queued.await.unwrap();
        assert!(rejected.contains("Harness is closed"), "{rejected}");
        proceed.resolve(());
        closing.await.unwrap().unwrap();
        // Created, reserved, and written back as pending by close; the queued outcome never landed.
        assert_eq!(
            task_writes(&storage, id),
            [json!("pending"), json!("running"), json!("pending")]
        );
    }

    /// The step refreshes the snapshot after progress, inside its line callback and after its closing check.
    struct ClosingReader {
        registry: Arc<dyn Registry>,
        harness: Arc<Mutex<Option<Arc<dyn Harness>>>>,
        closing: Arc<Mutex<Option<Spawned<()>>>>,
        close_on_snapshot: Arc<AtomicBool>,
    }

    impl RegistryReader for ClosingReader {
        fn snapshot(&self) -> Arc<dyn RegistrySnapshot> {
            if self.close_on_snapshot.swap(false, Ordering::SeqCst) {
                let harness = self.harness.lock().clone().unwrap();
                *self.closing.lock() = Some(tokio::spawn(harness.close(&context())));
            }
            self.registry.snapshot()
        }

        fn subscribe(&self, listener: RegistryListener) -> Unsubscribe {
            self.registry.subscribe(listener)
        }
    }

    #[tokio::test]
    async fn starts_no_next_phase_when_close_seals_during_a_step_that_decided_to_continue() {
        let phases: Arc<Mutex<Vec<String>>> = Arc::default();
        let registry = create_registry::<ToolRegistration>();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let closing: Arc<Mutex<Option<Spawned<()>>>> = Arc::default();
        let close_on_snapshot = Arc::new(AtomicBool::new(false));
        let reader = Arc::new(ClosingReader {
            registry: registry.clone(),
            harness: harness_ref.clone(),
            closing: closing.clone(),
            close_on_snapshot: close_on_snapshot.clone(),
        });
        let two = {
            let (one_phases, two_phases) = (phases.clone(), phases.clone());
            define(
                "test.close-in-step",
                json!({ "phase": "one" }),
                vec![
                    (
                        "one",
                        handler(move |_task, runtime, ctx| {
                            let (phases, close_on_snapshot) =
                                (one_phases.clone(), close_on_snapshot.clone());
                            async move {
                                push(&phases, "one");
                                commit_next(&runtime, &ctx, running(json!({ "phase": "two" })))
                                    .await?;
                                close_on_snapshot.store(true, Ordering::SeqCst);
                                Ok(())
                            }
                        }),
                    ),
                    (
                        "two",
                        handler(move |_task, _runtime, _ctx| {
                            push(&two_phases, "two");
                            async { Ok(()) }
                        }),
                    ),
                ],
                no_abort(),
            )
        };
        add_task(&registry, AnyTask::new(two.clone()), None);
        let harness = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(create_models(None)),
                identity: None,
                registry: reader,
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
        .await
        .unwrap();
        *harness_ref.lock() = Some(harness.clone());
        let root = harness.root(&context(), None).await.unwrap();
        start(root.as_ref(), &two).await;
        harness.resume().unwrap();
        eventually(|| closing.lock().is_some()).await;
        let closing = closing.lock().take().unwrap();
        closing.await.unwrap().unwrap();
        assert_eq!(strings(&phases), ["one"]);
    }

    #[tokio::test]
    async fn joins_a_reservation_that_settles_while_closing_without_starting_its_handler() {
        let ran = Arc::new(AtomicBool::new(false));
        let never = {
            let ran = ran.clone();
            one_step(
                "test.close-reservation",
                handler(move |_task, _runtime, _ctx| {
                    ran.store(true, Ordering::SeqCst);
                    async { Ok(()) }
                }),
                None,
            )
        };
        let storage = Arc::new(ControlledStorage::new());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&never]).await;
        let id = start(root.as_ref(), &never).await;
        let held = storage.hold_commits();
        harness.resume().unwrap();
        held.entered().await;
        let closing = tokio::spawn(harness.close(&context()));
        held.release();
        closing.await.unwrap().unwrap();
        assert!(!ran.load(Ordering::SeqCst));
        // The reservation landed; close wrote the task back as pending.
        assert_match_object(
            &task_writes_at(&storage, 2),
            &json!([{ "type": "task", "value": { "id": js_of(&id), "state": { "status": "running" } } }]),
        );
        assert_match_object(
            &commit_at(&storage, 1),
            &json!([{ "type": "task", "value": { "id": js_of(&id), "state": { "status": "pending" } } }]),
        );
    }
}

mod publication_at_adoption {
    use super::*;
    use pi_durable::session::session::ObservedCommit;
    use pi_durable::types::{
        CommitChange, CommitObservation, CommitObserver, CommitPublication, ReportInfo,
        TableCommitChange,
    };
    use pi_telemetry::InMemoryTelemetryContext;

    use crate::session_support::LateResolvingStorage;

    /// A host listener of `observeCommits()` from its `advance`.
    struct Advance<F>(F);

    impl<F: Fn(&CommitPublication) + Send + Sync> CommitObserver for Advance<F> {
        fn advance(
            &self,
            publication: &CommitPublication,
            _context: &Context,
        ) -> pi_durable::types::ObserverAdvance {
            (self.0)(publication);
            Ok(None)
        }

        fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
            Ok(())
        }
    }

    fn observe(
        harness: &dyn Harness,
        advance: impl Fn(&CommitPublication) + Send + Sync + 'static,
    ) -> CommitObservation {
        harness.observe_commits(Arc::new(Advance(advance)))
    }

    /// The task records `changes` holds.
    fn task_changes(changes: &[CommitChange]) -> impl Iterator<Item = &TaskRecord> {
        changes.iter().filter_map(|change| match change {
            CommitChange::Table(TableCommitChange::Task { value }) => Some(value.as_ref()),
            _ => None,
        })
    }

    /// Whether `publication` makes task `id` terminal.
    fn terminal(publication: &CommitPublication, id: TaskId) -> bool {
        task_changes(&publication.changes)
            .any(|task| task.id == id && task.state.status() == TaskStatus::Terminal)
    }

    /// Whether `writes` make a task terminal.
    fn ends_task(writes: &[StorageWrite]) -> bool {
        writes.iter().any(|write| {
            matches!(write, StorageWrite::Task { value } if value.state.status() == TaskStatus::Terminal)
        })
    }

    /// One of upstream's `storages`: the storage and its `adopting` flag.
    struct Opened {
        storage: Arc<dyn Storage>,
        adopting: Arc<dyn Fn() -> bool + Send + Sync>,
    }

    /// Both storages: one that resolves right after adopting, one that still works after it (JSONL's sidecar reclaim).
    fn open(name: &str) -> Opened {
        if name == "memory" {
            let storage = Arc::new(ControlledStorage::new());
            let flag = storage.clone();
            Opened {
                storage,
                adopting: Arc::new(move || flag.adopting.load(Ordering::SeqCst)),
            }
        } else {
            let storage = Arc::new(LateResolvingStorage::new());
            let flag = storage.clone();
            Opened {
                storage,
                adopting: Arc::new(move || flag.adopting.load(Ordering::SeqCst)),
            }
        }
    }

    fn active_tasks(telemetry: &InMemoryTelemetryContext) -> Vec<JsonValue> {
        telemetry
            .get_metrics()
            .iter()
            .filter(|metric| metric.name == "pi.durable.tasks.active")
            .map(|metric| js_of(&metric.value))
            .collect()
    }

    fn note() -> EntryDraft {
        EntryDraft {
            data: Some(json!({})),
            ..EntryDraft::new("note")
        }
    }

    fn append_note(
        conversation: &dyn Conversation,
    ) -> BoxFuture<'static, Result<CommitValue, AbortReason>> {
        let id = conversation.id();
        conversation.commit(
            Box::new(move |tx| {
                async move {
                    tx.append_entry(id, note()).await?;
                    Ok(Box::new(()) as CommitValue)
                }
                .boxed()
            }),
            &context(),
            None,
        )
    }

    #[tokio::test]
    async fn resumes_task_and_idle_waits_only_once_observecommits_observers_saw_the_terminal_commit()
     {
        let gate = deferred::<()>();
        let gated_task = gated("test.wake-gated", gate.promise.clone());
        let Root { harness, root, .. } =
            open_root_in(Arc::new(LateResolvingStorage::new()), &[&gated_task]).await;
        let seen: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let kept = seen.clone();
        let _observation = observe(harness.as_ref(), move |publication| {
            for task in task_changes(&publication.changes) {
                if task.state.status() == TaskStatus::Terminal {
                    kept.lock().push(task.id);
                }
            }
        });
        let id = start(root.as_ref(), &gated_task).await;
        harness.resume().unwrap();
        let saw = |seen: &Arc<Mutex<Vec<TaskId>>>| {
            let seen = seen.clone();
            move || seen.lock().contains(&id)
        };
        let task = {
            let (waiting, saw) = (harness.wait_for_task(id, &context()), saw(&seen));
            tokio::spawn(async move { waiting.await.map(|_| saw()) })
        };
        let idle = {
            let (waiting, saw) = (harness.wait_for_idle(&context()), saw(&seen));
            tokio::spawn(async move { waiting.await.map(|()| saw()) })
        };
        let conversation_idle = {
            let (waiting, saw) = (root.wait_for_idle(&context()), saw(&seen));
            tokio::spawn(async move { waiting.await.map(|()| saw()) })
        };
        gate.resolve(());
        assert_eq!(
            [
                task.await.unwrap().unwrap(),
                idle.await.unwrap().unwrap(),
                conversation_idle.await.unwrap().unwrap(),
            ],
            [true, true, true]
        );
        harness.close(&context()).await.unwrap();
    }

    async fn runs_host_listeners_before_the_waits_a_terminal_commit_resolves(name: &str) {
        let Opened { storage, adopting } = open(name);
        let gate = deferred::<()>();
        let gated_task = gated("test.order-gated", gate.promise.clone());
        let Root { harness, root, .. } = open_root_in(storage, &[&gated_task]).await;
        let order: Arc<Mutex<Vec<String>>> = Arc::default();
        let id = start(root.as_ref(), &gated_task).await;
        let kept = order.clone();
        let _observation = observe(harness.as_ref(), move |publication| {
            if terminal(publication, id) {
                push(&kept, &format!("host adopting={}", adopting()));
            }
        });
        harness.resume().unwrap();
        let waited = {
            let (waiting, order) = (harness.wait_for_task(id, &context()), order.clone());
            tokio::spawn(async move {
                waiting.await?;
                push(&order, "wait");
                Ok::<_, AbortReason>(())
            })
        };
        gate.resolve(());
        waited.await.unwrap().unwrap();
        assert_eq!(strings(&order), ["host adopting=false", "wait"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_host_listeners_before_the_waits_a_terminal_commit_resolves_memory() {
        runs_host_listeners_before_the_waits_a_terminal_commit_resolves("memory").await;
    }

    #[tokio::test]
    async fn runs_host_listeners_before_the_waits_a_terminal_commit_resolves_work_after_adopt() {
        runs_host_listeners_before_the_waits_a_terminal_commit_resolves("work after adopt").await;
    }

    async fn signals_a_newly_marked_run_after_host_listeners_saw_the_mark_outside_the_storage_s_adopt(
        name: &str,
    ) {
        let Opened { storage, adopting } = open(name);
        let reached = deferred::<()>();
        let order: Arc<Mutex<Vec<String>>> = Arc::default();
        let signalled = {
            let (reached, order, adopting) = (reached.clone(), order.clone(), adopting.clone());
            one_step(
                "test.order-signalled",
                handler(move |_task, runtime, _ctx| {
                    let (reached, order, adopting) =
                        (reached.clone(), order.clone(), adopting.clone());
                    async move {
                        runtime.signal().add_abort_listener(move || {
                            push(&order, &format!("abort adopting={}", adopting()));
                        });
                        reached.resolve(());
                        aborted::<()>(runtime.signal()).await
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root_in(storage, &[&signalled]).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the order is read after the
        // awaited abortTask() and before the core goes on to the abort handler's terminal commit.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let id = start(root.as_ref(), &signalled).await;
                let kept = order.clone();
                let _observation = observe(harness.as_ref(), move |publication| {
                    for task in task_changes(&publication.changes) {
                        if task.id == id && task.abort_requested {
                            push(&kept, "host");
                        }
                    }
                });
                harness.resume().unwrap();
                let _ = reached.promise.clone().await;
                assert_eq!(
                    harness.abort_task(id, &context()).await.unwrap(),
                    AbortTaskResult::Marked
                );
                assert_eq!(strings(&order), ["host", "abort adopting=false"]);
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn signals_a_newly_marked_run_after_host_listeners_saw_the_mark_outside_the_storage_s_adopt_memory()
     {
        signals_a_newly_marked_run_after_host_listeners_saw_the_mark_outside_the_storage_s_adopt(
            "memory",
        )
        .await;
    }

    #[tokio::test]
    async fn signals_a_newly_marked_run_after_host_listeners_saw_the_mark_outside_the_storage_s_adopt_work_after_adopt()
     {
        signals_a_newly_marked_run_after_host_listeners_saw_the_mark_outside_the_storage_s_adopt(
            "work after adopt",
        )
        .await;
    }

    #[tokio::test]
    async fn resolves_a_waitforidle_called_while_the_storage_stores_the_commit_at_its_publication_after_host_listeners()
     {
        let storage = Arc::new(LateResolvingStorage::new());
        let gate = deferred::<()>();
        let gated_task = gated("test.gap-idle", gate.promise.clone());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&gated_task]).await;
        let order: Arc<Mutex<Vec<String>>> = Arc::default();
        let id = start(root.as_ref(), &gated_task).await;
        let kept = order.clone();
        let _observation = observe(harness.as_ref(), move |publication| {
            if terminal(publication, id) {
                push(&kept, "host");
            }
        });
        let gapped = deferred::<()>();
        let idle: Arc<Mutex<Option<Spawned<()>>>> = Arc::default();
        {
            let (harness, order, gapped, idle, committing) = (
                harness.clone(),
                order.clone(),
                gapped.clone(),
                idle.clone(),
                storage.clone(),
            );
            *storage.gap.lock() = Some(Box::new(move |writes| {
                if !ends_task(writes) {
                    return false;
                }
                let (waiting, order, committing) = (
                    harness.wait_for_idle(&context()),
                    order.clone(),
                    committing.clone(),
                );
                *idle.lock() = Some(tokio::spawn(async move {
                    waiting.await?;
                    let committing = committing.committing.load(Ordering::SeqCst);
                    push(&order, &format!("idle committing={committing}"));
                    Ok(())
                }));
                gapped.resolve(());
                true
            }));
        }
        harness.resume().unwrap();
        gate.resolve(());
        let _ = gapped.promise.clone().await;
        let idle = idle.lock().take().unwrap();
        idle.await.unwrap().unwrap();
        assert_eq!(strings(&order), ["host", "idle committing=false"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn publishes_a_commit_the_storage_rejects_after_adopting_it_resolves_its_waits_then_fails_the_session()
     {
        let storage = Arc::new(LateResolvingStorage::new());
        let telemetry = InMemoryTelemetryContext::new();
        let gate = deferred::<()>();
        let gated_task = gated("test.reject-after-adopt", gate.promise.clone());
        let Root {
            harness,
            root,
            infos,
            ..
        } = open_root_with(
            storage.clone(),
            tasks(&[&gated_task]),
            OpenTasksOptions {
                telemetry: Some(telemetry.clone()),
                ..Default::default()
            },
        )
        .await;
        let id = start(root.as_ref(), &gated_task).await;
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let kept = seen.clone();
        let _observation = observe(harness.as_ref(), move |publication| {
            if terminal(publication, id) {
                push(&kept, "terminal");
            }
        });
        *storage.reject_after_adopt.lock() = Some(Box::new(ends_task));
        harness.resume().unwrap();
        let waited = harness.wait_for_task(id, &context());
        gate.resolve(());
        assert_eq!(
            js_of(&waited.await.unwrap())["state"]["outcome"],
            json!({ "status": "completed", "result": null })
        );
        assert_eq!(strings(&seen), ["terminal"]);
        assert_failed_with(harness.closed().await, "reclaim failed");
        assert!(infos.lock().contains(&ReportInfo::StorageFailed));
        assert_eq!(active_tasks(&telemetry), [json!(1), json!(-1)]);
    }

    #[tokio::test]
    async fn counts_a_task_created_by_a_commit_the_storage_rejects_after_adopting_it_and_its_close_balances_it()
     {
        let storage = Arc::new(LateResolvingStorage::new());
        let telemetry = InMemoryTelemetryContext::new();
        let idle = one_step(
            "test.reject-created",
            handler(|_task, _runtime, _ctx| async { Ok(()) }),
            None,
        );
        let Root { harness, root, .. } = open_root_with(
            storage.clone(),
            tasks(&[&idle]),
            OpenTasksOptions {
                telemetry: Some(telemetry.clone()),
                ..Default::default()
            },
        )
        .await;
        *storage.reject_after_adopt.lock() = Some(Box::new(|writes| {
            writes
                .iter()
                .any(|write| matches!(write, StorageWrite::Task { .. }))
        }));
        assert_throws(
            create(root.as_ref(), &idle, JsonValue::Null, false).await,
            "reclaim failed",
        );
        assert!(matches!(harness.closed().await, SessionEnd::Failed { .. }));
        assert_eq!(active_tasks(&telemetry), [json!(1), json!(-1)]);
    }

    #[tokio::test]
    async fn keeps_a_task_wait_resolved_when_a_host_listener_closes_the_harness_on_the_terminal_commit()
     {
        let gate = deferred::<()>();
        let gated_task = gated("test.close-in-listener", gate.promise.clone());
        let Root { harness, root, .. } = open_root(&[&gated_task]).await;
        let id = start(root.as_ref(), &gated_task).await;
        let closing: Arc<Mutex<Option<Spawned<()>>>> = Arc::default();
        let (closer, kept) = (harness.clone(), closing.clone());
        let _observation = observe(harness.as_ref(), move |publication| {
            if terminal(publication, id) {
                *kept.lock() = Some(tokio::spawn(closer.close(&context())));
            }
        });
        harness.resume().unwrap();
        let waited = harness.wait_for_task(id, &context());
        gate.resolve(());
        assert_eq!(
            js_of(&waited.await.unwrap())["state"]["outcome"],
            json!({ "status": "completed", "result": null })
        );
        let closing = closing.lock().take().unwrap();
        closing.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn ends_a_task_wait_when_the_harness_closes_while_the_terminal_commit_is_stored_and_still_stores_it()
     {
        let storage = Arc::new(LateResolvingStorage::new());
        let gate = deferred::<()>();
        let gated_task = gated("test.close-in-gap", gate.promise.clone());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&gated_task]).await;
        let id = start(root.as_ref(), &gated_task).await;
        let gapped = deferred::<()>();
        let closing: Arc<Mutex<Option<Spawned<()>>>> = Arc::default();
        {
            let (harness, gapped, closing) = (harness.clone(), gapped.clone(), closing.clone());
            *storage.gap.lock() = Some(Box::new(move |writes| {
                if !ends_task(writes) {
                    return false;
                }
                *closing.lock() = Some(tokio::spawn(harness.close(&context())));
                gapped.resolve(());
                true
            }));
        }
        harness.resume().unwrap();
        let waited = {
            let waiting = harness.wait_for_task(id, &context());
            tokio::spawn(async move {
                match waiting.await {
                    Ok(record) => Ok(js_of(&record)["state"]["outcome"].clone()),
                    Err(error) => Err(message(&error)),
                }
            })
        };
        gate.resolve(());
        let _ = gapped.promise.clone().await;
        let closing = closing.lock().take().unwrap();
        closing.await.unwrap().unwrap();
        // Close ends the waits before it drains the commit in flight, which is published and stored all the same.
        let ended = waited.await.unwrap().unwrap_err();
        assert!(ended.contains("closed"), "{ended}");
        assert!(matches!(harness.closed().await, SessionEnd::Closed));
        storage.reopen();
        let reopened = open_root_in(storage.clone(), &[&gated_task]).await;
        assert_eq!(
            task_status(reopened.harness.as_ref(), id).await,
            Some(TaskStatus::Terminal)
        );
        reopened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_the_session_with_the_storage_error_when_it_rejects_after_adopting_and_reports_an_observer_s_throw()
     {
        let storage = Arc::new(LateResolvingStorage::new());
        let Root {
            harness,
            root,
            reports,
            infos,
            ..
        } = open_root_in(storage.clone(), &[]).await;
        let bug = plain_error("observer bug");
        let thrown = bug.clone();
        let _detach = harness_impl(harness.as_ref())
            .unwrap()
            .session()
            .follow_commits(Arc::new(move |publication, _context| {
                if let ObservedCommit::Stored { changes, .. } = publication
                    && changes.iter().any(|change| {
                        matches!(change, CommitChange::Table(TableCommitChange::Entry { .. }))
                    })
                {
                    return Err(thrown.clone());
                }
                Ok(())
            }))
            .unwrap();
        *storage.reject_after_adopt.lock() = Some(Box::new(|writes| {
            writes
                .iter()
                .any(|write| matches!(write, StorageWrite::Entry { .. }))
        }));
        assert_throws(append_note(root.as_ref()).await, "reclaim failed");
        assert_failed_with(harness.closed().await, "reclaim failed");
        let index = reports
            .lock()
            .iter()
            .position(|report| report.ptr_eq(&bug))
            .expect("the observer's throw is reported");
        assert_eq!(infos.lock()[index], ReportInfo::ListenerError);
        assert!(infos.lock().contains(&ReportInfo::StorageFailed));
    }

    #[tokio::test]
    async fn stores_a_host_listener_s_own_commit_before_the_reconcile_commit_that_the_same_publication_asks_for()
     {
        let storage = Arc::new(ControlledStorage::new());
        let gate = deferred::<()>();
        let child = gated("test.order-child", gate.promise.clone());
        let parent = {
            let child = child.clone();
            one_step(
                "test.order-parent",
                handler(move |task, runtime, ctx| {
                    let child = child.clone();
                    async move {
                        let task_id = task.id;
                        runtime
                            .commit(
                                Box::new(move |tx, _current| {
                                    async move {
                                        tx.create_task(
                                            &child,
                                            JsonValue::Null,
                                            TaskOptions::new(TaskOwnership::Task { task_id }),
                                        )
                                        .await?;
                                        Ok(None)
                                    }
                                    .boxed()
                                }),
                                &ctx,
                                None,
                            )
                            .await?;
                        // The child is still live, so the outcome is held as `completing` until a reconcile pass
                        // finalizes it.
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
                None,
            )
        };
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[&parent, &child]).await;
        let parent_id = start(root.as_ref(), &parent).await;
        harness.resume().unwrap();
        eventually_status(&harness, parent_id, TaskStatus::Completing).await;
        let writer = root.clone();
        let _observation = observe(harness.as_ref(), move |publication| {
            let child_ended = task_changes(&publication.changes)
                .any(|task| task.id != parent_id && task.state.status() == TaskStatus::Terminal);
            if child_ended {
                tokio::spawn(append_note(writer.as_ref()));
            }
        });
        let before = storage.commit_count();
        gate.resolve(());
        harness.wait_for_task(parent_id, &context()).await.unwrap();
        let kinds: Vec<&str> = storage.commits.lock()[before..]
            .iter()
            .map(|writes| {
                if writes
                    .iter()
                    .any(|write| matches!(write, StorageWrite::Entry { .. }))
                {
                    return "host entry";
                }
                let task = writes.iter().find_map(|write| match write {
                    StorageWrite::Task { value } => Some(value),
                    _ => None,
                });
                match task {
                    Some(task) if task.state.status() == TaskStatus::Terminal => {
                        if task.id == parent_id {
                            "parent terminal"
                        } else {
                            "child terminal"
                        }
                    }
                    _ => "other",
                }
            })
            .filter(|kind| *kind != "other")
            .collect();
        assert_eq!(kinds, ["child terminal", "host entry", "parent terminal"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn calls_a_host_listener_added_on_a_harness_during_a_publication_only_when_one_was_registered_at_it()
     {
        let storage = Arc::new(ControlledStorage::new());
        let Root { harness, root, .. } = open_root_in(storage.clone(), &[]).await;
        let note = || append_note(root.as_ref());
        let late: Arc<Mutex<Vec<Seq>>> = Arc::default();
        let stop_late: Arc<Mutex<Option<CommitObservation>>> = Arc::default();
        // Runs once, during the next publication, after its dispatch was queued or not.
        type During = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;
        let during: During = Arc::default();
        let run_during = during.clone();
        let _detach = crate::session_support::follow_commits(
            harness_impl(harness.as_ref()).unwrap().session(),
            move |_publication, _context| {
                let run = run_during.lock().take();
                if let Some(run) = run {
                    run();
                }
            },
        );
        // No host listener at the publication, although the Harness's own observers run: no dispatch, so the late one
        // misses it.
        {
            let (harness, late, stop_late) = (harness.clone(), late.clone(), stop_late.clone());
            *during.lock() = Some(Box::new(move || {
                *stop_late.lock() = Some(observe(harness.as_ref(), move |publication| {
                    late.lock().push(publication.seq);
                }));
            }));
        }
        note().await.unwrap();
        flush().await;
        assert!(late.lock().is_empty());
        note().await.unwrap();
        assert_eq!(late.lock().len(), 1);
        stop_late.lock().take().unwrap().detach();
        // One registered at adopt: the dispatch reads the listeners when it runs, the late one included.
        let _registered = observe(harness.as_ref(), |_publication| {});
        let second: Arc<Mutex<Vec<Seq>>> = Arc::default();
        let kept_observation: Arc<Mutex<Option<CommitObservation>>> = Arc::default();
        {
            let (harness, second, kept_observation) =
                (harness.clone(), second.clone(), kept_observation.clone());
            *during.lock() = Some(Box::new(move || {
                *kept_observation.lock() = Some(observe(harness.as_ref(), move |publication| {
                    second.lock().push(publication.seq);
                }));
            }));
        }
        note().await.unwrap();
        assert_eq!(second.lock().len(), 1);
        harness.close(&context()).await.unwrap();
    }
}

/// A publication `Storage::publishing` got.
type Publish = Box<dyn FnOnce() + Send>;

/// Hook of [`HookedStorage::publishing`]: gets the storage and the publication, and runs it or keeps it for later.
type PublishingHook = Box<dyn Fn(&ControlledStorage, Publish) + Send + Sync>;

/// Controlled storage that counts document scans (upstream's `CountingStorage`) and lets a test replace `publishing`.
#[derive(Default)]
struct HookedStorage {
    controlled: ControlledStorage,
    document_scans: AtomicUsize,
    publishing: Mutex<Option<Arc<PublishingHook>>>,
    /// A document kind whose `document` reads return one version newer than stored, as a newer writer leaves it.
    newer_documents: Mutex<Option<String>>,
}

impl std::ops::Deref for HookedStorage {
    type Target = ControlledStorage;

    fn deref(&self) -> &ControlledStorage {
        &self.controlled
    }
}

#[async_trait]
impl Storage for HookedStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.controlled
            .commit(batches, receive, commit_context)
            .await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        let hook = self.publishing.lock().clone();
        match hook {
            Some(hook) => {
                hook(&self.controlled, publish);
                Ok(())
            }
            None => self.controlled.publishing(publish, publish_context),
        }
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.controlled.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.controlled.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.controlled.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.controlled
            .entry_in(conversation_id, id, call_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.controlled
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, call_context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.controlled.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.controlled.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.controlled
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.controlled
            .find_document(address, at, call_context)
            .await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        let mut stored = self.controlled.document(id, at, call_context).await?;
        if let Some(stored) = &mut stored
            && self.newer_documents.lock().as_deref() == Some(stored.record.kind.as_str())
        {
            stored.version += 1;
        }
        Ok(stored)
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.document_scans.fetch_add(1, Ordering::SeqCst);
        self.controlled
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.controlled.close(close_context).await
    }
}

/// The app's patch change 6, hooks-each (patches/README.md): `hooks.each(name, invoke, task)` runs the hooks of the
/// task `task` names instead of the current task's. Not an upstream case, and the app's patch has no test of its own;
/// change 2 calls it from a compaction for the generation's hooks, through a cast runner ([`cast_hooks`]).
mod app_hooks_each {
    use pi_durable::types::cast_hooks;

    use super::*;

    /// `{ ping(): void }`.
    struct PingHooks {
        ping: Box<dyn Fn() + Send + Sync>,
    }

    /// `{ pong(): void }`: the hooks of another task, of another type.
    struct PongHooks {
        pong: Box<dyn Fn() + Send + Sync>,
    }

    /// A one-phase task with hooks `H` that runs `run` and completes with null.
    fn hooked<H: Send + Sync + 'static>(
        name: &str,
        run: impl Fn(Runtime<H>) -> BoxFuture<'static, Result<(), AbortReason>> + Send + Sync + 'static,
    ) -> JsonTask<H> {
        let run = Arc::new(run);
        define::<H>(
            name,
            json!({ "phase": "run" }),
            vec![(
                "run",
                handler(move |_task, runtime: Runtime<H>, ctx| {
                    let run = run.clone();
                    async move {
                        run(runtime.clone()).await?;
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }),
            )],
            no_abort(),
        )
    }

    async fn ping(runtime: &Runtime<PingHooks>, task: Option<&str>) -> Result<(), AbortReason> {
        runtime
            .hooks()
            .each(
                "ping",
                Box::new(|handlers: &PingHooks| {
                    (handlers.ping)();
                    async { Ok(()) }.boxed()
                }),
                task,
            )
            .await
    }

    #[tokio::test]
    async fn runs_the_hooks_of_the_named_task_instead_of_the_current_task_s() {
        let pings: Arc<Mutex<Vec<String>>> = Arc::default();
        let other = hooked::<PingHooks>("test.hooks-other", |_| async { Ok(()) }.boxed());
        let current = {
            let pings = pings.clone();
            hooked::<PingHooks>("test.hooks-current", move |runtime| {
                let pings = pings.clone();
                async move {
                    ping(&runtime, None).await?;
                    push(&pings, "|");
                    ping(&runtime, Some("test.hooks-other")).await?;
                    push(&pings, "|");
                    ping(&runtime, Some("test.hooks-current")).await?;
                    push(&pings, "|");
                    ping(&runtime, Some("test.hooks-none")).await
                }
                .boxed()
            })
        };
        let Root {
            harness,
            registry,
            root,
            ..
        } = open_root_with(
            Arc::new(MemoryStorage::new()),
            vec![AnyTask::new(current.clone()), AnyTask::new(other.clone())],
            OpenTasksOptions::default(),
        )
        .await;
        for (task, name) in [
            (&current, "current 1"),
            (&other, "other 1"),
            (&current, "current 2"),
        ] {
            let pings = pings.clone();
            add_hooks(
                &registry,
                task,
                PingHooks {
                    ping: Box::new(move || push(&pings, name)),
                },
                None,
            );
        }
        let id = create(root.as_ref(), &current, JsonValue::Null, false)
            .await
            .unwrap();
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            strings(&pings),
            [
                "current 1",
                "current 2",
                "|",
                "other 1",
                "|",
                "current 1",
                "current 2",
                "|"
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_the_hooks_of_a_task_of_another_hook_type_through_a_cast_runner() {
        let pongs: Arc<Mutex<Vec<String>>> = Arc::default();
        let other = hooked::<PongHooks>("test.hooks-pong", |_| async { Ok(()) }.boxed());
        let current = hooked::<PingHooks>("test.hooks-ping", move |runtime| {
            async move {
                // A runner of the task's own type finds no handler set it can call among the other task's.
                ping(&runtime, Some("test.hooks-pong")).await?;
                cast_hooks::<PingHooks, PongHooks>(runtime.hooks())
                    .each(
                        "pong",
                        Box::new(|handlers: &PongHooks| {
                            (handlers.pong)();
                            async { Ok(()) }.boxed()
                        }),
                        Some("test.hooks-pong"),
                    )
                    .await
            }
            .boxed()
        });
        let Root {
            harness,
            registry,
            root,
            ..
        } = open_root_with(
            Arc::new(MemoryStorage::new()),
            vec![AnyTask::new(current.clone()), AnyTask::new(other.clone())],
            OpenTasksOptions::default(),
        )
        .await;
        {
            let pongs = pongs.clone();
            add_hooks(
                &registry,
                &other,
                PongHooks {
                    pong: Box::new(move || push(&pongs, "pong")),
                },
                None,
            );
        }
        let id = create(root.as_ref(), &current, JsonValue::Null, false)
            .await
            .unwrap();
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(strings(&pongs), ["pong"]);
        harness.close(&context()).await.unwrap();
    }
}
