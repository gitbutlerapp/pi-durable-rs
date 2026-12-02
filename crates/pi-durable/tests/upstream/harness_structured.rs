//! Port of packages/durable/test/harness-structured.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`). The behaviors, gates and log upstream
//!   keeps in module maps, cleared in `afterEach`, live in a [`World`] per test, which its `Node` task reads, since
//!   Rust runs the tests of this binary in parallel. `script(name, ...)` is [`World::script`].
//! - Task records, states and outcomes are compared as their JSON.
//! - `until()` polls in real time (`waitFor`), since the Harness core runs on its own runtime.
//! - `(tx as { setTask }).setTask({ ...record, ...patch })` is `Transaction::set_task` through `commitWith` on the
//!   plain Session, with the patch's `state` and `abortRequested` applied to the record.
//! - `class Failing extends ControlledStorage` with its `commit` override is harness_ownership's `Hooked` storage
//!   over a `ControlledStorage`, refusing the batch that finalizes the chosen task.
//! - `invalidFinalStream()` and the `models` Proxy are harness_generation's `with_stream(invalid_final_stream())`: the
//!   final message holds a non-finite number, since a Rust message cannot hold a function, so the run failure's
//!   `detail` names the non-finite number where upstream's names the function.
//! - Temporary directories are `tempfile` directories that the tests keep until they end, where upstream removes them
//!   in `afterEach`.
//! - "rejects a cycle of a hold and two waits that each look reasonable" runs its body after the open through
//!   `Harness::run_on_core`, as upstream's runs on the Harness's event loop: a caller off the core is only resumed
//!   before the core's next step (PORTING.md, "Runtime"), and each started task's ID must be recorded before the core
//!   runs the task.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::{Arc, Weak};

use chord::context::Context;
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::{BoxFuture, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::types::{
    AbortTaskResult, AnyTask, CommitValue, Conversation, ConversationAbortOptions,
    ConversationCreateOptions, Harness, Registry, TaskInspectionState, downcast_commit,
};
use pi_durable::session::session::create_session;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    ConversationId, ConversationOwnership, JoinPolicy, NextTaskState, PhaseHandler, Session,
    SessionEnd, Storage, StorageWrite, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership,
    TaskQuery, TaskRecord, TaskRuntime, Tx,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::chat_support::wait_for;
use crate::harness_inbox::{json_of, sqlite};
use crate::session_support::{
    ControlledStorage, assert_match_object, change, context, message, plain_error, tx_change,
};
use crate::task_support::{Deferred, OpenTasksOptions, aborted, deferred, open_tasks, settled};

// ─── A scriptable task ──────────────────────────────────────────────────────

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Phase = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;
type NodeRuntime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Next = NextTaskState;
type Handled = BoxFuture<'static, Result<(), AbortReason>>;

/// A run or abort part of a [`Behavior`].
type Handler = Arc<dyn Fn(NodeRuntime, Context) -> Handled + Send + Sync>;
/// A resume part of a [`Behavior`], with the checkpoint's round.
type ResumeHandler = Arc<dyn Fn(NodeRuntime, Context, u64) -> Handled + Send + Sync>;

/// Per-name behavior of `Node`; unscripted parts use the defaults below.
#[derive(Clone, Default)]
struct Behavior {
    run: Option<Handler>,
    resume: Option<ResumeHandler>,
    abort: Option<Handler>,
}

fn run_with(f: impl Fn(NodeRuntime, Context) -> Handled + Send + Sync + 'static) -> Behavior {
    Behavior {
        run: Some(Arc::new(f)),
        ..Behavior::default()
    }
}

fn abort_with(f: impl Fn(NodeRuntime, Context) -> Handled + Send + Sync + 'static) -> Behavior {
    Behavior {
        abort: Some(Arc::new(f)),
        ..Behavior::default()
    }
}

impl Behavior {
    fn resume(
        mut self,
        f: impl Fn(NodeRuntime, Context, u64) -> Handled + Send + Sync + 'static,
    ) -> Self {
        self.resume = Some(Arc::new(f));
        self
    }

    fn abort(
        mut self,
        f: impl Fn(NodeRuntime, Context) -> Handled + Send + Sync + 'static,
    ) -> Self {
        self.abort = Some(Arc::new(f));
        self
    }
}

/// How a default run ends once its gate opens: its outcome, or a throw that faults it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    Completed,
    Failed,
    Throw,
}

/// One test's behaviors, gates, log and `Node` task.
struct World {
    behaviors: Mutex<HashMap<String, Behavior>>,
    gates: Mutex<HashMap<String, Deferred<Ending>>>,
    /// Handler starts and ends in order, such as `run:a`, `abort:a`.
    log: Mutex<Vec<String>>,
    /// A task that runs its name's behavior.
    node: JsonTask,
    /// Never registered: aborting it can only orphan it.
    unregistered: JsonTask,
}

impl World {
    fn new() -> Arc<World> {
        Arc::new_cyclic(|world: &Weak<World>| World {
            behaviors: Mutex::default(),
            gates: Mutex::default(),
            log: Mutex::default(),
            node: node(world.clone()),
            unregistered: unregistered(),
        })
    }

    fn gate(&self, name: &str) -> Deferred<Ending> {
        self.gates
            .lock()
            .entry(name.to_owned())
            .or_insert_with(deferred)
            .clone()
    }

    fn open(&self, name: &str) {
        self.open_as(name, Ending::Completed);
    }

    fn open_as(&self, name: &str, ending: Ending) {
        self.gate(name).resolve(ending);
    }

    fn script(&self, name: &str, behavior: Behavior) {
        self.behaviors.lock().insert(name.to_owned(), behavior);
    }

    fn behavior(&self, name: &str) -> Behavior {
        self.behaviors.lock().get(name).cloned().unwrap_or_default()
    }

    fn push(&self, line: String) {
        self.log.lock().push(line);
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().clone()
    }

    fn logged(&self, line: &str) -> bool {
        self.log.lock().iter().any(|each| each == line)
    }

    /// The log lines that start with `prefix`.
    fn lines(&self, prefix: &str) -> Vec<String> {
        self.log
            .lock()
            .iter()
            .filter(|line| line.starts_with(prefix))
            .cloned()
            .collect()
    }
}

/// Wait for the gate or the abort signal, then end as the gate says.
async fn default_run(
    world: Arc<World>,
    runtime: NodeRuntime,
    ctx: Context,
    name: String,
) -> Result<(), AbortReason> {
    let gate = world.gate(&name).promise;
    let ending = futures::select! {
        ending = gate.fuse() => ending?,
        rejected = aborted::<Ending>(runtime.signal()).fuse() => rejected?,
    };
    let ending = match ending {
        Ending::Throw => return Err(plain_error(&format!("{name} threw"))),
        other => other,
    };
    commit_state(&runtime, &ctx, end(ending, &name)).await
}

fn end(ending: Ending, name: &str) -> Next {
    next(if ending == Ending::Completed {
        json!({ "status": "terminal", "outcome": { "status": "completed", "result": name } })
    } else {
        json!({ "status": "terminal", "outcome": { "status": "failed", "error": { "message": format!("{name} failed") } } })
    })
}

fn next(value: JsonValue) -> Next {
    serde_json::from_value(value).expect("a next task state")
}

/// `{ status: "terminal", outcome: { status: "aborted" } }`.
fn aborted_outcome() -> Next {
    next(json!({ "status": "terminal", "outcome": { "status": "aborted" } }))
}

/// `{ status: "running", checkpoint: { phase: "resume", round } }`.
fn running(round: u64) -> Next {
    next(json!({ "status": "running", "checkpoint": { "phase": "resume", "round": round } }))
}

fn name_of(input: &JsonValue) -> String {
    input["name"].as_str().expect("a task name").to_owned()
}

/// `runtime.commit(() => next, ctx)`.
fn commit_state(runtime: &NodeRuntime, ctx: &Context, next: Next) -> Handled {
    runtime.commit(
        Box::new(move |_tx, _task| async move { Ok(Some(next)) }.boxed()),
        ctx,
        None,
    )
}

/// `runtime.commit(async (tx) => ..., ctx)`.
fn commit_tx<F>(runtime: &NodeRuntime, ctx: &Context, f: F) -> Handled
where
    F: for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<Option<Next>, AbortReason>>
        + Send
        + 'static,
{
    runtime.commit(Box::new(move |tx, _task| f(tx)), ctx, None)
}

fn phases(entries: Vec<(&str, Phase)>) -> IndexMap<String, Phase> {
    entries
        .into_iter()
        .map(|(name, handler)| (name.to_owned(), handler))
        .collect()
}

fn node(world: Weak<World>) -> JsonTask {
    let (in_run, in_resume, in_abort) = (world.clone(), world.clone(), world);
    define_task(TaskDefinition {
        name: "test.node".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases: phases(vec![
            (
                "run",
                Arc::new(move |task, runtime, ctx| {
                    let world = in_run.upgrade().expect("the test's world");
                    async move {
                        let name = name_of(&task.input);
                        world.push(format!("run:{name}"));
                        match world.behavior(&name).run {
                            None => default_run(world, runtime, ctx, name).await,
                            Some(behavior) => behavior(runtime, ctx).await,
                        }
                    }
                    .boxed()
                }),
            ),
            (
                "resume",
                Arc::new(move |task, runtime, ctx| {
                    let world = in_resume.upgrade().expect("the test's world");
                    async move {
                        let name = name_of(&task.input);
                        world.push(format!("resume:{name}"));
                        if let Some(behavior) = world.behavior(&name).resume {
                            let round = json_of(&task.state)["checkpoint"]["round"]
                                .as_u64()
                                .expect("a round");
                            return behavior(runtime, ctx, round).await;
                        }
                        commit_state(&runtime, &ctx, end(Ending::Completed, &name)).await
                    }
                    .boxed()
                }),
            ),
        ]),
        abort: Arc::new(move |task, runtime, ctx| {
            let world = in_abort.upgrade().expect("the test's world");
            async move {
                let name = name_of(&task.input);
                world.push(format!("abort:{name}"));
                if let Some(behavior) = world.behavior(&name).abort {
                    return behavior(runtime, ctx).await;
                }
                commit_state(
                    &runtime,
                    &ctx,
                    next(json!({ "status": "terminal", "outcome": { "status": "aborted", "result": name } })),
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

/// Never registered: aborting it can only orphan it.
fn unregistered() -> JsonTask {
    define_task(TaskDefinition {
        name: "test.unregistered".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases: phases(vec![(
            "run",
            Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed()),
        )]),
        abort: Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// `{ ownership: { kind: "conversation" } }`.
fn own_conversation() -> TaskOptions {
    TaskOptions::new(TaskOwnership::Conversation)
}

/// `{ ...OWN_CONVERSATION, conversationId, background }`.
fn in_conversation(conversation_id: ConversationId, background: bool) -> TaskOptions {
    let mut options = own_conversation();
    options.conversation_id = Some(conversation_id);
    if background {
        options.background = Some(true);
    }
    options
}

/// `{ ...OWN_CONVERSATION, background: true }`.
fn background_options() -> TaskOptions {
    let mut options = own_conversation();
    options.background = Some(true);
    options
}

fn owned(owner: TaskId) -> TaskOptions {
    TaskOptions::new(TaskOwnership::Task { task_id: owner })
}

fn owned_by(task_id: TaskId) -> ConversationOwnership {
    ConversationOwnership::Task { task_id }
}

/// A child task named `name`, owned by `owner`.
async fn spawn(
    world: &World,
    tx: &dyn Tx,
    owner: TaskId,
    name: &str,
) -> Result<TaskId, AbortReason> {
    tx.create_task(&world.node, json!({ "name": name }), owned(owner))
        .await
}

/// Wait on `on`, resuming in round `round`.
fn wait_on(on: &[TaskId], policy: JoinPolicy, round: u64) -> Next {
    NextTaskState::Waiting {
        checkpoint: json!({ "phase": "resume", "round": round }),
        on: on.to_vec(),
        policy,
    }
}

const ALL_SETTLED: JoinPolicy = JoinPolicy::AllSettled;
const FAIL_FAST: JoinPolicy = JoinPolicy::FailFast;

/// A commit through a conversation handle, its value taken back as `T`.
async fn try_commit<T: Send + 'static>(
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

async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> T {
    try_commit(conversation, f).await.unwrap()
}

/// `harness.commit(...)`.
async fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> T {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
        .await
        .unwrap()
}

async fn start_with(
    world: &Arc<World>,
    conversation: &dyn Conversation,
    name: &str,
    options: TaskOptions,
) -> TaskId {
    let (node, name) = (world.node.clone(), name.to_owned());
    commit(conversation, move |tx| {
        async move {
            tx.create_task(&node, json!({ "name": name }), options)
                .await
        }
        .boxed()
    })
    .await
}

async fn start(world: &Arc<World>, conversation: &dyn Conversation, name: &str) -> TaskId {
    start_with(world, conversation, name, own_conversation()).await
}

struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    registry: Arc<dyn Registry>,
    reports: Arc<Mutex<Vec<AbortReason>>>,
}

async fn open_nodes(world: &World, storage: Arc<dyn Storage>) -> Opened {
    let opened = open_tasks(
        storage,
        vec![AnyTask::from(world.node.clone())],
        OpenTasksOptions::default(),
    )
    .await
    .unwrap();
    let root = opened.harness.root(&context(), None).await.unwrap();
    opened.harness.resume().unwrap();
    Opened {
        harness: opened.harness,
        root,
        registry: opened.registry,
        reports: opened.reports,
    }
}

async fn open_memory(world: &World) -> Opened {
    open_nodes(world, Arc::new(MemoryStorage::new())).await
}

/// The task's committed state as JSON.
async fn state(harness: &dyn Harness, id: TaskId) -> JsonValue {
    json_of(&record(harness, id).await.state)
}

async fn record(harness: &dyn Harness, id: TaskId) -> TaskRecord {
    harness
        .get_task(id, &context())
        .await
        .unwrap()
        .expect("a task")
}

/// `(await harness.waitForTask(id, context)).state.outcome` as JSON.
async fn outcome(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let settled = harness.wait_for_task(id, &context()).await.unwrap();
    json_of(&settled.state)["outcome"].clone()
}

async fn outcome_of(harness: &dyn Harness, id: TaskId) -> String {
    outcome(harness, id).await["status"]
        .as_str()
        .expect("an outcome status")
        .to_owned()
}

/// Poll `check` in real time until it holds.
#[track_caller]
fn until<F, Fut>(check: F) -> impl std::future::Future<Output = ()>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = bool> + Send + 'static,
{
    wait_for(
        move || -> BoxFuture<'static, bool> { check().boxed() },
        None,
    )
}

/// Until the task's committed state has `status`.
#[track_caller]
fn until_status(
    harness: &Arc<dyn Harness>,
    id: TaskId,
    expected: &'static str,
) -> impl std::future::Future<Output = ()> {
    let harness = harness.clone();
    until(move || {
        let harness = harness.clone();
        async move { state(harness.as_ref(), id).await["status"] == expected }
    })
}

/// Until the log has `line`.
#[track_caller]
fn until_logged(world: &Arc<World>, line: &str) -> impl std::future::Future<Output = ()> {
    let (world, line) = (world.clone(), line.to_owned());
    until(move || {
        let found = world.logged(&line);
        async move { found }
    })
}

/// Until `slot` holds a value.
#[track_caller]
fn until_set<T: Send + 'static>(
    slot: &Arc<Mutex<Option<T>>>,
) -> impl std::future::Future<Output = ()> {
    let slot = slot.clone();
    until(move || {
        let set = slot.lock().is_some();
        async move { set }
    })
}

/// Whether the future settles while pending work flushes.
async fn settles<T>(future: BoxFuture<'static, T>) -> bool {
    let mut future = pin!(maybe_done(future));
    settled(future.as_mut()).await
}

/// The inspection state of task `id`.
async fn inspected(harness: &dyn Harness, id: TaskId) -> Option<TaskInspectionState> {
    harness
        .inspect(&context())
        .await
        .unwrap()
        .tasks
        .into_iter()
        .find(|task| task.record.id == id)
        .map(|task| task.state)
}

#[track_caller]
fn assert_throws<T: std::fmt::Debug>(result: Result<T, AbortReason>, expected: &str) {
    crate::session_support::assert_throws(result, expected);
}

/// `toMatchObject({ status: "faulted", error: { message: expect.stringContaining(text) } })`.
#[track_caller]
fn assert_faulted_with(outcome: &JsonValue, text: &str) {
    assert_eq!(outcome["status"], "faulted", "{outcome}");
    let message = outcome["error"]["message"]
        .as_str()
        .expect("an error message");
    assert!(message.contains(text), "expected {text:?} in {message:?}");
}

fn temp_path() -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-structured-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

/// A shared slot for an ID a script sets.
fn slot<T>() -> Arc<Mutex<Option<T>>> {
    Arc::new(Mutex::new(None))
}

fn get<T: Copy>(slot: &Arc<Mutex<Option<T>>>) -> T {
    slot.lock().expect("the slot is set")
}

// ─── Ownership ──────────────────────────────────────────────────────────────

mod task_ownership {
    use super::*;

    #[tokio::test]
    async fn creates_a_child_in_its_owner_s_conversation_with_its_owner_recorded() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let child = slot::<TaskId>();
        let (world, found) = (w.clone(), child.clone());
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let child = spawn(&world, tx, id, "child").await?;
                        *found.lock() = Some(child);
                        Ok(Some(wait_on(&[child], ALL_SETTLED, 1)))
                    }
                    .boxed()
                })
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_set(&child).await;
        let child_record = record(harness.as_ref(), get(&child)).await;
        assert_match_object(
            &json_of(&child_record),
            &json!({ "owner": parent, "conversationId": root.id(), "background": false }),
        );
        assert_eq!(record(harness.as_ref(), parent).await.owner, None);
        w.open("child");
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_no_ownership_a_missing_owner_a_child_in_another_conversation_and_a_background_child()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let parent = start(&w, root.as_ref(), "parent").await;
        let other = harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        let create = |options: TaskOptions| {
            let (node, root) = (w.node.clone(), root.clone());
            async move {
                try_commit(root.as_ref(), move |tx| {
                    async move { tx.create_task(&node, json!({ "name": "x" }), options).await }
                        .boxed()
                })
                .await
            }
        };
        // `{}` as TaskOptions has no ownership: Rust's TaskOptions cannot be built without one, so the closest is a
        // task-owned option naming no live task, which also throws.
        assert!(create(owned(TaskId(0))).await.is_err());
        assert_throws(create(owned(TaskId(999_999))).await, "does not exist");
        let mut elsewhere = owned(parent);
        elsewhere.conversation_id = Some(other.id());
        assert_throws(create(elsewhere).await, "owner's conversation");
        let mut background = owned(parent);
        background.background = Some(true);
        assert_throws(create(background).await, "cannot be background");
        // The owner's conversation is the default, even from a commit bound to another conversation.
        let world = w.clone();
        let child = commit(other.as_ref(), move |tx| {
            async move { spawn(&world, tx, parent, "child").await }.boxed()
        })
        .await;
        assert_eq!(
            record(harness.as_ref(), child).await.conversation_id,
            root.id()
        );
        w.open("parent");
        w.open("child");
        harness.wait_for_task(parent, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_new_owned_work_below_an_owner_that_is_completing_terminal_or_abort_marked() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let world = w.clone();
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, id) = (world.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        spawn(&world, tx, id, "child").await?;
                        Ok(Some(running(1)))
                    }
                    .boxed()
                })
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_status(&harness, parent, "completing").await;
        let create_child = |owner: TaskId| {
            let (world, root) = (w.clone(), root.clone());
            async move {
                try_commit(root.as_ref(), move |tx| {
                    async move { spawn(&world, tx, owner, "late").await }.boxed()
                })
                .await
            }
        };
        let create_conversation = || {
            let root = root.clone();
            async move {
                try_commit(root.as_ref(), move |tx| {
                    async move { tx.create_conversation(owned_by(parent)).await.map(|_| ()) }
                        .boxed()
                })
                .await
            }
        };
        assert_throws(create_child(parent).await, "is completing");
        assert_throws(create_conversation().await, "is completing");
        w.open("child");
        harness.wait_for_task(parent, &context()).await.unwrap();
        assert_throws(create_child(parent).await, "is terminal");
        assert_throws(create_conversation().await, "is terminal");

        w.script(
            "slow",
            abort_with({
                let world = w.clone();
                move |runtime, ctx| {
                    let world = world.clone();
                    async move {
                        world.gate("abort.slow").promise.await?;
                        commit_state(&runtime, &ctx, aborted_outcome()).await
                    }
                    .boxed()
                }
            }),
        );
        let slow = start(&w, root.as_ref(), "slow").await;
        until_logged(&w, "run:slow").await;
        harness.abort_task(slow, &context()).await.unwrap();
        assert_throws(create_child(slow).await, "is abort-marked");
        w.open("abort.slow");
        assert_eq!(outcome_of(harness.as_ref(), slow).await, "aborted");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cannot_create_a_child_in_its_finishing_commit_but_work_it_starts_in_an_owned_conversation_holds_it()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let world = w.clone();
        w.script(
            "eager",
            run_with(move |runtime, ctx| {
                let (world, id) = (world.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        spawn(&world, tx, id, "never").await?;
                        Ok(Some(end(Ending::Completed, "eager")))
                    }
                    .boxed()
                })
            }),
        );
        let eager = start(&w, root.as_ref(), "eager").await;
        assert_faulted_with(&outcome(harness.as_ref(), eager).await, "is completing");
        // The rejected commit wrote nothing.
        let nodes = harness_commit(harness.as_ref(), |tx| {
            async move {
                tx.scan_tasks(
                    TaskQuery {
                        kind: Some("test.node".to_owned()),
                        ..TaskQuery::default()
                    },
                    20,
                    None,
                )
                .await
            }
            .boxed()
        })
        .await;
        let names: Vec<String> = nodes
            .items
            .iter()
            .map(|task| name_of(&task.input))
            .collect();
        assert_eq!(names, ["eager"]);

        let child = slot::<ConversationId>();
        let (found, read, world) = (child.clone(), child.clone(), w.clone());
        w.script(
            "host",
            run_with(move |runtime, ctx| {
                let (found, id) = (found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        *found.lock() = Some(tx.create_conversation(owned_by(id)).await?.id);
                        Ok(Some(running(1)))
                    }
                    .boxed()
                })
            })
            .resume(move |runtime, ctx, _round| {
                let (world, child) = (world.clone(), get(&read));
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        tx.create_task(
                            &world.node,
                            json!({ "name": "inner" }),
                            in_conversation(child, false),
                        )
                        .await?;
                        Ok(Some(end(Ending::Completed, "host")))
                    }
                    .boxed()
                })
            }),
        );
        let host = start(&w, root.as_ref(), "host").await;
        until_status(&harness, host, "completing").await;
        let waiting = harness.wait_for_task(host, &context());
        assert!(!settles(waiting).await);
        w.open("inner");
        assert_eq!(outcome_of(harness.as_ref(), host).await, "completed");
        harness.close(&context()).await.unwrap();
    }
}

// ─── Waiting ────────────────────────────────────────────────────────────────

/// What [`parent_of`] records: the children's IDs and, once resumed, their outcomes.
#[derive(Default)]
struct Found {
    ids: Vec<TaskId>,
    outcomes: Vec<String>,
}

/// Script `parent` to spawn `children` in one commit and wait on them with `policy`; it records their outcomes.
fn parent_of(
    world: &Arc<World>,
    parent: &str,
    children: &[&str],
    policy: JoinPolicy,
) -> Arc<Mutex<Found>> {
    let found: Arc<Mutex<Found>> = Arc::default();
    let children: Vec<String> = children.iter().map(|name| (*name).to_owned()).collect();
    let (in_run, in_resume, world) = (found.clone(), found.clone(), world.clone());
    let parent_name = parent.to_owned();
    world.clone().script(
        parent,
        run_with(move |runtime, ctx| {
            let (world, found, children, id) = (
                world.clone(),
                in_run.clone(),
                children.clone(),
                runtime.task_id(),
            );
            commit_tx(&runtime, &ctx, move |tx| {
                async move {
                    for name in &children {
                        let child = spawn(&world, tx, id, name).await?;
                        found.lock().ids.push(child);
                    }
                    let ids = found.lock().ids.clone();
                    Ok(Some(wait_on(&ids, policy, 1)))
                }
                .boxed()
            })
        })
        .resume(move |runtime, ctx, _round| {
            let (found, name) = (in_resume.clone(), parent_name.clone());
            async move {
                let ids = found.lock().ids.clone();
                let outcomes = runtime.outcomes(&ids, &ctx).await?;
                found.lock().outcomes = outcomes.iter().map(status_of).collect();
                commit_state(&runtime, &ctx, end(Ending::Completed, &name)).await
            }
            .boxed()
        }),
    );
    found
}

fn status_of(outcome: &pi_durable::types::TaskOutcome) -> String {
    json_of(outcome)["status"]
        .as_str()
        .expect("an outcome status")
        .to_owned()
}

/// A run that commits `wait_on(on(), policy)`.
fn waits(
    on: impl Fn(&NodeRuntime) -> Vec<TaskId> + Send + Sync + 'static,
    policy: JoinPolicy,
) -> Behavior {
    run_with(move |runtime, ctx| {
        let on = on(&runtime);
        commit_state(&runtime, &ctx, wait_on(&on, policy, 1))
    })
}

/// A run that waits on what `slots` hold once it runs.
fn waits_on_slots(slots: Vec<Arc<Mutex<Option<TaskId>>>>) -> Behavior {
    waits(move |_| slots.iter().map(get).collect(), ALL_SETTLED)
}

/// IDs a test fills by name, as upstream's `ids` record.
type Ids = Arc<Mutex<HashMap<String, TaskId>>>;

fn id(ids: &Ids, name: &str) -> TaskId {
    *ids.lock().get(name).expect("an ID")
}

/// A run that waits on the tasks of `ids` named `names`.
fn waits_on_ids(ids: &Ids, names: &[&str]) -> Behavior {
    let (ids, names): (Ids, Vec<String>) =
        (ids.clone(), names.iter().map(|n| (*n).to_owned()).collect());
    waits(
        move |_| names.iter().map(|name| id(&ids, name)).collect(),
        ALL_SETTLED,
    )
}

/// Create tasks named `names` in one root commit, recording their IDs in `ids`.
async fn create_named(world: &Arc<World>, root: &dyn Conversation, ids: &Ids, names: &[&str]) {
    let (world, ids, names): (Arc<World>, Ids, Vec<String>) = (
        world.clone(),
        ids.clone(),
        names.iter().map(|n| (*n).to_owned()).collect(),
    );
    commit(root, move |tx| {
        async move {
            for name in names {
                let created = tx
                    .create_task(&world.node, json!({ "name": name }), own_conversation())
                    .await?;
                ids.lock().insert(name, created);
            }
            Ok(())
        }
        .boxed()
    })
    .await;
}

/// Script `name` to spawn `child` and then complete, holding while the child lives.
fn spawn_and_finish(world: &Arc<World>, name: &str, child: &str) -> Arc<Mutex<Option<TaskId>>> {
    let found = slot::<TaskId>();
    let (in_run, in_world, child) = (found.clone(), world.clone(), child.to_owned());
    world.script(
        name,
        run_with(move |runtime, ctx| {
            let (world, found, child, id) = (
                in_world.clone(),
                in_run.clone(),
                child.clone(),
                runtime.task_id(),
            );
            commit_tx(&runtime, &ctx, move |tx| {
                async move {
                    *found.lock() = Some(spawn(&world, tx, id, &child).await?);
                    Ok(Some(running(1)))
                }
                .boxed()
            })
        }),
    );
    found
}

/// An abort handler that waits for gate `gate` and then ends the task `aborted`.
fn slow_abort(world: &Arc<World>, gate: &str) -> Behavior {
    let (world, gate) = (world.clone(), gate.to_owned());
    abort_with(move |runtime, ctx| {
        let promise = world.gate(&gate).promise;
        async move {
            promise.await?;
            commit_state(&runtime, &ctx, aborted_outcome()).await
        }
        .boxed()
    })
}

mod waiting {
    use super::*;

    #[tokio::test]
    async fn resumes_once_every_awaited_task_is_terminal_and_reads_their_outcomes_in_order_allsettled()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let found: Arc<Mutex<Found>> = Arc::default();
        let (in_run, in_resume, world) = (found.clone(), found.clone(), w.clone());
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), in_run.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        for name in ["ok", "fails", "throws", "aborted"] {
                            let child = spawn(&world, tx, id, name).await?;
                            found.lock().ids.push(child);
                        }
                        let orphan = tx
                            .create_task(
                                &world.unregistered,
                                json!({ "name": "orphan" }),
                                owned(id),
                            )
                            .await?;
                        found.lock().ids.push(orphan);
                        let ids = found.lock().ids.clone();
                        Ok(Some(wait_on(&ids, ALL_SETTLED, 1)))
                    }
                    .boxed()
                })
            })
            .resume(move |runtime, ctx, _round| {
                let found = in_resume.clone();
                async move {
                    let ids = found.lock().ids.clone();
                    let outcomes = runtime.outcomes(&ids, &ctx).await?;
                    found.lock().outcomes = outcomes.iter().map(status_of).collect();
                    commit_state(&runtime, &ctx, end(Ending::Completed, "parent")).await
                }
                .boxed()
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        let counted = found.clone();
        until(move || {
            let five = counted.lock().ids.len() == 5;
            async move { five }
        })
        .await;
        until_status(&harness, parent, "waiting").await;
        w.open("ok");
        w.open_as("fails", Ending::Failed);
        w.open_as("throws", Ending::Throw);
        let ids = found.lock().ids.clone();
        harness.abort_task(ids[3], &context()).await.unwrap();
        assert_eq!(
            harness.abort_task(ids[4], &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        assert_eq!(
            found.lock().outcomes,
            ["completed", "failed", "faulted", "aborted", "orphaned"]
        );
        // allSettled never marks siblings.
        assert_eq!(w.lines("abort:"), ["abort:aborted"]);
        harness.close(&context()).await.unwrap();
    }

    async fn fails_fast_when_a_child_ends(ending: Ending) {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let found = parent_of(&w, "checkout", &["p1", "p2", "p3", "p4"], FAIL_FAST);
        let parent = start(&w, root.as_ref(), "checkout").await;
        until_status(&harness, parent, "waiting").await;
        w.open_as("p2", ending);
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        let ended = if ending == Ending::Throw {
            "faulted"
        } else {
            "failed"
        };
        assert_eq!(
            found.lock().outcomes,
            ["aborted", ended, "aborted", "aborted"]
        );
        assert!(!record(harness.as_ref(), parent).await.abort_requested);
        let mut aborts = w.lines("abort:");
        aborts.sort();
        assert_eq!(aborts, ["abort:p1", "abort:p3", "abort:p4"]);
        harness.close(&context()).await.unwrap();
    }

    /// `fails fast when a child ends failed: its live siblings are aborted, the parent is not`.
    #[tokio::test]
    async fn fails_fast_when_a_child_ends_failed() {
        fails_fast_when_a_child_ends(Ending::Failed).await;
    }

    /// `fails fast when a child ends faulted: its live siblings are aborted, the parent is not`.
    #[tokio::test]
    async fn fails_fast_when_a_child_ends_faulted() {
        fails_fast_when_a_child_ends(Ending::Throw).await;
    }

    #[tokio::test]
    async fn fails_fast_on_a_held_failure_before_the_failing_child_drains() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let found: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let world = w.clone();
        w.script(
            "p1",
            run_with(move |runtime, ctx| {
                let (world, id) = (world.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        spawn(&world, tx, id, "grandchild").await?;
                        Ok(Some(running(1)))
                    }
                    .boxed()
                })
            })
            .resume(|runtime, ctx, _round| commit_state(&runtime, &ctx, end(Ending::Failed, "p1"))),
        );
        w.script("grandchild", slow_abort(&w, "abort.grandchild"));
        let outside = slot::<TaskId>();
        let (world, in_run, out) = (w.clone(), found.clone(), outside.clone());
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, found, out, id) = (
                    world.clone(),
                    in_run.clone(),
                    out.clone(),
                    runtime.task_id(),
                );
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        for name in ["p1", "p2"] {
                            let child = spawn(&world, tx, id, name).await?;
                            found.lock().push(child);
                        }
                        *out.lock() = Some(spawn(&world, tx, id, "outside").await?);
                        let ids = found.lock().clone();
                        Ok(Some(wait_on(&ids, FAIL_FAST, 1)))
                    }
                    .boxed()
                })
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        let counted = found.clone();
        until(move || {
            let two = counted.lock().len() == 2;
            async move { two }
        })
        .await;
        let ids = found.lock().clone();
        // p1 holds `failed` while its grandchild's abort handler runs; p2 is already aborted.
        assert_eq!(outcome_of(harness.as_ref(), ids[1]).await, "aborted");
        assert_match_object(
            &state(harness.as_ref(), ids[0]).await,
            &json!({ "status": "completing", "outcome": { "status": "failed" } }),
        );
        assert_eq!(state(harness.as_ref(), parent).await["status"], "waiting");
        w.open("abort.grandchild");
        until_logged(&w, "resume:parent").await;
        // Only the other tasks in `on` are marked: not the failed one, not the parent, not a child outside `on`.
        let outside = get(&outside);
        assert_eq!(outcome_of(harness.as_ref(), ids[0]).await, "failed");
        let mut marked = Vec::new();
        for id in [ids[0], ids[1], outside] {
            marked.push(record(harness.as_ref(), id).await.abort_requested);
        }
        assert_eq!(marked, [false, true, false]);
        assert!(!record(harness.as_ref(), parent).await.abort_requested);
        assert_eq!(state(harness.as_ref(), outside).await["status"], "running");
        // Finished, the parent holds for the child outside `on`.
        until_status(&harness, parent, "completing").await;
        w.open("outside");
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn waits_with_allsettled_on_tasks_it_does_not_own_including_already_terminal_ones() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let done = start(&w, root.as_ref(), "done").await;
        w.open("done");
        harness.wait_for_task(done, &context()).await.unwrap();
        let live = start(&w, root.as_ref(), "live").await;
        let outcomes: Arc<Mutex<Vec<String>>> = Arc::default();
        let found = outcomes.clone();
        w.script(
            "parent",
            waits(move |_| vec![done, live], ALL_SETTLED).resume(move |runtime, ctx, _round| {
                let found = found.clone();
                async move {
                    let read = runtime.outcomes(&[done, live], &ctx).await?;
                    *found.lock() = read.iter().map(status_of).collect();
                    commit_state(&runtime, &ctx, end(Ending::Completed, "parent")).await
                }
                .boxed()
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_status(&harness, parent, "waiting").await;
        // A task it does not own is not its work: the parent may finish while it lives, but here it waits for it.
        w.open_as("live", Ending::Failed);
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        assert_eq!(*outcomes.lock(), ["completed", "failed"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_waits_on_itself_its_owner_a_missing_task_and_failfast_on_a_task_it_does_not_own()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let other = start(&w, root.as_ref(), "other").await;
        type On = fn(&NodeRuntime, TaskId) -> Vec<TaskId>;
        let cases: [(&str, On, JoinPolicy, &str); 3] = [
            (
                "self",
                |runtime, _| vec![runtime.task_id()],
                ALL_SETTLED,
                "is a wait cycle",
            ),
            (
                "missing",
                |_, _| vec![TaskId(999_999)],
                ALL_SETTLED,
                "does not exist",
            ),
            (
                "foreign",
                |_, other| vec![other],
                FAIL_FAST,
                "only on tasks it owns",
            ),
        ];
        for (name, on, policy, text) in cases {
            w.script(name, waits(move |runtime| on(runtime, other), policy));
            let id = start(&w, root.as_ref(), name).await;
            assert_faulted_with(&outcome(harness.as_ref(), id).await, text);
        }
        // A child waiting on its owner could never resume.
        let child = slot::<TaskId>();
        let parent = slot::<TaskId>();
        w.script("child", waits_on_slots(vec![parent.clone()]));
        let (world, found) = (w.clone(), child.clone());
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let child = spawn(&world, tx, id, "child").await?;
                        *found.lock() = Some(child);
                        Ok(Some(wait_on(&[child], ALL_SETTLED, 1)))
                    }
                    .boxed()
                })
            }),
        );
        // Upstream assigns `parent` when `start()` resolves, before the child runs.
        let (world, set, root_handle) = (w.clone(), parent.clone(), root.clone());
        let id = commit(root_handle.as_ref(), move |tx| {
            async move {
                let id = tx
                    .create_task(&world.node, json!({ "name": "parent" }), own_conversation())
                    .await?;
                *set.lock() = Some(id);
                Ok(id)
            }
            .boxed()
        })
        .await;
        assert_eq!(outcome_of(harness.as_ref(), id).await, "completed");
        assert_faulted_with(
            &outcome(harness.as_ref(), get(&child)).await,
            "is a wait cycle",
        );
        w.open("other");
        harness.close(&context()).await.unwrap();
    }

    // #10411; this test and the next two are from #10533 by @odysseus0.
    #[tokio::test]
    async fn rejects_the_wait_that_closes_a_cycle() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let ids: Ids = Arc::default();
        w.script("a", waits_on_ids(&ids, &["b"]));
        w.script("b", waits_on_ids(&ids, &["a"]));
        create_named(&w, root.as_ref(), &ids, &["a", "b"]).await;
        // a -> b and b -> a are waits, and whichever comes second closes the cycle.
        let mut outcomes = vec![
            outcome_of(harness.as_ref(), id(&ids, "a")).await,
            outcome_of(harness.as_ref(), id(&ids, "b")).await,
        ];
        outcomes.sort();
        assert_eq!(outcomes, ["completed", "faulted"]);
        harness.close(&context()).await.unwrap();
    }

    // #10411
    #[tokio::test]
    async fn rejects_the_wait_that_closes_a_cycle_through_a_held_owner() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let ids: Ids = Arc::default();
        let child = spawn_and_finish(&w, "held", "child");
        w.script("child", waits_on_ids(&ids, &["other"]));
        w.script("other", waits_on_ids(&ids, &["held"]));
        create_named(&w, root.as_ref(), &ids, &["held", "other"]).await;
        // held -> child is a hold; child -> other -> held are waits, and whichever wait comes second closes the cycle.
        assert_eq!(
            outcome_of(harness.as_ref(), id(&ids, "held")).await,
            "completed"
        );
        let mut outcomes = vec![
            outcome_of(harness.as_ref(), get(&child)).await,
            outcome_of(harness.as_ref(), id(&ids, "other")).await,
        ];
        outcomes.sort();
        assert_eq!(outcomes, ["completed", "faulted"]);
        harness.close(&context()).await.unwrap();
    }

    // #10411
    #[tokio::test]
    async fn rejects_a_cycle_through_holds_two_levels_deep() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let ids: Ids = Arc::default();
        let child = spawn_and_finish(&w, "held", "child");
        let grandchild = spawn_and_finish(&w, "child", "grandchild");
        w.script("grandchild", waits_on_ids(&ids, &["other"]));
        w.script("other", waits_on_ids(&ids, &["held"]));
        create_named(&w, root.as_ref(), &ids, &["held", "other"]).await;
        // held -> child -> grandchild are holds; grandchild -> other -> held are waits.
        until_set(&grandchild).await;
        let mut outcomes = vec![
            outcome_of(harness.as_ref(), get(&grandchild)).await,
            outcome_of(harness.as_ref(), id(&ids, "other")).await,
        ];
        outcomes.sort();
        assert_eq!(outcomes, ["completed", "faulted"]);
        assert_eq!(outcome_of(harness.as_ref(), get(&child)).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    // #10411
    #[tokio::test]
    async fn lets_a_background_task_wait_on_the_owner_of_its_conversation() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let owner = slot::<TaskId>();
        w.script("background", waits_on_slots(vec![owner.clone()]));
        let (world, set) = (w.clone(), owner.clone());
        let background = commit(root.as_ref(), move |tx| {
            async move {
                let owner = tx
                    .create_task(&world.node, json!({ "name": "owner" }), own_conversation())
                    .await?;
                *set.lock() = Some(owner);
                let conversation = tx.create_conversation(owned_by(owner)).await?;
                tx.create_task(
                    &world.node,
                    json!({ "name": "background" }),
                    in_conversation(conversation.id, true),
                )
                .await
            }
            .boxed()
        })
        .await;
        // background -> owner is a wait but owner -> background is no hold, so there is no cycle.
        until_status(&harness, background, "waiting").await;
        w.open("owner");
        assert_eq!(outcome_of(harness.as_ref(), background).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    // #10411: the issue's orchestrator, worker, and reviewer.
    #[tokio::test]
    async fn rejects_a_cycle_of_a_hold_and_two_waits_that_each_look_reasonable() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: each started task's ID is
        // recorded before the core runs the task.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let ids: Ids = Arc::default();
                let reviewer_waits = deferred::<()>();
                // The orchestrator spawns a worker and finishes; the running worker holds it as completing.
                let (world, found) = (w.clone(), ids.clone());
                w.script(
                    "orchestrator",
                    run_with(move |runtime, ctx| {
                        let (world, found, id) = (world.clone(), found.clone(), runtime.task_id());
                        commit_tx(&runtime, &ctx, move |tx| {
                            async move {
                                let worker = spawn(&world, tx, id, "worker").await?;
                                found.lock().insert("worker".to_owned(), worker);
                                Ok(Some(running(1)))
                            }
                            .boxed()
                        })
                    }),
                );
                // The reviewer waits for the orchestrator's result.
                let (found, waits) = (ids.clone(), reviewer_waits.clone());
                w.script(
                    "reviewer",
                    run_with(move |runtime, ctx| {
                        let (on, waits) = (id(&found, "orchestrator"), waits.clone());
                        async move {
                            commit_state(&runtime, &ctx, wait_on(&[on], ALL_SETTLED, 1)).await?;
                            waits.resolve(());
                            Ok(())
                        }
                        .boxed()
                    }),
                );
                // The worker waits for the reviewer, closing the cycle.
                let (found, waits) = (ids.clone(), reviewer_waits.clone());
                w.script(
                    "worker",
                    run_with(move |runtime, ctx| {
                        let (found, waits) = (found.clone(), waits.promise.clone());
                        async move {
                            waits.await?;
                            let on = id(&found, "reviewer");
                            commit_state(&runtime, &ctx, wait_on(&[on], ALL_SETTLED, 1)).await
                        }
                        .boxed()
                    }),
                );
                let orchestrator = start(&w, root.as_ref(), "orchestrator").await;
                ids.lock().insert("orchestrator".to_owned(), orchestrator);
                until_status(&harness, orchestrator, "completing").await;
                let reviewer = start(&w, root.as_ref(), "reviewer").await;
                ids.lock().insert("reviewer".to_owned(), reviewer);
                let mut outcomes = Vec::new();
                for name in ["orchestrator", "worker", "reviewer"] {
                    outcomes.push(outcome_of(harness.as_ref(), id(&ids, name)).await);
                }
                assert_eq!(outcomes, ["completed", "faulted", "completed"]);
                let worker = id(&ids, "worker");
                let worker_outcome = outcome(harness.as_ref(), worker).await;
                let text = pi_js::stringify(&worker_outcome);
                let cycle =
                    format!("{worker} -> {reviewer} -> {orchestrator} -> {worker} is a wait cycle");
                assert!(text.contains(&cycle), "expected {cycle:?} in {text}");
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    // #10411
    #[tokio::test]
    async fn allows_a_diamond_of_waits() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let ids: Ids = Arc::default();
        // A diamond: top waits on left and right, both wait on bottom. No cycle.
        w.script("top", waits_on_ids(&ids, &["left", "right"]));
        w.script("left", waits_on_ids(&ids, &["bottom"]));
        w.script("right", waits_on_ids(&ids, &["bottom"]));
        create_named(&w, root.as_ref(), &ids, &["bottom", "left", "right", "top"]).await;
        w.open("bottom");
        assert_eq!(
            outcome_of(harness.as_ref(), id(&ids, "top")).await,
            "completed"
        );
        harness.close(&context()).await.unwrap();
    }

    // #10411
    #[tokio::test]
    async fn follows_no_wait_of_an_abort_marked_task_which_waits_only_for_its_owned_work() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let ids: Ids = Arc::default();
        let cleanup = deferred::<()>();
        // b owns c and waits on a; aborting b leaves c's cleanup pending, so b waits only for c.
        let (world, found) = (w.clone(), ids.clone());
        w.script(
            "b",
            run_with(move |runtime, ctx| {
                let (world, found, id_) = (world.clone(), found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let c = spawn(&world, tx, id_, "c").await?;
                        found.lock().insert("c".to_owned(), c);
                        let a = id(&found, "a");
                        Ok(Some(wait_on(&[a], ALL_SETTLED, 1)))
                    }
                    .boxed()
                })
            }),
        );
        let gate = cleanup.clone();
        w.script(
            "c",
            abort_with(move |runtime, ctx| {
                let gate = gate.promise.clone();
                async move {
                    gate.await?;
                    commit_state(
                        &runtime,
                        &ctx,
                        next(json!({ "status": "terminal", "outcome": { "status": "aborted", "result": "c" } })),
                    )
                    .await
                }
                .boxed()
            }),
        );
        let a_waits = deferred::<()>();
        let (found, gate) = (ids.clone(), a_waits.clone());
        w.script(
            "a",
            run_with(move |runtime, ctx| {
                let (found, gate) = (found.clone(), gate.promise.clone());
                async move {
                    gate.await?;
                    let b = id(&found, "b");
                    commit_state(&runtime, &ctx, wait_on(&[b], ALL_SETTLED, 1)).await
                }
                .boxed()
            })
            .resume(|runtime, ctx, _round| {
                commit_state(&runtime, &ctx, end(Ending::Completed, "a"))
            }),
        );
        create_named(&w, root.as_ref(), &ids, &["a", "b"]).await;
        until_status(&harness, id(&ids, "b"), "waiting").await;
        assert_eq!(
            harness.abort_task(id(&ids, "b"), &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        until_logged(&w, "abort:c").await;
        // a -> b would close a -> b -> a through b's stale wait; b now waits only for c.
        a_waits.resolve(());
        until_status(&harness, id(&ids, "a"), "waiting").await;
        cleanup.resolve(());
        assert_eq!(outcome_of(harness.as_ref(), id(&ids, "b")).await, "aborted");
        assert_eq!(
            outcome_of(harness.as_ref(), id(&ids, "a")).await,
            "completed"
        );
        harness.close(&context()).await.unwrap();
    }

    // #10411
    #[tokio::test]
    async fn rejects_a_longer_cycle_of_waits() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let ids: Ids = Arc::default();
        let names = ["x", "y", "z"];
        for (index, name) in names.iter().enumerate() {
            let next_name = names[(index + 1) % names.len()];
            w.script(name, waits_on_ids(&ids, &[next_name]));
        }
        create_named(&w, root.as_ref(), &ids, &names).await;
        let mut outcomes = Vec::new();
        for name in names {
            outcomes.push(outcome_of(harness.as_ref(), id(&ids, name)).await);
        }
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| *outcome == "faulted")
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| *outcome == "completed")
                .count(),
            2
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_at_the_next_pass_when_it_waits_on_nothing() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        w.script("parent", waits(|_| Vec::new(), FAIL_FAST));
        let parent = start(&w, root.as_ref(), "parent").await;
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        assert_eq!(w.log(), ["run:parent", "resume:parent"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_running_phases_after_spawning_and_waits_on_subsets_in_sequence() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let ids: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let (world, in_run, in_resume) = (w.clone(), ids.clone(), ids.clone());
        let logs = w.clone();
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), in_run.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        for name in ["a", "b", "c"] {
                            let child = spawn(&world, tx, id, name).await?;
                            found.lock().push(child);
                        }
                        Ok(Some(running(0)))
                    }
                    .boxed()
                })
            })
            .resume(move |runtime, ctx, round| {
                logs.push(format!("round:{round}"));
                let ids = in_resume.lock().clone();
                match round {
                    0 => commit_state(&runtime, &ctx, wait_on(&[ids[0]], ALL_SETTLED, 1)),
                    1 => commit_state(&runtime, &ctx, wait_on(&[ids[1], ids[2]], FAIL_FAST, 2)),
                    _ => commit_state(&runtime, &ctx, end(Ending::Completed, "parent")),
                }
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_logged(&w, "round:0").await;
        until_status(&harness, parent, "waiting").await;
        w.open("b");
        let b = ids.lock()[1];
        assert!(settles(harness.wait_for_task(b, &context())).await);
        assert_eq!(state(harness.as_ref(), parent).await["status"], "waiting");
        w.open("a");
        until_logged(&w, "round:1").await;
        w.open("c");
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        assert_eq!(w.lines("round:"), ["round:0", "round:1", "round:2"]);
        harness.close(&context()).await.unwrap();
    }
}

// ─── Completing ─────────────────────────────────────────────────────────────

static TASK_NOTES: std::sync::LazyLock<pi_durable::documents::AnyDocToken> =
    std::sync::LazyLock::new(|| {
        pi_durable::documents::define_doc(pi_durable::types::DocDefinition::<
            chord::delta::JsonObject,
        > {
            common: pi_durable::types::CommonDocDefinition {
                kind: "test.task-notes".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: pi_durable::types::DocumentSemantics::Task,
            initial: Arc::new(|| Ok(chord::delta::Json::from(json!({ "text": "" })))),
            _value: std::marker::PhantomData,
        })
        .unwrap()
        .erased()
    });

async fn task_notes(harness: &dyn Harness, id: TaskId) -> Option<JsonValue> {
    harness
        .snapshot(
            &TASK_NOTES,
            pi_durable::types::DocArgs::owned(id),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| value.to_value())
}

/// A run that creates a conversation it owns, records it in `found`, and keeps running at round 1.
fn owns_a_conversation(found: &Arc<Mutex<Option<ConversationId>>>) -> Behavior {
    let found = found.clone();
    run_with(move |runtime, ctx| {
        let (found, id) = (found.clone(), runtime.task_id());
        commit_tx(&runtime, &ctx, move |tx| {
            async move {
                *found.lock() = Some(tx.create_conversation(owned_by(id)).await?.id);
                Ok(Some(running(1)))
            }
            .boxed()
        })
    })
}

/// A resume that stays until its invocation is aborted.
fn until_aborted(behavior: Behavior) -> Behavior {
    behavior.resume(|runtime, _ctx, _round| aborted::<()>(runtime.signal()).boxed())
}

async fn conversation(harness: &dyn Harness, id: ConversationId) -> Arc<dyn Conversation> {
    harness
        .conversation(id, &context())
        .await
        .unwrap()
        .expect("a conversation")
}

fn background_abort() -> Option<ConversationAbortOptions> {
    Some(ConversationAbortOptions {
        background: Some(true),
    })
}

mod completing {
    use super::*;

    #[tokio::test]
    async fn holds_a_finished_task_until_its_owned_work_drains_waiters_and_task_documents_wait_for_the_final_commit()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let child = slot::<TaskId>();
        let (world, found) = (w.clone(), child.clone());
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let notes = tx
                            .doc(&TASK_NOTES, pi_durable::types::DocArgs::owned(id), None)
                            .await?;
                        notes
                            .set("text", chord::delta::Json::from(json!("notes")))
                            .map_err(AbortReason::error)?;
                        *found.lock() = Some(spawn(&world, tx, id, "child").await?);
                        Ok(Some(running(1)))
                    }
                    .boxed()
                })
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_status(&harness, parent, "completing").await;
        assert_eq!(
            state(harness.as_ref(), parent).await,
            json!({ "status": "completing", "outcome": { "status": "completed", "result": "parent" } })
        );
        let mut waiter = pin!(maybe_done(harness.wait_for_task(parent, &context())));
        assert!(!settled(waiter.as_mut()).await);
        assert_eq!(
            task_notes(harness.as_ref(), parent).await,
            Some(json!({ "text": "notes" }))
        );
        assert!(matches!(
            inspected(harness.as_ref(), parent).await,
            Some(TaskInspectionState::Completing)
        ));
        assert!(!settles(root.wait_for_idle(&context())).await);
        w.open("child");
        waiter.as_mut().await;
        let settled_parent = waiter.as_mut().take_output().expect("the waiter's outcome");
        assert_eq!(
            json_of(&settled_parent.unwrap().state)["outcome"],
            json!({ "status": "completed", "result": "parent" })
        );
        assert_eq!(task_notes(harness.as_ref(), parent).await, None);
        root.wait_for_idle(&context()).await.unwrap();
        assert!(child.lock().is_some());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_holding_for_ordinary_work_created_during_the_hold() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let found = slot::<ConversationId>();
        let (world, set) = (w.clone(), found.clone());
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, set, id) = (world.clone(), set.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let conversation = tx.create_conversation(owned_by(id)).await?.id;
                        *set.lock() = Some(conversation);
                        tx.create_task(
                            &world.node,
                            json!({ "name": "first" }),
                            in_conversation(conversation, false),
                        )
                        .await?;
                        Ok(Some(running(1)))
                    }
                    .boxed()
                })
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_status(&harness, parent, "completing").await;
        let child = conversation(harness.as_ref(), get(&found)).await;
        start(&w, child.as_ref(), "second").await;
        w.open("first");
        until_logged(&w, "run:second").await;
        assert_eq!(
            state(harness.as_ref(), parent).await["status"],
            "completing"
        );
        w.open("second");
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    async fn aborts_the_work_below(ending: Ending) {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let child = spawn_and_finish(&w, "parent", "child");
        let run = w.behavior("parent").run;
        w.script(
            "parent",
            Behavior {
                run,
                ..Behavior::default()
            }
            .resume(move |runtime, ctx, _round| {
                if ending == Ending::Throw {
                    return async { Err(plain_error("parent threw")) }.boxed();
                }
                commit_state(&runtime, &ctx, end(Ending::Failed, "parent"))
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_set(&child).await;
        assert_eq!(outcome_of(harness.as_ref(), get(&child)).await, "aborted");
        let expected = if ending == Ending::Throw {
            "faulted"
        } else {
            "failed"
        };
        assert_eq!(outcome_of(harness.as_ref(), parent).await, expected);
        harness.close(&context()).await.unwrap();
    }

    /// `aborts the work below a held failure, then finishes with the held outcome`.
    #[tokio::test]
    async fn aborts_the_work_below_a_held_failure_then_finishes_with_the_held_outcome() {
        aborts_the_work_below(Ending::Failed).await;
    }

    /// `aborts the work below a held scheduler fault, then finishes with the held outcome`.
    #[tokio::test]
    async fn aborts_the_work_below_a_held_scheduler_fault_then_finishes_with_the_held_outcome() {
        aborts_the_work_below(Ending::Throw).await;
    }

    #[tokio::test]
    async fn only_marks_a_completing_task_when_aborted_the_work_below_is_aborted_the_held_outcome_stays()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let child = spawn_and_finish(&w, "parent", "child");
        let parent = start(&w, root.as_ref(), "parent").await;
        until_status(&harness, parent, "completing").await;
        assert_eq!(
            harness.abort_task(parent, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(outcome_of(harness.as_ref(), get(&child)).await, "aborted");
        let settled_parent = harness.wait_for_task(parent, &context()).await.unwrap();
        assert_eq!(
            json_of(&settled_parent.state)["outcome"],
            json!({ "status": "completed", "result": "parent" })
        );
        assert!(settled_parent.abort_requested);
        assert!(!w.logged("abort:parent"));
        assert_eq!(
            harness.abort_task(parent, &context()).await.unwrap(),
            AbortTaskResult::Terminal
        );
        harness.close(&context()).await.unwrap();
    }
}

// ─── Abort order ────────────────────────────────────────────────────────────

/// Script `name` to spawn `child` and wait on it; its abort handler records the child's status first.
fn chain(
    world: &Arc<World>,
    harness: &Arc<Mutex<Option<Arc<dyn Harness>>>>,
    name: &str,
    child: &str,
) -> Arc<Mutex<Option<TaskId>>> {
    let found = slot::<TaskId>();
    let (in_run, in_abort, in_world, logs) =
        (found.clone(), found.clone(), world.clone(), world.clone());
    let (child, name_owned, harness) = (child.to_owned(), name.to_owned(), harness.clone());
    world.script(
        name,
        run_with(move |runtime, ctx| {
            let (world, found, child, id) = (
                in_world.clone(),
                in_run.clone(),
                child.clone(),
                runtime.task_id(),
            );
            commit_tx(&runtime, &ctx, move |tx| {
                async move {
                    let child = spawn(&world, tx, id, &child).await?;
                    *found.lock() = Some(child);
                    Ok(Some(wait_on(&[child], ALL_SETTLED, 1)))
                }
                .boxed()
            })
        })
        .abort(move |runtime, ctx| {
            let (harness, found, logs, name) = (
                harness.lock().clone().expect("the Harness"),
                in_abort.clone(),
                logs.clone(),
                name_owned.clone(),
            );
            async move {
                let status = state(harness.as_ref(), get(&found)).await["status"].clone();
                logs.push(format!("{name} saw {}", status.as_str().expect("a status")));
                commit_state(&runtime, &ctx, aborted_outcome()).await
            }
            .boxed()
        }),
    );
    found
}

mod abort_order {
    use super::*;

    #[tokio::test]
    async fn runs_abort_handlers_bottom_up_across_three_levels_each_after_the_level_below_is_terminal()
     {
        let w = World::new();
        let opened: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let b = chain(&w, &opened, "a", "b");
        let c = chain(&w, &opened, "b", "c");
        let Opened { harness, root, .. } = open_memory(&w).await;
        *opened.lock() = Some(harness.clone());
        let a = start(&w, root.as_ref(), "a").await;
        until_logged(&w, "run:c").await;
        until_status(&harness, get(&c), "running").await;
        assert_eq!(
            harness.abort_task(a, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(outcome_of(harness.as_ref(), a).await, "aborted");
        let lines: Vec<String> = w
            .log()
            .into_iter()
            .filter(|line| line.starts_with("abort:") || line.contains(" saw "))
            .collect();
        assert_eq!(
            lines,
            [
                "abort:c",
                "abort:b",
                "b saw terminal",
                "abort:a",
                "a saw terminal"
            ]
        );
        assert!(b.lock().is_some());
        opened.lock().take();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn does_not_wait_for_a_task_it_waits_on_but_does_not_own() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let other = start(&w, root.as_ref(), "other").await;
        w.script("parent", waits(move |_| vec![other], ALL_SETTLED));
        let parent = start(&w, root.as_ref(), "parent").await;
        until_status(&harness, parent, "waiting").await;
        harness.abort_task(parent, &context()).await.unwrap();
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "aborted");
        assert_eq!(state(harness.as_ref(), other).await["status"], "running");
        w.open("other");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_an_abort_marked_task_as_waiting_for_its_live_owned_work() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let child = slot::<TaskId>();
        w.script("child", slow_abort(&w, "abort.child"));
        let (world, found) = (w.clone(), child.clone());
        w.script(
            "parent",
            run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let child = spawn(&world, tx, id, "child").await?;
                        *found.lock() = Some(child);
                        Ok(Some(wait_on(&[child], ALL_SETTLED, 1)))
                    }
                    .boxed()
                })
            }),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_status(&harness, parent, "waiting").await;
        harness.abort_task(parent, &context()).await.unwrap();
        until_logged(&w, "abort:child").await;
        match inspected(harness.as_ref(), parent).await {
            Some(TaskInspectionState::Waiting { on }) => assert_eq!(on, [get(&child)]),
            other => panic!("expected waiting, got {other:?}"),
        }
        w.open("abort.child");
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "aborted");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn faults_an_abort_handler_that_tries_to_wait() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        w.script(
            "parent",
            abort_with(|runtime, ctx| commit_state(&runtime, &ctx, wait_on(&[], ALL_SETTLED, 1))),
        );
        let parent = start(&w, root.as_ref(), "parent").await;
        until_logged(&w, "run:parent").await;
        harness.abort_task(parent, &context()).await.unwrap();
        assert_faulted_with(&outcome(harness.as_ref(), parent).await, "cannot wait");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn orphans_a_blocked_task_only_after_its_owned_work_drained() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let world = w.clone();
        let (owner, child) = commit(root.as_ref(), move |tx| {
            async move {
                let owner = tx
                    .create_task(
                        &world.unregistered,
                        json!({ "name": "owner" }),
                        own_conversation(),
                    )
                    .await?;
                Ok((owner, spawn(&world, tx, owner, "child").await?))
            }
            .boxed()
        })
        .await;
        until_logged(&w, "run:child").await;
        assert_eq!(
            harness.abort_task(owner, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(outcome_of(harness.as_ref(), child).await, "aborted");
        assert_eq!(
            outcome(harness.as_ref(), owner).await,
            json!({ "status": "orphaned", "reason": "missing_task" })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cascades_through_task_and_conversation_edges_bottom_up() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let b = slot::<TaskId>();
        let x = slot::<TaskId>();
        let (world, found) = (w.clone(), b.clone());
        w.script(
            "a",
            run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let b = spawn(&world, tx, id, "b").await?;
                        *found.lock() = Some(b);
                        Ok(Some(wait_on(&[b], ALL_SETTLED, 1)))
                    }
                    .boxed()
                })
            }),
        );
        let (world, found) = (w.clone(), x.clone());
        w.script(
            "b",
            until_aborted(run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let conversation = tx.create_conversation(owned_by(id)).await?;
                        *found.lock() = Some(
                            tx.create_task(
                                &world.node,
                                json!({ "name": "x" }),
                                in_conversation(conversation.id, false),
                            )
                            .await?,
                        );
                        Ok(Some(running(1)))
                    }
                    .boxed()
                })
            })),
        );
        let a = start(&w, root.as_ref(), "a").await;
        until_logged(&w, "run:x").await;
        harness.abort_task(a, &context()).await.unwrap();
        assert_eq!(outcome_of(harness.as_ref(), a).await, "aborted");
        assert_eq!(outcome_of(harness.as_ref(), get(&x)).await, "aborted");
        assert_eq!(w.lines("abort:"), ["abort:x", "abort:b", "abort:a"]);
        harness.close(&context()).await.unwrap();
    }
}

// ─── Background and terminal owners ─────────────────────────────────────────

mod boundaries {
    use super::*;

    #[tokio::test]
    async fn keeps_background_work_through_conversation_abort_background_true_aborts_it_and_waits()
    {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let foreground = start(&w, root.as_ref(), "foreground").await;
        let child = slot::<TaskId>();
        let below = slot::<TaskId>();
        let (world, in_child, in_below) = (w.clone(), child.clone(), below.clone());
        w.script(
            "background",
            run_with(move |runtime, ctx| {
                let (world, in_child, in_below, id) = (
                    world.clone(),
                    in_child.clone(),
                    in_below.clone(),
                    runtime.task_id(),
                );
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let child = spawn(&world, tx, id, "child").await?;
                        *in_child.lock() = Some(child);
                        let conversation = tx.create_conversation(owned_by(id)).await?;
                        *in_below.lock() = Some(
                            tx.create_task(
                                &world.node,
                                json!({ "name": "below" }),
                                in_conversation(conversation.id, false),
                            )
                            .await?,
                        );
                        Ok(Some(wait_on(&[child], ALL_SETTLED, 1)))
                    }
                    .boxed()
                })
            }),
        );
        let background = start_with(&w, root.as_ref(), "background", background_options()).await;
        let logs = w.clone();
        until(move || {
            let both = logs.logged("run:below") && logs.logged("run:child");
            async move { both }
        })
        .await;
        root.abort(&context(), None).await.unwrap();
        assert_eq!(outcome_of(harness.as_ref(), foreground).await, "aborted");
        for id in [background, get(&child), get(&below)] {
            assert_ne!(state(harness.as_ref(), id).await["status"], "terminal");
        }
        root.abort(&context(), background_abort()).await.unwrap();
        for id in [background, get(&child), get(&below)] {
            assert_eq!(state(harness.as_ref(), id).await["status"], "terminal");
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_cascades_from_a_terminal_owner_an_aborted_subagent_s_conversation_runs_new_work_normally()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let found = slot::<ConversationId>();
        w.script("agent", until_aborted(owns_a_conversation(&found)));
        let agent = start(&w, root.as_ref(), "agent").await;
        until_logged(&w, "resume:agent").await;
        harness.abort_task(agent, &context()).await.unwrap();
        assert_eq!(outcome_of(harness.as_ref(), agent).await, "aborted");
        let child = conversation(harness.as_ref(), get(&found)).await;
        let question = start(&w, child.as_ref(), "question").await;
        w.open("question");
        assert_eq!(outcome_of(harness.as_ref(), question).await, "completed");
        harness.close(&context()).await.unwrap();
    }
}

// ─── Recovery ───────────────────────────────────────────────────────────────

#[derive(Clone)]
struct Seeded {
    parent: TaskId,
    children: Vec<TaskId>,
}

/// Records' changes `seed()` applies: `(id, patch)` with the patch's `state` and `abortRequested`.
type Patches = Vec<(TaskId, JsonValue)>;

/// Write records a crash could leave, without a Harness: `parent` with children named `children`, then the patches
/// `edit` returns replace states through the internal task write.
async fn seed(
    world: &Arc<World>,
    path: &std::path::Path,
    children: &[&str],
    edit: impl FnOnce(&Seeded) -> Patches,
) -> Seeded {
    let session = create_session(sqlite(path).await, None);
    let (world, names): (Arc<World>, Vec<String>) = (
        world.clone(),
        children.iter().map(|n| (*n).to_owned()).collect(),
    );
    let seeded = session
        .commit(
            tx_change(move |tx| {
                async move {
                    let root = tx
                        .create_conversation(ConversationOwnership::Ownerless)
                        .await?;
                    let parent = tx
                        .create_task(
                            &world.node,
                            json!({ "name": "parent" }),
                            in_conversation(root.id, false),
                        )
                        .await?;
                    let mut ids = Vec::new();
                    for name in &names {
                        ids.push(spawn(&world, tx, parent, name).await?);
                    }
                    Ok(Seeded {
                        parent,
                        children: ids,
                    })
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap();
    for (id, patch) in edit(&seeded) {
        session
            .commit_with(
                change(move |tx| {
                    async move {
                        let mut record = tx.task(id).await?.expect("a task");
                        apply_patch(&mut record, &patch);
                        tx.set_task(record)
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
    }
    session.close(&context()).await.unwrap();
    seeded
}

/// `{ ...record, ...patch }` for the fields the tests patch.
fn apply_patch(record: &mut TaskRecord, patch: &JsonValue) {
    for (key, value) in patch.as_object().expect("a patch") {
        match key.as_str() {
            "state" => record.state = serde_json::from_value(value.clone()).expect("a task state"),
            "abortRequested" => record.abort_requested = value.as_bool().expect("a flag"),
            other => panic!("unexpected patch key {other}"),
        }
    }
}

fn completed_state() -> JsonValue {
    json!({ "status": "terminal", "outcome": { "status": "completed", "result": "done" } })
}

fn failed_state() -> JsonValue {
    json!({ "status": "terminal", "outcome": { "status": "failed", "error": { "message": "declined" } } })
}

fn waiting_state(on: &[TaskId], policy: &str) -> JsonValue {
    json!({ "status": "waiting", "checkpoint": { "phase": "resume", "round": 1 }, "on": on, "policy": policy })
}

mod recovery {
    use super::*;

    #[tokio::test]
    async fn resumes_a_parent_whose_awaited_children_finished_before_the_crash() {
        let w = World::new();
        let (_directory, path) = temp_path();
        let Seeded { parent, children } = seed(&w, &path, &["c1"], |seeded| {
            vec![
                (seeded.children[0], json!({ "state": completed_state() })),
                (
                    seeded.parent,
                    json!({ "state": waiting_state(&seeded.children, "allSettled") }),
                ),
            ]
        })
        .await;
        let Opened { harness, .. } = open_nodes(&w, sqlite(&path).await).await;
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        assert_eq!(w.log(), ["resume:parent"]);
        assert_eq!(children.len(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn marks_failfast_siblings_a_crash_left_unmarked() {
        let w = World::new();
        let (_directory, path) = temp_path();
        let Seeded { parent, children } = seed(&w, &path, &["c1", "c2"], |seeded| {
            vec![
                (seeded.children[0], json!({ "state": failed_state() })),
                (
                    seeded.parent,
                    json!({ "state": waiting_state(&seeded.children, "failFast") }),
                ),
            ]
        })
        .await;
        let Opened { harness, .. } = open_nodes(&w, sqlite(&path).await).await;
        assert_eq!(outcome_of(harness.as_ref(), children[1]).await, "aborted");
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "completed");
        assert!(!w.logged("run:c2"));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn finalizes_a_held_outcome_whose_work_drained_before_the_crash_and_keeps_one_whose_work_lives()
     {
        let w = World::new();
        let (_directory, path) = temp_path();
        let held = json!({ "status": "completing", "outcome": { "status": "completed", "result": "parent" } });
        let kept = held.clone();
        let Seeded { parent, children } = seed(&w, &path, &["c1"], move |seeded| {
            vec![(seeded.parent, json!({ "state": kept }))]
        })
        .await;
        let opened = open_nodes(&w, sqlite(&path).await).await;
        until_logged(&w, "run:c1").await;
        assert_eq!(state(opened.harness.as_ref(), parent).await, held);
        opened.harness.close(&context()).await.unwrap();

        let opened = open_nodes(&w, sqlite(&path).await).await;
        w.open("c1");
        assert_eq!(
            outcome_of(opened.harness.as_ref(), children[0]).await,
            "completed"
        );
        assert_eq!(
            outcome_of(opened.harness.as_ref(), parent).await,
            "completed"
        );
        opened.harness.close(&context()).await.unwrap();

        let (_drained_directory, drained) = temp_path();
        let kept = held.clone();
        let second = seed(&w, &drained, &["c1"], move |seeded| {
            vec![
                (seeded.children[0], json!({ "state": completed_state() })),
                (seeded.parent, json!({ "state": kept })),
            ]
        })
        .await;
        let opened = open_nodes(&w, sqlite(&drained).await).await;
        assert_eq!(
            outcome_of(opened.harness.as_ref(), second.parent).await,
            "completed"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_a_bottom_up_abort_a_crash_interrupted_before_the_cascade() {
        let w = World::new();
        let (_directory, path) = temp_path();
        let Seeded { parent, children } = seed(&w, &path, &["c1"], |seeded| {
            vec![(
                seeded.parent,
                json!({ "abortRequested": true, "state": waiting_state(&seeded.children, "allSettled") }),
            )]
        })
        .await;
        let Opened { harness, .. } = open_nodes(&w, sqlite(&path).await).await;
        assert_eq!(outcome_of(harness.as_ref(), parent).await, "aborted");
        assert_eq!(outcome_of(harness.as_ref(), children[0]).await, "aborted");
        assert_eq!(w.lines("abort:"), ["abort:c1", "abort:parent"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reopens_a_checkout_waiting_on_live_payments_and_finishes_it() {
        let w = World::new();
        let (_directory, path) = temp_path();
        let found = parent_of(&w, "checkout", &["p1", "p2"], FAIL_FAST);
        let opened = open_nodes(&w, sqlite(&path).await).await;
        let parent = start(&w, opened.root.as_ref(), "checkout").await;
        until_status(&opened.harness, parent, "waiting").await;
        let logs = w.clone();
        until(move || {
            let both = logs.logged("run:p1") && logs.logged("run:p2");
            async move { both }
        })
        .await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open_nodes(&w, sqlite(&path).await).await;
        let on: Vec<TaskId> =
            serde_json::from_value(state(opened.harness.as_ref(), parent).await["on"].clone())
                .unwrap();
        found.lock().ids = on;
        w.open("p1");
        w.open("p2");
        assert_eq!(
            outcome_of(opened.harness.as_ref(), parent).await,
            "completed"
        );
        assert_eq!(found.lock().outcomes, ["completed", "completed"]);
        opened.harness.close(&context()).await.unwrap();
    }
}

// ─── Built-in tool rounds ───────────────────────────────────────────────────

mod chat {
    //! What the tool round tests share: tools, faux responses, and reads of `pi.live`.

    pub(super) use pi_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxToolCallOptions, RegisterFauxProviderOptions,
        faux_assistant_message, faux_text, faux_tool_call,
    };
    pub(super) use pi_ai::types::{AssistantContent, AssistantMessage, StopReason};
    pub(super) use pi_durable::harness::define::define_tool;
    pub(super) use pi_durable::harness::generation::GENERATION_TASK;
    pub(super) use pi_durable::harness::live::LIVE_DOC;
    pub(super) use pi_durable::harness::types::{
        GenerationHooks, SubmissionDraft, ToolExecute, ToolExecutionMode, ToolRegistration,
        ToolReturn,
    };
    pub(super) use pi_durable::types::{DocArgs, EntryRecord};
    pub(super) use pi_schema::builders::{Property, obj};

    pub(super) use crate::chat_support::{
        ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat,
    };
    pub(super) use crate::harness_support::{add_hooks, add_task, add_tool};
    pub(super) use crate::live_support::{generations, graph_history, slots_of, view_history};

    use super::*;

    pub(super) fn setup() -> ChatSetup {
        chat_setup(RegisterFauxProviderOptions::default())
    }

    pub(super) fn input(content: &str) -> SubmissionDraft {
        serde_json::from_value(json!({ "type": "input", "content": content }))
            .expect("an input draft")
    }

    pub(super) fn no_parameters() -> JsonValue {
        obj(Vec::<(String, Property)>::new()).into_value()
    }

    pub(super) fn tool(name: &str, description: &str, execute: ToolExecute) -> ToolRegistration {
        define_tool(ToolRegistration {
            name: name.to_owned(),
            description: description.to_owned(),
            parameters: no_parameters(),
            constrained_sampling: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute,
            cancel: None,
        })
    }

    /// `defineTool({ name: "noop", description: "Does nothing", ..., execute: async () => ({ output: [] }) })`.
    pub(super) fn noop() -> ToolRegistration {
        tool(
            "noop",
            "Does nothing",
            Arc::new(|_args, _api, _call_context| {
                async {
                    Ok(ToolReturn::Result(crate::harness_inbox::tool_result(
                        json!({ "output": [] }),
                    )))
                }
                .boxed()
            }),
        )
    }

    /// A sequential tool that writes output, says it started, and then blocks until its call is aborted.
    pub(super) fn blocking_tool(name: &str) -> (Deferred<()>, ToolRegistration) {
        let started = deferred::<()>();
        let resolve = started.clone();
        let mut registration = tool(
            name,
            &format!("The {name} tool"),
            Arc::new(move |_args, api, call_context| {
                let resolve = resolve.clone();
                async move {
                    api.output(
                        pi_durable::harness::types::OutputChunk::Text("partial"),
                        None,
                    )?;
                    resolve.resolve(());
                    aborted(
                        call_context
                            .abort_signal()
                            .expect("a call's signal")
                            .clone(),
                    )
                    .await
                }
                .boxed()
            }),
        );
        registration.execution_mode = Some(ToolExecutionMode::Sequential);
        (started, registration)
    }

    pub(super) fn tool_calls(ids: &[(&str, &str)]) -> AssistantMessage {
        faux_assistant_message(
            ids.iter()
                .map(|(name, id)| {
                    AssistantContent::from(faux_tool_call(
                        *name,
                        serde_json::Map::new(),
                        FauxToolCallOptions {
                            id: Some((*id).to_owned()),
                        },
                    ))
                })
                .collect::<Vec<_>>(),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::ToolUse),
                ..FauxAssistantMessageOptions::default()
            },
        )
    }

    pub(super) fn text(text: &str) -> AssistantMessage {
        faux_assistant_message(faux_text(text), FauxAssistantMessageOptions::default())
    }

    /// `pi.live` of a conversation as JSON.
    pub(super) async fn live(harness: &dyn Harness, id: ConversationId) -> Option<JsonValue> {
        harness
            .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
            .await
            .unwrap()
            .map(|value| crate::harness_inbox::js(&value.to_value()))
    }

    /// `snapshot(LiveDoc, ...).run.taskId`.
    pub(super) async fn run_task(harness: &dyn Harness, id: ConversationId) -> Option<TaskId> {
        let live = live(harness, id).await?;
        serde_json::from_value(live["run"]["taskId"].clone()).ok()
    }

    /// The tool result messages of `entries`, as JSON.
    pub(super) fn tool_results(entries: &[EntryRecord]) -> Vec<JsonValue> {
        entries
            .iter()
            .filter(|entry| entry.kind == "pi.tool-result")
            .map(|entry| json_of(entry.model.as_ref().expect("a model message"))[0].clone())
            .collect()
    }

    /// `harness.commit((tx) => tx.scanTasks(query, limit)).items`.
    pub(super) async fn scan(
        harness: &dyn Harness,
        query: TaskQuery,
        limit: usize,
    ) -> Vec<TaskRecord> {
        harness_commit(harness, move |tx| {
            async move { tx.scan_tasks(query, limit, None).await }.boxed()
        })
        .await
        .items
    }

    pub(super) fn of_kind(kind: &str) -> TaskQuery {
        TaskQuery {
            kind: Some(kind.to_owned()),
            ..TaskQuery::default()
        }
    }

    /// An `afterTools` (or `beforeRequest`) hook's work: a `Node` named `hooked` the generation owns.
    pub(super) async fn create_hooked(
        harness: &Arc<Mutex<Option<Arc<dyn Harness>>>>,
        world: &Arc<World>,
        task_id: TaskId,
        hook_context: Context,
    ) -> Result<(), AbortReason> {
        let harness = harness.lock().clone().expect("the Harness");
        let node = world.node.clone();
        harness_impl(harness.as_ref())
            .expect("a Harness")
            .commit(
                Box::new(move |tx: &dyn Tx| {
                    async move {
                        tx.create_task(&node, json!({ "name": "hooked" }), owned(task_id))
                            .await
                            .map(|_| ())
                    }
                    .boxed()
                }),
                &hook_context,
                None,
            )
            .await
    }

    /// An `afterTools` hook that starts work owned by the generation.
    pub(super) fn after_tools_hooked(
        harness: &Arc<Mutex<Option<Arc<dyn Harness>>>>,
        world: &Arc<World>,
    ) -> GenerationHooks {
        let (harness, world) = (harness.clone(), world.clone());
        GenerationHooks {
            after_tools: Some(Arc::new(move |_assistant, _results, api, hook_context| {
                let (harness, world) = (harness.clone(), world.clone());
                async move {
                    create_hooked(&harness, &world, api.task_id(), hook_context).await?;
                    Ok(None)
                }
                .boxed()
            })),
            ..GenerationHooks::default()
        }
    }
}

mod tool_rounds {
    use super::chat::*;
    use super::*;

    #[tokio::test]
    async fn owns_its_tool_tasks_waits_for_them_and_hands_the_run_to_a_conversation_owned_generation()
     {
        let setup = setup();
        add_tool(&setup.registry, noop(), None);
        setup.faux.set_responses(vec![
            tool_calls(&[("noop", "c1"), ("noop", "c2")]).into(),
            text("done").into(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        assert_eq!(
            json_of(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        let tasks = scan(
            harness.as_ref(),
            TaskQuery {
                conversation_id: Some(root.id()),
                ..TaskQuery::default()
            },
            20,
        )
        .await;
        let generations: Vec<&TaskRecord> = tasks
            .iter()
            .filter(|task| task.kind == "pi.generation")
            .collect();
        let (first, second) = (generations[0], generations[1]);
        let owners: Vec<Option<TaskId>> = tasks
            .iter()
            .filter(|task| task.kind == "pi.tool")
            .map(|task| task.owner)
            .collect();
        assert_eq!(owners, [Some(first.id), Some(first.id)]);
        assert_eq!(first.owner, None);
        assert_eq!(second.owner, None);
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let assistant = entries
            .iter()
            .find(|entry| entry.kind == "pi.assistant")
            .unwrap();
        assert_eq!(
            json_of(&first.state),
            json!({
                "status": "terminal",
                "outcome": { "status": "completed", "result": { "entryId": assistant.id } },
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_a_parallel_round_with_its_generation_tools_first_then_the_generation_with_every_result_written()
     {
        let setup = setup();
        let (one_started, mut one) = blocking_tool("one");
        let (two_started, mut two) = blocking_tool("two");
        one.execution_mode = Some(ToolExecutionMode::Parallel);
        two.execution_mode = Some(ToolExecutionMode::Parallel);
        add_tool(&setup.registry, define_tool(one), None);
        add_tool(&setup.registry, define_tool(two), None);
        setup
            .faux
            .set_responses(vec![tool_calls(&[("one", "c1"), ("two", "c2")]).into()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        one_started.promise.clone().await.unwrap();
        two_started.promise.clone().await.unwrap();
        let generation = run_task(harness.as_ref(), root.id()).await.expect("a run");
        harness.abort_task(generation, &context()).await.unwrap();
        assert_match_object(
            &json_of(&submission.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let ids: Vec<String> = tool_results(&entries)
            .into_iter()
            .map(|result| result["toolCallId"].as_str().expect("a call ID").to_owned())
            .collect();
        assert_eq!(ids, ["c1", "c2"]);
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        assert!(current["runFailure"]["first"].is_number());
        assert_eq!(
            current,
            json!({
                "runFailure": {
                    "taskId": generation,
                    "inputs": [submission.id()],
                    "reason": "aborted",
                    "first": current["runFailure"]["first"],
                },
            })
        );
        assert_eq!(outcome_of(harness.as_ref(), generation).await, "aborted");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_the_unstarted_calls_of_an_aborted_sequential_round_with_aborted_results_in_call_order()
     {
        let setup = setup();
        let (one_started, one) = blocking_tool("one");
        add_tool(&setup.registry, one, None);
        let (_two_started, two) = blocking_tool("two");
        add_tool(&setup.registry, define_tool(two), None);
        setup.faux.set_responses(vec![
            tool_calls(&[("one", "c1"), ("two", "c2"), ("two", "c3")]).into(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        one_started.promise.clone().await.unwrap();
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        let started: Vec<bool> = current["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|slot| slot.get("taskId").is_some())
            .collect();
        assert_eq!(started, [true, false, false]);
        let generation = run_task(harness.as_ref(), root.id()).await.expect("a run");
        harness.abort_task(generation, &context()).await.unwrap();
        assert_match_object(
            &json_of(&submission.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        let results = tool_results(&all_entries(root.as_ref(), None).await.unwrap());
        let ids: Vec<JsonValue> = results
            .iter()
            .map(|result| result["toolCallId"].clone())
            .collect();
        assert_eq!(ids, [json!("c1"), json!("c2"), json!("c3")]);
        let errors: Vec<JsonValue> = results
            .iter()
            .map(|result| result["isError"].clone())
            .collect();
        assert_eq!(errors, [json!(true), json!(true), json!(true)]);
        assert_eq!(
            results[1]["content"],
            json!([{ "type": "text", "text": "<harness>\n[error] Tool two was aborted\n</harness>" }])
        );
        let tools = scan(
            harness.as_ref(),
            TaskQuery {
                conversation_id: Some(root.id()),
                kind: Some("pi.tool".to_owned()),
                ..TaskQuery::default()
            },
            20,
        )
        .await;
        assert_eq!(tools.len(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn hands_run_control_to_the_successor_while_the_generation_holds_and_keeps_it_in_the_graph_until_it_ends()
     {
        let w = World::new();
        let setup = setup();
        add_task(&setup.registry, AnyTask::from(w.node.clone()), None);
        add_tool(&setup.registry, noop(), None);
        // An extension's hook starts work owned by the generation, which holds it while the next turn runs.
        let opened_harness: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        add_hooks(
            &setup.registry,
            &*GENERATION_TASK,
            after_tools_hooked(&opened_harness, &w),
            None,
        );
        setup.faux.set_responses(vec![
            tool_calls(&[("noop", "c1")]).into(),
            text("done").into(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        *opened_harness.lock() = Some(harness.clone());
        let graph = graph_history(harness.as_ref()).await.unwrap();
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let first = scan(harness.as_ref(), of_kind("pi.generation"), 1)
            .await
            .remove(0);
        assert_eq!(
            state(harness.as_ref(), first.id).await["status"],
            "completing"
        );
        // The first generation's outcome is committed at its hold: the successor already runs the run, and the graph
        // shows the first one completing beside it.
        let handed = graph
            .graphs
            .lock()
            .iter()
            .find(|value| generations(value).len() == 2)
            .cloned()
            .expect("a graph with two generations");
        let nodes = generations(&handed);
        let (held, successor) = (&nodes[0], &nodes[1]);
        assert_match_object(
            &json_of(held),
            &json!({ "id": first.id, "state": { "status": "completing" } }),
        );
        assert_ne!(json_of(&successor.state)["status"], "completing");
        assert!(history.live().iter().any(|live| {
            live.run
                .as_ref()
                .is_some_and(|run| run.task_id == successor.id)
        }));
        w.open("hooked");
        assert_eq!(outcome_of(harness.as_ref(), first.id).await, "completed");
        let (graphs, key) = (graph.graphs.clone(), first.id.to_string());
        until(move || {
            let gone = graphs
                .lock()
                .last()
                .expect("a graph")
                .tasks
                .get(&key)
                .is_none();
            async move { gone }
        })
        .await;
        graph.detach();
        history.detach();
        opened_harness.lock().take();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_run_control_with_a_faulted_generation_until_its_owned_work_drains_and_fails_the_harness_on_a_failed_final_commit()
     {
        use crate::harness_generation::generation::{
            invalid_final_stream, with_models, with_stream,
        };
        use crate::harness_ownership::Hooked;

        let w = World::new();
        let base = setup();
        let models = with_stream(&base.models, invalid_final_stream());
        let setup = with_models(&base, models);
        // The partial is stored at once, so the failed final commit leaves it for the reopened run to convert; held, it
        // would be lost with the failed Session.
        setup.settings.lock().progress = Some(pi_durable::harness::types::PartialProgressPolicy {
            persist_within_ms: Some(0.0),
            ..Default::default()
        });
        add_task(&setup.registry, AnyTask::from(w.node.clone()), None);
        let opened_harness: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let (hooked_harness, hooked_world) = (opened_harness.clone(), w.clone());
        add_hooks(
            &setup.registry,
            &*GENERATION_TASK,
            GenerationHooks {
                before_request: Some(Arc::new(move |_request, api, hook_context| {
                    let (harness, world) = (hooked_harness.clone(), hooked_world.clone());
                    async move {
                        create_hooked(&harness, &world, api.task_id(), hook_context).await?;
                        Ok(None)
                    }
                    .boxed()
                })),
                ..GenerationHooks::default()
            },
            None,
        );
        w.script("hooked", slow_abort(&w, "abort.hooked"));
        let reject = slot::<TaskId>();
        let failure = plain_error("disk gone");
        let refused = reject.clone();
        let controlled = Arc::new(ControlledStorage::new());
        let storage = Arc::new(Hooked {
            inner: controlled.clone(),
            before: None,
            refuses: Some((
                Arc::new(move |writes: &[StorageWrite]| {
                    let mut reject = refused.lock();
                    let finalizes = writes.iter().any(|write| match write {
                        StorageWrite::Task { value } => {
                            Some(value.id) == *reject
                                && json_of(&value.state)["status"] == "terminal"
                        }
                        _ => false,
                    });
                    if finalizes {
                        *reject = None;
                    }
                    finalizes
                }),
                failure.clone(),
            )),
        });
        let opened = open_chat(storage.clone(), &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        *opened_harness.lock() = Some(harness.clone());
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        let (watched, id) = (harness.clone(), root.id());
        until(move || {
            let harness = watched.clone();
            async move {
                match run_task(harness.as_ref(), id).await {
                    Some(generation) => {
                        state(harness.as_ref(), generation).await["status"] == "completing"
                    }
                    None => false,
                }
            }
        })
        .await;
        let generation = run_task(harness.as_ref(), root.id()).await.expect("a run");
        assert_match_object(
            &state(harness.as_ref(), generation).await,
            &json!({ "status": "completing", "outcome": { "status": "faulted" } }),
        );
        let waiting = submission.clone();
        assert!(!settles(async move { waiting.wait(&context()).await }.boxed()).await);
        assert_eq!(
            run_task(harness.as_ref(), root.id()).await,
            Some(generation)
        );
        // The faulted outcome is cancellation intent: the hooked work is aborted, then the run settles.
        until_logged(&w, "abort:hooked").await;
        *reject.lock() = Some(generation);
        w.open("abort.hooked");
        // The final commit, with the run's cleanup, fails: nothing of the cleanup lands, and the Harness fails.
        match harness.closed().await {
            SessionEnd::Failed { error } => assert!(error.ptr_eq(&failure)),
            SessionEnd::Closed => panic!("expected a failed end"),
        }
        match submission.wait(&context()).await {
            Ok(status) => panic!("expected SessionFailed, got {status:?}"),
            Err(error) => {
                let failed = error
                    .downcast_ref::<pi_durable::errors::SessionFailed>()
                    .unwrap_or_else(|| panic!("expected SessionFailed, got {error:?}"));
                assert!(failed.cause.ptr_eq(&failure));
            }
        }
        harness.close(&context()).await.unwrap();
        // Reopening finalizes the run; the partial becomes one aborted entry.
        controlled.reopen();
        let reopened = open_chat(storage, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        *opened_harness.lock() = Some(reopened.harness.clone());
        let again = reopened
            .harness
            .submission(submission.id(), &context())
            .await
            .unwrap()
            .expect("the submission");
        assert_match_object(
            &json_of(&again.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "faulted" }),
        );
        let current = live(reopened.harness.as_ref(), reopened.root.id())
            .await
            .unwrap();
        let failure = &current["runFailure"];
        assert!(failure["taskId"].is_number());
        assert!(failure["first"].is_number());
        // Upstream's final message holds a function; Rust's holds a non-finite number (see harness_generation).
        assert_eq!(
            failure["detail"],
            json!("Value contains a non-finite number and is not strict JSON"),
            "{failure}"
        );
        assert_eq!(
            current,
            json!({
                "runFailure": {
                    "taskId": failure["taskId"],
                    "inputs": [submission.id()],
                    "reason": "faulted",
                    "detail": "Value contains a non-finite number and is not strict JSON",
                    "first": failure["first"],
                },
            })
        );
        let kinds: Vec<String> = all_entries(reopened.root.as_ref(), None)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.kind)
            .collect();
        assert_eq!(kinds, ["pi.user", "pi.assistant"]);
        opened_harness.lock().take();
        reopened.harness.close(&context()).await.unwrap();
    }
}

// ─── Review follow-ups ──────────────────────────────────────────────────────

/// A waiter of its own kind, so its definition can be removed or replaced.
fn versioned(version: u32) -> JsonTask {
    let complete_with =
        |result: &'static str| -> PhaseHandler<JsonValue, JsonValue, JsonValue, ()> {
            Arc::new(move |_task, runtime, ctx| {
                commit_state(
                    &runtime,
                    &ctx,
                    next(
                        json!({ "status": "terminal", "outcome": { "status": "completed", "result": result } }),
                    ),
                )
            })
        };
    define_task(TaskDefinition {
        name: "test.versioned".to_owned(),
        version,
        initial: Arc::new(|_| Ok(json!({ "phase": "wait" }))),
        phases: phases(vec![
            (
                "wait",
                Arc::new(|task, runtime, ctx| {
                    let on: Vec<TaskId> = serde_json::from_value(task.input["on"].clone())
                        .expect("the tasks to wait on");
                    commit_state(
                        &runtime,
                        &ctx,
                        NextTaskState::Waiting {
                            checkpoint: json!({ "phase": "resume" }),
                            on,
                            policy: ALL_SETTLED,
                        },
                    )
                }),
            ),
            ("resume", complete_with("v1")),
            ("migrated", complete_with("v2")),
        ]),
        abort: Arc::new(|_task, runtime, ctx| commit_state(&runtime, &ctx, aborted_outcome())),
        migrate: (version == 2).then(|| {
            Arc::new(|input: JsonValue, _checkpoint: JsonValue, _from: u32| {
                Ok(pi_durable::types::TaskMigration {
                    input,
                    checkpoint: json!({ "phase": "migrated" }),
                })
            }) as pi_durable::types::TaskMigrate<JsonValue, JsonValue>
        }),
        hooks: None,
    })
    .expect("a valid task")
}

/// `root.commit((tx) => tx.createTask(task, input, OWN_CONVERSATION))`.
async fn create_in(root: &dyn Conversation, task: &JsonTask, input: JsonValue) -> TaskId {
    let task = task.clone();
    commit(root, move |tx| {
        async move { tx.create_task(&task, input, own_conversation()).await }.boxed()
    })
    .await
}

mod definitions_and_waits {
    use super::*;
    use crate::harness_support::add_task;

    #[tokio::test]
    async fn keeps_a_waiting_task_blocked_without_its_definition_and_resumes_it_migrated_under_a_newer_one()
     {
        let w = World::new();
        let Opened {
            harness,
            root,
            registry,
            ..
        } = open_memory(&w).await;
        let registration = add_task(&registry, AnyTask::from(versioned(1)), None);
        let other = start(&w, root.as_ref(), "other").await;
        let waiter = create_in(root.as_ref(), &versioned(1), json!({ "on": [other] })).await;
        until_status(&harness, waiter, "waiting").await;
        registration.dispose();
        w.open("other");
        harness.wait_for_task(other, &context()).await.unwrap();
        match inspected(harness.as_ref(), waiter).await {
            Some(TaskInspectionState::Blocked { reason, error }) => {
                assert_eq!(json_of(&reason), json!("missing_task"));
                assert!(error.is_none(), "expected no error, got {error:?}");
            }
            found => panic!("expected blocked, got {found:?}"),
        }
        assert_eq!(state(harness.as_ref(), waiter).await["status"], "waiting");
        add_task(&registry, AnyTask::from(versioned(2)), None);
        assert_eq!(
            outcome(harness.as_ref(), waiter).await,
            json!({ "status": "completed", "result": "v2" })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn orphans_an_aborted_waiting_task_without_its_definition_at_once_leaving_the_task_it_waits_on_running()
     {
        let w = World::new();
        let Opened {
            harness,
            root,
            registry,
            ..
        } = open_memory(&w).await;
        let registration = add_task(&registry, AnyTask::from(versioned(1)), None);
        let other = start(&w, root.as_ref(), "other").await;
        let waiter = create_in(root.as_ref(), &versioned(1), json!({ "on": [other] })).await;
        until_status(&harness, waiter, "waiting").await;
        registration.dispose();
        assert_eq!(
            harness.abort_task(waiter, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(
            state(harness.as_ref(), waiter).await["outcome"],
            json!({ "status": "orphaned", "reason": "missing_task" })
        );
        assert_eq!(state(harness.as_ref(), other).await["status"], "running");
        w.open("other");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_migrates_a_held_outcome_a_newer_definition_leaves_it_and_its_version_alone() {
        let w = World::new();
        let Opened {
            harness,
            root,
            registry,
            reports,
        } = open_memory(&w).await;
        let holder = |version: u32| {
            let world = w.clone();
            define_task(TaskDefinition {
                name: "test.holder".to_owned(),
                version,
                initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
                phases: phases(vec![(
                    "run",
                    Arc::new(move |task, runtime, ctx| {
                        let (world, id) = (world.clone(), task.id);
                        async move {
                            commit_tx(&runtime, &ctx, move |tx| {
                                async move {
                                    spawn(&world, tx, id, "child").await?;
                                    Ok(None)
                                }
                                .boxed()
                            })
                            .await?;
                            commit_state(
                                &runtime,
                                &ctx,
                                next(json!({ "status": "terminal", "outcome": { "status": "completed", "result": "held" } })),
                            )
                            .await
                        }
                        .boxed()
                    }),
                )]),
                abort: Arc::new(|_task, runtime, ctx| commit_state(&runtime, &ctx, aborted_outcome())),
                migrate: Some(Arc::new(|_input, _checkpoint, _from| Err(plain_error("never migrates")))),
                hooks: None,
            })
            .expect("a valid task")
        };
        add_task(&registry, AnyTask::from(holder(1)), None);
        let parent = create_in(root.as_ref(), &holder(1), JsonValue::Null).await;
        until_status(&harness, parent, "completing").await;
        // The same extension name replaces the old one in place.
        add_task(&registry, AnyTask::from(holder(2)), None);
        w.open("child");
        let settled_parent = harness.wait_for_task(parent, &context()).await.unwrap();
        assert_eq!(
            json_of(&settled_parent.state)["outcome"],
            json!({ "status": "completed", "result": "held" })
        );
        assert_eq!(settled_parent.version, 1);
        assert!(reports.lock().is_empty());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn treats_a_held_task_as_live_outcomes_rejects_and_a_task_waiting_on_it_resumes_at_its_final_commit()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        spawn_and_finish(&w, "held", "child");
        let held = start(&w, root.as_ref(), "held").await;
        until_status(&harness, held, "completing").await;
        let rejection: Arc<Mutex<String>> = Arc::default();
        let found = rejection.clone();
        w.script(
            "reader",
            run_with(move |runtime, ctx| {
                let found = found.clone();
                async move {
                    *found.lock() = match runtime.outcomes(&[held], &ctx).await {
                        Ok(_) => "resolved".to_owned(),
                        Err(error) => message(&error),
                    };
                    commit_state(&runtime, &ctx, wait_on(&[held], ALL_SETTLED, 1)).await
                }
                .boxed()
            }),
        );
        let reader = start(&w, root.as_ref(), "reader").await;
        until_status(&harness, reader, "waiting").await;
        assert_eq!(*rejection.lock(), format!("Task {held} is not terminal"));
        w.open("child");
        assert_eq!(outcome_of(harness.as_ref(), reader).await, "completed");
        assert!(w.logged("resume:reader"));
        harness.close(&context()).await.unwrap();
    }
}

mod conversation_abort_and_boundaries {
    use super::*;
    use crate::harness_ownership::Hooked;

    #[tokio::test]
    async fn marks_a_held_completed_task_with_conversation_abort_the_work_below_is_aborted_the_outcome_stays()
     {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        let child = spawn_and_finish(&w, "held", "child");
        let held = start(&w, root.as_ref(), "held").await;
        until_status(&harness, held, "completing").await;
        root.abort(&context(), None).await.unwrap();
        assert_eq!(outcome_of(harness.as_ref(), get(&child)).await, "aborted");
        let settled_held = harness.wait_for_task(held, &context()).await.unwrap();
        assert_eq!(
            json_of(&settled_held.state)["outcome"]["status"],
            "completed"
        );
        assert!(settled_held.abort_requested);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn marks_and_awaits_only_the_background_work_reached_when_background_true_is_admitted() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        w.script("first", slow_abort(&w, "abort.first"));
        let first = start_with(&w, root.as_ref(), "first", background_options()).await;
        until_logged(&w, "run:first").await;
        let aborting = root.abort(&context(), background_abort());
        let watched = harness.clone();
        until(move || {
            let harness = watched.clone();
            async move { record(harness.as_ref(), first).await.abort_requested }
        })
        .await;
        let later = start_with(&w, root.as_ref(), "later", background_options()).await;
        w.open("abort.first");
        aborting.await.unwrap();
        assert_ne!(state(harness.as_ref(), later).await["status"], "terminal");
        assert!(!record(harness.as_ref(), later).await.abort_requested);
        harness.abort_task(later, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stops_a_cascade_at_an_unmarked_background_task_but_not_at_a_marked_one() {
        let w = World::new();
        let Opened { harness, root, .. } = open_memory(&w).await;
        w.script("owner", slow_abort(&w, "abort.owner"));
        let world = w.clone();
        let (owner, outer, background, inner) = commit(root.as_ref(), move |tx| {
            async move {
                let owner = tx
                    .create_task(&world.node, json!({ "name": "owner" }), own_conversation())
                    .await?;
                let outer = tx.create_conversation(owned_by(owner)).await?;
                let background = tx
                    .create_task(
                        &world.node,
                        json!({ "name": "background" }),
                        in_conversation(outer.id, true),
                    )
                    .await?;
                let inner = tx.create_conversation(owned_by(background)).await?;
                Ok((owner, outer.id, background, inner.id))
            }
            .boxed()
        })
        .await;
        let logs = w.clone();
        until(move || {
            let both = logs.logged("run:owner") && logs.logged("run:background");
            async move { both }
        })
        .await;
        // The owner's abort handler starts at once: background work is not its ordinary owned work.
        harness.abort_task(owner, &context()).await.unwrap();
        until_logged(&w, "abort:owner").await;
        let inner = conversation(harness.as_ref(), inner).await;
        let outer = conversation(harness.as_ref(), outer).await;
        let shielded = start(&w, inner.as_ref(), "shielded").await;
        let exposed = start(&w, outer.as_ref(), "exposed").await;
        assert_eq!(outcome_of(harness.as_ref(), exposed).await, "aborted");
        assert!(!record(harness.as_ref(), shielded).await.abort_requested);
        // Marked directly, the background task cascades into its own subtree.
        harness.abort_task(background, &context()).await.unwrap();
        assert_eq!(outcome_of(harness.as_ref(), shielded).await, "aborted");
        assert_eq!(outcome_of(harness.as_ref(), background).await, "aborted");
        w.open("abort.owner");
        assert_eq!(outcome_of(harness.as_ref(), owner).await, "aborted");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_the_harness_on_a_failed_finalization_which_reopening_applies() {
        let w = World::new();
        let reject = slot::<TaskId>();
        let failure = plain_error("disk gone");
        let refused = reject.clone();
        let controlled = Arc::new(ControlledStorage::new());
        let storage = Arc::new(Hooked {
            inner: controlled.clone(),
            before: None,
            refuses: Some((
                Arc::new(move |writes: &[StorageWrite]| {
                    let mut reject = refused.lock();
                    let finalizes = writes.iter().any(|write| match write {
                        StorageWrite::Task { value } => {
                            Some(value.id) == *reject
                                && json_of(&value.state)["status"] == "terminal"
                        }
                        _ => false,
                    });
                    if finalizes {
                        *reject = None;
                    }
                    finalizes
                }),
                failure.clone(),
            )),
        });
        let Opened {
            harness,
            root,
            reports,
            ..
        } = open_nodes(&w, storage.clone()).await;
        spawn_and_finish(&w, "parent", "child");
        let parent = start(&w, root.as_ref(), "parent").await;
        until_status(&harness, parent, "completing").await;
        *reject.lock() = Some(parent);
        w.open("child");
        match harness.closed().await {
            SessionEnd::Failed { error } => assert!(error.ptr_eq(&failure)),
            SessionEnd::Closed => panic!("expected a failed end"),
        }
        {
            let reports = reports.lock();
            assert_eq!(reports.len(), 1);
            assert!(reports[0].ptr_eq(&failure));
        }
        harness.close(&context()).await.unwrap();
        controlled.reopen();
        let reopened = open_nodes(&w, storage).await;
        assert_eq!(
            outcome_of(reopened.harness.as_ref(), parent).await,
            "completed"
        );
        reopened.harness.close(&context()).await.unwrap();
    }
}

mod recovery_through_ownership_edges {
    use super::*;

    #[tokio::test]
    async fn shows_an_abort_marked_owner_waiting_for_work_in_its_owned_conversation_before_resume_after_reopen()
     {
        let w = World::new();
        let (_directory, path) = temp_path();
        let session = create_session(sqlite(&path).await, None);
        let world = w.clone();
        let (owner, inner) = session
            .commit(
                tx_change(move |tx| {
                    async move {
                        let conversation = tx
                            .create_conversation(ConversationOwnership::Ownerless)
                            .await?;
                        let owner = tx
                            .create_task(
                                &world.node,
                                json!({ "name": "owner" }),
                                in_conversation(conversation.id, false),
                            )
                            .await?;
                        let child = tx.create_conversation(owned_by(owner)).await?;
                        let inner = tx
                            .create_task(
                                &world.node,
                                json!({ "name": "inner" }),
                                in_conversation(child.id, false),
                            )
                            .await?;
                        Ok((owner, inner))
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        session
            .commit_with(
                change(move |tx| {
                    async move {
                        let mut record = tx.task(owner).await?.expect("the owner");
                        record.abort_requested = true;
                        tx.set_task(record)
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        session.close(&context()).await.unwrap();

        let harness = open_tasks(
            sqlite(&path).await,
            vec![AnyTask::from(w.node.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap()
        .harness;
        match inspected(harness.as_ref(), owner).await {
            Some(TaskInspectionState::Waiting { on }) => assert_eq!(on, [inner]),
            found => panic!("expected waiting, got {found:?}"),
        }
        harness.resume().unwrap();
        assert_eq!(outcome_of(harness.as_ref(), owner).await, "aborted");
        assert_eq!(w.lines("abort:"), ["abort:inner", "abort:owner"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_root_busy_after_reopen_for_work_below_a_child_task_s_owned_conversation() {
        let w = World::new();
        let (_directory, path) = temp_path();
        let inner = slot::<TaskId>();
        let (world, found) = (w.clone(), inner.clone());
        w.script(
            "child",
            run_with(move |runtime, ctx| {
                let (world, found, id) = (world.clone(), found.clone(), runtime.task_id());
                commit_tx(&runtime, &ctx, move |tx| {
                    async move {
                        let conversation = tx.create_conversation(owned_by(id)).await?;
                        *found.lock() = Some(
                            tx.create_task(
                                &world.node,
                                json!({ "name": "inner" }),
                                in_conversation(conversation.id, false),
                            )
                            .await?,
                        );
                        Ok(Some(running(1)))
                    }
                    .boxed()
                })
            }),
        );
        parent_of(&w, "parent", &["child"], ALL_SETTLED);
        let opened = open_nodes(&w, sqlite(&path).await).await;
        let parent = start(&w, opened.root.as_ref(), "parent").await;
        until_logged(&w, "run:inner").await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open_nodes(&w, sqlite(&path).await).await;
        assert!(!settles(opened.root.wait_for_idle(&context())).await);
        w.open("inner");
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(
            outcome_of(opened.harness.as_ref(), parent).await,
            "completed"
        );
        assert!(inner.lock().is_some());
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_finished_background_ancestor_a_boundary_after_reopen_which_background_true_crosses()
     {
        let w = World::new();
        let (_directory, path) = temp_path();
        let found = slot::<ConversationId>();
        w.script("child", owns_a_conversation(&found));
        parent_of(&w, "background", &["child"], ALL_SETTLED);
        let opened = open_nodes(&w, sqlite(&path).await).await;
        let background =
            start_with(&w, opened.root.as_ref(), "background", background_options()).await;
        opened
            .harness
            .wait_for_task(background, &context())
            .await
            .unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open_nodes(&w, sqlite(&path).await).await;
        let below_conversation = conversation(opened.harness.as_ref(), get(&found)).await;
        let below = start(&w, below_conversation.as_ref(), "below").await;
        until_logged(&w, "run:below").await;
        opened.root.wait_for_idle(&context()).await.unwrap();
        opened.root.abort(&context(), None).await.unwrap();
        assert_eq!(
            state(opened.harness.as_ref(), below).await["status"],
            "running"
        );
        opened
            .root
            .abort(&context(), background_abort())
            .await
            .unwrap();
        assert_eq!(outcome_of(opened.harness.as_ref(), below).await, "aborted");
        opened.harness.close(&context()).await.unwrap();
    }
}

mod tool_rounds_as_the_view_shows_them {
    use super::chat::*;
    use super::*;
    use pi_durable::harness::live::SlotStatus;
    use pi_durable::harness::task_graph::TaskGraph;
    use pi_durable::harness::view::ConversationView;

    /// The tool result entries of a view, by call ID, in transcript order.
    fn results_of(view: &ConversationView) -> Vec<String> {
        view.entries
            .iter()
            .filter_map(|entry| {
                let message = json_of(entry.model.as_ref()?)[0].clone();
                (message["role"] == "toolResult").then(|| {
                    message["toolCallId"]
                        .as_str()
                        .expect("a call ID")
                        .to_owned()
                })
            })
            .collect()
    }

    #[tokio::test]
    async fn ends_an_aborted_sequential_round_s_unstarted_calls_with_their_result_entries_right_before_them()
     {
        let setup = setup();
        let (one_started, one) = blocking_tool("one");
        add_tool(&setup.registry, one, None);
        let (_two_started, two) = blocking_tool("two");
        add_tool(&setup.registry, define_tool(two), None);
        setup.faux.set_responses(vec![
            tool_calls(&[("one", "c1"), ("two", "c2"), ("two", "c3")]).into(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let submission = root.submit(input("go"), &context()).await.unwrap();
        one_started.promise.clone().await.unwrap();
        let generation = run_task(harness.as_ref(), root.id()).await.expect("a run");
        harness.abort_task(generation, &context()).await.unwrap();
        submission.wait(&context()).await.unwrap();
        history.detach();
        // The started call ends with its result entry; the commit that ends the run appends the unstarted calls'
        // results, in call order, and removes the round.
        let states = history.live();
        let views = history.views.lock().clone();
        let c1_done = slots_of(&states, "c1")
            .into_iter()
            .flatten()
            .find(|slot| slot.status() == SlotStatus::Done);
        let last = views.last().expect("a view");
        assert_eq!(results_of(last), ["c1", "c2", "c3"]);
        let c1_result = last.entries.iter().find(|entry| {
            entry.model.as_ref().is_some_and(|model| {
                let message = json_of(model)[0].clone();
                message["role"] == "toolResult" && message["toolCallId"] == "c1"
            })
        });
        assert_eq!(
            c1_done.and_then(|slot| slot.entry),
            c1_result.map(|entry| entry.id)
        );
        let ending = views
            .iter()
            .position(|view| results_of(view).iter().any(|id| id == "c2"))
            .expect("a view with c2's result");
        assert_eq!(results_of(&views[ending]), ["c1", "c2", "c3"]);
        assert!(states[ending].run.is_none());
        assert!(states[ending].tools.is_none());
        let before: Vec<(String, SlotStatus)> = states[ending - 1]
            .tools
            .as_ref()
            .expect("the round")
            .iter()
            .map(|slot| (slot.progress.call_id.clone(), slot.progress.status))
            .collect();
        assert_eq!(
            before,
            [
                ("c1".to_owned(), SlotStatus::Done),
                ("c2".to_owned(), SlotStatus::Pending),
                ("c3".to_owned(), SlotStatus::Pending),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn shows_a_held_generation_as_completing_to_an_observer_attached_while_it_holds() {
        let w = World::new();
        let setup = setup();
        add_task(&setup.registry, AnyTask::from(w.node.clone()), None);
        add_tool(&setup.registry, noop(), None);
        let opened_harness: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        add_hooks(
            &setup.registry,
            &*GENERATION_TASK,
            after_tools_hooked(&opened_harness, &w),
            None,
        );
        setup.faux.set_responses(vec![
            tool_calls(&[("noop", "c1")]).into(),
            text("done").into(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        *opened_harness.lock() = Some(harness.clone());
        let early = graph_history(harness.as_ref()).await.unwrap();
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let late = graph_history(harness.as_ref()).await.unwrap();
        w.open("hooked");
        let first = scan(harness.as_ref(), of_kind("pi.generation"), 1)
            .await
            .remove(0);
        harness.wait_for_task(first.id, &context()).await.unwrap();
        // The early observer saw both generations; the late one starts with the held one, completing, and sees it
        // leave.
        let seen = |graphs: &[TaskGraph]| {
            graphs
                .iter()
                .flat_map(|graph| generations(graph).into_iter().map(|node| node.id))
                .collect::<std::collections::HashSet<TaskId>>()
        };
        assert_eq!(seen(&early.graphs.lock()).len(), 2);
        let late_graphs = late.graphs.lock().clone();
        let starting = generations(&late_graphs[0]);
        assert_eq!(starting.len(), 1);
        assert_match_object(
            &json_of(&starting[0]),
            &json!({ "id": first.id, "state": { "status": "completing" } }),
        );
        // Upstream reads the last graph right after `waitForTask()`; the observer gets the final commit when memory
        // adopts it, before the wait resolves.
        assert!(
            late_graphs
                .last()
                .expect("a graph")
                .tasks
                .get(&first.id.to_string())
                .is_none()
        );
        early.detach();
        late.detach();
        opened_harness.lock().take();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_a_tool_that_owns_live_work_finish_its_call_at_the_hold_while_the_generation_waits_for_its_final_commit()
     {
        let w = World::new();
        let setup = setup();
        add_task(&setup.registry, AnyTask::from(w.node.clone()), None);
        let node = w.node.clone();
        add_tool(
            &setup.registry,
            tool(
                "delegate",
                "Starts work in a conversation it owns",
                Arc::new(move |_args, api, call_context| {
                    let node = node.clone();
                    async move {
                        let task_id = api.task_id();
                        api.commit(
                            Box::new(move |tx| {
                                async move {
                                    let child = tx.create_conversation(owned_by(task_id)).await?;
                                    tx.create_task(
                                        &node,
                                        json!({ "name": "sub" }),
                                        in_conversation(child.id, false),
                                    )
                                    .await?;
                                    Ok(Box::new(()) as CommitValue)
                                }
                                .boxed()
                            }),
                            &call_context,
                            None,
                        )
                        .await?;
                        Ok(ToolReturn::Result(crate::harness_inbox::tool_result(
                            json!({ "output": [{ "type": "text", "text": "started" }] }),
                        )))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![
            tool_calls(&[("delegate", "c1")]).into(),
            text("done").into(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let (watched, id) = (harness.clone(), root.id());
        until(move || {
            let harness = watched.clone();
            async move {
                live(harness.as_ref(), id)
                    .await
                    .is_some_and(|live| live["tools"][0]["status"] == "done")
            }
        })
        .await;
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        let tool: TaskId = serde_json::from_value(current["tools"][0]["taskId"].clone()).unwrap();
        assert!(current["tools"][0].get("entry").is_some());
        assert_eq!(state(harness.as_ref(), tool).await["status"], "completing");
        let run: TaskId = serde_json::from_value(current["run"]["taskId"].clone()).unwrap();
        assert_eq!(state(harness.as_ref(), run).await["status"], "waiting");
        let waiting = submission.clone();
        assert!(!settles(async move { waiting.wait(&context()).await }.boxed()).await);
        w.open("sub");
        assert_eq!(
            json_of(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        assert_eq!(outcome_of(harness.as_ref(), tool).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn holds_a_faulted_tool_s_slot_and_its_graph_node_until_the_work_it_owns_drained() {
        let w = World::new();
        let setup = setup();
        add_task(&setup.registry, AnyTask::from(w.node.clone()), None);
        w.script("held", slow_abort(&w, "abort.held"));
        let node = w.node.clone();
        add_tool(
            &setup.registry,
            tool(
                "broken",
                "Starts owned work, then returns a result that is not strict JSON",
                Arc::new(move |_args, api, call_context| {
                    let node = node.clone();
                    async move {
                        let task_id = api.task_id();
                        api.commit(
                            Box::new(move |tx| {
                                async move {
                                    tx.create_task(
                                        &node,
                                        json!({ "name": "held" }),
                                        owned(task_id),
                                    )
                                    .await?;
                                    Ok(Box::new(()) as CommitValue)
                                }
                                .boxed()
                            }),
                            &call_context,
                            None,
                        )
                        .await?;
                        // A Rust value cannot hold a function: details nested deeper than the depth limit make the
                        // result commit throw instead, as in harness_tools_recovery.
                        let mut deep = json!(1);
                        for _ in 0..=pi_js::depth::MAX_DEPTH {
                            deep = json!([deep]);
                        }
                        Ok(ToolReturn::Result(
                            pi_durable::harness::types::ToolExecutionResult {
                                output: Some(Vec::new().into()),
                                details: Some(json!({ "fn": deep })),
                                ..Default::default()
                            },
                        ))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![
            tool_calls(&[("broken", "c1")]).into(),
            text("done").into(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let graph = graph_history(harness.as_ref()).await.unwrap();
        let submission = root.submit(input("go"), &context()).await.unwrap();
        until_logged(&w, "abort:held").await;
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        let tool: TaskId = serde_json::from_value(current["tools"][0]["taskId"].clone()).unwrap();
        assert_match_object(
            &state(harness.as_ref(), tool).await,
            &json!({ "status": "completing", "outcome": { "status": "faulted" } }),
        );
        assert_ne!(current["tools"][0]["status"], "done");
        // The graph shows the held fault; the task is not terminal yet.
        let shown = graph
            .graphs
            .lock()
            .last()
            .expect("a graph")
            .tasks
            .get(&tool.to_string())
            .map(|node| json_of(&node.state));
        assert_eq!(
            shown,
            Some(json!({ "status": "completing", "outcome": "faulted" }))
        );
        w.open("abort.held");
        assert_eq!(
            json_of(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        assert_eq!(outcome_of(harness.as_ref(), tool).await, "faulted");
        let (graphs, key) = (graph.graphs.clone(), tool.to_string());
        until(move || {
            let gone = graphs
                .lock()
                .last()
                .expect("a graph")
                .tasks
                .get(&key)
                .is_none();
            async move { gone }
        })
        .await;
        // The slot ends done without a result entry.
        let done = slots_of(&history.live(), "c1")
            .into_iter()
            .flatten()
            .find(|slot| slot.status() == SlotStatus::Done);
        let done = done.expect("a done slot");
        assert_eq!(done.entry, None);
        history.detach();
        graph.detach();
        harness.close(&context()).await.unwrap();
    }
}
