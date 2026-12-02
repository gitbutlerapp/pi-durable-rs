//! Port of packages/durable/test/harness-group-commit.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`). The gates, run counts, refusals and
//!   probe runtimes upstream keeps in module maps, cleared in `afterEach`, live in a [`Gates`] per test, which the
//!   tasks of that test read, since Rust runs the tests of this binary in parallel.
//! - The Harness core runs on a runtime of its own, which a flush of the test does not drive: an upstream `flush()`
//!   that lets the Harness make progress is [`settle`], a flush and a short real sleep, and `eventually()` polls in
//!   real time (`crate::chat_support::wait_for`).
//! - `setTask(tx, record)` downcasts the commit's `Tx` to the Session's `Transaction` and calls `set_task`.
//! - `followCommits(harness, ...)` and `(harness as SessionImpl).readOnLine()`/`touch()` use the Session behind the
//!   Harness (`harness_impl(harness).session()`).
//! - `SCHEDULER_INDEX_SIZES` is `HarnessImpl::index_sizes()`.
//! - The `Counting` storage wraps `ControlledStorage` and delegates every Storage method, where upstream subclasses it.
//! - Task records and outcomes are compared as their JSON; a refusal's `String(error)` is its message.
//! - `harness.waitForIdle(context).catch(() => {})` and the `.then()` continuation of a wait are spawned on the test's
//!   runtime.

use std::collections::{HashMap, HashSet};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::Context;
use futures::FutureExt;
use futures::future::{BoxFuture, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::harness::define::define_extension;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AbortTaskResult, AnyTask, CommitValue, Conversation, ConversationCreateOptions, Extension,
    Harness, Registry, ToolRegistration, downcast_commit,
};
use pi_durable::session::keys::{ROOTS_KEY, owned_key};
use pi_durable::session::session::{ObservedCommit, SessionImpl};
use pi_durable::session::transaction::Transaction;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitChange, CommitResult, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, Cursor, DocumentAddress, DocumentPoint, DocumentQuery, DocumentRecord,
    EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker, NextTaskState, Page, PhaseHandler,
    Seq, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery,
    SubmissionRecord, TableCommitChange, Task, TaskDefinition, TaskId, TaskMigration, TaskOptions,
    TaskOwnership, TaskQuery, TaskRecord, TaskRuntime, Tx,
};
use pi_js::AbortReason;
use serde_json::{Value as JsonValue, json};

use crate::chat_support::wait_for;
use crate::harness_inbox::{draft, json_of};
use crate::session_support::{
    ControlledStorage, assert_match_object, context, flush, follow_commits, message, plain_error,
};
use crate::task_support::{
    Deferred, OpenTasksOptions, aborted, aborted_without_reason, completed, deferred, open_tasks,
    settled,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type JsonRuntime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// The gates of one test's tasks, how often each named phase ran, why refused waits were refused, and the runtimes
/// of running probes.
#[derive(Default)]
struct Gates {
    gates: Mutex<HashMap<String, Deferred>>,
    runs: Mutex<HashMap<String, usize>>,
    refusals: Mutex<HashMap<String, String>>,
    runtimes: Mutex<HashMap<String, JsonRuntime>>,
}

impl Gates {
    fn gate(&self, name: &str) -> Deferred {
        self.gates
            .lock()
            .entry(name.to_owned())
            .or_insert_with(deferred)
            .clone()
    }

    fn open(&self, name: &str) {
        self.gate(name).resolve(());
    }

    fn ran(&self, name: &str) -> usize {
        self.runs.lock().get(name).copied().unwrap_or(0)
    }

    fn count(&self, name: &str) {
        *self.runs.lock().entry(name.to_owned()).or_default() += 1;
    }

    fn runtime(&self, name: &str) -> JsonRuntime {
        self.runtimes
            .lock()
            .get(name)
            .cloned()
            .expect("a probe's runtime")
    }

    fn has_runtime(&self, name: &str) -> bool {
        self.runtimes.lock().contains_key(name)
    }
}

fn next(value: JsonValue) -> NextTaskState {
    serde_json::from_value(value).expect("a next task state")
}

/// `{ status: "terminal", outcome: { status: "completed", result } }`.
fn completed_with(result: JsonValue) -> NextTaskState {
    completed(result)
}

fn name_of(input: &JsonValue) -> String {
    input["name"].as_str().expect("a task name").to_owned()
}

/// `runtime.commit(() => state, ctx)`.
async fn commit_state(
    runtime: &JsonRuntime,
    state: NextTaskState,
    ctx: &Context,
) -> Result<(), AbortReason> {
    runtime
        .commit(
            Box::new(move |_tx, _current| async move { Ok(Some(state)) }.boxed()),
            ctx,
            None,
        )
        .await
}

/// An abort handler that ends the task `aborted`.
fn abort_aborted() -> Handler {
    Arc::new(|_task, runtime, ctx| {
        async move { commit_state(&runtime, aborted_without_reason(), &ctx).await }.boxed()
    })
}

/// An abort handler that does nothing.
fn abort_nothing() -> Handler {
    Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed())
}

fn definition(
    name: &str,
    version: u32,
    first: &str,
    phases: Vec<(&str, Handler)>,
    abort: Handler,
) -> TaskDefinition<JsonValue, JsonValue, JsonValue, ()> {
    let first = json!({ "phase": first });
    TaskDefinition {
        name: name.to_owned(),
        version,
        initial: Arc::new(move |_| Ok(first.clone())),
        phases: phases
            .into_iter()
            .map(|(name, handler)| (name.to_owned(), handler))
            .collect::<IndexMap<_, _>>(),
        abort,
        migrate: None,
        hooks: None,
    }
}

fn task(definition: TaskDefinition<JsonValue, JsonValue, JsonValue, ()>) -> JsonTask {
    define_task(definition).expect("a valid task")
}

/// Holds until its named gate opens, then completes; its abort handler ends it `aborted`.
fn hold(gates: &Arc<Gates>) -> JsonTask {
    let gates = gates.clone();
    task(definition(
        "gc.hold",
        1,
        "hold",
        vec![(
            "hold",
            Arc::new(move |task, runtime, ctx| {
                let gates = gates.clone();
                async move {
                    let name = name_of(&task.input);
                    gates.count(&name);
                    let gate = gates.gate(&name).promise;
                    futures::select! {
                        opened = gate.fuse() => opened?,
                        rejected = aborted::<()>(runtime.signal()).fuse() => rejected?,
                    }
                    commit_state(&runtime, completed(JsonValue::Null), &ctx).await
                }
                .boxed()
            }),
        )],
        abort_aborted(),
    ))
}

/// Commits its next phase, returns once `<name>.return` opens; the next phase counts its run and completes.
fn two_phases(gates: &Arc<Gates>) -> JsonTask {
    let (in_one, in_two) = (gates.clone(), gates.clone());
    task(definition(
        "gc.two-phases",
        1,
        "one",
        vec![
            (
                "one",
                Arc::new(move |task, runtime, ctx| {
                    let gates = in_one.clone();
                    async move {
                        commit_state(
                            &runtime,
                            next(json!({ "status": "running", "checkpoint": { "phase": "two" } })),
                            &ctx,
                        )
                        .await?;
                        let name = name_of(&task.input);
                        gates.gate(&format!("{name}.return")).promise.await
                    }
                    .boxed()
                }),
            ),
            (
                "two",
                Arc::new(move |task, runtime, ctx| {
                    let gates = in_two.clone();
                    async move {
                        gates.count(&format!("{}.two", name_of(&task.input)));
                        commit_state(&runtime, completed(JsonValue::Null), &ctx).await
                    }
                    .boxed()
                }),
            ),
        ],
        abort_aborted(),
    ))
}

/// Once its gate opens, waits on the task in its input; records why a refused wait was refused, then completes.
fn waits(gates: &Arc<Gates>) -> JsonTask {
    let gates = gates.clone();
    task(definition(
        "gc.waits",
        1,
        "wait",
        vec![
            (
                "wait",
                Arc::new(move |task, runtime, ctx| {
                    let gates = gates.clone();
                    async move {
                        let name = name_of(&task.input);
                        gates.gate(&name).promise.await?;
                        let on = runtime.memo("on", &ctx).await?;
                        let waiting = next(json!({
                            "status": "waiting",
                            "checkpoint": { "phase": "done" },
                            "on": [on],
                            "policy": "allSettled",
                        }));
                        if let Err(error) = commit_state(&runtime, waiting, &ctx).await {
                            gates.refusals.lock().insert(name, message(&error));
                            commit_state(&runtime, completed(JsonValue::Null), &ctx).await?;
                        }
                        Ok(())
                    }
                    .boxed()
                }),
            ),
            (
                "done",
                Arc::new(|_task, runtime, ctx| {
                    async move { commit_state(&runtime, completed(JsonValue::Null), &ctx).await }
                        .boxed()
                }),
            ),
        ],
        abort_aborted(),
    ))
}

/// `(await harness.getTask(id, context))?.state.status`.
async fn status(harness: &dyn Harness, id: TaskId) -> Option<String> {
    let record = harness.get_task(id, &context()).await.unwrap()?;
    Some(
        json_of(&record.state)["status"]
            .as_str()
            .unwrap()
            .to_owned(),
    )
}

/// `(await harness.waitForTask(id, context)).state.outcome.status`.
async fn outcome_status(harness: &dyn Harness, id: TaskId) -> String {
    let settled = harness.wait_for_task(id, &context()).await.unwrap();
    json_of(&settled.state)["outcome"]["status"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Stage a task record as is, the way only the scheduler and recovery write them.
fn set_task(tx: &dyn Tx, record: TaskRecord) -> Result<(), AbortReason> {
    tx.as_any()
        .downcast_ref::<Transaction>()
        .expect("a Session transaction")
        .set_task(record)
}

/// A commit through a conversation handle, its value taken back as `T`; the commit takes its place on the line at
/// the call.
fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, T> {
    let committing = conversation.commit(
        Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
        &context(),
        None,
    );
    async move { downcast_commit::<T>(committing.await.unwrap()).expect("the commit's value") }
        .boxed()
}

/// `conversation.commit((tx) => tx.createTask(task, input, { ownership: { kind: "conversation" } }))`.
fn create(
    conversation: &dyn Conversation,
    task: &JsonTask,
    input: JsonValue,
) -> BoxFuture<'static, TaskId> {
    let task = task.clone();
    commit(conversation, move |tx| {
        async move { tx.create_task(&task, input, conversation_owned()).await }.boxed()
    })
}

/// `root.commit((tx) => tx.appendEntry(root.id, { kind: "note" }))`.
fn append_note(conversation: &dyn Conversation) -> BoxFuture<'static, EntryId> {
    let id = conversation.id();
    commit(conversation, move |tx| {
        async move { Ok(tx.append_entry(id, EntryDraft::new("note")).await?.id) }.boxed()
    })
}

/// `{ ownership: { kind: "conversation" } }`.
fn conversation_owned() -> TaskOptions {
    TaskOptions::new(TaskOwnership::Conversation)
}

/// `{ ownership: { kind: "task", taskId } }`.
fn task_owned(task_id: TaskId) -> TaskOptions {
    TaskOptions::new(TaskOwnership::Task { task_id })
}

fn owned_by(task_id: TaskId) -> ConversationOwnership {
    ConversationOwnership::Task { task_id }
}

/// Upstream's `await flush()` where the Harness must make progress: its runtime is not the test's.
async fn settle() {
    flush().await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
}

/// `eventually()` over Harness reads, polled in real time.
#[track_caller]
fn eventually<F>(
    mut check: impl FnMut() -> F + Send + 'static,
) -> impl std::future::Future<Output = ()>
where
    F: std::future::Future<Output = bool> + Send + 'static,
{
    wait_for(
        move || -> BoxFuture<'static, bool> { check().boxed() },
        None,
    )
}

fn session_of(harness: &dyn Harness) -> Arc<SessionImpl> {
    harness_impl(harness).expect("a Harness").session().clone()
}

/// The IDs of the tasks every stored publication changed, as `followCommits` sees them.
fn published_tasks(
    harness: &dyn Harness,
    filter: impl Fn(&TaskRecord) -> bool + Send + Sync + 'static,
) -> Arc<Mutex<HashSet<TaskId>>> {
    let published: Arc<Mutex<HashSet<TaskId>>> = Arc::default();
    let kept = published.clone();
    let detach = follow_commits(&session_of(harness), move |publication, _context| {
        let ObservedCommit::Stored { changes, .. } = publication else {
            return;
        };
        for change in changes {
            if let CommitChange::Table(TableCommitChange::Task { value }) = change
                && filter(value)
            {
                kept.lock().insert(value.id);
            }
        }
    });
    // Followed until the Harness closes, as upstream never detaches.
    std::mem::forget(detach);
    published
}

/// `session.readOnLine(async () => { await session.touch(key); return created !== undefined && published.has(created) })`.
fn read_created_on_line(
    harness: &dyn Harness,
    key: String,
    created: Arc<Mutex<Option<TaskId>>>,
    published: Arc<Mutex<HashSet<TaskId>>>,
) -> BoxFuture<'static, Result<bool, AbortReason>> {
    let session = session_of(harness);
    let line = session.clone();
    line.read_on_line(move |_storage| {
        async move {
            if let Some(gate) = session.touch(&key) {
                gate.await?;
            }
            let created = *created.lock();
            Ok(created.is_some_and(|id| published.lock().contains(&id)))
        }
        .boxed()
    })
}

/// `conversation.commit(async (tx) => { created = await tx.createTask(Hold, { name }, ...); return created })`.
fn create_recording(
    conversation: &dyn Conversation,
    hold: &JsonTask,
    name: &str,
    created: Arc<Mutex<Option<TaskId>>>,
) -> BoxFuture<'static, TaskId> {
    let (hold, input) = (hold.clone(), json!({ "name": name }));
    commit(conversation, move |tx| {
        async move {
            let id = tx.create_task(&hold, input, conversation_owned()).await?;
            *created.lock() = Some(id);
            Ok(id)
        }
        .boxed()
    })
}

async fn open(
    storage: &Arc<ControlledStorage>,
    tasks: Vec<AnyTask>,
) -> crate::task_support::OpenedTasks {
    open_tasks(storage.clone(), tasks, OpenTasksOptions::default())
        .await
        .unwrap()
}

mod group_commit_scheduler_regions {
    use super::*;

    #[tokio::test]
    async fn holds_a_live_owner_whose_end_races_a_creation_below_its_ended_tasks_live_p_ended_b_and_a_empty_c()
     {
        let gates = Arc::new(Gates::default());
        let hold = hold(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![hold.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        let in_tree = hold.clone();
        let (p, b, a, c) = commit(root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(&in_tree, json!({ "name": "p" }), conversation_owned())
                    .await?;
                let b = tx
                    .create_task(&in_tree, json!({ "name": "b" }), task_owned(p))
                    .await?;
                let a = tx
                    .create_task(&in_tree, json!({ "name": "a" }), task_owned(b))
                    .await?;
                let c = tx.create_conversation(owned_by(a)).await?;
                Ok((p, b, a, c.id))
            }
            .boxed()
        })
        .await;
        gates.open("a");
        harness.wait_for_task(a, &context()).await.unwrap();
        gates.open("b");
        harness.wait_for_task(b, &context()).await.unwrap();
        // The creation of D in C is admitted and in flight when P commits its end.
        let held = storage.hold_commits();
        let c = harness.conversation(c, &context()).await.unwrap().unwrap();
        let creating = create(c.as_ref(), &hold, json!({ "name": "d" }));
        held.entered().await;
        // P's decision reads what the creation writes, so it waits for its publication, holding the line.
        gates.open("p");
        settle().await;
        held.release();
        let d = creating.await;
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move { status(harness.as_ref(), p).await.as_deref() == Some("completing") }
        })
        .await;
        gates.open("d");
        harness.wait_for_task(d, &context()).await.unwrap();
        assert_eq!(outcome_status(harness.as_ref(), p).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn holds_an_owner_whose_end_follows_a_creation_below_its_child_s_pending_end_live_p_ending_b_conversation_c()
     {
        let gates = Arc::new(Gates::default());
        let hold = hold(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![hold.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        let in_tree = hold.clone();
        let (p, b, c) = commit(root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(&in_tree, json!({ "name": "p" }), conversation_owned())
                    .await?;
                let b = tx
                    .create_task(&in_tree, json!({ "name": "b" }), task_owned(p))
                    .await?;
                let c = tx.create_conversation(owned_by(b)).await?;
                Ok((p, b, c.id))
            }
            .boxed()
        })
        .await;
        let c = harness.conversation(c, &context()).await.unwrap().unwrap();
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move { status(harness.as_ref(), b).await.as_deref() == Some("running") }
        })
        .await;
        // A call in flight, so what follows is admitted and stays unpublished, in this order.
        let held = storage.hold_commits();
        let blocker = append_note(root.as_ref());
        held.entered().await;
        // B ends; then D is created in C while B still shows live; then P ends.
        gates.open("b");
        settle().await;
        let creating = create(c.as_ref(), &hold, json!({ "name": "d" }));
        settle().await;
        gates.open("p");
        settle().await;
        held.release();
        blocker.await;
        let d = creating.await;
        // In line order D's creation precedes P's decision: P holds while D is live.
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move { status(harness.as_ref(), p).await.as_deref() == Some("completing") }
        })
        .await;
        assert_eq!(
            status(harness.as_ref(), d).await.as_deref(),
            Some("running")
        );
        gates.open("d");
        assert_eq!(outcome_status(harness.as_ref(), p).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_a_child_before_its_next_phase_when_its_owner_s_abort_mark_is_unpublished_at_its_step()
     {
        let gates = Arc::new(Gates::default());
        let (hold, two_phases) = (hold(&gates), two_phases(&gates));
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(
            &storage,
            vec![hold.clone().into(), two_phases.clone().into()],
        )
        .await
        .harness;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        let (owner, child) = commit(root.as_ref(), move |tx| {
            async move {
                let owner = tx
                    .create_task(&hold, json!({ "name": "o" }), conversation_owned())
                    .await?;
                let child = tx
                    .create_task(&two_phases, json!({ "name": "t" }), task_owned(owner))
                    .await?;
                Ok((owner, child))
            }
            .boxed()
        })
        .await;
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move {
                let Some(record) = harness.get_task(child, &context()).await.unwrap() else {
                    return false;
                };
                let state = json_of(&record.state);
                state["status"] == "running" && state["checkpoint"]["phase"] == "two"
            }
        })
        .await;
        let held = storage.hold_commits();
        let marking = harness.abort_task(owner, &context());
        held.entered().await;
        // The child's phase returns: its step reads the intent set, which the unpublished mark changes.
        gates.open("t.return");
        settle().await;
        assert_eq!(gates.ran("t.two"), 0);
        held.release();
        assert_eq!(marking.await.unwrap(), AbortTaskResult::Marked);
        assert_eq!(outcome_status(harness.as_ref(), child).await, "aborted");
        assert_eq!(outcome_status(harness.as_ref(), owner).await, "aborted");
        assert_eq!(gates.ran("t.two"), 0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn refuses_the_second_of_two_opposite_waits_admitted_behind_each_other() {
        let gates = Arc::new(Gates::default());
        let waits = waits(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![waits.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        let (x, y) = commit(root.as_ref(), move |tx| {
            async move {
                let x = tx
                    .create_task(&waits, json!({ "name": "x" }), conversation_owned())
                    .await?;
                let y = tx
                    .create_task(&waits, json!({ "name": "y" }), conversation_owned())
                    .await?;
                Ok((x, y))
            }
            .boxed()
        })
        .await;
        // Each waits on the other, named in a memo.
        commit(root.as_ref(), move |tx| {
            async move {
                // Every table read before the first write.
                let mut first = tx.task(x).await?.expect("a task");
                let mut second = tx.task(y).await?.expect("a task");
                first.memos = Some(json!({ "on": y }).as_object().unwrap().clone());
                second.memos = Some(json!({ "on": x }).as_object().unwrap().clone());
                set_task(tx, first)?;
                set_task(tx, second)
            }
            .boxed()
        })
        .await;
        harness.resume().unwrap();
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move {
                status(harness.as_ref(), x).await.as_deref() == Some("running")
                    && status(harness.as_ref(), y).await.as_deref() == Some("running")
            }
        })
        .await;
        let held = storage.hold_commits();
        gates.open("x");
        held.entered().await;
        gates.open("y");
        settle().await;
        held.release();
        harness.wait_for_task(y, &context()).await.unwrap();
        let refusal = gates.refusals.lock().get("y").cloned().unwrap_or_default();
        assert!(refusal.contains("wait cycle"), "{refusal}");
        assert!(!gates.refusals.lock().contains_key("x"));
        assert_eq!(outcome_status(harness.as_ref(), x).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn starts_no_invocation_on_a_reservation_before_the_reservation_is_published() {
        let gates = Arc::new(Gates::default());
        let hold = hold(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![hold.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &hold, json!({ "name": "r" })).await;
        // The reservation's write is in flight: a scheduler commit with writes is never delivered before it is
        // published.
        let held = storage.hold_commits();
        harness.resume().unwrap();
        held.entered().await;
        settle().await;
        assert_eq!(gates.ran("r"), 0);
        held.release();
        let watched = gates.clone();
        eventually(move || {
            let ran = watched.ran("r") == 1;
            async move { ran }
        })
        .await;
        assert_eq!(
            status(harness.as_ref(), id).await.as_deref(),
            Some("running")
        );
        gates.open("r");
        harness.wait_for_task(id, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    /// A version 2 task whose `migrate` counts its calls and does what `migrate` says.
    fn migrated(
        name: &str,
        migrations: &Arc<AtomicUsize>,
        fails: bool,
    ) -> (JsonTask, Arc<dyn Registry>) {
        let mut definition = definition(
            name,
            2,
            "hold",
            vec![(
                "hold",
                Arc::new(|_task, runtime, ctx| {
                    async move { commit_state(&runtime, completed(JsonValue::Null), &ctx).await }
                        .boxed()
                }),
            )],
            abort_nothing(),
        );
        let migrations = migrations.clone();
        definition.migrate = Some(Arc::new(move |input, checkpoint, _from| {
            migrations.fetch_add(1, Ordering::SeqCst);
            if fails {
                return Err(plain_error("cannot migrate"));
            }
            Ok(TaskMigration { input, checkpoint })
        }));
        let v2 = task(definition);
        let registry = create_registry::<ToolRegistration>();
        let mut extension = Extension::new("v2");
        extension.tasks = Some(vec![v2.clone().into()]);
        registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        (v2, registry)
    }

    #[tokio::test]
    async fn runs_a_migration_once_although_its_reservation_waits_for_an_unpublished_write_of_the_task()
     {
        let storage = Arc::new(ControlledStorage::new());
        let migrations = Arc::new(AtomicUsize::new(0));
        let (v2, registry) = migrated("gc.migrated", &migrations, false);
        let harness = open_tasks(
            storage.clone(),
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .unwrap()
        .harness;
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &v2, json!({ "name": "m" })).await;
        // Stored at version 1, and written again by a commit that is in flight when the reservation reads it.
        let held = storage.hold_commits();
        let writing = commit(root.as_ref(), move |tx| {
            async move {
                let mut record = tx.task(id).await?.expect("a task");
                record.version = 1;
                record.memos = Some(json!({ "touched": true }).as_object().unwrap().clone());
                set_task(tx, record)
            }
            .boxed()
        });
        held.entered().await;
        harness.resume().unwrap();
        settle().await;
        assert_eq!(migrations.load(Ordering::SeqCst), 0);
        held.release();
        writing.await;
        assert_eq!(outcome_status(harness.as_ref(), id).await, "completed");
        assert_eq!(migrations.load(Ordering::SeqCst), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_failed_migration_once_although_its_reservation_waits_for_an_unpublished_write_of_the_task()
     {
        let storage = Arc::new(ControlledStorage::new());
        let migrations = Arc::new(AtomicUsize::new(0));
        let (v2, registry) = migrated("gc.unmigratable", &migrations, true);
        let opened = open_tasks(
            storage.clone(),
            Vec::new(),
            OpenTasksOptions {
                registry: Some(registry),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .unwrap();
        let (harness, infos) = (opened.harness, opened.infos);
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &v2, json!({ "name": "m" })).await;
        let held = storage.hold_commits();
        let writing = commit(root.as_ref(), move |tx| {
            async move {
                let mut record = tx.task(id).await?.expect("a task");
                record.version = 1;
                set_task(tx, record)
            }
            .boxed()
        });
        held.entered().await;
        harness.resume().unwrap();
        settle().await;
        held.release();
        writing.await;
        let counted = migrations.clone();
        eventually(move || {
            let migrated = counted.load(Ordering::SeqCst) > 0;
            async move { migrated }
        })
        .await;
        settle().await;
        assert_eq!(migrations.load(Ordering::SeqCst), 1);
        assert_eq!(
            infos
                .lock()
                .iter()
                .filter(|info| info.kind() == "migration_failed")
                .count(),
            1
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_a_reader_of_the_roots_wait_for_a_creation_under_a_root_a_pending_end_would_unlist()
     {
        let gates = Arc::new(Gates::default());
        let hold = hold(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![hold.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        // Root R is listed for its last live task, T.
        let last = create(root.as_ref(), &hold, json!({ "name": "t" })).await;
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move { status(harness.as_ref(), last).await.as_deref() == Some("running") }
        })
        .await;
        let published = published_tasks(harness.as_ref(), |_| true);
        // T's end is in flight; a creation under R is admitted after it, while R still shows listed.
        let held = storage.hold_commits();
        gates.open("t");
        held.entered().await;
        let created: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let creating = create_recording(root.as_ref(), &hold, "d", created.clone());
        settle().await;
        // A reader of the roots on the line (global idle's key) waits until the creation is published too.
        let reading =
            read_created_on_line(harness.as_ref(), ROOTS_KEY.to_owned(), created, published);
        held.release();
        creating.await;
        assert!(reading.await.unwrap());
        gates.open("d");
        harness.wait_for_idle(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn walks_a_creation_s_memberships_past_an_ancestor_whose_pending_end_is_unpublished() {
        let gates = Arc::new(Gates::default());
        let hold = hold(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![hold.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        // Live P, in the root conversation, owns the empty conversation C.
        let in_tree = hold.clone();
        let (p, c) = commit(root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(&in_tree, json!({ "name": "p" }), conversation_owned())
                    .await?;
                let c = tx.create_conversation(owned_by(p)).await?;
                Ok((p, c.id))
            }
            .boxed()
        })
        .await;
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move { status(harness.as_ref(), p).await.as_deref() == Some("running") }
        })
        .await;
        let published = published_tasks(harness.as_ref(), |_| true);
        // P's end is in flight; a creation in C is admitted after it. Its chain must not stop at P, which shows live.
        let conversation = harness.conversation(c, &context()).await.unwrap().unwrap();
        let held = storage.hold_commits();
        gates.open("p");
        held.entered().await;
        let created: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let creating = create_recording(conversation.as_ref(), &hold, "d", created.clone());
        settle().await;
        let reading =
            read_created_on_line(harness.as_ref(), ROOTS_KEY.to_owned(), created, published);
        held.release();
        creating.await;
        assert!(reading.await.unwrap());
        gates.open("d");
        harness.wait_for_idle(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reserves_the_live_work_of_the_owner_above_an_ancestor_whose_end_is_pending_for_a_creation_below_it()
     {
        let gates = Arc::new(Gates::default());
        let hold = hold(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![hold.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        // Live G owns P, which owns the empty conversation C.
        let in_tree = hold.clone();
        let (g, p, c) = commit(root.as_ref(), move |tx| {
            async move {
                let g = tx
                    .create_task(&in_tree, json!({ "name": "g" }), conversation_owned())
                    .await?;
                let p = tx
                    .create_task(&in_tree, json!({ "name": "p" }), task_owned(g))
                    .await?;
                let c = tx.create_conversation(owned_by(p)).await?;
                Ok((g, p, c.id))
            }
            .boxed()
        })
        .await;
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move { status(harness.as_ref(), p).await.as_deref() == Some("running") }
        })
        .await;
        let published = published_tasks(harness.as_ref(), |_| true);
        // P's end is in flight; a creation in C is admitted after it, while P still shows live.
        let conversation = harness.conversation(c, &context()).await.unwrap().unwrap();
        let held = storage.hold_commits();
        gates.open("p");
        held.entered().await;
        let created: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let creating = create_recording(conversation.as_ref(), &hold, "d", created.clone());
        settle().await;
        // A reader of G's live work (as G's end decision is) waits until the creation is published too.
        let reading = read_created_on_line(harness.as_ref(), owned_key(g), created, published);
        held.release();
        creating.await;
        assert!(reading.await.unwrap());
        gates.open("d");
        gates.open("g");
        harness.wait_for_task(g, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_nodes_a_chain_load_installed_for_an_unpublished_creation_through_the_sweep()
    {
        let gates = Arc::new(Gates::default());
        let hold = hold(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let opened = open(&storage, vec![hold.clone().into()]).await;
        let root = opened.harness.root(&context(), None).await.unwrap();
        opened.harness.resume().unwrap();
        let in_tree = hold.clone();
        let (b, c) = commit(root.as_ref(), move |tx| {
            async move {
                let b = tx
                    .create_task(&in_tree, json!({ "name": "b" }), conversation_owned())
                    .await?;
                let c = tx.create_conversation(owned_by(b)).await?;
                Ok((b, c.id))
            }
            .boxed()
        })
        .await;
        gates.open("b");
        opened.harness.wait_for_task(b, &context()).await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        // After reopen, B and C's edge are known only once a chain load reads them.
        storage.reopen();
        let harness = open(&storage, vec![hold.clone().into()]).await.harness;
        let sizes = || harness_impl(harness.as_ref()).unwrap().index_sizes();
        assert_eq!(sizes().settled, 0);
        let c = harness.conversation(c, &context()).await.unwrap().unwrap();
        let held = storage.hold_commits();
        let creating = create(c.as_ref(), &hold, json!({ "name": "d" }));
        held.entered().await;
        // The admission loaded B; the sweep that load scheduled has run on the line since, and kept it.
        harness.wait_for_idle(&context()).await.unwrap();
        settle().await;
        assert_eq!(sizes().settled, 1);
        assert!(sizes().pins > 0);
        held.release();
        creating.await;
        // Published below a known chain: nothing is left to load, and no pin is left.
        assert_eq!(sizes().unloaded, 0);
        assert_eq!(sizes().pins, 0);
        let mut idle = pin!(maybe_done(harness.wait_for_idle(&context())));
        settle().await;
        assert!(!settled(idle.as_mut()).await);
        harness.resume().unwrap();
        gates.open("d");
        harness.wait_for_idle(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }
}

mod group_commit_records_a_decision_copies {
    use super::*;

    /// Holds until aborted, its runtime exposed; fails once its gate opens. Its abort handler holds too.
    fn probe(gates: &Arc<Gates>) -> JsonTask {
        let gates = gates.clone();
        task(definition(
            "gc.probe",
            1,
            "hold",
            vec![(
                "hold",
                Arc::new(move |task, runtime, ctx| {
                    let gates = gates.clone();
                    async move {
                        let name = name_of(&task.input);
                        gates.runtimes.lock().insert(name.clone(), runtime.clone());
                        let failing = gates.gate(&name).promise;
                        let signal = runtime.signal();
                        let fail = futures::select! {
                            opened = failing.fuse() => {
                                opened?;
                                true
                            }
                            _ = signal.wait().fuse() => false,
                        };
                        if !fail {
                            return Ok(());
                        }
                        commit_state(
                            &runtime,
                            next(json!({
                                "status": "terminal",
                                "outcome": { "status": "failed", "error": { "message": "gate" } },
                            })),
                            &ctx,
                        )
                        .await
                    }
                    .boxed()
                }),
            )],
            Arc::new(|_task, runtime, _ctx| {
                async move {
                    runtime.signal().wait().await;
                    Ok(())
                }
                .boxed()
            }),
        ))
    }

    /// Creates probes `x` and `y` and waits on them `failFast`.
    fn waiter(probe: &JsonTask) -> JsonTask {
        let probe = probe.clone();
        task(definition(
            "gc.fail-fast",
            1,
            "spawn",
            vec![
                (
                    "spawn",
                    Arc::new(move |task, runtime, ctx| {
                        let probe = probe.clone();
                        async move {
                            let id = task.id;
                            runtime
                                .commit(
                                    Box::new(move |tx, _current| {
                                        async move {
                                            let mut on = Vec::new();
                                            for name in ["x", "y"] {
                                                on.push(
                                                    tx.create_task(
                                                        &probe,
                                                        json!({ "name": name }),
                                                        task_owned(id),
                                                    )
                                                    .await?,
                                                );
                                            }
                                            Ok(Some(next(json!({
                                                "status": "waiting",
                                                "checkpoint": { "phase": "done" },
                                                "on": on,
                                                "policy": "failFast",
                                            }))))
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
                ),
                (
                    "done",
                    Arc::new(|_task, runtime, ctx| {
                        async move {
                            commit_state(&runtime, completed(JsonValue::Null), &ctx).await
                        }
                        .boxed()
                    }),
                ),
            ],
            Arc::new(|_task, runtime, _ctx| {
                async move {
                    runtime.signal().wait().await;
                    Ok(())
                }
                .boxed()
            }),
        ))
    }

    /// Advance probe `name` to `n = 1` while the mark-writing commit is in flight, and run a reconcile pass meanwhile.
    async fn race_mark(
        storage: &ControlledStorage,
        harness: &Arc<dyn Harness>,
        gates: &Gates,
        name: &str,
        mark: impl FnOnce() -> BoxFuture<'static, ()>,
    ) {
        let held_mark = storage.hold_commits();
        let marking = tokio::spawn(mark());
        held_mark.entered().await;
        let prepared = Arc::new(AtomicBool::new(false));
        let preparing = prepared.clone();
        let advancing = gates.runtime(name).commit(
            Box::new(move |_tx, _current| {
                async move {
                    preparing.store(true, Ordering::SeqCst);
                    Ok(Some(next(json!({
                        "status": "running",
                        "checkpoint": { "phase": "hold", "n": 1 },
                    }))))
                }
                .boxed()
            }),
            &context(),
            None,
        );
        let watched = prepared.clone();
        eventually(move || {
            let prepared = watched.load(Ordering::SeqCst);
            async move { prepared }
        })
        .await;
        settle().await;
        // Global idle schedules a reconcile pass, which reaches the line while both are unpublished.
        let idle = harness.wait_for_idle(&context());
        tokio::spawn(async move {
            let _ = idle.await;
        });
        settle().await;
        let held_advance = storage.hold_commits();
        held_mark.release();
        held_advance.entered().await;
        settle().await;
        held_advance.release();
        let (marked, advanced) = futures::join!(marking, advancing);
        marked.unwrap();
        advanced.unwrap();
        settle().await;
    }

    #[tokio::test]
    async fn marks_a_child_in_a_cascade_from_its_current_record_not_one_its_pending_commit_replaces()
     {
        let gates = Arc::new(Gates::default());
        let probe = probe(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![probe.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        let (parent, child) = commit(root.as_ref(), move |tx| {
            async move {
                let parent = tx
                    .create_task(&probe, json!({ "name": "p" }), conversation_owned())
                    .await?;
                let child = tx
                    .create_task(&probe, json!({ "name": "c" }), task_owned(parent))
                    .await?;
                Ok((parent, child))
            }
            .boxed()
        })
        .await;
        harness.resume().unwrap();
        let watched = gates.clone();
        eventually(move || {
            let has = watched.has_runtime("c");
            async move { has }
        })
        .await;
        settle().await;
        let aborting = harness.clone();
        race_mark(&storage, &harness, &gates, "c", move || {
            async move {
                aborting.abort_task(parent, &context()).await.unwrap();
            }
            .boxed()
        })
        .await;
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move {
                harness
                    .get_task(child, &context())
                    .await
                    .unwrap()
                    .is_some_and(|record| record.abort_requested)
            }
        })
        .await;
        let record = harness.get_task(child, &context()).await.unwrap().unwrap();
        assert_match_object(
            &json_of(&record.state),
            &json!({ "checkpoint": { "n": 1 } }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn marks_the_other_tasks_of_a_failfast_wait_from_their_current_records() {
        let gates = Arc::new(Gates::default());
        let probe = probe(&gates);
        let waiter = waiter(&probe);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![probe.clone().into(), waiter.clone().into()])
            .await
            .harness;
        let root = harness.root(&context(), None).await.unwrap();
        create(root.as_ref(), &waiter, JsonValue::Null).await;
        harness.resume().unwrap();
        let watched = gates.clone();
        eventually(move || {
            let has = watched.has_runtime("x") && watched.has_runtime("y");
            async move { has }
        })
        .await;
        settle().await;
        let y = gates.runtime("y").task_id();
        // X fails while its commit is in flight; the pass that marks Y runs while Y's own commit is pending.
        let failing = gates.clone();
        race_mark(&storage, &harness, &gates, "y", move || {
            async move {
                failing.open("x");
            }
            .boxed()
        })
        .await;
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move {
                harness
                    .get_task(y, &context())
                    .await
                    .unwrap()
                    .is_some_and(|record| record.abort_requested)
            }
        })
        .await;
        let record = harness.get_task(y, &context()).await.unwrap().unwrap();
        assert_match_object(
            &json_of(&record.state),
            &json!({ "checkpoint": { "n": 1 } }),
        );
        harness.close(&context()).await.unwrap();
    }
}

/// `ControlledStorage` counting the task records it reads.
struct Counting {
    inner: ControlledStorage,
    task_reads: AtomicUsize,
}

#[async_trait]
impl Storage for Counting {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.inner.commit(batches, receive, commit_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.inner.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.inner
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry_in(conversation_id, id, call_context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.inner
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
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.task_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.inner
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.inner
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.inner.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.inner.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.inner
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.inner.close(close_context).await
    }
}

mod group_commit_reads_on_the_line {
    use super::*;

    #[tokio::test]
    async fn reads_no_task_record_from_storage_for_more_live_and_awaited_tasks_than_the_record_cache_s_count()
     {
        let child = task(definition(
            "gc.child",
            1,
            "end",
            vec![(
                "end",
                Arc::new(|task, runtime, ctx| {
                    async move {
                        commit_state(&runtime, completed_with(json!(task.id)), &ctx).await
                    }
                    .boxed()
                }),
            )],
            abort_nothing(),
        ));
        let spawned = child.clone();
        let parent = task(definition(
            "gc.parent",
            1,
            "spawn",
            vec![
                (
                    "spawn",
                    Arc::new(move |task, runtime, ctx| {
                        let child = spawned.clone();
                        async move {
                            let id = task.id;
                            runtime
                                .commit(
                                    Box::new(move |tx, _current| {
                                        async move {
                                            let mut on = Vec::new();
                                            for _ in 0..300 {
                                                on.push(
                                                    tx.create_task(
                                                        &child,
                                                        JsonValue::Null,
                                                        task_owned(id),
                                                    )
                                                    .await?,
                                                );
                                            }
                                            Ok(Some(next(json!({
                                                "status": "waiting",
                                                "checkpoint": { "phase": "read", "on": on },
                                                "on": on,
                                                "policy": "allSettled",
                                            }))))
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
                ),
                (
                    "read",
                    Arc::new(|task, runtime, ctx| {
                        async move {
                            let on: Vec<TaskId> = serde_json::from_value(
                                json_of(&task.state)["checkpoint"]["on"].clone(),
                            )
                            .unwrap();
                            let outcomes = runtime.outcomes(&on, &ctx).await?;
                            let sum = outcomes
                                .iter()
                                .filter(|outcome| json_of(outcome)["status"] == "completed")
                                .count();
                            commit_state(&runtime, completed_with(json!(sum)), &ctx).await
                        }
                        .boxed()
                    }),
                ),
            ],
            abort_nothing(),
        ));
        let storage = Arc::new(Counting {
            inner: ControlledStorage::new(),
            task_reads: AtomicUsize::new(0),
        });
        let harness = open_tasks(
            storage.clone(),
            vec![parent.clone().into(), child.into()],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap()
        .harness;
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &parent, JsonValue::Null).await;
        storage.task_reads.store(0, Ordering::SeqCst);
        harness.resume().unwrap();
        let settled = harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            json_of(&settled.state)["outcome"],
            json!({ "status": "completed", "result": 300 })
        );
        // Each change of a live task, and the parent's read of the outcomes it waited on, finds the record in memory.
        assert_eq!(storage.task_reads.load(Ordering::SeqCst), 0);
        harness.close(&context()).await.unwrap();
    }
}

mod group_commit_outcomes_and_publication_through_the_harness {
    use super::*;

    #[tokio::test]
    async fn finds_the_submission_an_unpublished_commit_admitted_with_the_same_request_id() {
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, Vec::new()).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        let write = || {
            draft(
                json!({ "type": "write", "entry": { "kind": "note", "data": {} }, "requestId": "r1" }),
            )
        };
        let held = storage.hold_commits();
        let first = root.submit(write(), &context());
        held.entered().await;
        let second = root.submit(write(), &context());
        settle().await;
        held.release();
        let second = second.await.unwrap().id();
        assert_eq!(second, first.await.unwrap().id());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_a_wait_continuation_of_one_commit_before_the_next_commit_of_the_same_call_is_published()
     {
        let gates = Arc::new(Gates::default());
        let hold = hold(&gates);
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(&storage, vec![hold.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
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
        let one = create(root.as_ref(), &hold, json!({ "name": "one" })).await;
        let two = create(other.as_ref(), &hold, json!({ "name": "two" })).await;
        harness.resume().unwrap();
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move {
                status(harness.as_ref(), one).await.as_deref() == Some("running")
                    && status(harness.as_ref(), two).await.as_deref() == Some("running")
            }
        })
        .await;
        let ended = published_tasks(harness.as_ref(), |record| {
            json_of(&record.state)["status"] == "terminal"
        });
        // Both end in one call, behind a commit in flight.
        let held = storage.hold_commits();
        let blocker = append_note(root.as_ref());
        held.entered().await;
        let seen: Arc<Mutex<Option<bool>>> = Arc::default();
        let waiting = harness.wait_for_task(one, &context());
        let waited = {
            let (seen, ended) = (seen.clone(), ended.clone());
            tokio::spawn(async move {
                waiting.await.unwrap();
                *seen.lock() = Some(ended.lock().contains(&two));
            })
        };
        gates.open("one");
        settle().await;
        gates.open("two");
        settle().await;
        held.release();
        blocker.await;
        waited.await.unwrap();
        harness.wait_for_task(two, &context()).await.unwrap();
        assert_eq!(*seen.lock(), Some(false));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn signals_an_invocation_when_it_closes_during_a_call_in_flight_and_stores_that_call_before_storage_closes()
     {
        let storage = Arc::new(ControlledStorage::new());
        let signalled = deferred::<()>();
        let listens = {
            let signalled = signalled.clone();
            task(definition(
                "gc.listens",
                1,
                "wait",
                vec![(
                    "wait",
                    Arc::new(move |_task, runtime, _ctx| {
                        let signalled = signalled.clone();
                        async move {
                            if aborted::<()>(runtime.signal()).await.is_err() {
                                signalled.resolve(());
                            }
                            Ok(())
                        }
                        .boxed()
                    }),
                )],
                abort_nothing(),
            ))
        };
        let harness = open(&storage, vec![listens.clone().into()]).await.harness;
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &listens, JsonValue::Null).await;
        harness.resume().unwrap();
        let watched = harness.clone();
        eventually(move || {
            let harness = watched.clone();
            async move { status(harness.as_ref(), id).await.as_deref() == Some("running") }
        })
        .await;
        let held = storage.hold_commits();
        let entry = append_note(root.as_ref());
        held.entered().await;
        let mut closing = pin!(maybe_done(harness.close(&context())));
        signalled.promise.clone().await.unwrap();
        settle().await;
        assert!(!settled(closing.as_mut()).await);
        held.release();
        entry.await;
        closing.as_mut().await;
        closing.as_mut().take_output().unwrap().unwrap();
        storage.reopen();
        let reopened = open(&storage, vec![listens.into()]).await.harness;
        let conversation = reopened
            .conversation(root.id(), &context())
            .await
            .unwrap()
            .unwrap();
        let page = conversation
            .entries(
                EntryQuery {
                    conversation_id: root.id(),
                    min_entry_id: None,
                    max_entry_id: None,
                    order: None,
                },
                10,
                None,
                &context(),
            )
            .await
            .unwrap();
        assert!(page.items.iter().any(|item| item.kind == "note"));
        // Close wrote the task it stopped back as pending.
        assert_eq!(
            status(reopened.as_ref(), id).await.as_deref(),
            Some("pending")
        );
        reopened.close(&context()).await.unwrap();
    }
}
