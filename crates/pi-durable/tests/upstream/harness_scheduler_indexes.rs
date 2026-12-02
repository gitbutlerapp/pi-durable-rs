//! Port of packages/durable/test/harness-scheduler-indexes.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`). The gates, the owned tasks and the
//!   runtimes upstream keeps in module maps, cleared in `afterEach`, live in a [`Gates`] per test, which its tasks
//!   read, since Rust runs the tests of this binary in parallel.
//! - `(tx as { setTask }).setTask(...)` is `Transaction::set_task` through `commitWith` on the plain Session.
//! - `storage.commit` and `storage.conversation` replaced on a sqlite storage are [`Hooked`], which wraps a Storage and
//!   delegates every Storage method, calling its hooks first.
//! - `eventually()` polls in real time ([`wait_until`]), since the Harness core runs on its own runtime, and
//!   `settled()` gives that runtime 20 milliseconds first ([`settles`]).
//! - Temporary directories are `tempfile` directories that the tests keep until they end, where upstream removes them
//!   in `afterEach`.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;

use async_trait::async_trait;
use chord::context::Context;
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::{BoxFuture, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::harness::types::{AnyTask, CommitValue, Conversation, Harness, downcast_commit};
use pi_durable::session::session::create_session;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitResult, ConversationId, ConversationOwnership, ConversationQuery, ConversationRecord,
    Cursor, DocumentAddress, DocumentPoint, DocumentQuery, DocumentRecord, EntryId, EntryQuery,
    EntryRecord, HeadMarker, Page, PhaseHandler, Seq, Session, Storage, StorageWrite,
    StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, TaskRuntime, Tx,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::chat_support::wait_for;
use crate::harness_inbox::{json_of, sqlite};
use crate::session_support::{change, context, message, tx_change};
use crate::task_support::{
    Deferred, OpenTasksOptions, aborted, aborted_without_reason, completed, deferred, open_tasks,
    settled,
};

pub(crate) type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type JsonRuntime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;

/// The gates of one test's tasks, what `ownedTasks()` returned to each run of a `Probe`, by its name, and the runtime
/// of its last run.
#[derive(Default)]
struct Gates {
    gates: Mutex<HashMap<String, Deferred<()>>>,
    owned: Mutex<HashMap<String, Vec<TaskId>>>,
    runtimes: Mutex<HashMap<String, JsonRuntime>>,
}

impl Gates {
    fn gate(&self, name: &str) -> Deferred<()> {
        self.gates
            .lock()
            .entry(name.to_owned())
            .or_insert_with(deferred)
            .clone()
    }

    fn open(&self, name: &str) {
        self.gate(name).resolve(());
    }

    fn clear(&self) {
        self.gates.lock().clear();
        self.owned.lock().clear();
        self.runtimes.lock().clear();
    }
}

pub(crate) fn phases(
    name: &str,
    handler: PhaseHandler<JsonValue, JsonValue, JsonValue, ()>,
) -> IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> {
    let mut phases = IndexMap::new();
    phases.insert(name.to_owned(), handler);
    phases
}

/// An abort handler that ends the task `aborted`.
pub(crate) fn abort_aborted() -> PhaseHandler<JsonValue, JsonValue, JsonValue, ()> {
    Arc::new(|_task, runtime, ctx| {
        async move {
            runtime
                .commit(
                    Box::new(|_tx, _current| async { Ok(Some(aborted_without_reason())) }.boxed()),
                    &ctx,
                    None,
                )
                .await
        }
        .boxed()
    })
}

/// Commit the completed outcome.
pub(crate) async fn complete(runtime: &JsonRuntime, ctx: &Context) -> Result<(), AbortReason> {
    runtime
        .commit(
            Box::new(|_tx, _current| async { Ok(Some(completed(JsonValue::Null))) }.boxed()),
            ctx,
            None,
        )
        .await
}

pub(crate) fn name_of(input: &JsonValue) -> String {
    input["name"].as_str().expect("a task name").to_owned()
}

/// `Promise.race([gate.promise, aborted(runtime.signal)])`: waits until `gate` opens, and rejects with the signal's
/// reason once the runtime's signal aborts first, so an abort ends the phase with that error.
pub(crate) async fn opened(gate: Deferred<()>, runtime: &JsonRuntime) -> Result<(), AbortReason> {
    futures::select! {
        opened = gate.promise.fuse() => opened,
        rejected = aborted::<()>(runtime.signal()).fuse() => rejected,
    }
}

/// The tasks of one test, reading its gates.
struct Tasks {
    gates: Arc<Gates>,
    hold: JsonTask,
    probe: JsonTask,
}

fn tasks() -> Tasks {
    let gates = Arc::new(Gates::default());
    // Holds until its gate opens, then completes; its abort handler ends it `aborted`.
    let hold = {
        let gates = gates.clone();
        define_task(TaskDefinition {
            name: "test.index.hold".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "hold" }))),
            phases: phases(
                "hold",
                Arc::new(move |task, runtime, ctx| {
                    let gate = gates.gate(&name_of(&task.input));
                    async move {
                        opened(gate, &runtime).await?;
                        complete(&runtime, &ctx).await
                    }
                    .boxed()
                }),
            ),
            abort: abort_aborted(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    };
    // Records its owned tasks once its `look` gate opens, then holds until its own gate opens.
    let probe = {
        let gates = gates.clone();
        define_task(TaskDefinition {
            name: "test.index.probe".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "look" }))),
            phases: phases(
                "look",
                Arc::new(move |task, runtime, ctx| {
                    let gates = gates.clone();
                    async move {
                        let name = name_of(&task.input);
                        gates.runtimes.lock().insert(name.clone(), runtime.clone());
                        opened(gates.gate(&format!("look.{name}")), &runtime).await?;
                        let owned = runtime.owned_tasks(&ctx).await?;
                        gates
                            .owned
                            .lock()
                            .insert(name.clone(), owned.iter().map(|record| record.id).collect());
                        opened(gates.gate(&name), &runtime).await?;
                        complete(&runtime, &ctx).await
                    }
                    .boxed()
                }),
            ),
            abort: abort_aborted(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    };
    Tasks { gates, hold, probe }
}

/// `{ ownership: { kind: "conversation" } }`.
pub(crate) fn conversation_owned() -> TaskOptions {
    TaskOptions::new(TaskOwnership::Conversation)
}

/// `{ ownership: { kind: "conversation" }, conversationId }`.
pub(crate) fn in_conversation(conversation_id: ConversationId) -> TaskOptions {
    let mut options = TaskOptions::new(TaskOwnership::Conversation);
    options.conversation_id = Some(conversation_id);
    options
}

/// `{ ownership: { kind: "task", taskId } }`.
pub(crate) fn task_owned(task_id: TaskId) -> TaskOptions {
    TaskOptions::new(TaskOwnership::Task { task_id })
}

/// A commit through a conversation handle, its value taken back as `T`.
pub(crate) async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> T {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await
        .unwrap();
    downcast_commit::<T>(value).expect("the commit's value")
}

/// Poll `check` in real time until it holds.
#[track_caller]
pub(crate) fn wait_until<F, Fut>(check: F) -> impl std::future::Future<Output = ()>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = bool> + Send + 'static,
{
    wait_for(
        move || -> BoxFuture<'static, bool> { check().boxed() },
        None,
    )
}

/// The task's committed state as JSON.
pub(crate) async fn status(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let record = harness
        .get_task(id, &context())
        .await
        .unwrap()
        .expect("a task");
    json_of(&record.state)
}

/// Wait until the task's committed state has `status`.
pub(crate) fn status_is(
    harness: &Arc<dyn Harness>,
    id: TaskId,
    expected: &'static str,
) -> impl std::future::Future<Output = ()> {
    let harness = harness.clone();
    wait_until(move || {
        let harness = harness.clone();
        async move { status(harness.as_ref(), id).await["status"] == expected }
    })
}

/// `(await harness.waitForTask(id, context)).state.outcome.status`.
pub(crate) async fn outcome_status(harness: &dyn Harness, id: TaskId) -> String {
    let settled = harness.wait_for_task(id, &context()).await.unwrap();
    json_of(&settled.state)["outcome"]["status"]
        .as_str()
        .expect("an outcome status")
        .to_owned()
}

/// Whether the future settles while pending work flushes.
pub(crate) async fn settles<T>(future: BoxFuture<'static, T>) -> bool {
    let mut future = pin!(maybe_done(future));
    // A flush of the test runtime does not wait for the Harness's own runtime: give it time to decide.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    settled(future.as_mut()).await
}

pub(crate) fn temp_path(prefix: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::Builder::new().prefix(prefix).tempdir().unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

fn sqlite_path() -> (tempfile::TempDir, std::path::PathBuf) {
    temp_path("pi-durable-indexes-")
}

/// A hook on a read: `None` to go on, or a future to wait for first.
pub(crate) type ReadHook<K> = Arc<dyn Fn(K) -> Option<BoxFuture<'static, ()>> + Send + Sync>;

/// A hook that sees the batches of a commit.
pub(crate) type CommitHook = Arc<dyn Fn(&[Vec<StorageWrite>]) + Send + Sync>;

/// A hook that sees the query of a submission scan.
pub(crate) type ScanHook = Arc<dyn Fn(&SubmissionQuery) + Send + Sync>;

/// A Storage that delegates every method, calling its hooks first, where upstream replaces the method on the storage.
pub(crate) struct Hooked {
    pub inner: Arc<dyn Storage>,
    pub commit: Option<CommitHook>,
    pub conversation: Option<ReadHook<ConversationId>>,
    pub task: Option<ReadHook<TaskId>>,
    pub scan_submissions: Option<ScanHook>,
}

impl Hooked {
    pub fn new(inner: Arc<dyn Storage>) -> Self {
        Self {
            inner,
            commit: None,
            conversation: None,
            task: None,
            scan_submissions: None,
        }
    }
}

#[async_trait]
impl Storage for Hooked {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        if let Some(hook) = &self.commit {
            hook(batches);
        }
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
        if let Some(wait) = self.conversation.as_ref().and_then(|hook| hook(id)) {
            wait.await;
        }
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
        if let Some(wait) = self.task.as_ref().and_then(|hook| hook(id)) {
            wait.await;
        }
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
        if let Some(hook) = &self.scan_submissions {
            hook(query);
        }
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

async fn open_harness(t: &Tasks, storage: Arc<dyn Storage>) -> Arc<dyn Harness> {
    open_tasks(
        storage,
        vec![
            AnyTask::from(t.hold.clone()),
            AnyTask::from(t.probe.clone()),
        ],
        OpenTasksOptions::default(),
    )
    .await
    .unwrap()
    .harness
}

mod scheduler_indexes {
    use super::*;

    #[tokio::test]
    async fn takes_a_cascade_s_reason_from_the_nearest_cancelling_owner() {
        // top (abort requested) -> middle (restart-marked) -> leaf: the leaf gets middle's `restart` first, as the
        // nearest cancelling owner, and the request only once middle carries it.
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let session = create_session(sqlite(&path).await, None);
        let hold = t.hold.clone();
        let (top, middle, leaf) = session
            .commit(
                tx_change(move |tx| {
                    async move {
                        let conversation = tx
                            .create_conversation(ConversationOwnership::Ownerless)
                            .await?;
                        let top = tx
                            .create_task(
                                &hold,
                                json!({ "name": "top" }),
                                in_conversation(conversation.id),
                            )
                            .await?;
                        let middle = tx
                            .create_task(&hold, json!({ "name": "middle" }), task_owned(top))
                            .await?;
                        let leaf = tx
                            .create_task(&hold, json!({ "name": "leaf" }), task_owned(middle))
                            .await?;
                        Ok((top, middle, leaf))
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
                        let mut top = tx.task(top).await?.expect("top");
                        let mut middle = tx.task(middle).await?.expect("middle");
                        top.abort_requested = true;
                        tx.set_task(top)?;
                        middle.abort_requested = true;
                        middle.abort_reason = Some(
                            serde_json::from_value(json!("restart")).expect("an abort reason"),
                        );
                        tx.set_task(middle)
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
        // Record every mark of the leaf, in commit order.
        let reasons: Arc<Mutex<Vec<Option<JsonValue>>>> = Arc::default();
        let mut storage = Hooked::new(sqlite(&path).await);
        let recorded = reasons.clone();
        storage.commit = Some(Arc::new(move |batches| {
            for write in batches.iter().flatten() {
                if let StorageWrite::Task { value } = write
                    && value.id == leaf
                    && value.abort_requested
                {
                    recorded
                        .lock()
                        .push(value.abort_reason.as_ref().map(json_of));
                }
            }
        }));
        let harness = open_harness(&t, Arc::new(storage)).await;
        harness.resume().unwrap();
        for id in [leaf, middle, top] {
            harness.wait_for_task(id, &context()).await.unwrap();
        }
        assert_eq!(
            reasons.lock().first().cloned().flatten(),
            Some(json!("restart"))
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn finalizes_a_chain_of_held_owners_in_the_commit_that_frees_the_last_one() {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let mut storage = Hooked::new(sqlite(&path).await);
        // The commit, by count, that wrote each terminal record.
        let ended_in: Arc<Mutex<HashMap<TaskId, usize>>> = Arc::default();
        let commits = Arc::new(Mutex::new(0usize));
        let (recorded, counted) = (ended_in.clone(), commits.clone());
        storage.commit = Some(Arc::new(move |batches| {
            for writes in batches {
                let mut commits = counted.lock();
                *commits += 1;
                for write in writes {
                    if let StorageWrite::Task { value } = write
                        && json_of(&value.state)["status"] == "terminal"
                    {
                        recorded.lock().insert(value.id, *commits);
                    }
                }
            }
        }));
        let harness = open_harness(&t, Arc::new(storage)).await;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        let hold = t.hold.clone();
        let (top, middle, leaf) = commit(root.as_ref(), move |tx| {
            async move {
                let top = tx
                    .create_task(&hold, json!({ "name": "top" }), conversation_owned())
                    .await?;
                let middle = tx
                    .create_task(&hold, json!({ "name": "middle" }), task_owned(top))
                    .await?;
                let leaf = tx
                    .create_task(&hold, json!({ "name": "leaf" }), task_owned(middle))
                    .await?;
                Ok((top, middle, leaf))
            }
            .boxed()
        })
        .await;
        t.gates.open("top");
        t.gates.open("middle");
        status_is(&harness, top, "completing").await;
        status_is(&harness, middle, "completing").await;
        t.gates.open("leaf");
        assert_eq!(outcome_status(harness.as_ref(), top).await, "completed");
        // Both owners end in one finalize commit, after the leaf's.
        let ended_in = ended_in.lock().clone();
        assert_eq!(ended_in.get(&middle), ended_in.get(&top));
        assert!(ended_in[&middle] > ended_in[&leaf]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_scope_busy_after_reopen_for_work_below_an_ended_task_whose_chain_is_not_loaded_yet()
     {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let harness = open_harness(&t, sqlite(&path).await).await;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        // root conversation -> owner (ends) -> conversation C -> inner (created after owner ended), as a subagent
        // call's.
        let hold = t.hold.clone();
        let (owner, child) = commit(root.as_ref(), move |tx| {
            async move {
                let owner = tx
                    .create_task(&hold, json!({ "name": "owner" }), conversation_owned())
                    .await?;
                let child = tx
                    .create_conversation(ConversationOwnership::Task { task_id: owner })
                    .await?;
                Ok((owner, child.id))
            }
            .boxed()
        })
        .await;
        t.gates.open("owner");
        harness.wait_for_task(owner, &context()).await.unwrap();
        let conversation = harness
            .conversation(child, &context())
            .await
            .unwrap()
            .expect("conversation C");
        let hold = t.hold.clone();
        let inner = commit(conversation.as_ref(), move |tx| {
            async move {
                tx.create_task(&hold, json!({ "name": "inner" }), conversation_owned())
                    .await
            }
            .boxed()
        })
        .await;
        harness.close(&context()).await.unwrap();
        t.gates.clear();
        // Hold the read of C's record, so the chain above `inner` stays unloaded while idle is decided.
        let mut storage = Hooked::new(sqlite(&path).await);
        let held = deferred::<()>();
        let holding = held.clone();
        storage.conversation = Some(Arc::new(move |id| {
            (id == child).then(|| {
                let promise = holding.promise.clone();
                async move {
                    let _ = promise.await;
                }
                .boxed()
            })
        }));
        let harness = open_harness(&t, Arc::new(storage)).await;
        // A task whose chain is not loaded counts as inside every scope. (The held read blocks the Session line, so
        // the root handle comes after.)
        assert!(!settles(harness.wait_for_idle(&context())).await);
        held.resolve(());
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        t.gates.open("inner");
        harness.wait_for_task(inner, &context()).await.unwrap();
        root.wait_for_idle(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }
}

mod taskruntime_ownedtasks {
    use super::*;

    #[tokio::test]
    async fn lists_the_live_tasks_a_task_owns_directly_in_id_order_also_after_a_reopen() {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let harness = open_harness(&t, sqlite(&path).await).await;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        // The probe owns: two held tasks, one that ends, a grandchild below the first, and a conversation with a task.
        let (hold, probe) = (t.hold.clone(), t.probe.clone());
        let (_probe, first, ends, second) = commit(root.as_ref(), move |tx| {
            async move {
                let probe = tx
                    .create_task(&probe, json!({ "name": "probe" }), conversation_owned())
                    .await?;
                let first = tx
                    .create_task(&hold, json!({ "name": "first" }), task_owned(probe))
                    .await?;
                let ends = tx
                    .create_task(&hold, json!({ "name": "ends" }), task_owned(probe))
                    .await?;
                let second = tx
                    .create_task(&hold, json!({ "name": "second" }), task_owned(probe))
                    .await?;
                tx.create_task(&hold, json!({ "name": "grandchild" }), task_owned(first))
                    .await?;
                let child = tx
                    .create_conversation(ConversationOwnership::Task { task_id: probe })
                    .await?;
                tx.create_task(
                    &hold,
                    json!({ "name": "inside" }),
                    in_conversation(child.id),
                )
                .await?;
                Ok((probe, first, ends, second))
            }
            .boxed()
        })
        .await;
        t.gates.open("ends");
        harness.wait_for_task(ends, &context()).await.unwrap();
        // The first ends too, but holds its outcome as `completing` while its grandchild runs: still live, so listed.
        t.gates.open("first");
        status_is(&harness, first, "completing").await;
        t.gates.open("look.probe");
        let gates = t.gates.clone();
        wait_until(move || {
            let found = gates.owned.lock().contains_key("probe");
            async move { found }
        })
        .await;
        assert_eq!(t.gates.owned.lock()["probe"], vec![first, second]);
        harness.close(&context()).await.unwrap();

        // After a reopen the rerun sees the same tasks, which an earlier invocation created.
        t.gates.clear();
        let harness = open_harness(&t, sqlite(&path).await).await;
        harness.resume().unwrap();
        t.gates.open("look.probe");
        let gates = t.gates.clone();
        wait_until(move || {
            let found = gates.owned.lock().contains_key("probe");
            async move { found }
        })
        .await;
        assert_eq!(t.gates.owned.lock()["probe"], vec![first, second]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_once_its_invocation_has_ended() {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let harness = open_harness(&t, sqlite(&path).await).await;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        let probe_task = t.probe.clone();
        let probe = commit(root.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &probe_task,
                    json!({ "name": "probe" }),
                    conversation_owned(),
                )
                .await
            }
            .boxed()
        })
        .await;
        let gates = t.gates.clone();
        wait_until(move || {
            let found = gates.runtimes.lock().contains_key("probe");
            async move { found }
        })
        .await;
        let runtime = t.gates.runtimes.lock()["probe"].clone();
        // Aborting joins the run invocation, which has ended by then.
        harness.abort_task(probe, &context()).await.unwrap();
        let error = runtime
            .owned_tasks(&context())
            .await
            .expect_err("the invocation has ended");
        assert!(message(&error).contains("invocation has ended"), "{error}");
        harness.close(&context()).await.unwrap();
    }
}
