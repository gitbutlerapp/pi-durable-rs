//! Port of packages/durable/test/harness-idle-scopes.test.ts at upstream 0b251093e.
//!
//! Idle checks without per-commit scans: a task change settles only the conversations above it (idle waiters and kept
//! context ranges), expiry runs oldest first from an ordered index, and `wake()` reads only sleeping tasks while work
//! is active. Every case checks the incremental idle state against a full recompute (`SCHEDULER_IDLE_STATE`).
//!
//! Deviations from upstream:
//! - `gates` and `reads` belong to each test ([`Names`]), and `Work` closes over them: Rust tests run at the same time
//!   on several threads, where upstream clears module-level maps in `afterEach`.
//! - `SCHEDULER_IDLE_STATE` is `HarnessImpl::idle_state`; `toMatchObject` on it compares its JSON, with upstream's
//!   camelCase keys ([`assert_idle`]).
//! - The storage that counts the entry rows each scan returns is a `Storage` wrapper ([`CountingStorage`]), not a
//!   Proxy.
//! - `declineBackground` arms foreground timers with `native_timer`, the port's `setTimeout`.
//! - Promises upstream starts and checks later (`waitForIdle()` results) are spawned on the test's runtime, so they
//!   run on as a promise does, and checked with `settled()` as pinned `MaybeDone` futures.
//! - `seeded()` computes in `f64`, as JavaScript does, so it gives upstream's sequence.

use std::collections::HashMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::Context;
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::{BoxFuture, MaybeDone, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_durable::harness::define::define_extension;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::scheduler::IdleState;
use pi_durable::harness::types::{
    AnyTask, CommitValue, Conversation, ConversationCreateOptions, Extension, Harness,
    HarnessModels, HarnessOptions, HarnessSettings, HarnessSettingsSource, ToolRegistration, Wake,
    downcast_commit,
};
use pi_durable::signals::{SignalDefinition, SignalToken, define_signal};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::timers::native_timer;
use pi_durable::types::{
    CommitResult, ConversationId, ConversationOwnership, ConversationQuery, ConversationRecord,
    Cursor, DocumentAddress, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, DraftHead,
    EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker, NextTaskState, Page, PhaseHandler,
    ROOT_CONVERSATION_ID, Seq, SetTimer, Storage, StorageWrite, StoredDocument, StoredEntry,
    SubmissionId, SubmissionQuery, SubmissionRecord, Task, TaskDefinition, TaskId, TaskOptions,
    TaskOwnership, TaskQuery, TaskRecord, TaskRuntime, TaskStatus, Tx,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj};
use serde_json::json;

use crate::session_support::{ControlledStorage, assert_match_object, context, flush};
use crate::task_support::{
    Deferred, OpenTasksOptions, aborted, aborted_without_reason, completed, deferred, eventually,
    open_tasks, settled,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// The deferreds of one test by task name: `gates` hold a `Work` task until opened, and `reads` resolve once the
/// named task's context read returned.
#[derive(Default)]
struct Names {
    gates: Mutex<HashMap<String, Deferred<()>>>,
    reads: Mutex<HashMap<String, Deferred<()>>>,
}

fn named(map: &Mutex<HashMap<String, Deferred<()>>>, name: &str) -> Deferred<()> {
    map.lock()
        .entry(name.to_owned())
        .or_insert_with(deferred)
        .clone()
}

fn handler<F, Fut>(f: F) -> Handler
where
    F: Fn(TaskRecord, Runtime, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), AbortReason>> + Send + 'static,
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

fn abort_handler() -> Handler {
    handler(|_task, runtime, ctx| async move {
        commit_next(&runtime, &ctx, aborted_without_reason()).await
    })
}

fn define(name: &str, phases: Vec<(&str, Handler)>) -> JsonTask {
    let phases: IndexMap<String, Handler> = phases
        .into_iter()
        .map(|(name, handler)| (name.to_owned(), handler))
        .collect();
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases,
        abort: abort_handler(),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

const WORK: &str = "test.idle.work";

/// Reads the context of conversation `read` (when given), then holds until its gate opens and completes; its abort
/// handler ends it `aborted`.
fn work_task(names: &Arc<Names>) -> JsonTask {
    let names = names.clone();
    define(
        WORK,
        vec![(
            "run",
            handler(move |task, runtime, ctx| {
                let names = names.clone();
                async move {
                    let name = task.input["name"].as_str().unwrap().to_owned();
                    if let Some(read) = task.input.get("read").and_then(JsonValue::as_u64) {
                        runtime.context(ConversationId(read), &ctx, None).await?;
                        named(&names.reads, &name).resolve(());
                    }
                    let gate = named(&names.gates, &name).promise;
                    tokio::select! {
                        opened = gate => opened?,
                        rejected = aborted::<()>(runtime.signal()) => rejected?,
                    }
                    commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                }
            }),
        )],
    )
}

fn wake_signal() -> SignalToken {
    define_signal(SignalDefinition {
        name: "test.idle.wake".to_owned(),
        version: 1,
        schema: obj(Vec::<(String, Property)>::new()).typed::<JsonValue>(),
        migrate: None,
    })
    .expect("a valid signal")
}

/// Reads the context of conversation `read`, then parks on `Wake` until a delivery, and completes.
fn parker_task() -> JsonTask {
    define(
        "test.idle.parker",
        vec![
            (
                "run",
                handler(|task, runtime, ctx| async move {
                    let read = task.input["read"].as_u64().unwrap();
                    runtime.context(ConversationId(read), &ctx, None).await?;
                    commit_next(
                        &runtime,
                        &ctx,
                        NextTaskState::Sleeping {
                            checkpoint: json!({ "phase": "woke" }),
                            until: None,
                            signals: Some(vec![wake_signal().key("go").unwrap()]),
                        },
                    )
                    .await
                }),
            ),
            (
                "woke",
                handler(|_task, runtime, ctx| async move {
                    commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                }),
            ),
        ],
    )
}

/// Reads the context of conversation `read`, then sleeps until `until`, on `Wake` too when `signal`, reads the context
/// again once woken, and completes. For the app's tests of its patch change 5 ([`app_context_retention`]).
fn deadline_parker_task() -> JsonTask {
    define(
        "test.idle.deadline-parker",
        vec![
            (
                "run",
                handler(|task, runtime, ctx| async move {
                    let read = task.input["read"].as_u64().unwrap();
                    runtime.context(ConversationId(read), &ctx, None).await?;
                    let signal = task.input["signal"].as_bool().unwrap();
                    commit_next(
                        &runtime,
                        &ctx,
                        NextTaskState::Sleeping {
                            checkpoint: json!({ "phase": "woke" }),
                            until: task.input["until"].as_f64(),
                            signals: signal.then(|| vec![wake_signal().key("go").unwrap()]),
                        },
                    )
                    .await
                }),
            ),
            (
                "woke",
                handler(|task, runtime, ctx| async move {
                    let read = task.input["read"].as_u64().unwrap();
                    runtime.context(ConversationId(read), &ctx, None).await?;
                    commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                }),
            ),
        ],
    )
}

fn idle_state(harness: &dyn Harness) -> IdleState {
    harness_impl(harness).expect("a Harness").idle_state()
}

/// `expect(idleState(harness)).toMatchObject(expected)`.
#[track_caller]
fn assert_idle(harness: &dyn Harness, expected: JsonValue) {
    let state = idle_state(harness);
    assert_match_object(
        &json!({
            "contexts": state.contexts,
            "contextBytes": state.context_bytes,
            "idleContexts": state.idle_contexts,
            "idleMismatches": state.idle_mismatches,
            "fullIdleChecks": state.full_idle_checks,
        }),
        &expected,
    );
}

/// Background timers declined, as Cloudflare Workers do; foreground ones on `setTimeout`.
fn decline_background() -> SetTimer {
    Arc::new(|callback, delay_ms, options| {
        if options.background {
            return Ok(None);
        }
        Ok(Some(native_timer(callback, delay_ms, options)))
    })
}

/// MemoryStorage counting the entry rows each scan returns, in all and per conversation.
#[derive(Default)]
struct CountingStorage {
    memory: MemoryStorage,
    rows: AtomicUsize,
    /// The rows per conversation, for the app's tests of its patch change 5 ([`app_context_retention`]).
    scanned: Mutex<HashMap<ConversationId, usize>>,
}

#[async_trait]
impl Storage for CountingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.memory.commit(batches, receive, commit_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.memory.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.memory.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.memory.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.memory
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.memory.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.memory
            .entry_in(conversation_id, id, call_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.memory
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
        let page = self
            .memory
            .scan_entries(query, limit, cursor, call_context)
            .await?;
        self.rows.fetch_add(page.items.len(), Ordering::SeqCst);
        *self
            .scanned
            .lock()
            .entry(query.conversation_id)
            .or_default() += page.items.len();
        Ok(page)
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.memory.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.memory
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.memory.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.memory
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.memory
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.memory.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.memory.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.memory
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.memory.close(close_context).await
    }
}

/// A number a test changes while the Harness reads it, such as its clock.
#[derive(Clone)]
struct Cell(Arc<Mutex<f64>>);

impl Cell {
    fn new(value: f64) -> Self {
        Self(Arc::new(Mutex::new(value)))
    }

    fn set(&self, value: f64) {
        *self.0.lock() = value;
    }

    fn get(&self) -> f64 {
        *self.0.lock()
    }
}

/// The options of [`open`].
#[derive(Default)]
struct OpenOptions {
    clock: Option<Cell>,
    retention: Option<Cell>,
    timers: bool,
    /// `settings.contextRetentionBytes`, for the app's tests of its patch change 5 ([`app_context_retention`]).
    bytes: Option<f64>,
}

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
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

/// Options of a task the conversation `conversation_id` owns.
fn in_conversation(conversation_id: ConversationId) -> TaskOptions {
    let mut options = TaskOptions::new(TaskOwnership::Conversation);
    options.conversation_id = Some(conversation_id);
    options
}

/// Options of a task the task `task_id` owns.
fn owned_by(task_id: TaskId) -> TaskOptions {
    TaskOptions::new(TaskOwnership::Task { task_id })
}

fn note(data: Option<JsonValue>) -> EntryDraft {
    let mut draft = EntryDraft::new("note");
    draft.data = data;
    draft
}

/// Whether task `id` has `status`.
fn has_status(
    harness: &Arc<dyn Harness>,
    id: TaskId,
    status: TaskStatus,
) -> BoxFuture<'static, bool> {
    let task = harness.get_task(id, &context());
    async move { task.await.unwrap().map(|task| task.state.status()) == Some(status) }.boxed()
}

async fn status_of(harness: &dyn Harness, id: TaskId) -> TaskStatus {
    harness
        .get_task(id, &context())
        .await
        .unwrap()
        .expect("the task")
        .state
        .status()
}

/// A wait started now, which runs on as a promise does.
type Waiting = MaybeDone<tokio::task::JoinHandle<Result<(), AbortReason>>>;

fn started(wait: BoxFuture<'static, Result<(), AbortReason>>) -> Waiting {
    maybe_done(tokio::spawn(wait))
}

/// `await wait`: it resolves.
async fn resolves(mut wait: Pin<&mut Waiting>) {
    wait.as_mut().await;
    wait.as_mut()
        .take_output()
        .expect("the wait's output")
        .expect("the wait ran")
        .expect("the wait resolves");
}

/// A resumed Harness running `Work`, over MemoryStorage counting the entry rows each scan returns, with `clock` as its
/// time, the retention `retention` returns, and background timers declined unless `timers`.
struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    names: Arc<Names>,
    work_task: JsonTask,
    storage: Arc<CountingStorage>,
}

async fn open(options: OpenOptions) -> Opened {
    let names = Arc::new(Names::default());
    let storage = Arc::new(CountingStorage::default());
    let registry = create_registry::<ToolRegistration>();
    let work_task = work_task(&names);
    let mut extension = Extension::new("tasks");
    extension.tasks = Some(vec![
        AnyTask::new(work_task.clone()),
        AnyTask::new(parker_task()),
        AnyTask::new(deadline_parker_task()),
    ]);
    registry
        .install(Arc::new(define_extension(extension)))
        .unwrap();
    let retention = options.retention.unwrap_or_else(|| Cell::new(600_000.0));
    let bytes = options.bytes;
    let harness = <dyn Harness>::open(
        storage.clone(),
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(create_models(None)),
            identity: None,
            registry,
            settings: Some(HarnessSettingsSource::Current(Arc::new(move || {
                Some(HarnessSettings {
                    context_retention_ms: Some(retention.get()),
                    context_retention_bytes: bytes,
                    ..HarnessSettings::default()
                })
            }))),
            env: None,
            conversation_created: None,
            now: options
                .clock
                .map(|clock| Arc::new(move || Ok(clock.get())) as _),
            set_timer: if options.timers {
                None
            } else {
                Some(decline_background())
            },
            on_wake: None,
            on_report: None,
            read_only: None,
        },
        &context(),
    )
    .await
    .unwrap();
    harness.resume().unwrap();
    let root = harness.root(&context(), None).await.unwrap();
    Opened {
        harness,
        root,
        names,
        work_task,
        storage,
    }
}

impl Opened {
    /// A new ownerless conversation with `entries` entries.
    async fn conversation(&self, entries: usize) -> Arc<dyn Conversation> {
        let created = self
            .harness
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
        for index in 0..entries {
            let id = created.id();
            commit(created.as_ref(), move |tx| {
                async move {
                    tx.append_entry(id, note(Some(json!({ "index": index }))))
                        .await
                }
                .boxed()
            })
            .await;
        }
        created
    }

    /// Start `Work` named `name` in `into`, reading conversation `read`, and wait for its read.
    async fn work(
        &self,
        name: &str,
        into: &dyn Conversation,
        read: Option<ConversationId>,
    ) -> TaskId {
        let input = match read {
            None => json!({ "name": name }),
            Some(read) => json!({ "name": name, "read": read.0 }),
        };
        let (task, into_id) = (self.work_task.clone(), into.id());
        let id = commit(into, move |tx| {
            async move { tx.create_task(&task, input, in_conversation(into_id)).await }.boxed()
        })
        .await;
        if read.is_some() {
            named(&self.names.reads, name).promise.await.unwrap();
        }
        id
    }

    /// Open the gate of `name` and wait for its task, `id`, to end.
    async fn end(&self, name: &str, id: TaskId) {
        named(&self.names.gates, name).resolve(());
        self.harness.wait_for_task(id, &context()).await.unwrap();
    }

    /// The entry rows a read of `read` from a new task in `into` scans.
    async fn rows_of(&self, name: &str, into: &dyn Conversation, read: ConversationId) -> usize {
        let before = self.storage.rows.load(Ordering::SeqCst);
        let id = self.work(name, into, Some(read)).await;
        let rows = self.storage.rows.load(Ordering::SeqCst) - before;
        self.end(name, id).await;
        rows
    }

    /// Open the gate of `name`.
    fn open_gate(&self, name: &str) {
        named(&self.names.gates, name).resolve(());
    }
}

/// Flush until scheduler passes started by the last changes settled.
async fn quiet() {
    for _round in 0..4 {
        flush().await;
    }
}

mod idle_waiters_by_scope {
    use super::*;

    #[tokio::test]
    async fn resolve_through_owner_chains_owned_conversations_and_ended_tasks_between_ignoring_background_work()
     {
        let opened = open(OpenOptions::default()).await;
        let harness = &opened.harness;
        let work = opened.work_task.clone();
        let (_p, b, _a, c, _d, g) = commit(opened.root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(
                        &work,
                        json!({ "name": "p" }),
                        TaskOptions::new(TaskOwnership::Conversation),
                    )
                    .await?;
                let b = tx
                    .create_task(&work, json!({ "name": "b" }), owned_by(p))
                    .await?;
                let a = tx
                    .create_task(&work, json!({ "name": "a" }), owned_by(b))
                    .await?;
                let c = tx
                    .create_conversation(ConversationOwnership::Task { task_id: a })
                    .await?;
                let d = tx
                    .create_task(&work, json!({ "name": "d" }), in_conversation(c.id))
                    .await?;
                let mut background = in_conversation(c.id);
                background.background = Some(true);
                let g = tx
                    .create_task(&work, json!({ "name": "g" }), background)
                    .await?;
                Ok((p, b, a, c.id, d, g))
            }
            .boxed()
        })
        .await;
        let c = harness.conversation(c, &context()).await.unwrap().unwrap();
        let mut idle_c = pin!(started(c.wait_for_idle(&context())));
        let mut idle_root = pin!(started(opened.root.wait_for_idle(&context())));
        let mut idle_all = pin!(started(harness.wait_for_idle(&context())));
        // The owners A and B hold for D: live, though their handlers returned.
        opened.open_gate("a");
        opened.open_gate("b");
        eventually(|| has_status(harness, b, TaskStatus::Completing)).await;
        assert_eq!(
            [
                settled(idle_c.as_mut()).await,
                settled(idle_root.as_mut()).await,
                settled(idle_all.as_mut()).await
            ],
            [false, false, false]
        );
        // D ends: C is idle (G is background); A and B finalize; P still holds the root.
        opened.open_gate("d");
        resolves(idle_c.as_mut()).await;
        harness.wait_for_task(b, &context()).await.unwrap();
        assert_eq!(
            [
                settled(idle_root.as_mut()).await,
                settled(idle_all.as_mut()).await
            ],
            [false, false]
        );
        opened.open_gate("p");
        resolves(idle_root.as_mut()).await;
        resolves(idle_all.as_mut()).await;
        assert_ne!(status_of(harness.as_ref(), g).await, TaskStatus::Terminal);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn count_work_whose_chain_is_not_loaded_yet_as_inside_until_the_open_reconcile_loads_it()
    {
        let names = Arc::new(Names::default());
        let work = work_task(&names);
        let storage = Arc::new(ControlledStorage::new());
        let first = open_tasks(
            storage.clone(),
            vec![AnyTask::new(work.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let first_root = first.harness.root(&context(), None).await.unwrap();
        let created = work.clone();
        let (_p, _c, d, other) = commit(first_root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(
                        &created,
                        json!({ "name": "p" }),
                        TaskOptions::new(TaskOwnership::Conversation),
                    )
                    .await?;
                let c = tx
                    .create_conversation(ConversationOwnership::Task { task_id: p })
                    .await?;
                let d = tx
                    .create_task(&created, json!({ "name": "d" }), in_conversation(c.id))
                    .await?;
                let other = tx
                    .create_conversation(ConversationOwnership::Ownerless)
                    .await?;
                Ok((p, c.id, d, other.id))
            }
            .boxed()
        })
        .await;
        first.harness.close(&context()).await.unwrap();
        // Reopened, no chain is loaded: P and D count as inside every scope until the reconcile pass loads theirs.
        storage.reopen();
        let harness = open_tasks(
            storage.clone(),
            vec![AnyTask::new(work.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap()
        .harness;
        let mut idle_other = pin!(started(
            harness
                .conversation(other, &context())
                .await
                .unwrap()
                .unwrap()
                .wait_for_idle(&context())
        ));
        let mut idle_root = pin!(started(
            harness
                .root(&context(), None)
                .await
                .unwrap()
                .wait_for_idle(&context())
        ));
        resolves(idle_other.as_mut()).await;
        assert!(!settled(idle_root.as_mut()).await);
        harness.resume().unwrap();
        named(&names.gates, "d").resolve(());
        harness.wait_for_task(d, &context()).await.unwrap();
        assert!(!settled(idle_root.as_mut()).await);
        named(&names.gates, "p").resolve(());
        resolves(idle_root.as_mut()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resolve_a_waiter_on_an_unrelated_conversation_without_settling_the_busy_one() {
        let opened = open(OpenOptions::default()).await;
        let (busy, other) = (opened.conversation(0).await, opened.conversation(0).await);
        let held = opened.work("held", busy.as_ref(), None).await;
        let quick = opened.work("quick", other.as_ref(), None).await;
        let mut idle_busy = pin!(started(busy.wait_for_idle(&context())));
        let mut idle_other = pin!(started(other.wait_for_idle(&context())));
        opened.end("quick", quick).await;
        resolves(idle_other.as_mut()).await;
        assert!(!settled(idle_busy.as_mut()).await);
        opened.end("held", held).await;
        resolves(idle_busy.as_mut()).await;
        opened.harness.close(&context()).await.unwrap();
    }
}

mod kept_context_ranges {
    use super::*;

    // patched: count a conversation whose live work is all parked as inactive, and as busy once it runs again: 05-context-retention: a conversation whose live work sleeps on signals with no deadline keeps no context
    #[tokio::test]
    async fn count_a_conversation_whose_live_work_is_all_parked_as_inactive_and_as_busy_once_it_runs_again()
     {
        let opened = open(OpenOptions::default()).await;
        let harness = &opened.harness;
        let x = opened.conversation(2).await;
        let x_id = x.id();
        let parker = commit(x.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &parker_task(),
                    json!({ "read": x_id.0 }),
                    in_conversation(x_id),
                )
                .await
            }
            .boxed()
        })
        .await;
        eventually(|| has_status(harness, parker, TaskStatus::Sleeping)).await;
        quiet().await;
        // Not idle, as a wait for idleness says, but inactive. With change 5 of the app's patch (05-context-retention)
        // its live work sleeps on a signal with no deadline, so it keeps no context at all.
        let mut idle_x = pin!(started(x.wait_for_idle(&context())));
        assert!(!settled(idle_x.as_mut()).await);
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "contextBytes": 0, "idleContexts": 0, "idleMismatches": 0 }),
        );
        let running = opened.work("running", x.as_ref(), None).await;
        quiet().await;
        // The running work reads no context, so none is kept again.
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "contextBytes": 0, "idleContexts": 0, "idleMismatches": 0 }),
        );
        opened.end("running", running).await;
        harness
            .signal(parker, &wake_signal(), "go", json!({}), &context())
            .await
            .unwrap();
        harness.wait_for_task(parker, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_a_run_end_whose_sweep_drops_the_chain_without_a_check_of_every_scope() {
        let opened = open(OpenOptions::default()).await;
        let harness = &opened.harness;
        let work = opened.work_task.clone();
        let (p, t, c_id) = commit(opened.root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(
                        &work,
                        json!({ "name": "p" }),
                        TaskOptions::new(TaskOwnership::Conversation),
                    )
                    .await?;
                let t = tx
                    .create_task(&work, json!({ "name": "t" }), owned_by(p))
                    .await?;
                let c = tx
                    .create_conversation(ConversationOwnership::Task { task_id: t })
                    .await?;
                // A context range keeps entries: an empty conversation has none to keep.
                tx.append_entry(c.id, note(None)).await?;
                Ok((p, t, c.id))
            }
            .boxed()
        })
        .await;
        let c = harness
            .conversation(c_id, &context())
            .await
            .unwrap()
            .unwrap();
        let work = opened.work_task.clone();
        let d = commit(c.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &work,
                    json!({ "name": "d", "read": c_id.0 }),
                    in_conversation(c_id),
                )
                .await
            }
            .boxed()
        })
        .await;
        named(&opened.names.reads, "d").promise.await.unwrap();
        opened.open_gate("t");
        eventually(|| has_status(harness, t, TaskStatus::Completing)).await;
        quiet().await;
        let before = idle_state(harness.as_ref());
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "idleContexts": 0, "idleMismatches": 0 }),
        );
        // D's end makes C idle, T finalizes, and the sweep forgets C's chain: none of it checks every scope.
        opened.open_gate("d");
        harness.wait_for_task(d, &context()).await.unwrap();
        harness.wait_for_task(t, &context()).await.unwrap();
        quiet().await;
        assert_eq!(
            idle_state(harness.as_ref()),
            IdleState {
                idle_contexts: 1,
                ..before
            }
        );
        opened.open_gate("p");
        harness.wait_for_task(p, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_a_range_past_its_retention_when_a_task_change_makes_it_busy_again_with_background_timers_declined()
     {
        let clock = Cell::new(1_000.0);
        let opened = open(OpenOptions {
            clock: Some(clock.clone()),
            retention: Some(Cell::new(1_000.0)),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let (x, z) = (opened.conversation(2).await, opened.conversation(0).await);
        let reader = opened.work("reader", z.as_ref(), Some(x.id())).await;
        opened.end("reader", reader).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "idleContexts": 1, "idleMismatches": 0 }),
        );
        clock.set(2_500.0);
        // No timer expired it; the task change that makes X busy checks expiry first.
        let busy = opened.work("busy", x.as_ref(), None).await;
        quiet().await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "idleContexts": 0, "idleMismatches": 0 }),
        );
        opened.end("busy", busy).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_a_range_past_its_retention_at_a_reconcile_pass_with_nothing_to_do_with_background_timers_declined_review()
     {
        let clock = Cell::new(1_000.0);
        let opened = open(OpenOptions {
            clock: Some(clock.clone()),
            retention: Some(Cell::new(1_000.0)),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let (x, z) = (opened.conversation(2).await, opened.conversation(0).await);
        let reader = opened.work("reader", z.as_ref(), Some(x.id())).await;
        opened.end("reader", reader).await;
        let held = opened.work("held", z.as_ref(), None).await;
        // Held runs: no task changes from here.
        quiet().await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "idleContexts": 1 }),
        );
        clock.set(2_500.0);
        // A wait on busy Z asks for a reconcile pass, which has no work and changes no task: it checks expiry.
        let mut idle = pin!(started(z.wait_for_idle(&context())));
        quiet().await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "idleMismatches": 0 }),
        );
        opened.end("held", held).await;
        resolves(idle.as_mut()).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn expires_in_idle_order_when_the_clock_goes_back() {
        let clock = Cell::new(1_000.0);
        let opened = open(OpenOptions {
            clock: Some(clock.clone()),
            retention: Some(Cell::new(1_000.0)),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let (a, b, z) = (
            opened.conversation(3).await,
            opened.conversation(5).await,
            opened.conversation(0).await,
        );
        let read_a = opened.work("read a", z.as_ref(), Some(a.id())).await;
        opened.end("read a", read_a).await;
        clock.set(500.0);
        let read_b = opened.work("read b", z.as_ref(), Some(b.id())).await;
        opened.end("read b", read_b).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 2, "idleContexts": 2, "idleMismatches": 0 }),
        );
        // B went idle at 500 and expires first, though it went idle last.
        clock.set(1_600.0);
        let unrelated = opened.work("unrelated", z.as_ref(), None).await;
        opened.end("unrelated", unrelated).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "idleMismatches": 0 }),
        );
        assert_eq!(opened.rows_of("again b", z.as_ref(), b.id()).await, 5);
        assert_eq!(opened.rows_of("again a", z.as_ref(), a.id()).await, 0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_every_idle_range_when_retention_becomes_zero_also_one_that_went_idle_after_the_clock_s_now_review()
     {
        let clock = Cell::new(2_000.0);
        let retention = Cell::new(1_000.0);
        let opened = open(OpenOptions {
            clock: Some(clock.clone()),
            retention: Some(retention.clone()),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let (a, z) = (opened.conversation(2).await, opened.conversation(0).await);
        let read = opened.work("read", z.as_ref(), Some(a.id())).await;
        opened.end("read", read).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "idleContexts": 1 }),
        );
        // The clock goes back below A's idle start; then retention 0 and an unrelated task change.
        clock.set(1_000.0);
        retention.set(0.0);
        let unrelated = opened.work("unrelated", z.as_ref(), None).await;
        opened.end("unrelated", unrelated).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "idleMismatches": 0 }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_an_idle_range_s_expiry_when_another_task_reads_it_again() {
        let clock = Cell::new(1_000.0);
        let opened = open(OpenOptions {
            clock: Some(clock.clone()),
            retention: Some(Cell::new(1_000.0)),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let (a, b, z) = (
            opened.conversation(3).await,
            opened.conversation(5).await,
            opened.conversation(0).await,
        );
        let read_a = opened.work("read a", z.as_ref(), Some(a.id())).await;
        opened.end("read a", read_a).await;
        clock.set(1_500.0);
        let read_b = opened.work("read b", z.as_ref(), Some(b.id())).await;
        opened.end("read b", read_b).await;
        clock.set(1_800.0);
        assert_eq!(opened.rows_of("again a", z.as_ref(), a.id()).await, 0);
        clock.set(2_100.0);
        let unrelated = opened.work("unrelated", z.as_ref(), None).await;
        opened.end("unrelated", unrelated).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "idleMismatches": 0 }),
        );
        assert_eq!(opened.rows_of("late b", z.as_ref(), b.id()).await, 0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_a_range_from_the_expiry_order_when_an_entry_commit_finds_it_expired() {
        let clock = Cell::new(1_000.0);
        let opened = open(OpenOptions {
            clock: Some(clock.clone()),
            retention: Some(Cell::new(1_000.0)),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let (a, z) = (opened.conversation(2).await, opened.conversation(0).await);
        let read = opened.work("read", z.as_ref(), Some(a.id())).await;
        opened.end("read", read).await;
        clock.set(2_500.0);
        // An entry-only commit settles no idleness: the range is dropped where it would be extended.
        let a_id = a.id();
        commit(a.as_ref(), move |tx| {
            async move {
                tx.append_entry(a_id, note(Some(json!({ "late": true }))))
                    .await
            }
            .boxed()
        })
        .await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "idleContexts": 0, "idleMismatches": 0 }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_a_range_from_the_expiry_order_when_an_entry_commit_cannot_extend_it() {
        let opened = open(OpenOptions::default()).await;
        let harness = &opened.harness;
        let (a, z) = (opened.conversation(0).await, opened.conversation(0).await);
        let a_id = a.id();
        let append = |draft: EntryDraft| {
            commit(a.as_ref(), move |tx| {
                async move { tx.append_entry(a_id, draft).await }.boxed()
            })
        };
        let summary = |head: EntryId| {
            let mut draft = EntryDraft::new("summary");
            draft.head = Some(DraftHead::Entry(head));
            draft
        };
        let first = append(note(None)).await;
        let second = append(note(None)).await;
        append(summary(second.id)).await;
        let read = opened.work("read", z.as_ref(), Some(a_id)).await;
        opened.end("read", read).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "idleContexts": 1, "idleMismatches": 0 }),
        );
        // A marker whose head is older than the range's: the range cannot be extended and is dropped.
        append(summary(first.id)).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "idleContexts": 0, "idleMismatches": 0 }),
        );
        harness.close(&context()).await.unwrap();
    }

    /// `it.each`: "applies a %s retention to idle ranges at an unrelated commit".
    async fn applies_retention(changed: f64, kept: usize) {
        let clock = Cell::new(1_000.0);
        let retention = Cell::new(1_000.0);
        let opened = open(OpenOptions {
            clock: Some(clock.clone()),
            retention: Some(retention.clone()),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let (a, z) = (opened.conversation(2).await, opened.conversation(0).await);
        let read = opened.work("read", z.as_ref(), Some(a.id())).await;
        opened.end("read", read).await;
        clock.set(1_500.0);
        retention.set(changed);
        let unrelated = opened.work("unrelated", z.as_ref(), None).await;
        opened.end("unrelated", unrelated).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": kept, "idleMismatches": 0 }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn applies_a_shorter_retention_to_idle_ranges_at_an_unrelated_commit() {
        applies_retention(400.0, 0).await;
    }

    #[tokio::test]
    async fn applies_a_longer_retention_to_idle_ranges_at_an_unrelated_commit() {
        applies_retention(10_000.0, 1).await;
    }

    #[tokio::test]
    async fn applies_a_zero_retention_to_idle_ranges_at_an_unrelated_commit() {
        applies_retention(0.0, 0).await;
    }

    #[tokio::test]
    async fn drops_a_range_that_goes_idle_with_zero_retention() {
        let opened = open(OpenOptions {
            retention: Some(Cell::new(0.0)),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let a = opened.conversation(2).await;
        let own = opened.work("own", a.as_ref(), Some(a.id())).await;
        quiet().await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "idleContexts": 0, "idleMismatches": 0 }),
        );
        opened.end("own", own).await;
        quiet().await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "idleMismatches": 0 }),
        );
        harness.close(&context()).await.unwrap();
    }
}

/// A random source with a fixed seed.
fn seeded(seed: f64) -> impl FnMut() -> f64 {
    let mut state = seed;
    move || {
        state = (state * 1_103_515_245.0 + 12_345.0) % 2_147_483_648.0;
        state / 2_147_483_648.0
    }
}

mod incremental_idle_state {
    use super::*;

    #[derive(Clone, Copy)]
    struct Live {
        id: TaskId,
        conversation: ConversationId,
    }

    #[tokio::test]
    async fn equals_a_full_recompute_after_every_step_of_random_nested_work() {
        let mut random = seeded(42.0);
        fn pick<T: Clone>(random: &mut impl FnMut() -> f64, items: &[T]) -> T {
            items[(random() * items.len() as f64).floor() as usize].clone()
        }
        let opened = open(OpenOptions::default()).await;
        let harness = &opened.harness;
        let root_id = opened.root.id();
        // A context range keeps entries: every conversation gets one.
        commit(opened.root.as_ref(), move |tx| {
            async move { tx.append_entry(root_id, note(None)).await }.boxed()
        })
        .await;
        let mut conversations: Vec<ConversationId> = vec![root_id];
        let mut live: IndexMap<String, Live> = IndexMap::new();
        let mut count = 0;
        let mut full_checks = idle_state(harness.as_ref()).full_idle_checks;
        let handle = async |id: ConversationId| {
            harness
                .conversation(id, &context())
                .await
                .unwrap()
                .expect("the conversation")
        };
        for step in 0..200 {
            let action = random();
            let name = format!("t{count}");
            count += 1;
            if action < 0.1 {
                let created = opened.conversation(0).await;
                let created_id = created.id();
                commit(created.as_ref(), move |tx| {
                    async move { tx.append_entry(created_id, note(None)).await }.boxed()
                })
                .await;
                conversations.push(created_id);
            } else if action < 0.45 || live.is_empty() {
                // A task in any conversation, also one whose owner chain ended and was swept; it may read a context.
                let into = pick(&mut random, &conversations);
                let read = if random() < 0.6 {
                    Some(pick(&mut random, &conversations))
                } else {
                    None
                };
                let background = random() < 0.15;
                let input = match read {
                    None => json!({ "name": name }),
                    Some(read) => json!({ "name": name, "read": read.0 }),
                };
                let target = handle(into).await;
                let work = opened.work_task.clone();
                let id = commit(target.as_ref(), move |tx| {
                    async move {
                        let mut options = in_conversation(into);
                        options.background = Some(background);
                        tx.create_task(&work, input, options).await
                    }
                    .boxed()
                })
                .await;
                live.insert(
                    name.clone(),
                    Live {
                        id,
                        conversation: into,
                    },
                );
                if read.is_some() {
                    named(&opened.names.reads, &name).promise.await.unwrap();
                }
            } else if action < 0.6 {
                // Work a live task owns: a child task, or an owned conversation with a task that reads it.
                let entries: Vec<(String, Live)> = live
                    .iter()
                    .map(|(name, live)| (name.clone(), *live))
                    .collect();
                let (owner_name, owner) = pick(&mut random, &entries);
                let state = harness
                    .get_task(owner.id, &context())
                    .await
                    .unwrap()
                    .map(|task| task.state.status());
                if matches!(
                    state,
                    None | Some(TaskStatus::Terminal) | Some(TaskStatus::Completing)
                ) {
                    live.shift_remove(&owner_name);
                    continue;
                }
                let conversation = random() < 0.5;
                let work = opened.work_task.clone();
                let task_name = name.clone();
                let (id, into, read) =
                    commit(handle(owner.conversation).await.as_ref(), move |tx| {
                        async move {
                            if !conversation {
                                let id = tx
                                    .create_task(
                                        &work,
                                        json!({ "name": task_name }),
                                        owned_by(owner.id),
                                    )
                                    .await?;
                                return Ok((id, owner.conversation, false));
                            }
                            let child = tx
                                .create_conversation(ConversationOwnership::Task {
                                    task_id: owner.id,
                                })
                                .await?;
                            tx.append_entry(child.id, note(None)).await?;
                            let id = tx
                                .create_task(
                                    &work,
                                    json!({ "name": task_name, "read": child.id.0 }),
                                    in_conversation(child.id),
                                )
                                .await?;
                            Ok((id, child.id, true))
                        }
                        .boxed()
                    })
                    .await;
                if read {
                    conversations.push(into);
                }
                live.insert(
                    name.clone(),
                    Live {
                        id,
                        conversation: into,
                    },
                );
                if read {
                    named(&opened.names.reads, &name).promise.await.unwrap();
                }
            } else {
                let names: Vec<String> = live.keys().cloned().collect();
                let ended = pick(&mut random, &names);
                live.shift_remove(&ended);
                opened.open_gate(&ended);
            }
            quiet().await;
            let state = idle_state(harness.as_ref());
            assert_eq!(state.idle_mismatches, 0, "step {step}");
            full_checks = state.full_idle_checks;
        }
        let state = idle_state(harness.as_ref());
        assert!(state.contexts > 5, "{state:?}");
        assert!(state.idle_contexts > 0, "{state:?}");
        assert!(state.idle_contexts < state.contexts, "{state:?}");
        assert_eq!(full_checks, 0);
        let gates: Vec<Deferred<()>> = opened.names.gates.lock().values().cloned().collect();
        for gate in gates {
            gate.resolve(());
        }
        harness.close(&context()).await.unwrap();
    }
}

mod wake {
    use super::*;

    fn record(id: u64, state: JsonValue, extra: JsonValue) -> StorageWrite {
        let mut value = json!({
            "id": id,
            "conversationId": ROOT_CONVERSATION_ID.0,
            "kind": WORK,
            "version": 1,
            "input": { "name": format!("seeded{id}") },
            "state": state,
            "background": false,
            "abortRequested": false,
        });
        for (key, field) in extra.as_object().expect("an object") {
            value[key] = field.clone();
        }
        serde_json::from_value(json!({ "type": "task", "value": value })).expect("a task write")
    }

    fn sleeping(until: f64) -> JsonValue {
        json!({ "status": "sleeping", "checkpoint": { "phase": "run" }, "until": until })
    }

    #[allow(non_snake_case)]
    fn SLEEPS() -> StorageWrite {
        record(10, sleeping(5_000.0), json!({}))
    }

    /// `it.each`: "with %s".
    async fn wakes(writes: Vec<StorageWrite>, expected: Wake) {
        let storage = Arc::new(MemoryStorage::new());
        let mut seeded = vec![StorageWrite::Conversation {
            value: serde_json::from_value(json!({ "id": ROOT_CONVERSATION_ID.0 })).unwrap(),
        }];
        seeded.extend(writes);
        commit_writes(storage.as_ref(), seeded, &context())
            .await
            .unwrap();
        let names = Arc::new(Names::default());
        let harness = open_tasks(
            storage,
            vec![AnyTask::new(work_task(&names))],
            OpenTasksOptions {
                now: Some(Arc::new(|| 1_000.0)),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .unwrap()
        .harness;
        quiet().await;
        assert_eq!(harness.wake(), expected);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn with_a_sleeping_task() {
        wakes(
            vec![SLEEPS()],
            Wake {
                active: false,
                at: Some(5_000.0),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn with_an_abort_marked_sleeping_task_which_runs_its_handler() {
        wakes(
            vec![
                SLEEPS(),
                record(11, sleeping(3_000.0), json!({ "abortRequested": true })),
            ],
            Wake {
                active: true,
                at: Some(5_000.0),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn with_a_sleeping_task_that_is_due() {
        wakes(
            vec![record(11, sleeping(500.0), json!({}))],
            Wake {
                active: true,
                at: None,
            },
        )
        .await;
    }

    #[tokio::test]
    async fn with_a_task_waiting_on_a_live_one() {
        wakes(
            vec![
                SLEEPS(),
                record(
                    11,
                    json!({ "status": "waiting", "checkpoint": { "phase": "run" }, "on": [10], "policy": "allSettled" }),
                    json!({}),
                ),
            ],
            Wake {
                active: false,
                at: Some(5_000.0),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn with_a_completing_task_holding_for_a_sleeping_child() {
        wakes(
            vec![
                record(
                    11,
                    json!({ "status": "completing", "outcome": { "status": "completed", "result": null } }),
                    json!({}),
                ),
                record(10, sleeping(5_000.0), json!({ "owner": 11 })),
            ],
            Wake {
                active: false,
                at: Some(5_000.0),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn with_a_task_no_definition_can_take() {
        wakes(
            vec![
                SLEEPS(),
                record(
                    11,
                    json!({ "status": "pending", "checkpoint": { "phase": "run" } }),
                    json!({ "kind": "test.idle.missing" }),
                ),
            ],
            Wake {
                active: false,
                at: Some(5_000.0),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn with_a_pending_task() {
        wakes(
            vec![
                SLEEPS(),
                record(
                    11,
                    json!({ "status": "pending", "checkpoint": { "phase": "run" } }),
                    json!({}),
                ),
            ],
            Wake {
                active: true,
                at: Some(5_000.0),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn with_an_invocation_running_active_and_the_earliest_sleep_still_found() {
        let storage = Arc::new(MemoryStorage::new());
        commit_writes(
            storage.as_ref(),
            vec![
                StorageWrite::Conversation {
                    value: serde_json::from_value(json!({ "id": ROOT_CONVERSATION_ID.0 })).unwrap(),
                },
                SLEEPS(),
            ],
            &context(),
        )
        .await
        .unwrap();
        let names = Arc::new(Names::default());
        let work = work_task(&names);
        let harness = open_tasks(
            storage,
            vec![AnyTask::new(work.clone())],
            OpenTasksOptions {
                now: Some(Arc::new(|| 1_000.0)),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .unwrap()
        .harness;
        harness.resume().unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let id = commit(root.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &work,
                    json!({ "name": "running" }),
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        })
        .await;
        eventually(|| has_status(&harness, id, TaskStatus::Running)).await;
        assert_eq!(
            harness.wake(),
            Wake {
                active: true,
                at: Some(5_000.0),
            }
        );
        named(&names.gates, "running").resolve(());
        harness.wait_for_task(id, &context()).await.unwrap();
        quiet().await;
        assert_eq!(
            harness.wake(),
            Wake {
                active: false,
                at: Some(5_000.0),
            }
        );
        harness.close(&context()).await.unwrap();
    }
}

/// The app's tests of its patch change 5 (05-context-retention), not upstream cases. The first is ported from
/// `server/test/contexts.ts` in the agent app (commit 8fdd5fa74, "Cap kept conversation contexts and drop them while
/// waiting on the person"). The app's other test there runs its own server and `ask_user`; the second test here checks
/// the same rule, and its 5ddc9b68e change for a deadline past the retention, on the scheduler alone: the context is
/// dropped while the conversation waits on a signal, and read and kept again once the signal wakes it. The last two
/// match the patched TypeScript run on the same steps (a build of the pin with the app's patches), byte counts
/// included.
mod app_context_retention {
    use pi_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxModelDefinition, FauxResponseStep,
        RegisterFauxProviderOptions, faux_assistant_message,
    };
    use pi_ai::types::Message;
    use pi_durable::entries::{ASSISTANT_ENTRY, USER_ENTRY};
    use pi_durable::harness::types::{AgentChange, ModelRef, SubmissionDraft};

    use super::*;
    use crate::chat_support::{OpenChatOptions, chat_setup, open_chat};

    const SEED_BYTES: usize = 100_000;

    /// Ten user and assistant entry pairs of about `bytes` bytes in all.
    async fn seed(tx: &dyn Tx, id: ConversationId, bytes: usize) -> Result<(), AbortReason> {
        let filler = "x".repeat(bytes / 20);
        for _pair in 0..10 {
            let mut user = EntryDraft::new(USER_ENTRY.kind.clone());
            user.model = Some(vec![
                serde_json::from_value(
                    json!({ "role": "user", "content": filler, "timestamp": 0 }),
                )
                .unwrap(),
            ]);
            tx.append_entry(id, user).await?;
            let mut assistant = EntryDraft::new(ASSISTANT_ENTRY.kind.clone());
            assistant.model = Some(vec![Message::Assistant(faux_assistant_message(
                filler.as_str(),
                FauxAssistantMessageOptions::default(),
            ))]);
            tx.append_entry(id, assistant).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn kept_contexts_stay_under_their_byte_limit_and_the_least_recently_used_goes_first() {
        let setup = chat_setup(RegisterFauxProviderOptions {
            models: Some(vec![FauxModelDefinition {
                context_window: Some(100_000_000.0),
                ..FauxModelDefinition::new("faux-1")
            }]),
            ..RegisterFauxProviderOptions::default()
        });
        setup.settings.lock().context_retention_bytes = Some(2.5 * SEED_BYTES as f64);
        setup.faux.set_responses(
            (0..6)
                .map(|_| {
                    FauxResponseStep::from(faux_assistant_message(
                        "ok",
                        FauxAssistantMessageOptions::default(),
                    ))
                })
                .collect(),
        );
        let storage = Arc::new(CountingStorage::default());
        let harness = open_chat(storage.clone(), &setup, OpenChatOptions::default())
            .await
            .unwrap()
            .harness;
        harness.resume().unwrap();
        let mut conversations: Vec<Arc<dyn Conversation>> = Vec::new();
        for _n in 0..3 {
            conversations.push(
                harness
                    .create_conversation(
                        ConversationCreateOptions {
                            ownership: ConversationOwnership::Ownerless,
                            agent: Some(AgentChange {
                                model: Some(Some(ModelRef::new("faux", "faux-1"))),
                                ..AgentChange::default()
                            }),
                            init: Some(Arc::new(|tx, id| seed(tx, id, SEED_BYTES).boxed())),
                        },
                        &context(),
                    )
                    .await
                    .unwrap(),
            );
        }
        let run = async |n: usize| -> usize {
            let conversation = &conversations[n];
            let scanned = || {
                storage
                    .scanned
                    .lock()
                    .get(&conversation.id())
                    .copied()
                    .unwrap_or(0)
            };
            let before = scanned();
            let input: SubmissionDraft =
                serde_json::from_value(json!({ "type": "input", "content": "hi" })).unwrap();
            let submission = conversation.submit(input, &context()).await.unwrap();
            submission.wait(&context()).await.unwrap();
            conversation.wait_for_idle(&context()).await.unwrap();
            scanned() - before
        };
        run(0).await;
        run(1).await;
        assert_eq!(idle_state(harness.as_ref()).contexts, 2, "both fit");
        run(2).await;
        let third = idle_state(harness.as_ref());
        assert_eq!(third.contexts, 2, "the third pushes one out");
        assert!(
            third.context_bytes > 2 * SEED_BYTES && third.context_bytes * 2 <= 5 * SEED_BYTES,
            "{} bytes",
            third.context_bytes
        );
        assert_eq!(third.idle_mismatches, 0);
        assert!(
            run(2).await < 10,
            "the most recently used one is still kept, so its run reads only new entries"
        );
        assert!(
            run(0).await >= 20,
            "the least recently used one went first, so its run reads every entry again"
        );
        assert!(run(2).await < 10, "and the one used since stays");
        assert_eq!(idle_state(harness.as_ref()).contexts, 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_the_context_of_a_conversation_sleeping_on_signals_past_the_retention_and_keeps_others()
     {
        let opened = open(OpenOptions {
            clock: Some(Cell::new(1_000.0)),
            retention: Some(Cell::new(60_000.0)),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let park = async |until: f64, signal: bool| {
            let x = opened.conversation(2).await;
            let x_id = x.id();
            let id = commit(x.as_ref(), move |tx| {
                async move {
                    tx.create_task(
                        &deadline_parker_task(),
                        json!({ "read": x_id.0, "until": until, "signal": signal }),
                        in_conversation(x_id),
                    )
                    .await
                }
                .boxed()
            })
            .await;
            eventually(|| has_status(harness, id, TaskStatus::Sleeping)).await;
            quiet().await;
            id
        };
        // On a signal with a deadline past the retention: the kept context would expire before it wakes.
        let waiting = park(1_000.0 + 120_000.0, true).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 0, "contextBytes": 0, "idleContexts": 0, "idleMismatches": 0 }),
        );
        // The signal wakes it, it reads its context again, and once it ends the context is kept again for a while.
        harness
            .signal(waiting, &wake_signal(), "go", json!({}), &context())
            .await
            .unwrap();
        harness.wait_for_task(waiting, &context()).await.unwrap();
        quiet().await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "contextBytes": 166, "idleContexts": 1, "idleMismatches": 0 }),
        );
        // On a signal with a deadline within the retention: kept, aging as an idle one.
        park(1_000.0 + 30_000.0, true).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 2, "contextBytes": 332, "idleContexts": 2, "idleMismatches": 0 }),
        );
        // A plain sleep past the retention, on no signal: kept.
        park(1_000.0 + 120_000.0, false).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 3, "contextBytes": 498, "idleContexts": 3, "idleMismatches": 0 }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_contexts_within_the_byte_limit_idle_ones_dropped_first_least_recently_used_first()
     {
        // Each conversation's context, two notes, is 166 bytes: room for two.
        let opened = open(OpenOptions {
            bytes: Some(2.5 * 166.0),
            ..OpenOptions::default()
        })
        .await;
        let harness = &opened.harness;
        let root = opened.root.as_ref();
        let mut conversations = Vec::new();
        for _n in 0..5 {
            conversations.push(opened.conversation(2).await);
        }
        let [a, b, c, d, e] = &conversations[..] else {
            unreachable!()
        };
        let wa = opened.work("a", a.as_ref(), Some(a.id())).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 1, "contextBytes": 166, "idleContexts": 0, "idleMismatches": 0 }),
        );
        let rb = opened.work("rb", root, Some(b.id())).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 2, "contextBytes": 332, "idleContexts": 1, "idleMismatches": 0 }),
        );
        // C's idle context pushes out B's, the least recently used idle one.
        let rc = opened.work("rc", root, Some(c.id())).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 2, "contextBytes": 332, "idleContexts": 1, "idleMismatches": 0 }),
        );
        // D's active context pushes out C's idle one before A's active one.
        let wd = opened.work("d", d.as_ref(), Some(d.id())).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 2, "contextBytes": 332, "idleContexts": 0, "idleMismatches": 0 }),
        );
        // With no idle one left, E's pushes out A's, the least recently used active one.
        let we = opened.work("e", e.as_ref(), Some(e.id())).await;
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 2, "contextBytes": 332, "idleContexts": 0, "idleMismatches": 0 }),
        );
        let rows = || opened.storage.rows.load(Ordering::SeqCst);
        let before = rows();
        let rd = opened.work("rd", root, Some(d.id())).await;
        assert_eq!(rows() - before, 0, "D's context is kept");
        let before = rows();
        let ra = opened.work("ra", root, Some(a.id())).await;
        assert_eq!(
            rows() - before,
            2,
            "A's context went, so its read scans every entry again"
        );
        assert_idle(
            harness.as_ref(),
            json!({ "contexts": 2, "contextBytes": 332, "idleContexts": 0, "idleMismatches": 0 }),
        );
        for (name, id) in [
            ("a", wa),
            ("rb", rb),
            ("rc", rc),
            ("d", wd),
            ("e", we),
            ("rd", rd),
            ("ra", ra),
        ] {
            opened.end(name, id).await;
        }
        harness.close(&context()).await.unwrap();
    }
}
