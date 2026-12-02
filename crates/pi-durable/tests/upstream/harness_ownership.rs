//! Port of packages/durable/test/harness-ownership.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`). The gates and run counts upstream keeps
//!   in module maps, cleared in `afterEach`, live in a [`Gates`] per test, which its `Hold` task reads, since Rust runs
//!   the tests of this binary in parallel.
//! - Task records, states and submission statuses are compared as their JSON.
//! - `waitUntil()` polls in real time ([`wait_until`]), since the Harness core runs on its own runtime.
//! - `(tx as { setTask }).setTask(...)` is `Transaction::set_task` through `commitWith` on the Harness's Session, or
//!   on the plain Session.
//! - `storage.commit` replaced to refuse or hold a batch is [`Hooked`], which wraps a Storage and delegates every
//!   Storage method, where upstream patches the method or subclasses the storage.
//! - Counting `Set` iterations by replacing `Set.prototype[Symbol.iterator]` is counting the entries the scheduler's
//!   walks down visit (`HarnessImpl::walked_entries`), the walks the upstream comments name.
//! - A tool's `missing` handle, set to `{}` before the call, is an `Option` set to `Some` until the call replaces it.
//! - Temporary directories are `tempfile` directories that the tests keep until they end, where upstream removes them
//!   in `afterEach`.
//! - "applies marks found through an edge loaded after reopen once a failed cascade commit is reopened" and "marks
//!   work admitted after reopen below a cancelled owner whose edge was not loaded" run the part with their first
//!   Harness through `Harness::run_on_core`, as upstream's runs on the Harness's event loop: a caller off the core is
//!   only resumed before the core's next step (PORTING.md, "Runtime"), and the `close()` after the awaited
//!   `abortTask()` must seal before the drain starts the slow owner's abort handler. "runs a handle operation queued
//!   behind the abort mark before the mark's publication and the cascade aborts it" runs its body after the open there
//!   too: its `setTimeout(0)` before `stored.resolve()` is a macrotask of the core, so the submit starts before the
//!   mark is published.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;

use async_trait::async_trait;
use chord::context::{Context, with_abort_signal};
use chord::delta::{Json, JsonObject};
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::{BoxFuture, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxToolCallOptions, RegisterFauxProviderOptions,
    faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{AssistantContent, AssistantMessage, Message, StopReason};
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::harness::agent::configure;
use pi_durable::harness::define::define_tool;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::types::{
    AbortTaskResult, AgentChange, AnyTask, CommitValue, Conversation, ConversationAbortOptions,
    ConversationHandle, Harness, ModelRef, Submission, ToolExecute, ToolExecutionApi,
    ToolRegistration, ToolReplay, ToolReturn, downcast_commit,
};
use pi_durable::ids::id_from_number;
use pi_durable::session::core_thread::macrotask;
use pi_durable::session::session::create_session;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitResult, CommonDocDefinition, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, Cursor, DocArgs, DocDefinition, DocumentAddress, DocumentFork,
    DocumentHistory, DocumentPoint, DocumentQuery, DocumentRecord, DocumentSemantics, EntryId,
    EntryQuery, EntryRecord, HeadMarker, NextTaskState, Page, PhaseHandler, Seq, Session,
    SessionEnd, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery,
    SubmissionRecord, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery,
    TaskRecord, Tx,
};
use pi_js::{AbortController, AbortReason};
use pi_schema::builders::{Property, obj, str};
use serde_json::json;

use crate::chat_support::{ChatSetup, OpenChatOptions, chat_setup, open_chat, wait_for};
use crate::harness_inbox::{Gated, draft, gated, json_of, live, sqlite};
use crate::harness_support::{add_task, add_tool};
use crate::session_support::{ControlledStorage, change, context, message, refusing_at, tx_change};
use crate::task_support::{
    Deferred, OpenTasksOptions, aborted, aborted_without_reason, completed, deferred, open_tasks,
    settled,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

/// Outcome a held task commits once its gate opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    Completed,
    Failed,
}

/// The gates of one test's held tasks, and how often each named task started its run phase.
#[derive(Default)]
struct Gates {
    gates: Mutex<HashMap<String, Deferred<Ending>>>,
    runs: Mutex<HashMap<String, usize>>,
}

impl Gates {
    fn gate(&self, name: &str) -> Deferred<Ending> {
        self.gates
            .lock()
            .entry(name.to_owned())
            .or_insert_with(deferred)
            .clone()
    }

    fn runs(&self, name: &str) -> usize {
        self.runs.lock().get(name).copied().unwrap_or(0)
    }
}

/// The tasks of one test, reading its gates.
struct Tasks {
    gates: Arc<Gates>,
    hold: JsonTask,
    waiter: JsonTask,
    spawner: JsonTask,
    unregistered: JsonTask,
}

impl Tasks {
    fn open(&self, name: &str, ending: Ending) {
        self.gates.gate(name).resolve(ending);
    }
}

fn next(value: JsonValue) -> NextTaskState {
    serde_json::from_value(value).expect("a next task state")
}

fn phases(
    name: &str,
    handler: PhaseHandler<JsonValue, JsonValue, JsonValue, ()>,
) -> IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> {
    let mut phases = IndexMap::new();
    phases.insert(name.to_owned(), handler);
    phases
}

/// An abort handler that ends the task `aborted`.
fn abort_aborted() -> PhaseHandler<JsonValue, JsonValue, JsonValue, ()> {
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

fn name_of(input: &JsonValue) -> String {
    input["name"].as_str().expect("a task name").to_owned()
}

fn tasks() -> Tasks {
    let gates = Arc::new(Gates::default());
    // A task that holds until its named gate opens or it is aborted. With `slowAbort`, its abort handler first waits
    // for the gate `abort.<name>`.
    let hold = {
        let (in_run, in_abort) = (gates.clone(), gates.clone());
        define_task(TaskDefinition {
            name: "test.hold".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "hold" }))),
            phases: phases(
                "hold",
                Arc::new(move |task, runtime, ctx| {
                    let gates = in_run.clone();
                    async move {
                        let name = name_of(&task.input);
                        *gates.runs.lock().entry(name.clone()).or_default() += 1;
                        let gate = gates.gate(&name).promise;
                        let ending = futures::select! {
                            ending = gate.fuse() => ending?,
                            rejected = aborted::<Ending>(runtime.signal()).fuse() => rejected?,
                        };
                        runtime
                            .commit(
                                Box::new(move |_tx, _current| {
                                    async move {
                                        Ok(Some(match ending {
                                            Ending::Completed => completed(JsonValue::Null),
                                            Ending::Failed => next(json!({
                                                "status": "terminal",
                                                "outcome": { "status": "failed", "error": { "message": "gate failed" } },
                                            })),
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
            ),
            abort: Arc::new(move |task, runtime, ctx| {
                let gates = in_abort.clone();
                async move {
                    if task.input["slowAbort"] == json!(true) {
                        let name = name_of(&task.input);
                        gates.gate(&format!("abort.{name}")).promise.await?;
                    }
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async { Ok(Some(aborted_without_reason())) }.boxed()
                            }),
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
    };
    // Waits on the tasks in its input, then completes; its abort handler ends it `aborted`.
    let waiter = {
        let mut waiter_phases = phases(
            "wait",
            Arc::new(|task, runtime, ctx| {
                async move {
                    let on = task.input["on"].clone();
                    runtime
                        .commit(
                            Box::new(move |_tx, _current| {
                                async move {
                                    Ok(Some(next(json!({
                                        "status": "waiting",
                                        "checkpoint": { "phase": "done" },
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
        );
        waiter_phases.insert(
            "done".to_owned(),
            Arc::new(|_task, runtime, ctx| {
                async move {
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async { Ok(Some(completed(JsonValue::Null))) }.boxed()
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
            name: "test.waiter".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "wait" }))),
            phases: waiter_phases,
            abort: abort_aborted(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    };
    // Tries to create, in the commit that ends it, a conversation it owns with a held task in it, named by its input.
    let spawner = {
        let hold = hold.clone();
        define_task(TaskDefinition {
            name: "test.spawner".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "spawn" }))),
            phases: phases(
                "spawn",
                Arc::new(move |task, runtime, ctx| {
                    let hold = hold.clone();
                    async move {
                        let (id, name) = (task.id, name_of(&task.input));
                        runtime
                            .commit(
                                Box::new(move |tx, _current| {
                                    async move {
                                        let child = tx
                                            .create_conversation(ConversationOwnership::Task {
                                                task_id: id,
                                            })
                                            .await?;
                                        tx.create_task(
                                            &hold,
                                            json!({ "name": name }),
                                            in_conversation(child.id, false),
                                        )
                                        .await?;
                                        Ok(Some(completed(JsonValue::Null)))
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
            abort: abort_aborted(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    };
    // Never registered: aborting it can only orphan it.
    let unregistered = define_task(TaskDefinition {
        name: "test.unregistered".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "hold" }))),
        phases: phases(
            "hold",
            Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed()),
        ),
        abort: Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task");
    Tasks {
        gates,
        hold,
        waiter,
        spawner,
        unregistered,
    }
}

/// `{ ownership: { kind: "conversation" } }`.
fn conversation_owned() -> TaskOptions {
    TaskOptions::new(TaskOwnership::Conversation)
}

/// `{ ownership: { kind: "conversation" }, conversationId, background }`.
fn in_conversation(conversation_id: ConversationId, background: bool) -> TaskOptions {
    let mut options = TaskOptions::new(TaskOwnership::Conversation);
    options.conversation_id = Some(conversation_id);
    if background {
        options.background = Some(true);
    }
    options
}

/// `{ ownership: { kind: "task", taskId } }`.
fn task_owned(task_id: TaskId) -> TaskOptions {
    TaskOptions::new(TaskOwnership::Task { task_id })
}

fn owned_by(task_id: TaskId) -> ConversationOwnership {
    ConversationOwnership::Task { task_id }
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

/// `conversation.commit((tx) => tx.createTask(Hold, { name }, { ownership: { kind: "conversation" } }))`.
async fn create(t: &Tasks, conversation: &dyn Conversation, input: JsonValue) -> TaskId {
    let hold = t.hold.clone();
    commit(conversation, move |tx| {
        async move { tx.create_task(&hold, input, conversation_owned()).await }.boxed()
    })
    .await
}

/// `(tx as { setTask }).setTask(...)` in a commit of the Harness's Session: `change` edits the records it reads.
async fn set_tasks(
    harness: &dyn Harness,
    ids: Vec<TaskId>,
    edit: impl Fn(&mut TaskRecord) + Send + Sync + 'static,
) {
    harness_impl(harness)
        .expect("a Harness")
        .session()
        .commit_with(
            change(move |tx| {
                async move {
                    // Reads before the first write.
                    let mut records = Vec::new();
                    for id in ids {
                        records.push(tx.task(id).await?.expect("a task"));
                    }
                    for mut record in records {
                        edit(&mut record);
                        tx.set_task(record)?;
                    }
                    Ok(())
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

fn state(value: JsonValue) -> pi_durable::types::TaskState {
    serde_json::from_value(value).expect("a task state")
}

struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    reports: Arc<Mutex<Vec<AbortReason>>>,
}

async fn open_harness(t: &Tasks, storage: Arc<dyn Storage>) -> Opened {
    let opened = open_tasks(
        storage,
        vec![
            AnyTask::from(t.hold.clone()),
            AnyTask::from(t.waiter.clone()),
            AnyTask::from(t.spawner.clone()),
        ],
        OpenTasksOptions::default(),
    )
    .await
    .unwrap();
    let root = opened.harness.root(&context(), None).await.unwrap();
    opened.harness.resume().unwrap();
    Opened {
        harness: opened.harness,
        root,
        reports: opened.reports,
    }
}

async fn open_memory(t: &Tasks) -> Opened {
    open_harness(t, Arc::new(MemoryStorage::new())).await
}

#[derive(Clone, Copy)]
struct Tree {
    owner: TaskId,
    child: ConversationId,
    inner: TaskId,
}

#[derive(Default, Clone, Copy)]
struct ChildOptions {
    background: bool,
    slow_inner: bool,
    slow_owner: bool,
}

/// In `parent`, stage task `owner` and a conversation it owns holding task `inner`, in one commit.
async fn owned_child(
    t: &Tasks,
    parent: &dyn Conversation,
    name: &str,
    options: ChildOptions,
) -> Tree {
    let hold = t.hold.clone();
    let name = name.to_owned();
    commit(parent, move |tx| {
        async move {
            let mut owner_input = json!({ "name": name });
            if options.slow_owner {
                owner_input["slowAbort"] = json!(true);
            }
            let mut owner_options = conversation_owned();
            owner_options.background = Some(options.background);
            let owner = tx.create_task(&hold, owner_input, owner_options).await?;
            let child = tx.create_conversation(owned_by(owner)).await?;
            let mut inner_input = json!({ "name": format!("{name}.inner") });
            if options.slow_inner {
                inner_input["slowAbort"] = json!(true);
            }
            let inner = tx
                .create_task(&hold, inner_input, in_conversation(child.id, false))
                .await?;
            Ok(Tree {
                owner,
                child: child.id,
                inner,
            })
        }
        .boxed()
    })
    .await
}

fn background() -> ChildOptions {
    ChildOptions {
        background: true,
        ..ChildOptions::default()
    }
}

/// Poll `check` in real time until it holds.
#[track_caller]
fn wait_until<F, Fut>(check: F) -> impl std::future::Future<Output = ()>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = bool> + Send + 'static,
{
    wait_for(
        move || -> BoxFuture<'static, bool> { check().boxed() },
        None,
    )
}

/// Mark a conversation busy with `task` standing in for its run, so submissions queue.
async fn busy(conversation: &dyn Conversation, task: TaskId) {
    let id = conversation.id();
    commit(conversation, move |tx| {
        async move {
            let live = tx.doc(&LIVE_DOC.erased(), DocArgs::owned(id), None).await?;
            live.set(
                "run",
                Json::from(json!({ "taskId": task, "inputs": [], "turns": 0 })),
            )
            .map_err(AbortReason::error)
        }
        .boxed()
    })
    .await;
}

/// The task's committed state as JSON.
async fn status(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let record = harness
        .get_task(id, &context())
        .await
        .unwrap()
        .expect("a task");
    json_of(&record.state)
}

/// Whether the task's committed state has `status`.
fn status_is(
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

/// Wait until the task carries an abort mark.
fn abort_requested(
    harness: &Arc<dyn Harness>,
    id: TaskId,
) -> impl std::future::Future<Output = ()> {
    let harness = harness.clone();
    wait_until(move || {
        let harness = harness.clone();
        async move {
            harness
                .get_task(id, &context())
                .await
                .unwrap()
                .expect("a task")
                .abort_requested
        }
    })
}

/// `(await harness.waitForTask(id, context)).state.outcome` as JSON.
async fn outcome(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let settled = harness.wait_for_task(id, &context()).await.unwrap();
    json_of(&settled.state)["outcome"].clone()
}

async fn outcome_status(harness: &dyn Harness, id: TaskId) -> String {
    outcome(harness, id).await["status"]
        .as_str()
        .expect("an outcome status")
        .to_owned()
}

/// Whether the future settles while pending work flushes.
async fn settles(future: BoxFuture<'static, Result<(), AbortReason>>) -> bool {
    let mut future = pin!(maybe_done(future));
    settled(future.as_mut()).await
}

/// A write that affects model context, so it queues while busy; a data-only write would be appended at once.
fn queued_note(text: &str) -> JsonValue {
    json!({ "kind": "note", "model": [{ "role": "user", "content": text, "timestamp": 0 }] })
}

async fn submission_status(harness: &dyn Harness, id: SubmissionId) -> JsonValue {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("a submission");
    json_of(&submission.status(&context()).await.unwrap())
}

#[track_caller]
fn assert_match(actual: &JsonValue, expected: &JsonValue) {
    crate::session_support::assert_match_object(actual, expected);
}

fn temp_path() -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-ownership-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

/// What a [`Hooked`] storage does before a commit: `None` to go on, or a future to wait for first.
pub(crate) type BeforeCommit =
    Arc<dyn Fn(&[Vec<StorageWrite>]) -> Option<BoxFuture<'static, ()>> + Send + Sync>;

/// Whether a [`Hooked`] storage refuses a batch.
pub(crate) type Refuses = Arc<dyn Fn(&[StorageWrite]) -> bool + Send + Sync>;

/// A Storage that delegates every method, holding or refusing commits as its hooks say.
pub(crate) struct Hooked {
    pub(crate) inner: Arc<dyn Storage>,
    pub(crate) before: Option<BeforeCommit>,
    pub(crate) refuses: Option<(Refuses, AbortReason)>,
}

/// Whether a write marks task `id`.
fn marks(write: &StorageWrite, id: Option<TaskId>) -> bool {
    match write {
        StorageWrite::Task { value } => Some(value.id) == id && value.abort_requested,
        _ => false,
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
        if let Some(wait) = self.before.as_ref().and_then(|before| before(batches)) {
            wait.await;
        }
        match &self.refuses {
            Some((refuses, error)) => {
                refusing_at(
                    self.inner.as_ref(),
                    batches,
                    receive,
                    commit_context,
                    |writes| refuses(writes),
                    error.clone(),
                )
                .await
            }
            None => self.inner.commit(batches, receive, commit_context).await,
        }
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

/// The entries the Harness's walks down visited so far.
fn walked(harness: &dyn Harness) -> usize {
    harness_impl(harness).expect("a Harness").walked_entries()
}

mod ownership {
    use super::*;

    #[tokio::test]
    async fn keeps_a_conversation_busy_while_its_owned_foreground_subtree_has_live_work_holding_the_completed_owner()
     {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let tree = owned_child(&t, root.as_ref(), "owner", ChildOptions::default()).await;
        t.open("owner", Ending::Completed);
        status_is(&harness, tree.owner, "completing").await;
        let mut idle = pin!(maybe_done(root.wait_for_idle(&context())));
        assert!(!settled(idle.as_mut()).await);
        assert!(!settles(harness.wait_for_idle(&context())).await);
        t.open("owner.inner", Ending::Completed);
        idle.as_mut().await;
        idle.as_mut().take_output().unwrap().unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(
            status(harness.as_ref(), tree.owner).await["outcome"]["status"],
            "completed"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn holds_an_owner_for_work_in_a_conversation_its_ended_child_task_owns() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let hold = t.hold.clone();
        let (owner, child, conversation) = commit(root.as_ref(), move |tx| {
            async move {
                let owner = tx
                    .create_task(&hold, json!({ "name": "owner" }), conversation_owned())
                    .await?;
                let child = tx
                    .create_task(&hold, json!({ "name": "child" }), task_owned(owner))
                    .await?;
                let conversation = tx.create_conversation(owned_by(child)).await?;
                Ok((owner, child, conversation.id))
            }
            .boxed()
        })
        .await;
        t.open("child", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), child).await, "completed");
        // The ended child's conversation still belongs to the owner above it.
        let handle = harness
            .conversation(conversation, &context())
            .await
            .unwrap()
            .unwrap();
        create(&t, handle.as_ref(), json!({ "name": "late" })).await;
        t.open("owner", Ending::Completed);
        status_is(&harness, owner, "completing").await;
        t.open("late", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), owner).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cascades_through_ended_tasks_into_an_owned_background_subtree_when_aborting_across_background()
     {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        // root conversation -> A -> B -> conversation -> background C -> D
        let hold = t.hold.clone();
        let (a, _b, c, d) = commit(root.as_ref(), move |tx| {
            async move {
                let a = tx
                    .create_task(&hold, json!({ "name": "a" }), conversation_owned())
                    .await?;
                let b = tx
                    .create_task(&hold, json!({ "name": "b" }), task_owned(a))
                    .await?;
                let conversation = tx.create_conversation(owned_by(b)).await?;
                let c = tx
                    .create_task(
                        &hold,
                        json!({ "name": "c" }),
                        in_conversation(conversation.id, true),
                    )
                    .await?;
                let d = tx
                    .create_task(&hold, json!({ "name": "d" }), task_owned(c))
                    .await?;
                Ok((a, b, c, d))
            }
            .boxed()
        })
        .await;
        t.open("b", Ending::Completed);
        t.open("a", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), a).await, "completed");
        root.abort(
            &context(),
            Some(ConversationAbortOptions {
                background: Some(true),
            }),
        )
        .await
        .unwrap();
        for id in [c, d] {
            assert_eq!(outcome_status(harness.as_ref(), id).await, "aborted");
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_ownership_queries_off_finished_subtrees() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        // Ended chains under a live owner, each ending in an empty owned conversation.
        let owner = create(&t, root.as_ref(), json!({ "name": "owner" })).await;
        let chains = 50;
        let mut ids: Vec<TaskId> = Vec::new();
        for n in 0..chains {
            let hold = t.hold.clone();
            let chain = commit(root.as_ref(), move |tx| {
                async move {
                    let first = tx
                        .create_task(
                            &hold,
                            json!({ "name": format!("c{n}.0") }),
                            task_owned(owner),
                        )
                        .await?;
                    let second = tx
                        .create_task(
                            &hold,
                            json!({ "name": format!("c{n}.1") }),
                            task_owned(first),
                        )
                        .await?;
                    tx.create_conversation(owned_by(second)).await?;
                    Ok([first, second])
                }
                .boxed()
            })
            .await;
            ids.extend(chain);
        }
        for n in 0..chains {
            t.open(&format!("c{n}.1"), Ending::Completed);
            t.open(&format!("c{n}.0"), Ending::Completed);
        }
        for id in ids {
            harness.wait_for_task(id, &context()).await.unwrap();
        }
        // Entries the walks down visit while the owner settles: one through every ended task visits hundreds; one over
        // live work alone, none below the owner.
        let before = walked(harness.as_ref());
        t.open("owner", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), owner).await, "completed");
        let entries = walked(harness.as_ref()) - before;
        assert!(entries < chains, "{entries} entries");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn tracks_ownership_chains_deeper_than_the_call_stack() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        // 20,000 tasks, each owning the next, created in one commit above a live leaf; they end top-down and hold.
        let depth = 20_000;
        let hold = t.hold.clone();
        let (top, leaf) = commit(root.as_ref(), move |tx| {
            async move {
                let top = tx
                    .create_task(&hold, json!({ "name": "top" }), conversation_owned())
                    .await?;
                let mut owner = top;
                for n in 0..depth {
                    owner = tx
                        .create_task(
                            &hold,
                            json!({ "name": format!("link{n}") }),
                            task_owned(owner),
                        )
                        .await?;
                }
                let leaf = tx
                    .create_task(&hold, json!({ "name": "leaf" }), task_owned(owner))
                    .await?;
                Ok((top, leaf))
            }
            .boxed()
        })
        .await;
        for n in 0..depth {
            t.open(&format!("link{n}"), Ending::Completed);
        }
        t.open("top", Ending::Completed);
        let harness_ = harness.clone();
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let harness = harness_.clone();
                async move { status(harness.as_ref(), top).await["status"] == "completing" }.boxed()
            },
            Some(60_000),
        )
        .await;
        t.open("leaf", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), leaf).await, "completed");
        assert_eq!(outcome_status(harness.as_ref(), top).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    /// Live P owns B, which owns A, which owns the empty conversation C.
    async fn chain(t: &Tasks, root: &dyn Conversation) -> (TaskId, TaskId, TaskId, ConversationId) {
        let hold = t.hold.clone();
        commit(root, move |tx| {
            async move {
                let p = tx
                    .create_task(&hold, json!({ "name": "p" }), conversation_owned())
                    .await?;
                let b = tx
                    .create_task(&hold, json!({ "name": "b" }), task_owned(p))
                    .await?;
                let a = tx
                    .create_task(&hold, json!({ "name": "a" }), task_owned(b))
                    .await?;
                let c = tx.create_conversation(owned_by(a)).await?;
                Ok((p, a, b, c.id))
            }
            .boxed()
        })
        .await
    }

    #[tokio::test]
    async fn holds_an_owner_for_work_a_commit_creates_below_ended_tasks_loaded_from_storage() {
        let t = tasks();
        let (_directory, path) = temp_path();
        let opened = open_harness(&t, sqlite(&path).await).await;
        // Live P owns B, which owns A, which owns the empty conversation C; B and A end.
        let (p, a, b, c) = chain(&t, opened.root.as_ref()).await;
        t.open("a", Ending::Completed);
        t.open("b", Ending::Completed);
        opened.harness.wait_for_task(a, &context()).await.unwrap();
        opened.harness.wait_for_task(b, &context()).await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        // After reopen, B and A are known only once a chain load reads them.
        let opened = open_harness(&t, sqlite(&path).await).await;
        let harness = opened.harness.clone();
        let c = harness.conversation(c, &context()).await.unwrap().unwrap();
        let d = create(&t, c.as_ref(), json!({ "name": "d" })).await;
        t.open("p", Ending::Completed);
        status_is(&harness, p, "completing").await;
        t.open("d", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), d).await, "completed");
        assert_eq!(outcome_status(harness.as_ref(), p).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn holds_an_owner_for_work_created_later_below_ended_tasks_without_a_reopen() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        // Live P owns B, which owns A, which owns the empty conversation C; B and A end, C stays.
        let (p, _a, b, c) = chain(&t, root.as_ref()).await;
        t.open("a", Ending::Completed);
        t.open("b", Ending::Completed);
        harness.wait_for_task(b, &context()).await.unwrap();
        let c = harness.conversation(c, &context()).await.unwrap().unwrap();
        let d = create(&t, c.as_ref(), json!({ "name": "d" })).await;
        t.open("p", Ending::Completed);
        status_is(&harness, p, "completing").await;
        t.open("d", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), d).await, "completed");
        assert_eq!(outcome_status(harness.as_ref(), p).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    struct Bridge {
        harness: Arc<dyn Harness>,
        root: Arc<dyn Conversation>,
        p: TaskId,
        c: Arc<dyn Conversation>,
    }

    impl Bridge {
        async fn create(&self, t: &Tasks, name: &str) -> TaskId {
            create(t, self.c.as_ref(), json!({ "name": name })).await
        }
    }

    // Live P owns `depth` ended tasks in a chain, the last owning conversation C, empty when they ended. Work started
    // in C later is still P's: every case below must reach it through the ended tasks.
    async fn ended_bridge(t: &Tasks, depth: usize) -> Bridge {
        let Opened { harness, root, .. } = open_memory(t).await;
        let hold = t.hold.clone();
        let (p, links, c) = commit(root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(
                        &hold,
                        json!({ "name": "p", "slowAbort": true }),
                        conversation_owned(),
                    )
                    .await?;
                let mut links: Vec<TaskId> = Vec::new();
                let mut owner = p;
                for n in 0..depth {
                    owner = tx
                        .create_task(
                            &hold,
                            json!({ "name": format!("link{n}") }),
                            task_owned(owner),
                        )
                        .await?;
                    links.push(owner);
                }
                let c = tx.create_conversation(owned_by(owner)).await?;
                Ok((p, links, c.id))
            }
            .boxed()
        })
        .await;
        for n in (0..depth).rev() {
            t.open(&format!("link{n}"), Ending::Completed);
        }
        for id in links {
            harness.wait_for_task(id, &context()).await.unwrap();
        }
        let c = harness.conversation(c, &context()).await.unwrap().unwrap();
        Bridge {
            harness,
            root,
            p,
            c,
        }
    }

    async fn aborts_work_below_ended_tasks_with_their_live_owner(depth: usize) {
        let t = tasks();
        let bridge = ended_bridge(&t, depth).await;
        let harness = bridge.harness.clone();
        let d = bridge.create(&t, "d").await;
        harness.abort_task(bridge.p, &context()).await.unwrap();
        assert_eq!(outcome_status(harness.as_ref(), d).await, "aborted");
        // P's abort handler ran only after D ended.
        t.open("abort.p", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), bridge.p).await, "aborted");
        harness.close(&context()).await.unwrap();
    }

    async fn keeps_the_root_busy_and_aborts_with_it_work_below_ended_tasks(depth: usize) {
        let t = tasks();
        let bridge = ended_bridge(&t, depth).await;
        let harness = bridge.harness.clone();
        t.open("p", Ending::Completed);
        harness.wait_for_task(bridge.p, &context()).await.unwrap();
        // P has ended: D and D2 hang below ended tasks only, and are still the root conversation's work.
        let d = bridge.create(&t, "d").await;
        let d2 = bridge.create(&t, "d2").await;
        assert!(!settles(bridge.root.wait_for_idle(&context())).await);
        assert!(!settles(harness.wait_for_idle(&context())).await);
        bridge.root.abort(&context(), None).await.unwrap();
        for id in [d, d2] {
            assert_eq!(outcome_status(harness.as_ref(), id).await, "aborted");
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_work_below_2_ended_tasks_with_their_live_owner_which_waits_for_it() {
        aborts_work_below_ended_tasks_with_their_live_owner(2).await;
    }

    #[tokio::test]
    async fn keeps_the_root_busy_and_aborts_with_it_work_below_2_ended_tasks() {
        keeps_the_root_busy_and_aborts_with_it_work_below_ended_tasks(2).await;
    }

    #[tokio::test]
    async fn aborts_work_below_5_ended_tasks_with_their_live_owner_which_waits_for_it() {
        aborts_work_below_ended_tasks_with_their_live_owner(5).await;
    }

    #[tokio::test]
    async fn keeps_the_root_busy_and_aborts_with_it_work_below_5_ended_tasks() {
        keeps_the_root_busy_and_aborts_with_it_work_below_ended_tasks(5).await;
    }

    #[tokio::test]
    async fn reaches_work_below_ended_tasks_across_two_owned_conversations() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        // Live P -> ended B -> conversation C -> ended X -> ended A -> conversation C2; work starts in C2 later. X owns
        // no conversation, only the task A, so only owning a known task keeps it.
        let hold = t.hold.clone();
        let (p, b, _x, c2) = commit(root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(&hold, json!({ "name": "p" }), conversation_owned())
                    .await?;
                let b = tx
                    .create_task(&hold, json!({ "name": "b" }), task_owned(p))
                    .await?;
                let c = tx.create_conversation(owned_by(b)).await?;
                let x = tx
                    .create_task(&hold, json!({ "name": "x" }), in_conversation(c.id, false))
                    .await?;
                let a = tx
                    .create_task(&hold, json!({ "name": "a" }), task_owned(x))
                    .await?;
                let c2 = tx.create_conversation(owned_by(a)).await?;
                Ok((p, b, x, c2.id))
            }
            .boxed()
        })
        .await;
        t.open("a", Ending::Completed);
        t.open("x", Ending::Completed);
        t.open("b", Ending::Completed);
        harness.wait_for_task(b, &context()).await.unwrap();
        let c2 = harness.conversation(c2, &context()).await.unwrap().unwrap();
        let d = create(&t, c2.as_ref(), json!({ "name": "d" })).await;
        t.open("p", Ending::Completed);
        status_is(&harness, p, "completing").await;
        assert!(!settles(root.wait_for_idle(&context())).await);
        root.abort(&context(), None).await.unwrap();
        assert_eq!(outcome_status(harness.as_ref(), d).await, "aborted");
        assert_eq!(outcome_status(harness.as_ref(), p).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    async fn frees_an_owner_once_the_last_work_below_ended_tasks_ends(completes: bool) {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        // Live P owns B, which owns A, which owns conversation C with background Z and, later, foreground D.
        let hold = t.hold.clone();
        let (p, _a, b, c, z) = commit(root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(&hold, json!({ "name": "p" }), conversation_owned())
                    .await?;
                let b = tx
                    .create_task(&hold, json!({ "name": "b" }), task_owned(p))
                    .await?;
                let a = tx
                    .create_task(&hold, json!({ "name": "a" }), task_owned(b))
                    .await?;
                let c = tx.create_conversation(owned_by(a)).await?;
                let z = tx
                    .create_task(&hold, json!({ "name": "z" }), in_conversation(c.id, true))
                    .await?;
                Ok((p, a, b, c.id, z))
            }
            .boxed()
        })
        .await;
        t.open("a", Ending::Completed);
        t.open("b", Ending::Completed);
        harness.wait_for_task(b, &context()).await.unwrap();
        let c = harness.conversation(c, &context()).await.unwrap().unwrap();
        let d = create(&t, c.as_ref(), json!({ "name": "d", "slowAbort": true })).await;
        if completes {
            t.open("p", Ending::Completed);
            status_is(&harness, p, "completing").await;
        } else {
            // P waits for D's abort before its own abort handler runs.
            harness.abort_task(p, &context()).await.unwrap();
            abort_requested(&harness, d).await;
        }
        // Z ends first, D last.
        t.open("z", Ending::Completed);
        harness.wait_for_task(z, &context()).await.unwrap();
        if completes {
            t.open("d", Ending::Completed);
        } else {
            t.open("abort.d", Ending::Completed);
        }
        harness.wait_for_task(d, &context()).await.unwrap();
        let expected = if completes { "completed" } else { "aborted" };
        assert_eq!(outcome_status(harness.as_ref(), p).await, expected);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn frees_an_owner_that_completes_once_the_last_work_below_ended_tasks_ends_after_a_background_task_there()
     {
        frees_an_owner_once_the_last_work_below_ended_tasks_ends(true).await;
    }

    #[tokio::test]
    async fn frees_an_owner_that_is_aborted_once_the_last_work_below_ended_tasks_ends_after_a_background_task_there()
     {
        frees_an_owner_once_the_last_work_below_ended_tasks_ends(false).await;
    }

    // A multi-thread runtime: the Harness's core runs on its own thread whatever the caller's runtime, so no job reads
    // the scheduler between a commit's writer unregistering its keys and its publication, which finalized a sibling
    // twice ("Task N is already terminal") while jobs ran on the caller's worker threads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn finalizes_many_held_siblings_that_end_together_in_one_pass() {
        finalizes_many_held_siblings().await;
    }

    /// The body of `finalizes_many_held_siblings_that_end_together_in_one_pass`, which `rust_port` repeats.
    pub(super) async fn finalizes_many_held_siblings() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        // Top holds 1000 held children, each holding one live leaf; the leaves end in one commit.
        let count = 1000;
        let hold = t.hold.clone();
        let (top, leaves) = commit(root.as_ref(), move |tx| {
            async move {
                let top = tx
                    .create_task(&hold, json!({ "name": "top" }), conversation_owned())
                    .await?;
                let mut siblings: Vec<TaskId> = Vec::new();
                for n in 0..count {
                    siblings.push(
                        tx.create_task(&hold, json!({ "name": format!("s{n}") }), task_owned(top))
                            .await?,
                    );
                }
                // Leaves in reverse sibling order: the last sibling is freed first, so a holder checked after each freed
                // sibling would scan the siblings already finalized each time.
                let mut leaves: Vec<TaskId> = Vec::new();
                for n in (0..count).rev() {
                    let owner = siblings[n];
                    leaves.push(
                        tx.create_task(
                            &hold,
                            json!({ "name": format!("l{n}") }),
                            task_owned(owner),
                        )
                        .await?,
                    );
                }
                Ok((top, leaves))
            }
            .boxed()
        })
        .await;
        for n in 0..count {
            t.open(&format!("s{n}"), Ending::Completed);
        }
        t.open("top", Ending::Completed);
        let harness_ = harness.clone();
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let harness = harness_.clone();
                async move { status(harness.as_ref(), top).await["status"] == "completing" }.boxed()
            },
            Some(30_000),
        )
        .await;
        // Entries the walks down visit while it all finalizes: one pass is linear, a recheck per sibling quadratic
        // (~500,000).
        let before = walked(harness.as_ref());
        // Reads before the first write. Ended last to first, so a holder checked after each sibling would scan the
        // ones already finalized every time.
        set_tasks(harness.as_ref(), leaves, |record| {
            record.state = state(json!({ "status": "terminal", "outcome": { "status": "completed", "result": null } }));
        })
        .await;
        assert_eq!(outcome_status(harness.as_ref(), top).await, "completed");
        let entries = walked(harness.as_ref()) - before;
        assert!(entries < count * 20, "{entries} entries");
        harness.close(&context()).await.unwrap();
    }

    // Pins the Transaction rule that a conversation cannot be created in the commit that ends its owner task.
    #[tokio::test]
    async fn rejects_a_conversation_created_in_the_commit_that_ends_its_owner_task() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let spawner_task = t.spawner.clone();
        let spawner = commit(root.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &spawner_task,
                    json!({ "name": "spawned" }),
                    conversation_owned(),
                )
                .await
            }
            .boxed()
        })
        .await;
        let settled = outcome(harness.as_ref(), spawner).await;
        assert_eq!(settled["status"], "faulted");
        let message = settled["error"]["message"].as_str().expect("a message");
        let id = json!(spawner);
        assert!(
            [
                format!("Conversation owner task {id} is completing"),
                format!("Conversation owner task {id} is terminal"),
            ]
            .contains(&message.to_owned()),
            "{message}"
        );
        assert_eq!(
            settled,
            json!({ "status": "faulted", "error": { "message": message } })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stops_idle_traversal_at_a_background_owner() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let tree = owned_child(&t, root.as_ref(), "background", background()).await;
        root.wait_for_idle(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        // The background child is its own scope.
        let child = harness
            .conversation(tree.child, &context())
            .await
            .unwrap()
            .unwrap();
        assert!(!settles(child.wait_for_idle(&context())).await);
        child.abort(&context(), None).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cascades_an_abort_mark_to_the_owned_foreground_subtree_and_withdraws_its_queued_inputs()
     {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let tree = owned_child(&t, root.as_ref(), "owner", ChildOptions::default()).await;
        let nested = harness
            .conversation(tree.child, &context())
            .await
            .unwrap()
            .unwrap();
        let deeper = owned_child(&t, nested.as_ref(), "deeper", ChildOptions::default()).await;
        let shielded = owned_child(&t, nested.as_ref(), "shielded", background()).await;
        // Busy conversations queue submissions; the inner task stands in for the child's run.
        busy(nested.as_ref(), tree.inner).await;
        let queued = nested
            .submit(
                draft(json!({ "type": "input", "content": "later" })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        assert_eq!(
            harness.abort_task(tree.owner, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        for id in [tree.owner, tree.inner, deeper.owner, deeper.inner] {
            assert_eq!(outcome_status(harness.as_ref(), id).await, "aborted");
        }
        // A nested background owner is a boundary.
        assert_ne!(
            status(harness.as_ref(), shielded.owner).await["status"],
            "terminal"
        );
        assert_ne!(
            status(harness.as_ref(), shielded.inner).await["status"],
            "terminal"
        );
        assert_match(
            &submission_status(harness.as_ref(), queued).await,
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        harness
            .abort_task(shielded.owner, &context())
            .await
            .unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cascades_a_failed_owner_but_not_a_completed_one() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let failed = owned_child(&t, root.as_ref(), "failed", ChildOptions::default()).await;
        let completed_tree = owned_child(&t, root.as_ref(), "done", ChildOptions::default()).await;
        t.open("failed", Ending::Failed);
        t.open("done", Ending::Completed);
        assert_eq!(
            outcome_status(harness.as_ref(), failed.inner).await,
            "aborted"
        );
        assert_eq!(
            outcome_status(harness.as_ref(), failed.owner).await,
            "failed"
        );
        status_is(&harness, completed_tree.owner, "completing").await;
        assert_ne!(
            status(harness.as_ref(), completed_tree.inner).await["status"],
            "terminal"
        );
        t.open("done.inner", Ending::Completed);
        assert_eq!(
            outcome_status(harness.as_ref(), completed_tree.owner).await,
            "completed"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_a_background_task_directly_with_its_ordinary_subtree() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let tree = owned_child(&t, root.as_ref(), "background", background()).await;
        harness.abort_task(tree.owner, &context()).await.unwrap();
        assert_eq!(
            outcome_status(harness.as_ref(), tree.inner).await,
            "aborted"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_a_conversation_queued_inputs_withdrawn_writes_kept_foreground_work_aborted_background_kept()
     {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let foreground =
            owned_child(&t, root.as_ref(), "foreground", ChildOptions::default()).await;
        let background = owned_child(&t, root.as_ref(), "background", background()).await;
        busy(root.as_ref(), foreground.owner).await;
        let input = root
            .submit(
                draft(json!({ "type": "input", "content": "later" })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        let write = root
            .submit(
                draft(json!({ "type": "write", "entry": queued_note("w") })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        root.abort(&context(), None).await.unwrap();
        for id in [foreground.owner, foreground.inner] {
            assert_eq!(status(harness.as_ref(), id).await["status"], "terminal");
        }
        assert_ne!(
            status(harness.as_ref(), background.owner).await["status"],
            "terminal"
        );
        assert_ne!(
            status(harness.as_ref(), background.inner).await["status"],
            "terminal"
        );
        assert_match(
            &submission_status(harness.as_ref(), input).await,
            &json!({ "reason": "aborted" }),
        );
        assert_eq!(
            submission_status(harness.as_ref(), write).await["status"],
            "queued"
        );
        harness
            .abort_task(background.owner, &context())
            .await
            .unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_work_created_below_a_held_failed_owner_but_not_below_a_terminal_one() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let tree = owned_child(
            &t,
            root.as_ref(),
            "owner",
            ChildOptions {
                slow_inner: true,
                ..ChildOptions::default()
            },
        )
        .await;
        t.open("owner", Ending::Failed);
        abort_requested(&harness, tree.inner).await;
        assert_eq!(
            status(harness.as_ref(), tree.owner).await["status"],
            "completing"
        );
        let child = harness
            .conversation(tree.child, &context())
            .await
            .unwrap()
            .unwrap();
        let during = create(&t, child.as_ref(), json!({ "name": "during" })).await;
        assert_eq!(outcome_status(harness.as_ref(), during).await, "aborted");
        t.open("abort.owner.inner", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), tree.owner).await, "failed");
        // A terminal owner never cascades: interrogating its conversation runs normally.
        let after = create(&t, child.as_ref(), json!({ "name": "after" })).await;
        t.open("after", Ending::Completed);
        assert_eq!(outcome_status(harness.as_ref(), after).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn withdraws_queued_inputs_below_the_aborted_task_but_keeps_its_own_conversation_s_queue_and_queued_writes()
     {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let tree = owned_child(&t, root.as_ref(), "owner", ChildOptions::default()).await;
        let child = harness
            .conversation(tree.child, &context())
            .await
            .unwrap()
            .unwrap();
        busy(root.as_ref(), tree.owner).await;
        busy(child.as_ref(), tree.inner).await;
        let own = root
            .submit(
                draft(json!({ "type": "input", "content": "own" })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        let below = child
            .submit(
                draft(json!({ "type": "input", "content": "below" })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        let write = child
            .submit(
                draft(json!({ "type": "write", "entry": queued_note("w") })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        harness.abort_task(tree.owner, &context()).await.unwrap();
        harness.wait_for_task(tree.inner, &context()).await.unwrap();
        assert_eq!(
            submission_status(harness.as_ref(), own).await["status"],
            "queued"
        );
        assert_eq!(
            submission_status(harness.as_ref(), below).await["status"],
            "unanswered"
        );
        assert_eq!(
            submission_status(harness.as_ref(), write).await["status"],
            "queued"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_nested_background_owner_s_subtree_when_its_cancelled_background_owner_is_aborted()
     {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let outer = owned_child(&t, root.as_ref(), "outer", background()).await;
        let outer_child = harness
            .conversation(outer.child, &context())
            .await
            .unwrap()
            .unwrap();
        let inner = owned_child(&t, outer_child.as_ref(), "inner", background()).await;
        harness.abort_task(outer.owner, &context()).await.unwrap();
        assert_eq!(
            outcome_status(harness.as_ref(), outer.inner).await,
            "aborted"
        );
        assert_ne!(
            status(harness.as_ref(), inner.owner).await["status"],
            "terminal"
        );
        assert_ne!(
            status(harness.as_ref(), inner.inner).await["status"],
            "terminal"
        );
        harness.abort_task(inner.owner, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn decides_idle_after_reopen_from_owner_edges_it_has_to_load_first() {
        let t = tasks();
        let (_directory, path) = temp_path();
        let opened = open_harness(&t, sqlite(&path).await).await;
        let foreground = owned_child(&t, opened.root.as_ref(), "fg", ChildOptions::default()).await;
        let foreground_child = opened
            .harness
            .conversation(foreground.child, &context())
            .await
            .unwrap()
            .unwrap();
        let deeper = owned_child(
            &t,
            foreground_child.as_ref(),
            "fg2",
            ChildOptions::default(),
        )
        .await;
        let background = owned_child(&t, opened.root.as_ref(), "bg", background()).await;
        t.open("fg", Ending::Completed);
        t.open("fg2", Ending::Completed);
        // Both owners hold their outcomes while the work below them runs.
        status_is(&opened.harness, foreground.owner, "completing").await;
        status_is(&opened.harness, deeper.owner, "completing").await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open_harness(&t, sqlite(&path).await).await;
        let harness = opened.harness.clone();
        // Two levels below completed foreground owners, the inner tasks keep the root busy.
        assert!(!settles(opened.root.wait_for_idle(&context())).await);
        assert!(!settles(harness.wait_for_idle(&context())).await);
        t.open("fg.inner", Ending::Completed);
        t.open("fg2.inner", Ending::Completed);
        // The background subtree does not count.
        opened.root.wait_for_idle(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(
            status(harness.as_ref(), foreground.owner).await["status"],
            "terminal"
        );
        assert_ne!(
            status(harness.as_ref(), background.inner).await["status"],
            "terminal"
        );
        harness
            .abort_task(background.owner, &context())
            .await
            .unwrap();
        harness.close(&context()).await.unwrap();
    }

    async fn derives_marks_a_crash_left_unapplied_at_open(
        abort_requested: bool,
        crashed: JsonValue,
    ) {
        let t = tasks();
        let (_directory, path) = temp_path();
        // Without a Harness, nothing derives marks: a cancelled owner with a live task below it.
        let session = create_session(sqlite(&path).await, None);
        let hold = t.hold.clone();
        let (owner, inner) = session
            .commit(
                tx_change(move |tx| {
                    async move {
                        let root = tx
                            .create_conversation(ConversationOwnership::Ownerless)
                            .await?;
                        let owner = tx
                            .create_task(
                                &hold,
                                json!({ "name": "gone" }),
                                in_conversation(root.id, false),
                            )
                            .await?;
                        let child = tx.create_conversation(owned_by(owner)).await?;
                        let inner = tx
                            .create_task(
                                &hold,
                                json!({ "name": "orphan" }),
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
                        record.abort_requested = abort_requested;
                        record.state = state(crashed);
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

        let Opened { harness, .. } = open_harness(&t, sqlite(&path).await).await;
        assert_eq!(outcome_status(harness.as_ref(), inner).await, "aborted");
        // The owner finishes only after the work below it.
        let outcome = outcome_status(harness.as_ref(), owner).await;
        assert_eq!(outcome, if abort_requested { "aborted" } else { "failed" });
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn derives_marks_a_crash_left_unapplied_below_a_held_failed_owner_at_open() {
        derives_marks_a_crash_left_unapplied_at_open(
            false,
            json!({ "status": "completing", "outcome": { "status": "failed", "error": { "message": "crash" } } }),
        )
        .await;
    }

    #[tokio::test]
    async fn derives_marks_a_crash_left_unapplied_below_an_abort_marked_owner_at_open() {
        derives_marks_a_crash_left_unapplied_at_open(
            true,
            json!({ "status": "pending", "checkpoint": { "phase": "hold" } }),
        )
        .await;
    }

    #[tokio::test]
    async fn withdraws_an_input_queued_below_a_held_failed_owner_after_its_cascade() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let tree = owned_child(
            &t,
            root.as_ref(),
            "owner",
            ChildOptions {
                slow_inner: true,
                ..ChildOptions::default()
            },
        )
        .await;
        let child = harness
            .conversation(tree.child, &context())
            .await
            .unwrap()
            .unwrap();
        // The inner task stands in for the child's run, which stays busy after the cascade.
        busy(child.as_ref(), tree.inner).await;
        t.open("owner", Ending::Failed);
        abort_requested(&harness, tree.inner).await;
        let late = child
            .submit(
                draft(json!({ "type": "input", "content": "late" })),
                &context(),
            )
            .await
            .unwrap();
        assert_match(
            &json_of(&late.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        t.open("abort.owner.inner", Ending::Completed);
        harness.wait_for_task(tree.owner, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn marks_work_admitted_after_reopen_below_a_cancelled_owner_whose_edge_was_not_loaded() {
        let t = Arc::new(tasks());
        let (_directory, path) = temp_path();
        let opened = open_harness(&t, sqlite(&path).await).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the `close()` after the awaited
        // `abortTask()` seals before the drain starts the owner's abort handler.
        let harness = opened.harness.clone();
        let tree = harness
            .run_on_core({
                let t = t.clone();
                move || async move {
                    let tree = owned_child(
                        &t,
                        opened.root.as_ref(),
                        "owner",
                        ChildOptions {
                            slow_owner: true,
                            ..ChildOptions::default()
                        },
                    )
                    .await;
                    t.open("owner.inner", Ending::Completed);
                    opened
                        .harness
                        .wait_for_task(tree.inner, &context())
                        .await
                        .unwrap();
                    // The owner stays live and cancelled in its slow abort handler.
                    opened
                        .harness
                        .abort_task(tree.owner, &context())
                        .await
                        .unwrap();
                    opened.harness.close(&context()).await.unwrap();
                    tree
                }
            })
            .await;

        // The child is empty at open, so nothing loads its edge until new work arrives.
        let opened = open_harness(&t, sqlite(&path).await).await;
        let harness = opened.harness.clone();
        let child = harness
            .conversation(tree.child, &context())
            .await
            .unwrap()
            .unwrap();
        let late = create(&t, child.as_ref(), json!({ "name": "late" })).await;
        assert_eq!(outcome_status(harness.as_ref(), late).await, "aborted");
        t.open("abort.owner", Ending::Completed);
        assert_eq!(
            outcome_status(harness.as_ref(), tree.owner).await,
            "aborted"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cascades_from_an_owner_the_scheduler_orphans() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let (unregistered, hold) = (t.unregistered.clone(), t.hold.clone());
        let (owner, inner) = commit(root.as_ref(), move |tx| {
            async move {
                let owner = tx
                    .create_task(
                        &unregistered,
                        json!({ "name": "unregistered" }),
                        conversation_owned(),
                    )
                    .await?;
                let child = tx.create_conversation(owned_by(owner)).await?;
                let inner = tx
                    .create_task(
                        &hold,
                        json!({ "name": "below" }),
                        in_conversation(child.id, false),
                    )
                    .await?;
                Ok((owner, inner))
            }
            .boxed()
        })
        .await;
        assert_eq!(
            harness.abort_task(owner, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(
            outcome(harness.as_ref(), owner).await,
            json!({ "status": "orphaned", "reason": "missing_task" })
        );
        assert_eq!(outcome_status(harness.as_ref(), inner).await, "aborted");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cancels_only_the_caller_s_wait_never_the_shared_work() {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let tree = owned_child(&t, root.as_ref(), "owner", ChildOptions::default()).await;
        let waiting = AbortController::new();
        let idle = root.wait_for_idle(&with_abort_signal(waiting.signal(), &context()));
        waiting.abort(Some(crate::session_support::plain_error("stop waiting")));
        let error = idle.await.unwrap_err();
        assert!(message(&error).contains("stop waiting"), "{error}");
        assert_ne!(
            status(harness.as_ref(), tree.inner).await["status"],
            "terminal"
        );

        // Cancelling an abort after its commit leaves the marks in place.
        let slow = owned_child(&t, root.as_ref(), "slow", ChildOptions::default()).await;
        set_tasks(harness.as_ref(), vec![slow.owner], |record| {
            record.input = json!({ "name": "slow", "slowAbort": true });
        })
        .await;
        let aborting = AbortController::new();
        let abort = root.abort(&with_abort_signal(aborting.signal(), &context()), None);
        let abort = tokio::spawn(abort);
        abort_requested(&harness, slow.owner).await;
        aborting.abort(Some(crate::session_support::plain_error("stop aborting")));
        let error = abort.await.unwrap().unwrap_err();
        assert!(message(&error).contains("stop aborting"), "{error}");
        t.open("abort.slow", Ending::Completed);
        for id in [tree.owner, tree.inner, slow.owner, slow.inner] {
            assert_eq!(outcome_status(harness.as_ref(), id).await, "aborted");
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_a_waiting_child_whose_awaited_task_completes_in_the_commit_that_marks_its_owner()
     {
        let t = tasks();
        let Opened { harness, root, .. } = open_memory(&t).await;
        let (hold, waiter) = (t.hold.clone(), t.waiter.clone());
        let (owner, dependency, blocked) = commit(root.as_ref(), move |tx| {
            async move {
                let owner = tx
                    .create_task(&hold, json!({ "name": "owner" }), conversation_owned())
                    .await?;
                let child = tx.create_conversation(owned_by(owner)).await?;
                let dependency = tx
                    .create_task(&hold, json!({ "name": "dependency" }), conversation_owned())
                    .await?;
                let blocked = tx
                    .create_task(
                        &waiter,
                        json!({ "on": [dependency] }),
                        in_conversation(child.id, false),
                    )
                    .await?;
                Ok((owner, dependency, blocked))
            }
            .boxed()
        })
        .await;
        let gates = t.gates.clone();
        wait_until(move || {
            let gates = gates.clone();
            async move { gates.runs("dependency") == 1 && gates.runs("owner") == 1 }
        })
        .await;
        status_is(&harness, blocked, "waiting").await;
        // One commit completes the dependency and marks the owner.
        harness_impl(harness.as_ref())
            .unwrap()
            .session()
            .commit_with(
                change(move |tx| {
                    async move {
                        let mut completed_dependency = tx.task(dependency).await?.expect("the dependency");
                        let mut marked = tx.task(owner).await?.expect("the owner");
                        completed_dependency.state = state(
                            json!({ "status": "terminal", "outcome": { "status": "completed", "result": null } }),
                        );
                        tx.set_task(completed_dependency)?;
                        marked.abort_requested = true;
                        tx.set_task(marked)
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(outcome_status(harness.as_ref(), blocked).await, "aborted");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn applies_marks_found_through_an_edge_loaded_after_reopen_once_a_failed_cascade_commit_is_reopened()
     {
        let t = Arc::new(tasks());
        let (_directory, path) = temp_path();
        let opened = open_harness(&t, sqlite(&path).await).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the `close()` after the awaited
        // `abortTask()` seals before the drain starts the owner's abort handler.
        let harness = opened.harness.clone();
        let tree = harness
            .run_on_core({
                let t = t.clone();
                move || async move {
                    let tree = owned_child(
                        &t,
                        opened.root.as_ref(),
                        "owner",
                        ChildOptions {
                            slow_owner: true,
                            ..ChildOptions::default()
                        },
                    )
                    .await;
                    t.open("owner.inner", Ending::Completed);
                    opened
                        .harness
                        .wait_for_task(tree.inner, &context())
                        .await
                        .unwrap();
                    opened
                        .harness
                        .abort_task(tree.owner, &context())
                        .await
                        .unwrap();
                    opened.harness.close(&context()).await.unwrap();
                    tree
                }
            })
            .await;

        let reject_mark: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let refused = reject_mark.clone();
        // The batch that marks `reject_mark` is refused.
        let storage = Arc::new(Hooked {
            inner: sqlite(&path).await,
            before: None,
            refuses: Some((
                Arc::new(move |writes: &[StorageWrite]| {
                    let mut reject = refused.lock();
                    let marks = writes.iter().any(|write| marks(write, *reject));
                    if marks {
                        *reject = None;
                    }
                    marks
                }),
                crate::session_support::plain_error("disk gone"),
            )),
        });
        let opened = open_harness(&t, storage).await;
        let child = opened
            .harness
            .conversation(tree.child, &context())
            .await
            .unwrap()
            .unwrap();
        let hold = t.hold.clone();
        let late = commit(child.as_ref(), move |tx| {
            async move {
                let id = tx
                    .create_task(&hold, json!({ "name": "late" }), conversation_owned())
                    .await?;
                *reject_mark.lock() = Some(id);
                Ok(id)
            }
            .boxed()
        })
        .await;
        // The failed cascade commit fails the Harness. `closed` settles once its invocations have ended, and the
        // owner's abort handler ignores its signal: let it return.
        t.open("abort.owner", Ending::Completed);
        assert!(matches!(
            opened.harness.closed().await,
            SessionEnd::Failed { .. }
        ));
        opened.harness.close(&context()).await.unwrap();
        // Reopening derives the mark again.
        let opened = open_harness(&t, sqlite(&path).await).await;
        assert_eq!(
            outcome_status(opened.harness.as_ref(), late).await,
            "aborted"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_the_harness_on_a_failed_cascade_commit_and_reopening_applies_the_cascade() {
        let t = tasks();
        let failure = crate::session_support::plain_error("disk gone");
        let fail_mark: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let refused = fail_mark.clone();
        let controlled = Arc::new(ControlledStorage::new());
        let storage = Arc::new(Hooked {
            inner: controlled.clone(),
            before: None,
            refuses: Some((
                Arc::new(move |writes: &[StorageWrite]| {
                    let mut fail = refused.lock();
                    let marks = writes.iter().any(|write| marks(write, *fail));
                    if marks {
                        *fail = None;
                    }
                    marks
                }),
                failure.clone(),
            )),
        });
        let Opened {
            harness,
            root,
            reports,
        } = open_harness(&t, storage.clone()).await;
        let tree = owned_child(&t, root.as_ref(), "owner", ChildOptions::default()).await;
        *fail_mark.lock() = Some(tree.inner);
        t.open("owner", Ending::Failed);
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
        let reopened = open_harness(&t, storage).await;
        assert_eq!(
            outcome_status(reopened.harness.as_ref(), tree.inner).await,
            "aborted"
        );
        reopened.harness.close(&context()).await.unwrap();
    }
}

mod owned_conversations_from_tools_and_supervisors {
    use super::*;

    const MODEL: (&str, &str) = ("faux", "faux-1");

    fn faux_model() -> AgentChange {
        AgentChange {
            model: Some(Some(ModelRef {
                provider: MODEL.0.to_owned(),
                model_id: MODEL.1.to_owned(),
            })),
            ..AgentChange::default()
        }
    }

    fn setup() -> ChatSetup {
        chat_setup(RegisterFauxProviderOptions::default())
    }

    fn call(name: &str, args: JsonValue, id: &str) -> AssistantMessage {
        let JsonValue::Object(args) = args else {
            panic!("call arguments are an object");
        };
        faux_assistant_message(
            faux_tool_call(
                name,
                args,
                FauxToolCallOptions {
                    id: Some(id.to_owned()),
                },
            ),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::ToolUse),
                ..FauxAssistantMessageOptions::default()
            },
        )
    }

    fn text(text: &str) -> AssistantMessage {
        faux_assistant_message(
            vec![AssistantContent::Text(faux_text(text))],
            FauxAssistantMessageOptions::default(),
        )
    }

    fn tool(
        name: &str,
        description: &str,
        parameters: JsonValue,
        execute: ToolExecute,
    ) -> ToolRegistration {
        define_tool(ToolRegistration {
            name: name.to_owned(),
            description: description.to_owned(),
            parameters,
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

    fn no_parameters() -> JsonValue {
        obj(Vec::<(String, Property)>::new()).into_value()
    }

    /// `{ output: [{ type: "text", text }] }`.
    fn text_output(text: &str) -> Result<ToolReturn, AbortReason> {
        Ok(ToolReturn::Result(crate::harness_inbox::tool_result(
            json!({ "output": [{ "type": "text", "text": text }] }),
        )))
    }

    /// `api.commit(...)` with its value taken back as `T`.
    async fn api_commit<T: Send + 'static>(
        api: &dyn ToolExecutionApi,
        f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
        call_context: &Context,
    ) -> Result<T, AbortReason> {
        let value = api
            .commit(
                Box::new(move |tx| {
                    async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()
                }),
                call_context,
                None,
            )
            .await?;
        Ok(downcast_commit::<T>(value).expect("the commit's value"))
    }

    /// Create a conversation the tool call's task owns, configured with the faux model unless `bare`.
    async fn create_child(
        api: &dyn ToolExecutionApi,
        call_context: &Context,
        bare: bool,
    ) -> Result<ConversationId, AbortReason> {
        let task_id = api.task_id();
        api_commit(
            api,
            move |tx| {
                async move {
                    let created = tx.create_conversation(owned_by(task_id)).await?;
                    if !bare {
                        configure(tx, created.id, &faux_model()).await?;
                    }
                    Ok(created.id)
                }
                .boxed()
            },
            call_context,
        )
        .await
    }

    async fn user_entries(conversation: &dyn Conversation) -> usize {
        conversation
            .entries(EntryQuery::new(conversation.id()), 100, None, &context())
            .await
            .unwrap()
            .items
            .iter()
            .filter(|entry| entry.kind == "pi.user")
            .count()
    }

    fn call_signal(call_context: &Context) -> pi_js::AbortSignal {
        call_context
            .abort_signal()
            .expect("a call's signal")
            .clone()
    }

    #[tokio::test]
    async fn gives_a_tool_an_invocation_bound_handle_whose_submissions_stay_durable_after_the_call_ends()
     {
        let setup = setup();
        let handle: Arc<Mutex<Option<Arc<dyn ConversationHandle>>>> = Arc::default();
        // Set until the call replaces it, as upstream's `{}`.
        let missing: Arc<Mutex<Option<MaybeHandle>>> = Arc::new(Mutex::new(Some(None)));
        let submission: Arc<Mutex<Option<Arc<dyn Submission>>>> = Arc::default();
        {
            let (handle, missing, submission) =
                (handle.clone(), missing.clone(), submission.clone());
            add_tool(
                &setup.registry,
                tool(
                    "delegate",
                    "Delegates",
                    no_parameters(),
                    Arc::new(move |_args, api, call_context| {
                        let (handle, missing, submission) =
                            (handle.clone(), missing.clone(), submission.clone());
                        async move {
                            let child = create_child(api.as_ref(), &call_context, false).await?;
                            *missing.lock() = Some(api.conversation(id_from_number(99_999), &call_context).await?);
                            let found = api.conversation(child, &call_context).await?.expect("the child");
                            *handle.lock() = Some(found.clone());
                            let submitted = found
                                .submit(
                                    draft(json!({ "type": "input", "content": "child task", "requestId": "child" })),
                                    &call_context,
                                )
                                .await?;
                            *submission.lock() = Some(submitted.clone());
                            let settled = submitted.wait(&call_context).await?;
                            text_output(json_of(&settled)["status"].as_str().unwrap())
                        }
                        .boxed()
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![
            call("delegate", json!({}), "c1").into(),
            text("child answer").into(),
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
        root.submit(
            draft(json!({ "type": "input", "content": "go" })),
            &context(),
        )
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
        assert!(matches!(*missing.lock(), Some(None)));
        let handle = handle.lock().clone().expect("the handle");
        let submission = submission.lock().clone().expect("the submission");
        // The call ended: the handle and its submission reject, while the submission record remains.
        let ended = |result: Result<(), AbortReason>| {
            let error = result.expect_err("rejects");
            assert!(message(&error).contains("invocation has ended"), "{error}");
        };
        ended(
            handle
                .submit(
                    draft(json!({ "type": "input", "content": "again" })),
                    &context(),
                )
                .await
                .map(|_| ()),
        );
        ended(handle.wait_for_idle(&context()).await);
        ended(handle.abort(&context(), None).await);
        ended(submission.wait(&context()).await.map(|_| ()));
        // Nothing was admitted or marked after the call ended.
        let child_conversation = harness
            .conversation(handle.id(), &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(user_entries(child_conversation.as_ref()).await, 1);
        let child_tasks: Vec<_> = harness
            .inspect(&context())
            .await
            .unwrap()
            .tasks
            .into_iter()
            .filter(|task| task.record.conversation_id == handle.id())
            .collect();
        assert!(child_tasks.is_empty());
        assert_eq!(
            submission_status(harness.as_ref(), submission.id()).await["status"],
            "done"
        );
        harness.close(&context()).await.unwrap();
    }

    type MaybeHandle = Option<Arc<dyn ConversationHandle>>;

    type Submitting =
        futures::future::Shared<BoxFuture<'static, Result<Arc<dyn Submission>, AbortReason>>>;

    #[tokio::test]
    async fn runs_a_handle_operation_queued_behind_the_abort_mark_before_the_mark_s_publication_and_the_cascade_aborts_it()
     {
        let setup = setup();
        let ready = deferred::<(ConversationId, TaskId)>();
        let go = deferred::<()>();
        let queued = deferred::<Submitting>();
        {
            let (ready, go, queued) = (ready.clone(), go.clone(), queued.clone());
            add_tool(
                &setup.registry,
                tool(
                    "delegate",
                    "Delegates late",
                    no_parameters(),
                    Arc::new(move |_args, api, call_context| {
                        let (ready, go, queued) = (ready.clone(), go.clone(), queued.clone());
                        async move {
                            let child = create_child(api.as_ref(), &call_context, true).await?;
                            let handle = api
                                .conversation(child, &call_context)
                                .await?
                                .expect("the child");
                            ready.resolve((child, api.task_id()));
                            go.promise.await?;
                            // Called while the invocation is alive, with a context that is not the call's: the handle
                            // binds it to the invocation. It reaches the line only after the abort mark.
                            let submitting = handle
                                .submit(
                                    draft(json!({ "type": "input", "content": "late" })),
                                    &context(),
                                )
                                .shared();
                            queued.resolve(submitting);
                            aborted::<ToolReturn>(call_signal(&call_context)).await
                        }
                        .boxed()
                    }),
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![call("delegate", json!({}), "c1").into()]);
        // Holds the storage call that writes the abort mark, so the mark is published only once the test lets it.
        let hold_mark: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let stored = deferred::<()>();
        let storage = {
            let (hold_mark, stored) = (hold_mark.clone(), stored.clone());
            Arc::new(Hooked {
                inner: Arc::new(MemoryStorage::new()),
                before: Some(Arc::new(move |batches: &[Vec<StorageWrite>]| {
                    let mut held = hold_mark.lock();
                    let marks = batches.iter().flatten().any(|write| marks(write, *held));
                    if !marks {
                        return None;
                    }
                    *held = None;
                    let stored = stored.promise.clone();
                    Some(
                        async move {
                            let _ = stored.await;
                        }
                        .boxed(),
                    )
                })),
                refuses: None,
            })
        };
        let opened = open_chat(storage, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        // The body runs on the Harness's core, as upstream's runs on its event loop: the `setTimeout(0)` before
        // `stored.resolve()` lets the submit start before the mark is published.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                root.submit(
                    draft(json!({ "type": "input", "content": "go" })),
                    &context(),
                )
                .await
                .unwrap();
                let (child, task_id) = ready.promise.clone().await.unwrap();
                *hold_mark.lock() = Some(task_id);
                // Hold the Session line, queue the abort mark behind it, then let the tool queue its submit.
                let release = deferred::<()>();
                let holding = {
                    let release = release.promise.clone();
                    root.commit(
                        Box::new(move |_tx| {
                            async move {
                                release.await?;
                                Ok(Box::new(()) as CommitValue)
                            }
                            .boxed()
                        }),
                        &context(),
                        None,
                    )
                };
                let aborting = harness.abort_task(task_id, &context());
                go.resolve(());
                let submitting = queued.promise.clone().await.unwrap();
                release.resolve(());
                holding.await.unwrap();
                // The submit starts while the mark's storage call is in flight: a macrotask of the core, upstream's
                // `setTimeout(0)` on the Harness's event loop.
                macrotask().await;
                stored.resolve(());
                aborting.await.unwrap();
                // Cancellation is checked when a job starts: the submit touches nothing the mark writes, so it starts before
                // the mark is published and lands. The mark's cascade then aborts the run it started in the owned
                // conversation.
                let submission = submitting.await.unwrap();
                let child_conversation = harness
                    .conversation(child, &context())
                    .await
                    .unwrap()
                    .unwrap();
                child_conversation.wait_for_idle(&context()).await.unwrap();
                assert_match(
                    &submission_status(harness.as_ref(), submission.id()).await,
                    &json!({ "status": "unanswered", "reason": "aborted" }),
                );
                let kinds: Vec<String> = child_conversation
                    .entries(EntryQuery::new(child), 10, None, &context())
                    .await
                    .unwrap()
                    .items
                    .into_iter()
                    .map(|entry| entry.kind)
                    .collect();
                assert_eq!(kinds, ["pi.user"]);
                let child_submissions: Vec<_> = harness
                    .inspect(&context())
                    .await
                    .unwrap()
                    .submissions
                    .into_iter()
                    .filter(|record| record.conversation_id == child)
                    .collect();
                assert!(child_submissions.is_empty());
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn aborts_a_subagent_run_with_its_parent_s_conversation_rejecting_the_waiting_tool() {
        let setup = setup();
        let child: Arc<Mutex<Option<ConversationId>>> = Arc::default();
        let tool_wait = deferred::<String>();
        {
            let (child, tool_wait) = (child.clone(), tool_wait.clone());
            add_tool(
                &setup.registry,
                tool(
                    "delegate",
                    "Delegates",
                    no_parameters(),
                    Arc::new(move |_args, api, call_context| {
                        let (child, tool_wait) = (child.clone(), tool_wait.clone());
                        async move {
                            let id = create_child(api.as_ref(), &call_context, false).await?;
                            *child.lock() = Some(id);
                            let submission = api
                                .conversation(id, &call_context)
                                .await?
                                .expect("the child")
                                .submit(
                                    draft(json!({ "type": "input", "content": "child task" })),
                                    &call_context,
                                )
                                .await?;
                            match submission.wait(&call_context).await {
                                Ok(settled) => {
                                    text_output(json_of(&settled)["status"].as_str().unwrap())
                                }
                                Err(error) => {
                                    tool_wait.resolve(message(&error));
                                    Err(error)
                                }
                            }
                        }
                        .boxed()
                    }),
                ),
                None,
            );
        }
        let child_run: Gated = gated(text("never"));
        setup.faux.set_responses(vec![
            call("delegate", json!({}), "c1").into(),
            child_run.step.clone(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let input = root
            .submit(
                draft(json!({ "type": "input", "content": "go" })),
                &context(),
            )
            .await
            .unwrap();
        child_run.reached().await;
        root.abort(&context(), None).await.unwrap();
        assert_match(
            &json_of(&input.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert!(!tool_wait.promise.clone().await.unwrap().is_empty());
        let child = child.lock().expect("the child");
        let child_conversation = harness
            .conversation(child, &context())
            .await
            .unwrap()
            .unwrap();
        child_conversation.wait_for_idle(&context()).await.unwrap();
        let child_live = live(harness.as_ref(), child).await.expect("pi.live");
        let members: Vec<&String> = child_live.as_object().unwrap().keys().collect();
        assert_eq!(members, ["runFailure"]);
        assert_eq!(child_live["runFailure"]["reason"], "aborted");
        let child_inputs: Vec<_> = harness
            .inspect(&context())
            .await
            .unwrap()
            .submissions
            .into_iter()
            .filter(|record| record.conversation_id == child)
            .collect();
        assert!(child_inputs.is_empty());
        harness.wait_for_idle(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_a_running_tool_abort_its_owned_child_and_continue() {
        let setup = setup();
        let child_run: Gated = gated(text("never"));
        {
            let reached = child_run.reached.clone();
            add_tool(
                &setup.registry,
                tool(
                    "delegate",
                    "Delegates and cancels",
                    no_parameters(),
                    Arc::new(move |_args, api, call_context| {
                        let reached = reached.clone();
                        async move {
                            let child = create_child(api.as_ref(), &call_context, false).await?;
                            let handle = api
                                .conversation(child, &call_context)
                                .await?
                                .expect("the child");
                            let submission = handle
                                .submit(
                                    draft(json!({ "type": "input", "content": "child task" })),
                                    &call_context,
                                )
                                .await?;
                            reached.await?;
                            handle.abort(&call_context, None).await?;
                            let settled_child = submission.wait(&call_context).await?;
                            text_output(&format!(
                                "child {}",
                                json_of(&settled_child)["status"].as_str().unwrap()
                            ))
                        }
                        .boxed()
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![
            call("delegate", json!({}), "c1").into(),
            child_run.step.clone(),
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
        let settled = root
            .submit(
                draft(json!({ "type": "input", "content": "go" })),
                &context(),
            )
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(json_of(&settled)["status"], "done");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_the_children_of_a_tool_call_that_throws_or_is_interrupted_while_the_run_continues()
     {
        let t = tasks();
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-tool-children-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let children: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let tool_running = deferred::<()>();
        let setup = setup();
        add_task(&setup.registry, AnyTask::from(t.hold.clone()), None);
        {
            let (children, tool_running, hold) =
                (children.clone(), tool_running.clone(), t.hold.clone());
            add_tool(
                &setup.registry,
                tool(
                    "spawn",
                    "Starts owned work, then throws or hangs",
                    obj([("mode", Property::from(str()))]).into_value(),
                    Arc::new(move |args, api, call_context| {
                        let (children, tool_running, hold) =
                            (children.clone(), tool_running.clone(), hold.clone());
                        async move {
                            let (task_id, call_id) = (api.task_id(), api.call_id().to_owned());
                            let child = api_commit(
                                api.as_ref(),
                                move |tx| {
                                    async move {
                                        let created =
                                            tx.create_conversation(owned_by(task_id)).await?;
                                        tx.create_task(
                                            &hold,
                                            json!({ "name": format!("child.{call_id}") }),
                                            in_conversation(created.id, false),
                                        )
                                        .await
                                    }
                                    .boxed()
                                },
                                &call_context,
                            )
                            .await?;
                            children.lock().push(child);
                            if args["mode"] == "throw" {
                                return Err(crate::session_support::plain_error("spawn failed"));
                            }
                            tool_running.resolve(());
                            aborted::<ToolReturn>(call_signal(&call_context)).await
                        }
                        .boxed()
                    }),
                ),
                None,
            );
        }
        let mode_call = |mode: &str, id: &str| call("spawn", json!({ "mode": mode }), id).into();
        setup.faux.set_responses(vec![
            mode_call("throw", "c1"),
            text("after throw").into(),
            mode_call("hang", "c2"),
        ]);
        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let settled = opened
            .root
            .submit(
                draft(json!({ "type": "input", "content": "one" })),
                &context(),
            )
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(json_of(&settled)["status"], "done");
        let first = children.lock()[0];
        assert_eq!(
            outcome_status(opened.harness.as_ref(), first).await,
            "aborted"
        );

        // The second call hangs until the process stops; on reopen it is interrupted.
        let second = opened
            .root
            .submit(
                draft(json!({ "type": "input", "content": "two" })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        tool_running.promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        setup
            .faux
            .set_responses(vec![text("after interrupt").into()]);
        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let harness = opened.harness;
        harness.resume().unwrap();
        let second_child = children.lock()[1];
        assert_eq!(
            outcome_status(harness.as_ref(), second_child).await,
            "aborted"
        );
        let submission = harness
            .submission(second, &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            json_of(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        let tools = harness_impl(harness.as_ref())
            .unwrap()
            .session()
            .commit(
                tx_change(|tx| {
                    async move {
                        tx.scan_tasks(
                            TaskQuery {
                                kind: Some("pi.tool".to_owned()),
                                ..TaskQuery::default()
                            },
                            10,
                            None,
                        )
                        .await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap()
            .items;
        let outcomes: Vec<JsonValue> = tools
            .iter()
            .map(|task| {
                let state = json_of(&task.state);
                if state["status"] == "terminal" {
                    state["outcome"]["status"].clone()
                } else {
                    json!(false)
                }
            })
            .collect();
        assert_eq!(outcomes, [json!("failed"), json!("failed")]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reruns_a_replay_safe_subagent_tool_after_a_restart_with_the_same_child_and_submission()
    {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-safe-subagent-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let children: Arc<Mutex<Vec<ConversationId>>> = Arc::default();
        let setup = setup();
        {
            let children = children.clone();
            let mut registration = tool(
                "subagent",
                "Delegates",
                no_parameters(),
                Arc::new(move |_args, api, call_context| {
                    let children = children.clone();
                    async move {
                        let task_id = api.task_id();
                        let child = api_commit(
                            api.as_ref(),
                            move |tx| {
                                async move {
                                    let existing = tx
                                        .scan_conversations(
                                            ConversationQuery {
                                                owner_task_id: Some(task_id),
                                                ..ConversationQuery::default()
                                            },
                                            1,
                                            None,
                                        )
                                        .await?
                                        .items
                                        .into_iter()
                                        .next();
                                    if let Some(existing) = existing {
                                        return Ok(existing.id);
                                    }
                                    let created = tx.create_conversation(owned_by(task_id)).await?;
                                    configure(tx, created.id, &faux_model()).await?;
                                    Ok(created.id)
                                }
                                .boxed()
                            },
                            &call_context,
                        )
                        .await?;
                        children.lock().push(child);
                        let request = draft(json!({
                            "type": "input",
                            "content": "child task",
                            "requestId": format!("subagent:{}", json!(task_id)),
                        }));
                        let submission = api
                            .conversation(child, &call_context)
                            .await?
                            .expect("the child")
                            .submit(request, &call_context)
                            .await?;
                        let settled = submission.wait(&call_context).await?;
                        text_output(json_of(&settled)["status"].as_str().unwrap())
                    }
                    .boxed()
                }),
            );
            registration.replay = Some(ToolReplay::Safe);
            add_tool(&setup.registry, registration, None);
        }
        let child_run: Gated = gated(text("never"));
        setup.faux.set_responses(vec![
            call("subagent", json!({}), "c1").into(),
            child_run.step.clone(),
        ]);
        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let input = opened
            .root
            .submit(
                draft(json!({ "type": "input", "content": "go" })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        child_run.reached().await;
        opened.harness.close(&context()).await.unwrap();

        setup
            .faux
            .set_responses(vec![text("child answer").into(), text("done").into()]);
        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let submission = harness
            .submission(input, &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            json_of(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        let children = children.lock().clone();
        assert_eq!(children.len(), 2);
        assert_eq!(children[1], children[0]);
        let child = harness
            .conversation(children[0], &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(user_entries(child.as_ref()).await, 1);
        let results: Vec<bool> = root
            .context(&context(), None)
            .await
            .unwrap()
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::ToolResult(result) => Some(result.is_error),
                _ => None,
            })
            .collect();
        assert_eq!(results, [false]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_a_background_supervisor_resubmit_after_a_restart_without_submitting_twice() {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-supervisor-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let children_doc: AnyDocToken = define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                kind: "test.children".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
            initial: Arc::new(|| Ok(Json::from(json!({})))),
            _value: std::marker::PhantomData,
        })
        .unwrap()
        .erased();
        let supervisor_task: JsonTask = {
            let children_doc = children_doc.clone();
            define_task(TaskDefinition {
                name: "test.supervisor".to_owned(),
                version: 1,
                initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
                phases: phases(
                    "run",
                    Arc::new(move |task, runtime, ctx| {
                        let children_doc = children_doc.clone();
                        async move {
                            let parent: ConversationId =
                                serde_json::from_value(task.input["parent"].clone()).expect("a parent");
                            let children = runtime
                                .snapshot(&children_doc, DocArgs::owned(parent), &ctx)
                                .await?
                                .expect("the children document");
                            let id: ConversationId =
                                serde_json::from_value(children.to_value()["child"].clone())
                                    .expect("a child");
                            let child = runtime.conversation(id, &ctx).await?.expect("the child");
                            let submission = child
                                .submit(
                                    draft(json!({ "type": "input", "content": "work", "requestId": "stable" })),
                                    &ctx,
                                )
                                .await?;
                            let settled = json_of(&submission.wait(&ctx).await?);
                            if settled["status"] != "done" || settled["type"] != "input" {
                                return Err(crate::session_support::plain_error(
                                    settled["status"].as_str().unwrap_or_default(),
                                ));
                            }
                            let answer = settled["answer"].clone();
                            runtime
                                .commit(
                                    Box::new(move |_tx, _current| {
                                        async move { Ok(Some(completed(json!({ "answer": answer })))) }.boxed()
                                    }),
                                    &ctx,
                                    None,
                                )
                                .await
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
        let setup = setup();
        add_task(
            &setup.registry,
            AnyTask::from(supervisor_task.clone()),
            None,
        );
        let first: Gated = gated(text("never"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), text("answer").into()]);
        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let root = opened.root.clone();
        let root_id = root.id();
        let (supervisor, child) = {
            let children_doc = children_doc.clone();
            commit(root.as_ref(), move |tx| {
                async move {
                    let supervisor = tx
                        .create_task(&supervisor_task, json!({ "parent": root_id }), {
                            let mut options = conversation_owned();
                            options.background = Some(true);
                            options
                        })
                        .await?;
                    let created = tx.create_conversation(owned_by(supervisor)).await?;
                    configure(tx, created.id, &faux_model()).await?;
                    tx.doc(&children_doc, DocArgs::owned(root_id), None)
                        .await?
                        .set("child", Json::from(json!(created.id)))
                        .map_err(AbortReason::error)?;
                    Ok((supervisor, created.id))
                }
                .boxed()
            })
            .await
        };
        opened.harness.resume().unwrap();
        // The submission is admitted and its generation requested; then the process stops.
        first.reached().await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        assert_eq!(
            outcome_status(opened.harness.as_ref(), supervisor).await,
            "completed"
        );
        let child_conversation = opened
            .harness
            .conversation(child, &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(user_entries(child_conversation.as_ref()).await, 1);
        // The root never waited for the background supervisor.
        opened.root.wait_for_idle(&context()).await.unwrap();
        opened.harness.close(&context()).await.unwrap();
    }
}

/// Rust only: repetitions on a multi-thread runtime of a case whose failure there showed a Harness core running on its
/// caller's worker threads.
///
/// With the core on the caller's worker threads (main before 7ae4e749, the test switched to a 4-worker runtime), the
/// case failed with "Task N is already terminal" in 23 of 50 runs next to 12 busy loops and the whole binary at 48
/// test threads. With the core on its own thread it passed 50 of 50 runs and 400 repetitions of this test under the
/// same load, so no other cause of that failure remains.
mod rust_port {
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn finalizes_many_held_siblings_that_end_together_in_one_pass_50_times_on_a_multi_thread_runtime()
     {
        for _ in 0..50 {
            super::ownership::finalizes_many_held_siblings().await;
        }
    }
}
