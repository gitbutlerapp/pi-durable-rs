//! Port of packages/durable/test/harness-blocked.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//! - The `Proxy` that kills a storage and the one that fails the next commit are one Storage, [`Killable`], that
//!   delegates until killed and then leaves every call pending, and fails one commit while `fail_next` is set. The
//!   storages of killed Harnesses are closed when the test ends ([`Sqlite::cleanup`]), as upstream's `afterEach` does;
//!   the temporary directory goes with the [`Sqlite`] value.
//! - `openWith()` opens the Harness as `openTasks()` does, with its settings as a live source
//!   (`HarnessSettingsSource::Current`), since upstream's Harness reads the settings object the test changes, and
//!   `open_tasks()` takes fixed settings.
//! - Calls upstream starts without awaiting (`void harness.abortTask(...)`, a commit and a close awaited later) are
//!   spawned on the test's runtime, so they run on as a promise does.
//! - Task records, outcomes and reports are compared as their JSON, with numbers written as JavaScript writes them
//!   ([`js_of`]).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::Context;
use chord::json::JsonValue;
use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_durable::harness::define::define_extension;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::scheduler::BlockedReason;
use pi_durable::harness::types::{
    AbortTaskResult, AnyTask, CommitValue, Conversation, Extension, Harness, HarnessModels,
    HarnessOptions, HarnessSettings, HarnessSettingsSource, Registry, TaskInspectionState,
    ToolRegistration, Wake, downcast_commit,
};
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    AbortReasonKind, CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor,
    DocumentAddress, DocumentPoint, DocumentQuery, DocumentRecord, EntryId, EntryQuery,
    EntryRecord, HeadMarker, NextTaskState, Page, PhaseHandler, ReportInfo, Seq, SessionEnd,
    Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery,
    SubmissionRecord, Task, TaskDefinition, TaskId, TaskMigrate, TaskOptions, TaskOutcome,
    TaskOwnership, TaskQuery, TaskRecord, TaskRuntime, TaskState, TaskStatus,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{assert_match_object, context, flush, plain_error};
use crate::task_support::{aborted_without_reason, completed, deferred, eventually};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// `value` with its numbers as JavaScript writes them, so `1.0` equals `1`.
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

/// `async () => {}`.
fn noop() -> Handler {
    handler(|_task, _runtime, _ctx| async { Ok(()) })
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

/// `new Promise((resolve) => runtime.signal.addEventListener("abort", () => resolve()))`.
async fn until_aborted(runtime: &Runtime) {
    runtime.signal().wait().await;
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

/// An extension named `name` with `tasks`.
fn extension(name: &str, tasks: &[&JsonTask]) -> Arc<Extension> {
    let mut extension = Extension::new(name);
    extension.tasks = Some(
        tasks
            .iter()
            .map(|task| AnyTask::new((*task).clone()))
            .collect(),
    );
    Arc::new(define_extension(extension))
}

fn registry_with(name: &str, tasks: &[&JsonTask]) -> Arc<dyn Registry> {
    let registry = create_registry::<ToolRegistration>();
    registry.install(extension(name, tasks)).unwrap();
    registry
}

/// `conversation.commit((tx) => tx.createTask(task, null, { ownership: { kind: "conversation" }, ... }), context)`.
async fn create(
    conversation: &dyn Conversation,
    task: &JsonTask,
    abandon_on_restart: bool,
) -> TaskId {
    let task = task.clone();
    let value = conversation
        .commit(
            Box::new(move |tx| {
                async move {
                    let mut options = TaskOptions::new(TaskOwnership::Conversation);
                    if abandon_on_restart {
                        options.abandon_on_restart = Some(true);
                    }
                    let id = tx.create_task(&task, JsonValue::Null, options).await?;
                    Ok(Box::new(id) as CommitValue)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap();
    downcast_commit::<TaskId>(value).expect("the task's ID")
}

async fn create_in_root(harness: &dyn Harness, task: &JsonTask) -> TaskId {
    let root = harness.root(&context(), None).await.unwrap();
    create(root.as_ref(), task, false).await
}

async fn get_task(harness: &dyn Harness, id: TaskId) -> Option<TaskRecord> {
    harness.get_task(id, &context()).await.unwrap()
}

async fn restarts(harness: &dyn Harness, id: TaskId) -> Option<u32> {
    get_task(harness, id).await.and_then(|task| task.restarts)
}

/// The outcome of the task's terminal receipt, as JSON.
async fn outcome(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let settled = harness.wait_for_task(id, &context()).await.unwrap();
    js_of(&settled.state)["outcome"].clone()
}

/// The blocked reason of the task in a task graph watch, `None` when it is not blocked or not in the graph.
fn blocked(
    graph: &pi_durable::harness::task_graph::TaskGraphWatch,
    id: TaskId,
) -> Option<BlockedReason> {
    graph
        .value()
        .tasks
        .get(&id.to_string())
        .and_then(|node| node.blocked)
}

/// Start a graph watch whose listener does nothing: a started watch keeps its value current.
fn start(graph: &pi_durable::harness::task_graph::TaskGraphWatch) {
    graph
        .start(Arc::new(|_call, _context| async { Ok(()) }.boxed()))
        .unwrap();
}

/// A SQLite file in a temporary directory, and the storages of the Harnesses killed over it.
struct Sqlite {
    _directory: tempfile::TempDir,
    path: PathBuf,
    /// Storages of killed Harnesses, never closed by them: closed by [`Sqlite::cleanup`].
    killed: Arc<Mutex<Vec<Arc<dyn Storage>>>>,
}

impl Sqlite {
    /// Upstream's `afterEach`: close the storages of killed Harnesses.
    async fn cleanup(self) {
        let killed: Vec<_> = self.killed.lock().drain(..).collect();
        for storage in killed {
            let _ = storage.close(&context()).await;
        }
    }

    async fn raw(&self) -> Arc<dyn Storage> {
        Arc::new(
            open_node_sqlite_storage(&self.path, Default::default())
                .await
                .expect("the storage opens"),
        )
    }
}

fn sqlite_path() -> Sqlite {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-blocked-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    Sqlite {
        _directory: directory,
        path,
        killed: Arc::default(),
    }
}

/// The state a [`crash_loop`] task shares with its test.
#[derive(Default)]
struct CrashState {
    crashing: AtomicBool,
    started: AtomicUsize,
}

impl CrashState {
    fn crashing() -> Arc<Self> {
        let state = Self::default();
        state.crashing.store(true, Ordering::SeqCst);
        Arc::new(state)
    }

    fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }
}

/// A task that hangs in its phase while `crashing`, as one killed every time would, and completes otherwise. `abort`
/// replaces its abort handler, as a spread of `crashLoop(state).definition` does.
fn crash_loop(state: &Arc<CrashState>, abort: Option<Handler>) -> JsonTask {
    let state = state.clone();
    define(
        "test.crash-loop",
        1,
        "run",
        vec![(
            "run",
            handler(move |_task, runtime, ctx| {
                let state = state.clone();
                async move {
                    state.started.fetch_add(1, Ordering::SeqCst);
                    if state.crashing.load(Ordering::SeqCst) {
                        until_aborted(&runtime).await;
                        Ok(())
                    } else {
                        commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                    }
                }
            }),
        )],
        abort.unwrap_or_else(noop),
        None,
    )
}

/// The settings a host passes, which it may change while the Harness runs.
type Settings = Arc<Mutex<HarnessSettings>>;

fn settings(restart_limit: Option<f64>) -> Settings {
    Arc::new(Mutex::new(HarnessSettings {
        restart_limit,
        ..HarnessSettings::default()
    }))
}

/// A Harness [`open_with`] opened, with its `kill()`.
struct Opened {
    harness: Arc<dyn Harness>,
    wakes: Arc<Mutex<Vec<Wake>>>,
    infos: Arc<Mutex<Vec<ReportInfo>>>,
    storage: Arc<Killable>,
    killed: Arc<Mutex<Vec<Arc<dyn Storage>>>>,
}

impl Opened {
    /// Simulate a crash: every later call of its storage hangs, so it writes nothing more, not even the `pending`
    /// records a close writes for the tasks it stops.
    fn kill(&self) {
        self.storage.dead.store(true, Ordering::SeqCst);
        self.killed.lock().push(self.storage.inner.clone());
    }

    fn infos(&self) -> JsonValue {
        js_of(&*self.infos.lock())
    }
}

/// `openTasks(storage, [], { registry, settings, onWake })`.
async fn open_tasks(
    storage: Arc<dyn Storage>,
    registry: Arc<dyn Registry>,
    settings: Option<Settings>,
    wakes: Arc<Mutex<Vec<Wake>>>,
) -> (Arc<dyn Harness>, Arc<Mutex<Vec<ReportInfo>>>) {
    let infos: Arc<Mutex<Vec<ReportInfo>>> = Arc::default();
    let kept_infos = infos.clone();
    let harness = <dyn Harness>::open(
        storage,
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(create_models(None)),
            identity: None,
            registry,
            settings: settings.map(|settings| {
                HarnessSettingsSource::Current(Arc::new(move || Some(settings.lock().clone())))
            }),
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake: Some(Arc::new(move |wake| {
                wakes.lock().push(wake);
                Ok(())
            })),
            on_report: Some(Arc::new(move |report| {
                kept_infos.lock().push(report.info);
                Ok(())
            })),
            read_only: None,
        },
        &context(),
    )
    .await
    .unwrap();
    (harness, infos)
}

/// Open a Harness over the SQLite file of `sqlite`. `kill()` simulates a crash.
async fn open_with(
    sqlite: &Sqlite,
    registry: &Arc<dyn Registry>,
    settings: Option<&Settings>,
) -> Opened {
    let storage = Arc::new(Killable {
        inner: sqlite.raw().await,
        dead: AtomicBool::new(false),
        fail_next: AtomicBool::new(false),
    });
    let wakes: Arc<Mutex<Vec<Wake>>> = Arc::default();
    let (harness, infos) = open_tasks(
        storage.clone(),
        registry.clone(),
        settings.cloned(),
        wakes.clone(),
    )
    .await;
    Opened {
        harness,
        wakes,
        infos,
        storage,
        killed: sqlite.killed.clone(),
    }
}

/// A Storage that delegates to `inner` until killed, and leaves every call made after that pending forever. While
/// `fail_next` is set, the next commit fails with `reset` instead, as on a platform reset.
struct Killable {
    inner: Arc<dyn Storage>,
    dead: AtomicBool,
    fail_next: AtomicBool,
}

impl Killable {
    async fn alive(&self) {
        if self.dead.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl Storage for Killable {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        call_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.alive().await;
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(plain_error("reset"));
        }
        self.inner.commit(batches, receive, call_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        call_context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, call_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.alive().await;
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.alive().await;
        self.inner.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.alive().await;
        self.inner.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.alive().await;
        self.inner.entry_in(conversation_id, id, call_context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.alive().await;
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
        self.alive().await;
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.alive().await;
        self.inner.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.alive().await;
        self.inner.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.alive().await;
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
        self.alive().await;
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
        self.alive().await;
        self.inner.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.alive().await;
        self.inner.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, call_context: &Context) -> Result<(), AbortReason> {
        self.alive().await;
        self.inner.close(call_context).await
    }
}

mod recovery_at_open {
    use super::*;

    #[tokio::test]
    async fn keeps_the_host_s_wake_active_until_open_s_recovery_pass_has_landed() {
        let sqlite = sqlite_path();
        let held = define("test.held", 1, "run", vec![("run", noop())], noop(), None);
        let registry = registry_with("held", &[&held]);
        let first = open_with(&sqlite, &registry, Some(&settings(None))).await;
        let id = create_in_root(first.harness.as_ref(), &held).await;
        first.harness.close(&context()).await.unwrap();
        // A crash left the task holding its outcome: the next open's recovery pass makes it terminal.
        let raw = sqlite.raw().await;
        let mut record = raw.task(id, &context()).await.unwrap().unwrap();
        record.memos = None;
        record.state = TaskState::Completing {
            outcome: TaskOutcome::Completed {
                result: JsonValue::Null,
            },
        };
        commit_writes(
            raw.as_ref(),
            vec![StorageWrite::Task {
                value: Box::new(record),
            }],
            &context(),
        )
        .await
        .unwrap();
        raw.close(&context()).await.unwrap();

        // That pass's commit fails, as on a platform reset.
        let failing = Arc::new(Killable {
            inner: sqlite.raw().await,
            dead: AtomicBool::new(false),
            fail_next: AtomicBool::new(true),
        });
        let wakes: Arc<Mutex<Vec<Wake>>> = Arc::default();
        let (harness, _infos) = open_tasks(failing, registry, None, wakes.clone()).await;
        assert!(matches!(harness.closed().await, SessionEnd::Failed { .. }));
        // The host was told work is underway, and never that it ended: its recovery alarm stays.
        assert_eq!(
            *wakes.lock(),
            [Wake {
                active: true,
                at: None
            }]
        );
        sqlite.cleanup().await;
    }
}

mod tasks_that_cannot_run {
    use super::*;

    // #11139
    #[tokio::test]
    async fn faults_an_extension_s_task_cut_off_restartlimit_times_in_a_row_instead_of_running_it_again()
     {
        let sqlite = sqlite_path();
        let state = CrashState::crashing();
        let looping = crash_loop(&state, None);
        let registry = registry_with("loop", &[&looping]);
        let limit = settings(Some(3.0));
        let mut opened = open_with(&sqlite, &registry, Some(&limit)).await;
        let root = opened.harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &looping, false).await;
        // Each open runs the phase, and each crash cuts it off: three restarts.
        for run in 1..=3 {
            opened.harness.resume().unwrap();
            eventually(|| state.started() == run).await;
            opened.kill(); // a crash: a close would not count
            opened = open_with(&sqlite, &registry, Some(&limit)).await;
        }
        let harness = opened.harness.clone();
        assert_eq!(restarts(harness.as_ref(), id).await, Some(3));
        // Nothing is parked: the task is ready, and the host is asked to run, which ends it.
        let inspection = harness.inspect(&context()).await.unwrap();
        let task = inspection
            .tasks
            .iter()
            .find(|task| task.record.id == id)
            .expect("the task");
        assert!(matches!(
            task.state,
            TaskInspectionState::Pending { migrates: false }
        ));
        assert!(harness.wake().active);
        harness.resume().unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({
                "status": "faulted",
                "error": {
                    "message": format!("Task {id} (test.crash-loop) was cut off 3 times without progress"),
                    "detail": { "reason": "restart_limit" },
                },
            })
        );
        assert_eq!(state.started(), 3);
        eventually(|| !opened.infos.lock().is_empty()).await;
        assert_eq!(
            opened.infos(),
            json!([{
                "kind": "task_faulted",
                "task": { "id": id, "kind": "test.crash-loop", "conversationId": root.id() },
                "extension": "loop",
                "reason": "restart_limit",
            }])
        );
        harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn counts_no_restart_for_a_task_a_close_stopped() {
        let sqlite = sqlite_path();
        let state = CrashState::crashing();
        let looping = crash_loop(&state, None);
        let registry = registry_with("loop", &[&looping]);
        let limit = settings(Some(1.0));
        let opened = open_with(&sqlite, &registry, Some(&limit)).await;
        let id = create_in_root(opened.harness.as_ref(), &looping).await;
        opened.harness.resume().unwrap();
        eventually(|| state.started() == 1).await;
        opened.harness.close(&context()).await.unwrap();
        let opened = open_with(&sqlite, &registry, Some(&limit)).await;
        assert_match_object(
            &js_of(&get_task(opened.harness.as_ref(), id).await),
            &json!({ "state": { "status": "pending" } }),
        );
        assert_eq!(restarts(opened.harness.as_ref(), id).await, None);
        state.crashing.store(false, Ordering::SeqCst);
        assert_eq!(
            outcome(opened.harness.as_ref(), id).await["status"],
            "completed"
        );
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn keeps_an_abort_mark_admitted_before_close_in_the_record_close_writes_back() {
        let sqlite = sqlite_path();
        let state = CrashState::crashing();
        let looping = crash_loop(&state, None);
        let registry = registry_with("loop", &[&looping]);
        let opened = open_with(&sqlite, &registry, Some(&settings(None))).await;
        let harness = opened.harness.clone();
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &looping, false).await;
        harness.resume().unwrap();
        eventually(|| state.started() == 1).await;
        // Hold the line; the abort mark is admitted behind it, then close begins.
        let gate = deferred::<()>();
        let waiting = gate.promise.clone();
        let holding = tokio::spawn(root.commit(
            Box::new(move |_tx| {
                async move {
                    let _ = waiting.await;
                    Ok(Box::new(()) as CommitValue)
                }
                .boxed()
            }),
            &context(),
            None,
        ));
        let aborting = tokio::spawn(harness.abort_task(id, &context()));
        let closing = tokio::spawn(harness.close(&context()));
        // The invocation ends while the line is held; its write-back waits behind the abort mark.
        flush().await;
        gate.resolve(());
        holding.await.unwrap().unwrap();
        assert_eq!(aborting.await.unwrap().unwrap(), AbortTaskResult::Marked);
        closing.await.unwrap().unwrap();
        let raw = sqlite.raw().await;
        assert_match_object(
            &js_of(&raw.task(id, &context()).await.unwrap()),
            &json!({ "abortRequested": true, "state": { "status": "pending" } }),
        );
        raw.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn faults_a_task_whose_abort_handler_is_cut_off_restartlimit_times() {
        let sqlite = sqlite_path();
        let aborts = Arc::new(AtomicUsize::new(0));
        let counted = aborts.clone();
        let stuck = define(
            "test.stuck-abort",
            1,
            "run",
            vec![(
                "run",
                handler(|_task, runtime, _ctx| async move {
                    until_aborted(&runtime).await;
                    Ok(())
                }),
            )],
            handler(move |_task, runtime, _ctx| {
                counted.fetch_add(1, Ordering::SeqCst);
                async move {
                    until_aborted(&runtime).await;
                    Ok(())
                }
            }),
            None,
        );
        let registry = registry_with("stuck", &[&stuck]);
        let limit = settings(Some(1.0));
        let opened = open_with(&sqlite, &registry, Some(&limit)).await;
        let id = create_in_root(opened.harness.as_ref(), &stuck).await;
        opened.harness.resume().unwrap();
        // Not awaited, as upstream's `void`.
        drop(tokio::spawn(opened.harness.abort_task(id, &context())));
        eventually(|| aborts.load(Ordering::SeqCst) == 1).await;
        opened.kill(); // a crash in the abort handler
        let opened = open_with(&sqlite, &registry, Some(&limit)).await;
        let settled = opened.harness.wait_for_task(id, &context()).await.unwrap();
        assert_match_object(
            &js_of(&settled.state)["outcome"],
            &json!({ "status": "faulted", "error": { "detail": { "reason": "restart_limit" } } }),
        );
        // The receipt keeps no restart count.
        assert_eq!(settled.restarts, None);
        assert_eq!(aborts.load(Ordering::SeqCst), 1);
        eventually(|| !opened.infos.lock().is_empty()).await;
        assert_match_object(
            &opened.infos(),
            &json!([{ "kind": "task_faulted", "task": { "id": id }, "reason": "restart_limit" }]),
        );
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn reads_restartlimit_when_it_reserves_the_task_a_raised_one_runs_it_again() {
        let sqlite = sqlite_path();
        let state = CrashState::crashing();
        let looping = crash_loop(&state, None);
        let registry = registry_with("loop", &[&looping]);
        let live = settings(Some(1.0));
        let opened = open_with(&sqlite, &registry, Some(&live)).await;
        let id = create_in_root(opened.harness.as_ref(), &looping).await;
        opened.harness.resume().unwrap();
        eventually(|| state.started() == 1).await;
        opened.kill(); // a crash: a close would not count
        let opened = open_with(&sqlite, &registry, Some(&live)).await;
        assert_eq!(restarts(opened.harness.as_ref(), id).await, Some(1));
        state.crashing.store(false, Ordering::SeqCst);
        // The host's live settings change before the task is reserved; it runs instead of ending.
        live.lock().restart_limit = Some(f64::INFINITY);
        opened.harness.resume().unwrap();
        assert_eq!(
            outcome(opened.harness.as_ref(), id).await["status"],
            "completed"
        );
        assert_eq!(state.started(), 2);
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn runs_the_abort_handler_of_a_task_at_the_limit() {
        let sqlite = sqlite_path();
        let state = CrashState::crashing();
        let aborted: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let kept = aborted.clone();
        let looping = crash_loop(
            &state,
            Some(handler(move |task, runtime, ctx| {
                kept.lock().push(task.id);
                async move { commit_next(&runtime, &ctx, aborted_without_reason()).await }
            })),
        );
        let registry = registry_with("loop", &[&looping]);
        let limit = settings(Some(1.0));
        let opened = open_with(&sqlite, &registry, Some(&limit)).await;
        let id = create_in_root(opened.harness.as_ref(), &looping).await;
        opened.harness.resume().unwrap();
        eventually(|| state.started() == 1).await;
        opened.kill(); // a crash: a close would not count
        let opened = open_with(&sqlite, &registry, Some(&limit)).await;
        opened.harness.abort_task(id, &context()).await.unwrap();
        assert_eq!(
            outcome(opened.harness.as_ref(), id).await["status"],
            "aborted"
        );
        assert_eq!(*aborted.lock(), [id]);
        assert_eq!(state.started(), 1);
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn does_not_count_the_same_checkpoint_committed_again_as_progress() {
        let sqlite = sqlite_path();
        let started = Arc::new(AtomicUsize::new(0));
        let counted = started.clone();
        let intent = define(
            "test.intent",
            1,
            "run",
            vec![(
                "run",
                handler(move |task, runtime, ctx| {
                    let counted = counted.clone();
                    async move {
                        counted.fetch_add(1, Ordering::SeqCst);
                        // Intent before an effect, then the effect never returns: the checkpoint is unchanged.
                        let checkpoint = js_of(&task.state)["checkpoint"].clone();
                        commit_next(&runtime, &ctx, NextTaskState::Running { checkpoint }).await?;
                        until_aborted(&runtime).await;
                        Ok(())
                    }
                }),
            )],
            noop(),
            None,
        );
        let registry = registry_with("intent", &[&intent]);
        let limit = settings(Some(2.0));
        let mut opened = open_with(&sqlite, &registry, Some(&limit)).await;
        let id = create_in_root(opened.harness.as_ref(), &intent).await;
        for run in 1..=2 {
            opened.harness.resume().unwrap();
            eventually(|| started.load(Ordering::SeqCst) == run).await;
            let harness = opened.harness.clone();
            eventually(move || {
                let harness = harness.clone();
                async move {
                    get_task(harness.as_ref(), id)
                        .await
                        .is_some_and(|task| task.state.status() == TaskStatus::Running)
                }
                .boxed()
            })
            .await;
            opened.kill(); // a crash: a close would not count
            opened = open_with(&sqlite, &registry, Some(&limit)).await;
        }
        assert_eq!(restarts(opened.harness.as_ref(), id).await, Some(2));
        opened.harness.resume().unwrap();
        assert_match_object(
            &outcome(opened.harness.as_ref(), id).await,
            &json!({ "status": "faulted", "error": { "detail": { "reason": "restart_limit" } } }),
        );
        assert_eq!(started.load(Ordering::SeqCst), 2);
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn starts_the_count_over_when_the_task_makes_progress() {
        let sqlite = sqlite_path();
        let crashing = Arc::new(AtomicBool::new(true));
        let started = Arc::new(AtomicUsize::new(0));
        let (one_crashing, one_started, two_started) =
            (crashing.clone(), started.clone(), started.clone());
        let steps = define(
            "test.steps",
            1,
            "one",
            vec![
                (
                    "one",
                    handler(move |_task, runtime, ctx| {
                        let (crashing, started) = (one_crashing.clone(), one_started.clone());
                        async move {
                            started.fetch_add(1, Ordering::SeqCst);
                            if crashing.load(Ordering::SeqCst) {
                                until_aborted(&runtime).await;
                                Ok(())
                            } else {
                                let checkpoint = json!({ "phase": "two" });
                                commit_next(&runtime, &ctx, NextTaskState::Running { checkpoint })
                                    .await
                            }
                        }
                    }),
                ),
                (
                    "two",
                    handler(move |_task, runtime, _ctx| {
                        let started = two_started.clone();
                        async move {
                            started.fetch_add(1, Ordering::SeqCst);
                            until_aborted(&runtime).await;
                            Ok(())
                        }
                    }),
                ),
            ],
            noop(),
            None,
        );
        let registry = registry_with("steps", &[&steps]);
        let limit = settings(Some(2.0));
        let opened = open_with(&sqlite, &registry, Some(&limit)).await;
        let id = create_in_root(opened.harness.as_ref(), &steps).await;
        opened.harness.resume().unwrap();
        eventually(|| started.load(Ordering::SeqCst) == 1).await;
        opened.kill(); // a crash: a close would not count
        let opened = open_with(&sqlite, &registry, Some(&limit)).await;
        assert_eq!(restarts(opened.harness.as_ref(), id).await, Some(1));
        // Progress: phase one commits phase two, which resets the count.
        crashing.store(false, Ordering::SeqCst);
        opened.harness.resume().unwrap();
        eventually(|| started.load(Ordering::SeqCst) == 3).await;
        assert_eq!(restarts(opened.harness.as_ref(), id).await, None);
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn tells_the_graph_and_the_host_when_a_migration_fails() {
        let sqlite = sqlite_path();
        let v1 = define(
            "test.migrating",
            1,
            "run",
            vec![("run", noop())],
            noop(),
            None,
        );
        let v2 = define(
            "test.migrating",
            2,
            "run",
            vec![("run", noop())],
            noop(),
            Some(Arc::new(|_, _, _| Err(plain_error("cannot migrate")))),
        );
        let first = registry_with("v1", &[&v1]);
        let opened = open_with(&sqlite, &first, Some(&settings(None))).await;
        // Created, never run: scheduling stays off.
        let id = create_in_root(opened.harness.as_ref(), &v1).await;
        opened.harness.close(&context()).await.unwrap();
        let second = registry_with("v2", &[&v2]);
        let opened = open_with(&sqlite, &second, Some(&settings(None))).await;
        let graph = opened.harness.watch_task_graph(&context()).await.unwrap();
        // A started watch keeps its value current.
        start(&graph);
        opened.harness.resume().unwrap();
        eventually(|| blocked(&graph, id) == Some(BlockedReason::MigrationFailed)).await;
        eventually(|| !opened.harness.wake().active).await;
        assert_eq!(
            opened.harness.wake(),
            Wake {
                active: false,
                at: None
            }
        );
        eventually(|| opened.wakes.lock().last().is_some_and(|wake| !wake.active)).await;
        graph.stop().await;
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn shows_an_abandoned_task_waiting_for_its_definition_as_blocked() {
        let sqlite = sqlite_path();
        let abandoned = define(
            "test.abandoned",
            1,
            "run",
            vec![("run", noop())],
            noop(),
            None,
        );
        let registry = registry_with("abandoned", &[&abandoned]);
        let opened = open_with(&sqlite, &registry, Some(&settings(None))).await;
        let root = opened.harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &abandoned, true).await;
        opened.harness.close(&context()).await.unwrap();
        // The next open marks it `restart`; without its definition, it waits for one to clean up.
        let opened = open_with(
            &sqlite,
            &create_registry::<ToolRegistration>(),
            Some(&settings(None)),
        )
        .await;
        let graph = opened.harness.watch_task_graph(&context()).await.unwrap();
        // A started watch keeps its value current.
        start(&graph);
        opened.harness.resume().unwrap();
        let harness = opened.harness.clone();
        eventually(move || {
            let harness = harness.clone();
            async move {
                get_task(harness.as_ref(), id)
                    .await
                    .and_then(|task| task.abort_reason)
                    == Some(AbortReasonKind::Restart)
            }
            .boxed()
        })
        .await;
        eventually(|| blocked(&graph, id) == Some(BlockedReason::MissingTask)).await;
        graph.stop().await;
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    #[tokio::test]
    async fn shows_a_task_without_a_definition_as_blocked_and_wakes_the_host_once_a_registry_change_unblocks_it()
     {
        let missing = define(
            "test.missing",
            1,
            "run",
            vec![(
                "run",
                handler(|_task, runtime, ctx| async move {
                    commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                }),
            )],
            noop(),
            None,
        );
        let registry = create_registry::<ToolRegistration>();
        let sqlite = sqlite_path();
        let opened = open_with(&sqlite, &registry, Some(&settings(None))).await;
        let harness = opened.harness.clone();
        let graph = harness.watch_task_graph(&context()).await.unwrap();
        // A started watch keeps its value current.
        start(&graph);
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &missing, false).await;
        harness.resume().unwrap();
        eventually(|| blocked(&graph, id) == Some(BlockedReason::MissingTask)).await;
        eventually(|| !harness.wake().active).await;
        registry.install(extension("late", &[&missing])).unwrap();
        // The graph follows the registry; the host hears it can run work now.
        eventually(|| blocked(&graph, id).is_none()).await;
        eventually(|| opened.wakes.lock().iter().any(|wake| wake.active)).await;
        assert_eq!(outcome(harness.as_ref(), id).await["status"], "completed");
        graph.stop().await;
        harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }
}
