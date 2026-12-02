//! Port of packages/durable/test/harness-storage-failure.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The Storage subclasses (`FailingCalls`, `Paged`, `FailingClose`, `CancelledRead`) are one [`TestStorage`] that
//!   wraps a `ControlledStorage`, delegates every method to it, and adds the behaviour each test turns on.
//! - `signals` is a list per test, not one module-level array, since Rust runs the tests of a file in parallel.
//! - `toBe` on an error is [`AbortReason::ptr_eq`]; `toMatchObject({ name: "SessionFailed", cause })` downcasts to
//!   `SessionFailed` and compares its cause by identity.
//! - Calls upstream starts without awaiting are spawned on the test's runtime, so they run on as a promise does.
//! - "ends storage calls underway with SessionFailed and closes once they have settled", "fails only the call for an
//!   invalid request" and "ends an abort that joins a run ignoring its signal, and a reentrant report finds the Session
//!   failed" run their bodies after the open through `Harness::run_on_core`, as upstream's run on the Harness's event
//!   loop: their `setTimeout` waits are macrotasks or timers of the core, so the work they wait for, or check has not
//!   happened, is the core's queued work, not whatever the core reached while the test's thread slept. The calls they
//!   start without awaiting are tasks of the core (`spawn_on_core`).
//! - Commit and close listeners, view observers and `onReport` are synchronous in Rust and return their throw as an
//!   `Err`, so the case about listeners whose promise rejects checks that such an `Err` is reported. Unhandled
//!   rejections do not exist in Rust; nothing is left to check for them.
//! - Upstream attaches a throwing observer through `conversationViews(harness).attach()`, whose observers cannot
//!   fail in Rust (`ViewObserver::advance` returns nothing); the test attaches it with `Harness::observe_conversation`,
//!   built on the same mount.
//! - `contained()` in Rust runs a synchronous callback whose `Err` is its throw: a thenable and another realm's promise
//!   do not exist, so the two cases about them check what `contained` does with an `Ok` (nothing reported) and with an
//!   `Err` (reported once).
//! - The value that cannot be formatted is a Rust value that is no error, which `String()` writes as
//!   `[object Object]`.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use chord::context::{Context, with_abort_signal};
use chord::delta::Json;
use chord::json::JsonValue;
use chord::watch::{WatchCall, WatchEnd};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_durable::errors::{SessionFailed, StorageRequestError};
use pi_durable::harness::define::define_extension;
use pi_durable::harness::harness::{harness_impl, safe_now};
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AnyTask, CommitValue, Conversation, ConversationCreateOptions, Extension, Harness,
    HarnessModels, HarnessOptions, SubmissionDraft, ToolRegistration, downcast_commit,
};
use pi_durable::harness::view::ConversationView;
use pi_durable::ids::id_from_number;
use pi_durable::session::core_thread::{macrotask, spawn_on_core};
use pi_durable::session::session::contained;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitObserver, CommitPublication, CommitResult, ConversationId, ConversationOwnership,
    ConversationQuery, ConversationRecord, Cursor, DocArgs, DocumentAddress, DocumentPoint,
    DocumentQuery, DocumentRecord, EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker,
    Observer, Page, PhaseHandler, ScanOrder, Seq, SessionEnd, Storage, StorageWrite,
    StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, TaskRuntime,
    TaskStatus, Tx,
};
use pi_js::{AbortController, AbortReason};
use serde_json::json;

use crate::session_support::{ControlledStorage, context, flush, message, on_value, plain_error};
use crate::task_support::{
    OpenTasksOptions, OpenedTasks, Promise, aborted, aborted_without_reason, deferred, open_tasks,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;
type Signals = Arc<Mutex<Vec<String>>>;
/// A wait a report handler started.
type Waiting = BoxFuture<'static, Result<(), AbortReason>>;

fn handler<F, Fut>(f: F) -> Handler
where
    F: Fn(TaskRecord, Runtime, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |task, runtime, phase_context| f(task, runtime, phase_context).boxed())
}

fn one_phase(name: &str, work: Handler, abort: Handler) -> JsonTask {
    let mut phases: IndexMap<String, Handler> = IndexMap::new();
    phases.insert("work".to_owned(), work);
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "work" }))),
        phases,
        abort,
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

fn no_abort() -> Handler {
    handler(|_task, _runtime, _ctx| async { Ok(()) })
}

/// Waits for its signal, records that it saw it, and ends `aborted` through its abort handler.
fn waiting_task(signals: &Signals) -> JsonTask {
    let signals = signals.clone();
    one_phase(
        "test.waiting",
        handler(move |_task, runtime, _ctx| {
            let signals = signals.clone();
            async move {
                let _ = aborted::<()>(runtime.signal()).await;
                signals.lock().push("aborted".to_owned());
                Ok(())
            }
        }),
        handler(|_task, runtime, abort_context| async move {
            runtime
                .commit(
                    Box::new(|_tx, _current| {
                        async { Ok(Some(aborted_without_reason::<JsonValue, JsonValue>())) }.boxed()
                    }),
                    &abort_context,
                    None,
                )
                .await
        }),
    )
}

/// A context read's scan of its range, held until `release` resolves; `entered` resolves when it arrives.
struct HeldRange {
    entered: crate::task_support::Deferred,
    release: Promise<()>,
}

/// The paged read of [`TestStorage`]: which pages a context read scanned, and the hold of its first page.
#[derive(Default)]
struct Paging {
    pages: Mutex<Vec<String>>,
    first_page: Option<crate::task_support::Deferred>,
    release_first: Option<Promise<()>>,
}

/// A `ControlledStorage` with the failures and holds each test turns on. It fails each method named in `failing`
/// once, with `error`. A scan of entries with a limit above 1 is the context read's scan of its range, off the
/// Session line: `held_range` holds it until released, and `scanRange` in `failing` fails it.
struct TestStorage {
    inner: ControlledStorage,
    error: AbortReason,
    failing: Mutex<HashSet<String>>,
    held_range: Mutex<Option<HeldRange>>,
    paging: Option<Paging>,
    close_error: Option<AbortReason>,
    cancel: Option<(AbortController, AbortReason)>,
}

impl TestStorage {
    fn new() -> Self {
        Self {
            inner: ControlledStorage::new(),
            error: plain_error("disk gone"),
            failing: Mutex::default(),
            held_range: Mutex::default(),
            paging: None,
            close_error: None,
            cancel: None,
        }
    }

    fn fail(&self, method: &str) -> Result<(), AbortReason> {
        if self.failing.lock().remove(method) {
            return Err(self.error.clone());
        }
        Ok(())
    }
}

impl std::ops::Deref for TestStorage {
    type Target = ControlledStorage;

    fn deref(&self) -> &ControlledStorage {
        &self.inner
    }
}

#[async_trait]
impl Storage for TestStorage {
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
        self.fail("mintId")?;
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
        if let Some((controller, cancelled)) = &self.cancel
            && call_context
                .abort_signal()
                .is_some_and(|signal| signal.ptr_eq(controller.signal()))
        {
            controller.abort(Some(cancelled.clone()));
            return Err(cancelled.clone());
        }
        if limit > 1 {
            if let Some(paging) = &self.paging {
                paging
                    .pages
                    .lock()
                    .push(if cursor.is_none() { "first" } else { "next" }.to_owned());
                if cursor.is_none() {
                    if let Some(first_page) = &paging.first_page {
                        first_page.resolve(());
                    }
                    if let Some(release) = &paging.release_first {
                        let _ = release.clone().await;
                    }
                }
            }
            let held = self
                .held_range
                .lock()
                .as_ref()
                .map(|held| (held.entered.clone(), held.release.clone()));
            if let Some((entered, release)) = held {
                entered.resolve(());
                let _ = release.await;
            }
            self.fail("scanRange")?;
        }
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.fail("task")?;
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
        if let Some(paging) = &self.paging {
            paging.pages.lock().push("close".to_owned());
        }
        self.inner.close(close_context).await?;
        match &self.close_error {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }
}

struct Started {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    reports: Arc<Mutex<Vec<AbortReason>>>,
    signals: Signals,
    waiting: JsonTask,
}

async fn started(storage: Arc<dyn Storage>) -> Started {
    let signals: Signals = Arc::default();
    let waiting = waiting_task(&signals);
    let OpenedTasks {
        harness, reports, ..
    } = open_tasks(
        storage,
        vec![AnyTask::new(waiting.clone())],
        OpenTasksOptions::default(),
    )
    .await
    .unwrap();
    let root = harness.root(&context(), None).await.unwrap();
    Started {
        harness,
        root,
        reports,
        signals,
        waiting,
    }
}

async fn running(harness: &dyn Harness, id: TaskId) {
    while harness
        .get_task(id, &context())
        .await
        .unwrap()
        .map(|task| task.state.status())
        != Some(TaskStatus::Running)
    {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A commit through a conversation handle, its value taken back as `T`; the commit takes its place on the line at the
/// call.
fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
    commit_context: &Context,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    let committing = conversation.commit(
        Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
        commit_context,
        None,
    );
    async move { Ok(downcast_commit::<T>(committing.await?).expect("the commit's value")) }.boxed()
}

/// `root.commit((tx) => tx.appendEntry(root.id, { kind: "note" }), context)`.
fn append_note(root: &dyn Conversation) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
    let id = root.id();
    commit(
        root,
        move |tx| async move { tx.append_entry(id, EntryDraft::new("note")).await }.boxed(),
        &context(),
    )
}

async fn create_task(root: &dyn Conversation, task: &JsonTask) -> TaskId {
    let task = task.clone();
    commit(
        root,
        move |tx| {
            async move {
                tx.create_task(
                    &task,
                    JsonValue::Null,
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        },
        &context(),
    )
    .await
    .unwrap()
}

/// `rejects.toBe(error)`.
#[track_caller]
fn assert_rejects_with<T: std::fmt::Debug>(result: Result<T, AbortReason>, error: &AbortReason) {
    match result {
        Ok(value) => panic!("expected a rejection with {error}, got {value:?}"),
        Err(actual) => assert!(actual.ptr_eq(error), "expected {error:?}, got {actual:?}"),
    }
}

/// `rejects.toMatchObject({ name: "SessionFailed", cause })`.
#[track_caller]
fn assert_session_failed<T: std::fmt::Debug>(result: Result<T, AbortReason>, cause: &AbortReason) {
    match result {
        Ok(value) => panic!("expected SessionFailed, got {value:?}"),
        Err(error) => {
            let failed = error
                .downcast_ref::<SessionFailed>()
                .unwrap_or_else(|| panic!("expected SessionFailed, got {error:?}"));
            assert!(
                failed.cause.ptr_eq(cause),
                "expected cause {cause:?}, got {:?}",
                failed.cause
            );
        }
    }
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

/// `expect(end).toEqual({ kind, error })` of a watch.
#[track_caller]
fn assert_watch_failed(end: WatchEnd, error: &AbortReason) {
    match end {
        WatchEnd::Failed { error: actual } => {
            assert!(actual.ptr_eq(error), "expected {error:?}, got {actual:?}")
        }
        other => panic!("expected a failed watch, got {other:?}"),
    }
}

#[track_caller]
fn assert_same_errors(actual: &[AbortReason], expected: &[&AbortReason]) {
    assert_eq!(actual.len(), expected.len(), "{actual:?}");
    for (actual, expected) in actual.iter().zip(expected) {
        assert!(
            actual.ptr_eq(expected),
            "expected {expected:?}, got {actual:?}"
        );
    }
}

fn messages(reports: &Mutex<Vec<AbortReason>>) -> Vec<String> {
    reports.lock().iter().map(message).collect()
}

fn options(registry: Arc<dyn pi_durable::harness::types::RegistryReader>) -> HarnessOptions {
    HarnessOptions {
        telemetry: None,
        models: HarnessModels::Models(create_models(None)),
        identity: None,
        registry,
        settings: None,
        env: None,
        conversation_created: None,
        now: None,
        set_timer: None,
        on_wake: None,
        on_report: None,
        read_only: None,
    }
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

/// A commit observer from two closures.
struct Commits<A, E> {
    advance: A,
    end: E,
}

impl<A, E> CommitObserver for Commits<A, E>
where
    A: Fn() -> Result<(), AbortReason> + Send + Sync,
    E: Fn() -> Result<(), AbortReason> + Send + Sync,
{
    fn advance(
        &self,
        _publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        (self.advance)().map(|()| None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        (self.end)()
    }
}

fn observe(
    harness: &dyn Harness,
    advance: impl Fn() -> Result<(), AbortReason> + Send + Sync + 'static,
) {
    harness.observe_commits(Arc::new(Commits {
        advance,
        end: || Ok(()),
    }));
}

/// Set `pi.live`'s `compactions` to an empty list in a commit of its own.
async fn touch_live(root: &dyn Conversation) {
    let id = root.id();
    commit(
        root,
        move |tx| {
            async move {
                tx.doc(&LIVE_DOC.erased(), DocArgs::owned(id), None)
                    .await?
                    .set("compactions", Json::from(json!([])))
                    .map_err(AbortReason::error)
            }
            .boxed()
        },
        &context(),
    )
    .await
    .unwrap();
}

mod a_failed_storage_call {
    use super::*;

    #[tokio::test]
    async fn ends_everything_with_the_first_error_the_call_later_calls_waits_watches_streams_running_tasks()
     {
        let storage = Arc::new(ControlledStorage::new());
        let Started {
            harness,
            root,
            reports,
            signals,
            waiting,
        } = started(storage.clone()).await;
        let id = create_task(root.as_ref(), &waiting).await;
        harness.resume().unwrap();
        running(harness.as_ref(), id).await;
        let task = tokio::spawn(harness.wait_for_task(id, &context()));
        let idle = tokio::spawn(harness.wait_for_idle(&context()));
        let watch = harness
            .watch_doc(&LIVE_DOC.erased(), DocArgs::owned(root.id()), &context())
            .await
            .unwrap()
            .unwrap();
        let view = root.watch(&context(), None).await.unwrap();
        view.start(Arc::new(|_call, _context| async { Ok(()) }.boxed()))
            .unwrap();

        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        // The call that hit it gets the storage error itself.
        assert_rejects_with(append_note(root.as_ref()).await, &failure);

        assert_session_failed(task.await.unwrap(), &failure);
        assert_session_failed(idle.await.unwrap(), &failure);
        assert_watch_failed(watch.closed().await, &failure);
        assert_watch_failed(view.closed().await, &failure);
        // Every later call, and a wait that starts now.
        assert_session_failed(harness.get_task(id, &context()).await, &failure);
        assert_session_failed(harness.wait_for_idle(&context()).await, &failure);
        assert_session_failed(
            root.submit(input("x"), &context()).await.map(|_| ()),
            &failure,
        );
        assert_failed_end(harness.closed().await, &failure);
        assert_eq!(*signals.lock(), ["aborted"]);
        assert_same_errors(&reports.lock(), &[&failure]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_it_from_a_read_off_the_session_line_as_a_context_read_makes() {
        let storage = Arc::new(TestStorage::new());
        let Started {
            harness,
            root,
            reports,
            ..
        } = started(storage.clone()).await;
        append_note(root.as_ref()).await.unwrap();
        storage.failing.lock().insert("scanRange".to_owned());
        assert_rejects_with(root.context(&context(), None).await, &storage.error);
        assert_failed_end(harness.closed().await, &storage.error);
        assert_same_errors(&reports.lock(), &[&storage.error]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_storage_calls_underway_with_sessionfailed_and_closes_once_they_have_settled() {
        let storage = Arc::new(TestStorage::new());
        let Started { harness, root, .. } = started(storage.clone()).await;
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let release = deferred::<()>();
                append_note(root.as_ref()).await.unwrap();
                let entered = deferred::<()>();
                *storage.held_range.lock() = Some(HeldRange {
                    entered: entered.clone(),
                    release: release.promise.clone(),
                });
                let reading = spawn_on_core(root.context(&context(), None));
                entered.promise.clone().await.unwrap();
                // Another call fails the Session while the context read is underway.
                storage.failing.lock().insert("mintId".to_owned());
                assert_rejects_with(append_note(root.as_ref()).await, &storage.error);
                let closed = Arc::new(AtomicBool::new(false));
                {
                    let (closed, ending) = (closed.clone(), harness.closed());
                    spawn_on_core(async move {
                        ending.await;
                        closed.store(true, Ordering::SeqCst);
                    });
                }
                for _ in 0..5 {
                    macrotask().await;
                }
                assert!(!closed.load(Ordering::SeqCst));
                // The read succeeds at the backend, yet its caller gets the failure: nothing it read is used.
                release.resolve(());
                assert_session_failed(reading.await.unwrap(), &storage.error);
                assert_failed_end(harness.closed().await, &storage.error);
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn closes_the_backend_only_after_a_paged_read_underway_which_cannot_start_another_page() {
        let first_page = deferred::<()>();
        let release_first = deferred::<()>();
        let storage = Arc::new(TestStorage {
            paging: Some(Paging {
                pages: Mutex::default(),
                first_page: Some(first_page.clone()),
                release_first: Some(release_first.promise.clone()),
            }),
            ..TestStorage::new()
        });
        let Started { harness, root, .. } = started(storage.clone()).await;
        // More entries than one page of the context read.
        let id = root.id();
        commit(
            root.as_ref(),
            move |tx| {
                async move {
                    for _ in 0..300 {
                        tx.append_entry(id, EntryDraft::new("note")).await?;
                    }
                    Ok(())
                }
                .boxed()
            },
            &context(),
        )
        .await
        .unwrap();
        let reading = tokio::spawn(root.context(&context(), None));
        first_page.promise.clone().await.unwrap();
        let closing = tokio::spawn(harness.close(&context()));
        // The spawned close runs up to its wait for the read underway, as upstream's does before the read goes on.
        flush().await;
        release_first.resolve(());
        match reading.await.unwrap() {
            Ok(_) => panic!("expected the read to reject"),
            Err(error) => assert!(message(&error).contains("is closed"), "{error}"),
        }
        closing.await.unwrap().unwrap();
        assert_eq!(
            *storage.paging.as_ref().unwrap().pages.lock(),
            ["first", "close"]
        );
        assert!(matches!(harness.closed().await, SessionEnd::Closed));
    }

    #[tokio::test]
    async fn fails_it_when_storage_cannot_close_an_earlier_failure_stays_the_cause() {
        let close_error = plain_error("close failed");
        let failing_close = || {
            Arc::new(TestStorage {
                close_error: Some(close_error.clone()),
                ..TestStorage::new()
            })
        };
        let healthy = started(failing_close()).await;
        assert_rejects_with(healthy.harness.close(&context()).await, &close_error);
        assert_failed_end(healthy.harness.closed().await, &close_error);
        assert_same_errors(&healthy.reports.lock(), &[&close_error]);

        let storage = failing_close();
        let failed = started(storage.clone()).await;
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        assert_rejects_with(append_note(failed.root.as_ref()).await, &failure);
        assert_failed_end(failed.harness.closed().await, &failure);
        assert_same_errors(&failed.reports.lock(), &[&failure]);
    }

    #[tokio::test]
    async fn rejects_the_harness_s_own_calls_with_sessionfailed_after_a_failure() {
        let storage = Arc::new(ControlledStorage::new());
        let Started { harness, root, .. } = started(storage.clone()).await;
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        assert_rejects_with(append_note(root.as_ref()).await, &failure);
        assert_session_failed(harness.resume(), &failure);
        assert_session_failed(harness.root(&context(), None).await.map(|_| ()), &failure);
        assert_session_failed(
            harness
                .conversation(root.id(), &context())
                .await
                .map(|_| ()),
            &failure,
        );
        assert_session_failed(
            harness
                .create_conversation(
                    ConversationCreateOptions {
                        ownership: ConversationOwnership::Ownerless,
                        agent: None,
                        init: None,
                    },
                    &context(),
                )
                .await
                .map(|_| ()),
            &failure,
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_what_a_task_holds_as_failed_not_as_cancelled_by_its_signal() {
        let ends: Arc<Mutex<Vec<(WatchEnd, String)>>> = Arc::default();
        let watching = deferred::<()>();
        let watcher = {
            let (ends, watching) = (ends.clone(), watching.clone());
            one_phase(
                "test.watcher",
                handler(move |_task, runtime, phase_context| {
                    let (ends, watching) = (ends.clone(), watching.clone());
                    async move {
                        let conversation_id = runtime.conversation_id();
                        let doc = runtime
                            .watch_doc(
                                &LIVE_DOC.erased(),
                                DocArgs::owned(conversation_id),
                                &phase_context,
                            )
                            .await?
                            .unwrap();
                        let handle = runtime
                            .conversation(conversation_id, &phase_context)
                            .await?
                            .unwrap();
                        let idle =
                            handle
                                .wait_for_idle(&phase_context)
                                .map(|result| match result {
                                    Ok(()) => "resolved".to_owned(),
                                    Err(error)
                                        if error.downcast_ref::<SessionFailed>().is_some() =>
                                    {
                                        "SessionFailed".to_owned()
                                    }
                                    Err(error) => format!("{error:?}"),
                                });
                        watching.resolve(());
                        let end = doc.closed().await;
                        let idle = idle.await;
                        ends.lock().push((end, idle));
                        Ok(())
                    }
                }),
                no_abort(),
            )
        };
        let storage = Arc::new(ControlledStorage::new());
        let opened = open_tasks(
            storage.clone(),
            vec![AnyTask::new(watcher.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.harness.root(&context(), None).await.unwrap();
        create_task(root.as_ref(), &watcher).await;
        opened.harness.resume().unwrap();
        watching.promise.clone().await.unwrap();
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        assert_rejects_with(append_note(root.as_ref()).await, &failure);
        opened.harness.closed().await;
        let ends = ends.lock().clone();
        assert_eq!(ends.len(), 1);
        let (end, idle) = ends.into_iter().next().unwrap();
        assert_watch_failed(end, &failure);
        assert_eq!(idle, "SessionFailed");
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_it_from_a_failed_id_mint() {
        let storage = Arc::new(TestStorage::new());
        let Started { harness, root, .. } = started(storage.clone()).await;
        storage.failing.lock().insert("mintId".to_owned());
        assert_rejects_with(append_note(root.as_ref()).await, &storage.error);
        assert_failed_end(harness.closed().await, &storage.error);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn does_not_commit_what_a_callback_did_after_it_caught_a_failed_read() {
        let storage = Arc::new(TestStorage::new());
        let Started { harness, root, .. } = started(storage.clone()).await;
        let written = storage.admitted_commits.lock().len();
        storage.failing.lock().insert("task".to_owned());
        let id = root.id();
        assert_session_failed(
            commit(
                root.as_ref(),
                move |tx| {
                    async move {
                        let _ = tx.task(id_from_number(1)).await;
                        tx.append_entry(id, EntryDraft::new("note")).await?;
                        Ok(())
                    }
                    .boxed()
                },
                &context(),
            )
            .await,
            &storage.error,
        );
        assert_eq!(storage.admitted_commits.lock().len(), written);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_it_for_a_storagerequesterror_from_a_commit_whose_effect_is_unknown() {
        let storage = Arc::new(ControlledStorage::new());
        let Started { harness, root, .. } = started(storage.clone()).await;
        let rejection = AbortReason::error(StorageRequestError::new("bad batch"));
        storage.fail_next_commit(rejection.clone());
        assert_rejects_with(append_note(root.as_ref()).await, &rejection);
        assert_failed_end(harness.closed().await, &rejection);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_only_the_call_for_an_invalid_request() {
        let Started {
            harness,
            root,
            reports,
            ..
        } = started(Arc::new(MemoryStorage::new())).await;
        let entry = append_note(root.as_ref()).await.unwrap();
        let query = |order: Option<ScanOrder>| EntryQuery {
            conversation_id: root.id(),
            min_entry_id: None,
            max_entry_id: None,
            order,
        };
        let cursor = |value: serde_json::Value| -> Cursor {
            serde_json::from_value(value).expect("a cursor")
        };
        let mut requests: Vec<BoxFuture<'static, Result<(), AbortReason>>> = Vec::new();
        requests.push(
            root.entries(
                query(None),
                10,
                Some(cursor(json!({ "after": "x" }))),
                &context(),
            )
            .map(|result| result.map(|_| ()))
            .boxed(),
        );
        {
            let (root, ascending, descending) = (
                root.clone(),
                query(Some(ScanOrder::Ascending)),
                query(Some(ScanOrder::Descending)),
            );
            requests.push(
                async move {
                    let page = root.entries(ascending, 1, None, &context()).await?;
                    let next = page.next.unwrap_or_else(|| {
                        serde_json::from_value(json!({ "after": 1, "order": "ascending" })).unwrap()
                    });
                    root.entries(descending, 1, Some(next), &context()).await?;
                    Ok(())
                }
                .boxed(),
            );
        }
        requests.push(commit(
            root.as_ref(),
            |tx| {
                async move {
                    tx.scan_entries(
                        EntryQuery {
                            conversation_id: pi_durable::types::ConversationId(999_999),
                            min_entry_id: None,
                            max_entry_id: None,
                            order: None,
                        },
                        10,
                        None,
                    )
                    .await?;
                    Ok(())
                }
                .boxed()
            },
            &context(),
        ));
        // `pi.live` keeps no history.
        requests.push(
            harness
                .snapshot_as_of(
                    &LIVE_DOC.erased(),
                    DocArgs::owned(root.id()),
                    entry.id,
                    &context(),
                )
                .map(|result| result.map(|_| ()))
                .boxed(),
        );
        for request in requests {
            match request.await {
                Ok(()) => panic!("expected a StorageRequestError"),
                Err(error) => assert!(
                    error.downcast_ref::<StorageRequestError>().is_some(),
                    "expected a StorageRequestError, got {error:?}"
                ),
            }
        }
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                append_note(root.as_ref()).await.unwrap();
                let ended = Arc::new(AtomicBool::new(false));
                {
                    let (ended, closed) = (ended.clone(), harness.closed());
                    spawn_on_core(async move {
                        closed.await;
                        ended.store(true, Ordering::SeqCst);
                    });
                }
                macrotask().await;
                assert!(!ended.load(Ordering::SeqCst));
                assert!(reports.lock().is_empty());
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn fails_it_for_a_throw_in_its_own_commit_listeners_which_would_leave_memory_behind_storage()
     {
        let storage = Arc::new(ControlledStorage::new());
        let Started {
            harness,
            root,
            reports,
            ..
        } = started(storage.clone()).await;
        let bug = plain_error("listener bug");
        {
            let bug = bug.clone();
            harness_impl(harness.as_ref())
                .unwrap()
                .session()
                .follow_commits(Arc::new(move |_publication, _context| Err(bug.clone())))
                .unwrap();
        }
        // The commit itself is durable and resolves; the Session fails behind it.
        append_note(root.as_ref()).await.unwrap();
        assert_failed_end(harness.closed().await, &bug);
        assert_same_errors(&reports.lock(), &[&bug]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_it_for_a_storage_error_during_a_host_close_before_the_backend_closes() {
        let storage = Arc::new(ControlledStorage::new());
        let Started {
            harness,
            root,
            reports,
            ..
        } = started(storage.clone()).await;
        let held = storage.hold_commits();
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        let committing = tokio::spawn(append_note(root.as_ref()));
        held.entered().await;
        let closing = tokio::spawn(harness.close(&context()));
        held.release();
        assert_rejects_with(committing.await.unwrap(), &failure);
        closing.await.unwrap().unwrap();
        assert_failed_end(harness.closed().await, &failure);
        assert_same_errors(&reports.lock(), &[&failure]);
    }

    #[tokio::test]
    async fn ends_an_abort_that_joins_a_run_ignoring_its_signal_and_a_reentrant_report_finds_the_session_failed()
     {
        let release = deferred::<()>();
        let entered = deferred::<()>();
        let stubborn = {
            let (release, entered) = (release.clone(), entered.clone());
            one_phase(
                "test.stubborn",
                handler(move |_task, _runtime, _ctx| {
                    let (release, entered) = (release.clone(), entered.clone());
                    async move {
                        entered.resolve(());
                        let _ = release.promise.await;
                        Ok(())
                    }
                }),
                no_abort(),
            )
        };
        let storage = Arc::new(ControlledStorage::new());
        let registry = create_registry::<ToolRegistration>();
        let mut extension = Extension::new("tasks");
        extension.tasks = Some(vec![AnyTask::new(stubborn.clone())]);
        registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        let harness_ref: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
        let reentered: Arc<Mutex<Option<Waiting>>> = Arc::default();
        let mut harness_options = options(registry);
        {
            let (harness_ref, reentered) = (harness_ref.clone(), reentered.clone());
            harness_options.on_report = Some(Arc::new(move |_report| {
                let mut reentered = reentered.lock();
                if reentered.is_none()
                    && let Some(harness) = harness_ref.lock().clone()
                {
                    *reentered = Some(harness.wait_for_idle(&context()));
                }
                Ok(())
            }));
        }
        let harness = <dyn Harness>::open(storage.clone(), harness_options, &context())
            .await
            .unwrap();
        *harness_ref.lock() = Some(harness.clone());
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let root = harness.root(&context(), None).await.unwrap();
                let id = create_task(root.as_ref(), &stubborn).await;
                harness.resume().unwrap();
                entered.promise.clone().await.unwrap();
                let held = storage.hold_commits();
                let aborting = spawn_on_core(harness.abort_task(id, &context()));
                held.entered().await;
                held.release();
                // The abort mark commits and the abort joins the run, which ignores its signal; then the Session fails.
                let failure = plain_error("disk gone");
                tokio::time::sleep(Duration::from_millis(5)).await;
                storage.fail_next_commit(failure.clone());
                assert_rejects_with(append_note(root.as_ref()).await, &failure);
                assert_session_failed(aborting.await.unwrap(), &failure);
                let reentered = reentered.lock().take().expect("a reentrant wait");
                assert_session_failed(reentered.await, &failure);
                release.resolve(());
                *harness_ref.lock() = None;
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn does_not_fail_it_for_a_read_its_caller_cancelled() {
        let controller = AbortController::new();
        let cancelled = plain_error("caller gave up");
        let storage = Arc::new(TestStorage {
            cancel: Some((controller.clone(), cancelled.clone())),
            ..TestStorage::new()
        });
        let Started { harness, root, .. } = started(storage).await;
        // An entry to scan: the Session's cache answers the bounds of the context, not its entries.
        append_note(root.as_ref()).await.unwrap();
        let cancelling = with_abort_signal(controller.signal(), &context());
        assert_rejects_with(root.context(&cancelling, None).await, &cancelled);
        append_note(root.as_ref()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }
}

mod listener_and_report_errors {
    use super::*;

    #[tokio::test]
    async fn reports_a_listener_or_onreport_whose_promise_rejects_without_an_unhandled_rejection() {
        let Started {
            harness,
            root,
            reports,
            ..
        } = started(Arc::new(MemoryStorage::new())).await;
        let async_throw = || Err(plain_error("async listener"));
        observe(harness.as_ref(), async_throw);
        harness.subscribe_close(Box::new(async_throw));
        append_note(root.as_ref()).await.unwrap();
        harness.close(&context()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(messages(&reports), ["async listener", "async listener"]);

        let registry = create_registry::<ToolRegistration>();
        let mut rejecting_options = options(registry);
        rejecting_options.on_report = Some(Arc::new(|_report| Err(plain_error("async listener"))));
        let rejecting = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            rejecting_options,
            &context(),
        )
        .await
        .unwrap();
        observe(rejecting.as_ref(), || Err(plain_error("sync listener")));
        let again = rejecting.root(&context(), None).await.unwrap();
        append_note(again.as_ref()).await.unwrap();
        rejecting.close(&context()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    #[tokio::test]
    async fn reports_a_throwing_commit_or_close_listener_and_runs_the_others_the_commit_stands() {
        let storage = Arc::new(MemoryStorage::new());
        let Started {
            harness,
            root,
            reports,
            ..
        } = started(storage).await;
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        observe(harness.as_ref(), || Err(plain_error("commit listener")));
        {
            let seen = seen.clone();
            observe(harness.as_ref(), move || {
                seen.lock().push("commit".to_owned());
                Ok(())
            });
        }
        harness.subscribe_close(Box::new(|| Err(plain_error("close listener"))));
        {
            let seen = seen.clone();
            harness.subscribe_close(Box::new(move || {
                seen.lock().push("close".to_owned());
                Ok(())
            }));
        }
        append_note(root.as_ref()).await.unwrap();
        harness.close(&context()).await.unwrap();
        assert_eq!(*seen.lock(), ["commit", "close"]);
        assert_eq!(messages(&reports), ["commit listener", "close listener"]);
    }

    #[tokio::test]
    async fn keeps_feeding_the_other_observers_of_a_view_when_one_throws() {
        struct Throwing(AbortReason);
        impl Observer<ConversationView> for Throwing {
            fn advance(
                &self,
                _call: WatchCall<ConversationView>,
                _context: &Context,
            ) -> pi_durable::types::ObserverAdvance {
                Err(self.0.clone())
            }

            fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
                Ok(())
            }
        }
        let Started {
            harness,
            root,
            reports,
            ..
        } = started(Arc::new(MemoryStorage::new())).await;
        let failure = plain_error("observer broke");
        harness
            .observe_conversation(
                root.id(),
                Arc::new(Throwing(failure.clone())),
                &context(),
                None,
            )
            .await
            .unwrap();
        let watch = root.watch(&context(), None).await.unwrap();
        let seen: Arc<AtomicUsize> = Arc::default();
        {
            let seen = seen.clone();
            watch
                .start(Arc::new(on_value(move |_call, _context| {
                    let seen = seen.clone();
                    async move {
                        seen.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    }
                })))
                .unwrap();
        }
        append_note(root.as_ref()).await.unwrap();
        while seen.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_same_errors(&reports.lock(), &[&failure]);
        harness.close(&context()).await.unwrap();
        assert_eq!(watch.closed().await, WatchEnd::Ended);
    }

    #[tokio::test]
    async fn contains_a_fulfilled_thenable_that_calls_only_its_fulfillment_handler() {
        let errors: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
        let kept = errors.clone();
        // What settles fulfilled reports nothing.
        contained(|| Ok(()), move |error| kept.lock().push(error));
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(errors.lock().is_empty());
    }

    #[tokio::test]
    async fn contains_a_rejected_promise_from_another_realm() {
        let errors: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
        let kept = errors.clone();
        contained(
            || Err(plain_error("foreign")),
            move |error| kept.lock().push(error),
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(messages(&errors), ["foreign"]);
    }

    #[tokio::test]
    async fn reports_a_throwing_watch_listener_which_ends_that_watch() {
        let Started {
            harness,
            root,
            reports,
            ..
        } = started(Arc::new(MemoryStorage::new())).await;
        let watch = harness
            .watch_doc(&LIVE_DOC.erased(), DocArgs::owned(root.id()), &context())
            .await
            .unwrap()
            .unwrap();
        let failure = plain_error("listener broke");
        {
            let failure = failure.clone();
            watch
                .start(Arc::new(move |_call, _context| {
                    let failure = failure.clone();
                    async move { Err(failure) }.boxed()
                }))
                .unwrap();
        }
        touch_live(root.as_ref()).await;
        match watch.closed().await {
            WatchEnd::ListenerError { error } => assert!(error.ptr_eq(&failure), "{error:?}"),
            other => panic!("expected listener_error, got {other:?}"),
        }
        assert_same_errors(&reports.lock(), &[&failure]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn faults_only_the_task_and_ends_only_the_watch_for_a_thrown_value_that_cannot_be_formatted()
     {
        /// A thrown value that is no error.
        struct Unformattable;
        let throws = one_phase(
            "test.throws-unformattable",
            handler(|_task, _runtime, _ctx| async { Err(AbortReason::value(Unformattable)) }),
            no_abort(),
        );
        let opened = open_tasks(
            Arc::new(MemoryStorage::new()),
            vec![AnyTask::new(throws.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.harness.root(&context(), None).await.unwrap();
        let watch = opened
            .harness
            .watch_doc(&LIVE_DOC.erased(), DocArgs::owned(root.id()), &context())
            .await
            .unwrap()
            .unwrap();
        watch
            .start(Arc::new(|_call, _context| {
                async { Err(AbortReason::value(Unformattable)) }.boxed()
            }))
            .unwrap();
        let id = create_task(root.as_ref(), &throws).await;
        opened.harness.resume().unwrap();
        let receipt = opened.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            serde_json::to_value(&receipt).unwrap()["state"]["outcome"],
            json!({ "status": "faulted", "error": { "message": "[object Object]" } })
        );
        touch_live(root.as_ref()).await;
        assert!(matches!(
            watch.closed().await,
            WatchEnd::ListenerError { .. }
        ));
        append_note(root.as_ref()).await.unwrap();
        opened.harness.close(&context()).await.unwrap();
    }

    #[test]
    fn reports_a_throwing_clock_once_also_when_the_report_handler_reads_the_clock_again() {
        let reports: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
        let clock: Arc<OnceLock<Arc<dyn Fn() -> f64 + Send + Sync>>> = Arc::default();
        let (kept, reentry) = (reports.clone(), clock.clone());
        let made = safe_now(
            Some(Arc::new(|| Err(plain_error("clock broke")))),
            Arc::new(move |error, _info| {
                let count = {
                    let mut reports = kept.lock();
                    reports.push(error);
                    reports.len()
                };
                // Reentry, as a handler that commits does: the clock is read again before this report returns.
                if count < 5 {
                    (reentry.get().unwrap())();
                }
            }),
        );
        let _ = clock.set(made.clone());
        assert!(made().is_finite());
        made();
        assert_eq!(messages(&reports), ["clock broke"]);
    }

    #[tokio::test]
    async fn keeps_working_when_onreport_throws_and_falls_back_to_date_now_when_the_clock_throws() {
        let signals: Signals = Arc::default();
        let waiting = waiting_task(&signals);
        let registry = create_registry::<ToolRegistration>();
        let mut extension = Extension::new("tasks");
        extension.tasks = Some(vec![AnyTask::new(waiting.clone())]);
        registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        let mut harness_options = options(registry);
        harness_options.now = Some(Arc::new(|| Err(plain_error("clock broke"))));
        harness_options.on_report = Some(Arc::new(|_report| Err(plain_error("report broke"))));
        let harness =
            <dyn Harness>::open(Arc::new(MemoryStorage::new()), harness_options, &context())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let id = create_task(root.as_ref(), &waiting).await;
        harness.resume().unwrap();
        running(harness.as_ref(), id).await;
        assert!(
            harness
                .get_task(id, &context())
                .await
                .unwrap()
                .unwrap()
                .started_at
                .is_some()
        );
        harness.abort_task(id, &context()).await.unwrap();
        let receipt = harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            receipt
                .state
                .outcome()
                .map(|outcome| serde_json::to_value(outcome).unwrap()["status"].clone()),
            Some(json!("aborted"))
        );
        harness.close(&context()).await.unwrap();
    }
}
