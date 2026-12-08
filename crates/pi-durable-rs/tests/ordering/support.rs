//! Helpers of the ordering tests: a storage that records, delays, holds and refuses calls, a Session over it, commits
//! tagged with a name that their publications carry, and recorders of the line, the publications and the host
//! observers.
//!
//! Every test runs on a multi-threaded runtime with callers on several threads, so nothing here relies on a yield of
//! the test reaching the core: waits poll in real time.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs::documents::{AnyDocToken, define_doc};
use pi_durable_rs::errors::SessionFailed;
use pi_durable_rs::session::session::{ObservedCommit, SessionImpl, SessionOptions};
use pi_durable_rs::session::transaction::Transaction;
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::types::{
    CommitChange, CommitObserver, CommitOptions, CommitPersistence, CommitPublication,
    CommitResult, CommonDocDefinition, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, Cursor, DocArgs, DocDefinition, DocumentAddress, DocumentCommitChange,
    DocumentFork, DocumentHistory, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord,
    DocumentSemantics, EntryId, EntryQuery, EntryRecord, HeadMarker, JsonObject, Page, Seq,
    Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery,
    SubmissionRecord, SubmissionStatus, TableCommitChange, TaskId, TaskQuery, TaskRecord,
    TaskState,
};
use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, Context};
use pi_durable_rs_chord::delta::{Draft, Json};
use pi_durable_rs_chord::watch::{PlainError, WatchEnd};
use pi_durable_rs_js::AbortReason;
use serde_json::json;

pub fn ctx() -> Context {
    BACKGROUND_CONTEXT.clone()
}

pub fn plain_error(message: &str) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.to_owned(),
    })
}

pub fn message(error: &AbortReason) -> String {
    pi_durable_rs::errors::error_message(error)
}

pub fn is_session_failed(error: &AbortReason) -> bool {
    error.downcast_ref::<SessionFailed>().is_some()
}

/// A latest, initial-fork conversation document, so a deferred commit may hold it: a counter `n` and the `tag` of the
/// commit that wrote it last.
pub static NOTE: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define_doc(DocDefinition::<JsonObject> {
        common: CommonDocDefinition {
            kind: "ordering.note".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(|| Ok(Json::from(json!({ "n": 0 })))),
        _value: PhantomData,
    })
    .expect("a valid document")
    .erased()
});

/// Deferred until another trigger stores it: no deadline.
pub const DEFERRED: CommitOptions = CommitOptions {
    persistence: Some(CommitPersistence::Deferred {
        within_ms: Some(f64::INFINITY),
    }),
};

/// A flag that opens once and wakes everyone waiting for it, on any thread.
#[derive(Default)]
pub struct Latch {
    open: AtomicBool,
    notify: tokio::sync::Notify,
}

impl Latch {
    pub fn new() -> Arc<Latch> {
        Arc::new(Latch::default())
    }

    pub fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    pub async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_open() {
                return;
            }
            notified.await;
        }
    }
}

/// Poll `check` in real time until it holds; panics after 10 s.
#[track_caller]
pub fn eventually(check: impl Fn() -> bool) -> impl Future<Output = ()> {
    let location = std::panic::Location::caller();
    async move {
        let start = Instant::now();
        while !check() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "condition not reached (eventually at {location})"
            );
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
    }
}

/// A deterministic generator for latencies, shared by threads.
pub struct Random(AtomicU64);

impl Random {
    pub fn new(seed: u64) -> Random {
        Random(AtomicU64::new(seed.max(1)))
    }

    /// A number in `0..bound`.
    pub fn below(&self, bound: u64) -> u64 {
        let mut x = self.0.load(Ordering::Relaxed);
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.store(x, Ordering::Relaxed);
        if bound == 0 { 0 } else { x % bound }
    }
}

/// One call of [`TestStorage::commit`] or its close, in the order they happened.
#[derive(Debug, Clone, PartialEq)]
pub enum StorageEvent {
    CallStart { call: usize, batches: usize },
    CallEnd { call: usize },
    Close,
}

/// The error of a call [`TestStorage::reject_next_after`] makes reject.
pub const STORAGE_LOST: &str = "the storage lost its connection";

type Refuse = Box<dyn Fn(&[StorageWrite]) -> bool + Send + Sync>;
type CallStartHook = Arc<dyn Fn(usize) + Send + Sync>;

/// Memory storage that delays each commit call by a random latency, holds the next call while a hold is set, refuses
/// the first batch a predicate matches, rejects a call after storing some of its batches, and records its calls: which call stored each seq, the number of durable
/// batches, the calls in flight, and the order of calls and close.
#[derive(Default)]
pub struct TestStorage {
    memory: MemoryStorage,
    /// Largest latency of a call, in microseconds; 0 for none.
    pub latency_us: AtomicU64,
    random: Mutex<Option<Random>>,
    held: Mutex<Option<(Arc<Latch>, Arc<Latch>)>>,
    refuse: Mutex<Option<Refuse>>,
    /// The next call stores this many of its batches and then rejects with [`STORAGE_LOST`].
    reject_after: Mutex<Option<usize>>,
    /// Calls so far.
    pub calls: AtomicUsize,
    pub in_flight: AtomicUsize,
    pub max_in_flight: AtomicUsize,
    /// Batches made durable so far.
    pub durable: AtomicUsize,
    /// The call that stored each seq.
    pub call_of_seq: Mutex<HashMap<Seq, usize>>,
    pub events: Mutex<Vec<StorageEvent>>,
    /// Runs at the start of each call with the number of batches made durable before it.
    pub on_call_start: Mutex<Option<CallStartHook>>,
}

impl TestStorage {
    pub fn new() -> Arc<TestStorage> {
        Arc::new(TestStorage::default())
    }

    pub fn with_latency(latency_us: u64, seed: u64) -> Arc<TestStorage> {
        let storage = TestStorage::default();
        storage.latency_us.store(latency_us, Ordering::SeqCst);
        *storage.random.lock() = Some(Random::new(seed));
        Arc::new(storage)
    }

    /// Hold the next commit call until the returned release opens; the first latch opens once it is held.
    pub fn hold_next(&self) -> (Arc<Latch>, Arc<Latch>) {
        let entered = Latch::new();
        let release = Latch::new();
        *self.held.lock() = Some((entered.clone(), release.clone()));
        (entered, release)
    }

    pub fn set_refuse(&self, refuse: impl Fn(&[StorageWrite]) -> bool + Send + Sync + 'static) {
        *self.refuse.lock() = Some(Box::new(refuse));
    }

    /// Make the next commit call store its first `stored` batches and then reject.
    pub fn reject_next_after(&self, stored: usize) {
        *self.reject_after.lock() = Some(stored);
    }

    pub fn call_of(&self, seq: Seq) -> Option<usize> {
        self.call_of_seq.lock().get(&seq).copied()
    }

    fn latency(&self) -> Option<Duration> {
        let bound = self.latency_us.load(Ordering::SeqCst);
        if bound == 0 {
            return None;
        }
        let random = self.random.lock();
        let micros = random.as_ref().map_or(bound, |random| random.below(bound));
        Some(Duration::from_micros(micros))
    }
}

/// Decrements the calls in flight when a call ends, whichever way.
struct InFlight<'a>(&'a TestStorage, usize);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.0
            .events
            .lock()
            .push(StorageEvent::CallEnd { call: self.1 });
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
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let flying = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(flying, Ordering::SeqCst);
        self.events.lock().push(StorageEvent::CallStart {
            call,
            batches: batches.len(),
        });
        let _in_flight = InFlight(self, call);
        let hook = self.on_call_start.lock().clone();
        if let Some(hook) = hook {
            hook(self.durable.load(Ordering::SeqCst));
        }
        // Taken at the start, so a call made while another is held is the one that rejects.
        let reject_after = self.reject_after.lock().take();
        let held = self.held.lock().take();
        if let Some((entered, release)) = held {
            entered.open();
            release.wait().await;
        }
        if let Some(latency) = self.latency() {
            tokio::time::sleep(latency).await;
        }
        if let Some(count) = reject_after {
            let mut step = |index: usize, seq: Seq| {
                self.durable.fetch_add(1, Ordering::SeqCst);
                self.call_of_seq.lock().insert(seq, call);
                receive(index, seq);
            };
            let stored = &batches[..count.min(batches.len())];
            self.memory
                .commit(stored, &mut step, commit_context)
                .await?;
            return Err(plain_error(STORAGE_LOST));
        }
        let refused_at = {
            let mut refuse = self.refuse.lock();
            let at = refuse
                .as_ref()
                .and_then(|refuse| batches.iter().position(|writes| refuse(writes)));
            if at.is_some() {
                *refuse = None;
            }
            at
        };
        let stored = &batches[..refused_at.unwrap_or(batches.len())];
        let mut step = |index: usize, seq: Seq| {
            self.durable.fetch_add(1, Ordering::SeqCst);
            self.call_of_seq.lock().insert(seq, call);
            receive(index, seq);
        };
        let result = self
            .memory
            .commit(stored, &mut step, commit_context)
            .await?;
        Ok(match (result, refused_at) {
            (CommitResult::Stored { stored }, Some(at)) if stored == at => CommitResult::Refused {
                stored,
                refused: plain_error("refused"),
            },
            (result, _) => result,
        })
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
        self.memory
            .scan_entries(query, limit, cursor, call_context)
            .await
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

    async fn close(&self, _close_context: &Context) -> Result<(), AbortReason> {
        self.events.lock().push(StorageEvent::Close);
        Ok(())
    }
}

/// Run `caller(0)` in the test body and `caller(1..callers)` as spawned tasks, all at once, and wait for all of them.
pub async fn on_threads<F, Fut>(callers: usize, caller: F)
where
    F: Fn(usize) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let handles: Vec<_> = (1..callers).map(|k| tokio::spawn(caller(k))).collect();
    caller(0).await;
    for handle in handles {
        handle.await.expect("a caller panicked");
    }
}

/// A Session over `storage` that keeps documents for ten minutes.
pub fn new_session(storage: Arc<dyn Storage>) -> Arc<SessionImpl> {
    SessionImpl::new(
        storage,
        SessionOptions {
            document_retention_ms: Some(Arc::new(|| Ok(Some(600_000.0)))),
            ..SessionOptions::default()
        },
    )
}

/// A commit over the concrete transaction, registered on the line at the call.
pub fn commit<T, F>(
    session: &SessionImpl,
    options: Option<CommitOptions>,
    f: F,
) -> BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    session.commit_with(Box::new(f), &ctx(), None, options)
}

/// Create `count` ownerless conversations, each with its note stored (`n` 1), in one commit.
pub async fn conversations(session: &SessionImpl, count: usize) -> Vec<ConversationId> {
    commit(session, None, move |tx| {
        async move {
            let mut created = Vec::new();
            for _ in 0..count {
                let id = tx
                    .create_conversation(ConversationOwnership::Ownerless)
                    .await?
                    .id;
                increment(&tx.doc(&NOTE, DocArgs::owned(id), None).await?)?;
                created.push(id);
            }
            Ok(created)
        }
        .boxed()
    })
    .await
    .expect("the conversations are created")
}

/// `draft.n++`: the value it read.
pub fn increment(draft: &Draft) -> Result<f64, AbortReason> {
    let n = draft
        .get("n")
        .map_err(AbortReason::error)?
        .and_then(|value| value.as_f64())
        .unwrap_or(0.0);
    draft.set("n", n + 1.0).map_err(AbortReason::error)?;
    Ok(n)
}

/// The names of the jobs in the order the line ran them.
pub type Log = Arc<Mutex<Vec<String>>>;

/// A commit that increments the note of `id`, sets its `tag` to `tag`, and appends `tag` to `line` once it read the
/// note: as the line runs one job at a time, `line` is line order. Resolves with the `n` it read.
pub fn tagged(
    session: &SessionImpl,
    id: ConversationId,
    tag: String,
    line: &Log,
    options: Option<CommitOptions>,
) -> BoxFuture<'static, Result<f64, AbortReason>> {
    let line = line.clone();
    commit(session, options, move |tx| {
        async move {
            let draft = tx.doc(&NOTE, DocArgs::owned(id), None).await?;
            let n = increment(&draft)?;
            draft.set("tag", tag.as_str()).map_err(AbortReason::error)?;
            line.lock().push(tag);
            Ok(n)
        }
        .boxed()
    })
}

/// The tags of the notes a document change carries.
fn document_tag(change: &DocumentCommitChange) -> Option<String> {
    match change {
        DocumentCommitChange::Change { value, .. } => {
            value.get("tag").and_then(Json::as_str).map(str::to_owned)
        }
        DocumentCommitChange::Retire { .. } | DocumentCommitChange::Copy { .. } => None,
    }
}

/// The tags a commit's changes carry.
pub fn change_tags(changes: &[CommitChange]) -> Vec<String> {
    changes
        .iter()
        .filter_map(|change| match change {
            CommitChange::Document(document) => document_tag(document),
            CommitChange::Table(_) => None,
        })
        .collect()
}

/// The tags a publication to the Session's own observers carries.
pub fn observed_tags(publication: &ObservedCommit) -> Vec<String> {
    match publication {
        ObservedCommit::Stored { changes, .. } => change_tags(changes),
        ObservedCommit::Memory { changes } => changes.iter().filter_map(document_tag).collect(),
    }
}

/// One publication to the Session's own observers: its seq (none for a deferred one), its tags, the tasks it made
/// terminal, the tasks it abort-marked and the submissions it settled.
#[derive(Debug, Clone)]
pub struct Published {
    pub seq: Option<Seq>,
    pub tags: Vec<String>,
    pub terminal: Vec<TaskId>,
    pub marked: Vec<TaskId>,
    pub settled: Vec<SubmissionId>,
}

/// The submissions a commit's changes settle (`done` or `unanswered`).
pub fn settled_submissions(changes: &[CommitChange]) -> Vec<SubmissionId> {
    changes
        .iter()
        .filter_map(|change| match change {
            CommitChange::Table(TableCommitChange::Submission { value })
                if matches!(
                    value.status,
                    SubmissionStatus::Done | SubmissionStatus::Unanswered
                ) =>
            {
                Some(value.id)
            }
            _ => None,
        })
        .collect()
}

/// The task records a commit's changes carry.
pub fn task_records(changes: &[CommitChange]) -> Vec<&TaskRecord> {
    changes
        .iter()
        .filter_map(|change| match change {
            CommitChange::Table(TableCommitChange::Task { value }) => Some(&**value),
            CommitChange::Table(
                TableCommitChange::Conversation { .. }
                | TableCommitChange::Entry { .. }
                | TableCommitChange::Submission { .. },
            )
            | CommitChange::Document(_) => None,
        })
        .collect()
}

pub fn is_terminal(record: &TaskRecord) -> bool {
    matches!(record.state, TaskState::Terminal { .. })
}

/// Every publication, in the order the Session's own observers got them.
pub type Publications = Arc<Mutex<Vec<Published>>>;

/// Follow every publication as memory adopts it (`followCommits`): what is published, at the moment it is.
pub fn follow(session: &SessionImpl) -> Publications {
    let published: Publications = Arc::default();
    let recorder = published.clone();
    session
        .follow_commits(Arc::new(move |publication, _| {
            let (seq, tasks, settled) = match publication {
                ObservedCommit::Stored { seq, changes } => (
                    Some(*seq),
                    task_records(changes),
                    settled_submissions(changes),
                ),
                ObservedCommit::Memory { .. } => (None, Vec::new(), Vec::new()),
            };
            recorder.lock().push(Published {
                seq,
                tags: observed_tags(publication),
                terminal: tasks
                    .iter()
                    .filter(|record| is_terminal(record))
                    .map(|record| record.id)
                    .collect(),
                marked: tasks
                    .iter()
                    .filter(|record| record.abort_requested)
                    .map(|record| record.id)
                    .collect(),
                settled,
            });
            Ok(())
        }))
        .expect("the Session takes followers");
    published
}

/// The tags of `publications`, flattened, in order.
pub fn tags_of(publications: &Publications) -> Vec<String> {
    publications
        .lock()
        .iter()
        .flat_map(|published| published.tags.clone())
        .collect()
}

/// A host observer (`observeCommits`) that records what it got and runs `check` at each publication.
pub struct HostObserver {
    pub got: Mutex<Vec<CommitPublication>>,
    pub ended: Mutex<Option<WatchEnd>>,
    /// Publications that arrived after `end`.
    pub after_end: AtomicUsize,
    check: Box<dyn Fn(&CommitPublication) + Send + Sync>,
}

impl HostObserver {
    pub fn new() -> Arc<HostObserver> {
        HostObserver::checking(|_| {})
    }

    pub fn checking(
        check: impl Fn(&CommitPublication) + Send + Sync + 'static,
    ) -> Arc<HostObserver> {
        Arc::new(HostObserver {
            got: Mutex::default(),
            ended: Mutex::default(),
            after_end: AtomicUsize::new(0),
            check: Box::new(check),
        })
    }

    pub fn tags(&self) -> Vec<String> {
        self.got
            .lock()
            .iter()
            .flat_map(|publication| change_tags(&publication.changes))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.got.lock().len()
    }
}

impl CommitObserver for HostObserver {
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable_rs::types::ObserverAdvance {
        if self.ended.lock().is_some() {
            self.after_end.fetch_add(1, Ordering::SeqCst);
        }
        (self.check)(publication);
        self.got.lock().push(publication.clone());
        Ok(None)
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        *self.ended.lock() = Some(end);
        Ok(())
    }
}

/// Violations a test records from other threads, reported together.
#[derive(Clone, Default)]
pub struct Violations(Arc<Mutex<Vec<String>>>);

impl Violations {
    pub fn push(&self, violation: String) {
        self.0.lock().push(violation);
    }

    #[track_caller]
    pub fn assert_none(&self) {
        let violations = self.0.lock();
        assert!(
            violations.is_empty(),
            "{} violations, the first ones: {:#?}",
            violations.len(),
            &violations[..violations.len().min(5)]
        );
    }
}

/// Run `caller` on a thread of its own with a single-threaded runtime, as a host with one event loop per thread does,
/// and await it from the test's runtime. Several such callers run on several threads at once.
pub fn on_own_thread<F>(caller: F) -> tokio::task::JoinHandle<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a caller runtime")
            .block_on(caller)
    })
}
