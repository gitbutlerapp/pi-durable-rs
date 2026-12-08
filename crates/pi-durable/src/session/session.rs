//! Port of packages/durable/src/session/session.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `SessionImpl` lives in an `Arc` (`SessionImpl::new` returns one) and its state behind a mutex that is never held
//!   across an await or a call out of the Session. The transaction host, the writer host and the gated Storage hold
//!   a `Weak` reference to it.
//! - The members a subclass overrides (`report`, `conversationCreated`, `membershipKeys`, `beforeClose`) are the
//!   methods of [`SessionHooks`], which the Harness sets with [`SessionImpl::set_hooks`]; without hooks they do what
//!   upstream's base class does. `writeAtClose` and `storage` are public.
//! - The line (`#tail`) is a [`LineTail`]: the job before starts the next one as it leaves the line. The outcome fence
//!   (`#fence`), a promise chain upstream, is the set of jobs whose outcome is not settled and the deliveries waiting
//!   for them ([`SessionImpl::fence`]): a chain of nested futures would poll as deep as it is long, and overflow the
//!   stack with tens of thousands of queued jobs, where a promise chain does not. `#enqueue` and `#maintain` register a
//!   job in line order when they are called, as upstream does, and spawn it as a task on the Session's core
//!   (`core_thread`) when the line reaches it, as `#tail.then(...)` queues its callback then (`spawn_job`), so it runs
//!   as a promise chain does, whether or not anyone polls the handle they return. Dropping the handle does not cancel
//!   the job. Their callbacks are therefore `'static`.
//! - `queueMicrotask` and `SETTLED.then` (the host dispatch of a commit) spawn a task on the core: it runs after the
//!   publication that queued it, before the continuations of the waits that publication resolves.
//! - Errors (`unknown`) are [`AbortReason`]s. The throw of a host observer (`advance` and `end`), a close listener, a
//!   telemetry adapter and a Storage scope is its `Err`, which the Session handles as upstream's catch does. A panic
//!   is a bug and is not caught.
//! - The clock (`now`) and the retention callbacks return their throw as `Err`, which the Session handles as
//!   upstream's catch does: now, and the default.
//! - The overloads of `snapshot`, `watchDoc`, `observeDoc` and `snapshotAsOf` take the owner and key as [`DocArgs`].
//!   `snapshotAsOf`'s `at` is an [`EntryId`]; it is checked to be a safe integer.
//! - `observeCommits`, `subscribeClose` and `followCommits` throw on a failed or closed Session. Through the
//!   [`Session`] trait, whose methods return no error, `observe_commits` then ends the observer `failed` with the
//!   error and `subscribe_close` returns a detach that does nothing; [`SessionImpl::try_observe_commits`] and
//!   [`SessionImpl::try_subscribe_close`] return the error.
//! - Upstream's Harness is a Session subclass, so whatever keeps the Session alive keeps the Harness. Here the Harness
//!   owns the Session and the Session holds it weakly through its hooks. Each pending reference upstream's closures
//!   make (a timer, a queued dispatch, an attached observer or watch) holds a [`KeepAlive`]: the Session and, while
//!   it has one, its owner, released when the reference ends.
//! - `ownsTransaction(tx)` downcasts the `&dyn Tx` (`Tx::as_any`) and returns the [`Transaction`].
//! - A guarded observer's `advance` returns its throw as `Err`; there are no thenables to observe.
//! - `GuardedStorage`'s set of calls underway is a count with a notifier. `toWellFormed` of a document key is the key
//!   itself: a Rust string has no lone surrogates.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use chord::context::{BACKGROUND_CONTEXT, Context, await_with_context, without_abort_signal};
use chord::delta::{Op, track};
use chord::json::TypeError;
use chord::watch::{PlainError, Watch, WatchCall, WatchEnd};
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::{BoxFuture, Shared};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::{AbortReason, AbortSignal, DomException};
use pi_telemetry::{AttributeValue, SpanAttributes};

use crate::documents::{
    AnyDocDefinition, AnyDocToken, DocumentError, ResolvedAddress, address_id, check_record_scope,
    check_record_version, materialize_document, resolve_address,
};
use crate::errors::{ReadOnlySession, SessionFailed, StorageRequestError};
use crate::ids::{Identity, identity_problem};
use crate::session::core_thread::{Core, CoreHandle, detach_here, spawn_on_core};
use crate::timers::{Timers, host_timers};
use crate::types::{
    CloseListener, CommitChange, CommitChangeFn, CommitObservation, CommitObserver, CommitOptions,
    CommitPersistence, CommitPublication, CommitResult, ConversationId, ConversationQuery,
    ConversationRecord, Cursor, Detach, DocArgs, DocumentAddress, DocumentCommitChange,
    DocumentContent, DocumentId, DocumentObserver, DocumentPoint, DocumentQuery, DocumentReader,
    DocumentRecord, DocumentScope, DocumentWatch, EntryId, EntryQuery, EntryRecord, HeadMarker,
    HostCallback, JsMap, JsonObject, Observation, Observer, ObserverAdvance, Page, ReportInfo, Seq,
    Session, SessionEnd, SetTimer, Storage, StorageWrite, StoredDocument, StoredEntry,
    SubmissionId, SubmissionQuery, SubmissionRecord, SubmissionStatus, TableCommitChange, TaskId,
    TaskQuery, TaskRecord, TaskStatus, Tx,
};

use super::cached_storage::{CachedStorage, scope_of};
use super::conversation_tails::ConversationTails;
use super::keys::{
    ALL_KEYS, GatedStorage, TouchGate, append_key, conversation_key, document_key, incarnation_key,
};
use super::transaction::{
    AdoptedDocuments, HeldChange, HeldDocument, LoadedDocument, Transaction, TransactionHost,
    TransactionScope, store_held,
};
use super::writer::{
    Discard, PartSpec, Publish, PublishFailure, PublishFailureKind, Writer, WriterHost,
};

/// What the Session's own components observe of one commit (`followCommits()`): a stored commit with its own changes,
/// or a deferred one adopted in memory only (`CommitPersistence`), which changes documents only. Memory is never
/// behind: a later store of held changes is not observed again.
#[derive(Debug, Clone, PartialEq)]
pub enum ObservedCommit {
    Stored {
        seq: Seq,
        changes: Vec<CommitChange>,
    },
    Memory {
        changes: Vec<DocumentCommitChange>,
    },
}

/// One of the Session's own listeners (`followCommits()`); an `Err` is a throw, which fails the Session.
pub type InternalListener =
    Arc<dyn Fn(&ObservedCommit, &Context) -> Result<(), AbortReason> + Send + Sync>;

/// Release of a pin (`#pinDocument`); idempotent.
type Unpin = Arc<dyn Fn() + Send + Sync>;

/// A held document (`HeldDocument`) as the Session keeps it: pinned in the cache until stored.
struct Hold {
    held: HeldDocument,
    /// When the earliest of its held commits must be stored, on the Session clock.
    deadline: Mutex<f64>,
    unpin: Unpin,
}

/// A shared [`Hold`], as `Transaction::take_held` takes it.
#[derive(Clone)]
struct HoldRef(Arc<Hold>);

impl AsRef<HeldDocument> for HoldRef {
    fn as_ref(&self) -> &HeldDocument {
        &self.0.held
    }
}

/// The armed store of held documents: a foreground timer for the earliest deadline, `fired` once its job is queued.
struct HoldTimer {
    at: f64,
    disarm: ArmedDisarm,
    fired: AtomicBool,
}

impl HoldTimer {
    fn disarm(&self) {
        self.disarm.disarm();
    }
}

/// The pending eviction: a timer for the oldest idle document, or a line job when the retention is 0.
struct DocumentSweep {
    at: f64,
    disarm: ArmedDisarm,
}

impl DocumentSweep {
    fn disarm(&self) {
        self.disarm.disarm();
    }
}

/// The disarm of a timer the Session publishes under its lock and arms after releasing it, where upstream arms and
/// stores it in one synchronous step. A disarm that comes first, from a close or a re-arm on another thread, is
/// remembered, and the timer is disarmed as soon as it is stored: a pending timer keeps the Session and its owner.
#[derive(Default)]
struct ArmedDisarm(Mutex<ArmedState>);

#[derive(Default)]
enum ArmedState {
    #[default]
    Arming,
    Armed(crate::types::Disarm),
    Disarmed,
}

impl ArmedDisarm {
    /// Keep `disarm` of the armed timer, or call it at once when the timer was disarmed while it was armed.
    fn store(&self, disarm: crate::types::Disarm) {
        let mut state = self.0.lock();
        if matches!(*state, ArmedState::Disarmed) {
            drop(state);
            disarm();
            return;
        }
        *state = ArmedState::Armed(disarm);
    }

    fn disarm(&self) {
        let previous = std::mem::replace(&mut *self.0.lock(), ArmedState::Disarmed);
        if let ArmedState::Armed(disarm) = previous {
            disarm();
        }
    }
}

/// A pending reference to a Session, as upstream's closures make: the Session and, while it has one, its owner (the
/// Harness), since upstream's Session is the Harness. Taken where the reference starts and dropped where it ends.
#[derive(Clone)]
pub struct KeepAlive {
    session: Arc<SessionImpl>,
    owner: Option<Arc<dyn SessionHooks>>,
}

impl KeepAlive {
    /// The Session belongs to an owner that is gone: it lives on only through references that hold it alone, and
    /// what needs its owner fails.
    pub fn orphaned(&self) -> bool {
        self.owner.is_none() && self.session.hooks.get().is_some()
    }

    pub fn session(&self) -> &Arc<SessionImpl> {
        &self.session
    }
}

impl std::ops::Deref for KeepAlive {
    type Target = SessionImpl;

    fn deref(&self) -> &SessionImpl {
        &self.session
    }
}

/// No operations: a store of held changes without a change of its own.
fn no_operations() -> Arc<[Op]> {
    Arc::from([])
}

/// A line job's result: its value, delivered once `after`, the publication of its commit, settles, if it has one.
pub struct Ran<T> {
    pub value: T,
    pub after: Option<super::writer::Outcome>,
}

impl<T> Ran<T> {
    fn value(value: T) -> Self {
        Self { value, after: None }
    }
}

/// What runs once a job's outcome settles (`onJobEnd()`).
type JobEnd = Box<dyn FnOnce() + Send>;

/// A job on the line: its index in line order, and whether a touch of it waited for an unpublished writer.
struct Job {
    index: usize,
    hit: AtomicBool,
    /// Called once its outcome settles: its commit published, or never to be (`onJobEnd()`).
    ends: Mutex<Option<Vec<JobEnd>>>,
}

impl Job {
    fn new(index: usize) -> Arc<Self> {
        Arc::new(Self {
            index,
            hit: AtomicBool::new(false),
            ends: Mutex::new(None),
        })
    }

    fn hit(&self) -> bool {
        self.hit.load(Ordering::SeqCst)
    }
}

/// Jobs admitted to the line whose outcome is not delivered yet, beyond which the line waits. A count, not bytes:
/// what waits is bounded by what one commit can hold (tool output by its output limits), times the count.
const MAX_OUTSTANDING: usize = 256;

/// A future that settles once, shared by everyone who waits for it.
type Signal = Shared<BoxFuture<'static, ()>>;

/// A signal and its sender; dropping the sender settles it too.
fn signal() -> (oneshot::Sender<()>, Signal) {
    let (sender, receiver) = oneshot::channel::<()>();
    (sender, receiver.map(|_| ()).boxed().shared())
}

/// Run a line job as its own task on the Session's core once the job before it is through its line part (`previous`),
/// and return a handle that resolves with its result. A JavaScript promise chain runs whether or not anyone awaits it;
/// so does the job, in line order, whatever its caller polls. Dropping the handle does not cancel the job. A panic in
/// the job resumes in whoever awaits the handle.
///
/// The job starts as upstream's `this.#tail.then(...)` callback does, a microtask after the tail settled: it is
/// spawned once `previous` settles, now on a settled tail, and runs after what is queued on the core already. A task
/// spawned at the call instead would run at its place in the queue at the call, ahead of what the jobs before it queue
/// as they run.
fn spawn_job<R: Send + 'static>(
    core: &CoreHandle,
    previous: &LineTail,
    job: impl Future<Output = R> + Send + 'static,
) -> BoxFuture<'static, R> {
    let (spawned, handle) = oneshot::channel();
    let core = core.clone();
    previous.then(move || {
        let _ = spawned.send(core.spawn(job));
    });
    async move {
        // Dropped unspawned only when the core stops before the job's turn: nothing settles it then.
        let Ok(handle) = handle.await else {
            return futures::future::pending().await;
        };
        match handle.await {
            Ok(result) => result,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                // Cancelled only as the runtime shuts down, when nothing polls this any more.
                Err(_) => futures::future::pending().await,
            },
        }
    }
    .boxed()
}

/// The microtasks between the settling of a line job's work and the settling of upstream's `#tail` in `#enqueue()`:
/// `#onLine`'s `await work(...)` resumes and its promise settles (1), the async callback's promise that adopted it
/// settles a microtask later (2), `ran`, which adopted that, another later (3), and `#tail = ran.then(ignore, ignore)`
/// another (4). The next job's callback runs a microtask after that, and `outcome`'s reaction to `ran` in the same
/// microtask as `#tail`'s, after it.
const LINE_TAIL_TICKS: usize = 4;

/// The microtasks between the settling of a `#maintain()` job's work and the settling of its `ran`, whose callback
/// returns `#onLine`'s promise from a plain arrow (session.ts:1671): `#onLine`'s promise settles (1), and `ran`, which
/// adopted it, a microtask later (2). `#tail` settles a microtask after `ran`.
const MAINTAIN_RAN_TICKS: usize = 2;

/// The end of the line: settles once the last job enqueued is through its line part, and then starts what waits for
/// it, the next job.
#[derive(Clone)]
struct LineTail(Arc<Mutex<Option<Vec<LineStart>>>>);

/// Starts a line job.
type LineStart = Box<dyn FnOnce() + Send>;

impl LineTail {
    fn settled() -> Self {
        Self(Arc::new(Mutex::new(None)))
    }

    /// A tail that settles when its [`LineDone`] is dropped.
    fn pending() -> (LineDone, Self) {
        let tail = Self(Arc::new(Mutex::new(Some(Vec::new()))));
        (LineDone(tail.clone()), tail)
    }

    /// Call `start` once the tail settles: now if it has.
    fn then(&self, start: impl FnOnce() + Send + 'static) {
        let mut waiting = self.0.lock();
        match &mut *waiting {
            Some(waiting) => waiting.push(Box::new(start)),
            None => {
                drop(waiting);
                start();
            }
        }
    }
}

/// Settles its [`LineTail`] when dropped, and starts what waits for it.
struct LineDone(LineTail);

impl Drop for LineDone {
    fn drop(&mut self) {
        let waiting = self.0.0.lock().take();
        for start in waiting.into_iter().flatten() {
            start();
        }
    }
}

/// The default source of a report: a listener, which never fails what ran it.
const LISTENER: ReportInfo = ReportInfo::ListenerError;

/// A telemetry adapter that threw on a commit's event, which must not fail the durable commit.
const TELEMETRY: ReportInfo = ReportInfo::HostError {
    callback: HostCallback::Telemetry,
    task: None,
};

/// The options of [`create_session`] and [`SessionImpl::new`].
#[derive(Clone, Default)]
pub struct SessionOptions {
    /// The wall clock for task times; default `Date.now`.
    pub now: Option<SessionClock>,
    /// Document retention in milliseconds, read at each use; `None` for the default.
    pub document_retention_ms: Option<SessionSetting>,
    /// Arms the timers that evict idle documents; default `setTimeout` (see `HarnessOptions.setTimer`).
    pub set_timer: Option<SetTimer>,
    /// Refuse every commit with writes (`HarnessOptions.readOnly`).
    pub read_only: bool,
    /// Default `withinMs` of a deferred commit (`CommitPersistence`), read at each use; `None` for 1,000.
    pub persist_within_ms: Option<SessionSetting>,
}

/// The wall clock a host gives a Session: epoch milliseconds, or the error it throws.
pub type SessionClock = Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync>;

/// A number of milliseconds a host gives a Session, read at each use: `None` for the default, or the error it throws.
pub type SessionSetting = Arc<dyn Fn() -> Result<Option<f64>, AbortReason> + Send + Sync>;

/// The options of `createSession()`.
#[derive(Clone, Default)]
pub struct CreateSessionOptions {
    pub now: Option<SessionClock>,
    pub document_retention_ms: Option<f64>,
    pub set_timer: Option<SetTimer>,
    /// Default `withinMs` of a deferred commit (`CommitPersistence`); default 1,000.
    pub persist_within_ms: Option<f64>,
}

/// Open a Session kernel over one storage backend. `now` is the wall clock for task times; default `Date.now`.
/// `set_timer` arms the timers that evict idle documents; default `setTimeout` (see `HarnessOptions.setTimer`). The
/// first error a Storage method throws fails the Session (`SessionFailed`); see `SessionImpl`.
pub fn create_session(
    storage: Arc<dyn Storage>,
    options: Option<CreateSessionOptions>,
) -> Arc<SessionImpl> {
    let options = options.unwrap_or_default();
    let retention = options.document_retention_ms;
    let within = options.persist_within_ms;
    SessionImpl::new(
        storage,
        SessionOptions {
            now: options.now,
            document_retention_ms: retention
                .map(|retention| Arc::new(move || Ok(Some(retention))) as SessionSetting),
            set_timer: options.set_timer,
            read_only: false,
            persist_within_ms: Some(Arc::new(move || Ok(within))),
        },
    )
}

/// Default document retention: ten minutes, as for kept contexts. The bits of an `f64`.
static DEFAULT_RETENTION: AtomicU64 = AtomicU64::new(0x4122_4F80_0000_0000);

/// Internal, for tests: the retention of every Session that keeps the default, as a suite run with eviction at once.
pub fn set_default_document_retention(ms: f64) {
    DEFAULT_RETENTION.store(ms.to_bits(), Ordering::SeqCst);
}

/// A retention as given, when it is a number of milliseconds, `0` or more (`Infinity` keeps documents); otherwise the
/// default.
pub fn document_retention(ms: Option<f64>) -> f64 {
    match ms {
        Some(ms) if ms >= 0.0 => ms,
        _ => f64::from_bits(DEFAULT_RETENTION.load(Ordering::SeqCst)),
    }
}

/// Default `withinMs` of a deferred commit, `settings.progress.persistWithinMs`.
const DEFAULT_PERSIST_WITHIN_MS: f64 = 1_000.0;

/// A deferred commit's default window as given, when it is a number of milliseconds, `0` or more (`Infinity` waits
/// for a reading or writing commit or close); otherwise the default.
pub fn persist_within(ms: Option<f64>) -> f64 {
    match ms {
        Some(ms) if ms >= 0.0 => ms,
        _ => DEFAULT_PERSIST_WITHIN_MS,
    }
}

/// `Date.now()`.
fn date_now() -> f64 {
    pi_js::globals::date_now()
}

/// The members upstream's subclasses override: the Harness implements them. Each default does what the base class
/// does.
#[async_trait]
pub trait SessionHooks: Send + Sync {
    /// Internal: the Session's failure, and errors of listeners, which never fail what ran them. A plain Session drops
    /// them.
    fn report(&self, _error: AbortReason, _info: ReportInfo, _context: Option<&Context>) {}

    /// Runs inside every transaction that creates or forks a conversation, after the conversation record is staged. A
    /// plain Session stages nothing; a Harness stages its built-in documents.
    async fn conversation_created(
        &self,
        _tx: &Transaction,
        _record: &ConversationRecord,
    ) -> Result<(), AbortReason> {
        Ok(())
    }

    /// Keys a commit writes besides its records' (`Transaction::write_keys()`), at its admission, on the line: a
    /// Harness adds the ownership memberships its task changes write. A plain Session adds none.
    async fn membership_keys(&self, _tx: &Transaction) -> Result<Vec<String>, AbortReason> {
        Ok(Vec::new())
    }

    /// Runs after close seals admission and before the line closes Storage; must not fail.
    async fn before_close(&self) {}
}

/// The internal commit callback (`commitWith()`), over the concrete transaction.
pub type CommitWithFn<'a, T> =
    Box<dyn for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'a>;

/// A conversation document's current incarnation and value (`conversationDocumentOnLine()`).
#[derive(Debug, Clone)]
pub struct LineDocument {
    pub record: DocumentRecord,
    pub version: u32,
    pub value: JsonObject,
}

/// How many documents the cache holds and more, for tests (`documentCacheSizes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocumentCacheSizes {
    pub cached: usize,
    pub idle: usize,
    pub attached: usize,
    pub sweeps: usize,
    pub held: usize,
    pub task_documents: usize,
    pub tails: usize,
}

/// Jobs, keys and reads in flight, for tests that bound memory (`lineSizes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LineSizes {
    pub outstanding: usize,
    pub unpublished: usize,
    pub reads: usize,
}

/// The Session's mutable state. Never locked across an await or a call out of the Session.
struct State {
    /// The current documents of each live task this Session created, so the commit that ends a task retires them
    /// without a scan. An entry starts with its task's creation and goes when the task is terminal: bounded by live
    /// tasks.
    task_documents: HashMap<TaskId, IndexMap<DocumentId, DocumentRecord>>,
    documents: HashMap<String, Arc<LoadedDocument>>,
    /// Cached documents with no observer attached, by address, oldest use first, with the time of that use.
    idle_documents: JsMap<String, f64>,
    /// Observers attached per document incarnation (record ID); a cached incarnation with any is never evicted.
    attached_documents: HashMap<DocumentId, usize>,
    /// Documents with held changes, by incarnation (record ID); each is pinned in the cache until they are stored.
    holds: JsMap<DocumentId, Arc<Hold>>,
    hold_timer: Option<Arc<HoldTimer>>,
    /// The pending eviction: a timer for the oldest idle document, or a line job when the retention is 0.
    document_sweep: Option<Arc<DocumentSweep>>,
    sweep_jobs: usize,
    /// Set once the host declined a background timer: then none is kept, and the end of each commit evicts what
    /// expired.
    document_timers_unavailable: bool,
    /// Host commit observers (`observeCommits()`), each behind `guardObserver()`.
    commit_listeners: JsMap<u64, Arc<GuardedObserver<CommitPublication>>>,
    /// The Session's own listeners, such as its scheduler's: they keep memory in step with storage, so a throw fails
    /// it.
    internal_listeners: JsMap<u64, InternalListener>,
    close_listeners: JsMap<u64, Arc<CloseListener>>,
    next_listener: u64,
    /// The end of the last line job: the line runs one job at a time.
    tail: LineTail,
    /// Line index of the next job; outcomes are delivered in this order.
    next_index: usize,
    /// The job on the line, while one runs: its index, and whether it waited at a gate.
    current: Option<Arc<Job>>,
    /// Upstream's `#fence`: settles once the newest job `enqueue()` registered, and every one before it, has its
    /// outcome.
    fence: Signal,
    last_delivered: i64,
    /// Jobs that started on the line and have no outcome delivered yet (`MAX_OUTSTANDING`).
    outstanding: usize,
    room: Option<(oneshot::Sender<()>, Signal)>,
    /// The line index whose outcome the failure is: every later job's outcome is `SessionFailed`, except
    /// `own_outcomes`.
    fail_at: Option<i64>,
    /// Later jobs whose outcome is their own error all the same: the other parts of a storage call that rejected.
    own_outcomes: HashSet<usize>,
    closing: Option<Shared<BoxFuture<'static, Result<(), AbortReason>>>>,
    failure: Option<AbortReason>,
    /// Rejects `failed` the moment the Session fails.
    failed: Option<oneshot::Sender<AbortReason>>,
    /// Settles `closed`.
    closed: Option<oneshot::Sender<SessionEnd>>,
}

/// Session kernel: one mutation line, the loaded document tracker cache, and committed publication.
///
/// The cache is bounded by use: a document with no watch attached leaves it once it was not read or written for the
/// retention period, and the next access loads it from Storage. Eviction runs as a job on the mutation line, so no
/// transaction ever holds a tracker that leaves.
///
/// Only committed state is observable. A deferred commit (`CommitPersistence`) is committed in memory first: it is
/// adopted and shown to the Session's own observers, and its changes wait, folded per document and pinned in the
/// cache, for the first commit that reads or writes the document, the document's deadline, a drop of its tracker, or
/// close, which store them.
///
/// Group commit: the line runs one job at a time, a commit's callback and settlement; a commit with writes then joins
/// the writer's pending batch (logical admission, `Writer`) and the line goes on. The writer stores every commit
/// admitted while no call is in flight in one `commit()` call, off the line, and publishes them one by one, in line
/// order, a macrotask apart: the read caches, adoption, telemetry events, the Session's own observers, and one task
/// later `observeCommits()` observers, before every wait the commit resolves and every abort it queues. Host
/// listeners and watch listeners have no order. A deferred commit is published when the commits before it are. A
/// job's every read touches its key (`touch()`); while an unpublished commit writes that key, the job waits for its
/// publication, so no job observes state that is not stored. Outcomes are delivered in line order (`enqueue()`).
///
/// Storage failures are final. Every Storage call goes through one guard: the first error a Storage method throws,
/// other than for a cancelled caller, fails the Session, as does a commit it cannot adopt. That call gets the error;
/// every later call and every Storage call still underway gets `SessionFailed`; close listeners run at once with the
/// error, and the Session then closes itself, Storage included, and `closed` settles. Nothing retries: transient
/// errors are the Storage's to retry. Reopening recovers from what was committed.
pub struct SessionImpl {
    weak: Weak<SessionImpl>,
    storage: Arc<GuardedStorage>,
    /// Newest entry and head marker per conversation; none for a read-only Session, whose Storage another process
    /// writes.
    tails: Option<Arc<ConversationTails>>,
    clock: SessionClock,
    document_retention_ms: SessionSetting,
    persist_within_ms: SessionSetting,
    /// Refuse every commit with writes (`HarnessOptions.readOnly`).
    read_only: bool,
    timers: Timers,
    host: Arc<dyn TransactionHost>,
    /// The record cache under the guard, which the writer applies each batch to at its publication.
    cached: Option<Arc<CachedStorage>>,
    writer: Writer,
    /// The Storage jobs on the line read through: each read waits while its key has an unpublished writer.
    gated: Arc<GatedStorage>,
    hooks: OnceLock<Weak<dyn SessionHooks>>,
    failed: Shared<BoxFuture<'static, AbortReason>>,
    closed: Shared<BoxFuture<'static, SessionEnd>>,
    state: Mutex<State>,
    /// Test hook: sees every key `touch()` gets before it looks for a writer. Upstream tests replace `touch` on the
    /// instance instead.
    #[cfg(feature = "test-hooks")]
    touch_hook: Mutex<Option<TouchHook>>,
    /// The thread the Session's core runs on (`core_thread`); last, so it stops after the rest is dropped.
    core: Core,
}

/// What `SessionImpl::set_touch_hook()` installs.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub type TouchHook = Arc<dyn Fn(&str) + Send + Sync>;

impl SessionImpl {
    pub fn new(storage: Arc<dyn Storage>, options: SessionOptions) -> Arc<Self> {
        let (failed_sender, failed) = oneshot::channel::<AbortReason>();
        // Waits race it; none has to. It never resolves otherwise.
        let failed = failed
            .then(|result| match result {
                Ok(error) => futures::future::ready(error).boxed(),
                Err(_) => futures::future::pending().boxed(),
            })
            .boxed()
            .shared();
        let (closed_sender, closed) = oneshot::channel::<SessionEnd>();
        let closed = closed
            .then(|result| match result {
                Ok(end) => futures::future::ready(end).boxed(),
                Err(_) => futures::future::pending().boxed(),
            })
            .boxed()
            .shared();
        let read_only = options.read_only;
        let now = options.now.unwrap_or_else(|| Arc::new(|| Ok(date_now())));
        let core = Core::start();
        Arc::new_cyclic(|weak: &Weak<SessionImpl>| {
            // A read-only Session shows a Storage another process writes, so nothing it reads stays current.
            let cached = (!read_only).then(|| Arc::new(CachedStorage::new(storage.clone())));
            let guarded_inner: Arc<dyn Storage> = match &cached {
                Some(cached) => cached.clone(),
                None => storage.clone(),
            };
            let guarded = Arc::new(GuardedStorage::new(guarded_inner, weak.clone()));
            let touch_weak = weak.clone();
            let gated = Arc::new(GatedStorage::new(
                guarded.clone(),
                Arc::new(move |key: &str| {
                    touch_weak.upgrade().and_then(|session| session.touch(key))
                }),
            ));
            let tails = (!read_only).then(|| Arc::new(ConversationTails::new()));
            let writer = Writer::new(Arc::new(SessionWriterHost {
                session: weak.clone(),
                storage: guarded.clone(),
                cached: cached.clone(),
                tails: tails.clone(),
            }));
            let report_weak = weak.clone();
            let timers = host_timers(
                options.set_timer,
                Arc::new(move |error| {
                    if let Some(session) = report_weak.upgrade() {
                        session.report(
                            error,
                            ReportInfo::HostError {
                                callback: HostCallback::SetTimer,
                                task: None,
                            },
                            None,
                        );
                    }
                }),
            );
            let host: Arc<dyn TransactionHost> = Arc::new(SessionTransactionHost {
                session: weak.clone(),
                gated: gated.clone(),
                now: now.clone(),
            });
            SessionImpl {
                weak: weak.clone(),
                storage: guarded,
                tails,
                clock: now,
                document_retention_ms: options
                    .document_retention_ms
                    .unwrap_or_else(|| Arc::new(|| Ok(None))),
                persist_within_ms: options
                    .persist_within_ms
                    .unwrap_or_else(|| Arc::new(|| Ok(None))),
                read_only,
                timers,
                host,
                cached,
                writer,
                gated,
                hooks: OnceLock::new(),
                failed,
                closed,
                #[cfg(feature = "test-hooks")]
                touch_hook: Mutex::new(None),
                state: Mutex::new(State {
                    task_documents: HashMap::new(),
                    documents: HashMap::new(),
                    idle_documents: JsMap::new(),
                    attached_documents: HashMap::new(),
                    holds: JsMap::new(),
                    hold_timer: None,
                    document_sweep: None,
                    sweep_jobs: 0,
                    document_timers_unavailable: false,
                    commit_listeners: JsMap::new(),
                    internal_listeners: JsMap::new(),
                    close_listeners: JsMap::new(),
                    next_listener: 0,
                    tail: LineTail::settled(),
                    next_index: 0,
                    current: None,
                    fence: futures::future::ready(()).boxed().shared(),
                    last_delivered: -1,
                    outstanding: 0,
                    room: None,
                    fail_at: None,
                    own_outcomes: HashSet::new(),
                    closing: None,
                    failure: None,
                    failed: Some(failed_sender),
                    closed: Some(closed_sender),
                }),
                core,
            }
        })
    }

    /// The core thread the Session and its Harness run on.
    pub fn core(&self) -> &CoreHandle {
        self.core.handle()
    }

    /// Rust only: run host code on the Session's core. `work` is called on the core and the future it returns runs as
    /// a task of the core, so its calls into the Session run at once and its continuations are tasks of the core: it
    /// gets upstream's full order (PORTING.md, "Ordering guarantees"), as code on the Session's event loop does,
    /// whatever runtime the caller uses. A caller off the core is only resumed before the core's next step, so a host
    /// on any runtime drives the Session through it where a continuation must run before the core's next step; only the
    /// caller's own continuation after it awaited the result runs off the core ([`CoreHandle::run`]).
    pub fn run_on_core<R, F, Fut>(&self, work: F) -> BoxFuture<'static, R>
    where
        R: Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
    {
        self.core().run(work)
    }

    /// Set the members a subclass overrides (`SessionHooks`); once.
    pub fn set_hooks(&self, hooks: Weak<dyn SessionHooks>) {
        let _ = self.hooks.set(hooks);
    }

    fn hooks(&self) -> Option<Arc<dyn SessionHooks>> {
        self.hooks.get().and_then(Weak::upgrade)
    }

    pub(crate) fn arc(&self) -> Arc<Self> {
        self.weak
            .upgrade()
            .expect("a Session method runs while the Session is alive")
    }

    /// A pending reference to the Session and its owner (`KeepAlive`).
    pub fn keep_alive(&self) -> KeepAlive {
        KeepAlive {
            session: self.arc(),
            owner: self.hooks(),
        }
    }

    /// Cache bookkeeping must never change the outcome of the operation it follows: a clock or a retention setting
    /// that throws counts as now, and as the default.
    fn clock(&self) -> f64 {
        (self.clock)().unwrap_or_else(|_| date_now())
    }

    fn retention(&self) -> f64 {
        document_retention((self.document_retention_ms)().unwrap_or(None))
    }

    fn persist_within_ms(&self) -> f64 {
        persist_within((self.persist_within_ms)().unwrap_or(None))
    }

    /// Settles once the Session has closed, Storage included.
    pub fn closed_future(&self) -> BoxFuture<'static, SessionEnd> {
        self.closed.clone().boxed()
    }

    /// Internal: the error that failed the Session, if one did.
    pub fn failure(&self) -> Option<AbortReason> {
        self.state.lock().failure.clone()
    }

    /// Internal: settles with `SessionFailed` the moment the Session fails, before work underway has ended; never
    /// settles otherwise.
    pub fn failed(&self) -> BoxFuture<'static, AbortReason> {
        self.failed.clone().boxed()
    }

    /// The Storage behind the failure guard; every component reads and writes through it.
    pub fn storage(&self) -> Arc<dyn Storage> {
        self.storage.clone()
    }

    /// Internal, on the Session line: the newest entry ID visible from `conversation_id`. Known from the Session's
    /// own commits when it owns its Storage, so it costs no Storage read after the first.
    pub async fn latest_entry_id(
        &self,
        conversation_id: ConversationId,
        context: &Context,
    ) -> Result<Option<EntryId>, AbortReason> {
        if let Some(gate) = self.touch_entries(conversation_id) {
            gate.await?;
        }
        let storage = self.storage.clone();
        let read = || async move {
            Ok(storage
                .scan_entries(&EntryQuery::new(conversation_id), 1, None, context)
                .await?
                .items
                .first()
                .map(|entry| entry.id))
        };
        match &self.tails {
            None => read().await,
            Some(tails) => tails.latest(conversation_id, read).await,
        }
    }

    /// Internal: the newest entry ID of `conversation_id` as known from the Session's commits right now, without
    /// reading: `Some(None)` for none, `None` when not known (and always for a read-only Session).
    pub fn known_latest_entry_id(
        &self,
        conversation_id: ConversationId,
    ) -> Option<Option<EntryId>> {
        self.tails.as_ref()?.peek(conversation_id)
    }

    /// Internal, on the Session line: the newest visible head marker of `conversation_id` at or before
    /// `at_or_before`, any when `None`; known from the Session's own commits as `latest_entry_id()` is.
    pub async fn latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before: Option<EntryId>,
        context: &Context,
    ) -> Result<Option<Arc<HeadMarker>>, AbortReason> {
        if let Some(gate) = self.touch_entries(conversation_id) {
            gate.await?;
        }
        let storage = self.storage.clone();
        let read = || async move {
            storage
                .find_latest_head_marker(conversation_id, at_or_before, context)
                .await
        };
        match &self.tails {
            None => Ok(read().await?.map(Arc::new)),
            Some(tails) => tails.marker(conversation_id, at_or_before, read).await,
        }
    }

    /// On the line: wait for what an unpublished commit wrote of a conversation's entries, its appends and its
    /// creation, as reading them from Storage fails for a conversation not stored yet.
    fn touch_entries(&self, conversation_id: ConversationId) -> Option<TouchGate> {
        let created = self.touch(&conversation_key(conversation_id));
        let appended = self.touch(&append_key(conversation_id));
        match (created, appended) {
            (None, appended) => appended,
            (created, None) => created,
            (Some(created), Some(appended)) => Some(
                futures::future::try_join(created, appended)
                    .map(|result| result.map(|_| ()))
                    .boxed(),
            ),
        }
    }

    /// Internal, on the line: wait, while `key` has an unpublished writer (for `ALL_KEYS`, while anything is
    /// unpublished), until it is published, then check that the Session is healthy; `None` when there is nothing to
    /// wait for. A job's every read touches its key first, so it never observes state an earlier job admitted and
    /// the writer has not published.
    pub fn touch(&self, key: &str) -> Option<TouchGate> {
        #[cfg(feature = "test-hooks")]
        {
            let hook = self.touch_hook.lock().clone();
            if let Some(hook) = hook {
                hook(key);
            }
        }
        let gate = if key == ALL_KEYS {
            self.writer.drained()
        } else {
            self.writer.gate(key)
        };
        if crate::session::core_thread::trace_on() {
            let job = self.state.lock().current.as_ref().map(|job| job.index);
            crate::core_trace!("touch {key} job={job:?} gate={}", gate.is_some());
        }
        let gate = gate?;
        if let Some(current) = &self.state.lock().current {
            current.hit.store(true, Ordering::SeqCst);
        }
        let session = self.weak.clone();
        Some(
            async move {
                gate.await;
                match session.upgrade() {
                    Some(session) => session.assert_healthy(),
                    None => Ok(()),
                }
            }
            .boxed(),
        )
    }

    /// For tests: call `hook` with every key `touch()` gets, before it looks for a writer, as upstream tests do by
    /// replacing `touch` on the instance; `None` removes it.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn set_touch_hook(&self, hook: Option<TouchHook>) {
        *self.touch_hook.lock() = hook;
    }

    /// Internal: fail the Session with `error`, the first wins, and report it once. Admission ends, and close
    /// listeners run now; they read the error from `failure`. The Storage guard calls this; the Harness also calls it
    /// for a throw in its scheduler's own commits. `at` is the line index of the job whose outcome the failure is, by
    /// default the job on the line: later jobs' outcomes become `SessionFailed`.
    pub fn fail(
        &self,
        error: AbortReason,
        context: Option<&Context>,
        at: Option<usize>,
        own: Option<&[usize]>,
    ) {
        if !self.core().on_core() {
            let this = self.arc();
            let context = context.cloned();
            let own = own.map(<[usize]>::to_vec);
            return self
                .core()
                .call_sync(move || this.fail(error, context.as_ref(), at, own.as_deref()));
        }
        let failed = {
            let mut state = self.state.lock();
            if state.failure.is_some() {
                return;
            }
            state.failure = Some(error.clone());
            // The job that caused it keeps its own outcome; without one, every outcome not delivered yet is
            // `SessionFailed`.
            state.fail_at = Some(match at {
                Some(at) => at as i64,
                None => state
                    .current
                    .as_ref()
                    .map_or(state.last_delivered, |job| job.index as i64),
            });
            if let Some(own) = own {
                state.own_outcomes.extend(own.iter().copied());
            }
            state.failed.take()
        };
        if let Some(failed) = failed {
            let _ = failed.send(session_failed(error.clone()));
        }
        // Seal first, so a report handler that calls back finds the Session failed. Closing runs the close listeners
        // synchronously; a failing backend close is the caller's to see, and here nobody waits.
        drop(self.begin_close(&BACKGROUND_CONTEXT));
        self.report(error, ReportInfo::StorageFailed, context);
    }

    /// Internal commit exposing the concrete transaction and its internal operations, such as the reserved-ID root
    /// bootstrap and task replacement. `scope` sets the default `tx.createTask()` conversation and the task
    /// attributed to appended entries. Registered on the line when called.
    pub fn commit_with<T: Send + 'static>(
        &self,
        change: CommitWithFn<'static, T>,
        context: &Context,
        scope: Option<TransactionScope>,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<T, AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [context] => this.commit_with(change, &context, scope, options));
        let within_ms = match self
            .assert_usable()
            .and_then(|()| self.deferral(options.and_then(|options| options.persistence)))
        {
            Ok(within_ms) => within_ms,
            Err(error) => return futures::future::ready(Err(error)).boxed(),
        };
        let session = self.arc();
        let context = context.clone();
        self.enqueue(
            move |index| {
                session
                    .run_commit(change, context, scope, within_ms, index)
                    .boxed()
            },
            false,
        )
    }

    /// Internal: `commit_with()` for a commit of the scheduler's own whose outcome goes only to scheduler code. When
    /// it writes nothing and waited at no gate, it is equivalent to having run before every unpublished commit, so its
    /// outcome is delivered at once, ahead of theirs. One that writes is never exempt: its outcome waits for its own
    /// publication and every earlier outcome, so no invocation starts on a reservation that is not durable.
    pub fn commit_internal<T: Send + 'static>(
        &self,
        change: CommitWithFn<'static, T>,
        context: &Context,
    ) -> BoxFuture<'static, Result<T, AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [context] => this.commit_internal(change, &context));
        if let Err(error) = self.assert_usable() {
            return futures::future::ready(Err(error)).boxed();
        }
        let session = self.arc();
        let context = context.clone();
        self.enqueue(
            move |index| {
                session
                    .run_commit(change, context, None, None, index)
                    .boxed()
            },
            true,
        )
    }

    /// Internal, on the line: call `end` once the outcome of the job on the line settles, its commit published or
    /// never to be; at once off the line.
    pub fn on_job_end(&self, end: Box<dyn FnOnce() + Send>) {
        let job = self.state.lock().current.clone();
        let Some(job) = job else {
            end();
            return;
        };
        job.ends.lock().get_or_insert_with(Vec::new).push(end);
    }

    /// Internal: the Storage jobs on the line read through (`touch()`); off the line, use the plain one.
    pub fn line_storage(&self) -> Arc<dyn Storage> {
        self.gated.clone()
    }

    /// How long a commit may stay in memory before it is stored; `None` when it is immediate.
    fn deferral(&self, persistence: Option<CommitPersistence>) -> Result<Option<f64>, AbortReason> {
        let Some(CommitPersistence::Deferred { within_ms }) = persistence else {
            return Ok(None);
        };
        let Some(ms) = within_ms else {
            return Ok(Some(self.persist_within_ms()));
        };
        // Public options: checked here, as the types cannot.
        if ms.is_nan() || ms < 0.0 {
            return Err(type_error(
                "CommitPersistence.withinMs must be a number of milliseconds, 0 or more",
            ));
        }
        Ok(Some(ms))
    }

    /// Internal: the transaction of one of this Session's commits that `tx` is, if it is one.
    pub fn owns_transaction<'t>(&self, tx: &'t dyn Tx) -> Option<&'t Transaction> {
        let tx = tx.as_any().downcast_ref::<Transaction>()?;
        tx.owned_by(&self.host).then_some(tx)
    }

    /// Internal: run a read-only job on the mutation line so multi-read derivations observe one committed state. It
    /// reads through `storage`, whose reads wait for the publication of what the line admitted before; its outcome
    /// comes after theirs.
    pub fn read_on_line<T: Send + 'static>(
        &self,
        job: impl FnOnce(Arc<dyn Storage>) -> BoxFuture<'static, Result<T, AbortReason>>
        + Send
        + 'static,
    ) -> BoxFuture<'static, Result<T, AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [] => this.read_on_line(job));
        if let Err(error) = self.assert_usable() {
            return futures::future::ready(Err(error)).boxed();
        }
        let session = self.arc();
        self.enqueue(
            move |_| {
                async move {
                    session.assert_healthy()?;
                    let storage: Arc<dyn Storage> = session.gated.clone();
                    // `{ value: await job(this.#gated) }`.
                    Ok(Ran::value(
                        crate::session::core_thread::returned(job(storage)).await?,
                    ))
                }
                .boxed()
            },
            false,
        )
    }

    /// Internal: a conversation document's current incarnation and value, for a job already running on the line
    /// (see `read_on_line()`). Absent documents are `None`.
    pub async fn conversation_document_on_line(
        &self,
        token: &AnyDocToken,
        conversation_id: ConversationId,
        context: &Context,
    ) -> Result<Option<LineDocument>, AbortReason> {
        let definition = &token.definition;
        let resolved = resolve_address(definition, &DocArgs::owned(conversation_id))
            .map_err(AbortReason::error)?;
        let Some(loaded) = self
            .load_document(definition, &resolved.id, &resolved.address, context)
            .await?
        else {
            return Ok(None);
        };
        check_record_scope(definition, &loaded.record).map_err(AbortReason::error)?;
        check_record_version(definition, &loaded.record, loaded.stored_version())
            .map_err(document_error)?;
        Ok(Some(LineDocument {
            record: loaded.record.clone(),
            version: loaded.value_version,
            value: loaded.tracker.value(),
        }))
    }

    /// `Session.snapshot()`: a cached document is read at the call; otherwise the load takes its place on the line
    /// at the call. Either way the read sees the state as of the call, whenever the future is polled.
    fn snapshot_impl(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        /// The document `loaded` and its value as read; the tracker goes on to later commits.
        type Read = Option<(Arc<LoadedDocument>, JsonObject)>;
        fn read(loaded: Option<Arc<LoadedDocument>>) -> Read {
            loaded.map(|loaded| {
                let value = loaded.tracker.value();
                (loaded, value)
            })
        }
        fn value_of(
            definition: &AnyDocDefinition,
            read: Read,
        ) -> Result<Option<JsonObject>, AbortReason> {
            let Some((loaded, value)) = read else {
                return Ok(None);
            };
            check_record_scope(definition, &loaded.record).map_err(AbortReason::error)?;
            check_record_version(definition, &loaded.record, loaded.stored_version())
                .map_err(document_error)?;
            Ok(Some(value))
        }
        if let Err(error) = self.assert_usable() {
            return futures::future::ready(Err(error)).boxed();
        }
        let definition = token.definition.clone();
        let resolved = match resolve_address(&definition, &args).map_err(AbortReason::error) {
            Ok(resolved) => resolved,
            Err(error) => return futures::future::ready(Err(error)).boxed(),
        };
        let cached = self.state.lock().documents.get(&resolved.id).cloned();
        if let Some(cached) = cached.filter(|cached| cached.value_version == definition.version) {
            self.touch_document(&resolved.id);
            return futures::future::ready(value_of(&definition, read(Some(cached)))).boxed();
        }
        let session = self.arc();
        let job_definition = definition.clone();
        let context = context.clone();
        let loading = self.enqueue(
            move |_| {
                async move {
                    session.assert_healthy()?;
                    let loaded = session
                        .load_document(&job_definition, &resolved.id, &resolved.address, &context)
                        .await?;
                    // Read on the line: a later commit changes the tracker before this future may be polled.
                    Ok(Ran::value(read(loaded)))
                }
                .boxed()
            },
            false,
        );
        async move { value_of(&definition, loading.await?) }.boxed()
    }

    /// `Session.watchDoc()`: the attachment takes its place on the line at the call.
    fn watch_doc_impl(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
        if let Err(error) = self.assert_usable() {
            return futures::future::ready(Err(error)).boxed();
        }
        let definition = token.definition.clone();
        let resolved = match resolve_address(&definition, &args).map_err(AbortReason::error) {
            Ok(resolved) => resolved,
            Err(error) => return futures::future::ready(Err(error)).boxed(),
        };
        let signal = context.abort_signal().cloned();
        let attached = self.attach_document(
            definition.clone(),
            resolved,
            context,
            move |session, loaded| {
                let spawn = session.core().watch_spawn();
                let watch = session.observe_document(
                    &definition,
                    &loaded,
                    |value, detach, report| create_watch(value, detach, report, spawn),
                    end_watch,
                )?;
                if let Some(signal) = &signal {
                    let _ = watch.observe_abort(signal);
                }
                Ok(watch)
            },
            |watch: &Arc<Watch<JsonObject>>| abort_watch(watch),
        );
        async move { Ok(attached.await?.map(|watch| watch as DocumentWatch)) }.boxed()
    }

    /// `Session.observeDoc()`: the attachment takes its place on the line at the call.
    fn observe_doc_impl(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        observer: Arc<dyn Observer<JsonObject>>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Observation<JsonObject>>, AbortReason>> {
        if let Err(error) = self.assert_usable() {
            return futures::future::ready(Err(error)).boxed();
        }
        let definition = token.definition.clone();
        let resolved = match resolve_address(&definition, &args).map_err(AbortReason::error) {
            Ok(resolved) => resolved,
            Err(error) => return futures::future::ready(Err(error)).boxed(),
        };
        self.attach_document(
            definition.clone(),
            resolved,
            context,
            move |session, loaded| {
                let adapter: Arc<dyn SyncObserver<WatchCall<JsonObject>>> =
                    Arc::new(DocumentObserverAdapter(observer));
                // `(error) => this.report(error)`, holding the Session weakly (`guard_report`) where the strong
                // `report` a watch keeps would: the detach holds it while the observer is attached.
                let report = session.guard_report(false);
                let guarded = session.observe_document(
                    &definition,
                    &loaded,
                    move |_value, detach, _report| {
                        Arc::new(guard_observer(adapter, Box::new(move || detach()), report))
                    },
                    end_guarded,
                )?;
                Ok(observation(loaded.tracker.value(), guarded))
            },
            detach_observation,
        )
    }

    /// `Session.snapshotAsOf()`: the read takes its place on the line at the call.
    fn snapshot_as_of_impl(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        let checked = (|| {
            self.assert_usable()?;
            let resolved = resolve_address(&token.definition, &args).map_err(AbortReason::error)?;
            let DocumentScope::Conversation { conversation_id } = resolved.address.scope else {
                return Err(type_error(
                    "Session.snapshotAsOf() requires a conversation document",
                ));
            };
            if at.0 > MAX_SAFE_INTEGER {
                return Err(type_error("Session.snapshotAsOf() requires an entry ID"));
            }
            Ok((resolved, conversation_id))
        })();
        let (resolved, conversation_id) = match checked {
            Ok(checked) => checked,
            Err(error) => return futures::future::ready(Err(error)).boxed(),
        };
        let definition = token.definition.clone();
        let session = self.arc();
        let context = context.clone();
        self.enqueue(
            move |_| {
                async move {
                    session.assert_healthy()?;
                    let Some(stored_entry) = session
                        .gated
                        .entry_in(conversation_id, at, &context)
                        .await?
                    else {
                        return Err(error(format!(
                            "Entry {at} is not visible from conversation {conversation_id}"
                        )));
                    };
                    let address = DocumentAddress {
                        scope: DocumentScope::Conversation {
                            conversation_id: stored_entry.entry.conversation_id,
                        },
                        ..resolved.address
                    };
                    let point = DocumentPoint::Seq(stored_entry.commit_seq);
                    let Some(record) = session
                        .gated
                        .find_document(&address, point, &context)
                        .await?
                    else {
                        return Ok(Ran::value(None));
                    };
                    let Some(stored) = session.gated.document(record.id, point, &context).await?
                    else {
                        return Err(error(format!(
                            "Historical document {} ({}) cannot be read",
                            record.id, record.kind
                        )));
                    };
                    let value =
                        materialize_document(&definition, &stored).map_err(document_error)?;
                    Ok(Ran::value(Some(value)))
                }
                .boxed()
            },
            false,
        )
    }

    /// Seal admission, then stop observers; admitted work settles before Storage closes. The close itself, which
    /// runs whether or not anyone waits for it.
    fn begin_close(
        &self,
        context: &Context,
    ) -> Shared<BoxFuture<'static, Result<(), AbortReason>>> {
        let closing = {
            let mut state = self.state.lock();
            if let Some(closing) = &state.closing {
                return closing.clone();
            }
            let session = self.arc();
            let cleanup = without_abort_signal(context);
            let closing = async move {
                if let Some(hooks) = session.hooks() {
                    hooks.before_close().await;
                }
                let job = session.clone();
                let result = session
                    .maintain(move |_| job.close_on_line(cleanup).boxed())
                    .await;
                let end = match session.failure() {
                    None => SessionEnd::Closed,
                    Some(error) => SessionEnd::Failed { error },
                };
                if let Some(closed) = session.state.lock().closed.take() {
                    let _ = closed.send(end);
                }
                result
            }
            .boxed()
            .shared();
            state.closing = Some(closing.clone());
            closing
        };
        drop(self.core().spawn(closing.clone()));
        self.notify_close();
        closing
    }

    /// The close's job on the line.
    async fn close_on_line(self: Arc<Self>, cleanup: Context) -> Result<(), AbortReason> {
        self.drained().await;
        // Last, after the writes at close (`write_at_close()`), while the trackers are still here. A failed Session
        // writes nothing; a failing store fails it, and the backend still closes.
        let mut unstored: Option<AbortReason> = None;
        // Only with something to store: otherwise the backend's close begins in this very job.
        let store = {
            let state = self.state.lock();
            state.failure.is_none() && !state.holds.is_empty()
        };
        if store {
            let session = self.clone();
            if let Err(error) = self
                .store_holds(move || session.all_holds(), &cleanup)
                .await
            {
                unstored = Some(error);
            }
        }
        // The host dispatch of the last publication (`notify_hosts()`) is a task of its own, where upstream's is a
        // microtask that runs before this continuation: let it run before the observers end.
        tokio::task::yield_now().await;
        let (observers, end) = {
            let mut state = self.state.lock();
            let observers: Vec<_> = state.commit_listeners.drain(..).map(|(_, o)| o).collect();
            (observers, close_ends(state.failure.as_ref()).observer)
        };
        // After the last publication: the commits admitted before the seal have settled, held changes are stored.
        // Commit observers are synchronous observers, all of them.
        for observer in observers {
            observer.end(end.clone());
        }
        {
            let mut state = self.state.lock();
            state.internal_listeners.clear();
            state.documents.clear();
            state.idle_documents.clear();
            state.attached_documents.clear();
            state.holds.clear();
            state.task_documents.clear();
        }
        if let Err(error) = self.storage.close(&cleanup).await {
            // A Storage that cannot close is a failed one; an earlier failure stays the cause.
            let first = {
                let mut state = self.state.lock();
                if state.failure.is_none() {
                    state.failure = Some(error.clone());
                    true
                } else {
                    false
                }
            };
            if first {
                self.report(error.clone(), ReportInfo::StorageFailed, None);
            }
            return Err(error);
        }
        match unstored {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Run the close listeners once, each on its own: one that fails is reported, and the rest still run.
    fn notify_close(&self) {
        let (sweep, timer, listeners) = {
            let mut state = self.state.lock();
            let listeners: Vec<_> = state.close_listeners.drain(..).map(|(_, l)| l).collect();
            (
                state.document_sweep.take(),
                state.hold_timer.take(),
                listeners,
            )
        };
        if let Some(sweep) = sweep {
            sweep.disarm();
        }
        if let Some(timer) = timer {
            timer.disarm();
        }
        for listener in listeners {
            contained(|| listener(), |error| self.report(error, LISTENER, None));
        }
    }

    /// Internal: the Session's failure, and errors of listeners, which never fail what ran them; `info` defaults to a
    /// listener. A plain Session drops them.
    pub fn report(&self, error: AbortReason, info: ReportInfo, context: Option<&Context>) {
        if let Some(hooks) = self.hooks() {
            hooks.report(error, info, context);
        }
    }

    /// Rust only: the report of a guarded observer, a listener error, with the call's context when `with_context`
    /// (`Session.observeCommits()`) or without it (`(error) => this.report(error)`). Upstream's closes over the
    /// Session; this one holds it weakly, since the work an observer's `advance` returns holds the report on the
    /// Session's own core, where a strong reference would keep the Session and its core alive for as long as that
    /// work is pending. A report once the Session is gone is dropped. The guard's `detach` holds the Session while the
    /// observer is attached, as upstream's closures do.
    pub fn guard_report(&self, with_context: bool) -> GuardReport {
        let session = self.weak.clone();
        Arc::new(move |error, context: Option<&Context>| {
            if let Some(session) = session.upgrade() {
                session.report(error, LISTENER, context.filter(|_| with_context));
            }
        })
    }

    /// Runs inside every transaction that creates or forks a conversation, after the conversation record is staged.
    async fn conversation_created(
        &self,
        tx: &Transaction,
        record: &ConversationRecord,
    ) -> Result<(), AbortReason> {
        match self.hooks() {
            Some(hooks) => hooks.conversation_created(tx, record).await,
            None => Ok(()),
        }
    }

    /// Internal, for `before_close()`: on the line, after every commit admitted before the seal has settled, write
    /// what `writes()` returns then straight to Storage. Nothing is published, since the Session is closing; a failed
    /// Session writes nothing.
    pub fn write_at_close(
        &self,
        writes: impl FnOnce() -> Vec<StorageWrite> + Send + 'static,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [] => this.write_at_close(writes));
        let session = self.arc();
        self.maintain(move |index| {
            async move {
                session.drained().await;
                if session.failure().is_some() {
                    return Ok(());
                }
                let batch = writes();
                if batch.is_empty() {
                    return Ok(());
                }
                let context = BACKGROUND_CONTEXT.clone();
                session
                    .writer
                    .admit(PartSpec {
                        index,
                        writes: Some(batch),
                        keys: Vec::new(),
                        context,
                        publish: Box::new(|_| None),
                        discard: Box::new(|| {}),
                    })
                    .outcome
                    .await
            }
            .boxed()
        })
    }

    /// Keys a commit writes besides its records' (`Transaction::write_keys()`), at its admission, on the line.
    async fn membership_keys(&self, tx: &Transaction) -> Result<Vec<String>, AbortReason> {
        match self.hooks() {
            Some(hooks) => hooks.membership_keys(tx).await,
            None => Ok(Vec::new()),
        }
    }

    /// Attach a synchronous observer of every stored commit, with exactly what it stored (`CommitPublication`). Its
    /// `advance` runs one task after the commit's publication, which follows its storage call, in line order, before
    /// every wait the commit resolves and every abort it queues (in no order with watch listeners); it must not block
    /// or call Session operations. A throw is reported, detaches it, and ends it `listener_error`; `end` gets the
    /// Session's close after its last publication.
    pub fn try_observe_commits(
        &self,
        observer: Arc<dyn CommitObserver>,
    ) -> Result<CommitObservation, AbortReason> {
        crate::off_core_sync!(self.core(), this = self.arc(), [] => this.try_observe_commits(observer));
        self.assert_usable()?;
        let id = self.next_listener();
        // The detach closes over the Session, as upstream's does: an attached observation keeps its Session and its
        // owner alive. The guard drops it once it detaches or ends, which breaks the cycle through
        // `commit_listeners`. The report holds the Session weakly (`guard_report`).
        let session = self.keep_alive();
        let guarded = Arc::new(guard_observer(
            Arc::new(CommitObserverAdapter(observer)) as Arc<dyn SyncObserver<CommitPublication>>,
            Box::new(move || {
                let removed = session.state.lock().commit_listeners.shift_remove(&id);
                // Dropped once the lock is released.
                drop(removed);
            }),
            self.guard_report(true),
        ));
        self.state
            .lock()
            .commit_listeners
            .insert(id, guarded.clone());
        Ok(CommitObservation {
            detach: detach_here(Arc::new(move || guarded.detach())),
        })
    }

    fn next_listener(&self) -> u64 {
        let mut state = self.state.lock();
        state.next_listener += 1;
        state.next_listener
    }

    /// Internal: follow every commit as memory adopts it (`ObservedCommit`), for the Session's own components, whose
    /// state follows memory. A throw leaves that state behind, so it fails the Session instead of being reported.
    /// They run at the commit's publication, synchronously, so they call no Storage method, run no task code, and
    /// contain every host callback; the waits they resolve and the aborts they queue run after host observers.
    pub fn follow_commits(&self, listener: InternalListener) -> Result<Detach, AbortReason> {
        crate::off_core_sync!(self.core(), this = self.arc(), [] => this.follow_commits(listener));
        self.assert_usable()?;
        let id = self.next_listener();
        self.state.lock().internal_listeners.insert(id, listener);
        let session = self.weak.clone();
        Ok(detach_here(Arc::new(move || {
            if let Some(session) = session.upgrade() {
                session.state.lock().internal_listeners.shift_remove(&id);
            }
        })))
    }

    // early: needed by durable-harness-tests-lifecycle
    /// The number of internal commit followers (`followCommits`), for tests that check an acquisition cancelled on the
    /// line leaves none behind; upstream's test wraps `followCommits` to count them.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn commit_follower_count(&self) -> usize {
        self.state.lock().internal_listeners.len()
    }

    /// Register a listener called synchronously when close begins, also when a failure closes the Session (`failure`
    /// is then set). It must not block or call Session operations; a throw is reported.
    pub fn try_subscribe_close(&self, listener: Arc<CloseListener>) -> Result<Detach, AbortReason> {
        crate::off_core_sync!(self.core(), this = self.arc(), [] => this.try_subscribe_close(listener));
        self.assert_usable()?;
        let id = self.next_listener();
        self.state.lock().close_listeners.insert(id, listener);
        let session = self.weak.clone();
        Ok(detach_here(Arc::new(move || {
            if let Some(session) = session.upgrade() {
                session.state.lock().close_listeners.shift_remove(&id);
            }
        })))
    }

    /// Drop every loaded tracker on the mutation line, held changes stored first; later access cold-loads from
    /// Storage.
    pub fn unload_documents(&self) -> BoxFuture<'static, Result<(), AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [] => this.unload_documents());
        let session = self.arc();
        self.maintain(move |_| {
            async move {
                if session.failure().is_none() {
                    let holds = session.clone();
                    session
                        .store_holds(move || holds.all_holds(), &BACKGROUND_CONTEXT)
                        .await?;
                }
                let mut state = session.state.lock();
                state.documents.clear();
                state.idle_documents.clear();
                Ok(())
            }
            .boxed()
        })
    }

    /// Internal, for tests: how many documents the cache holds, how many are idle, how many incarnations are pinned,
    /// how many sweep jobs were queued on the line so far, how many documents have held changes, how many live tasks
    /// have their documents indexed, and how many conversations have their newest entry kept.
    pub fn document_cache_sizes(&self) -> DocumentCacheSizes {
        crate::off_core_sync!(self.core(), this = self.arc(), [] => this.document_cache_sizes());
        let state = self.state.lock();
        DocumentCacheSizes {
            cached: state.documents.len(),
            idle: state.idle_documents.len(),
            attached: state.attached_documents.len(),
            sweeps: state.sweep_jobs,
            held: state.holds.len(),
            task_documents: state.task_documents.len(),
            tails: self.tails.as_ref().map_or(0, |tails| tails.size()),
        }
    }

    /// Internal, for tests that bound memory: jobs whose outcome is not delivered yet, keys with an unpublished
    /// writer, and record reads in flight in the cache. All three are 0 once the line is idle.
    pub fn line_sizes(&self) -> LineSizes {
        crate::off_core_sync!(self.core(), this = self.arc(), [] => this.line_sizes());
        LineSizes {
            outstanding: self.state.lock().outstanding,
            unpublished: self.writer.unpublished(),
            reads: self
                .cached
                .as_ref()
                .map_or(0, |cached| cached.reads_in_flight()),
        }
    }

    /// Note a use of a cached document: an unattached one becomes the newest idle one, and an eviction is scheduled.
    fn touch_document(&self, address_id: &str) {
        let schedule = {
            let mut state = self.state.lock();
            let Some(cached) = state.documents.get(address_id) else {
                return;
            };
            if state.attached_documents.contains_key(&cached.record.id) {
                return;
            }
            let now = self.clock();
            let retention = self.retention();
            // A hot document moves to the back at most once per granule, a tenth of the retention up to 1 s: it may
            // then leave up to a granule early, which costs a reload, while a commit-heavy workload skips the
            // reordering.
            if let Some(since) = state.idle_documents.get(address_id)
                && now - since < f64::min(1_000.0, retention / 10.0)
            {
                return;
            }
            state.idle_documents.shift_remove(address_id);
            state.idle_documents.insert(address_id.to_owned(), now);
            // A pending sweep for the oldest document comes first unless the retention was shortened since; then it
            // moves up.
            state
                .document_sweep
                .as_ref()
                .is_none_or(|sweep| sweep.at > now + retention)
        };
        if schedule {
            self.schedule_document_sweep();
        }
    }

    fn drop_document(state: &mut State, address_id: &str) {
        state.documents.remove(address_id);
        state.idle_documents.shift_remove(address_id);
    }

    /// Schedule the eviction of the oldest idle document: on the line at once when the retention is 0, otherwise
    /// when it expires, by a background timer (`HarnessOptions.setTimer`), which never keeps the process alive. Where
    /// the host declines it, none is kept: the end of each commit evicts what expired.
    fn schedule_document_sweep(&self) {
        let (sweep, delay) = {
            let mut state = self.state.lock();
            if state.closing.is_some() {
                return;
            }
            // Documents with unpublished changes are not swept: their publication touches them again.
            let mut oldest: Option<f64> = None;
            for (address_id, since) in &state.idle_documents {
                if self.writer.gate(&document_key(address_id)).is_some() {
                    continue;
                }
                oldest = Some(*since);
                break;
            }
            let Some(oldest) = oldest else {
                return;
            };
            let at = oldest + self.retention();
            if state
                .document_sweep
                .as_ref()
                .is_some_and(|sweep| sweep.at <= at)
            {
                return;
            }
            if let Some(previous) = state.document_sweep.take() {
                previous.disarm();
            }
            // The pending sweep stays set until its job runs, so touches while the line is busy queue no more.
            let sweep = Arc::new(DocumentSweep {
                at,
                disarm: ArmedDisarm::default(),
            });
            let delay = at - self.clock();
            state.document_sweep = Some(sweep.clone());
            if delay > 0.0 && state.document_timers_unavailable {
                state.document_sweep = None;
                return;
            }
            (sweep, delay)
        };
        // The pending sweep keeps the Session and its owner alive until it fires or is disarmed, as upstream's timer
        // closure does.
        let session = self.keep_alive();
        let run_sweep = sweep.clone();
        let run = move || {
            session.state.lock().sweep_jobs += 1;
            let job = session.clone();
            let sweep = run_sweep;
            let work = session.maintain(move |_| {
                async move {
                    let closing = {
                        let mut state = job.state.lock();
                        if state
                            .document_sweep
                            .as_ref()
                            .is_some_and(|current| Arc::ptr_eq(current, &sweep))
                        {
                            state.document_sweep = None;
                        }
                        state.closing.is_some()
                    };
                    if !closing {
                        job.sweep_documents();
                    }
                }
                .boxed()
            });
            // Runs on the line whether or not anyone waits for it.
            drop(work);
        };
        if delay <= 0.0 {
            drop(self.core().spawn(async move { run() }));
            return;
        }
        // A timer that fires early sweeps nothing and arms the next one.
        match self.timers.background(Box::new(run), delay) {
            None => {
                let mut state = self.state.lock();
                state.document_timers_unavailable = true;
                if state
                    .document_sweep
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, &sweep))
                {
                    state.document_sweep = None;
                }
            }
            Some(disarm) => sweep.disarm.store(disarm),
        }
    }

    /// On the line: evict the idle documents whose retention passed, oldest first, then schedule the next eviction.
    fn sweep_documents(&self) {
        {
            let mut state = self.state.lock();
            let expired = self.clock() - self.retention();
            let mut dropped = Vec::new();
            for (address_id, since) in &state.idle_documents {
                if *since > expired {
                    break;
                }
                // A document with an unpublished change stays until its publication touches it.
                if self.writer.gate(&document_key(address_id)).is_some() {
                    continue;
                }
                dropped.push(address_id.clone());
            }
            for address_id in dropped {
                Self::drop_document(&mut state, &address_id);
            }
        }
        self.schedule_document_sweep();
    }

    /// Pin a cached incarnation for one observer; the returned release unpins it once, idle again after the last.
    fn pin_document(&self, address_id: &str, record_id: DocumentId) -> Unpin {
        {
            let mut state = self.state.lock();
            *state.attached_documents.entry(record_id).or_insert(0) += 1;
            state.idle_documents.shift_remove(address_id);
        }
        let pinned = AtomicBool::new(true);
        let session = self.weak.clone();
        let address_id = address_id.to_owned();
        Arc::new(move || {
            if !pinned.swap(false, Ordering::SeqCst) {
                return;
            }
            let Some(session) = session.upgrade() else {
                return;
            };
            let touch = {
                let mut state = session.state.lock();
                let count = state
                    .attached_documents
                    .get(&record_id)
                    .copied()
                    .unwrap_or(1)
                    - 1;
                if count > 0 {
                    state.attached_documents.insert(record_id, count);
                    false
                } else {
                    state.attached_documents.remove(&record_id);
                    state
                        .documents
                        .get(&address_id)
                        .is_some_and(|document| document.record.id == record_id)
                }
            };
            if touch {
                session.touch_document(&address_id);
            }
        })
    }

    async fn run_commit<T: Send + 'static>(
        self: Arc<Self>,
        change: CommitWithFn<'static, T>,
        context: Context,
        scope: Option<TransactionScope>,
        within_ms: Option<f64>,
        index: usize,
    ) -> Result<Ran<T>, AbortReason> {
        self.assert_healthy()?;
        if let Some(signal) = context.abort_signal() {
            signal.throw_if_aborted()?;
        }
        let tx = Transaction::new(
            self.host.clone(),
            context.clone(),
            scope.unwrap_or_default(),
        );
        // Upstream's `await change(tx)`, `await tx.settleFailure()` and `await tx.settleSuccess()` each resume a
        // microtask after the call returned.
        let result = match crate::session::core_thread::returned(change(&tx)).await {
            // A callback that caught a failed read must not commit, nor succeed as if it had.
            Ok(result) => self.assert_healthy().map(|()| result),
            Err(error) => Err(error),
        };
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                crate::session::core_thread::returned(tx.settle_failure()).await;
                self.sweep_documents();
                return Err(error);
            }
        };
        let writes = match crate::session::core_thread::returned(tx.settle_success()).await {
            Ok(writes) => writes,
            Err(error) => {
                // Settlement aborted every change already.
                self.sweep_documents();
                return Err(error);
            }
        };
        if writes.is_empty() {
            tx.discard();
            self.sweep_documents();
            return Ok(Ran::value(result));
        }
        if self.read_only {
            // Refused before Storage: the Session stays healthy, and the caller sees why.
            tx.discard();
            self.sweep_documents();
            return Err(AbortReason::error(ReadOnlySession::new(
                "a commit with writes",
            )));
        }
        let discard: Discard = {
            let tx = tx.clone();
            Box::new(move || tx.discard())
        };
        if let Some(within_ms) = within_ms
            && let Some(held) = tx.holdable()
        {
            // Adopted in memory when the commits before it are published, as a part of no storage call.
            let session = self.clone();
            let held_tx = tx.clone();
            let held_context = context.clone();
            let publish: Publish =
                Box::new(move |_| session.hold(&held_tx, held, within_ms, &held_context));
            let part = self.writer.admit(PartSpec {
                index,
                writes: None,
                keys: tx.write_keys(),
                context: context.clone(),
                publish,
                discard,
            });
            self.sweep_documents();
            return Ok(Ran {
                value: result,
                after: Some(part.outcome),
            });
        }
        let membership = match self.membership_keys(&tx).await {
            Ok(membership) => membership,
            Err(error) => {
                tx.discard();
                self.sweep_documents();
                return Err(error);
            }
        };
        // Logical admission. Held changes leave their queue only here, once nothing but Storage can fail; a commit
        // never stores a hold adopted after it in line order. Taken before the keys, so the documents it stores held
        // changes of are its writes too: a later job that reads one waits for it instead of storing them again.
        let holds = self.state.lock().holds.clone();
        let taken: Vec<HoldRef> = if holds.is_empty() {
            Vec::new()
        } else {
            tx.take_held(|id| holds.get(&id).cloned().map(HoldRef))
        };
        // `take_held()` changed the batch: read it as it left it.
        let writes = if taken.is_empty() {
            writes
        } else {
            tx.writes()
        };
        let mut keys = tx.write_keys();
        keys.extend(membership);
        let session = self.clone();
        let adopt_tx = tx.clone();
        let adopt_writes = writes.clone();
        let adopt_context = context.clone();
        let publish: Publish = Box::new(move |seq| {
            let seq = seq.expect("a stored part is published with its seq");
            session.adopt(&adopt_tx, &adopt_writes, &taken, seq, &adopt_context)
        });
        let part = self.writer.admit(PartSpec {
            index,
            writes: Some(writes),
            keys,
            context,
            publish,
            discard,
        });
        self.sweep_documents();
        Ok(Ran {
            value: result,
            after: Some(part.outcome),
        })
    }

    /// Publish a stored commit (`Writer`), after the read caches took its writes: adopt it in memory and run its
    /// publication. A failure of the adoption leaves memory behind durable state; the writer fails the Session with
    /// it.
    fn adopt(
        &self,
        tx: &Transaction,
        writes: &[StorageWrite],
        taken: &[HoldRef],
        seq: Seq,
        context: &Context,
    ) -> Option<PublishFailure> {
        let documents = match tx.adopt(seq) {
            Ok(documents) => documents,
            Err(error) => {
                return Some(PublishFailure {
                    kind: PublishFailureKind::Adoption,
                    error,
                });
            }
        };
        self.index_task_documents(tx, writes, &documents, seq);
        let failure = self.publish(seq, writes, &documents, !taken.is_empty(), context);
        if !taken.is_empty() {
            self.release(taken.iter().map(|hold| hold.0.clone()).collect());
        }
        for document in &documents.stored {
            self.touch_document(&address_id(&record_address(change_record(document))));
        }
        failure.map(|error| PublishFailure {
            kind: PublishFailureKind::Listener,
            error,
        })
    }

    /// At publication: keep `task_documents` in step with a stored commit: the tasks it creates start with no
    /// documents, task documents it creates join their task, ones it retires leave, and tasks it ends leave the index.
    fn index_task_documents(
        &self,
        tx: &Transaction,
        writes: &[StorageWrite],
        documents: &AdoptedDocuments,
        seq: Seq,
    ) {
        let created = tx.created_task_ids();
        let mut state = self.state.lock();
        for id in created {
            state.task_documents.insert(id, IndexMap::new());
        }
        if state.task_documents.is_empty() {
            return;
        }
        for change in &documents.stored {
            let (record, retire) = match change {
                DocumentCommitChange::Change { record, .. } => (record, false),
                DocumentCommitChange::Retire { record, .. } => (record, true),
                DocumentCommitChange::Copy { .. } => continue,
            };
            let DocumentScope::Task { task_id } = record.scope else {
                continue;
            };
            let Some(known) = state.task_documents.get_mut(&task_id) else {
                continue;
            };
            if retire {
                known.shift_remove(&record.id);
            } else if record.created_at == seq {
                known.insert(record.id, record.clone());
            }
        }
        for write in writes {
            if let StorageWrite::Task { value } = write
                && value.state.status() == TaskStatus::Terminal
            {
                state.task_documents.remove(&value.id);
            }
        }
    }

    /// Hold a deferred commit (`Transaction::holdable()`): adopt it in memory, queue its changes per document, pinned,
    /// by the earliest deadline of the document's held commits, and show it to the Session's own observers.
    fn hold(
        &self,
        tx: &Transaction,
        held: Vec<HeldChange>,
        within_ms: f64,
        context: &Context,
    ) -> Option<PublishFailure> {
        let documents = match tx.adopt_held() {
            Ok(documents) => documents,
            Err(error) => {
                // As a stored commit's: memory could not adopt it; the writer fails the Session.
                return Some(PublishFailure {
                    kind: PublishFailureKind::Adoption,
                    error,
                });
            }
        };
        let deadline = self.clock() + within_ms;
        for HeldChange { loaded, ops, base } in held {
            let id = loaded.record.id;
            let existing = self.state.lock().holds.get(&id).cloned();
            let hold = match existing {
                Some(hold) => hold,
                None => {
                    let unpin = self.pin_document(&loaded.address_id, id);
                    let hold = Arc::new(Hold {
                        held: HeldDocument::new(loaded.clone()),
                        deadline: Mutex::new(deadline),
                        unpin,
                    });
                    self.state.lock().holds.insert(id, hold.clone());
                    hold
                }
            };
            hold.held.pending.lock().push(&ops);
            if base {
                hold.held.base.store(true, Ordering::Relaxed);
            }
            let mut held_deadline = hold.deadline.lock();
            if deadline < *held_deadline {
                *held_deadline = deadline;
            }
        }
        self.arm_hold_timer();
        let publication = ObservedCommit::Memory { changes: documents };
        let mut failure: Option<PublishFailure> = None;
        for listener in self.internal_listeners() {
            // Our own observers are synchronous.
            if let Err(error) = listener(&publication, context) {
                failure.get_or_insert(PublishFailure {
                    kind: PublishFailureKind::Listener,
                    error,
                });
            }
        }
        failure
    }

    fn internal_listeners(&self) -> Vec<InternalListener> {
        self.state
            .lock()
            .internal_listeners
            .values()
            .cloned()
            .collect()
    }

    fn all_holds(&self) -> Vec<Arc<Hold>> {
        self.state.lock().holds.values().cloned().collect()
    }

    /// Store the held changes `select` returns in one storage transaction, through the writer, from a job on the line.
    /// A barrier: they are selected once every commit admitted before is published. Memory already has them, so only
    /// `observeCommits()` observers see it, published as the writer publishes it. A failure fails the Session, as
    /// every Storage failure does.
    async fn store_holds(
        self: &Arc<Self>,
        select: impl FnOnce() -> Vec<Arc<Hold>>,
        context: &Context,
    ) -> Result<(), AbortReason> {
        self.drained().await;
        let holds = select();
        if holds.is_empty() {
            return Ok(());
        }
        let mut writes = Vec::with_capacity(holds.len());
        let mut bases = Vec::with_capacity(holds.len());
        let mut changes = Vec::with_capacity(holds.len());
        let mut keys = Vec::with_capacity(holds.len() * 2);
        for hold in &holds {
            let loaded = &hold.held.loaded;
            let record = &loaded.record;
            let version = loaded.value_version;
            let value = loaded.tracker.value();
            let stored = store_held(&hold.held, &no_operations(), value.clone(), version);
            bases.push(matches!(stored.content, DocumentContent::Base { .. }));
            writes.push(StorageWrite::DocumentChange {
                id: record.id,
                content: stored.content,
            });
            keys.push(document_key(&loaded.address_id));
            keys.push(incarnation_key(record.id));
            // Held documents are conversation documents.
            let conversation_id = match record.scope {
                DocumentScope::Conversation { conversation_id } => Some(conversation_id),
                _ => None,
            };
            changes.push(CommitChange::Document(DocumentCommitChange::Change {
                record: record.clone(),
                conversation_id,
                version,
                value,
                ops: stored.ops,
            }));
        }
        let session = self.clone();
        let publish_context = context.clone();
        let publish: Publish = Box::new(move |seq| {
            for (hold, base) in holds.iter().zip(&bases) {
                let loaded = &hold.held.loaded;
                if *base {
                    loaded.set_deltas_since_base(0);
                } else {
                    loaded.set_deltas_since_base(loaded.deltas_since_base() + 1);
                }
            }
            if !session.state.lock().commit_listeners.is_empty() {
                let seq = seq.expect("a stored part is published with its seq");
                session.notify_hosts(CommitPublication { seq, changes }, &publish_context);
            }
            session.release(holds);
            None
        });
        // Run from a job on the line, which a failure it causes is the outcome of.
        let index = self.current_index();
        self.writer
            .admit(PartSpec {
                index,
                writes: Some(writes),
                keys,
                context: context.clone(),
                publish,
                discard: Box::new(|| {}),
            })
            .outcome
            .await
    }

    /// The line index of the job on the line; the next one off it.
    fn current_index(&self) -> usize {
        let state = self.state.lock();
        state
            .current
            .as_ref()
            .map_or(state.next_index, |job| job.index)
    }

    /// After their store: forget `holds`, unpin their documents, and move the timer to the next deadline.
    fn release(&self, holds: Vec<Arc<Hold>>) {
        for hold in holds {
            self.state
                .lock()
                .holds
                .shift_remove(&hold.held.loaded.record.id);
            (hold.unpin)();
        }
        self.arm_hold_timer();
    }

    /// Keep a foreground timer for the earliest deadline of the held documents. When it fires, every held document is
    /// stored, in one storage transaction: a deadline is the latest time, and the others cost little more in the same
    /// transaction. Once fired, it stays until its job ran.
    fn arm_hold_timer(&self) {
        let (timer, at) = {
            let mut state = self.state.lock();
            if state.closing.is_some() {
                return;
            }
            let mut at = f64::INFINITY;
            for hold in state.holds.values() {
                let deadline = *hold.deadline.lock();
                if deadline < at {
                    at = deadline;
                }
            }
            if let Some(armed) = &state.hold_timer
                && (armed.fired.load(Ordering::SeqCst) || armed.at == at)
            {
                return;
            }
            if let Some(armed) = state.hold_timer.take() {
                armed.disarm();
            }
            if at == f64::INFINITY {
                return;
            }
            let timer = Arc::new(HoldTimer {
                at,
                disarm: ArmedDisarm::default(),
                fired: AtomicBool::new(false),
            });
            state.hold_timer = Some(timer.clone());
            (timer, at)
        };
        // The pending timer keeps the Session and its owner alive, as upstream's closure over it does, so what is held
        // is stored, and a failure reported to the owner, even when every other reference is gone; disarming it drops
        // that reference.
        let session = self.keep_alive();
        let run_timer = timer.clone();
        let run = move || {
            run_timer.fired.store(true, Ordering::SeqCst);
            let job = session.clone();
            let timer = run_timer;
            let work = session.maintain(move |_| {
                async move {
                    let stop = {
                        let mut state = job.state.lock();
                        if state
                            .hold_timer
                            .as_ref()
                            .is_some_and(|current| Arc::ptr_eq(current, &timer))
                        {
                            state.hold_timer = None;
                        }
                        // Close stores what is held itself.
                        state.closing.is_some() || state.failure.is_some()
                    };
                    if stop {
                        return Ok(());
                    }
                    let holds = job.clone();
                    job.session()
                        .store_holds(move || holds.all_holds(), &BACKGROUND_CONTEXT)
                        .await
                }
                .boxed()
            });
            // Runs on the line whether or not anyone waits for it.
            drop(work);
        };
        let disarm = self
            .timers
            .foreground(Box::new(run), f64::max(0.0, at - self.clock()));
        timer.disarm.store(disarm);
    }

    /// At publication: publish a stored commit. Its telemetry events first, then the dispatch to `observeCommits()`
    /// observers, queued before the waits and aborts the observers wake, then the Session's own observers. Never
    /// fails: returns the first error of an own observer, which fails the Session once its storage call settled.
    /// `held`: the commit also stored held changes, which only host listeners get.
    fn publish(
        &self,
        seq: Seq,
        writes: &[StorageWrite],
        documents: &AdoptedDocuments,
        held: bool,
        context: &Context,
    ) -> Option<AbortReason> {
        let (hosts, internal) = {
            let state = self.state.lock();
            (
                !state.commit_listeners.is_empty(),
                !state.internal_listeners.is_empty(),
            )
        };
        let mut changes: Option<Vec<CommitChange>> = (hosts || internal).then(Vec::new);
        for write in writes {
            match write {
                StorageWrite::Entry { value } => {
                    let mut attributes = SpanAttributes::new();
                    attributes.insert(
                        "entry.id".to_owned(),
                        AttributeValue::Number(value.id.0 as f64),
                    );
                    attributes.insert(
                        "entry.kind".to_owned(),
                        AttributeValue::String(value.kind.clone()),
                    );
                    self.event("pi.durable.entry", &attributes, context);
                    if let Some(changes) = changes.as_mut() {
                        changes.push(CommitChange::Table(TableCommitChange::Entry {
                            value: value.clone(),
                        }));
                    }
                }
                StorageWrite::Submission { value } => {
                    if matches!(
                        value.status,
                        SubmissionStatus::Done | SubmissionStatus::Unanswered
                    ) {
                        let mut attributes = SpanAttributes::new();
                        attributes.insert(
                            "submission.id".to_owned(),
                            AttributeValue::Number(value.id.0 as f64),
                        );
                        attributes.insert(
                            "status".to_owned(),
                            AttributeValue::String(value.status.as_str().to_owned()),
                        );
                        if let Some(answer) = value.answer {
                            attributes.insert(
                                "answer.entry_id".to_owned(),
                                AttributeValue::Number(answer.0 as f64),
                            );
                        }
                        self.event("pi.durable.submission", &attributes, context);
                    }
                    if let Some(changes) = changes.as_mut() {
                        changes.push(CommitChange::Table(TableCommitChange::Submission {
                            value: value.clone(),
                        }));
                    }
                }
                StorageWrite::Conversation { value } => {
                    if let Some(changes) = changes.as_mut() {
                        changes.push(CommitChange::Table(TableCommitChange::Conversation {
                            value: value.clone(),
                        }));
                    }
                }
                StorageWrite::Task { value } => {
                    if let Some(changes) = changes.as_mut() {
                        changes.push(CommitChange::Table(TableCommitChange::Task {
                            value: value.clone(),
                        }));
                    }
                }
                _ => {}
            }
        }
        let mut changes = changes?;
        let tables = changes.len();
        changes.extend(
            documents
                .observed
                .iter()
                .cloned()
                .map(CommitChange::Document),
        );
        if hosts {
            // One publication for both, unless the commit also stored held changes, which only host listeners get.
            let stored = if held {
                let mut stored: Vec<CommitChange> = changes[..tables].to_vec();
                stored.extend(documents.stored.iter().cloned().map(CommitChange::Document));
                CommitPublication {
                    seq,
                    changes: stored,
                }
            } else {
                CommitPublication {
                    seq,
                    changes: changes.clone(),
                }
            };
            self.notify_hosts(stored, context);
        }
        let observed = ObservedCommit::Stored { seq, changes };
        // The commit is durable: a failing observer neither fails the commit nor skips the others.
        let mut failure: Option<AbortReason> = None;
        for listener in self.internal_listeners() {
            // Our own observers are synchronous.
            if let Err(error) = listener(&observed, context) {
                failure.get_or_insert(error);
            }
        }
        failure
    }

    /// At publication: record a commit's telemetry event. A throwing adapter is reported, as publication must not
    /// fail.
    fn event(&self, name: &str, attributes: &SpanAttributes, context: &Context) {
        if let Err(error) = context.telemetry().add_event(name, Some(attributes)) {
            self.report(error, TELEMETRY, Some(context));
        }
    }

    /// At publication: call the `observeCommits()` observers with `publication` one task from now, and, queued
    /// before the Session's own observers run, before the waits they resolve and the aborts they queue. The observers
    /// are those attached when it runs; their guards report a throw.
    fn notify_hosts(&self, publication: CommitPublication, context: &Context) {
        // The queued dispatch keeps the Session and its owner alive until it ran, as upstream's microtask does.
        let session = self.keep_alive();
        let context = context.clone();
        drop(self.core().spawn(async move {
            let observers: Vec<_> = session
                .state
                .lock()
                .commit_listeners
                .values()
                .cloned()
                .collect();
            for observer in observers {
                observer.advance(&publication, &context);
            }
        }));
    }

    /// On the line, as one job: load the document at `resolved` and `attach` to it, so the attachment sees every
    /// commit after the value it starts from; `None` when absent. Cancelling `context` meanwhile fails, after `cancel`
    /// undid an attachment made.
    fn attach_document<A: Send + 'static>(
        &self,
        definition: Arc<AnyDocDefinition>,
        resolved: ResolvedAddress,
        context: &Context,
        attach: impl FnOnce(&Arc<SessionImpl>, Arc<LoadedDocument>) -> Result<A, AbortReason>
        + Send
        + 'static,
        cancel: impl FnOnce(&A) + Send + 'static,
    ) -> BoxFuture<'static, Result<Option<A>, AbortReason>> {
        let signal = context.abort_signal().cloned();
        let cancelled = Arc::new(AtomicBool::new(
            signal.as_ref().is_some_and(AbortSignal::aborted),
        ));
        let listener = signal.as_ref().map(|signal| {
            let cancelled = cancelled.clone();
            signal.add_abort_listener_guard(move || cancelled.store(true, Ordering::SeqCst))
        });
        let session = self.arc();
        let job_signal = signal.clone();
        let job_cancelled = cancelled.clone();
        let job_context = context.clone();
        let attached = self.enqueue(
            move |_| {
                async move {
                    session.assert_healthy()?;
                    let check = || {
                        if job_cancelled.load(Ordering::SeqCst) {
                            return Err(cancellation_error(
                                job_signal.as_ref().expect("cancelled with a signal"),
                            ));
                        }
                        Ok(())
                    };
                    check()?;
                    let loaded = session
                        .load_document(&definition, &resolved.id, &resolved.address, &job_context)
                        .await?;
                    check()?;
                    Ok(Ran::value(match loaded {
                        None => None,
                        Some(loaded) => Some(attach(&session, loaded)?),
                    }))
                }
                .boxed()
            },
            false,
        );
        // The rest of upstream's async frame, its `finally` included, runs whether or not anyone polls the result.
        spawn_job(self.core(), &LineTail::settled(), async move {
            let attached = attached.await;
            // Upstream's `finally { removeEventListener(...) }`. The guard also removes it when the runtime cancels
            // this job as it shuts down.
            drop(listener);
            let Some(attached) = attached? else {
                return Ok(None);
            };
            if cancelled.load(Ordering::SeqCst) {
                cancel(&attached);
                return Err(cancellation_error(
                    signal.as_ref().expect("cancelled with a signal"),
                ));
            }
            Ok(Some(attached))
        })
    }

    /// Follow the address of the incarnation `loaded`, after checking the definition, with the observer `create`
    /// makes from its value, the idempotent detach, and the report of a listener error; returns that observer. It
    /// gets each committed change there, a retirement as a `retired` change with the last value it was given and no
    /// ops (a change in the retiring commit is not published), and a later incarnation as a root replacement. When
    /// the commit makes the owner task of a task document terminal, no later commit can change the address: after its
    /// changes the commit subscription and the pin go, and `owner_ended` tells the observer, which stays subscribed to
    /// the Session's close until it ends (its detach drops that). `end` gets the Session's close. The current
    /// incarnation is pinned in the cache. The detach runs before `end`; once it ran, nothing more of the commit
    /// underway reaches the observer or pins anything for it.
    fn observe_document<O: DocumentFollower + 'static>(
        self: &Arc<Self>,
        definition: &AnyDocDefinition,
        loaded: &LoadedDocument,
        create: impl FnOnce(JsonObject, Detach, Arc<dyn Fn(AbortReason) + Send + Sync>) -> Arc<O>,
        owner_ended: fn(&O),
    ) -> Result<Arc<O>, AbortReason> {
        check_record_scope(definition, &loaded.record).map_err(AbortReason::error)?;
        check_record_version(definition, &loaded.record, loaded.stored_version())
            .map_err(document_error)?;
        // The closures below keep only the address, as the cache's ID and first record: `loaded` holds its
        // incarnation's tracker, which a retirement frees.
        let address_id = loaded.address_id.clone();
        let address = record_address(&loaded.record);
        let follow = Arc::new(Mutex::new(Follow {
            // The value of the incarnation followed; none while the address is absent, so the Session keeps no
            // retired value.
            incarnation: Some(loaded.record.id),
            value: Some(loaded.tracker.value()),
            // The definition version the observer's value has: a change of another version replaces it whole.
            version: loaded.value_version,
            // The incarnation observed stays cached; once it retires or the observer detaches, it is idle again.
            unpin: self.pin_document(&address_id, loaded.record.id),
            unsubscribe_commit: None,
            unsubscribe_close: None,
            session: None,
            attached: true,
        }));
        let detach: Detach = {
            let follow = follow.clone();
            Arc::new(move || {
                let (commit, close, unpin, session) = {
                    let mut follow = follow.lock();
                    if !follow.attached {
                        return;
                    }
                    follow.attached = false;
                    (
                        follow.unsubscribe_commit.take(),
                        follow.unsubscribe_close.take(),
                        follow.unpin.clone(),
                        follow.session.take(),
                    )
                };
                if let Some(commit) = commit {
                    commit();
                }
                if let Some(close) = close {
                    close();
                }
                unpin();
                // The last reference may go here, outside every lock: the Session then drops its listeners, and this
                // observation with them.
                drop(session);
            })
        };
        // Upstream's report closes over the Session; a watch drops it once it ends. A guarded observer reports through
        // `guard_report` instead, which holds the Session weakly.
        let report_session = self.keep_alive();
        let observer = create(
            loaded.tracker.value(),
            detach.clone(),
            Arc::new(move |error| report_session.report(error, LISTENER, None)),
        );
        let listener: InternalListener = {
            let follow = follow.clone();
            let observer = observer.clone();
            let session = self.weak.clone();
            let address_id = address_id.clone();
            Arc::new(move |publication, context| {
                // Listeners run from a copy of the set: another observer's call may have detached this one.
                if !follow.lock().attached {
                    return Ok(());
                }
                let mut owner_ends = false;
                let changes: Vec<&DocumentCommitChange> = match publication {
                    ObservedCommit::Stored { changes, .. } => changes
                        .iter()
                        .filter_map(|change| match change {
                            CommitChange::Table(TableCommitChange::Task { value }) => {
                                if let DocumentScope::Task { task_id } = address.scope
                                    && value.id == task_id
                                    && value.state.status() == TaskStatus::Terminal
                                {
                                    owner_ends = true;
                                }
                                None
                            }
                            CommitChange::Table(_) => None,
                            CommitChange::Document(change) => Some(change),
                        })
                        .collect(),
                    ObservedCommit::Memory { changes } => changes.iter().collect(),
                };
                for change in changes {
                    let (record, retire, version, value, ops) = match change {
                        DocumentCommitChange::Change {
                            record,
                            version,
                            value,
                            ops,
                            ..
                        } => (record, false, *version, Some(value), Some(ops)),
                        DocumentCommitChange::Retire { record, .. } => {
                            (record, true, 0, None, None)
                        }
                        // The incarnation followed is at the address by definition; only another record needs the
                        // address compared. A copy is not a `document` change.
                        DocumentCommitChange::Copy { .. } => continue,
                    };
                    let call = {
                        let mut state = follow.lock();
                        if Some(record.id) != state.incarnation && !at_address(record, &address) {
                            continue;
                        }
                        if retire {
                            if Some(record.id) != state.incarnation {
                                continue;
                            }
                            // Set with every incarnation.
                            let last = state
                                .value
                                .take()
                                .expect("a followed incarnation has a value");
                            state.incarnation = None;
                            let unpin = state.unpin.clone();
                            drop(state);
                            unpin();
                            WatchCall::Value {
                                value: last,
                                ops: no_operations(),
                                retired: true,
                            }
                        } else if Some(record.id) != state.incarnation || version != state.version {
                            // A new incarnation at the address, or a value of another definition version, whose
                            // shape the observer's value does not have: shown whole.
                            let value = value.expect("a change has a value").clone();
                            if Some(record.id) != state.incarnation {
                                state.incarnation = Some(record.id);
                                let unpin = state.unpin.clone();
                                drop(state);
                                unpin();
                                let pinned = session
                                    .upgrade()
                                    .map(|session| session.pin_document(&address_id, record.id));
                                state = follow.lock();
                                if let Some(pinned) = pinned {
                                    state.unpin = pinned;
                                }
                            }
                            state.version = version;
                            state.value = Some(value.clone());
                            WatchCall::Value {
                                value: value.clone(),
                                ops: Arc::from([Op::Replace(value)]),
                                retired: false,
                            }
                        } else {
                            let ops = ops.expect("a change has ops");
                            // A migration-only base changes nothing for an observer of the new version.
                            if ops.is_empty() {
                                continue;
                            }
                            let value = value.expect("a change has a value").clone();
                            state.value = Some(value.clone());
                            WatchCall::Value {
                                value,
                                ops: ops.clone(),
                                retired: false,
                            }
                        }
                    };
                    observer.advance(call, context);
                    // The observer may detach in its call, or throw and be detached: the rest of the commit is not
                    // its.
                    if !follow.lock().attached {
                        return Ok(());
                    }
                }
                if !owner_ends {
                    return Ok(());
                }
                let (commit, unpin) = {
                    let mut state = follow.lock();
                    (state.unsubscribe_commit.take(), state.unpin.clone())
                };
                if let Some(commit) = commit {
                    commit();
                }
                unpin();
                owner_ended(&observer);
                Ok(())
            })
        };
        let unsubscribe_commit = self.follow_commits(listener)?;
        follow.lock().unsubscribe_commit = Some(unsubscribe_commit);
        let close_listener: Arc<CloseListener> = {
            let observer = observer.clone();
            let session = self.weak.clone();
            let detach = detach.clone();
            Arc::new(move || {
                detach();
                let failure = session.upgrade().and_then(|session| session.failure());
                observer.end(close_end_of(&*observer, &close_ends(failure.as_ref())));
                Ok(())
            })
        };
        let unsubscribe_close = match self.try_subscribe_close(close_listener) {
            Ok(unsubscribe_close) => unsubscribe_close,
            Err(error) => {
                detach();
                return Err(error);
            }
        };
        {
            let mut follow = follow.lock();
            follow.unsubscribe_close = Some(unsubscribe_close);
            // Upstream's detach closes over the Session: until it runs, the observer keeps its Session and its owner
            // alive.
            if follow.attached {
                follow.session = Some(self.keep_alive());
            }
        }
        Ok(observer)
    }

    async fn load_document(
        &self,
        definition: &Arc<AnyDocDefinition>,
        address_id: &str,
        address: &DocumentAddress,
        context: &Context,
    ) -> Result<Option<Arc<LoadedDocument>>, AbortReason> {
        // What an unpublished commit wrote at the address is in neither the cache nor what Storage shows yet.
        if let Some(gate) = self.touch(&document_key(address_id)) {
            gate.await?;
        }
        let cached = self.state.lock().documents.get(address_id).cloned();
        // A tracker serves only tokens of the version its value was materialized for; others reload from Storage.
        if let Some(cached) = &cached
            && cached.value_version == definition.version
        {
            self.touch_document(address_id);
            return Ok(Some(cached.clone()));
        }
        if let Some(cached) = cached {
            // The reload must find what memory holds: held changes are stored before their tracker goes, after a
            // barrier.
            let id = cached.record.id;
            let session = self.arc();
            let holds = session.clone();
            session
                .store_holds(
                    move || {
                        holds
                            .state
                            .lock()
                            .holds
                            .get(&id)
                            .cloned()
                            .into_iter()
                            .collect()
                    },
                    context,
                )
                .await?;
            Self::drop_document(&mut self.state.lock(), address_id);
        }
        let Some(record) = self
            .storage
            .find_document(address, DocumentPoint::Current, context)
            .await?
        else {
            return Ok(None);
        };
        let Some(stored) = self
            .storage
            .document(record.id, DocumentPoint::Current, context)
            .await?
        else {
            return Err(error(format!(
                "Current document {} ({}) cannot be read",
                record.id, record.kind
            )));
        };
        let value = materialize_document(definition, &stored).map_err(document_error)?;
        let loaded = Arc::new(LoadedDocument::new(
            address_id.to_owned(),
            stored.record,
            stored.version,
            definition.version,
            stored.deltas_since_base,
            Arc::new(track(value)),
        ));
        self.state
            .lock()
            .documents
            .insert(address_id.to_owned(), loaded.clone());
        self.touch_document(address_id);
        Ok(Some(loaded))
    }

    /// Run `work` on the line, after the jobs before it, and deliver its outcome in line order: once the jobs before
    /// it have theirs, and once its commit, if it admitted one, is published. With `exempt`, a job that admitted no
    /// commit and waited at no gate is delivered as soon as it has its outcome: it is equivalent to having run before
    /// every unpublished commit. A job whose outcome comes after the one a failure is gets `SessionFailed` instead. At
    /// most `MAX_OUTSTANDING` jobs wait for their delivery; beyond it the line waits. The job takes its place in line
    /// order now and runs as its own task (`spawn_job()`), whether or not anyone polls the returned future.
    ///
    /// Each promise of upstream's `#enqueue` that settles after another is a step of a core task here, and the caller
    /// resumes in the microtask upstream's does. With W the microtask in which the work settles: `ran` settles in W+3
    /// (`#onLine`'s `await`, then two adoptions), and `#tail` ([`LINE_TAIL_TICKS`]) and `outcome`'s reaction both in
    /// W+4, so the next job's callback runs in W+5. `outcome`'s reaction is the outcome
    /// (O = W+4) when no commit was admitted; else it returns `result.after.then(...)`, which runs a microtask after
    /// the publication and no earlier than W+5 (A), and `outcome` adopts it, so O = A+1. `fence.then(() => outcome)`
    /// ([`fence_then_outcome`]) settles in G, a microtask after O or three after the fence, whichever is later; the
    /// next job's fence and a fenced delivery follow in G+1, and the caller's `await` resumes in G+2.
    fn enqueue<T, W>(&self, work: W, exempt: bool) -> BoxFuture<'static, Result<T, AbortReason>>
    where
        T: Send + 'static,
        W: FnOnce(usize) -> BoxFuture<'static, Result<Ran<T>, AbortReason>> + Send + 'static,
    {
        let (job, previous, line_done, fence, next_fence) = {
            let mut state = self.state.lock();
            let job = Job::new(state.next_index);
            state.next_index += 1;
            let (line_done, tail) = LineTail::pending();
            let previous = std::mem::replace(&mut state.tail, tail);
            // `this.#fence = fence.then(() => outcome).then(ignore, ignore)`.
            let (next_fence, fence_signal) = signal();
            let fence = std::mem::replace(&mut state.fence, fence_signal);
            (job, previous, line_done, fence, next_fence)
        };
        crate::core_trace!("line enqueue {} exempt={exempt}", job.index);
        let session = self.arc();
        let outcome: Arc<Mutex<Option<Delivered<T>>>> = Arc::default();
        let (outcome_settled, outcome_signal) = signal();
        let mut outcome_settled = Some(outcome_settled);
        let (deliver, delivered) = oneshot::channel::<Delivered<T>>();
        let deliver = Arc::new(Mutex::new(Some(deliver)));
        let core = self.core().clone();
        // The next job's fence, and with `deliver(true)` the delivery: `fence.then(() => outcome)`, made now.
        drop(core.spawn({
            let (session, fence, outcome_signal) =
                (session.clone(), fence.clone(), outcome_signal.clone());
            let (outcome, deliver) = (outcome.clone(), deliver.clone());
            let index = job.index;
            async move {
                fence_then_outcome(fence, outcome_signal).await;
                crate::session::core_thread::microtask().await;
                drop(next_fence);
                if !exempt {
                    crate::core_trace!("line delivered {index}");
                    session.deliver(index, true, &outcome, &deliver);
                }
            }
        }));
        drop(spawn_job(&core.clone(), &previous, async move {
            let mut guard = JobGuard {
                session: session.clone(),
                job: job.clone(),
                counted: false,
            };
            session.wait_for_room().await;
            guard.counted = true;
            crate::core_trace!("line start {}", job.index);
            let ran = AssertUnwindSafe(session.on_line(&job, work))
                .catch_unwind()
                .await;
            crate::core_trace!(
                "line done {} admitted={}",
                job.index,
                matches!(&ran, Ok(Ok(Ran { after: Some(_), .. })))
            );
            // `ran` settles, then `#tail` and `outcome`'s reaction to `ran` in one microtask.
            for _ in 0..LINE_TAIL_TICKS {
                crate::session::core_thread::microtask().await;
            }
            drop(line_done);
            let (settled, after) = match ran {
                Ok(Ok(Ran { value, after: None })) => (Some(Ok(Ok(value))), None),
                Ok(Ok(Ran {
                    value,
                    after: Some(after),
                })) => (None, Some((value, after))),
                Ok(Err(error)) => (Some(Ok(Err(error))), None),
                Err(panic) => (Some(Err(panic)), None),
            };
            let admitted = after.is_some();
            if let Some(settled) = settled {
                session.ended(&job);
                *outcome.lock() = Some(settled);
                guard.counted = false;
                drop(outcome_settled.take());
            }
            // Only a job without writes is exempt: one with writes waits for its own publication and the outcomes
            // before it. `ran.then((result) => deliver(...))`, after `outcome`'s reaction in the same microtask.
            let unfenced = exempt && !job.hit() && !admitted;
            crate::core_trace!(
                "line outcome {} exempt={exempt} hit={} admitted={admitted}",
                job.index,
                job.hit()
            );
            if exempt && !unfenced {
                // `deliver(true)`: `fence.then(() => outcome)` made now, then its `then(...)`, which the promise of
                // `ran.then(...)` adopts.
                drop(core.spawn({
                    let (session, outcome, deliver) =
                        (session.clone(), outcome.clone(), deliver.clone());
                    let outcome_signal = outcome_signal.clone();
                    let index = job.index;
                    async move {
                        fence_then_outcome(fence, outcome_signal).await;
                        crate::session::core_thread::microtask().await;
                        let delivery = session.take_delivery(index, true, &outcome);
                        crate::session::core_thread::microtask().await;
                        send_delivery(&deliver, delivery);
                    }
                }));
            }
            if let Some((value, after)) = after {
                // `result.after.then(...)` runs a microtask after the publication settled it, after the host
                // dispatch it queued, even when the writer published before (`core_thread::promise`).
                let published = crate::session::core_thread::promise(after).await;
                session.ended(&job);
                // `outcome` adopted that promise: it settles a microtask later.
                crate::session::core_thread::microtask().await;
                *outcome.lock() = Some(Ok(published.map(|()| value)));
                guard.counted = false;
                drop(outcome_settled.take());
            }
            if unfenced {
                // `deliver(false)`: `outcome.then(...)`, which the promise of `ran.then(...)` adopts.
                crate::session::core_thread::microtask().await;
                let delivery = session.take_delivery(job.index, false, &outcome);
                crate::session::core_thread::microtask().await;
                send_delivery(&deliver, delivery);
            }
        }));
        async move {
            match delivered.await {
                Ok(Ok(result)) => result,
                Ok(Err(panic)) => std::panic::resume_unwind(panic),
                // The core stopped before the delivery: nothing settles it.
                Err(_) => futures::future::pending().await,
            }
        }
        .boxed()
    }

    /// `#delivered()` and the poison check of a delivery of job `index`, which upstream's caller then sees: the
    /// outcome, or `SessionFailed` when a failure comes before it. `None` when the job's task ended without one.
    fn take_delivery<T>(
        &self,
        index: usize,
        fenced: bool,
        outcome: &Mutex<Option<Delivered<T>>>,
    ) -> Option<Delivered<T>> {
        let taken = outcome.lock().take()?;
        self.delivered(index, fenced);
        Some(taken.map(|result| match self.poisoned(index) {
            Some(failure) => Err(session_failed(failure)),
            None => result,
        }))
    }

    /// [`Self::take_delivery`], handed to the caller at once.
    fn deliver<T>(
        &self,
        index: usize,
        fenced: bool,
        outcome: &Mutex<Option<Delivered<T>>>,
        deliver: &Mutex<Option<oneshot::Sender<Delivered<T>>>>,
    ) {
        let delivery = self.take_delivery(index, fenced, outcome);
        send_delivery(deliver, delivery);
    }

    /// Wait while `MAX_OUTSTANDING` jobs have no outcome delivered, then count this one.
    async fn wait_for_room(&self) {
        loop {
            let room = {
                let mut state = self.state.lock();
                if state.outstanding < MAX_OUTSTANDING {
                    state.outstanding += 1;
                    return;
                }
                state.room.get_or_insert_with(signal).1.clone()
            };
            room.await;
        }
    }

    /// Whether job `index` comes after the failure's boundary without an outcome of its own: it gets `SessionFailed`
    /// with the failure.
    fn poisoned(&self, index: usize) -> Option<AbortReason> {
        let state = self.state.lock();
        let at = state.fail_at?;
        (index as i64 > at && !state.own_outcomes.contains(&index))
            .then(|| state.failure.clone())
            .flatten()
    }

    /// The job's outcome settled: run what waited for it (`on_job_end()`).
    fn ended(&self, job: &Job) {
        let ends = job.ends.lock().take();
        for end in ends.into_iter().flatten() {
            end();
        }
    }

    /// Run a job of the Session's own upkeep on the line: no outcome to deliver, so no fence and no `SessionFailed`.
    /// The job takes its place in line order now and runs as its own task (`spawn_job()`), whether or not anyone
    /// polls the returned future.
    fn maintain<R: Send + 'static>(
        &self,
        work: impl FnOnce(usize) -> BoxFuture<'static, R> + Send + 'static,
    ) -> BoxFuture<'static, R> {
        let (job, previous, line_done) = {
            let mut state = self.state.lock();
            let job = Job::new(state.next_index);
            state.next_index += 1;
            let (line_done, tail) = LineTail::pending();
            let previous = std::mem::replace(&mut state.tail, tail);
            (job, previous, line_done)
        };
        let session = self.arc();
        let (settled, ran) = oneshot::channel();
        drop(spawn_job(self.core(), &previous, async move {
            let result = AssertUnwindSafe(session.on_line(&job, work))
                .catch_unwind()
                .await;
            for _ in 0..MAINTAIN_RAN_TICKS {
                crate::session::core_thread::microtask().await;
            }
            let _ = settled.send(result);
            // `#tail = ran.then(ignore, ignore)`.
            crate::session::core_thread::microtask().await;
            drop(line_done);
        }));
        async move {
            match ran.await {
                Ok(Ok(result)) => result,
                Ok(Err(panic)) => std::panic::resume_unwind(panic),
                // The core stopped before the job ended: nothing settles it.
                Err(_) => futures::future::pending().await,
            }
        }
        .boxed()
    }

    /// Hold the line for `job` until its line part, through admission, is done. Gates are its touches' own.
    async fn on_line<'a, R>(
        &self,
        job: &Arc<Job>,
        work: impl FnOnce(usize) -> BoxFuture<'a, R>,
    ) -> R {
        self.state.lock().current = Some(job.clone());
        let _current = CurrentGuard { session: self, job };
        work(job.index).await
    }

    /// A `*` barrier: once every part admitted so far is published, or never will be.
    async fn drained(&self) {
        let drained = self.writer.drained();
        if let Some(drained) = drained {
            drained.await;
        }
    }

    /// Run one commit's publication inside the Storage's own scope (`Storage::publishing`), such as a store host's
    /// batch. `None` when it ran at once, else settles once it ran. A Storage that throws instead of running it is
    /// reported, and the publication runs directly: the commit is stored, so it must be published.
    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        context: &Context,
    ) -> Option<BoxFuture<'static, ()>> {
        let (done, ran) = oneshot::channel::<()>();
        let once = Arc::new(Mutex::new(Some((publish, done))));
        let run = {
            let once = once.clone();
            move || {
                let taken = once.lock().take();
                if let Some((publish, done)) = taken {
                    publish();
                    let _ = done.send(());
                }
            }
        };
        let scoped = run.clone();
        if let Err(error) = self.storage.publishing(Box::new(scoped), context) {
            self.report(error, LISTENER, Some(context));
            run();
        }
        if once.lock().is_none() {
            return None;
        }
        Some(ran.map(|_| ()).boxed())
    }

    /// Job `index` has its outcome: let the line go on past `MAX_OUTSTANDING`.
    fn delivered(&self, index: usize, fenced: bool) {
        let room = {
            let mut state = self.state.lock();
            if fenced {
                state.last_delivered = index as i64;
            }
            state.outstanding -= 1;
            if state.outstanding < MAX_OUTSTANDING {
                state.room.take()
            } else {
                None
            }
        };
        if let Some((room, _)) = room {
            let _ = room.send(());
        }
    }

    /// Internal: fail with `SessionFailed` when failed, else an error when closing.
    pub fn assert_usable(&self) -> Result<(), AbortReason> {
        self.assert_healthy()?;
        if self.state.lock().closing.is_some() {
            return Err(error("Session is closed"));
        }
        Ok(())
    }

    fn assert_healthy(&self) -> Result<(), AbortReason> {
        match &self.state.lock().failure {
            Some(failure) => Err(session_failed(failure.clone())),
            None => Ok(()),
        }
    }
}

/// Clears the job on the line once its line part ends, also when its future is dropped.
struct CurrentGuard<'a> {
    session: &'a SessionImpl,
    job: &'a Arc<Job>,
}

impl Drop for CurrentGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.session.state.lock();
        if state
            .current
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, self.job))
        {
            state.current = None;
        }
    }
}

/// A job's outcome as its caller gets it: its result, or the panic of its work, which resumes in the caller.
type Delivered<T> = Result<Result<T, AbortReason>, Box<dyn std::any::Any + Send>>;

/// Hand a delivery to the caller; without one (the job's task ended before its outcome), the caller waits forever, as
/// nothing settles upstream's promise.
fn send_delivery<T>(
    deliver: &Mutex<Option<oneshot::Sender<Delivered<T>>>>,
    delivery: Option<Delivered<T>>,
) {
    let sender = deliver.lock().take();
    if let (Some(sender), Some(delivery)) = (sender, delivery) {
        let _ = sender.send(delivery);
    }
}

/// `fence.then(() => outcome)`, made as the task that runs this is spawned: settles in the microtask upstream's
/// promise does. Its reaction to `fence` runs in the task's first poll, a microtask after the spawn, or once `fence`
/// settles. It returns `outcome`, a thenable: `NewPromiseResolveThenableJob` runs a microtask later, and the reaction
/// that settles the promise a microtask after both it ran and `outcome` settled (`core_thread::promise`).
async fn fence_then_outcome(fence: Signal, outcome: Signal) {
    fence.await;
    crate::session::core_thread::microtask().await;
    crate::session::core_thread::promise(outcome).await;
}

/// A job whose task ends before its outcome is settled (a runtime shutting down): its count of outstanding jobs is
/// given back and what waited for its end runs.
struct JobGuard {
    session: Arc<SessionImpl>,
    job: Arc<Job>,
    counted: bool,
}

impl Drop for JobGuard {
    fn drop(&mut self) {
        if self.counted {
            self.session.delivered(self.job.index, false);
            self.session.ended(&self.job);
        }
    }
}

/// What a document observation follows (`#observeDocument`), behind a mutex never held across a call out.
struct Follow {
    incarnation: Option<DocumentId>,
    value: Option<JsonObject>,
    version: u32,
    unpin: Unpin,
    unsubscribe_commit: Option<Detach>,
    unsubscribe_close: Option<Detach>,
    /// The Session, while attached, as upstream's detach closes over it: an observer someone references keeps its
    /// Session alive until it detaches. The cycle through the Session's listeners exists only until then.
    session: Option<KeepAlive>,
    attached: bool,
}

/// The transaction host of a Session (`#host`).
struct SessionTransactionHost {
    session: Weak<SessionImpl>,
    gated: Arc<GatedStorage>,
    now: SessionClock,
}

impl SessionTransactionHost {
    fn session(&self) -> Result<Arc<SessionImpl>, AbortReason> {
        self.session
            .upgrade()
            .ok_or_else(|| error("Session is closed"))
    }
}

#[async_trait]
impl TransactionHost for SessionTransactionHost {
    fn storage(&self) -> Arc<dyn Storage> {
        self.gated.clone()
    }

    fn touch(&self, key: &str) -> Option<TouchGate> {
        self.session.upgrade()?.touch(key)
    }

    fn now(&self) -> Result<f64, AbortReason> {
        (self.now)()
    }

    fn cached(&self, address_id: &str) -> Option<Arc<LoadedDocument>> {
        let session = self.session.upgrade()?;
        let cached = session.state.lock().documents.get(address_id).cloned();
        if cached.is_some() {
            session.touch_document(address_id);
        }
        cached
    }

    async fn load(
        &self,
        definition: &Arc<AnyDocDefinition>,
        address_id: &str,
        address: &DocumentAddress,
        context: &Context,
    ) -> Result<Option<Arc<LoadedDocument>>, AbortReason> {
        self.session()?
            .load_document(definition, address_id, address, context)
            .await
    }

    fn install(&self, document: Arc<LoadedDocument>) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let address_id = document.address_id.clone();
        session
            .state
            .lock()
            .documents
            .insert(address_id.clone(), document);
        session.touch_document(&address_id);
    }

    fn evict(&self, address_id: &str, record_id: DocumentId) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let mut state = session.state.lock();
        if state
            .documents
            .get(address_id)
            .is_some_and(|document| document.record.id == record_id)
        {
            SessionImpl::drop_document(&mut state, address_id);
        }
    }

    async fn conversation_created(
        &self,
        tx: &Transaction,
        record: &ConversationRecord,
    ) -> Result<(), AbortReason> {
        self.session()?.conversation_created(tx, record).await
    }

    async fn latest_entry_id(
        &self,
        conversation_id: ConversationId,
        context: &Context,
    ) -> Result<Option<EntryId>, AbortReason> {
        self.session()?
            .latest_entry_id(conversation_id, context)
            .await
    }

    fn task_documents(&self, task_id: TaskId) -> Option<Vec<DocumentRecord>> {
        let session = self.session.upgrade()?;
        let state = session.state.lock();
        state
            .task_documents
            .get(&task_id)
            .map(|documents| documents.values().cloned().collect())
    }

    async fn latest_head_marker(
        &self,
        conversation_id: ConversationId,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        Ok(self
            .session()?
            .latest_head_marker(conversation_id, None, context)
            .await?
            .map(|marker| (*marker).clone()))
    }
}

/// The writer host of a Session.
struct SessionWriterHost {
    session: Weak<SessionImpl>,
    storage: Arc<GuardedStorage>,
    cached: Option<Arc<CachedStorage>>,
    tails: Option<Arc<ConversationTails>>,
}

#[async_trait]
impl WriterHost for SessionWriterHost {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.storage.commit(batches, receive, context).await
    }

    fn stored(&self, writes: &[StorageWrite]) {
        if let Some(cached) = &self.cached {
            cached.published(writes);
        }
        if let Some(tails) = &self.tails {
            tails.apply(writes);
        }
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        context: &Context,
    ) -> Option<BoxFuture<'static, ()>> {
        match self.session.upgrade() {
            Some(session) => session.publishing(publish, context),
            None => {
                publish();
                None
            }
        }
    }

    fn failure(&self) -> Option<AbortReason> {
        self.session.upgrade()?.failure()
    }

    fn fail(&self, error: AbortReason, at: usize, own: &[usize]) {
        if let Some(session) = self.session.upgrade() {
            session.fail(error, None, Some(at), Some(own));
        }
    }

    fn report(&self, error: AbortReason, context: &Context) {
        if let Some(session) = self.session.upgrade() {
            session.report(error, LISTENER, Some(context));
        }
    }
}

impl DocumentReader for SessionImpl {
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [token, context] => DocumentReader::snapshot(&*this, &token, args, &context));
        self.snapshot_impl(token, args, context)
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [token, context] => DocumentReader::snapshot_as_of(&*this, &token, args, at, &context));
        self.snapshot_as_of_impl(token, args, at, context)
    }
}

impl DocumentObserver for SessionImpl {
    fn watch_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [token, context] => DocumentObserver::watch_doc(&*this, &token, args, &context));
        self.watch_doc_impl(token, args, context)
    }
}

impl Session for SessionImpl {
    fn commit<T: Send + 'static>(
        &self,
        change: CommitChangeFn<'static, T>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<T, AbortReason>> {
        let change: CommitWithFn<'static, T> = Box::new(move |tx: &Transaction| change(tx));
        self.commit_with(change, context, None, options)
    }

    fn close(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [context] => Session::close(&*this, &context));
        let closing = self.begin_close(context);
        let context = context.clone();
        async move { await_with_context(closing, &context).await }.boxed()
    }

    fn closed(&self) -> BoxFuture<'static, SessionEnd> {
        self.closed_future()
    }

    fn observe_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        observer: Arc<dyn Observer<JsonObject>>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Observation<JsonObject>>, AbortReason>> {
        crate::off_core!(self.core(), this = self.arc(), [token, context] => Session::observe_doc(&*this, &token, args, observer, &context));
        self.observe_doc_impl(token, args, observer, context)
    }

    fn observe_commits(&self, observer: Arc<dyn CommitObserver>) -> CommitObservation {
        crate::off_core_sync!(self.core(), this = self.arc(), [] => Session::observe_commits(&*this, observer));
        match self.try_observe_commits(observer.clone()) {
            Ok(observation) => observation,
            Err(error) => {
                if let Err(error) = observer.end(WatchEnd::Failed { error }) {
                    self.report(error, LISTENER, None);
                }
                CommitObservation {
                    detach: Arc::new(|| {}),
                }
            }
        }
    }

    fn subscribe_close(&self, listener: Box<CloseListener>) -> Detach {
        crate::off_core_sync!(self.core(), this = self.arc(), [] => Session::subscribe_close(&*this, listener));
        self.try_subscribe_close(Arc::from(listener))
            .unwrap_or_else(|_| Arc::new(|| {}))
    }
}

/// Run a host callback that must not fail its caller: its `Err`, the callback's throw, goes to `on_error`.
pub fn contained(
    callback: impl FnOnce() -> Result<(), AbortReason>,
    on_error: impl FnOnce(AbortReason),
) {
    if let Err(error) = callback() {
        on_error(error);
    }
}

/// A synchronous observer as Durable attaches it: `Observer` (`advance` gets a `WatchCall`) or `CommitObserver`.
/// `advance` may return work it goes on with, as upstream's may return a promise.
pub trait SyncObserver<A>: Send + Sync {
    fn advance(&self, call: &A, context: &Context) -> ObserverAdvance;
    fn end(&self, end: WatchEnd) -> Result<(), AbortReason>;
}

/// A `CommitObserver` as a [`SyncObserver`].
struct CommitObserverAdapter(Arc<dyn CommitObserver>);

impl SyncObserver<CommitPublication> for CommitObserverAdapter {
    fn advance(&self, call: &CommitPublication, context: &Context) -> ObserverAdvance {
        self.0.advance(call, context)
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        self.0.end(end)
    }
}

/// A document `Observer` as a [`SyncObserver`].
struct DocumentObserverAdapter(Arc<dyn Observer<JsonObject>>);

impl SyncObserver<WatchCall<JsonObject>> for DocumentObserverAdapter {
    fn advance(&self, call: &WatchCall<JsonObject>, context: &Context) -> ObserverAdvance {
        self.0.advance(call.clone(), context)
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        self.0.end(end)
    }
}

/// Where a guarded observer reports a throw. It must not keep the Session alive (see [`SessionImpl::guard_report`]):
/// the work an observer's `advance` returned holds it until it settles, on the Session's own core. What keeps the
/// Session alive while the observer is attached is the guard's `detach`.
pub type GuardReport = Arc<dyn Fn(AbortReason, Option<&Context>) + Send + Sync>;

struct Attached<A> {
    observer: Arc<dyn SyncObserver<A>>,
    detach: Box<dyn FnOnce() + Send>,
    report: GuardReport,
}

/// What a guarded observer is attached with, until it detaches or ends; the work its `advance` returned holds it weakly
/// and detaches it after the fact when it fails.
type AttachedSlot<A> = Arc<Mutex<Option<Attached<A>>>>;

/// A guarded observer (`guard_observer()`) with its observation's detach.
pub struct GuardedObserver<A> {
    attached: AttachedSlot<A>,
}

/// Detach from the source once, and hand back what it was attached with.
fn release<A>(
    attached: &Mutex<Option<Attached<A>>>,
) -> Option<(Arc<dyn SyncObserver<A>>, GuardReport)> {
    let released = attached.lock().take()?;
    (released.detach)();
    Some((released.observer, released.report))
}

/// Report a throw of the observer's `advance`, then detach and end it, unless that happened meanwhile (or, for work it
/// returned, the guard is gone).
fn fault<A>(
    attached: Option<&Mutex<Option<Attached<A>>>>,
    report: &GuardReport,
    error: AbortReason,
    context: &Context,
) {
    report(error.clone(), Some(context));
    if let Some((observer, report)) = attached.and_then(release) {
        let end = WatchEnd::ListenerError {
            error: to_error(error),
        };
        contained(|| observer.end(end), |error| report(error, None));
    }
}

impl<A: 'static> GuardedObserver<A> {
    pub fn advance(&self, call: &A, context: &Context) {
        let current = {
            let attached = self.attached.lock();
            attached
                .as_ref()
                .map(|attached| (attached.observer.clone(), attached.report.clone()))
        };
        let Some((observer, report)) = current else {
            return;
        };
        match observer.advance(call, context) {
            Ok(None) => {}
            // Work the observer goes on with, as upstream's returned promise: a failure is its throw, after the fact,
            // reported with this call's context once it happens. Nothing waits for it. It runs on the Session's core,
            // so it holds nothing that keeps the Session alive: the guard's slot weakly, the report (which holds the
            // Session weakly) and not the observer, which `release` hands back. A Session dropped while it is pending
            // stops its core, which drops it, as upstream's unsettled promise is collected with the Session.
            Ok(Some(work)) => {
                let attached = Arc::downgrade(&self.attached);
                let context = context.clone();
                drop(spawn_on_core(async move {
                    if let Err(error) = work.await {
                        fault(attached.upgrade().as_deref(), &report, error, &context);
                    }
                }));
            }
            Err(error) => fault(Some(&self.attached), &report, error, context),
        }
    }

    pub fn end(&self, end: WatchEnd) {
        if let Some((observer, report)) = release(&self.attached) {
            contained(|| observer.end(end), |error| report(error, None));
        }
    }

    pub fn detach(&self) {
        release(&self.attached);
    }
}

/// `observer`, a host's, behind the rule for observers that run at a commit's publication: one that throws is
/// reported through `report`, detached, and ended `listener_error`, so the throw never reaches `adopt`; nothing
/// reaches it after its detach or end, and from then on the guard references neither it nor its source. `detach` is
/// the source's; the returned `detach()` is the observation's.
pub fn guard_observer<A>(
    observer: Arc<dyn SyncObserver<A>>,
    detach: Box<dyn FnOnce() + Send>,
    report: GuardReport,
) -> GuardedObserver<A> {
    GuardedObserver {
        attached: Arc::new(Mutex::new(Some(Attached {
            observer,
            detach,
            report,
        }))),
    }
}

/// A listener's throw as the error a `listener_error` end carries, as Chord's watch makes it.
fn to_error(error: AbortReason) -> AbortReason {
    if error.is_error() {
        return error;
    }
    AbortReason::error(PlainError {
        message: error.to_string(),
    })
}

/// The end of an observer whose source closed.
pub const ENDED: WatchEnd = WatchEnd::Ended;

/// How a Session's close ends what follows it, made once per close.
#[derive(Debug, Clone)]
pub struct CloseEnds {
    pub watch: WatchEnd,
    pub observer: WatchEnd,
}

/// How a Session's close ends what follows it (decision "Slice 8 S1"), made once per close: an app's watch `ended`;
/// a synchronous observer (an adapter following the Session, which may open it again) `failed` with "session
/// closed", so it follows the next Session; `ended` stays for an observed owner that ended (a task document's task).
/// A failed Session ends both `failed` with its error.
pub fn close_ends(failure: Option<&AbortReason>) -> CloseEnds {
    if let Some(error) = failure {
        let failed = WatchEnd::Failed {
            error: error.clone(),
        };
        return CloseEnds {
            watch: failed.clone(),
            observer: failed,
        };
    }
    CloseEnds {
        watch: ENDED,
        observer: WatchEnd::Failed {
            error: error("session closed"),
        },
    }
}

/// What follows a document address (`#observeDocument`'s `O`): a watch, or a guarded observer.
pub trait DocumentFollower: Send + Sync {
    fn advance(&self, call: WatchCall<JsonObject>, context: &Context);
    fn end(&self, end: WatchEnd);
    /// Whether it is a watch (`instanceof Watch`).
    fn is_watch(&self) -> bool;
}

impl DocumentFollower for Watch<JsonObject> {
    fn advance(&self, call: WatchCall<JsonObject>, context: &Context) {
        Watch::advance(self, call, context);
    }

    fn end(&self, end: WatchEnd) {
        Watch::end(self, end);
    }

    fn is_watch(&self) -> bool {
        true
    }
}

impl DocumentFollower for GuardedObserver<WatchCall<JsonObject>> {
    fn advance(&self, call: WatchCall<JsonObject>, context: &Context) {
        GuardedObserver::advance(self, &call, context);
    }

    fn end(&self, end: WatchEnd) {
        GuardedObserver::end(self, end);
    }

    fn is_watch(&self) -> bool {
        false
    }
}

/// The end `ends` give `follower`: a watch's, or an observer's.
pub fn close_end_of(follower: &dyn DocumentFollower, ends: &CloseEnds) -> WatchEnd {
    if follower.is_watch() {
        ends.watch.clone()
    } else {
        ends.observer.clone()
    }
}

/// The `Observation` of a guarded observer attached at `value`.
pub fn observation<T>(
    value: T,
    guarded: Arc<GuardedObserver<WatchCall<JsonObject>>>,
) -> Observation<T> {
    Observation {
        value,
        detach: detach_here(Arc::new(move || guarded.detach())),
    }
}

/// A document watch over its source's detach and report, delivering on the Session's core (`spawn`).
fn create_watch(
    value: JsonObject,
    detach: Detach,
    report: Arc<dyn Fn(AbortReason) + Send + Sync>,
    spawn: chord::watch::Spawn,
) -> Arc<Watch<JsonObject>> {
    Arc::new(Watch::with_spawn(
        value,
        move || detach(),
        move |error| report(error),
        spawn,
    ))
}

/// Undo a watch attached while its acquisition was aborted.
fn abort_watch(watch: &Arc<Watch<JsonObject>>) {
    watch.abort();
}

/// Undo an observation attached while its attachment was cancelled.
fn detach_observation(attached: &Observation<JsonObject>) {
    attached.detach();
}

/// A task document's watch delivers the retirement that ends its task, then ends.
fn end_watch(watch: &Watch<JsonObject>) {
    watch.end_after_delivery();
}

/// A task document's observer ends right after the retirement that ends its task.
fn end_guarded(guarded: &GuardedObserver<WatchCall<JsonObject>>) {
    guarded.end(ENDED);
}

/// Whether `record` is an incarnation at `address`.
fn at_address(record: &DocumentRecord, address: &DocumentAddress) -> bool {
    if record.kind != address.kind || record.key != address.key {
        return false;
    }
    match record.scope {
        DocumentScope::Session => matches!(address.scope, DocumentScope::Session),
        DocumentScope::Conversation { conversation_id } => matches!(
            address.scope,
            DocumentScope::Conversation { conversation_id: other } if other == conversation_id
        ),
        DocumentScope::Task { task_id } => matches!(
            address.scope,
            DocumentScope::Task { task_id: other } if other == task_id
        ),
    }
}

/// The address of a document record: its kind, scope and key.
fn record_address(record: &DocumentRecord) -> DocumentAddress {
    DocumentAddress {
        kind: record.kind.clone(),
        scope: record.scope,
        key: record.key.clone(),
    }
}

/// The record of a document change.
fn change_record(change: &DocumentCommitChange) -> &DocumentRecord {
    match change {
        DocumentCommitChange::Change { record, .. }
        | DocumentCommitChange::Retire { record, .. }
        | DocumentCommitChange::Copy { record, .. } => record,
    }
}

fn cancellation_error(signal: &AbortSignal) -> AbortReason {
    match signal.reason() {
        Some(reason) if reason.is_error() => reason,
        _ => AbortReason::error(DomException::new("The operation was aborted", "AbortError")),
    }
}

/// Largest integer JavaScript represents exactly, `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// The Session's Storage behind its failure guard; every component of the Session reads and writes through it. Before
/// a call, a failed Session gets `SessionFailed` without reaching the backend. A call that fails fails the Session and
/// returns the backend's error, unless it is a `StorageRequestError` or a read whose caller's context was aborted:
/// neither says the Storage is broken. A read of an identity no backend can keep is refused as such before the
/// backend, where it could match another record or fail the Session. `close()` always reaches the backend, so a
/// failed Session still closes it.
struct GuardedStorage {
    storage: Arc<dyn Storage>,
    latch: Weak<SessionImpl>,
    /// Backend calls underway, also those off the Session line, which close waits for before it closes the backend.
    underway: AtomicUsize,
    settled: tokio::sync::Notify,
    closing: AtomicBool,
}

/// Counts a backend call underway until it settles.
struct Underway<'a>(&'a GuardedStorage);

impl Drop for Underway<'_> {
    fn drop(&mut self) {
        if self.0.underway.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.settled.notify_waiters();
        }
    }
}

impl GuardedStorage {
    fn new(storage: Arc<dyn Storage>, latch: Weak<SessionImpl>) -> Self {
        Self {
            storage,
            latch,
            underway: AtomicUsize::new(0),
            settled: tokio::sync::Notify::new(),
            closing: AtomicBool::new(false),
        }
    }

    fn failure(&self) -> Option<AbortReason> {
        self.latch.upgrade()?.failure()
    }

    fn begin(&self) -> Result<Underway<'_>, AbortReason> {
        self.assert_healthy()?;
        if self.closing.load(Ordering::SeqCst) {
            return Err(error("Session is closed"));
        }
        self.underway.fetch_add(1, Ordering::SeqCst);
        Ok(Underway(self))
    }

    /// Run one backend call under the guard. `read` is a read's context; `commit()` and `mint_id()` pass none, so
    /// nothing exempts their errors. A call still underway when another fails the Session ends with `SessionFailed`
    /// too, whatever it returns: nothing it read or wrote is used.
    async fn call<T>(
        &self,
        read: Option<&Context>,
        run: impl Future<Output = Result<T, AbortReason>>,
    ) -> Result<T, AbortReason> {
        let called = self.call_body(read, run).await;
        crate::session::core_thread::microtask().await;
        called
    }

    async fn call_body<T>(
        &self,
        read: Option<&Context>,
        run: impl Future<Output = Result<T, AbortReason>>,
    ) -> Result<T, AbortReason> {
        let underway = self.begin()?;
        // `const call = (async () => run())()` adopts the backend's promise, `result = await call` resumes a microtask
        // after that settled (`adopted`), and the caller's own `await` of `#call()` one more, also when the backend
        // settled at once (MemoryStorage). `returned` stands for the backend's async function.
        let result =
            crate::session::core_thread::adopted(crate::session::core_thread::returned(run)).await;
        drop(underway);
        match result {
            Ok(result) => {
                self.assert_healthy()?;
                Ok(result)
            }
            Err(failure) => {
                self.assert_healthy()?;
                // An invalid read, or one its caller cancelled, says nothing about the Storage; it fails that call
                // only.
                let exempt = read.is_some_and(|read| {
                    failure.downcast_ref::<StorageRequestError>().is_some()
                        || read.abort_signal().is_some_and(AbortSignal::aborted)
                });
                if !exempt && let Some(session) = self.latch.upgrade() {
                    session.fail(failure.clone(), None, None, None);
                }
                Err(failure)
            }
        }
    }

    fn assert_healthy(&self) -> Result<(), AbortReason> {
        match self.failure() {
            Some(failure) => Err(session_failed(failure)),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl Storage for GuardedStorage {
    /// Guarded like every call, but its outcome is the Session writer's to judge: it publishes the batches received
    /// first, then fails the Session for a refusal or a rejection, and for a Session that failed meanwhile.
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let _underway = self.begin()?;
        // `const call = (async () => this.#storage.commit(...))()`: the arrow's promise adopts the backend's. A job calls
        // its `then`, which waits for a backend that has not settled by then (`promise`), and the reaction resolves the
        // arrow's promise a job after the backend settled. Then `return await call`, one more.
        let result =
            crate::session::core_thread::promise(self.storage.commit(batches, receive, context))
                .await;
        crate::session::core_thread::microtask().await;
        crate::session::core_thread::microtask().await;
        result
    }

    /// The backend's own scope for a publication (`Storage::publishing`); not a call to guard.
    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        context: &Context,
    ) -> Result<(), AbortReason> {
        scope_of(&*self.storage, publish, context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.call(None, self.storage.mint_id()).await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.call(Some(context), self.storage.conversation(id, context))
            .await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.call(
            Some(context),
            self.storage
                .scan_conversations(query, limit, cursor, context),
        )
        .await
    }

    async fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.call(Some(context), self.storage.entry(id, context))
            .await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.call(
            Some(context),
            self.storage.entry_in(conversation_id, id, context),
        )
        .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.call(
            Some(context),
            self.storage
                .find_latest_head_marker(conversation_id, at_or_before_entry_id, context),
        )
        .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.call(
            Some(context),
            self.storage.scan_entries(query, limit, cursor, context),
        )
        .await
    }

    async fn task(&self, id: TaskId, context: &Context) -> Result<Option<TaskRecord>, AbortReason> {
        self.call(Some(context), self.storage.task(id, context))
            .await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.call(Some(context), async {
            check_read_identity(Identity::TaskKind, query.kind.as_deref())?;
            self.storage.scan_tasks(query, limit, cursor, context).await
        })
        .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.call(Some(context), self.storage.submission(id, context))
            .await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.call(
            Some(context),
            self.storage.scan_submissions(query, limit, cursor, context),
        )
        .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.call(Some(context), async {
            check_read_identity(Identity::RequestId, Some(request_id))?;
            self.storage
                .submission_by_request(conversation_id, request_id, context)
                .await
        })
        .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.call(Some(context), async {
            check_read_identity(Identity::DocumentKind, Some(&address.kind))?;
            // The key as `resolve_address` stores it; a Rust string is well-formed already.
            check_read_identity(Identity::DocumentKey, address.key.as_deref())?;
            self.storage.find_document(address, at, context).await
        })
        .await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.call(Some(context), self.storage.document(id, at, context))
            .await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.call(Some(context), async {
            check_read_identity(Identity::DocumentKind, query.kind.as_deref())?;
            self.storage
                .scan_documents(query, limit, cursor, context)
                .await
        })
        .await
    }

    /// Close the backend once every call underway has settled, so none outlives it or fails after `closed` settles.
    /// New calls are refused from here on: a paged read must not start its next page while the backend closes.
    async fn close(&self, context: &Context) -> Result<(), AbortReason> {
        self.closing.store(true, Ordering::SeqCst);
        loop {
            let settled = self.settled.notified();
            if self.underway.load(Ordering::SeqCst) == 0 {
                break;
            }
            settled.await;
        }
        self.storage.close(context).await
    }
}

/// Refuses a read of an identity no backend can keep (`identity_problem`): an invalid request, failing that read only.
fn check_read_identity(what: Identity, value: Option<&str>) -> Result<(), AbortReason> {
    let Some(value) = value else {
        return Ok(());
    };
    match identity_problem(what, value) {
        Some(problem) => Err(AbortReason::error(StorageRequestError::new(problem))),
        None => Ok(()),
    }
}

/// `new SessionFailed(error)`.
fn session_failed(error: AbortReason) -> AbortReason {
    AbortReason::error(SessionFailed::new(error))
}

/// `new Error(message)`.
fn error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

/// `new TypeError(message)`.
fn type_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(TypeError {
        message: message.into(),
    })
}

/// What `materializeDocument` and `checkRecordVersion` throw.
fn document_error(failure: DocumentError) -> AbortReason {
    match failure {
        DocumentError::Type(failure) => AbortReason::error(failure),
        DocumentError::Version(message) => error(message),
        DocumentError::Migrate(reason) => reason,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::documents::define_doc;
    use crate::errors::error_message;
    use crate::session::core_thread::{eventually, eventually_async, steady};
    use crate::storage::memory::MemoryStorage;
    use crate::types::{
        CommitResult, CommonDocDefinition, DocDefinition, DocumentFork, DocumentHistory,
        DocumentSemantics, EntryDraft, ROOT_CONVERSATION_ID,
    };
    use chord::delta::Json;
    use pretty_assertions::assert_eq;
    use std::marker::PhantomData;
    use std::time::Duration;

    /// A commit callback over the concrete transaction, with the closure's lifetimes inferred.
    fn change<T, F>(f: F) -> CommitWithFn<'static, T>
    where
        F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>>
            + Send
            + 'static,
    {
        Box::new(f)
    }

    fn context() -> Context {
        BACKGROUND_CONTEXT.clone()
    }

    fn notes() -> AnyDocToken {
        let token = define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                kind: "notes".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
            initial: Arc::new(|| Ok(Json::from(serde_json::json!({ "items": [] })))),
            _value: PhantomData,
        })
        .unwrap();
        AnyDocToken {
            definition: token.definition,
        }
    }

    fn root_args() -> DocArgs {
        DocArgs::owned(ROOT_CONVERSATION_ID)
    }

    fn items(values: &[&str]) -> Json {
        Json::from(serde_json::json!({ "items": values }))
    }

    /// A Session over a fresh `MemoryStorage`, with the root conversation and its `notes` document created.
    async fn session_with_root() -> (Arc<MemoryStorage>, Arc<SessionImpl>) {
        session_with_root_using(CreateSessionOptions::default()).await
    }

    /// A host `setTimer` that drops background timers, so no eviction timer keeps the Session alive, and arms
    /// foreground ones on the test's runtime ([`test_timer`]).
    fn no_eviction_timer() -> Option<SetTimer> {
        let foreground = test_timer();
        Some(Arc::new(
            move |callback, delay_ms, options: crate::types::SetTimerOptions| {
                if options.background {
                    return Ok(Some(Box::new(|| {}) as crate::types::Disarm));
                }
                foreground(callback, delay_ms, options)
            },
        ))
    }

    /// A host `setTimer` whose timers sleep on the test's runtime, so they follow its paused clock: native timers sleep
    /// on the core's runtime, whose clock a test cannot pause.
    fn test_timer() -> SetTimer {
        crate::timers::timer_on(tokio::runtime::Handle::current())
    }

    /// The Session clock on tokio's clock, which a paused test advances: the clock of the test's runtime, also when
    /// the core thread reads it, as the Session's timers sleep there ([`test_timer`]).
    fn tokio_clock() -> Option<SessionClock> {
        let runtime = tokio::runtime::Handle::current();
        let start = tokio::time::Instant::now();
        Some(Arc::new(move || {
            let _runtime = runtime.enter();
            Ok(start.elapsed().as_secs_f64() * 1000.0)
        }))
    }

    /// `session_with_root()` with `options`.
    async fn session_with_root_using(
        options: CreateSessionOptions,
    ) -> (Arc<MemoryStorage>, Arc<SessionImpl>) {
        let memory = Arc::new(MemoryStorage::new());
        let session = create_session(memory.clone(), Some(options));
        session
            .commit_with(
                change(|tx| {
                    async move {
                        tx.create_root_conversation().await?;
                        tx.doc(&notes(), root_args(), None).await?;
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
        (memory, session)
    }

    /// Append an entry of `kind` to the root conversation in one commit.
    fn append(
        session: &SessionImpl,
        kind: &'static str,
    ) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
        session.commit_with(
            change(move |tx| {
                async move {
                    tx.append_entry(ROOT_CONVERSATION_ID, EntryDraft::new(kind))
                        .await
                }
                .boxed()
            }),
            &context(),
            None,
            None,
        )
    }

    /// Push `item` to the root conversation's `notes`, with `options`.
    pub(crate) fn push_note(
        session: &SessionImpl,
        item: &'static str,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        session.commit_with(
            change(move |tx| {
                async move {
                    let draft = tx.doc(&notes(), root_args(), None).await?;
                    draft
                        .at("items")
                        .map_err(AbortReason::error)?
                        .push([Json::from(item)])
                        .map_err(AbortReason::error)?;
                    Ok(())
                }
                .boxed()
            }),
            &context(),
            None,
            options,
        )
    }

    /// The current value of the root conversation's `notes` as Storage has it.
    async fn stored_notes(memory: &MemoryStorage) -> Json {
        let address = DocumentAddress {
            kind: "notes".to_owned(),
            scope: DocumentScope::Conversation {
                conversation_id: ROOT_CONVERSATION_ID,
            },
            key: None,
        };
        let record = memory
            .find_document(&address, DocumentPoint::Current, &context())
            .await
            .unwrap()
            .unwrap();
        memory
            .document(record.id, DocumentPoint::Current, &context())
            .await
            .unwrap()
            .unwrap()
            .value
    }

    async fn root_entry_kinds(memory: &MemoryStorage) -> Vec<String> {
        let mut query = EntryQuery::new(ROOT_CONVERSATION_ID);
        query.order = Some(crate::types::ScanOrder::Ascending);
        memory
            .scan_entries(&query, 100, None, &context())
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|entry| entry.kind)
            .collect()
    }

    /// Records what a commit observer gets.
    #[derive(Default)]
    struct Commits {
        seqs: Mutex<Vec<Seq>>,
        ends: Mutex<Vec<WatchEnd>>,
        fail: AtomicBool,
    }

    impl CommitObserver for Commits {
        fn advance(
            &self,
            publication: &CommitPublication,
            _context: &Context,
        ) -> crate::types::ObserverAdvance {
            if self.fail.load(Ordering::SeqCst) {
                return Err(error("observer broke"));
            }
            self.seqs.lock().push(publication.seq);
            Ok(None)
        }

        fn end(&self, end: WatchEnd) -> Result<(), pi_js::AbortReason> {
            self.ends.lock().push(end);
            Ok(())
        }
    }

    /// Records reports.
    #[derive(Default)]
    struct Hooks {
        reports: Mutex<Vec<(String, ReportInfo)>>,
    }

    impl SessionHooks for Hooks {
        fn report(&self, error: AbortReason, info: ReportInfo, _context: Option<&Context>) {
            self.reports.lock().push((error_message(&error), info));
        }
    }

    /// Wait until spawned publications and dispatches ran.
    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    /// Upstream (TypeScript run at the pin): a callback that leaves `tx.doc(Late)` unawaited fails its commit on a
    /// `MemoryStorage` nothing gates, whose reads settle at once. The load's `await` of a Storage read always yields,
    /// so the acquisition is still pending when the callback returns: the commit rejects, and the acquisition then
    /// sees the settled transaction.
    #[tokio::test]
    async fn a_doc_left_pending_on_an_ungated_memory_storage_fails_the_commit() {
        let (memory, session) = session_with_root().await;
        let late = AnyDocToken {
            definition: define_doc(DocDefinition::<JsonObject> {
                common: CommonDocDefinition {
                    kind: "test.late".to_owned(),
                    version: 1,
                    migrate: None,
                    checkpoint_when: Arc::new(|_, _, _| Ok(false)),
                },
                semantics: DocumentSemantics::Session,
                initial: Arc::new(|| Ok(Json::from(serde_json::json!({ "count": 0 })))),
                _value: PhantomData,
            })
            .unwrap()
            .definition,
        };
        type Acquisition = BoxFuture<'static, Result<chord::delta::Draft, AbortReason>>;
        let pending: Arc<Mutex<Option<Acquisition>>> = Arc::default();
        let stash = pending.clone();
        let token = late.clone();
        let committed = session
            .commit_with(
                change(move |tx| {
                    async move {
                        *stash.lock() = Some(tx.doc(&token, DocArgs::session(), None));
                        Ok(())
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await;
        assert_eq!(
            error_message(&committed.unwrap_err()),
            "Session commit callback settled before its pending Tx operations"
        );
        let acquisition = pending.lock().take().unwrap();
        assert_eq!(
            error_message(&acquisition.await.unwrap_err()),
            "Transaction has settled"
        );
        // Nothing was written: the document was never created.
        assert!(
            session
                .snapshot(&late, DocArgs::session(), &context())
                .await
                .unwrap()
                .is_none()
        );
        drop(memory);
    }

    /// Upstream (TypeScript run at the pin): a Tx operation started at the call runs to its end on its own. Both
    /// appends wait at conversation 2's unpublished creating commit; the first one started mints first and is written
    /// first, though the callback awaits the second one before it.
    #[tokio::test]
    async fn a_started_tx_operation_runs_on_after_a_held_commit_without_its_caller() {
        let failing = Arc::new(Failing::new());
        let session = create_session(failing.clone(), None);
        session
            .commit_with(
                change(|tx| async move { tx.create_root_conversation().await.map(drop) }.boxed()),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        let release = failing.hold_commits();
        let created = session.commit_with(
            change(|tx| {
                async move {
                    let created = tx
                        .create_conversation(crate::types::ConversationOwnership::Ownerless)
                        .await?;
                    Ok(created.id)
                }
                .boxed()
            }),
            &context(),
            None,
            None,
        );
        let log = Arc::new(Mutex::new(Vec::new()));
        let seen = log.clone();
        let second = session.commit_with(
            change(move |tx| {
                async move {
                    seen.lock().push("second callback runs");
                    let first = tx.append_entry(ConversationId(2), EntryDraft::new("first"));
                    let second = tx
                        .append_entry(ConversationId(2), EntryDraft::new("second"))
                        .await?;
                    Ok(vec![first.await?.id, second.id])
                }
                .boxed()
            }),
            &context(),
            None,
            None,
        );
        let (created, second, ()) = futures::join!(created, second, async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            log.lock().push("releasing");
            let _ = release.send(());
        });
        assert_eq!(created.unwrap(), ConversationId(2));
        assert_eq!(second.unwrap(), vec![EntryId(3), EntryId(4)]);
        assert_eq!(*log.lock(), vec!["second callback runs", "releasing"]);
        let mut query = EntryQuery::new(ConversationId(2));
        query.order = Some(crate::types::ScanOrder::Ascending);
        let written: Vec<(EntryId, String)> = failing
            .memory
            .scan_entries(&query, 100, None, &context())
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|entry| (entry.id, entry.kind))
            .collect();
        assert_eq!(
            written,
            vec![
                (EntryId(3), "first".to_owned()),
                (EntryId(4), "second".to_owned())
            ]
        );
    }

    #[tokio::test]
    async fn commits_run_in_call_order_whatever_the_poll_order() {
        let (memory, session) = session_with_root().await;
        let first = append(&session, "first");
        let second = append(&session, "second");
        // Polled the other way round, the line still runs them in the order they were called.
        let (second, first) = futures::join!(second, first);
        assert!(first.unwrap().id < second.unwrap().id);
        assert_eq!(root_entry_kinds(&memory).await, vec!["first", "second"]);
        assert_eq!(
            session.line_sizes(),
            LineSizes {
                outstanding: 0,
                unpublished: 0,
                reads: 0
            }
        );
    }

    #[tokio::test]
    async fn a_later_commit_resolves_while_an_earlier_one_is_never_polled() {
        let (memory, session) = session_with_root().await;
        let first = append(&session, "first");
        let second = append(&session, "second");
        // The first commit runs on the line although nobody polls it, so the second does not wait for it forever.
        let second = tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("the later commit resolves")
            .unwrap();
        assert_eq!(root_entry_kinds(&memory).await, vec!["first", "second"]);
        let first = first.await.unwrap();
        assert!(first.id < second.id);
    }

    #[tokio::test]
    async fn a_dropped_commit_still_runs_in_line_order() {
        let (memory, session) = session_with_root().await;
        drop(append(&session, "dropped"));
        let read = session.read_on_line(|storage| {
            async move {
                let mut query = EntryQuery::new(ROOT_CONVERSATION_ID);
                query.order = Some(crate::types::ScanOrder::Ascending);
                let page = storage.scan_entries(&query, 100, None, &context()).await?;
                Ok(page.items.len())
            }
            .boxed()
        });
        drop(read);
        drop(session.unload_documents());
        tokio::time::timeout(Duration::from_secs(5), append(&session, "awaited"))
            .await
            .expect("the later commit resolves")
            .unwrap();
        assert_eq!(root_entry_kinds(&memory).await, vec!["dropped", "awaited"]);
        settle().await;
        assert_eq!(session.document_cache_sizes().cached, 0);
        assert_eq!(
            session.line_sizes(),
            LineSizes {
                outstanding: 0,
                unpublished: 0,
                reads: 0
            }
        );
    }

    /// Append an entry of `kind` to the root conversation through the `Session` trait.
    fn append_through_trait(
        session: &SessionImpl,
        kind: &'static str,
    ) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
        Session::commit(
            session,
            Box::new(move |tx: &dyn Tx| {
                async move {
                    tx.append_entry(ROOT_CONVERSATION_ID, EntryDraft::new(kind))
                        .await
                }
                .boxed()
            }),
            &context(),
            None,
        )
    }

    #[tokio::test]
    async fn trait_commits_run_in_call_order_whatever_the_poll_order() {
        let (memory, session) = session_with_root().await;
        let first = append_through_trait(&session, "first");
        let second = append_through_trait(&session, "second");
        let second = second.await.unwrap();
        let first = first.await.unwrap();
        assert!(first.id < second.id);
        assert_eq!(root_entry_kinds(&memory).await, vec!["first", "second"]);
    }

    #[tokio::test]
    async fn trait_close_seals_admission_at_the_call() {
        let (_memory, session) = session_with_root().await;
        drop(Session::close(&*session, &context()));
        let refused = append(&session, "late").await.unwrap_err();
        assert_eq!(error_message(&refused), "Session is closed");
        assert!(matches!(session.closed_future().await, SessionEnd::Closed));
    }

    #[tokio::test]
    async fn observers_get_stored_commits_in_seq_order() {
        let (_memory, session) = session_with_root().await;
        let commits = Arc::new(Commits::default());
        let observed = Arc::new(Mutex::new(Vec::new()));
        session.try_observe_commits(commits.clone()).unwrap();
        let own = observed.clone();
        session
            .follow_commits(Arc::new(move |publication, _| {
                if let ObservedCommit::Stored { seq, changes } = publication {
                    own.lock().push((*seq, changes.len()));
                }
                Ok(())
            }))
            .unwrap();
        let (a, b, c) = futures::join!(
            append(&session, "a"),
            append(&session, "b"),
            append(&session, "c")
        );
        a.unwrap();
        b.unwrap();
        c.unwrap();
        settle().await;
        let seqs = commits.seqs.lock().clone();
        assert_eq!(seqs.len(), 3);
        assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]));
        let own: Vec<Seq> = observed.lock().iter().map(|(seq, _)| *seq).collect();
        assert_eq!(own, seqs);
        // Each commit appended one entry.
        assert!(observed.lock().iter().all(|(_, changes)| *changes == 1));
        session.close(&context()).await.unwrap();
        assert_eq!(commits.ends.lock().len(), 1);
        let WatchEnd::Failed { error } = &commits.ends.lock()[0] else {
            panic!("a commit observer ends failed at close");
        };
        assert_eq!(error_message(error), "session closed");
    }

    #[tokio::test]
    async fn a_throwing_commit_observer_is_reported_detached_and_ended() {
        let (_memory, session) = session_with_root().await;
        let hooks = Arc::new(Hooks::default());
        let dyn_hooks: Arc<dyn SessionHooks> = hooks.clone();
        session.set_hooks(Arc::downgrade(&dyn_hooks));
        let commits = Arc::new(Commits::default());
        commits.fail.store(true, Ordering::SeqCst);
        session.try_observe_commits(commits.clone()).unwrap();
        append(&session, "a").await.unwrap();
        settle().await;
        append(&session, "b").await.unwrap();
        settle().await;
        let ends = commits.ends.lock().clone();
        assert_eq!(ends.len(), 1);
        let WatchEnd::ListenerError { error } = &ends[0] else {
            panic!("expected listener_error, got {ends:?}");
        };
        assert_eq!(error_message(error), "observer broke");
        assert!(session.state.lock().commit_listeners.is_empty());
        assert_eq!(
            hooks.reports.lock().clone(),
            vec![("observer broke".to_owned(), ReportInfo::ListenerError)]
        );
    }

    /// A commit observer whose `advance` returns work for its first publication, which fails once `fail` is sent.
    struct Deferring {
        seqs: Mutex<Vec<Seq>>,
        ends: Mutex<Vec<WatchEnd>>,
        contexts: Mutex<Vec<Context>>,
        work: Mutex<Option<oneshot::Receiver<AbortReason>>>,
    }

    impl CommitObserver for Deferring {
        fn advance(
            &self,
            publication: &CommitPublication,
            context: &Context,
        ) -> crate::types::ObserverAdvance {
            self.seqs.lock().push(publication.seq);
            self.contexts.lock().push(context.clone());
            let Some(failed) = self.work.lock().take() else {
                return Ok(None);
            };
            Ok(Some(
                async move {
                    match failed.await {
                        Ok(error) => Err(error),
                        Err(oneshot::Canceled) => Ok(()),
                    }
                }
                .boxed(),
            ))
        }

        fn end(&self, end: WatchEnd) -> Result<(), pi_js::AbortReason> {
            self.ends.lock().push(end);
            Ok(())
        }
    }

    /// Records reports with their contexts.
    #[derive(Default)]
    struct ContextHooks {
        reports: Mutex<Vec<(String, ReportInfo, Option<Context>)>>,
    }

    impl SessionHooks for ContextHooks {
        fn report(&self, error: AbortReason, info: ReportInfo, context: Option<&Context>) {
            self.reports
                .lock()
                .push((error_message(&error), info, context.cloned()));
        }
    }

    #[tokio::test]
    async fn a_commit_observer_whose_work_fails_is_reported_then_and_gets_commits_until_then() {
        let (_memory, session) = session_with_root().await;
        let hooks = Arc::new(ContextHooks::default());
        let dyn_hooks: Arc<dyn SessionHooks> = hooks.clone();
        session.set_hooks(Arc::downgrade(&dyn_hooks));
        let (fail, failed) = oneshot::channel();
        let observer = Arc::new(Deferring {
            seqs: Mutex::new(Vec::new()),
            ends: Mutex::new(Vec::new()),
            contexts: Mutex::new(Vec::new()),
            work: Mutex::new(Some(failed)),
        });
        session.try_observe_commits(observer.clone()).unwrap();
        append(&session, "a").await.unwrap();
        settle().await;
        append(&session, "b").await.unwrap();
        settle().await;
        // The work is pending: nothing is reported, and the observer stays attached and gets the next commit.
        assert!(hooks.reports.lock().is_empty());
        assert_eq!(observer.seqs.lock().len(), 2);
        assert!(observer.ends.lock().is_empty());
        fail.send(error("work broke")).unwrap();
        settle().await;
        append(&session, "c").await.unwrap();
        settle().await;
        assert_eq!(observer.seqs.lock().len(), 2);
        let reports = hooks.reports.lock().clone();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].0, "work broke");
        assert_eq!(reports[0].1, ReportInfo::ListenerError);
        // Reported with the context of the publication whose `advance` returned the work.
        let first_context = observer.contexts.lock()[0].clone();
        assert!(reports[0].2.as_ref().unwrap().ptr_eq(&first_context));
        let ends = observer.ends.lock().clone();
        assert_eq!(ends.len(), 1);
        let WatchEnd::ListenerError { error } = &ends[0] else {
            panic!("expected listener_error, got {ends:?}");
        };
        assert_eq!(error_message(error), "work broke");
        assert!(session.state.lock().commit_listeners.is_empty());
    }

    /// An `Observer` whose `advance` returns work for its first call, which fails with what `fail` sends; it counts
    /// its calls and keeps its ends, and tells `ended` once it ended.
    pub(crate) struct Rejecting {
        pub(crate) calls: AtomicUsize,
        pub(crate) ends: Mutex<Vec<WatchEnd>>,
        work: Mutex<Option<oneshot::Receiver<AbortReason>>>,
        ended: Mutex<Option<oneshot::Sender<()>>>,
    }

    /// A [`Rejecting`] observer, the sender that fails its work, and the receiver its end resolves.
    pub(crate) fn rejecting() -> (
        Arc<Rejecting>,
        oneshot::Sender<AbortReason>,
        oneshot::Receiver<()>,
    ) {
        let (fail, failed) = oneshot::channel();
        let (end, ended) = oneshot::channel();
        let observer = Arc::new(Rejecting {
            calls: AtomicUsize::new(0),
            ends: Mutex::new(Vec::new()),
            work: Mutex::new(Some(failed)),
            ended: Mutex::new(Some(end)),
        });
        (observer, fail, ended)
    }

    impl<T> Observer<T> for Rejecting {
        fn advance(&self, _call: WatchCall<T>, _context: &Context) -> ObserverAdvance {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let Some(failed) = self.work.lock().take() else {
                return Ok(None);
            };
            Ok(Some(
                async move {
                    match failed.await {
                        Ok(error) => Err(error),
                        Err(oneshot::Canceled) => Ok(()),
                    }
                }
                .boxed(),
            ))
        }

        fn end(&self, end: WatchEnd) -> Result<(), pi_js::AbortReason> {
            self.ends.lock().push(end);
            if let Some(ended) = self.ended.lock().take() {
                let _ = ended.send(());
            }
            Ok(())
        }
    }

    /// Rust only: a document observer's `advance` may return work, as upstream's guard (`session.ts:720`) takes a
    /// returned promise. Until the work fails the observer gets every change; its failure is reported without a
    /// context (`(error) => this.report(error)`), and the observer is detached and ended `listener_error`.
    #[tokio::test]
    async fn a_document_observer_whose_work_fails_is_reported_then_and_gets_changes_until_then() {
        let (_memory, session) = session_with_root().await;
        let hooks = Arc::new(ContextHooks::default());
        let dyn_hooks: Arc<dyn SessionHooks> = hooks.clone();
        session.set_hooks(Arc::downgrade(&dyn_hooks));
        let (observer, fail, ended) = rejecting();
        let on_core = session.clone();
        let observed = observer.clone();
        session
            .run_on_core(move || async move {
                let session = on_core;
                Session::observe_doc(
                    &*session,
                    &notes(),
                    root_args(),
                    observed.clone(),
                    &context(),
                )
                .await
                .unwrap()
                .expect("the notes document");
                push_note(&session, "a", None).await.unwrap();
                push_note(&session, "b", None).await.unwrap();
                // The work is pending: nothing is reported, and the observer stays attached.
                assert!(hooks.reports.lock().is_empty());
                assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
                fail.send(error("work broke")).unwrap();
                ended.await.unwrap();
                push_note(&session, "c", None).await.unwrap();
                assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
                let reports = hooks.reports.lock().clone();
                assert_eq!(reports.len(), 1);
                assert_eq!(reports[0].0, "work broke");
                assert_eq!(reports[0].1, ReportInfo::ListenerError);
                assert!(reports[0].2.is_none());
            })
            .await;
        let ends = observer.ends.lock().clone();
        assert_eq!(ends.len(), 1);
        let WatchEnd::ListenerError { error } = &ends[0] else {
            panic!("expected listener_error, got {ends:?}");
        };
        assert_eq!(error_message(error), "work broke");
    }

    #[tokio::test]
    async fn a_read_only_session_refuses_writes_and_stays_healthy() {
        let memory = Arc::new(MemoryStorage::new());
        let session = SessionImpl::new(
            memory.clone(),
            SessionOptions {
                read_only: true,
                ..SessionOptions::default()
            },
        );
        let refused = session
            .commit_with(
                change(|tx| async move { tx.create_root_conversation().await.map(|_| ()) }.boxed()),
                &context(),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(refused.downcast_ref::<ReadOnlySession>().is_some());
        assert!(session.failure().is_none());
        // A commit that writes nothing still runs.
        let value = session
            .commit_with(
                change(|_tx| async move { Ok(7) }.boxed()),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(value, 7);
    }

    #[tokio::test]
    async fn snapshot_and_watch_follow_committed_documents() {
        let (_memory, session) = session_with_root().await;
        assert_eq!(
            session
                .snapshot(&notes(), root_args(), &context())
                .await
                .unwrap(),
            Some(items(&[]))
        );
        let watch = session
            .watch_doc(&notes(), root_args(), &context())
            .await
            .unwrap()
            .unwrap();
        let (sender, mut receiver) = futures::channel::mpsc::unbounded::<WatchCall<JsonObject>>();
        watch
            .start(Arc::new(move |call, _context| {
                let _ = sender.unbounded_send(call);
                futures::future::ready(Ok(())).boxed()
            }))
            .unwrap();
        assert_eq!(session.document_cache_sizes().attached, 1);
        push_note(&session, "a", None).await.unwrap();
        let call = futures::StreamExt::next(&mut receiver).await.unwrap();
        let WatchCall::Value { value, retired, .. } = call else {
            panic!("expected a value");
        };
        assert_eq!(value, items(&["a"]));
        assert!(!retired);
        assert_eq!(
            session
                .snapshot(&notes(), root_args(), &context())
                .await
                .unwrap(),
            Some(items(&["a"]))
        );
        let other = DocArgs::owned(ConversationId(999));
        assert_eq!(
            session.snapshot(&notes(), other, &context()).await.unwrap(),
            None
        );
        session.close(&context()).await.unwrap();
        assert_eq!(watch.closed().await, WatchEnd::Ended);
    }

    /// A document observer that records the value of every call and the end.
    struct RecordingObserver(Arc<Mutex<Vec<Json>>>);

    impl Observer<JsonObject> for RecordingObserver {
        fn advance(
            &self,
            call: WatchCall<JsonObject>,
            _context: &Context,
        ) -> crate::types::ObserverAdvance {
            if let WatchCall::Value { value, .. } = call {
                self.0.lock().push(value);
            }
            Ok(None)
        }

        fn end(&self, _end: WatchEnd) -> Result<(), pi_js::AbortReason> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn reads_started_before_a_commit_and_polled_after_it_see_the_state_before_it() {
        let (_memory, session) = session_with_root().await;
        // Not cached: the load takes its place on the line at the call.
        session.unload_documents().await.unwrap();
        assert_eq!(session.document_cache_sizes().cached, 0);
        let uncached = session.snapshot(&notes(), root_args(), &context());
        let watch = session.watch_doc(&notes(), root_args(), &context());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = Session::observe_doc(
            &*session,
            &notes(),
            root_args(),
            Arc::new(RecordingObserver(calls.clone())),
            &context(),
        );
        push_note(&session, "a", None).await.unwrap();
        // Cached now: read at the call.
        let cached = session.snapshot(&notes(), root_args(), &context());
        push_note(&session, "b", None).await.unwrap();
        assert_eq!(uncached.await.unwrap(), Some(items(&[])));
        assert_eq!(cached.await.unwrap(), Some(items(&["a"])));
        let watch = watch.await.unwrap().unwrap();
        assert_eq!(watch.value(), items(&[]));
        let observation = observed.await.unwrap().unwrap();
        assert_eq!(observation.value, items(&[]));
        // The observer attached before both commits, so it got both.
        assert_eq!(*calls.lock(), vec![items(&["a"]), items(&["a", "b"])]);
    }

    #[tokio::test]
    async fn a_deferred_commit_is_held_until_unload_stores_it() {
        let (memory, session) = session_with_root().await;
        let deferred = Some(CommitOptions {
            persistence: Some(CommitPersistence::Deferred {
                within_ms: Some(f64::INFINITY),
            }),
        });
        let own = Arc::new(Mutex::new(Vec::new()));
        let seen = own.clone();
        session
            .follow_commits(Arc::new(move |publication, _| {
                seen.lock()
                    .push(matches!(publication, ObservedCommit::Memory { .. }));
                Ok(())
            }))
            .unwrap();
        push_note(&session, "held", deferred).await.unwrap();
        // Memory has it, and the Session's own observers saw it; Storage does not yet.
        assert_eq!(*own.lock(), vec![true]);
        assert_eq!(session.document_cache_sizes().held, 1);
        assert_eq!(
            session
                .snapshot(&notes(), root_args(), &context())
                .await
                .unwrap(),
            Some(items(&["held"]))
        );
        assert_eq!(stored_notes(&memory).await, items(&[]));
        session.unload_documents().await.unwrap();
        assert_eq!(session.document_cache_sizes().held, 0);
        assert_eq!(session.document_cache_sizes().cached, 0);
        assert_eq!(stored_notes(&memory).await, items(&["held"]));
        // A store of held changes is not observed again by the Session's own observers.
        assert_eq!(*own.lock(), vec![true]);
    }

    #[tokio::test]
    async fn close_stores_held_changes() {
        let failing = Arc::new(Failing::new());
        let session = create_session(failing.clone(), None);
        session
            .commit_with(
                change(|tx| {
                    async move {
                        tx.create_root_conversation().await?;
                        tx.doc(&notes(), root_args(), None).await?;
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
        let deferred = Some(CommitOptions {
            persistence: Some(CommitPersistence::Deferred { within_ms: None }),
        });
        push_note(&session, "late", deferred).await.unwrap();
        assert_eq!(stored_notes(&failing.memory).await, items(&[]));
        session.close(&context()).await.unwrap();
        assert!(matches!(session.closed_future().await, SessionEnd::Closed));
        assert!(failing.closed.load(Ordering::SeqCst));
        assert_eq!(stored_notes(&failing.memory).await, items(&["late"]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_change_is_stored_by_its_deadline() {
        let failing = Arc::new(Failing::new());
        let session = create_session(
            failing.clone(),
            Some(CreateSessionOptions {
                set_timer: Some(test_timer()),
                ..CreateSessionOptions::default()
            }),
        );
        steady(session.commit_with(
            change(|tx| {
                async move {
                    tx.create_root_conversation().await?;
                    tx.doc(&notes(), root_args(), None).await?;
                    Ok(())
                }
                .boxed()
            }),
            &context(),
            None,
            None,
        ))
        .await
        .unwrap();
        let deferred = Some(CommitOptions {
            persistence: Some(CommitPersistence::Deferred {
                within_ms: Some(50.0),
            }),
        });
        steady(push_note(&session, "soon", deferred)).await.unwrap();
        assert_eq!(session.document_cache_sizes().held, 1);
        tokio::time::sleep(Duration::from_millis(100)).await;
        settle().await;
        // The timer fired on the test's runtime; the store runs on the core.
        eventually(|| session.document_cache_sizes().held == 0).await;
        assert_eq!(session.document_cache_sizes().held, 0);
        assert_eq!(stored_notes(&failing.memory).await, items(&["soon"]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_hold_timer_keeps_its_session_until_it_stored_the_held_commits() {
        // No eviction timer, so nothing but the hold timer can keep the Session alive.
        let (memory, session) = steady(session_with_root_using(CreateSessionOptions {
            set_timer: no_eviction_timer(),
            ..CreateSessionOptions::default()
        }))
        .await;
        let deferred = Some(CommitOptions {
            persistence: Some(CommitPersistence::Deferred {
                within_ms: Some(50.0),
            }),
        });
        steady(push_note(&session, "held", deferred)).await.unwrap();
        settle().await;
        let weak = Arc::downgrade(&session);
        drop(session);
        settle().await;
        // Every handle is gone, but the timer that stores the held commit still references the Session.
        assert!(weak.upgrade().is_some());
        assert_eq!(stored_notes(&memory).await, items(&[]));
        tokio::time::sleep(Duration::from_millis(100)).await;
        settle().await;
        // The timer fired on the test's runtime; the store runs on the core.
        eventually_async(|| async { stored_notes(&memory).await == items(&["held"]) }).await;
        assert_eq!(stored_notes(&memory).await, items(&["held"]));
        // Once it ran, nothing keeps the Session.
        eventually(|| weak.upgrade().is_none()).await;
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_document_sweep_keeps_its_session_until_it_evicted_what_expired() {
        let (_memory, session) = steady(session_with_root_using(CreateSessionOptions {
            now: tokio_clock(),
            set_timer: Some(test_timer()),
            document_retention_ms: Some(50.0),
            ..CreateSessionOptions::default()
        }))
        .await;
        settle().await;
        assert_eq!(session.document_cache_sizes().idle, 1);
        let weak = Arc::downgrade(&session);
        drop(session);
        settle().await;
        // The sweep timer references the Session, as upstream's timer closure does.
        assert!(weak.upgrade().is_some());
        tokio::time::sleep(Duration::from_millis(100)).await;
        settle().await;
        // The sweep runs on the core once its timer fired on the test's runtime.
        eventually(|| weak.upgrade().is_none()).await;
        // The sweep evicted the idle document and armed no other timer.
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn an_attached_commit_observation_keeps_its_session_until_it_detaches() {
        // No eviction timer, so nothing but the observation can keep the Session alive.
        let (_memory, session) = session_with_root_using(CreateSessionOptions {
            set_timer: no_eviction_timer(),
            ..CreateSessionOptions::default()
        })
        .await;
        let commits = Arc::new(Commits::default());
        let observation = session.observe_commits(commits.clone());
        append(&session, "seen").await.unwrap();
        let weak = Arc::downgrade(&session);
        drop(session);
        settle().await;
        // The commit made before the last handle went was dispatched, and the observation keeps the Session.
        assert_eq!(commits.seqs.lock().len(), 1);
        assert!(weak.upgrade().is_some());
        observation.detach();
        settle().await;
        assert!(weak.upgrade().is_none());
        assert!(commits.ends.lock().is_empty());
    }

    /// A host `setTimer` that runs `during` inside the first host call for a timer of one kind, as a host that calls
    /// back into the Session while it arms the timer, between the Session's publication of the timer and the store of
    /// its disarm. Other timers are dropped.
    ///
    /// The Session arms its timers on its core, and a call from another thread enters the core only once the host
    /// call returned: only a host that calls the Session on the core, inside the call, can reach it in between.
    struct ReentrantTimer {
        set_timer: SetTimer,
        /// What the held host call runs before it returns.
        during: During,
        /// The held timer's callback, until its disarm drops it.
        callback: Arc<Mutex<Option<crate::types::TimerCallback>>>,
        disarmed: Arc<AtomicBool>,
    }

    /// What the held host call of a [`ReentrantTimer`] runs, set by the test.
    type During = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

    fn reentrant_timer(background: bool) -> ReentrantTimer {
        let during: During = Arc::default();
        let callback: Arc<Mutex<Option<crate::types::TimerCallback>>> = Arc::default();
        let disarmed = Arc::new(AtomicBool::new(false));
        let held = AtomicBool::new(false);
        let set_timer: SetTimer = {
            let (during, callback, disarmed) = (during.clone(), callback.clone(), disarmed.clone());
            Arc::new(
                move |timer, _delay_ms, options: crate::types::SetTimerOptions| {
                    if options.background != background || held.swap(true, Ordering::SeqCst) {
                        return Ok(Some(Box::new(|| {}) as crate::types::Disarm));
                    }
                    *callback.lock() = Some(timer);
                    let run = during
                        .lock()
                        .take()
                        .expect("the test set what the host call runs");
                    run();
                    let (callback, disarmed) = (callback.clone(), disarmed.clone());
                    Ok(Some(Box::new(move || {
                        disarmed.store(true, Ordering::SeqCst);
                        let dropped = callback.lock().take();
                        drop(dropped);
                    }) as crate::types::Disarm))
                },
            )
        };
        ReentrantTimer {
            set_timer,
            during,
            callback,
            disarmed,
        }
    }

    /// Fail `session` from inside the host call that arms the held timer.
    fn fail_during(during: &During, session: &Arc<SessionImpl>) {
        let session = Arc::downgrade(session);
        *during.lock() = Some(Box::new(move || {
            if let Some(session) = session.upgrade() {
                session.fail(AbortReason::value("failed"), None, None, None);
            }
        }));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hold_timer_disarmed_while_the_host_arms_it_is_disarmed_once_armed() {
        let ReentrantTimer {
            set_timer,
            during,
            callback,
            disarmed,
        } = reentrant_timer(false);
        let (_memory, session) = session_with_root_using(CreateSessionOptions {
            set_timer: Some(set_timer),
            ..CreateSessionOptions::default()
        })
        .await;
        let deferred = Some(CommitOptions {
            persistence: Some(CommitPersistence::Deferred {
                within_ms: Some(50.0),
            }),
        });
        // The host fails the Session while it arms the hold timer: the close disarms the timer before the Session
        // stored the disarm.
        fail_during(&during, &session);
        let _ = push_note(&session, "held", deferred).await;
        assert!(disarmed.load(Ordering::SeqCst));
        // The timer no longer references the Session.
        assert!(callback.lock().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_document_sweep_disarmed_while_the_host_arms_it_is_disarmed_once_armed() {
        let ReentrantTimer {
            set_timer,
            during,
            callback,
            disarmed,
        } = reentrant_timer(true);
        let session = create_session(
            Arc::new(MemoryStorage::new()),
            Some(CreateSessionOptions {
                set_timer: Some(set_timer),
                document_retention_ms: Some(60_000.0),
                ..CreateSessionOptions::default()
            }),
        );
        fail_during(&during, &session);
        // The root's `notes` goes idle once the commit is published, which arms the sweep.
        let _ = session
            .commit_with(
                change(|tx| {
                    async move {
                        tx.create_root_conversation().await?;
                        tx.doc(&notes(), root_args(), None).await?;
                        Ok(())
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await;
        assert!(disarmed.load(Ordering::SeqCst));
        assert!(callback.lock().is_none());
    }

    #[tokio::test]
    async fn a_commit_reading_a_held_document_stores_it_first() {
        let (memory, session) = session_with_root().await;
        let deferred = Some(CommitOptions {
            persistence: Some(CommitPersistence::Deferred {
                within_ms: Some(f64::INFINITY),
            }),
        });
        push_note(&session, "one", deferred).await.unwrap();
        push_note(&session, "two", None).await.unwrap();
        assert_eq!(session.document_cache_sizes().held, 0);
        assert_eq!(stored_notes(&memory).await, items(&["one", "two"]));
    }

    #[tokio::test]
    async fn an_invalid_persistence_window_is_refused() {
        let (_memory, session) = session_with_root().await;
        let refused = push_note(
            &session,
            "x",
            Some(CommitOptions {
                persistence: Some(CommitPersistence::Deferred {
                    within_ms: Some(-1.0),
                }),
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error_message(&refused),
            "CommitPersistence.withinMs must be a number of milliseconds, 0 or more"
        );
    }

    /// A `MemoryStorage` whose commits fail while `fail` is set. Its close leaves the backend open, so a test reads
    /// what was stored after the Session closed.
    pub(crate) struct Failing {
        pub(crate) memory: MemoryStorage,
        pub(crate) fail: AtomicBool,
        pub(crate) closed: AtomicBool,
        /// While set, a commit waits for it before it reaches `memory` (`Failing::hold_commits`).
        pub(crate) hold: Mutex<Option<futures::future::Shared<oneshot::Receiver<()>>>>,
    }

    impl Failing {
        /// Storage whose commits succeed until `fail` is set.
        pub(crate) fn new() -> Self {
            Failing {
                memory: MemoryStorage::new(),
                fail: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                hold: Mutex::new(None),
            }
        }

        /// Hold every commit until the returned sender is dropped or sent to.
        pub(crate) fn hold_commits(&self) -> oneshot::Sender<()> {
            let (release, held) = oneshot::channel();
            *self.hold.lock() = Some(held.shared());
            release
        }
    }

    #[async_trait]
    impl Storage for Failing {
        async fn commit(
            &self,
            batches: &[Vec<StorageWrite>],
            receive: &mut (dyn FnMut(usize, Seq) + Send),
            context: &Context,
        ) -> Result<CommitResult, AbortReason> {
            let held = self.hold.lock().clone();
            if let Some(held) = held {
                let _ = held.await;
            }
            if self.fail.load(Ordering::SeqCst) {
                return Err(error("disk full"));
            }
            self.memory.commit(batches, receive, context).await
        }

        async fn mint_id(&self) -> Result<u64, AbortReason> {
            self.memory.mint_id().await
        }

        async fn conversation(
            &self,
            id: ConversationId,
            context: &Context,
        ) -> Result<Option<ConversationRecord>, AbortReason> {
            self.memory.conversation(id, context).await
        }

        async fn scan_conversations(
            &self,
            query: &ConversationQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            context: &Context,
        ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
            self.memory
                .scan_conversations(query, limit, cursor, context)
                .await
        }

        async fn entry(
            &self,
            id: EntryId,
            context: &Context,
        ) -> Result<Option<StoredEntry>, AbortReason> {
            self.memory.entry(id, context).await
        }

        async fn entry_in(
            &self,
            conversation_id: ConversationId,
            id: EntryId,
            context: &Context,
        ) -> Result<Option<StoredEntry>, AbortReason> {
            self.memory.entry_in(conversation_id, id, context).await
        }

        async fn find_latest_head_marker(
            &self,
            conversation_id: ConversationId,
            at_or_before_entry_id: Option<EntryId>,
            context: &Context,
        ) -> Result<Option<HeadMarker>, AbortReason> {
            self.memory
                .find_latest_head_marker(conversation_id, at_or_before_entry_id, context)
                .await
        }

        async fn scan_entries(
            &self,
            query: &EntryQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            context: &Context,
        ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
            self.memory
                .scan_entries(query, limit, cursor, context)
                .await
        }

        async fn task(
            &self,
            id: TaskId,
            context: &Context,
        ) -> Result<Option<TaskRecord>, AbortReason> {
            self.memory.task(id, context).await
        }

        async fn scan_tasks(
            &self,
            query: &TaskQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            context: &Context,
        ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
            self.memory.scan_tasks(query, limit, cursor, context).await
        }

        async fn submission(
            &self,
            id: SubmissionId,
            context: &Context,
        ) -> Result<Option<SubmissionRecord>, AbortReason> {
            self.memory.submission(id, context).await
        }

        async fn scan_submissions(
            &self,
            query: &SubmissionQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            context: &Context,
        ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
            self.memory
                .scan_submissions(query, limit, cursor, context)
                .await
        }

        async fn submission_by_request(
            &self,
            conversation_id: ConversationId,
            request_id: &str,
            context: &Context,
        ) -> Result<Option<SubmissionRecord>, AbortReason> {
            self.memory
                .submission_by_request(conversation_id, request_id, context)
                .await
        }

        async fn find_document(
            &self,
            address: &DocumentAddress,
            at: DocumentPoint,
            context: &Context,
        ) -> Result<Option<DocumentRecord>, AbortReason> {
            self.memory.find_document(address, at, context).await
        }

        async fn document(
            &self,
            id: DocumentId,
            at: DocumentPoint,
            context: &Context,
        ) -> Result<Option<StoredDocument>, AbortReason> {
            self.memory.document(id, at, context).await
        }

        async fn scan_documents(
            &self,
            query: &DocumentQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            context: &Context,
        ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
            self.memory
                .scan_documents(query, limit, cursor, context)
                .await
        }

        async fn close(&self, _context: &Context) -> Result<(), AbortReason> {
            self.closed.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_storage_failure_fails_the_session_and_every_later_outcome() {
        let failing = Arc::new(Failing::new());
        let session = create_session(failing.clone(), None);
        let hooks = Arc::new(Hooks::default());
        let dyn_hooks: Arc<dyn SessionHooks> = hooks.clone();
        session.set_hooks(Arc::downgrade(&dyn_hooks));
        let closing = Arc::new(AtomicBool::new(false));
        let closed = closing.clone();
        session
            .try_subscribe_close(Arc::new(move || {
                closed.store(true, Ordering::SeqCst);
                Ok(())
            }))
            .unwrap();
        session
            .commit_with(
                change(|tx| async move { tx.create_root_conversation().await.map(|_| ()) }.boxed()),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        failing.fail.store(true, Ordering::SeqCst);
        let (first, second) = futures::join!(append(&session, "a"), append(&session, "b"));
        // The first commit's call is sent alone and gets the error; the second, queued behind it, gets
        // `SessionFailed`.
        assert_eq!(error_message(&first.unwrap_err()), "disk full");
        assert!(
            second
                .unwrap_err()
                .downcast_ref::<SessionFailed>()
                .is_some()
        );
        assert!(closing.load(Ordering::SeqCst));
        assert_eq!(error_message(&session.failure().unwrap()), "disk full");
        let later = append(&session, "c").await.unwrap_err();
        assert!(later.downcast_ref::<SessionFailed>().is_some());
        let SessionEnd::Failed { error } = session.closed_future().await else {
            panic!("a failed Session ends failed");
        };
        assert_eq!(error_message(&error), "disk full");
        assert!(session.failed().now_or_never().is_some());
        let reports = hooks.reports.lock().clone();
        assert_eq!(
            reports,
            vec![("disk full".to_owned(), ReportInfo::StorageFailed)]
        );
    }

    #[tokio::test]
    async fn a_closed_session_refuses_work() {
        let (_memory, session) = session_with_root().await;
        session.close(&context()).await.unwrap();
        let refused = append(&session, "late").await.unwrap_err();
        assert_eq!(error_message(&refused), "Session is closed");
        assert!(
            session
                .try_observe_commits(Arc::new(Commits::default()))
                .is_err()
        );
        // A second close settles as the first.
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn owns_only_its_own_transactions() {
        let (_memory, session) = session_with_root().await;
        let (_other_memory, other) = session_with_root().await;
        let probe = session.clone();
        let foreign = other.clone();
        let (own, theirs) = session
            .commit_with(
                change(move |tx| {
                    async move {
                        let dyn_tx: &dyn Tx = tx;
                        Ok((
                            probe.owns_transaction(dyn_tx).is_some(),
                            foreign.owns_transaction(dyn_tx).is_some(),
                        ))
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        assert!(own);
        assert!(!theirs);
    }

    #[tokio::test]
    async fn knows_the_latest_entry_from_its_commits() {
        let (_memory, session) = session_with_root().await;
        let entry = append(&session, "a").await.unwrap();
        assert_eq!(
            session
                .latest_entry_id(ROOT_CONVERSATION_ID, &context())
                .await
                .unwrap(),
            Some(entry.id)
        );
        assert_eq!(
            session.known_latest_entry_id(ROOT_CONVERSATION_ID),
            Some(Some(entry.id))
        );
    }

    #[tokio::test]
    async fn read_on_line_sees_what_the_line_admitted_before() {
        let (_memory, session) = session_with_root().await;
        let append = append(&session, "a");
        let read = session.read_on_line(|storage| {
            async move {
                let page = storage
                    .scan_entries(&EntryQuery::new(ROOT_CONVERSATION_ID), 10, None, &context())
                    .await?;
                Ok(page.items.len())
            }
            .boxed()
        });
        let (appended, count) = futures::join!(read, append);
        assert_eq!(appended.unwrap(), 1);
        count.unwrap();
    }

    #[test]
    fn retention_and_persistence_windows_fall_back_to_their_defaults() {
        assert_eq!(document_retention(Some(5.0)), 5.0);
        assert_eq!(document_retention(Some(f64::INFINITY)), f64::INFINITY);
        assert_eq!(document_retention(Some(-1.0)), 600_000.0);
        assert_eq!(document_retention(Some(f64::NAN)), 600_000.0);
        assert_eq!(document_retention(None), 600_000.0);
        assert_eq!(persist_within(Some(0.0)), 0.0);
        assert_eq!(persist_within(Some(-3.0)), 1_000.0);
        assert_eq!(persist_within(None), 1_000.0);
    }

    #[test]
    fn close_ends_by_failure() {
        let ends = close_ends(None);
        assert_eq!(ends.watch, WatchEnd::Ended);
        let WatchEnd::Failed { error } = ends.observer else {
            panic!("an observer ends failed");
        };
        assert_eq!(error_message(&error), "session closed");
        let failure = error_message_of("broken");
        let ends = close_ends(Some(&failure));
        for end in [ends.watch, ends.observer] {
            let WatchEnd::Failed { error } = end else {
                panic!("both end failed");
            };
            assert_eq!(error_message(&error), "broken");
        }
    }

    fn error_message_of(message: &str) -> AbortReason {
        error(message)
    }

    struct Calls {
        calls: Mutex<Vec<String>>,
        ends: Mutex<Vec<WatchEnd>>,
        fail: bool,
    }

    impl SyncObserver<u32> for Calls {
        fn advance(&self, call: &u32, _context: &Context) -> ObserverAdvance {
            if self.fail {
                return Err(AbortReason::value("not an error"));
            }
            self.calls.lock().push(format!("advance {call}"));
            Ok(None)
        }

        fn end(&self, end: WatchEnd) -> Result<(), pi_js::AbortReason> {
            self.calls.lock().push(format!("end {end:?}"));
            self.ends.lock().push(end);
            Ok(())
        }
    }

    #[test]
    fn a_guarded_observer_detaches_once_and_wraps_a_thrown_value() {
        let detached = Arc::new(AtomicUsize::new(0));
        let reported = Arc::new(Mutex::new(Vec::new()));
        let observer = Arc::new(Calls {
            calls: Mutex::new(Vec::new()),
            ends: Mutex::new(Vec::new()),
            fail: true,
        });
        let count = detached.clone();
        let reports = reported.clone();
        let guarded = guard_observer(
            observer.clone() as Arc<dyn SyncObserver<u32>>,
            Box::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
            }),
            Arc::new(move |error, _| reports.lock().push(error_message(&error))),
        );
        guarded.advance(&1, &context());
        guarded.advance(&2, &context());
        guarded.end(WatchEnd::Ended);
        guarded.detach();
        assert_eq!(detached.load(Ordering::SeqCst), 1);
        assert_eq!(reported.lock().clone(), vec!["not an error".to_owned()]);
        let ends = observer.ends.lock();
        assert_eq!(ends.len(), 1);
        let WatchEnd::ListenerError { error } = &ends[0] else {
            panic!("the observer ends listener_error: {ends:?}");
        };
        assert!(error.is_error(), "{error:?}");
        assert_eq!(error_message(error), "not an error");
        assert_eq!(observer.calls.lock().len(), 1);
    }

    #[test]
    fn a_guarded_observer_ends_once() {
        let observer = Arc::new(Calls {
            calls: Mutex::new(Vec::new()),
            ends: Mutex::new(Vec::new()),
            fail: false,
        });
        let guarded = guard_observer(
            observer.clone() as Arc<dyn SyncObserver<u32>>,
            Box::new(|| {}),
            Arc::new(|_, _| {}),
        );
        guarded.advance(&1, &context());
        guarded.end(WatchEnd::Ended);
        guarded.advance(&2, &context());
        guarded.end(WatchEnd::Stopped);
        assert_eq!(
            observer.calls.lock().clone(),
            vec!["advance 1".to_owned(), "end Ended".to_owned()]
        );
    }

    #[test]
    fn contained_reports_errors() {
        let reported = Mutex::new(Vec::new());
        contained(
            || Err(error("failed")),
            |error| reported.lock().push(error_message(&error)),
        );
        contained(
            || Ok(()),
            |error| reported.lock().push(error_message(&error)),
        );
        assert_eq!(reported.lock().clone(), vec!["failed".to_owned()]);
    }

    #[tokio::test]
    async fn a_read_of_an_invalid_identity_fails_that_read_only() {
        let (_memory, session) = session_with_root().await;
        let storage = session.storage();
        let address = DocumentAddress {
            kind: "notes".to_owned(),
            scope: DocumentScope::Session,
            key: Some("a\0b".to_owned()),
        };
        let refused = storage
            .find_document(&address, DocumentPoint::Current, &context())
            .await
            .unwrap_err();
        assert!(refused.downcast_ref::<StorageRequestError>().is_some());
        assert!(session.failure().is_none());
    }
}
