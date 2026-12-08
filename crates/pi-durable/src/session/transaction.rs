//! Port of packages/durable/src/session/transaction.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - A thrown `new Error(message)` is an [`AbortReason`] holding a [`PlainError`], a `new TypeError(message)` one
//!   holding Chord's [`TypeError`]. Document and tracker errors convert the same way.
//! - `Transaction` is a cheap handle (`Clone`) on shared state behind a mutex, so the operations it starts are
//!   `'static` futures. `#track` makes each one a [`Shared`] future and keeps a clone until it settles, as upstream's
//!   set of pending promises: settlement drains them by polling them to the end. An operation starts at the call: it
//!   runs up to its first pending `await` there, and on from it as a task of the core ([`start`]).
//! - Memoized promises (`committedRead`, `draftPromise`) are [`Shared`] futures.
//! - `TransactionHost.storage` is a method returning the shared Storage. `conversationCreated` gets the transaction as
//!   a `&Transaction`.
//! - `LoadedDocument` is shared (`Arc`) between the Session's cache and the transactions that change it; the fields
//!   adoption advances (`storedVersion`, `deltasSinceBase`) are atomics. `HeldDocument` keeps its `pending` queue and
//!   `base` flag behind a mutex and an atomic for the same reason, and `takeHeld` accepts any `AsRef<HeldDocument>`.
//! - `settleSuccess()` returns a copy of the batch. Upstream returns the array itself, which `takeHeld()` then changes
//!   in place; [`Transaction::writes`] returns the batch as `take_held` left it.
//! - `ownedBy(tx, host)` is [`Transaction::owned_by`] on the transaction, comparing hosts by pointer.
//! - `copyJson` of table records is not needed: typed records hold only JSON, and `omitUndefinedProperties` is what
//!   their `Option` fields already do. Key order follows upstream's spreads through `KeyOrder` (types.rs).
//! - `TaskCreationOptions` holds the `TaskOptions` it extends in `options`. `createTask` runs the definition's
//!   `initial` before its first await, since the task is borrowed, but reports its error where upstream calls it.
//! - `adopt` and `adoptHeld` return the tracker's refusal as an error instead of throwing it.
//! - A checkpoint predicate returns its throw as `Err`, which settlement returns as the commit's error.
//! - The overloads of `entry` and `appendEntry` that take an entry token are `entry_of` and `append_typed_entry`.
//! - `settleSubmission` and `placeSubmission` return the error for a settled transaction; through [`Tx`], whose
//!   methods return nothing, they panic with it, which a callback's `&dyn Tx` cannot reach.
//! - `appendEntry` refuses `data` nested more than `pi_js::depth::MAX_DEPTH` levels deep with `pi_js::StackOverflow`
//!   ("Maximum call stack size exceeded"), and so model messages whose tool call arguments nest that deep, where
//!   upstream's `copyJson` of the record throws a RangeError.
//! - Rust only, for tests: [`spy_adopt`], [`spy_adopt_held`] and [`spy_discard`] stand in for upstream's
//!   `vi.spyOn(Transaction.prototype, "adopt" | "adoptHeld" | "discard")`, as Rust has no prototype to patch. They exist only with
//!   the `test-hooks` feature, which pi-durable's own tests turn on; the app's build has no hook and no check.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::{BACKGROUND_CONTEXT, Context};
use chord::delta::{
    Change, Draft, Op, PendingOps, PendingTake, Prepared, Tracker, TrackerError, track,
};
use chord::json::{CopyJsonError, CopyJsonOptions, JsonValue, TypeError, copy_json};
use chord::watch::PlainError;
use futures::FutureExt;
use futures::future::{self, BoxFuture, Shared};
use indexmap::{IndexMap, IndexSet};
use parking_lot::Mutex;
use pi_js::AbortReason;
use pi_telemetry::TelemetryCarrier;
use serde::Serialize;

use crate::documents::{
    AnyDocDefinition, AnyDocToken, DocumentError, ResolvedAddress, address_id, check_record_scope,
    check_record_version, check_strict_json, document_create, materialize_document_value,
    resolve_address,
};
use crate::errors::ReadAfterWrite;
use crate::ids::{Identity, check_identity, id_from_number};
use crate::session::core_thread::{CoreHandle, promise, returned};
use crate::signals::{SUBMISSION_SETTLED, SignalResult, SignalToken, deliver_signal, is_settled};
use crate::types::{
    CheckpointInfo, ConversationId, ConversationOwner, ConversationOwnership, ConversationParent,
    ConversationQuery, ConversationRecord, CreatableTask, Cursor, DocArgs, DocumentAddress,
    DocumentCommitChange, DocumentContent, DocumentCopySource, DocumentCreate, DocumentFork,
    DocumentHistory, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, DocumentScope,
    Entry, EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker, JsonObject, KeyOrder, Memos,
    Page, ROOT_CONVERSATION_ID, Seq, Storage, StorageWrite, SubmissionCreate, SubmissionId,
    SubmissionNotify, SubmissionRecord, SubmissionSettlement, SubmissionStatus, SubmissionType,
    TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, TaskState, TaskStatus, TaskTrace,
    Tx, TypedEntryDraft,
};

use super::forks::prepare_fork_document_copies;
use super::keys::{TouchGate, document_key, incarnation_key, scope_key, table_keys};

type AnyTaskRecord = TaskRecord;

#[cfg(feature = "test-hooks")]
/// A test's stand-in for a spied method: runs at the start of each call, and its `Err` is the call's throw.
pub type SpyHook = Box<dyn FnMut() -> Result<(), AbortReason> + Send>;

#[cfg(feature = "test-hooks")]
type Spies<H> = std::sync::LazyLock<parking_lot::Mutex<HashMap<std::thread::ThreadId, H>>>;

#[cfg(feature = "test-hooks")]
static ADOPT_SPY: Spies<SpyHook> = std::sync::LazyLock::new(Default::default);
#[cfg(feature = "test-hooks")]
static ADOPT_HELD_SPY: Spies<SpyHook> = std::sync::LazyLock::new(Default::default);
#[cfg(feature = "test-hooks")]
static DISCARD_SPY: Spies<Box<dyn FnMut() + Send>> = std::sync::LazyLock::new(Default::default);

#[cfg(feature = "test-hooks")]
fn set_spy<H>(spies: &Spies<H>, hook: Option<H>) {
    let thread = std::thread::current().id();
    match hook {
        Some(hook) => spies.lock().insert(thread, hook),
        None => spies.lock().remove(&thread),
    };
}

#[cfg(feature = "test-hooks")]
/// Rust only, for tests (`vi.spyOn(Transaction.prototype, "adopt")`): run `hook` at the start of every
/// [`Transaction::adopt`] of the Sessions this thread opened until it is replaced or cleared with `None`. A Session
/// adopts on its core thread, which knows the thread that opened it (`core_thread::opener_thread`), so a test's hook
/// reaches only its own Sessions.
#[doc(hidden)]
pub fn spy_adopt(hook: Option<SpyHook>) {
    set_spy(&ADOPT_SPY, hook);
}

#[cfg(feature = "test-hooks")]
/// Rust only, for tests (`vi.spyOn(Transaction.prototype, "adoptHeld")`): as [`spy_adopt`], for
/// [`Transaction::adopt_held`].
#[doc(hidden)]
pub fn spy_adopt_held(hook: Option<SpyHook>) {
    set_spy(&ADOPT_HELD_SPY, hook);
}

#[cfg(feature = "test-hooks")]
/// Rust only, for tests (`vi.spyOn(Transaction.prototype, "discard")`): as [`spy_adopt`], for
/// [`Transaction::discard`], which cannot fail, so the hook returns nothing.
#[doc(hidden)]
pub fn spy_discard(hook: Option<Box<dyn FnMut() + Send>>) {
    set_spy(&DISCARD_SPY, hook);
}

#[cfg(feature = "test-hooks")]
fn run_spy(spies: &Spies<SpyHook>) -> Result<(), AbortReason> {
    crate::session::core_thread::run_spy(spies, |hook| hook()).unwrap_or(Ok(()))
}

/// A staged submission change: a settlement, or the placement of a queued submission at its entry.
#[derive(Debug, Clone, PartialEq)]
enum SubmissionChange {
    Settlement(SubmissionSettlement),
    Placed { entry: EntryId },
}

/// Complete record after applying one change, or `None` when the record stays as it is. Placement turns a queued
/// input `placed` and a queued write `done`; a continue is never queued, so never placed. Only a placed input or
/// continue can be answered. A settled record stays.
fn apply_submission_change(
    current: &SubmissionRecord,
    change: &SubmissionChange,
) -> Result<Option<SubmissionRecord>, AbortReason> {
    if matches!(
        current.status,
        SubmissionStatus::Done | SubmissionStatus::Unanswered
    ) {
        return Ok(None);
    }
    let mut next = current.clone();
    match change {
        SubmissionChange::Placed { entry } => {
            if current.status != SubmissionStatus::Queued {
                return Err(error(format!("Submission {} is not queued", current.id)));
            }
            // `{ ...current, status, entry }`.
            next.key_order = spread_keys(current, &["status", "entry"]);
            next.status = if current.type_ == SubmissionType::Input {
                SubmissionStatus::Placed
            } else {
                SubmissionStatus::Done
            };
            next.entry = Some(*entry);
        }
        SubmissionChange::Settlement(settlement) => {
            if matches!(settlement, SubmissionSettlement::Done { .. })
                && current.status != SubmissionStatus::Placed
            {
                return Err(error(format!(
                    "Submission {} is not a placed input or continue",
                    current.id
                )));
            }
            // Queued and placed records carry no answer, reason, or detail; an unanswered input keeps its entry.
            // `{ ...current, ...change }`.
            match settlement {
                SubmissionSettlement::Done { answer } => {
                    next.key_order = spread_keys(current, &["status", "answer"]);
                    next.status = SubmissionStatus::Done;
                    next.answer = Some(*answer);
                }
                SubmissionSettlement::Unanswered { reason, detail } => {
                    let keys: &[&str] = if detail.is_some() {
                        &["status", "reason", "detail"]
                    } else {
                        &["status", "reason"]
                    };
                    next.key_order = spread_keys(current, keys);
                    next.status = SubmissionStatus::Unanswered;
                    next.reason = Some(reason.clone());
                    if detail.is_some() {
                        next.detail = detail.clone();
                    }
                }
            }
        }
    }
    Ok(Some(next))
}

const INTERNAL_SCAN_PAGE_SIZE: usize = 256;

/// No operations: a creation's publication, and a hold stored without a change of its own.
fn empty_operations() -> Arc<[Op]> {
    Arc::from([])
}

/// One committed document incarnation owned by the Session tracker cache.
pub struct LoadedDocument {
    pub address_id: String,
    pub record: DocumentRecord,
    /// Persisted definition version; older while the tracked value is migrated only in memory.
    stored_version: AtomicU32,
    /// Definition version whose shape the tracked value has; access with another version reloads from Storage.
    pub value_version: u32,
    /// Stored deltas after the newest base; advanced by adoption so the next predicate call needs no read.
    deltas_since_base: AtomicUsize,
    pub tracker: Arc<Tracker>,
}

impl LoadedDocument {
    pub fn new(
        address_id: String,
        record: DocumentRecord,
        stored_version: u32,
        value_version: u32,
        deltas_since_base: usize,
        tracker: Arc<Tracker>,
    ) -> Self {
        Self {
            address_id,
            record,
            stored_version: AtomicU32::new(stored_version),
            value_version,
            deltas_since_base: AtomicUsize::new(deltas_since_base),
            tracker,
        }
    }

    pub fn stored_version(&self) -> u32 {
        self.stored_version.load(Ordering::Relaxed)
    }

    pub fn set_stored_version(&self, version: u32) {
        self.stored_version.store(version, Ordering::Relaxed);
    }

    pub fn deltas_since_base(&self) -> usize {
        self.deltas_since_base.load(Ordering::Relaxed)
    }

    pub fn set_deltas_since_base(&self, deltas: usize) {
        self.deltas_since_base.store(deltas, Ordering::Relaxed);
    }
}

impl std::fmt::Debug for LoadedDocument {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedDocument")
            .field("address_id", &self.address_id)
            .field("record", &self.record)
            .field("stored_version", &self.stored_version())
            .field("value_version", &self.value_version)
            .field("deltas_since_base", &self.deltas_since_base())
            .finish()
    }
}

/// The changes of a cached incarnation that deferred commits adopted in memory and the Session has not stored yet
/// (`CommitPersistence`), folded. The Session owns it; a commit that stores them takes them.
pub struct HeldDocument {
    pub loaded: Arc<LoadedDocument>,
    pub pending: Mutex<PendingOps>,
    /// Set when a held commit selected a base (`checkpointWhen`): their store writes the whole value.
    pub base: AtomicBool,
}

impl HeldDocument {
    pub fn new(loaded: Arc<LoadedDocument>) -> Self {
        Self {
            loaded,
            pending: Mutex::new(PendingOps::new()),
            base: AtomicBool::new(false),
        }
    }
}

impl AsRef<HeldDocument> for HeldDocument {
    fn as_ref(&self) -> &HeldDocument {
        self
    }
}

/// What adoption publishes: to the Session's own observers, and the stored changes to `observeCommits()`.
#[derive(Debug, Clone, PartialEq)]
pub struct AdoptedDocuments {
    /// This commit's own changes, as memory adopted them.
    pub observed: Vec<DocumentCommitChange>,
    /// What Storage got: `observed`, unless the commit also stored held changes, which precede its own.
    pub stored: Vec<DocumentCommitChange>,
}

/// Session services used by a transaction while it holds the mutation line.
#[async_trait]
pub trait TransactionHost: Send + Sync {
    /// Reads wait while their key has an unpublished writer (`GatedStorage`).
    fn storage(&self) -> Arc<dyn Storage>;
    /// Wait while `key` has an unpublished writer; `None` when it has none.
    fn touch(&self, key: &str) -> Option<TouchGate>;
    /// Wall clock for task lifecycle times; `Err` is the clock's throw.
    fn now(&self) -> Result<f64, AbortReason>;
    /// Return the cached current incarnation without loading.
    fn cached(&self, address_id: &str) -> Option<Arc<LoadedDocument>>;
    /// Return the cached current incarnation, cold-loading and migrating it when necessary.
    async fn load(
        &self,
        definition: &Arc<AnyDocDefinition>,
        address_id: &str,
        address: &DocumentAddress,
        context: &Context,
    ) -> Result<Option<Arc<LoadedDocument>>, AbortReason>;
    /// Install a newly committed incarnation.
    fn install(&self, document: Arc<LoadedDocument>);
    /// Remove a retired incarnation if it is still the cached occupant of its address.
    fn evict(&self, address_id: &str, record_id: DocumentId);
    /// Stage writes that belong to every newly created or forked conversation, in its creating transaction.
    async fn conversation_created(
        &self,
        tx: &Transaction,
        record: &ConversationRecord,
    ) -> Result<(), AbortReason>;
    /// The newest entry ID visible from a conversation, known from the Session's commits.
    async fn latest_entry_id(
        &self,
        conversation_id: ConversationId,
        context: &Context,
    ) -> Result<Option<EntryId>, AbortReason>;
    /// The current documents of a live task when the Session knows all of them (it created the task), else `None`.
    fn task_documents(&self, task_id: TaskId) -> Option<Vec<DocumentRecord>>;
    /// The newest visible head marker of a conversation, known from the Session's commits.
    async fn latest_head_marker(
        &self,
        conversation_id: ConversationId,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason>;
}

/// A memoized or tracked operation: polled by its callers and, at settlement, by the transaction.
type Tracked<T> = Shared<BoxFuture<'static, Result<T, AbortReason>>>;

/// Run a tracked operation up to its first pending `await`, as calling an async function does in JavaScript: what
/// upstream does before its first `await` (minting IDs, starting Storage reads, staging) happens at the call, not
/// when the caller first polls. The rest runs on its own (`as_promise()`). Called without the state lock, which the
/// operation may take.
fn start<T: Clone + Send + Sync + 'static>(tracked: &Tracked<T>) {
    drop(tracked.clone().now_or_never());
}

/// `operation` as a JavaScript promise: its first poll runs it up to its first pending `await`, and a rest still
/// pending then goes on as a task of the core, as a promise's chain runs whether or not anyone awaits it. Only that
/// task polls the operation; its awaiters wait for the task and all resume from the one wakeup its end queues, as the
/// continuations of a settled promise do. An awaiter that polled the operation itself would run it a step ahead of
/// the operations its peers wait for: two appends at one unpublished commit would mint their IDs out of call order.
/// The task is spawned when what the first poll waits for wakes it, as a JavaScript continuation is queued when its
/// promise settles: a task queued at the call would run the operation past a Storage read released later, ahead of
/// what was queued between the call and the release.
fn as_promise<T: Send + 'static>(operation: BoxFuture<'static, T>) -> BoxFuture<'static, T> {
    async move {
        let mut operation = operation;
        let forward = Arc::new(Forward {
            rest: parking_lot::Mutex::new(Rest::Starting { woken: false }),
        });
        let first = {
            let waker = std::task::Waker::from(forward.clone());
            let mut poll_context = std::task::Context::from_waker(&waker);
            operation.as_mut().poll(&mut poll_context)
        };
        if let std::task::Poll::Ready(value) = first {
            return value;
        }
        let spawner = match CoreHandle::current() {
            Some(core) => Spawner::Core(core),
            // A transaction used without a Session (its own unit tests) runs on the caller's runtime.
            None => match tokio::runtime::Handle::try_current() {
                Ok(runtime) => Spawner::Runtime(runtime),
                Err(_) => return operation.await,
            },
        };
        let (sender, receiver) = futures::channel::oneshot::channel();
        let rest = async move {
            let ran = std::panic::AssertUnwindSafe(operation).catch_unwind().await;
            let _ = sender.send(ran);
        }
        .boxed();
        forward.install(rest, spawner);
        match receiver.await {
            Ok(Ok(value)) => value,
            // A panic in the operation resumes in its awaiters.
            Ok(Err(panic)) => std::panic::resume_unwind(panic),
            // Dropped unrun only as the runtime shuts down, when nothing polls this any more.
            Err(_) => future::pending().await,
        }
    }
    .boxed()
}

/// Where `as_promise()` spawns the rest of an operation.
enum Spawner {
    Core(CoreHandle),
    Runtime(tokio::runtime::Handle),
}

impl Spawner {
    fn spawn(self, rest: BoxFuture<'static, ()>) {
        match self {
            Self::Core(core) => drop(core.spawn(rest)),
            Self::Runtime(runtime) => drop(runtime.spawn(rest)),
        }
    }
}

/// The rest of an operation `as_promise()` runs: waiting for the end of the first poll, waiting for its wakeup, or
/// spawned.
enum Rest {
    Starting { woken: bool },
    Waiting(BoxFuture<'static, ()>, Spawner),
    Spawned,
}

/// The waker of an operation's first poll (`as_promise()`): its wakeup spawns the task that runs the rest.
struct Forward {
    rest: parking_lot::Mutex<Rest>,
}

impl Forward {
    /// Hand over the rest after the first poll: spawned now if the first poll's wakeup came already.
    fn install(&self, rest: BoxFuture<'static, ()>, spawner: Spawner) {
        let mut state = self.rest.lock();
        if matches!(*state, Rest::Starting { woken: true }) {
            *state = Rest::Spawned;
            drop(state);
            spawner.spawn(rest);
        } else {
            *state = Rest::Waiting(rest, spawner);
        }
    }
}

impl std::task::Wake for Forward {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut state = self.rest.lock();
        match std::mem::replace(&mut *state, Rest::Spawned) {
            Rest::Starting { .. } => *state = Rest::Starting { woken: true },
            Rest::Waiting(rest, spawner) => {
                drop(state);
                spawner.spawn(rest);
            }
            // The task polls the operation with its own waker; a wakeup the first poll registered is stale.
            Rest::Spawned => {}
        }
    }
}

/// Pending once, then ready: JavaScript's `await` of a settled promise, which still lets the calls made before it run
/// their synchronous parts.
fn yield_once() -> impl std::future::Future<Output = ()> {
    let mut yielded = false;
    future::poll_fn(move |context| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        context.waker().wake_by_ref();
        std::task::Poll::Pending
    })
}

/// Whether a task write creates the task or replaces it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskWriteKind {
    Create,
    Replace,
}

#[derive(Debug, Clone)]
struct TaskWrite {
    kind: TaskWriteKind,
    record: AnyTaskRecord,
}

/// Committed and candidate state for one task touched by this transaction.
#[derive(Default)]
struct TransactionTask {
    committed_read: Option<Tracked<Option<AnyTaskRecord>>>,
    write: Option<TaskWrite>,
    publication_conversation_id: Option<ConversationId>,
}

/// Internal run creation resolves submission carriers against staged records before reading storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskCreationOptions {
    pub options: TaskOptions,
    pub submission_ids: Option<Vec<SubmissionId>>,
}

impl From<TaskOptions> for TaskCreationOptions {
    fn from(options: TaskOptions) -> Self {
        Self {
            options,
            submission_ids: None,
        }
    }
}

/// Defaults a commit binds to: `tx.createTask()` conversation and the task attributed to appended entries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransactionScope {
    pub conversation_id: Option<ConversationId>,
    /// Task whose runtime commit this is; stamped as `byTaskId` on appended entries.
    pub task_id: Option<TaskId>,
}

/// Storage/cache provenance of one staged document incarnation.
#[derive(Clone)]
enum DocumentTarget {
    Loaded {
        document: Arc<LoadedDocument>,
    },
    Created {
        record: DocumentCreate,
        version: u32,
        tracker: Arc<Tracker>,
    },
    ForkCopy {
        record: DocumentCreate,
        source: DocumentCopySource,
    },
    RetireOnly {
        record: DocumentRecord,
    },
}

/// One document incarnation acquired, created, or retired by this transaction.
struct DocumentEntry {
    address_id: String,
    address: DocumentAddress,
    /// Absent for definition-free fork copies and retirement entries discovered by a terminal-task scan.
    definition: Option<Arc<AnyDocDefinition>>,
    /// Memoized public acquisition; absent for metadata-only retirement.
    draft_promise: Option<Tracked<Draft>>,
    /// Set after acquisition or retirement lookup finds the affected incarnation.
    target: Option<DocumentTarget>,
    change: Option<Change>,
    prepared: Option<Prepared>,
    retire_on_commit: bool,
}

/// A `DocumentPlan`'s incarnation: a `DocumentCreate` for a new one (kind `new`) and a `DocumentRecord` for one
/// already committed.
#[derive(Debug, Clone)]
enum PlanRecord {
    New(DocumentCreate),
    Committed(DocumentRecord),
}

impl PlanRecord {
    fn id(&self) -> DocumentId {
        match self {
            Self::New(record) => record.id,
            Self::Committed(record) => record.id,
        }
    }

    fn scope(&self) -> DocumentScope {
        match self {
            Self::New(record) => record.scope,
            Self::Committed(record) => record.scope,
        }
    }

    fn fork(&self) -> Option<DocumentFork> {
        match self {
            Self::New(record) => record.fork,
            Self::Committed(record) => record.fork,
        }
    }
}

/// Prepared change of a tracked incarnation.
struct PlanChange {
    tracker: Arc<Tracker>,
    prepared: Prepared,
    /// `prepared`'s operations, shared: the checkpoint predicate gets the very ops the publication carries.
    ops: Arc<[Op]>,
    version: u32,
    /// The cached incarnation this change updates; absent when it creates one.
    loaded: Option<Arc<LoadedDocument>>,
    definition: Option<Arc<AnyDocDefinition>>,
}

/// The operations a commit that stores held changes publishes, held first, and whether it has a change of its own to
/// show the Session's observers.
struct PlanHeld {
    ops: Arc<[Op]>,
    observed: bool,
}

/// What one staged incarnation writes and publishes, decided once before Storage admission so adoption only applies
/// it.
struct DocumentPlan {
    record: PlanRecord,
    address_id: String,
    retire: bool,
    /// Creation, copy, or change content (`document.create`, `document.copy` or `document.change`); absent when only
    /// retirement is written.
    content: Option<StorageWrite>,
    /// Prepared change of a tracked incarnation; absent for fork copies and retirement-only entries.
    change: Option<PlanChange>,
    /// Resolved before Storage admission so adoption performs no reads.
    conversation_id: Option<ConversationId>,
    /// Set when this commit also stores held changes of the incarnation (`take_held()`).
    held: Option<PlanHeld>,
}

/// Mutable state of one transaction.
struct State {
    context: Context,
    pending_operations: IndexMap<u64, BoxFuture<'static, ()>>,
    next_operation: u64,
    sealed: bool,
    has_table_write: bool,

    /// Atomic batch; conversation and entry writes stage eagerly, while task and document writes assemble later.
    writes: Vec<StorageWrite>,
    created_conversation_ids: HashSet<ConversationId>,
    fork_source_conversation_ids: HashSet<ConversationId>,
    fork_source_document_ids: HashSet<DocumentId>,
    /// One entry per task touched by a public read, candidate write, or document-owner lookup.
    tasks_by_id: IndexMap<TaskId, TransactionTask>,
    /// Submissions created by this transaction, by ID.
    submissions: IndexMap<SubmissionId, SubmissionRecord>,
    /// Submission settlements and placements in staging order; resolved against the latest candidate record during
    /// assembly.
    submission_changes: Vec<(SubmissionId, SubmissionChange)>,

    /// Write and publication plans of every staged incarnation, built during assembly.
    plans: Vec<DocumentPlan>,
    /// Every document acquisition or retirement marker in staging order.
    documents: Vec<DocumentEntry>,
    /// Latest transaction-local incarnation or retirement marker at each logical address, by index in `documents`.
    latest_document_by_address: HashMap<String, usize>,
}

impl State {
    fn task_entry(&mut self, id: TaskId) -> &mut TransactionTask {
        self.tasks_by_id.entry(id).or_default()
    }

    fn candidate(&self, id: TaskId) -> Option<AnyTaskRecord> {
        self.tasks_by_id
            .get(&id)
            .and_then(|task| task.write.as_ref())
            .map(|write| write.record.clone())
    }

    fn assert_open(&self) -> Result<(), AbortReason> {
        if self.sealed {
            return Err(error("Transaction has settled"));
        }
        Ok(())
    }

    fn abort_changes(&mut self) {
        for document in &mut self.documents {
            if let Some(change) = document.change.as_mut() {
                change.abort();
            }
        }
    }
}

struct Inner {
    host: Arc<dyn TransactionHost>,
    scope: TransactionScope,
    state: Mutex<State>,
}

/// Transaction for one Session commit callback.
///
/// Every asynchronous operation is tracked so callback settlement can reject and drain unfinished work. Session calls
/// one settlement method, then either discards prepared changes or adopts them once after Storage succeeds.
#[derive(Clone)]
pub struct Transaction {
    inner: Arc<Inner>,
}

impl Transaction {
    pub fn new(host: Arc<dyn TransactionHost>, context: Context, scope: TransactionScope) -> Self {
        Self {
            inner: Arc::new(Inner {
                host,
                scope,
                state: Mutex::new(State {
                    context,
                    pending_operations: IndexMap::new(),
                    next_operation: 0,
                    sealed: false,
                    has_table_write: false,
                    writes: Vec::new(),
                    created_conversation_ids: HashSet::new(),
                    fork_source_conversation_ids: HashSet::new(),
                    fork_source_document_ids: HashSet::new(),
                    tasks_by_id: IndexMap::new(),
                    submissions: IndexMap::new(),
                    submission_changes: Vec::new(),
                    plans: Vec::new(),
                    documents: Vec::new(),
                    latest_document_by_address: HashMap::new(),
                }),
            }),
        }
    }

    /// Internal: the context of the commit this transaction belongs to.
    pub fn context(&self) -> Context {
        self.inner.state.lock().context.clone()
    }

    /// Internal: whether a table write was staged, after which table reads throw `ReadAfterWrite`.
    pub fn has_table_write(&self) -> bool {
        self.inner.state.lock().has_table_write
    }

    /// Internal: whether this is a transaction of a commit of the Session behind `host`.
    pub fn owned_by(&self, host: &Arc<dyn TransactionHost>) -> bool {
        std::ptr::addr_eq(Arc::as_ptr(&self.inner.host), Arc::as_ptr(host))
    }

    fn host(&self) -> &Arc<dyn TransactionHost> {
        &self.inner.host
    }

    fn storage(&self) -> Arc<dyn Storage> {
        self.inner.host.storage()
    }

    // ─── Table reads ────────────────────────────────────────────────────────

    pub fn conversation(
        &self,
        id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<ConversationRecord>, AbortReason>> {
        self.read("conversation", |tx| {
            async move { tx.storage().conversation(id, &tx.context()).await }.boxed()
        })
    }

    pub fn entry(
        &self,
        id: EntryId,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        self.read_entry(None, id)
    }

    /// `entry(token, id)`: the entry when it is of the token's kind.
    pub fn entry_of<D>(
        &self,
        token: &Entry<D>,
        id: EntryId,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        self.read_entry(Some(token.kind.clone()), id)
    }

    fn read_entry(
        &self,
        kind: Option<String>,
        id: EntryId,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        self.read("entry", |tx| {
            async move {
                let entry = tx
                    .storage()
                    .entry(id, &tx.context())
                    .await?
                    .map(|stored| stored.entry);
                Ok(match kind {
                    None => entry,
                    Some(kind) => entry.filter(|entry| entry.kind == kind),
                })
            }
            .boxed()
        })
    }

    pub fn task(
        &self,
        id: TaskId,
    ) -> BoxFuture<'static, Result<Option<AnyTaskRecord>, AbortReason>> {
        self.read("task", |tx| {
            async move { tx.committed_task(id).await }.boxed()
        })
    }

    pub fn scan_conversations(
        &self,
        query: ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<ConversationRecord, Cursor>, AbortReason>> {
        self.read("scanConversations", |tx| {
            async move {
                tx.storage()
                    .scan_conversations(&query, limit, cursor.as_ref(), &tx.context())
                    .await
            }
            .boxed()
        })
    }

    pub fn scan_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        self.read("scanEntries", |tx| {
            async move {
                tx.storage()
                    .scan_entries(&query, limit, cursor.as_ref(), &tx.context())
                    .await
            }
            .boxed()
        })
    }

    pub fn latest_head_marker(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<HeadMarker>, AbortReason>> {
        self.read("latestHeadMarker", |tx| {
            async move {
                promise(tx.host().latest_head_marker(conversation_id, &tx.context())).await
            }
            .boxed()
        })
    }

    pub fn latest_entry_id(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<EntryId>, AbortReason>> {
        self.read("latestEntryId", |tx| {
            async move { promise(tx.host().latest_entry_id(conversation_id, &tx.context())).await }
                .boxed()
        })
    }

    pub fn scan_tasks(
        &self,
        query: TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<AnyTaskRecord, Cursor>, AbortReason>> {
        self.read("scanTasks", |tx| {
            async move {
                tx.storage()
                    .scan_tasks(&query, limit, cursor.as_ref(), &tx.context())
                    .await
            }
            .boxed()
        })
    }

    /// Committed submission record.
    pub fn submission(
        &self,
        id: SubmissionId,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>> {
        self.read("submission", |tx| {
            async move { tx.storage().submission(id, &tx.context()).await }.boxed()
        })
    }

    /// Committed submission with a conversation-scoped request ID.
    pub fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>> {
        let request_id = request_id.to_owned();
        self.read("submissionByRequest", |tx| {
            async move {
                tx.storage()
                    .submission_by_request(conversation_id, &request_id, &tx.context())
                    .await
            }
            .boxed()
        })
    }

    // ─── Table writes ───────────────────────────────────────────────────────

    pub fn create_conversation(
        &self,
        ownership: ConversationOwnership,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
        self.write(|tx| tx.stage_conversation(None, ownership, None).boxed())
    }

    /// Internal final-form bootstrap path for the reserved root identity.
    pub fn create_root_conversation(
        &self,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
        self.write(|tx| {
            tx.stage_conversation(
                None,
                ConversationOwnership::Ownerless,
                Some(ROOT_CONVERSATION_ID),
            )
            .boxed()
        })
    }

    pub fn fork_conversation(
        &self,
        parent_conversation_id: ConversationId,
        at: EntryId,
        ownership: ConversationOwnership,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
        let parent = ConversationParent {
            conversation_id: parent_conversation_id,
            at,
        };
        self.write(|tx| tx.stage_conversation(Some(parent), ownership, None).boxed())
    }

    async fn stage_conversation(
        self,
        parent: Option<ConversationParent>,
        ownership: ConversationOwnership,
        reserved_id: Option<ConversationId>,
    ) -> Result<ConversationRecord, AbortReason> {
        let owner_task_id = match ownership {
            ConversationOwnership::Task { task_id } => Some(task_id),
            ConversationOwnership::Ownerless => None,
        };
        let storage = self.storage();
        let id = match reserved_id {
            Some(id) => id,
            None => id_from_number(storage.mint_id().await?),
        };
        self.assert_open()?;
        let mut owner = None;
        if let Some(owner_task_id) = owner_task_id {
            let task = returned(self.current_task(owner_task_id)).await?;
            self.assert_open()?;
            let Some(task) = task else {
                return Err(error(format!(
                    "Conversation owner task {owner_task_id} does not exist"
                )));
            };
            owner = Some(ConversationOwner {
                conversation_id: task.conversation_id,
                task_id: owner_task_id,
            });
        }
        let record = ConversationRecord { id, parent, owner };
        let copies = match parent {
            None => Vec::new(),
            Some(parent) => {
                prepare_fork_document_copies(
                    &*storage,
                    parent.conversation_id,
                    parent.at,
                    id,
                    &self.context(),
                )
                .await?
            }
        };
        {
            let mut state = self.inner.state.lock();
            state.assert_open()?;
            for copy in copies {
                state.fork_source_document_ids.insert(copy.source.id);
                let address = address_of(&copy.record);
                let entry = DocumentEntry {
                    address_id: address_id(&address),
                    address,
                    definition: None,
                    draft_promise: None,
                    target: Some(DocumentTarget::ForkCopy {
                        record: copy.record,
                        source: copy.source,
                    }),
                    change: None,
                    prepared: None,
                    retire_on_commit: false,
                };
                let key = entry.address_id.clone();
                state.documents.push(entry);
                let index = state.documents.len() - 1;
                state.latest_document_by_address.insert(key, index);
            }
            if let Some(parent) = parent {
                state
                    .fork_source_conversation_ids
                    .insert(parent.conversation_id);
            }
            state.created_conversation_ids.insert(id);
            state.writes.push(StorageWrite::Conversation {
                value: record.clone(),
            });
        }
        promise(self.host().conversation_created(&self, &record)).await?;
        self.assert_open()?;
        Ok(record)
    }

    pub fn append_entry(
        &self,
        conversation_id: ConversationId,
        value: EntryDraft,
    ) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
        self.append_entry_draft(conversation_id, value)
    }

    /// `appendEntry(token, conversationId, value)`: the draft `{ ...value, kind: token.kind }`.
    pub fn append_typed_entry<D: Serialize>(
        &self,
        token: &Entry<D>,
        conversation_id: ConversationId,
        value: TypedEntryDraft<D>,
    ) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
        match value.with_kind(&token.kind) {
            Ok(draft) => self.append_entry_draft(conversation_id, draft),
            Err(failure) => future::ready(Err(type_error(failure.to_string()))).boxed(),
        }
    }

    fn append_entry_draft(
        &self,
        conversation_id: ConversationId,
        value: EntryDraft,
    ) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
        self.write(|tx| {
            async move {
                tx.require_conversation(conversation_id).await?;
                tx.assert_open()?;
                let id: EntryId = id_from_number(tx.storage().mint_id().await?);
                tx.assert_open()?;
                // `copyJson` of the record throws for data nested deeper than the stack holds; Rust drops such data
                // without recursion.
                let mut value = value;
                if let Some(data) = value
                    .data
                    .take_if(|data| pi_js::depth::check_depth(data).is_err())
                {
                    pi_js::drop_deep(data);
                    return Err(AbortReason::error(pi_js::StackOverflow));
                }
                if value.model.iter().flatten().any(too_deep_message) {
                    return Err(AbortReason::error(pi_js::StackOverflow));
                }
                // The copy also throws for a message holding a non-finite number, which serde would write as `null`.
                if let Some(model) = &value.model {
                    copy_json(
                        model,
                        Some(CopyJsonOptions {
                            omit_undefined_properties: true,
                        }),
                    )
                    .map_err(CopyJsonError::into_abort_reason)?;
                }
                // Undefined `head` and `byTaskId` are omitted.
                let record = value.into_record(id, conversation_id, tx.inner.scope.task_id);
                tx.inner.state.lock().writes.push(StorageWrite::Entry {
                    value: record.clone(),
                });
                Ok(record)
            }
            .boxed()
        })
    }

    pub fn create_task(
        &self,
        task: &dyn CreatableTask,
        input: JsonValue,
        options: TaskCreationOptions,
    ) -> BoxFuture<'static, Result<TaskId, AbortReason>> {
        let kind = task.name().to_owned();
        let version = task.version();
        // Run before the first await, as the task is borrowed; its error is reported where upstream calls it.
        let checkpoint = task.initial_json(&input);
        self.write(|tx| {
            async move {
                let TaskCreationOptions {
                    mut options,
                    submission_ids,
                } = options;
                if let Some(submission_ids) = submission_ids {
                    let mut trace = None;
                    let mut links: Option<Vec<TelemetryCarrier>> = None;
                    for (index, id) in submission_ids.iter().enumerate() {
                        let staged = tx.inner.state.lock().submissions.get(id).cloned();
                        let submission = match staged {
                            Some(submission) => Some(submission),
                            None => tx.storage().submission(*id, &tx.context()).await?,
                        };
                        let carrier = submission.and_then(|submission| submission.trace);
                        if index == 0 {
                            trace = Some(match carrier {
                                Some(carrier) => TaskTrace::Carrier(carrier),
                                None => TaskTrace::Root,
                            });
                        } else if let Some(carrier) = carrier {
                            links.get_or_insert_with(Vec::new).push(carrier);
                        }
                    }
                    options.trace = trace;
                    options.links = links;
                }
                let mut owner = None;
                if let TaskOwnership::Task { task_id } = options.ownership {
                    // Validated again against the owner's final candidate during assembly.
                    let found = returned(tx.current_task(task_id)).await?;
                    tx.assert_open()?;
                    let Some(found) = found else {
                        return Err(error(format!("Task owner {task_id} does not exist")));
                    };
                    if options.background == Some(true) {
                        return Err(type_error("A child task cannot be background"));
                    }
                    if let Some(conversation_id) = options.conversation_id
                        && conversation_id != found.conversation_id
                    {
                        return Err(error(format!(
                            "A child task lives in its owner's conversation {}",
                            found.conversation_id
                        )));
                    }
                    owner = Some(found);
                }
                let conversation_id = owner
                    .as_ref()
                    .map(|owner| owner.conversation_id)
                    .or(options.conversation_id)
                    .or(tx.inner.scope.conversation_id);
                let Some(conversation_id) = conversation_id else {
                    return Err(type_error(
                        "Tx.createTask() requires options.conversationId",
                    ));
                };
                tx.require_conversation(conversation_id).await?;
                tx.assert_open()?;
                let checkpoint = checkpoint?;
                let id: TaskId = id_from_number(tx.storage().mint_id().await?);
                tx.assert_open()?;
                let trace = match options.trace {
                    Some(TaskTrace::Root) => None,
                    Some(TaskTrace::Carrier(carrier)) => Some(carrier),
                    None => {
                        let telemetry = tx.context().telemetry();
                        telemetry
                            .propagation()
                            .and_then(|propagation| propagation.inject(&*telemetry))
                    }
                };
                let record = AnyTaskRecord {
                    trace,
                    links: options.links,
                    id,
                    conversation_id,
                    kind,
                    version,
                    input,
                    owner: owner.map(|owner| owner.id),
                    background: options.background.unwrap_or(false),
                    abort_requested: false,
                    abort_reason: None,
                    abandon_on_restart: (options.abandon_on_restart == Some(true)).then_some(true),
                    state: TaskState::Pending {
                        checkpoint,
                        wake: None,
                    },
                    started_at: None,
                    ended_at: None,
                    restarts: None,
                    memos: None,
                    // Creation's order is the record type's default order.
                    key_order: KeyOrder::default(),
                };
                tx.inner.state.lock().tasks_by_id.insert(
                    id,
                    TransactionTask {
                        write: Some(TaskWrite {
                            kind: TaskWriteKind::Create,
                            record,
                        }),
                        ..TransactionTask::default()
                    },
                );
                Ok(id)
            }
            .boxed()
        })
    }

    /// Create a raw submission record with a fresh ID; no admission rules apply.
    pub fn create_submission(
        &self,
        create: SubmissionCreate,
    ) -> BoxFuture<'static, Result<SubmissionRecord, AbortReason>> {
        self.write(|tx| {
            async move {
                if let Some(request_id) = &create.request_id {
                    check_identity(Identity::RequestId, request_id).map_err(AbortReason::error)?;
                }
                tx.require_conversation(create.conversation_id).await?;
                tx.assert_open()?;
                let id: SubmissionId = id_from_number(tx.storage().mint_id().await?);
                tx.assert_open()?;
                let record = create.with_id(id);
                tx.inner.state.lock().submissions.insert(id, record.clone());
                Ok(record)
            }
            .boxed()
        })
    }

    /// Settle a submission. Resolved during assembly against the transaction's latest candidate record, falling back
    /// to committed state, so it is not a caller table read and works after the first table write.
    pub fn settle_submission(
        &self,
        id: SubmissionId,
        settlement: SubmissionSettlement,
    ) -> Result<(), AbortReason> {
        let mut state = self.inner.state.lock();
        state.assert_open()?;
        state.has_table_write = true;
        state
            .submission_changes
            .push((id, SubmissionChange::Settlement(settlement)));
        Ok(())
    }

    /// Place a queued submission at `entry`; resolved during assembly like `settle_submission()`.
    pub fn place_submission(&self, id: SubmissionId, entry: EntryId) -> Result<(), AbortReason> {
        let mut state = self.inner.state.lock();
        state.assert_open()?;
        state.has_table_write = true;
        state
            .submission_changes
            .push((id, SubmissionChange::Placed { entry }));
        Ok(())
    }

    /// Deliver a signal to a task (spec suspendable §3.2): a read of the task, then a write of it when the key
    /// changes. The read check and the read's place in the transaction happen at the call, as upstream's
    /// `#read()` does before its first `await`, so deliveries started together are all reads.
    pub fn signal<T: Serialize + Send + Sync + 'static>(
        &self,
        task_id: TaskId,
        token: &SignalToken<T>,
        key: &str,
        value: T,
    ) -> BoxFuture<'static, Result<SignalResult, AbortReason>> {
        let token = token.clone();
        let key = key.to_owned();
        self.read("signal", |tx| {
            async move {
                let committed = tx.committed_task(task_id);
                // Upstream's `await` yields even when the read has settled: deliveries started together all pass the
                // read check before the first one stages its write.
                yield_once().await;
                let committed = committed.await?;
                // Read after the await: a delivery started alongside, in `join!`, may have staged the key since.
                let record = tx.inner.state.lock().candidate(task_id).or(committed);
                let delivered =
                    deliver_signal(record.as_ref(), &token, &key, &value, tx.host().now()?)?;
                if let Some(record) = delivered.record {
                    tx.set_task(record)?;
                }
                Ok(delivered.result)
            }
            .boxed()
        })
    }

    /// Internal: replace one task record. Tasks change their own state through their runtime. A live replacement keeps
    /// the memos an earlier write of this transaction staged, so no write erases another.
    pub fn set_task(&self, value: AnyTaskRecord) -> Result<(), AbortReason> {
        let mut state = self.inner.state.lock();
        state.assert_open()?;
        state.has_table_write = true;
        self.stage_task(&mut state, value)
    }

    /// Stage a task record over the transaction's candidate, also during assembly.
    fn stage_task(&self, state: &mut State, value: AnyTaskRecord) -> Result<(), AbortReason> {
        let task = state.task_entry(value.id);
        let candidate = task.write.as_ref().map(|write| &write.record);
        if let Some(candidate) = candidate {
            if candidate.state.status() == TaskStatus::Terminal {
                return Err(error(format!(
                    "Task {} already has a terminal candidate",
                    value.id
                )));
            }
            if candidate.conversation_id != value.conversation_id {
                return Err(error(format!(
                    "Task {} cannot change conversations",
                    value.id
                )));
            }
        }
        // A live replacement keeps the memos an earlier write staged, such as a signal delivered to a task whose own
        // commit then changes its state: no write erases another.
        let status = value.state.status();
        let kept = candidate
            .and_then(|candidate| candidate.memos.as_ref())
            .filter(|_| status != TaskStatus::Terminal && status != TaskStatus::Completing);
        let composed = match kept {
            Some(kept) => {
                // `{ ...value, memos: { ...candidate.memos, ...value.memos } }`.
                let mut memos: Memos = kept.clone();
                for (name, memo) in value.memos.iter().flatten() {
                    memos.insert(name.clone(), memo.clone());
                }
                let key_order = spread_keys(&value, &["memos"]);
                AnyTaskRecord {
                    memos: Some(memos),
                    key_order,
                    ..value
                }
            }
            None => value,
        };
        let stamped = self.stamp_times(composed, candidate)?;
        let kind = match task.write.as_ref().map(|write| write.kind) {
            Some(TaskWriteKind::Create) => TaskWriteKind::Create,
            _ => TaskWriteKind::Replace,
        };
        task.write = Some(TaskWrite {
            kind,
            record: stamped,
        });
        Ok(())
    }

    /// Internal: candidate records of the tasks this transaction created or replaced so far.
    pub fn staged_tasks(&self) -> Vec<AnyTaskRecord> {
        let state = self.inner.state.lock();
        state
            .tasks_by_id
            .values()
            .filter_map(|task| task.write.as_ref().map(|write| write.record.clone()))
            .collect()
    }

    /// Internal: IDs of the tasks this transaction creates.
    pub fn created_task_ids(&self) -> Vec<TaskId> {
        let state = self.inner.state.lock();
        state
            .tasks_by_id
            .iter()
            .filter(|(_, task)| {
                task.write
                    .as_ref()
                    .is_some_and(|write| write.kind == TaskWriteKind::Create)
            })
            .map(|(id, _)| *id)
            .collect()
    }

    /// Internal: conversations this transaction created or forked so far.
    pub fn staged_conversations(&self) -> Vec<ConversationRecord> {
        let state = self.inner.state.lock();
        state
            .writes
            .iter()
            .filter_map(|write| match write {
                StorageWrite::Conversation { value } => Some(value.clone()),
                _ => None,
            })
            .collect()
    }

    // ─── Documents ──────────────────────────────────────────────────────────

    /// The draft of the document at the token's address, created from `seed` (families) or `initial()` when absent.
    /// The address is resolved, checked and staged, and the acquisition started, at the call, as upstream's does
    /// before its first `await`: two calls for one address share one acquisition however their futures are polled.
    pub fn doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        seed: Option<JsonValue>,
    ) -> BoxFuture<'static, Result<Draft, AbortReason>> {
        match self.begin_doc(token, &args, seed) {
            Ok(draft) => {
                start(&draft);
                draft.boxed()
            }
            Err(error) => future::ready(Err(error)).boxed(),
        }
    }

    fn begin_doc(
        &self,
        token: &AnyDocToken,
        args: &DocArgs,
        seed: Option<JsonValue>,
    ) -> Result<Tracked<Draft>, AbortReason> {
        let mut state = self.inner.state.lock();
        state.assert_open()?;
        let definition = token.definition.clone();
        let resolved = resolve_address(&definition, args).map_err(AbortReason::error)?;
        assert_task_documents_open(&state, &resolved)?;
        let latest = state.latest_document_by_address.get(&resolved.id).copied();
        if let Some(latest) = latest
            && !state.documents[latest].retire_on_commit
        {
            if let Some(draft) = &state.documents[latest].draft_promise {
                return Ok(draft.clone());
            }
            if let Some(DocumentTarget::ForkCopy { record, source }) =
                state.documents[latest].target.clone()
            {
                let acquisition = self
                    .clone()
                    .acquire_fork_copy(latest, definition, record, source)
                    .boxed();
                let draft = self.track(&mut state, acquisition);
                state.documents[latest].draft_promise = Some(draft.clone());
                return Ok(draft);
            }
        }
        let seed = if definition.family { seed } else { None };
        let skip_load = latest.is_some_and(|latest| state.documents[latest].retire_on_commit);
        state.documents.push(DocumentEntry {
            address_id: resolved.id.clone(),
            address: resolved.address,
            definition: Some(definition),
            draft_promise: None,
            target: None,
            change: None,
            prepared: None,
            retire_on_commit: false,
        });
        let index = state.documents.len() - 1;
        state.latest_document_by_address.insert(resolved.id, index);
        // Capture retirement before awaiting so a pending old acquisition and its replacement stay distinct.
        let acquisition = self.clone().acquire(index, seed, skip_load).boxed();
        let draft = self.track(&mut state, acquisition);
        state.documents[index].draft_promise = Some(draft.clone());
        Ok(draft)
    }

    /// The retirement is staged, and its lookup started, at the call, as upstream's before its first `await`.
    pub fn retire_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        match self.begin_retire_doc(token, &args) {
            Ok(Some(retirement)) => {
                start(&retirement);
                retirement.boxed()
            }
            Ok(None) => future::ready(Ok(())).boxed(),
            Err(error) => future::ready(Err(error)).boxed(),
        }
    }

    /// The synchronous part of `retire_doc()`: `None` when nothing is left to wait for.
    fn begin_retire_doc(
        &self,
        token: &AnyDocToken,
        args: &DocArgs,
    ) -> Result<Option<Tracked<()>>, AbortReason> {
        let mut state = self.inner.state.lock();
        state.assert_open()?;
        let definition = token.definition.clone();
        let resolved = resolve_address(&definition, args).map_err(AbortReason::error)?;
        let latest = state.latest_document_by_address.get(&resolved.id).copied();
        if let Some(latest) = latest {
            let entry = &mut state.documents[latest];
            if entry.retire_on_commit {
                return Ok(None);
            }
            if let Some(DocumentTarget::ForkCopy { record, .. }) = &entry.target {
                check_record_scope(&definition, record).map_err(AbortReason::error)?;
                entry.retire_on_commit = true;
                return Ok(None);
            }
            if let Some(draft) = entry.draft_promise.clone() {
                // Retirement of an acquired draft persists its final content before retirement.
                entry.retire_on_commit = true;
                let operation = async move { draft.await.map(|_| ()) }.boxed();
                return Ok(Some(self.track(&mut state, operation)));
            }
        }
        Ok(Some(
            self.begin_retirement(&mut state, definition, resolved),
        ))
    }

    fn begin_retirement(
        &self,
        state: &mut State,
        definition: Arc<AnyDocDefinition>,
        resolved: ResolvedAddress,
    ) -> Tracked<()> {
        state.documents.push(DocumentEntry {
            address_id: resolved.id.clone(),
            address: resolved.address,
            definition: Some(definition),
            draft_promise: None,
            target: None,
            change: None,
            prepared: None,
            retire_on_commit: true,
        });
        let index = state.documents.len() - 1;
        state.latest_document_by_address.insert(resolved.id, index);
        let operation = self.clone().find_retirement(index).boxed();
        self.track(state, operation)
    }

    async fn acquire(
        self,
        index: usize,
        seed: Option<JsonValue>,
        skip_load: bool,
    ) -> Result<Draft, AbortReason> {
        let (definition, address_id, address) = {
            let state = self.inner.state.lock();
            let entry = &state.documents[index];
            (
                entry
                    .definition
                    .clone()
                    .expect("an acquisition has a definition"),
                entry.address_id.clone(),
                entry.address.clone(),
            )
        };
        let loaded = if skip_load {
            None
        } else {
            // `await this.#host.load(...)`: the load's synchronous part (a cache hit's touch) runs at the call, and the
            // acquisition goes on a microtask later, also when the load found the document at once.
            promise(
                self.host()
                    .load(&definition, &address_id, &address, &self.context()),
            )
            .await?
        };
        self.assert_open()?;
        if let Some(loaded) = loaded {
            check_record_scope(&definition, &loaded.record).map_err(AbortReason::error)?;
            check_record_version(&definition, &loaded.record, loaded.stored_version())
                .map_err(document_error)?;
            let change = loaded.tracker.begin_change();
            let draft = change.state().map_err(AbortReason::error);
            let mut state = self.inner.state.lock();
            let entry = &mut state.documents[index];
            entry.target = Some(DocumentTarget::Loaded { document: loaded });
            entry.change = Some(change);
            return draft;
        }
        match address.scope {
            DocumentScope::Conversation { conversation_id } => {
                self.require_conversation(conversation_id).await?;
            }
            DocumentScope::Task { task_id } => {
                let task = returned(self.current_task(task_id)).await?;
                let Some(task) = task else {
                    return Err(error(format!("Task {task_id} does not exist")));
                };
                if task.state.status() == TaskStatus::Terminal {
                    return Err(error(format!("Task {task_id} is terminal")));
                }
            }
            DocumentScope::Session => {}
        }
        self.assert_open()?;
        let value = strict_json(definition.initial(seed.as_ref())?)?;
        let id: DocumentId = id_from_number(self.storage().mint_id().await?);
        self.assert_open()?;
        let tracker = Arc::new(track(value));
        let change = tracker.begin_change();
        let draft = change.state().map_err(AbortReason::error);
        let mut state = self.inner.state.lock();
        let entry = &mut state.documents[index];
        entry.target = Some(DocumentTarget::Created {
            record: document_create(&definition, &address, id),
            version: definition.version,
            tracker,
        });
        entry.change = Some(change);
        draft
    }

    async fn acquire_fork_copy(
        self,
        index: usize,
        definition: Arc<AnyDocDefinition>,
        record: DocumentCreate,
        source: DocumentCopySource,
    ) -> Result<Draft, AbortReason> {
        let stored = self
            .storage()
            .document(source.id, source.at, &self.context())
            .await?;
        self.assert_open()?;
        let Some(stored) = stored else {
            return Err(error(format!(
                "Fork source document {} cannot be read",
                source.id
            )));
        };
        if !matches!(stored.record.scope, DocumentScope::Conversation { .. })
            || stored.record.kind != record.kind
            || stored.record.key != record.key
            || stored.record.history != record.history
            || stored.record.fork != record.fork
        {
            return Err(error(format!(
                "Fork source document {} does not match the copied record",
                source.id
            )));
        }
        let value = materialize_document_value(&definition, &record, stored.version, stored.value)
            .map_err(document_error)?;
        let tracker = Arc::new(track(value));
        let change = tracker.begin_change();
        let draft = change.state().map_err(AbortReason::error);
        let mut state = self.inner.state.lock();
        let entry = &mut state.documents[index];
        let version = definition.version;
        entry.definition = Some(definition);
        entry.target = Some(DocumentTarget::Created {
            record,
            version,
            tracker,
        });
        entry.change = Some(change);
        draft
    }

    async fn find_retirement(self, index: usize) -> Result<(), AbortReason> {
        let (definition, address_id, address) = {
            let state = self.inner.state.lock();
            let entry = &state.documents[index];
            (
                entry
                    .definition
                    .clone()
                    .expect("a retirement lookup has a definition"),
                entry.address_id.clone(),
                entry.address.clone(),
            )
        };
        if let Some(gate) = self.host().touch(&document_key(&address_id)) {
            gate.await?;
        }
        let record = match self.host().cached(&address_id) {
            Some(loaded) => Some(loaded.record.clone()),
            None => {
                self.storage()
                    .find_document(&address, DocumentPoint::Current, &self.context())
                    .await?
            }
        };
        self.assert_open()?;
        let Some(record) = record else {
            return Ok(());
        };
        check_record_scope(&definition, &record).map_err(AbortReason::error)?;
        self.inner.state.lock().documents[index].target =
            Some(DocumentTarget::RetireOnly { record });
        Ok(())
    }

    // ─── Settlement ─────────────────────────────────────────────────────────

    /// Seal after callback failure: abort every change and observe every pending operation.
    pub async fn settle_failure(&self) {
        let pending = {
            let mut state = self.inner.state.lock();
            state.sealed = true;
            state.abort_changes();
            std::mem::take(&mut state.pending_operations)
        };
        futures::future::join_all(pending.into_values()).await;
        self.inner.state.lock().context = BACKGROUND_CONTEXT.clone();
    }

    /// Seal after callback success, prepare every open change, and assemble the atomic batch.
    /// Any failure aborts every change before Storage admission.
    pub async fn settle_success(&self) -> Result<Vec<StorageWrite>, AbortReason> {
        let prepared = {
            let mut state = self.inner.state.lock();
            state.sealed = true;
            if !state.pending_operations.is_empty() {
                state.abort_changes();
                Err(std::mem::take(&mut state.pending_operations))
            } else {
                // Synchronously prepare every open change; this revokes every draft.
                let mut prepared = Ok(());
                for document in &mut state.documents {
                    if let Some(change) = document.change.as_mut() {
                        match change.prepare() {
                            Ok(value) => document.prepared = Some(value),
                            Err(failure) => {
                                prepared = Err(tracker_error(failure));
                                break;
                            }
                        }
                    }
                }
                Ok(prepared)
            }
        };
        let result = match prepared {
            Err(pending) => {
                futures::future::join_all(pending.into_values()).await;
                Err(error(
                    "Session commit callback settled before its pending Tx operations",
                ))
            }
            Ok(prepared) => {
                let result = match prepared {
                    // `return await this.#assemble()`.
                    Ok(()) => returned(self.assemble()).await,
                    Err(failure) => Err(failure),
                };
                if result.is_err() {
                    self.inner.state.lock().abort_changes();
                }
                result
            }
        };
        self.inner.state.lock().context = BACKGROUND_CONTEXT.clone();
        result
    }

    /// Abort every prepared change after Storage failure or when no write is required.
    pub fn discard(&self) {
        #[cfg(feature = "test-hooks")]
        crate::session::core_thread::run_spy(&DISCARD_SPY, |hook| hook());
        self.inner.state.lock().abort_changes();
    }

    /// The atomic batch as it is now: what `settle_success()` returned, with the held changes `take_held()` stored.
    pub fn writes(&self) -> Vec<StorageWrite> {
        self.inner.state.lock().writes.clone()
    }

    /// Internal: what a deferred commit holds in memory instead of storing (`CommitPersistence`), each changed
    /// incarnation with its operations and whether they selected a base; `None` when the commit must be stored. It may
    /// be held only when every write changes an existing `latest`, `initial`-fork conversation document at its stored
    /// version.
    pub fn holdable(&self) -> Option<Vec<HeldChange>> {
        let state = self.inner.state.lock();
        if state
            .writes
            .iter()
            .any(|write| !matches!(write, StorageWrite::DocumentChange { .. }))
        {
            return None;
        }
        let mut held = Vec::new();
        for plan in &state.plans {
            if plan.content.is_none() && !plan.retire {
                continue;
            }
            let Some(StorageWrite::DocumentChange { content, .. }) = &plan.content else {
                return None;
            };
            let change = plan.change.as_ref()?;
            let loaded = change.loaded.as_ref()?;
            if plan.retire {
                return None;
            }
            let record = &loaded.record;
            if !matches!(record.scope, DocumentScope::Conversation { .. })
                || record.history != Some(DocumentHistory::Latest)
                || record.fork != Some(DocumentFork::Initial)
            {
                return None;
            }
            // A migration stores a base at once.
            if loaded.stored_version() != change.version {
                return None;
            }
            held.push(HeldChange {
                loaded: loaded.clone(),
                ops: change.ops.clone(),
                base: matches!(content, DocumentContent::Base { .. }),
            });
        }
        Some(held)
    }

    /// Internal: adopt a held commit (`holdable()`) in memory only. Trackers advance by pointer swap; stored versions
    /// and delta counts stay, as nothing was stored. Returns its publication for the Session's own observers.
    pub fn adopt_held(&self) -> Result<Vec<DocumentCommitChange>, AbortReason> {
        #[cfg(feature = "test-hooks")]
        run_spy(&ADOPT_HELD_SPY)?;
        let state = self.inner.state.lock();
        let mut publications = Vec::new();
        for plan in &state.plans {
            // Every plan of a held commit changes or reads a loaded incarnation (`holdable()`).
            let change = plan
                .change
                .as_ref()
                .expect("a held commit changes loaded incarnations");
            let prepared = &change.prepared;
            if prepared.ops().is_empty() {
                prepared.abort();
                continue;
            }
            change.tracker.adopt(prepared).map_err(tracker_error)?;
            let loaded = change
                .loaded
                .as_ref()
                .expect("a held commit changes loaded incarnations");
            publications.push(DocumentCommitChange::Change {
                record: loaded.record.clone(),
                conversation_id: plan.conversation_id,
                version: change.version,
                value: prepared.value().clone(),
                ops: change.ops.clone(),
            });
        }
        Ok(publications)
    }

    /// Internal: store the held changes of every incarnation this commit reads or writes in front of its own, so a
    /// stored document never misses an operation its later ones build on. Called right before Storage admission, after
    /// every fallible step, because it empties the holds: a failure earlier keeps them. Returns the holds it took.
    pub fn take_held<H: AsRef<HeldDocument>>(
        &self,
        held: impl Fn(DocumentId) -> Option<H>,
    ) -> Vec<H> {
        let mut taken = Vec::new();
        let mut state = self.inner.state.lock();
        let State { plans, writes, .. } = &mut *state;
        for plan in plans.iter_mut() {
            // A new incarnation holds nothing yet.
            let PlanRecord::Committed(record) = &plan.record else {
                continue;
            };
            let id = record.id;
            let scope = record.scope;
            let Some(hold) = held(id) else {
                continue;
            };
            let own = match &plan.content {
                Some(StorageWrite::DocumentChange { content, .. }) => Some(content.clone()),
                _ => None,
            };
            let hold_ref = hold.as_ref();
            let (ops, value) = match &plan.change {
                Some(change) => (change.ops.clone(), change.prepared.value().clone()),
                None => (empty_operations(), hold_ref.loaded.tracker.value()),
            };
            let stored = store_held(hold_ref, &ops, value, hold_ref.loaded.value_version);
            // A base this commit selected or must write covers what was held.
            let content = match &own {
                Some(own @ DocumentContent::Base { .. }) => own.clone(),
                _ => stored.content,
            };
            let write = StorageWrite::DocumentChange { id, content };
            if own.is_some() {
                let at = writes
                    .iter()
                    .position(|candidate| {
                        matches!(candidate, StorageWrite::DocumentChange { id: change, .. } if *change == id)
                    })
                    .expect("a plan's content is in the batch");
                writes[at] = write.clone();
            } else {
                insert_before_retirement(writes, write.clone());
            }
            if !plan.retire {
                plan.held = Some(PlanHeld {
                    ops: stored.ops,
                    observed: own.is_some(),
                });
            }
            plan.content = Some(write);
            // Held documents are conversation documents; one this commit only read has no owner resolved yet.
            if let DocumentScope::Conversation { conversation_id } = scope {
                plan.conversation_id = Some(conversation_id);
            }
            taken.push(hold);
        }
        taken
    }

    /// Internal: the keys this commit writes, once settled (and after `take_held()`), for the Session's unpublished
    /// write set: its table records, and the address and incarnation of every document it creates, changes, or
    /// retires, with the scope of every incarnation it creates or retires.
    pub fn write_keys(&self) -> Vec<String> {
        let state = self.inner.state.lock();
        let mut keys = Vec::new();
        table_keys(&state.writes, &mut keys);
        for plan in &state.plans {
            if plan.content.is_none() && !plan.retire {
                continue;
            }
            keys.push(document_key(&plan.address_id));
            keys.push(incarnation_key(plan.record.id()));
            if plan.retire || matches!(plan.record, PlanRecord::New(_)) {
                keys.push(scope_key(&plan.record.scope()));
            }
        }
        keys
    }

    /// Adopt every prepared change by pointer swap after Storage success and describe the publication.
    pub fn adopt(&self, seq: Seq) -> Result<AdoptedDocuments, AbortReason> {
        #[cfg(feature = "test-hooks")]
        run_spy(&ADOPT_SPY)?;
        let state = self.inner.state.lock();
        let mut publications = Vec::new();
        // Only when the commit stored held changes: then what Storage got differs from what memory adopted.
        let mut stored: Option<Vec<DocumentCommitChange>> = None;
        for plan in &state.plans {
            let committed = matches!(plan.record, PlanRecord::Committed(_));
            let mut record = match &plan.record {
                PlanRecord::Committed(record) => record.clone(),
                PlanRecord::New(record) => record.clone().stamp(seq),
            };
            if plan.retire {
                record.retired_at = Some(seq);
            }
            if let Some(change) = &plan.change {
                let prepared = &change.prepared;
                // A new incarnation is adopted unless it retires in the same commit; a loaded one only when it
                // changed.
                let adopts = match &change.loaded {
                    None => !plan.retire,
                    Some(_) => !prepared.ops().is_empty(),
                };
                if adopts {
                    change.tracker.adopt(prepared).map_err(tracker_error)?;
                } else {
                    prepared.abort();
                }
                if let Some(loaded) = &change.loaded {
                    if loaded.stored_version() < change.version {
                        loaded.set_stored_version(change.version);
                    }
                    if let Some(StorageWrite::DocumentChange { content, .. }) = &plan.content {
                        if matches!(content, DocumentContent::Base { .. }) {
                            loaded.set_deltas_since_base(0);
                        } else {
                            loaded.set_deltas_since_base(loaded.deltas_since_base() + 1);
                        }
                    }
                } else if !plan.retire {
                    self.host().install(Arc::new(LoadedDocument::new(
                        plan.address_id.clone(),
                        record.clone(),
                        change.version,
                        change.version,
                        0,
                        change.tracker.clone(),
                    )));
                }
            }
            if plan.retire && committed {
                self.host().evict(&plan.address_id, record.id);
            }
            let Some(publication) = describe(plan, record) else {
                continue;
            };
            let Some(held) = &plan.held else {
                if let Some(stored) = stored.as_mut() {
                    stored.push(publication.clone());
                }
                publications.push(publication);
                continue;
            };
            let stored = stored.get_or_insert_with(|| publications.clone());
            if held.observed {
                publications.push(publication.clone());
            }
            // Only a document change of a loaded incarnation carries held operations; a retirement is published alone.
            stored.push(match publication {
                DocumentCommitChange::Change {
                    record,
                    conversation_id,
                    version,
                    value,
                    ..
                } => DocumentCommitChange::Change {
                    record,
                    conversation_id,
                    version,
                    value,
                    ops: held.ops.clone(),
                },
                publication => publication,
            });
        }
        let stored = stored.unwrap_or_else(|| publications.clone());
        Ok(AdoptedDocuments {
            observed: publications,
            stored,
        })
    }

    async fn assemble(&self) -> Result<Vec<StorageWrite>, AbortReason> {
        let storage = self.storage();
        {
            let mut state = self.inner.state.lock();
            let State {
                documents, plans, ..
            } = &mut *state;
            for document in documents.iter_mut() {
                if let Some(plan) = plan_document(document) {
                    plans.push(plan);
                }
            }
            reject_fork_source_writes(&state)?;
        }
        returned(self.validate_owners()).await?;
        let replaced: Vec<(TaskId, AnyTaskRecord)> = {
            let state = self.inner.state.lock();
            state
                .tasks_by_id
                .iter()
                .filter_map(|(id, task)| match &task.write {
                    Some(TaskWrite {
                        kind: TaskWriteKind::Replace,
                        record,
                    }) => Some((*id, record.clone())),
                    _ => None,
                })
                .collect()
        };
        for (id, record) in replaced {
            let committed = promise(self.committed_task(id)).await?;
            let Some(committed) = committed else {
                return Err(error(format!("Task {id} does not exist")));
            };
            if committed.state.status() == TaskStatus::Terminal {
                return Err(error(format!("Task {id} is already terminal")));
            }
            if committed.conversation_id != record.conversation_id {
                return Err(error(format!("Task {id} cannot change conversations")));
            }
        }

        // Terminal settlement retires every task document, including ones created by this transaction.
        let terminal_task_ids: IndexSet<TaskId> = {
            let state = self.inner.state.lock();
            state
                .tasks_by_id
                .values()
                .filter_map(|task| task.write.as_ref())
                .filter(|write| write.record.state.status() == TaskStatus::Terminal)
                .map(|write| write.record.id)
                .collect()
        };
        if !terminal_task_ids.is_empty() {
            let mut retiring = HashSet::new();
            {
                let mut state = self.inner.state.lock();
                for plan in &mut state.plans {
                    let DocumentScope::Task { task_id } = plan.record.scope() else {
                        continue;
                    };
                    if !terminal_task_ids.contains(&task_id) {
                        continue;
                    }
                    plan.retire = true;
                    retiring.insert(plan.record.id());
                }
            }
            let retire = |record: DocumentRecord, retiring: &mut HashSet<DocumentId>| {
                if !retiring.insert(record.id) {
                    return;
                }
                let address_id = address_id(&address_of(&record));
                self.inner.state.lock().plans.push(DocumentPlan {
                    record: PlanRecord::Committed(record),
                    address_id,
                    retire: true,
                    content: None,
                    change: None,
                    conversation_id: None,
                    held: None,
                });
            };
            for task_id in terminal_task_ids {
                let created = {
                    let state = self.inner.state.lock();
                    state.tasks_by_id.get(&task_id).is_some_and(|task| {
                        task.write
                            .as_ref()
                            .is_some_and(|write| write.kind == TaskWriteKind::Create)
                    })
                };
                if created {
                    continue;
                }
                // The Session knows the documents of the tasks it created; any other task's are scanned.
                if let Some(gate) = self
                    .host()
                    .touch(&scope_key(&DocumentScope::Task { task_id }))
                {
                    gate.await?;
                }
                if let Some(known) = self.host().task_documents(task_id) {
                    for record in known {
                        retire(record, &mut retiring);
                    }
                    continue;
                }
                let mut cursor: Option<Cursor> = None;
                loop {
                    let page = storage
                        .scan_documents(
                            &DocumentQuery {
                                scope: DocumentScope::Task { task_id },
                                at: DocumentPoint::Current,
                                kind: None,
                            },
                            INTERNAL_SCAN_PAGE_SIZE,
                            cursor.as_ref(),
                            &self.context(),
                        )
                        .await?;
                    for record in page.items {
                        retire(record, &mut retiring);
                    }
                    cursor = page.next;
                    if cursor.is_none() {
                        break;
                    }
                }
            }
        }

        // Resolve publication ownership before Storage admission so adoption remains synchronous.
        let count = self.inner.state.lock().plans.len();
        for index in 0..count {
            let scope = {
                let mut state = self.inner.state.lock();
                let plan = &mut state.plans[index];
                if !publishes(plan) {
                    continue;
                }
                let scope = plan.record.scope();
                if let DocumentScope::Conversation { conversation_id } = scope {
                    plan.conversation_id = Some(conversation_id);
                }
                scope
            };
            let DocumentScope::Task { task_id } = scope else {
                continue;
            };
            let known = self
                .inner
                .state
                .lock()
                .task_entry(task_id)
                .publication_conversation_id;
            let owner = match known {
                Some(owner) => Some(owner),
                None => {
                    let current = returned(self.current_task(task_id)).await?;
                    let mut state = self.inner.state.lock();
                    let task = state.task_entry(task_id);
                    if let Some(current) = current {
                        task.publication_conversation_id = Some(current.conversation_id);
                    }
                    task.publication_conversation_id
                }
            };
            self.inner.state.lock().plans[index].conversation_id = owner;
        }

        // Created settled, or settled by a change: each one with `notify` signals its task (spec suspendable §4.5).
        let (mut settling, changes) = {
            let state = self.inner.state.lock();
            let settling: Vec<SubmissionRecord> = state
                .submissions
                .values()
                .filter(|record| is_settled(record))
                .cloned()
                .collect();
            (settling, state.submission_changes.clone())
        };
        for (id, change) in changes {
            let staged = self.inner.state.lock().submissions.get(&id).cloned();
            let current = match staged {
                Some(current) => Some(current),
                None => storage.submission(id, &self.context()).await?,
            };
            let Some(current) = current else {
                return Err(error(format!("Submission {id} does not exist")));
            };
            let Some(next) = apply_submission_change(&current, &change)? else {
                continue;
            };
            self.inner.state.lock().submissions.insert(id, next.clone());
            if is_settled(&next) {
                settling.push(next);
            }
        }
        for record in settling {
            if let Some(notify) = record.notify.clone() {
                returned(self.notify(record, notify)).await?;
            }
        }

        // Checkpoint predicates run last, after every validation, outside the lock: they are host code.
        let candidates: Vec<_> = {
            let state = self.inner.state.lock();
            state
                .plans
                .iter()
                .enumerate()
                .filter_map(|(index, plan)| {
                    let change = plan.change.as_ref()?;
                    let loaded = change.loaded.as_ref()?;
                    let Some(StorageWrite::DocumentChange {
                        content: DocumentContent::Delta { .. },
                        ..
                    }) = &plan.content
                    else {
                        return None;
                    };
                    let definition = change
                        .definition
                        .clone()
                        .expect("a loaded incarnation's change has a definition");
                    let info = CheckpointInfo {
                        deltas_since_base: loaded.deltas_since_base(),
                    };
                    let value = change.prepared.value().clone();
                    let ops = change.ops.clone();
                    Some((index, value, definition, ops, info))
                })
                .collect()
        };
        // A predicate's throw fails the commit with its error.
        let checkpoints: Vec<(usize, JsonObject, bool)> = candidates
            .into_iter()
            .map(|(index, value, definition, ops, info)| {
                let base = definition.checkpoint_when(&value, &ops, info)?;
                Ok((index, value, base))
            })
            .collect::<Result<_, AbortReason>>()?;

        let mut state = self.inner.state.lock();
        let State {
            writes,
            submissions,
            tasks_by_id,
            plans,
            ..
        } = &mut *state;
        for (index, value, base) in checkpoints {
            if !base {
                continue;
            }
            let plan = &mut plans[index];
            let version = plan.change.as_ref().map_or(0, |change| change.version);
            if let Some(StorageWrite::DocumentChange { content, .. }) = &mut plan.content {
                *content = DocumentContent::Base { version, value };
            }
        }
        for value in submissions.values() {
            writes.push(StorageWrite::Submission {
                value: value.clone(),
            });
        }
        for task in tasks_by_id.values() {
            if let Some(write) = &task.write {
                writes.push(StorageWrite::Task {
                    value: Box::new(write.record.clone()),
                });
            }
        }
        for plan in plans.iter() {
            if let Some(content) = &plan.content {
                writes.push(content.clone());
            }
            if plan.retire {
                writes.push(StorageWrite::DocumentRetire {
                    id: plan.record.id(),
                });
            }
        }
        Ok(writes.clone())
    }

    // ─── Helpers ────────────────────────────────────────────────────────────

    /// Deliver `SubmissionSettled` for a submission this commit settles, against the transaction's latest candidate of
    /// the task; a delivery the task refuses changes nothing and fails nothing.
    async fn notify(
        &self,
        record: SubmissionRecord,
        notify: SubmissionNotify,
    ) -> Result<(), AbortReason> {
        let committed = promise(self.committed_task(notify.task_id)).await?;
        let mut state = self.inner.state.lock();
        let target = state.candidate(notify.task_id).or(committed);
        let delivered = deliver_signal(
            target.as_ref(),
            &SUBMISSION_SETTLED,
            &notify.key,
            &record,
            self.host().now()?,
        )?;
        if let Some(record) = delivered.record {
            self.stage_task(&mut state, record)?;
        }
        Ok(())
    }

    /// New owned work needs a live owner, judged on the owner's final candidate: not `completing`, terminal, or
    /// abort-marked. A task therefore cannot create owned work in the commit that finishes it (spec §5.5).
    async fn validate_owners(&self) -> Result<(), AbortReason> {
        let owners: Vec<(&str, TaskId)> = {
            let state = self.inner.state.lock();
            let mut owners = Vec::new();
            for write in &state.writes {
                if let StorageWrite::Conversation { value } = write
                    && let Some(owner) = value.owner
                {
                    owners.push(("Conversation owner task", owner.task_id));
                }
            }
            for task in state.tasks_by_id.values() {
                if let Some(TaskWrite {
                    kind: TaskWriteKind::Create,
                    record,
                }) = &task.write
                    && let Some(owner) = record.owner
                {
                    owners.push(("Task owner", owner));
                }
            }
            owners
        };
        for (what, task_id) in owners {
            let task = returned(self.current_task(task_id)).await?;
            let Some(task) = task else {
                return Err(error(format!("{what} {task_id} does not exist")));
            };
            let status = task.state.status();
            if status == TaskStatus::Terminal || status == TaskStatus::Completing {
                return Err(error(format!("{what} {task_id} is {}", status.as_str())));
            }
            if task.abort_requested {
                return Err(error(format!("{what} {task_id} is abort-marked")));
            }
        }
        Ok(())
    }

    fn assert_open(&self) -> Result<(), AbortReason> {
        self.inner.state.lock().assert_open()
    }

    /// Register an operation so callback settlement can reject and drain it.
    fn track<T: Clone + Send + Sync + 'static>(
        &self,
        state: &mut State,
        operation: BoxFuture<'static, Result<T, AbortReason>>,
    ) -> Tracked<T> {
        let id = state.next_operation;
        state.next_operation += 1;
        let inner = Arc::downgrade(&self.inner);
        let tracked = as_promise(
            async move {
                let result = operation.await;
                if let Some(inner) = inner.upgrade() {
                    inner.state.lock().pending_operations.shift_remove(&id);
                }
                result
            }
            .boxed(),
        )
        .shared();
        let settled = tracked.clone();
        state.pending_operations.insert(
            id,
            async move {
                let _ = settled.await;
            }
            .boxed(),
        );
        tracked
    }

    /// A table read: the checks, the read's place in the transaction and the read's start happen at the call, as
    /// upstream's `#read()` does before its first `await`; a failed check is the returned future's error, as
    /// upstream's rejected promise.
    fn read<T: Clone + Send + Sync + 'static>(
        &self,
        method: &str,
        read: impl FnOnce(Self) -> BoxFuture<'static, Result<T, AbortReason>>,
    ) -> BoxFuture<'static, Result<T, AbortReason>> {
        let tracked = {
            let mut state = self.inner.state.lock();
            if let Err(error) = state.assert_open() {
                return future::ready(Err(error)).boxed();
            }
            if state.has_table_write {
                return future::ready(Err(AbortReason::error(ReadAfterWrite::new(format!(
                    "Tx.{method}()"
                )))))
                .boxed();
            }
            let operation = read(self.clone());
            self.track(&mut state, operation)
        };
        start(&tracked);
        tracked.boxed()
    }

    /// A table write: marks the transaction written and starts the write at the call, as upstream's `#write()` does
    /// before its first `await`.
    fn write<T: Clone + Send + Sync + 'static>(
        &self,
        write: impl FnOnce(Self) -> BoxFuture<'static, Result<T, AbortReason>>,
    ) -> BoxFuture<'static, Result<T, AbortReason>> {
        let tracked = {
            let mut state = self.inner.state.lock();
            if let Err(error) = state.assert_open() {
                return future::ready(Err(error)).boxed();
            }
            state.has_table_write = true;
            let operation = write(self.clone());
            self.track(&mut state, operation)
        };
        start(&tracked);
        tracked.boxed()
    }

    async fn require_conversation(&self, id: ConversationId) -> Result<(), AbortReason> {
        if self
            .inner
            .state
            .lock()
            .created_conversation_ids
            .contains(&id)
        {
            return Ok(());
        }
        if self
            .storage()
            .conversation(id, &self.context())
            .await?
            .is_none()
        {
            return Err(error(format!("Conversation {id} does not exist")));
        }
        Ok(())
    }

    /// Lifecycle times: `startedAt` on the first change to `running`, `endedAt` on the change to `terminal`. Once set,
    /// they carry over from the replaced record; records written before they existed lack them.
    fn stamp_times(
        &self,
        value: AnyTaskRecord,
        candidate: Option<&AnyTaskRecord>,
    ) -> Result<AnyTaskRecord, AbortReason> {
        let status = value.state.status();
        let now = |stamps: bool| stamps.then(|| self.host().now()).transpose();
        let started_at = match candidate
            .and_then(|candidate| candidate.started_at)
            .or(value.started_at)
        {
            Some(at) => Some(at),
            None => now(status == TaskStatus::Running)?,
        };
        let ended_at = match candidate
            .and_then(|candidate| candidate.ended_at)
            .or(value.ended_at)
        {
            Some(at) => Some(at),
            None => now(status == TaskStatus::Terminal)?,
        };
        if started_at == value.started_at && ended_at == value.ended_at {
            return Ok(value);
        }
        let mut added = Vec::new();
        if started_at.is_some() {
            added.push("startedAt");
        }
        if ended_at.is_some() {
            added.push("endedAt");
        }
        let key_order = spread_keys(&value, &added);
        Ok(AnyTaskRecord {
            started_at,
            ended_at,
            key_order,
            ..value
        })
    }

    /// Latest candidate task record, falling back to committed state; not a caller table read.
    async fn current_task(&self, id: TaskId) -> Result<Option<AnyTaskRecord>, AbortReason> {
        let candidate = self.inner.state.lock().candidate(id);
        match candidate {
            Some(candidate) => Ok(Some(candidate)),
            None => promise(self.committed_task(id)).await,
        }
    }

    fn committed_task(&self, id: TaskId) -> Tracked<Option<AnyTaskRecord>> {
        let mut state = self.inner.state.lock();
        let context = state.context.clone();
        let task = state.task_entry(id);
        task.committed_read
            .get_or_insert_with(|| {
                let storage = self.storage();
                // Its readers resume in the order they awaited it, as a JavaScript promise's do: only its own task
                // polls the read.
                as_promise(async move { storage.task(id, &context).await }.boxed()).shared()
            })
            .clone()
    }
}

impl Tx for Transaction {
    fn conversation(
        &self,
        id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<ConversationRecord>, AbortReason>> {
        Transaction::conversation(self, id)
    }

    fn entry(&self, id: EntryId) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        Transaction::entry(self, id)
    }

    fn task(&self, id: TaskId) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>> {
        Transaction::task(self, id)
    }

    fn scan_conversations(
        &self,
        query: ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<ConversationRecord, Cursor>, AbortReason>> {
        Transaction::scan_conversations(self, query, limit, cursor)
    }

    fn scan_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        Transaction::scan_entries(self, query, limit, cursor)
    }

    fn latest_head_marker(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<HeadMarker>, AbortReason>> {
        Transaction::latest_head_marker(self, conversation_id)
    }

    fn latest_entry_id(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<EntryId>, AbortReason>> {
        Transaction::latest_entry_id(self, conversation_id)
    }

    fn scan_tasks(
        &self,
        query: TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<TaskRecord, Cursor>, AbortReason>> {
        Transaction::scan_tasks(self, query, limit, cursor)
    }

    fn submission(
        &self,
        id: SubmissionId,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>> {
        Transaction::submission(self, id)
    }

    fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>> {
        Transaction::submission_by_request(self, conversation_id, request_id)
    }

    fn create_conversation(
        &self,
        ownership: ConversationOwnership,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
        Transaction::create_conversation(self, ownership)
    }

    fn fork_conversation(
        &self,
        parent_conversation_id: ConversationId,
        at: EntryId,
        ownership: ConversationOwnership,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
        Transaction::fork_conversation(self, parent_conversation_id, at, ownership)
    }

    fn append_entry(
        &self,
        conversation_id: ConversationId,
        value: EntryDraft,
    ) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
        Transaction::append_entry(self, conversation_id, value)
    }

    fn create_task(
        &self,
        task: &dyn CreatableTask,
        input: JsonValue,
        options: TaskOptions,
    ) -> BoxFuture<'static, Result<TaskId, AbortReason>> {
        Transaction::create_task(self, task, input, options.into())
    }

    fn create_submission(
        &self,
        create: SubmissionCreate,
    ) -> BoxFuture<'static, Result<SubmissionRecord, AbortReason>> {
        Transaction::create_submission(self, create)
    }

    /// Panics on a settled transaction, where upstream throws: a callback's `&dyn Tx` cannot outlive its callback.
    fn settle_submission(&self, id: SubmissionId, settlement: SubmissionSettlement) {
        Transaction::settle_submission(self, id, settlement).expect("Transaction has settled");
    }

    /// Panics on a settled transaction, where upstream throws: a callback's `&dyn Tx` cannot outlive its callback.
    fn place_submission(&self, id: SubmissionId, entry: EntryId) {
        Transaction::place_submission(self, id, entry).expect("Transaction has settled");
    }

    fn signal(
        &self,
        task_id: TaskId,
        token: &SignalToken,
        key: &str,
        value: JsonValue,
    ) -> BoxFuture<'static, Result<SignalResult, AbortReason>> {
        Transaction::signal(self, task_id, token, key, value)
    }

    fn doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        seed: Option<JsonValue>,
    ) -> BoxFuture<'static, Result<Draft, AbortReason>> {
        Transaction::doc(self, token, args, seed)
    }

    fn retire_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        Transaction::retire_doc(self, token, args)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// One changed incarnation of a held commit (`Transaction::holdable`): its operations and whether they selected a
/// base.
#[derive(Debug, Clone)]
pub struct HeldChange {
    pub loaded: Arc<LoadedDocument>,
    pub ops: Arc<[Op]>,
    pub base: bool,
}

/// What `store_held` stores and publishes.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredHeld {
    pub content: DocumentContent,
    pub ops: Arc<[Op]>,
}

/// The address of a document record: its kind, scope and key.
fn address_of(record: &impl DocumentAddressLike) -> DocumentAddress {
    record.address()
}

/// Records whose kind, scope and key are an address, as upstream passes a record where it takes an address.
trait DocumentAddressLike {
    fn address(&self) -> DocumentAddress;
}

impl DocumentAddressLike for DocumentCreate {
    fn address(&self) -> DocumentAddress {
        DocumentAddress {
            kind: self.kind.clone(),
            scope: self.scope,
            key: self.key.clone(),
        }
    }
}

impl DocumentAddressLike for DocumentRecord {
    fn address(&self) -> DocumentAddress {
        DocumentAddress {
            kind: self.kind.clone(),
            scope: self.scope,
            key: self.key.clone(),
        }
    }
}

/// Stage a content write for an incarnation, before its retirement when it retires.
fn insert_before_retirement(writes: &mut Vec<StorageWrite>, write: StorageWrite) {
    let StorageWrite::DocumentChange { id, .. } = &write else {
        unreachable!("only a document change is inserted before a retirement");
    };
    let at = writes.iter().position(
        |candidate| matches!(candidate, StorageWrite::DocumentRetire { id: retired } if retired == id),
    );
    match at {
        None => writes.push(write),
        Some(at) => writes.insert(at, write),
    }
}

fn assert_task_documents_open(
    state: &State,
    resolved: &ResolvedAddress,
) -> Result<(), AbortReason> {
    if let DocumentScope::Task { task_id } = resolved.address.scope
        && state
            .tasks_by_id
            .get(&task_id)
            .and_then(|task| task.write.as_ref())
            .is_some_and(|write| write.record.state.status() == TaskStatus::Terminal)
    {
        return Err(error(format!("Task {task_id} is terminal")));
    }
    Ok(())
}

fn reject_fork_source_writes(state: &State) -> Result<(), AbortReason> {
    for plan in &state.plans {
        if plan.content.is_none() && !plan.retire {
            continue;
        }
        let id = plan.record.id();
        if state.fork_source_document_ids.contains(&id) {
            return Err(error(format!(
                "Cannot change fork source document {id} in the fork transaction"
            )));
        }
        if let DocumentScope::Conversation { conversation_id } = plan.record.scope()
            && state
                .fork_source_conversation_ids
                .contains(&conversation_id)
            && plan.record.fork() == Some(DocumentFork::Current)
        {
            return Err(error(format!(
                "Cannot fork conversation {conversation_id} while changing its current-policy documents"
            )));
        }
    }
    Ok(())
}

/// Plan of one staged document: its record, content write, and prepared change. Retirement is decided later. Moves
/// the entry's prepared change into the plan.
fn plan_document(document: &mut DocumentEntry) -> Option<DocumentPlan> {
    let target = document.target.clone()?;
    let address_id = document.address_id.clone();
    let retire = document.retire_on_commit;
    match target {
        DocumentTarget::Created {
            record,
            version,
            tracker,
        } => {
            let prepared = document
                .prepared
                .take()
                .expect("a created incarnation was prepared");
            let content = DocumentContent::Base {
                version,
                value: prepared.value().clone(),
            };
            Some(DocumentPlan {
                record: PlanRecord::New(record.clone()),
                address_id,
                retire,
                content: Some(StorageWrite::DocumentCreate { record, content }),
                change: Some(PlanChange {
                    tracker,
                    ops: Arc::from(prepared.ops()),
                    prepared,
                    version,
                    loaded: None,
                    definition: None,
                }),
                conversation_id: None,
                held: None,
            })
        }
        DocumentTarget::ForkCopy { record, source } => Some(DocumentPlan {
            record: PlanRecord::New(record.clone()),
            address_id,
            retire,
            content: Some(StorageWrite::DocumentCopy { record, source }),
            change: None,
            conversation_id: None,
            held: None,
        }),
        DocumentTarget::RetireOnly { record } => Some(DocumentPlan {
            record: PlanRecord::Committed(record),
            address_id,
            retire,
            content: None,
            change: None,
            conversation_id: None,
            held: None,
        }),
        DocumentTarget::Loaded { document: loaded } => {
            let definition = document
                .definition
                .clone()
                .expect("a loaded incarnation has a definition");
            let prepared = document
                .prepared
                .take()
                .expect("a loaded incarnation was prepared");
            let version = definition.version;
            let id = loaded.record.id;
            // A version change stores a base even without operations; otherwise only a change stores a delta.
            let content = if loaded.stored_version() < version {
                Some(StorageWrite::DocumentChange {
                    id,
                    content: DocumentContent::Base {
                        version,
                        value: prepared.value().clone(),
                    },
                })
            } else if !prepared.ops().is_empty() {
                Some(StorageWrite::DocumentChange {
                    id,
                    content: DocumentContent::Delta {
                        version,
                        ops: prepared.ops().to_vec(),
                    },
                })
            } else {
                None
            };
            Some(DocumentPlan {
                record: PlanRecord::Committed(loaded.record.clone()),
                address_id,
                retire,
                content,
                change: Some(PlanChange {
                    tracker: loaded.tracker.clone(),
                    ops: Arc::from(prepared.ops()),
                    prepared,
                    version,
                    loaded: Some(loaded),
                    definition: Some(definition),
                }),
                conversation_id: None,
                held: None,
            })
        }
    }
}

/// The publication of one adopted plan, if it publishes (`publishes()`), with `record` as committed.
fn describe(plan: &DocumentPlan, record: DocumentRecord) -> Option<DocumentCommitChange> {
    let conversation_id = plan.conversation_id;
    if plan.retire {
        return Some(DocumentCommitChange::Retire {
            record,
            conversation_id,
        });
    }
    if let Some(StorageWrite::DocumentCopy { source, .. }) = &plan.content {
        return Some(DocumentCommitChange::Copy {
            record,
            conversation_id: conversation_id.expect("a copy belongs to a conversation"),
            source: *source,
        });
    }
    let change = plan.change.as_ref()?;
    if !publishes(plan) {
        return None;
    }
    let ops = match change.loaded {
        None => empty_operations(),
        Some(_) => change.ops.clone(),
    };
    Some(DocumentCommitChange::Change {
        record,
        conversation_id,
        version: change.version,
        value: change.prepared.value().clone(),
        ops,
    })
}

/// Take a hold's changes after `ops`, a commit's own on top of them, as one stored content for an incarnation now at
/// `value`, and the operations a reader of the stored state applies to reach it: the folded ones, or a root
/// replacement after the queue overflowed, which stores a base, as does a hold whose commits selected one.
pub fn store_held(
    hold: &HeldDocument,
    ops: &Arc<[Op]>,
    value: JsonObject,
    version: u32,
) -> StoredHeld {
    let taken = {
        let mut pending = hold.pending.lock();
        pending.push(ops);
        pending.take()
    };
    match taken {
        PendingTake::Replace => StoredHeld {
            content: DocumentContent::Base {
                version,
                value: value.clone(),
            },
            ops: Arc::from([Op::Replace(value)]),
        },
        PendingTake::Ops(ops) => {
            if hold.base.load(Ordering::Relaxed) {
                StoredHeld {
                    content: DocumentContent::Base { version, value },
                    ops,
                }
            } else {
                StoredHeld {
                    content: DocumentContent::Delta {
                        version,
                        ops: ops.to_vec(),
                    },
                    ops,
                }
            }
        }
    }
}

/// Whether adoption publishes the plan: every creation, copy, and retirement, and a loaded incarnation that writes
/// content, which includes a migration-only base so observers of the older shape receive the new value.
fn publishes(plan: &DocumentPlan) -> bool {
    plan.retire
        || plan
            .change
            .as_ref()
            .is_none_or(|change| change.loaded.is_none())
        || plan.content.is_some()
}

/// The key order of `{ ...record, <added> }`: the record's keys as it writes them, then the added keys it lacks.
fn spread_keys<R: Serialize>(record: &R, added: &[&str]) -> KeyOrder {
    let mut keys: Vec<String> = match serde_json::to_value(record) {
        Ok(JsonValue::Object(object)) => object.keys().cloned().collect(),
        _ => Vec::new(),
    };
    for key in added {
        if !keys.iter().any(|existing| existing == key) {
            keys.push((*key).to_owned());
        }
    }
    KeyOrder::new(keys.iter().map(String::as_str))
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

/// `copyJson(value)` of a document's initial value: a [`Json`] is immutable, so nothing is copied, but it must be
/// strict JSON (`check_strict_json`).
fn strict_json(value: JsonObject) -> Result<JsonObject, AbortReason> {
    check_strict_json(&value).map_err(AbortReason::error)?;
    Ok(value)
}

/// What `materializeDocumentValue` and `checkRecordVersion` throw.
fn document_error(failure: DocumentError) -> AbortReason {
    match failure {
        DocumentError::Type(failure) => AbortReason::error(failure),
        DocumentError::Version(message) => error(message),
        DocumentError::Migrate(reason) => reason,
    }
}

/// What the tracker throws.
fn tracker_error(failure: TrackerError) -> AbortReason {
    match failure {
        TrackerError::Type(failure) => AbortReason::error(failure),
        TrackerError::Error(message) => error(message),
    }
}

/// Rust-only: whether `message` calls a tool with arguments nested more than `pi_js::depth::MAX_DEPTH` levels deep,
/// which upstream's `copyJson` of an entry holding it cannot copy. The streaming parser accepts any depth.
fn too_deep_message(message: &pi_ai::types::Message) -> bool {
    let pi_ai::types::Message::Assistant(message) = message else {
        return false;
    };
    message.content.iter().any(|block| {
        matches!(block, pi_ai::types::AssistantContent::ToolCall(call)
            if call.arguments.deeper_than(pi_js::depth::MAX_DEPTH))
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::documents::define_doc;
    use crate::errors::ReadAfterWrite;
    use crate::storage::memory::MemoryStorage;
    use crate::testing::commit_writes::commit_writes;
    use crate::types::{CommonDocDefinition, DocDefinition};
    use pretty_assertions::assert_eq;
    use std::marker::PhantomData;

    /// A host over a `MemoryStorage` with a cache of installed documents and a fixed clock.
    struct Host {
        storage: Arc<MemoryStorage>,
        documents: Mutex<HashMap<String, Arc<LoadedDocument>>>,
        /// The gate the next `touch()` returns.
        gate: Mutex<Option<TouchGate>>,
    }

    impl Host {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                storage: Arc::new(MemoryStorage::new()),
                documents: Mutex::new(HashMap::new()),
                gate: Mutex::new(None),
            })
        }
    }

    #[async_trait]
    impl TransactionHost for Host {
        fn storage(&self) -> Arc<dyn Storage> {
            self.storage.clone()
        }

        fn touch(&self, _key: &str) -> Option<TouchGate> {
            self.gate.lock().take()
        }

        fn now(&self) -> Result<f64, AbortReason> {
            Ok(1_000.0)
        }

        fn cached(&self, address_id: &str) -> Option<Arc<LoadedDocument>> {
            self.documents.lock().get(address_id).cloned()
        }

        async fn load(
            &self,
            _definition: &Arc<AnyDocDefinition>,
            address_id: &str,
            _address: &DocumentAddress,
            _context: &Context,
        ) -> Result<Option<Arc<LoadedDocument>>, AbortReason> {
            Ok(self.cached(address_id))
        }

        fn install(&self, document: Arc<LoadedDocument>) {
            self.documents
                .lock()
                .insert(document.address_id.clone(), document);
        }

        fn evict(&self, address_id: &str, record_id: DocumentId) {
            let mut documents = self.documents.lock();
            if documents
                .get(address_id)
                .is_some_and(|document| document.record.id == record_id)
            {
                documents.remove(address_id);
            }
        }

        async fn conversation_created(
            &self,
            _tx: &Transaction,
            _record: &ConversationRecord,
        ) -> Result<(), AbortReason> {
            Ok(())
        }

        async fn latest_entry_id(
            &self,
            _conversation_id: ConversationId,
            _context: &Context,
        ) -> Result<Option<EntryId>, AbortReason> {
            Ok(None)
        }

        fn task_documents(&self, _task_id: TaskId) -> Option<Vec<DocumentRecord>> {
            None
        }

        async fn latest_head_marker(
            &self,
            _conversation_id: ConversationId,
            _context: &Context,
        ) -> Result<Option<HeadMarker>, AbortReason> {
            Ok(None)
        }
    }

    struct Counter;

    impl CreatableTask for Counter {
        fn name(&self) -> &str {
            "counter"
        }

        fn version(&self) -> u32 {
            1
        }

        fn initial_json(&self, input: &JsonValue) -> Result<JsonValue, AbortReason> {
            Ok(serde_json::json!({ "count": input }))
        }
    }

    fn transaction(host: &Arc<Host>) -> Transaction {
        let host: Arc<dyn TransactionHost> = host.clone();
        Transaction::new(
            host,
            BACKGROUND_CONTEXT.clone(),
            TransactionScope::default(),
        )
    }

    fn text<T: Serialize>(value: &T) -> String {
        pi_js::stringify(&serde_json::to_value(value).unwrap())
    }

    fn message(reason: &AbortReason) -> String {
        crate::errors::error_message(reason)
    }

    /// Settle `tx`, store its writes, and adopt them.
    async fn store(
        host: &Arc<Host>,
        tx: &Transaction,
    ) -> (Vec<StorageWrite>, Seq, AdoptedDocuments) {
        let writes = tx.settle_success().await.unwrap();
        let seq = commit_writes(&*host.storage, writes.clone(), &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let adopted = tx.adopt(seq).unwrap();
        (writes, seq, adopted)
    }

    async fn root(host: &Arc<Host>) {
        let tx = transaction(host);
        tx.create_root_conversation().await.unwrap();
        store(host, &tx).await;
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

    use crate::types::DocumentSemantics;
    use chord::delta::Json;

    #[tokio::test]
    async fn appends_entries_in_staging_order() {
        let host = Host::new();
        root(&host).await;
        let tx = transaction(&host);
        let mut draft = EntryDraft::new("note");
        draft.data = Some(serde_json::json!({ "text": "hi" }));
        let entry = tx.append_entry(ROOT_CONVERSATION_ID, draft).await.unwrap();
        assert_eq!(
            text(&entry),
            format!(
                r#"{{"kind":"note","data":{{"text":"hi"}},"id":{},"conversationId":1}}"#,
                entry.id
            )
        );
        // A typed append puts `kind` after the draft's fields.
        let token = Entry::<JsonValue> {
            kind: "typed".to_owned(),
            _data: PhantomData,
        };
        let draft = TypedEntryDraft {
            model: None,
            data: Some(serde_json::json!(1)),
            head: Some(crate::types::DraftHead::SelfEntry),
            edits: None,
        };
        let typed = tx
            .append_typed_entry(&token, ROOT_CONVERSATION_ID, draft)
            .await
            .unwrap();
        assert_eq!(
            text(&typed),
            format!(
                r#"{{"data":1,"kind":"typed","id":{0},"conversationId":1,"head":{0}}}"#,
                typed.id
            )
        );
        let (writes, ..) = store(&host, &tx).await;
        assert_eq!(
            writes,
            vec![
                StorageWrite::Entry { value: entry },
                StorageWrite::Entry {
                    value: typed.clone()
                }
            ]
        );
        let tx = transaction(&host);
        assert_eq!(
            tx.entry_of(&token, typed.id).await.unwrap(),
            Some(typed.clone())
        );
        let other = Entry::<JsonValue> {
            kind: "other".to_owned(),
            _data: PhantomData,
        };
        assert_eq!(tx.entry_of(&other, typed.id).await.unwrap(), None);
    }

    #[tokio::test]
    async fn reads_fail_after_the_first_table_write() {
        let host = Host::new();
        root(&host).await;
        let tx = transaction(&host);
        assert!(
            tx.conversation(ROOT_CONVERSATION_ID)
                .await
                .unwrap()
                .is_some()
        );
        tx.append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("note"))
            .await
            .unwrap();
        let failure = tx.task(TaskId(1)).await.unwrap_err();
        assert!(failure.downcast_ref::<ReadAfterWrite>().is_some());
        assert_eq!(
            message(&failure),
            "Tx.task() cannot read tables after the first table write"
        );
    }

    #[tokio::test]
    async fn rejects_writes_to_a_missing_conversation() {
        let host = Host::new();
        let tx = transaction(&host);
        let failure = tx
            .append_entry(ConversationId(7), EntryDraft::new("note"))
            .await
            .unwrap_err();
        assert_eq!(message(&failure), "Conversation 7 does not exist");
        tx.settle_failure().await;
        let failure = tx
            .append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("note"))
            .await
            .unwrap_err();
        assert_eq!(message(&failure), "Transaction has settled");
    }

    #[tokio::test]
    async fn creates_documents_and_installs_them_at_adoption() {
        let host = Host::new();
        root(&host).await;
        let token = notes();
        let args = DocArgs::owned(ROOT_CONVERSATION_ID);

        let tx = transaction(&host);
        let draft = tx.doc(&token, args.clone(), None).await.unwrap();
        let again = tx.doc(&token, args.clone(), None).await.unwrap();
        draft.at("items").unwrap().push([Json::from("a")]).unwrap();
        assert_eq!(
            again.get("items").unwrap().unwrap(),
            Json::from(serde_json::json!(["a"]))
        );
        let (writes, seq, adopted) = store(&host, &tx).await;
        assert_eq!(writes.len(), 1);
        let StorageWrite::DocumentCreate { record, content } = &writes[0] else {
            panic!("expected a document creation, got {writes:?}");
        };
        assert_eq!(
            text(content),
            r#"{"version":1,"kind":"base","value":{"items":["a"]}}"#
        );
        assert_eq!(adopted.observed, adopted.stored);
        let [
            DocumentCommitChange::Change {
                record: published,
                conversation_id,
                ops,
                ..
            },
        ] = &adopted.observed[..]
        else {
            panic!("expected one change, got {:?}", adopted.observed);
        };
        assert_eq!(published, &record.clone().stamp(seq));
        assert_eq!(*conversation_id, Some(ROOT_CONVERSATION_ID));
        assert!(ops.is_empty());

        // A later change of the cached incarnation stores a delta and counts it.
        let tx = transaction(&host);
        let draft = tx.doc(&token, args.clone(), None).await.unwrap();
        draft.at("items").unwrap().push([Json::from("b")]).unwrap();
        let (writes, ..) = store(&host, &tx).await;
        let [
            StorageWrite::DocumentChange {
                content: DocumentContent::Delta { .. },
                ..
            },
        ] = &writes[..]
        else {
            panic!("expected one delta, got {writes:?}");
        };
        let loaded = host.cached(&address_id(&record.address())).unwrap();
        assert_eq!(loaded.deltas_since_base(), 1);
        assert_eq!(
            loaded.tracker.value(),
            Json::from(serde_json::json!({ "items": ["a", "b"] }))
        );

        // Retirement writes the retirement and evicts the incarnation.
        let tx = transaction(&host);
        tx.retire_doc(&token, args).await.unwrap();
        let (writes, ..) = store(&host, &tx).await;
        assert_eq!(writes, vec![StorageWrite::DocumentRetire { id: record.id }]);
        assert!(host.cached(&address_id(&record.address())).is_none());
    }

    #[tokio::test]
    async fn holds_a_change_of_a_cached_latest_document() {
        let host = Host::new();
        root(&host).await;
        let token = notes();
        let args = DocArgs::owned(ROOT_CONVERSATION_ID);
        let tx = transaction(&host);
        tx.doc(&token, args.clone(), None).await.unwrap();
        let (_, _, adopted) = store(&host, &tx).await;
        let DocumentCommitChange::Change { record, .. } = &adopted.observed[0] else {
            panic!("expected a change");
        };
        let loaded = host.cached(&address_id(&record.address())).unwrap();

        let tx = transaction(&host);
        let draft = tx.doc(&token, args.clone(), None).await.unwrap();
        draft
            .at("items")
            .unwrap()
            .push([Json::from("held")])
            .unwrap();
        tx.settle_success().await.unwrap();
        let held = tx.holdable().unwrap();
        assert_eq!(held.len(), 1);
        assert!(!held[0].base);
        let publications = tx.adopt_held().unwrap();
        assert_eq!(publications.len(), 1);
        let hold = HeldDocument::new(loaded.clone());
        hold.pending.lock().push(&held[0].ops);

        // The next commit that changes the document stores the held change before its own, in one delta.
        let tx = transaction(&host);
        let draft = tx.doc(&token, args, None).await.unwrap();
        draft
            .at("items")
            .unwrap()
            .push([Json::from("own")])
            .unwrap();
        tx.settle_success().await.unwrap();
        let taken = tx.take_held(|id| (id == record.id).then_some(&hold));
        assert_eq!(taken.len(), 1);
        let writes = tx.writes();
        let [
            StorageWrite::DocumentChange {
                content: DocumentContent::Delta { ops, .. },
                ..
            },
        ] = &writes[..]
        else {
            panic!("expected one delta, got {writes:?}");
        };
        assert_eq!(ops.len(), 2);
        assert!(tx.write_keys().contains(&incarnation_key(record.id)));
        let seq = commit_writes(&*host.storage, writes.clone(), &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let adopted = tx.adopt(seq).unwrap();
        let DocumentCommitChange::Change { ops: observed, .. } = &adopted.observed[0] else {
            panic!("expected a change");
        };
        let DocumentCommitChange::Change { ops: stored, .. } = &adopted.stored[0] else {
            panic!("expected a change");
        };
        assert_eq!(observed.len(), 1);
        assert_eq!(stored.len(), 2);
        assert_eq!(
            loaded.tracker.value(),
            Json::from(serde_json::json!({ "items": ["held", "own"] }))
        );
    }

    #[tokio::test]
    async fn stamps_task_times_and_keeps_staged_memos() {
        let host = Host::new();
        root(&host).await;
        let tx = transaction(&host);
        let mut options = TaskOptions::new(TaskOwnership::Conversation);
        options.conversation_id = Some(ROOT_CONVERSATION_ID);
        let id = tx
            .create_task(&Counter, serde_json::json!(3), options.into())
            .await
            .unwrap();
        let [created] = &tx.staged_tasks()[..] else {
            panic!("expected one task");
        };
        assert_eq!(
            text(created),
            format!(
                r#"{{"id":{id},"conversationId":1,"kind":"counter","version":1,"input":3,"background":false,"abortRequested":false,"state":{{"status":"pending","checkpoint":{{"count":3}}}}}}"#
            )
        );
        let mut memo = created.clone();
        memo.memos = Some(Memos::from_iter([("a".to_owned(), serde_json::json!(1))]));
        tx.set_task(memo).unwrap();
        let mut running = created.clone();
        running.state = TaskState::Running {
            checkpoint: serde_json::json!({ "count": 4 }),
            wake: None,
        };
        tx.set_task(running).unwrap();
        assert_eq!(tx.created_task_ids(), vec![id]);
        let (writes, ..) = store(&host, &tx).await;
        let [StorageWrite::Task { value }] = &writes[..] else {
            panic!("expected one task write, got {writes:?}");
        };
        assert_eq!(
            text(value),
            format!(
                r#"{{"id":{id},"conversationId":1,"kind":"counter","version":1,"input":3,"background":false,"abortRequested":false,"state":{{"status":"running","checkpoint":{{"count":4}}}},"memos":{{"a":1}},"startedAt":1000}}"#
            )
        );
    }

    #[tokio::test]
    async fn terminal_tasks_retire_their_documents_and_refuse_new_ones() {
        let host = Host::new();
        root(&host).await;
        let scratch = define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                kind: "scratch".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: DocumentSemantics::Task,
            initial: Arc::new(|| Ok(Json::from(serde_json::json!({})))),
            _value: PhantomData,
        })
        .unwrap();
        let scratch = AnyDocToken {
            definition: scratch.definition,
        };
        let tx = transaction(&host);
        let mut options = TaskOptions::new(TaskOwnership::Conversation);
        options.conversation_id = Some(ROOT_CONVERSATION_ID);
        let id = tx
            .create_task(&Counter, serde_json::json!(0), options.into())
            .await
            .unwrap();
        tx.doc(&scratch, DocArgs::owned(id), None).await.unwrap();
        let (_, _, adopted) = store(&host, &tx).await;
        let [
            DocumentCommitChange::Change {
                record,
                conversation_id,
                ..
            },
        ] = &adopted.observed[..]
        else {
            panic!("expected one change, got {:?}", adopted.observed);
        };
        // A task document's publication belongs to its task's conversation.
        assert_eq!(*conversation_id, Some(ROOT_CONVERSATION_ID));

        let tx = transaction(&host);
        let mut task = tx.task(id).await.unwrap().unwrap();
        task.state = TaskState::Terminal {
            outcome: crate::types::TaskOutcome::Completed {
                result: serde_json::json!(1),
            },
        };
        tx.set_task(task).unwrap();
        let failure = tx
            .doc(&scratch, DocArgs::owned(id), None)
            .await
            .unwrap_err();
        assert_eq!(message(&failure), format!("Task {id} is terminal"));
        let (writes, seq, adopted) = store(&host, &tx).await;
        let StorageWrite::Task { value } = &writes[0] else {
            panic!("expected a task write, got {writes:?}");
        };
        assert_eq!(value.ended_at, Some(1_000.0));
        assert_eq!(writes[1], StorageWrite::DocumentRetire { id: record.id });
        let [
            DocumentCommitChange::Retire {
                record: retired, ..
            },
        ] = &adopted.observed[..]
        else {
            panic!("expected one retirement, got {:?}", adopted.observed);
        };
        assert_eq!(retired.retired_at, Some(seq));
    }

    #[tokio::test]
    async fn places_and_settles_submissions_at_assembly() {
        let host = Host::new();
        root(&host).await;
        let tx = transaction(&host);
        let created = tx
            .create_submission(SubmissionCreate {
                trace: None,
                conversation_id: ROOT_CONVERSATION_ID,
                request_id: Some("r1".to_owned()),
                notify: None,
                type_: SubmissionType::Input,
                status: SubmissionStatus::Queued,
                entry: None,
                answer: None,
                reason: None,
                detail: None,
            })
            .await
            .unwrap();
        let entry = tx
            .append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("user"))
            .await
            .unwrap();
        tx.place_submission(created.id, entry.id).unwrap();
        let (writes, ..) = store(&host, &tx).await;
        let StorageWrite::Submission { value } = &writes[1] else {
            panic!("expected a submission write, got {writes:?}");
        };
        assert_eq!(
            text(value),
            format!(
                r#"{{"conversationId":1,"requestId":"r1","type":"input","status":"placed","id":{},"entry":{}}}"#,
                created.id, entry.id
            )
        );

        // A settled submission stays as it is; a second settlement changes nothing.
        let tx = transaction(&host);
        tx.settle_submission(
            created.id,
            SubmissionSettlement::Unanswered {
                reason: "aborted".to_owned(),
                detail: None,
            },
        )
        .unwrap();
        tx.settle_submission(created.id, SubmissionSettlement::Done { answer: entry.id })
            .unwrap();
        let (writes, ..) = store(&host, &tx).await;
        let [StorageWrite::Submission { value }] = &writes[..] else {
            panic!("expected one submission write, got {writes:?}");
        };
        assert_eq!(
            text(value),
            format!(
                r#"{{"conversationId":1,"requestId":"r1","type":"input","status":"unanswered","id":{},"entry":{},"reason":"aborted"}}"#,
                created.id, entry.id
            )
        );
    }

    #[tokio::test]
    async fn drains_operations_the_callback_left_pending() {
        let host = Host::new();
        root(&host).await;
        let (open, gate) = futures::channel::oneshot::channel::<()>();
        *host.gate.lock() = Some(async move { gate.await.map_err(AbortReason::error) }.boxed());
        let tx = transaction(&host);
        let token = notes();
        {
            // Started, then abandoned while it waits for the gate.
            let retirement = tx.retire_doc(&token, DocArgs::owned(ROOT_CONVERSATION_ID));
            futures::pin_mut!(retirement);
            assert!(futures::poll!(retirement).is_pending());
        }
        let settled = tx.settle_success();
        futures::pin_mut!(settled);
        assert!(futures::poll!(&mut settled).is_pending());
        open.send(()).unwrap();
        let failure = settled.await.unwrap_err();
        assert_eq!(
            message(&failure),
            "Session commit callback settled before its pending Tx operations"
        );
    }

    #[test]
    fn stores_held_changes_as_a_base_once_a_held_commit_selected_one() {
        let loaded = Arc::new(LoadedDocument::new(
            String::new(),
            DocumentRecord {
                id: DocumentId(1),
                kind: "notes".to_owned(),
                key: None,
                scope: DocumentScope::Session,
                history: None,
                fork: None,
                created_at: Seq(1),
                retired_at: None,
            },
            1,
            1,
            0,
            Arc::new(track(Json::from(serde_json::json!({})))),
        ));
        let hold = HeldDocument::new(loaded);
        hold.base.store(true, Ordering::Relaxed);
        let value = Json::from(serde_json::json!({ "a": 1 }));
        let stored = store_held(&hold, &empty_operations(), value.clone(), 2);
        assert_eq!(stored.content, DocumentContent::Base { version: 2, value });
        assert!(stored.ops.is_empty());
    }

    /// Every `Tx` method does what upstream's does before its first `await` at the call: the open and read-after-write
    /// checks, its place in the transaction, and a write's table-write mark and id. These tests make a call, do
    /// something else, and only then await it, or start calls together.
    mod call_time {
        use futures::join;
        use pi_schema::builders::obj;
        use pretty_assertions::assert_eq;

        use super::*;
        use crate::signals::{SignalDefinition, define_signal};
        use crate::types::{ConversationOwnership, TaskOptions, TaskOwnership};

        /// Starts one write in `tx`.
        type StartWrite = fn(&dyn Tx, TaskId) -> BoxFuture<'static, Result<(), AbortReason>>;

        fn read_after_write(reason: &AbortReason) -> bool {
            reason.downcast_ref::<ReadAfterWrite>().is_some()
        }

        fn queued(conversation_id: ConversationId) -> SubmissionCreate {
            SubmissionCreate {
                trace: None,
                conversation_id,
                request_id: Some("r1".to_owned()),
                notify: None,
                type_: SubmissionType::Input,
                status: SubmissionStatus::Queued,
                entry: None,
                answer: None,
                reason: None,
                detail: None,
            }
        }

        fn root_task() -> TaskOptions {
            let mut options = TaskOptions::new(TaskOwnership::Conversation);
            options.conversation_id = Some(ROOT_CONVERSATION_ID);
            options
        }

        /// A committed task of the root conversation, for signals.
        async fn committed_task(host: &Arc<Host>) -> TaskId {
            let tx = transaction(host);
            let id = Tx::create_task(&tx, &Counter, serde_json::json!(0), root_task())
                .await
                .unwrap();
            store(host, &tx).await;
            id
        }

        #[tokio::test]
        async fn reads_made_before_a_write_pass_the_check_when_awaited_after_it() {
            let host = Host::new();
            root(&host).await;
            let transaction = transaction(&host);
            let tx: &dyn Tx = &transaction;
            let conversation = tx.conversation(ROOT_CONVERSATION_ID);
            let entry = tx.entry(EntryId(1));
            let task = tx.task(TaskId(1));
            let conversations = tx.scan_conversations(ConversationQuery::default(), 10, None);
            let entries = tx.scan_entries(EntryQuery::new(ROOT_CONVERSATION_ID), 10, None);
            let head = tx.latest_head_marker(ROOT_CONVERSATION_ID);
            let latest = tx.latest_entry_id(ROOT_CONVERSATION_ID);
            let tasks = tx.scan_tasks(TaskQuery::default(), 10, None);
            let submission = tx.submission(SubmissionId(1));
            let by_request = tx.submission_by_request(ROOT_CONVERSATION_ID, "r1");
            tx.append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("note"))
                .await
                .unwrap();
            assert!(conversation.await.unwrap().is_some());
            assert_eq!(entry.await.unwrap(), None);
            assert_eq!(task.await.unwrap(), None);
            assert_eq!(conversations.await.unwrap().items.len(), 1);
            assert!(entries.await.unwrap().items.is_empty());
            assert_eq!(head.await.unwrap(), None);
            assert_eq!(latest.await.unwrap(), None);
            assert!(tasks.await.unwrap().items.is_empty());
            assert_eq!(submission.await.unwrap(), None);
            assert_eq!(by_request.await.unwrap(), None);
            // A read made after the write fails at once.
            assert!(read_after_write(&tx.task(TaskId(1)).await.unwrap_err()));
        }

        #[tokio::test]
        async fn a_write_marks_the_transaction_at_the_call() {
            let host = Host::new();
            root(&host).await;
            let id = committed_task(&host).await;
            let writes: Vec<(&str, StartWrite)> = vec![
                ("create_conversation", |tx, _| {
                    tx.create_conversation(ConversationOwnership::Ownerless)
                        .map(|result| result.map(drop))
                        .boxed()
                }),
                ("append_entry", |tx, _| {
                    tx.append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("note"))
                        .map(|result| result.map(drop))
                        .boxed()
                }),
                ("create_task", |tx, _| {
                    tx.create_task(&Counter, serde_json::json!(1), root_task())
                        .map(|result| result.map(drop))
                        .boxed()
                }),
                ("create_submission", |tx, _| {
                    tx.create_submission(queued(ROOT_CONVERSATION_ID))
                        .map(|result| result.map(drop))
                        .boxed()
                }),
                ("fork_conversation", |tx, _| {
                    tx.fork_conversation(
                        ROOT_CONVERSATION_ID,
                        EntryId(1),
                        ConversationOwnership::Ownerless,
                    )
                    .map(|result| result.map(drop))
                    .boxed()
                }),
            ];
            for (name, write) in writes {
                let transaction = transaction(&host);
                let tx: &dyn Tx = &transaction;
                let started = write(tx, id);
                let failure = tx.task(id).await.unwrap_err();
                assert!(read_after_write(&failure), "{name}: {}", message(&failure));
                assert_eq!(
                    message(&failure),
                    "Tx.task() cannot read tables after the first table write",
                    "{name}"
                );
                // Upstream (TypeScript run at the pin): every write resolves but the fork, whose entry is not visible.
                let started = started.await.map_err(|error| message(&error));
                let expected = match name {
                    "fork_conversation" => {
                        Err("Entry 1 is not visible from conversation 1".to_owned())
                    }
                    _ => Ok(()),
                };
                assert_eq!(started, expected, "{name}");
                transaction.settle_failure().await;
            }
        }

        #[tokio::test]
        async fn writes_mint_their_ids_in_call_order() {
            let host = Host::new();
            root(&host).await;
            let transaction = transaction(&host);
            let tx: &dyn Tx = &transaction;

            let first = tx.create_conversation(ConversationOwnership::Ownerless);
            let second = tx
                .create_conversation(ConversationOwnership::Ownerless)
                .await
                .unwrap();
            let first = first.await.unwrap();
            // Upstream (TypeScript run at the pin) mints 2 and 3.
            assert_eq!(
                [first.id, second.id],
                [ConversationId(2), ConversationId(3)]
            );

            let first = tx.create_task(&Counter, serde_json::json!(1), root_task());
            let second = tx
                .create_task(&Counter, serde_json::json!(2), root_task())
                .await
                .unwrap();
            let first = first.await.unwrap();
            assert_eq!([first, second], [TaskId(4), TaskId(5)]);

            let first = tx.create_submission(queued(ROOT_CONVERSATION_ID));
            let mut other = queued(ROOT_CONVERSATION_ID);
            other.request_id = Some("r2".to_owned());
            let second = tx.create_submission(other).await.unwrap();
            let first = first.await.unwrap();
            assert_eq!([first.id, second.id], [SubmissionId(6), SubmissionId(7)]);

            let first = tx.append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("first"));
            let second = tx
                .append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("second"))
                .await
                .unwrap();
            let first = first.await.unwrap();
            assert_eq!([first.id, second.id], [EntryId(8), EntryId(9)]);
            let (writes, ..) = store(&host, &transaction).await;
            let kinds: Vec<&str> = writes
                .iter()
                .filter_map(|write| match write {
                    StorageWrite::Entry { value } => Some(value.kind.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(kinds, vec!["first", "second"]);
        }

        #[tokio::test]
        async fn a_retirement_after_an_acquisition_retires_the_acquired_document() {
            let host = Host::new();
            root(&host).await;
            let token = notes();
            let args = DocArgs::owned(ROOT_CONVERSATION_ID);
            let tx = transaction(&host);
            tx.doc(&token, args.clone(), None).await.unwrap();
            let (writes, ..) = store(&host, &tx).await;
            let [StorageWrite::DocumentCreate { record, .. }] = &writes[..] else {
                panic!("expected a document creation, got {writes:?}");
            };
            let stored = record.id;

            // Upstream's `doc()` places its acquisition at the call, so the `retireDoc()` after it retires that
            // document, even when the retirement is awaited first.
            let transaction = transaction(&host);
            let tx: &dyn Tx = &transaction;
            let draft = tx.doc(&token, args.clone(), None);
            let retired = tx.retire_doc(&token, args);
            retired.await.unwrap();
            draft.await.unwrap();
            let (writes, ..) = store(&host, &transaction).await;
            // Upstream (TypeScript run at the pin): the batch is exactly `[document.retire 2]`.
            assert_eq!(stored, DocumentId(2));
            assert_eq!(writes, vec![StorageWrite::DocumentRetire { id: stored }]);
        }

        fn approval() -> SignalToken {
            define_signal(SignalDefinition {
                name: "test.call-time".to_owned(),
                version: 1,
                schema: obj([("approved", pi_schema::builders::bool().into())]).typed(),
                migrate: None,
            })
            .unwrap()
        }

        #[tokio::test]
        async fn signals_started_together_deliver_a_key_once() {
            let host = Host::new();
            root(&host).await;
            let id = committed_task(&host).await;
            let token = approval();
            let transaction = transaction(&host);
            let tx: &dyn Tx = &transaction;
            let results = join!(
                tx.signal(id, &token, "k", serde_json::json!({ "approved": true })),
                tx.signal(id, &token, "k", serde_json::json!({ "approved": false })),
            );
            assert_eq!(
                (results.0.unwrap(), results.1.unwrap()),
                (SignalResult::Delivered, SignalResult::Duplicate)
            );
        }

        #[tokio::test]
        async fn signals_started_together_all_deliver_their_keys() {
            let host = Host::new();
            root(&host).await;
            let id = committed_task(&host).await;
            let token = approval();
            let transaction = transaction(&host);
            let tx: &dyn Tx = &transaction;
            let value = || serde_json::json!({ "approved": true });
            let results = join!(
                tx.signal(id, &token, "a", value()),
                tx.signal(id, &token, "b", value()),
                tx.signal(id, &token, "c", value()),
            );
            assert_eq!(
                [results.0.unwrap(), results.1.unwrap(), results.2.unwrap()],
                [SignalResult::Delivered; 3]
            );
            let (writes, ..) = store(&host, &transaction).await;
            let [StorageWrite::Task { value }] = &writes[..] else {
                panic!("expected one task write, got {writes:?}");
            };
            // Upstream (TypeScript run at the pin): one task write with the three memos.
            let approved = serde_json::json!({ "version": 1, "value": { "approved": true } });
            assert_eq!(
                serde_json::to_value(&value.memos).unwrap(),
                serde_json::json!({
                    "pi.signal.test.call-time/a": approved,
                    "pi.signal.test.call-time/b": approved,
                    "pi.signal.test.call-time/c": approved,
                })
            );
        }

        #[tokio::test]
        async fn a_signal_made_before_a_write_passes_the_check_when_awaited_after_it() {
            let host = Host::new();
            root(&host).await;
            let id = committed_task(&host).await;
            let token = approval();
            let transaction = transaction(&host);
            let tx: &dyn Tx = &transaction;
            let delivered = tx.signal(id, &token, "k", serde_json::json!({ "approved": true }));
            tx.append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("note"))
                .await
                .unwrap();
            assert_eq!(delivered.await.unwrap(), SignalResult::Delivered);
            let late = tx.signal(id, &token, "j", serde_json::json!({ "approved": true }));
            assert!(read_after_write(&late.await.unwrap_err()));
        }
    }
}
