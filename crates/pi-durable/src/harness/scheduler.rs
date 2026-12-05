//! Port of packages/durable/src/harness/scheduler.ts at upstream 0b251093e.
//!
//! Tasks durable-harness-scheduler-1 (upstream lines 1 to 1801, through `#countActive`) and
//! durable-harness-scheduler-2 (from `#failSession` to the end) ported it.
//!
//! Deviations from upstream:
//! - The scheduler lives in an `Arc` (`TaskScheduler::new` returns one); its mutable fields are [`State`], behind a
//!   mutex that is never held across an await or a call out of the scheduler. What upstream does at once inside a
//!   method that changes state and calls out (`queueMicrotask`, `readOnLine` for the sweep, `onJobEnd` for a pin, the
//!   active task metric) is collected in [`Effects`] and run as soon as the mutex is released, in the same synchronous
//!   span, before anything else runs on the line.
//! - `queueMicrotask` is `tokio::spawn` on the current runtime, as the Session does.
//! - Upstream's `#drain` calls `#start` in the span that delivers the reservation, and `#runAbort` checks `#closing`
//!   before it calls the handler. After `await abortTask(id); await close()` that check sees the seal, as the
//!   caller's continuation runs before the drain gets there. Here too: the core hands a result to a caller on another
//!   thread one microtask after it resolved and runs only that caller's calls until it resumed
//!   (`core_thread::Delivered`), so its `close()` seals the Harness before the drain starts the handler.
//! - `open`, `abort`, `waitForTask` and `abortConversation` are plain functions that do what upstream does before
//!   their first `await` at the call (subscriptions, the read or commit on the Session line) and return the rest as
//!   a future, as a JavaScript async method runs up to its first `await` when called.
//! - A downward-index node (`TaskId | \`c${number}\``) is [`Node`]; its `Display` is upstream's string, which
//!   `ownedKey` keys.
//! - The generators `#above` and `#walkDown` take a visitor that returns `ControlFlow::Break` where upstream's caller
//!   breaks out of the loop.
//! - A decision region's `decide` gets the state read-only; the keys it reads are recorded through a `RefCell`.
//!   `refresh` is always `#reloadScopes` or nothing, so it is a flag.
//! - `RegistryReader.snapshot()` and the host's `settings()` cannot throw in Rust, so the reports of their throws
//!   (`REGISTRY` in `blockedReason` and `#runsNow`, `SETTINGS` in `#contextRetentionMs`) and `#snapshotReported` are
//!   gone.
//! - `waitForIdle` returns a boxed future: its checks and its registration happen at the call, as upstream's do.
//! - JavaScript `Map`s and `Set`s whose iteration order matters are `IndexMap`s and `IndexSet`s; deleting keeps the
//!   order (`shift_remove`). The indexes in `State` and `Overlay`, which hold an entry per task or node and delete
//!   one at each change, are [`JsMap`]s and [`JsSet`]s (types.rs), whose deletes cost O(1) amortized as upstream's do;
//!   `IndexMap::shift_remove` moves every later entry.
//! - Records the scheduler rewrites keep upstream's key order through `TaskRecord::key_order` (`with_abort_mark`
//!   moves `abortReason` last, a new `restarts` goes last).
//! - The runtime is [`InvocationRuntime`], the erased one over JSON (upstream's `ErasedRuntime`); a phase handler
//!   gets a [`TypedRuntime`] over it, which converts records and states, and `AnyTaskDefinition::run_phase` runs the
//!   handler. A handler's throw is its `Err`; a panic in a handler counts as a throw too (see `start` and the phase
//!   loop for why those `catch_unwind`s stay).
//! - The host callbacks the scheduler guards return their throw as `Err`, which it handles as upstream's `catch` does:
//!   `onWake`, a task's `migrate`, the registry's unsubscribe, the blocked listeners and the telemetry adapter's
//!   `add`. The phase duration metric's `record` is not guarded upstream: its `Err` leaves the phase as a throw.
//! - `closeSignals` and `providerSessionsByRuntime`, keyed by the runtime object upstream, are attached to the
//!   runtime's signal (`AbortSignal::attach`): [`close_signal`] and [`provider_sessions`] take the signal.
//! - `endedByCrashes(state, message)` marks the state object upstream; here it marks the runtime commit whose change
//!   runs (a task-local), so the mark survives the conversion of the state to JSON.
//! - A state whose value nests too deep for upstream's `tx.setTask` to copy (`copyJson` throws a RangeError) cannot
//!   reach the commit in Rust, whose conversions recurse. Its change takes the value out and marks the commit
//!   ([`too_deep_to_copy`], a task-local as for `endedByCrashes`); `commitState` then fails with
//!   `pi_js::StackOverflow` where upstream's copy throws, after its checks of the wait or sleep.
//! - `recordTask` and `erased` are the record conversions of [`TypedRuntime`]; `sessionMethod` is not needed, as the
//!   runtime calls the Session's methods directly.
//! - Upstream's timers and queued work close over the scheduler, and through it the Harness, which is the Session.
//!   Here the Harness owns the scheduler, so the wake and expiry timers, a runtime's timers and the spawned
//!   reconcile, wake, drain and run hold the scheduler and a `KeepAlive` of the Session and its Harness until they
//!   end. A scheduler whose Harness is gone arms no timer.

#[cfg(feature = "test-hooks")]
use std::cell::Cell;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use chord::context::{
    Context, await_with_context, with_abort_signal, with_telemetry, without_abort_signal,
};
use chord::delta::owned_slice;
use chord::json::JsonValue;
use chord::watch::PlainError;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::{BoxFuture, Shared};
use indexmap::{IndexMap, IndexSet};
use parking_lot::Mutex;
use pi_ai::models::Models;
use pi_js::{AbortController, AbortReason, AbortSignal};
use pi_telemetry::{
    AsSpanError, AttributeValue, NOOP_TELEMETRY_CONTEXT, NOOP_TELEMETRY_METRICS, SpanAttributes,
    SpanError, SpanLink, SpanStatus, TelemetryCarrier, TelemetryContext, TelemetryHistogram,
    TelemetryUpDownCounter, create_typed_metrics, create_typed_span_starter,
};
use serde::{Deserialize, Serialize};

use crate::documents::AnyDocToken;
use crate::env::ExecutionEnv;
use crate::errors::{ReadOnlySession, error_message};
use crate::harness::agent::agent_hooks;
use crate::harness::context::{ContextRange, advance_range, range_entry, read_context_from};
use crate::harness::generation::ProviderSessions;
use crate::harness::task_graph::BlockedListener;
use crate::harness::telemetry::DURABLE_TELEMETRY_SCHEMA;
use crate::harness::types::{
    AbortTaskResult, Agent, AnyTask, ContextView, ConversationHandle, HookApi, OnWake,
    RegistryReader, RegistrySnapshot, Scheduling, Settings, SettledTask, TaskInspection,
    TaskInspectionState, Unsubscribe, Wake,
};
use crate::harness::util::{Waiters, closed_error, conversation_entries, scan_all};
use crate::session::core_thread::{
    Returned, adopted, listener_on_core, microtask, promise, spawn_on_core, start_on_core,
};
use crate::session::keys::{
    ALL_KEYS, INTENT_KEY, ROOTS_KEY, conversation_key, owned_key, task_key,
};
use crate::session::session::{CommitWithFn, ObservedCommit, SessionImpl};
use crate::session::transaction::{Transaction, TransactionScope};
use crate::signals::{SignalState, SignalToken, check_sleep, read_signal, sleep_due, sleep_wake};
use crate::timers::Timers;
use crate::types::{
    AbortReasonKind, CommitChange, CommitOptions, ConversationId, ConversationRecord, Cursor,
    Detach, Disarm, DocArgs, DocumentObserver, DocumentReader, DocumentWatch, EntryId, EntryQuery,
    EntryRecord, ErasedHookInvoke, HookRunner, HostCallback, JoinPolicy, JsMap, JsSet, JsonObject,
    KeyOrder, Memos, NextTaskState, Page, ReportFrom, ReportInfo, ReportTask, StorageWrite,
    SubmissionQuery, SubmissionStatus, SubmissionType, TableCommitChange, TaskCommitChange,
    TaskFaultedReason, TaskId, TaskInterruptedReason, TaskOutcome, TaskOutcomeError,
    TaskOutdatedReason, TaskQuery, TaskRecord, TaskRuntime, TaskState, TaskStatus, TimerCallback,
    Tx, WakeReason, count_work,
};

type AnyTaskRecord = TaskRecord<JsonValue, JsonValue, JsonValue>;

const SCAN_PAGE_SIZE: usize = 256;
const LIVE_STATUSES: [TaskStatus; 5] = [
    TaskStatus::Pending,
    TaskStatus::Running,
    TaskStatus::Waiting,
    TaskStatus::Sleeping,
    TaskStatus::Completing,
];

/// What `blockedReason()` reads of a task: the task graph keeps only this of each record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockedSubject {
    pub id: TaskId,
    pub kind: String,
    pub version: u32,
    pub abort_requested: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<AbortReasonKind>,
    pub status: TaskStatus,
}

/// The part of a record `blockedReason()` reads.
pub fn blocked_subject(record: &TaskRecord) -> BlockedSubject {
    BlockedSubject {
        id: record.id,
        kind: record.kind.clone(),
        version: record.version,
        abort_requested: record.abort_requested,
        abort_reason: record.abort_reason,
        status: record.state.status(),
    }
}

/// Why a task cannot be reserved: no registered definition can take it. Derived from the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockedReason {
    MissingTask,
    TaskTooOld,
    MigrationFailed,
}

impl BlockedReason {
    /// The stored string, as an `orphaned` outcome's `reason` carries it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MissingTask => "missing_task",
            Self::TaskTooOld => "task_too_old",
            Self::MigrationFailed => "migration_failed",
        }
    }
}

enum Resolution {
    Ready {
        task: AnyTask,
        record: Arc<AnyTaskRecord>,
    },
    Blocked {
        reason: BlockedReason,
    },
}

/// A definition that can take a record, or why none can; deciding it runs no task code.
enum Fit {
    Fits {
        task: AnyTask,
        migrates: bool,
    },
    Blocked {
        reason: BlockedReason,
        error: Option<AbortReason>,
    },
}

/// Run or abort mode of an invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InvocationMode {
    Run,
    Abort,
}

/// One in-memory execution of a task in run or abort mode.
struct Invocation {
    task_id: TaskId,
    kind: String,
    /// The extension that installed the definition this invocation runs, as of its reservation; none for a built-in.
    extension: Option<String>,
    conversation_id: ConversationId,
    mode: InvocationMode,
    controller: AbortController,
    state: Mutex<InvocationState>,
    done: Shared<BoxFuture<'static, ()>>,
    finish: Mutex<Option<oneshot::Sender<()>>>,
}

/// The fields of an [`Invocation`] that change while it runs.
struct InvocationState {
    links: Option<Vec<TelemetryCarrier>>,
    /// Context passed to handlers; cancelled by `controller`.
    context: Context,
    /// Keeps the terminal state available after it leaves the live index. Released when the invocation finishes.
    record: Option<Arc<AnyTaskRecord>>,
    fault: Option<TaskOutcome>,
    /// Watches acquired through the runtime; stopped at invocation end.
    watches: Vec<DocumentWatch>,
    /// Timers armed through the runtime, by number; disarmed at invocation end.
    timers: IndexMap<u64, Disarm>,
    next_timer: u64,
    ended: bool,
}

/// What a runtime reads for the phase handler it serves: the phase's snapshot and task, and its lazily resolved agent.
struct Phase {
    snapshot: Arc<dyn Fn() -> Arc<dyn RegistrySnapshot> + Send + Sync>,
    task: Arc<dyn Fn() -> AnyTask + Send + Sync>,
    agent: Mutex<Option<SharedAgent>>,
}

/// A phase's agent, resolved once and shared by every use in the phase.
type SharedAgent = Shared<BoxFuture<'static, Result<Arc<Agent>, AbortReason>>>;

struct Reservation {
    invocation: Arc<Invocation>,
    task: AnyTask,
    snapshot: Arc<dyn RegistrySnapshot>,
    /// Registry publications seen when `snapshot` was taken (`#publications`).
    publication: u64,
}

/// Replacement definition already reported as unable to take over, per invocation.
type ReportedTask = Option<Option<AnyTask>>;

/// Outcome of the phase that just returned, judged by the next step.
struct PhaseResult {
    checkpoint: JsonValue,
    failure: Option<AbortReason>,
}

/// Step decision, made in a decision region: continue with the next phase, end the invocation, or end it by writing
/// `faulted`. Upstream's constants `CONTINUE`, `PROGRESS`, `END` and `CASCADE` are the variants without data.
enum StepPlan {
    /// Continue with the next phase, the first one.
    Continue,
    /// Rule 5: the phase made durable progress; `#progress()` decides once the decision stands.
    Progress,
    /// End the invocation without a write.
    End,
    /// End it: an owner's cancellation intent reaches it before its cascade did; schedule the cascade.
    Cascade,
    Fault {
        error: AbortReason,
    },
}

/// Terminal outcomes the scheduler writes without running task code: `faulted` or `orphaned`.
pub type SchedulerOutcome = TaskOutcome;

/// An invocation a conversation handle is bound to: its signal, and a check that throws once it ended.
pub trait InvocationBinding: Send + Sync {
    fn signal(&self) -> AbortSignal;
    fn check(&self) -> Result<(), AbortReason>;
}

/// The immutable ownership fields of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TaskNode {
    conversation_id: ConversationId,
    owner: Option<TaskId>,
    background: bool,
}

/// Where a walk up the ownership tree continues: an owner task, or a conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Up {
    Task(TaskId),
    Conversation(ConversationId),
}

/// One step of a walk up: an owner task with its node, a conversation, or an owner edge that is not loaded yet.
#[derive(Debug, Clone, Copy)]
enum Step {
    Task { task: TaskId, node: TaskNode },
    Conversation(ConversationId),
    Unknown,
}

/// Candidate records a commit staged; they override committed records in ownership walks.
struct Overlay {
    tasks: JsMap<TaskId, Arc<AnyTaskRecord>>,
    edges: HashMap<ConversationId, Option<TaskId>>,
    /// Links to the staged tasks `#below` does not list, by parent node, for walks down; built at first use.
    links: OnceLock<HashMap<Node, JsSet<Node>>>,
}

/// Tasks a finalize pass has made terminal in its commit so far.
type Finalized<'a> = &'a dyn Fn(TaskId) -> bool;

/// A node of the downward index: a task, or a conversation (`c<id>` upstream).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Node {
    Task(TaskId),
    Conversation(ConversationId),
}

impl fmt::Display for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task(id) => write!(f, "{id}"),
            Self::Conversation(id) => write!(f, "c{id}"),
        }
    }
}

fn conversation_node(id: ConversationId) -> Node {
    Node::Conversation(id)
}

/// The node a task hangs from: its owner task, or its conversation.
fn parent_node(node: &TaskNode) -> Node {
    match node.owner {
        Some(owner) => Node::Task(owner),
        None => conversation_node(node.conversation_id),
    }
}

/// Where ordinary ownership traversal starts: one conversation, or every ownerless conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    Conversation(ConversationId),
    Roots,
}

/// `TaskSchedulerOptions.agent`.
pub type ResolveAgent = Arc<
    dyn Fn(
            ConversationId,
            Arc<dyn RegistrySnapshot>,
            Context,
        ) -> BoxFuture<'static, Result<Agent, AbortReason>>
        + Send
        + Sync,
>;

/// `TaskSchedulerOptions.env`.
pub type BuildEnv = Arc<
    dyn Fn(
            ConversationId,
            Context,
        ) -> BoxFuture<'static, Result<Option<Arc<dyn ExecutionEnv>>, AbortReason>>
        + Send
        + Sync,
>;

/// `TaskSchedulerOptions.conversation`.
pub type BindConversation = Arc<
    dyn Fn(
            ConversationId,
            Arc<dyn InvocationBinding>,
            Context,
        ) -> BoxFuture<'static, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>>
        + Send
        + Sync,
>;

/// `TaskSchedulerOptions.writeAtClose`.
pub type WriteAtClose = Arc<
    dyn Fn(
            Box<dyn FnOnce() -> Vec<StorageWrite> + Send>,
        ) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + Sync,
>;

/// `TaskSchedulerOptions.settleOutcome`.
pub type SettleOutcome = Arc<
    dyn for<'a> Fn(
            &'a Transaction,
            &'a TaskRecord,
            SchedulerOutcome,
        ) -> BoxFuture<'a, Result<(), AbortReason>>
        + Send
        + Sync,
>;

/// `TaskSchedulerOptions.withdrawInputs`.
pub type WithdrawInputs = Arc<
    dyn for<'a> Fn(&'a Transaction, ConversationId) -> BoxFuture<'a, Result<(), AbortReason>>
        + Send
        + Sync,
>;

pub struct TaskSchedulerOptions {
    pub telemetry: Option<Arc<dyn TelemetryContext>>,
    pub session: Arc<SessionImpl>,
    pub storage: Arc<dyn crate::types::Storage>,
    pub registry: Arc<dyn RegistryReader>,
    /// The host's current model access (`HarnessOptions.models`); read at each access.
    pub models: Arc<dyn Fn() -> Arc<dyn Models> + Send + Sync>,
    /// Resolve a conversation's agent against a snapshot; the runtime calls it at most once per phase.
    pub agent: ResolveAgent,
    /// Resolve the settings; read at each access.
    pub settings: Arc<dyn Fn() -> Settings + Send + Sync>,
    /// Build a conversation's environment with `HarnessOptions.env`.
    pub env: BuildEnv,
    pub now: Arc<dyn Fn() -> f64 + Send + Sync>,
    /// `HarnessOptions.onWake`: replaces the timer for sleeping tasks.
    pub on_wake: Option<OnWake>,
    /// The host's timers (`HarnessOptions.setTimer`).
    pub timers: Timers,
    /// While closing, on the line after admitted commits settle, write what the callback returns straight to Storage.
    pub write_at_close: WriteAtClose,
    pub report: Arc<dyn Fn(AbortReason, ReportInfo, Option<Context>) + Send + Sync>,
    /// Task kinds whose run phases end the task themselves once it was cut off `settings.restartLimit` times (the
    /// built-in tasks, from `TaskRecord.restarts`); the scheduler ends a task of any other kind `faulted` instead.
    pub limits_restarts: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    /// Whether the `abandonOnRestart` children of `owner` are kept after a restart (spec suspendable §2.5): its record
    /// says it was not cut off while running, as a tool call parked or not started yet. Wins over the child's flag.
    pub keeps_abandoned: Arc<dyn Fn(&TaskRecord) -> bool + Send + Sync>,
    /// Whether a sleeping task is parked at gates its phase asks again on every wake (spec suspendable §5.2), as a
    /// tool call before its intent: a registry publication, open, and a sleep committed under an outdated snapshot
    /// wake it.
    pub gated: Arc<dyn Fn(&TaskRecord) -> bool + Send + Sync>,
    /// Harness cleanup staged in the commit that makes an outcome the scheduler wrote itself terminal.
    pub settle_outcome: SettleOutcome,
    /// Withdraw a conversation's queued inputs, for conversation abort and abort cascades.
    pub withdraw_inputs: WithdrawInputs,
    /// Invocation-bound handle of an existing conversation, for task runtimes and tools.
    pub conversation: BindConversation,
    /// Context for scheduler commits and invocations; carries no caller cancellation.
    pub context: Context,
    /// `HarnessOptions.readOnly`: open loads live tasks as committed, `running` ones included, and the scheduler
    /// never commits, runs anything, or asks for a wakeup.
    pub read_only: Option<bool>,
}

/// A reservation pass's decision (`#planReservation()`).
struct ReservationPlan {
    dropped: Vec<TaskId>,
    cascade: bool,
    ready: Vec<(Arc<AnyTaskRecord>, Option<Woke>)>,
}

/// How a reservation in run mode ends a wait or a sleep: its wake, and the signal memos it marks consumed or expired.
struct Woke {
    wake: WakeReason,
    memos: Memos,
}

/// Sizes of the scheduler's ownership indexes (`TaskScheduler.indexSizes`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexSizes {
    pub live: usize,
    pub settled: usize,
    pub edges: usize,
    pub below: usize,
    pub roots: usize,
    pub unloaded: usize,
    pub drop_queue: usize,
    pub pins: usize,
}

/// The kept contexts' idle state (`TaskScheduler.idleState`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IdleState {
    pub contexts: usize,
    pub context_bytes: usize,
    pub idle_contexts: usize,
    pub idle_mismatches: usize,
    pub full_idle_checks: usize,
}

/// What `TaskScheduler.inspect()` returns.
#[derive(Debug, Clone)]
pub struct SchedulerInspection {
    pub scheduling: Scheduling,
    pub tasks: Vec<TaskInspection>,
}

/// A kept context range (`#contexts`).
struct KeptContext {
    range: ContextRange,
    idle_since: Option<f64>,
    expires_at: Option<f64>,
    /// `range_bytes()` of `range`, set by `keep_context()`.
    bytes: usize,
    /// The bytes of each entry of `range`, so each entry is measured once while a range that holds it is kept, as
    /// upstream's `ENTRY_BYTES` keeps them per entry object.
    entry_bytes: HashMap<EntryId, usize>,
}

/// An armed timer and when it fires (`#expiry`, `#timer`).
struct ArmedTimer {
    at: f64,
    /// Set by the timer's firing, under the scheduler's mutex. The timer is armed with the mutex released and kept
    /// after (`keep_timer`), so it can fire before it is kept: its firing then finds no entry to clear, and the keep
    /// sees the mark and drops it, where upstream arms and stores it in one synchronous step.
    fired: Arc<AtomicBool>,
    disarm: Disarm,
}

impl ArmedTimer {
    /// The firing of the timer that set `fired`: mark it, and take its entry out of `slot` if it is kept there, to
    /// drop once the mutex is released. Another timer kept there is left alone.
    fn fire(slot: &mut Option<ArmedTimer>, fired: &Arc<AtomicBool>) -> Option<ArmedTimer> {
        fired.store(true, Ordering::SeqCst);
        if slot
            .as_ref()
            .is_some_and(|armed| Arc::ptr_eq(&armed.fired, fired))
        {
            return slot.take();
        }
        None
    }
}

/// A migration that failed, and the definition it failed under.
struct FailedMigration {
    task: AnyTask,
    error: AbortReason,
}

/// What a state change asks of the world outside the scheduler's mutex, run once it is released.
#[derive(Default)]
struct Effects {
    /// `#scheduleReconcile()` set its flag: queue the pass.
    reconcile: bool,
    /// `#scheduleSweep()` set its flag: queue the sweep job on the line.
    sweep: bool,
    /// `#pin()`: release on the end of the job on the line.
    pins: Vec<Node>,
    /// `#countActive()`.
    counts: Vec<(f64, String)>,
    /// Run invocations of newly marked tasks to signal in a microtask.
    aborts: Vec<Arc<Invocation>>,
}

/// The scheduler's mutable fields (upstream's private members).
#[derive(Default)]
struct State {
    read_only: bool,
    resumed: JsSet<TaskId>,
    live: JsMap<TaskId, Arc<AnyTaskRecord>>,
    /// Context range last read through a task runtime, per conversation: a later read, by any of its tasks, scans
    /// only newer entries. `idle_since` is the Harness time it was first seen idle. Derived and never persisted;
    /// dropped at the first idle check after `settings.contextRetentionMs` of idleness, and at close.
    contexts: JsMap<ConversationId, KeptContext>,
    /// Bytes of the entries of every kept context, for `settings.contextRetentionBytes`.
    context_bytes: usize,
    /// The idle kept contexts by `idle_since`, oldest first: the expiry order, so neither an expiry nor finding the
    /// next one scans `contexts`. Kept sorted also when the Harness clock goes back (see `mark_idle`).
    idle_order: JsMap<ConversationId, f64>,
    /// The newest `idle_since` in `idle_order`.
    idle_newest: f64,
    /// A chain load resolved what `idle()` treats as unknown for a live task whose chain is not loaded, which can make
    /// a scope idle without a task change below it; the next idle check then covers every scope.
    unknowns_changed: bool,
    /// Idle checks that covered every scope, for `idle_state`.
    full_idle_checks: usize,
    expiry: Option<ArmedTimer>,
    invocations: JsMap<TaskId, Arc<Invocation>>,
    task_waiters: Waiters<TaskId, SettledTask>,
    /// Keyed by conversation; `None` waits for every ownerless conversation.
    idle_waiters: Waiters<Option<ConversationId>, ()>,
    /// Migration failures by task, with the definition they failed under; cleared when the registry changes.
    failed_migrations: JsMap<TaskId, FailedMigration>,
    /// Owner task of each known conversation, `None` when ownerless.
    edges: HashMap<ConversationId, Option<TaskId>>,
    /// Ownership fields of known terminal tasks. Never iterated, so a `HashMap`: an `IndexMap`'s order-keeping removal
    /// is linear, which made forgetting a long chain quadratic.
    settled: HashMap<TaskId, TaskNode>,
    /// Ended tasks and conversations found unneeded, dropped by `sweep()` at the end of the commit's publication
    /// unless needed again by then: a chain load installs nodes before the work below them is listed.
    drop_queue: JsSet<Node>,
    /// The tree downward around live work: each node's child nodes that are live tasks or have nodes listed below
    /// them. A conversation's parent is its owner task; ownerless ones with work are in `roots`.
    below: HashMap<Node, JsSet<Node>>,
    roots: JsSet<ConversationId>,
    /// Known tasks whose chain above is not loaded yet.
    unloaded: JsSet<TaskId>,
    /// Live tasks with cancellation intent.
    intent: JsSet<TaskId>,
    /// Live tasks that are not `completing`, the candidates of a reservation pass; ones found waiting leave it. A
    /// pass takes the set while it plans, so a task made a candidate meanwhile is not dropped by its stale decision.
    runnable: JsSet<TaskId>,
    /// `completing` tasks the next finalize pass checks: those that started holding, and holders of ended work. A
    /// pass takes them before it plans, so a check asked for meanwhile stays for the next pass.
    finalize_checks: JsSet<TaskId>,
    /// Waiting tasks by each task in their `on`.
    waiters: HashMap<TaskId, JsSet<TaskId>>,
    /// `failFast` waiters the next reconcile checks for a failed task in `on`: at open, when they start waiting, and
    /// when one of their tasks fails.
    fail_fast_checks: JsSet<TaskId>,
    /// Live tasks with `abandonOnRestart` found at open, from an earlier Harness. The first reservation pass
    /// abort-marks them with reason `restart`, so nothing of them or below them runs a phase again.
    abandoned: JsSet<TaskId>,
    /// Live sleeping tasks.
    sleeping: JsSet<TaskId>,
    /// Registry publications seen.
    publications: u64,
    /// Sleeping calls parked at a gate that a registry publication or open woke.
    gate_wakes: JsSet<TaskId>,
    timer: Option<ArmedTimer>,
    last_wake: Option<Wake>,
    wake_scheduled: bool,
    blocked_listeners: JsMap<u64, BlockedListener>,
    next_listener: u64,
    reconcile_scheduled: bool,
    /// Reconcile passes underway that had work when they started.
    reconciling_work: usize,
    sweep_scheduled: bool,
    /// Nodes chain loads installed for jobs whose commits are not published yet, with how many such jobs: the sweep
    /// keeps them, as work a pending commit creates below them needs them.
    pins: HashMap<Node, usize>,
    /// The keys the decision region underway reads.
    reading: RefCell<Option<IndexSet<String>>>,
    /// The child entries walks down visited, for tests ([`TaskScheduler::walked_entries`]).
    #[cfg(feature = "test-hooks")]
    walked: Cell<usize>,
    cascade_pending: bool,
    unsubscribe_registry: Option<Unsubscribe>,
    enabled: bool,
    closing: bool,
    dirty: bool,
    draining: bool,
    effects: Effects,
}

/// Durable task scheduler of one Harness.
///
/// `live` mirrors every committed non-terminal task record: pending, running, waiting, sleeping, and completing. The
/// synchronous commit listener updates it on the Session line, so code running on the line reads exactly the
/// committed state from it.
///
/// Tasks and conversations form one ownership tree (spec §5.5): a task's parent is its owner task, or its
/// conversation; a conversation's parent is its owner task, if any. Walks up that tree decide what reaches one task: a
/// cancelling owner, a scope. `below` lists the tree downward around live work, so what lies below one node is a walk
/// down from it: a task's live ordinary owned work, which holds its outcome as `completing` and delays its abort
/// handler, a scope's tasks, a cascade's reach. No pass visits every live task; the sets below hold each pass's
/// candidates.
///
/// The ownership indexes are bounded by live work: an owner edge and an ended task's ownership fields are kept only
/// while something is listed below them in `below`, so only the chains above live tasks are known, whole. Work that
/// appears later below a dropped node finds it unknown and loads its chain from storage again.
///
/// Invariant: every task transition is decided and written by one callback serialized on the Session line. That
/// covers reservation, marks, runtime commits, finalization, and the step before each phase, which applies the
/// precedence rules and writes a fault or handover. Handlers and joins run off the line. An invocation ends inside
/// the step that decides its end, so a runtime commit it queued either lands before that decision or is rejected.
///
/// Decisions stay serialized; their storage overlaps (group commit). The Session stores the commits of several jobs
/// in one call while the line runs on, and this memory changes only as each commit is published. So every decision
/// reads it in a decision region (`region()`): synchronous, recording the keys it reads (a task's record, the live
/// work below a node, the cancellation intent set), staging nothing; when one of them has an unpublished writer, the
/// region waits for its publication and runs again, and only a region that read nothing unpublished is applied. Every
/// commit writes the memberships its task changes alter (`membership_keys()`), so a walk that a pending commit would
/// change waits.
pub struct TaskScheduler {
    /// Shared with the invocations' runtimes (`provider_sessions()`).
    pub provider_session_ids: Arc<Mutex<HashSet<String>>>,
    weak: Weak<TaskScheduler>,
    telemetry: Arc<dyn TelemetryContext>,
    active_metric: Arc<dyn TelemetryUpDownCounter>,
    duration_metric: Arc<dyn TelemetryHistogram>,
    session: Arc<SessionImpl>,
    storage: Arc<dyn crate::types::Storage>,
    registry: Arc<dyn RegistryReader>,
    models: Arc<dyn Fn() -> Arc<dyn Models> + Send + Sync>,
    agent: ResolveAgent,
    settings: Arc<dyn Fn() -> Settings + Send + Sync>,
    env: BuildEnv,
    now: Arc<dyn Fn() -> f64 + Send + Sync>,
    on_wake: Option<OnWake>,
    timers: Timers,
    write_at_close: WriteAtClose,
    report: Arc<dyn Fn(AbortReason, ReportInfo, Option<Context>) + Send + Sync>,
    settle_outcome: SettleOutcome,
    limits_restarts: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    keeps_abandoned: Arc<dyn Fn(&TaskRecord) -> bool + Send + Sync>,
    parked_at_gate: Arc<dyn Fn(&TaskRecord) -> bool + Send + Sync>,
    withdraw_inputs: WithdrawInputs,
    conversation: BindConversation,
    context: Context,
    read_only: bool,
    closed: AbortController,
    state: Mutex<State>,
}

/// A commit callback over the concrete transaction.
fn change<T, F>(f: F) -> CommitWithFn<'static, T>
where
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    Box::new(f)
}

/// A throw out of a phase's span callback as the span starter sees it: an error settles the span with its name and
/// message (`error instanceof Error`), any other value without them.
struct PhaseThrow(AbortReason);

impl AsSpanError for PhaseThrow {
    fn as_span_error(&self) -> Option<SpanError> {
        self.0.as_error().map(|error| SpanError {
            name: "Error".to_owned(),
            message: error.to_string(),
        })
    }
}

/// A panic in a task invocation or its handler as the error it reports.
fn panic_reason(panic: Box<dyn std::any::Any + Send>) -> AbortReason {
    let message = if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "panic".to_owned()
    };
    error(message)
}

fn error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

/// `{ result, run }` of `abort()`'s commit.
type Marked = (AbortTaskResult, Option<Arc<Invocation>>);

/// An abort mark `#marks()` derived, with its reason.
#[derive(Clone)]
struct Mark {
    record: Arc<AnyTaskRecord>,
    reason: Option<AbortReasonKind>,
}

/// `#planMarks()`' decision.
enum PlannedMarks {
    Missing(Vec<TaskId>),
    Marks {
        marks: IndexMap<TaskId, Mark>,
        checked: Vec<TaskId>,
    },
}

/// One finalize round's decision (`#planRound()`).
struct PlannedRound {
    finalized: Vec<(Arc<AnyTaskRecord>, Arc<AnyTaskRecord>)>,
    next: Vec<TaskId>,
}

/// A task `reserve()` faults for a missing migration, with the fault's message.
type Faulted = (Arc<AnyTaskRecord>, String);

/// `step()`'s plan: what to commit, given the state and the task's current record.
type PlanStep = Box<dyn FnMut(&State, &AnyTaskRecord) -> StepPlan + Send>;

/// One task a walk down reaches (`#walkDown()`'s items).
struct Reached {
    id: TaskId,
    node: TaskNode,
    live: Option<Arc<AnyTaskRecord>>,
}

impl TaskScheduler {
    pub fn new(options: TaskSchedulerOptions) -> Arc<Self> {
        let telemetry: Arc<dyn TelemetryContext> = options
            .telemetry
            .unwrap_or_else(|| NOOP_TELEMETRY_CONTEXT.clone());
        let metrics = create_typed_metrics(
            telemetry
                .metrics()
                .unwrap_or_else(|| NOOP_TELEMETRY_METRICS.clone()),
            &[&DURABLE_TELEMETRY_SCHEMA],
        );
        let active_metric = metrics.up_down_counter("pi.durable.tasks.active");
        let duration_metric = metrics.histogram("pi.durable.phase.duration");
        let read_only = options.read_only == Some(true);
        Arc::new_cyclic(|weak| Self {
            provider_session_ids: Arc::new(Mutex::new(HashSet::new())),
            weak: weak.clone(),
            telemetry,
            active_metric,
            duration_metric,
            session: options.session,
            storage: options.storage,
            registry: options.registry,
            models: options.models,
            agent: options.agent,
            settings: options.settings,
            env: options.env,
            now: options.now,
            on_wake: options.on_wake,
            timers: options.timers,
            write_at_close: options.write_at_close,
            report: options.report,
            settle_outcome: options.settle_outcome,
            limits_restarts: options.limits_restarts,
            keeps_abandoned: options.keeps_abandoned,
            parked_at_gate: options.gated,
            withdraw_inputs: options.withdraw_inputs,
            conversation: options.conversation,
            context: options.context,
            read_only,
            closed: AbortController::new(),
            state: Mutex::new(State::new(read_only)),
        })
    }

    fn arc(&self) -> Arc<Self> {
        self.weak
            .upgrade()
            .expect("a scheduler method runs while the scheduler is alive")
    }

    /// Change the state, then run what the change asks of the world outside, with the mutex released.
    fn with_state<R>(&self, change: impl FnOnce(&mut State) -> R) -> R {
        let (result, effects) = {
            let mut state = self.state.lock();
            let result = change(&mut state);
            (result, std::mem::take(&mut state.effects))
        };
        self.run_effects(effects);
        result
    }

    fn run_effects(&self, effects: Effects) {
        let Effects {
            reconcile,
            sweep,
            pins,
            counts,
            aborts,
        } = effects;
        for (delta, kind) in counts {
            self.count_active(delta, &kind);
        }
        for node in pins {
            let weak = self.weak.clone();
            self.session.on_job_end(Box::new(move || {
                if let Some(this) = weak.upgrade() {
                    this.with_state(|state| state.unpin(node));
                }
            }));
        }
        if sweep {
            let weak = self.weak.clone();
            // Rejected only once the Session is closing or failed, when nothing is kept anyway. The job runs whether
            // or not its future is polled.
            drop(self.session.read_on_line(move |_storage| {
                async move {
                    if let Some(this) = weak.upgrade() {
                        this.with_state(|state| {
                            state.sweep_scheduled = false;
                            state.sweep();
                        });
                    }
                    Ok(())
                }
                .boxed()
            }));
        }
        if reconcile {
            let this = self.arc();
            let keep_alive = self.session.keep_alive();
            spawn_on_core(async move {
                this.reconcile().await;
                drop(keep_alive);
            });
        }
        for invocation in aborts {
            spawn_on_core(async move { invocation.controller.abort(None) });
        }
    }

    fn closing(&self) -> bool {
        self.state.lock().closing
    }

    /// Load live tasks and change surviving `running` tasks back to `pending`, counting the restart. Dispatches
    /// nothing; a task cut off `settings.restartLimit` times ends when it is next reserved. Read-only, it only loads
    /// them: a `running` task stays as committed, running in another process. Subscribes and puts its commit on the
    /// line at the call.
    pub fn open(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>> {
        let weak = self.weak.clone();
        if let Err(error) = self
            .session
            .follow_commits(Arc::new(move |publication, _context| {
                if let Some(this) = weak.upgrade() {
                    this.observe(publication);
                }
                Ok(())
            }))
        {
            return futures::future::ready(Err(error)).boxed();
        }
        let weak = self.weak.clone();
        if let Err(error) = self.session.try_subscribe_close(Arc::new(move || {
            if let Some(this) = weak.upgrade() {
                this.seal();
            }
            Ok(())
        })) {
            return futures::future::ready(Err(error)).boxed();
        }
        let weak = self.weak.clone();
        // The host changes the registry on its own thread: the change reaches the scheduler on its core.
        let unsubscribe = self.registry.subscribe(listener_on_core(
            self.session.core(),
            Arc::new(move || {
                let Some(this) = weak.upgrade() else { return };
                this.with_state(|state| state.publications += 1);
                this.notify_blocked();
                // Calls parked at a gate are asked again: the gates installed now decide (spec suspendable §5.2).
                let sleeping: Vec<Arc<AnyTaskRecord>> = this.with_state(|state| {
                    state
                        .sleeping
                        .iter()
                        .map(|id| state.live[id].clone())
                        .collect()
                });
                for record in sleeping {
                    this.wake_gate(&record);
                }
                this.kick();
            }),
        ));
        self.with_state(|state| state.unsubscribe_registry = Some(unsubscribe));
        let this = self.arc();
        let committed = self.session.commit_with(
            change(move |tx| {
                async move {
                    this.published().await?;
                    // Every table read before the first write.
                    let mut scans = Vec::new();
                    for status in LIVE_STATUSES {
                        scans.push(
                            scan_all(|cursor| {
                                let query = TaskQuery {
                                    status: Some(status),
                                    ..TaskQuery::default()
                                };
                                tx.scan_tasks(query, SCAN_PAGE_SIZE, cursor)
                            })
                            .await?,
                        );
                    }
                    for records in scans {
                        for record in records {
                            let record = Arc::new(record);
                            this.with_state(|state| {
                                state.track(None, &record);
                                state.resumed.insert(record.id);
                            });
                            if this.read_only {
                                continue;
                            }
                            // The registry may differ from the one a call parked at its gates under.
                            this.wake_gate(&record);
                            this.with_state(|state| {
                                if record.abandon_on_restart == Some(true) {
                                    state.abandoned.insert(record.id);
                                }
                                if let TaskState::Waiting { policy, .. } = &record.state
                                    && *policy == crate::types::JoinPolicy::FailFast
                                {
                                    state.fail_fast_checks.insert(record.id);
                                }
                            });
                            if matches!(record.state, TaskState::Running { .. }) {
                                let restarts = record.restarts.unwrap_or(0) + 1;
                                let mut next = pending_again(&record);
                                with_restarts(&mut next, restarts);
                                tx.set_task(next)?;
                            }
                        }
                    }
                    Ok(())
                }
                .boxed()
            }),
            context,
            None,
            None,
        );
        let this = self.arc();
        async move {
            committed.await?;
            if this.read_only {
                return Ok(());
            }
            // Derive abort marks a crash left unapplied below cancelled owners, and finalize held outcomes.
            this.with_state(|state| {
                state.cascade_pending = true;
                state.schedule_reconcile();
            });
            this.schedule_wake();
            Ok(())
        }
        .boxed()
    }

    /// Enable scheduling, and make sleeping tasks that are due runnable: a host wakeup, such as an alarm, calls this.
    /// Idempotent; the kick does nothing once closing.
    pub fn resume(&self) -> Result<(), AbortReason> {
        if self.read_only {
            return Err(AbortReason::error(ReadOnlySession::new("running tasks")));
        }
        self.with_state(|state| state.enabled = true);
        self.wake_due();
        self.kick();
        Ok(())
    }

    /// Why a live task cannot run here, if it cannot: its definition is missing, too old, or failed to migrate. A
    /// running task, an abort-marked one, and one holding its outcome are never blocked.
    pub fn blocked_reason(&self, record: &BlockedSubject) -> Option<BlockedReason> {
        let status = record.status;
        if matches!(
            status,
            TaskStatus::Running | TaskStatus::Completing | TaskStatus::Terminal
        ) {
            return None;
        }
        // An abort request runs its handler or orphans the task; a `restart` mark waits for the definition, blocked.
        if record.abort_requested && record.abort_reason.is_none() {
            return None;
        }
        let snapshot = self.registry.snapshot();
        let task = snapshot.task(&record.kind);
        let fit = self.with_state(|state| state.fit(record.id, record.version, task));
        match fit {
            Fit::Blocked { reason, .. } => Some(reason),
            Fit::Fits { task, migrates } => (migrates && !task.definition.has_migrate())
                .then_some(BlockedReason::MigrationFailed),
        }
    }

    /// Call `listener` when blocked reasons may have changed without a commit: a registry change or a failed
    /// migration.
    pub fn subscribe_blocked(&self, listener: BlockedListener) -> Detach {
        let id = self.with_state(|state| {
            let id = state.next_listener;
            state.next_listener += 1;
            state.blocked_listeners.insert(id, listener);
            id
        });
        let weak = self.weak.clone();
        Arc::new(move || {
            if let Some(this) = weak.upgrade() {
                this.with_state(|state| state.blocked_listeners.shift_remove(&id));
            }
        })
    }

    /// When the Session next needs a process: `active` while some task can run now or is running, `at` for the
    /// earliest sleep not yet due. Synchronous, from memory; a task whose chain is not loaded yet counts as it would
    /// alone.
    pub fn wake(&self) -> Wake {
        // A read-only Harness runs nothing, so it never needs a process.
        if self.read_only {
            return Wake {
                active: false,
                at: None,
            };
        }
        let now = (self.now)();
        let registry = self.registry.clone();
        self.with_state(|state| {
            // A reconcile pass with work to do is work too: it finalizes held outcomes and marks cascades, at open as
            // recovery. A process that dies before it lands must be woken again. A pass with nothing to do is not.
            let active = !state.invocations.is_empty()
                || state.reconciling_work > 0
                || state.reconcile_work()
                || state.runs_now(now, registry.as_ref());
            // The earliest sleep not yet due: only `sleeping` holds sleeping tasks, so no pass visits every live task.
            // A sleep without `until` waits only for signals, which a delivery's commit wakes.
            let mut at: Option<f64> = None;
            for id in &state.sleeping {
                let record = &state.live[id];
                if state.asleep(record, now)
                    && let TaskState::Sleeping {
                        until: Some(until), ..
                    } = &record.state
                {
                    at = Some(at.map_or(*until, |at| at.min(*until)));
                }
            }
            Wake { active, at }
        })
    }
}

impl State {
    fn new(read_only: bool) -> Self {
        Self {
            read_only,
            idle_newest: f64::NEG_INFINITY,
            ..Self::default()
        }
    }

    /// Whether a live task can run now: the scan `wake()` needs only while no invocation runs.
    fn runs_now(&self, now: f64, registry: &dyn RegistryReader) -> bool {
        let mut snapshot: Option<Arc<dyn RegistrySnapshot>> = None;
        for record in self.live.values() {
            let state = &record.state;
            if matches!(state, TaskState::Completing { .. }) {
                continue;
            }
            if matches!(state, TaskState::Waiting { .. })
                && !record.abort_requested
                && !self.waiting_on(record, true).is_empty()
            {
                continue;
            }
            if self.asleep(record, now) {
                continue;
            }
            // An abort invocation waits for the live work below it, which counts itself.
            if record.abort_requested && !self.waiting_on(record, true).is_empty() {
                continue;
            }
            // A task no definition can take waits for a registry change, except an abort-marked one, which is
            // orphaned.
            if !record.abort_requested || record.abort_reason.is_some() {
                let snapshot = snapshot.get_or_insert_with(|| registry.snapshot());
                if matches!(
                    self.fit(record.id, record.version, snapshot.task(&record.kind)),
                    Fit::Blocked { .. }
                ) {
                    continue;
                }
            }
            return true;
        }
        false
    }
}

impl TaskScheduler {
    /// Signal every invocation and wait for them, then write the tasks they ran back as `pending` (`writeAtClose`),
    /// as a close is not a crash. Close calls this after every close listener has run, so waits, watches, and streams
    /// a task holds end with the Session's reason, not as cancelled by its signal.
    pub async fn join(&self) -> Result<(), AbortReason> {
        let stopped: Vec<Arc<Invocation>> =
            self.with_state(|state| state.invocations.values().cloned().collect());
        for invocation in &stopped {
            invocation.controller.abort(None);
        }
        futures::future::join_all(stopped.iter().map(|invocation| invocation.done.clone())).await;
        if stopped.is_empty() {
            return Ok(());
        }
        // A close is not a crash: a task it stopped is `pending` again, so the next open counts no restart for it.
        // Read on the line after commits admitted before the seal, such as an abort mark, so the write keeps them. A
        // failure leaves them `running`, counted as if cut off; the Storage guard fails the Session and reports it.
        let this = self.arc();
        let _ = (self.write_at_close)(Box::new(move || {
            this.with_state(|state| {
                stopped
                    .iter()
                    .filter_map(|invocation| {
                        let record = state.live.get(&invocation.task_id)?;
                        matches!(record.state, TaskState::Running { .. }).then(|| {
                            StorageWrite::Task {
                                value: Box::new(pending_again(record)),
                            }
                        })
                    })
                    .collect()
            })
        }))
        .await;
        Ok(())
    }

    /// Commit the abort mark, or settle a task that no registered definition can take as `orphaned` when nothing it
    /// owns is live, then join the run invocation seen on the line; the commit listener signalled it. The abort
    /// invocation starts once the task's ordinary owned work is gone. A `completing` task is only marked. A request
    /// replaces a `restart` mark, so a task abandoned after a restart that waits for its definition is orphaned; with
    /// `keep_restart`, as for an owner's own cleanup, such a task keeps its mark and waits on. The commit takes its
    /// place on the line at the call.
    pub fn abort(
        &self,
        id: TaskId,
        context: &Context,
        keep_restart: bool,
    ) -> BoxFuture<'static, Result<AbortTaskResult, AbortReason>> {
        let this = self.arc();
        let marking = self.session.commit_with(
            change(move |tx| {
                async move {
                    let Some(current) = tx.task(id).await? else {
                        return Err(error(format!("Task {id} does not exist")));
                    };
                    if matches!(current.state, TaskState::Terminal { .. }) {
                        return Ok((AbortTaskResult::Terminal, None));
                    }
                    let current = Arc::new(current);
                    let invocation = this.with_state(|state| state.invocations.get(&id).cloned());
                    // A restart-marked task has no run invocation; it only waits for its abort.
                    if keep_restart && current.abort_reason == Some(AbortReasonKind::Restart) {
                        return Ok((AbortTaskResult::Marked, None));
                    }
                    if invocation.is_none()
                        && !matches!(current.state, TaskState::Completing { .. })
                    {
                        this.load_scopes(false).await?;
                        let owns = this
                            .region(|state| state.has_owned_live(id, None, None), true)
                            .await?;
                        // Resolved once that decision stands, as it may run `migrate`.
                        let resolution = if owns {
                            None
                        } else {
                            Some(this.resolve(&current, this.registry.snapshot()))
                        };
                        if let Some(Resolution::Blocked { reason }) = resolution {
                            this.terminate(
                                tx,
                                &current,
                                TaskOutcome::Orphaned {
                                    reason: reason.as_str().to_owned(),
                                },
                            )
                            .await?;
                            return Ok((AbortTaskResult::Marked, None));
                        }
                    }
                    if !current.abort_requested || current.abort_reason.is_some() {
                        tx.set_task(with_abort_mark(&current, None))?;
                    }
                    let run =
                        invocation.filter(|invocation| invocation.mode == InvocationMode::Run);
                    Ok((AbortTaskResult::Marked, run))
                }
                .boxed()
            }),
            context,
            None,
            None,
        );
        let session = self.session.clone();
        let context = context.clone();
        async move {
            let marked: Marked = marking.await?;
            let (result, run) = marked;
            // The commit listener signalled the run; join it. A run that ignores its signal can outlive a failed
            // Session, which ends the wait instead, with its `SessionFailed`.
            if let Some(run) = run {
                let done = run.done.clone();
                let failed = session.failed();
                await_with_context(
                    async move {
                        match futures::future::select(done, failed).await {
                            futures::future::Either::Left(_) => Ok(()),
                            futures::future::Either::Right((failed, _)) => Err(failed),
                        }
                    },
                    &context,
                )
                .await?;
            }
            Ok(result)
        }
        .boxed()
    }

    /// Takes its place on the line at the call.
    pub fn wait_for_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledTask, AbortReason>> {
        // Check and register on the line so no terminal publication falls between them.
        let this = self.arc();
        let waiter_context = context.clone();
        let found = self.session.read_on_line(move |storage| {
            async move {
                if this.closing() {
                    return Err(closed_error(this.session.failure().as_ref()));
                }
                if this
                    .region(|state| state.live_record(id).is_some(), false)
                    .await?
                {
                    let wait = this.with_state(|state| state.task_waiters.add(id, &waiter_context));
                    return Ok(wait.boxed());
                }
                let Some(record) = storage.task(id, &waiter_context).await? else {
                    return Err(error(format!("Task {id} does not exist")));
                };
                Ok(futures::future::ready(Ok(record)).boxed())
            }
            .boxed()
        });
        async move {
            let found: BoxFuture<'static, Result<SettledTask, AbortReason>> = found.await?;
            found.await
        }
        .boxed()
    }

    /// Resolve when ordinary traversal from the conversation, or from every ownerless conversation, reaches no live
    /// non-background task.
    pub fn wait_for_idle(
        &self,
        conversation_id: Option<ConversationId>,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        if self.closing() {
            return futures::future::ready(Err(closed_error(self.session.failure().as_ref())))
                .boxed();
        }
        if self.with_state(|state| state.idle(conversation_id)) {
            return futures::future::ready(Ok(())).boxed();
        }
        self.with_state(|state| {
            state.schedule_reconcile();
            state.idle_waiters.add(conversation_id, context).boxed()
        })
    }

    /// `Conversation.abort()`: in one commit, withdraw the queued inputs and mark every live non-background task that
    /// ordinary traversal from the conversation reaches; resolves once the scope is idle. With `background`, traversal
    /// crosses background boundaries, and the wait also covers every task it reached. The commit takes its place on
    /// the line at the call.
    pub fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        background: bool,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        let this = self.arc();
        let reaching = self.session.commit_with(
            change(move |tx| {
                async move {
                    this.published().await?;
                    let queued = this.load_scopes(true).await?;
                    let scope = Scope::Conversation(conversation_id);
                    let (reached, marks, withdraw) = this.with_state(|state| {
                        let mut reached = Vec::new();
                        let mut marks = Vec::new();
                        state.walk_down(
                            conversation_node(conversation_id),
                            None,
                            background,
                            None,
                            &mut |item| {
                                if let Some(live) = item.live
                                    && (!item.node.background || background)
                                {
                                    reached.push(live.id);
                                    if !live.abort_requested || live.abort_reason.is_some() {
                                        marks.push(with_abort_mark(&live, None));
                                    }
                                }
                                ControlFlow::Continue(())
                            },
                        );
                        let withdraw: Vec<ConversationId> = queued
                            .iter()
                            .copied()
                            .filter(|id| {
                                state.in_scope(Up::Conversation(*id), scope, background)
                                    == Some(true)
                            })
                            .collect();
                        (reached, marks, withdraw)
                    });
                    for mark in marks {
                        tx.set_task(mark)?;
                    }
                    for id in withdraw {
                        (this.withdraw_inputs)(tx, id).await?;
                    }
                    Ok(reached)
                }
                .boxed()
            }),
            context,
            None,
            None,
        );
        let this = self.arc();
        let context = context.clone();
        async move {
            let reached: Vec<TaskId> = reaching.await?;
            if background {
                for id in reached {
                    this.wait_for_task(id, &context).await?;
                }
            }
            this.wait_for_idle(Some(conversation_id), &context).await
        }
        .boxed()
    }

    /// The ownership memberships a commit's task and conversation changes write (group commit §4.2), at its
    /// admission on the line: for each task created or made terminal, every node from its parent up to and including
    /// the nearest live task, or the root conversation, and then the roots too, conservatively, as a pending end may
    /// unlist the root a creation finds listed; for each conversation created under a task, that task; and the intent
    /// set when a change sets, upgrades, or clears a mark or a held or ended outcome other than `completed`. Loads the
    /// chains it walks; the nodes it installs stay until the commit is published.
    pub async fn membership_keys(&self, tx: &Transaction) -> Result<Vec<String>, AbortReason> {
        let tasks = tx.staged_tasks();
        let conversations = tx.staged_conversations();
        if tasks.is_empty() && conversations.iter().all(|record| record.owner.is_none()) {
            return Ok(Vec::new());
        }
        self.membership_keys_of(tx, tasks, conversations).await
    }

    async fn membership_keys_of(
        &self,
        tx: &Transaction,
        tasks: Vec<AnyTaskRecord>,
        conversations: Vec<ConversationRecord>,
    ) -> Result<Vec<String>, AbortReason> {
        let mut keys = IndexSet::new();
        let overlay = overlay_of(tx);
        let created: HashSet<TaskId> = tx.created_task_ids().into_iter().collect();
        let mut reached: HashMap<String, Option<ConversationId>> = HashMap::new();
        for record in &tasks {
            let changes = self.with_state(|state| {
                intent_changes(state.live.get(&record.id).map(|r| &**r), record)
            });
            if changes {
                keys.insert(INTENT_KEY.to_owned());
            }
            if !created.contains(&record.id) && !matches!(record.state, TaskState::Terminal { .. })
            {
                continue;
            }
            let node = node_of(record);
            self.load_chain(parent_of(&node), Some(&overlay)).await?;
            if self
                .chain_keys(parent_node(&node), &overlay, &mut keys, &mut reached)
                .await?
                .is_some()
            {
                keys.insert(ROOTS_KEY.to_owned());
            }
        }
        for conversation in &conversations {
            let Some(owner) = conversation.owner.as_ref().map(|owner| owner.task_id) else {
                continue;
            };
            self.load_chain(Up::Task(owner), Some(&overlay)).await?;
            self.chain_keys(Node::Task(owner), &overlay, &mut keys, &mut reached)
                .await?;
        }
        Ok(keys.into_iter().collect())
    }

    /// Add the memberships from `start` up to and including the nearest live task, or the root conversation, which it
    /// returns. `reached` keeps, per node walked, where its walk ended, so a chain several tasks of a commit share is
    /// walked once. Whether an ancestor is live can change under a pending commit, so it is read after a touch of the
    /// ancestor's record: a pending end must not stop the chain early. Ownership fields are immutable, so not keyed.
    async fn chain_keys(
        &self,
        start: Node,
        overlay: &Overlay,
        keys: &mut IndexSet<String>,
        reached: &mut HashMap<String, Option<ConversationId>>,
    ) -> Result<Option<ConversationId>, AbortReason> {
        let mut walked: Vec<String> = Vec::new();
        let mut root: Option<ConversationId> = None;
        let mut node: Option<Node> = Some(start);
        while let Some(at) = node {
            let key = owned_key(at);
            // Walked up from here already, for another task of the commit.
            if let Some(end) = reached.get(&key) {
                root = *end;
                break;
            }
            keys.insert(key.clone());
            walked.push(key);
            let task = match at {
                Node::Conversation(conversation) => {
                    node = match self.with_state(|state| state.edge(conversation, Some(overlay))) {
                        None => None,
                        Some(None) => {
                            root = Some(conversation);
                            None
                        }
                        Some(Some(owner)) => Some(Node::Task(owner)),
                    };
                    continue;
                }
                Node::Task(task) => task,
            };
            let mut record = overlay.tasks.get(&task).cloned();
            if record.is_none() {
                if let Some(gate) = self.session.touch(&task_key(task)) {
                    gate.await?;
                    // It may have ended meanwhile, and its node been swept: load the chain above it again.
                    self.load_chain(Up::Task(task), Some(overlay)).await?;
                }
                record = self.with_state(|state| state.live.get(&task).cloned());
            }
            if let Some(record) = &record
                && !matches!(record.state, TaskState::Terminal { .. })
            {
                break;
            }
            let above = match &record {
                Some(record) => Some(node_of(record)),
                None => self.with_state(|state| state.settled.get(&task).copied()),
            };
            node = above.map(|above| parent_node(&above));
        }
        for key in walked {
            reached.insert(key, root);
        }
        Ok(root)
    }

    // ─── Scheduling ────────────────────────────────────────────────────────

    fn observe(&self, publication: &ObservedCommit) {
        // A commit held in memory changes documents only.
        let ObservedCommit::Stored { changes, .. } = publication else {
            return;
        };
        self.advance_contexts(changes);
        let (changed, dirty) = self.with_state(|state| {
            let mut updated: Vec<Arc<AnyTaskRecord>> = Vec::new();
            let mut failed: Vec<TaskId> = Vec::new();
            let mut changed = false;
            // The conversations whose idleness the commit's task changes can change; `None` when a chain is not known.
            let mut dirty: Option<IndexSet<ConversationId>> = Some(IndexSet::new());
            // Edges first, so the tasks a commit creates in a new conversation hang from it.
            for change in changes {
                if let CommitChange::Table(TableCommitChange::Conversation { value }) = change
                    && !state.edges.contains_key(&value.id)
                {
                    state.set_edge(value.id, value.owner.as_ref().map(|owner| owner.task_id));
                }
            }
            for change in changes {
                let CommitChange::Table(TableCommitChange::Task { value }) = change else {
                    continue;
                };
                changed = true;
                let record = Arc::new((**value).clone());
                crate::core_trace!(
                    "sched observe task {} {:?}",
                    record.id,
                    record.state.status()
                );
                let previous = state.live.get(&record.id).cloned();
                if failed_outcome(&record)
                    && previous
                        .as_ref()
                        .is_none_or(|previous| !failed_outcome(previous))
                {
                    failed.push(record.id);
                }
                state.track(previous.as_deref(), &record);
                // Idleness counts live tasks, so only a task that became live or ended can change it, and the
                // inactivity of kept contexts also a task that parked or woke. Collected before `sweep()`, which may
                // forget the chain of a task that ended.
                let liveness = previous.as_ref().is_none_or(|previous| {
                    matches!(record.state, TaskState::Terminal { .. })
                        || parked(previous) != parked(&record)
                });
                if liveness
                    && let Some(scopes) = &mut dirty
                    && !state.add_scopes_above(&record, scopes)
                {
                    dirty = None;
                }
                if matches!(record.state, TaskState::Terminal { .. }) {
                    state.failed_migrations.shift_remove(&record.id);
                    state.fail_fast_checks.shift_remove(&record.id);
                    state.task_waiters.resolve(&record.id, (*record).clone());
                    // Its owner may finalize now.
                    state.schedule_reconcile();
                    continue;
                }
                if record.abort_requested
                    && previous
                        .as_ref()
                        .is_none_or(|previous| !previous.abort_requested)
                {
                    state.cascade_pending = true;
                    // Signal a run invocation of the newly marked task; its next step ends it. Abort listeners are
                    // task code, which never runs inside a publication: the signal follows in a microtask, after host
                    // commit listeners.
                    if let Some(invocation) = state.invocations.get(&record.id)
                        && invocation.mode == InvocationMode::Run
                    {
                        state.effects.aborts.push(invocation.clone());
                    }
                }
                // A request replacing a `restart` mark upgrades the marks of the work below.
                if previous
                    .as_ref()
                    .is_some_and(|previous| previous.abort_reason.is_some())
                    && record.abort_reason.is_none()
                {
                    state.cascade_pending = true;
                }
                let previous_status = previous.as_ref().map(|previous| previous.state.status());
                if matches!(record.state, TaskState::Completing { .. })
                    && previous_status != Some(TaskStatus::Completing)
                {
                    if cancellation_intent(&record) {
                        state.cascade_pending = true;
                    }
                    state.schedule_reconcile();
                }
                if let TaskState::Waiting { policy, .. } = &record.state
                    && *policy == crate::types::JoinPolicy::FailFast
                    && previous_status != Some(TaskStatus::Waiting)
                {
                    state.fail_fast_checks.insert(record.id);
                    state.schedule_reconcile();
                }
                // Its owners and place never change: what is above it is checked once, when it becomes live.
                if previous.is_none() {
                    updated.push(record);
                }
            }
            for id in failed {
                let waiters: Vec<TaskId> = state
                    .waiters
                    .get(&id)
                    .map(|waiters| waiters.iter().copied().collect())
                    .unwrap_or_default();
                for waiter in waiters {
                    if let Some(record) = state.live.get(&waiter)
                        && let TaskState::Waiting { policy, .. } = &record.state
                        && *policy == crate::types::JoinPolicy::FailFast
                    {
                        state.fail_fast_checks.insert(waiter);
                        state.schedule_reconcile();
                    }
                }
            }
            for change in changes {
                // A queued input below a cancelled owner is withdrawn, even after its cascade.
                let CommitChange::Table(TableCommitChange::Submission { value }) = change else {
                    continue;
                };
                if value.status != SubmissionStatus::Queued || value.type_ != SubmissionType::Input
                {
                    continue;
                }
                // Only an owner with cancellation intent withdraws it; a later intent's mark runs the cascade then.
                if state.intent.is_empty() {
                    continue;
                }
                let conversation = value.conversation_id;
                if !state.known(conversation_node(conversation))
                    || state.below_cancelled(Up::Conversation(conversation))
                {
                    state.cascade_pending = true;
                }
            }
            for record in &updated {
                // Work created below a cancelled owner, even after its cascade, is aborted too.
                if state.unloaded.contains(&record.id) {
                    state.schedule_reconcile();
                } else if !record.background
                    && !record.abort_requested
                    && state.below_cancelled(parent_of(&node_of(record)))
                {
                    state.cascade_pending = true;
                }
            }
            // A cascade that a reservation or step found pending runs with the next commit of any kind.
            if state.cascade_pending {
                state.schedule_reconcile();
            }
            state.sweep();
            (changed, dirty)
        });
        if !changed {
            return;
        }
        self.settle_idle(dirty);
        self.kick();
    }
}

impl State {
    /// Add the conversations above `record` to `scopes`: those whose idleness a change of it can change. False when an
    /// owner edge or owner task on the way up is not known. A conversation already in `scopes` has everything above it
    /// there too.
    fn add_scopes_above(
        &self,
        record: &AnyTaskRecord,
        scopes: &mut IndexSet<ConversationId>,
    ) -> bool {
        // A child task lives in its owner's conversation, so the first conversation above a task is its own: the walk
        // skips the owner chain between, which made a change deep in a long chain cost its depth.
        let mut conversation = record.conversation_id;
        while !scopes.contains(&conversation) {
            scopes.insert(conversation);
            let owner = match self.edge(conversation, None) {
                None => return false,
                Some(None) => return true,
                Some(Some(owner)) => owner,
            };
            let Some(node) = self.node(owner, None) else {
                return false;
            };
            conversation = node.conversation_id;
        }
        true
    }

    /// The entries `changes` append to each conversation with a kept context, in the order of their first entry.
    fn appended_entries(
        &self,
        changes: &[CommitChange],
    ) -> Option<IndexMap<ConversationId, Vec<EntryRecord>>> {
        if self.contexts.is_empty() {
            return None;
        }
        let mut appended: Option<IndexMap<ConversationId, Vec<EntryRecord>>> = None;
        for change in changes {
            let CommitChange::Table(TableCommitChange::Entry { value }) = change else {
                continue;
            };
            if !self.contexts.contains_key(&value.conversation_id) {
                continue;
            }
            appended
                .get_or_insert_with(IndexMap::new)
                .entry(value.conversation_id)
                .or_default()
                .push(value.clone());
        }
        appended
    }
}

/// What `advance_contexts()` found for one kept range, before the host reads it needs.
enum Advance {
    /// No range is kept for the conversation, or none is left.
    Gone,
    /// Kept, idle with an expiry: the check reads the clock.
    CheckExpiry,
    /// Kept, with no expiry to check.
    Extend,
}

impl TaskScheduler {
    /// Extend each kept context range with the entries a stored commit appended to its conversation, so a later read
    /// needs no Storage scan. Entries are published in ID order. The clock and the settings are read outside the state
    /// lock, as they are the host's, one conversation after the other, where upstream's `#advanceContexts()` reads
    /// them: the clock for an idle range's expiry, then the byte limit for each range it keeps.
    fn advance_contexts(&self, changes: &[CommitChange]) {
        let Some(appended) = self.with_state(|state| state.appended_entries(changes)) else {
            return;
        };
        for (conversation_id, entries) in appended {
            // Keeping an earlier conversation's range may have dropped this one past the byte limit.
            let found = self.with_state(|state| match state.contexts.get(&conversation_id) {
                None => Advance::Gone,
                Some(kept) if kept.idle_since.is_some() && kept.expires_at.is_some() => {
                    Advance::CheckExpiry
                }
                Some(_) => Advance::Extend,
            });
            let now = match found {
                Advance::Gone => continue,
                Advance::CheckExpiry => Some((self.now)()),
                Advance::Extend => None,
            };
            let advanced = self.with_state(|state| {
                let kept = state.contexts.get(&conversation_id)?;
                // An idle range past its retention is dropped here too: entry-only commits do not run `settle_idle()`,
                // and a host may decline the expiry timer. `expires_at` was fixed when it went idle, so no settings are
                // read here.
                if let (Some(now), Some(expires_at)) = (now, kept.expires_at)
                    && expires_at <= now
                {
                    state.drop_context(conversation_id);
                    return None;
                }
                match advance_range(&kept.range, &entries) {
                    None => {
                        state.drop_context(conversation_id);
                        None
                    }
                    Some(range) => Some((range, kept.idle_since, kept.expires_at)),
                }
            });
            if let Some((range, idle_since, expires_at)) = advanced {
                let limit = self.context_retention_bytes();
                self.with_state(|state| {
                    state.keep_context(conversation_id, range, idle_since, expires_at, limit);
                });
            }
        }
    }
}

impl TaskScheduler {
    /// `settings.contextRetentionMs`. Upstream reads 0 when the host's settings throw; they cannot here.
    fn context_retention_ms(&self) -> f64 {
        (self.settings)().context_retention_ms
    }

    /// `settings.contextRetentionBytes`. Upstream reads 0 when the host's settings throw, as for
    /// `#contextRetentionMs()`; they cannot here.
    fn context_retention_bytes(&self) -> f64 {
        (self.settings)().context_retention_bytes
    }

    /// After task changes below the conversations in `scopes` (every conversation when `None`): resolve their idle
    /// waiters and the Harness-wide ones, drop the kept contexts whose idle period passed the retention, then start or
    /// end the idle periods of the kept contexts in `scopes`. A task change can change the idleness only of the
    /// conversations above it, so no check visits every conversation.
    fn settle_idle(&self, scopes: Option<IndexSet<ConversationId>>) {
        let now = (self.now)();
        let retention = self.context_retention_ms();
        let ids = self.with_state(|state| {
            let all = scopes.is_none() || state.unknowns_changed;
            state.unknowns_changed = false;
            if all {
                state.full_idle_checks += 1;
            }
            state.resolve_idle_waiters(if all { None } else { scopes.as_ref() });
            // Expired first: a context past its retention is dropped even when the same commit makes it busy again.
            state.expire_contexts(now, retention);
            match (&scopes, all) {
                (Some(scopes), false) => scopes.iter().copied().collect::<Vec<_>>(),
                _ => state.contexts.keys().copied().collect(),
            }
        });
        for conversation_id in ids {
            // `Some(idle_since)` when the kept context's conversation is inactive with a retention, which
            // `sleeps_on_signals()` checks next.
            let inactive = self.with_state(|state| {
                let kept = state.contexts.get(&conversation_id)?;
                let idle_since = kept.idle_since;
                if !state.inactive(conversation_id) {
                    if idle_since.is_some() {
                        if let Some(kept) = state.contexts.get_mut(&conversation_id) {
                            kept.idle_since = None;
                        }
                        state.idle_order.shift_remove(&conversation_id);
                    }
                    return None;
                }
                if retention <= 0.0 {
                    state.drop_context(conversation_id);
                    return None;
                }
                Some(idle_since)
            });
            let Some(idle_since) = inactive else { continue };
            // Read outside the state lock, as they are the host's, where upstream's `#sleepsOnSignals()` reads them.
            let kept_until = (self.now)() + self.context_retention_ms();
            self.with_state(|state| {
                if state.sleeps_on_signals(conversation_id, kept_until) {
                    state.drop_context(conversation_id);
                } else if idle_since.is_none()
                    && let Some(kept) = state.contexts.get_mut(&conversation_id)
                {
                    kept.idle_since = Some(now);
                    kept.expires_at = Some(now + retention);
                    state.mark_idle(conversation_id, now);
                }
            });
        }
        self.schedule_expiry();
    }
}

impl State {
    /// Resolve the idle waiters of the conversations in `scopes` (all when `None`) and the Harness-wide ones.
    fn resolve_idle_waiters(&self, scopes: Option<&IndexSet<ConversationId>>) {
        for conversation_id in self.idle_waiters.keys() {
            if let (Some(id), Some(scopes)) = (conversation_id, scopes)
                && !scopes.contains(&id)
            {
                continue;
            }
            if self.idle(conversation_id) {
                self.idle_waiters.resolve(&conversation_id, ());
            }
        }
    }

    /// Drop the kept contexts idle for at least `retention`, oldest first, with the retention setting of now; with no
    /// retention, every idle one, also those whose idle period a clock that went back makes start after now.
    fn expire_contexts(&mut self, now: f64, retention: f64) {
        let order: Vec<(ConversationId, f64)> = self
            .idle_order
            .iter()
            .map(|(id, since)| (*id, *since))
            .collect();
        for (conversation_id, idle_since) in order {
            if retention > 0.0 && now - idle_since < retention {
                return;
            }
            self.drop_context(conversation_id);
        }
    }

    /// Start the idle period of a kept context in the expiry order. An idle period older than the newest one kept,
    /// which a clock that went back starts, sorts the order again, and the newest is taken from what is kept then.
    fn mark_idle(&mut self, conversation_id: ConversationId, idle_since: f64) {
        self.idle_order.shift_remove(&conversation_id);
        self.idle_order.insert(conversation_id, idle_since);
        if self.idle_order.len() == 1 || idle_since >= self.idle_newest {
            self.idle_newest = idle_since;
            return;
        }
        // A stable sort, as `Array.prototype.sort` is.
        self.idle_order.sort_by(|_, a, _, b| a.total_cmp(b));
        self.idle_newest = *self
            .idle_order
            .iter()
            .next_back()
            .map(|(_, since)| since)
            .expect("the order holds the context just marked");
    }

    /// Forget a kept context, idle or not, and its place in the expiry order.
    fn drop_context(&mut self, conversation_id: ConversationId) {
        if let Some(kept) = self.contexts.shift_remove(&conversation_id) {
            self.context_bytes -= kept.bytes;
        }
        self.idle_order.shift_remove(&conversation_id);
    }

    /// Whether a live task of the conversation sleeps on signals, which can take any time, with no deadline or one
    /// past `kept_until`, the end of the retention from now.
    fn sleeps_on_signals(&self, conversation_id: ConversationId, kept_until: f64) -> bool {
        let mut sleeps = false;
        self.walk_down(
            conversation_node(conversation_id),
            None,
            false,
            None,
            &mut |Reached { node, live, .. }| {
                if let Some(live) = live
                    && !node.background
                    && let TaskState::Sleeping { until, signals, .. } = &live.state
                    && (until.is_none()
                        || (signals.as_ref().is_some_and(|signals| !signals.is_empty())
                            && until.is_some_and(|until| until > kept_until)))
                {
                    sleeps = true;
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            },
        );
        sleeps
    }

    /// Keep a context as the most recently used, then drop others past `limit`, the byte limit: idle ones first,
    /// which no run needs soon, then active ones, least recently used first in each.
    fn keep_context(
        &mut self,
        conversation_id: ConversationId,
        range: ContextRange,
        idle_since: Option<f64>,
        expires_at: Option<f64>,
        limit: f64,
    ) {
        let previous = self.contexts.shift_remove(&conversation_id);
        let cache = match previous {
            Some(previous) => {
                self.context_bytes -= previous.bytes;
                previous.entry_bytes
            }
            None => HashMap::new(),
        };
        let (bytes, entry_bytes) = range_bytes(&range, &cache);
        self.contexts.insert(
            conversation_id,
            KeptContext {
                range,
                idle_since,
                expires_at,
                bytes,
                entry_bytes,
            },
        );
        self.context_bytes += bytes;
        for idle in [true, false] {
            let ids: Vec<ConversationId> = self
                .contexts
                .iter()
                .filter(|(_, other)| other.idle_since.is_some() == idle)
                .map(|(id, _)| *id)
                .collect();
            for id in ids {
                if self.context_bytes as f64 <= limit {
                    return;
                }
                if id != conversation_id {
                    self.drop_context(id);
                }
            }
        }
    }
}

impl TaskScheduler {
    /// Drop the expired contexts when the earliest idle context expires, on a background timer, which never keeps the
    /// process alive. Where the host declines it, as the default does in Cloudflare Workers, none is kept: a pending
    /// timer could keep a Durable Object from being evicted, and eviction frees the contexts. There, task changes
    /// alone check expiry.
    fn schedule_expiry(&self) {
        let oldest = self.with_state(|state| state.idle_order.values().next().copied());
        let at = oldest.map(|oldest| oldest + self.context_retention_ms());
        let (disarm, arm) = self.with_state(|state| {
            if state
                .expiry
                .as_ref()
                .is_some_and(|expiry| Some(expiry.at) == at)
            {
                return (None, None);
            }
            let disarm = state.expiry.take().map(|expiry| expiry.disarm);
            match at {
                Some(at) if !state.closing => (disarm, Some(at)),
                _ => (disarm, None),
            }
        });
        if let Some(disarm) = disarm {
            disarm();
        }
        let Some(at) = arm else { return };
        // As the wake timer's (`arm_timer`): the pending timer keeps the scheduler and the Harness until it fires or
        // is disarmed.
        let keep_alive = self.session.keep_alive();
        if keep_alive.orphaned() {
            return;
        }
        let this = self.arc();
        let fired = Arc::new(AtomicBool::new(false));
        let firing = fired.clone();
        let disarm = self.timers.background(
            Box::new(move || {
                let _keep_alive = keep_alive;
                let _fired = this.with_state(|state| ArmedTimer::fire(&mut state.expiry, &firing));
                let now = (this.now)();
                let retention = this.context_retention_ms();
                this.with_state(|state| state.expire_contexts(now, retention));
                this.schedule_expiry();
            }),
            at - (self.now)(),
        );
        if let Some(disarm) = disarm {
            self.keep_timer(ArmedTimer { at, fired, disarm }, |state| &mut state.expiry);
        }
    }

    /// Keep `armed` in the slot `slot` picks, where upstream stores it in the step that arms it. It was armed with the
    /// mutex released, so it may have fired since, a close since then disarmed nothing, and another thread may have
    /// armed one too. A fired timer is dropped: kept, it would stand for a pending timer, and the next arm for its time
    /// would be skipped. A pending timer keeps the Harness, so the one not kept is disarmed: this one once closing,
    /// else the later of the two, since the earlier one's firing arms the next.
    fn keep_timer(
        &self,
        armed: ArmedTimer,
        slot: impl FnOnce(&mut State) -> &mut Option<ArmedTimer>,
    ) {
        let mut fired = None;
        let dropped = self.with_state(|state| {
            if armed.fired.load(Ordering::SeqCst) {
                fired = Some(armed);
                return None;
            }
            if state.closing {
                return Some(armed);
            }
            let slot = slot(state);
            match slot.take() {
                Some(other) if other.at <= armed.at => {
                    *slot = Some(other);
                    Some(armed)
                }
                other => {
                    *slot = Some(armed);
                    other
                }
            }
        });
        drop(fired);
        if let Some(dropped) = dropped {
            (dropped.disarm)();
        }
    }
}

// ─── Ownership ───────────────────────────────────────────────────────────

impl State {
    fn schedule_reconcile(&mut self) {
        // A read-only reconcile could only fail: what it writes is refused, and its own commits fail the Session.
        if self.reconcile_scheduled || self.closing || self.read_only {
            return;
        }
        self.reconcile_scheduled = true;
        self.effects.reconcile = true;
    }
}

impl TaskScheduler {
    /// One commit that applies what committed records imply: abort marks below live owners with cancellation intent
    /// (spec §5.4), `failFast` marks (spec §5.5), withdrawn queued inputs below cancelled owners, and the final
    /// terminal record of every `completing` task whose ordinary owned work is gone. The durable records are the
    /// intent, so this also repairs whatever a crash left unapplied. Resolves idle waiters that the loaded edges
    /// decide.
    async fn reconcile(self: Arc<Self>) {
        let work = self.with_state(|state| {
            state.reconcile_scheduled = false;
            let work = state.reconcile_work();
            if work {
                state.reconciling_work += 1;
            }
            work
        });
        let this = self.clone();
        let result = self
            .session
            .commit_internal(
                change(move |tx| async move { this.reconcile_change(tx).await }.boxed()),
                &self.context,
            )
            .await;
        if let Err(error) = result {
            // No extension code runs in this commit: a throw is a storage failure, a host callback, or a bug. None is
            // fixed by running the pass again, so it fails the Session, which reports it.
            self.fail_session(error, None);
        }
        if work {
            self.with_state(|state| state.reconciling_work -= 1);
        }
        self.schedule_wake();
        // Its commit's task changes were settled at their publication; a waiter that asked for this pass checks again,
        // and what its chain loads resolved can make any scope idle.
        if self.with_state(|state| state.unknowns_changed) {
            self.settle_idle(None);
            return;
        }
        let now = (self.now)();
        let retention = self.context_retention_ms();
        self.with_state(|state| {
            state.resolve_idle_waiters(None);
            // A pass checks expiry too, for hosts that decline the expiry timer.
            state.expire_contexts(now, retention);
        });
        self.schedule_expiry();
    }

    /// The body of the reconcile commit.
    async fn reconcile_change(&self, tx: &Transaction) -> Result<(), AbortReason> {
        if self.closing() {
            return Ok(());
        }
        // A cascade scans the queued inputs, which waits for every unpublished commit: a request made before the scan
        // is covered by it, and none is published while the job holds the line after it.
        let cascade = self.with_state(|state| state.cascade_pending);
        let queued = self.load_scopes(cascade).await?;
        if cascade {
            self.with_state(|state| state.cascade_pending = false);
        }
        // `#marks()` and `#finalize()` are async functions upstream: each caller resumes a microtask after it returns.
        let marks = self.marks().returned().await?;
        for mark in marks.values() {
            tx.set_task(with_abort_mark(&mark.record, mark.reason))?;
        }
        let withdrawn = self
            .region(
                |state| {
                    queued
                        .iter()
                        .copied()
                        .filter(|id| state.below_cancelled(Up::Conversation(*id)))
                        .collect::<Vec<_>>()
                },
                true,
            )
            .await?;
        for id in withdrawn {
            (self.withdraw_inputs)(tx, id).await?;
        }
        self.finalize(tx).returned().await
    }

    /// The abort marks committed records imply (spec §5.4, §5.5): every live foreground task below a live owner with
    /// cancellation intent, which is its nearest one (a walk down from each owner with intent does not enter another,
    /// whose own walk covers what is below it), and every other live task in the `on` of a `failFast` waiter one of
    /// whose tasks failed. A cascade from an abandoned owner passes its `restart` reason on; any other intent marks,
    /// or upgrades a `restart` mark, as a request. Collected first, so a request wins over a `restart` mark of the
    /// same pass. Derived again on every pass, as loading edges can reveal a cancelled owner. Takes the `failFast`
    /// checks once its decision stands.
    async fn marks(&self) -> Result<IndexMap<TaskId, Mark>, AbortReason> {
        // Terminal tasks in a checked `on`, read from Storage: each one's outcome is final.
        let mut ended: HashMap<TaskId, Option<Arc<AnyTaskRecord>>> = HashMap::new();
        loop {
            let plan = self.region(|state| state.plan_marks(&ended), true).await?;
            match plan {
                PlannedMarks::Missing(missing) => {
                    for id in missing {
                        let record = self.session.line_storage().task(id, &self.context).await?;
                        ended.insert(id, record.map(Arc::new));
                    }
                }
                PlannedMarks::Marks { marks, checked } => {
                    self.with_state(|state| {
                        for id in &checked {
                            state.fail_fast_checks.shift_remove(id);
                        }
                    });
                    return Ok(marks);
                }
            }
        }
    }
}

impl State {
    /// `marks()`' decision region; the `failFast` members it needs from Storage first, when `ended` lacks them.
    fn plan_marks(&self, ended: &HashMap<TaskId, Option<Arc<AnyTaskRecord>>>) -> PlannedMarks {
        let mut marks: IndexMap<TaskId, Mark> = IndexMap::new();
        // A mark rewrites the whole record, so the record it copies is read as a task record, keyed: a commit of the
        // task that is not published yet makes the region wait and run again, rather than stage a mark over a stale
        // checkpoint.
        let mark = |marks: &mut IndexMap<TaskId, Mark>,
                    found: &AnyTaskRecord,
                    reason: Option<AbortReasonKind>| {
            let record = self
                .live_record(found.id)
                .expect("a task a mark finds is live");
            if marks
                .get(&record.id)
                .is_some_and(|staged| staged.reason.is_none())
            {
                return;
            }
            if record.abort_requested && (record.abort_reason.is_none() || reason.is_some()) {
                return;
            }
            marks.insert(record.id, Mark { record, reason });
        };
        self.record(INTENT_KEY);
        for id in &self.intent {
            let owner = self.live_record(*id).expect("a task with intent is live");
            // Only an owner abandoned after a restart, and nothing else, passes its reason on.
            let restart =
                owner.abort_reason == Some(AbortReasonKind::Restart) && !failed_outcome(&owner);
            let enter = |below: TaskId| !self.intent.contains(&below);
            self.walk_down(Node::Task(*id), None, false, Some(&enter), &mut |item| {
                if let Some(live) = &item.live
                    && !item.node.background
                {
                    mark(
                        &mut marks,
                        live,
                        restart.then_some(AbortReasonKind::Restart),
                    );
                }
                ControlFlow::Continue(())
            });
        }
        let checked: Vec<TaskId> = self.fail_fast_checks.iter().copied().collect();
        let mut missing: Vec<TaskId> = Vec::new();
        for id in &checked {
            let Some(waiter) = self.live_record(*id) else {
                continue;
            };
            let TaskState::Waiting { on, .. } = &waiter.state else {
                continue;
            };
            let mut failed = false;
            for member in on {
                match self
                    .live_record(*member)
                    .map(Some)
                    .or_else(|| ended.get(member).cloned())
                {
                    None => missing.push(*member),
                    Some(Some(record)) if failed_outcome(&record) => failed = true,
                    Some(_) => {}
                }
            }
            if !failed {
                continue;
            }
            // Every other live task: the failed one keeps its own outcome.
            for member in on {
                if let Some(record) = self.live_record(*member)
                    && !failed_outcome(&record)
                {
                    mark(&mut marks, &record, None);
                }
            }
        }
        if missing.is_empty() {
            PlannedMarks::Marks { marks, checked }
        } else {
            PlannedMarks::Missing(missing)
        }
    }

    /// Whether a reconcile pass would have work: a cascade to derive, held outcomes to check, or `failFast` waits.
    fn reconcile_work(&self) -> bool {
        self.cascade_pending
            || !self.finalize_checks.is_empty()
            || !self.fail_fast_checks.is_empty()
    }
}

impl TaskScheduler {
    /// Write the terminal record of every `completing` task without live ordinary owned work. Finalizing one can free
    /// its owner, so this repeats over the commit's candidates until nothing changes. A held scheduler outcome gets
    /// its Harness cleanup here. In rounds, one decision region each: the holders the tasks of one round free are
    /// checked once, in the next, so a holder of many tasks that end together is walked once, not once per task. The
    /// first round takes the `completing` tasks to check once its decision stands.
    async fn finalize(&self, tx: &Transaction) -> Result<(), AbortReason> {
        let mut done: HashSet<TaskId> = HashSet::new();
        // The commit's candidates, kept in step with the terminal records each round stages.
        let mut overlay = overlay_of(tx);
        let mut round: Vec<TaskId> = self.with_state(|state| {
            let round = state.finalize_checks.iter().copied().collect();
            state.finalize_checks.clear();
            round
        });
        loop {
            let ids = round;
            let plan = {
                let overlay = &mut overlay;
                let done = &done;
                self.region(|state| state.plan_round(&ids, overlay, done), true)
                    .await?
            };
            for (record, terminal) in plan.finalized {
                tx.set_task((*terminal).clone())?;
                overlay.tasks.insert(record.id, terminal);
                done.insert(record.id);
                let outcome = match &record.state {
                    TaskState::Completing { outcome } => outcome.clone(),
                    _ => unreachable!("a finalized task was completing"),
                };
                // REMINDER: only the scheduler writes `faulted` and `orphaned` (spec §5.4); their cleanup waits for
                // this commit.
                if matches!(
                    outcome,
                    TaskOutcome::Faulted { .. } | TaskOutcome::Orphaned { .. }
                ) {
                    (self.settle_outcome)(tx, &record, outcome).await?;
                }
            }
            if plan.next.is_empty() {
                return Ok(());
            }
            round = plan.next;
        }
    }
}

impl State {
    /// One finalize round's decision: which of `ids` are `completing` without live ordinary owned work below them, in
    /// the commit's candidates with the round's own finalizations applied in order, and the holders above them to
    /// check next. Tasks finalized have no live work below them, so walks down skip them. It applies the round's
    /// terminal records to `overlay` while it decides and takes them back before it returns, so a run again starts
    /// from the same candidates.
    fn plan_round(
        &self,
        ids: &[TaskId],
        overlay: &mut Overlay,
        finalized: &HashSet<TaskId>,
    ) -> PlannedRound {
        // The tasks finalized so far, earlier rounds' and this one's, without copying the former.
        let mut round: HashSet<TaskId> = HashSet::new();
        let mut ended: Vec<(Arc<AnyTaskRecord>, Arc<AnyTaskRecord>, bool)> = Vec::new();
        let mut next: IndexSet<TaskId> = IndexSet::new();
        for id in ids {
            let staged = overlay.tasks.get(id).cloned();
            let record = staged.clone().or_else(|| self.live_record(*id));
            let Some(record) = record else { continue };
            let TaskState::Completing { outcome } = &record.state else {
                continue;
            };
            if round.contains(id) || finalized.contains(id) {
                continue;
            }
            let done = |id: TaskId| round.contains(&id) || finalized.contains(&id);
            if self.has_owned_live(*id, Some(overlay), Some(&done)) {
                continue;
            }
            let terminal = Arc::new(with_state(
                &record,
                TaskState::Terminal {
                    outcome: outcome.clone(),
                },
            ));
            overlay.tasks.insert(*id, terminal.clone());
            round.insert(*id);
            ended.push((record.clone(), terminal, staged.is_some()));
            let above = self.nearest_live_above(&node_of(&record), Some(overlay));
            if let Some(above) = above
                && matches!(above.state, TaskState::Completing { .. })
            {
                next.insert(above.id);
            }
        }
        for (record, _, staged) in &ended {
            if *staged {
                overlay.tasks.insert(record.id, record.clone());
            } else {
                overlay.tasks.shift_remove(&record.id);
            }
        }
        PlannedRound {
            finalized: ended
                .into_iter()
                .map(|(record, terminal, _)| (record, terminal))
                .collect(),
            next: next.into_iter().collect(),
        }
    }
}

impl TaskScheduler {
    /// Load the owner chains of the tasks in `unloaded` and, with `queued`, of every conversation with queued inputs,
    /// on the Session line; returns the latter. Reads through the line's Storage, so it may run inside a commit
    /// callback.
    ///
    /// Upstream's `#loadScopes()` is an async function: its caller resumes a microtask after it returns.
    async fn load_scopes(&self, queued: bool) -> Result<Vec<ConversationId>, AbortReason> {
        let loaded = self.load_scopes_body(queued).await;
        microtask().await;
        loaded
    }

    async fn load_scopes_body(&self, queued: bool) -> Result<Vec<ConversationId>, AbortReason> {
        let unloaded: Vec<TaskId> =
            self.with_state(|state| state.unloaded.iter().copied().collect());
        for id in unloaded {
            // An earlier load in this loop may have passed it.
            if self.with_state(|state| state.unloaded.contains(&id)) {
                self.load_chain(Up::Task(id), None).await?;
            }
        }
        if !queued {
            return Ok(Vec::new());
        }
        // A scan, which cannot be keyed: it waits for every unpublished commit.
        let storage = self.session.line_storage();
        let query = SubmissionQuery {
            status: Some(SubmissionStatus::Queued),
            ..SubmissionQuery::default()
        };
        let submissions = scan_all(|cursor| {
            let storage = storage.clone();
            let query = query.clone();
            let context = self.context.clone();
            async move {
                storage
                    .scan_submissions(&query, SCAN_PAGE_SIZE, cursor.as_ref(), &context)
                    .await
            }
        })
        .await?;
        let conversations: IndexSet<ConversationId> = submissions
            .iter()
            .filter(|submission| submission.type_ == SubmissionType::Input)
            .map(|submission| submission.conversation_id)
            .collect();
        for id in &conversations {
            self.load_chain(Up::Conversation(*id), None).await?;
        }
        Ok(conversations.into_iter().collect())
    }

    /// Load the owner edges and task nodes from `start` up to its ownerless root. A known task outside `unloaded` ends
    /// the walk, as its chain is loaded; the `unloaded` tasks passed have a loaded chain afterwards. Loading a node can
    /// reveal a cancelled owner, so it makes the next reconcile derive cascade marks. The nodes it installs stay until
    /// the job's commit is published (`pin()`).
    async fn load_chain(&self, start: Up, overlay: Option<&Overlay>) -> Result<(), AbortReason> {
        let mut passed: Vec<TaskId> = Vec::new();
        let mut installed = false;
        let walked = self
            .load_chain_walk(start, overlay, &mut passed, &mut installed)
            .await;
        // `idle()` counts a live task whose chain is not loaded as inside every scope it may be in: what this load
        // resolved, also when it stopped early, can make such a scope idle without a task change below it.
        self.with_state(|state| {
            if passed.iter().any(|id| state.live.contains_key(id))
                || (installed && state.live_unloaded())
            {
                state.unknowns_changed = true;
                // A waiter such a task held is checked again at the pass's end, also when this load was not a
                // reconcile's.
                state.schedule_reconcile();
            }
        });
        // Upstream returns from inside its `try` when a task is missing, which skips this.
        if walked? {
            self.with_state(|state| {
                for id in &passed {
                    state.unloaded.shift_remove(id);
                }
            });
        }
        Ok(())
    }

    /// `load_chain()`'s walk; false when it stopped at a missing task.
    async fn load_chain_walk(
        &self,
        start: Up,
        overlay: Option<&Overlay>,
        passed: &mut Vec<TaskId>,
        installed: &mut bool,
    ) -> Result<bool, AbortReason> {
        let mut at: Option<Up> = Some(start);
        while let Some(up) = at {
            match up {
                Up::Task(id) => {
                    let (node, unloaded) = self.with_state(|state| {
                        let node = state
                            .live
                            .get(&id)
                            .map(|record| node_of(record))
                            .or_else(|| state.settled.get(&id).copied());
                        (node, state.unloaded.contains(&id))
                    });
                    // Created in this commit: the load from its own record covers what is above it.
                    if node.is_none()
                        && overlay.is_some_and(|overlay| overlay.tasks.contains_key(&id))
                    {
                        break;
                    }
                    if node.is_some() && !unloaded {
                        break;
                    }
                    let node = match node {
                        Some(node) => node,
                        None => {
                            // Through the line's Storage: a task whose creation or end is not published yet waits for
                            // it.
                            crate::core_trace!("sched load_chain read task {id}");
                            let Some(record) =
                                self.session.line_storage().task(id, &self.context).await?
                            else {
                                return Ok(false);
                            };
                            let node = node_of(&record);
                            self.with_state(|state| {
                                if matches!(record.state, TaskState::Terminal { .. }) {
                                    state.settle(id, node);
                                    state.pin(Node::Task(id));
                                    *installed = true;
                                }
                                // A loaded node can reveal a cancelling owner: the next reconcile derives marks again.
                                state.schedule_reconcile();
                            });
                            node
                        }
                    };
                    passed.push(id);
                    at = Some(parent_of(&node));
                }
                Up::Conversation(conversation) => {
                    let mut edge = self.with_state(|state| state.edge(conversation, overlay));
                    if edge.is_none() {
                        // Through the line's Storage: a conversation whose creation is not published yet waits for it,
                        // so a missing record is never mistaken for an ownerless one.
                        let record = self
                            .session
                            .line_storage()
                            .conversation(conversation, &self.context)
                            .await?;
                        let owner =
                            record.and_then(|record| record.owner.map(|owner| owner.task_id));
                        self.with_state(|state| {
                            state.set_edge(conversation, owner);
                            state.pin(conversation_node(conversation));
                            *installed = true;
                            // A loaded node can reveal a cancelling owner: the next reconcile derives marks again.
                            state.schedule_reconcile();
                        });
                        edge = Some(owner);
                    }
                    at = edge.flatten().map(Up::Task);
                }
            }
        }
        Ok(true)
    }
}

impl State {
    /// Whether a live task's chain is not loaded yet: one `idle()` counts as inside every scope it may be in.
    fn live_unloaded(&self) -> bool {
        self.unloaded.iter().any(|id| self.live.contains_key(id))
    }

    fn set_edge(&mut self, conversation_id: ConversationId, owner: Option<TaskId>) {
        self.edges.insert(conversation_id, owner);
        // The conversation now hangs from its owner, or is a root; with nothing below it, it waits for the sweep.
        self.relist(conversation_node(conversation_id));
        self.drop_if_unneeded(conversation_node(conversation_id));
    }

    /// Know a terminal task a chain load read, so walks pass through it; its own chain is not loaded yet.
    fn settle(&mut self, id: TaskId, node: TaskNode) {
        self.settled.insert(id, node);
        self.unloaded.insert(id);
        self.relist(Node::Task(id));
        self.drop_if_unneeded(Node::Task(id));
    }

    /// Queue an ended task or a conversation for the sweep when nothing is listed below it.
    fn drop_if_unneeded(&mut self, node: Node) {
        if let Node::Task(id) = node
            && self.live.contains_key(&id)
        {
            return;
        }
        if self.below.contains_key(&node) {
            return;
        }
        self.drop_queue.insert(node);
        self.schedule_sweep();
    }

    /// Sweep in a job of its own on the Session line, after the operation underway: a rejected commit, one with
    /// nothing to write, and a read publish nothing, so the sweep at the end of `observe` would not run for what they
    /// loaded.
    fn schedule_sweep(&mut self) {
        if self.sweep_scheduled || self.closing {
            return;
        }
        self.sweep_scheduled = true;
        self.effects.sweep = true;
    }

    /// Drop the queued nodes that are still unneeded: not live, nothing listed below. Runs once a publication is fully
    /// tracked, and as a job of its own on the line, never inside an operation: work a commit creates below a chain
    /// its own callback loaded keeps that chain. A flat loop: unlisting already queued every node on the way up that
    /// lost its last listed node.
    fn sweep(&mut self) {
        let queue = std::mem::take(&mut self.drop_queue);
        for node in queue.iter().copied() {
            // Queued again once its pins go.
            if self.below.contains_key(&node) || self.pins.contains_key(&node) {
                continue;
            }
            match node {
                Node::Conversation(id) => {
                    self.edges.remove(&id);
                    self.roots.shift_remove(&id);
                }
                Node::Task(id) => {
                    if !self.live.contains_key(&id) {
                        self.settled.remove(&id);
                        self.unloaded.shift_remove(&id);
                    }
                }
            }
        }
    }
}

impl TaskScheduler {
    /// Run `decide`, a decision region (group commit §6): synchronous, reading scheduler memory and recording the keys
    /// it reads, staging nothing and changing no scheduler state. When a key it read has an unpublished writer, its
    /// result is dropped: once that writer is published, `refresh` (`reload_scopes()`) reloads what the region needs
    /// and it runs again. A waiting job holds the line, so unpublished writes only shrink, and the runs converge. What
    /// a region read that had no unpublished writer gets none for the rest of the job, so its result stands while the
    /// job applies it.
    ///
    /// Upstream's `#region()` is an async function: its caller resumes a microtask after it returns.
    async fn region<T>(
        &self,
        decide: impl FnMut(&State) -> T,
        refresh: bool,
    ) -> Result<T, AbortReason> {
        let decided = self.region_body(decide, refresh).await;
        microtask().await;
        decided
    }

    async fn region_body<T>(
        &self,
        mut decide: impl FnMut(&State) -> T,
        refresh: bool,
    ) -> Result<T, AbortReason> {
        loop {
            let (result, keys) = {
                let state = self.state.lock();
                *state.reading.borrow_mut() = Some(IndexSet::new());
                let result = decide(&state);
                let keys = state.reading.borrow_mut().take().unwrap_or_default();
                (result, keys)
            };
            let gates: Vec<_> = keys
                .iter()
                .filter_map(|key| self.session.touch(key))
                .collect();
            crate::core_trace!("sched region keys={keys:?} gates={}", gates.len());
            if gates.is_empty() {
                return Ok(result);
            }
            futures::future::try_join_all(gates).await?;
            crate::core_trace!("sched region gates open");
            if refresh {
                self.reload_scopes().await?;
            }
        }
    }

    /// Load the chains a region walks, again after it waited: what was published meanwhile may list new work.
    async fn reload_scopes(&self) -> Result<(), AbortReason> {
        self.load_scopes(false).await.map(|_| ())
    }
}

impl State {
    /// In a decision region, note that it reads `key`; anywhere else, nothing.
    fn record(&self, key: &str) {
        if let Some(reading) = self.reading.borrow_mut().as_mut() {
            reading.insert(key.to_owned());
        }
    }

    /// A live task's committed record, read by a decision region.
    fn live_record(&self, id: TaskId) -> Option<Arc<AnyTaskRecord>> {
        self.record(&task_key(id));
        self.live.get(&id).cloned()
    }

    /// Keep `node`, which a chain load of the job on the line installed, until that job's commit is published or
    /// fails: work it creates below the node needs it, and the sweep would drop it as unneeded before then.
    fn pin(&mut self, node: Node) {
        *self.pins.entry(node).or_insert(0) += 1;
        self.effects.pins.push(node);
    }

    /// The end of a pin's job (`pin()`'s `onJobEnd` callback).
    fn unpin(&mut self, node: Node) {
        let Some(count) = self.pins.get_mut(&node) else {
            return;
        };
        *count -= 1;
        if *count > 0 {
            return;
        }
        self.pins.remove(&node);
        self.drop_if_unneeded(node);
    }

    /// Bring the scheduler's sets in line with a task's committed record. A task that ended may free the nearest live
    /// task above it: one holding its outcome finalizes, an abort-marked one runs its abort handler; its waiters may
    /// run.
    fn track(&mut self, previous: Option<&AnyTaskRecord>, record: &Arc<AnyTaskRecord>) {
        let id = record.id;
        if let Some(invocation) = self.invocations.get(&id) {
            invocation.state.lock().record = Some(record.clone());
        }
        let terminal = matches!(record.state, TaskState::Terminal { .. });
        if terminal {
            if previous.is_some() && !self.closing {
                self.count_active(-1.0, &record.kind);
            }
            self.resumed.shift_remove(&id);
        } else if previous.is_none() && !self.closing {
            self.count_active(1.0, &record.kind);
        }
        if let Some(TaskState::Waiting { on, .. }) = previous.map(|previous| &previous.state) {
            for on in on {
                delete_from(&mut self.waiters, on, &id);
            }
        }
        if terminal {
            let node = node_of(record);
            self.live.shift_remove(&id);
            self.sleeping.shift_remove(&id);
            self.gate_wakes.shift_remove(&id);
            self.intent.shift_remove(&id);
            self.runnable.shift_remove(&id);
            self.finalize_checks.shift_remove(&id);
            self.settled.insert(id, node);
            // Before anything is forgotten: the walk up to the task it held passes the ended tasks between them. Its
            // chain is loaded, as every commit that ends a task loads the chains of `unloaded` first.
            self.release(&node, None);
            if let Some(waiters) = self.waiters.get(&id) {
                for waiter in waiters.clone().drain(..) {
                    self.runnable.insert(waiter);
                }
            }
            self.relist(Node::Task(id));
            self.drop_if_unneeded(Node::Task(id));
            return;
        }
        self.live.insert(id, record.clone());
        if previous.is_none() {
            if !self.known(parent_node(&node_of(record))) {
                self.unloaded.insert(id);
            }
            self.relist(Node::Task(id));
        }
        if cancellation_intent(record) {
            self.intent.insert(id);
        } else {
            self.intent.shift_remove(&id);
        }
        if matches!(record.state, TaskState::Completing { .. }) {
            self.runnable.shift_remove(&id);
            self.finalize_checks.insert(id);
        } else {
            self.runnable.insert(id);
        }
        if let TaskState::Waiting { on, .. } = &record.state {
            for on in on {
                add_to(&mut self.waiters, *on, id);
            }
        }
        if matches!(record.state, TaskState::Sleeping { .. }) {
            self.sleeping.insert(id);
        } else {
            self.sleeping.shift_remove(&id);
            self.gate_wakes.shift_remove(&id);
        }
    }

    /// The nearest live task above ended ordinary work may be free now: one holding its outcome, or an aborting one.
    fn release(
        &mut self,
        node: &TaskNode,
        overlay: Option<&Overlay>,
    ) -> Option<Arc<AnyTaskRecord>> {
        let above = self.nearest_live_above(node, overlay);
        if let Some(above) = &above {
            if matches!(above.state, TaskState::Completing { .. }) {
                self.finalize_checks.insert(above.id);
            } else if above.abort_requested {
                self.runnable.insert(above.id);
            }
        }
        above
    }

    /// List `start` under its parent node in `below` while it is a live task or has nodes listed below it, and unlist
    /// it otherwise; then its parent, as far up as that changes. So `below` holds exactly the tree around live work; a
    /// parent that loses its last listed node is queued for the sweep. A loop, as ownership chains can be deeper than
    /// the call stack.
    fn relist(&mut self, start: Node) {
        let mut node = start;
        loop {
            let needed = matches!(node, Node::Task(id) if self.live.contains_key(&id))
                || self.below.contains_key(&node);
            let parent: Option<Option<Node>> = match node {
                Node::Conversation(id) => self.edges.get(&id).map(|owner| owner.map(Node::Task)),
                Node::Task(id) => {
                    let known = self
                        .live
                        .get(&id)
                        .map(|record| node_of(record))
                        .or_else(|| self.settled.get(&id).copied());
                    let Some(known) = known else { return };
                    Some(Some(parent_node(&known)))
                }
            };
            let Some(parent) = parent else { return };
            let Some(parent) = parent else {
                let Node::Conversation(root) = node else {
                    unreachable!("only a conversation is ownerless")
                };
                if needed {
                    self.roots.insert(root);
                } else {
                    self.roots.shift_remove(&root);
                }
                return;
            };
            let listed = self
                .below
                .get(&parent)
                .is_some_and(|children| children.contains(&node));
            if listed == needed {
                return;
            }
            if needed {
                let first = !self.below.contains_key(&parent);
                add_to(&mut self.below, parent, node);
                if !first {
                    return;
                }
            } else {
                delete_from(&mut self.below, &parent, &node);
                if self.below.contains_key(&parent) {
                    return;
                }
                self.drop_if_unneeded(parent);
            }
            node = parent;
        }
    }

    /// The nearest live task above ended ordinary work `node`, in the overlay's view: the one that work held, if any.
    /// Work at or below a background task holds nothing above it.
    fn nearest_live_above(
        &self,
        node: &TaskNode,
        overlay: Option<&Overlay>,
    ) -> Option<Arc<AnyTaskRecord>> {
        self.record(INTENT_KEY);
        let mut current = *node;
        while !current.background {
            let owner = match current.owner {
                Some(owner) => owner,
                None => self.edge(current.conversation_id, overlay).flatten()?,
            };
            let record = overlay
                .and_then(|overlay| overlay.tasks.get(&owner).cloned())
                .or_else(|| self.live_record(owner));
            if let Some(record) = &record
                && !matches!(record.state, TaskState::Terminal { .. })
            {
                return Some(record.clone());
            }
            current = match &record {
                Some(record) => node_of(record),
                None => *self.settled.get(&owner)?,
            };
        }
        None
    }

    /// Whether the chain above `node` is loaded, without walking: known tasks outside `unloaded` have a loaded chain.
    fn known(&self, node: Node) -> bool {
        match node {
            Node::Task(id) => {
                (self.live.contains_key(&id) || self.settled.contains_key(&id))
                    && !self.unloaded.contains(&id)
            }
            Node::Conversation(id) => match self.edges.get(&id) {
                None => false,
                Some(None) => true,
                Some(Some(owner)) => self.known(Node::Task(*owner)),
            },
        }
    }

    /// Owner task of a conversation, `Some(None)` when ownerless, `None` while not loaded.
    fn edge(&self, id: ConversationId, overlay: Option<&Overlay>) -> Option<Option<TaskId>> {
        if let Some(edge) = overlay.and_then(|overlay| overlay.edges.get(&id)) {
            return Some(*edge);
        }
        self.record(&conversation_key(id));
        self.edges.get(&id).copied()
    }

    fn node(&self, id: TaskId, overlay: Option<&Overlay>) -> Option<TaskNode> {
        overlay
            .and_then(|overlay| overlay.tasks.get(&id))
            .or_else(|| self.live.get(&id))
            .map(|record| node_of(record))
            .or_else(|| self.settled.get(&id).copied())
    }

    /// Walk up from `start`: owner tasks and conversations, ending at an ownerless root or an edge not loaded yet.
    /// `visit` breaks the walk with a value.
    fn above<R>(
        &self,
        start: Up,
        overlay: Option<&Overlay>,
        mut visit: impl FnMut(Step) -> ControlFlow<R>,
    ) -> Option<R> {
        let mut at = Some(start);
        while let Some(up) = at {
            match up {
                Up::Task(task) => {
                    let Some(node) = self.node(task, overlay) else {
                        return visit(Step::Unknown).break_value();
                    };
                    if let ControlFlow::Break(value) = visit(Step::Task { task, node }) {
                        return Some(value);
                    }
                    at = Some(parent_of(&node));
                }
                Up::Conversation(conversation) => {
                    if let ControlFlow::Break(value) = visit(Step::Conversation(conversation)) {
                        return Some(value);
                    }
                    let Some(edge) = self.edge(conversation, overlay) else {
                        return visit(Step::Unknown).break_value();
                    };
                    at = edge.map(Up::Task);
                }
            }
        }
        None
    }

    /// The tasks below `start` that a walk down reaches: those `below` lists and, under an overlay, the commit's new
    /// tasks, with its candidates in place of committed records. Background tasks are reached but not entered, unless
    /// `cross_background`, and neither are the tasks `enter` rejects. A loop, as chains can be deeper than the call
    /// stack. `visit` breaks the walk.
    fn walk_down(
        &self,
        start: Node,
        overlay: Option<&Overlay>,
        cross_background: bool,
        enter: Option<&dyn Fn(TaskId) -> bool>,
        visit: &mut dyn FnMut(Reached) -> ControlFlow<()>,
    ) {
        let links = overlay.map(|overlay| self.links(overlay));
        let mut pending: Vec<Node> = vec![start];
        while let Some(at) = pending.pop() {
            self.record(&owned_key(at));
            let lists = [self.below.get(&at), links.and_then(|links| links.get(&at))];
            for children in lists.into_iter().flatten() {
                for child in children {
                    #[cfg(feature = "test-hooks")]
                    self.walked.set(self.walked.get() + 1);
                    let child_id = match child {
                        Node::Conversation(_) => {
                            pending.push(*child);
                            continue;
                        }
                        Node::Task(id) => *id,
                    };
                    let record = overlay
                        .and_then(|overlay| overlay.tasks.get(&child_id))
                        .or_else(|| self.live.get(&child_id))
                        .cloned();
                    let node = match &record {
                        Some(record) => node_of(record),
                        None => match self.settled.get(&child_id) {
                            Some(node) => *node,
                            None => continue,
                        },
                    };
                    let live =
                        record.filter(|record| !matches!(record.state, TaskState::Terminal { .. }));
                    if visit(Reached {
                        id: child_id,
                        node,
                        live,
                    })
                    .is_break()
                    {
                        return;
                    }
                    if (cross_background || !node.background)
                        && enter.is_none_or(|enter| enter(child_id))
                    {
                        pending.push(*child);
                    }
                }
            }
        }
    }

    /// The links walks down need for the commit's new tasks: each one under its parent node, then each node above it
    /// that `below` does not list yet, until one it lists, a live task (always listed), or the chain's end.
    fn links<'o>(&self, overlay: &'o Overlay) -> &'o HashMap<Node, JsSet<Node>> {
        overlay.links.get_or_init(|| {
            let mut links: HashMap<Node, JsSet<Node>> = HashMap::new();
            for record in overlay.tasks.values() {
                if self.live.contains_key(&record.id) || self.settled.contains_key(&record.id) {
                    continue;
                }
                let mut child = Node::Task(record.id);
                let mut parent: Option<Node> = Some(parent_node(&node_of(record)));
                while let Some(at) = parent {
                    if links
                        .get(&at)
                        .is_some_and(|children| children.contains(&child))
                    {
                        break;
                    }
                    add_to(&mut links, at, child);
                    if let Node::Task(id) = at
                        && (self.live.contains_key(&id) || overlay.tasks.contains_key(&id))
                    {
                        break;
                    }
                    let above: Option<Node> = match at {
                        Node::Conversation(id) => {
                            self.edge(id, Some(overlay)).flatten().map(Node::Task)
                        }
                        Node::Task(id) => self.settled.get(&id).map(parent_node),
                    };
                    if let Some(above) = above
                        && self
                            .below
                            .get(&above)
                            .is_some_and(|children| children.contains(&at))
                    {
                        break;
                    }
                    child = at;
                    parent = above;
                }
            }
            links
        })
    }

    /// The live ordinary owned work of `owner` (spec §5.5): the live non-background tasks below it that a walk down
    /// reaches without entering a background task; with `first`, only the first. Candidates in `overlay` replace
    /// committed records; the walk does not enter tasks in `done`, which have none. Owner chains must be loaded.
    fn owned_live(
        &self,
        owner: TaskId,
        overlay: Option<&Overlay>,
        first: bool,
        done: Option<Finalized<'_>>,
    ) -> Vec<TaskId> {
        let mut found = Vec::new();
        let enter = done.map(|done| move |id: TaskId| !done(id));
        let enter = enter.as_ref().map(|enter| enter as &dyn Fn(TaskId) -> bool);
        self.walk_down(Node::Task(owner), overlay, false, enter, &mut |item| {
            if item.live.is_none() || item.node.background {
                return ControlFlow::Continue(());
            }
            found.push(item.id);
            if first {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        found
    }

    fn has_owned_live(
        &self,
        owner: TaskId,
        overlay: Option<&Overlay>,
        done: Option<Finalized<'_>>,
    ) -> bool {
        !self.owned_live(owner, overlay, true, done).is_empty()
    }

    /// Whether ordinary traversal from `scope` reaches `start`: walking up reaches the scope's conversation, or an
    /// ownerless one for `Roots`, without crossing a background owner, unless `cross_background`. `None` while an
    /// edge is not loaded.
    fn in_scope(&self, start: Up, scope: Scope, cross_background: bool) -> Option<bool> {
        self.record(INTENT_KEY);
        let found = self.above(start, None, |step| match step {
            Step::Unknown => ControlFlow::Break(None),
            Step::Conversation(conversation) => {
                if scope == Scope::Conversation(conversation) {
                    ControlFlow::Break(Some(true))
                } else {
                    ControlFlow::Continue(())
                }
            }
            Step::Task { node, .. } => {
                if node.background && !cross_background {
                    ControlFlow::Break(Some(false))
                } else {
                    ControlFlow::Continue(())
                }
            }
        });
        match found {
            Some(found) => found,
            None => Some(scope == Scope::Roots),
        }
    }

    /// Whether a live owner's cancellation intent reaches `start`: walking up finds an owner with intent before a
    /// background owner without it. Terminal owners never cascade (spec §5.4).
    fn below_cancelled(&self, start: Up) -> bool {
        self.cancelling_owner(start).is_some()
    }

    /// The nearest live owner above `start` whose cancellation intent reaches it, if any; see `below_cancelled`.
    fn cancelling_owner(&self, start: Up) -> Option<Arc<AnyTaskRecord>> {
        self.record(INTENT_KEY);
        // Nothing cancels, the common case: no walk.
        if self.intent.is_empty() {
            return None;
        }
        self.above(start, None, |step| match step {
            Step::Unknown => ControlFlow::Break(None),
            Step::Conversation(_) => ControlFlow::Continue(()),
            Step::Task { task, node } => {
                if let Some(live) = self.live.get(&task)
                    && cancellation_intent(live)
                {
                    return ControlFlow::Break(Some(live.clone()));
                }
                if node.background {
                    ControlFlow::Break(None)
                } else {
                    ControlFlow::Continue(())
                }
            }
        })
        .flatten()
    }

    /// `#countActive()`, as an effect: the metric is called once the mutex is released.
    fn count_active(&mut self, delta: f64, kind: &str) {
        self.effects.counts.push((delta, kind.to_owned()));
    }
}

impl TaskScheduler {
    /// Count a task in or out of `pi.durable.tasks.active`. Commit observers count at a commit's publication, which
    /// must not throw, so a throwing adapter is reported.
    fn count_active(&self, delta: f64, kind: &str) {
        let attributes = SpanAttributes::from([("task".to_owned(), AttributeValue::from(kind))]);
        if let Err(error) = self.active_metric.add(delta, Some(&attributes)) {
            (self.report)(error, TELEMETRY, None);
        }
    }
}

// ─── Scheduling, invocations and the runtime ──────────────────────────────

impl TaskScheduler {
    /// Fail the Session, which reports it, for a throw in one of the scheduler's own commits; ignored once closing.
    fn fail_session(&self, error: AbortReason, context: Option<&Context>) {
        if !self.closing() {
            self.session.fail(error, context, None, None);
        }
    }

    /// Close listener: runs synchronously once admission is sealed, before `join()`, or when the Session fails.
    fn seal(&self) {
        let kinds: Vec<String> = self.with_state(|state| {
            state
                .live
                .values()
                .map(|record| record.kind.clone())
                .collect()
        });
        for kind in kinds {
            self.count_active(-1.0, &kind);
        }
        let unsubscribe = self.with_state(|state| {
            state.resumed.clear();
            state.closing = true;
            state.unsubscribe_registry.take()
        });
        self.closed
            .abort(Some(closed_error(self.session.failure().as_ref())));
        if let Some(unsubscribe) = unsubscribe
            && let Err(error) = unsubscribe()
        {
            (self.report)(error, REGISTRY, None);
        }
        let error = closed_error(self.session.failure().as_ref());
        let (expiry, timer) = self.with_state(|state| {
            state.task_waiters.reject_all(error.clone());
            state.idle_waiters.reject_all(error);
            state.contexts.clear();
            state.context_bytes = 0;
            state.idle_order.clear();
            (state.expiry.take(), state.timer.take())
        });
        if let Some(expiry) = expiry {
            (expiry.disarm)();
        }
        if let Some(timer) = timer {
            (timer.disarm)();
        }
    }

    /// Recompute the wake in a microtask the line never waits for, with no order relative to host commit listeners
    /// (one already queued serves later changes too): arm the built-in timer, or tell `onWake` of a change.
    fn schedule_wake(&self) {
        let scheduled = self.with_state(|state| {
            if state.wake_scheduled || state.closing || state.read_only {
                return false;
            }
            state.wake_scheduled = true;
            true
        });
        if !scheduled {
            return;
        }
        let this = self.arc();
        let keep_alive = self.session.keep_alive();
        spawn_on_core(async move {
            let _keep_alive = keep_alive;
            let closing = this.with_state(|state| {
                state.wake_scheduled = false;
                state.closing
            });
            if closing {
                return;
            }
            let wake = this.wake();
            let Some(on_wake) = this.on_wake.clone() else {
                let enabled = this.with_state(|state| state.enabled);
                this.arm_timer(if enabled { wake.at } else { None });
                return;
            };
            let last = this.with_state(|state| state.last_wake);
            if last == Some(wake) {
                return;
            }
            match on_wake(wake) {
                // Only a delivered wake counts: after a throw, the next change or kick offers it again.
                Ok(()) => this.with_state(|state| state.last_wake = Some(wake)),
                Err(error) => (this.report)(error, ON_WAKE, None),
            }
        });
    }

    /// Keep the timer for the earliest sleep. It keeps the process alive, unlike the context expiry timer: a process
    /// with a sleeping task has work left, such as a retry backoff. Rechecks the clock when it fires, so a wake before
    /// `until` only arms it again.
    fn arm_timer(&self, at: Option<f64>) {
        let (disarm, arm) = self.with_state(|state| {
            if state
                .timer
                .as_ref()
                .is_some_and(|timer| Some(timer.at) == at)
            {
                return (None, None);
            }
            let disarm = state.timer.take().map(|timer| timer.disarm);
            match at {
                Some(at) if !state.closing => (disarm, Some(at)),
                _ => (disarm, None),
            }
        });
        if let Some(disarm) = disarm {
            disarm();
        }
        let Some(at) = arm else { return };
        // Upstream's closure keeps the scheduler, and through it the Harness, which is the Session: the pending timer
        // keeps both until it fires or is disarmed, so a Harness dropped without close still wakes and runs its due
        // tasks. The Harness callbacks the scheduler runs tasks with hold the Harness weakly (harness.rs), so a
        // scheduler whose Harness is already gone, kept by a handle that holds it alone, arms nothing: its tasks'
        // agent and env would fail with "Session is closed".
        let keep_alive = self.session.keep_alive();
        if keep_alive.orphaned() {
            return;
        }
        let this = self.arc();
        let fired = Arc::new(AtomicBool::new(false));
        let firing = fired.clone();
        let disarm = self.timers.foreground(
            Box::new(move || {
                let _keep_alive = keep_alive;
                let _fired = this.with_state(|state| ArmedTimer::fire(&mut state.timer, &firing));
                this.wake_due();
                this.kick();
            }),
            at - (self.now)(),
        );
        self.keep_timer(ArmedTimer { at, fired, disarm }, |state| &mut state.timer);
    }

    /// Wake a call parked at a gate, so its gates are asked again; a sleep whose deadline passed takes the deadline
    /// path when reserved (`woke()`). Other records are left alone.
    fn wake_gate(&self, record: &AnyTaskRecord) {
        if !(self.parked_at_gate)(record) {
            return;
        }
        self.with_state(|state| {
            state.gate_wakes.insert(record.id);
            state.runnable.insert(record.id);
        });
    }

    /// Make every sleeping task whose time has come a reservation candidate.
    fn wake_due(&self) {
        // The clock is read once per sleeping task, as upstream's loop calls `this.#now()` for each, and outside the
        // state lock, as it is the host's.
        let sleeping: Vec<TaskId> =
            self.with_state(|state| state.sleeping.iter().copied().collect());
        for id in sleeping {
            let now = (self.now)();
            self.with_state(|state| {
                if !state.asleep(&state.live[&id], now) {
                    state.runnable.insert(id);
                }
            });
        }
    }

    /// What a report about `task`'s current definition says of its extension: the one that installed it.
    fn current_extension(&self, kind: &str) -> Option<String> {
        let snapshot = self.registry.snapshot();
        installer_of(snapshot.as_ref(), snapshot.task(kind).as_ref())
    }

    /// `settings.restartLimit`. Upstream reads the default when the host's settings throw; they cannot here.
    fn restart_limit(&self) -> f64 {
        (self.settings)().restart_limit
    }

    fn notify_blocked(&self) {
        let listeners: Vec<BlockedListener> =
            self.with_state(|state| state.blocked_listeners.values().cloned().collect());
        for listener in listeners {
            if let Err(error) = listener() {
                (self.report)(error, ReportInfo::ListenerError, None);
            }
        }
    }

    fn kick(&self) {
        self.schedule_wake();
        let start = self.with_state(|state| {
            state.dirty = true;
            if state.draining || !state.enabled || state.closing {
                return false;
            }
            state.draining = true;
            true
        });
        crate::core_trace!("sched kick start={start}");
        // Never commit synchronously from a commit or registry listener.
        if start {
            let this = self.arc();
            let keep_alive = self.session.keep_alive();
            spawn_on_core(async move {
                this.drain().await;
                drop(keep_alive);
            });
        }
    }

    async fn drain(self: Arc<Self>) {
        let drained: Result<(), AbortReason> = async {
            while self.with_state(|state| {
                let more = state.dirty && state.enabled && !state.closing;
                if more {
                    state.dirty = false;
                }
                more
            }) {
                crate::core_trace!("sched drain pass");
                let reservations = self.reserve().await?;
                // The callers on other threads whose results are on their way resume first, so a close they call
                // seals the Harness before a handler starts (see the header).
                for reservation in reservations {
                    self.start(reservation);
                }
            }
            Ok(())
        }
        .await;
        // As in `reconcile()`: the reservation commit runs no extension code.
        if let Err(error) = drained {
            self.fail_session(error, None);
        }
        let dirty = self.with_state(|state| {
            state.draining = false;
            state.dirty
        });
        // A wakeup that arrived after the loop's last check still needs its pass.
        if dirty {
            self.kick();
        }
    }

    /// Reserve every eligible task in one commit; orphan abort-marked tasks no definition can take, unless abandoned
    /// after a restart. The first pass after open only abort-marks the abandoned tasks, so later passes see the marks.
    async fn reserve(&self) -> Result<Vec<Reservation>, AbortReason> {
        let reservations: Arc<Mutex<Vec<Reservation>>> = Arc::default();
        let faulted: Arc<Mutex<Vec<Faulted>>> = Arc::default();
        let abandoned: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        let this = self.arc();
        let (reserved_, faulted_, abandoned_) =
            (reservations.clone(), faulted.clone(), abandoned.clone());
        let committed = self
            .session
            .commit_internal(
                change(move |tx| {
                    async move {
                        crate::core_trace!("sched reserve callback");
                        if this.with_state(|state| !state.enabled || state.closing) {
                            return Ok(());
                        }
                        let ids: Vec<TaskId> =
                            this.with_state(|state| state.abandoned.iter().copied().collect());
                        if !ids.is_empty() {
                            let keeps = this.keeps_abandoned.clone();
                            let unmarked = this
                                .region(
                                    |state| {
                                        ids.iter()
                                            .filter_map(|id| state.live_record(*id))
                                            .filter(|record| {
                                                if record.abort_requested {
                                                    return false;
                                                }
                                                let owner = record
                                                    .owner
                                                    .and_then(|owner| state.live_record(owner));
                                                owner.is_none_or(|owner| !keeps(&owner))
                                            })
                                            .collect::<Vec<_>>()
                                    },
                                    false,
                                )
                                .await?;
                            for record in unmarked {
                                tx.set_task(with_abort_mark(
                                    &record,
                                    Some(AbortReasonKind::Restart),
                                ))?;
                            }
                            *abandoned_.lock() = ids;
                            return Ok(());
                        }
                        this.load_scopes(false).await?;
                        // Every pass picks up sleeps whose time has come: a pass started by any change may be the
                        // first to run after a deadline, and the wake it schedules no longer keeps a timer for a due
                        // sleep.
                        this.wake_due();
                        let plan = this.plan_candidates((this.now)()).await?;
                        crate::core_trace!(
                            "sched reserve plan ready={:?}",
                            plan.ready.iter().map(|(record, _)| record.id).collect::<Vec<_>>()
                        );
                        // Work below an owner with cancellation intent waits for its cascade mark instead of running
                        // a phase; schedule the cascade, which may not have run yet.
                        if plan.cascade {
                            this.with_state(|state| {
                                state.cascade_pending = true;
                                state.schedule_reconcile();
                            });
                        }
                        // Taken once per pass, and only when some task is a candidate.
                        let mut snapshot: Option<Arc<dyn RegistrySnapshot>> = None;
                        let mut publication = 0;
                        for (record, woke) in plan.ready {
                            let id = record.id;
                            let mode = if record.abort_requested {
                                InvocationMode::Abort
                            } else {
                                InvocationMode::Run
                            };
                            // Work cut off `restartLimit` times in a row would run forever: an abort handler, or a
                            // phase of a kind that does not end itself at the limit, ends the task `faulted`
                            // instead. The settings are read only for a task that was cut off at all.
                            let cut_off = record.restarts.is_some_and(|restarts| {
                                f64::from(restarts) >= this.restart_limit()
                            });
                            if cut_off
                                && (mode == InvocationMode::Abort
                                    || !(this.limits_restarts)(&record.kind))
                            {
                                let restarts = record.restarts.unwrap_or(0);
                                let message = match mode {
                                    InvocationMode::Abort => format!(
                                        "Abort handler of task {id} ({}) was cut off {restarts} times",
                                        record.kind
                                    ),
                                    InvocationMode::Run => format!(
                                        "Task {id} ({}) was cut off {restarts} times without progress",
                                        record.kind
                                    ),
                                };
                                this.terminate(
                                    tx,
                                    &record,
                                    TaskOutcome::Faulted {
                                        error: TaskOutcomeError {
                                            message: message.clone(),
                                            detail: Some(serde_json::json!({
                                                "reason": "restart_limit"
                                            })),
                                        },
                                    },
                                )
                                .await?;
                                faulted_.lock().push((record, message));
                                continue;
                            }
                            let snapshot = match &snapshot {
                                Some(snapshot) => snapshot.clone(),
                                None => {
                                    publication = this.with_state(|state| state.publications);
                                    let taken = this.registry.snapshot();
                                    snapshot = Some(taken.clone());
                                    taken
                                }
                            };
                            let (task, resolved) = match this.resolve(&record, snapshot.clone()) {
                                Resolution::Blocked { reason } => {
                                    // An abandoned task waits for its definition, so its abort handler can clean up.
                                    if mode == InvocationMode::Abort && record.abort_reason.is_none() {
                                        this.terminate(
                                            tx,
                                            &record,
                                            TaskOutcome::Orphaned {
                                                reason: reason.as_str().to_owned(),
                                            },
                                        )
                                        .await?;
                                    }
                                    continue;
                                }
                                Resolution::Ready { task, record } => (task, record),
                            };
                            if !Arc::ptr_eq(&resolved, &record)
                                || !matches!(record.state, TaskState::Running { .. })
                            {
                                tx.set_task(reserved(&resolved, woke))?;
                            }
                            // Registered on the line, so marks and later reservations see it and close joins it;
                            // `end()` makes it a candidate again.
                            let extension = installer_of(snapshot.as_ref(), Some(&task));
                            let invocation = this.with_state(|state| {
                                state.runnable.shift_remove(&id);
                                this.create_invocation(state, &record, mode, extension)
                            });
                            reserved_.lock().push(Reservation {
                                invocation,
                                task,
                                snapshot,
                                publication,
                            });
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                &self.context,
            )
            .await;
        let reservations = std::mem::take(&mut *reservations.lock());
        if let Err(error) = committed {
            for reservation in &reservations {
                let id = reservation.invocation.task_id;
                self.with_state(|state| {
                    state.invocations.shift_remove(&id);
                    state.runnable.insert(id);
                });
                reservation.invocation.finish();
            }
            return Err(error);
        }
        for (record, message) in std::mem::take(&mut *faulted.lock()) {
            (self.report)(
                error(message),
                ReportInfo::TaskFaulted {
                    task: report_task_of_record(&record),
                    extension: self.current_extension(&record.kind),
                    reason: TaskFaultedReason::RestartLimit,
                },
                None,
            );
        }
        // Marked, or already marked or gone: done with them. Reserve again, now seeing the marks.
        let abandoned = std::mem::take(&mut *abandoned.lock());
        self.with_state(|state| {
            for id in &abandoned {
                state.abandoned.shift_remove(id);
            }
            if !abandoned.is_empty() {
                state.dirty = true;
            }
        });
        Ok(reservations)
    }

    /// Plan a reservation pass over the candidates, taken out of `runnable` while it plans: a task made a candidate
    /// meanwhile, such as a waiter whose last task ended, lands in the fresh set, so the pass's decision to drop it
    /// cannot erase that. The candidates not dropped go back in front of the fresh set, unless they ended or hold
    /// meanwhile.
    async fn plan_candidates(&self, now: f64) -> Result<ReservationPlan, AbortReason> {
        // An async function upstream: its caller resumes a microtask after it returns.
        let plan = self.plan_candidates_body(now).await;
        microtask().await;
        plan
    }

    async fn plan_candidates_body(&self, now: f64) -> Result<ReservationPlan, AbortReason> {
        let candidates = self.with_state(|state| std::mem::take(&mut state.runnable));
        crate::core_trace!(
            "sched candidates {:?}",
            candidates.iter().collect::<Vec<_>>()
        );
        let plan = self
            .region(|state| state.plan_reservation(&candidates, now), true)
            .await;
        let dropped: HashSet<TaskId> = plan
            .as_ref()
            .map(|plan| plan.dropped.iter().copied().collect())
            .unwrap_or_default();
        self.with_state(|state| {
            let mut merged = JsSet::new();
            for id in &candidates {
                let status = state.live.get(id).map(|record| record.state.status());
                if !dropped.contains(id)
                    && status.is_some_and(|status| status != TaskStatus::Completing)
                {
                    merged.insert(*id);
                }
            }
            merged.extend(state.runnable.drain(..));
            state.runnable = merged;
        });
        plan
    }

    /// Resolve the record's definition by kind, migrating an older stored version.
    fn resolve(
        &self,
        record: &Arc<AnyTaskRecord>,
        snapshot: Arc<dyn RegistrySnapshot>,
    ) -> Resolution {
        let task = snapshot.task(&record.kind);
        let fit = self.with_state(|state| state.fit(record.id, record.version, task));
        let task = match fit {
            Fit::Blocked { reason, .. } => return Resolution::Blocked { reason },
            Fit::Fits {
                task,
                migrates: false,
            } => {
                return Resolution::Ready {
                    task,
                    record: record.clone(),
                };
            }
            Fit::Fits { task, .. } => task,
        };
        let definition = task.definition.clone();
        let migrated = definition
            .migrate_json(
                record.input.clone(),
                checkpoint_of(&record.state).clone(),
                record.version,
            )
            .unwrap_or_else(|| Err(missing_migration(record, definition.version())));
        match migrated {
            Ok((input, checkpoint)) => {
                let mut next = (**record).clone();
                next.version = definition.version();
                next.input = input;
                next.state = with_checkpoint(&record.state, checkpoint);
                Resolution::Ready {
                    task,
                    record: Arc::new(next),
                }
            }
            Err(failure) => {
                self.with_state(|state| {
                    state.failed_migrations.insert(
                        record.id,
                        FailedMigration {
                            task: task.clone(),
                            error: failure.clone(),
                        },
                    )
                });
                // Blocked now without a commit: the graph and the host's wake must hear it.
                let weak = self.weak.clone();
                spawn_on_core(async move {
                    if let Some(this) = weak.upgrade() {
                        this.notify_blocked();
                    }
                });
                self.schedule_wake();
                let extension = installer_of(snapshot.as_ref(), Some(&task));
                (self.report)(
                    failure,
                    ReportInfo::MigrationFailed {
                        task: report_task_of_record(record),
                        extension,
                    },
                    None,
                );
                Resolution::Blocked {
                    reason: BlockedReason::MigrationFailed,
                }
            }
        }
    }

    /// Sizes of the ownership indexes, for tests that bound the scheduler's memory.
    pub fn index_sizes(&self) -> IndexSizes {
        self.with_state(|state| IndexSizes {
            live: state.live.len(),
            settled: state.settled.len(),
            edges: state.edges.len(),
            below: state.below.values().map(JsSet::len).sum(),
            roots: state.roots.len(),
            unloaded: state.unloaded.len(),
            drop_queue: state.drop_queue.len(),
            pins: state.pins.len(),
        })
    }

    /// The live task records in the scheduler's memory (`#live`), for tests that check it mirrors committed state.
    #[cfg(feature = "test-hooks")]
    pub fn live_records(&self) -> Vec<TaskRecord> {
        self.with_state(|state| {
            state
                .live
                .values()
                .map(|record| (**record).clone())
                .collect()
        })
    }

    /// The child entries the walks down visited so far, for tests: a measure of how far ownership queries reach, which
    /// upstream's tests take by counting `Set` iterations.
    #[cfg(feature = "test-hooks")]
    pub fn walked_entries(&self) -> usize {
        self.with_state(|state| state.walked.get())
    }

    /// Steps of the index upkeep this scheduler's Session did so far, for tests: candidates its reservation passes
    /// visited and slots its indexes emptied, moved or skipped. Reserving a chain of n tasks takes O(n) of them.
    #[cfg(feature = "test-hooks")]
    pub fn index_work(&self) -> usize {
        self.session.core().call_sync(crate::types::index_work)
    }

    /// The kept contexts' idle state, for tests (a diagnostic, computed on demand): how many are kept and how many
    /// are idle, how many disagree with a full recompute (an idle period without `inactive()`, or `inactive()`
    /// without one; an expiry order that differs from the idle periods, or is not sorted), and how many idle checks
    /// covered every scope.
    pub fn idle_state(&self) -> IdleState {
        self.with_state(|state| {
            let mut mismatches = 0;
            let mut idle = 0;
            for (conversation_id, kept) in &state.contexts {
                if kept.idle_since.is_some() {
                    idle += 1;
                }
                if kept.idle_since.is_some() != state.inactive(*conversation_id) {
                    mismatches += 1;
                }
                if state.idle_order.get(conversation_id).copied() != kept.idle_since {
                    mismatches += 1;
                }
            }
            let mut previous = f64::NEG_INFINITY;
            for (conversation_id, idle_since) in &state.idle_order {
                if *idle_since < previous
                    || state
                        .contexts
                        .get(conversation_id)
                        .and_then(|kept| kept.idle_since)
                        != Some(*idle_since)
                {
                    mismatches += 1;
                }
                previous = *idle_since;
            }
            IdleState {
                contexts: state.contexts.len(),
                context_bytes: state.context_bytes,
                idle_contexts: idle,
                idle_mismatches: mismatches,
                full_idle_checks: state.full_idle_checks,
            }
        })
    }

    /// Scheduling state and every live task with its derived state, read on the Session line. Runs no task code: a
    /// pending migration shows as `ready` with `migrates`, and only a migration the scheduler already tried, or one
    /// that cannot exist, shows as failed.
    pub async fn inspect(
        &self,
        snapshot: Arc<dyn RegistrySnapshot>,
    ) -> Result<SchedulerInspection, AbortReason> {
        self.published().await?;
        self.load_scopes(false).await?;
        let records: Vec<Arc<AnyTaskRecord>> =
            self.with_state(|state| state.live.values().cloned().collect());
        let mut tasks = Vec::new();
        for record in records {
            let task = snapshot.task(&record.kind);
            // The clock is read per record that is not running, completing or waiting, as upstream's
            // `#inspectTask()` reads it, and outside the state lock.
            let settled = self.with_state(|state| state.inspect_settled(&record));
            let state = match settled {
                Some(state) => state,
                None => {
                    let now = (self.now)();
                    self.with_state(|state| state.inspect_task(&record, task, now))
                }
            };
            tasks.push(TaskInspection {
                record: (*record).clone(),
                state,
            });
        }
        let scheduling = self.with_state(|state| {
            if state.closing {
                Scheduling::Closing
            } else if state.enabled {
                Scheduling::Running
            } else {
                Scheduling::Paused
            }
        });
        Ok(SchedulerInspection { scheduling, tasks })
    }

    fn create_invocation(
        &self,
        state: &mut State,
        record: &Arc<AnyTaskRecord>,
        mode: InvocationMode,
        extension: Option<String>,
    ) -> Arc<Invocation> {
        let controller = AbortController::new();
        // Upstream's `providerSessionsByRuntime` and `closeSignals`, kept with the runtime's signal.
        controller
            .signal()
            .attach(ProviderSessions(self.provider_session_ids.clone()));
        controller
            .signal()
            .attach(CloseSignal(self.closed.signal().clone()));
        let (finish, done) = oneshot::channel::<()>();
        let done = done.map(|_| ()).boxed().shared();
        let context = with_abort_signal(controller.signal(), &self.context);
        let invocation = Arc::new(Invocation {
            task_id: record.id,
            kind: record.kind.clone(),
            extension,
            conversation_id: record.conversation_id,
            mode,
            controller,
            state: Mutex::new(InvocationState {
                links: if record.started_at.is_none() {
                    record.links.clone()
                } else {
                    None
                },
                context,
                record: Some(record.clone()),
                fault: None,
                watches: Vec::new(),
                timers: IndexMap::new(),
                next_timer: 0,
                ended: false,
            }),
            done,
            finish: Mutex::new(Some(finish)),
        });
        state.invocations.insert(record.id, invocation.clone());
        invocation
    }

    fn start(&self, reservation: Reservation) {
        let this = self.arc();
        let invocation = reservation.invocation.clone();
        let keep_alive = self.session.keep_alive();
        // Upstream's `void (async () => ...)()` runs the invocation at the call up to its first wait, so its first
        // step's commit takes its place on the line before the drain loop's next reservation pass.
        drop(start_on_core(async move {
            let _keep_alive = keep_alive;
            // Upstream's `try` around the invocation reports a throw as `task_error`; Rust's throws are `Err`. The
            // `catch_unwind` stays for a panic: without it the spawned task would die before `end`, `finish` and
            // `kick`, leaving the invocation registered, its waiters pending and the line never draining again.
            let ran = AssertUnwindSafe(async {
                match invocation.mode {
                    InvocationMode::Run => this.run(reservation).returned().await,
                    InvocationMode::Abort => this.run_abort(reservation).returned().await,
                }
            })
            .catch_unwind()
            .await;
            let failure = match ran {
                Ok(Ok(())) => None,
                Ok(Err(failure)) => Some(failure),
                Err(panic) => Some(panic_reason(panic)),
            };
            if let Some(failure) = failure {
                (this.report)(
                    failure,
                    ReportInfo::TaskError {
                        task: invocation.report_task(),
                        extension: invocation.extension.clone(),
                    },
                    Some(invocation.context()),
                );
            }
            this.end(&invocation);
            {
                let mut state = invocation.state.lock();
                state.record = None;
                state.links = None;
                state.fault = None;
            }
            invocation.finish();
            this.kick();
        }));
    }

    /// Run phase handlers, each preceded by a step that decides on the line whether the invocation continues.
    async fn run(&self, reservation: Reservation) -> Result<(), AbortReason> {
        let Reservation {
            invocation,
            task,
            snapshot,
            publication,
        } = reservation;
        let run = Arc::new(Mutex::new(RunState {
            task,
            snapshot,
            publication,
            reported: None,
        }));
        let phase = Arc::new(Phase {
            snapshot: {
                let run = run.clone();
                Arc::new(move || run.lock().snapshot.clone())
            },
            task: {
                let run = run.clone();
                Arc::new(move || run.lock().task.clone())
            },
            agent: Mutex::new(None),
        });
        let runtime = Arc::new(InvocationRuntime {
            scheduler: self.arc(),
            invocation: invocation.clone(),
            phase: phase.clone(),
        });
        let progress: Progress = {
            let this = self.weak.clone();
            let run = run.clone();
            let invocation = invocation.clone();
            Arc::new(move |tx, current| match this.upgrade() {
                Some(this) => this.progress(tx, current, &run, &invocation),
                None => Ok(true),
            })
        };
        // `#step()`, `#phase()`'s span and the handlers are async upstream: each `await` of one resumes a microtask after
        // it settles.
        let mut current = self
            .step(
                &invocation,
                Box::new(|state, task| state.rules(task, None)),
                Some(progress.clone()),
            )
            .returned()
            .await;
        while let Some(task) = current {
            if self.closing() {
                break;
            }
            let runtime = runtime.clone();
            let progress = progress.clone();
            let phase = phase.clone();
            let run = run.clone();
            let invocation_ = invocation.clone();
            current = self
                .phase(&invocation, &task.clone(), async move {
                    let checkpoint = checkpoint_of(&task.state).clone();
                    // Each phase handler resolves its agent afresh, at first use.
                    *phase.agent.lock() = None;
                    let definition = run.lock().task.clone();
                    let name = phase_name(&checkpoint);
                    // A handler's throw is its `Err`, which upstream's `try` around the handler takes. A panic in the
                    // app's handler is caught too and counted as a throw: escaping, it would end the invocation
                    // without a fault record, so the task would stay `running` and be reserved and panic again.
                    // Upstream's handlers are async functions: `await handler(...)` resumes a microtask after one
                    // returns.
                    let ran = AssertUnwindSafe(definition.definition.run_phase(
                        &name,
                        (*task).clone(),
                        runtime,
                        invocation_.context(),
                    ))
                    .catch_unwind()
                    .returned()
                    .await;
                    let previous = PhaseResult {
                        checkpoint,
                        failure: match ran {
                            Ok(Ok(())) => None,
                            Ok(Err(failure)) => Some(failure),
                            Err(panic) => Some(panic_reason(panic)),
                        },
                    };
                    // `return this.#step(...)` from the async arrow: its promise adopts the step's.
                    self.step(
                        &invocation_,
                        Box::new(move |state, next| state.rules(next, Some(&previous))),
                        Some(progress),
                    )
                    .returned()
                    .await
                })
                .returned()
                .await?;
        }
        // A gate's sleep committed under a snapshot the registry has since replaced: the phase could not take a fresh
        // one, so it is woken as a publication would have woken it.
        let publication = run.lock().publication;
        let record = self.with_state(|state| {
            state
                .live
                .get(&invocation.task_id)
                .cloned()
                .filter(|_| state.publications != publication)
        });
        if let Some(record) = record {
            self.wake_gate(&record);
            self.kick();
        }
        Ok(())
    }

    /// A phase owns its decision commit, not the next handler, a durable wait, or recovery.
    async fn phase<T: Send>(
        &self,
        invocation: &Arc<Invocation>,
        task: &Arc<AnyTaskRecord>,
        run: impl Future<Output = T> + Send,
    ) -> Result<T, AbortReason> {
        let parent: Arc<dyn TelemetryContext> = match &task.trace {
            Some(trace) => match self.telemetry.propagation() {
                Some(propagation) => propagation.extract(Some(trace)),
                None => self.telemetry.clone(),
            },
            None => self.telemetry.clone(),
        };
        let checkpoint = checkpoint_of(&task.state).clone();
        let phase = phase_name(&checkpoint);
        let attempt = checkpoint.get("attempt").and_then(JsonValue::as_f64);
        let resumed = self.with_state(|state| state.resumed.shift_remove(&task.id));
        let mut attributes = SpanAttributes::from([
            (
                "task.id".to_owned(),
                AttributeValue::Number(task.id.0 as f64),
            ),
            (
                "task.name".to_owned(),
                AttributeValue::from(task.kind.as_str()),
            ),
            ("phase".to_owned(), AttributeValue::from(phase.as_str())),
            (
                "kind".to_owned(),
                AttributeValue::from(match invocation.mode {
                    InvocationMode::Run => "run",
                    InvocationMode::Abort => "abort",
                }),
            ),
            ("resumed".to_owned(), AttributeValue::Boolean(resumed)),
        ]);
        if let Some(attempt) = attempt {
            attributes.insert("attempt".to_owned(), AttributeValue::Number(attempt));
        }
        let starter = create_typed_span_starter(parent, &[&DURABLE_TELEMETRY_SCHEMA]);
        let result: Result<T, PhaseThrow> = starter
            .start_span("pi.durable.phase", attributes, |span, _child| async move {
                if let Some(propagation) = span.propagation() {
                    let links = invocation.state.lock().links.clone();
                    for carrier in links.into_iter().flatten() {
                        span.add_link(&SpanLink::new(propagation.extract(Some(&carrier))));
                    }
                }
                let previous = invocation.context();
                invocation.state.lock().context = with_telemetry(span.clone(), &previous);
                let started = std::time::Instant::now();
                // `return await run()`.
                let value = run.returned().await;
                let (terminal, status) = {
                    let mut state = invocation.state.lock();
                    state.context = previous;
                    let record_state = state
                        .record
                        .as_ref()
                        .map_or_else(|| task.state.clone(), |record| record.state.clone());
                    let terminal = state.fault.clone().or(match &record_state {
                        TaskState::Terminal { outcome } | TaskState::Completing { outcome } => {
                            Some(outcome.clone())
                        }
                        _ => None,
                    });
                    (terminal, (record_state, state.ended))
                };
                let (record_state, ended) = status;
                let outcome = match &terminal {
                    Some(TaskOutcome::Completed { .. }) => "done".to_owned(),
                    Some(TaskOutcome::Aborted { .. }) => "aborted".to_owned(),
                    Some(_) => "faulted".to_owned(),
                    None => match &record_state {
                        TaskState::Waiting { .. } => "waiting".to_owned(),
                        TaskState::Sleeping { .. } => "sleeping".to_owned(),
                        _ if ended || self.closing() => "aborted".to_owned(),
                        state => format!("next={}", phase_name(checkpoint_of(state))),
                    },
                };
                span.set_attributes(&SpanAttributes::from([(
                    "outcome".to_owned(),
                    AttributeValue::from(outcome.as_str()),
                )]));
                match &terminal {
                    Some(
                        terminal @ (TaskOutcome::Faulted { .. }
                        | TaskOutcome::Failed { .. }
                        | TaskOutcome::Orphaned { .. }),
                    ) => {
                        let message = match terminal {
                            TaskOutcome::Orphaned { reason } => reason.clone(),
                            TaskOutcome::Faulted { error } | TaskOutcome::Failed { error, .. } => {
                                error.message.clone()
                            }
                            _ => String::new(),
                        };
                        span.set_status(&SpanStatus::Error {
                            error: Some(SpanError {
                                name: format!("task_{}", terminal.status()),
                                message: owned_slice(&message, 0, Some(500)),
                            }),
                        });
                    }
                    _ if outcome == "aborted" => span.set_status(&SpanStatus::Ok),
                    _ => {}
                }
                let elapsed = started.elapsed().as_secs_f64() * 1000.0;
                let attributes = SpanAttributes::from([
                    ("task".to_owned(), AttributeValue::from(task.kind.as_str())),
                    ("phase".to_owned(), AttributeValue::from(phase.as_str())),
                    ("outcome".to_owned(), AttributeValue::from(outcome.as_str())),
                ]);
                // The metric's throw leaves the `finally`: it replaces the phase's value, settles the span as an
                // error unless a status was set, and fails the invocation.
                let span_context: &dyn TelemetryContext = &*span;
                self.duration_metric
                    .record(elapsed, Some(&attributes), Some(span_context))
                    .map_err(PhaseThrow)?;
                Ok(value)
            })
            .await;
        // The starter's promise settles a microtask after the span's callback: upstream's no-op `startSpan` is an
        // async function that returns the callback's promise, which it adopts.
        microtask().await;
        result.map_err(|PhaseThrow(error)| error)
    }

    /// Rule 5, progress: refresh the snapshot; hand over to a replacement definition that can take the task, writing
    /// it back as `pending`, or keep running under the old one, reported once per resolved definition. Returns whether
    /// the invocation continues.
    fn progress(
        &self,
        tx: &Transaction,
        current: &Arc<AnyTaskRecord>,
        run: &Mutex<RunState>,
        invocation: &Arc<Invocation>,
    ) -> Result<bool, AbortReason> {
        let publication = self.with_state(|state| state.publications);
        let snapshot = self.registry.snapshot();
        let next = snapshot.task(&current.kind);
        let report = {
            let mut run = run.lock();
            run.publication = publication;
            run.snapshot = snapshot;
            if next.as_ref().is_some_and(|next| next.same(&run.task)) {
                return Ok(true);
            }
            if let Some(next) = &next
                && can_reserve(next, current)
            {
                tx.set_task(pending_again(current))?;
                return Ok(false);
            }
            let reported = match &run.reported {
                None => false,
                Some(reported) => match (reported, &next) {
                    (None, None) => true,
                    (Some(reported), Some(next)) => reported.same(next),
                    _ => false,
                },
            };
            if reported {
                None
            } else {
                run.reported = Some(next.clone());
                Some(outdated_reason(next.as_ref(), current))
            }
        };
        if let Some(reason) = report {
            (self.report)(
                error(format!(
                    "Task {} keeps running under its old {} definition",
                    current.id, current.kind
                )),
                ReportInfo::TaskOutdated {
                    task: report_task_of_record(current),
                    extension: invocation.extension.clone(),
                    reason: match reason {
                        BlockedReason::MissingTask => TaskOutdatedReason::MissingTask,
                        BlockedReason::TaskTooOld => TaskOutdatedReason::TaskTooOld,
                        BlockedReason::MigrationFailed => TaskOutdatedReason::MigrationFailed,
                    },
                },
                Some(invocation.context()),
            );
        }
        Ok(true)
    }

    /// Run the abort handler once; rules 1, 2, and 4 apply, and returning without an outcome faults.
    async fn run_abort(&self, reservation: Reservation) -> Result<(), AbortReason> {
        let invocation = reservation.invocation.clone();
        let current = self.with_state(|state| state.live.get(&invocation.task_id).cloned());
        let Some(current) = current else {
            return Ok(());
        };
        if self.closing() {
            return Ok(());
        }
        let task = current.clone();
        self.phase(&invocation, &current, async {
            let snapshot = reservation.snapshot.clone();
            let definition = reservation.task.clone();
            let phase = Arc::new(Phase {
                snapshot: Arc::new(move || snapshot.clone()),
                task: {
                    let definition = definition.clone();
                    Arc::new(move || definition.clone())
                },
                agent: Mutex::new(None),
            });
            let runtime = Arc::new(InvocationRuntime {
                scheduler: self.arc(),
                invocation: invocation.clone(),
                phase,
            });
            // As for a phase handler: a panic in the app's abort handler counts as its throw, so the task still
            // reaches a terminal record instead of staying `running` to be reserved and panic again.
            let ran = AssertUnwindSafe(definition.definition.run_abort(
                (*task).clone(),
                runtime,
                invocation.context(),
            ))
            .catch_unwind()
            .returned()
            .await;
            let failure = match ran {
                Ok(Ok(())) => None,
                Ok(Err(failure)) => Some(failure),
                Err(panic) => Some(panic_reason(panic)),
            };
            let message = format!(
                "Abort handler of task {} returned without a terminal outcome",
                invocation.task_id
            );
            self.step(
                &invocation,
                Box::new(move |_, _| StepPlan::Fault {
                    error: failure.clone().unwrap_or_else(|| error(message.clone())),
                }),
                None,
            )
            .returned()
            .await;
        })
        .returned()
        .await
    }

    /// One decision on the Session line, before a phase: a decision region (`region()`) that reads the task's record.
    /// A task that is no longer running (rule 1: terminal, `completing`, `waiting`, or `sleeping`) or a closing
    /// Harness (rule 2) ends the invocation without a write; otherwise `plan` decides, and a decision that stands is
    /// applied: the invocation continues, with `progress` for rule 5, or ends, with a fault written. Ending happens
    /// inside the callback, before a fault's Harness cleanup. A rejected step, such as admission after close, also
    /// ends the invocation. Its outcome goes to the invocation only, so it is a scheduler commit
    /// (`commit_internal()`).
    async fn step(
        &self,
        invocation: &Arc<Invocation>,
        mut plan: PlanStep,
        progress: Option<Progress>,
    ) -> Option<Arc<AnyTaskRecord>> {
        let fault: Arc<Mutex<Option<AbortReason>>> = Arc::default();
        let fault_ = fault.clone();
        let this = self.arc();
        let invocation_ = invocation.clone();
        let continued = self
            .session
            .commit_internal(
                change(move |tx| {
                    async move {
                        let id = invocation_.task_id;
                        let (current, step) = this
                            .region(
                                |state| match state.live_record(id) {
                                    Some(found)
                                        if matches!(found.state, TaskState::Running { .. })
                                            && !state.closing =>
                                    {
                                        let step = plan(state, &found);
                                        (Some(found), step)
                                    }
                                    _ => (None, StepPlan::End),
                                },
                                false,
                            )
                            .await?;
                        match &step {
                            StepPlan::Continue => return Ok(current),
                            StepPlan::Progress => {
                                let progress = progress.as_ref().expect("a run step has progress");
                                let current = current.as_ref().expect("progress has a record");
                                if progress(tx, current)? {
                                    return Ok(Some(current.clone()));
                                }
                            }
                            _ => {}
                        }
                        this.end(&invocation_);
                        if matches!(step, StepPlan::Cascade) {
                            this.with_state(|state| {
                                state.cascade_pending = true;
                                state.schedule_reconcile();
                            });
                        }
                        if let StepPlan::Fault { error } = step {
                            let outcome = TaskOutcome::Faulted {
                                error: TaskOutcomeError {
                                    message: error_message(&error),
                                    detail: None,
                                },
                            };
                            *fault_.lock() = Some(error);
                            invocation_.state.lock().fault = Some(outcome.clone());
                            let current = current.expect("a fault has a record");
                            this.terminate(tx, &current, outcome).await?;
                        }
                        Ok(None)
                    }
                    .boxed()
                }),
                &without_abort_signal(&invocation.context()),
            )
            .await;
        match continued {
            Ok(continued) => {
                // Reported once the fault is durable: a host may count it, for example toward a breaker.
                if let Some(fault) = fault.lock().take() {
                    (self.report)(
                        fault,
                        ReportInfo::TaskFaulted {
                            task: invocation.report_task(),
                            extension: invocation.extension.clone(),
                            reason: TaskFaultedReason::Threw,
                        },
                        Some(invocation.context()),
                    );
                }
                continued
            }
            Err(failure) => {
                // The step writes the scheduler's own decision, a fault or a terminal record; a throw there would
                // otherwise leave the task running, to be reserved and run again.
                self.end(invocation);
                self.fail_session(failure, Some(&invocation.context()));
                None
            }
        }
    }

    /// Write an outcome the scheduler decided. While the task's ordinary owned work is live it holds as `completing`
    /// and its Harness cleanup waits for the final commit (spec §5.5, rule 4); otherwise it is terminal with its
    /// cleanup.
    async fn terminate(
        &self,
        tx: &Transaction,
        record: &Arc<AnyTaskRecord>,
        outcome: SchedulerOutcome,
    ) -> Result<(), AbortReason> {
        self.load_scopes(false).await?;
        let id = record.id;
        if self
            .region(
                |state| state.has_owned_live(id, Some(&overlay_of(tx)), None),
                true,
            )
            .await?
        {
            tx.set_task(with_state(record, TaskState::Completing { outcome }))?;
            return Ok(());
        }
        tx.set_task(with_state(
            record,
            TaskState::Terminal {
                outcome: outcome.clone(),
            },
        ))?;
        (self.settle_outcome)(tx, record, outcome).await
    }

    /// Replace a running task's state with what it committed. A terminal state holds as `completing` while ordinary
    /// owned work is live, judged on the commit's candidates, so work the same commit creates below the task counts.
    /// A wait is validated first.
    ///
    /// Rust-only: `too_deep` is the `too_deep_to_copy()` mark of the change that returned `next`, which fails the
    /// commit where upstream's `tx.setTask` copies the state.
    async fn commit_state(
        &self,
        tx: &Transaction,
        invocation: &Invocation,
        current: &Arc<AnyTaskRecord>,
        next: NextTaskState,
        too_deep: Option<pi_js::StackOverflow>,
    ) -> Result<(), AbortReason> {
        let copied = || too_deep.map_or(Ok(()), |overflow| Err(AbortReason::error(overflow)));
        match &next {
            NextTaskState::Waiting { on, policy, .. } => {
                self.validate_wait(tx, invocation, current, on, *policy)
                    .await?;
            }
            NextTaskState::Sleeping { .. } => validate_sleep(invocation, current, &next)?,
            NextTaskState::Terminal { outcome } => {
                let overlay = overlay_of(tx);
                self.load_scopes(false).await?;
                for record in overlay.tasks.values() {
                    self.load_chain(parent_of(&node_of(record)), Some(&overlay))
                        .await?;
                }
                let id = current.id;
                if self
                    .region(
                        |state| state.has_owned_live(id, Some(&overlay_of(tx)), None),
                        true,
                    )
                    .await?
                {
                    copied()?;
                    tx.set_task(with_state(
                        &progressed(current),
                        TaskState::Completing {
                            outcome: outcome.clone(),
                        },
                    ))?;
                    return Ok(());
                }
            }
            NextTaskState::Running { .. } => {}
        }
        // A state the task committed that differs from its current one is progress: its restart count starts over.
        // The same checkpoint committed again, for example as intent before an effect, is not, and keeps the wake.
        let mut was = serde_json::to_value(&current.state).map_err(AbortReason::error)?;
        if let Some(was) = was.as_object_mut() {
            was.remove("wake");
        }
        let same = json_equal(
            &was,
            &serde_json::to_value(&next).map_err(AbortReason::error)?,
        );
        copied()?;
        if same {
            tx.set_task((**current).clone())?;
        } else {
            tx.set_task(with_state(&progressed(current), next_state(next)))?;
        }
        Ok(())
    }

    /// A wait names existing tasks, and `failFast` only tasks the waiter owns. It may not close a cycle in the
    /// wait-for graph, whose edges run from each task to what it waits on and to its live ordinary owned work (spec
    /// §5.5); waiting on itself or on an owner holding it are the shortest such cycles. An abort handler cannot wait.
    ///
    /// Invariant: the wait-for graph is acyclic. Only a wait adds an edge between existing tasks, as a new task has
    /// only incoming edges, so checking each wait maintains it.
    async fn validate_wait(
        &self,
        tx: &Transaction,
        invocation: &Invocation,
        current: &Arc<AnyTaskRecord>,
        on: &[TaskId],
        policy: JoinPolicy,
    ) -> Result<(), AbortReason> {
        if invocation.mode == InvocationMode::Abort {
            return Err(error(format!(
                "Abort handler of task {} cannot wait",
                current.id
            )));
        }
        // Owned work is found by walks down, which need the chains of every live task loaded.
        self.load_scopes(false).await?;
        // Tasks in `on` that are not live, read from Storage: terminal, or missing.
        let mut ended: HashMap<TaskId, Option<Arc<AnyTaskRecord>>> = HashMap::new();
        loop {
            let checked = self
                .region(
                    |state| state.check_wait(current, on, policy, &overlay_of(tx), &ended),
                    true,
                )
                .await?;
            match checked {
                None => return Ok(()),
                Some(CheckedWait::Missing(missing)) => {
                    let storage = self.session.line_storage();
                    for id in missing {
                        let record = storage.task(id, &self.context).await?;
                        ended.insert(id, record.map(Arc::new));
                    }
                }
                Some(CheckedWait::Refused(refused)) => return Err(refused),
            }
        }
    }

    /// End an invocation: its runtime operations reject from now on, its signal aborts, its watches stop, and its task
    /// is free.
    fn end(&self, invocation: &Arc<Invocation>) {
        let (watches, timers) = {
            let mut state = invocation.state.lock();
            if state.ended {
                return;
            }
            state.ended = true;
            (
                std::mem::take(&mut state.watches),
                std::mem::take(&mut state.timers),
            )
        };
        self.with_state(|state| {
            if state
                .invocations
                .get(&invocation.task_id)
                .is_some_and(|current| Arc::ptr_eq(current, invocation))
            {
                state.invocations.shift_remove(&invocation.task_id);
                if state.live.contains_key(&invocation.task_id) {
                    state.runnable.insert(invocation.task_id);
                }
            }
        });
        for watch in watches {
            drop(watch.stop());
        }
        for (_, disarm) in timers {
            disarm();
        }
        // Pending waits bound to the invocation, such as a tool's waitForTask(), reject with it.
        invocation.controller.abort(Some(ended_error(invocation)));
    }

    /// On the line: wait until every commit admitted before is published, for a decision that reads what cannot be
    /// keyed, every live task (open, inspection) or every task a conversation abort reaches.
    async fn published(&self) -> Result<(), AbortReason> {
        match self.session.touch(ALL_KEYS) {
            Some(gate) => gate.await,
            None => Ok(()),
        }
    }

    /// Commit after rereading the task on the line and gating the invocation. Registered on the line at the call.
    fn gated<T: Send + 'static>(
        &self,
        invocation: &Arc<Invocation>,
        change_: GatedChange<T>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<T, AbortReason>> {
        if invocation.ended() {
            return futures::future::ready(Err(ended_error(invocation))).boxed();
        }
        let this = self.arc();
        let invocation_ = invocation.clone();
        self.session.commit_with(
            change(move |tx| {
                async move {
                    if invocation_.ended() {
                        return Err(ended_error(&invocation_));
                    }
                    if this.closing() {
                        return Err(closed_error(this.session.failure().as_ref()));
                    }
                    let id = invocation_.task_id;
                    let mode = invocation_.mode;
                    let current = this
                        .region(
                            |state| {
                                let Some(found) = state.live_record(id) else {
                                    return Err(error(format!("Task {id} is terminal")));
                                };
                                if !matches!(found.state, TaskState::Running { .. }) {
                                    return Err(error(format!(
                                        "Task {id} is {}",
                                        found.state.status().as_str()
                                    )));
                                }
                                if mode == InvocationMode::Run && found.abort_requested {
                                    return Err(error(format!(
                                        "Task {id} has a durable abort mark"
                                    )));
                                }
                                Ok(found)
                            },
                            false,
                        )
                        .await??;
                    // The step that ends it may have run while the region waited.
                    if invocation_.ended() {
                        return Err(ended_error(&invocation_));
                    }
                    change_(tx, current).await
                }
                .boxed()
            }),
            context,
            Some(TransactionScope {
                conversation_id: Some(invocation.conversation_id),
                task_id: Some(invocation.task_id),
            }),
            options,
        )
    }
}

/// `#progress()` bound to one run invocation.
type Progress =
    Arc<dyn Fn(&Transaction, &Arc<AnyTaskRecord>) -> Result<bool, AbortReason> + Send + Sync>;

/// The change of a gated commit: what it does with the transaction and the task's current record.
type GatedChange<T> = Box<
    dyn for<'t> FnOnce(&'t Transaction, Arc<AnyTaskRecord>) -> BoxFuture<'t, Result<T, AbortReason>>
        + Send,
>;

/// What a run invocation's phases share: the definition and snapshot of the current phase, and the outdated
/// definition already reported.
struct RunState {
    task: AnyTask,
    snapshot: Arc<dyn RegistrySnapshot>,
    publication: u64,
    reported: ReportedTask,
}

/// `#checkWait()`'s answer when the wait cannot be stored yet.
enum CheckedWait {
    Missing(Vec<TaskId>),
    Refused(AbortReason),
}

/// The Harness's close signal, attached to each runtime's signal (`closeSignals`).
#[derive(Clone)]
struct CloseSignal(AbortSignal);

impl Invocation {
    fn ended(&self) -> bool {
        self.state.lock().ended
    }

    fn context(&self) -> Context {
        self.state.lock().context.clone()
    }

    fn finish(&self) {
        if let Some(finish) = self.finish.lock().take() {
            let _ = finish.send(());
        }
    }

    fn report_task(&self) -> ReportTask {
        ReportTask {
            id: self.task_id,
            kind: self.kind.clone(),
            conversation_id: self.conversation_id,
        }
    }
}

impl State {
    /// A sleeping record that cannot wake yet (`asleep()`), unless a gate wake runs it before its time.
    fn asleep(&self, record: &AnyTaskRecord, now: f64) -> bool {
        asleep(record, now) && !self.gate_wakes.contains(&record.id)
    }

    /// A reservation pass's decision region: the candidates it drops (gone, holding, waiting, asleep, or with an
    /// invocation), whether one waits for a cascade, and the runnable records to resolve. Iterating the candidates is
    /// not keyed: a pass that misses a task a pending commit makes runnable only delays it, as does skipping one with
    /// an invocation without reading its record, or a waiter's check whether what it waits on is still live.
    fn plan_reservation(&self, candidates: &JsSet<TaskId>, now: f64) -> ReservationPlan {
        let mut dropped = Vec::new();
        let mut ready = Vec::new();
        let mut cascade = false;
        for id in candidates {
            count_work(1);
            if self.invocations.contains_key(id) {
                dropped.push(*id);
                continue;
            }
            // It returns once what it waits for ends, its record changes, or the work below it ends; a sleep at the
            // first pass after its time comes, which the timer, `resume()`, or any change starts.
            let Some(record) = self.live_record(*id) else {
                dropped.push(*id);
                continue;
            };
            if matches!(record.state, TaskState::Completing { .. })
                || !self.waiting_on(&record, true).is_empty()
                || self.asleep(&record, now)
            {
                dropped.push(*id);
                continue;
            }
            if !record.abort_requested
                && !record.background
                && self.below_cancelled(parent_of(&node_of(&record)))
            {
                cascade = true;
                continue;
            }
            let woke = self.woke(&record, now);
            ready.push((record, woke));
        }
        ReservationPlan {
            dropped,
            cascade,
            ready,
        }
    }

    /// How a run-mode reservation ends a record's wait or sleep (spec suspendable §2.4): a wait's wake names the
    /// terminal tasks of its `on` (all of them unless `any`), read as task records; a sleep's, the key that woke it,
    /// consumed, or its deadline, with the keys that hold nothing expired. None for an abort, or for a record that
    /// neither waits nor sleeps.
    fn woke(&self, record: &AnyTaskRecord, now: f64) -> Option<Woke> {
        if record.abort_requested {
            return None;
        }
        match &record.state {
            TaskState::Waiting { on, policy, .. } => {
                let ended = if *policy == JoinPolicy::Any {
                    on.iter()
                        .copied()
                        .filter(|id| self.live_record(*id).is_none())
                        .collect()
                } else {
                    on.clone()
                };
                Some(Woke {
                    wake: WakeReason::Tasks { ended },
                    memos: Memos::new(),
                })
            }
            // Not asleep: due, or woken at its gates, which needs no wake unless its deadline passed.
            TaskState::Sleeping { .. } => sleep_wake(&record.state, record.memos.as_ref(), now)
                .map(|woke| Woke {
                    wake: woke.wake,
                    memos: woke.memos,
                }),
            _ => None,
        }
    }

    /// Live tasks a task waits for before its next invocation: its live ordinary owned work when abort-marked, since
    /// abort runs bottom-up, otherwise the live part of the `on` of a wait; none for an `any` wait one of whose tasks
    /// ended.
    fn waiting_on(&self, record: &AnyTaskRecord, first: bool) -> Vec<TaskId> {
        if record.abort_requested {
            return self.owned_live(record.id, None, first, None);
        }
        let TaskState::Waiting { on, policy, .. } = &record.state else {
            return Vec::new();
        };
        if *policy == JoinPolicy::Any && !on.iter().all(|id| self.live.contains_key(id)) {
            return Vec::new();
        }
        if !first {
            return on
                .iter()
                .copied()
                .filter(|id| self.live.contains_key(id))
                .collect();
        }
        on.iter()
            .copied()
            .find(|id| self.live.contains_key(id))
            .into_iter()
            .collect()
    }

    /// `#fit()`.
    fn fit(&self, id: TaskId, version: u32, task: Option<AnyTask>) -> Fit {
        let Some(task) = task else {
            return Fit::Blocked {
                reason: BlockedReason::MissingTask,
                error: None,
            };
        };
        let defined = task.definition.version();
        if defined == version {
            return Fit::Fits {
                task,
                migrates: false,
            };
        }
        if defined < version {
            return Fit::Blocked {
                reason: BlockedReason::TaskTooOld,
                error: None,
            };
        }
        if let Some(failed) = self.failed_migrations.get(&id)
            && failed.task.same(&task)
        {
            return Fit::Blocked {
                reason: BlockedReason::MigrationFailed,
                error: Some(failed.error.clone()),
            };
        }
        Fit::Fits {
            task,
            migrates: true,
        }
    }

    /// The state of a record that is running, completing or waiting, which `inspect_task()` decides without the
    /// clock.
    fn inspect_settled(&self, record: &AnyTaskRecord) -> Option<TaskInspectionState> {
        if self.invocations.contains_key(&record.id) {
            return Some(TaskInspectionState::Running);
        }
        if matches!(record.state, TaskState::Completing { .. }) {
            return Some(TaskInspectionState::Completing);
        }
        let on = self.waiting_on(record, false);
        if !on.is_empty() {
            return Some(TaskInspectionState::Waiting { on });
        }
        None
    }

    fn inspect_task(
        &self,
        record: &AnyTaskRecord,
        task: Option<AnyTask>,
        now: f64,
    ) -> TaskInspectionState {
        if let Some(state) = self.inspect_settled(record) {
            return state;
        }
        if self.asleep(record, now) {
            let until = match &record.state {
                TaskState::Sleeping { until, .. } => *until,
                _ => None,
            };
            return TaskInspectionState::Sleeping { until };
        }
        match self.fit(record.id, record.version, task) {
            Fit::Blocked { reason, error } => TaskInspectionState::Blocked { reason, error },
            Fit::Fits { task, migrates } => {
                if migrates && !task.definition.has_migrate() {
                    return TaskInspectionState::Blocked {
                        reason: BlockedReason::MigrationFailed,
                        error: Some(missing_migration(record, task.definition.version())),
                    };
                }
                TaskInspectionState::Pending { migrates }
            }
        }
    }

    /// Precedence rules for a run invocation, a decision region of its step. Rules 1 (terminal, `completing`,
    /// `waiting`, or `sleeping`) and 2 (closing) are applied by `step`. Progress (rule 5) is decided by `progress()`
    /// once the decision stands, as it takes a registry snapshot.
    fn rules(&self, current: &AnyTaskRecord, previous: Option<&PhaseResult>) -> StepPlan {
        // 3. abort mark: end; a fresh abort invocation starts once the task's ordinary owned work is gone.
        if current.abort_requested {
            return StepPlan::End;
        }
        // An owner's cancellation intent ends it too, before its cascade marks it; reservation then holds it back.
        if !current.background && self.below_cancelled(parent_of(&node_of(current))) {
            return StepPlan::Cascade;
        }
        let Some(previous) = previous else {
            return StepPlan::Continue;
        };
        // 4. uncaught error.
        if let Some(failure) = &previous.failure {
            return StepPlan::Fault {
                error: failure.clone(),
            };
        }
        // 6. no durable progress.
        if json_equal(checkpoint_of(&current.state), &previous.checkpoint) {
            let message = format!(
                "Task {} phase {} returned without durable progress",
                current.kind,
                phase_name(&previous.checkpoint)
            );
            return StepPlan::Fault {
                error: error(message),
            };
        }
        StepPlan::Progress
    }

    /// `#validateWait()`'s decision region: why the wait is refused, `None` when it may be stored, or the tasks in
    /// `on` it needs from Storage first, when `ended` lacks them.
    fn check_wait(
        &self,
        current: &AnyTaskRecord,
        on: &[TaskId],
        policy: JoinPolicy,
        overlay: &Overlay,
        ended: &HashMap<TaskId, Option<Arc<AnyTaskRecord>>>,
    ) -> Option<CheckedWait> {
        let mut targets = Vec::new();
        let mut missing = Vec::new();
        for id in on {
            let member = overlay
                .tasks
                .get(id)
                .cloned()
                .map(Some)
                .or_else(|| self.live_record(*id).map(Some))
                .or_else(|| ended.get(id).cloned());
            let Some(member) = member else {
                missing.push(*id);
                continue;
            };
            let Some(member) = member else {
                return Some(CheckedWait::Refused(error(format!(
                    "Task {id} does not exist"
                ))));
            };
            if policy == JoinPolicy::FailFast && member.owner != Some(current.id) {
                return Some(CheckedWait::Refused(error(format!(
                    "Task {} can wait failFast only on tasks it owns; {id} is not one",
                    current.id
                ))));
            }
            // A live child already holds the waiter (task-owned tasks are never background): waiting on it adds no
            // edge. A terminal task has no edges.
            if !matches!(member.state, TaskState::Terminal { .. })
                && member.owner != Some(current.id)
            {
                targets.push(*id);
            }
        }
        if !missing.is_empty() {
            return Some(CheckedWait::Missing(missing));
        }
        if targets.is_empty() {
            return None;
        }
        let cycle = self.wait_cycle(current.id, &targets, overlay)?;
        let path: Vec<String> = std::iter::once(current.id)
            .chain(cycle.iter().copied())
            .map(|id| id.to_string())
            .collect();
        Some(CheckedWait::Refused(error(format!(
            "Task {} cannot wait on {}: {} is a wait cycle",
            current.id,
            cycle[0],
            path.join(" -> ")
        ))))
    }

    /// The path from a member of `on` back to `task` in the wait-for graph, if the wait would close a cycle (spec
    /// §5.1). An edge X -> Y means X cannot settle before Y: Y is in the `on` of waiting X that is not abort-marked, or
    /// Y is live ordinary owned work of X, which holds X as `completing`. Each task is visited once and each subtree
    /// walked once, so a check is bounded by the live work it reaches. Part of a decision region: it records every
    /// record it reads. Owned work is found by walks down, which need the chains of every live task loaded.
    fn wait_cycle(&self, task: TaskId, on: &[TaskId], overlay: &Overlay) -> Option<Vec<TaskId>> {
        let mut from: HashMap<TaskId, Option<TaskId>> = HashMap::new();
        let walked: RefCell<HashSet<TaskId>> = RefCell::new(HashSet::new());
        let mut pending: Vec<TaskId> = Vec::new();
        let reach = |from: &mut HashMap<TaskId, Option<TaskId>>,
                     pending: &mut Vec<TaskId>,
                     id: TaskId,
                     via: Option<TaskId>| {
            if from.contains_key(&id) {
                return;
            }
            from.insert(id, via);
            pending.push(id);
        };
        for id in on {
            reach(&mut from, &mut pending, *id, None);
        }
        while let Some(id) = pending.pop() {
            if id == task {
                let mut steps = Vec::new();
                let mut at = Some(id);
                while let Some(step) = at {
                    steps.insert(0, step);
                    at = from.get(&step).copied().flatten();
                }
                return Some(steps);
            }
            let record = overlay
                .tasks
                .get(&id)
                .cloned()
                .or_else(|| self.live_record(id));
            let Some(record) = record else { continue };
            if matches!(record.state, TaskState::Terminal { .. }) {
                continue;
            }
            // An abort-marked task waits only for its owned work, as abort runs bottom-up (`waiting_on`).
            if let TaskState::Waiting { on, .. } = &record.state
                && !record.abort_requested
            {
                for member in on {
                    reach(&mut from, &mut pending, *member, Some(id));
                }
            }
            if walked.borrow().contains(&id) {
                continue;
            }
            walked.borrow_mut().insert(id);
            // Below a walked task the walk does not go again: its own walk covered what lies below.
            let mut found = Vec::new();
            let enter = |below: TaskId| !walked.borrow().contains(&below);
            self.walk_down(
                Node::Task(id),
                Some(overlay),
                false,
                Some(&enter),
                &mut |item| {
                    if item.live.is_some() && !item.node.background {
                        found.push(item.id);
                    }
                    ControlFlow::Continue(())
                },
            );
            for below in &found {
                reach(&mut from, &mut pending, *below, Some(id));
            }
            walked.borrow_mut().extend(found);
        }
        None
    }

    /// No live non-background task in the scope; a task whose owner edges are not loaded yet counts as inside.
    fn idle(&self, conversation_id: Option<ConversationId>) -> bool {
        self.quiet(conversation_id, |_| true)
    }

    /// Whether a kept context's conversation is inactive (spec suspendable §8): idle, or with all its live work parked
    /// (`parked()`), which holds no invocation however long it waits.
    fn inactive(&self, conversation_id: ConversationId) -> bool {
        self.quiet(Some(conversation_id), |record| !parked(record))
    }

    /// No live non-background task in the scope that `counts`; one whose owner edges are not loaded yet counts as
    /// inside.
    fn quiet(
        &self,
        conversation_id: Option<ConversationId>,
        counts: impl Fn(&AnyTaskRecord) -> bool,
    ) -> bool {
        let scope = match conversation_id {
            None => Scope::Roots,
            Some(id) => Scope::Conversation(id),
        };
        // In a decision region, global idle reads the roots it starts from.
        if conversation_id.is_none() {
            self.record(ROOTS_KEY);
        }
        // Tasks whose chain is not loaded are not listed below their scope yet; one counts as inside unless its walk
        // up decides otherwise.
        for id in &self.unloaded {
            if let Some(record) = self.live.get(id)
                && !record.background
                && counts(record)
                && self.in_scope(parent_of(&node_of(record)), scope, false) != Some(false)
            {
                return false;
            }
        }
        let starts: Vec<ConversationId> = match conversation_id {
            None => self.roots.iter().copied().collect(),
            Some(id) => vec![id],
        };
        for start in starts {
            let mut busy = false;
            self.walk_down(conversation_node(start), None, false, None, &mut |item| {
                if let Some(live) = &item.live
                    && !item.node.background
                    && counts(live)
                {
                    busy = true;
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            });
            if busy {
                return false;
            }
        }
        true
    }
}

// ─── Invocation runtime ──────────────────────────────────────────────────

/// The erased runtime of one invocation (upstream's `ErasedRuntime`, built by `#runtime()`): every operation over
/// JSON records. [`TypedRuntime`] gives a phase handler its typed `TaskRuntime` over it.
#[derive(Clone)]
pub struct InvocationRuntime {
    scheduler: Arc<TaskScheduler>,
    invocation: Arc<Invocation>,
    phase: Arc<Phase>,
}

/// The erased change of `TaskRuntime::commit`.
pub type ErasedCommitChange = Box<
    dyn for<'t> FnOnce(
            &'t Transaction,
            TaskRecord,
        ) -> BoxFuture<'t, Result<Option<NextTaskState>, AbortReason>>
        + Send,
>;

tokio::task_local! {
    /// The `ended_by_crashes()` mark of the runtime commit whose change runs now.
    static ENDED_BY_CRASHES: Arc<Mutex<Option<String>>>;
    /// The `too_deep_to_copy()` mark of the runtime commit whose change runs now.
    static TOO_DEEP_TO_COPY: Arc<Mutex<Option<pi_js::StackOverflow>>>;
}

impl InvocationRuntime {
    fn ended(&self) -> Result<(), AbortReason> {
        if self.invocation.ended() {
            Err(ended_error(&self.invocation))
        } else {
            Ok(())
        }
    }

    pub fn task_id(&self) -> TaskId {
        self.invocation.task_id
    }

    pub fn conversation_id(&self) -> ConversationId {
        self.invocation.conversation_id
    }

    pub fn signal(&self) -> AbortSignal {
        self.invocation.controller.signal().clone()
    }

    pub fn registry(&self) -> Arc<dyn RegistrySnapshot> {
        (self.phase.snapshot)()
    }

    /// The name of the task the phase runs, for its hooks.
    pub fn task_name(&self) -> String {
        (self.phase.task)().name().to_owned()
    }

    /// Resolved at most once per phase handler, at first use, with the invocation's context; fixed for the phase.
    fn shared_agent(&self) -> SharedAgent {
        let mut agent = self.phase.agent.lock();
        if let Some(agent) = &*agent {
            return agent.clone();
        }
        let resolving = (self.scheduler.agent)(
            self.invocation.conversation_id,
            (self.phase.snapshot)(),
            self.invocation.context(),
        )
        .map(|agent| agent.map(Arc::new))
        .boxed()
        .shared();
        *agent = Some(resolving.clone());
        resolving
    }

    pub async fn agent_shared(&self) -> Result<Arc<Agent>, AbortReason> {
        self.ended()?;
        self.shared_agent().await
    }

    /// The ended check and the phase's shared resolution happen at the call, as upstream's `agent()` does them before
    /// it returns. The resolution is first polled by the caller, with the caller's waker: polled once at the call with
    /// [`start_now`]'s waker, the session read under it would lose its microtask yield, and the core would run
    /// the rest of the resolution before the tasks queued ahead of it.
    pub fn agent(&self, context: &Context) -> BoxFuture<'static, Result<Agent, AbortReason>> {
        if let Err(error) = self.ended() {
            return futures::future::ready(Err(error)).boxed();
        }
        let shared = self.shared_agent();
        let context = context.clone();
        async move {
            let agent = await_with_context(shared, &context).await?;
            Ok((*agent).clone())
        }
        .boxed()
    }

    pub fn settings(&self) -> Settings {
        (self.scheduler.settings)()
    }

    pub fn models(&self) -> Arc<dyn Models> {
        (self.scheduler.models)()
    }

    pub fn env(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn ExecutionEnv>>, AbortReason>> {
        // `#read()` is an async function that returns the promise of `buildEnv()`: its caller resumes three microtasks
        // after the call for one built at once (`adopted`), and one that throws at the call rejects in a microtask.
        if let Err(ended) = self.ended() {
            return async move {
                microtask().await;
                Err(ended)
            }
            .boxed();
        }
        let built = (self.scheduler.env)(self.invocation.conversation_id, context.clone());
        adopted(start_on_core(built)).boxed()
    }

    /// Run hook `invoke` on every handler set of the phase's task, or of `task` when given, in the agent's selected
    /// extensions, in order. An ordinary error is reported and the next handler runs; once the invocation is
    /// signalled, the error propagates.
    ///
    /// Upstream's `each` is an async function that awaits `agent()` first, a promise settled once the phase resolved its
    /// agent (`promise`), and its caller resumes a microtask after it returns or throws.
    pub async fn each_hook(
        &self,
        invoke: ErasedHookInvoke<'_>,
        task: Option<&str>,
    ) -> Result<(), AbortReason> {
        let ran = self.each_hook_body(invoke, task).await;
        microtask().await;
        ran
    }

    async fn each_hook_body(
        &self,
        mut invoke: ErasedHookInvoke<'_>,
        task: Option<&str>,
    ) -> Result<(), AbortReason> {
        let task = match task {
            Some(task) => task.to_owned(),
            None => self.task_name(),
        };
        let agent = promise(self.agent_shared()).await?;
        for hook in agent_hooks(&agent, &task) {
            let Some(ran) = invoke(hook.handlers.as_ref()) else {
                continue;
            };
            if let Err(failure) = ran.await {
                if self.invocation.controller.signal().aborted() {
                    return Err(failure);
                }
                (self.scheduler.report)(
                    failure,
                    ReportInfo::ExtensionError {
                        extension: Some(hook.extension.clone()),
                        task: Some(self.invocation.report_task()),
                        conversation_id: None,
                    },
                    Some(self.invocation.context()),
                );
            }
        }
        Ok(())
    }

    /// `commit()`: registered on the line at the call.
    pub fn commit(
        &self,
        change_: ErasedCommitChange,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        let scheduler = self.scheduler.clone();
        let invocation = self.invocation.clone();
        let checkpoint: Arc<Mutex<Option<String>>> = Arc::default();
        let interrupted: Arc<Mutex<Option<(String, TaskInterruptedReason, u32)>>> = Arc::default();
        let (checkpoint_, interrupted_) = (checkpoint.clone(), interrupted.clone());
        let scheduler_ = scheduler.clone();
        let invocation_ = invocation.clone();
        let committed = scheduler.gated(
            &invocation,
            Box::new(move |tx, current| {
                // `#gated()`'s callback returns this async arrow's promise, and its own promise adopts it a microtask
                // after it settled.
                let arrow = async move {
                    let mark: Arc<Mutex<Option<String>>> = Arc::default();
                    let too_deep: Arc<Mutex<Option<pi_js::StackOverflow>>> = Arc::default();
                    // `await change(tx, current)` and `await this.#commitState(...)` resume a microtask after the call
                    // returned.
                    let next = ENDED_BY_CRASHES
                        .scope(
                            mark.clone(),
                            TOO_DEEP_TO_COPY
                                .scope(too_deep.clone(), change_(tx, (*current).clone())),
                        )
                        .returned()
                        .await?;
                    if let Some(next) = &next {
                        let too_deep = too_deep.lock().take();
                        scheduler_
                            .commit_state(tx, &invocation_, &current, next.clone(), too_deep)
                            .returned()
                            .await?;
                    }
                    if let Some(NextTaskState::Running { checkpoint }) = &next
                        && phase_name(checkpoint) != phase_name(checkpoint_of(&current.state))
                    {
                        *checkpoint_.lock() = Some(phase_name(checkpoint));
                    }
                    // A task that ends for crashes says so (`task_interrupted`), so a host keeps a crash-loop signal.
                    if let Some(NextTaskState::Terminal { outcome }) = &next {
                        let restarts = current.restarts.unwrap_or(0);
                        let reason = match outcome {
                            TaskOutcome::Failed { error, .. } => {
                                interruption_of(error).map(|reason| (error.message.clone(), reason))
                            }
                            _ => None,
                        };
                        if let Some((message, reason)) = reason {
                            *interrupted_.lock() = Some((message, reason, restarts));
                        } else if let Some(message) = mark.lock().take() {
                            // A task that ended for crashes with another outcome says so itself, as a generation
                            // whose run answered ends `completed` without its after-run tasks.
                            *interrupted_.lock() =
                                Some((message, TaskInterruptedReason::RestartLimit, restarts));
                        }
                    }
                    Ok(())
                };
                async move {
                    let settled = arrow.await;
                    microtask().await;
                    settled
                }
                .boxed()
            }),
            context,
            options,
        );
        async move {
            // An async arrow that awaits `#gated()`'s promise: its caller resumes a microtask after the arrow returns or
            // throws, and a refusal at the call is a rejected promise the `await` takes a microtask for (`promise`).
            let committed = promise(committed).await;
            let result = Self::committed(
                committed,
                &scheduler,
                &invocation,
                &interrupted,
                &checkpoint,
            );
            microtask().await;
            result
        }
        .boxed()
    }

    /// What `commit()` does once the commit is published: report a task that ended for crashes, and record a new
    /// checkpoint phase.
    fn committed(
        committed: Result<(), AbortReason>,
        scheduler: &TaskScheduler,
        invocation: &Invocation,
        interrupted: &Mutex<Option<(String, TaskInterruptedReason, u32)>>,
        checkpoint: &Mutex<Option<String>>,
    ) -> Result<(), AbortReason> {
        committed?;
        if let Some((message, reason, restarts)) = interrupted.lock().take() {
            (scheduler.report)(
                error(message),
                ReportInfo::TaskInterrupted {
                    task: invocation.report_task(),
                    extension: invocation.extension.clone(),
                    reason,
                    restarts,
                },
                Some(invocation.context()),
            );
        }
        if let Some(phase) = checkpoint.lock().take() {
            let attributes =
                SpanAttributes::from([("phase".to_owned(), AttributeValue::from(phase.as_str()))]);
            invocation
                .context()
                .telemetry()
                .add_event("pi.durable.checkpoint", Some(&attributes))?;
        }
        Ok(())
    }

    /// Read at the call, as upstream's `#read()` runs its read before the first `await`. `#read()` returns the promise of
    /// an async arrow, so the caller resumes three microtasks after the call, or one when the invocation has ended.
    pub fn memo(
        &self,
        name: &str,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonValue>, AbortReason>> {
        let read = self.ended().map(|()| {
            let id = self.invocation.task_id;
            self.scheduler
                .with_state(|state| memo_of(state.live.get(&id).map(|record| &**record), name))
        });
        read_resumes(read).boxed()
    }

    pub fn memo_or(
        &self,
        name: &str,
        candidate: JsonValue,
        context: &Context,
    ) -> BoxFuture<'static, Result<JsonValue, AbortReason>> {
        let name = name.to_owned();
        self.scheduler.gated(
            &self.invocation,
            Box::new(move |tx, current| {
                async move {
                    if let Some(winner) = memo_of(Some(&current), &name) {
                        return Ok(winner);
                    }
                    let mut next = (*current).clone();
                    next.memos
                        .get_or_insert_with(Memos::new)
                        .insert(name, candidate.clone());
                    if current.memos.is_none() && next.key_order.keys().next().is_some() {
                        next.key_order = KeyOrder::new(
                            current
                                .key_order
                                .keys()
                                .filter(|key| *key != "memos")
                                .chain(["memos"]),
                        );
                    }
                    tx.set_task(next)?;
                    Ok(candidate)
                }
                .boxed()
            }),
            context,
            None,
        )
    }

    /// Read at the call, as upstream's `#read()` runs its read before the first `await`.
    pub fn read_signal(
        &self,
        token: &SignalToken,
        key: &str,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<SignalState>, AbortReason>> {
        let read = self.ended().and_then(|()| {
            let id = self.invocation.task_id;
            let memos = self
                .scheduler
                .with_state(|state| state.live.get(&id).and_then(|record| record.memos.clone()));
            read_signal(memos.as_ref(), token, key)
        });
        read_resumes(read).boxed()
    }

    pub fn sleep_until(
        &self,
        until: f64,
        checkpoint: JsonValue,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        let scheduler = self.scheduler.clone();
        let invocation = self.invocation.clone();
        self.scheduler.gated(
            &self.invocation,
            Box::new(move |tx, current| {
                async move {
                    scheduler
                        .commit_state(
                            tx,
                            &invocation,
                            &current,
                            NextTaskState::Sleeping {
                                checkpoint,
                                until: Some(until),
                                signals: None,
                            },
                            None,
                        )
                        .await
                }
                .boxed()
            }),
            context,
            None,
        )
    }

    pub fn watch_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
        if let Err(ended) = self.ended() {
            return futures::future::ready(Err(ended)).boxed();
        }
        let watching = DocumentObserver::watch_doc(&*self.scheduler.session, token, args, context);
        let invocation = self.invocation.clone();
        async move {
            let Some(watch) = watching.await? else {
                return Ok(None);
            };
            if invocation.ended() {
                drop(watch.stop());
                return Err(ended_error(&invocation));
            }
            invocation.state.lock().watches.push(watch.clone());
            let closed = watch.closed();
            let kept = Arc::downgrade(&watch);
            let weak = Arc::downgrade(&invocation);
            spawn_on_core(async move {
                closed.await;
                if let (Some(invocation), Some(watch)) = (weak.upgrade(), kept.upgrade()) {
                    invocation
                        .state
                        .lock()
                        .watches
                        .retain(|kept| !Arc::ptr_eq(kept, &watch));
                }
            });
            Ok(Some(watch))
        }
        .boxed()
    }

    pub fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        if let Err(ended) = self.ended() {
            return futures::future::ready(Err(ended)).boxed();
        }
        DocumentReader::snapshot(&*self.scheduler.session, token, args, context)
    }

    pub fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        if let Err(ended) = self.ended() {
            return futures::future::ready(Err(ended)).boxed();
        }
        DocumentReader::snapshot_as_of(&*self.scheduler.session, token, args, at, context)
    }

    pub fn get_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>> {
        let this = self.clone();
        let context = context.clone();
        start_on_core(async move {
            let context = &context;
            this.ended()?;
            let context = context.clone();
            this.scheduler
                .session
                .read_on_line(move |storage| {
                    async move { storage.task(id, &context).await }.boxed()
                })
                .await
        })
    }

    pub fn wait_for_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledTask, AbortReason>> {
        let this = self.clone();
        let context = context.clone();
        start_on_core(async move {
            let context = &context;
            this.ended()?;
            this.scheduler
                .wait_for_task(
                    id,
                    &with_abort_signal(this.invocation.controller.signal(), context),
                )
                .await
        })
    }

    pub fn owned_tasks(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<Vec<TaskRecord>, AbortReason>> {
        let this = self.clone();
        let context = context.clone();
        start_on_core(async move {
            let context = &context;
            this.ended()?;
            let scheduler = this.scheduler.clone();
            let invocation = this.invocation.clone();
            let context = context.clone();
            this.scheduler
                .session
                .read_on_line(move |_storage| {
                    async move {
                        // The step that ends the invocation may have run on the line before this.
                        if invocation.ended() {
                            return Err(ended_error(&invocation));
                        }
                        if let Some(signal) = context.abort_signal() {
                            signal.throw_if_aborted()?;
                        }
                        let id = invocation.task_id;
                        // Every live task is listed under its parent node, its owner task when it has one.
                        let mut owned = scheduler
                            .region(
                                |state| {
                                    state.record(&owned_key(Node::Task(id)));
                                    let mut records = Vec::new();
                                    for node in
                                        state.below.get(&Node::Task(id)).into_iter().flatten()
                                    {
                                        let Node::Task(child) = node else { continue };
                                        if let Some(record) = state.live_record(*child)
                                            && record.owner == Some(id)
                                        {
                                            records.push(record);
                                        }
                                    }
                                    records
                                },
                                false,
                            )
                            .await?;
                        owned.sort_by_key(|record| record.id);
                        // Copies, as from storage: the scheduler reads its own.
                        Ok(owned.into_iter().map(|record| (*record).clone()).collect())
                    }
                    .boxed()
                })
                .await
        })
    }

    pub fn abort_owned(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        let this = self.clone();
        let context = context.clone();
        start_on_core(async move {
            let context = &context;
            this.ended()?;
            let bound = with_abort_signal(this.invocation.controller.signal(), context);
            let read = bound.clone();
            let record = this
                .scheduler
                .session
                .read_on_line(move |storage| async move { storage.task(id, &read).await }.boxed())
                .await?;
            if record.as_ref().and_then(|record| record.owner) != Some(this.invocation.task_id) {
                return Err(error(format!(
                    "Task {id} is not owned by task {}",
                    this.invocation.task_id
                )));
            }
            if record.is_some_and(|record| matches!(record.state, TaskState::Terminal { .. })) {
                return Ok(());
            }
            this.scheduler.abort(id, &bound, true).await?;
            this.scheduler.wait_for_task(id, &bound).await?;
            Ok(())
        })
    }

    pub fn outcomes(
        &self,
        ids: &[TaskId],
        context: &Context,
    ) -> BoxFuture<'static, Result<Vec<TaskOutcome>, AbortReason>> {
        let this = self.clone();
        let ids = ids.to_vec();
        let context = context.clone();
        start_on_core(async move {
            let ids = &ids[..];
            let context = &context;
            this.ended()?;
            let ids = ids.to_vec();
            let context = context.clone();
            this.scheduler
                .session
                .read_on_line(move |storage| {
                    async move {
                        let mut outcomes = Vec::new();
                        for id in ids {
                            match storage.task(id, &context).await?.map(|record| record.state) {
                                Some(TaskState::Terminal { outcome }) => outcomes.push(outcome),
                                _ => return Err(error(format!("Task {id} is not terminal"))),
                            }
                        }
                        Ok(outcomes)
                    }
                    .boxed()
                })
                .await
        })
    }

    pub fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>> {
        let this = self.clone();
        let context = context.clone();
        start_on_core(async move {
            let context = &context;
            this.ended()?;
            let binding: Arc<dyn InvocationBinding> = Arc::new(Binding(this.invocation.clone()));
            (this.scheduler.conversation)(id, binding, context.clone()).await
        })
    }

    pub fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        let this = self.clone();
        let context = context.clone();
        start_on_core(async move {
            let context = &context;
            this.ended()?;
            let conversation_id = this.invocation.conversation_id;
            // An entry of the conversation's kept context range is committed and visible: no Storage read.
            let kept = this.scheduler.with_state(|state| {
                state
                    .contexts
                    .get(&conversation_id)
                    .and_then(|kept| range_entry(&kept.range, id).cloned())
            });
            if let Some(entry) = kept {
                return Ok(Some(entry));
            }
            let context = context.clone();
            let stored = this
                .scheduler
                .session
                .read_on_line(move |storage| {
                    async move { storage.entry_in(conversation_id, id, &context).await }.boxed()
                })
                .await?;
            Ok(stored.map(|stored| stored.entry))
        })
    }

    pub fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        let this = self.clone();
        let context = context.clone();
        start_on_core(async move {
            let context = &context;
            this.ended()?;
            let scan = conversation_entries(this.invocation.conversation_id, &query);
            let context = context.clone();
            this.scheduler
                .session
                .read_on_line(move |storage| {
                    async move {
                        storage
                            .scan_entries(&scan, limit, cursor.as_ref(), &context)
                            .await
                    }
                    .boxed()
                })
                .await
        })
    }

    pub fn context(
        &self,
        conversation_id: ConversationId,
        context: &Context,
        at: Option<EntryId>,
    ) -> BoxFuture<'static, Result<ContextView, AbortReason>> {
        let this = self.clone();
        let context = context.clone();
        start_on_core(async move {
            let context = &context;
            this.ended()?;
            let scheduler = &this.scheduler;
            let previous = scheduler.with_state(|state| {
                state
                    .contexts
                    .get(&conversation_id)
                    .map(|kept| kept.range.clone())
            });
            let (view, range) = read_context_from(
                &scheduler.session,
                scheduler.storage.as_ref(),
                conversation_id,
                context,
                at,
                previous.as_ref(),
            )
            .await?;
            // Checked again here, synchronously up to the install below: a commit published since the read returned was
            // not seen by `advance_contexts`, so a range that missed it must not be advanced.
            let range = range.map(|mut range| {
                if range.current
                    && scheduler.session.known_latest_entry_id(conversation_id)
                        != Some(Some(range.bounds.tail))
                {
                    range.current = false;
                }
                range
            });
            let ended = this.invocation.ended();
            // The settings and the clock are read where upstream's `this.#contextRetentionMs()` and `this.#now()` read
            // them, outside the state's lock as they are host code: the retention once when the range is kept for an
            // idle conversation, then the clock and the retention for `#sleepsOnSignals()`, then the clock for a new
            // idle period (`kept?.idleSince ?? this.#now()`), then the retention once more for its expiry, then the
            // byte limit for `#keepContext()`. `Some((expiring, new_period))` when it is kept idle, `None` inside
            // when it is kept active.
            let kept_idle = range.as_ref().and_then(|range| {
                scheduler.with_state(|state| {
                    let kept = state.contexts.get(&conversation_id);
                    let keeps = !state.closing
                        && !ended
                        && kept.is_none_or(|kept| kept.range.bounds.tail <= range.bounds.tail);
                    keeps.then(|| {
                        state.inactive(conversation_id).then(|| {
                            let new_period = kept.is_none_or(|kept| kept.idle_since.is_none());
                            let expiring =
                                new_period || kept.is_some_and(|kept| kept.expires_at.is_none());
                            (expiring, new_period)
                        })
                    })
                })
            });
            let retention = match kept_idle {
                Some(Some(_)) => scheduler.context_retention_ms(),
                _ => 0.0,
            };
            let kept_until = match kept_idle {
                Some(Some(_)) if retention > 0.0 => {
                    (scheduler.now)() + scheduler.context_retention_ms()
                }
                _ => f64::INFINITY,
            };
            let sleeps = matches!(kept_idle, Some(Some(_)))
                && retention > 0.0
                && scheduler
                    .with_state(|state| state.sleeps_on_signals(conversation_id, kept_until));
            let now = match kept_idle {
                Some(Some((_, true))) if retention > 0.0 && !sleeps => Some((scheduler.now)()),
                _ => None,
            };
            let expiry_retention = match kept_idle {
                Some(Some((true, _))) if retention > 0.0 && !sleeps => {
                    scheduler.context_retention_ms()
                }
                _ => retention,
            };
            let limit = match kept_idle {
                Some(None) => scheduler.context_retention_bytes(),
                Some(Some(_)) if retention > 0.0 && !sleeps => scheduler.context_retention_bytes(),
                _ => f64::INFINITY,
            };
            let expiry = scheduler.with_state(|state| {
                // Keep it unless the invocation ended or a concurrent read already kept a newer range.
                let Some(range) = range else { return false };
                let kept = state.contexts.get(&conversation_id);
                if state.closing
                    || ended
                    || kept.is_some_and(|kept| kept.range.bounds.tail > range.bounds.tail)
                {
                    return false;
                }
                // A read of another, idle conversation starts or continues its retention period.
                if !state.inactive(conversation_id) {
                    state.keep_context(conversation_id, range, None, None, limit);
                    state.idle_order.shift_remove(&conversation_id);
                    return false;
                }
                if retention <= 0.0 || sleeps {
                    return false;
                }
                // An idle period that already started keeps its expiry and its place; a new one starts now. Nothing
                // runs between the reads above and here, so the period the reads were made for is the one found.
                let kept_since = kept.and_then(|kept| kept.idle_since);
                let Some(idle_since) = kept_since.or(now) else {
                    return false;
                };
                let expires_at = match (kept_since, kept.and_then(|kept| kept.expires_at)) {
                    (Some(_), Some(expires_at)) => expires_at,
                    _ => idle_since + expiry_retention,
                };
                state.keep_context(
                    conversation_id,
                    range,
                    Some(idle_since),
                    Some(expires_at),
                    limit,
                );
                if kept_since.is_none() {
                    state.mark_idle(conversation_id, idle_since);
                }
                true
            });
            if expiry {
                scheduler.schedule_expiry();
            }
            Ok(view)
        })
    }

    pub fn now(&self) -> Result<f64, AbortReason> {
        self.ended()?;
        Ok((self.scheduler.now)())
    }

    pub fn set_timer(&self, callback: TimerCallback, delay_ms: f64) -> Disarm {
        // An ended invocation's timers never fire.
        let id = {
            let mut state = self.invocation.state.lock();
            if state.ended {
                return Box::new(|| {});
            }
            state.next_timer += 1;
            state.next_timer
        };
        let weak = Arc::downgrade(&self.invocation);
        // Upstream's runtime closes over the Harness: a pending timer, such as a tool's progress pacing, keeps the
        // Session and the Harness until it fires or the invocation's end disarms it.
        let keep_alive = self.scheduler.session.keep_alive();
        // Set by the firing under the invocation's mutex: a timer that fires before it is kept, on another thread or
        // for a delay already passed, finds no entry to remove, and is not kept after.
        let fired = Arc::new(AtomicBool::new(false));
        let firing = fired.clone();
        let disarm = self.scheduler.timers.foreground(
            Box::new(move || {
                let _keep_alive = keep_alive;
                let Some(invocation) = weak.upgrade() else {
                    return;
                };
                let (fire, _disarm) = {
                    let mut state = invocation.state.lock();
                    firing.store(true, Ordering::SeqCst);
                    (!state.ended, state.timers.shift_remove(&id))
                };
                if fire {
                    callback();
                }
            }),
            delay_ms,
        );
        let (ended, _fired) = {
            let mut state = self.invocation.state.lock();
            if fired.load(Ordering::SeqCst) {
                (None, Some(disarm))
            } else if state.ended {
                (Some(disarm), None)
            } else {
                state.timers.insert(id, disarm);
                (None, None)
            }
        };
        // The invocation ended while the timer was armed, so its end disarmed everything but this one.
        if let Some(disarm) = ended {
            disarm();
        }
        let weak = Arc::downgrade(&self.invocation);
        Box::new(move || {
            let disarm = weak
                .upgrade()
                .and_then(|invocation| invocation.state.lock().timers.shift_remove(&id));
            if let Some(disarm) = disarm {
                disarm();
            }
        })
    }

    pub fn report(
        &self,
        failure: AbortReason,
        from: Option<ReportFrom>,
    ) -> Result<(), AbortReason> {
        self.ended()?;
        // The task's own failure names the task's extension; any other names whose code failed, if anyone's.
        let task = self.invocation.report_task();
        let info = match from {
            None => ReportInfo::TaskError {
                task,
                extension: self.invocation.extension.clone(),
            },
            Some(ReportFrom::Extension { extension }) => ReportInfo::ExtensionError {
                extension,
                task: Some(task),
                conversation_id: None,
            },
            Some(ReportFrom::Host { callback }) => ReportInfo::HostError {
                callback,
                task: Some(task),
            },
        };
        (self.scheduler.report)(failure, info, Some(self.invocation.context()));
        Ok(())
    }
}

/// The invocation a conversation handle is bound to.
struct Binding(Arc<Invocation>);

impl InvocationBinding for Binding {
    fn signal(&self) -> AbortSignal {
        self.0.controller.signal().clone()
    }

    fn check(&self) -> Result<(), AbortReason> {
        if self.0.ended() {
            Err(ended_error(&self.0))
        } else {
            Ok(())
        }
    }
}

/// The types a [`TypedRuntime`] converts to and from JSON.
type Types<I, S, R, H> = PhantomData<fn() -> (I, S, R, H)>;

/// A phase handler's typed `TaskRuntime` over the invocation's erased one: records and states pass as JSON.
pub struct TypedRuntime<I, S, R, H> {
    erased: Arc<InvocationRuntime>,
    _types: Types<I, S, R, H>,
}

impl<I, S, R, H> TypedRuntime<I, S, R, H> {
    pub fn new(erased: Arc<InvocationRuntime>) -> Self {
        Self {
            erased,
            _types: PhantomData,
        }
    }
}

/// A JSON value as the type a task definition reads.
pub fn from_json<T: serde::de::DeserializeOwned>(value: JsonValue) -> Result<T, AbortReason> {
    pi_js::from_value(value).map_err(AbortReason::error)
}

/// A typed value as JSON.
pub fn to_json<T: Serialize>(value: &T) -> Result<JsonValue, AbortReason> {
    serde_json::to_value(value).map_err(AbortReason::error)
}

/// A stored record as the typed record of a task definition.
pub fn typed_record<I, S, R>(record: &TaskRecord) -> Result<TaskRecord<I, S, R>, AbortReason>
where
    I: serde::de::DeserializeOwned,
    S: serde::de::DeserializeOwned,
    R: serde::de::DeserializeOwned,
{
    from_json(to_json(record)?)
}

impl<I, S, R, H> DocumentReader for TypedRuntime<I, S, R, H>
where
    I: Send + 'static,
    S: Send + 'static,
    R: Send + 'static,
    H: Send + 'static,
{
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        self.erased.snapshot(token, args, context)
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        self.erased.snapshot_as_of(token, args, at, context)
    }
}

impl<I, S, R, H> DocumentObserver for TypedRuntime<I, S, R, H>
where
    I: Send + 'static,
    S: Send + 'static,
    R: Send + 'static,
    H: Send + 'static,
{
    fn watch_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
        self.erased.watch_doc(token, args, context)
    }
}

/// The hooks of a typed runtime: handler sets of type `H`.
struct TypedHooks<H> {
    erased: Arc<InvocationRuntime>,
    _types: PhantomData<fn() -> H>,
}

impl<H: Send + Sync + 'static> HookRunner<H> for TypedHooks<H> {
    fn each_erased<'a>(
        &'a self,
        _name: &'a str,
        invoke: ErasedHookInvoke<'a>,
        task: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), AbortReason>> {
        // Not started at the call: nothing runs before upstream's first `await`, and a yield taken in a poll with
        // `start_now`'s waker would be lost.
        self.erased.each_hook(invoke, task).boxed()
    }
}

impl<I, S, R, H> TaskRuntime<I, S, R, H> for TypedRuntime<I, S, R, H>
where
    I: serde::de::DeserializeOwned + Send + 'static,
    S: Serialize + serde::de::DeserializeOwned + Send + 'static,
    R: Serialize + serde::de::DeserializeOwned + Send + 'static,
    H: Send + Sync + 'static,
{
    fn task_id(&self) -> TaskId {
        self.erased.task_id()
    }

    fn conversation_id(&self) -> ConversationId {
        self.erased.conversation_id()
    }

    fn signal(&self) -> AbortSignal {
        self.erased.signal()
    }

    fn registry(&self) -> Arc<dyn RegistrySnapshot> {
        self.erased.registry()
    }

    fn agent(&self, context: &Context) -> BoxFuture<'static, Result<Agent, AbortReason>> {
        self.erased.agent(context)
    }

    fn settings(&self) -> Settings {
        self.erased.settings()
    }

    fn models(&self) -> Arc<dyn Models> {
        self.erased.models()
    }

    fn env(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn ExecutionEnv>>, AbortReason>> {
        self.erased.env(context)
    }

    fn hooks(&self) -> Arc<dyn HookRunner<H>> {
        Arc::new(TypedHooks {
            erased: self.erased.clone(),
            _types: PhantomData,
        })
    }

    fn commit(
        &self,
        change_: TaskCommitChange<'static, I, S, R>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        self.erased.commit(
            Box::new(move |tx, current| {
                async move {
                    let current = typed_record::<I, S, R>(&current)?;
                    let next = change_(tx as &dyn Tx, current).await?;
                    next.map(|next| from_json(to_json(&next)?)).transpose()
                }
                .boxed()
            }),
            context,
            options,
        )
    }

    fn memo(
        &self,
        name: &str,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonValue>, AbortReason>> {
        self.erased.memo(name, context)
    }

    fn memo_or(
        &self,
        name: &str,
        candidate: JsonValue,
        context: &Context,
    ) -> BoxFuture<'static, Result<JsonValue, AbortReason>> {
        self.erased.memo_or(name, candidate, context)
    }

    fn read_signal(
        &self,
        token: &SignalToken,
        key: &str,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<SignalState>, AbortReason>> {
        self.erased.read_signal(token, key, context)
    }

    fn get_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>> {
        self.erased.get_task(id, context)
    }

    fn wait_for_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledTask, AbortReason>> {
        self.erased.wait_for_task(id, context)
    }

    fn abort_owned(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        self.erased.abort_owned(id, context)
    }

    fn owned_tasks(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<Vec<TaskRecord>, AbortReason>> {
        self.erased.owned_tasks(context)
    }

    fn outcomes(
        &self,
        ids: &[TaskId],
        context: &Context,
    ) -> BoxFuture<'static, Result<Vec<TaskOutcome>, AbortReason>> {
        self.erased.outcomes(ids, context)
    }

    fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>> {
        self.erased.conversation(id, context)
    }

    fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        self.erased.entry(id, context)
    }

    fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        self.erased.entries(query, limit, cursor, context)
    }

    fn context(
        &self,
        conversation_id: ConversationId,
        context: &Context,
        at: Option<EntryId>,
    ) -> BoxFuture<'static, Result<ContextView, AbortReason>> {
        self.erased.context(conversation_id, context, at)
    }

    fn now(&self) -> Result<f64, AbortReason> {
        self.erased.now()
    }

    fn set_timer(&self, callback: TimerCallback, delay_ms: f64) -> Disarm {
        self.erased.set_timer(callback, delay_ms)
    }

    fn report(&self, error: AbortReason, from: Option<ReportFrom>) -> Result<(), AbortReason> {
        self.erased.report(error, from)
    }

    fn sleep_until(
        &self,
        until: f64,
        checkpoint: S,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        match to_json(&checkpoint) {
            Ok(checkpoint) => self.erased.sleep_until(until, checkpoint, context),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }
}

// ─── Hooks ───────────────────────────────────────────────────────────────

/// A task runtime as the `HookApi` its hooks get: its committed reads and memos. Upstream passes the runtime itself,
/// which has every member of `HookApi`. One adapter for every task kind: generation, compaction, and tool calls.
pub struct RuntimeHookApi<I, S, R, H>(pub Arc<dyn TaskRuntime<I, S, R, H>>);

/// The caller's resumption of upstream's `#read(invocation, async () => value)`, with `read` done at the call: three
/// microtasks after the call (`adopted`), or one for a read that threw, as an async function that throws before its
/// first `await` rejects at once.
async fn read_resumes<T>(read: Result<T, AbortReason>) -> Result<T, AbortReason> {
    match read {
        Ok(value) => adopted(futures::future::ready(Ok(value))).await,
        Err(error) => {
            microtask().await;
            Err(error)
        }
    }
}

/// The `HookApi` of `runtime`.
pub fn hook_api<I, S, R, H>(runtime: &Arc<dyn TaskRuntime<I, S, R, H>>) -> Arc<dyn HookApi>
where
    I: 'static,
    S: 'static,
    R: 'static,
    H: 'static,
{
    Arc::new(RuntimeHookApi(runtime.clone()))
}

impl<I, S, R, H> DocumentReader for RuntimeHookApi<I, S, R, H> {
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        self.0.snapshot(token, args, context)
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        self.0.snapshot_as_of(token, args, at, context)
    }
}

impl<I, S, R, H> HookApi for RuntimeHookApi<I, S, R, H> {
    fn task_id(&self) -> TaskId {
        self.0.task_id()
    }

    fn conversation_id(&self) -> ConversationId {
        self.0.conversation_id()
    }

    fn models(&self) -> Arc<dyn Models> {
        self.0.models()
    }

    fn memo(
        &self,
        name: &str,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonValue>, AbortReason>> {
        self.0.memo(name, context)
    }

    fn memo_or(
        &self,
        name: &str,
        candidate: JsonValue,
        context: &Context,
    ) -> BoxFuture<'static, Result<JsonValue, AbortReason>> {
        self.0.memo_or(name, candidate, context)
    }

    fn read_signal(
        &self,
        token: &SignalToken,
        key: &str,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<SignalState>, AbortReason>> {
        self.0.read_signal(token, key, context)
    }

    fn now(&self) -> Result<f64, AbortReason> {
        self.0.now()
    }

    fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        self.0.entry(id, context)
    }

    fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        self.0.entries(query, limit, cursor, context)
    }
}

/// Aborted once the Harness running the task whose runtime `signal` is closes, or its Session fails, unlike the
/// runtime's own signal, which an abort mark aborts too: for cleanup a run does after its own abort mark, such as a
/// tool's `cancel`. Upstream keys it by the runtime object; Rust keeps it with the runtime's signal. A runtime the
/// scheduler did not make, as a test's, has a signal that never aborts.
pub fn close_signal(signal: &AbortSignal) -> AbortSignal {
    match signal.attached::<CloseSignal>() {
        Some(CloseSignal(closed)) => closed,
        None => AbortController::new().signal().clone(),
    }
}

/// The provider session IDs of the Harness running the task whose runtime `signal` is (upstream's
/// `providerSessionsByRuntime`, set where a runtime is created). A runtime the scheduler did not make records into a
/// set of its own.
pub fn provider_sessions(signal: &AbortSignal) -> Arc<Mutex<HashSet<String>>> {
    signal.attached::<ProviderSessions>().unwrap_or_default().0
}

/// `state`, marked as ending its task for crashes (`task_interrupted` with `message`), whatever its outcome. The mark
/// is kept with the runtime commit whose change returns it, so it survives any conversion of the state; outside a
/// runtime commit it marks nothing.
pub fn ended_by_crashes(state: JsonValue, message: &str) -> JsonValue {
    let _ = ENDED_BY_CRASHES.try_with(|mark| *mark.lock() = Some(message.to_owned()));
    state
}

/// Rust-only: marks the runtime commit whose change runs now as failing with `overflow` where upstream's `tx.setTask`
/// copies the state the change returns: the change took a value nested too deep for that copy out of the state. The
/// commit checks the state's wait or sleep first, as upstream does before its copy. Outside a runtime commit it marks
/// nothing.
pub fn too_deep_to_copy(overflow: pi_js::StackOverflow) {
    let _ = TOO_DEEP_TO_COPY.try_with(|mark| *mark.lock() = Some(overflow));
}

// ─── Module functions ─────────────────────────────────────────────────────

const REGISTRY: ReportInfo = ReportInfo::HostError {
    callback: HostCallback::Registry,
    task: None,
};
const ON_WAKE: ReportInfo = ReportInfo::HostError {
    callback: HostCallback::OnWake,
    task: None,
};
const TELEMETRY: ReportInfo = ReportInfo::HostError {
    callback: HostCallback::Telemetry,
    task: None,
};

/// The record with an abort mark: `restart` for an abandonment; without a reason, a request, which replaces
/// `restart`. The restart count starts over: it now counts cut-offs of the abort handler. `{ ...rest, abortRequested,
/// abortReason }` keeps `abortRequested` in place and puts `abortReason` last.
fn with_abort_mark(record: &AnyTaskRecord, reason: Option<AbortReasonKind>) -> AnyTaskRecord {
    let mut next = record.clone();
    next.restarts = None;
    next.abort_requested = true;
    next.abort_reason = reason;
    if next.key_order.keys().next().is_some() {
        next.key_order = KeyOrder::new(
            record
                .key_order
                .keys()
                .filter(|key| *key != "abortReason" && *key != "restarts")
                .chain(reason.map(|_| "abortReason")),
        );
    }
    next
}

/// A live owner's durable cancellation intent: its abort mark, or a held outcome other than `completed`.
fn cancellation_intent(record: &AnyTaskRecord) -> bool {
    !matches!(record.state, TaskState::Terminal { .. })
        && (record.abort_requested || failed_outcome(record))
}

/// Whether replacing `previous` (absent: a new task) with `next` changes the cancellation intent set or what it
/// means: a mark set, upgraded, or cleared, or a held or ended outcome other than `completed`.
fn intent_changes(previous: Option<&AnyTaskRecord>, next: &AnyTaskRecord) -> bool {
    previous.is_some_and(|previous| previous.abort_requested) != next.abort_requested
        || previous.and_then(|previous| previous.abort_reason) != next.abort_reason
        || previous.is_some_and(failed_outcome) != failed_outcome(next)
        || previous.is_some_and(cancellation_intent) != cancellation_intent(next)
}

/// Whether the record holds or ends with an outcome other than `completed`.
fn failed_outcome(record: &AnyTaskRecord) -> bool {
    match &record.state {
        TaskState::Completing { outcome } | TaskState::Terminal { outcome } => {
            !matches!(outcome, TaskOutcome::Completed { .. })
        }
        _ => false,
    }
}

fn parent_of(node: &TaskNode) -> Up {
    match node.owner {
        Some(owner) => Up::Task(owner),
        None => Up::Conversation(node.conversation_id),
    }
}

fn node_of(record: &AnyTaskRecord) -> TaskNode {
    TaskNode {
        conversation_id: record.conversation_id,
        owner: record.owner,
        background: record.background,
    }
}

fn overlay_of(tx: &Transaction) -> Overlay {
    let tasks = tx
        .staged_tasks()
        .into_iter()
        .map(|record| (record.id, Arc::new(record)))
        .collect();
    let edges = tx
        .staged_conversations()
        .into_iter()
        .map(|record| (record.id, record.owner.map(|owner| owner.task_id)))
        .collect();
    Overlay {
        tasks,
        edges,
        links: OnceLock::new(),
    }
}

fn add_to<K, V>(map: &mut HashMap<K, JsSet<V>>, key: K, value: V)
where
    K: Eq + std::hash::Hash,
    V: Clone + Eq + std::hash::Hash,
{
    map.entry(key).or_default().insert(value);
}

fn delete_from<K, V>(map: &mut HashMap<K, JsSet<V>>, key: &K, value: &V)
where
    K: Eq + std::hash::Hash,
    V: Clone + Eq + std::hash::Hash,
{
    let Some(values) = map.get_mut(key) else {
        return;
    };
    values.shift_remove(value);
    if values.is_empty() {
        map.remove(key);
    }
}

/// Replace a live record's state; memos and the restart count disappear once an outcome is decided.
fn with_state(record: &AnyTaskRecord, state: TaskState) -> AnyTaskRecord {
    let mut next = record.clone();
    if matches!(
        state,
        TaskState::Terminal { .. } | TaskState::Completing { .. }
    ) {
        next.memos = None;
        next.restarts = None;
    }
    next.state = state;
    next
}

/// `{ ...record, restarts }`: an existing count keeps its place, a new one goes last.
fn with_restarts(record: &mut AnyTaskRecord, restarts: u32) {
    if record.restarts.is_none() && record.key_order.keys().next().is_some() {
        record.key_order = KeyOrder::new(
            record
                .key_order
                .keys()
                .filter(|key| *key != "restarts")
                .chain(["restarts"]),
        );
    }
    record.restarts = Some(restarts);
}

/// About the bytes of a context range's entries as JSON, each entry measured once: `cache` holds the bytes of the
/// entries measured for the range kept before, and the bytes of this range's entries are returned with the total.
fn range_bytes(
    range: &ContextRange,
    cache: &HashMap<EntryId, usize>,
) -> (usize, HashMap<EntryId, usize>) {
    let mut bytes = 0;
    let mut sizes = HashMap::with_capacity(range.entries.len());
    for entry in &range.entries {
        let size = match cache.get(&entry.id) {
            Some(size) => *size,
            None => json_bytes(&serde_json::to_value(entry).expect("an entry serializes")),
        };
        sizes.insert(entry.id, size);
        bytes += size;
    }
    (bytes, sizes)
}

/// About the length of a JSON value as text, counted as upstream's `jsonBytes()` counts it: strings and keys in UTF-16
/// code units with no escapes, every number, boolean and null as 8.
fn json_bytes(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::String(text) => pi_js::utf16_len(text) + 2,
        serde_json::Value::Array(items) => {
            2 + items.iter().map(|item| json_bytes(item) + 1).sum::<usize>()
        }
        serde_json::Value::Object(fields) => {
            2 + fields
                .iter()
                .map(|(key, value)| pi_js::utf16_len(key) + 4 + json_bytes(value))
                .sum::<usize>()
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => 8,
    }
}

/// A live task that holds no invocation while it waits: sleeping, waiting, or holding its outcome.
fn parked(record: &AnyTaskRecord) -> bool {
    matches!(
        record.state,
        TaskState::Sleeping { .. } | TaskState::Waiting { .. } | TaskState::Completing { .. }
    )
}

/// The record written back as `pending` (open, close, handover): its checkpoint, and the wake it woke with, if any.
fn pending_again(record: &AnyTaskRecord) -> AnyTaskRecord {
    let TaskState::Running { checkpoint, wake } = &record.state else {
        unreachable!("only a running task is written back as pending")
    };
    with_state(
        record,
        TaskState::Pending {
            checkpoint: checkpoint.clone(),
            wake: wake.clone(),
        },
    )
}

/// The extension that installed `task` in `snapshot`, the last one that lists it; none for a built-in task.
fn installer_of(snapshot: &dyn RegistrySnapshot, task: Option<&AnyTask>) -> Option<String> {
    let task = task?;
    snapshot
        .installed()
        .iter()
        .rev()
        .find(|installed| {
            installed
                .tasks
                .as_ref()
                .is_some_and(|tasks| tasks.iter().any(|listed| listed.same(task)))
        })
        .map(|installed| installed.name.clone())
}

/// The report info of a failure of a stored task.
fn report_task_of_record(record: &AnyTaskRecord) -> ReportTask {
    ReportTask {
        id: record.id,
        kind: record.kind.clone(),
        conversation_id: record.conversation_id,
    }
}

/// Why a failed outcome's error says crashes ended the task (`detail.reason`), if it does.
fn interruption_of(error: &TaskOutcomeError) -> Option<TaskInterruptedReason> {
    // Stored JSON: an error's detail may be any value.
    match error
        .detail
        .as_ref()?
        .as_object()?
        .get("reason")?
        .as_str()?
    {
        "restart_limit" => Some(TaskInterruptedReason::RestartLimit),
        "interrupted" => Some(TaskInterruptedReason::Interrupted),
        _ => None,
    }
}

/// Own memo entry only.
fn memo_of(record: Option<&AnyTaskRecord>, name: &str) -> Option<JsonValue> {
    record?.memos.as_ref()?.get(name).cloned()
}

fn missing_migration(record: &AnyTaskRecord, version: u32) -> AbortReason {
    error(format!(
        "Task {} version {version} has no migration from {}",
        record.kind, record.version
    ))
}

fn ended_error(invocation: &Invocation) -> AbortReason {
    error(format!("Task {} invocation has ended", invocation.task_id))
}

/// The record without its restart count, as after a state the task committed.
fn progressed(record: &AnyTaskRecord) -> AnyTaskRecord {
    let mut next = record.clone();
    next.restarts = None;
    next
}

/// Why a replacement definition cannot take a running task, in `fit()`'s words: none is registered, it is older than
/// the task, or it is newer without a `migrate`.
fn outdated_reason(task: Option<&AnyTask>, record: &AnyTaskRecord) -> BlockedReason {
    match task {
        None => BlockedReason::MissingTask,
        Some(task) if task.definition.version() < record.version => BlockedReason::TaskTooOld,
        Some(_) => BlockedReason::MigrationFailed,
    }
}

/// Whether a definition can take the task at reservation: same version, or newer with a migration.
fn can_reserve(task: &AnyTask, record: &AnyTaskRecord) -> bool {
    let version = task.definition.version();
    version == record.version || (version > record.version && task.definition.has_migrate())
}

/// A sleep's `until`, when set, is a time on the Harness clock; it waits for `until` or a non-empty `signals`, none of
/// whose keys served a wait (`check_sleep()`); an abort handler cannot sleep.
fn validate_sleep(
    invocation: &Invocation,
    current: &AnyTaskRecord,
    next: &NextTaskState,
) -> Result<(), AbortReason> {
    if invocation.mode == InvocationMode::Abort {
        return Err(error(format!(
            "Abort handler of task {} cannot sleep",
            current.id
        )));
    }
    let NextTaskState::Sleeping {
        checkpoint,
        until,
        signals,
    } = next
    else {
        return Ok(());
    };
    if let Some(until) = until
        && (!until.is_finite() || *until < 0.0)
    {
        return Err(error(format!(
            "Task {} cannot sleep until {}: not a time in milliseconds",
            current.id,
            pi_js::number_to_string(*until)
        )));
    }
    let state: TaskState = TaskState::Sleeping {
        checkpoint: checkpoint.clone(),
        until: *until,
        signals: signals.clone(),
    };
    check_sleep(&state, current.memos.as_ref(), current.id)
}

/// A sleeping record that cannot wake yet: no abort mark, no listed key with an unused value, `until` not reached.
fn asleep(record: &AnyTaskRecord, now: f64) -> bool {
    matches!(record.state, TaskState::Sleeping { .. })
        && !record.abort_requested
        && !sleep_due(&record.state, record.memos.as_ref(), now)
}

/// The record a reservation writes: `running` at the checkpoint, with the wake that ends its wait or sleep and the
/// signal memos it marks; a task written back as `pending` keeps the wake it woke with.
fn reserved(record: &AnyTaskRecord, woke: Option<Woke>) -> AnyTaskRecord {
    let checkpoint = checkpoint_of(&record.state).clone();
    if let Some(woke) = woke {
        let mut woken = record.clone();
        // `{ ...record, memos: { ...record.memos, ...woke.memos } }`: a new `memos` goes last.
        if woken.memos.is_none() && woken.key_order.keys().next().is_some() {
            woken.key_order = KeyOrder::new(
                record
                    .key_order
                    .keys()
                    .filter(|key| *key != "memos")
                    .chain(["memos"]),
            );
        }
        let memos = woken.memos.get_or_insert_with(Memos::new);
        for (name, value) in woke.memos {
            memos.insert(name, value);
        }
        return with_state(
            &woken,
            TaskState::Running {
                checkpoint,
                wake: Some(woke.wake),
            },
        );
    }
    let wake = match &record.state {
        TaskState::Pending { wake, .. } | TaskState::Running { wake, .. } => wake.clone(),
        _ => None,
    };
    with_state(record, TaskState::Running { checkpoint, wake })
}

/// The checkpoint of a live state; `null` for an outcome.
fn checkpoint_of(state: &TaskState) -> &JsonValue {
    static NULL: JsonValue = JsonValue::Null;
    match state {
        TaskState::Pending { checkpoint, .. }
        | TaskState::Running { checkpoint, .. }
        | TaskState::Waiting { checkpoint, .. }
        | TaskState::Sleeping { checkpoint, .. } => checkpoint,
        TaskState::Completing { .. } | TaskState::Terminal { .. } => &NULL,
    }
}

/// A checkpoint's `phase`.
fn phase_name(checkpoint: &JsonValue) -> String {
    match checkpoint.get("phase") {
        Some(JsonValue::String(phase)) => phase.clone(),
        Some(other) => other.to_string(),
        None => "undefined".to_owned(),
    }
}

/// `{ ...state, checkpoint }`: a live state at another checkpoint.
fn with_checkpoint(state: &TaskState, checkpoint: JsonValue) -> TaskState {
    let mut next = state.clone();
    match &mut next {
        TaskState::Pending { checkpoint: at, .. }
        | TaskState::Running { checkpoint: at, .. }
        | TaskState::Waiting { checkpoint: at, .. }
        | TaskState::Sleeping { checkpoint: at, .. } => *at = checkpoint,
        TaskState::Completing { .. } | TaskState::Terminal { .. } => {}
    }
    next
}

/// The stored state of a state a task committed.
fn next_state(next: NextTaskState) -> TaskState {
    match next {
        NextTaskState::Running { checkpoint } => TaskState::Running {
            checkpoint,
            wake: None,
        },
        NextTaskState::Waiting {
            checkpoint,
            on,
            policy,
        } => TaskState::Waiting {
            checkpoint,
            on,
            policy,
        },
        NextTaskState::Sleeping {
            checkpoint,
            until,
            signals,
        } => TaskState::Sleeping {
            checkpoint,
            until,
            signals,
        },
        NextTaskState::Terminal { outcome } => TaskState::Terminal { outcome },
    }
}

/// Structural equality of two JSON values, as JavaScript compares them: object key order is ignored, and numbers
/// compare by value.
fn json_equal(left: &JsonValue, right: &JsonValue) -> bool {
    match (left, right) {
        (JsonValue::Number(left), JsonValue::Number(right)) => left.as_f64() == right.as_f64(),
        (JsonValue::Array(left), JsonValue::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| json_equal(left, right))
        }
        (JsonValue::Object(left), JsonValue::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right.get(key).is_some_and(|other| json_equal(value, other))
                })
        }
        _ => left == right,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A record as Storage returns it: `owner` and `background` set, in state `state`.
    fn record(
        id: u64,
        conversation: u64,
        owner: Option<u64>,
        background: bool,
        state: JsonValue,
    ) -> Arc<AnyTaskRecord> {
        let mut value = json!({
            "id": id,
            "conversationId": conversation,
            "kind": "work",
            "version": 1,
            "input": null,
            "background": background,
            "abortRequested": false,
            "state": state,
        });
        if let Some(owner) = owner {
            value["owner"] = json!(owner);
        }
        Arc::new(pi_js::from_value(value).unwrap())
    }

    fn pending() -> JsonValue {
        json!({ "status": "pending", "checkpoint": { "phase": "run" } })
    }

    fn terminal() -> JsonValue {
        json!({ "status": "terminal", "outcome": { "status": "completed", "result": null } })
    }

    fn completing() -> JsonValue {
        json!({ "status": "completing", "outcome": { "status": "completed", "result": null } })
    }

    fn marked(record: &AnyTaskRecord) -> Arc<AnyTaskRecord> {
        Arc::new(with_abort_mark(record, None))
    }

    /// A state that knows conversation 1 as a root and conversation 2 as owned by task 10.
    fn state() -> State {
        let mut state = State::new(false);
        state.set_edge(ConversationId(1), None);
        state.set_edge(ConversationId(2), Some(TaskId(10)));
        state
    }

    fn reached(state: &State, start: Node, cross_background: bool) -> Vec<u64> {
        let mut found = Vec::new();
        state.walk_down(start, None, cross_background, None, &mut |item| {
            if item.live.is_some() {
                found.push(item.id.0);
            }
            ControlFlow::Continue(())
        });
        found
    }

    #[test]
    fn blocked_subject_keeps_what_blocked_reason_reads() {
        let task = marked(&record(3, 1, None, false, pending()));
        let subject = blocked_subject(&task);
        assert_eq!(
            serde_json::to_value(&subject).unwrap(),
            json!({ "id": 3, "kind": "work", "version": 1, "abortRequested": true, "status": "pending" })
        );
        assert_eq!(BlockedReason::TaskTooOld.as_str(), "task_too_old");
    }

    #[test]
    fn tracked_tasks_hang_below_their_owner_and_conversation() {
        let mut state = state();
        let owner = record(10, 1, None, false, pending());
        let child = record(11, 1, Some(10), false, pending());
        let nested = record(12, 2, None, false, pending());
        state.track(None, &owner);
        state.track(None, &child);
        state.track(None, &nested);
        assert!(state.roots.contains(&ConversationId(1)));
        assert!(state.below[&Node::Task(TaskId(10))].contains(&Node::Task(TaskId(11))));
        assert!(
            state.below[&Node::Task(TaskId(10))].contains(&Node::Conversation(ConversationId(2)))
        );
        assert!(state.unloaded.is_empty());
        assert_eq!(
            reached(&state, Node::Conversation(ConversationId(1)), false),
            vec![10, 11, 12]
        );
        assert_eq!(
            state.owned_live(TaskId(10), None, false, None),
            vec![TaskId(11), TaskId(12)]
        );
        assert!(state.has_owned_live(TaskId(10), None, None));
        assert_eq!(
            state.effects.counts,
            vec![
                (1.0, "work".to_owned()),
                (1.0, "work".to_owned()),
                (1.0, "work".to_owned())
            ]
        );
    }

    #[test]
    fn a_task_in_an_unknown_conversation_is_unloaded() {
        let mut state = State::new(false);
        let task = record(5, 7, None, false, pending());
        state.track(None, &task);
        assert!(state.unloaded.contains(&TaskId(5)));
        assert!(state.live_unloaded());
        assert!(!state.known(Node::Task(TaskId(5))));
        assert_eq!(
            state.in_scope(Up::Task(TaskId(5)), Scope::Roots, false),
            None
        );
    }

    #[test]
    fn ending_work_releases_the_holder_and_unlists_the_chain() {
        let mut state = state();
        let owner = record(10, 1, None, false, pending());
        let child = record(11, 1, Some(10), false, pending());
        state.track(None, &owner);
        state.track(None, &child);
        let holding = record(10, 1, None, false, completing());
        state.track(Some(&owner), &holding);
        assert!(state.finalize_checks.contains(&TaskId(10)));
        state.finalize_checks.clear();
        let ended = record(11, 1, Some(10), false, terminal());
        state.track(Some(&child), &ended);
        // The holder is checked again, and the ended child is queued for the sweep.
        assert!(state.finalize_checks.contains(&TaskId(10)));
        assert!(!state.live.contains_key(&TaskId(11)));
        assert!(!state.below.contains_key(&Node::Task(TaskId(10))));
        assert!(state.drop_queue.contains(&Node::Task(TaskId(11))));
        assert!(state.effects.sweep);
        state.sweep();
        assert!(!state.settled.contains_key(&TaskId(11)));
        assert!(state.drop_queue.is_empty());
        // Ending the owner too leaves conversation 1 with nothing below it: no longer a root.
        let done = record(10, 1, None, false, terminal());
        state.track(Some(&holding), &done);
        assert!(!state.roots.contains(&ConversationId(1)));
        state.sweep();
        assert!(state.live.is_empty() && state.settled.is_empty() && state.below.is_empty());
        assert!(!state.edges.contains_key(&ConversationId(1)));
    }

    #[test]
    fn a_pinned_node_survives_the_sweep_until_its_job_ends() {
        let mut state = State::new(false);
        state.set_edge(ConversationId(4), None);
        state.pin(Node::Conversation(ConversationId(4)));
        state.sweep();
        assert!(state.edges.contains_key(&ConversationId(4)));
        assert_eq!(
            state.effects.pins,
            vec![Node::Conversation(ConversationId(4))]
        );
        state.unpin(Node::Conversation(ConversationId(4)));
        state.sweep();
        assert!(!state.edges.contains_key(&ConversationId(4)));
    }

    #[test]
    fn walks_down_do_not_enter_background_tasks_unless_asked() {
        let mut state = state();
        let background = record(10, 1, None, true, pending());
        let child = record(11, 1, Some(10), false, pending());
        state.track(None, &background);
        state.track(None, &child);
        assert_eq!(
            reached(&state, Node::Conversation(ConversationId(1)), false),
            vec![10]
        );
        assert_eq!(
            reached(&state, Node::Conversation(ConversationId(1)), true),
            vec![10, 11]
        );
        assert_eq!(
            state.in_scope(
                Up::Task(TaskId(11)),
                Scope::Conversation(ConversationId(1)),
                false
            ),
            Some(false)
        );
        assert_eq!(
            state.in_scope(
                Up::Task(TaskId(11)),
                Scope::Conversation(ConversationId(1)),
                true
            ),
            Some(true)
        );
        // The walk up starts at the task itself, so a background task is outside its own conversation's scope.
        assert_eq!(
            state.in_scope(Up::Task(TaskId(10)), Scope::Roots, false),
            Some(false)
        );
        assert_eq!(
            state.in_scope(Up::Task(TaskId(10)), Scope::Roots, true),
            Some(true)
        );
    }

    #[test]
    fn a_cancelling_owner_reaches_foreground_work_below_it() {
        let mut state = state();
        let owner = record(10, 1, None, false, pending());
        let child = record(11, 1, Some(10), false, pending());
        let background = record(12, 1, Some(10), true, pending());
        let below_background = record(13, 1, Some(12), false, pending());
        for task in [&owner, &child, &background, &below_background] {
            state.track(None, task);
        }
        assert!(!state.below_cancelled(Up::Task(TaskId(11))));
        let mark = marked(&owner);
        state.track(Some(&owner), &mark);
        assert!(state.intent.contains(&TaskId(10)));
        assert_eq!(
            state
                .cancelling_owner(Up::Task(TaskId(11)))
                .map(|record| record.id),
            Some(TaskId(10))
        );
        assert!(!state.below_cancelled(Up::Task(TaskId(13))));
        assert!(state.below_cancelled(Up::Conversation(ConversationId(2))));
        let PlannedMarks::Marks { marks, checked } = state.plan_marks(&HashMap::new()) else {
            panic!("no member is missing");
        };
        assert!(checked.is_empty());
        assert_eq!(marks.keys().copied().collect::<Vec<_>>(), vec![TaskId(11)]);
        assert_eq!(marks[&TaskId(11)].reason, None);
    }

    #[test]
    fn a_region_records_what_it_reads() {
        let mut state = state();
        let owner = record(10, 1, None, false, pending());
        state.track(None, &owner);
        *state.reading.borrow_mut() = Some(IndexSet::new());
        state.has_owned_live(TaskId(10), None, None);
        state.live_record(TaskId(10));
        state.edge(ConversationId(1), None);
        let keys = state.reading.borrow_mut().take().unwrap();
        assert_eq!(
            keys.into_iter().collect::<Vec<_>>(),
            vec![
                "owned:10".to_owned(),
                "task:10".to_owned(),
                "conv:1".to_owned()
            ]
        );
        // Outside a region nothing is recorded.
        state.live_record(TaskId(10));
        assert!(state.reading.borrow().is_none());
    }

    #[test]
    fn a_finalize_round_ends_holders_without_live_work_and_checks_theirs_next() {
        let mut state = state();
        let owner = record(10, 1, None, false, completing());
        let child = record(11, 1, Some(10), false, completing());
        let grandchild = record(12, 1, Some(11), false, pending());
        for task in [&owner, &child, &grandchild] {
            state.track(None, task);
        }
        let mut overlay = Overlay {
            tasks: JsMap::new(),
            edges: HashMap::new(),
            links: OnceLock::new(),
        };
        let round = state.plan_round(&[TaskId(10), TaskId(11)], &mut overlay, &HashSet::new());
        assert!(round.finalized.is_empty());
        // The commit ends the grandchild: the child finalizes, and its holder is checked next.
        overlay
            .tasks
            .insert(TaskId(12), record(12, 1, Some(11), false, terminal()));
        let round = state.plan_round(&[TaskId(11)], &mut overlay, &HashSet::new());
        assert_eq!(round.finalized.len(), 1);
        assert_eq!(round.finalized[0].1.state.status(), TaskStatus::Terminal);
        assert_eq!(round.next, vec![TaskId(10)]);
        // The round took its own records back out of the overlay.
        assert_eq!(
            overlay.tasks.keys().copied().collect::<Vec<_>>(),
            vec![TaskId(12)]
        );
    }

    #[test]
    fn links_list_a_commits_new_tasks_for_walks_down() {
        let mut state = state();
        let owner = record(10, 1, None, false, pending());
        state.track(None, &owner);
        let overlay = Overlay {
            tasks: JsMap::from_iter([(TaskId(20), record(20, 1, Some(10), false, pending()))]),
            edges: HashMap::new(),
            links: OnceLock::new(),
        };
        assert!(!state.has_owned_live(TaskId(10), None, None));
        assert!(state.has_owned_live(TaskId(10), Some(&overlay), None));
        let done = |id: TaskId| id == TaskId(20);
        assert_eq!(
            state.owned_live(TaskId(10), Some(&overlay), false, Some(&done)),
            vec![TaskId(20)]
        );
    }

    #[test]
    fn membership_chain_reaches_the_nearest_live_task() {
        let mut state = state();
        let owner = record(10, 1, None, false, pending());
        state.track(None, &owner);
        let ended = record(11, 1, Some(10), false, terminal());
        state.settled.insert(TaskId(11), node_of(&ended));
        let mut scopes = IndexSet::new();
        assert!(state.add_scopes_above(&record(30, 2, None, false, pending()), &mut scopes));
        assert_eq!(
            scopes.into_iter().collect::<Vec<_>>(),
            vec![ConversationId(2), ConversationId(1)]
        );
        let above =
            state.nearest_live_above(&node_of(&record(12, 1, Some(11), false, pending())), None);
        assert_eq!(above.map(|record| record.id), Some(TaskId(10)));
    }

    #[test]
    fn an_older_idle_period_sorts_the_expiry_order() {
        let mut state = State::new(false);
        state.mark_idle(ConversationId(1), 100.0);
        state.mark_idle(ConversationId(2), 200.0);
        state.mark_idle(ConversationId(3), 50.0);
        assert_eq!(
            state
                .idle_order
                .iter()
                .map(|(id, at)| (id.0, *at))
                .collect::<Vec<_>>(),
            vec![(3, 50.0), (1, 100.0), (2, 200.0)]
        );
        assert_eq!(state.idle_newest, 200.0);
        state.expire_contexts(160.0, 60.0);
        assert_eq!(
            state.idle_order.keys().map(|id| id.0).collect::<Vec<_>>(),
            vec![2]
        );
        state.expire_contexts(0.0, 0.0);
        assert!(state.idle_order.is_empty());
    }

    #[test]
    fn an_abort_mark_puts_abort_reason_last_and_drops_restarts() {
        let stored: AnyTaskRecord = pi_js::from_value(json!({
            "id": 1, "conversationId": 1, "kind": "work", "version": 1, "input": null,
            "background": false, "abortRequested": true, "abortReason": "restart",
            "state": { "status": "pending", "checkpoint": {} }, "restarts": 2
        }))
        .unwrap();
        let request = with_abort_mark(&stored, None);
        assert_eq!(
            serde_json::to_string(&request).unwrap(),
            r#"{"id":1,"conversationId":1,"kind":"work","version":1,"input":null,"background":false,"abortRequested":true,"state":{"status":"pending","checkpoint":{}}}"#
        );
        let restart = with_abort_mark(&stored, Some(AbortReasonKind::Restart));
        assert!(
            serde_json::to_string(&restart)
                .unwrap()
                .ends_with(r#""checkpoint":{}},"abortReason":"restart"}"#)
        );
        assert!(cancellation_intent(&request));
        assert!(intent_changes(Some(&stored), &request));
        assert!(!intent_changes(Some(&request), &request));
    }

    #[test]
    fn a_running_task_goes_back_to_pending_with_its_restart_count_last() {
        let stored: AnyTaskRecord = pi_js::from_value(json!({
            "id": 1, "conversationId": 1, "kind": "work", "version": 1, "input": null,
            "background": false, "abortRequested": false,
            "state": { "status": "running", "checkpoint": { "phase": "run" }, "wake": { "reason": "time" } },
            "memos": { "a": 1 }
        }))
        .unwrap();
        let mut next = pending_again(&stored);
        with_restarts(&mut next, 1);
        assert_eq!(
            serde_json::to_string(&next).unwrap(),
            r#"{"id":1,"conversationId":1,"kind":"work","version":1,"input":null,"background":false,"abortRequested":false,"state":{"status":"pending","checkpoint":{"phase":"run"},"wake":{"reason":"time"}},"memos":{"a":1},"restarts":1}"#
        );
        let ended = with_state(
            &next,
            TaskState::Terminal {
                outcome: TaskOutcome::Orphaned {
                    reason: "missing_task".into(),
                },
            },
        );
        assert!(ended.memos.is_none() && ended.restarts.is_none());
        assert!(failed_outcome(&ended));
        assert!(!parked(&ended));
    }

    /// A scheduler over a fresh Session whose registry has the built-in tasks and `app.steps`, opened and resumed.
    async fn open_scheduler() -> (Arc<SessionImpl>, Arc<TaskScheduler>) {
        open_scheduler_with(crate::timers::host_timers(None, Arc::new(|_| {})), None).await
    }

    /// `open_scheduler` with the host's timers and `onWake`.
    async fn open_scheduler_with(
        timers: Timers,
        on_wake: Option<OnWake>,
    ) -> (Arc<SessionImpl>, Arc<TaskScheduler>) {
        use crate::harness::harness::tests::STEPS;
        use crate::harness::registry::create_registry;
        use crate::harness::types::{AnyTask, Extension, ToolRegistration};
        use crate::storage::memory::MemoryStorage;

        let registry = create_registry::<ToolRegistration>();
        let mut extension = Extension::new("app");
        extension.tasks = Some(vec![AnyTask::new(STEPS.clone())]);
        registry.install(Arc::new(extension)).unwrap();
        let session = crate::session::session::create_session(Arc::new(MemoryStorage::new()), None);
        // The scheduler is core work: it is made, opened and resumed on the Session's core, as the Harness does.
        let opened = session.clone();
        let scheduler = session
            .core()
            .call(move || {
                async move {
                    let scheduler = new_scheduler(opened, registry, timers, on_wake);
                    scheduler
                        .open(&chord::context::BACKGROUND_CONTEXT)
                        .await
                        .unwrap();
                    scheduler.resume().unwrap();
                    scheduler
                }
                .boxed()
            })
            .await;
        (session, scheduler)
    }

    /// A scheduler over `session` with `registry`, the host's timers and `onWake`, not yet opened.
    fn new_scheduler(
        session: Arc<SessionImpl>,
        registry: Arc<dyn crate::harness::types::Registry<crate::harness::types::ToolRegistration>>,
        timers: Timers,
        on_wake: Option<OnWake>,
    ) -> Arc<TaskScheduler> {
        let models = pi_ai::models::create_models(None);
        let resolve = registry.clone();
        TaskScheduler::new(TaskSchedulerOptions {
            telemetry: None,
            session: session.clone(),
            storage: session.storage(),
            registry: registry.clone(),
            models: Arc::new(move || models.clone() as Arc<dyn Models>),
            agent: Arc::new(move |_id, snapshot, _context| {
                let _ = &resolve;
                async move {
                    Ok(crate::harness::agent::resolve_agent(
                        None,
                        snapshot.as_ref(),
                        &crate::harness::agent::resolve_settings(None),
                        &|_, _| {},
                    ))
                }
                .boxed()
            }),
            settings: Arc::new(|| crate::harness::agent::resolve_settings(None)),
            env: Arc::new(|_id, _context| async { Ok(None) }.boxed()),
            now: Arc::new(|| 1.0),
            on_wake,
            timers,
            write_at_close: Arc::new(|_writes| async { Ok(()) }.boxed()),
            report: Arc::new(|_, _, _| {}),
            limits_restarts: Arc::new(|_| false),
            keeps_abandoned: Arc::new(|_| false),
            gated: Arc::new(|_| false),
            settle_outcome: Arc::new(|_, _, _| async { Ok(()) }.boxed()),
            withdraw_inputs: Arc::new(|_, _| async { Ok(()) }.boxed()),
            conversation: Arc::new(|_, _, _| async { Ok(None) }.boxed()),
            context: chord::context::BACKGROUND_CONTEXT.clone(),
            read_only: None,
        })
    }

    /// Create an `app.steps` task with `input` on a new root conversation.
    async fn create_steps(session: &SessionImpl, input: JsonValue) -> TaskId {
        use crate::harness::harness::tests::STEPS;
        use crate::types::{TaskOptions, TaskOwnership};

        session
            .commit_with(
                Box::new(move |tx| {
                    async move {
                        if tx
                            .conversation(crate::types::ROOT_CONVERSATION_ID)
                            .await?
                            .is_none()
                        {
                            tx.create_root_conversation().await?;
                        }
                        let mut options = TaskOptions::new(TaskOwnership::Conversation);
                        options.conversation_id = Some(crate::types::ROOT_CONVERSATION_ID);
                        crate::types::Tx::create_task(tx, &*STEPS, input, options).await
                    }
                    .boxed()
                }),
                &chord::context::BACKGROUND_CONTEXT,
                None,
                None,
            )
            .await
            .unwrap()
    }

    /// Host timers that fire every timer at once, before the host call returns: a timer for a time already passed that
    /// fires before the scheduler that armed it stores the timer. Counts the timers armed and fired.
    ///
    /// The timer fires on the thread that arms it, the core: a host timer that fires on another thread enters the core
    /// through its inbox, so it runs once the scheduler is done arming, and a host that waited for it there would wait
    /// forever.
    fn firing_timers() -> (Timers, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::AtomicUsize;

        let fired = Arc::new(AtomicUsize::new(0));
        let set_timer: crate::types::SetTimer = {
            let fired = fired.clone();
            Arc::new(move |callback, _delay_ms, _options| {
                callback();
                fired.fetch_add(1, Ordering::SeqCst);
                Ok(Some(Box::new(|| {}) as Disarm))
            })
        };
        (
            crate::timers::host_timers(Some(set_timer), Arc::new(|_| {})),
            fired,
        )
    }

    /// Run `test` with `scheduler` on the core of the Session `scheduler` runs over, as the Harness's own calls run.
    async fn on_core<F>(
        session: &SessionImpl,
        scheduler: Arc<TaskScheduler>,
        test: impl FnOnce(Arc<TaskScheduler>) -> F + Send + 'static,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        session.core().call(move || test(scheduler).boxed()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wake_timer_that_fires_before_it_is_kept_does_not_stop_the_next_wake() {
        let (timers, fired) = firing_timers();
        // An `onWake` leaves the built-in timer to the test: the scheduler's own wakes never arm it.
        let (session, scheduler) = open_scheduler_with(timers, Some(Arc::new(|_| Ok(())))).await;
        on_core(&session, scheduler, move |scheduler| async move {
            // Each wake is for the same time, already passed: a wake whose timer is still kept is not armed again, so
            // a fired timer kept as armed would stop every later wake for its time, and the task due then would never
            // wake.
            for armed in 1..=20 {
                scheduler.arm_timer(Some(0.5));
                assert_eq!(fired.load(Ordering::SeqCst), armed);
                assert!(scheduler.with_state(|state| state.timer.is_none()));
            }
            scheduler.join().await.unwrap();
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_expiry_timer_that_fires_before_it_is_kept_does_not_stop_the_next_expiry() {
        let (timers, fired) = firing_timers();
        let (session, scheduler) = open_scheduler_with(timers, None).await;
        on_core(&session, scheduler, move |scheduler| async move {
            let idle_since = 1.0 - scheduler.context_retention_ms() - 1.0;
            for armed in 1..=20 {
                scheduler.with_state(|state| state.mark_idle(ConversationId(7), idle_since));
                scheduler.schedule_expiry();
                assert_eq!(fired.load(Ordering::SeqCst), armed);
                assert!(
                    scheduler.with_state(|state| {
                        state.expiry.is_none() && state.idle_order.is_empty()
                    })
                );
            }
            scheduler.join().await.unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn runs_a_task_through_the_runtime_with_commits_in_call_order() {
        let (session, scheduler) = open_scheduler().await;
        let id = create_steps(&session, json!({ "n": 2 })).await;
        let settled = session
            .core()
            .call({
                let scheduler = scheduler.clone();
                move || scheduler.wait_for_task(id, &chord::context::BACKGROUND_CONTEXT)
            })
            .await
            .unwrap();
        assert_eq!(
            pi_js::stringify(&serde_json::to_value(&settled.state).unwrap()),
            r#"{"status":"terminal","outcome":{"status":"completed","result":{"n":2}}}"#
        );
        let entries = session
            .read_on_line(move |storage| {
                async move {
                    storage
                        .scan_entries(
                            &crate::types::EntryQuery {
                                conversation_id: crate::types::ROOT_CONVERSATION_ID,
                                min_entry_id: None,
                                max_entry_id: None,
                                order: Some(crate::types::ScanOrder::Ascending),
                            },
                            10,
                            None,
                            &chord::context::BACKGROUND_CONTEXT,
                        )
                        .await
                }
                .boxed()
            })
            .await
            .unwrap();
        let texts: Vec<String> = entries
            .items
            .iter()
            .map(|entry| pi_js::stringify(&serde_json::to_value(entry).unwrap()))
            .collect();
        assert_eq!(
            texts,
            vec![
                format!(
                    r#"{{"kind":"app.step","data":"first","id":3,"conversationId":1,"byTaskId":{id}}}"#
                ),
                format!(
                    r#"{{"kind":"app.step","data":"second","id":4,"conversationId":1,"byTaskId":{id}}}"#
                ),
            ]
        );
        on_core(&session, scheduler, |scheduler| async move {
            scheduler.join().await.unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn blocked_subjects_without_a_definition_are_missing_their_task() {
        let (session, scheduler) = open_scheduler().await;
        let id = create_steps(&session, json!({ "n": 1 })).await;
        on_core(&session, scheduler, move |scheduler| async move {
            let settled = scheduler
                .wait_for_task(id, &chord::context::BACKGROUND_CONTEXT)
                .await
                .unwrap();
            let mut record: TaskRecord = settled;
            assert_eq!(scheduler.blocked_reason(&blocked_subject(&record)), None);
            record.state = pi_js::from_value(pending()).unwrap();
            assert_eq!(scheduler.blocked_reason(&blocked_subject(&record)), None);
            record.kind = "app.unknown".to_owned();
            let subject = blocked_subject(&record);
            assert_eq!(
                (
                    subject.id,
                    subject.kind.as_str(),
                    subject.version,
                    subject.status
                ),
                (id, "app.unknown", 1, TaskStatus::Pending)
            );
            assert_eq!(
                scheduler.blocked_reason(&subject),
                Some(BlockedReason::MissingTask)
            );
            record.abort_requested = true;
            assert_eq!(scheduler.blocked_reason(&blocked_subject(&record)), None);
            scheduler.join().await.unwrap();
        })
        .await;
    }

    /// The run in TypeScript at the pin: `app.steps` as harness.rs's tests define it, under a telemetry context whose
    /// phase duration histogram throws, once per input of `INPUTS`.
    const THROWING_DURATION_SCRIPT: &str = r#"(async () => {
        const { createModels } = await import("@earendil-works/pi-ai");
        const { createRegistry, defineExtension, defineTask, Harness, MemoryStorage } = await import("@earendil-works/pi-durable");
        const { InMemoryTelemetryContext } = await import("@earendil-works/pi-telemetry");
        const { BACKGROUND_CONTEXT: context } = await import("@earendil-works/chord/context");
        const Steps = defineTask({
            name: "app.steps", version: 1, initial: (input) => ({ phase: input.phase ?? "start" }),
            phases: {
                start: async (task, runtime, ctx) => {
                    const conversation = runtime.conversationId;
                    await runtime.commit(async (tx) => {
                        await tx.appendEntry(conversation, { kind: "app.step", data: "first" });
                    }, ctx);
                    await runtime.commit(async (tx) => {
                        await tx.appendEntry(conversation, { kind: "app.step", data: "second" });
                        return { status: "running", checkpoint: { phase: "next" } };
                    }, ctx);
                },
                next: (task, runtime, ctx) =>
                    runtime.commit(() => ({ status: "terminal", outcome: { status: "completed", result: task.input } }), ctx),
            },
            abort: async (task, runtime, ctx) => {
                await runtime.commit(() => ({ status: "terminal", outcome: { status: "aborted" } }), ctx);
            },
        });
        const out = [];
        for (const input of INPUTS) {
            const telemetry = new InMemoryTelemetryContext();
            const metrics = {
                counter: (name, options) => telemetry.counter(name, options),
                upDownCounter: (name, options) => telemetry.upDownCounter(name, options),
                histogram: (name, options) => {
                    const inner = telemetry.histogram(name, options);
                    return {
                        record(value, attributes, ctx) {
                            if (name === "pi.durable.phase.duration") throw new Error("metrics down");
                            inner.record(value, attributes, ctx);
                        },
                    };
                },
            };
            const tracing = { ...telemetry, startSpan: telemetry.startSpan.bind(telemetry), metrics };
            const registry = createRegistry();
            registry.install(defineExtension({ name: "app", tasks: [Steps] }));
            const reports = [];
            const harness = await Harness.open(new MemoryStorage(), {
                models: createModels(), registry, telemetry: tracing,
                onReport: ({ error, ...info }) => reports.push({ ...info, error: error.message }),
            }, context);
            const root = await harness.root(context);
            const id = await root.commit(
                (tx) => tx.createTask(Steps, input, { ownership: { kind: "conversation" } }), context);
            const settled = await harness.waitForTask(id, context);
            await harness.waitForIdle(context);
            await new Promise((resolve) => setTimeout(resolve, 20));
            out.push({
                state: settled.state,
                reports,
                spans: telemetry.getSpans().filter((span) => span.name === "pi.durable.phase").map((span) => ({
                    settled: span.settled, status: span.status, attributes: span.attributes,
                })),
                durations: telemetry.getMetrics().filter((metric) => metric.name === "pi.durable.phase.duration").length,
            });
            await harness.close(context);
        }
        return JSON.parse(JSON.stringify(out));
    })()"#;

    /// The in-memory recorder with metrics whose phase duration histogram throws: upstream's
    /// `{ ...telemetry, startSpan, metrics }`.
    struct ThrowingDuration {
        inner: Arc<pi_telemetry::InMemoryTelemetryContext>,
    }

    impl TelemetryContext for ThrowingDuration {
        fn metrics(&self) -> Option<Arc<dyn pi_telemetry::metrics::TelemetryMetrics>> {
            Some(Arc::new(ThrowingDurationMetrics {
                inner: self.inner.clone(),
            }))
        }

        fn propagation(&self) -> Option<Arc<dyn pi_telemetry::TelemetryPropagation>> {
            self.inner.propagation()
        }

        fn start_span_dyn<'a>(
            &'a self,
            options: pi_telemetry::SpanOptions,
            callback: pi_telemetry::SpanCallback<'a>,
        ) -> BoxFuture<'a, ()> {
            self.inner.start_span_dyn(options, callback)
        }
    }

    struct ThrowingDurationMetrics {
        inner: Arc<pi_telemetry::InMemoryTelemetryContext>,
    }

    impl pi_telemetry::metrics::TelemetryMetrics for ThrowingDurationMetrics {
        fn counter(
            &self,
            name: &str,
            options: Option<&pi_telemetry::InstrumentOptions>,
        ) -> Arc<dyn pi_telemetry::TelemetryCounter> {
            self.inner.counter(name, options)
        }

        fn up_down_counter(
            &self,
            name: &str,
            options: Option<&pi_telemetry::InstrumentOptions>,
        ) -> Arc<dyn TelemetryUpDownCounter> {
            self.inner.up_down_counter(name, options)
        }

        fn histogram(
            &self,
            name: &str,
            options: Option<&pi_telemetry::HistogramOptions>,
        ) -> Arc<dyn TelemetryHistogram> {
            Arc::new(ThrowingHistogram {
                name: name.to_owned(),
                inner: self.inner.histogram(name, options),
            })
        }
    }

    struct ThrowingHistogram {
        name: String,
        inner: Arc<dyn TelemetryHistogram>,
    }

    impl TelemetryHistogram for ThrowingHistogram {
        fn record(
            &self,
            value: f64,
            attributes: Option<&SpanAttributes>,
            context: Option<&dyn TelemetryContext>,
        ) -> Result<(), AbortReason> {
            if self.name == "pi.durable.phase.duration" {
                return Err(error("metrics down".to_owned()));
            }
            self.inner.record(value, attributes, context)
        }
    }

    #[tokio::test]
    async fn a_throwing_phase_duration_metric_fails_the_invocation_as_upstream_s_does() {
        use crate::harness::harness::tests::{Opened, create_steps, open_harness_traced};
        use crate::storage::memory::MemoryStorage;
        use chord::context::BACKGROUND_CONTEXT;

        let inputs = json!([{ "phase": "next" }, { "n": 2 }]);
        let script = THROWING_DURATION_SCRIPT.replace("INPUTS", &inputs.to_string());
        let expected = pi_oracle::Oracle::shared()
            .call("", "eval", &[JsonValue::String(script)])
            .unwrap();
        let mut actual = Vec::new();
        for input in inputs.as_array().unwrap() {
            let telemetry = pi_telemetry::InMemoryTelemetryContext::new();
            let Opened {
                harness, reports, ..
            } = open_harness_traced(
                Arc::new(MemoryStorage::new()),
                Vec::new(),
                None,
                Some(Arc::new(ThrowingDuration {
                    inner: telemetry.clone(),
                })),
            )
            .await;
            let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
            let id = create_steps(root.as_ref(), input.clone()).await;
            let settled = harness
                .wait_for_task(id, &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            harness.wait_for_idle(&BACKGROUND_CONTEXT).await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let reports: Vec<JsonValue> = reports
                .lock()
                .iter()
                .map(|report| {
                    let mut value = serde_json::to_value(&report.info).unwrap();
                    value["error"] = json!(error_message(&report.error));
                    value
                })
                .collect();
            let spans: Vec<JsonValue> = telemetry
                .get_spans()
                .iter()
                .filter(|span| span.name == "pi.durable.phase")
                .map(|span| {
                    json!({
                        "settled": span.settled,
                        "status": span.status,
                        "attributes": span.attributes,
                    })
                })
                .collect();
            let durations = telemetry
                .get_metrics()
                .iter()
                .filter(|metric| metric.name == "pi.durable.phase.duration")
                .count();
            actual.push(json!({
                "state": settled.state,
                "reports": reports,
                "spans": spans,
                "durations": durations,
            }));
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }
        // Numbers as JavaScript writes them, so 7.0 and 7 compare equal.
        let js = |value: &JsonValue| {
            serde_json::from_str::<JsonValue>(&pi_js::stringify(value)).unwrap()
        };
        pretty_assertions::assert_eq!(js(&JsonValue::Array(actual)), js(&expected));
    }
}
