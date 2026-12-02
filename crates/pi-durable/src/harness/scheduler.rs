//! Port of packages/durable/src/harness/scheduler.ts at upstream 0b251093e.
//!
//! Task durable-harness-scheduler-1 ported the file's first part: its types, `blockedSubject`, and the class from its
//! fields through `#countActive`, just past the end of the class's "Ownership" section (upstream lines 1 to 1801), plus the
//! module functions after the class that this part calls (`withAbortMark`, `cancellationIntent`, `intentChanges`,
//! `failedOutcome`, `parentOf`, `nodeOf`, `overlayOf`, `addTo`, `deleteFrom`, `withState`, `parked`, `pendingAgain`)
//! and the report infos. It stopped before `#failSession`.
//!
//! Not ported: `#failSession` through `#watchDoc`, the scheduling, invocation and runtime part of the class: task
//! durable-harness-scheduler-2 (their stubs below are `todo!()`).
//! Not ported: `indexSizes`, `idleState`, `inspect`, `closeSignal`, `endedByCrashes`, and the module functions after
//! `pendingAgain`'s neighbours that only the second part calls (`installerOf`, `reportTask`, `recordTask`,
//! `interruptionOf`, `memoOf`, `sessionMethod`, `missingMigration`, `erased`, `endedError`, `progressed`,
//! `outdatedReason`, `canReserve`, `validateSleep`, `asleep`, `reserved`, `jsonEqual`): task
//! durable-harness-scheduler-2.
//! Not ported: the test that two `TaskRuntime::commit` calls polled in reverse order run in call order: it needs the
//! runtime (`#runtime`), task durable-harness-scheduler-2. `TaskRuntime::commit` (types.rs) already has the shape.
//!
//! Deviations from upstream:
//! - The scheduler lives in an `Arc` (`TaskScheduler::new` returns one); its mutable fields are [`State`], behind a
//!   mutex that is never held across an await or a call out of the scheduler. What upstream does at once inside a
//!   method that changes state and calls out (`queueMicrotask`, `readOnLine` for the sweep, `onJobEnd` for a pin, the
//!   active task metric) is collected in [`Effects`] and run as soon as the mutex is released, in the same synchronous
//!   span, before anything else runs on the line.
//! - `queueMicrotask` is `tokio::spawn` on the current runtime, as the Session does.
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
//!   order (`shift_remove`).
//! - Records the scheduler rewrites keep upstream's key order through `TaskRecord::key_order` (`with_abort_mark`
//!   moves `abortReason` last, a new `restarts` goes last).

#![allow(unused_variables)]

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::ControlFlow;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, OnceLock, Weak};

use chord::context::{Context, await_with_context};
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
    AttributeValue, NOOP_TELEMETRY_CONTEXT, NOOP_TELEMETRY_METRICS, SpanAttributes,
    TelemetryCarrier, TelemetryContext, TelemetryHistogram, TelemetryUpDownCounter,
    create_typed_metrics,
};
use serde::{Deserialize, Serialize};

use crate::env::ExecutionEnv;
use crate::errors::ReadOnlySession;
use crate::harness::context::{ContextRange, advance_range};
use crate::harness::telemetry::DURABLE_TELEMETRY_SCHEMA;
use crate::harness::types::{
    AbortTaskResult, Agent, AnyTask, ConversationHandle, OnWake, RegistryReader, RegistrySnapshot,
    Scheduling, Settings, SettledTask, TaskInspection, Wake,
};
use crate::harness::util::{Waiters, closed_error, scan_all};
use crate::session::keys::{INTENT_KEY, ROOTS_KEY, conversation_key, owned_key, task_key};
use crate::session::session::{CommitWithFn, ObservedCommit, SessionImpl};
use crate::session::transaction::Transaction;
use crate::timers::Timers;
use crate::types::{
    AbortReasonKind, CommitChange, ConversationId, ConversationRecord, Detach, Disarm,
    DocumentWatch, EntryRecord, HostCallback, KeyOrder, Memos, ReportInfo, StorageWrite,
    SubmissionQuery, SubmissionStatus, SubmissionType, TableCommitChange, TaskId, TaskOutcome,
    TaskQuery, TaskRecord, TaskState, TaskStatus, WakeReason,
};

type AnyTaskRecord = TaskRecord<JsonValue, JsonValue, JsonValue>;

/// `{ phase, attempt? }`: the checkpoint shape every phase-driven task stores.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[allow(dead_code, reason = "read by the scheduler's second part")]
struct Checkpoint {
    phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    attempt: Option<f64>,
}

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

#[allow(dead_code, reason = "built by the scheduler's second part")]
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
#[allow(dead_code, reason = "built by the scheduler's second part")]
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
#[allow(dead_code, reason = "built by the scheduler's second part")]
enum InvocationMode {
    Run,
    Abort,
}

/// One in-memory execution of a task in run or abort mode.
#[allow(dead_code, reason = "built by the scheduler's second part")]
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
#[allow(dead_code, reason = "used by the scheduler's second part")]
struct InvocationState {
    links: Option<Vec<TelemetryCarrier>>,
    /// Context passed to handlers; cancelled by `controller`.
    context: Context,
    /// Keeps the terminal state available after it leaves the live index. Released when the invocation finishes.
    record: Option<Arc<AnyTaskRecord>>,
    fault: Option<TaskOutcome>,
    /// Watches acquired through the runtime; stopped at invocation end.
    watches: Vec<DocumentWatch>,
    /// Timers armed through the runtime; disarmed at invocation end.
    timers: Vec<Disarm>,
    ended: bool,
}

/// What a runtime reads for the phase handler it serves: the phase's snapshot and task, and its lazily resolved agent.
#[allow(dead_code, reason = "used by the scheduler's second part")]
struct Phase {
    snapshot: Arc<dyn Fn() -> Arc<dyn RegistrySnapshot> + Send + Sync>,
    task: Arc<dyn Fn() -> AnyTask + Send + Sync>,
    agent: Mutex<Option<SharedAgent>>,
}

/// A phase's agent, resolved once and shared by every use in the phase.
type SharedAgent = Shared<BoxFuture<'static, Result<Arc<Agent>, AbortReason>>>;

#[allow(dead_code, reason = "used by the scheduler's second part")]
struct Reservation {
    invocation: Arc<Invocation>,
    task: AnyTask,
    snapshot: Arc<dyn RegistrySnapshot>,
    /// Registry publications seen when `snapshot` was taken (`#publications`).
    publication: u64,
}

/// Replacement definition already reported as unable to take over, per invocation.
#[allow(dead_code, reason = "used by the scheduler's second part")]
type ReportedTask = Option<Option<AnyTask>>;

/// Outcome of the phase that just returned, judged by the next step.
#[allow(dead_code, reason = "used by the scheduler's second part")]
struct PhaseResult {
    checkpoint: Checkpoint,
    failure: Option<AbortReason>,
}

/// Step decision, made in a decision region: continue with the next phase, end the invocation, or end it by writing
/// `faulted`. Upstream's constants `CONTINUE`, `PROGRESS`, `END` and `CASCADE` are the variants without data.
#[allow(dead_code, reason = "used by the scheduler's second part")]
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
    tasks: IndexMap<TaskId, Arc<AnyTaskRecord>>,
    edges: HashMap<ConversationId, Option<TaskId>>,
    /// Links to the staged tasks `#below` does not list, by parent node, for walks down; built at first use.
    links: OnceLock<HashMap<Node, IndexSet<Node>>>,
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
#[allow(dead_code, reason = "used by the scheduler's second part")]
struct ReservationPlan {
    dropped: Vec<TaskId>,
    cascade: bool,
    ready: Vec<(Arc<AnyTaskRecord>, Option<Woke>)>,
}

/// How a reservation in run mode ends a wait or a sleep: its wake, and the signal memos it marks consumed or expired.
#[allow(dead_code, reason = "used by the scheduler's second part")]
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
#[allow(dead_code, reason = "filled by the scheduler's second part")]
struct KeptContext {
    range: ContextRange,
    idle_since: Option<f64>,
    expires_at: Option<f64>,
}

/// An armed timer and when it fires (`#expiry`, `#timer`).
struct ArmedTimer {
    at: f64,
    disarm: Disarm,
}

/// A migration that failed, and the definition it failed under.
#[allow(dead_code, reason = "filled by the scheduler's second part")]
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
#[allow(dead_code, reason = "fields the scheduler's second part reads")]
struct State {
    read_only: bool,
    resumed: IndexSet<TaskId>,
    live: IndexMap<TaskId, Arc<AnyTaskRecord>>,
    /// Context range last read through a task runtime, per conversation: a later read, by any of its tasks, scans
    /// only newer entries. `idle_since` is the Harness time it was first seen idle. Derived and never persisted;
    /// dropped at the first idle check after `settings.contextRetentionMs` of idleness, and at close.
    contexts: IndexMap<ConversationId, KeptContext>,
    /// The idle kept contexts by `idle_since`, oldest first: the expiry order, so neither an expiry nor finding the
    /// next one scans `contexts`. Kept sorted also when the Harness clock goes back (see `mark_idle`).
    idle_order: IndexMap<ConversationId, f64>,
    /// The newest `idle_since` in `idle_order`.
    idle_newest: f64,
    /// A chain load resolved what `idle()` treats as unknown for a live task whose chain is not loaded, which can make
    /// a scope idle without a task change below it; the next idle check then covers every scope.
    unknowns_changed: bool,
    /// Idle checks that covered every scope, for `idle_state`.
    full_idle_checks: usize,
    expiry: Option<ArmedTimer>,
    invocations: IndexMap<TaskId, Arc<Invocation>>,
    task_waiters: Waiters<TaskId, SettledTask>,
    /// Keyed by conversation; `None` waits for every ownerless conversation.
    idle_waiters: Waiters<Option<ConversationId>, ()>,
    /// Migration failures by task, with the definition they failed under; cleared when the registry changes.
    failed_migrations: IndexMap<TaskId, FailedMigration>,
    /// Owner task of each known conversation, `None` when ownerless.
    edges: HashMap<ConversationId, Option<TaskId>>,
    /// Ownership fields of known terminal tasks.
    settled: IndexMap<TaskId, TaskNode>,
    /// Ended tasks and conversations found unneeded, dropped by `sweep()` at the end of the commit's publication
    /// unless needed again by then: a chain load installs nodes before the work below them is listed.
    drop_queue: IndexSet<Node>,
    /// The tree downward around live work: each node's child nodes that are live tasks or have nodes listed below
    /// them. A conversation's parent is its owner task; ownerless ones with work are in `roots`.
    below: HashMap<Node, IndexSet<Node>>,
    roots: IndexSet<ConversationId>,
    /// Known tasks whose chain above is not loaded yet.
    unloaded: IndexSet<TaskId>,
    /// Live tasks with cancellation intent.
    intent: IndexSet<TaskId>,
    /// Live tasks that are not `completing`, the candidates of a reservation pass; ones found waiting leave it. A
    /// pass takes the set while it plans, so a task made a candidate meanwhile is not dropped by its stale decision.
    runnable: IndexSet<TaskId>,
    /// `completing` tasks the next finalize pass checks: those that started holding, and holders of ended work. A
    /// pass takes them before it plans, so a check asked for meanwhile stays for the next pass.
    finalize_checks: IndexSet<TaskId>,
    /// Waiting tasks by each task in their `on`.
    waiters: HashMap<TaskId, IndexSet<TaskId>>,
    /// `failFast` waiters the next reconcile checks for a failed task in `on`: at open, when they start waiting, and
    /// when one of their tasks fails.
    fail_fast_checks: IndexSet<TaskId>,
    /// Live tasks with `abandonOnRestart` found at open, from an earlier Harness. The first reservation pass
    /// abort-marks them with reason `restart`, so nothing of them or below them runs a phase again.
    abandoned: IndexSet<TaskId>,
    /// Live sleeping tasks.
    sleeping: IndexSet<TaskId>,
    /// Registry publications seen.
    publications: u64,
    /// Sleeping calls parked at a gate that a registry publication or open woke.
    gate_wakes: IndexSet<TaskId>,
    timer: Option<ArmedTimer>,
    last_wake: Option<Wake>,
    wake_scheduled: bool,
    blocked_listeners: IndexMap<u64, Arc<dyn Fn() + Send + Sync>>,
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
    cascade_pending: bool,
    unsubscribe_registry: Option<Detach>,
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
#[allow(dead_code, reason = "fields the scheduler's second part reads")]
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

/// What a panic, a throw of a host callback here, reports.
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
            tokio::spawn(async move { this.reconcile().await });
        }
        for invocation in aborts {
            tokio::spawn(async move { invocation.controller.abort(None) });
        }
    }

    fn closing(&self) -> bool {
        self.state.lock().closing
    }

    /// Load live tasks and change surviving `running` tasks back to `pending`, counting the restart. Dispatches
    /// nothing; a task cut off `settings.restartLimit` times ends when it is next reserved. Read-only, it only loads
    /// them: a `running` task stays as committed, running in another process.
    pub async fn open(&self, context: &Context) -> Result<(), AbortReason> {
        let weak = self.weak.clone();
        self.session
            .follow_commits(Arc::new(move |publication, _context| {
                if let Some(this) = weak.upgrade() {
                    this.observe(publication);
                }
                Ok(())
            }))?;
        let weak = self.weak.clone();
        self.session.try_subscribe_close(Arc::new(move || {
            if let Some(this) = weak.upgrade() {
                this.seal();
            }
        }))?;
        let weak = self.weak.clone();
        let unsubscribe = self.registry.subscribe(Arc::new(move || {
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
        }));
        self.with_state(|state| state.unsubscribe_registry = Some(unsubscribe));
        let this = self.arc();
        self.session
            .commit_with(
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
            )
            .await?;
        if self.read_only {
            return Ok(());
        }
        // Derive abort marks a crash left unapplied below cancelled owners, and finalize held outcomes.
        self.with_state(|state| {
            state.cascade_pending = true;
            state.schedule_reconcile();
        });
        self.schedule_wake();
        Ok(())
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
    pub fn subscribe_blocked(&self, listener: Arc<dyn Fn() + Send + Sync>) -> Detach {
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
    /// `keep_restart`, as for an owner's own cleanup, such a task keeps its mark and waits on.
    pub async fn abort(
        &self,
        id: TaskId,
        context: &Context,
        keep_restart: bool,
    ) -> Result<AbortTaskResult, AbortReason> {
        let this = self.arc();
        let marked: Marked = self
            .session
            .commit_with(
                change(move |tx| {
                    async move {
                        let Some(current) = tx.task(id).await? else {
                            return Err(error(format!("Task {id} does not exist")));
                        };
                        if matches!(current.state, TaskState::Terminal { .. }) {
                            return Ok((AbortTaskResult::Terminal, None));
                        }
                        let current = Arc::new(current);
                        let invocation =
                            this.with_state(|state| state.invocations.get(&id).cloned());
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
            )
            .await?;
        let (result, run) = marked;
        // The commit listener signalled the run; join it. A run that ignores its signal can outlive a failed Session,
        // which ends the wait instead.
        if let Some(run) = run {
            let done = run.done.clone();
            let failed = self.session.failed();
            await_with_context(
                async move {
                    futures::future::select(done, failed).await;
                    Ok::<(), AbortReason>(())
                },
                context,
            )
            .await?;
        }
        Ok(result)
    }

    pub async fn wait_for_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> Result<SettledTask, AbortReason> {
        // Check and register on the line so no terminal publication falls between them.
        let this = self.arc();
        let waiter_context = context.clone();
        let found: BoxFuture<'static, Result<SettledTask, AbortReason>> = self
            .session
            .read_on_line(move |storage| {
                async move {
                    if this.closing() {
                        return Err(closed_error(this.session.failure().as_ref()));
                    }
                    if this
                        .region(|state| state.live_record(id).is_some(), false)
                        .await?
                    {
                        let wait =
                            this.with_state(|state| state.task_waiters.add(id, &waiter_context));
                        return Ok(wait.boxed());
                    }
                    let Some(record) = storage.task(id, &waiter_context).await? else {
                        return Err(error(format!("Task {id} does not exist")));
                    };
                    Ok(futures::future::ready(Ok(record)).boxed())
                }
                .boxed()
            })
            .await?;
        found.await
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
    /// crosses background boundaries, and the wait also covers every task it reached.
    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        background: bool,
        context: &Context,
    ) -> Result<(), AbortReason> {
        let this = self.arc();
        let reached: Vec<TaskId> = self
            .session
            .commit_with(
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
            )
            .await?;
        if background {
            for id in reached {
                self.wait_for_task(id, context).await?;
            }
        }
        self.wait_for_idle(Some(conversation_id), context).await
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
        let now = (self.now)();
        let (changed, dirty) = self.with_state(|state| {
            state.advance_contexts(changes, now);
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

    /// Extend each kept context range with the entries a stored commit appended to its conversation, so a later read
    /// needs no Storage scan. Entries are published in ID order.
    fn advance_contexts(&mut self, changes: &[CommitChange], now: f64) {
        if self.contexts.is_empty() {
            return;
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
        let Some(appended) = appended else { return };
        for (conversation_id, entries) in appended {
            let kept = &self.contexts[&conversation_id];
            // An idle range past its retention is dropped here too: entry-only commits do not run `settle_idle()`, and
            // a host may decline the expiry timer. `expires_at` was fixed when it went idle, so no settings are read
            // here.
            if kept.idle_since.is_some() && kept.expires_at.is_some_and(|at| at <= now) {
                self.drop_context(conversation_id);
                continue;
            }
            match advance_range(&kept.range, &entries) {
                None => self.drop_context(conversation_id),
                Some(range) => {
                    if let Some(kept) = self.contexts.get_mut(&conversation_id) {
                        kept.range = range;
                    }
                }
            }
        }
    }
}

impl TaskScheduler {
    /// `settings.contextRetentionMs`. Upstream reads 0 when the host's settings throw; they cannot here.
    fn context_retention_ms(&self) -> f64 {
        (self.settings)().context_retention_ms
    }

    /// After task changes below the conversations in `scopes` (every conversation when `None`): resolve their idle
    /// waiters and the Harness-wide ones, drop the kept contexts whose idle period passed the retention, then start or
    /// end the idle periods of the kept contexts in `scopes`. A task change can change the idleness only of the
    /// conversations above it, so no check visits every conversation.
    fn settle_idle(&self, scopes: Option<IndexSet<ConversationId>>) {
        let now = (self.now)();
        let retention = self.context_retention_ms();
        self.with_state(|state| {
            let all = scopes.is_none() || state.unknowns_changed;
            state.unknowns_changed = false;
            if all {
                state.full_idle_checks += 1;
            }
            state.resolve_idle_waiters(if all { None } else { scopes.as_ref() });
            // Expired first: a context past its retention is dropped even when the same commit makes it busy again.
            state.expire_contexts(now, retention);
            let ids: Vec<ConversationId> = match (&scopes, all) {
                (Some(scopes), false) => scopes.iter().copied().collect(),
                _ => state.contexts.keys().copied().collect(),
            };
            for conversation_id in ids {
                let Some(kept) = state.contexts.get(&conversation_id) else {
                    continue;
                };
                let idle_since = kept.idle_since;
                if !state.inactive(conversation_id) {
                    if idle_since.is_none() {
                        continue;
                    }
                    if let Some(kept) = state.contexts.get_mut(&conversation_id) {
                        kept.idle_since = None;
                    }
                    state.idle_order.shift_remove(&conversation_id);
                } else if retention <= 0.0 {
                    state.drop_context(conversation_id);
                } else if idle_since.is_none() {
                    if let Some(kept) = state.contexts.get_mut(&conversation_id) {
                        kept.idle_since = Some(now);
                        kept.expires_at = Some(now + retention);
                    }
                    state.mark_idle(conversation_id, now);
                }
            }
        });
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
            .last()
            .map(|(_, since)| since)
            .expect("the order holds the context just marked");
    }

    /// Forget a kept context, idle or not, and its place in the expiry order.
    fn drop_context(&mut self, conversation_id: ConversationId) {
        self.contexts.shift_remove(&conversation_id);
        self.idle_order.shift_remove(&conversation_id);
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
        let weak = self.weak.clone();
        let disarm = self.timers.background(
            Box::new(move || {
                let Some(this) = weak.upgrade() else { return };
                this.with_state(|state| state.expiry = None);
                let now = (this.now)();
                let retention = this.context_retention_ms();
                this.with_state(|state| state.expire_contexts(now, retention));
                this.schedule_expiry();
            }),
            at - (self.now)(),
        );
        if let Some(disarm) = disarm {
            self.with_state(|state| state.expiry = Some(ArmedTimer { at, disarm }));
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
        let marks = self.marks().await?;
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
        self.finalize(tx).await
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
    async fn load_scopes(&self, queued: bool) -> Result<Vec<ConversationId>, AbortReason> {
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
        for node in queue {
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
                        self.settled.shift_remove(&id);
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
    async fn region<T>(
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
            if gates.is_empty() {
                return Ok(result);
            }
            futures::future::try_join_all(gates).await?;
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
                for waiter in waiters.clone() {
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
    fn links<'o>(&self, overlay: &'o Overlay) -> &'o HashMap<Node, IndexSet<Node>> {
        overlay.links.get_or_init(|| {
            let mut links: HashMap<Node, IndexSet<Node>> = HashMap::new();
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
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| {
            self.active_metric.add(delta, Some(&attributes));
        })) {
            (self.report)(panic_reason(panic), TELEMETRY, None);
        }
    }
}

// ─── Second part: durable-harness-scheduler-2 ──────────────────────────────

impl TaskScheduler {
    /// Fail the Session, which reports it, for a throw in one of the scheduler's own commits; ignored once closing.
    fn fail_session(&self, error: AbortReason, context: Option<&Context>) {
        todo!("durable-harness-scheduler-2")
    }

    /// Close listener: runs synchronously once admission is sealed, before `join()`, or when the Session fails.
    fn seal(&self) {
        todo!("durable-harness-scheduler-2")
    }

    /// Recompute the wake in a microtask the line never waits for.
    fn schedule_wake(&self) {
        todo!("durable-harness-scheduler-2")
    }

    /// Wake a call parked at a gate, so its gates are asked again.
    fn wake_gate(&self, record: &AnyTaskRecord) {
        todo!("durable-harness-scheduler-2")
    }

    fn wake_due(&self) {
        todo!("durable-harness-scheduler-2")
    }

    fn notify_blocked(&self) {
        todo!("durable-harness-scheduler-2")
    }

    fn kick(&self) {
        todo!("durable-harness-scheduler-2")
    }

    fn resolve(
        &self,
        record: &Arc<AnyTaskRecord>,
        snapshot: Arc<dyn RegistrySnapshot>,
    ) -> Resolution {
        todo!("durable-harness-scheduler-2")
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
        todo!("durable-harness-scheduler-2")
    }

    /// On the line: wait until every commit admitted before is published.
    async fn published(&self) -> Result<(), AbortReason> {
        todo!("durable-harness-scheduler-2")
    }

    /// Sizes of the ownership indexes, for tests that bound the scheduler's memory.
    pub fn index_sizes(&self) -> IndexSizes {
        todo!("durable-harness-scheduler-2")
    }

    /// The kept contexts' idle state, for tests (a diagnostic, computed on demand).
    pub fn idle_state(&self) -> IdleState {
        todo!("durable-harness-scheduler-2")
    }

    /// Scheduling state and every live task with its derived state, read on the Session line. Runs no task code.
    pub async fn inspect(
        &self,
        snapshot: Arc<dyn RegistrySnapshot>,
    ) -> Result<SchedulerInspection, AbortReason> {
        todo!("durable-harness-scheduler-2")
    }
}

impl State {
    /// A sleeping record that cannot wake yet (`#asleep()`).
    fn asleep(&self, record: &AnyTaskRecord, now: f64) -> bool {
        todo!("durable-harness-scheduler-2")
    }

    /// Live tasks a task waits for before its next invocation (`#waitingOn()`).
    fn waiting_on(&self, record: &AnyTaskRecord, first: bool) -> Vec<TaskId> {
        todo!("durable-harness-scheduler-2")
    }

    /// `#fit()`.
    fn fit(&self, id: TaskId, version: u32, task: Option<AnyTask>) -> Fit {
        todo!("durable-harness-scheduler-2")
    }

    /// `#idle()`.
    fn idle(&self, conversation_id: Option<ConversationId>) -> bool {
        todo!("durable-harness-scheduler-2")
    }

    /// `#inactive()`.
    fn inactive(&self, conversation_id: ConversationId) -> bool {
        todo!("durable-harness-scheduler-2")
    }
}

/// Aborted once the Harness running the task of `task_id` closes, or its Session fails, unlike the runtime's own
/// signal, which an abort mark aborts too: for cleanup a run does after its own abort mark, such as a tool's `cancel`.
/// Upstream keys it by the runtime object; Rust by the invocation's task.
pub fn close_signal(task_id: TaskId) -> AbortSignal {
    todo!("durable-harness-scheduler-2")
}

/// The provider session IDs of the Harness running the task of `task_id` (upstream's `providerSessionsByRuntime`, set
/// where a runtime is created). Upstream keys it by the runtime object; Rust by the invocation's task, as
/// `close_signal()`.
pub fn provider_sessions(task_id: TaskId) -> Arc<Mutex<HashSet<String>>> {
    todo!("durable-harness-scheduler-2")
}

/// `state`, marked as ending its task for crashes (`task_interrupted` with `message`), whatever its outcome.
pub fn ended_by_crashes(state: JsonValue, message: &str) -> JsonValue {
    todo!("durable-harness-scheduler-2")
}

// ─── Module functions ─────────────────────────────────────────────────────

#[allow(dead_code, reason = "reported by the scheduler's second part")]
const REGISTRY: ReportInfo = ReportInfo::HostError {
    callback: HostCallback::Registry,
    task: None,
};
#[allow(dead_code, reason = "reported by the scheduler's second part")]
const SETTINGS: ReportInfo = ReportInfo::HostError {
    callback: HostCallback::Settings,
    task: None,
};
#[allow(dead_code, reason = "reported by the scheduler's second part")]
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

fn add_to<K, V>(map: &mut HashMap<K, IndexSet<V>>, key: K, value: V)
where
    K: Eq + std::hash::Hash,
    V: Eq + std::hash::Hash,
{
    map.entry(key).or_default().insert(value);
}

fn delete_from<K, V>(map: &mut HashMap<K, IndexSet<V>>, key: &K, value: &V)
where
    K: Eq + std::hash::Hash,
    V: Eq + std::hash::Hash,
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
        Arc::new(serde_json::from_value(value).unwrap())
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
            tasks: IndexMap::new(),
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
            tasks: IndexMap::from([(TaskId(20), record(20, 1, Some(10), false, pending()))]),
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
        let stored: AnyTaskRecord = serde_json::from_value(json!({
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
        let stored: AnyTaskRecord = serde_json::from_value(json!({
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
}
