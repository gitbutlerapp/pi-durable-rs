//! Port of packages/durable/src/harness/scheduler.ts at upstream 0b251093e. Task durable-harness-scheduler-1: replace this stub.

// skeleton: filled by durable-harness-scheduler-1
//
#![allow(unused_variables)]

use std::collections::HashSet;
use std::sync::Arc;

use chord::context::Context;
use chord::json::JsonValue;
use futures::future::BoxFuture;
use pi_ai::models::Models;
use pi_js::{AbortReason, AbortSignal};
use serde::{Deserialize, Serialize};

use crate::env::ExecutionEnv;
use crate::harness::types::{
    AbortTaskResult, Agent, ConversationHandle, OnWake, RegistryReader, RegistrySnapshot,
    Scheduling, Settings, SettledTask, TaskInspection, Wake,
};
use crate::timers::Timers;
use crate::types::{
    AbortReasonKind, ConversationId, Detach, ReportInfo, TaskId, TaskOutcome, TaskRecord,
    TaskStatus,
};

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
    todo!()
}

/// Why a task cannot be reserved: no registered definition can take it. Derived from the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockedReason {
    MissingTask,
    TaskTooOld,
    MigrationFailed,
}

/// Terminal outcomes the scheduler writes without running task code: `faulted` or `orphaned`.
pub type SchedulerOutcome = TaskOutcome;

/// An invocation a conversation handle is bound to: its signal, and a check that throws once it ended.
pub trait InvocationBinding: Send + Sync {
    fn signal(&self) -> AbortSignal;
    fn check(&self) -> Result<(), AbortReason>;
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
            Box<dyn FnOnce() -> Vec<crate::types::StorageWrite> + Send>,
        ) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + Sync,
>;

/// `TaskSchedulerOptions.settleOutcome`.
pub type SettleOutcome = Arc<
    dyn for<'a> Fn(
            &'a crate::session::transaction::Transaction,
            &'a TaskRecord,
            SchedulerOutcome,
        ) -> BoxFuture<'a, Result<(), AbortReason>>
        + Send
        + Sync,
>;

/// `TaskSchedulerOptions.withdrawInputs`.
pub type WithdrawInputs = Arc<
    dyn for<'a> Fn(
            &'a crate::session::transaction::Transaction,
            ConversationId,
        ) -> BoxFuture<'a, Result<(), AbortReason>>
        + Send
        + Sync,
>;

pub struct TaskSchedulerOptions {
    pub telemetry: Option<Arc<dyn pi_telemetry::TelemetryContext>>,
    pub session: Arc<crate::session::session::SessionImpl>,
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

/// Durable task scheduler of one Harness (see upstream's class comment for its invariants).
pub struct TaskScheduler {
    pub provider_session_ids: parking_lot::Mutex<HashSet<String>>,
}

impl TaskScheduler {
    pub fn new(options: TaskSchedulerOptions) -> Self {
        todo!()
    }

    /// Load live tasks and change surviving `running` tasks back to `pending`, counting the restart. Dispatches
    /// nothing; a task cut off `settings.restartLimit` times ends when it is next reserved. Read-only, it only loads
    /// them: a `running` task stays as committed, running in another process.
    pub async fn open(&self, context: &Context) -> Result<(), AbortReason> {
        todo!()
    }

    /// Enable scheduling, and make sleeping tasks that are due runnable: a host wakeup, such as an alarm, calls this.
    /// Idempotent; the kick does nothing once closing.
    pub fn resume(&self) -> Result<(), AbortReason> {
        todo!()
    }

    /// Why a live task cannot run here, if it cannot: its definition is missing, too old, or failed to migrate. A
    /// running task, an abort-marked one, and one holding its outcome are never blocked.
    pub fn blocked_reason(&self, record: &BlockedSubject) -> Option<BlockedReason> {
        todo!()
    }

    /// Call `listener` when blocked reasons may have changed without a commit: a registry change or a failed
    /// migration.
    pub fn subscribe_blocked(&self, listener: Arc<dyn Fn() + Send + Sync>) -> Detach {
        todo!()
    }

    /// When the Session next needs a process: `active` while some task can run now or is running, `at` for the
    /// earliest sleep not yet due. Synchronous, from memory; a task whose chain is not loaded yet counts as it would
    /// alone.
    pub fn wake(&self) -> Wake {
        todo!()
    }

    /// Signal every invocation and wait for them, then write the tasks they ran back as `pending` (`writeAtClose`), as
    /// a close is not a crash.
    pub async fn join(&self) -> Result<(), AbortReason> {
        todo!()
    }

    /// Commit an abort mark, or settle a task whose definition cannot take it as `orphaned`. With `keep_restart`, as
    /// for an owner's own cleanup, a restart-marked task keeps its mark and waits on.
    pub async fn abort(
        &self,
        id: TaskId,
        context: &Context,
        keep_restart: bool,
    ) -> Result<AbortTaskResult, AbortReason> {
        todo!()
    }

    pub async fn wait_for_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> Result<SettledTask, AbortReason> {
        todo!()
    }

    /// Resolve when ordinary traversal from the conversation, or from every ownerless conversation, reaches no live
    /// non-background task.
    pub async fn wait_for_idle(
        &self,
        conversation_id: Option<ConversationId>,
        context: &Context,
    ) -> Result<(), AbortReason> {
        todo!()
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
        todo!()
    }

    /// The ownership keys a commit's task and conversation changes write (`SessionHooks::membership_keys`), so a walk
    /// that a pending commit would change waits.
    pub async fn membership_keys(
        &self,
        tx: &crate::session::transaction::Transaction,
    ) -> Result<Vec<String>, AbortReason> {
        // skeleton: filled by durable-harness-scheduler-1
        todo!()
    }

    /// Sizes of the ownership indexes, for tests that bound the scheduler's memory.
    pub fn index_sizes(&self) -> IndexSizes {
        todo!()
    }

    /// The kept contexts' idle state, for tests (a diagnostic, computed on demand).
    pub fn idle_state(&self) -> IdleState {
        todo!()
    }

    /// Scheduling state and every live task with its derived state, read on the Session line. Runs no task code.
    pub async fn inspect(
        &self,
        snapshot: Arc<dyn RegistrySnapshot>,
    ) -> Result<SchedulerInspection, AbortReason> {
        todo!()
    }
}

/// Aborted once the Harness running the task of `task_id` closes, or its Session fails, unlike the runtime's own
/// signal, which an abort mark aborts too: for cleanup a run does after its own abort mark, such as a tool's `cancel`.
/// Upstream keys it by the runtime object; Rust by the invocation's task.
pub fn close_signal(task_id: TaskId) -> AbortSignal {
    todo!()
}

/// `state`, marked as ending its task for crashes (`task_interrupted` with `message`), whatever its outcome.
pub fn ended_by_crashes(state: JsonValue, message: &str) -> JsonValue {
    todo!()
}
