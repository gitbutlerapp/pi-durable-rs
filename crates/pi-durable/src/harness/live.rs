//! Port of packages/durable/src/harness/live.ts at upstream 0b251093e. Task durable-harness-docs: replace this stub.

// skeleton: filled by durable-harness-docs
//
// Not declared yet: `settleSchedulerOutcome(tx: Transaction, ...)`, which takes the Session core's `Transaction`
// (durable-session-core); it is declared here over `Tx`.
#![allow(unused_variables)]

use std::sync::LazyLock;

use chord::delta::Draft;
use chord::json::JsonValue;
use pi_ai::types::{AssistantMessage, Usage};
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::scheduler::SchedulerOutcome;
use crate::harness::types::{CompactionReason, JsonMap, ToolDiagnostic};
use crate::types::{
    CommitOptions, CommitPersistence, ConversationDocToken, EntryId, SubmissionId,
    SubmissionSettlement, TaskId, TaskRecord, Tx,
};

/// `SlotProgress.status`: `sleeping` or `waiting` while the call is parked (spec suspendable §4.2); a parked slot
/// holds no output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SlotStatus {
    Pending,
    Running,
    Sleeping,
    Waiting,
    Done,
}

/// What a running tool call publishes, shared by model-issued and nested calls.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotProgress {
    pub call_id: String,
    pub name: String,
    pub status: SlotStatus,
    /// Retained running output and what the bounds dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped_bytes: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped_lines: Option<f64>,
    /// Last `details()` value.
    #[serde(
        default,
        deserialize_with = "crate::types::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub details: Option<JsonValue>,
    /// Diagnostics recorded through `api.diagnostic()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostics: Option<Vec<ToolDiagnostic>>,
}

/// Presentation of one tool call of the current round.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolSlot {
    #[serde(flatten)]
    pub progress: SlotProgress,
    /// Absent for a call not started yet (sequential round).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    /// A call to a tool its request did not offer: its task settles `tool_unavailable` without running anything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unoffered: Option<bool>,
    /// Result entry once done; absent when the tool task faulted or was orphaned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<EntryId>,
}

/// Presentation of one nested call: a call a running tool made through `executeTool()`. `callId` is
/// `<parentCallId>/<key>`. `taskId` is the call's tool task, `parentTaskId` the calling one, model-issued or nested.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedToolSlot {
    #[serde(flatten)]
    pub progress: SlotProgress,
    pub parent_call_id: String,
    pub parent_task_id: TaskId,
    pub task_id: TaskId,
    /// What the call was made with, replaced by the arguments it runs with once it starts executing.
    pub arguments: JsonMap,
    /// Once done: how the call ended, for a status line. The result itself is in the caller's `NestedCallDoc`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<NestedToolSummary>,
}

/// How a nested call ended: an error flag, its execution time, its spend, and up to 500 characters of error text.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedToolSummary {
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A durable backoff: when the next attempt runs, and the error that caused it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveRetry {
    pub at: f64,
    pub error: String,
}

/// Presentation of one live compaction task (spec §8.7).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionStatus {
    pub task_id: TaskId,
    /// What started it: `compact()`, a threshold, or a context overflow.
    pub trigger: CompactionReason,
    /// Whether a generation waits for it: a compaction the generation owns.
    pub blocking: bool,
    pub attempt: f64,
    /// Durable backoff before the next summarization attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<LiveRetry>,
}

/// The newest compaction that failed since a compaction last produced a summary (spec §8.7).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionFailure {
    pub task_id: TaskId,
    /// What started the compaction that failed.
    pub trigger: CompactionReason,
    /// The failed or faulted outcome's error message, or why the scheduler orphaned the task.
    pub error: String,
}

/// Why a run ended without an answer (see upstream's list of reasons).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunFailureReason {
    ModelError,
    NoModel,
    Aborted,
    Reset,
    Faulted,
    Orphaned,
    Interrupted,
    RestartLimit,
    NothingToAnswer,
    TurnLimit,
}

/// The newest run that ended without an answer (spec §8.2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunFailure {
    /// The task that ended the run: the run's task at its end.
    pub task_id: TaskId,
    /// The run's inputs, settled `unanswered`.
    pub inputs: Vec<SubmissionId>,
    pub reason: RunFailureReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The failed run's `run.first`, so a continue's `afterRun` hooks see its history too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first: Option<EntryId>,
}

/// `LiveRun.afterRun`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LiveAfterRun {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tasks: Option<Vec<TaskId>>,
}

/// `LiveRun.yield`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveYield {
    pub answer: EntryId,
    pub tasks: Vec<TaskId>,
}

/// Run control (spec §8.2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveRun {
    /// The task that settles the run's inputs: its generation, handed from one to the next.
    pub task_id: TaskId,
    /// The run's placed inputs, settled when it ends; `[]` once it answered and runs only its `afterRun` tasks.
    pub inputs: Vec<SubmissionId>,
    /// Tool rounds so far, which `AgentState.maxTurns` bounds; an `onYield` continuation starts the count over.
    pub turns: f64,
    /// The run's first entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first: Option<EntryId>,
    /// Present once the run answered and its generation waits for the tasks `afterRun` hooks asked for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_run: Option<LiveAfterRun>,
    /// Present while tasks an `onYield` hook asked for decide whether the answer stands (spec suspendable §6).
    #[serde(rename = "yield", default, skip_serializing_if = "Option::is_none")]
    pub yield_: Option<LiveYield>,
}

/// `LiveGeneration.deferred`: the provider-side deferred response being polled.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveDeferred {
    pub poll_at: f64,
}

/// `LiveState.generation`: presentation of the current generation attempt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveGeneration {
    pub attempt: f64,
    /// Committed throttled partial of the in-flight response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<AssistantMessage>,
    /// Durable backoff before the next attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<LiveRetry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred: Option<LiveDeferred>,
}

/// Built-in live conversation state: run control and presentation of the current generation and tool round.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveState {
    /// Run control; present exactly while busy, also while a run that answered runs its `afterRun` tasks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<LiveRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<LiveGeneration>,
    /// The current tool round in call order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<ToolSlot>>,
    /// Nested calls of running tool calls, in creation order, so a parent precedes its children and task IDs ascend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nested_tools: Option<Vec<NestedToolSlot>>,
    /// Live compaction tasks in task ID order; absent when none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compactions: Option<Vec<CompactionStatus>>,
    /// The newest compaction failure, so a client can show it after the task ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_failure: Option<CompactionFailure>,
    /// Why the newest run ended without an answer, so a client can show it after the run ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_failure: Option<RunFailure>,
}

/// `pi.live`, v3: conversation scope, history `latest`, fork `initial`.
pub static LIVE_DOC: LazyLock<ConversationDocToken<LiveState>> = LazyLock::new(|| todo!());

/// How the progress throttles commit a partial answer and running tool output into `pi.live`: deferred, so storage
/// gets them together, at the next commit that reads or writes `pi.live` or after `settings.progress.persistWithinMs`.
pub const PROGRESS_COMMIT: CommitOptions = CommitOptions {
    persistence: Some(CommitPersistence::Deferred { within_ms: None }),
};

/// Built-in task kinds that end themselves once cut off `settings.restartLimit` times (`TaskRecord.restarts`); the
/// scheduler faults a task of any other kind instead (spec §5.4).
pub const LIMITS_RESTARTS: [&str; 3] = ["pi.generation", "pi.tool", "pi.compaction"];

/// Whether `task` was cut off `settings.restartLimit` times in a row, so its phase ends it instead of running.
/// `restart_limit` is `runtime.settings.restartLimit`.
pub fn cut_off_too_often(restarts: Option<u32>, restart_limit: f64) -> bool {
    todo!()
}

/// Whether a task at the limit may still do the cleanup it does when it ends, such as converting a partial: only at
/// the limit.
pub fn salvageable(restarts: Option<u32>, restart_limit: f64) -> bool {
    todo!()
}

/// How often a task was cut off, for a message: "once", or "3 times in a row".
pub fn cut_off_count(restarts: Option<u32>) -> String {
    todo!()
}

/// How a run ends: with an answer, or without one, settling its inputs `unanswered` and recording why.
#[derive(Debug, Clone, PartialEq)]
pub enum RunEnd {
    Done {
        answer: EntryId,
    },
    Unanswered {
        reason: RunFailureReason,
        detail: Option<String>,
        /// The inputs' settlement; default `unanswered` with `reason` and `detail`.
        settlement: Option<SubmissionSettlement>,
    },
}

/// End the run owned by `task_id`: settle each of its inputs, remove `run`, and, without an answer, record
/// `runFailure`. Always removes `generation`, `tools`, and `nestedTools`. `live` is the draft of `pi.live`.
pub fn end_run(tx: &dyn Tx, live: &Draft, task_id: TaskId, end: RunEnd) -> Result<(), AbortReason> {
    todo!()
}

/// Add the status of a compaction task created in this commit; statuses stay in task ID order.
pub fn add_compaction_status(live: &Draft, status: &CompactionStatus) -> Result<(), AbortReason> {
    todo!()
}

/// The draft of the status of compaction task `task_id`, if listed.
pub fn compaction_status(live: &Draft, task_id: TaskId) -> Result<Option<Draft>, AbortReason> {
    todo!()
}

/// Remove the status of compaction task `task_id`, and the list once empty.
pub fn remove_compaction_status(live: &Draft, task_id: TaskId) -> Result<(), AbortReason> {
    todo!()
}

/// Remove the status of compaction task `task_id` and record that it failed with `error`.
pub fn fail_compaction_status(
    live: &Draft,
    task_id: TaskId,
    error: &str,
) -> Result<(), AbortReason> {
    todo!()
}

/// The draft of the slot of tool task `task_id`, model-issued or nested, if `pi.live` still lists it. Nested slots
/// are found by binary search over their ascending task IDs.
pub fn tool_slot(live: &Draft, task_id: TaskId) -> Result<Option<Draft>, AbortReason> {
    todo!()
}

/// A tool task's slot in `pi.live`, told apart by whose call it is: a model-issued call's, or a nested call's.
#[derive(Clone)]
pub enum FoundSlot {
    Model { slot: Draft },
    Nested { slot: Draft },
}

/// The slot of tool task `task_id` with whose call it is, if `pi.live` still lists it (see `tool_slot`).
pub fn find_slot(live: &Draft, task_id: TaskId) -> Result<Option<FoundSlot>, AbortReason> {
    todo!()
}

/// Mark a slot done and clear its running output; the caller sets a model-issued call's result `entry`, or a nested
/// call's `summary`.
pub fn finish_slot(slot: &Draft) -> Result<(), AbortReason> {
    todo!()
}

/// Remove the nested slots below tool task `task_id`, transitively; the list holds parents before their children.
pub fn remove_nested_slots(live: &Draft, task_id: TaskId) -> Result<(), AbortReason> {
    todo!()
}

/// Remove what a tool published while running; its result entry or a rerun replaces it.
pub fn clear_progress(slot: &Draft) -> Result<(), AbortReason> {
    todo!()
}

/// Remove a slot's running output only: a parked call, and its next run, keep its details and diagnostics.
pub fn clear_output(slot: &Draft) -> Result<(), AbortReason> {
    todo!()
}

/// Harness cleanup for a terminal outcome the scheduler writes itself (`faulted` or `orphaned`). A run task ends its
/// run; a tool task's slot is marked done without an entry; a compaction task's status is removed and its failure
/// recorded. Ignores other kinds so it never creates `pi.live` elsewhere.
pub async fn settle_scheduler_outcome(
    tx: &dyn Tx,
    record: &TaskRecord,
    outcome: &SchedulerOutcome,
) -> Result<(), AbortReason> {
    todo!()
}
