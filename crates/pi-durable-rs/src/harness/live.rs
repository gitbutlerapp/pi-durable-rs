use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

use pi_durable_rs_ai::types::{AssistantMessage, Usage};
use pi_durable_rs_chord::delta::{Draft, Json, JsonObject};
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::documents::define_doc;
use crate::harness::generation::{
    Answered, GenerationCheckpoint, checkpoint_answer, convert_partial, plain_answer,
};
use crate::harness::run_ends::{conversation_tail, note_run_end};
use crate::harness::scheduler::SchedulerOutcome;
use crate::harness::types::{
    CompactionReason, JsonMap, RunCut, RunEnd, RunSummary, ToolDiagnostic,
};
use crate::types::{
    CommitOptions, CommitPersistence, CommonDocDefinition, ConversationDocToken, ConversationId,
    DocArgs, DocDefinition, DocumentFork, DocumentHistory, DocumentSemantics, EntryId, Id,
    SubmissionId, SubmissionSettlement, TaskId, TaskOutcome, TaskRecord, Tx,
};

/// `SlotProgress.status`: `sleeping` or `waiting` while the call is parked; a parked slot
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

/// A durable backoff: when it was scheduled (the scheduling commit's `now`), when the next attempt runs, and the error
/// that caused it. `from` lets a client that joins during the backoff show how much of it has passed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveRetry {
    pub from: f64,
    pub at: f64,
    pub error: String,
}

/// Presentation of one live compaction task.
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

/// The newest compaction that failed since a compaction last produced a summary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionFailure {
    pub task_id: TaskId,
    /// What started the compaction that failed.
    pub trigger: CompactionReason,
    /// The failed or faulted outcome's error message, or why the scheduler orphaned the task.
    pub error: String,
}

/// Why a run ended without an answer.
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

/// The newest run that ended without an answer.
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
    /// How the run answered, which its end reports (`RunEnd`); absent in a run held by an earlier version, whose end
    /// reports it from the generation's checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<RunSummary>,
}

/// `LiveRun.yield`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveYield {
    pub answer: EntryId,
    pub tasks: Vec<TaskId>,
}

/// Run control.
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
    /// Present while tasks an `onYield` hook asked for decide whether the answer stands.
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

/// `pi.live`, v4: conversation scope, history `latest`, fork `initial`.
pub static LIVE_DOC: LazyLock<ConversationDocToken<LiveState>> = LazyLock::new(|| {
    define_doc(DocDefinition {
        common: CommonDocDefinition {
            kind: "pi.live".to_owned(),
            version: 4,
            // Version 1 named a compaction's trigger `reason`, in `compactions` and `compactionFailure`. Versions 1
            // and 2 (as builds before `run.turns` stored it) may lack `run.turns`: a run in flight across the upgrade
            // counts its turns from 0. Version 2 already names the trigger `trigger`, so renaming leaves it alone.
            // Versions 1 to 3 stored a retry backoff without its start `from`: a pending one gets `from = at`, a
            // backoff of unknown length shown as due.
            migrate: Some(Arc::new(|value, _from_version| Ok(migrate_live(&value)))),
            // REMINDER: a complete base whenever nothing runs: no generation and no running tool slot.
            // That holds while idle, in the commit handing a generation over to its tool round, and between tools,
            // so the delta chain spans at most one generation or the overlapping execution of one round's tools. A
            // slot holds output only while running, so every base is small; a nested call's result lives in its
            // caller's task documents, never here. Do not add a delta-count bound; the tool output benchmark checks
            // this rule.
            checkpoint_when: Arc::new(|value, _, _| {
                Ok(value.get("generation").is_none()
                    && !any_running(value.get("tools"))
                    && !any_running(value.get("nestedTools")))
            }),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(|| Ok(Json::object(JsonObject::new()))),
        _value: PhantomData,
    })
    .expect("pi.live is a valid document definition")
});

/// Whether a list of slots holds one whose `status` is `running`.
fn any_running(slots: Option<&Json>) -> bool {
    slots.and_then(Json::as_array).is_some_and(|slots| {
        slots
            .iter()
            .any(|slot| slot.get("status").and_then(Json::as_str) == Some("running"))
    })
}

/// `migrate` of `pi.live`: `{ ...value, run, generation, compactions, compactionFailure }`, each replaced where
/// present, so the keys keep their positions.
fn migrate_live(value: &Json) -> Json {
    let Some(members) = value.as_object() else {
        return value.clone();
    };
    let mut live = members.clone();
    if let Some(run) = live.get_mut("run")
        && let Some(fields) = run.as_object()
    {
        let mut fields = fields.clone();
        let turns = fields
            .get("turns")
            .and_then(Json::as_f64)
            .map_or(Json::from(0.0), Json::from);
        fields.insert("turns".to_owned(), turns);
        *run = Json::object(fields);
    }
    if let Some(generation) = live.get_mut("generation") {
        *generation = start_retry(generation);
    }
    if let Some(compactions) = live.get_mut("compactions")
        && let Some(items) = compactions.as_array()
    {
        *compactions = Json::array(
            items
                .iter()
                .map(|status| start_retry(&rename_reason(status)))
                .collect(),
        );
    }
    if let Some(failure) = live.get_mut("compactionFailure") {
        *failure = rename_reason(failure);
    }
    Json::object(live)
}

/// A copy of a version 1 compaction status or failure with `reason` renamed `trigger`, its keys in their order.
fn rename_reason(value: &Json) -> Json {
    let Some(members) = value.as_object() else {
        return value.clone();
    };
    Json::object(
        members
            .iter()
            .map(|(key, field)| {
                let key = if key == "reason" {
                    "trigger"
                } else {
                    key.as_str()
                };
                (key.to_owned(), field.clone())
            })
            .collect(),
    )
}

/// A generation or compaction status whose pending retry, stored before version 4, gets `from = at`: `{ ...value,
/// retry: { from: retry.at, ...retry } }`.
fn start_retry(value: &Json) -> Json {
    let Some(members) = value.as_object() else {
        return value.clone();
    };
    let Some(retry) = members.get("retry").and_then(Json::as_object) else {
        return value.clone();
    };
    let mut started = JsonObject::new();
    if let Some(at) = retry.get("at") {
        started.insert("from".to_owned(), at.clone());
    }
    for (key, field) in retry {
        started.insert(key.clone(), field.clone());
    }
    let mut members = members.clone();
    members.insert("retry".to_owned(), Json::object(started));
    Json::object(members)
}

/// How the progress throttles commit a partial answer and running tool output into `pi.live`: deferred, so storage
/// gets them together, at the next commit that reads or writes `pi.live` or after `settings.progress.persistWithinMs`.
/// Every commit that consumes or clears streamed fields reads `pi.live`, so it stores them with its own changes.
pub const PROGRESS_COMMIT: CommitOptions = CommitOptions {
    persistence: Some(CommitPersistence::Deferred { within_ms: None }),
};

/// Built-in task kinds that can own `pi.live.run`.
const RUN_TASK_KINDS: [&str; 1] = ["pi.generation"];
const TOOL_TASK_KIND: &str = "pi.tool";
const COMPACTION_TASK_KIND: &str = "pi.compaction";

/// Built-in task kinds that end themselves once cut off `settings.restartLimit` times (`TaskRecord.restarts`); the
/// scheduler faults a task of any other kind instead.
pub const LIMITS_RESTARTS: [&str; 3] = [RUN_TASK_KINDS[0], TOOL_TASK_KIND, COMPACTION_TASK_KIND];

/// Whether `task` was cut off `settings.restartLimit` times in a row, so its phase ends it instead of running.
/// `restart_limit` reads `runtime.settings.restartLimit`.
pub fn cut_off_too_often(restarts: Option<u32>, restart_limit: impl FnOnce() -> f64) -> bool {
    // The settings are read only for a task that was cut off at all, so the normal path resolves nothing more.
    restarts.is_some_and(|restarts| f64::from(restarts) >= restart_limit())
}

/// Whether a task at the limit may still do the cleanup it does when it ends, such as converting a partial: only at
/// the limit. Past it, that cleanup may be what cut the task off, so the task ends without it.
pub fn salvageable(restarts: Option<u32>, restart_limit: f64) -> bool {
    f64::from(restarts.unwrap_or(0)) <= restart_limit
}

/// How often a task was cut off, for a message: "once", or "3 times in a row".
pub fn cut_off_count(restarts: Option<u32>) -> String {
    let restarts = restarts.unwrap_or(0);
    if restarts == 1 {
        "once".to_owned()
    } else {
        format!("{restarts} times in a row")
    }
}

/// How a run ends: with an answer (also a run that answered and is cut short while its after-answer tasks run, `cut`),
/// or without one, settling its inputs `unanswered` and recording why. A run that answered before its end commit, held
/// or yielding, gets its answer from `answer_of()`.
#[derive(Debug, Clone, PartialEq)]
pub enum RunSettlement {
    Done {
        answered: Answered,
        cut: Option<RunCut>,
    },
    Unanswered {
        reason: RunFailureReason,
        detail: Option<String>,
        /// The inputs' settlement; default `unanswered` with `reason` and `detail`.
        settlement: Option<SubmissionSettlement>,
        /// The run's last entry when the commit has placed entries of a later run already; default the
        /// conversation's newest entry (`RunEnd::Unanswered::last`).
        last: Option<EntryId>,
    },
}

impl RunSettlement {
    /// An end with `answered` that nothing cut short.
    pub fn done(answered: Answered) -> Self {
        Self::Done {
            answered,
            cut: None,
        }
    }
}

fn draft_error(error: pi_durable_rs_chord::delta::TypeError) -> AbortReason {
    AbortReason::error(error)
}

fn to_json(value: &impl Serialize) -> Json {
    Json::from(serde_json::to_value(value).expect("live state serializes"))
}

fn from_json<T: serde::de::DeserializeOwned>(value: &Json) -> Result<T, AbortReason> {
    pi_durable_rs_js::from_value(value.to_value()).map_err(AbortReason::error)
}

/// Whether a JSON member holds task ID `task_id`.
pub(crate) fn is_task(value: Option<&Json>, task_id: TaskId) -> bool {
    value.and_then(Json::as_f64) == Some(task_id.get() as f64)
}

/// The JSON string of a run failure reason, such as `model_error`.
fn reason_name(reason: RunFailureReason) -> String {
    match serde_json::to_value(reason) {
        Ok(JsonValue::String(name)) => name,
        _ => unreachable!("run failure reasons serialize as strings"),
    }
}

/// End the run owned by `task_id` in `conversation_id`: settle each of its inputs, remove `run`, without an answer
/// record `runFailure`, and note its `RunEnd` for the `onRunEnd` hooks. Always removes `generation`, `tools`, and
/// `nestedTools`, whose presentation belongs to the ending run. `live` is the draft of `pi.live`.
pub async fn end_run(
    tx: &dyn Tx,
    live: &Draft,
    conversation_id: ConversationId,
    task_id: TaskId,
    end: RunSettlement,
) -> Result<(), AbortReason> {
    let run = live.get("run").map_err(draft_error)?;
    let mut ended = None;
    if let Some(run) = run.filter(|run| is_task(run.get("taskId"), task_id)) {
        ended = Some(settle_run(tx, live, &run, conversation_id, task_id, end).await?);
        live.delete("run").map_err(draft_error)?;
    }
    live.delete("generation").map_err(draft_error)?;
    live.delete("tools").map_err(draft_error)?;
    live.delete("nestedTools").map_err(draft_error)?;
    if let Some(ended) = ended {
        note_run_end(tx, conversation_id, ended).await?;
    }
    Ok(())
}

/// Settle the inputs of `run`, ending now, record `runFailure` when it did not answer, and say how it ended.
async fn settle_run(
    tx: &dyn Tx,
    live: &Draft,
    run: &Json,
    conversation_id: ConversationId,
    task_id: TaskId,
    end: RunSettlement,
) -> Result<RunEnd, AbortReason> {
    let inputs: Vec<SubmissionId> = from_json(run.get("inputs").unwrap_or(&Json::Null))?;
    let first: Option<EntryId> = match run.get("first") {
        Some(first) => Some(from_json(first)?),
        None => None,
    };
    let (reason, detail, settlement, last) = match end {
        RunSettlement::Done { answered, cut } => {
            let Answered {
                reason,
                answer,
                last,
            } = answered;
            for id in &inputs {
                tx.settle_submission(*id, SubmissionSettlement::Done { answer });
            }
            return Ok(RunEnd::Answered {
                summary: RunSummary {
                    reason,
                    // A run started before `first` was recorded has its answer as its first entry, as its summary
                    // does.
                    first: first.unwrap_or(answer),
                    answer,
                    last,
                },
                task_id,
                cut,
            });
        }
        RunSettlement::Unanswered {
            reason,
            detail,
            settlement,
            last,
        } => (reason, detail, settlement, last),
    };
    let settlement = settlement.unwrap_or_else(|| SubmissionSettlement::Unanswered {
        reason: reason_name(reason),
        detail: detail.clone().map(JsonValue::String),
    });
    for id in &inputs {
        tx.settle_submission(*id, settlement.clone());
    }
    live.set(
        "runFailure",
        to_json(&RunFailure {
            task_id,
            inputs,
            reason,
            detail: detail.clone(),
            first,
        }),
    )
    .map_err(draft_error)?;
    let last = match last {
        Some(last) => Some(last),
        None => conversation_tail(tx, conversation_id).await?,
    };
    Ok(RunEnd::Unanswered {
        reason,
        detail,
        task_id,
        first,
        last,
    })
}

/// Add the status of a compaction task created in this commit; statuses stay in task ID order.
pub fn add_compaction_status(live: &Draft, status: &CompactionStatus) -> Result<(), AbortReason> {
    if live
        .get("compactions")
        .map_err(draft_error)?
        .is_none_or(|compactions| compactions.is_null())
    {
        live.set("compactions", Json::array(Vec::new()))
            .map_err(draft_error)?;
    }
    live.at("compactions")
        .and_then(|compactions| compactions.push([to_json(status)]))
        .map_err(draft_error)?;
    Ok(())
}

/// The index of the first item of the array at `live[key]` whose `taskId` is `task_id`.
fn position_of(live: &Draft, key: &str, task_id: TaskId) -> Result<Option<usize>, AbortReason> {
    Ok(live.get(key).map_err(draft_error)?.and_then(|items| {
        items.as_array().and_then(|items| {
            items
                .iter()
                .position(|item| is_task(item.get("taskId"), task_id))
        })
    }))
}

/// The draft of the status of compaction task `task_id`, if listed.
pub fn compaction_status(live: &Draft, task_id: TaskId) -> Result<Option<Draft>, AbortReason> {
    match position_of(live, "compactions", task_id)? {
        Some(index) => live
            .at("compactions")
            .and_then(|compactions| compactions.at(index))
            .map(Some)
            .map_err(draft_error),
        None => Ok(None),
    }
}

/// Remove the status of compaction task `task_id`, and the list once empty.
pub fn remove_compaction_status(live: &Draft, task_id: TaskId) -> Result<(), AbortReason> {
    if live.get("compactions").map_err(draft_error)?.is_none() {
        return Ok(());
    }
    let statuses = live.at("compactions").map_err(draft_error)?;
    if let Some(index) = position_of(live, "compactions", task_id)? {
        statuses.splice(index, 1, []).map_err(draft_error)?;
    }
    if statuses.is_empty().map_err(draft_error)? {
        live.delete("compactions").map_err(draft_error)?;
    }
    Ok(())
}

/// Remove the status of compaction task `task_id` and record that it failed with `error`.
pub fn fail_compaction_status(
    live: &Draft,
    task_id: TaskId,
    error: &str,
) -> Result<(), AbortReason> {
    if let Some(status) = compaction_status(live, task_id)? {
        let status = status.value().map_err(draft_error)?;
        let mut failure = JsonObject::new();
        failure.insert(
            "taskId".to_owned(),
            status.get("taskId").cloned().unwrap_or_default(),
        );
        failure.insert(
            "trigger".to_owned(),
            status.get("trigger").cloned().unwrap_or_default(),
        );
        failure.insert("error".to_owned(), Json::from(error));
        live.set("compactionFailure", Json::object(failure))
            .map_err(draft_error)?;
    }
    remove_compaction_status(live, task_id)
}

/// The draft of the slot of tool task `task_id`, model-issued or nested, if `pi.live` still lists it. Nested slots
/// are found by binary search: a tool may make thousands of nested calls, each of which looks up its slot in several
/// commits. Their task IDs ascend: each slot is appended in the commit that creates its task, task IDs ascend in
/// commit order, and removal keeps the order.
pub fn tool_slot(live: &Draft, task_id: TaskId) -> Result<Option<Draft>, AbortReason> {
    Ok(find_slot(live, task_id)?.map(|found| match found {
        FoundSlot::Model { slot } | FoundSlot::Nested { slot } => slot,
    }))
}

/// A tool task's slot in `pi.live`, told apart by whose call it is: a model-issued call's, or a nested call's.
#[derive(Clone)]
pub enum FoundSlot {
    Model { slot: Draft },
    Nested { slot: Draft },
}

/// The slot of tool task `task_id` with whose call it is, if `pi.live` still lists it (see `tool_slot`).
pub fn find_slot(live: &Draft, task_id: TaskId) -> Result<Option<FoundSlot>, AbortReason> {
    if let Some(index) = position_of(live, "tools", task_id)? {
        let slot = live
            .at("tools")
            .and_then(|tools| tools.at(index))
            .map_err(draft_error)?;
        return Ok(Some(FoundSlot::Model { slot }));
    }
    Ok(nested_slot(live, task_id)?.map(|slot| FoundSlot::Nested { slot }))
}

/// The nested slot of tool task `task_id`, by binary search over the ascending task IDs.
fn nested_slot(live: &Draft, task_id: TaskId) -> Result<Option<Draft>, AbortReason> {
    let Some(nested) = live.get("nestedTools").map_err(draft_error)? else {
        return Ok(None);
    };
    let Some(items) = nested.as_array() else {
        return Ok(None);
    };
    let target = task_id.get() as f64;
    let (mut low, mut high) = (0_usize, items.len());
    while low < high {
        let middle = low + (high - low) / 2;
        let candidate = items[middle]
            .get("taskId")
            .and_then(Json::as_f64)
            .unwrap_or(f64::NAN);
        if candidate == target {
            let slot = live
                .at("nestedTools")
                .and_then(|nested| nested.at(middle))
                .map_err(draft_error)?;
            return Ok(Some(slot));
        }
        if candidate < target {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    Ok(None)
}

/// Mark a slot done and clear its running output; the caller sets a model-issued call's result `entry`, or a nested
/// call's `summary`. Neither is set when the task faulted or was orphaned.
pub fn finish_slot(slot: &Draft) -> Result<(), AbortReason> {
    slot.set("status", to_json(&SlotStatus::Done))
        .map_err(draft_error)?;
    clear_progress(slot)
}

/// Remove the nested slots below tool task `task_id`, transitively; the list holds parents before their children.
pub fn remove_nested_slots(live: &Draft, task_id: TaskId) -> Result<(), AbortReason> {
    let Some(nested) = live.get("nestedTools").map_err(draft_error)? else {
        return Ok(());
    };
    let items = nested.as_array().cloned().unwrap_or_default();
    let task_of = |slot: &Json, key: &str| slot.get(key).and_then(Json::as_f64).map(|id| id as u64);
    let mut removed: HashSet<u64> = HashSet::from([task_id.get()]);
    for slot in &items {
        if task_of(slot, "parentTaskId").is_some_and(|parent| removed.contains(&parent))
            && let Some(id) = task_of(slot, "taskId")
        {
            removed.insert(id);
        }
    }
    let list = live.at("nestedTools").map_err(draft_error)?;
    for (index, slot) in items.iter().enumerate().rev() {
        if task_of(slot, "parentTaskId").is_some_and(|parent| removed.contains(&parent)) {
            list.splice(index, 1, []).map_err(draft_error)?;
        }
    }
    if list.is_empty().map_err(draft_error)? {
        live.delete("nestedTools").map_err(draft_error)?;
    }
    Ok(())
}

/// Remove what a tool published while running; its result entry or a rerun replaces it.
pub fn clear_progress(slot: &Draft) -> Result<(), AbortReason> {
    clear_output(slot)?;
    slot.delete("details").map_err(draft_error)?;
    slot.delete("diagnostics").map_err(draft_error)
}

/// Remove a slot's running output only: a parked call, and its next run, keep its details and diagnostics.
pub fn clear_output(slot: &Draft) -> Result<(), AbortReason> {
    slot.delete("output").map_err(draft_error)?;
    slot.delete("droppedBytes").map_err(draft_error)?;
    slot.delete("droppedLines").map_err(draft_error)
}

/// Harness cleanup for a terminal outcome the scheduler writes itself (`faulted` or `orphaned`). A run task ends its
/// run; a tool task's slot is marked done without an entry, and context derivation synthesizes the missing result; a
/// compaction task's status is removed and its failure recorded. Ignores other kinds so it never creates `pi.live`
/// elsewhere. The scheduler calls this without knowing task kinds; the Harness passes it in.
/// REMINDER: a committed generation partial becomes an aborted assistant entry here, exactly as in the generation
/// abort handler, so the transcript keeps what the model produced and `pi.usage` counts its spend. The scheduler's
/// commit has no task scope, so that entry has no `byTaskId`. Faults come from task bugs or malformed provider data (a
/// non-JSON value in a response), or a commit the Storage rejected without effect; an uncertain storage failure
/// poisons the Session instead and writes no outcome.
pub async fn settle_scheduler_outcome(
    tx: &crate::session::transaction::Transaction,
    record: &TaskRecord,
    outcome: &SchedulerOutcome,
) -> Result<(), AbortReason> {
    let token = LIVE_DOC.erased();
    let live_doc = || tx.doc(&token, DocArgs::owned(record.conversation_id), None);
    if record.kind == TOOL_TASK_KIND {
        let live = live_doc().await?;
        if let Some(slot) = tool_slot(&live, record.id)? {
            finish_slot(&slot)?;
        }
        return remove_nested_slots(&live, record.id);
    }
    // The scheduler writes only these two outcomes itself.
    let (message, detail) = match outcome {
        TaskOutcome::Faulted { error } => (error.message.as_str(), error.detail.as_ref()),
        TaskOutcome::Orphaned { reason } => (reason.as_str(), None),
        _ => return Ok(()),
    };
    let faulted = matches!(outcome, TaskOutcome::Faulted { .. });
    // Only an abort handler is faulted for the limit here (the built-in phases end themselves): the task was aborted,
    // and keeps that meaning. Its run ends `aborted`, with the limit as detail, and an aborted compaction is no
    // failure.
    let cut_off = detail
        .and_then(JsonValue::as_object)
        .and_then(|detail| detail.get("reason"))
        .is_some_and(|reason| reason == "restart_limit");
    if record.kind == COMPACTION_TASK_KIND {
        let live = live_doc().await?;
        if cut_off {
            remove_compaction_status(&live, record.id)?;
        } else {
            fail_compaction_status(&live, record.id, message)?;
        }
        return Ok(());
    }
    if !RUN_TASK_KINDS.contains(&record.kind.as_str()) {
        return Ok(());
    }
    let live = live_doc().await?;
    let Some(run) = live.get("run").map_err(draft_error)? else {
        return Ok(());
    };
    if !is_task(run.get("taskId"), record.id) {
        return Ok(());
    }
    let conversation_id = record.conversation_id;
    // The run answered and waited for its `onYield` or `afterRun` tasks: it ends with its answer, without a failure.
    // A held outcome (`completing`) keeps no checkpoint; the run's recorded summary comes first anyway.
    let fallback = record
        .state
        .checkpoint()
        .and_then(|checkpoint| {
            pi_durable_rs_js::from_value::<GenerationCheckpoint>(checkpoint.clone()).ok()
        })
        .and_then(|checkpoint| checkpoint_answer(&checkpoint));
    if let Some(answered) = answer_of(Some(&run), fallback)? {
        let cut = if !faulted {
            RunCut::Orphaned
        } else if cut_off {
            RunCut::Aborted
        } else {
            RunCut::Faulted
        };
        let end = RunSettlement::Done {
            answered,
            cut: Some(cut),
        };
        return end_run(tx, &live, conversation_id, record.id, end).await;
    }
    // Cut off, the abort handler may have died converting the partial: the run ends without it.
    if !cut_off {
        convert_partial(tx, &live, conversation_id).await?;
    }
    let end = if faulted {
        RunSettlement::Unanswered {
            reason: if cut_off {
                RunFailureReason::Aborted
            } else {
                RunFailureReason::Faulted
            },
            detail: Some(message.to_owned()),
            settlement: None,
            last: None,
        }
    } else {
        RunSettlement::Unanswered {
            reason: RunFailureReason::Orphaned,
            detail: Some(message.to_owned()),
            settlement: Some(SubmissionSettlement::Unanswered {
                reason: message.to_owned(),
                detail: None,
            }),
            last: None,
        }
    };
    end_run(tx, &live, conversation_id, record.id, end).await
}

/// How a run that answered before its end, held for its `afterRun` tasks or yielding to its `onYield` tasks,
/// answered: the one place that decides it. A held run's recorded summary (`LiveRun.afterRun.summary`), a yielding
/// run's answer, else `fallback`, its generation checkpoint's (`checkpoint_answer()`), which a run held by an earlier
/// version without a summary needs; `None` when there is none of them (a run that has not answered). `run` is
/// `live.run` as JSON.
pub fn answer_of(
    run: Option<&Json>,
    fallback: Option<Answered>,
) -> Result<Option<Answered>, AbortReason> {
    let Some(run) = run else {
        return Ok(fallback);
    };
    if let Some(answer) = run.get("yield").and_then(|value| value.get("answer")) {
        return Ok(Some(plain_answer(from_json(answer)?)));
    }
    match run.get("afterRun").and_then(|value| value.get("summary")) {
        Some(summary) => {
            let summary: RunSummary = from_json(summary)?;
            Ok(Some(Answered::from(summary)))
        }
        None => Ok(fallback),
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::harness::inbox::tests::{commit, queued, session_with_root};
    use crate::session::transaction::Transaction;
    use crate::types::{ROOT_CONVERSATION_ID, SubmissionStatus, SubmissionType, TaskOutcomeError};

    async fn live_draft(tx: &Transaction) -> Result<Draft, AbortReason> {
        tx.doc(
            &LIVE_DOC.erased(),
            DocArgs::owned(ROOT_CONVERSATION_ID),
            None,
        )
        .await
    }

    fn value(draft: &Draft) -> JsonValue {
        draft.value().unwrap().to_value()
    }

    fn set_live(live: &Draft, state: JsonValue) {
        for (key, member) in state.as_object().unwrap() {
            live.set(key.as_str(), Json::from(member.clone())).unwrap();
        }
    }

    fn record(kind: &str, id: u64) -> TaskRecord {
        pi_durable_rs_js::from_value(json!({
            "id": id,
            "conversationId": ROOT_CONVERSATION_ID.0,
            "kind": kind,
            "version": 1,
            "input": null,
            "background": false,
            "abortRequested": false,
            "state": { "status": "pending", "checkpoint": { "phase": "run" } },
        }))
        .unwrap()
    }

    fn faulted(detail: Option<JsonValue>) -> SchedulerOutcome {
        TaskOutcome::Faulted {
            error: TaskOutcomeError {
                message: "broke".into(),
                detail,
            },
        }
    }

    #[test]
    fn migrate_renames_reason_and_counts_turns_from_zero() {
        let stored = Json::from(json!({
            "run": { "taskId": 4, "inputs": [] },
            "compactions": [{ "taskId": 5, "reason": "manual", "blocking": false, "attempt": 0 }],
            "compactionFailure": { "taskId": 6, "reason": "overflow", "error": "e" },
        }));
        let migrated = (LIVE_DOC.definition.migrate.as_ref().unwrap())(stored, 1).unwrap();
        let migrated = migrated.to_value();
        assert_eq!(
            migrated,
            json!({
                "run": { "taskId": 4, "inputs": [], "turns": 0 },
                "compactions": [{ "taskId": 5, "trigger": "manual", "blocking": false, "attempt": 0 }],
                "compactionFailure": { "taskId": 6, "trigger": "overflow", "error": "e" },
            })
        );
        let keys: Vec<&str> = migrated["compactions"][0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, ["taskId", "trigger", "blocking", "attempt"]);
        let kept = (LIVE_DOC.definition.migrate.as_ref().unwrap())(
            Json::from(json!({ "run": { "taskId": 1, "inputs": [], "turns": 2 } })),
            2,
        )
        .unwrap();
        assert_eq!(kept.to_value()["run"]["turns"], json!(2));
    }

    #[test]
    fn a_base_is_stored_only_while_nothing_runs() {
        let checkpoint = |value: JsonValue| {
            LIVE_DOC
                .definition
                .checkpoint_when(
                    &Json::from(value),
                    &[],
                    crate::types::CheckpointInfo {
                        deltas_since_base: 3,
                    },
                )
                .unwrap()
        };
        assert!(checkpoint(json!({})));
        assert!(!checkpoint(json!({ "generation": { "attempt": 0 } })));
        assert!(checkpoint(
            json!({ "tools": [{ "callId": "a", "name": "t", "status": "pending" }] })
        ));
        assert!(!checkpoint(
            json!({ "tools": [{ "callId": "a", "name": "t", "status": "running" }] })
        ));
        assert!(!checkpoint(
            json!({ "nestedTools": [{ "status": "running" }] })
        ));
    }

    #[test]
    fn restart_counts_against_the_limit() {
        assert!(!cut_off_too_often(None, || unreachable!(
            "no restarts read no settings"
        )));
        assert!(!cut_off_too_often(Some(4), || 5.0));
        assert!(cut_off_too_often(Some(5), || 5.0));
        assert!(!cut_off_too_often(Some(5), || f64::INFINITY));
        assert!(salvageable(None, 5.0));
        assert!(salvageable(Some(5), 5.0));
        assert!(!salvageable(Some(6), 5.0));
        assert_eq!(cut_off_count(Some(1)), "once");
        assert_eq!(cut_off_count(Some(3)), "3 times in a row");
        assert_eq!(cut_off_count(None), "0 times in a row");
    }

    #[tokio::test]
    async fn end_run_records_a_failure_unless_the_run_answered() {
        let session = session_with_root().await;
        let (input, after) = commit(&session, |tx| {
            async move {
                let input = queued(tx, SubmissionType::Input).await?;
                let after = queued(tx, SubmissionType::Input).await?;
                let live = live_draft(tx).await?;
                set_live(
                    &live,
                    json!({
                        "run": { "taskId": 7, "inputs": [input.0], "turns": 1, "first": 3 },
                        "generation": { "attempt": 1 },
                        "tools": [],
                    }),
                );
                // Another task's end leaves the run and removes only the presentation.
                end_run(
                    tx,
                    &live,
                    ROOT_CONVERSATION_ID,
                    TaskId(8),
                    RunSettlement::done(plain_answer(EntryId(1))),
                )
                .await?;
                assert_eq!(
                    value(&live),
                    json!({ "run": { "taskId": 7, "inputs": [input.0], "turns": 1, "first": 3 } })
                );
                end_run(
                    tx,
                    &live,
                    ROOT_CONVERSATION_ID,
                    TaskId(7),
                    RunSettlement::Unanswered {
                        reason: RunFailureReason::ModelError,
                        detail: Some("overloaded".into()),
                        settlement: None,
                        last: None,
                    },
                )
                .await?;
                assert_eq!(
                    value(&live),
                    json!({
                        "runFailure": {
                            "taskId": 7,
                            "inputs": [input.0],
                            "reason": "model_error",
                            "detail": "overloaded",
                            "first": 3,
                        },
                    })
                );
                set_live(
                    &live,
                    json!({ "run": { "taskId": 9, "inputs": [], "turns": 0, "afterRun": {} } }),
                );
                live.delete("runFailure").unwrap();
                // A run that answered already ends with its answer, without a failure.
                end_run(
                    tx,
                    &live,
                    ROOT_CONVERSATION_ID,
                    TaskId(9),
                    RunSettlement::done(plain_answer(EntryId(1))),
                )
                .await?;
                assert_eq!(value(&live), json!({}));
                Ok((input, after))
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let input = tx.submission(input).await?.unwrap();
                assert_eq!(input.status, SubmissionStatus::Unanswered);
                assert_eq!(input.reason.as_deref(), Some("model_error"));
                assert_eq!(input.detail, Some(json!("overloaded")));
                // A held run's inputs were settled when it answered: its end settles nothing more.
                let after = tx.submission(after).await?.unwrap();
                assert_eq!(after.status, SubmissionStatus::Queued);
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn compaction_statuses_stay_listed_until_removed_or_failed() {
        let session = session_with_root().await;
        commit(&session, |tx| {
            async move {
                let live = live_draft(tx).await?;
                for id in [3, 5] {
                    add_compaction_status(
                        &live,
                        &CompactionStatus {
                            task_id: TaskId(id),
                            trigger: CompactionReason::Threshold,
                            blocking: false,
                            attempt: 0.0,
                            retry: None,
                        },
                    )?;
                }
                let status = compaction_status(&live, TaskId(5))?.unwrap();
                status.set("attempt", Json::from(1.0)).unwrap();
                assert!(compaction_status(&live, TaskId(4))?.is_none());
                remove_compaction_status(&live, TaskId(3))?;
                assert_eq!(
                    value(&live),
                    json!({
                        "compactions": [
                            { "taskId": 5, "trigger": "threshold", "blocking": false, "attempt": 1 },
                        ],
                    })
                );
                settle_scheduler_outcome(
                    tx,
                    &record("pi.compaction", 5),
                    &TaskOutcome::Orphaned {
                        reason: "missing_task".into(),
                    },
                )
                .await?;
                assert_eq!(
                    value(&live),
                    json!({
                        "compactionFailure": { "taskId": 5, "trigger": "threshold", "error": "missing_task" },
                    })
                );
                // Cut off: the status goes without a failure.
                add_compaction_status(
                    &live,
                    &CompactionStatus {
                        task_id: TaskId(6),
                        trigger: CompactionReason::Manual,
                        blocking: true,
                        attempt: 0.0,
                        retry: None,
                    },
                )?;
                settle_scheduler_outcome(
                    tx,
                    &record("pi.compaction", 6),
                    &faulted(Some(json!({ "reason": "restart_limit" }))),
                )
                .await?;
                assert_eq!(value(&live)["compactionFailure"]["taskId"], json!(5));
                assert!(value(&live).get("compactions").is_none());
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn tool_slots_are_found_finished_and_removed_with_their_nested_calls() {
        let session = session_with_root().await;
        commit(&session, |tx| {
            async move {
                let live = live_draft(tx).await?;
                let nested = |task: u64, parent: u64| {
                    json!({
                        "callId": format!("c/{task}"),
                        "name": "inner",
                        "status": "running",
                        "parentCallId": "c",
                        "parentTaskId": parent,
                        "taskId": task,
                        "arguments": {},
                    })
                };
                set_live(
                    &live,
                    json!({
                        "tools": [
                            { "callId": "b", "name": "read", "status": "pending" },
                            { "callId": "c", "name": "code", "status": "running", "taskId": 10,
                              "output": "x", "droppedBytes": 1, "details": { "n": 1 } },
                        ],
                        "nestedTools": [nested(11, 10), nested(12, 11), nested(13, 99), nested(14, 12)],
                    }),
                );
                assert!(matches!(find_slot(&live, TaskId(10))?, Some(FoundSlot::Model { .. })));
                for id in [11, 12, 13, 14] {
                    let Some(FoundSlot::Nested { slot }) = find_slot(&live, TaskId(id))? else {
                        panic!("nested slot {id}");
                    };
                    assert_eq!(slot.get("taskId").unwrap().unwrap().as_f64(), Some(id as f64));
                }
                assert!(tool_slot(&live, TaskId(15))?.is_none());
                let slot = tool_slot(&live, TaskId(12))?.unwrap();
                clear_output(&slot)?;
                settle_scheduler_outcome(tx, &record("pi.tool", 10), &faulted(None)).await?;
                assert_eq!(
                    value(&live),
                    json!({
                        "tools": [
                            { "callId": "b", "name": "read", "status": "pending" },
                            { "callId": "c", "name": "code", "status": "done", "taskId": 10 },
                        ],
                        "nestedTools": [nested(13, 99)],
                    })
                );
                remove_nested_slots(&live, TaskId(99))?;
                assert!(value(&live).get("nestedTools").is_none());
                // Other kinds leave `pi.live` alone.
                settle_scheduler_outcome(tx, &record("app.task", 20), &faulted(None)).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_yielded_run_ends_with_its_answer_when_its_task_faults() {
        let session = session_with_root().await;
        let input = commit(&session, |tx| {
            async move {
                let input = queued(tx, SubmissionType::Input).await?;
                Ok(input)
            }
            .boxed()
        })
        .await
        .unwrap();
        let answer = commit(&session, move |tx| {
            async move {
                let answer = tx
                    .append_entry(
                        ROOT_CONVERSATION_ID,
                        crate::types::EntryDraft::new("pi.assistant"),
                    )
                    .await?;
                tx.place_submission(input, answer.id)?;
                let live = live_draft(tx).await?;
                set_live(
                    &live,
                    json!({
                        "run": {
                            "taskId": 2,
                            "inputs": [input.0],
                            "turns": 0,
                            "yield": { "answer": answer.id.0, "tasks": [3] },
                        },
                    }),
                );
                settle_scheduler_outcome(tx, &record("pi.generation", 2), &faulted(None)).await?;
                assert_eq!(value(&live), json!({}));
                Ok(answer.id)
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let input = tx.submission(input).await?.unwrap();
                assert_eq!(input.status, SubmissionStatus::Done);
                assert_eq!(input.answer, Some(answer));
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    #[test]
    fn live_state_round_trips_its_stored_json() {
        let stored = json!({
            "run": { "taskId": 1, "inputs": [2], "turns": 0, "yield": { "answer": 3, "tasks": [4] } },
            "generation": { "attempt": 1, "retry": { "from": 4, "at": 5, "error": "e" }, "deferred": { "pollAt": 6 } },
            "tools": [{ "callId": "a", "name": "t", "status": "sleeping", "details": null, "taskId": 7 }],
            "runFailure": { "taskId": 1, "inputs": [], "reason": "nothing_to_answer" },
        });
        let state: LiveState = pi_durable_rs_js::from_value(stored.clone()).unwrap();
        assert_eq!(
            state.tools.as_ref().unwrap()[0].progress.details,
            Some(JsonValue::Null)
        );
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&state).unwrap()),
            pi_durable_rs_js::stringify(&stored)
        );
    }
}
