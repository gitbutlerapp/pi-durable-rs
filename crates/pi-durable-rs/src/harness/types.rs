use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use pi_durable_rs_ai::models::Models;
use pi_durable_rs_ai::types::{
    AssistantMessage, CacheRetention, DeferredOption, Message, Model, ModelThinkingLevel,
    TextOrImageContent, ThinkingBudgets, Tool, ToolCall, ToolConstrainedSampling, Transport, Usage,
    UserMessageContent,
};
use pi_durable_rs_ai::utils::identity::ClientIdentity;
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_chord::watch::WatchHandle;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_telemetry::TelemetryContext;
use serde::{Deserialize, Serialize};

use crate::env::{ExecutionEnv, ShellOutputSkip, ShellOutputWindow};
use crate::harness::inbox::WithdrawnInput;
use crate::harness::live::RunFailureReason;
use crate::harness::scheduler::{
    BlockedReason, InvocationRuntime, TypedRuntime, to_json, typed_record,
};
use crate::harness::task_graph::{TaskGraph, TaskGraphWatch};
use crate::harness::usage::UsageState;
use crate::harness::view::{ConversationView, ConversationWindow};
use crate::signals::{SignalKey, SignalResult, SignalState, SignalToken};
use crate::types::{
    CommitChangeFn, CommitOptions, ConversationId, ConversationOwnership, ConversationRecord,
    CreatableTask, Cursor, DocumentObserver, DocumentReader, EntryDraft, EntryId, EntryQuery,
    EntryRecord, JoinPolicy, Observation, Observer, Page, PhaseHandler, Report, Session, SetTimer,
    SubmissionId, SubmissionNotify, SubmissionRecord, Task, TaskId, TaskOptions, TaskRecord, Tx,
    WakeReason,
};

/// JSON object of tool arguments and other plain records, outside documents.
pub type JsonMap = serde_json::Map<String, JsonValue>;

/// What a commit callback of an object-safe API returns: any value, taken back with [`downcast_commit`].
pub type CommitValue = Box<dyn Any + Send>;

/// The value a [`CommitValue`] holds; `None` when it holds another type.
pub fn downcast_commit<T: 'static>(value: CommitValue) -> Option<T> {
    value.downcast::<T>().ok().map(|value| *value)
}

/// Provider and model ID resolved through pi-ai `Models`.
///
/// The stored object passes on as it is: `Agent.model` is `pi.agent`'s `model`, a generation or compaction checkpoint
/// stores it, and `configure()` stores a copy of `change.model`. So a reference read from JSON keeps the order
/// of its keys and the keys it does not model in `json` and writes them back; one built with [`ModelRef::new`] writes
/// `provider`, then `modelId`. Equality compares the unmodeled values too and ignores the order, as `toEqual` does.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct ModelRef {
    pub provider: String,
    pub model_id: String,
    /// The order of the keys it was read with and the keys it does not model.
    #[serde(skip)]
    pub json: pi_durable_rs_ai::types::MessageJson,
}

pi_durable_rs_ai::keeps_message_json!(ModelRef, ["provider", "modelId"]);

impl ModelRef {
    /// `{ provider, modelId }`.
    pub fn new(provider: impl Into<String>, model_id: impl Into<String>) -> Self {
        Self {
            provider: provider.into(),
            model_id: model_id.into(),
            json: Default::default(),
        }
    }
}

pub type UserInput = UserMessageContent;

/// The entry an input is placed as, instead of `pi.user`: an application kind, and data the transcript shows, such as
/// its author. Its model message is still the input's user message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InputEntry {
    pub kind: String,
    /// `data?: JsonValue`: `null` is a value and is kept, only an absent `data` is `None`.
    #[serde(
        default,
        deserialize_with = "crate::types::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<JsonValue>,
}

/// Host submission: user input that may start a run, a passive entry write, or a continue: a run without a new user
/// message, for an idle conversation whose context the model still owes an answer (it ends in a user message or tool
/// results, for example after a run that ended without an answer).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionDraft {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// When the submission settles, deliver `SubmissionSettled` (the settled record) to `notify.taskId` under
    /// `notify.key`, in the settling commit; a delivery the task refuses (`closed`, `not_found`) fails nothing. A
    /// submission that settles before the task sleeps on the key wakes the sleep at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<SubmissionNotify>,
    #[serde(flatten)]
    pub draft: SubmissionDraftKind,
}

/// The members of `SubmissionDraft`, by `type`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum SubmissionDraftKind {
    Input(InputSubmissionDraft),
    Write {
        entry: EntryDraft,
    },
    /// Start a run on the context as it is, without a user message. Only when idle: a busy conversation rejects it
    /// with `ConversationBusy`, and it never queues. Items kept in `pi.inbox` are placed first and join the run. A
    /// context with nothing to answer (empty, or ending in an answer, also a text answer cut off at its output limit)
    /// ends the run without a request, `unanswered` with `nothing_to_answer`. A cut-off answer with tool calls is
    /// continued: its calls never ran, and the context ends in their error results (`missing_result`).
    Continue,
}

/// The `input` member of `SubmissionDraft`, without the fields every member has.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputSubmissionDraft {
    pub content: UserInput,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when_busy: Option<WhenBusy>,
    /// `reject`: an idle conversation (no run) rejects the input with `ConversationIdle` and writes nothing, so the
    /// input never starts a run of its own. With `whenBusy: "steer"` it steers the current run or is refused; a run
    /// that answered and waits for its `afterRun` tasks is still busy, and such an input queues and starts the next
    /// run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when_idle: Option<WhenIdle>,
    /// What `Conversation.abort()` and abort cascades do with the input while it is queued: `withdraw` (default)
    /// settles it `unanswered` with reason `aborted`; `keep` leaves it queued, as a failed run leaves its queue under
    /// `afterFailedRun: "keep"`, so the next input places it and that run answers it. For input its sender cannot
    /// take back, such as another agent's message. `Submission.abort()` withdraws it either way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_abort: Option<OnAbort>,
    /// Place the input as this entry; default `pi.user` without data. `pi.` kinds are reserved for pi core.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<InputEntry>,
}

/// `SubmissionDraft.whenBusy` of an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WhenBusy {
    Steer,
    FollowUp,
    Reject,
}

/// `SubmissionDraft.whenIdle` of an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WhenIdle {
    Reject,
}

/// `SubmissionDraft.onAbort` of an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnAbort {
    Withdraw,
    Keep,
}

/// A submission record whose `status` is `done` or `unanswered`.
pub type SettledSubmissionRecord = SubmissionRecord;

/// What `Submission.abort()` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionAbortResult {
    Aborted,
    AlreadyPlaced,
    Settled,
}

/// Awaitable host object for one durably admitted submission. Each operation does its first part at the call
/// (checks, `resume()`, its place on the Session line), not at the first poll.
pub trait Submission: Send + Sync {
    fn id(&self) -> SubmissionId;
    fn status(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<SubmissionRecord, AbortReason>>;
    fn wait(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledSubmissionRecord, AbortReason>>;
    fn abort(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<SubmissionAbortResult, AbortReason>>;
}

/// A task record whose state is `terminal`.
pub type SettledTask<R = JsonValue> = TaskRecord<JsonValue, JsonValue, R>;

/// What the registry and the scheduler read of an erased task definition (`AnyTask.definition`).
pub trait AnyTaskDefinition: CreatableTask + Any {
    /// The phases of the definition, by name, in definition order.
    fn phases(&self) -> Vec<String>;
    /// Whether the definition has `migrate`.
    fn has_migrate(&self) -> bool;
    /// The definition's hooks (its `H`), if any.
    fn hooks(&self) -> Option<&(dyn Any + Send + Sync)>;
    /// The typed task, for downcasting to `Task<I, S, R, H>`.
    fn as_any(&self) -> &dyn Any;
    /// Run the phase handler `phase` (the checkpoint's `phase`) with the stored record, through a typed runtime over
    /// the invocation's erased one. A phase the definition lacks fails.
    fn run_phase(
        &self,
        phase: &str,
        task: TaskRecord,
        runtime: Arc<InvocationRuntime>,
        context: Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>>;
    /// Run the abort handler with the stored record.
    fn run_abort(
        &self,
        task: TaskRecord,
        runtime: Arc<InvocationRuntime>,
        context: Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>>;
    /// `migrate(input, checkpoint, from)` on JSON; `None` for a definition without `migrate`.
    fn migrate_json(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from: u32,
    ) -> Option<Result<(JsonValue, JsonValue), AbortReason>>;
}

impl<I, S, R, H> AnyTaskDefinition for Task<I, S, R, H>
where
    I: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    S: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    R: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    H: Send + Sync + 'static,
{
    fn run_phase(
        &self,
        phase: &str,
        task: TaskRecord,
        runtime: Arc<InvocationRuntime>,
        context: Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        let Some(handler) = self.definition.phases.get(phase).cloned() else {
            let message = format!("Task {} has no phase {phase}", self.definition.name);
            return Box::pin(async move {
                Err(AbortReason::error(pi_durable_rs_chord::watch::PlainError {
                    message,
                }))
            });
        };
        run_handler(handler, task, runtime, context)
    }

    fn run_abort(
        &self,
        task: TaskRecord,
        runtime: Arc<InvocationRuntime>,
        context: Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        run_handler(self.definition.abort.clone(), task, runtime, context)
    }

    fn migrate_json(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from: u32,
    ) -> Option<Result<(JsonValue, JsonValue), AbortReason>> {
        let migrate = self.definition.migrate.as_ref()?;
        Some(
            migrate(input, checkpoint, from).and_then(|migrated| {
                Ok((to_json(&migrated.input)?, to_json(&migrated.checkpoint)?))
            }),
        )
    }

    fn phases(&self) -> Vec<String> {
        self.definition.phases.keys().cloned().collect()
    }

    fn has_migrate(&self) -> bool {
        self.definition.migrate.is_some()
    }

    fn hooks(&self) -> Option<&(dyn Any + Send + Sync)> {
        self.definition
            .hooks
            .as_ref()
            .map(|hooks| hooks as &(dyn Any + Send + Sync))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Erased executable task definition stored in the registry.
#[derive(Clone)]
pub struct AnyTask {
    pub definition: Arc<dyn AnyTaskDefinition>,
}

/// Run a typed handler with the stored record, read as its types.
fn run_handler<I, S, R, H>(
    handler: PhaseHandler<I, S, R, H>,
    task: TaskRecord,
    runtime: Arc<InvocationRuntime>,
    context: Context,
) -> BoxFuture<'static, Result<(), AbortReason>>
where
    I: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    S: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    R: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    H: Send + Sync + 'static,
{
    let task = match typed_record::<I, S, R>(&task) {
        Ok(task) => task,
        Err(error) => return Box::pin(async move { Err(error) }),
    };
    handler(
        task,
        Arc::new(TypedRuntime::<I, S, R, H>::new(runtime)),
        context,
    )
}

impl AnyTask {
    /// The erased form of `task`.
    pub fn new<I, S, R, H>(task: Task<I, S, R, H>) -> Self
    where
        I: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
        S: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
        R: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
        H: Send + Sync + 'static,
    {
        Self {
            definition: Arc::new(task),
        }
    }

    /// The registered task kind.
    pub fn name(&self) -> &str {
        self.definition.name()
    }

    /// Whether both are the same definition object.
    pub fn same(&self, other: &AnyTask) -> bool {
        Arc::ptr_eq(&self.definition, &other.definition)
    }
}

impl<I, S, R, H> From<Task<I, S, R, H>> for AnyTask
where
    I: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    S: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    R: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    H: Send + Sync + 'static,
{
    fn from(task: Task<I, S, R, H>) -> Self {
        Self::new(task)
    }
}

impl std::fmt::Debug for AnyTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnyTask")
            .field("name", &self.definition.name())
            .field("version", &self.definition.version())
            .finish()
    }
}

/// What `Conversation.abort()` did besides marking tasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConversationAbortResult {
    /// The queued inputs it withdrew in its commit, settled `unanswered` with reason `aborted`: the conversation's and
    /// those of the other conversations it reached, each conversation's in ID order. A host can hand them back to their
    /// senders.
    pub withdrawn: Vec<WithdrawnInput>,
}

/// Options of `Conversation.abort()`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConversationAbortOptions {
    /// Cross background boundaries: mark every live task reached ignoring the background flag when the abort is
    /// admitted, withdraw the queued inputs of every conversation reached, and wait until those tasks are terminal and
    /// the conversation is ordinarily idle. Background work created afterwards is neither marked nor awaited.
    pub background: Option<bool>,
}

/// Invocation-bound conversation operations for tasks and tools. Rejects after the invocation ends. `submit` and
/// `admit` take any submission, as `Conversation.submit()` and `Conversation.admit()`: a subagent's conversation is an
/// ordinary one, so a tool may also continue it, and a task may admit a submission in the same commit as its own
/// writes (`runtime.commit()`); entries the admission appends there carry the task's `byTaskId`. `admit` also rejects
/// once the invocation is aborted.
#[async_trait]
pub trait ConversationHandle: Send + Sync {
    fn id(&self) -> ConversationId;
    fn submit(
        &self,
        submission: SubmissionDraft,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Submission>, AbortReason>>;
    fn admit<'a>(
        &'a self,
        tx: &'a dyn Tx,
        submission: SubmissionDraft,
    ) -> BoxFuture<'a, Result<SubmissionId, AbortReason>>;
    /// `Conversation.abort()`: withdraw queued inputs, abort the ordinary ownership scope, and wait until it is idle.
    fn abort(
        &self,
        context: &Context,
        options: Option<ConversationAbortOptions>,
    ) -> BoxFuture<'static, Result<ConversationAbortResult, AbortReason>>;
    /// Resolve when the conversation's ordinary ownership scope has no live non-background task.
    fn wait_for_idle(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>>;
}

/// Post-tools controls requested by a tool result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolControl {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add_tools: Option<Vec<String>>,
    /// End the run without another model request when every result of the round sets it to `true`; `false` is a
    /// no-op.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminate: Option<bool>,
    /// Start a new context with this text as its user message, as `reset(handoff)` writes, and continue the run
    /// there. The last handoff in call order wins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<String>,
}

/// Remark about a call for the model and the UI, such as truncation or a spill path; never part of the tool's data.
///
/// Fields in the order the TypeScript pi-durable writes them, `{ severity, code, message }`. A diagnostic read from
/// JSON, such as one a tool reported and one read from storage, keeps the order it was read with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(remote = "Self")]
pub struct ToolDiagnostic {
    pub severity: ToolDiagnosticSeverity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub message: String,
    #[serde(skip)]
    pub key_order: crate::types::KeyOrder,
}

const TOOL_DIAGNOSTIC_KEY_ORDER: &[&str] = &["severity", "code", "message"];

crate::types::keep_key_order!(ToolDiagnostic, TOOL_DIAGNOSTIC_KEY_ORDER);

/// `ToolDiagnostic.severity`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolDiagnosticSeverity {
    Info,
    Warn,
    Error,
}

/// What a tool returns, on three channels: `output` for the model, `structuredOutput` for programs that call the tool
/// (`executeTool()` callers, code mode scripts), and `details` for UIs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolExecutionResult {
    /// For the model. Omitted: the retained `output()` text.
    ///
    /// In an `Arc` so the Harness can tell whether an `afterTool` hook kept the array it
    /// was given (`Arc::ptr_eq`) or built a new one, even an equal one. Cloning the result keeps the identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Arc<Vec<TextOrImageContent>>>,
    /// For programs. Required unless `isError` when the tool declares `structuredOutputSchema`, and validated against
    /// it; not allowed without one, where programs get the output itself
    /// (`NestedToolExecutionResult.structuredOutput`).
    #[serde(
        default,
        deserialize_with = "crate::types::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub structured_output: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    /// Omitted: the last `details()` value becomes the details.
    #[serde(
        default,
        deserialize_with = "crate::types::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub details: Option<JsonValue>,
    /// Added after those recorded through `api.diagnostic()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostics: Option<Vec<ToolDiagnostic>>,
    /// Spend of the execution itself, such as a model call; stored on the result and in `pi.usage.tools`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<ToolControl>,
}

/// Result of a nested call, as `executeTool()` returns it. Programs read `structuredOutput`; the output for the model
/// is not kept, and `control` does not apply.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedToolExecutionResult {
    /// The nested call's tool task.
    pub task_id: TaskId,
    /// The tool's value for programs. A tool with `structuredOutputSchema`: its validated `structuredOutput`, also on
    /// an error result that has one; absent otherwise, and an error's text is then in an error diagnostic. A tool
    /// without: its bounded output, success or error, as a string for one text item, an `ImageContent` for one image,
    /// `""` for none, and the content list otherwise. Absent on an error result the Harness wrote itself (unavailable,
    /// invalid, blocked, interrupted, aborted); `diagnostics` say what went wrong.
    #[serde(
        default,
        deserialize_with = "crate::types::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub structured_output: Option<JsonValue>,
    /// The tool ran and declares `structuredOutputSchema`: `structured_output` is its value, not its output.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub structured: bool,
    pub is_error: bool,
    #[serde(
        default,
        deserialize_with = "crate::types::present",
        skip_serializing_if = "Option::is_none"
    )]
    pub details: Option<JsonValue>,
    pub diagnostics: Vec<ToolDiagnostic>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    /// Execution time of the attempt that produced the result; absent when it never executed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    /// What the call acted on, as its tool's `subject()` says from the call's final arguments, for a caller that lists
    /// its calls (code mode's `details.calls`). Absent when the tool declares none; when the call never reached intent
    /// (the tool was unavailable, its arguments invalid, a hook blocked it); when the tool no longer resolved after
    /// intent or the last abort attempt skipped the hooks; for a result synthesized for a faulted or orphaned task; and
    /// when the subject was dropped (too long, not strict JSON, or an error: a `subject_dropped` warning says why).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<JsonMap>,
}

/// What `execute()` returns instead of a result to park the call: kind `sleep` until `until`,
/// for `signals`, or both; or kind `wait` for tasks the call's task owns (`on`). The call holds no invocation
/// meanwhile, then runs `execute()` again with the same arguments, `api.wake` saying why, and `api.checkpoint` set to
/// `checkpoint`.
///
/// The checkpoint is in a `DropDeep`. Tool code may park with one nested deeper than `MAX_DEPTH`, which the park commit
/// refuses with a RangeError; until then the park is cloned, compared, formatted and dropped, also by a base's park
/// list that shares it, and none of those may recurse once per level.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ToolPark {
    Sleep {
        #[serde(
            default,
            deserialize_with = "crate::types::present",
            skip_serializing_if = "Option::is_none"
        )]
        checkpoint: Option<pi_durable_rs_js::DropDeep>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signals: Option<Vec<SignalKey>>,
    },
    Wait {
        #[serde(
            default,
            deserialize_with = "crate::types::present",
            skip_serializing_if = "Option::is_none"
        )]
        checkpoint: Option<pi_durable_rs_js::DropDeep>,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
}

/// What `execute()` returns: a result, or a park (`ToolExecutionResult | ToolPark`). A park is an `Arc` because the
/// Harness tells a wrapper's park from its base's by identity (parks.rs): a clone of the `Arc` is the same park, and a
/// park built anew is another one even when its value is equal.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant, reason = "values are passed by value")]
pub enum ToolReturn {
    Result(ToolExecutionResult),
    Park(Arc<ToolPark>),
}

impl ToolReturn {
    /// A return that parks on a new park object.
    pub fn park(park: ToolPark) -> Self {
        Self::Park(Arc::new(park))
    }
}

/// Whether the tools of one round run at once or one after another in call order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolExecutionMode {
    Parallel,
    Sequential,
}

/// How many queued items of one mode a boundary places: the first, or all of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum QueueMode {
    #[serde(rename = "all")]
    All,
    #[serde(rename = "one-at-a-time")]
    OneAtATime,
}

/// A chunk of running output for `ToolExecutionApi::output`: text, or bytes (`Uint8Array`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputChunk<'a> {
    Text(&'a str),
    Bytes(&'a [u8]),
}

/// What `ToolExecutionApi::retained_output` returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedOutput {
    pub text: String,
    pub truncated: bool,
}

/// The options of `ToolExecutionApi::create_task`: `TaskOptions` without `conversationId`, with a `key`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolTaskOptions {
    /// `conversation_id` is ignored.
    pub task: TaskOptions,
    pub key: Option<String>,
}

/// The options of `ToolExecutionApi::execute_tool` and `execute_tool_started` (`wait` is which method).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NestedCallOptions {
    pub key: Option<String>,
    pub progress: Option<bool>,
    /// The call names a tool of this namespace (`<namespace>__<tool>`) that may still arrive, as code mode calls a
    /// pending namespace's tools. The name resolves among the namespace's tools, the one of that exact name, else the
    /// only one that differs from it only in case and punctuation; the call runs, and hooks see it, under the tool's
    /// name. While the namespace is pending (`ToolNamespace::pending`) and the tool is missing, the call parks until a
    /// registry change brings it, a minute at most from its first wait; then it fails `tool_unavailable`, saying
    /// whether the namespace is still connecting or has no such tool.
    pub namespace: Option<String>,
}

/// Operations available to one tool invocation. A wrapper can wrap it in its own implementation. Every operation
/// rejects after the invocation ends.
pub trait ToolExecutionApi:
    DocumentObserver + DocumentReader + crate::harness::parks::ParkCarrier + Send + Sync
{
    fn task_id(&self) -> TaskId;
    fn conversation_id(&self) -> ConversationId;
    fn call_id(&self) -> &str;
    /// Who made this call: the model, or another tool through `execute_tool()`. No program reads the
    /// `structured_output` of a model's call, so a tool can skip costly work for its value there, never the value
    /// itself.
    fn caller(&self) -> ToolCaller;
    /// Why this run started after a park; `None` on a fresh call, and in `cancel`.
    fn wake(&self) -> Option<WakeReason>;
    /// What the call last parked with; `None` on a fresh call or after a park without one.
    fn checkpoint(&self) -> Option<JsonValue>;
    /// The tool task's phase snapshot.
    fn registry(&self) -> Arc<dyn RegistrySnapshot>;
    /// The calling conversation's agent, as the tool task's phase resolved it.
    fn agent<'a>(&'a self, context: &'a Context) -> BoxFuture<'a, Result<Agent, AbortReason>>;
    /// The current `HarnessOptions.models`, read at each access: the catalog, credentials, and request transforms.
    fn models(&self) -> Arc<dyn Models>;
    /// Built by `HarnessOptions.env` for this call; `None` without an environment.
    fn env(&self) -> Option<Arc<dyn ExecutionEnv>>;
    /// The Harness clock (`HarnessOptions.now`), for times a rerun after a restart compares against. Fails once the
    /// invocation ended.
    fn now(&self) -> Result<f64, AbortReason>;
    /// Append running output; it becomes the result's `output` when the result omits it. `skipped` counts output
    /// omitted before the chunk, as reported by an environment given `outputWindow` (`ShellOutputInfo.skipped`).
    /// Fails after the run ended, and for `skipped` when the tool keeps the head of its output.
    fn output(
        &self,
        chunk: OutputChunk<'_>,
        skipped: Option<ShellOutputSkip>,
    ) -> Result<(), AbortReason>;
    /// The tail this call's output keeps and the pace of its progress commits, for `ShellExecOptions.window`; `None`
    /// when the tool keeps the head of its output, which cannot accept skips. A wrapper that replaces `output` and
    /// transforms text must also replace this with `None`, so neither skipped text nor the complete output a tool reads
    /// back from a file (`bash` does for programs) bypasses its transform.
    fn output_window(&self) -> Option<ShellOutputWindow>;
    /// The output retained so far, as the model will see it when the result omits `output`, and whether earlier
    /// output was dropped; for a tool that also returns that text in its `structuredOutput`. Fails after the run ended.
    fn retained_output(&self) -> Result<RetainedOutput, AbortReason>;
    /// Record a model-visible remark about this call. Fails after the run ended.
    fn diagnostic(&self, diagnostic: ToolDiagnostic) -> Result<(), AbortReason>;
    /// Replace running details; the last value becomes the result details when the result omits `details`.
    fn details<'a>(
        &'a self,
        value: JsonValue,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<(), AbortReason>>;
    /// A commit of this call's task; `options` may defer storing it (`CommitPersistence`). The commit takes its place
    /// on the line at the call, not at the first poll, as `TaskRuntime::commit` does.
    fn commit(
        &self,
        change: CommitChangeFn<'static, CommitValue>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<CommitValue, AbortReason>>;
    fn memo<'a>(
        &'a self,
        name: &'a str,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<JsonValue>, AbortReason>>;
    fn memo_or<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<JsonValue, AbortReason>>;
    /// A signal key's committed state in this call's task, as `TaskRuntime.readSignal()`.
    fn read_signal<'a>(
        &'a self,
        token: &'a SignalToken,
        key: &'a str,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<SignalState>, AbortReason>>;
    /// Create a task in one commit. A child task of a tool that is not replay-safe defaults to `abandonOnRestart`: the
    /// tool never resumes after a restart, so nothing awaits the child then. With a `key`, validated like a nested
    /// call's, the task is recorded under it in the same commit, and a later call with the key, in this run, a rerun,
    /// or a run after a wake, returns that task; another task kind, other input, or a key a nested call uses throws.
    /// After a wake (`wake` set) a key is required.
    fn create_task<'a>(
        &'a self,
        task: &'a dyn CreatableTask,
        input: JsonValue,
        options: ToolTaskOptions,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<TaskId, AbortReason>>;
    fn get_task<'a>(
        &'a self,
        id: TaskId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<TaskRecord>, AbortReason>>;
    fn wait_for_task<'a>(
        &'a self,
        id: TaskId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<SettledTask, AbortReason>>;
    /// Invocation-bound handle of an existing conversation, such as one this tool created in `commit()`.
    fn conversation<'a>(
        &'a self,
        id: ConversationId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>>;
    /// Run tool `name` as a nested call of this one and wait for its result. The nested call is its own `pi.tool`
    /// task, owned by this call: it resolves the tool among the conversation's tools, validates, runs the `ToolTask`
    /// hooks (which see `call.parent`), applies output limits and the tool's replay policy, and reports progress in
    /// `pi.live.nestedTools`. Its result returns here instead of entering the transcript. A call that is blocked,
    /// invalid, throws, is interrupted, or is aborted returns an `isError` result.
    ///
    /// The nested call's key names it within this call; its call ID is `<callId>/<key>`. By default the key is the
    /// call's position among this invocation's nested calls, `1`, `2`, ... An explicit `key` must be non-empty,
    /// without `/`, not `__proto__`, and not a positive integer, so it never collides with a default one. After a wake
    /// (`wake` set) the same position may mean another call, so a key is required. A rerun of a replay-safe tool that
    /// makes a call with a used key, by calling in the same order or by passing the same `key`, gets that nested call
    /// back, finished or still running, instead of starting another. A nested call a crash interrupted before its
    /// result committed follows its own replay policy, so this is not exactly-once execution. Reusing a key with
    /// another tool or other arguments throws. A tool that is not replay-safe never reruns: after a restart, its
    /// unfinished nested calls are abandoned (`TaskOptions.abandonOnRestart`) before they run again.
    ///
    /// `progress: false` commits no running output, details, or diagnostics to the nested call's slot, only its
    /// status; the result still carries its details and diagnostics, and a schema-less tool's output as
    /// `structuredOutput`. An interrupted or aborted call's result is built from its slot, so it then has none of
    /// them. Either way, programs never get the partial output of an interrupted or aborted call.
    ///
    /// Nested calls run as soon as they are made, whatever their `executionMode`; the caller decides what runs at once
    /// by what it awaits. Cancelling `context` stops only the wait; the nested call runs on. When this call settles,
    /// nested calls it left running are aborted first. A nested result's `usage` is already counted under its tool; a
    /// result that passes it on counts it again. Rejects, instead of returning a result, once `execute()` has
    /// returned, when this call is aborted, or when the Harness closes.
    ///
    /// Awaiting a nested call holds this call's invocation for as long as it takes, also while it is parked; a tool
    /// that starts calls with `execute_tool_started` and parks on their tasks (`ToolPark::Wait`) lets the Session go
    /// idle instead.
    fn execute_tool<'a>(
        &'a self,
        name: &'a str,
        args: JsonValue,
        context: &'a Context,
        options: Option<NestedCallOptions>,
    ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>>;
    /// As `execute_tool` (`wait: false`), but returns once the nested call is started or found, with a handle to its
    /// result.
    fn execute_tool_started<'a>(
        &'a self,
        name: &'a str,
        args: JsonValue,
        context: &'a Context,
        options: Option<NestedCallOptions>,
    ) -> BoxFuture<'a, Result<Arc<dyn NestedToolCall>, AbortReason>>;
}

/// A nested call started without waiting for it (`executeTool()` with `wait: false`).
pub trait NestedToolCall: Send + Sync {
    /// The nested call's tool task, for a park's `wait.on`.
    fn task_id(&self) -> TaskId;
    /// The stored result once the nested call is terminal; otherwise waits for it.
    fn result<'a>(
        &'a self,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>>;
}

/// `ToolRegistration.replay`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolReplay {
    Safe,
    Unsafe,
}

/// Who makes a call: the model, or another tool. `ToolRegistration.callers` lists who may, and
/// `ToolExecutionApi::caller` says who did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolCaller {
    Model,
    Tools,
}

/// `ToolRegistration.outputLimits.retain`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OutputRetain {
    Head,
    Tail,
}

/// `ToolRegistration.outputLimits`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolOutputLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lines: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain: Option<OutputRetain>,
}

/// `ToolRegistration.prepareArguments`.
pub type PrepareArguments = Arc<dyn Fn(&JsonValue) -> Result<JsonValue, AbortReason> + Send + Sync>;

/// What a nested call that completed without error came to, as its tool's `subject()` reads it: its result's
/// `structuredOutput` and `details` (the last `details()` value where the result gave none).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolOutcome {
    pub structured_output: Option<JsonValue>,
    pub details: Option<JsonValue>,
}

/// `ToolRegistration.subject`: what a call with these final arguments, and for a call that completed without error
/// this outcome, acts on.
pub type ToolSubject =
    Arc<dyn Fn(&JsonMap, Option<&ToolOutcome>) -> Result<JsonMap, AbortReason> + Send + Sync>;

/// `ToolRegistration.execute`.
pub type ToolExecute = Arc<
    dyn Fn(
            JsonValue,
            Arc<dyn ToolExecutionApi>,
            Context,
        ) -> BoxFuture<'static, Result<ToolReturn, AbortReason>>
        + Send
        + Sync,
>;

/// `ToolRegistration.cancel`.
pub type ToolCancel = Arc<
    dyn Fn(
            JsonValue,
            Arc<dyn ToolExecutionApi>,
            Context,
        ) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + Sync,
>;

/// Executable tool registered in a registry. Only pi-ai `Tool` fields (`name`, `description`, `parameters`,
/// `constrainedSampling`) enter the transcript. `args` are typed by `parameters` (any JSON Schema object), which the
/// Harness validates them against before `execute()`.
#[derive(Clone)]
pub struct ToolRegistration {
    pub name: String,
    pub description: String,
    pub parameters: JsonValue,
    pub constrained_sampling: Option<ToolConstrainedSampling>,
    /// The tool's own code-mode namespace, over its extension's: an extension whose tools fall into several namespaces
    /// (one per MCP server) declares each with its tools.
    pub namespace: Option<ToolNamespace>,
    /// Whether an interrupted execution may rerun on recovery. Default `unsafe`.
    pub replay: Option<ToolReplay>,
    /// Default: the settings' `toolExecution`. One sequential call makes its whole round sequential.
    pub execution_mode: Option<ToolExecutionMode>,
    /// Repair arguments models commonly get wrong before validation, such as a JSON string where an array belongs.
    /// Must be pure and must not mutate `args`: it runs again when a call is retried before its intent is recorded.
    /// Its result is still validated against `parameters`.
    pub prepare_arguments: Option<PrepareArguments>,
    /// Schema of `structuredOutput`, which programs that call the tool receive. Omitted: they receive the result's
    /// bounded output, success or error, as `NestedToolExecutionResult.structuredOutput` describes.
    pub structured_output_schema: Option<JsonValue>,
    /// What a call of this tool acts on, for a caller that lists its nested calls (code mode's `details.calls`), kept
    /// whole where the arguments are cut for display: a small object from the call's recorded final arguments (after
    /// `prepareArguments`, validation and `beforeTool`, as stored, whatever `execute` later does with the value it
    /// gets), such as the path a file tool acts on, and, for a call that completed without error, its outcome: what
    /// came of it (a terminal the call opened, a thing it made), which no argument names. Pure and fast: called when a
    /// nested call that reached intent settles, whatever its ending, never for a model-issued call; once per settling
    /// attempt, so again when an abort wins before the result's commit or a crash cuts the attempt off. Only the
    /// committed result keeps a value, and a stored result is never computed again. Its compact JSON may have at most
    /// 1,024 characters (every listed call of a script keeps it, and a script's calls are not bounded in number): a
    /// longer subject, a value that is not strict JSON, or an error is dropped, never cut, with a `subject_dropped`
    /// warning in the nested result and a report (`HarnessOptions.onReport`).
    pub subject: Option<ToolSubject>,
    /// Who may call the tool: the model, other tools through `executeTool()`, or both (default). A code mode tool is
    /// `["model"]`, so scripts cannot start scripts; tools behind code mode, such as MCP tools, can be `["tools"]`, so
    /// the model is never offered them.
    pub callers: Option<Vec<ToolCaller>>,
    /// Not offered to the model until loaded: the model gets the tool only when `modelTools` names it, in its array or
    /// its `add`, which `control.addTools` (from a tool such as `tool_search`) writes. Other tools can call it any
    /// time.
    pub deferred: bool,
    pub output_limits: Option<ToolOutputLimits>,
    /// A result, or a park (`ToolPark`): the call runs `execute()` again once woken.
    pub execute: ToolExecute,
    /// Clean up the external work of a call that parked, when it is aborted while no code of the tool runs:
    /// `api.checkpoint` is the last park's, `api.wake` `None`, and it starts no nested calls or
    /// tasks. May run more than once, so idempotent. A throw is reported and the call still ends.
    pub cancel: Option<ToolCancel>,
}

impl ToolRegistration {
    /// The pi-ai `Tool` fields, as they enter the transcript.
    pub fn tool(&self) -> Tool {
        Tool {
            name: self.name.clone(),
            description: self.description.clone(),
            parameters: self.parameters.clone(),
            constrained_sampling: self.constrained_sampling.clone(),
        }
    }
}

impl std::fmt::Debug for ToolRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolRegistration")
            .field("name", &self.name)
            .field("description", &self.description)
            .field("parameters", &self.parameters)
            .field("namespace", &self.namespace)
            .field("replay", &self.replay)
            .field("execution_mode", &self.execution_mode)
            .field("callers", &self.callers)
            .field("deferred", &self.deferred)
            .field("output_limits", &self.output_limits)
            .finish_non_exhaustive()
    }
}

/// A tool type a registry holds (`Tool extends ToolRegistration`): `ToolRegistration` itself, or a host type that
/// carries one.
pub trait AsToolRegistration: Clone + Send + Sync + 'static {
    fn registration(&self) -> &ToolRegistration;
    /// The registration to change.
    fn registration_mut(&mut self) -> &mut ToolRegistration;
}

impl AsToolRegistration for ToolRegistration {
    fn registration(&self) -> &ToolRegistration {
        self
    }

    fn registration_mut(&mut self) -> &mut ToolRegistration {
        self
    }
}

/// Input to system prompt section rendering for one request preparation.
#[derive(Clone)]
pub struct PromptInput<T: AsToolRegistration = ToolRegistration> {
    pub conversation_id: ConversationId,
    /// The request's resolution; `agent.tools` are the tools offered in this request.
    pub agent: Agent<T>,
    /// Built by `HarnessOptions.env` for this preparation; `None` without an environment.
    pub env: Option<Arc<dyn ExecutionEnv>>,
    /// Sections already in effect after replaying the active transcript.
    pub shown: IndexMap<String, String>,
    /// Committed document reads.
    pub read: Arc<dyn DocumentReader>,
}

/// `PromptSection.render`: the section's text, or `None` for no section in this request.
pub type RenderSection<T> = Arc<
    dyn Fn(PromptInput<T>, Context) -> BoxFuture<'static, Result<Option<String>, AbortReason>>
        + Send
        + Sync,
>;

/// One system prompt section; the agent's sections render in order before each request.
pub struct PromptSection<T: AsToolRegistration = ToolRegistration> {
    /// Names the section, unique in its extension; `instructions` is reserved. A tagged section's key matches
    /// `^[a-z][a-z0-9_-]*$` (it is the tag); an untagged one's is any non-empty text, such as a file's path.
    pub key: String,
    pub render: RenderSection<T>,
    /// Default true: wrap the text as `<key>\n...\n</key>`.
    pub tag: Option<bool>,
}

impl<T: AsToolRegistration> Clone for PromptSection<T> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            render: self.render.clone(),
            tag: self.tag,
        }
    }
}

impl<T: AsToolRegistration> std::fmt::Debug for PromptSection<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PromptSection")
            .field("key", &self.key)
            .field("tag", &self.tag)
            .finish_non_exhaustive()
    }
}

/// Built by `hook()`; matches tasks by name. `handlers` holds the task's hook map (its `H`).
#[derive(Clone)]
pub struct HookRegistration {
    pub task: String,
    pub handlers: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for HookRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HookRegistration")
            .field("task", &self.task)
            .finish_non_exhaustive()
    }
}

/// `Wrap.wrap` of a tool; `Err` is its throw.
pub type WrapTool<T> = Arc<dyn Fn(T) -> Result<T, AbortReason> + Send + Sync>;
/// `Wrap.wrap` of a section; `Err` is its throw.
pub type WrapSection<T> =
    Arc<dyn Fn(PromptSection<T>) -> Result<PromptSection<T>, AbortReason> + Send + Sync>;

/// Built by `wrapTool()` and `wrapSection()`; targets a tool name or a section key. Wrappers are pure.
pub enum Wrap<T: AsToolRegistration = ToolRegistration> {
    Tool {
        tool: String,
        wrap: WrapTool<T>,
    },
    Section {
        section: String,
        wrap: WrapSection<T>,
    },
}

impl<T: AsToolRegistration> Clone for Wrap<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Tool { tool, wrap } => Self::Tool {
                tool: tool.clone(),
                wrap: wrap.clone(),
            },
            Self::Section { section, wrap } => Self::Section {
                section: section.clone(),
                wrap: wrap.clone(),
            },
        }
    }
}

/// A named group of tools for code mode: the extension that brings the tools declares it. The namespace's tools must
/// be named `<name>__<tool>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolNamespace {
    pub name: String,
    /// One line, shown in the `codemode` prompt section; `searchTools()` searches it.
    pub description: String,
    /// The longer how-to, returned only by `describeNamespace()`; `searchTools()` searches it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Its tools may still arrive (an MCP server connecting). A script may call `<name>__<tool>` before it is
    /// registered (`NestedCallOptions::namespace`): the nested call waits for it, a minute at most, and runs once it
    /// is there; once the namespace is no longer pending (the first declaration of its name decides), a tool still
    /// missing fails as unavailable.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pending: bool,
}

/// Named bundle of code; installed in a registry and selected by conversations by name.
pub struct Extension<T: AsToolRegistration = ToolRegistration> {
    pub name: String,
    /// The code-mode namespace of this extension's tools (a tool named by several extensions belongs to the first).
    /// The `codemode` section lists it while the extension is selected, also before it has any tools.
    pub namespace: Option<ToolNamespace>,
    /// Namespaces it declares besides its own and its tools', such as those of MCP servers whose tools are not there
    /// yet.
    pub namespaces: Option<Vec<ToolNamespace>>,
    pub tools: Option<Vec<T>>,
    pub sections: Option<Vec<PromptSection<T>>>,
    pub hooks: Option<Vec<HookRegistration>>,
    /// Apply where this extension is selected, in order.
    pub wraps: Option<Vec<Wrap<T>>>,
    /// Resolved by name for every task, whichever conversations select this extension.
    pub tasks: Option<Vec<AnyTask>>,
}

impl<T: AsToolRegistration> Extension<T> {
    /// An extension with only a name.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            namespace: None,
            namespaces: None,
            tools: None,
            sections: None,
            hooks: None,
            wraps: None,
            tasks: None,
        }
    }
}

impl<T: AsToolRegistration> Clone for Extension<T> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            namespace: self.namespace.clone(),
            namespaces: self.namespaces.clone(),
            tools: self.tools.clone(),
            sections: self.sections.clone(),
            hooks: self.hooks.clone(),
            wraps: self.wraps.clone(),
            tasks: self.tasks.clone(),
        }
    }
}

impl<T: AsToolRegistration> std::fmt::Debug for Extension<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Extension")
            .field("name", &self.name)
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

/// An installed tool with its extension, as `RegistrySnapshot.tools()` lists it.
pub struct ExtensionTool<T: AsToolRegistration = ToolRegistration> {
    pub extension: Arc<Extension<T>>,
    pub tool: T,
}

impl<T: AsToolRegistration> Clone for ExtensionTool<T> {
    fn clone(&self) -> Self {
        Self {
            extension: self.extension.clone(),
            tool: self.tool.clone(),
        }
    }
}

/// An installed section with its extension, as `RegistrySnapshot.sections()` lists it.
pub struct ExtensionSection<T: AsToolRegistration = ToolRegistration> {
    pub extension: Arc<Extension<T>>,
    pub section: PromptSection<T>,
}

impl<T: AsToolRegistration> Clone for ExtensionSection<T> {
    fn clone(&self) -> Self {
        Self {
            extension: self.extension.clone(),
            section: self.section.clone(),
        }
    }
}

/// Immutable view of one published registry state.
pub trait RegistrySnapshot<T: AsToolRegistration = ToolRegistration>: Send + Sync {
    fn installed(&self) -> Vec<Arc<Extension<T>>>;
    fn extension(&self, name: &str) -> Option<Arc<Extension<T>>>;
    /// Every installed tool with its extension, in install order. Names may repeat across extensions.
    fn tools(&self) -> Vec<ExtensionTool<T>>;
    fn sections(&self) -> Vec<ExtensionSection<T>>;
    /// Built-in and installed task definitions.
    fn tasks(&self) -> Vec<AnyTask>;
    fn task(&self, name: &str) -> Option<AnyTask>;
}

/// A registry listener: called synchronously after every publication.
pub type RegistryListener = Arc<dyn Fn() + Send + Sync>;

/// What `RegistryReader::subscribe` returns: removes the listener. `Err` is its throw, which the scheduler reports at
/// close.
pub type Unsubscribe = Arc<dyn Fn() -> Result<(), AbortReason> + Send + Sync>;

/// Read side of a registry consumed by a Harness.
pub trait RegistryReader<T: AsToolRegistration = ToolRegistration>: Send + Sync {
    /// Immutable view of the whole current registry.
    fn snapshot(&self) -> Arc<dyn RegistrySnapshot<T>>;
    /// Called synchronously after every publication; wakes the scheduler to reconsider blocked tasks. Returns the
    /// unsubscribe function.
    fn subscribe(&self, listener: RegistryListener) -> Unsubscribe;
}

/// Application-owned registry of extensions.
pub trait Registry<T: AsToolRegistration = ToolRegistration>: RegistryReader<T> {
    /// Install `extension`, or replace the installed extension with its name in place. Publishes at once.
    fn install(&self, extension: Arc<Extension<T>>) -> Result<(), AbortReason>;
    /// Remove the installed extension with `extension.name`, whichever object it is. A later install appends.
    fn uninstall(&self, extension: &Extension<T>);
}

/// `AgentState.extensions`: an array selects exactly these extensions, in order. An object edits the host default
/// selection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ExtensionSelection {
    Exactly(Vec<String>),
    Edit {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        add: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        remove: Option<Vec<String>>,
    },
}

/// `AgentState.tools`: filters the selected extensions' tools. An array enables exactly these, in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ToolSelection {
    Exactly(Vec<String>),
    Remove { remove: Vec<String> },
}

/// `AgentState.modelTools`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ModelToolSelection {
    Exactly(Vec<String>),
    Edit {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        remove: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        add: Option<Vec<String>>,
    },
}

/// Stored choices of one conversation; names, not objects. Unset fields follow the host.
///
/// The stored `pi.agent` object has its keys in the order they were first set, so both
/// `{ ..., cwd, tools }` and `{ ..., tools, cwd }` occur. A state read from JSON keeps that order and the keys it does
/// not model in `json` and writes them back, as [`ModelRef`] does.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct AgentState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ModelThinkingLevel>,
    /// An array selects exactly these extensions, in order. An object edits the host default selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<ExtensionSelection>,
    /// Filters the selected extensions' tools: the enabled tools. An array enables exactly these, in order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<ToolSelection>,
    /// Filters the enabled tools the model may call (`callers` includes `model`): the tools offered to it. Never
    /// widens: other tools can still call the ones it leaves out.
    /// - Unset: every such tool except deferred ones.
    /// - An array: exactly these, in order, deferred ones too.
    /// - An object: every such tool except deferred ones and those in `remove`, in registry order, followed by the
    ///   deferred tools in `add` that are not in `remove`, in `add` order. Names of tools that are not deferred or not
    ///   registered have no effect in `add`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_tools: Option<ModelToolSelection>,
    /// Rendered after every extension section, as the section `instructions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Directory within the environment's file system, passed to `HarnessOptions.env`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Tool rounds one run takes at most (`pi.live.run.turns`): the round that reaches it runs its tools, then the run
    /// ends `unanswered` with `turn_limit`. An integer, `1` or more; unset, no limit. Task-owned children and forks
    /// inherit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<f64>,
    /// This conversation's compaction settings over the harness's, field by field: its `modelOverrides` entry, then
    /// the harness's, then its own fields, then the harness-wide policy. Its `enabled: false` also beats the harness's
    /// model override. Task-owned children and forks inherit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<CompactionSettings>,
    /// This conversation's prompt cache retention over the harness's `stream.cacheRetention`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_retention: Option<CacheRetention>,
    /// The order of the keys it was read with and the keys it does not model.
    #[serde(skip)]
    pub json: pi_durable_rs_ai::types::MessageJson,
}

pi_durable_rs_ai::keeps_message_json!(
    AgentState,
    [
        "model",
        "thinkingLevel",
        "extensions",
        "tools",
        "modelTools",
        "instructions",
        "cwd",
        "maxTurns",
        "compaction",
        "cacheRetention"
    ]
);

/// `AgentChange.extensions`.
#[derive(Debug, Clone)]
pub enum ExtensionsChange {
    Exactly(Vec<Arc<Extension>>),
    Edit {
        add: Option<Vec<Arc<Extension>>>,
        remove: Option<Vec<Arc<Extension>>>,
    },
}

/// `AgentChange.tools`.
#[derive(Debug, Clone)]
pub enum ToolsChange {
    Exactly(Vec<ToolRegistration>),
    Remove(Vec<ToolRegistration>),
}

/// `AgentChange.modelTools`.
#[derive(Debug, Clone)]
pub enum ModelToolsChange {
    Exactly(Vec<ToolRegistration>),
    Edit {
        remove: Option<Vec<ToolRegistration>>,
        add: Option<Vec<ToolRegistration>>,
    },
}

/// A change to `pi.agent`: a given field replaces the stored one, `Some(None)` (`null`) clears it, `None`
/// (`undefined`) changes nothing.
#[derive(Debug, Clone, Default)]
pub struct AgentChange {
    pub model: Option<Option<ModelRef>>,
    pub thinking_level: Option<Option<ModelThinkingLevel>>,
    pub extensions: Option<Option<ExtensionsChange>>,
    pub tools: Option<Option<ToolsChange>>,
    /// Replaces the stored filter as a whole; tools loaded with `control.addTools` are in its `add`.
    pub model_tools: Option<Option<ModelToolsChange>>,
    pub instructions: Option<Option<String>>,
    pub cwd: Option<Option<String>>,
    /// `configure()` throws a `RangeError` unless it is an integer `1` or more (or `null`).
    pub max_turns: Option<Option<f64>>,
    /// Replaces the stored settings as a whole; `configure()` throws a `RangeError` unless every token count is an
    /// integer `0` or more.
    pub compaction: Option<Option<CompactionSettings>>,
    pub cache_retention: Option<Option<CacheRetention>>,
}

/// A conversation's agent resolved against a registry snapshot and the settings.
pub struct Agent<T: AsToolRegistration = ToolRegistration> {
    pub model: Option<ModelRef>,
    pub thinking_level: ModelThinkingLevel,
    pub extensions: Vec<Arc<Extension<T>>>,
    /// The tools a request offers, in order: enabled, callable by the model, and selected by `modelTools`.
    pub tools: Vec<T>,
    /// The tools nested calls (`executeTool()`) resolve among, in order: enabled and callable by tools.
    pub callable: Vec<T>,
    /// Enabled deferred tools the model may call and is not offered yet, in registry order: what `tool_search` loads.
    pub deferred: Vec<T>,
    /// Extension sections, then `instructions` when set.
    pub sections: Vec<PromptSection<T>>,
    pub instructions: Option<String>,
    pub cwd: Option<String>,
    /// Tool rounds one run takes at most (`pi.live.run.turns`): the round that reaches it runs its tools, then the run
    /// ends `unanswered` with `turn_limit`. An integer, `1` or more; unset, no limit. Task-owned children and forks
    /// inherit it.
    pub max_turns: Option<f64>,
    /// This conversation's compaction settings over the harness's (`AgentState.compaction`).
    pub compaction: Option<CompactionSettings>,
    /// This conversation's prompt cache retention over the harness's (`AgentState.cacheRetention`).
    pub cache_retention: Option<CacheRetention>,
}

impl<T: AsToolRegistration> Clone for Agent<T> {
    fn clone(&self) -> Self {
        Self {
            model: self.model.clone(),
            thinking_level: self.thinking_level,
            extensions: self.extensions.clone(),
            tools: self.tools.clone(),
            callable: self.callable.clone(),
            deferred: self.deferred.clone(),
            sections: self.sections.clone(),
            instructions: self.instructions.clone(),
            cwd: self.cwd.clone(),
            max_turns: self.max_turns,
            compaction: self.compaction.clone(),
            cache_retention: self.cache_retention,
        }
    }
}

/// Runs inside the creating commit, after the creation hook and the `agent` change. The conversation creation is
/// already a table write, so table reads here throw `ReadAfterWrite`; document access remains available.
pub type ConversationInit = Arc<
    dyn for<'t> Fn(&'t dyn Tx, ConversationId) -> BoxFuture<'t, Result<(), AbortReason>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct ConversationCreateOptions {
    pub ownership: ConversationOwnership,
    /// Applied in the creating commit after the creation hook's copy, before `init`.
    pub agent: Option<AgentChange>,
    pub init: Option<ConversationInit>,
}

/// Curated pi-ai request options; absent fields use pi-ai defaults.
///
/// The generation and compaction checkpoints store the host's object with the conversation's `cacheRetention` added
/// last, so its keys are in the order the host gave them. Options read from JSON keep that order and the keys they do
/// not model in `json` and write them back, as [`AgentState`] does.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct ConversationStreamOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<Transport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<f64>,
    /// WebSocket connection/open handshake timeout; stream idleness uses `timeoutMs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub websocket_connect_timeout_ms: Option<f64>,
    /// Custom token budgets for thinking levels on token-based providers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_budgets: Option<ThinkingBudgets>,
    /// Provider/SDK retries inside one request attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retry_delay_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_retention: Option<CacheRetention>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred: Option<DeferredOption>,
    /// The order of the keys it was read with or built in and the keys it does not model.
    #[serde(skip)]
    pub json: pi_durable_rs_ai::types::MessageJson,
}

pi_durable_rs_ai::keeps_message_json!(ConversationStreamOptions, CONVERSATION_STREAM_OPTION_KEYS);

const CONVERSATION_STREAM_OPTION_KEYS: [&str; 10] = [
    "transport",
    "timeoutMs",
    "websocketConnectTimeoutMs",
    "thinkingBudgets",
    "maxRetries",
    "maxRetryDelayMs",
    "headers",
    "metadata",
    "cacheRetention",
    "deferred",
];

impl ConversationStreamOptions {
    /// `{ ...options, cacheRetention }`: these options with `cache_retention`, in place when they have the key and
    /// last otherwise.
    pub fn with_cache_retention(mut self, cache_retention: CacheRetention) -> Self {
        if self.json.is_empty() {
            // Built in Rust: its keys in declaration order. Absent keys write nothing.
            self.json =
                pi_durable_rs_ai::types::MessageJson::with_keys(&CONVERSATION_STREAM_OPTION_KEYS);
            if self.cache_retention.is_none() {
                self.json.delete_key("cacheRetention");
            }
        }
        self.json.set_key("cacheRetention");
        self.cache_retention = Some(cache_retention);
        self
    }
}

/// Durable generation attempt retries; the JSON shape of pi-ai `RetryPolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationRetryPolicy {
    pub enabled: bool,
    pub max_retries: f64,
    pub base_delay_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_agent_delay_ms: Option<f64>,
}

/// `Partial<ConversationRetryPolicy>`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartialRetryPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_delay_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_agent_delay_ms: Option<f64>,
}

/// Automatic compaction thresholds; manual compaction ignores `enabled`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionPolicy {
    /// Threshold and overflow compaction.
    pub enabled: bool,
    /// Room kept free for the answer: generation blocks to compact above `contextWindow - reserveTokens`.
    pub reserve_tokens: f64,
    /// Approximate size of the recent context a summary keeps verbatim.
    pub keep_recent_tokens: f64,
    /// Background compaction starts `backgroundTokens` below the blocking threshold; `0` disables it.
    pub background_tokens: f64,
}

/// `Partial<CompactionPolicy>`. One read from JSON, such as an override of the stored `pi.agent`'s `compaction`, which
/// `Agent.compaction` hands on as it is, keeps the order of its keys and the keys it does not model in `json`, as
/// [`ModelRef`] does.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct PartialCompactionPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve_tokens: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_recent_tokens: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_tokens: Option<f64>,
    /// The order of the keys it was read with and the keys it does not model.
    #[serde(skip)]
    pub json: pi_durable_rs_ai::types::MessageJson,
}

pi_durable_rs_ai::keeps_message_json!(
    PartialCompactionPolicy,
    [
        "enabled",
        "reserveTokens",
        "keepRecentTokens",
        "backgroundTokens"
    ]
);

/// Compaction settings of the harness (`HarnessSettings.compaction`) or of one conversation
/// (`AgentState.compaction`). `modelOverrides` is keyed by exact `"provider/modelId"`; each field it sets replaces the
/// general one for that model, so small- and large-window models can share a harness.
///
/// `Agent.compaction` is the stored object, so settings read from JSON keep the order of their keys and the
/// keys they do not model in `json`, as [`ModelRef`] does. `configure()` stores a copy built field by field, without
/// either.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", remote = "Self")]
pub struct CompactionSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve_tokens: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_recent_tokens: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_tokens: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_overrides: Option<ModelOverrides>,
    /// The order of the keys it was read with and the keys it does not model.
    #[serde(skip)]
    pub json: pi_durable_rs_ai::types::MessageJson,
}

/// `CompactionSettings.modelOverrides`: compaction fields by exact `"provider/modelId"`, read one key at a time.
/// It is a map, or a lookup that computes the entry of a key ([`ModelOverrides::lookup`]), so a host can compute each
/// entry from its current model catalog, as the agent app does. Either clones in O(1): the Harness reads its settings
/// dozens of times per tool round, and a copy of a map with an entry per catalog model at each read cost
/// milliseconds per round.
///
/// Its entries, as JSON or for `configure()`'s stored copy, are the map's; a lookup has none.
#[derive(Clone)]
pub struct ModelOverrides(ModelOverridesSource);

/// A lookup of [`ModelOverrides`]: the override of a `"provider/modelId"` key.
pub type ModelOverrideLookup = Arc<dyn Fn(&str) -> Option<PartialCompactionPolicy> + Send + Sync>;

#[derive(Clone)]
enum ModelOverridesSource {
    Map(Arc<IndexMap<String, PartialCompactionPolicy>>),
    Lookup(ModelOverrideLookup),
}

impl ModelOverrides {
    /// Overrides computed at each read of a key, such as from the host's current model catalog.
    pub fn lookup(
        lookup: impl Fn(&str) -> Option<PartialCompactionPolicy> + Send + Sync + 'static,
    ) -> Self {
        Self(ModelOverridesSource::Lookup(Arc::new(lookup)))
    }

    /// The override of `key` (`"provider/modelId"`).
    pub fn get(&self, key: &str) -> Option<PartialCompactionPolicy> {
        match &self.0 {
            ModelOverridesSource::Map(map) => map.get(key).cloned(),
            ModelOverridesSource::Lookup(lookup) => lookup(key),
        }
    }

    /// The map's entries in insertion order; none for a lookup.
    pub fn entries(&self) -> impl Iterator<Item = (&String, &PartialCompactionPolicy)> {
        match &self.0 {
            ModelOverridesSource::Map(map) => Some(map.iter()),
            ModelOverridesSource::Lookup(_) => None,
        }
        .into_iter()
        .flatten()
    }

    /// The map, or `None` for a lookup.
    pub fn as_map(&self) -> Option<&IndexMap<String, PartialCompactionPolicy>> {
        match &self.0 {
            ModelOverridesSource::Map(map) => Some(map),
            ModelOverridesSource::Lookup(_) => None,
        }
    }
}

impl From<IndexMap<String, PartialCompactionPolicy>> for ModelOverrides {
    fn from(map: IndexMap<String, PartialCompactionPolicy>) -> Self {
        Self(ModelOverridesSource::Map(Arc::new(map)))
    }
}

impl FromIterator<(String, PartialCompactionPolicy)> for ModelOverrides {
    fn from_iter<I: IntoIterator<Item = (String, PartialCompactionPolicy)>>(entries: I) -> Self {
        IndexMap::from_iter(entries).into()
    }
}

impl PartialEq for ModelOverrides {
    /// Maps by their entries, lookups by identity.
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (ModelOverridesSource::Map(a), ModelOverridesSource::Map(b)) => a == b,
            (ModelOverridesSource::Lookup(a), ModelOverridesSource::Lookup(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl std::fmt::Debug for ModelOverrides {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            ModelOverridesSource::Map(map) => map.fmt(f),
            ModelOverridesSource::Lookup(_) => f.write_str("<lookup>"),
        }
    }
}

impl Serialize for ModelOverrides {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.entries())
    }
}

impl<'de> Deserialize<'de> for ModelOverrides {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        IndexMap::deserialize(deserializer).map(Self::from)
    }
}

pi_durable_rs_ai::keeps_message_json!(
    CompactionSettings,
    [
        "enabled",
        "reserveTokens",
        "keepRecentTokens",
        "backgroundTokens",
        "modelOverrides"
    ]
);

/// How often running progress is committed, and how long it may wait in memory before it is stored. Progress commits
/// are deferred (`CommitPersistence`): watches see each at once, and Storage gets them together, at the run's next
/// phase boundary or after `persistWithinMs`. A host can commit less often, so live answers and tool output appear in
/// larger steps.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ProgressPolicy {
    /// Minimum pause between commits of the answer being generated.
    pub partial_interval_ms: f64,
    /// Minimum pause between commits of running tool output; large commits also pause in proportion to their size.
    pub output_interval_ms: f64,
    /// How long these commits, and other deferred commits without their own `withinMs`, may stay in memory before
    /// they are stored (`CommitPersistence`); a crash loses at most about this much of an answer or of tool output.
    /// Default 1,000; `f64::INFINITY` stores them only at the next commit that reads or writes their document and at
    /// close.
    pub persist_within_ms: f64,
}

/// `Partial<ProgressPolicy>`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PartialProgressPolicy {
    pub partial_interval_ms: Option<f64>,
    pub output_interval_ms: Option<f64>,
    pub persist_within_ms: Option<f64>,
}

/// Why a compaction runs: `compact()`, a threshold in generation preparation, or a context overflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CompactionReason {
    Manual,
    Threshold,
    Overflow,
}

/// `entryId` of a blocking compaction's summary, or the `submissionId` of a conversation-owned compaction's summary
/// write; both absent when nothing was compacted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<SubmissionId>,
}

/// Harness-wide run policy. Read at every resolution and never copied. Synchronous: some readers run on the Session
/// line.
#[derive(Debug, Clone, Default)]
pub struct HarnessSettings {
    /// Default extension selection; absent: every installed extension, in install order.
    pub extensions: Option<Vec<Arc<Extension>>>,
    pub stream: Option<ConversationStreamOptions>,
    pub retry: Option<PartialRetryPolicy>,
    /// `instructions` focus every compaction summary whose own compaction gives none, such as a threshold one.
    /// `summaryNote` follows every summary.
    pub compaction: Option<HarnessCompactionSettings>,
    pub progress: Option<PartialProgressPolicy>,
    pub tool_execution: Option<ToolExecutionMode>,
    pub steering_mode: Option<QueueMode>,
    pub follow_up_mode: Option<QueueMode>,
    /// How long an inactive conversation keeps its last context read in memory, so its next run reads only newer
    /// entries. Inactive: idle, or with all its live work parked (sleeping, waiting, or holding an outcome). Active
    /// conversations always keep it; `0` drops it once the conversation is inactive. One whose live work sleeps on
    /// signals with no deadline or one past the retention, such as an answer from a person, keeps none while it sleeps.
    pub context_retention_ms: Option<f64>,
    /// How many bytes of entries, as JSON, the kept contexts hold together at most; past it the least recently read or
    /// extended ones are dropped first. Default: no limit.
    pub context_retention_bytes: Option<f64>,
    /// How long a loaded document that no watch observes stays in memory after its last read or write; the next
    /// access loads it from Storage. Observed documents always stay. Default ten minutes; `0` drops one right after
    /// use; `f64::INFINITY` keeps them. Anything else that is not a number of milliseconds means the default.
    pub document_retention_ms: Option<f64>,
    /// What a run that fails (`model_error`, `no_model`, `interrupted`, `restart_limit`, `nothing_to_answer`,
    /// `turn_limit`) does with the inputs queued behind it: `keep` leaves them queued until the next input or queued
    /// write, `continue` starts the next run with them, as an answer would, and `withdraw` settles them `unanswered`
    /// with reason `run_failed`. Default `keep`.
    pub after_failed_run: Option<AfterFailedRun>,
    /// How many times in a row a task may be cut off by a crash, eviction, or reset (a close does not count) without
    /// changing its state before it ends instead of running again: a tool call with an error result, a compaction
    /// failed into `pi.live.compactionFailure`, a run with `pi.live.runFailure` reason `restart_limit`, any other task
    /// `faulted` with detail `{ reason: "restart_limit" }`. A generation's request or poll the host died during is a
    /// failed attempt under `retry` first; the limit bounds it only when charging that attempt keeps being cut off.
    /// Default 5; `f64::INFINITY` never ends a task for it.
    pub restart_limit: Option<f64>,
}

/// What a failed run does with the inputs queued behind it (`HarnessSettings.afterFailedRun`): a run that ends with
/// `model_error`, `no_model`, `interrupted`, `restart_limit`, `nothing_to_answer`, or `turn_limit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AfterFailedRun {
    Keep,
    Continue,
    Withdraw,
}

/// `HarnessSettings.compaction`: `CompactionSettings & { instructions?, summaryNote? }`. The two harness fields are
/// not part of [`CompactionSettings`], which is also a conversation's stored settings.
#[derive(Clone, Default)]
pub struct HarnessCompactionSettings {
    pub settings: CompactionSettings,
    pub instructions: Option<String>,
    pub summary_note: Option<SummaryNote>,
}

impl From<CompactionSettings> for HarnessCompactionSettings {
    fn from(settings: CompactionSettings) -> Self {
        Self {
            settings,
            instructions: None,
            summary_note: None,
        }
    }
}

/// From JSON, such as a scenario's settings: `instructions` and the [`CompactionSettings`] fields. A function can't be
/// JSON, so `summaryNote` stays unset.
impl<'de> Deserialize<'de> for HarnessCompactionSettings {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut value = serde_json::Value::deserialize(deserializer)?;
        let instructions = match value
            .as_object_mut()
            .and_then(|object| object.remove("instructions"))
        {
            None => None,
            Some(instructions) => {
                Some(serde_json::from_value(instructions).map_err(serde::de::Error::custom)?)
            }
        };
        let settings = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(Self {
            settings,
            instructions,
            summary_note: None,
        })
    }
}

impl std::ops::Deref for HarnessCompactionSettings {
    type Target = CompactionSettings;

    fn deref(&self) -> &CompactionSettings {
        &self.settings
    }
}

impl std::fmt::Debug for HarnessCompactionSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarnessCompactionSettings")
            .field("settings", &self.settings)
            .field("instructions", &self.instructions)
            .field("summary_note", &self.summary_note.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// `Settings.compaction`: the harness-wide policy over the defaults, with the per-model overrides that apply where the
/// model is known, and the harness's `instructions` and `summaryNote`.
#[derive(Clone)]
pub struct SettingsCompaction {
    pub enabled: bool,
    pub reserve_tokens: f64,
    pub keep_recent_tokens: f64,
    pub background_tokens: f64,
    pub model_overrides: Option<ModelOverrides>,
    pub instructions: Option<String>,
    pub summary_note: Option<SummaryNote>,
}

impl std::fmt::Debug for SettingsCompaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SettingsCompaction")
            .field("enabled", &self.enabled)
            .field("reserve_tokens", &self.reserve_tokens)
            .field("keep_recent_tokens", &self.keep_recent_tokens)
            .field("background_tokens", &self.background_tokens)
            .field("model_overrides", &self.model_overrides)
            .field("instructions", &self.instructions)
            .field("summary_note", &self.summary_note.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Text placed after a compaction summary, such as where the history it replaces can be read.
pub type SummaryNote = Arc<dyn Fn(Summarized) -> String + Send + Sync>;

/// What a [`SummaryNote`] gets: the conversation, and `firstKept`, the first entry the summary keeps verbatim.
#[derive(Debug, Clone)]
pub struct Summarized {
    pub conversation_id: ConversationId,
    pub first_kept: EntryRecord,
}

/// Resolved settings: every field over its built-in default, object fields merged.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Absent: every installed extension, in install order.
    pub extensions: Option<Vec<Arc<Extension>>>,
    pub stream: ConversationStreamOptions,
    pub retry: ConversationRetryPolicy,
    /// Harness-wide policy over the defaults; per-model overrides apply where the model is known.
    pub compaction: SettingsCompaction,
    pub progress: ProgressPolicy,
    pub tool_execution: ToolExecutionMode,
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
    pub context_retention_ms: f64,
    pub context_retention_bytes: f64,
    pub document_retention_ms: f64,
    pub after_failed_run: AfterFailedRun,
    pub restart_limit: f64,
}

/// What `HarnessOptions.env` builds an environment for.
#[derive(Clone)]
pub struct EnvTarget {
    pub conversation_id: ConversationId,
    /// The conversation's agent `cwd`.
    pub cwd: Option<String>,
    pub read: Arc<dyn DocumentReader>,
}

/// `HarnessOptions.models`: a `Models`, or a function returning the current one, called at each use.
#[derive(Clone)]
pub enum HarnessModels {
    Models(Arc<dyn Models>),
    Current(Arc<dyn Fn() -> Arc<dyn Models> + Send + Sync>),
}

/// `HarnessOptions.settings`: run settings, or a function returning the current ones.
#[derive(Clone)]
#[allow(clippy::large_enum_variant, reason = "values are passed by value")]
pub enum HarnessSettingsSource {
    Settings(HarnessSettings),
    Current(Arc<dyn Fn() -> Option<HarnessSettings> + Send + Sync>),
}

/// `HarnessOptions.env`.
pub type EnvBuilder = Arc<
    dyn Fn(
            EnvTarget,
            Context,
        ) -> BoxFuture<'static, Result<Option<Arc<dyn ExecutionEnv>>, AbortReason>>
        + Send
        + Sync,
>;

/// `HarnessOptions.onWake`.
pub type OnWake = Arc<dyn Fn(Wake) -> Result<(), AbortReason> + Send + Sync>;

/// `HarnessOptions.onReport`; `Err` is its throw.
pub type OnReport = Arc<dyn Fn(Report) -> Result<(), AbortReason> + Send + Sync>;

/// `HarnessOptions.conversationCreated`.
pub type ConversationCreated = Arc<
    dyn for<'t> Fn(&'t dyn Tx, ConversationRecord) -> BoxFuture<'t, Result<(), AbortReason>>
        + Send
        + Sync,
>;

pub struct HarnessOptions<T: AsToolRegistration = ToolRegistration> {
    /// Host-owned adapter for content-free admission/phase telemetry; propagation and metrics are optional.
    pub telemetry: Option<Arc<dyn TelemetryContext>>,
    /// pi-ai model access used by generation, compaction, hooks and tools: a `Models`, or a function returning the
    /// current one, called at each use, so a host can replace its model configuration without reopening the Harness.
    pub models: HarnessModels,
    /// How model requests identify the app to providers, merged field by field over `DEFAULT_HARNESS_IDENTITY`
    /// (`{ attribution: PI_ATTRIBUTION, client: "pi-durable" }`, provider attribution to pi). It applies to every
    /// request through the Harness's models, including hooks and tools, and overrides the identity the `Models` was
    /// created with; a request's own `identity` overrides it. Pass `{ attribution: null }` to send no attribution
    /// headers.
    pub identity: Option<ClientIdentity>,
    pub registry: Arc<dyn RegistryReader<T>>,
    /// Run settings, or a function returning the current ones; read at each use either way.
    pub settings: Option<HarnessSettingsSource>,
    /// Builds a conversation's environment at each use. Never called on the Session line; may be async.
    pub env: Option<EnvBuilder>,
    /// Runs in every commit that creates or forks a conversation, raw `tx.createConversation()` included, after the
    /// built-in `pi.*` documents and before the conveniences apply `agent` and run `init`. A fork already has its
    /// copies. Table reads throw `ReadAfterWrite`, as in `init`; a throw fails the creating commit.
    pub conversation_created: Option<ConversationCreated>,
    /// The Harness clock, epoch milliseconds; default `Date.now`. Sleeping tasks store deadlines on it, so every
    /// process that opens the same storage must use the same clock. An `Err` is the clock's throw: the Harness
    /// reports the first and reads `Date.now` instead.
    pub now: Option<Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync>>,
    /// Arms the timers of the Session, the scheduler, and its tasks: pacing progress commits, freeing idle memory
    /// (`background`), and, without `onWake`, resuming sleeping tasks; and the timers of `TaskRuntime.setTimer()`. The
    /// local environment, file watcher, and image worker keep their own timers. Default: timers on the tokio runtime.
    /// Tests can pass fake timers; a host can keep timers off a process that should hibernate.
    pub set_timer: Option<SetTimer>,
    /// Wakes the process for sleeping tasks instead of a `setTimer` timer. Without it, while scheduling runs, a timer
    /// that keeps the process alive resumes sleeping tasks when they are due. With it, the Harness arms no timer for
    /// them: it calls `onWake` after open and whenever `Harness.wake()` changes, and the host arms its own wakeup,
    /// such as a Durable Object alarm, and calls `resume()` when it fires. Called in a microtask the Session line never
    /// waits for, after the commit that changed the value was adopted, so a host arms a recovery wakeup before calls
    /// that can start work. It may call `wake()` and `resume()`, and must not block. A throw is reported, and the value
    /// is offered again at the next change.
    pub on_wake: Option<OnWake>,
    /// Receives failures that do not fail the calling operation, such as a throwing hook or listener, a task that
    /// faulted, and the error that fails the Session, once: one `Report`, the `error` and what happened (`kind` and
    /// the fields of its `ReportInfo`). A host can tell a failed Session (`storage_failed`, often a platform reset)
    /// from a faulted task (`task_faulted`). Its own throw or rejection is dropped.
    pub on_report: Option<OnReport>,
    /// Open for reading only, as a viewer of a session that another process drives, for example a synced copy on a
    /// device that only shows it. Open recovers nothing: a `running` task stays as committed. Every commit with writes
    /// rejects with `ReadOnlySession` before it reaches Storage, and so does `resume()` and every call that enables
    /// scheduling; the Harness stays usable for reads and watches. `wake()` is always inactive, and `onWake` is never
    /// called. Reopen without it to write.
    pub read_only: Option<bool>,
}

/// When a Session next needs a running process (`Harness.wake()`). `active`: some task can run now or is running, or
/// a reconcile pass such as open's recovery has not landed yet, so a process that dies must be woken again soon, for
/// example by a recovery alarm. `at`: the earliest sleep not yet due, when there is one. Neither: nothing needs a
/// process until new work is submitted. Tasks blocked on a missing or unmigratable definition, `completing` tasks, and
/// waits on live tasks do not count; the work they wait for does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Wake {
    pub active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<f64>,
}

/// `TaskInspection.state`: what the scheduler would do with the task.
#[derive(Debug, Clone)]
pub enum TaskInspectionState {
    /// An invocation is active.
    Running,
    /// The next scheduling pass reserves it; `migrates` when its definition is newer and has `migrate`.
    Pending { migrates: bool },
    /// Waits for these live tasks: the live part of its `on`, or, when abort-marked, its live ordinary owned work,
    /// which must end before its abort handler starts.
    Waiting { on: Vec<TaskId> },
    /// Sleeps until the Harness clock reaches `until`, if set, or a signal it sleeps on arrives.
    Sleeping { until: Option<f64> },
    /// Outcome held until its ordinary owned work drains.
    Completing,
    /// Cannot run here: no registered definition can take it (aborting it settles it as `orphaned`).
    Blocked {
        reason: BlockedReason,
        error: Option<AbortReason>,
    },
}

/// Live task and what the scheduler would do with it under the current registry.
#[derive(Debug, Clone)]
pub struct TaskInspection {
    pub record: TaskRecord,
    pub state: TaskInspectionState,
}

/// `HarnessInspection.scheduling`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Scheduling {
    Paused,
    Running,
    Closing,
}

/// Point-in-time view of live work: unfinished tasks and submissions, read on the Session line.
#[derive(Debug, Clone)]
pub struct HarnessInspection {
    pub scheduling: Scheduling,
    pub tasks: Vec<TaskInspection>,
    /// Queued and placed submissions, in ID order.
    pub submissions: Vec<SubmissionRecord>,
}

/// Raw active transcript and derived model context.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextView {
    /// Newest applicable head marker, if any.
    pub head: Option<EntryRecord>,
    /// Raw active entries: the head marker followed by non-head entries from its head through the tail.
    pub entries: Vec<EntryRecord>,
    /// Per entry of `entries`, its model messages after edits and excluded stop reasons, before tool result ordering.
    pub contributions: Vec<Vec<Message>>,
    /// Model context for the next provider request.
    pub messages: Vec<Message>,
}

/// Stateless handle for one conversation, bound to the Harness that returned it. Compare handles by `id`. Each
/// operation but `admit` does its checks, `resume()`, and its read or commit's place on the Session line at the call.
/// The returned future does the rest.
#[async_trait]
pub trait Conversation: Send + Sync {
    fn id(&self) -> ConversationId;

    /// Resolved with the current registry snapshot and settings.
    fn agent(&self, context: &Context) -> BoxFuture<'static, Result<Agent, AbortReason>>;
    /// `configure()` in its own commit.
    fn configure(
        &self,
        change: AgentChange,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>>;

    /// Durably admit user input, a passive entry write, or a continue. A busy conversation, or one with queued items,
    /// queues input and writes that affect model context in `pi.inbox`; `whenBusy: "reject"` rejects input with
    /// `ConversationBusy` instead and writes nothing. An idle conversation rejects `whenIdle: "reject"` input with
    /// `ConversationIdle` and writes nothing. A write of only `kind` and `data` (no `model`, `head`, or `edits`) is
    /// appended at once, even mid-run, as it changes nothing the model sees. A continue starts a run on the context as
    /// it is, after placing queued items; a busy conversation rejects it with `ConversationBusy`, as it never queues.
    fn submit(
        &self,
        submission: SubmissionDraft,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Submission>, AbortReason>>;
    /// Admit a submission inside the caller's commit `tx` (`Harness.commit()`, `Conversation.commit()`, a task's
    /// `runtime.commit()`), with the same rules, and return its ID: the admission is stored with that commit, or not
    /// at all when the callback throws later or the commit fails. Call it before the commit's first table write
    /// (`appendEntry()`, `createTask()`, `createSubmission()`, another admission): otherwise it throws
    /// `ReadAfterWrite`, on every path. Documents may be read and written before and after it. A rejection
    /// (`ConversationBusy`, `ConversationIdle`) throws before any write, so the callback may catch it. Do not call
    /// `Submission` or other Harness reads inside the callback: they wait for the commit holding the line. Its
    /// `pi.durable.submit` span covers the admission only, so its `result` is provisional. Throws for a transaction of
    /// another Session.
    fn admit<'a>(
        &'a self,
        tx: &'a dyn Tx,
        submission: SubmissionDraft,
    ) -> BoxFuture<'a, Result<SubmissionId, AbortReason>>;
    /// Admit a write of a `pi.reset` entry that starts a new context, carrying `handoff` as a user message when given.
    /// Resolves after admission; while busy, it is placed at the next boundary.
    fn reset(
        &self,
        handoff: Option<String>,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>>;
    /// Admit a manual compaction task and return its ID. It summarizes while the conversation keeps working and places
    /// its summary through a write submission: at once when idle, otherwise at the next boundary.
    fn compact(
        &self,
        instructions: Option<String>,
        context: &Context,
    ) -> BoxFuture<'static, Result<TaskId, AbortReason>>;

    /// Session commit whose `tx.createTask()` defaults to this conversation; `options` as for `Session.commit()`. As
    /// there, the commit takes its place on the line at the call, not at the first poll, and runs whether or not the
    /// returned future is polled; dropping it does not withdraw the commit.
    fn commit(
        &self,
        change: CommitChangeFn<'static, CommitValue>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<CommitValue, AbortReason>>;
    /// Committed raw active transcript and model context. With `at`, the context as of that visible entry: the same
    /// view `fork(at)` would start with, without creating a conversation.
    fn context(
        &self,
        context: &Context,
        at: Option<EntryId>,
    ) -> BoxFuture<'static, Result<ContextView, AbortReason>>;
    /// Fork-aware history of this conversation, newest first unless `query.order` is `ascending`.
    /// `query.conversation_id` is ignored.
    fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>>;
    fn fork(
        &self,
        at: EntryId,
        options: ConversationCreateOptions,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Conversation>, AbortReason>>;
    /// Withdraw queued inputs (queued writes stay), mark every live non-background task of the ordinary ownership
    /// scope, signal them, and resolve once the scope is idle, with the inputs it withdrew. Background subtrees survive
    /// unless `background` is set.
    fn abort(
        &self,
        context: &Context,
        options: Option<ConversationAbortOptions>,
    ) -> BoxFuture<'static, Result<ConversationAbortResult, AbortReason>>;
    /// Resolve when the ordinary ownership scope has no live non-background task: this conversation and the
    /// conversations owned, transitively, by its non-background tasks.
    fn wait_for_idle(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>>;
    /// The structural view as a serialized watch; commits made while its listener runs arrive folded. Its
    /// `entries` are a window over the transcript, as `window` says: the newest 50 by default, then appends, dropping
    /// the oldest past 100. Built on the same mount as `Harness.observeConversation()`.
    fn watch(
        &self,
        context: &Context,
        window: Option<ConversationWindow>,
    ) -> BoxFuture<'static, Result<ConversationWatch, AbortReason>>;
}

pub type ConversationWatch = Arc<dyn WatchHandle<ConversationView>>;

/// The options of `Harness.root()`.
#[derive(Clone, Default)]
pub struct RootOptions {
    pub agent: Option<AgentChange>,
    pub init: Option<ConversationInit>,
}

/// What `Harness.abortSubmission()` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbortSubmissionResult {
    Aborted,
    AlreadyPlaced,
    Settled,
    NotFound,
}

/// What `Harness.abortTask()` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbortTaskResult {
    Marked,
    Terminal,
}

/// Durable agent harness over one Session. `Any`, so adapters find the Harness behind an `Arc<dyn Harness>`. As for
/// `Conversation`, each operation does its checks, `resume()`, and its read or commit's place on the Session line at
/// the call.
pub trait Harness: Session + Any {
    /// Enable task scheduling. Idempotent; throws after close, and `ReadOnlySession` on a read-only Harness. Calls
    /// that ask for progress enable it too: `Conversation.submit()`, `Conversation.compact()`, `Conversation.abort()`,
    /// `Submission.wait()`, `waitForTask()`, `Harness.waitForIdle()`, and `Conversation.waitForIdle()`. Read-only
    /// viewers never do.
    fn resume(&self) -> Result<(), AbortReason>;
    /// When this Session next needs a running process, from the scheduler's memory: `active` while some task can run
    /// now or is running, `at` for the earliest sleep. Answers also while scheduling is paused. A host that wakes the
    /// process itself, such as a Durable Object alarm, arms from it and calls `resume()` when woken; see
    /// `HarnessOptions.onWake`.
    fn wake(&self) -> Wake;

    /// Return the reserved root conversation, creating it with `agent` and `init` in one commit when absent.
    fn root(
        &self,
        context: &Context,
        options: Option<RootOptions>,
    ) -> BoxFuture<'static, Result<Arc<dyn Conversation>, AbortReason>>;
    fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn Conversation>>, AbortReason>>;
    fn create_conversation(
        &self,
        options: ConversationCreateOptions,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Conversation>, AbortReason>>;

    fn get_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>>;
    /// Live tasks and unsettled submissions. Writes nothing and runs no task code.
    fn inspect(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<HarnessInspection, AbortReason>>;
    /// Reacquire a submission, for example after reopen.
    fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn Submission>>, AbortReason>>;
    /// `not_found` for an unknown submission or one of another conversation than `conversation_id`.
    fn abort_submission(
        &self,
        id: SubmissionId,
        context: &Context,
        conversation_id: Option<ConversationId>,
    ) -> BoxFuture<'static, Result<AbortSubmissionResult, AbortReason>>;
    /// Commit the abort mark, signal and join an active run invocation, and schedule the abort invocation. A task
    /// whose definition cannot take it settles as `orphaned` instead.
    fn abort_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<AbortTaskResult, AbortReason>>;
    /// `tx.signal()` in a commit of its own: deliver `value` to task `task_id` under `key`. Enables scheduling, so a
    /// host arms its recovery wakeup first, as before `submit()`. Checks nothing about the caller.
    fn signal(
        &self,
        task_id: TaskId,
        token: &SignalToken,
        key: &str,
        value: JsonValue,
        context: &Context,
    ) -> BoxFuture<'static, Result<SignalResult, AbortReason>>;
    /// Resolve with the terminal receipt; cancelling `context` cancels only this wait.
    fn wait_for_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledTask, AbortReason>>;
    /// Resolve when the ordinary ownership scope of every ownerless conversation has no live non-background task.
    fn wait_for_idle(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>>;
    /// Session total: every conversation's `pi.usage` summed.
    fn usage(&self, context: &Context) -> BoxFuture<'static, Result<UsageState, AbortReason>>;
    /// Every live task with its owner edge, status, and owned conversations, as a serialized watch;
    /// commits made while its listener runs arrive folded.
    fn watch_task_graph(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<TaskGraphWatch, AbortReason>>;
    /// Attach a synchronous `Observer` to a conversation's structural view, atomically on the Session
    /// line, for adapters: `advance` gets each next revision with its operations as memory adopts the commit, inside
    /// Storage's `adopt` for a stored one and before it is stored for a deferred one, so it only records it. `window`
    /// as for `Conversation.watch()`; each observer has its own. `context` governs only the attachment.
    fn observe_conversation(
        &self,
        id: ConversationId,
        observer: Arc<dyn Observer<ConversationView>>,
        context: &Context,
        window: Option<ConversationWindow>,
    ) -> BoxFuture<'static, Result<Observation<ConversationView>, AbortReason>>;
    /// Attach a synchronous `Observer` to the task graph, as `observeConversation()` does to a view. A
    /// `blocked` reason that changes without a commit (a registry change, a failed migration) advances it on the
    /// Session line outside any commit and `adopt`, with the background context.
    fn observe_task_graph(
        &self,
        observer: Arc<dyn Observer<TaskGraph>>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Observation<TaskGraph>, AbortReason>>;
}

/// What a hook may use: committed reads and the asking task's memos, which hooks and the task share. Hooks run off the
/// Session line, so reads see what is committed when they run; a hook rerun after a crash may see more.
pub trait HookApi: DocumentReader + Send + Sync {
    fn task_id(&self) -> TaskId;
    fn conversation_id(&self) -> ConversationId;
    /// The current `HarnessOptions.models`, read at each access.
    fn models(&self) -> Arc<dyn Models>;
    /// The conversation's agent as the asking task's phase resolved it, as `TaskRuntime.agent()`.
    fn agent(&self, context: &Context) -> BoxFuture<'static, Result<Agent, AbortReason>>;
    fn memo(
        &self,
        name: &str,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonValue>, AbortReason>>;
    fn memo_or(
        &self,
        name: &str,
        candidate: JsonValue,
        context: &Context,
    ) -> BoxFuture<'static, Result<JsonValue, AbortReason>>;
    /// A signal key's committed state in the asking task, as `TaskRuntime.readSignal()`.
    fn read_signal(
        &self,
        token: &SignalToken,
        key: &str,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<SignalState>, AbortReason>>;
    /// The Harness clock. Fails once the invocation ended.
    fn now(&self) -> Result<f64, AbortReason>;
    /// Committed entry visible from the task's conversation, as `TaskRuntime.entry()`.
    fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>>;
    /// Committed raw history of the task's conversation, as `TaskRuntime.entries()`. `query.conversation_id` is
    /// ignored.
    fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>>;
}

/// What a hook returns: `T`, or `None` for no decision, sync or async.
pub type HookResult<T> = BoxFuture<'static, Result<Option<T>, AbortReason>>;

/// The request of a `beforeRequest` hook.
#[derive(Debug, Clone, PartialEq)]
pub struct BeforeRequest {
    pub messages: Vec<Message>,
    /// The model the request goes to, and the stream options it is sent with, such as its cache retention.
    pub model: Model,
    pub stream_options: Option<ConversationStreamOptions>,
}

/// What a `beforeRequest` hook returns: the messages of that request.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestMessages {
    pub messages: Vec<Message>,
}

/// The request of a `beforeProviderRequest` hook.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderRequest {
    pub model: Model,
    pub payload: JsonValue,
}

/// What a `beforeProviderRequest` hook returns.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderPayload {
    pub payload: JsonValue,
}

/// What an `onYield` hook returns.
#[derive(Debug, Clone)]
pub enum YieldHookResult {
    Continue { continue_: UserInput },
    Tasks { tasks: Vec<HookTask> },
}

/// What an `afterTools` or `afterRun` hook returns.
#[derive(Debug, Clone)]
pub struct HookTasks {
    pub tasks: Vec<HookTask>,
}

/// `GenerationHooks.beforeRequest`.
pub type BeforeRequestHook = Arc<
    dyn Fn(BeforeRequest, Arc<dyn HookApi>, Context) -> HookResult<RequestMessages> + Send + Sync,
>;
/// `GenerationHooks.beforeProviderRequest`.
pub type BeforeProviderRequestHook = Arc<
    dyn Fn(ProviderRequest, Arc<dyn HookApi>, Context) -> HookResult<ProviderPayload> + Send + Sync,
>;
/// `GenerationHooks.afterResponse`.
pub type AfterResponseHook = Arc<
    dyn Fn(
            AssistantMessage,
            Arc<dyn HookApi>,
            Context,
        ) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + Sync,
>;
/// `GenerationHooks.onYield`.
pub type OnYieldHook = Arc<
    dyn Fn(AssistantMessage, Arc<dyn HookApi>, Context) -> HookResult<YieldHookResult>
        + Send
        + Sync,
>;
/// `GenerationHooks.afterTools`.
pub type AfterToolsHook = Arc<
    dyn Fn(EntryId, Vec<EntryId>, Arc<dyn HookApi>, Context) -> HookResult<HookTasks> + Send + Sync,
>;
/// `GenerationHooks.afterRun`.
pub type AfterRunHook =
    Arc<dyn Fn(RunSummary, Arc<dyn HookApi>, Context) -> HookResult<HookTasks> + Send + Sync>;
/// `GenerationHooks.onRunEnd`. Its result is never awaited by the run: an `Err`, at once or later, is reported.
pub type OnRunEndHook = Arc<
    dyn Fn(RunEnd, Arc<dyn RunEndApi>, Context) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + Sync,
>;

/// Hooks of the built-in generation task; each is optional (`Partial<GenerationHooks>`).
#[derive(Clone, Default)]
pub struct GenerationHooks {
    /// Before every request attempt, including recovery; the result is used for that request only.
    pub before_request: Option<BeforeRequestHook>,
    /// After pi-ai builds the provider request body, before it is sent; the result replaces the body for that request
    /// only. Runs again whenever pi-ai rebuilds the body, such as a retry within one attempt. The body is in the
    /// provider API's own format (`request.model.api`), so a hook checks the API before changing it.
    pub before_provider_request: Option<BeforeProviderRequestHook>,
    /// Every terminal provider message, before classification.
    pub after_response: Option<AfterResponseHook>,
    /// A final answer; the first result wins. Kind `continue` appends a user message and continues the run. `tasks`
    /// decide whether the answer stands: the answer is appended, the run's inputs stay open
    /// (`LiveRun.yield`), the tasks run as the generation's children, and the first in creation order that completes
    /// with a `YieldDecision` holding `continue` provides the continuation; without one the run ends with the answer.
    pub on_yield: Option<OnYieldHook>,
    /// After every tool of the round is terminal; `results` are the round's result entries in call order. Requested
    /// tasks of every hook, concatenated in extension order, run as the generation's children before the round ends;
    /// one that completes with `{ terminate: true }` (`AfterToolsDecision`) ends the run as a round whose calls all
    /// asked to terminate. A task answers the run otherwise by submitting a steer in its terminal commit.
    pub after_tools: Option<AfterToolsHook>,
    /// After a run answered, its answer committed and its inputs settled `done`: a final answer, or a `terminate`
    /// round; not when an `onYield` continuation is taken, and never after a failure or an abort. The requested tasks
    /// of every hook are created together as children of the generation, which keeps the run, and the conversation
    /// busy, until they are terminal; then queued items are placed and the run ends. A crash before they
    /// are created asks again; once created, never again for this run.
    pub after_run: Option<AfterRunHook>,
    /// Observe-only: every run's end, however it ended, once, after the commit that ended it. Called by no task, in a
    /// task of the core spawned at that commit's publication, before any later commit is published; never awaited,
    /// its result ignored, an `Err` reported. A process that stops before the call makes no call, and no later process
    /// makes it.
    pub on_run_end: Option<OnRunEndHook>,
}

/// `RunSummary.reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RunSummaryReason {
    Answer,
    Terminate,
}

/// How a run ended, for `afterRun` hooks. Read the run's history with
/// `api.entries({ minEntryId: first, maxEntryId: last })`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSummary {
    /// A final answer, or a tool round whose every call asked to `terminate`.
    pub reason: RunSummaryReason,
    /// The run's first entry (`LiveRun.first`): the first one the boundary that started it placed, for a continue the
    /// failed run's it continues, otherwise its first tool-calling answer; the answer itself for a run that has none
    /// of these.
    pub first: EntryId,
    /// The answer, or the terminating round's tool-calling answer, whose results follow it.
    pub answer: EntryId,
    /// The run's last entry: the answer; for a `terminate` round its newest result, or the reset of its handoff.
    pub last: EntryId,
}

/// How a run ended, for `onRunEnd` hooks: with an answer (its inputs settled `done`), or without one (settled
/// `unanswered`, as `pi.live.runFailure` records it). Read the run's history with
/// `api.entries({ minEntryId: first, maxEntryId: last })`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RunEnd {
    #[serde(rename_all = "camelCase")]
    Answered {
        #[serde(flatten)]
        summary: RunSummary,
        /// The generation whose commit ended the run; unique per run end.
        task_id: TaskId,
        /// Set when the tasks the run waited for after it answered (its `onYield` or `afterRun` tasks) did not
        /// finish: the run was aborted, its task faulted or was orphaned, or that phase was cut off
        /// `settings.restartLimit` times.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cut: Option<RunCut>,
    },
    #[serde(rename_all = "camelCase")]
    Unanswered {
        /// `pi.live.runFailure.reason`.
        reason: RunFailureReason,
        /// `pi.live.runFailure.detail`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
        /// The generation whose commit ended the run; unique per run end.
        task_id: TaskId,
        /// The run's first entry (`LiveRun.first`); absent for a run that has none, such as a continue with nothing
        /// to answer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        first: Option<EntryId>,
        /// The conversation's newest entry when the run ended: with what the ending commit appended for the run (an
        /// error answer, a converted partial, aborted results), without what it placed for a later run. Absent only
        /// in a conversation without entries.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last: Option<EntryId>,
    },
}

impl RunEnd {
    /// The generation whose commit ended the run.
    pub fn task_id(&self) -> TaskId {
        match self {
            Self::Answered { task_id, .. } | Self::Unanswered { task_id, .. } => *task_id,
        }
    }
}

/// How the after-answer tasks of a run that answered were cut short (`RunEnd::Answered::cut`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunCut {
    Aborted,
    Faulted,
    Orphaned,
    RestartLimit,
}

/// What an `onRunEnd` hook may use: committed reads of the run's conversation. No task runs the hook, so it has no
/// task ID, memos, or signals.
pub trait RunEndApi: DocumentReader + Send + Sync {
    fn conversation_id(&self) -> ConversationId;
    /// The current `HarnessOptions.models`, read at each access.
    fn models(&self) -> Arc<dyn Models>;
    /// The Harness clock.
    fn now(&self) -> f64;
    /// A committed entry visible from the conversation, as `HookApi.entry()`.
    fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>>;
    /// Committed raw history of the conversation, as `HookApi.entries()`. `query.conversation_id` is ignored.
    fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>>;
}

/// A task a hook (`afterTools`, `onYield`, `afterRun`) asks for, built by `hookTask()`.
#[derive(Debug, Clone)]
pub struct HookTask {
    pub task: AnyTask,
    pub input: JsonValue,
}

/// What an `onYield` task completes with to continue the run instead of letting its answer stand.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct YieldDecision {
    #[serde(rename = "continue", default, skip_serializing_if = "Option::is_none")]
    pub continue_: Option<UserInput>,
}

/// What an `afterTools` task completes with to end the run after this round.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AfterToolsDecision {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminate: Option<bool>,
}

/// `ToolHookCall.parent`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallParent {
    pub task_id: TaskId,
    pub call_id: String,
}

/// A call as tool hooks see it; `parent` is set for a nested call, one a running tool made through `executeTool()`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolHookCall {
    #[serde(flatten)]
    pub call: ToolCall,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ToolCallParent>,
}

/// What a `beforeTool` hook sleeps for: a deadline, signals, or both.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GateSleep {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signals: Option<Vec<SignalKey>>,
}

/// What a `beforeTool` hook returns.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BeforeToolDecision {
    pub arguments: Option<JsonMap>,
    pub block: Option<String>,
    pub sleep: Option<GateSleep>,
}

/// `ToolHooks.beforeTool`.
pub type BeforeToolHook = Arc<
    dyn Fn(ToolHookCall, Arc<dyn HookApi>, Context) -> HookResult<BeforeToolDecision> + Send + Sync,
>;
/// `ToolHooks.afterTool`.
pub type AfterToolHook = Arc<
    dyn Fn(
            ToolHookCall,
            ToolExecutionResult,
            Arc<dyn HookApi>,
            Context,
        ) -> HookResult<ToolExecutionResult>
        + Send
        + Sync,
>;

/// Hooks of the built-in tool task, for model-issued and nested calls; each is optional.
#[derive(Clone, Default)]
pub struct ToolHooks {
    /// Before intent; `arguments` replace the call's arguments, and the first `block` or `sleep` stops the chain. A
    /// throw blocks. A `sleep` parks the call before it runs: every wake, and every registry
    /// change, runs the whole `call` phase again, so a gate reads the key it waited on with `api.readSignal()` and
    /// passes, blocks, or sleeps on a new key. A sleep that breaks a rule ends the call `invalid_park`.
    pub before_tool: Option<BeforeToolHook>,
    /// Before the result is committed; replaces the result. Runs on every result the tool task writes: an executed
    /// call's, and the error results the Harness writes itself, told apart by their diagnostic code: a tool that does
    /// not resolve (`tool_unavailable`), invalid arguments (`invalid_arguments`, with `call.arguments` as the model
    /// sent them), a block (`blocked`), and, rebuilt from the call's partial output, an interruption (`interrupted`),
    /// the restart limit (`restart_limit`), and an abort (`aborted`, `abandoned`). Once the task was cut off more than
    /// `settings.restartLimit` times the hooks no longer run, since they may be what cuts it off, nor in the last
    /// attempt the scheduler gives an abort handler (restarts at the limit minus one). A result's `structuredOutput`
    /// is dropped when the Harness wrote it (a nested call a hook turns into a success gets the bounded output as a
    /// schema-less tool's does), and its `control` applies only to a call that completes (not to an interrupted,
    /// cut-off, or aborted one). An abort's hooks run inside the abort handler, which cannot be aborted: a slow hook
    /// delays `Conversation.abort()`.
    pub after_tool: Option<AfterToolHook>,
}

/// The compaction a `beforeCompact` hook sees.
#[derive(Debug, Clone, PartialEq)]
pub struct BeforeCompact {
    pub reason: CompactionReason,
    pub entries: Vec<EntryRecord>,
    pub messages: Vec<Message>,
    pub first_kept: EntryId,
    pub instructions: Option<String>,
}

/// What a `beforeCompact` hook decides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum CompactDecision {
    Decline,
    Summary { summary: String },
}

/// `CompactionHooks.beforeCompact`.
pub type BeforeCompactHook = Arc<
    dyn Fn(BeforeCompact, Arc<dyn HookApi>, Context) -> HookResult<CompactDecision> + Send + Sync,
>;

/// Hooks of the built-in compaction task.
#[derive(Clone, Default)]
pub struct CompactionHooks {
    /// After range selection, before summarizing; the first decision wins. `entries` are the active entries the
    /// summary replaces, the head marker first, and `messages` their model context, the summarizer's source;
    /// `firstKept` is the first entry kept verbatim.
    pub before_compact: Option<BeforeCompactHook>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    #[test]
    fn submission_drafts_use_typescript_shapes() {
        let draft = SubmissionDraft {
            request_id: Some("r1".into()),
            notify: None,
            draft: SubmissionDraftKind::Input(InputSubmissionDraft {
                content: UserMessageContent::Text("hi".into()),
                when_busy: Some(WhenBusy::FollowUp),
                when_idle: None,
                on_abort: Some(OnAbort::Keep),
                entry: None,
            }),
        };
        let value = serde_json::to_value(&draft).unwrap();
        assert_eq!(
            value,
            json!({ "requestId": "r1", "type": "input", "content": "hi", "whenBusy": "followUp", "onAbort": "keep" })
        );
        assert_eq!(
            pi_durable_rs_js::from_value::<SubmissionDraft>(value).unwrap(),
            draft
        );
        let resume: SubmissionDraft =
            pi_durable_rs_js::from_value(json!({ "type": "continue" })).unwrap();
        assert_eq!(resume.draft, SubmissionDraftKind::Continue);
    }

    #[test]
    fn agent_state_selections_round_trip() {
        let value = json!({
            "model": { "provider": "faux", "modelId": "m" },
            "extensions": { "add": ["a"] },
            "tools": { "remove": ["t"] },
            "modelTools": ["x", "y"],
            "maxTurns": 3,
            "compaction": { "enabled": false, "modelOverrides": { "faux/m": { "reserveTokens": 10 } } }
        });
        let state: AgentState = pi_durable_rs_js::from_value(value.clone()).unwrap();
        assert_eq!(
            state.extensions,
            Some(ExtensionSelection::Edit {
                add: Some(vec!["a".into()]),
                remove: None
            })
        );
        assert_eq!(
            state.model_tools,
            Some(ModelToolSelection::Exactly(vec!["x".into(), "y".into()]))
        );
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&state).unwrap()),
            pi_durable_rs_js::stringify(&value)
        );
    }

    #[test]
    fn parks_and_queue_modes_use_typescript_tags() {
        let park = ToolPark::Wait {
            checkpoint: None,
            on: vec![],
            policy: JoinPolicy::AllSettled,
        };
        assert_eq!(
            serde_json::to_value(&park).unwrap(),
            json!({ "kind": "wait", "on": [], "policy": "allSettled" })
        );
        assert_eq!(
            serde_json::to_value(QueueMode::OneAtATime).unwrap(),
            json!("one-at-a-time")
        );
        assert_eq!(
            serde_json::to_value(YieldDecision {
                continue_: Some(UserMessageContent::Text("go".into()))
            })
            .unwrap(),
            json!({ "continue": "go" })
        );
    }
}
