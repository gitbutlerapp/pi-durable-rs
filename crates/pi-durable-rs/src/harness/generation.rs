//! Objects written whole to `pi.live` are built as JSON in the key order the TypeScript pi-durable writes, such as a
//! tool slot's `{ callId, name, taskId, status }`, which `ToolSlot`'s declared order would not give. A `finish`
//! checkpoint stores its run summary in the order `reason`, `answer`, `last`, then `first`, for the same reason.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs_ai::models::{
    ModelsDeferredCancelOptions, ModelsDeferredFetchOptions, ModelsSimpleStreamOptions,
};
use pi_durable_rs_ai::types::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, DeferredFetchOptions,
    DeferredHandle, Message, Model, ModelThinkingLevel, ProviderError, ProviderRequestOptions,
    SimpleStreamOptions, StopReason, ThinkingLevel, ToolCall,
};
use pi_durable_rs_ai::utils::overflow::is_context_overflow;
use pi_durable_rs_ai::utils::retry::{RetryPolicy, is_retryable_assistant_error, retry_delay_ms};
use pi_durable_rs_ai::utils::transcript::get_current_tools;
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::{Draft, Json};
use pi_durable_rs_chord::json::{JsonValue, TypeError};
use pi_durable_rs_chord::watch::PlainError;
use pi_durable_rs_js::AbortReason;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::documents::AnyDocToken;
use crate::entries::{ASSISTANT_ENTRY, RESET_ENTRY, SYSTEM_ENTRY, USER_ENTRY};
use crate::harness::agent::{add_tools, agent_hooks, section_extension};
use crate::harness::compaction::{
    CompactionInput, compaction_policy, create_compaction, estimate_context, select_cut,
};
use crate::harness::inbox::{
    Boundary, BoundaryAt, QueueModes, apply_boundary, has_queued_reset, prepare_boundary,
    withdraw_queued_inputs,
};
use crate::harness::live::{
    LIVE_DOC, PROGRESS_COMMIT, RunFailureReason, RunSettlement, ToolSlot, answer_of, cut_off_count,
    cut_off_too_often, end_run, salvageable,
};
use crate::harness::partial_changes::PartialChanges;
use crate::harness::prompt::{ReportSection, plan_system_entry, render_sections, replay_sections};
use crate::harness::provider::ensure_provider_session_id;
use crate::harness::registry::BUILTIN_TASKS;
use crate::harness::run_ends::conversation_tail;
use crate::harness::scheduler::{RuntimeHookApi, ended_by_crashes, hook_api};
use crate::harness::tool::{
    TOOL_TASK, ToolResultMeta, ToolTaskInput, append_tool_result, harness_error,
};
use crate::harness::types::{
    AfterFailedRun, AfterToolsDecision, Agent, BeforeRequest, CompactionPolicy, CompactionReason,
    ContextView, ConversationStreamOptions, GenerationHooks, HookTask, HookTasks, ModelRef,
    PromptInput, PromptSection, ProviderRequest, RunCut, RunSummary, RunSummaryReason, Settings,
    ToolControl, ToolExecutionMode, UserInput, YieldHookResult,
};
use crate::harness::usage::{UsageBucket, record_usage};
use crate::harness::util::optional_extension;
use crate::session::transaction::{TaskCreationOptions, Transaction};
use crate::tasks::define_task;
use crate::types::{
    ConversationId, CreatableTask, DocArgs, DocumentReader, EntryDraft, EntryId, EntryRecord,
    HookRunner, HostCallback, JoinPolicy, NextTaskState, ReportFrom, RunningTask, SubmissionId,
    SubmissionSettlement, Task, TaskCommitChange, TaskDefinition, TaskId, TaskMigration,
    TaskOptions, TaskOutcome, TaskOutcomeError, TaskOwnership, TaskRuntime, Tx, TypedEntryDraft,
    cast_hooks,
};

/// `Record<string, never>`: a generation takes no input.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationInput {}

/// `GenerationCheckpoint.poll` of the `retry` phase: the deferred response a poll was fetching when the host died.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryPoll {
    pub model: ModelRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ModelThinkingLevel>,
    pub cutoff: EntryId,
    pub handle: DeferredHandle,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum GenerationCheckpoint {
    #[serde(rename_all = "camelCase")]
    Prepare {
        attempt: f64,
        /// The blocking compaction this generation waited for; it starts no other compaction.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        /// Error text of the overflow that started `compacted`; checked once when `prepare` resumes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        overflow: Option<String>,
        /// Set when the blocking threshold started `compacted`; its outcome is checked once when `prepare` resumes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        threshold: Option<bool>,
    },
    #[serde(rename_all = "camelCase")]
    Request {
        attempt: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        model: ModelRef,
        thinking_level: ModelThinkingLevel,
        /// The settings' request options when preparation committed; a resend after recovery uses them unchanged.
        stream_options: ConversationStreamOptions,
        /// Newest entry included in the request.
        cutoff: EntryId,
    },
    #[serde(rename_all = "camelCase")]
    Retry {
        attempt: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        until: f64,
        /// The deferred response a poll was fetching when the host died: the next attempt polls it again instead of
        /// sending another request, so the provider's job is neither lost nor paid twice. Absent otherwise.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        poll: Option<RetryPoll>,
    },
    #[serde(rename_all = "camelCase")]
    Poll {
        attempt: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        model: ModelRef,
        /// Absent in checkpoints of earlier versions.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thinking_level: Option<ModelThinkingLevel>,
        cutoff: EntryId,
        handle: DeferredHandle,
        poll_at: f64,
    },
    /// Waiting on the round's tool tasks, which the generation owns.
    Tools {
        /// The tool-calling answer.
        assistant: EntryId,
        /// Tool tasks created so far, in call order; grows by one per started call of a sequential round.
        tools: Vec<TaskId>,
        /// Calls of a sequential round not started yet, in call order.
        pending: Vec<String>,
    },
    /// The run answered: its answer is committed and its inputs settled, and it keeps `pi.live.run` while `afterRun`
    /// hooks are asked for tasks. A crash here asks them again: nothing was created yet.
    Finish {
        #[serde(serialize_with = "serialize_run_summary")]
        run: RunSummary,
    },
    /// Waiting on the tasks `afterRun` hooks asked for, which the generation owns; then the run ends.
    Drain { answer: EntryId, tasks: Vec<TaskId> },
    /// The round is complete and waits on the tasks `afterTools` hooks asked for, which the generation owns; then it
    /// ends as the `tools` phase ends it. A crash before they exist asks the hooks again.
    #[serde(rename = "afterTools")]
    AfterTools {
        assistant: EntryId,
        tools: Vec<TaskId>,
        tasks: Vec<TaskId>,
    },
    /// The answer is appended, and the run's inputs stay open while the tasks an `onYield` hook asked for, which the
    /// generation owns, decide whether it stands (`LiveRun.yield`).
    Yield { answer: EntryId, tasks: Vec<TaskId> },
}

/// A run summary as `holdRun()` builds it, `{ ...end, first }`: `first` comes last.
fn serialize_run_summary<S: serde::Serializer>(
    run: &RunSummary,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    use serde::ser::SerializeMap;
    let mut map = serializer.serialize_map(Some(4))?;
    map.serialize_entry("reason", &run.reason)?;
    map.serialize_entry("answer", &run.answer)?;
    map.serialize_entry("last", &run.last)?;
    map.serialize_entry("first", &run.first)?;
    map.end()
}

impl GenerationCheckpoint {
    /// The checkpoint's `phase`.
    fn phase(&self) -> &'static str {
        match self {
            Self::Prepare { .. } => "prepare",
            Self::Request { .. } => "request",
            Self::Retry { .. } => "retry",
            Self::Poll { .. } => "poll",
            Self::Tools { .. } => "tools",
            Self::Finish { .. } => "finish",
            Self::Drain { .. } => "drain",
            Self::AfterTools { .. } => "afterTools",
            Self::Yield { .. } => "yield",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationResult {
    pub entry_id: EntryId,
}

type Runtime =
    Arc<dyn TaskRuntime<GenerationInput, GenerationCheckpoint, GenerationResult, GenerationHooks>>;
type Running = RunningTask<GenerationInput, GenerationCheckpoint, GenerationResult>;
type Next = NextTaskState<GenerationCheckpoint, GenerationResult>;

/// What classification needs from the request that produced a message.
#[derive(Debug, Clone)]
struct Request {
    attempt: f64,
    compacted: Option<TaskId>,
    model: ModelRef,
    thinking_level: Option<ModelThinkingLevel>,
    cutoff: EntryId,
    /// Committed model context through `cutoff`, when the phase already derived it.
    messages: Option<Vec<Message>>,
    /// Set when the message came from polling, so a still deferred result polls strictly later.
    poll_at: Option<f64>,
}

const DEFAULT_POLL_AFTER_MS: f64 = 5000.0;

/// The generation's task kind.
pub(crate) const GENERATION_NAME: &str = "pi.generation";

/// The provider session IDs of a runtime's Harness, attached to the runtime's signal by the scheduler.
#[derive(Clone, Default)]
pub struct ProviderSessions(pub Arc<Mutex<HashSet<String>>>);

fn phase<F, Fut>(
    handler: F,
) -> crate::types::PhaseHandler<
    GenerationInput,
    GenerationCheckpoint,
    GenerationResult,
    GenerationHooks,
>
where
    F: Fn(Running, Runtime, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |task, runtime, context| handler(task, runtime, context).boxed())
}

/// Built-in generation task (`pi.generation`, v3): prepares the positional system prompt and tool loadout, requests
/// or polls the model, retries, and classifies the response. The run's inputs live in `pi.live.run`.
pub static GENERATION_TASK: LazyLock<
    Task<GenerationInput, GenerationCheckpoint, GenerationResult, GenerationHooks>,
> = LazyLock::new(|| {
    let mut phases = IndexMap::new();
    phases.insert("prepare".to_owned(), phase(prepare));
    phases.insert("request".to_owned(), phase(request));
    phases.insert("retry".to_owned(), phase(retry));
    phases.insert("poll".to_owned(), phase(poll));
    phases.insert("tools".to_owned(), phase(tools));
    phases.insert("finish".to_owned(), phase(finish));
    phases.insert("drain".to_owned(), phase(drain));
    phases.insert("afterTools".to_owned(), phase(after_tools));
    phases.insert("yield".to_owned(), phase(yield_));
    define_task(TaskDefinition {
        name: GENERATION_NAME.into(),
        version: 3,
        initial: Arc::new(|_| {
            Ok(GenerationCheckpoint::Prepare {
                attempt: 1.0,
                compacted: None,
                overflow: None,
                threshold: None,
            })
        }),
        // Version 2 leaves calls to tools not offered in a sequential round's `pending`, flagged `unoffered` in their
        // slots. A version 1 Harness would start their tool tasks unflagged, resolving the name, so it leaves version
        // 2 blocked instead. Version 3 adds the `afterTools` and `yield` phases. Older checkpoints are kept as they
        // are.
        migrate: Some(Arc::new(|input, checkpoint, _| {
            Ok(TaskMigration {
                input: pi_durable_rs_js::from_value(input).map_err(AbortReason::error)?,
                checkpoint: pi_durable_rs_js::from_value(checkpoint).map_err(AbortReason::error)?,
            })
        })),
        phases,
        abort: phase(abort),
        hooks: None,
    })
    .expect("a valid task kind")
});

// Helpers: errors, JSON, drafts and commits.

fn error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

fn type_error(failure: TypeError) -> AbortReason {
    AbortReason::error(failure)
}

fn to_json<T: Serialize + ?Sized>(value: &T) -> Result<Json, AbortReason> {
    Ok(Json::from(
        serde_json::to_value(value).map_err(AbortReason::error)?,
    ))
}

fn from_json<T: DeserializeOwned>(value: JsonValue) -> Result<T, AbortReason> {
    pi_durable_rs_js::from_value(value).map_err(AbortReason::error)
}

/// `draft[key]` as a plain JSON value, `None` when absent.
fn get(draft: &Draft, key: &str) -> Result<Option<JsonValue>, AbortReason> {
    Ok(draft
        .get(key)
        .map_err(type_error)?
        .map(|value| value.to_value()))
}

fn set(draft: &Draft, key: &str, value: JsonValue) -> Result<(), AbortReason> {
    draft.set(key, Json::from(value)).map_err(type_error)
}

fn delete(draft: &Draft, key: &str) -> Result<(), AbortReason> {
    if draft.get(key).map_err(type_error)?.is_some() {
        draft.delete(key).map_err(type_error)?;
    }
    Ok(())
}

fn at(draft: &Draft, key: &str) -> Result<Draft, AbortReason> {
    draft.at(key).map_err(type_error)
}

fn live_token() -> AnyDocToken {
    LIVE_DOC.erased()
}

/// `tx.doc(LiveDoc, conversationId)`.
async fn live_doc(tx: &dyn Tx, conversation_id: ConversationId) -> Result<Draft, AbortReason> {
    tx.doc(&live_token(), DocArgs::owned(conversation_id), None)
        .await
}

/// The draft of `live.run` when the run belongs to `task_id` (`live.run?.taskId === taskId`).
fn owned_run(live: &Draft, task_id: TaskId) -> Result<Option<Draft>, AbortReason> {
    let Some(run) = get(live, "run")? else {
        return Ok(None);
    };
    let owner = run.get("taskId").and_then(JsonValue::as_u64);
    if owner != Some(task_id.0) {
        return Ok(None);
    }
    Ok(Some(at(live, "run")?))
}

/// `live.run` as JSON, when the run belongs to `task_id`.
fn owned_run_json(live: &Draft, task_id: TaskId) -> Result<Option<Json>, AbortReason> {
    let run = live.get("run").map_err(type_error)?;
    Ok(run.filter(|run| run.get("taskId").and_then(Json::as_f64) == Some(task_id.0 as f64)))
}

/// One commit callback of a phase.
fn change<F>(
    f: F,
) -> TaskCommitChange<'static, GenerationInput, GenerationCheckpoint, GenerationResult>
where
    F: for<'t> FnOnce(&'t dyn Tx, Running) -> BoxFuture<'t, Result<Option<Next>, AbortReason>>
        + Send
        + 'static,
{
    Box::new(f)
}

fn waiting(checkpoint: GenerationCheckpoint, on: Vec<TaskId>) -> Next {
    Next::Waiting {
        checkpoint,
        on,
        policy: JoinPolicy::AllSettled,
    }
}

fn sleeping(checkpoint: GenerationCheckpoint, until: f64) -> Next {
    Next::sleeping(checkpoint, Some(until), None)
}

fn completed(answer: EntryId) -> Next {
    Next::Terminal {
        outcome: TaskOutcome::Completed {
            result: GenerationResult { entry_id: answer },
        },
    }
}

fn failed(message: String, reason: &str) -> Next {
    Next::Terminal {
        outcome: TaskOutcome::Failed {
            error: TaskOutcomeError {
                message,
                detail: Some(json!({ "reason": reason })),
            },
            result: None,
        },
    }
}

fn unanswered(reason: RunFailureReason, detail: Option<String>) -> RunSettlement {
    RunSettlement::Unanswered {
        reason,
        detail,
        settlement: None,
        last: None,
    }
}

fn checkpoint_of(task: &Running) -> Result<GenerationCheckpoint, AbortReason> {
    task.state
        .checkpoint()
        .cloned()
        .ok_or_else(|| error(format!("Generation {} has no checkpoint", task.id)))
}

fn unexpected(checkpoint: &GenerationCheckpoint, phase: &str) -> AbortReason {
    error(format!(
        "Phase {phase} got a {} checkpoint",
        checkpoint.phase()
    ))
}

fn cut_off(task: &Running, runtime: &Runtime) -> bool {
    cut_off_too_often(task.restarts, || runtime.settings().restart_limit)
}

fn queue_modes(runtime: &Runtime) -> QueueModes {
    let settings = runtime.settings();
    QueueModes {
        steering_mode: settings.steering_mode,
        follow_up_mode: settings.follow_up_mode,
    }
}

/// `appendEntry(token, conversationId, value)`: the draft `{ ...value, kind }`.
async fn append_typed(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    kind: &str,
    value: TypedEntryDraft<JsonValue>,
) -> Result<EntryRecord, AbortReason> {
    let draft = value.with_kind(kind).map_err(AbortReason::error)?;
    tx.append_entry(conversation_id, draft).await
}

fn typed_model(model: Vec<Message>) -> TypedEntryDraft<JsonValue> {
    TypedEntryDraft {
        model: Some(model),
        data: None,
        head: None,
        edits: None,
    }
}

/// A rejection of a `Models` call, as the error it rejected with.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct ModelsError(pi_durable_rs_ai::AuthError);

/// `new AggregateError(rejected, "<n> hook task requests were rejected")`.
pub struct HookTaskRequestsRejected {
    /// The rejections, in request order (`AggregateError.errors`).
    pub errors: Vec<AbortReason>,
}

impl fmt::Debug for HookTaskRequestsRejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HookTaskRequestsRejected")
            .field("errors", &self.errors.len())
            .finish()
    }
}

impl fmt::Display for HookTaskRequestsRejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} hook task requests were rejected", self.errors.len())
    }
}

impl std::error::Error for HookTaskRequestsRejected {}

// The phases.

/// Render the system prompt and tool loadout and append the positional `pi.system` entry they need, then move to
/// `request`. The agent and settings resolved here are fixed for this request. Only the Harness writes model context
/// to a busy conversation, so the context read here is still current at the commit; display-only entries may land
/// meanwhile.
async fn prepare(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    if cut_off(&task, &runtime) {
        return end_cut_off(&runtime, &task, &context).await;
    }
    let conversation_id = runtime.conversation_id();
    let agent = runtime.agent(&context).await?;
    let settings = runtime.settings();
    let model = agent.model.clone();
    let thinking_level = agent.thinking_level;
    let resolved = model
        .as_ref()
        .and_then(|model| runtime.models().get_model(&model.provider, &model.model_id));
    let (Some(model), Some(resolved)) = (model.clone(), resolved) else {
        return fail_no_model(&runtime, model.as_ref(), &context).await;
    };
    let checkpoint = checkpoint_of(&task)?;
    let GenerationCheckpoint::Prepare {
        attempt,
        compacted,
        overflow,
        threshold: blocked,
    } = checkpoint
    else {
        return Err(unexpected(&checkpoint, "prepare"));
    };
    if let (Some(compacted), Some(overflow)) = (compacted, overflow.as_ref()) {
        let outcomes = runtime.outcomes(&[compacted], &context).await?;
        let summarized = match outcomes.first() {
            Some(TaskOutcome::Completed { result }) => result.get("entryId").is_some(),
            _ => false,
        };
        if !summarized {
            return fail_model_error(&runtime, overflow.clone(), &context).await;
        }
    }
    // A threshold compaction that found nothing to compact or was declined leaves a request that may still fit. One
    // that failed left a context it judged too large: sending it would at best leave no room for the answer.
    if let Some(compacted) = compacted
        && blocked == Some(true)
    {
        let outcomes = runtime.outcomes(&[compacted], &context).await?;
        if let Some(outcome) = outcomes.first()
            && !matches!(outcome, TaskOutcome::Completed { .. })
        {
            return fail_model_error(&runtime, compaction_failure(outcome), &context).await;
        }
    }
    let view = runtime.context(conversation_id, &context, None).await?;
    // The model owes an answer only to a context ending in a user message or tool results; system messages say
    // nothing it answers. Otherwise, as for a continue after an answer or in an empty conversation, end the run
    // before any request.
    let last = view
        .messages
        .iter()
        .rev()
        .find(|message| !matches!(message, Message::System(_)));
    if !matches!(last, Some(Message::User(_) | Message::ToolResult(_))) {
        return fail_nothing_to_answer(&runtime, &context).await;
    }
    let shown = replay_sections(&view.messages);
    let mut env = None;
    match runtime.env(&context).await {
        Ok(built) => env = built,
        Err(failure) => {
            if context
                .abort_signal()
                .is_some_and(|signal| signal.aborted())
            {
                return Err(failure);
            }
            runtime.report(
                failure,
                Some(ReportFrom::Host {
                    callback: HostCallback::Env,
                }),
            )?;
        }
    }
    let read: Arc<dyn DocumentReader> = Arc::new(RuntimeHookApi(runtime.clone()));
    let input = PromptInput {
        conversation_id,
        agent: agent.clone(),
        env,
        shown: shown.clone(),
        read,
    };
    let report: ReportSection<_> = {
        let runtime = runtime.clone();
        let agent = agent.clone();
        Arc::new(move |failure: AbortReason, section: &PromptSection| {
            let extension = section_extension(&agent, &section.key);
            runtime.report(
                failure,
                Some(ReportFrom::Extension {
                    extension: optional_extension(extension.as_deref()),
                }),
            )
        })
    };
    let desired = render_sections(&agent.sections, input, &shown, report, &context).await?;
    let tools: Vec<_> = agent.tools.iter().map(|tool| tool.tool()).collect();
    let entry = plan_system_entry(&view, &desired, &tools, runtime.now()?);
    let threshold = if compacted.is_none() {
        threshold_compaction(
            &view,
            entry.as_ref(),
            resolved.context_window,
            &compaction_policy(&settings, &model, agent.compaction.as_ref()),
        )
    } else {
        None
    };
    if threshold == Some(Threshold::Blocking) {
        // Compact first and prepare again; the transcript is unchanged until the compaction appends.
        let task_id = runtime.task_id();
        return runtime
            .commit(
                change(move |tx, _| {
                    async move {
                        let child = create_compaction(
                            tx,
                            conversation_id,
                            CompactionInput {
                                reason: CompactionReason::Threshold,
                                instructions: None,
                            },
                            Some(task_id),
                        )
                        .await?;
                        let checkpoint = GenerationCheckpoint::Prepare {
                            attempt,
                            compacted: Some(child),
                            overflow: None,
                            threshold: Some(true),
                        };
                        Ok(Some(waiting(checkpoint, vec![child])))
                    }
                    .boxed()
                }),
                &context,
                None,
            )
            .await;
    }
    let stream_options = conversation_stream_options(&settings, &agent);
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    // The context ends in a message the model answers, so the conversation has an entry.
                    let mut cutoff =
                        tx.latest_entry_id(conversation_id).await?.ok_or_else(|| {
                            error(format!("Conversation {conversation_id} has no entry"))
                        })?;
                    if let Some(entry) = entry {
                        cutoff = append_typed(
                            tx,
                            conversation_id,
                            &SYSTEM_ENTRY.kind,
                            TypedEntryDraft {
                                model: entry.model,
                                data: entry.data,
                                head: entry.head,
                                edits: entry.edits,
                            },
                        )
                        .await?
                        .id;
                    }
                    // Checked in this commit, so a compaction admitted during preparation counts.
                    if threshold == Some(Threshold::Background) {
                        let live = live_doc(tx, conversation_id).await?;
                        if get(&live, "compactions")?.is_none() {
                            create_compaction(
                                tx,
                                conversation_id,
                                CompactionInput {
                                    reason: CompactionReason::Threshold,
                                    instructions: None,
                                },
                                None,
                            )
                            .await?;
                        }
                    }
                    let checkpoint = GenerationCheckpoint::Request {
                        attempt,
                        compacted,
                        model,
                        thinking_level,
                        stream_options,
                        cutoff,
                    };
                    Ok(Some(Next::Running { checkpoint }))
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

async fn request(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    // Charging the attempt may itself be what keeps failing, such as converting a huge partial: the limit ends it.
    if cut_off(&task, &runtime) {
        return end_cut_off(&runtime, &task, &context).await;
    }
    let checkpoint = checkpoint_of(&task)?;
    // The host stopped while this request was in flight: a failed attempt, not a resend.
    if task.restarts.is_some() {
        return interrupted(&runtime, &checkpoint, &context).await;
    }
    let GenerationCheckpoint::Request {
        attempt,
        compacted,
        model: ref_,
        thinking_level,
        stream_options,
        cutoff,
    } = checkpoint
    else {
        return Err(unexpected(&checkpoint, "request"));
    };
    let conversation_id = runtime.conversation_id();
    // The attempt shown is presentation, stored like progress (`PROGRESS_COMMIT`); converting a partial left by an
    // interrupted attempt appends an entry, which makes the commit immediate.
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    convert_partial(tx, &live, conversation_id).await?;
                    set(&live, "generation", json!({ "attempt": attempt }))?;
                    Ok(None)
                }
                .boxed()
            }),
            &context,
            Some(PROGRESS_COMMIT),
        )
        .await?;
    let Some(model) = runtime.models().get_model(&ref_.provider, &ref_.model_id) else {
        return fail_no_model(&runtime, Some(&ref_), &context).await;
    };
    let view = runtime
        .context(conversation_id, &context, Some(cutoff))
        .await?;
    let ModelRequest { messages, options } = model_request(
        &runtime,
        &model,
        &view.messages,
        &stream_options,
        Some(thinking_level),
        &context,
    )
    .await?;
    let message = stream_response(&runtime, &model, messages, options, attempt, &context).await?;
    let request = Request {
        attempt,
        compacted,
        model: ref_,
        thinking_level: Some(thinking_level),
        cutoff,
        messages: Some(view.messages),
        poll_at: None,
    };
    classify(&runtime, request, message, &context).await
}

/// After the backoff's sleep; a run before `until` (an early wake, or a record of an earlier version) sleeps again.
async fn retry(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let checkpoint = checkpoint_of(&task)?;
    let GenerationCheckpoint::Retry {
        attempt,
        compacted,
        until,
        poll,
    } = checkpoint.clone()
    else {
        return Err(unexpected(&checkpoint, "retry"));
    };
    if cut_off(&task, &runtime) {
        return end_cut_off(&runtime, &task, &context).await;
    }
    if until > runtime.now()? {
        return runtime.sleep_until(until, checkpoint, &context).await;
    }
    let conversation_id = runtime.conversation_id();
    let now = runtime.now()?;
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    // A poll the host died during polls its response again, as the next attempt.
                    if let Some(poll) = poll {
                        let poll_at = now;
                        set(
                            &live,
                            "generation",
                            json!({ "attempt": attempt + 1.0, "deferred": { "pollAt": poll_at } }),
                        )?;
                        let checkpoint = GenerationCheckpoint::Poll {
                            attempt: attempt + 1.0,
                            compacted,
                            model: poll.model,
                            thinking_level: poll.thinking_level,
                            cutoff: poll.cutoff,
                            handle: poll.handle,
                            poll_at,
                        };
                        return Ok(Some(Next::Running { checkpoint }));
                    }
                    set(&live, "generation", json!({ "attempt": attempt + 1.0 }))?;
                    let checkpoint = GenerationCheckpoint::Prepare {
                        attempt: attempt + 1.0,
                        compacted,
                        overflow: None,
                        threshold: None,
                    };
                    Ok(Some(Next::Running { checkpoint }))
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

/// After the sleep until `pollAt`; a run before it (an early wake, or a record of an earlier version) sleeps again.
async fn poll(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let checkpoint = checkpoint_of(&task)?;
    let GenerationCheckpoint::Poll {
        attempt,
        compacted,
        model: ref_,
        thinking_level,
        cutoff,
        handle,
        poll_at,
    } = checkpoint.clone()
    else {
        return Err(unexpected(&checkpoint, "poll"));
    };
    if cut_off(&task, &runtime) {
        return end_cut_off(&runtime, &task, &context).await;
    }
    // The host stopped while the poll's fetch was in flight: a failed attempt, as for a request. Checked before the
    // time, which may have moved backwards on a replacement host; a sleeping poll is never cut off.
    if task.restarts.is_some() {
        return interrupted(&runtime, &checkpoint, &context).await;
    }
    if poll_at > runtime.now()? {
        return runtime.sleep_until(poll_at, checkpoint, &context).await;
    }
    let models = runtime.models();
    let Some(model) = models.get_model(&ref_.provider, &ref_.model_id) else {
        return fail_no_model(&runtime, Some(&ref_), &context).await;
    };
    let options = ModelsDeferredFetchOptions {
        base: DeferredFetchOptions {
            base: request_options(&runtime, &context),
            wait: None,
        },
        transforms: Default::default(),
    };
    let message = models.fetch_deferred(&model, &handle, Some(options)).await;
    let request = Request {
        attempt,
        compacted,
        model: ref_,
        thinking_level,
        cutoff,
        messages: None,
        poll_at: Some(poll_at),
    };
    classify(&runtime, request, message, &context).await
}

async fn tools(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    if cut_off(&task, &runtime) {
        return end_cut_off(&runtime, &task, &context).await;
    }
    let checkpoint = checkpoint_of(&task)?;
    let GenerationCheckpoint::Tools {
        assistant,
        tools,
        pending,
    } = checkpoint
    else {
        return Err(unexpected(&checkpoint, "tools"));
    };
    let mut rest = pending.into_iter();
    let Some(next) = rest.next() else {
        return finish_tool_round(&runtime, assistant, tools, &context).await;
    };
    let rest: Vec<String> = rest.collect();
    // Sequential round: start the next call and wait for it.
    let conversation_id = runtime.conversation_id();
    let task_id = runtime.task_id();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    let slots = raw_slots(&live)?;
                    let index = slots.iter().position(|slot| {
                        slot.get("callId").and_then(JsonValue::as_str) == Some(next.as_str())
                            && slot.get("taskId").is_none()
                    });
                    let unoffered = index
                        .and_then(|index| slots[index].get("unoffered"))
                        .and_then(JsonValue::as_bool);
                    let id = create_tool_task(tx, task_id, assistant, &next, unoffered).await?;
                    if let Some(index) = index {
                        at(&live, "tools")?
                            .at(index)
                            .map_err(type_error)?
                            .set("taskId", to_json(&id)?)
                            .map_err(type_error)?;
                    }
                    let mut tools = tools;
                    tools.push(id);
                    let checkpoint = GenerationCheckpoint::Tools {
                        assistant,
                        tools,
                        pending: rest,
                    };
                    Ok(Some(waiting(checkpoint, vec![id])))
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

/// Ask the `afterRun` hooks for tasks and create them, as the generation's children, in the commit that moves to
/// `drain`; without any, end the run now.
async fn finish(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let checkpoint = checkpoint_of(&task)?;
    let GenerationCheckpoint::Finish { run } = checkpoint else {
        return Err(unexpected(&checkpoint, "finish"));
    };
    if cut_off(&task, &runtime) {
        return end_answered_cut_off(&runtime, &task, Answered::from(run), &context).await;
    }
    let prepared = Arc::new(Mutex::new(Vec::new()));
    {
        let api = hook_api(&runtime);
        let runtime_ = runtime.clone();
        let prepared = prepared.clone();
        let context = context.clone();
        runtime
            .hooks()
            .each(
                "afterRun",
                Box::new(move |hooks: &GenerationHooks| {
                    let hook = hooks.after_run.clone();
                    let api = api.clone();
                    let runtime = runtime_.clone();
                    let prepared = prepared.clone();
                    let context = context.clone();
                    async move {
                        let Some(hook) = hook else { return Ok(()) };
                        if let Some(asked) = hook(run, api, context).await? {
                            prepare_into(&runtime, &asked, &prepared)?;
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                None,
            )
            .await?;
    }
    let prepared = std::mem::take(&mut *prepared.lock());
    if prepared.is_empty() {
        return end_answered_run(&runtime, Answered::from(run), &context).await;
    }
    let conversation_id = runtime.conversation_id();
    let task_id = runtime.task_id();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let tasks = create_hook_tasks(tx, task_id, &prepared).await?;
                    let live = live_doc(tx, conversation_id).await?;
                    if let Some(live_run) = owned_run(&live, task_id)?
                        && get(&live_run, "afterRun")?.is_some()
                    {
                        let after_run = at(&live_run, "afterRun")?;
                        set(
                            &after_run,
                            "tasks",
                            serde_json::to_value(&tasks).map_err(AbortReason::error)?,
                        )?;
                        // A run held by an earlier version stored no summary; `drain`'s checkpoint keeps only the
                        // answer.
                        if get(&after_run, "summary")?.is_none() {
                            set(
                                &after_run,
                                "summary",
                                serde_json::to_value(run).map_err(AbortReason::error)?,
                            )?;
                        }
                    }
                    let checkpoint = GenerationCheckpoint::Drain {
                        answer: run.answer,
                        tasks: tasks.clone(),
                    };
                    Ok(Some(waiting(checkpoint, tasks)))
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

/// The after-run tasks are terminal, whatever their outcomes: end the run. It reports the summary `pi.live` holds;
/// the checkpoint's answer is the fallback for a run held by an earlier version without one (`answer_of()`).
async fn drain(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let checkpoint = checkpoint_of(&task)?;
    let GenerationCheckpoint::Drain { answer, .. } = checkpoint else {
        return Err(unexpected(&checkpoint, "drain"));
    };
    let fallback = plain_answer(answer);
    if cut_off(&task, &runtime) {
        return end_answered_cut_off(&runtime, &task, fallback, &context).await;
    }
    end_answered_run(&runtime, fallback, &context).await
}

/// The `afterTools` tasks are terminal: end the round, the run too when one asked to terminate.
async fn after_tools(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    if cut_off(&task, &runtime) {
        return end_cut_off(&runtime, &task, &context).await;
    }
    let checkpoint = checkpoint_of(&task)?;
    let GenerationCheckpoint::AfterTools {
        assistant,
        tools,
        tasks,
    } = checkpoint
    else {
        return Err(unexpected(&checkpoint, "afterTools"));
    };
    let mut terminate = false;
    let outcomes = runtime.outcomes(&tasks, &context).await?;
    for (index, outcome) in outcomes.iter().enumerate() {
        let TaskOutcome::Completed { result } = outcome else {
            continue;
        };
        let decision = after_tools_decision(result);
        if decision.is_some_and(|decision| decision.terminate == Some(true)) {
            terminate = true;
        }
        if decision.is_some() {
            continue;
        }
        // Reported against the extension that installed the task, as a rule the one whose hook asked for it.
        let kind = runtime
            .get_task(tasks[index], &context)
            .await?
            .map(|record| record.kind);
        let extension = runtime
            .registry()
            .installed()
            .iter()
            .rev()
            .find(|installed| {
                installed.tasks.as_ref().is_some_and(|tasks| {
                    tasks
                        .iter()
                        .any(|each| Some(each.name()) == kind.as_deref())
                })
            })
            .map(|installed| installed.name.clone());
        let failure = error(format!(
            "afterTools task {} ({}) completed with no AfterToolsDecision",
            tasks[index],
            kind.as_deref().unwrap_or("undefined")
        ));
        runtime.report(
            failure,
            Some(ReportFrom::Extension {
                extension: optional_extension(extension.as_deref()),
            }),
        )?;
    }
    end_tool_round(&runtime, assistant, tools, terminate, &context).await
}

/// The `onYield` tasks are terminal: the first in creation order that completed with a continuation continues the
/// run, as a hook's `continue` does; otherwise the answer stands and the run ends with it.
async fn yield_(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let checkpoint = checkpoint_of(&task)?;
    let GenerationCheckpoint::Yield { answer, tasks } = checkpoint else {
        return Err(unexpected(&checkpoint, "yield"));
    };
    // The run answered: the limit ends it with the answer.
    if cut_off(&task, &runtime) {
        return end_answered_cut_off(&runtime, &task, plain_answer(answer), &context).await;
    }
    let outcomes = runtime.outcomes(&tasks, &context).await?;
    let continuation = outcomes.iter().find_map(yield_continuation);
    let after_run = asks_after_run(&runtime, &context).await?;
    let conversation_id = runtime.conversation_id();
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let boundary =
                        prepare_boundary(tx, conversation_id, queue_modes(&runtime_)).await?;
                    let live = live_doc(tx, conversation_id).await?;
                    if let Some(run) = owned_run(&live, runtime_.task_id())? {
                        delete(&run, "yield")?;
                    }
                    conclude_answer(
                        tx,
                        &runtime_,
                        &live,
                        boundary,
                        answer,
                        continuation,
                        after_run,
                    )
                    .await
                    .map(Some)
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

async fn abort(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let checkpoint = checkpoint_of(&task)?;
    if let Some(polled) = deferred_of(&checkpoint) {
        cancel_deferred(&runtime, &polled.0, &polled.1, &context).await?;
    }
    let conversation_id = runtime.conversation_id();
    // Runs after the round's tool tasks are terminal; calls never started get `aborted` results,
    // unoffered ones `tool_unavailable`.
    let unstarted = match &checkpoint {
        GenerationCheckpoint::Tools {
            assistant, pending, ..
        } => read_calls(&runtime, *assistant, pending, &context).await?,
        _ => Vec::new(),
    };
    let task_id = runtime.task_id();
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    convert_partial(tx, &live, conversation_id).await?;
                    let slots = raw_slots(&live)?;
                    for call in &unstarted {
                        // A call its request did not offer could not have run either way.
                        let unoffered = slots
                            .iter()
                            .find(|slot| {
                                slot.get("callId").and_then(JsonValue::as_str)
                                    == Some(call.id.as_str())
                            })
                            .is_some_and(|slot| {
                                slot.get("unoffered") == Some(&JsonValue::Bool(true))
                            });
                        let result = if unoffered {
                            harness_error(
                                "tool_unavailable",
                                &format!("Tool {} is not available", call.name),
                            )
                        } else {
                            harness_error("aborted", &format!("Tool {} was aborted", call.name))
                        };
                        append_tool_result(
                            tx,
                            conversation_id,
                            call,
                            &result,
                            ToolResultMeta {
                                // Read per result.
                                timestamp: runtime_.now()?,
                                duration_ms: None,
                            },
                        )
                        .await?;
                    }
                    // In `finish`, `drain`, and `yield` the run answered already: it ends with that answer, without
                    // a failure, its inputs `done` (settled with the answer in `yield`).
                    let run = owned_run_json(&live, task_id)?;
                    let answered = answer_of(run.as_ref(), checkpoint_answer(&checkpoint))?;
                    let end = match answered {
                        Some(answered) => RunSettlement::Done {
                            answered,
                            cut: Some(RunCut::Aborted),
                        },
                        None => unanswered(RunFailureReason::Aborted, None),
                    };
                    end_run(tx, &live, conversation_id, task_id, end).await?;
                    Ok(Some(Next::Terminal {
                        outcome: TaskOutcome::Aborted {
                            reason: None,
                            result: None,
                        },
                    }))
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

/// `live.tools ?? []` as plain JSON slots.
fn raw_slots(live: &Draft) -> Result<Vec<JsonValue>, AbortReason> {
    Ok(match get(live, "tools")? {
        Some(JsonValue::Array(slots)) => slots,
        _ => Vec::new(),
    })
}

/// The calls `call_ids` of the assistant entry, in the given order.
async fn read_calls(
    runtime: &Runtime,
    assistant: EntryId,
    call_ids: &[String],
    context: &Context,
) -> Result<Vec<ToolCall>, AbortReason> {
    let entry = runtime
        .entry(assistant, context)
        .await?
        .filter(|entry| ASSISTANT_ENTRY.is(Some(entry)));
    let message = entry
        .and_then(|entry| entry.model)
        .and_then(|model| model.into_iter().next());
    let calls: Vec<ToolCall> = match message {
        Some(Message::Assistant(message)) => message
            .content
            .into_iter()
            .filter_map(|content| match content {
                AssistantContent::ToolCall(call) => Some(call),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    Ok(call_ids
        .iter()
        .filter_map(|id| calls.iter().find(|call| &call.id == id).cloned())
        .collect())
}

/// A tool task for call `call_id`, owned by the generation `owner`; `unoffered` for a call to a tool its request did
/// not offer.
async fn create_tool_task(
    tx: &dyn Tx,
    owner: TaskId,
    assistant: EntryId,
    call_id: &str,
    unoffered: Option<bool>,
) -> Result<TaskId, AbortReason> {
    let input = ToolTaskInput::Model {
        assistant,
        call_id: call_id.to_owned(),
        unoffered: unoffered.filter(|unoffered| *unoffered),
    };
    tx.create_task(
        &*TOOL_TASK,
        serde_json::to_value(&input).map_err(AbortReason::error)?,
        TaskOptions::new(TaskOwnership::Task { task_id: owner }),
    )
    .await
}

/// Which threshold compaction preparation starts before its request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Threshold {
    Blocking,
    Background,
}

/// Which threshold compaction preparation starts before its request: `blocking` above
/// `contextWindow - reserveTokens`, `background` above the background threshold, and only when range selection finds
/// a cut, counting the `pi.system` entry preparation is about to append (`planned`). The caller starts a background one
/// only while no compaction is listed.
fn threshold_compaction(
    view: &ContextView,
    planned: Option<&EntryDraft>,
    context_window: f64,
    policy: &CompactionPolicy,
) -> Option<Threshold> {
    if !policy.enabled || context_window <= 0.0 {
        return None;
    }
    let extra: Vec<Message> = planned
        .and_then(|entry| entry.model.clone())
        .unwrap_or_default();
    let tokens = estimate_context(view, &extra);
    let blocking = context_window - policy.reserve_tokens;
    let background = blocking - policy.background_tokens;
    let over = if tokens > blocking {
        Some(Threshold::Blocking)
    } else if policy.background_tokens > 0.0 && tokens > background {
        Some(Threshold::Background)
    } else {
        None
    };
    over?;
    select_cut(view, policy.keep_recent_tokens)?;
    over
}

/// Error text for a generation whose blocking compaction ended without completing.
fn compaction_failure(outcome: &TaskOutcome) -> String {
    match outcome {
        TaskOutcome::Failed { error, .. } | TaskOutcome::Faulted { error } => {
            format!("Compaction failed: {}", error.message)
        }
        TaskOutcome::Orphaned { reason } => format!("Compaction failed: {reason}"),
        TaskOutcome::Aborted { .. } => "Compaction was aborted".to_owned(),
        TaskOutcome::Completed { .. } => unreachable!("a completed compaction did not fail"),
    }
}

/// Settle the run's inputs `unanswered` with `model_error` and fail with `text`.
async fn fail_model_error(
    runtime: &Runtime,
    text: String,
    context: &Context,
) -> Result<(), AbortReason> {
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let failure = prepare_failure(tx, &runtime_).await?;
                    let live = live_doc(tx, runtime_.conversation_id()).await?;
                    end_failed_run(
                        tx,
                        &runtime_,
                        &live,
                        failure,
                        unanswered(RunFailureReason::ModelError, Some(text.clone())),
                    )
                    .await?;
                    Ok(Some(failed(text, "model_error")))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// The host stopped while this attempt's request or poll was in flight (`TaskRecord.restarts`): a failed attempt
/// under `settings.retry`. The committed partial becomes an aborted entry; the next attempt follows the
/// backoff, a poll's by polling its deferred response again, or, with no retry left, the run ends `interrupted`.
async fn interrupted(
    runtime: &Runtime,
    checkpoint: &GenerationCheckpoint,
    context: &Context,
) -> Result<(), AbortReason> {
    let (attempt, compacted, polled) = match checkpoint {
        GenerationCheckpoint::Request {
            attempt, compacted, ..
        } => (*attempt, *compacted, None),
        GenerationCheckpoint::Poll {
            attempt,
            compacted,
            model,
            thinking_level,
            cutoff,
            handle,
            ..
        } => (
            *attempt,
            *compacted,
            Some(RetryPoll {
                model: model.clone(),
                thinking_level: *thinking_level,
                cutoff: *cutoff,
                handle: handle.clone(),
            }),
        ),
        _ => return Err(unexpected(checkpoint, "request")),
    };
    let policy = runtime.settings().retry;
    let retry = policy.enabled && attempt <= policy.max_retries;
    let from = runtime.now()?;
    let until = if retry {
        from + retry_delay_ms(&retry_policy(&policy), attempt)
    } else {
        0.0
    };
    let text = if polled.is_none() {
        format!(
            "The host stopped while the model was answering, on attempt {}",
            pi_durable_rs_js::number_to_string(attempt)
        )
    } else {
        format!(
            "The host stopped while the deferred answer was fetched, on attempt {}",
            pi_durable_rs_js::number_to_string(attempt)
        )
    };
    // A run that ends does not leave the provider's job running.
    if !retry && let Some(polled) = &polled {
        cancel_deferred(runtime, &polled.model, &polled.handle, context).await?;
    }
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    // Read before the first table write; only a failure uses it.
                    let failure = if retry {
                        None
                    } else {
                        Some(prepare_failure(tx, &runtime_).await?)
                    };
                    let conversation_id = runtime_.conversation_id();
                    let live = live_doc(tx, conversation_id).await?;
                    convert_partial(tx, &live, conversation_id).await?;
                    let Some(failure) = failure else {
                        set(
                            &live,
                            "generation",
                            json!({ "attempt": attempt, "retry": { "from": from, "at": until, "error": text } }),
                        )?;
                        let next = GenerationCheckpoint::Retry {
                            attempt,
                            compacted,
                            until,
                            poll: polled,
                        };
                        return Ok(Some(sleeping(next, until)));
                    };
                    end_failed_run(
                        tx,
                        &runtime_,
                        &live,
                        failure,
                        unanswered(RunFailureReason::Interrupted, Some(text.clone())),
                    )
                    .await?;
                    Ok(Some(failed(text, "interrupted")))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// End a run whose generation was cut off `settings.restartLimit` times in a row. At the limit it still
/// keeps a committed partial as an aborted entry and cancels a deferred response it polled; past the limit that
/// cleanup may be what cut it off, so it ends without it.
async fn end_cut_off(
    runtime: &Runtime,
    task: &Running,
    context: &Context,
) -> Result<(), AbortReason> {
    let checkpoint = checkpoint_of(task)?;
    let text = format!(
        "The generation was interrupted {} in its {} phase",
        cut_off_count(task.restarts),
        checkpoint.phase()
    );
    let salvage = salvageable(task.restarts, runtime.settings().restart_limit);
    if salvage && let Some((model, handle)) = deferred_of(&checkpoint) {
        cancel_deferred(runtime, &model, &handle, context).await?;
    }
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let failure = prepare_failure(tx, &runtime_).await?;
                    let conversation_id = runtime_.conversation_id();
                    let live = live_doc(tx, conversation_id).await?;
                    if salvage {
                        convert_partial(tx, &live, conversation_id).await?;
                    }
                    end_failed_run(
                        tx,
                        &runtime_,
                        &live,
                        failure,
                        unanswered(RunFailureReason::RestartLimit, Some(text.clone())),
                    )
                    .await?;
                    Ok(Some(failed(text, "restart_limit")))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// The deferred response a checkpoint polls, or will poll again after a retry's backoff.
fn deferred_of(checkpoint: &GenerationCheckpoint) -> Option<(ModelRef, DeferredHandle)> {
    match checkpoint {
        GenerationCheckpoint::Poll { model, handle, .. } => Some((model.clone(), handle.clone())),
        GenerationCheckpoint::Retry {
            poll: Some(poll), ..
        } => Some((poll.model.clone(), poll.handle.clone())),
        _ => None,
    }
}

/// Cancel a deferred response no attempt will poll again; a failure is reported, never thrown.
async fn cancel_deferred(
    runtime: &Runtime,
    model: &ModelRef,
    handle: &DeferredHandle,
    context: &Context,
) -> Result<(), AbortReason> {
    let models = runtime.models();
    let Some(model) = models.get_model(&model.provider, &model.model_id) else {
        return Ok(());
    };
    let options: ModelsDeferredCancelOptions = ModelsDeferredCancelOptions {
        base: request_options(runtime, context),
        transforms: Default::default(),
    };
    if let Err(failure) = models.cancel_deferred(&model, handle, Some(options)).await {
        runtime.report(
            AbortReason::error(ModelsError(failure)),
            Some(ReportFrom::Host {
                callback: HostCallback::Models,
            }),
        )?;
    }
    Ok(())
}

/// `{ signal: runtime.signal, telemetry: context.telemetry }`.
fn request_options(runtime: &Runtime, context: &Context) -> ProviderRequestOptions<Model> {
    ProviderRequestOptions {
        signal: Some(runtime.signal()),
        telemetry: Some(context.telemetry()),
        ..Default::default()
    }
}

/// Settle the run's inputs `unanswered` with `no_model` and fail.
async fn fail_no_model(
    runtime: &Runtime,
    ref_: Option<&ModelRef>,
    context: &Context,
) -> Result<(), AbortReason> {
    let message = match ref_ {
        None => "No model is configured".to_owned(),
        Some(ref_) => format!("Model {}/{} is not available", ref_.provider, ref_.model_id),
    };
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let failure = prepare_failure(tx, &runtime_).await?;
                    let live = live_doc(tx, runtime_.conversation_id()).await?;
                    end_failed_run(
                        tx,
                        &runtime_,
                        &live,
                        failure,
                        RunSettlement::Unanswered {
                            reason: RunFailureReason::NoModel,
                            detail: Some(message.clone()),
                            settlement: Some(SubmissionSettlement::Unanswered {
                                reason: "no_model".to_owned(),
                                detail: None,
                            }),
                            last: None,
                        },
                    )
                    .await?;
                    Ok(Some(failed(message, "no_model")))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// End the run without a request: its context has nothing the model would answer.
async fn fail_nothing_to_answer(runtime: &Runtime, context: &Context) -> Result<(), AbortReason> {
    let message = "The conversation has nothing to answer".to_owned();
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let failure = prepare_failure(tx, &runtime_).await?;
                    let live = live_doc(tx, runtime_.conversation_id()).await?;
                    end_failed_run(
                        tx,
                        &runtime_,
                        &live,
                        failure,
                        unanswered(RunFailureReason::NothingToAnswer, None),
                    )
                    .await?;
                    Ok(Some(failed(message, "nothing_to_answer")))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// What a failed run's end needs from the table, read before the commit's first table write.
struct Failure {
    policy: AfterFailedRun,
    boundary: Option<Boundary>,
}

async fn prepare_failure(tx: &dyn Tx, runtime: &Runtime) -> Result<Failure, AbortReason> {
    let settings = runtime.settings();
    let policy = settings.after_failed_run;
    if policy != AfterFailedRun::Continue {
        return Ok(Failure {
            policy,
            boundary: None,
        });
    }
    let boundary = prepare_boundary(tx, runtime.conversation_id(), queue_modes(runtime)).await?;
    Ok(Failure {
        policy,
        boundary: Some(boundary),
    })
}

/// End a failed run, settling its inputs with `end`, and do with the inputs queued behind it what
/// `settings.afterFailedRun` says: keep them, start the next run with them, or withdraw them.
async fn end_failed_run(
    tx: &dyn Tx,
    runtime: &Runtime,
    live: &Draft,
    failure: Failure,
    end: RunSettlement,
) -> Result<(), AbortReason> {
    let conversation_id = runtime.conversation_id();
    end_run(tx, live, conversation_id, runtime.task_id(), end).await?;
    if failure.policy == AfterFailedRun::Withdraw {
        withdraw_queued_inputs(tx, conversation_id, "run_failed").await?;
    }
    let Some(mut boundary) = failure.boundary else {
        return Ok(());
    };
    let result = apply_boundary(tx, &mut boundary, BoundaryAt::Final, runtime.now()?).await?;
    if !result.users.is_empty() {
        start_run(
            tx,
            conversation_id,
            live,
            StartRun {
                inputs: result.users,
                first: result.first,
            },
            Some(StartRunOptions {
                keep_failure: Some(true),
            }),
        )
        .await?;
    }
    Ok(())
}

/// Append a committed partial left by an interrupted, aborted, faulted, or orphaned attempt as an aborted assistant
/// entry; the caller replaces or removes `generation`. `live` is the draft of `pi.live`.
pub async fn convert_partial(
    tx: &dyn Tx,
    live: &Draft,
    conversation_id: ConversationId,
) -> Result<(), AbortReason> {
    let partial =
        get(live, "generation")?.and_then(|generation| generation.get("message").cloned());
    let Some(mut partial) = partial else {
        return Ok(());
    };
    // `{ ...copyJson(partial), stopReason: "aborted" }`: the stored object's keys in their order, with `stopReason` in
    // its place. The message keeps that order and the keys it does not model (`AssistantMessage::json`).
    if let Some(object) = partial.as_object_mut() {
        object.insert("stopReason".to_owned(), json!("aborted"));
    }
    let message: AssistantMessage = from_json(partial)?;
    append_assistant(tx, conversation_id, &message).await?;
    Ok(())
}

/// The stream options of a conversation's requests: the harness's, with the conversation's own cache retention.
pub fn conversation_stream_options(
    settings: &Settings,
    agent: &Agent,
) -> ConversationStreamOptions {
    match agent.cache_retention {
        None => settings.stream.clone(),
        Some(cache_retention) => settings
            .stream
            .clone()
            .with_cache_retention(cache_retention),
    }
}

/// The messages and options of a request over a conversation's `messages`.
pub struct ModelRequest {
    pub messages: Vec<Message>,
    pub options: SimpleStreamOptions,
}

/// The messages and options of a request over a conversation's `messages`, through the generation's `beforeRequest`
/// and `beforeProviderRequest` hooks, even when another task sends it. A compaction's summary request goes through it,
/// so it sends the same prompt as the conversation's own requests and reads their cache.
pub async fn model_request<I, S, R, H>(
    runtime: &Arc<dyn TaskRuntime<I, S, R, H>>,
    model: &Model,
    messages: &[Message],
    stream_options: &ConversationStreamOptions,
    thinking_level: Option<ModelThinkingLevel>,
    context: &Context,
) -> Result<ModelRequest, AbortReason>
where
    I: Send + Sync + 'static,
    S: Send + Sync + 'static,
    R: Send + Sync + 'static,
    H: Send + Sync + 'static,
{
    let prepared = Arc::new(Mutex::new(messages.to_vec()));
    {
        let api = hook_api(runtime);
        let prepared = prepared.clone();
        let context = context.clone();
        let model = model.clone();
        let stream_options = stream_options.clone();
        generation_hooks(runtime)
            .each(
                "beforeRequest",
                Box::new(move |hooks: &GenerationHooks| {
                    let hook = hooks.before_request.clone();
                    let prepared = prepared.clone();
                    let api = api.clone();
                    let context = context.clone();
                    let model = model.clone();
                    let stream_options = stream_options.clone();
                    async move {
                        let Some(hook) = hook else { return Ok(()) };
                        let request = BeforeRequest {
                            messages: prepared.lock().clone(),
                            model,
                            stream_options: Some(stream_options),
                        };
                        if let Some(replaced) = hook(request, api, context).await? {
                            *prepared.lock() = replaced.messages;
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                Some(&GENERATION_TASK.definition.name),
            )
            .await?;
    }
    let messages = prepared.lock().clone();
    let mut options = simple_stream_options(stream_options);
    options.base.base.signal = Some(runtime.signal());
    options.base.base.telemetry = Some(context.telemetry());
    let sessions = crate::harness::scheduler::provider_sessions(&runtime.signal());
    options.base.session_id =
        Some(ensure_provider_session_id(runtime.as_ref(), &sessions, context).await?);
    if let Some(level) = thinking_level {
        options.reasoning = thinking(level);
    }
    {
        let runtime = runtime.clone();
        let context = context.clone();
        options.base.base.on_payload = Some(Arc::new(move |payload, model: &Model| {
            provider_payload(runtime.clone(), model.clone(), payload, context.clone())
                .map(|payload| match payload {
                    Ok(payload) => Ok(Some(payload)),
                    Err(reason) => Err(Box::new(ProviderPayloadError(reason)) as ProviderError),
                })
                .boxed()
        }));
    }
    Ok(ModelRequest { messages, options })
}

/// The hooks of any task's runtime, typed as the generation's, for `each()` with the generation's task name.
fn generation_hooks<I, S, R, H>(
    runtime: &Arc<dyn TaskRuntime<I, S, R, H>>,
) -> Arc<dyn HookRunner<GenerationHooks>>
where
    H: 'static,
{
    cast_hooks::<H, GenerationHooks>(runtime.hooks())
}

/// The `beforeProviderRequest` replacement chain over one provider request body.
async fn provider_payload<I, S, R, H>(
    runtime: Arc<dyn TaskRuntime<I, S, R, H>>,
    model: Model,
    payload: JsonValue,
    context: Context,
) -> Result<JsonValue, AbortReason>
where
    I: Send + Sync + 'static,
    S: Send + Sync + 'static,
    R: Send + Sync + 'static,
    H: Send + Sync + 'static,
{
    let current = Arc::new(Mutex::new(payload));
    let api = hook_api(&runtime);
    let hooks = generation_hooks(&runtime);
    let chain = {
        let current = current.clone();
        hooks.each(
            "beforeProviderRequest",
            Box::new(move |hooks: &GenerationHooks| {
                let hook = hooks.before_provider_request.clone();
                let current = current.clone();
                let api = api.clone();
                let context = context.clone();
                let model = model.clone();
                async move {
                    let Some(hook) = hook else { return Ok(()) };
                    let payload = current.lock().clone();
                    if let Some(replaced) =
                        hook(ProviderRequest { model, payload }, api, context).await?
                    {
                        *current.lock() = replaced.payload;
                    }
                    Ok(())
                }
                .boxed()
            }),
            Some(&GENERATION_TASK.definition.name),
        )
    };
    chain.await?;
    let current = current.lock().clone();
    Ok(current)
}

/// The rejection of a `beforeProviderRequest` chain, thrown from `onPayload`: the provider reports its reason.
#[derive(Debug)]
struct ProviderPayloadError(AbortReason);

impl fmt::Display for ProviderPayloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for ProviderPayloadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.as_error().and_then(|error| error.source())
    }
}

/// The partial of a streamed event, for the events that carry one.
fn event_partial(event: &AssistantMessageEvent) -> Option<&AssistantMessage> {
    match event {
        AssistantMessageEvent::Start { partial }
        | AssistantMessageEvent::TextStart { partial, .. }
        | AssistantMessageEvent::TextDelta { partial, .. }
        | AssistantMessageEvent::TextEnd { partial, .. }
        | AssistantMessageEvent::ThinkingStart { partial, .. }
        | AssistantMessageEvent::ThinkingDelta { partial, .. }
        | AssistantMessageEvent::ThinkingEnd { partial, .. }
        | AssistantMessageEvent::ToolcallStart { partial, .. }
        | AssistantMessageEvent::ToolcallDelta { partial, .. }
        | AssistantMessageEvent::ToolcallEnd { partial, .. } => Some(partial),
        _ => None,
    }
}

/// Stream one request and return the terminal message. Partials commit as trailing writes at most every
/// `progress.partialIntervalMs` (default 100 ms) with one commit in flight, deferred (`PROGRESS_COMMIT`); at the end
/// the throttle stops and that commit is awaited, so no stale partial lands after the outcome. A commit appends what
/// text and thinking grew by and applies the argument changes since the last one (`PartialChanges`), so its cost
/// follows the new text, not the strings' length.
async fn stream_response(
    runtime: &Runtime,
    model: &Model,
    messages: Vec<Message>,
    options: SimpleStreamOptions,
    attempt: f64,
    context: &Context,
) -> Result<AssistantMessage, AbortReason> {
    let interval = runtime.settings().progress.partial_interval_ms;
    let changes = Arc::new(Mutex::new(PartialChanges::new()));
    let (fire, mut fired) = tokio::sync::mpsc::unbounded_channel::<()>();
    let arm = || {
        let fire = fire.clone();
        runtime.set_timer(
            Box::new(move || {
                let _ = fire.send(());
            }),
            interval,
        )
    };
    let flush = |partial: AssistantMessage| -> BoxFuture<'static, Result<(), AbortReason>> {
        // Copy now: the provider keeps changing its partial. The changes since the last commit belong to it.
        let mut message = partial;
        let taken = changes.lock().take(&mut message);
        let runtime = runtime.clone();
        let changes = changes.clone();
        let context = context.clone();
        let conversation_id = runtime.conversation_id();
        async move {
            let committed = {
                let changes = changes.clone();
                let taken = taken.clone();
                runtime
                    .commit(
                        change(move |tx, _| {
                            async move {
                                let live = live_doc(tx, conversation_id).await?;
                                // Read without copying: the generation holds the growing partial.
                                let generation = live.get("generation").map_err(type_error)?;
                                if generation.is_none_or(|value| value.is_null()) {
                                    set(&live, "generation", json!({ "attempt": attempt }))?;
                                }
                                let generation = at(&live, "generation")?;
                                changes.lock().commit(&generation, &mut message, &taken)?;
                                Ok(None)
                            }
                            .boxed()
                        }),
                        &context,
                        Some(PROGRESS_COMMIT),
                    )
                    .await
            };
            if let Err(failure) = committed {
                changes.lock().restore(taken);
                // Rejections after an abort mark or close are expected; the committed state stays consistent.
                if !runtime.signal().aborted() {
                    // Fails once the invocation ended.
                    runtime.report(failure, None)?;
                }
            }
            Ok(())
        }
        .boxed()
    };
    let models = runtime.models();
    let request = pi_durable_rs_ai::types::Context {
        system_prompt: None,
        messages,
        tools: None,
    };
    let events = models.stream_simple(
        model,
        &request,
        Some(ModelsSimpleStreamOptions {
            base: options,
            transforms: Default::default(),
        }),
    );
    let mut iterator = events.iter();
    let mut pending: Option<AssistantMessage> = None;
    let mut timer: Option<crate::types::Disarm> = None;
    let mut in_flight: Option<BoxFuture<'static, Result<(), AbortReason>>> = None;
    loop {
        tokio::select! {
            biased;
            flushed = async { in_flight.as_mut().expect("a commit in flight").await }, if in_flight.is_some() => {
                in_flight = None;
                // A report after the invocation ended reaches no one, so the rejection is dropped.
                drop(flushed);
                if pending.is_some() {
                    timer = Some(arm());
                }
            }
            Some(()) = fired.recv(), if timer.is_some() => {
                timer = None;
                if let Some(partial) = pending.take() {
                    in_flight = Some(flush(partial));
                }
            }
            // The `Stream` impl takes an event only in the poll that returns it, so a branch above that wins drops
            // none.
            event = futures::StreamExt::next(&mut iterator) => {
                let Some(event) = event else { break };
                // A partial without content, such as pi-ai's opening `start` event, shows nothing; a deferred
                // response never gets past it, so it never leaves a partial.
                let Some(partial) = event_partial(&event).filter(|partial| !partial.content.is_empty()) else {
                    continue;
                };
                let partial = partial.clone();
                changes.lock().observe(&event);
                pending = Some(partial);
                if timer.is_none() && in_flight.is_none() {
                    timer = Some(arm());
                }
            }
        }
    }
    let message = events.result().await;
    if let Some(disarm) = timer.take() {
        disarm();
    }
    if let Some(commit) = in_flight.take() {
        commit.await?;
    }
    Ok(message)
}

/// Classify a terminal provider message in one commit that also clears the partial.
async fn classify(
    runtime: &Runtime,
    request: Request,
    mut message: AssistantMessage,
    context: &Context,
) -> Result<(), AbortReason> {
    // An abort mark or close: the abort invocation or the reopened run handles the committed state.
    runtime.signal().throw_if_aborted()?;
    let conversation_id = runtime.conversation_id();
    let Request {
        attempt,
        compacted,
        model: ref_,
        thinking_level,
        cutoff,
        ..
    } = request.clone();
    // Record the requested level, as pi-agent-core's agent loop does.
    if thinking_level.is_some() {
        message.thinking_level = thinking_level;
    }
    if message.stop_reason == StopReason::Deferred
        && let Some(handle) = message.deferred.clone()
    {
        let poll_at = (runtime.now()? + handle.poll_after_ms.unwrap_or(DEFAULT_POLL_AFTER_MS)).max(
            request
                .poll_at
                .map_or(f64::NEG_INFINITY, |poll_at| poll_at + 1.0),
        );
        return runtime
            .commit(
                change(move |tx, _| {
                    async move {
                        let live = live_doc(tx, conversation_id).await?;
                        set(
                            &live,
                            "generation",
                            json!({ "attempt": attempt, "deferred": { "pollAt": poll_at } }),
                        )?;
                        let checkpoint = GenerationCheckpoint::Poll {
                            attempt,
                            compacted,
                            model: ref_,
                            thinking_level,
                            cutoff,
                            handle,
                            poll_at,
                        };
                        Ok(Some(sleeping(checkpoint, poll_at)))
                    }
                    .boxed()
                }),
                context,
                None,
            )
            .await;
    }
    {
        let api = hook_api(runtime);
        let shown = message.clone();
        let context = context.clone();
        runtime
            .hooks()
            .each(
                "afterResponse",
                Box::new(move |hooks: &GenerationHooks| {
                    let hook = hooks.after_response.clone();
                    let message = shown.clone();
                    let api = api.clone();
                    let context = context.clone();
                    async move {
                        match hook {
                            Some(hook) => hook(message, api, context).await,
                            None => Ok(()),
                        }
                    }
                    .boxed()
                }),
                None,
            )
            .await?;
    }
    let calls: Vec<ToolCall> = message
        .content
        .iter()
        .filter_map(|content| match content {
            AssistantContent::ToolCall(call) => Some(call.clone()),
            _ => None,
        })
        .collect();
    if message.stop_reason == StopReason::ToolUse && !calls.is_empty() {
        return start_tool_round(runtime, &request, message, calls, context).await;
    }
    if matches!(
        message.stop_reason,
        StopReason::Stop | StopReason::Length | StopReason::ToolUse
    ) {
        return answer(runtime, message, context).await;
    }
    // The retry and compaction policies govern the next attempt, so they are read now rather than pinned at
    // preparation.
    let settings = runtime.settings();
    let overflow = message.stop_reason == StopReason::Error && is_context_overflow(&message, None);
    let compaction = if overflow && compacted.is_none() {
        let agent = runtime.agent(context).await?;
        Some(compaction_policy(
            &settings,
            &ref_,
            agent.compaction.as_ref(),
        ))
    } else {
        None
    };
    if let Some(compaction) = compaction.filter(|compaction| compaction.enabled) {
        let view = runtime
            .context(conversation_id, context, Some(cutoff))
            .await?;
        if select_cut(&view, compaction.keep_recent_tokens).is_some() {
            let text = message
                .error_message
                .clone()
                .unwrap_or_else(|| "Context overflow".to_owned());
            let task_id = runtime.task_id();
            return runtime
                .commit(
                    change(move |tx, _| {
                        async move {
                            let live = live_doc(tx, conversation_id).await?;
                            append_assistant(tx, conversation_id, &message).await?;
                            delete(&live, "generation")?;
                            let child = create_compaction(
                                tx,
                                conversation_id,
                                CompactionInput {
                                    reason: CompactionReason::Overflow,
                                    instructions: None,
                                },
                                Some(task_id),
                            )
                            .await?;
                            let checkpoint = GenerationCheckpoint::Prepare {
                                attempt,
                                compacted: Some(child),
                                overflow: Some(text),
                                threshold: None,
                            };
                            Ok(Some(waiting(checkpoint, vec![child])))
                        }
                        .boxed()
                    }),
                    context,
                    None,
                )
                .await;
        }
    }
    let policy = settings.retry;
    // An overflow is never retried: only a compaction can make the next request fit.
    let retry = message.stop_reason == StopReason::Error
        && !overflow
        && is_retryable_assistant_error(&message)
        && policy.enabled
        && attempt <= policy.max_retries;
    let from = runtime.now()?;
    let until = if retry {
        from + retry_delay_ms(&retry_policy(&policy), attempt)
    } else {
        0.0
    };
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    // Read before the first table write; only a failure uses it.
                    let failure = if retry {
                        None
                    } else {
                        Some(prepare_failure(tx, &runtime_).await?)
                    };
                    let live = live_doc(tx, conversation_id).await?;
                    append_assistant(tx, conversation_id, &message).await?;
                    let Some(failure) = failure else {
                        let error = message.error_message.clone().unwrap_or_default();
                        set(
                            &live,
                            "generation",
                            json!({ "attempt": attempt, "retry": { "from": from, "at": until, "error": error } }),
                        )?;
                        let checkpoint = GenerationCheckpoint::Retry {
                            attempt,
                            compacted,
                            until,
                            poll: None,
                        };
                        return Ok(Some(sleeping(checkpoint, until)));
                    };
                    let text = message.error_message.clone().unwrap_or_else(|| {
                        format!(
                            "Model response ended with stop reason {}",
                            stop_reason_text(message.stop_reason)
                        )
                    });
                    end_failed_run(
                        tx,
                        &runtime_,
                        &live,
                        failure,
                        unanswered(RunFailureReason::ModelError, Some(text.clone())),
                    )
                    .await?;
                    Ok(Some(failed(text, "model_error")))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

fn stop_reason_text(reason: StopReason) -> String {
    serde_json::to_value(reason)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// A final answer; the final boundary places queued items. The first `onYield` result wins: a continuation
/// appends a user message and hands the run to a successor generation, but only when the inbox holds no user item and
/// no reset; tasks decide whether the answer stands, in `yield`. Otherwise the run's inputs settle `done`; with
/// `afterRun` hooks selected the run waits for the tasks they ask for, in `finish` and `drain`, before the final
/// boundary; without, selected user items start the next run now.
async fn answer(
    runtime: &Runtime,
    message: AssistantMessage,
    context: &Context,
) -> Result<(), AbortReason> {
    // Whether a hook decided, and the continuation it chose.
    let decision: Arc<Mutex<(bool, Option<UserInput>)>> = Arc::new(Mutex::new((false, None)));
    let prepared = Arc::new(Mutex::new(Vec::new()));
    {
        let api = hook_api(runtime);
        let runtime_ = runtime.clone();
        let decision = decision.clone();
        let prepared = prepared.clone();
        let shown = message.clone();
        let context = context.clone();
        runtime
            .hooks()
            .each(
                "onYield",
                Box::new(move |hooks: &GenerationHooks| {
                    let hook = hooks.on_yield.clone();
                    let api = api.clone();
                    let runtime = runtime_.clone();
                    let decision = decision.clone();
                    let prepared = prepared.clone();
                    let message = shown.clone();
                    let context = context.clone();
                    async move {
                        if decision.lock().0 {
                            return Ok(());
                        }
                        let Some(hook) = hook else { return Ok(()) };
                        let Some(decided) = hook(message, api, context).await? else {
                            return Ok(());
                        };
                        decision.lock().0 = true;
                        match decided {
                            YieldHookResult::Tasks { tasks } => {
                                prepare_into(&runtime, &HookTasks { tasks }, &prepared)?;
                            }
                            YieldHookResult::Continue { continue_ } => {
                                decision.lock().1 = Some(continue_);
                            }
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                None,
            )
            .await?;
    }
    let continuation = decision.lock().1.clone();
    let prepared = std::mem::take(&mut *prepared.lock());
    let conversation_id = runtime.conversation_id();
    let task_id = runtime.task_id();
    if !prepared.is_empty() {
        // The answer waits for its deciders: appended, no boundary, the inputs still open.
        return runtime
            .commit(
                change(move |tx, _| {
                    async move {
                        let live = live_doc(tx, conversation_id).await?;
                        let entry = append_assistant(tx, conversation_id, &message).await?;
                        let tasks = create_hook_tasks(tx, task_id, &prepared).await?;
                        delete(&live, "generation")?;
                        if let Some(run) = owned_run(&live, task_id)? {
                            set(&run, "yield", json!({ "answer": entry.id, "tasks": tasks }))?;
                        }
                        let checkpoint = GenerationCheckpoint::Yield {
                            answer: entry.id,
                            tasks: tasks.clone(),
                        };
                        Ok(Some(waiting(checkpoint, tasks)))
                    }
                    .boxed()
                }),
                context,
                None,
            )
            .await;
    }
    let after_run = asks_after_run(runtime, context).await?;
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    // Queue modes are read on the Session line, when the boundary is decided.
                    let boundary =
                        prepare_boundary(tx, conversation_id, queue_modes(&runtime_)).await?;
                    let live = live_doc(tx, conversation_id).await?;
                    let entry = append_assistant(tx, conversation_id, &message).await?;
                    conclude_answer(
                        tx,
                        &runtime_,
                        &live,
                        boundary,
                        entry.id,
                        continuation,
                        after_run,
                    )
                    .await
                    .map(Some)
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// Settle an answer that stands, or take its continuation: shared by `answer()` and the `yield` phase. A
/// continuation is taken only when the inbox holds no user item and no reset (`takes_continuation()`).
async fn conclude_answer(
    tx: &dyn Tx,
    runtime: &Runtime,
    live: &Draft,
    mut boundary: Boundary,
    answer: EntryId,
    continuation: Option<UserInput>,
    after_run: bool,
) -> Result<Next, AbortReason> {
    let conversation_id = runtime.conversation_id();
    let task_id = runtime.task_id();
    let result = completed(answer);
    let continues = if takes_continuation(continuation.as_ref(), &boundary)? {
        continuation
    } else {
        None
    };
    if continues.is_none()
        && after_run
        && let Some(held) = hold_run(tx, live, task_id, RunSummaryReason::Answer, answer, answer)?
    {
        return Ok(held);
    }
    let placed = apply_boundary(tx, &mut boundary, BoundaryAt::Final, runtime.now()?).await?;
    if let Some(continues) = continues {
        let user: Message = from_json(json!({
            "role": "user",
            "content": continues,
            "timestamp": runtime.now()?,
        }))?;
        append_typed(
            tx,
            conversation_id,
            &USER_ENTRY.kind,
            typed_model(vec![user]),
        )
        .await?;
        // The continuation starts the run's turn count over: bounding `onYield` loops is the extension's job.
        if let Some(run) = owned_run(live, task_id)? {
            set(&run, "turns", json!(0))?;
        }
        let successor = create_generation(tx, conversation_id, None).await?;
        hand_over(live, task_id, successor)?;
        delete(live, "generation")?;
        return Ok(result);
    }
    end_run(
        tx,
        live,
        conversation_id,
        task_id,
        RunSettlement::done(plain_answer(answer)),
    )
    .await?;
    if !placed.users.is_empty() {
        start_run(
            tx,
            conversation_id,
            live,
            StartRun {
                inputs: placed.users,
                first: placed.first,
            },
            None,
        )
        .await?;
    }
    Ok(result)
}

/// The continuation an `onYield` task completed with (`YieldDecision`), when it holds a valid user input.
fn yield_continuation(outcome: &TaskOutcome) -> Option<UserInput> {
    let TaskOutcome::Completed { result } = outcome else {
        return None;
    };
    // Task results are task code's: the trust boundary of the decision's shape.
    let input = result.as_object()?.get("continue")?;
    if input.is_string() {
        return pi_durable_rs_js::from_value(input.clone()).ok();
    }
    let content = input
        .as_array()
        .is_some_and(|items| !items.is_empty() && items.iter().all(is_user_content));
    if content {
        pi_durable_rs_js::from_value(input.clone()).ok()
    } else {
        None
    }
}

/// A text item with its text, or an image item with its data and MIME type.
fn is_user_content(item: &JsonValue) -> bool {
    let Some(item) = item.as_object() else {
        return false;
    };
    match item.get("type").and_then(JsonValue::as_str) {
        Some("text") => item.get("text").is_some_and(JsonValue::is_string),
        Some("image") => {
            item.get("data").is_some_and(JsonValue::is_string)
                && item.get("mimeType").is_some_and(JsonValue::is_string)
        }
        _ => false,
    }
}

/// An `afterTools` task's result as an `AfterToolsDecision`: none (`null`) is one; anything else is not.
fn after_tools_decision(result: &JsonValue) -> Option<AfterToolsDecision> {
    if result.is_null() {
        return Some(AfterToolsDecision::default());
    }
    let record = result.as_object()?;
    let only_terminate = record.keys().all(|key| key == "terminate");
    let terminates = record.is_empty() || record.get("terminate") == Some(&JsonValue::Bool(true));
    if only_terminate && terminates {
        Some(AfterToolsDecision {
            terminate: record.get("terminate").and_then(JsonValue::as_bool),
        })
    } else {
        None
    }
}

/// How a run answered, as its end reports it (`RunSummary` without its first entry).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Answered {
    pub reason: RunSummaryReason,
    pub answer: EntryId,
    pub last: EntryId,
}

impl From<RunSummary> for Answered {
    fn from(summary: RunSummary) -> Self {
        Self {
            reason: summary.reason,
            answer: summary.answer,
            last: summary.last,
        }
    }
}

/// A final answer: itself the run's last entry.
pub fn plain_answer(answer: EntryId) -> Answered {
    Answered {
        reason: RunSummaryReason::Answer,
        answer,
        last: answer,
    }
}

/// How the run answered, by a checkpoint of a generation that answered and waits for after-answer work (`finish`,
/// `drain`, `yield`); `None` at any other phase. `drain` and `yield` keep only the answer: a held run's summary is in
/// `pi.live` (`LiveRun.afterRun.summary`), which `answer_of()` prefers, so this is its fallback.
pub fn checkpoint_answer(checkpoint: &GenerationCheckpoint) -> Option<Answered> {
    match checkpoint {
        GenerationCheckpoint::Finish { run } => Some(Answered::from(*run)),
        GenerationCheckpoint::Drain { answer, .. } | GenerationCheckpoint::Yield { answer, .. } => {
            Some(plain_answer(*answer))
        }
        _ => None,
    }
}

/// Whether the phase's agent selects an `afterRun` hook, so a run that answers waits for its tasks.
async fn asks_after_run(runtime: &Runtime, context: &Context) -> Result<bool, AbortReason> {
    let agent = runtime.agent(context).await?;
    let hooks = agent_hooks(&agent.extensions, GENERATION_NAME);
    Ok(hooks.iter().any(|hook| {
        hook.handlers
            .downcast_ref::<GenerationHooks>()
            .is_some_and(|handlers| handlers.after_run.is_some())
    }))
}

/// Commit A of a run that answered with `afterRun` hooks selected: settle the run's inputs `done` with
/// the answer and keep `pi.live.run` for the after-run tasks, then ask the hooks in `finish`. The final boundary waits
/// for the run's end, so queued items stay queued.
fn hold_run(
    tx: &dyn Tx,
    live: &Draft,
    task_id: TaskId,
    reason: RunSummaryReason,
    answer: EntryId,
    last: EntryId,
) -> Result<Option<Next>, AbortReason> {
    let Some(run) = owned_run(live, task_id)? else {
        return Ok(None);
    };
    let inputs: Vec<SubmissionId> = from_json(get(&run, "inputs")?.unwrap_or(json!([])))?;
    for id in inputs {
        tx.settle_submission(id, SubmissionSettlement::Done { answer });
    }
    let first: Option<EntryId> = match get(&run, "first")? {
        Some(first) if !first.is_null() => Some(from_json(first)?),
        _ => None,
    };
    // A run started before `first` was recorded has its answer as its first entry.
    let summary = RunSummary {
        reason,
        first: first.unwrap_or(answer),
        answer,
        last,
    };
    set(&run, "inputs", json!([]))?;
    // Kept for the run's end, which reports how it answered whichever way it ends (`RunEnd`).
    set(
        &run,
        "afterRun",
        json!({ "summary": serde_json::to_value(summary).map_err(AbortReason::error)? }),
    )?;
    delete(live, "generation")?;
    delete(live, "tools")?;
    delete(live, "nestedTools")?;
    Ok(Some(Next::Running {
        checkpoint: GenerationCheckpoint::Finish { run: summary },
    }))
}

/// A task a hook asked for, checked and ready to create: its installed definition's kind and version, its input,
/// and the checkpoint its `initial()` returned when it was checked.
#[derive(Debug, Clone)]
struct PreparedTask {
    name: String,
    version: u32,
    input: JsonValue,
    checkpoint: JsonValue,
}

impl CreatableTask for PreparedTask {
    fn name(&self) -> &str {
        &self.name
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn initial_json(&self, _input: &JsonValue) -> Result<JsonValue, AbortReason> {
        Ok(self.checkpoint.clone())
    }
}

/// `String(value)` of a checkpoint's `phase`.
fn phase_text(phase: Option<&JsonValue>) -> String {
    match phase {
        None => "undefined".to_owned(),
        Some(JsonValue::String(text)) => text.clone(),
        Some(JsonValue::Number(number)) => {
            pi_durable_rs_js::number_to_string(number.as_f64().unwrap_or(f64::NAN))
        }
        Some(JsonValue::Bool(value)) => value.to_string(),
        Some(JsonValue::Null) => "null".to_owned(),
        Some(JsonValue::Array(items)) => items
            .iter()
            .map(|item| match item {
                JsonValue::Null => String::new(),
                item => phase_text(Some(item)),
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(JsonValue::Object(_)) => "[object Object]".to_owned(),
    }
}

/// Check the tasks one hook (`afterTools`, `onYield`, `afterRun`) asked for, off the line, and add those that pass to
/// `prepared`, so a broken request is skipped instead of failing the creating commit: its kind must be an installed
/// task that is not built-in, its input JSON, and its definition's `initial()` must return a JSON checkpoint of one of
/// its phases. The task is created from the installed definition, as every task runs under it, with that checkpoint,
/// so `initial()` runs once. Then returns the rejections, which `hooks.each` reports against the hook's extension.
fn prepare_hook_tasks(
    runtime: &Runtime,
    requests: &[HookTask],
    prepared: &mut Vec<PreparedTask>,
) -> Result<(), AbortReason> {
    let mut rejected = Vec::new();
    let registry = runtime.registry();
    for request in requests {
        let checked = (|| {
            let name = request.task.name().to_owned();
            let Some(installed) = registry.task(&name) else {
                return Err(error(format!("Task {name} is not installed")));
            };
            if BUILTIN_TASKS.iter().any(|builtin| builtin.same(&installed)) {
                return Err(error(format!(
                    "A hook cannot start the built-in task {name}"
                )));
            }
            let input = request.input.clone();
            let definition = installed.definition;
            let checkpoint = definition.initial_json(&input)?;
            let phase = checkpoint.get("phase");
            let known = phase
                .and_then(JsonValue::as_str)
                .is_some_and(|phase| definition.phases().iter().any(|each| each == phase));
            if !known {
                return Err(error(format!(
                    "Task {name} starts at the unknown phase {}",
                    phase_text(phase)
                )));
            }
            Ok(PreparedTask {
                version: definition.version(),
                name,
                input,
                checkpoint,
            })
        })();
        match checked {
            Ok(task) => prepared.push(task),
            Err(failure) => rejected.push(failure),
        }
    }
    match rejected.len() {
        0 => Ok(()),
        1 => Err(rejected.remove(0)),
        _ => Err(AbortReason::error(HookTaskRequestsRejected {
            errors: rejected,
        })),
    }
}

/// `prepareHookTasks()` into the shared list a hook chain collects.
fn prepare_into(
    runtime: &Runtime,
    asked: &HookTasks,
    prepared: &Mutex<Vec<PreparedTask>>,
) -> Result<(), AbortReason> {
    let mut checked = Vec::new();
    let result = prepare_hook_tasks(runtime, &asked.tasks, &mut checked);
    prepared.lock().extend(checked);
    result
}

/// Create the tasks hooks asked for, prepared by `prepare_hook_tasks()`, as children of the generation `owner`.
async fn create_hook_tasks(
    tx: &dyn Tx,
    owner: TaskId,
    prepared: &[PreparedTask],
) -> Result<Vec<TaskId>, AbortReason> {
    let mut tasks = Vec::new();
    for task in prepared {
        tasks.push(
            tx.create_task(
                task,
                task.input.clone(),
                TaskOptions::new(TaskOwnership::Task { task_id: owner }),
            )
            .await?,
        );
    }
    Ok(tasks)
}

/// Commit B of a run that answered: its after-run tasks are terminal, or there were none. Place what the
/// final boundary selects, end the run, and start the next one for selected user items.
async fn end_answered_run(
    runtime: &Runtime,
    fallback: Answered,
    context: &Context,
) -> Result<(), AbortReason> {
    let conversation_id = runtime.conversation_id();
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let mut boundary =
                        prepare_boundary(tx, conversation_id, queue_modes(&runtime_)).await?;
                    let live = live_doc(tx, conversation_id).await?;
                    let run = live.get("run").map_err(type_error)?;
                    let answered = answer_of(run.as_ref(), Some(fallback))?.unwrap_or(fallback);
                    let answer = answered.answer;
                    let placed =
                        apply_boundary(tx, &mut boundary, BoundaryAt::Final, runtime_.now()?)
                            .await?;
                    end_run(
                        tx,
                        &live,
                        conversation_id,
                        runtime_.task_id(),
                        RunSettlement::done(answered),
                    )
                    .await?;
                    if !placed.users.is_empty() {
                        start_run(
                            tx,
                            conversation_id,
                            &live,
                            StartRun {
                                inputs: placed.users,
                                first: placed.first,
                            },
                            None,
                        )
                        .await?;
                    }
                    Ok(Some(completed(answer)))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// End a run that answered once its `finish` or `drain` phase was cut off `settings.restartLimit` times:
/// the run answered, so it ends `completed`, without a failure and without the tasks it would still have waited for,
/// marked so the scheduler reports it `task_interrupted`. Queued items stay queued, as after a failed run.
async fn end_answered_cut_off(
    runtime: &Runtime,
    task: &Running,
    fallback: Answered,
    context: &Context,
) -> Result<(), AbortReason> {
    let checkpoint = checkpoint_of(task)?;
    let text = format!(
        "The generation was interrupted {} in its {} phase",
        cut_off_count(task.restarts),
        checkpoint.phase()
    );
    let conversation_id = runtime.conversation_id();
    let task_id = runtime.task_id();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    let run = live.get("run").map_err(type_error)?;
                    let answered = answer_of(run.as_ref(), Some(fallback))?.unwrap_or(fallback);
                    let answer = answered.answer;
                    let end = RunSettlement::Done {
                        answered,
                        cut: Some(RunCut::RestartLimit),
                    };
                    end_run(tx, &live, conversation_id, task_id, end).await?;
                    let completed =
                        serde_json::to_value(completed(answer)).map_err(AbortReason::error)?;
                    Ok(Some(from_json(ended_by_crashes(completed, &text))?))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// Whether an answer's `onYield` continuation is taken, decided from the inbox before the final boundary
/// places anything: only when it holds no user item, of which the boundary would select one, and no reset, which would
/// otherwise run first. A continuation starts the turn count over.
fn takes_continuation(
    continuation: Option<&UserInput>,
    boundary: &Boundary,
) -> Result<bool, AbortReason> {
    if continuation.is_none() {
        return Ok(false);
    }
    let items = get(&boundary.inbox, "items")?.unwrap_or(json!([]));
    let user = items.as_array().is_some_and(|items| {
        items.iter().any(|item| {
            matches!(
                item.get("mode").and_then(JsonValue::as_str),
                Some("steer" | "followUp")
            )
        })
    });
    if user {
        return Ok(false);
    }
    Ok(!has_queued_reset(&from_json::<Vec<_>>(items)?))
}

/// Append the tool-calling answer and start its tool round in one commit. Every call gets a tool task
/// owned by the generation, in call order, only the first one now when the round is sequential; a call to a tool the
/// request did not offer is flagged, and its task settles `tool_unavailable`. The generation then waits for them in
/// its `tools` phase, keeping the run.
async fn start_tool_round(
    runtime: &Runtime,
    request: &Request,
    message: AssistantMessage,
    calls: Vec<ToolCall>,
    context: &Context,
) -> Result<(), AbortReason> {
    let conversation_id = runtime.conversation_id();
    let messages = match &request.messages {
        Some(messages) => messages.clone(),
        None => {
            runtime
                .context(conversation_id, context, Some(request.cutoff))
                .await?
                .messages
        }
    };
    let offered: HashSet<String> = get_current_tools(&messages)
        .into_iter()
        .map(|tool| tool.name)
        .collect();
    // Read as the round starts; a tool is resolved as its tool task resolves it.
    let tools = runtime.agent(context).await?.tools;
    let sequential = runtime.settings().tool_execution == ToolExecutionMode::Sequential
        || calls.iter().any(|call| {
            offered.contains(&call.name)
                && tools
                    .iter()
                    .find(|tool| tool.name == call.name)
                    .is_some_and(|tool| tool.execution_mode == Some(ToolExecutionMode::Sequential))
        });
    let task_id = runtime.task_id();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let live = live_doc(tx, conversation_id).await?;
                    let entry = append_assistant(tx, conversation_id, &message).await?;
                    let mut slots = Vec::new();
                    let mut tools: Vec<TaskId> = Vec::new();
                    let mut pending: Vec<String> = Vec::new();
                    for call in &calls {
                        let unoffered = !offered.contains(&call.name);
                        if sequential && !tools.is_empty() {
                            pending.push(call.id.clone());
                            let mut slot = json!({ "callId": call.id, "name": call.name, "status": "pending" });
                            if unoffered {
                                slot["unoffered"] = json!(true);
                            }
                            slots.push(slot);
                            continue;
                        }
                        let id = create_tool_task(
                            tx,
                            task_id,
                            entry.id,
                            &call.id,
                            unoffered.then_some(true),
                        )
                        .await?;
                        tools.push(id);
                        let mut slot = json!({
                            "callId": call.id, "name": call.name, "taskId": id, "status": "pending",
                        });
                        if unoffered {
                            slot["unoffered"] = json!(true);
                        }
                        slots.push(slot);
                    }
                    delete(&live, "generation")?;
                    set(&live, "tools", JsonValue::Array(slots))?;
                    if let Some(run) = owned_run(&live, task_id)? {
                        // A tool round is one turn of the run (`AgentState.maxTurns`).
                        let turns = get(&run, "turns")?.and_then(|turns| turns.as_f64()).unwrap_or(0.0);
                        set(&run, "turns", json!(turns + 1.0))?;
                        // A run its boundary started without placing anything, as a continue after an answer, begins
                        // here.
                        if get(&run, "first")?.is_none_or(|first| first.is_null()) {
                            set(&run, "first", json!(entry.id))?;
                        }
                    }
                    let checkpoint = GenerationCheckpoint::Tools {
                        assistant: entry.id,
                        tools: tools.clone(),
                        pending,
                    };
                    Ok(Some(waiting(checkpoint, tools)))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// The round's tools are terminal: ask the `afterTools` hooks, and wait for the tasks they ask for in `afterTools`,
/// or end the round now.
async fn finish_tool_round(
    runtime: &Runtime,
    assistant: EntryId,
    tools: Vec<TaskId>,
    context: &Context,
) -> Result<(), AbortReason> {
    let (_, results) = round_slots(runtime, context).await?;
    let prepared = Arc::new(Mutex::new(Vec::new()));
    {
        let api = hook_api(runtime);
        let runtime_ = runtime.clone();
        let prepared = prepared.clone();
        let context = context.clone();
        runtime
            .hooks()
            .each(
                "afterTools",
                Box::new(move |hooks: &GenerationHooks| {
                    let hook = hooks.after_tools.clone();
                    let api = api.clone();
                    let runtime = runtime_.clone();
                    let prepared = prepared.clone();
                    let results = results.clone();
                    let context = context.clone();
                    async move {
                        let Some(hook) = hook else { return Ok(()) };
                        if let Some(asked) = hook(assistant, results, api, context).await? {
                            prepare_into(&runtime, &asked, &prepared)?;
                        }
                        Ok(())
                    }
                    .boxed()
                }),
                None,
            )
            .await?;
    }
    let prepared = std::mem::take(&mut *prepared.lock());
    if prepared.is_empty() {
        return end_tool_round(runtime, assistant, tools, false, context).await;
    }
    let task_id = runtime.task_id();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let tasks = create_hook_tasks(tx, task_id, &prepared).await?;
                    let checkpoint = GenerationCheckpoint::AfterTools {
                        assistant,
                        tools,
                        tasks: tasks.clone(),
                    };
                    Ok(Some(waiting(checkpoint, tasks)))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// The round's slots in call order, and the result entries they hold.
async fn round_slots(
    runtime: &Runtime,
    context: &Context,
) -> Result<(Vec<ToolSlot>, Vec<EntryId>), AbortReason> {
    let live = runtime
        .snapshot(
            &live_token(),
            DocArgs::owned(runtime.conversation_id()),
            context,
        )
        .await?;
    let slots: Vec<ToolSlot> = match live.and_then(|live| live.get("tools").cloned()) {
        Some(slots) if !slots.is_null() => from_json(slots.to_value())?,
        _ => Vec::new(),
    };
    let results = slots.iter().filter_map(|slot| slot.entry).collect();
    Ok((slots, results))
}

/// End a tool round: apply its controls, append a `handoff`'s reset, and then end the run at the final boundary
/// (`terminate`, asked by every call or by an `afterTools` task), end it like a failure at the conversation's turn
/// limit (`turn_limit`), end it at a queued reset, or hand it to the next generation at the `postTools` boundary, in
/// the handoff's new context when there is one.
async fn end_tool_round(
    runtime: &Runtime,
    assistant: EntryId,
    tools: Vec<TaskId>,
    task_terminates: bool,
    context: &Context,
) -> Result<(), AbortReason> {
    let conversation_id = runtime.conversation_id();
    let mut controls: IndexMap<TaskId, Option<ToolControl>> = IndexMap::new();
    let outcomes = runtime.outcomes(&tools, context).await?;
    for (id, outcome) in tools.iter().zip(outcomes) {
        // Version 1 results have no kind; every result a generation's round reads is a model-issued call's.
        let control = match outcome {
            TaskOutcome::Completed { result }
                if result.get("kind").and_then(JsonValue::as_str) != Some("nested") =>
            {
                // Task results are task code's: a control of another shape asks for nothing.
                result
                    .get("control")
                    .and_then(|control| pi_durable_rs_js::from_value(control.clone()).ok())
            }
            _ => None,
        };
        controls.insert(*id, control);
    }
    let (slots, results) = round_slots(runtime, context).await?;
    // In call order, the slots' order; a slot without a task (faulted or orphaned before it got one) has no control.
    let ordered: Vec<Option<ToolControl>> = slots
        .iter()
        .map(|slot| {
            slot.task_id
                .and_then(|id| controls.get(&id).cloned().flatten())
        })
        .collect();
    // Every call of the round must ask to terminate, unless an `afterTools` task asked for it.
    let terminate = task_terminates
        || (!slots.is_empty()
            && ordered.iter().all(|control| {
                control
                    .as_ref()
                    .is_some_and(|control| control.terminate == Some(true))
            }));
    let added: Vec<String> = ordered
        .iter()
        .flat_map(|control| {
            control
                .as_ref()
                .and_then(|control| control.add_tools.clone())
                .unwrap_or_default()
        })
        .collect();
    // The last handoff in call order wins.
    let handoff = ordered
        .iter()
        .rev()
        .find_map(|control| control.as_ref().and_then(|control| control.handoff.clone()));
    // Read from the phase's agent, as every agent field; a `configure()` during the round applies at its end.
    let max_turns = runtime.agent(context).await?.max_turns;
    let after_run = terminate && asks_after_run(runtime, context).await?;
    let runtime_ = runtime.clone();
    runtime
        .commit(
            change(move |tx, _| {
                async move {
                    let runtime = runtime_;
                    let task_id = runtime.task_id();
                    let mut boundary =
                        prepare_boundary(tx, conversation_id, queue_modes(&runtime)).await?;
                    if !added.is_empty() {
                        add_tools(tx, conversation_id, &added).await?;
                    }
                    let live = live_doc(tx, conversation_id).await?;
                    let now = runtime.now()?;
                    // The run's last entry so far: the newest result, or the assistant when no result has an entry.
                    let mut last = results.iter().copied().fold(assistant, EntryId::max);
                    if let Some(handoff) = handoff {
                        // The handoff's reset precedes every queued item, so queued writes and selected steers land in
                        // its context.
                        let message: Message = from_json(json!({
                            "role": "user", "content": handoff, "timestamp": now,
                        }))?;
                        let entry = append_typed(
                            tx,
                            conversation_id,
                            &RESET_ENTRY.kind,
                            TypedEntryDraft {
                                model: Some(vec![message]),
                                data: None,
                                head: Some(crate::types::DraftHead::SelfEntry),
                                edits: None,
                            },
                        )
                        .await?;
                        boundary.head = Some(entry.id);
                        last = entry.id;
                    }
                    let turns = match owned_run(&live, task_id)? {
                        Some(run) => get(&run, "turns")?
                            .and_then(|turns| turns.as_f64())
                            .unwrap_or(0.0),
                        None => 0.0,
                    };
                    if after_run
                        && let Some(held) = hold_run(
                            tx,
                            &live,
                            task_id,
                            RunSummaryReason::Terminate,
                            assistant,
                            last,
                        )?
                    {
                        return Ok(Some(held));
                    }
                    if terminate {
                        let placed =
                            apply_boundary(tx, &mut boundary, BoundaryAt::Final, now).await?;
                        let answered = Answered {
                            reason: RunSummaryReason::Terminate,
                            answer: assistant,
                            last,
                        };
                        end_run(
                            tx,
                            &live,
                            conversation_id,
                            task_id,
                            RunSettlement::done(answered),
                        )
                        .await?;
                        if !placed.users.is_empty() {
                            start_run(
                                tx,
                                conversation_id,
                                &live,
                                StartRun {
                                    inputs: placed.users,
                                    first: placed.first,
                                },
                                None,
                            )
                            .await?;
                        }
                    } else if let Some(max_turns) = max_turns
                        && turns >= max_turns
                    {
                        // The turn limit ends the run like a failure: `afterFailedRun` decides the queued items, and a
                        // continue resumes it on the round's results. The table was read for the boundary already,
                        // before any write.
                        let policy = runtime.settings().after_failed_run;
                        let failure = Failure {
                            policy,
                            boundary: (policy == AfterFailedRun::Continue).then_some(boundary),
                        };
                        let detail = if turns == 1.0 {
                            "1 turn".to_owned()
                        } else {
                            format!("{} turns", pi_durable_rs_js::number_to_string(turns))
                        };
                        end_failed_run(
                            tx,
                            &runtime,
                            &live,
                            failure,
                            unanswered(RunFailureReason::TurnLimit, Some(detail)),
                        )
                        .await?;
                    } else {
                        // The run's last entry, should a queued reset end it: read before the boundary places the
                        // reset and what follows.
                        let items = get(&boundary.inbox, "items")?.unwrap_or(json!([]));
                        let tail = if has_queued_reset(&from_json::<Vec<_>>(items)?) {
                            conversation_tail(tx, conversation_id).await?
                        } else {
                            None
                        };
                        let placed =
                            apply_boundary(tx, &mut boundary, BoundaryAt::PostTools, now).await?;
                        if placed.reset {
                            // The queued reset cut the run's context before an answer.
                            let end = RunSettlement::Unanswered {
                                reason: RunFailureReason::Reset,
                                detail: None,
                                settlement: None,
                                last: tail,
                            };
                            end_run(tx, &live, conversation_id, task_id, end).await?;
                            if !placed.users.is_empty() {
                                start_run(
                                    tx,
                                    conversation_id,
                                    &live,
                                    StartRun {
                                        inputs: placed.users,
                                        first: placed.first,
                                    },
                                    Some(StartRunOptions {
                                        keep_failure: Some(true),
                                    }),
                                )
                                .await?;
                            }
                        } else {
                            delete(&live, "tools")?;
                            delete(&live, "nestedTools")?;
                            if let Some(run) = owned_run(&live, task_id)? {
                                let inputs = at(&run, "inputs")?;
                                inputs
                                    .push(
                                        placed
                                            .users
                                            .iter()
                                            .map(to_json)
                                            .collect::<Result<Vec<_>, _>>()?,
                                    )
                                    .map_err(type_error)?;
                            }
                            let successor = create_generation(tx, conversation_id, None).await?;
                            hand_over(&live, task_id, successor)?;
                        }
                    }
                    Ok(Some(completed(assistant)))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// Append a provider result and add its usage to `pi.usage` in the same commit.
/// REMINDER: every built-in writer of assistant entries goes through here, so the usage ledger stays complete.
async fn append_assistant(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    message: &AssistantMessage,
) -> Result<EntryRecord, AbortReason> {
    record_usage(
        tx,
        conversation_id,
        UsageBucket::Models,
        &format!("{}/{}", message.provider, message.model),
        &message.usage,
    )
    .await?;
    append_typed(
        tx,
        conversation_id,
        &ASSISTANT_ENTRY.kind,
        typed_model(vec![Message::Assistant(message.clone())]),
    )
    .await
}

/// The run `startRun()` starts: placed input submissions, and its first entry (`LiveRun.first`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartRun {
    pub inputs: Vec<SubmissionId>,
    pub first: Option<EntryId>,
}

/// The options of `startRun()`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StartRunOptions {
    pub keep_failure: Option<bool>,
}

/// Start a run for `inputs`, placed input submissions, whose first entry is `first` (`LiveRun.first`): a new
/// generation takes `pi.live.run`. Removes `runFailure`, unless `keepFailure`: a run started in the commit that ended
/// the failed one keeps its failure.
pub async fn start_run(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    live: &Draft,
    run: StartRun,
    options: Option<StartRunOptions>,
) -> Result<(), AbortReason> {
    let StartRun { inputs, first } = run;
    let task_id = create_generation(tx, conversation_id, Some(inputs.clone())).await?;
    let mut value = json!({ "taskId": task_id, "inputs": inputs, "turns": 0 });
    if let Some(first) = first {
        value["first"] = json!(first);
    }
    set(live, "run", value)?;
    if options.and_then(|options| options.keep_failure) != Some(true) {
        delete(live, "runFailure")?;
    }
    Ok(())
}

/// A generation owned by its conversation. `submission_ids` give its trace and links, from the submissions' carriers.
async fn create_generation(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    submission_ids: Option<Vec<SubmissionId>>,
) -> Result<TaskId, AbortReason> {
    let mut options = TaskOptions::new(TaskOwnership::Conversation);
    options.conversation_id = Some(conversation_id);
    let input = json!({});
    match (tx.as_any().downcast_ref::<Transaction>(), submission_ids) {
        (Some(transaction), Some(submission_ids)) => {
            transaction
                .create_task(
                    &*GENERATION_TASK,
                    input,
                    TaskCreationOptions {
                        options,
                        submission_ids: Some(submission_ids),
                    },
                )
                .await
        }
        _ => tx.create_task(&*GENERATION_TASK, input, options).await,
    }
}

/// Hand run control from `from` to `to`; the run's inputs move with it.
pub fn hand_over(live: &Draft, from: TaskId, to: TaskId) -> Result<(), AbortReason> {
    if let Some(run) = owned_run(live, from)? {
        set(&run, "taskId", json!(to))?;
    }
    Ok(())
}

// Conversions between Durable's and pi-ai's option types.

/// `{ ...streamOptions }` as pi-ai's simple stream options.
fn simple_stream_options(stream: &ConversationStreamOptions) -> SimpleStreamOptions {
    let mut options = SimpleStreamOptions::default();
    options.base.transport = stream.transport;
    options.base.base.timeout_ms = stream.timeout_ms;
    options.base.websocket_connect_timeout_ms = stream.websocket_connect_timeout_ms;
    options.thinking_budgets = stream.thinking_budgets.clone();
    options.base.base.max_retries = stream.max_retries;
    options.base.base.max_retry_delay_ms = stream.max_retry_delay_ms;
    options.base.base.headers = stream.headers.as_ref().map(|headers| {
        headers
            .iter()
            .map(|(name, value)| (name.clone(), Some(value.clone())))
            .collect()
    });
    options.base.metadata = stream.metadata.clone();
    options.base.cache_retention = stream.cache_retention;
    options.deferred = stream.deferred;
    options
}

/// `reasoning: thinkingLevel` for a level other than `off`.
fn thinking(level: ModelThinkingLevel) -> Option<ThinkingLevel> {
    match level {
        ModelThinkingLevel::Off => None,
        ModelThinkingLevel::Minimal => Some(ThinkingLevel::Minimal),
        ModelThinkingLevel::Low => Some(ThinkingLevel::Low),
        ModelThinkingLevel::Medium => Some(ThinkingLevel::Medium),
        ModelThinkingLevel::High => Some(ThinkingLevel::High),
        ModelThinkingLevel::Xhigh => Some(ThinkingLevel::Xhigh),
        ModelThinkingLevel::Max => Some(ThinkingLevel::Max),
    }
}

fn retry_policy(policy: &crate::harness::types::ConversationRetryPolicy) -> RetryPolicy {
    RetryPolicy {
        enabled: policy.enabled,
        max_retries: policy.max_retries,
        base_delay_ms: policy.base_delay_ms,
        max_agent_delay_ms: policy.max_agent_delay_ms,
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::harness::inbox::tests::{commit, queued, session_with_root};
    use crate::harness::inbox::{INBOX_DOC, InboxItem};
    use crate::harness::live::settle_scheduler_outcome;
    use crate::harness::types::QueueMode;
    use crate::harness::usage::USAGE_DOC;
    use crate::types::{
        ROOT_CONVERSATION_ID, SubmissionStatus, SubmissionType, TaskOutcomeError, TaskRecord,
    };

    #[test]
    fn conversation_stream_options_lays_the_conversation_s_cache_retention_over_the_harness_s() {
        use crate::harness::agent::{resolve_agent, resolve_settings};
        use crate::harness::registry::create_registry;
        use crate::harness::types::{AgentState, HarnessSettings, ToolRegistration};
        use pi_durable_rs_ai::types::CacheRetention;

        let settings = resolve_settings(Some(&HarnessSettings {
            stream: Some(ConversationStreamOptions {
                timeout_ms: Some(5.0),
                cache_retention: Some(CacheRetention::Short),
                ..Default::default()
            }),
            ..Default::default()
        }));
        let agent = |cache_retention| {
            resolve_agent(
                Some(&AgentState {
                    cache_retention,
                    ..Default::default()
                }),
                create_registry::<ToolRegistration>().snapshot().as_ref(),
                &settings,
                &|_, _| panic!("no wrapper runs"),
            )
        };
        assert_eq!(
            conversation_stream_options(&settings, &agent(None)),
            settings.stream
        );
        assert_eq!(
            conversation_stream_options(&settings, &agent(Some(CacheRetention::Long))),
            ConversationStreamOptions {
                timeout_ms: Some(5.0),
                cache_retention: Some(CacheRetention::Long),
                ..Default::default()
            }
        );
    }

    /// `{ ...settings.stream, cacheRetention }` keeps the harness's keys in their order, with `cacheRetention` in its
    /// place when the harness's options have it and last otherwise.
    #[test]
    fn conversation_stream_options_keep_the_key_order_of_the_spread() {
        use pi_durable_rs_ai::types::CacheRetention;
        use pi_durable_rs_ai::types::DeferredOption;

        let spread = |stream: ConversationStreamOptions| {
            pi_durable_rs_js::stringify(
                &serde_json::to_value(stream.with_cache_retention(CacheRetention::Long)).unwrap(),
            )
        };
        let built = ConversationStreamOptions {
            timeout_ms: Some(5.0),
            deferred: Some(DeferredOption::Enabled(true)),
            ..Default::default()
        };
        assert_eq!(
            spread(built.clone()),
            r#"{"timeoutMs":5,"deferred":true,"cacheRetention":"long"}"#
        );
        assert_eq!(
            spread(ConversationStreamOptions {
                cache_retention: Some(CacheRetention::Short),
                ..built
            }),
            r#"{"timeoutMs":5,"cacheRetention":"long","deferred":true}"#
        );
        let read = |text: &str| serde_json::from_str::<ConversationStreamOptions>(text).unwrap();
        assert_eq!(
            spread(read(r#"{"deferred":true,"other":1,"timeoutMs":5}"#)),
            r#"{"deferred":true,"other":1,"timeoutMs":5,"cacheRetention":"long"}"#
        );
        assert_eq!(
            spread(read(r#"{"cacheRetention":"short","timeoutMs":5}"#)),
            r#"{"cacheRetention":"long","timeoutMs":5}"#
        );
        // A checkpoint read back writes the bytes it was read with.
        let stored = r#"{"deferred":true,"cacheRetention":"long"}"#;
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(read(stored)).unwrap()),
            stored
        );
    }

    async fn live_draft(tx: &Transaction) -> Result<Draft, AbortReason> {
        live_doc(tx, ROOT_CONVERSATION_ID).await
    }

    fn text(value: &Draft) -> String {
        pi_durable_rs_js::stringify(&value.value().unwrap().to_value())
    }

    fn usage() -> JsonValue {
        json!({
            "input": 10, "output": 3, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 13,
            "cost": { "input": 0.1, "output": 0.2, "cacheRead": 0, "cacheWrite": 0, "total": 0.3 },
        })
    }

    /// A partial as `PartialChanges` commits it: the provider's key order, still `stop`.
    fn partial() -> JsonValue {
        json!({
            "role": "assistant",
            "content": [{ "type": "text", "text": "Hel" }],
            "api": "faux",
            "provider": "faux",
            "model": "m1",
            "usage": usage(),
            "stopReason": "stop",
            "timestamp": 5,
        })
    }

    fn generation_record(id: u64) -> TaskRecord {
        pi_durable_rs_js::from_value(json!({
            "id": id,
            "conversationId": ROOT_CONVERSATION_ID.0,
            "kind": "pi.generation",
            "version": 3,
            "input": {},
            "background": false,
            "abortRequested": false,
            "state": { "status": "pending", "checkpoint": { "phase": "request" } },
        }))
        .unwrap()
    }

    /// The scheduler's fault of a generation goes through `convert_partial()`: the
    /// committed partial becomes an aborted assistant entry without `byTaskId`, its usage is counted, and the run ends
    /// `faulted`.
    #[tokio::test]
    async fn a_faulted_generation_keeps_its_partial_as_an_aborted_entry() {
        let session = session_with_root().await;
        let input = commit(&session, |tx| {
            async move {
                let input = queued(tx, SubmissionType::Input).await?;
                let live = live_draft(tx).await?;
                set(
                    &live,
                    "run",
                    json!({ "taskId": 7, "inputs": [input.0], "turns": 0, "first": 1 }),
                )?;
                set(
                    &live,
                    "generation",
                    json!({ "attempt": 2, "message": partial() }),
                )?;
                let outcome = TaskOutcome::Faulted {
                    error: TaskOutcomeError {
                        message: "broke".into(),
                        detail: None,
                    },
                };
                settle_scheduler_outcome(tx, &generation_record(7), &outcome).await?;
                assert_eq!(
                    text(&live),
                    pi_durable_rs_js::stringify(&json!({
                        "runFailure": {
                            "taskId": 7, "inputs": [input.0], "reason": "faulted", "detail": "broke", "first": 1,
                        },
                    }))
                );
                Ok(input)
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let entry = tx.latest_entry_id(ROOT_CONVERSATION_ID).await?.unwrap();
                let record = tx.entry(entry).await?.unwrap();
                let mut message = partial();
                message["stopReason"] = json!("aborted");
                assert_eq!(
                    pi_durable_rs_js::to_string(&record).unwrap(),
                    pi_durable_rs_js::stringify(&json!({
                        "model": [message], "kind": "pi.assistant", "id": entry.0, "conversationId": 1,
                    }))
                );
                let input = tx.submission(input).await?.unwrap();
                assert_eq!(input.status, SubmissionStatus::Unanswered);
                assert_eq!(input.reason.as_deref(), Some("faulted"));
                let ledger = tx
                    .doc(&USAGE_DOC.erased(), DocArgs::owned(ROOT_CONVERSATION_ID), None)
                    .await?;
                assert_eq!(
                    text(&ledger),
                    pi_durable_rs_js::stringify(&json!({ "models": { "faux/m1": usage() }, "tools": {} }))
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    /// Without a partial, `convert_partial()` appends nothing.
    #[tokio::test]
    async fn convert_partial_without_a_message_appends_nothing() {
        let session = session_with_root().await;
        commit(&session, |tx| {
            async move {
                let live = live_draft(tx).await?;
                set(&live, "generation", json!({ "attempt": 1 }))?;
                let before = tx.latest_entry_id(ROOT_CONVERSATION_ID).await?;
                convert_partial(tx, &live, ROOT_CONVERSATION_ID).await?;
                assert_eq!(tx.latest_entry_id(ROOT_CONVERSATION_ID).await?, before);
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    /// `convert_partial()` appends `{ ...copyJson(partial), stopReason: "aborted" }`: the stored partial's keys in their
    /// order, such as `responseId` that a provider sets after `timestamp`, and the keys `AssistantMessage`
    /// does not model, with `stopReason` in its place.
    #[tokio::test]
    async fn convert_partial_keeps_the_stored_key_order_and_unmodeled_keys() {
        let session = session_with_root().await;
        let mut stored = partial();
        stored["responseId"] = json!("msg_1");
        stored["providerTrace"] = json!({ "b": 1, "a": [2] });
        let written = stored.clone();
        commit(&session, move |tx| {
            async move {
                let live = live_draft(tx).await?;
                set(
                    &live,
                    "generation",
                    json!({ "attempt": 1, "message": written }),
                )?;
                convert_partial(tx, &live, ROOT_CONVERSATION_ID).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let entry = tx.latest_entry_id(ROOT_CONVERSATION_ID).await?.unwrap();
                let record = tx.entry(entry).await?.unwrap();
                let mut message = stored;
                message["stopReason"] = json!("aborted");
                assert_eq!(
                    pi_durable_rs_js::to_string(&record).unwrap(),
                    pi_durable_rs_js::stringify(&json!({
                        "model": [message], "kind": "pi.assistant", "id": entry.0, "conversationId": 1,
                    }))
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    /// `convert_partial()`'s `copyJson(partial)` copies the content blocks as they are stored too: each block's keys in
    /// their order and the keys the block types do not model, such as a provider's.
    #[tokio::test]
    async fn convert_partial_keeps_the_stored_block_key_order_and_unmodeled_keys() {
        let session = session_with_root().await;
        let mut stored = partial();
        stored["content"] = json!([
            { "text": "Hel", "cacheHint": { "z": 1, "a": 2 }, "type": "text", "textSignature": "sig" },
            { "thinkingSignature": "t", "type": "thinking", "thinking": "hm", "providerId": "r1" },
            {
                "arguments": { "b": 1, "a": 2 }, "name": "read", "id": "call_1", "type": "toolCall",
                "serverSide": true,
            },
        ]);
        let written = stored.clone();
        commit(&session, move |tx| {
            async move {
                let live = live_draft(tx).await?;
                set(
                    &live,
                    "generation",
                    json!({ "attempt": 1, "message": written }),
                )?;
                convert_partial(tx, &live, ROOT_CONVERSATION_ID).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let entry = tx.latest_entry_id(ROOT_CONVERSATION_ID).await?.unwrap();
                let record = tx.entry(entry).await?.unwrap();
                let mut message = stored;
                message["stopReason"] = json!("aborted");
                assert_eq!(
                    pi_durable_rs_js::to_string(&record).unwrap(),
                    pi_durable_rs_js::stringify(&json!({
                        "model": [message], "kind": "pi.assistant", "id": entry.0, "conversationId": 1,
                    }))
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    /// A `file` block as the agent app writes it for an attachment in a user message. pi-ai has no such type.
    fn file_block() -> JsonValue {
        json!({
            "type": "file", "file": "594f5228.csv", "name": "Visa.csv", "mimeType": "text/csv", "size": 83080,
            "number": 1,
        })
    }

    /// A stored entry whose message holds a block of a type pi-ai does not model reads and writes back byte
    /// for byte.
    #[tokio::test]
    async fn an_entry_with_a_file_block_reads_and_writes_back_unchanged() {
        let stored = pi_durable_rs_js::stringify(&json!({
            "model": [{
                "role": "user",
                "content": [{ "type": "text", "text": "see the file" }, file_block()],
                "timestamp": 4,
            }],
            "kind": "pi.user", "id": 2, "conversationId": 1,
        }));
        let record: EntryRecord = serde_json::from_str(&stored).unwrap();
        assert_eq!(pi_durable_rs_js::to_string(&record).unwrap(), stored);

        let session = session_with_root().await;
        let draft: EntryDraft = pi_durable_rs_js::from_value(json!({
            "model": [{
                "role": "user", "content": [file_block(), { "type": "text", "text": "and this" }], "timestamp": 4,
            }],
            "kind": "pi.user",
        }))
        .unwrap();
        let id = commit(&session, move |tx| {
            async move { Ok(tx.append_entry(ROOT_CONVERSATION_ID, draft).await?.id) }.boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let record = tx.entry(id).await?.unwrap();
                assert_eq!(
                    pi_durable_rs_js::to_string(&record).unwrap(),
                    pi_durable_rs_js::stringify(&json!({
                        "model": [{
                            "role": "user",
                            "content": [file_block(), { "type": "text", "text": "and this" }],
                            "timestamp": 4,
                        }],
                        "kind": "pi.user", "id": id.0, "conversationId": 1,
                    }))
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    /// `convert_partial()`'s `copyJson(partial)` copies an assistant block of a type pi-ai does not model as it is
    /// stored.
    #[tokio::test]
    async fn convert_partial_copies_blocks_of_unknown_types_unchanged() {
        let session = session_with_root().await;
        let mut stored = partial();
        stored["content"] = json!([
            { "type": "serverToolUse", "id": "s1", "name": "web_search", "input": { "q": "visa" } },
            { "type": "text", "text": "Hel" },
            file_block(),
        ]);
        let written = stored.clone();
        commit(&session, move |tx| {
            async move {
                let live = live_draft(tx).await?;
                set(
                    &live,
                    "generation",
                    json!({ "attempt": 1, "message": written }),
                )?;
                convert_partial(tx, &live, ROOT_CONVERSATION_ID).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let entry = tx.latest_entry_id(ROOT_CONVERSATION_ID).await?.unwrap();
                let record = tx.entry(entry).await?.unwrap();
                let mut message = stored;
                message["stopReason"] = json!("aborted");
                assert_eq!(
                    pi_durable_rs_js::to_string(&record).unwrap(),
                    pi_durable_rs_js::stringify(&json!({
                        "model": [message], "kind": "pi.assistant", "id": entry.0, "conversationId": 1,
                    }))
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    /// A queued input whose content holds a `file` block crosses the inbox boundary into its `pi.user` entry
    /// unchanged, as `applyBoundary()` copies the queued content.
    #[tokio::test]
    async fn the_inbox_boundary_places_a_file_block_unchanged() {
        let session = session_with_root().await;
        let content = json!([{ "text": "see", "type": "text" }, file_block()]);
        let queued_content = content.clone();
        commit(&session, move |tx| {
            async move {
                let id = queued(tx, SubmissionType::Input).await?;
                let inbox = tx
                    .doc(
                        &INBOX_DOC.erased(),
                        DocArgs::owned(ROOT_CONVERSATION_ID),
                        None,
                    )
                    .await?;
                let item = json!({ "id": id.0, "mode": "steer", "content": queued_content });
                let typed: InboxItem = pi_durable_rs_js::from_value(item.clone()).unwrap();
                assert_eq!(
                    pi_durable_rs_js::to_string(&typed).unwrap(),
                    pi_durable_rs_js::stringify(&item)
                );
                inbox
                    .at("items")
                    .map_err(AbortReason::error)?
                    .push([Json::from(item)])
                    .map_err(AbortReason::error)?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let first = commit(&session, move |tx| {
            async move {
                let modes = QueueModes {
                    steering_mode: QueueMode::All,
                    follow_up_mode: QueueMode::All,
                };
                let mut boundary = prepare_boundary(tx, ROOT_CONVERSATION_ID, modes).await?;
                let result = apply_boundary(tx, &mut boundary, BoundaryAt::Final, 9.0).await?;
                Ok(result.first.unwrap())
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let record = tx.entry(first).await?.unwrap();
                assert_eq!(
                    pi_durable_rs_js::to_string(&record).unwrap(),
                    pi_durable_rs_js::stringify(&json!({
                        "model": [{ "role": "user", "content": content, "timestamp": 9 }],
                        "kind": "pi.user", "id": first.0, "conversationId": 1,
                    }))
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    /// A conversation holding `file` blocks gives the provider request its messages with the blocks unchanged.
    #[tokio::test]
    async fn a_conversation_with_file_blocks_requests_them_unchanged() {
        let session = session_with_root().await;
        let messages = json!([
            { "role": "user", "content": [{ "type": "text", "text": "see" }, file_block()], "timestamp": 1 },
            { "role": "user", "content": [file_block(), file_block()], "timestamp": 2 },
        ]);
        let drafts: Vec<EntryDraft> = vec![
            pi_durable_rs_js::from_value(json!({ "model": [messages[0]], "kind": "pi.user" }))
                .unwrap(),
            pi_durable_rs_js::from_value(json!({ "model": [messages[1]], "kind": "app.files" }))
                .unwrap(),
        ];
        commit(&session, move |tx| {
            async move {
                for draft in drafts {
                    tx.append_entry(ROOT_CONVERSATION_ID, draft).await?;
                }
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let storage = session.storage();
        let view = crate::harness::context::read_context(
            &session,
            storage,
            ROOT_CONVERSATION_ID,
            &pi_durable_rs_chord::context::BACKGROUND_CONTEXT,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            pi_durable_rs_js::to_string(&view.messages).unwrap(),
            pi_durable_rs_js::stringify(&messages)
        );
    }

    /// `startRun()` writes `{ taskId, inputs, turns, first? }` and creates a generation at `prepare`, attempt 1;
    /// `keepFailure` keeps `runFailure`.
    #[tokio::test]
    async fn start_run_creates_a_generation_and_takes_the_run() {
        let session = session_with_root().await;
        let task_id = commit(&session, |tx| {
            async move {
                let input = queued(tx, SubmissionType::Input).await?;
                let live = live_draft(tx).await?;
                set(&live, "runFailure", json!({ "taskId": 1 }))?;
                start_run(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &live,
                    StartRun {
                        inputs: vec![input],
                        first: None,
                    },
                    Some(StartRunOptions {
                        keep_failure: Some(true),
                    }),
                )
                .await?;
                let run = get(&live, "run")?.unwrap();
                let task_id = TaskId(run["taskId"].as_u64().unwrap());
                assert_eq!(
                    text(&live),
                    pi_durable_rs_js::stringify(&json!({
                        "runFailure": { "taskId": 1 },
                        "run": { "taskId": task_id.0, "inputs": [input.0], "turns": 0 },
                    }))
                );
                start_run(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &live,
                    StartRun {
                        inputs: vec![],
                        first: Some(EntryId(4)),
                    },
                    None,
                )
                .await?;
                let run = get(&live, "run")?.unwrap();
                let next = run["taskId"].as_u64().unwrap();
                assert_eq!(
                    text(&live),
                    pi_durable_rs_js::stringify(
                        &json!({ "run": { "taskId": next, "inputs": [], "turns": 0, "first": 4 } })
                    )
                );
                hand_over(&live, TaskId(next), TaskId(99))?;
                assert_eq!(get(&live, "run")?.unwrap()["taskId"], json!(99));
                hand_over(&live, TaskId(next), TaskId(100))?;
                assert_eq!(get(&live, "run")?.unwrap()["taskId"], json!(99));
                Ok(task_id)
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let task = tx.task(task_id).await?.unwrap();
                assert_eq!(task.kind, "pi.generation");
                assert_eq!(task.version, 3);
                assert_eq!(
                    pi_durable_rs_js::to_string(&task.state).unwrap(),
                    r#"{"status":"pending","checkpoint":{"phase":"prepare","attempt":1}}"#
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    #[test]
    fn checkpoints_keep_typescript_key_order() {
        let finish = GenerationCheckpoint::Finish {
            run: RunSummary {
                reason: RunSummaryReason::Terminate,
                first: EntryId(2),
                answer: EntryId(5),
                last: EntryId(8),
            },
        };
        assert_eq!(
            pi_durable_rs_js::to_string(&finish).unwrap(),
            r#"{"phase":"finish","run":{"reason":"terminate","answer":5,"last":8,"first":2}}"#
        );
        let back: GenerationCheckpoint =
            serde_json::from_str(&pi_durable_rs_js::to_string(&finish).unwrap()).unwrap();
        assert_eq!(back, finish);
        let poll: GenerationCheckpoint = pi_durable_rs_js::from_value(json!({
            "phase": "poll", "attempt": 2, "compacted": 9,
            "model": { "provider": "faux", "modelId": "m1" }, "thinkingLevel": "high", "cutoff": 4,
            "handle": { "provider": "faux", "modelId": "m1", "api": "faux", "id": "job" }, "pollAt": 100,
        }))
        .unwrap();
        assert_eq!(
            pi_durable_rs_js::to_string(&poll).unwrap(),
            r#"{"phase":"poll","attempt":2,"compacted":9,"model":{"provider":"faux","modelId":"m1"},"thinkingLevel":"high","cutoff":4,"handle":{"provider":"faux","modelId":"m1","api":"faux","id":"job"},"pollAt":100}"#
        );
        let prepare = GenerationCheckpoint::Prepare {
            attempt: 1.0,
            compacted: Some(TaskId(3)),
            overflow: None,
            threshold: Some(true),
        };
        assert_eq!(
            pi_durable_rs_js::to_string(&prepare).unwrap(),
            r#"{"phase":"prepare","attempt":1,"compacted":3,"threshold":true}"#
        );
        let after = GenerationCheckpoint::AfterTools {
            assistant: EntryId(1),
            tools: vec![TaskId(2)],
            tasks: vec![],
        };
        assert_eq!(after.phase(), "afterTools");
        assert_eq!(
            pi_durable_rs_js::to_string(&after).unwrap(),
            r#"{"phase":"afterTools","assistant":1,"tools":[2],"tasks":[]}"#
        );
    }

    #[test]
    fn after_tools_decisions_are_null_or_only_terminate() {
        assert_eq!(
            after_tools_decision(&JsonValue::Null),
            Some(AfterToolsDecision::default())
        );
        assert_eq!(
            after_tools_decision(&json!({})),
            Some(AfterToolsDecision { terminate: None })
        );
        assert_eq!(
            after_tools_decision(&json!({ "terminate": true })),
            Some(AfterToolsDecision {
                terminate: Some(true)
            })
        );
        assert_eq!(after_tools_decision(&json!({ "terminate": false })), None);
        assert_eq!(
            after_tools_decision(&json!({ "terminate": true, "more": 1 })),
            None
        );
        assert_eq!(after_tools_decision(&json!(1)), None);
    }

    #[test]
    fn yield_continuations_need_valid_user_content() {
        let completed = |result: JsonValue| TaskOutcome::Completed { result };
        assert_eq!(
            yield_continuation(&completed(json!({ "continue": "go on" }))),
            Some(UserInput::Text("go on".into()))
        );
        let image =
            json!({ "continue": [{ "type": "image", "data": "AA", "mimeType": "image/png" }] });
        assert!(yield_continuation(&completed(image)).is_some());
        assert_eq!(
            yield_continuation(&completed(json!({ "continue": [] }))),
            None
        );
        assert_eq!(
            yield_continuation(&completed(json!({ "continue": [{ "type": "text" }] }))),
            None
        );
        assert_eq!(yield_continuation(&completed(json!(null))), None);
        let aborted = TaskOutcome::Aborted {
            reason: None,
            result: None,
        };
        assert_eq!(yield_continuation(&aborted), None);
    }

    /// A continuation is the task result's `continue` value as is: the user message `concludeAnswer()` builds from it
    /// holds each item's keys in their order, with the keys the content types do not model.
    #[test]
    fn yield_continuations_keep_the_content_json() {
        let content = json!([
            { "text": "go on", "type": "text", "cacheControl": { "type": "ephemeral" } },
            { "mimeType": "image/png", "data": "AA", "type": "image", "detail": "low" },
        ]);
        let outcome = TaskOutcome::Completed {
            result: json!({ "continue": content }),
        };
        let continues = yield_continuation(&outcome).unwrap();
        let user: Message = from_json(json!({
            "role": "user",
            "content": continues,
            "timestamp": 7,
        }))
        .unwrap();
        assert_eq!(
            pi_durable_rs_js::to_string(&user).unwrap(),
            pi_durable_rs_js::stringify(
                &json!({ "role": "user", "content": content, "timestamp": 7 })
            )
        );
    }

    #[test]
    fn phase_text_is_string_of_the_value() {
        assert_eq!(phase_text(None), "undefined");
        assert_eq!(phase_text(Some(&json!(1.5))), "1.5");
        assert_eq!(phase_text(Some(&json!([1, null, "a"]))), "1,,a");
        assert_eq!(phase_text(Some(&json!({}))), "[object Object]");
        assert_eq!(phase_text(Some(&json!(null))), "null");
    }

    #[test]
    fn compaction_failures_name_the_outcome() {
        let failed = TaskOutcome::Failed {
            error: TaskOutcomeError {
                message: "no summary".into(),
                detail: None,
            },
            result: None,
        };
        assert_eq!(compaction_failure(&failed), "Compaction failed: no summary");
        let aborted = TaskOutcome::Aborted {
            reason: None,
            result: None,
        };
        assert_eq!(compaction_failure(&aborted), "Compaction was aborted");
    }
}
