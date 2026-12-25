use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs_ai::types::{
    AssistantContent, AssistantMessage, CacheRetention, Context as AiContext, Message, Model,
    ModelThinkingLevel, ProviderRequestOptions, SimpleStreamOptions, StopReason, StreamOptions,
    SystemMessage, SystemMessageContent, TextContent, TextOrImageContent, ThinkingLevel,
    ToolChoice, UserMessage, UserMessageContent,
};
use pi_durable_rs_ai::utils::estimate::{calculate_context_tokens, estimate_message_tokens};
use pi_durable_rs_ai::utils::retry::{RetryPolicy, is_retryable_assistant_error, retry_delay_ms};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::{Draft, Json};
use pi_durable_rs_chord::watch::PlainError;
use pi_durable_rs_js::{AbortReason, utf16_len, utf16_slice};
use serde::{Deserialize, Serialize};

use crate::entries::{COMPACTION_ENTRY, CompactionData};
use crate::harness::context::order_tool_results;
use crate::harness::generation::{ModelRequest, conversation_stream_options, model_request};
use crate::harness::inbox::QueueModes;
use crate::harness::live::{
    CompactionStatus, LIVE_DOC, LiveRetry, add_compaction_status, compaction_status, cut_off_count,
    cut_off_too_often, fail_compaction_status, remove_compaction_status,
};
use crate::harness::provider::ensure_provider_session_id;
use crate::harness::scheduler::{hook_api, provider_sessions};
use crate::harness::submissions::admit_submission;
use crate::harness::types::{
    BeforeCompact, CompactDecision, CompactionHooks, CompactionPolicy, CompactionReason,
    CompactionResult, CompactionSettings, ContextView, ConversationStreamOptions, HookApi,
    ModelRef, Settings, SubmissionDraft, SubmissionDraftKind, Summarized,
};
use crate::harness::usage::{UsageBucket, record_usage};
use crate::tasks::define_task;
use crate::types::{
    ConversationId, DocArgs, DraftHead, EntryDraft, EntryId, KeyOrder, NextTaskState, RunningTask,
    Task, TaskDefinition, TaskId, TaskOptions, TaskOutcome, TaskOutcomeError, TaskOwnership,
    TaskRuntime, Tx,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompactionInput {
    pub reason: CompactionReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

/// The pinned summarization request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SummaryRequest {
    pub attempt: f64,
    pub model: ModelRef,
    pub thinking_level: ModelThinkingLevel,
    pub stream_options: ConversationStreamOptions,
    /// Newest entry of the context the range was selected from.
    pub tail: EntryId,
    /// First entry kept verbatim; the summary's `head`.
    pub first_kept: EntryId,
    /// When the range was selected, so the summary records how long it took; absent in a request of an older version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum CompactionCheckpoint {
    Select,
    Summarize(SummaryRequest),
    /// `until` comes after the request's fields, the key order the TypeScript pi-durable writes.
    Retry {
        #[serde(flatten)]
        request: SummaryRequest,
        until: f64,
    },
}

type Runtime =
    Arc<dyn TaskRuntime<CompactionInput, CompactionCheckpoint, CompactionResult, CompactionHooks>>;
type Next = NextTaskState<CompactionCheckpoint, CompactionResult>;
type Running = RunningTask<CompactionInput, CompactionCheckpoint, CompactionResult>;

/// Longest tool result text a serialized summary source keeps.
const TOOL_RESULT_MAX_CHARS: usize = 2000;

const SUMMARY_PREFIX: &str = "The conversation history before this point was compacted into the following summary:\n\n<summary>\n";
const SUMMARY_SUFFIX: &str = "\n</summary>";

const SUMMARIZATION_SYSTEM_PROMPT: &str = "You are a context summarization assistant. Your task is to read a conversation between a user and an AI assistant, then produce a structured summary following the exact format specified.

Do NOT continue the conversation. Do NOT respond to any questions in the conversation. ONLY output the structured summary.";

const CONTINUATION_PROMPT: &str = "This message is not from the user, and the conversation does not go on from your reply: your reply is a summary that replaces the older part of the conversation above. Do NOT continue the conversation. Do NOT respond to any questions in the conversation. Do NOT call a tool. ONLY output the structured summary.";

/// Longest start of the kept messages that a continuation's summary request quotes to show where its range ends.
const KEPT_START_MAX_CHARS: usize = 500;

const SUMMARIZATION_PROMPT: &str = "The messages above are a conversation to summarize. Create a structured context checkpoint summary that another LLM will use to continue the work. If the conversation starts with an earlier summary, preserve its information and fold the newer messages into it.

Use this EXACT format:

## Goal
[What is the user trying to accomplish? Can be multiple items if the session covers different tasks.]

## Constraints & Preferences
- [Any constraints, preferences, or requirements mentioned by user]
- [Or \"(none)\" if none were mentioned]

## Progress
### Done
- [x] [Completed tasks/changes]

### In Progress
- [ ] [Current work]

### Blocked
- [Issues preventing progress, if any]

## Key Decisions
- **[Decision]**: [Brief rationale]

## Next Steps
1. [Ordered list of what should happen next]

## Critical Context
- [Any data, examples, or references needed to continue]
- [Or \"(none)\" if not applicable]

Keep each section concise. Preserve exact file paths, function names, and error messages.";

/// Built-in compaction task (`pi.compaction`, v1): select an old prefix of the model context, summarize
/// it, and place a summary entry whose `head` is the first kept entry. A compaction the generation owns blocks it and
/// appends directly; a conversation-owned one places its summary through a write submission.
pub static COMPACTION_TASK: LazyLock<
    Task<CompactionInput, CompactionCheckpoint, CompactionResult, CompactionHooks>,
> = LazyLock::new(|| {
    let mut phases: IndexMap<String, crate::types::PhaseHandler<_, _, _, _>> = IndexMap::new();
    phases.insert(
        "select".into(),
        Arc::new(|task, runtime, context| select(task, runtime, context).boxed()),
    );
    phases.insert(
        "summarize".into(),
        Arc::new(|task, runtime, context| summarize(task, runtime, context).boxed()),
    );
    phases.insert(
        "retry".into(),
        Arc::new(|task, runtime, context| retry(task, runtime, context).boxed()),
    );
    define_task(TaskDefinition {
        name: "pi.compaction".into(),
        version: 1,
        initial: Arc::new(|_| Ok(CompactionCheckpoint::Select)),
        phases,
        abort: Arc::new(|_task, runtime, context| abort(runtime, context).boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task kind")
});

/// `cutOffTooOften(task, runtime)`: the settings are read only for a task that was cut off at all.
fn cut_off(task: &Running, runtime: &Runtime) -> bool {
    cut_off_too_often(task.restarts, || runtime.settings().restart_limit)
}

async fn select(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    if cut_off(&task, &runtime) {
        return fail_cut_off(&runtime, task.restarts, &context).await;
    }
    let conversation_id = runtime.conversation_id();
    let agent = runtime.agent(&context).await?;
    let settings = runtime.settings();
    let model_ref = agent.model.clone();
    let model = model_ref.as_ref().and_then(|model_ref| {
        runtime
            .models()
            .get_model(&model_ref.provider, &model_ref.model_id)
    });
    let (Some(model_ref), Some(_)) = (model_ref, model) else {
        return fail_no_model(&runtime, agent.model.as_ref(), &context).await;
    };
    let policy = compaction_policy(&settings, &model_ref, agent.compaction.as_ref());
    let view = runtime.context(conversation_id, &context, None).await?;
    let Some(cut) = select_cut(&view, policy.keep_recent_tokens) else {
        return complete(&runtime, &context).await;
    };
    let first_kept = view.entries[cut].id;
    let reason = task.input.reason;
    let instructions = task
        .input
        .instructions
        .clone()
        .or_else(|| settings.compaction.instructions.clone());
    let compaction = BeforeCompact {
        reason,
        entries: view.entries[..cut].to_vec(),
        messages: summarized_messages(&view, cut),
        first_kept,
        instructions,
    };
    let decision: Arc<Mutex<Option<CompactDecision>>> = Arc::new(Mutex::new(None));
    let api: Arc<dyn HookApi> = hook_api(&runtime);
    {
        let decision = decision.clone();
        let context = context.clone();
        runtime
            .hooks()
            .each(
                "beforeCompact",
                Box::new(move |hooks: &CompactionHooks| {
                    let hook = hooks.before_compact.clone();
                    let decision = decision.clone();
                    let compaction = compaction.clone();
                    let api = api.clone();
                    let context = context.clone();
                    async move {
                        let Some(hook) = hook else {
                            return Ok(());
                        };
                        if decision.lock().is_none() {
                            let decided = hook(compaction, api, context).await?;
                            let mut decision = decision.lock();
                            if decision.is_none() {
                                *decision = decided;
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
    let decision = decision.lock().take();
    match decision {
        Some(CompactDecision::Decline) => return complete(&runtime, &context).await,
        Some(CompactDecision::Summary { summary }) => {
            return place(&runtime, first_kept, summary, &context).await;
        }
        None => {}
    }
    let request = SummaryRequest {
        attempt: 1.0,
        model: model_ref,
        thinking_level: agent.thinking_level,
        stream_options: conversation_stream_options(&settings, &agent),
        tail: view
            .entries
            .iter()
            .fold(first_kept, |tail, entry| entry.id.max(tail)),
        first_kept,
        started_at: Some(runtime.now()?),
    };
    runtime
        .commit(
            Box::new(move |_tx, _current| {
                async move {
                    Ok(Some(NextTaskState::Running {
                        checkpoint: CompactionCheckpoint::Summarize(request),
                    }))
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

async fn summarize(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    if cut_off(&task, &runtime) {
        return fail_cut_off(&runtime, task.restarts, &context).await;
    }
    let Some(CompactionCheckpoint::Summarize(request)) = task.state.checkpoint().cloned() else {
        return Err(plain_error(
            "The summarize phase runs at a summarize checkpoint",
        ));
    };
    let SummaryRequest {
        attempt,
        model: model_ref,
        thinking_level,
        stream_options,
        tail,
        first_kept,
        started_at,
    } = request.clone();
    let Some(model) = runtime
        .models()
        .get_model(&model_ref.provider, &model_ref.model_id)
    else {
        return fail_no_model(&runtime, Some(&model_ref), &context).await;
    };
    // The context at `tail` is immutable, so this is the range `select` chose.
    let view = runtime
        .context(runtime.conversation_id(), &context, Some(tail))
        .await?;
    let cut = view
        .entries
        .iter()
        .position(|entry| entry.id == first_kept)
        .unwrap_or_else(|| view.entries.len().saturating_sub(1));
    let mut forwarded = stream_options;
    forwarded.deferred = None;
    forwarded.json.delete_key("deferred");
    let summarizer = summary_request(
        &runtime,
        &model,
        &view,
        cut,
        &task.input,
        &forwarded,
        thinking_level,
        &context,
    )
    .await?;
    // No `max_tokens`: the provider sizes the output from the model's limit and this request's context, as for a turn.
    // A share of `reserve_tokens` as the limit would leave too little room for thinking at high levels.
    let message = runtime
        .models()
        .complete_simple(
            &model,
            &AiContext {
                system_prompt: None,
                messages: summarizer.messages,
                tools: None,
            },
            Some(summarizer.options.into()),
        )
        .await;
    // An abort mark or close: the abort invocation or the reopened task handles the committed state.
    runtime.signal().throw_if_aborted()?;
    let summary = summary_text(&message);
    let policy = runtime.settings().retry;
    let retry = message.stop_reason == StopReason::Error
        && is_retryable_assistant_error(&message)
        && policy.enabled
        && attempt <= policy.max_retries;
    let from = runtime.now()?;
    let until = if retry {
        let policy = RetryPolicy {
            enabled: policy.enabled,
            max_retries: policy.max_retries,
            base_delay_ms: policy.base_delay_ms,
            max_agent_delay_ms: policy.max_agent_delay_ms,
        };
        from + retry_delay_ms(&policy, attempt)
    } else {
        0.0
    };
    let commit_runtime = runtime.clone();
    runtime
        .commit(
            Box::new(move |tx, current| {
                async move {
                    let runtime = commit_runtime;
                    let conversation_id = runtime.conversation_id();
                    record_usage(
                        tx,
                        conversation_id,
                        UsageBucket::Models,
                        &format!("{}/{}", message.provider, message.model),
                        &message.usage,
                    )
                    .await?;
                    let live = tx
                        .doc(&LIVE_DOC.erased(), DocArgs::owned(conversation_id), None)
                        .await?;
                    if let Some(summary) = summary {
                        return place_summary(
                            tx, &runtime, &current, &live, first_kept, &summary, started_at,
                        )
                        .await
                        .map(Some);
                    }
                    if retry {
                        if let Some(status) = compaction_status(&live, runtime.task_id())? {
                            let retry = LiveRetry {
                                from,
                                at: until,
                                error: message.error_message.clone().unwrap_or_default(),
                            };
                            status
                                .set("retry", to_json(&retry)?)
                                .map_err(AbortReason::error)?;
                        }
                        return Ok(Some(NextTaskState::sleeping(
                            CompactionCheckpoint::Retry { request, until },
                            Some(until),
                            None,
                        )));
                    }
                    let text = summary_failure(&message);
                    fail_compaction_status(&live, runtime.task_id(), &text)?;
                    Ok(Some(failed(text, "model_error")))
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

/// After the backoff's sleep; a run before `until` (an early wake, or a record of an earlier version) sleeps again.
async fn retry(task: Running, runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let Some(CompactionCheckpoint::Retry { request, until }) = task.state.checkpoint().cloned()
    else {
        return Err(plain_error("The retry phase runs at a retry checkpoint"));
    };
    if cut_off(&task, &runtime) {
        return fail_cut_off(&runtime, task.restarts, &context).await;
    }
    if until > runtime.now()? {
        let checkpoint = CompactionCheckpoint::Retry { request, until };
        return runtime.sleep_until(until, checkpoint, &context).await;
    }
    let attempt = request.attempt + 1.0;
    let commit_runtime = runtime.clone();
    runtime
        .commit(
            Box::new(move |tx, _current| {
                async move {
                    let runtime = commit_runtime;
                    let live = tx
                        .doc(
                            &LIVE_DOC.erased(),
                            DocArgs::owned(runtime.conversation_id()),
                            None,
                        )
                        .await?;
                    if let Some(status) = compaction_status(&live, runtime.task_id())? {
                        status
                            .set("attempt", Json::from(attempt))
                            .and_then(|()| status.delete("retry"))
                            .map_err(AbortReason::error)?;
                    }
                    Ok(Some(NextTaskState::Running {
                        checkpoint: CompactionCheckpoint::Summarize(SummaryRequest {
                            attempt,
                            ..request
                        }),
                    }))
                }
                .boxed()
            }),
            &context,
            None,
        )
        .await
}

async fn abort(runtime: Runtime, context: Context) -> Result<(), AbortReason> {
    let commit_runtime = runtime.clone();
    runtime
        .commit(
            Box::new(move |tx, _current| {
                async move {
                    let runtime = commit_runtime;
                    let live = tx
                        .doc(
                            &LIVE_DOC.erased(),
                            DocArgs::owned(runtime.conversation_id()),
                            None,
                        )
                        .await?;
                    remove_compaction_status(&live, runtime.task_id())?;
                    Ok(Some(NextTaskState::Terminal {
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

/// Create a compaction task with its status in this commit. `owner` is the generation that waits for it (a blocking
/// compaction); without one it is conversation-owned, and `background` unless it is manual.
pub async fn create_compaction(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    input: CompactionInput,
    owner: Option<TaskId>,
) -> Result<TaskId, AbortReason> {
    let ownership = match owner {
        None => TaskOwnership::Conversation,
        Some(task_id) => TaskOwnership::Task { task_id },
    };
    let background = owner.is_none() && input.reason != CompactionReason::Manual;
    let options = TaskOptions {
        conversation_id: Some(conversation_id),
        background: Some(background),
        ..TaskOptions::new(ownership)
    };
    let value = serde_json::to_value(&input).map_err(AbortReason::error)?;
    let task_id = tx.create_task(&*COMPACTION_TASK, value, options).await?;
    let status = CompactionStatus {
        task_id,
        trigger: input.reason,
        blocking: owner.is_some(),
        attempt: 1.0,
        retry: None,
    };
    let live = tx
        .doc(&LIVE_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await?;
    add_compaction_status(&live, &status)?;
    Ok(task_id)
}

/// The compaction policy for `model` in a conversation, field by field: the conversation's `modelOverrides` entry,
/// the harness's, the conversation's own fields, then the harness-wide policy. A model-specific value beats a general
/// one, and the conversation beats the harness at the same level. The exception: the conversation's own
/// `enabled: false` also beats the harness's model override, since turning compaction off for a conversation does not
/// depend on the model.
pub fn compaction_policy(
    settings: &Settings,
    model: &ModelRef,
    conversation: Option<&CompactionSettings>,
) -> CompactionPolicy {
    let key = format!("{}/{}", model.provider, model.model_id);
    let harness = &settings.compaction;
    let conversation_model = conversation
        .and_then(|conversation| conversation.model_overrides.as_ref())
        .and_then(|overrides| overrides.get(&key));
    let harness_model = harness
        .model_overrides
        .as_ref()
        .and_then(|overrides| overrides.get(&key));
    // The layers in order: the conversation's model override, the harness's, the conversation's own fields.
    macro_rules! field {
        ($name:ident) => {
            conversation_model
                .as_ref()
                .and_then(|layer| layer.$name)
                .or_else(|| harness_model.as_ref().and_then(|layer| layer.$name))
                .or_else(|| conversation.and_then(|layer| layer.$name))
                .unwrap_or(harness.$name)
        };
    }
    let enabled = match conversation_model.as_ref().and_then(|layer| layer.enabled) {
        Some(enabled) => enabled,
        None if conversation.and_then(|layer| layer.enabled) == Some(false) => false,
        None => field!(enabled),
    };
    CompactionPolicy {
        enabled,
        reserve_tokens: field!(reserve_tokens),
        keep_recent_tokens: field!(keep_recent_tokens),
        background_tokens: field!(background_tokens),
    }
}

/// Index in `view.entries` of the first entry a summary keeps, or `None` when there is nothing to compact. Walks
/// back from the tail until `keepRecentTokens` are kept, then cuts at the first candidate at or after
/// that entry: an entry whose contribution starts with a user or assistant message, never a tool result, and never a
/// user entry that a result of the preceding assistant's calls still follows.
pub fn select_cut(view: &ContextView, keep_recent_tokens: f64) -> Option<usize> {
    let contributions = &view.contributions;
    let start = if view.head.is_none() { 0 } else { 1 };
    let candidates: Vec<usize> = (start..contributions.len())
        .filter(|&index| is_candidate(contributions, index))
        .collect();
    let mut kept = 0.0;
    let mut cut = None;
    for index in (start..contributions.len()).rev() {
        for message in &contributions[index] {
            kept += estimate_message_tokens(message);
        }
        if kept < keep_recent_tokens {
            continue;
        }
        cut = candidates
            .iter()
            .copied()
            .find(|&candidate| candidate >= index)
            .or_else(|| candidates.last().copied());
        break;
    }
    let cut = cut?;
    (start..cut)
        .any(|index| !contributions[index].is_empty())
        .then_some(cut)
}

fn is_candidate(contributions: &[Vec<Message>], index: usize) -> bool {
    let first = contributions[index].first();
    if matches!(first, Some(Message::Assistant(_))) {
        return true;
    }
    if !matches!(first, Some(Message::User(_))) {
        return false;
    }
    // A result of the preceding assistant's calls that follows this entry, before the next assistant, belongs before
    // it.
    let mut calls: HashSet<&str> = HashSet::new();
    for before in (0..index).rev() {
        let assistant = contributions[before]
            .iter()
            .rev()
            .find_map(|message| match message {
                Message::Assistant(assistant) => Some(assistant),
                _ => None,
            });
        let Some(assistant) = assistant else {
            continue;
        };
        calls = assistant
            .content
            .iter()
            .filter_map(|content| match content {
                AssistantContent::ToolCall(call) => Some(call.id.as_str()),
                _ => None,
            })
            .collect();
        break;
    }
    if calls.is_empty() {
        return true;
    }
    for (after, contribution) in contributions.iter().enumerate().skip(index) {
        for (position, message) in contribution.iter().enumerate() {
            match message {
                Message::Assistant(_) if after > index || position > 0 => return true,
                Message::ToolResult(result) if calls.contains(result.tool_call_id.as_str()) => {
                    return false;
                }
                _ => {}
            }
        }
    }
    true
}

/// Model messages of the entries before `cut`: the head marker first, ordered like model context.
pub fn summarized_messages(view: &ContextView, cut: usize) -> Vec<Message> {
    let messages: Vec<Message> = view.contributions[..cut.min(view.contributions.len())]
        .iter()
        .flatten()
        .cloned()
        .collect();
    order_tool_results(&messages)
}

/// Model messages of the entries from `cut` on, which the summary keeps verbatim.
fn kept_messages(view: &ContextView, cut: usize) -> Vec<Message> {
    let messages: Vec<Message> = view.contributions[cut.min(view.contributions.len())..]
        .iter()
        .flatten()
        .cloned()
        .collect();
    order_tool_results(&messages)
}

/// Size of a request over `view` followed by `extra`: the usage of the newest assistant appended after
/// the head marker, whose request included the marker, plus estimates of the messages after it; without one,
/// estimates of every message.
pub fn estimate_context(view: &ContextView, extra: &[Message]) -> f64 {
    let mut measured: Option<&AssistantMessage> = None;
    let after = view.head.as_ref().map(|head| head.id);
    for index in (0..view.entries.len()).rev() {
        if measured.is_some() {
            break;
        }
        if after.is_some_and(|after| view.entries[index].id <= after) {
            continue;
        }
        measured = view.contributions[index]
            .iter()
            .rev()
            .find_map(|message| match message {
                Message::Assistant(assistant)
                    if calculate_context_tokens(&assistant.usage) > 0.0 =>
                {
                    Some(assistant)
                }
                _ => None,
            });
    }
    let from = measured.map_or(0, |measured| {
        view.messages
            .iter()
            .rposition(|message| matches!(message, Message::Assistant(each) if each == measured))
            .map_or(0, |index| index + 1)
    });
    let mut tokens = measured.map_or(0.0, |measured| calculate_context_tokens(&measured.usage));
    for message in &view.messages[from..] {
        tokens += estimate_message_tokens(message);
    }
    for message in extra {
        tokens += estimate_message_tokens(message);
    }
    tokens
}

/// The summary of a clean `stop` with text and no tool call; anything else is not a summary.
fn summary_text(message: &AssistantMessage) -> Option<String> {
    if message.stop_reason != StopReason::Stop
        || message
            .content
            .iter()
            .any(|content| matches!(content, AssistantContent::ToolCall(_)))
    {
        return None;
    }
    let text: Vec<&str> = message
        .content
        .iter()
        .filter_map(|content| match content {
            AssistantContent::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect();
    let text = text.join("\n");
    let text = pi_durable_rs_js::trim(&text);
    (!text.is_empty()).then(|| text.to_owned())
}

fn summary_failure(message: &AssistantMessage) -> String {
    if matches!(message.stop_reason, StopReason::Error | StopReason::Aborted) {
        let reason = match message.stop_reason {
            StopReason::Error => "error",
            _ => "aborted",
        };
        return format!(
            "Summarization failed: {}",
            message.error_message.as_deref().unwrap_or(reason)
        );
    }
    if message.stop_reason == StopReason::Length {
        return "Summarization hit the token limit; the summary is incomplete".to_owned();
    }
    if message
        .content
        .iter()
        .any(|content| matches!(content, AssistantContent::ToolCall(_)))
    {
        return "Summarization attempted to call a tool".to_owned();
    }
    "Summarization produced no text".to_owned()
}

/// The summarizer's messages and options. The summary continues the conversation's own request, with the same prompt,
/// tools and cache retention, so it reads the cache that request wrote, and asks for the summary in a last user
/// message that no tool call can answer. An overflowed context does not fit again, so its summary reads a transcript
/// of the summarized messages instead, uncached.
#[allow(
    clippy::too_many_arguments,
    reason = "the call needs every one of them"
)]
async fn summary_request(
    runtime: &Runtime,
    model: &Model,
    view: &ContextView,
    cut: usize,
    input: &CompactionInput,
    stream_options: &ConversationStreamOptions,
    thinking_level: ModelThinkingLevel,
    context: &Context,
) -> Result<ModelRequest, AbortReason> {
    let instructions = input
        .instructions
        .clone()
        .or_else(|| runtime.settings().compaction.instructions);
    let now = runtime.now()?;
    let asked = |text: String| {
        Message::User(UserMessage {
            content: UserMessageContent::Blocks(vec![TextOrImageContent::Text(TextContent::new(
                text,
            ))]),
            timestamp: now,
            ..UserMessage::default()
        })
    };
    if input.reason == CompactionReason::Overflow {
        let messages = vec![
            Message::System(SystemMessage {
                content: SystemMessageContent::Text(SUMMARIZATION_SYSTEM_PROMPT.to_owned()),
                timestamp: now,
                ..SystemMessage::default()
            }),
            asked(transcript_prompt(
                &summarized_messages(view, cut),
                instructions.as_deref(),
            )),
        ];
        let mut options = forwarded_options(stream_options);
        options.cache_retention = Some(CacheRetention::None);
        options.signal = Some(runtime.signal());
        options.telemetry = Some(context.telemetry());
        let sessions = provider_sessions(&runtime.signal());
        options.session_id =
            Some(ensure_provider_session_id(&**runtime, &sessions, context).await?);
        options.reasoning = reasoning_of(thinking_level);
        return Ok(ModelRequest { messages, options });
    }
    let conversation = model_request(
        runtime,
        model,
        &view.messages,
        stream_options,
        Some(thinking_level),
        context,
    )
    .await?;
    let mut messages = conversation.messages;
    messages.push(asked(continuation_prompt(
        &kept_messages(view, cut),
        instructions.as_deref(),
    )));
    let mut options = conversation.options;
    options.tool_choice = Some(ToolChoice::None);
    Ok(ModelRequest { messages, options })
}

/// The user message of a summary from a transcript: the serialized conversation, the prompt, and any instructions.
fn transcript_prompt(messages: &[Message], instructions: Option<&str>) -> String {
    format!(
        "<conversation>\n{}\n</conversation>\n\n{SUMMARIZATION_PROMPT}{}",
        serialize_conversation(messages),
        focus_of(instructions)
    )
}

/// The last user message of a summary that continues the conversation: where its range ends, the prompt, and any
/// instructions.
fn continuation_prompt(kept: &[Message], instructions: Option<&str>) -> String {
    let kept_start = utf16_slice(
        &serialize_conversation(kept),
        0,
        Some(KEPT_START_MAX_CHARS as isize),
    );
    let range = if kept_start.is_empty() {
        "Summarize the whole conversation above.".to_owned()
    } else {
        format!(
            "The newest message that starts like this transcript of it, and everything after it, stays word for word after your summary, so summarize only what comes before it:\n\n<kept>\n{kept_start}\n</kept>"
        )
    };
    format!(
        "{CONTINUATION_PROMPT}\n\n{range}\n\n{SUMMARIZATION_PROMPT}{}",
        focus_of(instructions)
    )
}

fn focus_of(instructions: Option<&str>) -> String {
    instructions.map_or(String::new(), |instructions| {
        format!("\n\nAdditional focus: {instructions}")
    })
}

/// Messages as plain text, so the summarizer reads a transcript instead of continuing it. System messages are
/// omitted. Thinking is omitted too: providers return summaries of the real reasoning, and replayed thinking is often
/// not part of the live context (a block that does not match its request is dropped), so including it can make the
/// request larger than the context it summarizes. Visible text, tool calls, and tool results record what happened.
pub fn serialize_conversation(messages: &[Message]) -> String {
    let mut parts: Vec<String> = Vec::new();
    for message in messages {
        match message {
            Message::User(user) => {
                let text = user_text(&user.content);
                if !text.is_empty() {
                    parts.push(format!("[User]: {text}"));
                }
            }
            Message::Assistant(assistant) => {
                let mut text = Vec::new();
                let mut calls = Vec::new();
                for content in &assistant.content {
                    match content {
                        AssistantContent::Text(content) => text.push(content.text.as_str()),
                        AssistantContent::ToolCall(call) => {
                            let arguments: Vec<String> = call
                                .arguments
                                .iter()
                                .map(|(key, value)| {
                                    format!(
                                        "{key}={}",
                                        pi_durable_rs_js::stringify(&value.to_value())
                                    )
                                })
                                .collect();
                            calls.push(format!("{}({})", call.name, arguments.join(", ")));
                        }
                        AssistantContent::Thinking(_) | AssistantContent::Unknown(_) => {}
                    }
                }
                if !text.is_empty() {
                    parts.push(format!("[Assistant]: {}", text.join("\n")));
                }
                if !calls.is_empty() {
                    parts.push(format!("[Assistant tool calls]: {}", calls.join("; ")));
                }
            }
            Message::ToolResult(result) => {
                let text = blocks_text(&result.content);
                if !text.is_empty() {
                    parts.push(format!(
                        "[Tool result]: {}",
                        truncate(&text, TOOL_RESULT_MAX_CHARS)
                    ));
                }
            }
            Message::System(_) => {}
        }
    }
    parts.join("\n\n")
}

/// `contentText()` of a user message's content.
fn user_text(content: &UserMessageContent) -> String {
    match content {
        UserMessageContent::Text(text) => text.clone(),
        UserMessageContent::Blocks(blocks) => blocks_text(blocks),
    }
}

/// `contentText()` of content blocks: the text blocks, one per line.
fn blocks_text(blocks: &[TextOrImageContent]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            TextOrImageContent::Text(text) => Some(text.text.as_str()),
            TextOrImageContent::Image(_) | TextOrImageContent::Unknown(_) => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Truncate to `max_chars` UTF-16 code units, as JavaScript's `length` and `slice` count.
fn truncate(text: &str, max_chars: usize) -> String {
    let length = utf16_len(text);
    if length <= max_chars {
        return text.to_owned();
    }
    format!(
        "{}\n\n[... {} more characters truncated]",
        utf16_slice(text, 0, Some(max_chars as isize)),
        length - max_chars
    )
}

/// `const { deferred, ...forwarded } = streamOptions` as pi-ai request options.
fn forwarded_options(stream: &ConversationStreamOptions) -> SimpleStreamOptions {
    let request = ProviderRequestOptions {
        timeout_ms: stream.timeout_ms,
        max_retries: stream.max_retries,
        max_retry_delay_ms: stream.max_retry_delay_ms,
        headers: stream.headers.as_ref().map(|headers| {
            headers
                .iter()
                .map(|(name, value)| (name.clone(), Some(value.clone())))
                .collect()
        }),
        ..ProviderRequestOptions::default()
    };
    SimpleStreamOptions {
        base: StreamOptions {
            base: request,
            transport: stream.transport,
            cache_retention: stream.cache_retention,
            websocket_connect_timeout_ms: stream.websocket_connect_timeout_ms,
            metadata: stream.metadata.clone(),
            ..StreamOptions::default()
        },
        thinking_budgets: stream.thinking_budgets.clone(),
        ..SimpleStreamOptions::default()
    }
}

/// `reasoning` of a request at `level`: none when thinking is off.
fn reasoning_of(level: ModelThinkingLevel) -> Option<ThinkingLevel> {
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

/// Place a summary supplied by a hook in its own commit.
async fn place(
    runtime: &Runtime,
    first_kept: EntryId,
    summary: String,
    context: &Context,
) -> Result<(), AbortReason> {
    let commit_runtime = runtime.clone();
    runtime
        .commit(
            Box::new(move |tx, current| {
                async move {
                    let runtime = commit_runtime;
                    let live = tx
                        .doc(
                            &LIVE_DOC.erased(),
                            DocArgs::owned(runtime.conversation_id()),
                            None,
                        )
                        .await?;
                    place_summary(tx, &runtime, &current, &live, first_kept, &summary, None)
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

/// Place the summary entry and complete. A blocking compaction, owned by its generation, appends it: the
/// generation holds the run and waits. A conversation-owned one admits it as a write submission, placed at once when
/// idle, otherwise at the next boundary, or settled `stale`.
/// REMINDER: nothing else may append to a busy conversation, so every non-blocking summary goes through admission.
async fn place_summary(
    tx: &dyn Tx,
    runtime: &Runtime,
    current: &Running,
    live: &Draft,
    first_kept: EntryId,
    summary: &str,
    started_at: Option<f64>,
) -> Result<Next, AbortReason> {
    remove_compaction_status(live, runtime.task_id())?;
    live.delete("compactionFailure")
        .map_err(AbortReason::error)?;
    let text = format!(
        "{SUMMARY_PREFIX}{summary}{SUMMARY_SUFFIX}{}",
        note_after_summary(tx, runtime, first_kept).await?
    );
    let timestamp = runtime.now()?;
    let data = CompactionData {
        reason: current.input.reason,
        duration_ms: match started_at {
            None => None,
            Some(started_at) => Some(runtime.now()? - started_at),
        },
    };
    let entry = summary_entry(first_kept, text, data, timestamp);
    let conversation_id = runtime.conversation_id();
    let result = match current.owner {
        None => {
            let settings = runtime.settings();
            let draft = SubmissionDraft {
                request_id: Some(format!("compaction:{}", runtime.task_id())),
                notify: None,
                draft: SubmissionDraftKind::Write { entry },
            };
            let queue_modes = QueueModes {
                steering_mode: settings.steering_mode,
                follow_up_mode: settings.follow_up_mode,
            };
            let admission = admit_submission(
                tx,
                conversation_id,
                &draft,
                runtime.now()?,
                queue_modes,
                None,
            )
            .await?;
            CompactionResult {
                entry_id: None,
                submission_id: Some(admission.id),
            }
        }
        Some(_) => CompactionResult {
            entry_id: Some(tx.append_entry(conversation_id, entry).await?.id),
            submission_id: None,
        },
    };
    Ok(NextTaskState::Terminal {
        outcome: TaskOutcome::Completed { result },
    })
}

/// `settings.compaction.summaryNote` on a paragraph of its own, or nothing without one.
async fn note_after_summary(
    tx: &dyn Tx,
    runtime: &Runtime,
    first_kept: EntryId,
) -> Result<String, AbortReason> {
    let Some(note) = runtime.settings().compaction.summary_note else {
        return Ok(String::new());
    };
    let Some(kept) = tx.entry(first_kept).await? else {
        return Ok(String::new());
    };
    Ok(format!(
        "\n\n{}",
        note(Summarized {
            conversation_id: runtime.conversation_id(),
            first_kept: kept,
        })
    ))
}

/// The summary entry: `{ kind, head: firstKept, model: [summary message], data: { reason, durationMs? } }`.
fn summary_entry(first_kept: EntryId, text: String, data: CompactionData, now: f64) -> EntryDraft {
    EntryDraft {
        head: Some(DraftHead::Entry(first_kept)),
        model: Some(vec![Message::User(UserMessage {
            content: UserMessageContent::Blocks(vec![TextOrImageContent::Text(TextContent::new(
                text,
            ))]),
            timestamp: now,
            ..UserMessage::default()
        })]),
        data: Some(serde_json::to_value(data).expect("compaction data is JSON")),
        key_order: KeyOrder::new(["kind", "head", "model", "data"]),
        ..EntryDraft::new(COMPACTION_ENTRY.kind.clone())
    }
}

/// Remove the status and complete without a summary.
async fn complete(runtime: &Runtime, context: &Context) -> Result<(), AbortReason> {
    let commit_runtime = runtime.clone();
    runtime
        .commit(
            Box::new(move |tx, _current| {
                async move {
                    let runtime = commit_runtime;
                    let live = tx
                        .doc(
                            &LIVE_DOC.erased(),
                            DocArgs::owned(runtime.conversation_id()),
                            None,
                        )
                        .await?;
                    remove_compaction_status(&live, runtime.task_id())?;
                    Ok(Some(NextTaskState::Terminal {
                        outcome: TaskOutcome::Completed {
                            result: CompactionResult::default(),
                        },
                    }))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// A `failed` outcome with `message` and detail `{ reason }`.
fn failed(message: String, reason: &str) -> Next {
    NextTaskState::Terminal {
        outcome: TaskOutcome::Failed {
            error: TaskOutcomeError {
                message,
                detail: Some(serde_json::json!({ "reason": reason })),
            },
            result: None,
        },
    }
}

/// Record `message` as the compaction's failure and end it `failed` with detail `{ reason }`.
async fn fail_with(
    runtime: &Runtime,
    message: String,
    reason: &'static str,
    context: &Context,
) -> Result<(), AbortReason> {
    let commit_runtime = runtime.clone();
    runtime
        .commit(
            Box::new(move |tx, _current| {
                async move {
                    let runtime = commit_runtime;
                    let live = tx
                        .doc(
                            &LIVE_DOC.erased(),
                            DocArgs::owned(runtime.conversation_id()),
                            None,
                        )
                        .await?;
                    fail_compaction_status(&live, runtime.task_id(), &message)?;
                    Ok(Some(failed(message, reason)))
                }
                .boxed()
            }),
            context,
            None,
        )
        .await
}

/// Fail a compaction cut off `settings.restartLimit` times in a row instead of running it again.
async fn fail_cut_off(
    runtime: &Runtime,
    restarts: Option<u32>,
    context: &Context,
) -> Result<(), AbortReason> {
    let message = format!("Compaction was interrupted {}", cut_off_count(restarts));
    fail_with(runtime, message, "restart_limit", context).await
}

async fn fail_no_model(
    runtime: &Runtime,
    model_ref: Option<&ModelRef>,
    context: &Context,
) -> Result<(), AbortReason> {
    let message = match model_ref {
        None => "No model is configured".to_owned(),
        Some(model_ref) => format!(
            "Model {}/{} is not available",
            model_ref.provider, model_ref.model_id
        ),
    };
    fail_with(runtime, message, "no_model", context).await
}

fn to_json(value: &impl Serialize) -> Result<Json, AbortReason> {
    serde_json::to_value(value)
        .map(Json::from)
        .map_err(AbortReason::error)
}

fn plain_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::types::EntryRecord;

    use serde_json::json;

    use crate::harness::agent::resolve_settings;
    use crate::harness::types::PartialCompactionPolicy;

    fn message(value: serde_json::Value) -> Message {
        pi_durable_rs_js::from_value(value).unwrap()
    }

    fn user(text: &str) -> Message {
        message(json!({ "role": "user", "content": text, "timestamp": 0 }))
    }

    fn assistant(content: serde_json::Value, stop_reason: &str) -> AssistantMessage {
        pi_durable_rs_js::from_value(json!({
            "role": "assistant",
            "content": content,
            "api": "faux",
            "provider": "faux",
            "model": "faux-1",
            "usage": {
                "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
            },
            "stopReason": stop_reason,
            "timestamp": 0,
        }))
        .unwrap()
    }

    fn tool_result(id: &str, text: &str) -> Message {
        message(json!({
            "role": "toolResult",
            "toolCallId": id,
            "toolName": "read",
            "content": [{ "type": "text", "text": text }],
            "isError": false,
            "timestamp": 0,
        }))
    }

    fn entry(id: u64) -> EntryRecord {
        pi_durable_rs_js::from_value(json!({ "id": id, "conversationId": 1, "kind": "pi.user" }))
            .unwrap()
    }

    /// A view without a head marker, one entry per contribution.
    fn view(contributions: Vec<Vec<Message>>) -> ContextView {
        ContextView {
            head: None,
            entries: (1..=contributions.len() as u64).map(entry).collect(),
            messages: contributions.iter().flatten().cloned().collect(),
            contributions,
        }
    }

    #[test]
    fn policies_layer_model_overrides_over_conversation_fields() {
        let mut settings = resolve_settings(None);
        let model = ModelRef::new("p", "m");
        settings.compaction.model_overrides = Some(
            IndexMap::from([(
                "p/m".to_owned(),
                PartialCompactionPolicy {
                    enabled: Some(true),
                    reserve_tokens: Some(100.0),
                    ..PartialCompactionPolicy::default()
                },
            )])
            .into(),
        );
        let conversation = CompactionSettings {
            enabled: Some(false),
            reserve_tokens: Some(200.0),
            keep_recent_tokens: Some(300.0),
            ..CompactionSettings::default()
        };
        let policy = compaction_policy(&settings, &model, Some(&conversation));
        assert_eq!(
            policy,
            CompactionPolicy {
                // The conversation's own `enabled: false` beats the harness's model override.
                enabled: false,
                reserve_tokens: 100.0,
                keep_recent_tokens: 300.0,
                background_tokens: settings.compaction.background_tokens,
            }
        );
        let conversation = CompactionSettings {
            model_overrides: Some(
                IndexMap::from([(
                    "p/m".to_owned(),
                    PartialCompactionPolicy {
                        enabled: Some(true),
                        reserve_tokens: Some(50.0),
                        ..PartialCompactionPolicy::default()
                    },
                )])
                .into(),
            ),
            ..conversation
        };
        let policy = compaction_policy(&settings, &model, Some(&conversation));
        assert!(policy.enabled);
        assert_eq!(policy.reserve_tokens, 50.0);
        let other = ModelRef::new("p", "other");
        let policy = compaction_policy(&settings, &other, None);
        assert_eq!(policy.enabled, settings.compaction.enabled);
        assert_eq!(policy.reserve_tokens, settings.compaction.reserve_tokens);
    }

    #[test]
    fn cuts_keep_tool_results_with_their_calls() {
        let long = "word ".repeat(200);
        let call = assistant(
            json!([{ "type": "toolCall", "id": "c1", "name": "read", "arguments": { "path": "a" } }]),
            "toolUse",
        );
        let answer = assistant(json!([{ "type": "text", "text": long }]), "stop");
        let view = view(vec![
            vec![user(&long)],
            vec![Message::Assistant(call)],
            // A steer placed between the call and its result is no candidate.
            vec![user("steer")],
            vec![tool_result("c1", "contents")],
            vec![Message::Assistant(answer)],
            vec![user(&long)],
        ]);
        assert!(!is_candidate(&view.contributions, 2));
        assert!(!is_candidate(&view.contributions, 3));
        assert!(is_candidate(&view.contributions, 4));
        // Keeping one long message cuts at it; keeping a little more moves the cut to the next candidate before it.
        assert_eq!(select_cut(&view, 10.0), Some(5));
        assert_eq!(select_cut(&view, 300.0), Some(4));
        // Everything kept: nothing to compact before the first candidate.
        assert_eq!(select_cut(&view, 1e9), None);
        let summarized = summarized_messages(&view, 4);
        assert_eq!(summarized.len(), 4);
        assert!(matches!(summarized[2], Message::ToolResult(_)));
        assert!(matches!(summarized[3], Message::User(_)));
    }

    #[test]
    fn conversations_serialize_as_a_transcript() {
        let call = assistant(
            json!([
                { "type": "thinking", "thinking": "hidden" },
                { "type": "text", "text": "Reading" },
                { "type": "toolCall", "id": "c1", "name": "read", "arguments": { "path": "a.txt", "limit": 2 } },
                { "type": "toolCall", "id": "c2", "name": "ls", "arguments": {} },
            ]),
            "toolUse",
        );
        let messages = vec![
            message(json!({ "role": "system", "content": "skipped", "timestamp": 0 })),
            user("Hi"),
            Message::Assistant(call),
            tool_result("c1", &"é".repeat(2001)),
            tool_result("c2", ""),
        ];
        assert_eq!(
            serialize_conversation(&messages),
            format!(
                "[User]: Hi\n\n[Assistant]: Reading\n\n[Assistant tool calls]: read(path=\"a.txt\", limit=2); ls()\n\n[Tool result]: {}\n\n[... 1 more characters truncated]",
                "é".repeat(2000)
            )
        );
        assert_eq!(
            transcript_prompt(&[user("Hi")], Some("files")),
            format!(
                "<conversation>\n[User]: Hi\n</conversation>\n\n{SUMMARIZATION_PROMPT}\n\nAdditional focus: files"
            )
        );
    }

    #[test]
    fn summaries_need_a_clean_stop_with_text() {
        let text = assistant(
            json!([{ "type": "text", "text": "  A\n" }, { "type": "text", "text": "B " }]),
            "stop",
        );
        assert_eq!(summary_text(&text).as_deref(), Some("A\n\nB"));
        let empty = assistant(json!([{ "type": "text", "text": "  " }]), "stop");
        assert_eq!(summary_text(&empty), None);
        assert_eq!(summary_failure(&empty), "Summarization produced no text");
        let length = assistant(json!([{ "type": "text", "text": "A" }]), "length");
        assert_eq!(summary_text(&length), None);
        assert_eq!(
            summary_failure(&length),
            "Summarization hit the token limit; the summary is incomplete"
        );
        let call = assistant(
            json!([{ "type": "toolCall", "id": "c", "name": "x", "arguments": {} }]),
            "stop",
        );
        assert_eq!(summary_text(&call), None);
        assert_eq!(
            summary_failure(&call),
            "Summarization attempted to call a tool"
        );
        let mut error = assistant(json!([]), "error");
        assert_eq!(summary_failure(&error), "Summarization failed: error");
        error.error_message = Some("overloaded".into());
        assert_eq!(summary_failure(&error), "Summarization failed: overloaded");
    }

    #[test]
    fn summaries_and_checkpoints_have_typescripts_key_order() {
        // The compaction-threshold scenario's summary entry and summarize checkpoint.
        let text = format!("{SUMMARY_PREFIX}S{SUMMARY_SUFFIX}");
        let data = CompactionData {
            reason: CompactionReason::Threshold,
            duration_ms: Some(12.0),
        };
        let draft = summary_entry(EntryId(10), text, data, 1767225600000.0);
        let record = draft.into_record(EntryId(16), ConversationId(1), Some(TaskId(14)));
        assert_eq!(
            pi_durable_rs_js::to_string(&record).unwrap(),
            r#"{"kind":"pi.compaction","model":[{"role":"user","content":[{"type":"text","text":"The conversation history before this point was compacted into the following summary:\n\n<summary>\nS\n</summary>"}],"timestamp":1767225600000}],"data":{"reason":"threshold","durationMs":12},"id":16,"conversationId":1,"head":10,"byTaskId":14}"#
        );
        let checkpoint = CompactionCheckpoint::Summarize(SummaryRequest {
            attempt: 1.0,
            model: ModelRef::new("faux", "faux-1"),
            thinking_level: ModelThinkingLevel::Off,
            stream_options: ConversationStreamOptions::default(),
            tail: EntryId(11),
            first_kept: EntryId(10),
            started_at: Some(1767225600000.0),
        });
        assert_eq!(
            pi_durable_rs_js::to_string(&checkpoint).unwrap(),
            r#"{"phase":"summarize","attempt":1,"model":{"provider":"faux","modelId":"faux-1"},"thinkingLevel":"off","streamOptions":{},"tail":11,"firstKept":10,"startedAt":1767225600000}"#
        );
        assert_eq!(
            pi_durable_rs_js::to_string(&CompactionCheckpoint::Select).unwrap(),
            r#"{"phase":"select"}"#
        );
    }

    #[test]
    fn retry_checkpoints_keep_typescripts_key_order() {
        let stored = r#"{"phase":"retry","attempt":2,"model":{"provider":"p","modelId":"m"},"thinkingLevel":"off","streamOptions":{},"tail":7,"firstKept":3,"until":1700000000000}"#;
        let checkpoint: CompactionCheckpoint = serde_json::from_str(stored).unwrap();
        assert!(matches!(checkpoint, CompactionCheckpoint::Retry { until, .. } if until == 1.7e12));
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&checkpoint).unwrap()),
            stored
        );
    }

    /// Reads a checkpoint of an older version, whose request has a `maxTokens`, as `written`, the one without it.
    #[track_caller]
    fn reads_without_max_tokens(written: &str) {
        let stored = written.replace(r#""tail""#, r#""maxTokens":13107,"tail""#);
        assert_ne!(stored, written);
        let checkpoint: CompactionCheckpoint = serde_json::from_str(&stored).unwrap();
        assert_eq!(pi_durable_rs_js::to_string(&checkpoint).unwrap(), written);
    }

    #[test]
    fn a_summarize_checkpoint_stored_with_max_tokens_loads() {
        reads_without_max_tokens(
            r#"{"phase":"summarize","attempt":1,"model":{"provider":"p","modelId":"m"},"thinkingLevel":"off","streamOptions":{},"tail":7,"firstKept":3,"startedAt":1700000000000}"#,
        );
    }

    #[test]
    fn a_retry_checkpoint_stored_with_max_tokens_loads() {
        reads_without_max_tokens(
            r#"{"phase":"retry","attempt":2,"model":{"provider":"p","modelId":"m"},"thinkingLevel":"off","streamOptions":{},"tail":7,"firstKept":3,"until":1700000000000}"#,
        );
    }
}
