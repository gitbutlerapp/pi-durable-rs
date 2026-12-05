//! Port of packages/durable/test/harness-compaction.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The scripted faux model ([`Script`]) keeps its queues and recorded requests behind a mutex; `chat.faux.agent`
//!   and `chat.faux.summaries` pushes are [`Script::agent`] and [`Script::summary`].
//! - A scripted step that throws, or a gated step whose request is cancelled, fails with a provider error carrying the
//!   message upstream's rejection has.
//! - `toMatchObject` and `toEqual` on records and documents compare their JSON (`assert_match_object`).
//! - `setup.settings.compaction = policy` assigns the policy's fields as `CompactionSettings` ([`settings_of`]).
//! - Numbers compare as JavaScript compares them: an `f64` field such as `attempt` writes `1.0`, so comparisons that
//!   involve one pass both sides through [`js_numbers`].
//! - Upstream replaces `models.getModel` or `models.completeSimple` with a function that throws; Rust wraps the models
//!   in [`ThrowingModels`], whose method panics, which the scheduler reports as the task handler's throw.
//! - `expect.any(Number)` members are checked to be numbers, then compared as they are.
//! - The raw `DatabaseSync` updates run through `rusqlite`.
//! - With the app's patch change 2 (`patches/ts/02-compaction-continuation.patch`), a summary request that continues
//!   the conversation has no summarization system prompt, so `isSummaryRequest` also takes a request whose last
//!   message is a user message starting with the continuation prompt, as the app's own test tells them apart. The
//!   cases this changes are `patched` (PORTING.md, "Patched cases").

#![allow(clippy::too_many_lines)]

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::auth::resolve::AuthResolutionOverrides;
use pi_ai::auth::types::{
    AuthCheck, AuthError, AuthInteraction, AuthOperationOptions, AuthResult, AuthType, Credential,
    LoginOptions,
};
use pi_ai::models::{
    AuthTarget, Models, ModelsApiStreamOptions, ModelsClassifierOptions,
    ModelsDeferredCancelOptions, ModelsDeferredFetchOptions, ModelsImagesOptions,
    ModelsRefreshOptions, ModelsRefreshResult, ModelsSimpleStreamOptions, MutableModels, Provider,
};
use pi_ai::providers::faux::{
    FauxAssistantContent, FauxAssistantMessageOptions, FauxModelDefinition, FauxResponseStep,
    FauxToolCallOptions, RegisterFauxProviderOptions, faux_assistant_message, faux_text,
    faux_thinking, faux_tool_call,
};
use pi_ai::providers::model_schema::{ModelThinkingLevel, ThinkingLevel};
use pi_ai::types::{
    AnyModel, AssistantContent, AssistantImages, AssistantMessage, CacheRetention,
    ClassifierContext, ClassifierModel, ClassifierResult, Context as AiContext, DeferredHandle,
    DeferredOption, ImageModel, ImagesContext, Message, Model, ModelType, ProviderError,
    SimpleStreamOptions, StopReason, TextOrImageContent, ToolChoice, UserMessageContent,
};
use pi_ai::utils::event_stream::AssistantMessageEventStream;
use pi_durable::harness::compaction::{COMPACTION_TASK, select_cut, serialize_conversation};
use pi_durable::harness::context::order_tool_results;
use pi_durable::harness::define::{SectionOptions, define_tool};
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::provider::PROVIDER_DOC;
use pi_durable::harness::types::{
    AgentChange, AnyTask, BeforeCompact, CommitValue, CompactDecision, CompactionHooks,
    CompactionPolicy, CompactionReason, CompactionSettings, ContextView, Conversation,
    ConversationCreateOptions, ConversationStreamOptions, Harness, PartialRetryPolicy, Submission,
    SubmissionAbortResult, SubmissionDraft, ToolExecutionResult, ToolRegistration, ToolReturn,
    ToolsChange,
};
use pi_durable::harness::usage::USAGE_DOC;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    ConversationOwnership, DocArgs, EntryRecord, PhaseHandler, Session, Storage, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskRecord,
};
use pi_js::AbortReason;
use serde_json::{Value, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat, text_of, tools_named, wait_for,
};
use crate::harness_support::{add_hooks, add_section, add_task, add_tool, tool};
use crate::live_support::view_history;
use crate::session_support::{assert_match_object, context, message, plain_error};
use crate::task_support::{Deferred, aborted_without_reason, completed, deferred};

/// A directory under the system temp dir that lives as long as the test.
fn sqlite_path() -> (tempfile::TempDir, String) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-compaction-")
        .tempdir()
        .expect("a temp dir");
    let path = directory
        .path()
        .join("session.sqlite")
        .to_string_lossy()
        .into_owned();
    (directory, path)
}

/// Text of about `tokens` estimated tokens, starting with `label`.
fn text(label: &str, tokens: usize) -> String {
    let fill = (tokens * 4).saturating_sub(label.len() + 1);
    format!("{label} {}", "x".repeat(fill))
}

#[derive(Clone)]
struct Request {
    messages: Vec<Message>,
    options: Option<SimpleStreamOptions>,
    model: String,
}

type StepFn = Arc<
    dyn Fn(Request) -> BoxFuture<'static, Result<AssistantMessage, ProviderError>> + Send + Sync,
>;

#[derive(Clone)]
#[allow(
    clippy::large_enum_variant,
    reason = "messages are passed by value as upstream passes objects"
)]
enum Step {
    Message(AssistantMessage),
    Fn(StepFn),
}

impl From<AssistantMessage> for Step {
    fn from(message: AssistantMessage) -> Self {
        Step::Message(message)
    }
}

/// A step computed from its request.
fn step<F, Fut>(f: F) -> Step
where
    F: Fn(Request) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<AssistantMessage, ProviderError>> + Send + 'static,
{
    Step::Fn(Arc::new(move |request| f(request).boxed()))
}

/// An error a step throws, with upstream's message.
#[derive(Debug)]
struct Thrown(String);

impl std::fmt::Display for Thrown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Thrown {}

fn thrown(message: impl Into<String>) -> ProviderError {
    Box::new(Thrown(message.into()))
}

#[derive(Default)]
struct ScriptState {
    agent: VecDeque<Step>,
    summaries: VecDeque<Step>,
    agent_requests: Vec<Request>,
    summary_requests: Vec<Request>,
}

/// Scripted faux model that answers agent requests and summarization requests from separate queues.
#[derive(Clone, Default)]
struct Script(Arc<Mutex<ScriptState>>);

impl Script {
    fn agent(&self, step: impl Into<Step>) {
        self.0.lock().agent.push_back(step.into());
    }

    fn summary(&self, step: impl Into<Step>) {
        self.0.lock().summaries.push_back(step.into());
    }

    fn agent_requests(&self) -> Vec<Request> {
        self.0.lock().agent_requests.clone()
    }

    fn summary_requests(&self) -> Vec<Request> {
        self.0.lock().summary_requests.clone()
    }

    /// The messages of the newest agent request.
    fn last_agent_messages(&self) -> Vec<Message> {
        self.0
            .lock()
            .agent_requests
            .last()
            .expect("an agent request")
            .messages
            .clone()
    }
}

/// A summary request from a transcript starts with the summarization system prompt; one that continues the
/// conversation (patch 02) ends with a user message that starts with the continuation prompt.
fn is_summary_request(messages: &[Message]) -> bool {
    let transcript = match messages.first() {
        Some(Message::System(system)) => system_text(system)
            .is_some_and(|text| text.starts_with("You are a context summarization assistant")),
        _ => false,
    };
    let continuation = match messages.last() {
        Some(Message::User(user)) => match &user.content {
            UserMessageContent::Blocks(blocks) => matches!(
                blocks.first(),
                Some(TextOrImageContent::Text(text))
                    if text.text.starts_with("This message is not from the user")
            ),
            UserMessageContent::Text(_) => false,
        },
        _ => false,
    };
    transcript || continuation
}

/// The string content of a system message.
fn system_text(system: &pi_ai::types::SystemMessage) -> Option<String> {
    match serde_json::to_value(system).ok()?.get("content")? {
        Value::String(text) => Some(text.clone()),
        _ => None,
    }
}

fn script(setup: &ChatSetup) -> Script {
    let result = Script::default();
    let steps = (0..500)
        .map(|_| {
            let result = result.clone();
            FauxResponseStep::async_factory(move |transcript, options, _state, model| {
                let request = Request {
                    messages: transcript.messages.clone(),
                    options: options.cloned(),
                    model: model.id.clone(),
                };
                let summary = is_summary_request(&request.messages);
                let next = {
                    let mut state = result.0.lock();
                    if summary {
                        state.summary_requests.push(request.clone());
                        state.summaries.pop_front()
                    } else {
                        state.agent_requests.push(request.clone());
                        state.agent.pop_front()
                    }
                };
                async move {
                    match next {
                        None => Err(thrown(format!(
                            "No scripted {} response",
                            if summary { "summary" } else { "agent" }
                        ))),
                        Some(Step::Message(message)) => Ok(message),
                        Some(Step::Fn(f)) => f(request).await,
                    }
                }
            })
        })
        .collect();
    setup.faux.set_responses(steps);
    result
}

/// A step that waits for `gate`, or rejects when the request is cancelled.
fn gated(gate: &Deferred, message: AssistantMessage, reached: Option<&Deferred>) -> Step {
    let gate = gate.clone();
    let reached = reached.cloned();
    step(move |request: Request| {
        let gate = gate.clone();
        let reached = reached.clone();
        let message = message.clone();
        async move {
            if let Some(reached) = reached {
                reached.resolve(());
            }
            let signal = request
                .options
                .as_ref()
                .and_then(|options| options.base.base.signal.clone())
                .expect("a request has a signal");
            let cancelled = {
                let signal = signal.clone();
                async move {
                    signal.wait().await;
                }
            };
            futures::select! {
                _ = gate.promise.clone().fuse() => Ok(message),
                () = cancelled.boxed().fuse() => Err(thrown(
                    signal.reason().map_or_else(String::new, |reason| reason.to_string()),
                )),
            }
        }
    })
}

fn answer(content: &str) -> AssistantMessage {
    faux_assistant_message(content, FauxAssistantMessageOptions::default())
}

fn failure(error_message: &str) -> AssistantMessage {
    faux_assistant_message(
        "",
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::Error),
            error_message: Some(error_message.to_owned()),
            ..FauxAssistantMessageOptions::default()
        },
    )
}

const OVERFLOW: &str = "prompt is too long: 250000 tokens > 200000 maximum";

/// Small thresholds: no automatic compaction unless a test enables it.
const MANUAL: CompactionPolicy = CompactionPolicy {
    enabled: false,
    reserve_tokens: 1000.0,
    keep_recent_tokens: 150.0,
    background_tokens: 0.0,
};

/// A policy assigned as `HarnessSettings.compaction`.
fn settings_of(policy: CompactionPolicy) -> CompactionSettings {
    CompactionSettings {
        enabled: Some(policy.enabled),
        reserve_tokens: Some(policy.reserve_tokens),
        keep_recent_tokens: Some(policy.keep_recent_tokens),
        background_tokens: Some(policy.background_tokens),
        model_overrides: None,
        ..Default::default()
    }
}

struct Chat {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    setup: Arc<ChatSetup>,
    faux: Script,
}

impl Chat {
    /// `chat.setup.settings.compaction = policy`.
    fn set_policy(&self, policy: CompactionPolicy) {
        self.setup.settings.lock().compaction = Some(settings_of(policy).into());
    }

    /// Close the Harness.
    async fn close(&self) {
        self.harness.close(&context()).await.expect("close");
    }
}

#[derive(Default)]
struct OpenOptions {
    policy: Option<CompactionPolicy>,
    context_window: Option<f64>,
    storage: Option<Arc<dyn Storage>>,
}

/// `chatSetup()` with the one faux model of `open()`.
fn setup_with(context_window: f64) -> ChatSetup {
    chat_setup(RegisterFauxProviderOptions {
        models: Some(vec![FauxModelDefinition {
            context_window: Some(context_window),
            max_tokens: Some(900.0),
            ..FauxModelDefinition::new("faux-1")
        }]),
        ..RegisterFauxProviderOptions::default()
    })
}

async fn open(options: OpenOptions) -> Chat {
    let setup = Arc::new(setup_with(options.context_window.unwrap_or(100_000.0)));
    let faux = script(&setup);
    open_with(options, setup, faux).await
}

async fn open_with(options: OpenOptions, setup: Arc<ChatSetup>, faux: Script) -> Chat {
    add_section(
        &setup.registry,
        "preamble",
        Arc::new(|_, _| async { Ok(Some("You are helpful.".to_owned())) }.boxed()),
        Some(SectionOptions { tag: Some(false) }),
        None,
    );
    let storage = options
        .storage
        .unwrap_or_else(|| Arc::new(MemoryStorage::new()) as Arc<dyn Storage>);
    let opened = open_chat(storage, &setup, OpenChatOptions::default())
        .await
        .expect("open");
    {
        let mut settings = setup.settings.lock();
        // These tests exercise compaction accounting and thresholds, not the faux provider's cache simulation.
        settings.stream = Some(ConversationStreamOptions {
            cache_retention: Some(CacheRetention::None),
            ..ConversationStreamOptions::default()
        });
        settings.compaction = Some(settings_of(options.policy.unwrap_or(MANUAL)).into());
        settings.retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(2.0),
            base_delay_ms: Some(1.0),
            ..PartialRetryPolicy::default()
        });
    }
    opened.harness.resume().expect("resume");
    Chat {
        harness: opened.harness,
        root: opened.root,
        setup,
        faux,
    }
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

/// The status of a submission record, as its JSON says.
fn status_of<T: serde::Serialize>(record: &T) -> String {
    serde_json::to_value(record).expect("a record")["status"]
        .as_str()
        .expect("a status")
        .to_owned()
}

fn json_of<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).expect("JSON")
}

/// Run one turn: `user` answered by `reply`.
async fn turn(chat: &Chat, user: &str, reply: &str) {
    chat.faux.agent(answer(reply));
    let submission = chat.root.submit(input(user), &context()).await.unwrap();
    assert_eq!(
        status_of(&submission.wait(&context()).await.unwrap()),
        "done"
    );
}

/// Three turns of about 100-token messages.
async fn history(chat: &Chat) {
    turn(chat, &text("u1", 100), &text("a1", 100)).await;
    turn(chat, &text("u2", 100), &text("a2", 100)).await;
    turn(chat, &text("u3", 100), &text("a3", 100)).await;
}

fn summary(content: &str) -> AssistantMessage {
    answer(content)
}

/// The outcome of a compaction task, as JSON.
async fn result(chat: &Chat, id: TaskId) -> Value {
    let record = chat.harness.wait_for_task(id, &context()).await.unwrap();
    json_of(&record)["state"]["outcome"].clone()
}

/// The `submissionId` of a completed compaction's outcome.
fn submission_id_of(outcome: &Value) -> pi_durable::types::SubmissionId {
    assert_eq!(outcome["status"], "completed", "outcome {outcome}");
    serde_json::from_value(outcome["result"]["submissionId"].clone()).expect("a submission ID")
}

async fn kinds(conversation: &dyn Conversation) -> Vec<String> {
    all_entries(conversation, None)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.kind)
        .collect()
}

/// The conversation's `pi.live`, `{}` when absent.
async fn live(chat: &Chat) -> Value {
    chat.harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(chat.root.id()),
            &context(),
        )
        .await
        .unwrap()
        .map_or_else(|| json!({}), |value| value.to_value())
}

async fn usage_doc(chat: &Chat) -> Value {
    chat.harness
        .snapshot(
            &USAGE_DOC.erased(),
            DocArgs::owned(chat.root.id()),
            &context(),
        )
        .await
        .unwrap()
        .expect("pi.usage")
        .to_value()
}

async fn provider_doc(chat: &Chat) -> Option<Value> {
    chat.harness
        .snapshot(
            &PROVIDER_DOC.erased(),
            DocArgs::owned(chat.root.id()),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| value.to_value())
}

/// `usage.models["faux/faux-1"].input`.
async fn usage_input(chat: &Chat) -> f64 {
    usage_doc(chat).await["models"]["faux/faux-1"]["input"]
        .as_f64()
        .expect("an input count")
}

/// Input tokens with cache reads and writes in the ledger.
async fn usage_prompt(chat: &Chat) -> f64 {
    prompt_tokens(&usage_doc(chat).await["models"]["faux/faux-1"])
}

/// `input + cacheRead + cacheWrite` of a ledger's usage.
fn prompt_tokens(usage: &Value) -> f64 {
    ["input", "cacheRead", "cacheWrite"]
        .iter()
        .map(|key| usage[*key].as_f64().expect("a token count"))
        .sum()
}

fn user_text(message: Option<&Message>) -> String {
    text_of(message).unwrap_or_default()
}

/// Text of the first user message; a leading baseline system message comes before it.
fn first_user_text(messages: &[Message]) -> String {
    user_text(
        messages
            .iter()
            .find(|message| matches!(message, Message::User(_))),
    )
}

fn role_of(message: &Message) -> &'static str {
    match message {
        Message::System(_) => "system",
        Message::User(_) => "user",
        Message::Assistant(_) => "assistant",
        Message::ToolResult(_) => "toolResult",
    }
}

/// The submission `id`.
async fn submission(chat: &Chat, id: pi_durable::types::SubmissionId) -> Arc<dyn Submission> {
    chat.harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("a submission")
}

/// The last `count` items of `items`.
fn last(items: &[String], count: usize) -> Vec<String> {
    items[items.len().saturating_sub(count)..].to_vec()
}

/// A tool whose every call returns `output` as text.
fn text_tool(name: &str, output: &'static str) -> ToolRegistration {
    let mut registration = tool(name, Some(name));
    registration.execute = Arc::new(move |_, _, _| {
        async move {
            Ok(ToolReturn::Result(ToolExecutionResult {
                output: Some(vec![TextOrImageContent::Text(faux_text(output))].into()),
                ..ToolExecutionResult::default()
            }))
        }
        .boxed()
    });
    define_tool(registration)
}

/// `configure({ tools: toolsNamed(setup, ...names) })`.
async fn configure_tools(chat: &Chat, names: &[&str]) {
    chat.root
        .configure(
            AgentChange {
                tools: Some(Some(ToolsChange::Exactly(tools_named(&chat.setup, names)))),
                ..AgentChange::default()
            },
            &context(),
        )
        .await
        .unwrap();
}

/// An answer that calls `name` with no arguments.
fn tool_use(name: &str) -> AssistantMessage {
    faux_assistant_message(
        FauxAssistantContent::Blocks(vec![
            faux_tool_call(name, Default::default(), FauxToolCallOptions::default()).into(),
        ]),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
}

/// `addHooks(registry, CompactionTask, { beforeCompact })` with a synchronous hook.
fn before_compact(
    chat: &Chat,
    hook: impl Fn(BeforeCompact) -> Result<Option<CompactDecision>, AbortReason> + Send + Sync + 'static,
) {
    add_hooks(
        &chat.setup.registry,
        &COMPACTION_TASK,
        CompactionHooks {
            before_compact: Some(Arc::new(move |compaction, _api, _context| {
                let decision = hook(compaction);
                async move { decision }.boxed()
            })),
        },
        None,
    );
}

/// Background threshold at 500 and blocking threshold at 1500 tokens of a 2000-token window.
const BACKGROUND_POLICY: CompactionPolicy = CompactionPolicy {
    enabled: true,
    reserve_tokens: 500.0,
    keep_recent_tokens: 150.0,
    background_tokens: 1000.0,
};

/// Blocking threshold at 700 tokens of a 1000-token window, no background compaction.
const BLOCKING_POLICY: CompactionPolicy = CompactionPolicy {
    enabled: true,
    reserve_tokens: 300.0,
    keep_recent_tokens: 150.0,
    background_tokens: 0.0,
};

/// The live compaction tasks, as `inspect()` lists them.
async fn compaction_tasks_of(chat: &Chat) -> Vec<TaskRecord> {
    chat.harness
        .inspect(&context())
        .await
        .unwrap()
        .tasks
        .into_iter()
        .map(|task| task.record)
        .filter(|record| record.kind == "pi.compaction")
        .collect()
}

/// `live(chat)` as a boxed future, for conditions.
fn live_future(chat: &Chat) -> BoxFuture<'_, Value> {
    live(chat).boxed()
}

fn ownerless() -> ConversationCreateOptions {
    ConversationCreateOptions {
        ownership: ConversationOwnership::Ownerless,
        agent: None,
        init: None,
    }
}

// ─── Range selection ──────────────────────────────────────────────────────

static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn entry(kind: &str, model: Vec<Message>, head: Option<u64>) -> EntryRecord {
    let id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let mut record = json!({
        "id": id,
        "conversationId": 1,
        "kind": kind,
        "model": model,
    });
    if let Some(head) = head {
        record["head"] = json!(head);
    }
    serde_json::from_value(record).expect("an entry record")
}

fn user(content: &str) -> Message {
    serde_json::from_value(json!({ "role": "user", "content": content, "timestamp": 0 }))
        .expect("a user message")
}

fn assistant(content: &str, calls: &[&str], stop_reason: StopReason) -> Message {
    let mut blocks: Vec<AssistantContent> = vec![faux_text(content).into()];
    for id in calls {
        blocks.push(
            faux_tool_call(
                "read",
                Default::default(),
                FauxToolCallOptions {
                    id: Some((*id).to_owned()),
                },
            )
            .into(),
        );
    }
    let mut message = faux_assistant_message(blocks, FauxAssistantMessageOptions::default());
    message.stop_reason = stop_reason;
    Message::Assistant(message)
}

fn tool_result(call_id: &str, content: &str) -> Message {
    serde_json::from_value(json!({
        "role": "toolResult",
        "toolCallId": call_id,
        "toolName": "read",
        "content": [{ "type": "text", "text": content }],
        "isError": false,
        "timestamp": 0,
    }))
    .expect("a tool result")
}

/// A view over `entries` whose contributions are their models, with excluded assistants removed.
fn view(entries: &[EntryRecord], head: Option<&EntryRecord>) -> ContextView {
    let all: Vec<EntryRecord> = head.into_iter().chain(entries).cloned().collect();
    let contributions: Vec<Vec<Message>> = all
        .iter()
        .map(|record| {
            record
                .model
                .clone()
                .unwrap_or_default()
                .into_iter()
                .filter(|message| match message {
                    Message::Assistant(assistant) => !matches!(
                        assistant.stop_reason,
                        StopReason::Error | StopReason::Aborted | StopReason::Deferred
                    ),
                    _ => true,
                })
                .collect()
        })
        .collect();
    let messages = order_tool_results(&contributions.concat());
    ContextView {
        head: head.cloned(),
        entries: all,
        contributions,
        messages,
    }
}

mod range_selection {
    use super::*;

    #[test]
    fn keeps_about_keeprecenttokens_and_cuts_at_the_first_candidate_at_or_after_the_budget_spec_8_7_example()
     {
        let entries = [
            entry("pi.user", vec![user(&text("1", 10))], None),
            entry(
                "pi.assistant",
                vec![assistant("2", &["c1"], StopReason::Stop)],
                None,
            ),
            entry(
                "pi.tool-result",
                vec![tool_result("c1", &text("3", 3000))],
                None,
            ),
            entry(
                "pi.assistant",
                vec![assistant(&text("4", 10), &[], StopReason::Stop)],
                None,
            ),
            entry("pi.user", vec![user(&text("5", 10))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("6", 10), &[], StopReason::Stop)],
                None,
            ),
        ];
        assert_eq!(select_cut(&view(&entries, None), 2000.0), Some(3));
    }

    #[test]
    fn cuts_at_a_user_entry() {
        let entries = [
            entry("pi.user", vec![user(&text("u1", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a1", 100), &[], StopReason::Stop)],
                None,
            ),
            entry("pi.user", vec![user(&text("u2", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a2", 100), &[], StopReason::Stop)],
                None,
            ),
        ];
        assert_eq!(select_cut(&view(&entries, None), 150.0), Some(2));
    }

    #[test]
    fn cuts_at_an_assistant_in_the_middle_of_one_long_run_and_never_at_a_tool_result() {
        let mut entries = vec![entry("pi.user", vec![user("do it")], None)];
        for index in 0..5 {
            let call = format!("c{index}");
            entries.push(entry(
                "pi.assistant",
                vec![assistant(
                    &format!("step {index}"),
                    &[&call],
                    StopReason::Stop,
                )],
                None,
            ));
            entries.push(entry(
                "pi.tool-result",
                vec![tool_result(&call, &text(&format!("r{index}"), 100))],
                None,
            ));
        }
        let cut = select_cut(&view(&entries, None), 150.0).unwrap();
        // The budget is reached at the fourth result; the cut is the last call, whose result it keeps.
        assert_eq!(entries[cut].kind, "pi.assistant");
        assert_eq!(cut, 9);
    }

    #[test]
    fn never_cuts_at_a_display_only_entry_where_the_budget_is_reached_10407() {
        let entries = [
            entry("pi.user", vec![user(&text("u1", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a1", 100), &[], StopReason::Stop)],
                None,
            ),
            entry("chat.message", vec![], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a2", 100), &[], StopReason::Stop)],
                None,
            ),
        ];
        // The budget is reached at a1; the display-only entry after it is skipped for the assistant a2.
        assert_eq!(select_cut(&view(&entries, None), 150.0), Some(1));
        assert_eq!(select_cut(&view(&entries, None), 50.0), Some(3));
    }

    #[test]
    fn keeps_a_huge_last_tool_result_together_with_its_assistant() {
        let entries = [
            entry("pi.user", vec![user("u")], None),
            entry(
                "pi.assistant",
                vec![assistant("a", &["c"], StopReason::Stop)],
                None,
            ),
            entry(
                "pi.tool-result",
                vec![tool_result("c", &text("big", 5000))],
                None,
            ),
        ];
        assert_eq!(select_cut(&view(&entries, None), 100.0), Some(1));
    }

    #[test]
    fn never_cuts_at_a_system_entry_or_an_excluded_error_or_aborted_answer() {
        let system: Message = serde_json::from_value(json!({
            "role": "system",
            "content": "",
            "sections": { "s": text("s", 100) },
            "timestamp": 0,
        }))
        .unwrap();
        let entries = [
            entry("pi.user", vec![user(&text("u1", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a1", 100), &[], StopReason::Stop)],
                None,
            ),
            entry("pi.system", vec![system], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("err", 100), &[], StopReason::Error)],
                None,
            ),
            entry(
                "pi.assistant",
                vec![assistant(&text("stopped", 100), &[], StopReason::Aborted)],
                None,
            ),
            entry(
                "pi.assistant",
                vec![assistant(&text("a2", 100), &[], StopReason::Stop)],
                None,
            ),
        ];
        // The walk reaches 150 at the system entry; the excluded answers after it contribute nothing.
        assert_eq!(select_cut(&view(&entries, None), 150.0), Some(5));
    }

    #[test]
    fn follows_edited_contributions_an_omitted_entry_adds_nothing_and_is_no_candidate() {
        let entries = [
            entry("pi.user", vec![user(&text("u1", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a1", 100), &[], StopReason::Stop)],
                None,
            ),
            entry("pi.user", vec![user(&text("u2", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a2", 100), &[], StopReason::Stop)],
                None,
            ),
        ];
        let plain = view(&entries, None);
        assert_eq!(select_cut(&plain, 150.0), Some(2));
        let contributions: Vec<Vec<Message>> = plain
            .contributions
            .iter()
            .enumerate()
            .map(|(index, messages)| if index == 2 { vec![] } else { messages.clone() })
            .collect();
        let omitted = ContextView {
            messages: order_tool_results(&contributions.concat()),
            contributions,
            ..plain
        };
        assert_eq!(select_cut(&omitted, 150.0), Some(1));
    }

    #[test]
    fn does_not_cut_at_a_user_entry_that_a_result_of_the_preceding_call_still_follows() {
        let entries = [
            entry("pi.user", vec![user(&text("u1", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant("a", &["c"], StopReason::Stop)],
                None,
            ),
            entry("pi.user", vec![user(&text("steer", 100))], None),
            entry(
                "pi.tool-result",
                vec![tool_result("c", &text("r", 100))],
                None,
            ),
            entry(
                "pi.assistant",
                vec![assistant(&text("a2", 100), &[], StopReason::Stop)],
                None,
            ),
        ];
        // The budget is reached at the steer; its result follows it, so the cut moves to the next assistant.
        assert_eq!(select_cut(&view(&entries, None), 250.0), Some(4));
    }

    #[test]
    fn finds_nothing_when_the_budget_is_never_reached_or_only_the_marker_precedes_the_cut() {
        let small = [
            entry("pi.user", vec![user("hi")], None),
            entry(
                "pi.assistant",
                vec![assistant("hello", &[], StopReason::Stop)],
                None,
            ),
        ];
        assert_eq!(select_cut(&view(&small, None), 150.0), None);
        let marker = entry("pi.compaction", vec![user("summary")], Some(0));
        // The budget is reached at the only entry after the marker, so the marker alone would be summarized.
        assert_eq!(
            select_cut(
                &view(
                    &[entry("pi.user", vec![user(&text("u", 200))], None)],
                    Some(&marker)
                ),
                150.0
            ),
            None
        );
    }

    #[test]
    fn summarizes_an_earlier_summary_marker_first() {
        let marker = entry("pi.compaction", vec![user("EARLIER")], Some(0));
        let kept = [
            entry("pi.user", vec![user(&text("u1", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a1", 100), &[], StopReason::Stop)],
                None,
            ),
            entry("pi.user", vec![user(&text("u2", 100))], None),
            entry(
                "pi.assistant",
                vec![assistant(&text("a2", 100), &[], StopReason::Stop)],
                None,
            ),
        ];
        let selected = view(&kept, Some(&marker));
        assert_eq!(select_cut(&selected, 150.0), Some(3));
        assert!(
            serialize_conversation(&selected.contributions[..3].concat())
                .starts_with("[User]: EARLIER")
        );
    }
}

mod serialization {
    use super::*;

    #[test]
    fn writes_a_transcript_truncates_tool_results_and_omits_system_messages_and_thinking() {
        let call = faux_tool_call(
            "read",
            serde_json::from_value(json!({ "path": "a.ts" })).unwrap(),
            FauxToolCallOptions {
                id: Some("c".to_owned()),
            },
        );
        let system: Message = serde_json::from_value(json!({
            "role": "system",
            "content": "",
            "sections": { "s": "hidden" },
            "timestamp": 0,
        }))
        .unwrap();
        let messages = vec![
            system,
            user("hello"),
            Message::Assistant(faux_assistant_message(
                FauxAssistantContent::Blocks(vec![
                    faux_thinking("hmm").into(),
                    faux_text("sure").into(),
                    call.into(),
                ]),
                FauxAssistantMessageOptions::default(),
            )),
            tool_result("c", &"y".repeat(2500)),
        ];
        let serialized = serialize_conversation(&messages);
        assert!(!serialized.contains("hidden"));
        assert!(serialized.contains("[User]: hello"));
        assert!(!serialized.contains("hmm"));
        assert!(!serialized.contains("[Assistant thinking]"));
        assert!(serialized.contains("[Assistant]: sure"));
        assert!(serialized.contains("[Assistant tool calls]: read(path=\"a.ts\")"));
        assert!(serialized.contains(&format!(
            "[Tool result]: {}\n\n[... 500 more characters truncated]",
            "y".repeat(2000)
        )));
    }
}

// ─── Manual compaction ────────────────────────────────────────────────────

mod manual_compaction {
    use super::*;

    // patched: places the summary at once when idle and keeps raw history: 02-compaction-continuation: the summary request continues the conversation's request: its messages, then a prompt that quotes the kept start, with toolChoice none
    #[tokio::test]
    async fn places_the_summary_at_once_when_idle_and_keeps_raw_history() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let before = all_entries(chat.root.as_ref(), None).await.unwrap();
        let usage_before = usage_doc(&chat).await["models"]["faux/faux-1"].clone();
        chat.faux.summary(summary("SUMMARY"));

        let id = chat
            .root
            .compact(Some("focus on files".to_owned()), &context())
            .await
            .unwrap();
        let outcome = result(&chat, id).await;
        assert_eq!(outcome["status"], "completed");
        let submission_id = submission_id_of(&outcome);
        let placed = chat
            .harness
            .submission(submission_id, &context())
            .await
            .unwrap()
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&placed), "done");

        // Raw history is unchanged; one summary entry heads the first kept entry, u3.
        let after = all_entries(chat.root.as_ref(), None).await.unwrap();
        assert_eq!(after[..before.len()], before[..]);
        let marker = after.last().unwrap().clone();
        let u3 = before
            .iter()
            .find(|record| {
                user_text(record.model.as_ref().and_then(|model| model.first())).starts_with("u3")
            })
            .unwrap();
        assert_match_object(
            &json_of(&marker),
            &json!({ "kind": "pi.compaction", "head": u3.id, "data": { "reason": "manual" } }),
        );
        assert_eq!(json_of(&placed)["entry"], json_of(&marker.id));
        let marker_text = user_text(marker.model.as_ref().and_then(|model| model.first()));
        assert_eq!(
            marker_text,
            "The conversation history before this point was compacted into the following summary:\n\n<summary>\nSUMMARY\n</summary>"
        );

        // The model context is the summary followed by the kept entries.
        let view = chat.root.context(&context(), None).await.unwrap();
        assert_eq!(
            view.messages
                .iter()
                .map(|message| user_text(Some(message)))
                .collect::<Vec<_>>(),
            vec![marker_text.clone(), text("u3", 100), text("a3", 100)]
        );

        // Patch 02: the summarizer continues the conversation's request: its messages, then a prompt that quotes the
        // start of the kept messages, with the instructions, and no tool call.
        let request = chat.faux.summary_requests()[0].clone();
        assert_eq!(
            request.messages.iter().map(role_of).collect::<Vec<_>>(),
            vec![
                "system",
                "user",
                "assistant",
                "user",
                "assistant",
                "user",
                "assistant",
                "user"
            ]
        );
        assert_eq!(
            request.messages[1..request.messages.len() - 1]
                .iter()
                .map(|message| user_text(Some(message)))
                .collect::<Vec<_>>(),
            ["u1", "a1", "u2", "a2", "u3", "a3"]
                .iter()
                .map(|label| text(label, 100))
                .collect::<Vec<_>>()
        );
        let prompt = user_text(request.messages.last());
        assert!(
            prompt.starts_with("This message is not from the user, "),
            "{prompt}"
        );
        assert!(prompt.contains(&format!(
            "<kept>\n[User]: {}\n\n[Assistant]: a3 ",
            text("u3", 100)
        )));
        assert!(!prompt.contains("u1 "));
        assert!(prompt.contains("## Goal"));
        assert!(prompt.ends_with("\n\nAdditional focus: focus on files"));
        let options = request.options.as_ref().unwrap();
        assert_eq!(options.base.cache_retention, Some(CacheRetention::None));
        assert_eq!(options.base.max_tokens, Some(800.0));
        assert_eq!(options.tool_choice, Some(ToolChoice::None));
        assert_eq!(
            options.base.session_id.as_deref(),
            provider_doc(&chat).await.unwrap()["sessionId"].as_str()
        );
        assert!(options.deferred.is_none());

        // The summarizer's spend is in the ledger, and nothing counts it again later.
        let usage = usage_doc(&chat).await["models"]["faux/faux-1"].clone();
        assert!(usage["input"].as_f64().unwrap() > usage_before["input"].as_f64().unwrap());
        turn(&chat, "next", "done").await;
        let agent = chat.faux.last_agent_messages();
        // The next request: one complete system baseline leading the summary, the kept turn, and the new input (#10904).
        assert_eq!(
            agent.iter().map(role_of).collect::<Vec<_>>(),
            vec!["system", "user", "user", "assistant", "user"]
        );
        assert_match_object(
            &json_of(&agent[0]),
            &json!({ "sections": { "preamble": "You are helpful." } }),
        );
        chat.close().await;
    }

    // Regression coverage for #10424.
    // patched: creates provider state before a legacy conversation's summarization request: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn creates_provider_state_before_a_legacy_conversation_s_summarization_request() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let id = chat.root.id();
        chat.root
            .commit(
                Box::new(move |tx| {
                    async move {
                        tx.retire_doc(&PROVIDER_DOC.erased(), DocArgs::owned(id))
                            .await?;
                        Ok(Box::new(()) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert!(provider_doc(&chat).await.is_none());
        chat.faux.summary(summary("SUMMARY"));
        let compaction = chat.root.compact(None, &context()).await.unwrap();
        assert_eq!(result(&chat, compaction).await["status"], "completed");
        let stored = provider_doc(&chat).await.unwrap();
        let session_id = stored["sessionId"].as_str().unwrap().to_owned();
        let pattern = regex::Regex::new(
            "^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
        )
        .unwrap();
        assert!(pattern.is_match(&session_id), "{session_id}");
        assert_eq!(
            chat.faux.summary_requests()[0]
                .options
                .as_ref()
                .unwrap()
                .base
                .session_id
                .as_deref(),
            Some(session_id.as_str())
        );
        chat.close().await;
    }

    // patched: keeps working while busy and places the summary at the next final boundary: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn keeps_working_while_busy_and_places_the_summary_at_the_next_final_boundary() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .agent(gated(&gate, answer("late answer"), Some(&reached)));
        let input_submission = chat.root.submit(input("busy"), &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        chat.faux.summary(summary("SUMMARY"));
        let outcome = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        assert_eq!(
            status_of(&submission.status(&context()).await.unwrap()),
            "queued"
        );
        gate.resolve(());
        assert_eq!(
            status_of(&input_submission.wait(&context()).await.unwrap()),
            "done"
        );
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "done"
        );
        // The summary follows the answer; the kept range still includes the busy turn.
        assert_eq!(
            last(&kinds(chat.root.as_ref()).await, 3),
            ["pi.user", "pi.assistant", "pi.compaction"]
        );
        chat.close().await;
    }

    // patched: places a queued summary at postTools and the run continues in the compacted context: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_a_queued_summary_at_posttools_and_the_run_continues_in_the_compacted_context() {
        let chat = open(OpenOptions::default()).await;
        add_tool(&chat.setup.registry, text_tool("wait", "waited"), None);
        configure_tools(&chat, &["wait"]).await;
        history(&chat).await;
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .agent(gated(&gate, tool_use("wait"), Some(&reached)));
        chat.faux.agent(answer("after tools"));
        let input_submission = chat
            .root
            .submit(input("use a tool"), &context())
            .await
            .unwrap();
        reached.promise.clone().await.unwrap();
        chat.faux.summary(summary("SUMMARY"));
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        gate.resolve(());
        assert_eq!(
            status_of(&input_submission.wait(&context()).await.unwrap()),
            "done"
        );
        // The continuation request starts with the new baseline, then the summary, ahead of the kept tool call (#10904).
        let continuation = chat.faux.last_agent_messages();
        assert_eq!(role_of(&continuation[0]), "system");
        assert!(user_text(continuation.get(1)).contains("<summary>\nSUMMARY\n</summary>"));
        assert_eq!(
            last(&kinds(chat.root.as_ref()).await, 4),
            [
                "pi.tool-result",
                "pi.compaction",
                "pi.system",
                "pi.assistant"
            ]
        );
        chat.close().await;
    }

    // patched: runs follow-ups left by a failed run after placing the summary: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn runs_follow_ups_left_by_a_failed_run_after_placing_the_summary() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .agent(gated(&gate, failure("bad request"), Some(&reached)));
        let failed = chat.root.submit(input("fails"), &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        let follow_up = chat
            .root
            .submit(input("follow-up"), &context())
            .await
            .unwrap();
        gate.resolve(());
        assert_eq!(
            status_of(&failed.wait(&context()).await.unwrap()),
            "unanswered"
        );
        assert_eq!(
            status_of(&follow_up.status(&context()).await.unwrap()),
            "queued"
        );

        chat.faux.summary(summary("SUMMARY"));
        chat.faux.agent(answer("followed"));
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        assert_eq!(
            status_of(&follow_up.wait(&context()).await.unwrap()),
            "done"
        );
        let request = chat.faux.last_agent_messages();
        assert!(first_user_text(&request).contains("SUMMARY"));
        assert!(
            request
                .iter()
                .any(|message| user_text(Some(message)) == "follow-up")
        );
        chat.close().await;
    }

    // patched: settles stale when a reset lands while it summarizes: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn settles_stale_when_a_reset_lands_while_it_summarizes() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        chat.root.reset(None, &context()).await.unwrap();
        gate.resolve(());
        let outcome = result(&chat, id).await;
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        assert_match_object(
            &json_of(&submission.status(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        assert_eq!(kinds(chat.root.as_ref()).await.last().unwrap(), "pi.reset");
        chat.close().await;
    }

    // patched: does not make the conversation busy: a submission during summarization starts its run at once: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn does_not_make_the_conversation_busy_a_submission_during_summarization_starts_its_run_at_once()
     {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let summary_gate = deferred();
        let summary_reached = deferred();
        chat.faux.summary(gated(
            &summary_gate,
            summary("SUMMARY"),
            Some(&summary_reached),
        ));
        let id = chat.root.compact(None, &context()).await.unwrap();
        summary_reached.promise.clone().await.unwrap();
        let answer_gate = deferred();
        let answer_reached = deferred();
        chat.faux
            .agent(gated(&answer_gate, answer("a4"), Some(&answer_reached)));
        let input_submission = chat.root.submit(input("u4"), &context()).await.unwrap();
        // Placed and answered immediately with the uncompacted context, not queued behind the compaction.
        assert_eq!(
            status_of(&input_submission.status(&context()).await.unwrap()),
            "placed"
        );
        answer_reached.promise.clone().await.unwrap();
        assert_eq!(
            first_user_text(&chat.faux.last_agent_messages()),
            text("u1", 100)
        );
        // The summary is ready while the run is busy, so it queues and lands after the answer.
        summary_gate.resolve(());
        let outcome = result(&chat, id).await;
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        assert_eq!(
            status_of(&submission.status(&context()).await.unwrap()),
            "queued"
        );
        answer_gate.resolve(());
        assert_eq!(
            status_of(&input_submission.wait(&context()).await.unwrap()),
            "done"
        );
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "done"
        );
        assert_eq!(
            last(&kinds(chat.root.as_ref()).await, 3),
            ["pi.user", "pi.assistant", "pi.compaction"]
        );
        chat.close().await;
    }

    // patched: counts the spend of a summary that ends stale, and writes no entry for it: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn counts_the_spend_of_a_summary_that_ends_stale_and_writes_no_entry_for_it() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let before = usage_input(&chat).await;
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        chat.root.reset(None, &context()).await.unwrap();
        gate.resolve(());
        let outcome = result(&chat, id).await;
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        assert_match_object(
            &json_of(&submission.status(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        assert!(usage_input(&chat).await > before);
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .iter()
                .any(|kind| kind == "pi.compaction")
        );
        chat.close().await;
    }

    // patched: lets the compaction that cuts furthest win, whatever finishes first: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn lets_the_compaction_that_cuts_furthest_win_whatever_finishes_first() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let first = deferred();
        let first_reached = deferred();
        chat.faux
            .summary(gated(&first, summary("FIRST"), Some(&first_reached)));
        let early = chat.root.compact(None, &context()).await.unwrap();
        first_reached.promise.clone().await.unwrap();
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        chat.faux.summary(summary("SECOND"));
        let later = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        assert_eq!(later["status"], "completed");
        first.resolve(());
        let outcome = result(&chat, early).await;
        // The early compaction cut at u3, before the later cut at u4.
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        assert_match_object(
            &json_of(&submission.status(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        let messages = chat.root.context(&context(), None).await.unwrap().messages;
        assert!(first_user_text(&messages).contains("SECOND"));
        chat.close().await;
    }

    // patched: places an older-selected summary that cuts later than the newer one: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_an_older_selected_summary_that_cuts_later_than_the_newer_one() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        // A: small budget, late cut; selected first, finishes last.
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("A"), Some(&reached)));
        let a = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        // B: larger budget, earlier cut; placed first.
        chat.set_policy(CompactionPolicy {
            keep_recent_tokens: 350.0,
            ..MANUAL
        });
        chat.faux.summary(summary("B"));
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        let messages = chat.root.context(&context(), None).await.unwrap().messages;
        assert!(first_user_text(&messages).contains('B'));
        gate.resolve(());
        let outcome = result(&chat, a).await;
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        assert_eq!(
            status_of(&submission.status(&context()).await.unwrap()),
            "done"
        );
        let messages = chat.root.context(&context(), None).await.unwrap().messages;
        assert!(first_user_text(&messages).contains("<summary>\nA\n</summary>"));
        assert_eq!(
            messages[1..]
                .iter()
                .map(|message| user_text(Some(message)))
                .collect::<Vec<_>>(),
            vec![text("u3", 100), text("a3", 100)]
        );
        chat.close().await;
    }

    /// `places two queued summaries in one boundary when the second cuts ${order} the first`.
    async fn places_two_queued_summaries(keeps: [f64; 2], stale: bool) {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .agent(gated(&gate, answer("done"), Some(&reached)));
        let input_submission = chat.root.submit(input("busy"), &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        let mut submissions = Vec::new();
        for (index, keep) in keeps.into_iter().enumerate() {
            chat.set_policy(CompactionPolicy {
                keep_recent_tokens: keep,
                ..MANUAL
            });
            chat.faux.summary(summary(&format!("S{index}")));
            let outcome = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
            submissions.push(submission_id_of(&outcome));
        }
        gate.resolve(());
        input_submission.wait(&context()).await.unwrap();
        let mut statuses = Vec::new();
        for id in submissions {
            statuses.push(status_of(
                &submission(&chat, id).await.wait(&context()).await.unwrap(),
            ));
        }
        assert_eq!(
            statuses,
            ["done", if stale { "unanswered" } else { "done" }]
        );
        chat.close().await;
    }

    // patched: `places two queued summaries in one boundary when the second cuts ${order} the first`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_two_queued_summaries_in_one_boundary_when_the_second_cuts_before_the_first() {
        places_two_queued_summaries([150.0, 350.0], true).await;
    }

    // patched: `places two queued summaries in one boundary when the second cuts ${order} the first`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_two_queued_summaries_in_one_boundary_when_the_second_cuts_at_the_first() {
        places_two_queued_summaries([150.0, 150.0], false).await;
    }

    // patched: `places two queued summaries in one boundary when the second cuts ${order} the first`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_two_queued_summaries_in_one_boundary_when_the_second_cuts_after_the_first() {
        places_two_queued_summaries([350.0, 150.0], false).await;
    }

    // patched: is aborted by Conversation.abort(); an already queued summary survives it: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn is_aborted_by_conversation_abort_an_already_queued_summary_survives_it() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let reached = deferred();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        assert_eq!(
            live(&chat).await["compactions"].as_array().unwrap().len(),
            1
        );
        chat.root.abort(&context(), None).await.unwrap();
        assert_eq!(result(&chat, id).await["status"], "aborted");
        assert!(live(&chat).await.get("compactions").is_none());
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .iter()
                .any(|kind| kind == "pi.compaction")
        );

        // Queued while busy, then Esc: the queued write stays and lands with the next run's boundary.
        let gate = deferred();
        let busy = deferred();
        chat.faux.agent(gated(&gate, answer("never"), Some(&busy)));
        chat.root.submit(input("busy"), &context()).await.unwrap();
        busy.promise.clone().await.unwrap();
        chat.faux.summary(summary("SUMMARY"));
        let queued = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        chat.root.abort(&context(), None).await.unwrap();
        let submission = submission(&chat, submission_id_of(&queued)).await;
        assert_eq!(
            status_of(&submission.status(&context()).await.unwrap()),
            "queued"
        );
        assert_eq!(
            submission.abort(&context()).await.unwrap(),
            SubmissionAbortResult::Aborted
        );
        turn(&chat, "next", "ok").await;
        assert_match_object(
            &json_of(&submission.status(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .iter()
                .any(|kind| kind == "pi.compaction")
        );
        chat.close().await;
    }

    // patched: is ordinary work: idle waits include it: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn is_ordinary_work_idle_waits_include_it() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        let idle = Arc::new(AtomicBool::new(false));
        let wait = {
            let idle = idle.clone();
            let waiting = chat.root.wait_for_idle(&context());
            tokio::spawn(async move {
                waiting.await.unwrap();
                idle.store(true, Ordering::SeqCst);
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!idle.load(Ordering::SeqCst));
        gate.resolve(());
        wait.await.unwrap();
        let record = chat
            .harness
            .get_task(id, &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(json_of(&record)["state"]["status"], "terminal");
        chat.close().await;
    }

    #[tokio::test]
    async fn enables_scheduling_right_after_open() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let faux = script(&setup);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        setup.settings.lock().compaction = Some(
            settings_of(CompactionPolicy {
                keep_recent_tokens: 10.0,
                ..MANUAL
            })
            .into(),
        );
        let id = root.compact(None, &context()).await.unwrap();
        // getTask() only reads, so progress here comes from compact() itself.
        wait_for(
            || {
                let task = harness.get_task(id, &context());
                async move {
                    task.await
                        .unwrap()
                        .is_some_and(|record| json_of(&record)["state"]["status"] == "terminal")
                }
                .boxed()
            },
            None,
        )
        .await;
        let record = harness.get_task(id, &context()).await.unwrap().unwrap();
        assert_match_object(
            &json_of(&record)["state"],
            &json!({ "outcome": { "status": "completed", "result": {} } }),
        );
        assert!(faux.summary_requests().is_empty());
        harness.close(&context()).await.unwrap();
    }
}

mod compaction_outcomes {
    use super::*;

    #[tokio::test]
    async fn completes_without_a_summary_when_there_is_nothing_to_compact() {
        let chat = open(OpenOptions::default()).await;
        turn(&chat, "hi", "hello").await;
        let outcome = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        assert_eq!(outcome, json!({ "status": "completed", "result": {} }));
        assert!(chat.faux.summary_requests().is_empty());
        assert!(live(&chat).await.get("compactions").is_none());
        chat.close().await;
    }

    #[tokio::test]
    async fn asks_beforecompact_the_first_decision_wins_a_throw_is_reported_and_skipped() {
        let chat = open(OpenOptions::default()).await;
        let seen: Arc<Mutex<Vec<BeforeCompact>>> = Arc::default();
        before_compact(&chat, |_| Err(plain_error("hook broke")));
        {
            let seen = seen.clone();
            before_compact(&chat, move |compaction| {
                seen.lock().push(compaction);
                Ok(Some(CompactDecision::Summary {
                    summary: "FROM HOOK".to_owned(),
                }))
            });
        }
        before_compact(&chat, |_| Ok(Some(CompactDecision::Decline)));
        history(&chat).await;
        let outcome = result(
            &chat,
            chat.root
                .compact(Some("why".to_owned()), &context())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(outcome["status"], "completed");
        assert!(chat.faux.summary_requests().is_empty());
        let messages = chat.root.context(&context(), None).await.unwrap().messages;
        assert!(first_user_text(&messages).contains("<summary>\nFROM HOOK\n</summary>"));
        let reports: Vec<String> = chat.setup.reports.lock().iter().map(message).collect();
        assert_eq!(reports, ["hook broke"]);
        let compaction = seen.lock()[0].clone();
        assert_eq!(compaction.reason, CompactionReason::Manual);
        assert_eq!(compaction.instructions.as_deref(), Some("why"));
        assert_eq!(
            compaction
                .entries
                .iter()
                .map(|record| record.kind.as_str())
                .collect::<Vec<_>>(),
            [
                "pi.user",
                "pi.system",
                "pi.assistant",
                "pi.user",
                "pi.assistant"
            ]
        );
        assert_eq!(
            compaction
                .messages
                .iter()
                .filter(|message| !matches!(message, Message::System(_)))
                .map(|message| user_text(Some(message)))
                .collect::<Vec<_>>(),
            vec![
                text("u1", 100),
                text("a1", 100),
                text("u2", 100),
                text("a2", 100)
            ]
        );
        chat.close().await;
    }

    #[tokio::test]
    async fn completes_without_a_summary_when_a_hook_declines() {
        let chat = open(OpenOptions::default()).await;
        before_compact(&chat, |_| Ok(Some(CompactDecision::Decline)));
        history(&chat).await;
        assert_eq!(
            result(&chat, chat.root.compact(None, &context()).await.unwrap()).await,
            json!({ "status": "completed", "result": {} })
        );
        assert!(chat.faux.summary_requests().is_empty());
        chat.close().await;
    }

    #[tokio::test]
    async fn fails_with_no_model_without_a_configured_model() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.root
            .configure(
                AgentChange {
                    model: Some(None),
                    ..AgentChange::default()
                },
                &context(),
            )
            .await
            .unwrap();
        let outcome = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        assert_match_object(
            &outcome,
            &json!({ "status": "failed", "error": { "detail": { "reason": "no_model" } } }),
        );
        assert!(live(&chat).await.get("compactions").is_none());
        chat.close().await;
    }

    /// Input tokens a compaction added to the ledger.
    async fn compaction_input<F: std::future::Future>(chat: &Chat, run: F) -> f64 {
        let before = usage_input(chat).await;
        run.await;
        usage_input(chat).await - before
    }

    /// Prompt tokens, input and cache reads and writes, a compaction added to the ledger: a summary request that
    /// continues the conversation's cached request (patch 02) reads and writes the cache.
    async fn compaction_prompt<F: std::future::Future>(chat: &Chat, run: F) -> f64 {
        let before = usage_prompt(chat).await;
        run.await;
        usage_prompt(chat).await - before
    }

    async fn configure_thinking(chat: &Chat, level: ModelThinkingLevel) {
        chat.root
            .configure(
                AgentChange {
                    thinking_level: Some(Some(level)),
                    ..AgentChange::default()
                },
                &context(),
            )
            .await
            .unwrap();
    }

    // patched: retries a retryable error with the pinned request and counts every attempt once: 02-compaction-continuation: the summary request continues the conversation's cached request: an attempt counts as cache reads and writes, with the conversation's cache retention and toolChoice none
    #[tokio::test]
    async fn retries_a_retryable_error_with_the_pinned_request_and_counts_every_attempt_once() {
        let single = open(OpenOptions::default()).await;
        history(&single).await;
        configure_thinking(&single, ModelThinkingLevel::High).await;
        single.faux.summary(summary("SUMMARY"));
        // Patch 02: the retry reads the cache the failed attempt wrote, so each attempt counts as prompt tokens, not
        // as input alone.
        let once = compaction_prompt(&single, async {
            result(
                &single,
                single.root.compact(None, &context()).await.unwrap(),
            )
            .await
        })
        .await;
        assert!(once > 0.0);
        single.close().await;

        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        configure_thinking(&chat, ModelThinkingLevel::High).await;
        chat.setup.settings.lock().stream = Some(ConversationStreamOptions {
            timeout_ms: Some(1234.0),
            deferred: Some(DeferredOption::Enabled(true)),
            ..ConversationStreamOptions::default()
        });
        {
            let root = chat.root.clone();
            let settings = chat.setup.settings.clone();
            chat.faux.summary(step(move |_request| {
                let root = root.clone();
                let settings = settings.clone();
                async move {
                    // Changed during the attempt: the retry still uses the pinned request.
                    root.configure(
                        AgentChange {
                            thinking_level: Some(Some(ModelThinkingLevel::Low)),
                            ..AgentChange::default()
                        },
                        &context(),
                    )
                    .await
                    .unwrap();
                    settings.lock().stream = Some(ConversationStreamOptions {
                        timeout_ms: Some(1.0),
                        ..ConversationStreamOptions::default()
                    });
                    Ok(failure("overloaded"))
                }
            }));
        }
        chat.faux.summary(summary("SUMMARY"));
        let twice = compaction_prompt(&chat, async {
            assert_eq!(
                result(&chat, chat.root.compact(None, &context()).await.unwrap()).await["status"],
                "completed"
            );
        })
        .await;
        assert_eq!(chat.faux.summary_requests().len(), 2);
        assert_eq!(twice, 2.0 * once);
        let session_id = provider_doc(&chat).await.unwrap()["sessionId"]
            .as_str()
            .unwrap()
            .to_owned();
        for request in chat.faux.summary_requests() {
            let options = request.options.as_ref().unwrap();
            assert_eq!(options.reasoning, Some(ThinkingLevel::High));
            assert_eq!(options.base.base.timeout_ms, Some(1234.0));
            assert_eq!(options.tool_choice, Some(ToolChoice::None));
            // Patch 02: the conversation's cache retention, unset here, instead of "none".
            assert_eq!(options.base.cache_retention, None);
            assert_eq!(
                options.base.session_id.as_deref(),
                Some(session_id.as_str())
            );
            assert!(options.deferred.is_none());
        }
        chat.close().await;
    }

    #[tokio::test]
    async fn adds_no_usage_when_a_hook_declines_or_supplies_the_summary() {
        for decision in [
            CompactDecision::Decline,
            CompactDecision::Summary {
                summary: "HOOK".to_owned(),
            },
        ] {
            let chat = open(OpenOptions::default()).await;
            before_compact(&chat, move |_| Ok(Some(decision.clone())));
            history(&chat).await;
            assert_eq!(
                compaction_input(&chat, async {
                    result(&chat, chat.root.compact(None, &context()).await.unwrap()).await
                })
                .await,
                0.0
            );
            chat.close().await;
        }
    }

    // patched: caps maxTokens at the model's output limit and sends no tools: 02-compaction-continuation: the summary request continues the conversation's request, with its tool declarations and toolChoice none
    #[tokio::test]
    async fn caps_maxtokens_at_the_model_s_output_limit_and_sends_no_tools() {
        let chat = open(OpenOptions::default()).await;
        add_tool(&chat.setup.registry, tool("read", Some("read")), None);
        configure_tools(&chat, &["read"]).await;
        history(&chat).await;
        chat.set_policy(CompactionPolicy {
            reserve_tokens: 2000.0,
            ..MANUAL
        });
        chat.faux.summary(summary("SUMMARY"));
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        let request = chat.faux.summary_requests()[0].clone();
        // 0.8 * 2000 = 1600, above the model's 900.
        assert_eq!(
            request.options.as_ref().unwrap().base.max_tokens,
            Some(900.0)
        );
        // Patch 02: the request continues the conversation's, whose system entry declares its tools; no tool call can
        // answer it.
        assert_eq!(request.messages.len(), 8);
        assert!(request.messages.iter().any(|message| {
            matches!(message, Message::System(_)) && json_of(message).get("toolsAdded").is_some()
        }));
        assert_eq!(
            request.options.as_ref().unwrap().tool_choice,
            Some(ToolChoice::None)
        );
        chat.close().await;
    }

    /// `fails with model_error on ${name}`.
    async fn fails_with_model_error(response: AssistantMessage, message: &str, requests: usize) {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        for _ in 0..3 {
            chat.faux.summary(response.clone());
        }
        let outcome = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        assert_match_object(
            &outcome,
            &json!({
                "status": "failed",
                "error": { "message": message, "detail": { "reason": "model_error" } },
            }),
        );
        // The retry policy allows two retries after the first attempt.
        assert_eq!(chat.faux.summary_requests().len(), requests);
        assert!(live(&chat).await.get("compactions").is_none());
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .iter()
                .any(|kind| kind == "pi.compaction")
        );
        chat.close().await;
    }

    // patched: `fails with model_error on ${name}`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn fails_with_model_error_on_retries_run_out() {
        fails_with_model_error(failure("overloaded"), "Summarization failed: overloaded", 3).await;
    }

    // patched: `fails with model_error on ${name}`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn fails_with_model_error_on_a_non_retryable_error() {
        fails_with_model_error(
            failure("bad request"),
            "Summarization failed: bad request",
            1,
        )
        .await;
    }

    // patched: `fails with model_error on ${name}`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn fails_with_model_error_on_a_length_stop() {
        fails_with_model_error(
            faux_assistant_message(
                "partial",
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::Length),
                    ..FauxAssistantMessageOptions::default()
                },
            ),
            "Summarization hit the token limit; the summary is incomplete",
            1,
        )
        .await;
    }

    // patched: `fails with model_error on ${name}`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn fails_with_model_error_on_a_tool_call() {
        fails_with_model_error(
            faux_assistant_message(
                FauxAssistantContent::Blocks(vec![
                    faux_tool_call("read", Default::default(), FauxToolCallOptions::default())
                        .into(),
                ]),
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::Stop),
                    ..FauxAssistantMessageOptions::default()
                },
            ),
            "Summarization attempted to call a tool",
            1,
        )
        .await;
    }

    // patched: `fails with model_error on ${name}`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn fails_with_model_error_on_empty_text() {
        fails_with_model_error(answer("  "), "Summarization produced no text", 1).await;
    }
}

// ─── Automatic compaction ─────────────────────────────────────────────────

/// JSON with every integral float as an integer, as JavaScript compares numbers: `attempt: 1` is `1.0` in a Rust
/// `f64` field.
fn js_numbers(value: Value) -> Value {
    match value {
        Value::Number(number) => match number.as_f64() {
            Some(float)
                if number.is_f64()
                    && float.fract() == 0.0
                    && float.abs() < 9_007_199_254_740_992.0 =>
            {
                json!(float as i64)
            }
            _ => Value::Number(number),
        },
        Value::Array(items) => Value::Array(items.into_iter().map(js_numbers).collect()),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| (key, js_numbers(value)))
                .collect(),
        ),
        other => other,
    }
}

/// `toMatchObject` with JavaScript number equality.
#[track_caller]
fn assert_matches_js(actual: &Value, expected: &Value) {
    assert_match_object(&js_numbers(actual.clone()), &js_numbers(expected.clone()));
}

/// The `pi.live` value of every view a `viewHistory()` recorded, as JSON.
fn live_states(views: &crate::live_support::ViewHistory) -> Vec<Value> {
    views
        .live()
        .iter()
        .map(|state| js_numbers(json_of(state)))
        .collect()
}

mod background_threshold_compaction {
    use super::*;
    use pi_durable::harness::types::ConversationAbortOptions;

    // patched: starts above the background threshold without blocking the run; idle waits and Esc ignore it: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn starts_above_the_background_threshold_without_blocking_the_run_idle_waits_and_esc_ignore_it()
     {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BACKGROUND_POLICY);
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        reached.promise.clone().await.unwrap();
        let task = compaction_tasks_of(&chat).await.remove(0);
        assert_match_object(
            &json_of(&task),
            &json!({ "background": true, "input": { "reason": "threshold" } }),
        );
        assert!(task.owner.is_none());
        assert_eq!(
            js_numbers(live(&chat).await["compactions"].clone()),
            json!([{ "taskId": json_of(&task.id), "trigger": "threshold", "blocking": false, "attempt": 1 }])
        );
        // Background work: neither conversation idle nor Esc waits for or stops it.
        chat.root.wait_for_idle(&context()).await.unwrap();
        chat.root.abort(&context(), None).await.unwrap();
        let record = chat
            .harness
            .get_task(task.id, &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(json_of(&record)["state"]["status"], "running");
        gate.resolve(());
        let outcome = result(&chat, task.id).await;
        assert_eq!(outcome["status"], "completed");
        assert_eq!(
            kinds(chat.root.as_ref()).await.last().map(String::as_str),
            Some("pi.compaction")
        );
        let view = chat.root.context(&context(), None).await.unwrap();
        assert!(first_user_text(&view.messages).contains("SUMMARY"));
        chat.close().await;
    }

    /// `does not start when ${name}`.
    async fn does_not_start(policy: CompactionPolicy) {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(policy);
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        assert!(compaction_tasks_of(&chat).await.is_empty());
        assert_eq!(chat.faux.summary_requests().len(), 0);
        chat.close().await;
    }

    #[tokio::test]
    async fn does_not_start_when_disabled() {
        does_not_start(CompactionPolicy {
            enabled: false,
            ..BACKGROUND_POLICY
        })
        .await;
    }

    #[tokio::test]
    async fn does_not_start_when_backgroundtokens_is_0() {
        does_not_start(CompactionPolicy {
            background_tokens: 0.0,
            ..BACKGROUND_POLICY
        })
        .await;
    }

    #[tokio::test]
    async fn does_not_start_when_there_is_no_cut() {
        does_not_start(CompactionPolicy {
            keep_recent_tokens: 100_000.0,
            ..BACKGROUND_POLICY
        })
        .await;
    }

    // patched: does not start while another compaction is listed: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn does_not_start_while_another_compaction_is_listed() {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        let reached = deferred();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        let manual = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        chat.set_policy(BACKGROUND_POLICY);
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        assert_eq!(
            compaction_tasks_of(&chat)
                .await
                .iter()
                .map(|task| task.id)
                .collect::<Vec<_>>(),
            vec![manual]
        );
        chat.harness.abort_task(manual, &context()).await.unwrap();
        chat.close().await;
    }

    // patched: records a failure in pi.live, in the commit that ends the compaction, until a summary is produced: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn records_a_failure_in_pi_live_in_the_commit_that_ends_the_compaction_until_a_summary_is_produced()
     {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BACKGROUND_POLICY);
        let views = view_history(chat.harness.as_ref(), chat.root.id())
            .await
            .unwrap();
        chat.faux.summary(failure("bad request"));
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        wait_for(
            || async { live(&chat).await.get("compactionFailure").is_some() }.boxed(),
            None,
        )
        .await;
        let recorded = js_numbers(live(&chat).await["compactionFailure"].clone());
        assert_match_object(
            &recorded,
            &json!({ "trigger": "threshold", "error": "Summarization failed: bad request" }),
        );
        // The value that drops the compaction's status records its failure.
        let ended = |task_id: &Value| -> Value {
            let states = live_states(&views);
            let has = |state: &Value| {
                state["compactions"]
                    .as_array()
                    .is_some_and(|list| list.iter().any(|status| &status["taskId"] == task_id))
            };
            let listed = states
                .iter()
                .position(has)
                .map_or(-1, |index| index as isize);
            states
                .iter()
                .enumerate()
                .find(|(index, state)| *index as isize > listed && !has(state))
                .expect("a state that drops the compaction")
                .1
                .clone()
        };
        assert_eq!(ended(&recorded["taskId"])["compactionFailure"], recorded);
        // A late watch starts with it.
        let late = chat.root.watch(&context(), None).await.unwrap();
        assert_eq!(
            js_numbers(json_of(&late.value())["docs"]["pi.live"]["compactionFailure"].clone()),
            recorded
        );
        late.stop().await;
        // A compaction that produces a summary removes the failure in the commit that ends it.
        chat.set_policy(MANUAL);
        chat.faux.summary(summary("SUMMARY"));
        let manual = chat.root.compact(None, &context()).await.unwrap();
        assert_eq!(result(&chat, manual).await["status"], "completed");
        assert!(live(&chat).await.get("compactionFailure").is_none());
        assert!(ended(&json_of(&manual)).get("compactionFailure").is_none());
        views.detach();
        chat.close().await;
    }

    // patched: stops through abortTask() and Conversation.abort() with background: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn stops_through_aborttask_and_conversation_abort_with_background() {
        for stop in ["task", "conversation"] {
            let chat = open(OpenOptions {
                context_window: Some(2000.0),
                ..OpenOptions::default()
            })
            .await;
            history(&chat).await;
            chat.set_policy(BACKGROUND_POLICY);
            let reached = deferred();
            chat.faux
                .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
            turn(&chat, &text("u4", 100), &text("a4", 100)).await;
            reached.promise.clone().await.unwrap();
            let task = compaction_tasks_of(&chat).await.remove(0);
            if stop == "task" {
                chat.harness.abort_task(task.id, &context()).await.unwrap();
            } else {
                chat.root
                    .abort(
                        &context(),
                        Some(ConversationAbortOptions {
                            background: Some(true),
                        }),
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(result(&chat, task.id).await["status"], "aborted", "{stop}");
            assert!(live(&chat).await.get("compactions").is_none(), "{stop}");
            chat.close().await;
        }
    }
}

mod blocking_threshold_compaction {
    use super::*;

    // patched: waits for its compaction, which appends the summary before the request: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn waits_for_its_compaction_which_appends_the_summary_before_the_request() {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        // A new section: preparation has a system entry to append, but must not append it before the wait.
        add_section(
            &chat.setup.registry,
            "extra",
            Arc::new(|_, _| async { Ok(Some("EXTRA".to_owned())) }.boxed()),
            None,
            None,
        );
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        chat.faux.agent(answer("a4"));
        let submitted = chat
            .root
            .submit(input(&text("u4", 200)), &context())
            .await
            .unwrap();
        reached.promise.clone().await.unwrap();
        let child = compaction_tasks_of(&chat).await.remove(0);
        let generation: TaskId =
            serde_json::from_value(live(&chat).await["run"]["taskId"].clone()).unwrap();
        assert_match_object(
            &json_of(&child),
            &json!({
                "owner": json_of(&generation),
                "background": false,
                "input": { "reason": "threshold" },
            }),
        );
        let record = chat
            .harness
            .get_task(generation, &context())
            .await
            .unwrap()
            .unwrap();
        assert_matches_js(
            &json_of(&record)["state"],
            &json!({
                "status": "waiting",
                "on": [json_of(&child.id)],
                "checkpoint": { "phase": "prepare", "attempt": 1, "compacted": json_of(&child.id) },
            }),
        );
        assert_eq!(
            js_numbers(live(&chat).await["compactions"].clone()),
            json!([{ "taskId": json_of(&child.id), "trigger": "threshold", "blocking": true, "attempt": 1 }])
        );
        // Nothing was appended before the wait.
        assert_eq!(
            kinds(chat.root.as_ref()).await.last().map(String::as_str),
            Some("pi.user")
        );
        gate.resolve(());
        assert_eq!(
            status_of(&submitted.wait(&context()).await.unwrap()),
            "done"
        );
        assert_eq!(result(&chat, child.id).await["status"], "completed");
        assert_eq!(
            last(&kinds(chat.root.as_ref()).await, 3),
            vec!["pi.compaction", "pi.system", "pi.assistant"]
        );
        let request = chat.faux.last_agent_messages();
        assert!(first_user_text(&request).contains("SUMMARY"));
        let systems: Vec<&Message> = request
            .iter()
            .filter(|message| matches!(message, Message::System(_)))
            .collect();
        assert_eq!(systems.len(), 1);
        assert_match_object(
            &json_of(systems[0]),
            &json!({ "sections": { "preamble": "You are helpful.", "extra": "<extra>\nEXTRA\n</extra>" } }),
        );
        chat.close().await;
    }

    // patched: sends the request once, without a second compaction, when the kept part is still above the threshold: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn sends_the_request_once_without_a_second_compaction_when_the_kept_part_is_still_above_the_threshold()
     {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(CompactionPolicy {
            keep_recent_tokens: 700.0,
            ..BLOCKING_POLICY
        });
        chat.faux.summary(summary("SUMMARY"));
        turn(&chat, &text("u4", 400), "a4").await;
        assert_eq!(chat.faux.summary_requests().len(), 1);
        assert_eq!(
            kinds(chat.root.as_ref())
                .await
                .iter()
                .filter(|kind| *kind == "pi.compaction")
                .count(),
            1
        );
        chat.close().await;
    }

    #[tokio::test]
    async fn sends_the_request_anyway_when_its_compaction_declines() {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        before_compact(&chat, |_| Ok(Some(CompactDecision::Decline)));
        turn(&chat, &text("u4", 200), "a4").await;
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .contains(&"pi.compaction".to_owned())
        );
        assert_eq!(
            first_user_text(&chat.faux.last_agent_messages()),
            text("u1", 100)
        );
        assert!(live(&chat).await.get("compactionFailure").is_none());
        chat.close().await;
    }

    // A failed compaction leaves a context it judged too large; sending it once filled a 1M window and got an empty
    // `length` answer on every turn while the failure stayed invisible.
    // patched: fails the run with the compaction's error, without a request, when its compaction fails: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn fails_the_run_with_the_compaction_s_error_without_a_request_when_its_compaction_fails()
    {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        chat.faux.summary(failure("bad request"));
        let requests = chat.faux.agent_requests().len();
        let submitted = chat
            .root
            .submit(input(&text("u4", 200)), &context())
            .await
            .unwrap();
        assert_match_object(
            &json_of(&submitted.wait(&context()).await.unwrap()),
            &json!({
                "status": "unanswered",
                "reason": "model_error",
                "detail": "Compaction failed: Summarization failed: bad request",
            }),
        );
        assert_eq!(chat.faux.agent_requests().len(), requests);
        assert_eq!(
            kinds(chat.root.as_ref()).await.last().map(String::as_str),
            Some("pi.user")
        );
        let state = live(&chat).await;
        assert!(state.get("compactions").is_none());
        assert_match_object(
            &state["compactionFailure"],
            &json!({ "trigger": "threshold", "error": "Summarization failed: bad request" }),
        );
        chat.close().await;
    }

    // patched: fails the run when its compaction is aborted directly: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn fails_the_run_when_its_compaction_is_aborted_directly() {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        let reached = deferred();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        let requests = chat.faux.agent_requests().len();
        let submitted = chat
            .root
            .submit(input(&text("u4", 200)), &context())
            .await
            .unwrap();
        reached.promise.clone().await.unwrap();
        let child = compaction_tasks_of(&chat).await.remove(0);
        chat.harness.abort_task(child.id, &context()).await.unwrap();
        assert_match_object(
            &json_of(&submitted.wait(&context()).await.unwrap()),
            &json!({
                "status": "unanswered",
                "reason": "model_error",
                "detail": "Compaction was aborted",
            }),
        );
        assert_eq!(chat.faux.agent_requests().len(), requests);
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .contains(&"pi.compaction".to_owned())
        );
        // Aborting is not a failure.
        assert!(live(&chat).await.get("compactionFailure").is_none());
        chat.close().await;
    }

    // patched: is aborted with its generation by Esc, before the generation's abort handler: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn is_aborted_with_its_generation_by_esc_before_the_generation_s_abort_handler() {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        let reached = deferred();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        let views = view_history(chat.harness.as_ref(), chat.root.id())
            .await
            .unwrap();
        let submitted = chat
            .root
            .submit(input(&text("u4", 200)), &context())
            .await
            .unwrap();
        reached.promise.clone().await.unwrap();
        let child = compaction_tasks_of(&chat).await.remove(0);
        chat.root.abort(&context(), None).await.unwrap();
        assert_match_object(
            &json_of(&submitted.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        let record = chat
            .harness
            .get_task(child.id, &context())
            .await
            .unwrap()
            .unwrap();
        assert_match_object(
            &json_of(&record)["state"],
            &json!({ "outcome": { "status": "aborted" } }),
        );
        views.detach();
        // The compaction's status leaves before the run ends.
        let states = live_states(&views);
        let find = |from: isize, check: &dyn Fn(&Value) -> bool| -> isize {
            states
                .iter()
                .enumerate()
                .position(|(index, state)| index as isize > from && check(state))
                .map_or(-1, |index| index as isize)
        };
        let busy = find(-1, &|state| state.get("compactions").is_some());
        let compaction_end = find(busy, &|state| state.get("compactions").is_none());
        let run_end = find(busy, &|state| state.get("run").is_none());
        assert!(busy > 0);
        assert!(compaction_end < run_end, "{compaction_end} < {run_end}");
        assert_match_object(
            &states[run_end as usize]["runFailure"],
            &json!({ "inputs": [json_of(&submitted.id())], "reason": "aborted" }),
        );
        chat.close().await;
    }

    // patched: wins over a background compaction still in flight, which then settles stale: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn wins_over_a_background_compaction_still_in_flight_which_then_settles_stale() {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BACKGROUND_POLICY);
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("BACKGROUND"), Some(&reached)));
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        reached.promise.clone().await.unwrap();
        let background = compaction_tasks_of(&chat).await.remove(0);
        chat.faux.summary(summary("BLOCKING"));
        turn(&chat, &text("u5", 1000), "a5").await;
        let view = chat.root.context(&context(), None).await.unwrap();
        assert!(first_user_text(&view.messages).contains("BLOCKING"));
        gate.resolve(());
        let outcome = result(&chat, background.id).await;
        let placed = submission(&chat, submission_id_of(&outcome)).await;
        assert_match_object(
            &json_of(&placed.status(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        chat.close().await;
    }
}

mod overflow_compaction {
    use super::*;

    const ENABLED: CompactionPolicy = CompactionPolicy {
        enabled: true,
        ..MANUAL
    };

    #[tokio::test]
    async fn compacts_and_retries_with_the_same_attempt_leaving_the_error_out_of_the_retry() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.set_policy(ENABLED);
        chat.faux.summary(summary("SUMMARY"));
        let attempt: Arc<Mutex<Option<Value>>> = Arc::default();
        chat.faux.agent(failure(OVERFLOW));
        {
            let attempt = attempt.clone();
            let harness = chat.harness.clone();
            let id = chat.root.id();
            chat.faux.agent(step(move |_| {
                let attempt = attempt.clone();
                let harness = harness.clone();
                async move {
                    let state = harness
                        .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
                        .await
                        .unwrap()
                        .map_or_else(|| json!({}), |value| value.to_value());
                    *attempt.lock() = Some(state["generation"]["attempt"].clone());
                    Ok(answer("fits"))
                }
            }));
        }
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        assert_eq!(
            status_of(&submitted.wait(&context()).await.unwrap()),
            "done"
        );
        assert_eq!(attempt.lock().clone().map(js_numbers), Some(json!(1)));
        assert_eq!(
            last(&kinds(chat.root.as_ref()).await, 5),
            vec![
                "pi.user",
                "pi.assistant",
                "pi.compaction",
                "pi.system",
                "pi.assistant"
            ]
        );
        let compaction = all_entries(chat.root.as_ref(), None)
            .await
            .unwrap()
            .into_iter()
            .find(|record| record.kind == "pi.compaction")
            .unwrap();
        assert_match_object(
            &json_of(&compaction),
            &json!({ "data": { "reason": "overflow" } }),
        );
        let retry = chat.faux.last_agent_messages();
        assert_eq!(retry.first().map(role_of), Some("system"));
        assert!(user_text(retry.get(1)).contains("SUMMARY"));
        assert!(!retry.iter().any(|message| matches!(
            message,
            Message::Assistant(assistant) if assistant.stop_reason == StopReason::Error
        )));
        chat.close().await;
    }

    #[tokio::test]
    async fn fails_a_second_overflow_with_its_error_entry() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.set_policy(ENABLED);
        chat.faux.summary(summary("SUMMARY"));
        chat.faux.agent(failure(OVERFLOW));
        chat.faux.agent(failure(OVERFLOW));
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        assert_match_object(
            &json_of(&submitted.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "model_error", "detail": OVERFLOW }),
        );
        let all = kinds(chat.root.as_ref()).await;
        assert_eq!(
            all.iter().filter(|kind| *kind == "pi.compaction").count(),
            1
        );
        assert_eq!(all.last().map(String::as_str), Some("pi.assistant"));
        chat.close().await;
    }

    #[tokio::test]
    async fn fails_without_compacting_when_compaction_is_disabled_even_for_a_retryable_looking_overflow()
     {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.faux.agent(failure(&format!("overloaded: {OVERFLOW}")));
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        assert_match_object(
            &json_of(&submitted.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );
        assert_eq!(chat.faux.agent_requests().len(), 4);
        assert_eq!(chat.faux.summary_requests().len(), 0);
        chat.close().await;
    }

    // patched: fails after a blocking threshold compaction in the same generation: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn fails_after_a_blocking_threshold_compaction_in_the_same_generation() {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        chat.faux.summary(summary("SUMMARY"));
        chat.faux.agent(failure(OVERFLOW));
        let submitted = chat
            .root
            .submit(input(&text("u4", 200)), &context())
            .await
            .unwrap();
        assert_match_object(
            &json_of(&submitted.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );
        assert_eq!(chat.faux.summary_requests().len(), 1);
        chat.close().await;
    }

    /// `fails with the overflow text when compaction ${name}`.
    async fn fails_with_the_overflow_text(prepare: impl FnOnce(&Chat), requests: usize) {
        let chat = open(OpenOptions::default()).await;
        turn(&chat, &text("u1", 100), &text("a1", 100)).await;
        chat.set_policy(ENABLED);
        prepare(&chat);
        chat.faux.agent(failure(OVERFLOW));
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        assert_match_object(
            &json_of(&submitted.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "model_error", "detail": OVERFLOW }),
        );
        assert_eq!(chat.faux.summary_requests().len(), requests);
        chat.close().await;
    }

    #[tokio::test]
    async fn fails_with_the_overflow_text_when_compaction_declines() {
        fails_with_the_overflow_text(
            |chat| before_compact(chat, |_| Ok(Some(CompactDecision::Decline))),
            0,
        )
        .await;
    }

    #[tokio::test]
    async fn fails_with_the_overflow_text_when_compaction_fails() {
        fails_with_the_overflow_text(|chat| chat.faux.summary(failure("bad request")), 1).await;
    }

    // Classification finds no cut, so no compaction starts and the ordinary failure carries the text.
    #[tokio::test]
    async fn fails_with_the_overflow_text_when_compaction_cannot_cut() {
        fails_with_the_overflow_text(
            |chat| {
                chat.set_policy(CompactionPolicy {
                    keep_recent_tokens: 100_000.0,
                    ..ENABLED
                });
            },
            0,
        )
        .await;
    }
}

mod compaction_estimates_and_interactions {
    use super::*;

    /// `ignores usage measured before a summary placed mid-run (${clock} clock)`.
    async fn ignores_usage_measured_before_a_summary_placed_mid_run(fixed_clock: bool) {
        let setup = Arc::new(setup_with(2000.0));
        if fixed_clock {
            setup.set_now(|| 1_000.0);
        }
        let faux = script(&setup);
        let chat = open_with(
            OpenOptions {
                context_window: Some(2000.0),
                ..OpenOptions::default()
            },
            setup,
            faux,
        )
        .await;
        let tool_gate = deferred();
        let tool_reached = deferred();
        let mut slow = tool("slow", Some("slow"));
        {
            let (tool_gate, tool_reached) = (tool_gate.clone(), tool_reached.clone());
            slow.execute = Arc::new(move |_, _, _| {
                let (tool_gate, tool_reached) = (tool_gate.clone(), tool_reached.clone());
                async move {
                    tool_reached.resolve(());
                    tool_gate.promise.clone().await?;
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(
                            vec![TextOrImageContent::Text(faux_text(text("result", 200)))].into(),
                        ),
                        ..ToolExecutionResult::default()
                    }))
                }
                .boxed()
            });
        }
        add_tool(&chat.setup.registry, define_tool(slow), None);
        configure_tools(&chat, &["slow"]).await;
        turn(&chat, &text("u1", 220), &text("a1", 220)).await;
        turn(&chat, &text("u2", 220), &text("a2", 220)).await;
        turn(&chat, &text("u3", 220), &text("a3", 220)).await;
        // Background at 900, blocking at 1500: the tool call's usage plus its result would cross 1500.
        chat.set_policy(CompactionPolicy {
            background_tokens: 600.0,
            ..BACKGROUND_POLICY
        });
        // The request starts a background compaction; its tool call's usage measures the whole context.
        chat.faux.agent(tool_use("slow"));
        chat.faux.agent(answer("done"));
        let summary_gate = deferred();
        let summary_reached = deferred();
        chat.faux.summary(gated(
            &summary_gate,
            summary("SUMMARY"),
            Some(&summary_reached),
        ));
        let input_submission = chat
            .root
            .submit(input(&text("u4", 50)), &context())
            .await
            .unwrap();
        tool_reached.promise.clone().await.unwrap();
        summary_reached.promise.clone().await.unwrap();
        let background = compaction_tasks_of(&chat).await[0].clone();
        summary_gate.resolve(());
        // Queued: the run is busy in its tool round.
        let queued = result(&chat, background.id).await;
        let submission = submission(&chat, submission_id_of(&queued)).await;
        assert_eq!(
            status_of(&submission.status(&context()).await.unwrap()),
            "queued"
        );
        tool_gate.resolve(());
        assert_eq!(
            status_of(&input_submission.wait(&context()).await.unwrap()),
            "done"
        );
        // The summary landed at postTools; the successor saw a small context and did not compact again.
        assert_eq!(chat.faux.summary_requests().len(), 1);
        assert!(compaction_tasks_of(&chat).await.is_empty());
        assert!(first_user_text(&chat.faux.last_agent_messages()).contains("SUMMARY"));
        chat.close().await;
    }

    // patched: `ignores usage measured before a summary placed mid-run (${clock} clock)`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn ignores_usage_measured_before_a_summary_placed_mid_run_real_clock() {
        ignores_usage_measured_before_a_summary_placed_mid_run(false).await;
    }

    // patched: `ignores usage measured before a summary placed mid-run (${clock} clock)`: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn ignores_usage_measured_before_a_summary_placed_mid_run_fixed_clock() {
        ignores_usage_measured_before_a_summary_placed_mid_run(true).await;
    }

    // patched: rebaselines the system prompt over kept system deltas: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn rebaselines_the_system_prompt_over_kept_system_deltas() {
        let chat = open(OpenOptions::default()).await;
        let mood = Arc::new(Mutex::new("cheerful"));
        {
            let mood = mood.clone();
            add_section(
                &chat.setup.registry,
                "mood",
                Arc::new(move |_, _| {
                    let mood = *mood.lock();
                    async move { Ok(Some(mood.to_owned())) }.boxed()
                }),
                Some(SectionOptions { tag: Some(false) }),
                None,
            );
        }
        turn(&chat, &text("u1", 100), &text("a1", 100)).await;
        turn(&chat, &text("u2", 100), &text("a2", 100)).await;
        *mood.lock() = "terse";
        turn(&chat, &text("u3", 100), &text("a3", 100)).await;
        chat.set_policy(CompactionPolicy {
            keep_recent_tokens: 250.0,
            ..MANUAL
        });
        chat.faux.summary(summary("SUMMARY"));
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        // The kept range holds the delta for the terse mood; the next request has one complete baseline.
        let view = chat.root.context(&context(), None).await.unwrap();
        assert!(view.entries.iter().any(|record| record.kind == "pi.system"));
        turn(&chat, "next", "ok").await;
        let systems: Vec<Message> = chat
            .faux
            .last_agent_messages()
            .into_iter()
            .filter(|message| matches!(message, Message::System(_)))
            .collect();
        assert_eq!(systems.len(), 1);
        assert_match_object(
            &json_of(&systems[0]),
            &json!({ "sections": { "preamble": "You are helpful.", "mood": "terse" } }),
        );
        chat.close().await;
    }

    // patched: summarizes a replaced entry's replacement and shows it to the hook: 02-compaction-continuation: the summary request holds the replacement as a message instead of a transcript
    #[tokio::test]
    async fn summarizes_a_replaced_entry_s_replacement_and_shows_it_to_the_hook() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let u1 = all_entries(chat.root.as_ref(), None).await.unwrap()[0].clone();
        let write: SubmissionDraft = serde_json::from_value(json!({
            "type": "write",
            "entry": {
                "kind": "app.redact",
                "edits": [{
                    "target": u1.id,
                    "action": "replace",
                    "messages": [{ "role": "user", "content": "REDACTED", "timestamp": 0 }],
                }],
            },
        }))
        .unwrap();
        chat.root.submit(write, &context()).await.unwrap();
        let messages: Arc<Mutex<Vec<Message>>> = Arc::default();
        {
            let messages = messages.clone();
            before_compact(&chat, move |compaction| {
                *messages.lock() = compaction.messages;
                Ok(None)
            });
        }
        chat.faux.summary(summary("SUMMARY"));
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        assert_eq!(first_user_text(&messages.lock()), "REDACTED");
        // Patch 02: the request holds the replacement as a message of its own, not in a transcript.
        assert_eq!(
            first_user_text(&chat.faux.summary_requests()[0].messages),
            "REDACTED"
        );
        chat.close().await;
    }

    // patched: compacts a fork whose cut falls on a parent entry: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn compacts_a_fork_whose_cut_falls_on_a_parent_entry() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let entries = all_entries(chat.root.as_ref(), None).await.unwrap();
        let fork = chat
            .root
            .fork(entries.last().unwrap().id, ownerless(), &context())
            .await
            .unwrap();
        chat.faux.summary(summary("SUMMARY"));
        let outcome = result(&chat, fork.compact(None, &context()).await.unwrap()).await;
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "done"
        );
        let u3 = entries
            .iter()
            .find(|record| {
                user_text(record.model.as_ref().and_then(|model| model.first())).starts_with("u3")
            })
            .unwrap();
        let view = fork.context(&context(), None).await.unwrap();
        assert_match_object(
            &json_of(view.head.as_ref().unwrap()),
            &json!({ "kind": "pi.compaction", "head": u3.id, "conversationId": fork.id() }),
        );
        assert_eq!(
            view.messages[1..]
                .iter()
                .map(|message| user_text(Some(message)))
                .collect::<Vec<_>>(),
            vec![text("u3", 100), text("a3", 100)]
        );
        // The parent is untouched.
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .iter()
                .any(|kind| kind == "pi.compaction")
        );
        // The fork's view shows the parent entries in ID order, the summary after them, its head on a parent entry.
        let watch = fork.watch(&context(), None).await.unwrap();
        let watched: Vec<EntryRecord> = watch
            .value()
            .entries
            .iter()
            .map(|entry| EntryRecord::clone(entry))
            .collect();
        assert_eq!(watched, all_entries(fork.as_ref(), None).await.unwrap());
        assert_eq!(watched.last(), view.head.as_ref());
        assert!(watched.iter().any(|entry| entry.id == u3.id));
        watch.stop().await;
        chat.close().await;
    }

    // patched: settles stale in a fork reset while it summarizes: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn settles_stale_in_a_fork_reset_while_it_summarizes() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let entries = all_entries(chat.root.as_ref(), None).await.unwrap();
        let fork = chat
            .root
            .fork(entries.last().unwrap().id, ownerless(), &context())
            .await
            .unwrap();
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        let id = fork.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        fork.reset(None, &context()).await.unwrap();
        gate.resolve(());
        let outcome = result(&chat, id).await;
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        assert_match_object(
            &json_of(&submission.status(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        let view = fork.context(&context(), None).await.unwrap();
        assert_eq!(view.head.map(|head| head.kind).as_deref(), Some("pi.reset"));
        chat.close().await;
    }

    // patched: places an older queued summary and the current one together when idle admission drains the inbox: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_an_older_queued_summary_and_the_current_one_together_when_idle_admission_drains_the_inbox()
     {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .agent(gated(&gate, failure("bad request"), Some(&reached)));
        let failed = chat.root.submit(input("fails"), &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        chat.faux.summary(summary("OLDER"));
        let older = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        gate.resolve(());
        failed.wait(&context()).await.unwrap();
        // Idle now, with the older summary still queued; the current one queues behind it and a final boundary runs.
        chat.faux.summary(summary("CURRENT"));
        let current = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        let mut statuses = Vec::new();
        for outcome in [older, current] {
            let submission = submission(&chat, submission_id_of(&outcome)).await;
            statuses.push(status_of(&submission.status(&context()).await.unwrap()));
        }
        assert_eq!(statuses, ["done", "done"]);
        let messages = chat.root.context(&context(), None).await.unwrap().messages;
        assert!(first_user_text(&messages).contains("CURRENT"));
        chat.close().await;
    }

    #[tokio::test]
    async fn places_a_hook_s_summary_and_holds_while_work_the_hook_created_runs() {
        let chat = open(OpenOptions::default()).await;
        let child_gate = deferred();
        let child = define_child_task(child_gate.clone());
        add_task(&chat.setup.registry, AnyTask::new(child.clone()), None);
        {
            let harness = chat.harness.clone();
            let conversation_id = chat.root.id();
            add_hooks(
                &chat.setup.registry,
                &COMPACTION_TASK,
                CompactionHooks {
                    before_compact: Some(Arc::new(move |_compaction, api, hook_context| {
                        let harness = harness.clone();
                        let child = child.clone();
                        async move {
                            let task_id = api.task_id();
                            harness_impl(harness.as_ref())
                                .expect("a Harness")
                                .commit(
                                    Box::new(move |tx| {
                                        async move {
                                            let mut options =
                                                TaskOptions::new(TaskOwnership::Task { task_id });
                                            options.conversation_id = Some(conversation_id);
                                            tx.create_task(&child, json!({}), options).await?;
                                            Ok(())
                                        }
                                        .boxed()
                                    }),
                                    &hook_context,
                                    None,
                                )
                                .await?;
                            Ok(Some(CompactDecision::Summary {
                                summary: "HOOK".to_owned(),
                            }))
                        }
                        .boxed()
                    })),
                },
                None,
            );
        }
        history(&chat).await;
        let id = chat.root.compact(None, &context()).await.unwrap();
        wait_for(
            || {
                let task = chat.harness.get_task(id, &context());
                async move {
                    task.await
                        .unwrap()
                        .is_some_and(|record| json_of(&record)["state"]["status"] == "completing")
                }
                .boxed()
            },
            None,
        )
        .await;
        // The summary and the status removal landed at the hold.
        assert_eq!(
            kinds(chat.root.as_ref()).await.last().unwrap(),
            "pi.compaction"
        );
        assert!(live(&chat).await.get("compactions").is_none());
        child_gate.resolve(());
        assert_eq!(result(&chat, id).await["status"], "completed");
        chat.close().await;
    }

    #[tokio::test]
    async fn removes_the_status_of_a_faulted_compaction() {
        let mut setup = setup_with(100_000.0);
        let models = Arc::new(ThrowingModels::new(setup.models.clone()));
        setup.models = models.clone();
        let setup = Arc::new(setup);
        let faux = script(&setup);
        let chat = open_with(OpenOptions::default(), setup, faux).await;
        history(&chat).await;
        models.throw(ModelsMethod::GetModel, "models broke");
        let outcome = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        models.restore();
        assert_match_object(
            &outcome,
            &json!({ "status": "faulted", "error": { "message": "models broke" } }),
        );
        assert!(live(&chat).await.get("compactions").is_none());
        chat.close().await;
    }
}

/// A method of [`ThrowingModels`] that can throw.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ModelsMethod {
    GetModel,
    CompleteSimple,
}

/// Models that delegate to `inner`, except that the method `throwing` names throws its message, as upstream's tests
/// throw by replacing `models.getModel` or `models.completeSimple`. These Rust methods are infallible, so the throw
/// is a panic, which the scheduler reports as the task handler's throw.
struct ThrowingModels {
    inner: Arc<dyn MutableModels>,
    throwing: Mutex<Option<(ModelsMethod, &'static str)>>,
}

impl ThrowingModels {
    fn new(inner: Arc<dyn MutableModels>) -> Self {
        Self {
            inner,
            throwing: Mutex::new(None),
        }
    }

    /// Make `method` throw `message` until [`ThrowingModels::restore`].
    fn throw(&self, method: ModelsMethod, message: &'static str) {
        *self.throwing.lock() = Some((method, message));
    }

    fn restore(&self) {
        *self.throwing.lock() = None;
    }

    fn check(&self, method: ModelsMethod) {
        let throwing = *self.throwing.lock();
        if let Some((throwing, message)) = throwing
            && throwing == method
        {
            panic!("{message}");
        }
    }
}

#[async_trait::async_trait]
impl Models for ThrowingModels {
    fn get_providers(&self) -> Vec<Arc<Provider>> {
        self.inner.get_providers()
    }
    fn get_provider(&self, id: &str) -> Option<Arc<Provider>> {
        self.inner.get_provider(id)
    }
    fn get_models(&self, provider: Option<&str>) -> Vec<Model> {
        self.inner.get_models(provider)
    }
    fn get_model(&self, provider: &str, id: &str) -> Option<Model> {
        self.check(ModelsMethod::GetModel);
        self.inner.get_model(provider, id)
    }
    fn get_models_of_type(&self, r#type: ModelType, provider: Option<&str>) -> Vec<AnyModel> {
        self.inner.get_models_of_type(r#type, provider)
    }
    fn get_model_of_type(&self, r#type: ModelType, provider: &str, id: &str) -> Option<AnyModel> {
        self.inner.get_model_of_type(r#type, provider, id)
    }
    fn get_all_models(&self, provider: Option<&str>) -> Vec<AnyModel> {
        self.inner.get_all_models(provider)
    }
    async fn refresh(&self, options: ModelsRefreshOptions) -> ModelsRefreshResult {
        self.inner.refresh(options).await
    }
    async fn check_auth(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<AuthCheck>, AuthError> {
        self.inner.check_auth(provider_id, options).await
    }
    async fn get_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<Model>, AuthError> {
        self.inner.get_available(provider_id, options).await
    }
    async fn get_available_of_type(
        &self,
        r#type: ModelType,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        self.inner
            .get_available_of_type(r#type, provider_id, options)
            .await
    }
    async fn get_all_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        self.inner.get_all_available(provider_id, options).await
    }
    async fn get_auth(
        &self,
        target: AuthTarget<'_>,
        overrides: Option<AuthResolutionOverrides>,
    ) -> Result<Option<AuthResult>, AuthError> {
        self.inner.get_auth(target, overrides).await
    }
    async fn login(
        &self,
        provider_id: &str,
        r#type: AuthType,
        interaction: AuthInteraction,
        options: Option<LoginOptions>,
    ) -> Result<Credential, AuthError> {
        self.inner
            .login(provider_id, r#type, interaction, options)
            .await
    }
    async fn logout(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError> {
        self.inner.logout(provider_id, options).await
    }
    fn stream(
        &self,
        model: &Model,
        context: &AiContext,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessageEventStream {
        self.inner.stream(model, context, options)
    }
    async fn complete(
        &self,
        model: &Model,
        context: &AiContext,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessage {
        self.inner.complete(model, context, options).await
    }
    fn stream_simple(
        &self,
        model: &Model,
        context: &AiContext,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessageEventStream {
        self.inner.stream_simple(model, context, options)
    }
    async fn complete_simple(
        &self,
        model: &Model,
        context: &AiContext,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessage {
        self.check(ModelsMethod::CompleteSimple);
        self.inner.complete_simple(model, context, options).await
    }
    fn stream_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessageEventStream {
        self.inner.stream_deferred(model, handle, options)
    }
    async fn fetch_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessage {
        self.inner.fetch_deferred(model, handle, options).await
    }
    async fn cancel_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredCancelOptions>,
    ) -> Result<(), AuthError> {
        self.inner.cancel_deferred(model, handle, options).await
    }
    async fn generate_images(
        &self,
        model: &ImageModel,
        context: &ImagesContext,
        options: Option<ModelsImagesOptions>,
    ) -> AssistantImages {
        self.inner.generate_images(model, context, options).await
    }
    async fn classify(
        &self,
        model: &ClassifierModel,
        context: &ClassifierContext,
        options: Option<ModelsClassifierOptions>,
    ) -> ClassifierResult {
        self.inner.classify(model, context, options).await
    }
}

impl MutableModels for ThrowingModels {
    fn set_provider(&self, provider: Provider) {
        self.inner.set_provider(provider);
    }
    fn delete_provider(&self, id: &str) {
        self.inner.delete_provider(id);
    }
    fn clear_providers(&self) {
        self.inner.clear_providers();
    }
}

type ChildTask = Task<JsonValue, JsonValue, JsonValue, ()>;

/// A task that completes with null once `gate` resolves.
fn define_child_task(gate: Deferred) -> ChildTask {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert(
        "run".to_owned(),
        Arc::new(move |_task, runtime, task_context| {
            let gate = gate.clone();
            async move {
                gate.promise.clone().await?;
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async { Ok(Some(completed(JsonValue::Null))) }.boxed()
                        }),
                        &task_context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    );
    define_task(TaskDefinition {
        name: "test.child".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases,
        abort: Arc::new(|_task, runtime, task_context| {
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async { Ok(Some(aborted_without_reason())) }.boxed()
                        }),
                        &task_context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

mod compaction_live_status {
    use super::*;

    // patched: lists a compaction from start to end, with its retry backoff in a late joiner's view: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn lists_a_compaction_from_start_to_end_with_its_retry_backoff_in_a_late_joiner_s_view() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(2.0),
            base_delay_ms: Some(60_000.0),
            ..PartialRetryPolicy::default()
        });
        let views = view_history(chat.harness.as_ref(), chat.root.id())
            .await
            .unwrap();
        chat.faux.summary(failure("overloaded"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        wait_for(
            || {
                let live = live_future(&chat);
                async move { live.await["compactions"][0].get("retry").is_some() }.boxed()
            },
            None,
        )
        .await;
        let late = chat.root.watch(&context(), None).await.unwrap();
        let compactions = late.value().docs["pi.live"].to_value()["compactions"].clone();
        late.stop().await;
        assert!(compactions[0]["retry"]["at"].is_number());
        let mut expected = json!([{
            "taskId": id,
            "trigger": "manual",
            "blocking": false,
            "attempt": 1,
            "retry": { "at": compactions[0]["retry"]["at"].clone(), "error": "overloaded" },
        }]);
        assert_eq!(compactions, expected);
        chat.harness.abort_task(id, &context()).await.unwrap();
        wait_for(
            || {
                let live = live_future(&chat);
                async move { live.await.get("compactions").is_none() }.boxed()
            },
            None,
        )
        .await;
        views.detach();
        let listed: Vec<Value> = views
            .live()
            .iter()
            .flat_map(|state| state.compactions.clone().unwrap_or_default())
            .map(|status| json_of(&status))
            .collect();
        // `attempt` is an `f64` in `CompactionStatus`, so its JSON is `1.0`.
        expected = json!({ "taskId": id, "trigger": "manual", "blocking": false, "attempt": 1.0 });
        assert_eq!(listed[0], expected);
        // An abort is not a failure.
        assert!(views.live().last().unwrap().compaction_failure.is_none());
        chat.close().await;
    }

    // patched: lists concurrent compactions in task ID order: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn lists_concurrent_compactions_in_task_id_order() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let first = deferred();
        let second = deferred();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&first)));
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&second)));
        let a = chat.root.compact(None, &context()).await.unwrap();
        let b = chat.root.compact(None, &context()).await.unwrap();
        first.promise.clone().await.unwrap();
        second.promise.clone().await.unwrap();
        let ids: Vec<Value> = live(&chat).await["compactions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|status| status["taskId"].clone())
            .collect();
        assert_eq!(ids, [json_of(&a), json_of(&b)]);
        chat.root.abort(&context(), None).await.unwrap();
        assert!(live(&chat).await.get("compactions").is_none());
        chat.close().await;
    }
}

// ─── Recovery, the inbox, and edge cases: helpers of these sections only ──

mod recovery_support {
    use super::*;

    use pi_durable::storage::sqlite::node::open_node_sqlite_storage;

    /// The SQLite storage at `path`.
    pub(super) async fn sqlite_storage(path: &str) -> Arc<dyn Storage> {
        Arc::new(
            open_node_sqlite_storage(path, Default::default())
                .await
                .expect("open SQLite storage"),
        )
    }
}

// ─── Compaction recovery ──────────────────────────────────────────────────

mod compaction_recovery {
    use super::recovery_support::sqlite_storage;
    use super::*;
    use crate::task_support::aborted;
    use std::sync::atomic::AtomicUsize;

    async fn reopen(path: &str, setup: Arc<ChatSetup>, faux: Script) -> Chat {
        let opened = open_chat(
            sqlite_storage(path).await,
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .expect("reopen");
        opened.harness.resume().expect("resume");
        Chat {
            harness: opened.harness,
            root: opened.root,
            setup,
            faux,
        }
    }

    async fn first(path: &str) -> Chat {
        let setup = Arc::new(chat_setup(RegisterFauxProviderOptions::default()));
        add_section(
            &setup.registry,
            "preamble",
            Arc::new(|_, _| async { Ok(Some("You are helpful.".to_owned())) }.boxed()),
            Some(pi_durable::harness::define::SectionOptions { tag: Some(false) }),
            None,
        );
        let faux = script(&setup);
        let opened = open_chat(
            sqlite_storage(path).await,
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .expect("open");
        {
            let mut settings = setup.settings.lock();
            settings.compaction = Some(settings_of(MANUAL).into());
            settings.retry = Some(PartialRetryPolicy {
                enabled: Some(true),
                max_retries: Some(2.0),
                base_delay_ms: Some(1.0),
                ..PartialRetryPolicy::default()
            });
        }
        opened.harness.resume().expect("resume");
        let chat = Chat {
            harness: opened.harness,
            root: opened.root,
            setup,
            faux,
        };
        history(&chat).await;
        chat
    }

    async fn usage_snapshot(chat: &Chat) -> Option<Value> {
        chat.harness
            .snapshot(
                &USAGE_DOC.erased(),
                DocArgs::owned(chat.root.id()),
                &context(),
            )
            .await
            .unwrap()
            .map(|value| value.to_value())
    }

    async fn task_state(chat: &Chat, id: TaskId) -> Value {
        json_of(
            &chat
                .harness
                .get_task(id, &context())
                .await
                .unwrap()
                .expect("a task"),
        )["state"]
            .clone()
    }

    // patched: repeats nothing after reopen once the summary is placed: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn repeats_nothing_after_reopen_once_the_summary_is_placed() {
        let (_directory, path) = sqlite_path();
        let mut chat = first(&path).await;
        chat.faux.summary(summary("SUMMARY"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        result(&chat, id).await;
        let entries = all_entries(chat.root.as_ref(), None).await.unwrap();
        let usage = usage_snapshot(&chat).await;
        chat.close().await;
        chat = reopen(&path, chat.setup.clone(), chat.faux.clone()).await;
        chat.harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(chat.faux.summary_requests().len(), 1);
        assert_eq!(
            json_of(&all_entries(chat.root.as_ref(), None).await.unwrap()),
            json_of(&entries)
        );
        assert_eq!(usage_snapshot(&chat).await, usage);
        let inspection = chat.harness.inspect(&context()).await.unwrap();
        assert_eq!(
            (inspection.tasks.len(), inspection.submissions.len()),
            (0, 0)
        );
        chat.close().await;
    }

    #[tokio::test]
    async fn fails_an_overflow_run_with_its_text_when_its_compaction_fails_after_reopen() {
        let (_directory, path) = sqlite_path();
        let mut chat = first(&path).await;
        chat.set_policy(CompactionPolicy {
            enabled: true,
            ..MANUAL
        });
        let reached = deferred::<()>();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        chat.faux.agent(failure(OVERFLOW));
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        reached.promise.clone().await.unwrap();
        let generation: TaskId =
            serde_json::from_value(live(&chat).await["run"]["taskId"].clone()).unwrap();
        assert_match_object(
            &task_state(&chat, generation).await,
            &json!({ "status": "waiting", "checkpoint": { "phase": "prepare", "overflow": OVERFLOW } }),
        );
        chat.close().await;
        chat = reopen(&path, chat.setup.clone(), chat.faux.clone()).await;
        chat.faux.summary(failure("bad request"));
        let settled = submission(&chat, submitted.id())
            .await
            .wait(&context())
            .await
            .unwrap();
        assert_match_object(
            &json_of(&settled),
            &json!({ "status": "unanswered", "reason": "model_error", "detail": OVERFLOW }),
        );
        chat.close().await;
    }

    // patched: reruns select and its hook after a crash in select: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn reruns_select_and_its_hook_after_a_crash_in_select() {
        let (_directory, path) = sqlite_path();
        let mut chat = first(&path).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let reached = deferred::<()>();
        {
            let calls = calls.clone();
            let reached = reached.clone();
            add_hooks(
                &chat.setup.registry,
                &COMPACTION_TASK,
                CompactionHooks {
                    before_compact: Some(Arc::new(move |_compaction, _api, hook_context| {
                        let calls = calls.clone();
                        let reached = reached.clone();
                        async move {
                            if calls.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
                                reached.resolve(());
                                aborted::<()>(
                                    hook_context.abort_signal().expect("a signal").clone(),
                                )
                                .await?;
                            }
                            Ok(None)
                        }
                        .boxed()
                    })),
                },
                None,
            );
        }
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        chat.close().await;
        chat = reopen(&path, chat.setup.clone(), chat.faux.clone()).await;
        chat.faux.summary(summary("SUMMARY"));
        assert_eq!(result(&chat, id).await["status"], "completed");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        chat.close().await;
    }

    // patched: resends an interrupted summarization once and counts only the answered attempt: 02-compaction-continuation: the resent summary request reads the conversation's cache, so it counts as cache reads and writes
    #[tokio::test]
    async fn resends_an_interrupted_summarization_once_and_counts_only_the_answered_attempt() {
        let (_directory, path) = sqlite_path();
        let mut chat = first(&path).await;
        let reached = deferred::<()>();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        let usage_before = usage_doc(&chat).await["models"]["faux/faux-1"].clone();
        assert_match_object(
            &task_state(&chat, id).await,
            &json!({ "checkpoint": { "phase": "summarize" } }),
        );
        chat.close().await;
        chat = reopen(&path, chat.setup.clone(), chat.faux.clone()).await;
        chat.faux.summary(summary("SUMMARY"));
        assert_eq!(result(&chat, id).await["status"], "completed");
        let requests = chat.faux.summary_requests();
        assert_eq!(requests.len(), 2);
        // `{ ...message, timestamp: expect.any(Number) }`: equal but for the timestamps, which are numbers.
        let without_timestamps = |messages: &[Message]| -> Vec<Value> {
            messages
                .iter()
                .map(|message| {
                    let mut value = json_of(message);
                    let timestamp = value
                        .as_object_mut()
                        .unwrap()
                        .remove("timestamp")
                        .expect("a timestamp");
                    assert!(timestamp.is_number(), "timestamp {timestamp}");
                    value
                })
                .collect()
        };
        let resent = without_timestamps(&requests[1].messages);
        let original: Vec<Value> = requests[0]
            .messages
            .iter()
            .map(|message| {
                let mut value = json_of(message);
                value.as_object_mut().unwrap().remove("timestamp");
                value
            })
            .collect();
        assert_eq!(resent, original);
        let usage = usage_doc(&chat).await["models"]["faux/faux-1"].clone();
        // Patch 02: the resent request continues the conversation's cached request, so its prompt tokens are cache
        // reads and writes.
        assert!(prompt_tokens(&usage) > prompt_tokens(&usage_before));
        assert_eq!(
            usage["output"].as_f64().unwrap() - usage_before["output"].as_f64().unwrap(),
            2.0
        );
        chat.close().await;
    }

    // patched: resumes a retry backoff after reopen: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn resumes_a_retry_backoff_after_reopen() {
        let (_directory, path) = sqlite_path();
        let mut chat = first(&path).await;
        let now = Arc::new(Mutex::new(chat.setup.now()));
        {
            let now = now.clone();
            chat.setup.set_now(move || *now.lock());
        }
        chat.setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(2.0),
            base_delay_ms: Some(60_000.0),
            ..PartialRetryPolicy::default()
        });
        chat.faux.summary(failure("overloaded"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        let sleeping = |chat: &Chat| {
            let harness = chat.harness.clone();
            move || {
                let harness = harness.clone();
                async move {
                    harness
                        .get_task(id, &context())
                        .await
                        .unwrap()
                        .is_some_and(|task| json_of(&task)["state"]["status"] == "sleeping")
                }
                .boxed()
            }
        };
        wait_for(sleeping(&chat), None).await;
        let until = *now.lock() + 60_000.0;
        assert_matches_js(
            &task_state(&chat, id).await,
            &json!({
                "status": "sleeping",
                "checkpoint": { "phase": "retry", "attempt": 1.0, "until": until },
                "until": until,
            }),
        );
        chat.close().await;
        // Earlier versions slept inside a running `retry` phase: reopened before its time, it sleeps again.
        {
            let database = rusqlite::Connection::open(&path).unwrap();
            database
                .execute(
                    "UPDATE tasks SET status = 'running', record = json_set(json_remove(record, '$.state.until'), '$.state.status', 'running') WHERE id = ?",
                    [json_of(&id).as_i64().unwrap()],
                )
                .unwrap();
        }
        chat = reopen(&path, chat.setup.clone(), chat.faux.clone()).await;
        wait_for(sleeping(&chat), None).await;
        assert_eq!(chat.faux.summary_requests().len(), 1);
        chat.close().await;
        *now.lock() += 120_000.0;
        chat = reopen(&path, chat.setup.clone(), chat.faux.clone()).await;
        chat.faux.summary(summary("SUMMARY"));
        assert_eq!(result(&chat, id).await["status"], "completed");
        assert_eq!(chat.faux.summary_requests().len(), 2);
        chat.close().await;
    }

    // patched: keeps a generation waiting on its blocking compaction across reopen: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn keeps_a_generation_waiting_on_its_blocking_compaction_across_reopen() {
        let (_directory, path) = sqlite_path();
        let mut chat = first(&path).await;
        let setup = chat.setup.clone();
        let reached = deferred::<()>();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        // The faux model window is 128k; this blocking threshold needs a small context window.
        chat.set_policy(CompactionPolicy {
            reserve_tokens: 128_000.0 - 700.0,
            ..BLOCKING_POLICY
        });
        let submitted = chat
            .root
            .submit(input(&text("u4", 200)), &context())
            .await
            .unwrap();
        reached.promise.clone().await.unwrap();
        chat.close().await;
        chat = reopen(&path, setup, chat.faux.clone()).await;
        chat.faux.summary(summary("SUMMARY"));
        chat.faux.agent(answer("a4"));
        let settled = submission(&chat, submitted.id())
            .await
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&settled), "done");
        assert_eq!(
            last(&kinds(chat.root.as_ref()).await, 3),
            ["pi.compaction", "pi.system", "pi.assistant"]
        );
        chat.close().await;
    }

    // patched: keeps a queued summary across reopen and places it at the next boundary: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn keeps_a_queued_summary_across_reopen_and_places_it_at_the_next_boundary() {
        let (_directory, path) = sqlite_path();
        let mut chat = first(&path).await;
        let reached = deferred::<()>();
        chat.faux
            .agent(gated(&deferred(), answer("never"), Some(&reached)));
        let submitted = chat.root.submit(input("busy"), &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        chat.faux.summary(summary("SUMMARY"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        let outcome = result(&chat, id).await;
        chat.close().await;
        chat = reopen(&path, chat.setup.clone(), chat.faux.clone()).await;
        chat.faux.agent(answer("answered"));
        let settled = submission(&chat, submitted.id())
            .await
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&settled), "done");
        let placed = submission(&chat, submission_id_of(&outcome))
            .await
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&placed), "done");
        chat.close().await;
    }
}

// ─── Compaction and the inbox ─────────────────────────────────────────────

mod compaction_and_the_inbox {
    use super::*;

    async fn queued_summary(chat: &Chat, content: &str) -> Arc<dyn Submission> {
        chat.faux.summary(summary(content));
        let id = chat.root.compact(None, &context()).await.unwrap();
        let outcome = result(chat, id).await;
        submission(chat, submission_id_of(&outcome)).await
    }

    struct Busy {
        input: Arc<dyn Submission>,
        gate: Deferred,
    }

    impl Busy {
        fn release(&self) {
            self.gate.resolve(());
        }
    }

    async fn busy(chat: &Chat, reply: AssistantMessage) -> Busy {
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        chat.faux.agent(gated(&gate, reply, Some(&reached)));
        let input = chat.root.submit(input("busy"), &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        Busy { input, gate }
    }

    // patched: places a reset queued after the summary last, and makes a summary queued after a reset stale: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_a_reset_queued_after_the_summary_last_and_makes_a_summary_queued_after_a_reset_stale()
     {
        for order in ["summary first", "reset first"] {
            let chat = open(OpenOptions::default()).await;
            history(&chat).await;
            let run = busy(&chat, answer("done")).await;
            let queued = if order == "summary first" {
                let queued = queued_summary(&chat, "SUMMARY").await;
                chat.root.reset(None, &context()).await.unwrap();
                queued
            } else {
                chat.root.reset(None, &context()).await.unwrap();
                queued_summary(&chat, "SUMMARY").await
            };
            run.release();
            run.input.wait(&context()).await.unwrap();
            let settled = queued.wait(&context()).await.unwrap();
            assert_eq!(
                status_of(&settled),
                if order == "summary first" {
                    "done"
                } else {
                    "unanswered"
                },
                "{order}"
            );
            assert_eq!(
                kinds(chat.root.as_ref()).await.last().map(String::as_str),
                Some("pi.reset")
            );
            assert_eq!(
                chat.root
                    .context(&context(), None)
                    .await
                    .unwrap()
                    .head
                    .map(|head| head.kind),
                Some("pi.reset".to_owned())
            );
            chat.close().await;
        }
    }

    // patched: places a summary left queued by a failed run at the next submission, before its input: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_a_summary_left_queued_by_a_failed_run_at_the_next_submission_before_its_input()
    {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let run = busy(&chat, failure("bad request")).await;
        let queued = queued_summary(&chat, "SUMMARY").await;
        run.release();
        assert_eq!(
            status_of(&run.input.wait(&context()).await.unwrap()),
            "unanswered"
        );
        assert_eq!(
            status_of(&queued.status(&context()).await.unwrap()),
            "queued"
        );
        turn(&chat, "again", "ok").await;
        assert_eq!(status_of(&queued.status(&context()).await.unwrap()), "done");
        let request = chat.faux.last_agent_messages();
        assert!(first_user_text(&request).contains("SUMMARY"));
        assert!(
            request
                .iter()
                .map(|message| user_text(Some(message)))
                .any(|text| text == "again")
        );
        chat.close().await;
    }

    #[tokio::test]
    async fn keeps_the_full_retry_budget_after_an_overflow_compaction() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.set_policy(CompactionPolicy {
            enabled: true,
            ..MANUAL
        });
        chat.faux.summary(summary("SUMMARY"));
        chat.faux.agent(failure("prompt is too long"));
        chat.faux.agent(failure("overloaded"));
        chat.faux.agent(failure("overloaded"));
        chat.faux.agent(answer("finally"));
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        assert_eq!(
            status_of(&submitted.wait(&context()).await.unwrap()),
            "done"
        );
        chat.close().await;
    }

    // patched: loses an application edit placed while a compaction summarizes (spec §12): 02-compaction-continuation: the summary request holds the unredacted entry as a message instead of a transcript
    #[tokio::test]
    async fn loses_an_application_edit_placed_while_a_compaction_summarizes_spec_12() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let u1 = all_entries(chat.root.as_ref(), None).await.unwrap()[0].clone();
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        let edit = json!({ "target": u1.id, "action": "replace", "messages": [user("REDACTED")] });
        let draft: SubmissionDraft = serde_json::from_value(
            json!({ "type": "write", "entry": { "kind": "app.redact", "edits": [edit] } }),
        )
        .expect("a write draft");
        chat.root.submit(draft, &context()).await.unwrap();
        gate.resolve(());
        result(&chat, id).await;
        // The summary was made from the unredacted entry, and the edit's target left the range.
        // Patch 02: the request holds the unredacted entry as a message of its own, not in a transcript.
        assert_eq!(
            first_user_text(&chat.faux.summary_requests()[0].messages),
            text("u1", 100)
        );
        let messages = chat.root.context(&context(), None).await.unwrap().messages;
        assert!(
            !messages
                .iter()
                .map(|message| user_text(Some(message)))
                .any(|text| text == "REDACTED")
        );
        chat.close().await;
    }

    // patched: appends the summary to the conversation view in place, its head on a kept entry: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn appends_the_summary_to_the_conversation_view_in_place_its_head_on_a_kept_entry() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let watch = chat.root.watch(&context(), None).await.unwrap();
        let before = watch.value().entries;
        watch
            .start(Arc::new(|_call, _context| async { Ok(()) }.boxed()))
            .unwrap();
        chat.faux.summary(summary("SUMMARY"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        result(&chat, id).await;
        {
            let watch = watch.clone();
            wait_for(
                move || {
                    watch
                        .value()
                        .entries
                        .last()
                        .is_some_and(|entry| entry.kind == "pi.compaction")
                },
                None,
            )
            .await;
        }
        // Nothing leaves the window: the summary is appended where it was written.
        let entries = watch.value().entries;
        assert_eq!(json_of(&entries[..before.len()].to_vec()), json_of(&before));
        assert_eq!(
            json_of(&entries),
            json_of(&all_entries(chat.root.as_ref(), None).await.unwrap())
        );
        let head = chat
            .root
            .context(&context(), None)
            .await
            .unwrap()
            .head
            .expect("a head");
        assert_eq!(json_of(entries.last().unwrap()), json_of(&head));
        assert!(entries.iter().any(|entry| Some(entry.id) == head.head));
        watch.stop().await;
        chat.close().await;
    }
}

// ─── Compaction edge cases ────────────────────────────────────────────────

mod compaction_edge_cases {
    use super::*;
    use crate::session_support::ControlledStorage;
    use pi_durable::types::SessionEnd;
    use std::sync::atomic::AtomicUsize;

    #[tokio::test]
    async fn keeps_the_one_compaction_limit_through_a_retry_backoff() {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        let asked = Arc::new(AtomicUsize::new(0));
        {
            let asked = asked.clone();
            before_compact(&chat, move |_| {
                asked.fetch_add(1, Ordering::SeqCst);
                Ok(Some(CompactDecision::Decline))
            });
        }
        chat.faux.agent(failure("overloaded"));
        turn(&chat, &text("u4", 200), "a4").await;
        // One blocking compaction, declined; the retried preparation, still above the threshold, started no other.
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        assert_eq!(chat.faux.agent_requests().len(), 5);
        chat.close().await;
    }

    // patched: does not start a background compaction when a manual one was admitted during preparation: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn does_not_start_a_background_compaction_when_a_manual_one_was_admitted_during_preparation()
     {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BACKGROUND_POLICY);
        let rendering = deferred::<()>();
        let release = deferred::<()>();
        let hold = Arc::new(AtomicBool::new(true));
        {
            let rendering = rendering.clone();
            let release = release.clone();
            add_section(
                &chat.setup.registry,
                "slow",
                Arc::new(move |_, _| {
                    let rendering = rendering.clone();
                    let release = release.clone();
                    let hold = hold.clone();
                    async move {
                        if hold.swap(false, Ordering::SeqCst) {
                            rendering.resolve(());
                            release.promise.clone().await?;
                        }
                        Ok(Some("slow".to_owned()))
                    }
                    .boxed()
                }),
                None,
                None,
            );
        }
        let reached = deferred::<()>();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        chat.faux.agent(answer("a4"));
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        rendering.promise.clone().await.unwrap();
        let manual = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        release.resolve(());
        assert_eq!(
            status_of(&submitted.wait(&context()).await.unwrap()),
            "done"
        );
        assert_eq!(
            compaction_tasks_of(&chat)
                .await
                .into_iter()
                .map(|task| task.id)
                .collect::<Vec<_>>(),
            vec![manual]
        );
        // A background compaction would have sent its own summarization request.
        assert_eq!(chat.faux.summary_requests().len(), 1);
        chat.harness.abort_task(manual, &context()).await.unwrap();
        chat.close().await;
    }

    // patched: starts no background compaction after a blocking one in the same generation: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn starts_no_background_compaction_after_a_blocking_one_in_the_same_generation() {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        // Blocking at 1500, background at 200: the kept part stays above the background threshold.
        chat.set_policy(CompactionPolicy {
            background_tokens: 1300.0,
            keep_recent_tokens: 400.0,
            ..BACKGROUND_POLICY
        });
        chat.faux.summary(summary("SUMMARY"));
        turn(&chat, &text("u4", 1000), "a4").await;
        assert_eq!(chat.faux.summary_requests().len(), 1);
        assert!(compaction_tasks_of(&chat).await.is_empty());
        chat.close().await;
    }

    #[tokio::test]
    async fn fails_the_run_when_its_blocking_compaction_faults_and_records_the_fault() {
        let mut setup = setup_with(1000.0);
        let models = Arc::new(ThrowingModels::new(setup.models.clone()));
        setup.models = models.clone();
        let setup = Arc::new(setup);
        let faux = script(&setup);
        let chat = open_with(OpenOptions::default(), setup, faux).await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        models.throw(ModelsMethod::CompleteSimple, "no credentials");
        let submitted = chat
            .root
            .submit(input(&text("u4", 200)), &context())
            .await
            .unwrap();
        assert_match_object(
            &json_of(&submitted.wait(&context()).await.unwrap()),
            &json!({
                "status": "unanswered",
                "reason": "model_error",
                "detail": "Compaction failed: no credentials",
            }),
        );
        models.restore();
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .contains(&"pi.compaction".to_owned())
        );
        let state = live(&chat).await;
        assert!(state.get("compactions").is_none());
        assert_match_object(
            &state["compactionFailure"],
            &json!({ "trigger": "threshold", "error": "no credentials" }),
        );
        chat.close().await;
    }

    #[tokio::test]
    async fn fails_an_overflow_run_with_its_text_when_its_compaction_is_aborted_directly_or_itself_overflows()
     {
        for how in ["abort", "overflow"] {
            let chat = open(OpenOptions::default()).await;
            history(&chat).await;
            chat.set_policy(CompactionPolicy {
                enabled: true,
                ..MANUAL
            });
            let reached = deferred::<()>();
            if how == "abort" {
                chat.faux
                    .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
            } else {
                chat.faux
                    .summary(failure("prompt is too long for the summary"));
            }
            chat.faux.agent(failure(OVERFLOW));
            let submitted = chat
                .root
                .submit(input(&text("u4", 100)), &context())
                .await
                .unwrap();
            if how == "abort" {
                reached.promise.clone().await.unwrap();
                let child = compaction_tasks_of(&chat).await[0].id;
                chat.harness.abort_task(child, &context()).await.unwrap();
            }
            assert_match_object(
                &json_of(&submitted.wait(&context()).await.unwrap()),
                &json!({ "status": "unanswered", "reason": "model_error", "detail": OVERFLOW }),
            );
            assert!(live(&chat).await.get("compactions").is_none(), "{how}");
            chat.close().await;
        }
    }

    #[tokio::test]
    async fn treats_a_length_stop_as_an_ordinary_answer_not_an_overflow() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.set_policy(CompactionPolicy {
            enabled: true,
            ..MANUAL
        });
        chat.faux.agent(faux_assistant_message(
            "cut short",
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::Length),
                error_message: Some(OVERFLOW.to_owned()),
                ..FauxAssistantMessageOptions::default()
            },
        ));
        let submitted = chat.root.submit(input("go"), &context()).await.unwrap();
        assert_eq!(
            status_of(&submitted.wait(&context()).await.unwrap()),
            "done"
        );
        assert_eq!(chat.faux.summary_requests().len(), 0);
        chat.close().await;
    }

    // patched: places a summary at once in the commit that ends its compaction: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_a_summary_at_once_in_the_commit_that_ends_its_compaction() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let views = view_history(chat.harness.as_ref(), chat.root.id())
            .await
            .unwrap();
        chat.faux.summary(summary("SUMMARY"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        result(&chat, id).await;
        views.detach();
        let states = views.live();
        let listed = states
            .iter()
            .position(|state| state.compactions.is_some())
            .expect("a view listing the compaction");
        let ended = states
            .iter()
            .enumerate()
            .position(|(index, state)| index > listed && state.compactions.is_none())
            .expect("a view after the compaction ended");
        let appended: Vec<String> = {
            let views = views.views.lock();
            let before = &views[ended - 1];
            let after = &views[ended];
            after.entries[before.entries.len()..]
                .iter()
                .map(|entry| entry.kind.clone())
                .collect()
        };
        assert_eq!(appended, ["pi.compaction"]);
        chat.close().await;
    }

    // patched: lists a background compaction in the preparation commit, with the entries it appends: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn lists_a_background_compaction_in_the_preparation_commit_with_the_entries_it_appends() {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BACKGROUND_POLICY);
        let views = view_history(chat.harness.as_ref(), chat.root.id())
            .await
            .unwrap();
        // A new section makes the preparation commit append a system entry next to the compaction's status.
        add_section(
            &chat.setup.registry,
            "extra",
            Arc::new(|_, _| async { Ok(Some("extra".to_owned())) }.boxed()),
            None,
            None,
        );
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), None));
        turn(&chat, &text("u4", 100), "a4").await;
        {
            let harness = chat.harness.clone();
            let id = chat.root.id();
            wait_for(
                move || {
                    let harness = harness.clone();
                    async move {
                        harness
                            .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
                            .await
                            .unwrap()
                            .is_some_and(|value| value.to_value().get("compactions").is_some())
                    }
                    .boxed()
                },
                None,
            )
            .await;
        }
        views.detach();
        let started = views
            .live()
            .iter()
            .position(|state| state.compactions.is_some())
            .expect("a view listing the compaction");
        let appended: Vec<String> = {
            let views = views.views.lock();
            views[started].entries[views[started - 1].entries.len()..]
                .iter()
                .map(|entry| entry.kind.clone())
                .collect()
        };
        assert_eq!(appended, ["pi.system"]);
        let task = compaction_tasks_of(&chat).await[0].id;
        chat.harness.abort_task(task, &context()).await.unwrap();
        chat.close().await;
    }

    // patched: keeps a background summary queued through a retry backoff while a blocking compaction wins: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn keeps_a_background_summary_queued_through_a_retry_backoff_while_a_blocking_compaction_wins()
     {
        let chat = open(OpenOptions {
            context_window: Some(2000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BACKGROUND_POLICY);
        chat.setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(2.0),
            base_delay_ms: Some(300.0),
            ..PartialRetryPolicy::default()
        });
        let summary_gate = deferred::<()>();
        let summary_reached = deferred::<()>();
        chat.faux.summary(gated(
            &summary_gate,
            summary("BACKGROUND"),
            Some(&summary_reached),
        ));
        chat.faux.summary(summary("BLOCKING"));
        let failed = deferred::<()>();
        {
            let failed = failed.clone();
            chat.faux.agent(step(move |_| {
                let failed = failed.clone();
                async move {
                    failed.resolve(());
                    Ok(failure("overloaded"))
                }
            }));
        }
        chat.faux.agent(answer("a4"));
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        failed.promise.clone().await.unwrap();
        summary_reached.promise.clone().await.unwrap();
        // During the backoff: the background summary queues, and the thresholds drop so the retry blocks.
        {
            let harness = chat.harness.clone();
            let id = chat.root.id();
            wait_for(
                move || {
                    let harness = harness.clone();
                    async move {
                        harness
                            .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
                            .await
                            .unwrap()
                            .is_some_and(|value| {
                                value
                                    .to_value()
                                    .get("generation")
                                    .and_then(|generation| generation.get("retry"))
                                    .is_some()
                            })
                    }
                    .boxed()
                },
                None,
            )
            .await;
        }
        let background = compaction_tasks_of(&chat).await[0].id;
        summary_gate.resolve(());
        let queued = result(&chat, background).await;
        let placed = submission(&chat, submission_id_of(&queued)).await;
        assert_eq!(
            status_of(&placed.status(&context()).await.unwrap()),
            "queued"
        );
        chat.set_policy(CompactionPolicy {
            reserve_tokens: 1500.0,
            keep_recent_tokens: 50.0,
            ..BACKGROUND_POLICY
        });
        assert_eq!(
            status_of(&submitted.wait(&context()).await.unwrap()),
            "done"
        );
        assert!(first_user_text(&chat.faux.last_agent_messages()).contains("BLOCKING"));
        assert_match_object(
            &json_of(&placed.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        chat.close().await;
    }

    // patched: summarizes the previous summary in a second compaction: 02-compaction-continuation: the summary request starts with the first summary as a message instead of a transcript
    #[tokio::test]
    async fn summarizes_the_previous_summary_in_a_second_compaction() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.faux.summary(summary("FIRST"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        result(&chat, id).await;
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        turn(&chat, &text("u5", 100), &text("a5", 100)).await;
        chat.faux.summary(summary("SECOND"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        result(&chat, id).await;
        // Patch 02: the request starts with the first summary as a message of its own, not in a transcript.
        let messages = chat.faux.summary_requests()[1].messages.clone();
        let first = first_user_text(&messages);
        assert!(
            first.starts_with("The conversation history before this point was compacted"),
            "{first}"
        );
        assert!(first.contains("FIRST"));
        assert!(
            first_user_text(&chat.root.context(&context(), None).await.unwrap().messages)
                .contains("SECOND")
        );
        chat.close().await;
    }

    // patched: leaves no usage, submission, or summary when the classifying commit fails, which fails the Harness: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn leaves_no_usage_submission_or_summary_when_the_classifying_commit_fails_which_fails_the_harness()
     {
        let storage = Arc::new(ControlledStorage::new());
        let chat = open(OpenOptions {
            storage: Some(storage.clone()),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        let before = usage_doc(&chat).await["models"]["faux/faux-1"].clone();
        let failure = plain_error("disk gone");
        {
            let storage = storage.clone();
            let failure = failure.clone();
            chat.faux.summary(step(move |_| {
                storage.fail_next_commit(failure.clone());
                async { Ok(summary("SUMMARY")) }
            }));
        }
        let id = chat.root.compact(None, &context()).await.unwrap();
        match chat.harness.closed().await {
            SessionEnd::Failed { error } => assert!(error.ptr_eq(&failure)),
            SessionEnd::Closed => panic!("expected a failed end"),
        }
        chat.close().await;
        // Nothing of the failed commit landed: the task is still live, without usage, entry, or submission.
        storage.reopen();
        assert!(
            storage
                .submission_by_request(
                    chat.root.id(),
                    &format!("compaction:{}", json_of(&id)),
                    &context()
                )
                .await
                .unwrap()
                .is_none()
        );
        let task = storage.task(id, &context()).await.unwrap().expect("a task");
        assert_ne!(json_of(&task)["state"]["status"], "terminal");
        let reopened = open_chat(storage.clone(), &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        let usage = reopened
            .harness
            .snapshot(
                &USAGE_DOC.erased(),
                DocArgs::owned(reopened.root.id()),
                &context(),
            )
            .await
            .unwrap()
            .expect("pi.usage")
            .to_value();
        assert_eq!(usage["models"]["faux/faux-1"], before);
        assert!(
            !kinds(reopened.root.as_ref())
                .await
                .contains(&"pi.compaction".to_owned())
        );
        reopened.harness.close(&context()).await.unwrap();
    }
}

mod blocking_and_manual_compaction_together {
    use super::*;

    struct BlockingRun {
        input: Arc<dyn Submission>,
        gate: Deferred,
        blocking: TaskId,
    }

    /// A run whose generation waits on a blocking compaction whose summary is held; returns the input and gate.
    async fn blocking_run(chat: &Chat) -> BlockingRun {
        history(chat).await;
        chat.set_policy(BLOCKING_POLICY);
        let gate = deferred();
        let reached = deferred();
        chat.faux
            .summary(gated(&gate, summary("BLOCKING"), Some(&reached)));
        let input = chat
            .root
            .submit(input(&text("u4", 200)), &context())
            .await
            .unwrap();
        reached.promise.clone().await.unwrap();
        let blocking = compaction_tasks_of(chat).await[0].id;
        BlockingRun {
            input,
            gate,
            blocking,
        }
    }

    // patched: places a manual summary selected before the blocking one landed; its equal cut replaces it: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_a_manual_summary_selected_before_the_blocking_one_landed_its_equal_cut_replaces_it()
     {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        let run = blocking_run(&chat).await;
        // Selected from the same context as the blocking compaction, so it cuts at the same entry.
        chat.faux.summary(summary("MANUAL"));
        let manual = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        let submission = submission(&chat, submission_id_of(&manual)).await;
        assert_eq!(
            status_of(&submission.status(&context()).await.unwrap()),
            "queued"
        );
        chat.faux.agent(answer("a4"));
        run.gate.resolve(());
        assert_eq!(
            status_of(&run.input.wait(&context()).await.unwrap()),
            "done"
        );
        // The request after the blocking compaction used its summary; the manual one landed at the final boundary.
        assert!(first_user_text(&chat.faux.last_agent_messages()).contains("BLOCKING"));
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "done"
        );
        let markers: Vec<EntryRecord> = all_entries(chat.root.as_ref(), None)
            .await
            .unwrap()
            .into_iter()
            .filter(|record| record.kind == "pi.compaction")
            .collect();
        assert_eq!(markers.len(), 2);
        assert_eq!(markers[1].head, markers[0].head);
        let messages = chat.root.context(&context(), None).await.unwrap().messages;
        assert!(first_user_text(&messages).contains("MANUAL"));
        assert!(
            !messages
                .iter()
                .any(|message| user_text(Some(message)).contains("BLOCKING"))
        );
        chat.close().await;
    }

    // patched: finds nothing to compact for a manual compaction selected after the blocking summary landed: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn finds_nothing_to_compact_for_a_manual_compaction_selected_after_the_blocking_summary_landed()
     {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        let run = blocking_run(&chat).await;
        let answer_gate = deferred();
        let answer_reached = deferred();
        chat.faux
            .agent(gated(&answer_gate, answer("a4"), Some(&answer_reached)));
        run.gate.resolve(());
        answer_reached.promise.clone().await.unwrap();
        assert_eq!(
            result(&chat, chat.root.compact(None, &context()).await.unwrap()).await,
            json!({ "status": "completed", "result": {} })
        );
        assert_eq!(chat.faux.summary_requests().len(), 1);
        answer_gate.resolve(());
        assert_eq!(
            status_of(&run.input.wait(&context()).await.unwrap()),
            "done"
        );
        chat.close().await;
    }

    // patched: aborts the run and both compactions on Esc and appends nothing: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn aborts_the_run_and_both_compactions_on_esc_and_appends_nothing() {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        let run = blocking_run(&chat).await;
        let manual_reached = deferred();
        chat.faux
            .summary(gated(&deferred(), summary("MANUAL"), Some(&manual_reached)));
        let manual = chat.root.compact(None, &context()).await.unwrap();
        manual_reached.promise.clone().await.unwrap();
        let blocking: Vec<Value> = live(&chat).await["compactions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|status| status["blocking"].clone())
            .collect();
        assert_eq!(blocking, [json!(true), json!(false)]);
        chat.root.abort(&context(), None).await.unwrap();
        assert_match_object(
            &json_of(&run.input.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert_eq!(result(&chat, run.blocking).await["status"], "aborted");
        assert_eq!(result(&chat, manual).await["status"], "aborted");
        assert!(live(&chat).await.get("compactions").is_none());
        assert!(live(&chat).await.get("run").is_none());
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .iter()
                .any(|kind| kind == "pi.compaction")
        );
        assert!(
            chat.harness
                .inspect(&context())
                .await
                .unwrap()
                .submissions
                .is_empty()
        );
        chat.close().await;
    }

    // patched: places a summary that survived Esc at the next submission, before its input: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn places_a_summary_that_survived_esc_at_the_next_submission_before_its_input() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let reached = deferred();
        chat.faux
            .agent(gated(&deferred(), answer("never"), Some(&reached)));
        let busy = chat.root.submit(input("busy"), &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        chat.faux.summary(summary("SUMMARY"));
        let outcome = result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        let submission = submission(&chat, submission_id_of(&outcome)).await;
        chat.root.abort(&context(), None).await.unwrap();
        assert_match_object(
            &json_of(&busy.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert_eq!(
            status_of(&submission.status(&context()).await.unwrap()),
            "queued"
        );
        turn(&chat, "u5", "a5").await;
        assert_eq!(
            status_of(&submission.status(&context()).await.unwrap()),
            "done"
        );
        let request = chat.faux.last_agent_messages();
        assert!(first_user_text(&request).contains("SUMMARY"));
        assert!(
            request
                .iter()
                .any(|message| user_text(Some(message)) == "u5")
        );
        let entries = all_entries(chat.root.as_ref(), None).await.unwrap();
        let tail: Vec<String> = entries[entries.len() - 4..]
            .iter()
            .map(|record| record.kind.clone())
            .collect();
        assert_eq!(
            tail,
            ["pi.compaction", "pi.user", "pi.system", "pi.assistant"]
        );
        chat.close().await;
    }
}

// ─── Helpers of the parts from "compaction pinning, silent overflow, and late policy changes" on ──────────

/// `{ ...base, ...extra }` of compaction settings.
fn spread_settings(base: &CompactionSettings, extra: Value) -> CompactionSettings {
    let mut merged = json_of(base);
    let (Value::Object(merged_fields), Value::Object(extra_fields)) = (&mut merged, extra) else {
        panic!("settings are objects");
    };
    merged_fields.extend(extra_fields);
    serde_json::from_value(merged).expect("compaction settings")
}

/// Compaction settings from their JSON.
fn compaction_settings(value: Value) -> CompactionSettings {
    serde_json::from_value(value).expect("compaction settings")
}

/// `chat.setup.settings.compaction = settings`.
fn set_compaction(chat: &Chat, settings: CompactionSettings) {
    chat.setup.settings.lock().compaction = Some(settings.into());
}

/// `chat.root.configure({ compaction }, context)`.
async fn configure_compaction(
    chat: &Chat,
    compaction: Option<CompactionSettings>,
) -> Result<(), AbortReason> {
    chat.root
        .configure(
            AgentChange {
                compaction: Some(compaction),
                ..AgentChange::default()
            },
            &context(),
        )
        .await
}

/// `summaryRequests[index].options?.maxTokens`.
fn summary_max_tokens(chat: &Chat, index: usize) -> Option<f64> {
    chat.faux.summary_requests()[index]
        .options
        .as_ref()
        .and_then(|options| options.base.max_tokens)
}

mod compaction_pinning_silent_overflow_and_late_policy_changes {
    use super::*;
    use pi_durable::harness::types::ModelRef;

    // patched: keeps the pinned model through a retry and advances the live attempt: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn keeps_the_pinned_model_through_a_retry_and_advances_the_live_attempt() {
        let setup = Arc::new(chat_setup(RegisterFauxProviderOptions {
            models: Some(vec![
                FauxModelDefinition {
                    context_window: Some(100_000.0),
                    max_tokens: Some(900.0),
                    ..FauxModelDefinition::new("faux-1")
                },
                FauxModelDefinition {
                    context_window: Some(100_000.0),
                    max_tokens: Some(900.0),
                    ..FauxModelDefinition::new("faux-2")
                },
            ]),
            ..RegisterFauxProviderOptions::default()
        }));
        let faux = script(&setup);
        let chat = open_with(OpenOptions::default(), setup, faux).await;
        history(&chat).await;
        let attempt: Arc<Mutex<Option<Value>>> = Arc::default();
        {
            let root = chat.root.clone();
            chat.faux.summary(step(move |_request| {
                let root = root.clone();
                async move {
                    // Switched during the attempt: the retry still uses the pinned model.
                    root.configure(
                        AgentChange {
                            model: Some(Some(ModelRef::new("faux", "faux-2"))),
                            ..AgentChange::default()
                        },
                        &context(),
                    )
                    .await
                    .unwrap();
                    Ok(failure("overloaded"))
                }
            }));
        }
        {
            let harness = chat.harness.clone();
            let id = chat.root.id();
            let attempt = attempt.clone();
            chat.faux.summary(step(move |_request| {
                let harness = harness.clone();
                let attempt = attempt.clone();
                async move {
                    let live = harness
                        .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
                        .await
                        .unwrap()
                        .map_or_else(|| json!({}), |value| value.to_value());
                    *attempt.lock() = live["compactions"][0].get("attempt").cloned();
                    Ok(summary("SUMMARY"))
                }
            }));
        }
        let id = chat.root.compact(None, &context()).await.unwrap();
        assert_eq!(result(&chat, id).await["status"], "completed");
        assert_eq!(
            chat.faux
                .summary_requests()
                .iter()
                .map(|request| request.model.clone())
                .collect::<Vec<_>>(),
            ["faux-1", "faux-1"]
        );
        assert_eq!(*attempt.lock(), Some(json!(2)));
        let usage = usage_doc(&chat).await;
        let keys: Vec<&String> = usage["models"].as_object().unwrap().keys().collect();
        assert_eq!(keys, ["faux/faux-1"]);
        chat.close().await;
    }

    // patched: shows a late joiner a compaction that is summarizing: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn shows_a_late_joiner_a_compaction_that_is_summarizing() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let reached = deferred::<()>();
        chat.faux
            .summary(gated(&deferred(), summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        let watch = chat.root.watch(&context(), None).await.unwrap();
        assert_eq!(
            watch.value().docs["pi.live"].to_value()["compactions"],
            json!([{ "taskId": id, "trigger": "manual", "blocking": false, "attempt": 1 }])
        );
        watch.stop().await;
        chat.harness.abort_task(id, &context()).await.unwrap();
        chat.close().await;
    }

    /// `treats silent overflow as an ordinary answer: ${name}`.
    async fn treats_silent_overflow_as_an_ordinary_answer(response: AssistantMessage) {
        let chat = open(OpenOptions {
            context_window: Some(300.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        // Thresholds out of reach, so only overflow classification could compact.
        set_compaction(
            &chat,
            compaction_settings(json!({
                "enabled": true,
                "reserveTokens": -100_000,
                "keepRecentTokens": 150,
                "backgroundTokens": 0,
            })),
        );
        chat.faux.agent(response);
        let submission = chat.root.submit(input("go"), &context()).await.unwrap();
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "done"
        );
        let entries = all_entries(chat.root.as_ref(), None).await.unwrap();
        let last = entries.last().unwrap();
        let Some(Message::Assistant(message)) = last.model.as_ref().unwrap().first() else {
            panic!("an assistant message");
        };
        assert!(
            message.usage.input >= 300.0,
            "input {}",
            message.usage.input
        );
        assert_eq!(chat.faux.summary_requests().len(), 0);
        chat.close().await;
    }

    #[tokio::test]
    async fn treats_silent_overflow_as_an_ordinary_answer_a_stop_whose_input_exceeds_the_window() {
        treats_silent_overflow_as_an_ordinary_answer(answer("fine")).await;
    }

    #[tokio::test]
    async fn treats_silent_overflow_as_an_ordinary_answer_a_length_stop_that_fills_the_window_without_output()
     {
        treats_silent_overflow_as_an_ordinary_answer(faux_assistant_message(
            "",
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::Length),
                ..FauxAssistantMessageOptions::default()
            },
        ))
        .await;
    }

    #[tokio::test]
    async fn sends_the_request_when_a_blocking_compaction_finds_nothing_under_a_policy_changed_after_preparation()
     {
        let chat = open(OpenOptions {
            context_window: Some(1000.0),
            ..OpenOptions::default()
        })
        .await;
        history(&chat).await;
        chat.set_policy(BLOCKING_POLICY);
        let changed = Arc::new(AtomicBool::new(false));
        {
            let settings = chat.setup.settings.clone();
            add_section(
                &chat.setup.registry,
                "policy",
                Arc::new(move |_, _| {
                    // Rendering runs after preparation read the policy; the compaction reads this one.
                    if !changed.swap(true, Ordering::SeqCst) {
                        settings.lock().compaction = Some(
                            spread_settings(
                                &settings_of(BLOCKING_POLICY),
                                json!({ "keepRecentTokens": 100_000 }),
                            )
                            .into(),
                        );
                    }
                    async { Ok(Some("p".to_owned())) }.boxed()
                }),
                None,
                None,
            );
        }
        turn(&chat, &text("u4", 200), "a4").await;
        let compactions: Vec<_> = chat
            .harness
            .inspect(&context())
            .await
            .unwrap()
            .tasks
            .into_iter()
            .filter(|task| task.record.kind == "pi.compaction")
            .collect();
        assert!(compactions.is_empty(), "{compactions:?}");
        assert_eq!(chat.faux.summary_requests().len(), 0);
        assert!(
            !kinds(chat.root.as_ref())
                .await
                .contains(&"pi.compaction".to_owned())
        );
        chat.close().await;
    }
}

mod blocked_compaction {
    use super::*;
    use pi_durable::harness::scheduler::BlockedReason;
    use pi_durable::harness::types::TaskInspectionState;
    use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
    use pi_durable::types::{CreatableTask, TaskOptions, TaskOwnership};

    /// `{ definition: { ...CompactionTask.definition, version: 2 } }`.
    struct Newer;

    impl CreatableTask for Newer {
        fn name(&self) -> &str {
            COMPACTION_TASK.name()
        }

        fn version(&self) -> u32 {
            2
        }

        fn initial_json(&self, input: &Value) -> Result<Value, AbortReason> {
            COMPACTION_TASK.initial_json(input)
        }
    }

    async fn sqlite(path: &str) -> Arc<dyn Storage> {
        Arc::new(
            open_node_sqlite_storage(std::path::Path::new(path), Default::default())
                .await
                .expect("the storage opens"),
        )
    }

    #[tokio::test]
    async fn survives_reopen_blocked_and_is_orphaned_on_abort_with_its_status_removed() {
        let (_directory, path) = sqlite_path();
        let setup = Arc::new(chat_setup(RegisterFauxProviderOptions::default()));
        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        // A compaction stored by a newer version than this process registers, for example after a downgrade.
        let root_id = opened.root.id();
        let id = opened
            .root
            .commit(
                Box::new(move |tx| {
                    async move {
                        let task_id = tx
                            .create_task(
                                &Newer,
                                json!({ "reason": "manual" }),
                                TaskOptions::new(TaskOwnership::Conversation),
                            )
                            .await?;
                        let live = tx.doc(&LIVE_DOC.erased(), DocArgs::owned(root_id), None).await?;
                        live.set(
                            "compactions",
                            chord::delta::Json::from(json!([
                                { "taskId": task_id, "trigger": "manual", "blocking": false, "attempt": 1 }
                            ])),
                        )
                        .map_err(AbortReason::error)?;
                        Ok(Box::new(task_id) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let id: TaskId = pi_durable::harness::types::downcast_commit(id).unwrap();
        opened.harness.close(&context()).await.unwrap();
        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        let faux = script(&setup);
        let chat = Chat {
            harness: opened.harness,
            root: opened.root,
            setup,
            faux,
        };
        let inspection = chat.harness.inspect(&context()).await.unwrap();
        let state = &inspection
            .tasks
            .iter()
            .find(|task| task.record.id == id)
            .expect("the compaction")
            .state;
        assert!(
            matches!(
                state,
                TaskInspectionState::Blocked {
                    reason: BlockedReason::TaskTooOld,
                    error: None
                }
            ),
            "{state:?}"
        );
        chat.harness.abort_task(id, &context()).await.unwrap();
        assert_eq!(
            result(&chat, id).await,
            json!({ "status": "orphaned", "reason": "task_too_old" })
        );
        assert_eq!(live(&chat).await.get("compactions"), None);
        assert_eq!(
            live(&chat).await["compactionFailure"],
            json!({ "taskId": id, "trigger": "manual", "error": "task_too_old" })
        );
        chat.close().await;
    }
}

mod context_contributions {
    use super::*;
    use pi_durable::types::{EntryDraft, EntryId};

    fn draft(value: Value) -> EntryDraft {
        serde_json::from_value(value).expect("an entry draft")
    }

    // patched: apply edits carried by an older head marker in the range: 02-compaction-continuation: the summary request holds the contributions as messages and quotes the kept one
    #[tokio::test]
    async fn apply_edits_carried_by_an_older_head_marker_in_the_range() {
        let chat = open(OpenOptions::default()).await;
        let root_id = chat.root.id();
        let ids = chat
            .root
            .commit(
                Box::new(move |tx| {
                    async move {
                        let a = tx
                            .append_entry(
                                root_id,
                                draft(json!({ "kind": "app.note", "model": [user("a")] })),
                            )
                            .await?;
                        let b = tx
                            .append_entry(
                                root_id,
                                draft(json!({ "kind": "app.note", "model": [user("b")] })),
                            )
                            .await?;
                        // An older marker that omits b, then a newer one whose range still contains the older marker.
                        tx.append_entry(
                            root_id,
                            draft(json!({
                                "kind": "app.head",
                                "head": a.id,
                                "edits": [{ "target": b.id, "action": "omit" }],
                            })),
                        )
                        .await?;
                        let c = tx
                            .append_entry(
                                root_id,
                                draft(json!({ "kind": "app.note", "model": [user("c")] })),
                            )
                            .await?;
                        tx.append_entry(
                            root_id,
                            draft(
                                json!({ "kind": "app.head", "head": a.id, "model": [user("H")] }),
                            ),
                        )
                        .await?;
                        Ok(Box::new([a.id, b.id, c.id]) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let ids: [EntryId; 3] = pi_durable::harness::types::downcast_commit(ids).unwrap();
        let view = chat.root.context(&context(), None).await.unwrap();
        assert_eq!(
            view.entries[1..]
                .iter()
                .map(|record| record.id)
                .collect::<Vec<_>>(),
            ids
        );
        assert_eq!(
            view.contributions
                .iter()
                .map(|messages| messages
                    .iter()
                    .map(|message| user_text(Some(message)))
                    .collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            vec![
                vec!["H".to_owned()],
                vec!["a".to_owned()],
                vec![],
                vec!["c".to_owned()]
            ]
        );
        assert_eq!(
            view.messages
                .iter()
                .map(|message| user_text(Some(message)))
                .collect::<Vec<_>>(),
            ["H", "a", "c"]
        );
        // The summarizer sees the same contributions: the omitted entry stays out.
        set_compaction(
            &chat,
            spread_settings(&settings_of(MANUAL), json!({ "keepRecentTokens": 1 })),
        );
        chat.faux.summary(summary("SUMMARY"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        result(&chat, id).await;
        // Patch 02: the request holds the same contributions as messages, and its prompt quotes the kept one.
        let request = chat.faux.summary_requests()[0].messages.clone();
        assert_eq!(
            request[..request.len() - 1]
                .iter()
                .map(|message| user_text(Some(message)))
                .collect::<Vec<_>>(),
            vec!["H", "a", "c"]
        );
        let prompt = user_text(request.last());
        assert!(prompt.contains("<kept>\n[User]: c\n</kept>"), "{prompt}");
        chat.close().await;
    }
}

// #10942: per-model compaction settings.
mod per_model_compaction_overrides {
    use super::*;

    // patched: applies the current model's override to the blocking threshold: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn applies_the_current_model_s_override_to_the_blocking_threshold() {
        for key in ["faux/faux-1", "faux/other"] {
            let chat = open(OpenOptions {
                context_window: Some(1000.0),
                ..OpenOptions::default()
            })
            .await;
            history(&chat).await;
            // Harness-wide: blocking only above the full window; the override for faux-1 blocks above 700.
            set_compaction(
                &chat,
                spread_settings(
                    &settings_of(BLOCKING_POLICY),
                    json!({ "reserveTokens": 0, "modelOverrides": { key: { "reserveTokens": 300 } } }),
                ),
            );
            chat.faux.summary(summary("SUMMARY"));
            turn(&chat, &text("u4", 200), "a4").await;
            assert_eq!(
                chat.faux.summary_requests().len(),
                usize::from(key == "faux/faux-1"),
                "{key}"
            );
            chat.close().await;
        }
    }

    #[tokio::test]
    async fn applies_the_request_model_s_override_on_a_context_overflow() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        set_compaction(
            &chat,
            spread_settings(
                &settings_of(MANUAL),
                json!({ "modelOverrides": { "faux/faux-1": { "enabled": true } } }),
            ),
        );
        chat.faux.summary(summary("SUMMARY"));
        chat.faux.agent(failure(OVERFLOW));
        chat.faux.agent(answer("fits"));
        let submission = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "done"
        );
        assert_eq!(chat.faux.summary_requests().len(), 1);
        chat.close().await;
    }

    // patched: applies the model's override when a compaction selects and sizes its summary: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn applies_the_model_s_override_when_a_compaction_selects_and_sizes_its_summary() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        set_compaction(
            &chat,
            spread_settings(
                &settings_of(MANUAL),
                json!({
                    "keepRecentTokens": 100_000,
                    "modelOverrides": { "faux/faux-1": { "keepRecentTokens": 150, "reserveTokens": 500 } },
                }),
            ),
        );
        chat.faux.summary(summary("SUMMARY"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        assert_eq!(result(&chat, id).await["status"], "completed");
        // 0.8 * 500 from the override, below the model's 900.
        assert_eq!(summary_max_tokens(&chat, 0), Some(400.0));
        let messages = chat.root.context(&context(), None).await.unwrap().messages;
        assert_eq!(
            messages[1..]
                .iter()
                .map(|message| user_text(Some(message)))
                .collect::<Vec<_>>(),
            [text("u3", 100), text("a3", 100)]
        );
        chat.close().await;
    }
}

// #11771: per-conversation compaction settings.
mod per_conversation_compaction_settings {
    use super::*;
    use pi_durable::harness::agent::{AGENT_DOC, RangeError};

    // patched: resolves model-specific over general, and the conversation over the harness at the same level: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn resolves_model_specific_over_general_and_the_conversation_over_the_harness_at_the_same_level()
     {
        // The summary's maxTokens is 0.8 * the resolved reserveTokens, below the model's 900.
        let cases = [
            (json!({}), json!({ "reserveTokens": 500 }), 400.0),
            (
                json!({ "modelOverrides": { "faux/faux-1": { "reserveTokens": 250 } } }),
                json!({ "reserveTokens": 500 }),
                200.0,
            ),
            (
                json!({ "modelOverrides": { "faux/faux-1": { "reserveTokens": 250 } } }),
                json!({ "reserveTokens": 500, "modelOverrides": { "faux/faux-1": { "reserveTokens": 125 } } }),
                100.0,
            ),
            (
                json!({}),
                json!({ "reserveTokens": 500, "modelOverrides": { "faux/other": { "reserveTokens": 125 } } }),
                400.0,
            ),
        ];
        for (harness, conversation, max_tokens) in cases {
            let chat = open(OpenOptions::default()).await;
            history(&chat).await;
            set_compaction(&chat, spread_settings(&settings_of(MANUAL), harness));
            configure_compaction(&chat, Some(compaction_settings(conversation)))
                .await
                .unwrap();
            chat.faux.summary(summary("SUMMARY"));
            let id = chat.root.compact(None, &context()).await.unwrap();
            assert_eq!(result(&chat, id).await["status"], "completed");
            assert_eq!(summary_max_tokens(&chat, 0), Some(max_tokens));
            chat.close().await;
        }
    }

    // patched: lets the conversation's enabled: false beat the harness's model override, and its own model override beat that: 02-compaction-continuation: the summary request continues the conversation's request, which the scripted model tells from a turn by its last message
    #[tokio::test]
    async fn lets_the_conversation_s_enabled_false_beat_the_harness_s_model_override_and_its_own_model_override_beat_that()
     {
        let harness = spread_settings(
            &settings_of(BLOCKING_POLICY),
            json!({
                "reserveTokens": 0,
                "modelOverrides": { "faux/faux-1": { "enabled": true, "reserveTokens": 300 } },
            }),
        );
        let cases = [
            (None, 1),
            (Some(json!({ "enabled": false })), 0),
            (
                Some(
                    json!({ "enabled": false, "modelOverrides": { "faux/faux-1": { "enabled": true } } }),
                ),
                1,
            ),
        ];
        for (conversation, summaries) in cases {
            let chat = open(OpenOptions {
                context_window: Some(1000.0),
                ..OpenOptions::default()
            })
            .await;
            history(&chat).await;
            set_compaction(&chat, harness.clone());
            configure_compaction(&chat, conversation.map(compaction_settings))
                .await
                .unwrap();
            chat.faux.summary(summary("SUMMARY"));
            turn(&chat, &text("u4", 200), "a4").await;
            assert_eq!(chat.faux.summary_requests().len(), summaries);
            chat.close().await;
        }
    }

    #[tokio::test]
    async fn skips_overflow_compaction_when_the_conversation_turns_compaction_off() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        set_compaction(
            &chat,
            spread_settings(&settings_of(MANUAL), json!({ "enabled": true })),
        );
        configure_compaction(
            &chat,
            Some(compaction_settings(json!({ "enabled": false }))),
        )
        .await
        .unwrap();
        chat.faux.agent(failure(OVERFLOW));
        let submission = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "unanswered"
        );
        assert_eq!(chat.faux.summary_requests().len(), 0);
        chat.close().await;
    }

    #[tokio::test]
    async fn drops_undefined_fields_rejects_token_counts_that_are_not_integers_0_or_more_and_clears_on_null()
     {
        let chat = open(OpenOptions::default()).await;
        let settings = CompactionSettings {
            keep_recent_tokens: Some(0.0),
            enabled: None,
            ..compaction_settings(
                json!({ "modelOverrides": { "faux/faux-1": { "reserveTokens": 10 } } }),
            )
        };
        configure_compaction(&chat, Some(settings)).await.unwrap();
        let stored = async || {
            chat.harness
                .snapshot(
                    &AGENT_DOC.erased(),
                    DocArgs::owned(chat.root.id()),
                    &context(),
                )
                .await
                .unwrap()
                .and_then(|value| value.to_value().get("compaction").cloned())
        };
        let expected = json!({ "keepRecentTokens": 0, "modelOverrides": { "faux/faux-1": { "reserveTokens": 10 } } });
        assert_eq!(stored().await, Some(expected.clone()));
        for bad in [
            json!({ "reserveTokens": -1 }),
            json!({ "modelOverrides": { "faux/faux-1": { "backgroundTokens": 1.5 } } }),
        ] {
            let error = configure_compaction(&chat, Some(compaction_settings(bad.clone())))
                .await
                .expect_err("a rejected change");
            assert!(
                error.downcast_ref::<RangeError>().is_some(),
                "{bad}: {error:?}"
            );
        }
        // A rejected change leaves the stored settings as they were.
        assert_eq!(stored().await, Some(expected));
        configure_compaction(&chat, None).await.unwrap();
        assert_eq!(stored().await, None);
        chat.close().await;
    }
}

mod pi_live_migrations {
    use super::*;
    use chord::delta::Json;
    use pi_durable::documents::define_doc;
    use pi_durable::session::session::create_session;
    use pi_durable::types::{
        CommonDocDefinition, ConversationId, ConversationOwnership, DocDefinition, DocumentAddress,
        DocumentFork, DocumentHistory, DocumentPoint, DocumentReader as _, DocumentScope,
        DocumentSemantics, JsonObject, Tx,
    };

    /// `pi.live` as version `version` wrote it.
    fn live_at(version: u32) -> pi_durable::documents::AnyDocToken {
        define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                kind: "pi.live".to_owned(),
                version,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
            initial: Arc::new(|| Ok(Json::from(json!({})))),
            _value: std::marker::PhantomData,
        })
        .unwrap()
        .erased()
    }

    /// Set the fields of `values` on the document `token` of the conversation.
    async fn set_fields(
        tx: &dyn Tx,
        token: &pi_durable::documents::AnyDocToken,
        conversation_id: ConversationId,
        values: Value,
    ) -> Result<(), AbortReason> {
        let draft = tx.doc(token, DocArgs::owned(conversation_id), None).await?;
        for (key, value) in values.as_object().expect("fields") {
            draft
                .set(key.as_str(), Json::from(value.clone()))
                .map_err(AbortReason::error)?;
        }
        Ok(())
    }

    async fn create(session: &pi_durable::session::session::SessionImpl) -> ConversationId {
        session
            .commit(
                Box::new(|tx: &dyn Tx| {
                    async move {
                        Ok(tx
                            .create_conversation(ConversationOwnership::Ownerless)
                            .await?
                            .id)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap()
    }

    async fn read(
        session: &pi_durable::session::session::SessionImpl,
        conversation_id: ConversationId,
    ) -> Option<Value> {
        session
            .snapshot(
                &LIVE_DOC.erased(),
                DocArgs::owned(conversation_id),
                &context(),
            )
            .await
            .unwrap()
            .map(|value| value.to_value())
    }

    #[tokio::test]
    async fn reads_a_version_1_value_with_each_compaction_s_reason_as_trigger_and_stores_it_migrated_on_its_next_write()
     {
        let storage = Arc::new(MemoryStorage::new());
        let session = create_session(storage.clone(), None);
        // `pi.live` as version 1 wrote it.
        let live_v1 = live_at(1);
        let conversation_id = create(&session).await;
        session
            .commit(
                Box::new(move |tx: &dyn Tx| {
                    async move {
                        set_fields(
                            tx,
                            &live_v1,
                            conversation_id,
                            json!({
                                "run": { "taskId": 9, "inputs": [4] },
                                "compactions": [{ "taskId": 7, "reason": "threshold", "blocking": true, "attempt": 2 }],
                                "compactionFailure": { "taskId": 5, "reason": "manual", "error": "no model" },
                            }),
                        )
                        .await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        // The version 2 token reloads the stored value and migrates it.
        let stored = async || {
            let record = storage
                .find_document(
                    &DocumentAddress {
                        kind: "pi.live".to_owned(),
                        scope: DocumentScope::Conversation { conversation_id },
                        key: None,
                    },
                    DocumentPoint::Current,
                    &context(),
                )
                .await
                .unwrap()
                .unwrap();
            let document = storage
                .document(record.id, DocumentPoint::Current, &context())
                .await
                .unwrap()
                .unwrap();
            json!({ "version": document.version, "value": document.value.to_value() })
        };
        let migrated = json!({
            // A run in flight across the upgrade counts its turns from 0 (#11043).
            "run": { "taskId": 9, "inputs": [4], "turns": 0 },
            "compactions": [{ "taskId": 7, "trigger": "threshold", "blocking": true, "attempt": 2 }],
            "compactionFailure": { "taskId": 5, "trigger": "manual", "error": "no model" },
        });
        let value = read(&session, conversation_id).await.unwrap();
        assert_eq!(value, migrated);
        assert_eq!(
            value["compactions"][0]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            ["taskId", "trigger", "blocking", "attempt"]
        );
        // A read migrates in memory only: Storage keeps the version 1 value.
        assert_match_object(
            &stored().await,
            &json!({
                "version": 1,
                "value": { "compactions": [{ "reason": "threshold" }], "compactionFailure": { "reason": "manual" } },
            }),
        );
        session
            .commit(
                Box::new(move |tx: &dyn Tx| {
                    async move {
                        let live = tx
                            .doc(&LIVE_DOC.erased(), DocArgs::owned(conversation_id), None)
                            .await?;
                        live.at("compactions")
                            .and_then(|compactions| compactions.at(0))
                            .and_then(|compaction| compaction.set("attempt", Json::from(json!(3))))
                            .map_err(AbortReason::error)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_match_object(
            &stored().await,
            &json!({
                "version": 3,
                "value": {
                    "compactions": [{ "trigger": "threshold", "attempt": 3 }],
                    "compactionFailure": { "trigger": "manual" },
                },
            }),
        );
        session.close(&context()).await.unwrap();
    }

    // #11043: an unreleased build stored version 2 without `run.turns`; a run in flight then counted NaN turns.
    #[tokio::test]
    async fn gives_a_version_2_run_without_turns_a_count_of_0() {
        let storage = Arc::new(MemoryStorage::new());
        let session = create_session(storage.clone(), None);
        let live_v2 = live_at(2);
        let conversation_id = create(&session).await;
        {
            let live_v2 = live_v2.clone();
            session
                .commit(
                    Box::new(move |tx: &dyn Tx| {
                        async move {
                            set_fields(
                                tx,
                                &live_v2,
                                conversation_id,
                                json!({
                                    "run": { "taskId": 9, "inputs": [4] },
                                    "compactions": [{ "taskId": 7, "trigger": "threshold", "blocking": true, "attempt": 2 }],
                                }),
                            )
                            .await
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await
                .unwrap();
        }
        assert_eq!(
            read(&session, conversation_id).await,
            Some(json!({
                "run": { "taskId": 9, "inputs": [4], "turns": 0 },
                "compactions": [{ "taskId": 7, "trigger": "threshold", "blocking": true, "attempt": 2 }],
            }))
        );
        // A version 2 run that has a count keeps it.
        session
            .commit(
                Box::new(move |tx: &dyn Tx| {
                    async move {
                        set_fields(
                            tx,
                            &live_v2,
                            conversation_id,
                            json!({ "run": { "taskId": 9, "inputs": [4], "turns": 3 } }),
                        )
                        .await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            read(&session, conversation_id).await.unwrap()["run"]["turns"],
            json!(3)
        );
        session.close(&context()).await.unwrap();
    }
}

/// The app's patch change 4, cache-retention (patches/README.md): a compaction pins the conversation's stream options,
/// with its own `cacheRetention` over the harness's. Not an upstream case. Change 2 sends the summary request as a
/// continuation of the conversation's request, so it reads the cache with the conversation's retention too.
mod app_cache_retention {
    use super::*;

    #[tokio::test]
    async fn a_compaction_pins_the_conversation_s_cache_retention() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.root
            .configure(
                AgentChange {
                    cache_retention: Some(Some(CacheRetention::Long)),
                    ..AgentChange::default()
                },
                &context(),
            )
            .await
            .unwrap();
        let reached = deferred::<()>();
        let gate = deferred::<()>();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        let task = json_of(
            &chat
                .harness
                .get_task(id, &context())
                .await
                .unwrap()
                .expect("a task"),
        );
        // The harness's stream options here set `cacheRetention: "none"`.
        assert_match_object(
            &task["state"],
            &json!({
                "checkpoint": { "phase": "summarize", "streamOptions": { "cacheRetention": "long" } },
            }),
        );
        gate.resolve(());
        assert_eq!(result(&chat, id).await["status"], "completed");
        let request = chat.faux.summary_requests()[0].clone();
        assert_eq!(
            request.options.as_ref().unwrap().base.cache_retention,
            Some(CacheRetention::Long)
        );
        chat.close().await;
    }
}

/// The app's patch change 2, compaction-continuation (patches/README.md): a summary request continues the
/// conversation's request, an overflow's reads a transcript, the settings' `instructions` and `summaryNote`, and the
/// `startedAt` and `durationMs` it records. Not upstream cases. The first test is the app's own
/// (`server/test/compaction.ts` in the agent app, "a conversation past the limit compacts once from its cached prompt");
/// the others were checked against the patched TypeScript with the same steps.
mod app_compaction_continuation {
    use super::*;
    use pi_ai::types::{TextContent, UserMessage};
    use pi_durable::harness::generation::GENERATION_TASK;
    use pi_durable::harness::types::{
        BeforeRequest, GenerationHooks, HarnessCompactionSettings, RequestMessages, Summarized,
    };

    const AS_SENT: &str = " (as sent)";
    const PREFIX: &str = "The conversation history before this point was compacted into the following summary:\n\n<summary>\n";

    /// A `beforeRequest` hook that adds a text block to every user message, as the app's test does.
    fn marks_what_it_sends(chat: &Chat) {
        add_hooks(
            &chat.setup.registry,
            &GENERATION_TASK,
            GenerationHooks {
                before_request: Some(Arc::new(move |request: BeforeRequest, _, _| {
                    let messages = request
                        .messages
                        .into_iter()
                        .map(|message| match message {
                            Message::User(user) => {
                                let mut blocks = match user.content {
                                    UserMessageContent::Text(text) => {
                                        vec![TextOrImageContent::Text(TextContent::new(text))]
                                    }
                                    UserMessageContent::Blocks(blocks) => blocks,
                                };
                                blocks.push(TextOrImageContent::Text(TextContent::new(AS_SENT)));
                                Message::User(UserMessage {
                                    content: UserMessageContent::Blocks(blocks),
                                    ..user
                                })
                            }
                            other => other,
                        })
                        .collect();
                    async move { Ok(Some(RequestMessages { messages })) }.boxed()
                })),
                ..GenerationHooks::default()
            },
            None,
        );
    }

    async fn configure_long_cache(chat: &Chat) {
        chat.root
            .configure(
                AgentChange {
                    cache_retention: Some(Some(CacheRetention::Long)),
                    ..AgentChange::default()
                },
                &context(),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn continues_the_conversation_s_cached_request_through_its_hooks() {
        let chat = open(OpenOptions::default()).await;
        marks_what_it_sends(&chat);
        configure_long_cache(&chat).await;
        history(&chat).await;
        chat.faux.summary(summary("SUMMARY"));
        let id = chat.root.compact(None, &context()).await.unwrap();
        assert_eq!(result(&chat, id).await["status"], "completed");
        let summarizer = chat.faux.summary_requests()[0].clone();
        let previous = chat.faux.agent_requests().last().cloned().unwrap();
        let last_asked = previous
            .messages
            .iter()
            .rev()
            .find_map(|message| match message {
                Message::User(user) => Some(user.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            json_of(&last_asked)["content"].as_array().unwrap().last(),
            Some(&json!({ "type": "text", "text": AS_SENT }))
        );
        assert_eq!(
            summarizer.messages[..previous.messages.len()],
            previous.messages[..]
        );
        assert_eq!(summarizer.messages.len(), previous.messages.len() + 2);
        let Some(Message::User(last)) = summarizer.messages.last() else {
            panic!("the summary request ends with a user message");
        };
        assert_eq!(json_of(last)["content"].as_array().map(Vec::len), Some(1));
        let options = summarizer.options.as_ref().unwrap();
        let previous_options = previous.options.as_ref().unwrap();
        assert_eq!(options.base.cache_retention, Some(CacheRetention::Long));
        assert_eq!(options.base.session_id, previous_options.base.session_id);
        assert_eq!(options.tool_choice, Some(ToolChoice::None));
        chat.close().await;
    }

    #[tokio::test]
    async fn summarizes_an_overflow_from_a_transcript_uncached() {
        let chat = open(OpenOptions::default()).await;
        configure_long_cache(&chat).await;
        history(&chat).await;
        chat.set_policy(CompactionPolicy {
            enabled: true,
            ..MANUAL
        });
        chat.faux.summary(summary("SUMMARY"));
        chat.faux.agent(failure(OVERFLOW));
        chat.faux.agent(answer("fits"));
        let submitted = chat
            .root
            .submit(input(&text("u4", 100)), &context())
            .await
            .unwrap();
        assert_eq!(
            status_of(&submitted.wait(&context()).await.unwrap()),
            "done"
        );
        let request = chat.faux.summary_requests()[0].clone();
        assert_eq!(request.messages.len(), 2);
        assert_eq!(role_of(&request.messages[0]), "system");
        let prompt = user_text(request.messages.get(1));
        assert!(
            prompt.starts_with("<conversation>\n[User]: u1 "),
            "{prompt}"
        );
        let options = request.options.as_ref().unwrap();
        assert_eq!(options.base.cache_retention, Some(CacheRetention::None));
        assert_eq!(options.tool_choice, None);
        let compaction = all_entries(chat.root.as_ref(), None)
            .await
            .unwrap()
            .into_iter()
            .find(|record| record.kind == "pi.compaction")
            .unwrap();
        let data = json_of(&compaction)["data"].clone();
        assert_eq!(data["reason"], "overflow");
        assert!(data["durationMs"].is_number(), "{data}");
        assert_eq!(data.as_object().map(serde_json::Map::len), Some(2));
        chat.close().await;
    }

    #[tokio::test]
    async fn focuses_a_summary_with_the_settings_instructions_and_places_the_summary_note_after_it()
    {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        let notes: Arc<Mutex<Vec<(u64, u64)>>> = Arc::default();
        {
            let notes = notes.clone();
            chat.setup.settings.lock().compaction = Some(HarnessCompactionSettings {
                settings: settings_of(MANUAL),
                instructions: Some("keep the files".to_owned()),
                summary_note: Some(Arc::new(move |summarized: Summarized| {
                    notes
                        .lock()
                        .push((summarized.conversation_id.0, summarized.first_kept.id.0));
                    format!("NOTE {}", summarized.first_kept.kind)
                })),
            });
        }
        let seen: Arc<Mutex<Option<String>>> = Arc::default();
        {
            let seen = seen.clone();
            before_compact(&chat, move |compaction| {
                *seen.lock() = compaction.instructions;
                Ok(None)
            });
        }
        chat.faux.summary(summary("SUMMARY"));
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        assert_eq!(seen.lock().as_deref(), Some("keep the files"));
        assert!(
            user_text(chat.faux.summary_requests()[0].messages.last())
                .ends_with("\n\nAdditional focus: keep the files")
        );
        let entries = all_entries(chat.root.as_ref(), None).await.unwrap();
        let marker = entries.last().unwrap().clone();
        let u3 = entries
            .iter()
            .find(|record| {
                user_text(record.model.as_ref().and_then(|model| model.first())).starts_with("u3")
            })
            .unwrap();
        assert_eq!(*notes.lock(), vec![(chat.root.id().0, u3.id.0)]);
        assert_eq!(
            user_text(marker.model.as_ref().and_then(|model| model.first())),
            format!("{PREFIX}SUMMARY\n</summary>\n\nNOTE pi.user")
        );

        // A compaction's own instructions win over the settings'.
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        turn(&chat, &text("u5", 100), &text("a5", 100)).await;
        chat.faux.summary(summary("SUMMARY"));
        result(
            &chat,
            chat.root
                .compact(Some("its own".to_owned()), &context())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(seen.lock().as_deref(), Some("its own"));
        assert!(
            user_text(chat.faux.summary_requests()[1].messages.last())
                .ends_with("\n\nAdditional focus: its own")
        );
        chat.close().await;
    }

    #[tokio::test]
    async fn records_when_the_summary_request_started_and_how_long_the_summary_took_but_not_for_a_hook_s_summary()
     {
        let chat = open(OpenOptions::default()).await;
        let now = Arc::new(Mutex::new(1_000_000.0));
        {
            let now = now.clone();
            chat.setup.set_now(move || *now.lock());
        }
        history(&chat).await;
        let reached = deferred::<()>();
        let gate = deferred::<()>();
        chat.faux
            .summary(gated(&gate, summary("SUMMARY"), Some(&reached)));
        let id = chat.root.compact(None, &context()).await.unwrap();
        reached.promise.clone().await.unwrap();
        let task = json_of(
            &chat
                .harness
                .get_task(id, &context())
                .await
                .unwrap()
                .expect("a task"),
        );
        assert_match_object(
            &js_numbers(task["state"].clone()),
            &json!({ "checkpoint": { "phase": "summarize", "startedAt": 1_000_000 } }),
        );
        *now.lock() += 250.0;
        gate.resolve(());
        result(&chat, id).await;
        let marker = all_entries(chat.root.as_ref(), None)
            .await
            .unwrap()
            .last()
            .cloned()
            .unwrap();
        assert_eq!(
            js_numbers(json_of(&marker)["data"].clone()),
            json!({ "reason": "manual", "durationMs": 250 })
        );

        before_compact(&chat, |_| {
            Ok(Some(CompactDecision::Summary {
                summary: "HOOK".to_owned(),
            }))
        });
        turn(&chat, &text("u4", 100), &text("a4", 100)).await;
        turn(&chat, &text("u5", 100), &text("a5", 100)).await;
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        let marker = all_entries(chat.root.as_ref(), None)
            .await
            .unwrap()
            .last()
            .cloned()
            .unwrap();
        assert_eq!(json_of(&marker)["data"], json!({ "reason": "manual" }));
        chat.close().await;
    }

    #[tokio::test]
    async fn quotes_at_most_500_characters_of_the_kept_messages() {
        let chat = open(OpenOptions::default()).await;
        history(&chat).await;
        chat.faux.summary(summary("SUMMARY"));
        result(&chat, chat.root.compact(None, &context()).await.unwrap()).await;
        let prompt = user_text(chat.faux.summary_requests()[0].messages.last());
        let kept = prompt
            .split("<kept>\n")
            .nth(1)
            .and_then(|rest| rest.split("\n</kept>").next())
            .unwrap();
        assert_eq!(kept.encode_utf16().count(), 500);
        chat.close().await;
    }
}
