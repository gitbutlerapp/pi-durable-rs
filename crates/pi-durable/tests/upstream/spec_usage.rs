//! Port of packages/durable/test/spec-usage.test.ts at upstream 0b251093e.
//!
//! The usage examples of docs/spec.md, compile-checked. Each block follows the spec's TypeScript with the Rust API,
//! with the names the spec leaves to the application declared below. `examples()` is never called: the declared names
//! have no values, so their bodies are `unreachable!()`.
//!
//! Deviations from upstream:
//! - The application's names are functions and types with `unreachable!()` bodies instead of `declare`d values.
//! - Tool arguments, checkpoints, and signal values are JSON, as `ToolRegistration` and `ToolExecutionApi` carry no
//!   type parameters; small serde types read them.
//! - Commits through a tool's API, a conversation, and a task runtime go through the helpers `tool_commit`,
//!   `conversation_commit`, and `task_change`, which give the change callbacks their signatures.
//! - An extension whose tool configures the extension away (`ParkingSubagent`, `Subagent`) is built with
//!   `Arc::new_cyclic`, so its tool holds the extension it belongs to.
//! - `liveSettings` returns a `HarnessSettingsSource::Current` function that builds the settings from the manager at
//!   each read, as upstream's getters do.
//! - The sequences are futures, or functions of a transaction, built and never polled.
//! - `escaped!.generation = undefined` is `delete("generation")` on the escaped draft.
//! - The test checks that `examples` is a function returning `Examples`, which has `sequences`.

use std::marker::PhantomData;
use std::sync::{Arc, Weak};

use chord::context::Context;
use chord::delta::Json;
use chord::json::{JsonValue, TypeError};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use pi_ai::models::Models;
use pi_ai::types::{
    AssistantMessage, Message, TextContent, TextOrImageContent, ToolCall, ToolCallArguments,
};
use pi_durable::Cursor;
use pi_durable::env::ExecutionEnv;
use pi_durable::harness::types::{
    BeforeToolDecision, CommitValue, ExecuteToolOptions, ExtensionsChange, GateSleep,
    HarnessModels, HarnessSettingsSource, HookTasks, RootOptions, ToolReplay, ToolReturn,
    ToolsChange, YieldHookResult, downcast_commit,
};
use pi_durable::session::session::SessionImpl;
use pi_durable::tools::CODING_TOOLS;
use pi_durable::tools::bash::{BashToolOptions, create_bash_tool};
use pi_durable::tools::edit::create_edit_tool;
use pi_durable::tools::read::{ReadToolOptions, create_read_tool};
use pi_durable::types::{
    DocArgs, DocumentFork, DocumentHistory, SubmissionStatus, SubmissionType, TaskCommitChange,
};
use pi_durable::{
    AgentChange, AnyTask, CommonDocDefinition, Conversation, ConversationId, ConversationOwnership,
    ConversationQuery, ConversationTranscript, ConversationView, ConversationWatch, DocDefinition,
    DocumentSemantics, EntryDraft, EntryId, EntryLoader, EntryQuery, EntryRecord, Extension,
    GENERATION_TASK, GenerationHooks, Harness, HarnessOptions, HarnessSettings, HookApi,
    JoinPolicy, LIVE_DOC, NextTaskState, Page, PhaseHandler, RunSummary, RunningTask,
    SUBMISSION_SETTLED, ScanOrder, Session, SettledSubmissionRecord, SignalDefinition, SignalState,
    SignalToken, Storage, SubmissionDraft, TOOL_RESULT_ENTRY, TOOL_TASK, Task, TaskDefinition,
    TaskId, TaskOptions, TaskOutcome, TaskOwnership, TaskRuntime, ToolExecutionApi,
    ToolExecutionResult, ToolHookCall, ToolHooks, ToolPark, ToolRegistration, TranscriptView, Tx,
    configure, create_registry, define_doc, define_extension, define_signal, define_task,
    define_tool, hook, hook_task, section, wrap_tool,
};
use pi_js::AbortReason;
use pi_schema::builders::{bool, obj, one_of, str};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::session_support::{ValueCall, on_value, plain_error, tx_change};

// --- Names the spec leaves to the application ---

fn context() -> Context {
    unreachable!()
}
fn storage() -> Arc<dyn Storage> {
    unreachable!()
}
fn models() -> Arc<dyn Models> {
    unreachable!()
}
fn session() -> Arc<SessionImpl> {
    unreachable!()
}
fn conversation_id() -> ConversationId {
    unreachable!()
}
fn message() -> EntryDraft {
    unreachable!()
}
fn haiku() -> pi_durable::ModelRef {
    unreachable!()
}
fn sonnet() -> pi_durable::ModelRef {
    unreachable!()
}
fn worktree() -> String {
    unreachable!()
}
fn name() -> String {
    unreachable!()
}
fn local_env(_cwd: &str) -> Arc<dyn ExecutionEnv> {
    unreachable!()
}
struct Containers;
impl Containers {
    async fn env(
        &self,
        _image: &str,
        _cwd: &str,
        _context: &Context,
    ) -> Result<Arc<dyn ExecutionEnv>, AbortReason> {
        unreachable!()
    }
}
fn containers() -> Containers {
    unreachable!()
}
fn render_agents_md() -> Option<String> {
    unreachable!()
}
fn render_skills() -> Option<String> {
    unreachable!()
}
fn is_dangerous(_call: &ToolCall) -> bool {
    unreachable!()
}
fn writes(_call: &ToolCall) -> bool {
    unreachable!()
}
/// An `onYield` hook: `{ kind: "continue", continue }` or nothing.
fn request_second_pass(
    _answer: AssistantMessage,
    _api: Arc<dyn HookApi>,
    _context: Context,
) -> BoxFuture<'static, Result<Option<YieldHookResult>, AbortReason>> {
    unreachable!()
}
struct Metrics;
impl Metrics {
    fn record(&self, _name: &str, _ms: f64) {
        unreachable!()
    }
}
fn metrics() -> Metrics {
    unreachable!()
}
async fn answer_text(
    _api: &dyn ToolExecutionApi,
    _entry: EntryId,
    _context: &Context,
) -> Result<String, AbortReason> {
    unreachable!()
}
struct Receipt {
    id: String,
}
struct Payments;
impl Payments {
    async fn charge(&self, _key: &str) -> Result<Receipt, AbortReason> {
        unreachable!()
    }
    async fn cancel(&self, _checkpoint: Option<&Charge>) -> Result<(), AbortReason> {
        unreachable!()
    }
}
fn payments() -> Payments {
    unreachable!()
}
fn new_key() -> String {
    unreachable!()
}
fn receipt_entry(_receipt: &Receipt) -> EntryDraft {
    unreachable!()
}
/// `get("timeoutMs")`, `get("autoCompact")`, and `set("autoCompact", value)`.
trait SettingsManager: Send + Sync {
    fn timeout_ms(&self) -> f64;
    fn auto_compact(&self) -> bool;
    fn set_auto_compact(&self, value: bool);
}
fn manager() -> Arc<dyn SettingsManager> {
    unreachable!()
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
enum Hold {
    Hold,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
enum Report {
    Report,
}
fn anchor() -> Task<(), Hold, (), ()> {
    unreachable!()
}
fn reporter() -> Task<(), Report, (), ()> {
    unreachable!()
}
fn subagent_tool() -> ToolRegistration {
    unreachable!()
}
fn conversation() -> Arc<dyn Conversation> {
    unreachable!()
}
fn render(_view: TranscriptView) {
    unreachable!()
}
struct TestRun {
    passed: bool,
    output: String,
}
async fn run_tests(
    _env: Option<Arc<dyn ExecutionEnv>>,
    _command: &str,
    _context: &Context,
) -> Result<TestRun, AbortReason> {
    unreachable!()
}
fn is_risky(_args: &ToolCallArguments) -> bool {
    unreachable!()
}
fn canonical_digest(_value: &ToolCallArguments) -> String {
    unreachable!()
}
/// `crypto.randomUUID()`.
fn random_uuid() -> String {
    unreachable!()
}
/// The host's webhook registry ("when the webhook for `match` arrives, signal this key to this task").
struct Webhooks;
impl Webhooks {
    async fn expect<T>(
        &self,
        _match: &str,
        _task_id: TaskId,
        _token: &SignalToken<T>,
        _key: &str,
        _context: &Context,
    ) -> Result<(), AbortReason> {
        unreachable!()
    }
}
fn webhooks() -> Webhooks {
    unreachable!()
}
struct CiTrigger {
    r#ref: String,
    correlation_id: String,
    idempotency_key: String,
}
struct Build {
    id: String,
}
/// A CI client.
struct Ci;
impl Ci {
    async fn trigger(&self, _input: CiTrigger, _context: &Context) -> Result<Build, AbortReason> {
        unreachable!()
    }
    async fn cancel(&self, _build_id: &str, _context: &Context) -> Result<(), AbortReason> {
        unreachable!()
    }
    async fn cancel_by_key(
        &self,
        _idempotency_key: &str,
        _context: &Context,
    ) -> Result<(), AbortReason> {
        unreachable!()
    }
}
fn ci() -> Ci {
    unreachable!()
}

// --- Helpers that give callbacks their signatures ---

fn thrown(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

fn parse<T: serde::de::DeserializeOwned>(value: JsonValue) -> Result<T, AbortReason> {
    serde_json::from_value(value).map_err(AbortReason::error)
}

fn draft(value: JsonValue) -> SubmissionDraft {
    serde_json::from_value(value).expect("a submission draft")
}

fn text(text: String) -> Option<Arc<Vec<TextOrImageContent>>> {
    Some(Arc::new(vec![TextOrImageContent::Text(TextContent::new(
        text,
    ))]))
}

/// `String(value)` of a nested result's `structuredOutput`.
fn string_of(value: Option<JsonValue>) -> String {
    match value {
        None => "undefined".to_owned(),
        Some(JsonValue::String(text)) => text,
        Some(other) => other.to_string(),
    }
}

/// `Date.now()`.
fn date_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock after 1970")
        .as_secs_f64()
        * 1000.0
}

fn process_cwd() -> String {
    std::env::current_dir()
        .expect("a working directory")
        .to_string_lossy()
        .into_owned()
}

/// A tool with only the required fields.
fn registration(
    name: &str,
    description: &str,
    parameters: JsonValue,
    execute: impl Fn(
        JsonValue,
        Arc<dyn ToolExecutionApi>,
        Context,
    ) -> BoxFuture<'static, Result<ToolReturn, AbortReason>>
    + Send
    + Sync
    + 'static,
) -> ToolRegistration {
    ToolRegistration {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters,
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(execute),
        cancel: None,
    }
}

fn render_with(
    render: impl Fn(pi_durable::PromptInput) -> Option<String> + Send + Sync + 'static,
) -> pi_durable::harness::types::RenderSection<ToolRegistration> {
    Arc::new(move |input, _context| futures::future::ready(Ok(render(input))).boxed())
}

fn phase<I, S, R>(
    handler: impl Fn(
        RunningTask<I, S, R>,
        Arc<dyn TaskRuntime<I, S, R, ()>>,
        Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>>
    + Send
    + Sync
    + 'static,
) -> PhaseHandler<I, S, R, ()> {
    Arc::new(handler)
}

fn task_change<I, S, R>(
    change: impl for<'t> FnOnce(
        &'t dyn Tx,
        RunningTask<I, S, R>,
    ) -> BoxFuture<'t, Result<Option<NextTaskState<S, R>>, AbortReason>>
    + Send
    + 'static,
) -> TaskCommitChange<'static, I, S, R> {
    Box::new(change)
}

/// `api.commit(change, context)`, its value taken back as `T`.
async fn tool_commit<T: Send + 'static>(
    api: &dyn ToolExecutionApi,
    change: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
    context: &Context,
) -> Result<T, AbortReason> {
    let value = api
        .commit(
            Box::new(move |tx| {
                async move { Ok(Box::new(change(tx).await?) as CommitValue) }.boxed()
            }),
            context,
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// `conversation.commit(change, context)`, its value taken back as `T`.
async fn conversation_commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    change: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
    context: &Context,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| {
                async move { Ok(Box::new(change(tx).await?) as CommitValue) }.boxed()
            }),
            context,
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// A sequence over a transaction (`spawn`).
type TxSequence =
    Box<dyn for<'t> Fn(&'t dyn Tx) -> BoxFuture<'t, Result<(), AbortReason>> + Send + Sync>;
/// A sequence over a transaction and a tool's task (`childInToolCommit`).
type ToolTxSequence =
    Box<dyn for<'t> Fn(&'t dyn Tx, TaskId) -> BoxFuture<'t, Result<(), AbortReason>> + Send + Sync>;
type Sequence<T> = BoxFuture<'static, Result<T, AbortReason>>;

fn tx_sequence(
    sequence: impl for<'t> Fn(&'t dyn Tx) -> BoxFuture<'t, Result<(), AbortReason>>
    + Send
    + Sync
    + 'static,
) -> TxSequence {
    Box::new(sequence)
}

fn tool_tx_sequence(
    sequence: impl for<'t> Fn(&'t dyn Tx, TaskId) -> BoxFuture<'t, Result<(), AbortReason>>
    + Send
    + Sync
    + 'static,
) -> ToolTxSequence {
    Box::new(sequence)
}

// --- Types of the examples ---

#[derive(Serialize, Deserialize)]
struct PlanModeState {
    enabled: bool,
}

#[derive(Serialize, Deserialize)]
struct ContainerState {
    image: String,
}

#[derive(Serialize, Deserialize)]
struct RunTestsInput {
    command: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
enum RunTestsCheckpoint {
    Run,
}

#[derive(Serialize, Deserialize)]
struct ApprovalDecision {
    allow: bool,
}

#[derive(Serialize, Deserialize)]
struct ResearchCheckpoint {
    done: Vec<TaskId>,
}

#[derive(Deserialize)]
struct ResearchArgs {
    x: String,
    y: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CiReport {
    status: String,
    log_url: String,
}

#[derive(Deserialize)]
struct CiArgs {
    r#ref: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CiCheckpoint {
    build_id: String,
}

#[derive(Deserialize)]
struct SubagentArgs {
    task: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
enum Charge {
    Prepare,
    Charge { key: String },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PaymentResult {
    entry_id: EntryId,
}

#[derive(Serialize, Deserialize)]
struct AnswerValue {
    text: String,
}

#[derive(Serialize, Deserialize)]
struct AskInput {
    question: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
enum AskCheckpoint {
    Ask,
    Answered,
}

#[derive(Serialize, Deserialize)]
struct AskResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
enum FollowCheckpoint {
    Follow,
}

struct Sequences {
    child_in_tool_commit: ToolTxSequence,
    live_settings: Box<dyn Fn() -> HarnessSettingsSource + Send + Sync>,
    container_env: Sequence<Arc<dyn Harness>>,
    host: Sequence<Arc<dyn Harness>>,
    spawn: TxSequence,
    transcript: Sequence<ConversationWatch>,
    table_rules: Sequence<()>,
    revoked_draft: Sequence<()>,
}

struct Examples {
    sequences: Sequences,
    payment: Task<(), Charge, PaymentResult, ()>,
    tests_after_edits: Arc<Extension>,
    approvals: Arc<Extension>,
    research: ToolRegistration,
    run_ci: ToolRegistration,
    parking_subagent: Arc<Extension>,
    ask_person: Task<AskInput, AskCheckpoint, AskResult, ()>,
}

fn extension(extension: Extension) -> Arc<Extension> {
    Arc::new(define_extension(extension))
}

fn conversation_doc<T>(kind: &str, initial: JsonValue) -> pi_durable::DocToken<T> {
    define_doc(DocDefinition::<T> {
        common: CommonDocDefinition {
            kind: kind.to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Current,
        },
        initial: Arc::new(move || Ok(Json::from(initial.clone()))),
        _value: PhantomData,
    })
    .expect("a valid document")
}

/// Never called: the declared names above have no values.
#[allow(clippy::too_many_lines)]
fn examples() -> Examples {
    let read_tool = create_read_tool(ReadToolOptions::default());
    let edit_tool = create_edit_tool();
    let bash_tool = create_bash_tool(None);

    // --- Section 7.1: extensions and host setup ---

    let context_files = extension(Extension {
        sections: Some(vec![section(
            "agents-md",
            render_with(|_| render_agents_md()),
            None,
        )]),
        ..Extension::new("context-files")
    });
    let skills = extension(Extension {
        sections: Some(vec![section(
            "skills",
            render_with(|_| render_skills()),
            None,
        )]),
        ..Extension::new("skills")
    });
    let skills_v2 = extension(Extension {
        sections: Some(vec![section(
            "skills",
            render_with(|_| render_skills()),
            None,
        )]),
        ..Extension::new("skills")
    });
    let coding = extension(Extension {
        sections: Some(vec![
            section(
                "preamble",
                render_with(|_| Some("You are an expert coding assistant.".to_owned())),
                Some(pi_durable::harness::define::SectionOptions { tag: Some(false) }),
            ),
            // The environment the host built for this conversation, in the conversation's directory.
            section(
                "cwd",
                render_with(|input| {
                    input
                        .env
                        .map(|env| format!("Working directory: {}", env.cwd()))
                }),
                None,
            ),
        ]),
        ..Extension::new("coding")
    });
    let permissions = extension(Extension {
        hooks: Some(vec![hook(
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(|call: ToolHookCall, _api, _context| {
                    async move {
                        Ok(is_dangerous(&call.call).then(|| BeforeToolDecision {
                            block: Some("Needs approval".to_owned()),
                            ..BeforeToolDecision::default()
                        }))
                    }
                    .boxed()
                })),
                ..ToolHooks::default()
            },
        )]),
        ..Extension::new("permissions")
    });
    // A role and a review loop, for conversations that select it.
    let reviewer = extension(Extension {
        sections: Some(vec![section(
            "role",
            render_with(|_| {
                Some("You review diffs. Report problems as a list. Never edit files.".to_owned())
            }),
            None,
        )]),
        hooks: Some(vec![hook(
            &GENERATION_TASK,
            GenerationHooks {
                on_yield: Some(Arc::new(request_second_pass)),
                ..GenerationHooks::default()
            },
        )]),
        ..Extension::new("reviewer")
    });

    let timing = extension(Extension {
        wraps: Some(vec![wrap_tool(&bash_tool, |tool: ToolRegistration| {
            let base = tool.execute.clone();
            Ok(ToolRegistration {
                execute: Arc::new(move |args, api, context| {
                    let base = base.clone();
                    async move {
                        let start = date_now();
                        let result = base(args, api, context).await;
                        metrics().record("bash", date_now() - start);
                        result
                    }
                    .boxed()
                }),
                ..tool
            })
        })]),
        ..Extension::new("timing")
    });
    // A bash inside a Python virtualenv for one conversation: it replaces CodingTools' bash in place,
    // and Timing, if selected, wraps it.
    let venv = extension(Extension {
        tools: Some(vec![create_bash_tool(Some(BashToolOptions {
            command_prefix: Some("source .venv/bin/activate".to_owned()),
            ..BashToolOptions::default()
        }))]),
        ..Extension::new("venv")
    });

    // --- Section 7.2: hooks reading extension state ---

    let plan_mode_doc =
        conversation_doc::<PlanModeState>("app.plan-mode", json!({ "enabled": false }));
    let plan_mode = extension(Extension {
        hooks: Some(vec![hook(
            &TOOL_TASK,
            ToolHooks {
                // An absent document means plan mode is off.
                before_tool: Some({
                    let plan_mode_doc = plan_mode_doc.erased();
                    Arc::new(move |call: ToolHookCall, api: Arc<dyn HookApi>, context| {
                        let plan_mode_doc = plan_mode_doc.clone();
                        async move {
                            let enabled = api
                                .snapshot(
                                    &plan_mode_doc,
                                    DocArgs::owned(api.conversation_id()),
                                    &context,
                                )
                                .await?
                                .and_then(|state| state.get("enabled").and_then(Json::as_bool))
                                .unwrap_or(false);
                            Ok((enabled && writes(&call.call)).then(|| BeforeToolDecision {
                                block: Some("Plan mode: read-only".to_owned()),
                                ..BeforeToolDecision::default()
                            }))
                        }
                        .boxed()
                    })
                }),
                ..ToolHooks::default()
            },
        )]),
        ..Extension::new("plan-mode")
    });

    // --- Section 7.2: work at the end of a run ---

    let run_tests_task = define_task(TaskDefinition::<RunTestsInput, RunTestsCheckpoint, String, ()> {
        name: "app.run-tests".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(RunTestsCheckpoint::Run)),
        phases: IndexMap::from([(
            "run".to_owned(),
            phase::<RunTestsInput, RunTestsCheckpoint, String>(|task, runtime, context| {
                async move {
                    // The app's helper over `ExecutionEnv.exec()`. A rerun after a crash runs it again.
                    let result = run_tests(runtime.env(&context).await?, &task.input.command, &context).await?;
                    let handle = runtime
                        .conversation(runtime.conversation_id(), &context)
                        .await?
                        .expect("the task's conversation");
                    let conversation_id = runtime.conversation_id();
                    runtime
                        .commit(
                            task_change(move |tx, _current| {
                                async move {
                                    // Admitted in this commit, before its table writes; placed when the run ends, in
                                    // queue order with other input.
                                    if !result.passed {
                                        handle
                                            .admit(
                                                tx,
                                                draft(json!({
                                                    "type": "input",
                                                    "content": format!("Tests failed:\n{}", result.output),
                                                    "whenBusy": "followUp",
                                                })),
                                            )
                                            .await?;
                                    }
                                    let mut entry = EntryDraft::new("app.tests");
                                    entry.data = Some(json!({ "passed": result.passed }));
                                    tx.append_entry(conversation_id, entry).await?;
                                    Ok(Some(NextTaskState::Terminal {
                                        outcome: TaskOutcome::Completed { result: result.output },
                                    }))
                                }
                                .boxed()
                            }),
                            &context,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        )]),
        abort: phase(|_task, runtime, context| {
            runtime.commit(
                task_change(|_tx, _current| {
                    async {
                        Ok(Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Aborted { reason: None, result: None },
                        }))
                    }
                    .boxed()
                }),
                &context,
                None,
            )
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task");
    let tests_after_edits = extension(Extension {
        tasks: Some(vec![AnyTask::new(run_tests_task.clone())]),
        hooks: Some(vec![hook(
            &GENERATION_TASK,
            GenerationHooks {
                after_run: Some(Arc::new(
                    move |run: RunSummary, api: Arc<dyn HookApi>, context| {
                        let run_tests_task = run_tests_task.clone();
                        async move {
                            let range = EntryQuery {
                                min_entry_id: Some(run.first),
                                max_entry_id: Some(run.last),
                                order: Some(ScanOrder::Ascending),
                                ..EntryQuery::new(api.conversation_id())
                            };
                            let Page { items, .. } =
                                api.entries(range, 1000, None, &context).await?;
                            let edited = items.iter().any(|entry: &EntryRecord| {
                            let message = entry.model.as_ref().and_then(|model| model.first());
                            TOOL_RESULT_ENTRY.is(Some(entry))
                                && matches!(
                                    message,
                                    Some(Message::ToolResult(result))
                                        if ["edit", "write"].contains(&result.tool_name.as_str())
                                )
                        });
                            if !edited {
                                return Ok(None);
                            }
                            let task = hook_task(
                                run_tests_task,
                                RunTestsInput {
                                    command: "npm test".to_owned(),
                                },
                            )
                            .map_err(AbortReason::error)?;
                            Ok(Some(HookTasks { tasks: vec![task] }))
                        }
                        .boxed()
                    },
                )),
                ..GenerationHooks::default()
            },
        )]),
        ..Extension::new("tests-after-edits")
    });

    // --- Section 7.2: gates ---

    let approval = define_signal(SignalDefinition {
        name: "approvals.decision".to_owned(),
        version: 1,
        schema: obj([("allow", bool().into())]).typed::<ApprovalDecision>(),
        migrate: None,
    })
    .expect("a valid signal");
    const DAY: f64 = 24.0 * 60.0 * 60.0 * 1000.0;

    let approvals = extension(Extension {
        hooks: Some(vec![hook(
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(
                    move |call: ToolHookCall, api: Arc<dyn HookApi>, context| {
                        let approval = approval.to_any();
                        async move {
                            if call.call.name != "bash" || !is_risky(&call.call.arguments) {
                                return Ok(None);
                            }
                            let key = canonical_digest(&call.call.arguments); // other arguments, another question
                            let state = api.read_signal(&approval, &key, &context).await?;
                            // One deadline per question, fixed at the first pass: later passes (wakes, registry changes)
                            // keep it.
                            let until = api
                                .memo_or(
                                    &format!("approvals.until.{key}"),
                                    json!(api.now()? + DAY),
                                    &context,
                                )
                                .await?
                                .as_f64();
                            match state {
                                None => Ok(Some(BeforeToolDecision {
                                    sleep: Some(GateSleep {
                                        signals: Some(vec![approval.key(&key).map_err(thrown)?]),
                                        until,
                                    }),
                                    ..BeforeToolDecision::default()
                                })),
                                Some(SignalState::Expired) => Ok(Some(BeforeToolDecision {
                                    block: Some("No approval within a day".to_owned()),
                                    ..BeforeToolDecision::default()
                                })),
                                Some(SignalState::Value { value }) => {
                                    let decision: ApprovalDecision = parse(value)?;
                                    Ok((!decision.allow).then(|| BeforeToolDecision {
                                        block: Some("Not approved".to_owned()),
                                        ..BeforeToolDecision::default()
                                    }))
                                }
                            }
                        }
                        .boxed()
                    },
                )),
                ..ToolHooks::default()
            },
        )]),
        ..Extension::new("approvals")
    });

    // --- Section 7.3: tools that park ---

    let research_parameters = obj([("x", str().into()), ("y", str().into())]);

    let research = define_tool(ToolRegistration {
        replay: Some(ToolReplay::Safe),
        ..registration(
            "research_both",
            "Research two topics in parallel",
            research_parameters.into_value(),
            |args, api, context| {
                async move {
                    let ResearchArgs { x, y } = parse(args)?;
                    let keyed = |key: &str| {
                        Some(ExecuteToolOptions {
                            key: Some(key.to_owned()),
                            progress: None,
                        })
                    };
                    let a = api
                        .execute_tool_started(
                            "research",
                            json!({ "topic": x }),
                            &context,
                            keyed("a"),
                        )
                        .await?;
                    let b = api
                        .execute_tool_started(
                            "research",
                            json!({ "topic": y }),
                            &context,
                            keyed("b"),
                        )
                        .await?;
                    let mut done = match api.checkpoint() {
                        Some(checkpoint) => parse::<ResearchCheckpoint>(checkpoint)?.done,
                        None => Vec::new(),
                    };
                    if let Some(pi_durable::WakeReason::Tasks { ended }) = api.wake() {
                        done.extend(
                            ended
                                .into_iter()
                                .filter(|id| !done.contains(id))
                                .collect::<Vec<_>>(),
                        );
                    }
                    let open: Vec<TaskId> = [&a, &b]
                        .iter()
                        .map(|call| call.task_id())
                        .filter(|id| !done.contains(id))
                        .collect();
                    if !open.is_empty() {
                        return Ok(ToolReturn::park(ToolPark::Wait {
                            checkpoint: Some(json!(ResearchCheckpoint { done }).into()),
                            on: open,
                            policy: JoinPolicy::Any,
                        }));
                    }
                    let (ra, rb) = futures::try_join!(a.result(&context), b.result(&context))?;
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: text(format!(
                            "{}\n{}",
                            string_of(ra.structured_output),
                            string_of(rb.structured_output)
                        )),
                        ..ToolExecutionResult::default()
                    }))
                }
                .boxed()
            },
        )
    });

    const HOUR: f64 = 60.0 * 60.0 * 1000.0;
    let ci_result = define_signal(SignalDefinition {
        name: "app.ci-result".to_owned(),
        version: 1,
        schema: obj([
            ("status", one_of(["passed", "failed"]).into()),
            ("logUrl", str().into()),
        ])
        .typed::<CiReport>(),
        migrate: None,
    })
    .expect("a valid signal");
    let ci_parameters = obj([("ref", str().into())]);

    let run_ci = define_tool(ToolRegistration {
        replay: Some(ToolReplay::Safe),
        cancel: Some(Arc::new(|_args, api, context| {
            async move {
                match api.checkpoint() {
                    Some(checkpoint) => {
                        let CiCheckpoint { build_id } = parse(checkpoint)?;
                        ci().cancel(&build_id, &context).await
                    }
                    None => {
                        let run_id = api.memo("ci.run", &context).await?.expect("the run's memo");
                        ci().cancel_by_key(run_id.as_str().expect("a string"), &context)
                            .await
                    }
                }
            }
            .boxed()
        })),
        ..registration(
            "run_ci",
            "Run CI on a git ref and report the result",
            ci_parameters.into_value(),
            move |args, api, context| {
                let ci_result = ci_result.clone();
                async move {
                    let CiArgs { r#ref } = parse(args)?;
                    // The result, the deadline's expiry, or nothing yet (a fresh call).
                    match api
                        .read_signal(&ci_result.to_any(), "done", &context)
                        .await?
                    {
                        Some(SignalState::Value { value }) => {
                            let CiReport { status, log_url } = parse(value)?;
                            return Ok(ToolReturn::Result(ToolExecutionResult {
                                output: text(format!("CI {status}: {log_url}")),
                                is_error: Some(status != "passed"),
                                ..ToolExecutionResult::default()
                            }));
                        }
                        Some(SignalState::Expired) => {
                            let build_id = match api.checkpoint() {
                                Some(checkpoint) => parse::<CiCheckpoint>(checkpoint)?.build_id,
                                None => "undefined".to_owned(),
                            };
                            return Ok(ToolReturn::Result(ToolExecutionResult {
                                output: text(format!("CI build {build_id} never reported")),
                                is_error: Some(true),
                                ..ToolExecutionResult::default()
                            }));
                        }
                        None => {}
                    }
                    // The tool's own idempotency key with CI, stable across reruns (memos are first-writer-wins).
                    let run_id = api
                        .memo_or("ci.run", json!(random_uuid()), &context)
                        .await?;
                    let run_id = run_id.as_str().expect("a string").to_owned();
                    // Registered before triggering, so a fast webhook already finds this task.
                    webhooks()
                        .expect(&run_id, api.task_id(), &ci_result, "done", &context)
                        .await?;
                    let build = ci()
                        .trigger(
                            CiTrigger {
                                r#ref,
                                correlation_id: run_id.clone(),
                                idempotency_key: run_id,
                            },
                            &context,
                        )
                        .await?;
                    Ok(ToolReturn::park(ToolPark::Sleep {
                        checkpoint: Some(json!(CiCheckpoint { build_id: build.id }).into()),
                        signals: Some(vec![ci_result.to_any().key("done").map_err(thrown)?]),
                        until: Some(api.now()? + 2.0 * HOUR),
                    }))
                }
                .boxed()
            },
        )
    });

    let parking_subagent = Arc::new_cyclic(|this: &Weak<Extension>| {
        let this = this.clone();
        define_extension(Extension {
            tools: Some(vec![define_tool(ToolRegistration {
                replay: Some(ToolReplay::Safe),
                ..registration(
                    "subagent",
                    "Delegate a task to a subagent and get its answer back",
                    obj([("task", str().into())]).into_value(),
                    move |args, api, context| {
                        let this = this.clone();
                        async move {
                            let SubagentArgs { task } = parse(args)?;
                            let state = api
                                .read_signal(&SUBMISSION_SETTLED.to_any(), "answered", &context)
                                .await?;
                            if let Some(SignalState::Value { value }) = state {
                                let settled: SettledSubmissionRecord = parse(value)?;
                                if settled.status != SubmissionStatus::Done
                                    || settled.type_ != SubmissionType::Input
                                {
                                    return Ok(ToolReturn::Result(ToolExecutionResult {
                                        output: text(format!(
                                            "Subagent ended: {}",
                                            settled.status.as_str()
                                        )),
                                        is_error: Some(true),
                                        ..ToolExecutionResult::default()
                                    }));
                                }
                                let answer = settled.answer.expect("a done input has its answer");
                                return Ok(ToolReturn::Result(ToolExecutionResult {
                                    output: text(
                                        answer_text(api.as_ref(), answer, &context).await?,
                                    ),
                                    ..ToolExecutionResult::default()
                                }));
                            }
                            let task_id = api.task_id();
                            let child = tool_commit(
                                api.as_ref(),
                                move |tx| {
                                    async move {
                                        let query = ConversationQuery {
                                            owner_task_id: Some(task_id),
                                            ..ConversationQuery::default()
                                        };
                                        let existing =
                                            tx.scan_conversations(query, 1, None).await?.items;
                                        if let Some(existing) = existing.first() {
                                            return Ok(existing.id);
                                        }
                                        let created = tx
                                            .create_conversation(ConversationOwnership::Task {
                                                task_id,
                                            })
                                            .await?;
                                        let this = this
                                            .upgrade()
                                            .expect("the extension of a running tool");
                                        let change = AgentChange {
                                            extensions: Some(Some(ExtensionsChange::Edit {
                                                add: None,
                                                remove: Some(vec![this]),
                                            })),
                                            ..AgentChange::default()
                                        };
                                        configure(tx, created.id, &change).await?;
                                        Ok(created.id)
                                    }
                                    .boxed()
                                },
                                &context,
                            )
                            .await?;
                            let handle = api
                                .conversation(child, &context)
                                .await?
                                .expect("the child conversation");
                            // The request ID makes a rerun find the same submission.
                            handle
                                .submit(
                                    draft(json!({
                                        "type": "input",
                                        "content": task,
                                        "requestId": format!("subagent:{}", task_id.0),
                                        "notify": { "taskId": task_id, "key": "answered" },
                                    })),
                                    &context,
                                )
                                .await?;
                            Ok(ToolReturn::park(ToolPark::Sleep {
                                checkpoint: None,
                                until: None,
                                signals: Some(vec![
                                    SUBMISSION_SETTLED
                                        .to_any()
                                        .key("answered")
                                        .map_err(thrown)?,
                                ]),
                            }))
                        }
                        .boxed()
                    },
                )
            })]),
            ..Extension::new("parking-subagent")
        })
    });

    // --- Section 7.3: subagents ---

    let subagent = Arc::new_cyclic(|this: &Weak<Extension>| {
        let this = this.clone();
        define_extension(Extension {
            tools: Some(vec![define_tool(ToolRegistration {
                replay: Some(ToolReplay::Safe),
                ..registration(
                    "subagent",
                    "Delegate a self-contained task to a subagent and get its answer back.",
                    obj([("task", str().into())]).into_value(),
                    move |args, api, context| {
                        let this = this.clone();
                        async move {
                            let SubagentArgs { task } = parse(args)?;
                            let task_id = api.task_id();
                            let child = tool_commit(
                                api.as_ref(),
                                move |tx| {
                                    async move {
                                        let query = ConversationQuery {
                                            owner_task_id: Some(task_id),
                                            ..ConversationQuery::default()
                                        };
                                        let existing =
                                            tx.scan_conversations(query, 1, None).await?.items;
                                        if let Some(existing) = existing.first() {
                                            return Ok(existing.id);
                                        }
                                        // Starts as a copy of this conversation's agent: model, thinking level, cwd,
                                        // extensions, tools.
                                        let created = tx
                                            .create_conversation(ConversationOwnership::Task {
                                                task_id,
                                            })
                                            .await?;
                                        // Without this extension, the child is not offered this tool.
                                        let this = this
                                            .upgrade()
                                            .expect("the extension of a running tool");
                                        let change = AgentChange {
                                            extensions: Some(Some(ExtensionsChange::Edit {
                                                add: None,
                                                remove: Some(vec![this]),
                                            })),
                                            ..AgentChange::default()
                                        };
                                        configure(tx, created.id, &change).await?;
                                        Ok(created.id)
                                    }
                                    .boxed()
                                },
                                &context,
                            )
                            .await?;
                            api.details(json!({ "conversationId": child }), &context)
                                .await?;
                            let handle = api
                                .conversation(child, &context)
                                .await?
                                .expect("the child conversation");
                            let request = draft(json!({
                                "type": "input",
                                "content": task,
                                "requestId": format!("subagent:{}", task_id.0),
                            }));
                            let settled = handle
                                .submit(request, &context)
                                .await?
                                .wait(&context)
                                .await?;
                            if settled.status != SubmissionStatus::Done
                                || settled.type_ != SubmissionType::Input
                            {
                                return Err(plain_error(&format!(
                                    "Subagent failed: {}",
                                    settled.status.as_str()
                                )));
                            }
                            let answer = settled.answer.expect("a done input has its answer");
                            Ok(ToolReturn::Result(ToolExecutionResult {
                                output: text(answer_text(api.as_ref(), answer, &context).await?),
                                ..ToolExecutionResult::default()
                            }))
                        }
                        .boxed()
                    },
                )
            })]),
            ..Extension::new("subagent")
        })
    });

    let subagent_tools = extension(Extension {
        tasks: Some(vec![AnyTask::new(anchor()), AnyTask::new(reporter())]),
        tools: Some(vec![subagent_tool()]),
        ..Extension::new("subagent-tools")
    });

    // --- Section 7.4 ---

    let chat = extension(Extension {
        sections: Some(vec![section(
            "preamble",
            render_with(|_| Some("You are a helpful assistant.".to_owned())),
            Some(pi_durable::harness::define::SectionOptions { tag: Some(false) }),
        )]),
        ..Extension::new("chat")
    });

    // --- Section 5.1: a task with intent, effect, outcome ---

    let payment = define_task(TaskDefinition::<(), Charge, PaymentResult, ()> {
        name: "app.payment".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(Charge::Prepare)),
        phases: IndexMap::from([
            // Intent, effect, outcome.
            (
                "prepare".to_owned(),
                phase(|_task, runtime, context| {
                    runtime.commit(
                        task_change(|_tx, _current| {
                            async {
                                Ok(Some(NextTaskState::Running {
                                    checkpoint: Charge::Charge { key: new_key() },
                                }))
                            }
                            .boxed()
                        }),
                        &context,
                        None,
                    )
                }),
            ),
            (
                "charge".to_owned(),
                phase(|task, runtime, context| {
                    async move {
                        let Some(Charge::Charge { key }) = task.state.checkpoint() else {
                            unreachable!("the charge phase runs at a charge checkpoint");
                        };
                        let receipt = payments().charge(key).await?; // idempotent by key
                        runtime
                            .commit(
                                task_change(move |tx, current| {
                                    async move {
                                        let entry = tx
                                            .append_entry(
                                                current.conversation_id,
                                                receipt_entry(&receipt),
                                            )
                                            .await?;
                                        Ok(Some(NextTaskState::Terminal {
                                            outcome: TaskOutcome::Completed {
                                                result: PaymentResult { entry_id: entry.id },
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
                    .boxed()
                }),
            ),
        ]),
        // The abort handler decides the outcome; returning without one faults the task.
        abort: phase(|task, runtime, context| {
            async move {
                payments().cancel(task.state.checkpoint()).await?;
                runtime
                    .commit(
                        task_change(|_tx, _current| {
                            async {
                                Ok(Some(NextTaskState::Terminal {
                                    outcome: TaskOutcome::Aborted {
                                        reason: Some("user".to_owned()),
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
            .boxed()
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task");

    // --- Section 5.7: a task that asks a person ---

    let answer = define_signal(SignalDefinition {
        name: "app.answer".to_owned(),
        version: 1,
        schema: obj([("text", str().into())]).typed::<AnswerValue>(),
        migrate: None,
    })
    .expect("a valid signal")
    .to_any();

    let ask_person = define_task(TaskDefinition::<AskInput, AskCheckpoint, AskResult, ()> {
        name: "app.ask-person".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(AskCheckpoint::Ask)),
        phases: IndexMap::from([
            (
                "ask".to_owned(),
                phase({
                    let answer = answer.clone();
                    move |_task, runtime, context| {
                        let answer = answer.clone();
                        let clock = runtime.clone();
                        runtime.commit(
                            task_change(move |_tx, _current| {
                                async move {
                                    Ok(Some(NextTaskState::Sleeping {
                                        signals: Some(vec![answer.key("answer").map_err(thrown)?]),
                                        until: Some(clock.now()? + 4.0 * HOUR),
                                        checkpoint: AskCheckpoint::Answered,
                                    }))
                                }
                                .boxed()
                            }),
                            &context,
                            None,
                        )
                    }
                }),
            ),
            (
                "answered".to_owned(),
                phase(move |_task, runtime, context| {
                    let answer = answer.clone();
                    async move {
                        // A value when answered, expired after the deadline.
                        let state = runtime.read_signal(&answer, "answer", &context).await?;
                        let text = match state {
                            Some(SignalState::Value { value }) => {
                                Some(parse::<AnswerValue>(value)?.text)
                            }
                            _ => None,
                        };
                        runtime
                            .commit(
                                task_change(move |_tx, _current| {
                                    async move {
                                        Ok(Some(NextTaskState::Terminal {
                                            outcome: TaskOutcome::Completed {
                                                result: AskResult { text },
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
                    .boxed()
                }),
            ),
        ]),
        abort: phase(|_task, runtime, context| {
            runtime.commit(
                task_change(|_tx, _current| {
                    async {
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
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task");

    let follow = define_task(TaskDefinition::<JsonValue, FollowCheckpoint, (), ()> {
        name: "app.follow".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(FollowCheckpoint::Follow)),
        phases: IndexMap::from([(
            "follow".to_owned(),
            phase(|_, _, _| async { Ok(()) }.boxed()),
        )]),
        abort: phase(|_, _, _| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task");

    // --- Sequences ---

    let sequences = Sequences {
        // Section 2.2: a tool's commit creates a configured child.
        child_in_tool_commit: tool_tx_sequence({
            let read_tool = read_tool.clone();
            move |tx, task_id| {
                let read_tool = read_tool.clone();
                async move {
                    // In a tool's commit. The child starts as a copy of this conversation's agent: model,
                    // extensions, tools, cwd.
                    let child = tx
                        .create_conversation(ConversationOwnership::Task { task_id })
                        .await?;
                    // A cheaper model, only the read tool, and its own worktree; everything else stays as copied.
                    let change = AgentChange {
                        model: Some(Some(haiku())),
                        tools: Some(Some(ToolsChange::Exactly(vec![read_tool]))),
                        cwd: Some(Some(worktree())),
                        ..AgentChange::default()
                    };
                    configure(tx, child.id, &change).await
                }
                .boxed()
            }
        }),

        // Section 2.2: settings read live through getters.
        live_settings: Box::new(|| {
            // The user's settings, read live at each use.
            let manager = manager();
            manager.set_auto_compact(false); // no Session write; every conversation follows at its next threshold check
            HarnessSettingsSource::Current(Arc::new(move || {
                Some(HarnessSettings {
                    stream: Some(pi_durable::ConversationStreamOptions {
                        timeout_ms: Some(manager.timeout_ms()),
                        ..pi_durable::ConversationStreamOptions::default()
                    }),
                    compaction: Some(
                        pi_durable::CompactionSettings {
                            enabled: Some(manager.auto_compact()),
                            ..pi_durable::CompactionSettings::default()
                        }
                        .into(),
                    ),
                    ..HarnessSettings::default()
                })
            }))
        }),

        // Section 2.2: an environment per conversation.
        container_env: async {
            let registry = create_registry::<ToolRegistration>();
            // Absent: the conversation runs locally. Only conversations with this document run in a container.
            // Subagents do not copy it: their creator writes it too when they should run in the container.
            let container_doc =
                conversation_doc::<ContainerState>("app.container", json!({ "image": "node:22" }));
            let container_doc = container_doc.erased();
            let harness = <dyn Harness>::open(
                storage(),
                HarnessOptions {
                    telemetry: None,
                    models: HarnessModels::Models(models()),
                    identity: None,
                    registry,
                    settings: None,
                    env: Some(Arc::new(move |target: pi_durable::EnvTarget, context| {
                        let container_doc = container_doc.clone();
                        async move {
                            let pi_durable::EnvTarget {
                                conversation_id,
                                cwd,
                                read,
                            } = target;
                            let container = read
                                .snapshot(&container_doc, DocArgs::owned(conversation_id), &context)
                                .await?;
                            match container {
                                Some(container) => {
                                    let image = container
                                        .get("image")
                                        .and_then(Json::as_str)
                                        .unwrap_or_default();
                                    let cwd = cwd.as_deref().unwrap_or("/work");
                                    Ok(Some(containers().env(image, cwd, &context).await?))
                                }
                                // A cached NodeExecutionEnv per directory.
                                None => Ok(Some(local_env(&cwd.unwrap_or_else(process_cwd)))),
                            }
                        }
                        .boxed()
                    })),
                    conversation_created: None,
                    now: None,
                    set_timer: None,
                    on_wake: None,
                    on_report: None,
                    read_only: None,
                },
                &context(),
            )
            .await?;
            Ok(harness)
        }
        .boxed(),

        // Sections 2.2 and 7.1: host setup, tool filters, extension selection, plan mode, and reload.
        host: {
            let coding_tools = CODING_TOOLS.clone();
            let (coding, context_files, skills, skills_v2, permissions, reviewer) = (
                coding.clone(),
                context_files.clone(),
                skills.clone(),
                skills_v2.clone(),
                permissions.clone(),
                reviewer.clone(),
            );
            let (timing, venv, plan_mode, subagent, chat) = (
                timing.clone(),
                venv.clone(),
                plan_mode.clone(),
                subagent.clone(),
                chat.clone(),
            );
            let (edit_tool, bash_tool) = (edit_tool.clone(), bash_tool.clone());
            let plan_mode_doc = plan_mode_doc.erased();
            async move {
                let registry = create_registry::<ToolRegistration>();
                for extension in [
                    coding_tools.clone(),
                    coding.clone(),
                    context_files.clone(),
                    skills.clone(),
                    permissions.clone(),
                    reviewer.clone(),
                ] {
                    registry.install(extension)?;
                }
                let harness = <dyn Harness>::open(
                    storage(),
                    HarnessOptions {
                        telemetry: None,
                        models: HarnessModels::Models(models()),
                        identity: None,
                        registry: registry.clone(),
                        // Reviewer is installed but not selected by default: only conversations that select it get
                        // its role and hooks.
                        settings: Some(HarnessSettingsSource::Settings(HarnessSettings {
                            extensions: Some(vec![
                                coding_tools,
                                coding,
                                context_files,
                                skills.clone(),
                                permissions,
                            ]),
                            ..HarnessSettings::default()
                        })),
                        // A cached NodeExecutionEnv per directory.
                        env: Some(Arc::new(|target: pi_durable::EnvTarget, _context| {
                            let env = local_env(&target.cwd.unwrap_or_else(process_cwd));
                            async move { Ok(Some(env)) }.boxed()
                        })),
                        conversation_created: None,
                        now: None,
                        set_timer: None,
                        on_wake: None,
                        on_report: None,
                        read_only: None,
                    },
                    &context(),
                )
                .await?;
                // The conversation remembers its model and directory; a restart elsewhere keeps both.
                let root = harness
                    .root(
                        &context(),
                        Some(RootOptions {
                            agent: Some(AgentChange {
                                model: Some(Some(sonnet())),
                                cwd: Some(Some(process_cwd())),
                                ..AgentChange::default()
                            }),
                            init: None,
                        }),
                    )
                    .await?;

                let tools = |change: Option<ToolsChange>| AgentChange {
                    tools: Some(change),
                    ..AgentChange::default()
                };
                root.configure(
                    tools(Some(ToolsChange::Remove(vec![edit_tool]))),
                    &context(),
                )
                .await?;
                // Edit is offered again.
                root.configure(
                    tools(Some(ToolsChange::Remove(vec![bash_tool]))),
                    &context(),
                )
                .await?;
                // Every tool of the selected extensions again.
                root.configure(tools(None), &context()).await?;

                registry.install(timing)?;
                registry.install(venv.clone())?; // installed, but not in the default selection
                let conversation = root.clone();
                let add_venv = AgentChange {
                    extensions: Some(Some(ExtensionsChange::Edit {
                        add: Some(vec![venv]),
                        remove: None,
                    })),
                    ..AgentChange::default()
                };
                conversation.configure(add_venv, &context()).await?;

                registry.install(plan_mode)?;
                // PlanMode is in the default selection; /plan toggles this conversation's state.
                let root_id = root.id();
                conversation_commit(
                    root.as_ref(),
                    move |tx| {
                        async move {
                            let state = tx
                                .doc(&plan_mode_doc, DocArgs::owned(root_id), None)
                                .await?;
                            state.set("enabled", true).map_err(thrown)
                        }
                        .boxed()
                    },
                    &context(),
                )
                .await?;

                registry.install(subagent)?;
                registry.install(chat)?;
                // Same name: conversations selecting skills render v2 at their next request.
                registry.install(skills_v2)?;
                // Selecting conversations get a system delta removing its section; nothing is rewritten.
                registry.uninstall(&skills);
                // Restart: the host installs its extensions again; stored names resolve against them.
                Ok(harness)
            }
            .boxed()
        },

        // Section 7.3: a named subagent's spawn commit.
        spawn: tx_sequence(move |tx| {
            let subagent_tools = subagent_tools.clone();
            async move {
                // In subagentTool's spawn commit, after the name checks:
                let options = TaskOptions {
                    background: Some(true),
                    ..TaskOptions::new(TaskOwnership::Conversation)
                };
                let anchor = tx.create_task(&anchor(), JsonValue::Null, options).await?;
                // Owned by a task of the parent: starts as a copy of the parent's agent.
                let child = tx
                    .create_conversation(ConversationOwnership::Task { task_id: anchor })
                    .await?;
                let change = AgentChange {
                    extensions: Some(Some(ExtensionsChange::Edit {
                        add: None,
                        remove: Some(vec![subagent_tools]),
                    })),
                    instructions: Some(Some(format!(
                        "You are the subagent \"{}\". Answer the main agent's requests.",
                        name()
                    ))),
                    ..AgentChange::default()
                };
                configure(tx, child.id, &change).await
            }
            .boxed()
        }),

        // Section 9.3: a client's transcript over the windowed view.
        transcript: async {
            let conversation = conversation();
            let load: EntryLoader = {
                let conversation = conversation.clone();
                Arc::new(
                    move |query: EntryQuery,
                          limit: usize,
                          ctx: Context|
                          -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
                        let conversation = conversation.clone();
                        async move { conversation.entries(query, limit, None, &ctx).await }.boxed()
                    },
                )
            };
            let transcript = Arc::new(ConversationTranscript::new(load, None)?);
            let watch = conversation.watch(&context(), None).await?;
            render(transcript.merge(&watch.value()));
            {
                let transcript = transcript.clone();
                watch
                    .start(Arc::new(on_value(
                        move |call: ValueCall<ConversationView>, _| {
                            render(transcript.merge(&call.value));
                            async { Ok(()) }
                        },
                    )))
                    .map_err(AbortReason::error)?;
            }
            // A marker scrolled into view:
            render(transcript.load_earlier(&context()).await?);
            // Reconnect after a drop:
            let resumed = conversation.watch(&context(), transcript.resume()).await?;
            Ok(resumed)
        }
        .boxed(),

        // Section 4: table reads before the first table write; documents stay usable.
        table_rules: async move {
            session()
                .commit(
                    tx_change(move |tx| {
                        async move {
                            let conversation = tx.conversation(conversation_id()).await?; // table read
                            let live = tx
                                .doc(&LIVE_DOC.erased(), DocArgs::owned(conversation_id()), None)
                                .await?;

                            tx.append_entry(conversation_id(), message()).await?; // first table write
                            live.delete("generation").map_err(thrown)?; // document mutation remains valid
                            let options = TaskOptions {
                                conversation_id: Some(conversation_id()),
                                ..TaskOptions::new(TaskOwnership::Conversation)
                            };
                            // Further table writes are fine.
                            tx.create_task(&follow, json!({}), options).await?;
                            let _ = conversation;
                            Ok(())
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await
        }
        .boxed(),

        // Section 3.4: drafts are revoked after their commit.
        revoked_draft: async {
            let escaped = session()
                .commit(
                    tx_change(|tx| {
                        async move {
                            tx.doc(&LIVE_DOC.erased(), DocArgs::owned(conversation_id()), None)
                                .await
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await?;
            escaped.delete("generation").map_err(thrown)?; // throws: the draft was revoked
            Ok(())
        }
        .boxed(),
    };
    Examples {
        sequences,
        payment,
        tests_after_edits,
        approvals,
        research,
        run_ci,
        parking_subagent,
        ask_person,
    }
}

#[test]
fn compiles_the_spec_s_usage_examples() {
    // `examples` returns a value with `sequences`.
    let sequences = |examples: Examples| examples.sequences;
    let examples: fn() -> Examples = examples;
    let _ = (sequences, examples);
    assert_eq!(
        std::mem::size_of::<fn() -> Examples>(),
        std::mem::size_of::<usize>()
    );
}
