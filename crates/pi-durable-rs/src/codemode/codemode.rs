//! Durable code mode: a tool that runs model-written JavaScript in a QuickJS sandbox, whose script survives a restart.
//!
//! Problem: a script is in-memory VM state. A restart while
//!
//! ```text
//! const results = await Promise.all(paths.map((path) => tools.read({ path })));
//! ```
//!
//! waits for the last of 200 reads would lose the script and every read it made.
//!
//! Solution: deterministic replay (`CodemodeSandboxBase::start()` in pi-codemode). The VM only runs when the host hands
//! it a result; given the same start data, clock, seed, and results in the same order, it makes the same calls with
//! the same arguments. The tool is replay-safe: after a restart, `execute()` runs again, starts the script again from
//! the stored start data, and hands it the results it got before, in the order it got them, from a journal written
//! before each delivery. Nested tool calls reattach to their tasks by key (`c<VM call id>`), so they never run twice
//! unless their own replay policy reruns them; their results come from `NestedCallDoc`. Then the script continues live.
//!
//! Documents, scoped to the code mode call's task and gone when it settles:
//! - `pi.codemode.run`: the start data, written once before the VM starts, and the outcome, written once when the call
//!   decides it (with the store writes, in one transaction), so a rerun after that returns it without a VM.
//! - `pi.codemode.journal`: one entry per delivered result, in delivery order: the VM call ID, the clock value, the
//!   calls the VM had issued after processing it (once acknowledged), and a global's outcome, which nothing else stores.
//!
//! Each result's acknowledged call count is recorded with the next journal commit, or at once when the VM has processed
//! everything delivered: a script waiting on a long call is where a restart usually finds it. A sequential script
//! therefore costs one journal commit and one count commit per result, on top of its nested calls' own; that is the
//! price of checking the most common crash point.
//!
//! A call is launched only once the count of calls issued in the drain that made it is committed. So every key an
//! earlier attempt admitted is at most its last recorded count; a replay checks every recorded count, so when it
//! releases its calls it has made every call an earlier attempt could have admitted, and later calls are new.
//!
//! A rerun refuses to replay (no new nested calls; nested calls admitted earlier may still resume on their own and are
//! aborted by the call's cleanup) when this module's version or the VM's fingerprint changed, when the deadline passed,
//! or when the script diverges: it makes another call, or calls in another order, than the journal says. Each ends the
//! call with an error result.
//!
//! The same replay lets a script wait without a process. A script that waits on nothing but nested calls a gate or the
//! tool itself parked (`check_park()`) parks too: the VM stops, nothing is decided, and the call waits on those calls'
//! tasks with policy `any`. Their status reaches the call through one watch of `pi.live` (`nested_status.rs`). A wake
//! runs `execute()` again, which replays the script and delivers the calls that ended meanwhile in the order they
//! ended. A script with `timeout_ms` parks beside a deadline task (`deadline.rs`).
//!
//! `CodemodeCall` runs as one loop inside `execute()`: the sandbox's callbacks (`onStarted`, `onCall`, `onIdle`) arrive
//! over a channel, each future the call starts is an event the loop handles when it completes, and continuations after
//! an already resolved gate wait in a queue the loop drains after each event. Each callback carries the run's
//! `finished` as it was when the sandbox made it, since the loop sees it later. Futures still in flight when the
//! script's result arrives are dropped.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};

use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use indexmap::{IndexMap, IndexSet};
use pi_durable_rs_ai::types::{
    ConstrainedSamplingConfig, GrammarFormat, TextContent, TextOrImageContent,
    ToolConstrainedSampling,
};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::{Draft, Json};
use pi_durable_rs_chord::json::{JsonValue, TypeError};
use pi_durable_rs_chord::watch::PlainError;
use pi_durable_rs_codemode::discovery::{DiscoveryGlobal, discover};
use pi_durable_rs_codemode::types::{CodemodeHostCallTarget, CodemodeResultErr, False, True};
use pi_durable_rs_codemode::{
    CODEMODE_SOURCE_GRAMMAR, CodemodeDeclaredGlobal, CodemodeDeclaredTool, CodemodeError,
    CodemodeErrorKind, CodemodeHostCall, CodemodeOutcome, CodemodeResult, CodemodeRun,
    CodemodeRunOptions, CodemodeSandbox, CodemodeSandboxBase, CodemodeSandboxError,
    parse_codemode_source, pending_namespace_of, to_codemode_identifier,
};
use pi_durable_rs_js::{AbortController, AbortReason, utf16_len, utf16_slice};
use pi_durable_rs_schema::builders::{obj, str};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::codemode::deadline::{
    CODEMODE_DEADLINE_TASK, CodemodeDeadlineInput, DEADLINE_KEY, disarm_deadline,
};
use crate::codemode::describe::{
    DEFAULT_CODEMODE_INLINE_BUDGET, SectionTools, codemode_description, codemode_section,
    discovery_catalog, sample_of,
};
use crate::codemode::models::{
    CATALOG_GLOBALS, CODEMODE_INTERNAL_PREFIX, GENERATE_IMAGES_TOOL, MAX_CONCURRENT_MODEL_CALLS,
    MODEL_CALLS, catalog_call, create_model_tools, model_call_arguments, model_call_tool,
};
use crate::codemode::nested_status::{NestedStatusWatch, parked_status};
use crate::codemode::output::{
    CallSummary, DEFAULT_MAX_OUTPUT_TOKENS, FormatOptions, Limits, OutputData, OutputFile,
    OutputFileResult, format_result,
};
use crate::documents::define_doc;
use crate::env::{ExecutionEnv, FileContent};
use crate::errors::error_message;
use crate::harness::define::{define_extension, define_tool, hook, section};
use crate::harness::namespaces::pending_namespaces;
use crate::harness::tool::{NESTED_CALL_DOC, NestedCallState, TOOL_TASK, ToolTaskInput};
use crate::harness::types::{
    AnyTask, CommitValue, Extension, HookApi, JsonMap, NestedCallOptions, NestedToolCall,
    NestedToolExecutionResult, ToolCaller, ToolDiagnostic, ToolDiagnosticSeverity,
    ToolExecutionApi, ToolExecutionResult, ToolHookCall, ToolHooks, ToolOutputLimits, ToolPark,
    ToolRegistration, ToolReplay, ToolReturn, ToolTaskOptions,
};
use crate::types::{
    CommonDocDefinition, ConversationDocToken, DocArgs, DocDefinition, DocumentFork,
    DocumentHistory, DocumentSemantics, Id, JoinPolicy, TaskDocToken, TaskId, TaskOptions,
    TaskOwnership, TaskRecord, TaskState, Tx,
};

/// Version of everything in this module that turns stored results into what a script sees: result mapping, globals,
/// start data. Bump it when that changes, so a call started before an upgrade is not replayed by different code.
pub const CODEMODE_MODULE_VERSION: f64 = 3.0;

pub const CODEMODE_TOOL_NAME: &str = "codemode";

/// One tool as the script sees it: `tools.<jsName>`. `hidden`: an internal tool of this extension (`pi.codemode.*`),
/// which scripts reach only through a global such as `models.classify()`; never in `tools`, `ALL_TOOLS`, or tool
/// search.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeclaredTool {
    name: String,
    js_name: String,
    description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hidden: Option<bool>,
}

/// A global of the start data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct StartGlobal {
    name: String,
    spread: bool,
}

/// What a call starts with; a rerun starts the VM from exactly this.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Start {
    version: f64,
    started_at: f64,
    seed: u32,
    /// `startedAt + timeout_ms` when the script set one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deadline: Option<f64>,
    tools: Vec<DeclaredTool>,
    /// Namespaces whose tools may still arrive (`ToolNamespace::pending`): the script calls their tools by name.
    /// Defaults so that a start of an older version reads back and ends at the version check.
    #[serde(default)]
    pending_namespaces: Vec<String>,
    globals: Vec<StartGlobal>,
    /// `max_output_tokens` of the script's options line, else `CodemodeToolOptions::max_output_tokens`, else the
    /// default.
    max_output_tokens: f64,
    store: Map<String, Value>,
    /// The VM's fingerprint, recorded by the first run before any call is admitted. Written after the rest, as its
    /// own change, so it comes last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fingerprint: Option<String>,
}

/// `pi.codemode.run`: the start data, the directory of the result's files (the full output, images), created once
/// so a rerun writes the same files again, and the outcome, decided once.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    start: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<JsonValue>,
}

fn never_checkpoint() -> crate::types::CheckpointWhen {
    Arc::new(|_, _, _| Ok(false))
}

pub static CODEMODE_RUN_DOC: LazyLock<TaskDocToken<RunState>> = LazyLock::new(|| {
    define_doc(DocDefinition {
        common: CommonDocDefinition {
            kind: "pi.codemode.run".to_owned(),
            version: 1,
            migrate: None,
            // The document retires with its task.
            checkpoint_when: never_checkpoint(),
        },
        semantics: DocumentSemantics::Task,
        initial: Arc::new(|| Ok(Json::from(serde_json::json!({})))),
        _value: std::marker::PhantomData,
    })
    .expect("pi.codemode.run is a valid document definition")
});

/// A global's call and outcome; a tool's result is its nested call's.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct JournalGlobal {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    args: Option<JsonValue>,
    outcome: JsonValue,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JournalEntry {
    /// The VM's call ID. Its result is the entry's position + 1 (`seq`).
    id: u64,
    /// The VM clock while it processes this result.
    at: f64,
    /// Calls the VM had issued after processing this result; absent until acknowledged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    issued_after: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    global: Option<JournalGlobal>,
}

/// `pi.codemode.journal`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalState {
    entries: Vec<JournalEntry>,
    /// Calls the VM had issued after the script's first run, before any result; absent until acknowledged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_issued: Option<u64>,
}

pub static CODEMODE_JOURNAL_DOC: LazyLock<TaskDocToken<JournalState>> = LazyLock::new(|| {
    define_doc(DocDefinition {
        common: CommonDocDefinition {
            kind: "pi.codemode.journal".to_owned(),
            version: 1,
            migrate: None,
            // The document retires with its task.
            checkpoint_when: never_checkpoint(),
        },
        semantics: DocumentSemantics::Task,
        initial: Arc::new(|| Ok(Json::from(serde_json::json!({ "entries": [] })))),
        _value: std::marker::PhantomData,
    })
    .expect("pi.codemode.journal is a valid document definition")
});

/// `pi.codemode.store`'s value.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StoreState {
    pub values: Map<String, Value>,
}

/// What scripts keep with `store()` and read with `load()`, per conversation. Rewindable and copied as of the fork
/// point, so a fork sees the values as they were when its entry was committed.
pub static CODEMODE_STORE_DOC: LazyLock<ConversationDocToken<StoreState>> = LazyLock::new(|| {
    define_doc(DocDefinition {
        common: CommonDocDefinition {
            kind: "pi.codemode.store".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_value, _ops, info| Ok(info.deltas_since_base >= 64)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::AsOf,
        },
        initial: Arc::new(|| Ok(Json::from(serde_json::json!({ "values": {} })))),
        _value: std::marker::PhantomData,
    })
    .expect("pi.codemode.store is a valid document definition")
});

/// `CodemodeNestedCall.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CodemodeNestedCallStatus {
    Running,
    Ok,
    Error,
    Cancelled,
}

impl CodemodeNestedCallStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
        }
    }
}

/// One tool call a script made, as the code mode call's details show it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeNestedCall {
    /// The VM's number for the call; its nested call ID is `<callId>/c<id>`.
    pub id: u64,
    pub name: String,
    /// Compact JSON of the arguments, cut for display.
    pub args: String,
    pub status: CodemodeNestedCallStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    /// What the call acted on (`NestedToolExecutionResult.subject`, from `ToolRegistration.subject`: a file tool's
    /// `{ path }`), kept whole where `args` is cut; absent when its result has none (see there) and for a call without
    /// a result (`cancelled`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<JsonMap>,
    /// Error text, cut for display.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The code mode call's details, in its result: its tool calls in the order it made them, with their status. Calls to
/// globals are not listed. While the script runs, UIs show its nested calls from `pi.live.nestedTools`, so the list is
/// written once, with the result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeToolDetails {
    pub calls: Vec<CodemodeNestedCall>,
    /// Temp file with the complete text output, when the output was cut to its token budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_output_path: Option<String>,
}

const ARGS_PREVIEW_CHARS: usize = 200;
const ERROR_PREVIEW_CHARS: usize = 500;
const MAX_TRUNCATION_EXAMPLES: usize = 5;
const MAX_TRUNCATION_MESSAGE_CHARS: usize = 2048;

fn cut(text: &str, max: usize) -> String {
    if utf16_len(text) > max {
        format!("{}...", utf16_slice(text, 0, Some(max as isize - 3)))
    } else {
        text.to_owned()
    }
}

/// `CodemodeGlobal.execute`: the call's arguments (`None` for `undefined`), and what the call resolves with (`None`
/// for `undefined`).
pub type CodemodeGlobalExecute = Arc<
    dyn Fn(
            Option<JsonValue>,
            Arc<dyn ToolExecutionApi>,
            Context,
        ) -> BoxFuture<'static, Result<Option<JsonValue>, AbortReason>>
        + Send
        + Sync,
>;

/// A function scripts call as a top-level global; its result is journaled.
#[derive(Clone)]
pub struct CodemodeGlobal {
    pub name: String,
    pub spread: Option<bool>,
    pub execute: CodemodeGlobalExecute,
}

impl std::fmt::Debug for CodemodeGlobal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodemodeGlobal")
            .field("name", &self.name)
            .field("spread", &self.spread)
            .finish_non_exhaustive()
    }
}

static CODEMODE_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([("code", str().description("Raw JavaScript source.").into())])
        .open()
        .into_value()
});

/// The code mode tool's arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodemodeToolInput {
    pub code: String,
}

/// What runs the scripts: `CodemodeSandbox`, a `CodemodeSandboxBase`, or a host's wrapper around one.
pub trait CodemodeSandboxStart: Send + Sync {
    fn start(
        &self,
        code: &str,
        options: CodemodeRunOptions,
    ) -> Result<Arc<dyn CodemodeRun>, CodemodeSandboxError>;
}

impl CodemodeSandboxStart for CodemodeSandboxBase {
    fn start(
        &self,
        code: &str,
        options: CodemodeRunOptions,
    ) -> Result<Arc<dyn CodemodeRun>, CodemodeSandboxError> {
        CodemodeSandboxBase::start(self, code, options)
    }
}

impl CodemodeSandboxStart for CodemodeSandbox {
    fn start(
        &self,
        code: &str,
        options: CodemodeRunOptions,
    ) -> Result<Arc<dyn CodemodeRun>, CodemodeSandboxError> {
        CodemodeSandboxBase::start(self, code, options)
    }
}

#[derive(Clone)]
pub struct CodemodeToolOptions {
    /// Runs the scripts.
    pub sandbox: Arc<dyn CodemodeSandboxStart>,
    /// Estimated tokens the tool declarations in the `codemode` section may use. Default 0: namespaces and names only.
    pub inline_budget: Option<usize>,
    /// Give scripts `models.*`: the model catalog, classifiers, and image generation. Default true.
    pub models: Option<bool>,
    /// The token budget of a script's output when its options line sets no `max_output_tokens`; default
    /// `DEFAULT_MAX_OUTPUT_TOKENS`. A rerun keeps the budget its script started with.
    pub max_output_tokens: Option<u64>,
    /// Host functions scripts call as globals.
    pub globals: Option<Vec<CodemodeGlobal>>,
}

impl CodemodeToolOptions {
    /// Options with only the sandbox.
    pub fn new(sandbox: Arc<dyn CodemodeSandboxStart>) -> Self {
        Self {
            sandbox,
            inline_budget: None,
            models: None,
            max_output_tokens: None,
            globals: None,
        }
    }
}

/// Outputs bounded by the script's own token budget; the Harness's limits only stop a runaway.
const OUTPUT_LIMITS: Limits = Limits {
    max_bytes: 4.0 * 1024.0 * 1024.0,
    max_lines: 100_000.0,
};

/// The code mode tool. Scripts call the conversation's callable tools as `tools.<name>(args)`.
pub fn create_codemode_tool(options: CodemodeToolOptions) -> ToolRegistration {
    let models = options.models != Some(false);
    let mut variants = IndexMap::new();
    variants.insert(
        GrammarFormat::OpenaiLark,
        CODEMODE_SOURCE_GRAMMAR.to_owned(),
    );
    define_tool(ToolRegistration {
        name: CODEMODE_TOOL_NAME.to_owned(),
        description: codemode_description(models),
        parameters: CODEMODE_SCHEMA.clone(),
        // Capable models write the script as raw text instead of a JSON-escaped string; pi-ai applies it only for
        // them.
        constrained_sampling: Some(ToolConstrainedSampling::Config(
            ConstrainedSamplingConfig::Grammar { variants },
        )),
        namespace: None,
        replay: Some(ToolReplay::Safe),
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        subject: None,
        callers: Some(vec![ToolCaller::Model]),
        deferred: false,
        output_limits: Some(ToolOutputLimits {
            max_bytes: Some(OUTPUT_LIMITS.max_bytes),
            max_lines: Some(OUTPUT_LIMITS.max_lines),
            retain: None,
        }),
        execute: Arc::new(move |args, api, context| {
            let options = options.clone();
            async move {
                let code = args
                    .get("code")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_owned();
                CodemodeCall::new(options, api, context)
                    .execute(&code)
                    .await
            }
            .boxed()
        }),
        cancel: None,
    })
}

/// The `codemode` extension: the code mode tool, and the `codemode` prompt section listing the tools scripts can
/// call that the model is not offered directly.
pub fn create_codemode_extension(options: CodemodeToolOptions) -> Extension {
    let budget = options
        .inline_budget
        .unwrap_or(DEFAULT_CODEMODE_INLINE_BUDGET);
    let mut tools = vec![create_codemode_tool(options.clone())];
    if options.models != Some(false) {
        tools.extend(create_model_tools());
    }
    let mut extension = Extension::new("codemode");
    extension.tools = Some(tools);
    // The timer of a parked script with `timeout_ms`: without it, such a script never parks.
    extension.tasks = Some(vec![AnyTask::new(CODEMODE_DEADLINE_TASK.clone())]);
    extension.hooks = Some(vec![hook(
        &TOOL_TASK,
        ToolHooks {
            after_tool: Some(Arc::new(|call, result, api, context| {
                script_only_hint(call, result, api, context).boxed()
            })),
            ..ToolHooks::default()
        },
    )]);
    extension.sections = Some(vec![section(
        "codemode",
        Arc::new(move |input, _context| {
            // Deferred tools are found with `api()`, also once `tool_search` offered them, so loading one leaves the
            // section as it was; the tools the model is offered it knows already, but for what they resolve to in
            // scripts.
            let (offered, callable): (Vec<ToolRegistration>, Vec<ToolRegistration>) = input
                .agent
                .callable
                .iter()
                .filter(|tool| !tool.name.starts_with(CODEMODE_INTERNAL_PREFIX) && !tool.deferred)
                .cloned()
                .partition(|tool| {
                    input
                        .agent
                        .tools
                        .iter()
                        .any(|candidate| candidate.name == tool.name)
                });
            let text = codemode_section(
                SectionTools {
                    callable: &callable,
                    offered: &offered,
                },
                &input.agent.extensions,
                budget,
            );
            async move { Ok(text) }.boxed()
        }),
        None,
    )]);
    define_extension(extension)
}

/// A model-issued call of a tool only scripts may call fails `tool_unavailable` with the bare "Tool X is not
/// available": models call such tools directly, since the `codemode` section names them, and without saying where the
/// tool is the model retries blind. Its diagnostic says to call it from a script, while the model is offered code mode
/// and not the tool (a tool installed during the run is offered by the next request).
async fn script_only_hint(
    call: ToolHookCall,
    result: ToolExecutionResult,
    api: Arc<dyn HookApi>,
    context: Context,
) -> Result<Option<ToolExecutionResult>, AbortReason> {
    // Every result passes here: the agent is read only for a direct call that failed to resolve.
    if call.parent.is_some() || call.call.name.starts_with(CODEMODE_INTERNAL_PREFIX) {
        return Ok(None);
    }
    let diagnostics = result.diagnostics.clone().unwrap_or_default();
    // A result rebuilt from the call's slot ends with the Harness's own diagnostic.
    let Some(index) = diagnostics
        .iter()
        .rposition(|diagnostic| diagnostic.code.as_deref() == Some("tool_unavailable"))
    else {
        return Ok(None);
    };
    // In an abort handler the agent may not resolve, as `tool_for_limits` knows; the result then stays as it is.
    let Ok(agent) = api.agent(&context).await else {
        return Ok(None);
    };
    let name = &call.call.name;
    if !agent
        .tools
        .iter()
        .any(|tool| tool.name == CODEMODE_TOOL_NAME)
        || agent.tools.iter().any(|tool| &tool.name == name)
        || !agent.callable.iter().any(|tool| &tool.name == name)
    {
        return Ok(None);
    }
    let message = format!(
        "Tool {name} is not available as a direct tool call: call it from a {CODEMODE_TOOL_NAME} script, as `await tools.{}(args)`",
        to_codemode_identifier(name)
    );
    let mut diagnostics = diagnostics;
    diagnostics[index] = ToolDiagnostic {
        message,
        ..diagnostics[index].clone()
    };
    Ok(Some(ToolExecutionResult {
        diagnostics: Some(diagnostics),
        ..result
    }))
}

/// What a script gets for a nested call, as in the coding agent. A tool with a schema resolves with its value, also on
/// an error result that carries one (`bash`'s `{ output, exitCode }` for a nonzero exit); a schema-less tool
/// resolves with its text output, images left out, as its declaration says. Any other error rejects, with its text: a
/// schema-less tool's output, else its error diagnostics.
fn outcome_of(name: &str, structured: bool, result: &NestedToolExecutionResult) -> CodemodeOutcome {
    let value = if structured {
        result.structured_output.clone()
    } else {
        Some(JsonValue::String(text_of(
            result.structured_output.as_ref(),
        )))
    };
    if !result.is_error || (structured && value.is_some()) {
        return CodemodeOutcome::Ok { ok: True, value };
    }
    let message = match (&value, structured) {
        (Some(JsonValue::String(text)), false) => text.clone(),
        _ => String::new(),
    };
    let diagnostics = result
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.severity == ToolDiagnosticSeverity::Error)
        .map(|diagnostic| diagnostic.message.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let message = if !message.is_empty() {
        message
    } else if !diagnostics.is_empty() {
        diagnostics
    } else {
        format!("Tool {name} failed")
    };
    CodemodeOutcome::Err {
        ok: False,
        message,
        properties: value.map(|value| {
            let mut properties = Map::new();
            properties.insert("structuredOutput".to_owned(), value);
            properties
        }),
    }
}

/// The text of a schema-less tool's collapsed output: a string, one image, or an array of text and image blocks.
fn text_of(value: Option<&JsonValue>) -> String {
    match value {
        Some(JsonValue::String(text)) => text.clone(),
        Some(JsonValue::Array(items)) => items
            .iter()
            .filter(|item| item.get("type") == Some(&JsonValue::from("text")))
            .filter_map(|item| item.get("text").and_then(JsonValue::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn error_result(message: impl Into<String>) -> ToolExecutionResult {
    ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(message.into()))].into()),
        is_error: Some(true),
        ..ToolExecutionResult::default()
    }
}

fn plain_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

fn draft_error(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

fn json_error(error: serde_json::Error) -> AbortReason {
    AbortReason::error(error)
}

/// A tool result as code mode stores it: `output`, `isError`, `diagnostics` when set, then `details`, the key order
/// the TypeScript pi-durable writes.
fn result_json(result: &ToolExecutionResult) -> JsonValue {
    let mut object = Map::new();
    if let Some(output) = &result.output {
        object.insert(
            "output".to_owned(),
            serde_json::to_value(output).unwrap_or(JsonValue::Null),
        );
    }
    if let Some(is_error) = result.is_error {
        object.insert("isError".to_owned(), JsonValue::Bool(is_error));
    }
    if let Some(diagnostics) = &result.diagnostics {
        object.insert(
            "diagnostics".to_owned(),
            serde_json::to_value(diagnostics).unwrap_or(JsonValue::Null),
        );
    }
    if let Some(details) = &result.details {
        object.insert("details".to_owned(), details.clone());
    }
    JsonValue::Object(object)
}

/// A stored result, read back.
fn stored_result(value: JsonValue) -> Result<ToolExecutionResult, AbortReason> {
    pi_durable_rs_js::from_value(value).map_err(json_error)
}

/// `tx.doc(token, owner)`.
async fn doc<O: Id>(
    tx: &dyn Tx,
    token: &crate::documents::AnyDocToken,
    owner: O,
) -> Result<Draft, AbortReason> {
    tx.doc(token, DocArgs::owned(owner), None).await
}

/// One commit of the call's task, its change returning `T`.
fn commit<T: Send + 'static>(
    api: &Arc<dyn ToolExecutionApi>,
    context: &Context,
    change: crate::types::CommitChangeFn<'static, T>,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    let committed = api.commit(
        Box::new(move |tx| {
            let changed = change(tx);
            async move { changed.await.map(|value| Box::new(value) as CommitValue) }.boxed()
        }),
        context,
        None,
    );
    async move {
        let value = committed.await?;
        Ok(*value
            .downcast::<T>()
            .expect("a commit returns its change's value"))
    }
    .boxed()
}

/// What the first commit found.
enum Found {
    Done(ToolExecutionResult),
    Started {
        start: Start,
        journal: Vec<JournalEntry>,
        first_issued: Option<u64>,
        rerun: bool,
    },
}

/// What the sandbox reported, with the run's `finished` as it was then.
enum VmMessage {
    Started(String),
    Call {
        call: CodemodeHostCall,
        finished: bool,
    },
    Idle {
        seq: u64,
        issued: u64,
        finished: bool,
    },
}

/// A finished call waiting for its journal commit.
struct Queued {
    id: u64,
    at: f64,
    outcome: CodemodeOutcome,
    global: Option<JournalGlobal>,
}

/// A future of the call that ended.
enum Event {
    FingerprintMismatchDecided(Result<(), AbortReason>),
    FingerprintRecorded(Result<(), AbortReason>),
    /// A tool call's nested call is started or found by its key; its result is still to come.
    ToolAdmitted {
        call: CodemodeHostCall,
        purpose: Purpose,
        admitted: Result<Admitted, AbortReason>,
    },
    ToolEnded {
        call: CodemodeHostCall,
        purpose: Purpose,
        live: bool,
        result: Result<Box<NestedToolExecutionResult>, AbortReason>,
    },
    ReleaseChecked {
        calls: Vec<CodemodeHostCall>,
        found: Result<Vec<Earlier>, AbortReason>,
    },
    /// `deliver_ended()`: the results of the calls that ended while no VM ran, in delivery order, up to the first that
    /// failed or the call stopping.
    EndedDelivered {
        calls: Vec<CodemodeHostCall>,
        launched: Vec<CodemodeHostCall>,
        results: Vec<Result<Box<NestedToolExecutionResult>, AbortReason>>,
    },
    LaunchedGlobal {
        call: CodemodeHostCall,
        result: Result<CodemodeOutcome, AbortReason>,
    },
    Pumped {
        batch: Vec<Queued>,
        acks: Vec<(u64, u64)>,
        result: Result<(), AbortReason>,
    },
    Diverged {
        message: String,
        result: Result<(), AbortReason>,
    },
    /// The status watch is armed, or could not be.
    Armed(Result<(), AbortReason>),
}

/// Why a tool call runs: replayed from the journal, or live.
#[derive(Clone, Copy)]
enum Purpose {
    Replay,
    Launch,
}

/// A nested call started without waiting for it, with the model slot it holds until its result.
struct Admitted {
    nested: Arc<dyn NestedToolCall>,
    /// An internal tool's model slot; other tools hold none.
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// What an earlier attempt made under a call's key (`earlier()`).
enum Earlier {
    /// No call under its key: a new one.
    None,
    /// This call, still live.
    Same,
    /// This call, ended then (Harness clock).
    Ended { ended_at: f64 },
    /// Another call: another target, tool, or arguments.
    Other { made: String },
}

/// What a nested result leaves on the call's result, without the result itself: a stored result may be large, and
/// a timeout reads these inside a transaction.
struct CallEnd {
    /// Images a `models.generateImages()` result holds; none for any other call.
    images: usize,
    /// A schema-less tool's truncation and spill notices.
    notes: Vec<ToolDiagnostic>,
    row: RowEnd,
}

/// How a call's row ends: an error result is an error row, also when the script got its value (bash's nonzero exit).
struct RowEnd {
    is_error: bool,
    duration_ms: Option<f64>,
    error: Option<String>,
    subject: Option<JsonMap>,
}

impl CallEnd {
    fn of(
        call: &CodemodeHostCall,
        outcome: &CodemodeOutcome,
        result: &NestedToolExecutionResult,
    ) -> Self {
        let error = match outcome {
            CodemodeOutcome::Err { message, .. } => message.clone(),
            CodemodeOutcome::Ok { .. } => result
                .diagnostics
                .iter()
                .filter(|diagnostic| diagnostic.severity == ToolDiagnosticSeverity::Error)
                .map(|diagnostic| diagnostic.message.as_str())
                .collect::<Vec<_>>()
                .join("\n"),
        };
        // From the result: a pending namespace's tool was not declared when the script started.
        let notes = if result.structured {
            Vec::new()
        } else {
            result
                .diagnostics
                .iter()
                .filter(|note| matches!(note.code.as_deref(), Some("truncated" | "full_output")))
                .cloned()
                .collect()
        };
        Self {
            images: images_of(call, result),
            notes,
            row: RowEnd {
                is_error: result.is_error,
                duration_ms: result.duration_ms,
                error: (result.is_error && !error.is_empty())
                    .then(|| cut(&error, ERROR_PREVIEW_CHARS)),
                subject: result.subject.clone(),
            },
        }
    }
}

/// A continuation that runs after a resolved promise: `gate.then(...)`, or `release()` after `await this.gate`.
enum Microtask {
    ReplayTool(CodemodeHostCall),
    DeliverReplayed,
    Release,
}

/// A global a script can call.
enum Global<'a> {
    Discovery(DiscoveryGlobal),
    /// One of the model catalog's [`CATALOG_GLOBALS`].
    Catalog,
    Host(&'a CodemodeGlobal),
}

/// One execution of the code mode tool: a first run, or a rerun after a restart that replays the journal.
struct CodemodeCall {
    options: CodemodeToolOptions,
    api: Arc<dyn ToolExecutionApi>,
    context: Context,
    controller: AbortController,
    run: Option<Arc<dyn CodemodeRun>>,
    start: Option<Start>,
    /// The journal as this attempt found it; replay delivers exactly these.
    replayed: Vec<JournalEntry>,
    /// Entries in the journal, replayed and live; the next delivery is `length + 1`.
    journal_length: u64,
    /// Replayed entries delivered so far.
    next_replayed: usize,
    replaying: bool,
    /// Whether an earlier attempt ran this call: its nested call keys may already exist.
    rerun: bool,
    /// Whether live calls may launch; before, they are held (see `release()`).
    released: bool,
    /// The count an earlier attempt recorded after the script's first run.
    first_issued: Option<u64>,
    /// The highest issued count known to be committed: calls up to it may launch.
    durable_issued: u64,
    /// Live calls waiting for their issued count to be committed.
    waiting: Vec<CodemodeHostCall>,
    /// Journal index of each replayed call ID.
    replay_index: HashMap<u64, usize>,
    /// Calls the VM issued so far; its call IDs are 1, 2, ...
    issued: u64,
    /// Replay: results of journaled calls, ready to deliver in journal order.
    ready: HashMap<u64, CodemodeOutcome>,
    /// Replay: calls the journal does not have, admitted once replay is done.
    held: Vec<CodemodeHostCall>,
    /// Live: finished calls waiting for their journal commit.
    queue: Vec<Queued>,
    /// Acknowledged counts to record, by result number (0: the script's first run).
    acks: IndexMap<u64, u64>,
    committing: bool,
    /// Set once the call decided an outcome other than the script's own (divergence, mismatch) or failed.
    ended: Option<ToolExecutionResult>,
    failure: Option<AbortReason>,
    /// `ended` or `failure` is set, for the futures that check it.
    halted: Arc<AtomicBool>,
    /// `models.classify()`/`generateImages()` calls in flight, and those waiting for a slot.
    model_slots: Arc<tokio::sync::Semaphore>,
    /// Images `models.generateImages()` returned, to notice a script that never shows them.
    generated_images: usize,
    /// The script's tool calls for `details`, by VM call ID.
    rows: IndexMap<u64, CodemodeNestedCall>,
    /// Only the first few truncated calls in call order, even if they finish (or replay) in another order.
    truncations: Vec<(u64, String)>,
    truncated_calls: usize,
    /// Whether the VM's fingerprint is checked or recorded; nothing is delivered or admitted before.
    gate_open: bool,
    /// Continuations waiting for the gate.
    gate_waiters: Vec<Microtask>,
    /// Continuations to run once the current event is handled.
    microtasks: VecDeque<Microtask>,
    /// Futures in flight.
    tasks: FuturesUnordered<BoxFuture<'static, Event>>,
    /// Live tool calls whose result the script has not got yet, admitted under their keys: VM call ID to task.
    outstanding: IndexMap<u64, TaskId>,
    /// The VM's last report that it waits: having processed result `seq`, it had issued `issued` calls.
    idle: Option<(u64, u64)>,
    /// The park's tasks, once the call decided to park (the first decision wins). Deciding stops the VM, so the run is
    /// finished (`stopped`): nothing launches, journals, or delivers after, and the waits for nested results end with
    /// the invocation; the next attempt reads those results by key.
    parked: Option<Vec<TaskId>>,
    /// The nested calls' slot statuses, which notify `status_changed` when one may have parked; armed at the first
    /// script that could park.
    statuses: NestedStatusWatch,
    /// Holds one notice however many changes came since the last check: a check reads the slots as they are now.
    status_changed: Arc<tokio::sync::Notify>,
    /// Whether the status watch's arming started: once, and `Event::Armed` reports its end.
    arming: bool,
    /// The calls of `outstanding` not seen parked since they were admitted, in call order: a check reads from the
    /// first, which kept the last one from parking, and stops at the first not parked, so each call is read about once.
    unverified: IndexSet<u64>,
    /// Whether this attempt may park: a timed script only with a live deadline timer to wake it (`deadline.rs`).
    parkable: bool,
    /// The deadline task an earlier park of this call created; a commit that decides the outcome disarms it.
    deadline: Option<TaskId>,
}

impl CodemodeCall {
    fn new(options: CodemodeToolOptions, api: Arc<dyn ToolExecutionApi>, context: Context) -> Self {
        let status_changed = Arc::new(tokio::sync::Notify::new());
        let statuses = NestedStatusWatch::new(api.clone(), {
            let status_changed = status_changed.clone();
            Arc::new(move || status_changed.notify_one())
        });
        Self {
            options,
            api,
            context,
            controller: AbortController::new(),
            run: None,
            start: None,
            replayed: Vec::new(),
            journal_length: 0,
            next_replayed: 0,
            replaying: false,
            rerun: false,
            released: false,
            first_issued: None,
            durable_issued: 0,
            waiting: Vec::new(),
            replay_index: HashMap::new(),
            issued: 0,
            ready: HashMap::new(),
            held: Vec::new(),
            queue: Vec::new(),
            acks: IndexMap::new(),
            committing: false,
            ended: None,
            failure: None,
            halted: Arc::new(AtomicBool::new(false)),
            model_slots: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_MODEL_CALLS)),
            generated_images: 0,
            rows: IndexMap::new(),
            truncations: Vec::new(),
            truncated_calls: 0,
            gate_open: false,
            gate_waiters: Vec::new(),
            microtasks: VecDeque::new(),
            tasks: FuturesUnordered::new(),
            outstanding: IndexMap::new(),
            idle: None,
            parked: None,
            statuses,
            status_changed,
            arming: false,
            unverified: IndexSet::new(),
            parkable: true,
            deadline: None,
        }
    }

    fn start(&self) -> &Start {
        self.start.as_ref().expect("the start data is read first")
    }

    fn aborted(&self) -> bool {
        self.context
            .abort_signal()
            .is_some_and(|signal| signal.aborted())
    }

    async fn execute(mut self, source: &str) -> Result<ToolReturn, AbortReason> {
        let returned = self.attempt(source).await;
        self.statuses.stop().await;
        returned
    }

    async fn attempt(&mut self, source: &str) -> Result<ToolReturn, AbortReason> {
        let parsed = parse_codemode_source(source).map_err(AbortReason::error)?;
        let code = parsed.code;
        let source_options = parsed.options;
        let api = self.api.clone();
        let context = self.context.clone();
        let agent = api.agent(&context).await?;
        let tools: Vec<DeclaredTool> = agent
            .callable
            .iter()
            .map(|tool| DeclaredTool {
                name: tool.name.clone(),
                js_name: to_codemode_identifier(&tool.name),
                description: sample_of(tool),
                hidden: tool
                    .name
                    .starts_with(CODEMODE_INTERNAL_PREFIX)
                    .then_some(true),
            })
            .collect();
        let pending = pending_namespaces(&agent.extensions);
        let mut models: Vec<&str> = Vec::new();
        if self.options.models != Some(false) {
            models.extend(CATALOG_GLOBALS);
            models.extend(MODEL_CALLS.iter().map(|(global, _)| *global));
        }
        let mut globals: Vec<StartGlobal> = DiscoveryGlobal::ALL
            .iter()
            .map(|global| global.name())
            .chain(models)
            .map(|name| StartGlobal {
                name: name.to_owned(),
                spread: true,
            })
            .collect();
        globals.extend(
            self.options
                .globals
                .iter()
                .flatten()
                .map(|global| StartGlobal {
                    name: global.name.clone(),
                    spread: global.spread == Some(true),
                }),
        );
        let now = api.now()?;
        let seed = {
            let mut bytes = [0u8; 4];
            pi_durable_rs_js::globals::get_random_values(&mut bytes);
            u32::from_le_bytes(bytes)
        };
        let task_id = api.task_id();
        let conversation_id = api.conversation_id();
        let timeout = source_options.timeout_ms.map(|timeout| timeout as f64);
        let max_output_tokens = source_options
            .max_output_tokens
            .or(self.options.max_output_tokens)
            .map_or(DEFAULT_MAX_OUTPUT_TOKENS, |tokens| tokens as f64);
        let found = commit::<Found>(
            &api,
            &context,
            Box::new(move |tx| {
                async move {
                    let run = doc(tx, &CODEMODE_RUN_DOC.erased(), task_id).await?;
                    if let Some(result) = run.get("result").map_err(draft_error)? {
                        return Ok(Found::Done(stored_result(result.to_value())?));
                    }
                    let existing = run.get("start").map_err(draft_error)?;
                    let rerun = existing.is_some();
                    let start = match existing {
                        Some(start) => {
                            pi_durable_rs_js::from_value(start.to_value()).map_err(json_error)?
                        }
                        None => {
                            let store =
                                doc(tx, &CODEMODE_STORE_DOC.erased(), conversation_id).await?;
                            let values = match store.get("values").map_err(draft_error)? {
                                Some(values) => match values.to_value() {
                                    JsonValue::Object(values) => values,
                                    _ => Map::new(),
                                },
                                None => Map::new(),
                            };
                            let start = Start {
                                version: CODEMODE_MODULE_VERSION,
                                started_at: now,
                                seed,
                                deadline: timeout.map(|timeout| now + timeout),
                                tools,
                                pending_namespaces: pending,
                                globals,
                                max_output_tokens,
                                store: values,
                                fingerprint: None,
                            };
                            let value = serde_json::to_value(&start).map_err(json_error)?;
                            run.set("start", Json::from(value)).map_err(draft_error)?;
                            start
                        }
                    };
                    let journal = doc(tx, &CODEMODE_JOURNAL_DOC.erased(), task_id).await?;
                    let state: JournalState = pi_durable_rs_js::from_value(
                        journal.value().map_err(draft_error)?.to_value(),
                    )
                    .map_err(json_error)?;
                    Ok(Found::Started {
                        start,
                        journal: state.entries,
                        first_issued: state.first_issued,
                        rerun,
                    })
                }
                .boxed()
            }),
        )
        .await?;
        let (start, journal, first_issued, rerun) = match found {
            Found::Done(done) => return Ok(ToolReturn::Result(done)),
            Found::Started {
                start,
                journal,
                first_issued,
                rerun,
            } => (start, journal, first_issued, rerun),
        };
        self.replay_index = journal
            .iter()
            .enumerate()
            .map(|(index, entry)| (entry.id, index))
            .collect();
        self.journal_length = journal.len() as u64;
        self.replaying = !journal.is_empty();
        self.rerun = rerun;
        self.first_issued = first_issued;
        // A loop, not spread arguments: a journal can hold more entries than a call takes arguments.
        self.durable_issued = journal
            .iter()
            .fold(first_issued.unwrap_or(0), |max, entry| {
                max.max(entry.issued_after.unwrap_or(0))
            });
        self.replayed = journal;
        self.start = Some(start);

        if let Some(until) = self.start().deadline {
            self.find_deadline(until).await?;
        }

        if self.start().version != CODEMODE_MODULE_VERSION {
            let message = format!(
                "The script cannot resume: it started under code mode version {}, this is {}.",
                pi_durable_rs_js::number_to_string(self.start().version),
                pi_durable_rs_js::number_to_string(CODEMODE_MODULE_VERSION)
            );
            return self
                .decide(error_result(message))
                .await
                .map(ToolReturn::Result);
        }
        let remaining = match self.start().deadline {
            Some(deadline) => Some(deadline - self.api.now()?),
            None => None,
        };
        if remaining.is_some_and(|remaining| remaining <= 0.0) {
            return self.timed_out().await.map(ToolReturn::Result);
        }

        // Removed when the run ends or its future is dropped.
        let _listener = context.abort_signal().and_then(|signal| {
            let controller = self.controller.clone();
            let reason = signal.clone();
            signal.add_abort_listener_or_run_guard(move || controller.abort(reason.reason()))
        });
        self.run_script(&code, remaining).await
    }

    /// Start the VM and handle what it reports until its result arrives; then end the call.
    async fn run_script(
        &mut self,
        code: &str,
        remaining: Option<f64>,
    ) -> Result<ToolReturn, AbortReason> {
        let status_changed = self.status_changed.clone();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<VmMessage>();
        let shared_run: Arc<OnceLock<Arc<dyn CodemodeRun>>> = Arc::new(OnceLock::new());
        let finished = {
            let shared_run = shared_run.clone();
            move || shared_run.get().is_some_and(|run| run.finished())
        };
        let start = self.start().clone();
        let on_started = {
            let sender = sender.clone();
            move |fingerprint| {
                let _ = sender.send(VmMessage::Started(fingerprint));
            }
        };
        let on_call = {
            let sender = sender.clone();
            let finished = finished.clone();
            move |call| {
                let _ = sender.send(VmMessage::Call {
                    call,
                    finished: finished(),
                });
            }
        };
        let on_idle = {
            let sender = sender.clone();
            move |seq, issued| {
                let _ = sender.send(VmMessage::Idle {
                    seq,
                    issued,
                    finished: finished(),
                });
            }
        };
        drop(sender);
        let run = self
            .options
            .sandbox
            .start(
                code,
                CodemodeRunOptions {
                    started_at: start.started_at,
                    seed: start.seed,
                    tools: Some(
                        start
                            .tools
                            .iter()
                            .filter(|tool| tool.hidden != Some(true))
                            .map(|tool| CodemodeDeclaredTool {
                                name: tool.name.clone(),
                                js_name: Some(tool.js_name.clone()),
                                description: Some(tool.description.clone()),
                            })
                            .collect(),
                    ),
                    globals: Some(
                        start
                            .globals
                            .iter()
                            .map(|global| CodemodeDeclaredGlobal {
                                name: global.name.clone(),
                                spread: Some(global.spread),
                            })
                            .collect(),
                    ),
                    pending_namespaces: Some(start.pending_namespaces.clone()),
                    store: Some(start.store.clone()),
                    signal: Some(self.controller.signal().clone()),
                    timeout_ms: remaining,
                    on_started: Some(Box::new(on_started)),
                    on_call: Box::new(on_call),
                    on_idle: Some(Box::new(on_idle)),
                },
            )
            .map_err(AbortReason::error)?;
        let _ = shared_run.set(run.clone());
        self.run = Some(run.clone());
        let mut result_future = {
            let run = run.clone();
            async move { run.result().await }.boxed()
        };
        let result = loop {
            tokio::select! {
                biased;
                Some(message) = receiver.recv() => self.on_message(message),
                Some(event) = self.tasks.next(), if !self.tasks.is_empty() => self.on_event(event),
                () = status_changed.notified() => self.check_park(),
                result = &mut result_future => break result,
            }
            self.run_microtasks();
        };
        // Drop what is still in flight: the call has its outcome, and the futures' API ends with it.
        self.tasks = FuturesUnordered::new();
        if let Some(failure) = self.failure.clone() {
            return Err(failure);
        }
        if let Some(ended) = self.ended.clone() {
            return Ok(ToolReturn::Result(ended));
        }
        if let Some(signal) = self.context.abort_signal() {
            signal.throw_if_aborted()?;
        }
        if let Some(parked) = self.parked.take() {
            return self.park(parked).await;
        }
        // Aborted, but not by this call: the host closed the sandbox, for example while shutting down before closing
        // the Harness. That decides nothing about the script: store nothing and end with this invocation, so a later
        // attempt replays it.
        if let CodemodeResult::Err(failed) = &result
            && failed.error.kind == CodemodeErrorKind::Aborted
            && !self.controller.signal().aborted()
        {
            if let Some(signal) = self.context.abort_signal() {
                signal.wait().await;
                signal.throw_if_aborted()?;
            }
            return Err(plain_error(
                "The code mode sandbox was closed while the script ran",
            ));
        }
        // A replay that ends where the live run went on is a divergence.
        // Within the replayed part, the first run included: a rerun without journal entries replays that much too.
        if let Some(during) = result.during()
            && self.rerun
            && during.seq <= self.replayed.len() as u64
        {
            // The live run went on: it acknowledged that result, or it made a call that later results answer, which
            // the replay never made.
            let acknowledged = if during.seq == 0 {
                !self.replayed.is_empty() || self.first_issued.is_some()
            } else {
                self.replayed
                    .get(during.seq as usize - 1)
                    .is_some_and(|entry| entry.issued_after.is_some())
            };
            let continued = acknowledged
                || self.replayed[during.seq as usize..]
                    .iter()
                    .any(|entry| entry.id > during.issued);
            if continued {
                return self
                    .decide(error_result(format!(
                        "The script took a different path when resumed after a restart: it ended after result {}, where it went on before.",
                        during.seq
                    )))
                    .await
                    .map(ToolReturn::Result);
            }
        }
        self.complete(result).await.map(ToolReturn::Result)
    }

    fn spawn(&mut self, future: impl std::future::Future<Output = Event> + Send + 'static) {
        self.tasks.push(future.boxed());
    }

    /// `promise.then(task)` on the gate.
    fn after_gate(&mut self, task: Microtask) {
        if self.gate_open {
            self.microtasks.push_back(task);
        } else {
            self.gate_waiters.push(task);
        }
    }

    fn open_gate(&mut self) {
        self.gate_open = true;
        let waiters = std::mem::take(&mut self.gate_waiters);
        self.microtasks.extend(waiters);
    }

    fn run_microtasks(&mut self) {
        while let Some(task) = self.microtasks.pop_front() {
            match task {
                Microtask::ReplayTool(call) => self.admit(call, Purpose::Replay),
                Microtask::DeliverReplayed => self.deliver_replayed(),
                Microtask::Release => self.release_after_gate(),
            }
        }
    }

    fn on_message(&mut self, message: VmMessage) {
        match message {
            VmMessage::Started(fingerprint) => self.check_fingerprint(fingerprint),
            VmMessage::Call { call, finished } => self.on_call(call, finished),
            VmMessage::Idle {
                seq,
                issued,
                finished,
            } => self.on_idle(seq, issued, finished),
        }
    }

    fn on_event(&mut self, event: Event) {
        match event {
            Event::FingerprintMismatchDecided(result) => {
                if let Err(error) = result {
                    self.fail(error);
                }
                self.controller
                    .abort(Some(plain_error("Sandbox fingerprint changed")));
            }
            Event::FingerprintRecorded(result) => match result {
                Err(error) => self.fail(error),
                Ok(()) => self.gate_opened(),
            },
            Event::ToolAdmitted {
                call,
                purpose,
                admitted,
            } => match admitted {
                Ok(admitted) => self.admitted(call, purpose, admitted),
                Err(error) => self.failed(&call, error),
            },
            Event::ToolEnded {
                call,
                purpose,
                live,
                result,
            } => {
                if live {
                    self.outstanding.shift_remove(&call.id);
                    self.unverified.shift_remove(&call.id);
                }
                let end = match result {
                    Ok(end) => end,
                    Err(error) => {
                        self.failed(&call, error);
                        return;
                    }
                };
                let outcome = self.record(&call, &end);
                match purpose {
                    Purpose::Replay => {
                        self.ready.insert(call.id, outcome);
                        self.deliver_replayed();
                    }
                    Purpose::Launch => self.launched(call, outcome, None),
                }
            }
            Event::ReleaseChecked { calls, found } => self.release_checked(calls, found),
            Event::EndedDelivered {
                calls,
                launched,
                results,
            } => self.ended_delivered(calls, launched, results),
            Event::LaunchedGlobal { call, result } => match result {
                Ok(outcome) => {
                    let global = JournalGlobal {
                        name: call.name.clone(),
                        args: call.args.clone(),
                        outcome: serde_json::to_value(&outcome).unwrap_or(JsonValue::Null),
                    };
                    self.launched(call, outcome, Some(global));
                }
                Err(error) => self.failed(&call, error),
            },
            Event::Pumped {
                batch,
                acks,
                result,
            } => self.pumped(batch, acks, result),
            Event::Diverged { message, result } => match result {
                Ok(()) => self.controller.abort(Some(plain_error(message))),
                Err(error) => self.fail(error),
            },
            Event::Armed(result) => match result {
                Ok(()) => self.check_park(),
                Err(error) => {
                    if !self.stopped() {
                        self.fail(error);
                    }
                }
            },
        }
    }

    /// Store an outcome the call decided, and end the VM if it runs; returns the outcome.
    fn decide_future(
        &self,
        decided: ToolExecutionResult,
    ) -> BoxFuture<'static, Result<ToolExecutionResult, AbortReason>> {
        let result = ToolExecutionResult {
            details: Some(serde_json::to_value(self.details()).unwrap_or(JsonValue::Null)),
            ..decided
        };
        let stored = result_json(&result);
        let task_id = self.api.task_id();
        let deadline = self.deadline;
        let committed = commit::<()>(
            &self.api,
            &self.context,
            Box::new(move |tx| {
                async move {
                    if let Some(deadline) = deadline {
                        disarm_deadline(tx, deadline).await?;
                    }
                    let run = doc(tx, &CODEMODE_RUN_DOC.erased(), task_id).await?;
                    if run.get("result").map_err(draft_error)?.is_none() {
                        run.set("result", Json::from(stored)).map_err(draft_error)?;
                    }
                    Ok(())
                }
                .boxed()
            }),
        );
        async move {
            committed.await?;
            Ok(result)
        }
        .boxed()
    }

    async fn decide(
        &mut self,
        decided: ToolExecutionResult,
    ) -> Result<ToolExecutionResult, AbortReason> {
        self.decide_future(decided).await
    }

    /// End the call with `message`: store it as the outcome, then stop the VM with an error the script cannot catch.
    fn diverge(&mut self, message: String) {
        if self.ended.is_some() || self.failure.is_some() {
            return;
        }
        let result = error_result(format!(
            "The script took a different path when resumed after a restart: {message}"
        ));
        self.ended = Some(result.clone());
        self.halted.store(true, Ordering::SeqCst);
        let decided = self.decide_future(result);
        self.spawn(async move {
            Event::Diverged {
                message,
                result: decided.await.map(|_| ()),
            }
        });
    }

    /// Whether nothing more may happen: the run has its outcome (a park stops it too), or the call decided or failed.
    fn stopped(&self) -> bool {
        self.ended.is_some()
            || self.failure.is_some()
            || self.run.as_ref().is_some_and(|run| run.finished())
    }

    /// `stopped`, with the run's `finished` as the sandbox saw it when it reported.
    fn stopped_at(&self, finished: bool) -> bool {
        self.ended.is_some() || self.failure.is_some() || finished
    }

    fn fail(&mut self, error: AbortReason) {
        if self.failure.is_some() {
            return;
        }
        self.failure = Some(error.clone());
        self.halted.store(true, Ordering::SeqCst);
        self.controller.abort(Some(error));
    }

    /// End a call whose deadline passed while no VM ran (it was parked, or the process was down) with the timeout, as
    /// the script's own failure: the calls it made are listed from their nested calls' records, with their truncation
    /// notices and generated images, as a failed script lists them (their effects are not undone). No VM starts and
    /// nothing runs again; a call without a result is `cancelled` (the call's cleanup aborts it). Every key an attempt
    /// admitted is at most the last recorded count, so those are the keys to read; their tasks are found first, and
    /// which have a result is read at one point, in one transaction, so the list is a state that existed.
    async fn timed_out(&mut self) -> Result<ToolExecutionResult, AbortReason> {
        let mut ids = Vec::new();
        for id in 1..=self.durable_issued {
            if nested_task(&self.api, &self.context, &format!("c{id}"))
                .await?
                .is_some()
            {
                ids.push(id);
            }
        }
        let task_id = self.api.task_id();
        // The rows, notices and image counts are taken while the members are read: nothing of a stored result, which
        // may be large, leaves the transaction.
        let calls = commit::<Vec<(CodemodeHostCall, Option<CallEnd>)>>(
            &self.api,
            &self.context,
            Box::new(move |tx| {
                async move {
                    let mut calls = Vec::with_capacity(ids.len());
                    for id in ids {
                        // The member exists: reading it creates nothing.
                        let member = tx
                            .doc(
                                &NESTED_CALL_DOC.erased(),
                                DocArgs::owned_key(task_id, format!("c{id}")),
                                Some(JsonValue::Null),
                            )
                            .await?;
                        let state: NestedCallState = pi_durable_rs_js::from_value(
                            member.value().map_err(draft_error)?.to_value(),
                        )
                        .map_err(json_error)?;
                        let nested = state
                            .task_id
                            .ok_or_else(|| plain_error("A nested call has no task"))?;
                        let record = tx
                            .task(nested)
                            .await?
                            .ok_or_else(|| plain_error("A nested call's task is gone"))?;
                        let input: ToolTaskInput =
                            pi_durable_rs_js::from_value(record.input).map_err(json_error)?;
                        let ToolTaskInput::Nested { call: made, .. } = input else {
                            return Err(plain_error("A nested call's task is not nested"));
                        };
                        let call = CodemodeHostCall {
                            id,
                            target: CodemodeHostCallTarget::Tool,
                            name: made.name,
                            args: Some(made.arguments),
                        };
                        let end = state.result.map(|result| {
                            let outcome = outcome_of(&call.name, result.structured, &result);
                            CallEnd::of(&call, &outcome, &result)
                        });
                        calls.push((call, end));
                    }
                    Ok(calls)
                }
                .boxed()
            }),
        )
        .await?;
        for (call, end) in calls {
            self.started(&call);
            if let Some(end) = end {
                self.end_row(&call, end);
            }
        }
        self.complete(CodemodeResult::Err(CodemodeResultErr {
            ok: False,
            error: CodemodeError {
                kind: CodemodeErrorKind::Timeout,
                name: None,
                message: "its deadline passed while it was not running.".to_owned(),
                stack: None,
            },
            output: Vec::new(),
            calls: Vec::new(),
            during: None,
        }))
        .await
    }

    /// The deadline task an earlier park created, which the outcome's commit disarms whatever is installed now; and
    /// whether this attempt may park. A timed script parks only with a deadline timer that can still wake it: the
    /// deadline task installed, and the one an earlier park created, if any, still live. One that ended without the
    /// deadline having come (aborted or faulted on its own) leaves the script running, its VM's own deadline in force:
    /// a park never extends a timeout.
    async fn find_deadline(&mut self, until: f64) -> Result<(), AbortReason> {
        self.deadline = nested_task(&self.api, &self.context, DEADLINE_KEY).await?;
        if self
            .api
            .registry()
            .task(&CODEMODE_DEADLINE_TASK.definition.name)
            .is_none()
        {
            self.parkable = false;
            return Ok(());
        }
        let Some(deadline) = self.deadline else {
            return Ok(());
        };
        let record = self.api.get_task(deadline, &self.context).await?;
        let terminal =
            record.is_some_and(|record| matches!(record.state, TaskState::Terminal { .. }));
        if terminal && self.api.now()? < until {
            self.parkable = false;
        }
        Ok(())
    }

    /// Park when the script waits on nothing but parked nested calls (the park rule): the VM is idle, having processed
    /// everything delivered and made no call since, nothing is being journaled, every call it made is launched, and
    /// each one still without a result is a nested call whose `pi.live` slot is `sleeping` or `waiting`. Then nothing
    /// can happen until one of those calls changes: the call stops the VM, writes no outcome, and parks with a wait on
    /// their tasks (policy `any`, so the script sees each result as it comes). A global, a model call waiting for its
    /// slot, a call still being admitted, or a nested call that runs keeps the script running.
    ///
    /// A slot is the call's status as its own commits show it: `sleeping` also while a woken gate runs again before
    /// intent (intent sets `running`). Parking then is safe: a call that ends wakes the parked call, one that sleeps
    /// again leaves it parked.
    ///
    /// Called after every change the rule reads: a call admitted, a journal commit, a commit that may have parked a
    /// nested call. Synchronous once the watch is armed, so the rule holds at the moment the park is decided: the first
    /// decision wins, and stopping the VM finishes the run, after which nothing is launched, journaled, or delivered.
    /// A nested call that wakes or ends after that only makes the wait end at once: the next attempt reads it by key.
    fn check_park(&mut self) {
        if !self.may_park() {
            return;
        }
        if !self.statuses.armed() {
            // Armed before any status is read, so a commit after the read reaches a later check.
            if !self.arming {
                self.arming = true;
                let arming = self.statuses.arm(&self.context);
                self.spawn(async move { Event::Armed(arming.await) });
            }
            return;
        }
        if !self.all_parked() {
            return;
        }
        self.parked = Some(self.outstanding.values().copied().collect());
        // Ends the run at once (`stopped`): what still arrives is dropped.
        self.controller
            .abort(Some(plain_error("The script parked")));
    }

    /// The park rule's part about the call and its VM: it waits on live tool calls only, and nothing is underway. Some
    /// conditions state the rule though others imply them, kept so it reads whole: a cancelled call has its run
    /// finished (`stopped`), a run still replaying or unreleased has no live call outstanding, and an empty wait is a
    /// stalled script, which the VM fails; nothing being journaled is the rule (a park could not land before a commit
    /// in flight anyway).
    fn may_park(&self) -> bool {
        self.parkable
            && !self.stopped()
            && !self.aborted()
            && self.released
            && !self.replaying
            // Idle on the last delivery: the VM reports its calls before it waits, and makes none until it is
            // delivered another result, so it made none since.
            && self.idle.is_some_and(|(seq, _)| seq == self.journal_length)
            && !self.committing
            && self.queue.is_empty()
            && self.acks.is_empty()
            && !self.outstanding.is_empty()
            // Every issued call without a journaled result is an admitted nested call: none waits for its count, is
            // held, is a global, or waits for a model slot (those are not in `outstanding`; a call leaves it as its
            // result comes, before it is queued).
            && self.outstanding.len() as u64 == self.issued - self.journal_length
    }

    /// Whether every outstanding call's slot is parked. The calls not seen parked yet are read in order up to the first
    /// that is not; once all were seen, all are read again, since one may have run meanwhile, and one that has is read
    /// first next time.
    fn all_parked(&mut self) -> bool {
        while let Some(&id) = self.unverified.first() {
            if !parked_status(self.statuses.status(self.outstanding[&id]).as_ref()) {
                return false;
            }
            self.unverified.shift_remove_index(0);
        }
        for (&id, &task) in &self.outstanding {
            if !parked_status(self.statuses.status(task).as_ref()) {
                self.unverified.insert(id);
                return false;
            }
        }
        true
    }

    /// The park the call returns: its wait, and for a timed script its deadline task, created at its first park.
    async fn park(&mut self, mut on: Vec<TaskId>) -> Result<ToolReturn, AbortReason> {
        if let Some(until) = self.start().deadline {
            let deadline = match self.deadline {
                Some(deadline) => deadline,
                None => {
                    let created = self
                        .api
                        .create_task(
                            &*CODEMODE_DEADLINE_TASK,
                            serde_json::to_value(CodemodeDeadlineInput { until })
                                .map_err(json_error)?,
                            ToolTaskOptions {
                                task: TaskOptions::new(TaskOwnership::Task {
                                    task_id: self.api.task_id(),
                                }),
                                key: Some(DEADLINE_KEY.to_owned()),
                            },
                            &self.context,
                        )
                        .await?;
                    self.deadline = Some(created);
                    created
                }
            };
            on.push(deadline);
        }
        Ok(ToolReturn::park(ToolPark::Wait {
            checkpoint: None,
            on,
            policy: JoinPolicy::Any,
        }))
    }

    /// The script's own outcome, stored with its store writes in one transaction.
    async fn complete(
        &mut self,
        result: CodemodeResult,
    ) -> Result<ToolExecutionResult, AbortReason> {
        let details = self.details();
        let mut diagnostics: Vec<ToolDiagnostic> = self
            .truncations
            .iter()
            .map(|(_, message)| ToolDiagnostic {
                severity: ToolDiagnosticSeverity::Warn,
                code: Some("nested_output_truncated".to_owned()),
                message: message.clone(),
                key_order: Default::default(),
            })
            .collect();
        let omitted = self.truncated_calls - diagnostics.len();
        if omitted > 0 {
            diagnostics.push(ToolDiagnostic {
                severity: ToolDiagnosticSeverity::Warn,
                code: Some("nested_output_truncated".to_owned()),
                message: format!("Additional nested calls with truncated output: {omitted}."),
                key_order: Default::default(),
            });
        }
        let start = self.start();
        let formatted = format_result(
            &result,
            FormatOptions {
                generated_images: self.generated_images,
                wall_ms: self.api.now()? - start.started_at,
                max_output_tokens: start.max_output_tokens,
                calls: details
                    .calls
                    .iter()
                    .map(|call| CallSummary {
                        name: call.name.clone(),
                        status: call.status.as_str().to_owned(),
                    })
                    .collect(),
                limits: OUTPUT_LIMITS,
                write: self.output_files(),
            },
        )
        .await?;
        let details = CodemodeToolDetails {
            calls: details.calls,
            full_output_path: formatted.full_output_path,
        };
        let tool = ToolExecutionResult {
            output: Some(formatted.content.into()),
            is_error: Some(!result.ok()),
            diagnostics: (!diagnostics.is_empty()).then_some(diagnostics),
            details: Some(serde_json::to_value(&details).map_err(json_error)?),
            ..ToolExecutionResult::default()
        };
        let writes = match &result {
            CodemodeResult::Ok(ok) => Some(ok.store_writes.clone()),
            CodemodeResult::Err(_) => None,
        };
        let stored = result_json(&tool);
        let task_id = self.api.task_id();
        let conversation_id = self.api.conversation_id();
        let deadline = self.deadline;
        commit::<ToolExecutionResult>(
            &self.api,
            &self.context,
            Box::new(move |tx| {
                async move {
                    // First: a signal comes before the commit's table writes.
                    if let Some(deadline) = deadline {
                        disarm_deadline(tx, deadline).await?;
                    }
                    let run = doc(tx, &CODEMODE_RUN_DOC.erased(), task_id).await?;
                    if let Some(existing) = run.get("result").map_err(draft_error)? {
                        return stored_result(existing.to_value());
                    }
                    run.set("result", Json::from(stored)).map_err(draft_error)?;
                    if let Some(writes) = writes
                        && (!writes.set.is_empty() || !writes.delete.is_empty())
                    {
                        let store = doc(tx, &CODEMODE_STORE_DOC.erased(), conversation_id).await?;
                        let values = store.at("values").map_err(draft_error)?;
                        for key in &writes.delete {
                            values.delete(key.as_str()).map_err(draft_error)?;
                        }
                        for (key, value) in writes.set {
                            values
                                .set(key.as_str(), Json::from(value))
                                .map_err(draft_error)?;
                        }
                    }
                    Ok(tool)
                }
                .boxed()
            }),
        )
        .await
    }

    /// Writes the result's files under fixed names into the run's output directory, so a rerun overwrites them.
    fn output_files(&self) -> OutputFile {
        let env = self.api.env();
        let api = self.api.clone();
        let context = self.context.clone();
        let directory: Arc<tokio::sync::OnceCell<Result<String, String>>> =
            Arc::new(tokio::sync::OnceCell::new());
        Arc::new(move |name: String, data: OutputData| {
            let env = env.clone();
            let api = api.clone();
            let context = context.clone();
            let directory = directory.clone();
            async move {
                let Some(env) = env else {
                    return OutputFileResult::Failed {
                        error: "no execution environment".to_owned(),
                    };
                };
                let directory = directory
                    .get_or_init(|| output_dir(api, env.clone(), context.clone()))
                    .await
                    .clone();
                let directory = match directory {
                    Ok(directory) => directory,
                    Err(error) => return OutputFileResult::Failed { error },
                };
                let path = format!("{directory}/{name}");
                let content = match &data {
                    OutputData::Text(text) => FileContent::Text(text),
                    OutputData::Bytes(bytes) => FileContent::Bytes(bytes),
                };
                match env.write_file(&path, content, &context).await {
                    Ok(()) => OutputFileResult::Saved { path },
                    Err(error) => OutputFileResult::Failed {
                        error: error.message,
                    },
                }
            }
            .boxed()
        })
    }

    fn check_fingerprint(&mut self, fingerprint: String) {
        let recorded = self.start().fingerprint.clone();
        match recorded {
            Some(recorded) if recorded != fingerprint => {
                let ended = error_result(format!(
                    "The script cannot resume: the sandbox changed since it started ({recorded} -> {fingerprint})."
                ));
                self.ended = Some(ended.clone());
                self.halted.store(true, Ordering::SeqCst);
                let decided = self.decide_future(ended);
                self.spawn(
                    async move { Event::FingerprintMismatchDecided(decided.await.map(|_| ())) },
                );
            }
            Some(_) => self.gate_opened(),
            None => {
                let task_id = self.api.task_id();
                let committed = commit::<()>(
                    &self.api,
                    &self.context,
                    Box::new(move |tx| {
                        async move {
                            let run = doc(tx, &CODEMODE_RUN_DOC.erased(), task_id).await?;
                            if run.get("start").map_err(draft_error)?.is_some() {
                                run.at("start")
                                    .map_err(draft_error)?
                                    .set("fingerprint", Json::from(fingerprint))
                                    .map_err(draft_error)?;
                            }
                            Ok(())
                        }
                        .boxed()
                    }),
                );
                self.spawn(async move { Event::FingerprintRecorded(committed.await) });
            }
        }
    }

    /// The fingerprint is checked or recorded: open the gate and start.
    fn gate_opened(&mut self) {
        self.open_gate();
        // Nothing was delivered before the gate: start now. A rerun without a journal releases its calls at the
        // script's first acknowledgment instead. `release()` continues after the gate's other continuations.
        if self.replaying {
            self.deliver_replayed();
        } else if !self.rerun {
            self.release();
        }
    }

    fn on_call(&mut self, made: CodemodeHostCall, finished: bool) {
        if self.stopped_at(finished) {
            return;
        }
        let call = as_tool_call(made);
        if call.target == CodemodeHostCallTarget::Tool {
            self.started(&call);
        }
        self.issued = self.issued.max(call.id);
        let index = if self.replaying {
            self.replay_index.get(&call.id).copied()
        } else {
            None
        };
        let Some(index) = index else {
            if self.released {
                self.waiting.push(call);
                self.launch_covered();
            } else {
                self.held.push(call);
            }
            return;
        };
        let entry = self.replayed[index].clone();
        if let Some(global) = entry.global {
            if call.target != CodemodeHostCallTarget::Global
                || call.name != global.name
                || !same_json(call.args.as_ref(), global.args.as_ref())
            {
                self.diverge(format!(
                    "call {} is {}, but was a call to {}",
                    call.id,
                    describe(&call),
                    global.name
                ));
                return;
            }
            let outcome =
                pi_durable_rs_js::from_value(global.outcome).unwrap_or(CodemodeOutcome::Err {
                    ok: False,
                    message: format!("Unknown global {}", global.name),
                    properties: None,
                });
            self.ready.insert(call.id, outcome);
            self.after_gate(Microtask::DeliverReplayed);
            return;
        }
        if call.target != CodemodeHostCallTarget::Tool {
            self.diverge(format!(
                "call {} is {}, but was a tool call",
                call.id,
                describe(&call)
            ));
            return;
        }
        self.after_gate(Microtask::ReplayTool(call));
    }

    /// Replay: deliver journaled results in journal order, each once the VM has issued its call.
    fn deliver_replayed(&mut self) {
        while self.next_replayed < self.replayed.len() && !self.stopped() {
            let entry = &self.replayed[self.next_replayed];
            if entry.id > self.issued {
                return;
            }
            let Some(outcome) = self.ready.remove(&entry.id) else {
                return;
            };
            let (id, at) = (entry.id, entry.at);
            self.next_replayed += 1;
            if let Some(run) = &self.run {
                let _ = run.deliver(self.next_replayed as u64, at, id, outcome);
            }
        }
    }

    fn on_idle(&mut self, seq: u64, issued: u64, finished: bool) {
        if self.stopped_at(finished) {
            return;
        }
        // A count an earlier attempt recorded must match; a missing one is recorded now.
        if self.rerun && seq <= self.replayed.len() as u64 {
            let recorded = if seq == 0 {
                self.first_issued
            } else {
                self.replayed[seq as usize - 1].issued_after
            };
            if let Some(recorded) = recorded
                && recorded != issued
            {
                self.diverge(if seq == 0 {
                    format!("its first run made {issued} calls, where it had made {recorded}")
                } else {
                    format!(
                        "after result {seq} it had made {issued} calls, where it had made {recorded}"
                    )
                });
                return;
            }
        }
        self.idle = Some((seq, issued));
        self.acks.insert(seq, issued);
        if !self.replaying {
            // A rerun without a journal: every call an earlier attempt could have admitted is made by now.
            if seq == 0 && self.rerun {
                self.release();
            }
            // Committed at once when the script has processed everything delivered: calls it made wait for it, and
            // a script waiting on a long call is where a restart usually finds it. Otherwise with the next commit;
            // the VM catches up without waiting on anything.
            if seq == self.journal_length {
                self.pump();
            }
            return;
        }
        // Caught up: the VM processed everything delivered and waits.
        if seq != self.next_replayed as u64 {
            return;
        }
        if let Some(next) = self.replayed.get(seq as usize) {
            if next.id > issued {
                let message = format!(
                    "it waits without making call {}, which it made before",
                    next.id
                );
                self.diverge(message);
            }
            return;
        }
        // The last replayed result is acknowledged: continue live, admitting the calls the journal did not have once
        // their count is committed.
        self.replaying = false;
        self.pump();
        self.release();
    }

    /// Let the held calls launch, and later live calls, each once its issued count is committed. On a rerun, an
    /// earlier attempt may have admitted some of them under their keys, as other calls: when the replay releases (idle
    /// after the last journaled result, or after its first run without a journal) its counts matched every recorded
    /// one, so it has made every call an earlier attempt could have admitted. All held calls are checked first,
    /// whatever their target, and a divergence launches none. Calls made after this are new.
    fn release(&mut self) {
        self.after_gate(Microtask::Release);
    }

    /// `release()` after `await this.gate`.
    fn release_after_gate(&mut self) {
        if self.stopped() || self.released {
            return;
        }
        let calls: Vec<CodemodeHostCall> = std::mem::take(&mut self.held);
        if !self.rerun {
            self.finish_release(calls);
            return;
        }
        let api = self.api.clone();
        let context = self.context.clone();
        self.spawn(async move {
            let found = earlier(&api, &context, &calls).await;
            Event::ReleaseChecked { calls, found }
        });
    }

    /// What an earlier attempt made under the held calls' keys is known: diverge, or deliver the calls that ended while
    /// no VM ran, then launch the others.
    fn release_checked(
        &mut self,
        calls: Vec<CodemodeHostCall>,
        found: Result<Vec<Earlier>, AbortReason>,
    ) {
        let found = match found {
            Ok(found) => found,
            Err(error) => {
                self.fail(error);
                return;
            }
        };
        if self.stopped() {
            return;
        }
        let mut launched = Vec::new();
        let mut ended: Vec<(CodemodeHostCall, f64)> = Vec::new();
        for (call, made) in calls.into_iter().zip(found) {
            match made {
                Earlier::Other { made } => {
                    let message =
                        format!("call {} is {}, but was {made}", call.id, describe(&call));
                    self.diverge(message);
                    return;
                }
                Earlier::Ended { ended_at } => ended.push((call, ended_at)),
                Earlier::None | Earlier::Same => launched.push(call),
            }
        }
        if ended.is_empty() {
            self.finish_release(launched);
            return;
        }
        ended.sort_by(|(a, a_at), (b, b_at)| a_at.total_cmp(b_at).then(a.id.cmp(&b.id)));
        // Still unreleased: no park check runs on a batch whose results are about to be delivered.
        self.deliver_ended(ended.into_iter().map(|(call, _)| call).collect(), launched);
    }

    /// Journal and deliver the results of calls whose nested calls ended, in the given order, as one batch; then
    /// launch `launched`.
    fn deliver_ended(&mut self, calls: Vec<CodemodeHostCall>, launched: Vec<CodemodeHostCall>) {
        let admits: Vec<_> = calls
            .iter()
            .map(|call| self.call_tool(call.clone()))
            .collect();
        let context = self.context.clone();
        let halted = self.halted.clone();
        let run = self.run.clone();
        self.spawn(async move {
            let mut results = Vec::new();
            for admit in admits {
                let result = match admit.await {
                    Ok(Admitted { nested, permit }) => {
                        let result = nested.result(&context).await;
                        drop(permit);
                        result.map(Box::new)
                    }
                    Err(error) => Err(error),
                };
                let failed = result.is_err();
                results.push(result);
                if failed
                    || halted.load(Ordering::SeqCst)
                    || run.as_ref().is_some_and(|run| run.finished())
                {
                    break;
                }
            }
            Event::EndedDelivered {
                calls,
                launched,
                results,
            }
        });
    }

    fn ended_delivered(
        &mut self,
        calls: Vec<CodemodeHostCall>,
        launched: Vec<CodemodeHostCall>,
        results: Vec<Result<Box<NestedToolExecutionResult>, AbortReason>>,
    ) {
        let mut outcomes = Vec::new();
        for (call, result) in calls.iter().zip(results) {
            match result {
                Ok(end) => outcomes.push(self.record(call, &end)),
                Err(error) => {
                    self.failed(call, error);
                    return;
                }
            }
            if self.stopped() {
                return;
            }
        }
        if outcomes.len() < calls.len() {
            return;
        }
        let at = match self.api.now() {
            Ok(at) => at,
            Err(error) => {
                self.fail(error);
                return;
            }
        };
        for (call, outcome) in calls.iter().zip(outcomes) {
            self.queue.push(Queued {
                id: call.id,
                at,
                outcome,
                global: None,
            });
        }
        self.pump();
        self.finish_release(launched);
    }

    fn finish_release(&mut self, calls: Vec<CodemodeHostCall>) {
        self.released = true;
        self.waiting.extend(calls);
        let held = std::mem::take(&mut self.held);
        self.waiting.extend(held);
        self.launch_covered();
    }

    /// Launch the waiting calls whose issued count is committed.
    fn launch_covered(&mut self) {
        if !self.released || self.stopped() {
            return;
        }
        let durable = self.durable_issued;
        if !self.waiting.iter().any(|call| call.id <= durable) {
            return;
        }
        let (covered, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|call| call.id <= durable);
        self.waiting = waiting;
        for call in covered {
            self.launch(call);
        }
    }

    /// Run one live call and journal its result.
    fn launch(&mut self, call: CodemodeHostCall) {
        if self.stopped() {
            return;
        }
        if call.target == CodemodeHostCallTarget::Tool {
            self.admit(call, Purpose::Launch);
        } else {
            let future = self.call_global(&call);
            self.spawn(async move {
                Event::LaunchedGlobal {
                    call,
                    result: future.await,
                }
            });
        }
    }

    /// A live call ended: queue its result for the journal.
    fn launched(
        &mut self,
        call: CodemodeHostCall,
        outcome: CodemodeOutcome,
        global: Option<JournalGlobal>,
    ) {
        // A result after the outcome is decided, or after a park, has nowhere to go; the next attempt reads it by key.
        if self.stopped() {
            return;
        }
        let at = match self.api.now() {
            Ok(at) => at,
            Err(error) => {
                self.fail(error);
                return;
            }
        };
        self.queue.push(Queued {
            id: call.id,
            at,
            outcome,
            global,
        });
        self.pump();
    }

    /// A call that threw instead of answering.
    fn failed(&mut self, call: &CodemodeHostCall, error: AbortReason) {
        // Stopped meanwhile: the outcome is decided, the call parked, or a waiting model call gave up.
        if self.stopped() {
            return;
        }
        if self.aborted() {
            self.fail(error);
        } else {
            // A key an earlier attempt admitted with another tool or other arguments: this attempt took another path.
            self.diverge(format!(
                "call {} is {}: {}",
                call.id,
                describe(call),
                error_message(&error)
            ));
        }
    }

    /// Start a tool call's nested call; its result comes as `Event::ToolEnded`.
    fn admit(&mut self, call: CodemodeHostCall, purpose: Purpose) {
        let future = self.call_tool(call.clone());
        self.spawn(async move {
            Event::ToolAdmitted {
                call,
                purpose,
                admitted: future.await,
            }
        });
    }

    /// A tool call's nested call is started or found: a live one is something the script waits for, which may let it
    /// park; then wait for its result, holding its model slot until then.
    fn admitted(
        &mut self,
        call: CodemodeHostCall,
        purpose: Purpose,
        Admitted { nested, permit }: Admitted,
    ) {
        // A journaled call's result is delivered by the replay.
        let live = !self.replay_index.contains_key(&call.id);
        if live {
            self.outstanding.insert(call.id, nested.task_id());
            self.unverified.insert(call.id);
            self.check_park();
        }
        let context = self.context.clone();
        self.spawn(async move {
            let result = nested.result(&context).await;
            drop(permit);
            Event::ToolEnded {
                call,
                purpose,
                live,
                result: result.map(Box::new),
            }
        });
    }

    /// The nested call of a tool call, started without waiting for it: waits for a model slot for an internal tool,
    /// then starts the tool or finds it by its key.
    fn call_tool(
        &self,
        call: CodemodeHostCall,
    ) -> BoxFuture<'static, Result<Admitted, AbortReason>> {
        // Passed as the script gave them; validation reports arguments that are not an object.
        let args = call_arguments(&call);
        let api = self.api.clone();
        let context = self.context.clone();
        let slots = self.model_slots.clone();
        let halted = self.halted.clone();
        let run = self.run.clone();
        let model = call.name.starts_with(CODEMODE_INTERNAL_PREFIX);
        // A tool the script started without is a pending namespace's, which may still arrive.
        let start = self.start();
        let declared = start.tools.iter().any(|tool| tool.name == call.name);
        let namespace = if declared {
            None
        } else {
            pending_namespace_of(&call.name, &start.pending_namespaces).map(str::to_owned)
        };
        async move {
            let permit = if model {
                let permit = slots
                    .acquire_owned()
                    .await
                    .map_err(|_| plain_error("The script has ended"))?;
                // The call may have stopped while this one waited: a finished script admits no new paid call.
                if halted.load(Ordering::SeqCst) || run.as_ref().is_some_and(|run| run.finished()) {
                    return Err(plain_error("The script has ended"));
                }
                Some(permit)
            } else {
                None
            };
            let nested = api
                .execute_tool_started(
                    &call.name,
                    args,
                    &context,
                    Some(NestedCallOptions {
                        key: Some(format!("c{}", call.id)),
                        progress: None,
                        namespace,
                    }),
                )
                .await?;
            Ok(Admitted { nested, permit })
        }
        .boxed()
    }

    /// What a nested result means for the script and the call's result: its outcome, its row, its truncation notice,
    /// and the images it generated.
    fn record(
        &mut self,
        call: &CodemodeHostCall,
        result: &NestedToolExecutionResult,
    ) -> CodemodeOutcome {
        let outcome = outcome_of(&call.name, result.structured, result);
        let end = CallEnd::of(call, &outcome, result);
        self.end_row(call, end);
        outcome
    }

    /// Apply what `CallEnd::of()` took from a nested result.
    fn end_row(&mut self, call: &CodemodeHostCall, end: CallEnd) {
        self.generated_images += end.images;
        // A structured tool's preview may be cut even though its value for scripts is complete.
        if !end.notes.is_empty() && !self.stopped() {
            self.note_truncation(call, &end.notes);
        }
        self.finish_row(call.id, end.row);
    }

    /// The script made a tool call: its row appears, running, also while it waits to launch.
    fn started(&mut self, call: &CodemodeHostCall) {
        if self.rows.contains_key(&call.id) {
            return;
        }
        let args = call
            .args
            .as_ref()
            .map(pi_durable_rs_js::stringify)
            .unwrap_or_default();
        let name = call
            .name
            .strip_prefix(CODEMODE_INTERNAL_PREFIX)
            .unwrap_or(&call.name)
            .to_owned();
        self.rows.insert(
            call.id,
            CodemodeNestedCall {
                id: call.id,
                name,
                args: cut(&args, ARGS_PREVIEW_CHARS),
                status: CodemodeNestedCallStatus::Running,
                duration_ms: None,
                subject: None,
                error: None,
            },
        );
    }

    /// The call ended: its row takes its status, duration, error, and subject.
    fn finish_row(&mut self, id: u64, end: RowEnd) {
        let Some(row) = self.rows.get_mut(&id) else {
            return;
        };
        row.status = if end.is_error {
            CodemodeNestedCallStatus::Error
        } else {
            CodemodeNestedCallStatus::Ok
        };
        if let Some(duration) = end.duration_ms {
            row.duration_ms = Some(duration);
        }
        if let Some(subject) = end.subject {
            row.subject = Some(subject);
        }
        if let Some(error) = end.error {
            row.error = Some(error);
        }
    }

    /// Keep the tool's own truncation and spill notices off the script value and on the outer result.
    fn note_truncation(&mut self, call: &CodemodeHostCall, diagnostics: &[ToolDiagnostic]) {
        let Some(truncated) = diagnostics
            .iter()
            .find(|note| note.code.as_deref() == Some("truncated"))
        else {
            return;
        };
        self.truncated_calls += 1;
        if self.truncations.len() == MAX_TRUNCATION_EXAMPLES {
            if call.id > self.truncations[MAX_TRUNCATION_EXAMPLES - 1].0 {
                return;
            }
            self.truncations.pop();
        }
        let spill = diagnostics
            .iter()
            .find(|note| note.code.as_deref() == Some("full_output"));
        let mut message = cut(
            &format!(
                "tools.{}: {}",
                to_codemode_identifier(&call.name),
                truncated.message
            ),
            MAX_TRUNCATION_MESSAGE_CHARS,
        );
        if let Some(spill) = spill {
            message.push('\n');
            message.push_str(&cut(&spill.message, MAX_TRUNCATION_MESSAGE_CHARS));
        }
        self.truncations.push((call.id, message));
        self.truncations.sort_by_key(|(id, _)| *id);
    }

    /// The rows in call order; calls still running when the script ended were cancelled.
    fn details(&self) -> CodemodeToolDetails {
        let mut calls: Vec<CodemodeNestedCall> = self.rows.values().cloned().collect();
        calls.sort_by_key(|row| row.id);
        for row in &mut calls {
            if row.status == CodemodeNestedCallStatus::Running {
                row.status = CodemodeNestedCallStatus::Cancelled;
            }
        }
        CodemodeToolDetails {
            calls,
            full_output_path: None,
        }
    }

    /// The global a script calls by `name`: a discovery global, a model catalog global, or one of the host's.
    fn global(&self, name: &str) -> Option<Global<'_>> {
        if let Some(global) = DiscoveryGlobal::from_name(name) {
            return Some(Global::Discovery(global));
        }
        if CATALOG_GLOBALS.contains(&name) {
            return Some(Global::Catalog);
        }
        self.options
            .globals
            .iter()
            .flatten()
            .find(|candidate| candidate.name == name)
            .map(Global::Host)
    }

    fn call_global(
        &self,
        call: &CodemodeHostCall,
    ) -> BoxFuture<'static, Result<CodemodeOutcome, AbortReason>> {
        let Some(global) = self.global(&call.name) else {
            let outcome = CodemodeOutcome::Err {
                ok: False,
                message: format!("Unknown global {}", call.name),
                properties: None,
            };
            return async move { Ok(outcome) }.boxed();
        };
        // `undefined` stays undefined: the journal omits the value, and a replay resolves with undefined again.
        let value: BoxFuture<'static, Result<Option<JsonValue>, AbortReason>> = match global {
            Global::Discovery(discovery) => {
                let api = self.api.clone();
                let context = self.context.clone();
                let args = match &call.args {
                    Some(JsonValue::Array(args)) => args.clone(),
                    _ => Vec::new(),
                };
                async move {
                    // Answered from the tools as they are now, and journaled like every global's answer.
                    let agent = api.agent(&context).await?;
                    discover(&discovery_catalog(&agent), discovery, &args)
                        .map_err(|error| plain_error(error.to_string()))
                }
                .boxed()
            }
            Global::Catalog => {
                let name = call.name.clone();
                let args = call.args.clone();
                let models = self.api.models();
                let context = self.context.clone();
                async move { catalog_call(&name, args.as_ref(), models, &context).await }.boxed()
            }
            Global::Host(host) => {
                (host.execute)(call.args.clone(), self.api.clone(), self.context.clone())
            }
        };
        let context = self.context.clone();
        async move {
            match value.await {
                Ok(value) => Ok(CodemodeOutcome::Ok { ok: True, value }),
                Err(error) => {
                    if context
                        .abort_signal()
                        .is_some_and(|signal| signal.aborted())
                    {
                        return Err(error);
                    }
                    Ok(CodemodeOutcome::Err {
                        ok: False,
                        message: error_message(&error),
                        properties: None,
                    })
                }
            }
        }
        .boxed()
    }

    /// Journal finished calls and acknowledged counts in one commit, then deliver the calls and launch the calls the
    /// counts cover; one commit in flight at a time, so what arrives meanwhile goes into the next.
    fn pump(&mut self) {
        if self.committing || self.stopped() {
            return;
        }
        if self.queue.is_empty() && self.acks.is_empty() {
            return;
        }
        self.committing = true;
        let batch = std::mem::take(&mut self.queue);
        let acks: Vec<(u64, u64)> = std::mem::take(&mut self.acks).into_iter().collect();
        let entries: Vec<JsonValue> = batch
            .iter()
            .map(|item| {
                let mut entry = Map::new();
                entry.insert("id".to_owned(), JsonValue::from(item.id));
                entry.insert(
                    "at".to_owned(),
                    serde_json::to_value(item.at).unwrap_or(JsonValue::Null),
                );
                if let Some(global) = &item.global {
                    entry.insert(
                        "global".to_owned(),
                        serde_json::to_value(global).unwrap_or(JsonValue::Null),
                    );
                }
                JsonValue::Object(entry)
            })
            .collect();
        let task_id = self.api.task_id();
        let written = acks.clone();
        let committed = commit::<()>(
            &self.api,
            &self.context,
            Box::new(move |tx| {
                async move {
                    let journal = doc(tx, &CODEMODE_JOURNAL_DOC.erased(), task_id).await?;
                    for (seq, issued) in written {
                        if seq == 0 {
                            if journal.get("firstIssued").map_err(draft_error)?.is_none() {
                                journal
                                    .set("firstIssued", Json::from(issued as f64))
                                    .map_err(draft_error)?;
                            }
                        } else {
                            let list = journal.at("entries").map_err(draft_error)?;
                            let index = seq as usize - 1;
                            if let Some(entry) = list.get(index).map_err(draft_error)?
                                && entry.get("issuedAfter").is_none()
                            {
                                list.at(index)
                                    .map_err(draft_error)?
                                    .set("issuedAfter", Json::from(issued as f64))
                                    .map_err(draft_error)?;
                            }
                        }
                    }
                    if !entries.is_empty() {
                        journal
                            .at("entries")
                            .map_err(draft_error)?
                            .push(entries.into_iter().map(Json::from))
                            .map_err(draft_error)?;
                    }
                    Ok(())
                }
                .boxed()
            }),
        );
        self.spawn(async move {
            Event::Pumped {
                batch,
                acks,
                result: committed.await,
            }
        });
    }

    fn pumped(
        &mut self,
        batch: Vec<Queued>,
        acks: Vec<(u64, u64)>,
        result: Result<(), AbortReason>,
    ) {
        if let Err(error) = result {
            self.fail(error);
            return;
        }
        for (_, issued) in acks {
            self.durable_issued = self.durable_issued.max(issued);
        }
        for item in batch {
            self.journal_length += 1;
            if let Some(run) = &self.run
                && !run.finished()
            {
                let _ = run.deliver(self.journal_length, item.at, item.id, item.outcome);
            }
        }
        self.launch_covered();
        self.committing = false;
        self.pump();
        self.check_park();
    }
}

/// The run's output directory: the recorded one, else a new temp directory, recorded before any file is written.
async fn output_dir(
    api: Arc<dyn ToolExecutionApi>,
    env: Arc<dyn ExecutionEnv>,
    context: Context,
) -> Result<String, String> {
    let task_id = api.task_id();
    let recorded = commit::<Option<String>>(
        &api,
        &context,
        Box::new(move |tx| {
            async move {
                let run = doc(tx, &CODEMODE_RUN_DOC.erased(), task_id).await?;
                Ok(run
                    .get("outputDir")
                    .map_err(draft_error)?
                    .and_then(|dir| dir.as_str().map(str::to_owned)))
            }
            .boxed()
        }),
    )
    .await
    .map_err(|error| error_message(&error))?;
    if let Some(recorded) = recorded {
        return Ok(recorded);
    }
    let created = env
        .create_temp_dir(Some("pi-codemode-"), &context)
        .await
        .map_err(|error| error.message)?;
    commit::<String>(
        &api,
        &context,
        Box::new(move |tx| {
            async move {
                let run = doc(tx, &CODEMODE_RUN_DOC.erased(), task_id).await?;
                if let Some(existing) = run.get("outputDir").map_err(draft_error)?
                    && let Some(existing) = existing.as_str()
                {
                    return Ok(existing.to_owned());
                }
                run.set("outputDir", Json::from(created.clone()))
                    .map_err(draft_error)?;
                Ok(created)
            }
            .boxed()
        }),
    )
    .await
    .map_err(|error| error_message(&error))
}

/// A tool call's arguments as the script gave them, `{}` for none (`call.args ?? {}`): `undefined` and `null`.
fn call_arguments(call: &CodemodeHostCall) -> JsonValue {
    match &call.args {
        None | Some(JsonValue::Null) => JsonValue::Object(Map::new()),
        Some(args) => args.clone(),
    }
}

/// What an earlier attempt made under each call's key: nothing, this same call (with the time its nested call ended,
/// once it did), or another call: another target, tool, or arguments. The keys' tasks, which never change, are found
/// first; their records are then read together, in one transaction.
async fn earlier(
    api: &Arc<dyn ToolExecutionApi>,
    context: &Context,
    calls: &[CodemodeHostCall],
) -> Result<Vec<Earlier>, AbortReason> {
    let mut keyed: Vec<Option<TaskId>> = Vec::with_capacity(calls.len());
    for call in calls {
        keyed.push(nested_task(api, context, &format!("c{}", call.id)).await?);
    }
    let records = commit::<Vec<Option<TaskRecord>>>(
        api,
        context,
        Box::new(move |tx| {
            async move {
                let reads = keyed.into_iter().map(|task| match task {
                    Some(task) => tx.task(task),
                    None => async { Ok(None) }.boxed(),
                });
                futures::future::try_join_all(reads).await
            }
            .boxed()
        }),
    )
    .await?;
    Ok(calls
        .iter()
        .zip(records)
        .map(|(call, record)| {
            let Some(record) = record else {
                return Earlier::None;
            };
            let Ok(ToolTaskInput::Nested { call: made, .. }) =
                pi_durable_rs_js::from_value::<ToolTaskInput>(record.input)
            else {
                return Earlier::None;
            };
            if call.target != CodemodeHostCallTarget::Tool
                || made.name != call.name
                || !same_json(Some(&made.arguments), Some(&call_arguments(call)))
            {
                return Earlier::Other {
                    made: format!(
                        "tools.{}({})",
                        made.name,
                        pi_durable_rs_js::stringify(&made.arguments)
                    ),
                };
            }
            // A record written before lifecycle times has no `endedAt`: it ended before any that has one.
            match record.state {
                TaskState::Terminal { .. } => Earlier::Ended {
                    ended_at: record.ended_at.unwrap_or(0.0),
                },
                _ => Earlier::Same,
            }
        })
        .collect())
}

/// The task of the call's nested call or task under `key`, as committed.
async fn nested_task(
    api: &Arc<dyn ToolExecutionApi>,
    context: &Context,
    key: &str,
) -> Result<Option<TaskId>, AbortReason> {
    let member = api
        .snapshot(
            &NESTED_CALL_DOC.erased(),
            DocArgs::owned_key(api.task_id(), key.to_owned()),
            context,
        )
        .await?;
    let Some(member) = member else {
        return Ok(None);
    };
    let state: NestedCallState =
        pi_durable_rs_js::from_value(member.to_value()).map_err(json_error)?;
    Ok(state.task_id)
}

/// A script's call of `models.classify()` or `models.generateImages()` as the call of its internal tool.
fn as_tool_call(call: CodemodeHostCall) -> CodemodeHostCall {
    let tool = if call.target == CodemodeHostCallTarget::Global {
        model_call_tool(&call.name)
    } else {
        None
    };
    let Some(tool) = tool else {
        return call;
    };
    let (model, context) = match &call.args {
        Some(JsonValue::Array(items)) => (items.first(), items.get(1)),
        _ => (None, None),
    };
    CodemodeHostCall {
        id: call.id,
        target: CodemodeHostCallTarget::Tool,
        name: tool.to_owned(),
        args: Some(JsonValue::Object(model_call_arguments(model, context))),
    }
}

/// The images a nested call generated: those of a `models.generateImages()` result, none for any other call.
fn images_of(call: &CodemodeHostCall, result: &NestedToolExecutionResult) -> usize {
    if call.name == GENERATE_IMAGES_TOOL {
        count_images(result.structured_output.as_ref())
    } else {
        0
    }
}

/// Image blocks in a `models.generateImages()` result.
fn count_images(value: Option<&JsonValue>) -> usize {
    value
        .and_then(|value| value.get("output"))
        .and_then(JsonValue::as_array)
        .map_or(0, |output| {
            output
                .iter()
                .filter(|item| item.get("type") == Some(&JsonValue::from("image")))
                .count()
        })
}

fn describe(call: &CodemodeHostCall) -> String {
    format!(
        "{}{}({})",
        if call.target == CodemodeHostCallTarget::Tool {
            "tools."
        } else {
            ""
        },
        call.name,
        call.args
            .as_ref()
            .map(pi_durable_rs_js::stringify)
            .unwrap_or_default()
    )
}

/// Structural JSON equality; key order does not matter, and numbers compare as JavaScript numbers.
fn same_json(a: Option<&JsonValue>, b: Option<&JsonValue>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => Json::from(a.clone()) == Json::from(b.clone()),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use pi_durable_rs_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxToolCallOptions, faux_assistant_message, faux_tool_call,
    };
    use pi_durable_rs_ai::types::{AssistantMessage, StopReason};
    use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::harness::harness::tests::{entries_text, faux_agent, input, open_harness_with};
    use crate::harness::types::RootOptions;

    fn nested(
        is_error: bool,
        structured_output: Option<JsonValue>,
        diagnostics: Vec<ToolDiagnostic>,
    ) -> NestedToolExecutionResult {
        let mut result: NestedToolExecutionResult = pi_durable_rs_js::from_value(json!({
            "taskId": 1,
            "isError": is_error,
            "diagnostics": diagnostics,
        }))
        .unwrap();
        result.structured_output = structured_output;
        result
    }

    #[test]
    fn nested_results_become_what_scripts_get() {
        let ok = outcome_of(
            "read",
            false,
            &nested(false, Some(json!("text")), Vec::new()),
        );
        assert_eq!(
            ok,
            CodemodeOutcome::Ok {
                ok: True,
                value: Some(json!("text"))
            }
        );
        // A structured tool's error result with a value resolves with it.
        let bash = outcome_of(
            "bash",
            true,
            &nested(true, Some(json!({ "exitCode": 1 })), Vec::new()),
        );
        assert_eq!(
            bash,
            CodemodeOutcome::Ok {
                ok: True,
                value: Some(json!({ "exitCode": 1 }))
            }
        );
        let failed = outcome_of(
            "read",
            true,
            &nested(
                true,
                None,
                vec![ToolDiagnostic {
                    severity: ToolDiagnosticSeverity::Error,
                    code: None,
                    message: "no such file".to_owned(),
                    key_order: Default::default(),
                }],
            ),
        );
        assert_eq!(
            failed,
            CodemodeOutcome::Err {
                ok: False,
                message: "no such file".to_owned(),
                properties: None
            }
        );
        let blocks = json!([{ "type": "text", "text": "a" }, { "type": "image" }, { "type": "text", "text": "b" }]);
        assert_eq!(text_of(Some(&blocks)), "a\nb");
        assert_eq!(cut(&"x".repeat(10), 8), "xxxxx...");
        assert!(same_json(
            Some(&json!({ "a": 1, "b": 2.0 })),
            Some(&json!({ "b": 2, "a": 1 }))
        ));
        assert!(!same_json(Some(&json!({})), None));
    }

    #[test]
    fn model_globals_become_internal_tool_calls() {
        let call = as_tool_call(CodemodeHostCall {
            id: 3,
            target: CodemodeHostCallTarget::Global,
            name: "models.classify".to_owned(),
            args: Some(json!([{ "provider": "p", "id": "m" }])),
        });
        assert_eq!(call.target, CodemodeHostCallTarget::Tool);
        assert_eq!(call.name, "pi.codemode.models.classify");
        assert_eq!(
            call.args,
            Some(json!({ "model": { "provider": "p", "id": "m" }, "context": null }))
        );
        assert_eq!(
            describe(&call),
            "tools.pi.codemode.models.classify({\"model\":{\"provider\":\"p\",\"id\":\"m\"},\"context\":null})"
        );
        assert_eq!(
            count_images(Some(
                &json!({ "output": [{ "type": "image" }, { "type": "text" }] })
            )),
            1
        );
    }

    fn answer(
        content: impl Into<pi_durable_rs_ai::providers::faux::FauxAssistantContent>,
        stop: StopReason,
    ) -> AssistantMessage {
        faux_assistant_message(
            content,
            FauxAssistantMessageOptions {
                stop_reason: Some(stop),
                ..FauxAssistantMessageOptions::default()
            },
        )
    }

    #[tokio::test]
    async fn a_script_calls_a_tool_and_returns_a_value() {
        let echo = ToolRegistration {
            name: "echo".to_owned(),
            description: "Echo the text".to_owned(),
            parameters: json!({ "type": "object", "properties": { "text": { "type": "string" } } }),
            constrained_sampling: None,
            namespace: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            subject: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(|args, _api, _context| {
                async move {
                    let text = args["text"].as_str().unwrap_or_default().to_owned();
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(vec![TextOrImageContent::Text(TextContent::new(text))].into()),
                        ..ToolExecutionResult::default()
                    }))
                }
                .boxed()
            }),
            cancel: None,
        };
        let sandbox = CodemodeSandbox::new(Default::default()).unwrap();
        let mut options = CodemodeToolOptions::new(Arc::new(sandbox));
        options.models = Some(false);
        let codemode = create_codemode_tool(options);
        let opened = open_harness_with(vec![codemode, echo]).await;
        let mut args = Map::new();
        args.insert(
            "code".to_owned(),
            json!("const said = await tools.echo({ text: \"hi\" });\nstore(\"k\", 1);\nreturn said + \"!\";"),
        );
        opened.faux.set_responses(vec![
            answer(
                faux_tool_call(
                    CODEMODE_TOOL_NAME,
                    args,
                    FauxToolCallOptions {
                        id: Some("call-1".to_owned()),
                    },
                ),
                StopReason::ToolUse,
            )
            .into(),
            answer("finished", StopReason::Stop).into(),
        ]);
        let root = opened
            .harness
            .root(
                &BACKGROUND_CONTEXT,
                Some(RootOptions {
                    agent: Some(faux_agent()),
                    init: None,
                }),
            )
            .await
            .unwrap();
        let submission = root.submit(input("go"), &BACKGROUND_CONTEXT).await.unwrap();
        submission.wait(&BACKGROUND_CONTEXT).await.unwrap();
        opened
            .harness
            .wait_for_idle(&BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let entries = entries_text(root.as_ref()).await;
        let result: JsonValue = entries
            .iter()
            .map(|text| serde_json::from_str::<JsonValue>(text).unwrap())
            .find(|entry| entry["kind"] == "pi.tool-result")
            .expect("a tool result");
        let message = &result["model"][0];
        assert_eq!(message["isError"], json!(false), "{message}");
        // The test clock ticks once per read, so the wall time is the reads the call made, in milliseconds.
        assert_eq!(
            message["content"],
            json!([
                { "type": "text", "text": "Script completed\nWall time 0.1 seconds\nOutput:\n" },
                { "type": "text", "text": "hi!" },
            ])
        );
        assert_eq!(
            message["details"],
            json!({ "calls": [{ "id": 1, "name": "echo", "args": "{\"text\":\"hi\"}", "status": "ok", "durationMs": message["details"]["calls"][0]["durationMs"] }] })
        );
        let conversation_id = root.id();
        let store = root
            .commit(
                Box::new(move |tx| {
                    async move {
                        let store = doc(tx, &CODEMODE_STORE_DOC.erased(), conversation_id).await?;
                        Ok(Box::new(store.value().map_err(draft_error)?.to_value()) as CommitValue)
                    }
                    .boxed()
                }),
                &BACKGROUND_CONTEXT,
                None,
            )
            .await
            .unwrap();
        let store = *store.downcast::<JsonValue>().unwrap();
        assert_eq!(store, json!({ "values": { "k": 1 } }));
        assert!(opened.reports.lock().is_empty());
        opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test]
    async fn a_dropped_run_removes_its_abort_listener_from_the_callers_signal() {
        let (started, on_started) = tokio::sync::mpsc::unbounded_channel::<()>();
        let hang = ToolRegistration {
            name: "hang".to_owned(),
            description: "Wait until aborted".to_owned(),
            parameters: json!({ "type": "object" }),
            constrained_sampling: None,
            namespace: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            subject: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(move |_args, _api, context| {
                let started = started.clone();
                async move {
                    let _ = started.send(());
                    let signal = context.abort_signal().cloned().expect("a task signal");
                    signal.wait().await;
                    Err(signal.reason().expect("aborted"))
                }
                .boxed()
            }),
            cancel: None,
        };
        let sandbox = CodemodeSandbox::new(Default::default()).unwrap();
        let mut options = CodemodeToolOptions::new(Arc::new(sandbox));
        options.models = Some(false);
        let mut codemode = create_codemode_tool(options);
        // The code mode tool, run under a signal of the test's and dropped once its script waits on `hang`, as a
        // caller that races it in a `select!` drops it.
        let (counted, listeners) = tokio::sync::oneshot::channel::<usize>();
        let counted = Arc::new(parking_lot::Mutex::new(Some(counted)));
        let on_started = Arc::new(tokio::sync::Mutex::new(on_started));
        let inner = codemode.execute.clone();
        codemode.execute = Arc::new(move |args, api, context| {
            let inner = inner.clone();
            let counted = counted.clone();
            let on_started = on_started.clone();
            async move {
                let controller = AbortController::new();
                let context =
                    pi_durable_rs_chord::context::with_abort_signal(controller.signal(), &context);
                let signal = context.abort_signal().cloned().expect("a signal");
                let run = (inner)(args, api, context);
                tokio::select! {
                    _ = run => panic!("the script waits on hang"),
                    _ = async { on_started.lock().await.recv().await } => {}
                }
                if let Some(counted) = counted.lock().take() {
                    let _ = counted.send(signal.listener_count());
                }
                Ok(ToolReturn::Result(ToolExecutionResult::default()))
            }
            .boxed()
        });
        let opened = open_harness_with(vec![codemode, hang]).await;
        let mut args = Map::new();
        args.insert("code".to_owned(), json!("return await tools.hang({});"));
        opened.faux.set_responses(vec![
            answer(
                faux_tool_call(
                    CODEMODE_TOOL_NAME,
                    args,
                    FauxToolCallOptions {
                        id: Some("call-1".to_owned()),
                    },
                ),
                StopReason::ToolUse,
            )
            .into(),
            answer("finished", StopReason::Stop).into(),
        ]);
        let root = opened
            .harness
            .root(
                &BACKGROUND_CONTEXT,
                Some(RootOptions {
                    agent: Some(faux_agent()),
                    init: None,
                }),
            )
            .await
            .unwrap();
        let _submission = root.submit(input("go"), &BACKGROUND_CONTEXT).await.unwrap();
        assert_eq!(listeners.await.unwrap(), 0);
        opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    /// The records of a script's `tools.read(a)` for a string, a number, an array and `null`, written by the TypeScript
    /// pi-durable's scenario runner for a copy of crates/pi-durable-rs/tests/scenarios/fixtures/codemode-script.json with
    /// this test's script and a `read` tool that answers "x": per nested call its task input, its `pi.tool.nested-call`
    /// document as created and the change that adds its result, and the `pi.live` slot it gets, as JSON text.
    const NON_OBJECT_CALLS_TYPESCRIPT: [[&str; 4]; 4] = [
        [
            r#"{"kind":"nested","parent":12,"parentCallId":"call-1","key":"c1","call":{"type":"toolCall","id":"call-1/c1","name":"read","arguments":"a.txt"}}"#,
            r#"{"version":1,"kind":"base","value":{"kind":"nested","taskId":17}}"#,
            r#"{"version":1,"kind":"delta","ops":[["s",["result"],{"taskId":17,"isError":true,"diagnostics":[{"severity":"error","code":"invalid_arguments","message":"Validation failed for tool \"read\":\n  - root: expected object, got string\n\nReceived arguments:\n\"a.txt\""}],"durationMs":0}]]}"#,
            r#"{"callId":"call-1/c1","parentCallId":"call-1","parentTaskId":12,"name":"read","taskId":17,"arguments":"a.txt","status":"pending"}"#,
        ],
        [
            r#"{"kind":"nested","parent":12,"parentCallId":"call-1","key":"c2","call":{"type":"toolCall","id":"call-1/c2","name":"read","arguments":1}}"#,
            r#"{"version":1,"kind":"base","value":{"kind":"nested","taskId":19}}"#,
            r#"{"version":1,"kind":"delta","ops":[["s",["result"],{"taskId":19,"isError":true,"diagnostics":[{"severity":"error","code":"invalid_arguments","message":"Validation failed for tool \"read\":\n  - root: expected object, got integer\n\nReceived arguments:\n1"}],"durationMs":0}]]}"#,
            r#"{"callId":"call-1/c2","parentCallId":"call-1","parentTaskId":12,"name":"read","taskId":19,"arguments":1,"status":"pending"}"#,
        ],
        [
            r#"{"kind":"nested","parent":12,"parentCallId":"call-1","key":"c3","call":{"type":"toolCall","id":"call-1/c3","name":"read","arguments":[1]}}"#,
            r#"{"version":1,"kind":"base","value":{"kind":"nested","taskId":21}}"#,
            r#"{"version":1,"kind":"delta","ops":[["s",["result"],{"taskId":21,"isError":true,"diagnostics":[{"severity":"error","code":"invalid_arguments","message":"Validation failed for tool \"read\":\n  - root: expected object, got array\n\nReceived arguments:\n[\n  1\n]"}],"durationMs":0}]]}"#,
            r#"{"callId":"call-1/c3","parentCallId":"call-1","parentTaskId":12,"name":"read","taskId":21,"arguments":[1],"status":"pending"}"#,
        ],
        [
            r#"{"kind":"nested","parent":12,"parentCallId":"call-1","key":"c4","call":{"type":"toolCall","id":"call-1/c4","name":"read","arguments":{}}}"#,
            r#"{"version":1,"kind":"base","value":{"kind":"nested","taskId":23}}"#,
            r#"{"version":1,"kind":"delta","ops":[["s",["result"],{"taskId":23,"isError":true,"diagnostics":[{"severity":"error","code":"invalid_arguments","message":"Validation failed for tool \"read\":\n  - path: missing\n\nReceived arguments:\n{}"}],"durationMs":0}]]}"#,
            r#"{"callId":"call-1/c4","parentCallId":"call-1","parentTaskId":12,"name":"read","taskId":23,"arguments":{},"status":"pending"}"#,
        ],
    ];

    /// The code mode tool result's details in the same run.
    const NON_OBJECT_CALLS_DETAILS_TYPESCRIPT: &str = r#"{"calls":[{"id":1,"name":"read","args":"\"a.txt\"","status":"error","durationMs":0,"error":"Validation failed for tool \"read\":\n  - root: expected object, got string\n\nReceived arguments:\n\"a.txt\""},{"id":2,"name":"read","args":"1","status":"error","durationMs":0,"error":"Validation failed for tool \"read\":\n  - root: expected object, got integer\n\nReceived arguments:\n1"},{"id":3,"name":"read","args":"[1]","status":"error","durationMs":0,"error":"Validation failed for tool \"read\":\n  - root: expected object, got array\n\nReceived arguments:\n[\n  1\n]"},{"id":4,"name":"read","args":"null","status":"error","durationMs":0,"error":"Validation failed for tool \"read\":\n  - path: missing\n\nReceived arguments:\n{}"}]}"#;

    /// Every number at key `durationMs` set to 0: the recorded run's clock stands still, the test clock ticks per read.
    fn zero_durations(value: &mut JsonValue) {
        match value {
            JsonValue::Object(map) => {
                for (key, member) in map.iter_mut() {
                    if key == "durationMs" && member.is_number() {
                        *member = json!(0);
                    } else {
                        zero_durations(member);
                    }
                }
            }
            JsonValue::Array(items) => items.iter_mut().for_each(zero_durations),
            _ => {}
        }
    }

    #[tokio::test]
    async fn a_tool_call_whose_arguments_are_not_an_object_makes_a_nested_call_that_fails_validation()
     {
        use crate::storage::memory::MemoryStorage;
        use crate::types::StorageWrite;

        let writes: Arc<parking_lot::Mutex<Vec<StorageWrite>>> = Arc::default();
        let kept = writes.clone();
        let storage = MemoryStorage::with_prepare_override(Box::new(move |prepared| {
            kept.lock().extend(prepared.writes.iter().cloned());
            prepared
        }));
        let read = ToolRegistration {
            name: "read".to_owned(),
            description: "The read tool".to_owned(),
            parameters: json!({
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "required": ["path"],
                "additionalProperties": false,
            }),
            constrained_sampling: None,
            namespace: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            subject: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(|_args, _api, _context| {
                async move {
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(vec![TextOrImageContent::Text(TextContent::new("x"))].into()),
                        ..ToolExecutionResult::default()
                    }))
                }
                .boxed()
            }),
            cancel: None,
        };
        let sandbox = CodemodeSandbox::new(Default::default()).unwrap();
        let mut options = CodemodeToolOptions::new(Arc::new(sandbox));
        options.models = Some(false);
        let codemode = create_codemode_tool(options);
        let opened = crate::harness::harness::tests::open_harness_on(
            Arc::new(storage),
            vec![read, codemode],
            None,
        )
        .await;
        let mut args = Map::new();
        args.insert(
            "code".to_owned(),
            json!("const out = [];\nfor (const a of [\"a.txt\", 1, [1], null]) {\n  try { out.push(await tools.read(a)); } catch (e) { out.push(String(e.message)); }\n}\nreturn out;"),
        );
        opened.faux.set_responses(vec![
            answer(
                faux_tool_call(
                    CODEMODE_TOOL_NAME,
                    args,
                    FauxToolCallOptions {
                        id: Some("call-1".to_owned()),
                    },
                ),
                StopReason::ToolUse,
            )
            .into(),
            answer("The script read the file.", StopReason::Stop).into(),
        ]);
        let root = opened
            .harness
            .root(
                &BACKGROUND_CONTEXT,
                Some(RootOptions {
                    agent: Some(faux_agent()),
                    init: None,
                }),
            )
            .await
            .unwrap();
        let submission = root.submit(input("go"), &BACKGROUND_CONTEXT).await.unwrap();
        submission.wait(&BACKGROUND_CONTEXT).await.unwrap();
        opened
            .harness
            .wait_for_idle(&BACKGROUND_CONTEXT)
            .await
            .unwrap();

        let writes: Vec<JsonValue> = writes
            .lock()
            .iter()
            .map(|write| serde_json::to_value(write).unwrap())
            .collect();
        // The task IDs follow the order of the IDs the recorded run minted; the test maps its own onto them.
        let inputs: Vec<&JsonValue> = writes
            .iter()
            .filter(|write| write["type"] == "task" && write["value"]["input"]["kind"] == "nested")
            .map(|write| &write["value"])
            .collect();
        let mut seen = Vec::new();
        let mut actual = Vec::new();
        for task in inputs {
            if seen.contains(&task["id"]) {
                continue;
            }
            seen.push(task["id"].clone());
            let input = &task["input"];
            let key = input["key"].as_str().unwrap();
            let created = writes
                .iter()
                .find(|write| {
                    write["type"] == "document.create"
                        && write["record"]["kind"] == "pi.tool.nested-call"
                        && write["record"]["key"] == key
                })
                .expect("its nested call document");
            let document = &created["record"]["id"];
            let mut changed = writes
                .iter()
                .find(|write| write["type"] == "document.change" && write["id"] == *document)
                .expect("its result")["content"]
                .clone();
            zero_durations(&mut changed);
            let slot = writes
                .iter()
                .filter(|write| write["type"] == "document.change")
                .flat_map(|write| {
                    write["content"]["ops"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                })
                .flat_map(|op| match op[0].as_str() {
                    Some("s") if op[1] == json!(["nestedTools"]) => {
                        op[2].as_array().cloned().unwrap_or_default()
                    }
                    Some("p") if op[1] == json!(["nestedTools"]) => {
                        op[4].as_array().cloned().unwrap_or_default()
                    }
                    _ => Vec::new(),
                })
                .find(|slot| slot["taskId"] == task["id"])
                .expect("its slot");
            actual.push([
                pi_durable_rs_js::stringify(input),
                pi_durable_rs_js::stringify(&created["content"]),
                pi_durable_rs_js::stringify(&changed),
                pi_durable_rs_js::stringify(&slot),
            ]);
        }
        let entries = entries_text(root.as_ref()).await;
        let result: JsonValue = entries
            .iter()
            .map(|text| serde_json::from_str::<JsonValue>(text).unwrap())
            .find(|entry| entry["kind"] == "pi.tool-result")
            .expect("a tool result");
        let mut details = result["model"][0]["details"].clone();
        zero_durations(&mut details);
        assert_eq!(
            pi_durable_rs_js::stringify(&details),
            NON_OBJECT_CALLS_DETAILS_TYPESCRIPT
        );
        let expected: Vec<[String; 4]> = NON_OBJECT_CALLS_TYPESCRIPT
            .iter()
            .map(|records| records.map(str::to_owned))
            .collect();
        assert_eq!(actual, expected);
        opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }
}
