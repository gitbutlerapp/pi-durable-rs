//! Port of packages/durable/src/codemode/codemode.ts at upstream 0b251093e, with the app's patch change 1
//! (patches/ts/01-codemode-section.patch): the `codemode` section leaves out the tools the request offers.
//!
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
//! Deviations from upstream:
//! - `CodemodeCall` runs as one loop inside `execute()`, as JavaScript's event loop runs upstream's class: the
//!   sandbox's callbacks (`onStarted`, `onCall`, `onIdle`) arrive over a channel, each promise upstream starts with
//!   `void` or `.then()` is a future whose completion is an event the loop handles, and continuations upstream runs
//!   after an already resolved promise (`gate.then()`, `await this.gate`) wait in a queue the loop drains after each
//!   event. Each callback carries the run's `finished` as it was when the sandbox made it, since the loop sees it later.
//!   Futures still in flight when the script's result arrives are dropped, where upstream's continue and find the call
//!   stopped.
//! - `CodemodeToolOptions.sandbox` is any [`CodemodeSandboxStart`]: `CodemodeSandbox` or a `CodemodeSandboxBase`,
//!   or a host's wrapper around one.
//! - `CodemodeGlobal.execute` is a boxed async closure that gets the call's arguments (`None` for `undefined`).
//! - The documents are read into the structs below and written through drafts with the same operations upstream's
//!   Proxy drafts record; the stored results are built as JSON in upstream's key order.
//! - The seed is `crypto.getRandomValues` on four bytes (`pi_js::globals`), read as a little-endian `u32` as a
//!   `Uint32Array` reads them.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};

use chord::context::Context;
use chord::delta::{Draft, Json};
use chord::json::{JsonValue, TypeError};
use chord::watch::PlainError;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use indexmap::IndexMap;
use pi_ai::types::{
    ConstrainedSamplingConfig, GrammarFormat, TextContent, TextOrImageContent,
    ToolConstrainedSampling,
};
use pi_codemode::types::{CodemodeHostCallTarget, False, True};
use pi_codemode::{
    CODEMODE_SOURCE_GRAMMAR, CodemodeDeclaredGlobal, CodemodeDeclaredTool, CodemodeErrorKind,
    CodemodeHostCall, CodemodeOutcome, CodemodeResult, CodemodeRun, CodemodeRunOptions,
    CodemodeSandbox, CodemodeSandboxBase, CodemodeSandboxError, parse_codemode_source,
    to_codemode_identifier,
};
use pi_js::{AbortController, AbortReason, utf16_len, utf16_slice};
use pi_schema::builders::{obj, str};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::codemode::describe::{
    DEFAULT_CODEMODE_INLINE_BUDGET, codemode_description, codemode_section, declared_namespaces,
    namespaces_of, sample_of,
};
use crate::codemode::models::{
    CATALOG_GLOBALS, CODEMODE_INTERNAL_PREFIX, GENERATE_IMAGES_TOOL, MAX_CONCURRENT_MODEL_CALLS,
    MODEL_CALLS, catalog_call, create_model_tools, model_call_arguments, model_call_tool,
};
use crate::codemode::output::{
    CallSummary, DEFAULT_MAX_OUTPUT_TOKENS, FormatOptions, Limits, OutputData, OutputFile,
    OutputFileResult, format_result,
};
use crate::documents::define_doc;
use crate::env::{ExecutionEnv, FileContent};
use crate::errors::error_message;
use crate::harness::define::{define_extension, define_tool, section};
use crate::harness::tool::{NESTED_CALL_DOC, NestedCallState, ToolTaskInput};
use crate::harness::types::{
    CommitValue, ExecuteToolOptions, Extension, NestedToolExecutionResult, ToolCaller,
    ToolDiagnostic, ToolDiagnosticSeverity, ToolExecutionApi, ToolExecutionResult,
    ToolOutputLimits, ToolRegistration, ToolReplay, ToolReturn,
};
use crate::search::{SearchDocument, rank_documents};
use crate::types::{
    CommonDocDefinition, ConversationDocToken, DocArgs, DocDefinition, DocumentFork,
    DocumentHistory, DocumentSemantics, Id, TaskDocToken, Tx,
};

/// Version of everything in this module that turns stored results into what a script sees: result mapping, globals,
/// start data. Bump it when that changes, so a call started before an upgrade is not replayed by different code.
pub const CODEMODE_MODULE_VERSION: f64 = 2.0;

pub const CODEMODE_TOOL_NAME: &str = "codemode";

/// One tool as the script sees it: `tools.<jsName>`.
///
/// `structured`: the tool declares `structuredOutputSchema`, so an error result with a value resolves with it.
/// `hidden`: an internal tool of this extension (`pi.codemode.*`), which scripts reach only through a global such as
/// `models.classify()`; never in `tools`, `ALL_TOOLS`, or tool search.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeclaredTool {
    name: String,
    js_name: String,
    description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    structured: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hidden: Option<bool>,
}

/// A namespace of the start data, as `describeNamespace()` and `searchTools()` see it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct StartNamespace {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    instructions: Option<String>,
    tools: Vec<String>,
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
    /// The namespaces the selected extensions declare (`Extension.namespace`), with their tools, as
    /// `describeNamespace()` and `searchTools()` see them; a namespace without tools yet is listed too.
    namespaces: Vec<StartNamespace>,
    globals: Vec<StartGlobal>,
    /// `max_output_tokens` of the script's options line, or the default.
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

/// What runs the scripts: `CodemodeSandbox`, a `CodemodeSandboxBase`, or a host's wrapper around one
/// (upstream's `CodemodeSandboxBase`, whose `start` a host may replace).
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
    /// Estimated tokens the tool declarations in the `codemode` section may use. Default 3000.
    pub inline_budget: Option<f64>,
    /// Give scripts `models.*`: the model catalog, classifiers, and image generation. Default true.
    pub models: Option<bool>,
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
            globals: None,
        }
    }
}

/// Outputs bounded by the script's own token budget; the Harness's limits only stop a runaway.
const OUTPUT_LIMITS: Limits = Limits {
    max_bytes: 4.0 * 1024.0 * 1024.0,
    max_lines: 100_000.0,
};

/// Globals for finding tools, answered from the start data, so a replay sees what the first run saw.
const DISCOVERY_GLOBALS: [&str; 3] = ["searchTools", "describeTool", "describeNamespace"];
const DEFAULT_SEARCH_LIMIT: usize = 8;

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
        replay: Some(ToolReplay::Safe),
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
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
                    .map(ToolReturn::Result)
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
    extension.sections = Some(vec![section(
        "codemode",
        Arc::new(move |input, _context| {
            // Deferred tools are found with `searchTools()`, as the coding agent leaves them out too.
            let callable: Vec<ToolRegistration> = input
                .agent
                .callable
                .iter()
                .filter(|tool| !tool.name.starts_with(CODEMODE_INTERNAL_PREFIX) && !tool.deferred)
                .cloned()
                .collect();
            let offered: HashSet<String> = input
                .agent
                .tools
                .iter()
                .map(|tool| tool.name.clone())
                .collect();
            let text = codemode_section(&callable, &offered, &input.agent.extensions, budget);
            async move { Ok(text) }.boxed()
        }),
        None,
    )]);
    define_extension(extension)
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

/// A tool result as upstream's code mode stores it (`copyJson` with `omitUndefinedProperties`): `output`, `isError`,
/// `diagnostics` when set, then `details`.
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
    pi_js::from_value(value).map_err(json_error)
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
    ReplayedTool {
        call: CodemodeHostCall,
        result: Result<Box<NestedToolExecutionResult>, AbortReason>,
    },
    ReleaseChecked {
        calls: Vec<CodemodeHostCall>,
        found: Result<Option<(usize, String)>, AbortReason>,
    },
    LaunchedTool {
        call: CodemodeHostCall,
        result: Result<Box<NestedToolExecutionResult>, AbortReason>,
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
}

/// A continuation upstream runs after a resolved promise: `gate.then(...)`, or `release()` after `await this.gate`.
enum Microtask {
    ReplayTool(CodemodeHostCall),
    DeliverReplayed,
    Release,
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
}

impl CodemodeCall {
    fn new(options: CodemodeToolOptions, api: Arc<dyn ToolExecutionApi>, context: Context) -> Self {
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

    async fn execute(mut self, source: &str) -> Result<ToolExecutionResult, AbortReason> {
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
                structured: tool.structured_output_schema.as_ref().map(|_| true),
                hidden: tool
                    .name
                    .starts_with(CODEMODE_INTERNAL_PREFIX)
                    .then_some(true),
            })
            .collect();
        let callable: Vec<&ToolRegistration> = agent
            .callable
            .iter()
            .filter(|tool| !tool.name.starts_with(CODEMODE_INTERNAL_PREFIX))
            .collect();
        let mut models: Vec<&str> = Vec::new();
        if self.options.models != Some(false) {
            models.extend(CATALOG_GLOBALS);
            models.extend(MODEL_CALLS.iter().map(|(global, _)| *global));
        }
        let mut globals: Vec<StartGlobal> = DISCOVERY_GLOBALS
            .iter()
            .chain(models.iter())
            .map(|name| StartGlobal {
                name: (*name).to_owned(),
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
        let tool_namespaces = namespaces_of(&agent.extensions);
        let namespaces: Vec<StartNamespace> = declared_namespaces(&agent.extensions)
            .into_iter()
            .map(|namespace| StartNamespace {
                tools: callable
                    .iter()
                    .filter(|tool| {
                        tool_namespaces
                            .get(&tool.name)
                            .is_some_and(|own| own.name == namespace.name)
                    })
                    .map(|tool| tool.name.clone())
                    .collect(),
                name: namespace.name,
                description: Some(namespace.description),
                instructions: namespace.instructions,
            })
            .collect();
        let now = api.now()?;
        let seed = {
            let mut bytes = [0u8; 4];
            pi_js::globals::get_random_values(&mut bytes);
            u32::from_le_bytes(bytes)
        };
        let task_id = api.task_id();
        let conversation_id = api.conversation_id();
        let timeout = source_options.timeout_ms.map(|timeout| timeout as f64);
        let max_output_tokens = source_options
            .max_output_tokens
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
                        Some(start) => pi_js::from_value(start.to_value()).map_err(json_error)?,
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
                                namespaces,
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
                    let state: JournalState =
                        pi_js::from_value(journal.value().map_err(draft_error)?.to_value())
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
            Found::Done(done) => return Ok(done),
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

        if self.start().version != CODEMODE_MODULE_VERSION {
            let message = format!(
                "The script cannot resume: it started under code mode version {}, this is {}.",
                pi_js::number_to_string(self.start().version),
                pi_js::number_to_string(CODEMODE_MODULE_VERSION)
            );
            return self.decide(error_result(message)).await;
        }
        let remaining = match self.start().deadline {
            Some(deadline) => Some(deadline - self.api.now()?),
            None => None,
        };
        if remaining.is_some_and(|remaining| remaining <= 0.0) {
            return self
                .decide(error_result(
                    "Script timed out: its deadline passed while it was interrupted.",
                ))
                .await;
        }

        // Removed when the run ends or its future is dropped: upstream's `finally { removeEventListener(...) }`.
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
    ) -> Result<ToolExecutionResult, AbortReason> {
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
            return Ok(ended);
        }
        if let Some(signal) = self.context.abort_signal() {
            signal.throw_if_aborted()?;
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
        // A replay that ends where the live run went on is a divergence (design §4.3).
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
                    .await;
            }
        }
        self.complete(result).await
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
                Microtask::ReplayTool(call) => {
                    let future = self.call_tool(call.clone());
                    self.spawn(async move {
                        Event::ReplayedTool {
                            call,
                            result: future.await,
                        }
                    });
                }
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
            Event::ReplayedTool { call, result } => match result {
                Ok(end) => {
                    let outcome = self.tool_ended(&call, end);
                    self.ready.insert(call.id, outcome);
                    self.deliver_replayed();
                }
                Err(error) => {
                    if self.stopped() {
                        return;
                    }
                    if self.aborted() {
                        self.fail(error);
                    } else {
                        // The key names another tool or other arguments.
                        self.diverge(format!(
                            "call {} is {}: {}",
                            call.id,
                            describe(&call),
                            error_message(&error)
                        ));
                    }
                }
            },
            Event::ReleaseChecked { calls, found } => {
                if self.stopped() {
                    return;
                }
                match found {
                    Err(error) => self.fail(error),
                    Ok(Some((index, other))) => {
                        let call = &calls[index];
                        let message =
                            format!("call {} is {}, but was {other}", call.id, describe(call));
                        self.diverge(message);
                    }
                    Ok(None) => self.finish_release(calls),
                }
            }
            Event::LaunchedTool { call, result } => {
                let done = result.map(|end| (self.tool_ended(&call, end), None));
                self.launched(call, done);
            }
            Event::LaunchedGlobal { call, result } => {
                let done = result.map(|outcome| {
                    let global = JournalGlobal {
                        name: call.name.clone(),
                        args: call.args.clone(),
                        outcome: serde_json::to_value(&outcome).unwrap_or(JsonValue::Null),
                    };
                    (outcome, Some(global))
                });
                self.launched(call, done);
            }
            Event::Pumped {
                batch,
                acks,
                result,
            } => self.pumped(batch, acks, result),
            Event::Diverged { message, result } => match result {
                Ok(()) => self.controller.abort(Some(plain_error(message))),
                Err(error) => self.fail(error),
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
        let committed = commit::<()>(
            &self.api,
            &self.context,
            Box::new(move |tx| {
                async move {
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

    /// Whether nothing more may happen: the run has its outcome, or the call decided or failed.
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
        commit::<ToolExecutionResult>(
            &self.api,
            &self.context,
            Box::new(move |tx| {
                async move {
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
            let outcome = pi_js::from_value(global.outcome).unwrap_or(CodemodeOutcome::Err {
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
            let mut found = Ok(None);
            for (index, call) in calls.iter().enumerate() {
                match earlier(&api, &context, call).await {
                    Err(error) => {
                        found = Err(error);
                        break;
                    }
                    Ok(Some(other)) => {
                        found = Ok(Some((index, other)));
                        break;
                    }
                    Ok(None) => {}
                }
            }
            Event::ReleaseChecked { calls, found }
        });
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
            let future = self.call_tool(call.clone());
            self.spawn(async move {
                Event::LaunchedTool {
                    call,
                    result: future.await,
                }
            });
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

    /// A live call ended: queue its result for the journal, or end the call when it failed.
    fn launched(
        &mut self,
        call: CodemodeHostCall,
        done: Result<(CodemodeOutcome, Option<JournalGlobal>), AbortReason>,
    ) {
        match done {
            Ok((outcome, global)) => {
                // A result after the outcome is decided has nowhere to go, and the call's API has ended.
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
            Err(error) => {
                // Stopped meanwhile: the outcome is decided, or a waiting model call gave up.
                if self.stopped() {
                    return;
                }
                if self.aborted() {
                    self.fail(error);
                } else {
                    // A key an earlier attempt admitted with another tool or other arguments: this attempt took
                    // another path.
                    self.diverge(format!(
                        "call {} is {}: {}",
                        call.id,
                        describe(&call),
                        error_message(&error)
                    ));
                }
            }
        }
    }

    /// The nested call of a tool call: waits for a model slot for an internal tool, then runs the tool.
    fn call_tool(
        &self,
        call: CodemodeHostCall,
    ) -> BoxFuture<'static, Result<Box<NestedToolExecutionResult>, AbortReason>> {
        // Passed as the script gave them; validation reports arguments that are not an object.
        let args = call_arguments(&call);
        let api = self.api.clone();
        let context = self.context.clone();
        let slots = self.model_slots.clone();
        let halted = self.halted.clone();
        let run = self.run.clone();
        let model = call.name.starts_with(CODEMODE_INTERNAL_PREFIX);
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
            let result = api
                .execute_tool(
                    &call.name,
                    args,
                    &context,
                    Some(ExecuteToolOptions {
                        key: Some(format!("c{}", call.id)),
                        progress: None,
                    }),
                )
                .await;
            drop(permit);
            result.map(Box::new)
        }
        .boxed()
    }

    /// What follows a tool call's result in `callTool()`: images counted, truncation noted, its row finished.
    fn tool_ended(
        &mut self,
        call: &CodemodeHostCall,
        result: Box<NestedToolExecutionResult>,
    ) -> CodemodeOutcome {
        if call.name == GENERATE_IMAGES_TOOL {
            self.generated_images += count_images(result.structured_output.as_ref());
        }
        let structured = self
            .start()
            .tools
            .iter()
            .find(|tool| tool.name == call.name)
            .is_some_and(|tool| tool.structured == Some(true));
        // A structured tool's preview may be cut even though its value for scripts is complete.
        if !structured && !result.diagnostics.is_empty() && !self.stopped() {
            self.note_truncation(call, &result.diagnostics);
        }
        let outcome = outcome_of(&call.name, structured, &result);
        self.finish_row(call.id, &outcome, &result);
        outcome
    }

    /// The script made a tool call: its row appears, running, also while it waits to launch.
    fn started(&mut self, call: &CodemodeHostCall) {
        if self.rows.contains_key(&call.id) {
            return;
        }
        let args = call.args.as_ref().map(pi_js::stringify).unwrap_or_default();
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
                error: None,
            },
        );
    }

    /// The call ended: an error result is an error row, also when the script got its value (bash's nonzero exit).
    fn finish_row(
        &mut self,
        id: u64,
        outcome: &CodemodeOutcome,
        result: &NestedToolExecutionResult,
    ) {
        let Some(row) = self.rows.get_mut(&id) else {
            return;
        };
        row.status = if result.is_error {
            CodemodeNestedCallStatus::Error
        } else {
            CodemodeNestedCallStatus::Ok
        };
        if let Some(duration) = result.duration_ms {
            row.duration_ms = Some(duration);
        }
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
        if result.is_error && !error.is_empty() {
            row.error = Some(cut(&error, ERROR_PREVIEW_CHARS));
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

    fn call_global(
        &self,
        call: &CodemodeHostCall,
    ) -> BoxFuture<'static, Result<CodemodeOutcome, AbortReason>> {
        let discovery = DISCOVERY_GLOBALS.contains(&call.name.as_str());
        let catalog = CATALOG_GLOBALS.contains(&call.name.as_str());
        let global = if discovery || catalog {
            None
        } else {
            self.options
                .globals
                .iter()
                .flatten()
                .find(|candidate| candidate.name == call.name)
                .cloned()
        };
        if !discovery && !catalog && global.is_none() {
            let outcome = CodemodeOutcome::Err {
                ok: False,
                message: format!("Unknown global {}", call.name),
                properties: None,
            };
            return async move { Ok(outcome) }.boxed();
        }
        // `undefined` stays undefined: the journal omits the value, and a replay resolves with undefined again.
        let value: BoxFuture<'static, Result<Option<JsonValue>, AbortReason>> = if discovery {
            let found = self.discover(call).map_err(plain_error);
            async move { found }.boxed()
        } else if catalog {
            let name = call.name.clone();
            let args = call.args.clone();
            let models = self.api.models();
            let context = self.context.clone();
            async move { catalog_call(&name, args.as_ref(), models, &context).await }.boxed()
        } else {
            let global = global.expect("a host global");
            (global.execute)(call.args.clone(), self.api.clone(), self.context.clone())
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

    /// `searchTools()`, `describeTool()`, `describeNamespace()`: answered from the start data.
    fn discover(&self, call: &CodemodeHostCall) -> Result<Option<JsonValue>, String> {
        let args: &[JsonValue] = match &call.args {
            Some(JsonValue::Array(items)) => items,
            _ => &[],
        };
        let start = self.start();
        let namespaces = &start.namespaces;
        let tools: Vec<&DeclaredTool> = start
            .tools
            .iter()
            .filter(|tool| tool.hidden != Some(true))
            .collect();
        let namespace_of_tool = |name: &str| {
            namespaces
                .iter()
                .find(|namespace| namespace.tools.iter().any(|tool| tool == name))
        };
        let matches_namespace = |namespace: &StartNamespace, query: &str| {
            namespace.name == query
                || to_codemode_identifier(&namespace.name) == to_codemode_identifier(query)
        };
        if call.name == "describeTool" {
            let Some(JsonValue::String(name)) = args.first() else {
                return Err("describeTool() expects a tool name".to_owned());
            };
            return Ok(tools
                .iter()
                .find(|tool| &tool.name == name || &tool.js_name == name)
                .map(|tool| JsonValue::String(tool.description.clone())));
        }
        if call.name == "describeNamespace" {
            let Some(JsonValue::String(name)) = args.first() else {
                return Err("describeNamespace() expects a namespace name".to_owned());
            };
            let Some(namespace) = namespaces
                .iter()
                .find(|candidate| matches_namespace(candidate, name))
            else {
                return Ok(None);
            };
            let mut value = Map::new();
            value.insert("name".to_owned(), JsonValue::from(namespace.name.clone()));
            if let Some(description) = &namespace.description {
                value.insert(
                    "description".to_owned(),
                    JsonValue::from(description.clone()),
                );
            }
            if let Some(instructions) = &namespace.instructions {
                value.insert(
                    "instructions".to_owned(),
                    JsonValue::from(instructions.clone()),
                );
            }
            value.insert(
                "tools".to_owned(),
                JsonValue::Array(
                    namespace
                        .tools
                        .iter()
                        .map(|tool| JsonValue::from(to_codemode_identifier(tool)))
                        .collect(),
                ),
            );
            return Ok(Some(JsonValue::Object(value)));
        }
        let Some(JsonValue::String(query)) = args.first() else {
            return Err("searchTools() expects a query string".to_owned());
        };
        // `options?.limit`: a primitive or null has no properties.
        let options = args.get(1).and_then(JsonValue::as_object);
        let limit = match options.and_then(|options| options.get("limit")) {
            None | Some(JsonValue::Null) => DEFAULT_SEARCH_LIMIT,
            Some(JsonValue::Number(limit)) => match limit.as_f64() {
                Some(limit) if limit.fract() == 0.0 && limit > 0.0 => limit as usize,
                _ => return Err("searchTools() limit must be a positive integer".to_owned()),
            },
            Some(_) => return Err("searchTools() limit must be a positive integer".to_owned()),
        };
        let namespace = match options.and_then(|options| options.get("namespace")) {
            None | Some(JsonValue::Null) => None,
            Some(JsonValue::String(namespace)) => Some(namespace.as_str()),
            Some(_) => return Err("searchTools() namespace must be a string".to_owned()),
        };
        let documents: Vec<SearchDocument> = tools
            .iter()
            .filter_map(|tool| {
                let own = namespace_of_tool(&tool.name);
                if let Some(namespace) = namespace
                    && !own.is_some_and(|own| matches_namespace(own, namespace))
                {
                    return None;
                }
                let namespace_text = own.map_or_else(String::new, |own| {
                    [
                        own.name.as_str(),
                        own.description.as_deref().unwrap_or(""),
                        own.instructions.as_deref().unwrap_or(""),
                    ]
                    .join(" ")
                });
                // `description` is the tool's sample: its description and declaration, with the parameters' names
                // and descriptions.
                Some(SearchDocument {
                    name: tool.name.clone(),
                    text: tool.description.clone(),
                    namespace_text: Some(namespace_text),
                })
            })
            .collect();
        let found = rank_documents(query, &documents, limit)
            .into_iter()
            .filter_map(|name| {
                let tool = tools.iter().find(|candidate| candidate.name == name)?;
                let mut value = Map::new();
                value.insert("name".to_owned(), JsonValue::from(tool.js_name.clone()));
                value.insert(
                    "description".to_owned(),
                    JsonValue::from(tool.description.clone()),
                );
                Some(JsonValue::Object(value))
            })
            .collect();
        Ok(Some(JsonValue::Array(found)))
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

/// The call an earlier attempt made under this call's key, when it is another one: another target, tool, or
/// arguments.
async fn earlier(
    api: &Arc<dyn ToolExecutionApi>,
    context: &Context,
    call: &CodemodeHostCall,
) -> Result<Option<String>, AbortReason> {
    let member = api
        .snapshot(
            &NESTED_CALL_DOC.erased(),
            DocArgs::owned_key(api.task_id(), format!("c{}", call.id)),
            context,
        )
        .await?;
    let Some(member) = member else {
        return Ok(None);
    };
    let state: NestedCallState = pi_js::from_value(member.to_value()).map_err(json_error)?;
    let Some(task_id) = state.task_id else {
        return Ok(None);
    };
    let Some(task) = api.get_task(task_id, context).await? else {
        return Ok(None);
    };
    let Ok(ToolTaskInput::Nested { call: made, .. }) =
        pi_js::from_value::<ToolTaskInput>(task.input)
    else {
        return Ok(None);
    };
    if call.target == CodemodeHostCallTarget::Tool
        && made.name == call.name
        && same_json(Some(&made.arguments), Some(&call_arguments(call)))
    {
        return Ok(None);
    }
    Ok(Some(format!(
        "tools.{}({})",
        made.name,
        pi_js::stringify(&made.arguments)
    )))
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
        call.args.as_ref().map(pi_js::stringify).unwrap_or_default()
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
    use chord::context::BACKGROUND_CONTEXT;
    use pi_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxToolCallOptions, faux_assistant_message, faux_tool_call,
    };
    use pi_ai::types::{AssistantMessage, StopReason};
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
        let mut result: NestedToolExecutionResult = pi_js::from_value(json!({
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
        content: impl Into<pi_ai::providers::faux::FauxAssistantContent>,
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
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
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
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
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
                let context = chord::context::with_abort_signal(controller.signal(), &context);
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

    /// Upstream's records of a script's `tools.read(a)` for a string, a number, an array and `null`, written by the
    /// TypeScript scenario runner at the pin for a copy of fixtures/scenarios/codemode-script.json with this test's
    /// script and a `read` tool that answers "x": per nested call its task input, its `pi.tool.nested-call` document as
    /// created and the change that adds its result, and the `pi.live` slot it gets, as JSON text.
    const NON_OBJECT_CALLS_UPSTREAM: [[&str; 4]; 4] = [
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
    const NON_OBJECT_CALLS_DETAILS_UPSTREAM: &str = r#"{"calls":[{"id":1,"name":"read","args":"\"a.txt\"","status":"error","durationMs":0,"error":"Validation failed for tool \"read\":\n  - root: expected object, got string\n\nReceived arguments:\n\"a.txt\""},{"id":2,"name":"read","args":"1","status":"error","durationMs":0,"error":"Validation failed for tool \"read\":\n  - root: expected object, got integer\n\nReceived arguments:\n1"},{"id":3,"name":"read","args":"[1]","status":"error","durationMs":0,"error":"Validation failed for tool \"read\":\n  - root: expected object, got array\n\nReceived arguments:\n[\n  1\n]"},{"id":4,"name":"read","args":"null","status":"error","durationMs":0,"error":"Validation failed for tool \"read\":\n  - path: missing\n\nReceived arguments:\n{}"}]}"#;

    /// Every number at key `durationMs` set to 0: upstream's scenario clock stands still, the test clock ticks per read.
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
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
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
        // The task IDs follow the order of the IDs upstream's run minted; the test maps its own onto them.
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
                pi_js::stringify(input),
                pi_js::stringify(&created["content"]),
                pi_js::stringify(&changed),
                pi_js::stringify(&slot),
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
            pi_js::stringify(&details),
            NON_OBJECT_CALLS_DETAILS_UPSTREAM
        );
        let expected: Vec<[String; 4]> = NON_OBJECT_CALLS_UPSTREAM
            .iter()
            .map(|records| records.map(str::to_owned))
            .collect();
        assert_eq!(actual, expected);
        opened.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }
}
