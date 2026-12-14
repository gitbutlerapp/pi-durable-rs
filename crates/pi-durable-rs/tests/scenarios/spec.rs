//! The files of a scenario: `<name>.json` (`Spec`) and the recorded run in `expected/<name>/` (`RecordedRequest`,
//! `RecordedCommit`, `RecordedEvent`, `RecordedMcpMessage`, `RecordedDump`).

use std::collections::BTreeMap;

use pi_durable_rs::harness::types::{
    AgentChange, ConversationStreamOptions, HarnessCompactionSettings, HarnessSettings, ModelRef,
    PartialRetryPolicy, QueueMode, SubmissionDraft, ToolCaller, ToolDiagnostic, ToolExecutionMode,
    ToolExecutionResult, ToolNamespace, ToolOutputLimits, ToolReplay,
};
use pi_durable_rs::types::ConversationOwnership;
use pi_durable_rs_ai::types::{
    AssistantContent, CacheRetention, ModelCost, ModelInputLimits, ModelInputModality, StopReason,
};
use pi_durable_rs_ai::{FauxModelDefinition, FauxTokenSize};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

/// 2026-01-01T00:00:00Z.
const DEFAULT_CLOCK_START: f64 = 1_767_225_600_000.0;

/// A scenario file, `<name>.json`.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Spec {
    pub description: String,
    /// The mulberry32 seed `Math.random()` draws from.
    #[serde(default = "default_seed")]
    pub seed: u32,
    #[serde(default)]
    pub clock: Clock,
    #[serde(default)]
    pub faux: Faux,
    #[serde(default)]
    pub settings: Settings,
    /// The root's agent. Absent, the faux model.
    pub agent: Option<Agent>,
    #[serde(default)]
    pub signals: Vec<SignalDefinition>,
    /// Installs the code mode extension.
    #[serde(default)]
    pub codemode: Codemode,
    /// Installs the tool search extension after code mode.
    #[serde(default)]
    pub tool_search: bool,
    /// MCP servers, installed after `extensions` and before code mode. With them the run records `mcp.jsonl`.
    pub mcp: Option<Vec<McpServer>>,
    #[serde(default)]
    pub extensions: Vec<Extension>,
    /// The first Harness's faux responses.
    #[serde(default)]
    pub responses: Vec<Response>,
    #[serde(default)]
    pub steps: Vec<Step>,
    pub crash: Option<Crash>,
    /// Gates open from the start.
    #[serde(default)]
    pub released: Vec<String>,
    /// A SQLite file, relative to the scenario file, that the run starts from a copy of.
    pub database: Option<String>,
    /// The first Harness's answers to compaction summary requests, from a faux core of their own.
    pub summary_responses: Option<Vec<Response>>,
}

fn default_seed() -> u32 {
    1
}

/// The virtual clock, which moves only when a timer fires.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Clock {
    pub start: f64,
}

impl Default for Clock {
    fn default() -> Clock {
        Clock {
            start: DEFAULT_CLOCK_START,
        }
    }
}

/// The faux core of every incarnation.
#[derive(Deserialize, Clone, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Faux {
    /// Absent, `{"min": 3, "max": 3}`.
    pub token_size: Option<TokenSize>,
    pub models: Option<Vec<FauxModel>>,
}

impl Faux {
    pub fn token_size(&self) -> FauxTokenSize {
        match self.token_size {
            None => FauxTokenSize {
                min: Some(3.0),
                max: Some(3.0),
            },
            Some(TokenSize { min, max }) => FauxTokenSize { min, max },
        }
    }

    pub fn model_definitions(&self) -> Option<Vec<FauxModelDefinition>> {
        self.models
            .as_ref()
            .map(|models| models.iter().map(FauxModel::definition).collect())
    }
}

#[derive(Deserialize, Clone, Copy)]
#[serde(deny_unknown_fields)]
pub struct TokenSize {
    pub min: Option<f64>,
    pub max: Option<f64>,
}

/// A `FauxModelDefinition`.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct FauxModel {
    pub id: String,
    pub name: Option<String>,
    pub reasoning: Option<bool>,
    pub input: Option<Vec<ModelInputModality>>,
    pub input_limits: Option<ModelInputLimits>,
    pub cost: Option<ModelCost>,
    pub context_window: Option<f64>,
    pub max_tokens: Option<f64>,
}

impl FauxModel {
    pub fn definition(&self) -> FauxModelDefinition {
        let FauxModel {
            id,
            name,
            reasoning,
            input,
            input_limits,
            cost,
            context_window,
            max_tokens,
        } = self.clone();
        FauxModelDefinition {
            id,
            name,
            reasoning,
            input,
            input_limits,
            cost,
            context_window,
            max_tokens,
            ..FauxModelDefinition::default()
        }
    }
}

/// The `HarnessSettings` fields scenarios set.
#[derive(Deserialize, Clone, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Settings {
    pub compaction: Option<HarnessCompactionSettings>,
    pub retry: Option<PartialRetryPolicy>,
    pub stream: Option<ConversationStreamOptions>,
    pub tool_execution: Option<ToolExecutionMode>,
    pub steering_mode: Option<QueueMode>,
    pub follow_up_mode: Option<QueueMode>,
}

impl Settings {
    pub fn harness_settings(&self) -> HarnessSettings {
        let Settings {
            compaction,
            retry,
            stream,
            tool_execution,
            steering_mode,
            follow_up_mode,
        } = self;
        HarnessSettings {
            compaction: compaction.clone(),
            retry: *retry,
            stream: stream.clone(),
            tool_execution: *tool_execution,
            steering_mode: *steering_mode,
            follow_up_mode: *follow_up_mode,
            ..HarnessSettings::default()
        }
    }
}

/// The `AgentChange` fields scenarios set. `null` clears a field.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Agent {
    #[serde(default, deserialize_with = "present")]
    pub model: Option<Option<ModelRef>>,
    #[serde(default, deserialize_with = "present")]
    pub instructions: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    pub max_turns: Option<Option<f64>>,
    #[serde(default, deserialize_with = "present")]
    pub cache_retention: Option<Option<CacheRetention>>,
}

impl Agent {
    pub fn change(&self) -> AgentChange {
        let Agent {
            model,
            instructions,
            max_turns,
            cache_retention,
        } = self.clone();
        AgentChange {
            model,
            instructions,
            max_turns,
            cache_retention,
            ..AgentChange::default()
        }
    }
}

/// A field that is present, `null` included, as `Some`.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct SignalDefinition {
    pub name: String,
    #[serde(default = "default_signal_version")]
    pub version: u32,
    pub schema: Value,
}

fn default_signal_version() -> u32 {
    1
}

/// `true`, `false` or the code mode extension's options.
#[derive(Deserialize, Clone)]
#[serde(untagged)]
pub enum Codemode {
    Installed(bool),
    Options(CodemodeOptions),
}

impl Default for Codemode {
    fn default() -> Codemode {
        Codemode::Installed(false)
    }
}

impl Codemode {
    /// The extension's `models` option when it is installed.
    pub fn models(&self) -> Option<bool> {
        match self {
            Codemode::Installed(false) => None,
            Codemode::Installed(true) => Some(false),
            Codemode::Options(options) => Some(options.models),
        }
    }
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CodemodeOptions {
    #[serde(default)]
    pub models: bool,
}

/// An MCP server on pi-mcp's in-memory transport, connected anew by every Harness.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct McpServer {
    pub name: String,
    /// The configured description, the namespace's summary.
    pub description: Option<String>,
    #[serde(default)]
    pub exposure: McpExposure,
    /// What `initialize` answers with.
    pub instructions: Option<String>,
    #[serde(default)]
    pub tools: Vec<McpTool>,
}

#[derive(Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum McpExposure {
    #[default]
    Direct,
    /// Every tool is deferred.
    Codemode,
    /// Every tool is deferred.
    Deferred,
}

/// An MCP `Tool`, which `tools/list` answers with, and how the server answers a call.
#[derive(Deserialize, Clone)]
pub struct McpTool {
    #[serde(flatten)]
    pub tool: Map<String, Value>,
    /// The `CallToolResult`. Absent, one text block `<tool name> <arguments JSON>`.
    pub result: Option<Value>,
    /// A JSON-RPC error to answer with instead.
    pub error: Option<McpError>,
    /// A gate the answer waits for.
    pub gate: Option<String>,
}

impl McpTool {
    pub fn name(&self) -> Option<&str> {
        self.tool.get("name").and_then(Value::as_str)
    }
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct McpError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

/// An extension with sections and tools.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Extension {
    pub name: String,
    /// The code-mode namespace of its tools.
    pub namespace: Option<ToolNamespace>,
    pub sections: Option<Vec<Section>>,
    pub tools: Option<Vec<Tool>>,
}

/// A section that renders `text`.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Section {
    pub name: String,
    pub text: String,
    pub tag: Option<bool>,
}

/// The `ToolRegistration` fields that are JSON, and `run`.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Tool {
    pub name: String,
    /// Absent, `The <name> tool`.
    pub description: Option<String>,
    /// Absent, an object with any properties.
    pub parameters: Option<Value>,
    pub replay: Option<ToolReplay>,
    pub execution_mode: Option<ToolExecutionMode>,
    pub callers: Option<Vec<ToolCaller>>,
    pub structured_output_schema: Option<Value>,
    /// The argument names a call's `subject` keeps, in this order, each one the arguments have.
    pub subject: Option<Vec<String>>,
    pub output_limits: Option<ToolOutputLimits>,
    /// What a call does, in order. Without a `return`, the result is one text block: `<tool name> <arguments JSON>`,
    /// then a line `nested <structuredOutput JSON> <isError>` per nested result and `signal <state JSON>` per signal
    /// read.
    #[serde(default)]
    pub run: Vec<Action>,
}

/// One action of a tool call.
#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub enum Action {
    /// `api.output(text)`.
    Output(String),
    /// `api.details(value)`.
    Details(Value),
    Diagnostic(ToolDiagnostic),
    /// Nested calls (`api.executeTool`), a list at once.
    Call(Calls),
    /// Park until `now() + ms`. The rerun after the wake goes on with the next action.
    Sleep(f64),
    /// Read the signal. Without a state, park on it and its deadline, and read it again after the wake.
    WaitSignal(WaitSignal),
    /// Wait until the gate opens.
    Gate(String),
    /// Throw an `Error` with this message.
    Throw(String),
    Return(Box<ToolExecutionResult>),
}

#[derive(Deserialize, Clone)]
#[serde(untagged)]
pub enum Calls {
    One(Call),
    Many(Vec<Call>),
}

impl Calls {
    pub fn calls(&self) -> &[Call] {
        match self {
            Calls::One(call) => std::slice::from_ref(call),
            Calls::Many(calls) => calls,
        }
    }
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub name: String,
    /// Absent, `{}`.
    pub args: Option<Value>,
    pub key: Option<String>,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WaitSignal {
    pub name: String,
    pub key: String,
    pub timeout_ms: Option<f64>,
}

/// A faux response: one text block, or a message. The runner builds it when its request is made, so its timestamp is
/// the clock then.
#[derive(Clone)]
pub enum Response {
    Text(String),
    Message(ResponseMessage),
}

impl Response {
    /// The gate the response waits for before it is built and streamed.
    pub fn gate(&self) -> Option<&str> {
        match self {
            Response::Text(_) => None,
            Response::Message(message) => message.gate.as_deref(),
        }
    }
}

impl<'de> Deserialize<'de> for Response {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Response, D::Error> {
        match Value::deserialize(deserializer)? {
            Value::String(text) => Ok(Response::Text(text)),
            value => serde_json::from_value(value)
                .map(Response::Message)
                .map_err(serde::de::Error::custom),
        }
    }
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ResponseMessage {
    pub content: ResponseContent,
    /// Absent, `toolUse` with a tool call and `stop` without.
    pub stop_reason: Option<StopReason>,
    pub error_message: Option<String>,
    pub response_id: Option<String>,
    pub gate: Option<String>,
}

#[derive(Deserialize, Clone)]
#[serde(untagged)]
pub enum ResponseContent {
    Text(String),
    Blocks(Vec<AssistantContent>),
}

/// The second Harness, opened on the same file after the storage stopped.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Crash {
    /// The storage stores this many batches, then that `commit()` and every later Storage call of the Harness throw.
    pub after_commit: usize,
    /// The second Harness's faux responses.
    #[serde(default)]
    pub responses: Vec<Response>,
    #[serde(default)]
    pub steps: Vec<Step>,
}

/// One step of the run.
#[derive(Deserialize, Clone)]
#[serde(try_from = "RawStep")]
pub struct Step {
    /// The conversation the step acts on. Absent, the root.
    pub conversation: Option<u64>,
    pub action: StepAction,
}

#[derive(Clone)]
pub enum StepAction {
    /// Submit, and wait for it to settle when `wait`. `name` names it for a later `Wait`.
    Submit {
        draft: SubmissionDraft,
        name: Option<String>,
        wait: bool,
    },
    /// Wait for a named submission.
    Wait(String),
    /// `harness.waitForIdle()`.
    Idle,
    /// Let the run go on, firing timers due within `ms`, then move the clock to `now + ms`.
    Advance(f64),
    /// `harness.signal()` to the live tool task of the call.
    Signal(SignalStep),
    /// `compact()`, and wait for its task.
    Compact(CompactStep),
    Reset(ResetStep),
    Configure(Agent),
    Abort,
    /// Fork at an entry, then submit to the fork and wait.
    Fork(ForkStep),
    /// Queue more responses. A request made before the step doesn't see them.
    Respond(Vec<Response>),
    /// Open a gate once nothing can happen without a timer. It stays open for the rest of the run.
    Release(String),
    /// Install an extension in the incarnation's registry once nothing can happen without a timer, in place of one
    /// of the same name, as a provider whose tools arrive late does.
    Install(Extension),
    /// `harness.resume()`.
    Resume,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SignalStep {
    pub call_id: String,
    pub name: String,
    pub key: String,
    pub value: Value,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CompactStep {
    pub instructions: Option<String>,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ResetStep {
    pub handoff: Option<String>,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ForkStep {
    pub at: u64,
    /// Absent, ownerless.
    pub ownership: Option<ConversationOwnership>,
    pub agent: Option<Agent>,
    pub submit: Option<SubmissionDraft>,
}

/// A step as written: one action key, with `as` and `wait` next to `submit`.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct RawStep {
    conversation: Option<u64>,
    submit: Option<SubmissionDraft>,
    #[serde(rename = "as")]
    name: Option<String>,
    wait: Option<RawWait>,
    idle: Option<bool>,
    advance: Option<f64>,
    signal: Option<SignalStep>,
    compact: Option<CompactStep>,
    reset: Option<ResetStep>,
    configure: Option<Agent>,
    abort: Option<bool>,
    fork: Option<ForkStep>,
    respond: Option<Vec<Response>>,
    release: Option<String>,
    install: Option<Extension>,
    resume: Option<bool>,
}

/// `wait`: a submission's name on its own, `false` next to `submit`.
#[derive(Deserialize, Clone)]
#[serde(untagged)]
enum RawWait {
    Name(String),
    Flag(bool),
}

impl TryFrom<RawStep> for Step {
    type Error = String;

    fn try_from(raw: RawStep) -> Result<Step, String> {
        let RawStep {
            conversation,
            submit,
            name,
            wait,
            idle,
            advance,
            signal,
            compact,
            reset,
            configure,
            abort,
            fork,
            respond,
            release,
            install,
            resume,
        } = raw;
        let mut actions = Vec::new();
        match (submit, wait) {
            (Some(draft), None) => actions.push(StepAction::Submit {
                draft,
                name,
                wait: true,
            }),
            (Some(draft), Some(RawWait::Flag(wait))) => {
                actions.push(StepAction::Submit { draft, name, wait })
            }
            (Some(_), Some(RawWait::Name(_))) => {
                return Err("a submit step's wait is true or false".into());
            }
            (None, wait) => {
                if name.is_some() {
                    return Err("as without submit".into());
                }
                match wait {
                    None => {}
                    Some(RawWait::Name(name)) => actions.push(StepAction::Wait(name)),
                    Some(RawWait::Flag(_)) => {
                        return Err("a wait step names a submission".into());
                    }
                }
            }
        }
        let flags = [
            ("idle", idle, StepAction::Idle),
            ("abort", abort, StepAction::Abort),
            ("resume", resume, StepAction::Resume),
        ];
        for (key, flag, action) in flags {
            match flag {
                None => {}
                Some(true) => actions.push(action),
                Some(false) => return Err(format!("{key} is true when present")),
            }
        }
        actions.extend(advance.map(StepAction::Advance));
        actions.extend(signal.map(StepAction::Signal));
        actions.extend(compact.map(StepAction::Compact));
        actions.extend(reset.map(StepAction::Reset));
        actions.extend(configure.map(StepAction::Configure));
        actions.extend(fork.map(StepAction::Fork));
        actions.extend(respond.map(StepAction::Respond));
        actions.extend(release.map(StepAction::Release));
        actions.extend(install.map(StepAction::Install));
        let action = actions.pop().ok_or("a step without an action")?;
        if !actions.is_empty() {
            return Err("a step with more than one action".into());
        }
        Ok(Step {
            conversation,
            action,
        })
    }
}

/// A line of `requests.jsonl`: one faux provider request.
#[expect(
    dead_code,
    reason = "the checks compare the recorded lines as JSON; the fields give their format"
)]
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct RecordedRequest {
    pub index: u64,
    /// 0, or 1 after the crash.
    pub incarnation: u64,
    /// How many of its incarnation's `respond` steps had run when the request was made.
    pub responded: u64,
    /// The gates open when the request was made, in the order they opened. Absent while none is.
    pub released: Option<Vec<String>>,
    pub model: String,
    /// The transcript context: system prompt, messages and tools.
    pub context: Value,
    /// The request options without callbacks and the abort signal.
    pub options: Map<String, Value>,
    /// Every event the faux provider streamed.
    pub events: Vec<Value>,
}

/// A line of `commits.jsonl`: one batch that `Storage.commit()` stored.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct RecordedCommit {
    /// The index of the `commit()` call. Group commit stores several batches in one call.
    pub call: u64,
    pub seq: u64,
    /// `StorageWrite`s.
    pub writes: Vec<Value>,
}

/// A line of `events.jsonl`.
#[expect(
    dead_code,
    reason = "the checks compare the recorded lines as JSON; the fields give their format"
)]
#[derive(Deserialize, Clone)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum RecordedEvent {
    /// A commit publication (`Session.observeCommits`).
    Commit { seq: u64, changes: Value },
    /// A change of the root conversation's `pi.live` document (`observeDoc`).
    Live { value: Value },
    /// An `onReport`.
    Report { kind: Value, message: String },
    /// A signal step's result.
    Signal {
        #[serde(rename = "callId")]
        call_id: String,
        result: Value,
    },
    /// The storage stopped.
    Crash {
        #[serde(rename = "afterCommit")]
        after_commit: u64,
    },
    /// The second Harness opened.
    Reopen,
}

/// A line of `mcp.jsonl`: a JSON-RPC message an MCP server received.
#[expect(
    dead_code,
    reason = "the checks compare the recorded lines as JSON; the fields give their format"
)]
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct RecordedMcpMessage {
    pub server: String,
    pub message: Value,
}

/// `dump.json`: the SQLite file after the run. A JSON column holds `{"$json": value}`, a blob `{"$blob": base64}`.
#[expect(
    dead_code,
    reason = "the checks compare the recorded lines as JSON; the fields give their format"
)]
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RecordedDump {
    pub user_version: i64,
    /// The rows of `sqlite_master` other than SQLite's own.
    pub schema: Vec<Value>,
    pub tables: BTreeMap<String, RecordedTable>,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct RecordedTable {
    pub columns: Vec<String>,
    /// Each row maps every column, in order, to its value.
    pub rows: Vec<Map<String, Value>>,
}
