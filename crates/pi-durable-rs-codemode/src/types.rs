//! - `unknown` values that may be `undefined` (tool arguments and results, `CodemodeResult.value`,
//!   `CodemodeOutcome.value`, `CodemodeHostCall.args`) are `Option<Value>`: `None` is `undefined`, `Some(Value::Null)`
//!   is `null`. Serialized, `None` leaves the field out, as `JSON.stringify` does.
//! - Unions tagged by a boolean `ok` (`CodemodeResult`, `CodemodeOutcome`) are enums whose variants carry an `ok`
//!   field of type `True` or `False`, so the JSON shape stays `{ "ok": true, ... }`.
//! - `CodemodeTool.execute` is a boxed async closure that returns `Result`; a thrown error is
//!   `Err(CodemodeToolError)` with the message the script sees.
//! - `CodemodeSandboxOptions.wasm` is a `CodemodeWasmPromise`, a shared future of the module or of the loading error.
//! - Rust runs each VM on a thread of its own process, so `CodemodeSandboxOptions::worker_url` is the function that
//!   thread runs (`CodemodeWorkerUrl`), resolved when the worker is created.
//! - `CodemodeRun` is a trait; `result` is an async method.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use pi_durable_rs_js::AbortSignal;
use serde::de::{Deserializer, Error as _};
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::runtime::protocol::{HostToWorkerMessage, WorkerData};
use crate::runtime::worker::WorkerContext;
use crate::wasm::CodemodeWasmModule;

#[derive(Clone)]
pub struct CodemodeToolContext {
    /// Aborted when the script finishes (including unawaited calls), the
    /// execution times out, the caller aborts, or the sandbox is closed.
    pub signal: AbortSignal,
}

/// A JSON Schema document: an object or a boolean. Only used to render declarations; values are not validated
/// against it.
pub type CodemodeJsonSchema = Value;

/// An error a tool's `execute` throws. The script sees an `Error` with this message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct CodemodeToolError {
    pub message: String,
}

impl CodemodeToolError {
    pub fn new(message: impl Into<String>) -> CodemodeToolError {
        CodemodeToolError {
            message: message.into(),
        }
    }
}

/// What `execute` resolves to: the value (`None` for `undefined`) or the error it throws.
pub type CodemodeToolFuture =
    Pin<Box<dyn Future<Output = Result<Option<Value>, CodemodeToolError>> + Send>>;

/// `execute(args, context)`. `args` is whatever the script passed, after a JSON round trip (`None` for
/// `undefined`). The return value must be JSON-serializable; a thrown error surfaces in the script as an `Error`
/// with the same message.
pub type CodemodeToolExecute =
    Arc<dyn Fn(Option<Value>, CodemodeToolContext) -> CodemodeToolFuture + Send + Sync>;

#[derive(Clone)]
pub struct CodemodeTool {
    /// The script calls tools as `tools.<id>(args)`, where `<id>` is the name with characters that
    /// are not valid in identifiers replaced by `_` (see `to_codemode_identifier`), and also as
    /// `tools["<name>"](args)`. Globals are called as `<name>(args)` and must be identifiers, or
    /// `<namespace>.<member>`, which groups them into a frozen namespace object.
    pub name: String,
    /// Shown as a doc comment in `render_declarations`, and listed in `ALL_TOOLS` for tools.
    pub description: Option<String>,
    /// Schema of the single argument. Rendered as the parameter type; `unknown` when omitted.
    pub input_schema: Option<CodemodeJsonSchema>,
    /// Schema of the resolved value. Rendered as the promise type; `unknown` when omitted.
    pub output_schema: Option<CodemodeJsonSchema>,
    /// Globals only: `execute` receives all call arguments as an array instead of the first one.
    pub spread: Option<bool>,
    /// Globals only: TypeScript parameter list and return type for `render_declarations`, for
    /// example `(type: string, id?: string): Promise<Model[]>`. Replaces the rendering from the schemas.
    pub signature: Option<String>,
    pub execute: CodemodeToolExecute,
}

impl CodemodeTool {
    /// A tool with only a name and `execute`, the other fields unset.
    pub fn new(name: impl Into<String>, execute: CodemodeToolExecute) -> CodemodeTool {
        CodemodeTool {
            name: name.into(),
            description: None,
            input_schema: None,
            output_schema: None,
            spread: None,
            signature: None,
            execute,
        }
    }
}

impl fmt::Debug for CodemodeTool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodemodeTool")
            .field("name", &self.name)
            .field("description", &self.description)
            .field("input_schema", &self.input_schema)
            .field("output_schema", &self.output_schema)
            .field("spread", &self.spread)
            .field("signature", &self.signature)
            .finish_non_exhaustive()
    }
}

/// One item of the script's output, in the order the script produced it: `text()` and `console.*`
/// produce text items, with `console: true` for `console.*`, and `image()` image items. `data` is base64.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum CodemodeOutputItem {
    Text {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        console: Option<True>,
    },
    #[serde(rename_all = "camelCase")]
    Image { data: String, mime_type: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CodemodeCallStatus {
    Ok,
    Error,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeCall {
    pub name: String,
    pub status: CodemodeCallStatus,
    pub duration_ms: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CodemodeErrorKind {
    /// The script threw or failed to parse. `name` and `stack` come from the script's error.
    Script,
    /// The overall deadline expired, or a VM on the calling thread used up its interrupt budget.
    /// The execution ended and the VM was asked to stop; a worker or remote VM may still be computing.
    Timeout,
    /// The caller's signal fired or the sandbox was closed. The execution ended and the VM was asked to stop.
    Aborted,
    /// The VM or its transport failed outside the script's control (for example a wasm trap, a missing
    /// worker file, or a remote sandbox that failed).
    Sandbox,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeError {
    pub kind: CodemodeErrorKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
}

/// Keys the script changed with `store()`. Only successful executions report writes.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeStoreWrites {
    pub set: Map<String, Value>,
    /// Keys stored as `undefined`.
    pub delete: Vec<String>,
}

/// The `ok: true` of a successful `CodemodeResult` or `CodemodeOutcome`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct True;

/// The `ok: false` of a failed `CodemodeResult` or `CodemodeOutcome`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct False;

macro_rules! bool_literal {
    ($name:ident, $value:literal) => {
        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_bool($value)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<$name, D::Error> {
                if bool::deserialize(deserializer)? == $value {
                    Ok($name)
                } else {
                    Err(D::Error::custom(concat!("expected ", stringify!($value))))
                }
            }
        }
    };
}

bool_literal!(True, true);
bool_literal!(False, false);

/// Serde for an `unknown` field that may be `undefined`: absent is `None`, a present `null` is `Some(Value::Null)`.
pub mod undefined_or {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use serde_json::Value;

    pub fn serialize<S: Serializer>(
        value: &Option<Value>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Value>, D::Error> {
        Value::deserialize(deserializer).map(Some)
    }
}

/// `output` is kept for failed executions too, up to the failure. `exit()` completes with `value: undefined`.
/// `during`: in a `CodemodeSandboxBase::start` run that the script itself ended (it returned, threw, or exited),
/// the result being processed when it did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CodemodeResult {
    Ok(CodemodeResultOk),
    Err(CodemodeResultErr),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeResultOk {
    pub ok: True,
    #[serde(
        default,
        with = "undefined_or",
        skip_serializing_if = "Option::is_none"
    )]
    pub value: Option<Value>,
    pub output: Vec<CodemodeOutputItem>,
    pub calls: Vec<CodemodeCall>,
    pub store_writes: CodemodeStoreWrites,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub during: Option<CodemodeDuring>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeResultErr {
    pub ok: False,
    pub error: CodemodeError,
    pub output: Vec<CodemodeOutputItem>,
    pub calls: Vec<CodemodeCall>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub during: Option<CodemodeDuring>,
}

impl CodemodeResult {
    /// `result.ok`.
    pub fn ok(&self) -> bool {
        match self {
            CodemodeResult::Ok(_) => true,
            CodemodeResult::Err(_) => false,
        }
    }

    /// `result.output`.
    pub fn output(&self) -> &[CodemodeOutputItem] {
        match self {
            CodemodeResult::Ok(result) => &result.output,
            CodemodeResult::Err(result) => &result.output,
        }
    }

    /// `result.calls`.
    pub fn calls(&self) -> &[CodemodeCall] {
        match self {
            CodemodeResult::Ok(result) => &result.calls,
            CodemodeResult::Err(result) => &result.calls,
        }
    }

    /// `result.during`.
    pub fn during(&self) -> Option<&CodemodeDuring> {
        match self {
            CodemodeResult::Ok(result) => result.during.as_ref(),
            CodemodeResult::Err(result) => result.during.as_ref(),
        }
    }
}

/// Options every sandbox accepts, wherever its VM runs.
#[derive(Debug, Clone, Default)]
pub struct CodemodeSandboxBaseOptions {
    pub tools: Option<Vec<CodemodeTool>>,
    /// Functions exposed as top-level identifiers instead of on `tools`, for host helpers such as
    /// attaching an image to the result. They behave like tools (JSON round trip, promise result)
    /// but are not recorded in `result.calls`. Names must be identifiers and may not shadow the
    /// built-in globals (`tools`, `ALL_TOOLS`, `console`, `text`, `image`, `exit`, `store`, `load`).
    pub globals: Option<Vec<CodemodeTool>>,
    /// Overall deadline per execution, including time spent in tools. `f64::INFINITY` disables the
    /// deadline; the execution then only ends when the script settles or is aborted.
    /// Default: 300000.
    pub timeout_ms: Option<f64>,
    /// Maximum memory the QuickJS VM may allocate. Allocations beyond it fail inside the script as
    /// `InternalError: out of memory`. Default: no limit beyond wasm32's 4 GiB address space.
    pub memory_limit_bytes: Option<u64>,
}

/// Called once, when the worker a reservation was made for exits or could not be created. Must not fail.
pub type CodemodeWorkerRelease = Box<dyn FnOnce() + Send>;

/// `acquireWorker()`: reserves capacity for one worker, or denies admission with an error message.
pub type CodemodeAcquireWorker =
    Arc<dyn Fn() -> Result<CodemodeWorkerRelease, String> + Send + Sync>;

/// Resolves when a worker actually exits.
pub type CodemodeWorkerExited = Pin<Box<dyn Future<Output = ()> + Send>>;

/// `onWorkerStarted(exited)`. An error fails the execution and requests worker termination.
pub type CodemodeOnWorkerStarted =
    Arc<dyn Fn(CodemodeWorkerExited) -> Result<(), String> + Send + Sync>;

/// `CodemodeWasmModule | Promise<CodemodeWasmModule>`: a module, or one being loaded, shared by every execution. An
/// error is the loading failure's message.
#[derive(Clone)]
pub struct CodemodeWasmPromise(
    futures::future::Shared<
        futures::future::BoxFuture<'static, Result<CodemodeWasmModule, String>>,
    >,
);

impl CodemodeWasmPromise {
    /// A module the future loads.
    pub fn new(
        future: impl Future<Output = Result<CodemodeWasmModule, String>> + Send + 'static,
    ) -> Self {
        use futures::FutureExt;
        CodemodeWasmPromise(future.boxed().shared())
    }

    /// `Promise.reject(new Error(message))`.
    pub fn reject(message: impl Into<String>) -> Self {
        let message = message.into();
        CodemodeWasmPromise::new(async move { Err(message) })
    }

    /// The module, or the loading failure's message.
    pub async fn get(&self) -> Result<CodemodeWasmModule, String> {
        self.0.clone().await
    }
}

impl From<CodemodeWasmModule> for CodemodeWasmPromise {
    fn from(module: CodemodeWasmModule) -> Self {
        CodemodeWasmPromise::new(async move { Ok(module) })
    }
}

impl fmt::Debug for CodemodeWasmPromise {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodemodeWasmPromise")
            .finish_non_exhaustive()
    }
}

/// `parentPort.postMessage(message)` from a worker. The host checks what arrives, as it checks a structured clone.
pub type CodemodeWorkerPost = Arc<dyn Fn(Value) + Send + Sync>;

/// What a worker thread runs, the code of a worker module: it gets `workerData`, the host's messages and the
/// interrupt (`parentPort` and `workerData.interrupt`), and a function that posts to the host. The thread ends when it
/// returns, and a panic is the worker's `error` event.
pub type CodemodeWorkerMain =
    Box<dyn FnOnce(WorkerData, WorkerContext<HostToWorkerMessage>, CodemodeWorkerPost) + Send>;

/// `workerUrl`: resolves the code each worker runs when the worker is created. An error is a worker that cannot be
/// created, as `new Worker(url)` throws for a module it cannot resolve.
pub type CodemodeWorkerUrl = Arc<dyn Fn() -> Result<CodemodeWorkerMain, String> + Send + Sync>;

/// Options of `CodemodeSandbox`, which runs each VM on a thread of its own.
#[derive(Clone, Default)]
pub struct CodemodeSandboxOptions {
    pub base: CodemodeSandboxBaseOptions,
    /// Compiled `quickjs-wasi/quickjs.wasm`, usually from `load_quickjs_wasm`. Default: the embedded module.
    pub wasm: Option<CodemodeWasmPromise>,
    /// The code each worker thread runs. Default: `runtime::host::default_worker_url()`, this crate's own worker
    /// (runtime/worker.rs).
    pub worker_url: Option<CodemodeWorkerUrl>,
    /// Synchronously reserves capacity immediately before creating each worker, after loading wasm.
    /// Return an error to deny admission without starting a worker. Return a release callback, called once if
    /// worker construction fails or when the worker actually exits, not when the result settles.
    /// The release callback must not fail. Reservations can be shared across sandbox instances.
    pub acquire_worker: Option<CodemodeAcquireWorker>,
    /// Called once for each worker started by execute() or start(). `exited` resolves when that worker
    /// actually exits, which may be after the result and close() settle.
    /// Use it to keep the worker counted against host concurrency limits until it exits. An error from the
    /// callback fails the execution and requests worker termination.
    pub on_worker_started: Option<CodemodeOnWorkerStarted>,
}

impl fmt::Debug for CodemodeSandboxOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodemodeSandboxOptions")
            .field("base", &self.base)
            .field("wasm", &self.wasm)
            .field("worker_url", &self.worker_url.is_some())
            .field("acquire_worker", &self.acquire_worker.is_some())
            .field("on_worker_started", &self.on_worker_started.is_some())
            .finish()
    }
}

/// Whether a `CodemodeHostCall` is for a tool or a global.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CodemodeHostCallTarget {
    Tool,
    Global,
}

/// A call the script made in a `CodemodeSandboxBase::start` run, answered with `CodemodeRun::deliver()`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeHostCall {
    /// The VM's own number for the call, `1`, `2`, ... in the order the script made its calls (tools and globals).
    pub id: u64,
    pub target: CodemodeHostCallTarget,
    pub name: String,
    /// What the script passed, after a JSON round trip; for spread globals the argument list.
    #[serde(
        default,
        with = "undefined_or",
        skip_serializing_if = "Option::is_none"
    )]
    pub args: Option<Value>,
}

/// A tool as a `CodemodeSandboxBase::start` run's script sees it: `tools.<name>` and its `ALL_TOOLS` entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeDeclaredTool {
    pub name: String,
    /// The identifier the script uses, `tools.<jsName>`. Default: `to_codemode_identifier(name)`. A host that replays
    /// a run passes the one the run started with, so a changed mapping cannot rename a tool under a resumed script.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub js_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// A global as a `CodemodeSandboxBase::start` run's script sees it; the same names as `globals` allow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeDeclaredGlobal {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<bool>,
}

/// A call's answer. A rejection becomes an `Error` with `message` in the script, carrying the own properties of
/// `properties` (JSON values; `name`, `message`, and `stack` are ignored), for example `{ structuredOutput }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CodemodeOutcome {
    Ok {
        ok: True,
        #[serde(
            default,
            with = "undefined_or",
            skip_serializing_if = "Option::is_none"
        )]
        value: Option<Value>,
    },
    Err {
        ok: False,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        properties: Option<Map<String, Value>>,
    },
}

/// In a `CodemodeSandboxBase::start` run: the result the VM was processing when the script finished, 0 for its
/// first run, and the calls issued by then.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodemodeDuring {
    pub seq: u64,
    pub issued: u64,
}

pub struct CodemodeRunOptions {
    /// The VM clock's start, in ms since the epoch: `Date.now()` until the first result arrives.
    pub started_at: f64,
    /// Seeds `Math.random()` and the VM's other randomness.
    pub seed: u32,
    pub tools: Option<Vec<CodemodeDeclaredTool>>,
    pub globals: Option<Vec<CodemodeDeclaredGlobal>>,
    /// Namespaces whose tools may arrive while the script runs, as `CodemodeExecuteOptions::pending_namespaces`; their
    /// calls go to `on_call`.
    pub pending_namespaces: Option<Vec<String>>,
    pub store: Option<Map<String, Value>>,
    pub signal: Option<AbortSignal>,
    /// Deadline of this run in ms. Default: none (not the sandbox's default).
    pub timeout_ms: Option<f64>,
    /// The VM's fingerprint, before the script runs and before any of its calls.
    pub on_started: Option<Box<dyn FnMut(String) + Send>>,
    /// The script made a call. Answer it with `CodemodeRun::deliver()`, now or later.
    pub on_call: Box<dyn FnMut(CodemodeHostCall) + Send>,
    /// The VM processed result `seq` (`0`: the script's first run, before any result) and waits again, having
    /// issued `issued` calls in total.
    pub on_idle: Option<Box<dyn FnMut(u64, u64) + Send>>,
}

/// Why `CodemodeRun::deliver()` refused an answer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct CodemodeDeliverError(pub String);

/// A running `CodemodeSandboxBase::start` execution.
#[async_trait::async_trait]
pub trait CodemodeRun: Send + Sync {
    /// The run's result.
    async fn result(&self) -> CodemodeResult;
    /// Whether the run has its outcome: the script ended, timed out, or failed, or the run was aborted. Set when
    /// that is decided, before `result` settles; calls can no longer be answered. It does not mean the VM has exited.
    fn finished(&self) -> bool;
    /// Answer call `id` as result number `seq`. Results are numbered 1, 2, ... without gaps, and the VM applies them
    /// strictly in that order, whatever order they arrive in: after a gap it waits for the missing number. While it
    /// processes this one, its clock reads `now` (ms since the epoch), or the previous value if `now` is earlier.
    /// Fails for a call that is not waiting for an answer, a `seq` used before, or a `now` that is not finite.
    fn deliver(
        &self,
        seq: u64,
        now: f64,
        id: u64,
        outcome: CodemodeOutcome,
    ) -> Result<(), CodemodeDeliverError>;
}

/// `executePending(name, args, context)`: runs a call to a pending namespace's tool. `args` is what the script passed,
/// after a JSON round trip (`None` for `undefined`).
pub type CodemodeExecutePending =
    Arc<dyn Fn(String, Option<Value>, CodemodeToolContext) -> CodemodeToolFuture + Send + Sync>;

#[derive(Clone, Default)]
pub struct CodemodeExecuteOptions {
    pub signal: Option<AbortSignal>,
    /// Namespaces whose tools may arrive while the script runs, such as those of an MCP server that is still
    /// connecting. A member under one that the script's tools lack (`tools.mcp__docs__search`, `tools.mcp__docs.search`,
    /// `tools.mcp.docs.search` or `tools.MCP.Docs.Search` for `mcp__docs`; the namespace's segments compared as
    /// `comparable_name`s) calls `execute_pending` with the namespace's name and the rest as written
    /// (`mcp__docs__search`, `mcp__docs__Search`) instead of throwing that it does not exist. Under nested pending
    /// namespaces the longest wins (`pending_namespace_of`).
    pub pending_namespaces: Option<Vec<String>>,
    /// Runs a call to a pending namespace's tool: the host waits for the namespace's tools if need be, then runs the tool
    /// the name names among them (`find_tool_named`), or fails the call. Without it, such calls fail as unknown tools.
    pub execute_pending: Option<CodemodeExecutePending>,
    /// Overrides the sandbox default for this execution.
    pub timeout_ms: Option<f64>,
    /// Values the script reads with `load(key)`. Must be JSON-serializable. The script's own
    /// `store()` calls come back as `result.store_writes`; persisting them is up to the caller.
    pub store: Option<Map<String, Value>>,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        CodemodeOutcome, CodemodeOutputItem, CodemodeResult, CodemodeResultOk, CodemodeStoreWrites,
        False, True,
    };

    #[test]
    fn results_and_outcomes_keep_typescript_json_shapes() {
        let result = CodemodeResult::Ok(CodemodeResultOk {
            ok: True,
            value: None,
            output: Vec::from([CodemodeOutputItem::Text {
                text: "hi".to_owned(),
                console: Some(True),
            }]),
            calls: Vec::new(),
            store_writes: CodemodeStoreWrites::default(),
            during: None,
        });
        let value = serde_json::to_value(&result).unwrap();
        assert_eq!(
            value,
            json!({ "ok": true, "output": [{ "type": "text", "text": "hi", "console": true }], "calls": [], "storeWrites": { "set": {}, "delete": [] } })
        );
        assert_eq!(
            pi_durable_rs_js::from_value::<CodemodeResult>(value).unwrap(),
            result
        );

        let null =
            pi_durable_rs_js::from_value::<CodemodeOutcome>(json!({ "ok": true, "value": null }))
                .unwrap();
        assert_eq!(
            null,
            CodemodeOutcome::Ok {
                ok: True,
                value: Some(serde_json::Value::Null)
            }
        );
        let error = pi_durable_rs_js::from_value::<CodemodeOutcome>(
            json!({ "ok": false, "message": "no" }),
        )
        .unwrap();
        assert_eq!(
            error,
            CodemodeOutcome::Err {
                ok: False,
                message: "no".to_owned(),
                properties: None
            }
        );
    }
}
