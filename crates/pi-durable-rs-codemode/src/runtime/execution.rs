//! Host side of an execution, shared by every place a VM can run.
//!
//! The host owns everything the script must not influence: the tool table, call records, output, the deadline, the
//! caller's abort signal, and the decoding of what the VM reports. The VM itself runs somewhere a `VmLauncher`
//! decides: a worker thread (`CodemodeSandbox`), the calling thread (`InlineCodemodeSandbox`), or another isolate
//! reached over RPC (`RemoteCodemodeSandbox`). The two sides only exchange the messages in `protocol.rs`, so the
//! launchers differ in transport and termination, not in behavior.
//!
//! Lifecycle of one execution:
//! 1. The constructor arms the deadline and abort listener, then asks the launcher for a channel.
//! 2. Messages from the VM arrive through `VmEvents::message`; tool calls run here and their results go back through
//!    `VmChannel::post`. Replies produced before the launcher has returned its channel are queued and flushed when it
//!    arrives.
//! 3. The first terminal event wins: `done`, `crash`, a launcher failure, the deadline, or an abort. `finish()`
//!    aborts pending tool calls, asks the channel to stop, and resolves the result once that request completes. A
//!    worker or remote VM may exit later. Later events are ignored.
//!
//! The launcher, not this class, is responsible for actually stopping a running VM: a worker is terminated, an
//! in-thread VM is interrupted and disposed, and a remote VM is told to stop at its next exchange.
//!
//! - JavaScript's single event loop becomes a tokio runtime: an execution captures the runtime it is created on, and
//!   handles the VM's events in order on one task of it, as Node handles a worker's messages on the host thread.
//!   `execute` and `start` must be called inside a tokio runtime.
//! - `VmEvents::message` takes a message in its JSON form, a `serde_json::Value`. A message of a known type whose
//!   fields do not have the protocol's types fails the execution with `Sandbox host failed: <why>`.
//! - Methods that throw return `Err(CodemodeSandboxError)` with the TypeScript sandbox's message, and `execute`
//!   reports "Sandbox is closed" the same way instead of rejecting.
//! - A `CodemodeOutcome`'s value and properties are `serde_json` values, which always serialize unless they nest
//!   deeper than `MAX_VALUE_DEPTH`, and its properties are a `Map`, which is always an object.
//! - Values that cross the bridge nest at most `MAX_VALUE_DEPTH` (1,000) levels deep. The TypeScript sandbox has no
//!   fixed limit: V8's `JSON.stringify` throws a `RangeError` once it runs out of stack, about 6,000 levels deep on
//!   Node's main thread, and the worker crashes with one when QuickJS's `JSON.stringify` runs out of the worker's
//!   stack, about 20,000 levels deep. Cloning, dropping and serializing a `serde_json::Value` recurse once per level,
//!   here and in every caller, and a debug build clones about 2,600 levels on a 2 MiB thread, so a fixed limit keeps
//!   every thread of the host safe. Past the limit the host gives the outcome the TypeScript sandbox gives when its
//!   engine runs out of stack: bridge JSON from the VM fails the execution with `RangeError: Maximum call stack size
//!   exceeded`, as a crashed worker does, and a value the host serializes for the VM (a tool's result, `deliver`, the
//!   store) fails with `Maximum call stack size exceeded`, as V8's `JSON.stringify` does.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use pi_durable_rs_js::abort::AbortListenerId;
use pi_durable_rs_js::{AbortController, AbortSignal};
use serde_json::{Map, Value};
use tokio::sync::{mpsc, watch};

use crate::names::{pending_namespace_of, to_codemode_identifier};
use crate::runtime::protocol::{
    HostToWorkerMessage, VmDeterministic, VmStartData, VmStartGlobal, VmStartTool, WorkerDone,
    WorkerToHostMessage, is_worker_to_host_message,
};
use crate::types::{
    CodemodeCall, CodemodeCallStatus, CodemodeDeclaredGlobal, CodemodeDeclaredTool,
    CodemodeDeliverError, CodemodeDuring, CodemodeError, CodemodeErrorKind, CodemodeExecuteOptions,
    CodemodeExecutePending, CodemodeHostCall, CodemodeHostCallTarget, CodemodeOutcome,
    CodemodeOutputItem, CodemodeResult, CodemodeResultErr, CodemodeResultOk, CodemodeRun,
    CodemodeRunOptions, CodemodeSandboxBaseOptions, CodemodeStoreWrites, CodemodeTool,
    CodemodeToolContext, False, True,
};

const DEFAULT_TIMEOUT_MS: f64 = 300_000.0;
const RESERVED_GLOBALS: [&str; 9] = [
    "tools",
    "ALL_TOOLS",
    "console",
    "text",
    "image",
    "exit",
    "globalThis",
    "store",
    "load",
];

/// `/^[A-Za-z_$][A-Za-z0-9_$]*$/`.
fn is_identifier(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_' || first == '$')
        && chars.all(|char| char.is_ascii_alphanumeric() || char == '_' || char == '$')
}

/// What a sandbox method throws, with the TypeScript sandbox's message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct CodemodeSandboxError {
    pub message: String,
}

impl CodemodeSandboxError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// Callbacks a launcher uses to report what its VM does.
#[derive(Clone)]
pub struct VmEvents {
    /// A message from the VM, in its JSON form. Validated here, so launchers can pass through anything they receive.
    pub message: Arc<dyn Fn(Value) + Send + Sync>,
    /// The VM failed or stopped outside the bridge, for example a worker exit or a remote error.
    pub failure: Arc<dyn Fn(CodemodeError) + Send + Sync>,
}

/// The host's handle on a running VM.
pub trait VmChannel: Send + Sync {
    fn post(&self, message: HostToWorkerMessage);
    /// Requests VM shutdown. Called once; may resolve before a worker or remote VM actually exits.
    fn stop(&self) -> BoxFuture<'static, Result<(), String>>;
}

/// Starts a VM for one execution. Failures become `sandbox` errors with the failure's message. The VM may start
/// reporting messages before the returned future settles.
pub type VmLauncher = Arc<
    dyn Fn(VmStartData, VmEvents) -> BoxFuture<'static, Result<Arc<dyn VmChannel>, String>>
        + Send
        + Sync,
>;

/// `error instanceof Error ? error.message : String(error)`: an error's `Display`.
pub fn error_message(error: &dyn std::fmt::Display) -> String {
    error.to_string()
}

/// The deepest nesting of arrays and objects a value crossing the bridge may have: `[]` is 1 level, `[[]]` 2. See
/// the module docs.
pub const MAX_VALUE_DEPTH: usize = pi_durable_rs_js::depth::MAX_DEPTH;

/// The message of the `RangeError` V8 throws when it runs out of stack.
const STACK_OVERFLOW: &str = "Maximum call stack size exceeded";

/// A value nests deeper than `MAX_VALUE_DEPTH`. pi-js's shared error.
use pi_durable_rs_js::depth::StackOverflow;

/// Whether `value` nests deeper than `max` levels, found without recursion.
fn nests_deeper_than(value: &Value, max: usize) -> bool {
    pi_durable_rs_js::depth::deeper_than(value, max)
}

/// Whether JSON text nests deeper than `MAX_VALUE_DEPTH`: the brackets outside strings.
fn json_exceeds_max_depth(json: &str) -> bool {
    let mut depth = 0;
    let mut in_string = false;
    let mut escaped = false;
    for byte in json.bytes() {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > MAX_VALUE_DEPTH {
                    return true;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    false
}

/// `JSON.stringify` of a value the host sends to the VM, failing where V8 runs out of stack.
fn stringify(value: &Value) -> Result<String, StackOverflow> {
    if nests_deeper_than(value, MAX_VALUE_DEPTH) {
        return Err(StackOverflow);
    }
    Ok(pi_durable_rs_js::stringify(value))
}

fn serialize_store(
    store: Option<&Map<String, Value>>,
) -> Result<Map<String, Value>, CodemodeSandboxError> {
    let mut serialized = Map::new();
    for (key, value) in store.into_iter().flatten() {
        let json =
            stringify(value).map_err(|StackOverflow| CodemodeSandboxError::new(STACK_OVERFLOW))?;
        serialized.insert(key.clone(), Value::String(json));
    }
    Ok(serialized)
}

/// The prelude that serializes values for the host runs in the same VM as the script, so a script that patches
/// built-ins (for example `Array.prototype.toJSON`) can make it send malformed data. Payloads that do not decode
/// fail with this error, and the execution fails as a sandbox error.
#[derive(Debug)]
struct BridgeError(String);

/// Why a message failed the execution: a `BridgeError`, a value nested deeper than `MAX_VALUE_DEPTH`, or any other
/// failure while handling it.
enum ReceiveError {
    Bridge(BridgeError),
    Overflow(StackOverflow),
    Host(String),
}

impl From<BridgeError> for ReceiveError {
    fn from(error: BridgeError) -> Self {
        ReceiveError::Bridge(error)
    }
}

impl From<StackOverflow> for ReceiveError {
    fn from(error: StackOverflow) -> Self {
        ReceiveError::Overflow(error)
    }
}

/// Why JSON from the VM did not decode.
enum ParseError {
    Overflow(StackOverflow),
    Invalid(serde_json::Error),
}

/// `JSON.parse` of text nested at most `MAX_VALUE_DEPTH` levels deep. serde_json runs without its recursion limit
/// (128 levels), and serde_stacker moves the parse to a stack on the heap as the nesting deepens (`pi_durable_rs_js::from_str`).
fn parse_json(json: &str) -> Result<Value, ParseError> {
    if json_exceeds_max_depth(json) {
        return Err(ParseError::Overflow(StackOverflow));
    }
    pi_durable_rs_js::from_str(json).map_err(ParseError::Invalid)
}

fn parse_bridge_json(json: &str, what: &str) -> Result<Value, ReceiveError> {
    parse_json(json).map_err(|error| match error {
        ParseError::Overflow(overflow) => overflow.into(),
        ParseError::Invalid(_) => BridgeError(format!("{what} is not valid JSON")).into(),
    })
}

fn parse_store_writes(json: &str) -> Result<CodemodeStoreWrites, ReceiveError> {
    let entries = parse_bridge_json(json, "store writes")?;
    let Value::Array(entries) = entries else {
        return Err(BridgeError("store writes are not an array".to_owned()).into());
    };
    let mut writes = CodemodeStoreWrites::default();
    for entry in entries {
        let malformed = || BridgeError("store writes contain a malformed entry".to_owned());
        let Value::Array(entry) = entry else {
            return Err(malformed().into());
        };
        let (key, value) = match entry.as_slice() {
            [Value::String(key)] => (key, None),
            [Value::String(key), Value::String(value)] => (key, Some(value)),
            _ => return Err(malformed().into()),
        };
        match value {
            None => writes.delete.push(key.clone()),
            Some(value) => {
                let what = format!(
                    "store value for {}",
                    pi_durable_rs_js::stringify(&Value::String(key.clone()))
                );
                writes
                    .set
                    .insert(key.clone(), parse_bridge_json(value, &what)?);
            }
        }
    }
    Ok(writes)
}

fn parse_script_error(json: &str) -> Result<CodemodeError, ReceiveError> {
    let parsed = parse_bridge_json(json, "script error")?;
    let Value::Object(parsed) = parsed else {
        return Err(BridgeError("script error is not an object".to_owned()).into());
    };
    let optional_string = |key: &str| match parsed.get(key) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(BridgeError("script error is malformed".to_owned())),
    };
    let Some(Value::String(message)) = parsed.get("message") else {
        return Err(BridgeError("script error is malformed".to_owned()).into());
    };
    Ok(CodemodeError {
        kind: CodemodeErrorKind::Script,
        name: optional_string("name")?,
        message: message.clone(),
        stack: optional_string("stack")?,
    })
}

struct PendingCall {
    /// The index of the call's record in `calls`; globals have none.
    record: Option<usize>,
    started_at: Instant,
    controller: AbortController,
}

/// Checks global names: identifiers or `namespace.member`, not shadowing a built-in global or each other.
fn check_globals<'a>(
    globals: impl IntoIterator<Item = &'a str>,
) -> Result<(), CodemodeSandboxError> {
    let mut names: Vec<&str> = Vec::new();
    let mut namespaces: Vec<&str> = Vec::new();
    for name in globals {
        let parts: Vec<&str> = name.split('.').collect();
        if parts.len() > 2
            || !parts.iter().all(|part| is_identifier(part))
            || RESERVED_GLOBALS.contains(&parts[0])
        {
            return Err(CodemodeSandboxError::new(format!(
                "Invalid global name \"{name}\""
            )));
        }
        if names.contains(&name) {
            return Err(CodemodeSandboxError::new(format!(
                "Global \"{name}\" is already registered"
            )));
        }
        if parts.len() == 2 && !namespaces.contains(&parts[0]) {
            namespaces.push(parts[0]);
        }
        names.push(name);
    }
    for name in namespaces {
        if names.contains(&name) {
            return Err(CodemodeSandboxError::new(format!(
                "Global \"{name}\" conflicts with the namespace \"{name}\""
            )));
        }
    }
    Ok(())
}

/// Callbacks of a host-controlled run: its calls go to the caller, which answers them with `deliver()`.
struct Control {
    on_started: Option<Box<dyn FnMut(String) + Send>>,
    on_call: Box<dyn FnMut(CodemodeHostCall) + Send>,
    on_idle: Option<Box<dyn FnMut(u64, u64) + Send>>,
}

/// Run the script's calls (a pending namespace's through `pending`); unused when `control` is set.
#[derive(Default)]
struct Executors {
    tools: HashMap<String, CodemodeTool>,
    globals: HashMap<String, CodemodeTool>,
    pending: Option<CodemodeExecutePending>,
}

struct ExecutionOptions {
    code: String,
    tools: Vec<CodemodeDeclaredTool>,
    globals: Vec<CodemodeDeclaredGlobal>,
    pending_namespaces: Vec<String>,
    executors: Executors,
    timeout_ms: f64,
    signal: Option<AbortSignal>,
    memory_limit_bytes: Option<u64>,
    store: Map<String, Value>,
    deterministic: Option<VmDeterministic>,
    control: Option<Control>,
    launch: VmLauncher,
}

/// What a VM reports, in the order the launcher reported it.
enum VmEvent {
    Message(Value),
    Failure(CodemodeError),
}

struct ExecutionState {
    channel: Option<Arc<dyn VmChannel>>,
    /// Replies produced before the launcher returned the channel.
    unsent: Vec<HostToWorkerMessage>,
    /// Result numbers `deliver()` used.
    delivered: HashSet<u64>,
    timer: Option<tokio::task::JoinHandle<()>>,
    abort_listener: Option<AbortListenerId>,
    output: Vec<CodemodeOutputItem>,
    calls: Vec<CodemodeCall>,
    pending: HashMap<u64, PendingCall>,
    /// Whether the execution has its outcome.
    finished: bool,
}

/// One script run in its own VM.
struct Execution {
    state: Mutex<ExecutionState>,
    executors: Executors,
    pending_namespaces: Vec<String>,
    control: Mutex<Option<Control>>,
    has_control: bool,
    signal: Option<AbortSignal>,
    result: watch::Sender<Option<CodemodeResult>>,
    runtime: tokio::runtime::Handle,
}

fn elapsed_ms(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1000.0
}

impl Execution {
    fn new(options: ExecutionOptions) -> Arc<Execution> {
        let ExecutionOptions {
            code,
            tools,
            globals,
            pending_namespaces,
            executors,
            timeout_ms,
            signal,
            memory_limit_bytes,
            store,
            deterministic,
            control,
            launch,
        } = options;
        let execution = Arc::new(Execution {
            state: Mutex::new(ExecutionState {
                channel: None,
                unsent: Vec::new(),
                delivered: HashSet::new(),
                timer: None,
                abort_listener: None,
                output: Vec::new(),
                calls: Vec::new(),
                pending: HashMap::new(),
                finished: false,
            }),
            executors,
            pending_namespaces: pending_namespaces.clone(),
            has_control: control.is_some(),
            control: Mutex::new(control),
            signal: signal.clone(),
            result: watch::channel(None).0,
            runtime: tokio::runtime::Handle::current(),
        });

        if timeout_ms.is_finite() {
            let weak = Arc::downgrade(&execution);
            let timer = execution.runtime.spawn(async move {
                tokio::time::sleep(Duration::from_secs_f64(timeout_ms.max(0.0) / 1000.0)).await;
                if let Some(execution) = weak.upgrade() {
                    execution.finish(
                        Some(CodemodeError {
                            kind: CodemodeErrorKind::Timeout,
                            name: None,
                            message: format!(
                                "Execution timed out after {} ms",
                                pi_durable_rs_js::number_to_string(timeout_ms)
                            ),
                            stack: None,
                        }),
                        None,
                        None,
                        None,
                    );
                }
            });
            execution.lock().timer = Some(timer);
        }

        if let Some(signal) = &signal {
            if signal.aborted() {
                execution.on_abort();
            } else {
                let weak = Arc::downgrade(&execution);
                // Runs at once when another thread aborted the signal since the check above.
                let listener = signal.add_abort_listener_or_run(move || {
                    if let Some(execution) = weak.upgrade() {
                        execution.on_abort();
                    }
                });
                execution.lock().abort_listener = listener;
            }
        }
        if execution.lock().finished {
            return execution;
        }

        let data = VmStartData {
            code,
            tools: tools
                .iter()
                .map(|tool| VmStartTool {
                    name: tool.name.clone(),
                    js_name: tool
                        .js_name
                        .clone()
                        .unwrap_or_else(|| to_codemode_identifier(&tool.name)),
                    description: tool.description.clone().unwrap_or_default(),
                })
                .collect(),
            globals: globals
                .iter()
                .map(|global| VmStartGlobal {
                    name: global.name.clone(),
                    spread: global.spread == Some(true),
                })
                .collect(),
            pending_namespaces,
            memory_limit_bytes,
            store,
            deterministic,
        };
        let (sender, mut receiver) = mpsc::unbounded_channel::<VmEvent>();
        let events = VmEvents {
            message: {
                let sender = sender.clone();
                Arc::new(move |message| {
                    let _ = sender.send(VmEvent::Message(message));
                })
            },
            failure: Arc::new(move |error| {
                let _ = sender.send(VmEvent::Failure(error));
            }),
        };
        {
            let execution = Arc::clone(&execution);
            execution.runtime.clone().spawn(async move {
                while let Some(event) = receiver.recv().await {
                    match event {
                        VmEvent::Message(message) => execution.receive(message),
                        VmEvent::Failure(error) => execution.finish(Some(error), None, None, None),
                    }
                }
            });
        }
        let launched = launch(data, events);
        {
            let execution = Arc::clone(&execution);
            execution.runtime.clone().spawn(async move {
                match launched.await {
                    Ok(channel) => {
                        let finished = {
                            let mut state = execution.lock();
                            if !state.finished {
                                for message in std::mem::take(&mut state.unsent) {
                                    channel.post(message);
                                }
                                state.channel = Some(Arc::clone(&channel));
                            }
                            state.finished
                        };
                        if finished {
                            let _ = channel.stop().await;
                        }
                    }
                    Err(message) => {
                        execution.finish(Some(sandbox_error(message)), None, None, None)
                    }
                }
            });
        }
        execution
    }

    fn lock(&self) -> MutexGuard<'_, ExecutionState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn control(&self) -> MutexGuard<'_, Option<Control>> {
        self.control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn finished(&self) -> bool {
        self.lock().finished
    }

    /// `CodemodeRun::deliver()`.
    fn deliver(
        &self,
        seq: u64,
        now: f64,
        id: u64,
        outcome: CodemodeOutcome,
    ) -> Result<(), CodemodeDeliverError> {
        let mut state = self.lock();
        if state.finished {
            return Ok(());
        }
        if !now.is_finite() {
            return Err(CodemodeDeliverError(format!(
                "The clock value of result {seq} is not a finite number"
            )));
        }
        if seq < 1 || state.delivered.contains(&seq) {
            return Err(CodemodeDeliverError(format!(
                "Result number {seq} is not a positive integer used once"
            )));
        }
        if !state.pending.contains_key(&id) {
            return Err(CodemodeDeliverError(format!(
                "Call {id} is not waiting for a result"
            )));
        }
        // Serialized before anything is recorded, so a value JSON cannot hold leaves the call waiting for another
        // answer. A `serde_json::Value` always serializes, unless it nests deeper than `MAX_VALUE_DEPTH`.
        let overflow = |StackOverflow| CodemodeDeliverError(STACK_OVERFLOW.to_owned());
        let (ok, payload, properties) = match &outcome {
            CodemodeOutcome::Ok { value, .. } => (
                true,
                value
                    .as_ref()
                    .map(stringify)
                    .transpose()
                    .map_err(overflow)?,
                None,
            ),
            CodemodeOutcome::Err {
                message,
                properties,
                ..
            } => (
                false,
                Some(message.clone()),
                properties
                    .as_ref()
                    .map(|properties| {
                        // The object itself is one level.
                        if properties
                            .values()
                            .any(|value| nests_deeper_than(value, MAX_VALUE_DEPTH - 1))
                        {
                            return Err(StackOverflow);
                        }
                        Ok(pi_durable_rs_js::stringify(&Value::Object(
                            properties.clone(),
                        )))
                    })
                    .transpose()
                    .map_err(overflow)?,
            ),
        };
        state.delivered.insert(seq);
        let pending = state.pending.remove(&id).expect("checked above");
        if let Some(record) = pending.record {
            let record = &mut state.calls[record];
            record.status = if ok {
                CodemodeCallStatus::Ok
            } else {
                CodemodeCallStatus::Error
            };
            record.duration_ms = elapsed_ms(pending.started_at);
        }
        Self::post(
            &mut state,
            HostToWorkerMessage::Result {
                id,
                ok,
                payload,
                seq: Some(seq),
                now: Some(now),
                properties,
            },
        );
        Ok(())
    }

    fn abort(self: &Arc<Self>, message: &str) -> impl Future<Output = CodemodeResult> + use<> {
        self.finish(
            Some(CodemodeError {
                kind: CodemodeErrorKind::Aborted,
                name: None,
                message: message.to_owned(),
                stack: None,
            }),
            None,
            None,
            None,
        );
        self.promise()
    }

    /// The execution's result, once it has one.
    fn promise(&self) -> impl Future<Output = CodemodeResult> + use<> {
        let mut result = self.result.subscribe();
        async move {
            match result.wait_for(Option::is_some).await {
                Ok(result) => result.clone().expect("waited for a result"),
                Err(_) => unreachable!("the execution keeps its result sender"),
            }
        }
    }

    fn on_abort(&self) {
        let reason = self.signal.as_ref().and_then(AbortSignal::reason);
        let message = match reason {
            Some(reason) if reason.is_error() => reason.to_string(),
            _ => "Execution aborted".to_owned(),
        };
        self.finish(
            Some(CodemodeError {
                kind: CodemodeErrorKind::Aborted,
                name: None,
                message,
                stack: None,
            }),
            None,
            None,
            None,
        );
    }

    fn post(state: &mut ExecutionState, message: HostToWorkerMessage) {
        match &state.channel {
            Some(channel) => channel.post(message),
            None => state.unsent.push(message),
        }
    }

    /// An error here would escape into the launcher's transport and leave the execution unsettled.
    fn receive(self: &Arc<Self>, message: Value) {
        let message = match self.handle_message(message) {
            Ok(()) => return,
            Err(ReceiveError::Bridge(BridgeError(message))) => format!(
                "Sandbox bridge broken: {message}. The script may have modified built-ins such as a prototype's \
                 toJSON."
            ),
            // What a worker reports when its engine runs out of stack: `${error.name}: ${error.message}`.
            Err(ReceiveError::Overflow(StackOverflow)) => format!("RangeError: {STACK_OVERFLOW}"),
            Err(ReceiveError::Host(message)) => format!("Sandbox host failed: {message}"),
        };
        self.finish(Some(sandbox_error(message)), None, None, None);
    }

    fn handle_message(self: &Arc<Self>, message: Value) -> Result<(), ReceiveError> {
        let mut state = self.lock();
        if state.finished {
            return Ok(());
        }
        if !is_worker_to_host_message(&message) {
            return Err(BridgeError("unknown message from the worker".to_owned()).into());
        }
        let message = pi_durable_rs_js::from_value::<WorkerToHostMessage>(message)
            .map_err(|error| ReceiveError::Host(error.to_string()))?;
        match message {
            WorkerToHostMessage::Output { item } => state.output.push(item),
            WorkerToHostMessage::Call {
                id,
                target,
                name,
                args,
            } => {
                if state.pending.contains_key(&id) {
                    return Err(BridgeError(format!("duplicate call id {id}")).into());
                }
                drop(state);
                // Before the call is recorded: the TypeScript worker crashes on such a value before it posts the call.
                if args.as_deref().is_some_and(json_exceeds_max_depth) {
                    return Err(StackOverflow.into());
                }
                if self.has_control {
                    self.forward_call(id, target, name, args)?;
                } else {
                    self.handle_call(id, target, name, args);
                }
            }
            WorkerToHostMessage::Started { fingerprint } => {
                drop(state);
                if let Some(on_started) = self
                    .control()
                    .as_mut()
                    .and_then(|control| control.on_started.as_mut())
                {
                    on_started(fingerprint);
                }
            }
            WorkerToHostMessage::Idle { seq, issued } => {
                drop(state);
                if let Some(on_idle) = self
                    .control()
                    .as_mut()
                    .and_then(|control| control.on_idle.as_mut())
                {
                    on_idle(seq, issued);
                }
            }
            WorkerToHostMessage::Done(done) => {
                drop(state);
                self.handle_done(done)?;
            }
            WorkerToHostMessage::Crash { message } => {
                drop(state);
                self.finish(Some(sandbox_error(message)), None, None, None);
            }
        }
        Ok(())
    }

    fn handle_done(self: &Arc<Self>, message: WorkerDone) -> Result<(), ReceiveError> {
        // Decode everything before finish(), which must not fail once it starts.
        match message {
            WorkerDone::Err { error, during, .. } => {
                self.finish(Some(parse_script_error(&error)?), None, None, during);
            }
            WorkerDone::Ok {
                value,
                writes,
                during,
                ..
            } => {
                let value = match value {
                    Some(value) => Some(parse_bridge_json(&value, "return value")?),
                    None => None,
                };
                let writes = parse_store_writes(&writes)?;
                self.finish(None, value, Some(writes), during);
            }
        }
        Ok(())
    }

    /// A host-controlled run: record the call and hand it to the caller, which answers with `deliver()`.
    fn forward_call(
        &self,
        id: u64,
        target: CodemodeHostCallTarget,
        name: String,
        args: Option<String>,
    ) -> Result<(), ReceiveError> {
        let args = match args {
            Some(args) => Some(parse_bridge_json(&args, "call arguments")?),
            None => None,
        };
        {
            let mut state = self.lock();
            let record = (target == CodemodeHostCallTarget::Tool).then(|| {
                state.calls.push(CodemodeCall {
                    name: name.clone(),
                    status: CodemodeCallStatus::Cancelled,
                    duration_ms: 0.0,
                });
                state.calls.len() - 1
            });
            state.pending.insert(
                id,
                PendingCall {
                    record,
                    started_at: Instant::now(),
                    controller: AbortController::new(),
                },
            );
        }
        if let Some(control) = self.control().as_mut() {
            (control.on_call)(CodemodeHostCall {
                id,
                target,
                name,
                args,
            });
        }
        Ok(())
    }

    fn handle_call(
        self: &Arc<Self>,
        id: u64,
        target: CodemodeHostCallTarget,
        name: String,
        args: Option<String>,
    ) {
        let is_tool = target == CodemodeHostCallTarget::Tool;
        let started_at = Instant::now();
        let controller = AbortController::new();
        let signal = controller.signal().clone();
        {
            let mut state = self.lock();
            let record = is_tool.then(|| {
                state.calls.push(CodemodeCall {
                    name: name.clone(),
                    status: CodemodeCallStatus::Cancelled,
                    duration_ms: 0.0,
                });
                state.calls.len() - 1
            });
            state.pending.insert(
                id,
                PendingCall {
                    record,
                    started_at,
                    controller,
                },
            );
        }
        let tool = if is_tool {
            self.executors.tools.get(&name)
        } else {
            self.executors.globals.get(&name)
        }
        .cloned();
        // A tool the script started without, under a pending namespace: the host waits for it.
        let late = (is_tool && pending_namespace_of(&name, &self.pending_namespaces).is_some())
            .then(|| self.executors.pending.clone())
            .flatten();
        let execution = Arc::clone(self);
        self.runtime.spawn(async move {
            let outcome: Result<Option<Value>, String> = async {
                let args = match &args {
                    Some(args) => Some(parse_json(args).map_err(|error| match error {
                        ParseError::Overflow(StackOverflow) => STACK_OVERFLOW.to_owned(),
                        ParseError::Invalid(error) => error.to_string(),
                    })?),
                    None => None,
                };
                let context = CodemodeToolContext { signal };
                let result = if let Some(tool) = tool {
                    (tool.execute)(args, context).await
                } else if let Some(late) = late {
                    late(name.clone(), args, context).await
                } else {
                    return Err(format!(
                        "Unknown {} \"{name}\"",
                        if is_tool { "tool" } else { "global" }
                    ));
                };
                result.map_err(|error| error.message)
            }
            .await;
            // `JSON.stringify` of the result throws inside the call's `try` in TypeScript: the call fails.
            let outcome = outcome.and_then(|value| {
                value
                    .map(|value| {
                        stringify(&value).map_err(|StackOverflow| STACK_OVERFLOW.to_owned())
                    })
                    .transpose()
            });
            let (reply, status) = match outcome {
                Ok(payload) => (
                    HostToWorkerMessage::Result {
                        id,
                        ok: true,
                        payload,
                        seq: None,
                        now: None,
                        properties: None,
                    },
                    CodemodeCallStatus::Ok,
                ),
                Err(message) => (
                    HostToWorkerMessage::Result {
                        id,
                        ok: false,
                        payload: Some(message),
                        seq: None,
                        now: None,
                        properties: None,
                    },
                    CodemodeCallStatus::Error,
                ),
            };
            let mut state = execution.lock();
            // Already cancelled by finish(): the record keeps "cancelled" and the VM is gone or going.
            let Some(pending) = state.pending.remove(&id) else {
                return;
            };
            if let Some(record) = pending.record {
                let record = &mut state.calls[record];
                record.status = status;
                record.duration_ms = elapsed_ms(pending.started_at);
            }
            Self::post(&mut state, reply);
        });
    }

    fn finish(
        &self,
        error: Option<CodemodeError>,
        value: Option<Value>,
        writes: Option<CodemodeStoreWrites>,
        during: Option<CodemodeDuring>,
    ) {
        let mut state = self.lock();
        if state.finished {
            return;
        }
        state.finished = true;
        let timer = state.timer.take();
        let listener = state.abort_listener.take();

        let now = Instant::now();
        let pending: Vec<PendingCall> = state.pending.drain().map(|(_, pending)| pending).collect();
        for pending in &pending {
            if let Some(record) = pending.record {
                state.calls[record].duration_ms = now
                    .saturating_duration_since(pending.started_at)
                    .as_secs_f64()
                    * 1000.0;
            }
        }
        state.unsent.clear();

        let ended = during.map(|during| CodemodeDuring {
            seq: during.seq,
            issued: during.issued,
        });
        let output = state.output.clone();
        let calls = state.calls.clone();
        let result = match error {
            Some(error) => CodemodeResult::Err(CodemodeResultErr {
                ok: False,
                error,
                output,
                calls,
                during: ended,
            }),
            None => CodemodeResult::Ok(CodemodeResultOk {
                ok: True,
                value,
                output,
                calls,
                store_writes: writes.unwrap_or_default(),
                during: ended,
            }),
        };
        let channel = state.channel.clone();
        drop(state);

        if let Some(timer) = timer {
            timer.abort();
        }
        if let (Some(signal), Some(listener)) = (&self.signal, listener) {
            signal.remove_abort_listener(listener);
        }
        for pending in pending {
            pending.controller.abort(None);
        }

        let Some(channel) = channel else {
            self.result.send_replace(Some(result));
            return;
        };
        let sender = self.result.clone();
        self.runtime.spawn(async move {
            let _ = channel.stop().await;
            sender.send_replace(Some(result));
        });
    }
}

fn sandbox_error(message: String) -> CodemodeError {
    CodemodeError {
        kind: CodemodeErrorKind::Sandbox,
        name: None,
        message,
        stack: None,
    }
}

/// The run `start()` returns.
struct Run {
    execution: Arc<Execution>,
}

#[async_trait::async_trait]
impl CodemodeRun for Run {
    async fn result(&self) -> CodemodeResult {
        self.execution.promise().await
    }

    fn finished(&self) -> bool {
        self.execution.finished()
    }

    fn deliver(
        &self,
        seq: u64,
        now: f64,
        id: u64,
        outcome: CodemodeOutcome,
    ) -> Result<(), CodemodeDeliverError> {
        self.execution.deliver(seq, now, id, outcome)
    }
}

/// Tool table, defaults, and in-flight executions; the behavior every sandbox shares. Subclasses only choose where
/// the VM runs by passing a `VmLauncher`.
///
/// The script sees `tools.<name>(args)` for every registered tool, `ALL_TOOLS`, the output helpers `text`, `image`,
/// `exit`, and `console.*`, `store`/`load`, and the configured globals; nothing else (no timers, `fetch`, `process`,
/// `require`, modules). Each `execute()` gets its own VM; the sandbox only holds the tool table and defaults.
/// `close()` aborts in-flight executions.
pub struct CodemodeSandboxBase {
    /// In registration order.
    tools_by_name: Mutex<Vec<CodemodeTool>>,
    globals_by_name: Vec<CodemodeTool>,
    timeout_ms: f64,
    memory_limit_bytes: Option<u64>,
    launch: VmLauncher,
    running: Arc<Mutex<Vec<Arc<Execution>>>>,
    closed: std::sync::atomic::AtomicBool,
}

impl CodemodeSandboxBase {
    pub fn new(
        options: CodemodeSandboxBaseOptions,
        launch: VmLauncher,
    ) -> Result<Self, CodemodeSandboxError> {
        let mut sandbox = CodemodeSandboxBase {
            tools_by_name: Mutex::new(Vec::new()),
            globals_by_name: Vec::new(),
            timeout_ms: options.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS),
            memory_limit_bytes: options.memory_limit_bytes,
            launch,
            running: Arc::new(Mutex::new(Vec::new())),
            closed: std::sync::atomic::AtomicBool::new(false),
        };
        for tool in options.tools.unwrap_or_default() {
            sandbox.register_tool(tool)?;
        }
        let globals = options.globals.unwrap_or_default();
        check_globals(globals.iter().map(|global| global.name.as_str()))?;
        sandbox.globals_by_name = globals;
        Ok(sandbox)
    }

    fn tools_lock(&self) -> MutexGuard<'_, Vec<CodemodeTool>> {
        self.tools_by_name
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn running_lock(running: &Mutex<Vec<Arc<Execution>>>) -> MutexGuard<'_, Vec<Arc<Execution>>> {
        running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Fails if a tool with the same name is already registered.
    pub fn register_tool(&self, tool: CodemodeTool) -> Result<(), CodemodeSandboxError> {
        let mut tools = self.tools_lock();
        if tools.iter().any(|existing| existing.name == tool.name) {
            return Err(CodemodeSandboxError::new(format!(
                "Tool \"{}\" is already registered",
                tool.name
            )));
        }
        tools.push(tool);
        Ok(())
    }

    pub fn unregister_tool(&self, name: &str) -> bool {
        let mut tools = self.tools_lock();
        let before = tools.len();
        tools.retain(|tool| tool.name != name);
        tools.len() != before
    }

    pub fn tools(&self) -> Vec<CodemodeTool> {
        self.tools_lock().clone()
    }

    pub fn globals(&self) -> Vec<CodemodeTool> {
        self.globals_by_name.clone()
    }

    /// `code` is an async function body: `return` and top-level `await` work. Never fails for script failures;
    /// those come back as `CodemodeResult::Err`. The script can use `store(key, value)` and `load(key)` on
    /// `options.store`.
    pub async fn execute(
        &self,
        code: &str,
        options: CodemodeExecuteOptions,
    ) -> Result<CodemodeResult, CodemodeSandboxError> {
        if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(CodemodeSandboxError::new("Sandbox is closed"));
        }
        let tools = self.tools();
        let execution = Execution::new(ExecutionOptions {
            code: code.to_owned(),
            tools: tools
                .iter()
                .map(|tool| CodemodeDeclaredTool {
                    name: tool.name.clone(),
                    js_name: None,
                    description: tool.description.clone(),
                })
                .collect(),
            globals: self
                .globals_by_name
                .iter()
                .map(|global| CodemodeDeclaredGlobal {
                    name: global.name.clone(),
                    spread: global.spread,
                })
                .collect(),
            pending_namespaces: options.pending_namespaces.unwrap_or_default(),
            executors: Executors {
                tools: tools
                    .into_iter()
                    .map(|tool| (tool.name.clone(), tool))
                    .collect(),
                globals: self
                    .globals_by_name
                    .iter()
                    .map(|global| (global.name.clone(), global.clone()))
                    .collect(),
                pending: options.execute_pending,
            },
            timeout_ms: options.timeout_ms.unwrap_or(self.timeout_ms),
            signal: options.signal,
            memory_limit_bytes: self.memory_limit_bytes,
            store: serialize_store(options.store.as_ref())?,
            deterministic: None,
            control: None,
            launch: Arc::clone(&self.launch),
        });
        Self::running_lock(&self.running).push(Arc::clone(&execution));
        let _running = RunningExecution {
            running: Arc::clone(&self.running),
            execution: Arc::clone(&execution),
        };
        Ok(execution.promise().await)
    }

    /// Run `code` deterministically, with the caller answering its calls: the same script, start time, seed, tools,
    /// globals, and store, answered with the same results in the same `seq` order, makes the same calls with the same
    /// arguments and produces the same output, on any VM with the same fingerprint. A host can therefore replay it
    /// after a restart. The VM runs in UTC, its clock reads `startedAt` and then the `now` of the result being
    /// processed, its randomness comes from `seed`, and `WeakRef` and `FinalizationRegistry` do not exist.
    ///
    /// The sandbox's own tools and globals are not used: the run declares its own, and every call goes to
    /// `options.on_call`. Never fails for script failures; abort through `options.signal` to end the run with an
    /// error the script cannot catch.
    pub fn start(
        &self,
        code: &str,
        options: CodemodeRunOptions,
    ) -> Result<Arc<dyn CodemodeRun>, CodemodeSandboxError> {
        if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(CodemodeSandboxError::new("Sandbox is closed"));
        }
        if !options.started_at.is_finite() || options.started_at < 0.0 {
            return Err(CodemodeSandboxError::new(
                "startedAt must be a non-negative number of milliseconds since the epoch",
            ));
        }
        // `seed` is a `u32`, so "seed must be a 32-bit unsigned integer" cannot happen.
        let tools = options.tools.unwrap_or_default();
        let names: HashSet<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
        if names.len() != tools.len() {
            return Err(CodemodeSandboxError::new("Tool names must be unique"));
        }
        let script_names: HashSet<String> = tools
            .iter()
            .map(|tool| {
                tool.js_name
                    .clone()
                    .unwrap_or_else(|| to_codemode_identifier(&tool.name))
            })
            .collect();
        if script_names.len() != tools.len() {
            return Err(CodemodeSandboxError::new(
                "Tool script names must be unique",
            ));
        }
        let globals = options.globals.unwrap_or_default();
        check_globals(globals.iter().map(|global| global.name.as_str()))?;
        let execution = Execution::new(ExecutionOptions {
            code: code.to_owned(),
            tools,
            globals,
            pending_namespaces: options.pending_namespaces.unwrap_or_default(),
            executors: Executors::default(),
            timeout_ms: options.timeout_ms.unwrap_or(f64::INFINITY),
            signal: options.signal,
            memory_limit_bytes: self.memory_limit_bytes,
            store: serialize_store(options.store.as_ref())?,
            deterministic: Some(VmDeterministic {
                started_at: options.started_at,
                seed: options.seed,
            }),
            control: Some(Control {
                on_started: options.on_started,
                on_call: options.on_call,
                on_idle: options.on_idle,
            }),
            launch: Arc::clone(&self.launch),
        });
        Self::running_lock(&self.running).push(Arc::clone(&execution));
        {
            let running = Arc::clone(&self.running);
            let done = execution.promise();
            let execution = Arc::clone(&execution);
            execution.runtime.clone().spawn(async move {
                done.await;
                Self::running_lock(&running).retain(|running| !Arc::ptr_eq(running, &execution));
            });
        }
        Ok(Arc::new(Run { execution }))
    }

    /// Aborts in-flight executions (they resolve with `kind: "aborted"`) and rejects new ones.
    pub async fn close(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        let running = Self::running_lock(&self.running).clone();
        futures::future::join_all(
            running
                .iter()
                .map(|execution| execution.abort("Sandbox closed")),
        )
        .await;
    }
}

/// An execution `CodemodeSandbox::execute()` waits on. A caller that drops the future before the result (`select!`, a
/// timeout) ends the execution as aborted, which stops its VM and removes its abort listener from the caller's signal.
/// Without this the VM would run on until its timeout with nobody to read its result.
struct RunningExecution {
    running: Arc<Mutex<Vec<Arc<Execution>>>>,
    execution: Arc<Execution>,
}

impl Drop for RunningExecution {
    fn drop(&mut self) {
        if !self.execution.finished() {
            drop(self.execution.abort("Execution aborted"));
        }
        CodemodeSandboxBase::running_lock(&self.running)
            .retain(|running| !Arc::ptr_eq(running, &self.execution));
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::runtime::host::CodemodeSandbox;
    use crate::types::CodemodeExecuteOptions;

    /// Results recorded from the TypeScript `CodemodeSandbox.execute()` on Node.
    #[tokio::test]
    async fn execute_reports_what_typescript_reports() {
        let sandbox = CodemodeSandbox::new(Default::default()).unwrap();
        let cases = [
            (
                "return (",
                None,
                json!({"ok":false,"error":{"kind":"script","name":"SyntaxError","message":"unexpected token in expression: '}'","stack":"SyntaxError: unexpected token in expression: '}'\n    at codemode.js:2:1"},"output":[],"calls":[]}),
            ),
            (
                "await null; throw new TypeError('bad')",
                None,
                json!({"ok":false,"error":{"kind":"script","name":"TypeError","message":"bad","stack":"TypeError: bad\n    at <anonymous> (codemode.js:1:37)"},"output":[],"calls":[]}),
            ),
            (
                "while (true) await null",
                Some(200.0),
                json!({"ok":false,"error":{"kind":"timeout","message":"Execution timed out after 200 ms"},"output":[],"calls":[]}),
            ),
            (
                "await new Promise(() => {})",
                None,
                json!({"ok":false,"error":{"kind":"script","name":"Error","message":"The script is waiting on a promise that can never settle: no tool call is pending, and timers do not exist here."},"output":[],"calls":[]}),
            ),
            (
                "text('a'); console.log({b: 1}, 2); store('k', [1]); return {x: 1}",
                None,
                json!({"ok":true,"value":{"x":1},"output":[{"type":"text","text":"a"},{"type":"text","text":"{\"b\":1} 2","console":true}],"calls":[],"storeWrites":{"set":{"k":[1]},"delete":[]}}),
            ),
        ];
        for (code, timeout_ms, expected) in cases {
            let result = sandbox
                .execute(
                    code,
                    CodemodeExecuteOptions {
                        timeout_ms,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(serde_json::to_value(&result).unwrap(), expected, "{code}");
        }
    }

    #[tokio::test]
    async fn execute_runs_tool_calls() {
        use std::sync::Arc;

        use crate::types::{
            CodemodeCallStatus, CodemodeSandboxOptions, CodemodeTool, CodemodeToolError,
        };

        let echo = CodemodeTool::new(
            "echo",
            Arc::new(|args, _| Box::pin(async move { Ok(args) })),
        );
        let fail = CodemodeTool::new(
            "fail",
            Arc::new(|_, _| Box::pin(async { Err(CodemodeToolError::new("no")) })),
        );
        let sandbox = CodemodeSandbox::new(CodemodeSandboxOptions {
            base: crate::types::CodemodeSandboxBaseOptions {
                tools: Some(vec![echo, fail]),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        let result = sandbox
            .execute(
                "let caught; try { await tools.fail(); } catch (e) { caught = e.message; } return [await tools.echo({ a: 1 }), caught]",
                Default::default(),
            )
            .await
            .unwrap();
        let crate::types::CodemodeResult::Ok(result) = result else {
            panic!("{result:?}");
        };
        assert_eq!(result.value, Some(json!([{ "a": 1 }, "no"])));
        let calls: Vec<_> = result
            .calls
            .iter()
            .map(|call| (call.name.as_str(), call.status))
            .collect();
        assert_eq!(
            calls,
            [
                ("fail", CodemodeCallStatus::Error),
                ("echo", CodemodeCallStatus::Ok)
            ]
        );
    }

    /// A worker whose main returns without settling the script exits with code 0, and one that panics reports the
    /// panic first, as Node reports an uncaught exception (`error`) before the exit with code 1.
    #[tokio::test]
    async fn reports_how_a_worker_exits() {
        use std::sync::Arc;

        use crate::types::{
            CodemodeError, CodemodeErrorKind, CodemodeResult, CodemodeSandboxOptions,
        };

        let worker = |panics: bool| {
            let sandbox = CodemodeSandbox::new(CodemodeSandboxOptions {
                worker_url: Some(Arc::new(move || {
                    let main: crate::types::CodemodeWorkerMain = Box::new(move |_, _, _| {
                        if panics {
                            panic!("worker failed");
                        }
                    });
                    Ok(main)
                })),
                ..Default::default()
            })
            .unwrap();
            async move {
                match sandbox
                    .execute("return 1", Default::default())
                    .await
                    .unwrap()
                {
                    CodemodeResult::Err(result) => result.error,
                    CodemodeResult::Ok(result) => panic!("{result:?}"),
                }
            }
        };
        assert_eq!(
            worker(false).await,
            CodemodeError {
                kind: CodemodeErrorKind::Sandbox,
                name: None,
                message: "Worker exited with code 0 before the script settled".to_owned(),
                stack: None,
            }
        );
        assert_eq!(
            worker(true).await,
            CodemodeError {
                kind: CodemodeErrorKind::Sandbox,
                name: Some("Error".to_owned()),
                message: "worker failed".to_owned(),
                stack: None,
            }
        );
    }

    #[tokio::test]
    async fn a_dropped_execute_ends_its_execution_and_removes_its_abort_listener() {
        let sandbox = CodemodeSandbox::new(Default::default()).unwrap();
        let (started, mut on_started) = tokio::sync::mpsc::unbounded_channel::<()>();
        sandbox
            .register_tool(crate::types::CodemodeTool::new(
                "hang",
                std::sync::Arc::new(move |_args, _context| {
                    let _ = started.send(());
                    Box::pin(std::future::pending())
                }),
            ))
            .unwrap();
        let controller = pi_durable_rs_js::AbortController::new();
        let execute = sandbox.execute(
            "return await tools.hang({})",
            CodemodeExecuteOptions {
                signal: Some(controller.signal().clone()),
                ..Default::default()
            },
        );
        tokio::select! {
            _ = execute => panic!("the script waits on hang"),
            _ = on_started.recv() => {}
        }
        assert_eq!(controller.signal().listener_count(), 0);
        assert!(super::CodemodeSandboxBase::running_lock(&sandbox.running).is_empty());
    }
}
