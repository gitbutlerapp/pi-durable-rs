//! The harness check: Rust runs the whole scenario as oracle/run-scenario.mjs does (fixtures/scenarios/README.md),
//! with the same clock, timers and random generator, and its dump and events equal `dump.json` and `events.jsonl`.
//!
//! The runner here follows `main()` of oracle/run-scenario.mjs step by step:
//! - The clock and randomness. `pi_js::globals` takes the place of `Date.now()`, `performance.now()`,
//!   `Math.random()` and `crypto.getRandomValues()` for the run: one virtual clock that starts at `clock.start` and
//!   moves only when a timer fires, and mulberry32 seeded with `seed`. The UUIDv7 generator starts fresh, as in a new
//!   process.
//! - Timers. The Harness gets a fake `setTimer`; the earliest timer fires, and the clock jumps to its deadline, only
//!   when the run waits for something and nothing else can happen.
//! - "Nothing else can happen". TypeScript counts 20 turns of the event loop, where SQLite is synchronous. Here SQLite
//!   answers from a thread of its own, so the runner counts in-flight Storage calls: the run is idle once no Storage
//!   call is in flight and the Harness's runtime has had `IDLE_YIELDS` turns in a row without one starting. The
//!   Harness's work runs on its Session's core thread (`pi_durable::session::core_thread`), not on the runner's
//!   runtime, so the runner counts the turns on that core: each Storage call names the core it was made on, and the
//!   counting loop runs there as one task of the core (`Runner::on_core`). Before a Storage call named one, the turns
//!   are the runner's own.
//! - Two modes (`Mode`). `harness` runs the runner on a current-thread runtime, `harness-mt` on a multi-threaded one
//!   with 4 workers: the runner's steps run as a task that moves between the workers, and timers fire, gates open and
//!   faux responses queue from tasks of their own, so the core gets its calls from several threads. Both must match
//!   TypeScript's run, as upstream's ordering does not depend on the thread its caller runs on.
//! - The storage records commits and crashes as `recordingStorage` does: once `crash.afterCommit` batches are stored,
//!   that `commit()` and every later Storage call of the incarnation fail with "scenario crash".
//! - A scenario with `database` starts from a copy of that file, as the runner does, and one with `crash.stop` ends at
//!   the crash (`run_spec` returns the clock, the step and the opened gates then, as the runner's `stopped.json`).
//! - Gates (`Gates`) as the runner's: a tool's `gate` action and a faux response's `gate` wait until a `release` step
//!   opens the gate, once the run is idle.
//! - The step a crash happened in (`stopped.json`'s `step`) is the one TypeScript's runner is at then. The work a
//!   `release` or `resume` step lets go on runs on the core while the runner goes on, so the runner records the step
//!   it reaches next before it opens the gate or resumes (`current_step`), not after: TypeScript's runner reaches it
//!   in the microtasks after, before that work stores anything.
//!
//! - The faux provider records each request and the events streamed for it as `fauxSetup` does (`RequestRecorder`),
//!   and the storage each stored batch with its `commit()` call as `recordingStorage` does.
//! - MCP servers as the runner's `connectMcpServer`: each answers on pi-mcp's in-memory transport and records the
//!   messages it receives (`mcp.jsonl`), and its tools join the registry as the app's McpServers offers them
//!   (`mcp_server_extension`), before the Harness opens. Every incarnation connects anew, as a new process would
//!   (`create_incarnation_registry`), and the crash closes the crashed incarnation's clients.
//!
//! The events, requests, commits and MCP messages are compared line by line as `JSON.stringify` text, every field, in order and in
//! number; only a request's options are compared with their keys sorted (`requests_difference`). The dump is compared
//! as the storage check compares it (`stage_storage::first_difference`).

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::Poll;

use async_trait::async_trait;
use chord::context::{BACKGROUND_CONTEXT, Context, await_with_context};
use chord::json::JsonValue;
use chord::watch::{WatchCall, WatchEnd};
use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::auth::types::{ApiKeyAuth, AuthResult, ProviderAuth};
use pi_ai::models::{
    CreateProviderOptions, MutableModels, ProviderApi, create_models, create_provider,
};
use pi_ai::providers::faux::{
    FauxCore, FauxResponseStep, RegisterFauxProviderOptions, create_faux_core,
};
use pi_ai::types::{
    AnyModel, ProviderStreamOptions, ProviderStreams, SimpleStreamOptions, StreamFunction,
    StreamOptions, TextOrImageContent,
};
use pi_ai::utils::event_stream::AssistantMessageEventStream;
use pi_codemode::CodemodeSandboxError;
use pi_codemode::types::{
    CodemodeDeliverError, CodemodeOutcome, CodemodeResult, CodemodeRun, CodemodeRunOptions,
};
use pi_durable::codemode::codemode::CodemodeSandboxStart;
use pi_durable::codemode::{CodemodeToolOptions, create_codemode_extension};
use pi_durable::documents::AnyDocToken;
use pi_durable::harness::define::{SectionOptions, define_extension, define_tool, section};
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AgentChange, Conversation, ConversationCreateOptions, ConversationStreamOptions,
    ExecuteToolOptions, Extension, Harness, HarnessCompactionSettings, HarnessModels,
    HarnessOptions, HarnessSettings, HarnessSettingsSource, ModelRef, OutputChunk,
    PartialRetryPolicy, QueueMode, RootOptions, Submission, SubmissionDraft, ToolDiagnostic,
    ToolExecutionApi, ToolExecutionMode, ToolExecutionResult, ToolNamespace, ToolPark,
    ToolRegistration, ToolReplay, ToolReturn,
};
use pi_durable::session::core_thread::CoreHandle;
use pi_durable::session::core_thread::Returned;
use pi_durable::signals::{SignalDefinition, SignalToken, define_signal};
use pi_durable::tool_search::create_tool_search_extension;
use pi_durable::types::{
    CommitChange, CommitObserver, CommitPublication, CommitResult, ConversationId,
    ConversationOwnership, ConversationQuery, ConversationRecord, Cursor, DocArgs, DocumentAddress,
    DocumentCommitChange, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, EntryId,
    EntryQuery, EntryRecord, HeadMarker, JsonObject, Observer, Page, Report, Seq, Storage,
    StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord,
    TaskId, TaskQuery, TaskRecord, TimerCallback,
};
use pi_js::globals::{Globals, Mulberry32};
use pi_js::{AbortReason, AbortSignal};
use pi_mcp::client::McpRequestOptions;
use pi_mcp::testing::create_in_memory_transport_pair;
use pi_mcp::{
    JsonRpcMessage, LATEST_PROTOCOL_VERSION, McpClient, McpClientOptions, McpTransport,
    McpTransportSendOptions, Tool as McpTool, create_mcp_tool_name, mcp_namespace,
    mcp_server_summary, normalize_mcp_input_schema, parse_json_rpc_message, to_llm_content,
};
use serde_json::{Value, json};

use crate::stage_provider::{self, Now, Problem};
use crate::{Outcome, Scenario, normalize_dump, stage_storage};

const DEFAULT_CLOCK_START: f64 = 1_767_225_600_000.0;
/// Turns of the runtime in a row without Storage work before the run counts as idle.
const IDLE_YIELDS: usize = 200;
/// How many times the runner waits 10 ms of real time for work outside the runtime before it gives up.
const STALL_POLLS: usize = 1000;

/// The runtime the runner, and with it the Harness's caller, runs on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    /// A current-thread runtime: every call the core gets comes from the one thread of the runner.
    CurrentThread,
    /// A multi-threaded runtime with 4 workers: the runner's calls come from whichever worker runs it at the time, and
    /// timers, gates and faux responses from other tasks.
    MultiThread,
}

/// The `harness` check: the scenario run on a current-thread runtime.
pub fn check(scenario: &Scenario) -> Outcome {
    check_in(scenario, Mode::CurrentThread)
}

/// The `harness-mt` check: the scenario run on a multi-threaded runtime.
pub fn check_multi_thread(scenario: &Scenario) -> Outcome {
    check_in(scenario, Mode::MultiThread)
}

fn check_in(scenario: &Scenario, mode: Mode) -> Outcome {
    let directory = match tempfile::tempdir() {
        Ok(directory) => directory,
        Err(error) => return Outcome::Failed(format!("tempdir: {error}")),
    };
    let path = directory.path().join("durable.sqlite");
    // `database`: start from a copy of that file, as the runner does.
    if let Some(database) = scenario.spec["database"].as_str()
        && let Err(error) = copy_database(&scenario.dir.join("../..").join(database), &path)
    {
        return Outcome::Failed(format!("database {database}: {error}"));
    }
    let recorded = match run_spec_in(&scenario.spec, &path, mode) {
        Ok(recorded) => recorded,
        Err(Problem::NotYet(what)) => return Outcome::NotYet(what),
        Err(Problem::Failed(what)) => return Outcome::Differs(what),
    };
    if let Ok(out) = std::env::var("PI_SCENARIOS_OUT") {
        let name = match mode {
            Mode::CurrentThread => scenario.name.clone(),
            Mode::MultiThread => format!("{}-mt", scenario.name),
        };
        write_run(&Path::new(&out).join(name), &recorded, &path);
    }
    if let Some(difference) = events_difference(&scenario.events, &recorded.events) {
        return Outcome::Differs(difference);
    }
    if let Some(difference) = requests_difference(&scenario.requests, &recorded.requests) {
        return Outcome::Differs(difference);
    }
    if let Some(difference) = lines_difference("commit", &scenario.commits, &recorded.commits) {
        return Outcome::Differs(difference);
    }
    if let Some(difference) = lines_difference("mcp message", &scenario.mcp, &recorded.mcp) {
        return Outcome::Differs(difference);
    }
    let dump = match stage_storage::dump_database(&path) {
        Ok(dump) => dump,
        Err(problem) => return Outcome::Differs(format!("dump: {problem}")),
    };
    match stage_storage::first_difference(&scenario.dump, &normalize_dump(&dump)) {
        None => Outcome::Ok,
        Some(difference) => Outcome::Differs(format!("dump: {difference}")),
    }
}

/// Runs `spec` as the runner does on the SQLite file at `path`, fresh or a copy of another run's (the caller copies
/// `database`), with the scenario's clock and random generator as the process's globals for the run.
/// Only the differential tests (tests/diff/crash.rs) call it, so the scenarios target has no use for it.
#[allow(dead_code)]
pub(crate) fn run_spec(spec: &Value, path: &Path) -> Result<Recorded, Problem> {
    run_spec_in(spec, path, Mode::CurrentThread)
}

/// `run_spec` with the runner on the runtime `mode` names.
pub(crate) fn run_spec_in(spec: &Value, path: &Path, mode: Mode) -> Result<Recorded, Problem> {
    let start = spec["clock"]["start"]
        .as_f64()
        .unwrap_or(DEFAULT_CLOCK_START);
    let seed = spec["seed"].as_u64().unwrap_or(1) as u32;
    let time = Arc::new(FakeTime::new(start, seed));
    // Restores the globals on every way out of this function, a panic included, so later checks run on the real clock
    // and generator.
    let _globals = GlobalsGuard::install(time.clone());
    let runtime = match mode {
        Mode::CurrentThread => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build(),
        Mode::MultiThread => tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build(),
    }
    .map_err(|error| failed(format!("tokio runtime: {error}")))?;
    let run = run(spec.clone(), path.to_owned(), time, mode);
    let result = match mode {
        Mode::CurrentThread => runtime.block_on(run),
        // The runner runs as a task of the workers, not on the thread that blocks on it.
        Mode::MultiThread => runtime.block_on(async {
            tokio::spawn(run)
                .await
                .unwrap_or_else(|error| Err(failed(format!("the runner panicked: {error}"))))
        }),
    };
    drop(runtime);
    result
}

/// `copyDatabase` of the runner: the file and its write-ahead log, if it has one.
pub fn copy_database(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::copy(from, to)?;
    let wal = |path: &Path| {
        let mut name = path.as_os_str().to_owned();
        name.push("-wal");
        std::path::PathBuf::from(name)
    };
    if wal(from).exists() {
        std::fs::copy(wal(from), wal(to))?;
    }
    Ok(())
}

/// The replaced JavaScript globals for one run: a fresh UUIDv7 generator on the scenario's clock, and on drop the
/// globals from before with a fresh generator again.
struct GlobalsGuard {
    previous: Option<Arc<dyn Globals>>,
}

impl GlobalsGuard {
    fn install(time: Arc<FakeTime>) -> Self {
        let previous = pi_js::globals::set_globals(Some(time));
        pi_ai::utils::uuid::reset_uuidv7();
        Self { previous }
    }
}

impl Drop for GlobalsGuard {
    fn drop(&mut self) {
        pi_js::globals::set_globals(self.previous.take());
        pi_ai::utils::uuid::reset_uuidv7();
    }
}

/// What Rust's run recorded, in the form of the runner's files.
pub struct Recorded {
    pub requests: Vec<Value>,
    pub commits: Vec<Value>,
    pub events: Vec<Value>,
    /// `mcp.jsonl` of a scenario with `mcp` servers.
    pub mcp: Vec<Value>,
    /// `stopped.json` of the runner after `crash.stop`: the clock, the index of the step that ran when the crash
    /// happened and the gates opened by then. Only tests/diff/crash.rs reads them.
    #[allow(dead_code)]
    pub stopped: Value,
}

/// With `PI_SCENARIOS_OUT` set, Rust's run goes to `<dir>/<scenario>/` as `requests.jsonl`, `commits.jsonl`,
/// `events.jsonl` and `dump.json`, in the recorded files' form, to compare with `expected/<scenario>/`.
fn write_run(dir: &Path, recorded: &Recorded, path: &Path) {
    let _ = std::fs::create_dir_all(dir);
    let lines = |values: &[Value]| -> String {
        values
            .iter()
            .map(|value| format!("{}\n", pi_js::stringify(value)))
            .collect()
    };
    let _ = std::fs::write(dir.join("requests.jsonl"), lines(&recorded.requests));
    let _ = std::fs::write(dir.join("commits.jsonl"), lines(&recorded.commits));
    let _ = std::fs::write(dir.join("events.jsonl"), lines(&recorded.events));
    if !recorded.mcp.is_empty() {
        let _ = std::fs::write(dir.join("mcp.jsonl"), lines(&recorded.mcp));
    }
    if let Ok(dump) = stage_storage::dump_database(path) {
        let text = format!("{}\n", pi_js::stringify_pretty(&normalize_dump(&dump), 1));
        let _ = std::fs::write(dir.join("dump.json"), text);
    }
}

/// The index of the step TypeScript's runner is at (`currentStep`) while work runs that it did not wait for, once it
/// reached step `index` of `steps`. Every step but `respond` and `resume` waits for a turn of the event loop or a
/// `settle()`, and a commit needs more than the microtasks between two steps, so that work stores nothing before the
/// runner reached the next step that waits, or the last step once none follows.
fn current_step(steps: &[Value], index: usize) -> usize {
    let waits = |step: &Value| step.get("respond").is_none() && step.get("resume").is_none();
    (index..steps.len())
        .find(|&next| waits(&steps[next]))
        .unwrap_or(steps.len() - 1)
}

fn failed(what: impl Into<String>) -> Problem {
    Problem::Failed(what.into())
}

/// The first event that differs, with the first JSON path where it does.
pub fn events_difference(expected: &[Value], actual: &[Value]) -> Option<String> {
    lines_difference("event", expected, actual)
}

/// The first request that differs, as `lines_difference` finds it. The options are compared with their keys sorted:
/// TypeScript's options object has the key order of the spreads that built it, and Rust's options are structs with
/// none. Every other field, key order included, must match.
pub fn requests_difference(expected: &[Value], actual: &[Value]) -> Option<String> {
    let sorted = |requests: &[Value]| -> Vec<Value> {
        requests
            .iter()
            .map(|request| {
                let mut request = request.clone();
                if let Some(options) = request.get_mut("options").and_then(Value::as_object_mut) {
                    options.sort_keys();
                }
                request
            })
            .collect()
    };
    lines_difference("request", &sorted(expected), &sorted(actual))
}

/// The first line of a recorded file that differs, as `JSON.stringify` text, with the first JSON path where it does,
/// or the count when one run has more lines.
pub fn lines_difference(what: &str, expected: &[Value], actual: &[Value]) -> Option<String> {
    for (index, (expected, actual)) in expected.iter().zip(actual).enumerate() {
        if pi_js::stringify(expected) != pi_js::stringify(actual) {
            let (path, expected_text, actual_text) =
                stage_provider::differing_path(expected, actual, String::new());
            let kind = expected["type"]
                .as_str()
                .map_or(String::new(), |kind| format!(" ({kind})"));
            return Some(format!(
                "{what} {index}{kind} differs at {path}: TypeScript {expected_text}, Rust {actual_text}"
            ));
        }
    }
    if expected.len() != actual.len() {
        let next = |lines: &[Value]| {
            lines
                .get(expected.len().min(actual.len()))
                .map_or("none".to_owned(), |line| {
                    let text = pi_js::stringify(line);
                    text.chars().take(300).collect()
                })
        };
        return Some(format!(
            "Rust has {} {what} lines, TypeScript {}; next TypeScript {what} {}, next Rust {what} {}",
            actual.len(),
            expected.len(),
            next(expected),
            next(actual)
        ));
    }
    None
}

// ---------------------------------------------------------------------------------------------------------------------
// Time and randomness

struct Timer {
    at: f64,
    order: u64,
    callback: TimerCallback,
    cancelled: Arc<AtomicBool>,
}

struct TimeState {
    now: f64,
    timers: Vec<Timer>,
    armed: u64,
}

/// `FakeTime` of the runner, and the random generator, as the replaced JavaScript globals.
struct FakeTime {
    start: f64,
    state: Mutex<TimeState>,
    random: Mutex<Mulberry32>,
}

impl FakeTime {
    fn new(start: f64, seed: u32) -> Self {
        Self {
            start,
            state: Mutex::new(TimeState {
                now: start,
                timers: Vec::new(),
                armed: 0,
            }),
            random: Mutex::new(Mulberry32::new(seed)),
        }
    }

    fn now(&self) -> f64 {
        self.state.lock().now
    }

    fn set_now(&self, now: f64) {
        self.state.lock().now = now;
    }

    fn set_timer(&self, callback: TimerCallback, delay_ms: f64) -> Box<dyn FnOnce() + Send> {
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut state = self.state.lock();
        let timer = Timer {
            at: state.now + delay_ms.max(0.0),
            order: state.armed,
            callback,
            cancelled: cancelled.clone(),
        };
        state.armed += 1;
        state.timers.push(timer);
        Box::new(move || cancelled.store(true, Ordering::SeqCst))
    }

    /// The deadline of the timer that fires next.
    fn next(&self) -> Option<f64> {
        let mut state = self.state.lock();
        state
            .timers
            .retain(|timer| !timer.cancelled.load(Ordering::SeqCst));
        state
            .timers
            .sort_by(|a, b| a.at.total_cmp(&b.at).then(a.order.cmp(&b.order)));
        state.timers.first().map(|timer| timer.at)
    }

    /// Fires the earliest timer and moves the clock to it; false when none is armed.
    fn fire_next(&self) -> bool {
        if self.next().is_none() {
            return false;
        }
        let timer = {
            let mut state = self.state.lock();
            let timer = state.timers.remove(0);
            if timer.at > state.now {
                state.now = timer.at;
            }
            timer
        };
        (timer.callback)();
        true
    }

    fn clear(&self) {
        self.state.lock().timers.clear();
    }
}

impl Globals for FakeTime {
    fn date_now(&self) -> f64 {
        self.now()
    }

    fn performance_now(&self) -> f64 {
        self.now() - self.start
    }

    fn math_random(&self) -> f64 {
        self.random.lock().next_f64()
    }

    fn get_random_values(&self, bytes: &mut [u8]) {
        for byte in bytes {
            *byte = (self.math_random() * 256.0).floor() as u8;
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The run

/// What the incarnations share: the recorded requests, commits and events, the crash, and the Storage work in flight.
#[derive(Default)]
struct RunState {
    /// `requests` of the runner: one `requests.jsonl` line per faux provider request.
    requests: Mutex<Vec<Value>>,
    /// `commits` of the runner: one `commits.jsonl` line per stored batch.
    commits: Mutex<Vec<Value>>,
    events: Mutex<Vec<Value>>,
    /// `mcpMessages` of the runner: one `mcp.jsonl` line per message an MCP server received.
    mcp: Mutex<Vec<Value>>,
    /// `commitCalls` of the runner: `Storage::commit` calls so far.
    commit_calls: AtomicU64,
    /// `incarnation` of the runner: 0, and 1 after the crash's reopen.
    incarnation: AtomicU64,
    /// `currentStep` of the runner: the index of the first incarnation's step that runs now.
    step: Mutex<Option<usize>>,
    /// `crashStep` of the runner: `step` when the crash happened.
    crash_step: Mutex<Option<usize>>,
    crashed: AtomicBool,
    /// Storage calls in flight.
    in_flight: AtomicUsize,
    /// Storage calls started, to tell that work happened between two looks.
    started: AtomicU64,
    /// The core thread the open incarnation's latest Storage call was made on: where the Harness's work runs.
    core: Mutex<Option<CoreHandle>>,
    /// Code mode runs, each with whether its VM is running script code now.
    vms: Mutex<Vec<TrackedVm>>,
    gates: Arc<Gates>,
    /// `crashReleased` of the runner: the gates opened when the crash happened.
    crash_released: Mutex<Vec<String>>,
}

/// `Gates` of the runner: named gates, closed until a `release` step opens them, or open from the start when the
/// scenario's `released` names them. A wait ends early when its call is aborted, as when the Harness closes.
#[derive(Default)]
struct Gates {
    gates: Mutex<HashMap<String, Arc<tokio::sync::watch::Sender<bool>>>>,
    /// The gates opened so far, in the order they opened.
    released: Mutex<Vec<String>>,
}

impl Gates {
    fn gate(&self, name: &str) -> Arc<tokio::sync::watch::Sender<bool>> {
        self.gates
            .lock()
            .entry(name.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::watch::Sender::new(false)))
            .clone()
    }

    fn release(&self, name: &str) {
        let gate = self.gate(name);
        if *gate.borrow() {
            return;
        }
        self.released.lock().push(name.to_owned());
        gate.send_replace(true);
    }

    /// Whether the gate is open or something waits at it.
    fn held(&self, name: &str) -> bool {
        let gate = self.gate(name);
        *gate.borrow() || gate.receiver_count() > 0
    }

    /// Waits until the gate is open.
    async fn opened(&self, name: &str) {
        let mut receiver = self.gate(name).subscribe();
        // The sender lives as long as `self`, so the wait ends only when the gate opens.
        let _ = receiver.wait_for(|open| *open).await;
    }

    /// `wait` of the runner: a tool's `gate` action.
    async fn wait(&self, name: &str, context: &Context) -> Result<(), AbortReason> {
        await_with_context(
            async {
                self.opened(name).await;
                Ok(())
            },
            context,
        )
        .await
    }

    /// `waitSignal` of the runner: a faux response's `gate`, which ends with the request's abort.
    async fn wait_signal(
        &self,
        name: &str,
        signal: Option<AbortSignal>,
    ) -> Result<(), AbortReason> {
        let Some(signal) = signal else {
            self.opened(name).await;
            return Ok(());
        };
        signal.throw_if_aborted()?;
        let aborted = signal.wait();
        match futures::future::select(aborted, pin!(self.opened(name))).await {
            futures::future::Either::Left(((), _)) => Err(signal
                .reason()
                .unwrap_or_else(|| AbortReason::error(ThrownError("aborted".into())))),
            futures::future::Either::Right(((), _)) => Ok(()),
        }
    }
}

/// A code mode run, held weakly, and whether its VM is running script code now.
type TrackedVm = (std::sync::Weak<dyn CodemodeRun>, Arc<AtomicBool>);

impl RunState {
    fn push(&self, event: Value) {
        self.events.lock().push(event);
    }

    /// Batches stored so far.
    fn stored(&self) -> usize {
        self.commits.lock().len()
    }

    /// Whether work runs outside the runtime: a Storage call, or a code mode VM running script code (in TypeScript
    /// the VM runs inline, on the event loop).
    fn busy(&self) -> bool {
        if self.in_flight.load(Ordering::SeqCst) > 0 {
            return true;
        }
        let mut vms = self.vms.lock();
        vms.retain(|(run, _)| run.upgrade().is_some_and(|run| !run.finished()));
        vms.iter()
            .any(|(_, running)| running.load(Ordering::SeqCst))
    }
}

/// A code mode sandbox that tells the runner when its VM runs script code: from the start and from each delivered
/// result until the VM waits again (`on_idle`) or the run finished.
struct TrackedSandbox {
    inner: pi_codemode::CodemodeSandbox,
    run: Arc<RunState>,
}

impl CodemodeSandboxStart for TrackedSandbox {
    fn start(
        &self,
        code: &str,
        mut options: CodemodeRunOptions,
    ) -> Result<Arc<dyn CodemodeRun>, CodemodeSandboxError> {
        let running = Arc::new(AtomicBool::new(true));
        let mut on_idle = options.on_idle.take();
        let idle = running.clone();
        options.on_idle = Some(Box::new(move |seq, issued| {
            idle.store(false, Ordering::SeqCst);
            if let Some(on_idle) = &mut on_idle {
                on_idle(seq, issued);
            }
        }));
        let inner = CodemodeSandboxStart::start(&self.inner, code, options)?;
        let run: Arc<dyn CodemodeRun> = Arc::new(TrackedRun {
            inner,
            running: running.clone(),
        });
        self.run.vms.lock().push((Arc::downgrade(&run), running));
        Ok(run)
    }
}

/// The runner's code mode sandbox, `InlineCodemodeSandbox({ memoryLimitBytes: 64 MiB })` (see `inline_worker_url`).
pub fn codemode_sandbox() -> Result<pi_codemode::CodemodeSandbox, CodemodeSandboxError> {
    pi_codemode::CodemodeSandbox::new(pi_codemode::types::CodemodeSandboxOptions {
        base: pi_codemode::types::CodemodeSandboxBaseOptions {
            memory_limit_bytes: Some(64 * 1024 * 1024),
            ..Default::default()
        },
        worker_url: Some(inline_worker_url()),
        ..Default::default()
    })
}

/// `INLINE_MAX_STACK_SIZE` and `DEFAULT_INTERRUPT_BUDGET` of upstream's runtime/inline.ts.
const INLINE_MAX_STACK_SIZE: u32 = 256 * 1024;
const DEFAULT_INTERRUPT_BUDGET: u64 = 100_000;

/// The runner's `InlineCodemodeSandbox({ memoryLimitBytes: 64 MiB })` as far as a script can tell: a VM with the inline
/// sandbox's stack guard and interrupt budget, so the run's fingerprint is the same. Rust has no inline sandbox
/// (pi-codemode lib.rs, "Not ported"), so the VM runs on a worker thread as `default_worker_url()` runs it, and the
/// budget is only named in the fingerprint, not counted.
fn inline_worker_url() -> pi_codemode::types::CodemodeWorkerUrl {
    use pi_codemode::runtime::protocol::{WorkerData, WorkerToHostMessage};
    use pi_codemode::runtime::vm::{StartVmOptions, VmPost, VmSession, start_vm};
    use std::rc::Rc;
    Arc::new(|| {
        let main: pi_codemode::types::CodemodeWorkerMain =
            Box::new(|data: WorkerData, context, post| {
                let post: VmPost = Rc::new(move |message: WorkerToHostMessage| {
                    post(serde_json::to_value(message).expect("protocol messages serialize"))
                });
                let crash = Rc::clone(&post);
                let WorkerData {
                    data,
                    wasm,
                    interrupt,
                } = data;
                pi_codemode::runtime::worker::main(
                    context,
                    |should_interrupt| {
                        start_vm(StartVmOptions {
                            data,
                            wasm,
                            max_stack_size: Some(INLINE_MAX_STACK_SIZE),
                            interrupt_budget: Some(DEFAULT_INTERRUPT_BUDGET),
                            post,
                            should_interrupt,
                            terminate: Some(interrupt),
                        })
                        .map_err(|error| error.to_string())
                    },
                    |session: &mut VmSession, message| session.deliver(message),
                    move |message| crash(WorkerToHostMessage::Crash { message }),
                );
            });
        Ok(main)
    })
}

struct TrackedRun {
    inner: Arc<dyn CodemodeRun>,
    running: Arc<AtomicBool>,
}

#[async_trait]
impl CodemodeRun for TrackedRun {
    async fn result(&self) -> CodemodeResult {
        self.inner.result().await
    }

    fn finished(&self) -> bool {
        self.inner.finished()
    }

    fn deliver(
        &self,
        seq: u64,
        now: f64,
        id: u64,
        outcome: CodemodeOutcome,
    ) -> Result<(), CodemodeDeliverError> {
        self.running.store(true, Ordering::SeqCst);
        self.inner.deliver(seq, now, id, outcome)
    }
}

/// One incarnation's storage state, `own` in the runner.
struct Own {
    dead: AtomicBool,
    crash_at: Option<usize>,
}

/// The runner's `"scenario crash"` error.
#[derive(Debug)]
struct ScenarioCrash;

impl std::fmt::Display for ScenarioCrash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("scenario crash")
    }
}

impl std::error::Error for ScenarioCrash {}

fn crash_error() -> AbortReason {
    AbortReason::error(ScenarioCrash)
}

/// An `Error` with a message, as `new Error(message)`.
#[derive(Debug)]
struct ThrownError(String);

impl std::fmt::Display for ThrownError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ThrownError {}

/// Why a step stopped.
enum Stop {
    /// The scenario's crash happened.
    Crashed,
    /// Rust failed where TypeScript went on, or the scenario can't run.
    Problem(Problem),
}

impl From<Problem> for Stop {
    fn from(problem: Problem) -> Self {
        Stop::Problem(problem)
    }
}

/// A failure of a Harness call, which the recorded run did not have.
fn harness_error(what: &str) -> impl FnOnce(AbortReason) -> Stop + '_ {
    move |error| Stop::Problem(failed(format!("{what}: {error}")))
}

struct Runner {
    spec: Value,
    time: Arc<FakeTime>,
    state: Arc<RunState>,
    path: std::path::PathBuf,
    /// The scenario's extensions, code mode's and tool search's, which every incarnation's registry installs
    /// (`create_incarnation_registry`).
    extensions: Vec<Arc<Extension>>,
    codemode: Option<Arc<Extension>>,
    tool_search: Option<Arc<Extension>>,
    /// The MCP clients of the current incarnation.
    mcp_clients: Mutex<Vec<Arc<McpClient>>>,
    signals: Arc<Vec<(String, SignalToken<JsonValue>)>>,
    settings: HarnessSettings,
    mode: Mode,
}

/// One open Harness: `state` of the runner.
struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    faux: Faux,
    now: Now,
}

/// What `fauxSetup` of the runner returns: the incarnation's faux core and models, and the `respond` steps run on the
/// core so far.
#[derive(Clone)]
struct Faux {
    core: FauxCore,
    models: Arc<dyn MutableModels>,
    responded: Arc<AtomicU64>,
}

impl Faux {
    /// `respond` of the runner.
    fn respond(&self, more: Vec<FauxResponseStep>) {
        self.core.append_responses(more);
        self.responded.fetch_add(1, Ordering::SeqCst);
    }
}

async fn run(
    spec: Value,
    path: std::path::PathBuf,
    time: Arc<FakeTime>,
    mode: Mode,
) -> Result<Recorded, Problem> {
    let state = Arc::new(RunState::default());
    for name in spec["released"].as_array().into_iter().flatten() {
        state.gates.release(name.as_str().unwrap_or_default());
    }
    let mut signals = Vec::new();
    for definition in spec["signals"].as_array().into_iter().flatten() {
        let token = define_signal(SignalDefinition {
            name: definition["name"].as_str().unwrap_or_default().to_owned(),
            version: definition["version"].as_u64().unwrap_or(1) as u32,
            schema: pi_schema::builders::unsafe_::<JsonValue>(definition["schema"].clone()),
            migrate: None,
        })
        .map_err(|error| failed(format!("signal: {error}")))?;
        signals.push((token.name.clone(), token));
    }
    let signals = Arc::new(signals);
    let mut extensions = Vec::new();
    for extension in spec["extensions"].as_array().into_iter().flatten() {
        extensions.push(Arc::new(build_extension(
            extension,
            &signals,
            &state.gates,
        )?));
    }
    let mut codemode = None;
    if !spec["codemode"].is_null() && spec["codemode"] != json!(false) {
        let sandbox =
            codemode_sandbox().map_err(|error| failed(format!("codemode sandbox: {error}")))?;
        let mut options = CodemodeToolOptions::new(Arc::new(TrackedSandbox {
            inner: sandbox,
            run: state.clone(),
        }));
        options.models = Some(spec["codemode"]["models"].as_bool().unwrap_or(false));
        codemode = Some(Arc::new(create_codemode_extension(options)));
    }
    let tool_search =
        (spec["toolSearch"] == json!(true)).then(|| Arc::new(create_tool_search_extension()));
    let settings = harness_settings(&spec["settings"])?;
    let runner = Runner {
        spec,
        time,
        state,
        path,
        extensions,
        codemode,
        tool_search,
        mcp_clients: Mutex::new(Vec::new()),
        signals,
        settings,
        mode,
    };
    let main = runner.main().await;
    runner.close_mcp_clients().await;
    main?;
    let state = &runner.state;
    Ok(Recorded {
        requests: state.requests.lock().clone(),
        commits: state.commits.lock().clone(),
        events: state.events.lock().clone(),
        mcp: state.mcp.lock().clone(),
        stopped: json!({
            "now": runner.time.now(),
            "step": *state.crash_step.lock(),
            "released": *state.crash_released.lock(),
        }),
    })
}

impl Runner {
    async fn main(&self) -> Result<(), Problem> {
        let crash_at = self.spec["crash"]["afterCommit"]
            .as_u64()
            .map(|after| after as usize);
        let mut opened: Option<Arc<dyn Harness>> = None;
        let first: Result<Opened, Stop> = async {
            let state = self
                .open(
                    &self.spec["responses"],
                    &self.spec["summaryResponses"],
                    crash_at,
                    &mut opened,
                )
                .await?;
            self.run_steps(&state, &self.spec["steps"]).await?;
            let harness = state.harness.clone();
            self.settle(harness.wait_for_idle(&BACKGROUND_CONTEXT))
                .await?
                .map_err(harness_error("waitForIdle"))?;
            Ok(state)
        }
        .await;
        // As the runner's `catch`: any failure once the scenario crashed is the crash.
        let mut state = match first {
            Ok(state) => Some(state),
            Err(Stop::Crashed) => None,
            Err(Stop::Problem(_)) if self.state.crashed.load(Ordering::SeqCst) => None,
            Err(Stop::Problem(problem)) => return Err(problem),
        };
        if let Some(crash_at) = crash_at {
            if !self.state.crashed.load(Ordering::SeqCst) {
                return Err(failed(format!(
                    "the run made only {} commits, fewer than crash.afterCommit {crash_at}",
                    self.state.stored()
                )));
            }
            if let Some(harness) = opened.take() {
                let _ = harness.close(&BACKGROUND_CONTEXT).await;
            }
            self.turns(20).await;
            self.time.clear();
            // Its MCP connections end with it.
            self.close_mcp_clients().await;
            // `crash.stop`: the run ends at the crash and leaves its file for another process to reopen.
            if self.spec["crash"]["stop"] == json!(true) {
                return Ok(());
            }
            self.state.crashed.store(false, Ordering::SeqCst);
            // The crashed incarnation's core is not the reopened one's.
            self.state.core.lock().take();
            self.state.incarnation.fetch_add(1, Ordering::SeqCst);
            self.state.push(json!({ "type": "reopen" }));
            let reopened: Result<Opened, Stop> = async {
                let state = self
                    .open(
                        &self.spec["crash"]["responses"],
                        &Value::Null,
                        None,
                        &mut opened,
                    )
                    .await?;
                self.run_steps(&state, &self.spec["crash"]["steps"]).await?;
                let harness = state.harness.clone();
                self.settle(harness.wait_for_idle(&BACKGROUND_CONTEXT))
                    .await?
                    .map_err(harness_error("waitForIdle"))?;
                Ok(state)
            }
            .await;
            state = Some(match reopened {
                Ok(state) => state,
                Err(Stop::Crashed) => return Err(failed("crashed after the reopen")),
                Err(Stop::Problem(problem)) => return Err(problem),
            });
        }
        let state = state.ok_or_else(|| failed("no Harness at the end"))?;
        match self.settle(state.harness.close(&BACKGROUND_CONTEXT)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(failed(format!("close: {error}"))),
            Err(Stop::Crashed) => Err(failed("crashed while closing")),
            Err(Stop::Problem(problem)) => Err(problem),
        }
    }

    /// `fauxSetup` of the runner: a faux core for the incarnation, queued with its initial responses, behind a
    /// provider whose `stream` and `streamSimple` record each request (`record_requests`). With `summary_responses`, a
    /// second faux core answers a compaction's summary requests from them, and the first core every other request.
    fn faux_setup(
        &self,
        responses: &Value,
        summary_responses: &Value,
        now: &Now,
    ) -> Result<Faux, Problem> {
        let create_core = || -> Result<FauxCore, Problem> {
            Ok(create_faux_core(RegisterFauxProviderOptions {
                api: Some("faux".into()),
                models: stage_provider::model_definitions(&self.spec["faux"]["models"])?,
                token_size: Some(faux_token_size(&self.spec["faux"]["tokenSize"])?),
                ..RegisterFauxProviderOptions::default()
            }))
        };
        let core = create_core()?;
        let summary_core = if summary_responses.is_null() {
            None
        } else {
            let summary_core = create_core()?;
            summary_core.set_responses(self.faux_responses(summary_responses, now)?);
            Some(summary_core)
        };
        let responded = Arc::new(AtomicU64::new(0));
        let recorder = RequestRecorder {
            run: self.state.clone(),
            incarnation: self.state.incarnation.load(Ordering::SeqCst),
            responded: responded.clone(),
        };
        let provider = create_provider(CreateProviderOptions {
            id: core.provider.clone(),
            auth: ProviderAuth {
                api_key: Some(ApiKeyAuth {
                    name: "Faux".to_owned(),
                    login: None,
                    check: None,
                    resolve: Arc::new(|_| async { Ok(Some(AuthResult::default())) }.boxed()),
                }),
                oauth: None,
            },
            models: core.models.iter().cloned().map(AnyModel::Chat).collect(),
            api: Some(ProviderApi::Single(ProviderStreams {
                stream: recorder.wrap(
                    core.stream.clone(),
                    summary_core.as_ref().map(|core| core.stream.clone()),
                    provider_options_json,
                ),
                stream_simple: recorder.wrap(
                    core.stream_simple.clone(),
                    summary_core.as_ref().map(|core| core.stream_simple.clone()),
                    simple_options_json,
                ),
                fetch_deferred: Some(core.fetch_deferred.clone()),
                cancel_deferred: Some(core.cancel_deferred.clone()),
            })),
            ..CreateProviderOptions::default()
        })
        .map_err(|error| failed(format!("faux provider: {error}")))?;
        let models = create_models(None);
        models.set_provider(provider);
        core.set_responses(self.faux_responses(responses, now)?);
        Ok(Faux {
            core,
            models,
            responded,
        })
    }

    /// `createIncarnationRegistry` of the runner: the registry of an incarnation, with the scenario's extensions, then
    /// the MCP servers, each on an in-memory transport, connected and listed before the Harness opens, as the runner's
    /// `connectMcpServer` and `mcpServerExtension` do, then code mode and tool search. Every incarnation is a new
    /// process, so it connects anew and the server sees a new `initialize`.
    async fn create_incarnation_registry(
        &self,
    ) -> Result<Arc<dyn pi_durable::harness::types::Registry>, Problem> {
        let registry = create_registry::<ToolRegistration>();
        for extension in &self.extensions {
            registry
                .install(extension.clone())
                .map_err(|error| failed(format!("install: {error}")))?;
        }
        let mut clients = Vec::new();
        for server in self.spec["mcp"].as_array().into_iter().flatten() {
            let client = connect_mcp_server(server, &self.state).await?;
            clients.push(client.clone());
            let tools = mcp_server_tools(&client).await?;
            registry
                .install(Arc::new(mcp_server_extension(server, &client, tools)))
                .map_err(|error| failed(format!("install mcp: {error}")))?;
        }
        *self.mcp_clients.lock() = clients;
        if let Some(codemode) = &self.codemode {
            registry
                .install(codemode.clone())
                .map_err(|error| failed(format!("install codemode: {error}")))?;
        }
        if let Some(tool_search) = &self.tool_search {
            registry
                .install(tool_search.clone())
                .map_err(|error| failed(format!("install tool search: {error}")))?;
        }
        Ok(registry)
    }

    /// Closes the MCP clients of the current incarnation.
    async fn close_mcp_clients(&self) {
        let clients = std::mem::take(&mut *self.mcp_clients.lock());
        for client in clients {
            client.close().await;
        }
    }

    /// `open()` of the runner: registry, storage, faux provider, Harness, observers, root.
    async fn open(
        &self,
        responses: &Value,
        summary_responses: &Value,
        crash_at: Option<usize>,
        opened: &mut Option<Arc<dyn Harness>>,
    ) -> Result<Opened, Stop> {
        let own = Arc::new(Own {
            dead: AtomicBool::new(false),
            crash_at,
        });
        let registry = self.create_incarnation_registry().await?;
        let inner = pi_durable::storage::sqlite::node::open_node_sqlite_storage(
            &self.path,
            Default::default(),
        )
        .await
        .map_err(harness_error("open storage"))?;
        let storage = Arc::new(RecordingStorage {
            inner,
            own: own.clone(),
            run: self.state.clone(),
        });
        let now: Now = Arc::new(pi_js::globals::date_now);
        let faux = self.faux_setup(responses, summary_responses, &now)?;
        let models = faux.models.clone();

        let time = self.time.clone();
        let set_time = self.time.clone();
        let reports = self.state.clone();
        let report_own = own.clone();
        let harness = self
            .settle(<dyn Harness>::open(
                storage,
                HarnessOptions {
                    telemetry: None,
                    models: HarnessModels::Models(models),
                    identity: None,
                    registry,
                    settings: Some(HarnessSettingsSource::Settings(self.settings.clone())),
                    env: None,
                    conversation_created: None,
                    now: Some(Arc::new(move || Ok(time.now()))),
                    set_timer: Some(Arc::new(move |callback, delay_ms, _options| {
                        Ok(Some(set_time.set_timer(callback, delay_ms)))
                    })),
                    on_wake: None,
                    on_report: Some(Arc::new(move |report: Report| {
                        if report_own.dead.load(Ordering::SeqCst) {
                            return Ok(());
                        }
                        let info = serde_json::to_value(&report.info).unwrap_or(Value::Null);
                        reports.push(json!({
                            "type": "report",
                            "kind": info["kind"],
                            "message": report.error.to_string(),
                        }));
                        Ok(())
                    })),
                    read_only: None,
                },
                &BACKGROUND_CONTEXT,
            ))
            .await?
            .map_err(harness_error("Harness.open"))?;
        *opened = Some(harness.clone());
        // The observation stays attached for the Harness's life.
        let _observation = harness.observe_commits(Arc::new(CommitRecorder {
            own: own.clone(),
            run: self.state.clone(),
        }));
        let agent = match &self.spec["agent"] {
            Value::Null => AgentChange {
                model: Some(Some(ModelRef::new("faux", "faux-1"))),
                ..AgentChange::default()
            },
            agent => agent_change(agent)?,
        };
        let root = self
            .settle(harness.root(
                &BACKGROUND_CONTEXT,
                Some(RootOptions {
                    agent: Some(agent),
                    init: None,
                }),
            ))
            .await?
            .map_err(harness_error("root"))?;
        let live: AnyDocToken = LIVE_DOC.erased();
        self.settle(harness.observe_doc(
            &live,
            DocArgs {
                owner: Some(root.id().0),
                key: None,
            },
            Arc::new(LiveRecorder {
                own,
                run: self.state.clone(),
            }),
            &BACKGROUND_CONTEXT,
        ))
        .await?
        .map_err(harness_error("observeDoc"))?;
        Ok(Opened {
            harness,
            root,
            faux,
            now,
        })
    }

    async fn run_steps(&self, state: &Opened, steps: &Value) -> Result<(), Stop> {
        let mut named: Vec<(String, Arc<dyn Submission>)> = Vec::new();
        let steps = steps.as_array().map(Vec::as_slice).unwrap_or_default();
        for index in 0..steps.len() {
            self.enter_step(steps, index);
            self.run_step(state, steps, index, &mut named).await?;
        }
        Ok(())
    }

    /// Records that the first incarnation's runner reached step `index` of `steps`, as the step a crash from now on
    /// happens in: TypeScript's `currentStep`, which `stopped.json` names (`current_step`).
    fn enter_step(&self, steps: &[Value], index: usize) {
        if self.state.incarnation.load(Ordering::SeqCst) == 0 && index < steps.len() {
            *self.state.step.lock() = Some(current_step(steps, index));
        }
    }

    async fn conversation(
        &self,
        state: &Opened,
        step: &Value,
    ) -> Result<Arc<dyn Conversation>, Stop> {
        match step["conversation"].as_u64() {
            None => Ok(state.root.clone()),
            Some(id) => self
                .settle(
                    state
                        .harness
                        .conversation(ConversationId(id), &BACKGROUND_CONTEXT),
                )
                .await?
                .map_err(harness_error("conversation"))?
                .ok_or_else(|| Stop::Problem(failed(format!("no conversation {id}")))),
        }
    }

    async fn run_step(
        &self,
        state: &Opened,
        steps: &[Value],
        index: usize,
        named: &mut Vec<(String, Arc<dyn Submission>)>,
    ) -> Result<(), Stop> {
        let step = &steps[index];
        let context = &*BACKGROUND_CONTEXT;
        let harness = &state.harness;
        if let Some(draft) = step.get("submit") {
            let target = self.conversation(state, step).await?;
            let submission = self
                .settle(target.submit(submission_draft(draft)?, context))
                .await?
                .map_err(harness_error("submit"))?;
            if let Some(name) = step["as"].as_str() {
                named.push((name.to_owned(), submission.clone()));
            }
            if step.get("wait") != Some(&Value::Bool(false)) {
                self.settle(submission.wait(context))
                    .await?
                    .map_err(harness_error("submission.wait"))?;
            }
        } else if let Some(name) = step.get("wait") {
            let name = name.as_str().unwrap_or_default();
            let submission = named
                .iter()
                .find(|(other, _)| other == name)
                .map(|(_, submission)| submission.clone())
                .ok_or_else(|| Stop::Problem(failed(format!("no submission {name}"))))?;
            self.settle(submission.wait(context))
                .await?
                .map_err(harness_error("wait"))?;
        } else if step.get("idle").is_some() {
            self.settle(harness.wait_for_idle(context))
                .await?
                .map_err(harness_error("waitForIdle"))?;
        } else if let Some(advance) = step.get("advance") {
            let until = self.time.now() + advance.as_f64().unwrap_or(0.0);
            loop {
                self.run_until_idle().await?;
                match self.time.next() {
                    Some(at) if at <= until => {
                        self.fire_next().await;
                    }
                    _ => break,
                }
            }
            self.time.set_now(until);
        } else if let Some(signal) = step.get("signal") {
            let call_id = signal["callId"].as_str().unwrap_or_default();
            let name = signal["name"].as_str().unwrap_or_default();
            let token = self
                .signals
                .iter()
                .find(|(other, _)| other == name)
                .map(|(_, token)| token.clone())
                .ok_or_else(|| Stop::Problem(failed(format!("no signal {name}"))))?;
            // A tool that a new process recovers may start only after a timer, such as a retry's backoff before the
            // model request that calls it, so without a live tool task the run goes on and timers fire until there
            // is one or none is armed.
            let mut task_id = self.find_tool_task(harness, call_id).await?;
            while task_id.is_none() {
                self.run_until_idle().await?;
                task_id = self.find_tool_task(harness, call_id).await?;
                if task_id.is_none() && !self.fire_next().await {
                    break;
                }
            }
            let task_id = task_id.ok_or_else(|| {
                Stop::Problem(failed(format!("no live tool task for call {call_id}")))
            })?;
            let result = self
                .settle(harness.signal(
                    task_id,
                    &token,
                    signal["key"].as_str().unwrap_or_default(),
                    signal["value"].clone(),
                    context,
                ))
                .await?
                .map_err(harness_error("signal"))?;
            self.state.push(json!({
                "type": "signal",
                "callId": call_id,
                "result": serde_json::to_value(result).unwrap_or(Value::Null),
            }));
        } else if let Some(compact) = step.get("compact") {
            let target = self.conversation(state, step).await?;
            let instructions = compact["instructions"].as_str().map(str::to_owned);
            let id = self
                .settle(target.compact(instructions, context))
                .await?
                .map_err(harness_error("compact"))?;
            self.settle(harness.wait_for_task(id, context))
                .await?
                .map_err(harness_error("waitForTask"))?;
        } else if let Some(reset) = step.get("reset") {
            let target = self.conversation(state, step).await?;
            let handoff = reset["handoff"].as_str().map(str::to_owned);
            self.settle(target.reset(handoff, context))
                .await?
                .map_err(harness_error("reset"))?;
        } else if let Some(change) = step.get("configure") {
            let target = self.conversation(state, step).await?;
            self.settle(target.configure(agent_change(change)?, context))
                .await?
                .map_err(harness_error("configure"))?;
        } else if let Some(abort) = step.get("abort") {
            if abort != &Value::Bool(true) {
                return Err(failed(format!("abort options {abort} are not mapped")).into());
            }
            let target = self.conversation(state, step).await?;
            self.settle(target.abort(context, None))
                .await?
                .map_err(harness_error("abort"))?;
        } else if let Some(fork) = step.get("fork") {
            let target = self.conversation(state, step).await?;
            let ownership: ConversationOwnership = match &fork["ownership"] {
                Value::Null => ConversationOwnership::Ownerless,
                value => serde_json::from_value(value.clone())
                    .map_err(|error| failed(format!("fork ownership: {error}")))?,
            };
            let agent = match &fork["agent"] {
                Value::Null => None,
                agent => Some(agent_change(agent)?),
            };
            let at = fork["at"]
                .as_u64()
                .ok_or_else(|| Stop::Problem(failed("fork without at")))?;
            let forked = self
                .settle(target.fork(
                    EntryId(at),
                    ConversationCreateOptions {
                        ownership,
                        agent,
                        init: None,
                    },
                    context,
                ))
                .await?
                .map_err(harness_error("fork"))?;
            if let Some(draft) = fork.get("submit") {
                let submission = self
                    .settle(forked.submit(submission_draft(draft)?, context))
                    .await?
                    .map_err(harness_error("fork submit"))?;
                self.settle(submission.wait(context))
                    .await?
                    .map_err(harness_error("fork submission.wait"))?;
            }
        } else if let Some(responses) = step.get("respond") {
            let more = self.faux_responses(responses, &state.now)?;
            let faux = state.faux.clone();
            self.caller(move || faux.respond(more)).await;
        } else if step.get("resume").is_some() {
            harness.resume().map_err(harness_error("resume"))?;
        } else if let Some(name) = step.get("release") {
            // Only the work the gate holds back can go on once it opens: everything else runs first. Work that a new
            // process recovers may reach the gate only after a timer, so timers fire until something waits at the
            // gate or none is armed.
            let name = name.as_str().unwrap_or_default();
            loop {
                self.run_until_idle().await?;
                if self.state.gates.held(name) || !self.fire_next().await {
                    break;
                }
            }
            // TypeScript's runner goes on to the next step in the microtasks after the gate opens, before the work it
            // held back stores anything, so a crash in that work happens in the next step. The core runs that work
            // as soon as the gate opens, so the runner moves on first.
            self.enter_step(steps, index + 1);
            let gates = self.state.gates.clone();
            let name = name.to_owned();
            self.caller(move || gates.release(&name)).await;
        } else {
            return Err(failed(format!("unknown step {step}")).into());
        }
        Ok(())
    }

    /// `fauxResponse` of the runner for each response: a response with `gate` waits for that gate before its message is
    /// built and streamed.
    fn faux_responses(
        &self,
        responses: &Value,
        now: &Now,
    ) -> Result<Vec<FauxResponseStep>, Problem> {
        let steps = stage_provider::faux_responses(responses, now)?;
        Ok(steps
            .into_iter()
            .zip(responses.as_array().into_iter().flatten())
            .map(|(step, response)| match (response["gate"].as_str(), step) {
                (Some(gate), FauxResponseStep::Factory(factory)) => {
                    gated_response(factory, gate.to_owned(), self.state.gates.clone())
                }
                (_, step) => step,
            })
            .collect())
    }

    /// `findToolTask`: the live `pi.tool` task of a model call or a nested call with this call ID, or `None`.
    async fn find_tool_task(
        &self,
        harness: &Arc<dyn Harness>,
        call_id: &str,
    ) -> Result<Option<TaskId>, Stop> {
        let inspection = self
            .settle(harness.inspect(&BACKGROUND_CONTEXT))
            .await?
            .map_err(harness_error("inspect"))?;
        for task in inspection.tasks {
            let record = task.record;
            if record.kind != "pi.tool" {
                continue;
            }
            let input = serde_json::to_value(&record.input).unwrap_or(Value::Null);
            if input["callId"].as_str() == Some(call_id)
                || input["call"]["id"].as_str() == Some(call_id)
            {
                return Ok(Some(record.id));
            }
        }
        Ok(None)
    }

    /// Runs `count` turns of the Harness's runtime (module docs, "Nothing else can happen").
    async fn turns(&self, count: usize) {
        self.on_core(move || async move {
            for _ in 0..count {
                tokio::task::yield_now().await;
            }
            true
        })
        .await;
    }

    /// Whether the Harness's runtime had `IDLE_YIELDS` turns in a row in which no Storage call started or was in
    /// flight, no code mode VM ran script code and the scenario did not crash. Ends at the first turn that had any.
    async fn quiet(&self) -> bool {
        let state = self.state.clone();
        self.on_core(move || {
            let state = state.clone();
            async move {
                let started = state.started.load(Ordering::SeqCst);
                for _ in 0..IDLE_YIELDS {
                    tokio::task::yield_now().await;
                    if state.crashed.load(Ordering::SeqCst)
                        || state.busy()
                        || state.started.load(Ordering::SeqCst) != started
                    {
                        return false;
                    }
                }
                true
            }
        })
        .await
    }

    /// Runs the future `count` makes as one task of the core the latest Storage call named, so its turns are the
    /// core's, or on the runner's runtime before a Storage call named one or once that core stopped.
    async fn on_core<F, C>(&self, count: C) -> bool
    where
        C: Fn() -> F,
        F: Future<Output = bool> + Send + 'static,
    {
        let core = self.state.core.lock().clone();
        if let Some(core) = core
            && let Ok(quiet) = core.spawn(count()).await
        {
            return quiet;
        }
        count().await
    }

    /// Runs `call`, a call of the runner's own into the Harness's world: in place on a current-thread runtime, as a
    /// task of its own on a multi-threaded one, so the core gets it from another thread than the runner's steps.
    async fn caller<R: Send + 'static>(&self, call: impl FnOnce() -> R + Send + 'static) -> R {
        match self.mode {
            Mode::CurrentThread => call(),
            Mode::MultiThread => match tokio::spawn(async move { call() }).await {
                Ok(result) => result,
                Err(error) => std::panic::resume_unwind(error.into_panic()),
            },
        }
    }

    /// Fires the earliest timer (`FakeTime::fire_next`) as a call of the runner (`caller`).
    async fn fire_next(&self) -> bool {
        let time = self.time.clone();
        self.caller(move || time.fire_next()).await
    }

    /// Lets the Harness run until nothing can happen without a timer (module docs).
    async fn run_until_idle(&self) -> Result<(), Stop> {
        let mut stalls = 0;
        loop {
            if self.state.crashed.load(Ordering::SeqCst) {
                return Err(Stop::Crashed);
            }
            if self.quiet().await {
                return Ok(());
            }
            if self.state.busy() {
                stalls += 1;
                if stalls > STALL_POLLS * 100 {
                    return Err(failed("scenario stalled on Storage").into());
                }
                tokio::time::sleep(std::time::Duration::from_micros(100)).await;
            }
        }
    }

    /// `value` once the work its future's end started has run: TypeScript's `settle()` sees a promise settle only
    /// after the microtasks queued with it ran, which is all work that does not wait for a timer. A crash meanwhile is
    /// for the next `settle()` to see.
    async fn drained<T>(&self, value: T) -> T {
        let _ = self.run_until_idle().await;
        value
    }

    /// `settle()` of the runner: waits for `future`, firing timers whenever nothing else can happen. Fails when
    /// nothing can happen and no timer is armed, or once the scenario crashed.
    async fn settle<T>(&self, future: impl Future<Output = T>) -> Result<T, Stop> {
        let mut future = pin!(future);
        let mut stalls = 0;
        loop {
            // The future is polled while the core counts its turns: a future that does work of its own on the
            // runner's runtime goes on meanwhile, as a promise chain does on the event loop.
            loop {
                if self.state.crashed.load(Ordering::SeqCst) {
                    // As TypeScript's `settle()`, which checks `done` before `crashed`: a future that settled in the
                    // turns that crashed returns its value, as the signal of tool-signal's crash point 10 does.
                    if let Poll::Ready(value) = futures::poll!(future.as_mut()) {
                        return Ok(self.drained(value).await);
                    }
                    return Err(Stop::Crashed);
                }
                match futures::future::select(future.as_mut(), pin!(self.quiet())).await {
                    futures::future::Either::Left((value, _)) => {
                        return Ok(self.drained(value).await);
                    }
                    futures::future::Either::Right((true, _)) => break,
                    futures::future::Either::Right((false, _)) => {
                        if self.state.busy() {
                            tokio::time::sleep(std::time::Duration::from_micros(100)).await;
                        }
                    }
                }
            }
            if let Poll::Ready(value) = futures::poll!(future.as_mut()) {
                return Ok(self.drained(value).await);
            }
            if self.state.crashed.load(Ordering::SeqCst) {
                return Err(Stop::Crashed);
            }
            if self.fire_next().await {
                continue;
            }
            stalls += 1;
            if stalls > STALL_POLLS {
                return Err(
                    failed("scenario stalled: nothing can happen and no timer is armed").into(),
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
}

/// A faux response that waits for `gate` before its factory builds the message.
fn gated_response(
    factory: pi_ai::providers::faux::FauxResponseFactory,
    gate: String,
    gates: Arc<Gates>,
) -> FauxResponseStep {
    FauxResponseStep::async_factory(move |context, options, state, model| {
        let (context, options, state, model) = (
            context.clone(),
            options.cloned(),
            state.clone(),
            model.clone(),
        );
        let (factory, gate, gates) = (factory.clone(), gate.clone(), gates.clone());
        async move {
            let signal = options
                .as_ref()
                .and_then(|options| options.base.base.signal.clone());
            gates.wait_signal(&gate, signal).await.map_err(
                |reason| -> pi_ai::types::ProviderError {
                    Box::new(ThrownError(reason.to_string()))
                },
            )?;
            factory(&context, options.as_ref(), &state, &model).await
        }
    })
}

/// `faux.tokenSize`, default `{min: 3, max: 3}`. Random chunk sizes draw from the runner's generator here.
fn faux_token_size(value: &Value) -> Result<pi_ai::FauxTokenSize, Problem> {
    if value.is_null() {
        return stage_provider::token_size(value);
    }
    Ok(pi_ai::FauxTokenSize {
        min: value["min"].as_f64(),
        max: value["max"].as_f64(),
    })
}

fn submission_draft(value: &Value) -> Result<SubmissionDraft, Problem> {
    serde_json::from_value(value.clone())
        .map_err(|error| failed(format!("submission {value}: {error}")))
}

/// An `AgentChange` from JSON: the fields scenarios use.
fn agent_change(value: &Value) -> Result<AgentChange, Problem> {
    let mut change = AgentChange::default();
    for (key, field) in value.as_object().into_iter().flatten() {
        match key.as_str() {
            "model" => {
                change.model = Some(match field {
                    Value::Null => None,
                    // The scenario's object as it is, as `{ ...change.model }` copies it.
                    field => Some(
                        serde_json::from_value::<ModelRef>(field.clone())
                            .map_err(|error| failed(format!("model {field}: {error}")))?,
                    ),
                })
            }
            "instructions" => change.instructions = Some(field.as_str().map(str::to_owned)),
            "maxTurns" => change.max_turns = Some(field.as_f64()),
            "cacheRetention" => {
                change.cache_retention = Some(
                    serde_json::from_value(field.clone())
                        .map_err(|error| failed(format!("cacheRetention {field}: {error}")))?,
                )
            }
            key => return Err(Problem::NotYet(format!("agent field {key} is not mapped"))),
        }
    }
    Ok(change)
}

/// `HarnessSettings` from JSON: the fields scenarios use.
fn harness_settings(value: &Value) -> Result<HarnessSettings, Problem> {
    fn parse<T: serde::de::DeserializeOwned>(key: &str, value: &Value) -> Result<T, Problem> {
        serde_json::from_value(value.clone())
            .map_err(|error| failed(format!("settings.{key}: {error}")))
    }
    let mut settings = HarnessSettings::default();
    for (key, field) in value.as_object().into_iter().flatten() {
        match key.as_str() {
            "compaction" => {
                settings.compaction = Some(parse::<HarnessCompactionSettings>(key, field)?)
            }
            "retry" => settings.retry = Some(parse::<PartialRetryPolicy>(key, field)?),
            "stream" => settings.stream = Some(parse::<ConversationStreamOptions>(key, field)?),
            "toolExecution" => {
                settings.tool_execution = Some(parse::<ToolExecutionMode>(key, field)?)
            }
            "steeringMode" => settings.steering_mode = Some(parse::<QueueMode>(key, field)?),
            "followUpMode" => settings.follow_up_mode = Some(parse::<QueueMode>(key, field)?),
            key => return Err(Problem::NotYet(format!("settings.{key} is not mapped"))),
        }
    }
    Ok(settings)
}

// ---------------------------------------------------------------------------------------------------------------------
// Observers

struct CommitRecorder {
    own: Arc<Own>,
    run: Arc<RunState>,
}

impl CommitObserver for CommitRecorder {
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        if self.own.dead.load(Ordering::SeqCst) {
            return Ok(None);
        }
        self.run.push(json!({
            "type": "commit",
            "seq": publication.seq.0,
            "changes": publication.changes.iter().map(commit_change).collect::<Vec<_>>(),
        }));
        Ok(None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

/// A commit change as `JSON.stringify` of TypeScript's publication writes it.
fn commit_change(change: &CommitChange) -> Value {
    let to_value = |value: &dyn erased_value::Serializable| value.to_json();
    match change {
        CommitChange::Table(change) => serde_json::to_value(change).unwrap_or(Value::Null),
        CommitChange::Document(DocumentCommitChange::Change {
            record,
            conversation_id,
            version,
            value,
            ops,
        }) => {
            let mut out = serde_json::Map::new();
            out.insert("type".into(), json!("document"));
            out.insert("kind".into(), json!("change"));
            out.insert("record".into(), to_value(record));
            if let Some(id) = conversation_id {
                out.insert("conversationId".into(), json!(id.0));
            }
            out.insert("version".into(), json!(version));
            out.insert("value".into(), to_value(value));
            out.insert("ops".into(), to_value(&ops.to_vec()));
            Value::Object(out)
        }
        CommitChange::Document(DocumentCommitChange::Retire {
            record,
            conversation_id,
        }) => {
            let mut out = serde_json::Map::new();
            out.insert("type".into(), json!("document"));
            out.insert("kind".into(), json!("retire"));
            out.insert("record".into(), to_value(record));
            if let Some(id) = conversation_id {
                out.insert("conversationId".into(), json!(id.0));
            }
            Value::Object(out)
        }
        CommitChange::Document(DocumentCommitChange::Copy {
            record,
            conversation_id,
            source,
        }) => json!({
            "type": "document.copy",
            "record": to_value(record),
            "conversationId": conversation_id.0,
            "source": to_value(source),
        }),
    }
}

mod erased_value {
    /// Any serializable value, as JSON.
    pub trait Serializable {
        fn to_json(&self) -> serde_json::Value;
    }

    impl<T: serde::Serialize> Serializable for T {
        fn to_json(&self) -> serde_json::Value {
            serde_json::to_value(self).unwrap_or(serde_json::Value::Null)
        }
    }
}

struct LiveRecorder {
    own: Arc<Own>,
    run: Arc<RunState>,
}

impl Observer<JsonObject> for LiveRecorder {
    fn advance(
        &self,
        call: WatchCall<JsonObject>,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        if self.own.dead.load(Ordering::SeqCst) {
            return Ok(None);
        }
        if let WatchCall::Value { value, .. } = call {
            self.run.push(json!({
                "type": "live",
                "value": serde_json::to_value(&value).unwrap_or(Value::Null),
            }));
        }
        Ok(None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Requests

/// `wrap` in `fauxSetup` of the runner: records each request of one incarnation's faux core as a `requests.jsonl` line
/// and every event the core streams for it.
///
/// The runner replaces the core stream's `push` to see each event as the core pushes it. Rust's stream has no such
/// hook, so the provider returns a stream of its own that a task fills from the core's: one more task turn per event
/// before the Harness sees it. The events are recorded as the core pushed them, before `push` timed the final message,
/// so `durationMs` is left out as in the recording.
struct RequestRecorder {
    run: Arc<RunState>,
    incarnation: u64,
    responded: Arc<AtomicU64>,
}

impl RequestRecorder {
    /// `summary` streams a compaction's summary requests when given.
    fn wrap<O: Send + 'static>(
        &self,
        stream: StreamFunction<O>,
        summary: Option<StreamFunction<O>>,
        options_json: fn(&O) -> Value,
    ) -> StreamFunction<O> {
        let run = self.run.clone();
        let incarnation = self.incarnation;
        let responded = self.responded.clone();
        Arc::new(move |model, transcript, options| {
            let context = serde_json::to_value(transcript).unwrap_or(Value::Null);
            let summary = summary
                .as_ref()
                .filter(|_| is_summary_request(&context))
                .cloned();
            let index = {
                let mut requests = run.requests.lock();
                let index = requests.len();
                let mut request = serde_json::Map::new();
                request.insert("index".into(), json!(index));
                request.insert("incarnation".into(), json!(incarnation));
                request.insert("responded".into(), json!(responded.load(Ordering::SeqCst)));
                let released = run.gates.released.lock().clone();
                if !released.is_empty() {
                    request.insert("released".into(), json!(released));
                }
                request.insert("model".into(), json!(model.id));
                request.insert("context".into(), context);
                request.insert(
                    "options".into(),
                    options.as_ref().map_or_else(|| json!({}), options_json),
                );
                request.insert("events".into(), json!([]));
                requests.push(Value::Object(request));
                index
            };
            let source = summary.unwrap_or_else(|| stream.clone())(model, transcript, options);
            let target = AssistantMessageEventStream::new();
            let forward = target.clone();
            let run = run.clone();
            tokio::spawn(async move {
                let mut events = source.iter();
                while let Some(event) = events.next().await {
                    let mut recorded = serde_json::to_value(&event).unwrap_or(Value::Null);
                    if let Some(message) = stage_provider::event_message_mut(&mut recorded) {
                        message.remove("durationMs");
                    }
                    if let Some(events) = run.requests.lock()[index]["events"].as_array_mut() {
                        events.push(recorded);
                    }
                    forward.push(event);
                }
                forward.end(source.result().now_or_never());
            });
            target
        })
    }
}

/// The start of `SUMMARIZATION_SYSTEM_PROMPT` of `compaction.ts`, the system prompt of an overflow compaction's summary
/// request.
const SUMMARY_PROMPT: &str = "You are a context summarization assistant.";

/// The start of `CONTINUATION_PROMPT` of `compaction.ts` (patch 02), the last user message of every other compaction's
/// summary request.
const CONTINUATION_PROMPT: &str = "This message is not from the user";

/// Whether a message's content (as JSON) starts with `prompt`, as a string or in one of its text blocks.
fn content_starts_with(content: &Value, prompt: &str) -> bool {
    match content {
        Value::String(text) => text.starts_with(prompt),
        Value::Array(blocks) => blocks.iter().any(|block| {
            block["text"]
                .as_str()
                .is_some_and(|text| text.starts_with(prompt))
        }),
        _ => false,
    }
}

/// `isSummaryRequest` of the runner: whether a request's context (as JSON) is a compaction's summary request, from a
/// transcript (its system prompt) or continuing the conversation (its last user message).
pub fn is_summary_request(context: &Value) -> bool {
    let messages = context["messages"].as_array();
    let transcript = messages.into_iter().flatten().any(|message| {
        message["role"] == "system" && content_starts_with(&message["content"], SUMMARY_PROMPT)
    });
    let continuation = messages
        .and_then(|messages| messages.last())
        .is_some_and(|message| {
            message["role"] == "user"
                && content_starts_with(&message["content"], CONTINUATION_PROMPT)
        });
    transcript || continuation
}

/// `requestOptions` of the runner for `streamSimple`: the options as JSON, without the abort signal and callbacks.
fn simple_options_json(options: &SimpleStreamOptions) -> Value {
    let mut out = serde_json::Map::new();
    stream_options_json(&options.base, &mut out);
    put(&mut out, "toolChoice", &options.tool_choice);
    put(&mut out, "reasoning", &options.reasoning);
    put(&mut out, "deferred", &options.deferred);
    put(&mut out, "thinkingBudgets", &options.thinking_budgets);
    Value::Object(out)
}

/// `requestOptions` of the runner for `stream`: the stream options and the provider's own ones.
fn provider_options_json(options: &ProviderStreamOptions) -> Value {
    let mut out = serde_json::Map::new();
    stream_options_json(&options.base, &mut out);
    for (key, value) in &options.extra {
        out.insert(key.clone(), value.clone());
    }
    Value::Object(out)
}

/// Every field of `StreamOptions` that `JSON.stringify` keeps. `signal`, `fetch`, `onPayload`, `onResponse` and
/// `onProviderStreamEvent` are left out as the runner leaves out the signal and functions.
fn stream_options_json(options: &StreamOptions, out: &mut serde_json::Map<String, Value>) {
    let base = &options.base;
    if let Some(span) = &base.telemetry {
        out.insert("telemetry".into(), telemetry_json(span.as_ref()));
    }
    put(out, "apiKey", &base.api_key);
    put(out, "env", &base.env);
    put(out, "headers", &base.headers);
    put(out, "identity", &base.identity);
    put(out, "timeoutMs", &base.timeout_ms);
    put(out, "maxRetries", &base.max_retries);
    put(out, "maxRetryDelayMs", &base.max_retry_delay_ms);
    put(out, "temperature", &options.temperature);
    put(out, "samplingParams", &options.sampling_params);
    put(out, "maxTokens", &options.max_tokens);
    put(out, "transport", &options.transport);
    put(out, "cacheRetention", &options.cache_retention);
    put(out, "sessionId", &options.session_id);
    put(out, "disableContinuation", &options.disable_continuation);
    put(
        out,
        "websocketConnectTimeoutMs",
        &options.websocket_connect_timeout_ms,
    );
    put(out, "metadata", &options.metadata);
}

/// A telemetry span as `JSON.stringify` writes it: its data members, `metrics` and `propagation` when the adapter has
/// them, each an object of functions and so `{}`.
fn telemetry_json(span: &dyn pi_telemetry::TelemetrySpan) -> Value {
    let mut out = serde_json::Map::new();
    if span.metrics().is_some() {
        out.insert("metrics".into(), json!({}));
    }
    if span.propagation().is_some() {
        out.insert("propagation".into(), json!({}));
    }
    Value::Object(out)
}

/// An option that is set, as JSON.
fn put<T: serde::Serialize>(
    out: &mut serde_json::Map<String, Value>,
    key: &str,
    value: &Option<T>,
) {
    if let Some(value) = value {
        out.insert(
            key.to_owned(),
            serde_json::to_value(value).unwrap_or(Value::Null),
        );
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Extensions and tools

fn build_extension(
    spec: &Value,
    signals: &Arc<Vec<(String, SignalToken<JsonValue>)>>,
    gates: &Arc<Gates>,
) -> Result<Extension, Problem> {
    let mut extension = Extension::new(spec["name"].as_str().unwrap_or_default());
    if let Some(sections) = spec["sections"].as_array() {
        extension.sections = Some(
            sections
                .iter()
                .map(|spec| {
                    let text = spec["text"].as_str().unwrap_or_default().to_owned();
                    section(
                        spec["name"].as_str().unwrap_or_default(),
                        Arc::new(move |_, _| {
                            let text = text.clone();
                            async move { Ok(Some(text)) }.boxed()
                        }),
                        spec["tag"]
                            .as_bool()
                            .map(|tag| SectionOptions { tag: Some(tag) }),
                    )
                })
                .collect(),
        );
    }
    if let Some(tools) = spec["tools"].as_array() {
        extension.tools = Some(
            tools
                .iter()
                .map(|tool| build_tool(tool, signals, gates))
                .collect::<Result<_, _>>()?,
        );
    }
    Ok(define_extension(extension))
}

fn build_tool(
    spec: &Value,
    signals: &Arc<Vec<(String, SignalToken<JsonValue>)>>,
    gates: &Arc<Gates>,
) -> Result<ToolRegistration, Problem> {
    fn field<T: serde::de::DeserializeOwned>(
        spec: &Value,
        key: &str,
    ) -> Result<Option<T>, Problem> {
        match &spec[key] {
            Value::Null => Ok(None),
            value => serde_json::from_value(value.clone())
                .map(Some)
                .map_err(|error| failed(format!("tool {key}: {error}"))),
        }
    }
    for key in spec
        .as_object()
        .into_iter()
        .flat_map(|object| object.keys())
    {
        if ![
            "name",
            "description",
            "parameters",
            "replay",
            "executionMode",
            "callers",
            "structuredOutputSchema",
            "outputLimits",
            "run",
        ]
        .contains(&key.as_str())
        {
            return Err(Problem::NotYet(format!("tool field {key} is not mapped")));
        }
    }
    let name = spec["name"].as_str().unwrap_or_default().to_owned();
    let run: Arc<Vec<Value>> = Arc::new(spec["run"].as_array().cloned().unwrap_or_default());
    let signals = signals.clone();
    let gates = gates.clone();
    let tool_name = name.clone();
    Ok(define_tool(ToolRegistration {
        description: spec["description"]
            .as_str()
            .map_or_else(|| format!("The {name} tool"), str::to_owned),
        parameters: match &spec["parameters"] {
            Value::Null => {
                json!({ "type": "object", "properties": {}, "additionalProperties": true })
            }
            parameters => parameters.clone(),
        },
        name,
        constrained_sampling: None,
        replay: field(spec, "replay")?,
        execution_mode: field(spec, "executionMode")?,
        prepare_arguments: None,
        structured_output_schema: field(spec, "structuredOutputSchema")?,
        callers: field(spec, "callers")?,
        deferred: false,
        output_limits: field(spec, "outputLimits")?,
        execute: Arc::new(move |args, api, context| {
            let run = run.clone();
            let signals = signals.clone();
            let gates = gates.clone();
            let name = tool_name.clone();
            async move { execute(&name, &run, &signals, &gates, args, api, context).await }.boxed()
        }),
        cancel: None,
    }))
}

/// `execute` of `buildTool` in the runner.
async fn execute(
    name: &str,
    run: &[Value],
    signals: &[(String, SignalToken<JsonValue>)],
    gates: &Gates,
    args: JsonValue,
    api: Arc<dyn ToolExecutionApi>,
    context: Context,
) -> Result<ToolReturn, AbortReason> {
    let mut lines: Vec<String> = vec![format!("{name} {}", pi_js::stringify(&args))];
    let checkpoint = api.checkpoint();
    let start = checkpoint
        .as_ref()
        .and_then(|checkpoint| checkpoint["next"].as_u64())
        .unwrap_or(0) as usize;
    if let Some(saved) = checkpoint
        .as_ref()
        .and_then(|checkpoint| checkpoint["lines"].as_array())
    {
        lines = saved
            .iter()
            .map(|line| line.as_str().unwrap_or_default().to_owned())
            .collect();
    }
    let thrown = |message: String| AbortReason::error(ThrownError(message));
    for (index, action) in run.iter().enumerate().skip(start) {
        if let Some(output) = action.get("output") {
            api.output(OutputChunk::Text(output.as_str().unwrap_or_default()), None)?;
        } else if let Some(details) = action.get("details") {
            api.details(details.clone(), &context).await?;
        } else if let Some(diagnostic) = action.get("diagnostic") {
            let diagnostic: ToolDiagnostic = serde_json::from_value(diagnostic.clone())
                .map_err(|error| thrown(format!("diagnostic: {error}")))?;
            api.diagnostic(diagnostic)?;
        } else if let Some(call) = action.get("call") {
            let calls: Vec<Value> = match call {
                Value::Array(calls) => calls.clone(),
                call => vec![call.clone()],
            };
            let results = futures::future::join_all(calls.iter().map(|call| {
                let options = call["key"].as_str().map(|key| ExecuteToolOptions {
                    key: Some(key.to_owned()),
                    progress: None,
                });
                let args = match &call["args"] {
                    Value::Null => json!({}),
                    args => args.clone(),
                };
                let api = api.clone();
                let context = context.clone();
                let name = call["name"].as_str().unwrap_or_default().to_owned();
                async move { api.execute_tool(&name, args, &context, options).await }
            }))
            .await;
            for result in results {
                let result = result?;
                lines.push(format!(
                    "nested {} {}",
                    pi_js::stringify(result.structured_output.as_ref().unwrap_or(&Value::Null)),
                    result.is_error
                ));
            }
        } else if let Some(sleep) = action.get("sleep") {
            return Ok(ToolReturn::park(ToolPark::Sleep {
                until: Some(api.now()? + sleep.as_f64().unwrap_or(0.0)),
                signals: None,
                checkpoint: Some(json!({ "next": index + 1, "lines": lines }).into()),
            }));
        } else if let Some(wait) = action.get("waitSignal") {
            let signal_name = wait["name"].as_str().unwrap_or_default();
            let key = wait["key"].as_str().unwrap_or_default();
            let token = signals
                .iter()
                .find(|(other, _)| other == signal_name)
                .map(|(_, token)| token)
                .ok_or_else(|| thrown(format!("no signal {signal_name}")))?;
            match api.read_signal(token, key, &context).await? {
                None => {
                    let until = match wait["timeoutMs"].as_f64() {
                        Some(timeout) => Some(api.now()? + timeout),
                        None => None,
                    };
                    return Ok(ToolReturn::park(ToolPark::Sleep {
                        signals: Some(vec![
                            token.key(key).map_err(|error| thrown(error.to_string()))?,
                        ]),
                        until,
                        checkpoint: Some(json!({ "next": index, "lines": lines }).into()),
                    }));
                }
                Some(state) => lines.push(format!(
                    "signal {}",
                    pi_js::stringify(&serde_json::to_value(&state).unwrap_or(Value::Null))
                )),
            }
        } else if let Some(gate) = action.get("gate") {
            gates
                .wait(gate.as_str().unwrap_or_default(), &context)
                .await?;
        } else if let Some(message) = action.get("throw") {
            return Err(thrown(message.as_str().unwrap_or_default().to_owned()));
        } else if let Some(result) = action.get("return") {
            let result: ToolExecutionResult = serde_json::from_value(result.clone())
                .map_err(|error| thrown(format!("return: {error}")))?;
            return Ok(ToolReturn::Result(result));
        } else {
            return Err(thrown(format!("unknown tool action {action}")));
        }
    }
    let text: TextOrImageContent =
        serde_json::from_value(json!({ "type": "text", "text": lines.join("\n") }))
            .map_err(|error| thrown(error.to_string()))?;
    Ok(ToolReturn::Result(ToolExecutionResult {
        output: Some(vec![text].into()),
        ..ToolExecutionResult::default()
    }))
}

// ---------------------------------------------------------------------------------------------------------------------
// MCP servers

/// `connectMcpServer` of the runner: a server on an in-memory transport that answers `initialize` with its
/// `instructions` and the tools capability, `tools/list` with its tools, and `tools/call` with the tool's `result`, its
/// `error` as a JSON-RPC error, or else one text block `<tool name> <arguments JSON>`. A tool with a `gate` answers a
/// call only once that gate is open. Every message the server receives goes to `mcp.jsonl`. The client has the options
/// of the app's McpServer.
async fn connect_mcp_server(
    spec: &Value,
    state: &Arc<RunState>,
) -> Result<Arc<McpClient>, Problem> {
    let pair = create_in_memory_transport_pair();
    let server = Arc::downgrade(&pair.server);
    let spec_for_server = spec.clone();
    let run = state.clone();
    let _ = pair
        .server
        .on_message(Arc::new(move |message: JsonRpcMessage| {
            let message = serde_json::to_value(&message).unwrap_or(Value::Null);
            run.mcp
                .lock()
                .push(json!({ "server": spec_for_server["name"], "message": message }));
            let (Some(id), Some(method)) = (message.get("id"), message["method"].as_str()) else {
                return;
            };
            let response = match answer_mcp_request(&spec_for_server, method, &message["params"]) {
                Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                Err(error) => json!({ "jsonrpc": "2.0", "id": id, "error": error }),
            };
            let Ok(response) = parse_json_rpc_message(&response) else {
                return;
            };
            let gate = (method == "tools/call")
                .then(|| {
                    spec_for_server["tools"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|tool| tool["name"] == message["params"]["name"])
                        .and_then(|tool| tool["gate"].as_str())
                })
                .flatten();
            let server = server.clone();
            let send = move || {
                if let Some(server) = server.upgrade() {
                    // The in-memory transport's `send` never waits: it queues the message for the peer's delivery task.
                    let _ = server
                        .send(&response, McpTransportSendOptions::default())
                        .now_or_never();
                }
            };
            match gate {
                None => send(),
                Some(gate) => {
                    let gate = gate.to_owned();
                    let gates = run.gates.clone();
                    tokio::spawn(async move {
                        gates.opened(&gate).await;
                        send();
                    });
                }
            }
        }));
    pair.server
        .start()
        .await
        .map_err(|error| failed(format!("mcp server start: {error}")))?;
    // The app's request timeout: the server entry's `timeoutMs`, 60 s unless the config sets `timeout`
    // (server/src/mcp/config.ts).
    let mut options = McpClientOptions::new("agent-app", "1.0.0");
    options.request_timeout_ms = Some(MCP_REQUEST_TIMEOUT_MS);
    let client = Arc::new(McpClient::new(options));
    client
        .connect(pair.client.clone())
        .await
        .map_err(|error| failed(format!("mcp connect: {error}")))?;
    Ok(client)
}

/// `MCP_REQUEST_TIMEOUT_MS` of the runner: the app's `DEFAULT_TIMEOUT_SECONDS` (60) of ~/code/agent
/// server/src/mcp/config.ts, in ms.
const MCP_REQUEST_TIMEOUT_MS: f64 = 60_000.0;

/// The answer of the runner's MCP server to one request: its result, or the JSON-RPC error object.
fn answer_mcp_request(spec: &Value, method: &str, params: &Value) -> Result<Value, Value> {
    let error = |code: i64, message: String| json!({ "code": code, "message": message });
    let tools = spec["tools"].as_array().cloned().unwrap_or_default();
    match method {
        "initialize" => {
            let mut result = json!({
                "protocolVersion": LATEST_PROTOCOL_VERSION,
                "capabilities": { "tools": {} },
                "serverInfo": { "name": spec["name"], "version": "1.0.0" },
            });
            if let Some(instructions) = spec.get("instructions") {
                result["instructions"] = instructions.clone();
            }
            Ok(result)
        }
        "tools/list" => {
            let listed: Vec<Value> = tools
                .iter()
                .map(|tool| {
                    let mut tool = tool.clone();
                    if let Some(object) = tool.as_object_mut() {
                        object.remove("result");
                        object.remove("error");
                        object.remove("gate");
                    }
                    tool
                })
                .collect();
            Ok(json!({ "tools": listed }))
        }
        "tools/call" => {
            let name = params["name"].as_str().unwrap_or_default();
            let Some(tool) = tools.iter().find(|tool| tool["name"] == name) else {
                return Err(error(-32602, format!("Unknown tool: {name}")));
            };
            if let Some(failure) = tool.get("error") {
                let mut object = error(
                    failure["code"].as_i64().unwrap_or(-32603),
                    failure["message"].as_str().unwrap_or_default().to_owned(),
                );
                if let Some(data) = failure.get("data") {
                    object["data"] = data.clone();
                }
                return Err(object);
            }
            if let Some(result) = tool.get("result") {
                return Ok(result.clone());
            }
            let args = match &params["arguments"] {
                Value::Null => json!({}),
                args => args.clone(),
            };
            Ok(json!({
                "content": [{ "type": "text", "text": format!("{name} {}", pi_js::stringify(&args)) }],
            }))
        }
        _ => Err(error(-32601, format!("Method not found: {method}"))),
    }
}

/// `mcpServerTools` of the runner, `#open` of the app's McpServer: the tools, when the server has the tools
/// capability.
async fn mcp_server_tools(client: &McpClient) -> Result<Vec<McpTool>, Problem> {
    let has_tools = client
        .server_capabilities()
        .is_some_and(|capabilities| capabilities.0.contains_key("tools"));
    if !has_tools {
        return Ok(Vec::new());
    }
    client
        .list_tools(McpRequestOptions::default())
        .await
        .map_err(|error| failed(format!("mcp tools/list: {error}")))
}

/// `mcpServerExtension` of the runner, `serverExtension` of the app's McpServers (~/code/agent
/// server/src/mcp/servers.ts): one `exposure` for the whole server, `direct` (the default), `codemode` or `deferred`,
/// the latter two deferred.
fn mcp_server_extension(spec: &Value, client: &Arc<McpClient>, tools: Vec<McpTool>) -> Extension {
    let server_name = spec["name"].as_str().unwrap_or_default();
    let namespace = mcp_namespace(server_name);
    let deferred = matches!(spec["exposure"].as_str(), Some("codemode" | "deferred"));
    let instructions = client
        .instructions()
        .map(|instructions| pi_js::trim(&instructions).to_owned())
        .filter(|instructions| !instructions.is_empty());
    let summary = mcp_server_summary(spec["description"].as_str(), instructions.as_deref());
    let mut taken: Vec<String> = Vec::new();
    let mut registrations = Vec::new();
    for tool in tools {
        let name = {
            let is_taken = |candidate: &str| taken.iter().any(|name| name == candidate);
            create_mcp_tool_name(server_name, tool.name(), Some(&is_taken))
        };
        taken.push(name.clone());
        let read_only = tool
            .annotations()
            .is_some_and(|annotations| annotations.read_only_hint == Some(true));
        let client = client.clone();
        let tool_name = tool.name().to_owned();
        registrations.push(define_tool(ToolRegistration {
            name,
            description: tool
                .description()
                .or(tool.title())
                .unwrap_or(tool.name())
                .to_owned(),
            parameters: Value::Object(normalize_mcp_input_schema(tool.input_schema())),
            constrained_sampling: None,
            replay: Some(if read_only {
                ToolReplay::Safe
            } else {
                ToolReplay::Unsafe
            }),
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            callers: None,
            deferred,
            output_limits: None,
            execute: Arc::new(move |args, _api, context| {
                let client = client.clone();
                let tool_name = tool_name.clone();
                async move {
                    let options = McpRequestOptions {
                        signal: context.abort_signal().cloned(),
                        ..McpRequestOptions::default()
                    };
                    let result = client
                        .call_tool(&tool_name, args.as_object().cloned(), options)
                        .await
                        .map_err(AbortReason::error)?;
                    let output: Vec<TextOrImageContent> =
                        serde_json::to_value(to_llm_content(&result))
                            .and_then(serde_json::from_value)
                            .map_err(|error| AbortReason::error(ThrownError(error.to_string())))?;
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(Arc::new(output)),
                        is_error: Some(result.as_json().get("isError") == Some(&json!(true))),
                        ..ToolExecutionResult::default()
                    }))
                }
                .boxed()
            }),
            cancel: None,
        }));
    }
    let mut extension = Extension::new(namespace.clone());
    extension.namespace = Some(ToolNamespace {
        description: if summary.is_empty() {
            format!("The MCP server {server_name}")
        } else {
            summary
        },
        name: namespace,
        instructions,
    });
    extension.tools = Some(registrations);
    define_extension(extension)
}

// ---------------------------------------------------------------------------------------------------------------------
// Storage

/// `recordingStorage` of the runner: counts stored batches, crashes after `crash.afterCommit`, and counts the calls in
/// flight for the idle check.
struct RecordingStorage {
    inner: pi_durable::storage::sqlite::SqliteStorage,
    own: Arc<Own>,
    run: Arc<RunState>,
}

/// Counts one Storage call in flight while it lives.
struct InFlight(Arc<RunState>);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

impl RecordingStorage {
    fn enter(&self) -> Result<InFlight, AbortReason> {
        if self.own.dead.load(Ordering::SeqCst) {
            return Err(crash_error());
        }
        if let Some(core) = CoreHandle::current() {
            *self.run.core.lock() = Some(core);
        }
        self.run.in_flight.fetch_add(1, Ordering::SeqCst);
        self.run.started.fetch_add(1, Ordering::SeqCst);
        Ok(InFlight(self.run.clone()))
    }
}

#[async_trait]
impl Storage for RecordingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let guard = self.enter()?;
        let call = self.run.commit_calls.fetch_add(1, Ordering::SeqCst);
        let limit = match self.own.crash_at {
            Some(crash_at) => crash_at.saturating_sub(self.run.stored()),
            None => usize::MAX,
        };
        let allowed = &batches[..batches.len().min(limit)];
        let writes: Vec<Value> = allowed
            .iter()
            .map(|batch| serde_json::to_value(batch).unwrap_or(Value::Null))
            .collect();
        let mut result = CommitResult::Stored { stored: 0 };
        if !allowed.is_empty() {
            let run = self.run.clone();
            result = self
                .inner
                .commit(
                    allowed,
                    &mut |index, seq| {
                        run.commits.lock().push(json!({
                            "call": call,
                            "seq": seq.0,
                            "writes": writes[index],
                        }));
                        receive(index, seq);
                    },
                    context,
                )
                .returned()
                .await?;
        }
        drop(guard);
        if let Some(crash_at) = self.own.crash_at
            && self.run.stored() >= crash_at
        {
            self.own.dead.store(true, Ordering::SeqCst);
            self.run.crashed.store(true, Ordering::SeqCst);
            *self.run.crash_step.lock() = *self.run.step.lock();
            *self.run.crash_released.lock() = self.run.gates.released.lock().clone();
            self.run
                .push(json!({ "type": "crash", "afterCommit": crash_at }));
            return Err(crash_error());
        }
        Ok(result)
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        let _guard = self.enter()?;
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.conversation(id, context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        let _guard = self.enter()?;
        self.inner
            .scan_conversations(query, limit, cursor, context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.entry(id, context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.entry_in(conversation_id, id, context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        let _guard = self.enter()?;
        self.inner
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.scan_entries(query, limit, cursor, context).await
    }

    async fn task(&self, id: TaskId, context: &Context) -> Result<Option<TaskRecord>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.task(id, context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.scan_tasks(query, limit, cursor, context).await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.submission(id, context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        let _guard = self.enter()?;
        self.inner
            .scan_submissions(query, limit, cursor, context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        let _guard = self.enter()?;
        self.inner
            .submission_by_request(conversation_id, request_id, context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.find_document(address, at, context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        let _guard = self.enter()?;
        self.inner.document(id, at, context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        let _guard = self.enter()?;
        self.inner
            .scan_documents(query, limit, cursor, context)
            .await
    }

    async fn close(&self, context: &Context) -> Result<(), AbortReason> {
        self.inner.close(context).await
    }
}
