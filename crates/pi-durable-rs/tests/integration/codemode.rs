use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs::codemode::codemode::{
    CODEMODE_JOURNAL_DOC, CODEMODE_RUN_DOC, CodemodeGlobal, CodemodeSandboxStart,
    CodemodeToolOptions, create_codemode_tool,
};
use pi_durable_rs::documents::AnyDocToken;
use pi_durable_rs::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
use pi_durable_rs::env::{
    BinaryReader, CreateDirOptions, CreateTempFileOptions, DirReader, ExecCommand, ExecutionEnv,
    ExecutionError, FileContent, FileError, FileErrorCode, FileInfo, FileListing, FileSystem,
    FileWatcher, ListFilesOptions, OnFileChange, OpenBinaryReaderOptions, ReadTextLinesOptions,
    RemoveOptions, Shell, ShellExecOptions, ShellExecResult, TextLineReader, WatchTarget,
};
use pi_durable_rs::harness::define::{define_extension, define_tool};
use pi_durable_rs::harness::harness::harness_impl;
use pi_durable_rs::harness::tool::TOOL_TASK;
use pi_durable_rs::harness::types::{
    Conversation, ConversationCreateOptions, Extension, Harness, SubmissionDraft,
    TaskInspectionState, ToolDiagnostic, ToolDiagnosticSeverity, ToolExecutionResult, ToolHooks,
    ToolNamespace, ToolOutputLimits, ToolRegistration, ToolReplay, ToolReturn,
};
use pi_durable_rs::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable_rs::tools::edit::create_edit_tool;
use pi_durable_rs::tools::read::create_read_tool;
use pi_durable_rs::tools::write::create_write_tool;
use pi_durable_rs::types::{
    ConversationOwnership, DocArgs, Session, TaskId, TaskQuery, TaskRecord, Tx,
};
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_durable_rs_ai::types::{StopReason, TextContent, TextOrImageContent};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::Draft;
use pi_durable_rs_codemode::{
    CodemodeRun, CodemodeRunOptions, CodemodeSandbox, CodemodeSandboxBaseOptions,
    CodemodeSandboxError, CodemodeSandboxOptions,
};
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::{Property, bool as bool_, num, obj, opt, str};
use serde_json::{Map, Value, json};
use tempfile::TempDir;

use crate::chat_support::{
    ChatEnv, ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, wait_for,
};
use crate::harness_support::{add_hooks, add_tool};
use crate::session_support::{
    ControlledStorage, Publications, assert_match_object, context, plain_error,
};
use crate::task_support::{Deferred, Promise, aborted, deferred, eventually};

/// A tool's `execute`.
type Execute = pi_durable_rs::harness::types::ToolExecute;

fn parameters() -> Value {
    obj([("text", opt(str()).into()), ("id", opt(num()).into())]).into_value()
}

fn tool(name: &str, execute: Execute, replay: ToolReplay) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: parameters(),
        constrained_sampling: None,
        namespace: None,
        replay: Some(replay),
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        subject: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute,
        cancel: None,
    })
}

/// A result with one text item.
fn text_result(text: impl Into<String>) -> ToolExecutionResult {
    ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(text.into()))].into()),
        ..ToolExecutionResult::default()
    }
}

/// An `execute` returning `result`.
fn returning(result: ToolExecutionResult) -> Execute {
    Arc::new(move |_, _, _| {
        let result = result.clone();
        async move { Ok(ToolReturn::Result(result)) }.boxed()
    })
}

/// `${value ?? ""}` of a number argument, as JavaScript prints it.
fn number_text(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_f64)
        .map_or_else(String::new, |number| {
            pi_durable_rs_js::stringify(&json!(number))
        })
}

fn done() -> FauxResponseStep {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

fn script(code: &str) -> FauxResponseStep {
    let mut args = Map::new();
    args.insert("code".to_owned(), json!(code));
    faux_assistant_message(
        faux_tool_call(
            "codemode",
            args,
            FauxToolCallOptions {
                id: Some("s1".to_owned()),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
    .into()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

/// A directory for one SQLite database, removed when the returned guard drops, and the database's path.
fn sqlite_path() -> (TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-codemode-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

async fn sqlite(path: &Path) -> Arc<dyn pi_durable_rs::types::Storage> {
    Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .unwrap(),
    )
}

/// What runs for each VM a [`CountingSandbox`] starts.
type OnStart = Arc<dyn Fn(Arc<dyn CodemodeRun>) + Send + Sync>;

/// A sandbox that counts the VMs it starts (`vm.starts`) and hands each run to `on_start`. With a `clock`, the VMs'
/// timeouts run on it instead of on tokio's timer.
pub struct CountingSandbox {
    pub sandbox: CodemodeSandbox,
    pub starts: AtomicUsize,
    pub on_start: Mutex<Option<OnStart>>,
    pub clock: Mutex<Option<Arc<ManualClock>>>,
}

impl CodemodeSandboxStart for CountingSandbox {
    fn start(
        &self,
        code: &str,
        mut options: CodemodeRunOptions,
    ) -> Result<Arc<dyn CodemodeRun>, CodemodeSandboxError> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        let clock = self.clock.lock().clone();
        let timeout_ms = match &clock {
            Some(_) => options.timeout_ms.take(),
            None => None,
        };
        let run = CodemodeSandboxStart::start(&self.sandbox, code, options)?;
        if let (Some(clock), Some(timeout_ms)) = (clock, timeout_ms) {
            clock.arm(timeout_ms, run.clone());
        }
        let on_start = self.on_start.lock().clone();
        if let Some(on_start) = on_start {
            on_start(run.clone());
        }
        Ok(run)
    }
}

/// A clock the test sets: the Harness clock of a test that installs it with `ChatSetup::set_now`, and the timer of the
/// VMs a [`CountingSandbox`] with it starts. It moves only when the test advances it.
pub struct ManualClock {
    now: Mutex<f64>,
    /// When each VM's timeout comes due, and its run.
    timeouts: Mutex<Vec<(f64, Arc<dyn CodemodeRun>)>>,
}

impl ManualClock {
    pub fn new(now: f64) -> Arc<Self> {
        Arc::new(Self {
            now: Mutex::new(now),
            timeouts: Mutex::default(),
        })
    }

    pub fn now(&self) -> f64 {
        *self.now.lock()
    }

    fn arm(&self, timeout_ms: f64, run: Arc<dyn CodemodeRun>) {
        let due = self.now() + timeout_ms;
        self.timeouts.lock().push((due, run));
    }

    /// Move the clock `ms` forward. A VM timeout it passes must find its run finished: the tests that use the clock
    /// end each run before they move it, and a VM's own timeout cannot be fired from outside the VM.
    pub fn advance(&self, ms: f64) {
        let now = {
            let mut now = self.now.lock();
            *now += ms;
            *now
        };
        for (due, run) in self.timeouts.lock().iter() {
            assert!(
                *due > now || run.finished(),
                "a VM timeout came due at {due} while its run was live"
            );
        }
    }
}

fn sandbox() -> CodemodeSandbox {
    CodemodeSandbox::new(CodemodeSandboxOptions {
        base: CodemodeSandboxBaseOptions {
            memory_limit_bytes: Some(64 * 1024 * 1024),
            ..CodemodeSandboxBaseOptions::default()
        },
        ..CodemodeSandboxOptions::default()
    })
    .unwrap()
}

/// A tool that blocks while `block` is set until its call is aborted.
#[derive(Default)]
pub struct Blocking {
    pub block: AtomicBool,
    pub reached: Mutex<Option<Deferred>>,
    pub runs: AtomicUsize,
}

impl Blocking {
    fn new() -> Arc<Self> {
        let blocking = Self::default();
        blocking.block.store(true, Ordering::SeqCst);
        *blocking.reached.lock() = Some(deferred());
        Arc::new(blocking)
    }

    fn set_block(&self, block: bool) {
        self.block.store(block, Ordering::SeqCst);
    }

    fn reached(&self) -> Deferred {
        self.reached.lock().clone().unwrap()
    }

    /// `holds.reached = deferred()`.
    fn reset_reached(&self) {
        *self.reached.lock() = Some(deferred());
    }

    async fn wait_reached(&self) {
        self.reached().promise.await.unwrap();
    }

    fn runs(&self) -> usize {
        self.runs.load(Ordering::SeqCst)
    }

    /// Count the run and block while `block` is set.
    async fn run(&self, call_context: &Context) -> Result<(), AbortReason> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        if self.block.load(Ordering::SeqCst) {
            self.reached().resolve(());
            aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
        }
        Ok(())
    }
}

/// `slow`'s gates.
#[derive(Default)]
pub struct Slows {
    gates: Mutex<HashMap<u64, Deferred>>,
    done: Mutex<HashMap<u64, Deferred>>,
    pub finished: Mutex<Vec<u64>>,
}

impl Slows {
    fn once(map: &Mutex<HashMap<u64, Deferred>>, id: u64) -> Deferred {
        map.lock().entry(id).or_insert_with(deferred).clone()
    }

    fn gate(&self, id: u64) -> Deferred {
        Self::once(&self.gates, id)
    }

    fn release(&self, id: u64) {
        self.gate(id).resolve(());
    }

    /// Resolves once call `id` has finished.
    fn finished_call(&self, id: u64) -> Promise<()> {
        Self::once(&self.done, id).promise
    }
}

/// A chat with the code mode tool and test tools:
/// - `echo` returns `echo <text>` and counts its runs by text;
/// - `hold` (replay-safe) waits for `holds.gate` while `holds.block` is set, then returns `held <id>`;
/// - `slow` returns `slow <id>` once `slows.release(id)` was called.
pub struct CodemodeChat {
    pub setup: ChatSetup,
    pub sandbox: Arc<CountingSandbox>,
    pub echo: Arc<Mutex<IndexMap<String, usize>>>,
    pub holds: Arc<Blocking>,
    pub pauses: Arc<Blocking>,
    pub slows: Arc<Slows>,
}

impl CodemodeChat {
    fn starts(&self) -> usize {
        self.sandbox.starts.load(Ordering::SeqCst)
    }

    fn echo_counts(&self) -> Value {
        Value::Object(
            self.echo
                .lock()
                .iter()
                .map(|(text, count)| (text.clone(), json!(count)))
                .collect(),
        )
    }
}

fn codemode_chat(globals: Vec<CodemodeGlobal>) -> CodemodeChat {
    codemode_chat_with(globals, None)
}

/// `codemode_chat()` with the code mode tool's default token budget.
fn codemode_chat_with(
    globals: Vec<CodemodeGlobal>,
    max_output_tokens: Option<u64>,
) -> CodemodeChat {
    let setup = chat_setup(RegisterFauxProviderOptions::default());
    let sandbox = Arc::new(CountingSandbox {
        sandbox: sandbox(),
        starts: AtomicUsize::new(0),
        on_start: Mutex::new(None),
        clock: Mutex::new(None),
    });
    let mut options = CodemodeToolOptions::new(sandbox.clone());
    options.globals = Some(globals);
    options.max_output_tokens = max_output_tokens;
    add_tool(&setup.registry, create_codemode_tool(options), None);
    let echo: Arc<Mutex<IndexMap<String, usize>>> = Arc::default();
    let counts = echo.clone();
    add_tool(
        &setup.registry,
        tool(
            "echo",
            Arc::new(move |args, _, _| {
                let text = args
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                *counts.lock().entry(text.clone()).or_insert(0) += 1;
                async move { Ok(ToolReturn::Result(text_result(format!("echo {text}")))) }.boxed()
            }),
            ToolReplay::Unsafe,
        ),
        None,
    );
    let holds = Blocking::new();
    let kept = holds.clone();
    add_tool(
        &setup.registry,
        tool(
            "hold",
            Arc::new(move |args, _, call_context| {
                let holds = kept.clone();
                async move {
                    holds.run(&call_context).await?;
                    Ok(ToolReturn::Result(text_result(format!(
                        "held {}",
                        number_text(args.get("id"))
                    ))))
                }
                .boxed()
            }),
            ToolReplay::Safe,
        ),
        None,
    );
    let pauses = Blocking::new();
    let kept = pauses.clone();
    add_tool(
        &setup.registry,
        tool(
            "pause",
            Arc::new(move |_, _, call_context| {
                let pauses = kept.clone();
                async move {
                    pauses.run(&call_context).await?;
                    Ok(ToolReturn::Result(text_result("paused")))
                }
                .boxed()
            }),
            ToolReplay::Safe,
        ),
        None,
    );
    let slows: Arc<Slows> = Arc::default();
    let kept = slows.clone();
    add_tool(
        &setup.registry,
        tool(
            "slow",
            Arc::new(move |args, _, _| {
                let slows = kept.clone();
                async move {
                    let id = args.get("id").and_then(Value::as_f64);
                    let key = id.unwrap_or(0.0) as u64;
                    slows.gate(key).promise.await?;
                    slows.finished.lock().push(key);
                    Slows::once(&slows.done, key).resolve(());
                    let shown = id.map_or_else(
                        || "undefined".to_owned(),
                        |id| number_text(Some(&json!(id))),
                    );
                    Ok(ToolReturn::Result(text_result(format!("slow {shown}"))))
                }
                .boxed()
            }),
            ToolReplay::Unsafe,
        ),
        None,
    );
    CodemodeChat {
        setup,
        sandbox,
        echo,
        holds,
        pauses,
        slows,
    }
}

/// A global named `name` running `execute`.
fn global<F>(name: &str, execute: F) -> CodemodeGlobal
where
    F: Fn(Context) -> BoxFuture<'static, Result<Option<Value>, AbortReason>>
        + Send
        + Sync
        + 'static,
{
    CodemodeGlobal {
        name: name.to_owned(),
        spread: None,
        execute: Arc::new(move |_args, _api, call_context| execute(call_context)),
    }
}

/// `harness.commit(change, context)`.
async fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> T {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
        .await
        .unwrap()
}

async fn tool_tasks(harness: &dyn Harness) -> Vec<TaskRecord> {
    harness_commit(harness, |tx| {
        async move {
            let query = TaskQuery {
                kind: Some(TOOL_TASK.definition.name.clone()),
                ..TaskQuery::default()
            };
            Ok(tx.scan_tasks(query, 100, None).await?.items)
        }
        .boxed()
    })
    .await
}

async fn script_task(harness: &dyn Harness) -> TaskId {
    tool_tasks(harness)
        .await
        .into_iter()
        .find(|task| task.input["kind"] == "model")
        .unwrap()
        .id
}

async fn nested_count(harness: &dyn Harness) -> usize {
    tool_tasks(harness)
        .await
        .iter()
        .filter(|task| task.input["kind"] == "nested")
        .count()
}

/// Edit the document of `token` owned by `task` in one commit.
async fn edit(
    harness: &dyn Harness,
    token: AnyDocToken,
    task: TaskId,
    change: impl FnOnce(&Draft) -> Result<(), pi_durable_rs_chord::json::TypeError> + Send + 'static,
) {
    harness_commit(harness, move |tx| {
        async move {
            let draft = tx.doc(&token, DocArgs::owned(task), None).await?;
            change(&draft).map_err(AbortReason::error)
        }
        .boxed()
    })
    .await;
}

/// The JSON of the document of `token` owned by `task`.
async fn snapshot(harness: &dyn Harness, token: AnyDocToken, task: TaskId) -> Option<Value> {
    harness
        .snapshot(&token, DocArgs::owned(task), &context())
        .await
        .unwrap()
        .map(|value| value.to_value())
}

/// The journal's `entries[0].issuedAfter`, or its `firstIssued`.
async fn journal_field(harness: &dyn Harness, task: TaskId, pointer: &str) -> Option<Value> {
    snapshot(harness, CODEMODE_JOURNAL_DOC.erased(), task)
        .await
        .and_then(|journal| journal.pointer(pointer).cloned())
}

static HEADER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"^Script (completed|failed)\nWall time [\d.]+ seconds\nOutput:\n").unwrap()
});

/// The code mode call's result text.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultText {
    pub text: String,
    pub is_error: bool,
}

fn result_text_of(text: &str, is_error: bool) -> ResultText {
    ResultText {
        text: text.to_owned(),
        is_error,
    }
}

/// The model message of the first tool result entry, as JSON.
async fn tool_result_message(root: &dyn Conversation) -> Value {
    let entries = all_entries(root, None).await.unwrap();
    let entry = entries
        .iter()
        .find(|candidate| candidate.kind == "pi.tool-result")
        .expect("a tool result");
    serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap()
}

/// The code mode call's result text, without the "Script completed" header and its wall time, which tests of it
/// check themselves.
async fn result_text(root: &dyn Conversation) -> ResultText {
    let message = tool_result_message(root).await;
    if message["role"] != "toolResult" {
        return result_text_of("", false);
    }
    let text: String = message["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            if item["type"] == "text" {
                item["text"].as_str().unwrap_or("")
            } else {
                ""
            }
        })
        .collect();
    ResultText {
        text: HEADER.replace(&text, "").into_owned(),
        is_error: message["isError"] == json!(true),
    }
}

/// A step `restart()` runs with the open Harness and the code mode call's task.
type Step = Box<dyn FnOnce(Arc<dyn Harness>, TaskId) -> BoxFuture<'static, ()> + Send>;

fn step<F, Fut>(f: F) -> Option<Step>
where
    F: FnOnce(Arc<dyn Harness>, TaskId) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    Some(Box::new(move |harness, task| f(harness, task).boxed()))
}

/// What `restart()` opened last, and the call's result.
pub struct Restarted {
    pub harness: Arc<dyn Harness>,
    pub root: Arc<dyn Conversation>,
    pub result: ResultText,
    _directory: TempDir,
}

/// Wait until the code mode call's journal entry 0 has `issuedAfter` 2.
fn acknowledged(pointer: &'static str, value: u64) -> Option<Step> {
    step(move |harness, task| async move {
        wait_for(
            || {
                let harness = harness.clone();
                async move { journal_field(harness.as_ref(), task, pointer).await == Some(json!(value)) }.boxed()
            },
            None,
        )
        .await;
    })
}

/// Run `code` until `holds.reached`, close the Harness (a restart), let `between` change the stored state, then reopen
/// with `hold` no longer blocking and wait for the answer.
async fn restart(
    chat: &CodemodeChat,
    code: &str,
    between: Option<Step>,
    before_close: Option<Step>,
) -> Restarted {
    let (directory, path) = sqlite_path();
    chat.setup.faux.set_responses(vec![script(code), done()]);
    let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
        .await
        .unwrap();
    let id = opened
        .root
        .submit(input("go"), &context())
        .await
        .unwrap()
        .id();
    chat.holds.wait_reached().await;
    if let Some(before_close) = before_close {
        let task = script_task(opened.harness.as_ref()).await;
        before_close(opened.harness.clone(), task).await;
    }
    opened.harness.close(&context()).await.unwrap();
    chat.holds.set_block(false);
    let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
        .await
        .unwrap();
    if let Some(between) = between {
        let task = script_task(opened.harness.as_ref()).await;
        between(opened.harness.clone(), task).await;
    }
    opened.harness.resume().unwrap();
    let settled = opened
        .harness
        .submission(id, &context())
        .await
        .unwrap()
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(&settled).unwrap()["status"], "done");
    let result = result_text(opened.root.as_ref()).await;
    Restarted {
        harness: opened.harness,
        root: opened.root,
        result,
        _directory: directory,
    }
}

/// Submit `content` and wait for its answer.
async fn submit_and_wait(root: &dyn Conversation, content: &str) {
    root.submit(input(content), &context())
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
}

/// Open a chat over a new SQLite database; the guard keeps its directory.
async fn open_sqlite_chat(chat: &CodemodeChat, options: OpenChatOptions) -> (OpenedChat, TempDir) {
    let (directory, path) = sqlite_path();
    (
        open_chat(sqlite(&path).await, &chat.setup, options)
            .await
            .unwrap(),
        directory,
    )
}

/// A hook of [`HookedEnv`] after a `writeFile` that succeeded: the path written and the call's context. An error fails
/// the write.
pub type AfterWrite =
    Arc<dyn Fn(String, Context) -> BoxFuture<'static, Result<(), FileError>> + Send + Sync>;
/// A hook of [`HookedEnv`] before `createTempDir`. The hook cannot fail.
pub type BeforeTempDir = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// A Node environment that runs `after_write` after each `writeFile` and `before_temp_dir` before each
/// `createTempDir`, delegating everything to `inner`. With `temp_dir`, `createTempDir` answers it instead.
pub struct HookedEnv {
    pub inner: NodeExecutionEnv,
    pub after_write: Option<AfterWrite>,
    pub before_temp_dir: Option<BeforeTempDir>,
    pub temp_dir: Option<String>,
}

impl HookedEnv {
    pub fn new(cwd: &Path) -> Self {
        Self {
            inner: node_env(cwd),
            after_write: None,
            before_temp_dir: None,
            temp_dir: None,
        }
    }
}

pub fn node_env(cwd: &Path) -> NodeExecutionEnv {
    NodeExecutionEnv::new(NodeExecutionEnvOptions {
        cwd: cwd.to_string_lossy().into_owned(),
        shell_path: None,
        shell_env: None,
        watch: None,
    })
}

#[async_trait]
impl FileSystem for HookedEnv {
    fn id(&self) -> &str {
        self.inner.id()
    }
    fn cwd(&self) -> &str {
        self.inner.cwd()
    }
    async fn absolute_path(&self, path: &str, context: &Context) -> Result<String, FileError> {
        self.inner.absolute_path(path, context).await
    }
    async fn join_path(&self, parts: &[&str], context: &Context) -> Result<String, FileError> {
        self.inner.join_path(parts, context).await
    }
    async fn read_text_file(&self, path: &str, context: &Context) -> Result<String, FileError> {
        self.inner.read_text_file(path, context).await
    }
    async fn open_text_line_reader(
        &self,
        path: &str,
        context: &Context,
    ) -> Result<Box<dyn TextLineReader>, FileError> {
        self.inner.open_text_line_reader(path, context).await
    }
    async fn read_text_lines(
        &self,
        path: &str,
        options: Option<ReadTextLinesOptions>,
        context: &Context,
    ) -> Result<Vec<String>, FileError> {
        self.inner.read_text_lines(path, options, context).await
    }
    async fn read_binary_file(&self, path: &str, context: &Context) -> Result<Vec<u8>, FileError> {
        self.inner.read_binary_file(path, context).await
    }
    async fn open_binary_reader(
        &self,
        path: &str,
        options: Option<OpenBinaryReaderOptions>,
        context: &Context,
    ) -> Result<Box<dyn BinaryReader>, FileError> {
        self.inner.open_binary_reader(path, options, context).await
    }
    async fn write_file(
        &self,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError> {
        self.inner.write_file(path, content, context).await?;
        if let Some(after_write) = &self.after_write {
            after_write(path.to_owned(), context.clone()).await?;
        }
        Ok(())
    }
    async fn append_file(
        &self,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError> {
        self.inner.append_file(path, content, context).await
    }
    async fn truncate_file(
        &self,
        path: &str,
        size: f64,
        context: &Context,
    ) -> Result<(), FileError> {
        self.inner.truncate_file(path, size, context).await
    }
    async fn flush_file(&self, path: &str, context: &Context) -> Result<(), FileError> {
        self.inner.flush_file(path, context).await
    }
    async fn flush_dir(&self, path: &str, context: &Context) -> Result<(), FileError> {
        self.inner.flush_dir(path, context).await
    }
    async fn rename_file(
        &self,
        source_path: &str,
        destination_path: &str,
        context: &Context,
    ) -> Result<(), FileError> {
        self.inner
            .rename_file(source_path, destination_path, context)
            .await
    }
    async fn file_info(&self, path: &str, context: &Context) -> Result<FileInfo, FileError> {
        self.inner.file_info(path, context).await
    }
    async fn list_dir(&self, path: &str, context: &Context) -> Result<Vec<FileInfo>, FileError> {
        self.inner.list_dir(path, context).await
    }
    async fn list_files(
        &self,
        path: &str,
        options: Option<ListFilesOptions>,
        context: &Context,
    ) -> Result<FileListing, FileError> {
        self.inner.list_files(path, options, context).await
    }
    async fn open_dir_reader(
        &self,
        path: &str,
        context: &Context,
    ) -> Result<Box<dyn DirReader>, FileError> {
        self.inner.open_dir_reader(path, context).await
    }
    async fn watch(
        &self,
        targets: &[WatchTarget],
        on_change: OnFileChange,
        context: &Context,
    ) -> Result<Box<dyn FileWatcher>, FileError> {
        self.inner.watch(targets, on_change, context).await
    }
    async fn canonical_path(&self, path: &str, context: &Context) -> Result<String, FileError> {
        self.inner.canonical_path(path, context).await
    }
    async fn exists(&self, path: &str, context: &Context) -> Result<bool, FileError> {
        self.inner.exists(path, context).await
    }
    async fn create_dir(
        &self,
        path: &str,
        options: Option<CreateDirOptions>,
        context: &Context,
    ) -> Result<(), FileError> {
        self.inner.create_dir(path, options, context).await
    }
    async fn remove(
        &self,
        path: &str,
        options: Option<RemoveOptions>,
        context: &Context,
    ) -> Result<(), FileError> {
        self.inner.remove(path, options, context).await
    }
    async fn create_temp_dir(
        &self,
        prefix: Option<&str>,
        context: &Context,
    ) -> Result<String, FileError> {
        if let Some(before_temp_dir) = &self.before_temp_dir {
            before_temp_dir().await;
        }
        if let Some(temp_dir) = &self.temp_dir {
            return Ok(temp_dir.clone());
        }
        self.inner.create_temp_dir(prefix, context).await
    }
    async fn create_temp_file(
        &self,
        options: Option<CreateTempFileOptions>,
        context: &Context,
    ) -> Result<String, FileError> {
        self.inner.create_temp_file(options, context).await
    }
}

#[async_trait]
impl Shell for HookedEnv {
    async fn exec(
        &self,
        command: ExecCommand,
        options: Option<ShellExecOptions>,
        context: &Context,
    ) -> Result<ShellExecResult, ExecutionError> {
        self.inner.exec(command, options, context).await
    }
}

#[async_trait]
impl ExecutionEnv for HookedEnv {
    async fn cleanup(&self, context: &Context) {
        self.inner.cleanup(context).await;
    }
}

mod durable_code_mode {
    use super::*;

    #[tokio::test]
    async fn runs_a_script_that_calls_tools_as_nested_calls_and_journals_each_result_before_delivering_it()
     {
        let chat = codemode_chat(Vec::new());
        chat.holds.set_block(false);
        chat.setup.faux.set_responses(vec![
            script(r#"const a = await tools.echo({ text: "a" }); const b = await tools.echo({ text: "b" }); return [a, b];"#),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of(r#"["echo a","echo b"]"#, false)
        );
        assert_eq!(nested_count(opened.harness.as_ref()).await, 2);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_a_script_after_a_restart_without_running_its_finished_calls_again() {
        let chat = codemode_chat(Vec::new());
        let restarted = restart(
            &chat,
            r#"const a = await tools.echo({ text: "a" });
			const held = await tools.hold({ id: 1 });
			const b = await tools.echo({ text: "b" });
			return [a, held, b, Date.now() > 0];"#,
            None,
            None,
        )
        .await;
        assert_eq!(
            restarted.result,
            result_text_of(r#"["echo a","held 1","echo b",true]"#, false)
        );
        assert_eq!(chat.echo_counts(), json!({ "a": 1, "b": 1 }));
        // The VM ran twice; hold, replay-safe, reran once after the restart.
        assert_eq!(chat.starts(), 2);
        assert_eq!(chat.holds.runs(), 2);
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn replays_results_in_the_order_they_arrived_not_the_order_the_calls_were_made() {
        let chat = codemode_chat(Vec::new());
        let code = r#"const order = [];
			await Promise.all([tools.slow({ id: 1 }).then(() => order.push(1)), tools.slow({ id: 2 }).then(() => order.push(2))]);
			await tools.echo({ text: order.join(",") });
			await tools.hold({});
			return order;"#;
        // 2 finishes first, then 1.
        chat.slows.release(2);
        let slows = chat.slows.clone();
        tokio::spawn(async move {
            let _ = slows.finished_call(2).await;
            slows.release(1);
        });
        let restarted = restart(&chat, code, None, None).await;
        assert_eq!(restarted.result, result_text_of("[2,1]", false));
        assert_eq!(chat.echo_counts(), json!({ "2,1": 1 }));
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn journals_globals_with_their_results_and_hands_a_replay_the_recorded_ones() {
        let counter = Arc::new(AtomicUsize::new(0));
        let counted = counter.clone();
        let globals = vec![global("next", move |_| {
            let next = counted.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok(Some(json!(next))) }.boxed()
        })];
        let chat = codemode_chat(globals);
        let restarted = restart(
            &chat,
            "const n = await next(); await tools.hold({}); return [n, await next()];",
            None,
            None,
        )
        .await;
        // The first next() ran once and was replayed from the journal; the second ran after the restart.
        assert_eq!(restarted.result, result_text_of("[1,2]", false));
        assert_eq!(counter.load(Ordering::SeqCst), 2);
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_script_s_clock_and_randomness_across_a_restart() {
        let chat = codemode_chat(Vec::new());
        let restarted = restart(
            &chat,
            r#"const before = [Date.now(), Math.random()];
			await tools.hold({});
			await tools.echo({ text: String(before[0]) + "/" + String(before[1]) });
			return "ok";"#,
            None,
            None,
        )
        .await;
        assert_eq!(restarted.result.text, "ok");
        // One echo: the same arguments, so the rerun admitted no second call.
        assert_eq!(
            chat.echo.lock().values().copied().collect::<Vec<_>>(),
            vec![1]
        );
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_when_a_resumed_script_made_a_different_number_of_calls_than_before() {
        let chat = codemode_chat(Vec::new());
        let restarted = restart(
            &chat,
            r#"await tools.echo({ text: "a" }); await tools.hold({});"#,
            step(|harness, task| async move {
                edit(
                    harness.as_ref(),
                    CODEMODE_JOURNAL_DOC.erased(),
                    task,
                    |journal| journal.at("entries")?.at(0)?.set("issuedAfter", 7.0),
                )
                .await;
            }),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains("after result 1 it had made 2 calls, where it had made 7"),
            "{}",
            restarted.result.text
        );
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_at_once_when_a_resumed_script_waits_without_making_a_call_it_made_before()
     {
        let chat = codemode_chat(Vec::new());
        let restarted = restart(
            &chat,
            r#"await tools.echo({ text: "a" }); await tools.hold({});"#,
            step(|harness, task| async move {
                edit(
                    harness.as_ref(),
                    CODEMODE_JOURNAL_DOC.erased(),
                    task,
                    |journal| journal.at("entries")?.at(0)?.set("id", 99.0),
                )
                .await;
            }),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains("it waits without making call 99"),
            "{}",
            restarted.result.text
        );
        // hold, admitted before the restart, resumed on its own; no call was admitted by the replay.
        assert_eq!(nested_count(restarted.harness.as_ref()).await, 2);
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_when_a_resumed_script_calls_a_global_with_other_arguments() {
        let chat = codemode_chat(vec![global("next", |_| {
            async { Ok(Some(json!(1))) }.boxed()
        })]);
        let restarted = restart(
            &chat,
            "await next(); await tools.hold({});",
            step(|harness, task| async move {
                edit(
                    harness.as_ref(),
                    CODEMODE_JOURNAL_DOC.erased(),
                    task,
                    |journal| {
                        journal
                            .at("entries")?
                            .at(0)?
                            .at("global")?
                            .set("args", "other")
                    },
                )
                .await;
            }),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted.result.text.contains("call 1 is next"),
            "{}",
            restarted.result.text
        );
        restarted.harness.close(&context()).await.unwrap();
    }

    /// `run.start!.store = store`.
    fn set_store(store: Value) -> Option<Step> {
        step(move |harness, task| async move {
            edit(
                harness.as_ref(),
                CODEMODE_RUN_DOC.erased(),
                task,
                move |run| run.at("start")?.set("store", store),
            )
            .await;
        })
    }

    #[tokio::test]
    async fn admits_no_call_of_a_diverging_replay_even_one_the_script_never_made_before() {
        let chat = codemode_chat(Vec::new());
        // With k set, the replay makes three extra calls after result 1, which the live run did not make; the count in
        // result 1's acknowledgment shows the divergence only after they were issued.
        let restarted = restart(
            &chat,
            r#"await tools.echo({ text: "a" });
			const extra = load("k") ?? 0;
			for (let i = 0; i < extra; i++) tools.echo({ text: "extra" + i });
			await tools.hold({});"#,
            set_store(json!({ "k": 3 })),
            acknowledged("/entries/0/issuedAfter", 2),
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains("after result 1 it had made 5 calls, where it had made 2"),
            "{}",
            restarted.result.text
        );
        assert_eq!(chat.echo_counts(), json!({ "a": 1 }));
        assert_eq!(nested_count(restarted.harness.as_ref()).await, 2);
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_when_a_resumed_script_ends_where_it_went_on_before() {
        let chat = codemode_chat(Vec::new());
        let restarted = restart(
            &chat,
            r#"await tools.echo({ text: "a" }); if (load("k")) return "early"; await tools.hold({});"#,
            set_store(json!({ "k": true })),
            // The live run acknowledged result 1 before the restart: it went on after it.
            acknowledged("/entries/0/issuedAfter", 2),
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains("it ended after result 1, where it went on before"),
            "{}",
            restarted.result.text
        );
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_when_a_resumed_script_ends_before_calls_the_live_run_made_even_without_a_recorded_count()
     {
        let chat = codemode_chat(Vec::new());
        let restarted = restart(
            &chat,
            r#"await tools.echo({ text: "a" }); if (load("k")) return "early"; await tools.echo({ text: "b" }); await tools.hold({});"#,
            step(|harness, task| async move {
                edit(harness.as_ref(), CODEMODE_RUN_DOC.erased(), task, |run| {
                    run.at("start")?.set("store", json!({ "k": true }))
                })
                .await;
                // As if the live run crashed before recording result 1's count.
                edit(harness.as_ref(), CODEMODE_JOURNAL_DOC.erased(), task, |journal| {
                    journal.at("entries")?.at(0)?.delete("issuedAfter")
                })
                .await;
            }),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains("it ended after result 1, where it went on before"),
            "{}",
            restarted.result.text
        );
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_when_a_resumed_script_makes_a_call_an_earlier_attempt_admitted_with_other_arguments()
     {
        let chat = codemode_chat(Vec::new());
        let restarted = restart(
            &chat,
            r#"await tools.echo({ text: load("k") ?? "a" }); await tools.hold({});"#,
            step(|harness, task| async move {
                edit(harness.as_ref(), CODEMODE_RUN_DOC.erased(), task, |run| {
                    run.at("start")?.set("store", json!({ "k": "other" }))
                })
                .await;
                // As if the restart came before the first journal commit: the rerun runs live from the start.
                edit(
                    harness.as_ref(),
                    CODEMODE_JOURNAL_DOC.erased(),
                    task,
                    |journal| journal.at("entries")?.set_len(0),
                )
                .await;
            }),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted.result.text.contains("different path"),
            "{}",
            restarted.result.text
        );
        assert!(
            restarted.result.text.contains("call 1 is tools.echo"),
            "{}",
            restarted.result.text
        );
        assert_eq!(chat.echo_counts(), json!({ "a": 1 }));
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_a_count_the_live_run_never_recorded_as_soon_as_a_replay_acknowledges_it() {
        let chat = codemode_chat(Vec::new());
        let (_directory, path) = sqlite_path();
        chat.setup.faux.set_responses(vec![
            script(r#"await tools.echo({ text: "a" }); await tools.hold({});"#),
            done(),
        ]);
        let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        chat.holds.wait_reached().await;
        opened.harness.close(&context()).await.unwrap();
        // As if result 1's count was never recorded; hold blocks again after the restart.
        chat.holds.reset_reached();
        let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        let task = script_task(opened.harness.as_ref()).await;
        edit(
            opened.harness.as_ref(),
            CODEMODE_JOURNAL_DOC.erased(),
            task,
            |journal| journal.at("entries")?.at(0)?.delete("issuedAfter"),
        )
        .await;
        opened.harness.resume().unwrap();
        // The replay acknowledges result 1 and goes live; the script waits on hold, and the count is already recorded.
        chat.holds.wait_reached().await;
        let harness = opened.harness.clone();
        wait_for(
            || {
                let harness = harness.clone();
                async move {
                    journal_field(harness.as_ref(), task, "/entries/0/issuedAfter").await
                        == Some(json!(2))
                }
                .boxed()
            },
            None,
        )
        .await;
        opened.harness.close(&context()).await.unwrap();
        chat.holds.set_block(false);
        let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        let settled = opened
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&settled).unwrap()["status"], "done");
        opened.harness.close(&context()).await.unwrap();
    }

    fn fails() -> ToolRegistration {
        tool(
            "fails",
            returning(ToolExecutionResult {
                is_error: Some(true),
                ..text_result("permission denied")
            }),
            ToolReplay::Unsafe,
        )
    }

    #[tokio::test]
    async fn lists_the_script_s_tool_calls_in_its_result_s_details() {
        let chat = codemode_chat(Vec::new());
        add_tool(&chat.setup.registry, fails(), None);
        chat.setup.faux.set_responses(vec![
            script(r#"await tools.echo({ text: "a" }); try { await tools.fails({}); } catch {} tools.hold({ id: 9 }); return 1;"#),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        let details = tool_result_message(opened.root.as_ref()).await["details"].clone();
        // A call still running, or not yet launched, when the script ended shows as cancelled.
        assert_match_object(
            &details["calls"],
            &json!([
                { "id": 1, "name": "echo", "args": "{\"text\":\"a\"}", "status": "ok" },
                { "id": 2, "name": "fails", "args": "{}", "status": "error", "error": "permission denied" },
                { "id": 3, "name": "hold", "args": "{\"id\":9}", "status": "cancelled" },
            ]),
        );
        assert!(details["calls"][0]["durationMs"].as_f64().unwrap() >= 0.0);
        opened.harness.close(&context()).await.unwrap();
    }

    /// A tool whose subject is the path it acts on, answering `<name> <path>`.
    fn filed(name: &str, is_error: bool) -> ToolRegistration {
        let mut filed = tool(
            name,
            {
                let name = name.to_owned();
                Arc::new(move |args, _, _| {
                    let path = args.get("path").and_then(Value::as_str).unwrap_or("");
                    let result = ToolExecutionResult {
                        is_error: Some(is_error),
                        ..text_result(format!("{name} {path}"))
                    };
                    async move { Ok(ToolReturn::Result(result)) }.boxed()
                })
            },
            ToolReplay::Unsafe,
        );
        filed.parameters =
            obj([("path", opt(str()).into()), ("content", opt(str()).into())]).into_value();
        filed.subject = Some(Arc::new(|args, _| {
            Ok(Map::from_iter([(
                "path".to_owned(),
                args.get("path").cloned().unwrap_or_else(|| json!("")),
            )]))
        }));
        define_tool(filed)
    }

    #[tokio::test]
    async fn keeps_each_listed_call_s_subject_whole_where_its_arguments_are_cut_also_for_a_failed_call()
     {
        let chat = codemode_chat(Vec::new());
        add_tool(&chat.setup.registry, filed("write", false), None);
        add_tool(&chat.setup.registry, filed("refused", true), None);
        let long = "x".repeat(400);
        chat.setup.faux.set_responses(vec![
            script(&format!(
                r#"await tools.write({{ content: "{long}", path: "notes.md" }}); try {{ await tools.refused({{ path: "ro.md" }}); }} catch {{}} await tools.echo({{ text: "a" }}); return 1;"#
            )),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        let calls = tool_result_message(opened.root.as_ref()).await["details"]["calls"].clone();
        assert_match_object(
            &calls,
            &json!([
                { "id": 1, "name": "write", "status": "ok", "subject": { "path": "notes.md" } },
                { "id": 2, "name": "refused", "status": "error", "subject": { "path": "ro.md" } },
                { "id": 3, "name": "echo", "status": "ok" },
            ]),
        );
        let args = calls[0]["args"].as_str().unwrap();
        assert_eq!(args.chars().count(), 200);
        assert!(args.ends_with("..."));
        assert!(calls[2].get("subject").is_none());
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_subject_of_every_one_of_a_script_s_many_calls_in_call_order() {
        let chat = codemode_chat(Vec::new());
        add_tool(&chat.setup.registry, filed("write", false), None);
        chat.setup.faux.set_responses(vec![
            script(
                r#"for (let i = 0; i < 300; i++) await tools.write({ content: "y".repeat(300), path: "f" + i + ".txt" }); return 1;"#,
            ),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        let calls = tool_result_message(opened.root.as_ref()).await["details"]["calls"].clone();
        let listed: Vec<_> = calls
            .as_array()
            .unwrap()
            .iter()
            .map(|call| (call["id"].clone(), call["subject"]["path"].clone()))
            .collect();
        let expected: Vec<_> = (0..300)
            .map(|at| (json!(at + 1), json!(format!("f{at}.txt"))))
            .collect();
        assert_eq!(listed, expected);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stores_no_outcome_when_the_host_closes_the_sandbox_and_replays_the_script_after_a_restart()
     {
        let chat = codemode_chat(Vec::new());
        let (_directory, path) = sqlite_path();
        chat.setup.faux.set_responses(vec![
            script(r#"await tools.echo({ text: "a" }); await tools.hold({}); return "done";"#),
            done(),
        ]);
        let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        chat.holds.wait_reached().await;
        let task = script_task(opened.harness.as_ref()).await;
        // A host shutting down closes the sandbox before the Harness.
        chat.sandbox.sandbox.close().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            snapshot(opened.harness.as_ref(), CODEMODE_RUN_DOC.erased(), task)
                .await
                .and_then(|run| run.get("result").cloned()),
            None
        );
        opened.harness.close(&context()).await.unwrap();
        // The next process has a new sandbox.
        chat.holds.set_block(false);
        add_tool(
            &chat.setup.registry,
            create_codemode_tool(CodemodeToolOptions::new(Arc::new(sandbox()))),
            None,
        );
        let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        let settled = opened
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&settled).unwrap()["status"], "done");
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of("done", false)
        );
        assert_eq!(chat.echo_counts(), json!({ "a": 1 }));
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_a_call_still_running_when_the_script_ends() {
        let chat = codemode_chat(Vec::new());
        chat.setup.faux.set_responses(vec![
            script(r#"tools.hold({}); await tools.echo({ text: "a" }); return 1;"#),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of("1", false)
        );
        let tasks = tool_tasks(opened.harness.as_ref()).await;
        let hold = tasks
            .iter()
            .find(|task| task.input["kind"] == "nested" && task.input["call"]["name"] == "hold")
            .unwrap();
        assert_eq!(chat.holds.runs(), 1);
        assert_match_object(
            &serde_json::to_value(&hold.state).unwrap(),
            &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn admits_no_call_once_the_script_has_ended_even_one_it_made_before_ending() {
        let chat = codemode_chat(Vec::new());
        chat.holds.set_block(false);
        let storage = Arc::new(ControlledStorage::new());
        // Hold the fingerprint commit, and so the admission of the script's call, until the script has ended.
        let held_storage = storage.clone();
        *chat.sandbox.on_start.lock() = Some(Arc::new(move |run: Arc<dyn CodemodeRun>| {
            let held = held_storage.hold_commits();
            tokio::spawn(async move {
                run.result().await;
                held.release();
            });
        }));
        chat.setup.faux.set_responses(vec![
            script(r#"tools.echo({ text: "late" }); return 1;"#),
            done(),
        ]);
        let opened = open_chat(storage, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of("1", false)
        );
        assert_eq!(chat.echo.lock().len(), 0);
        assert_eq!(nested_count(opened.harness.as_ref()).await, 0);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn checks_a_rerun_s_calls_against_an_earlier_attempt_s_before_admitting_any_later_call() {
        let chat = codemode_chat(Vec::new());
        // With k set, call 1 has other arguments and call 2 is another tool than before; call 3 would be new.
        let restarted = restart(
            &chat,
            r#"const k = load("k");
			tools.echo({ text: k ?? "a" });
			if (k) tools.echo({ text: "new" });
			await tools.hold({});"#,
            step(|harness, task| async move {
                edit(harness.as_ref(), CODEMODE_RUN_DOC.erased(), task, |run| {
                    run.at("start")?.set("store", json!({ "k": "x" }))
                })
                .await;
                // As if the restart came before the first journal commit.
                edit(
                    harness.as_ref(),
                    CODEMODE_JOURNAL_DOC.erased(),
                    task,
                    |journal| journal.at("entries")?.set_len(0),
                )
                .await;
            }),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        // The first run already made more calls than before.
        assert!(
            restarted
                .result
                .text
                .contains("its first run made 3 calls, where it had made 2"),
            "{}",
            restarted.result.text
        );
        assert_eq!(nested_count(restarted.harness.as_ref()).await, 2);
        assert_eq!(chat.echo_counts(), json!({ "a": 1 }));
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_when_a_rerun_makes_a_global_call_where_an_earlier_attempt_made_a_tool_call()
     {
        let chat = codemode_chat(vec![global("pick", |_| {
            async { Ok(Some(json!(1))) }.boxed()
        })]);
        let restarted = restart(
            &chat,
            r#"if (load("k")) { await pick(); await tools.echo({ text: "new" }); } else { await tools.hold({}); }"#,
            set_store(json!({ "k": true })),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains("call 1 is pick(), but was tools.hold({})"),
            "{}",
            restarted.result.text
        );
        assert_eq!(chat.echo.lock().len(), 0);
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_when_a_rerun_s_first_run_makes_fewer_calls_than_an_earlier_attempt_admitted()
     {
        // Live, the first run admits hold 1 and hold 2. With k set, it makes only hold 1, and after its result a global
        // and a new tool call: the global's ID is hold 2's key, which no check after the release would see.
        let chat = codemode_chat(vec![global("pick", |_| {
            async { Ok(Some(json!(1))) }.boxed()
        })]);
        let restarted = restart(
            &chat,
            r#"const k = load("k");
			const first = tools.hold({ id: 1 });
			if (!k) tools.hold({ id: 2 });
			await first;
			await pick();
			await tools.echo({ text: "new" });"#,
            set_store(json!({ "k": true })),
            acknowledged("/firstIssued", 2),
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains("its first run made 1 calls, where it had made 2"),
            "{}",
            restarted.result.text
        );
        assert_eq!(chat.echo.lock().len(), 0);
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_when_a_rerun_without_journal_entries_ends_in_its_first_run_where_it_went_on_before()
     {
        let chat = codemode_chat(Vec::new());
        let restarted = restart(
            &chat,
            r#"if (load("k")) { store("x", 1); return "early"; } await tools.hold({});"#,
            set_store(json!({ "k": true })),
            acknowledged("/firstIssued", 1),
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains("it ended after result 0, where it went on before"),
            "{}",
            restarted.result.text
        );
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn checks_every_call_a_rerun_holds_before_launching_any_of_them() {
        // Live, call 1 is a global that never finishes and call 2 is hold; with k set, call 1 is a new tool call and
        // call 2 holds with other arguments. Checking call 1 alone would launch it before call 2's conflict shows.
        let chat = codemode_chat(vec![global("forever", |call_context| {
            async move {
                aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
                Ok(Some(Value::Null))
            }
            .boxed()
        })]);
        let restarted = restart(
            &chat,
            r#"const k = load("k");
			if (k) tools.echo({ text: "new" }); else forever();
			await tools.hold({ id: k ? 2 : 1 });"#,
            set_store(json!({ "k": true })),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted
                .result
                .text
                .contains(r#"call 2 is tools.hold({"id":2}), but was tools.hold({"id":1})"#),
            "{}",
            restarted.result.text
        );
        assert_eq!(chat.echo.lock().len(), 0);
        assert_eq!(nested_count(restarted.harness.as_ref()).await, 1);
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_global_s_undefined_result_undefined_live_and_replayed() {
        let chat = codemode_chat(vec![global("nothing", |_| async { Ok(None) }.boxed())]);
        let restarted = restart(
            &chat,
            "const before = await nothing(); await tools.hold({}); return [before === undefined, (await nothing()) === undefined];",
            None,
            None,
        )
        .await;
        assert_eq!(restarted.result, result_text_of("[true,true]", false));
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_a_global_s_result_that_arrives_after_the_script_finished() {
        let late: Deferred<String> = deferred();
        let pending = late.promise.clone();
        let chat = codemode_chat(vec![
            global("slowly", move |_| {
                let pending = pending.clone();
                async move { Ok(Some(json!(pending.await?))) }.boxed()
            }),
            global("quickly", |_| async { Ok(Some(json!("quick"))) }.boxed()),
        ]);
        chat.setup.faux.set_responses(vec![
            script("const pending = slowly(); await quickly(); return 1;"),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of("1", false)
        );
        // The script's tool call has ended; its pending global resolves now.
        late.resolve("late".to_owned());
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(chat.setup.reports.lock().is_empty());
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_failed_tool_call_with_its_error_text_and_structured_output() {
        let chat = codemode_chat(Vec::new());
        add_tool(&chat.setup.registry, fails(), None);
        chat.holds.set_block(false);
        chat.setup.faux.set_responses(vec![
            script("try { await tools.fails({}); } catch (e) { return [e.message, e.structuredOutput]; }"),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of(r#"["permission denied","permission denied"]"#, false)
        );
        opened.harness.close(&context()).await.unwrap();
    }

    fn empty_parameters() -> Value {
        obj(Vec::<(String, Property)>::new()).into_value()
    }

    fn schema_tool(name: &str, result: ToolExecutionResult) -> ToolRegistration {
        let exit = obj([("output", str().into()), ("exitCode", num().into())]).into_value();
        define_tool(ToolRegistration {
            name: name.to_owned(),
            description: name.to_owned(),
            parameters: empty_parameters(),
            constrained_sampling: None,
            namespace: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: Some(exit),
            subject: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: returning(result),
            cancel: None,
        })
    }

    #[tokio::test]
    async fn resolves_a_schema_tool_s_error_result_that_carries_its_value_and_rejects_one_without_with_its_text()
     {
        let chat = codemode_chat(Vec::new());
        // Like bash on a nonzero exit: an error result with its value.
        add_tool(
            &chat.setup.registry,
            schema_tool(
                "run",
                ToolExecutionResult {
                    structured_output: Some(json!({ "output": "no matches", "exitCode": 1 })),
                    is_error: Some(true),
                    ..text_result("no matches")
                },
            ),
            None,
        );
        add_tool(
            &chat.setup.registry,
            schema_tool(
                "denied",
                ToolExecutionResult {
                    is_error: Some(true),
                    ..text_result("permission denied")
                },
            ),
            None,
        );
        chat.holds.set_block(false);
        chat.setup.faux.set_responses(vec![
            script(
                r#"const r = await tools.run({});
				let e; try { await tools.denied({}); } catch (error) { e = [error.message, error.structuredOutput ?? null]; }
				return [r.exitCode, r.output, e];"#,
            ),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of(r#"[1,"no matches",["permission denied",null]]"#, false)
        );
        opened.harness.close(&context()).await.unwrap();
    }

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

    #[tokio::test]
    async fn resolves_a_schema_less_tool_with_its_text_as_its_declaration_says_also_when_it_returned_images()
     {
        let chat = codemode_chat(Vec::new());
        add_tool(
            &chat.setup.registry,
            define_tool(ToolRegistration {
                name: "picture".to_owned(),
                description: "picture".to_owned(),
                parameters: obj([("caption", bool_().into())]).into_value(),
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
                execute: Arc::new(|args, _, _| {
                    let mut output = Vec::new();
                    if args["caption"] == json!(true) {
                        output.push(json!({ "type": "text", "text": "a cat" }));
                    }
                    output.push(json!({ "type": "image", "data": PNG, "mimeType": "image/png" }));
                    let output = serde_json::from_value(Value::Array(output)).unwrap();
                    async move {
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: Some(output),
                            ..ToolExecutionResult::default()
                        }))
                    }
                    .boxed()
                }),
                cancel: None,
            }),
            None,
        );
        chat.holds.set_block(false);
        chat.setup.faux.set_responses(vec![
            script("return [await tools.picture({ caption: true }), await tools.picture({ caption: false })];"),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of(r#"["a cat",""]"#, false)
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn delivers_a_result_only_after_its_journal_commit() {
        let storage = Arc::new(ControlledStorage::new());
        let seen: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        let (failing, first_seen, second_seen) = (storage.clone(), seen.clone(), seen.clone());
        let chat = codemode_chat(vec![
            global("first", move |_| {
                first_seen.lock().push("first");
                // The next commit is this result's journal commit: it never lands.
                failing.fail_next_commit(plain_error("lost"));
                async { Ok(Some(json!(1))) }.boxed()
            }),
            global("second", move |_| {
                second_seen.lock().push("second");
                async { Ok(Some(json!(2))) }.boxed()
            }),
        ]);
        chat.holds.set_block(false);
        chat.setup
            .faux
            .set_responses(vec![script("await first(); await second();"), done()]);
        let opened = open_chat(storage, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.root.submit(input("go"), &context()).await.unwrap();
        let observed = seen.clone();
        wait_for(move || observed.lock().contains(&"first"), None).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(*seen.lock(), vec!["first"]);
        let _ = opened.harness.close(&context()).await;
    }

    #[tokio::test]
    async fn refuses_to_resume_when_the_sandbox_s_fingerprint_or_the_code_mode_version_changed() {
        for field in ["fingerprint", "version", "version 2 start"] {
            let chat = codemode_chat(Vec::new());
            let restarted = restart(
                &chat,
                r#"await tools.hold({}); await tools.echo({ text: "late" });"#,
                step(move |harness, task| async move {
                    edit(
                        harness.as_ref(),
                        CODEMODE_RUN_DOC.erased(),
                        task,
                        move |run| {
                            let start = run.at("start")?;
                            match field {
                                "fingerprint" => start.set("fingerprint", "another sandbox"),
                                "version" => start.set("version", 0.0),
                                _ => {
                                    // A start stored before pending namespaces lacks the field.
                                    start.set("version", 2.0)?;
                                    start.delete("pendingNamespaces")
                                }
                            }
                        },
                    )
                    .await;
                }),
                None,
            )
            .await;
            assert!(restarted.result.is_error);
            assert!(
                restarted.result.text.contains("cannot resume"),
                "{}",
                restarted.result.text
            );
            assert_eq!(chat.echo.lock().len(), 0);
            restarted.harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn times_a_script_out_across_a_restart_without_admitting_new_calls() {
        let chat = codemode_chat(Vec::new());
        // The deadline passes while the Harness is closed, on its clock, which the restart moves a minute past it: on
        // the wall clock a 300 ms deadline also ran out before a loaded machine reached the script's first call, and
        // the case waited for that call forever. Here the Harness clock and the VM's timeout follow a clock only the
        // test moves, so the minute passes only in `between`, never while the first VM runs.
        let clock = ManualClock::new(1_700_000_000_000.0);
        *chat.sandbox.clock.lock() = Some(clock.clone());
        chat.setup.set_now({
            let clock = clock.clone();
            move || clock.now()
        });
        let restarted = restart(
            &chat,
            r#"// @options: {"timeout_ms": 60000}
			await tools.hold({}); await tools.echo({ text: "late" });"#,
            step(move |_, _| {
                clock.advance(120_000.0);
                async {}
            }),
            None,
        )
        .await;
        assert!(restarted.result.is_error);
        assert!(
            restarted.result.text.contains("deadline passed"),
            "{}",
            restarted.result.text
        );
        assert_eq!(chat.echo.lock().len(), 0);
        assert_eq!(chat.starts(), 1);
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn returns_a_decided_outcome_after_a_restart_without_running_the_script_again() {
        let chat = codemode_chat(Vec::new());
        let (_directory, path) = sqlite_path();
        chat.holds.set_block(false);
        chat.setup
            .faux
            .set_responses(vec![script(r#"return "first""#), done()]);
        // Stop after execute() returned, so after the outcome is stored, and before the result commits.
        let stopped = Blocking::new();
        let kept = stopped.clone();
        add_hooks(
            &chat.setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: None,
                after_tool: Some(Arc::new(move |call, _result, _api, hook_context| {
                    let stopped = kept.clone();
                    async move {
                        if call.call.name != "codemode" || !stopped.block.load(Ordering::SeqCst) {
                            return Ok(None);
                        }
                        stopped.reached().resolve(());
                        aborted::<()>(hook_context.abort_signal().unwrap().clone()).await?;
                        Ok(None)
                    }
                    .boxed()
                })),
            },
            None,
        );
        let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        stopped.wait_reached().await;
        let task = script_task(opened.harness.as_ref()).await;
        assert!(
            snapshot(opened.harness.as_ref(), CODEMODE_RUN_DOC.erased(), task)
                .await
                .and_then(|run| run.get("result").cloned())
                .is_some()
        );
        opened.harness.close(&context()).await.unwrap();
        stopped.set_block(false);
        let opened = open_chat(sqlite(&path).await, &chat.setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        let settled = opened
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&settled).unwrap()["status"], "done");
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of("first", false)
        );
        assert_eq!(chat.starts(), 1);
        opened.harness.close(&context()).await.unwrap();
    }

    /// The text of the second content item of each tool result entry's message.
    async fn second_texts(conversation: &dyn Conversation) -> Vec<String> {
        all_entries(conversation, None)
            .await
            .unwrap()
            .iter()
            .filter(|entry| entry.kind == "pi.tool-result")
            .map(|entry| {
                let message = serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap();
                message["content"][1]["text"].as_str().unwrap().to_owned()
            })
            .collect()
    }

    #[tokio::test]
    async fn keeps_store_values_per_conversation_as_of_a_fork_s_entry() {
        let chat = codemode_chat(Vec::new());
        chat.holds.set_block(false);
        chat.setup.faux.set_responses(vec![
            script(r#"store("k", 1); return load("k")"#),
            done(),
            script(r#"return [load("k") ?? null]"#),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        let root = opened.root.as_ref();
        submit_and_wait(root, "first").await;
        let first_user = all_entries(root, None)
            .await
            .unwrap()
            .into_iter()
            .find(|entry| entry.kind == "pi.user")
            .unwrap();
        submit_and_wait(root, "second").await;
        assert_eq!(second_texts(root).await, vec!["1", "[1]"]);
        // A fork at the first input is from before the first script stored anything.
        chat.setup
            .faux
            .set_responses(vec![script(r#"return [load("k") ?? null]"#), done()]);
        let fork = root
            .fork(
                first_user.id,
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        submit_and_wait(fork.as_ref(), "fork").await;
        assert_eq!(second_texts(fork.as_ref()).await.last().unwrap(), "[null]");
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn journals_results_that_finish_together_in_one_commit() {
        let release: Deferred = deferred();
        let waiting = Arc::new(AtomicUsize::new(0));
        let gate = release.clone();
        let chat = codemode_chat(vec![global("wait", move |_| {
            if waiting.fetch_add(1, Ordering::SeqCst) + 1 == 50 {
                gate.resolve(());
            }
            let released = gate.promise.clone();
            async move {
                released.await?;
                Ok(Some(Value::Null))
            }
            .boxed()
        })]);
        chat.holds.set_block(false);
        chat.setup.faux.set_responses(vec![
            script("return (await Promise.all(Array.from({ length: 50 }, () => wait()))).length"),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        let publications = Publications::default();
        let _observation = opened
            .harness
            .observe_commits(Arc::new(publications.clone()));
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of("50", false)
        );
        let journal_commits: usize = publications
            .all()
            .iter()
            .map(|publication| {
                crate::session_support::document_changes(publication)
                    .iter()
                    .filter(|change| {
                        matches!(change, pi_durable_rs::types::DocumentCommitChange::Change { record, .. } if record.kind == "pi.codemode.journal")
                    })
                    .count()
            })
            .sum();
        // The journal's creation and a few groups, not one commit per result (51).
        assert!(journal_commits < 10, "{journal_commits}");
        drop(release);
        opened.harness.close(&context()).await.unwrap();
    }
}

mod durable_code_mode_output_and_tool_search {
    use super::*;

    /// What `runScript()` returns: the result's content as text, and its message.
    struct Ran {
        text: String,
        message: Value,
    }

    fn content_text(message: &Value) -> String {
        message["content"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                item.get("text").and_then(Value::as_str).map_or_else(
                    || format!("<{}>", item["type"].as_str().unwrap_or("")),
                    str::to_owned,
                )
            })
            .collect()
    }

    /// Run `code` once in a chat with a Node environment; the result's content and details.
    async fn run_script(code: &str, chat: Option<CodemodeChat>) -> Ran {
        let chat = chat.unwrap_or_else(|| codemode_chat(Vec::new()));
        chat.holds.set_block(false);
        let cwd = tempfile::Builder::new()
            .prefix("pi-codemode-env-")
            .tempdir()
            .unwrap();
        chat.setup.faux.set_responses(vec![script(code), done()]);
        let (opened, _directory) = open_sqlite_chat(
            &chat,
            OpenChatOptions {
                env: Some(ChatEnv::Env(Arc::new(node_env(cwd.path())))),
            },
        )
        .await;
        submit_and_wait(opened.root.as_ref(), "go").await;
        let message = tool_result_message(opened.root.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();
        Ran {
            text: content_text(&message),
            message,
        }
    }

    fn big_tool(result: ToolExecutionResult) -> ToolRegistration {
        let mut big = tool("big", returning(result), ToolReplay::Unsafe);
        big.output_limits = Some(ToolOutputLimits {
            max_bytes: None,
            max_lines: Some(1.0),
            retain: None,
        });
        big
    }

    #[tokio::test]
    async fn lists_a_script_s_write_and_edit_with_the_files_they_acted_on_their_contents_cut_from_the_arguments()
     {
        let chat = codemode_chat(Vec::new());
        add_tool(&chat.setup.registry, create_write_tool(), None);
        add_tool(&chat.setup.registry, create_edit_tool(), None);
        let ran = run_script(
            r#"await tools.write({ content: "a".repeat(500), path: "from-script.txt" });
			await tools.edit({ edits: [{ oldText: "a".repeat(400), newText: "b" }], path: "from-script.txt" });
			return 1;"#,
            Some(chat),
        )
        .await;
        let calls = &ran.message["details"]["calls"];
        assert_match_object(
            calls,
            &json!([
                { "name": "write", "status": "ok", "subject": { "path": "from-script.txt" } },
                { "name": "edit", "status": "ok", "subject": { "path": "from-script.txt" } },
            ]),
        );
        let cut: Vec<bool> = calls
            .as_array()
            .unwrap()
            .iter()
            .map(|call| call["args"].as_str().unwrap().ends_with("..."))
            .collect();
        assert_eq!(cut, [true, true]);
    }

    // The VM gets only the retained text; the model gets the warning separately.
    #[tokio::test]
    async fn reports_schema_less_truncation_and_a_supplied_spill_path_outside_the_script_value_also_after_replay()
     {
        let chat = codemode_chat(Vec::new());
        add_tool(
            &chat.setup.registry,
            big_tool(ToolExecutionResult {
                diagnostics: Some(vec![ToolDiagnostic {
                    severity: ToolDiagnosticSeverity::Info,
                    code: Some("full_output".to_owned()),
                    message: "Full output: /tmp/big.txt".to_owned(),
                    key_order: Default::default(),
                }]),
                ..text_result("one\ntwo")
            }),
            None,
        );
        let restarted = restart(
            &chat,
            "const value = await tools.big({}); await tools.hold({}); return value.length;",
            None,
            None,
        )
        .await;
        assert_eq!(
            restarted.result,
            result_text_of(
                "4<harness>\n[warn] tools.big: Output truncated to its beginning: 1 lines, 3 bytes dropped\nFull output: /tmp/big.txt\n</harness>",
                false
            )
        );
        restarted.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn does_not_warn_when_only_a_structured_tool_s_model_preview_was_cut() {
        let chat = codemode_chat(Vec::new());
        let mut big = big_tool(ToolExecutionResult {
            structured_output: Some(json!("whole value")),
            ..text_result("one\ntwo")
        });
        big.structured_output_schema = Some(str().into_value());
        add_tool(&chat.setup.registry, big, None);
        let ran = run_script("return await tools.big({});", Some(chat)).await;
        assert!(ran.text.ends_with("Output:\nwhole value"), "{}", ran.text);
    }

    #[tokio::test]
    async fn bounds_truncation_warnings_for_fan_out_calls_even_when_the_script_emits_nothing() {
        let chat = codemode_chat(Vec::new());
        add_tool(
            &chat.setup.registry,
            big_tool(text_result("one\ntwo")),
            None,
        );
        let ran = run_script(
            "await Promise.all(Array.from({length: 12}, () => tools.big({})));",
            Some(chat),
        )
        .await;
        assert_eq!(
            ran.text.matches("[warn] tools.big:").count(),
            5,
            "{}",
            ran.text
        );
        assert!(
            ran.text
                .contains("[warn] Additional nested calls with truncated output: 7.")
        );
        assert!(!ran.text.contains("Full output:"));
    }

    #[tokio::test]
    async fn lays_out_text_items_console_lines_and_the_returned_value_under_a_header() {
        let ran = run_script(
            r#"text("one"); console.log("log", 1); text({ two: 2 }); return "three";"#,
            None,
        )
        .await;
        assert!(HEADER.is_match(&ran.text), "{}", ran.text);
        assert!(ran.text.contains(
            "==> text 1/3 <==\none\n==> text 2/3 <==\n{\"two\":2}\n==> text 3/3 <==\nthree"
        ));
        assert!(
            ran.text
                .contains("<console_output>\nlog 1\n</console_output>")
        );
    }

    #[tokio::test]
    async fn cuts_text_past_the_token_budget_to_its_start_and_end_with_the_full_text_in_a_file() {
        let ran = run_script(
            r#"// @options: {"max_output_tokens": 20}
			text("BEGIN" + "x".repeat(1000) + "END");"#,
            None,
        )
        .await;
        assert!(ran.text.contains("Warning: truncated output"));
        assert!(ran.text.contains("BEGIN"));
        assert!(ran.text.contains("END"));
        let path = ran.message["details"]["fullOutputPath"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(ran.text.contains(&format!("[Full output: {path}")));
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!("BEGIN{}END", "x".repeat(1000))
        );
    }

    #[tokio::test]
    async fn takes_the_tool_s_own_default_token_budget_for_a_script_that_sets_none() {
        let cut = run_script(
            r#"text("BEGIN" + "x".repeat(1000) + "END");"#,
            Some(codemode_chat_with(Vec::new(), Some(20))),
        )
        .await;
        assert!(cut.text.contains("Warning: truncated output"));
        assert!(cut.message["details"]["fullOutputPath"].is_string());
    }

    #[tokio::test]
    async fn takes_a_script_s_own_token_budget_over_the_tool_s_default() {
        let own = run_script(
            r#"// @options: {"max_output_tokens": 2000}
			text("BEGIN" + "x".repeat(1000) + "END");"#,
            Some(codemode_chat_with(Vec::new(), Some(20))),
        )
        .await;
        assert!(!own.text.contains("Warning: truncated output"));
        assert!(own.text.contains(&format!("BEGIN{}END", "x".repeat(1000))));
    }

    #[tokio::test]
    async fn keeps_a_result_inside_the_tool_s_output_limits_whatever_max_output_tokens_says_spilling_the_rest()
     {
        // 6 MiB of text: over the Harness's 4 MiB limit, which would cut it without a spill file.
        let big = run_script(
            r#"// @options: {"max_output_tokens": 2000000}
			return "x".repeat(6 * 1024 * 1024);"#,
            None,
        )
        .await;
        assert!(big.text.contains("Warning: truncated output"));
        assert!(pi_durable_rs_js::utf16_len(&big.text) <= 1024 * 1024 + 1000);
        let path = big.message["details"]["fullOutputPath"].as_str().unwrap();
        assert_eq!(
            std::fs::read_to_string(path).unwrap().len(),
            6 * 1024 * 1024
        );
        // 200,000 short lines: within the byte limit, over the 100,000 lines one.
        let long = run_script(
            r#"// @options: {"max_output_tokens": 2000000}
			return Array.from({ length: 200000 }, () => "a").join("\n");"#,
            None,
        )
        .await;
        assert!(long.text.contains("Warning: truncated output"));
        assert!(long.text.split('\n').count() < 100_000);
        assert!(long.message["details"].get("fullOutputPath").is_some());
    }

    #[tokio::test]
    async fn writes_the_result_s_files_to_the_same_paths_when_it_reruns_after_a_crash() {
        let chat = codemode_chat(Vec::new());
        chat.holds.set_block(false);
        let cwd = tempfile::Builder::new()
            .prefix("pi-codemode-env-")
            .tempdir()
            .unwrap();
        let written: Deferred<String> = deferred();
        // The process dies after the full output was written and before the result was committed.
        let mut crash_after_write = HookedEnv::new(cwd.path());
        let wrote = written.clone();
        crash_after_write.after_write = Some(Arc::new(move |path, call_context| {
            let wrote = wrote.clone();
            async move {
                wrote.resolve(path.clone());
                // Throws the abort reason out of `writeFile`.
                aborted::<()>(call_context.abort_signal().unwrap().clone())
                    .await
                    .map_err(|reason| {
                        FileError::new(FileErrorCode::Aborted, reason.to_string(), Some(path), None)
                    })
            }
            .boxed()
        }));
        let (_directory, storage) = sqlite_path();
        chat.setup.faux.set_responses(vec![
            script("// @options: {\"max_output_tokens\": 20}\nreturn \"x\".repeat(1000);"),
            done(),
        ]);
        let opened = open_chat(
            sqlite(&storage).await,
            &chat.setup,
            OpenChatOptions {
                env: Some(ChatEnv::Env(Arc::new(crash_after_write))),
            },
        )
        .await
        .unwrap();
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let first = written.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        let opened = open_chat(
            sqlite(&storage).await,
            &chat.setup,
            OpenChatOptions {
                env: Some(ChatEnv::Env(Arc::new(node_env(cwd.path())))),
            },
        )
        .await
        .unwrap();
        opened.harness.resume().unwrap();
        let settled = opened
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&settled).unwrap()["status"], "done");
        let details = tool_result_message(opened.root.as_ref()).await["details"].clone();
        assert_eq!(details["fullOutputPath"], json!(first));
        let directory = Path::new(&first).parent().unwrap().to_owned();
        let names: Vec<String> = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["output.txt"]);
        let _ = std::fs::remove_dir_all(&directory);
        opened.harness.close(&context()).await.unwrap();
    }

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

    static SAVED: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"\[Image saved to (\S+) \(image/png, \d+ bytes\)\]").unwrap()
    });

    fn has_image(message: &Value) -> bool {
        message["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["type"] == "image")
    }

    fn base64(bytes: &[u8]) -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    #[tokio::test]
    async fn saves_images_to_files_and_names_them_next_to_the_image() {
        let ran = run_script(&format!(r#"image("data:image/png;base64,{PNG}");"#), None).await;
        let saved = SAVED.captures(&ran.text).expect("an image saved to a file");
        assert_eq!(base64(&std::fs::read(&saved[1]).unwrap()), PNG);
        assert!(has_image(&ran.message));
    }

    #[tokio::test]
    async fn resolves_the_built_in_read_with_an_image_s_block_which_image_shows_and_with_a_text_file_s_text()
     {
        use base64::Engine;
        let files = tempfile::Builder::new()
            .prefix("pi-codemode-read-")
            .tempdir()
            .unwrap();
        let pixel = files.path().join("pixel.png");
        let note = files.path().join("note.txt");
        std::fs::write(
            &pixel,
            base64::engine::general_purpose::STANDARD
                .decode(PNG)
                .unwrap(),
        )
        .unwrap();
        std::fs::write(&note, "hello").unwrap();
        let chat = codemode_chat(Vec::new());
        add_tool(
            &chat.setup.registry,
            create_read_tool(Default::default()),
            None,
        );
        let path_of = |path: &Path| serde_json::to_string(&path.to_string_lossy()).unwrap();
        let ran = run_script(
            &format!(
                r#"const picture = await tools.read({{ path: {} }});
			text([picture.type, picture.mimeType, picture.data.length].join(" "));
			image(picture);
			text(await tools.read({{ path: {} }}));"#,
                path_of(&pixel),
                path_of(&note)
            ),
            Some(chat),
        )
        .await;
        assert_eq!(ran.message["isError"], json!(false), "{}", ran.text);
        assert!(
            ran.text.contains(&format!("image image/png {}", PNG.len())),
            "{}",
            ran.text
        );
        assert!(SAVED.is_match(&ran.text));
        assert!(ran.text.contains("hello"));
        assert!(has_image(&ran.message));
    }

    #[tokio::test]
    async fn calls_a_deferred_tool_the_model_is_not_offered_and_finds_it_in_all_tools() {
        let chat = codemode_chat(Vec::new());
        let mut later = tool(
            "later",
            returning(text_result("later ran")),
            ToolReplay::Unsafe,
        );
        later.description = "A deferred tool".to_owned();
        later.parameters = obj(Vec::<(String, Property)>::new()).into_value();
        later.replay = None;
        later.deferred = true;
        add_tool(&chat.setup.registry, later, None);
        let ran = run_script(
            r#"return [await tools.later({}), ALL_TOOLS.some((tool) => tool.name === "later")];"#,
            Some(chat),
        )
        .await;
        assert!(ran.text.contains(r#"["later ran",true]"#), "{}", ran.text);
    }

    /// Waits until the nested call to `name` sleeps, waiting for its tool.
    async fn parked_nested_call(harness: &Arc<dyn Harness>, name: &'static str) {
        let harness = harness.clone();
        eventually(move || -> BoxFuture<'static, bool> {
            let harness = harness.clone();
            async move {
                let inspection = harness.inspect(&context()).await.unwrap();
                inspection.tasks.iter().any(|task| {
                    matches!(task.state, TaskInspectionState::Sleeping { .. })
                        && task.record.input["kind"] == "nested"
                        && task.record.input["call"]["name"] == name
                })
            }
            .boxed()
        })
        .await;
    }

    fn namespace_extension(
        namespace: &ToolNamespace,
        tools: Vec<ToolRegistration>,
    ) -> Arc<Extension> {
        let mut extension = Extension::new(namespace.name.clone());
        extension.namespace = Some(namespace.clone());
        extension.tools = (!tools.is_empty()).then_some(tools);
        Arc::new(define_extension(extension))
    }

    #[tokio::test]
    async fn waits_for_a_pending_namespaces_tool_runs_it_once_installed_and_fails_one_the_namespace_never_brings()
     {
        let chat = codemode_chat(Vec::new());
        chat.holds.set_block(false);
        let docs = ToolNamespace {
            name: "docs".to_owned(),
            description: "Docs".to_owned(),
            instructions: None,
            pending: true,
        };
        chat.setup
            .registry
            .install(namespace_extension(&docs, Vec::new()))
            .unwrap();
        chat.setup.faux.set_responses(vec![
            // Spelled differently: the call names the namespace and the rest as written, which resolves once installed.
            script(
                r#"return [await tools.Docs.Search({ text: "a" }), await tools.docs__missing({}).catch((error) => error.message)];"#,
            ),
            done(),
        ]);
        // Hooks see the call under the tool's name, not as the script spelled it.
        let hooked: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen = hooked.clone();
        add_hooks(
            &chat.setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(move |hook_call, _api, _context| {
                    if hook_call.parent.is_some() {
                        seen.lock().push(hook_call.call.name.clone());
                    }
                    async { Ok(None) }.boxed()
                })),
                ..ToolHooks::default()
            },
            None,
        );
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        parked_nested_call(&opened.harness, "docs__Search").await;
        let search = tool(
            "docs__search",
            Arc::new(|args, _, _| {
                let text = args
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                async move { Ok(ToolReturn::Result(text_result(format!("found {text}")))) }.boxed()
            }),
            ToolReplay::Unsafe,
        );
        chat.setup
            .registry
            .install(namespace_extension(&docs, vec![search.clone()]))
            .unwrap();
        parked_nested_call(&opened.harness, "docs__missing").await;
        let connected = ToolNamespace {
            pending: false,
            ..docs.clone()
        };
        chat.setup
            .registry
            .install(namespace_extension(&connected, vec![search]))
            .unwrap();
        submission.wait(&context()).await.unwrap();
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of(
                r#"["found a","Tool docs__missing is not available: docs has no such tool. Its tools: docs__search"]"#,
                false
            )
        );
        assert_eq!(*hooked.lock(), ["docs__search"]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_a_call_to_a_namespace_still_connecting_after_a_minute_saying_so() {
        let chat = codemode_chat(Vec::new());
        chat.holds.set_block(false);
        let now = Arc::new(Mutex::new(chat.setup.now()));
        let clock = now.clone();
        chat.setup.set_now(move || *clock.lock());
        let blender = ToolNamespace {
            name: "blender".to_owned(),
            description: "Blender".to_owned(),
            instructions: None,
            pending: true,
        };
        chat.setup
            .registry
            .install(namespace_extension(&blender, Vec::new()))
            .unwrap();
        chat.setup.faux.set_responses(vec![
            script(r#"return await tools.blender.render({}).catch((error) => error.message);"#),
            done(),
        ]);
        let (opened, _directory) = open_sqlite_chat(&chat, OpenChatOptions::default()).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        parked_nested_call(&opened.harness, "blender__render").await;
        *now.lock() += 61_000.0;
        // Any registry change wakes the parked call to look again.
        chat.setup
            .registry
            .install(Arc::new(define_extension(Extension::new("other"))))
            .unwrap();
        submission.wait(&context()).await.unwrap();
        assert_eq!(
            result_text(opened.root.as_ref()).await,
            result_text_of(
                "Tool blender__render is not available: blender is still connecting after a minute",
                false
            )
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_failed_script_with_its_error_and_the_calls_already_made() {
        let ran = run_script(
            r#"await tools.echo({ text: "a" }); throw new Error("boom");"#,
            None,
        )
        .await;
        assert_eq!(ran.message["isError"], json!(true));
        assert!(ran.text.starts_with("Script failed\n"), "{}", ran.text);
        assert!(ran.text.contains("Error: boom"));
        assert!(
            ran.text
                .contains("Tool calls made before the failure (they are not undone): echo (ok)")
        );
    }

    #[tokio::test]
    async fn finds_tools_with_api_searchtools_describetool_and_describenamespace_and_lists_them_in_all_tools()
     {
        let chat = codemode_chat(Vec::new());
        // The namespace is the extension's: its tools belong to it whatever their names.
        let mut github = Extension::new("mcp:github");
        github.namespace = Some(ToolNamespace {
            name: "github".to_owned(),
            description: "GitHub MCP server".to_owned(),
            instructions: Some("Pass the repository as owner/name.".to_owned()),
            pending: false,
        });
        github.tools = Some(vec![tool(
            "list_issues",
            returning(ToolExecutionResult {
                output: Some(Vec::new().into()),
                ..ToolExecutionResult::default()
            }),
            ToolReplay::Unsafe,
        )]);
        chat.setup
            .registry
            .install(Arc::new(define_extension(github)))
            .unwrap();
        // A namespace without tools yet (a server waiting for sign-in) is described too.
        let mut linear = Extension::new("mcp:linear");
        linear.namespace = Some(ToolNamespace {
            name: "linear".to_owned(),
            description: "Linear: sign in first.".to_owned(),
            instructions: None,
            pending: false,
        });
        chat.setup
            .registry
            .install(Arc::new(define_extension(linear)))
            .unwrap();
        let ran = run_script(
            r#"const found = await searchTools("issues");
			const byInstructions = await searchTools("repository owner");
			const inNamespace = await searchTools("echo", { namespace: "github" });
			return {
				found: found.map((tool) => tool.name),
				byInstructions: byInstructions.map((tool) => tool.name),
				inNamespace,
				described: (await describeTool("echo")).includes("echo(args:"),
				missing: (await describeTool("nope")) ?? null,
				namespace: await describeNamespace("github"),
				empty: await describeNamespace("linear"),
				all: ALL_TOOLS.map((tool) => tool.name).includes("list_issues"),
				api: await api("GitHub", { query: "issues" }),
			};"#,
            Some(chat),
        )
        .await;
        let value: Value = serde_json::from_str(&HEADER.replace(&ran.text, "")).unwrap();
        assert_eq!(
            value,
            json!({
                "found": ["list_issues"],
                "byInstructions": ["list_issues"],
                "inNamespace": [],
                "described": true,
                "missing": null,
                "namespace": {
                    "name": "github",
                    "description": "GitHub MCP server",
                    "instructions": "Pass the repository as owner/name.",
                    "tools": ["list_issues"],
                },
                "empty": { "name": "linear", "description": "Linear: sign in first.", "tools": [] },
                "all": true,
                "api": "// github\n// Pass the repository as owner/name.\n// list_issues\ntools.list_issues(args: { text?: string; id?: number }): Promise<string>;\n\n// best matches for \"issues\"\n// list_issues\ntools.list_issues(args: { text?: string; id?: number }): Promise<string>;",
            })
        );
    }
}

mod durable_code_mode_s_hint_on_direct_calls_of_script_only_tools {
    use pi_durable_rs::MemoryStorage;
    use pi_durable_rs::codemode::codemode::create_codemode_extension;
    use pi_durable_rs::harness::types::{AgentChange, ModelToolsChange, Registry, ToolCaller};

    use super::*;

    const HINT: &str = "Tool grep is not available as a direct tool call: call it from a codemode script, as `await tools.grep(args)`";

    /// What the model got for its call: the text of its result and its diagnostics' messages.
    #[derive(Debug, PartialEq)]
    struct ModelCall {
        text: String,
        diagnostics: Vec<String>,
    }

    /// What runs as the model answers its first request, given the chat's registry.
    type Respond = Arc<dyn Fn(&Arc<dyn Registry>) + Send + Sync>;

    #[derive(Default)]
    struct ModelCallOptions {
        /// What the model is offered, when not every tool.
        model_tools: Option<Vec<ToolRegistration>>,
        respond: Option<Respond>,
    }

    fn script_only(tool: ToolRegistration) -> ToolRegistration {
        ToolRegistration {
            callers: Some(vec![ToolCaller::Tools]),
            ..tool
        }
    }

    fn empty_tool(name: &str) -> ToolRegistration {
        tool(
            name,
            returning(ToolExecutionResult {
                output: Some(Vec::new().into()),
                ..ToolExecutionResult::default()
            }),
            ToolReplay::Safe,
        )
    }

    /// What the model gets for its call `name` with `arguments`, in a chat with the `codemode` extension and `grep`,
    /// which only scripts may call.
    async fn model_call(name: &str, arguments: Value, options: ModelCallOptions) -> ModelCall {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let mut codemode = CodemodeToolOptions::new(Arc::new(sandbox()));
        codemode.models = Some(false);
        setup
            .registry
            .install(Arc::new(create_codemode_extension(codemode)))
            .unwrap();
        add_tool(&setup.registry, script_only(empty_tool("grep")), None);
        let registry = setup.registry.clone();
        let respond = options.respond.clone();
        let name = name.to_owned();
        let arguments = arguments.as_object().cloned().unwrap_or_default();
        setup.faux.set_responses(vec![
            FauxResponseStep::factory(move |_, _, _, _| {
                if let Some(respond) = &respond {
                    respond(&registry);
                }
                Ok(faux_assistant_message(
                    faux_tool_call(
                        &name,
                        arguments.clone(),
                        FauxToolCallOptions {
                            id: Some("d1".to_owned()),
                        },
                    ),
                    FauxAssistantMessageOptions {
                        stop_reason: Some(StopReason::ToolUse),
                        ..FauxAssistantMessageOptions::default()
                    },
                ))
            }),
            done(),
        ]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        if let Some(tools) = options.model_tools {
            root.configure(
                AgentChange {
                    model_tools: Some(Some(ModelToolsChange::Exactly(tools))),
                    ..AgentChange::default()
                },
                &context(),
            )
            .await
            .unwrap();
        }
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let entry = entries
            .iter()
            .find(|candidate| candidate.kind == "pi.tool-result")
            .expect("a tool result")
            .clone();
        harness.close(&context()).await.unwrap();
        let message = serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap();
        let text = if message["role"] == "toolResult" {
            message["content"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| {
                    if item["type"] == "text" {
                        item["text"].as_str().unwrap_or("")
                    } else {
                        ""
                    }
                })
                .collect()
        } else {
            String::new()
        };
        let diagnostics = entry.data.as_ref().unwrap()["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|diagnostic| diagnostic["message"].as_str().unwrap().to_owned())
            .collect();
        ModelCall { text, diagnostics }
    }

    #[tokio::test]
    async fn tells_the_model_to_call_a_tool_only_scripts_may_call_from_a_code_mode_script() {
        assert_eq!(
            model_call("grep", json!({}), ModelCallOptions::default()).await,
            ModelCall {
                text: format!("<harness>\n[error] {HINT}\n</harness>"),
                diagnostics: vec![HINT.to_owned()],
            }
        );
    }

    #[tokio::test]
    async fn leaves_a_tool_no_one_may_call_as_it_was() {
        assert_eq!(
            model_call("nope", json!({}), ModelCallOptions::default())
                .await
                .diagnostics,
            ["Tool nope is not available"]
        );
    }

    #[tokio::test]
    async fn leaves_a_script_only_tool_as_it_was_where_the_model_is_not_offered_code_mode() {
        let options = ModelCallOptions {
            model_tools: Some(Vec::new()),
            ..ModelCallOptions::default()
        };
        assert_eq!(
            model_call("grep", json!({}), options).await.diagnostics,
            ["Tool grep is not available"]
        );
    }

    #[tokio::test]
    async fn leaves_a_tool_installed_during_the_run_as_it_was_the_next_request_offers_it() {
        let options = ModelCallOptions {
            respond: Some(Arc::new(|registry: &Arc<dyn Registry>| {
                add_tool(registry, empty_tool("late"), None);
            })),
            ..ModelCallOptions::default()
        };
        assert_eq!(
            model_call("late", json!({}), options).await.diagnostics,
            ["Tool late is not available"]
        );
    }

    #[tokio::test]
    async fn leaves_a_script_s_call_that_fails_tool_unavailable_as_it_was() {
        // A script-only tool answering as an unavailable one would: only the call being nested keeps the hint away.
        let options = ModelCallOptions {
            respond: Some(Arc::new(|registry: &Arc<dyn Registry>| {
                let unavailable = ToolDiagnostic {
                    severity: ToolDiagnosticSeverity::Error,
                    code: Some("tool_unavailable".to_owned()),
                    message: "Tool proxied is not available".to_owned(),
                    key_order: Default::default(),
                };
                let proxy = tool(
                    "proxy",
                    returning(ToolExecutionResult {
                        output: Some(Vec::new().into()),
                        is_error: Some(true),
                        diagnostics: Some(vec![unavailable]),
                        ..ToolExecutionResult::default()
                    }),
                    ToolReplay::Safe,
                );
                add_tool(registry, script_only(proxy), None);
            })),
            ..ModelCallOptions::default()
        };
        let code = "return await tools.proxy({}).catch((error) => error.message);";
        let ModelCall { text, .. } = model_call("codemode", json!({ "code": code }), options).await;
        assert!(text.contains("Tool proxied is not available"), "{text}");
        assert!(!text.contains("direct tool call"), "{text}");
    }
}
