use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs::documents::AnyDocToken;
use pi_durable_rs::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
use pi_durable_rs::env::{
    BinaryReader, CreateDirOptions, CreateTempFileOptions, DirReader, ExecCommand, ExecutionEnv,
    ExecutionError, ExecutionErrorCode, ExitedProcess, FileContent, FileError, FileInfo,
    FileSystem, FileWatcher, OnFileChange, OpenBinaryReaderOptions, ReadTextLinesOptions,
    RemoveOptions, Shell, ShellExecOptions, ShellExecResult, ShellOutputInfo, ShellOutputSkip,
    ShellOutputStream, ShellOutputWindow, TextLineReader, WatchTarget,
};
use pi_durable_rs::harness::types::{
    Agent, CommitValue, ConversationHandle, Extension, ModelRef, NestedCallOptions, NestedToolCall,
    NestedToolExecutionResult, OutputChunk, OutputRetain, RegistrySnapshot, RetainedOutput,
    SettledTask, ToolCaller, ToolDiagnostic, ToolExecutionApi, ToolExecutionResult,
    ToolOutputLimits, ToolRegistration, ToolReturn, ToolTaskOptions,
};
use pi_durable_rs::signals::{SignalState, SignalToken};
use pi_durable_rs::tools::file_mutation_queue::with_file_mutation_queue;
use pi_durable_rs::tools::image::detect_supported_image_mime_type;
use pi_durable_rs::tools::image_processor::from_base64;
use pi_durable_rs::tools::{
    BashExecution, BashToolOptions, PowerShellToolOptions, ReadToolOptions, create_bash_tool,
    create_coding_tools, create_edit_tool, create_power_shell_tool, create_read_tool,
    create_write_tool,
};
use pi_durable_rs::truncate::DEFAULT_MAX_LINES;
use pi_durable_rs::types::{
    CommitChangeFn, CommitOptions, ConversationId, CreatableTask, DocArgs, DocumentObserver,
    DocumentReader, DocumentWatch, EntryId, JsonObject, TaskId, TaskRecord, WakeReason,
};
use pi_durable_rs_ai::models::Models;
use pi_durable_rs_ai::providers::model_schema::ModelThinkingLevel;
use pi_durable_rs_ai::types::{ImageContent, TextOrImageContent};
use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, Context, with_abort_signal};
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_js::{AbortController, AbortReason, AbortSignal};
use serde_json::json;

fn create_temp_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("pi-durable-tools-")
        .tempdir()
        .unwrap()
}

pub(crate) fn node_env(cwd: &str) -> NodeExecutionEnv {
    NodeExecutionEnv::new(NodeExecutionEnvOptions {
        cwd: cwd.to_owned(),
        ..NodeExecutionEnvOptions::default()
    })
}

/// A `NodeExecutionEnv` in a new temporary directory, which lives as long as the returned guard.
fn create_env() -> (Arc<NodeExecutionEnv>, tempfile::TempDir) {
    let dir = create_temp_dir();
    let env = Arc::new(node_env(&dir.path().to_string_lossy()));
    (env, dir)
}

/// A minimal execution API: the environment, collected output and diagnostics, and nothing durable.
pub(crate) struct FakeApi {
    pub env: Option<Arc<dyn ExecutionEnv>>,
    pub output_window: Option<ShellOutputWindow>,
    /// Every `output()` call: the chunk and what the environment skipped before it.
    pub calls: Mutex<Vec<(String, Option<ShellOutputSkip>)>>,
    pub diagnostics: Mutex<Vec<ToolDiagnostic>>,
    /// The conversation's model and the models it resolves in; `None`: no model.
    pub model: Option<(ModelRef, Arc<dyn Models>)>,
}

pub(crate) fn fake_api(env: Option<Arc<dyn ExecutionEnv>>) -> Arc<FakeApi> {
    Arc::new(FakeApi {
        env,
        output_window: None,
        calls: Mutex::new(Vec::new()),
        diagnostics: Mutex::new(Vec::new()),
        model: None,
    })
}

impl FakeApi {
    fn streamed(&self) -> Vec<String> {
        self.calls
            .lock()
            .iter()
            .map(|(chunk, _)| chunk.clone())
            .collect()
    }
}

impl DocumentReader for FakeApi {
    fn snapshot(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        unreachable!("the tools never call it")
    }
    fn snapshot_as_of(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _at: EntryId,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        unreachable!("the tools never call it")
    }
}

impl DocumentObserver for FakeApi {
    fn watch_doc(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
        unreachable!("the tools never call it")
    }
}

impl pi_durable_rs::harness::parks::ParkCarrier for FakeApi {}

impl ToolExecutionApi for FakeApi {
    fn task_id(&self) -> TaskId {
        TaskId(1)
    }
    fn conversation_id(&self) -> ConversationId {
        ConversationId(1)
    }
    fn call_id(&self) -> &str {
        "call"
    }
    fn caller(&self) -> ToolCaller {
        ToolCaller::Model
    }
    fn wake(&self) -> Option<WakeReason> {
        None
    }
    fn checkpoint(&self) -> Option<JsonValue> {
        None
    }
    fn registry(&self) -> Arc<dyn RegistrySnapshot> {
        unreachable!("the tools never call it")
    }
    /// Without a model, `read` treats it as one that sees images.
    fn agent<'a>(&'a self, _context: &'a Context) -> BoxFuture<'a, Result<Agent, AbortReason>> {
        Box::pin(async move {
            Ok(Agent {
                model: self.model.as_ref().map(|(model, _)| model.clone()),
                thinking_level: ModelThinkingLevel::Off,
                extensions: Vec::new(),
                tools: Vec::new(),
                callable: Vec::new(),
                deferred: Vec::new(),
                sections: Vec::new(),
                instructions: None,
                cwd: None,
                max_turns: None,
                compaction: None,
                cache_retention: None,
            })
        })
    }
    fn models(&self) -> Arc<dyn Models> {
        let (_, models) = self
            .model
            .as_ref()
            .expect("the tools never call it without a model");
        models.clone()
    }
    fn env(&self) -> Option<Arc<dyn ExecutionEnv>> {
        self.env.clone()
    }
    fn now(&self) -> Result<f64, AbortReason> {
        Ok(0.0)
    }
    fn output(
        &self,
        chunk: OutputChunk<'_>,
        skipped: Option<ShellOutputSkip>,
    ) -> Result<(), AbortReason> {
        let text = match chunk {
            OutputChunk::Text(text) => text.to_owned(),
            OutputChunk::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        };
        self.calls.lock().push((text, skipped));
        Ok(())
    }
    fn output_window(&self) -> Option<ShellOutputWindow> {
        self.output_window
    }
    fn retained_output(&self) -> Result<RetainedOutput, AbortReason> {
        Ok(RetainedOutput {
            text: self.streamed().join(""),
            truncated: false,
        })
    }
    fn diagnostic(&self, diagnostic: ToolDiagnostic) -> Result<(), AbortReason> {
        self.diagnostics.lock().push(diagnostic);
        Ok(())
    }
    fn details<'a>(
        &'a self,
        _value: JsonValue,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<(), AbortReason>> {
        Box::pin(async move { Ok(()) })
    }
    fn commit(
        &self,
        _change: CommitChangeFn<'static, CommitValue>,
        _context: &Context,
        _options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<CommitValue, AbortReason>> {
        unreachable!("the tools never call it")
    }
    fn memo<'a>(
        &'a self,
        _name: &'a str,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<JsonValue>, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
    fn memo_or<'a>(
        &'a self,
        _name: &'a str,
        _candidate: JsonValue,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<JsonValue, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
    fn read_signal<'a>(
        &'a self,
        _token: &'a SignalToken,
        _key: &'a str,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<SignalState>, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
    fn create_task<'a>(
        &'a self,
        _task: &'a dyn CreatableTask,
        _input: JsonValue,
        _options: ToolTaskOptions,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<TaskId, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
    fn get_task<'a>(
        &'a self,
        _id: TaskId,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<TaskRecord>, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
    fn wait_for_task<'a>(
        &'a self,
        _id: TaskId,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<SettledTask, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
    fn conversation<'a>(
        &'a self,
        _id: ConversationId,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
    fn execute_tool<'a>(
        &'a self,
        _name: &'a str,
        _args: JsonValue,
        _context: &'a Context,
        _options: Option<NestedCallOptions>,
    ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
    fn execute_tool_started<'a>(
        &'a self,
        _name: &'a str,
        _args: JsonValue,
        _context: &'a Context,
        _options: Option<NestedCallOptions>,
    ) -> BoxFuture<'a, Result<Arc<dyn NestedToolCall>, AbortReason>> {
        Box::pin(async move { unreachable!("the tools never call it") })
    }
}

/// A tool's result with what it streamed and reported first.
struct Ran {
    result: ToolExecutionResult,
    streamed: Vec<String>,
    reported: Vec<ToolDiagnostic>,
}

async fn run(
    tool: &ToolRegistration,
    args: JsonValue,
    env: Option<Arc<dyn ExecutionEnv>>,
    context: Option<Context>,
) -> Result<Ran, AbortReason> {
    let api = fake_api(env);
    let context = context.unwrap_or_else(|| BACKGROUND_CONTEXT.clone());
    // The coding tools never park.
    let ToolReturn::Result(result) = (tool.execute)(args, api.clone(), context).await? else {
        panic!("the coding tools never park")
    };
    Ok(Ran {
        result,
        streamed: api.streamed(),
        reported: api.diagnostics.lock().clone(),
    })
}

/// Run a tool expected to throw; returns the error with what it streamed and reported first.
struct Failed {
    error: AbortReason,
    #[allow(dead_code)]
    streamed: Vec<String>,
    reported: Vec<ToolDiagnostic>,
}

async fn run_failing(
    tool: &ToolRegistration,
    args: JsonValue,
    env: Arc<dyn ExecutionEnv>,
) -> Failed {
    let api = fake_api(Some(env));
    match (tool.execute)(args, api.clone(), BACKGROUND_CONTEXT.clone()).await {
        Ok(_) => panic!("Expected the tool to throw"),
        Err(error) => Failed {
            error,
            streamed: api.streamed(),
            reported: api.diagnostics.lock().clone(),
        },
    }
}

fn text_output(result: &ToolExecutionResult) -> String {
    result
        .output
        .iter()
        .flat_map(|output| output.iter())
        .filter_map(|part| match part {
            TextOrImageContent::Text(text) => Some(text.text.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn diagnostic_text(result: &ToolExecutionResult) -> String {
    result
        .diagnostics
        .iter()
        .flatten()
        .map(|diagnostic| diagnostic.message.clone())
        .collect::<Vec<_>>()
        .join("\n")
}

/// A promise resolved from outside.
#[derive(Clone)]
struct Deferred(Arc<tokio::sync::watch::Sender<bool>>);

impl Deferred {
    fn new() -> Self {
        Self(Arc::new(tokio::sync::watch::channel(false).0))
    }

    fn resolve(&self) {
        self.0.send_replace(true);
    }

    async fn wait(&self) {
        let mut receiver = self.0.subscribe();
        receiver.wait_for(|resolved| *resolved).await.unwrap();
    }
}

async fn delay(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

/// The methods a test environment changes; each defaults to the `NodeExecutionEnv`'s own.
#[async_trait]
pub(crate) trait Hooks: Send + Sync + 'static {
    fn id(&self) -> Option<&str> {
        None
    }

    async fn absolute_path(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        context: &Context,
    ) -> Result<String, FileError> {
        env.absolute_path(path, context).await
    }

    async fn exists(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        context: &Context,
    ) -> Result<bool, FileError> {
        env.exists(path, context).await
    }

    async fn read_text_file(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        context: &Context,
    ) -> Result<String, FileError> {
        env.read_text_file(path, context).await
    }

    async fn write_file(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError> {
        env.write_file(path, content, context).await
    }

    async fn open_binary_reader(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        options: Option<OpenBinaryReaderOptions>,
        context: &Context,
    ) -> Result<Box<dyn BinaryReader>, FileError> {
        env.open_binary_reader(path, options, context).await
    }

    async fn exec(
        &self,
        env: &NodeExecutionEnv,
        command: ExecCommand,
        options: Option<ShellExecOptions>,
        context: &Context,
    ) -> Result<ShellExecResult, ExecutionError> {
        env.exec(command, options, context).await
    }
}

/// A `NodeExecutionEnv` with some methods replaced by `hooks`.
pub(crate) struct HookEnv<H> {
    pub(crate) inner: NodeExecutionEnv,
    pub(crate) hooks: H,
    _dir: Option<Arc<tempfile::TempDir>>,
}

impl<H: Hooks> HookEnv<H> {
    pub(crate) fn new(cwd: &str, hooks: H) -> Arc<Self> {
        Self::over(node_env(cwd), hooks)
    }

    pub(crate) fn over(inner: NodeExecutionEnv, hooks: H) -> Arc<Self> {
        Arc::new(Self {
            inner,
            hooks,
            _dir: None,
        })
    }

    /// In a new temporary directory, removed with the environment.
    fn temp(hooks: H) -> Arc<Self> {
        let dir = create_temp_dir();
        Arc::new(Self {
            inner: node_env(&dir.path().to_string_lossy()),
            hooks,
            _dir: Some(Arc::new(dir)),
        })
    }
}

#[async_trait]
impl<H: Hooks> FileSystem for HookEnv<H> {
    fn id(&self) -> &str {
        self.hooks.id().unwrap_or_else(|| self.inner.id())
    }
    fn cwd(&self) -> &str {
        self.inner.cwd()
    }
    async fn absolute_path(&self, path: &str, context: &Context) -> Result<String, FileError> {
        self.hooks.absolute_path(&self.inner, path, context).await
    }
    async fn join_path(&self, parts: &[&str], context: &Context) -> Result<String, FileError> {
        self.inner.join_path(parts, context).await
    }
    async fn read_text_file(&self, path: &str, context: &Context) -> Result<String, FileError> {
        self.hooks.read_text_file(&self.inner, path, context).await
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
        self.hooks
            .open_binary_reader(&self.inner, path, options, context)
            .await
    }
    async fn write_file(
        &self,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError> {
        self.hooks
            .write_file(&self.inner, path, content, context)
            .await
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
        self.hooks.exists(&self.inner, path, context).await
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
impl<H: Hooks> Shell for HookEnv<H> {
    async fn exec(
        &self,
        command: ExecCommand,
        options: Option<ShellExecOptions>,
        context: &Context,
    ) -> Result<ShellExecResult, ExecutionError> {
        self.hooks
            .exec(&self.inner, command, options, context)
            .await
    }
}

#[async_trait]
impl<H: Hooks> ExecutionEnv for HookEnv<H> {
    async fn cleanup(&self, context: &Context) {
        self.inner.cleanup(context).await
    }
}

struct SlowRead;

#[async_trait]
impl Hooks for SlowRead {
    async fn read_text_file(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        context: &Context,
    ) -> Result<String, FileError> {
        delay(20).await;
        env.read_text_file(path, context).await
    }
}

#[derive(Default)]
struct BlockingWrite {
    id: Option<String>,
    first_write_started: DeferredSlot,
    finish_first_write: DeferredSlot,
    second_write_started: AtomicBool,
}

/// A `Deferred` with a default.
struct DeferredSlot(Deferred);

impl Default for DeferredSlot {
    fn default() -> Self {
        Self(Deferred::new())
    }
}

impl std::ops::Deref for DeferredSlot {
    type Target = Deferred;
    fn deref(&self) -> &Deferred {
        &self.0
    }
}

#[async_trait]
impl Hooks for BlockingWrite {
    fn id(&self) -> Option<&str> {
        self.id.as_deref()
    }

    async fn write_file(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError> {
        if content.as_bytes() == b"first\n" {
            self.first_write_started.resolve();
            self.finish_first_write.wait().await;
        } else if content.as_bytes() == b"second\n" {
            self.second_write_started.store(true, Ordering::SeqCst);
        }
        env.write_file(path, content, context).await
    }
}

#[derive(Default)]
struct BlockingEdit {
    first_edit_write_started: DeferredSlot,
    finish_first_edit_write: DeferredSlot,
    first_edit_write_settled: AtomicBool,
    second_edit_write_started: AtomicBool,
}

#[async_trait]
impl Hooks for BlockingEdit {
    async fn write_file(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError> {
        if content.as_bytes() == b"ALPHA\nbeta\n" {
            self.first_edit_write_started.resolve();
            self.finish_first_edit_write.wait().await;
            let result = env.write_file(path, content, &BACKGROUND_CONTEXT).await;
            self.first_edit_write_settled.store(true, Ordering::SeqCst);
            return result;
        }
        if content.as_bytes() == b"ALPHA\nBETA\n" || content.as_bytes() == b"alpha\nBETA\n" {
            self.second_edit_write_started.store(true, Ordering::SeqCst);
        }
        env.write_file(path, content, context).await
    }
}

const TRUNCATED_OUTPUT_LINES: usize = DEFAULT_MAX_LINES + 1;

struct TimeoutOutput;

#[async_trait]
impl Hooks for TimeoutOutput {
    async fn exec(
        &self,
        env: &NodeExecutionEnv,
        _command: ExecCommand,
        options: Option<ShellExecOptions>,
        context: &Context,
    ) -> Result<ShellExecResult, ExecutionError> {
        let output = format!(
            "{}\n",
            (1..=TRUNCATED_OUTPUT_LINES)
                .map(|index| format!("line-{index}"))
                .collect::<Vec<_>>()
                .join("\n")
        );
        let spill_path = env
            .create_temp_file(
                Some(CreateTempFileOptions {
                    prefix: Some("timeout-".to_owned()),
                    suffix: Some(".log".to_owned()),
                }),
                context,
            )
            .await
            .unwrap();
        env.write_file(&spill_path, (&output).into(), context)
            .await
            .unwrap();
        let options = options.unwrap_or_default();
        if let Some(on_output) = &options.on_output {
            on_output(
                &output,
                context,
                &ShellOutputInfo {
                    stream: ShellOutputStream::Stdout,
                    skipped: None,
                },
            )
            .map_err(|cause| {
                ExecutionError::new(
                    ExecutionErrorCode::CallbackError,
                    cause.to_string(),
                    Some(cause),
                )
            })?;
        }
        let timeout = options.timeout.map_or_else(
            || "undefined".to_owned(),
            pi_durable_rs_js::number_to_string,
        );
        let mut error = ExecutionError::new(
            ExecutionErrorCode::Timeout,
            format!("timeout:{timeout}"),
            None,
        );
        error.spill_path = Some(spill_path);
        Err(error)
    }
}

/// Times out every command as an environment does whose shell exited with code 3 after 0.24 s.
struct ExitedBeforeTimeout;

#[async_trait]
impl Hooks for ExitedBeforeTimeout {
    async fn exec(
        &self,
        _env: &NodeExecutionEnv,
        _command: ExecCommand,
        _options: Option<ShellExecOptions>,
        _context: &Context,
    ) -> Result<ShellExecResult, ExecutionError> {
        let mut error = ExecutionError::new(ExecutionErrorCode::Timeout, "timeout:1", None);
        error.exited = Some(ExitedProcess {
            exit_code: 3,
            after_ms: 240.0,
        });
        Err(error)
    }
}

fn as_env<E: ExecutionEnv + 'static>(env: &Arc<E>) -> Option<Arc<dyn ExecutionEnv>> {
    Some(env.clone())
}

async fn read_file(env: &dyn ExecutionEnv, path: &str) -> String {
    env.read_text_file(path, &BACKGROUND_CONTEXT).await.unwrap()
}

async fn write(env: &dyn ExecutionEnv, path: &str, content: &str) {
    env.write_file(path, content.into(), &BACKGROUND_CONTEXT)
        .await
        .unwrap();
}

pub(crate) fn symlink(target: &str, link: &str) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, link).unwrap();
    // Windows has a call per kind of target. Make the link relative to its own directory, as Unix reads it.
    #[cfg(windows)]
    {
        let link = std::path::Path::new(link);
        let resolved = link.parent().unwrap().join(target);
        if resolved.is_dir() {
            std::os::windows::fs::symlink_dir(target, link).unwrap();
        } else {
            std::os::windows::fs::symlink_file(target, link).unwrap();
        }
    }
}

/// `applyPatch(source, patch)` for the unified patches `edit` writes: every hunk's context and removed lines must match.
fn apply_patch(source: &str, patch: &str) -> Option<String> {
    let lines: Vec<&str> = source.split_inclusive('\n').collect();
    let mut out = String::new();
    let mut position = 0;
    let mut patch_lines = patch.lines().peekable();
    while let Some(line) = patch_lines.next() {
        let Some(header) = line.strip_prefix("@@ -") else {
            continue;
        };
        let start: usize = header.split([',', ' ']).next()?.parse().ok()?;
        let hunk_start = start.saturating_sub(1);
        while position < hunk_start {
            out.push_str(lines.get(position)?);
            position += 1;
        }
        while let Some(body) = patch_lines.peek() {
            if body.starts_with("@@") {
                break;
            }
            let body = patch_lines.next()?;
            if let Some(text) = body.strip_prefix(' ') {
                if lines.get(position)?.trim_end_matches('\n') != text {
                    return None;
                }
                out.push_str(lines[position]);
                position += 1;
            } else if let Some(text) = body.strip_prefix('-') {
                if lines.get(position)?.trim_end_matches('\n') != text {
                    return None;
                }
                position += 1;
            } else if let Some(text) = body.strip_prefix('+') {
                out.push_str(text);
                out.push('\n');
            }
        }
    }
    for line in &lines[position..] {
        out.push_str(line);
    }
    Some(out)
}

mod durable_tools {
    use super::*;

    #[tokio::test]
    async fn fail_with_an_ordinary_error_when_no_environment_is_configured() {
        let error = run(
            &create_read_tool(ReadToolOptions::default()),
            json!({ "path": "x" }),
            None,
            None,
        )
        .await
        .err()
        .unwrap();
        assert!(error.to_string().contains("No execution environment"));
    }

    mod read {
        use super::*;

        #[test]
        fn detects_the_complete_gif87a_signature() {
            assert_eq!(
                detect_supported_image_mime_type(b"GIF87a"),
                Some("image/gif")
            );
        }

        #[test]
        fn detects_the_complete_gif89a_signature() {
            assert_eq!(
                detect_supported_image_mime_type(b"GIF89a"),
                Some("image/gif")
            );
        }

        #[tokio::test]
        async fn reads_text_with_offsets_and_limits_and_reports_continuation_as_a_diagnostic() {
            let (env, _dir) = create_env();
            let content = (1..=100)
                .map(|index| format!("Line {index}"))
                .collect::<Vec<_>>()
                .join("\n");
            write(&*env, "test.txt", &content).await;
            let ran = run(
                &create_read_tool(ReadToolOptions::default()),
                json!({ "path": "test.txt", "offset": 41, "limit": 20 }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            let output = text_output(&ran.result);
            assert!(!output.contains("Line 40"));
            assert!(output.contains("Line 41"));
            assert!(output.contains("Line 60"));
            assert!(!output.contains("Line 61"));
            assert!(!output.contains("more lines"));
            assert_eq!(
                diagnostic_text(&ran.result),
                "40 more lines in file. Use offset=61 to continue."
            );
        }

        #[tokio::test]
        async fn truncates_large_text_by_line_count() {
            let (env, _dir) = create_env();
            let content = (1..=2500)
                .map(|index| format!("Line {index}"))
                .collect::<Vec<_>>()
                .join("\n");
            write(&*env, "large.txt", &content).await;
            let ran = run(
                &create_read_tool(ReadToolOptions::default()),
                json!({ "path": "large.txt" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(
                diagnostic_text(&ran.result),
                "Showing lines 1-2000 of 2500. Use offset=2001 to continue."
            );
            assert_eq!(
                ran.result.diagnostics.as_ref().unwrap()[0].code.as_deref(),
                Some("truncated")
            );
            let truncation = &ran.result.details.as_ref().unwrap()["truncation"];
            assert_eq!(truncation["truncated"], json!(true));
            assert_eq!(truncation["truncatedBy"], json!("lines"));
            assert_eq!(truncation["totalLines"], json!(2500));
            assert_eq!(truncation["outputLines"], json!(2000));
        }

        #[tokio::test]
        async fn does_not_count_a_trailing_newline_as_an_extra_line_at_the_truncation_limit() {
            let (env, _dir) = create_env();
            let content = format!("{}\n", vec!["x"; 2000].join("\n"));
            write(&*env, "exact.txt", &content).await;
            let ran = run(
                &create_read_tool(ReadToolOptions::default()),
                json!({ "path": "exact.txt" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(ran.result.details, None);
            assert_eq!(ran.result.diagnostics, Some(Vec::new()));
        }

        #[tokio::test]
        async fn shows_the_start_of_a_line_longer_than_the_byte_limit() {
            let (env, _dir) = create_env();
            write(
                &*env,
                "long.txt",
                &format!("{}\nnext\n", "é".repeat(40_000)),
            )
            .await;
            let ran = run(
                &create_read_tool(ReadToolOptions::default()),
                json!({ "path": "long.txt" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            let text = text_output(&ran.result);
            // Two-byte characters: the cut lands on a character boundary at or below the limit.
            assert_eq!(text, "é".repeat(25_600));
            assert_eq!(
                diagnostic_text(&ran.result),
                "Line 1 is 78.1KB, exceeds the 50.0KB limit; showing its first 50.0KB. Use bash: sed -n '1p' long.txt | tail -c +51201"
            );
            let truncation = &ran.result.details.as_ref().unwrap()["truncation"];
            assert_eq!(truncation["truncated"], json!(true));
            assert_eq!(truncation["firstLineExceedsLimit"], json!(true));
            assert_eq!(truncation["outputBytes"], json!(51_200));
            assert_eq!(truncation["outputLines"], json!(1));
            assert!(truncation.get("content").is_none());
        }

        #[tokio::test]
        async fn truncates_by_the_line_and_byte_limits_it_was_made_with_and_says_them_in_its_description()
         {
            let (env, _dir) = create_env();
            let lines = (1..=100)
                .map(|index| format!("Line {index}"))
                .collect::<Vec<_>>()
                .join("\n");
            write(&*env, "lines.txt", &lines).await;
            let by_lines = create_read_tool(ReadToolOptions {
                max_lines: Some(10),
                ..ReadToolOptions::default()
            });
            assert!(
                by_lines
                    .description
                    .contains("truncated to 10 lines or 50KB")
            );
            assert_eq!(
                by_lines.output_limits,
                Some(ToolOutputLimits {
                    max_lines: Some(10.0),
                    max_bytes: Some(50.0 * 1024.0),
                    retain: None,
                })
            );
            let result = run(
                &by_lines,
                json!({ "path": "lines.txt" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap()
            .result;
            assert_eq!(text_output(&result).split('\n').count(), 10);
            assert_eq!(
                diagnostic_text(&result),
                "Showing lines 1-10 of 100. Use offset=11 to continue."
            );
            let by_bytes = create_read_tool(ReadToolOptions {
                max_bytes: Some(64),
                ..ReadToolOptions::default()
            });
            assert!(
                by_bytes
                    .description
                    .contains("truncated to 2000 lines or 64B")
            );
            let cut = run(
                &by_bytes,
                json!({ "path": "lines.txt" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap()
            .result;
            assert!(text_output(&cut).len() <= 64);
            let message = diagnostic_text(&cut);
            assert!(
                regex::Regex::new(r"^Showing lines 1-\d+ of 100 \(64B limit\)")
                    .unwrap()
                    .is_match(&message),
                "{message}"
            );
            // More than the defaults: a read past 2000 lines returns them all.
            let large = (1..=2500)
                .map(|index| format!("Line {index}"))
                .collect::<Vec<_>>()
                .join("\n");
            write(&*env, "large.txt", &large).await;
            let whole = run(
                &create_read_tool(ReadToolOptions {
                    max_lines: Some(5000),
                    ..ReadToolOptions::default()
                }),
                json!({ "path": "large.txt" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap()
            .result;
            assert!(text_output(&whole).contains("Line 2500"));
            assert_eq!(
                result.diagnostics.as_ref().unwrap()[0].code.as_deref(),
                Some("truncated")
            );
            assert_eq!(whole.diagnostics, Some(Vec::new()));
        }

        #[tokio::test]
        async fn rejects_offsets_beyond_the_file() {
            let (env, _dir) = create_env();
            write(&*env, "short.txt", "one\ntwo\nthree").await;
            let error = run(
                &create_read_tool(ReadToolOptions::default()),
                json!({ "path": "short.txt", "offset": 100 }),
                as_env(&env),
                None,
            )
            .await
            .err()
            .unwrap();
            assert!(
                error
                    .to_string()
                    .contains("Offset 100 is beyond end of file (3 lines total)")
            );
        }

        /// Appends to the log before every read, as a busy writer would.
        struct GrowingReader {
            inner: Box<dyn BinaryReader>,
            log_path: String,
        }

        #[async_trait]
        impl BinaryReader for GrowingReader {
            async fn info(&self, context: &Context) -> Result<FileInfo, FileError> {
                self.inner.info(context).await
            }
            async fn read(
                &self,
                offset: f64,
                length: f64,
                context: &Context,
            ) -> Result<Vec<u8>, FileError> {
                use std::io::Write;
                std::fs::OpenOptions::new()
                    .append(true)
                    .open(&self.log_path)
                    .unwrap()
                    .write_all(b"more\n")
                    .unwrap();
                self.inner.read(offset, length, context).await
            }
            async fn scan_lines(
                &self,
                options: pi_durable_rs::env::ScanLinesOptions,
                context: &Context,
            ) -> Result<pi_durable_rs::env::LineScan, FileError> {
                self.inner.scan_lines(options, context).await
            }
            async fn close(&self, context: &Context) {
                self.inner.close(context).await
            }
        }

        struct Growing {
            log_path: String,
        }

        #[async_trait]
        impl Hooks for Growing {
            async fn open_binary_reader(
                &self,
                env: &NodeExecutionEnv,
                path: &str,
                options: Option<OpenBinaryReaderOptions>,
                context: &Context,
            ) -> Result<Box<dyn BinaryReader>, FileError> {
                let inner = env.open_binary_reader(path, options, context).await?;
                Ok(Box::new(GrowingReader {
                    inner,
                    log_path: self.log_path.clone(),
                }))
            }
        }

        #[tokio::test]
        async fn reads_a_log_that_grows_while_it_is_read() {
            let dir = create_temp_dir();
            let cwd = dir.path().to_string_lossy().into_owned();
            let log_path = format!("{cwd}/app.log");
            // Every read appends, as a busy writer would; the scanned lines stay as they were.
            let growing = HookEnv::new(&cwd, Growing { log_path });
            write(&*growing, "app.log", "one\ntwo\n").await;
            let ran = run(
                &create_read_tool(ReadToolOptions::default()),
                json!({ "path": "app.log", "limit": 2 }),
                as_env(&growing),
                None,
            )
            .await
            .unwrap();
            assert_eq!(text_output(&ran.result), "one\ntwo");
        }

        #[tokio::test]
        async fn returns_images_by_content_as_one_image_block() {
            let (env, _dir) = create_env();
            let data = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGD4DwABBAEAX+XDSwAAAABJRU5ErkJggg==";
            let bytes = from_base64(data).unwrap();
            env.write_file("image.txt", (&bytes).into(), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            let ran = run(
                &create_read_tool(ReadToolOptions::default()),
                json!({ "path": "image.txt" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(
                ran.result.output,
                Some(
                    vec![TextOrImageContent::Image(ImageContent::new(
                        data,
                        "image/png"
                    ))]
                    .into()
                )
            );
            assert_eq!(ran.result.is_error, None);
            assert_eq!(
                diagnostic_text(&ran.result),
                "Read image file image.txt [image/png]."
            );
        }
    }

    mod write {
        use super::*;

        #[test]
        fn names_the_file_it_writes_as_a_call_s_subject_for_callers_that_list_their_calls() {
            let subject = create_write_tool().subject.unwrap();
            let args = json!({ "path": "src/a.ts", "content": "x".repeat(10_000) });
            assert_eq!(
                JsonValue::Object(subject(args.as_object().unwrap(), None).unwrap()),
                json!({ "path": "src/a.ts" })
            );
        }

        #[tokio::test]
        async fn writes_files_and_creates_parent_directories() {
            let (env, _dir) = create_env();
            let ran = run(
                &create_write_tool(),
                json!({ "path": "nested/dir/file.txt", "content": "hello" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(
                text_output(&ran.result),
                "Successfully wrote to nested/dir/file.txt"
            );
            assert_eq!(read_file(&*env, "nested/dir/file.txt").await, "hello");
        }

        #[tokio::test]
        async fn keeps_the_mutation_queue_locked_until_an_aborted_write_settles() {
            let env = HookEnv::temp(BlockingWrite::default());
            let tool = Arc::new(create_write_tool());
            let controller = AbortController::new();
            let first_write = tokio::spawn({
                let (tool, env) = (tool.clone(), env.clone());
                let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
                async move {
                    run(
                        &tool,
                        json!({ "path": "file.txt", "content": "first\n" }),
                        as_env(&env),
                        Some(context),
                    )
                    .await
                    .map(|_| ())
                }
            });
            env.hooks.first_write_started.wait().await;
            controller.abort(None);
            let second_write = tokio::spawn({
                let (tool, env) = (tool.clone(), env.clone());
                async move {
                    run(
                        &tool,
                        json!({ "path": "file.txt", "content": "second\n" }),
                        as_env(&env),
                        None,
                    )
                    .await
                    .map(|_| ())
                }
            });
            delay(20).await;
            assert!(!env.hooks.second_write_started.load(Ordering::SeqCst));
            env.hooks.finish_first_write.resolve();
            assert!(first_write.await.unwrap().is_err());
            second_write.await.unwrap().unwrap();
            assert_eq!(read_file(&*env, "file.txt").await, "second\n");
        }
    }

    mod edit {
        use super::*;

        #[test]
        fn names_the_file_it_edits_as_a_call_s_subject_for_callers_that_list_their_calls() {
            let subject = create_edit_tool().subject.unwrap();
            let args = json!({ "path": "src/a.ts", "edits": [{ "oldText": "a".repeat(5000), "newText": "b" }] });
            assert_eq!(
                JsonValue::Object(subject(args.as_object().unwrap(), None).unwrap()),
                json!({ "path": "src/a.ts" })
            );
        }

        #[tokio::test]
        async fn applies_disjoint_edits_and_returns_both_diff_formats() {
            let (env, _dir) = create_env();
            let original = "alpha\nbeta\ngamma\ndelta\n";
            write(&*env, "edit.txt", original).await;
            let ran = run(
                &create_edit_tool(),
                json!({
                    "path": "edit.txt",
                    "edits": [
                        { "oldText": "alpha\n", "newText": "ALPHA\n" },
                        { "oldText": "gamma\n", "newText": "GAMMA\n" },
                    ],
                }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            let details = ran.result.details.as_ref().unwrap();
            let diff = details["diff"].as_str().unwrap();
            let patch = details["patch"].as_str().unwrap();
            assert_eq!(
                text_output(&ran.result),
                "Successfully replaced 2 block(s) in edit.txt."
            );
            assert!(diff.contains("ALPHA"));
            assert!(diff.contains("GAMMA"));
            assert_eq!(
                apply_patch(original, patch).as_deref(),
                Some("ALPHA\nbeta\nGAMMA\ndelta\n")
            );
            assert_eq!(
                read_file(&*env, "edit.txt").await,
                "ALPHA\nbeta\nGAMMA\ndelta\n"
            );
        }

        #[test]
        fn repairs_edits_sent_as_a_json_string_a_single_object_or_top_level_oldtext_newtext_without_mutating_them()
         {
            let tool = create_edit_tool();
            let prepare = tool.prepare_arguments.as_ref().unwrap();
            let edit = json!({ "oldText": "a", "newText": "b" });
            let as_string =
                json!({ "path": "f", "edits": pi_durable_rs_js::stringify(&json!([edit])) });
            assert_eq!(
                prepare(&as_string).unwrap(),
                json!({ "path": "f", "edits": [edit] })
            );
            assert_eq!(
                as_string["edits"],
                json!(pi_durable_rs_js::stringify(&json!([edit])))
            );
            assert_eq!(
                prepare(&json!({ "path": "f", "edits": pi_durable_rs_js::stringify(&edit) }))
                    .unwrap(),
                json!({ "path": "f", "edits": [edit] })
            );
            assert_eq!(
                prepare(&json!({ "path": "f", "edits": edit })).unwrap(),
                json!({ "path": "f", "edits": [edit] })
            );
            assert_eq!(
                prepare(&json!({ "path": "f", "edits": [edit], "oldText": "c", "newText": "d" }))
                    .unwrap(),
                json!({ "path": "f", "edits": [edit, { "oldText": "c", "newText": "d" }] })
            );
            assert_eq!(
                prepare(&json!({ "path": "f", "edits": "not json" })).unwrap(),
                json!({ "path": "f", "edits": "not json" })
            );
        }

        #[tokio::test]
        async fn matches_all_edits_against_the_original_and_rejects_overlaps() {
            let (env, _dir) = create_env();
            write(&*env, "edit.txt", "one\ntwo\nthree\n").await;
            let error = run(
                &create_edit_tool(),
                json!({
                    "path": "edit.txt",
                    "edits": [
                        { "oldText": "one\ntwo\n", "newText": "ONE\nTWO\n" },
                        { "oldText": "two\nthree\n", "newText": "TWO\nTHREE\n" },
                    ],
                }),
                as_env(&env),
                None,
            )
            .await
            .err()
            .unwrap();
            assert!(error.to_string().contains("overlap"));
            assert_eq!(read_file(&*env, "edit.txt").await, "one\ntwo\nthree\n");
        }

        #[tokio::test]
        async fn rejects_missing_and_duplicate_target_text() {
            let (env, _dir) = create_env();
            write(&*env, "edit.txt", "foo foo foo").await;
            let tool = create_edit_tool();
            let error = run(
                &tool,
                json!({ "path": "edit.txt", "edits": [{ "oldText": "bar", "newText": "baz" }] }),
                as_env(&env),
                None,
            )
            .await
            .err()
            .unwrap();
            assert!(
                error.to_string().contains("Could not find the exact text"),
                "{error}"
            );
            let error = run(
                &tool,
                json!({ "path": "edit.txt", "edits": [{ "oldText": "foo", "newText": "bar" }] }),
                as_env(&env),
                None,
            )
            .await
            .err()
            .unwrap();
            assert!(error.to_string().contains("Found 3 occurrences"), "{error}");
        }

        #[tokio::test]
        async fn keeps_the_mutation_queue_locked_until_an_aborted_edit_write_settles() {
            let env = HookEnv::temp(BlockingEdit::default());
            write(&*env, "file.txt", "alpha\nbeta\n").await;
            let tool = Arc::new(create_edit_tool());
            let controller = AbortController::new();
            let first_edit = tokio::spawn({
                let (tool, env) = (tool.clone(), env.clone());
                let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
                async move {
                    run(
                        &tool,
                        json!({ "path": "file.txt", "edits": [{ "oldText": "alpha", "newText": "ALPHA" }] }),
                        as_env(&env),
                        Some(context),
                    )
                    .await
                    .map(|_| ())
                }
            });
            env.hooks.first_edit_write_started.wait().await;
            controller.abort(None);
            let second_edit = tokio::spawn({
                let (tool, env) = (tool.clone(), env.clone());
                async move {
                    run(
                        &tool,
                        json!({ "path": "file.txt", "edits": [{ "oldText": "beta", "newText": "BETA" }] }),
                        as_env(&env),
                        None,
                    )
                    .await
                    .map(|_| ())
                }
            });
            delay(20).await;
            assert!(!env.hooks.second_edit_write_started.load(Ordering::SeqCst));
            env.hooks.finish_first_edit_write.resolve();
            let error = first_edit.await.unwrap().err().unwrap();
            assert!(error.to_string().contains("Operation aborted"), "{error}");
            second_edit.await.unwrap().unwrap();
            assert!(env.hooks.first_edit_write_settled.load(Ordering::SeqCst));
            assert_eq!(read_file(&*env, "file.txt").await, "ALPHA\nBETA\n");
        }

        #[tokio::test]
        async fn serializes_concurrent_edits_through_canonical_and_symlink_paths() {
            let env = HookEnv::temp(SlowRead);
            write(&*env, "target.txt", "alpha\nbeta\ngamma\n").await;
            symlink("target.txt", &format!("{}/link.txt", env.cwd()));
            let tool = create_edit_tool();
            let (first, second) = tokio::join!(
                run(
                    &tool,
                    json!({ "path": "target.txt", "edits": [{ "oldText": "alpha", "newText": "ALPHA" }] }),
                    as_env(&env),
                    None,
                ),
                run(
                    &tool,
                    json!({ "path": "link.txt", "edits": [{ "oldText": "beta", "newText": "BETA" }] }),
                    as_env(&env),
                    None,
                ),
            );
            first.unwrap();
            second.unwrap();
            assert_eq!(read_file(&*env, "target.txt").await, "ALPHA\nBETA\ngamma\n");
        }

        #[tokio::test]
        async fn serializes_edits_of_one_file_across_environment_objects_of_one_file_system() {
            let dir = create_temp_dir();
            let cwd = dir.path().to_string_lossy().into_owned();
            let first = HookEnv::new(&cwd, SlowRead);
            let second = HookEnv::new(&cwd, SlowRead);
            write(&*first, "file.txt", "alpha\nbeta\n").await;
            let tool = create_edit_tool();
            let (a, b) = tokio::join!(
                run(
                    &tool,
                    json!({ "path": "file.txt", "edits": [{ "oldText": "alpha", "newText": "ALPHA" }] }),
                    as_env(&first),
                    None,
                ),
                run(
                    &tool,
                    json!({ "path": "file.txt", "edits": [{ "oldText": "beta", "newText": "BETA" }] }),
                    as_env(&second),
                    None,
                ),
            );
            a.unwrap();
            b.unwrap();
            assert_eq!(read_file(&*first, "file.txt").await, "ALPHA\nBETA\n");
        }

        #[tokio::test]
        async fn serializes_a_new_file_created_through_a_symlinked_directory_with_its_canonical_path()
         {
            let env = HookEnv::temp(BlockingWrite::default());
            std::fs::create_dir(format!("{}/real", env.cwd())).unwrap();
            symlink(
                &format!("{}/real", env.cwd()),
                &format!("{}/link", env.cwd()),
            );
            let tool = Arc::new(create_write_tool());
            let first = tokio::spawn({
                let (tool, env) = (tool.clone(), env.clone());
                async move {
                    run(
                        &tool,
                        json!({ "path": "link/new.txt", "content": "first\n" }),
                        as_env(&env),
                        None,
                    )
                    .await
                    .map(|_| ())
                }
            });
            env.hooks.first_write_started.wait().await;
            let second = tokio::spawn({
                let (tool, env) = (tool.clone(), env.clone());
                async move {
                    run(
                        &tool,
                        json!({ "path": "real/new.txt", "content": "second\n" }),
                        as_env(&env),
                        None,
                    )
                    .await
                    .map(|_| ())
                }
            });
            delay(20).await;
            assert!(!env.hooks.second_write_started.load(Ordering::SeqCst));
            env.hooks.finish_first_write.resolve();
            first.await.unwrap().unwrap();
            second.await.unwrap().unwrap();
            assert_eq!(read_file(&*env, "real/new.txt").await, "second\n");
        }

        #[tokio::test]
        async fn keys_a_missing_file_whose_name_contains_a_backslash_like_the_created_file() {
            let (env, _dir) = create_env();
            let created = Deferred::new();
            let release = Deferred::new();
            let first = tokio::spawn({
                let (env, created, release) = (env.clone(), created.clone(), release.clone());
                async move {
                    with_file_mutation_queue(
                        &*env,
                        "a\\b.txt",
                        || async {
                            write(&*env, "a\\b.txt", "first\n").await;
                            created.resolve();
                            release.wait().await;
                            Ok::<_, AbortReason>(())
                        },
                        &BACKGROUND_CONTEXT,
                    )
                    .await
                }
            });
            created.wait().await;
            let entered = Arc::new(AtomicBool::new(false));
            let second = tokio::spawn({
                let (env, entered) = (env.clone(), entered.clone());
                async move {
                    with_file_mutation_queue(
                        &*env,
                        "a\\b.txt",
                        || async {
                            entered.store(true, Ordering::SeqCst);
                            Ok::<_, AbortReason>(())
                        },
                        &BACKGROUND_CONTEXT,
                    )
                    .await
                }
            });
            delay(20).await;
            assert!(!entered.load(Ordering::SeqCst));
            release.resolve();
            first.await.unwrap().unwrap();
            second.await.unwrap().unwrap();
            assert!(entered.load(Ordering::SeqCst));
        }

        #[tokio::test]
        async fn does_not_serialize_the_same_path_on_different_file_systems() {
            let dir = create_temp_dir();
            let cwd = dir.path().to_string_lossy().into_owned();
            let local = HookEnv::new(&cwd, BlockingWrite::default());
            let other = HookEnv::new(
                &cwd,
                BlockingWrite {
                    id: Some("other".to_owned()),
                    ..BlockingWrite::default()
                },
            );
            let tool = Arc::new(create_write_tool());
            let blocked = tokio::spawn({
                let (tool, local) = (tool.clone(), local.clone());
                async move {
                    run(
                        &tool,
                        json!({ "path": "file.txt", "content": "first\n" }),
                        as_env(&local),
                        None,
                    )
                    .await
                    .map(|_| ())
                }
            });
            local.hooks.first_write_started.wait().await;
            run(
                &tool,
                json!({ "path": "file.txt", "content": "second\n" }),
                as_env(&other),
                None,
            )
            .await
            .unwrap();
            assert!(other.hooks.second_write_started.load(Ordering::SeqCst));
            local.hooks.finish_first_write.resolve();
            blocked.await.unwrap().unwrap();
        }

        #[tokio::test]
        async fn edits_regular_files_through_symlinks() {
            let (env, _dir) = create_env();
            write(&*env, "target.txt", "before\n").await;
            symlink("target.txt", &format!("{}/link.txt", env.cwd()));
            run(
                &create_edit_tool(),
                json!({ "path": "link.txt", "edits": [{ "oldText": "before", "newText": "after" }] }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(read_file(&*env, "target.txt").await, "after\n");
        }

        #[tokio::test]
        async fn preserves_bom_and_crlf_line_endings() {
            let (env, _dir) = create_env();
            write(&*env, "edit.txt", "\u{FEFF}one\r\ntwo\r\n").await;
            run(
                &create_edit_tool(),
                json!({ "path": "edit.txt", "edits": [{ "oldText": "two", "newText": "TWO" }] }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(read_file(&*env, "edit.txt").await, "\u{FEFF}one\r\nTWO\r\n");
        }
    }

    mod powershell {
        use super::*;

        /// An environment where only the listed programs exist; it records each command and its env, and prints
        /// `output`.
        struct Programs {
            installed: Vec<String>,
            output: String,
            exit_code: i32,
            commands: Mutex<Vec<ExecCommand>>,
            envs: Mutex<Vec<Option<IndexMap<String, String>>>>,
        }

        #[async_trait]
        impl Hooks for Programs {
            async fn exec(
                &self,
                _env: &NodeExecutionEnv,
                command: ExecCommand,
                options: Option<ShellExecOptions>,
                context: &Context,
            ) -> Result<ShellExecResult, ExecutionError> {
                self.commands.lock().push(command.clone());
                self.envs
                    .lock()
                    .push(options.as_ref().and_then(|options| options.env.clone()));
                let program = match &command {
                    ExecCommand::Direct(parts) if self.installed.contains(&parts[0]) => None,
                    ExecCommand::Direct(parts) => Some(parts[0].clone()),
                    ExecCommand::Shell(script) => Some(script.chars().take(1).collect()),
                };
                if let Some(program) = program {
                    return Err(ExecutionError::new(
                        ExecutionErrorCode::SpawnError,
                        format!("spawn {program} ENOENT"),
                        None,
                    ));
                }
                if let Some(on_output) = options.and_then(|options| options.on_output) {
                    on_output(
                        &self.output,
                        context,
                        &ShellOutputInfo {
                            stream: ShellOutputStream::Stdout,
                            skipped: None,
                        },
                    )
                    .map_err(|cause| {
                        ExecutionError::new(
                            ExecutionErrorCode::CallbackError,
                            cause.to_string(),
                            Some(cause),
                        )
                    })?;
                }
                Ok(ShellExecResult {
                    exit_code: self.exit_code,
                    spill_path: None,
                })
            }
        }

        fn programs_env(
            installed: &[&str],
            output: &str,
            exit_code: i32,
        ) -> Arc<HookEnv<Programs>> {
            HookEnv::temp(Programs {
                installed: installed
                    .iter()
                    .map(|program| (*program).to_owned())
                    .collect(),
                output: output.to_owned(),
                exit_code,
                commands: Mutex::new(Vec::new()),
                envs: Mutex::new(Vec::new()),
            })
        }

        fn envs(env: &HookEnv<Programs>) -> Vec<Option<IndexMap<String, String>>> {
            env.hooks.envs.lock().clone()
        }

        fn env_of(pairs: &[(&str, &str)]) -> Option<IndexMap<String, String>> {
            Some(
                pairs
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                    .collect(),
            )
        }

        fn commands(env: &HookEnv<Programs>) -> Vec<Vec<String>> {
            env.hooks
                .commands
                .lock()
                .iter()
                .map(|command| match command {
                    ExecCommand::Direct(parts) => parts.clone(),
                    ExecCommand::Shell(script) => vec![script.clone()],
                })
                .collect()
        }

        #[tokio::test]
        async fn runs_the_command_with_pwsh_as_one_argument_forcing_utf_8_output_telemetry_off() {
            let env = programs_env(&["pwsh"], "héllo\n", 0);
            let ran = run(
                &create_power_shell_tool(None),
                json!({ "command": "Write-Output 'héllo'" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(ran.streamed.join(""), "héllo\n");
            assert_eq!(
                commands(&env),
                vec![vec![
                    "pwsh".to_owned(),
                    "-NoProfile".to_owned(),
                    "-NonInteractive".to_owned(),
                    "-ExecutionPolicy".to_owned(),
                    "Bypass".to_owned(),
                    "-Command".to_owned(),
                    "try { [Console]::OutputEncoding=[System.Text.Encoding]::UTF8 } catch {}\nWrite-Output 'héllo'".to_owned(),
                ]]
            );
            assert_eq!(
                envs(&env),
                [env_of(&[("POWERSHELL_TELEMETRY_OPTOUT", "1")])]
            );
        }

        #[tokio::test]
        async fn keeps_the_telemetry_setting_prepare_chose() {
            let env = programs_env(&["pwsh"], "", 0);
            let tool = create_power_shell_tool(Some(PowerShellToolOptions {
                prepare: Some(Arc::new(|mut execution: BashExecution, _, _| {
                    execution.env = IndexMap::from([
                        ("POWERSHELL_TELEMETRY_OPTOUT".to_owned(), "0".to_owned()),
                        ("OTHER".to_owned(), "x".to_owned()),
                    ]);
                    Box::pin(async move { Ok(execution) })
                })),
                ..PowerShellToolOptions::default()
            }));
            run(&tool, json!({ "command": "1" }), as_env(&env), None)
                .await
                .unwrap();
            assert_eq!(
                envs(&env),
                [env_of(&[
                    ("POWERSHELL_TELEMETRY_OPTOUT", "0"),
                    ("OTHER", "x")
                ])]
            );
        }

        #[tokio::test]
        async fn falls_back_to_windows_powershell_and_reports_the_last_start_failure() {
            let windows_only = programs_env(&["powershell"], "ok", 0);
            let ran = run(
                &create_power_shell_tool(Some(PowerShellToolOptions {
                    command_prefix: Some("$x = 1".to_owned()),
                    ..PowerShellToolOptions::default()
                })),
                json!({ "command": "$x" }),
                as_env(&windows_only),
                None,
            )
            .await
            .unwrap();
            assert_eq!(ran.streamed.join(""), "ok");
            let commands = commands(&windows_only);
            assert_eq!(
                commands
                    .iter()
                    .map(|command| command[0].as_str())
                    .collect::<Vec<_>>(),
                ["pwsh", "powershell"]
            );
            assert!(commands[1].last().unwrap().ends_with("\n$x = 1\n$x"));

            let none = programs_env(&[], "", 0);
            let failed = run_failing(
                &create_power_shell_tool(None),
                json!({ "command": "1" }),
                none,
            )
            .await;
            assert_eq!(failed.error.to_string(), "spawn powershell ENOENT");
        }

        #[tokio::test]
        async fn answers_a_nonzero_exit_with_an_error_result_carrying_the_exit_code() {
            let env = programs_env(&["pwsh"], "partial", 3);
            let ran = run(
                &create_power_shell_tool(None),
                json!({ "command": "exit 3" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(ran.result.is_error, Some(true));
            assert_eq!(
                ran.result.structured_output,
                Some(json!({ "output": "partial", "truncated": false, "exitCode": 3 }))
            );
            assert_eq!(
                serde_json::to_value(&ran.result.diagnostics).unwrap(),
                json!([{ "severity": "error", "code": "exit_code", "message": "Command exited with code 3" }])
            );
            assert_eq!(ran.streamed.join(""), "partial");
        }

        #[tokio::test]
        #[ignore = "runs only on Windows"]
        async fn runs_real_powershell_with_utf_8_output() {
            let (env, _dir) = create_env();
            let ran = run(
                &create_power_shell_tool(None),
                json!({ "command": "Write-Output ('h' + [char]0xe9 + 'llo'); exit 0" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(ran.streamed.join("").trim(), "héllo");
        }
    }

    mod bash {
        use super::*;

        struct Skipping {
            skipped: ShellOutputSkip,
            received: Mutex<Option<ShellOutputWindow>>,
        }

        #[async_trait]
        impl Hooks for Skipping {
            async fn exec(
                &self,
                _env: &NodeExecutionEnv,
                _command: ExecCommand,
                options: Option<ShellExecOptions>,
                context: &Context,
            ) -> Result<ShellExecResult, ExecutionError> {
                let options = options.unwrap_or_default();
                *self.received.lock() = options.window;
                if let Some(on_output) = &options.on_output {
                    on_output(
                        "tail\n",
                        context,
                        &ShellOutputInfo {
                            stream: ShellOutputStream::Stdout,
                            skipped: Some(self.skipped),
                        },
                    )
                    .map_err(|cause| {
                        ExecutionError::new(
                            ExecutionErrorCode::CallbackError,
                            cause.to_string(),
                            Some(cause),
                        )
                    })?;
                }
                Ok(ShellExecResult {
                    exit_code: 0,
                    spill_path: None,
                })
            }
        }

        #[tokio::test]
        async fn passes_the_retained_window_to_the_environment_and_forwards_what_it_skipped() {
            let window = ShellOutputWindow {
                max_bytes: 4.0,
                max_lines: 1.0,
                min_interval_ms: 100.0,
                bytes_per_second: 1024.0,
            };
            let skipped = ShellOutputSkip {
                bytes: 6,
                newlines: 2,
                ends_with_newline: true,
            };
            let env = HookEnv::temp(Skipping {
                skipped,
                received: Mutex::new(None),
            });
            let api = Arc::new(FakeApi {
                output_window: Some(window),
                ..Arc::into_inner(fake_api(as_env(&env))).unwrap()
            });
            (create_bash_tool(None).execute)(
                json!({ "command": "anything" }),
                api.clone(),
                BACKGROUND_CONTEXT.clone(),
            )
            .await
            .unwrap();
            assert_eq!(*env.hooks.received.lock(), Some(window));
            assert_eq!(
                *api.calls.lock(),
                vec![("tail\n".to_owned(), Some(skipped))]
            );
        }

        #[tokio::test]
        async fn streams_combined_stdout_and_stderr_returns_no_output_of_its_own_and_repeats_it_with_the_exit_code()
         {
            let (env, _dir) = create_env();
            let ran = run(
                &create_bash_tool(None),
                json!({ "command": "printf out; printf err >&2" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            let streamed = ran.streamed.join("");
            assert!(streamed.contains("out"));
            assert!(streamed.contains("err"));
            assert_eq!(ran.result.output, None);
            assert_eq!(
                ran.result.structured_output,
                Some(json!({ "output": streamed, "truncated": false, "exitCode": 0 }))
            );
        }

        #[tokio::test]
        async fn answers_a_nonzero_exit_with_an_error_result_and_throws_on_a_timeout_after_streaming_the_output()
         {
            let (env, _dir) = create_env();
            let tool = create_bash_tool(None);
            let failed = run(
                &tool,
                json!({ "command": "printf failed; exit 7" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(failed.result.is_error, Some(true));
            assert_eq!(
                failed.result.structured_output,
                Some(json!({ "output": "failed", "truncated": false, "exitCode": 7 }))
            );
            let diagnostics = failed.result.diagnostics.as_ref().unwrap();
            assert_eq!(diagnostics.len(), 1);
            assert_eq!(diagnostics[0].code.as_deref(), Some("exit_code"));
            assert_eq!(diagnostics[0].message, "Command exited with code 7");
            assert_eq!(failed.streamed.join(""), "failed");
            let slow = run_failing(
                &tool,
                json!({ "command": "sleep 2", "timeout": 0.01 }),
                env.clone(),
            )
            .await;
            assert_eq!(
                slow.error.to_string(),
                "Command timed out after 0.01 seconds"
            );
        }

        async fn gives_the_exit_code_on_a_timeout_after_the_shell_exited(tool: ToolRegistration) {
            let failed = run_failing(
                &tool,
                json!({ "command": "anything", "timeout": 1 }),
                HookEnv::temp(ExitedBeforeTimeout),
            )
            .await;
            assert_eq!(
                failed.error.to_string(),
                "Command timed out after 1 seconds. The shell exited with code 3 after 0.2 seconds, but background processes it started kept writing output until the timeout."
            );
        }

        #[tokio::test]
        async fn gives_the_shell_s_exit_code_on_a_timeout_that_hit_after_the_shell_exited() {
            gives_the_exit_code_on_a_timeout_after_the_shell_exited(create_bash_tool(None)).await;
        }

        #[tokio::test]
        async fn gives_powershell_s_exit_code_on_a_timeout_that_hit_after_it_exited() {
            gives_the_exit_code_on_a_timeout_after_the_shell_exited(create_power_shell_tool(None))
                .await;
        }

        #[tokio::test]
        async fn reports_the_spill_of_a_command_that_times_out() {
            let env = HookEnv::temp(TimeoutOutput);
            let failed = run_failing(
                &create_bash_tool(None),
                json!({ "command": "emit-output-then-time-out", "timeout": 0.05 }),
                env.clone(),
            )
            .await;
            assert_eq!(
                failed.error.to_string(),
                "Command timed out after 0.05 seconds"
            );
            let full_output_path = failed
                .reported
                .first()
                .and_then(|diagnostic| diagnostic.message.strip_prefix("Full output: "))
                .map(str::to_owned);
            let full_output_path = full_output_path.expect("a spill path");
            let full_output = read_file(&*env, &full_output_path).await;
            assert!(full_output.contains("line-1\nline-2"));
            assert!(full_output.contains(&format!(
                "line-{DEFAULT_MAX_LINES}\nline-{TRUNCATED_OUTPUT_LINES}"
            )));
        }

        #[tokio::test]
        async fn prepares_command_cwd_and_an_explicit_environment_with_the_call_s_api() {
            let dir = create_temp_dir();
            let env = Arc::new(NodeExecutionEnv::new(NodeExecutionEnvOptions {
                cwd: dir.path().to_string_lossy().into_owned(),
                shell_env: Some(IndexMap::from([(
                    "PI_BASH_PREPARE_INHERITED".to_owned(),
                    "inherited".to_owned(),
                )])),
                ..NodeExecutionEnvOptions::default()
            }));
            env.create_dir("workspace", None, &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            let workspace = format!("{}/workspace", env.cwd());
            let controller = AbortController::new();
            let received_env: Arc<Mutex<Option<Arc<dyn ExecutionEnv>>>> = Arc::default();
            let received_signal: Arc<Mutex<Option<AbortSignal>>> = Arc::default();
            let tool = create_bash_tool(Some(BashToolOptions {
                command_prefix: Some("prefix=ready".to_owned()),
                prepare: Some(Arc::new({
                    let (received_env, received_signal, workspace) = (
                        received_env.clone(),
                        received_signal.clone(),
                        workspace.clone(),
                    );
                    move |mut execution: BashExecution, api, call_context: Context| {
                        *received_env.lock() = api.env();
                        *received_signal.lock() = call_context.abort_signal().cloned();
                        execution.cwd = workspace.clone();
                        execution.env = IndexMap::from([(
                            "PI_BASH_PREPARE_EXPLICIT".to_owned(),
                            "explicit".to_owned(),
                        )]);
                        execution.inherit_env = false;
                        execution.command += "\n: > prepared-cwd\nprintf '%s:%s:%s' \"$prefix\" \"${PI_BASH_PREPARE_INHERITED-}\" \"$PI_BASH_PREPARE_EXPLICIT\"";
                        execution.command += "\nprintf ':%s' \"$PWD\"";
                        Box::pin(async move { Ok(execution) })
                    }
                })),
                ..BashToolOptions::default()
            }));
            let ran = run(
                &tool,
                json!({ "command": ":" }),
                as_env(&env),
                Some(with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT)),
            )
            .await
            .unwrap();
            let received = received_env.lock().clone().unwrap();
            assert_eq!(
                Arc::as_ptr(&received) as *const (),
                Arc::as_ptr(&env) as *const ()
            );
            assert!(
                received_signal
                    .lock()
                    .as_ref()
                    .unwrap()
                    .ptr_eq(controller.signal())
            );
            let pwd = format!(
                ":{}",
                env.canonical_path(&workspace, &BACKGROUND_CONTEXT)
                    .await
                    .unwrap()
            );
            assert_eq!(ran.streamed.join(""), format!("ready::explicit{pwd}"));
            assert!(
                env.exists(&format!("{workspace}/prepared-cwd"), &BACKGROUND_CONTEXT)
                    .await
                    .unwrap()
            );
        }

        #[tokio::test]
        async fn supports_command_prefixes() {
            let (env, _dir) = create_env();
            let ran = run(
                &create_bash_tool(Some(BashToolOptions {
                    command_prefix: Some("value=hello".to_owned()),
                    prepare: None,
                    ..BashToolOptions::default()
                })),
                json!({ "command": "printf $value" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(ran.streamed.join(""), "hello");
        }

        #[tokio::test]
        async fn streams_every_byte_and_spills_complete_output_beyond_the_default_limits() {
            let (env, _dir) = create_env();
            let ran = run(
                &create_bash_tool(None),
                json!({ "command": "i=1; while [ $i -le 3000 ]; do echo line-$i; i=$((i + 1)); done" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            let expected: String = (1..=3000).map(|index| format!("line-{index}\n")).collect();
            assert_eq!(ran.streamed.join(""), expected);
            let full_output_path = ran
                .reported
                .first()
                .and_then(|diagnostic| diagnostic.message.strip_prefix("Full output: "))
                .map(str::to_owned)
                .expect("a spill path");
            assert_eq!(read_file(&*env, &full_output_path).await, expected);
        }

        /// A bash tool made with these output limits.
        fn limited_bash_tool(
            max_lines: Option<usize>,
            max_bytes: Option<usize>,
        ) -> ToolRegistration {
            create_bash_tool(Some(BashToolOptions {
                max_lines,
                max_bytes,
                ..BashToolOptions::default()
            }))
        }

        #[tokio::test]
        async fn spills_past_the_limits_it_was_made_with_keeping_them_as_its_output_limits_and_in_its_description()
         {
            let (env, _dir) = create_env();
            let tool = limited_bash_tool(Some(10), Some(4096));
            assert!(
                tool.description
                    .contains("truncated to last 10 lines or 4KB")
            );
            assert_eq!(
                tool.output_limits,
                Some(ToolOutputLimits {
                    max_lines: Some(10.0),
                    max_bytes: Some(4096.0),
                    retain: Some(OutputRetain::Tail),
                })
            );
            let ran = run(
                &tool,
                json!({ "command": "i=1; while [ $i -le 20 ]; do echo line-$i; i=$((i + 1)); done" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert!(ran.reported[0].message.starts_with("Full output: "));
        }

        #[tokio::test]
        async fn reports_nothing_for_output_within_the_limits_it_was_made_with() {
            let (env, _dir) = create_env();
            let within = run(
                &limited_bash_tool(Some(10), None),
                json!({ "command": "printf 'a\\nb\\n'" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(within.reported, Vec::new());
        }

        #[test]
        fn hands_the_coding_tools_limits_to_read_and_bash_alike() {
            let limited = create_coding_tools(ReadToolOptions {
                max_lines: Some(10),
                max_bytes: Some(4096),
                ..ReadToolOptions::default()
            });
            let by_name = |extension: &Extension, name: &str| {
                extension
                    .tools
                    .iter()
                    .flatten()
                    .find(|tool| tool.name == name)
                    .cloned()
                    .unwrap()
            };
            assert_eq!(
                by_name(&limited, "read").output_limits,
                Some(ToolOutputLimits {
                    max_lines: Some(10.0),
                    max_bytes: Some(4096.0),
                    retain: None,
                })
            );
            assert_eq!(
                by_name(&limited, "bash").output_limits,
                Some(ToolOutputLimits {
                    max_lines: Some(10.0),
                    max_bytes: Some(4096.0),
                    retain: Some(OutputRetain::Tail),
                })
            );
            // Without limits: the descriptions as they always were.
            let defaults = create_coding_tools(ReadToolOptions::default());
            assert!(
                by_name(&defaults, "bash")
                    .description
                    .contains("truncated to last 2000 lines or 50KB")
            );
            assert!(
                by_name(&defaults, "read")
                    .description
                    .contains("truncated to 2000 lines or 50KB")
            );
        }

        #[tokio::test]
        async fn does_not_spill_output_within_the_limits() {
            let (env, _dir) = create_env();
            let ran = run(
                &create_bash_tool(None),
                json!({ "command": "printf small" }),
                as_env(&env),
                None,
            )
            .await
            .unwrap();
            assert_eq!(ran.reported, Vec::new());
        }
    }
}
