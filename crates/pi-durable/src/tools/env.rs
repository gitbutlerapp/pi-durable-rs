//! Port of packages/durable/src/tools/env.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The tools' `throw new Error(message)` is [`ToolError`] in an [`AbortReason`], with the `cause` upstream passes as
//!   `{ cause }`. It lives here, in the file every tool imports.
//! - The tools' unit-test environment `testing::LocalEnv` starts commands through pi-spawn, which on macOS gives a child
//!   only its stdio (Rust-only, PORTING.md, "Deviations from upstream").

use std::sync::Arc;

use pi_js::AbortReason;

use crate::env::{ErrorCause, ExecutionEnv};
use crate::harness::types::ToolExecutionApi;

/// `new Error(message, { cause })`, as the tools throw it.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct ToolError {
    pub message: String,
    #[source]
    pub cause: Option<ErrorCause>,
}

impl ToolError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            cause: None,
        }
    }

    pub fn with_cause(message: impl Into<String>, cause: ErrorCause) -> Self {
        Self {
            message: message.into(),
            cause: Some(cause),
        }
    }

    /// Upstream's `error.name`.
    pub fn name(&self) -> &'static str {
        "Error"
    }
}

impl From<ToolError> for AbortReason {
    fn from(error: ToolError) -> Self {
        AbortReason::error(error)
    }
}

/// The call's execution environment; a tool without one fails with an ordinary error result.
pub fn require_env(api: &dyn ToolExecutionApi) -> Result<Arc<dyn ExecutionEnv>, AbortReason> {
    match api.env() {
        Some(env) => Ok(env),
        None => Err(ToolError::new("No execution environment is configured").into()),
    }
}

/// An `ExecutionEnv` on the local file system and `/bin/sh`, and a `ToolExecutionApi` that records what a tool reports,
/// for the tools' unit tests.
#[cfg(test)]
pub(crate) mod testing {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use async_trait::async_trait;
    use chord::context::Context;
    use chord::json::JsonValue;
    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use pi_ai::models::Models;
    use pi_js::AbortReason;

    use crate::documents::AnyDocToken;
    use crate::env::{
        BinaryReader, CreateDirOptions, CreateTempFileOptions, DirReader, ExecCommand,
        ExecutionEnv, ExecutionError, ExecutionErrorCode, FileContent, FileError, FileErrorCode,
        FileInfo, FileKind, FileSystem, FileWatcher, OnFileChange, OpenBinaryReaderOptions,
        ReadTextLinesOptions, RemoveOptions, Shell, ShellExecOptions, ShellExecResult,
        ShellOutputInfo, ShellOutputSkip, ShellOutputStream, ShellOutputWindow, TextLineReader,
        WatchTarget,
    };
    use crate::harness::types::{
        Agent, CommitValue, ConversationHandle, ExecuteToolOptions, NestedToolCall,
        NestedToolExecutionResult, OutputChunk, RegistrySnapshot, RetainedOutput, SettledTask,
        ToolDiagnostic, ToolExecutionApi, ToolTaskOptions,
    };
    use crate::signals::{SignalState, SignalToken};
    use crate::types::{
        CommitChangeFn, CommitOptions, ConversationId, CreatableTask, DocArgs, DocumentObserver,
        DocumentReader, DocumentWatch, EntryId, JsonObject, TaskId, TaskRecord, WakeReason,
    };

    fn io_error(error: std::io::Error, path: &str) -> FileError {
        let code = match error.kind() {
            std::io::ErrorKind::NotFound => FileErrorCode::NotFound,
            std::io::ErrorKind::PermissionDenied => FileErrorCode::PermissionDenied,
            std::io::ErrorKind::IsADirectory => FileErrorCode::IsDirectory,
            std::io::ErrorKind::NotADirectory => FileErrorCode::NotDirectory,
            _ => FileErrorCode::Unknown,
        };
        FileError::new(code, error.to_string(), Some(path.to_owned()), None)
    }

    fn unsupported(path: &str) -> FileError {
        FileError::new(
            FileErrorCode::NotSupported,
            "not supported by the test environment",
            Some(path.to_owned()),
            None,
        )
    }

    /// The local file system below `cwd`, with an `id` tests choose.
    pub(crate) struct LocalEnv {
        pub id: String,
        pub cwd: String,
    }

    impl LocalEnv {
        pub fn new(id: &str, cwd: &Path) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_owned(),
                cwd: cwd.to_string_lossy().into_owned(),
            })
        }

        fn resolve(&self, path: &str) -> PathBuf {
            Path::new(&self.cwd).join(path)
        }
    }

    #[async_trait]
    impl FileSystem for LocalEnv {
        fn id(&self) -> &str {
            &self.id
        }
        fn cwd(&self) -> &str {
            &self.cwd
        }
        async fn absolute_path(&self, path: &str, _context: &Context) -> Result<String, FileError> {
            Ok(normalize(&self.resolve(path)))
        }
        async fn join_path(&self, parts: &[&str], _context: &Context) -> Result<String, FileError> {
            let mut joined = PathBuf::new();
            for part in parts {
                joined.push(part);
            }
            Ok(normalize(&joined))
        }
        async fn read_text_file(
            &self,
            path: &str,
            _context: &Context,
        ) -> Result<String, FileError> {
            std::fs::read_to_string(self.resolve(path)).map_err(|error| io_error(error, path))
        }
        async fn open_text_line_reader(
            &self,
            path: &str,
            _context: &Context,
        ) -> Result<Box<dyn TextLineReader>, FileError> {
            Err(unsupported(path))
        }
        async fn read_text_lines(
            &self,
            path: &str,
            _options: Option<ReadTextLinesOptions>,
            _context: &Context,
        ) -> Result<Vec<String>, FileError> {
            Err(unsupported(path))
        }
        async fn read_binary_file(
            &self,
            path: &str,
            _context: &Context,
        ) -> Result<Vec<u8>, FileError> {
            std::fs::read(self.resolve(path)).map_err(|error| io_error(error, path))
        }
        async fn open_binary_reader(
            &self,
            path: &str,
            _options: Option<OpenBinaryReaderOptions>,
            _context: &Context,
        ) -> Result<Box<dyn BinaryReader>, FileError> {
            Err(unsupported(path))
        }
        async fn write_file(
            &self,
            path: &str,
            content: FileContent<'_>,
            _context: &Context,
        ) -> Result<(), FileError> {
            let resolved = self.resolve(path);
            if let Some(parent) = resolved.parent() {
                std::fs::create_dir_all(parent).map_err(|error| io_error(error, path))?;
            }
            std::fs::write(resolved, content.as_bytes()).map_err(|error| io_error(error, path))
        }
        async fn append_file(
            &self,
            path: &str,
            _content: FileContent<'_>,
            _context: &Context,
        ) -> Result<(), FileError> {
            Err(unsupported(path))
        }
        async fn truncate_file(
            &self,
            path: &str,
            _size: f64,
            _context: &Context,
        ) -> Result<(), FileError> {
            Err(unsupported(path))
        }
        async fn flush_file(&self, path: &str, _context: &Context) -> Result<(), FileError> {
            Err(unsupported(path))
        }
        async fn flush_dir(&self, path: &str, _context: &Context) -> Result<(), FileError> {
            Err(unsupported(path))
        }
        async fn rename_file(
            &self,
            source_path: &str,
            _destination_path: &str,
            _context: &Context,
        ) -> Result<(), FileError> {
            Err(unsupported(source_path))
        }
        async fn file_info(&self, path: &str, _context: &Context) -> Result<FileInfo, FileError> {
            let resolved = self.resolve(path);
            let metadata =
                std::fs::symlink_metadata(&resolved).map_err(|error| io_error(error, path))?;
            let kind = if metadata.is_symlink() {
                FileKind::Symlink
            } else if metadata.is_dir() {
                FileKind::Directory
            } else {
                FileKind::File
            };
            Ok(FileInfo {
                name: resolved
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                path: normalize(&resolved),
                kind,
                size: metadata.len(),
                mtime_ms: 0.0,
            })
        }
        async fn list_dir(
            &self,
            path: &str,
            _context: &Context,
        ) -> Result<Vec<FileInfo>, FileError> {
            Err(unsupported(path))
        }
        async fn open_dir_reader(
            &self,
            path: &str,
            _context: &Context,
        ) -> Result<Box<dyn DirReader>, FileError> {
            Err(unsupported(path))
        }
        async fn watch(
            &self,
            _targets: &[WatchTarget],
            _on_change: OnFileChange,
            _context: &Context,
        ) -> Result<Box<dyn FileWatcher>, FileError> {
            Err(unsupported(&self.cwd))
        }
        async fn canonical_path(
            &self,
            path: &str,
            _context: &Context,
        ) -> Result<String, FileError> {
            std::fs::canonicalize(self.resolve(path))
                .map(|path| path.to_string_lossy().into_owned())
                .map_err(|error| io_error(error, path))
        }
        async fn exists(&self, path: &str, _context: &Context) -> Result<bool, FileError> {
            Ok(std::fs::symlink_metadata(self.resolve(path)).is_ok())
        }
        async fn create_dir(
            &self,
            path: &str,
            _options: Option<CreateDirOptions>,
            _context: &Context,
        ) -> Result<(), FileError> {
            std::fs::create_dir_all(self.resolve(path)).map_err(|error| io_error(error, path))
        }
        async fn remove(
            &self,
            path: &str,
            _options: Option<RemoveOptions>,
            _context: &Context,
        ) -> Result<(), FileError> {
            Err(unsupported(path))
        }
        async fn create_temp_dir(
            &self,
            _prefix: Option<&str>,
            _context: &Context,
        ) -> Result<String, FileError> {
            Err(unsupported(&self.cwd))
        }
        async fn create_temp_file(
            &self,
            _options: Option<CreateTempFileOptions>,
            _context: &Context,
        ) -> Result<String, FileError> {
            Err(unsupported(&self.cwd))
        }
    }

    /// `path` with `.` and `..` components resolved lexically, as Node's `path.resolve` does.
    fn normalize(path: &Path) -> String {
        let mut parts: Vec<std::path::Component<'_>> = Vec::new();
        for component in path.components() {
            match component {
                std::path::Component::CurDir => {}
                std::path::Component::ParentDir => {
                    if matches!(parts.last(), Some(std::path::Component::Normal(_))) {
                        parts.pop();
                    }
                }
                other => parts.push(other),
            }
        }
        let joined: PathBuf = parts.iter().collect();
        joined.to_string_lossy().into_owned()
    }

    #[async_trait]
    impl Shell for LocalEnv {
        async fn exec(
            &self,
            command: ExecCommand,
            options: Option<ShellExecOptions>,
            context: &Context,
        ) -> Result<ShellExecResult, ExecutionError> {
            let options = options.unwrap_or_default();
            let mut process = match &command {
                ExecCommand::Shell(script) => {
                    let mut process = pi_spawn::Command::new("/bin/sh");
                    process.arg("-c").arg(script);
                    process
                }
                ExecCommand::Direct(parts) => {
                    let mut process = pi_spawn::Command::new(&parts[0]);
                    process.args(&parts[1..]);
                    process
                }
            };
            process.current_dir(options.cwd.as_deref().unwrap_or(&self.cwd));
            if options.inherit_env == Some(false) {
                process.env_clear();
            }
            for (key, value) in options.env.iter().flatten() {
                process.env(key, value);
            }
            let run = process.output();
            let output = match options.timeout {
                Some(seconds) => {
                    match tokio::time::timeout(std::time::Duration::from_secs_f64(seconds), run)
                        .await
                    {
                        Ok(output) => output,
                        Err(_) => {
                            return Err(ExecutionError::new(
                                ExecutionErrorCode::Timeout,
                                "timed out",
                                None,
                            ));
                        }
                    }
                }
                None => run.await,
            };
            let output = output.map_err(|error| {
                ExecutionError::new(ExecutionErrorCode::SpawnError, error.to_string(), None)
            })?;
            if let Some(on_output) = &options.on_output {
                let info = ShellOutputInfo {
                    stream: ShellOutputStream::Stdout,
                    skipped: None,
                };
                let callback_error = |cause: crate::env::ErrorCause| {
                    ExecutionError::new(
                        ExecutionErrorCode::CallbackError,
                        cause.to_string(),
                        Some(cause),
                    )
                };
                on_output(&String::from_utf8_lossy(&output.stdout), context, &info)
                    .map_err(callback_error)?;
                let info = ShellOutputInfo {
                    stream: ShellOutputStream::Stderr,
                    skipped: None,
                };
                on_output(&String::from_utf8_lossy(&output.stderr), context, &info)
                    .map_err(callback_error)?;
            }
            Ok(ShellExecResult {
                exit_code: output.status.code().unwrap_or(-1),
                spill_path: None,
            })
        }
    }

    #[async_trait]
    impl ExecutionEnv for LocalEnv {
        async fn cleanup(&self, _context: &Context) {}
    }

    /// A `ToolExecutionApi` with an environment, recording output, diagnostics and details.
    #[derive(Default)]
    pub(crate) struct RecordingApi {
        pub env: Option<Arc<dyn ExecutionEnv>>,
        pub output: Mutex<String>,
        pub diagnostics: Mutex<Vec<ToolDiagnostic>>,
        /// What `base_parks()` carries.
        pub base_parks: Option<crate::harness::parks::BaseParks>,
    }

    impl RecordingApi {
        pub fn new(env: Option<Arc<dyn ExecutionEnv>>) -> Arc<Self> {
            Arc::new(Self {
                env,
                ..Self::default()
            })
        }
    }

    impl DocumentReader for RecordingApi {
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

    impl DocumentObserver for RecordingApi {
        fn watch_doc(
            &self,
            _token: &AnyDocToken,
            _args: DocArgs,
            _context: &Context,
        ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
            unreachable!("the tools never call it")
        }
    }

    impl crate::harness::parks::ParkCarrier for RecordingApi {
        fn base_parks(&self) -> Option<crate::harness::parks::BaseParks> {
            self.base_parks.clone()
        }
    }

    impl ToolExecutionApi for RecordingApi {
        fn task_id(&self) -> TaskId {
            unreachable!("the tools never call it")
        }
        fn conversation_id(&self) -> ConversationId {
            unreachable!("the tools never call it")
        }
        fn call_id(&self) -> &str {
            "call"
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
        fn agent<'a>(&'a self, _context: &'a Context) -> BoxFuture<'a, Result<Agent, AbortReason>> {
            Box::pin(async move { unreachable!("the tools never call it") })
        }
        fn models(&self) -> Arc<dyn Models> {
            unreachable!("the tools never call it")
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
            _skipped: Option<ShellOutputSkip>,
        ) -> Result<(), AbortReason> {
            match chunk {
                OutputChunk::Text(text) => self.output.lock().push_str(text),
                OutputChunk::Bytes(bytes) => {
                    self.output.lock().push_str(&String::from_utf8_lossy(bytes))
                }
            }
            Ok(())
        }
        fn output_window(&self) -> Option<ShellOutputWindow> {
            None
        }
        fn retained_output(&self) -> Result<RetainedOutput, AbortReason> {
            Ok(RetainedOutput {
                text: self.output.lock().clone(),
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
            _options: Option<ExecuteToolOptions>,
        ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>> {
            Box::pin(async move { unreachable!("the tools never call it") })
        }
        fn execute_tool_started<'a>(
            &'a self,
            _name: &'a str,
            _args: JsonValue,
            _context: &'a Context,
            _options: Option<ExecuteToolOptions>,
        ) -> BoxFuture<'a, Result<Arc<dyn NestedToolCall>, AbortReason>> {
            Box::pin(async move { unreachable!("the tools never call it") })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::RecordingApi;
    use super::*;

    #[test]
    fn require_env_fails_without_an_environment() {
        let api = RecordingApi::new(None);
        let error = require_env(&*api).err().unwrap();
        assert_eq!(error.to_string(), "No execution environment is configured");
    }
}
