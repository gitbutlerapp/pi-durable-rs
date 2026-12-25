//! A local execution environment on std, tokio and libc. Errors keep Node's shape: an `ErrnoException` carries the
//! errno name (`ENOENT`) and Node's message text (`ENOENT: no such file or directory, open '<path>'`), so `toFileError`
//! maps the same codes and `FileError.message` reads the same.
//!
//! `exec` runs the child in its own process group, not in a session of its own. Killing the process group still kills
//! the command's descendants. A new session needs a `pre_exec` hook, which makes std spawn with `fork` instead of
//! `posix_spawn`, and on macOS a forked child of a process that runs FSEvents streams (the native watcher) was killed
//! with SIGKILL before `exec` in about one run of ten. An `exec` future dropped before its command exited kills the
//! command's process group.
//!
//! Children start through pi-spawn, not std's or tokio's `Command`. On macOS a socket or pipe gets close-on-exec only
//! after it is made, so a child could inherit one another thread was making. pi-spawn starts a macOS child with
//! `posix_spawn` and `POSIX_SPAWN_CLOEXEC_DEFAULT`, so it gets only its stdio. It looks a program without a slash up in
//! the child's `PATH` itself, as libuv does, without forking.
//!
//! With the `test-hooks` feature, an environment takes `NodeTestHooks` (`with_test_hooks`); without it the hooks do
//! not exist.

use std::collections::HashSet;
use std::fmt;
use std::fs::{Metadata, OpenOptions};
use std::io;
use std::process::ExitStatus;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_js::Utf8Decoder;
use pi_durable_rs_js::abort::AbortSignal;
use pi_durable_rs_spawn::Stdio;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::time::Instant;

use super::line_scan::LineScanner;
use super::node_watch::NodeFileWatcher;
use super::{
    BinaryReader, CreateDirOptions, CreateTempFileOptions, DirPage, DirReader, ErrorCause,
    ExecCommand, ExecutionEnv, ExecutionError, ExecutionErrorCode, ExitedProcess, FileContent,
    FileError, FileErrorCode, FileInfo, FileKind, FileSystem, FileWatcher, LineScan, OnFileChange,
    OpenBinaryReaderOptions, ReadTextLinesOptions, RemoveOptions, ScanLinesOptions, Shell,
    ShellExecOptions, ShellExecResult, ShellOutputInfo, ShellOutputStream, TextLine,
    TextLineReader, WatchTarget,
};

pub use super::node_watch::NodeWatchOptions;

#[cfg(feature = "test-hooks")]
/// A replacement for `process.platform`.
static PLATFORM_STUB: Mutex<Option<&'static str>> = Mutex::new(None);

/// `process.platform`: `darwin`, `linux`, `win32` and so on, or what [`stub_platform`] set.
pub(crate) fn platform() -> &'static str {
    #[cfg(feature = "test-hooks")]
    if let Some(platform) = *PLATFORM_STUB.lock() {
        return platform;
    }
    match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        os => os,
    }
}

/// Replaces `process.platform` for the checks that choose a shell, its command transport and how commands are
/// killed; `None` restores it. Calls
/// into the operating system keep the real platform's.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn stub_platform(platform: Option<&'static str>) {
    *PLATFORM_STUB.lock() = platform;
}

/// A test hook that runs before an operation, which waits for it.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub type BeforeHook = Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

/// A test hook that runs before an operation on a path, which waits for it.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub type BeforePathHook =
    Arc<dyn Fn(&str) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

/// A test hook that replaces `createTempFile` when it returns a result.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub type CreateTempFileHook =
    Arc<dyn Fn(Option<&CreateTempFileOptions>) -> Option<Result<String, FileError>> + Send + Sync>;

/// A test hook that replaces the fsync of an opened handle.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub type SyncHook = Arc<dyn Fn(&std::fs::File) -> io::Result<()> + Send + Sync>;

/// Test hooks of one `NodeExecutionEnv`, for tests that fake file system calls, spy on file handle methods or replace
/// parts of the environment. Each hook belongs to one environment, so tests that run at the same time do
/// not see each other's.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
#[derive(Clone, Default)]
pub struct NodeTestHooks {
    /// Replaces `createTempFile` when it returns a result, as a subclass overriding `createTempFile` does.
    pub create_temp_file: Option<CreateTempFileHook>,
    /// Runs before `listDir` reads the metadata of an entry, with the entry's path, as a mocked `lstat` does.
    pub before_lstat: Option<BeforePathHook>,
    /// Runs before each read of a text line reader, as a mocked `FileHandle.read` does.
    pub before_read: Option<BeforeHook>,
    /// Replaces the fsync of `flushFile` and `flushDir` with a call on the opened handle, as a spy on
    /// `FileHandle.sync` does; the hook calls `sync_all` itself to sync.
    pub sync: Option<SyncHook>,
    /// Runs before each write to a spill file, as a mocked spill stream does; `exec` awaits it, so a slow hook is a
    /// slow, backpressured spill.
    pub before_spill_write: Option<BeforeHook>,
}

#[cfg(feature = "test-hooks")]
impl fmt::Debug for NodeTestHooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeTestHooks").finish_non_exhaustive()
    }
}

/// `handle.sync()`: `sync_all`, or the test hook that replaces it.
fn sync_handle(file: &std::fs::File, _hooks: &Hooks) -> io::Result<()> {
    #[cfg(feature = "test-hooks")]
    if let Some(sync) = _hooks.sync.as_ref() {
        return sync(file);
    }
    file.sync_all()
}

#[cfg(feature = "test-hooks")]
type Hooks = NodeTestHooks;
/// Without the `test-hooks` feature an environment has no hooks.
#[cfg(not(feature = "test-hooks"))]
#[derive(Debug, Clone, Default)]
struct Hooks;

const MAX_TIMEOUT_MS: f64 = 2_147_483_647.0;
const MAX_TIMEOUT_SECONDS: f64 = MAX_TIMEOUT_MS / 1000.0;
const EXIT_STDIO_GRACE_MS: u64 = 100;
const SPILL_HIGH_WATER_MARK: usize = 1024 * 1024;
/// Largest single read of a `BinaryReader`, so a huge `length` allocates only as much as the file yields.
const BINARY_READ_CHUNK: usize = 1024 * 1024;
/// Size of one read from a child's pipe, Node's default for pipes.
const PIPE_READ_CHUNK: usize = 64 * 1024;

/// The largest integer a JavaScript number holds exactly, `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// `Number.isSafeInteger`.
fn is_safe_integer(value: f64) -> bool {
    value.is_finite() && value.trunc() == value && value.abs() <= MAX_SAFE_INTEGER
}

fn resolve_timeout_ms(timeout: Option<f64>) -> Result<Option<f64>, ExecutionError> {
    let Some(timeout) = timeout else {
        return Ok(None);
    };
    if !timeout.is_finite() || timeout <= 0.0 {
        return Err(ExecutionError::new(
            ExecutionErrorCode::Timeout,
            "Invalid timeout: must be a finite number of seconds",
            None,
        ));
    }

    let timeout_ms = timeout * 1000.0;
    if timeout_ms > MAX_TIMEOUT_MS {
        return Err(ExecutionError::new(
            ExecutionErrorCode::Timeout,
            format!(
                "Invalid timeout: maximum is {} seconds",
                pi_durable_rs_js::number_to_string(MAX_TIMEOUT_SECONDS)
            ),
            None,
        ));
    }
    Ok(Some(timeout_ms))
}

fn resolve_path(cwd: &str, path: &str) -> String {
    let mut normalized = path.to_owned();
    if normalized == "~" {
        normalized = homedir();
    } else if normalized.starts_with("~/")
        || (platform() == "win32" && normalized.starts_with("~\\"))
    {
        normalized = join(&[&homedir(), &normalized[2..]]);
    } else if normalized.starts_with("file://") {
        // Keep malformed URLs as ordinary paths so filesystem methods preserve their non-throwing contract.
        if let Some(path) = file_url_to_path(&normalized) {
            normalized = path;
        }
    }
    if is_absolute(&normalized) {
        resolve(&[&normalized])
    } else {
        resolve(&[cwd, &normalized])
    }
}

fn file_kind_from_stats(stats: &Metadata) -> Option<FileKind> {
    let file_type = stats.file_type();
    if file_type.is_file() {
        return Some(FileKind::File);
    }
    if file_type.is_dir() {
        return Some(FileKind::Directory);
    }
    if file_type.is_symlink() {
        return Some(FileKind::Symlink);
    }
    None
}

fn file_info_from_stats(path: &str, stats: &Metadata) -> Result<FileInfo, FileError> {
    let Some(kind) = file_kind_from_stats(stats) else {
        return Err(FileError::new(
            FileErrorCode::Invalid,
            "Unsupported file type",
            Some(path.to_owned()),
            None,
        ));
    };
    Ok(FileInfo {
        name: basename(path),
        path: path.to_owned(),
        kind,
        size: stats.len(),
        mtime_ms: mtime_ms(stats),
    })
}

/// What `node:fs` throws: a `NodeJS.ErrnoException` with `code`, `syscall` and `path`, and Node's message text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ErrnoException {
    /// `ENOENT` and so on; `None` for an error without one.
    pub(crate) code: Option<String>,
    pub(crate) message: String,
    pub(crate) path: Option<String>,
    pub(crate) syscall: Option<String>,
}

impl ErrnoException {
    /// The error Node throws when `syscall` on `path` fails with `error`.
    pub(crate) fn from_io(error: &io::Error, syscall: &str, path: Option<&str>) -> Self {
        Self::from_io_dest(error, syscall, path, None)
    }

    /// `from_io` for calls with two paths, such as `rename`.
    pub(crate) fn from_io_dest(
        error: &io::Error,
        syscall: &str,
        path: Option<&str>,
        dest: Option<&str>,
    ) -> Self {
        let Some((code, description)) = error.raw_os_error().and_then(errno_name) else {
            return Self {
                code: None,
                message: error.to_string(),
                path: path.map(str::to_owned),
                syscall: Some(syscall.to_owned()),
            };
        };
        let mut message = format!("{code}: {description}, {syscall}");
        if let Some(path) = path {
            message.push_str(&format!(" '{path}'"));
        }
        if let Some(dest) = dest {
            message.push_str(&format!(" -> '{dest}'"));
        }
        Self {
            code: Some(code.to_owned()),
            message,
            path: path.map(str::to_owned),
            syscall: Some(syscall.to_owned()),
        }
    }

    /// The `AbortError` Node's file functions throw for an aborted signal.
    pub(crate) fn abort_error() -> Self {
        Self {
            code: Some("ABORT_ERR".to_owned()),
            message: "The operation was aborted".to_owned(),
            path: None,
            syscall: None,
        }
    }

    pub(crate) fn has_code(&self, code: &str) -> bool {
        self.code.as_deref() == Some(code)
    }
}

impl fmt::Display for ErrnoException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ErrnoException {}

/// The errno name and libuv's description of an OS error number, as Node reports them.
fn errno_name(errno: i32) -> Option<(&'static str, &'static str)> {
    Some(match errno {
        libc::ENOENT => ("ENOENT", "no such file or directory"),
        libc::EACCES => ("EACCES", "permission denied"),
        libc::EPERM => ("EPERM", "operation not permitted"),
        libc::ENOTDIR => ("ENOTDIR", "not a directory"),
        libc::EISDIR => ("EISDIR", "illegal operation on a directory"),
        libc::EINVAL => ("EINVAL", "invalid argument"),
        libc::EEXIST => ("EEXIST", "file already exists"),
        libc::ENOTEMPTY => ("ENOTEMPTY", "directory not empty"),
        libc::ELOOP => ("ELOOP", "too many symbolic links encountered"),
        libc::EMLINK => ("EMLINK", "too many links"),
        libc::EBUSY => ("EBUSY", "resource busy or locked"),
        libc::EMFILE => ("EMFILE", "too many open files"),
        libc::ENFILE => ("ENFILE", "file table overflow"),
        libc::ENAMETOOLONG => ("ENAMETOOLONG", "name too long"),
        libc::EXDEV => ("EXDEV", "cross-device link not permitted"),
        libc::ENOSPC => ("ENOSPC", "no space left on device"),
        libc::EROFS => ("EROFS", "read-only file system"),
        libc::EIO => ("EIO", "i/o error"),
        libc::EAGAIN => ("EAGAIN", "resource temporarily unavailable"),
        libc::EBADF => ("EBADF", "bad file descriptor"),
        libc::ETXTBSY => ("ETXTBSY", "text file is busy"),
        libc::ENXIO => ("ENXIO", "no such device or address"),
        libc::EFBIG => ("EFBIG", "file too large"),
        libc::ENOEXEC => ("ENOEXEC", "exec format error"),
        libc::E2BIG => ("E2BIG", "argument list too long"),
        libc::ENOMEM => ("ENOMEM", "not enough memory"),
        libc::EPIPE => ("EPIPE", "broken pipe"),
        libc::ENOSYS => ("ENOSYS", "function not implemented"),
        libc::ENOTSUP => ("ENOTSUP", "operation not supported on socket"),
        libc::EFAULT => ("EFAULT", "bad address in system call argument"),
        _ => return None,
    })
}

/// What `toFileError` receives: a `FileError` thrown on purpose or an error of `node:fs`.
#[derive(Debug, Clone)]
pub(crate) enum NodeError {
    File(FileError),
    Errno(ErrnoException),
}

impl From<FileError> for NodeError {
    fn from(error: FileError) -> Self {
        Self::File(error)
    }
}

impl From<ErrnoException> for NodeError {
    fn from(error: ErrnoException) -> Self {
        Self::Errno(error)
    }
}

pub(crate) fn to_file_error(error: NodeError, fallback_path: Option<&str>) -> FileError {
    let node_error = match error {
        NodeError::File(error) => return error,
        NodeError::Errno(error) => error,
    };
    let path = node_error
        .path
        .clone()
        .or_else(|| fallback_path.map(str::to_owned));
    let message = node_error.message.clone();
    let code = match node_error.code.as_deref() {
        Some("ABORT_ERR") => FileErrorCode::Aborted,
        Some("ENOENT") => FileErrorCode::NotFound,
        Some("EACCES" | "EPERM") => FileErrorCode::PermissionDenied,
        Some("ENOTDIR") => FileErrorCode::NotDirectory,
        Some("EISDIR") => FileErrorCode::IsDirectory,
        Some("EINVAL") => FileErrorCode::Invalid,
        _ => FileErrorCode::Unknown,
    };
    let cause: ErrorCause = Arc::new(node_error);
    FileError::new(code, message, path, Some(cause))
}

/// `toFileError` for `syscall` on `path` failing with `error`.
fn fs_error(error: &io::Error, syscall: &str, path: &str) -> FileError {
    to_file_error(
        ErrnoException::from_io(error, syscall, Some(path)).into(),
        Some(path),
    )
}

/// `toFileError` for a call on an open handle, whose Node error names no path, failing with `error`.
fn handle_error(error: &io::Error, syscall: &str, fallback_path: &str) -> FileError {
    to_file_error(
        ErrnoException::from_io(error, syscall, None).into(),
        Some(fallback_path),
    )
}

fn abort_result(context: &Context, path: Option<&str>) -> Result<(), FileError> {
    if context.abort_signal().is_some_and(AbortSignal::aborted) {
        return Err(FileError::new(
            FileErrorCode::Aborted,
            "aborted",
            path.map(str::to_owned),
            None,
        ));
    }
    Ok(())
}

/// Runs blocking file system work off the async threads, as libuv's thread pool does for Node.
async fn run_blocking<T: Send + 'static>(
    path: &str,
    work: impl FnOnce() -> Result<T, FileError> + Send + 'static,
) -> Result<T, FileError> {
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or_else(|error| {
            Err(FileError::new(
                FileErrorCode::Unknown,
                error.to_string(),
                Some(path.to_owned()),
                None,
            ))
        })
}

// On Unix, stat agrees with access(F_OK): both follow symlinks. On Windows the check reads the attributes of the path
// itself without following a reparse point: following a Store (MSIX) app execution alias fails, yet the alias runs.
async fn path_exists(path: &str) -> bool {
    #[cfg(unix)]
    {
        tokio::fs::metadata(path).await.is_ok()
    }
    #[cfg(not(unix))]
    {
        tokio::fs::symlink_metadata(path).await.is_ok()
    }
}

async fn run_command(command: &str, args: &[&str], timeout_ms: u64) -> (String, Option<i32>) {
    let child = pi_durable_rs_spawn::Command::new(command)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn();
    let Ok(mut child) = child else {
        return (String::new(), None);
    };
    let pid = child.id();
    let mut pipe = child.stdout.take();
    let read = async {
        let mut stdout = Vec::new();
        if let Some(pipe) = pipe.as_mut() {
            let _ = pipe.read_to_end(&mut stdout).await;
        }
        child.wait().await.map(|status| (stdout, status))
    };
    tokio::pin!(read);
    let status = tokio::select! {
        status = &mut read => status,
        () = tokio::time::sleep(Duration::from_millis(timeout_ms)) => {
            if let Some(pid) = pid {
                kill_process_tree(pid);
            }
            read.await
        }
    };
    match status {
        Ok((stdout, status)) => (String::from_utf8_lossy(&stdout).into_owned(), status.code()),
        Err(_) => (String::new(), None),
    }
}

/// The first line of a lookup's output, as `stdout.trim().split(/\r?\n/)[0]` gives it.
fn first_line(stdout: &str) -> &str {
    let first = pi_durable_rs_js::trim(stdout)
        .split('\n')
        .next()
        .unwrap_or("");
    first.strip_suffix('\r').unwrap_or(first)
}

async fn find_executable_on_path(executable: &str) -> Option<String> {
    let (stdout, status) = run_command(
        if platform() == "win32" {
            "where"
        } else {
            "which"
        },
        &[executable],
        5000,
    )
    .await;
    if status != Some(0) || stdout.is_empty() {
        return None;
    }
    let first_match = first_line(&stdout);
    if !first_match.is_empty() && path_exists(first_match).await {
        Some(first_match.to_owned())
    } else {
        None
    }
}

// Keep in sync with `utils/shell.rs` in pi-coding-agent.
// Git for Windows reports its POSIX shell as `<root>/usr/bin/sh.exe`.
fn git_for_windows_shell_suffix() -> String {
    win32::join(&["usr", "bin", "sh.exe"])
}

// Git Bash of the Git for Windows installation whose git.exe is on PATH, wherever it is installed.
// Returns the `<root>\bin\bash.exe` launcher, which sets up MSYSTEM and PATH for `usr\bin\bash.exe`.
async fn find_git_bash_of_git_on_path() -> Option<String> {
    let git = find_executable_on_path("git.exe").await?;
    let (stdout, status) = run_command(&git, &["var", "GIT_SHELL_PATH"], 5000).await;
    if status != Some(0) {
        return None;
    }
    let git_shell = win32::normalize(pi_durable_rs_js::trim(&stdout));
    let suffix = git_for_windows_shell_suffix();
    if !git_shell.to_lowercase().ends_with(&format!("\\{suffix}")) {
        return None;
    }
    let root = &git_shell[..git_shell.len() - suffix.len()];
    let bash = win32::join(&[root, "bin", "bash.exe"]);
    if path_exists(&bash).await {
        Some(bash)
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommandTransport {
    Argv,
    Stdin,
    Env,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ShellConfig {
    shell: String,
    args: Vec<String>,
    command_transport: Option<CommandTransport>,
}

const SHELL_COMMAND_ENV_VAR: &str = "PI_BASH_COMMAND";

// Keep in sync with `utils/shell.rs` in pi-coding-agent.
fn is_legacy_wsl_bash_path(path: &str) -> bool {
    let normalized = win32::normalize(path).to_lowercase();
    if let Some(system_root) = std::env::var("SystemRoot")
        .ok()
        .filter(|root| !root.is_empty())
    {
        let bytes = system_root.as_bytes();
        let drive = bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && (bytes[2] == b'\\' || bytes[2] == b'/');
        if !drive {
            return false;
        }
        return ["System32", "Sysnative"].iter().any(|directory| {
            normalized == win32::join(&[&system_root, directory, "bash.exe"]).to_lowercase()
        });
    }
    // Fall back to conventional launcher paths only when the Windows directory is unknown.
    let bytes = normalized.as_bytes();
    bytes.len() > 2
        && bytes[0].is_ascii_lowercase()
        && bytes[1] == b':'
        && (&normalized[2..] == "\\windows\\system32\\bash.exe"
            || &normalized[2..] == "\\windows\\sysnative\\bash.exe")
}

// Keep in sync with `utils/shell.rs` in pi-coding-agent.
// Bash builds for Windows (Git Bash, MSYS2, Cygwin) parse their command line with the Cygwin
// runtime, which silently cuts quoted arguments after about 8 KB and splits unquoted ones at
// newlines (#12340), so `bash -c <command>` can run only part of a command. The command goes in
// an environment variable instead, which arrives whole or not at all. The runner drops the
// variable before the command runs so child processes do not inherit it, and fails if it is
// missing, for callers that still append the command to `args`. The `unset` shares the
// command's first line, so `$LINENO` and error line numbers match `bash -c`; `--` keeps a
// command that starts with `-` from being read as an option of `eval`.
fn windows_env_command_runner() -> String {
    format!(
        ": \"${{{var}?pi: the command was not passed in {var}}}\"; eval -- \"unset {var}; ${var}\"",
        var = SHELL_COMMAND_ENV_VAR
    )
}

fn get_bash_shell_config(shell: &str) -> ShellConfig {
    if is_legacy_wsl_bash_path(shell) {
        return ShellConfig {
            shell: shell.to_owned(),
            args: vec!["-s".to_owned()],
            command_transport: Some(CommandTransport::Stdin),
        };
    }
    if platform() == "win32" && is_windows_bash_path(shell) {
        return ShellConfig {
            shell: shell.to_owned(),
            args: vec!["-c".to_owned(), windows_env_command_runner()],
            command_transport: Some(CommandTransport::Env),
        };
    }
    ShellConfig {
        shell: shell.to_owned(),
        args: vec!["-c".to_owned()],
        command_transport: None,
    }
}

// Other custom shells keep argv. Launchers under WindowsApps (the `bash.exe` alias and its
// package directories) start WSL, which does not receive Windows environment variables.
fn is_windows_bash_path(path: &str) -> bool {
    let normalized = win32::normalize(path).to_lowercase();
    let mut segments: Vec<&str> = normalized.split('\\').collect();
    let name = segments.pop();
    matches!(name, Some("bash.exe" | "bash")) && !segments.contains(&"windowsapps")
}

async fn get_shell_config(custom_shell_path: Option<&str>) -> Result<ShellConfig, ExecutionError> {
    if let Some(custom_shell_path) = custom_shell_path.filter(|path| !path.is_empty()) {
        if path_exists(custom_shell_path).await {
            return Ok(get_bash_shell_config(custom_shell_path));
        }
        return Err(ExecutionError::new(
            ExecutionErrorCode::ShellUnavailable,
            format!("Custom shell path not found: {custom_shell_path}"),
            None,
        ));
    }
    if platform() == "win32" {
        let mut candidates: Vec<String> = Vec::new();
        if let Some(program_files) = std::env::var("ProgramFiles").ok().filter(|v| !v.is_empty()) {
            candidates.push(format!("{program_files}\\Git\\bin\\bash.exe"));
        }
        if let Some(program_files_x86) = std::env::var("ProgramFiles(x86)")
            .ok()
            .filter(|v| !v.is_empty())
        {
            candidates.push(format!("{program_files_x86}\\Git\\bin\\bash.exe"));
        }
        for candidate in &candidates {
            if path_exists(candidate).await {
                return Ok(get_bash_shell_config(candidate));
            }
        }
        // Must precede the generic bash.exe lookup, which usually finds the WSL launcher in System32 first.
        if let Some(git_bash) = find_git_bash_of_git_on_path().await {
            return Ok(get_bash_shell_config(&git_bash));
        }
        if let Some(bash_on_path) = find_executable_on_path("bash.exe").await {
            return Ok(get_bash_shell_config(&bash_on_path));
        }
        let searched: Vec<String> = candidates.iter().map(|path| format!("  {path}")).collect();
        return Err(ExecutionError::new(
            ExecutionErrorCode::ShellUnavailable,
            format!(
                "No bash shell found. Options:\n  1. Install Git for Windows: https://git-scm.com/download/win\n  2. Add your bash to PATH (Cygwin, MSYS2, etc.)\n  3. Configure an explicit shellPath\n\nSearched Git Bash in:\n{}\n  the Git for Windows installation of git.exe on PATH",
                searched.join("\n")
            ),
            None,
        ));
    }

    if path_exists("/bin/bash").await {
        return Ok(get_bash_shell_config("/bin/bash"));
    }
    if let Some(bash_on_path) = find_executable_on_path("bash").await {
        return Ok(get_bash_shell_config(&bash_on_path));
    }
    Ok(ShellConfig {
        shell: "sh".to_owned(),
        args: vec!["-c".to_owned()],
        command_transport: None,
    })
}

fn get_shell_env(
    base_env: Option<&IndexMap<String, String>>,
    extra_env: Option<&IndexMap<String, String>>,
    inherit_env: bool,
) -> IndexMap<String, String> {
    let mut env = IndexMap::new();
    if inherit_env {
        for (key, value) in std::env::vars_os() {
            env.insert(
                key.to_string_lossy().into_owned(),
                value.to_string_lossy().into_owned(),
            );
        }
        if let Some(base_env) = base_env {
            env.extend(base_env.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
    }
    if let Some(extra_env) = extra_env {
        env.extend(extra_env.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    env
}

fn kill_process_tree(pid: u32) {
    if platform() == "win32" {
        let system_root = std::env::var("SystemRoot")
            .ok()
            .filter(|root| !root.is_empty())
            .unwrap_or_else(|| "C:\\Windows".to_owned());
        // A failed spawn is ignored. Windows makes handles
        // uninheritable unless asked, so std's spawn is safe there.
        #[allow(clippy::disallowed_types)]
        let _ =
            std::process::Command::new(win32::join(&[&system_root, "System32", "taskkill.exe"]))
                .args(["/F", "/T", "/PID", &pid.to_string()])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn();
    } else {
        #[cfg(unix)]
        {
            let Ok(pid) = libc::pid_t::try_from(pid) else {
                return;
            };
            // SAFETY: kill(2) only sends a signal; any pid value is valid input.
            if unsafe { libc::kill(-pid, libc::SIGKILL) } != 0 {
                // SAFETY: as above. The process may be dead already; the result is ignored.
                unsafe { libc::kill(pid, libc::SIGKILL) };
            }
        }
    }
}

/// Strict LF reader; Node readline does not report whether its final line was newline-terminated.
struct NodeTextLineReader {
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    hooks: Hooks,
    file: Option<Arc<std::fs::File>>,
    path: String,
    decoder: Utf8Decoder,
    chunk: Vec<u8>,
    byte_offset: u64,
    buffered: String,
    ended: bool,
    closed: bool,
}

impl NodeTextLineReader {
    fn new(file: std::fs::File, path: String, hooks: Hooks) -> Self {
        Self {
            hooks,
            file: Some(Arc::new(file)),
            path,
            decoder: Utf8Decoder::new(),
            chunk: vec![0; 64 * 1024],
            byte_offset: 0,
            buffered: String::new(),
            ended: false,
            closed: false,
        }
    }
}

#[async_trait]
impl TextLineReader for NodeTextLineReader {
    async fn read_line(&mut self, context: &Context) -> Result<Option<TextLine>, FileError> {
        abort_result(context, Some(&self.path))?;
        let file = match (&self.file, self.closed) {
            (Some(file), false) => file.clone(),
            _ => {
                return Err(FileError::new(
                    FileErrorCode::Invalid,
                    "Text line reader is closed",
                    Some(self.path.clone()),
                    None,
                ));
            }
        };

        let mut newline = self.buffered.find('\n');
        while newline.is_none() && !self.ended {
            #[cfg(feature = "test-hooks")]
            if let Some(before_read) = self.hooks.before_read.as_ref() {
                before_read().await;
            }
            // Explicit positions allow an aborted read to be retried without skipping bytes.
            let chunk = std::mem::take(&mut self.chunk);
            let offset = self.byte_offset;
            let path = self.path.clone();
            let file = file.clone();
            let (chunk, bytes_read) = run_blocking(&self.path, move || {
                let mut chunk = chunk;
                let read = read_at(&file, &mut chunk, offset);
                read.map(|n| (chunk, n))
                    .map_err(|error| handle_error(&error, "read", &path))
            })
            .await?;
            self.chunk = chunk;
            abort_result(context, Some(&self.path))?;
            self.byte_offset += bytes_read as u64;
            self.ended = bytes_read == 0;
            let text = if self.ended {
                self.decoder.finish()
            } else {
                self.decoder.decode(&self.chunk[..bytes_read])
            };
            // Only the new text is scanned, so a line longer than one read is not rescanned per read.
            if let Some(found) = text.find('\n') {
                newline = Some(self.buffered.len() + found);
            }
            self.buffered.push_str(&text);
        }
        if let Some(newline) = newline {
            let rest = self.buffered.split_off(newline + 1);
            let mut text = std::mem::replace(&mut self.buffered, rest);
            text.truncate(newline);
            return Ok(Some(TextLine {
                text,
                terminated: true,
            }));
        }
        if self.buffered.is_empty() {
            return Ok(None);
        }
        let text = std::mem::take(&mut self.buffered);
        Ok(Some(TextLine {
            text,
            terminated: false,
        }))
    }

    async fn close(&mut self, _context: &Context) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.buffered = String::new();
        // Closing is best-effort, including after cancellation or an earlier I/O failure.
        self.file = None;
    }
}

#[cfg(unix)]
fn read_at(file: &std::fs::File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    loop {
        match file.read_at(buffer, offset) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            result => return result,
        }
    }
}

#[cfg(windows)]
fn read_at(file: &std::fs::File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_read(buffer, offset)
}

fn closed_result<T>(what: &str, path: &str) -> Result<T, FileError> {
    Err(FileError::new(
        FileErrorCode::Invalid,
        format!("{what} is closed"),
        Some(path.to_owned()),
        None,
    ))
}

struct NodeBinaryReader {
    file: Mutex<Option<Arc<std::fs::File>>>,
    path: String,
}

impl NodeBinaryReader {
    fn new(file: std::fs::File, path: String) -> Self {
        Self {
            file: Mutex::new(Some(Arc::new(file))),
            path,
        }
    }

    fn open_file(&self) -> Result<Arc<std::fs::File>, FileError> {
        match &*self.file.lock() {
            Some(file) => Ok(file.clone()),
            None => closed_result("Binary reader", &self.path),
        }
    }
}

#[async_trait]
impl BinaryReader for NodeBinaryReader {
    async fn info(&self, context: &Context) -> Result<FileInfo, FileError> {
        abort_result(context, Some(&self.path))?;
        let file = self.open_file()?;
        let path = self.path.clone();
        run_blocking(&self.path, move || {
            let stats = file
                .metadata()
                .map_err(|error| handle_error(&error, "fstat", &path))?;
            file_info_from_stats(&path, &stats)
        })
        .await
    }

    async fn read(
        &self,
        offset: f64,
        length: f64,
        context: &Context,
    ) -> Result<Vec<u8>, FileError> {
        abort_result(context, Some(&self.path))?;
        let file = self.open_file()?;
        if !is_safe_integer(offset) || offset < 0.0 || !is_safe_integer(length) || length < 0.0 {
            return Err(FileError::new(
                FileErrorCode::Invalid,
                "Offset and length must be non-negative safe integers",
                Some(self.path.clone()),
                None,
            ));
        }
        let (offset, length) = (offset as u64, length as u64);
        let mut bytes: Vec<u8> = Vec::new();
        let mut total: u64 = 0;
        while total < length {
            let size = (length - total).min(BINARY_READ_CHUNK as u64) as usize;
            let file = file.clone();
            let path = self.path.clone();
            let position = offset + total;
            let chunk = run_blocking(&self.path, move || {
                let mut chunk = vec![0; size];
                let bytes_read = read_at(&file, &mut chunk, position)
                    .map_err(|error| handle_error(&error, "read", &path))?;
                chunk.truncate(bytes_read);
                Ok(chunk)
            })
            .await?;
            abort_result(context, Some(&self.path))?;
            if chunk.is_empty() {
                break;
            }
            total += chunk.len() as u64;
            if bytes.is_empty() {
                bytes = chunk;
            } else {
                bytes.extend_from_slice(&chunk);
            }
        }
        Ok(bytes)
    }

    async fn scan_lines(
        &self,
        options: ScanLinesOptions,
        context: &Context,
    ) -> Result<LineScan, FileError> {
        abort_result(context, Some(&self.path))?;
        let file = self.open_file()?;
        let Ok(mut scanner) = LineScanner::new(options.start_line, options.end_line) else {
            return Err(FileError::new(
                FileErrorCode::Invalid,
                "Invalid line range",
                Some(self.path.clone()),
                None,
            ));
        };
        let mut chunk = vec![0u8; 64 * 1024];
        let mut position: u64 = 0;
        loop {
            let file = file.clone();
            let path = self.path.clone();
            let (returned, bytes_read) = run_blocking(&self.path, move || {
                let mut chunk = chunk;
                read_at(&file, &mut chunk, position)
                    .map(|n| (chunk, n))
                    .map_err(|error| handle_error(&error, "read", &path))
            })
            .await?;
            chunk = returned;
            abort_result(context, Some(&self.path))?;
            if bytes_read == 0 {
                return Ok(scanner.finish());
            }
            scanner.push(&chunk[..bytes_read]);
            position += bytes_read as u64;
        }
    }

    async fn close(&self, _context: &Context) {
        self.file.lock().take();
    }
}

struct NodeDirReader {
    dir: Option<tokio::fs::ReadDir>,
    path: String,
    done: bool,
    closed: bool,
}

#[async_trait]
impl DirReader for NodeDirReader {
    async fn next(&mut self, max_entries: f64, context: &Context) -> Result<DirPage, FileError> {
        abort_result(context, Some(&self.path))?;
        if self.closed {
            return closed_result("Directory reader", &self.path);
        }
        if !is_safe_integer(max_entries) || max_entries <= 0.0 {
            return Err(FileError::new(
                FileErrorCode::Invalid,
                "maxEntries must be a positive safe integer",
                Some(self.path.clone()),
                None,
            ));
        }
        let mut entries: Vec<FileInfo> = Vec::new();
        while !self.done && (entries.len() as f64) < max_entries {
            let Some(dir) = self.dir.as_mut() else {
                return closed_result("Directory reader", &self.path);
            };
            let entry = dir
                .next_entry()
                .await
                .map_err(|error| handle_error(&error, "readdir", &self.path))?;
            let Some(entry) = entry else {
                self.done = true;
                break;
            };
            abort_result(context, Some(&self.path))?;
            let entry_path = resolve(&[&self.path, &entry.file_name().to_string_lossy()]);
            let stats = match tokio::fs::symlink_metadata(&entry_path).await {
                Ok(stats) => stats,
                // Removed between enumeration and lstat: not part of the listing any more.
                Err(error) if error.raw_os_error() == Some(libc::ENOENT) => continue,
                Err(error) => return Err(fs_error(&error, "lstat", &entry_path)),
            };
            if let Ok(info) = file_info_from_stats(&entry_path, &stats) {
                entries.push(info);
            }
        }
        Ok(DirPage {
            entries,
            done: self.done,
        })
    }

    async fn close(&mut self, _context: &Context) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.dir = None;
    }
}

fn symlink_refused(path: &str, cause: Option<ErrorCause>) -> FileError {
    FileError::new(
        FileErrorCode::Invalid,
        "Refusing to follow a symbolic link",
        Some(path.to_owned()),
        cause,
    )
}

/// The options of `new NodeExecutionEnv(...)`.
#[derive(Debug, Clone, Default)]
pub struct NodeExecutionEnvOptions {
    pub cwd: String,
    pub shell_path: Option<String>,
    pub shell_env: Option<IndexMap<String, String>>,
    pub watch: Option<NodeWatchOptions>,
}

pub struct NodeExecutionEnv {
    /// Every local environment sees the same files.
    pub id: String,
    pub cwd: String,
    shell_path: Option<String>,
    shell_env: Option<IndexMap<String, String>>,
    watch_options: NodeWatchOptions,
    active_child_pids: Mutex<HashSet<u32>>,
    hooks: Hooks,
}

impl fmt::Debug for NodeExecutionEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeExecutionEnv")
            .field("id", &self.id)
            .field("cwd", &self.cwd)
            .field("shell_path", &self.shell_path)
            .finish_non_exhaustive()
    }
}

impl NodeExecutionEnv {
    // Without the `test-hooks` feature, `Hooks` is a unit struct.
    #[allow(clippy::default_constructed_unit_structs)]
    pub fn new(options: NodeExecutionEnvOptions) -> Self {
        Self {
            id: "node:local".to_owned(),
            cwd: options.cwd,
            shell_path: options.shell_path,
            shell_env: options.shell_env,
            watch_options: options.watch.unwrap_or_default(),
            active_child_pids: Mutex::new(HashSet::new()),
            hooks: Hooks::default(),
        }
    }

    /// This environment with `hooks`.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn with_test_hooks(mut self, hooks: NodeTestHooks) -> Self {
        self.hooks = hooks;
        self
    }
}

/// Removes a child from the active ones when `exec` settles, and kills its process group when the `exec` future is
/// dropped before the child exited.
struct ChildGuard<'a> {
    active_child_pids: &'a Mutex<HashSet<u32>>,
    pid: Option<u32>,
    exited: bool,
}

impl Drop for ChildGuard<'_> {
    fn drop(&mut self) {
        let Some(pid) = self.pid else {
            return;
        };
        if !self.exited {
            kill_process_tree(pid);
        }
        self.active_child_pids.lock().remove(&pid);
    }
}

/// What the timeout found once its deadline passed.
struct TimedOut {
    /// Set when the process had already exited.
    exited: Option<ExitedProcess>,
}

/// The state of one `exec` call.
struct Execution<'a> {
    env: &'a NodeExecutionEnv,
    context: &'a Context,
    options: &'a ShellExecOptions,
    pid: Option<u32>,
    timed_out: Option<TimedOut>,
    callback_error: Option<ExecutionError>,
    spill_error: Option<ExecutionError>,
    spill_prefix: Vec<Vec<u8>>,
    spill_path: Option<String>,
    spill_started: bool,
    spill_stream: Option<BufWriter<tokio::fs::File>>,
    // One decoder per stream, so a character split across chunks of one stream survives interleaving.
    stdout_decoder: Utf8Decoder,
    stderr_decoder: Utf8Decoder,
    // Output seen before the spill starts: counted against the thresholds and kept for the spill's prefix.
    seen_bytes: f64,
    seen_newlines: f64,
}

impl Execution<'_> {
    fn on_abort(&self) {
        if let Some(pid) = self.pid {
            kill_process_tree(pid);
        }
    }

    fn fail_callback(&mut self, cause: ErrorCause) {
        if self.callback_error.is_some() {
            return;
        }
        self.callback_error = Some(ExecutionError::new(
            ExecutionErrorCode::CallbackError,
            cause.to_string(),
            Some(cause),
        ));
        self.on_abort();
    }

    // No output reaches the caller after exec() settled, for example from a descendant holding stdio open: output is
    // read only until exec() returns.
    fn emit(&mut self, text: &str, stream: ShellOutputStream) {
        let Some(on_output) = self.options.on_output.as_ref() else {
            return;
        };
        if text.is_empty() || self.callback_error.is_some() {
            return;
        }
        let info = ShellOutputInfo {
            stream,
            skipped: None,
        };
        let context = self.context;
        if let Err(cause) = on_output(text, context, &info) {
            self.fail_callback(cause);
        }
    }

    fn fail_spill(&mut self, message: &str, cause: Option<ErrorCause>) {
        if self.spill_error.is_some() {
            return;
        }
        self.spill_error = Some(ExecutionError::new(
            ExecutionErrorCode::Unknown,
            format!("Failed to preserve complete shell output: {message}"),
            cause,
        ));
        self.on_abort();
    }

    async fn write_spill(&mut self, chunk: &[u8]) {
        if chunk.is_empty() || self.spill_error.is_some() {
            return;
        }
        #[cfg(feature = "test-hooks")]
        if self.spill_stream.is_some()
            && let Some(before_spill_write) = self.env.hooks.before_spill_write.as_ref()
        {
            before_spill_write().await;
        }
        let Some(stream) = self.spill_stream.as_mut() else {
            return;
        };
        if let Err(error) = stream.write_all(chunk).await {
            let path = self.spill_path.clone();
            let error = ErrnoException::from_io(&error, "write", path.as_deref());
            let message = error.message.clone();
            self.fail_spill(&message, Some(Arc::new(error)));
        }
    }

    async fn start_spill(&mut self, chunk: &[u8]) {
        if self.spill_stream.is_some() {
            self.write_spill(chunk).await;
            return;
        }
        // A spill whose file could not be created keeps nothing.
        if self.spill_started {
            return;
        }
        self.spill_started = true;
        let prefix = CreateTempFileOptions {
            prefix: Some("pi-output-".to_owned()),
            suffix: Some(".log".to_owned()),
        };
        let created = match self.env.create_temp_file(Some(prefix), self.context).await {
            Ok(created) => created,
            Err(error) => {
                let message = error.message.clone();
                self.fail_spill(&message, Some(Arc::new(error)));
                return;
            }
        };
        self.spill_path = Some(created.clone());
        match tokio::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&created)
            .await
        {
            Ok(file) => {
                self.spill_stream = Some(BufWriter::with_capacity(SPILL_HIGH_WATER_MARK, file));
                self.write_spill(chunk).await;
            }
            Err(error) => {
                let error = ErrnoException::from_io(&error, "open", Some(&created));
                let message = error.message.clone();
                self.fail_spill(&message, Some(Arc::new(error)));
            }
        }
    }

    async fn finish_spill(&mut self) {
        let Some(mut stream) = self.spill_stream.take() else {
            return;
        };
        if self.spill_error.is_some() {
            return;
        }
        if let Err(error) = stream.shutdown().await {
            let path = self.spill_path.clone();
            let error = ErrnoException::from_io(&error, "write", path.as_deref());
            let message = error.message.clone();
            self.fail_spill(&message, Some(Arc::new(error)));
        }
    }

    async fn feed(&mut self, source: ShellOutputStream, chunk: &[u8]) {
        let text = match source {
            ShellOutputStream::Stdout => self.stdout_decoder.decode(chunk),
            ShellOutputStream::Stderr => self.stderr_decoder.decode(chunk),
        };
        self.emit(&text, source);
        let Some(spill) = self.options.spill else {
            return;
        };
        if chunk.is_empty() {
            return;
        }
        if self.spill_started {
            self.start_spill(chunk).await;
            return;
        }
        self.seen_bytes += chunk.len() as f64;
        self.seen_newlines += chunk.iter().filter(|byte| **byte == b'\n').count() as f64;
        let lines = self.seen_newlines
            + if chunk.last() == Some(&b'\n') {
                0.0
            } else {
                1.0
            };
        if self.seen_bytes <= spill.after_bytes && lines <= spill.after_lines {
            self.spill_prefix.push(chunk.to_vec());
            return;
        }
        for prefix in std::mem::take(&mut self.spill_prefix) {
            self.start_spill(&prefix).await;
        }
        self.start_spill(chunk).await;
    }
}

/// One read from a pipe that is still open; never resolves for a closed one.
async fn read_pipe<R: AsyncRead + Unpin>(pipe: &mut Option<R>, buffer: &mut [u8]) -> usize {
    match pipe {
        // A read error ends the stream as Node's stream "end" would.
        Some(pipe) => pipe.read(buffer).await.unwrap_or(0),
        None => std::future::pending().await,
    }
}

async fn sleep_until_or_never(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn wait_aborted(signal: Option<&AbortSignal>) {
    match signal {
        Some(signal) => signal.wait().await,
        None => std::future::pending().await,
    }
}

/// A process killed by a signal (e.g. OOM killer) has no exit code; map it to the conventional 128 + signal number so
/// callers do not mistake it for a successful exit.
fn exit_code_of(status: ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    1
}

#[async_trait]
impl FileSystem for NodeExecutionEnv {
    fn id(&self) -> &str {
        &self.id
    }

    fn cwd(&self) -> &str {
        &self.cwd
    }

    async fn absolute_path(&self, path: &str, _context: &Context) -> Result<String, FileError> {
        Ok(resolve_path(&self.cwd, path))
    }

    async fn join_path(&self, parts: &[&str], _context: &Context) -> Result<String, FileError> {
        Ok(join(parts))
    }

    async fn read_text_file(&self, path: &str, context: &Context) -> Result<String, FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let bytes = read_whole_file(&resolved).await?;
        if context.abort_signal().is_some_and(AbortSignal::aborted) {
            return Err(to_file_error(
                ErrnoException::abort_error().into(),
                Some(&resolved),
            ));
        }
        // A leading byte-order mark stays as U+FEFF.
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn open_text_line_reader(
        &self,
        path: &str,
        context: &Context,
    ) -> Result<Box<dyn TextLineReader>, FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let open_path = resolved.clone();
        let file = run_blocking(&resolved, move || {
            std::fs::File::open(&open_path).map_err(|error| fs_error(&error, "open", &open_path))
        })
        .await?;
        abort_result(context, Some(&resolved))?;
        Ok(Box::new(NodeTextLineReader::new(
            file,
            resolved,
            self.hooks.clone(),
        )))
    }

    async fn read_text_lines(
        &self,
        path: &str,
        options: Option<ReadTextLinesOptions>,
        context: &Context,
    ) -> Result<Vec<String>, FileError> {
        let max_lines = options.and_then(|options| options.max_lines);
        if max_lines.is_some_and(|max_lines| max_lines <= 0.0) {
            return Ok(Vec::new());
        }
        let mut reader = self.open_text_line_reader(path, context).await?;
        let mut lines: Vec<String> = Vec::new();
        let result = loop {
            if max_lines.is_some_and(|max_lines| lines.len() as f64 >= max_lines) {
                break Ok(());
            }
            match reader.read_line(context).await {
                Err(error) => break Err(error),
                Ok(None) => break Ok(()),
                Ok(Some(line)) => lines.push(line.text),
            }
        };
        reader.close(context).await;
        result.map(|()| lines)
    }

    async fn read_binary_file(&self, path: &str, context: &Context) -> Result<Vec<u8>, FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let bytes = read_whole_file(&resolved).await?;
        if context.abort_signal().is_some_and(AbortSignal::aborted) {
            return Err(to_file_error(
                ErrnoException::abort_error().into(),
                Some(&resolved),
            ));
        }
        Ok(bytes)
    }

    async fn open_binary_reader(
        &self,
        path: &str,
        options: Option<OpenBinaryReaderOptions>,
        context: &Context,
    ) -> Result<Box<dyn BinaryReader>, FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let no_follow = options.and_then(|options| options.no_follow) == Some(true);
        let open_path = resolved.clone();
        let file = run_blocking(&resolved, move || {
            let mut open_options = OpenOptions::new();
            open_options.read(true);
            #[cfg(windows)]
            {
                // Windows has no O_NOFOLLOW; check the final component before opening (not race-free).
                if no_follow {
                    let stats = std::fs::symlink_metadata(&open_path)
                        .map_err(|error| fs_error(&error, "lstat", &open_path))?;
                    if stats.file_type().is_symlink() {
                        return Err(symlink_refused(&open_path, None));
                    }
                }
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                // Nonblocking, so opening a FIFO does not wait for a writer.
                let mut flags = libc::O_NONBLOCK;
                if no_follow {
                    flags |= libc::O_NOFOLLOW;
                }
                open_options.custom_flags(flags);
            }
            let file = match open_options.open(&open_path) {
                Ok(file) => file,
                Err(error) => {
                    // O_NOFOLLOW reports a final-component symlink as ELOOP (EMLINK on some BSDs).
                    let errno = error.raw_os_error();
                    if no_follow && (errno == Some(libc::ELOOP) || errno == Some(libc::EMLINK)) {
                        let cause: ErrorCause =
                            Arc::new(ErrnoException::from_io(&error, "open", Some(&open_path)));
                        return Err(symlink_refused(&open_path, Some(cause)));
                    }
                    return Err(fs_error(&error, "open", &open_path));
                }
            };
            let stats = file
                .metadata()
                .map_err(|error| handle_error(&error, "fstat", &open_path))?;
            if !stats.is_file() {
                return Err(if stats.is_dir() {
                    FileError::new(
                        FileErrorCode::IsDirectory,
                        "EISDIR: illegal operation on a directory, read",
                        Some(open_path),
                        None,
                    )
                } else {
                    FileError::new(
                        FileErrorCode::Invalid,
                        "Not a regular file",
                        Some(open_path),
                        None,
                    )
                });
            }
            Ok(file)
        })
        .await?;
        abort_result(context, Some(&resolved))?;
        Ok(Box::new(NodeBinaryReader::new(file, resolved)))
    }

    async fn write_file(
        &self,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let parent = resolve(&[&resolved, ".."]);
        tokio::fs::create_dir_all(&parent)
            .await
            .map_err(|error| fs_error(&error, "mkdir", &parent))?;
        abort_result(context, Some(&resolved))?;
        tokio::fs::write(&resolved, content.as_bytes())
            .await
            .map_err(|error| fs_error(&error, "open", &resolved))?;
        Ok(())
    }

    async fn append_file(
        &self,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let parent = resolve(&[&resolved, ".."]);
        tokio::fs::create_dir_all(&parent)
            .await
            .map_err(|error| fs_error(&error, "mkdir", &parent))?;
        abort_result(context, Some(&resolved))?;
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&resolved)
            .await
            .map_err(|error| fs_error(&error, "open", &resolved))?;
        file.write_all(content.as_bytes())
            .await
            .map_err(|error| handle_error(&error, "write", &resolved))?;
        file.flush()
            .await
            .map_err(|error| handle_error(&error, "write", &resolved))?;
        abort_result(context, Some(&resolved))
    }

    async fn truncate_file(
        &self,
        path: &str,
        size: f64,
        context: &Context,
    ) -> Result<(), FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        if !is_safe_integer(size) || size < 0.0 {
            return Err(FileError::new(
                FileErrorCode::Invalid,
                "File size must be a non-negative safe integer",
                Some(resolved),
                None,
            ));
        }
        let open_path = resolved.clone();
        run_blocking(&resolved, move || {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&open_path)
                .map_err(|error| fs_error(&error, "open", &open_path))?;
            file.set_len(size as u64)
                .map_err(|error| handle_error(&error, "ftruncate", &open_path))
        })
        .await?;
        abort_result(context, Some(&resolved))
    }

    async fn flush_file(&self, path: &str, context: &Context) -> Result<(), FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let open_path = resolved.clone();
        let hooks = self.hooks.clone();
        run_blocking(&resolved, move || {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&open_path)
                .map_err(|error| fs_error(&error, "open", &open_path))?;
            // POSIX refuses to open a directory for writing; Windows opens it, so check explicitly.
            let stats = file
                .metadata()
                .map_err(|error| handle_error(&error, "fstat", &open_path))?;
            if stats.is_dir() {
                return Err(FileError::new(
                    FileErrorCode::IsDirectory,
                    "Is a directory",
                    Some(open_path),
                    None,
                ));
            }
            sync_handle(&file, &hooks).map_err(|error| handle_error(&error, "fsync", &open_path))
        })
        .await?;
        abort_result(context, Some(&resolved))
    }

    async fn flush_dir(&self, path: &str, context: &Context) -> Result<(), FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let open_path = resolved.clone();
        let hooks = self.hooks.clone();
        run_blocking(&resolved, move || {
            let not_directory = || {
                FileError::new(
                    FileErrorCode::NotDirectory,
                    "Not a directory",
                    Some(open_path.clone()),
                    None,
                )
            };
            let directory;
            #[cfg(windows)]
            {
                // Windows flushes a handle only with write access, and opens a file that way too: check the kind first.
                let stats = std::fs::metadata(&open_path)
                    .map_err(|error| fs_error(&error, "stat", &open_path))?;
                if !stats.is_dir() {
                    return Err(not_directory());
                }
                directory = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&open_path)
                    .map_err(|error| fs_error(&error, "open", &open_path))?;
                // Again on the handle: the path may have changed since.
                let stats = directory
                    .metadata()
                    .map_err(|error| handle_error(&error, "fstat", &open_path))?;
                if !stats.is_dir() {
                    return Err(not_directory());
                }
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                let _ = not_directory;
                // POSIX opens a directory read-only only. O_DIRECTORY refuses anything else at the open itself:
                // without it a FIFO would block the open until a writer came.
                directory = OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_DIRECTORY)
                    .open(&open_path)
                    .map_err(|error| fs_error(&error, "open", &open_path))?;
            }
            sync_handle(&directory, &hooks)
                .map_err(|error| handle_error(&error, "fsync", &open_path))
        })
        .await?;
        abort_result(context, Some(&resolved))
    }

    async fn rename_file(
        &self,
        source_path: &str,
        destination_path: &str,
        context: &Context,
    ) -> Result<(), FileError> {
        let source = resolve_path(&self.cwd, source_path);
        let destination = resolve_path(&self.cwd, destination_path);
        abort_result(context, Some(&destination))?;
        tokio::fs::rename(&source, &destination)
            .await
            .map_err(|error| {
                to_file_error(
                    ErrnoException::from_io_dest(
                        &error,
                        "rename",
                        Some(&source),
                        Some(&destination),
                    )
                    .into(),
                    Some(&source),
                )
            })
    }

    async fn file_info(&self, path: &str, context: &Context) -> Result<FileInfo, FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let stats = tokio::fs::symlink_metadata(&resolved)
            .await
            .map_err(|error| fs_error(&error, "lstat", &resolved))?;
        file_info_from_stats(&resolved, &stats)
    }

    async fn list_dir(&self, path: &str, context: &Context) -> Result<Vec<FileInfo>, FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let entries = read_dir_names(&resolved).await?;
        let mut infos: Vec<FileInfo> = Vec::new();
        for name in entries {
            abort_result(context, Some(&resolved))?;
            let entry_path = resolve(&[&resolved, &name]);
            #[cfg(feature = "test-hooks")]
            if let Some(before_lstat) = self.hooks.before_lstat.as_ref() {
                before_lstat(&entry_path).await;
            }
            match tokio::fs::symlink_metadata(&entry_path).await {
                Ok(stats) => {
                    if let Ok(info) = file_info_from_stats(&entry_path, &stats) {
                        infos.push(info);
                    }
                }
                // Removed between enumeration and lstat: not part of the listing any more.
                Err(error) if error.raw_os_error() == Some(libc::ENOENT) => {}
                Err(error) => return Err(fs_error(&error, "lstat", &entry_path)),
            }
        }
        Ok(infos)
    }

    async fn open_dir_reader(
        &self,
        path: &str,
        context: &Context,
    ) -> Result<Box<dyn DirReader>, FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let dir = tokio::fs::read_dir(&resolved)
            .await
            .map_err(|error| fs_error(&error, "opendir", &resolved))?;
        abort_result(context, Some(&resolved))?;
        Ok(Box::new(NodeDirReader {
            dir: Some(dir),
            path: resolved,
            done: false,
            closed: false,
        }))
    }

    async fn watch(
        &self,
        targets: &[WatchTarget],
        on_change: OnFileChange,
        context: &Context,
    ) -> Result<Box<dyn FileWatcher>, FileError> {
        abort_result(context, None)?;
        let cwd = self.cwd.clone();
        let watcher = NodeFileWatcher::open(
            targets,
            move |path| resolve_path(&cwd, path),
            on_change,
            self.watch_options,
        )
        .await
        .map_err(|error| to_file_error(error, None))?;
        if let Err(error) = abort_result(context, None) {
            watcher.stop(context).await;
            return Err(error);
        }
        Ok(Box::new(watcher))
    }

    async fn canonical_path(&self, path: &str, context: &Context) -> Result<String, FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let canonical = tokio::fs::canonicalize(&resolved)
            .await
            .map_err(|error| fs_error(&error, "realpath", &resolved))?;
        Ok(canonical.to_string_lossy().into_owned())
    }

    async fn exists(&self, path: &str, context: &Context) -> Result<bool, FileError> {
        match self.file_info(path, context).await {
            Ok(_) => Ok(true),
            Err(error) if error.code == FileErrorCode::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn create_dir(
        &self,
        path: &str,
        options: Option<CreateDirOptions>,
        context: &Context,
    ) -> Result<(), FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let recursive = options
            .and_then(|options| options.recursive)
            .unwrap_or(true);
        let created = if recursive {
            tokio::fs::create_dir_all(&resolved).await
        } else {
            tokio::fs::create_dir(&resolved).await
        };
        created.map_err(|error| fs_error(&error, "mkdir", &resolved))
    }

    async fn remove(
        &self,
        path: &str,
        options: Option<RemoveOptions>,
        context: &Context,
    ) -> Result<(), FileError> {
        let resolved = resolve_path(&self.cwd, path);
        abort_result(context, Some(&resolved))?;
        let options = options.unwrap_or_default();
        rm(
            &resolved,
            options.recursive.unwrap_or(false),
            options.force.unwrap_or(false),
        )
        .await
        .map_err(|error| to_file_error(error, Some(&resolved)))
    }

    async fn create_temp_dir(
        &self,
        prefix: Option<&str>,
        context: &Context,
    ) -> Result<String, FileError> {
        abort_result(context, None)?;
        let prefix = prefix.unwrap_or("tmp-");
        let template = join(&[&tmpdir(), prefix]);
        run_blocking(&template, {
            let template = template.clone();
            move || mkdtemp(&template).map_err(|error| to_file_error(error.into(), None))
        })
        .await
    }

    async fn create_temp_file(
        &self,
        options: Option<CreateTempFileOptions>,
        context: &Context,
    ) -> Result<String, FileError> {
        #[cfg(feature = "test-hooks")]
        if let Some(created) = self
            .hooks
            .create_temp_file
            .as_ref()
            .and_then(|create_temp_file| create_temp_file(options.as_ref()))
        {
            return created;
        }
        let dir = self.create_temp_dir(Some("tmp-"), context).await?;
        let options = options.unwrap_or_default();
        let file_path = join(&[
            &dir,
            &format!(
                "{}{}{}",
                options.prefix.as_deref().unwrap_or(""),
                uuid::Uuid::new_v4(),
                options.suffix.as_deref().unwrap_or("")
            ),
        ]);
        tokio::fs::write(&file_path, b"")
            .await
            .map_err(|error| fs_error(&error, "open", &file_path))?;
        Ok(file_path)
    }
}

#[async_trait]
impl Shell for NodeExecutionEnv {
    async fn exec(
        &self,
        command: ExecCommand,
        options: Option<ShellExecOptions>,
        context: &Context,
    ) -> Result<ShellExecResult, ExecutionError> {
        let signal = context.abort_signal();
        if signal.is_some_and(AbortSignal::aborted) {
            return Err(ExecutionError::new(
                ExecutionErrorCode::Aborted,
                "aborted",
                None,
            ));
        }
        let options = options.unwrap_or_default();
        let timeout_ms = resolve_timeout_ms(options.timeout)?;

        let cwd = match options.cwd.as_deref() {
            Some(cwd) if !cwd.is_empty() => resolve_path(&self.cwd, cwd),
            _ => self.cwd.clone(),
        };
        // A string runs through the shell; an argv array runs its program directly, without shell parsing.
        let program: String;
        let args: Vec<String>;
        let mut stdin_command: Option<String> = None;
        let mut env_command: Option<String> = None;
        match command {
            ExecCommand::Shell(command) => {
                let shell_config = get_shell_config(self.shell_path.as_deref()).await?;
                let transport = shell_config
                    .command_transport
                    .unwrap_or(CommandTransport::Argv);
                program = shell_config.shell;
                args = if transport == CommandTransport::Argv {
                    let mut args = shell_config.args;
                    args.push(command.clone());
                    args
                } else {
                    shell_config.args
                };
                if transport == CommandTransport::Stdin {
                    stdin_command = Some(command.clone());
                }
                if transport == CommandTransport::Env {
                    env_command = Some(command);
                }
            }
            ExecCommand::Direct(command) => {
                let mut parts = command.into_iter();
                let Some(first) = parts.next() else {
                    return Err(ExecutionError::new(
                        ExecutionErrorCode::SpawnError,
                        "Empty argv: no program to run",
                        None,
                    ));
                };
                program = first;
                args = parts.collect();
            }
        }
        if let Err(error) = tokio::fs::metadata(&cwd).await {
            let cause: ErrorCause = Arc::new(ErrnoException::from_io(&error, "access", Some(&cwd)));
            return Err(ExecutionError::new(
                ExecutionErrorCode::SpawnError,
                format!("Working directory does not exist: {cwd}\nCannot execute bash commands."),
                Some(cause),
            ));
        }

        let extra_env = match env_command {
            None => options.env.clone(),
            Some(env_command) => {
                let mut env = options.env.clone().unwrap_or_default();
                env.insert(SHELL_COMMAND_ENV_VAR.to_owned(), env_command);
                Some(env)
            }
        };
        let env = get_shell_env(
            self.shell_env.as_ref(),
            extra_env.as_ref(),
            options.inherit_env.unwrap_or(true),
        );
        // pi-spawn looks a program without a slash up in the child's `PATH` (`/usr/bin:/bin` without one), relative
        // to `cwd`, as libuv's `uv__spawn_resolve_and_spawn` does: an entry where `posix_spawn` fails with EACCES,
        // ENOENT or ENOTDIR moves on to the next, any other error (ENOEXEC, ELOOP) ends the search, and EACCES from
        // any entry wins over ENOENT and ENOTDIR.
        let mut spawn = pi_durable_rs_spawn::Command::new(&program);
        spawn
            .args(&args)
            .current_dir(&cwd)
            .env_clear()
            .envs(&env)
            .stdin(if stdin_command.is_none() {
                Stdio::null()
            } else {
                Stdio::piped()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        if platform() != "win32" {
            // Node's `detached`: a process group of its own, so killing the group kills the command's
            // descendants.
            spawn.process_group(0);
        }
        let spawned = spawn.spawn();
        let mut child = match spawned {
            Ok(child) => child,
            Err(error) => {
                let code = error
                    .raw_os_error()
                    .and_then(errno_name)
                    .map_or_else(|| error.to_string(), |(code, _)| code.to_owned());
                // Node's `ChildProcess.prototype.spawn` throws `ErrnoException(err, "spawn")` for an error
                // other than EACCES, EAGAIN, EMFILE, ENFILE and ENOENT (ENOEXEC, ELOOP, ENOTDIR, ENAMETOOLONG), and
                // `exec` fails with its message. Those five fail as the child's `error` event, with the program in
                // the syscall and the path.
                let thrown = error.raw_os_error().is_some_and(|errno| {
                    !matches!(
                        errno,
                        libc::EACCES | libc::EAGAIN | libc::EMFILE | libc::ENFILE | libc::ENOENT
                    )
                });
                let (syscall, path) = if thrown {
                    ("spawn".to_owned(), None)
                } else {
                    (format!("spawn {program}"), Some(program.clone()))
                };
                let message = format!("{syscall} {code}");
                let cause: ErrorCause = Arc::new(ErrnoException {
                    code: Some(code),
                    message: message.clone(),
                    path,
                    syscall: Some(syscall),
                });
                return Err(ExecutionError::new(
                    ExecutionErrorCode::SpawnError,
                    message,
                    Some(cause),
                ));
            }
        };
        // The process runs once the spawn returns: its run time and the deadline count the setup below, but not the
        // work of the spawn itself.
        let started_at = Instant::now();
        let pid = child.id();
        let mut guard = ChildGuard {
            active_child_pids: &self.active_child_pids,
            pid,
            exited: false,
        };
        if let Some(pid) = pid {
            self.active_child_pids.lock().insert(pid);
        }
        if let (Some(stdin_command), Some(mut stdin)) = (stdin_command, child.stdin.take()) {
            tokio::spawn(async move {
                let _ = stdin.write_all(stdin_command.as_bytes()).await;
                let _ = stdin.shutdown().await;
            });
        }

        let mut execution = Execution {
            env: self,
            context,
            options: &options,
            pid,
            timed_out: None,
            callback_error: None,
            spill_error: None,
            spill_prefix: Vec::new(),
            spill_path: None,
            spill_started: false,
            spill_stream: None,
            stdout_decoder: Utf8Decoder::new(),
            stderr_decoder: Utf8Decoder::new(),
            seen_bytes: 0.0,
            seen_newlines: 0.0,
        };

        let mut timeout_deadline =
            timeout_ms.map(|timeout_ms| started_at + Duration::from_secs_f64(timeout_ms / 1000.0));
        let mut abort_pending = signal.is_some();
        let abort = wait_aborted(signal);
        tokio::pin!(abort);

        // Settle when the child exited and both pipes ended, or once output stops
        // for EXIT_STDIO_GRACE_MS after the exit, for example when a descendant holds stdio open.
        let mut stdout = child.stdout.take();
        let mut stderr = child.stderr.take();
        let mut stdout_buffer = vec![0u8; PIPE_READ_CHUNK];
        let mut stderr_buffer = vec![0u8; PIPE_READ_CHUNK];
        let mut exited: Option<ExitedProcess> = None;
        let mut idle_deadline: Option<Instant> = None;
        let grace = Duration::from_millis(EXIT_STDIO_GRACE_MS);
        loop {
            if exited.is_some() && stdout.is_none() && stderr.is_none() {
                break;
            }
            tokio::select! {
                bytes_read = read_pipe(&mut stdout, &mut stdout_buffer) => {
                    if bytes_read == 0 {
                        stdout = None;
                    } else {
                        execution.feed(ShellOutputStream::Stdout, &stdout_buffer[..bytes_read]).await;
                        if exited.is_some() {
                            idle_deadline = Some(Instant::now() + grace);
                        }
                    }
                }
                bytes_read = read_pipe(&mut stderr, &mut stderr_buffer) => {
                    if bytes_read == 0 {
                        stderr = None;
                    } else {
                        execution.feed(ShellOutputStream::Stderr, &stderr_buffer[..bytes_read]).await;
                        if exited.is_some() {
                            idle_deadline = Some(Instant::now() + grace);
                        }
                    }
                }
                status = child.wait(), if exited.is_none() => {
                    match status {
                        Ok(status) => {
                            guard.exited = true;
                            exited = Some(ExitedProcess {
                                exit_code: exit_code_of(status),
                                after_ms: started_at.elapsed().as_secs_f64() * 1000.0,
                            });
                            idle_deadline = Some(Instant::now() + grace);
                        }
                        Err(error) => {
                            let error = ErrnoException::from_io(&error, "wait", None);
                            let message = error.message.clone();
                            return Err(ExecutionError::new(
                                ExecutionErrorCode::SpawnError,
                                message,
                                Some(Arc::new(error)),
                            ));
                        }
                    }
                }
                () = sleep_until_or_never(idle_deadline), if idle_deadline.is_some() => break,
                () = sleep_until_or_never(timeout_deadline), if timeout_deadline.is_some() => {
                    timeout_deadline = None;
                    // After a stall, such as a slow output callback, the loop can notice the exit only once the
                    // deadline has passed. When the process exited is then unknown.
                    let exited = exited.filter(|exited| {
                        timeout_ms.is_some_and(|timeout_ms| exited.after_ms < timeout_ms)
                    });
                    execution.timed_out = Some(TimedOut { exited });
                    execution.on_abort();
                }
                () = &mut abort, if abort_pending => {
                    abort_pending = false;
                    execution.on_abort();
                }
            }
        }
        drop(stdout);
        drop(stderr);
        let Some(ExitedProcess { exit_code, .. }) = exited else {
            unreachable!("the output loop ends only after the child exited");
        };

        execution.finish_spill().await;
        let tail = execution.stdout_decoder.finish();
        execution.emit(&tail, ShellOutputStream::Stdout);
        let tail = execution.stderr_decoder.finish();
        execution.emit(&tail, ShellOutputStream::Stderr);
        if let Some(callback_error) = execution.callback_error {
            return Err(callback_error);
        }
        let interrupted = if let Some(TimedOut { exited }) = execution.timed_out {
            let mut timeout = ExecutionError::new(
                ExecutionErrorCode::Timeout,
                format!(
                    "timeout:{}",
                    options.timeout.map_or_else(
                        || "undefined".to_owned(),
                        pi_durable_rs_js::number_to_string
                    )
                ),
                None,
            );
            timeout.exited = exited;
            Some(timeout)
        } else if signal.is_some_and(AbortSignal::aborted) {
            Some(ExecutionError::new(
                ExecutionErrorCode::Aborted,
                "aborted",
                None,
            ))
        } else {
            None
        };
        if let Some(mut interrupted) = interrupted {
            if let Some(spill_path) = execution.spill_path {
                interrupted.spill_path = Some(spill_path);
            }
            return Err(interrupted);
        }
        if let Some(spill_error) = execution.spill_error {
            return Err(spill_error);
        }
        Ok(ShellExecResult {
            exit_code,
            spill_path: execution.spill_path,
        })
    }
}

#[async_trait]
impl ExecutionEnv for NodeExecutionEnv {
    async fn cleanup(&self, _context: &Context) {
        let pids: Vec<u32> = self.active_child_pids.lock().drain().collect();
        for pid in pids {
            kill_process_tree(pid);
        }
    }
}

/// `readFile(path)`: the whole file.
async fn read_whole_file(path: &str) -> Result<Vec<u8>, FileError> {
    let open_path = path.to_owned();
    run_blocking(path, move || {
        use std::io::Read;
        let mut file = std::fs::File::open(&open_path)
            .map_err(|error| fs_error(&error, "open", &open_path))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|error| handle_error(&error, "read", &open_path))?;
        Ok(bytes)
    })
    .await
}

/// `readdir(path)`: the names of a directory's entries in byte order, as libuv's `scandir` sorts them.
async fn read_dir_names(path: &str) -> Result<Vec<String>, FileError> {
    let read_path = path.to_owned();
    run_blocking(path, move || {
        let entries = std::fs::read_dir(&read_path)
            .map_err(|error| fs_error(&error, "scandir", &read_path))?;
        let mut names: Vec<std::ffi::OsString> = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| fs_error(&error, "scandir", &read_path))?;
            names.push(entry.file_name());
        }
        names.sort_by(|a, b| a.as_encoded_bytes().cmp(b.as_encoded_bytes()));
        Ok(names
            .into_iter()
            .map(|name| name.to_string_lossy().into_owned())
            .collect())
    })
    .await
}

/// `fs.promises.rm(path, { recursive, force })`.
async fn rm(path: &str, recursive: bool, force: bool) -> Result<(), NodeError> {
    let stats = match tokio::fs::symlink_metadata(path).await {
        Ok(stats) => stats,
        Err(error) if force && error.raw_os_error() == Some(libc::ENOENT) => return Ok(()),
        Err(error) => return Err(ErrnoException::from_io(&error, "lstat", Some(path)).into()),
    };
    if stats.is_dir() && !recursive {
        // Node's ERR_FS_EISDIR, a SystemError whose code is not an errno name.
        return Err(ErrnoException {
            code: Some("ERR_FS_EISDIR".to_owned()),
            message: format!("Path is a directory: rm returned EISDIR (is a directory) {path}"),
            path: Some(path.to_owned()),
            syscall: Some("rm".to_owned()),
        }
        .into());
    }
    let removed = if stats.is_dir() {
        tokio::fs::remove_dir_all(path).await
    } else {
        tokio::fs::remove_file(path).await
    };
    match removed {
        Ok(()) => Ok(()),
        Err(error) if force && error.raw_os_error() == Some(libc::ENOENT) => Ok(()),
        Err(error) => {
            let syscall = if stats.is_dir() { "rmdir" } else { "unlink" };
            Err(ErrnoException::from_io(&error, syscall, Some(path)).into())
        }
    }
}

/// `fs.mkdtemp(prefix)`: a new directory named `prefix` plus six random characters.
fn mkdtemp(prefix: &str) -> Result<String, ErrnoException> {
    const CHARACTERS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut last_error = None;
    for _ in 0..100 {
        let random = uuid::Uuid::new_v4();
        let suffix: String = random.as_bytes()[..6]
            .iter()
            .map(|byte| CHARACTERS[usize::from(*byte) % CHARACTERS.len()] as char)
            .collect();
        let path = format!("{prefix}{suffix}");
        #[cfg(unix)]
        let builder = {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = std::fs::DirBuilder::new();
            builder.mode(0o700);
            builder
        };
        #[cfg(not(unix))]
        let builder = std::fs::DirBuilder::new();
        match builder.create(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => last_error = Some(error),
            Err(error) => {
                return Err(ErrnoException::from_io(
                    &error,
                    "mkdtemp",
                    Some(&format!("{prefix}XXXXXX")),
                ));
            }
        }
    }
    let error = last_error.unwrap_or_else(|| io::Error::from_raw_os_error(libc::EEXIST));
    Err(ErrnoException::from_io(
        &error,
        "mkdtemp",
        Some(&format!("{prefix}XXXXXX")),
    ))
}

/// `os.homedir()`.
fn homedir() -> String {
    std::env::home_dir()
        .map(|home| home.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// `os.tmpdir()`.
fn tmpdir() -> String {
    if cfg!(windows) {
        return std::env::temp_dir().to_string_lossy().into_owned();
    }
    let mut path = ["TMPDIR", "TMP", "TEMP"]
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()))
        .unwrap_or_else(|| "/tmp".to_owned());
    if path.len() > 1 && path.ends_with('/') {
        path.pop();
    }
    path
}

/// `url.fileURLToPath(url)` on POSIX; `None` where it throws.
fn file_url_to_path(url: &str) -> Option<String> {
    let rest = url.strip_prefix("file://")?.replace('\\', "/");
    let rest = rest.split(['?', '#']).next().unwrap_or("");
    let (host, pathname) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, "/"),
    };
    if !host.is_empty() && !host.eq_ignore_ascii_case("localhost") {
        return None;
    }
    let lower = pathname.to_ascii_lowercase();
    if lower.contains("%2f") {
        return None;
    }
    let bytes = pathname.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = pathname.get(index + 1..index + 3)?;
            decoded.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

/// `path.isAbsolute` on POSIX.
fn is_absolute(path: &str) -> bool {
    path.starts_with('/')
}

/// Node's `normalizeString`: resolves `.` and `..` segments and drops empty ones.
fn normalize_string(path: &str, allow_above_root: bool) -> String {
    let mut segments: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                if segments.last().is_some_and(|last| *last != "..") {
                    segments.pop();
                } else if allow_above_root {
                    segments.push("..");
                }
            }
            segment => segments.push(segment),
        }
    }
    segments.join("/")
}

/// `path.resolve(...paths)` on POSIX.
pub(crate) fn resolve(paths: &[&str]) -> String {
    let mut resolved = String::new();
    let mut absolute = false;
    for path in paths.iter().rev() {
        if path.is_empty() {
            continue;
        }
        resolved = if resolved.is_empty() {
            (*path).to_owned()
        } else {
            format!("{path}/{resolved}")
        };
        if is_absolute(path) {
            absolute = true;
            break;
        }
    }
    if !absolute {
        let cwd = std::env::current_dir()
            .map(|cwd| cwd.to_string_lossy().into_owned())
            .unwrap_or_else(|_| "/".to_owned());
        resolved = if resolved.is_empty() {
            cwd
        } else {
            format!("{cwd}/{resolved}")
        };
    }
    let normalized = normalize_string(&resolved, false);
    format!("/{normalized}")
}

/// `path.normalize(path)` on POSIX.
fn normalize(path: &str) -> String {
    if path.is_empty() {
        return ".".to_owned();
    }
    let absolute = is_absolute(path);
    let trailing_separator = path.ends_with('/');
    let mut normalized = normalize_string(path, !absolute);
    if normalized.is_empty() {
        if absolute {
            return "/".to_owned();
        }
        return if trailing_separator { "./" } else { "." }.to_owned();
    }
    if trailing_separator {
        normalized.push('/');
    }
    if absolute {
        format!("/{normalized}")
    } else {
        normalized
    }
}

/// `path.join(...parts)` on POSIX.
pub(crate) fn join(parts: &[&str]) -> String {
    let joined = parts
        .iter()
        .filter(|part| !part.is_empty())
        .copied()
        .collect::<Vec<_>>()
        .join("/");
    if joined.is_empty() {
        return ".".to_owned();
    }
    normalize(&joined)
}

/// `path.basename(path)` on POSIX.
fn basename(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    match trimmed.rfind('/') {
        Some(index) => trimmed[index + 1..].to_owned(),
        None => trimmed.to_owned(),
    }
}

/// Node's `stats.mtimeMs`.
pub(crate) fn mtime_ms(stats: &Metadata) -> f64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        stats.mtime() as f64 * 1000.0 + stats.mtime_nsec() as f64 / 1_000_000.0
    }
    #[cfg(not(unix))]
    {
        stats
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0.0, |duration| duration.as_secs_f64() * 1000.0)
    }
}

/// Node's `stats.dev` and `stats.ino`.
pub(crate) fn dev_ino(stats: &Metadata) -> (u64, u64) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (stats.dev(), stats.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = stats;
        (0, 0)
    }
}

/// The parts of `path.win32` the Windows shell checks use: drive-letter paths, without UNC prefixes.
mod win32 {
    /// `path.win32.normalize(path)`.
    pub(super) fn normalize(path: &str) -> String {
        let path = path.replace('/', "\\");
        let (device, rest) = match path.as_bytes() {
            [drive, b':', ..] if drive.is_ascii_alphabetic() => (&path[..2], &path[2..]),
            _ => ("", path.as_str()),
        };
        let absolute = rest.starts_with('\\');
        let trailing_separator = rest.ends_with('\\');
        let mut segments: Vec<&str> = Vec::new();
        for segment in rest.split('\\') {
            match segment {
                "" | "." => {}
                ".." => {
                    if segments.last().is_some_and(|last| *last != "..") {
                        segments.pop();
                    } else if !absolute {
                        segments.push("..");
                    }
                }
                segment => segments.push(segment),
            }
        }
        let mut tail = segments.join("\\");
        if tail.is_empty() && !absolute {
            tail = ".".to_owned();
        }
        if !tail.is_empty() && trailing_separator {
            tail.push('\\');
        }
        format!("{device}{}{tail}", if absolute { "\\" } else { "" })
    }

    /// `path.win32.join(...parts)`.
    pub(super) fn join(parts: &[&str]) -> String {
        let joined = parts
            .iter()
            .filter(|part| !part.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join("\\");
        if joined.is_empty() {
            return ".".to_owned();
        }
        normalize(&joined)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, with_abort_signal};
    use pi_durable_rs_js::abort::AbortController;

    fn env(root: &std::path::Path) -> NodeExecutionEnv {
        NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: root.to_string_lossy().into_owned(),
            ..NodeExecutionEnvOptions::default()
        })
    }

    #[test]
    fn resolves_paths_like_node() {
        assert_eq!(resolve_path("/a/b", "c/../d"), "/a/b/d");
        assert_eq!(resolve_path("/a/b", "/x//y/"), "/x/y");
        assert_eq!(resolve_path("/a", "file:///tmp/a%20b"), "/tmp/a b");
        assert_eq!(resolve_path("/a", "file://host/x"), "/a/file:/host/x");
        assert_eq!(resolve_path("/a", "~"), homedir());
        assert_eq!(join(&["a", "", "b/"]), "a/b/");
        assert_eq!(join(&[]), ".");
        assert_eq!(basename("/a/b.txt"), "b.txt");
        assert_eq!(win32::normalize("/bin/bash"), "\\bin\\bash");
        assert!(!is_legacy_wsl_bash_path("/bin/bash"));
        assert!(is_windows_bash_path("C:\\Git\\bin\\bash.exe"));
        assert!(!is_windows_bash_path(
            "C:\\Program Files\\WindowsApps\\bash.exe"
        ));
    }

    #[test]
    fn first_line_matches_trim_and_split() {
        assert_eq!(
            first_line("  C:\\a\\bash.exe\r\nC:\\b\\bash.exe\r\n"),
            "C:\\a\\bash.exe"
        );
        assert_eq!(first_line("/usr/bin/bash\n"), "/usr/bin/bash");
        // `String.prototype.trim` strips U+FEFF and keeps U+0085, and `/\r?\n/` takes one `\r`.
        assert_eq!(first_line("\u{feff}/bin/sh\u{feff}"), "/bin/sh");
        assert_eq!(first_line("\u{85}/bin/sh\u{85}\n/x"), "\u{85}/bin/sh\u{85}");
        assert_eq!(first_line("/bin/sh\r\r\n/x"), "/bin/sh\r");
    }

    #[test]
    fn validates_timeouts() {
        assert_eq!(resolve_timeout_ms(None).unwrap(), None);
        assert_eq!(resolve_timeout_ms(Some(1.5)).unwrap(), Some(1500.0));
        assert_eq!(
            resolve_timeout_ms(Some(0.0)).unwrap_err().message,
            "Invalid timeout: must be a finite number of seconds"
        );
        assert_eq!(
            resolve_timeout_ms(Some(1e10)).unwrap_err().message,
            "Invalid timeout: maximum is 2147483.647 seconds"
        );
    }

    #[tokio::test]
    async fn has_no_file_search() {
        let root = tempfile::tempdir().unwrap();
        let Err(error) = env(root.path())
            .open_file_search(".", None, &BACKGROUND_CONTEXT)
            .await
        else {
            panic!("the Node environment has no file search");
        };
        assert_eq!(error.code, FileErrorCode::NotSupported);
    }

    #[tokio::test]
    async fn reads_writes_and_lists_files() {
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let context = &*BACKGROUND_CONTEXT;
        env.write_file("nested/b.txt", "one\ntwo".into(), context)
            .await
            .unwrap();
        env.append_file("nested/b.txt", "\nthree\n".into(), context)
            .await
            .unwrap();
        env.write_file("nested/a.txt", "a".into(), context)
            .await
            .unwrap();
        assert_eq!(
            env.read_text_file("nested/b.txt", context).await.unwrap(),
            "one\ntwo\nthree\n"
        );
        assert_eq!(
            env.read_text_lines("nested/b.txt", None, context)
                .await
                .unwrap(),
            ["one", "two", "three"]
        );
        let names: Vec<String> = env
            .list_dir("nested", context)
            .await
            .unwrap()
            .into_iter()
            .map(|info| info.name)
            .collect();
        assert_eq!(names, ["a.txt", "b.txt"]);
        let missing = env.file_info("missing", context).await.unwrap_err();
        assert_eq!(missing.code, FileErrorCode::NotFound);
        assert_eq!(
            missing.message,
            format!(
                "ENOENT: no such file or directory, lstat '{}'",
                missing.path.as_deref().unwrap()
            )
        );
        assert!(!env.exists("missing", context).await.unwrap());
        let reader = env
            .open_binary_reader("nested/b.txt", None, context)
            .await
            .unwrap();
        assert_eq!(reader.read(4.0, 3.0, context).await.unwrap(), b"two");
        reader.close(context).await;
        let removed = env.remove("nested", None, context).await.unwrap_err();
        assert_eq!(removed.code, FileErrorCode::Unknown);
        env.remove(
            "nested",
            Some(RemoveOptions {
                recursive: Some(true),
                force: None,
            }),
            context,
        )
        .await
        .unwrap();
        assert!(!env.exists("nested", context).await.unwrap());
    }

    #[tokio::test]
    async fn runs_commands_and_streams_output() {
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let output = Arc::new(Mutex::new(String::new()));
        let sink = output.clone();
        let options = ShellExecOptions {
            on_output: Some(Arc::new(
                move |text: &str, _: &Context, _: &ShellOutputInfo| {
                    sink.lock().push_str(text);
                    Ok(())
                },
            )),
            ..ShellExecOptions::default()
        };
        let result = env
            .exec(
                "printf hello; exit 3".into(),
                Some(options),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        assert_eq!(result.exit_code, 3);
        assert_eq!(*output.lock(), "hello");

        let failing = ShellExecOptions {
            on_output: Some(Arc::new(|_: &str, _: &Context, _: &ShellOutputInfo| {
                Err(Arc::new(std::io::Error::other("callback failed")) as ErrorCause)
            })),
            ..ShellExecOptions::default()
        };
        let error = env
            .exec("printf out".into(), Some(failing), &BACKGROUND_CONTEXT)
            .await
            .unwrap_err();
        assert_eq!(error.code, ExecutionErrorCode::CallbackError);
        assert_eq!(error.message, "callback failed");
    }

    #[tokio::test]
    async fn aborts_and_times_out_commands() {
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let controller = AbortController::new();
        let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
        let pending = env.exec("sleep 5".into(), None, &context);
        let abort = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            controller.abort(None);
        };
        let (result, ()) = tokio::join!(pending, abort);
        assert_eq!(result.unwrap_err().code, ExecutionErrorCode::Aborted);

        let options = ShellExecOptions {
            timeout: Some(0.1),
            ..ShellExecOptions::default()
        };
        let error = env
            .exec("sleep 5".into(), Some(options), &BACKGROUND_CONTEXT)
            .await
            .unwrap_err();
        assert_eq!(error.code, ExecutionErrorCode::Timeout);
        assert_eq!(error.message, "timeout:0.1");
    }

    #[tokio::test]
    async fn spills_large_output() {
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let options = ShellExecOptions {
            spill: Some(super::super::ShellSpillOptions {
                after_bytes: 10.0,
                after_lines: 100.0,
            }),
            ..ShellExecOptions::default()
        };
        let result = env
            .exec(
                "printf 'abcdefghijklmnopqrstuvwxyz'".into(),
                Some(options),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        let spill_path = result.spill_path.unwrap();
        assert_eq!(
            std::fs::read_to_string(&spill_path).unwrap(),
            "abcdefghijklmnopqrstuvwxyz"
        );
        assert!(basename(&spill_path).starts_with("pi-output-"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn settles_while_a_descendant_holds_stdio_and_maps_signals() {
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let result = env
            .exec(
                "sleep 60 & echo $! > descendant; printf done".into(),
                None,
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        // The descendant still runs, so exec settled without waiting for the stdio it holds. Checked by the process,
        // not the time, so a loaded machine has the descendant's whole minute.
        let descendant: libc::pid_t = std::fs::read_to_string(root.path().join("descendant"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SAFETY: signal 0 only checks that the process exists.
        let running = unsafe { libc::kill(descendant, 0) } == 0;
        // SAFETY: SIGKILL to the descendant this test started.
        unsafe { libc::kill(descendant, libc::SIGKILL) };
        assert!(running);

        let result = env
            .exec("kill -9 $$".into(), None, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(result.exit_code, 128 + libc::SIGKILL);

        let direct = env
            .exec(
                vec!["printf".to_owned(), "%s".to_owned(), "a b".to_owned()].into(),
                None,
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        assert_eq!(direct.exit_code, 0);
        let missing = env
            .exec(
                vec!["/definitely/missing/program".to_owned()].into(),
                None,
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap_err();
        assert_eq!(missing.code, ExecutionErrorCode::SpawnError);
        assert_eq!(missing.message, "spawn /definitely/missing/program ENOENT");
    }

    // Node's `ChildProcess.prototype.spawn` reports EACCES, EAGAIN, EMFILE, ENFILE and ENOENT as the child's `error`
    // event, with the program in the message, the syscall and the path. It throws any other error as
    // `ErrnoException(err, "spawn")`, without the program or a path: ENOEXEC, ELOOP, ENOTDIR for a working directory
    // that is a file, ENAMETOOLONG for a name longer than 255 bytes. The program errors are libuv's on macOS.
    #[cfg(target_vendor = "apple")]
    #[tokio::test]
    async fn a_spawn_error_node_throws_names_no_program_and_one_it_emits_does() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let path_of = |name: &str| root.path().join(name).to_string_lossy().into_owned();
        let (not_executable, no_interpreter, looped, file) = (
            path_of("not-executable"),
            path_of("no-interpreter"),
            path_of("looped"),
            path_of("file"),
        );
        std::fs::write(&not_executable, "#!/bin/sh\n").unwrap();
        std::fs::write(&no_interpreter, "echo ran\n").unwrap();
        std::fs::set_permissions(&no_interpreter, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::os::unix::fs::symlink(&looped, &looped).unwrap();
        std::fs::write(&file, "").unwrap();
        let in_file = ShellExecOptions {
            cwd: Some(file.clone()),
            ..ShellExecOptions::default()
        };
        let missing = "/definitely/missing/program".to_owned();
        let cases = [
            (missing.clone(), None, "ENOENT", Some(missing)),
            (not_executable.clone(), None, "EACCES", Some(not_executable)),
            (no_interpreter, None, "ENOEXEC", None),
            (looped, None, "ELOOP", None),
            ("/bin/sh".to_owned(), Some(in_file), "ENOTDIR", None),
            ("x".repeat(256), None, "ENAMETOOLONG", None),
        ];
        for (program, options, code, path) in cases {
            let error = env
                .exec(vec![program].into(), options, &BACKGROUND_CONTEXT)
                .await
                .unwrap_err();
            let syscall = match &path {
                Some(program) => format!("spawn {program}"),
                None => "spawn".to_owned(),
            };
            assert_eq!(error.code, ExecutionErrorCode::SpawnError, "{code}");
            assert_eq!(error.message, format!("{syscall} {code}"));
            let cause = error.cause.as_ref().unwrap();
            let cause = cause.downcast_ref::<ErrnoException>().unwrap();
            assert_eq!(cause.code.as_deref(), Some(code));
            assert_eq!(cause.message, error.message);
            assert_eq!(cause.syscall.as_deref(), Some(syscall.as_str()), "{code}");
            assert_eq!(cause.path, path, "{code}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn looks_a_program_up_on_the_child_s_path_and_keeps_its_name_as_argv0() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let (missing_dir, bin, not_executable) = (
            root.path().join("missing"),
            root.path().join("bin"),
            root.path().join("not-executable"),
        );
        std::fs::create_dir(&bin).unwrap();
        std::fs::create_dir(&not_executable).unwrap();
        std::fs::write(not_executable.join("tool"), "#!/bin/sh\necho wrong\n").unwrap();
        let tool = bin.join("tool");
        std::fs::write(&tool, "#!/bin/sh\nprintf '%s %s' \"$0\" \"$1\"\n").unwrap();
        std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path_of = |dirs: &[&std::path::Path]| {
            dirs.iter()
                .map(|dir| dir.to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join(":")
        };
        let output = Arc::new(Mutex::new(String::new()));
        let sink = Arc::clone(&output);
        let options = |path: String| ShellExecOptions {
            env: Some(IndexMap::from([("PATH".to_owned(), path)])),
            inherit_env: Some(false),
            on_output: Some({
                let sink = Arc::clone(&sink);
                Arc::new(move |text: &str, _: &Context, _: &ShellOutputInfo| {
                    sink.lock().push_str(text);
                    Ok(())
                })
            }),
            ..ShellExecOptions::default()
        };
        // The missing entry and the entry whose `tool` is not executable are skipped, as libuv skips them.
        let result = env
            .exec(
                vec!["tool".to_owned(), "arg".to_owned()].into(),
                Some(options(path_of(&[&missing_dir, &not_executable, &bin]))),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        // A script's interpreter gets the path the program was found at, as from libuv.
        assert_eq!(*output.lock(), format!("{} arg", tool.display()));

        // A binary gets the name it was called by as argv[0], as from libuv.
        output.lock().clear();
        let result = env
            .exec(
                vec![
                    "sh".to_owned(),
                    "-c".to_owned(),
                    "printf %s \"$0\"".to_owned(),
                ]
                .into(),
                Some(options("/bin".to_owned())),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        assert_eq!(output.lock().as_str(), "sh");

        let missing = env
            .exec(
                vec!["tool".to_owned()].into(),
                Some(options(path_of(&[&missing_dir]))),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap_err();
        assert_eq!(missing.message, "spawn tool ENOENT");
        let not_executable = env
            .exec(
                vec!["tool".to_owned()].into(),
                Some(options(path_of(&[&not_executable, &missing_dir]))),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap_err();
        assert_eq!(not_executable.message, "spawn tool EACCES");
    }

    #[tokio::test]
    async fn cleanup_terminates_active_commands() {
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let marker = root.path().join("started");
        let execution = env.exec("touch started; sleep 60".into(), None, &BACKGROUND_CONTEXT);
        let cleanup = async {
            while !marker.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            env.cleanup(&BACKGROUND_CONTEXT).await;
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(execution, cleanup)
        })
        .await
        .unwrap();
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn spills_every_line_past_the_line_threshold() {
        let root = tempfile::tempdir().unwrap();
        let env = env(root.path());
        let output = Arc::new(Mutex::new(String::new()));
        let sink = output.clone();
        let options = ShellExecOptions {
            on_output: Some(Arc::new(
                move |text: &str, _: &Context, _: &ShellOutputInfo| {
                    sink.lock().push_str(text);
                    Ok(())
                },
            )),
            spill: Some(super::super::ShellSpillOptions {
                after_bytes: 1024.0 * 1024.0,
                after_lines: 100.0,
            }),
            ..ShellExecOptions::default()
        };
        let result = env
            .exec(
                "i=1; while [ $i -le 15000 ]; do echo line-$i; i=$((i+1)); done".into(),
                Some(options),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        let expected: String = (1..=15000).map(|index| format!("line-{index}\n")).collect();
        assert_eq!(*output.lock(), expected);
        let spilled = env
            .read_text_lines(&result.spill_path.unwrap(), None, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(spilled.len(), 15000);
        assert_eq!(spilled.last().unwrap(), "line-15000");
    }
}
