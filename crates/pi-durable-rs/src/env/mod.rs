pub mod line_scan;
pub mod node;
pub mod node_watch;

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use indexmap::IndexMap;
use pi_durable_rs_chord::context::Context;
use serde::{Deserialize, Serialize};

/// What caused a `FileError` or `ExecutionError`.
pub type ErrorCause = Arc<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileKind {
    File,
    Directory,
    Symlink,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileErrorCode {
    Aborted,
    NotFound,
    PermissionDenied,
    NotDirectory,
    IsDirectory,
    Invalid,
    NotSupported,
    Unknown,
}

impl FileErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Aborted => "aborted",
            Self::NotFound => "not_found",
            Self::PermissionDenied => "permission_denied",
            Self::NotDirectory => "not_directory",
            Self::IsDirectory => "is_directory",
            Self::Invalid => "invalid",
            Self::NotSupported => "not_supported",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for FileErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone)]
pub struct FileError {
    pub code: FileErrorCode,
    pub message: String,
    pub path: Option<String>,
    pub cause: Option<ErrorCause>,
}

impl FileError {
    pub fn new(
        code: FileErrorCode,
        message: impl Into<String>,
        path: Option<String>,
        cause: Option<ErrorCause>,
    ) -> Self {
        Self {
            code,
            message: message.into(),
            path,
            cause,
        }
    }

    /// The error's `name`.
    pub fn name(&self) -> &'static str {
        "FileError"
    }
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn std::error::Error + 'static))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionErrorCode {
    Aborted,
    Timeout,
    ShellUnavailable,
    SpawnError,
    CallbackError,
    Unknown,
}

impl ExecutionErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Aborted => "aborted",
            Self::Timeout => "timeout",
            Self::ShellUnavailable => "shell_unavailable",
            Self::SpawnError => "spawn_error",
            Self::CallbackError => "callback_error",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for ExecutionErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How the process of a command ended while its call still waited for output.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExitedProcess {
    pub exit_code: i32,
    /// Counts from the process's start.
    pub after_ms: f64,
}

#[derive(Debug, Clone)]
pub struct ExecutionError {
    pub code: ExecutionErrorCode,
    pub message: String,
    /// Spill file of a command that timed out or was aborted after its output crossed the spill thresholds.
    pub spill_path: Option<String>,
    /// On a timeout, set when the command's own process had exited before the deadline: the call was only still
    /// waiting for output from processes it left running, which kept writing to its stdout or stderr.
    pub exited: Option<ExitedProcess>,
    pub cause: Option<ErrorCause>,
}

impl ExecutionError {
    pub fn new(
        code: ExecutionErrorCode,
        message: impl Into<String>,
        cause: Option<ErrorCause>,
    ) -> Self {
        Self {
            code,
            message: message.into(),
            spill_path: None,
            exited: None,
            cause,
        }
    }

    /// The error's `name`.
    pub fn name(&self) -> &'static str {
        "ExecutionError"
    }
}

impl fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn std::error::Error + 'static))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileInfo {
    pub name: String,
    pub path: String,
    pub kind: FileKind,
    pub size: u64,
    pub mtime_ms: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextLine {
    pub text: String,
    pub terminated: bool,
}

#[async_trait]
pub trait TextLineReader: Send + Sync {
    async fn read_line(&mut self, context: &Context) -> Result<Option<TextLine>, FileError>;
    async fn close(&mut self, context: &Context);
}

/// The options of `BinaryReader.scanLines`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScanLinesOptions {
    pub start_line: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_line: Option<f64>,
}

/// Positional reads from one opened regular file; all calls see the same file even if its path is renamed.
#[async_trait]
pub trait BinaryReader: Send + Sync {
    /// Metadata of the opened file, not of whatever its path names now.
    async fn info(&self, context: &Context) -> Result<FileInfo, FileError>;
    /// Up to `length` bytes at `offset`; fewer only at end of file.
    async fn read(&self, offset: f64, length: f64, context: &Context)
    -> Result<Vec<u8>, FileError>;
    /// One pass over the file that locates lines `[startLine, endLine)` (`endLine` absent: to the end), 0-based, where
    /// line `k` starts after the `k`-th newline byte. Decoded sizes are those of the text that decoding the whole file as
    /// UTF-8 gives for that range, so a byte-order mark at the start of the file is not counted.
    async fn scan_lines(
        &self,
        options: ScanLinesOptions,
        context: &Context,
    ) -> Result<LineScan, FileError>;
    async fn close(&self, context: &Context);
}

/// Entries below a watched directory that are neither watched nor reported.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchExclude {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub names: Option<Vec<String>>,
}

/// A file or directory to watch. It may be missing; creating it is a change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchTarget {
    pub path: String,
    /// Watch everything below a directory, not only its entries. Symbolic links below it are not followed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recursive: Option<bool>,
    /// Entries below `path` that are neither watched nor reported: names starting with `.`, or these names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclude: Option<WatchExclude>,
}

/// What changed, tagged by `kind`:
/// - `paths`: something at or below each path may have changed (a directory path covers its whole subtree). Calls may
///   be spurious; a change is never missed while the watcher is healthy.
/// - `overflow`: coverage was uncertain for a while (lost events, reconnect); rescan everything that is watched.
/// - `failed`: the watcher stopped with `error`, for example because the watched tree grew past the environment's
///   limit; no calls follow.
#[derive(Debug, Clone)]
pub enum FileChange {
    Paths { paths: Vec<String> },
    Overflow,
    Failed { error: FileError },
}

/// How reliably a `FileWatcher` reports changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WatchMode {
    Native,
    Polling,
}

#[async_trait]
pub trait FileWatcher: Send + Sync {
    /// `native`: changes are reported within about two seconds. `polling`: the environment compares snapshots, because
    /// the file system does not report changes reliably (network and FUSE file systems); a change undone between two
    /// snapshots can be missed.
    fn mode(&self) -> WatchMode;
    /// Stop watching; no `onChange` call starts after this resolves. Idempotent.
    async fn stop(&self, context: &Context);
}

/// Where lines of a file are, as `BinaryReader.scanLines` found them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LineScan {
    /// Newline bytes in the whole file; it has `newlines + 1` lines.
    pub newlines: u64,
    /// Byte range of the selected lines: from the start of the first to the end of the last, without the newline that
    /// ends it. A selection past the last line is empty at the end of the file.
    pub start: u64,
    pub end: u64,
    /// Where the first selected line ends: its newline, or the end of the file.
    pub first_line_end: u64,
    /// Where the last selected line starts.
    pub last_line_start: u64,
    /// UTF-8 byte length of the decoded selection and of its first line.
    pub selected_bytes: u64,
    pub first_line_bytes: u64,
}

/// A page of `DirReader.next`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DirPage {
    pub entries: Vec<FileInfo>,
    pub done: bool,
}

/// Pages of one directory's entries.
#[async_trait]
pub trait DirReader: Send + Sync {
    /// Up to `maxEntries` entries in the order the file system returns them, continuing where the previous call
    /// stopped. `done` marks the end; it may come with the last entries or with an empty page. An entry that
    /// disappears before its metadata is read is skipped, as are entries of unsupported kinds. After a failed or
    /// aborted call, close the reader.
    async fn next(&mut self, max_entries: f64, context: &Context) -> Result<DirPage, FileError>;
    async fn close(&mut self, context: &Context);
}

/// What `FileSystem.listFiles` lists.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListFilesOptions {
    /// Include names starting with `.` (on Windows also files with the hidden attribute); default true. Entries named
    /// `.git` are never listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden: Option<bool>,
    /// Inside a git work tree, skip what git ignores: the `.gitignore` files of the directory, its subdirectories and
    /// its parents, `.git/info/exclude`, and the global excludes file; default true. Unlike `git ls-files`, a tracked
    /// file that matches an ignore rule is skipped too. Outside work trees, `.gitignore` files have no effect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gitignore: Option<bool>,
    /// Names of entries to skip with everything below them, such as `node_modules`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclude: Option<Vec<String>>,
    /// Most entries to list; default 50 000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_entries: Option<f64>,
    /// Most bytes of the listing: each entry's UTF-8 path plus two; default 4 MiB, at most 15.9 MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<f64>,
    /// Time after which the listing stops; default 10 000 ms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<f64>,
}

/// One entry of a `FileListing`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileListEntry {
    /// Relative to the listed directory, with `/` separators on every system.
    pub path: String,
    /// A symbolic link is listed as such and not followed.
    pub kind: FileKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileListing {
    /// Depth first, parents before their entries, siblings in byte order of their names.
    pub entries: Vec<FileListEntry>,
    /// A bound in `ListFilesOptions` ended the listing early.
    pub truncated: bool,
}

/// What `FileSystem.openFileSearch` searches.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchOptions {
    /// As `ListFilesOptions.gitignore`; default true. Hidden entries are always searched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gitignore: Option<bool>,
    /// Names of entries to skip with everything below them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclude: Option<Vec<String>>,
    /// Names of directories that are listed but read only once a query names them (`node_modules/`), such as
    /// dependencies and caches; `*.ext` matches a suffix (`*.app`). Directories the system hides by a flag (macOS's
    /// `~/Library`) are deferred too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer: Option<Vec<String>>,
    /// Most entries the search holds; default 500 000. The walk reads shallow and visible directories first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_entries: Option<f64>,
}

/// The options of `FileSearch.query`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchQueryOptions {
    /// Most matches; default 20.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
}

/// One match of a `FileSearch` query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchMatch {
    /// Relative to the searched directory, with `/` separators on every system.
    pub path: String,
    /// A symbolic link is not followed and counts as a file.
    pub dir: bool,
    /// UTF-16 offsets into `path` of the characters the query matched, ascending, for highlighting; absent for none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marks: Option<Vec<u64>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchResult {
    /// Best first.
    pub matches: Vec<FileSearchMatch>,
    /// Entries the search holds so far.
    pub scanned: u64,
    /// The walk is over: later queries see no more entries.
    pub complete: bool,
    /// `maxEntries` ended the walk.
    pub truncated: bool,
}

/// A fuzzy search below a directory (see `FileSystem.openFileSearch`): its walk runs in the background until it
/// completes or the search is closed; each query ranks what it found so far.
#[async_trait]
pub trait FileSearch: Send + Sync {
    /// The best `limit` (default 20) entries for `text`: fzf-like matching of the path, files whose name matches first,
    /// then the best directory named exactly `text` above them. A `text` naming a directory before its last `/`
    /// (`src/ma`) is matched below that directory, whose part of the tree the walk then reads first; an empty rest lists
    /// the directory's own entries, directories first. Space-separated words and fzf's `'`, `^`, `$` and `!` apply.
    async fn query(
        &self,
        text: &str,
        options: Option<FileSearchQueryOptions>,
        context: &Context,
    ) -> Result<FileSearchResult, FileError>;
    async fn close(&self, context: &Context);
}

/// The options of `FileSystem.readTextLines`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadTextLinesOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lines: Option<f64>,
}

/// The options of `FileSystem.openBinaryReader`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenBinaryReaderOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_follow: Option<bool>,
}

/// The options of `FileSystem.createDir`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateDirOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recursive: Option<bool>,
}

/// The options of `FileSystem.remove`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoveOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recursive: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
}

/// The options of `FileSystem.createTempFile`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTempFileOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suffix: Option<String>,
}

/// What `writeFile` and `appendFile` write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileContent<'a> {
    Text(&'a str),
    Bytes(&'a [u8]),
}

impl FileContent<'_> {
    /// The bytes written: a string as UTF-8.
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Bytes(bytes) => bytes,
        }
    }
}

impl<'a> From<&'a str> for FileContent<'a> {
    fn from(text: &'a str) -> Self {
        Self::Text(text)
    }
}

impl<'a> From<&'a String> for FileContent<'a> {
    fn from(text: &'a String) -> Self {
        Self::Text(text)
    }
}

impl<'a> From<&'a [u8]> for FileContent<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        Self::Bytes(bytes)
    }
}

impl<'a> From<&'a Vec<u8>> for FileContent<'a> {
    fn from(bytes: &'a Vec<u8>) -> Self {
        Self::Bytes(bytes)
    }
}

/// The `onChange` callback of `FileSystem.watch`. An `Err` is its throw, which does not stop watching.
pub type OnFileChange = Arc<dyn Fn(FileChange) -> Result<(), ErrorCause> + Send + Sync>;

/// Portable filesystem capability. Operations return failures rather than throwing.
#[async_trait]
pub trait FileSystem: Send + Sync {
    /// The file namespace: equal ids see the same files at the same paths, whatever their `cwd`. Every local Node
    /// environment shares one id; each container or remote host has its own.
    fn id(&self) -> &str;
    fn cwd(&self) -> &str;
    async fn absolute_path(&self, path: &str, context: &Context) -> Result<String, FileError>;
    async fn join_path(&self, parts: &[&str], context: &Context) -> Result<String, FileError>;
    async fn read_text_file(&self, path: &str, context: &Context) -> Result<String, FileError>;
    async fn open_text_line_reader(
        &self,
        path: &str,
        context: &Context,
    ) -> Result<Box<dyn TextLineReader>, FileError>;
    async fn read_text_lines(
        &self,
        path: &str,
        options: Option<ReadTextLinesOptions>,
        context: &Context,
    ) -> Result<Vec<String>, FileError>;
    async fn read_binary_file(&self, path: &str, context: &Context) -> Result<Vec<u8>, FileError>;
    /// Open a regular file for bounded positional reads. A directory fails with `is_directory`, other non-regular files
    /// with `invalid`. With `noFollow`, a symbolic link as the final path component fails with `invalid` instead of
    /// being followed; earlier components are still resolved.
    async fn open_binary_reader(
        &self,
        path: &str,
        options: Option<OpenBinaryReaderOptions>,
        context: &Context,
    ) -> Result<Box<dyn BinaryReader>, FileError>;
    async fn write_file(
        &self,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError>;
    async fn append_file(
        &self,
        path: &str,
        content: FileContent<'_>,
        context: &Context,
    ) -> Result<(), FileError>;
    /// Truncate or extend a file to exactly `size` bytes.
    async fn truncate_file(
        &self,
        path: &str,
        size: f64,
        context: &Context,
    ) -> Result<(), FileError>;
    /// Flush file contents and metadata needed to retrieve them from an open file handle.
    async fn flush_file(&self, path: &str, context: &Context) -> Result<(), FileError>;
    /// Flush a directory's list of names to disk: files created, renamed or removed in it, and directories created in
    /// it, survive a power loss or an OS crash once this returns. This directory only, not its parents: a directory's
    /// own name lives in its parent, so a caller that created directories flushes each new one's parent too.
    /// `createDir` flushes nothing. A path that is no directory fails with `not_directory`.
    ///
    /// POSIX: the directory is opened read-only (with `O_DIRECTORY`) and fsynced. Windows: it is opened with write
    /// access (Windows flushes a handle only so) and flushed with `FlushFileBuffers`; CI showed this succeeds on NTFS,
    /// but no test there can show that a rename then survives a power loss.
    async fn flush_dir(&self, path: &str, context: &Context) -> Result<(), FileError>;
    async fn rename_file(
        &self,
        source_path: &str,
        destination_path: &str,
        context: &Context,
    ) -> Result<(), FileError>;
    async fn file_info(&self, path: &str, context: &Context) -> Result<FileInfo, FileError>;
    async fn list_dir(&self, path: &str, context: &Context) -> Result<Vec<FileInfo>, FileError>;
    /// Optional: the files, directories and symbolic links below a directory, at any depth, for indexes such as file
    /// completion. Symbolic links are not followed; other kinds of files are not listed; entries that cannot be read
    /// are skipped. See `ListFilesOptions` for hidden and ignored files and for the bounds. Fails with `not_supported`
    /// when the environment cannot list right now (an older remote daemon), so callers fall back to their own walk.
    async fn list_files(
        &self,
        path: &str,
        _options: Option<ListFilesOptions>,
        _context: &Context,
    ) -> Result<FileListing, FileError> {
        Err(FileError::new(
            FileErrorCode::NotSupported,
            "listFiles is not supported",
            Some(path.to_owned()),
            None,
        ))
    }
    /// Optional: a fuzzy search for files and directories below a directory, for completion. Fails with `not_supported`
    /// when the environment cannot search right now (an older remote daemon).
    async fn open_file_search(
        &self,
        path: &str,
        _options: Option<FileSearchOptions>,
        _context: &Context,
    ) -> Result<Box<dyn FileSearch>, FileError> {
        Err(FileError::new(
            FileErrorCode::NotSupported,
            "openFileSearch is not supported",
            Some(path.to_owned()),
            None,
        ))
    }
    async fn open_dir_reader(
        &self,
        path: &str,
        context: &Context,
    ) -> Result<Box<dyn DirReader>, FileError>;
    /// Report changes to files and directories, for hosts that load resources from the environment. When the returned
    /// watcher exists, coverage is established: a host that watches before it loads cannot miss a change made during
    /// the load. See `FileChange` for what is reported and `FileWatcher.mode` for how reliably.
    async fn watch(
        &self,
        targets: &[WatchTarget],
        on_change: OnFileChange,
        context: &Context,
    ) -> Result<Box<dyn FileWatcher>, FileError>;
    async fn canonical_path(&self, path: &str, context: &Context) -> Result<String, FileError>;
    async fn exists(&self, path: &str, context: &Context) -> Result<bool, FileError>;
    async fn create_dir(
        &self,
        path: &str,
        options: Option<CreateDirOptions>,
        context: &Context,
    ) -> Result<(), FileError>;
    async fn remove(
        &self,
        path: &str,
        options: Option<RemoveOptions>,
        context: &Context,
    ) -> Result<(), FileError>;
    async fn create_temp_dir(
        &self,
        prefix: Option<&str>,
        context: &Context,
    ) -> Result<String, FileError>;
    async fn create_temp_file(
        &self,
        options: Option<CreateTempFileOptions>,
        context: &Context,
    ) -> Result<String, FileError>;
}

/// Spill the complete output to a temporary file once it exceeds either threshold.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellSpillOptions {
    pub after_bytes: f64,
    /// Complete or partial lines.
    pub after_lines: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellExecResult {
    pub exit_code: i32,
    /// Temporary file holding the complete raw output, when the spill thresholds were exceeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spill_path: Option<String>,
}

/// The `onOutput` callback of `ShellExecOptions`. An `Err` is its throw: `exec` stops the command and fails with a
/// `callback_error` carrying the error's message.
pub type OnShellOutput =
    Arc<dyn Fn(&str, &Context, &ShellOutputInfo) -> Result<(), ErrorCause> + Send + Sync>;

#[derive(Clone, Default)]
pub struct ShellExecOptions {
    pub cwd: Option<String>,
    pub env: Option<IndexMap<String, String>>,
    pub inherit_env: Option<bool>,
    pub timeout: Option<f64>,
    /// Every decoded chunk of stdout and stderr as it arrives, in arrival order, with the stream it came from: raw,
    /// unbounded, and unthrottled. Each stream is decoded separately, so a character split across chunks survives.
    pub on_output: Option<OnShellOutput>,
    pub spill: Option<ShellSpillOptions>,
    /// The caller keeps only this tail of the output, so the environment may omit output outside it and report the
    /// omission as `info.skipped`. Without it, every chunk is delivered.
    pub window: Option<ShellOutputWindow>,
}

impl fmt::Debug for ShellExecOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShellExecOptions")
            .field("cwd", &self.cwd)
            .field("env", &self.env)
            .field("inherit_env", &self.inherit_env)
            .field("timeout", &self.timeout)
            .field("on_output", &self.on_output.as_ref().map(|_| "Fn"))
            .field("spill", &self.spill)
            .field("window", &self.window)
            .finish()
    }
}

/// The tail of the combined output a caller keeps, and how often it samples it. An environment that transfers output
/// over a slow link uses it to omit what the caller would drop anyway and to send no faster than the caller commits.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellOutputWindow {
    /// UTF-8 bytes of decoded text kept at the end of the output.
    pub max_bytes: f64,
    /// Lines kept at the end of the output.
    pub max_lines: f64,
    /// Minimum pause between the caller's samples of the output.
    pub min_interval_ms: f64,
    /// Each sample also pauses the caller in proportion to its size at this rate.
    pub bytes_per_second: f64,
}

/// Output an environment omitted, measured on the decoded text `onOutput` would have received: every U+FFFD counts as
/// three bytes, and no sanitizing is applied.
///
/// The shape of `OutputSkip` from `@earendil-works/chord/output`, which `OutputBuffer.push()` accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellOutputSkip {
    /// UTF-8 byte length of the omitted text.
    pub bytes: u64,
    /// Newlines (U+000A) in the omitted text.
    pub newlines: u64,
    /// Whether the omitted text ends with a newline.
    pub ends_with_newline: bool,
}

/// The stream a chunk of `onOutput` came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ShellOutputStream {
    Stdout,
    Stderr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellOutputInfo {
    pub stream: ShellOutputStream,
    /// Output omitted immediately before this chunk, only with `window`. The chunk then holds all output after the
    /// omission up to its end, and that is more than the window by at least one byte or one line: more than
    /// `window.maxBytes` bytes or more than `window.maxLines` newlines. So the omitted text can never be in the kept
    /// tail. The omission and such a chunk may span both streams in arrival order; `stream` then names the chunk's
    /// last stream. Callers that need the streams apart do not pass `window`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped: Option<ShellOutputSkip>,
}

/// What `Shell.exec` runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecCommand {
    /// Runs through the environment's shell.
    Shell(String),
    /// Runs `command[0]` directly with the rest as its arguments, without a shell.
    Direct(Vec<String>),
}

impl From<&str> for ExecCommand {
    fn from(command: &str) -> Self {
        Self::Shell(command.to_owned())
    }
}

impl From<String> for ExecCommand {
    fn from(command: String) -> Self {
        Self::Shell(command)
    }
}

impl From<Vec<String>> for ExecCommand {
    fn from(command: Vec<String>) -> Self {
        Self::Direct(command)
    }
}

impl From<&[&str]> for ExecCommand {
    fn from(command: &[&str]) -> Self {
        Self::Direct(command.iter().map(|part| (*part).to_owned()).collect())
    }
}

#[async_trait]
pub trait Shell: Send + Sync {
    /// Run a command. A string runs through the environment's shell. An array runs `command[0]` directly with the rest
    /// as its arguments, without a shell, so they reach the program unparsed. Aborting the context or a timeout kills
    /// only this command's processes.
    async fn exec(
        &self,
        command: ExecCommand,
        options: Option<ShellExecOptions>,
        context: &Context,
    ) -> Result<ShellExecResult, ExecutionError>;
}

#[async_trait]
pub trait ExecutionEnv: FileSystem + Shell {
    /// `FileSystem.cleanup` and `Shell.cleanup` in one: kill every command this environment still runs; for its
    /// owner's shutdown, never for one request.
    async fn cleanup(&self, context: &Context);
}

pub use line_scan::{LineScanner, starts_with_bom};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_serialize_as_typescript_strings() {
        for code in [
            FileErrorCode::NotFound,
            FileErrorCode::PermissionDenied,
            FileErrorCode::NotSupported,
        ] {
            assert_eq!(
                serde_json::to_value(code).unwrap(),
                serde_json::Value::from(code.as_str())
            );
        }
        assert_eq!(
            serde_json::to_value(ExecutionErrorCode::ShellUnavailable).unwrap(),
            serde_json::Value::from("shell_unavailable")
        );
        let error = FileError::new(
            FileErrorCode::Invalid,
            "Invalid line range",
            Some("a.txt".to_owned()),
            None,
        );
        assert_eq!(error.to_string(), "Invalid line range");
        assert_eq!(error.name(), "FileError");
    }

    #[test]
    fn a_file_search_match_has_marks_only_when_the_query_matched_characters() {
        let unmarked = FileSearchMatch {
            path: "src".to_owned(),
            dir: true,
            marks: None,
        };
        assert_eq!(
            serde_json::to_value(&unmarked).unwrap(),
            serde_json::json!({ "path": "src", "dir": true })
        );
        let marked = FileSearchMatch {
            path: "src/main.rs".to_owned(),
            dir: false,
            marks: Some(Vec::from([4, 5])),
        };
        let json = serde_json::json!({ "path": "src/main.rs", "dir": false, "marks": [4, 5] });
        assert_eq!(serde_json::to_value(&marked).unwrap(), json);
        assert_eq!(
            serde_json::from_value::<FileSearchMatch>(json).unwrap(),
            marked
        );
    }
}
