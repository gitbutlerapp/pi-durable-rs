//! Tests of `NodeExecutionEnv`.
//!
//! - The tests use test hooks of the environment (`NodeTestHooks`, env/node.rs): `sync` replaces the fsync of
//!   `flushFile` and `flushDir`, `before_read` runs before a text line reader's read, and `create_temp_file` replaces
//!   `createTempFile`.
//! - A test that checks that a synced handle is closed records the descriptor the hook saw and checks that it is closed
//!   afterwards with `fcntl(F_GETFD)`. Another test could open a file that reuses the descriptor number, so these tests
//!   run in a process of their own (`in_own_process`).
//! - Tests that change process-wide state (the working directory, `PATH`, `SystemRoot`, an inherited environment
//!   variable, or `process.platform` through `stub_platform`) run in a process of their own: the test binary runs
//!   itself with only that test, as Rust tests of one binary share a process and run in parallel.

#![cfg_attr(
    not(unix),
    expect(
        unused_imports,
        reason = "the filesystem and shell tests, which use them, are Unix-only"
    )
)]

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs::env::node::{
    NodeExecutionEnv, NodeExecutionEnvOptions, NodeTestHooks, stub_platform,
};
use pi_durable_rs::env::{
    CreateDirOptions, CreateTempFileOptions, ExecutionEnv, ExecutionError, ExecutionErrorCode,
    FileContent, FileError, FileErrorCode, FileKind, FileSystem, ReadTextLinesOptions,
    RemoveOptions, Shell, ShellExecOptions, ShellExecResult, ShellOutputInfo, ShellSpillOptions,
    TextLine,
};
use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, Context, with_abort_signal};
use pi_durable_rs_js::abort::AbortController;

fn context() -> &'static Context {
    &BACKGROUND_CONTEXT
}

/// A fresh directory, removed when dropped.
fn create_temp_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("pi-durable-env-")
        .tempdir()
        .unwrap()
}

fn root_of(dir: &tempfile::TempDir) -> String {
    dir.path().to_str().unwrap().to_owned()
}

/// The `file://` URL of absolute path `path`, each name percent-encoded. A backslash is part of a POSIX name, so it is
/// encoded there too.
pub(crate) fn path_to_file_url(path: &str) -> String {
    let href = url::Url::from_file_path(path).unwrap().to_string();
    if cfg!(windows) {
        href
    } else {
        href.replace('\\', "%5C")
    }
}

/// `path.join` for the absolute paths these tests build.
fn join(parts: &[&str]) -> String {
    parts.join("/")
}

fn node_env(cwd: &str) -> NodeExecutionEnv {
    NodeExecutionEnv::new(NodeExecutionEnvOptions {
        cwd: cwd.to_owned(),
        ..NodeExecutionEnvOptions::default()
    })
}

fn aborted_context() -> Context {
    let controller = AbortController::new();
    controller.abort(None);
    with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT)
}

fn text(content: &str) -> FileContent<'_> {
    FileContent::Text(content)
}

fn file_code<T>(result: &Result<T, FileError>) -> Option<FileErrorCode> {
    result.as_ref().err().map(|error| error.code)
}

fn exec_code<T>(result: &Result<T, ExecutionError>) -> Option<ExecutionErrorCode> {
    result.as_ref().err().map(|error| error.code)
}

/// Removes the temporary directory that holds a spill or temporary file.
fn remove_parent(path: &str) {
    if let Some(parent) = std::path::Path::new(path).parent() {
        let _ = std::fs::remove_dir_all(parent);
    }
}

async fn wait_for<F, Fut>(condition: F, timeout_ms: u64)
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    while !condition().await {
        assert!(
            Instant::now() <= deadline,
            "Condition not met within {timeout_ms}ms"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn collect_shell_output(
    env: &NodeExecutionEnv,
    command: &str,
    options: Option<ShellExecOptions>,
    context: &Context,
) -> (Result<ShellExecResult, ExecutionError>, String) {
    let output = Arc::new(Mutex::new(String::new()));
    let sink = Arc::clone(&output);
    let result = env
        .exec(
            command.into(),
            Some(ShellExecOptions {
                on_output: Some(Arc::new(
                    move |text: &str, _: &Context, _: &ShellOutputInfo| {
                        sink.lock().push_str(text);
                        Ok(())
                    },
                )),
                ..options.unwrap_or_default()
            }),
            context,
        )
        .await;
    let output = output.lock().clone();
    (result, output)
}

fn to_bash_single_quoted_arg(value: &str) -> String {
    format!("'{}'", value.replace('\\', "/").replace('\'', "'\"'\"'"))
}

fn env_map(entries: &[(&str, &str)]) -> IndexMap<String, String> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

const OWN_PROCESS_VAR: &str = "PI_DURABLE_ENV_NODE_OWN_PROCESS";

/// The name libtest gives the test whose module path and function name these are.
macro_rules! test_name {
    ($name:ident) => {
        concat!(module_path!(), "::", stringify!($name))
            .split_once("::")
            .unwrap()
            .1
    };
}
pub(crate) use test_name;

/// Runs `body` in a child process that runs only the test `test`, for a test that changes process-wide state. In
/// that child, runs `body` itself. codemode_models.rs uses it too.
pub(crate) async fn in_own_process(test: &str, body: impl Future<Output = ()>) {
    if std::env::var(OWN_PROCESS_VAR).as_deref() == Ok(test) {
        body.await;
        return;
    }
    let output = pi_durable_rs_spawn::Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(OWN_PROCESS_VAR, test)
        .output()
        .await
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{test} failed in its own process:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Sets or removes an environment variable, and puts the old value back when dropped.
struct EnvVarGuard {
    name: &'static str,
    previous: Option<String>,
}

impl EnvVarGuard {
    fn set(name: &'static str, value: Option<&str>) -> Self {
        let previous = std::env::var(name).ok();
        set_env_var(name, value);
        Self { name, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        set_env_var(self.name, self.previous.as_deref());
    }
}

pub(crate) fn set_env_var(name: &str, value: Option<&str>) {
    // SAFETY: only tests that run in a process of their own change the environment, so no other thread reads it.
    unsafe {
        match value {
            Some(value) => std::env::set_var(name, value),
            None => std::env::remove_var(name),
        }
    }
}

/// Stubs the platform until dropped.
struct PlatformGuard;

impl PlatformGuard {
    fn stub(platform: &'static str) -> Self {
        stub_platform(Some(platform));
        Self
    }
}

impl Drop for PlatformGuard {
    fn drop(&mut self) {
        stub_platform(None);
    }
}

/// Whether a file descriptor is closed.
#[cfg(unix)]
fn is_closed(fd: i32) -> bool {
    // SAFETY: fcntl(F_GETFD) only reads the descriptor's flags; any value is valid input.
    unsafe { libc::fcntl(fd, libc::F_GETFD) == -1 }
}

#[cfg(unix)]
fn raw_fd(file: &std::fs::File) -> i32 {
    use std::os::unix::io::AsRawFd;
    file.as_raw_fd()
}

// Makes symlinks and checks descriptors the Unix way.
#[cfg(unix)]
mod nodeexecutionenv_filesystem {
    use super::*;

    #[tokio::test]
    async fn reads_writes_lists_and_removes_files_and_directories() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        assert_eq!(
            env.absolute_path("nested/child", context()).await.unwrap(),
            join(&[&root, "nested/child"])
        );
        assert_eq!(
            env.join_path(&[&root, "nested", "child"], context())
                .await
                .unwrap(),
            join(&[&root, "nested", "child"])
        );
        env.create_dir("nested/child", None, context())
            .await
            .unwrap();
        env.write_file("nested/child/file.txt", text("hel"), context())
            .await
            .unwrap();
        env.append_file("nested/child/file.txt", text("lo"), context())
            .await
            .unwrap();
        assert_eq!(
            env.read_text_file("nested/child/file.txt", context())
                .await
                .unwrap(),
            "hello"
        );
        assert_eq!(
            env.read_text_lines(
                "nested/child/file.txt",
                Some(ReadTextLinesOptions {
                    max_lines: Some(1.0)
                }),
                context()
            )
            .await
            .unwrap(),
            ["hello"]
        );
        assert_eq!(
            String::from_utf8(
                env.read_binary_file("nested/child/file.txt", context())
                    .await
                    .unwrap()
            )
            .unwrap(),
            "hello"
        );

        let entries = env.list_dir("nested/child", context()).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "file.txt");
        assert_eq!(entries[0].path, join(&[&root, "nested/child/file.txt"]));
        assert_eq!(entries[0].kind, FileKind::File);
        assert_eq!(entries[0].size, 5);
        assert!(entries[0].mtime_ms.is_finite());

        assert!(
            env.exists("nested/child/file.txt", context())
                .await
                .unwrap()
        );
        env.remove("nested/child/file.txt", None, context())
            .await
            .unwrap();
        assert!(
            !env.exists("nested/child/file.txt", context())
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn expands_home_relative_paths_and_file_urls() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        let home = std::env::var("HOME").unwrap();
        assert_eq!(
            env.absolute_path("~/pi-node-env-test", context())
                .await
                .unwrap(),
            join(&[&home, "pi-node-env-test"])
        );
        let file_path = join(&[&root, "file with spaces.txt"]);
        assert_eq!(
            env.absolute_path(&path_to_file_url(&file_path), context())
                .await
                .unwrap(),
            file_path
        );
    }

    #[tokio::test]
    async fn returns_fileinfo_for_files_directories_and_symlinks_without_following_symlinks() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        env.create_dir(
            "dir",
            Some(CreateDirOptions {
                recursive: Some(true),
            }),
            context(),
        )
        .await
        .unwrap();
        env.write_file("dir/file.txt", text("hello"), context())
            .await
            .unwrap();
        std::os::unix::fs::symlink(join(&[&root, "dir/file.txt"]), join(&[&root, "file-link"]))
            .unwrap();
        std::os::unix::fs::symlink(join(&[&root, "dir"]), join(&[&root, "dir-link"])).unwrap();

        let info = env.file_info("dir", context()).await.unwrap();
        assert_eq!(
            (info.name.as_str(), info.path, info.kind),
            ("dir", join(&[&root, "dir"]), FileKind::Directory)
        );
        let info = env.file_info("dir/file.txt", context()).await.unwrap();
        assert_eq!(
            (info.name.as_str(), info.path, info.kind, info.size),
            (
                "file.txt",
                join(&[&root, "dir/file.txt"]),
                FileKind::File,
                5
            )
        );
        let info = env.file_info("file-link", context()).await.unwrap();
        assert_eq!(
            (info.name.as_str(), info.path, info.kind),
            ("file-link", join(&[&root, "file-link"]), FileKind::Symlink)
        );
        let info = env.file_info("dir-link", context()).await.unwrap();
        assert_eq!(
            (info.name.as_str(), info.path, info.kind),
            ("dir-link", join(&[&root, "dir-link"]), FileKind::Symlink)
        );
        assert_eq!(
            env.canonical_path("file-link", context()).await.unwrap(),
            std::fs::canonicalize(join(&[&root, "dir/file.txt"]))
                .unwrap()
                .to_str()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn lists_symlinks_as_symlinks() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        env.write_file("target.txt", text("hello"), context())
            .await
            .unwrap();
        std::os::unix::fs::symlink(join(&[&root, "target.txt"]), join(&[&root, "link.txt"]))
            .unwrap();

        let entries = env.list_dir(".", context()).await.unwrap();
        let mut listed: Vec<(String, FileKind)> = entries
            .into_iter()
            .map(|entry| (entry.name, entry.kind))
            .collect();
        listed.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            listed,
            [
                ("link.txt".to_owned(), FileKind::Symlink),
                ("target.txt".to_owned(), FileKind::File),
            ]
        );
    }

    #[tokio::test]
    async fn stops_reading_text_lines_at_the_requested_limit() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        env.write_file("file.txt", text("one\ntwo\nthree"), context())
            .await
            .unwrap();
        assert_eq!(
            env.read_text_lines(
                "file.txt",
                Some(ReadTextLinesOptions {
                    max_lines: Some(1.0)
                }),
                context()
            )
            .await
            .unwrap(),
            ["one"]
        );
    }

    #[tokio::test]
    async fn returns_fileerror_for_missing_paths_and_keeps_exists_false_for_missing_paths() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        let info = env.file_info("missing.txt", context()).await;
        let error = info.unwrap_err();
        assert_eq!(error.name(), "FileError");
        assert_eq!(error.code, FileErrorCode::NotFound);
        assert_eq!(error.path, Some(join(&[&root, "missing.txt"])));
        assert!(!env.exists("missing.txt", context()).await.unwrap());
    }

    #[tokio::test]
    async fn returns_fileerror_for_listing_non_directories() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        env.write_file("file.txt", text("hello"), context())
            .await
            .unwrap();
        let result = env.list_dir("file.txt", context()).await;
        let error = result.unwrap_err();
        assert_eq!(error.name(), "FileError");
        assert_eq!(error.code, FileErrorCode::NotDirectory);
    }

    #[tokio::test]
    async fn appends_to_new_files_and_creates_parent_directories() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        env.append_file("new/nested/file.txt", text("a"), context())
            .await
            .unwrap();
        env.append_file("new/nested/file.txt", text("b"), context())
            .await
            .unwrap();
        assert_eq!(
            env.read_text_file("new/nested/file.txt", context())
                .await
                .unwrap(),
            "ab"
        );
    }

    #[tokio::test]
    async fn atomically_renames_a_file_and_replaces_the_destination() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        env.write_file("source.txt", text("new"), context())
            .await
            .unwrap();
        env.write_file("destination.txt", text("old"), context())
            .await
            .unwrap();

        env.rename_file("source.txt", "destination.txt", context())
            .await
            .unwrap();

        assert!(!env.exists("source.txt", context()).await.unwrap());
        assert_eq!(
            env.read_text_file("destination.txt", context())
                .await
                .unwrap(),
            "new"
        );
    }

    #[tokio::test]
    async fn reports_the_source_path_when_rename_fails_because_the_source_is_missing() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        env.write_file("destination.txt", text("unchanged"), context())
            .await
            .unwrap();

        let result = env
            .rename_file("missing-source.txt", "destination.txt", context())
            .await;

        let error = result.unwrap_err();
        assert_eq!(error.code, FileErrorCode::NotFound);
        assert_eq!(error.path, Some(join(&[&root, "missing-source.txt"])));
        assert_eq!(
            env.read_text_file("destination.txt", context())
                .await
                .unwrap(),
            "unchanged"
        );
    }

    #[tokio::test]
    async fn creates_temporary_directories_and_files() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let temp_dir = env
            .create_temp_dir(Some("node-env-test-"), context())
            .await
            .unwrap();
        let temp_dir_exists = std::fs::metadata(&temp_dir).is_ok();
        let _ = std::fs::remove_dir_all(&temp_dir);
        assert!(temp_dir_exists);
        let temp_file = env
            .create_temp_file(
                Some(CreateTempFileOptions {
                    prefix: Some("prefix-".to_owned()),
                    suffix: Some(".txt".to_owned()),
                }),
                context(),
            )
            .await
            .unwrap();
        let temp_file_exists = std::fs::metadata(&temp_file).is_ok();
        let content = env.read_text_file(&temp_file, context()).await;
        remove_parent(&temp_file);
        assert!(temp_file_exists);
        assert!(temp_file.ends_with(".txt"));
        assert_eq!(content.unwrap(), "");
    }

    #[tokio::test]
    async fn honors_createdir_recursive_false_and_remove_recursive_force_options() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let create_result = env
            .create_dir(
                "missing/child",
                Some(CreateDirOptions {
                    recursive: Some(false),
                }),
                context(),
            )
            .await;
        assert_eq!(file_code(&create_result), Some(FileErrorCode::NotFound));

        env.write_file("dir/child/file.txt", text("hello"), context())
            .await
            .unwrap();
        let remove_directory = env
            .remove(
                "dir",
                Some(RemoveOptions {
                    recursive: Some(false),
                    force: None,
                }),
                context(),
            )
            .await;
        assert!(remove_directory.is_err());
        env.remove(
            "dir",
            Some(RemoveOptions {
                recursive: Some(true),
                force: None,
            }),
            context(),
        )
        .await
        .unwrap();
        assert!(!env.exists("dir", context()).await.unwrap());

        let remove_missing = env
            .remove(
                "missing",
                Some(RemoveOptions {
                    recursive: None,
                    force: Some(false),
                }),
                context(),
            )
            .await;
        assert!(remove_missing.is_err());
        env.remove(
            "missing",
            Some(RemoveOptions {
                recursive: None,
                force: Some(true),
            }),
            context(),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn returns_aborted_results_without_side_effects_for_pre_aborted_file_operations() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        env.write_file("file.txt", text("hello"), context())
            .await
            .unwrap();
        let aborted = aborted_context();
        let context = &aborted;

        let (
            read_text_file,
            read_text_lines,
            read_binary_file,
            open_text_line_reader,
            write_file,
            append_file,
            truncate_file,
            flush_file,
            flush_dir,
            rename_file,
            file_info,
            list_dir,
            canonical_path,
            exists,
            create_dir,
            remove,
            create_temp_dir,
            create_temp_file,
        ) = tokio::join!(
            env.read_text_file("file.txt", context),
            env.read_text_lines("file.txt", None, context),
            env.read_binary_file("file.txt", context),
            env.open_text_line_reader("file.txt", context),
            env.write_file("other.txt", text("hello"), context),
            env.append_file("file.txt", text(" world"), context),
            env.truncate_file("file.txt", 1.0, context),
            env.flush_file("file.txt", context),
            env.flush_dir(".", context),
            env.rename_file("file.txt", "renamed.txt", context),
            env.file_info("file.txt", context),
            env.list_dir(".", context),
            env.canonical_path("file.txt", context),
            env.exists("file.txt", context),
            env.create_dir("dir", None, context),
            env.remove("file.txt", None, context),
            env.create_temp_dir(None, context),
            env.create_temp_file(None, context),
        );
        let codes = [
            file_code(&read_text_file),
            file_code(&read_text_lines),
            file_code(&read_binary_file),
            file_code(&open_text_line_reader),
            file_code(&write_file),
            file_code(&append_file),
            file_code(&truncate_file),
            file_code(&flush_file),
            file_code(&flush_dir),
            file_code(&rename_file),
            file_code(&file_info),
            file_code(&list_dir),
            file_code(&canonical_path),
            file_code(&exists),
            file_code(&create_dir),
            file_code(&remove),
            file_code(&create_temp_dir),
            file_code(&create_temp_file),
        ];
        for code in codes {
            assert_eq!(code, Some(FileErrorCode::Aborted));
        }
        assert_eq!(
            env.read_text_file("file.txt", super::context())
                .await
                .unwrap(),
            "hello"
        );
        let names: Vec<String> = env
            .list_dir(".", super::context())
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.name)
            .collect();
        assert_eq!(names, ["file.txt"]);
    }

    // https://github.com/earendil-works/pi/issues/13228
    #[tokio::test]
    async fn finishes_a_write_aborted_after_it_emptied_the_file() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let file = dir.path().join("file.txt");
        std::fs::write(&file, "old").unwrap();
        // Large enough that the abort comes while the write still runs.
        let content = vec![b'n'; 32 * 1024 * 1024];
        let controller = AbortController::new();
        let context = with_abort_signal(controller.signal(), context());

        let abort_once_emptied = async {
            while std::fs::metadata(&file).unwrap().len() == 3 {
                tokio::task::yield_now().await;
            }
            controller.abort(None);
        };
        let (written, ()) = tokio::time::timeout(crate::task_support::TEST_TIMEOUT, async {
            tokio::join!(
                env.write_file("file.txt", FileContent::Bytes(&content), &context),
                abort_once_emptied,
            )
        })
        .await
        .unwrap();

        written.unwrap();
        assert!(std::fs::read(&file).unwrap() == content);
    }

    #[tokio::test]
    async fn truncates_and_extends_files_to_exact_byte_sizes() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let bytes = [0x61u8, 0xc3, 0xa9, 0x0a, 0x62, 0x0a];
        env.write_file("file.bin", FileContent::Bytes(&bytes), context())
            .await
            .unwrap();

        // Truncation is byte-exact even when the boundary splits a UTF-8 sequence.
        env.truncate_file("file.bin", 2.0, context()).await.unwrap();
        assert_eq!(
            env.read_binary_file("file.bin", context()).await.unwrap(),
            [0x61, 0xc3]
        );

        env.truncate_file("file.bin", 4.0, context()).await.unwrap();
        assert_eq!(
            env.read_binary_file("file.bin", context()).await.unwrap(),
            [0x61, 0xc3, 0, 0]
        );

        env.truncate_file("file.bin", 0.0, context()).await.unwrap();
        assert_eq!(env.file_info("file.bin", context()).await.unwrap().size, 0);
    }

    #[tokio::test]
    async fn rejects_invalid_truncation_sizes_and_never_creates_missing_files() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        env.write_file("file.txt", text("hello"), context())
            .await
            .unwrap();
        for size in [
            -1.0,
            1.5,
            f64::NAN,
            f64::INFINITY,
            9_007_199_254_740_991.0 + 1.0,
        ] {
            let error = env
                .truncate_file("file.txt", size, context())
                .await
                .unwrap_err();
            assert_eq!(error.code, FileErrorCode::Invalid);
            assert_eq!(error.path, Some(join(&[&root, "file.txt"])));
        }
        assert_eq!(
            env.read_text_file("file.txt", context()).await.unwrap(),
            "hello"
        );

        let error = env
            .truncate_file("missing.txt", 0.0, context())
            .await
            .unwrap_err();
        assert_eq!(error.code, FileErrorCode::NotFound);
        assert_eq!(error.path, Some(join(&[&root, "missing.txt"])));
        assert!(!env.exists("missing.txt", context()).await.unwrap());
    }

    #[tokio::test]
    async fn flushes_existing_files_without_changing_content_and_reports_missing_paths() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        env.write_file("file.txt", text("durable"), context())
            .await
            .unwrap();
        env.flush_file("file.txt", context()).await.unwrap();
        assert_eq!(
            env.read_text_file("file.txt", context()).await.unwrap(),
            "durable"
        );

        let error = env.flush_file("missing.txt", context()).await.unwrap_err();
        assert_eq!(error.code, FileErrorCode::NotFound);
        assert_eq!(error.path, Some(join(&[&root, "missing.txt"])));
        assert!(!env.exists("missing.txt", context()).await.unwrap());

        env.create_dir("dir", None, context()).await.unwrap();
        assert_eq!(
            file_code(&env.flush_file("dir", context()).await),
            Some(FileErrorCode::IsDirectory)
        );
    }

    #[tokio::test]
    async fn flushes_a_directory_and_refuses_a_file_and_a_missing_path() {
        in_own_process(
            test_name!(flushes_a_directory_and_refuses_a_file_and_a_missing_path),
            async {
                let dir = create_temp_dir();
                let root = root_of(&dir);
                let synced: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(Vec::new()));
                let kinds: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
                let (synced_sink, kinds_sink) = (Arc::clone(&synced), Arc::clone(&kinds));
                let env = node_env(&root).with_test_hooks(NodeTestHooks {
                    sync: Some(Arc::new(move |file: &std::fs::File| {
                        synced_sink.lock().push(raw_fd(file));
                        kinds_sink.lock().push(if file.metadata()?.is_dir() {
                            "directory"
                        } else {
                            "file"
                        });
                        file.sync_all()
                    })),
                    ..NodeTestHooks::default()
                });
                env.create_dir("dir", None, context()).await.unwrap();
                env.write_file("dir/file.txt", text("durable"), context())
                    .await
                    .unwrap();
                env.flush_dir("dir", context()).await.unwrap();
                // Synced through the directory's own handle, closed afterwards.
                assert_eq!(*kinds.lock(), ["directory"]);
                assert!(is_closed(synced.lock()[0]));

                let error = env.flush_dir("dir/file.txt", context()).await.unwrap_err();
                assert_eq!(error.code, FileErrorCode::NotDirectory);
                assert_eq!(error.path, Some(join(&[&root, "dir", "file.txt"])));
                let error = env.flush_dir("missing", context()).await.unwrap_err();
                assert_eq!(error.code, FileErrorCode::NotFound);
                assert_eq!(error.path, Some(join(&[&root, "missing"])));
            },
        )
        .await;
    }

    #[cfg_attr(windows, ignore = "no FIFOs on Windows")]
    #[tokio::test]
    async fn refuses_a_fifo_in_flushdir_at_once_instead_of_blocking_on_it() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        let status = pi_durable_rs_spawn::Command::new("mkfifo")
            .arg(join(&[&root, "pipe"]))
            .status_blocking()
            .unwrap();
        assert!(status.success());
        // Opening the path before checking its kind would block on a FIFO.
        assert_eq!(
            file_code(&env.flush_dir("pipe", context()).await),
            Some(FileErrorCode::NotDirectory)
        );
    }

    #[tokio::test]
    async fn syncs_through_an_opened_handle_returns_sync_failures_and_always_closes_the_handle() {
        in_own_process(
            test_name!(
                syncs_through_an_opened_handle_returns_sync_failures_and_always_closes_the_handle
            ),
            async {
                let dir = create_temp_dir();
                let root = root_of(&dir);
                let synced: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(Vec::new()));
                let fail_once = Arc::new(AtomicBool::new(false));
                let (sink, fail) = (Arc::clone(&synced), Arc::clone(&fail_once));
                let env = node_env(&root).with_test_hooks(NodeTestHooks {
                    sync: Some(Arc::new(move |file: &std::fs::File| {
                        sink.lock().push(raw_fd(file));
                        if fail.swap(false, Ordering::SeqCst) {
                            return Err(std::io::Error::from_raw_os_error(libc::EIO));
                        }
                        file.sync_all()
                    })),
                    ..NodeTestHooks::default()
                });
                env.write_file("file.txt", text("durable"), context())
                    .await
                    .unwrap();

                env.flush_file("file.txt", context()).await.unwrap();
                assert_eq!(synced.lock().len(), 1);
                assert!(is_closed(synced.lock()[0]));

                fail_once.store(true, Ordering::SeqCst);
                let error = env.flush_file("file.txt", context()).await.unwrap_err();
                assert_eq!(error.code, FileErrorCode::Unknown);
                assert_eq!(error.path, Some(join(&[&root, "file.txt"])));
                assert_eq!(error.message, "EIO: i/o error, fsync");
                assert_eq!(synced.lock().len(), 2);
                assert!(is_closed(synced.lock()[1]));
            },
        )
        .await;
    }

    #[tokio::test]
    async fn cleanup_is_best_effort() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        env.cleanup(context()).await;
    }
}

mod nodeexecutionenv_text_line_reader {
    use super::*;

    fn line(text: &str, terminated: bool) -> Option<TextLine> {
        Some(TextLine {
            text: text.to_owned(),
            terminated,
        })
    }

    #[tokio::test]
    async fn reports_whether_each_line_was_newline_terminated_and_preserves_carriage_returns() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        env.write_file("lines.txt", text("one\r\n\ntwo\npartial"), context())
            .await
            .unwrap();
        let mut reader = env
            .open_text_line_reader("lines.txt", context())
            .await
            .unwrap();
        let mut lines = Vec::new();
        while let Some(line) = reader.read_line(context()).await.unwrap() {
            lines.push(line);
        }
        assert_eq!(
            lines.into_iter().map(Some).collect::<Vec<_>>(),
            [
                line("one\r", true),
                line("", true),
                line("two", true),
                line("partial", false),
            ]
        );
        assert_eq!(reader.read_line(context()).await.unwrap(), None);
        reader.close(context()).await;
    }

    #[tokio::test]
    async fn returns_no_lines_for_an_empty_file_and_one_terminated_empty_line_for_a_lone_newline() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        env.write_file("empty.txt", text(""), context())
            .await
            .unwrap();
        env.write_file("newline.txt", text("\n"), context())
            .await
            .unwrap();

        let mut empty = env
            .open_text_line_reader("empty.txt", context())
            .await
            .unwrap();
        assert_eq!(empty.read_line(context()).await.unwrap(), None);
        empty.close(context()).await;

        let mut newline = env
            .open_text_line_reader("newline.txt", context())
            .await
            .unwrap();
        assert_eq!(newline.read_line(context()).await.unwrap(), line("", true));
        assert_eq!(newline.read_line(context()).await.unwrap(), None);
        newline.close(context()).await;
    }

    #[tokio::test]
    async fn decodes_multi_byte_characters_split_across_read_chunks_and_lines_longer_than_one_chunk()
     {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        // The reader uses 64 KiB chunks; place a four-byte character across the first boundary.
        let first = format!("{}😀tail", "a".repeat(64 * 1024 - 2));
        let second = "é".repeat(100_000);
        env.write_file("large.txt", text(&format!("{first}\n{second}")), context())
            .await
            .unwrap();
        let mut reader = env
            .open_text_line_reader("large.txt", context())
            .await
            .unwrap();
        assert_eq!(
            reader.read_line(context()).await.unwrap(),
            line(&first, true)
        );
        assert_eq!(
            reader.read_line(context()).await.unwrap(),
            line(&second, false)
        );
        assert_eq!(reader.read_line(context()).await.unwrap(), None);
        reader.close(context()).await;
    }

    #[tokio::test]
    async fn rejects_a_read_cancelled_while_pending_without_consuming_its_bytes() {
        let dir = create_temp_dir();
        let env_dir = root_of(&dir);
        let (mark_started, started) = tokio::sync::oneshot::channel::<()>();
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        // The first read waits for the gate; later reads run at once.
        let once = Arc::new(Mutex::new(Some((mark_started, gate))));
        let env = node_env(&env_dir).with_test_hooks(NodeTestHooks {
            before_read: Some(Arc::new(move || {
                let pending = once.lock().take();
                async move {
                    if let Some((mark_started, gate)) = pending {
                        let _ = mark_started.send(());
                        let _ = gate.await;
                    }
                }
                .boxed()
            })),
            ..NodeTestHooks::default()
        });
        env.write_file("lines.txt", text("one\ntwo\n"), context())
            .await
            .unwrap();

        let mut reader = env
            .open_text_line_reader("lines.txt", context())
            .await
            .unwrap();
        let controller = AbortController::new();
        let aborted = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
        let (pending, ()) = tokio::join!(reader.read_line(&aborted), async {
            started.await.unwrap();
            controller.abort(None);
            release.send(()).unwrap();
        });
        assert_eq!(file_code(&pending), Some(FileErrorCode::Aborted));
        assert_eq!(
            reader.read_line(context()).await.unwrap(),
            line("one", true)
        );
        assert_eq!(
            reader.read_line(context()).await.unwrap(),
            line("two", true)
        );
        assert_eq!(reader.read_line(context()).await.unwrap(), None);
        reader.close(context()).await;
    }

    #[tokio::test]
    async fn rejects_reads_after_close_and_closes_idempotently() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        env.write_file("lines.txt", text("one\n"), context())
            .await
            .unwrap();
        let mut reader = env
            .open_text_line_reader("lines.txt", context())
            .await
            .unwrap();
        reader.close(context()).await;
        reader.close(context()).await;
        let error = reader.read_line(context()).await.unwrap_err();
        assert_eq!(error.code, FileErrorCode::Invalid);
        assert_eq!(error.path, Some(join(&[&root, "lines.txt"])));
    }

    #[tokio::test]
    async fn reports_missing_files_when_opening_a_reader() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        let error = env
            .open_text_line_reader("missing.txt", context())
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, FileErrorCode::NotFound);
        assert_eq!(error.path, Some(join(&[&root, "missing.txt"])));
    }
}

// Starts `sh`, sets Unix modes and signals processes.
#[cfg(unix)]
mod nodeexecutionenv_shell {
    use super::*;

    fn spill(after_bytes: f64, after_lines: f64) -> Option<ShellSpillOptions> {
        Some(ShellSpillOptions {
            after_bytes,
            after_lines,
        })
    }

    #[tokio::test]
    async fn executes_commands_in_cwd_with_env_overrides() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let env = node_env(&root);
        let (result, output) = collect_shell_output(
            &env,
            "printf '%s' \"$NODE_ENV_TEST\" > cwd-marker.txt; printf '%s:%s' \"$PWD\" \"$NODE_ENV_TEST\"",
            Some(ShellExecOptions {
                env: Some(env_map(&[("NODE_ENV_TEST", "ok")])),
                ..ShellExecOptions::default()
            }),
            context(),
        )
        .await;
        assert_eq!(result.unwrap().exit_code, 0);
        assert_eq!(
            std::fs::read_to_string(join(&[&root, "cwd-marker.txt"])).unwrap(),
            "ok"
        );
        // Git Bash on Windows reports $PWD as an MSYS path (/tmp/...), not the Windows path.
        if !cfg!(windows) {
            let real_root = std::fs::canonicalize(&root).unwrap();
            assert_eq!(output, format!("{}:ok", real_root.to_str().unwrap()));
        }
    }

    async fn applies_string_shell_environment_overrides_when(
        overrides: Option<IndexMap<String, String>>,
        expected_session_file: &str,
    ) {
        let dir = create_temp_dir();
        let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: root_of(&dir),
            shell_env: Some(env_map(&[
                ("PI_SESSION_FILE", "/stale/parent.jsonl"),
                ("PI_CODING_AGENT", "true"),
                ("PI_NODE_ENV_PRESERVED_TEST", "preserved"),
            ])),
            ..NodeExecutionEnvOptions::default()
        });
        let (result, output) = collect_shell_output(
            &env,
            "printf '%s:%s|%s|%s' \"${PI_SESSION_FILE+x}\" \"${PI_SESSION_FILE-}\" \"$PI_CODING_AGENT\" \"$PI_NODE_ENV_PRESERVED_TEST\"",
            Some(ShellExecOptions {
                env: overrides,
                ..ShellExecOptions::default()
            }),
            context(),
        )
        .await;
        result.unwrap();
        assert_eq!(output, format!("{expected_session_file}|true|preserved"));
    }

    #[tokio::test]
    async fn applies_string_shell_environment_overrides_when_a_missing_override_preserves_the_base_value()
     {
        applies_string_shell_environment_overrides_when(None, "x:/stale/parent.jsonl").await;
    }

    #[tokio::test]
    async fn applies_string_shell_environment_overrides_when_an_empty_override_shadows_the_base_value()
     {
        applies_string_shell_environment_overrides_when(
            Some(env_map(&[("PI_SESSION_FILE", "")])),
            "x:",
        )
        .await;
    }

    #[tokio::test]
    async fn applies_string_shell_environment_overrides_when_a_string_override_replaces_the_base_value()
     {
        applies_string_shell_environment_overrides_when(
            Some(env_map(&[("PI_SESSION_FILE", "/sessions/current.jsonl")])),
            "x:/sessions/current.jsonl",
        )
        .await;
    }

    #[tokio::test]
    async fn can_replace_rather_than_inherit_the_default_shell_environment() {
        in_own_process(
            test_name!(can_replace_rather_than_inherit_the_default_shell_environment),
            async {
                let dir = create_temp_dir();
                let inherited_key = "PI_NODE_ENV_INHERITED_TEST";
                let configured_key = "PI_NODE_ENV_CONFIGURED_TEST";
                let explicit_key = "PI_NODE_ENV_EXPLICIT_TEST";
                let _inherited = EnvVarGuard::set(inherited_key, Some("host"));
                let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
                    cwd: root_of(&dir),
                    shell_env: Some(env_map(&[(configured_key, "configured")])),
                    ..NodeExecutionEnvOptions::default()
                });
                let (result, output) = collect_shell_output(
                    &env,
                    &format!(
                        "printf '%s:%s:%s' \"${{{inherited_key}-}}\" \"${{{configured_key}-}}\" \"${{{explicit_key}-}}\""
                    ),
                    Some(ShellExecOptions {
                        inherit_env: Some(false),
                        env: Some(env_map(&[(explicit_key, "explicit")])),
                        ..ShellExecOptions::default()
                    }),
                    context(),
                )
                .await;
                result.unwrap();
                assert_eq!(output, "::explicit");
            },
        )
        .await;
    }

    // Legacy WSL detection must also handle a custom Windows directory.
    async fn selects_command_transport_for(
        test: &str,
        shell_path: &'static str,
        system_root: Option<&'static str>,
        expected_arg: &'static str,
    ) {
        in_own_process(test, async move {
            if cfg!(windows) {
                return;
            }
            let dir = create_temp_dir();
            let root = root_of(&dir);
            let env = node_env(&root);
            env.write_file(
                shell_path,
                text("#!/bin/sh\nprintf 'args:%s\\n' \"$*\" >&2\nexec /bin/bash \"$@\"\n"),
                context(),
            )
            .await
            .unwrap();
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(
                    join(&[&root, shell_path]),
                    std::fs::Permissions::from_mode(0o755),
                )
                .unwrap();
            }

            let original_cwd = std::env::current_dir().unwrap();
            let original_path = std::env::var("PATH").unwrap_or_default();
            std::env::set_current_dir(&root).unwrap();
            let _path = EnvVarGuard::set("PATH", Some(&format!("{root}:{original_path}")));
            let _system_root = EnvVarGuard::set("SystemRoot", system_root);
            let platform = PlatformGuard::stub("win32");

            let wsl_env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
                cwd: root.clone(),
                shell_path: Some(shell_path.to_owned()),
                ..NodeExecutionEnvOptions::default()
            });
            let name_expansion = concat!("$", "{name}");
            let (result, output) = collect_shell_output(
                &wsl_env,
                &format!("name='World'; echo \"Hello, {name_expansion}!\""),
                None,
                context(),
            )
            .await;
            drop(platform);
            std::env::set_current_dir(original_cwd).unwrap();
            let result = result.unwrap();
            assert!(output.contains("Hello, World!"), "{output}");
            assert!(output.contains(&format!("args:{expected_arg}")), "{output}");
            assert_eq!(result.exit_code, 0);
        })
        .await;
    }

    #[tokio::test]
    async fn selects_command_transport_for_c_windows_system32_bash_exe_systemroot_undefined() {
        selects_command_transport_for(
            test_name!(
                selects_command_transport_for_c_windows_system32_bash_exe_systemroot_undefined
            ),
            "C:\\Windows\\System32\\bash.exe",
            None,
            "-s",
        )
        .await;
    }

    #[tokio::test]
    async fn selects_command_transport_for_d_winnt_system32_bash_exe_systemroot_d_winnt() {
        selects_command_transport_for(
            test_name!(selects_command_transport_for_d_winnt_system32_bash_exe_systemroot_d_winnt),
            "D:\\WinNT\\System32\\bash.exe",
            Some("D:\\WinNT"),
            "-s",
        )
        .await;
    }

    #[tokio::test]
    async fn selects_command_transport_for_d_winnt_sysnative_bash_exe_systemroot_d_winnt() {
        selects_command_transport_for(
            test_name!(selects_command_transport_for_d_winnt_sysnative_bash_exe_systemroot_d_winnt),
            "D:\\WinNT\\Sysnative\\bash.exe",
            Some("D:\\WinNT"),
            "-s",
        )
        .await;
    }

    #[tokio::test]
    async fn selects_command_transport_for_d_winnt_system32_bash_exe_systemroot_empty() {
        selects_command_transport_for(
            test_name!(selects_command_transport_for_d_winnt_system32_bash_exe_systemroot_empty),
            "D:\\WinNT\\System32\\bash.exe",
            Some(""),
            "-c",
        )
        .await;
    }

    #[tokio::test]
    async fn selects_command_transport_for_e_windows_system32_bash_exe_systemroot_d_winnt() {
        selects_command_transport_for(
            test_name!(
                selects_command_transport_for_e_windows_system32_bash_exe_systemroot_d_winnt
            ),
            "E:\\Windows\\System32\\bash.exe",
            Some("D:\\WinNT"),
            "-c",
        )
        .await;
    }

    // Git Bash cuts quoted arguments after about 8 KB and splits unquoted ones at newlines.
    #[cfg_attr(windows, ignore = "runs on Windows only where Git Bash is installed")]
    #[tokio::test]
    async fn passes_windows_bash_commands_in_an_environment_variable() {
        in_own_process(
            test_name!(passes_windows_bash_commands_in_an_environment_variable),
            async {
                let dir = create_temp_dir();
                let root = root_of(&dir);
                let shell_path = join(&[&root, "bash.exe"]);
                node_env(&root)
                    .write_file(
                        &shell_path,
                        text("#!/bin/sh\nprintf 'args:%s\\n' \"$1\" >&2\nexec /bin/bash \"$@\"\n"),
                        context(),
                    )
                    .await
                    .unwrap();
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&shell_path, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                }
                let _platform = PlatformGuard::stub("win32");
                let bash_env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
                    cwd: root.clone(),
                    shell_path: Some(shell_path),
                    ..NodeExecutionEnvOptions::default()
                });
                let command = format!(
                    "printf 'START\\n'; # {}\ntrue\nprintf '%s\\n' \"${{PI_BASH_COMMAND-unset}}\" DONE",
                    "a ".repeat(10_000)
                );
                let (result, output) = collect_shell_output(
                    &bash_env,
                    &command,
                    Some(ShellExecOptions {
                        inherit_env: Some(false),
                        ..ShellExecOptions::default()
                    }),
                    context(),
                )
                .await;
                let result = result.unwrap();
                // Drops the first line that starts with `args:`.
                let mut lines: Vec<&str> = output.split_inclusive('\n').collect();
                if let Some(index) = lines.iter().position(|line| line.starts_with("args:")) {
                    lines.remove(index);
                }
                assert_eq!(lines.concat(), "START\nunset\nDONE\n");
                assert_eq!(result.exit_code, 0);
            },
        )
        .await;
    }

    #[tokio::test]
    async fn cleanup_terminates_active_shell_processes() {
        // The case's hang guard (120 s).
        tokio::time::timeout(Duration::from_millis(120_000), async {
            let dir = create_temp_dir();
            let env = node_env(&root_of(&dir));
            let execution = env.exec("touch started; sleep 60".into(), None, context());
            let cleanup = async {
                wait_for(
                    || async { env.exists("started", context()).await.unwrap() },
                    10_000,
                )
                .await;
                env.cleanup(context()).await;
                Instant::now()
            };
            let (result, cleaned) = tokio::join!(execution, cleanup);
            assert!(
                cleaned.elapsed() < Duration::from_millis(3000),
                "Timed out after 3000ms"
            );
            assert!(result.is_ok());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn streams_combined_stdout_and_stderr() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let (result, output) =
            collect_shell_output(&env, "printf out; printf err >&2", None, context()).await;
        assert_eq!(
            result.unwrap(),
            ShellExecResult {
                exit_code: 0,
                spill_path: None
            }
        );
        assert!(output.contains("out"));
        assert!(output.contains("err"));
    }

    #[tokio::test]
    async fn decodes_utf_8_split_across_raw_process_chunks() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        // The first two bytes of U+1F600, then the last two 50 ms later.
        let script = "printf '\\360\\237'; sleep 0.05; printf '\\230\\200'";
        let (_result, output) = collect_shell_output(&env, script, None, context()).await;
        assert_eq!(output, "😀");
    }

    #[tokio::test]
    async fn reports_a_missing_working_directory_before_spawning() {
        let dir = create_temp_dir();
        let env = node_env(&join(&[&root_of(&dir), "missing"]));
        let result = env.exec("printf ok".into(), None, context()).await;

        let error = result.unwrap_err();
        assert_eq!(error.code, ExecutionErrorCode::SpawnError);
        assert!(error.message.contains("Working directory does not exist"));
    }

    #[tokio::test]
    async fn returns_non_zero_command_exit_codes_as_successful_execution_results() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let result = env.exec("exit 7".into(), None, context()).await.unwrap();
        assert_eq!(
            result,
            ShellExecResult {
                exit_code: 7,
                spill_path: None
            }
        );
    }

    // Regression test for https://github.com/earendil-works/pi/issues/8992
    #[cfg_attr(windows, ignore = "no signals on Windows")]
    #[tokio::test]
    async fn maps_signal_killed_processes_to_a_non_zero_exit_code() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let result = env
            .exec("kill -9 $$".into(), None, context())
            .await
            .unwrap();
        assert_eq!(result.exit_code, 128 + 9);
    }

    #[tokio::test]
    async fn returns_timeout_errors_for_commands_exceeding_the_timeout() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let result = env
            .exec(
                "sleep 5".into(),
                Some(ShellExecOptions {
                    timeout: Some(0.01),
                    ..ShellExecOptions::default()
                }),
                context(),
            )
            .await;
        assert_eq!(exec_code(&result), Some(ExecutionErrorCode::Timeout));
        assert_eq!(result.unwrap_err().exited, None);
    }

    // Unix only: on Windows the timeout cannot kill what the shell left running once the shell is gone, so the call
    // would wait until its output pauses.
    #[cfg(unix)]
    #[tokio::test]
    async fn gives_the_exit_code_and_run_time_of_a_process_that_exited_before_a_timeout_its_background_output_reached()
     {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let command = "(while :; do echo tick; done) & sleep 0.2; exit 3";
        let options = ShellExecOptions {
            timeout: Some(1.0),
            ..ShellExecOptions::default()
        };
        let error = tokio::time::timeout(
            crate::task_support::TEST_TIMEOUT,
            env.exec(command.into(), Some(options), context()),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.code, ExecutionErrorCode::Timeout);
        let exited = error.exited.unwrap();
        assert_eq!(exited.exit_code, 3);
        assert!(
            (100.0..1000.0).contains(&exited.after_ms),
            "exited after {} ms",
            exited.after_ms
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gives_no_exit_code_when_a_stall_hid_the_exit_until_after_the_deadline() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let stalled = AtomicBool::new(false);
        let options = ShellExecOptions {
            timeout: Some(0.4),
            on_output: Some(Arc::new(
                move |_: &str, _: &Context, _: &ShellOutputInfo| {
                    if !stalled.swap(true, Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(600));
                    }
                    Ok(())
                },
            )),
            ..ShellExecOptions::default()
        };
        let command = "(while :; do echo tick; done) & sleep 0.1; exit 3";
        let error = tokio::time::timeout(
            crate::task_support::TEST_TIMEOUT,
            env.exec(command.into(), Some(options), context()),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.code, ExecutionErrorCode::Timeout);
        assert_eq!(error.exited, None);
    }

    #[tokio::test]
    async fn rejects_invalid_timeouts_before_spawning() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        for timeout in [0.0, -1.0, f64::NAN, f64::INFINITY, 2_147_484.0] {
            let error = env
                .exec(
                    "touch spawned".into(),
                    Some(ShellExecOptions {
                        timeout: Some(timeout),
                        ..ShellExecOptions::default()
                    }),
                    context(),
                )
                .await
                .unwrap_err();
            assert_eq!(error.code, ExecutionErrorCode::Timeout);
            assert!(
                error.message.contains("Invalid timeout"),
                "{}",
                error.message
            );
        }
        assert!(!env.exists("spawned", context()).await.unwrap());
    }

    #[tokio::test]
    async fn returns_callback_errors_from_exec_stream_handlers() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let result = env
            .exec(
                "printf out".into(),
                Some(ShellExecOptions {
                    on_output: Some(Arc::new(|_: &str, _: &Context, _: &ShellOutputInfo| {
                        Err(Arc::new(std::io::Error::other("callback failed"))
                            as pi_durable_rs::env::ErrorCause)
                    })),
                    ..ShellExecOptions::default()
                }),
                context(),
            )
            .await;
        let error = result.unwrap_err();
        assert_eq!(error.code, ExecutionErrorCode::CallbackError);
        assert_eq!(error.message, "callback failed");
    }

    #[tokio::test]
    async fn returns_shell_unavailable_and_spawn_errors() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let missing_shell_env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: root.clone(),
            shell_path: Some(join(&[&root, "missing-shell"])),
            ..NodeExecutionEnvOptions::default()
        });
        let missing_shell = missing_shell_env
            .exec("printf ok".into(), None, context())
            .await;
        assert_eq!(
            exec_code(&missing_shell),
            Some(ExecutionErrorCode::ShellUnavailable)
        );

        let shell_path = join(&[&root, "not-executable-shell"]);
        let env = node_env(&root);
        env.write_file(&shell_path, text("not executable"), context())
            .await
            .unwrap();
        let spawn_error_env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: root.clone(),
            shell_path: Some(shell_path),
            ..NodeExecutionEnvOptions::default()
        });
        let spawn_error = spawn_error_env
            .exec("printf ok".into(), None, context())
            .await;
        assert_eq!(
            exec_code(&spawn_error),
            Some(ExecutionErrorCode::SpawnError)
        );
    }

    #[tokio::test]
    async fn returns_an_aborted_result_for_pre_aborted_and_aborted_commands() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        assert_eq!(
            exec_code(
                &env.exec("touch spawned".into(), None, &aborted_context())
                    .await
            ),
            Some(ExecutionErrorCode::Aborted)
        );
        assert!(!env.exists("spawned", context()).await.unwrap());

        let controller = AbortController::new();
        let aborting = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
        let promise = env.exec("sleep 5".into(), None, &aborting);
        // `controller.abort()` runs before the promise's first await continues.
        let (result, ()) = tokio::join!(promise, async {
            controller.abort(None);
        });
        assert_eq!(exec_code(&result), Some(ExecutionErrorCode::Aborted));
    }

    #[cfg_attr(windows, ignore = "stubs Windows on POSIX systems only")]
    #[tokio::test]
    async fn ignores_asynchronous_taskkill_spawn_errors_during_abort() {
        in_own_process(
            test_name!(ignores_asynchronous_taskkill_spawn_errors_during_abort),
            async {
                let dir = create_temp_dir();
                let root = root_of(&dir);
                let pid_file = join(&[&root, "shell.pid"]);
                let controller = AbortController::new();
                let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
                    cwd: root.clone(),
                    shell_path: Some("/bin/bash".to_owned()),
                    ..NodeExecutionEnvOptions::default()
                });
                let _system_root =
                    EnvVarGuard::set("SystemRoot", Some("/definitely/missing/windows"));
                let _platform = PlatformGuard::stub("win32");

                let aborting = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
                let command = format!(
                    "echo $$ > {}; exec sleep 60",
                    to_bash_single_quoted_arg(&pid_file)
                );
                let execution = env.exec(command.as_str().into(), None, &aborting);
                let pid: Arc<Mutex<Option<i32>>> = Arc::new(Mutex::new(None));
                let killed = Arc::clone(&pid);
                let drive = async {
                    for _attempt in 0..100 {
                        if std::path::Path::new(&pid_file).exists() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    assert!(std::path::Path::new(&pid_file).exists());

                    controller.abort(None);
                    tokio::task::yield_now().await;
                    let shell_pid: i32 = std::fs::read_to_string(&pid_file)
                        .unwrap()
                        .trim()
                        .parse()
                        .unwrap();
                    *killed.lock() = Some(shell_pid);
                    // SAFETY: kill(2) only sends a signal to the shell this test started.
                    unsafe { libc::kill(shell_pid, libc::SIGKILL) };
                };
                let (result, ()) = tokio::join!(execution, drive);
                if let Some(pid) = *pid.lock() {
                    // SAFETY: as above; the process may be gone already.
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                }
                assert_eq!(exec_code(&result), Some(ExecutionErrorCode::Aborted));
            },
        )
        .await;
    }

    #[tokio::test]
    async fn does_not_create_a_spill_before_output_crosses_its_thresholds() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let result = env
            .exec(
                "printf short".into(),
                Some(ShellExecOptions {
                    spill: spill(100.0, 10.0),
                    ..ShellExecOptions::default()
                }),
                context(),
            )
            .await
            .unwrap();
        assert_eq!(result.spill_path, None);
    }

    #[tokio::test]
    async fn preserves_exact_raw_bytes_in_the_spill_while_streaming_decoded_text() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let expected = [0x66u8, 0x80, 0x00, 0x6f];
        let result = env
            .exec(
                "printf 'f\\200\\000o'".into(),
                Some(ShellExecOptions {
                    spill: spill(1.0, 10.0),
                    ..ShellExecOptions::default()
                }),
                context(),
            )
            .await
            .unwrap();
        let spill_path = result.spill_path.expect("a spill path");
        let spilled = env.read_binary_file(&spill_path, context()).await;
        remove_parent(&spill_path);
        assert_eq!(spilled.unwrap(), expected);
    }

    #[tokio::test]
    async fn reports_the_spill_of_a_command_that_times_out() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let result = env
            .exec(
                "printf 12345678901234567890; sleep 5".into(),
                Some(ShellExecOptions {
                    timeout: Some(0.3),
                    spill: spill(10.0, 10.0),
                    ..ShellExecOptions::default()
                }),
                context(),
            )
            .await;
        let error = result.unwrap_err();
        assert_eq!(error.code, ExecutionErrorCode::Timeout);
        let spill_path = error.spill_path.expect("a spill path");
        let spilled = env.read_text_file(&spill_path, context()).await;
        remove_parent(&spill_path);
        assert_eq!(spilled.unwrap(), "12345678901234567890");
    }

    #[tokio::test]
    async fn fails_rather_than_silently_losing_a_requested_spill() {
        let dir = create_temp_dir();
        let root = root_of(&dir);
        let missing = join(&[&root, "missing", "spill.log"]);
        // `createTempFile` names a file in a missing directory for spills.
        let env = node_env(&root).with_test_hooks(NodeTestHooks {
            create_temp_file: Some(Arc::new(move |options| {
                (options.and_then(|options| options.prefix.as_deref()) == Some("pi-output-"))
                    .then(|| Ok(missing.clone()))
            })),
            ..NodeTestHooks::default()
        });
        let result = env
            .exec(
                "printf 12345678901234567890".into(),
                Some(ShellExecOptions {
                    spill: spill(10.0, 10.0),
                    ..ShellExecOptions::default()
                }),
                context(),
            )
            .await;
        let error = result.unwrap_err();
        assert_eq!(error.code, ExecutionErrorCode::Unknown);
        assert!(
            error
                .message
                .contains("Failed to preserve complete shell output"),
            "{}",
            error.message
        );
    }

    #[tokio::test]
    async fn preserves_complete_large_output_in_the_spill() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let size = 500_000;
        let result = env
            .exec(
                format!("head -c {size} /dev/zero | tr '\\000' x").into(),
                Some(ShellExecOptions {
                    spill: spill(10.0, 10.0),
                    ..ShellExecOptions::default()
                }),
                context(),
            )
            .await
            .unwrap();
        let spill_path = result.spill_path.expect("a spill path");
        let spilled = env.read_text_file(&spill_path, context()).await;
        remove_parent(&spill_path);
        assert_eq!(spilled.unwrap().len(), size);
    }

    #[tokio::test]
    async fn streams_every_line_and_spills_them_all_once_output_crosses_its_line_threshold() {
        let dir = create_temp_dir();
        let env = node_env(&root_of(&dir));
        let (result, output) = collect_shell_output(
            &env,
            "i=1; while [ $i -le 15000 ]; do echo line-$i; i=$((i+1)); done",
            Some(ShellExecOptions {
                spill: spill(1024.0 * 1024.0, 100.0),
                ..ShellExecOptions::default()
            }),
            context(),
        )
        .await;
        let result = result.unwrap();
        let expected: String = (0..15000)
            .map(|index| format!("line-{}\n", index + 1))
            .collect();
        assert_eq!(output, expected);
        let spill_path = result.spill_path.expect("a spill path");
        let spilled = env.read_text_lines(&spill_path, None, context()).await;
        remove_parent(&spill_path);
        let spilled = spilled.unwrap();
        assert_eq!(spilled.len(), 15000);
        assert_eq!(spilled.last().map(String::as_str), Some("line-15000"));
    }
}
