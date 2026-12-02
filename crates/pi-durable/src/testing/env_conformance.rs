//! Port of packages/durable/src/testing/env-conformance.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - A case's test is a closure that takes the environment and a [`Suite`], which holds what upstream's closures
//!   capture from `createEnvConformance`: the assertions, the shell and `execCollect`.
//! - `getOrThrow` is [`get_or_throw`], which turns an environment's error into the `AbortReason` a case fails with.
//! - Assertions compare JSON (`testing/types.rs`): records are compared through `serde_json::to_value`.
//! - `watching` hands its callback a [`Watching`] handle; `expectChange` takes the change as a future, which runs
//!   only when `expect_change` awaits it, after it noted the changes so far, as upstream calls its callback.
//! - `listFiles` is a provided method of every environment in Rust; `listed` calls it without upstream's check that
//!   the environment implements it.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chord::context::{BACKGROUND_CONTEXT, Context, with_abort_signal};
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_js::abort::AbortController;
use pi_js::{AbortReason, TextDecoder, TextDecoderOptions};
use serde::Serialize;
use serde_json::json;
use tokio::time::Instant;

use crate::env::{
    DirPage, ExecCommand, ExecutionEnv, ExecutionError, FileChange, FileContent, FileError,
    FileInfo, FileKind, ListFilesOptions, OpenBinaryReaderOptions, ScanLinesOptions,
    ShellExecOptions, ShellExecResult, ShellOutputInfo, ShellOutputStream, ShellOutputWindow,
    WatchExclude, WatchMode, WatchTarget,
};
use crate::testing::types::{EnvConformanceAssertions, EnvConformanceCase, EnvConformanceOptions};

fn context() -> &'static Context {
    &BACKGROUND_CONTEXT
}

/// What a case throws besides an environment's errors: upstream's `new Error(message)`.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ConformanceError(pub String);

/// `getOrThrow`: the value, or the error as the case's failure.
pub fn get_or_throw<T, E: std::error::Error + Send + Sync + 'static>(
    result: Result<T, E>,
) -> Result<T, AbortReason> {
    result.map_err(AbortReason::error)
}

/// What a case's test gets besides the environment: what upstream's closures capture.
pub struct Suite {
    pub assert: Arc<EnvConformanceAssertions>,
    pub shell: Vec<String>,
}

/// The output `execCollect` gathered per stream, with the result.
pub struct Collected {
    pub result: Result<ShellExecResult, ExecutionError>,
    pub stdout: String,
    pub stderr: String,
}

impl Suite {
    fn strict_equal(&self, actual: impl Serialize, expected: impl Serialize) {
        self.assert
            .strict_equal(&to_json(actual), &to_json(expected));
    }

    fn deep_equal(&self, actual: impl Serialize, expected: impl Serialize) {
        self.assert.deep_equal(&to_json(actual), &to_json(expected));
    }

    fn partial_deep_equal(&self, actual: impl Serialize, expected: JsonValue) {
        self.assert.partial_deep_equal(&to_json(actual), &expected);
    }

    /// `[...shell, ...args]`.
    fn argv(&self, args: &[&str]) -> Vec<String> {
        let mut argv = self.shell.clone();
        argv.extend(args.iter().map(|arg| (*arg).to_owned()));
        argv
    }

    async fn exec_collect(
        &self,
        env: &dyn ExecutionEnv,
        command: ExecCommand,
        cwd: Option<&str>,
    ) -> Collected {
        let output = Arc::new(Mutex::new((String::new(), String::new())));
        let sink = Arc::clone(&output);
        let result = env
            .exec(
                command,
                Some(ShellExecOptions {
                    cwd: cwd.map(str::to_owned),
                    on_output: Some(Arc::new(
                        move |text: &str, _context: &Context, info: &ShellOutputInfo| {
                            let mut output = sink.lock();
                            match info.stream {
                                ShellOutputStream::Stdout => output.0.push_str(text),
                                ShellOutputStream::Stderr => output.1.push_str(text),
                            }
                            Ok(())
                        },
                    )),
                    ..ShellExecOptions::default()
                }),
                context(),
            )
            .await;
        let (stdout, stderr) = output.lock().clone();
        Collected {
            result,
            stdout,
            stderr,
        }
    }
}

fn to_json(value: impl Serialize) -> JsonValue {
    serde_json::to_value(value).expect("conformance values serialize as JSON")
}

type EnvTest = Arc<
    dyn Fn(Arc<dyn ExecutionEnv>, Arc<Suite>) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + Sync,
>;

fn aborted_context() -> Context {
    let controller = AbortController::new();
    controller.abort(None);
    with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT)
}

/// The code of a failed result, as upstream's `errorCode` reads `result.error.code`.
pub trait ErrorCode {
    fn code_str(&self) -> &'static str;
}

impl ErrorCode for FileError {
    fn code_str(&self) -> &'static str {
        self.code.as_str()
    }
}

impl ErrorCode for ExecutionError {
    fn code_str(&self) -> &'static str {
        self.code.as_str()
    }
}

fn error_code<T, E: ErrorCode>(result: &Result<T, E>) -> Option<&'static str> {
    match result {
        Ok(_) => None,
        Err(error) => Some(error.code_str()),
    }
}

async fn read_all(
    env: &dyn ExecutionEnv,
    path: &str,
    max_entries: f64,
) -> Result<(Vec<Vec<FileInfo>>, bool), AbortReason> {
    let mut reader = get_or_throw(env.open_dir_reader(path, context()).await)?;
    let mut pages: Vec<Vec<FileInfo>> = Vec::new();
    let result = async {
        for _page in 0..1000 {
            let next: DirPage = get_or_throw(reader.next(max_entries, context()).await)?;
            pages.push(next.entries);
            if next.done {
                return Ok(true);
            }
        }
        Ok(false)
    }
    .await;
    reader.close(context()).await;
    result.map(|done| (pages, done))
}

/// A listing as `<kind letter> <path>` lines (`f`, `d`, `l`), with its truncation.
async fn listed(
    env: &dyn ExecutionEnv,
    path: &str,
    options: Option<ListFilesOptions>,
) -> Result<JsonValue, AbortReason> {
    let listing = get_or_throw(env.list_files(path, options, context()).await)?;
    let letter = |kind: FileKind| match kind {
        FileKind::File => "f",
        FileKind::Directory => "d",
        FileKind::Symlink => "l",
    };
    let entries: Vec<String> = listing
        .entries
        .iter()
        .map(|entry| format!("{} {}", letter(entry.kind), entry.path))
        .collect();
    Ok(json!({ "entries": entries, "truncated": listing.truncated }))
}

/// Whether a change reports `path`: an overflow, or a reported path at or above it.
fn covers(change: &FileChange, path: &str) -> bool {
    match change {
        FileChange::Overflow => true,
        FileChange::Failed { .. } => false,
        FileChange::Paths { paths } => paths.iter().any(|reported| {
            path == reported
                || path.starts_with(&format!("{reported}/"))
                || path.starts_with(&format!("{reported}\\"))
        }),
    }
}

/// What `watching` hands its callback: the changes so far and its helpers.
#[derive(Clone)]
pub struct Watching {
    env: Arc<dyn ExecutionEnv>,
    pub changes: Arc<Mutex<Vec<FileChange>>>,
}

impl Watching {
    pub async fn absolute(&self, path: &str) -> Result<String, AbortReason> {
        get_or_throw(self.env.absolute_path(path, context()).await)
    }

    /// Wait up to three seconds for a change, after the call, that reports `path`.
    pub async fn expect_change(
        &self,
        path: &str,
        change: impl Future<Output = Result<(), AbortReason>>,
    ) -> Result<(), AbortReason> {
        let target = self.absolute(path).await?;
        let from = self.changes.lock().len();
        change.await?;
        let deadline = Instant::now() + Duration::from_millis(3000);
        loop {
            {
                let changes = self.changes.lock();
                if changes[from..].iter().any(|entry| covers(entry, &target)) {
                    return Ok(());
                }
                if Instant::now() > deadline {
                    return Err(AbortReason::error(ConformanceError(format!(
                        "No change reported {target}; got {:?}",
                        &changes[from..]
                    ))));
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Watch `targets` while `run` changes files, with a helper that waits for a change reporting a path.
async fn watching<F, Fut>(
    env: &Arc<dyn ExecutionEnv>,
    targets: &[WatchTarget],
    run: F,
) -> Result<(), AbortReason>
where
    F: FnOnce(Watching) -> Fut,
    Fut: Future<Output = Result<(), AbortReason>>,
{
    let changes: Arc<Mutex<Vec<FileChange>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&changes);
    let watcher = get_or_throw(
        env.watch(
            targets,
            Arc::new(move |change| {
                sink.lock().push(change);
                Ok(())
            }),
            context(),
        )
        .await,
    )?;
    let result = run(Watching {
        env: Arc::clone(env),
        changes,
    })
    .await;
    watcher.stop(context()).await;
    result
}

fn target(path: &str) -> WatchTarget {
    WatchTarget {
        path: path.to_owned(),
        recursive: None,
        exclude: None,
    }
}

fn recursive(path: &str) -> WatchTarget {
    WatchTarget {
        path: path.to_owned(),
        recursive: Some(true),
        exclude: None,
    }
}

fn text(content: &str) -> FileContent<'_> {
    FileContent::Text(content)
}

fn decode(bytes: &[u8]) -> String {
    TextDecoder::new(TextDecoderOptions::default()).decode(bytes, false)
}

/// Creates runner-independent cases for an `ExecutionEnv`. `withEnv` must call and await its callback exactly once per
/// case with an environment whose `cwd` is a fresh, empty, writable directory.
pub fn create_env_conformance(options: EnvConformanceOptions) -> Vec<EnvConformanceCase> {
    let suite = Arc::new(Suite {
        assert: Arc::clone(&options.assertions),
        shell: options
            .shell
            .clone()
            .unwrap_or_else(|| vec!["sh".to_owned(), "-c".to_owned()]),
    });
    let symlinks = options.symlinks.unwrap_or(true);
    let with_env = Arc::clone(&options.with_env);
    let create_case = |name: &str, test: EnvTest, timeout_ms: Option<f64>| -> EnvConformanceCase {
        let with_env = Arc::clone(&with_env);
        let suite = Arc::clone(&suite);
        EnvConformanceCase {
            name: name.to_owned(),
            timeout_ms,
            run: Arc::new(move || {
                let test = Arc::clone(&test);
                let suite = Arc::clone(&suite);
                with_env(Box::new(move |env| test(env, suite)))
            }),
        }
    };
    let case = |name: &str, test: EnvTest| create_case(name, test, None);
    // Watch cases wait up to three seconds per step, longer than test runners allow by default.
    let watch_case = |name: &str, test: EnvTest| create_case(name, test, Some(30_000.0));

    let mut cases: Vec<EnvConformanceCase> = vec![
        case(
            "binary reader reads byte ranges of the opened file",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(
                        env.write_file("data.txt", text("hello world"), context())
                            .await,
                    )?;
                    let reader =
                        get_or_throw(env.open_binary_reader("data.txt", None, context()).await)?;
                    let info = get_or_throw(reader.info(context()).await)?;
                    s.partial_deep_equal(
                        &info,
                        json!({ "name": "data.txt", "kind": "file", "size": 11 }),
                    );
                    s.strict_equal(
                        decode(&get_or_throw(reader.read(0.0, 5.0, context()).await)?),
                        "hello",
                    );
                    s.strict_equal(
                        decode(&get_or_throw(reader.read(6.0, 100.0, context()).await)?),
                        "world",
                    );
                    s.strict_equal(
                        get_or_throw(reader.read(11.0, 4.0, context()).await)?.len(),
                        0,
                    );
                    s.strict_equal(
                        get_or_throw(reader.read(50.0, 1.0, context()).await)?.len(),
                        0,
                    );
                    s.strict_equal(
                        get_or_throw(reader.read(3.0, 0.0, context()).await)?.len(),
                        0,
                    );
                    s.strict_equal(
                        error_code(&reader.read(-1.0, 1.0, context()).await),
                        "invalid",
                    );
                    s.strict_equal(
                        error_code(&reader.read(0.0, 1.5, context()).await),
                        "invalid",
                    );
                    s.strict_equal(
                        error_code(&reader.read(0.0, 1.0, &aborted_context()).await),
                        "aborted",
                    );
                    reader.close(context()).await;
                    reader.close(context()).await;
                    s.strict_equal(
                        error_code(&reader.read(0.0, 1.0, context()).await),
                        "invalid",
                    );
                    s.strict_equal(error_code(&reader.info(context()).await), "invalid");
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "binary reader scans lines like decoding the whole file",
            Arc::new(|env, s| {
                async move {
                    // A byte-order mark, an invalid sequence before a newline, an empty line, a later U+FEFF, and no
                    // final newline.
                    let bytes: Vec<u8> = vec![
                        0xef, 0xbb, 0xbf, 0x61, 0x0a, 0xe2, 0x82, 0x0a, 0x0a, 0xef, 0xbb, 0xbf,
                        0x62, 0x0a, 0xc3, 0xa9,
                    ];
                    get_or_throw(
                        env.write_file("lines.txt", FileContent::Bytes(&bytes), context())
                            .await,
                    )?;
                    let decoded = decode(&bytes);
                    let lines: Vec<&str> = decoded.split('\n').collect();
                    let reader =
                        get_or_throw(env.open_binary_reader("lines.txt", None, context()).await)?;
                    let result = async {
                        let ranges: [(usize, Option<usize>); 6] = [
                            (0, None),
                            (0, Some(1)),
                            (1, Some(3)),
                            (2, Some(3)),
                            (3, None),
                            (4, Some(9)),
                        ];
                        for (start_line, end_line) in ranges {
                            let scan = get_or_throw(
                                reader
                                    .scan_lines(
                                        ScanLinesOptions {
                                            start_line: start_line as f64,
                                            end_line: end_line.map(|end| end as f64),
                                        },
                                        context(),
                                    )
                                    .await,
                            )?;
                            // `lines.slice(startLine, endLine)`.
                            let end = end_line.unwrap_or(lines.len()).min(lines.len());
                            let start = start_line.min(end);
                            let selected = lines[start..end].join("\n");
                            let range = |from: u64, to: u64| {
                                TextDecoder::new(TextDecoderOptions {
                                    ignore_bom: from > 0,
                                })
                                .decode(&bytes[from as usize..to as usize], false)
                            };
                            s.strict_equal(scan.newlines, lines.len() - 1);
                            s.strict_equal(range(scan.start, scan.end), &selected);
                            s.strict_equal(scan.selected_bytes, selected.len());
                            s.strict_equal(
                                range(scan.start, scan.first_line_end),
                                lines[start_line],
                            );
                            s.strict_equal(scan.first_line_bytes, lines[start_line].len());
                        }
                        s.partial_deep_equal(
                            get_or_throw(
                                reader
                                    .scan_lines(
                                        ScanLinesOptions {
                                            start_line: 9.0,
                                            end_line: None,
                                        },
                                        context(),
                                    )
                                    .await,
                            )?,
                            json!({
                                "start": bytes.len(),
                                "end": bytes.len(),
                                "selectedBytes": 0,
                            }),
                        );
                        s.strict_equal(
                            error_code(
                                &reader
                                    .scan_lines(
                                        ScanLinesOptions {
                                            start_line: 2.0,
                                            end_line: Some(2.0),
                                        },
                                        context(),
                                    )
                                    .await,
                            ),
                            "invalid",
                        );
                        Ok(())
                    }
                    .await;
                    reader.close(context()).await;
                    result
                }
                .boxed()
            }),
        ),
        case(
            "binary reader keeps reading the file it opened after a rename",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(env.write_file("a.txt", text("one"), context()).await)?;
                    let reader =
                        get_or_throw(env.open_binary_reader("a.txt", None, context()).await)?;
                    let result = async {
                        get_or_throw(env.rename_file("a.txt", "b.txt", context()).await)?;
                        get_or_throw(env.write_file("a.txt", text("two"), context()).await)?;
                        s.strict_equal(
                            decode(&get_or_throw(reader.read(0.0, 10.0, context()).await)?),
                            "one",
                        );
                        Ok(())
                    }
                    .await;
                    reader.close(context()).await;
                    result
                }
                .boxed()
            }),
        ),
        case(
            "binary reader refuses directories, missing files and aborted opens",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(env.create_dir("dir", None, context()).await)?;
                    get_or_throw(env.write_file("file.txt", text("x"), context()).await)?;
                    s.strict_equal(
                        error_code(&env.open_binary_reader("dir", None, context()).await),
                        "is_directory",
                    );
                    s.strict_equal(
                        error_code(&env.open_binary_reader("missing.txt", None, context()).await),
                        "not_found",
                    );
                    s.strict_equal(
                        error_code(
                            &env.open_binary_reader("file.txt", None, &aborted_context())
                                .await,
                        ),
                        "aborted",
                    );
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "directory reader pages every entry exactly once",
            Arc::new(|env, s| {
                async move {
                    let names = ["a.txt", "b.txt", "c.txt", "d.txt", "e.txt"];
                    for name in names {
                        get_or_throw(env.write_file(name, text(name), context()).await)?;
                    }
                    get_or_throw(env.create_dir("sub", None, context()).await)?;
                    let (pages, done) = read_all(&*env, ".", 2.0).await?;
                    s.assert.ok(done, Some("directory reader reached the end"));
                    for page in &pages {
                        s.assert.ok(page.len() <= 2, Some("page within maxEntries"));
                    }
                    let entries: Vec<FileInfo> = pages.into_iter().flatten().collect();
                    let mut listed_names: Vec<&str> =
                        entries.iter().map(|entry| entry.name.as_str()).collect();
                    listed_names.sort();
                    let mut expected: Vec<&str> = names.to_vec();
                    expected.push("sub");
                    expected.sort();
                    s.deep_equal(listed_names, expected);
                    s.strict_equal(
                        entries
                            .iter()
                            .find(|entry| entry.name == "sub")
                            .map(|entry| entry.kind),
                        "directory",
                    );
                    s.partial_deep_equal(
                        entries.iter().find(|entry| entry.name == "a.txt"),
                        json!({ "kind": "file", "size": 5 }),
                    );
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "directory reader reports the end and refuses use after close",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(env.create_dir("empty", None, context()).await)?;
                    let mut reader = get_or_throw(env.open_dir_reader("empty", context()).await)?;
                    s.deep_equal(
                        get_or_throw(reader.next(10.0, context()).await)?,
                        json!({ "entries": [], "done": true }),
                    );
                    s.deep_equal(
                        get_or_throw(reader.next(10.0, context()).await)?,
                        json!({ "entries": [], "done": true }),
                    );
                    s.strict_equal(error_code(&reader.next(0.0, context()).await), "invalid");
                    s.strict_equal(
                        error_code(&reader.next(1.0, &aborted_context()).await),
                        "aborted",
                    );
                    reader.close(context()).await;
                    reader.close(context()).await;
                    s.strict_equal(error_code(&reader.next(1.0, context()).await), "invalid");
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "directory reader refuses missing paths and files",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(env.write_file("file.txt", text("x"), context()).await)?;
                    s.strict_equal(
                        error_code(&env.open_dir_reader("missing", context()).await),
                        "not_found",
                    );
                    let file = env.open_dir_reader("file.txt", context()).await;
                    s.strict_equal(error_code(&file), "not_directory");
                    s.strict_equal(
                        error_code(&env.open_dir_reader(".", &aborted_context()).await),
                        "aborted",
                    );
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "directory reader skips entries removed during enumeration",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(env.create_dir("dir", None, context()).await)?;
                    for name in ["x", "y", "z"] {
                        get_or_throw(
                            env.write_file(&format!("dir/{name}"), text(name), context())
                                .await,
                        )?;
                    }
                    let mut reader = get_or_throw(env.open_dir_reader("dir", context()).await)?;
                    let result = async {
                        for name in ["x", "y", "z"] {
                            get_or_throw(
                                env.remove(&format!("dir/{name}"), None, context()).await,
                            )?;
                        }
                        let mut entries: Vec<FileInfo> = Vec::new();
                        for _page in 0..10 {
                            let next = get_or_throw(reader.next(10.0, context()).await)?;
                            entries.extend(next.entries);
                            if next.done {
                                break;
                            }
                        }
                        s.deep_equal(entries, json!([]));
                        Ok(())
                    }
                    .await;
                    reader.close(context()).await;
                    result
                }
                .boxed()
            }),
        ),
        watch_case(
            "watch reports a missing file's creation, changes, replacement and removal",
            Arc::new(|env, _s| {
                async move {
                    let watched = Arc::clone(&env);
                    watching(&watched, &[target("AGENTS.md")], |w| async move {
                        w.expect_change("AGENTS.md", async {
                            get_or_throw(env.write_file("AGENTS.md", text("one"), context()).await)
                        })
                        .await?;
                        w.expect_change("AGENTS.md", async {
                            get_or_throw(env.write_file("AGENTS.md", text("two!"), context()).await)
                        })
                        .await?;
                        // Editors replace a file by renaming a new one over it.
                        w.expect_change("AGENTS.md", async {
                            get_or_throw(
                                env.write_file("AGENTS.md.tmp", text("three"), context())
                                    .await,
                            )?;
                            get_or_throw(
                                env.rename_file("AGENTS.md.tmp", "AGENTS.md", context())
                                    .await,
                            )
                        })
                        .await?;
                        w.expect_change("AGENTS.md", async {
                            get_or_throw(env.write_file("AGENTS.md", text("four"), context()).await)
                        })
                        .await?;
                        w.expect_change("AGENTS.md", async {
                            get_or_throw(env.remove("AGENTS.md", None, context()).await)
                        })
                        .await
                    })
                    .await
                }
                .boxed()
            }),
        ),
        watch_case(
            "watch reports a missing target whose ancestors are created",
            Arc::new(|env, _s| {
                async move {
                    let watched = Arc::clone(&env);
                    watching(&watched, &[target("a/b/c/AGENTS.md")], |w| async move {
                        w.expect_change("a/b/c/AGENTS.md", async {
                            get_or_throw(
                                env.write_file("a/b/c/AGENTS.md", text("x"), context())
                                    .await,
                            )
                        })
                        .await
                    })
                    .await
                }
                .boxed()
            }),
        ),
        watch_case(
            "watch follows directories created together with their contents",
            Arc::new(|env, _s| {
                async move {
                    get_or_throw(env.create_dir("skills", None, context()).await)?;
                    let watched = Arc::clone(&env);
                    watching(&watched, &[recursive("skills")], |w| async move {
                        // Written before any watcher on the new directories can exist.
                        w.expect_change("skills/a/b/SKILL.md", async {
                            get_or_throw(
                                env.write_file("skills/a/b/SKILL.md", text("one"), context())
                                    .await,
                            )
                        })
                        .await?;
                        w.expect_change("skills/a/b/SKILL.md", async {
                            get_or_throw(
                                env.write_file("skills/a/b/SKILL.md", text("two!"), context())
                                    .await,
                            )
                        })
                        .await?;
                        w.expect_change("skills/a/b/c/SKILL.md", async {
                            get_or_throw(
                                env.write_file("skills/a/b/c/SKILL.md", text("deeper"), context())
                                    .await,
                            )
                        })
                        .await
                    })
                    .await
                }
                .boxed()
            }),
        ),
        watch_case(
            "watch keeps watching a path whose parent is renamed and recreated",
            Arc::new(|env, _s| {
                async move {
                    get_or_throw(
                        env.write_file("proj/.pi/skills/x.md", text("x"), context())
                            .await,
                    )?;
                    let watched = Arc::clone(&env);
                    watching(&watched, &[recursive("proj/.pi/skills")], |w| async move {
                        w.expect_change("proj/.pi/skills", async {
                            get_or_throw(env.rename_file("proj/.pi", "proj/old", context()).await)
                        })
                        .await?;
                        w.expect_change("proj/.pi/skills/y.md", async {
                            get_or_throw(
                                env.write_file("proj/.pi/skills/y.md", text("y"), context())
                                    .await,
                            )
                        })
                        .await?;
                        w.expect_change("proj/.pi/skills/y.md", async {
                            get_or_throw(
                                env.write_file("proj/.pi/skills/y.md", text("yy"), context())
                                    .await,
                            )
                        })
                        .await
                    })
                    .await
                }
                .boxed()
            }),
        ),
        watch_case(
            "watch skips excluded entries and reports a rename out of them",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(env.create_dir("skills", None, context()).await)?;
                    let targets = [WatchTarget {
                        path: "skills".to_owned(),
                        recursive: Some(true),
                        exclude: Some(WatchExclude {
                            hidden: Some(true),
                            names: Some(vec!["node_modules".to_owned()]),
                        }),
                    }];
                    let watched = Arc::clone(&env);
                    watching(&watched, &targets, |w| async move {
                        get_or_throw(
                            env.write_file(
                                "skills/node_modules/dep/SKILL.md",
                                text("dep"),
                                context(),
                            )
                            .await,
                        )?;
                        get_or_throw(
                            env.write_file("skills/.SKILL.md.tmp", text("draft"), context())
                                .await,
                        )?;
                        w.expect_change("skills/SKILL.md", async {
                            get_or_throw(
                                env.rename_file(
                                    "skills/.SKILL.md.tmp",
                                    "skills/SKILL.md",
                                    context(),
                                )
                                .await,
                            )
                        })
                        .await?;
                        let hidden = [
                            w.absolute("skills/node_modules").await?,
                            w.absolute("skills/.SKILL.md.tmp").await?,
                        ];
                        for change in w.changes.lock().iter() {
                            let FileChange::Paths { paths } = change else {
                                continue;
                            };
                            for path in paths {
                                s.assert.ok(
                                    !hidden.iter().any(|excluded| {
                                        path == excluded || path.starts_with(excluded.as_str())
                                    }),
                                    Some(&format!("excluded {path}")),
                                );
                            }
                        }
                        Ok(())
                    })
                    .await
                }
                .boxed()
            }),
        ),
        watch_case(
            "watch keeps recursive coverage where a non-recursive target overlaps",
            Arc::new(|env, _s| {
                async move {
                    get_or_throw(
                        env.write_file("skills/a/one.md", text("one"), context())
                            .await,
                    )?;
                    let targets = [target("skills"), recursive("skills")];
                    let watched = Arc::clone(&env);
                    watching(&watched, &targets, |w| async move {
                        w.expect_change("skills/a/two.md", async {
                            get_or_throw(
                                env.write_file("skills/a/two.md", text("two"), context())
                                    .await,
                            )
                        })
                        .await
                    })
                    .await
                }
                .boxed()
            }),
        ),
        watch_case(
            "watch follows a directory replaced at the same path",
            Arc::new(|env, _s| {
                async move {
                    get_or_throw(env.write_file("skills/a/x.md", text("x"), context()).await)?;
                    let watched = Arc::clone(&env);
                    watching(&watched, &[recursive("skills")], |w| async move {
                        w.expect_change("skills/a", async {
                            get_or_throw(
                                env.rename_file("skills/a", "skills-old", context()).await,
                            )?;
                            get_or_throw(env.create_dir("skills/a", None, context()).await)
                        })
                        .await?;
                        w.expect_change("skills/a/y.md", async {
                            get_or_throw(
                                env.write_file("skills/a/y.md", text("y"), context()).await,
                            )
                        })
                        .await?;
                        w.expect_change("skills/a/y.md", async {
                            get_or_throw(
                                env.write_file("skills/a/y.md", text("yy"), context()).await,
                            )
                        })
                        .await
                    })
                    .await
                }
                .boxed()
            }),
        ),
        watch_case(
            "watch stops reporting once stopped",
            Arc::new(|env, s| {
                async move {
                    let changes: Arc<Mutex<Vec<FileChange>>> = Arc::new(Mutex::new(Vec::new()));
                    let sink = Arc::clone(&changes);
                    let watcher = get_or_throw(
                        env.watch(
                            &[target("file.txt")],
                            Arc::new(move |change| {
                                sink.lock().push(change);
                                Ok(())
                            }),
                            context(),
                        )
                        .await,
                    )?;
                    s.assert.ok(
                        matches!(watcher.mode(), WatchMode::Native | WatchMode::Polling),
                        Some("watcher reports its mode"),
                    );
                    watcher.stop(context()).await;
                    watcher.stop(context()).await;
                    get_or_throw(env.write_file("file.txt", text("x"), context()).await)?;
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    s.assert.ok(changes.lock().is_empty(), None);
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "argv exec passes arguments to the program without shell parsing",
            Arc::new(|env, s| {
                async move {
                    let hostile = "it's $(touch pwned) `touch pwned` *; touch pwned";
                    let collected = s
                        .exec_collect(
                            &*env,
                            ExecCommand::Direct(s.argv(&[
                                "printf \"%s|%s\" \"$1\" \"$2\"",
                                "argv0",
                                hostile,
                                "a b",
                            ])),
                            None,
                        )
                        .await;
                    s.strict_equal(get_or_throw(collected.result)?.exit_code, 0);
                    s.strict_equal(collected.stdout, format!("{hostile}|a b"));
                    s.strict_equal(get_or_throw(env.exists("pwned", context()).await)?, false);
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "exec reports the stream of every chunk in both forms",
            Arc::new(|env, s| {
                async move {
                    let script = "printf out; printf err >&2; printf more";
                    let argv = s
                        .exec_collect(&*env, ExecCommand::Direct(s.argv(&[script])), None)
                        .await;
                    s.strict_equal(get_or_throw(argv.result)?.exit_code, 0);
                    s.strict_equal(argv.stdout, "outmore");
                    s.strict_equal(argv.stderr, "err");
                    let string = s.exec_collect(&*env, script.into(), None).await;
                    s.strict_equal(get_or_throw(string.result)?.exit_code, 0);
                    s.strict_equal(string.stdout, "outmore");
                    s.strict_equal(string.stderr, "err");
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "argv exec honors cwd and exit codes",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(env.create_dir("sub", None, context()).await)?;
                    let made = s
                        .exec_collect(
                            &*env,
                            ExecCommand::Direct(s.argv(&["printf x > made.txt; exit 3"])),
                            Some("sub"),
                        )
                        .await;
                    s.strict_equal(get_or_throw(made.result)?.exit_code, 3);
                    s.strict_equal(
                        get_or_throw(env.read_text_file("sub/made.txt", context()).await)?,
                        "x",
                    );
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "argv exec reports missing programs and empty argv as spawn errors",
            Arc::new(|env, s| {
                async move {
                    s.strict_equal(
                        error_code(
                            &env.exec(
                                ExecCommand::Direct(vec![
                                    "pi-durable-conformance-missing-program".to_owned(),
                                ]),
                                None,
                                context(),
                            )
                            .await,
                        ),
                        "spawn_error",
                    );
                    s.strict_equal(
                        error_code(&env.exec(ExecCommand::Direct(vec![]), None, context()).await),
                        "spawn_error",
                    );
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "windowed exec keeps the exact tail and counts what it skips",
            Arc::new(|env, s| {
                async move {
                    let lines = 2000;
                    let window = ShellOutputWindow {
                        max_bytes: 200.0,
                        max_lines: 5.0,
                        min_interval_ms: 0.0,
                        bytes_per_second: 1_000_000_000.0,
                    };
                    // bytes, newlines, tail
                    let state = Arc::new(Mutex::new((0u64, 0u64, String::new())));
                    let sink = Arc::clone(&state);
                    let assert = Arc::clone(&s.assert);
                    let result = env
                        .exec(
                            ExecCommand::Direct(s.argv(&[&format!(
                                "i=0; while [ $i -lt {lines} ]; do echo line-$i; i=$((i+1)); done"
                            )])),
                            Some(ShellExecOptions {
                                window: Some(window),
                                on_output: Some(Arc::new(
                                    move |text: &str, _context: &Context, info: &ShellOutputInfo| {
                                        let mut state = sink.lock();
                                        let newlines_of =
                                            |text: &str| text.matches('\n').count() as u64;
                                        if let Some(skipped) = info.skipped {
                                            state.0 += skipped.bytes;
                                            state.1 += skipped.newlines;
                                            let after = text.len() as f64;
                                            let after_newlines = newlines_of(text) as f64;
                                            assert.ok(
                                                after > window.max_bytes
                                                    || after_newlines > window.max_lines,
                                                Some("a skip is followed by more than the window"),
                                            );
                                            state.2 = String::new();
                                        }
                                        state.0 += text.len() as u64;
                                        state.1 += newlines_of(text);
                                        state.2.push_str(text);
                                        Ok(())
                                    },
                                )),
                                ..ShellExecOptions::default()
                            }),
                            context(),
                        )
                        .await;
                    s.strict_equal(get_or_throw(result)?.exit_code, 0);
                    let expected: Vec<String> =
                        (0..lines).map(|index| format!("line-{index}\n")).collect();
                    let (bytes, newlines, tail) = state.lock().clone();
                    s.strict_equal(bytes, expected.concat().len());
                    s.strict_equal(newlines, lines);
                    s.assert.ok(
                        tail.ends_with(
                            &expected[expected.len() - window.max_lines as usize..].concat(),
                        ),
                        Some("the delivered output ends with the tail"),
                    );
                    Ok(())
                }
                .boxed()
            }),
        ),
        case(
            "argv exec distinguishes timeout from abort",
            Arc::new(|env, s| {
                async move {
                    let timed_out = env
                        .exec(
                            ExecCommand::Direct(s.argv(&["sleep 2"])),
                            Some(ShellExecOptions {
                                timeout: Some(0.1),
                                ..ShellExecOptions::default()
                            }),
                            context(),
                        )
                        .await;
                    s.strict_equal(error_code(&timed_out), "timeout");
                    let controller = AbortController::new();
                    let aborted = with_abort_signal(controller.signal(), context());
                    let running =
                        env.exec(ExecCommand::Direct(s.argv(&["sleep 2"])), None, &aborted);
                    let abort = async {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        controller.abort(None);
                    };
                    let (running, ()) = tokio::join!(running, abort);
                    s.strict_equal(error_code(&running), "aborted");
                    Ok(())
                }
                .boxed()
            }),
        ),
    ];

    if options.list_files == Some(true) {
        cases.extend([
            case(
                "listFiles lists files and directories depth first in name order",
                Arc::new(|env, s| {
                    async move {
                        write_all(&*env, &["b.txt", "a/z.txt", "a/b/c.txt", ".hidden/x", "A.txt"])
                            .await?;
                        get_or_throw(env.create_dir("empty", None, context()).await)?;
                        s.deep_equal(
                            listed(&*env, ".", None).await?,
                            json!({
                                "entries": [
                                    "d .hidden",
                                    "f .hidden/x",
                                    "f A.txt",
                                    "d a",
                                    "d a/b",
                                    "f a/b/c.txt",
                                    "f a/z.txt",
                                    "f b.txt",
                                    "d empty",
                                ],
                                "truncated": false,
                            }),
                        );
                        s.deep_equal(
                            &listed(
                                &*env,
                                ".",
                                Some(ListFilesOptions {
                                    hidden: Some(false),
                                    ..ListFilesOptions::default()
                                }),
                            )
                            .await?["entries"],
                            json!([
                                "f A.txt",
                                "d a",
                                "d a/b",
                                "f a/b/c.txt",
                                "f a/z.txt",
                                "f b.txt",
                                "d empty",
                            ]),
                        );
                        let expected =
                            json!({ "entries": ["d b", "f b/c.txt", "f z.txt"], "truncated": false });
                        s.deep_equal(listed(&*env, "a", None).await?, &expected);
                        let absolute = get_or_throw(env.absolute_path("a", context()).await)?;
                        s.deep_equal(listed(&*env, &absolute, None).await?, &expected);
                        s.deep_equal(
                            listed(&*env, "empty", None).await?,
                            json!({ "entries": [], "truncated": false }),
                        );
                        Ok(())
                    }
                    .boxed()
                }),
            ),
            case(
                "listFiles skips what git ignores in work trees, .git, and excluded names",
                Arc::new(|env, s| {
                    async move {
                        write_all(
                            &*env,
                            &[
                                "keep.txt",
                                "out/x.js",
                                "sub/keep.txt",
                                "sub/drop.log",
                                "node_modules/m/i.js",
                            ],
                        )
                        .await?;
                        get_or_throw(
                            env.write_file(".gitignore", text("out/\n*.log\n"), context())
                                .await,
                        )?;
                        get_or_throw(
                            env.write_file("sub/.gitignore", text("!keep.txt\n"), context())
                                .await,
                        )?;
                        // Not a work tree yet: `.gitignore` files have no effect.
                        s.assert.ok(
                            entries_of(&listed(&*env, ".", None).await?)
                                .contains(&"f out/x.js".to_owned()),
                            None,
                        );
                        get_or_throw(
                            env.write_file(".git/HEAD", text("ref: refs/heads/main\n"), context())
                                .await,
                        )?;
                        get_or_throw(
                            env.write_file(".git/info/exclude", text("keep.txt\n"), context())
                                .await,
                        )?;
                        s.deep_equal(
                            &listed(
                                &*env,
                                ".",
                                Some(ListFilesOptions {
                                    exclude: Some(vec!["node_modules".to_owned()]),
                                    ..ListFilesOptions::default()
                                }),
                            )
                            .await?["entries"],
                            json!(["f .gitignore", "d sub", "f sub/.gitignore", "f sub/keep.txt"]),
                        );
                        // A directory inside the work tree applies its parents' rules.
                        s.deep_equal(
                            &listed(&*env, "sub", None).await?["entries"],
                            json!(["f .gitignore", "f keep.txt"]),
                        );
                        let all = entries_of(
                            &listed(
                                &*env,
                                ".",
                                Some(ListFilesOptions {
                                    gitignore: Some(false),
                                    ..ListFilesOptions::default()
                                }),
                            )
                            .await?,
                        );
                        let has = |entry: &str| all.iter().any(|listed| listed == entry);
                        s.assert.ok(
                            has("f out/x.js") && has("f node_modules/m/i.js") && has("f keep.txt"),
                            None,
                        );
                        s.assert.ok(
                            !all.iter()
                                .any(|entry| entry.contains(".git/") || entry == "d .git"),
                            None,
                        );
                        Ok(())
                    }
                    .boxed()
                }),
            ),
            case(
                "listFiles stops at its bounds and reports truncated",
                Arc::new(|env, s| {
                    async move {
                        write_all(&*env, &["a", "b", "c"]).await?;
                        let bounded = |max_entries: Option<f64>, max_bytes: Option<f64>| {
                            Some(ListFilesOptions {
                                max_entries,
                                max_bytes,
                                ..ListFilesOptions::default()
                            })
                        };
                        s.deep_equal(
                            listed(&*env, ".", bounded(Some(2.0), None)).await?,
                            json!({ "entries": ["f a", "f b"], "truncated": true }),
                        );
                        s.deep_equal(
                            listed(&*env, ".", bounded(Some(3.0), None)).await?,
                            json!({ "entries": ["f a", "f b", "f c"], "truncated": false }),
                        );
                        // Each entry counts its path plus two bytes.
                        s.deep_equal(
                            listed(&*env, ".", bounded(None, Some(6.0))).await?,
                            json!({ "entries": ["f a", "f b"], "truncated": true }),
                        );
                        s.deep_equal(
                            listed(&*env, ".", bounded(Some(0.0), None)).await?,
                            json!({ "entries": [], "truncated": true }),
                        );
                        s.strict_equal(
                            error_code(
                                &env.list_files(".", bounded(Some(-1.0), None), context())
                                    .await,
                            ),
                            "invalid",
                        );
                        s.strict_equal(
                            error_code(
                                &env.list_files(
                                    ".",
                                    Some(ListFilesOptions {
                                        timeout_ms: Some(1.5),
                                        ..ListFilesOptions::default()
                                    }),
                                    context(),
                                )
                                .await,
                            ),
                            "invalid",
                        );
                        Ok(())
                    }
                    .boxed()
                }),
            ),
            case(
                "listFiles fails on missing directories, files, and aborts",
                Arc::new(|env, s| {
                    async move {
                        get_or_throw(env.write_file("file.txt", text(""), context()).await)?;
                        s.strict_equal(
                            error_code(&env.list_files("missing", None, context()).await),
                            "not_found",
                        );
                        s.strict_equal(
                            error_code(&env.list_files("file.txt", None, context()).await),
                            "not_directory",
                        );
                        s.strict_equal(
                            error_code(&env.list_files(".", None, &aborted_context()).await),
                            "aborted",
                        );
                        Ok(())
                    }
                    .boxed()
                }),
            ),
        ]);
    }

    if symlinks && options.list_files == Some(true) {
        cases.push(case(
            "listFiles lists symbolic links without following them",
            Arc::new(|env, s| {
                async move {
                    get_or_throw(env.write_file("dir/inner.txt", text(""), context()).await)?;
                    let linked = env
                        .exec(
                            ExecCommand::Direct(s.argv(&[
                                "ln -s dir link && ln -s missing dangling && ln -s .. dir/loop",
                            ])),
                            None,
                            context(),
                        )
                        .await;
                    s.strict_equal(get_or_throw(linked)?.exit_code, 0);
                    s.deep_equal(
                        &listed(&*env, ".", None).await?["entries"],
                        json!([
                            "l dangling",
                            "d dir",
                            "f dir/inner.txt",
                            "l dir/loop",
                            "l link"
                        ]),
                    );
                    // The listed directory itself may be a link.
                    s.deep_equal(
                        &listed(&*env, "link", None).await?["entries"],
                        json!(["f inner.txt", "l loop"]),
                    );
                    Ok(())
                }
                .boxed()
            }),
        ));
    }

    if symlinks {
        cases.extend([
            case(
                "binary reader follows symlinks unless noFollow refuses the final one",
                Arc::new(|env, s| {
                    async move {
                        get_or_throw(
                            env.write_file("target.txt", text("target"), context())
                                .await,
                        )?;
                        get_or_throw(env.create_dir("sub", None, context()).await)?;
                        get_or_throw(
                            env.write_file("sub/inner.txt", text("inner"), context())
                                .await,
                        )?;
                        let linked = env
                            .exec(
                                ExecCommand::Direct(
                                    s.argv(&["ln -s target.txt link.txt && ln -s sub dirlink"]),
                                ),
                                None,
                                context(),
                            )
                            .await;
                        s.strict_equal(get_or_throw(linked)?.exit_code, 0);

                        let followed = get_or_throw(
                            env.open_binary_reader("link.txt", None, context()).await,
                        )?;
                        s.strict_equal(
                            decode(&get_or_throw(followed.read(0.0, 10.0, context()).await)?),
                            "target",
                        );
                        followed.close(context()).await;

                        let no_follow = Some(OpenBinaryReaderOptions {
                            no_follow: Some(true),
                        });
                        s.strict_equal(
                            error_code(
                                &env.open_binary_reader("link.txt", no_follow, context())
                                    .await,
                            ),
                            "invalid",
                        );

                        // Only the final component is refused; earlier symlinked directories still resolve.
                        let inner = get_or_throw(
                            env.open_binary_reader("dirlink/inner.txt", no_follow, context())
                                .await,
                        )?;
                        s.strict_equal(
                            decode(&get_or_throw(inner.read(0.0, 10.0, context()).await)?),
                            "inner",
                        );
                        inner.close(context()).await;
                        Ok(())
                    }
                    .boxed()
                }),
            ),
            watch_case(
                "watch reports changes to the file a watched symbolic link points to",
                Arc::new(|env, s| {
                    async move {
                        get_or_throw(env.write_file("data/real.md", text("one"), context()).await)?;
                        get_or_throw(env.create_dir("config", None, context()).await)?;
                        let linked = env
                            .exec(
                                ExecCommand::Direct(
                                    s.argv(&["ln -s ../data/real.md config/AGENTS.md"]),
                                ),
                                None,
                                context(),
                            )
                            .await;
                        s.strict_equal(get_or_throw(linked)?.exit_code, 0);
                        let watched = Arc::clone(&env);
                        watching(&watched, &[target("config/AGENTS.md")], |w| async move {
                            w.expect_change("config/AGENTS.md", async {
                                get_or_throw(
                                    env.write_file("data/real.md", text("two!"), context())
                                        .await,
                                )
                            })
                            .await
                        })
                        .await
                    }
                    .boxed()
                }),
            ),
        ]);
    }

    cases
}

async fn write_all(env: &dyn ExecutionEnv, files: &[&str]) -> Result<(), AbortReason> {
    for file in files {
        get_or_throw(env.write_file(file, text(""), context()).await)?;
    }
    Ok(())
}

fn entries_of(listing: &JsonValue) -> Vec<String> {
    listing["entries"]
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| entry.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}
