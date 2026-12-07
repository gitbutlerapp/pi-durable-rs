//! Port of packages/durable/test/env-node-conformance.test.ts at upstream 867444aa6.
//!
//! `registerEnvConformance` registers the env conformance suite twice: under `describe("NodeExecutionEnv
//! conformance")` and under `describe("NodeExecutionEnv conformance with polling watches")`. Rust's test harness
//! cannot register tests at run time, so a [`CollectingRunner`] collects the cases, and the modules
//! `nodeexecutionenv_conformance` and `nodeexecutionenv_conformance_with_polling_watches` have one test per case that
//! runs it by name. Each module's `registers_every_case` checks the list matches the suite.
//!
//! Upstream passes Git Bash as the shell and turns symbolic links off on Windows; the port runs these tests on POSIX
//! systems only, with the suite's defaults.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chord::context::BACKGROUND_CONTEXT;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions, NodeWatchOptions};
use pi_durable::env::{
    BinaryReader, ExecutionEnv, FileChange, FileErrorCode, FileSystem, RemoveOptions, WatchMode,
    WatchTarget,
};
use pi_durable::errors::error_message;
use pi_durable::testing::runner::{
    CollectingRunner, EnvConformanceRunOptions, register_env_conformance,
};
use pi_durable::testing::types::EnvConformanceProvider;

fn context() -> &'static chord::context::Context {
    &BACKGROUND_CONTEXT
}

fn temp_dir(prefix: &str) -> tempfile::TempDir {
    tempfile::Builder::new().prefix(prefix).tempdir().unwrap()
}

fn cwd_of(dir: &tempfile::TempDir) -> String {
    dir.path().to_str().unwrap().to_owned()
}

/// A provider that hands each case a `NodeExecutionEnv` in a fresh directory, removed afterwards.
fn provider(watch: Option<NodeWatchOptions>) -> EnvConformanceProvider {
    Arc::new(move |use_env| {
        async move {
            let dir = temp_dir("pi-durable-env-conformance-");
            let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
                cwd: cwd_of(&dir),
                watch,
                ..NodeExecutionEnvOptions::default()
            });
            let env: Arc<dyn ExecutionEnv> = Arc::new(env);
            let result = use_env(env).await;
            drop(dir);
            result
        }
        .boxed()
    })
}

fn collect(name: &str, watch: Option<NodeWatchOptions>) -> CollectingRunner {
    let runner = CollectingRunner::new();
    register_env_conformance(
        &runner,
        name,
        provider(watch),
        EnvConformanceRunOptions::default(),
    );
    runner
}

async fn run_case(runner: CollectingRunner, full_name: String) {
    let case = runner
        .cases()
        .into_iter()
        .find(|case| case.name == full_name)
        .unwrap_or_else(|| panic!("no conformance case {full_name:?}"));
    let run = (case.run)();
    let outcome = match case.timeout_ms {
        Some(timeout_ms) => tokio::time::timeout(Duration::from_secs_f64(timeout_ms / 1000.0), run)
            .await
            .unwrap_or_else(|_| panic!("{full_name}: timed out after {timeout_ms} ms")),
        None => run.await,
    };
    if let Err(error) = outcome {
        panic!("{full_name}: {}", error_message(&error));
    }
}

macro_rules! conformance_cases {
    ($($test:ident => $name:literal,)*) => {
        const CASES: &[&str] = &[$($name),*];

        $(
            #[tokio::test]
            async fn $test() {
                run($name).await;
            }
        )*
    };
}

/// The suite's cases for an environment without `listFiles` and with symbolic links, in registration order.
macro_rules! node_conformance_cases {
    () => {
        conformance_cases! {
            binary_reader_reads_byte_ranges_of_the_opened_file =>
                "binary reader reads byte ranges of the opened file",
            binary_reader_scans_lines_like_decoding_the_whole_file =>
                "binary reader scans lines like decoding the whole file",
            binary_reader_keeps_reading_the_file_it_opened_after_a_rename =>
                "binary reader keeps reading the file it opened after a rename",
            binary_reader_refuses_directories_missing_files_and_aborted_opens =>
                "binary reader refuses directories, missing files and aborted opens",
            directory_reader_pages_every_entry_exactly_once =>
                "directory reader pages every entry exactly once",
            directory_reader_reports_the_end_and_refuses_use_after_close =>
                "directory reader reports the end and refuses use after close",
            directory_reader_refuses_missing_paths_and_files =>
                "directory reader refuses missing paths and files",
            directory_reader_skips_entries_removed_during_enumeration =>
                "directory reader skips entries removed during enumeration",
            watch_reports_a_missing_file_s_creation_changes_replacement_and_removal =>
                "watch reports a missing file's creation, changes, replacement and removal",
            watch_reports_a_missing_target_whose_ancestors_are_created =>
                "watch reports a missing target whose ancestors are created",
            watch_follows_directories_created_together_with_their_contents =>
                "watch follows directories created together with their contents",
            watch_keeps_watching_a_path_whose_parent_is_renamed_and_recreated =>
                "watch keeps watching a path whose parent is renamed and recreated",
            watch_skips_excluded_entries_and_reports_a_rename_out_of_them =>
                "watch skips excluded entries and reports a rename out of them",
            watch_keeps_recursive_coverage_where_a_non_recursive_target_overlaps =>
                "watch keeps recursive coverage where a non-recursive target overlaps",
            watch_follows_a_directory_replaced_at_the_same_path =>
                "watch follows a directory replaced at the same path",
            watch_stops_reporting_once_stopped =>
                "watch stops reporting once stopped",
            argv_exec_passes_arguments_to_the_program_without_shell_parsing =>
                "argv exec passes arguments to the program without shell parsing",
            exec_reports_the_stream_of_every_chunk_in_both_forms =>
                "exec reports the stream of every chunk in both forms",
            argv_exec_honors_cwd_and_exit_codes =>
                "argv exec honors cwd and exit codes",
            argv_exec_reports_missing_programs_and_empty_argv_as_spawn_errors =>
                "argv exec reports missing programs and empty argv as spawn errors",
            windowed_exec_keeps_the_exact_tail_and_counts_what_it_skips =>
                "windowed exec keeps the exact tail and counts what it skips",
            argv_exec_distinguishes_timeout_from_abort =>
                "argv exec distinguishes timeout from abort",
            binary_reader_follows_symlinks_unless_nofollow_refuses_the_final_one =>
                "binary reader follows symlinks unless noFollow refuses the final one",
            watch_reports_changes_to_the_file_a_watched_symbolic_link_points_to =>
                "watch reports changes to the file a watched symbolic link points to",
        }
    };
}

mod nodeexecutionenv_conformance {
    use super::*;

    const SUITE: &str = "NodeExecutionEnv conformance";

    fn runner() -> CollectingRunner {
        collect(SUITE, None)
    }

    async fn run(name: &str) {
        run_case(runner(), format!("{SUITE} > {name}")).await;
    }

    #[test]
    fn registers_every_case() {
        let names: Vec<String> = runner().cases().into_iter().map(|case| case.name).collect();
        let expected: Vec<String> = CASES
            .iter()
            .map(|name| format!("{SUITE} > {name}"))
            .collect();
        assert_eq!(names, expected);
    }

    node_conformance_cases!();
}

mod nodeexecutionenv_conformance_with_polling_watches {
    use super::*;

    const SUITE: &str = "NodeExecutionEnv conformance with polling watches";

    fn runner() -> CollectingRunner {
        collect(
            SUITE,
            Some(NodeWatchOptions {
                mode: Some(WatchMode::Polling),
                poll_interval_ms: Some(100.0),
                max_directories: None,
            }),
        )
    }

    async fn run(name: &str) {
        run_case(runner(), format!("{SUITE} > {name}")).await;
    }

    #[test]
    fn registers_every_case() {
        let names: Vec<String> = runner().cases().into_iter().map(|case| case.name).collect();
        let expected: Vec<String> = CASES
            .iter()
            .map(|name| format!("{SUITE} > {name}"))
            .collect();
        assert_eq!(names, expected);
    }

    node_conformance_cases!();
}

mod nodeexecutionenv_watch_limits {
    use super::*;

    #[tokio::test]
    async fn refuses_a_tree_over_the_directory_budget_and_stops_with_an_error_when_one_grows_past_it()
     {
        let dir = temp_dir("pi-durable-env-watch-");
        let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: cwd_of(&dir),
            watch: Some(NodeWatchOptions {
                max_directories: Some(3.0),
                ..NodeWatchOptions::default()
            }),
            ..NodeExecutionEnvOptions::default()
        });
        let tree = [WatchTarget {
            path: "tree".to_owned(),
            recursive: Some(true),
            exclude: None,
        }];
        env.create_dir("tree/a/b", None, context()).await.unwrap();
        env.create_dir("tree/c", None, context()).await.unwrap();
        let refused = env.watch(&tree, Arc::new(|_| Ok(())), context()).await;
        assert_eq!(
            refused.err().map(|error| error.code),
            Some(FileErrorCode::Invalid)
        );

        env.remove(
            "tree/c",
            Some(RemoveOptions {
                recursive: Some(true),
                force: None,
            }),
            context(),
        )
        .await
        .unwrap();
        let changes: Arc<Mutex<Vec<FileChange>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&changes);
        let watcher = env
            .watch(
                &tree,
                Arc::new(move |change| {
                    sink.lock().push(change);
                    Ok(())
                }),
                context(),
            )
            .await
            .unwrap();
        env.create_dir("tree/d", None, context()).await.unwrap();
        let deadline = Instant::now() + Duration::from_millis(3000);
        while !changes
            .lock()
            .iter()
            .any(|change| matches!(change, FileChange::Failed { .. }))
            && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        match changes.lock().last() {
            Some(FileChange::Failed { error }) => assert_eq!(error.code, FileErrorCode::Invalid),
            other => panic!("the last change is not a failure: {other:?}"),
        }
        watcher.stop(context()).await;
    }
}

mod nodeexecutionenv_readers {
    use super::*;

    #[tokio::test]
    async fn reads_ranges_spanning_several_internal_chunks_exactly() {
        let dir = temp_dir("pi-durable-env-readers-");
        let bytes: Vec<u8> = (0..(5 * 1024 * 1024 / 2))
            .map(|index: usize| ((index * 31) % 251) as u8)
            .collect();
        std::fs::write(dir.path().join("big.bin"), &bytes).unwrap();
        let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: cwd_of(&dir),
            ..NodeExecutionEnvOptions::default()
        });
        let reader: Box<dyn BinaryReader> = env
            .open_binary_reader("big.bin", None, context())
            .await
            .unwrap();
        let all = reader
            .read(0.0, (bytes.len() + 10) as f64, context())
            .await
            .unwrap();
        assert_eq!(all.len(), bytes.len());
        assert!(all == bytes);
        let middle = reader
            .read((1024 * 1024 - 3) as f64, 7.0, context())
            .await
            .unwrap();
        assert_eq!(middle, bytes[1024 * 1024 - 3..1024 * 1024 + 4]);
        reader.close(context()).await;
    }

    #[cfg_attr(windows, ignore = "upstream-skips: no FIFOs on Windows")]
    #[tokio::test]
    async fn refuses_a_fifo_without_waiting_for_a_writer() {
        let dir = temp_dir("pi-durable-env-readers-");
        let status = pi_spawn::Command::new("mkfifo")
            .arg(dir.path().join("pipe"))
            .status_blocking()
            .unwrap();
        assert!(status.success());
        let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: cwd_of(&dir),
            ..NodeExecutionEnvOptions::default()
        });
        let result = env.open_binary_reader("pipe", None, context()).await;
        assert_eq!(
            result.err().map(|error| error.code),
            Some(FileErrorCode::Invalid)
        );
    }
}
