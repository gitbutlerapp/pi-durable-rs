//! Crash after commit N and resume in the other implementation (PLAN.md, section 5, "Harness scenarios").
//!
//! For each scenario of `fixtures/scenarios/` without a crash of its own, and each N from 1 to the number of batches
//! its recorded run stored, the scenario runs with `crash.afterCommit = N` until the crash, in TypeScript
//! (oracle/run-scenario.mjs) and in Rust (the scenario runner of `pi_durable_scenarios`, `stage_harness::run_spec`),
//! both with `crash.stop`. A new process then opens a copy of the crashed file (the scenario's `database`) and
//! finishes the scenario:
//! - TypeScript on TypeScript's file: the reference.
//! - Rust on TypeScript's file: TypeScript writes and Rust resumes.
//! - TypeScript on Rust's file: Rust writes and TypeScript resumes.
//!
//! Rust's run until the crash must equal TypeScript's (requests, commits, events, `stopped.json` and the crashed file's
//! dump), and both resumed runs must equal the reference: requests, commits, events and dump, as
//! the harness stage compares them.
//!
//! The resumed run is a new process. Its clock starts at the crash's clock, its random generator at the scenario's
//! seed, and its faux provider is queued with the responses the uninterrupted run would still serve: the scenario's
//! responses and those of the `respond` steps run so far, without the ones whose assistant message the crashed file
//! already stores. A model request whose answer the crash lost gets that answer again. It runs the steps after the
//! one that ran when the crash happened, without `wait` steps on submissions of the crashed process.
//!
//! The reference is TypeScript's own crash and resume, not the uninterrupted run: a crash changes the stored data on
//! purpose (an interrupted tool's error, a failed task, a repeated request), and what matters is that both
//! implementations recover from the same file the same way.
//!
//! Rust's runs take turns with the other Rust runs of this binary (`codemode_journal::RUST_RUNS`): the scenario runner
//! replaces the process's clock, random generator and UUIDv7 generator for a run.
//!
//! A point where TypeScript's resume fails passes when Rust's fails with the same message. 9 of the 470 points do: a
//! `fork` step at an entry the crash lost (fork 2 to 4), a `signal` step for a tool call the crash lost (tool-signal 2
//! to 4), and resumes that wait for a model answer no remaining step queues (respond-after-empty 4, 8 and 12).
//!
//! The crash points `ORDERING` lists differ only in the order of two tasks' work, which waits for fix task
//! fix-durable-sqlite-storage-2; they run in ignored tests, as do nested-tools-park's, whose uninterrupted run differs
//! the same way.
//!
//! With `PI_CRASH_OUT` set, every run's files stay in `<PI_CRASH_OUT>/<scenario>/<N>/`, the ones of an ignored
//! `*_ordering` test in `<PI_CRASH_OUT>/<scenario>-ordering/<N>/`.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{Value, json};

use crate::codemode_journal::RUST_RUNS;
use crate::stage_provider::Problem;
use crate::{normalize_dump, stage_harness, stage_storage};

/// The differences a test reports at most.
const MAX_REPORTED: usize = 10;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn scenarios_dir() -> PathBuf {
    root().join("fixtures/scenarios")
}

fn read_json(path: &Path) -> Result<Value, String> {
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))?;
    serde_json::from_str(&text).map_err(|error| format!("{}: {error}", path.display()))
}

fn read_lines(path: &Path) -> Result<Vec<Value>, String> {
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))?;
    text.lines()
        .map(|line| {
            serde_json::from_str(line).map_err(|error| format!("{}: {error}", path.display()))
        })
        .collect()
}

/// A run's files, in the runner's form.
struct RunFiles {
    requests: Vec<Value>,
    commits: Vec<Value>,
    events: Vec<Value>,
    dump: Value,
    /// `stopped.json` of a run that stopped at the crash.
    stopped: Option<Value>,
}

/// TypeScript's run of the scenario file `spec` into `out`, or its error message.
fn run_typescript(spec: &Path, out: &Path) -> Result<RunFiles, String> {
    let node = std::env::var("PI_ORACLE_NODE").unwrap_or_else(|_| "node".to_owned());
    let cache = pi_oracle::Oracle::shared().cache().to_owned();
    let output = Command::new(&node)
        .arg(root().join("oracle/run-scenario.mjs"))
        .arg(&cache)
        .arg(spec)
        .arg(out)
        .output()
        .unwrap_or_else(|error| {
            panic!("cannot start {node}: {error}; run the tests in the dev shell (. scripts/dev-env.sh)")
        });
    if !output.status.success() {
        // The first line is `run-scenario: Error: <message>`; the message is what Rust's runner reports.
        let stderr = String::from_utf8_lossy(&output.stderr);
        let line = stderr.lines().next().unwrap_or("run-scenario failed");
        let message = line.strip_prefix("run-scenario: ").unwrap_or(line);
        let message = message.strip_prefix("Error: ").unwrap_or(message);
        return Err(message.to_owned());
    }
    let stopped = out.join("stopped.json");
    Ok(RunFiles {
        requests: read_lines(&out.join("requests.jsonl"))?,
        commits: read_lines(&out.join("commits.jsonl"))?,
        events: read_lines(&out.join("events.jsonl"))?,
        dump: read_json(&out.join("dump.json"))?,
        stopped: if stopped.exists() {
            Some(read_json(&stopped)?)
        } else {
            None
        },
    })
}

/// Runs TypeScript for every `(spec, out)` at once, a process each.
fn run_typescript_all(runs: &[(PathBuf, PathBuf)]) -> Vec<Result<RunFiles, String>> {
    std::thread::scope(|scope| {
        let handles: Vec<_> = runs
            .iter()
            .map(|(spec, out)| scope.spawn(move || run_typescript(spec, out)))
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("a TypeScript run"))
            .collect()
    })
}

/// Rust's run of `spec` on `path`, a fresh file or a copy of a crashed one, or its error message.
fn run_rust(spec: &Value, path: &Path) -> Result<RunFiles, String> {
    let recorded = {
        let _turn = RUST_RUNS.lock();
        stage_harness::run_spec(spec, path)
    };
    let recorded = match recorded {
        Ok(recorded) => recorded,
        Err(Problem::NotYet(what) | Problem::Failed(what)) => return Err(what),
    };
    let dump = stage_storage::dump_database(path).map_err(|problem| format!("dump: {problem}"))?;
    Ok(RunFiles {
        requests: recorded.requests,
        commits: recorded.commits,
        events: recorded.events,
        dump: normalize_dump(&dump),
        stopped: spec["crash"]["stop"]
            .as_bool()
            .unwrap_or(false)
            .then_some(recorded.stopped),
    })
}

/// The first difference between TypeScript's run and Rust's, as the harness stage compares them.
fn run_difference(expected: &RunFiles, actual: &RunFiles) -> Option<String> {
    if let (Some(expected), Some(actual)) = (&expected.stopped, &actual.stopped)
        && pi_js::stringify(expected) != pi_js::stringify(actual)
    {
        return Some(format!(
            "stopped.json: TypeScript {}, Rust {}",
            pi_js::stringify(expected),
            pi_js::stringify(actual)
        ));
    }
    stage_harness::events_difference(&expected.events, &actual.events)
        .or_else(|| stage_harness::requests_difference(&expected.requests, &actual.requests))
        .or_else(|| stage_harness::lines_difference("commit", &expected.commits, &actual.commits))
        .or_else(|| {
            stage_storage::first_difference(&expected.dump, &actual.dump)
                .map(|difference| format!("dump: {difference}"))
        })
}

/// The difference between the reference and another run, where either may have failed.
fn outcome_difference(
    expected: &Result<RunFiles, String>,
    actual: &Result<RunFiles, String>,
) -> Option<String> {
    match (expected, actual) {
        (Ok(expected), Ok(actual)) => run_difference(expected, actual),
        // Rust's runner names the call that failed: `fork: <message>`.
        (Err(expected), Err(actual))
            if actual == expected || actual.ends_with(&format!(": {expected}")) =>
        {
            None
        }
        (Err(expected), Ok(_)) => Some(format!("TypeScript failed ({expected}), this run did not")),
        (Ok(_), Err(actual)) => Some(format!("failed: {actual}")),
        (Err(expected), Err(actual)) => {
            Some(format!("failed with {actual}, TypeScript with {expected}"))
        }
    }
}

/// How many assistant messages the crashed file stores: the responses the resumed run need not serve again.
fn stored_answers(dump: &Value) -> usize {
    dump["tables"]["entries"]["rows"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| {
            row["record"]["$json"]["model"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|message| message["role"] == "assistant")
        })
        .count()
}

/// The scenario a new process runs on `database` after the crash `stopped` describes (module docs).
fn resume_spec(spec: &Value, stopped: &Value, answers: usize, database: &Path) -> Value {
    let steps: Vec<Value> = spec["steps"].as_array().cloned().unwrap_or_default();
    let ran = stopped["step"]
        .as_u64()
        .map_or(0, |step| step as usize + 1)
        .min(steps.len());
    let mut responses: Vec<Value> = spec["responses"].as_array().cloned().unwrap_or_default();
    for step in &steps[..ran] {
        if let Some(more) = step["respond"].as_array() {
            responses.extend(more.iter().cloned());
        }
    }
    let responses: Vec<Value> = responses.into_iter().skip(answers).collect();
    let mut named: Vec<&str> = Vec::new();
    let mut rest = Vec::new();
    for step in &steps[ran..] {
        if let Some(name) = step["wait"].as_str()
            && !named.contains(&name)
        {
            continue;
        }
        if let Some(name) = step["as"].as_str() {
            named.push(name);
        }
        rest.push(step.clone());
    }
    let mut resumed = spec.clone();
    let object = resumed.as_object_mut().expect("a scenario is an object");
    object.remove("crash");
    object.insert("clock".into(), json!({ "start": stopped["now"] }));
    object.insert("responses".into(), Value::Array(responses));
    object.insert("steps".into(), Value::Array(rest));
    object.insert("database".into(), json!(database.to_string_lossy()));
    resumed
}

/// Writes a Rust run's files into `out`, as TypeScript's runner writes them, to compare by hand (`PI_CRASH_OUT`).
fn write_run(out: &Path, run: &Result<RunFiles, String>) {
    std::fs::create_dir_all(out).expect("the run's directory");
    let run = match run {
        Ok(run) => run,
        Err(error) => {
            std::fs::write(out.join("error.txt"), error).expect("write error.txt");
            return;
        }
    };
    let lines = |values: &[Value]| -> String {
        values
            .iter()
            .map(|value| format!("{}\n", pi_js::stringify(value)))
            .collect()
    };
    let write =
        |file: &str, text: String| std::fs::write(out.join(file), text).expect("write a run file");
    write("requests.jsonl", lines(&run.requests));
    write("commits.jsonl", lines(&run.commits));
    write("events.jsonl", lines(&run.events));
    write(
        "dump.json",
        format!("{}\n", pi_js::stringify_pretty(&run.dump, 1)),
    );
    if let Some(stopped) = &run.stopped {
        write("stopped.json", format!("{}\n", pi_js::stringify(stopped)));
    }
}

fn write_json(path: &Path, value: &Value) {
    std::fs::write(path, pi_js::stringify(value)).expect("write a scenario file");
}

/// Crash points where Rust's resume, or Rust's run until the crash, orders the work of two tasks that run at the same
/// time differently from TypeScript: the same requests, but commits and published events in another order, and so
/// other ids and live document values. Rust's SQLite answers from a thread of its own, where TypeScript's answers
/// synchronously, which fix task fix-durable-sqlite-storage-2 changes. They run in the ignored `*_ordering` tests.
const ORDERING: &[(&str, &[usize])] = &[
    // The compaction and the turn's generation; Rust mints one id more before the crash.
    ("compaction-threshold", &[10]),
    // The recovered compaction and the turn the resume submits.
    ("compaction-then-turn", &[6, 7]),
    // The root's recovered generation and the fork's turn.
    ("fork", &[6, 7]),
    // The parallel tool calls the resume recovers.
    ("parallel-tools", &[7, 8]),
];

/// The crash points of `name` that wait for fix-durable-sqlite-storage-2 (`ORDERING`).
fn ordering_points(name: &str) -> &'static [usize] {
    ORDERING
        .iter()
        .find(|(scenario, _)| *scenario == name)
        .map_or(&[], |(_, points)| points)
}

/// The check of every crash point of one scenario but the ones `ORDERING` lists (module docs).
fn crash_scenario(name: &str) {
    crash_points(name, name, |n| !ordering_points(name).contains(&n));
}

/// The check of the crash points of one scenario that `ORDERING` lists.
fn crash_scenario_ordering(name: &str) {
    crash_points(name, &format!("{name}-ordering"), |n| {
        ordering_points(name).contains(&n)
    });
}

/// The check of the crash points of one scenario that `include` takes (module docs). `PI_CRASH_OUT` keeps the files
/// in `<PI_CRASH_OUT>/<label>/`.
fn crash_points(name: &str, label: &str, include: impl Fn(usize) -> bool) {
    let spec = read_json(&scenarios_dir().join(format!("{name}.json"))).expect("the scenario");
    assert!(spec.get("crash").is_none(), "{name} has a crash of its own");
    let commits = read_lines(
        &scenarios_dir()
            .join("expected")
            .join(name)
            .join("commits.jsonl"),
    )
    .expect("the recorded commits")
    .len();
    let temp = tempfile::tempdir().expect("tempdir");
    let kept = std::env::var_os("PI_CRASH_OUT").map(|out| PathBuf::from(out).join(label));
    if let Some(kept) = &kept {
        let _ = std::fs::remove_dir_all(kept);
    }
    let dir = kept.as_deref().unwrap_or(temp.path());
    let points: Vec<usize> = (1..=commits).filter(|&n| include(n)).collect();
    let at = |n: usize, file: &str| dir.join(n.to_string()).join(file);

    // The runs until the crash.
    for &n in &points {
        std::fs::create_dir_all(dir.join(n.to_string())).expect("mkdir");
        let mut writer = spec.clone();
        writer["crash"] = json!({ "afterCommit": n, "stop": true });
        write_json(&at(n, "writer.json"), &writer);
    }
    let writes: Vec<(PathBuf, PathBuf)> = points
        .iter()
        .map(|&n| (at(n, "writer.json"), at(n, "ts-writer")))
        .collect();
    let ts_writers = run_typescript_all(&writes);
    let rust_writers: Vec<Result<RunFiles, String>> = points
        .iter()
        .map(|&n| {
            let writer = read_json(&at(n, "writer.json")).expect("the writer scenario");
            let run = run_rust(&writer, &at(n, "rust-writer.sqlite"));
            if kept.is_some() {
                write_run(&at(n, "rust-writer"), &run);
            }
            run
        })
        .collect();

    // The resumed runs.
    let mut differences = Vec::new();
    let mut resumes = Vec::new();
    for ((&n, ts_writer), rust_writer) in points.iter().zip(&ts_writers).zip(&rust_writers) {
        let ts_writer = match ts_writer {
            Ok(run) => run,
            Err(error) => {
                panic!("{name}, crash after commit {n}: TypeScript failed until the crash: {error}")
            }
        };
        let difference = match rust_writer {
            Ok(rust_writer) => run_difference(ts_writer, rust_writer),
            Err(error) => Some(format!("failed: {error}")),
        };
        if let Some(difference) = difference {
            differences.push(format!(
                "crash after commit {n}, until the crash: {difference}"
            ));
        }
        let stopped = ts_writer.stopped.clone().expect("stopped.json");
        let answers = stored_answers(&ts_writer.dump);
        let ts_file = at(n, "ts-writer").join("durable.sqlite");
        write_json(
            &at(n, "ts-resume.json"),
            &resume_spec(&spec, &stopped, answers, &ts_file),
        );
        resumes.push((at(n, "ts-resume.json"), at(n, "ts-ts")));
        if rust_writer.is_ok() {
            let rust_file = at(n, "rust-writer.sqlite");
            write_json(
                &at(n, "rust-resume.json"),
                &resume_spec(&spec, &stopped, answers, &rust_file),
            );
            resumes.push((at(n, "rust-resume.json"), at(n, "rust-ts")));
        }
    }
    let typescript = run_typescript_all(&resumes);
    let mut typescript = resumes.iter().map(|(_, out)| out.clone()).zip(typescript);
    let mut next_typescript = |out: PathBuf| {
        let (ran, run) = typescript.next().expect("a TypeScript resume");
        assert_eq!(ran, out);
        run
    };
    for (&n, rust_writer) in points.iter().zip(&rust_writers) {
        let reference = next_typescript(at(n, "ts-ts"));
        // TypeScript writes, Rust resumes.
        let resume = read_json(&at(n, "ts-resume.json")).expect("the resume scenario");
        let copy = at(n, "ts-rust.sqlite");
        stage_harness::copy_database(&at(n, "ts-writer").join("durable.sqlite"), &copy)
            .expect("copy TypeScript's file");
        let rust = run_rust(&resume, &copy);
        if kept.is_some() {
            write_run(&at(n, "ts-rust"), &rust);
        }
        if let Some(difference) = outcome_difference(&reference, &rust) {
            differences.push(format!(
                "crash after commit {n}, TypeScript writes, Rust resumes: {difference}"
            ));
        }
        // Rust writes, TypeScript resumes.
        if rust_writer.is_ok() {
            let typescript = next_typescript(at(n, "rust-ts"));
            if let Some(difference) = outcome_difference(&reference, &typescript) {
                differences.push(format!(
                    "crash after commit {n}, Rust writes, TypeScript resumes: {difference}"
                ));
            }
        }
    }
    if !differences.is_empty() {
        let shown: Vec<&str> = differences
            .iter()
            .take(MAX_REPORTED)
            .map(String::as_str)
            .collect();
        panic!(
            "{name}: {} differences in {} crash points:\n{}",
            differences.len(),
            points.len(),
            shown.join("\n")
        );
    }
}

/// One test per scenario without a crash of its own.
macro_rules! crash_tests {
    ($($test:ident => $name:literal,)*) => {
        $(
            #[test]
            fn $test() {
                crash_scenario($name);
            }
        )*

        /// The scenarios the tests above cover.
        const COVERED: &[&str] = &[$($name),*];
    };
}

crash_tests! {
    abort_while_tool_sleeps => "abort-while-tool-sleeps",
    codemode_journal => "codemode-journal",
    codemode_script => "codemode-script",
    compaction_then_turn => "compaction-then-turn",
    compaction_threshold => "compaction-threshold",
    follow_up_while_busy => "follow-up-while-busy",
    fork => "fork",
    length_stop => "length-stop",
    long_text_stream => "long-text-stream",
    model_error_retry => "model-error-retry",
    model_error => "model-error",
    nested_tools_deep => "nested-tools-deep",
    nested_tools_parallel => "nested-tools-parallel",
    nested_tools => "nested-tools",
    no_responses => "no-responses",
    parallel_tools => "parallel-tools",
    plain_turn => "plain-turn",
    reset_handoff => "reset-handoff",
    respond_after_empty => "respond-after-empty",
    sequential_tools => "sequential-tools",
    steer_while_busy => "steer-while-busy",
    structured_output => "structured-output",
    system_prompt_section => "system-prompt-section",
    thinking_and_text => "thinking-and-text",
    tool_call => "tool-call",
    tool_handoff => "tool-handoff",
    tool_invalid_arguments => "tool-invalid-arguments",
    tool_output_details => "tool-output-details",
    tool_rounds => "tool-rounds",
    tool_signal_timeout => "tool-signal-timeout",
    tool_signal => "tool-signal",
    tool_sleep => "tool-sleep",
    tool_terminate => "tool-terminate",
    tool_throws => "tool-throws",
    tool_unknown => "tool-unknown",
    two_turns => "two-turns",
    write_submission => "write-submission",
}

/// nested-tools-park's own harness check differs from TypeScript in the order of its parallel nested calls' commits
/// (`ORDERING`), so its crash points do too.
#[test]
#[ignore = "waits for fix-durable-sqlite-storage-2: nested-tools-park"]
fn nested_tools_park() {
    crash_scenario("nested-tools-park");
}

#[test]
#[ignore = "waits for fix-durable-sqlite-storage-2: compaction-threshold crash point 10"]
fn compaction_threshold_ordering() {
    crash_scenario_ordering("compaction-threshold");
}

#[test]
#[ignore = "waits for fix-durable-sqlite-storage-2: compaction-then-turn crash points 6 and 7"]
fn compaction_then_turn_ordering() {
    crash_scenario_ordering("compaction-then-turn");
}

#[test]
#[ignore = "waits for fix-durable-sqlite-storage-2: fork crash points 6 and 7"]
fn fork_ordering() {
    crash_scenario_ordering("fork");
}

#[test]
#[ignore = "waits for fix-durable-sqlite-storage-2: parallel-tools crash points 7 and 8"]
fn parallel_tools_ordering() {
    crash_scenario_ordering("parallel-tools");
}

/// Every scenario without a crash of its own has a test above, so a new scenario is not left out.
#[test]
fn every_scenario_has_a_test() {
    let mut missing = Vec::new();
    for entry in std::fs::read_dir(scenarios_dir()).expect("the scenarios directory") {
        let file = entry
            .expect("a directory entry")
            .file_name()
            .into_string()
            .expect("a UTF-8 name");
        let Some(name) = file.strip_suffix(".json") else {
            continue;
        };
        let spec = read_json(&scenarios_dir().join(&file)).expect("a scenario");
        if spec.get("crash").is_none() && !COVERED.contains(&name) && name != "nested-tools-park" {
            missing.push(name.to_owned());
        }
    }
    missing.sort();
    assert!(
        missing.is_empty(),
        "scenarios without a crash test: {missing:?}"
    );
}
