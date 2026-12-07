//! A code mode run started in TypeScript resumes in Rust from its journal (PLAN.md, phase 4).
//!
//! For a code mode scenario of `fixtures/scenarios/` and every crash point N inside its code mode call (from the batch
//! that creates `pi.codemode.run` to the one that appends the call's tool result, as TypeScript's recording orders
//! them), TypeScript runs the scenario on the oracle build and stops after batch N, leaving its SQLite file
//! (`crash.stop` of oracle/run-scenario.mjs). Then a new process reopens a copy of that file and finishes the
//! conversation (the scenario's `database` field), once in TypeScript and once in Rust through the scenario runner
//! of `pi_durable_scenarios` (`stage_harness::check`). Both start as new processes do: the clock at the stopped run's,
//! a fresh random generator, the faux responses the stopped run did not take. Rust's requests, commits, events and
//! dump must equal TypeScript's.
//!
//! Replay only works on a VM with the same fingerprint as the one that started the script, so each crash point first
//! asserts that the fingerprint TypeScript recorded in `pi.codemode.run` equals the one Rust's sandbox reports.

use pi_spawn::Command;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use pi_codemode::types::CodemodeRunOptions;
use pi_durable::codemode::codemode::CodemodeSandboxStart;
use serde_json::{Value, json};

use crate::{Outcome, scenarios, stage_harness};

/// The scenario runner replaces process-wide JavaScript globals for a Rust run, so Rust runs take turns, the ones of
/// tests/diff/crash.rs too.
pub(crate) static RUST_RUNS: Mutex<()> = Mutex::new(());

/// How many crash points run their TypeScript processes at once.
const PARALLEL_NODE_RUNS: usize = 8;

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn scenarios_dir() -> PathBuf {
    workspace().join("fixtures/scenarios")
}

/// The upstream build at the pin, which `scripts/oracle-build.sh` makes.
fn oracle_cache() -> PathBuf {
    let cache = pi_oracle::Oracle::shared().cache().to_owned();
    assert!(
        cache.join(".built").exists(),
        "upstream build missing at {}: run scripts/oracle-build.sh",
        cache.display()
    );
    cache
}

fn read_json(path: &Path) -> Value {
    let text =
        std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn read_lines(path: &Path) -> Vec<Value> {
    let text =
        std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|error| panic!("{error}")))
        .collect()
}

/// Runs `spec` on TypeScript as `<dir>/<name>.json`, into `<dir>/expected/<name>/`, where `scenarios::load` finds it.
fn run_typescript(cache: &Path, dir: &Path, name: &str, spec: &Value) -> Result<PathBuf, String> {
    let file = dir.join(format!("{name}.json"));
    std::fs::write(&file, pi_js::stringify(spec)).map_err(|error| error.to_string())?;
    let out = dir.join("expected").join(name);
    let output = Command::new("node")
        .arg(workspace().join("oracle/run-scenario.mjs"))
        .arg(cache)
        .arg(&file)
        .arg(&out)
        .output_blocking()
        .map_err(|error| format!("node: {error}; run the tests in the dev shell"))?;
    if !output.status.success() {
        return Err(format!(
            "TypeScript run {name} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(out)
}

/// The fingerprint Rust's scenario sandbox reports for a VM, before the script runs.
fn rust_fingerprint() -> String {
    let _turn = RUST_RUNS.lock();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    runtime.block_on(async {
        let sandbox = stage_harness::codemode_sandbox().expect("codemode sandbox");
        let fingerprint = Arc::new(Mutex::new(None));
        let started = fingerprint.clone();
        let run = CodemodeSandboxStart::start(
            &sandbox,
            "return 1",
            CodemodeRunOptions {
                started_at: 1_767_225_600_000.0,
                seed: 1,
                tools: None,
                globals: None,
                store: None,
                signal: None,
                timeout_ms: None,
                on_started: Some(Box::new(move |value| *started.lock() = Some(value))),
                on_call: Box::new(|_| {}),
                on_idle: None,
            },
        )
        .expect("start");
        let result = run.result().await;
        assert!(result.ok(), "the probe script failed: {result:?}");
        let value = fingerprint.lock().take();
        value.expect("the VM reported no fingerprint")
    })
}

/// The revisions of the documents of `kind` in a dump, as `(kind, content)` pairs of `document_revisions`.
fn revisions<'a>(dump: &'a Value, kind: &str) -> Vec<(&'a str, &'a Value)> {
    let ids: Vec<&Value> = rows(dump, "documents")
        .filter(|row| row["kind"] == kind)
        .map(|row| &row["id"])
        .collect();
    rows(dump, "document_revisions")
        .filter(|row| ids.contains(&&row["document_id"]))
        .map(|row| {
            (
                row["kind"].as_str().unwrap_or_default(),
                &row["content"]["$json"],
            )
        })
        .collect()
}

fn rows<'a>(dump: &'a Value, table: &str) -> impl Iterator<Item = &'a Value> {
    dump["tables"][table]["rows"]
        .as_array()
        .into_iter()
        .flatten()
}

/// The VM fingerprint recorded in `pi.codemode.run`: set in the base value or by a later `s` op.
fn recorded_fingerprint(dump: &Value) -> Option<String> {
    let mut found = None;
    for (kind, content) in revisions(dump, "pi.codemode.run") {
        if kind == "base" {
            if let Some(value) = content["start"]["fingerprint"].as_str() {
                found = Some(value.to_owned());
            }
            continue;
        }
        for op in content.as_array().into_iter().flatten() {
            if op[0] == "s" && op[1] == json!(["start", "fingerprint"]) {
                found = op[2].as_str().map(str::to_owned);
            }
        }
    }
    found
}

/// Whether `pi.codemode.journal` holds an entry: in its base value or added by a splice on `entries`.
fn journal_has_entries(dump: &Value) -> bool {
    revisions(dump, "pi.codemode.journal")
        .into_iter()
        .any(|(kind, content)| {
            if kind == "base" {
                return content["entries"]
                    .as_array()
                    .is_some_and(|entries| !entries.is_empty());
            }
            content.as_array().into_iter().flatten().any(|op| {
                op[0] == "p"
                    && op[1] == json!(["entries"])
                    && op[4].as_array().is_some_and(|items| !items.is_empty())
            })
        })
}

/// The text of the code mode call's tool result in a dump, if it has one.
fn codemode_result(dump: &Value) -> Option<String> {
    rows(dump, "entries").find_map(|row| {
        let record = &row["record"]["$json"];
        let message = &record["model"][0];
        if record["kind"] != "pi.tool-result" || message["toolName"] != "codemode" {
            return None;
        }
        let texts: Vec<&str> = message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect();
        Some(texts.join(""))
    })
}

/// The 1-based batch numbers inside the code mode call in a recorded `commits.jsonl`: from the batch that creates
/// `pi.codemode.run` to the one that appends the call's tool result. Until that batch the turn's next request has not
/// been made, so every faux response after the ones the stopped run took is still to come.
fn crash_window(commits: &[Value]) -> (usize, usize) {
    let writes = |commit: &Value| commit["writes"].as_array().cloned().unwrap_or_default();
    let first = commits
        .iter()
        .position(|commit| {
            writes(commit).iter().any(|write| {
                write["type"] == "document.create" && write["record"]["kind"] == "pi.codemode.run"
            })
        })
        .expect("the recorded run creates pi.codemode.run");
    let last = commits
        .iter()
        .position(|commit| {
            writes(commit).iter().any(|write| {
                write["type"] == "entry"
                    && write["value"]["kind"] == "pi.tool-result"
                    && write["value"]["model"][0]["toolName"] == "codemode"
            })
        })
        .expect("the recorded run appends the code mode result");
    (first + 1, last + 1)
}

/// TypeScript's side of one crash point: the run stopped after batch `after`, and a new process's resume of it.
struct CrashPoint {
    after: usize,
    /// The fingerprint the stopped run recorded, if it got that far.
    fingerprint: Option<String>,
    /// Whether the stopped run's journal had an entry, so the resume replays one.
    journaled: bool,
    /// The resume's name in the work directory, for `scenarios::load`.
    resume: String,
    /// The code mode call's result after TypeScript's resume.
    result: Option<String>,
}

fn typescript_crash_point(
    cache: &Path,
    work: &Path,
    base: &str,
    spec: &Value,
    after: usize,
) -> Result<CrashPoint, String> {
    let mut stop = spec.clone();
    stop["crash"] = json!({ "afterCommit": after, "stop": true });
    let stopped = run_typescript(cache, work, &format!("{base}-stop-{after}"), &stop)?;
    let stopped_dump = read_json(&stopped.join("dump.json"));
    let taken = read_lines(&stopped.join("requests.jsonl")).len();
    let now = read_json(&stopped.join("stopped.json"))["now"].clone();

    let mut resume = spec.clone();
    let object = resume.as_object_mut().expect("the scenario is an object");
    object.remove("crash");
    let responses: Vec<Value> = spec["responses"]
        .as_array()
        .map(|responses| responses.iter().skip(taken).cloned().collect())
        .unwrap_or_default();
    object.insert("responses".into(), Value::Array(responses));
    object.insert("steps".into(), json!([{ "idle": true }]));
    object.insert("clock".into(), json!({ "start": now }));
    object.insert(
        "database".into(),
        json!(stopped.join("durable.sqlite").to_string_lossy()),
    );
    let name = format!("{base}-resume-{after}");
    let resumed = run_typescript(cache, work, &name, &resume)?;
    Ok(CrashPoint {
        after,
        fingerprint: recorded_fingerprint(&stopped_dump),
        journaled: journal_has_entries(&stopped_dump),
        resume: name,
        result: codemode_result(&read_json(&resumed.join("dump.json"))),
    })
}

/// Runs every crash point of scenario `base` as the module header says, and fails with every point that differs. With
/// `same_result`, every nested call of the script is replay-safe, so TypeScript's resume must also end the code mode
/// call with the result of the uninterrupted recording.
fn resumes_in_rust_after_every_commit(base: &str, same_result: bool) {
    let cache = oracle_cache();
    let spec = read_json(&scenarios_dir().join(format!("{base}.json")));
    let recorded = read_lines(
        &scenarios_dir()
            .join("expected")
            .join(base)
            .join("commits.jsonl"),
    );
    let (first, last) = crash_window(&recorded);
    let uninterrupted = codemode_result(&read_json(
        &scenarios_dir()
            .join("expected")
            .join(base)
            .join("dump.json"),
    ))
    .expect("the recorded run has a code mode result");
    let fingerprint = rust_fingerprint();
    let work = tempfile::tempdir().expect("tempdir");

    let points: Vec<usize> = (first..=last).collect();
    let mut typescript = Vec::new();
    for chunk in points.chunks(PARALLEL_NODE_RUNS) {
        std::thread::scope(|scope| {
            let handles: Vec<_> = chunk
                .iter()
                .map(|&after| {
                    let (cache, work, spec) = (&cache, work.path(), &spec);
                    scope.spawn(move || typescript_crash_point(cache, work, base, spec, after))
                })
                .collect();
            for handle in handles {
                typescript.push(handle.join().expect("TypeScript crash point"));
            }
        });
    }

    let mut failures = Vec::new();
    let (mut fingerprinted, mut replayed) = (0, 0);
    for (after, point) in points.iter().zip(typescript) {
        let point = match point {
            Ok(point) => point,
            Err(problem) => {
                failures.push(format!("after batch {after}: {problem}"));
                continue;
            }
        };
        // The precondition: the VM that resumes is the one the script started on.
        if let Some(recorded) = &point.fingerprint {
            fingerprinted += 1;
            if *recorded != fingerprint {
                failures.push(format!(
                    "after batch {}: TypeScript's VM fingerprint {recorded:?} differs from Rust's {fingerprint:?}",
                    point.after
                ));
                continue;
            }
        }
        if point.journaled {
            replayed += 1;
        }
        match &point.result {
            None => failures.push(format!(
                "after batch {}: TypeScript's resume has no code mode result",
                point.after
            )),
            Some(text)
                if text.starts_with("The script cannot resume")
                    || text.starts_with("The script took a different path") =>
            {
                failures.push(format!(
                    "after batch {}: TypeScript's resume did not replay: {text}",
                    point.after
                ));
            }
            Some(text) if same_result && *text != uninterrupted => failures.push(format!(
                "after batch {}: TypeScript's resume ended with {text:?}, the uninterrupted run with {uninterrupted:?}",
                point.after
            )),
            Some(_) => {}
        }
        let scenario = match scenarios::load(work.path(), &point.resume) {
            Ok(scenario) => scenario,
            Err(problem) => {
                failures.push(format!("after batch {}: {problem}", point.after));
                continue;
            }
        };
        let outcome = {
            let _turn = RUST_RUNS.lock();
            stage_harness::check(&scenario)
        };
        match outcome {
            Outcome::Ok => {}
            Outcome::NotYet(what) | Outcome::Differs(what) | Outcome::Failed(what) => {
                failures.push(format!(
                    "after batch {}: Rust's resume differs: {what}",
                    point.after
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} crash points of {base} failed:\n{}",
        failures.len(),
        points.len(),
        failures.join("\n")
    );
    assert!(
        fingerprinted > 0,
        "no crash point of {base} had a recorded fingerprint"
    );
    assert!(
        replayed > 0,
        "no crash point of {base} had a journal entry to replay"
    );
}

#[test]
fn fingerprint_matches_typescript() {
    // The run's documents retire with its task, so the recorded dump no longer has them: run TypeScript up to the
    // batch after the one that creates the run, which records the fingerprint.
    let cache = oracle_cache();
    let spec = read_json(&scenarios_dir().join("codemode-script.json"));
    let recorded = read_lines(&scenarios_dir().join("expected/codemode-script/commits.jsonl"));
    let (first, _) = crash_window(&recorded);
    let work = tempfile::tempdir().expect("tempdir");
    let mut stop = spec;
    stop["crash"] = json!({ "afterCommit": first + 1, "stop": true });
    let stopped =
        run_typescript(&cache, work.path(), "fingerprint", &stop).expect("TypeScript run");
    let typescript = recorded_fingerprint(&read_json(&stopped.join("dump.json")))
        .expect("TypeScript recorded a fingerprint");
    assert_eq!(rust_fingerprint(), typescript);
}

#[test]
fn one_call_script_resumes_in_rust_after_every_commit() {
    // `read` is not replay-safe: a crash while it runs ends the script with its interruption.
    resumes_in_rust_after_every_commit("codemode-script", false);
}

#[test]
fn journaled_script_resumes_in_rust_after_every_commit() {
    resumes_in_rust_after_every_commit("codemode-journal", true);
}
