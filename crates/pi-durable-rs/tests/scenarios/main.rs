//! End-to-end scenarios checked against recorded runs of the TypeScript pi-durable, so the Rust crate reads and writes
//! the same data. Each scenario is `fixtures/<name>.json` (`spec::Spec`) and the TypeScript runner's recording of its
//! run in `fixtures/expected/<name>/` (the `Recorded*` types of `spec`), which is never edited to match Rust.
//!
//! Every scenario in `tests/scenarios/fixtures/` gets five checks, and every check must pass:
//! - `fixture`: the scenario and its expected files parse, and each expected file is already in normal form.
//! - `provider` (`stage_provider.rs`): the Rust faux provider streams the recorded events for each recorded request.
//! - `storage` (`stage_storage.rs`): Rust storage applies the recorded commits to a fresh file and its dump equals
//!   `dump.json`.
//! - `harness` (`stage_harness.rs`): Rust runs the whole scenario; its requests, commits, events and dump equal.
//! - `harness-mt`: the `harness` check with the runner on a multi-threaded runtime (`stage_harness::Mode`).
//!
//! The output is libtest's. A plain argument filters scenarios by substring, `--list` lists the checks, other flags
//! are ignored.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::spec::{
    RecordedCommit, RecordedDump, RecordedEvent, RecordedMcpMessage, RecordedRequest, Spec,
};

mod spec;
mod stage_harness;
mod stage_provider;
mod stage_storage;

/// The check kinds, in the order each scenario runs them.
const CHECKS: [&str; 5] = ["fixture", "provider", "storage", "harness", "harness-mt"];

/// libtest flags that take a value as the next argument.
const FLAGS_WITH_VALUE: [&str; 6] = [
    "--test-threads",
    "--skip",
    "--format",
    "--color",
    "--logfile",
    "-Z",
];

/// One scenario: its file and its recorded run, parsed.
pub struct Scenario {
    pub name: String,
    pub dir: PathBuf,
    /// `crates/pi-durable-rs/tests/scenarios/fixtures/<name>.json`.
    pub spec: Spec,
    /// `expected/<name>/requests.jsonl`, one value per line.
    pub requests: Vec<Value>,
    /// `expected/<name>/commits.jsonl`, one value per line.
    pub commits: Vec<Value>,
    /// `expected/<name>/events.jsonl`, one value per line.
    pub events: Vec<Value>,
    /// `expected/<name>/dump.json`.
    pub dump: Value,
    /// `expected/<name>/mcp.jsonl`, one value per line, for a scenario with `mcp` servers; empty for the others.
    pub mcp: Vec<Value>,
}

/// What one check found.
pub enum Outcome {
    Ok,
    /// The scenario uses something the runner doesn't support: what it is.
    Unsupported(String),
    /// Rust ran and its result differs from the recorded run: the first difference.
    Differs(String),
    /// The check itself is broken, such as an expected file that does not parse.
    Failed(String),
}

fn scenarios_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/scenarios/fixtures")
}

/// Every `<name>.json` in the scenarios directory, by name.
fn scenario_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok())
                .filter_map(|entry| {
                    let name = entry.file_name().into_string().ok()?;
                    name.strip_suffix(".json").map(str::to_owned)
                })
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))
}

fn parse<T: DeserializeOwned>(text: &str, what: &str) -> Result<T, String> {
    serde_json::from_str(text).map_err(|error| format!("{what}: {error}"))
}

/// The lines of a JSON lines file. Every line ends with a newline and is exactly `JSON.stringify` of its value.
fn parse_lines(text: &str, what: &str) -> Result<Vec<Value>, String> {
    if !text.is_empty() && !text.ends_with('\n') {
        return Err(format!("{what}: no newline at the end"));
    }
    text.lines()
        .enumerate()
        .map(|(index, line)| {
            let value: Value = parse(line, &format!("{what} line {}", index + 1))?;
            if pi_durable_rs_js::stringify(&value) != line {
                return Err(format!(
                    "{what} line {}: not in JSON.stringify form",
                    index + 1
                ));
            }
            Ok(value)
        })
        .collect()
}

/// Loads `<dir>/<name>.json` and its recorded run from `<dir>/expected/<name>/`.
pub fn load(dir: &Path, name: &str) -> Result<Scenario, String> {
    let spec: Spec = parse(
        &read(&dir.join(format!("{name}.json")))?,
        &format!("{name}.json"),
    )?;
    let expected = dir.join("expected").join(name);
    let requests = parse_lines(&read(&expected.join("requests.jsonl"))?, "requests.jsonl")?;
    let commits = parse_lines(&read(&expected.join("commits.jsonl"))?, "commits.jsonl")?;
    let events = parse_lines(&read(&expected.join("events.jsonl"))?, "events.jsonl")?;
    let mcp = match &spec.mcp {
        None => Vec::new(),
        Some(_) => parse_lines(&read(&expected.join("mcp.jsonl"))?, "mcp.jsonl")?,
    };
    let dump_text = read(&expected.join("dump.json"))?;
    let dump: Value = parse(&dump_text, "dump.json")?;
    if format!("{}\n", pi_durable_rs_js::stringify_pretty(&dump, 1)) != dump_text {
        return Err("dump.json: not in JSON.stringify(dump, null, 1) form".into());
    }
    Ok(Scenario {
        name: name.to_owned(),
        dir: expected,
        spec,
        requests,
        commits,
        events,
        dump,
        mcp,
    })
}

/// Sorts what has no order of its own: tables by name, and schema rows and table rows by the bytes of their JSON
/// text.
pub fn normalize_dump(dump: &Value) -> Value {
    fn sorted(rows: &Value) -> Value {
        let mut rows: Vec<Value> = rows.as_array().cloned().unwrap_or_default();
        rows.sort_by_cached_key(pi_durable_rs_js::stringify);
        Value::Array(rows)
    }
    let mut tables: Vec<(String, Value)> = dump["tables"]
        .as_object()
        .map(|tables| {
            tables
                .iter()
                .map(|(name, table)| (name.clone(), table.clone()))
                .collect()
        })
        .unwrap_or_default();
    tables.sort_by(|a, b| a.0.cmp(&b.0));
    let tables = tables
        .into_iter()
        .map(|(name, table)| {
            let normal =
                serde_json::json!({ "columns": table["columns"], "rows": sorted(&table["rows"]) });
            (name, normal)
        })
        .collect::<serde_json::Map<_, _>>();
    serde_json::json!({ "userVersion": dump["userVersion"], "schema": sorted(&dump["schema"]), "tables": tables })
}

/// The fixture check: the files parsed (`load`) and have the `spec` types, the dump is normalized, and the files are
/// consistent with each other.
fn check_fixture(scenario: &Scenario) -> Outcome {
    match fixture_problem(scenario) {
        Ok(()) => Outcome::Ok,
        Err(problem) => Outcome::Failed(problem),
    }
}

/// The recorded lines as `T`.
fn typed<T: DeserializeOwned>(lines: &[Value], what: &str) -> Result<Vec<T>, String> {
    lines
        .iter()
        .enumerate()
        .map(|(index, line)| {
            serde_json::from_value(line.clone())
                .map_err(|error| format!("{what} line {}: {error}", index + 1))
        })
        .collect()
}

fn fixture_problem(scenario: &Scenario) -> Result<(), String> {
    let requests: Vec<RecordedRequest> = typed(&scenario.requests, "requests.jsonl")?;
    let commits: Vec<RecordedCommit> = typed(&scenario.commits, "commits.jsonl")?;
    let events: Vec<RecordedEvent> = typed(&scenario.events, "events.jsonl")?;
    let _: Vec<RecordedMcpMessage> = typed(&scenario.mcp, "mcp.jsonl")?;
    let dump: RecordedDump = serde_json::from_value(scenario.dump.clone())
        .map_err(|error| format!("dump.json: {error}"))?;
    if normalize_dump(&scenario.dump) != scenario.dump {
        return Err("dump.json is not normalized".into());
    }
    let incarnations = if scenario.spec.crash.is_some() { 2 } else { 1 };
    for (index, request) in requests.iter().enumerate() {
        if request.index != index as u64 {
            return Err(format!(
                "requests.jsonl line {}: index is not {index}",
                index + 1
            ));
        }
        if request.incarnation >= incarnations {
            return Err(format!(
                "requests.jsonl line {}: incarnation {} of {incarnations}",
                index + 1,
                request.incarnation
            ));
        }
        if request.released.as_ref().is_some_and(Vec::is_empty) {
            return Err(format!(
                "requests.jsonl line {}: released is empty rather than left out",
                index + 1
            ));
        }
    }
    let mut last_seq = 0;
    let mut last_call = 0;
    for (index, commit) in commits.iter().enumerate() {
        if commit.seq <= last_seq || commit.call < last_call || commit.writes.is_empty() {
            return Err(format!(
                "commits.jsonl line {}: seq or call out of order, or no writes",
                index + 1
            ));
        }
        (last_seq, last_call) = (commit.seq, commit.call);
    }
    // Every published commit was stored.
    let stored: BTreeSet<u64> = commits.iter().map(|commit| commit.seq).collect();
    for (index, event) in events.iter().enumerate() {
        match event {
            RecordedEvent::Commit { seq, .. } if !stored.contains(seq) => {
                return Err(format!(
                    "events.jsonl line {}: published a seq that was not stored",
                    index + 1
                ));
            }
            RecordedEvent::Crash { after_commit }
                if scenario
                    .spec
                    .crash
                    .as_ref()
                    .is_none_or(|crash| crash.after_commit as u64 != *after_commit) =>
            {
                return Err(format!(
                    "events.jsonl line {}: a crash after {after_commit} commits, not the scenario's",
                    index + 1
                ));
            }
            RecordedEvent::Commit { .. }
            | RecordedEvent::Live { .. }
            | RecordedEvent::Report { .. }
            | RecordedEvent::Signal { .. }
            | RecordedEvent::Crash { .. }
            | RecordedEvent::Reopen => {}
        }
    }
    if dump.tables.is_empty() || dump.schema.is_empty() {
        return Err("dump.json has no tables or no schema".into());
    }
    for (name, table) in &dump.tables {
        if table
            .rows
            .iter()
            .any(|row| !row.keys().eq(table.columns.iter()))
        {
            return Err(format!(
                "dump.json: a row of {name} does not have its columns in order"
            ));
        }
    }
    Ok(())
}

fn run_check(kind: &str, scenario: &Scenario) -> Outcome {
    match kind {
        "fixture" => check_fixture(scenario),
        "provider" => stage_provider::check(scenario),
        "storage" => stage_storage::check(scenario),
        "harness" => stage_harness::check(scenario),
        "harness-mt" => stage_harness::check_multi_thread(scenario),
        _ => unreachable!("unknown check {kind}"),
    }
}

struct Args {
    filters: Vec<String>,
    list: bool,
}

fn parse_args() -> Args {
    let mut args = Args {
        filters: Vec::new(),
        list: false,
    };
    let mut rest = std::env::args().skip(1);
    while let Some(arg) = rest.next() {
        if arg == "--list" {
            args.list = true;
        } else if FLAGS_WITH_VALUE.contains(&arg.as_str()) {
            rest.next();
        } else if !arg.starts_with('-') {
            args.filters.push(arg);
        }
    }
    args
}

fn main() -> ExitCode {
    let args = parse_args();
    let dir = scenarios_dir();
    let all = scenario_names(&dir);
    let names: Vec<&String> = all
        .iter()
        .filter(|name| {
            args.filters.is_empty()
                || args
                    .filters
                    .iter()
                    .any(|filter| name.contains(filter.as_str()))
        })
        .collect();
    let filtered_out = (all.len() - names.len()) * CHECKS.len();

    if args.list {
        for name in &names {
            for kind in CHECKS {
                println!("{name}::{kind}: test");
            }
        }
        return ExitCode::SUCCESS;
    }

    let mut failures = Vec::new();
    let (mut passed, mut failed) = (0, 0);
    println!("\nrunning {} tests", names.len() * CHECKS.len());
    for name in names {
        let loaded = load(&dir, name);
        for kind in CHECKS {
            let id = format!("{name}::{kind}");
            let outcome = match &loaded {
                Ok(scenario) => run_check(kind, scenario),
                Err(problem) => Outcome::Failed(problem.clone()),
            };
            let problem = match &outcome {
                Outcome::Ok => None,
                Outcome::Unsupported(what) => Some(format!("unsupported: {what}")),
                Outcome::Differs(what) => Some(format!("differs: {what}")),
                Outcome::Failed(what) => Some(what.clone()),
            };
            match problem {
                None => {
                    passed += 1;
                    println!("test {id} ... ok");
                }
                Some(problem) => {
                    failed += 1;
                    failures.push(format!("{id}: {problem}"));
                    println!("test {id} ... FAILED");
                }
            }
        }
    }
    if !failures.is_empty() {
        println!("\nfailures:");
        for failure in &failures {
            println!("    {failure}");
        }
    }
    let status = if failed == 0 { "ok" } else { "FAILED" };
    println!(
        "\ntest result: {status}. {passed} passed; {failed} failed; 0 ignored; 0 measured; {filtered_out} filtered out\n"
    );
    if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
