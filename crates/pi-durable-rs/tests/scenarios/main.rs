//! End-to-end scenarios checked against recorded runs of the TypeScript pi-durable, so the Rust crate reads and writes
//! the same data. `fixtures/README.md` describes the files.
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

use serde_json::Value;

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
    pub spec: Value,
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

fn parse(text: &str, what: &str) -> Result<Value, String> {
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
            let value = parse(line, &format!("{what} line {}", index + 1))?;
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
    let spec = parse(
        &read(&dir.join(format!("{name}.json")))?,
        &format!("{name}.json"),
    )?;
    let expected = dir.join("expected").join(name);
    let requests = parse_lines(&read(&expected.join("requests.jsonl"))?, "requests.jsonl")?;
    let commits = parse_lines(&read(&expected.join("commits.jsonl"))?, "commits.jsonl")?;
    let events = parse_lines(&read(&expected.join("events.jsonl"))?, "events.jsonl")?;
    let mcp = if spec["mcp"].is_null() {
        Vec::new()
    } else {
        parse_lines(&read(&expected.join("mcp.jsonl"))?, "mcp.jsonl")?
    };
    let dump_text = read(&expected.join("dump.json"))?;
    let dump = parse(&dump_text, "dump.json")?;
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

/// The fixture check: the files parsed (`load`), the dump is normalized, and the files are consistent with each other.
fn check_fixture(scenario: &Scenario) -> Outcome {
    match fixture_problem(scenario) {
        None => Outcome::Ok,
        Some(problem) => Outcome::Failed(problem),
    }
}

fn fixture_problem(scenario: &Scenario) -> Option<String> {
    if !scenario.spec["description"].is_string() {
        return Some(format!("{}.json has no description", scenario.name));
    }
    if normalize_dump(&scenario.dump) != scenario.dump {
        return Some("dump.json is not normalized".into());
    }
    for (index, request) in scenario.requests.iter().enumerate() {
        if request["index"].as_u64() != Some(index as u64) || !request["events"].is_array() {
            return Some(format!(
                "requests.jsonl line {}: no index {index} or no events",
                index + 1
            ));
        }
    }
    let mut last_seq = 0;
    let mut last_call = 0;
    for (index, commit) in scenario.commits.iter().enumerate() {
        let (Some(seq), Some(call)) = (commit["seq"].as_u64(), commit["call"].as_u64()) else {
            return Some(format!("commits.jsonl line {}: no seq or call", index + 1));
        };
        let writes = commit["writes"].as_array().map_or(0, Vec::len);
        if seq <= last_seq || call < last_call || writes == 0 {
            return Some(format!(
                "commits.jsonl line {}: seq or call out of order, or no writes",
                index + 1
            ));
        }
        (last_seq, last_call) = (seq, call);
    }
    // Every published commit was stored.
    let stored: BTreeSet<u64> = scenario
        .commits
        .iter()
        .filter_map(|commit| commit["seq"].as_u64())
        .collect();
    for (index, event) in scenario.events.iter().enumerate() {
        let kind = event["type"].as_str().unwrap_or("");
        if !["commit", "live", "report", "signal", "crash", "reopen"].contains(&kind) {
            return Some(format!(
                "events.jsonl line {}: unknown type {kind:?}",
                index + 1
            ));
        }
        if kind == "commit"
            && !event["seq"]
                .as_u64()
                .is_some_and(|seq| stored.contains(&seq))
        {
            return Some(format!(
                "events.jsonl line {}: published a seq that was not stored",
                index + 1
            ));
        }
    }
    let Some(tables) = scenario.dump["tables"].as_object() else {
        return Some("dump.json has no tables".into());
    };
    if tables.is_empty() || !scenario.dump["schema"].is_array() {
        return Some("dump.json has no tables or no schema".into());
    }
    None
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
