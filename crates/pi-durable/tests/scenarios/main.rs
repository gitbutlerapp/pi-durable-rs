//! End-to-end scenarios against TypeScript's recorded runs (RUNBOOK.md, "Score"; fixtures/scenarios/README.md).
//!
//! Every scenario in `fixtures/scenarios/` gets five checks:
//! - `fixture`: the scenario and its expected files parse, and each expected file is already in normal form.
//! - `provider` (`stage_provider.rs`): the Rust faux provider streams the recorded events for each recorded request.
//! - `storage` (`stage_storage.rs`): Rust storage applies the recorded commits to a fresh file and its dump equals
//!   `dump.json`.
//! - `harness` (`stage_harness.rs`): Rust runs the whole scenario; its requests, commits, events and dump equal.
//! - `harness-mt`: the `harness` check with the runner on a multi-threaded runtime (`stage_harness::Mode`). It is
//!   gated with its scenario's `harness` check: required when `harness` is, and protected when `harness` is, so a
//!   scenario that matches on one thread must match from several. `scripts/score.py` counts only `provider`, `storage`
//!   and `harness`, so the score and `protected.txt` stay as they were.
//!
//! A check that can't run yet or differs is reported and doesn't fail the target. Two things fail it: a check listed
//! in `fixtures/scenarios/protected.txt` that is not ok, and, when `PI_SCENARIOS_REQUIRE` names check kinds
//! (comma-separated, or `all`), a check of those kinds that is not ok. A `protected.txt` entry that names no
//! scenario's check and a `PI_SCENARIOS_REQUIRE` name that is no check kind fail it too, so a renamed scenario or a
//! misspelled kind can't drop a check from the gate.
//!
//! The output is libtest's, so `scripts/score.py` and `scripts/check-task.py` read it like any test target. A plain
//! argument filters scenarios by substring, `--list` lists the checks, other flags are ignored.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::Value;

// Public, as `load` and `Scenario`, for the differential tests that include this file (tests/diff/main.rs).
pub mod stage_harness;
pub mod stage_provider;
pub mod stage_storage;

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

/// One scenario: its file and TypeScript's recorded run, parsed.
pub struct Scenario {
    pub name: String,
    pub dir: PathBuf,
    /// `fixtures/scenarios/<name>.json`.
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
    /// The check can't run yet: what is missing, such as the task that fills it in.
    NotYet(String),
    /// Rust ran and its result differs from TypeScript's: the first difference.
    Differs(String),
    /// The check itself is broken, such as an expected file that does not parse.
    Failed(String),
}

impl Outcome {
    fn is_ok(&self) -> bool {
        matches!(self, Outcome::Ok)
    }
}

fn scenarios_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/scenarios")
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
            if pi_js::stringify(&value) != line {
                return Err(format!(
                    "{what} line {}: not in JSON.stringify form",
                    index + 1
                ));
            }
            Ok(value)
        })
        .collect()
}

/// Loads `<dir>/<name>.json` and TypeScript's run of it from `<dir>/expected/<name>/`.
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
    if format!("{}\n", pi_js::stringify_pretty(&dump, 1)) != dump_text {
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

/// Sorts what has no order of its own, as `normalizeDump` in oracle/run-scenario.mjs does: tables by name, and schema
/// rows and table rows by the bytes of their JSON text.
pub fn normalize_dump(dump: &Value) -> Value {
    fn sorted(rows: &Value) -> Value {
        let mut rows: Vec<Value> = rows.as_array().cloned().unwrap_or_default();
        rows.sort_by_cached_key(pi_js::stringify);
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

/// The check whose requirement and protection also hold for `kind`: `harness` for `harness-mt`, else `kind` itself.
fn gated_as(kind: &'static str) -> &'static str {
    match kind {
        "harness-mt" => "harness",
        kind => kind,
    }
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

/// `PI_SCENARIOS_REQUIRE`: the check kinds that must be ok, and a problem for each name in it that is no check kind.
fn required_kinds() -> (BTreeSet<&'static str>, Vec<String>) {
    let value = std::env::var("PI_SCENARIOS_REQUIRE").unwrap_or_default();
    let mut kinds = BTreeSet::new();
    let mut problems = Vec::new();
    for name in value
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        if name == "all" {
            kinds.extend(CHECKS);
        } else if let Some(kind) = CHECKS.iter().find(|kind| **kind == name) {
            kinds.insert(*kind);
        } else {
            problems.push(format!(
                "PI_SCENARIOS_REQUIRE: {name:?} is not a check kind (all, {})",
                CHECKS.join(", ")
            ));
        }
    }
    (kinds, problems)
}

fn protected_checks(dir: &Path) -> BTreeSet<String> {
    std::fs::read_to_string(dir.join("protected.txt"))
        .unwrap_or_default()
        .split_whitespace()
        .map(str::to_owned)
        .collect()
}

/// A problem for each protected check that names no scenario in the directory or no check kind, filters or not.
fn unknown_protected(protected: &BTreeSet<String>, scenarios: &[String]) -> Vec<String> {
    protected
        .iter()
        .filter(|id| {
            !id.split_once("::").is_some_and(|(name, kind)| {
                scenarios.iter().any(|scenario| scenario == name) && CHECKS.contains(&kind)
            })
        })
        .map(|id| format!("protected.txt: {id} names no scenario check"))
        .collect()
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

    let (required, mut failures) = required_kinds();
    let protected = protected_checks(&dir);
    failures.extend(unknown_protected(&protected, &all));
    // Problems of the gate itself fail the target without a test line of their own, so the scores count only checks.
    let (mut passed, mut failed, mut ignored) = (0, failures.len(), 0);
    println!("\nrunning {} tests", names.len() * CHECKS.len());
    for name in names {
        let loaded = load(&dir, name);
        for kind in CHECKS {
            let id = format!("{name}::{kind}");
            let outcome = match &loaded {
                Ok(scenario) => run_check(kind, scenario),
                Err(problem) => Outcome::Failed(problem.clone()),
            };
            let gate = format!("{name}::{}", gated_as(kind));
            let must = required.contains(kind)
                || required.contains(gated_as(kind))
                || protected.contains(&id)
                || protected.contains(&gate);
            let fails = match &outcome {
                Outcome::Ok => false,
                Outcome::NotYet(_) | Outcome::Differs(_) => must,
                Outcome::Failed(_) => true,
            };
            let line = match &outcome {
                Outcome::Ok => "ok".to_owned(),
                Outcome::NotYet(what) => format!("ignored, not yet: {}", what.replace('\n', " ")),
                Outcome::Differs(what) => format!("ignored, differs: {}", what.replace('\n', " ")),
                Outcome::Failed(what) => {
                    failures.push(format!("{id}: {what}"));
                    "FAILED".to_owned()
                }
            };
            if fails && !matches!(outcome, Outcome::Failed(_)) {
                let why = if protected.contains(&id) {
                    "protected"
                } else if protected.contains(&gate) {
                    "protected with its harness check"
                } else {
                    "required by PI_SCENARIOS_REQUIRE"
                };
                failures.push(format!("{id}: {why}, but {line}"));
                println!("test {id} ... FAILED");
            } else {
                println!("test {id} ... {line}");
            }
            if outcome.is_ok() {
                passed += 1;
            } else if fails {
                failed += 1;
            } else {
                ignored += 1;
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
        "\ntest result: {status}. {passed} passed; {failed} failed; {ignored} ignored; 0 measured; {filtered_out} filtered out\n"
    );
    if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
