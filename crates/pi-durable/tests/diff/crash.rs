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
//! Rust's run until the crash must equal TypeScript's (requests, commits, events, MCP messages, `stopped.json` and the
//! crashed file's dump), and both resumed runs must equal the reference: requests, commits, events, MCP messages and
//! dump, as the harness stage compares them. A resumed run connects to its MCP servers anew, so its `mcp.jsonl` shows
//! which MCP calls it makes again.
//!
//! The resumed run is a new process. Its clock starts at the crash's clock, its random generator at the scenario's
//! seed, and its faux provider is queued with the responses the uninterrupted run would still serve
//! (`unused_responses`). Those are the scenario's responses and those of the `respond` steps run so far, without the
//! ones that outputs the crashed file stores used up: a turn's stored assistant message, and the summary of a
//! compaction task that completed. A request made when the queue was empty used up none. A model request whose answer
//! the crash lost gets that answer again when the new process repeats it: a compaction does, and a generation that was
//! `running` at the crash does under `settings.retry`. A generation that ends as interrupted instead uses up the answer the uninterrupted run gave
//! that attempt, whether or not the crashed process made the request. In scenarios with compactions, the responses the
//! uninterrupted run served to summary requests go into `summaryResponses`, which a faux core of their own serves to
//! summary requests: the new process may make a compaction's request and a turn's in the other order, as when the
//! turn's repeated request waits out its retry backoff. The gates the crashed process opened are open from the start
//! (`released`). The resumed run's steps:
//! - `resume`: the host wakes the Harness it opened, which runs no recovered task before something resumes scheduling.
//! - The step that ran when the crash happened, if it is a `release` whose gate the crash left closed. Else, if that
//!   step waited for work (a `submit` that waits, `wait`, `compact`, `fork`, `idle`) and more steps follow, `idle`: the
//!   uninterrupted run started the next step once that work was done, and the new process recovers it.
//! - The steps after the one that ran when the crash happened, without `wait` steps on submissions of the crashed
//!   process.
//!
//! The reference is TypeScript's own crash and resume, not the uninterrupted run: a crash changes the stored data on
//! purpose (an interrupted tool's error, a failed task, a repeated request), and what matters is that both
//! implementations recover from the same file the same way.
//!
//! Rust's runs take turns with the other Rust runs of this binary (`codemode_journal::RUST_RUNS`): the scenario runner
//! replaces the process's clock, random generator and UUIDv7 generator for a run.
//!
//! A point where TypeScript's resume fails passes when Rust's fails with the same message. 1 of the 535 points does:
//! tool-signal after commit 7, where the `ask` tool was running at the crash. As a tool that is unsafe to replay, it
//! fails as interrupted when the new process recovers it, so the `signal` step finds no live tool task for the call,
//! in TypeScript too. A `signal` step without a live tool task lets the run go on and fires timers until there is one
//! (fixtures/scenarios/README.md), so at tool-signal's point 4 the new process's retry after its 2000 ms backoff
//! starts the tool before the signal goes out.
//!
//! `summaryResponses` relaxes no order of Rust's against TypeScript's: both resumed runs get the same queues, and their
//! requests and commits are compared with the reference in order. It covers an order that depends on time, the
//! turn's repeated request waiting out its retry backoff while a compaction asks for its summary, the kind of order
//! PORTING.md ("Deviations from upstream") leaves to scenarios' gates (fixtures/scenarios/README.md, "Gates").
//!
//! With `PI_CRASH_OUT` set, every run's files stay in `<PI_CRASH_OUT>/<scenario>/<N>/`.

use pi_spawn::Command;
use std::path::{Path, PathBuf};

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
    /// `mcp.jsonl`: the messages the MCP servers received, empty for a scenario without `mcp` servers.
    mcp: Vec<Value>,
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
        .output_blocking()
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
    let mcp = out.join("mcp.jsonl");
    Ok(RunFiles {
        requests: read_lines(&out.join("requests.jsonl"))?,
        commits: read_lines(&out.join("commits.jsonl"))?,
        events: read_lines(&out.join("events.jsonl"))?,
        mcp: if mcp.exists() {
            read_lines(&mcp)?
        } else {
            Vec::new()
        },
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
        mcp: recorded.mcp,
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
        .or_else(|| stage_harness::lines_difference("mcp message", &expected.mcp, &actual.mcp))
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

/// The responses a scenario's faux provider is queued with, in order: the scenario's, then each `respond` step's.
struct Queue {
    responses: Vec<Value>,
    /// How many responses each `respond` step added.
    respond_counts: Vec<usize>,
}

impl Queue {
    /// The queue once `steps` have run.
    fn new(spec: &Value, steps: &[Value]) -> Self {
        let mut responses: Vec<Value> = spec["responses"].as_array().cloned().unwrap_or_default();
        let mut respond_counts = Vec::new();
        for step in steps {
            if let Some(more) = step["respond"].as_array() {
                responses.extend(more.iter().cloned());
                respond_counts.push(more.len());
            }
        }
        Self {
            responses,
            respond_counts,
        }
    }

    /// For each request of `requests` that took a response, the index of that response and the request.
    ///
    /// The faux provider takes a request's response from the front of its queue when the request is made, so the
    /// requests took the queue's first responses in order, one each, except a request made when the queue was empty,
    /// which the faux provider answers with "No more faux responses queued". The queue then held the scenario's
    /// responses and those of the first `responded` `respond` steps.
    fn taken<'a>(&self, requests: &'a [Value]) -> Vec<(usize, &'a Value)> {
        let base = self.responses.len() - self.respond_counts.iter().sum::<usize>();
        let mut taken = Vec::new();
        for request in requests {
            let responded = request["responded"].as_u64().unwrap_or(0) as usize;
            let queued = base + self.respond_counts.iter().take(responded).sum::<usize>();
            if taken.len() < queued {
                taken.push((taken.len(), request));
            }
        }
        taken
    }
}

/// The fields of an assistant message that the stored message shares with the one the faux provider streamed: the
/// stored one also has `durationMs` and `thinkingLevel`.
fn answer_key(message: &Value) -> Value {
    json!([
        message["content"],
        message["stopReason"],
        message["errorMessage"],
        message["timestamp"],
    ])
}

/// The message of a request's last event, `done` or `error`: none for a request the crash cut short.
fn answer(request: &Value) -> Option<&Value> {
    let last = request["events"].as_array()?.last()?;
    match last["type"].as_str() {
        Some("done") => Some(&last["message"]),
        Some("error") => Some(&last["error"]),
        _ => None,
    }
}

/// The settings of a scenario that decide what the new process does with a generation the crash interrupted:
/// `settings.retry` and `settings.restartLimit`.
struct Recovery {
    retry_enabled: bool,
    max_retries: f64,
    restart_limit: f64,
}

/// What the new process does with a generation task the crashed file stores, as far as the faux provider's queue sees
/// it.
#[derive(Debug, PartialEq)]
enum Recovered {
    /// Not interrupted: it runs on as it would have, and makes its next request when the uninterrupted run did.
    Continues,
    /// Its request or poll was cut off and the new process makes it again as the next attempt.
    Repeats,
    /// Its request or poll was cut off and the new process ends the run without asking the model again.
    Ends,
}

impl Recovery {
    fn new(settings: &Value) -> Self {
        let restart_limit = match settings["restartLimit"].as_f64() {
            // `restartLimit` in `agent.ts` upstream: a number of restarts, 1 or more, rounded down.
            Some(limit) if limit >= 1.0 => limit.floor(),
            _ => pi_durable::DEFAULT_RESTART_LIMIT,
        };
        Self {
            retry_enabled: settings["retry"]["enabled"]
                .as_bool()
                .unwrap_or(pi_durable::DEFAULT_RETRY_POLICY.enabled),
            max_retries: settings["retry"]["maxRetries"]
                .as_f64()
                .unwrap_or(pi_durable::DEFAULT_RETRY_POLICY.max_retries),
            restart_limit,
        }
    }

    /// What the new process does with the generation task `record`, as upstream decides it:
    /// - The scheduler's `open` gives a task stored `running` `restarts + 1` (`scheduler.ts`); a task is cut off when
    ///   it has `restarts` once the new process opened the file.
    /// - A task whose abort was requested runs its abort handler instead of its phase, which ends it `aborted`.
    /// - The `request` and `poll` phases of a cut-off task end the run once `restarts` reached `restartLimit`
    ///   (`cutOffTooOften` and `endCutOff` in `generation.ts`), and else fail the attempt (`interrupted`), which the
    ///   next attempt repeats under `settings.retry` and which otherwise ends the run.
    fn recovers(&self, record: &Value) -> Recovered {
        let state = &record["state"];
        let checkpoint = &state["checkpoint"];
        let stored = record["restarts"].as_f64();
        let restarts = match state["status"].as_str() {
            Some("running") => Some(stored.unwrap_or(0.0) + 1.0),
            Some("terminal") => None,
            _ => stored,
        };
        let in_flight = checkpoint["phase"] == "request" || checkpoint["phase"] == "poll";
        let Some(restarts) = restarts.filter(|_| in_flight) else {
            return Recovered::Continues;
        };
        if record["abortRequested"] == true || restarts >= self.restart_limit {
            return Recovered::Ends;
        }
        let attempt = checkpoint["attempt"].as_f64().unwrap_or(1.0);
        if self.retry_enabled && attempt <= self.max_retries {
            Recovered::Repeats
        } else {
            Recovered::Ends
        }
    }
}

/// The indices of the responses of `queue` that the resumed run's faux provider is queued with, in order: those the
/// uninterrupted run would still serve after the writer's `requests`, and those the new process asks for again.
/// `summaries` are the responses the uninterrupted run served to summary requests.
///
/// A response a writer's request took is used up for good when the crashed file stores its output: a turn's assistant
/// message, or a compaction's summary, which a compaction task that completed stores. A response whose output the
/// crash lost comes before the ones no request took yet, when the new process repeats the request: a compaction
/// always does. A generation the crash cut off in its `request` or `poll` phase repeats the attempt only under
/// `settings.retry` (`Recovery::recovers`). When it ends instead, the uninterrupted run's answer to that attempt,
/// taken or not, is used up. A generation stored `pending` in its `request` phase was not cut off: it makes its
/// request in the new process as it would have in the uninterrupted run. This assumes that the generations one crash interrupts all repeat or all end, as they do
/// in every scenario, where one setting decides for all of them.
fn unused_responses(
    queue: &Queue,
    summaries: &[usize],
    requests: &[Value],
    dump: &Value,
    recovery: &Recovery,
) -> Vec<usize> {
    let mut stored_answers: Vec<Value> = dump["tables"]["entries"]["rows"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|row| {
            row["record"]["$json"]["model"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter(|message| message["role"] == "assistant")
        .map(|message| answer_key(&message))
        .collect();
    let tasks: Vec<&Value> = dump["tables"]["tasks"]["rows"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| &row["record"]["$json"])
        .collect();
    let mut completed_compactions = tasks
        .iter()
        .filter(|record| {
            record["kind"] == "pi.compaction"
                && record["state"]["status"] == "terminal"
                && record["state"]["outcome"]["status"] == "completed"
        })
        .count();
    // The attempts of the generations the crash interrupted that the new process ends instead of repeating.
    let mut ended = tasks
        .iter()
        .filter(|record| {
            record["kind"] == "pi.generation" && recovery.recovers(record) == Recovered::Ends
        })
        .count();
    let taken = queue.taken(requests);
    let mut unused = Vec::new();
    for &(index, request) in &taken {
        let repeated = if stage_harness::is_summary_request(&request["context"]) {
            if completed_compactions > 0 {
                completed_compactions -= 1;
                false
            } else {
                true
            }
        } else {
            let key = answer(request).map(answer_key);
            match stored_answers
                .iter()
                .position(|stored| Some(stored) == key.as_ref())
            {
                Some(stored) => {
                    stored_answers.remove(stored);
                    false
                }
                None if ended > 0 => {
                    ended -= 1;
                    false
                }
                None => true,
            }
        };
        if repeated {
            unused.push(index);
        }
    }
    for index in taken.len()..queue.responses.len() {
        // An ended attempt whose request the crash came before would have taken the next turn response.
        if ended > 0 && !summaries.contains(&index) {
            ended -= 1;
            continue;
        }
        unused.push(index);
    }
    unused
}

/// Whether a step waits for the work it started, or for other work, before the next step runs.
fn waits_for_work(step: &Value) -> bool {
    if step.get("submit").is_some() {
        return step["wait"] != json!(false);
    }
    // `{"wait": name}`; a submit step's `wait` is a flag.
    step["wait"].is_string()
        || ["compact", "fork", "idle"]
            .iter()
            .any(|kind| step.get(*kind).is_some())
}

/// The scenario a new process runs on `database` after the crash `stopped` describes, where the writer's run until
/// the crash is `writer` and the uninterrupted run made `recorded` requests (module docs).
fn resume_spec(
    spec: &Value,
    stopped: &Value,
    writer: &RunFiles,
    recorded: &[Value],
    database: &Path,
) -> Value {
    let steps: Vec<Value> = spec["steps"].as_array().cloned().unwrap_or_default();
    let crashed = stopped["step"]
        .as_u64()
        .and_then(|step| steps.get(step as usize));
    let ran = stopped["step"]
        .as_u64()
        .map_or(0, |step| step as usize + 1)
        .min(steps.len());
    let released: Vec<Value> = stopped["released"].as_array().cloned().unwrap_or_default();
    let queue = Queue::new(spec, &steps[..ran]);
    // The responses the uninterrupted run served to summary requests. A resumed run's faux provider answers summary
    // requests from them, as the new process may make a compaction's request and a turn's in another order.
    let summaries: Vec<usize> = Queue::new(spec, &steps)
        .taken(recorded)
        .into_iter()
        .filter(|(_, request)| stage_harness::is_summary_request(&request["context"]))
        .map(|(index, _)| index)
        .collect();
    let unused = unused_responses(
        &queue,
        &summaries,
        &writer.requests,
        &writer.dump,
        &Recovery::new(&spec["settings"]),
    );
    let (summary_responses, turn_responses): (Vec<usize>, Vec<usize>) = unused
        .into_iter()
        .partition(|index| summaries.contains(index));
    let values = |indices: Vec<usize>| -> Value {
        Value::Array(
            indices
                .into_iter()
                .map(|index| queue.responses[index].clone())
                .collect(),
        )
    };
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
    if let Some(crashed) = crashed {
        if let Some(gate) = crashed["release"].as_str()
            && !released.contains(&json!(gate))
        {
            // The crash came while the step waited for the run to go idle, before its gate opened.
            rest.insert(0, crashed.clone());
        } else if waits_for_work(crashed) && !rest.is_empty() {
            // The next step started once the crashed step's work was done; the new process waits for the work it
            // recovers instead.
            rest.insert(0, json!({ "idle": true }));
        }
    }
    // A host wakes a Harness it opens on a file with live tasks: it runs them only once something resumes scheduling.
    rest.insert(0, json!({ "resume": true }));
    let mut resumed = spec.clone();
    let object = resumed.as_object_mut().expect("a scenario is an object");
    object.remove("crash");
    if !released.is_empty() {
        object.insert("released".into(), Value::Array(released));
    }
    object.insert("clock".into(), json!({ "start": stopped["now"] }));
    object.insert("responses".into(), values(turn_responses));
    if !summaries.is_empty() {
        object.insert("summaryResponses".into(), values(summary_responses));
    }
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

/// The check of every crash point of one scenario (module docs). `PI_CRASH_OUT` keeps the files in
/// `<PI_CRASH_OUT>/<name>/`.
fn crash_scenario(name: &str) {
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
    let recorded = read_lines(
        &scenarios_dir()
            .join("expected")
            .join(name)
            .join("requests.jsonl"),
    )
    .expect("the recorded requests");
    let temp = tempfile::tempdir().expect("tempdir");
    let kept = std::env::var_os("PI_CRASH_OUT").map(|out| PathBuf::from(out).join(name));
    if let Some(kept) = &kept {
        let _ = std::fs::remove_dir_all(kept);
        std::fs::create_dir_all(kept).expect("the kept runs' directory");
    }
    // Absolute, as the resume scenarios' `database`: the runner resolves a relative one against the scenario file's
    // directory.
    let dir =
        std::fs::canonicalize(kept.as_deref().unwrap_or(temp.path())).expect("the runs' directory");
    let dir = dir.as_path();
    let points: Vec<usize> = (1..=commits).collect();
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
        let ts_file = at(n, "ts-writer").join("durable.sqlite");
        write_json(
            &at(n, "ts-resume.json"),
            &resume_spec(&spec, &stopped, ts_writer, &recorded, &ts_file),
        );
        resumes.push((at(n, "ts-resume.json"), at(n, "ts-ts")));
        if rust_writer.is_ok() {
            let rust_file = at(n, "rust-writer.sqlite");
            write_json(
                &at(n, "rust-resume.json"),
                &resume_spec(&spec, &stopped, ts_writer, &recorded, &rust_file),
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
    mcp_codemode => "mcp-codemode",
    mcp_tool_search => "mcp-tool-search",
    mcp_tools => "mcp-tools",
    model_error_retry => "model-error-retry",
    model_error => "model-error",
    nested_tools_deep => "nested-tools-deep",
    nested_tools_parallel => "nested-tools-parallel",
    nested_tools_park => "nested-tools-park",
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
        if spec.get("crash").is_none() && !COVERED.contains(&name) {
            missing.push(name.to_owned());
        }
    }
    missing.sort();
    assert!(
        missing.is_empty(),
        "scenarios without a crash test: {missing:?}"
    );
}

/// A crashed file's dump whose `tasks` table holds one generation task in its `request` phase.
fn dump_with_generation(status: &str, restarts: Option<u32>) -> Value {
    let mut record = json!({
        "kind": "pi.generation",
        "state": { "status": status, "checkpoint": { "phase": "request", "attempt": 1 } },
    });
    if let Some(restarts) = restarts {
        record["restarts"] = json!(restarts);
    }
    json!({ "tables": { "tasks": { "rows": [{ "record": { "$json": record } }] } } })
}

/// The responses a resumed run is queued with when the crash came before any request of a scenario with two
/// responses, and the crashed file holds one generation in its `request` phase.
fn unused_before_any_request(dump: &Value, settings: Value) -> Vec<usize> {
    let spec = json!({ "responses": ["first", "second"], "settings": settings });
    let queue = Queue::new(&spec, &[]);
    unused_responses(&queue, &[], &[], dump, &Recovery::new(&spec["settings"]))
}

/// A generation stored `pending` was not running at the crash, so the new process does not cut it off: it makes its
/// request, which takes the first response, also without a retry left.
#[test]
fn unused_responses_pending_generation_makes_its_request() {
    let dump = dump_with_generation("pending", None);
    let no_retry = json!({ "retry": { "enabled": false } });
    let record = &dump["tables"]["tasks"]["rows"][0]["record"]["$json"];
    assert_eq!(
        Recovery::new(&no_retry).recovers(record),
        Recovered::Continues
    );
    assert_eq!(unused_before_any_request(&dump, no_retry), vec![0, 1]);
}

/// A generation stored `running` in its `request` phase was cut off: without a retry left the new process ends its
/// run, and the answer the uninterrupted run gave that attempt is used up.
#[test]
fn unused_responses_running_generation_ends_without_retry() {
    let dump = dump_with_generation("running", None);
    assert_eq!(
        unused_before_any_request(&dump, json!({ "retry": { "enabled": false } })),
        vec![1]
    );
}

/// Under `settings.retry` the new process repeats the cut-off attempt, which takes the first response.
#[test]
fn unused_responses_running_generation_repeats_under_retry() {
    let dump = dump_with_generation("running", None);
    let record = &dump["tables"]["tasks"]["rows"][0]["record"]["$json"];
    assert_eq!(
        Recovery::new(&json!({})).recovers(record),
        Recovered::Repeats
    );
    assert_eq!(unused_before_any_request(&dump, json!({})), vec![0, 1]);
}

/// A task stored with `restarts` was cut off by an earlier crash and runs its phase as cut off, whatever its status;
/// at `restartLimit` restarts the generation ends its run even with a retry left.
#[test]
fn unused_responses_counts_stored_restarts() {
    let pending = dump_with_generation("pending", Some(1));
    let pending_record = &pending["tables"]["tasks"]["rows"][0]["record"]["$json"];
    assert_eq!(
        Recovery::new(&json!({ "retry": { "enabled": false } })).recovers(pending_record),
        Recovered::Ends
    );
    let running = dump_with_generation("running", Some(1));
    let running_record = &running["tables"]["tasks"]["rows"][0]["record"]["$json"];
    assert_eq!(
        Recovery::new(&json!({ "restartLimit": 2 })).recovers(running_record),
        Recovered::Ends
    );
    assert_eq!(
        Recovery::new(&json!({ "restartLimit": 3 })).recovers(running_record),
        Recovered::Repeats
    );
}
