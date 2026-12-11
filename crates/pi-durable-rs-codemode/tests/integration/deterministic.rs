//! `start()` runs a script deterministically with the caller answering its calls, so a durable host can replay it
//! after a restart. The tests run on the worker backend, in `deterministic_runs_worker`. One case checks the VM's own
//! reordering by handing the VM its results out of order directly.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use pi_durable_rs_codemode::CodemodeSandbox;
use pi_durable_rs_codemode::runtime::execution::CodemodeSandboxBase;
use pi_durable_rs_codemode::types::{
    CodemodeDeclaredGlobal, CodemodeDeclaredTool, CodemodeHostCall, CodemodeOutcome,
    CodemodeResult, CodemodeRun, CodemodeRunOptions, CodemodeSandboxBaseOptions,
    CodemodeSandboxOptions, False, True,
};
use pi_durable_rs_js::AbortSignal;
use serde_json::{Map, Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

const STARTED_AT: f64 = 1_768_471_200_000.0; // Date.UTC(2026, 0, 15, 10, 0, 0)

/// The first two `Math.random()` values with seed 0.
const PINNED_SEED_ZERO: [f64; 2] = [0.6711372530266764, 0.7258461452833667];

/// The first `Math.random()` with seed 1.
const PINNED_FIRST_RANDOM: f64 = 0.34227450605335275;

/// `BACKENDS.worker`.
fn create(options: CodemodeSandboxBaseOptions) -> CodemodeSandbox {
    CodemodeSandbox::new(CodemodeSandboxOptions {
        base: options,
        ..Default::default()
    })
    .unwrap()
}

type Answer = Arc<dyn Fn(&CodemodeHostCall) -> CodemodeOutcome + Send + Sync>;

struct Recorded {
    run: Arc<dyn CodemodeRun>,
    /// The task that answers the calls. A `deliver()` that fails panics the task, and `result()` and the drop of
    /// `Recorded` pass the panic on to the test.
    answering: Mutex<Option<JoinHandle<()>>>,
    calls: Arc<Mutex<Vec<CodemodeHostCall>>>,
    idles: Arc<Mutex<Vec<(u64, u64)>>>,
    events: Arc<Mutex<Vec<String>>>,
    fingerprint: Arc<Mutex<Option<String>>>,
}

impl Recorded {
    /// `await run.result`. Fails the test as soon as the answering task panics.
    async fn result(&self) -> CodemodeResult {
        let answering = self.answering.lock().unwrap().take();
        let Some(mut answering) = answering else {
            return self.run.result().await;
        };
        tokio::select! {
            biased;
            result = self.run.result() => {
                *self.answering.lock().unwrap() = Some(answering);
                self.check_answering();
                result
            }
            joined = &mut answering => {
                pass_on(joined);
                self.run.result().await
            }
        }
    }

    /// Pass on a panic of the answering task once it has ended.
    fn check_answering(&self) {
        let mut answering = self.answering.lock().unwrap();
        if answering.as_ref().is_some_and(JoinHandle::is_finished) {
            let joined = answering
                .take()
                .unwrap()
                .now_or_never()
                .expect("a finished task is ready");
            drop(answering);
            pass_on(joined);
        }
    }

    fn calls(&self) -> Vec<CodemodeHostCall> {
        self.calls.lock().unwrap().clone()
    }

    fn idles(&self) -> Vec<(u64, u64)> {
        self.idles.lock().unwrap().clone()
    }

    fn events(&self) -> Vec<String> {
        self.events.lock().unwrap().clone()
    }

    fn fingerprint(&self) -> Option<String> {
        self.fingerprint.lock().unwrap().clone()
    }
}

impl Drop for Recorded {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.check_answering();
        }
    }
}

/// Fail the test with the panic of a task that panicked.
fn pass_on(joined: Result<(), tokio::task::JoinError>) {
    if let Err(error) = joined {
        match error.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(error) => panic!("the answering task ended: {error}"),
        }
    }
}

/// The parts of `CodemodeRunOptions` a test overrides, and `answer`.
#[derive(Default)]
struct StartOptions {
    started_at: Option<f64>,
    seed: Option<u32>,
    tools: Option<Vec<CodemodeDeclaredTool>>,
    globals: Option<Vec<CodemodeDeclaredGlobal>>,
    pending_namespaces: Option<Vec<String>>,
    signal: Option<AbortSignal>,
    answer: Option<Answer>,
}

fn tool(name: &str) -> CodemodeDeclaredTool {
    CodemodeDeclaredTool {
        name: name.to_owned(),
        js_name: None,
        description: None,
    }
}

fn ok(value: Value) -> CodemodeOutcome {
    CodemodeOutcome::Ok {
        ok: True,
        value: Some(value),
    }
}

fn failed(message: &str, properties: Option<Value>) -> CodemodeOutcome {
    CodemodeOutcome::Err {
        ok: False,
        message: message.to_owned(),
        properties: properties.map(|properties| match properties {
            Value::Object(properties) => properties,
            _ => Map::new(),
        }),
    }
}

/// Start `code` with tools `echo` and `wait`. Every call but `wait` is answered at once, by default with its
/// argument, as result number 1, 2, ... with the clock at `STARTED_AT + 1000 * seq`; `wait` is left for the test to
/// answer.
fn start(sandbox: &CodemodeSandboxBase, code: &str, options: StartOptions) -> Recorded {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let idles = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let fingerprint = Arc::new(Mutex::new(None));
    let answer = options.answer.unwrap_or_else(|| {
        Arc::new(|call: &CodemodeHostCall| CodemodeOutcome::Ok {
            ok: True,
            value: call.args.clone(),
        })
    });
    let (to_answer, mut answering) = mpsc::unbounded_channel::<CodemodeHostCall>();
    let run = sandbox
        .start(
            code,
            CodemodeRunOptions {
                started_at: options.started_at.unwrap_or(STARTED_AT),
                seed: options.seed.unwrap_or(1),
                tools: Some(
                    options
                        .tools
                        .unwrap_or_else(|| vec![tool("echo"), tool("wait")]),
                ),
                globals: options.globals,
                pending_namespaces: options.pending_namespaces,
                store: None,
                signal: options.signal,
                timeout_ms: Some(20_000.0),
                on_started: Some(Box::new({
                    let fingerprint = Arc::clone(&fingerprint);
                    let events = Arc::clone(&events);
                    move |value| {
                        *fingerprint.lock().unwrap() = Some(value);
                        events.lock().unwrap().push("started".to_owned());
                    }
                })),
                on_call: Box::new({
                    let calls = Arc::clone(&calls);
                    let events = Arc::clone(&events);
                    move |call: CodemodeHostCall| {
                        calls.lock().unwrap().push(call.clone());
                        events.lock().unwrap().push(format!("call {}", call.id));
                        if call.name == "wait" {
                            return;
                        }
                        let _ = to_answer.send(call);
                    }
                }),
                on_idle: Some(Box::new({
                    let idles = Arc::clone(&idles);
                    let events = Arc::clone(&events);
                    move |seq, issued| {
                        idles.lock().unwrap().push((seq, issued));
                        events.lock().unwrap().push(format!("idle {seq}"));
                    }
                })),
            },
        )
        .unwrap();
    // `queueMicrotask(() => run.deliver(...))`: answered on another task, in the order the calls came.
    let (run_sender, run_receiver) = oneshot::channel::<Arc<dyn CodemodeRun>>();
    let answerer = tokio::spawn(async move {
        let Ok(run) = run_receiver.await else {
            return;
        };
        let mut seq = 0;
        while let Some(call) = answering.recv().await {
            seq += 1;
            if let Err(error) = run.deliver(
                seq,
                STARTED_AT + 1000.0 * seq as f64,
                call.id,
                answer(&call),
            ) {
                panic!("run.deliver({seq}, ..., {}) failed: {error}", call.id);
            }
        }
    });
    let _ = run_sender.send(Arc::clone(&run));
    Recorded {
        run,
        answering: Mutex::new(Some(answerer)),
        calls,
        idles,
        events,
        fingerprint,
    }
}

async fn wait_for(check: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !check() {
        if std::time::Instant::now() > deadline {
            panic!("Condition was not reached");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// `expect(actual).toMatchObject(expected)`: objects match on the keys `expected` has, arrays element by element
/// with the same length, numbers by value.
fn matches_object(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => {
            expected.iter().all(|(key, expected)| {
                actual
                    .get(key)
                    .is_some_and(|actual| matches_object(actual, expected))
            })
        }
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches_object(actual, expected))
        }
        (Value::Number(actual), Value::Number(expected)) => actual.as_f64() == expected.as_f64(),
        (actual, expected) => actual == expected,
    }
}

#[track_caller]
fn assert_match_object(actual: &impl serde::Serialize, expected: Value) {
    let actual = serde_json::to_value(actual).unwrap();
    assert!(
        matches_object(&actual, &expected),
        "{actual:#} does not match {expected:#}"
    );
}

fn value_of(result: &CodemodeResult) -> Value {
    match result {
        CodemodeResult::Ok(result) => result.value.clone().unwrap_or(Value::Null),
        CodemodeResult::Err(result) => panic!("the run failed: {:?}", result.error),
    }
}

fn numbers(value: &Value) -> Vec<f64> {
    value
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_f64)
        .collect()
}

/// The tests that read the host's timezone hold this lock, so a change of `TZ` never races a read.
static TIMEZONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct RestoreTimezone(Option<std::ffi::OsString>);

impl Drop for RestoreTimezone {
    fn drop(&mut self) {
        // SAFETY: the tests that read the timezone hold `TIMEZONE` while this runs.
        unsafe {
            match &self.0 {
                Some(saved) => std::env::set_var("TZ", saved),
                None => std::env::remove_var("TZ"),
            }
            tzset();
        }
    }
}

unsafe extern "C" {
    fn tzset();
}

mod deterministic_runs_worker {
    use super::*;

    #[tokio::test]
    async fn makes_the_same_calls_and_output_for_the_same_start_seed_and_results() {
        let code = "
				const values = [Date.now(), performance.now(), Math.random(), Math.random(), new Date().toISOString()];
				const first = await tools.echo(values);
				text(JSON.stringify([Date.now(), performance.now(), Math.random()]));
				return await tools.echo(first.concat(Math.random()));
			";
        let sandbox = create(Default::default());
        let one = start(&sandbox, code, Default::default());
        let two = start(&sandbox, code, Default::default());
        let (a, b) = tokio::join!(one.result(), two.result());
        // Call durations are wall-clock time; everything else is the same.
        let timeless = |result: &CodemodeResult| {
            let mut value = serde_json::to_value(result).unwrap();
            for call in value["calls"].as_array_mut().unwrap() {
                call.as_object_mut().unwrap().remove("durationMs");
            }
            value
        };
        assert_eq!(timeless(&a), timeless(&b));
        assert_eq!(one.calls(), two.calls());
        // The clock: startedAt, then the time of the result being processed; performance.now() counts from
        // startedAt.
        let args = one.calls()[0].args.clone().unwrap();
        let first = numbers(&args);
        let (now, elapsed, random) = (first[0], first[1], first[2]);
        assert_eq!([now, elapsed], [STARTED_AT, 0.0]);
        assert_eq!(args[4], json!("2026-01-15T10:00:00.000Z"));
        let printed: Value = match &a {
            CodemodeResult::Ok(result) => match &result.output[0] {
                pi_durable_rs_codemode::CodemodeOutputItem::Text { text, .. } => {
                    serde_json::from_str(text).unwrap()
                }
                other => panic!("not text: {other:?}"),
            },
            CodemodeResult::Err(_) => json!([]),
        };
        assert_eq!(numbers(&printed)[..2], [STARTED_AT + 1000.0, 1000.0]);
        // Pinned: a change here changes what replayed scripts see, so it must change the fingerprint too.
        assert_eq!(random, PINNED_FIRST_RANDOM);

        // The seed decides the random values, not the start time.
        let later = start(
            &sandbox,
            code,
            StartOptions {
                started_at: Some(STARTED_AT + 5000.0),
                ..Default::default()
            },
        );
        let reseeded = start(
            &sandbox,
            code,
            StartOptions {
                seed: Some(2),
                ..Default::default()
            },
        );
        tokio::join!(later.result(), reseeded.result());
        assert_eq!(numbers(later.calls()[0].args.as_ref().unwrap())[2], random);
        assert_ne!(
            numbers(reseeded.calls()[0].args.as_ref().unwrap())[2],
            random
        );
        // Seed 0 has its own values: QuickJS turns a zero state into 1, which must not make it seed 1's.
        let zero = start(
            &sandbox,
            "return [Math.random(), Math.random()]",
            StartOptions {
                seed: Some(0),
                ..Default::default()
            },
        );
        let zero_result = zero.result().await;
        assert_match_object(
            &zero_result,
            json!({ "ok": true, "value": PINNED_SEED_ZERO }),
        );
        assert!(!numbers(&value_of(&zero_result)).contains(&random));
    }

    #[tokio::test]
    async fn runs_in_utc_whatever_the_host_s_timezone_and_without_weakref_or_finalizationregistry()
    {
        let _timezone = TIMEZONE.lock().await;
        let _restore = RestoreTimezone(std::env::var_os("TZ"));
        // SAFETY: the tests that read the timezone hold `TIMEZONE`.
        unsafe {
            std::env::set_var("TZ", "Asia/Kolkata");
            tzset();
        }
        let code = "return [new Date(0).getHours(), new Date(0).getTimezoneOffset(), typeof WeakRef, typeof \
                    FinalizationRegistry]";
        let sandbox = create(Default::default());
        let recorded = start(&sandbox, code, Default::default());
        assert_match_object(
            &recorded.result().await,
            json!({ "ok": true, "value": [0, 0, "undefined", "undefined"] }),
        );
        // execute() is unchanged: the host's timezone and every intrinsic.
        assert_match_object(
            &sandbox.execute(code, Default::default()).await.unwrap(),
            json!({ "ok": true, "value": [5, -330, "function", "function"] }),
        );
    }

    #[tokio::test]
    async fn applies_results_in_seq_order_whatever_order_they_are_delivered_in() {
        let sandbox = create(Default::default());
        let recorded = start(
            &sandbox,
            r#"const order = [];
				await Promise.all([tools.wait("a").then(() => order.push("a")), tools.wait("b").then(() => order.push("b"))]);
				return order;"#,
            Default::default(),
        );
        wait_for(|| recorded.calls().len() == 2 && recorded.idles().len() == 1).await;
        let calls = recorded.calls();
        let (a, b) = (&calls[0], &calls[1]);
        // b is result 1 and a result 2, but a arrives first.
        recorded
            .run
            .deliver(2, STARTED_AT + 2000.0, a.id, ok(Value::Null))
            .unwrap();
        recorded
            .run
            .deliver(1, STARTED_AT + 1000.0, b.id, ok(Value::Null))
            .unwrap();
        assert_match_object(
            &recorded.result().await,
            json!({ "ok": true, "value": ["b", "a"] }),
        );
        // No idle after the last result: the script finished in that drain, and the host stopped the VM.
        assert_eq!(recorded.idles(), [(0, 2), (1, 2)]);
    }

    #[tokio::test]
    async fn reports_the_fingerprint_before_any_call_and_the_calls_issued_after_each_result() {
        let sandbox = create(CodemodeSandboxBaseOptions {
            memory_limit_bytes: Some(64 * 1024 * 1024),
            ..Default::default()
        });
        let recorded = start(
            &sandbox,
            "await tools.echo(1); await Promise.all([tools.echo(2), tools.echo(3)]);",
            Default::default(),
        );
        assert_match_object(&recorded.result().await, json!({ "ok": true }));
        assert_eq!(recorded.events()[..3], ["started", "call 1", "idle 0"]);
        assert_eq!(recorded.idles(), [(0, 1), (1, 3), (2, 3)]);
        let calls: Vec<Value> = recorded
            .calls()
            .iter()
            .map(|call| json!([call.id, call.target, call.name, call.args]))
            .collect();
        assert_eq!(
            calls,
            [
                json!([1, "tool", "echo", 1]),
                json!([2, "tool", "echo", 2]),
                json!([3, "tool", "echo", 3]),
            ]
        );
        let fingerprint = recorded.fingerprint().unwrap();
        assert!(
            regex::Regex::new(
                r"^quickjs-wasi \S+, quickjs \S+, prelude [0-9a-f]{8}, deterministic \d+, stack \d+, heap 67108864, budget \S+$"
            )
            .unwrap()
            .is_match(&fingerprint),
            "{fingerprint}"
        );
        assert!(fingerprint.contains("budget none"), "{fingerprint}");

        let same = start(&sandbox, "return 1", Default::default());
        let other_sandbox = create(CodemodeSandboxBaseOptions {
            memory_limit_bytes: Some(32 * 1024 * 1024),
            ..Default::default()
        });
        let other = start(&other_sandbox, "return 1", Default::default());
        tokio::join!(same.result(), other.result());
        assert_eq!(same.fingerprint(), Some(fingerprint.clone()));
        assert_ne!(other.fingerprint(), Some(fingerprint));
    }

    #[tokio::test]
    async fn numbers_calls_to_globals_with_tools_and_answers_errors_as_rejections() {
        let sandbox = create(Default::default());
        let recorded = start(
            &sandbox,
            r#"const found = await search("x", 2);
				try { await tools.echo("fail"); } catch (error) { text(error.message); }
				return found;"#,
            StartOptions {
                globals: Some(vec![CodemodeDeclaredGlobal {
                    name: "search".to_owned(),
                    spread: Some(true),
                }]),
                answer: Some(Arc::new(|call: &CodemodeHostCall| {
                    if call.args == Some(json!("fail")) {
                        failed("no", None)
                    } else if call.name == "search" {
                        ok(json!(["found"]))
                    } else {
                        CodemodeOutcome::Ok {
                            ok: True,
                            value: call.args.clone(),
                        }
                    }
                })),
                ..Default::default()
            },
        );
        let result = recorded.result().await;
        assert_eq!(
            serde_json::to_value(&recorded.calls()[0]).unwrap(),
            json!({ "id": 1, "target": "global", "name": "search", "args": ["x", 2] })
        );
        assert_match_object(
            &result,
            json!({ "ok": true, "value": ["found"], "output": [{ "type": "text", "text": "no" }] }),
        );
        assert_match_object(
            &recorded.calls()[1],
            json!({ "id": 2, "target": "tool", "name": "echo" }),
        );
        // Calls to globals count as issued calls too.
        assert_eq!(recorded.idles()[..2], [(0, 1), (1, 2)]);
        assert_match_object(
            &result,
            json!({ "calls": [{ "name": "echo", "status": "error" }] }),
        );
    }

    #[tokio::test]
    async fn hands_a_pending_namespaces_calls_to_on_call_by_their_full_names() {
        let sandbox = create(Default::default());
        let recorded = start(
            &sandbox,
            "return await tools.mcp.docs.search({ q: 1 });",
            StartOptions {
                pending_namespaces: Some(vec!["mcp__docs".to_owned()]),
                ..Default::default()
            },
        );
        let result = recorded.result().await;
        assert_match_object(&result, json!({ "ok": true, "value": { "q": 1 } }));
        assert_eq!(
            serde_json::to_value(recorded.calls()).unwrap(),
            json!([{ "id": 1, "target": "tool", "name": "mcp__docs__search", "args": { "q": 1 } }])
        );
    }

    #[tokio::test]
    async fn keeps_the_clock_monotonic_and_rejects_a_clock_value_that_is_not_finite() {
        let sandbox = create(Default::default());
        let recorded = start(
            &sandbox,
            "const before = Date.now(); await tools.wait(1); return [before, Date.now(), performance.now()]",
            Default::default(),
        );
        wait_for(|| recorded.calls().len() == 1).await;
        let error = recorded
            .run
            .deliver(1, f64::NAN, 1, ok(Value::Null))
            .unwrap_err();
        assert!(error.to_string().contains("not a finite number"), "{error}");
        // A resumed host whose clock is behind the run's start.
        recorded
            .run
            .deliver(1, STARTED_AT - 2000.0, 1, ok(Value::Null))
            .unwrap();
        assert_match_object(
            &recorded.result().await,
            json!({ "ok": true, "value": [STARTED_AT, STARTED_AT, 0] }),
        );
    }

    #[tokio::test]
    async fn reports_the_result_the_vm_was_processing_when_the_script_ended() {
        let _timezone = TIMEZONE.lock().await;
        let sandbox = create(Default::default());
        let returned = start(
            &sandbox,
            "await tools.echo(1); return await tools.echo(2)",
            Default::default(),
        );
        let thrown = start(
            &sandbox,
            "await tools.echo(1); await Promise.all([tools.echo(2), tools.echo(3)]); throw new Error('x')",
            Default::default(),
        );
        let first = start(&sandbox, "return 1", Default::default());
        assert_match_object(
            &returned.result().await,
            json!({ "ok": true, "value": 2, "during": { "seq": 2, "issued": 2 } }),
        );
        assert_match_object(
            &thrown.result().await,
            json!({ "ok": false, "during": { "seq": 3, "issued": 3 } }),
        );
        assert_match_object(
            &first.result().await,
            json!({ "ok": true, "during": { "seq": 0, "issued": 0 } }),
        );
        let executed = sandbox
            .execute("return 1", Default::default())
            .await
            .unwrap();
        assert!(executed.during().is_none());
        assert!(
            serde_json::to_value(&executed)
                .unwrap()
                .get("during")
                .is_none()
        );
    }

    #[tokio::test]
    async fn leaves_a_call_waiting_when_its_answer_cannot_be_serialized() {
        let sandbox = create(Default::default());
        let recorded = start(&sandbox, "return await tools.wait(1)", Default::default());
        wait_for(|| recorded.calls().len() == 1).await;
        // A `serde_json::Value` always serializes, so the answers Rust refuses are the ones checked before
        // serializing: a clock value that is not finite and a result number that is not positive. Each leaves the call
        // waiting.
        assert!(
            recorded
                .run
                .deliver(1, f64::INFINITY, 1, ok(json!(1)))
                .is_err()
        );
        assert!(
            recorded
                .run
                .deliver(0, STARTED_AT, 1, failed("x", Some(json!({ "big": 1 }))))
                .is_err()
        );
        recorded
            .run
            .deliver(1, STARTED_AT, 1, ok(json!("fine")))
            .unwrap();
        assert_match_object(
            &recorded.result().await,
            json!({ "ok": true, "value": "fine" }),
        );
    }

    #[tokio::test]
    async fn rejects_with_an_error_carrying_the_answer_s_properties() {
        let sandbox = create(Default::default());
        let recorded = start(
            &sandbox,
            "try { await tools.echo(1); } catch (e) { return [e instanceof Error, e.message, e.name, e.structuredOutput]; }",
            StartOptions {
                answer: Some(Arc::new(|_: &CodemodeHostCall| {
                    failed(
                        "denied",
                        Some(
                            json!({ "structuredOutput": { "code": 7 }, "name": "Ignored", "message": "ignored" }),
                        ),
                    )
                })),
                ..Default::default()
            },
        );
        assert_match_object(
            &recorded.result().await,
            json!({ "ok": true, "value": [true, "denied", "Error", { "code": 7 }] }),
        );
    }

    #[tokio::test]
    async fn rejects_rejection_properties_that_are_not_an_object_and_tools_sharing_a_script_name() {
        let sandbox = create(Default::default());
        let recorded = start(&sandbox, "return await tools.wait(1)", Default::default());
        wait_for(|| recorded.calls().len() == 1).await;
        recorded
            .run
            .deliver(1, STARTED_AT, 1, ok(json!(1)))
            .unwrap();
        assert_match_object(&recorded.result().await, json!({ "ok": true, "value": 1 }));
        let error = sandbox
            .start(
                "",
                CodemodeRunOptions {
                    started_at: STARTED_AT,
                    seed: 1,
                    tools: Some(vec![tool("a-b"), tool("a_b")]),
                    globals: None,
                    pending_namespaces: None,
                    store: None,
                    signal: None,
                    timeout_ms: None,
                    on_started: None,
                    on_call: Box::new(|_| {}),
                    on_idle: None,
                },
            )
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("script names must be unique"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn uses_the_script_names_the_run_passes() {
        let sandbox = create(Default::default());
        let recorded = start(
            &sandbox,
            "return [typeof tools.renamed, Object.keys(tools), ALL_TOOLS.map((tool) => tool.name)]",
            StartOptions {
                tools: Some(vec![CodemodeDeclaredTool {
                    name: "my-tool".to_owned(),
                    js_name: Some("renamed".to_owned()),
                    description: None,
                }]),
                ..Default::default()
            },
        );
        assert_match_object(
            &recorded.result().await,
            json!({ "ok": true, "value": ["function", ["renamed", "my-tool"], ["renamed"]] }),
        );
    }

    #[tokio::test]
    async fn ends_with_an_error_the_script_cannot_catch_when_the_caller_aborts() {
        let sandbox = create(Default::default());
        let controller = pi_durable_rs_js::AbortController::new();
        let recorded = start(
            &sandbox,
            r#"try { await tools.wait(1); } catch { text("caught"); }
				text("after");"#,
            StartOptions {
                signal: Some(controller.signal().clone()),
                ..Default::default()
            },
        );
        wait_for(|| recorded.calls().len() == 1).await;
        controller.abort(Some(pi_durable_rs_js::AbortReason::error(
            std::io::Error::other("diverged"),
        )));
        let result = recorded.result().await;
        assert_match_object(
            &result,
            json!({ "ok": false, "error": { "kind": "aborted", "message": "diverged" }, "output": [] }),
        );
        assert!(
            recorded
                .run
                .deliver(1, STARTED_AT, 1, ok(Value::Null))
                .is_ok()
        );
    }

    #[tokio::test]
    async fn is_finished_once_it_has_its_outcome() {
        let sandbox = create(Default::default());
        let recorded = start(
            &sandbox,
            "await tools.wait(1); return 2",
            Default::default(),
        );
        wait_for(|| recorded.calls().len() == 1).await;
        assert!(!recorded.run.finished());
        recorded
            .run
            .deliver(1, STARTED_AT, 1, ok(Value::Null))
            .unwrap();
        recorded.result().await;
        assert!(recorded.run.finished());
    }

    #[tokio::test]
    async fn rejects_a_call_that_is_not_waiting_and_a_result_number_used_twice() {
        let sandbox = create(Default::default());
        let recorded = start(
            &sandbox,
            "await Promise.all([tools.wait(1), tools.wait(2)])",
            Default::default(),
        );
        wait_for(|| recorded.calls().len() == 2).await;
        let run = &recorded.run;
        let error = run.deliver(1, STARTED_AT, 99, ok(Value::Null)).unwrap_err();
        assert!(
            error.to_string().contains("Call 99 is not waiting"),
            "{error}"
        );
        run.deliver(1, STARTED_AT, 1, ok(Value::Null)).unwrap();
        let error = run.deliver(1, STARTED_AT, 2, ok(Value::Null)).unwrap_err();
        assert!(error.to_string().contains("used once"), "{error}");
        let error = run.deliver(0, STARTED_AT, 2, ok(Value::Null)).unwrap_err();
        assert!(error.to_string().contains("used once"), "{error}");
        run.deliver(2, STARTED_AT, 2, ok(Value::Null)).unwrap();
        assert_match_object(&recorded.result().await, json!({ "ok": true }));
    }
}

mod deterministic_runs_remote_transport {
    use std::cell::RefCell;
    use std::rc::Rc;

    use pi_durable_rs_codemode::runtime::protocol::{
        HostToWorkerMessage, VmDeterministic, VmStartData, VmStartTool, WorkerDone,
        WorkerToHostMessage,
    };
    use pi_durable_rs_codemode::runtime::vm::{StartVmOptions, start_vm};
    use pi_durable_rs_codemode::runtime::worker::run_on_execution_thread;

    use super::*;

    /// This crate has no remote sandbox. Its transport delays the reply to result 1, so result 2 reaches the VM
    /// first; here the VM gets them in that order directly.
    #[test]
    fn applies_results_in_seq_order_when_the_transport_reorders_replies_sent_in_order() {
        let value = run_on_execution_thread(|| {
            let messages: Rc<RefCell<Vec<WorkerToHostMessage>>> = Rc::default();
            let post = {
                let messages = Rc::clone(&messages);
                Rc::new(move |message| messages.borrow_mut().push(message))
            };
            let mut session = start_vm(StartVmOptions {
                data: VmStartData {
                    code: r#"const order = [];
			await Promise.all([tools.wait("a").then(() => order.push("a")), tools.wait("b").then(() => order.push("b"))]);
			return order;"#
                        .to_owned(),
                    tools: ["echo", "wait"]
                        .map(|name| VmStartTool {
                            name: name.to_owned(),
                            js_name: name.to_owned(),
                            description: String::new(),
                        })
                        .to_vec(),
                    globals: Vec::new(),
                    pending_namespaces: Vec::new(),
                    memory_limit_bytes: None,
                    store: Map::new(),
                    deterministic: Some(VmDeterministic {
                        started_at: STARTED_AT,
                        seed: 1,
                    }),
                },
                wasm: pi_durable_rs_codemode::load_quickjs_wasm(None).unwrap(),
                max_stack_size: None,
                interrupt_budget: None,
                post,
                should_interrupt: Box::new(|| false),
                terminate: None,
            })
            .unwrap();
            let ids: Vec<u64> = messages
                .borrow()
                .iter()
                .filter_map(|message| match message {
                    WorkerToHostMessage::Call { id, .. } => Some(*id),
                    _ => None,
                })
                .collect();
            assert_eq!(ids.len(), 2);
            let result = |seq: u64, id: u64| HostToWorkerMessage::Result {
                id,
                ok: true,
                payload: Some("null".to_owned()),
                seq: Some(seq),
                now: Some(STARTED_AT + 1000.0 * seq as f64),
                properties: None,
            };
            // a is result 1 and b result 2, sent in order; the reply to result 1 arrives last.
            session.deliver(result(2, ids[1]));
            session.deliver(result(1, ids[0]));
            let done = messages.borrow().iter().find_map(|message| match message {
                WorkerToHostMessage::Done(WorkerDone::Ok { value, .. }) => value.clone(),
                _ => None,
            });
            session.dispose();
            done
        });
        assert_eq!(value.as_deref(), Some(r#"["a","b"]"#));
    }
}

mod execute_is_not_deterministic {
    use super::*;

    fn now_ms() -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as f64
    }

    #[tokio::test]
    async fn reads_the_real_clock_and_real_randomness() {
        let _timezone = TIMEZONE.lock().await;
        let sandbox = CodemodeSandbox::new(Default::default()).unwrap();
        let before = now_ms();
        let first = sandbox
            .execute("return [Date.now(), Math.random()]", Default::default())
            .await
            .unwrap();
        let second = sandbox
            .execute("return [Date.now(), Math.random()]", Default::default())
            .await
            .unwrap();
        let first = numbers(&value_of(&first));
        let (now, random) = (first[0], first[1]);
        assert!(now >= before);
        assert!(now <= now_ms());
        assert!(!numbers(&value_of(&second)).contains(&random));
    }
}
