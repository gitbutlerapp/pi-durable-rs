//! Port of packages/codemode/test/worker-lifetime.test.ts at upstream 0b251093e.
//!
//! Upstream checks that Node workers end; here the workers are the execution threads of `runtime::worker`, and their
//! lifetime is what these tests check.
//!
//! - "settles %s without waiting for worker exit" replaces `Worker.prototype.terminate` with a termination that never
//!   finishes. Here the worker's main (`CodemodeSandboxOptions::worker_url`) wraps the real worker and keeps its
//!   thread alive after the VM stopped, until the test releases it. Upstream's fake timers become tokio's paused
//!   clock, held still while the test waits for the script to call the tool (`Called`), so the 100 ms timeout
//!   fires only when the test advances the clock, as upstream's `advanceTimersByTimeAsync(100)` does. The spies on `ref()` and `unref()` have no counterpart (a thread has no event loop to keep
//!   alive), and the one on `terminate()` becomes a check that the worker's interrupt was set.
//! - "$name process lifetime" runs a fixture under Node and Bun and checks that the process exits once the worker is
//!   gone. A Rust process does not wait for its threads, so the port checks the same thing in process for the Rust
//!   runtime: the result settles promptly and the worker thread ends within a second of it, even inside a long
//!   built-in (`String.prototype.indexOf`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pi_codemode::runtime::host::default_worker_url;
use pi_codemode::runtime::worker::Interrupt;
use pi_codemode::types::{
    CodemodeAcquireWorker, CodemodeRunOptions, CodemodeSandboxBaseOptions, CodemodeSandboxOptions,
    CodemodeToolError, CodemodeWasmPromise, CodemodeWorkerExited, CodemodeWorkerMain,
    CodemodeWorkerPost, CodemodeWorkerRelease,
};
use pi_codemode::{CodemodeExecuteOptions, CodemodeResult, CodemodeSandbox, CodemodeTool};
use pi_js::AbortController;
use pi_js::abort::AbortReason;
use serde_json::{Value, json};

/// `toMatchObject`: objects match on the expected keys, arrays element by element.
fn matches(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => expected
            .iter()
            .all(|(key, value)| actual.get(key).is_some_and(|actual| matches(actual, value))),
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches(actual, expected))
        }
        _ => actual == expected,
    }
}

#[track_caller]
fn assert_match(result: &CodemodeResult, expected: Value) {
    let actual = serde_json::to_value(result).unwrap();
    assert!(
        matches(&actual, &expected),
        "expected {actual:#} to match {expected:#}"
    );
}

fn error_message(result: &CodemodeResult) -> &str {
    match result {
        CodemodeResult::Ok(result) => panic!("expected failure, got {:?}", result.value),
        CodemodeResult::Err(result) => &result.error.message,
    }
}

/// `vi.fn()` for a release callback: counts its calls.
#[derive(Clone, Default)]
struct Counter(Arc<AtomicUsize>);

impl Counter {
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    fn hit(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    /// An `acquireWorker` that counts its calls and returns a release that counts on `release`.
    fn acquire(&self, release: &Counter) -> CodemodeAcquireWorker {
        let acquired = self.clone();
        let release = release.clone();
        Arc::new(move || {
            acquired.hit();
            let release = release.clone();
            let release: CodemodeWorkerRelease = Box::new(move || release.hit());
            Ok(release)
        })
    }
}

/// The `exited` promises `onWorkerStarted` received.
type Exits = Arc<Mutex<Vec<CodemodeWorkerExited>>>;

fn take_exits(exits: &Exits) -> Vec<CodemodeWorkerExited> {
    std::mem::take(&mut *exits.lock().unwrap())
}

#[derive(Debug)]
struct Reason(&'static str);

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Reason {}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum How {
    Abort,
    Timeout,
    Close,
}

/// Tells a test that runs on tokio's paused clock when a tool was called, and keeps the clock still until then.
///
/// Upstream's test runs on fake timers, so the sandbox's timeout cannot fire while the test waits for the script to
/// reach the tool, however slow the machine is. Tokio's paused clock is not enough on its own: the runtime moves it to
/// the next timer whenever it has nothing to run, as it has while the worker thread runs the script. A current-thread
/// runtime does not do that while a `spawn_blocking` task runs, so `next` waits for the call in one.
pub(crate) struct Called {
    sender: std::sync::mpsc::Sender<()>,
    receiver: Option<std::sync::mpsc::Receiver<()>>,
}

impl Called {
    pub(crate) fn new() -> Self {
        let (sender, receiver) = std::sync::mpsc::channel();
        Called {
            sender,
            receiver: Some(receiver),
        }
    }

    /// What the tool calls each time it is called.
    pub(crate) fn notifier(&self) -> impl Fn() + Send + Sync + 'static {
        let sender = self.sender.clone();
        move || {
            let _ = sender.send(());
        }
    }

    /// Waits for the next call, with the clock held still. Call it before the test yields after starting `run`, so
    /// no timer can fire before the call. Panics with the result if `run` settles first, and after `CALL_LIMIT` of
    /// real time, as a stuck worker holds the clock and nothing else would end the wait.
    pub(crate) async fn next<T: std::fmt::Debug>(&mut self, run: &mut tokio::task::JoinHandle<T>) {
        const CALL_LIMIT: Duration = Duration::from_secs(120);
        let receiver = self.receiver.take().expect("one wait at a time");
        let mut call = tokio::task::spawn_blocking(move || {
            let called = receiver.recv_timeout(CALL_LIMIT);
            (receiver, called)
        });
        tokio::select! {
            biased;
            waited = &mut call => {
                let (receiver, called) = waited.unwrap();
                if let Err(error) = called {
                    panic!("the tool was not called within {CALL_LIMIT:?} of real time: {error}");
                }
                self.receiver = Some(receiver);
            }
            settled = run => {
                // Ends the blocking task, which the runtime would otherwise wait for when it shuts down.
                let _ = self.sender.send(());
                let _ = call.await;
                panic!("the run settled before the tool was called: {settled:?}");
            }
        }
    }
}

/// A tool that records its signal, tells the test it was called, and never settles.
fn hang(
    tool_signal: Arc<Mutex<Option<pi_js::AbortSignal>>>,
    called: impl Fn() + Send + Sync + 'static,
) -> CodemodeTool {
    CodemodeTool::new(
        "hang",
        Arc::new(move |_, context| {
            *tool_signal.lock().unwrap() = Some(context.signal);
            called();
            Box::pin(futures::future::pending())
        }),
    )
}

mod worker_lifetime {
    use super::*;

    // #10748: reject admission before creating a worker, not by terminating an excess worker.
    #[tokio::test]
    async fn does_not_start_a_worker_when_admission_is_denied() {
        let started = Counter::default();
        let acquired = Counter::default();
        let sandbox = CodemodeSandbox::new(CodemodeSandboxOptions {
            acquire_worker: Some({
                let acquired = acquired.clone();
                Arc::new(move || {
                    acquired.hit();
                    Err("worker capacity exhausted".to_owned())
                })
            }),
            on_worker_started: Some({
                let started = started.clone();
                Arc::new(move |_| {
                    started.hit();
                    Ok(())
                })
            }),
            ..Default::default()
        })
        .unwrap();
        let result = sandbox
            .execute("while (true) {}", Default::default())
            .await
            .unwrap();
        assert_match(
            &result,
            json!({ "ok": false, "error": { "kind": "sandbox", "message": "worker capacity exhausted" } }),
        );
        assert_eq!(acquired.count(), 1);
        assert_eq!(started.count(), 0);
        sandbox.close().await;
    }

    // #10748: a failed Worker constructor must return its reserved capacity.
    #[tokio::test]
    async fn releases_admission_when_worker_construction_fails() {
        let acquired = Counter::default();
        let released = Counter::default();
        let sandbox = CodemodeSandbox::new(CodemodeSandboxOptions {
            acquire_worker: Some(acquired.acquire(&released)),
            worker_url: Some(Arc::new(|| {
                Err("Unsupported worker URL https://invalid.example/worker.js".to_owned())
            })),
            ..Default::default()
        })
        .unwrap();
        let result = sandbox
            .execute("return 1", Default::default())
            .await
            .unwrap();
        assert_match(
            &result,
            json!({ "ok": false, "error": { "kind": "sandbox" } }),
        );
        assert!(error_message(&result).contains("Failed to start worker:"));
        assert_eq!(acquired.count(), 1);
        assert_eq!(released.count(), 1);
        sandbox.close().await;
    }

    // #10748: loading failures must not reserve worker capacity.
    #[tokio::test]
    async fn does_not_acquire_admission_when_wasm_loading_fails() {
        let acquired = Counter::default();
        let released = Counter::default();
        let sandbox = CodemodeSandbox::new(CodemodeSandboxOptions {
            acquire_worker: Some(acquired.acquire(&released)),
            wasm: Some(CodemodeWasmPromise::reject("wasm unavailable")),
            ..Default::default()
        })
        .unwrap();
        let result = sandbox
            .execute("return 1", Default::default())
            .await
            .unwrap();
        assert_match(
            &result,
            json!({
                "ok": false,
                "error": { "kind": "sandbox", "message": "Failed to load QuickJS: wasm unavailable" },
            }),
        );
        assert_eq!(acquired.count(), 0);
        sandbox.close().await;
    }

    // #10748: Bun can leave terminate() pending while a non-interruptible built-in runs.
    async fn settles_without_waiting_for_worker_exit(how: How) {
        // The worker's thread stays alive after its VM stopped until the test sends on `release_termination`, like a
        // termination that waits for a built-in to return.
        let (release_termination, termination) = std::sync::mpsc::channel::<()>();
        let termination = Arc::new(Mutex::new(Some(termination)));
        let interrupt = Arc::new(Mutex::new(None::<Interrupt>));
        let worker_post = Arc::new(Mutex::new(None::<CodemodeWorkerPost>));
        let worker_url = {
            let interrupt = Arc::clone(&interrupt);
            let worker_post = Arc::clone(&worker_post);
            Arc::new(move || {
                let real = default_worker_url()()?;
                let termination = termination.lock().unwrap().take().unwrap();
                let interrupt = Arc::clone(&interrupt);
                let worker_post = Arc::clone(&worker_post);
                let main: CodemodeWorkerMain = Box::new(move |data, context, post| {
                    *interrupt.lock().unwrap() = Some(data.interrupt.clone());
                    *worker_post.lock().unwrap() = Some(Arc::clone(&post));
                    real(data, context, post);
                    let _ = termination.recv();
                });
                Ok(main)
            })
        };
        let mut called = Called::new();
        let tool_signal = Arc::new(Mutex::new(None));
        let exits: Exits = Arc::default();
        let did_exit = Arc::new(Mutex::new(false));
        let sandbox = Arc::new(
            CodemodeSandbox::new(CodemodeSandboxOptions {
                base: CodemodeSandboxBaseOptions {
                    timeout_ms: Some(100.0),
                    tools: Some(vec![hang(Arc::clone(&tool_signal), called.notifier())]),
                    ..Default::default()
                },
                worker_url: Some(worker_url),
                on_worker_started: Some({
                    let exits = Arc::clone(&exits);
                    let did_exit = Arc::clone(&did_exit);
                    Arc::new(move |exited| {
                        let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
                        let did_exit = Arc::clone(&did_exit);
                        tokio::spawn(async move {
                            exited.await;
                            *did_exit.lock().unwrap() = true;
                            let _ = sender.send(());
                        });
                        exits.lock().unwrap().push(Box::pin(async move {
                            let _ = receiver.await;
                        }));
                        Ok(())
                    })
                }),
                ..Default::default()
            })
            .unwrap(),
        );
        let controller = AbortController::new();
        let mut pending = tokio::spawn({
            let sandbox = Arc::clone(&sandbox);
            let signal = controller.signal().clone();
            async move {
                sandbox
                    .execute(
                        r#"text("partial"); await tools.hang()"#,
                        CodemodeExecuteOptions {
                            signal: Some(signal),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()
            }
        });
        called.next(&mut pending).await;
        let closing = match how {
            How::Abort => {
                controller.abort(Some(AbortReason::error(Reason("cancelled"))));
                None
            }
            How::Timeout => {
                tokio::time::advance(Duration::from_millis(100)).await;
                None
            }
            How::Close => Some(tokio::spawn({
                let sandbox = Arc::clone(&sandbox);
                async move { sandbox.close().await }
            })),
        };
        let result = tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .expect("the result settles while the worker has not exited")
            .unwrap();
        assert_match(
            &result,
            json!({
                "ok": false,
                "error": { "kind": if how == How::Timeout { "timeout" } else { "aborted" } },
                "output": [{ "type": "text", "text": "partial" }],
                "calls": [{ "name": "hang", "status": "cancelled" }],
            }),
        );
        assert!(tool_signal.lock().unwrap().as_ref().unwrap().aborted());
        // terminate() was requested.
        assert!(interrupt.lock().unwrap().as_ref().unwrap().is_set());
        assert_eq!(exits.lock().unwrap().len(), 1);
        assert!(!*did_exit.lock().unwrap());
        if let Some(closing) = closing {
            tokio::time::timeout(Duration::from_secs(5), closing)
                .await
                .expect("close() does not wait for the worker's exit")
                .unwrap();
        }
        // Neither close() nor late worker messages may replace the decided outcome or wait for exit.
        sandbox.close().await;
        let post = worker_post.lock().unwrap().clone().unwrap();
        post(json!({ "type": "done", "ok": true, "value": "42", "writes": "[]" }));
        assert!(!*did_exit.lock().unwrap());

        release_termination.send(()).unwrap();
        for exited in take_exits(&exits) {
            exited.await;
        }
        assert!(*did_exit.lock().unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn settles_abort_without_waiting_for_worker_exit() {
        settles_without_waiting_for_worker_exit(How::Abort).await;
    }

    #[tokio::test(start_paused = true)]
    async fn settles_timeout_without_waiting_for_worker_exit() {
        settles_without_waiting_for_worker_exit(How::Timeout).await;
    }

    #[tokio::test(start_paused = true)]
    async fn settles_close_without_waiting_for_worker_exit() {
        settles_without_waiting_for_worker_exit(How::Close).await;
    }

    // #10748: exit accounting applies to successful executions and host-controlled runs too.
    #[tokio::test]
    async fn reports_the_actual_exit_of_execute_and_start_workers() {
        let exits: Exits = Arc::default();
        let acquired = Counter::default();
        let released = Counter::default();
        let sandbox = CodemodeSandbox::new(CodemodeSandboxOptions {
            acquire_worker: Some(acquired.acquire(&released)),
            on_worker_started: Some({
                let exits = Arc::clone(&exits);
                Arc::new(move |exited| {
                    exits.lock().unwrap().push(exited);
                    Ok(())
                })
            }),
            ..Default::default()
        })
        .unwrap();
        assert_match(
            &sandbox
                .execute("return 1", Default::default())
                .await
                .unwrap(),
            json!({ "ok": true, "value": 1 }),
        );
        let run = sandbox
            .start(
                "return 2",
                CodemodeRunOptions {
                    started_at: 0.0,
                    seed: 0,
                    tools: None,
                    globals: None,
                    store: None,
                    signal: None,
                    timeout_ms: None,
                    on_started: None,
                    on_call: Box::new(|_| {}),
                    on_idle: None,
                },
            )
            .unwrap();
        assert_match(&run.result().await, json!({ "ok": true, "value": 2 }));
        assert!(run.finished());
        let exited = take_exits(&exits);
        assert_eq!(exited.len(), 2);
        futures::future::join_all(exited).await;
        assert_eq!(acquired.count(), 2);
        assert_eq!(released.count(), 2);
        sandbox.close().await;
    }

    // #10748: a failing lifetime hook must not leak the worker it was handed.
    #[tokio::test]
    async fn requests_termination_when_onworkerstarted_throws() {
        let exits: Exits = Arc::default();
        let released = Counter::default();
        let sandbox = CodemodeSandbox::new(CodemodeSandboxOptions {
            acquire_worker: Some({
                let released = released.clone();
                Arc::new(move || {
                    let released = released.clone();
                    let release: CodemodeWorkerRelease = Box::new(move || released.hit());
                    Ok(release)
                })
            }),
            on_worker_started: Some({
                let exits = Arc::clone(&exits);
                Arc::new(move |exited| {
                    exits.lock().unwrap().push(exited);
                    Err("lifetime hook failed".to_owned())
                })
            }),
            ..Default::default()
        })
        .unwrap();
        assert_match(
            &sandbox
                .execute("while (true) {}", Default::default())
                .await
                .unwrap(),
            json!({ "ok": false, "error": { "kind": "sandbox", "message": "lifetime hook failed" } }),
        );
        let exited = take_exits(&exits);
        assert_eq!(exited.len(), 1);
        futures::future::join_all(exited).await;
        assert_eq!(released.count(), 1);
        sandbox.close().await;
    }
}

/// `describe.each(runtimes)("$name process lifetime")` for the Rust runtime, with `fixtures/worker-process-exit.ts`
/// in process.
mod rust_process_lifetime {
    use super::*;

    /// `worker-process-exit.ts`: the script waits on a tool, then runs a long built-in; the run is stopped `how`.
    /// Returns when the result settled and when the worker thread ended, measured from the start.
    async fn worker_process_exit(how: How) -> (String, Duration, Duration) {
        let started = Instant::now();
        let controller = AbortController::new();
        let ready = Arc::new(tokio::sync::Notify::new());
        let exits: Exits = Arc::default();
        let sandbox = Arc::new(
            CodemodeSandbox::new(CodemodeSandboxOptions {
                base: CodemodeSandboxBaseOptions {
                    memory_limit_bytes: Some(256 * 1024 * 1024),
                    tools: Some(vec![CodemodeTool::new(
                        "ready",
                        Arc::new({
                            let ready = Arc::clone(&ready);
                            move |_, _| {
                                ready.notify_one();
                                Box::pin(async { Ok::<_, CodemodeToolError>(None) })
                            }
                        }),
                    )]),
                    ..Default::default()
                },
                on_worker_started: Some({
                    let exits = Arc::clone(&exits);
                    Arc::new(move |exited| {
                        exits.lock().unwrap().push(exited);
                        Ok(())
                    })
                }),
                ..Default::default()
            })
            .unwrap(),
        );
        let stopper = (how != How::Timeout).then(|| {
            let ready = Arc::clone(&ready);
            let sandbox = Arc::clone(&sandbox);
            let controller = controller.clone();
            tokio::spawn(async move {
                ready.notified().await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                if how == How::Abort {
                    controller.abort(None);
                } else {
                    sandbox.close().await;
                }
            })
        });
        let result = sandbox
            .execute(
                "await tools.ready(); return 'a'.repeat(300000).indexOf('a'.repeat(10000) + 'b')",
                CodemodeExecuteOptions {
                    signal: Some(controller.signal().clone()),
                    timeout_ms: Some(if how == How::Timeout {
                        300.0
                    } else {
                        f64::INFINITY
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let CodemodeResult::Err(result) = result else {
            panic!("The script completed instead of being cancelled");
        };
        sandbox.close().await;
        let settled = started.elapsed();
        if let Some(stopper) = stopper {
            stopper.await.unwrap();
        }
        for exited in take_exits(&exits) {
            exited.await;
        }
        let kind = serde_json::to_value(result.error.kind).unwrap();
        (
            kind.as_str().unwrap().to_owned(),
            settled,
            started.elapsed(),
        )
    }

    // #10748: verify both prompt cancellation and prompt worker exit with a real worker.
    async fn exits_promptly_with_a_real_worker(how: How) {
        let (kind, settled, exited) = worker_process_exit(how).await;
        assert_eq!(
            kind,
            if how == How::Timeout {
                "timeout"
            } else {
                "aborted"
            }
        );
        // Run to completion, the script's indexOf takes about 15 s in the test build. Upstream allows 1 s for each
        // step; 5 s still tells a prompt stop from a run to completion and leaves room for a loaded machine.
        assert!(settled < Duration::from_secs(5), "{settled:?}");
        assert!(
            exited - settled < Duration::from_secs(5),
            "{settled:?} {exited:?}"
        );
    }

    #[tokio::test]
    async fn exits_promptly_after_abort_with_a_real_worker() {
        exits_promptly_with_a_real_worker(How::Abort).await;
    }

    #[tokio::test]
    async fn exits_promptly_after_timeout_with_a_real_worker() {
        exits_promptly_with_a_real_worker(How::Timeout).await;
    }

    #[tokio::test]
    async fn exits_promptly_after_close_with_a_real_worker() {
        exits_promptly_with_a_real_worker(How::Close).await;
    }
}
