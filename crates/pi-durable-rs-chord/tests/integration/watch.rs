//! Promises become futures on tokio's current-thread runtime: `flush()` (a `setTimeout(0)`) yields to the runtime until
//! the watch's delivery tasks have run, and a `deferred()` gate is a channel. Identity checks (`toBe`) compare
//! `Arc::ptr_eq` on ops and values and `AbortReason::ptr_eq` on errors. A `WeakRef` is a `Weak` of an `Arc` the case
//! makes, and `collect()` only flushes: Rust frees a value when its last owner drops it. Fake timers are tokio's paused
//! clock. A listener that TypeScript chord asserts in records the result, as a panic in a delivery task would not fail
//! the case.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, Context};
use pi_durable_rs_chord::delta::pending::MAX_PENDING_OPS;
use pi_durable_rs_chord::delta::{Json, Op, assert_valid_op};
use pi_durable_rs_chord::watch::{
    Closed, NativeWatch, NativeWatchCall, Watch, WatchCall, WatchEnd,
};
use pi_durable_rs_js::abort::AbortReason;
use serde_json::{Value, json};

fn context() -> Context {
    BACKGROUND_CONTEXT.clone()
}

/// `new Error(message)`.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct JsError(String);

fn error(message: &str) -> AbortReason {
    AbortReason::error(JsError(message.to_owned()))
}

/// A thrown value that is no error, such as a string.
fn plain(value: &'static str) -> AbortReason {
    AbortReason::value(value)
}

/// `setTimeout(resolve, 0)`: every task the runtime has ready runs first.
async fn flush() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

/// A promise and its resolver.
#[derive(Clone)]
struct Deferred(Arc<tokio::sync::watch::Sender<bool>>);

fn deferred() -> Deferred {
    Deferred(Arc::new(tokio::sync::watch::channel(false).0))
}

impl Deferred {
    fn promise(&self) -> impl Future<Output = ()> + Send + use<> {
        let mut resolved = self.0.subscribe();
        async move {
            let _ = resolved.wait_for(|resolved| *resolved).await;
        }
    }

    fn resolve(&self) {
        self.0.send_replace(true);
    }
}

fn j(value: Value) -> Json {
    Json::from(value)
}

/// Ops from their JSON tuples.
fn ops(value: Value) -> Arc<[Op]> {
    let Value::Array(items) = value else {
        panic!("ops are an array");
    };
    items
        .into_iter()
        .map(|op| assert_valid_op(&Json::from(op)).expect("a valid op"))
        .collect()
}

/// A source's frame that is not a retirement.
fn frame(value: Value, op_list: Value) -> WatchCall<Json> {
    WatchCall::Value {
        value: j(value),
        ops: ops(op_list),
        retired: false,
    }
}

/// A source's retirement frame.
fn retirement(value: Value, op_list: Value) -> WatchCall<Json> {
    WatchCall::Value {
        value: j(value),
        ops: ops(op_list),
        retired: true,
    }
}

fn ops_json(ops: &[Op]) -> Value {
    serde_json::to_value(ops).expect("ops serialize")
}

/// `{ value, ops }`, with `retired: true` for a retirement, as `collectingWatch` records a call.
fn frame_json(value: &Json, ops: &[Op], retired: bool) -> Value {
    if retired {
        json!({ "value": value.to_value(), "ops": ops_json(ops), "retired": true })
    } else {
        json!({ "value": value.to_value(), "ops": ops_json(ops) })
    }
}

fn call_json<T: serde::Serialize>(call: &T) -> Value {
    serde_json::to_value(call).expect("a call serializes")
}

type Result = std::result::Result<(), AbortReason>;

/// A listener for value calls only: a `failed` call throws.
fn on_value<F, Fut>(
    listener: F,
) -> impl Fn(WatchCall<Json>, Context) -> BoxFuture<'static, Result> + Send + Sync + 'static
where
    F: Fn(Json, Arc<[Op]>, bool, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result> + Send + 'static,
{
    move |call, delivery_context| match call {
        WatchCall::Value {
            value,
            ops,
            retired,
        } => Box::pin(listener(value, ops, retired, delivery_context)),
        WatchCall::Failed { .. } => Box::pin(async { Err(error("Unexpected failed call")) }),
    }
}

/// [`on_value`] for a native watch.
fn on_native_value<T, F, Fut>(
    listener: F,
) -> impl Fn(NativeWatchCall<T>, Context) -> BoxFuture<'static, Result> + Send + Sync + 'static
where
    T: Send + 'static,
    F: Fn(T, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result> + Send + 'static,
{
    move |call, delivery_context| match call {
        NativeWatchCall::Value { value } => Box::pin(listener(value, delivery_context)),
        NativeWatchCall::Failed { .. } => Box::pin(async { Err(error("Unexpected failed call")) }),
    }
}

/// What a recorded watch's source saw: its detaches and the listener errors reported to it.
#[derive(Clone, Default)]
struct Recorded {
    detached: Arc<AtomicUsize>,
    reported: Arc<Mutex<Vec<AbortReason>>>,
}

impl Recorded {
    fn detached(&self) -> usize {
        self.detached.load(Ordering::SeqCst)
    }

    fn reported(&self) -> Vec<AbortReason> {
        self.reported.lock().clone()
    }
}

/// A watch whose detach and reports are recorded.
fn recorded_watch(value: Value) -> (Watch<Json>, Recorded) {
    let recorded = Recorded::default();
    let detached = recorded.detached.clone();
    let reported = recorded.reported.clone();
    let watch = Watch::new(
        j(value),
        move || {
            detached.fetch_add(1, Ordering::SeqCst);
        },
        move |error| reported.lock().push(error),
    );
    (watch, recorded)
}

type Frames = Arc<Mutex<Vec<Value>>>;

/// A started watch collecting its calls.
fn collecting_watch(value: Value) -> (Watch<Json>, Recorded, Frames) {
    let (watch, recorded) = recorded_watch(value);
    let frames: Frames = Arc::default();
    let pushed = frames.clone();
    watch
        .start(on_value(move |value, ops, retired, _| {
            pushed.lock().push(frame_json(&value, &ops, retired));
            async { Ok(()) }
        }))
        .unwrap();
    (watch, recorded, frames)
}

/// The end of `closed`, or `None` while the watch is open.
fn end_of(closed: Closed) -> Arc<Mutex<Option<WatchEnd>>> {
    let settled: Arc<Mutex<Option<WatchEnd>>> = Arc::default();
    let set = settled.clone();
    tokio::spawn(async move {
        let end = closed.await;
        *set.lock() = Some(end);
    });
    settled
}

/// TypeScript chord runs the garbage collector between flushes; Rust frees on the last drop, so flushing is enough.
async fn collect() {
    for _ in 0..5 {
        flush().await;
    }
}

/// The calls a started watch records, failures included.
type Calls<C> = Arc<Mutex<Vec<C>>>;

fn recording<C: Send + 'static>() -> (
    Calls<C>,
    impl Fn(C, Context) -> BoxFuture<'static, Result> + Send + Sync + 'static,
) {
    let calls: Calls<C> = Arc::default();
    let pushed = calls.clone();
    (calls, move |call, _| {
        pushed.lock().push(call);
        Box::pin(async { Ok(()) })
    })
}

fn failed_error<T>(call: &WatchCall<T>) -> &AbortReason {
    match call {
        WatchCall::Failed { error } => error,
        WatchCall::Value { .. } => panic!("expected a failed call"),
    }
}

fn value_ops<T>(call: &WatchCall<T>) -> &Arc<[Op]> {
    match call {
        WatchCall::Value { ops, .. } => ops,
        WatchCall::Failed { .. } => panic!("expected a value call"),
    }
}

/// Advance `watch` by one frame per element of `{ k: [0, ..., count - 1] }`, each setting its own path.
fn advance_distinct(watch: &Watch<Json>, count: usize) -> Json {
    let mut values: Vec<Json> = Vec::new();
    for index in 0..count {
        values.push(Json::from(index));
        watch.advance(
            frame(
                json!({ "k": Json::array(values.clone()).to_value() }),
                json!([["s", ["k", index], index]]),
            ),
            &context(),
        );
    }
    j(json!({ "k": Json::array(values).to_value() }))
}

mod watch_delivery {
    use super::*;
    use pi_durable_rs_chord::context::{create_context_key, with_abort_signal, with_context_value};
    use pi_durable_rs_js::abort::AbortController;

    #[tokio::test]
    async fn keeps_the_acquisition_value_until_start_then_delivers_the_frames_since_in_one_call() {
        let (watch, _recorded) = recorded_watch(json!({ "n": 0, "text": "" }));
        watch.advance(
            frame(json!({ "n": 1, "text": "" }), json!([["s", ["n"], 1]])),
            &context(),
        );
        watch.advance(
            frame(
                json!({ "n": 2, "text": "a" }),
                json!([["s", ["n"], 2], ["a", ["text"], "a"]]),
            ),
            &context(),
        );
        watch.advance(
            frame(
                json!({ "n": 2, "text": "ab" }),
                json!([["a", ["text"], "b"]]),
            ),
            &context(),
        );
        flush().await;
        assert_eq!(watch.value(), j(json!({ "n": 0, "text": "" })));

        let frames: Frames = Arc::default();
        let pushed = frames.clone();
        watch
            .start(on_value(move |value, ops, _, _| {
                pushed
                    .lock()
                    .push(json!({ "value": value.to_value(), "ops": ops_json(&ops) }));
                async { Ok(()) }
            }))
            .unwrap();
        assert_eq!(*frames.lock(), Vec::<Value>::new());
        flush().await;
        assert_eq!(
            *frames.lock(),
            vec![json!({
                "value": { "n": 2, "text": "ab" },
                "ops": [["s", ["n"], 2], ["a", ["text"], "ab"]],
            })]
        );
        assert_eq!(watch.value(), j(json!({ "n": 2, "text": "ab" })));
    }

    #[tokio::test]
    async fn passes_a_frame_s_ops_on_by_identity_to_a_listener_that_keeps_up() {
        let (watch, _recorded) = recorded_watch(json!(0));
        let delivered: Arc<Mutex<Vec<Arc<[Op]>>>> = Arc::default();
        let pushed = delivered.clone();
        watch
            .start(on_value(move |_, ops, _, _| {
                pushed.lock().push(ops);
                async { Ok(()) }
            }))
            .unwrap();
        let first = ops(json!([["r", 1]]));
        let second = ops(json!([["r", 2]]));
        watch.advance(
            WatchCall::Value {
                value: j(json!(1)),
                ops: first.clone(),
                retired: false,
            },
            &context(),
        );
        flush().await;
        watch.advance(
            WatchCall::Value {
                value: j(json!(2)),
                ops: second.clone(),
                retired: false,
            },
            &context(),
        );
        flush().await;
        let delivered = delivered.lock();
        assert_eq!(delivered.len(), 2);
        assert!(Arc::ptr_eq(&delivered[0], &first));
        assert!(Arc::ptr_eq(&delivered[1], &second));
    }

    #[tokio::test]
    async fn never_invokes_the_listener_inline() {
        let (watch, _recorded, frames) = collecting_watch(json!(0));
        watch.advance(frame(json!(1), json!([["r", 1]])), &context());
        assert_eq!(*frames.lock(), Vec::<Value>::new());
        flush().await;
        assert_eq!(
            *frames.lock(),
            vec![json!({ "value": 1, "ops": [["r", 1]] })]
        );
    }

    #[tokio::test]
    async fn awaits_each_callback_and_folds_frames_advanced_while_one_is_in_flight_into_the_next_call()
     {
        let (watch, _recorded) = recorded_watch(json!({ "text": "" }));
        let gate = deferred();
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let frames: Frames = Arc::default();
        {
            let calls = calls.clone();
            let frames = frames.clone();
            let gate = gate.clone();
            watch
                .start(on_value(move |value, ops, _, _| {
                    let calls = calls.clone();
                    let text = serde_json::to_string(&value.to_value()).unwrap();
                    calls.lock().push(format!("start {text}"));
                    let count = {
                        let mut frames = frames.lock();
                        frames.push(json!({ "value": value.to_value(), "ops": ops_json(&ops) }));
                        frames.len()
                    };
                    let gate = gate.promise();
                    async move {
                        if count == 1 {
                            gate.await;
                        }
                        calls.lock().push(format!("end {text}"));
                        Ok(())
                    }
                }))
                .unwrap();
        }
        watch.advance(
            frame(json!({ "text": "a" }), json!([["a", ["text"], "a"]])),
            &context(),
        );
        flush().await;
        watch.advance(
            frame(json!({ "text": "ab" }), json!([["a", ["text"], "b"]])),
            &context(),
        );
        watch.advance(
            frame(json!({ "text": "abc" }), json!([["a", ["text"], "c"]])),
            &context(),
        );
        flush().await;
        assert_eq!(*calls.lock(), vec![r#"start {"text":"a"}"#]);
        gate.resolve();
        flush().await;
        assert_eq!(
            *calls.lock(),
            vec![
                r#"start {"text":"a"}"#,
                r#"end {"text":"a"}"#,
                r#"start {"text":"abc"}"#,
                r#"end {"text":"abc"}"#
            ]
        );
        assert_eq!(
            frames.lock()[1],
            json!({ "value": { "text": "abc" }, "ops": [["a", ["text"], "bc"]] })
        );
    }

    #[tokio::test]
    async fn delivers_the_newest_frame_s_context_without_its_abort_signal() {
        let (watch, _recorded) = recorded_watch(json!(0));
        let key = create_context_key::<String>("frame");
        let controller = AbortController::new();
        let delivered: Arc<Mutex<Vec<Context>>> = Arc::default();
        let pushed = delivered.clone();
        watch
            .start(move |_change, delivery_context| {
                pushed.lock().push(delivery_context);
                async { Ok(()) }
            })
            .unwrap();
        watch.advance(
            frame(json!(1), json!([["r", 1]])),
            &with_context_value(&key, "first".to_owned(), &context()),
        );
        watch.advance(
            frame(json!(2), json!([["r", 2]])),
            &with_context_value(
                &key,
                "second".to_owned(),
                &with_abort_signal(controller.signal(), &context()),
            ),
        );
        flush().await;
        let delivered = delivered.lock();
        assert_eq!(delivered.len(), 1);
        assert_eq!(delivered[0].value(&key).map(String::as_str), Some("second"));
        assert!(delivered[0].abort_signal().is_none());
    }
}

mod watch_with_a_slow_listener {
    use super::*;
    use pi_durable_rs_chord::delta::{apply_immutable, track};
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn gets_one_call_per_batch_whose_ops_turn_the_previous_delivered_value_into_the_newest() {
        let tracker = track(j(json!({ "entries": [], "tokens": 0 })));
        let (watch, _recorded) = recorded_watch(tracker.value().to_value());
        let commit = |edit: &dyn Fn(&pi_durable_rs_chord::delta::Draft)| {
            let mut change = tracker.begin_change();
            edit(&change.state().unwrap());
            let prepared = change.prepare().unwrap();
            tracker.adopt(&prepared).unwrap();
            watch.advance(
                WatchCall::Value {
                    value: tracker.value(),
                    ops: Arc::from(prepared.ops()),
                    retired: false,
                },
                &context(),
            );
        };
        let replica = Arc::new(Mutex::new(tracker.value()));
        let calls: Arc<Mutex<Vec<(usize, usize)>>> = Arc::default();
        let mismatches = Arc::new(AtomicUsize::new(0));
        let commits = Arc::new(AtomicUsize::new(0));
        {
            let replica = replica.clone();
            let calls = calls.clone();
            let mismatches = mismatches.clone();
            let commits = commits.clone();
            watch
                .start(on_value(move |value, ops, _, _| {
                    let mut replica = replica.lock();
                    *replica = apply_immutable(&replica, &ops).unwrap();
                    if *replica != value {
                        mismatches.fetch_add(1, Ordering::SeqCst);
                    }
                    calls
                        .lock()
                        .push((commits.load(Ordering::SeqCst), ops.len()));
                    // A listener taking a second per call, as a slow client would.
                    async {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        Ok(())
                    }
                }))
                .unwrap();
        }
        // Ten seconds of a streamed reply at 60 tokens per second, a new entry every second.
        for tick in 0..600 {
            if tick % 60 == 0 {
                commit(&|draft| {
                    draft
                        .at("entries")
                        .unwrap()
                        .push([j(json!({ "text": "", "status": "streaming" }))])
                        .unwrap();
                });
            }
            commit(&|draft| {
                let entries = draft.at("entries").unwrap();
                let last = entries.at(entries.len().unwrap() - 1).unwrap();
                let text = last.get("text").unwrap().unwrap();
                last.set("text", format!("{}tok ", text.as_str().unwrap()))
                    .unwrap();
                let tokens = draft.get("tokens").unwrap().unwrap().as_f64().unwrap();
                draft.set("tokens", tokens + 1.0).unwrap();
            });
            commits.fetch_add(1, Ordering::SeqCst);
            tokio::time::advance(Duration::from_secs_f64(1.0 / 60.0)).await;
            flush().await;
        }
        for _ in 0..200 {
            tokio::time::advance(Duration::from_millis(10)).await;
            flush().await;
        }
        assert_eq!(*replica.lock(), tracker.value());
        assert_eq!(mismatches.load(Ordering::SeqCst), 0);
        // One call per second, each carrying at most one op per path written since the previous one.
        let calls = calls.lock().clone();
        assert!(calls.len() >= 10, "{} calls", calls.len());
        assert!(calls.len() <= 12, "{} calls", calls.len());
        for (_, ops) in &calls {
            assert!(*ops <= 5, "{calls:?}");
        }
        watch.stop().await;
    }
}

mod watch_overflow {
    use super::*;

    #[tokio::test]
    async fn keeps_max_pending_ops_pending_ops_after_folding_and_replaces_the_root_past_them() {
        let (exact, _recorded, exact_frames) = collecting_watch(json!({ "k": [] }));
        advance_distinct(&exact, MAX_PENDING_OPS);
        flush().await;
        {
            let frames = exact_frames.lock();
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0]["ops"].as_array().unwrap().len(), MAX_PENDING_OPS);
        }

        let (over, _recorded, over_frames) = collecting_watch(json!({ "k": [] }));
        let newest = advance_distinct(&over, MAX_PENDING_OPS + 1);
        flush().await;
        assert_eq!(
            *over_frames.lock(),
            vec![json!({ "value": newest.to_value(), "ops": [["r", newest.to_value()]] })]
        );
    }

    #[tokio::test]
    async fn never_folds_the_in_flight_call_into_an_overflow() {
        let (watch, _recorded) = recorded_watch(json!({ "k": [] }));
        let gate = deferred();
        let frames: Frames = Arc::default();
        {
            let frames = frames.clone();
            let gate = gate.clone();
            watch
                .start(on_value(move |value, ops, _, _| {
                    let count = {
                        let mut frames = frames.lock();
                        frames.push(json!({ "value": value.to_value(), "ops": ops_json(&ops) }));
                        frames.len()
                    };
                    let gate = gate.promise();
                    async move {
                        if count == 1 {
                            gate.await;
                        }
                        Ok(())
                    }
                }))
                .unwrap();
        }
        watch.advance(
            frame(
                json!({ "k": [], "first": true }),
                json!([["s", ["first"], true]]),
            ),
            &context(),
        );
        flush().await;
        let newest = advance_distinct(&watch, MAX_PENDING_OPS + 1);
        gate.resolve();
        flush().await;
        assert_eq!(
            *frames.lock(),
            vec![
                json!({ "value": { "k": [], "first": true }, "ops": [["s", ["first"], true]] }),
                json!({ "value": newest.to_value(), "ops": [["r", newest.to_value()]] }),
            ]
        );
    }

    #[tokio::test]
    async fn starts_folding_again_after_an_overflow_was_delivered() {
        let (watch, _recorded, frames) = collecting_watch(json!({ "k": [] }));
        advance_distinct(&watch, MAX_PENDING_OPS + 1);
        flush().await;
        watch.advance(
            frame(json!({ "n": 1 }), json!([["r", { "n": 1 }]])),
            &context(),
        );
        watch.advance(
            frame(json!({ "n": 2 }), json!([["s", ["n"], 2]])),
            &context(),
        );
        flush().await;
        assert_eq!(
            frames.lock().last().cloned(),
            Some(json!({ "value": { "n": 2 }, "ops": [["r", { "n": 1 }], ["s", ["n"], 2]] }))
        );
    }
}

mod watch_retirement {
    use super::*;

    #[tokio::test]
    async fn reports_a_retirement_in_the_next_call_with_the_value_the_source_gives_and_goes_on() {
        let (watch, recorded, frames) = collecting_watch(json!(1));
        let settled = end_of(watch.closed());
        watch.advance(frame(json!(2), json!([["r", 2]])), &context());
        flush().await;
        watch.advance(retirement(json!(2), json!([])), &context());
        flush().await;
        watch.advance(frame(json!(3), json!([["r", 3]])), &context());
        flush().await;
        assert_eq!(
            *frames.lock(),
            vec![
                json!({ "value": 2, "ops": [["r", 2]] }),
                json!({ "value": 2, "ops": [], "retired": true }),
                json!({ "value": 3, "ops": [["r", 3]] }),
            ]
        );
        assert_eq!(watch.value(), j(json!(3)));
        assert!(settled.lock().is_none());
        assert_eq!(recorded.detached(), 0);
        watch.stop().await;
    }

    #[tokio::test]
    async fn folds_a_retirement_and_the_frames_around_it_into_one_call_that_reports_it() {
        let (watch, _recorded) = recorded_watch(json!({ "n": 0 }));
        watch.advance(
            frame(json!({ "n": 1 }), json!([["s", ["n"], 1]])),
            &context(),
        );
        watch.advance(retirement(json!({ "n": 1 }), json!([])), &context());
        watch.advance(
            frame(json!({ "m": 1 }), json!([["r", { "m": 1 }]])),
            &context(),
        );
        let (changes, listener) = recording::<WatchCall<Json>>();
        watch.start(listener).unwrap();
        flush().await;
        assert_eq!(
            changes.lock().iter().map(call_json).collect::<Vec<_>>(),
            vec![
                json!({ "kind": "value", "value": { "m": 1 }, "ops": [["r", { "m": 1 }]], "retired": true })
            ]
        );
        watch.advance(
            frame(json!({ "m": 2 }), json!([["s", ["m"], 2]])),
            &context(),
        );
        flush().await;
        assert_eq!(
            call_json(&changes.lock()[1]),
            json!({ "kind": "value", "value": { "m": 2 }, "ops": [["s", ["m"], 2]], "retired": false })
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn keeps_reporting_the_retirement_past_an_overflow() {
        let (watch, _recorded) = recorded_watch(json!({ "k": [] }));
        watch.advance(retirement(json!({ "k": [] }), json!([])), &context());
        let newest = advance_distinct(&watch, MAX_PENDING_OPS + 1);
        let (changes, listener) = recording::<WatchCall<Json>>();
        watch.start(listener).unwrap();
        flush().await;
        assert_eq!(
            changes.lock().iter().map(call_json).collect::<Vec<_>>(),
            vec![json!({
                "kind": "value",
                "value": newest.to_value(),
                "ops": [["r", newest.to_value()]],
                "retired": true,
            })]
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn treats_a_null_value_as_a_value_never_as_a_retirement() {
        let (watch, _recorded, frames) = collecting_watch(json!(1));
        let settled = end_of(watch.closed());
        watch.advance(frame(json!(null), json!([["r", null]])), &context());
        flush().await;
        watch.advance(frame(json!(2), json!([["r", 2]])), &context());
        flush().await;
        assert_eq!(
            *frames.lock(),
            vec![
                json!({ "value": null, "ops": [["r", null]] }),
                json!({ "value": 2, "ops": [["r", 2]] })
            ]
        );
        assert!(settled.lock().is_none());
        assert_eq!(watch.stop().await, WatchEnd::Stopped);
    }

    #[tokio::test]
    async fn discards_a_retirement_still_pending_when_the_source_ends() {
        let (watch, _recorded) = recorded_watch(json!(1));
        watch.advance(retirement(json!(1), json!([])), &context());
        watch.end(WatchEnd::Ended);
        assert_eq!(watch.closed().await, WatchEnd::Ended);
        assert_eq!(watch.value(), j(json!(1)));
    }
}

mod watch_failure_calls {
    use super::*;
    use pi_durable_rs_chord::context::{create_context_key, with_context_value};

    /// A started watch recording every call, failures included.
    fn recording_watch(value: Value) -> (Watch<Json>, Recorded, Calls<WatchCall<Json>>) {
        let (watch, recorded) = recorded_watch(value);
        let (calls, listener) = recording::<WatchCall<Json>>();
        watch.start(listener).unwrap();
        (watch, recorded, calls)
    }

    #[tokio::test]
    async fn delivers_a_failure_as_a_call_stays_open_keeps_the_last_value_and_replaces_the_root_on_recovery()
     {
        let (watch, recorded, calls) = recording_watch(json!({ "n": 0 }));
        let settled = end_of(watch.closed());
        watch.advance(
            frame(json!({ "n": 1 }), json!([["s", ["n"], 1]])),
            &context(),
        );
        flush().await;
        let failure = error("cannot compute");
        watch.fail(failure.clone(), &context());
        flush().await;
        assert!(failed_error(&calls.lock()[1]).ptr_eq(&failure));
        assert_eq!(watch.value(), j(json!({ "n": 1 })));
        assert!(settled.lock().is_none());
        assert_eq!(recorded.detached(), 0);
        watch.advance(
            frame(json!({ "n": 2 }), json!([["s", ["n"], 2]])),
            &context(),
        );
        flush().await;
        assert_eq!(
            call_json(&calls.lock()[2]),
            json!({ "kind": "value", "value": { "n": 2 }, "ops": [["r", { "n": 2 }]], "retired": false })
        );
        // Recovered: frames pass on as the source made them again.
        let next = frame(json!({ "n": 3 }), json!([["s", ["n"], 3]]));
        let next_ops = value_ops(&next).clone();
        watch.advance(next, &context());
        flush().await;
        assert!(Arc::ptr_eq(value_ops(&calls.lock()[3]), &next_ops));
        assert_eq!(watch.value(), j(json!({ "n": 3 })));
        watch.stop().await;
    }

    #[tokio::test]
    async fn takes_a_failure_through_advance_as_through_fail() {
        let (watch, _recorded, calls) = recording_watch(json!(0));
        let down = plain("down");
        let failure: WatchCall<Json> = WatchCall::Failed {
            error: down.clone(),
        };
        watch.advance(failure, &context());
        flush().await;
        {
            let calls = calls.lock();
            assert_eq!(calls.len(), 1);
            assert!(failed_error(&calls[0]).ptr_eq(&down));
        }
        watch.stop().await;
    }

    #[tokio::test]
    async fn folds_pending_values_followed_by_a_failure_into_the_failure() {
        let (watch, _recorded) = recorded_watch(json!({ "n": 0 }));
        watch.advance(
            frame(json!({ "n": 1 }), json!([["s", ["n"], 1]])),
            &context(),
        );
        watch.advance(
            frame(json!({ "n": 2 }), json!([["s", ["n"], 2]])),
            &context(),
        );
        let first = error("first");
        let second = error("second");
        watch.fail(first, &context());
        watch.fail(second.clone(), &context());
        let (calls, listener) = recording::<WatchCall<Json>>();
        watch.start(listener).unwrap();
        flush().await;
        {
            let calls = calls.lock();
            assert_eq!(calls.len(), 1);
            assert!(failed_error(&calls[0]).ptr_eq(&second));
        }
        assert_eq!(watch.value(), j(json!({ "n": 0 })));
        watch.stop().await;
    }

    #[tokio::test]
    async fn folds_a_pending_failure_followed_by_values_into_one_root_replacement_with_the_newest_value()
     {
        let (watch, _recorded) = recorded_watch(json!({ "n": 0 }));
        let key = create_context_key::<String>("frame");
        watch.fail(
            error("down"),
            &with_context_value(&key, "failure".to_owned(), &context()),
        );
        watch.advance(
            frame(json!({ "n": 1 }), json!([["s", ["n"], 1]])),
            &context(),
        );
        watch.advance(retirement(json!({ "n": 1 }), json!([])), &context());
        watch.advance(
            frame(json!({ "m": 2 }), json!([["r", { "m": 2 }]])),
            &with_context_value(&key, "newest".to_owned(), &context()),
        );
        let calls: Arc<Mutex<Vec<Value>>> = Arc::default();
        let pushed = calls.clone();
        watch
            .start(move |call, delivery_context| {
                pushed.lock().push(
                    json!({ "call": call_json(&call), "frame": delivery_context.value(&key) }),
                );
                async { Ok(()) }
            })
            .unwrap();
        flush().await;
        assert_eq!(
            *calls.lock(),
            vec![json!({
                "call": { "kind": "value", "value": { "m": 2 }, "ops": [["r", { "m": 2 }]], "retired": true },
                "frame": "newest",
            })]
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn delivers_a_failure_that_arrives_during_a_call_after_it_then_the_recovery() {
        let (watch, _recorded) = recorded_watch(json!(0));
        let gate = deferred();
        let calls: Calls<WatchCall<Json>> = Arc::default();
        {
            let calls = calls.clone();
            let gate = gate.clone();
            watch
                .start(move |call, _| {
                    let count = {
                        let mut calls = calls.lock();
                        calls.push(call);
                        calls.len()
                    };
                    let gate = gate.promise();
                    async move {
                        if count == 1 {
                            gate.await;
                        }
                        Ok(())
                    }
                })
                .unwrap();
        }
        watch.advance(frame(json!(1), json!([["r", 1]])), &context());
        flush().await;
        watch.advance(frame(json!(2), json!([["r", 2]])), &context());
        watch.fail(plain("down"), &context());
        gate.resolve();
        flush().await;
        watch.advance(frame(json!(3), json!([["r", 3]])), &context());
        flush().await;
        let seen: Vec<Value> = calls
            .lock()
            .iter()
            .map(|call| match call {
                WatchCall::Value { value, .. } => value.to_value(),
                WatchCall::Failed { error } => json!(error.to_string()),
            })
            .collect();
        assert_eq!(seen, vec![json!(1), json!("down"), json!(3)]);
        assert_eq!(watch.value(), j(json!(3)));
        watch.stop().await;
    }

    #[tokio::test]
    async fn drops_a_pending_failure_when_the_source_ends_and_ignores_one_after() {
        let (watch, _recorded, calls) = recording_watch(json!(0));
        watch.fail(plain("down"), &context());
        watch.end(WatchEnd::Ended);
        watch.fail(plain("later"), &context());
        flush().await;
        assert!(calls.lock().is_empty());
        assert_eq!(watch.closed().await, WatchEnd::Ended);
    }

    #[tokio::test]
    async fn passes_every_lone_value_call_on_by_identity_so_a_value_call_costs_the_watch_no_allocation()
     {
        let (watch, _recorded, calls) = recording_watch(json!(0));
        let mut sent: Vec<Arc<[Op]>> = Vec::new();
        for n in 1..=1_000 {
            let call = frame(json!(n), json!([["r", n]]));
            sent.push(value_ops(&call).clone());
            watch.advance(call, &context());
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
        }
        flush().await;
        {
            let calls = calls.lock();
            assert_eq!(calls.len(), sent.len());
            for (index, call) in calls.iter().enumerate() {
                assert!(Arc::ptr_eq(value_ops(call), &sent[index]));
            }
        }
        watch.stop().await;
    }
}

mod watch_end_after_delivery {
    use super::*;

    #[tokio::test]
    async fn takes_no_more_frames_delivers_what_is_pending_then_ends_ended_and_only_then_detaches()
    {
        let (watch, recorded, frames) = collecting_watch(json!(1));
        let settled = end_of(watch.closed());
        watch.advance(retirement(json!(1), json!([])), &context());
        watch.end_after_delivery();
        assert_eq!(recorded.detached(), 0);
        // The source sends nothing more: a later frame is not taken.
        watch.advance(frame(json!(2), json!([["r", 2]])), &context());
        flush().await;
        assert_eq!(
            *frames.lock(),
            vec![json!({ "value": 1, "ops": [], "retired": true })]
        );
        assert_eq!(*settled.lock(), Some(WatchEnd::Ended));
        assert_eq!(recorded.detached(), 1);
    }

    #[tokio::test]
    async fn waits_for_start_to_deliver_and_ends_at_once_with_nothing_pending() {
        let (watch, recorded) = recorded_watch(json!(1));
        watch.advance(frame(json!(2), json!([["r", 2]])), &context());
        watch.end_after_delivery();
        flush().await;
        let settled = end_of(watch.closed());
        flush().await;
        assert!(settled.lock().is_none());
        assert_eq!(recorded.detached(), 0);
        let values: Arc<Mutex<Vec<Json>>> = Arc::default();
        let pushed = values.clone();
        watch
            .start(on_value(move |value, _, _, _| {
                pushed.lock().push(value);
                async { Ok(()) }
            }))
            .unwrap();
        assert_eq!(watch.closed().await, WatchEnd::Ended);
        assert_eq!(*values.lock(), vec![j(json!(2))]);
        assert_eq!(recorded.detached(), 1);

        let (idle, idle_recorded, idle_frames) = collecting_watch(json!(1));
        idle.end_after_delivery();
        assert_eq!(idle.closed().await, WatchEnd::Ended);
        assert!(idle_frames.lock().is_empty());
        assert_eq!(idle_recorded.detached(), 1);
    }

    #[tokio::test]
    async fn ends_a_never_started_watch_at_its_source_s_end_dropping_what_is_pending() {
        let (watch, recorded) = recorded_watch(json!(1));
        watch.advance(retirement(json!(1), json!([])), &context());
        watch.end_after_delivery();
        let failure = error("source failed");
        watch.end(WatchEnd::Failed {
            error: failure.clone(),
        });
        assert_eq!(watch.closed().await, WatchEnd::Failed { error: failure });
        assert_eq!(recorded.detached(), 1);
        let started = watch.start(|_, _| async { Ok(()) });
        assert_eq!(started.unwrap_err().to_string(), "Watch is stopped");
    }

    struct Ending {
        watch: Watch<Json>,
        recorded: Recorded,
        values: Arc<Mutex<Vec<Json>>>,
        settled: Arc<Mutex<Option<WatchEnd>>>,
        gate: Deferred,
        returned: Arc<AtomicUsize>,
    }

    impl Ending {
        fn release(&self) {
            self.gate.resolve();
        }

        fn returned(&self) -> bool {
            self.returned.load(Ordering::SeqCst) == 1
        }
    }

    /// A started watch whose listener is in a call held by `gate`, with nothing pending, then `endAfterDelivery()`.
    async fn ending_while_running(settle: Option<AbortReason>) -> Ending {
        let (watch, recorded) = recorded_watch(json!(0));
        let gate = deferred();
        let values: Arc<Mutex<Vec<Json>>> = Arc::default();
        let returned = Arc::new(AtomicUsize::new(0));
        {
            let values = values.clone();
            let gate = gate.clone();
            let returned = returned.clone();
            watch
                .start(on_value(move |value, _, _, _| {
                    values.lock().push(value);
                    let gate = gate.promise();
                    let returned = returned.clone();
                    let settle = settle.clone();
                    async move {
                        gate.await;
                        if let Some(error) = settle {
                            return Err(error);
                        }
                        returned.store(1, Ordering::SeqCst);
                        Ok(())
                    }
                }))
                .unwrap();
        }
        watch.advance(retirement(json!(1), json!([["r", 1]])), &context());
        flush().await;
        assert_eq!(*values.lock(), vec![j(json!(1))]);
        watch.end_after_delivery();
        let settled = end_of(watch.closed());
        flush().await;
        Ending {
            watch,
            recorded,
            values,
            settled,
            gate,
            returned,
        }
    }

    #[tokio::test]
    async fn ends_ended_only_after_the_running_call_returns_when_nothing_is_pending_detached_then()
    {
        let ending = ending_while_running(None).await;
        assert!(ending.settled.lock().is_none());
        assert_eq!(ending.recorded.detached(), 0);
        ending.release();
        assert_eq!(ending.watch.closed().await, WatchEnd::Ended);
        assert!(ending.returned());
        assert_eq!(*ending.values.lock(), vec![j(json!(1))]);
        assert_eq!(ending.recorded.detached(), 1);
    }

    #[tokio::test]
    async fn ends_listener_error_and_reports_it_when_the_running_call_throws_after_endafterdelivery()
     {
        let failure = error("listener failed");
        let ending = ending_while_running(Some(failure.clone())).await;
        assert!(ending.settled.lock().is_none());
        ending.release();
        assert_eq!(
            ending.watch.closed().await,
            WatchEnd::ListenerError {
                error: failure.clone()
            }
        );
        let reported = ending.recorded.reported();
        assert_eq!(reported.len(), 1);
        assert!(reported[0].ptr_eq(&failure));
        assert_eq!(ending.recorded.detached(), 1);
    }

    #[tokio::test]
    async fn ends_stopped_when_stopped_while_ending_without_awaiting_the_running_call() {
        let ending = ending_while_running(None).await;
        assert_eq!(ending.watch.stop().await, WatchEnd::Stopped);
        assert_eq!(ending.recorded.detached(), 1);
        assert!(!ending.returned());
        ending.release();
        flush().await;
        assert_eq!(ending.watch.closed().await, WatchEnd::Stopped);
    }
}

mod watch_call_objects {
    use super::*;
    use pi_durable_rs_chord::context::{create_context_key, with_abort_signal, with_context_value};
    use pi_durable_rs_js::abort::AbortController;

    /// A frame context carrying `payload` and an abort signal, as a producer's is.
    fn producer_context(payload: Arc<String>) -> Context {
        let controller = AbortController::new();
        with_abort_signal(
            controller.signal(),
            &with_context_value(
                &create_context_key::<Arc<String>>("payload"),
                payload,
                &context(),
            ),
        )
    }

    #[tokio::test]
    async fn hands_a_listener_plain_data_only_kind_value_ops_retired_cloneable_and_serializable() {
        let (watch, _recorded) = recorded_watch(json!({ "n": 0 }));
        let (changes, listener) = recording::<WatchCall<Json>>();
        watch.start(listener).unwrap();
        watch.advance(
            frame(json!({ "n": 1 }), json!([["s", ["n"], 1]])),
            &producer_context(Arc::default()),
        );
        flush().await;
        // Folded: the watch builds the change.
        watch.advance(
            frame(json!({ "n": 2 }), json!([["s", ["n"], 2]])),
            &producer_context(Arc::default()),
        );
        watch.advance(
            retirement(json!({ "n": 2 }), json!([])),
            &producer_context(Arc::default()),
        );
        flush().await;
        let changes = changes.lock().clone();
        assert_eq!(changes.len(), 2);
        for change in &changes {
            let serialized = call_json(change);
            let keys: Vec<&str> = serialized
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(keys, vec!["kind", "value", "ops", "retired"]);
            assert_eq!(call_json(&change.clone()), serialized);
            let text = serde_json::to_string(change).unwrap();
            assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), serialized);
        }
        assert_eq!(
            call_json(&changes[1]),
            json!({ "kind": "value", "value": { "n": 2 }, "ops": [["s", ["n"], 2]], "retired": true })
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn passes_a_frame_delivered_alone_on_as_the_source_made_it() {
        let (watch, _recorded) = recorded_watch(json!(0));
        let (changes, listener) = recording::<WatchCall<Json>>();
        watch.start(listener).unwrap();
        let alone = frame(json!(1), json!([["r", 1]]));
        let alone_ops = value_ops(&alone).clone();
        watch.advance(alone, &context());
        flush().await;
        assert!(Arc::ptr_eq(value_ops(&changes.lock()[0]), &alone_ops));
        assert_eq!(
            call_json(&changes.lock()[0]),
            json!({ "kind": "value", "value": 1, "ops": [["r", 1]], "retired": false })
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn keeps_no_frame_context_alive_through_a_call_a_listener_keeps() {
        let kept_json: Calls<WatchCall<Json>> = Arc::default();
        let kept_native: Calls<NativeWatchCall<f64>> = Arc::default();
        for native in [false, true] {
            let payload = Arc::new("x".repeat(1000));
            let weak = Arc::downgrade(&payload);
            if native {
                let watch = NativeWatch::<f64>::new(0.0, || {}, |_| {}, None);
                let pushed = kept_native.clone();
                watch
                    .start(move |change, _| {
                        pushed.lock().push(change);
                        async { Ok(()) }
                    })
                    .unwrap();
                watch.advance(1.0, &producer_context(payload));
                flush().await;
                let last = call_json(kept_native.lock().last().unwrap());
                let keys: Vec<&str> = last
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect();
                assert_eq!(keys, vec!["kind", "value"]);
                assert_eq!(last, json!({ "kind": "value", "value": 1.0 }));
                watch.stop().await;
            } else {
                let (watch, _recorded) = recorded_watch(json!(0));
                let pushed = kept_json.clone();
                watch
                    .start(move |change, _| {
                        pushed.lock().push(change);
                        async { Ok(()) }
                    })
                    .unwrap();
                watch.advance(
                    frame(json!(1), json!([["r", 1]])),
                    &producer_context(payload),
                );
                flush().await;
                watch.stop().await;
            }
            collect().await;
            assert_eq!(
                kept_json.lock().len() + kept_native.lock().len(),
                if native { 2 } else { 1 }
            );
            assert_eq!(weak.strong_count(), 0);
        }
    }
}

mod watch_ends {
    use super::*;
    use pi_durable_rs_js::abort::AbortController;

    #[tokio::test]
    async fn stops_idempotently_and_rejects_a_repeated_or_late_start() {
        let (watch, recorded) = recorded_watch(json!(0));
        watch.start(|_, _| async { Ok(()) }).unwrap();
        let again = watch.start(|_, _| async { Ok(()) });
        assert_eq!(again.unwrap_err().to_string(), "Watch is already started");
        assert_eq!(watch.stop().await, WatchEnd::Stopped);
        assert_eq!(watch.stop().await, WatchEnd::Stopped);
        assert_eq!(recorded.detached(), 1);

        let (late, _recorded) = recorded_watch(json!(0));
        late.stop().await;
        let started = late.start(|_, _| async { Ok(()) });
        assert_eq!(started.unwrap_err().to_string(), "Watch is stopped");
    }

    #[tokio::test]
    async fn ends_ended_or_failed_from_its_source_dropping_pending_frames() {
        let (watch, _recorded, frames) = collecting_watch(json!(0));
        watch.advance(frame(json!(1), json!([["r", 1]])), &context());
        watch.end(WatchEnd::Ended);
        flush().await;
        assert!(frames.lock().is_empty());
        assert_eq!(watch.closed().await, WatchEnd::Ended);

        let failure = error("source failed");
        let (failed, _recorded) = recorded_watch(json!(0));
        failed.end(WatchEnd::Failed {
            error: failure.clone(),
        });
        failed.end(WatchEnd::Ended);
        assert_eq!(failed.closed().await, WatchEnd::Failed { error: failure });
    }

    #[tokio::test]
    async fn stops_future_delivery_without_aborting_or_awaiting_an_in_flight_callback() {
        let (watch, _recorded) = recorded_watch(json!(0));
        let gate = deferred();
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let calls = calls.clone();
            let gate = gate.clone();
            watch
                .start(on_value(move |value, _, _, _| {
                    let calls = calls.clone();
                    let text = value.to_value().to_string();
                    calls.lock().push(format!("start {text}"));
                    let gate = gate.promise();
                    async move {
                        gate.await;
                        calls.lock().push(format!("end {text}"));
                        Ok(())
                    }
                }))
                .unwrap();
        }
        watch.advance(frame(json!(1), json!([["r", 1]])), &context());
        flush().await;
        watch.advance(frame(json!(2), json!([["r", 2]])), &context());
        assert_eq!(watch.stop().await, WatchEnd::Stopped);
        gate.resolve();
        flush().await;
        assert_eq!(*calls.lock(), vec!["start 1", "end 1"]);
    }

    #[tokio::test]
    async fn ends_aborted_when_its_acquisition_signal_aborts_also_when_already_aborted() {
        let controller = AbortController::new();
        let (watch, recorded) = recorded_watch(json!(0));
        watch.observe_abort(controller.signal()).unwrap();
        let again = watch.observe_abort(controller.signal());
        assert_eq!(
            again.unwrap_err().to_string(),
            "Watch abort is already installed"
        );
        controller.abort(None);
        assert_eq!(watch.closed().await, WatchEnd::Aborted);
        assert_eq!(recorded.detached(), 1);

        let (aborted, _recorded) = recorded_watch(json!(0));
        let already = AbortController::new();
        already.abort(None);
        aborted.observe_abort(already.signal()).unwrap();
        assert_eq!(aborted.closed().await, WatchEnd::Aborted);

        let (direct, _recorded) = recorded_watch(json!(0));
        direct.abort();
        assert_eq!(direct.closed().await, WatchEnd::Aborted);
    }

    #[tokio::test]
    async fn ends_listener_error_on_a_throw_reports_it_and_delivers_nothing_more() {
        let (watch, recorded) = recorded_watch(json!(0));
        let failure = error("listener failed");
        let gate = deferred();
        let values: Arc<Mutex<Vec<Json>>> = Arc::default();
        {
            let values = values.clone();
            let gate = gate.clone();
            let failure = failure.clone();
            watch
                .start(on_value(move |value, _, _, _| {
                    values.lock().push(value);
                    let gate = gate.promise();
                    let failure = failure.clone();
                    async move {
                        gate.await;
                        Err(failure)
                    }
                }))
                .unwrap();
        }
        watch.advance(frame(json!(1), json!([["r", 1]])), &context());
        flush().await;
        watch.advance(frame(json!(2), json!([["r", 2]])), &context());
        gate.resolve();
        assert_eq!(
            watch.closed().await,
            WatchEnd::ListenerError {
                error: failure.clone()
            }
        );
        assert_eq!(*values.lock(), vec![j(json!(1))]);
        let reported = recorded.reported();
        assert_eq!(reported.len(), 1);
        assert!(reported[0].ptr_eq(&failure));
        assert_eq!(recorded.detached(), 1);
    }

    #[tokio::test]
    async fn wraps_a_thrown_non_error_in_an_error() {
        let (watch, _recorded) = recorded_watch(json!(0));
        watch.start(|_, _| async { Err(plain("plain")) }).unwrap();
        watch.advance(frame(json!(1), json!([["r", 1]])), &context());
        let end = watch.closed().await;
        assert_eq!(end.kind(), "listener_error");
        let WatchEnd::ListenerError { error } = end else {
            panic!("expected a listener error");
        };
        assert!(error.is_error());
        assert_eq!(error.to_string(), "plain");
    }
}

mod watch_references {
    use super::*;
    use pi_durable_rs_chord::delta::{Seg, track};
    use pi_durable_rs_js::abort::{AbortController, WeakAbortSignal};
    use std::sync::Weak;

    struct Acquired {
        watch: Watch<Json>,
        source: Weak<Json>,
        listener: Weak<()>,
        signal: WeakAbortSignal,
    }

    /// A watch over a source only its closures reference; `end` ends it before returning.
    async fn acquire(end: impl FnOnce(&Watch<Json>)) -> Acquired {
        let source = Arc::new(j(json!(1)));
        let controller = AbortController::new();
        let detach_source = source.clone();
        let report_source = source.clone();
        let watch = Watch::new(
            j(json!(0)),
            move || drop(detach_source),
            move |_| drop(report_source),
        );
        let token = Arc::new(());
        let listener_token = token.clone();
        watch.observe_abort(controller.signal()).unwrap();
        watch
            .start(move |_, _| {
                let _ = &listener_token;
                async { Ok(()) }
            })
            .unwrap();
        watch.advance(frame(json!(1), json!([["r", 1]])), &context());
        flush().await;
        end(&watch);
        Acquired {
            watch,
            source: Arc::downgrade(&source),
            listener: Arc::downgrade(&token),
            signal: controller.signal().downgrade(),
        }
    }

    #[tokio::test]
    async fn retains_neither_its_source_its_listener_nor_its_signal_once_ended_while_still_referenced()
     {
        // Control: an open watch keeps its source, so the collections below are real.
        let open = acquire(|_| {}).await;
        collect().await;
        assert!(open.source.strong_count() > 0);
        assert!(open.listener.strong_count() > 0);
        assert!(open.signal.upgrade().is_some());
        open.watch.stop().await;

        type End = Box<dyn FnOnce(&Watch<Json>)>;
        let ends: Vec<End> = vec![
            Box::new(|watch| drop(watch.stop())),
            Box::new(|watch| watch.abort()),
            Box::new(|watch| watch.end(WatchEnd::Ended)),
            Box::new(|watch| watch.end_after_delivery()),
        ];
        for end in ends {
            let ended = acquire(end).await;
            flush().await;
            collect().await;
            assert_eq!(ended.source.strong_count(), 0);
            assert_eq!(ended.listener.strong_count(), 0);
            assert!(ended.signal.upgrade().is_none());
            drop(ended.watch);
        }
    }

    #[tokio::test]
    async fn keeps_no_ops_a_fold_or_an_overflow_dropped_while_it_waits() {
        /// Feed an unstarted watch four tracker batches of 4,000 sets each: the third overflows, the fourth is ignored.
        fn overflow() -> (Watch<Json>, Vec<Weak<[Op]>>, Json) {
            let mut initial = pi_durable_rs_chord::delta::JsonObject::new();
            for i in 0..16_000 {
                initial.insert(format!("k{i}"), Json::from(0.0));
            }
            let initial = Json::object(initial);
            let tracker = track(initial.clone());
            let watch = Watch::new(initial, || {}, |_| {});
            let mut batches = Vec::new();
            for round in 0..4 {
                let mut change = tracker.begin_change();
                let state = change.state().unwrap();
                for i in round * 4_000..(round + 1) * 4_000 {
                    state.set(Seg::from(format!("k{i}")), 1.0).unwrap();
                }
                let prepared = change.prepare().unwrap();
                tracker.adopt(&prepared).unwrap();
                let ops: Arc<[Op]> = Arc::from(prepared.ops());
                batches.push(Arc::downgrade(&ops));
                watch.advance(
                    WatchCall::Value {
                        value: tracker.value(),
                        ops,
                        retired: false,
                    },
                    &context(),
                );
            }
            (watch, batches, tracker.value())
        }
        let (watch, batches, newest) = overflow();
        collect().await;
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.strong_count() == 0)
                .collect::<Vec<_>>(),
            vec![true, true, true, true]
        );
        let (changes, listener) = recording::<WatchCall<Json>>();
        watch.start(listener).unwrap();
        flush().await;
        assert_eq!(
            changes.lock().iter().map(call_json).collect::<Vec<_>>(),
            vec![json!({
                "kind": "value",
                "value": newest.to_value(),
                "ops": [["r", newest.to_value()]],
                "retired": false,
            })]
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn delivers_a_native_backlog_that_never_drains_in_order() {
        let watch = NativeWatch::<usize>::new(0, || {}, |_| {}, None);
        let values: Arc<Mutex<Vec<usize>>> = Arc::default();
        let next = Arc::new(AtomicUsize::new(50));
        // Each call queues one more value behind a backlog of 50, so the queue never empties for 1,000 values.
        {
            let values = values.clone();
            let source = watch.clone();
            watch
                .start(on_native_value(move |value, _| {
                    values.lock().push(value);
                    let n = next.load(Ordering::SeqCst);
                    if n < 1_000 {
                        next.store(n + 1, Ordering::SeqCst);
                        source.advance(n, &context());
                    }
                    async { Ok(()) }
                }))
                .unwrap();
        }
        for n in 0..50 {
            watch.advance(n, &context());
        }
        flush().await;
        assert_eq!(*values.lock(), (0..1_000).collect::<Vec<_>>());
        watch.stop().await;
    }

    #[tokio::test]
    async fn releases_its_pending_queue_and_leaf_index_once_delivered_or_ended() {
        /// Two pending frames, folded, whose ops alone reference `payload`; `settle` delivers or ends them.
        async fn pending(
            stop: bool,
        ) -> (Watch<Json>, Weak<pi_durable_rs_chord::delta::JsonObject>) {
            let payload = j(json!({ "big": "x".repeat(1000) }));
            let Json::Object(members) = &payload else {
                unreachable!()
            };
            let weak = Arc::downgrade(members);
            let watch = Watch::new(j(json!(0)), || {}, |_| {});
            let gate = deferred();
            let calls = Arc::new(AtomicUsize::new(0));
            {
                let gate = gate.clone();
                watch
                    .start(move |_, _| {
                        let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                        let gate = gate.promise();
                        async move {
                            if first {
                                gate.await;
                            }
                            Ok(())
                        }
                    })
                    .unwrap();
            }
            watch.advance(frame(json!(1), json!([["s", ["n"], 1]])), &context());
            flush().await;
            watch.advance(
                WatchCall::Value {
                    value: j(json!(2)),
                    ops: Arc::from([Op::Set(vec![Seg::from("o")], payload)]),
                    retired: false,
                },
                &context(),
            );
            watch.advance(frame(json!(3), json!([["s", ["n"], 3]])), &context());
            if stop {
                watch.stop().await;
            } else {
                gate.resolve();
                flush().await;
            }
            (watch, weak)
        }

        let (delivered, payload) = pending(false).await;
        collect().await;
        assert_eq!(payload.strong_count(), 0);
        assert_eq!(delivered.value(), j(json!(3)));

        let (_stopped, payload) = pending(true).await;
        collect().await;
        assert_eq!(payload.strong_count(), 0);
    }
}

mod nativewatch {
    use super::*;
    use pi_durable_rs_chord::context::{create_context_key, with_context_value};

    type Run = Arc<dyn Fn() -> i32 + Send + Sync>;

    #[tokio::test]
    async fn delivers_values_by_identity_in_order_with_a_context_never_inline() {
        let first: Run = Arc::new(|| 1);
        let second: Run = Arc::new(|| 2);
        let watch = NativeWatch::<Run>::new(Arc::new(|| 0), || {}, |_| {}, None);
        let key = create_context_key::<String>("frame");
        type Delivered = Vec<(Run, Option<String>)>;
        let delivered: Arc<Mutex<Delivered>> = Arc::default();
        {
            let delivered = delivered.clone();
            let key = key.clone();
            watch
                .start(on_native_value(move |value: Run, delivery_context| {
                    delivered
                        .lock()
                        .push((value, delivery_context.value(&key).cloned()));
                    async { Ok(()) }
                }))
                .unwrap();
        }
        watch.advance(
            first.clone(),
            &with_context_value(&key, "first".to_owned(), &context()),
        );
        watch.advance(
            second.clone(),
            &with_context_value(&key, "second".to_owned(), &context()),
        );
        assert!(delivered.lock().is_empty());
        flush().await;
        let delivered = delivered.lock();
        assert_eq!(delivered.len(), 2);
        assert!(Arc::ptr_eq(&delivered[0].0, &first));
        assert!(Arc::ptr_eq(&delivered[1].0, &second));
        assert_eq!(
            delivered
                .iter()
                .map(|entry| entry.1.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("first"), Some("second")]
        );
        assert!(Arc::ptr_eq(&watch.value(), &second));
    }

    #[tokio::test]
    async fn collapses_101_pending_values_to_the_newest() {
        let watch = NativeWatch::<i32>::new(0, || {}, |_| {}, None);
        for n in 1..=101 {
            watch.advance(n, &context());
        }
        let values: Arc<Mutex<Vec<i32>>> = Arc::default();
        let pushed = values.clone();
        watch
            .start(on_native_value(move |value, _| {
                pushed.lock().push(value);
                async { Ok(()) }
            }))
            .unwrap();
        flush().await;
        assert_eq!(*values.lock(), vec![101]);
    }

    #[tokio::test]
    async fn collapses_101_pending_values_to_the_value_of_replace() {
        let watch = NativeWatch::<String>::new(
            String::new(),
            || {},
            |_| {},
            Some(Box::new(|| "replacement".to_owned())),
        );
        for n in 1..=101 {
            watch.advance(format!("value {n}"), &context());
        }
        let values: Arc<Mutex<Vec<String>>> = Arc::default();
        let pushed = values.clone();
        watch
            .start(on_native_value(move |value, _| {
                pushed.lock().push(value);
                async { Ok(()) }
            }))
            .unwrap();
        flush().await;
        assert_eq!(*values.lock(), vec!["replacement".to_owned()]);
    }

    #[tokio::test]
    async fn ends_with_every_reason_of_its_lifecycle() {
        let create = || NativeWatch::<i32>::new(0, || {}, |_| {}, None);
        let stopped = create();
        assert_eq!(stopped.stop().await, WatchEnd::Stopped);

        let aborted = create();
        let controller = pi_durable_rs_js::abort::AbortController::new();
        controller.abort(None);
        aborted.observe_abort(controller.signal()).unwrap();
        assert_eq!(aborted.closed().await, WatchEnd::Aborted);

        let ended = create();
        ended.end(WatchEnd::Ended);
        assert_eq!(ended.closed().await, WatchEnd::Ended);

        let finishing = create();
        let finished: Arc<Mutex<Vec<i32>>> = Arc::default();
        finishing.advance(1, &context());
        finishing.advance(2, &context());
        finishing.end_after_delivery();
        finishing.advance(3, &context());
        let pushed = finished.clone();
        finishing
            .start(on_native_value(move |value, _| {
                pushed.lock().push(value);
                async { Ok(()) }
            }))
            .unwrap();
        assert_eq!(finishing.closed().await, WatchEnd::Ended);
        assert_eq!(*finished.lock(), vec![1, 2]);

        let failure = error("source failed");
        let failed = create();
        failed.end(WatchEnd::Failed {
            error: failure.clone(),
        });
        assert_eq!(failed.closed().await, WatchEnd::Failed { error: failure });

        let reported: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
        let pushed = reported.clone();
        let throwing =
            NativeWatch::<i32>::new(0, || {}, move |thrown| pushed.lock().push(thrown), None);
        let failure = error("listener failed");
        let thrown = failure.clone();
        throwing
            .start(move |_, _| {
                let thrown = thrown.clone();
                async move { Err(thrown) }
            })
            .unwrap();
        throwing.advance(1, &context());
        assert_eq!(
            throwing.closed().await,
            WatchEnd::ListenerError {
                error: failure.clone()
            }
        );
        let reported = reported.lock();
        assert_eq!(reported.len(), 1);
        assert!(reported[0].ptr_eq(&failure));
    }

    #[tokio::test]
    async fn delivers_a_failure_as_a_call_stays_open_and_folds_it_with_the_values_around_it() {
        let reported: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
        let pushed = reported.clone();
        let watch = NativeWatch::<i32>::new(0, || {}, move |error| pushed.lock().push(error), None);
        let (calls, listener) = recording::<NativeWatchCall<i32>>();
        watch.start(listener).unwrap();
        watch.advance(1, &context());
        flush().await;
        // Values followed by a failure: the failure; a failure followed by values: the values, in order.
        watch.advance(2, &context());
        watch.advance(3, &context());
        watch.fail(plain("down"), &context());
        flush().await;
        assert_eq!(watch.value(), 1);
        watch.fail(plain("again"), &context());
        watch.advance(4, &context());
        watch.advance(5, &context());
        flush().await;
        assert_eq!(
            calls.lock().iter().map(call_json).collect::<Vec<_>>(),
            vec![
                json!({ "kind": "value", "value": 1 }),
                json!({ "kind": "failed", "error": "down" }),
                json!({ "kind": "value", "value": 4 }),
                json!({ "kind": "value", "value": 5 }),
            ]
        );
        assert_eq!(watch.value(), 5);
        assert!(reported.lock().is_empty());
        watch.stop().await;
    }

    #[tokio::test]
    async fn retains_neither_its_source_nor_its_listener_once_stopped_while_still_referenced() {
        async fn acquire(
            stop: bool,
        ) -> (NativeWatch<i32>, std::sync::Weak<i32>, std::sync::Weak<()>) {
            let source = Arc::new(1);
            let detach_source = source.clone();
            let report_source = source.clone();
            let watch = NativeWatch::<i32>::new(
                0,
                move || drop(detach_source),
                move |_| drop(report_source),
                None,
            );
            let token = Arc::new(());
            let listener_token = token.clone();
            watch
                .start(move |_, _| {
                    let _ = &listener_token;
                    async { Ok(()) }
                })
                .unwrap();
            watch.advance(*source, &context());
            flush().await;
            if stop {
                watch.stop().await;
            }
            (watch, Arc::downgrade(&source), Arc::downgrade(&token))
        }

        let (open, source, _listener) = acquire(false).await;
        collect().await;
        assert!(source.strong_count() > 0);
        open.stop().await;

        let (stopped, source, listener) = acquire(true).await;
        collect().await;
        assert_eq!(source.strong_count(), 0);
        assert_eq!(listener.strong_count(), 0);
        assert_eq!(stopped.value(), 1);
    }
}
