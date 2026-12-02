//! Port of packages/durable/test/harness-signals.test.ts at upstream 0b251093e.
//!
//! Signals and the wakes of parked tasks: delivery results, sleeps on signals and deadlines, `any` waits, kept wakes.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//! - `Answer`, `Ask` and `Parent` are statics built at first use.
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).
//! - Results, outcomes and states are compared as their JSON, with numbers written as JavaScript writes them
//!   ([`js_of`]); an `undefined` wake in an array is `null`.
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle ([`harness_commit`]).
//! - "answers not_found, invalid, ...": the delivery of `{ text: "x", n: NaN }` through an open schema has no Rust
//!   form, since a `serde_json::Value` cannot hold NaN; the other deliveries are checked.
//! - "answers not_found, invalid, ..." and "throws on reading a value of a newer version, or of an older one without
//!   migrate" run their bodies after the open through `Harness::run_on_core`, as upstream's run on the Harness's event
//!   loop: a caller off the core is only resumed before the core's next step (PORTING.md, "Runtime"), and each
//!   delivery must come before the task's handler goes on. "holds no invocation while it waits, and wakes on the first
//!   listed key holding a value" runs its body after the open that way too: a watch delivers on the tokio runtime it is
//!   started on (chord's `watch.rs`), so the task graph's watch, started on the core, has taken the task's sleeping
//!   publication when the test reads `graph.value()`, as upstream's drain microtask has.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use chord::context::Context;
use chord::json::{JsonValue, TypeError};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::errors::ReadAfterWrite;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::types::{
    AnyTask, CommitValue, Conversation, Harness, OnWake, TaskInspectionState, downcast_commit,
};
use pi_durable::signals::{
    SignalDefinition, SignalMigrate, SignalResult, SignalToken, define_signal,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    JoinPolicy, NextTaskState, PhaseHandler, ROOT_CONVERSATION_ID, Session, Storage, StorageWrite,
    Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskRecord, TaskRuntime, TaskState,
    TaskStatus, Tx, WakeReason,
};
use pi_js::AbortReason;
use pi_schema::builders::{Schema, bigint, bytes, int, obj, str, unsafe_};
use serde_json::json;

use crate::session_support::{ControlledStorage, assert_match_object, context, message};
use crate::task_support::{
    OpenTasksOptions, aborted, aborted_with, completed, eventually, open_tasks,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// `value` with its numbers as JavaScript writes them, so `2000.0` equals `2000`.
fn js_of<T: serde::Serialize>(value: &T) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(&serde_json::to_value(value).unwrap())).unwrap()
}

fn handler<F, Fut>(f: F) -> Handler
where
    F: Fn(TaskRecord, Runtime, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |task, runtime, phase_context| f(task, runtime, phase_context).boxed())
}

/// `runtime.commit(() => next, ctx)`.
async fn commit_next(
    runtime: &Runtime,
    commit_context: &Context,
    next: NextTaskState,
) -> Result<(), AbortReason> {
    runtime
        .commit(
            Box::new(move |_tx, _current| async move { Ok(Some(next)) }.boxed()),
            commit_context,
            None,
        )
        .await
}

/// A task of `phases` starting at `initial`, whose abort handler commits `abortedWith("test")`.
fn define(name: &str, initial: &str, phases: Vec<(&str, Handler)>) -> JsonTask {
    let initial = initial.to_owned();
    let phases: IndexMap<String, Handler> = phases
        .into_iter()
        .map(|(name, handler)| (name.to_owned(), handler))
        .collect();
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(move |_| Ok(json!({ "phase": initial }))),
        phases,
        abort: handler(|_task, runtime, ctx| async move {
            commit_next(&runtime, &ctx, aborted_with("test")).await
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

fn running(checkpoint: JsonValue) -> NextTaskState {
    NextTaskState::Running { checkpoint }
}

/// A sleep at `checkpoint` on `Answer` under `keys`, until `until` when given.
fn sleeping(checkpoint: JsonValue, keys: &[&str], until: Option<f64>) -> NextTaskState {
    NextTaskState::Sleeping {
        checkpoint,
        until,
        signals: Some(keys.iter().map(|key| answer().key(key).unwrap()).collect()),
    }
}

fn string_error(error: TypeError) -> String {
    error.message
}

static ANSWER: LazyLock<SignalToken> = LazyLock::new(|| {
    define_signal(SignalDefinition {
        name: "test.answer".to_owned(),
        version: 1,
        schema: obj([("text", str().into())]),
        migrate: None,
    })
    .expect("a valid signal")
});

fn answer() -> &'static SignalToken {
    &ANSWER
}

fn keys_of(input: &JsonValue) -> Vec<String> {
    input["keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|key| key.as_str().unwrap().to_owned())
        .collect()
}

/// Sleeps on `Answer` under `keys` (and `until`), then completes with its wake and every key's state (`null`: none).
static ASK: LazyLock<JsonTask> = LazyLock::new(|| {
    define(
        "test.ask",
        "ask",
        vec![
            (
                "ask",
                handler(|task, runtime, ctx| async move {
                    let keys = keys_of(&task.input);
                    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
                    let until = task.input.get("until").and_then(JsonValue::as_f64);
                    commit_next(
                        &runtime,
                        &ctx,
                        sleeping(json!({ "phase": "answered" }), &keys, until),
                    )
                    .await
                }),
            ),
            (
                "answered",
                handler(|task, runtime, ctx| async move {
                    let mut states = Vec::new();
                    for key in keys_of(&task.input) {
                        let state = runtime.read_signal(answer(), &key, &ctx).await?;
                        states.push(serde_json::to_value(state).unwrap());
                    }
                    let mut result = serde_json::Map::new();
                    if let Some(wake) = wake_of(Some(&task.state)) {
                        result.insert("wake".to_owned(), serde_json::to_value(wake).unwrap());
                    }
                    result.insert("states".to_owned(), JsonValue::Array(states));
                    commit_next(&runtime, &ctx, completed(JsonValue::Object(result))).await
                }),
            ),
        ],
    )
});

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// `harness.commit(change, context)`; the commit takes its place on the line at the call.
fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
}

/// Create `task` with `input` in the root conversation, owned by it.
async fn create(harness: &dyn Harness, task: &JsonTask, input: JsonValue) -> TaskId {
    let root = harness.root(&context(), None).await.unwrap();
    let task = task.clone();
    commit(root.as_ref(), move |tx| {
        async move {
            tx.create_task(&task, input, TaskOptions::new(TaskOwnership::Conversation))
                .await
        }
        .boxed()
    })
    .await
    .unwrap()
}

async fn start(harness: &dyn Harness, input: JsonValue) -> TaskId {
    create(harness, &ASK, input).await
}

async fn status_of(harness: &dyn Harness, id: TaskId) -> Option<TaskStatus> {
    harness
        .get_task(id, &context())
        .await
        .unwrap()
        .map(|task| task.state.status())
}

/// Poll until task `id` has `status`.
#[track_caller]
fn until_status(
    harness: &Arc<dyn Harness>,
    id: TaskId,
    status: TaskStatus,
) -> impl std::future::Future<Output = ()> + '_ {
    eventually(move || {
        let harness = harness.clone();
        async move { status_of(harness.as_ref(), id).await == Some(status) }.boxed()
    })
}

/// The wake of a `pending` or `running` state.
fn wake_of(state: Option<&TaskState>) -> Option<WakeReason> {
    match state {
        Some(TaskState::Pending { wake, .. } | TaskState::Running { wake, .. }) => wake.clone(),
        _ => None,
    }
}

async fn signal(
    harness: &dyn Harness,
    id: TaskId,
    token: &SignalToken,
    key: &str,
    value: JsonValue,
) -> SignalResult {
    harness
        .signal(id, token, key, value, &context())
        .await
        .unwrap()
}

/// The outcome of task `id` once terminal, as JSON.
async fn outcome(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let receipt = harness.wait_for_task(id, &context()).await.unwrap();
    js_of(&receipt)["state"]["outcome"].clone()
}

async fn task_state(harness: &dyn Harness, id: TaskId) -> JsonValue {
    js_of(
        &harness
            .get_task(id, &context())
            .await
            .unwrap()
            .expect("the task")
            .state,
    )
}

fn wake_json(harness: &dyn Harness) -> JsonValue {
    js_of(&harness.wake())
}

/// The Harness clock, set by the test.
#[derive(Clone)]
struct Clock(Arc<Mutex<f64>>);

impl Clock {
    fn new(now: f64) -> Self {
        Self(Arc::new(Mutex::new(now)))
    }

    fn set(&self, now: f64) {
        *self.0.lock() = now;
    }

    fn now(&self) -> Arc<dyn Fn() -> f64 + Send + Sync> {
        let clock = self.0.clone();
        Arc::new(move || *clock.lock())
    }
}

fn no_wake() -> OnWake {
    Arc::new(|_| Ok(()))
}

/// `{ onWake: () => {} }`, with `now` when given.
fn wake_options(clock: Option<&Clock>) -> OpenTasksOptions {
    OpenTasksOptions {
        now: clock.map(Clock::now),
        on_wake: Some(no_wake()),
        ..OpenTasksOptions::default()
    }
}

async fn open(
    storage: Arc<dyn Storage>,
    list: &[&JsonTask],
    options: OpenTasksOptions,
) -> Arc<dyn Harness> {
    let tasks = list
        .iter()
        .map(|task| AnyTask::new((*task).clone()))
        .collect();
    open_tasks(storage, tasks, options).await.unwrap().harness
}

async fn open_memory(list: &[&JsonTask]) -> Arc<dyn Harness> {
    open(
        Arc::new(MemoryStorage::new()),
        list,
        OpenTasksOptions::default(),
    )
    .await
}

/// A SQLite file in a temporary directory, removed when dropped.
struct Sqlite {
    _directory: tempfile::TempDir,
    path: PathBuf,
}

fn sqlite_path() -> Sqlite {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-signals-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    Sqlite {
        _directory: directory,
        path,
    }
}

async fn sqlite(path: &Sqlite) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(&path.path, Default::default())
            .await
            .expect("the storage opens"),
    )
}

fn push(log: &Mutex<Vec<String>>, error: &AbortReason) {
    log.lock().push(message(error));
}

mod definesignal {
    use super::*;

    fn define(name: &str, version: u32, schema: Schema) -> Result<SignalToken, TypeError> {
        define_signal(SignalDefinition {
            name: name.to_owned(),
            version,
            schema,
            migrate: None,
        })
    }

    #[track_caller]
    fn assert_refused(result: Result<SignalToken, TypeError>, pattern: &str) {
        let message = string_error(result.expect_err("refused"));
        assert!(message.contains(pattern), "{message:?} has no {pattern:?}");
    }

    #[test]
    fn rejects_names_with_a_slash_bad_versions_non_json_schemas_and_empty_keys() {
        assert_refused(define("a/b", 1, str().typed()), "without \"/\"");
        assert_refused(define("a", 0, str().typed()), "positive integer");
        assert_refused(define("a", 1, obj([("n", bigint().into())])), "bigint");
        assert_refused(define("a", 1, obj([("b", bytes().into())])), "bytes");
        let dependent = json!({
            "type": "object",
            "dependencies": { "a": ["b"], "b": obj([("n", bigint().into())]).into_value() },
        });
        assert_refused(define("a", 1, unsafe_(dependent)), "bigint");
        // Annotations are values, not schemas.
        assert!(
            define(
                "a",
                1,
                obj([("type", str().into())]).examples([json!({ "type": "bigint" })]),
            )
            .is_ok()
        );
        let empty = answer().key("").expect_err("refused").message;
        assert!(empty.contains("non-empty"), "{empty}");
        assert_eq!(
            serde_json::to_value(answer().key("k").unwrap()).unwrap(),
            json!({ "signal": "test.answer", "key": "k" })
        );
    }
}

mod delivery {
    use super::*;

    #[tokio::test]
    async fn answers_not_found_invalid_delivered_duplicate_and_closed() {
        let harness = open_memory(&[&ASK]).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: each delivery's continuation
        // comes before the core's next step, so the second delivery to `a` comes before the task's handler goes on
        // with the first, and is a duplicate.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let id = start(harness.as_ref(), json!({ "keys": ["a"] })).await;
                let h = harness.as_ref();
                assert_eq!(
                    signal(h, TaskId(999_999), answer(), "a", json!({ "text": "x" })).await,
                    SignalResult::NotFound
                );
                assert_eq!(
                    signal(h, id, answer(), "a", json!({ "text": 1 })).await,
                    SignalResult::Invalid
                );
                // Upstream also delivers `{ text: "x", n: NaN }` through an open schema: a JSON value cannot hold NaN.
                assert_eq!(
                    signal(h, id, answer(), "a", json!({ "text": "yes" })).await,
                    SignalResult::Delivered
                );
                assert_eq!(
                    signal(h, id, answer(), "a", json!({ "text": "again" })).await,
                    SignalResult::Duplicate
                );
                assert_match_object(&outcome(h, id).await, &json!({ "status": "completed" }));
                assert_eq!(
                    signal(h, id, answer(), "b", json!({ "text": "late" })).await,
                    SignalResult::Closed
                );
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn answers_closed_for_an_abort_marked_task() {
        let harness = open_memory(&[&ASK]).await;
        let id = start(harness.as_ref(), json!({ "keys": ["a"] })).await;
        harness.abort_task(id, &context()).await.unwrap();
        assert_eq!(
            signal(
                harness.as_ref(),
                id,
                answer(),
                "a",
                json!({ "text": "yes" })
            )
            .await,
            SignalResult::Closed
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn decides_deliveries_started_together_in_one_commit_against_each_other() {
        let harness = open_memory(&[&ASK]).await;
        let id = start(harness.as_ref(), json!({ "keys": ["a", "b"] })).await;
        let results = harness_commit(harness.as_ref(), move |tx| {
            async move {
                let (first, second, bee) = futures::join!(
                    tx.signal(id, answer(), "a", json!({ "text": "first" })),
                    tx.signal(id, answer(), "a", json!({ "text": "second" })),
                    tx.signal(id, answer(), "b", json!({ "text": "bee" })),
                );
                Ok(vec![first?, second?, bee?])
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            results,
            vec![
                SignalResult::Delivered,
                SignalResult::Duplicate,
                SignalResult::Delivered
            ]
        );
        assert_match_object(
            &outcome(harness.as_ref(), id).await,
            &json!({
                "result": {
                    "states": [
                        { "kind": "value", "value": { "text": "first" } },
                        { "kind": "value", "value": { "text": "bee" } },
                    ],
                },
            }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_the_task_so_it_throws_readafterwrite_after_a_table_write() {
        let harness = open_memory(&[&ASK]).await;
        let id = start(harness.as_ref(), json!({ "keys": ["a"] })).await;
        let second = harness_commit(harness.as_ref(), move |tx| {
            async move {
                tx.signal(id, answer(), "a", json!({ "text": "one" }))
                    .await?;
                tx.signal(id, answer(), "b", json!({ "text": "two" }))
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await;
        let error = second.expect_err("ReadAfterWrite");
        assert!(
            error.downcast_ref::<ReadAfterWrite>().is_some(),
            "not ReadAfterWrite: {error}"
        );
        harness.close(&context()).await.unwrap();
    }
}

mod sleeping_on_signals {
    use super::*;

    #[tokio::test]
    async fn keeps_a_value_delivered_before_the_sleep_which_then_wakes_at_once() {
        let harness = open_memory(&[&ASK]).await;
        let id = start(harness.as_ref(), json!({ "keys": ["a"] })).await;
        // Not running yet: the value waits in the task.
        assert_eq!(
            signal(
                harness.as_ref(),
                id,
                answer(),
                "a",
                json!({ "text": "early" })
            )
            .await,
            SignalResult::Delivered
        );
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({
                "status": "completed",
                "result": {
                    "wake": { "reason": "signal", "signal": "test.answer", "key": "a" },
                    "states": [{ "kind": "value", "value": { "text": "early" } }],
                },
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn holds_no_invocation_while_it_waits_and_wakes_on_the_first_listed_key_holding_a_value()
    {
        let harness = open(Arc::new(MemoryStorage::new()), &[&ASK], wake_options(None)).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the graph's watch delivers on
        // the runtime it is started on, so started on the core it takes each publication before the reads that see it.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let graph = harness.watch_task_graph(&context()).await.unwrap();
                graph
                    .start(Arc::new(|_call, _context| async { Ok(()) }.boxed()))
                    .unwrap();
                let id = start(harness.as_ref(), json!({ "keys": ["a", "b"] })).await;
                harness.resume().unwrap();
                until_status(&harness, id, TaskStatus::Sleeping).await;
                eventually(|| !harness.wake().active).await;
                assert_eq!(
                    js_of(
                        &graph
                            .value()
                            .tasks
                            .get(&id.to_string())
                            .expect("the task")
                            .state
                    ),
                    json!({
                        "status": "sleeping",
                        "phase": "answered",
                        "signals": [
                            { "signal": "test.answer", "key": "a" },
                            { "signal": "test.answer", "key": "b" },
                        ],
                    })
                );
                graph.stop().await;
                // Without `until` there is no deadline to wake for.
                assert_eq!(wake_json(harness.as_ref()), json!({ "active": false }));
                let inspection = harness.inspect(&context()).await.unwrap();
                let state = &inspection
                    .tasks
                    .iter()
                    .find(|task| task.record.id == id)
                    .expect("the task")
                    .state;
                assert!(
                    matches!(state, TaskInspectionState::Sleeping { until: None }),
                    "{state:?}"
                );
                assert_eq!(
                    signal(
                        harness.as_ref(),
                        id,
                        answer(),
                        "b",
                        json!({ "text": "bee" })
                    )
                    .await,
                    SignalResult::Delivered
                );
                assert_eq!(
                    outcome(harness.as_ref(), id).await,
                    json!({
                        "status": "completed",
                        "result": {
                            "wake": { "reason": "signal", "signal": "test.answer", "key": "b" },
                            "states": [null, { "kind": "value", "value": { "text": "bee" } }],
                        },
                    })
                );
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn expires_its_keys_at_the_deadline_so_a_late_delivery_is_closed() {
        let clock = Clock::new(1_000.0);
        let harness = open(
            Arc::new(MemoryStorage::new()),
            &[&ASK],
            wake_options(Some(&clock)),
        )
        .await;
        let id = start(harness.as_ref(), json!({ "keys": ["a"], "until": 2_000 })).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        eventually(|| !harness.wake().active).await;
        assert_eq!(
            wake_json(harness.as_ref()),
            json!({ "active": false, "at": 2_000 })
        );
        clock.set(2_000.0);
        harness.resume().unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({
                "status": "completed",
                "result": { "wake": { "reason": "expired" }, "states": [{ "kind": "expired" }] },
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_a_delivery_after_the_deadline_closed_and_expires_the_key_before_the_sleep_is_reserved()
     {
        let clock = Clock::new(1_000.0);
        let harness = open(
            Arc::new(MemoryStorage::new()),
            &[&ASK],
            wake_options(Some(&clock)),
        )
        .await;
        let id = start(harness.as_ref(), json!({ "keys": ["a"], "until": 2_000 })).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        // Due, but no pass ran since: the delivery itself finds the deadline passed.
        clock.set(2_500.0);
        assert_eq!(
            signal(
                harness.as_ref(),
                id,
                answer(),
                "a",
                json!({ "text": "late" })
            )
            .await,
            SignalResult::Closed
        );
        assert_match_object(
            &outcome(harness.as_ref(), id).await,
            &json!({ "result": { "wake": { "reason": "expired" }, "states": [{ "kind": "expired" }] } }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_sleep_on_a_key_that_already_woke_a_wait_and_one_without_until_or_signals() {
        let outcomes: Arc<Mutex<Vec<String>>> = Arc::default();
        let kept = outcomes.clone();
        let twice = define(
            "test.twice",
            "first",
            vec![
                (
                    "first",
                    handler(|task, runtime, ctx| async move {
                        let next = if task.input["signals"] == json!(true) {
                            sleeping(json!({ "phase": "second" }), &["a"], None)
                        } else {
                            NextTaskState::Sleeping {
                                checkpoint: json!({ "phase": "second" }),
                                until: None,
                                signals: None,
                            }
                        };
                        commit_next(&runtime, &ctx, next).await
                    }),
                ),
                (
                    "second",
                    handler(move |_task, runtime, ctx| {
                        let outcomes = kept.clone();
                        async move {
                            let next = sleeping(json!({ "phase": "first" }), &["a"], None);
                            if let Err(error) = commit_next(&runtime, &ctx, next).await {
                                push(&outcomes, &error);
                                commit_next(&runtime, &ctx, completed(JsonValue::Null)).await?;
                            }
                            Ok(())
                        }
                    }),
                ),
            ],
        );
        let harness = open_memory(&[&twice]).await;
        let consumed = create(harness.as_ref(), &twice, json!({ "signals": true })).await;
        signal(
            harness.as_ref(),
            consumed,
            answer(),
            "a",
            json!({ "text": "once" }),
        )
        .await;
        harness.wait_for_task(consumed, &context()).await.unwrap();
        assert_eq!(
            *outcomes.lock(),
            vec![format!(
                "Task {consumed} cannot sleep on signal test.answer key a: it already woke a wait"
            )]
        );
        let empty = create(harness.as_ref(), &twice, json!({ "signals": false })).await;
        assert_match_object(
            &outcome(harness.as_ref(), empty).await,
            &json!({
                "status": "faulted",
                "error": { "message": format!("Task {empty} cannot sleep without until or signals") },
            }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn wakes_on_the_first_listed_key_in_order_and_keeps_the_other_key_s_value_for_a_later_sleep()
     {
        let two = define(
            "test.two",
            "first",
            vec![
                (
                    "first",
                    handler(|_task, runtime, ctx| async move {
                        let next =
                            sleeping(json!({ "phase": "second", "wakes": [] }), &["a", "b"], None);
                        commit_next(&runtime, &ctx, next).await
                    }),
                ),
                (
                    "second",
                    handler(|task, runtime, ctx| async move {
                        let wake = serde_json::to_value(wake_of(Some(&task.state))).unwrap();
                        let next =
                            sleeping(json!({ "phase": "done", "wakes": [wake] }), &["b"], None);
                        commit_next(&runtime, &ctx, next).await
                    }),
                ),
                (
                    "done",
                    handler(|task, runtime, ctx| async move {
                        let mut wakes = task.state.checkpoint().unwrap()["wakes"]
                            .as_array()
                            .unwrap()
                            .clone();
                        wakes.push(serde_json::to_value(wake_of(Some(&task.state))).unwrap());
                        commit_next(&runtime, &ctx, completed(JsonValue::Array(wakes))).await
                    }),
                ),
            ],
        );
        let harness = open_memory(&[&two]).await;
        let id = create(harness.as_ref(), &two, JsonValue::Null).await;
        // Both before the first sleep; `b` is delivered first, but `a` is listed first.
        harness_commit(harness.as_ref(), move |tx| {
            async move { tx.signal(id, answer(), "b", json!({ "text": "bee" })).await }.boxed()
        })
        .await
        .unwrap();
        harness_commit(harness.as_ref(), move |tx| {
            async move { tx.signal(id, answer(), "a", json!({ "text": "ay" })).await }.boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({
                "status": "completed",
                "result": [
                    { "reason": "signal", "signal": "test.answer", "key": "a" },
                    { "reason": "signal", "signal": "test.answer", "key": "b" },
                ],
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_sleep_on_a_key_that_expired() {
        let clock = Clock::new(1_000.0);
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        let kept = errors.clone();
        let again = define(
            "test.again",
            "first",
            vec![
                (
                    "first",
                    handler(|_task, runtime, ctx| async move {
                        let next = sleeping(json!({ "phase": "second" }), &["a"], Some(2_000.0));
                        commit_next(&runtime, &ctx, next).await
                    }),
                ),
                (
                    "second",
                    handler(move |_task, runtime, ctx| {
                        let errors = kept.clone();
                        async move {
                            let next = sleeping(json!({ "phase": "first" }), &["a"], None);
                            if let Err(error) = commit_next(&runtime, &ctx, next).await {
                                push(&errors, &error);
                            }
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }
                    }),
                ),
            ],
        );
        let harness = open(
            Arc::new(MemoryStorage::new()),
            &[&again],
            wake_options(Some(&clock)),
        )
        .await;
        let id = create(harness.as_ref(), &again, JsonValue::Null).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        clock.set(2_000.0);
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            *errors.lock(),
            vec![format!(
                "Task {id} cannot sleep on signal test.answer key a: it expired"
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_a_sleep_on_signals_at_once_when_aborted() {
        let harness = open_memory(&[&ASK]).await;
        let id = start(harness.as_ref(), json!({ "keys": ["a"] })).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        harness.abort_task(id, &context()).await.unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "test" })
        );
        harness.close(&context()).await.unwrap();
    }

    fn versioned(
        name: &str,
        version: u32,
        schema: Schema,
        migrate: Option<SignalMigrate<JsonValue>>,
    ) -> SignalToken {
        define_signal(SignalDefinition {
            name: name.to_owned(),
            version,
            schema,
            migrate,
        })
        .expect("a valid signal")
    }

    #[tokio::test]
    async fn throws_on_reading_a_value_of_a_newer_version_or_of_an_older_one_without_migrate() {
        let v1 = versioned("test.versioned", 1, obj([("n", int().into())]), None);
        let v2 = versioned("test.versioned", 2, obj([("n", int().into())]), None);
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        let read = {
            let (errors, v1, v2) = (errors.clone(), v1.clone(), v2.clone());
            define(
                "test.read-versions",
                "read",
                vec![(
                    "read",
                    handler(move |task, runtime, ctx| {
                        let errors = errors.clone();
                        let token = if task.input["token"] == json!(1) {
                            v1.clone()
                        } else {
                            v2.clone()
                        };
                        async move {
                            if let Err(error) = runtime.read_signal(&token, "k", &ctx).await {
                                push(&errors, &error);
                            }
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }
                    }),
                )],
            )
        };
        let harness = open_memory(&[&read]).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: each task's signal is committed
        // before the core runs the task's read.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let newer = create(harness.as_ref(), &read, json!({ "token": 1 })).await;
                signal(harness.as_ref(), newer, &v2, "k", json!({ "n": 2 })).await;
                let older = create(harness.as_ref(), &read, json!({ "token": 2 })).await;
                signal(harness.as_ref(), older, &v1, "k", json!({ "n": 1 })).await;
                harness.wait_for_task(newer, &context()).await.unwrap();
                harness.wait_for_task(older, &context()).await.unwrap();
                assert_eq!(
                    *errors.lock(),
                    vec![
                        "Signal test.versioned value has version 2, newer than 1".to_owned(),
                        "Signal test.versioned has no migration from version 1".to_owned(),
                    ]
                );
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn migrates_a_value_stored_by_an_older_version_when_it_is_read() {
        let old = versioned("test.count", 1, obj([("n", str().into())]), None);
        let new = versioned(
            "test.count",
            2,
            obj([("n", int().into())]),
            Some(Arc::new(|value, _from_version| {
                let n: f64 = value["n"].as_str().unwrap().parse().unwrap();
                Ok(json!({ "n": n }))
            })),
        );
        let reads: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let read = {
            let (reads, new) = (reads.clone(), new.clone());
            define(
                "test.read",
                "read",
                vec![(
                    "read",
                    handler(move |_task, runtime, ctx| {
                        let (reads, new) = (reads.clone(), new.clone());
                        async move {
                            let state = runtime.read_signal(&new, "k", &ctx).await?;
                            reads.lock().push(js_of(&state));
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }
                    }),
                )],
            )
        };
        let harness = open_memory(&[&read]).await;
        let id = create(harness.as_ref(), &read, JsonValue::Null).await;
        assert_eq!(
            signal(harness.as_ref(), id, &old, "k", json!({ "n": "42" })).await,
            SignalResult::Delivered
        );
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            *reads.lock(),
            vec![json!({ "kind": "value", "value": { "n": 42 } })]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn composes_a_signal_with_the_task_s_own_state_change_in_one_commit() {
        let own = define(
            "test.self",
            "start",
            vec![
                (
                    "start",
                    handler(|_task, runtime, ctx| async move {
                        let task_id = runtime.task_id();
                        runtime
                            .commit(
                                Box::new(move |tx, _current| {
                                    async move {
                                        assert_eq!(
                                            tx.signal(
                                                task_id,
                                                answer(),
                                                "self",
                                                json!({ "text": "me" })
                                            )
                                            .await?,
                                            SignalResult::Delivered
                                        );
                                        Ok(Some(sleeping(
                                            json!({ "phase": "woke" }),
                                            &["self"],
                                            None,
                                        )))
                                    }
                                    .boxed()
                                }),
                                &ctx,
                                None,
                            )
                            .await
                    }),
                ),
                (
                    "woke",
                    handler(|task, runtime, ctx| async move {
                        let wake = serde_json::to_value(wake_of(Some(&task.state))).unwrap();
                        commit_next(&runtime, &ctx, completed(wake)).await
                    }),
                ),
            ],
        );
        let harness = open_memory(&[&own]).await;
        let id = create(harness.as_ref(), &own, JsonValue::Null).await;
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({
                "status": "completed",
                "result": { "reason": "signal", "signal": "test.answer", "key": "self" },
            })
        );
        harness.close(&context()).await.unwrap();
    }
}

/// Waits `any` on two `Ask` children; once woken, aborts the one still live and completes with its wake.
static PARENT: LazyLock<JsonTask> = LazyLock::new(|| {
    define(
        "test.any",
        "spawn",
        vec![
            (
                "spawn",
                handler(|_task, runtime, ctx| async move {
                    let task_id = runtime.task_id();
                    runtime
                        .commit(
                            Box::new(move |tx, _current| {
                                async move {
                                    let own = TaskOptions::new(TaskOwnership::Task { task_id });
                                    let first = tx
                                        .create_task(&*ASK, json!({ "keys": ["a"] }), own.clone())
                                        .await?;
                                    let second = tx
                                        .create_task(&*ASK, json!({ "keys": ["a"] }), own)
                                        .await?;
                                    let on = vec![first, second];
                                    Ok(Some(NextTaskState::Waiting {
                                        checkpoint: json!({ "phase": "joined", "on": on }),
                                        on,
                                        policy: JoinPolicy::Any,
                                    }))
                                }
                                .boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await
                }),
            ),
            (
                "joined",
                handler(|task, runtime, ctx| async move {
                    let wake = serde_json::to_value(wake_of(Some(&task.state))).unwrap();
                    let on: Vec<TaskId> =
                        serde_json::from_value(task.state.checkpoint().unwrap()["on"].clone())
                            .unwrap();
                    for id in on {
                        runtime.abort_owned(id, &ctx).await?;
                    }
                    commit_next(&runtime, &ctx, completed(wake)).await
                }),
            ),
        ],
    )
});

/// Start `Parent` and wait until it waits on its two children, both asleep; returns its ID and theirs.
async fn start_parent(harness: &Arc<dyn Harness>) -> (TaskId, TaskId, TaskId) {
    let id = create(harness.as_ref(), &PARENT, JsonValue::Null).await;
    harness.resume().unwrap();
    until_status(harness, id, TaskStatus::Waiting).await;
    let record = harness.get_task(id, &context()).await.unwrap().unwrap();
    let TaskState::Waiting { on, .. } = record.state else {
        panic!("not waiting: {:?}", record.state);
    };
    let [first, second] = on[..] else {
        panic!("two children: {on:?}");
    };
    until_status(harness, first, TaskStatus::Sleeping).await;
    until_status(harness, second, TaskStatus::Sleeping).await;
    (id, first, second)
}

mod waits_with_policy_any {
    use super::*;

    #[tokio::test]
    async fn resumes_once_one_task_in_on_is_terminal_with_the_ended_ones_as_its_wake() {
        let harness = open_memory(&[&ASK, &PARENT]).await;
        let (id, first, second) = start_parent(&harness).await;
        signal(
            harness.as_ref(),
            second,
            answer(),
            "a",
            json!({ "text": "done" }),
        )
        .await;
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "completed", "result": { "reason": "tasks", "ended": [second.0] } })
        );
        assert_match_object(
            &task_state(harness.as_ref(), first).await,
            &json!({ "outcome": { "status": "aborted" } }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn is_active_in_wake_once_a_task_in_on_is_terminal_not_while_all_are_live() {
        let storage = Arc::new(ControlledStorage::new());
        let harness = open(
            storage.clone(),
            &[&ASK, &PARENT],
            OpenTasksOptions::default(),
        )
        .await;
        let (id, first, _second) = start_parent(&harness).await;
        harness.close(&context()).await.unwrap();
        // Reopened paused, without `Ask`: the children are blocked, and only the waiter can become active.
        storage.reopen();
        let harness = open(storage.clone(), &[&PARENT], wake_options(None)).await;
        eventually(|| !harness.wake().active).await;
        assert_eq!(wake_json(harness.as_ref()), json!({ "active": false }));
        // Aborting a blocked child settles it `orphaned` at once, without scheduling.
        harness.abort_task(first, &context()).await.unwrap();
        assert_eq!(
            status_of(harness.as_ref(), first).await,
            Some(TaskStatus::Terminal)
        );
        eventually(|| harness.wake().active).await;
        harness.resume().unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "completed", "result": { "reason": "tasks", "ended": [first.0] } })
        );
        harness.close(&context()).await.unwrap();
    }
}

mod wakes {
    use super::*;

    #[tokio::test]
    async fn keeps_a_sleep_on_signals_asleep_across_reopen_active_once_a_value_is_delivered() {
        let path = sqlite_path();
        let harness = open(sqlite(&path).await, &[&ASK], wake_options(None)).await;
        let id = start(harness.as_ref(), json!({ "keys": ["a"] })).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        harness.close(&context()).await.unwrap();
        let harness = open(sqlite(&path).await, &[&ASK], wake_options(None)).await;
        // Scheduling is paused: once open's recovery pass landed, the sleep needs no process.
        eventually(|| !harness.wake().active).await;
        assert_eq!(wake_json(harness.as_ref()), json!({ "active": false }));
        // A commit of its own delivers without enabling scheduling: the task can run now.
        harness_commit(harness.as_ref(), move |tx| {
            async move {
                tx.signal(id, answer(), "a", json!({ "text": "later" }))
                    .await
            }
            .boxed()
        })
        .await
        .unwrap();
        eventually(|| harness.wake().active).await;
        harness.resume().unwrap();
        assert_match_object(
            &outcome(harness.as_ref(), id).await,
            &json!({ "result": { "states": [{ "kind": "value", "value": { "text": "later" } }] } }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn counts_no_progress_for_a_woken_task_that_commits_its_checkpoint_again() {
        let path = sqlite_path();
        let restarts: Arc<Mutex<Vec<Option<u32>>>> = Arc::default();
        let again = {
            let (woke, next) = (restarts.clone(), restarts.clone());
            define(
                "test.recommit",
                "woke",
                vec![
                    (
                        "woke",
                        handler(move |_task, runtime, ctx| {
                            let restarts = woke.clone();
                            async move {
                                commit_next(&runtime, &ctx, running(json!({ "phase": "woke" })))
                                    .await?;
                                let record = runtime.get_task(runtime.task_id(), &ctx).await?;
                                restarts
                                    .lock()
                                    .push(record.as_ref().and_then(|record| record.restarts));
                                assert_eq!(
                                    wake_of(record.as_ref().map(|record| &record.state)),
                                    Some(WakeReason::Time)
                                );
                                commit_next(&runtime, &ctx, running(json!({ "phase": "next" })))
                                    .await
                            }
                        }),
                    ),
                    (
                        "next",
                        handler(move |_task, runtime, ctx| {
                            let restarts = next.clone();
                            async move {
                                let record = runtime.get_task(runtime.task_id(), &ctx).await?;
                                restarts
                                    .lock()
                                    .push(record.and_then(|record| record.restarts));
                                commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                            }
                        }),
                    ),
                ],
            )
        };
        let first = open(sqlite(&path).await, &[&again], OpenTasksOptions::default()).await;
        first.root(&context(), None).await.unwrap();
        first.close(&context()).await.unwrap();
        // A woken task cut off by a crash: `running` with its wake, as a dead process left it.
        let storage = sqlite(&path).await;
        let id = TaskId(storage.mint_id().await.unwrap());
        let record: TaskRecord = serde_json::from_value(json!({
            "id": id,
            "conversationId": ROOT_CONVERSATION_ID,
            "kind": "test.recommit",
            "version": 1,
            "input": null,
            "background": false,
            "abortRequested": false,
            "state": { "status": "running", "checkpoint": { "phase": "woke" }, "wake": { "reason": "time" } },
        }))
        .unwrap();
        commit_writes(
            storage.as_ref(),
            vec![StorageWrite::Task {
                value: Box::new(record),
            }],
            &context(),
        )
        .await
        .unwrap();
        let harness = open(storage, &[&again], OpenTasksOptions::default()).await;
        assert_eq!(
            task_state(harness.as_ref(), id).await,
            json!({ "status": "pending", "checkpoint": { "phase": "woke" }, "wake": { "reason": "time" } })
        );
        harness.wait_for_task(id, &context()).await.unwrap();
        // The same checkpoint again keeps the count; the next one starts it over.
        assert_eq!(*restarts.lock(), vec![Some(1), None]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_wake_through_a_commit_of_the_same_checkpoint_and_a_reopen_and_drops_it_with_the_next_checkpoint()
     {
        let path = sqlite_path();
        let seen: Arc<Mutex<Vec<Option<WakeReason>>>> = Arc::default();
        let runs = Arc::new(AtomicUsize::new(0));
        let keep = {
            let (woke, after) = (seen.clone(), seen.clone());
            define(
                "test.keep",
                "sleep",
                vec![
                    (
                        "sleep",
                        handler(|_task, runtime, ctx| async move {
                            commit_next(
                                &runtime,
                                &ctx,
                                sleeping(json!({ "phase": "woke" }), &["k"], None),
                            )
                            .await
                        }),
                    ),
                    (
                        "woke",
                        handler(move |task, runtime, ctx| {
                            let (seen, runs) = (woke.clone(), runs.clone());
                            async move {
                                seen.lock().push(wake_of(Some(&task.state)));
                                // Intent: the same checkpoint again keeps the wake.
                                commit_next(&runtime, &ctx, running(json!({ "phase": "woke" })))
                                    .await?;
                                let record = runtime.get_task(runtime.task_id(), &ctx).await?;
                                seen.lock()
                                    .push(wake_of(record.as_ref().map(|record| &record.state)));
                                // The first run is stopped by the close.
                                if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                                    aborted::<()>(runtime.signal()).await?;
                                }
                                commit_next(&runtime, &ctx, running(json!({ "phase": "after" })))
                                    .await
                            }
                        }),
                    ),
                    (
                        "after",
                        handler(move |_task, runtime, ctx| {
                            let seen = after.clone();
                            async move {
                                let record = runtime.get_task(runtime.task_id(), &ctx).await?;
                                seen.lock()
                                    .push(wake_of(record.as_ref().map(|record| &record.state)));
                                commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                            }
                        }),
                    ),
                ],
            )
        };
        let harness = open(sqlite(&path).await, &[&keep], OpenTasksOptions::default()).await;
        let id = create(harness.as_ref(), &keep, JsonValue::Null).await;
        signal(harness.as_ref(), id, answer(), "k", json!({ "text": "go" })).await;
        eventually(|| seen.lock().len() == 2).await;
        let wake = WakeReason::Signal {
            signal: "test.answer".to_owned(),
            key: "k".to_owned(),
        };
        let wake_value = serde_json::to_value(&wake).unwrap();
        assert_eq!(
            task_state(harness.as_ref(), id).await,
            json!({ "status": "running", "checkpoint": { "phase": "woke" }, "wake": wake_value })
        );
        // Close stops the phase and writes the task back as pending, with its wake.
        harness.close(&context()).await.unwrap();
        assert_eq!(*seen.lock(), vec![Some(wake.clone()), Some(wake.clone())]);
        let harness = open(sqlite(&path).await, &[&keep], OpenTasksOptions::default()).await;
        assert_eq!(
            task_state(harness.as_ref(), id).await,
            json!({ "status": "pending", "checkpoint": { "phase": "woke" }, "wake": wake_value })
        );
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            *seen.lock(),
            vec![
                Some(wake.clone()),
                Some(wake.clone()),
                Some(wake.clone()),
                Some(wake),
                None
            ]
        );
        harness.close(&context()).await.unwrap();
    }
}
