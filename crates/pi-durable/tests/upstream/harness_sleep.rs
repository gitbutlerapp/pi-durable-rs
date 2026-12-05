//! Port of packages/durable/test/harness-sleep.test.ts at upstream 867444aa6.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).
//! - States and outcomes are compared as their JSON, with numbers written as JavaScript writes them ([`js_of`]).
//! - A fake timer keeps its callback until it is fired once; firing it again runs nothing, as a `FnOnce` can run once.
//! - `settle()` waits 20 ms of real time on tokio's timer between two flushes, as upstream's `setTimeout` does.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use chord::context::Context;
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::harness::define::define_extension;
use pi_durable::harness::types::{
    AnyTask, CommitValue, Conversation, Extension, Harness, OnWake, Registry, TaskInspectionState,
    Wake, downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    JoinPolicy, NextTaskState, PhaseHandler, SetTimer, Storage, Task, TaskDefinition, TaskId,
    TaskOptions, TaskOwnership, TaskRecord, TaskRuntime, TaskState, TaskStatus, TimerCallback, Tx,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{context, flush, message, plain_error};
use crate::task_support::{
    OpenTasksOptions, OpenedTasks, aborted, aborted_with, completed, eventually, open_tasks,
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

fn no_abort() -> Handler {
    handler(|_task, _runtime, _ctx| async { Ok(()) })
}

fn define(name: &str, initial: &str, phases: Vec<(&str, Handler)>, abort: Handler) -> JsonTask {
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
        abort,
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// A SQLite file in a temporary directory, removed when dropped.
struct Sqlite {
    _directory: tempfile::TempDir,
    path: PathBuf,
}

fn sqlite_path() -> Sqlite {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-sleep-")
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

/// Sleeps `delay` ms on the Harness clock, then completes with the time it resumed at.
fn nap_task(delay: f64, runs: Arc<AtomicUsize>) -> JsonTask {
    define(
        "test.nap",
        "start",
        vec![
            (
                "start",
                handler(move |_task, runtime, ctx| async move {
                    runtime
                        .sleep_until(
                            runtime.now()? + delay,
                            json!({ "phase": "after", "slept": delay }),
                            &ctx,
                        )
                        .await
                }),
            ),
            (
                "after",
                handler(move |_task, runtime, ctx| {
                    let runs = runs.clone();
                    async move {
                        runs.fetch_add(1, Ordering::SeqCst);
                        let resumed = runtime.now()?;
                        commit_next(&runtime, &ctx, completed(json!(resumed))).await
                    }
                }),
            ),
        ],
        handler(|_task, runtime, ctx| async move {
            commit_next(&runtime, &ctx, aborted_with("test")).await
        }),
    )
}

fn nap(delay: f64) -> JsonTask {
    nap_task(delay, Arc::default())
}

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

async fn start_nap(harness: &dyn Harness, task: &JsonTask) -> TaskId {
    create(harness, task, JsonValue::Null).await
}

async fn state_of(harness: &dyn Harness, id: TaskId) -> Option<TaskState> {
    harness
        .get_task(id, &context())
        .await
        .unwrap()
        .map(|task| task.state)
}

async fn status_of(harness: &dyn Harness, id: TaskId) -> Option<TaskStatus> {
    state_of(harness, id).await.map(|state| state.status())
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

async fn outcome(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let receipt = harness.wait_for_task(id, &context()).await.unwrap();
    js_of(&receipt)["state"]["outcome"].clone()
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

async fn open(
    storage: Arc<dyn Storage>,
    list: &[&JsonTask],
    options: OpenTasksOptions,
) -> OpenedTasks {
    let tasks = list
        .iter()
        .map(|task| AnyTask::new((*task).clone()))
        .collect();
    open_tasks(storage, tasks, options).await.unwrap()
}

fn memory() -> Arc<dyn Storage> {
    Arc::new(MemoryStorage::new())
}

struct FakeTimer {
    delay_ms: f64,
    callback: Mutex<Option<TimerCallback>>,
    disarmed: AtomicBool,
}

impl FakeTimer {
    fn fire(&self) {
        let callback = self.callback.lock().take();
        if let Some(callback) = callback {
            callback();
        }
    }

    fn disarmed(&self) -> bool {
        self.disarmed.load(Ordering::SeqCst)
    }
}

/// A host `setTimer` that records the timers that pace work and declines background ones.
#[derive(Clone, Default)]
struct FakeTimers {
    armed: Arc<Mutex<Vec<Arc<FakeTimer>>>>,
}

impl FakeTimers {
    fn set_timer(&self) -> SetTimer {
        let armed = self.armed.clone();
        Arc::new(move |callback, delay_ms, options| {
            if options.background {
                return Ok(None);
            }
            let timer = Arc::new(FakeTimer {
                delay_ms,
                callback: Mutex::new(Some(callback)),
                disarmed: AtomicBool::new(false),
            });
            armed.lock().push(timer.clone());
            Ok(Some(Box::new(move || {
                timer.disarmed.store(true, Ordering::SeqCst);
            })))
        })
    }

    fn armed(&self) -> Vec<Arc<FakeTimer>> {
        self.armed.lock().clone()
    }

    fn live(&self) -> Vec<Arc<FakeTimer>> {
        self.armed()
            .into_iter()
            .filter(|timer| !timer.disarmed())
            .collect()
    }

    fn live_with(&self, delay_ms: f64) -> Option<Arc<FakeTimer>> {
        self.live()
            .into_iter()
            .find(|timer| timer.delay_ms == delay_ms)
    }
}

/// Let microtasks and a few timer turns run.
async fn settle() {
    flush().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    flush().await;
}

fn unrelated(registry: &Arc<dyn Registry>) {
    registry
        .install(Arc::new(define_extension(Extension::new("unrelated"))))
        .unwrap();
}

mod sleeping_tasks {
    use super::*;

    #[tokio::test]
    async fn sleeps_without_an_invocation_and_resumes_at_its_checkpoint_once_due() {
        let clock = Clock::new(1_000.0);
        let wakes: Arc<Mutex<Vec<Wake>>> = Arc::default();
        let runs = Arc::new(AtomicUsize::new(0));
        let nap = nap_task(1_000.0, runs.clone());
        let recorded = wakes.clone();
        let harness = open(
            memory(),
            &[&nap],
            OpenTasksOptions {
                now: Some(clock.now()),
                on_wake: Some(Arc::new(move |wake| {
                    recorded.lock().push(wake);
                    Ok(())
                })),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .harness;
        let graph = harness.watch_task_graph(&context()).await.unwrap();
        // A started watch keeps its value current.
        graph
            .start(Arc::new(|_call, _context| async { Ok(()) }.boxed()))
            .unwrap();
        let id = start_nap(harness.as_ref(), &nap).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        assert_eq!(
            js_of(&state_of(harness.as_ref(), id).await),
            json!({ "status": "sleeping", "checkpoint": { "phase": "after", "slept": 1_000 }, "until": 2_000 })
        );
        let inspection = harness.inspect(&context()).await.unwrap();
        let state = &inspection
            .tasks
            .iter()
            .find(|task| task.record.id == id)
            .expect("the task")
            .state;
        assert!(
            matches!(state, TaskInspectionState::Sleeping { until: Some(until) } if *until == 2_000.0),
            "{state:?}"
        );
        assert_eq!(
            js_of(
                &graph
                    .value()
                    .tasks
                    .get(&id.to_string())
                    .expect("the task")
                    .state
            ),
            json!({ "status": "sleeping", "phase": "after", "until": 2_000 })
        );
        eventually(|| !harness.wake().active).await;
        assert_eq!(
            wake_json(harness.as_ref()),
            json!({ "active": false, "at": 2_000 })
        );
        settle().await;
        assert_eq!(
            js_of(&wakes.lock().last()),
            json!({ "active": false, "at": 2_000 })
        );

        // Early and repeated wakes run nothing.
        clock.set(1_999.0);
        harness.resume().unwrap();
        harness.resume().unwrap();
        settle().await;
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert_eq!(
            status_of(harness.as_ref(), id).await,
            Some(TaskStatus::Sleeping)
        );

        clock.set(2_000.0);
        harness.resume().unwrap();
        harness.resume().unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "completed", "result": 2_000 })
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        settle().await;
        eventually(|| !harness.wake().active).await;
        assert_eq!(wake_json(harness.as_ref()), json!({ "active": false }));
        assert_eq!(js_of(&wakes.lock().last()), json!({ "active": false }));
        // Only changes: idle at open, running, asleep until 2000, running again, idle.
        let wakes = js_of(&*wakes.lock());
        let wakes = wakes.as_array().unwrap();
        for index in 1..wakes.len() {
            assert_ne!(wakes[index], wakes[index - 1], "{wakes:?}");
        }
        assert!(wakes.contains(&json!({ "active": true })), "{wakes:?}");
        assert!(
            wakes.contains(&json!({ "active": false, "at": 2_000 })),
            "{wakes:?}"
        );
        graph.stop().await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_sleep_across_reopen() {
        let path = sqlite_path();
        let clock = Clock::new(1_000.0);
        let nap = nap(60_000.0);
        let options = || OpenTasksOptions {
            now: Some(clock.now()),
            on_wake: Some(no_wake()),
            ..OpenTasksOptions::default()
        };
        let harness = open(sqlite(&path).await, &[&nap], options()).await.harness;
        let id = start_nap(harness.as_ref(), &nap).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        harness.close(&context()).await.unwrap();

        let harness = open(sqlite(&path).await, &[&nap], options()).await.harness;
        // Known from storage before scheduling starts, once open's recovery pass is done.
        eventually(|| !harness.wake().active).await;
        assert_eq!(
            wake_json(harness.as_ref()),
            json!({ "active": false, "at": 61_000 })
        );
        harness.resume().unwrap();
        settle().await;
        assert_eq!(
            status_of(harness.as_ref(), id).await,
            Some(TaskStatus::Sleeping)
        );
        harness.close(&context()).await.unwrap();

        clock.set(61_000.0);
        let harness = open(sqlite(&path).await, &[&nap], options()).await.harness;
        assert_eq!(wake_json(harness.as_ref()), json!({ "active": true }));
        harness.resume().unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "completed", "result": 61_000 })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_a_due_sleep_with_its_timer_without_onwake_with_background_timers_declined() {
        let clock = Clock::new(1_000.0);
        let timers = FakeTimers::default();
        let nap = nap(500.0);
        let harness = open(
            memory(),
            &[&nap],
            OpenTasksOptions {
                now: Some(clock.now()),
                set_timer: Some(timers.set_timer()),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .harness;
        let id = start_nap(harness.as_ref(), &nap).await;
        harness.resume().unwrap();
        eventually(|| timers.live_with(500.0).is_some()).await;
        assert_eq!(
            status_of(harness.as_ref(), id).await,
            Some(TaskStatus::Sleeping)
        );
        clock.set(1_500.0);
        timers.live_with(500.0).unwrap().fire();
        // Polled: `waitForTask()` would call `resume()`, which wakes due sleeps itself.
        until_status(&harness, id, TaskStatus::Terminal).await;
        crate::session_support::assert_match_object(
            &js_of(&state_of(harness.as_ref(), id).await),
            &json!({ "outcome": { "status": "completed", "result": 1_500 } }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_a_due_sleep_at_any_scheduling_pass_before_its_timer_fires() {
        let clock = Clock::new(1_000.0);
        let timers = FakeTimers::default();
        let nap = nap(500.0);
        let OpenedTasks {
            harness, registry, ..
        } = open(
            memory(),
            &[&nap],
            OpenTasksOptions {
                now: Some(clock.now()),
                set_timer: Some(timers.set_timer()),
                ..OpenTasksOptions::default()
            },
        )
        .await;
        let id = start_nap(harness.as_ref(), &nap).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        // The deadline passes, and an unrelated change starts a pass before the timer fires.
        clock.set(1_500.0);
        unrelated(&registry);
        // Polled: `waitForTask()` would call `resume()`, which wakes due sleeps itself.
        until_status(&harness, id, TaskStatus::Terminal).await;
        crate::session_support::assert_match_object(
            &js_of(&state_of(harness.as_ref(), id).await),
            &json!({ "outcome": { "status": "completed", "result": 1_500 } }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn disarms_the_sleep_timer_when_the_sleep_is_aborted_and_when_the_harness_closes() {
        let clock = Clock::new(1_000.0);
        let timers = FakeTimers::default();
        let short = nap(500.0);
        let harness = open(
            memory(),
            &[&short],
            OpenTasksOptions {
                now: Some(clock.now()),
                set_timer: Some(timers.set_timer()),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .harness;
        let aborted = start_nap(harness.as_ref(), &short).await;
        harness.resume().unwrap();
        eventually(|| timers.live_with(500.0).is_some()).await;
        harness.abort_task(aborted, &context()).await.unwrap();
        harness.wait_for_task(aborted, &context()).await.unwrap();
        eventually(|| timers.live().is_empty()).await;
        let kept = start_nap(harness.as_ref(), &short).await;
        until_status(&harness, kept, TaskStatus::Sleeping).await;
        assert_eq!(
            timers
                .live()
                .iter()
                .map(|timer| timer.delay_ms)
                .collect::<Vec<_>>(),
            vec![500.0]
        );
        harness.close(&context()).await.unwrap();
        assert!(timers.live().is_empty());
    }

    #[tokio::test]
    async fn disarms_an_invocation_s_timers_when_it_ends_and_a_late_fire_runs_nothing() {
        let fired: Arc<Mutex<Vec<String>>> = Arc::default();
        let timed = {
            let fired = fired.clone();
            define(
                "test.timed",
                "run",
                vec![(
                    "run",
                    handler(move |_task, runtime, ctx| {
                        let fired = fired.clone();
                        async move {
                            let _disarm = runtime.set_timer(
                                Box::new(move || fired.lock().push("late".to_owned())),
                                60_000.0,
                            );
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }
                    }),
                )],
                no_abort(),
            )
        };
        let timers = FakeTimers::default();
        let harness = open(
            memory(),
            &[&timed],
            OpenTasksOptions {
                set_timer: Some(timers.set_timer()),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .harness;
        let id = create(harness.as_ref(), &timed, JsonValue::Null).await;
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        let timer = timers
            .armed()
            .into_iter()
            .find(|armed| armed.delay_ms == 60_000.0)
            .expect("the invocation's timer");
        eventually(|| timer.disarmed()).await;
        // A host timer that fires anyway: the ended invocation's callback does not run.
        timer.fire();
        assert!(fired.lock().is_empty());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn arms_no_timer_for_sleeps_with_onwake() {
        let clock = Clock::new(1_000.0);
        let timers = FakeTimers::default();
        let nap = nap(500.0);
        let harness = open(
            memory(),
            &[&nap],
            OpenTasksOptions {
                now: Some(clock.now()),
                set_timer: Some(timers.set_timer()),
                on_wake: Some(no_wake()),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .harness;
        let id = start_nap(harness.as_ref(), &nap).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        settle().await;
        assert!(timers.armed().is_empty());
        clock.set(1_500.0);
        assert_eq!(wake_json(harness.as_ref()), json!({ "active": true }));
        harness.resume().unwrap();
        assert_eq!(outcome(harness.as_ref(), id).await["status"], "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn arms_a_foreground_timer_the_host_declines_with_settimeout_reporting_it_once() {
        let nap = nap(10.0);
        // The harness's clock stands still until a timer was armed: a nap is due 10 ms after its start on it, so it waits
        // for a timer however late a loaded machine resumes it (ERNDL-1412: on the real clock both naps were due before
        // they were scheduled, armed nothing and reported nothing).
        let clock = Clock::new(1_000.0);
        let OpenedTasks {
            harness, reports, ..
        } = open(
            memory(),
            &[&nap],
            OpenTasksOptions {
                set_timer: Some(Arc::new(|_callback, _delay, _options| Ok(None))),
                now: Some(clock.now()),
                ..OpenTasksOptions::default()
            },
        )
        .await;
        let first = start_nap(harness.as_ref(), &nap).await;
        let second = start_nap(harness.as_ref(), &nap).await;
        harness.resume().unwrap();
        eventually(|| !reports.lock().is_empty()).await;
        clock.set(2_000.0);
        assert_eq!(
            outcome(harness.as_ref(), first).await["status"],
            "completed"
        );
        assert_eq!(
            outcome(harness.as_ref(), second).await["status"],
            "completed"
        );
        assert_eq!(
            reports.lock().iter().map(message).collect::<Vec<_>>(),
            vec![
                "HarnessOptions.setTimer declined a timer that paces work; using setTimeout"
                    .to_owned()
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn counts_neither_a_wait_on_a_sleeping_task_nor_an_outcome_held_over_one_as_active() {
        let clock = Clock::new(1_000.0);
        let child = nap(500.0);
        let parent = {
            let child = child.clone();
            define(
                "test.parent",
                "start",
                vec![
                    (
                        "start",
                        handler(move |task, runtime, ctx| {
                            let child = child.clone();
                            async move {
                                runtime
                                    .commit(
                                        Box::new(move |tx, _current| {
                                            async move {
                                                let child = tx
                                                    .create_task(
                                                        &child,
                                                        JsonValue::Null,
                                                        TaskOptions::new(TaskOwnership::Task {
                                                            task_id: task.id,
                                                        }),
                                                    )
                                                    .await?;
                                                let checkpoint =
                                                    json!({ "phase": "joined", "child": child });
                                                // Held: completes next, holding its outcome over the sleeping child.
                                                // Otherwise waits for it.
                                                Ok(Some(if task.input["hold"] == json!(true) {
                                                    NextTaskState::Running { checkpoint }
                                                } else {
                                                    NextTaskState::Waiting {
                                                        checkpoint,
                                                        on: vec![child],
                                                        policy: JoinPolicy::AllSettled,
                                                    }
                                                }))
                                            }
                                            .boxed()
                                        }),
                                        &ctx,
                                        None,
                                    )
                                    .await
                            }
                        }),
                    ),
                    (
                        "joined",
                        handler(|_task, runtime, ctx| async move {
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }),
                    ),
                ],
                no_abort(),
            )
        };
        for hold in [false, true] {
            let harness = open(
                memory(),
                &[&parent, &child],
                OpenTasksOptions {
                    now: Some(clock.now()),
                    on_wake: Some(no_wake()),
                    ..OpenTasksOptions::default()
                },
            )
            .await
            .harness;
            let id = create(harness.as_ref(), &parent, json!({ "hold": hold })).await;
            harness.resume().unwrap();
            let parked = if hold {
                TaskStatus::Completing
            } else {
                TaskStatus::Waiting
            };
            until_status(&harness, id, parked).await;
            eventually(|| harness.wake().at == Some(1_500.0)).await;
            eventually(|| !harness.wake().active).await;
            assert_eq!(
                wake_json(harness.as_ref()),
                json!({ "active": false, "at": 1_500 })
            );
            harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn runs_the_abort_handler_of_a_sleeping_task_without_waiting_for_its_time() {
        let clock = Clock::new(1_000.0);
        let nap = nap(60_000.0);
        let harness = open(
            memory(),
            &[&nap],
            OpenTasksOptions {
                now: Some(clock.now()),
                on_wake: Some(no_wake()),
                ..OpenTasksOptions::default()
            },
        )
        .await
        .harness;
        let id = start_nap(harness.as_ref(), &nap).await;
        harness.resume().unwrap();
        until_status(&harness, id, TaskStatus::Sleeping).await;
        harness.abort_task(id, &context()).await.unwrap();
        assert_eq!(
            outcome(harness.as_ref(), id).await,
            json!({ "status": "aborted", "reason": "test" })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_sleep_until_something_that_is_not_a_time_and_a_sleep_in_an_abort_handler() {
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        let invalid = {
            let errors = errors.clone();
            define(
                "test.invalid-sleep",
                "run",
                vec![
                    (
                        "run",
                        handler(move |_task, runtime, ctx| {
                            let errors = errors.clone();
                            async move {
                                for until in [f64::NAN, -1.0, f64::INFINITY] {
                                    if let Err(error) = runtime
                                        .sleep_until(until, json!({ "phase": "next" }), &ctx)
                                        .await
                                    {
                                        errors.lock().push(message(&error));
                                    }
                                }
                                commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                            }
                        }),
                    ),
                    ("next", no_abort()),
                ],
                no_abort(),
            )
        };
        let aborting = {
            let errors = errors.clone();
            define(
                "test.sleep-in-abort",
                "run",
                vec![(
                    "run",
                    handler(|_task, runtime, _ctx| async move { aborted(runtime.signal()).await }),
                )],
                handler(move |_task, runtime, ctx| {
                    let errors = errors.clone();
                    async move {
                        let until = runtime.now()? + 10.0;
                        if let Err(error) = runtime
                            .sleep_until(until, json!({ "phase": "run" }), &ctx)
                            .await
                        {
                            errors.lock().push(message(&error));
                        }
                        commit_next(&runtime, &ctx, aborted_with("test")).await
                    }
                }),
            )
        };
        let harness = open(
            memory(),
            &[&invalid, &aborting],
            OpenTasksOptions::default(),
        )
        .await
        .harness;
        let id = create(harness.as_ref(), &invalid, JsonValue::Null).await;
        let aborting_id = create(harness.as_ref(), &aborting, JsonValue::Null).await;
        harness.resume().unwrap();
        assert_eq!(outcome(harness.as_ref(), id).await["status"], "completed");
        harness.abort_task(aborting_id, &context()).await.unwrap();
        assert_eq!(
            outcome(harness.as_ref(), aborting_id).await["status"],
            "aborted"
        );
        assert_eq!(
            *errors.lock(),
            vec![
                format!("Task {id} cannot sleep until NaN: not a time in milliseconds"),
                format!("Task {id} cannot sleep until -1: not a time in milliseconds"),
                format!("Task {id} cannot sleep until Infinity: not a time in milliseconds"),
                format!("Abort handler of task {aborting_id} cannot sleep"),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn does_not_count_a_task_without_a_definition_as_active() {
        let missing = nap(10.0);
        let harness = open(memory(), &[], OpenTasksOptions::default())
            .await
            .harness;
        // Created through a token the registry does not hold: nothing can run it.
        create(harness.as_ref(), &missing, JsonValue::Null).await;
        eventually(|| !harness.wake().active).await;
        assert_eq!(wake_json(harness.as_ref()), json!({ "active": false }));
        harness.resume().unwrap();
        settle().await;
        eventually(|| !harness.wake().active).await;
        assert_eq!(wake_json(harness.as_ref()), json!({ "active": false }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_throwing_onwake_and_offers_the_same_wake_again_at_the_next_pass() {
        let clock = Clock::new(1_000.0);
        let wakes: Arc<Mutex<Vec<Wake>>> = Arc::default();
        let failure = plain_error("alarm failed");
        let failing = Arc::new(AtomicBool::new(true));
        let nap = nap(1_000.0);
        let OpenedTasks {
            harness,
            registry,
            reports,
            ..
        } = open(
            memory(),
            &[&nap],
            OpenTasksOptions {
                now: Some(clock.now()),
                on_wake: Some({
                    let (wakes, failure, failing) =
                        (wakes.clone(), failure.clone(), failing.clone());
                    Arc::new(move |wake: Wake| {
                        let at = wake.at;
                        wakes.lock().push(wake);
                        if failing.load(Ordering::SeqCst) && at.is_some() {
                            return Err(failure.clone());
                        }
                        Ok(())
                    })
                }),
                ..OpenTasksOptions::default()
            },
        )
        .await;
        let id = start_nap(harness.as_ref(), &nap).await;
        harness.resume().unwrap();
        eventually(|| {
            wakes
                .lock()
                .iter()
                .any(|wake| wake.at == Some(2_000.0) && !wake.active)
        })
        .await;
        assert!(
            reports.lock().iter().any(|report| report.ptr_eq(&failure)),
            "{:?}",
            reports.lock()
        );
        // The host recovers; an unrelated change offers the same, undelivered wake again.
        failing.store(false, Ordering::SeqCst);
        let offered = wakes.lock().len();
        unrelated(&registry);
        eventually(|| wakes.lock().len() > offered).await;
        assert_eq!(
            js_of(&wakes.lock().last()),
            json!({ "active": false, "at": 2_000 })
        );
        clock.set(2_000.0);
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        eventually(|| {
            wakes
                .lock()
                .last()
                .is_some_and(|wake| !wake.active && wake.at.is_none())
        })
        .await;
        harness.close(&context()).await.unwrap();
    }
}
