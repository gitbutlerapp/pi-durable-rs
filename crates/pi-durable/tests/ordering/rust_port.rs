//! Guarantees the Rust port states for callers on other threads (crates/pi-durable/src/session/core_thread.rs and
//! session.rs), where upstream's come from JavaScript's single thread.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::Duration;

use chord::context::Context;
use chord::sqlite::node::{
    DatabaseSync, DatabaseSyncOptions, NodeSqliteDatabase, NodeSqliteMode, exec_sql,
};
use chord::sqlite::{SqliteDatabase, SqliteDatabaseExt, SqliteError, SqliteExecutor};
use chord::watch::WatchEnd;
use futures::FutureExt;
use futures::future::BoxFuture;
use pi_durable::session::core_thread::Returned;
use pi_durable::session::core_thread::{macrotask, microtask, running_cores, spawn_on_core};
use pi_durable::session::session::{SessionClock, SessionImpl, SessionOptions};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::storage::SqliteStorage;
use pi_durable::types::{
    CommitObserver, CommitPublication, ConversationOwnership, ConversationQuery, Disarm,
    DocumentAddress, DocumentPoint, DocumentQuery, DocumentScope, EntryDraft, EntryQuery,
    ObserverAdvance, ScanOrder, Session, SetTimer, Storage, TimerCallback,
};
use pi_js::AbortReason;

use parking_lot::Mutex;

use indexmap::IndexMap;
use pi_ai::models::create_models;
use pi_durable::harness::define::define_extension;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AnyTask, CommitValue, Extension, Harness, HarnessModels, HarnessOptions, ToolRegistration,
    downcast_commit,
};
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitOptions, CommitPersistence, NextTaskState, PhaseHandler, TaskDefinition, TaskId,
    TaskOptions, TaskOutcome, TaskOwnership, TaskState,
};
use serde_json::{Value as JsonValue, json};

use crate::harness_support::JsonTask;
use crate::support::{
    Log, Publications, StorageEvent, TestStorage, commit, conversations, ctx, eventually, follow,
    new_session, on_threads, tagged, tags_of,
};

const CALLERS: usize = 6;

/// core_thread.rs:12-14, session.rs:13-16: a call from another thread enters the core as one task, and the calls of
/// one thread enter in the order it makes them; a job takes its place in line order at the call. Each caller makes
/// commits and line reads one after the other without awaiting in between; the line runs each caller's jobs in the
/// order it made them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_calls_of_one_thread_take_their_places_on_the_line_in_call_order() {
    const PER_CALLER: usize = 12;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(100, iteration + 61);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let jobs: Vec<BoxFuture<'static, Result<(), AbortReason>>> = (0..PER_CALLER)
                    .map(|i| {
                        let tag = format!("{k}.{i}");
                        if i % 2 == 1 {
                            let line = line.clone();
                            session.read_on_line(move |_| {
                                async move {
                                    line.lock().push(tag);
                                    Ok(())
                                }
                                .boxed()
                            })
                        } else {
                            tagged(&session, ids[k * PER_CALLER + i], tag, &line, None)
                                .map(|result| result.map(|_| ()))
                                .boxed()
                        }
                    })
                    .collect();
                for result in futures::future::join_all(jobs).await {
                    result.expect("the job resolves");
                }
            }
        })
        .await;
        let line = line.lock().clone();
        for k in 0..CALLERS {
            let order: Vec<usize> = line
                .iter()
                .filter_map(|tag| {
                    let (caller, i) = tag.split_once('.')?;
                    (caller.parse::<usize>().ok()? == k).then(|| i.parse().ok())?
                })
                .collect();
            assert_eq!(
                order,
                (0..PER_CALLER).collect::<Vec<_>>(),
                "iteration {iteration}: caller {k}"
            );
        }
        session.close(&ctx()).await.unwrap();
    }
}

/// session.rs:274-277, types.rs:2357-2358: a job runs in line order whether or not its caller polls the future the
/// call returned; dropping it does not withdraw the commit. Callers on several threads drop every commit future at
/// once; every commit runs, is published, and in line order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_runs_in_line_order_whether_or_not_its_caller_polls_it() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(200, iteration + 67);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        let published = follow(&session);
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                for i in 0..PER_CALLER {
                    drop(tagged(
                        &session,
                        ids[k * PER_CALLER + i],
                        format!("{k}.{i}"),
                        &line,
                        None,
                    ));
                }
            }
        })
        .await;
        let total = CALLERS * PER_CALLER;
        eventually(|| tags_of(&published).len() == total).await;
        let line = line.lock().clone();
        assert_eq!(line.len(), total, "iteration {iteration}");
        assert_eq!(tags_of(&published), line, "iteration {iteration}");
        session.close(&ctx()).await.unwrap();
    }
}

/// Run `body` on a thread of its own with a runtime of the given flavor, from a blocking task of the test's runtime,
/// and return what it returns: the Sessions it opens are opened on that thread, so the core threads they start count
/// under its ID alone.
async fn on_opener<R: Send + 'static>(
    multi_thread: bool,
    body: impl FnOnce(std::thread::ThreadId) -> BoxFuture<'static, R> + Send + 'static,
) -> R {
    tokio::task::spawn_blocking(move || {
        let runtime = if multi_thread {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
        } else {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
        }
        .expect("an opener runtime");
        let opener = std::thread::current().id();
        runtime.block_on(body(opener))
    })
    .await
    .unwrap()
}

/// core_thread.rs, "The thread stops once the Session is dropped": a Session's core thread ends when the Session is
/// dropped and nothing else holds it, and leaves no task on the runtime it was opened on. 1,000 Sessions are opened
/// and dropped, a third of them after a commit and a third after a close; the core threads they started all end and the runtime's tasks go back to
/// what they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_sessions_ends_their_core_threads() {
    const SESSIONS: usize = 1000;
    on_opener(false, |opener| {
        async move {
            let metrics = tokio::runtime::Handle::current().metrics();
            let tasks_before = metrics.num_alive_tasks();
            assert_eq!(running_cores(opener), 0);
            let open: Vec<_> = (0..10).map(|_| new_session(TestStorage::new())).collect();
            assert_eq!(
                running_cores(opener),
                10,
                "an open Session has its core thread"
            );
            drop(open);
            for i in 0..SESSIONS {
                // A commit arms the document sweep, whose timer keeps the Session alive until it fires, as upstream's
                // does: with no retention it fires at once.
                let options = SessionOptions {
                    document_retention_ms: Some(Arc::new(|| Ok(Some(0.0)))),
                    ..SessionOptions::default()
                };
                let session = SessionImpl::new(TestStorage::new(), options);
                match i % 3 {
                    0 => {}
                    1 => {
                        conversations(&session, 1).await;
                    }
                    _ => session.close(&ctx()).await.unwrap(),
                }
                drop(session);
            }
            eventually(|| running_cores(opener) == 0).await;
            eventually(|| metrics.num_alive_tasks() == tasks_before).await;
        }
        .boxed()
    })
    .await;
}

/// A commit observer whose `advance` returns work that never settles and holds the observer, as a promise from an
/// observer's method closes over it.
struct Unsettled {
    me: Weak<Unsettled>,
    advanced: AtomicBool,
}

impl CommitObserver for Unsettled {
    fn advance(&self, _publication: &CommitPublication, _context: &Context) -> ObserverAdvance {
        self.advanced.store(true, Ordering::SeqCst);
        let observer = self.me.upgrade();
        Ok(Some(
            async move {
                let _observer = observer;
                futures::future::pending::<()>().await;
                Ok(())
            }
            .boxed(),
        ))
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

/// session.rs, `GuardedObserver::advance`: the work an observer's `advance` returned runs on the Session's core and
/// does not keep the Session alive, as upstream's unsettled promise that nothing references is collected with its
/// Session. A Session whose commit observer's work never settles is dropped, once after the observer detached and
/// once after the Session closed: its core thread ends, and the work, with the observer it holds, is freed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_observer_work_does_not_keep_its_session_alive() {
    on_opener(false, |opener| {
        async move {
            let mut observers = Vec::new();
            for close in [false, true] {
                // With no retention the document sweep a commit arms fires at once.
                let options = SessionOptions {
                    document_retention_ms: Some(Arc::new(|| Ok(Some(0.0)))),
                    ..SessionOptions::default()
                };
                let session = SessionImpl::new(TestStorage::new(), options);
                let observer = Arc::new_cyclic(|me| Unsettled {
                    me: me.clone(),
                    advanced: AtomicBool::new(false),
                });
                let observation = session.try_observe_commits(observer.clone()).unwrap();
                conversations(&session, 1).await;
                eventually(|| observer.advanced.load(Ordering::SeqCst)).await;
                if close {
                    session.close(&ctx()).await.unwrap();
                } else {
                    observation.detach();
                }
                observers.push(Arc::downgrade(&observer));
                drop((observer, observation, session));
            }
            eventually(|| running_cores(opener) == 0).await;
            eventually(|| {
                observers
                    .iter()
                    .all(|observer| observer.upgrade().is_none())
            })
            .await;
        }
        .boxed()
    })
    .await;
}

/// core_thread.rs, "A call into a stopped core blocks no thread": once the runtime a Session was opened on shut down,
/// its core stopped; a synchronous call into it returns, and an asynchronous one returns a future that stays pending,
/// on threads with and without a runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_into_a_stopped_core_blocks_no_thread() {
    let (session, id, opener) = on_opener(false, |opener| {
        async move {
            let session = new_session(TestStorage::new());
            let id = conversations(&session, 1).await[0];
            (session, id, opener)
        }
        .boxed()
    })
    .await;
    // The opener's runtime dropped at the end of `on_opener`.
    eventually(|| running_cores(opener) == 0).await;
    let (done, finished) = std::sync::mpsc::channel();
    let caller = session.clone();
    std::thread::spawn(move || {
        assert_eq!(caller.core().call_sync(|| 7), 7);
        let commit = tagged(&caller, id, "late".to_owned(), &Log::default(), None);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let pending = runtime.block_on(async {
            let late = conversations(&caller, 1);
            tokio::time::timeout(Duration::from_millis(50), late)
                .await
                .is_err()
        });
        let _ = done.send((commit.now_or_never().is_none(), pending));
    });
    let (commit_pending, call_pending) = tokio::task::spawn_blocking(move || {
        finished
            .recv_timeout(Duration::from_secs(10))
            .expect("the calls into the stopped core returned")
    })
    .await
    .unwrap();
    assert!(commit_pending, "a commit into a stopped core never settles");
    assert!(call_pending, "a call into a stopped core never settles");
    // From a task of a multi-threaded runtime.
    let late = tokio::time::timeout(Duration::from_millis(50), conversations(&session, 1)).await;
    assert!(late.is_err(), "a call into a stopped core never settles");
}

/// A caller's future of a call into the core, which records what was published when the core woke it and counts its
/// first poll.
struct Woken<F> {
    future: Pin<Box<F>>,
    published: Publications,
    woken: Arc<Mutex<Option<Vec<String>>>>,
    polled: Arc<AtomicUsize>,
    first: bool,
}

/// The waker [`Woken`] polls its future with: it records the tags published so far, then wakes the caller.
struct Recorder {
    caller: Waker,
    published: Publications,
    woken: Arc<Mutex<Option<Vec<String>>>>,
}

impl Wake for Recorder {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut woken = self.woken.lock();
        if woken.is_none() {
            *woken = Some(tags_of(&self.published));
        }
        drop(woken);
        self.caller.wake_by_ref();
    }
}

impl<F: Future> Future for Woken<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut TaskContext<'_>) -> Poll<F::Output> {
        let waker = Waker::from(Arc::new(Recorder {
            caller: context.waker().clone(),
            published: self.published.clone(),
            woken: self.woken.clone(),
        }));
        let polled = self
            .future
            .as_mut()
            .poll(&mut TaskContext::from_waker(&waker));
        if std::mem::take(&mut self.first) {
            self.polled.fetch_add(1, Ordering::SeqCst);
        }
        polled
    }
}

/// core_thread.rs, "The result of a call from another thread is handed over" (PORTING.md, "Runtime"): a caller outside
/// the core, on a single-threaded or a multi-threaded runtime, is resumed before the core's next step: its result is
/// ready and its task woken while the commit it waited for is still the newest publication. One commit is held in
/// storage while callers on host threads (each with a single-threaded runtime) or on tasks of the 4-worker runtime
/// admit theirs, so the writer stores them in one call and publishes them a macrotask apart. When the core wakes each
/// caller, nothing after its commit is published. When the caller's continuation runs after that is not promised.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_caller_is_resumed_before_the_cores_next_step() {
    const COUNT: usize = 6;
    for multi_thread in [false, true] {
        for iteration in 0..20 {
            let storage = TestStorage::new();
            let session = new_session(storage.clone());
            let ids = Arc::new(conversations(&session, COUNT + 1).await);
            let line = Log::default();
            let published = follow(&session);
            let (entered, release) = storage.hold_next();
            let first = tagged(&session, ids[COUNT], "held".to_owned(), &line, None);
            entered.wait().await;
            let polled = Arc::new(AtomicUsize::new(0));
            let callers: Vec<_> = (0..COUNT)
                .map(|k| {
                    let (session, ids, line, published, polled) = (
                        session.clone(),
                        ids.clone(),
                        line.clone(),
                        published.clone(),
                        polled.clone(),
                    );
                    let caller = async move {
                        let tag = format!("{k}");
                        let woken = Arc::new(Mutex::new(None));
                        Woken {
                            future: Box::pin(tagged(&session, ids[k], tag.clone(), &line, None)),
                            published,
                            woken: woken.clone(),
                            polled,
                            first: true,
                        }
                        .await
                        .expect("the commit resolves");
                        let woken = woken.lock().take().expect("the core woke the caller");
                        (tag, woken)
                    };
                    if multi_thread {
                        tokio::spawn(caller)
                    } else {
                        crate::support::on_own_thread(caller)
                    }
                })
                .collect();
            // Every caller waits for its result before storage lets the commits go on.
            eventually(|| line.lock().len() == COUNT + 1 && polled.load(Ordering::SeqCst) == COUNT)
                .await;
            release.open();
            first.await.unwrap();
            for caller in callers {
                let (tag, woken) = caller.await.unwrap();
                assert_eq!(
                    woken.last(),
                    Some(&tag),
                    "multi-threaded: {multi_thread}, iteration {iteration}: caller {tag} was woken when {woken:?} \
                     were published"
                );
            }
            assert_eq!(
                storage.calls.load(Ordering::SeqCst),
                3,
                "iteration {iteration}: setup, held, the rest"
            );
            session.close(&ctx()).await.unwrap();
        }
    }
}

/// The microtasks from a commit made on the core to its publication, as the first `followCommits` listener sees it,
/// and to its caller's resumption, as upstream's caller counts them with a ticker started by `queueMicrotask` after
/// the call.
async fn microtasks_of_a_commit(storage: Arc<dyn Storage>) -> (Option<usize>, usize) {
    let session = new_session(storage);
    let ids = conversations(&session, 1).await;
    let ticker = Ticker::new();
    let published = Arc::new(Mutex::new(None));
    let (counted, first) = (ticker.clone(), published.clone());
    session
        .follow_commits(Arc::new(move |_, _| {
            first.lock().get_or_insert(counted.laps());
            Ok(())
        }))
        .unwrap();
    let line = Log::default();
    let on_core = session.clone();
    let settled = session
        .run_on_core(move || async move {
            let committed = tagged(&on_core, ids[0], "after".to_owned(), &line, None);
            ticker.start();
            committed.await.expect("the commit resolves");
            ticker.stop();
            ticker.laps()
        })
        .await;
    session.close(&ctx()).await.unwrap();
    let published = *published.lock();
    (published, settled)
}

/// core_thread.rs, "SQLite runs at the call", and chord's sqlite/node.rs: a commit on SQLite made on the core is stored
/// and published after the same number of microtasks every time, whatever the speed of the connection thread, and the
/// same number as upstream's: published in the 44th microtask after the call and its caller resumed in the 49th, as
/// `session.commit` of this change on `openNodeSqliteStorage(":memory:")` and `followCommits` count them in Node (the
/// oracle's build of the pin). The connection thread sleeps up to 2 ms before each `BEGIN` and `COMMIT`. Before, a
/// future polled after its answer came went on at once, so how far the core got depended on that thread:
/// crash::nested_tools_park then sometimes reserved tasks 14 and 16 in one commit, where upstream reserves task 14
/// first. And the caller resumed 2 microtasks after the publication, in the 46th.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_on_sqlite_is_published_after_upstream_s_microtasks_whatever_the_connection_thread_s_speed()
 {
    for iteration in 0..10u64 {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let storage = SqliteStorage::open(
            slow_connection(directory.path(), iteration),
            Default::default(),
        )
        .await
        .expect("the storage opens");
        assert_eq!(
            microtasks_of_a_commit(Arc::new(storage)).await,
            (Some(44), 49),
            "iteration {iteration}: the microtasks until published and until settled"
        );
    }
}

/// session.rs, `enqueue`: the caller of a commit resumes 5 microtasks after its publication, as upstream's `deliver`
/// resolves it: `result.after.then(...)`, the adoption by `outcome`, `fence.then(() => outcome)`, its `then(...)` and
/// the caller's `await`. On `MemoryStorage`, published in the 10th microtask after the call and resumed in the 15th, as
/// in Node (the oracle's build of the pin). Before, the caller resumed in the 12th.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_resumes_its_caller_five_microtasks_after_its_publication() {
    for iteration in 0..10 {
        assert_eq!(
            microtasks_of_a_commit(Arc::new(MemoryStorage::new())).await,
            (Some(10), 15),
            "iteration {iteration}: the microtasks until published and until settled"
        );
    }
}

/// A SQLite connection whose thread sleeps up to 2 ms before each `BEGIN` and `COMMIT`, so a count that depended on
/// the speed of that thread would change between iterations.
fn slow_connection(directory: &std::path::Path, iteration: u64) -> NodeSqliteDatabase {
    let mut database = DatabaseSync::open(
        directory.join("durable.sqlite"),
        DatabaseSyncOptions {
            timeout: 5_000,
            read_only: false,
        },
    )
    .expect("the database opens");
    let mut delay = iteration;
    database.set_exec(Box::new(move |connection, sql| {
        if sql.starts_with("BEGIN") || sql == "COMMIT" {
            delay = (delay * 7 + 3) % 5;
            std::thread::sleep(Duration::from_micros(delay * 500));
        }
        exec_sql(connection, sql)
    }));
    NodeSqliteDatabase::new(database, NodeSqliteMode::ReadWrite)
}

/// Counts the microtasks of the core from the job after its start, as a ticker started with `queueMicrotask` counts
/// them in Node: `while (ticking) { laps++; await null; }`. Clones share the count.
#[derive(Clone)]
struct Ticker {
    laps: Arc<AtomicUsize>,
    ticking: Arc<AtomicBool>,
}

impl Ticker {
    fn new() -> Self {
        Self {
            laps: Arc::new(AtomicUsize::new(0)),
            ticking: Arc::new(AtomicBool::new(true)),
        }
    }

    /// Spawn the ticker on the core: it counts its first lap in the next job.
    fn start(&self) {
        let ticker = self.clone();
        drop(spawn_on_core(async move {
            while ticker.ticking.load(Ordering::SeqCst) {
                ticker.laps.fetch_add(1, Ordering::SeqCst);
                microtask().await;
            }
        }));
    }

    fn laps(&self) -> usize {
        self.laps.load(Ordering::SeqCst)
    }

    fn stop(&self) {
        self.ticking.store(false, Ordering::SeqCst);
    }
}

/// What the waiters of [`operations_queued_behind_a_transaction_settle_in_upstream_s_microtasks`] saw: a name, the
/// ticker's laps then and what the call returned.
type Seen = Arc<Mutex<Vec<(String, usize, JsonValue)>>>;

/// An integer column of a SQLite row.
fn sqlite_integer(row: &chord::sqlite::SqliteRow, column: &str) -> i64 {
    match row.get(column) {
        Some(chord::sqlite::SqliteValue::Integer(value)) => *value,
        other => panic!("{column} is an integer: {other:?}"),
    }
}

/// chord's sqlite/node.rs, `SerialOperationQueue`: operations and a transaction queued behind a transaction settle in
/// the microtasks upstream's `enqueue` and `release` settle them, each a fixed count after the `tail` it waited for,
/// whatever the speed of the connection thread. Behind a transaction T1 that holds the connection wait a write B1, a
/// read B2, a transaction T2 and a read B3; then T1's callback is let go. The counts are those of the same calls on
/// upstream's `openNodeSqliteDatabase(":memory:")` in Node (the oracle's build of the pin), counted by a ticker started
/// with `queueMicrotask` just before T1's callback is let go and read by a waiter per call: T1's callback ends in lap
/// 1, T1 settles in 6, B1 in 8, B2 in 13 (it reads the rows of T1 and B1), T2's callback starts in 14, T2 settles in 21
/// and B3 in 26. Before, every operation behind a transaction waited only for that transaction's tail: T2's callback
/// started in 4, B2 settled in 8 with B1, T2 in 12 and B3 in 16.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operations_queued_behind_a_transaction_settle_in_upstream_s_microtasks() {
    for iteration in 0..10u64 {
        let session = new_session(TestStorage::new());
        let seen = session
            .run_on_core(move || async move {
                let directory = tempfile::tempdir().expect("a temporary directory");
                let database = Arc::new(slow_connection(directory.path(), iteration));
                database
                    .exec("CREATE TABLE t (v INTEGER)")
                    .await
                    .expect("the table is created");
                let seen: Seen = Arc::default();
                let ticker = Ticker::new();
                let (release, gate) = futures::channel::oneshot::channel::<()>();
                // Each waiter makes its call at its first poll, in the order they were spawned and before the ticker
                // starts: T1 begins and holds the connection, and every call after it waits.
                let mut waiters = Vec::new();
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    let (inner, inner_lap) = (log.clone(), lap.clone());
                    db.transaction(|transaction| async move {
                        transaction.run("INSERT INTO t VALUES (1)", &[]).await?;
                        let _ = gate.await;
                        let lap = inner_lap.laps();
                        inner
                            .lock()
                            .push(("t1 callback end".to_owned(), lap, JsonValue::Null));
                        Ok::<_, SqliteError>(())
                    })
                    .await
                    .expect("T1 commits");
                    let lap = lap.laps();
                    log.lock().push(("t1".to_owned(), lap, JsonValue::Null));
                }));
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    db.run("INSERT INTO t VALUES (2)", &[])
                        .await
                        .expect("B1 writes");
                    let lap = lap.laps();
                    log.lock().push(("b1".to_owned(), lap, JsonValue::Null));
                }));
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    let rows = db
                        .all("SELECT v FROM t ORDER BY v", &[])
                        .await
                        .expect("B2 reads");
                    let lap = lap.laps();
                    let values = rows
                        .iter()
                        .map(|row| json!({ "v": sqlite_integer(row, "v") }))
                        .collect();
                    log.lock()
                        .push(("b2".to_owned(), lap, JsonValue::Array(values)));
                }));
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    let (inner, inner_lap) = (log.clone(), lap.clone());
                    db.transaction(|transaction| async move {
                        let lap = inner_lap.laps();
                        inner
                            .lock()
                            .push(("t2 callback".to_owned(), lap, JsonValue::Null));
                        transaction.run("INSERT INTO t VALUES (3)", &[]).await
                    })
                    .await
                    .expect("T2 commits");
                    let lap = lap.laps();
                    log.lock().push(("t2".to_owned(), lap, JsonValue::Null));
                }));
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    let row = db
                        .get("SELECT count(*) AS n FROM t", &[])
                        .await
                        .expect("B3 reads")
                        .expect("a row");
                    let lap = lap.laps();
                    log.lock().push((
                        "b3".to_owned(),
                        lap,
                        json!({ "n": sqlite_integer(&row, "n") }),
                    ));
                }));
                // `await new Promise((resolve) => setTimeout(resolve, 10))`: every call made, T1's callback waits.
                macrotask().await;
                ticker.start();
                release.send(()).expect("T1's callback waits");
                for waiter in waiters {
                    waiter.await.expect("the waiter ends");
                }
                ticker.stop();
                database.close().await.expect("the database closes");
                std::mem::take(&mut *seen.lock())
            })
            .await;
        let seen: Vec<JsonValue> = seen
            .into_iter()
            .map(|(name, lap, value)| json!([name, lap, value]))
            .collect();
        assert_eq!(
            JsonValue::Array(seen),
            json!([
                ["t1 callback end", 1, null],
                ["t1", 6, null],
                ["b1", 8, null],
                ["b2", 13, [{ "v": 1 }, { "v": 2 }]],
                ["t2 callback", 14, null],
                ["t2", 21, null],
                ["b3", 26, { "n": 3 }],
            ]),
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// chord's sqlite/node.rs, `SerialOperationQueue`: an operation queued behind another settles in the job upstream's
/// promise chain settles it, whenever its caller first polls it. One waiter makes a write B1 and a read B2 behind a
/// transaction T1 that holds the connection, then awaits B1 and only then B2. The counts are those of the same calls on
/// upstream's `openNodeSqliteDatabase` in Node (the oracle's build of the pin), counted as in
/// [`operations_queued_behind_a_transaction_settle_in_upstream_s_microtasks`]: T1's callback ends in lap 1, T1 settles
/// in 6, B1 in 8 and B2 in 13, as when each has a waiter of its own. Before, B2's chain ran only from its first poll,
/// after B1 resumed, and B2 settled in lap 18.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operation_awaited_after_the_one_before_it_settles_in_upstream_s_microtask() {
    for iteration in 0..10u64 {
        let session = new_session(TestStorage::new());
        let seen = session
            .run_on_core(move || async move {
                let directory = tempfile::tempdir().expect("a temporary directory");
                let database = Arc::new(slow_connection(directory.path(), iteration));
                database
                    .exec("CREATE TABLE t (v INTEGER)")
                    .await
                    .expect("the table is created");
                let seen: Seen = Arc::default();
                let ticker = Ticker::new();
                let (release, gate) = futures::channel::oneshot::channel::<()>();
                let mut waiters = Vec::new();
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    let (inner, inner_lap) = (log.clone(), lap.clone());
                    db.transaction(|transaction| async move {
                        transaction.run("INSERT INTO t VALUES (1)", &[]).await?;
                        let _ = gate.await;
                        let lap = inner_lap.laps();
                        inner
                            .lock()
                            .push(("t1 callback end".to_owned(), lap, JsonValue::Null));
                        Ok::<_, SqliteError>(())
                    })
                    .await
                    .expect("T1 commits");
                    let lap = lap.laps();
                    log.lock().push(("t1".to_owned(), lap, JsonValue::Null));
                }));
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    let b1 = db.run("INSERT INTO t VALUES (2)", &[]);
                    let b2 = db.all("SELECT v FROM t ORDER BY v", &[]);
                    b1.await.expect("B1 writes");
                    let at = lap.laps();
                    log.lock().push(("b1".to_owned(), at, JsonValue::Null));
                    let rows = b2.await.expect("B2 reads");
                    let at = lap.laps();
                    let values = rows
                        .iter()
                        .map(|row| json!({ "v": sqlite_integer(row, "v") }))
                        .collect();
                    log.lock()
                        .push(("b2".to_owned(), at, JsonValue::Array(values)));
                }));
                macrotask().await;
                ticker.start();
                release.send(()).expect("T1's callback waits");
                for waiter in waiters {
                    waiter.await.expect("the waiter ends");
                }
                ticker.stop();
                database.close().await.expect("the database closes");
                std::mem::take(&mut *seen.lock())
            })
            .await;
        let seen: Vec<JsonValue> = seen
            .into_iter()
            .map(|(name, lap, value)| json!([name, lap, value]))
            .collect();
        assert_eq!(
            JsonValue::Array(seen),
            json!([
                ["t1 callback end", 1, null],
                ["t1", 6, null],
                ["b1", 8, null],
                ["b2", 13, [{ "v": 1 }, { "v": 2 }]],
            ]),
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// chord's sqlite/node.rs, `SerialOperationQueue`: an operation queued behind a transaction whose future nobody polls
/// still settles and lets the queue go in upstream's jobs, so the calls after it run as upstream's do. Behind a
/// transaction T1 that holds the connection waits a write B1, whose future is held and polled only at the end. A
/// waiter woken with T1's callback makes a read C0 in lap 5, after T1 let the queue go but before B1 settled, then
/// reads C1, C2 and C3, 10 microtasks apart, and at last awaits B1. Each entry is a name, the lap of the call, the lap
/// its caller resumed in and the count of rows it read. The counts are those of the same calls on upstream's
/// `openNodeSqliteDatabase` in Node (the oracle's build of the pin): C0 waits for B1's tail and resumes in lap 13; C1,
/// C2 and C3 run at their call and resume a lap later; B1 resumes a lap after its await. Before, B1's chain ran only
/// once its future was polled: every read waited behind it, C0 resumed in lap 15 and C1, C2 and C3 15, 20 and 25 laps
/// after their calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operation_whose_future_is_held_unpolled_lets_later_calls_run_at_the_call() {
    for iteration in 0..10u64 {
        let session = new_session(TestStorage::new());
        let seen = session
            .run_on_core(move || async move {
                let directory = tempfile::tempdir().expect("a temporary directory");
                let database = Arc::new(slow_connection(directory.path(), iteration));
                database
                    .exec("CREATE TABLE t (v INTEGER)")
                    .await
                    .expect("the table is created");
                let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
                let ticker = Ticker::new();
                let (release, gate) = futures::channel::oneshot::channel::<()>();
                let (release_reader, reader_gate) = futures::channel::oneshot::channel::<()>();
                let mut waiters = Vec::new();
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    let (inner, inner_lap) = (log.clone(), lap.clone());
                    db.transaction(|transaction| async move {
                        transaction.run("INSERT INTO t VALUES (1)", &[]).await?;
                        let _ = gate.await;
                        inner
                            .lock()
                            .push(json!(["t1 callback end", inner_lap.laps()]));
                        Ok::<_, SqliteError>(())
                    })
                    .await
                    .expect("T1 commits");
                    log.lock().push(json!(["t1", lap.laps()]));
                }));
                let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
                waiters.push(spawn_on_core(async move {
                    // At its first poll, after T1 began.
                    let b1 = db.run("INSERT INTO t VALUES (2)", &[]);
                    let _ = reader_gate.await;
                    for _ in 0..4 {
                        microtask().await;
                    }
                    for name in ["c0", "c1", "c2", "c3"] {
                        let at = lap.laps();
                        let row = db
                            .get("SELECT count(*) AS n FROM t", &[])
                            .await
                            .expect("C reads")
                            .expect("a row");
                        log.lock()
                            .push(json!([name, at, lap.laps(), sqlite_integer(&row, "n")]));
                        for _ in 0..10 {
                            microtask().await;
                        }
                    }
                    let at = lap.laps();
                    b1.await.expect("B1 writes");
                    log.lock().push(json!(["b1", at, lap.laps()]));
                }));
                macrotask().await;
                ticker.start();
                // `release()` of one gate both wait on, in the order they began to wait: the reader at its call, T1's
                // callback a job after its first write. Both go on in the next job.
                release_reader.send(()).expect("the reader waits");
                release.send(()).expect("T1's callback waits");
                for waiter in waiters {
                    waiter.await.expect("the waiter ends");
                }
                ticker.stop();
                database.close().await.expect("the database closes");
                std::mem::take(&mut *seen.lock())
            })
            .await;
        assert_eq!(
            JsonValue::Array(seen),
            json!([
                ["t1 callback end", 1],
                ["t1", 6],
                ["c0", 5, 13, 2],
                ["c1", 23, 24, 2],
                ["c2", 34, 35, 2],
                ["c3", 45, 46, 2],
                ["b1", 56, 57],
            ]),
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// chord's sqlite/node.rs, `SerialOperationQueue`: a transaction queued behind another runs whether or not anyone
/// awaits it, as upstream's `tail.then(operation)` does, so a caller may await an operation queued after it first.
/// Behind a transaction T1 that holds the connection, one waiter calls a transaction T2 (which writes 2) and a read
/// O3, awaits O3 and only then T2. The counts are those of the same calls on upstream's `openNodeSqliteDatabase` in
/// Node (the oracle's build of the pin), counted as in [`operations_queued_behind_a_transaction_settle_in_upstream_s_microtasks`]:
/// T1's callback ends in lap 1, T2's callback starts in 4, T1 settles in 6, O3 in 16 with T2's row, and T2's await,
/// made in 16, resumes in 17. Before, T2 ran only when its future was polled: O3 waited behind it and never settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_transaction_runs_while_an_operation_after_it_is_awaited_first() {
    for iteration in 0..10u64 {
        let session = new_session(TestStorage::new());
        let seen = session.run_on_core(move || async move {
            let directory = tempfile::tempdir().expect("a temporary directory");
            let database = Arc::new(slow_connection(directory.path(), iteration));
            database
                .exec("CREATE TABLE t (v INTEGER)")
                .await
                .expect("the table is created");
            let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
            let ticker = Ticker::new();
            let (release, gate) = futures::channel::oneshot::channel::<()>();
            let mut waiters = Vec::new();
            let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
            waiters.push(spawn_on_core(async move {
                let (inner, inner_lap) = (log.clone(), lap.clone());
                db.transaction(|transaction| async move {
                    transaction.run("INSERT INTO t VALUES (1)", &[]).await?;
                    let _ = gate.await;
                    inner
                        .lock()
                        .push(json!(["t1 callback end", inner_lap.laps()]));
                    Ok::<_, SqliteError>(())
                })
                .await
                .expect("T1 commits");
                log.lock().push(json!(["t1", lap.laps()]));
            }));
            let (db, log, lap) = (database.clone(), seen.clone(), ticker.clone());
            waiters.push(spawn_on_core(async move {
                let (inner, inner_lap) = (log.clone(), lap.clone());
                let t2 = db.transaction(|transaction| async move {
                    inner.lock().push(json!(["t2 callback", inner_lap.laps()]));
                    transaction.run("INSERT INTO t VALUES (2)", &[]).await
                });
                let o3 = db.all("SELECT v FROM t ORDER BY v", &[]);
                let rows = o3.await.expect("O3 reads");
                let values: Vec<i64> = rows.iter().map(|row| sqlite_integer(row, "v")).collect();
                log.lock().push(json!(["o3", lap.laps(), values]));
                let at = lap.laps();
                t2.await.expect("T2 commits");
                log.lock().push(json!(["t2", at, lap.laps()]));
            }));
            macrotask().await;
            ticker.start();
            release.send(()).expect("T1's callback waits");
            for waiter in waiters {
                waiter.await.expect("the waiter ends");
            }
            ticker.stop();
            database.close().await.expect("the database closes");
            std::mem::take(&mut *seen.lock())
        });
        let seen = tokio::time::timeout(Duration::from_secs(20), seen)
            .await
            .expect("O3 settles while T2 is not awaited");
        assert_eq!(
            JsonValue::Array(seen),
            json!([
                ["t1 callback end", 1],
                ["t2 callback", 4],
                ["t1", 6],
                ["o3", 16, [1, 2]],
                ["t2", 16, 17],
            ]),
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// chord's sqlite/node.rs, `SerialOperationQueue`: a transaction called while nothing is pending starts its callback in
/// the call, as upstream's `runAsync` calls the operation, and runs whether or not anyone awaits it. A table holds two
/// rows; a caller starts a ticker, calls a transaction T that writes a third row, then awaits a read G of the count
/// and only then T. The counts are those of the same calls on upstream's `openNodeSqliteDatabase` in Node (the
/// oracle's build of the pin), counted as in [`operations_queued_behind_a_transaction_settle_in_upstream_s_microtasks`]:
/// T's callback starts in lap 0 and ends in 1, G settles in 8 and reads 3, and T's await, made in 8, resumes in 9.
/// Before, T's callback ran only when its future was polled: G waited behind it and never settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_immediate_transaction_runs_while_an_operation_after_it_is_awaited_first() {
    for iteration in 0..10u64 {
        let session = new_session(TestStorage::new());
        let seen = session.run_on_core(move || async move {
            let directory = tempfile::tempdir().expect("a temporary directory");
            let database = Arc::new(slow_connection(directory.path(), iteration));
            database
                .exec("CREATE TABLE t (v INTEGER)")
                .await
                .expect("the table is created");
            database
                .run("INSERT INTO t VALUES (1)", &[])
                .await
                .expect("the first row is written");
            database
                .run("INSERT INTO t VALUES (2)", &[])
                .await
                .expect("the second row is written");
            let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
            let ticker = Ticker::new();
            ticker.start();
            let (inner, inner_lap) = (seen.clone(), ticker.clone());
            let transaction = database.transaction(|transaction| async move {
                inner.lock().push(json!(["t callback", inner_lap.laps()]));
                transaction.run("INSERT INTO t VALUES (3)", &[]).await?;
                inner
                    .lock()
                    .push(json!(["t callback end", inner_lap.laps()]));
                Ok::<_, SqliteError>(())
            });
            let row = database
                .get("SELECT count(*) AS n FROM t", &[])
                .await
                .expect("G reads")
                .expect("a row");
            seen.lock()
                .push(json!(["g", ticker.laps(), sqlite_integer(&row, "n")]));
            let at = ticker.laps();
            transaction.await.expect("T commits");
            seen.lock().push(json!(["t", at, ticker.laps()]));
            ticker.stop();
            database.close().await.expect("the database closes");
            std::mem::take(&mut *seen.lock())
        });
        let seen = tokio::time::timeout(Duration::from_secs(20), seen)
            .await
            .expect("G settles while T is not awaited");
        assert_eq!(
            JsonValue::Array(seen),
            json!([
                ["t callback", 0],
                ["t callback end", 1],
                ["g", 8, 3],
                ["t", 8, 9],
            ]),
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// pi-durable's storage/sqlite/storage.rs: a read of `SqliteStorage` resumes its caller in the microtask upstream's
/// resumes it, as each of its async functions awaits the next (`admitRead`'s `return await read()`, `readEntry`'s
/// `await this.readConversation(...)`, `readEntries`' `return this.readEntriesAscending(...)`). The counts are those of
/// the same reads of upstream's `openNodeSqliteStorage(":memory:")` in Node (the oracle's build of the pin): the caller
/// calls the read, starts a ticker with `queueMicrotask`, awaits the read and reads the ticker. The storage holds a
/// conversation with a note document and two entries, and a fork of it at the first entry. Before, `entry` took 1
/// microtask, `entry` through a conversation 2 and through its fork 3, the head marker reads 2 and 4, the descending
/// scans 2 and 4 and the ascending ones 2 and 4.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_of_sqlite_storage_resumes_its_caller_in_upstream_s_microtask() {
    for iteration in 0..5u64 {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let storage = Arc::new(
            SqliteStorage::open(
                slow_connection(directory.path(), iteration),
                Default::default(),
            )
            .await
            .expect("the storage opens"),
        );
        let session = new_session(storage.clone());
        let chat = conversations(&session, 1).await[0];
        let first = commit(&session, None, move |tx| {
            async move {
                tx.append_entry(chat, EntryDraft::new("note".to_owned()))
                    .await
            }
            .boxed()
        })
        .await
        .expect("the first entry is appended")
        .id;
        commit(&session, None, move |tx| {
            async move {
                tx.append_entry(chat, EntryDraft::new("note".to_owned()))
                    .await
            }
            .boxed()
        })
        .await
        .expect("the second entry is appended");
        let fork = commit(&session, None, move |tx| {
            async move {
                tx.fork_conversation(chat, first, ConversationOwnership::Ownerless)
                    .await
            }
            .boxed()
        })
        .await
        .expect("the fork is made")
        .id;
        let scope = DocumentScope::Conversation {
            conversation_id: chat,
        };
        let documents = DocumentQuery {
            scope,
            at: DocumentPoint::Current,
            kind: None,
        };
        let document = storage
            .scan_documents(&documents, 10, None, &ctx())
            .await
            .expect("the documents are scanned")
            .items[0]
            .id;
        let entries = |conversation_id, order| EntryQuery {
            conversation_id,
            min_entry_id: None,
            max_entry_id: None,
            order,
        };
        type Read = Box<dyn FnOnce(Arc<SqliteStorage>) -> BoxFuture<'static, ()> + Send>;
        let reads: Vec<(&str, Read)> = vec![
            (
                "conversation",
                Box::new(move |storage| {
                    async move { drop(storage.conversation(chat, &ctx()).returned().await) }.boxed()
                }),
            ),
            (
                "scan conversations",
                Box::new(move |storage| {
                    async move {
                        let query = ConversationQuery::default();
                        drop(
                            storage
                                .scan_conversations(&query, 10, None, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "entry",
                Box::new(move |storage| {
                    async move { drop(storage.entry(first, &ctx()).returned().await) }.boxed()
                }),
            ),
            (
                "entry in conversation",
                Box::new(move |storage| {
                    async move { drop(storage.entry_in(chat, first, &ctx()).returned().await) }
                        .boxed()
                }),
            ),
            (
                "entry in fork",
                Box::new(move |storage| {
                    async move { drop(storage.entry_in(fork, first, &ctx()).returned().await) }
                        .boxed()
                }),
            ),
            (
                "head marker",
                Box::new(move |storage| {
                    async move {
                        drop(
                            storage
                                .find_latest_head_marker(chat, None, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "head marker in fork",
                Box::new(move |storage| {
                    async move {
                        drop(
                            storage
                                .find_latest_head_marker(fork, None, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "scan descending",
                Box::new(move |storage| {
                    async move {
                        let query = entries(chat, None);
                        drop(
                            storage
                                .scan_entries(&query, 10, None, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "scan descending in fork",
                Box::new(move |storage| {
                    async move {
                        let query = entries(fork, None);
                        drop(
                            storage
                                .scan_entries(&query, 10, None, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "scan ascending",
                Box::new(move |storage| {
                    async move {
                        let query = entries(chat, Some(ScanOrder::Ascending));
                        drop(
                            storage
                                .scan_entries(&query, 10, None, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "scan ascending in fork",
                Box::new(move |storage| {
                    async move {
                        let query = entries(fork, Some(ScanOrder::Ascending));
                        drop(
                            storage
                                .scan_entries(&query, 10, None, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "scan documents",
                Box::new(move |storage| {
                    async move {
                        drop(
                            storage
                                .scan_documents(&documents, 10, None, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "find document",
                Box::new(move |storage| {
                    async move {
                        let address = DocumentAddress {
                            kind: "ordering.note".to_owned(),
                            scope,
                            key: None,
                        };
                        drop(
                            storage
                                .find_document(&address, DocumentPoint::Current, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
            (
                "document",
                Box::new(move |storage| {
                    async move {
                        drop(
                            storage
                                .document(document, DocumentPoint::Current, &ctx())
                                .returned()
                                .await,
                        )
                    }
                    .boxed()
                }),
            ),
        ];
        let mut counts = serde_json::Map::new();
        for (name, read) in reads {
            let storage = storage.clone();
            let laps = session
                .run_on_core(move || async move {
                    let ticker = Ticker::new();
                    let counted = ticker.clone();
                    // `const read = call()`: the read runs up to its first `await` before the ticker starts, so it
                    // runs first in a task of its own, which reads the ticker once `await read` resumes.
                    let caller = spawn_on_core(async move {
                        read(storage).await;
                        counted.laps()
                    });
                    microtask().await;
                    ticker.start();
                    let laps = caller.await.expect("the read ends");
                    ticker.stop();
                    // `await new Promise((resolve) => setTimeout(resolve, 1))`.
                    macrotask().await;
                    laps
                })
                .await;
            counts.insert(name.to_owned(), laps.into());
        }
        assert_eq!(
            JsonValue::Object(counts),
            json!({
                "conversation": 1,
                "scan conversations": 1,
                "entry": 2,
                "entry in conversation": 4,
                "entry in fork": 6,
                "head marker": 4,
                "head marker in fork": 7,
                "scan descending": 4,
                "scan descending in fork": 7,
                "scan ascending": 5,
                "scan ascending in fork": 8,
                "scan documents": 1,
                "find document": 1,
                "document": 8,
            }),
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// core_thread.rs, "The core never waits for a caller's progress": a caller on a single-threaded runtime whose
/// `block_on` returned, and which keeps that runtime alive and idle, stalls nothing. It awaited one commit, and keeps a
/// second commit's future that it polled once and that the core wakes once the commit settles; then it blocks its
/// thread. Meanwhile a task of the test's runtime and another thread commit to the same Session, and both commits
/// settle. Then a second thread drives the first caller's runtime, shared in an `Arc`, after the first thread ended:
/// its commit settles too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_that_keeps_its_current_thread_runtime_idle_stalls_no_other_call() {
    for iteration in 0..10 {
        let session = new_session(TestStorage::with_latency(100, iteration + 73));
        let ids = Arc::new(conversations(&session, 6).await);
        let line = Log::default();
        let runtime = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
        );
        let (idle, idled) = std::sync::mpsc::channel();
        let (go_on, wait) = std::sync::mpsc::channel::<()>();
        let first = {
            let (session, ids, line, runtime) =
                (session.clone(), ids.clone(), line.clone(), runtime.clone());
            std::thread::spawn(move || {
                runtime
                    .block_on(tagged(&session, ids[0], "mine.0".to_owned(), &line, None))
                    .unwrap();
                let mut kept = Box::pin(futures::future::maybe_done(tagged(
                    &session,
                    ids[1],
                    "mine.1".to_owned(),
                    &line,
                    None,
                )));
                // Polled once inside the runtime, then kept while the runtime idles.
                runtime.block_on(async {
                    let _ = futures::poll!(kept.as_mut());
                });
                idle.send(()).unwrap();
                // The runtime stays alive and idle while this thread blocks.
                wait.recv().unwrap();
                runtime.block_on(kept.as_mut());
                kept.as_mut().take_output().unwrap().unwrap();
            })
        };
        tokio::task::spawn_blocking(move || idled.recv().unwrap())
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            tagged(&session, ids[2], "task".to_owned(), &line, None),
        )
        .await
        .expect("a task's commit settles while the caller's runtime is idle")
        .unwrap();
        let other = {
            let (session, id, line) = (session.clone(), ids[3], line.clone());
            std::thread::spawn(move || {
                futures::executor::block_on(tagged(&session, id, "thread".to_owned(), &line, None))
            })
        };
        tokio::task::spawn_blocking(move || other.join())
            .await
            .unwrap()
            .unwrap()
            .expect("another thread's commit settles while the caller's runtime is idle");
        go_on.send(()).unwrap();
        tokio::task::spawn_blocking(move || first.join())
            .await
            .unwrap()
            .unwrap();
        // A new thread drives the runtime the first one left behind.
        let second = {
            let (session, id, line) = (session.clone(), ids[4], line.clone());
            std::thread::spawn(move || {
                runtime.block_on(async {
                    tokio::time::timeout(
                        Duration::from_secs(10),
                        tagged(&session, id, "second".to_owned(), &line, None),
                    )
                    .await
                })
            })
        };
        tokio::task::spawn_blocking(move || second.join())
            .await
            .unwrap()
            .unwrap()
            .expect("a commit from the runtime's next driver settles")
            .unwrap();
        let mut line = line.lock().clone();
        line.sort();
        assert_eq!(
            line,
            ["mine.0", "mine.1", "second", "task", "thread"],
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// core_thread.rs, "The core never waits for a caller's progress": a thread of a single-threaded runtime's blocking
/// pool calls into the core beside the thread that drives the runtime, before and while that thread makes calls of its
/// own; every call settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_from_a_blocking_thread_of_a_current_thread_runtime_settles() {
    for iteration in 0..20 {
        let session = new_session(TestStorage::with_latency(100, iteration + 79));
        let ids = Arc::new(conversations(&session, 3).await);
        let line = Log::default();
        {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            let settled = tokio::time::timeout(
                Duration::from_secs(10),
                on_opener(false, move |_| {
                    async move {
                        let blocking = {
                            let (session, id, line) = (session.clone(), ids[0], line.clone());
                            tokio::task::spawn_blocking(move || {
                                futures::executor::block_on(tagged(
                                    &session,
                                    id,
                                    "blocking".to_owned(),
                                    &line,
                                    None,
                                ))
                            })
                        };
                        let first = tagged(&session, ids[1], "driver.0".to_owned(), &line, None);
                        let second = tagged(&session, ids[2], "driver.1".to_owned(), &line, None);
                        first.await.unwrap();
                        second.await.unwrap();
                        blocking.await.unwrap().unwrap();
                    }
                    .boxed()
                }),
            )
            .await;
            settled.expect("every call settles");
        }
        let mut line = line.lock().clone();
        line.sort();
        assert_eq!(
            line,
            ["blocking", "driver.0", "driver.1"],
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// Run `open` inside `block_on` on a current-thread runtime of a thread of its own, and return what it returns. The
/// thread keeps the runtime alive, never driving it again, until the returned sender is dropped.
async fn opened_on_an_idle_runtime<T: Send + 'static>(
    open: impl FnOnce() -> BoxFuture<'static, T> + Send + 'static,
) -> (T, std::sync::mpsc::Sender<()>) {
    let (opened, receive) = tokio::sync::oneshot::channel();
    let (keep, kept) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let value = runtime.block_on(open());
        let _ = opened.send(value);
        // The runtime stays alive and idle while this thread blocks.
        let _ = kept.recv();
        drop(runtime);
    });
    (receive.await.expect("the opener ran"), keep)
}

/// `future`, or a panic naming `what` after 10 s.
async fn settles<T>(what: &str, future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap_or_else(|_| panic!("{what} settles while the opener's runtime is idle"))
}

/// A Session clock and `setTimer` that move only when the test advances them: a timer fires once the clock reaches its
/// due time, so no deadline or retention passes between two of the test's checks however slow the machine is.
#[derive(Clone, Default)]
struct ManualClock(Arc<Mutex<ManualClockState>>);

#[derive(Default)]
struct ManualClockState {
    now: f64,
    next_id: u64,
    /// The armed timers: due time, ID and callback.
    timers: Vec<(f64, u64, TimerCallback)>,
}

impl ManualClock {
    fn now(&self) -> SessionClock {
        let clock = self.clone();
        Arc::new(move || Ok(clock.0.lock().now))
    }

    fn set_timer(&self) -> SetTimer {
        let clock = self.clone();
        Arc::new(move |callback, delay_ms, _options| {
            let mut state = clock.0.lock();
            let id = state.next_id;
            state.next_id += 1;
            let due = state.now + delay_ms.max(0.0);
            state.timers.push((due, id, callback));
            let disarmed = clock.clone();
            Ok(Some(Box::new(move || {
                disarmed
                    .0
                    .lock()
                    .timers
                    .retain(|(_, armed, _)| *armed != id);
            }) as Disarm))
        })
    }

    /// Move the clock to `at` if it is behind it, then fire every timer due by then, earliest first, outside the lock.
    fn advance_to(&self, at: f64) {
        loop {
            let callback = {
                let mut state = self.0.lock();
                state.now = state.now.max(at);
                let now = state.now;
                let due = state
                    .timers
                    .iter()
                    .enumerate()
                    .filter(|(_, (due, _, _))| *due <= now)
                    .min_by(|(_, a), (_, b)| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)))
                    .map(|(index, _)| index);
                match due {
                    Some(index) => state.timers.remove(index).2,
                    None => return,
                }
            };
            callback();
        }
    }
}

/// core_thread.rs, "Nothing a Session needs runs on the runtime it was opened on": a Session opened inside `block_on`
/// on a current-thread runtime, which stays alive and is never driven again, goes on with what the test's own runtime
/// asks of it. Two commits that one storage call stores, published in two parts a macrotask apart; a commit held in
/// memory, stored by its deadline's timer; a sweep that evicts the idle documents once their retention passed; and a
/// commit the storage refuses. Each settles. The Session's clock and timers are a [`ManualClock`], so the deadline and
/// the retention pass only where the test advances it; the timers call back on the core as any host timer does. The
/// native timers on the core's runtime are
/// `a_harness_whose_opener_keeps_its_current_thread_runtime_idle_wakes_a_sleeping_task`'s.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_whose_opener_keeps_its_current_thread_runtime_idle_goes_on() {
    let storage = TestStorage::new();
    let clock = ManualClock::default();
    let (session, opener) = opened_on_an_idle_runtime({
        let storage = storage.clone();
        let clock = clock.clone();
        move || {
            async move {
                SessionImpl::new(
                    storage,
                    SessionOptions {
                        now: Some(clock.now()),
                        set_timer: Some(clock.set_timer()),
                        document_retention_ms: Some(Arc::new(|| Ok(Some(20.0)))),
                        ..SessionOptions::default()
                    },
                )
            }
            .boxed()
        }
    })
    .await;
    let ids = settles("the setup commit", conversations(&session, 3)).await;
    let line = Log::default();

    // One storage call stores the second and third commits, held behind the first.
    let (entered, release) = storage.hold_next();
    let first = tagged(&session, ids[0], "first".to_owned(), &line, None);
    entered.wait().await;
    let second = tagged(&session, ids[1], "second".to_owned(), &line, None);
    let third = tagged(&session, ids[2], "third".to_owned(), &line, None);
    // Both callbacks ran, so both commits wait for the held call: released earlier, the core may send the second
    // before the third's callback ran, in a call of its own, as it did on a loaded machine.
    eventually(|| line.lock().len() == 3).await;
    release.open();
    settles("the held commit", first).await.unwrap();
    settles("the first part", second).await.unwrap();
    settles("the second part", third).await.unwrap();
    assert!(
        storage
            .events
            .lock()
            .iter()
            .any(|event| matches!(event, StorageEvent::CallStart { batches: 2, .. })),
        "one storage call stored the second and third commits"
    );

    // Held in memory until its deadline.
    let deferred = Some(CommitOptions {
        persistence: Some(CommitPersistence::Deferred {
            within_ms: Some(20.0),
        }),
    });
    settles(
        "the deferred commit",
        tagged(&session, ids[0], "held".to_owned(), &line, deferred),
    )
    .await
    .unwrap();
    assert_eq!(session.document_cache_sizes().held, 1);
    // The clock reaches the deadline, 20 ms after the hold at 0.
    settles(
        "the store at the deadline",
        eventually(|| {
            clock.advance_to(20.0);
            session.document_cache_sizes().held == 0
        }),
    )
    .await;

    // Every document is idle now, the held one since its store at 20; the sweep evicts them once 20 ms passed.
    assert!(session.document_cache_sizes().cached > 0);
    settles(
        "the document sweep",
        eventually(|| {
            clock.advance_to(40.0);
            session.document_cache_sizes().cached == 0
        }),
    )
    .await;

    // A refused commit settles with the refusal.
    storage.set_refuse(|_| true);
    settles(
        "the refused commit",
        tagged(&session, ids[1], "refused".to_owned(), &line, None),
    )
    .await
    .expect_err("the storage refuses the commit");
    drop(session);
    drop(opener);
}

/// Completes once a sleep of 20 ms on the Harness clock, the wall clock, has passed.
fn napping() -> JsonTask {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert(
        "start".to_owned(),
        Arc::new(|_task, runtime, context| {
            async move {
                let until = runtime.now()? + 20.0;
                runtime
                    .sleep_until(until, json!({ "phase": "after" }), &context)
                    .await
            }
            .boxed()
        }),
    );
    phases.insert(
        "after".to_owned(),
        Arc::new(|_task, runtime, context| {
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async {
                                Ok(Some(NextTaskState::Terminal {
                                    outcome: TaskOutcome::Completed {
                                        result: JsonValue::Null,
                                    },
                                }))
                            }
                            .boxed()
                        }),
                        &context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    );
    define_task(TaskDefinition {
        name: "ordering.napping".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "start" }))),
        phases,
        abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// core_thread.rs, "Timers sleep on the core's own runtime": a Harness opened inside `block_on` on a current-thread
/// runtime, which stays alive and is never driven again, runs a task that sleeps on the Harness's own timer: the task
/// wakes when its deadline passes and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_harness_whose_opener_keeps_its_current_thread_runtime_idle_wakes_a_sleeping_task() {
    let task = napping();
    let (harness, opener) = opened_on_an_idle_runtime({
        let task = task.clone();
        move || {
            async move {
                let registry = create_registry::<ToolRegistration>();
                let mut extension = Extension::new("napping");
                extension.tasks = Some(Vec::from([AnyTask::from(task)]));
                registry
                    .install(Arc::new(define_extension(extension)))
                    .expect("the extension installs");
                let harness = <dyn Harness>::open(
                    TestStorage::new(),
                    HarnessOptions {
                        telemetry: None,
                        models: HarnessModels::Models(create_models(None)),
                        identity: None,
                        registry,
                        settings: None,
                        env: None,
                        conversation_created: None,
                        now: None,
                        set_timer: None,
                        on_wake: None,
                        on_report: None,
                        read_only: None,
                    },
                    &ctx(),
                )
                .await
                .expect("the Harness opens");
                harness.resume().expect("the scheduler resumes");
                harness
            }
            .boxed()
        }
    })
    .await;
    let root = settles("the root", harness.root(&ctx(), None))
        .await
        .unwrap();
    let created = settles(
        "the task's creation",
        root.commit(
            Box::new(move |tx| {
                async move {
                    let id = tx
                        .create_task(
                            &task,
                            JsonValue::Null,
                            TaskOptions::new(TaskOwnership::Conversation),
                        )
                        .await?;
                    Ok(Box::new(id) as CommitValue)
                }
                .boxed()
            }),
            &ctx(),
            None,
        ),
    )
    .await
    .unwrap();
    let id = downcast_commit::<TaskId>(created).expect("the task's ID");
    let settled = settles("the sleeping task", harness.wait_for_task(id, &ctx()))
        .await
        .unwrap();
    assert_eq!(
        settled.state,
        TaskState::Terminal {
            outcome: TaskOutcome::Completed {
                result: JsonValue::Null
            }
        }
    );
    settles("the close", harness.close(&ctx())).await.unwrap();
    drop(opener);
}

/// chord watch.rs, "`queueMicrotask` is a `Spawn`", and core_thread.rs, "Nothing a Session needs runs on the runtime it
/// was opened on": the watches the Session and the Harness hand to callers (documents, the task graph, a conversation's
/// view) deliver on the Session's core, whatever thread calls `start()`. Each is started from a current-thread
/// runtime that then stays idle, from one that shuts down right after `start()`, and from a plain thread with no
/// runtime; commits made from another thread afterward each reach the listener.
mod watches {
    use std::sync::Arc;
    use std::time::Duration;

    use chord::context::Context;
    use chord::delta::Json;
    use chord::watch::{Listener, WatchCall};
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use pi_durable::harness::task_graph::TaskGraph;
    use pi_durable::harness::view::ConversationView;
    use pi_durable::types::{DocArgs, DocumentObserver, EntryDraft, JsonObject, Session};
    use pi_js::AbortReason;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

    use crate::harness_support::{open, tasks_in_conversations};
    use crate::support::{Log, NOTE, TestStorage, commit, conversations, ctx, new_session, tagged};

    /// The thread and runtime a test calls `start()` from.
    #[derive(Debug, Clone, Copy)]
    enum Starter {
        /// Inside `block_on` on a current-thread runtime, which then stays alive and is never driven again.
        IdleRuntime,
        /// Inside `block_on` on a current-thread runtime that shuts down right after.
        ShutDownRuntime,
        /// On a plain thread with no runtime.
        PlainThread,
    }

    const STARTERS: [Starter; 3] = [
        Starter::IdleRuntime,
        Starter::ShutDownRuntime,
        Starter::PlainThread,
    ];

    fn current_thread_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// Call `start` on a thread of its own as `starter` says, and return once it returned. The returned sender keeps an
    /// idle runtime alive until it is dropped.
    async fn start_from(
        starter: Starter,
        start: impl FnOnce() + Send + 'static,
    ) -> std::sync::mpsc::Sender<()> {
        let (keep, kept) = std::sync::mpsc::channel::<()>();
        let (started, on_started) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || match starter {
            Starter::IdleRuntime => {
                let runtime = current_thread_runtime();
                runtime.block_on(async { start() });
                let _ = started.send(());
                // The runtime stays alive and idle while this thread blocks.
                let _ = kept.recv();
                drop(runtime);
            }
            Starter::ShutDownRuntime => {
                let runtime = current_thread_runtime();
                runtime.block_on(async { start() });
                drop(runtime);
                let _ = started.send(());
            }
            Starter::PlainThread => {
                start();
                let _ = started.send(());
            }
        });
        on_started
            .await
            .unwrap_or_else(|_| panic!("{starter:?}: start() panicked"));
        keep
    }

    /// Run `future` to its end on a plain thread of its own, as another thread's caller.
    async fn on_another_thread<T: Send + 'static>(future: BoxFuture<'static, T>) -> T {
        let thread = std::thread::spawn(move || futures::executor::block_on(future));
        tokio::task::spawn_blocking(move || thread.join().unwrap())
            .await
            .unwrap()
    }

    /// A listener that sends every value it gets.
    fn recording<T: Send + 'static>() -> (Listener<WatchCall<T>>, UnboundedReceiver<T>) {
        let (sender, receiver) = unbounded_channel();
        let listener: Listener<WatchCall<T>> = Arc::new(move |call, _context: Context| {
            if let WatchCall::Value { value, .. } = call {
                let _ = sender.send(value);
            }
            async { Ok::<(), AbortReason>(()) }.boxed()
        });
        (listener, receiver)
    }

    /// Wait until the listener got a value for which `check` holds, or panic after 10 s.
    async fn delivered<T>(
        starter: Starter,
        what: &str,
        values: &mut UnboundedReceiver<T>,
        check: impl Fn(&T) -> bool,
    ) {
        let found = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(value) = values.recv().await {
                if check(&value) {
                    return true;
                }
            }
            false
        })
        .await;
        assert_eq!(
            found,
            Ok(true),
            "{starter:?}: the listener got {what} (false: the watch ended, Err: timed out)"
        );
    }

    fn note(value: &JsonObject) -> Option<f64> {
        value.get("n").and_then(Json::as_f64)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_document_watch_started_off_the_core_delivers_on_the_core() {
        for starter in STARTERS {
            let session = new_session(TestStorage::new());
            let id = conversations(&session, 1).await[0];
            let watch = session
                .watch_doc(&NOTE, DocArgs::owned(id), &ctx())
                .await
                .unwrap()
                .expect("the note exists");
            let (listener, mut values) = recording();
            let keep = start_from(starter, {
                let watch = watch.clone();
                move || watch.start(listener).unwrap()
            })
            .await;
            let line = Log::default();
            for i in 0..2 {
                // `tagged` resolves with the `n` it read, and stores one more.
                let n = on_another_thread(tagged(&session, id, format!("{i}"), &line, None))
                    .await
                    .unwrap()
                    + 1.0;
                delivered(starter, &format!("n = {n}"), &mut values, |value| {
                    note(value) == Some(n)
                })
                .await;
            }
            watch.stop().await;
            session.close(&ctx()).await.unwrap();
            drop(keep);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_task_graph_watch_started_off_the_core_delivers_on_the_core() {
        for starter in STARTERS {
            let opened = open(TestStorage::new()).await;
            let watch = opened.harness.watch_task_graph(&ctx()).await.unwrap();
            let (listener, mut values) = recording();
            let keep = start_from(starter, {
                let watch = watch.clone();
                move || watch.start(listener).unwrap()
            })
            .await;
            let (_, task) = on_another_thread({
                let (session, gated) = (opened.session.clone(), opened.gated.clone());
                async move { tasks_in_conversations(&session, &gated, 1).await[0] }.boxed()
            })
            .await;
            let key = task.to_string();
            delivered(starter, "the new task", &mut values, |graph: &TaskGraph| {
                graph.tasks.contains_key(&key)
            })
            .await;
            // The task completes once its gate opens, which takes a commit of its own.
            opened.tasks.gate(task).open();
            delivered(
                starter,
                "the task's end",
                &mut values,
                |graph: &TaskGraph| !graph.tasks.contains_key(&key),
            )
            .await;
            watch.stop().await;
            opened.harness.close(&ctx()).await.unwrap();
            drop(keep);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_view_watch_started_off_the_core_delivers_on_the_core() {
        for starter in STARTERS {
            let opened = open(TestStorage::new()).await;
            let id = conversations(&opened.session, 1).await[0];
            let conversation = opened
                .harness
                .conversation(id, &ctx())
                .await
                .unwrap()
                .expect("the conversation exists");
            let watch = conversation.watch(&ctx(), None).await.unwrap();
            let (listener, mut values) = recording();
            let keep = start_from(starter, {
                let watch = watch.clone();
                move || watch.start(listener).unwrap()
            })
            .await;
            for kind in ["first", "second"] {
                on_another_thread(commit(&opened.session, None, move |tx| {
                    async move { tx.append_entry(id, EntryDraft::new(kind)).await }.boxed()
                }))
                .await
                .unwrap();
                delivered(
                    starter,
                    &format!("the entry {kind}"),
                    &mut values,
                    |view: &ConversationView| view.entries.iter().any(|entry| entry.kind == kind),
                )
                .await;
            }
            watch.stop().await;
            opened.harness.close(&ctx()).await.unwrap();
            drop(keep);
        }
    }
}
