//! Guarantees the Rust port states for callers on other threads (crates/pi-durable/src/session/core_thread.rs and
//! session.rs), where upstream's come from JavaScript's single thread.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::Duration;

use chord::context::Context;
use chord::watch::WatchEnd;
use futures::FutureExt;
use futures::future::BoxFuture;
use pi_durable::session::core_thread::running_cores;
use pi_durable::session::session::{SessionImpl, SessionOptions};
use pi_durable::types::{CommitObserver, CommitPublication, ObserverAdvance, Session};
use pi_js::AbortReason;

use parking_lot::Mutex;

use crate::support::{
    Log, Publications, TestStorage, conversations, ctx, eventually, follow, new_session,
    on_threads, tagged, tags_of,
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
