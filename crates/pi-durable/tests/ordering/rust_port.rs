//! Guarantees the Rust port states for callers on other threads (crates/pi-durable/src/session/core_thread.rs and
//! session.rs), where upstream's come from JavaScript's single thread.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use chord::context::Context;
use chord::watch::WatchEnd;
use futures::FutureExt;
use futures::future::BoxFuture;
use pi_durable::session::core_thread::running_cores;
use pi_durable::session::session::{SessionImpl, SessionOptions};
use pi_durable::types::{CommitObserver, CommitPublication, ObserverAdvance, Session};
use pi_js::AbortReason;

use crate::support::{
    Log, TestStorage, conversations, ctx, eventually, follow, new_session, on_threads, tagged,
    tags_of,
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

/// core_thread.rs, `Delivered`'s drop: a caller that polled a call's result once and then dropped it is not waited
/// for. Callers on a multi-threaded runtime and on a single-threaded one each start a commit, poll it once and drop
/// it, many times; the commits of another caller go on meanwhile without waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_that_dropped_a_polled_result_does_not_hold_the_core() {
    const DROPS: usize = 20;
    for multi_thread in [true, false] {
        let session = new_session(TestStorage::with_latency(200, 71));
        let ids = Arc::new(conversations(&session, DROPS + 1).await);
        let line = Log::default();
        let started = Instant::now();
        {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            on_opener(multi_thread, move |_| {
                async move {
                    for i in 0..DROPS {
                        let mut commit =
                            tagged(&session, ids[i], format!("dropped.{i}"), &line, None);
                        let polled = futures::poll!(&mut commit);
                        assert!(polled.is_pending(), "the commit waits for storage");
                        drop(commit);
                        // Another caller's commit, which the core must not keep waiting. It is awaited, not joined:
                        // a caller on a single-threaded runtime that blocks its thread on another thread's call while
                        // it holds the core waits forever (core_thread.rs).
                        let other = session.clone();
                        let (id, line) = (ids[DROPS], line.clone());
                        tokio::task::spawn_blocking(move || {
                            futures::executor::block_on(tagged(
                                &other,
                                id,
                                format!("other.{i}"),
                                &line,
                                None,
                            ))
                        })
                        .await
                        .unwrap()
                        .expect("the other caller's commit resolves");
                    }
                }
                .boxed()
            })
            .await;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "multi-threaded: {multi_thread}: {DROPS} commits of another caller took {:?}",
            started.elapsed()
        );
        session.close(&ctx()).await.unwrap();
    }
}

/// core_thread.rs, `Queue::hold`: while a caller on a single-threaded runtime holds the core for a synchronous
/// stretch of its code, the core runs that caller's calls and no other thread's. The caller makes a commit, lets
/// another thread make one, blocks its thread until that call is posted, and makes a second commit before it yields:
/// the line runs its two commits together, and the other thread's after them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_core_runs_no_other_threads_call_inside_a_callers_stretch() {
    for iteration in 0..20 {
        let session = new_session(TestStorage::with_latency(100, iteration + 73));
        let ids = Arc::new(conversations(&session, 3).await);
        let line = Log::default();
        {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            on_opener(false, move |_| {
                async move {
                    let first = tagged(&session, ids[0], "mine.0".to_owned(), &line, None);
                    let other = {
                        let (session, id, line) = (session.clone(), ids[2], line.clone());
                        std::thread::spawn(move || {
                            futures::executor::block_on(tagged(
                                &session,
                                id,
                                "other".to_owned(),
                                &line,
                                None,
                            ))
                        })
                    };
                    // Blocks this thread without yielding: the stretch goes on.
                    std::thread::sleep(Duration::from_millis(20));
                    let second = tagged(&session, ids[1], "mine.1".to_owned(), &line, None);
                    first.await.unwrap();
                    second.await.unwrap();
                    tokio::task::spawn_blocking(move || other.join())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                }
                .boxed()
            })
            .await;
        }
        assert_eq!(
            *line.lock(),
            ["mine.0", "mine.1", "other"],
            "iteration {iteration}"
        );
        session.close(&ctx()).await.unwrap();
    }
}
