//! Guarantees of packages/durable/docs/spec.md about the Session line, publication, observers, close and failures.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use chord::delta::Json;
use chord::watch::{Listener, WatchCall};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::types::{
    CommitChange, DocArgs, DocumentCommitChange, DocumentObserver, DocumentReader, EntryDraft,
    Session, StorageWrite,
};
use pi_js::AbortReason;

use crate::support::{
    DEFERRED, HostObserver, Latch, Log, NOTE, StorageEvent, TestStorage, Violations, change_tags,
    commit, conversations, ctx, eventually, follow, increment, is_session_failed, message,
    new_session, on_threads, plain_error, tagged, tags_of,
};

const CALLERS: usize = 6;

/// spec.md:62-64 (invariant 2), spec.md:85-86: commits are published in line order, to the Session's own observers and to
/// host observers. Six callers, the test body one of them, each make eight commits at once to conversations of their
/// own, so the line interleaves them and the writer stores several in one call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publishes_commits_in_line_order() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 1);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        let published = follow(&session);
        let hosts = HostObserver::new();
        session.observe_commits(hosts.clone());
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let commits: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        tagged(
                            &session,
                            ids[k * PER_CALLER + i],
                            format!("{k}.{i}"),
                            &line,
                            None,
                        )
                    })
                    .collect();
                for result in futures::future::join_all(commits).await {
                    result.expect("the commit resolves");
                }
            }
        })
        .await;
        let total = CALLERS * PER_CALLER;
        eventually(|| hosts.tags().len() == total).await;
        let line = line.lock().clone();
        assert_eq!(line.len(), total);
        assert_eq!(
            tags_of(&published),
            line,
            "iteration {iteration}: own observers"
        );
        assert_eq!(hosts.tags(), line, "iteration {iteration}: host observers");
        session.close(&ctx()).await.unwrap();
    }
}

/// spec.md:67-70 (invariant 2), spec.md:2066-2068: a deferred commit is published when memory adopts it, once the
/// commits before it are published. Callers mix immediate and deferred commits; storage is slow, so deferred commits
/// queue behind immediate ones in flight. The Session's own observers get them in line order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publishes_a_deferred_commit_once_the_commits_before_it_are_published() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(500, iteration + 7);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        let published = follow(&session);
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let commits: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        let options = (i % 2 == 1).then_some(DEFERRED);
                        tagged(
                            &session,
                            ids[k * PER_CALLER + i],
                            format!("{k}.{i}"),
                            &line,
                            options,
                        )
                    })
                    .collect();
                for result in futures::future::join_all(commits).await {
                    result.expect("the commit resolves");
                }
            }
        })
        .await;
        let line = line.lock().clone();
        assert_eq!(tags_of(&published), line, "iteration {iteration}");
        session.close(&ctx()).await.unwrap();
    }
}

/// spec.md:82 (invariant 7), spec.md:1872-1874: the line runs one job at a time, a commit's callback and its
/// settlement or a read on the line, also when callbacks await. Callers on several threads make commits and line reads
/// whose bodies await several times; at no point do two of them run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_one_commit_callback_at_a_time() {
    const PER_CALLER: usize = 10;
    for iteration in 0..10 {
        let storage = TestStorage::with_latency(200, iteration + 3);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let active = Arc::new(AtomicUsize::new(0));
        let violations = Violations::default();
        on_threads(CALLERS, |k| {
            let (session, ids, active, violations) = (
                session.clone(),
                ids.clone(),
                active.clone(),
                violations.clone(),
            );
            async move {
                let jobs: Vec<BoxFuture<'static, Result<(), AbortReason>>> = (0..PER_CALLER)
                    .map(|i| {
                        let (active, violations) = (active.clone(), violations.clone());
                        let id = ids[k * PER_CALLER + i];
                        if i % 3 == 2 {
                            return session.read_on_line(move |storage| {
                                async move {
                                    enter(&active, &violations, k, i);
                                    tokio::task::yield_now().await;
                                    storage.conversation(id, &ctx()).await?;
                                    tokio::time::sleep(Duration::from_micros(50)).await;
                                    leave(&active);
                                    Ok(())
                                }
                                .boxed()
                            });
                        }
                        commit(&session, None, move |tx| {
                            async move {
                                enter(&active, &violations, k, i);
                                tokio::task::yield_now().await;
                                increment(&tx.doc(&NOTE, DocArgs::owned(id), None).await?)?;
                                tokio::time::sleep(Duration::from_micros(50)).await;
                                tokio::task::yield_now().await;
                                leave(&active);
                                Ok(())
                            }
                            .boxed()
                        })
                    })
                    .collect();
                for result in futures::future::join_all(jobs).await {
                    result.expect("the job resolves");
                }
            }
        })
        .await;
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}

fn enter(active: &AtomicUsize, violations: &Violations, k: usize, i: usize) {
    let others = active.fetch_add(1, Ordering::SeqCst);
    if others > 0 {
        violations.push(format!("job {k}.{i} started while {others} other jobs ran"));
    }
}

fn leave(active: &AtomicUsize) {
    active.fetch_sub(1, Ordering::SeqCst);
}

/// spec.md:83-85 (invariant 7), spec.md:1883-1892: a callback never observes what an unpublished commit wrote; at its
/// first read of such a key it waits until that commit is stored and published. Every caller increments one note,
/// some commits deferred; when a callback reads `n`, exactly the `n - 1` increments before it are published. Close
/// stores what deferred commits hold, and the reopened note has every increment.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_callback_never_observes_what_an_unpublished_commit_wrote() {
    const PER_CALLER: usize = 10;
    for iteration in 0..10 {
        let storage = TestStorage::with_latency(300, iteration + 11);
        let session = new_session(storage.clone());
        let id = conversations(&session, 1).await[0];
        let published = follow(&session);
        let violations = Violations::default();
        on_threads(CALLERS, |k| {
            let (session, published, violations) =
                (session.clone(), published.clone(), violations.clone());
            async move {
                let commits: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        let (published, violations) = (published.clone(), violations.clone());
                        let options = (i % 3 == 1).then_some(DEFERRED);
                        commit(&session, options, move |tx| {
                            async move {
                                let n = increment(&tx.doc(&NOTE, DocArgs::owned(id), None).await?)?;
                                let seen = published.lock().len();
                                if n != 1.0 + seen as f64 {
                                    violations.push(format!(
                                        "commit {k}.{i} read n = {n} with {seen} increments published"
                                    ));
                                }
                                Ok(())
                            }
                            .boxed()
                        })
                    })
                    .collect();
                for result in futures::future::join_all(commits).await {
                    result.expect("the commit resolves");
                }
            }
        })
        .await;
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
        let reopened = new_session(storage.clone());
        assert_eq!(
            note(&reopened, id).await,
            Some(1.0 + (CALLERS * PER_CALLER) as f64)
        );
        reopened.close(&ctx()).await.unwrap();
    }
}

async fn note(
    session: &pi_durable::session::session::SessionImpl,
    id: pi_durable::types::ConversationId,
) -> Option<f64> {
    session
        .snapshot(&NOTE, DocArgs::owned(id), &ctx())
        .await
        .unwrap()
        .and_then(|value| value.get("n").and_then(Json::as_f64))
}

/// The kind of job [`delivers_every_outcome_in_line_order`] makes, and the outcome it expects.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    Write,
    NoWrites,
    Read,
    OwnError,
    Deferred,
}

/// A job's outcome, as its caller awaits it.
type Job = BoxFuture<'static, Result<(), AbortReason>>;

/// spec.md:86 (invariant 7), spec.md:1894-1897: every job's outcome (commits with and without writes, reads,
/// deferred commits, callback errors) is delivered in line order. Callers on several threads make the jobs and hand
/// their futures to the test body, which polls them all in one task, later jobs in line order first: a job found
/// pending after a later job was found settled got its outcome out of order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delivers_every_outcome_in_line_order() {
    const PER_CALLER: usize = 10;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 5);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<(
            String,
            Kind,
            BoxFuture<'static, Result<(), AbortReason>>,
        )>();
        let handles: Vec<_> = (0..CALLERS)
            .map(|k| {
                let (session, ids, line, sender) =
                    (session.clone(), ids.clone(), line.clone(), sender.clone());
                tokio::spawn(async move {
                    for i in 0..PER_CALLER {
                        let tag = format!("{k}.{i}");
                        let id = ids[k * PER_CALLER + i];
                        let kind = [
                            Kind::Write,
                            Kind::NoWrites,
                            Kind::Read,
                            Kind::OwnError,
                            Kind::Deferred,
                        ][(k + i) % 5];
                        let job = outcome_job(&session, id, tag.clone(), &line, kind);
                        sender.send((tag, kind, job)).unwrap();
                        if i % 3 == 0 {
                            tokio::task::yield_now().await;
                        }
                    }
                })
            })
            .collect();
        drop(sender);
        let total = CALLERS * PER_CALLER;
        let violations = Violations::default();
        // Each job's tag, kind and future, until it settled.
        let mut jobs: Vec<(String, Kind, Option<Job>)> = Vec::new();
        // The highest line position of the jobs found settled. A job that ran on the core after this poll read the
        // positions is looked up again once it settled, since it logs its tag before that.
        let mut highest_settled: Option<usize> = None;
        let mut settled = 0;
        std::future::poll_fn(|cx| {
            while let Poll::Ready(Some((tag, kind, job))) = receiver.poll_recv(cx) {
                jobs.push((tag, kind, Some(job)));
            }
            let positions: HashMap<String, usize> = line
                .lock()
                .iter()
                .enumerate()
                .map(|(position, tag)| (tag.clone(), position))
                .collect();
            let mut order: Vec<usize> = (0..jobs.len()).filter(|&j| jobs[j].2.is_some()).collect();
            order.sort_by_key(|&j| Reverse(positions.get(&jobs[j].0).copied().unwrap_or(usize::MAX)));
            for j in order {
                let position = positions.get(&jobs[j].0).copied();
                let (tag, kind, job) = &mut jobs[j];
                let Some(future) = job else { continue };
                match future.poll_unpin(cx) {
                    Poll::Ready(result) => {
                        *job = None;
                        settled += 1;
                        let ok = !matches!(kind, Kind::OwnError);
                        match (&result, ok) {
                            (Ok(()), true) => {}
                            (Err(error), false) if message(error) == "own" => {}
                            (result, _) => violations.push(format!("{tag} ({kind:?}) settled with {result:?}")),
                        }
                        // A job that ran after the positions were read: its tag is on the line now, as every kind
                        // logs it before it settles.
                        let position = position.unwrap_or_else(|| {
                            line.lock().iter().position(|logged| logged == tag).unwrap_or(usize::MAX)
                        });
                        highest_settled = Some(highest_settled.map_or(position, |highest| highest.max(position)));
                    }
                    Poll::Pending => {
                        if let (Some(position), Some(highest)) = (position, highest_settled)
                            && highest > position
                        {
                            violations.push(format!(
                                "{tag} at line position {position} was pending after the job at {highest} settled"
                            ));
                        }
                    }
                }
            }
            if settled == total { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
        for handle in handles {
            handle.await.unwrap();
        }
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}

fn outcome_job(
    session: &Arc<pi_durable::session::session::SessionImpl>,
    id: pi_durable::types::ConversationId,
    tag: String,
    line: &Log,
    kind: Kind,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    let line = line.clone();
    match kind {
        Kind::Write => tagged(session, id, tag, &line, None)
            .map(|result| result.map(|_| ()))
            .boxed(),
        Kind::Deferred => tagged(session, id, tag, &line, Some(DEFERRED))
            .map(|result| result.map(|_| ()))
            .boxed(),
        Kind::NoWrites => commit(session, None, move |_tx| {
            async move {
                line.lock().push(tag);
                Ok(())
            }
            .boxed()
        }),
        Kind::OwnError => commit(session, None, move |_tx| {
            async move {
                line.lock().push(tag);
                Err(plain_error("own"))
            }
            .boxed()
        }),
        Kind::Read => session.read_on_line(move |_storage| {
            async move {
                line.lock().push(tag);
                Ok(())
            }
            .boxed()
        }),
    }
}

/// spec.md:86-88 (invariant 7), spec.md:1966-1967, spec.md:6307-6308: watch listeners run later, as tasks the line
/// never waits for; commits never wait for a callback to settle. A watch's listener blocks until the end of the test;
/// callers on several threads commit to the document it watches and to others meanwhile, and every commit resolves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_line_never_waits_for_a_watch_listener() {
    const PER_CALLER: usize = 5;
    for iteration in 0..10 {
        let storage = TestStorage::with_latency(200, iteration + 13);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let watch = session
            .watch_doc(&NOTE, DocArgs::owned(ids[0]), &ctx())
            .await
            .unwrap()
            .expect("the note exists");
        let entered = Latch::new();
        let release = Latch::new();
        let listener: Listener<WatchCall<pi_durable::types::JsonObject>> = {
            let (entered, release) = (entered.clone(), release.clone());
            Arc::new(move |_call, _context| {
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    entered.open();
                    release.wait().await;
                    Ok(())
                }
                .boxed()
            })
        };
        watch.start(listener).unwrap();
        let line = Log::default();
        tagged(&session, ids[0], "first".to_owned(), &line, None)
            .await
            .unwrap();
        entered.wait().await;
        let resolved = tokio::time::timeout(
            Duration::from_secs(10),
            on_threads(CALLERS, |k| {
                let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
                async move {
                    let commits: Vec<_> = (0..PER_CALLER)
                        .map(|i| {
                            // Every caller also commits to the watched note.
                            let id = if i == 0 {
                                ids[0]
                            } else {
                                ids[k * PER_CALLER + i]
                            };
                            tagged(&session, id, format!("{k}.{i}"), &line, None)
                        })
                        .collect();
                    for result in futures::future::join_all(commits).await {
                        result.expect("the commit resolves");
                    }
                }
            }),
        )
        .await;
        assert!(
            resolved.is_ok(),
            "iteration {iteration}: a commit waited for the watch listener"
        );
        release.open();
        watch.stop().await;
        session.close(&ctx()).await.unwrap();
    }
}

/// spec.md:6143, spec.md:6302-6308: a watch has one serialized listener: it awaits the listener before its next call,
/// and each call has the newest committed value, so the values it delivers only grow. Callers on several threads
/// increment the watched note while the listener sleeps a little in each call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_a_watch_listener_one_call_at_a_time_in_commit_order() {
    const PER_CALLER: usize = 10;
    for iteration in 0..10 {
        let storage = TestStorage::with_latency(100, iteration + 17);
        let session = new_session(storage.clone());
        let id = conversations(&session, 1).await[0];
        let watch = session
            .watch_doc(&NOTE, DocArgs::owned(id), &ctx())
            .await
            .unwrap()
            .expect("the note exists");
        let active = Arc::new(AtomicUsize::new(0));
        let values: Arc<Mutex<Vec<f64>>> = Arc::default();
        let violations = Violations::default();
        let listener: Listener<WatchCall<pi_durable::types::JsonObject>> = {
            let (active, values, violations) = (active.clone(), values.clone(), violations.clone());
            Arc::new(move |call, _context| {
                let (active, values, violations) =
                    (active.clone(), values.clone(), violations.clone());
                async move {
                    if active.fetch_add(1, Ordering::SeqCst) > 0 {
                        violations.push("two listener calls overlapped".to_owned());
                    }
                    if let WatchCall::Value { value, .. } = call {
                        let n = value.get("n").and_then(Json::as_f64).unwrap_or(-1.0);
                        values.lock().push(n);
                    }
                    tokio::time::sleep(Duration::from_micros(300)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                }
                .boxed()
            })
        };
        watch.start(listener).unwrap();
        let line = Log::default();
        on_threads(CALLERS, |k| {
            let (session, line) = (session.clone(), line.clone());
            async move {
                let commits: Vec<_> = (0..PER_CALLER)
                    .map(|i| tagged(&session, id, format!("{k}.{i}"), &line, None))
                    .collect();
                for result in futures::future::join_all(commits).await {
                    result.expect("the commit resolves");
                }
            }
        })
        .await;
        let last = 1.0 + (CALLERS * PER_CALLER) as f64;
        eventually(|| values.lock().last() == Some(&last)).await;
        let values = values.lock().clone();
        if values.windows(2).any(|pair| pair[0] >= pair[1]) {
            violations.push(format!("values did not grow: {values:?}"));
        }
        violations.assert_none();
        watch.stop().await;
        session.close(&ctx()).await.unwrap();
    }
}

/// spec.md:1915-1917, spec.md:1920-1922: host `observeCommits()` observers of a commit run before the next commit is
/// published. At each host observer call, the commit it gets is the newest the Session's own observers have.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_observers_of_a_commit_run_before_the_next_is_published() {
    host_observers(false).await;
}

/// As [`host_observers_of_a_commit_run_before_the_next_is_published`], with each caller's commits run through
/// `SessionImpl::run_on_core` from tasks of the 4-worker runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_observers_of_a_commit_run_on_the_core_from_multi_thread_callers_run_before_the_next_is_published()
 {
    host_observers(true).await;
}

/// Callers on several threads commit; at each host observer call, the commit it gets is the newest publication.
/// With `run_on_core`, each caller makes its commits in code run on the core.
async fn host_observers(run_on_core: bool) {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(200, iteration + 19);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        let published = follow(&session);
        let violations = Violations::default();
        let hosts = {
            let (published, violations) = (published.clone(), violations.clone());
            HostObserver::checking(move |publication| {
                let tags = change_tags(&publication.changes);
                let newest = published.lock().last().map(|newest| newest.tags.clone());
                if newest.as_ref() != Some(&tags) {
                    violations.push(format!(
                        "host observer got {tags:?} while the newest publication was {newest:?}"
                    ));
                }
            })
        };
        session.observe_commits(hosts.clone());
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let runner = session.clone();
                let commits = async move {
                    let commits: Vec<_> = (0..PER_CALLER)
                        .map(|i| {
                            tagged(
                                &session,
                                ids[k * PER_CALLER + i],
                                format!("{k}.{i}"),
                                &line,
                                None,
                            )
                        })
                        .collect();
                    for result in futures::future::join_all(commits).await {
                        result.expect("the commit resolves");
                    }
                };
                if run_on_core {
                    runner.run_on_core(move || commits).await;
                } else {
                    commits.await;
                }
            }
        })
        .await;
        eventually(|| hosts.len() == CALLERS * PER_CALLER).await;
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}

/// Where the continuation of a public wait runs.
#[derive(Clone, Copy)]
pub enum Continuation {
    /// Host code run on the core with `run_on_core`, called from a host thread other than the core's, one per caller,
    /// each with a single-threaded runtime. A plain caller outside the core, on either kind of runtime, is promised
    /// only that it was resumed before the core's next step (PORTING.md, "Runtime"; `rust_port`); upstream's test
    /// body runs on the Session's event loop, and `run_on_core` is its port.
    HostThreadRunOnCore,
    /// A task spawned on the Session's core, as upstream's continuations run on the Session's event loop.
    Core,
    /// Host code run on the core with `run_on_core`, called from tasks of the test's 4-worker runtime: the form a
    /// multi-threaded host uses to get upstream's full order.
    RunOnCore,
}

/// Hold one commit in storage, admit `count` more from several callers, release them so the writer stores them in one
/// call, and check at each commit's continuation that nothing was published after it.
async fn commit_continuations(continuation: Continuation) {
    const COUNT: usize = 6;
    for iteration in 0..50 {
        let storage = TestStorage::new();
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, COUNT + 1).await);
        let line = Log::default();
        let published = follow(&session);
        let (entered, release) = storage.hold_next();
        let first = tagged(&session, ids[COUNT], "held".to_owned(), &line, None);
        entered.wait().await;
        let violations = Violations::default();
        let handles: Vec<_> = (0..COUNT)
            .map(|k| {
                let core = session.core().clone();
                let runner = session.clone();
                let (session, ids, line, published, violations) = (
                    session.clone(),
                    ids.clone(),
                    line.clone(),
                    published.clone(),
                    violations.clone(),
                );
                let caller = async move {
                    let tag = format!("{k}");
                    let result = tagged(&session, ids[k], tag.clone(), &line, None).await;
                    // The continuation: what is published when it starts.
                    let published = published.lock().clone();
                    result.expect("the commit resolves");
                    check_newest(&published, &tag, "commit", &violations);
                };
                match continuation {
                    Continuation::HostThreadRunOnCore => {
                        crate::support::on_own_thread(async move {
                            runner.run_on_core(move || caller).await
                        })
                    }
                    Continuation::Core => core.spawn(caller),
                    Continuation::RunOnCore => tokio::spawn(runner.run_on_core(move || caller)),
                }
            })
            .collect();
        eventually(|| line.lock().len() == COUNT + 1).await;
        release.open();
        first.await.unwrap();
        for handle in handles {
            handle.await.unwrap();
        }
        assert_eq!(
            storage.calls.load(Ordering::SeqCst),
            3,
            "iteration {iteration}: setup, held, the rest"
        );
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}

/// The continuation of a wait for `tag`'s commit started when `published` was published: nothing after it may be.
fn check_newest(
    published: &[crate::support::Published],
    tag: &str,
    what: &str,
    violations: &Violations,
) {
    let Some(mine) = published
        .iter()
        .position(|p| p.tags.iter().any(|t| t == tag))
    else {
        violations.push(format!(
            "the continuation of {what} {tag} started before it was published"
        ));
        return;
    };
    let after: Vec<String> = published[mine + 1..]
        .iter()
        .flat_map(|p| p.tags.clone())
        .collect();
    if mine + 1 != published.len() {
        violations.push(format!(
            "the continuation of {what} {tag} started after {} more publications ({after:?})",
            published.len() - mine - 1
        ));
    }
}

/// spec.md:1920-1923, group-commit.md:28-29 and 217-220, writer.ts:74-75 and 239: two commits of one storage call are
/// published a macrotask apart, so the continuation of the `commit()` the first resolves starts before the second is
/// published. Upstream runs every continuation on the Session's event loop; here each caller is a host thread with a
/// single-threaded runtime of its own that runs its commit and continuation through `SessionImpl::run_on_core`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published()
 {
    commit_continuations(Continuation::HostThreadRunOnCore).await;
}

/// As [`a_commit_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published`], with the continuations
/// spawned on the Session's core: the form upstream's event loop gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_continuation_on_the_core_starts_before_the_next_commit_is_published() {
    commit_continuations(Continuation::Core).await;
}

/// As [`a_commit_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published`], with each caller a task
/// of the 4-worker runtime that runs its commit and continuation through `SessionImpl::run_on_core`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_continuation_run_on_the_core_from_a_multi_thread_caller_starts_before_the_next_commit_is_published()
 {
    commit_continuations(Continuation::RunOnCore).await;
}

/// spec.md:1953-1957: an observer detached before the dispatch of a commit does not get it. Observers are detached
/// from host threads while callers commit; no observer gets a commit once its `detach()` returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_detached_host_observer_gets_no_commit_once_detach_returned() {
    const OBSERVERS: usize = 8;
    const PER_CALLER: usize = 8;
    for iteration in 0..50 {
        let storage = TestStorage::with_latency(100, iteration + 23);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let violations = Violations::default();
        let detached: Vec<Arc<AtomicBool>> = (0..OBSERVERS).map(|_| Arc::default()).collect();
        let observations: Vec<_> = detached
            .iter()
            .enumerate()
            .map(|(j, detached)| {
                let (detached, violations) = (detached.clone(), violations.clone());
                session.observe_commits(HostObserver::checking(move |publication| {
                    if detached.load(Ordering::SeqCst) {
                        violations.push(format!(
                            "observer {j} got seq {:?} after its detach returned",
                            publication.seq
                        ));
                    }
                }))
            })
            .collect();
        let line = Log::default();
        let detachers: Vec<_> = observations
            .into_iter()
            .zip(detached.iter().cloned())
            .enumerate()
            .map(|(j, (observation, detached))| {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_micros(150 * j as u64)).await;
                    (observation.detach)();
                    detached.store(true, Ordering::SeqCst);
                })
            })
            .collect();
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let commits: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        tagged(
                            &session,
                            ids[k * PER_CALLER + i],
                            format!("{k}.{i}"),
                            &line,
                            None,
                        )
                    })
                    .collect();
                for result in futures::future::join_all(commits).await {
                    result.expect("the commit resolves");
                }
            }
        })
        .await;
        for detacher in detachers {
            detacher.await.unwrap();
        }
        // One more commit, after every detach returned.
        tagged(&session, ids[0], "last".to_owned(), &line, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}

/// spec.md:1957-1958: a host observer's `end` comes once the Session has closed, after its last publication. Callers
/// commit from several threads while another thread closes the Session; no publication reaches the observer after
/// `end`, and it got every commit that resolved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_observer_ends_after_its_last_publication() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 29);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let hosts = HostObserver::new();
        session.observe_commits(hosts.clone());
        let line = Log::default();
        let resolved: Log = Log::default();
        let closer = {
            let session = session.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(2)).await;
                session.close(&ctx()).await
            })
        };
        on_threads(CALLERS, |k| {
            let (session, ids, line, resolved) =
                (session.clone(), ids.clone(), line.clone(), resolved.clone());
            async move {
                for i in 0..PER_CALLER {
                    let tag = format!("{k}.{i}");
                    if tagged(&session, ids[k * PER_CALLER + i], tag.clone(), &line, None)
                        .await
                        .is_ok()
                    {
                        resolved.lock().push(tag);
                    }
                }
            }
        })
        .await;
        closer.await.unwrap().unwrap();
        assert!(
            hosts.ended.lock().is_some(),
            "iteration {iteration}: the observer ended"
        );
        assert_eq!(
            hosts.after_end.load(Ordering::SeqCst),
            0,
            "iteration {iteration}"
        );
        let got: HashSet<String> = hosts.tags().into_iter().collect();
        for tag in resolved.lock().iter() {
            assert!(
                got.contains(tag),
                "iteration {iteration}: {tag} resolved but the observer never got it"
            );
        }
    }
}

/// spec.md:1960-1961, spec.md:1980-1981: close listeners run when close begins, after admission is sealed. A caller
/// that saw the close listener run before it called `commit()` gets a rejection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_listeners_run_after_admission_is_sealed() {
    const PER_CALLER: usize = 30;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(100, iteration + 31);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let sealed = Arc::new(AtomicBool::new(false));
        {
            let sealed = sealed.clone();
            session.subscribe_close(Box::new(move || {
                sealed.store(true, Ordering::SeqCst);
                Ok(())
            }));
        }
        let violations = Violations::default();
        let line = Log::default();
        let closer = {
            let session = session.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                session.close(&ctx()).await
            })
        };
        on_threads(CALLERS, |k| {
            let (session, ids, line, sealed, violations) = (
                session.clone(),
                ids.clone(),
                line.clone(),
                sealed.clone(),
                violations.clone(),
            );
            async move {
                for i in 0..PER_CALLER {
                    let before = sealed.load(Ordering::SeqCst);
                    let result = tagged(
                        &session,
                        ids[k * PER_CALLER + i],
                        format!("{k}.{i}"),
                        &line,
                        None,
                    )
                    .await;
                    if before && result.is_ok() {
                        violations.push(format!(
                            "commit {k}.{i}, made after the close listener ran, resolved"
                        ));
                    }
                    tokio::time::sleep(Duration::from_micros(50)).await;
                }
            }
        })
        .await;
        closer.await.unwrap().unwrap();
        violations.assert_none();
    }
}

/// spec.md:1980-1986, group-commit.md:223-226: closing lets the admitted callbacks finish, settles and publishes every
/// pending and in-flight storage call, and then closes Storage. Callers commit from several threads while another
/// closes; Storage closes after its last commit call ended, and every commit that resolved is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_stores_and_publishes_every_admitted_commit_before_storage_closes() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(400, iteration + 37);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        let resolved: Arc<Mutex<Vec<usize>>> = Arc::default();
        let closer = {
            let session = session.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                session.close(&ctx()).await
            })
        };
        on_threads(CALLERS, |k| {
            let (session, ids, line, resolved) =
                (session.clone(), ids.clone(), line.clone(), resolved.clone());
            async move {
                let commits: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        let index = k * PER_CALLER + i;
                        tagged(&session, ids[index], format!("{k}.{i}"), &line, None)
                            .map(move |result| result.ok().map(|_| index))
                    })
                    .collect();
                for index in futures::future::join_all(commits)
                    .await
                    .into_iter()
                    .flatten()
                {
                    resolved.lock().push(index);
                }
            }
        })
        .await;
        closer.await.unwrap().unwrap();
        let events = storage.events.lock().clone();
        let close = events
            .iter()
            .position(|event| *event == StorageEvent::Close);
        let last_end = events
            .iter()
            .rposition(|event| matches!(event, StorageEvent::CallEnd { .. }));
        assert!(close.is_some(), "iteration {iteration}: Storage closed");
        assert!(
            last_end < close,
            "iteration {iteration}: Storage closed before its last call ended: {events:?}"
        );
        let reopened = new_session(storage.clone());
        let resolved = resolved.lock().clone();
        for index in resolved {
            assert_eq!(
                note(&reopened, ids[index]).await,
                Some(2.0),
                "iteration {iteration}: commit {index}"
            );
        }
        reopened.close(&ctx()).await.unwrap();
    }
}

/// spec.md:1986-1989, group-commit.md:227-228: `unloadDocuments()` waits until every commit admitted before it is
/// published. A commit is held in storage while several threads unload; no unload resolves before it is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unload_waits_until_every_admitted_commit_is_published() {
    for iteration in 0..20 {
        let storage = TestStorage::new();
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS).await);
        let line = Log::default();
        let published = follow(&session);
        let (entered, release) = storage.hold_next();
        let held = tagged(&session, ids[0], "held".to_owned(), &line, None);
        entered.wait().await;
        let violations = Violations::default();
        let unloads: Vec<_> = (0..CALLERS)
            .map(|k| {
                let (session, published, violations) =
                    (session.clone(), published.clone(), violations.clone());
                tokio::spawn(async move {
                    session
                        .unload_documents()
                        .await
                        .expect("the unload resolves");
                    if !published
                        .lock()
                        .iter()
                        .any(|p| p.tags.iter().any(|tag| tag == "held"))
                    {
                        violations.push(format!(
                            "unload {k} resolved before the held commit was published"
                        ));
                    }
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(
            unloads.iter().all(|unload| !unload.is_finished()),
            "iteration {iteration}: an unload resolved while a commit admitted before it was in flight"
        );
        release.open();
        held.await.unwrap();
        for unload in unloads {
            unload.await.unwrap();
        }
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}

/// spec.md:2063-2066, group-commit.md:212-213: held operations leave their queue at a commit's logical admission, so
/// a commit never stores a hold adopted after it in line order, and every stored document is a state memory had.
/// Callers on several threads increment three notes, every other commit deferred; each stored revision a host observer
/// sees of a note is higher than the one before, and after close the reopened notes have every increment.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_never_stores_a_hold_adopted_after_it() {
    const PER_CALLER: usize = 12;
    const NOTES: usize = 3;
    for iteration in 0..10 {
        let storage = TestStorage::with_latency(300, iteration + 41);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, NOTES).await);
        let stored: Arc<Mutex<HashMap<pi_durable::types::ConversationId, Vec<f64>>>> =
            Arc::default();
        let hosts = {
            let stored = stored.clone();
            HostObserver::checking(move |publication| {
                for change in &publication.changes {
                    if let CommitChange::Document(DocumentCommitChange::Change {
                        conversation_id: Some(id),
                        value,
                        ..
                    }) = change
                        && let Some(n) = value.get("n").and_then(Json::as_f64)
                    {
                        stored.lock().entry(*id).or_default().push(n);
                    }
                }
            })
        };
        session.observe_commits(hosts.clone());
        let line = Log::default();
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let commits: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        let options = (i % 2 == 0).then_some(DEFERRED);
                        tagged(
                            &session,
                            ids[(k + i) % NOTES],
                            format!("{k}.{i}"),
                            &line,
                            options,
                        )
                    })
                    .collect();
                for result in futures::future::join_all(commits).await {
                    result.expect("the commit resolves");
                }
            }
        })
        .await;
        session.close(&ctx()).await.unwrap();
        for (id, values) in stored.lock().iter() {
            assert!(
                values.windows(2).all(|pair| pair[0] < pair[1]),
                "iteration {iteration}: stored revisions of {id:?} went back: {values:?}"
            );
        }
        let reopened = new_session(storage.clone());
        let mut total = 0.0;
        for id in ids.iter() {
            total += note(&reopened, *id).await.unwrap() - 1.0;
        }
        assert_eq!(
            total,
            (CALLERS * PER_CALLER) as f64,
            "iteration {iteration}"
        );
        reopened.close(&ctx()).await.unwrap();
    }
}

/// A commit that appends an entry of kind `refuse` besides its note, which [`TestStorage::set_refuse`] refuses.
pub fn refused_commit(
    session: &pi_durable::session::session::SessionImpl,
    id: pi_durable::types::ConversationId,
    line: &Log,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    let line = line.clone();
    commit(session, None, move |tx| {
        async move {
            increment(&tx.doc(&NOTE, DocArgs::owned(id), None).await?)?;
            tx.append_entry(id, EntryDraft::new("refuse".to_owned()))
                .await?;
            line.lock().push("refuse".to_owned());
            Ok(())
        }
        .boxed()
    })
}

pub fn refuses(writes: &[StorageWrite]) -> bool {
    writes
        .iter()
        .any(|write| matches!(write, StorageWrite::Entry { value } if value.kind == "refuse"))
}

/// spec.md:6927-6935, spec.md:6952-6953, spec.md:64-66: each commit of a storage call gets its own outcome, in line
/// order: the commits before a refused one resolve, it rejects with the refusal, and every job after it in line order
/// gets `SessionFailed`, also when its callback ran before the failure; nothing after it is published. Callers on
/// several threads make commits and line reads; one commit in the middle is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outcomes_after_a_refused_commit_are_session_failed_in_line_order() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 43);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        storage.set_refuse(refuses);
        let line = Log::default();
        let published = follow(&session);
        let outcomes: Arc<Mutex<HashMap<String, Result<(), AbortReason>>>> = Arc::default();
        on_threads(CALLERS, |k| {
            let (session, ids, line, outcomes) =
                (session.clone(), ids.clone(), line.clone(), outcomes.clone());
            async move {
                let jobs: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        let tag = format!("{k}.{i}");
                        let id = ids[k * PER_CALLER + i];
                        let job = if k == 0 && i == PER_CALLER / 2 {
                            refused_commit(&session, id, &line)
                        } else if i % 3 == 2 {
                            outcome_job(&session, id, tag.clone(), &line, Kind::Read)
                        } else {
                            outcome_job(&session, id, tag.clone(), &line, Kind::Write)
                        };
                        let tag = if k == 0 && i == PER_CALLER / 2 {
                            "refuse".to_owned()
                        } else {
                            tag
                        };
                        job.map(move |result| (tag, result))
                    })
                    .collect();
                for (tag, result) in futures::future::join_all(jobs).await {
                    outcomes.lock().insert(tag, result);
                }
            }
        })
        .await;
        let line = line.lock().clone();
        let outcomes = outcomes.lock();
        let refused = line
            .iter()
            .position(|tag| tag == "refuse")
            .expect("the refused commit ran");
        let mut violations = Vec::new();
        for (position, tag) in line.iter().enumerate() {
            let outcome = &outcomes[tag];
            let expected = match position.cmp(&refused) {
                std::cmp::Ordering::Less => outcome.is_ok(),
                std::cmp::Ordering::Equal => outcome
                    .as_ref()
                    .is_err_and(|error| message(error) == "refused"),
                std::cmp::Ordering::Greater => outcome.as_ref().is_err_and(is_session_failed),
            };
            if !expected {
                violations.push(format!(
                    "{tag} at {position} (refused at {refused}): {outcome:?}"
                ));
            }
        }
        for (tag, outcome) in outcomes.iter() {
            if !line.contains(tag) && !outcome.as_ref().is_err_and(is_session_failed) {
                violations.push(format!("{tag}, made after the failure: {outcome:?}"));
            }
        }
        let after: Vec<String> = tags_of(&published)
            .into_iter()
            .filter(|tag| {
                line.iter()
                    .position(|t| t == tag)
                    .is_none_or(|position| position >= refused)
            })
            .collect();
        if !after.is_empty() {
            violations.push(format!(
                "published at or after the refused commit: {after:?}"
            ));
        }
        assert!(
            violations.is_empty(),
            "iteration {iteration}: {violations:#?}"
        );
    }
}

/// spec.md:6930-6933, spec.md:6963-6965, writer.ts:195-198 and 284-286: a refusal fails the Session once the commits
/// before it are published and the host observers got the last of them. Close listeners run when the failure closes
/// the Session; at that point the host observer has every commit the Session's own observers have.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_session_fails_after_host_observers_got_every_published_commit() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 47);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        storage.set_refuse(refuses);
        let line = Log::default();
        let published = follow(&session);
        let hosts = HostObserver::new();
        session.observe_commits(hosts.clone());
        let violations = Violations::default();
        {
            let (published, hosts, violations) =
                (published.clone(), hosts.clone(), violations.clone());
            session.subscribe_close(Box::new(move || {
                let (own, host) = (published.lock().len(), hosts.len());
                if own != host {
                    violations.push(format!(
                        "the Session failed when host observers had {host} of {own} published commits"
                    ));
                }
                Ok(())
            }));
        }
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let jobs: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        let id = ids[k * PER_CALLER + i];
                        if k == 1 && i == PER_CALLER / 2 {
                            refused_commit(&session, id, &line)
                        } else {
                            outcome_job(&session, id, format!("{k}.{i}"), &line, Kind::Write)
                        }
                    })
                    .collect();
                futures::future::join_all(jobs).await;
            }
        })
        .await;
        assert!(
            session.failure().is_some(),
            "iteration {iteration}: the Session failed"
        );
        violations.assert_none();
    }
}

/// What one commit of [`one_call`] came to: its outcome, and at the moment it settled, whether it was published and
/// whether the host observers had it.
struct Settled {
    tag: String,
    result: Result<f64, AbortReason>,
    published: bool,
    host_got: bool,
}

/// Admit `count` commits from tasks of the test's runtime while a first one is held in storage, run `arm` once their
/// callbacks ran (with their tags in line order), then release them, so the writer stores them in one call. Returns
/// what each settled to, in line order, and the Session.
async fn one_call(
    iteration: u64,
    count: usize,
    storage: &Arc<TestStorage>,
    arm: impl FnOnce(&pi_durable::session::session::SessionImpl, &[String]),
) -> (
    Vec<Settled>,
    Arc<pi_durable::session::session::SessionImpl>,
    crate::support::Publications,
) {
    let session = new_session(storage.clone());
    let ids = Arc::new(conversations(&session, count + 1).await);
    let line = Log::default();
    let published = follow(&session);
    let hosts = HostObserver::new();
    session.observe_commits(hosts.clone());
    let (entered, release) = storage.hold_next();
    let first = tagged(&session, ids[count], "held".to_owned(), &line, None);
    entered.wait().await;
    let handles: Vec<_> = (0..count)
        .map(|k| {
            let (session, ids, line, published, hosts) = (
                session.clone(),
                ids.clone(),
                line.clone(),
                published.clone(),
                hosts.clone(),
            );
            tokio::spawn(async move {
                let tag = format!("{k}");
                let result = tagged(&session, ids[k], tag.clone(), &line, None).await;
                let published = published.lock().iter().any(|p| p.tags.contains(&tag));
                let host_got = hosts.tags().contains(&tag);
                Settled {
                    tag,
                    result,
                    published,
                    host_got,
                }
            })
        })
        .collect();
    eventually(|| line.lock().len() == count + 1).await;
    let order: Vec<String> = line.lock()[1..].to_vec();
    arm(&session, &order);
    release.open();
    first.await.expect("the held commit resolves");
    let mut settled: HashMap<String, Settled> = HashMap::new();
    for handle in handles {
        let one = handle.await.unwrap();
        settled.insert(one.tag.clone(), one);
    }
    assert_eq!(
        storage.calls.load(Ordering::SeqCst),
        3,
        "iteration {iteration}: setup, held, the rest"
    );
    let settled = order
        .iter()
        .map(|tag| settled.remove(tag).expect("every commit settled"))
        .collect();
    (settled, session, published)
}

/// spec.md:6936-6940, spec.md:62-64, group-commit.md:138-139: a storage call that rejects after storing some of its
/// commits does not roll them back: they are published, host observers get them, and then they reject with the
/// storage error, as do the commits it did not store, which are not published; the Session fails with that error.
/// Callers on several threads admit commits behind a held one; the call that stores them stores half and rejects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_rejects_after_storing_publishes_what_it_stored_then_rejects_every_commit() {
    const COUNT: usize = 6;
    const STORED: usize = 3;
    for iteration in 0..30 {
        let storage = TestStorage::new();
        let (settled, session, _) = one_call(iteration, COUNT, &storage, |_, _| {
            storage.reject_next_after(STORED);
        })
        .await;
        let mut violations = Vec::new();
        for (position, one) in settled.iter().enumerate() {
            let stored = position < STORED;
            let rejected = one
                .result
                .as_ref()
                .is_err_and(|error| message(error) == crate::support::STORAGE_LOST);
            if !rejected || one.published != stored || one.host_got != stored {
                violations.push(format!(
                    "commit {} at {position} (stored: {stored}): {:?}, published {}, host observers got it {}",
                    one.tag, one.result, one.published, one.host_got
                ));
            }
        }
        assert!(
            violations.is_empty(),
            "iteration {iteration}: {violations:#?}"
        );
        assert_eq!(
            session.failure().map(|error| message(&error)).as_deref(),
            Some(crate::support::STORAGE_LOST),
            "iteration {iteration}: the Session failed with the storage error"
        );
        assert_eq!(
            storage.durable.load(Ordering::SeqCst),
            2 + STORED,
            "iteration {iteration}: setup, held and the stored part are durable"
        );
    }
}

/// The error a test's adoption spy throws.
const ADOPTION_FAILED: &str = "adoption failed";

/// spec.md:6941-6945, group-commit.md:140-141: a commit whose adoption throws rejects with the adoption error and the
/// Session fails; the commits after it in the call are durable but not published, and reject with `SessionFailed`.
/// The commits before it are published and resolve. Callers on several threads admit commits behind a held one; the
/// third of the call fails to adopt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_commits_after_one_whose_adoption_throws_are_durable_unpublished_and_session_failed() {
    const COUNT: usize = 6;
    const FAILS: usize = 2;
    for iteration in 0..30 {
        let storage = TestStorage::new();
        let (settled, session, _) = one_call(iteration, COUNT, &storage, |_, _| {
            // The held commit adopts first, then the call's in line order.
            let adopted = AtomicUsize::new(0);
            pi_durable::session::transaction::spy_adopt(Some(Box::new(move || {
                if adopted.fetch_add(1, Ordering::SeqCst) == 1 + FAILS {
                    Err(plain_error(ADOPTION_FAILED))
                } else {
                    Ok(())
                }
            })));
        })
        .await;
        pi_durable::session::transaction::spy_adopt(None);
        check_failed_publication(iteration, &settled, FAILS, ADOPTION_FAILED, false);
        assert_eq!(
            session.failure().map(|error| message(&error)).as_deref(),
            Some(ADOPTION_FAILED),
            "iteration {iteration}: the Session failed with the adoption error"
        );
        assert_eq!(
            storage.durable.load(Ordering::SeqCst),
            2 + COUNT,
            "iteration {iteration}: every commit of the call is durable"
        );
    }
}

/// The error a test's own observer throws.
const OBSERVER_FAILED: &str = "observer failed";

/// spec.md:6941-6945, group-commit.md:140-141: a commit whose own observer (`followCommits`) throws stands and
/// resolves, and the Session fails; the commits after it in the call are durable but not published, and reject with
/// `SessionFailed`. Callers on several threads admit commits behind a held one; an own observer throws at the third
/// of the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_commits_after_one_whose_own_observer_throws_are_durable_unpublished_and_session_failed()
 {
    const COUNT: usize = 6;
    const FAILS: usize = 2;
    for iteration in 0..30 {
        let storage = TestStorage::new();
        let (settled, session, _) = one_call(iteration, COUNT, &storage, |session, order| {
            let failing = order[FAILS].clone();
            session
                .follow_commits(Arc::new(move |publication, _| {
                    if crate::support::observed_tags(publication).contains(&failing) {
                        Err(plain_error(OBSERVER_FAILED))
                    } else {
                        Ok(())
                    }
                }))
                .expect("the Session takes followers");
        })
        .await;
        check_failed_publication(iteration, &settled, FAILS, OBSERVER_FAILED, true);
        assert_eq!(
            session.failure().map(|error| message(&error)).as_deref(),
            Some(OBSERVER_FAILED),
            "iteration {iteration}: the Session failed with the observer's error"
        );
        assert_eq!(
            storage.durable.load(Ordering::SeqCst),
            2 + COUNT,
            "iteration {iteration}: every commit of the call is durable"
        );
    }
}

/// The outcomes of a call whose commit at `fails` failed to publish with `error`: the ones before resolve and are
/// published; it rejects with `error`, or resolves when it `stands`; the ones after reject with `SessionFailed`,
/// unpublished.
fn check_failed_publication(
    iteration: u64,
    settled: &[Settled],
    fails: usize,
    error: &str,
    stands: bool,
) {
    let mut violations = Vec::new();
    for (position, one) in settled.iter().enumerate() {
        let expected = match position.cmp(&fails) {
            std::cmp::Ordering::Less => one.result.is_ok() && one.published,
            std::cmp::Ordering::Equal if stands => one.result.is_ok(),
            std::cmp::Ordering::Equal => one
                .result
                .as_ref()
                .is_err_and(|failure| message(failure) == error),
            std::cmp::Ordering::Greater => {
                one.result.as_ref().is_err_and(is_session_failed) && !one.published
            }
        };
        if !expected {
            violations.push(format!(
                "commit {} at {position} (fails at {fails}): {:?}, published {}",
                one.tag, one.result, one.published
            ));
        }
    }
    assert!(
        violations.is_empty(),
        "iteration {iteration}: {violations:#?}"
    );
}

/// spec.md:1896-1897, group-commit.md:203-206, session.ts:481-486: a scheduler commit (`commit_internal`) that writes
/// nothing and waited at no gate delivers at once, ahead of the outcome of an unpublished commit before it; one that
/// writes waits for its own publication and every earlier outcome. A commit is held in storage while callers on
/// several threads make internal commits without writes, then with writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_internal_commit_without_writes_delivers_at_once_and_one_with_writes_after_its_publication()
 {
    for iteration in 0..20 {
        let storage = TestStorage::new();
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS + 1).await);
        let line = Log::default();
        let published = follow(&session);
        let (entered, release) = storage.hold_next();
        let first = tagged(&session, ids[CALLERS], "held".to_owned(), &line, None);
        entered.wait().await;
        on_threads(CALLERS, |k| {
            let (session, published) = (session.clone(), published.clone());
            async move {
                let empty = session
                    .commit_internal(Box::new(move |_tx| async move { Ok(k) }.boxed()), &ctx());
                let result = tokio::time::timeout(Duration::from_secs(10), empty)
                    .await
                    .expect(
                        "an internal commit without writes delivers while an earlier one is held",
                    );
                assert_eq!(result.unwrap(), k);
                assert!(
                    !tags_of(&published).contains(&"held".to_owned()),
                    "the held commit is unpublished"
                );
            }
        })
        .await;
        let violations = Violations::default();
        let writers: Vec<_> = (0..CALLERS)
            .map(|k| {
                let (session, ids, published, violations) = (
                    session.clone(),
                    ids.clone(),
                    published.clone(),
                    violations.clone(),
                );
                tokio::spawn(async move {
                    let tag = format!("internal.{k}");
                    let written = tag.clone();
                    let id = ids[k];
                    let result = session
                        .commit_internal(
                            Box::new(move |tx| {
                                async move {
                                    let draft = tx.doc(&NOTE, DocArgs::owned(id), None).await?;
                                    increment(&draft)?;
                                    draft
                                        .set("tag", written.as_str())
                                        .map_err(AbortReason::error)?;
                                    Ok(())
                                }
                                .boxed()
                            }),
                            &ctx(),
                        )
                        .await;
                    let tags = tags_of(&published);
                    result.expect("the internal commit resolves");
                    if !tags.contains(&"held".to_owned()) || !tags.contains(&tag) {
                        violations.push(format!(
                            "internal commit {tag} resolved when {tags:?} were published"
                        ));
                    }
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(
            writers.iter().all(|writer| !writer.is_finished()),
            "iteration {iteration}: no internal commit with writes resolved while the held commit is unpublished"
        );
        release.open();
        first.await.unwrap();
        for writer in writers {
            writer.await.unwrap();
        }
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}
