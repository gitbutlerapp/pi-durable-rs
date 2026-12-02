//! Guarantees of packages/durable/docs/spec.md about the Harness: task waits and close.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable::harness::types::OnReport;
use pi_durable::session::session::SessionImpl;
use pi_durable::types::{SubmissionId, TaskId};
use pi_js::AbortReason;

use crate::harness_support::{
    chats, done, input, open, open_chat, open_reporting, tasks_in_conversations,
};
use crate::spec::{Continuation, refused_commit, refuses};
use crate::support::{
    HostObserver, Log, Published, TestStorage, Violations, conversations, ctx, eventually, follow,
    is_session_failed, is_terminal, message, on_threads, settled_submissions, tagged, task_records,
};

const TASKS: usize = 6;
const LOAD_CALLERS: usize = 3;

/// The continuation of the wait for `id` started when `published` was published: the commit that made `id` terminal
/// is the newest.
fn check_terminal_is_newest(published: &[Published], id: TaskId, violations: &Violations) {
    let Some(mine) = published.iter().position(|p| p.terminal.contains(&id)) else {
        violations.push(format!(
            "the wait for task {id} resolved before its terminal commit was published"
        ));
        return;
    };
    if mine + 1 != published.len() {
        let after: Vec<String> = published[mine + 1..]
            .iter()
            .flat_map(|p| p.tags.clone())
            .collect();
        violations.push(format!(
            "the continuation of the wait for task {id} started after {} more publications ({after:?})",
            published.len() - mine - 1
        ));
    }
}

/// Tasks complete one by one while load callers on other threads commit to other conversations, so the writer stores
/// a terminal commit and later commits in one call. At each `waitForTask()` continuation the terminal commit is the
/// newest publication, and the host observers already got it.
async fn wait_continuations(continuation: Continuation) {
    const LOAD_PER_CALLER: usize = 200;
    // Waits whose terminal commit shared a storage call with a later commit: the case the guarantee is about.
    let mut shared = 0;
    for iteration in 0..50 {
        let storage = TestStorage::with_latency(300, iteration + 71);
        let opened = open(storage.clone()).await;
        let session = opened.session.clone();
        let pairs = tasks_in_conversations(&session, &opened.gated, TASKS).await;
        let load = Arc::new(conversations(&session, LOAD_CALLERS * LOAD_PER_CALLER).await);
        let published = follow(&session);
        let hosts = HostObserver::new();
        opened.harness.observe_commits(hosts.clone());
        let violations = Violations::default();
        let done = Arc::new(AtomicBool::new(false));
        let line = Log::default();
        let loaders: Vec<_> = (0..LOAD_CALLERS)
            .map(|k| {
                let (session, load, line, done) =
                    (session.clone(), load.clone(), line.clone(), done.clone());
                tokio::spawn(async move {
                    for i in 0..LOAD_PER_CALLER {
                        if done.load(Ordering::SeqCst) {
                            break;
                        }
                        tagged(
                            &session,
                            load[k * LOAD_PER_CALLER + i],
                            format!("load.{k}.{i}"),
                            &line,
                            None,
                        )
                        .await
                        .expect("the load commit resolves");
                    }
                })
            })
            .collect();
        let waiters: Vec<_> = pairs
            .iter()
            .enumerate()
            .map(|(j, &(_, id))| {
                let (harness, tasks, published, hosts, violations) = (
                    opened.harness.clone(),
                    opened.tasks.clone(),
                    published.clone(),
                    hosts.clone(),
                    violations.clone(),
                );
                let waiter = async move {
                    tokio::time::sleep(Duration::from_micros(400 * j as u64)).await;
                    // Registered on the line at the call, before the gate lets the task complete.
                    let wait = harness.wait_for_task(id, &ctx());
                    tasks.gate(id).open();
                    let settled = wait.await;
                    // The continuation: what is published when it starts.
                    let published = published.lock().clone();
                    let host_got = hosts
                        .got
                        .lock()
                        .iter()
                        .any(|publication| {
                            task_records(&publication.changes)
                                .iter()
                                .any(|record| record.id == id && is_terminal(record))
                        });
                    let settled = settled.expect("the wait resolves");
                    assert!(is_terminal(&settled));
                    check_terminal_is_newest(&published, id, &violations);
                    if !host_got {
                        violations.push(format!(
                            "the wait for task {id} resolved before the host observers got its terminal commit"
                        ));
                    }
                };
                match continuation {
                    Continuation::HostThreadRunOnCore => {
                        let harness = opened.harness.clone();
                        crate::support::on_own_thread(async move {
                            harness.run_on_core(move || waiter).await
                        })
                    }
                    Continuation::Core => session.core().spawn(waiter),
                    Continuation::RunOnCore => {
                        tokio::spawn(opened.harness.run_on_core(move || waiter))
                    }
                }
            })
            .collect();
        for waiter in waiters {
            waiter.await.unwrap();
        }
        done.store(true, Ordering::SeqCst);
        for loader in loaders {
            loader.await.unwrap();
        }
        {
            let published = published.lock();
            for &(_, id) in &pairs {
                let mine = published.iter().position(|p| p.terminal.contains(&id));
                let call = |p: &Published| p.seq.and_then(|seq| storage.call_of(seq));
                if let Some(mine) = mine
                    && let Some(next) = published.get(mine + 1)
                    && call(&published[mine]).is_some()
                    && call(&published[mine]) == call(next)
                {
                    shared += 1;
                }
            }
        }
        violations.assert_none();
        opened.harness.close(&ctx()).await.unwrap();
    }
    assert!(
        shared > 0,
        "no terminal commit shared a storage call with a later one"
    );
}

/// spec.md:1915-1917 and 1920-1923, group-commit.md:28-29 and 217-220: the continuation of a `waitForTask()` that a
/// commit resolves starts after the host observers got the commit and before the next commit is published. Upstream
/// runs the continuations on the Session's event loop; here each waiter is a host thread with a single-threaded
/// runtime of its own that makes and continues its wait through `Harness::run_on_core`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_for_task_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published()
 {
    wait_continuations(Continuation::HostThreadRunOnCore).await;
}

/// As [`a_wait_for_task_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published`], with the waits
/// made and continued on the Session's core: the form upstream's event loop gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_for_task_continuation_on_the_core_starts_before_the_next_commit_is_published() {
    wait_continuations(Continuation::Core).await;
}

/// As [`a_wait_for_task_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published`], with each waiter a
/// task of the 4-worker runtime that makes and continues its wait through `Harness::run_on_core`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_for_task_continuation_run_on_the_core_from_a_multi_thread_caller_starts_before_the_next_commit_is_published()
 {
    wait_continuations(Continuation::RunOnCore).await;
}

/// Conversations answer one input each with the faux provider while load callers on other threads commit to other
/// conversations, so the writer stores a commit that settles a submission and later commits in one call. At each
/// `Submission.wait()` continuation the commit that settled the submission is the newest publication, and the host
/// observers already got it.
async fn submission_wait_continuations(continuation: Continuation) {
    const CHATS: usize = 4;
    const LOAD_PER_CALLER: usize = 300;
    // Waits whose settling commit shared a storage call with a later commit: the case the guarantee is about.
    let mut shared = 0;
    for iteration in 0..30 {
        let storage = TestStorage::with_latency(300, iteration + 131);
        let opened = open_chat(storage.clone()).await;
        let session = opened.session.clone();
        opened
            .faux
            .set_responses((0..CHATS).map(|_| done()).collect());
        let chats = chats(&opened.harness, CHATS).await;
        let load = Arc::new(conversations(&session, LOAD_CALLERS * LOAD_PER_CALLER).await);
        let published = follow(&session);
        let hosts = HostObserver::new();
        opened.harness.observe_commits(hosts.clone());
        let violations = Violations::default();
        let done_loading = Arc::new(AtomicBool::new(false));
        let line = Log::default();
        let loaders: Vec<_> = (0..LOAD_CALLERS)
            .map(|k| {
                let (session, load, line, done_loading) = (
                    session.clone(),
                    load.clone(),
                    line.clone(),
                    done_loading.clone(),
                );
                tokio::spawn(async move {
                    for i in 0..LOAD_PER_CALLER {
                        if done_loading.load(Ordering::SeqCst) {
                            break;
                        }
                        tagged(
                            &session,
                            load[k * LOAD_PER_CALLER + i],
                            format!("load.{k}.{i}"),
                            &line,
                            None,
                        )
                        .await
                        .expect("the load commit resolves");
                    }
                })
            })
            .collect();
        let settled_ids: Arc<Mutex<Vec<SubmissionId>>> = Arc::default();
        let waiters: Vec<_> = chats
            .iter()
            .enumerate()
            .map(|(j, chat)| {
                let (chat, published, hosts, violations, settled_ids) = (
                    chat.clone(),
                    published.clone(),
                    hosts.clone(),
                    violations.clone(),
                    settled_ids.clone(),
                );
                let waiter = async move {
                    tokio::time::sleep(Duration::from_micros(500 * j as u64)).await;
                    let submission = chat
                        .submit(input(&format!("hello {j}")), &ctx())
                        .await
                        .expect("the input is admitted");
                    let id = submission.id();
                    let settled = submission.wait(&ctx()).await;
                    // The continuation: what is published when it starts.
                    let published = published.lock().clone();
                    let host_got = hosts.got.lock().iter().any(|publication| {
                        settled_submissions(&publication.changes).contains(&id)
                    });
                    settled.expect("the wait resolves");
                    settled_ids.lock().push(id);
                    check_settling_is_newest(&published, id, &violations);
                    if !host_got {
                        violations.push(format!(
                            "the wait for submission {id} resolved before the host observers got its settling commit"
                        ));
                    }
                };
                match continuation {
                    Continuation::HostThreadRunOnCore => {
                        let harness = opened.harness.clone();
                        crate::support::on_own_thread(async move {
                            harness.run_on_core(move || waiter).await
                        })
                    }
                    Continuation::Core => session.core().spawn(waiter),
                    Continuation::RunOnCore => {
                        tokio::spawn(opened.harness.run_on_core(move || waiter))
                    }
                }
            })
            .collect();
        for waiter in waiters {
            waiter.await.unwrap();
        }
        done_loading.store(true, Ordering::SeqCst);
        for loader in loaders {
            loader.await.unwrap();
        }
        {
            let published = published.lock();
            for id in settled_ids.lock().iter() {
                let mine = published.iter().position(|p| p.settled.contains(id));
                let call = |p: &Published| p.seq.and_then(|seq| storage.call_of(seq));
                if let Some(mine) = mine
                    && let Some(next) = published.get(mine + 1)
                    && call(&published[mine]).is_some()
                    && call(&published[mine]) == call(next)
                {
                    shared += 1;
                }
            }
        }
        violations.assert_none();
        opened.harness.close(&ctx()).await.unwrap();
    }
    assert!(
        shared > 0,
        "no settling commit shared a storage call with a later one"
    );
}

/// The continuation of the wait for submission `id` started when `published` was published: the commit that settled
/// it is the newest.
fn check_settling_is_newest(published: &[Published], id: SubmissionId, violations: &Violations) {
    let Some(mine) = published.iter().position(|p| p.settled.contains(&id)) else {
        violations.push(format!(
            "the wait for submission {id} resolved before its settling commit was published"
        ));
        return;
    };
    if mine + 1 != published.len() {
        let after: Vec<String> = published[mine + 1..]
            .iter()
            .flat_map(|p| p.tags.clone())
            .collect();
        violations.push(format!(
            "the continuation of the wait for submission {id} started after {} more publications ({after:?})",
            published.len() - mine - 1
        ));
    }
}

/// spec.md:1922-1923, group-commit.md:219-220: the continuation of a `Submission.wait()` that a commit resolves starts
/// before the next commit is published. Upstream runs the continuations on the Session's event loop; here each waiter
/// is a host thread with a single-threaded runtime of its own that submits, waits and continues through
/// `Harness::run_on_core`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submission_wait_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published()
 {
    submission_wait_continuations(Continuation::HostThreadRunOnCore).await;
}

/// As [`a_submission_wait_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published`], with the waits
/// made and continued on the Session's core.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submission_wait_continuation_on_the_core_starts_before_the_next_commit_is_published() {
    submission_wait_continuations(Continuation::Core).await;
}

/// As [`a_submission_wait_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published`], with each
/// waiter a task of the 4-worker runtime that submits, waits and continues through `Harness::run_on_core`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submission_wait_continuation_run_on_the_core_from_a_multi_thread_caller_starts_before_the_next_commit_is_published()
 {
    submission_wait_continuations(Continuation::RunOnCore).await;
}

/// spec.md:1960-1965: close listeners run when close begins, and the Harness signals task invocations after every
/// close listener ran. Close listeners are subscribed from several threads, tasks run, and another thread closes the
/// Harness while load callers commit. Every invocation's abort listener, which runs where the signal fires (on the
/// core, the one form this covers), finds every close listener ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn task_invocations_are_signalled_after_every_close_listener_ran() {
    const LISTENERS: usize = 8;
    const LOAD_PER_CALLER: usize = 40;
    for iteration in 0..30 {
        let storage = TestStorage::with_latency(300, iteration + 79);
        let opened = open(storage.clone()).await;
        let session = opened.session.clone();
        let ran = Arc::new(AtomicUsize::new(0));
        let violations = Violations::default();
        let started: Arc<Mutex<HashSet<TaskId>>> = Arc::default();
        let signalled = Arc::new(AtomicUsize::new(0));
        {
            let (ran, violations, started, signalled) = (
                ran.clone(),
                violations.clone(),
                started.clone(),
                signalled.clone(),
            );
            opened.tasks.on_run(move |id, signal| {
                started.lock().insert(id);
                let (ran, violations, signalled) =
                    (ran.clone(), violations.clone(), signalled.clone());
                signal.add_abort_listener_or_run(move || {
                    signalled.fetch_add(1, Ordering::SeqCst);
                    let ran = ran.load(Ordering::SeqCst);
                    if ran != LISTENERS {
                        violations.push(format!(
                            "task {id} was signalled after {ran} of {LISTENERS} close listeners ran"
                        ));
                    }
                });
            });
        }
        let pairs = tasks_in_conversations(&session, &opened.gated, TASKS).await;
        let load = Arc::new(conversations(&session, LOAD_CALLERS * LOAD_PER_CALLER).await);
        eventually(|| started.lock().len() == TASKS).await;
        on_threads(LISTENERS, |_| {
            let (harness, ran) = (opened.harness.clone(), ran.clone());
            async move {
                harness.subscribe_close(Box::new(move || {
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }));
            }
        })
        .await;
        let line = Log::default();
        let closer = {
            let harness = opened.harness.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                harness.close(&ctx()).await
            })
        };
        on_threads(LOAD_CALLERS, |k| {
            let (session, load, line) = (session.clone(), load.clone(), line.clone());
            async move {
                for i in 0..LOAD_PER_CALLER {
                    if tagged(
                        &session,
                        load[k * LOAD_PER_CALLER + i],
                        format!("load.{k}.{i}"),
                        &line,
                        None,
                    )
                    .await
                    .is_err()
                    {
                        break;
                    }
                }
            }
        })
        .await;
        closer.await.unwrap().unwrap();
        assert_eq!(
            signalled.load(Ordering::SeqCst),
            pairs.len(),
            "iteration {iteration}: every task was signalled"
        );
        violations.assert_none();
    }
}

/// Abort each task but the last, then the last, and close: `await abortTask(id); await close()`. Load callers commit
/// meanwhile, so the core has work of its own to go on with. Checks that the last task's abort handler did not start
/// before close sealed admission: once sealed, the scheduler's drain starts nothing, and reopening runs the handler.
async fn abort_then_close(continuation: Continuation) {
    const LOAD_PER_CALLER: usize = 100;
    for iteration in 0..30 {
        let storage = TestStorage::with_latency(100, iteration + 113);
        let opened = open(storage.clone()).await;
        let session = opened.session.clone();
        let started: Arc<Mutex<HashSet<TaskId>>> = Arc::default();
        {
            let started = started.clone();
            opened.tasks.on_run(move |id, _signal| {
                started.lock().insert(id);
            });
        }
        let sealed = Arc::new(AtomicBool::new(false));
        {
            let sealed = sealed.clone();
            opened.harness.subscribe_close(Box::new(move || {
                sealed.store(true, Ordering::SeqCst);
                Ok(())
            }));
        }
        // Whether close had sealed admission when each abort handler started.
        let handlers: Arc<Mutex<Vec<(TaskId, bool)>>> = Arc::default();
        {
            let (sealed, handlers) = (sealed.clone(), handlers.clone());
            opened.tasks.on_abort(move |id| {
                handlers.lock().push((id, sealed.load(Ordering::SeqCst)));
            });
        }
        let pairs = tasks_in_conversations(&session, &opened.gated, TASKS).await;
        let load = Arc::new(conversations(&session, LOAD_CALLERS * LOAD_PER_CALLER).await);
        eventually(|| started.lock().len() == TASKS).await;
        let line = Log::default();
        let loaders: Vec<_> = (0..LOAD_CALLERS)
            .map(|k| {
                let (session, load, line) = (session.clone(), load.clone(), line.clone());
                tokio::spawn(async move {
                    for i in 0..LOAD_PER_CALLER {
                        let committed = tagged(
                            &session,
                            load[k * LOAD_PER_CALLER + i],
                            format!("load.{k}.{i}"),
                            &line,
                            None,
                        )
                        .await;
                        if committed.is_err() {
                            break;
                        }
                    }
                })
            })
            .collect();
        let ids: Vec<TaskId> = pairs.iter().map(|&(_, id)| id).collect();
        let harness = opened.harness.clone();
        let caller = async move {
            for &id in &ids {
                harness
                    .abort_task(id, &ctx())
                    .await
                    .expect("the abort marks");
            }
            harness.close(&ctx()).await.expect("the Harness closes");
        };
        match continuation {
            Continuation::HostThreadRunOnCore => {
                let harness = opened.harness.clone();
                crate::support::on_own_thread(
                    async move { harness.run_on_core(move || caller).await },
                )
                .await
                .unwrap()
            }
            Continuation::Core => session.core().spawn(caller).await.unwrap(),
            Continuation::RunOnCore => tokio::spawn(opened.harness.run_on_core(move || caller))
                .await
                .unwrap(),
        }
        for loader in loaders {
            loader.await.unwrap();
        }
        let last = pairs.last().expect("a task").1;
        let early = handlers
            .lock()
            .iter()
            .any(|&(id, sealed)| id == last && !sealed);
        assert!(
            !early,
            "iteration {iteration}: the last task's abort handler started before close sealed admission"
        );
    }
}

/// scheduler.ts:1957-1962, harness-tasks.test.ts ("signals and joins the run before returning, then runs the abort
/// handler"): `abortTask()` signals and joins the run and returns; its abort handler starts in a later step of the
/// core. After `await abortTask(id); await close()`, the continuation calls `close()` before the core's next step, so
/// close seals admission before the abort handler starts. Upstream's caller runs on the Session's event loop; here it
/// is a host thread with a single-threaded runtime of its own that runs both calls through `Harness::run_on_core`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_after_an_awaited_abort_task_run_on_the_core_from_a_host_thread_seals_before_the_abort_handler_starts()
 {
    abort_then_close(Continuation::HostThreadRunOnCore).await;
}

/// As [`close_after_an_awaited_abort_task_run_on_the_core_from_a_host_thread_seals_before_the_abort_handler_starts`], with the caller a
/// task of the Session's core.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_after_an_awaited_abort_task_on_the_core_seals_before_the_abort_handler_starts() {
    abort_then_close(Continuation::Core).await;
}

/// As [`close_after_an_awaited_abort_task_run_on_the_core_from_a_host_thread_seals_before_the_abort_handler_starts`], with the caller a
/// task of the 4-worker runtime that runs both calls through `Harness::run_on_core`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_after_an_awaited_abort_task_run_on_the_core_from_a_multi_thread_caller_seals_before_the_abort_handler_starts()
 {
    abort_then_close(Continuation::RunOnCore).await;
}

/// What `onReport` saw of one report: the error's message, whether the Session had failed, and whether a commit the
/// handler made was rejected with `SessionFailed`.
#[derive(Debug, Clone, PartialEq)]
struct Reported {
    message: String,
    failed: bool,
    call_back_rejected: bool,
}

/// spec.md:6903-6905: `HarnessOptions.onReport` gets the error that fails the Session once, after the Session is
/// sealed, so a report handler that calls back finds it failed. Callers on several threads commit while one commit is
/// refused, which fails the Session; the handler commits back and records what it found.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_report_gets_the_failure_once_after_the_session_is_sealed() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 151);
        let reported: Arc<Mutex<Vec<Reported>>> = Arc::default();
        let reporting: Arc<std::sync::OnceLock<Arc<SessionImpl>>> = Arc::default();
        let on_report: OnReport = {
            let (reported, reporting) = (reported.clone(), reporting.clone());
            Arc::new(move |report| {
                let Some(session) = reporting.get() else {
                    return Ok(());
                };
                let failed = session.failure().is_some();
                let call_back =
                    crate::support::commit(session, None, |_tx| async { Ok(()) }.boxed())
                        .now_or_never();
                reported.lock().push(Reported {
                    message: message(&report.error),
                    failed,
                    call_back_rejected: matches!(call_back, Some(Err(error)) if is_session_failed(&error)),
                });
                Ok(())
            })
        };
        let opened = open_reporting(storage.clone(), on_report).await;
        let session = opened.session.clone();
        let _ = reporting.set(session.clone());
        let ids = Arc::new(conversations(&session, LOAD_CALLERS * PER_CALLER).await);
        storage.set_refuse(refuses);
        let line = Log::default();
        on_threads(LOAD_CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let jobs: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        let id = ids[k * PER_CALLER + i];
                        if k == 1 && i == PER_CALLER / 2 {
                            refused_commit(&session, id, &line).boxed()
                        } else {
                            tagged(&session, id, format!("{k}.{i}"), &line, None)
                                .map(|_| Ok(()))
                                .boxed()
                        }
                    })
                    .collect();
                let _: Vec<Result<(), AbortReason>> = futures::future::join_all(jobs).await;
            }
        })
        .await;
        eventually(|| session.failure().is_some()).await;
        let _ = opened.harness.closed().await;
        let refusals: Vec<Reported> = reported
            .lock()
            .iter()
            .filter(|report| report.message == "refused")
            .cloned()
            .collect();
        assert_eq!(
            refusals,
            [Reported {
                message: "refused".to_owned(),
                failed: true,
                call_back_rejected: true,
            }],
            "iteration {iteration}: one report of the refusal, after the seal"
        );
    }
}
