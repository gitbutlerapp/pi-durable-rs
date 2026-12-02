//! Guarantees of packages/durable/docs/spec.md about the Harness: task waits and close.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use pi_durable::types::TaskId;

use crate::harness_support::{open, tasks_in_conversations};
use crate::support::{
    HostObserver, Log, Published, TestStorage, Violations, conversations, ctx, eventually, follow,
    is_terminal, on_threads, tagged, task_records,
};

const TASKS: usize = 6;
const LOAD_CALLERS: usize = 3;

/// Where the continuation of a public wait runs.
#[derive(Clone, Copy)]
enum Continuation {
    /// A host thread other than the core's, one per caller, each with a single-threaded runtime. A caller on a
    /// multi-threaded runtime runs in parallel with the core once it took a result, so there the guarantee covers only
    /// that it resumed before the next publication, which no test can observe from inside the caller
    /// (`core_thread::Delivered`).
    Host,
    /// A task spawned on the Session's core, as upstream's continuations run on the Session's event loop.
    Core,
}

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
                    Continuation::Host => crate::support::on_own_thread(waiter),
                    Continuation::Core => session.core().spawn(waiter),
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
/// commit resolves starts after the host observers got the commit and before the next commit is published. Here the
/// continuations run on host threads, as a Rust host's do; upstream runs them on the Session's event loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_for_task_continuation_on_a_host_thread_starts_before_the_next_commit_is_published()
{
    wait_continuations(Continuation::Host).await;
}

/// As [`a_wait_for_task_continuation_on_a_host_thread_starts_before_the_next_commit_is_published`], with the waits
/// made and continued on the Session's core: the form upstream's event loop gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_for_task_continuation_on_the_core_starts_before_the_next_commit_is_published() {
    wait_continuations(Continuation::Core).await;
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
