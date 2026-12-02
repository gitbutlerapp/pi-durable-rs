//! Guarantees of packages/durable/src/harness/scheduler.ts, with the statements of spec.md section 5.4 they implement.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use pi_durable::types::TaskId;

use crate::harness_support::{open, run_tag, tasks_in_conversations};
use crate::support::{
    HostObserver, Log, TestStorage, Violations, change_tags, conversations, ctx, eventually,
    follow, on_threads, tagged, tags_of, task_records,
};

const TASKS: usize = 6;
const LOAD_CALLERS: usize = 3;

/// Commit to the load conversations from `LOAD_CALLERS` threads until `done` is set or a commit is rejected.
fn load(
    session: &Arc<pi_durable::session::session::SessionImpl>,
    load: &Arc<Vec<pi_durable::types::ConversationId>>,
    per_caller: usize,
    done: &Arc<AtomicBool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let line = Log::default();
    (0..LOAD_CALLERS)
        .map(|k| {
            let (session, load, line, done) =
                (session.clone(), load.clone(), line.clone(), done.clone());
            tokio::spawn(async move {
                for i in 0..per_caller {
                    if done.load(Ordering::SeqCst) {
                        break;
                    }
                    if tagged(
                        &session,
                        load[k * per_caller + i],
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
            })
        })
        .collect()
}

/// scheduler.ts:855-858, spec.md:1913-1917: the abort signal of a run invocation whose task a commit newly marks
/// follows the commit's publication, after the host commit observers got it. Running tasks are aborted from several
/// threads at once while load callers commit; each invocation's abort listener, which runs where the signal fires (on
/// the core, the one form this covers), finds the mark published and given to the host observers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_abort_signal_follows_the_host_observers_of_the_mark() {
    const LOAD_PER_CALLER: usize = 200;
    for iteration in 0..30 {
        let storage = TestStorage::with_latency(300, iteration + 83);
        let opened = open(storage.clone()).await;
        let session = opened.session.clone();
        let published = follow(&session);
        let host_marked: Arc<Mutex<HashSet<TaskId>>> = Arc::default();
        let hosts = {
            let host_marked = host_marked.clone();
            HostObserver::checking(move |publication| {
                for record in task_records(&publication.changes) {
                    if record.abort_requested {
                        host_marked.lock().insert(record.id);
                    }
                }
            })
        };
        opened.harness.observe_commits(hosts.clone());
        let violations = Violations::default();
        let started: Arc<Mutex<HashSet<TaskId>>> = Arc::default();
        let signalled: Arc<Mutex<HashSet<TaskId>>> = Arc::default();
        {
            let (published, host_marked, violations, started, signalled) = (
                published.clone(),
                host_marked.clone(),
                violations.clone(),
                started.clone(),
                signalled.clone(),
            );
            opened.tasks.on_run(move |id, signal| {
                started.lock().insert(id);
                let (published, host_marked, violations, signalled) =
                    (published.clone(), host_marked.clone(), violations.clone(), signalled.clone());
                signal.add_abort_listener_or_run(move || {
                    signalled.lock().insert(id);
                    let own = published.lock().iter().any(|p| p.marked.contains(&id));
                    let host = host_marked.lock().contains(&id);
                    if !own || !host {
                        violations.push(format!(
                            "task {id} was signalled with its mark published {own}, given to host observers {host}"
                        ));
                    }
                });
            });
        }
        let pairs = tasks_in_conversations(&session, &opened.gated, TASKS).await;
        let load_ids = Arc::new(conversations(&session, LOAD_CALLERS * LOAD_PER_CALLER).await);
        eventually(|| started.lock().len() == TASKS).await;
        let done = Arc::new(AtomicBool::new(false));
        let loaders = load(&session, &load_ids, LOAD_PER_CALLER, &done);
        let pairs = Arc::new(pairs);
        on_threads(TASKS, |j| {
            let (harness, pairs) = (opened.harness.clone(), pairs.clone());
            async move {
                tokio::time::sleep(Duration::from_micros(300 * j as u64)).await;
                harness
                    .abort_task(pairs[j].1, &ctx())
                    .await
                    .expect("the abort resolves");
                harness
                    .wait_for_task(pairs[j].1, &ctx())
                    .await
                    .expect("the task ends");
            }
        })
        .await;
        done.store(true, Ordering::SeqCst);
        for loader in loaders {
            loader.await.unwrap();
        }
        assert_eq!(
            signalled.lock().len(),
            TASKS,
            "iteration {iteration}: every run invocation was signalled"
        );
        violations.assert_none();
        opened.harness.close(&ctx()).await.unwrap();
    }
}

/// spec.md:2509, scheduler.ts:306-310: a run invocation may not commit after its durable abort mark appears; a
/// runtime commit it queued either lands before the decision or is rejected. Each task commits to its conversation's
/// note in a loop; the tasks are aborted from several threads at once while load callers commit. No run commit of a
/// task is published after its mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_invocation_never_commits_after_its_abort_mark() {
    const LOAD_PER_CALLER: usize = 200;
    for iteration in 0..30 {
        let storage = TestStorage::with_latency(300, iteration + 89);
        let opened = open(storage.clone()).await;
        let session = opened.session.clone();
        let published = follow(&session);
        let violations = Violations::default();
        let marked: Arc<Mutex<HashSet<String>>> = Arc::default();
        let hosts = {
            let (marked, violations) = (marked.clone(), violations.clone());
            HostObserver::checking(move |publication| {
                for record in task_records(&publication.changes) {
                    if record.abort_requested {
                        marked.lock().insert(format!("run.{}", record.id));
                    }
                }
                for tag in change_tags(&publication.changes) {
                    if let Some((task, _)) = tag.rsplit_once('.')
                        && marked.lock().contains(task)
                    {
                        violations.push(format!("{tag} was published after the task's abort mark"));
                    }
                }
            })
        };
        opened.harness.observe_commits(hosts.clone());
        let pairs = Arc::new(tasks_in_conversations(&session, &opened.looping, TASKS).await);
        let load_ids = Arc::new(conversations(&session, LOAD_CALLERS * LOAD_PER_CALLER).await);
        {
            let (pairs, published) = (pairs.clone(), published.clone());
            eventually(move || {
                let tags: HashSet<String> = tags_of(&published).into_iter().collect();
                pairs.iter().all(|&(_, id)| tags.contains(&run_tag(id, 1)))
            })
            .await;
        }
        let done = Arc::new(AtomicBool::new(false));
        let loaders = load(&session, &load_ids, LOAD_PER_CALLER, &done);
        on_threads(TASKS, |j| {
            let (harness, pairs) = (opened.harness.clone(), pairs.clone());
            async move {
                tokio::time::sleep(Duration::from_micros(200 * j as u64)).await;
                harness
                    .abort_task(pairs[j].1, &ctx())
                    .await
                    .expect("the abort resolves");
                harness
                    .wait_for_task(pairs[j].1, &ctx())
                    .await
                    .expect("the task ends");
            }
        })
        .await;
        done.store(true, Ordering::SeqCst);
        for loader in loaders {
            loader.await.unwrap();
        }
        eventually(|| marked.lock().len() == TASKS).await;
        violations.assert_none();
        opened.harness.close(&ctx()).await.unwrap();
    }
}
