//! Guarantees of packages/durable/src/harness/scheduler.ts, with the statements of spec.md section 5.4 they implement.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable::harness::harness::harness_impl;
use pi_durable::session::session::ObservedCommit;
use pi_durable::types::{TaskId, TaskOptions, TaskOwnership, TaskRecord, Tx};
use serde_json::json;

use crate::harness_support::{open, run_tag, tasks_in_conversations};
use crate::support::{
    HostObserver, Log, TestStorage, Violations, change_tags, commit, conversations, ctx,
    eventually, follow, is_terminal, on_threads, tagged, tags_of, task_records,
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

/// spec.md:2487-2493, scheduler.ts:292-294 and 311-317: the scheduler's memory (`#live`) mirrors every committed
/// non-terminal task record and changes only as each commit is published, and its decisions, which read that memory in
/// regions that wait for an unpublished writer, never act on a write before its publication. Waiter tasks wait for
/// gated tasks, which callers on several threads end (some by opening the gate, some by aborting them) while load
/// callers commit, so the writer stores task commits several to a call. At each publication, once the scheduler's own
/// follower ran, its live records are those the publications so far leave non-terminal; each waiter resumes only once
/// the end of the task it waits for is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_scheduler_memory_mirrors_published_task_records_and_its_decisions_wait_for_them() {
    const LOAD_PER_CALLER: usize = 300;
    let mut compared = 0;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 167);
        let opened = open(storage.clone()).await;
        let session = opened.session.clone();
        let published = follow(&session);
        let violations = Violations::default();
        let comparisons = Arc::new(AtomicUsize::new(0));
        {
            let (harness, session, violations, comparisons) = (
                opened.harness.clone(),
                session.clone(),
                violations.clone(),
                comparisons.clone(),
            );
            // Seeded and attached in one call on the core, so no publication falls between.
            opened.session.core().call_sync(move || {
                let scheduler = move || {
                    harness_impl(harness.as_ref())
                        .expect("a HarnessImpl")
                        .live_records()
                };
                let mirror: Mutex<HashMap<TaskId, TaskRecord>> = Mutex::new(
                    scheduler()
                        .into_iter()
                        .map(|record| (record.id, record))
                        .collect(),
                );
                session
                    .follow_commits(Arc::new(move |publication, _| {
                        let ObservedCommit::Stored { seq, changes } = publication else {
                            return Ok(());
                        };
                        let mut mirror = mirror.lock();
                        let records = task_records(changes);
                        if !records.is_empty() {
                            comparisons.fetch_add(1, Ordering::SeqCst);
                        }
                        for record in records {
                            if is_terminal(record) {
                                mirror.remove(&record.id);
                            } else {
                                mirror.insert(record.id, record.clone());
                            }
                        }
                        let live: HashMap<TaskId, TaskRecord> = scheduler()
                            .into_iter()
                            .map(|record| (record.id, record))
                            .collect();
                        if live != *mirror {
                            let mut ids: Vec<_> = live.keys().chain(mirror.keys()).collect();
                            ids.sort();
                            ids.dedup();
                            let differ: Vec<_> = ids
                                .into_iter()
                                .filter(|id| live.get(id) != mirror.get(id))
                                .collect();
                            violations.push(format!(
                                "at seq {seq:?}, the scheduler's live records differ from the published ones for {differ:?}"
                            ));
                        }
                        Ok(())
                    }))
                    .expect("the Session takes followers");
            });
        }
        let pairs = tasks_in_conversations(&session, &opened.gated, TASKS).await;
        let deps: HashMap<TaskId, TaskId> = {
            let waiter = opened.waiter.clone();
            let pairs = pairs.clone();
            commit(&session, None, move |tx| {
                async move {
                    let mut created = HashMap::new();
                    for (conversation, dep) in pairs {
                        let mut options = TaskOptions::new(TaskOwnership::Conversation);
                        options.conversation_id = Some(conversation);
                        let id =
                            Tx::create_task(tx, &waiter, json!({ "on": dep }), options).await?;
                        created.insert(id, dep);
                    }
                    Ok(created)
                }
                .boxed()
            })
            .await
            .expect("the waiters are created")
        };
        {
            let (published, violations, deps) =
                (published.clone(), violations.clone(), deps.clone());
            opened.tasks.on_resume(move |id| {
                let dep = deps[&id];
                let ended = published
                    .lock()
                    .iter()
                    .any(|publication| publication.terminal.contains(&dep));
                if !ended {
                    violations.push(format!(
                        "waiter {id} resumed before the end of task {dep} was published"
                    ));
                }
            });
        }
        let load_ids = Arc::new(conversations(&session, LOAD_CALLERS * LOAD_PER_CALLER).await);
        let done = Arc::new(AtomicBool::new(false));
        let loaders = load(&session, &load_ids, LOAD_PER_CALLER, &done);
        let pairs = Arc::new(pairs);
        on_threads(TASKS, |k| {
            let (harness, tasks, pairs) =
                (opened.harness.clone(), opened.tasks.clone(), pairs.clone());
            async move {
                let dep = pairs[k].1;
                tokio::time::sleep(Duration::from_micros(200 * k as u64)).await;
                if k % 3 == 0 {
                    harness
                        .abort_task(dep, &ctx())
                        .await
                        .expect("the abort marks");
                } else {
                    tasks.gate(dep).open();
                }
            }
        })
        .await;
        for &waiter in deps.keys() {
            opened
                .harness
                .wait_for_task(waiter, &ctx())
                .await
                .expect("the waiter ends");
        }
        done.store(true, Ordering::SeqCst);
        for loader in loaders {
            loader.await.unwrap();
        }
        compared += comparisons.load(Ordering::SeqCst);
        violations.assert_none();
        opened.harness.close(&ctx()).await.unwrap();
    }
    assert!(
        compared >= 20 * 3 * TASKS,
        "the mirror was compared at {compared} publications that wrote task records"
    );
}
