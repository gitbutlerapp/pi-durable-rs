//! Port of packages/durable/test/harness-scheduler-retention.test.ts at upstream 867444aa6.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`). The gates, run counts and caught
//!   rejections upstream keeps in module maps, cleared in `afterEach`, live in a [`Gates`] per test, which its tasks
//!   read, since Rust runs the tests of this binary in parallel.
//! - `harness[SCHEDULER_INDEX_SIZES]` is `HarnessImpl::index_sizes`, compared as the whole [`IndexSizes`], which has
//!   one more field than upstream's: `pins`.
//! - `(tx as { setTask }).setTask(...)` is `Transaction::set_task` through `commitWith` on the Harness's Session.
//! - `storage.task` and `storage.scanSubmissions` replaced on a sqlite storage are the indexes file's `Hooked`, which
//!   wraps a Storage and delegates every Storage method, calling its hooks first.
//! - `eventually()` over an async check is the indexes file's `wait_until`, and `settled()` of a future the case
//!   does not keep is its `settles`; both flush with `core_thread::flush`, which waits until the Harness core is idle.
//! - Temporary directories are `tempfile` directories that the tests keep until they end, where upstream removes them
//!   in `afterEach`.
//! - "holds an owner for work its own terminal commit creates below a forgotten chain" runs its two commits, and
//!   "aborts work created in a forgotten conversation below an abort-marked owner before it runs" its body from the
//!   cancel on, through `Harness::run_on_core`, as upstream's run on the Harness's event loop: a caller off the core is
//!   only resumed before the core's next step (PORTING.md, "Runtime"). There `eventually()` takes a macrotask of the
//!   core (`core_thread::macrotask`) between checks.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use chord::delta::Json;
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::maybe_done;
use parking_lot::Mutex;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::scheduler::IndexSizes;
use pi_durable::harness::types::{AnyTask, Conversation, Harness};
use pi_durable::session::core_thread::macrotask;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    ConversationId, ConversationOwnership, DocArgs, NextTaskState, Storage, SubmissionId,
    TaskDefinition, TaskId, TaskRecord, Tx,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::harness_inbox::{input, json_of, sqlite, submit};
use crate::harness_scheduler_indexes::{
    Hooked, JsonTask, abort_aborted, commit, complete, conversation_owned, in_conversation,
    name_of, opened, outcome_status, phases, settles, status, status_is, task_owned, temp_path,
    wait_until,
};
use crate::session_support::{change, context};
use crate::task_support::{
    Deferred, OpenTasksOptions, aborted, completed, deferred, open_tasks, settled,
};

/// The gates of one test's tasks, how often each named task started its phase, and the rejected commits `Rejected`
/// caught.
#[derive(Default)]
struct Gates {
    gates: Mutex<HashMap<String, Deferred<()>>>,
    runs: Mutex<HashMap<String, usize>>,
    rejections: Mutex<Vec<AbortReason>>,
}

impl Gates {
    fn gate(&self, name: &str) -> Deferred<()> {
        self.gates
            .lock()
            .entry(name.to_owned())
            .or_insert_with(deferred)
            .clone()
    }

    fn open(&self, name: &str) {
        self.gate(name).resolve(());
    }

    fn runs(&self, name: &str) -> usize {
        self.runs.lock().get(name).copied().unwrap_or(0)
    }

    fn clear(&self) {
        self.gates.lock().clear();
        self.runs.lock().clear();
        self.rejections.lock().clear();
    }
}

/// The tasks of one test, reading its gates.
struct Tasks {
    gates: Arc<Gates>,
    hold: JsonTask,
    spawner: JsonTask,
    rejected: JsonTask,
    waiter: JsonTask,
}

fn conversation_of(input: &JsonValue) -> ConversationId {
    serde_json::from_value(input["into"].clone()).expect("a conversation ID")
}

fn tasks() -> Tasks {
    let gates = Arc::new(Gates::default());
    // Holds until its gate opens, then completes; its abort handler ends it `aborted`.
    let hold = {
        let gates = gates.clone();
        define_task(TaskDefinition {
            name: "test.retention.hold".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "hold" }))),
            phases: phases(
                "hold",
                Arc::new(move |task, runtime, ctx| {
                    let name = name_of(&task.input);
                    *gates.runs.lock().entry(name.clone()).or_default() += 1;
                    let gate = gates.gate(&name);
                    async move {
                        opened(gate, &runtime).await?;
                        complete(&runtime, &ctx).await
                    }
                    .boxed()
                }),
            ),
            abort: abort_aborted(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    };
    // Holds until its gate opens, then creates a held task `inside.<name>` in conversation `input.into` and ends.
    let spawner = {
        let (gates, hold) = (gates.clone(), hold.clone());
        define_task(TaskDefinition {
            name: "test.retention.spawner".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "hold" }))),
            phases: phases(
                "hold",
                Arc::new(move |task, runtime, ctx| {
                    let name = name_of(&task.input);
                    let into = conversation_of(&task.input);
                    let gate = gates.gate(&name);
                    let hold = hold.clone();
                    async move {
                        opened(gate, &runtime).await?;
                        runtime
                            .commit(
                                Box::new(move |tx, _current| {
                                    async move {
                                        tx.create_task(
                                            &hold,
                                            json!({ "name": format!("inside.{name}") }),
                                            in_conversation(into),
                                        )
                                        .await?;
                                        Ok(Some(completed(JsonValue::Null)))
                                    }
                                    .boxed()
                                }),
                                &ctx,
                                None,
                            )
                            .await
                    }
                    .boxed()
                }),
            ),
            abort: abort_aborted(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    };
    // Holds until `rejected` opens, then tries one terminal commit that creates a task in conversation `into` and a
    // child of its own, which the Transaction rejects as the task is ending. Catches the rejection and holds.
    let rejected = {
        let (gates, hold) = (gates.clone(), hold.clone());
        define_task(TaskDefinition {
            name: "test.retention.rejected".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "hold" }))),
            phases: phases(
                "hold",
                Arc::new(move |task, runtime, ctx| {
                    let (id, into) = (task.id, conversation_of(&task.input));
                    let gate = gates.gate("rejected");
                    let (gates, hold) = (gates.clone(), hold.clone());
                    async move {
                        opened(gate, &runtime).await?;
                        let committed = runtime
                            .commit(
                                Box::new(move |tx, _current| {
                                    async move {
                                        tx.create_task(
                                            &hold,
                                            json!({ "name": "staged" }),
                                            in_conversation(into),
                                        )
                                        .await?;
                                        tx.create_task(
                                            &hold,
                                            json!({ "name": "child" }),
                                            task_owned(id),
                                        )
                                        .await?;
                                        Ok(Some(completed(JsonValue::Null)))
                                    }
                                    .boxed()
                                }),
                                &ctx,
                                None,
                            )
                            .await;
                        if let Err(error) = committed {
                            gates.rejections.lock().push(error);
                        }
                        aborted(runtime.signal()).await
                    }
                    .boxed()
                }),
            ),
            abort: abort_aborted(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    };
    // Waits on the tasks in its input, then completes.
    let waiter = {
        let mut waiter_phases = phases(
            "wait",
            Arc::new(|task, runtime, ctx| {
                async move {
                    let on = task.input["on"].clone();
                    runtime
                        .commit(
                            Box::new(move |_tx, _current| {
                                async move {
                                    Ok(Some(next(json!({
                                        "status": "waiting",
                                        "checkpoint": { "phase": "done" },
                                        "on": on,
                                        "policy": "allSettled",
                                    }))))
                                }
                                .boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        waiter_phases.insert(
            "done".to_owned(),
            Arc::new(|_task, runtime, ctx| async move { complete(&runtime, &ctx).await }.boxed()),
        );
        define_task(TaskDefinition {
            name: "test.retention.waiter".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "wait" }))),
            phases: waiter_phases,
            abort: abort_aborted(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    };
    Tasks {
        gates,
        hold,
        spawner,
        rejected,
        waiter,
    }
}

fn next(value: JsonValue) -> NextTaskState {
    serde_json::from_value(value).expect("a next task state")
}

fn sizes(harness: &dyn Harness) -> IndexSizes {
    harness_impl(harness).expect("a Harness").index_sizes()
}

fn sqlite_path() -> (tempfile::TempDir, std::path::PathBuf) {
    temp_path("pi-durable-retention-")
}

struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
}

async fn open(t: &Tasks, storage: Arc<dyn Storage>) -> Opened {
    let opened = open_tasks(
        storage,
        vec![
            AnyTask::from(t.hold.clone()),
            AnyTask::from(t.spawner.clone()),
            AnyTask::from(t.rejected.clone()),
        ],
        OpenTasksOptions::default(),
    )
    .await
    .unwrap();
    let root = opened.harness.root(&context(), None).await.unwrap();
    opened.harness.resume().unwrap();
    Opened {
        harness: opened.harness,
        root,
    }
}

/// `open()` over a new sqlite storage, with the directory that holds it.
async fn open_new(t: &Tasks) -> (tempfile::TempDir, Opened) {
    let (directory, path) = sqlite_path();
    let opened = open(t, sqlite(&path).await).await;
    (directory, opened)
}

/// `(tx as { setTask }).setTask(...)` in a commit of the Harness's Session: `edit` changes the record it reads.
async fn set_task(
    harness: &dyn Harness,
    id: TaskId,
    edit: impl FnOnce(&mut TaskRecord) + Send + 'static,
) {
    harness_impl(harness)
        .expect("a Harness")
        .session()
        .commit_with(
            change(move |tx| {
                async move {
                    let mut record = tx.task(id).await?.expect("a task");
                    edit(&mut record);
                    tx.set_task(record)
                }
                .boxed()
            }),
            &context(),
            None,
            None,
        )
        .await
        .unwrap();
}

/// `conversation.commit((tx) => tx.createTask(Hold, { name }, { ownership: { kind: "conversation" } }))`.
async fn create(t: &Tasks, conversation: &dyn Conversation, name: &str) -> TaskId {
    let (hold, name) = (t.hold.clone(), name.to_owned());
    commit(conversation, move |tx| {
        async move {
            tx.create_task(&hold, json!({ "name": name }), conversation_owned())
                .await
        }
        .boxed()
    })
    .await
}

async fn conversation(harness: &dyn Harness, id: ConversationId) -> Arc<dyn Conversation> {
    harness
        .conversation(id, &context())
        .await
        .unwrap()
        .expect("a conversation")
}

/// Mark a conversation busy with `task` standing in for its run, so inputs queue.
async fn busy(conversation: &dyn Conversation, task: TaskId) {
    let id = conversation.id();
    commit(conversation, move |tx| {
        async move {
            let live = tx.doc(&LIVE_DOC.erased(), DocArgs::owned(id), None).await?;
            live.set(
                "run",
                Json::from(json!({ "taskId": task, "inputs": [], "turns": 0 })),
            )
            .map_err(AbortReason::error)
        }
        .boxed()
    })
    .await;
}

async fn submission_status(harness: &dyn Harness, id: SubmissionId) -> JsonValue {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("a submission");
    json_of(&submission.status(&context()).await.unwrap())
}

/// Wait until the submission is `unanswered`, then check it was withdrawn as `aborted`.
async fn withdrawn(harness: &Arc<dyn Harness>, id: SubmissionId) {
    let polled = harness.clone();
    wait_until(move || {
        let harness = polled.clone();
        async move { submission_status(harness.as_ref(), id).await["status"] == "unanswered" }
    })
    .await;
    assert_eq!(
        submission_status(harness.as_ref(), id).await["reason"],
        "aborted"
    );
}

/// Wait until the scheduler's drop queue is empty.
async fn drop_queue_empty(harness: &Arc<dyn Harness>) {
    let harness = harness.clone();
    wait_until(move || {
        let empty = sizes(harness.as_ref()).drop_queue == 0;
        async move { empty }
    })
    .await;
}

/// Under live `parent`: tool task T owning conversation C, a task in C; all of them end. Returns C.
async fn subagent_cycle(
    t: &Tasks,
    harness: &dyn Harness,
    root: &dyn Conversation,
    parent: TaskId,
    n: usize,
) -> ConversationId {
    let hold = t.hold.clone();
    let (tool, inner, child) = commit(root, move |tx| {
        async move {
            let tool = tx
                .create_task(
                    &hold,
                    json!({ "name": format!("tool{n}") }),
                    task_owned(parent),
                )
                .await?;
            let child = tx
                .create_conversation(ConversationOwnership::Task { task_id: tool })
                .await?;
            let inner = tx
                .create_task(
                    &hold,
                    json!({ "name": format!("inner{n}") }),
                    in_conversation(child.id),
                )
                .await?;
            Ok((tool, inner, child.id))
        }
        .boxed()
    })
    .await;
    t.gates.open(&format!("inner{n}"));
    t.gates.open(&format!("tool{n}"));
    harness.wait_for_task(inner, &context()).await.unwrap();
    harness.wait_for_task(tool, &context()).await.unwrap();
    child
}

/// The IDs a tree commit returns.
#[derive(Clone, Copy)]
struct Tree {
    p: TaskId,
    b: TaskId,
    c: ConversationId,
    keep: Option<TaskId>,
}

/// In `root`: live P -> B -> (A ->) conversation C, with a live child `keep` of P when asked.
async fn tree(
    t: &Tasks,
    root: &dyn Conversation,
    p_task: JsonTask,
    p_input: JsonValue,
    with_a: bool,
    with_keep: bool,
) -> Tree {
    let hold = t.hold.clone();
    commit(root, move |tx| {
        async move {
            let p = tx
                .create_task(&p_task, p_input, conversation_owned())
                .await?;
            let b = tx
                .create_task(&hold, json!({ "name": "b" }), task_owned(p))
                .await?;
            let owner = if with_a {
                tx.create_task(&hold, json!({ "name": "a" }), task_owned(b))
                    .await?
            } else {
                b
            };
            let c = tx
                .create_conversation(ConversationOwnership::Task { task_id: owner })
                .await?;
            let keep = if with_keep {
                Some(
                    tx.create_task(&hold, json!({ "name": "keep" }), task_owned(p))
                        .await?,
                )
            } else {
                None
            };
            Ok(Tree {
                p,
                b,
                c: c.id,
                keep,
            })
        }
        .boxed()
    })
    .await
}

mod scheduler_retention {
    use super::*;

    #[tokio::test]
    async fn forgets_ended_subagent_chains_once_their_work_ends() {
        let t = tasks();
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        let parent = create(&t, root.as_ref(), "parent").await;
        subagent_cycle(&t, harness.as_ref(), root.as_ref(), parent, 0).await;
        let baseline = sizes(harness.as_ref());
        for n in 1..=200 {
            subagent_cycle(&t, harness.as_ref(), root.as_ref(), parent, n).await;
        }
        assert_eq!(sizes(harness.as_ref()), baseline);
        t.gates.open("parent");
        harness.wait_for_task(parent, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn holds_a_live_owner_for_work_later_created_in_a_forgotten_conversation_loading_its_chain_again()
     {
        let t = tasks();
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        // Live P -> ended B -> ended A -> conversation C, empty: forgotten.
        let tree = tree(
            &t,
            root.as_ref(),
            t.hold.clone(),
            json!({ "name": "p" }),
            true,
            false,
        )
        .await;
        t.gates.open("a");
        t.gates.open("b");
        harness.wait_for_task(tree.b, &context()).await.unwrap();
        let before = sizes(harness.as_ref());
        let c = conversation(harness.as_ref(), tree.c).await;
        let d = create(&t, c.as_ref(), "d").await;
        t.gates.open("p");
        // P holds for D: the scheduler loaded the chain from C up to P again.
        status_is(&harness, tree.p, "completing").await;
        t.gates.open("d");
        assert_eq!(outcome_status(harness.as_ref(), d).await, "completed");
        assert_eq!(outcome_status(harness.as_ref(), tree.p).await, "completed");
        assert!(sizes(harness.as_ref()).settled <= before.settled);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn holds_an_owner_for_work_its_own_terminal_commit_creates_below_a_forgotten_chain() {
        let t = Arc::new(tasks());
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        // The two commits run on the Harness's core, as upstream's run on its event loop: the edit is on the Session
        // line before the scheduler starts P's phase, which reads P's input.
        let (on_core, tasks_on_core) = (harness.clone(), t.clone());
        let tree = harness
            .run_on_core(move || async move {
                // Live P (a spawner) -> ended B -> ended A -> conversation C, empty: forgotten. P's terminal commit
                // creates D in C.
                let made = tree(
                    &tasks_on_core,
                    root.as_ref(),
                    tasks_on_core.spawner.clone(),
                    json!({ "name": "p", "into": 0 }),
                    true,
                    false,
                )
                .await;
                // Point the spawner at C, now that its ID is known.
                let into = made.c;
                set_task(on_core.as_ref(), made.p, move |record| {
                    record.input = json!({ "name": "p", "into": into });
                })
                .await;
                made
            })
            .await;
        t.gates.open("a");
        t.gates.open("b");
        harness.wait_for_task(tree.b, &context()).await.unwrap();
        t.gates.open("p");
        let polled = harness.clone();
        wait_until(move || {
            let harness = polled.clone();
            async move { status(harness.as_ref(), tree.p).await["status"] != "running" }
        })
        .await;
        assert_eq!(
            status(harness.as_ref(), tree.p).await["status"],
            "completing"
        );
        t.gates.open("inside.p");
        assert_eq!(outcome_status(harness.as_ref(), tree.p).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn withdraws_an_input_queued_in_a_forgotten_conversation_below_an_abort_marked_owner() {
        let t = tasks();
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        // Live P -> ended B -> conversation C with no task; C gets a queued input while P is cancelling. A live child
        // keeps P holding its abort until the input is withdrawn and the child ends.
        let tree = tree(
            &t,
            root.as_ref(),
            t.hold.clone(),
            json!({ "name": "p" }),
            false,
            true,
        )
        .await;
        t.gates.open("b");
        harness.wait_for_task(tree.b, &context()).await.unwrap();
        let c = conversation(harness.as_ref(), tree.c).await;
        // Busy, so the input queues instead of starting a run.
        busy(c.as_ref(), tree.keep.unwrap()).await;
        let queued = submit(c.as_ref(), input("later")).await.id();
        harness.abort_task(tree.p, &context()).await.unwrap();
        withdrawn(&harness, queued).await;
        harness.wait_for_task(tree.p, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_work_created_in_a_forgotten_conversation_below_an_abort_marked_owner_before_it_runs()
     {
        let t = Arc::new(tasks());
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        let tree = tree(
            &t,
            root.as_ref(),
            t.hold.clone(),
            json!({ "name": "p" }),
            false,
            true,
        )
        .await;
        t.gates.open("b");
        harness.wait_for_task(tree.b, &context()).await.unwrap();
        // From the cancel on, the body runs on the Harness's core, as upstream's runs on its event loop: `late` is
        // created while P's live child `keep` still holds P, before `keep`'s abort handler ends it.
        let (on_core, tasks_on_core, keep) = (harness.clone(), t.clone(), tree.keep.unwrap());
        let late = harness
            .run_on_core(move || async move {
                // P cancels; its live child keeps it holding.
                set_task(on_core.as_ref(), tree.p, |record| {
                    record.abort_requested = true
                })
                .await;
                // `eventually()`: a macrotask of the core between checks, upstream's `flush()`.
                for attempt in 0.. {
                    let marked = on_core
                        .get_task(keep, &context())
                        .await
                        .unwrap()
                        .expect("keep")
                        .abort_requested;
                    if marked {
                        break;
                    }
                    assert!(attempt < 200, "Condition was not reached");
                    macrotask().await;
                }
                let c = conversation(on_core.as_ref(), tree.c).await;
                create(&tasks_on_core, c.as_ref(), "late").await
            })
            .await;
        assert_eq!(outcome_status(harness.as_ref(), late).await, "aborted");
        assert_eq!(t.gates.runs("late"), 0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn loads_the_chain_of_new_work_below_a_forgotten_conversation_before_admitting_it_and_keeps_the_scope_busy()
     {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let Opened { harness, root } = open(&t, sqlite(&path).await).await;
        let hold = t.hold.clone();
        let (b, c) = commit(root.as_ref(), move |tx| {
            async move {
                let b = tx
                    .create_task(&hold, json!({ "name": "b" }), conversation_owned())
                    .await?;
                let c = tx
                    .create_conversation(ConversationOwnership::Task { task_id: b })
                    .await?;
                Ok((b, c.id))
            }
            .boxed()
        })
        .await;
        t.gates.open("b");
        harness.wait_for_task(b, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
        // Reopen, so that B is in no cache: the chain load reads it from Storage. Hold that read.
        let mut reopened = Hooked::new(sqlite(&path).await);
        let held = deferred::<()>();
        let reached = deferred::<()>();
        let holding = Arc::new(AtomicBool::new(false));
        let (hook_held, hook_reached, hook_holding) =
            (held.clone(), reached.clone(), holding.clone());
        reopened.task = Some(Arc::new(move |id| {
            (hook_holding.load(Ordering::SeqCst) && id == b).then(|| {
                hook_reached.resolve(());
                let promise = hook_held.promise.clone();
                async move {
                    let _ = promise.await;
                }
                .boxed()
            })
        }));
        let second = open(&t, Arc::new(reopened)).await.harness;
        let c = conversation(second.as_ref(), c).await;
        holding.store(true, Ordering::SeqCst);
        let hold = t.hold.clone();
        let committing = c.commit(
            Box::new(move |tx| {
                async move {
                    let id = tx
                        .create_task(&hold, json!({ "name": "d" }), conversation_owned())
                        .await?;
                    Ok(Box::new(id) as pi_durable::harness::types::CommitValue)
                }
                .boxed()
            }),
            &context(),
            None,
        );
        // Its admission loads the chain, for the memberships it writes: the commit waits for the read.
        reached.promise.clone().await.unwrap();
        let mut committing = pin!(maybe_done(committing));
        assert!(!settled(committing.as_mut()).await);
        held.resolve(());
        committing.as_mut().await;
        committing.as_mut().take_output().unwrap().unwrap();
        assert!(!settles(second.wait_for_idle(&context())).await);
        t.gates.open("d");
        second.wait_for_idle(&context()).await.unwrap();
        second.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_chain_when_one_commit_ends_its_last_task_and_creates_new_work_below_it() {
        let t = tasks();
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        // Live P -> ended B -> conversation C with background task `old`, which keeps the chain known without holding
        // B.
        let hold = t.hold.clone();
        let (p, b, c, old) = commit(root.as_ref(), move |tx| {
            async move {
                let p = tx
                    .create_task(&hold, json!({ "name": "p" }), conversation_owned())
                    .await?;
                let b = tx
                    .create_task(&hold, json!({ "name": "b" }), task_owned(p))
                    .await?;
                let c = tx
                    .create_conversation(ConversationOwnership::Task { task_id: b })
                    .await?;
                let mut options = in_conversation(c.id);
                options.background = Some(true);
                let old = tx
                    .create_task(&hold, json!({ "name": "old" }), options)
                    .await?;
                Ok((p, b, c.id, old))
            }
            .boxed()
        })
        .await;
        t.gates.open("b");
        harness.wait_for_task(b, &context()).await.unwrap();
        // One commit: the old task ends, which leaves nothing live below B, and a replacement starts in C.
        let hold = t.hold.clone();
        let replacement = harness_impl(harness.as_ref())
            .expect("a Harness")
            .session()
            .commit_with(
                change(move |tx| {
                    async move {
                        let mut old = tx.task(old).await?.expect("the old task");
                        let id = Tx::create_task(
                            tx,
                            &hold,
                            json!({ "name": "new" }),
                            in_conversation(c),
                        )
                        .await?;
                        old.state = serde_json::from_value(json!({
                            "status": "terminal",
                            "outcome": { "status": "completed", "result": null },
                        }))
                        .expect("a task state");
                        tx.set_task(old)?;
                        Ok(id)
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        // The chain stayed known through the publication, so P holds for the replacement.
        t.gates.open("p");
        status_is(&harness, p, "completing").await;
        t.gates.open("new");
        harness
            .wait_for_task(replacement, &context())
            .await
            .unwrap();
        assert_eq!(outcome_status(harness.as_ref(), p).await, "completed");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_what_a_rejected_commit_s_chain_load_read_without_a_later_publication() {
        let t = tasks();
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        // Live P owns ended B, which owns conversation C: forgotten. P's terminal commit stages work in C, which loads
        // C's chain, and a child of P, which the Transaction rejects, as P is ending.
        let tree = tree(
            &t,
            root.as_ref(),
            t.rejected.clone(),
            json!({ "into": 0 }),
            false,
            false,
        )
        .await;
        let into = tree.c;
        set_task(harness.as_ref(), tree.p, move |record| {
            record.input = json!({ "into": into });
        })
        .await;
        t.gates.open("b");
        harness.wait_for_task(tree.b, &context()).await.unwrap();
        let baseline = sizes(harness.as_ref());
        t.gates.open("rejected");
        let gates = t.gates.clone();
        wait_until(move || {
            let caught = !gates.rejections.lock().is_empty();
            async move { caught }
        })
        .await;
        // The rejected commit published nothing; the sweep job still cleans up what its chain load read.
        drop_queue_empty(&harness).await;
        assert_eq!(sizes(harness.as_ref()), baseline);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_what_a_read_loaded_after_reopen_without_a_later_publication() {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let opened = open(&t, sqlite(&path).await).await;
        // A live task D in conversation C, owned by ended B: after reopen D's chain is not loaded.
        let hold = t.hold.clone();
        let (b, d) = commit(opened.root.as_ref(), move |tx| {
            async move {
                let b = tx
                    .create_task(&hold, json!({ "name": "b" }), conversation_owned())
                    .await?;
                let c = tx
                    .create_conversation(ConversationOwnership::Task { task_id: b })
                    .await?;
                let d = tx
                    .create_task(&hold, json!({ "name": "d" }), in_conversation(c.id))
                    .await?;
                Ok((b, d))
            }
            .boxed()
        })
        .await;
        t.gates.open("b");
        status_is(&opened.harness, b, "completing").await;
        opened.harness.close(&context()).await.unwrap();
        t.gates.clear();
        let opened = open(&t, sqlite(&path).await).await;
        opened.harness.inspect(&context()).await.unwrap();
        // D is still live, so its chain stays; once D ends, everything below the root goes, published or not.
        assert_eq!(sizes(opened.harness.as_ref()).unloaded, 0);
        t.gates.open("d");
        opened.harness.wait_for_task(d, &context()).await.unwrap();
        opened.harness.wait_for_task(b, &context()).await.unwrap();
        drop_queue_empty(&opened.harness).await;
        let ended = sizes(opened.harness.as_ref());
        assert_eq!(
            (ended.settled, ended.below, ended.unloaded),
            (0, 0, 0),
            "{ended:?}"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn withdraws_an_input_queued_two_ended_levels_below_an_owner_whose_intent_appears_later()
    {
        let t = tasks();
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        // Live P -> ended B -> ended A -> conversation C with no task, and a live child keeping P holding.
        let tree = tree(
            &t,
            root.as_ref(),
            t.hold.clone(),
            json!({ "name": "p" }),
            true,
            true,
        )
        .await;
        t.gates.open("a");
        t.gates.open("b");
        harness.wait_for_task(tree.b, &context()).await.unwrap();
        let c = conversation(harness.as_ref(), tree.c).await;
        busy(c.as_ref(), tree.keep.unwrap()).await;
        // Queued while nothing cancels: no withdrawal scan.
        let queued = submit(c.as_ref(), input("later")).await.id();
        drop_queue_empty(&harness).await;
        // P fails while its child runs: it holds the failed outcome, which is cancellation intent.
        set_task(harness.as_ref(), tree.p, |record| {
            record.state = serde_json::from_value(json!({
                "status": "completing",
                "outcome": { "status": "failed", "error": { "message": "x" } },
            }))
            .expect("a task state");
        })
        .await;
        withdrawn(&harness, queued).await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn forgets_a_20_000_deep_chain_of_ended_tasks_without_recursion() {
        let t = tasks();
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        const DEPTH: usize = 20_000;
        let baseline = sizes(harness.as_ref());
        let hold = t.hold.clone();
        let (links, leaf) = commit(root.as_ref(), move |tx| {
            async move {
                let mut links = Vec::with_capacity(DEPTH);
                let mut owner = tx
                    .create_task(&hold, json!({ "name": "link0" }), conversation_owned())
                    .await?;
                links.push(owner);
                for n in 1..DEPTH {
                    owner = tx
                        .create_task(
                            &hold,
                            json!({ "name": format!("link{n}") }),
                            task_owned(owner),
                        )
                        .await?;
                    links.push(owner);
                }
                let leaf = tx
                    .create_task(&hold, json!({ "name": "leaf" }), task_owned(owner))
                    .await?;
                Ok((links, leaf))
            }
            .boxed()
        })
        .await;
        for n in 0..DEPTH {
            t.gates.open(&format!("link{n}"));
        }
        t.gates.open("leaf");
        harness.wait_for_task(leaf, &context()).await.unwrap();
        harness.wait_for_task(links[0], &context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(sizes(harness.as_ref()), baseline);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_no_more_after_all_work_ended_than_a_fresh_reopen() {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let opened = open(&t, sqlite(&path).await).await;
        let parent = create(&t, opened.root.as_ref(), "parent").await;
        for n in 0..20 {
            subagent_cycle(&t, opened.harness.as_ref(), opened.root.as_ref(), parent, n).await;
        }
        t.gates.open("parent");
        opened
            .harness
            .wait_for_task(parent, &context())
            .await
            .unwrap();
        opened.harness.wait_for_idle(&context()).await.unwrap();
        let ended = sizes(opened.harness.as_ref());
        opened.harness.close(&context()).await.unwrap();
        let opened = open(&t, sqlite(&path).await).await;
        opened.harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(ended, sizes(opened.harness.as_ref()));
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn does_not_scan_queued_submissions_for_an_input_when_nothing_cancels() {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let mut storage = Hooked::new(sqlite(&path).await);
        let scans = Arc::new(AtomicUsize::new(0));
        let counted = scans.clone();
        storage.scan_submissions = Some(Arc::new(move |query| {
            if query.status.as_ref().map(json_of) == Some(json!("queued")) {
                counted.fetch_add(1, Ordering::SeqCst);
            }
        }));
        let Opened { harness, root } = open(&t, Arc::new(storage)).await;
        let busy_task = create(&t, root.as_ref(), "busy").await;
        busy(root.as_ref(), busy_task).await;
        let before = scans.load(Ordering::SeqCst);
        submit(root.as_ref(), input("queued")).await;
        // Let any reconcile it would cause run.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(scans.load(Ordering::SeqCst), before);
        t.gates.open("busy");
        harness.close(&context()).await.unwrap();
    }

    // A wait on an ended task closes no cycle (#10411), also when the ended task owns the waiter's conversation and
    // the scheduler forgot it: the wait resumes at once.
    #[tokio::test]
    async fn lets_a_task_wait_on_a_forgotten_ended_owner() {
        let t = tasks();
        let (_directory, path) = sqlite_path();
        let opened = open_tasks(
            sqlite(&path).await,
            vec![
                AnyTask::from(t.hold.clone()),
                AnyTask::from(t.waiter.clone()),
            ],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let harness = opened.harness;
        let root = harness.root(&context(), None).await.unwrap();
        harness.resume().unwrap();
        let hold = t.hold.clone();
        let (b, c) = commit(root.as_ref(), move |tx| {
            async move {
                let b = tx
                    .create_task(&hold, json!({ "name": "b" }), conversation_owned())
                    .await?;
                let c = tx
                    .create_conversation(ConversationOwnership::Task { task_id: b })
                    .await?;
                Ok((b, c.id))
            }
            .boxed()
        })
        .await;
        t.gates.open("b");
        harness.wait_for_task(b, &context()).await.unwrap();
        let c = conversation(harness.as_ref(), c).await;
        let waiter_task = t.waiter.clone();
        let waiter = commit(c.as_ref(), move |tx| {
            async move {
                tx.create_task(&waiter_task, json!({ "on": [b] }), conversation_owned())
                    .await
            }
            .boxed()
        })
        .await;
        assert_eq!(outcome_status(harness.as_ref(), waiter).await, "completed");
        harness.close(&context()).await.unwrap();
    }
}

/// Rust-only cases: no upstream counterpart.
mod rust_port {
    use super::*;

    /// The work of the scheduler's index upkeep for a chain of `depth` tasks, created in one commit and run to the
    /// end: candidates its reservation passes visit and slots its indexes empty, move or skip.
    async fn chain_work(depth: usize) -> usize {
        let t = tasks();
        let (_directory, Opened { harness, root }) = open_new(&t).await;
        let before = harness_impl(harness.as_ref())
            .expect("a Harness")
            .index_work();
        let hold = t.hold.clone();
        let (links, leaf) = commit(root.as_ref(), move |tx| {
            async move {
                let mut links = Vec::with_capacity(depth);
                let mut owner = tx
                    .create_task(&hold, json!({ "name": "link0" }), conversation_owned())
                    .await?;
                links.push(owner);
                for n in 1..depth {
                    owner = tx
                        .create_task(
                            &hold,
                            json!({ "name": format!("link{n}") }),
                            task_owned(owner),
                        )
                        .await?;
                    links.push(owner);
                }
                let leaf = tx
                    .create_task(&hold, json!({ "name": "leaf" }), task_owned(owner))
                    .await?;
                Ok((links, leaf))
            }
            .boxed()
        })
        .await;
        for n in 0..depth {
            t.gates.open(&format!("link{n}"));
        }
        t.gates.open("leaf");
        harness.wait_for_task(leaf, &context()).await.unwrap();
        harness.wait_for_task(links[0], &context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        let work = harness_impl(harness.as_ref())
            .expect("a Harness")
            .index_work()
            - before;
        harness.close(&context()).await.unwrap();
        work
    }

    // A reservation pass removes each task it reserves from the candidates. With an order-keeping removal that moves
    // every later candidate (`IndexSet::shift_remove`), reserving a 20,000-task chain took 2 * 10^8 moves.
    #[tokio::test]
    async fn reserves_and_ends_a_20_000_task_chain_with_index_work_linear_in_its_length() {
        const DEPTH: usize = 20_000;
        let small = chain_work(DEPTH / 10).await;
        let large = chain_work(DEPTH).await;
        // Linear: ten times the tasks take about ten times the work, and a bounded amount per task.
        assert!(
            large <= small * 15,
            "{large} steps for {DEPTH} tasks, {small} for {}",
            DEPTH / 10
        );
        assert!(large <= DEPTH * 30, "{large} steps for {DEPTH} tasks");
    }
}
