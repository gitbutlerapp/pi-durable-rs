//! Port of packages/durable/test/harness-task-graph.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//! - Graph values, nodes and states are compared as their JSON ([`js_of`]), as `toEqual` compares them.
//!   `toMatchObject` and `expect.objectContaining` are `assert_match_object` and member checks.
//! - A watch's `value` is a `TaskGraph` struct handed out by value, so a revision has no identity to compare. The
//!   `toBe` and `not.toBe` checks on graph values tell whether an observer shared the live mount or built a new one;
//!   here they count the builds instead. The Storage is wrapped in [`CountingStorage`], and every build of the graph
//!   scans the `completing` tasks once ([`CountingStorage::builds`]): `toBe` is no build at the acquisition,
//!   `not.toBe` is one.
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle ([`harness_commit`]); the blocking
//!   commit is spawned on the test's runtime, so it runs on as a promise does.
//! - The temporary directory is a `tempfile` directory, removed when the test ends.
//! - `runtime.memo(name, candidate, ctx)` is `memo_or`.
//! - The frame check of the reopen case replays each frame in the listener and compares the replica with the
//!   delivered value after the watch stopped: a panic inside the listener would end only the watch's delivery task.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::{Context, with_abort_signal};
use chord::delta::{Json, Op, apply_immutable};
use chord::json::JsonValue;
use chord::watch::{WatchCall, WatchEnd};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::task_graph::{TaskGraph, TaskGraphWatch};
use pi_durable::harness::types::{
    AbortTaskResult, AnyTask, CommitValue, Conversation, Harness, TaskInspectionState,
    downcast_commit,
};
use pi_durable::harness::view::ConversationView;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitResult, ConversationId, ConversationOwnership, ConversationQuery, ConversationRecord,
    Cursor, DocumentAddress, DocumentPoint, DocumentQuery, DocumentRecord, EntryDraft, EntryId,
    EntryQuery, EntryRecord, HeadMarker, JoinPolicy, NextTaskState, Observer, Page, PhaseHandler,
    Seq, Session, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId,
    SubmissionQuery, SubmissionRecord, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership,
    TaskQuery, TaskRecord, TaskRuntime, TaskStatus, Tx,
};
use pi_js::{AbortController, AbortReason};
use serde_json::json;

use crate::session_support::{
    ControlledStorage, ValueCall, assert_match_object, context, flush, message, on_value,
    plain_error,
};
use crate::task_support::{
    OpenTasksOptions, OpenedTasks, Promise, aborted, aborted_with, completed, deferred, eventually,
    open_tasks,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// `value` with its numbers as JavaScript writes them.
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

fn no_abort() -> Handler {
    handler(|_task, _runtime, _ctx| async { Ok(()) })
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

/// `runtime.commit(async (tx) => ..., ctx)`; `None` is a change that returns `undefined`.
async fn commit_with(
    runtime: &Runtime,
    commit_context: &Context,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<Option<NextTaskState>, AbortReason>>
    + Send
    + 'static,
) -> Result<(), AbortReason> {
    runtime
        .commit(Box::new(move |tx, _current| f(tx)), commit_context, None)
        .await
}

/// A version 1 task over JSON whose initial checkpoint is `{ phase: initial }`.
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

/// `harness.commit(change, context)`; the commit takes its place on the line at the call.
fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
}

/// `root.commit((tx) => tx.createTask(task, input, { ownership: { kind: "conversation" } }), context)`.
async fn create_in(root: &dyn Conversation, task: &JsonTask, input: JsonValue) -> TaskId {
    let task = task.clone();
    commit(root, move |tx| {
        async move {
            tx.create_task(&task, input, TaskOptions::new(TaskOwnership::Conversation))
                .await
        }
        .boxed()
    })
    .await
    .unwrap()
}

async fn open(storage: Arc<dyn Storage>, list: &[&JsonTask]) -> OpenedTasks {
    let tasks = list
        .iter()
        .map(|task| AnyTask::new((*task).clone()))
        .collect();
    open_tasks(storage, tasks, OpenTasksOptions::default())
        .await
        .unwrap()
}

/// The gates the children of [`family`] wait for.
struct Gates {
    child: Promise<()>,
    late: Promise<()>,
}

/// A parent that creates a child task and a conversation it owns, waits for the child, creates a second child, and
/// completes while that child is still live, so its outcome is held as `completing`. Returns the parent and the child.
fn family(gates: Gates) -> (JsonTask, JsonTask) {
    let child_task = define(
        "test.graph-child",
        "work",
        vec![(
            "work",
            handler(move |task, runtime, ctx| {
                let gate = if task.input["late"] == json!(true) {
                    gates.late.clone()
                } else {
                    gates.child.clone()
                };
                async move {
                    gate.await?;
                    commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                }
            }),
        )],
        no_abort(),
    );
    let spawned = child_task.clone();
    let joined = child_task.clone();
    let parent_task = define(
        "test.graph-parent",
        "spawn",
        vec![
            (
                "spawn",
                handler(move |task, runtime, ctx| {
                    let child = spawned.clone();
                    async move {
                        let task_id = task.id;
                        let ownership = ConversationOwnership::Task { task_id };
                        // Two conversations in a commit that leaves the parent's record unchanged.
                        commit_with(&runtime, &ctx, move |tx| {
                            async move {
                                tx.create_conversation(ownership).await?;
                                tx.create_conversation(ownership).await?;
                                Ok(None)
                            }
                            .boxed()
                        })
                        .await?;
                        commit_with(&runtime, &ctx, move |tx| {
                            async move {
                                let child = tx
                                    .create_task(
                                        &child,
                                        json!({ "late": false }),
                                        TaskOptions::new(TaskOwnership::Task { task_id }),
                                    )
                                    .await?;
                                Ok(Some(NextTaskState::Waiting {
                                    checkpoint: json!({ "phase": "join", "child": child }),
                                    on: vec![child],
                                    policy: JoinPolicy::AllSettled,
                                }))
                            }
                            .boxed()
                        })
                        .await
                    }
                }),
            ),
            (
                "join",
                handler(move |task, runtime, ctx| {
                    let child = joined.clone();
                    async move {
                        let task_id = task.id;
                        commit_with(&runtime, &ctx, move |tx| {
                            async move {
                                tx.create_task(
                                    &child,
                                    json!({ "late": true }),
                                    TaskOptions::new(TaskOwnership::Task { task_id }),
                                )
                                .await?;
                                Ok(Some(NextTaskState::Running {
                                    checkpoint: json!({ "phase": "finish" }),
                                }))
                            }
                            .boxed()
                        })
                        .await
                    }
                }),
            ),
            (
                "finish",
                handler(|_task, runtime, ctx| async move {
                    commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                }),
            ),
        ],
        no_abort(),
    );
    (parent_task, child_task)
}

fn gates_never() -> Gates {
    // Nothing resolves it: dropped unsettled, a deferred's promise stays pending.
    let never = deferred::<()>().promise;
    Gates {
        child: never.clone(),
        late: never,
    }
}

/// Node states by task kind, for compact assertions.
fn statuses(graph: &TaskGraph) -> JsonValue {
    graph
        .tasks
        .values()
        .map(|node| {
            (
                format!("{}#{}", node.kind, node.id),
                js_of(&node.state)["status"].clone(),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

/// The status of task `id` in `graph`, if it is listed.
fn status_of(graph: &TaskGraph, id: TaskId) -> Option<String> {
    graph
        .tasks
        .get(&id.to_string())
        .map(|node| js_of(&node.state)["status"].as_str().unwrap().to_owned())
}

/// Storage that counts the builds of the task graph: each build scans the `completing` tasks once.
struct CountingStorage {
    inner: Arc<dyn Storage>,
    builds: AtomicUsize,
}

impl CountingStorage {
    fn new(inner: Arc<dyn Storage>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            builds: AtomicUsize::new(0),
        })
    }

    fn builds(&self) -> usize {
        self.builds.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Storage for CountingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.inner.commit(batches, receive, commit_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.inner.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.inner
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry_in(conversation_id, id, call_context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.inner
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, call_context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.inner.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        if cursor.is_none() && query.status == Some(TaskStatus::Completing) {
            self.builds.fetch_add(1, Ordering::SeqCst);
        }
        self.inner
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.inner
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.inner.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.inner.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.inner
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.inner.close(close_context).await
    }
}

mod task_graph_view {
    use super::*;
    use pretty_assertions::assert_eq;

    /// A graph watch whose listener records every delivered value in `seen`.
    async fn observe(harness: &dyn Harness, seen: &Arc<Mutex<Vec<TaskGraph>>>) -> TaskGraphWatch {
        let opened = harness.watch_task_graph(&context()).await.unwrap();
        let seen = seen.clone();
        opened
            .start(Arc::new(on_value(
                move |ValueCall { value, .. }: ValueCall<TaskGraph>, _context| {
                    seen.lock().push(value);
                    async { Ok(()) }
                },
            )))
            .unwrap();
        opened
    }

    /// The advanced value equals a fresh build from Storage once the last observer left.
    async fn rebuild(
        graph: &mut TaskGraphWatch,
        harness: &dyn Harness,
        seen: &Arc<Mutex<Vec<TaskGraph>>>,
        storage: &CountingStorage,
    ) {
        let advanced = graph.value();
        graph.stop().await;
        let builds = storage.builds();
        *graph = observe(harness, seen).await;
        assert_eq!(storage.builds(), builds + 1, "a fresh build");
        assert_eq!(js_of(&graph.value()), js_of(&advanced));
    }

    fn child_id(graph: &TaskGraph) -> Option<TaskId> {
        graph
            .tasks
            .values()
            .find(|node| node.kind == "test.graph-child")
            .map(|node| node.id)
    }

    #[tokio::test]
    async fn follows_every_live_task_through_its_statuses_owner_edges_and_owned_conversations() {
        let child = deferred::<()>();
        let late = deferred::<()>();
        let (parent_task, child_task) = family(Gates {
            child: child.promise.clone(),
            late: late.promise.clone(),
        });
        let storage = CountingStorage::new(Arc::new(MemoryStorage::new()));
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&parent_task, &child_task]).await;
        let root = harness.root(&context(), None).await.unwrap();
        let seen: Arc<Mutex<Vec<TaskGraph>>> = Arc::default();
        let mut graph = observe(harness.as_ref(), &seen).await;
        assert_eq!(js_of(&graph.value()), json!({ "tasks": {} }));

        let parent = create_in(root.as_ref(), &parent_task, JsonValue::Null).await;
        flush().await;
        assert_eq!(
            js_of(&graph.value().tasks[&parent.to_string()]),
            json!({
                "id": parent,
                "kind": "test.graph-parent",
                "conversationId": root.id(),
                "background": false,
                "abortRequested": false,
                "state": { "status": "pending", "phase": "spawn" },
                "conversations": [],
            })
        );

        harness.resume().unwrap();
        eventually(|| {
            let value = graph.value();
            value.tasks.len() == 2
                && child_id(&value)
                    .and_then(|id| status_of(&value, id))
                    .as_deref()
                    == Some("running")
        })
        .await;
        let first = child_id(&graph.value()).unwrap();
        let parent_node = graph.value().tasks[&parent.to_string()].clone();
        assert_eq!(
            js_of(&parent_node.state),
            json!({ "status": "waiting", "phase": "join", "on": [first], "policy": "allSettled" })
        );
        assert_eq!(parent_node.conversations.len(), 2);
        let mut sorted = parent_node.conversations.clone();
        sorted.sort();
        assert_eq!(sorted, parent_node.conversations);
        let owned = parent_node.conversations[0];
        assert_match_object(
            &js_of(&graph.value().tasks[&first.to_string()]),
            &json!({ "owner": parent, "conversationId": root.id() }),
        );
        assert!(
            harness
                .conversation(owned, &context())
                .await
                .unwrap()
                .is_some()
        );
        rebuild(&mut graph, harness.as_ref(), &seen, &storage).await;

        child.resolve(());
        // The parent completes while the late child lives: its outcome is held.
        eventually(|| status_of(&graph.value(), parent).as_deref() == Some("completing")).await;
        assert_eq!(
            js_of(&graph.value().tasks[&parent.to_string()].state),
            json!({ "status": "completing", "outcome": "completed" })
        );
        assert!(!graph.value().tasks.contains_key(&first.to_string()));
        // Owned conversations stay listed while the owner lives.
        assert_eq!(
            graph.value().tasks[&parent.to_string()].conversations,
            parent_node.conversations
        );
        rebuild(&mut graph, harness.as_ref(), &seen, &storage).await;

        late.resolve(());
        harness.wait_for_task(parent, &context()).await.unwrap();
        flush().await;
        assert_eq!(js_of(&graph.value()), json!({ "tasks": {} }));
        let seen = seen.lock().clone();
        // Every revision is one commit that changed a node; none repeats its predecessor.
        for index in 1..seen.len() {
            assert_ne!(js_of(&seen[index]), js_of(&seen[index - 1]));
        }
        // The commit that created the two conversations published one revision setting them.
        assert!(seen.iter().any(|value| {
            value
                .tasks
                .get(&parent.to_string())
                .is_some_and(|node| node.conversations.len() == 2)
        }));
        graph.stop().await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn builds_from_committed_tasks_shows_surviving_tasks_as_pending_after_reopen_and_marks_aborts()
     {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-graph-")
            .tempdir()
            .unwrap();
        let path: PathBuf = directory.path().join("session.sqlite");
        let gate = deferred::<()>();
        let work = {
            let gate = gate.promise.clone();
            define(
                "test.graph-work",
                "work",
                vec![(
                    "work",
                    handler(move |_task, runtime, ctx| {
                        let gate = gate.clone();
                        async move {
                            tokio::select! {
                                settled = gate => settled?,
                                settled = aborted::<()>(runtime.signal()) => settled?,
                            }
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }
                    }),
                )],
                handler(|_task, runtime, ctx| async move {
                    commit_next(&runtime, &ctx, aborted_with("test")).await
                }),
            )
        };
        let sqlite = || async {
            Arc::new(
                open_node_sqlite_storage(&path, Default::default())
                    .await
                    .expect("the storage opens"),
            ) as Arc<dyn Storage>
        };
        let first = open(sqlite().await, &[&work]).await;
        let first_root = first.harness.root(&context(), None).await.unwrap();
        let created = work.clone();
        let (foreground, background, owned) = commit(first_root.as_ref(), move |tx| {
            async move {
                let foreground = tx
                    .create_task(
                        &created,
                        JsonValue::Null,
                        TaskOptions::new(TaskOwnership::Conversation),
                    )
                    .await?;
                let background = tx
                    .create_task(
                        &created,
                        JsonValue::Null,
                        TaskOptions {
                            background: Some(true),
                            ..TaskOptions::new(TaskOwnership::Conversation)
                        },
                    )
                    .await?;
                let owned = tx
                    .create_conversation(ConversationOwnership::Task {
                        task_id: foreground,
                    })
                    .await?;
                Ok((foreground, background, owned.id))
            }
            .boxed()
        })
        .await
        .unwrap();
        first.harness.resume().unwrap();
        let inspected = first.harness.clone();
        eventually(move || {
            let harness = inspected.clone();
            async move {
                harness
                    .inspect(&context())
                    .await
                    .unwrap()
                    .tasks
                    .iter()
                    .all(|task| matches!(task.state, TaskInspectionState::Running))
            }
            .boxed()
        })
        .await;
        let running = first.harness.watch_task_graph(&context()).await.unwrap();
        assert_eq!(
            statuses(&running.value()),
            json!({
                format!("test.graph-work#{foreground}"): "running",
                format!("test.graph-work#{background}"): "running",
            })
        );
        first.harness.close(&context()).await.unwrap();

        // Acquired after reopen: built from the committed records and owner edges; open reconciled running to pending.
        let OpenedTasks { harness, .. } = open(sqlite().await, &[&work]).await;
        let watch = harness.watch_task_graph(&context()).await.unwrap();
        assert_eq!(
            statuses(&watch.value()),
            json!({
                format!("test.graph-work#{foreground}"): "pending",
                format!("test.graph-work#{background}"): "pending",
            })
        );
        assert_eq!(
            watch.value().tasks[&foreground.to_string()].conversations,
            vec![owned]
        );
        assert!(watch.value().tasks[&background.to_string()].background);

        // Exact frames: replaying their operations from the acquisition revision gives each delivered value.
        let replica = Arc::new(Mutex::new(Json::from(watch.value())));
        let frames: Arc<Mutex<Vec<Vec<Op>>>> = Arc::default();
        let replayed: Arc<Mutex<Vec<(JsonValue, JsonValue)>>> = Arc::default();
        {
            let (replica, frames, replayed) = (replica.clone(), frames.clone(), replayed.clone());
            watch
                .start(Arc::new(on_value(
                    move |ValueCall { value, ops, .. }: ValueCall<TaskGraph>, _context| {
                        let mut replica = replica.lock();
                        *replica = apply_immutable(&replica, &ops).unwrap();
                        replayed
                            .lock()
                            .push((replica.to_value(), Json::from(value).to_value()));
                        frames.lock().push(ops.to_vec());
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        harness.resume().unwrap();
        eventually(|| status_of(&watch.value(), background).as_deref() == Some("running")).await;
        assert_eq!(
            harness.abort_task(background, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        harness.wait_for_task(background, &context()).await.unwrap();
        flush().await;
        for (replica, value) in replayed.lock().iter() {
            assert_eq!(replica, value);
        }
        let frames: Vec<JsonValue> = frames
            .lock()
            .iter()
            .map(|ops| serde_json::to_value(ops).unwrap())
            .collect();
        let key = background.to_string();
        assert!(
            frames.iter().any(|frame| {
                frame.as_array().is_some_and(|ops| {
                    ops.len() == 1
                        && ops[0][0] == "s"
                        && ops[0][1] == json!(["tasks", key])
                        && ops[0][2]["abortRequested"] == json!(true)
                })
            }),
            "a frame setting the abort-marked node: {frames:?}"
        );
        assert_eq!(frames.last(), Some(&json!([["d", ["tasks", key]]])));
        let keys: Vec<String> = replica.lock().to_value()["tasks"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        assert_eq!(keys, vec![foreground.to_string()]);
        watch.stop().await;
        gate.resolve(());
        harness.wait_for_task(foreground, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lists_owned_conversations_in_id_order_whatever_order_one_commit_creates_them_in() {
        let gate = deferred::<()>();
        let created: Arc<Mutex<Vec<ConversationId>>> = Arc::default();
        let spawner = {
            let (gate, created) = (gate.promise.clone(), created.clone());
            define(
                "test.graph-spawner",
                "spawn",
                vec![(
                    "spawn",
                    handler(move |task, runtime, ctx| {
                        let (gate, created) = (gate.clone(), created.clone());
                        async move {
                            let task_id = task.id;
                            let parent = runtime.conversation_id();
                            let at: EntryId = serde_json::from_value(task.input["at"].clone())
                                .expect("an entry ID");
                            commit_with(&runtime, &ctx, move |tx| {
                                async move {
                                    let ownership = ConversationOwnership::Task { task_id };
                                    let (forked, fresh) = futures::try_join!(
                                        tx.fork_conversation(parent, at, ownership),
                                        tx.create_conversation(ownership),
                                    )?;
                                    created.lock().extend([forked.id, fresh.id]);
                                    Ok(None)
                                }
                                .boxed()
                            })
                            .await?;
                            gate.await?;
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }
                    }),
                )],
                no_abort(),
            )
        };
        let OpenedTasks { harness, .. } = open(Arc::new(MemoryStorage::new()), &[&spawner]).await;
        let root = harness.root(&context(), None).await.unwrap();
        let graph = harness.watch_task_graph(&context()).await.unwrap();
        graph
            .start(Arc::new(|_call, _context| async { Ok(()) }.boxed()))
            .unwrap();
        let root_id = root.id();
        let task = spawner.clone();
        let id = commit(root.as_ref(), move |tx| {
            async move {
                let entry = tx.append_entry(root_id, EntryDraft::new("note")).await?;
                tx.create_task(
                    &task,
                    json!({ "at": entry.id }),
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        harness.resume().unwrap();
        eventually(|| {
            graph
                .value()
                .tasks
                .get(&id.to_string())
                .map_or(0, |node| node.conversations.len())
                == 2
        })
        .await;
        let advanced = graph.value();
        let mut sorted = created.lock().clone();
        sorted.sort();
        assert_eq!(advanced.tasks[&id.to_string()].conversations, sorted);
        graph.stop().await;
        let rebuilt = harness.watch_task_graph(&context()).await.unwrap();
        assert_eq!(js_of(&rebuilt.value()), js_of(&advanced));
        rebuilt.stop().await;
        gate.resolve(());
        harness.wait_for_task(id, &context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn registers_nothing_for_an_acquisition_cancelled_while_it_waits_for_the_line() {
        let controlled = Arc::new(ControlledStorage::new());
        let storage = CountingStorage::new(controlled.clone());
        let OpenedTasks { harness, .. } = open(storage.clone(), &[]).await;
        let root = harness.root(&context(), None).await.unwrap();
        create_in(
            root.as_ref(),
            &family(gates_never()).1,
            json!({ "late": false }),
        )
        .await;
        let held = controlled.hold_commits();
        let root_id = root.id();
        let blocking = tokio::spawn(harness_commit(harness.as_ref(), move |tx| {
            async move {
                tx.append_entry(root_id, EntryDraft::new("blocker")).await?;
                Ok(())
            }
            .boxed()
        }));
        held.entered().await;
        let controller = AbortController::new();
        let cancelled =
            harness.watch_task_graph(&with_abort_signal(controller.signal(), &context()));
        controller.abort(Some(plain_error("cancelled")));
        held.release();
        blocking.await.unwrap().unwrap();
        match cancelled.await {
            Ok(_) => panic!("expected the acquisition to reject"),
            Err(error) => assert!(message(&error).contains("cancelled"), "{error}"),
        }
        // No observer kept the mount: each new observer builds a new revision.
        let builds = storage.builds();
        let first = harness.watch_task_graph(&context()).await.unwrap();
        assert_eq!(storage.builds(), builds + 1);
        let value = first.value();
        first.stop().await;
        let second = harness.watch_task_graph(&context()).await.unwrap();
        assert_eq!(storage.builds(), builds + 2);
        assert_eq!(js_of(&second.value()), js_of(&value));
        second.stop().await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn publishes_no_revision_for_a_commit_that_changes_no_node_and_shares_one_mount_between_observers()
     {
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        let memo = {
            let (gate, reached) = (gate.promise.clone(), reached.clone());
            define(
                "test.graph-memo",
                "work",
                vec![(
                    "work",
                    handler(move |_task, runtime, ctx| {
                        let (gate, reached) = (gate.clone(), reached.clone());
                        async move {
                            runtime.memo_or("seen", json!(true), &ctx).await?;
                            reached.resolve(());
                            gate.await?;
                            commit_next(&runtime, &ctx, completed(JsonValue::Null)).await
                        }
                    }),
                )],
                no_abort(),
            )
        };
        let storage = CountingStorage::new(Arc::new(MemoryStorage::new()));
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&memo]).await;
        let root = harness.root(&context(), None).await.unwrap();
        let id = create_in(root.as_ref(), &memo, JsonValue::Null).await;
        let builds = storage.builds();
        let first = harness.watch_task_graph(&context()).await.unwrap();
        let second = harness.watch_task_graph(&context()).await.unwrap();
        // One build: the second observer shares the first one's mount and its revision.
        assert_eq!(storage.builds(), builds + 1);
        assert_eq!(js_of(&second.value()), js_of(&first.value()));
        let updates: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let updates = updates.clone();
            first
                .start(Arc::new(on_value(
                    move |ValueCall { value, .. }: ValueCall<TaskGraph>, _context| {
                        updates
                            .lock()
                            .push(status_of(&value, id).unwrap_or_else(|| "gone".to_owned()));
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        harness.resume().unwrap();
        reached.promise.clone().await.unwrap();
        flush().await;
        // Reservation changed the node; the memo commit did not.
        assert_eq!(*updates.lock(), vec!["running"]);
        gate.resolve(());
        harness.wait_for_task(id, &context()).await.unwrap();
        flush().await;
        assert_eq!(*updates.lock(), vec!["running", "gone"]);
        let last = first.value();
        first.stop().await;
        second.stop().await;
        // No observer is left, so the mount was dropped: a new observer builds a new revision.
        let builds = storage.builds();
        let rebuilt = harness.watch_task_graph(&context()).await.unwrap();
        assert_eq!(js_of(&rebuilt.value()), js_of(&last));
        assert_eq!(storage.builds(), builds + 1);
        rebuilt.stop().await;
        harness.close(&context()).await.unwrap();
    }

    /// An observer that records its name and whether Storage was adopting a commit at each advance.
    struct Record {
        name: &'static str,
        storage: Arc<ControlledStorage>,
        seen: Arc<Mutex<Vec<String>>>,
    }

    impl<T> Observer<T> for Record {
        fn advance(
            &self,
            _call: WatchCall<T>,
            _context: &Context,
        ) -> pi_durable::types::ObserverAdvance {
            let adopting = self.storage.adopting.load(Ordering::SeqCst);
            self.seen
                .lock()
                .push(format!("{} adopting={adopting}", self.name));
            Ok(None)
        }

        fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn advances_with_the_conversation_view_at_the_publication_of_the_one_commit_that_changes_both()
     {
        let storage = Arc::new(ControlledStorage::new());
        let (parent_task, child_task) = family(gates_never());
        let OpenedTasks { harness, .. } = open(storage.clone(), &[&parent_task, &child_task]).await;
        let root = harness.root(&context(), None).await.unwrap();
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let record = |name: &'static str| {
            Arc::new(Record {
                name,
                storage: storage.clone(),
                seen: seen.clone(),
            })
        };
        let view = harness
            .observe_conversation(
                root.id(),
                record("view") as Arc<dyn Observer<ConversationView>>,
                &context(),
                None,
            )
            .await
            .unwrap();
        let graph = harness
            .observe_task_graph(record("graph") as Arc<dyn Observer<TaskGraph>>, &context())
            .await
            .unwrap();
        let root_id = root.id();
        let task = parent_task.clone();
        commit(root.as_ref(), move |tx| {
            async move {
                tx.append_entry(root_id, EntryDraft::new("note")).await?;
                tx.create_task(
                    &task,
                    JsonValue::Null,
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        // Both at the one publication, after Storage stored it, in no promised order.
        let mut seen = seen.lock().clone();
        seen.sort();
        assert_eq!(seen, vec!["graph adopting=false", "view adopting=false"]);
        view.detach();
        graph.detach();
        harness.close(&context()).await.unwrap();
    }
}
