//! Port of packages/durable/test/harness-cancellation-barrier.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `{ ...Dormant.definition, name }` is
//!   [`dormant_definition`] with another name.
//! - `HoldMarks` wraps `MemoryStorage` and delegates every Storage method, where upstream subclasses it.
//! - The Harness's work runs as tokio tasks, which a flush of the test does not wait for: the five flushes
//!   that give the child's phase its chance to advance are followed by a short real sleep, and `eventually()` polls
//!   in real time (`crate::chat_support::wait_for`).
//! - Task records and states are compared as their JSON.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use chord::context::Context;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::harness::types::{
    AnyTask, CommitValue, Conversation, Harness, TaskInspectionState, downcast_commit,
};
use pi_durable::session::session::{SessionImpl, create_session};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    AbortReasonKind, CommitResult, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, Cursor, DocumentAddress, DocumentPoint, DocumentQuery, DocumentRecord,
    EntryId, EntryQuery, EntryRecord, HeadMarker, NextTaskState, Page, PhaseHandler, Seq, Session,
    Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery,
    SubmissionRecord, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery,
    TaskRecord, Tx,
};
use pi_js::AbortReason;
use serde_json::{Value as JsonValue, json};

use crate::chat_support::wait_for;
use crate::harness_inbox::json_of;
use crate::session_support::{assert_match_object, context, flush, tx_change};
use crate::task_support::{
    Deferred, OpenTasksOptions, aborted, aborted_without_reason, deferred, open_tasks,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

fn next(value: JsonValue) -> NextTaskState {
    serde_json::from_value(value).expect("a next task state")
}

/// An abort handler that ends the task `aborted`.
fn abort_aborted() -> PhaseHandler<JsonValue, JsonValue, JsonValue, ()> {
    Arc::new(|_task, runtime, ctx| {
        async move {
            runtime
                .commit(
                    Box::new(|_tx, _current| async { Ok(Some(aborted_without_reason())) }.boxed()),
                    &ctx,
                    None,
                )
                .await
        }
        .boxed()
    })
}

/// `Dormant.definition`.
fn dormant_definition() -> TaskDefinition<JsonValue, JsonValue, JsonValue, ()> {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert(
        "work".to_owned(),
        Arc::new(|_task, runtime, _ctx| {
            async move { aborted::<()>(runtime.signal()).await }.boxed()
        }),
    );
    TaskDefinition {
        name: "test.dormant".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "work" }))),
        phases,
        abort: abort_aborted(),
        migrate: None,
        hooks: None,
    }
}

/// Runs until aborted; its abort handler ends it `aborted`.
fn dormant() -> JsonTask {
    define_task(dormant_definition()).expect("a valid task")
}

/// Holds every commit call that abort-marks `target`, while set, until released.
struct HoldMarks {
    inner: MemoryStorage,
    target: Mutex<Option<TaskId>>,
    held: Deferred,
    release: Deferred,
}

impl HoldMarks {
    fn new() -> Self {
        Self {
            inner: MemoryStorage::new(),
            target: Mutex::new(None),
            held: deferred(),
            release: deferred(),
        }
    }
}

#[async_trait]
impl Storage for HoldMarks {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let target = *self.target.lock();
        let marks = batches.iter().flatten().any(|write| match write {
            StorageWrite::Task { value } => Some(value.id) == target && value.abort_requested,
            _ => false,
        });
        if marks {
            self.held.resolve(());
            self.release.promise.clone().await?;
        }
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

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> T {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await
        .unwrap();
    downcast_commit::<T>(value).expect("the commit's value")
}

/// `{ conversationId, ownership: { kind: "conversation" } }`.
fn in_conversation(conversation_id: ConversationId) -> TaskOptions {
    let mut options = TaskOptions::new(TaskOwnership::Conversation);
    options.conversation_id = Some(conversation_id);
    options
}

/// `{ ownership: { kind: "task", taskId } }`.
fn task_owned(task_id: TaskId) -> TaskOptions {
    TaskOptions::new(TaskOwnership::Task { task_id })
}

/// Create an ownerless conversation through `session`.
async fn ownerless_conversation(session: &SessionImpl) -> ConversationId {
    session
        .commit(
            tx_change(|tx| {
                async move {
                    Ok(tx
                        .create_conversation(ConversationOwnership::Ownerless)
                        .await?
                        .id)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap()
}

/// Create a task of `task` with `options` through `session`.
async fn create_task(session: &SessionImpl, task: &JsonTask, options: TaskOptions) -> TaskId {
    let task = task.clone();
    session
        .commit(
            tx_change(move |tx| {
                async move { tx.create_task(&task, JsonValue::Null, options).await }.boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap()
}

/// The stored record of `id`.
async fn stored_task(storage: &dyn Storage, id: TaskId) -> TaskRecord {
    storage
        .task(id, &context())
        .await
        .unwrap()
        .expect("the task exists")
}

/// `{ type: "task", value }`.
fn task_write(value: TaskRecord) -> StorageWrite {
    StorageWrite::Task {
        value: Box::new(value),
    }
}

/// `(await harness.waitForTask(id, context)).state.outcome.status`.
async fn outcome_status(harness: &dyn Harness, id: TaskId) -> JsonValue {
    json_of(&harness.wait_for_task(id, &context()).await.unwrap())["state"]["outcome"]["status"]
        .clone()
}

/// `(await harness.getTask(id, context))`, as JSON.
async fn get_task(harness: &dyn Harness, id: TaskId) -> JsonValue {
    json_of(&harness.get_task(id, &context()).await.unwrap())
}

/// `eventually()` over a Harness read.
async fn eventually_task(
    harness: &Arc<dyn Harness>,
    id: TaskId,
    check: impl Fn(&JsonValue) -> bool + Send + Sync + 'static,
) {
    let (harness, check) = (harness.clone(), Arc::new(check));
    wait_for(
        move || -> BoxFuture<'static, bool> {
            let (harness, check) = (harness.clone(), check.clone());
            async move { check(&get_task(harness.as_ref(), id).await) }.boxed()
        },
        None,
    )
    .await;
}

mod work_below_a_cancelled_owner {
    use super::*;

    #[tokio::test]
    async fn does_not_start_its_next_phase_while_the_cascade_that_marks_it_has_not_committed() {
        let storage = Arc::new(HoldMarks::new());
        let entered = deferred::<()>();
        let advance = deferred::<()>();
        let ran_next = Arc::new(AtomicBool::new(false));
        let child_task = {
            let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
                IndexMap::new();
            let (enter, advanced) = (entered.clone(), advance.promise.clone());
            phases.insert(
                "first".to_owned(),
                Arc::new(move |_task, runtime, ctx| {
                    let (enter, advanced) = (enter.clone(), advanced.clone());
                    async move {
                        enter.resolve(());
                        advanced.await?;
                        runtime
                            .commit(
                                Box::new(|_tx, _current| {
                                    async {
                                        Ok(Some(next(json!({
                                            "status": "running",
                                            "checkpoint": { "phase": "next" },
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
            let ran = ran_next.clone();
            phases.insert(
                "next".to_owned(),
                Arc::new(move |_task, runtime, _ctx| {
                    ran.store(true, Ordering::SeqCst);
                    async move { aborted::<()>(runtime.signal()).await }.boxed()
                }),
            );
            define_task(TaskDefinition {
                name: "test.child".to_owned(),
                version: 1,
                initial: Arc::new(|_| Ok(json!({ "phase": "first" }))),
                phases,
                abort: abort_aborted(),
                migrate: None,
                hooks: None,
            })
            .expect("a valid task")
        };
        let dormant = dormant();
        let opened = open_tasks(
            storage.clone(),
            vec![
                AnyTask::from(dormant.clone()),
                AnyTask::from(child_task.clone()),
            ],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let harness = opened.harness;
        let root = harness.root(&context(), None).await.unwrap();
        let parent = commit(root.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &dormant,
                    JsonValue::Null,
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        })
        .await;
        let child = commit(root.as_ref(), move |tx| {
            async move {
                tx.create_task(&child_task, JsonValue::Null, task_owned(parent))
                    .await
            }
            .boxed()
        })
        .await;
        *storage.target.lock() = Some(child);
        let result = async {
            harness.resume().unwrap();
            entered.promise.clone().await.unwrap();
            let aborting = harness.abort_task(parent, &context());
            storage.held.promise.clone().await.unwrap();
            // The parent's request is durable, the cascade's mark of the child is not: its phase must not advance.
            advance.resolve(());
            for _ in 0..5 {
                flush().await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            assert!(!ran_next.load(Ordering::SeqCst));
            storage.release.resolve(());
            assert_eq!(outcome_status(harness.as_ref(), child).await, "aborted");
            aborting.await.unwrap();
            assert!(!ran_next.load(Ordering::SeqCst));
        };
        let outcome = std::panic::AssertUnwindSafe(result).catch_unwind().await;
        advance.resolve(());
        storage.release.resolve(());
        harness.close(&context()).await.unwrap();
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    #[tokio::test]
    async fn lets_a_failfast_request_in_the_same_pass_override_a_restart_mark() {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let session = create_session(storage.clone(), None);
        let dormant = dormant();
        let conversation = ownerless_conversation(&session).await;
        let parent = create_task(&session, &dormant, in_conversation(conversation)).await;
        let failed = create_task(&session, &dormant, task_owned(parent)).await;
        let child = create_task(&session, &dormant, task_owned(parent)).await;
        // A restart-abandoned owner that waits failFast on a failed child and a live one.
        let mut owner = stored_task(storage.as_ref(), parent).await;
        let mut failed_record = stored_task(storage.as_ref(), failed).await;
        owner.abort_requested = true;
        owner.abort_reason = Some(AbortReasonKind::Restart);
        owner.state = serde_json::from_value(json!({
            "status": "waiting",
            "checkpoint": { "phase": "work" },
            "on": [failed, child],
            "policy": "failFast",
        }))
        .unwrap();
        failed_record.state = serde_json::from_value(json!({
            "status": "terminal",
            "outcome": { "status": "failed", "error": { "message": "failed" } },
        }))
        .unwrap();
        commit_writes(
            storage.as_ref(),
            vec![task_write(owner), task_write(failed_record)],
            &context(),
        )
        .await
        .unwrap();
        // The child's definition is missing: a restart mark would keep it waiting, a request orphans it.
        let harness = open_tasks(storage, Vec::new(), OpenTasksOptions::default())
            .await
            .unwrap()
            .harness;
        let result = async {
            harness.resume().unwrap();
            eventually_task(&harness, child, |task| {
                task["state"]["status"] == "terminal"
            })
            .await;
            assert_match_object(
                &get_task(harness.as_ref(), child).await["state"],
                &json!({ "outcome": { "status": "orphaned", "reason": "missing_task" } }),
            );
        };
        let outcome = std::panic::AssertUnwindSafe(result).catch_unwind().await;
        harness.close(&context()).await.unwrap();
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    #[tokio::test]
    async fn upgrades_restart_marks_down_the_tree_when_an_abort_is_requested_above_them() {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let session = create_session(storage.clone(), None);
        let dormant = dormant();
        let conversation = ownerless_conversation(&session).await;
        let top = create_task(&session, &dormant, in_conversation(conversation)).await;
        let mut middle_options = task_owned(top);
        middle_options.abandon_on_restart = Some(true);
        let middle = create_task(&session, &dormant, middle_options).await;
        let missing = define_task(TaskDefinition {
            name: "test.missing".to_owned(),
            ..dormant_definition()
        })
        .expect("a valid task");
        let leaf = create_task(&session, &missing, task_owned(middle)).await;
        // Only Dormant is registered: the leaf waits for its definition under the restart cascade.
        let harness = open_tasks(
            storage,
            vec![AnyTask::from(dormant)],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap()
        .harness;
        let result = async {
            harness.resume().unwrap();
            eventually_task(&harness, leaf, |task| task["abortReason"] == "restart").await;
            let inspecting = harness.clone();
            wait_for(
                move || -> BoxFuture<'static, bool> {
                    let harness = inspecting.clone();
                    async move {
                        let inspection = harness.inspect(&context()).await.unwrap();
                        inspection
                            .tasks
                            .iter()
                            .find(|task| task.record.id == leaf)
                            .is_some_and(|task| {
                                matches!(task.state, TaskInspectionState::Blocked { .. })
                            })
                    }
                    .boxed()
                },
                None,
            )
            .await;
            assert_ne!(
                get_task(harness.as_ref(), leaf).await["state"]["status"],
                "terminal"
            );
            // A request on the top task reaches the leaf two levels down, which is then orphaned.
            harness.abort_task(top, &context()).await.unwrap();
            for (id, status) in [(leaf, "orphaned"), (middle, "aborted"), (top, "aborted")] {
                assert_eq!(outcome_status(harness.as_ref(), id).await, status);
            }
        };
        let outcome = std::panic::AssertUnwindSafe(result).catch_unwind().await;
        harness.close(&context()).await.unwrap();
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    #[tokio::test]
    async fn marks_a_flagged_task_that_holds_its_outcome_aborting_its_owned_work_and_keeps_the_outcome()
     {
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let session = create_session(storage.clone(), None);
        let dormant = dormant();
        let conversation = ownerless_conversation(&session).await;
        let mut holder_options = in_conversation(conversation);
        holder_options.abandon_on_restart = Some(true);
        let holder = create_task(&session, &dormant, holder_options).await;
        let child = create_task(&session, &dormant, task_owned(holder)).await;
        let mut record = stored_task(storage.as_ref(), holder).await;
        record.state = serde_json::from_value(json!({
            "status": "completing",
            "outcome": { "status": "completed", "result": null },
        }))
        .unwrap();
        commit_writes(storage.as_ref(), vec![task_write(record)], &context())
            .await
            .unwrap();
        let harness = open_tasks(
            storage,
            vec![AnyTask::from(dormant)],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap()
        .harness;
        let result = async {
            harness.resume().unwrap();
            assert_eq!(outcome_status(harness.as_ref(), child).await, "aborted");
            let settled = json_of(&harness.wait_for_task(holder, &context()).await.unwrap());
            assert_match_object(
                &settled,
                &json!({ "abortReason": "restart", "state": { "outcome": { "status": "completed" } } }),
            );
        };
        let outcome = std::panic::AssertUnwindSafe(result).catch_unwind().await;
        harness.close(&context()).await.unwrap();
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }
}
