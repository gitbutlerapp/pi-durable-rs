//! Port of packages/durable/test/harness-submissions.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Submission records, entries and documents are compared as JSON with numbers written as JavaScript writes them
//!   (`crate::harness_inbox::js`); `expect.any(Number)` checks that the member is a number.
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle, and `harness as SessionImpl` is the
//!   Session behind it (`harness_impl`).
//! - `SlowPublications` and `HeldReads` are one wrapper of `ControlledStorage`, [`HookedStorage`], that delegates every
//!   Storage method, where upstream subclasses it. `setTimeout(publish, 20)` is a spawned task that sleeps 20 ms.
//! - The unhandled rejection case keeps its flow: the cancelled wait rejects with its reason and the Harness closes.
//!   Rust has no unhandled rejections, a dropped future is just dropped, so the `unhandledRejection` listener and its
//!   empty list have no counterpart.
//! - Typed entries: `tx.appendEntry(token, ...)` and `tx.entry(token, id)` are `append_typed_entry` and `entry_of` of
//!   the Session's transaction behind the commit's `Tx`; `Counter.is` takes an `Option<&EntryRecord>`. Where upstream
//!   reads `tx.entry(UserEntry, id)`, the port reads `tx.entry(id)` and keeps it only when `USER_ENTRY.is` it.
//! - A promise upstream creates and awaits later runs from its creation; the port spawns those futures (waits, the
//!   concurrent write and close) so they run from the same point.
//! - The temporary directories are `tempfile` directories, removed when the test drops them, where upstream removes
//!   them in `afterEach`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chord::context::{Context, with_abort_signal};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::entries::{ASSISTANT_ENTRY, USER_ENTRY, define_entry};
use pi_durable::errors::ConversationBusy;
use pi_durable::harness::generation::GENERATION_TASK;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::types::{
    AbortSubmissionResult, ConversationCreateOptions, Harness, Submission, SubmissionAbortResult,
};
use pi_durable::ids::id_from_number;
use pi_durable::session::session::SessionImpl;
use pi_durable::session::transaction::Transaction;
use pi_durable::types::{
    CommitChange, CommitPublication, CommitResult, ConversationId, ConversationOwnership,
    ConversationQuery, ConversationRecord, Cursor, DocumentAddress, DocumentId, DocumentPoint,
    DocumentQuery, DocumentRecord, EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker,
    NoData, Page, Seq, Session, Storage, StorageWrite, StoredDocument, StoredEntry,
    SubmissionCreate, SubmissionId, SubmissionQuery, SubmissionRecord, SubmissionSettlement,
    TableCommitChange, TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, Tx,
    TypedEntryDraft,
};
use pi_js::{AbortController, AbortReason};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::unanswered;
use crate::harness_inbox::{
    Advance, answer, assert_equal_with_numbers, commit, draft, entries, input, json_of, live,
    open_on, setup, sqlite, status, submit, try_submit, wait,
};
use crate::session_support::{
    ControlledStorage, LateResolvingStorage, assert_match_object, assert_throws, change, context,
    message, plain_error,
};
use crate::task_support::{Deferred, deferred};

/// `harness.commit(change, context)`.
async fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
        .await
}

/// The Session's transaction behind a commit's `Tx`, for the typed entry calls.
fn transaction(tx: &dyn Tx) -> &Transaction {
    tx.as_any()
        .downcast_ref::<Transaction>()
        .expect("a Session transaction")
}

/// `harness as unknown as SessionImpl`.
fn session_of(harness: &dyn Harness) -> &Arc<SessionImpl> {
    harness_impl(harness).expect("a Harness").session()
}

fn with_signal(controller: &AbortController) -> Context {
    with_abort_signal(controller.signal(), &context())
}

/// `submission.wait(context)`, started now.
fn spawn_wait(
    submission: &Arc<dyn Submission>,
    wait_context: Context,
) -> tokio::task::JoinHandle<Result<(), AbortReason>> {
    let submission = submission.clone();
    tokio::spawn(async move { submission.wait(&wait_context).await.map(|_| ()) })
}

fn missing_submission() -> SubmissionId {
    id_from_number(999_999)
}

fn ownerless() -> ConversationCreateOptions {
    ConversationCreateOptions {
        ownership: ConversationOwnership::Ownerless,
        agent: None,
        init: None,
    }
}

fn create(value: JsonValue) -> SubmissionCreate {
    serde_json::from_value(value).expect("a submission create")
}

/// `ControlledStorage` with `SlowPublications`' deferred publications and `HeldReads`' held submission reads.
#[derive(Default)]
struct HookedStorage {
    controlled: ControlledStorage,
    /// `slow`: publish 20 ms later.
    slow: AtomicBool,
    /// `hold`: a submission read resolves `entered` and waits for `release`.
    hold: AtomicBool,
    held: Mutex<Option<(Deferred, Deferred)>>,
}

#[async_trait]
impl Storage for HookedStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.controlled
            .commit(batches, receive, commit_context)
            .await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        if self.slow.load(Ordering::SeqCst) {
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                publish();
            });
            Ok(())
        } else {
            self.controlled.publishing(publish, publish_context)
        }
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.controlled.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.controlled.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.controlled.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.controlled
            .entry_in(conversation_id, id, call_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.controlled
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
        self.controlled
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.controlled.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        if self.hold.load(Ordering::SeqCst) {
            let held = self.held.lock().clone();
            if let Some((entered, release)) = held {
                entered.resolve(());
                release.promise.clone().await?;
            }
        }
        self.controlled.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.controlled
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.controlled
            .find_document(address, at, call_context)
            .await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.controlled.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.controlled.close(close_context).await
    }
}

mod submissions {
    use super::*;

    #[tokio::test]
    async fn appends_an_idle_write_and_settles_it_done_without_a_turn() {
        let setup = setup();
        let (harness, root) = open_on(Arc::new(ControlledStorage::new()), &setup).await;
        let submission = submit(
            root.as_ref(),
            json!({ "type": "write", "entry": { "kind": "note", "data": { "text": "x" } } }),
        )
        .await;
        let settled = wait(&submission).await;
        assert_equal_with_numbers(
            &settled,
            &json!({
                "id": submission.id(),
                "conversationId": root.id(),
                "type": "write",
                "status": "done",
            }),
            &["entry"],
        );
        assert_eq!(
            json_of(&entries(root.as_ref()).await),
            json!([{
                "id": settled["entry"],
                "conversationId": root.id(),
                "kind": "note",
                "data": { "text": "x" },
            }])
        );
        assert_eq!(live(harness.as_ref(), root.id()).await, Some(json!({})));
        let conversation_id = root.id();
        let tasks = harness_commit(harness.as_ref(), move |tx| {
            async move {
                tx.scan_tasks(
                    TaskQuery {
                        conversation_id: Some(conversation_id),
                        ..TaskQuery::default()
                    },
                    10,
                    None,
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        assert!(tasks.items.is_empty());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn places_idle_input_and_rejects_busy_input_with_whenbusy_reject_without_writing() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = setup();
        setup.set_now(|| 42.0);
        let busy = unanswered();
        setup.faux.set_responses(vec![busy.step.clone()]);
        let (harness, root) = open_on(storage.clone(), &setup).await;
        let submission = submit(root.as_ref(), input("hi")).await;
        busy.reached.clone().await.unwrap();
        let record = status(&submission).await;
        assert!(
            record["type"] == "input" && record["status"] == "placed",
            "Unexpected {}",
            record["status"]
        );
        let placed: EntryId = serde_json::from_value(record["entry"].clone()).unwrap();
        let entry = commit(root.as_ref(), move |tx| {
            async move { tx.entry(placed).await }.boxed()
        })
        .await
        .unwrap()
        .filter(|entry| USER_ENTRY.is(Some(entry)));
        assert_eq!(
            json_of(&entry.and_then(|entry| entry.model)),
            json!([{ "role": "user", "content": "hi", "timestamp": 42 }])
        );
        let live = live(harness.as_ref(), root.id()).await.unwrap();
        assert_eq!(live["run"]["inputs"], json!([submission.id()]));
        let task_id: TaskId = serde_json::from_value(live["run"]["taskId"].clone()).unwrap();
        let task = harness.get_task(task_id, &context()).await.unwrap();
        assert_eq!(task.map(|task| task.kind).as_deref(), Some("pi.generation"));

        let commits = storage.commit_count();
        let rejected = try_submit(
            root.as_ref(),
            json!({ "type": "input", "content": "again", "whenBusy": "reject" }),
        )
        .await;
        let error = rejected.err().expect("a rejection");
        let busy_error = error
            .downcast_ref::<ConversationBusy>()
            .unwrap_or_else(|| panic!("not ConversationBusy: {}", message(&error)));
        assert_eq!(busy_error.conversation_id, root.id());
        assert_eq!(storage.commit_count(), commits);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn deduplicates_request_ids_per_conversation_before_any_write() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = setup();
        let busy = unanswered();
        setup.faux.set_responses(vec![busy.step.clone()]);
        let (harness, root) = open_on(storage.clone(), &setup).await;
        let first = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "hi", "requestId": "r1" }),
        )
        .await;
        busy.reached.clone().await.unwrap();
        let commits = storage.commit_count();
        // Deduplication runs before the busy check.
        let again = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "different", "requestId": "r1" }),
        )
        .await;
        assert_eq!(again.id(), first.id());
        assert_eq!(storage.commit_count(), commits);
        let note = json!({ "type": "write", "entry": { "kind": "note" }, "requestId": "r1" });
        assert_throws(
            try_submit(root.as_ref(), note.clone()).await.map(|_| ()),
            "Request r1 already identifies a submission of type input",
        );
        assert_match_object(
            &status(&first).await,
            &json!({ "requestId": "r1", "status": "placed" }),
        );

        let other = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        let write = submit(other.as_ref(), note.clone()).await;
        assert_ne!(write.id(), first.id());
        assert_eq!(submit(other.as_ref(), note).await.id(), write.id());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_abort_results_and_looks_submissions_up_by_conversation() {
        let setup = setup();
        let release = deferred::<()>();
        {
            let release = release.promise.clone();
            setup.faux.set_responses(vec![
                pi_ai::providers::faux::FauxResponseStep::async_factory(move |_, _, _, _| {
                    let release = release.clone();
                    async move {
                        release.await.expect("released");
                        Ok(answer("answer"))
                    }
                }),
            ]);
        }
        let (harness, root) = open_on(Arc::new(ControlledStorage::new()), &setup).await;
        let submission = submit(root.as_ref(), input("hi")).await;
        assert_eq!(
            submission.abort(&context()).await.unwrap(),
            SubmissionAbortResult::AlreadyPlaced
        );
        assert_eq!(
            harness
                .abort_submission(submission.id(), &context(), Some(root.id()))
                .await
                .unwrap(),
            AbortSubmissionResult::AlreadyPlaced
        );
        let other = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        assert_eq!(
            harness
                .abort_submission(submission.id(), &context(), Some(other.id()))
                .await
                .unwrap(),
            AbortSubmissionResult::NotFound
        );
        assert_eq!(
            harness
                .abort_submission(missing_submission(), &context(), None)
                .await
                .unwrap(),
            AbortSubmissionResult::NotFound
        );
        assert!(
            harness
                .submission(missing_submission(), &context())
                .await
                .unwrap()
                .is_none()
        );

        release.resolve(());
        submission.wait(&context()).await.unwrap();
        assert_eq!(
            submission.abort(&context()).await.unwrap(),
            SubmissionAbortResult::Settled
        );
        assert_eq!(
            harness
                .abort_submission(submission.id(), &context(), None)
                .await
                .unwrap(),
            AbortSubmissionResult::Settled
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cancels_only_a_wait_and_rejects_pending_waits_on_close() {
        let setup = setup();
        setup.faux.set_responses(vec![unanswered().step]);
        let (harness, root) = open_on(Arc::new(ControlledStorage::new()), &setup).await;
        let submission = submit(root.as_ref(), input("hi")).await;
        let controller = AbortController::new();
        let cancelled = spawn_wait(&submission, with_signal(&controller));
        let pending = spawn_wait(&submission, context());
        controller.abort(Some(plain_error("stop waiting")));
        assert_throws(cancelled.await.unwrap(), "stop waiting");
        assert_eq!(status(&submission).await["status"], "placed");
        harness.close(&context()).await.unwrap();
        assert_throws(pending.await.unwrap(), "Harness is closed");
    }

    // #11963, #11820: the wait's promise is handed out only after earlier outcomes on the line are delivered.
    #[tokio::test]
    async fn reports_no_unhandled_rejection_for_a_wait_cancelled_before_its_result_is_delivered() {
        let setup = setup();
        setup.faux.set_responses(vec![unanswered().step]);
        let storage = Arc::new(HookedStorage::default());
        let (harness, root) = open_on(storage.clone(), &setup).await;
        let submission = submit(root.as_ref(), input("hi")).await;
        storage.slow.store(true, Ordering::SeqCst);
        let write = {
            let root = root.clone();
            tokio::spawn(async move {
                root.submit(
                    draft(json!({ "type": "write", "entry": { "kind": "note", "data": { "text": "x" } } })),
                    &context(),
                )
                .await
                .map(|_| ())
            })
        };
        let controller = AbortController::new();
        controller.abort(Some(plain_error("stop waiting")));
        let waiting = spawn_wait(&submission, with_signal(&controller));
        write.await.unwrap().unwrap();
        assert_throws(waiting.await.unwrap(), "stop waiting");
        storage.slow.store(false, Ordering::SeqCst);
        harness.close(&context()).await.unwrap();
        tokio::task::yield_now().await;
    }

    #[tokio::test]
    async fn rejects_a_wait_whose_submission_read_spans_the_start_of_close() {
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let setup = setup();
        setup
            .faux
            .set_responses(vec![unanswered().step, unanswered().step]);
        let storage = Arc::new(HookedStorage::default());
        *storage.held.lock() = Some((entered.clone(), release.clone()));
        let (first_harness, first_root) = open_on(storage.clone(), &setup).await;
        let id = submit(first_root.as_ref(), input("hi")).await.id();
        first_harness.close(&context()).await.unwrap();
        // Reopen: the Session caches the submissions it writes, so only a reopened one reads it from Storage.
        storage.controlled.reopen();
        let (harness, _root) = open_on(storage.clone(), &setup).await;
        let submission = harness.submission(id, &context()).await.unwrap().unwrap();
        storage.hold.store(true, Ordering::SeqCst);
        let waiting = spawn_wait(&submission, context());
        entered.promise.clone().await.unwrap();
        let closing = {
            let harness = harness.clone();
            tokio::spawn(async move { harness.close(&context()).await })
        };
        release.resolve(());
        assert_throws(waiting.await.unwrap(), "Harness is closed");
        closing.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn reacquires_a_submission_after_reopen_and_settles_it_durably() {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-submissions-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let setup = setup();
        // The first process never answers; the reopened one does.
        let busy = unanswered();
        setup
            .faux
            .set_responses(vec![busy.step.clone(), answer("after reopen").into()]);
        let print = json!({ "type": "input", "content": "hi", "requestId": "print" });
        let (harness, root) = open_on(sqlite(&path).await, &setup).await;
        let id = submit(root.as_ref(), print.clone()).await.id();
        busy.reached.clone().await.unwrap();
        harness.close(&context()).await.unwrap();

        let (harness, _root) = open_on(sqlite(&path).await, &setup).await;
        let submission = harness.submission(id, &context()).await.unwrap().unwrap();
        assert_eq!(status(&submission).await["status"], "placed");
        harness.resume().unwrap();
        let settled = wait(&submission).await;
        assert!(
            settled["status"] == "done" && settled["type"] == "input",
            "Unexpected {}",
            settled["status"]
        );
        harness.close(&context()).await.unwrap();

        let (harness, root) = open_on(sqlite(&path).await, &setup).await;
        let reacquired = harness.submission(id, &context()).await.unwrap().unwrap();
        assert_eq!(wait(&reacquired).await, settled);
        let again = submit(root.as_ref(), print).await;
        assert_eq!(again.id(), id);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn enables_scheduling_when_a_caller_submits_or_waits() {
        let setup = setup();
        setup.faux.set_responses(vec![answer("answer").into()]);
        let (harness, root) = open_on(Arc::new(ControlledStorage::new()), &setup).await;
        // No resume(): submitting asks for progress.
        assert_eq!(
            wait(&submit(root.as_ref(), input("hi")).await).await["status"],
            "done"
        );
        harness.close(&context()).await.unwrap();

        let (harness, root) = open_on(Arc::new(ControlledStorage::new()), &super::setup()).await;
        let task_id = commit(root.as_ref(), |tx| {
            async move {
                tx.create_task(
                    &*GENERATION_TASK,
                    json!({}),
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        // A committed task alone does not start scheduling; waiting for it does.
        let task = harness
            .get_task(task_id, &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(json_of(&task.state)["status"], "pending");
        let settled = harness.wait_for_task(task_id, &context()).await.unwrap();
        assert_eq!(json_of(&settled.state)["status"], "terminal");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_submissions_by_their_current_record_in_the_transaction() {
        let setup = setup();
        let (harness, root) = open_on(Arc::new(ControlledStorage::new()), &setup).await;
        let session = session_of(harness.as_ref()).clone();
        let conversation_id = root.id();
        let entry = commit(root.as_ref(), move |tx| {
            async move {
                Ok(tx
                    .append_entry(conversation_id, EntryDraft::new("note"))
                    .await?
                    .id)
            }
            .boxed()
        })
        .await
        .unwrap();
        let create_one = |value: JsonValue| {
            session.commit_with(
                change(move |tx| {
                    async move { Ok(tx.create_submission(create(value)).await?.id) }.boxed()
                }),
                &context(),
                None,
                None,
            )
        };
        let queued =
            create_one(json!({ "conversationId": root.id(), "type": "input", "status": "queued" }))
                .await
                .unwrap();
        let write =
            create_one(json!({ "conversationId": root.id(), "type": "write", "status": "queued" }))
                .await
                .unwrap();
        let settle = |id: SubmissionId, settlement: SubmissionSettlement| {
            commit(root.as_ref(), move |tx| {
                async move {
                    tx.settle_submission(id, settlement);
                    Ok(())
                }
                .boxed()
            })
        };
        let done = || SubmissionSettlement::Done { answer: entry };
        assert_throws(settle(queued, done()).await, "is not a placed input");
        assert_throws(settle(write, done()).await, "is not a placed input");
        assert_throws(
            settle(
                missing_submission(),
                SubmissionSettlement::Unanswered {
                    reason: "x".to_owned(),
                    detail: None,
                },
            )
            .await,
            "does not exist",
        );

        // A submission created earlier in the same commit settles; a second settlement leaves the first.
        let placed = session
            .commit_with(
                change(move |tx| {
                    async move {
                        let id = tx
                            .create_submission(create(json!({
                                "conversationId": conversation_id,
                                "type": "input",
                                "status": "placed",
                                "entry": entry,
                            })))
                            .await?
                            .id;
                        tx.settle_submission(id, SubmissionSettlement::Done { answer: entry })?;
                        tx.settle_submission(
                            id,
                            SubmissionSettlement::Unanswered {
                                reason: "late".to_owned(),
                                detail: None,
                            },
                        )?;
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
        let submission = harness
            .submission(placed, &context())
            .await
            .unwrap()
            .unwrap();
        assert_match_object(
            &status(&submission).await,
            &json!({ "status": "done", "entry": entry, "answer": entry }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn appends_and_reads_typed_entries_through_tokens() {
        #[derive(serde::Serialize)]
        struct CounterData {
            n: f64,
        }
        let counter_token = Arc::new(define_entry::<CounterData>("app.counter").unwrap());
        let marker_token = Arc::new(define_entry::<NoData>("app.marker").unwrap());
        let setup = setup();
        let (harness, root) = open_on(Arc::new(ControlledStorage::new()), &setup).await;
        let conversation_id = root.id();
        let token = counter_token.clone();
        let counter = commit(root.as_ref(), move |tx| {
            async move {
                transaction(tx)
                    .append_typed_entry(
                        &token,
                        conversation_id,
                        TypedEntryDraft {
                            model: None,
                            data: Some(CounterData { n: 1.0 }),
                            head: None,
                            edits: None,
                        },
                    )
                    .await
            }
            .boxed()
        })
        .await
        .unwrap();
        let n = counter.data.as_ref().and_then(|data| data["n"].as_f64());
        assert_eq!(n, Some(1.0));
        assert_eq!(
            json_of(&counter),
            json!({ "id": counter.id, "conversationId": root.id(), "kind": "app.counter", "data": { "n": 1 } })
        );
        let token = marker_token.clone();
        let marker = commit(root.as_ref(), move |tx| {
            async move {
                transaction(tx)
                    .append_typed_entry(
                        &token,
                        conversation_id,
                        TypedEntryDraft {
                            model: None,
                            data: None,
                            head: None,
                            edits: None,
                        },
                    )
                    .await
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(marker.kind, "app.marker");
        let read_counter = |id: EntryId| {
            let token = counter_token.clone();
            commit(root.as_ref(), move |tx| {
                async move { transaction(tx).entry_of(&token, id).await }.boxed()
            })
        };
        assert_eq!(
            read_counter(counter.id)
                .await
                .unwrap()
                .as_ref()
                .map(json_of),
            Some(json_of(&counter))
        );
        let token = marker_token.clone();
        let counter_id = counter.id;
        let read_marker = commit(root.as_ref(), move |tx| {
            async move { transaction(tx).entry_of(&token, counter_id).await }.boxed()
        })
        .await
        .unwrap();
        assert!(read_marker.is_none());
        assert!(
            read_counter(id_from_number(999_999))
                .await
                .unwrap()
                .is_none()
        );
        assert!(counter_token.is(Some(&counter)));
        assert!(!ASSISTANT_ENTRY.is(Some(&counter)));
        assert_eq!(
            [USER_ENTRY.kind.as_str(), ASSISTANT_ENTRY.kind.as_str()],
            ["pi.user", "pi.assistant"]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_a_wait_only_once_observecommits_observers_saw_the_commit_that_settled_it() {
        let setup = setup();
        setup.faux.set_responses(vec![answer("hi").into()]);
        let (harness, root) = open_on(Arc::new(LateResolvingStorage::new()), &setup).await;
        let settled: Arc<Mutex<Vec<SubmissionId>>> = Arc::default();
        {
            let settled = settled.clone();
            harness.observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
                for change in &publication.changes {
                    if let CommitChange::Table(TableCommitChange::Submission { value }) = change
                        && json_of(&value.status) == json!("done")
                    {
                        settled.lock().push(value.id);
                    }
                }
            })));
        }
        let submission = submit(root.as_ref(), input("hello")).await;
        submission.wait(&context()).await.unwrap();
        assert!(settled.lock().contains(&submission.id()));
        harness.close(&context()).await.unwrap();
    }
}
