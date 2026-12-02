//! Port of packages/durable/test/session-cached-storage.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `CountingStorage extends MemoryStorage` wraps a [`MemoryStorage`] and delegates. Its task read reads the record
//!   at once, as upstream's MemoryStorage does when called, then yields to the runtime once, as a JavaScript `await`
//!   of the backend does, so a read holding the old record can be in flight while a commit is published.
//! - A read upstream starts without awaiting is polled once, which puts it in flight.
//! - The cache keeps copies of written records (cached_storage.rs), so the last case checks that the read returns the
//!   written record without a backend read, where upstream checks identity and `Object.isFrozen`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::Context;
use pi_durable::ids::id_from_number;
use pi_durable::session::cached_storage::CachedStorage;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, EntryId, EntryQuery, EntryRecord,
    HeadMarker, JoinPolicy, Page, Seq, Storage, StorageWrite, StoredDocument, StoredEntry,
    SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskOutcome, TaskQuery, TaskRecord,
    TaskState, TaskStatus,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::context;

fn task(id: u64, status: TaskStatus) -> TaskRecord {
    let checkpoint = json!({ "phase": "run" });
    let state = match status {
        TaskStatus::Pending => TaskState::Pending {
            checkpoint,
            wake: None,
        },
        TaskStatus::Running => TaskState::Running {
            checkpoint,
            wake: None,
        },
        other => panic!("task() makes pending or running tasks, not {other:?}"),
    };
    with_state(id, state)
}

fn pending(id: u64) -> TaskRecord {
    task(id, TaskStatus::Pending)
}

fn with_state(id: u64, state: TaskState) -> TaskRecord {
    TaskRecord {
        trace: None,
        links: None,
        id: id_from_number(id),
        conversation_id: id_from_number(1),
        kind: "test.task".to_owned(),
        version: 1,
        input: json!(null),
        owner: None,
        background: false,
        abort_requested: false,
        abort_reason: None,
        abandon_on_restart: None,
        state,
        started_at: None,
        ended_at: None,
        restarts: None,
        memos: None,
        key_order: Default::default(),
    }
}

fn task_write(record: TaskRecord) -> StorageWrite {
    StorageWrite::Task {
        value: Box::new(record),
    }
}

fn conversation_write(id: u64) -> StorageWrite {
    StorageWrite::Conversation {
        value: conversation_record(id),
    }
}

fn conversation_record(id: u64) -> ConversationRecord {
    ConversationRecord {
        id: id_from_number(id),
        parent: None,
        owner: None,
    }
}

fn task_id(id: u64) -> TaskId {
    id_from_number(id)
}

#[derive(Default)]
struct CountingStorage {
    memory: MemoryStorage,
    task_reads: AtomicUsize,
}

impl CountingStorage {
    fn task_reads(&self) -> usize {
        self.task_reads.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Storage for CountingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.memory.commit(batches, receive, context).await
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.memory.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.memory.conversation(id, context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.memory
            .scan_conversations(query, limit, cursor, context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.memory.entry(id, context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.memory.entry_in(conversation_id, id, context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.memory
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.memory
            .scan_entries(query, limit, cursor, context)
            .await
    }

    async fn task(&self, id: TaskId, context: &Context) -> Result<Option<TaskRecord>, AbortReason> {
        self.task_reads.fetch_add(1, Ordering::SeqCst);
        // MemoryStorage reads when called; the await of the result comes after.
        let record = self.memory.task(id, context).await;
        tokio::task::yield_now().await;
        record
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.memory.scan_tasks(query, limit, cursor, context).await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.memory.submission(id, context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.memory
            .scan_submissions(query, limit, cursor, context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.memory
            .submission_by_request(conversation_id, request_id, context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.memory.find_document(address, at, context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.memory.document(id, at, context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.memory
            .scan_documents(query, limit, cursor, context)
            .await
    }

    async fn close(&self, context: &Context) -> Result<(), AbortReason> {
        self.memory.close(context).await
    }
}

/// Stores `writes` as one batch, then publishes it, as the Session does.
async fn commit(storage: &CachedStorage, writes: Vec<StorageWrite>) {
    commit_writes(storage, writes.clone(), &context())
        .await
        .unwrap();
    storage.published(&writes);
}

async fn status(storage: &CachedStorage, id: u64) -> Option<TaskStatus> {
    storage
        .task(task_id(id), &context())
        .await
        .unwrap()
        .map(|record| record.state.status())
}

fn ended(id: u64, result: serde_json::Value) -> TaskRecord {
    with_state(
        id,
        TaskState::Terminal {
            outcome: TaskOutcome::Completed { result },
        },
    )
}

mod cached_storage {
    use super::*;
    use futures::FutureExt;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn serves_a_written_record_without_a_read_and_follows_later_writes() {
        let backend = Arc::new(CountingStorage::default());
        let storage = CachedStorage::new(backend.clone());
        commit(&storage, vec![conversation_write(1)]).await;
        commit(&storage, vec![task_write(pending(2))]).await;
        assert_eq!(status(&storage, 2).await, Some(TaskStatus::Pending));
        commit(&storage, vec![task_write(task(2, TaskStatus::Running))]).await;
        assert_eq!(status(&storage, 2).await, Some(TaskStatus::Running));
        assert_eq!(backend.task_reads(), 0);
    }

    #[tokio::test]
    async fn keeps_a_read_only_when_no_commit_overlapped_it() {
        let backend = Arc::new(CountingStorage::default());
        commit_writes(
            &*backend,
            vec![conversation_write(1), task_write(pending(2))],
            &context(),
        )
        .await
        .unwrap();
        let storage = CachedStorage::new(backend.clone());
        let read_context = context();
        let overlapped = storage.task(task_id(2), &read_context);
        let written = commit(&storage, vec![task_write(task(2, TaskStatus::Running))]);
        let (read, ()) = futures::join!(overlapped, written);
        read.unwrap();
        assert_eq!(status(&storage, 2).await, Some(TaskStatus::Running));
        status(&storage, 2).await;
        assert_eq!(backend.task_reads(), 1);
    }

    #[tokio::test]
    async fn keeps_a_bounded_number_of_ended_tasks_and_every_live_one_until_it_ends() {
        let backend = Arc::new(CountingStorage::default());
        let storage = CachedStorage::new(backend.clone());
        commit(&storage, vec![conversation_write(1)]).await;
        for id in 2..600 {
            commit(&storage, vec![task_write(pending(id))]).await;
        }
        // More live tasks than the ended table holds: each one's next change finds it without a read.
        let sizes = storage.sizes();
        assert_eq!((sizes.tasks, sizes.live_tasks), (0, 598));
        for id in 2..600 {
            status(&storage, id).await;
        }
        assert_eq!(backend.task_reads(), 0);
        for id in 2..600 {
            commit(&storage, vec![task_write(ended(id, json!(null)))]).await;
        }
        let sizes = storage.sizes();
        assert_eq!((sizes.tasks, sizes.live_tasks), (256, 0));
    }

    #[tokio::test]
    async fn applies_a_batch_stored_with_commit_when_it_is_published_not_at_its_receipt() {
        let backend = Arc::new(CountingStorage::default());
        let storage = CachedStorage::new(backend.clone());
        commit(
            &storage,
            vec![conversation_write(1), task_write(pending(2))],
        )
        .await;
        let batch = vec![task_write(task(2, TaskStatus::Running))];
        let mut receipts = Vec::new();
        let result = storage
            .commit(
                std::slice::from_ref(&batch),
                &mut |index, _seq| receipts.push(index),
                &context(),
            )
            .await
            .unwrap();
        assert!(matches!(result, CommitResult::Stored { stored: 1 }));
        assert_eq!(receipts, vec![0]);
        // Stored, not yet published: the cache still shows what was published.
        assert_eq!(status(&storage, 2).await, Some(TaskStatus::Pending));
        storage.published(&batch);
        assert_eq!(status(&storage, 2).await, Some(TaskStatus::Running));
        assert_eq!(backend.task_reads(), 0);
    }

    #[tokio::test]
    async fn drops_a_read_a_publication_of_its_record_overlapped_and_keeps_versions_only_for_reads_in_flight()
     {
        let backend = Arc::new(CountingStorage::default());
        commit_writes(
            &*backend,
            vec![
                conversation_write(1),
                task_write(pending(2)),
                task_write(pending(3)),
            ],
            &context(),
        )
        .await
        .unwrap();
        let storage = CachedStorage::new(backend.clone());
        let read_context = context();
        let mut overlapped = storage.task(task_id(2), &read_context).boxed();
        let mut untouched = storage.task(task_id(3), &read_context).boxed();
        assert!(futures::poll!(&mut overlapped).is_pending());
        assert!(futures::poll!(&mut untouched).is_pending());
        assert_eq!(storage.reads_in_flight(), 2);
        // A publication of another record does not drop the read of task 3.
        storage.published(&[task_write(task(2, TaskStatus::Running))]);
        let (first, second) = futures::join!(overlapped, untouched);
        first.unwrap();
        second.unwrap();
        assert_eq!(storage.reads_in_flight(), 0);
        assert_eq!(status(&storage, 2).await, Some(TaskStatus::Running));
        assert_eq!(status(&storage, 3).await, Some(TaskStatus::Pending));
        assert_eq!(backend.task_reads(), 2);
    }

    #[tokio::test]
    async fn keeps_the_ended_tasks_a_task_waits_on_until_it_moved_on_from_its_wait() {
        let backend = Arc::new(CountingStorage::default());
        let storage = CachedStorage::new(backend.clone());
        commit(&storage, vec![conversation_write(1)]).await;
        let ended = |id: u64| ended(id, json!(id));
        let waiting = |state: TaskState| with_state(2, state);
        let on: Vec<TaskId> = [3, 4].into_iter().map(task_id).collect();
        let wait = || TaskState::Waiting {
            checkpoint: json!({ "phase": "read" }),
            on: on.clone(),
            policy: JoinPolicy::AllSettled,
        };
        let running = |phase: &str| TaskState::Running {
            checkpoint: json!({ "phase": phase }),
            wake: None,
        };
        let held = |storage: &CachedStorage| {
            let sizes = storage.sizes();
            (sizes.awaited, sizes.waits)
        };
        commit(&storage, vec![task_write(waiting(wait()))]).await;
        commit(&storage, vec![task_write(ended(3)), task_write(ended(4))]).await;
        // A burst of other ended tasks fills the bounded table.
        for id in 10..300 {
            commit(&storage, vec![task_write(ended(id))]).await;
        }
        assert_eq!(held(&storage), (2, 1));
        // Resumed: still held for the phase that reads the outcomes.
        commit(&storage, vec![task_write(waiting(running("read")))]).await;
        for id in &on {
            assert_eq!(
                storage
                    .task(*id, &context())
                    .await
                    .unwrap()
                    .map(|record| record.state.status()),
                Some(TaskStatus::Terminal)
            );
        }
        assert_eq!(backend.task_reads(), 0);
        assert_eq!(held(&storage), (2, 1));
        // Its next change ends the hold: the records go back to the bounded table, and no wait is left.
        commit(&storage, vec![task_write(waiting(running("next")))]).await;
        assert_eq!(held(&storage), (0, 0));
        assert_eq!(storage.sizes().tasks, 256);
        // A wait that ends with its task leaves nothing either.
        commit(&storage, vec![task_write(waiting(wait()))]).await;
        assert_eq!(held(&storage), (2, 1));
        commit(&storage, vec![task_write(ended(2))]).await;
        assert_eq!(held(&storage), (0, 0));
    }

    #[tokio::test]
    async fn keeps_the_written_record_itself_frozen_no_copy() {
        let storage = CachedStorage::new(Arc::new(MemoryStorage::new()));
        let conversation = conversation_record(1);
        let record = pending(2);
        storage.published(&[
            StorageWrite::Conversation {
                value: conversation.clone(),
            },
            task_write(record.clone()),
        ]);
        // The backend stores neither record: both reads come from what was published.
        assert_eq!(
            storage.task(task_id(2), &context()).await.unwrap(),
            Some(record)
        );
        assert_eq!(
            storage
                .conversation(id_from_number(1), &context())
                .await
                .unwrap(),
            Some(conversation)
        );
    }
}
