//! Port of packages/durable/test/harness-context-range.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `PausedStorage extends MemoryStorage` wraps a [`MemoryStorage`] and implements [`Storage`] by delegation; its
//!   pause and the two resolvers are a flag and [`Deferred`]s.
//! - `expect(advanceRange(range, [last])).toBe(range)` compares the returned range with `range` by value, since
//!   `advance_range()` returns an owned range.

mod kept_context_ranges {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use chord::context::Context;
    use futures::FutureExt;
    use pi_durable::harness::context::{advance_range, read_context, read_context_from};
    use pi_durable::session::session::{SessionImpl, SessionOptions};
    use pi_durable::storage::memory::MemoryStorage;
    use pi_durable::types::{
        CommitResult, ConversationId, ConversationOwnership, ConversationQuery, ConversationRecord,
        Cursor, DocumentAddress, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord,
        EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker, Page, Seq, Session as _, Storage,
        StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord,
        TaskId, TaskQuery, TaskRecord,
    };
    use pi_js::AbortReason;

    use crate::session_support::{change, context};
    use crate::task_support::{Deferred, deferred};

    /// A memory storage whose next `scan_entries()` after `pause` is set waits for `release` once it scanned.
    struct PausedStorage {
        memory: MemoryStorage,
        pause: AtomicBool,
        entered: Deferred<()>,
        release: Deferred<()>,
    }

    #[async_trait]
    impl Storage for PausedStorage {
        async fn commit(
            &self,
            batches: &[Vec<StorageWrite>],
            receive: &mut (dyn FnMut(usize, Seq) + Send),
            commit_context: &Context,
        ) -> Result<CommitResult, AbortReason> {
            self.memory.commit(batches, receive, commit_context).await
        }

        fn publishing(
            &self,
            publish: Box<dyn FnOnce() + Send>,
            publish_context: &Context,
        ) -> Result<(), AbortReason> {
            self.memory.publishing(publish, publish_context)
        }

        async fn mint_id(&self) -> Result<u64, AbortReason> {
            self.memory.mint_id().await
        }

        async fn conversation(
            &self,
            id: ConversationId,
            call_context: &Context,
        ) -> Result<Option<ConversationRecord>, AbortReason> {
            self.memory.conversation(id, call_context).await
        }

        async fn scan_conversations(
            &self,
            query: &ConversationQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            call_context: &Context,
        ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
            self.memory
                .scan_conversations(query, limit, cursor, call_context)
                .await
        }

        async fn entry(
            &self,
            id: EntryId,
            call_context: &Context,
        ) -> Result<Option<StoredEntry>, AbortReason> {
            self.memory.entry(id, call_context).await
        }

        async fn entry_in(
            &self,
            conversation_id: ConversationId,
            id: EntryId,
            call_context: &Context,
        ) -> Result<Option<StoredEntry>, AbortReason> {
            self.memory
                .entry_in(conversation_id, id, call_context)
                .await
        }

        async fn find_latest_head_marker(
            &self,
            conversation_id: ConversationId,
            at_or_before_entry_id: Option<EntryId>,
            call_context: &Context,
        ) -> Result<Option<HeadMarker>, AbortReason> {
            self.memory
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
            let page = self
                .memory
                .scan_entries(query, limit, cursor, call_context)
                .await?;
            if self.pause.swap(false, Ordering::SeqCst) {
                self.entered.resolve(());
                self.release.promise.clone().await?;
            }
            Ok(page)
        }

        async fn task(
            &self,
            id: TaskId,
            call_context: &Context,
        ) -> Result<Option<TaskRecord>, AbortReason> {
            self.memory.task(id, call_context).await
        }

        async fn scan_tasks(
            &self,
            query: &TaskQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            call_context: &Context,
        ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
            self.memory
                .scan_tasks(query, limit, cursor, call_context)
                .await
        }

        async fn submission(
            &self,
            id: SubmissionId,
            call_context: &Context,
        ) -> Result<Option<SubmissionRecord>, AbortReason> {
            self.memory.submission(id, call_context).await
        }

        async fn scan_submissions(
            &self,
            query: &SubmissionQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            call_context: &Context,
        ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
            self.memory
                .scan_submissions(query, limit, cursor, call_context)
                .await
        }

        async fn submission_by_request(
            &self,
            conversation_id: ConversationId,
            request_id: &str,
            call_context: &Context,
        ) -> Result<Option<SubmissionRecord>, AbortReason> {
            self.memory
                .submission_by_request(conversation_id, request_id, call_context)
                .await
        }

        async fn find_document(
            &self,
            address: &DocumentAddress,
            at: DocumentPoint,
            call_context: &Context,
        ) -> Result<Option<DocumentRecord>, AbortReason> {
            self.memory.find_document(address, at, call_context).await
        }

        async fn document(
            &self,
            id: DocumentId,
            at: DocumentPoint,
            call_context: &Context,
        ) -> Result<Option<StoredDocument>, AbortReason> {
            self.memory.document(id, at, call_context).await
        }

        async fn scan_documents(
            &self,
            query: &DocumentQuery,
            limit: usize,
            cursor: Option<&Cursor>,
            call_context: &Context,
        ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
            self.memory
                .scan_documents(query, limit, cursor, call_context)
                .await
        }

        async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
            self.memory.close(close_context).await
        }
    }

    async fn append(session: &SessionImpl, id: ConversationId, kind: &str) -> EntryRecord {
        let draft = EntryDraft::new(kind);
        session
            .commit_with(
                change(move |tx| async move { tx.append_entry(id, draft).await }.boxed()),
                &context(),
                None,
                None,
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn is_not_advanced_when_an_entry_was_committed_while_its_scan_ran_off_the_line() {
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let storage = Arc::new(PausedStorage {
            memory: MemoryStorage::new(),
            pause: AtomicBool::new(false),
            entered: entered.clone(),
            release: release.clone(),
        });
        let session = SessionImpl::new(storage.clone(), SessionOptions::default());
        let conversation = session
            .commit_with(
                change(|tx| {
                    async move {
                        tx.create_conversation(ConversationOwnership::Ownerless)
                            .await
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        append(&session, conversation.id, "first").await;
        storage.pause.store(true, Ordering::SeqCst);
        let ctx = context();
        let read = read_context_from(&session, &*storage, conversation.id, &ctx, None, None);
        let (read, ()) = tokio::join!(read, async {
            entered.promise.clone().await.unwrap();
            append(&session, conversation.id, "missed").await;
            release.resolve(());
        });
        let (_, range) = read.unwrap();
        let range = range.expect("a range");
        assert!(!range.current);
        let last = append(&session, conversation.id, "last").await;
        // Not current: left as it is, so the next read extends it from Storage instead of skipping "missed".
        assert_eq!(advance_range(&range, &[last]), Some(range.clone()));
        let (again_view, again_range) = read_context_from(
            &session,
            &*storage,
            conversation.id,
            &ctx,
            None,
            Some(&range),
        )
        .await
        .unwrap();
        let fresh = read_context(&session, storage.clone(), conversation.id, &ctx, None)
            .await
            .unwrap();
        assert_eq!(
            again_view
                .entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["first", "missed", "last"]
        );
        assert_eq!(again_view, fresh);
        assert!(again_range.expect("a range").current);
        session.close(&context()).await.unwrap();
    }
}
