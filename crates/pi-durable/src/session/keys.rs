//! Port of packages/durable/src/session/keys.ts at upstream 0b251093e.
//!
//! The keys of the Session line: what a commit writes and a job reads, so a read of an unpublished write waits for it.
//!
//! Deviations from upstream:
//! - `ownedKey(node: TaskId | string)` takes any `Display` value: a [`TaskId`] or the `c<conversation ID>` text.
//! - `tableKeys(writes, keys)` pushes onto a `&mut Vec<String>`.
//! - `GatedStorage`'s `touch` returns a gate that may fail: the Session's `touch()` checks after the wait that it is
//!   healthy (`gate.then(() => this.#assertHealthy())`), and a failed gate rejects the read without running it.
//! - `entry(conversationId, id)` is `entry_in`, as on [`Storage`].

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chord::context::Context;
use futures::future::BoxFuture;
use pi_js::AbortReason;

use crate::documents::address_id;
use crate::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, DocumentScope, EntryId, EntryQuery,
    EntryRecord, HeadMarker, Page, Seq, Storage, StorageWrite, StoredDocument, StoredEntry,
    SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};

/// A task record.
pub fn task_key(id: TaskId) -> String {
    format!("task:{id}")
}

/// A conversation record.
pub fn conversation_key(id: ConversationId) -> String {
    format!("conv:{id}")
}

/// An entry record.
pub fn entry_key(id: EntryId) -> String {
    format!("entry:{id}")
}

/// The newest entries of a conversation: appended blind, read by scans, the newest entry, and head markers.
pub fn append_key(id: ConversationId) -> String {
    format!("entry-append:{id}")
}

/// A submission record.
pub fn submission_key(id: SubmissionId) -> String {
    format!("sub:{id}")
}

/// The submission a conversation's request ID names.
pub fn request_key(conversation_id: ConversationId, request_id: &str) -> String {
    format!("req:{conversation_id}:{request_id}")
}

/// A document address (`address_id()`): its current incarnation, value, and held changes.
pub fn document_key(address_id: &str) -> String {
    format!("doc:{address_id}")
}

/// A document incarnation, for reads by its ID.
pub fn incarnation_key(id: DocumentId) -> String {
    format!("docid:{id}")
}

/// The incarnations alive in a scope: created and retired blind, read by scans and the task-document index.
pub fn scope_key(scope: &DocumentScope) -> String {
    match scope {
        DocumentScope::Session => "docscope:session".to_owned(),
        DocumentScope::Conversation { conversation_id } => format!("docscope:c{conversation_id}"),
        DocumentScope::Task { task_id } => format!("docscope:t{task_id}"),
    }
}

/// A node of the scheduler's ownership tree (a task ID, or `c<conversation ID>`): the live work listed below it. Written
/// by task creation and a task becoming terminal for every node from the task's parent up to and including the nearest
/// live task or the root conversation; read by every walk that expands the node.
pub fn owned_key(node: impl fmt::Display) -> String {
    format!("owned:{node}")
}

/// The ownerless conversations with live work below them, which global idle walks from.
pub const ROOTS_KEY: &str = "roots";

/// The live tasks with cancellation intent: abort marks, and held outcomes other than `completed`.
pub const INTENT_KEY: &str = "intent";

/// Every unpublished write: what a read that cannot be keyed, such as a scan, touches.
pub const ALL_KEYS: &str = "*";

/// The keys of the table records in `writes`; document writes are keyed by the transaction, which knows addresses.
pub fn table_keys(writes: &[StorageWrite], keys: &mut Vec<String>) {
    for write in writes {
        match write {
            StorageWrite::Conversation { value } => keys.push(conversation_key(value.id)),
            StorageWrite::Entry { value } => {
                keys.push(entry_key(value.id));
                keys.push(append_key(value.conversation_id));
            }
            StorageWrite::Task { value } => keys.push(task_key(value.id)),
            StorageWrite::Submission { value } => {
                keys.push(submission_key(value.id));
                if let Some(request_id) = &value.request_id {
                    keys.push(request_key(value.conversation_id, request_id));
                }
            }
            _ => {}
        }
    }
}

/// What a read waits for before it runs: the publication of its key's newest unpublished writer, then the Session's
/// health check, which fails the read when the Session failed meanwhile.
pub type TouchGate = BoxFuture<'static, Result<(), AbortReason>>;

/// The Session's `touch(key)`: the gate of `key`, or `None` when it has no unpublished writer.
pub type Touch = Arc<dyn Fn(&str) -> Option<TouchGate> + Send + Sync>;

/// The Storage a job on the line reads through: every read first touches its key (`touch`), which waits while the key
/// has an unpublished writer, so the read sees what the line admitted before it. Scans that cannot be keyed touch
/// `ALL_KEYS`. Commits and `close()` pass through; the line never commits through it.
pub struct GatedStorage {
    storage: Arc<dyn Storage>,
    touch: Touch,
}

impl GatedStorage {
    pub fn new(storage: Arc<dyn Storage>, touch: Touch) -> Self {
        Self { storage, touch }
    }

    /// Run a read of a conversation's entries once neither its appends nor its creation has an unpublished writer:
    /// Storage refuses the read of a conversation it does not have yet.
    async fn after_entries(&self, conversation_id: ConversationId) -> Result<(), AbortReason> {
        self.after(&conversation_key(conversation_id)).await?;
        self.after(&append_key(conversation_id)).await
    }

    /// Wait until `key` has no unpublished writer.
    async fn after(&self, key: &str) -> Result<(), AbortReason> {
        match (self.touch)(key) {
            None => Ok(()),
            Some(gate) => gate.await,
        }
    }
}

#[async_trait]
impl Storage for GatedStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.storage.commit(batches, receive, context).await
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.storage.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.after(&conversation_key(id)).await?;
        self.storage.conversation(id, context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.after(ALL_KEYS).await?;
        self.storage
            .scan_conversations(query, limit, cursor, context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.after(&entry_key(id)).await?;
        self.storage.entry(id, context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        // Visibility follows the conversation's immutable ancestry; the conversation may be unpublished itself.
        self.after(&conversation_key(conversation_id)).await?;
        self.after(&entry_key(id)).await?;
        self.storage.entry_in(conversation_id, id, context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.after_entries(conversation_id).await?;
        self.storage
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
        self.after_entries(query.conversation_id).await?;
        self.storage
            .scan_entries(query, limit, cursor, context)
            .await
    }

    async fn task(&self, id: TaskId, context: &Context) -> Result<Option<TaskRecord>, AbortReason> {
        self.after(&task_key(id)).await?;
        self.storage.task(id, context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.after(ALL_KEYS).await?;
        self.storage.scan_tasks(query, limit, cursor, context).await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.after(&submission_key(id)).await?;
        self.storage.submission(id, context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.after(ALL_KEYS).await?;
        self.storage
            .scan_submissions(query, limit, cursor, context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.after(&request_key(conversation_id, request_id))
            .await?;
        self.storage
            .submission_by_request(conversation_id, request_id, context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.after(&document_key(&address_id(address))).await?;
        self.storage.find_document(address, at, context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.after(&incarnation_key(id)).await?;
        self.storage.document(id, at, context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.after(&scope_key(&query.scope)).await?;
        self.storage
            .scan_documents(query, limit, cursor, context)
            .await
    }

    async fn close(&self, context: &Context) -> Result<(), AbortReason> {
        self.storage.close(context).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::cached_storage::tests::FakeStorage;
    use crate::types::{ConversationRecord, SubmissionStatus, SubmissionType};
    use chord::context::BACKGROUND_CONTEXT;
    use futures::FutureExt;
    use parking_lot::Mutex;

    #[test]
    fn names_the_keys_of_table_writes() {
        let mut keys = Vec::new();
        table_keys(
            &[
                StorageWrite::Conversation {
                    value: ConversationRecord {
                        id: ConversationId(1),
                        parent: None,
                        owner: None,
                    },
                },
                StorageWrite::Entry {
                    value: EntryRecord {
                        id: EntryId(2),
                        conversation_id: ConversationId(1),
                        kind: "note".to_owned(),
                        model: None,
                        data: None,
                        head: None,
                        edits: None,
                        by_task_id: None,
                        key_order: Default::default(),
                    },
                },
                StorageWrite::Submission {
                    value: SubmissionRecord {
                        trace: None,
                        id: SubmissionId(3),
                        conversation_id: ConversationId(1),
                        request_id: Some("r".to_owned()),
                        notify: None,
                        type_: SubmissionType::Input,
                        status: SubmissionStatus::Queued,
                        entry: None,
                        answer: None,
                        reason: None,
                        detail: None,
                        key_order: Default::default(),
                    },
                },
                StorageWrite::DocumentRetire { id: DocumentId(4) },
            ],
            &mut keys,
        );
        assert_eq!(
            keys,
            ["conv:1", "entry:2", "entry-append:1", "sub:3", "req:1:r"]
        );
        assert_eq!(scope_key(&DocumentScope::Session), "docscope:session");
        assert_eq!(
            scope_key(&DocumentScope::Task { task_id: TaskId(7) }),
            "docscope:t7"
        );
        assert_eq!(owned_key(TaskId(8)), "owned:8");
        assert_eq!(owned_key(format!("c{}", ConversationId(1))), "owned:c1");
    }

    #[tokio::test]
    async fn reads_after_the_gates_of_their_keys() {
        let touched = Arc::new(Mutex::new(Vec::<String>::new()));
        let touch: Touch = {
            let touched = touched.clone();
            Arc::new(move |key: &str| {
                touched.lock().push(key.to_owned());
                (key == "entry-append:1").then(|| async { Ok(()) }.boxed())
            })
        };
        let gated = GatedStorage::new(Arc::new(FakeStorage::default()), touch);
        let context = BACKGROUND_CONTEXT.clone();
        gated
            .scan_entries(&EntryQuery::new(ConversationId(1)), 1, None, &context)
            .await
            .unwrap();
        gated.task(TaskId(2), &context).await.unwrap();
        gated
            .scan_tasks(&TaskQuery::default(), 1, None, &context)
            .await
            .unwrap();
        assert_eq!(*touched.lock(), ["conv:1", "entry-append:1", "task:2", "*"]);
    }

    #[tokio::test]
    async fn fails_a_read_whose_gate_fails() {
        let touch: Touch = Arc::new(|_key: &str| {
            Some(
                async {
                    Err(AbortReason::error(chord::watch::PlainError {
                        message: "failed".to_owned(),
                    }))
                }
                .boxed(),
            )
        });
        let storage = Arc::new(FakeStorage::default());
        let gated = GatedStorage::new(storage.clone(), touch);
        let error = gated
            .task(TaskId(1), &BACKGROUND_CONTEXT)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "failed");
        assert_eq!(storage.reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}
