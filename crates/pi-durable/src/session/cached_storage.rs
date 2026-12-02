//! Port of packages/durable/src/session/cached-storage.ts at upstream 0b251093e.
//!
//! Write-through cache of hot Storage record reads for the Session that owns the Storage.
//!
//! Deviations from upstream:
//! - Kept records are copies: Rust's Storage returns owned records, so `published()` clones each record it keeps and
//!   a cached read returns a clone. Freezing has no counterpart; nothing can change a kept copy.
//! - The tables sit behind a mutex, never held across a Storage call.
//! - Reads in flight are keyed by the record's number: every ID comes from the one Session-global namespace
//!   (`Storage::mint_id`), as upstream's `Id<string>` keys assume.
//! - `scopeOf(storage)` is [`scope_of`], which runs a publication in `storage`'s scope: Rust's `Storage::publishing`
//!   always exists, its default running the publication directly, as a Session does for a backend without one.
//! - `sizes` and `readsInFlight` are methods.
//! - Rust only, for tests: [`spy_published`] stands in for upstream's `vi.spyOn(CachedStorage.prototype,
//!   "published")`. `published()` cannot fail; a hook that panics is what upstream's throw is, which the writer takes
//!   as an adoption failure. It exists only with the `test-hooks` feature, which pi-durable's own tests turn on.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use async_trait::async_trait;
use chord::context::Context;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::AbortReason;

use crate::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, EntryId, EntryQuery, EntryRecord,
    HeadMarker, Page, Seq, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId,
    SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord, TaskState, TaskStatus,
};

type AnyTaskRecord = TaskRecord;

#[cfg(feature = "test-hooks")]
type PublishedSpies = parking_lot::Mutex<HashMap<std::thread::ThreadId, Box<dyn FnMut() + Send>>>;

#[cfg(feature = "test-hooks")]
static PUBLISHED_SPY: std::sync::LazyLock<PublishedSpies> =
    std::sync::LazyLock::new(Default::default);

#[cfg(feature = "test-hooks")]
/// Rust only, for tests (`vi.spyOn(CachedStorage.prototype, "published")`): run `hook` at the start of every
/// [`CachedStorage::published`] of the Sessions this thread opened until it is replaced or cleared with `None`. A
/// Session publishes on its core thread, which knows the thread that opened it (`core_thread::opener_thread`), so a
/// test's hook reaches only its own Sessions.
#[doc(hidden)]
pub fn spy_published(hook: Option<Box<dyn FnMut() + Send>>) {
    let thread = std::thread::current().id();
    match hook {
        Some(hook) => PUBLISHED_SPY.lock().insert(thread, hook),
        None => PUBLISHED_SPY.lock().remove(&thread),
    };
}

/// Records kept per table, for tests that bound memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheSizes {
    pub conversations: usize,
    pub tasks: usize,
    pub live_tasks: usize,
    pub awaited: usize,
    pub waits: usize,
    pub submissions: usize,
}

/// How many waits name a task, and its ended record once it ended.
struct Awaited {
    count: usize,
    record: Option<AnyTaskRecord>,
}

/// What a task waited on, and whether it left the wait.
struct Wait {
    on: Vec<TaskId>,
    left: bool,
}

/// The reads of one record in flight, and how many published commits wrote it since the first began.
struct Reads {
    count: usize,
    version: u64,
}

struct Tables {
    conversations: Lru<ConversationId, ConversationRecord>,
    /// Live (non-terminal) task records, until their task ends.
    live_tasks: HashMap<TaskId, AnyTaskRecord>,
    /// Tasks some task waits on, or waited on until its wait ended and it has not moved on since: how many such waits
    /// name each, and its ended record once it ended.
    awaited: HashMap<TaskId, Awaited>,
    /// Per task that waits, or left its wait and has not changed since: what it waited on, and whether it left.
    waits: HashMap<TaskId, Wait>,
    // Ended task records carry inputs and outcomes, such as a tool call's arguments, so fewer are kept.
    tasks: Lru<TaskId, AnyTaskRecord>,
    submissions: Lru<SubmissionId, SubmissionRecord>,
    /// Per record with a read in flight: the reads, and how many published commits wrote it since the first began.
    reads: HashMap<u64, Reads>,
}

/// Storage that serves hot record reads from memory: conversations, tasks, and written submissions, each table bounded
/// by a count, the least recently used record leaving first, except live tasks, which are kept until they end, and the
/// ended tasks a task waits on, kept until it moved on from its wait: a task's record is read again at each of its
/// state changes, a waiter reads the outcomes of what it waited on once it resumes (`runtime.outcomes()`), and both
/// are bounded by live work, which the scheduler keeps in memory too. Without that, a burst of more tasks than the
/// count would make each of those reads a Storage read on the line. Every commit goes through it, and one process owns
/// a Storage, so it applies each batch as it is published and never goes stale: `commit()`'s batches when the Session
/// publishes them (`published()`), not at their durability receipts. A read result is kept only when no commit
/// published since the read started wrote its record, as the read may not observe that commit; versions are kept only
/// for records with a read in flight. Entries, scans, and documents pass through: the Session keeps documents and the
/// newest entry per conversation itself, and context ranges hold the entries a run reads.
///
/// Not for a read-only Session: another process writes its Storage.
pub struct CachedStorage {
    storage: Arc<dyn Storage>,
    tables: Mutex<Tables>,
}

impl CachedStorage {
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            tables: Mutex::new(Tables {
                conversations: Lru::new(4096),
                live_tasks: HashMap::new(),
                awaited: HashMap::new(),
                waits: HashMap::new(),
                tasks: Lru::new(256),
                submissions: Lru::new(256),
                reads: HashMap::new(),
            }),
        }
    }

    /// Apply a batch `commit()` stored, when the Session publishes it.
    pub fn published(&self, writes: &[StorageWrite]) {
        #[cfg(feature = "test-hooks")]
        crate::session::core_thread::run_spy(&PUBLISHED_SPY, |hook| hook());
        let mut tables = self.tables.lock();
        for write in writes {
            match write {
                StorageWrite::Conversation { value } => {
                    tables.wrote(value.id.0);
                    tables.conversations.set(value.id, value.clone());
                }
                StorageWrite::Task { value } => {
                    tables.wrote(value.id.0);
                    tables.follow_wait(value);
                    tables.keep_task((**value).clone());
                }
                StorageWrite::Submission { value } => {
                    tables.wrote(value.id.0);
                    tables.submissions.set(value.id, value.clone());
                }
                _ => {}
            }
        }
    }

    /// Records kept per table, for tests that bound memory.
    pub fn sizes(&self) -> CacheSizes {
        let tables = self.tables.lock();
        CacheSizes {
            conversations: tables.conversations.size(),
            tasks: tables.tasks.size(),
            live_tasks: tables.live_tasks.len(),
            awaited: tables.awaited.len(),
            waits: tables.waits.len(),
            submissions: tables.submissions.size(),
        }
    }

    /// Resolve with a read's result; keep a found record unless a commit published since wrote it.
    async fn keep<T, Fut>(
        &self,
        id: u64,
        read: Fut,
        keep: impl FnOnce(&mut Tables, T),
    ) -> Result<Option<T>, AbortReason>
    where
        T: Clone,
        Fut: Future<Output = Result<Option<T>, AbortReason>>,
    {
        let version = {
            let mut tables = self.tables.lock();
            let reads = tables.reads.entry(id).or_insert(Reads {
                count: 0,
                version: 0,
            });
            reads.count += 1;
            reads.version
        };
        let value = read.await;
        let mut tables = self.tables.lock();
        let current = {
            let reads = tables
                .reads
                .get_mut(&id)
                .expect("a read in flight keeps its entry");
            reads.count -= 1;
            let current = reads.version;
            if reads.count == 0 {
                tables.reads.remove(&id);
            }
            current
        };
        let Some(value) = value? else {
            return Ok(None);
        };
        if current == version {
            keep(&mut tables, value.clone());
        }
        Ok(Some(value))
    }

    /// Records with a read in flight, for tests that bound memory.
    pub fn reads_in_flight(&self) -> usize {
        self.tables.lock().reads.len()
    }
}

impl Tables {
    /// Keep a task record: a live one until its task ends, an ended one in the bounded table.
    fn keep_task(&mut self, record: AnyTaskRecord) {
        if record.state.status() == TaskStatus::Terminal {
            self.live_tasks.remove(&record.id);
            if let Some(awaited) = self.awaited.get_mut(&record.id) {
                awaited.record = Some(record);
            } else {
                self.tasks.set(record.id, record);
            }
            return;
        }
        self.tasks.delete(&record.id);
        self.live_tasks.insert(record.id, record);
    }

    /// Follow a task's waits from its written record: a wait holds the ended records of its `on` until the task, after
    /// leaving the wait, changes again (or ends), as the phase that resumes reads their outcomes before its next
    /// commit.
    fn follow_wait(&mut self, record: &AnyTaskRecord) {
        if let TaskState::Waiting { on, .. } = &record.state {
            if let Some(wait) = self.waits.remove(&record.id) {
                self.release(&wait.on);
            }
            self.waits.insert(
                record.id,
                Wait {
                    on: on.clone(),
                    left: false,
                },
            );
            for id in on {
                let awaited = match self.awaited.get_mut(id) {
                    Some(awaited) => awaited,
                    None => {
                        // One that ended already moves over from the bounded table.
                        let ended = self.tasks.take(id);
                        self.awaited.entry(*id).or_insert(Awaited {
                            count: 0,
                            record: ended,
                        })
                    }
                };
                awaited.count += 1;
            }
            return;
        }
        let Some(wait) = self.waits.get_mut(&record.id) else {
            return;
        };
        if !wait.left && record.state.status() != TaskStatus::Terminal {
            wait.left = true;
            return;
        }
        let wait = self
            .waits
            .remove(&record.id)
            .expect("the wait was just found");
        self.release(&wait.on);
    }

    /// A wait on `on` is over: what no other wait names goes back to the bounded table.
    fn release(&mut self, on: &[TaskId]) {
        for id in on {
            let awaited = self
                .awaited
                .get_mut(id)
                .expect("a wait's tasks are awaited");
            awaited.count -= 1;
            if awaited.count > 0 {
                continue;
            }
            let awaited = self.awaited.remove(id).expect("just found");
            if let Some(record) = awaited.record {
                self.tasks.set(*id, record);
            }
        }
    }

    /// A published commit wrote record `id`: a read of it in flight may have missed that.
    fn wrote(&mut self, id: u64) {
        if let Some(reads) = self.reads.get_mut(&id) {
            reads.version += 1;
        }
    }
}

#[async_trait]
impl Storage for CachedStorage {
    /// Pass the batches through; the Session applies each one with `published()` when it publishes it.
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.storage.commit(batches, receive, context).await
    }

    /// The backend's own scope for a publication (`Storage.publishing`).
    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        context: &Context,
    ) -> Result<(), AbortReason> {
        scope_of(self.storage.as_ref(), publish, context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.storage.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        if let Some(cached) = self.tables.lock().conversations.get(&id) {
            return Ok(Some(cached.clone()));
        }
        self.keep(
            id.0,
            self.storage.conversation(id, context),
            |tables, record| tables.conversations.set(id, record),
        )
        .await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.storage
            .scan_conversations(query, limit, cursor, context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.storage.entry(id, context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.storage.entry_in(conversation_id, id, context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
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
        self.storage
            .scan_entries(query, limit, cursor, context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> Result<Option<AnyTaskRecord>, AbortReason> {
        let cached = {
            let mut tables = self.tables.lock();
            if let Some(record) = tables.live_tasks.get(&id) {
                Some(record.clone())
            } else if let Some(record) = tables
                .awaited
                .get(&id)
                .and_then(|awaited| awaited.record.as_ref())
            {
                Some(record.clone())
            } else {
                tables.tasks.get(&id).cloned()
            }
        };
        if let Some(cached) = cached {
            return Ok(Some(cached));
        }
        self.keep(id.0, self.storage.task(id, context), |tables, record| {
            tables.keep_task(record)
        })
        .await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<AnyTaskRecord, Cursor>, AbortReason> {
        self.storage.scan_tasks(query, limit, cursor, context).await
    }

    /// Cached as written only: this process writes every submission it settles, and a read one is usually settled.
    async fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        let cached = self.tables.lock().submissions.get(&id).cloned();
        match cached {
            Some(cached) => Ok(Some(cached)),
            None => self.storage.submission(id, context).await,
        }
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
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
        self.storage.find_document(address, at, context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.storage.document(id, at, context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.storage
            .scan_documents(query, limit, cursor, context)
            .await
    }

    async fn close(&self, context: &Context) -> Result<(), AbortReason> {
        self.storage.close(context).await
    }
}

/// Run `publish` in `storage`'s publication scope (`Storage.publishing`), for a wrapper to expose as its own; a
/// storage without a scope of its own runs it directly.
pub fn scope_of(
    storage: &dyn Storage,
    publish: Box<dyn FnOnce() + Send>,
    context: &Context,
) -> Result<(), AbortReason> {
    storage.publishing(publish, context)
}

/// A map bounded to `capacity` entries that drops the least recently used one.
struct Lru<K, V> {
    map: IndexMap<K, V>,
    capacity: usize,
}

impl<K: Hash + Eq, V> Lru<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            map: IndexMap::new(),
            capacity,
        }
    }

    fn get(&mut self, key: &K) -> Option<&V> {
        let index = self.map.get_index_of(key)?;
        let last = self.map.len() - 1;
        self.map.move_index(index, last);
        self.map.get_index(last).map(|(_, value)| value)
    }

    fn size(&self) -> usize {
        self.map.len()
    }

    fn delete(&mut self, key: &K) {
        self.map.shift_remove(key);
    }

    /// `get` then `delete` without touching the order of the others, as upstream's pair of calls does.
    fn take(&mut self, key: &K) -> Option<V> {
        self.map.shift_remove(key)
    }

    fn set(&mut self, key: K, value: V) {
        self.map.shift_remove(&key);
        self.map.insert(key, value);
        if self.map.len() > self.capacity {
            self.map.shift_remove_index(0);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::types::{JoinPolicy, TaskOutcome};
    use chord::context::BACKGROUND_CONTEXT;
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    /// A Storage for unit tests: records it was given, read counts, and documents to scan.
    #[derive(Default)]
    pub(crate) struct FakeStorage {
        pub conversations: Mutex<HashMap<ConversationId, ConversationRecord>>,
        pub tasks: Mutex<HashMap<TaskId, TaskRecord>>,
        pub entries: Mutex<HashMap<EntryId, StoredEntry>>,
        pub documents: Mutex<Vec<DocumentRecord>>,
        pub reads: AtomicUsize,
        pub next_id: AtomicU64,
    }

    #[async_trait]
    impl Storage for FakeStorage {
        async fn commit(
            &self,
            batches: &[Vec<StorageWrite>],
            receive: &mut (dyn FnMut(usize, Seq) + Send),
            _context: &Context,
        ) -> Result<CommitResult, AbortReason> {
            for index in 0..batches.len() {
                receive(index, Seq(index as u64 + 1));
            }
            Ok(CommitResult::Stored {
                stored: batches.len(),
            })
        }

        async fn mint_id(&self) -> Result<u64, AbortReason> {
            Ok(1000 + self.next_id.fetch_add(1, Ordering::SeqCst))
        }

        async fn conversation(
            &self,
            id: ConversationId,
            _context: &Context,
        ) -> Result<Option<ConversationRecord>, AbortReason> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(self.conversations.lock().get(&id).cloned())
        }

        async fn scan_conversations(
            &self,
            _query: &ConversationQuery,
            _limit: usize,
            _cursor: Option<&Cursor>,
            _context: &Context,
        ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
            Ok(Page {
                items: Vec::new(),
                next: None,
            })
        }

        async fn entry(
            &self,
            id: EntryId,
            _context: &Context,
        ) -> Result<Option<StoredEntry>, AbortReason> {
            Ok(self.entries.lock().get(&id).cloned())
        }

        async fn entry_in(
            &self,
            _conversation_id: ConversationId,
            id: EntryId,
            _context: &Context,
        ) -> Result<Option<StoredEntry>, AbortReason> {
            Ok(self.entries.lock().get(&id).cloned())
        }

        async fn find_latest_head_marker(
            &self,
            _conversation_id: ConversationId,
            _at_or_before_entry_id: Option<EntryId>,
            _context: &Context,
        ) -> Result<Option<HeadMarker>, AbortReason> {
            Ok(None)
        }

        async fn scan_entries(
            &self,
            _query: &EntryQuery,
            _limit: usize,
            _cursor: Option<&Cursor>,
            _context: &Context,
        ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
            Ok(Page {
                items: Vec::new(),
                next: None,
            })
        }

        async fn task(
            &self,
            id: TaskId,
            _context: &Context,
        ) -> Result<Option<TaskRecord>, AbortReason> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.tasks.lock().get(&id).cloned())
        }

        async fn scan_tasks(
            &self,
            _query: &TaskQuery,
            _limit: usize,
            _cursor: Option<&Cursor>,
            _context: &Context,
        ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
            Ok(Page {
                items: Vec::new(),
                next: None,
            })
        }

        async fn submission(
            &self,
            _id: SubmissionId,
            _context: &Context,
        ) -> Result<Option<SubmissionRecord>, AbortReason> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }

        async fn scan_submissions(
            &self,
            _query: &SubmissionQuery,
            _limit: usize,
            _cursor: Option<&Cursor>,
            _context: &Context,
        ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
            Ok(Page {
                items: Vec::new(),
                next: None,
            })
        }

        async fn submission_by_request(
            &self,
            _conversation_id: ConversationId,
            _request_id: &str,
            _context: &Context,
        ) -> Result<Option<SubmissionRecord>, AbortReason> {
            Ok(None)
        }

        async fn find_document(
            &self,
            _address: &DocumentAddress,
            _at: DocumentPoint,
            _context: &Context,
        ) -> Result<Option<DocumentRecord>, AbortReason> {
            Ok(None)
        }

        async fn document(
            &self,
            _id: DocumentId,
            _at: DocumentPoint,
            _context: &Context,
        ) -> Result<Option<StoredDocument>, AbortReason> {
            Ok(None)
        }

        async fn scan_documents(
            &self,
            query: &DocumentQuery,
            _limit: usize,
            _cursor: Option<&Cursor>,
            _context: &Context,
        ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
            let items = self
                .documents
                .lock()
                .iter()
                .filter(|record| record.scope == query.scope)
                .cloned()
                .collect();
            Ok(Page { items, next: None })
        }

        async fn close(&self, _context: &Context) -> Result<(), AbortReason> {
            Ok(())
        }
    }

    pub(crate) fn task(id: u64, state: TaskState) -> TaskRecord {
        TaskRecord {
            trace: None,
            links: None,
            id: TaskId(id),
            conversation_id: ConversationId(1),
            kind: "work".to_owned(),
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

    fn running() -> TaskState {
        TaskState::Running {
            checkpoint: json!({}),
            wake: None,
        }
    }

    fn terminal() -> TaskState {
        TaskState::Terminal {
            outcome: TaskOutcome::Completed { result: json!(1) },
        }
    }

    fn waiting(on: &[u64]) -> TaskState {
        TaskState::Waiting {
            checkpoint: json!({}),
            on: on.iter().copied().map(TaskId).collect(),
            policy: JoinPolicy::AllSettled,
        }
    }

    fn task_write(id: u64, state: TaskState) -> StorageWrite {
        StorageWrite::Task {
            value: Box::new(task(id, state)),
        }
    }

    #[tokio::test]
    async fn reads_a_conversation_once_and_follows_commits() {
        let storage = Arc::new(FakeStorage::default());
        storage.conversations.lock().insert(
            ConversationId(1),
            ConversationRecord {
                id: ConversationId(1),
                parent: None,
                owner: None,
            },
        );
        let cached = CachedStorage::new(storage.clone());
        let context = BACKGROUND_CONTEXT.clone();
        assert!(
            cached
                .conversation(ConversationId(1), &context)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            cached
                .conversation(ConversationId(1), &context)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(storage.reads.load(Ordering::SeqCst), 1);
        assert_eq!(cached.reads_in_flight(), 0);
        cached.published(&[StorageWrite::Conversation {
            value: ConversationRecord {
                id: ConversationId(2),
                parent: None,
                owner: None,
            },
        }]);
        assert!(
            cached
                .conversation(ConversationId(2), &context)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(storage.reads.load(Ordering::SeqCst), 1);
        assert_eq!(cached.sizes().conversations, 2);
    }

    #[tokio::test]
    async fn keeps_no_read_that_a_published_commit_wrote_meanwhile() {
        let storage = Arc::new(FakeStorage::default());
        storage.conversations.lock().insert(
            ConversationId(1),
            ConversationRecord {
                id: ConversationId(1),
                parent: None,
                owner: None,
            },
        );
        let cached = Arc::new(CachedStorage::new(storage.clone()));
        let context = BACKGROUND_CONTEXT.clone();
        // The fake's conversation read yields once: the publication lands while it is in flight.
        let read = {
            let cached = cached.clone();
            let context = context.clone();
            tokio::spawn(async move { cached.conversation(ConversationId(1), &context).await })
        };
        tokio::task::yield_now().await;
        assert_eq!(cached.reads_in_flight(), 1);
        let owner = Some(crate::types::ConversationOwner {
            conversation_id: ConversationId(5),
            task_id: TaskId(6),
        });
        cached.published(&[StorageWrite::Conversation {
            value: ConversationRecord {
                id: ConversationId(1),
                parent: None,
                owner,
            },
        }]);
        // The read returns what Storage had when it ran, and the cache keeps the published record.
        let read = read.await.unwrap().unwrap().unwrap();
        assert_eq!(read.owner, None);
        assert_eq!(cached.reads_in_flight(), 0);
        let kept = cached
            .conversation(ConversationId(1), &context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(kept.owner, owner);
        assert_eq!(storage.reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn keeps_live_tasks_until_they_end_and_awaited_ones_until_the_waiter_moves_on() {
        let storage = Arc::new(FakeStorage::default());
        let cached = CachedStorage::new(storage.clone());
        let context = BACKGROUND_CONTEXT.clone();
        cached.published(&[task_write(1, running()), task_write(2, running())]);
        assert_eq!(cached.sizes().live_tasks, 2);
        cached.published(&[task_write(1, waiting(&[2]))]);
        cached.published(&[task_write(2, terminal())]);
        let sizes = cached.sizes();
        assert_eq!(
            (sizes.live_tasks, sizes.awaited, sizes.waits, sizes.tasks),
            (1, 1, 1, 0)
        );
        // Woken, then running: the wait is left; the next change releases the awaited record.
        cached.published(&[task_write(1, running())]);
        assert_eq!(cached.sizes().awaited, 1);
        assert!(cached.task(TaskId(2), &context).await.unwrap().is_some());
        cached.published(&[task_write(1, terminal())]);
        let sizes = cached.sizes();
        assert_eq!(
            (sizes.live_tasks, sizes.awaited, sizes.waits, sizes.tasks),
            (0, 0, 0, 2)
        );
        assert_eq!(storage.reads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn bounds_ended_tasks() {
        let storage = Arc::new(FakeStorage::default());
        let cached = CachedStorage::new(storage);
        for id in 1..=300 {
            cached.published(&[task_write(id, terminal())]);
        }
        assert_eq!(cached.sizes().tasks, 256);
    }
}
