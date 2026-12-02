//! Port of packages/durable/src/storage/memory.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `clone` and `freeze` are Rust ownership: reads return owned copies, and a prepared commit's writes sit behind an
//!   `Arc<[StorageWrite]>` that nothing can change. Document values are Chord's persistent [`Json`], whose clones share
//!   their immutable containers.
//! - The state, the next ID, the next seq and the closed flag sit behind one mutex, so `MemoryStorage` is `Sync`.
//!   JavaScript runs `prepareCommit()` and `apply()` back to back with nothing in between, so no commit can change
//!   the state between one batch's check and its write. Rust takes a second mutex, `commit_lock`, for the whole of
//!   `commit()` and `close()`, so concurrent commits on a multi-threaded runtime run one after the other. A prepared
//!   commit whose `apply` runs after another commit applied fails with [`MemoryStorageError`] instead of writing a
//!   duplicate seq; upstream applies it unchecked.
//! - Plain `new Error(message)` throws are [`MemoryStorageError`], whose `cause` is upstream's `{ cause }`.
//! - Index keys are typed: `scopeKey` is the [`DocumentScope`] and `addressKey` the [`DocumentAddress`], where upstream
//!   joins the same parts with `JSON.stringify`.
//! - ID bounds are `i64` with `i64::MIN` and `i64::MAX` for upstream's infinities, because a cursor may hold any safe
//!   integer.
//! - `documentDeltaBatches` checks every revision after the base before Chord replays them, instead of throwing in the
//!   middle of the replay. Both throw the same error for the same stored revisions unless the ops themselves fail too.
//! - `PreparedMemoryCommit.apply` is a boxed closure that returns a `Result`, so a caller can replace it, as upstream's
//!   tests do through a subclass. Overriding `prepareCommit` in a subclass is [`MemoryStorage::with_prepare_override`].
//! - `page()` of an empty first page with more items (a `limit` of 0) fails with the `TypeError` JavaScript throws
//!   for `items.at(-1)!.id`.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chord::context::Context;
use chord::delta::{Op, apply_immutable_batches};
use chord::json::TypeError;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::AbortReason;

use crate::errors::StorageRequestError;
use crate::ids::seq_from_number;
use crate::storage::scan::{ScanStart, next_cursor, safe_integer, scan_start};
use crate::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentContent, DocumentCreate, DocumentHistory, DocumentId, DocumentPoint, DocumentQuery,
    DocumentRecord, DocumentScope, EntryId, EntryQuery, EntryRecord, HeadMarker, Id, Page,
    ScanOrder, Seq, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId,
    SubmissionQuery, SubmissionRecord, SubmissionStatus, TaskId, TaskQuery, TaskRecord, TaskStatus,
};

/// `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// What upstream throws as `new Error(message)`, with its `cause` when it has one.
#[derive(Clone)]
pub struct MemoryStorageError {
    pub message: String,
    pub cause: Option<AbortReason>,
}

impl MemoryStorageError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            cause: None,
        }
    }

    pub fn with_cause(message: impl Into<String>, cause: AbortReason) -> Self {
        Self {
            message: message.into(),
            cause: Some(cause),
        }
    }
}

impl fmt::Debug for MemoryStorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryStorageError")
            .field("message", &self.message)
            .field("cause", &self.cause)
            .finish()
    }
}

impl fmt::Display for MemoryStorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for MemoryStorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_ref()
            .and_then(AbortReason::as_error)
            .map(|error| error as &(dyn std::error::Error + 'static))
    }
}

fn error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(MemoryStorageError::new(message))
}

fn request_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(StorageRequestError::new(message))
}

type StoredTask = TaskRecord;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableName {
    Conversation,
    Entry,
    Task,
    Submission,
    Document,
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Conversation => "conversation",
            Self::Entry => "entry",
            Self::Task => "task",
            Self::Submission => "submission",
            Self::Document => "document",
        })
    }
}

/// `DocumentContent & { readonly seq: Seq }`.
#[derive(Debug, Clone)]
struct DocumentRevision {
    content: DocumentContent,
    seq: Seq,
}

#[derive(Debug, Clone)]
struct StoredDocumentState {
    record: DocumentRecord,
    revisions: Vec<DocumentRevision>,
}

#[derive(Debug, Clone, Default)]
struct DocumentAction {
    create: Option<DocumentCreate>,
    content: Option<DocumentContent>,
    retire: bool,
}

/// The delta batches after the base at `start`, each checked to continue the base's `version`.
fn document_delta_batches(
    id: DocumentId,
    version: u32,
    revisions: &[&DocumentRevision],
    start: usize,
) -> Result<Vec<Arc<[Op]>>, AbortReason> {
    let mut batches = Vec::with_capacity(revisions.len().saturating_sub(start));
    for revision in &revisions[start..] {
        match &revision.content {
            DocumentContent::Delta {
                version: delta_version,
                ops,
            } if *delta_version == version => {
                batches.push(Arc::from(ops.as_slice()));
            }
            _ => {
                return Err(error(format!(
                    "Document {id} crosses a stored version boundary without a base"
                )));
            }
        }
    }
    Ok(batches)
}

#[derive(Debug, Clone, Default)]
struct DocumentAddressIndex {
    ids: Vec<DocumentId>,
    current_id: Option<DocumentId>,
}

#[derive(Debug, Default)]
struct State {
    record_types: HashMap<u64, TableName>,
    conversations: HashMap<ConversationId, ConversationRecord>,
    conversation_ids: Vec<ConversationId>,
    conversation_ids_by_owner_conversation: HashMap<ConversationId, Vec<ConversationId>>,
    conversation_ids_by_owner_task: HashMap<TaskId, Vec<ConversationId>>,
    entries: HashMap<EntryId, EntryRecord>,
    entry_ids: HashMap<ConversationId, Vec<EntryId>>,
    head_entry_ids: HashMap<ConversationId, Vec<EntryId>>,
    entry_commit_seqs: HashMap<EntryId, Seq>,
    tasks: HashMap<TaskId, StoredTask>,
    task_ids: Vec<TaskId>,
    task_ids_by_status: HashMap<TaskStatus, Vec<TaskId>>,
    submissions: HashMap<SubmissionId, SubmissionRecord>,
    submission_ids: Vec<SubmissionId>,
    submission_ids_by_status: HashMap<SubmissionStatus, Vec<SubmissionId>>,
    submission_ids_by_request: HashMap<ConversationId, HashMap<String, SubmissionId>>,
    documents: HashMap<DocumentId, StoredDocumentState>,
    document_addresses: HashMap<DocumentAddress, DocumentAddressIndex>,
    document_ids_by_scope: HashMap<DocumentScope, Vec<DocumentId>>,
}

fn id_number<I: Id>(id: I) -> i64 {
    id.get() as i64
}

fn cursor_id(cursor: Option<&Cursor>) -> Result<Option<i64>, AbortReason> {
    let Some(after) = cursor.and_then(|cursor| cursor.get("after")) else {
        return Ok(None);
    };
    match safe_integer(after) {
        Some(after) => Ok(Some(after)),
        None => Err(request_error("Invalid storage cursor")),
    }
}

fn lower_bound<I: Id>(ids: &[I], target: i64) -> usize {
    ids.partition_point(|id| id_number(*id) < target)
}

fn upper_bound<I: Id>(ids: &[I], target: i64) -> usize {
    ids.partition_point(|id| id_number(*id) <= target)
}

fn insert_sorted<I: Id>(ids: &mut Vec<I>, id: I) {
    if ids.last().is_none_or(|last| *last < id) {
        ids.push(id);
    } else {
        let index = lower_bound(ids, id_number(id));
        ids.insert(index, id);
    }
}

fn remove_sorted<I: Id>(ids: &mut Vec<I>, id: I) {
    let index = lower_bound(ids, id_number(id));
    if ids.get(index) == Some(&id) {
        ids.remove(index);
    }
}

fn insert_map_id<K: std::hash::Hash + Eq, I: Id>(index: &mut HashMap<K, Vec<I>>, key: K, id: I) {
    insert_sorted(index.entry(key).or_default(), id);
}

fn scope_key(scope: &DocumentScope) -> DocumentScope {
    *scope
}

fn address_key(address: &DocumentAddress) -> DocumentAddress {
    DocumentAddress {
        kind: address.kind.clone(),
        scope: scope_key(&address.scope),
        key: address.key.clone(),
    }
}

fn record_address_key(kind: &str, scope: &DocumentScope, key: &Option<String>) -> DocumentAddress {
    address_key(&DocumentAddress {
        kind: kind.to_owned(),
        scope: *scope,
        key: key.clone(),
    })
}

fn is_alive_at(record: &DocumentRecord, at: DocumentPoint) -> bool {
    match at {
        DocumentPoint::Current => record.retired_at.is_none(),
        DocumentPoint::Seq(at) => {
            record.created_at <= at && record.retired_at.is_none_or(|retired_at| at < retired_at)
        }
    }
}

fn is_current_only(record: &DocumentRecord) -> bool {
    !matches!(record.scope, DocumentScope::Conversation { .. })
        || record.history == Some(DocumentHistory::Latest)
}

fn table_containing(state: &State, id: u64) -> Option<TableName> {
    state.record_types.get(&id).copied()
}

trait HasId {
    type Id: Id;
    fn record_id(&self) -> Self::Id;
}

impl HasId for ConversationRecord {
    type Id = ConversationId;
    fn record_id(&self) -> ConversationId {
        self.id
    }
}

impl HasId for EntryRecord {
    type Id = EntryId;
    fn record_id(&self) -> EntryId {
        self.id
    }
}

impl HasId for StoredTask {
    type Id = TaskId;
    fn record_id(&self) -> TaskId {
        self.id
    }
}

impl HasId for SubmissionRecord {
    type Id = SubmissionId;
    fn record_id(&self) -> SubmissionId {
        self.id
    }
}

impl HasId for DocumentRecord {
    type Id = DocumentId;
    fn record_id(&self) -> DocumentId {
        self.id
    }
}

fn page<T: HasId + Clone>(
    values: Vec<&T>,
    limit: usize,
    order: ScanOrder,
) -> Result<Page<T, Cursor>, AbortReason> {
    let more = values.len() > limit;
    let items: Vec<T> = values.into_iter().take(limit).cloned().collect();
    if !more {
        return Ok(Page { items, next: None });
    }
    let Some(last) = items.last() else {
        return Err(AbortReason::error(TypeError {
            message: "Cannot read properties of undefined (reading 'id')".to_owned(),
        }));
    };
    let next = next_cursor(last.record_id(), order);
    Ok(Page {
        items,
        next: Some(next),
    })
}

/// Indexes of sorted `ids` in scan order, after the cursor's ID when there is one.
fn scan_indexes<I: Id>(ids: &[I], start: ScanStart) -> Box<dyn Iterator<Item = usize>> {
    match start.order {
        ScanOrder::Ascending => {
            let first = start.after.map_or(0, |after| upper_bound(ids, after));
            Box::new(first..ids.len())
        }
        ScanOrder::Descending => {
            let end = start
                .after
                .map_or(ids.len(), |after| lower_bound(ids, after));
            Box::new((0..end).rev())
        }
    }
}

/// A fully validated, detached state mutation whose application performs no fallible preparation.
pub struct PreparedMemoryCommit<'a> {
    pub seq: Seq,
    /// Detached writes for persistence; nothing can change them.
    pub writes: Arc<[StorageWrite]>,
    /// Applies the commit once; later calls return its seq again.
    pub apply: Box<dyn FnMut() -> Result<Seq, AbortReason> + Send + 'a>,
}

impl fmt::Debug for PreparedMemoryCommit<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedMemoryCommit")
            .field("seq", &self.seq)
            .field("writes", &self.writes)
            .finish_non_exhaustive()
    }
}

/// What a subclass's override of `prepareCommit()` does with the commit `super.prepareCommit()` prepared.
pub type PrepareOverride =
    Box<dyn for<'a> Fn(PreparedMemoryCommit<'a>) -> PreparedMemoryCommit<'a> + Send + Sync>;

struct Inner {
    state: State,
    next_id: u64,
    next_seq: u64,
    closed: bool,
}

/// Detached in-memory reference implementation of `Storage`.
///
/// Reads and retained writes are cloned intentionally to match the ownership boundary
/// of serialization-backed stores. This is backend conformance, not validation.
pub struct MemoryStorage {
    inner: Mutex<Inner>,
    /// Held for the whole of `commit()` and `close()`, so each batch's `prepare_commit` and `apply` see no other
    /// commit in between, as in single-threaded JavaScript.
    commit_lock: Mutex<()>,
    prepare_override: Option<PrepareOverride>,
}

impl Default for MemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for MemoryStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryStorage").finish_non_exhaustive()
    }
}

impl MemoryStorage {
    pub fn new() -> Self {
        let mut state = State::default();
        for status in [
            TaskStatus::Pending,
            TaskStatus::Running,
            TaskStatus::Waiting,
            TaskStatus::Sleeping,
            TaskStatus::Completing,
            TaskStatus::Terminal,
        ] {
            state.task_ids_by_status.insert(status, Vec::new());
        }
        for status in [
            SubmissionStatus::Queued,
            SubmissionStatus::Placed,
            SubmissionStatus::Done,
            SubmissionStatus::Unanswered,
        ] {
            state.submission_ids_by_status.insert(status, Vec::new());
        }
        Self {
            inner: Mutex::new(Inner {
                state,
                next_id: 2,
                next_seq: 1,
                closed: false,
            }),
            commit_lock: Mutex::new(()),
            prepare_override: None,
        }
    }

    /// A storage whose `prepare_commit` passes what it prepared through `prepare_override`, as a subclass overriding
    /// `prepareCommit()` and calling `super.prepareCommit()` does upstream.
    pub fn with_prepare_override(prepare_override: PrepareOverride) -> Self {
        Self {
            prepare_override: Some(prepare_override),
            ..Self::new()
        }
    }

    /// Validate and detach one commit without changing observable state.
    pub fn prepare_commit(
        &self,
        writes: &[StorageWrite],
        seq: Option<Seq>,
    ) -> Result<PreparedMemoryCommit<'_>, AbortReason> {
        let prepared = self.prepare_own_commit(writes, seq)?;
        Ok(match &self.prepare_override {
            Some(prepare_override) => prepare_override(prepared),
            None => prepared,
        })
    }

    fn prepare_own_commit(
        &self,
        writes: &[StorageWrite],
        seq: Option<Seq>,
    ) -> Result<PreparedMemoryCommit<'_>, AbortReason> {
        let inner = self.inner.lock();
        assert_open(&inner)?;
        let seq = seq.unwrap_or_else(|| seq_from_number(inner.next_seq));
        if seq.0 > MAX_SAFE_INTEGER || seq.0 < inner.next_seq {
            return Err(error(format!(
                "Commit sequence {seq} does not strictly increase"
            )));
        }
        let detached_writes: Arc<[StorageWrite]> =
            resolve_document_copies(&inner.state, writes.to_vec())?.into();
        check_global_ids(&inner.state, &detached_writes)?;
        let document_actions = prepare_document_actions(&detached_writes)?;
        check_document_actions(&inner.state, &document_actions)?;
        // Every apply raises `next_seq`, so an unchanged `next_seq` means the checks above still hold.
        let prepared_next_seq = inner.next_seq;
        drop(inner);
        let mut applied = false;
        let writes = Arc::clone(&detached_writes);
        Ok(PreparedMemoryCommit {
            seq,
            writes: detached_writes,
            apply: Box::new(move || {
                if !applied {
                    let mut inner = self.inner.lock();
                    if inner.next_seq != prepared_next_seq {
                        return Err(error(format!(
                            "Commit {seq} was prepared before another commit applied"
                        )));
                    }
                    applied = true;
                    apply_prepared_commit(&mut inner, &writes, &document_actions, seq)?;
                }
                Ok(seq)
            }),
        })
    }

    fn with_open<T>(
        &self,
        read: impl FnOnce(&State) -> Result<T, AbortReason>,
    ) -> Result<T, AbortReason> {
        let inner = self.inner.lock();
        assert_open(&inner)?;
        read(&inner.state)
    }
}

fn resolve_document_copies(
    state: &State,
    writes: Vec<StorageWrite>,
) -> Result<Vec<StorageWrite>, AbortReason> {
    if !writes
        .iter()
        .any(|write| matches!(write, StorageWrite::DocumentCopy { .. }))
    {
        return Ok(writes);
    }
    let mut changed_document_ids = std::collections::HashSet::new();
    for write in &writes {
        match write {
            StorageWrite::DocumentCreate { record, .. }
            | StorageWrite::DocumentCopy { record, .. } => {
                changed_document_ids.insert(record.id);
            }
            StorageWrite::DocumentChange { id, .. } | StorageWrite::DocumentRetire { id } => {
                changed_document_ids.insert(*id);
            }
            _ => {}
        }
    }
    writes
        .into_iter()
        .map(|write| {
            let StorageWrite::DocumentCopy { record, source } = write else {
                return Ok(write);
            };
            let resolve = || -> Result<StoredDocument, AbortReason> {
                if changed_document_ids.contains(&source.id) {
                    return Err(error(format!(
                        "Fork source document {} is changed in the copy batch",
                        source.id
                    )));
                }
                let Some(stored) = materialize_document(state, source.id, source.at)? else {
                    return Err(error(format!(
                        "Fork source document {} cannot be read",
                        source.id
                    )));
                };
                if !matches!(stored.record.scope, DocumentScope::Conversation { .. })
                    || !matches!(record.scope, DocumentScope::Conversation { .. })
                    || stored.record.kind != record.kind
                    || stored.record.key != record.key
                    || stored.record.history != record.history
                    || stored.record.fork != record.fork
                {
                    return Err(error(format!(
                        "Fork source document {} does not match the copied record",
                        source.id
                    )));
                }
                Ok(stored)
            };
            match resolve() {
                Ok(stored) => Ok(StorageWrite::DocumentCreate {
                    record,
                    content: DocumentContent::Base {
                        version: stored.version,
                        value: stored.value,
                    },
                }),
                Err(cause) => Err(AbortReason::error(MemoryStorageError::with_cause(
                    format!("Document copy {} was rejected", record.id),
                    cause,
                ))),
            }
        })
        .collect()
}

fn apply_prepared_commit(
    inner: &mut Inner,
    prepared: &[StorageWrite],
    document_actions: &IndexMap<DocumentId, DocumentAction>,
    seq: Seq,
) -> Result<Seq, AbortReason> {
    let state = &mut inner.state;
    for write in prepared {
        match write {
            StorageWrite::Conversation { value } => {
                state
                    .record_types
                    .insert(value.id.get(), TableName::Conversation);
                state.conversations.insert(value.id, value.clone());
                insert_sorted(&mut state.conversation_ids, value.id);
                if let Some(owner) = value.owner {
                    insert_map_id(
                        &mut state.conversation_ids_by_owner_conversation,
                        owner.conversation_id,
                        value.id,
                    );
                    insert_map_id(
                        &mut state.conversation_ids_by_owner_task,
                        owner.task_id,
                        value.id,
                    );
                }
                inner.next_id = inner.next_id.max(value.id.get() + 1);
            }
            StorageWrite::Entry { value } => {
                state.record_types.insert(value.id.get(), TableName::Entry);
                state.entries.insert(value.id, value.clone());
                state.entry_commit_seqs.insert(value.id, seq);
                insert_sorted(
                    state.entry_ids.entry(value.conversation_id).or_default(),
                    value.id,
                );
                if value.head.is_some() {
                    insert_sorted(
                        state
                            .head_entry_ids
                            .entry(value.conversation_id)
                            .or_default(),
                        value.id,
                    );
                }
                inner.next_id = inner.next_id.max(value.id.get() + 1);
            }
            StorageWrite::Task { value } => {
                state.record_types.insert(value.id.get(), TableName::Task);
                let status = value.state.status();
                match state.tasks.get(&value.id) {
                    None => {
                        insert_sorted(&mut state.task_ids, value.id);
                        insert_sorted(
                            state.task_ids_by_status.entry(status).or_default(),
                            value.id,
                        );
                    }
                    Some(previous) if previous.state.status() != status => {
                        let previous_status = previous.state.status();
                        remove_sorted(
                            state.task_ids_by_status.entry(previous_status).or_default(),
                            value.id,
                        );
                        insert_sorted(
                            state.task_ids_by_status.entry(status).or_default(),
                            value.id,
                        );
                    }
                    Some(_) => {}
                }
                state.tasks.insert(value.id, (**value).clone());
                inner.next_id = inner.next_id.max(value.id.get() + 1);
            }
            StorageWrite::Submission { value } => {
                state
                    .record_types
                    .insert(value.id.get(), TableName::Submission);
                let previous = state.submissions.get(&value.id).cloned();
                match &previous {
                    None => {
                        insert_sorted(&mut state.submission_ids, value.id);
                        insert_sorted(
                            state
                                .submission_ids_by_status
                                .entry(value.status)
                                .or_default(),
                            value.id,
                        );
                    }
                    Some(previous) if previous.status != value.status => {
                        remove_sorted(
                            state
                                .submission_ids_by_status
                                .entry(previous.status)
                                .or_default(),
                            value.id,
                        );
                        insert_sorted(
                            state
                                .submission_ids_by_status
                                .entry(value.status)
                                .or_default(),
                            value.id,
                        );
                    }
                    Some(_) => {}
                }
                if let Some(previous) = &previous
                    && let Some(previous_request_id) = &previous.request_id
                    && let Some(previous_requests) = state
                        .submission_ids_by_request
                        .get_mut(&previous.conversation_id)
                    && previous_requests.get(previous_request_id) == Some(&value.id)
                {
                    previous_requests.remove(previous_request_id);
                    if previous_requests.is_empty() {
                        state
                            .submission_ids_by_request
                            .remove(&previous.conversation_id);
                    }
                }
                state.submissions.insert(value.id, value.clone());
                if let Some(request_id) = &value.request_id {
                    state
                        .submission_ids_by_request
                        .entry(value.conversation_id)
                        .or_default()
                        .insert(request_id.clone(), value.id);
                }
                inner.next_id = inner.next_id.max(value.id.get() + 1);
            }
            StorageWrite::DocumentCopy { .. } => {
                return Err(error("Prepared document copy was not resolved"));
            }
            StorageWrite::DocumentCreate { .. }
            | StorageWrite::DocumentChange { .. }
            | StorageWrite::DocumentRetire { .. } => {}
        }
    }

    apply_document_actions(inner, document_actions, seq);
    inner.next_seq = seq.0 + 1;
    Ok(seq)
}

fn assert_open(inner: &Inner) -> Result<(), AbortReason> {
    if inner.closed {
        return Err(error("MemoryStorage is closed"));
    }
    Ok(())
}

#[async_trait]
impl Storage for MemoryStorage {
    /// Apply `batches` one by one, each checked against the state the earlier ones left (`prepare_commit()`, which only
    /// checks and detaches, so a batch it refuses changed nothing); stops at the first one refused. Memory is durable at
    /// once; the receipts follow the last batch.
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        _context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let _commit = self.commit_lock.lock();
        assert_open(&self.inner.lock())?;
        let mut seqs: Vec<Seq> = Vec::new();
        let mut refused: Option<AbortReason> = None;
        let mut failed: Option<AbortReason> = None;
        for writes in batches {
            let mut prepared = match self.prepare_commit(writes, None) {
                Ok(prepared) => prepared,
                Err(error) => {
                    refused = Some(error);
                    break;
                }
            };
            match (prepared.apply)() {
                Ok(seq) => seqs.push(seq),
                Err(error) => {
                    failed = Some(error);
                    break;
                }
            }
        }
        // Also when a batch's apply throws: the batches applied before it are stored, and their receipts stand.
        for (index, seq) in seqs.iter().enumerate() {
            receive(index, *seq);
        }
        if let Some(failed) = failed {
            return Err(failed);
        }
        Ok(match refused {
            None => CommitResult::Stored { stored: seqs.len() },
            Some(refused) => CommitResult::Refused {
                stored: seqs.len(),
                refused,
            },
        })
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        let mut inner = self.inner.lock();
        assert_open(&inner)?;
        if inner.next_id > MAX_SAFE_INTEGER {
            return Err(error("ID space is exhausted"));
        }
        let id = inner.next_id;
        inner.next_id += 1;
        Ok(id)
    }

    async fn conversation(
        &self,
        id: ConversationId,
        _context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.with_open(|state| Ok(state.conversations.get(&id).cloned()))
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.with_open(|state| {
            let ids: &[ConversationId] = if let Some(owner_task_id) = query.owner_task_id {
                state
                    .conversation_ids_by_owner_task
                    .get(&owner_task_id)
                    .map_or(&[], Vec::as_slice)
            } else if let Some(owner_conversation_id) = query.owner_conversation_id {
                state
                    .conversation_ids_by_owner_conversation
                    .get(&owner_conversation_id)
                    .map_or(&[], Vec::as_slice)
            } else {
                &state.conversation_ids
            };
            let start = scan_start(query.order, cursor, ScanOrder::Ascending)
                .map_err(AbortReason::error)?;
            let mut values: Vec<&ConversationRecord> = Vec::new();
            for index in scan_indexes(ids, start) {
                if values.len() > limit {
                    break;
                }
                let value = &state.conversations[&ids[index]];
                if let Some(owner_conversation_id) = query.owner_conversation_id
                    && value.owner.map(|owner| owner.conversation_id) != Some(owner_conversation_id)
                {
                    continue;
                }
                values.push(value);
            }
            page(values, limit, start.order)
        })
    }

    async fn entry(
        &self,
        id: EntryId,
        _context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.with_open(|state| {
            let Some(entry) = state.entries.get(&id) else {
                return Ok(None);
            };
            Ok(Some(StoredEntry {
                entry: entry.clone(),
                commit_seq: state.entry_commit_seqs[&id],
            }))
        })
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        _context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.with_open(|state| {
            let Some(entry) =
                visible_entries(state, conversation_id, id_number(id), id_number(id), 1)?
                    .into_iter()
                    .next()
            else {
                return Ok(None);
            };
            Ok(Some(StoredEntry {
                entry: entry.clone(),
                commit_seq: state.entry_commit_seqs[&id],
            }))
        })
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        _context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.with_open(|state| {
            if !state.conversations.contains_key(&conversation_id) {
                return Err(request_error(format!(
                    "Unknown conversation: {conversation_id}"
                )));
            }
            let mut current_id = conversation_id;
            let mut upper_entry_id = at_or_before_entry_id.map_or(i64::MAX, id_number);
            loop {
                let ids = state
                    .head_entry_ids
                    .get(&current_id)
                    .map_or(&[][..], Vec::as_slice);
                let index = upper_bound(ids, upper_entry_id);
                if index > 0 {
                    return Ok(Some(state.entries[&ids[index - 1]].clone()));
                }
                let conversation = &state.conversations[&current_id];
                let Some(parent) = conversation.parent else {
                    return Ok(None);
                };
                upper_entry_id = upper_entry_id.min(id_number(parent.at));
                current_id = parent.conversation_id;
            }
        })
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.with_open(|state| {
            let ScanStart { order, after } = scan_start(query.order, cursor, ScanOrder::Descending)
                .map_err(AbortReason::error)?;
            // The cursor narrows the bound on the side the scan moves away from.
            let mut min_entry_id = query.min_entry_id.map(id_number);
            let mut max_entry_id = query.max_entry_id.map(id_number);
            if let Some(after) = after {
                match order {
                    ScanOrder::Descending => {
                        max_entry_id = Some(max_entry_id.unwrap_or(after).min(after - 1));
                    }
                    ScanOrder::Ascending => {
                        min_entry_id = Some(min_entry_id.unwrap_or(after).max(after + 1));
                    }
                }
            }
            let min_entry_id = min_entry_id.unwrap_or(i64::MIN);
            let max_entry_id = max_entry_id.unwrap_or(i64::MAX);
            let take = limit.saturating_add(1);
            let visible = match order {
                ScanOrder::Descending => visible_entries(
                    state,
                    query.conversation_id,
                    min_entry_id,
                    max_entry_id,
                    take,
                )?,
                ScanOrder::Ascending => visible_entries_ascending(
                    state,
                    query.conversation_id,
                    min_entry_id,
                    max_entry_id,
                    take,
                )?,
            };
            page(visible, limit, order)
        })
    }

    async fn task(
        &self,
        id: TaskId,
        _context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.with_open(|state| Ok(state.tasks.get(&id).cloned()))
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.with_open(|state| {
            let start = scan_start(query.order, cursor, ScanOrder::Ascending)
                .map_err(AbortReason::error)?;
            let ids: &[TaskId] = match query.status {
                None => &state.task_ids,
                Some(status) => state
                    .task_ids_by_status
                    .get(&status)
                    .map_or(&[], Vec::as_slice),
            };
            let mut values: Vec<&StoredTask> = Vec::new();
            for index in scan_indexes(ids, start) {
                if values.len() > limit {
                    break;
                }
                let value = &state.tasks[&ids[index]];
                if query
                    .conversation_id
                    .is_some_and(|conversation_id| value.conversation_id != conversation_id)
                {
                    continue;
                }
                if query.kind.as_ref().is_some_and(|kind| value.kind != *kind) {
                    continue;
                }
                if query
                    .abort_requested
                    .is_some_and(|abort_requested| value.abort_requested != abort_requested)
                {
                    continue;
                }
                if query
                    .background
                    .is_some_and(|background| value.background != background)
                {
                    continue;
                }
                values.push(value);
            }
            page(values, limit, start.order)
        })
    }

    async fn submission(
        &self,
        id: SubmissionId,
        _context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.with_open(|state| Ok(state.submissions.get(&id).cloned()))
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.with_open(|state| {
            let start = scan_start(query.order, cursor, ScanOrder::Ascending)
                .map_err(AbortReason::error)?;
            let ids: &[SubmissionId] = match query.status {
                None => &state.submission_ids,
                Some(status) => state
                    .submission_ids_by_status
                    .get(&status)
                    .map_or(&[], Vec::as_slice),
            };
            let mut values: Vec<&SubmissionRecord> = Vec::new();
            for index in scan_indexes(ids, start) {
                if values.len() > limit {
                    break;
                }
                let value = &state.submissions[&ids[index]];
                if query
                    .conversation_id
                    .is_some_and(|conversation_id| value.conversation_id != conversation_id)
                {
                    continue;
                }
                values.push(value);
            }
            page(values, limit, start.order)
        })
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        _context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.with_open(|state| {
            let Some(id) = state
                .submission_ids_by_request
                .get(&conversation_id)
                .and_then(|requests| requests.get(request_id))
            else {
                return Ok(None);
            };
            Ok(Some(state.submissions[id].clone()))
        })
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        _context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.with_open(|state| {
            let index = state.document_addresses.get(&address_key(address));
            if at == DocumentPoint::Current {
                return Ok(index
                    .and_then(|index| index.current_id)
                    .map(|current_id| state.documents[&current_id].record.clone()));
            }
            for id in index.map_or(&[][..], |index| index.ids.as_slice()) {
                let record = &state.documents[id].record;
                if is_alive_at(record, at) {
                    return Ok(Some(record.clone()));
                }
            }
            Ok(None)
        })
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        _context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.with_open(|state| materialize_document(state, id, at))
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.with_open(|state| {
            let ids = state
                .document_ids_by_scope
                .get(&scope_key(&query.scope))
                .map_or(&[][..], Vec::as_slice);
            let after = cursor_id(cursor)?;
            let start = after.map_or(0, |after| upper_bound(ids, after));
            let mut values: Vec<&DocumentRecord> = Vec::new();
            for id in &ids[start..] {
                if values.len() > limit {
                    break;
                }
                let record = &state.documents[id].record;
                if query.kind.as_ref().is_some_and(|kind| record.kind != *kind) {
                    continue;
                }
                if is_alive_at(record, query.at) {
                    values.push(record);
                }
            }
            page(values, limit, ScanOrder::Ascending)
        })
    }

    async fn close(&self, _context: &Context) -> Result<(), AbortReason> {
        let _commit = self.commit_lock.lock();
        self.inner.lock().closed = true;
        Ok(())
    }
}

fn materialize_document(
    state: &State,
    id: DocumentId,
    at: DocumentPoint,
) -> Result<Option<StoredDocument>, AbortReason> {
    let Some(stored) = state.documents.get(&id) else {
        return Ok(None);
    };
    if at != DocumentPoint::Current && is_current_only(&stored.record) {
        return Err(request_error(format!(
            "Document {id} does not retain historical content"
        )));
    }
    if !is_alive_at(&stored.record, at) {
        return Ok(None);
    }
    let revisions: Vec<&DocumentRevision> = match at {
        DocumentPoint::Current => stored.revisions.iter().collect(),
        DocumentPoint::Seq(at) => stored
            .revisions
            .iter()
            .filter(|revision| revision.seq <= at)
            .collect(),
    };
    let base_index = revisions
        .iter()
        .rposition(|revision| matches!(revision.content, DocumentContent::Base { .. }));
    let Some(base_index) = base_index else {
        return Err(error(format!("Document {id} is missing a required base")));
    };
    let DocumentContent::Base { version, value } = &revisions[base_index].content else {
        return Err(error(format!("Document {id} is missing a required base")));
    };
    let batches = document_delta_batches(id, *version, &revisions, base_index + 1)?;
    let value = apply_immutable_batches(value, batches).map_err(AbortReason::error)?;
    Ok(Some(StoredDocument {
        record: stored.record.clone(),
        version: *version,
        value,
        deltas_since_base: revisions.len() - base_index - 1,
    }))
}

/// Visible entries newest first, at most `limit` of them: the conversation's own, then each fork parent's at or below
/// its cutoff.
fn visible_entries(
    state: &State,
    conversation_id: ConversationId,
    min_entry_id: i64,
    max_entry_id: i64,
    limit: usize,
) -> Result<Vec<&EntryRecord>, AbortReason> {
    if !state.conversations.contains_key(&conversation_id) {
        return Err(request_error(format!(
            "Unknown conversation: {conversation_id}"
        )));
    }
    let mut visible = Vec::new();
    let mut current_id = conversation_id;
    let mut upper_entry_id = max_entry_id;
    loop {
        let ids = state
            .entry_ids
            .get(&current_id)
            .map_or(&[][..], Vec::as_slice);
        for id in ids[..upper_bound(ids, upper_entry_id)].iter().rev() {
            if id_number(*id) < min_entry_id {
                break;
            }
            if visible.len() == limit {
                return Ok(visible);
            }
            visible.push(&state.entries[id]);
        }
        let conversation = &state.conversations[&current_id];
        let Some(parent) = conversation.parent else {
            break;
        };
        upper_entry_id = upper_entry_id.min(id_number(parent.at));
        if upper_entry_id < min_entry_id {
            break;
        }
        current_id = parent.conversation_id;
    }
    Ok(visible)
}

/// Visible entries oldest first, at most `limit` of them: the fork chain's segments from the root conversation
/// forward.
fn visible_entries_ascending(
    state: &State,
    conversation_id: ConversationId,
    min_entry_id: i64,
    max_entry_id: i64,
    limit: usize,
) -> Result<Vec<&EntryRecord>, AbortReason> {
    if !state.conversations.contains_key(&conversation_id) {
        return Err(request_error(format!(
            "Unknown conversation: {conversation_id}"
        )));
    }
    let mut segments: Vec<(ConversationId, i64)> = Vec::new();
    let mut current_id = conversation_id;
    let mut upper_entry_id = max_entry_id;
    loop {
        segments.push((current_id, upper_entry_id));
        let conversation = &state.conversations[&current_id];
        let Some(parent) = conversation.parent else {
            break;
        };
        upper_entry_id = upper_entry_id.min(id_number(parent.at));
        if upper_entry_id < min_entry_id {
            break;
        }
        current_id = parent.conversation_id;
    }
    let mut visible = Vec::new();
    for (segment_id, upper) in segments.into_iter().rev() {
        let ids = state
            .entry_ids
            .get(&segment_id)
            .map_or(&[][..], Vec::as_slice);
        for id in &ids[lower_bound(ids, min_entry_id)..] {
            if id_number(*id) > upper {
                break;
            }
            if visible.len() == limit {
                return Ok(visible);
            }
            visible.push(&state.entries[id]);
        }
    }
    Ok(visible)
}

fn check_global_ids(state: &State, writes: &[StorageWrite]) -> Result<(), AbortReason> {
    let mut claimed: HashMap<u64, TableName> = HashMap::new();
    for write in writes {
        let (table, id) = match write {
            StorageWrite::DocumentChange { .. } | StorageWrite::DocumentRetire { .. } => continue,
            StorageWrite::DocumentCreate { record, .. }
            | StorageWrite::DocumentCopy { record, .. } => (TableName::Document, record.id.get()),
            StorageWrite::Conversation { value } => (TableName::Conversation, value.id.get()),
            StorageWrite::Entry { value } => (TableName::Entry, value.id.get()),
            StorageWrite::Task { value } => (TableName::Task, value.id.get()),
            StorageWrite::Submission { value } => (TableName::Submission, value.id.get()),
        };
        let existing = table_containing(state, id);
        let earlier = claimed.get(&id).copied();
        if matches!(
            table,
            TableName::Conversation | TableName::Entry | TableName::Document
        ) {
            if let Some(existing) = existing {
                return Err(error(format!("ID {id} already belongs to {existing}")));
            }
            if earlier.is_some() {
                return Err(error(format!("ID {id} is written more than once")));
            }
        } else {
            if let Some(existing) = existing
                && existing != table
            {
                return Err(error(format!("ID {id} already belongs to {existing}")));
            }
            if earlier.is_some_and(|earlier| earlier != table) {
                return Err(error(format!("ID {id} is written as two record types")));
            }
        }
        claimed.insert(id, table);
    }
    Ok(())
}

fn prepare_document_actions(
    writes: &[StorageWrite],
) -> Result<IndexMap<DocumentId, DocumentAction>, AbortReason> {
    let mut actions: IndexMap<DocumentId, DocumentAction> = IndexMap::new();
    for write in writes {
        let id = match write {
            StorageWrite::DocumentCreate { record, .. } => record.id,
            StorageWrite::DocumentChange { id, .. } | StorageWrite::DocumentRetire { id } => *id,
            _ => continue,
        };
        let action = actions.entry(id).or_default();
        match write {
            StorageWrite::DocumentCreate { record, content } => {
                if action.create.is_some() || action.content.is_some() {
                    return Err(error(format!(
                        "Document {id} has more than one content command"
                    )));
                }
                action.create = Some(record.clone());
                action.content = Some(content.clone());
            }
            StorageWrite::DocumentChange { content, .. } => {
                if action.content.is_some() {
                    return Err(error(format!(
                        "Document {id} has more than one content command"
                    )));
                }
                action.content = Some(content.clone());
            }
            StorageWrite::DocumentRetire { .. } => {
                if action.retire {
                    return Err(error(format!("Document {id} is retired more than once")));
                }
                action.retire = true;
            }
            _ => {}
        }
    }
    Ok(actions)
}

fn check_document_actions(
    state: &State,
    actions: &IndexMap<DocumentId, DocumentAction>,
) -> Result<(), AbortReason> {
    let mut live_counts: HashMap<DocumentAddress, i64> = HashMap::new();
    for (id, action) in actions {
        let existing = state.documents.get(id);
        if action.create.is_none() && existing.is_none() {
            return Err(error(format!("Unknown document: {id}")));
        }
        if action.create.is_some() && existing.is_some() {
            return Err(error(format!("Document {id} already exists")));
        }
        if existing.is_some_and(|existing| existing.record.retired_at.is_some()) {
            return Err(error(format!("Document {id} is retired")));
        }
        let previous = existing.and_then(|existing| existing.revisions.last());
        if let Some(DocumentContent::Delta { version, .. }) = &action.content {
            let Some(previous) = previous else {
                return Err(error(format!("Document {id} delta has no base")));
            };
            if previous.content.version() != *version {
                return Err(error(format!(
                    "Document {id} version transition requires a base"
                )));
            }
        }

        let key = match (&action.create, existing) {
            (Some(create), _) => record_address_key(&create.kind, &create.scope, &create.key),
            (None, Some(existing)) => record_address_key(
                &existing.record.kind,
                &existing.record.scope,
                &existing.record.key,
            ),
            (None, None) => unreachable!("an unknown document without a create was refused above"),
        };
        let current_id = state
            .document_addresses
            .get(&key)
            .and_then(|address| address.current_id);
        let mut live = live_counts
            .get(&key)
            .copied()
            .unwrap_or(if current_id.is_none() { 0 } else { 1 });
        if action.retire && current_id == Some(*id) {
            live -= 1;
        }
        if action.create.is_some() && !action.retire {
            live += 1;
        }
        live_counts.insert(key, live);
    }

    for live in live_counts.values() {
        if *live > 1 {
            return Err(error("Document address already has a current incarnation"));
        }
    }
    Ok(())
}

fn apply_document_actions(
    inner: &mut Inner,
    actions: &IndexMap<DocumentId, DocumentAction>,
    seq: Seq,
) {
    let state = &mut inner.state;
    for (id, action) in actions {
        let id = *id;
        if let Some(create) = &action.create {
            let mut record = create.clone().stamp(seq);
            if action.retire {
                record.retired_at = Some(seq);
            }
            let content = action
                .content
                .clone()
                .unwrap_or_else(|| unreachable!("a document create always has content"));
            let key = record_address_key(&record.kind, &record.scope, &record.key);
            let scope = scope_key(&record.scope);
            state.record_types.insert(id.get(), TableName::Document);
            state.documents.insert(
                id,
                StoredDocumentState {
                    record,
                    revisions: vec![DocumentRevision { content, seq }],
                },
            );

            insert_sorted(
                &mut state.document_addresses.entry(key).or_default().ids,
                id,
            );
            insert_sorted(state.document_ids_by_scope.entry(scope).or_default(), id);
            inner.next_id = inner.next_id.max(id.get() + 1);
        } else if let Some(content) = &action.content {
            let Some(stored) = state.documents.get_mut(&id) else {
                continue;
            };
            let revision = DocumentRevision {
                content: content.clone(),
                seq,
            };
            if matches!(revision.content, DocumentContent::Base { .. })
                && is_current_only(&stored.record)
            {
                stored.revisions = vec![revision];
            } else {
                stored.revisions.push(revision);
            }
        }

        let Some(stored) = state.documents.get_mut(&id) else {
            continue;
        };
        if action.retire && action.create.is_none() {
            stored.record.retired_at = Some(seq);
        }
        if action.retire && is_current_only(&stored.record) {
            stored.revisions.clear();
        }
        if action.create.is_some() || action.retire {
            let key = record_address_key(
                &stored.record.kind,
                &stored.record.scope,
                &stored.record.key,
            );
            if let Some(address) = state.document_addresses.get_mut(&key) {
                if action.retire && address.current_id == Some(id) {
                    address.current_id = None;
                }
                if action.create.is_some() && !action.retire {
                    address.current_id = Some(id);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::commit_writes::commit_writes;
    use chord::context::BACKGROUND_CONTEXT;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    fn write(value: serde_json::Value) -> StorageWrite {
        serde_json::from_value(value).expect("the write parses")
    }

    fn writes(values: &[serde_json::Value]) -> Vec<StorageWrite> {
        values.iter().cloned().map(write).collect()
    }

    fn entry(id: u64, conversation_id: u64) -> serde_json::Value {
        json!({ "type": "entry", "value": { "id": id, "conversationId": conversation_id, "kind": "m" } })
    }

    fn task(id: u64, status: &str) -> serde_json::Value {
        let state = match status {
            "terminal" => {
                json!({ "status": "terminal", "outcome": { "status": "completed", "result": null } })
            }
            _ => json!({ "status": status, "checkpoint": {} }),
        };
        json!({ "type": "task", "value": { "id": id, "conversationId": 1, "kind": "x", "version": 1, "input": null,
                "background": false, "abortRequested": false, "state": state } })
    }

    fn ids<T: HasId>(page: &Page<T, Cursor>) -> Vec<u64> {
        page.items
            .iter()
            .map(|item| item.record_id().get())
            .collect()
    }

    async fn commit(
        storage: &MemoryStorage,
        values: &[serde_json::Value],
    ) -> Result<Seq, AbortReason> {
        commit_writes(storage, writes(values), &BACKGROUND_CONTEXT).await
    }

    async fn rooted() -> MemoryStorage {
        let storage = MemoryStorage::new();
        commit(
            &storage,
            &[json!({ "type": "conversation", "value": { "id": 1 } })],
        )
        .await
        .unwrap();
        storage
    }

    #[tokio::test]
    async fn stores_records_and_mints_ids_above_them() {
        let storage = rooted().await;
        assert_eq!(commit(&storage, &[entry(7, 1)]).await.unwrap(), Seq(2));
        assert_eq!(storage.mint_id().await.unwrap(), 8);
        assert_eq!(storage.mint_id().await.unwrap(), 9);
        let stored = storage
            .entry(EntryId(7), &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.commit_seq, Seq(2));
        assert_eq!(stored.entry.kind, "m");
        assert_eq!(
            storage
                .entry(EntryId(8), &BACKGROUND_CONTEXT)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn checks_global_ids() {
        let storage = rooted().await;
        let error = commit(
            &storage,
            &[json!({ "type": "conversation", "value": { "id": 1 } })],
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "ID 1 already belongs to conversation");
        let error = commit(&storage, &[entry(2, 1), entry(2, 1)])
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "ID 2 is written more than once");
        commit(&storage, &[task(3, "pending")]).await.unwrap();
        commit(&storage, &[task(3, "running"), task(3, "pending")])
            .await
            .unwrap();
        let submission = json!({ "type": "submission", "value": { "id": 3, "conversationId": 1, "type": "input",
                                 "status": "queued" } });
        let error = commit(&storage, &[submission]).await.unwrap_err();
        assert_eq!(error.to_string(), "ID 3 already belongs to task");
        let submission = json!({ "type": "submission", "value": { "id": 4, "conversationId": 1, "type": "input",
                                 "status": "queued" } });
        let error = commit(&storage, &[task(4, "pending"), submission])
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "ID 4 is written as two record types");
        assert_eq!(
            storage.task(TaskId(4), &BACKGROUND_CONTEXT).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn stops_at_the_first_refused_batch() {
        let storage = rooted().await;
        let mut receipts = Vec::new();
        let result = storage
            .commit(
                &[
                    writes(&[entry(2, 1)]),
                    writes(&[entry(2, 1)]),
                    writes(&[entry(3, 1)]),
                ],
                &mut |index, seq| receipts.push((index, seq)),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        let CommitResult::Refused { stored, refused } = result else {
            panic!("expected a refusal");
        };
        assert_eq!(stored, 1);
        assert_eq!(refused.to_string(), "ID 2 already belongs to entry");
        assert_eq!(receipts, [(0, Seq(2))]);
        assert_eq!(
            storage
                .entry(EntryId(3), &BACKGROUND_CONTEXT)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn delivers_the_receipts_before_an_apply_that_fails() {
        let fail_at = Arc::new(Mutex::new(None::<Seq>));
        let failing = Arc::clone(&fail_at);
        let storage = MemoryStorage::with_prepare_override(Box::new(move |mut prepared| {
            if Some(prepared.seq) == *failing.lock() {
                prepared.apply = Box::new(|| Err(error("apply failed")));
            }
            prepared
        }));
        let root = commit(
            &storage,
            &[json!({ "type": "conversation", "value": { "id": 1 } })],
        )
        .await
        .unwrap();
        let first = storage.mint_id().await.unwrap();
        let second = storage.mint_id().await.unwrap();
        *fail_at.lock() = Some(Seq(root.0 + 2));
        let mut receipts = Vec::new();
        let error = storage
            .commit(
                &[writes(&[entry(first, 1)]), writes(&[entry(second, 1)])],
                &mut |index, seq| receipts.push((index, seq)),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "apply failed");
        assert_eq!(receipts, [(0, Seq(root.0 + 1))]);
        let stored = storage
            .entry(EntryId(first), &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.commit_seq, Seq(root.0 + 1));
        assert_eq!(
            storage
                .entry(EntryId(second), &BACKGROUND_CONTEXT)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn applies_a_prepared_commit_once() {
        let storage = rooted().await;
        let mut prepared = storage
            .prepare_commit(&writes(&[entry(2, 1)]), None)
            .unwrap();
        assert_eq!(prepared.writes.len(), 1);
        assert_eq!((prepared.apply)().unwrap(), Seq(2));
        assert_eq!((prepared.apply)().unwrap(), Seq(2));
        let error = storage
            .prepare_commit(&writes(&[entry(3, 1)]), Some(Seq(2)))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Commit sequence 2 does not strictly increase"
        );
        let mut prepared = storage
            .prepare_commit(&writes(&[entry(3, 1)]), Some(Seq(10)))
            .unwrap();
        assert_eq!((prepared.apply)().unwrap(), Seq(10));
        assert_eq!(commit(&storage, &[entry(4, 1)]).await.unwrap(), Seq(11));
    }

    #[tokio::test]
    async fn refuses_to_apply_a_prepared_commit_after_another_commit_applied() {
        let storage = rooted().await;
        let mut first = storage
            .prepare_commit(&writes(&[entry(2, 1)]), None)
            .unwrap();
        let mut second = storage
            .prepare_commit(&writes(&[entry(2, 1)]), None)
            .unwrap();
        assert_eq!((second.apply)().unwrap(), Seq(2));
        let error = (first.apply)().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Commit 2 was prepared before another commit applied"
        );
        assert_eq!(commit(&storage, &[entry(3, 1)]).await.unwrap(), Seq(3));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn runs_concurrent_commits_one_after_the_other() {
        let storage = Arc::new(rooted().await);
        let commits = (0..64u64).map(|index| {
            let storage = Arc::clone(&storage);
            tokio::spawn(async move {
                // Every commit writes the same ID 100, so exactly one of them may store it.
                let shared = commit(&storage, &[entry(100, 1)]).await.ok();
                let own = commit(&storage, &[entry(200 + index, 1)]).await.unwrap();
                (shared, own)
            })
        });
        let mut seqs = Vec::new();
        let mut shared_stored = 0;
        for handle in commits.collect::<Vec<_>>() {
            let (shared, own) = handle.await.unwrap();
            if let Some(shared) = shared {
                shared_stored += 1;
                seqs.push(shared);
            }
            seqs.push(own);
        }
        assert_eq!(shared_stored, 1);
        seqs.sort();
        let expected: Vec<Seq> = (2..2 + seqs.len() as u64).map(Seq).collect();
        assert_eq!(seqs, expected);
        let page = storage
            .scan_entries(
                &serde_json::from_value(json!({ "conversationId": 1, "order": "ascending" }))
                    .unwrap(),
                1000,
                None,
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        let mut expected_ids = vec![100];
        expected_ids.extend(200..264);
        assert_eq!(ids(&page), expected_ids);
        let next = Seq(2 + seqs.len() as u64);
        assert_eq!(commit(&storage, &[entry(300, 1)]).await.unwrap(), next);
    }

    #[tokio::test]
    async fn scans_entries_through_forks_in_both_orders() {
        let storage = rooted().await;
        commit(&storage, &[entry(2, 1), entry(3, 1), entry(4, 1)])
            .await
            .unwrap();
        commit(
            &storage,
            &[json!({ "type": "conversation", "value": { "id": 5, "parent": { "conversationId": 1, "at": 3 } } })],
        )
        .await
        .unwrap();
        commit(&storage, &[entry(6, 5), entry(7, 5), entry(8, 1)])
            .await
            .unwrap();

        let context = &BACKGROUND_CONTEXT;
        let query = EntryQuery::new(ConversationId(5));
        let first = storage
            .scan_entries(&query, 2, None, context)
            .await
            .unwrap();
        assert_eq!(ids(&first), [7, 6]);
        let next = first.next.clone().unwrap();
        assert_eq!(
            serde_json::Value::Object(next.clone()),
            json!({ "after": 6, "order": "descending" })
        );
        let rest = storage
            .scan_entries(&query, 10, Some(&next), context)
            .await
            .unwrap();
        assert_eq!(ids(&rest), [3, 2]);
        assert_eq!(rest.next, None);

        let ascending = EntryQuery {
            order: Some(ScanOrder::Ascending),
            ..EntryQuery::new(ConversationId(5))
        };
        let first = storage
            .scan_entries(&ascending, 3, None, context)
            .await
            .unwrap();
        assert_eq!(ids(&first), [2, 3, 6]);
        let rest = storage
            .scan_entries(&ascending, 3, first.next.as_ref(), context)
            .await
            .unwrap();
        assert_eq!(ids(&rest), [7]);

        let bounded = EntryQuery {
            min_entry_id: Some(EntryId(3)),
            max_entry_id: Some(EntryId(6)),
            ..EntryQuery::new(ConversationId(5))
        };
        assert_eq!(
            ids(&storage
                .scan_entries(&bounded, 10, None, context)
                .await
                .unwrap()),
            [6, 3]
        );

        assert!(
            storage
                .entry_in(ConversationId(5), EntryId(3), context)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            storage
                .entry_in(ConversationId(5), EntryId(4), context)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            storage
                .entry_in(ConversationId(5), EntryId(8), context)
                .await
                .unwrap(),
            None
        );
        let error = storage
            .scan_entries(&EntryQuery::new(ConversationId(99)), 1, None, context)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "Unknown conversation: 99");
        assert!(error.downcast_ref::<StorageRequestError>().is_some());
    }

    #[tokio::test]
    async fn finds_the_latest_head_marker_through_forks() {
        let storage = rooted().await;
        let marker = json!({ "type": "entry", "value": { "id": 3, "conversationId": 1, "kind": "c", "head": 2 } });
        commit(&storage, &[entry(2, 1), marker, entry(4, 1)])
            .await
            .unwrap();
        commit(
            &storage,
            &[json!({ "type": "conversation", "value": { "id": 5, "parent": { "conversationId": 1, "at": 2 } } })],
        )
        .await
        .unwrap();
        let context = &BACKGROUND_CONTEXT;
        let found = storage
            .find_latest_head_marker(ConversationId(1), None, context)
            .await
            .unwrap();
        assert_eq!(
            found.map(|entry| (entry.id, entry.head)),
            Some((EntryId(3), Some(EntryId(2))))
        );
        let found = storage
            .find_latest_head_marker(ConversationId(1), Some(EntryId(2)), context)
            .await
            .unwrap();
        assert_eq!(found, None);
        let found = storage
            .find_latest_head_marker(ConversationId(5), None, context)
            .await
            .unwrap();
        assert_eq!(found, None);
    }

    #[tokio::test]
    async fn scans_tasks_and_submissions_by_their_current_status() {
        let storage = rooted().await;
        commit(
            &storage,
            &[task(2, "pending"), task(3, "pending"), task(4, "running")],
        )
        .await
        .unwrap();
        commit(&storage, &[task(2, "terminal")]).await.unwrap();
        let context = &BACKGROUND_CONTEXT;
        let pending = TaskQuery {
            status: Some(TaskStatus::Pending),
            ..TaskQuery::default()
        };
        assert_eq!(
            ids(&storage
                .scan_tasks(&pending, 10, None, context)
                .await
                .unwrap()),
            [3]
        );
        let descending = TaskQuery {
            order: Some(ScanOrder::Descending),
            ..TaskQuery::default()
        };
        let first = storage
            .scan_tasks(&descending, 2, None, context)
            .await
            .unwrap();
        assert_eq!(ids(&first), [4, 3]);
        let rest = storage
            .scan_tasks(&descending, 2, first.next.as_ref(), context)
            .await
            .unwrap();
        assert_eq!(ids(&rest), [2]);
        let ascending = TaskQuery {
            order: Some(ScanOrder::Ascending),
            ..TaskQuery::default()
        };
        let error = storage
            .scan_tasks(&ascending, 2, first.next.as_ref(), context)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "The cursor continues a descending scan; the query asks for ascending"
        );

        let queued = json!({ "type": "submission", "value": { "id": 5, "conversationId": 1, "requestId": "r1",
                             "type": "input", "status": "queued" } });
        commit(&storage, &[queued]).await.unwrap();
        let found = storage
            .submission_by_request(ConversationId(1), "r1", context)
            .await
            .unwrap();
        assert_eq!(found.map(|submission| submission.id), Some(SubmissionId(5)));
        let placed = json!({ "type": "submission", "value": { "id": 5, "conversationId": 1, "type": "input",
                             "status": "placed", "entry": 6 } });
        commit(&storage, &[placed]).await.unwrap();
        assert_eq!(
            storage
                .submission_by_request(ConversationId(1), "r1", context)
                .await
                .unwrap(),
            None
        );
        let by_status = SubmissionQuery {
            status: Some(SubmissionStatus::Placed),
            ..SubmissionQuery::default()
        };
        assert_eq!(
            ids(&storage
                .scan_submissions(&by_status, 10, None, context)
                .await
                .unwrap()),
            [5]
        );
        let by_status = SubmissionQuery {
            status: Some(SubmissionStatus::Queued),
            ..SubmissionQuery::default()
        };
        assert_eq!(
            ids(&storage
                .scan_submissions(&by_status, 10, None, context)
                .await
                .unwrap()),
            Vec::<u64>::new()
        );
    }

    #[tokio::test]
    async fn scans_conversations_by_owner() {
        let storage = rooted().await;
        commit(&storage, &[task(2, "pending")]).await.unwrap();
        let child = |id: u64| json!({ "type": "conversation", "value": { "id": id, "owner": { "conversationId": 1, "taskId": 2 } } });
        commit(
            &storage,
            &[
                child(3),
                child(4),
                json!({ "type": "conversation", "value": { "id": 5 } }),
            ],
        )
        .await
        .unwrap();
        let context = &BACKGROUND_CONTEXT;
        let owned = ConversationQuery {
            owner_task_id: Some(TaskId(2)),
            ..ConversationQuery::default()
        };
        assert_eq!(
            ids(&storage
                .scan_conversations(&owned, 10, None, context)
                .await
                .unwrap()),
            [3, 4]
        );
        let all = storage
            .scan_conversations(&ConversationQuery::default(), 10, None, context)
            .await
            .unwrap();
        assert_eq!(ids(&all), [1, 3, 4, 5]);
    }

    fn document(id: u64, history: &str, value: serde_json::Value) -> serde_json::Value {
        json!({ "type": "document.create",
                "record": { "id": id, "kind": "doc", "scope": { "kind": "conversation", "conversationId": 1 },
                            "history": history, "fork": "current" },
                "content": { "kind": "base", "version": 1, "value": value } })
    }

    fn change(id: u64, version: u32, ops: serde_json::Value) -> serde_json::Value {
        json!({ "type": "document.change", "id": id, "content": { "kind": "delta", "version": version, "ops": ops } })
    }

    #[tokio::test]
    async fn materializes_rewindable_documents_at_each_seq() {
        let storage = rooted().await;
        let created = commit(&storage, &[document(2, "rewindable", json!({ "n": 0 }))])
            .await
            .unwrap();
        let changed = commit(&storage, &[change(2, 1, json!([["s", ["n"], 1]]))])
            .await
            .unwrap();
        commit(&storage, &[change(2, 1, json!([["s", ["n"], 2]]))])
            .await
            .unwrap();
        let context = &BACKGROUND_CONTEXT;
        let current = storage
            .document(DocumentId(2), DocumentPoint::Current, context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.value.to_value(), json!({ "n": 2 }));
        assert_eq!(current.deltas_since_base, 2);
        assert_eq!(current.record.created_at, created);
        let then = storage
            .document(DocumentId(2), DocumentPoint::Seq(changed), context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(then.value.to_value(), json!({ "n": 1 }));
        assert_eq!(then.deltas_since_base, 1);
        let before = storage
            .document(
                DocumentId(2),
                DocumentPoint::Seq(Seq(created.0 - 1)),
                context,
            )
            .await
            .unwrap();
        assert_eq!(before, None);

        let retired = commit(&storage, &[json!({ "type": "document.retire", "id": 2 })])
            .await
            .unwrap();
        assert_eq!(
            storage
                .document(DocumentId(2), DocumentPoint::Current, context)
                .await
                .unwrap(),
            None
        );
        let address = DocumentAddress {
            kind: "doc".to_owned(),
            scope: DocumentScope::Conversation {
                conversation_id: ConversationId(1),
            },
            key: None,
        };
        assert_eq!(
            storage
                .find_document(&address, DocumentPoint::Current, context)
                .await
                .unwrap(),
            None
        );
        let found = storage
            .find_document(&address, DocumentPoint::Seq(changed), context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.retired_at, Some(retired));
        let error = commit(&storage, &[change(2, 1, json!([["s", ["n"], 3]]))])
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "Document 2 is retired");
    }

    #[tokio::test]
    async fn keeps_only_current_content_of_latest_documents() {
        let storage = rooted().await;
        let created = commit(&storage, &[document(2, "latest", json!({ "n": 0 }))])
            .await
            .unwrap();
        let context = &BACKGROUND_CONTEXT;
        let error = storage
            .document(DocumentId(2), DocumentPoint::Seq(created), context)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Document 2 does not retain historical content"
        );
        assert!(error.downcast_ref::<StorageRequestError>().is_some());

        let error = commit(&storage, &[change(2, 2, json!([["s", ["n"], 1]]))])
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Document 2 version transition requires a base"
        );
        let error = commit(&storage, &[document(3, "latest", json!({}))])
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Document address already has a current incarnation"
        );
        commit(
            &storage,
            &[
                json!({ "type": "document.retire", "id": 2 }),
                document(3, "latest", json!({})),
            ],
        )
        .await
        .unwrap();
        let query = DocumentQuery {
            scope: DocumentScope::Conversation {
                conversation_id: ConversationId(1),
            },
            at: DocumentPoint::Current,
            kind: None,
        };
        let page = storage
            .scan_documents(&query, 10, None, context)
            .await
            .unwrap();
        assert_eq!(ids(&page), [3]);
        let query = DocumentQuery {
            at: DocumentPoint::Seq(created),
            ..query
        };
        assert_eq!(
            ids(&storage
                .scan_documents(&query, 10, None, context)
                .await
                .unwrap()),
            [2]
        );
    }

    #[tokio::test]
    async fn resolves_document_copies_from_their_source() {
        let storage = rooted().await;
        commit(&storage, &[document(2, "rewindable", json!({ "n": 0 }))])
            .await
            .unwrap();
        commit(&storage, &[change(2, 1, json!([["s", ["n"], 1]]))])
            .await
            .unwrap();
        commit(
            &storage,
            &[json!({ "type": "conversation", "value": { "id": 3, "parent": { "conversationId": 1, "at": 1 } } })],
        )
        .await
        .unwrap();
        let copy = |source: u64| {
            json!({ "type": "document.copy",
                    "record": { "id": 4, "kind": "doc", "scope": { "kind": "conversation", "conversationId": 3 },
                                "history": "rewindable", "fork": "current" },
                    "source": { "id": source, "at": "current" } })
        };
        let prepared = storage.prepare_commit(&writes(&[copy(2)]), None).unwrap();
        assert_eq!(
            serde_json::to_value(&prepared.writes[0]).unwrap(),
            json!({ "type": "document.create",
                    "record": { "id": 4, "kind": "doc", "scope": { "kind": "conversation", "conversationId": 3 },
                                "history": "rewindable", "fork": "current" },
                    "content": { "kind": "base", "version": 1, "value": { "n": 1 } } })
        );
        drop(prepared);

        let error = commit(&storage, &[copy(9)]).await.unwrap_err();
        assert_eq!(error.to_string(), "Document copy 4 was rejected");
        let cause = error
            .downcast_ref::<MemoryStorageError>()
            .and_then(|error| error.cause.clone());
        assert_eq!(
            cause.map(|cause| cause.to_string()).as_deref(),
            Some("Fork source document 9 cannot be read")
        );
        let error = commit(
            &storage,
            &[copy(2), json!({ "type": "document.retire", "id": 2 })],
        )
        .await
        .unwrap_err();
        let cause = error
            .downcast_ref::<MemoryStorageError>()
            .and_then(|error| error.cause.clone());
        assert_eq!(
            cause.map(|cause| cause.to_string()).as_deref(),
            Some("Fork source document 2 is changed in the copy batch")
        );
        commit(&storage, &[copy(2)]).await.unwrap();
        let copied = storage
            .document(DocumentId(4), DocumentPoint::Current, &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(copied.value.to_value(), json!({ "n": 1 }));
    }

    #[tokio::test]
    async fn fails_every_operation_once_closed() {
        let storage = rooted().await;
        storage.close(&BACKGROUND_CONTEXT).await.unwrap();
        let error = storage.mint_id().await.unwrap_err();
        assert_eq!(error.to_string(), "MemoryStorage is closed");
        let error = storage
            .conversation(ConversationId(1), &BACKGROUND_CONTEXT)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "MemoryStorage is closed");
        let error = commit(&storage, &[entry(2, 1)]).await.unwrap_err();
        assert_eq!(error.to_string(), "MemoryStorage is closed");
    }
}
