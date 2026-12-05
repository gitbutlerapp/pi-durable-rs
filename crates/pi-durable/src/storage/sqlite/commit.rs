//! Port of packages/durable/src/storage/sqlite/commit.ts at upstream 0b251093e.
//!
//! One `SqliteStorage.commit()` call in a few statements whatever its number of batches: the check state of all its
//! batches read up front (`CommitState`), each batch checked in memory against what the batches before it left, and the
//! accepted batches written per table (`PendingWrites`, through `statements.ts`). Over a remote SQLite every statement
//! is a round trip while the write lock is held; a group of commits must not cost one round trip per write.
//!
//! Deviations from upstream:
//! - Plain `new Error(message)` throws are [`SqliteStorageError`], whose `cause` is upstream's `{ cause }`.
//! - Maps keyed by ID are `IndexMap`s, which keep insertion order as JavaScript's `Map` does.
//! - `DocumentAction.copy` is the `DocumentCopySource`; a resolved copy's content is set on the action, as upstream does.

use std::fmt;

use indexmap::IndexMap;
use pi_js::AbortReason;

use crate::session::core_thread::Returned;
use chord::sqlite::{SqliteError, SqliteExecutor, SqliteRow};

use super::rows::{
    Cell, address_columns_key, address_key, address_parts, document_row, encode_json, id_cell,
    is_current_only, parse_json, seq_cell,
};
use super::schema::SqliteTables;
use super::statements::{insert_rows, read_rows, run_for_each};
use crate::types::{
    DocumentContent, DocumentCopySource, DocumentCreate, DocumentId, DocumentRecord, Id, Seq,
    StorageWrite,
};

/// What upstream throws as `new Error(message)`, with its `cause` when it has one.
#[derive(Clone)]
pub struct SqliteStorageError {
    pub message: String,
    pub cause: Option<AbortReason>,
}

impl SqliteStorageError {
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

impl fmt::Debug for SqliteStorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqliteStorageError")
            .field("message", &self.message)
            .field("cause", &self.cause)
            .finish()
    }
}

impl fmt::Display for SqliteStorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SqliteStorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_ref()
            .and_then(AbortReason::as_error)
            .map(|error| error as &(dyn std::error::Error + 'static))
    }
}

pub(crate) fn error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(SqliteStorageError::new(message))
}

/// A database failure as a thrown value.
pub(crate) fn database_error(error: SqliteError) -> AbortReason {
    AbortReason::error(error)
}

/// A stored JSON column that does not parse, as `JSON.parse` throws.
pub(crate) fn parse_error(error: serde_json::Error) -> AbortReason {
    AbortReason::error(error)
}

/// The table a record ID belongs to, as `record_ids` stores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableName {
    Conversation,
    Entry,
    Task,
    Submission,
    Document,
}

impl TableName {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Conversation => "conversation",
            Self::Entry => "entry",
            Self::Task => "task",
            Self::Submission => "submission",
            Self::Document => "document",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "conversation" => Some(Self::Conversation),
            "entry" => Some(Self::Entry),
            "task" => Some(Self::Task),
            "submission" => Some(Self::Submission),
            "document" => Some(Self::Document),
            _ => None,
        }
    }
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What one batch does to one document: its creation or copy, its new content, its retirement.
#[derive(Debug, Clone, Default)]
pub struct DocumentAction {
    pub create: Option<DocumentCreate>,
    pub copy: Option<DocumentCopySource>,
    pub content: Option<DocumentContent>,
    pub retire: bool,
}

/// A record ID a write claims, and its table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    pub id: u64,
    pub table: TableName,
}

/// The record ID a write claims and its table, if it claims one.
pub fn claim_of(write: &StorageWrite) -> Option<Claim> {
    match write {
        StorageWrite::Conversation { value } => Some(Claim {
            id: value.id.get(),
            table: TableName::Conversation,
        }),
        StorageWrite::Entry { value } => Some(Claim {
            id: value.id.get(),
            table: TableName::Entry,
        }),
        StorageWrite::Task { value } => Some(Claim {
            id: value.id.get(),
            table: TableName::Task,
        }),
        StorageWrite::Submission { value } => Some(Claim {
            id: value.id.get(),
            table: TableName::Submission,
        }),
        StorageWrite::DocumentCreate { record, .. } | StorageWrite::DocumentCopy { record, .. } => {
            Some(Claim {
                id: record.id.get(),
                table: TableName::Document,
            })
        }
        StorageWrite::DocumentChange { .. } | StorageWrite::DocumentRetire { .. } => None,
    }
}

/// One batch's writes per document; throws when a document gets two content commands or two retirements.
pub fn prepare_document_actions(
    writes: &[StorageWrite],
) -> Result<IndexMap<DocumentId, DocumentAction>, AbortReason> {
    let mut actions: IndexMap<DocumentId, DocumentAction> = IndexMap::new();
    for write in writes {
        let id = match write {
            StorageWrite::DocumentCreate { record, .. }
            | StorageWrite::DocumentCopy { record, .. } => record.id,
            StorageWrite::DocumentChange { id, .. } | StorageWrite::DocumentRetire { id } => *id,
            _ => continue,
        };
        let action = actions.entry(id).or_default();
        let more_than_one = || error(format!("Document {id} has more than one content command"));
        match write {
            StorageWrite::DocumentCreate { record, content } => {
                if action.create.is_some() || action.content.is_some() || action.copy.is_some() {
                    return Err(more_than_one());
                }
                action.create = Some(record.clone());
                action.content = Some(content.clone());
            }
            StorageWrite::DocumentCopy { record, source } => {
                if action.create.is_some() || action.content.is_some() || action.copy.is_some() {
                    return Err(more_than_one());
                }
                action.create = Some(record.clone());
                action.copy = Some(*source);
            }
            StorageWrite::DocumentChange { content, .. } => {
                if action.content.is_some() || action.copy.is_some() {
                    return Err(more_than_one());
                }
                action.content = Some(content.clone());
            }
            StorageWrite::DocumentRetire { .. } => {
                if action.retire {
                    return Err(error(format!("Document {id} is retired more than once")));
                }
                action.retire = true;
            }
            _ => unreachable!("only document writes reach here"),
        }
    }
    Ok(actions)
}

fn integer(row: &SqliteRow, column: &str) -> Result<i64, AbortReason> {
    row.get(column)
        .and_then(|value| value.as_i64())
        .ok_or_else(|| error(format!("SQLite row has no integer {column}")))
}

fn text<'a>(row: &'a SqliteRow, column: &str) -> Result<&'a str, AbortReason> {
    row.get(column)
        .and_then(|value| value.as_str())
        .ok_or_else(|| error(format!("SQLite row has no text {column}")))
}

fn unsigned(value: i64) -> u64 {
    u64::try_from(value).unwrap_or_default()
}

/// What the checks of one call's batches read: the stored state of every ID, document and address the batches touch,
/// read in a few statements when the call starts, then advanced in memory by each accepted batch.
pub struct CommitState {
    /// The table of each claimed ID; absent: unclaimed.
    record_ids: IndexMap<u64, TableName>,
    /// Each touched document's record; absent: no such document.
    documents: IndexMap<DocumentId, DocumentRecord>,
    /// The version of each delta-changed document's latest revision; absent: no revision.
    versions: IndexMap<DocumentId, u32>,
    /// The current incarnation of each created address (`addressKey`); `None`: none.
    current: IndexMap<String, Option<DocumentId>>,
}

impl CommitState {
    /// Reads the stored state the checks of `batches` need: one statement per kind of state (split only by size).
    pub async fn read(
        executor: &dyn SqliteExecutor,
        tables: &SqliteTables,
        batches: &[Vec<StorageWrite>],
    ) -> Result<Self, AbortReason> {
        let mut ids: indexmap::IndexSet<u64> = indexmap::IndexSet::new();
        let mut document_ids: indexmap::IndexSet<DocumentId> = indexmap::IndexSet::new();
        let mut delta_ids: indexmap::IndexSet<DocumentId> = indexmap::IndexSet::new();
        let mut addresses: IndexMap<String, super::rows::AddressParts> = IndexMap::new();
        for writes in batches {
            for write in writes {
                if let Some(claim) = claim_of(write) {
                    ids.insert(claim.id);
                }
                match write {
                    StorageWrite::DocumentCreate { record, .. }
                    | StorageWrite::DocumentCopy { record, .. } => {
                        document_ids.insert(record.id);
                        addresses.insert(address_key(record), address_parts(record));
                    }
                    StorageWrite::DocumentChange { id, content } => {
                        document_ids.insert(*id);
                        if matches!(content, DocumentContent::Delta { .. }) {
                            delta_ids.insert(*id);
                        }
                    }
                    StorageWrite::DocumentRetire { id } => {
                        document_ids.insert(*id);
                    }
                    _ => {}
                }
            }
        }
        let mut record_ids = IndexMap::new();
        let ids: Vec<u64> = ids.into_iter().collect();
        for row in read_rows(
            executor,
            &format!(
                "SELECT id, record_type FROM {} WHERE id IN (SELECT value FROM json_each(?))",
                tables.record_ids
            ),
            &ids,
        )
        .returned()
        .await
        .map_err(database_error)?
        {
            let record_type = text(&row, "record_type")?;
            let table = TableName::parse(record_type)
                .ok_or_else(|| error(format!("Unknown record type {record_type}")))?;
            record_ids.insert(unsigned(integer(&row, "id")?), table);
        }
        let mut documents = IndexMap::new();
        let document_ids: Vec<DocumentId> = document_ids.into_iter().collect();
        for row in read_rows(
            executor,
            &format!(
                "SELECT record FROM {} WHERE id IN (SELECT value FROM json_each(?))",
                tables.documents
            ),
            &document_ids,
        )
        .returned()
        .await
        .map_err(database_error)?
        {
            let record: DocumentRecord = parse_json(text(&row, "record")?).map_err(parse_error)?;
            documents.insert(record.id, record);
        }
        let mut versions = IndexMap::new();
        let delta_ids: Vec<DocumentId> = delta_ids.into_iter().collect();
        // Driven by the requested IDs: each latest revision is one descending probe of the primary key.
        for row in read_rows(
            executor,
            &format!(
                "SELECT requested.value AS document_id, (
				SELECT version FROM {} WHERE document_id = requested.value ORDER BY seq DESC LIMIT 1
			) AS version FROM json_each(?) AS requested",
                tables.document_revisions
            ),
            &delta_ids,
        )
        .returned()
        .await
        .map_err(database_error)?
        {
            if let Some(version) = row.get("version").and_then(|value| value.as_i64()) {
                versions.insert(
                    DocumentId(unsigned(integer(&row, "document_id")?)),
                    u32::try_from(version).unwrap_or_default(),
                );
            }
        }
        let current = read_current(executor, tables, &addresses)
            .returned()
            .await?;
        Ok(Self {
            record_ids,
            documents,
            versions,
            current,
        })
    }

    /// Durable's own checks of one batch that need no copy source: throws the refusal.
    pub fn check(
        &self,
        writes: &[StorageWrite],
        actions: &IndexMap<DocumentId, DocumentAction>,
    ) -> Result<(), AbortReason> {
        self.check_ids(writes)?;
        self.check_documents(actions)
    }

    /// Advances the state past an accepted batch stored at `seq`, its copies resolved to their content.
    pub fn apply(
        &mut self,
        writes: &[StorageWrite],
        actions: &IndexMap<DocumentId, DocumentAction>,
        seq: Seq,
    ) {
        for write in writes {
            // An accepted batch claims an ID only for its stored table, if it has one (`checkIds`).
            if let Some(claim) = claim_of(write) {
                self.record_ids.insert(claim.id, claim.table);
            }
        }
        for (id, action) in actions {
            if let Some(create) = &action.create {
                let mut record = create.clone().stamp(seq);
                if action.retire {
                    record.retired_at = Some(seq);
                }
                let key = address_key(&record);
                self.documents.insert(*id, record);
                if !action.retire {
                    self.current.insert(key, Some(*id));
                }
            } else if action.retire {
                let mut record = self.documents[id].clone();
                record.retired_at = Some(seq);
                // The batch may have created the address's next incarnation already: only this one leaves.
                let key = address_key(&record);
                self.documents.insert(*id, record);
                if self.current.get(&key) == Some(&Some(*id)) {
                    self.current.insert(key, None);
                }
            }
            // A retired document's versions are never read again: every later action on it is refused first.
            if let Some(content) = &action.content {
                self.versions.insert(*id, content.version());
            }
        }
    }

    /// A document's record as the accepted batches left it.
    pub fn document(&self, id: DocumentId) -> Option<&DocumentRecord> {
        self.documents.get(&id)
    }

    fn check_ids(&self, writes: &[StorageWrite]) -> Result<(), AbortReason> {
        let mut claimed: IndexMap<u64, TableName> = IndexMap::new();
        for write in writes {
            let Some(Claim { id, table }) = claim_of(write) else {
                continue;
            };
            let existing = self.record_ids.get(&id).copied();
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
                if let Some(earlier) = earlier
                    && earlier != table
                {
                    return Err(error(format!("ID {id} is written as two record types")));
                }
            }
            claimed.insert(id, table);
        }
        Ok(())
    }

    fn check_documents(
        &self,
        actions: &IndexMap<DocumentId, DocumentAction>,
    ) -> Result<(), AbortReason> {
        let mut live_counts: IndexMap<String, i64> = IndexMap::new();
        for (id, action) in actions {
            if let Some(copy) = &action.copy
                && actions.contains_key(&copy.id)
            {
                return Err(error(format!(
                    "Document copy {id} source is changed in the copy batch"
                )));
            }
            let existing = self.documents.get(id);
            if action.create.is_none() && existing.is_none() {
                return Err(error(format!("Unknown document: {id}")));
            }
            if action.create.is_some() && existing.is_some() {
                return Err(error(format!("Document {id} already exists")));
            }
            if existing.is_some_and(|existing| existing.retired_at.is_some()) {
                return Err(error(format!("Document {id} is retired")));
            }
            if let Some(DocumentContent::Delta { version, .. }) = &action.content {
                let Some(previous) = self.versions.get(id) else {
                    return Err(error(format!("Document {id} delta has no base")));
                };
                if previous != version {
                    return Err(error(format!(
                        "Document {id} version transition requires a base"
                    )));
                }
            }
            // A plain change keeps its address's live count: only creations and retirements are counted.
            if action.create.is_none() && !action.retire {
                continue;
            }
            let key = match &action.create {
                Some(create) => address_key(create),
                None => address_key(existing.expect("an action without a creation has a record")),
            };
            // Only created addresses were read: an address no batch creates only loses incarnations, never exceeds one.
            let mut live = match live_counts.get(&key) {
                Some(live) => *live,
                None => i64::from(self.current.get(&key).is_some_and(Option::is_some)),
            };
            if action.retire && existing.is_some() {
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
}

/// The current incarnation of each of `addresses`, `None` for one without.
async fn read_current(
    executor: &dyn SqliteExecutor,
    tables: &SqliteTables,
    addresses: &IndexMap<String, super::rows::AddressParts>,
) -> Result<IndexMap<String, Option<DocumentId>>, AbortReason> {
    let mut current = IndexMap::new();
    for key in addresses.keys() {
        current.insert(key.clone(), None);
    }
    let values: Vec<(&str, &str, i64, i64, &str)> = addresses
        .values()
        .map(|part| {
            (
                part.kind.as_str(),
                part.scope_kind,
                part.owner_id,
                part.family,
                part.key_value.as_str(),
            )
        })
        .collect();
    let rows = read_rows(
        executor,
        &format!(
            "SELECT document.id, document.kind, document.scope_kind, document.owner_id, document.family, document.key_value
			FROM json_each(?) AS address JOIN {} AS document
			ON document.kind = json_extract(address.value, '$[0]') AND document.scope_kind = json_extract(address.value, '$[1]')
			AND document.owner_id = json_extract(address.value, '$[2]') AND document.family = json_extract(address.value, '$[3]')
			AND document.key_value = json_extract(address.value, '$[4]')
			WHERE document.retired_at IS NULL",
            tables.documents
        ),
        &values,
    )
    .returned()
    .await
    .map_err(database_error)?;
    for row in rows {
        current.insert(
            address_columns_key(
                text(&row, "kind")?,
                text(&row, "scope_kind")?,
                integer(&row, "owner_id")?,
                integer(&row, "family")?,
                text(&row, "key_value")?,
            ),
            Some(DocumentId(unsigned(integer(&row, "id")?))),
        );
    }
    Ok(current)
}

/// The writes of the accepted batches not yet written, per table, as their net effect: a task or submission written
/// twice is written once, as last written; a current-only document's revisions before its latest base or retirement
/// are dropped (and its stored ones deleted).
#[derive(Default)]
pub struct PendingWrites {
    record_ids: IndexMap<u64, TableName>,
    conversations: Vec<Vec<Cell>>,
    entries: Vec<Vec<Cell>>,
    tasks: IndexMap<u64, Vec<Cell>>,
    submissions: IndexMap<u64, Vec<Cell>>,
    /// Each created or retired document's record.
    documents: IndexMap<DocumentId, DocumentRecord>,
    /// The documents whose stored revisions go.
    cleared: indexmap::IndexSet<DocumentId>,
    /// Each document's new revisions, in seq order.
    revisions: IndexMap<DocumentId, Vec<Vec<Cell>>>,
}

impl PendingWrites {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a batch stored at `seq`, after `state` applied it.
    pub fn add(
        &mut self,
        writes: &[StorageWrite],
        actions: &IndexMap<DocumentId, DocumentAction>,
        seq: Seq,
        state: &CommitState,
    ) {
        for write in writes {
            self.add_write(write, seq);
        }
        for (id, action) in actions {
            let record = state
                .document(*id)
                .expect("an accepted batch's documents are in the state")
                .clone();
            self.add_document(*id, action, seq, record);
        }
    }

    fn add_write(&mut self, write: &StorageWrite, seq: Seq) {
        if let Some(claim) = claim_of(write) {
            self.record_ids.insert(claim.id, claim.table);
        }
        match write {
            StorageWrite::Conversation { value } => self.conversations.push(vec![
                id_cell(value.id),
                value
                    .owner
                    .map_or(Cell::Null, |owner| id_cell(owner.conversation_id)),
                value
                    .owner
                    .map_or(Cell::Null, |owner| id_cell(owner.task_id)),
                Cell::Text(encode_json(value)),
            ]),
            StorageWrite::Entry { value } => self.entries.push(vec![
                id_cell(value.id),
                id_cell(value.conversation_id),
                value.head.map_or(Cell::Null, id_cell),
                seq_cell(seq),
                Cell::Text(encode_json(value)),
            ]),
            StorageWrite::Task { value } => {
                self.tasks.insert(
                    value.id.get(),
                    vec![
                        id_cell(value.id),
                        id_cell(value.conversation_id),
                        Cell::Text(value.kind.clone()),
                        Cell::Text(value.state.status().as_str().to_owned()),
                        Cell::Integer(value.abort_requested.into()),
                        Cell::Integer(value.background.into()),
                        Cell::Text(encode_json(value)),
                    ],
                );
            }
            StorageWrite::Submission { value } => {
                self.submissions.insert(
                    value.id.get(),
                    vec![
                        id_cell(value.id),
                        id_cell(value.conversation_id),
                        value.request_id.clone().into(),
                        Cell::Text(value.status.as_str().to_owned()),
                        Cell::Text(encode_json(value)),
                    ],
                );
            }
            _ => {}
        }
    }

    fn add_document(
        &mut self,
        id: DocumentId,
        action: &DocumentAction,
        seq: Seq,
        record: DocumentRecord,
    ) {
        let current_only = is_current_only(&record);
        if action.create.is_some() || action.retire {
            self.documents.insert(id, record);
        }
        if let Some(content) = &action.content {
            if matches!(content, DocumentContent::Base { .. }) && current_only {
                self.clear(id);
            }
            let (kind, encoded) = match content {
                DocumentContent::Base { value, .. } => ("base", encode_json(value)),
                DocumentContent::Delta { ops, .. } => ("delta", encode_json(ops)),
            };
            self.revisions.entry(id).or_default().push(vec![
                id_cell(id),
                seq_cell(seq),
                Cell::Text(kind.to_owned()),
                Cell::Integer(content.version().into()),
                Cell::Text(encoded),
            ]);
        }
        if action.retire && current_only {
            self.clear(id);
        }
    }

    /// Drops a document's revisions: the pending ones, and the stored ones when written.
    fn clear(&mut self, id: DocumentId) {
        self.cleared.insert(id);
        self.revisions.shift_remove(&id);
    }

    /// Writes everything pending, a few statements per table (`insertRows`), and forgets it.
    pub async fn flush(
        &mut self,
        executor: &dyn SqliteExecutor,
        tables: &SqliteTables,
    ) -> Result<(), SqliteError> {
        let record_ids: Vec<Vec<Cell>> = self
            .record_ids
            .iter()
            .map(|(id, table)| {
                vec![
                    Cell::Integer(i64::try_from(*id).expect("IDs are safe integers")),
                    Cell::Text(table.as_str().to_owned()),
                ]
            })
            .collect();
        insert_rows(
            executor,
            &tables.record_ids,
            &["id", "record_type"],
            &record_ids,
            "ON CONFLICT(id) DO NOTHING",
        )
        .returned()
        .await?;
        insert_rows(
            executor,
            &tables.conversations,
            &["id", "owner_conversation_id", "owner_task_id", "record"],
            &self.conversations,
            "",
        )
        .returned()
        .await?;
        insert_rows(
            executor,
            &tables.entries,
            &["id", "conversation_id", "head", "commit_seq", "record"],
            &self.entries,
            "",
        )
        .returned()
        .await?;
        let tasks: Vec<Vec<Cell>> = self.tasks.values().cloned().collect();
        insert_rows(
            executor,
            &tables.tasks,
            &[
                "id",
                "conversation_id",
                "kind",
                "status",
                "abort_requested",
                "background",
                "record",
            ],
            &tasks,
            "ON CONFLICT(id) DO UPDATE SET conversation_id = excluded.conversation_id, kind = excluded.kind,
				status = excluded.status, abort_requested = excluded.abort_requested,
				background = excluded.background, record = excluded.record",
        )
        .returned()
        .await?;
        let submissions: Vec<Vec<Cell>> = self.submissions.values().cloned().collect();
        insert_rows(
            executor,
            &tables.submissions,
            &["id", "conversation_id", "request_id", "status", "record"],
            &submissions,
            "ON CONFLICT(id) DO UPDATE SET conversation_id = excluded.conversation_id,
				request_id = excluded.request_id, status = excluded.status, record = excluded.record",
        )
        .returned()
        .await?;
        // A created document is inserted, a stored one retired: one upsert writes both.
        let documents: Vec<Vec<Cell>> = self.documents.values().map(document_row).collect();
        insert_rows(
            executor,
            &tables.documents,
            &[
                "id",
                "kind",
                "family",
                "key_value",
                "scope_kind",
                "owner_id",
                "created_at",
                "retired_at",
                "record",
            ],
            &documents,
            "ON CONFLICT(id) DO UPDATE SET retired_at = excluded.retired_at, record = excluded.record",
        )
        .returned()
        .await?;
        let cleared: Vec<Cell> = self.cleared.iter().map(|id| id_cell(*id)).collect();
        run_for_each(
            executor,
            &format!(
                "DELETE FROM {} WHERE document_id IN (SELECT value FROM json_each(?))",
                tables.document_revisions
            ),
            &cleared,
        )
        .returned()
        .await?;
        let revisions: Vec<Vec<Cell>> = self.revisions.values().flatten().cloned().collect();
        insert_rows(
            executor,
            &tables.document_revisions,
            &["document_id", "seq", "kind", "version", "content"],
            &revisions,
            "",
        )
        .returned()
        .await?;
        *self = Self::default();
        Ok(())
    }
}
