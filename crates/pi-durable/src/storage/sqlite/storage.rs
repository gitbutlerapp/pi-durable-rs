//! Port of packages/durable/src/storage/sqlite/storage.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The database is a boxed [`SqliteDatabase`]; rows are [`SqliteRow`]s read by column.
//! - `nextId` sits behind a mutex and `closed` is an atomic, so `SqliteStorage` is `Sync`. `close()` keeps its result
//!   behind an async mutex: every later call returns the first call's result, as upstream returns its one promise.
//! - `admitRead` counts admitted reads with a guard, so a read whose future is dropped also leaves the count.
//! - The overloads of `entry()` are `Storage::entry` and `Storage::entry_in`; upstream's
//!   `Storage.entry() requires an entry ID` cannot happen with typed IDs.
//! - A fork parent a conversation names but storage does not hold fails with `Unknown conversation: <id>`, where
//!   upstream's `!` reads a property of `undefined` and throws a `TypeError`.
//! - A transaction's callback owns what it uses, since Chord's transaction runs whether or not anyone awaits it: the
//!   schema and `nextId` are shared behind `Arc`, the methods its callbacks call take them as arguments, and `commit`
//!   copies its batches into the callback.
//! - `watchCalls` is [`WatchedExecutor`], an executor that sets a shared flag when one of its calls fails.
//! - A transaction callback's errors are [`Thrown`], which carries the thrown [`AbortReason`] through Chord's
//!   `transaction`.
//! - A Rust async function ends in the microtask in which upstream's promise settles, and an `await` of it goes on at
//!   once, where upstream's goes on a microtask later. Wherever upstream awaits one of its own async functions, in
//!   reads and commits alike, the Rust code awaits it with `.returned()` (`core_thread::returned`), so a read or a
//!   commit resumes its caller in the microtask upstream's does (PORTING.md, "Runtime").

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::Context;
use chord::delta::{Json, Op, apply};
use chord::json::TypeError;
use chord::sqlite::database::SqliteFuture;
use chord::sqlite::{
    BOUND_LIMIT, SqliteDatabase, SqliteDatabaseExt, SqliteError, SqliteExecutor, SqliteRow,
    SqliteValue,
};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::AbortReason;

use super::commit::{
    CommitState, DocumentAction, PendingWrites, SqliteStorageError, claim_of, database_error,
    error, parse_error, prepare_document_actions,
};
use super::migrations::apply_sqlite_migrations_for_schema;
use super::rows::{address_parts, id_integer, is_current_only, parse_json, scope_columns};
use super::schema::{SqliteSchema, create_sqlite_schema};
use crate::errors::StorageRequestError;
use crate::ids::seq_from_number;
use crate::session::core_thread::Returned;
use crate::storage::scan::{ScanStart, next_cursor, safe_integer, scan_start};
use crate::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentContent, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, DocumentScope,
    EntryId, EntryQuery, EntryRecord, HeadMarker, Id, JsonObject, Page, ScanOrder, Seq, Storage,
    StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord,
    TaskId, TaskQuery, TaskRecord,
};

/// `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

type StoredTask = TaskRecord;

/// `MetadataRow`: `next_id` (TEXT) and `next_seq`.
struct MetadataRow {
    next_id: u64,
    next_seq: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SqliteStorageOptions {
    /// Prefix for every table and index in the durable schema. It must be a SQLite identifier and must not use
    /// SQLite's reserved `sqlite_` prefix. Existing data is not migrated when this changes.
    pub prefix: Option<String>,
}

/// What a transaction callback throws: any thrown value, carried through Chord's `transaction`.
#[derive(Debug)]
pub struct Thrown(pub AbortReason);

impl fmt::Display for Thrown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for Thrown {}

impl From<SqliteError> for Thrown {
    fn from(error: SqliteError) -> Self {
        Self(database_error(error))
    }
}

impl From<AbortReason> for Thrown {
    fn from(error: AbortReason) -> Self {
        Self(error)
    }
}

fn request_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(StorageRequestError::new(message))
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

/// A record with an ID, which a page's cursor continues after.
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

fn page<T: HasId>(
    mut values: Vec<T>,
    limit: usize,
    order: ScanOrder,
) -> Result<Page<T, Cursor>, AbortReason> {
    let more = values.len() > limit;
    values.truncate(limit);
    if !more {
        return Ok(Page {
            items: values,
            next: None,
        });
    }
    let Some(last) = values.last() else {
        return Err(AbortReason::error(TypeError {
            message: "Cannot read properties of undefined (reading 'id')".to_owned(),
        }));
    };
    let next = next_cursor(last.record_id(), order);
    Ok(Page {
        items: values,
        next: Some(next),
    })
}

/// The ID condition, its parameter, and the `ORDER BY` direction of a table scan.
struct ScanSql {
    clause: &'static str,
    param: i64,
    direction: &'static str,
}

fn scan_sql(start: ScanStart) -> ScanSql {
    match start.order {
        ScanOrder::Ascending => ScanSql {
            clause: "id > ?",
            param: start.after.unwrap_or(-1),
            direction: "ASC",
        },
        ScanOrder::Descending => ScanSql {
            clause: "id < ?",
            param: start.after.unwrap_or(MAX_SAFE_INTEGER),
            direction: "DESC",
        },
    }
}

fn is_alive_at(record: &DocumentRecord, at: DocumentPoint) -> bool {
    match at {
        DocumentPoint::Current => record.retired_at.is_none(),
        DocumentPoint::Seq(at) => {
            record.created_at <= at && record.retired_at.is_none_or(|retired_at| at < retired_at)
        }
    }
}

/// `executor`, setting `failed` when one of its calls fails: then a failing check is the database's, not one of
/// Durable's own.
struct WatchedExecutor<'a> {
    executor: &'a dyn SqliteExecutor,
    failed: Arc<AtomicBool>,
}

impl WatchedExecutor<'_> {
    fn watched<T: Send + 'static>(&self, call: SqliteFuture<T>) -> SqliteFuture<T> {
        let failed = self.failed.clone();
        Box::pin(async move {
            // `return await call()` in an async function the caller awaits.
            call.returned().await.inspect_err(|_| {
                failed.store(true, Ordering::SeqCst);
            })
        })
    }
}

impl SqliteExecutor for WatchedExecutor<'_> {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        self.watched(self.executor.exec(sql))
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        self.watched(self.executor.run(sql, params))
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        self.watched(self.executor.run_counted(sql, params))
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        self.watched(self.executor.get(sql, params))
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        self.watched(self.executor.all(sql, params))
    }
}

/// The `record` column of a row, parsed.
fn record_of<T: serde::de::DeserializeOwned>(row: &SqliteRow) -> Result<T, AbortReason> {
    let record = row
        .get("record")
        .and_then(SqliteValue::as_str)
        .ok_or_else(|| error("SQLite row has no record"))?;
    parse_json(record).map_err(parse_error)
}

fn records_of<T: serde::de::DeserializeOwned>(rows: &[SqliteRow]) -> Result<Vec<T>, AbortReason> {
    rows.iter().map(record_of).collect()
}

fn integer_of(row: &SqliteRow, column: &str) -> Result<i64, AbortReason> {
    row.get(column)
        .and_then(SqliteValue::as_i64)
        .ok_or_else(|| error(format!("SQLite row has no integer {column}")))
}

fn limit_param(limit: usize) -> SqliteValue {
    SqliteValue::Integer(i64::try_from(limit).unwrap_or(i64::MAX))
}

/// Counts the reads `admit_read` admitted; leaving wakes a waiting close when the count reaches zero.
struct AdmittedRead<'a> {
    storage: &'a SqliteStorage,
}

impl Drop for AdmittedRead<'_> {
    fn drop(&mut self) {
        if self.storage.admitted_reads.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.storage.reads_drained.notify_waiters();
        }
    }
}

/// A revision row: `seq`, `kind`, `version`, `content`.
struct RevisionRow {
    seq: i64,
    kind: String,
    version: i64,
    content: String,
}

fn revision_of(row: &SqliteRow) -> Result<RevisionRow, AbortReason> {
    let text = |column: &str| {
        row.get(column)
            .and_then(SqliteValue::as_str)
            .map(str::to_owned)
            .ok_or_else(|| error(format!("SQLite row has no text {column}")))
    };
    Ok(RevisionRow {
        seq: integer_of(row, "seq")?,
        kind: text("kind")?,
        version: integer_of(row, "version")?,
        content: text("content")?,
    })
}

/// Portable SQLite implementation of the Pico storage contract.
pub struct SqliteStorage {
    db: Box<dyn SqliteDatabase>,
    schema: Arc<SqliteSchema>,
    next_id: Arc<Mutex<u64>>,
    closed: AtomicBool,
    closing: tokio::sync::Mutex<Option<Result<(), AbortReason>>>,
    admitted_reads: AtomicUsize,
    reads_drained: tokio::sync::Notify,
}

/// What `check_batch` decided: the batch's document actions, or its refusal.
enum CheckedBatch {
    Checked(IndexMap<DocumentId, DocumentAction>),
    Refused(AbortReason),
}

impl SqliteStorage {
    fn new(db: Box<dyn SqliteDatabase>, schema: SqliteSchema, next_id: u64) -> Self {
        Self {
            db,
            schema: Arc::new(schema),
            next_id: Arc::new(Mutex::new(next_id)),
            closed: AtomicBool::new(false),
            closing: tokio::sync::Mutex::new(None),
            admitted_reads: AtomicUsize::new(0),
            reads_drained: tokio::sync::Notify::new(),
        }
    }

    /// Initialize storage over an owned SQLite database facade.
    pub async fn open(
        db: impl SqliteDatabase + 'static,
        options: SqliteStorageOptions,
    ) -> Result<Self, AbortReason> {
        let db: Box<dyn SqliteDatabase> = Box::new(db);
        let opened = async {
            let schema = create_sqlite_schema(options.prefix.as_deref()).map_err(database_error)?;
            apply_sqlite_migrations_for_schema(&*db, &schema, None)
                .await
                .map_err(database_error)?;
            let metadata = Self::read_metadata_of(&*db, &schema).await?;
            Ok::<_, AbortReason>((schema, metadata.next_id))
        }
        .await;
        match opened {
            Ok((schema, next_id)) => Ok(Self::new(db, schema, next_id)),
            Err(error) => {
                // Preserve the initialization failure.
                drop(db.close().await);
                Err(error)
            }
        }
    }

    async fn read_metadata_of(
        executor: &dyn SqliteExecutor,
        schema: &SqliteSchema,
    ) -> Result<MetadataRow, AbortReason> {
        let metadata = executor
            .get(
                &format!(
                    "SELECT next_id, next_seq FROM {} WHERE singleton = 1",
                    schema.tables.durable_metadata
                ),
                &[],
            )
            .await
            .map_err(database_error)?;
        let Some(metadata) = metadata else {
            return Err(error("Durable SQLite metadata is missing"));
        };
        // `Number(next_id)`: the TEXT column holds a decimal integer.
        let next_id = metadata
            .get("next_id")
            .and_then(SqliteValue::as_str)
            .and_then(|text| text.parse::<u64>().ok())
            .ok_or_else(|| error("Durable SQLite metadata is missing"))?;
        let next_seq = u64::try_from(integer_of(&metadata, "next_seq")?).unwrap_or_default();
        Ok(MetadataRow { next_id, next_seq })
    }

    async fn read_metadata(
        schema: &SqliteSchema,
        executor: &dyn SqliteExecutor,
    ) -> Result<MetadataRow, AbortReason> {
        Self::read_metadata_of(executor, schema).await
    }

    async fn write_metadata(
        schema: &SqliteSchema,
        executor: &dyn SqliteExecutor,
        next_id: u64,
        next_seq: u64,
    ) -> Result<(), AbortReason> {
        executor
            .run(
                &format!(
                    "UPDATE {} SET next_id = ?, next_seq = ? WHERE singleton = 1",
                    schema.tables.durable_metadata
                ),
                &[
                    SqliteValue::Text(next_id.to_string()),
                    SqliteValue::Integer(i64::try_from(next_seq).unwrap_or(i64::MAX)),
                ],
            )
            .await
            .map_err(database_error)
    }

    /// Durable's own checks of one batch, against what the batches before it left: its document actions, or its refusal.
    /// Only these checks refuse; a failure of a database call rejects. A copy reads its source from the database, so the
    /// batches before it are written first.
    async fn check_batch(
        schema: &SqliteSchema,
        transaction: &dyn SqliteExecutor,
        state: &CommitState,
        pending: &mut PendingWrites,
        writes: &[StorageWrite],
    ) -> Result<CheckedBatch, AbortReason> {
        let mut actions = match prepare_document_actions(writes).and_then(|actions| {
            state.check(writes, &actions)?;
            Ok(actions)
        }) {
            Ok(actions) => actions,
            Err(error) => return Ok(CheckedBatch::Refused(error)),
        };
        if !actions.values().any(|action| action.copy.is_some()) {
            return Ok(CheckedBatch::Checked(actions));
        }
        pending
            .flush(transaction, &schema.tables)
            .returned()
            .await
            .map_err(database_error)?;
        let failed = Arc::new(AtomicBool::new(false));
        let watched = WatchedExecutor {
            executor: transaction,
            failed: failed.clone(),
        };
        if let Err(error) = Self::resolve_copies(schema, &watched, &mut actions)
            .returned()
            .await
        {
            if failed.load(Ordering::SeqCst) {
                return Err(error);
            }
            return Ok(CheckedBatch::Refused(error));
        }
        Ok(CheckedBatch::Checked(actions))
    }

    async fn read_entry(
        &self,
        conversation_id: Option<ConversationId>,
        id: EntryId,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        let mut conversation = None;
        if let Some(conversation_id) = conversation_id {
            conversation = self.read_conversation(conversation_id).returned().await?;
            if conversation.is_none() {
                return Err(request_error(format!(
                    "Unknown conversation: {conversation_id}"
                )));
            }
        }
        let row = self
            .db
            .get(
                &format!(
                    "SELECT record, commit_seq FROM {} WHERE id = ?",
                    self.schema.tables.entries
                ),
                &[SqliteValue::Integer(id_integer(id))],
            )
            .await
            .map_err(database_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let entry: EntryRecord = record_of(&row)?;
        if let Some(mut conversation) = conversation {
            let mut upper_entry_id = u64::MAX;
            while conversation.id != entry.conversation_id {
                let Some(parent) = conversation.parent else {
                    return Ok(None);
                };
                upper_entry_id = upper_entry_id.min(parent.at.get());
                conversation = self
                    .parent_conversation(parent.conversation_id)
                    .returned()
                    .await?;
            }
            if entry.id.get() > upper_entry_id {
                return Ok(None);
            }
        }
        let commit_seq = u64::try_from(integer_of(&row, "commit_seq")?).unwrap_or_default();
        Ok(Some(StoredEntry {
            entry,
            commit_seq: seq_from_number(commit_seq),
        }))
    }

    async fn read_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        let Some(mut conversation) = self.read_conversation(conversation_id).returned().await?
        else {
            return Err(request_error(format!(
                "Unknown conversation: {conversation_id}"
            )));
        };
        let mut upper: Option<i64> = at_or_before_entry_id.map(id_integer);
        loop {
            let entries = &self.schema.tables.entries;
            let row = match upper {
                None => self
                    .db
                    .get(
                        &format!("SELECT record FROM {entries} WHERE conversation_id = ? AND head IS NOT NULL ORDER BY id DESC LIMIT 1"),
                        &[SqliteValue::Integer(id_integer(conversation.id))],
                    )
                    .await,
                Some(upper) => self
                    .db
                    .get(
                        &format!("SELECT record FROM {entries} WHERE conversation_id = ? AND head IS NOT NULL AND id <= ? ORDER BY id DESC LIMIT 1"),
                        &[
                            SqliteValue::Integer(id_integer(conversation.id)),
                            SqliteValue::Integer(upper),
                        ],
                    )
                    .await,
            }
            .map_err(database_error)?;
            if let Some(row) = row {
                return Ok(Some(record_of(&row)?));
            }
            let Some(parent) = conversation.parent else {
                return Ok(None);
            };
            let at = id_integer(parent.at);
            upper = Some(upper.map_or(at, |upper| upper.min(at)));
            conversation = self
                .parent_conversation(parent.conversation_id)
                .returned()
                .await?;
        }
    }

    async fn read_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        let ScanStart { order, after } =
            scan_start(query.order, cursor, ScanOrder::Descending).map_err(AbortReason::error)?;
        if order == ScanOrder::Ascending {
            // `return this.readEntriesAscending(...)` from an async function: its promise adopts that one, a job later.
            return self
                .read_entries_ascending(query, limit, after)
                .returned()
                .await;
        }
        let Some(mut conversation) = self
            .read_conversation(query.conversation_id)
            .returned()
            .await?
        else {
            return Err(request_error(format!(
                "Unknown conversation: {}",
                query.conversation_id
            )));
        };
        let mut upper: Option<i64> = query.max_entry_id.map(id_integer);
        if let Some(after) = after {
            upper = Some(upper.unwrap_or(MAX_SAFE_INTEGER).min(after - 1));
        }
        let mut values: Vec<EntryRecord> = Vec::new();
        loop {
            let mut clauses = vec!["conversation_id = ?"];
            let mut params = vec![SqliteValue::Integer(id_integer(conversation.id))];
            if let Some(min_entry_id) = query.min_entry_id {
                clauses.push("id >= ?");
                params.push(SqliteValue::Integer(id_integer(min_entry_id)));
            }
            if let Some(upper) = upper {
                clauses.push("id <= ?");
                params.push(SqliteValue::Integer(upper));
            }
            params.push(limit_param(limit + 1 - values.len()));
            let rows = self
                .db
                .all(
                    &format!(
                        "SELECT record FROM {} WHERE {} ORDER BY id DESC {BOUND_LIMIT}",
                        self.schema.tables.entries,
                        clauses.join(" AND ")
                    ),
                    &params,
                )
                .await
                .map_err(database_error)?;
            values.extend(records_of::<EntryRecord>(&rows)?);
            let Some(parent) = conversation.parent else {
                break;
            };
            if values.len() > limit {
                break;
            }
            let at = id_integer(parent.at);
            let next_upper = upper.map_or(at, |upper| upper.min(at));
            upper = Some(next_upper);
            if let Some(min_entry_id) = query.min_entry_id
                && next_upper < id_integer(min_entry_id)
            {
                break;
            }
            conversation = self
                .parent_conversation(parent.conversation_id)
                .returned()
                .await?;
        }
        page(values, limit, ScanOrder::Descending)
    }

    /// Oldest first: the fork chain's segments from the root conversation forward, each up to its fork point.
    async fn read_entries_ascending(
        &self,
        query: &EntryQuery,
        limit: usize,
        after: Option<i64>,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        let mut segments: Vec<(ConversationId, Option<i64>)> = Vec::new();
        let Some(mut conversation) = self
            .read_conversation(query.conversation_id)
            .returned()
            .await?
        else {
            return Err(request_error(format!(
                "Unknown conversation: {}",
                query.conversation_id
            )));
        };
        let mut upper: Option<i64> = query.max_entry_id.map(id_integer);
        loop {
            segments.push((conversation.id, upper));
            let Some(parent) = conversation.parent else {
                break;
            };
            let at = id_integer(parent.at);
            let next_upper = upper.map_or(at, |upper| upper.min(at));
            upper = Some(next_upper);
            if let Some(min_entry_id) = query.min_entry_id
                && next_upper < id_integer(min_entry_id)
            {
                break;
            }
            conversation = self
                .parent_conversation(parent.conversation_id)
                .returned()
                .await?;
        }
        let mut lower: Option<i64> = query.min_entry_id.map(id_integer);
        if let Some(after) = after {
            lower = Some(lower.unwrap_or(after + 1).max(after + 1));
        }
        let mut values: Vec<EntryRecord> = Vec::new();
        for (conversation_id, segment_upper) in segments.into_iter().rev() {
            let mut clauses = vec!["conversation_id = ?"];
            let mut params = vec![SqliteValue::Integer(id_integer(conversation_id))];
            if let Some(lower) = lower {
                clauses.push("id >= ?");
                params.push(SqliteValue::Integer(lower));
            }
            if let Some(segment_upper) = segment_upper {
                clauses.push("id <= ?");
                params.push(SqliteValue::Integer(segment_upper));
            }
            params.push(limit_param(limit + 1 - values.len()));
            let rows = self
                .db
                .all(
                    &format!(
                        "SELECT record FROM {} WHERE {} ORDER BY id ASC {BOUND_LIMIT}",
                        self.schema.tables.entries,
                        clauses.join(" AND ")
                    ),
                    &params,
                )
                .await
                .map_err(database_error)?;
            values.extend(records_of::<EntryRecord>(&rows)?);
            if values.len() > limit {
                break;
            }
        }
        page(values, limit, ScanOrder::Ascending)
    }

    async fn close_database(&self) -> Result<(), AbortReason> {
        loop {
            let drained = self.reads_drained.notified();
            if self.admitted_reads.load(Ordering::SeqCst) == 0 {
                break;
            }
            drained.await;
        }
        self.db.close().await.map_err(database_error)
    }

    /// Run a read that issues several queries. Close waits for admitted reads, so their later queries never reach a
    /// closed database. Single-query reads and transactions are already ordered before close by the database.
    async fn admit_read<T>(
        &self,
        read: impl Future<Output = Result<T, AbortReason>>,
    ) -> Result<T, AbortReason> {
        // Count the read before checking `closed`: `close()` sets `closed` before it reads the count, so either it
        // sees this read and waits for it, or this check sees `closed`. Checking first left a gap in which close saw
        // a count of 0 and closed the database under an admitted read.
        self.admitted_reads.fetch_add(1, Ordering::SeqCst);
        let _admitted = AdmittedRead { storage: self };
        self.assert_open()?;
        // `return await read()`.
        read.returned().await
    }

    async fn read_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        let row = self
            .db
            .get(
                &format!(
                    "SELECT record FROM {} WHERE id = ?",
                    self.schema.tables.conversations
                ),
                &[SqliteValue::Integer(id_integer(id))],
            )
            .await
            .map_err(database_error)?;
        row.as_ref().map(record_of).transpose()
    }

    /// A fork parent's record, which storage holds for every conversation it holds: upstream's
    /// `(await this.readConversation(id))!`, so its callers await it as they would `readConversation`.
    async fn parent_conversation(
        &self,
        id: ConversationId,
    ) -> Result<ConversationRecord, AbortReason> {
        self.read_conversation(id)
            .await?
            .ok_or_else(|| request_error(format!("Unknown conversation: {id}")))
    }

    async fn materialize_document(
        schema: &SqliteSchema,
        executor: &dyn SqliteExecutor,
        id: DocumentId,
        at: DocumentPoint,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        let tables = &schema.tables;
        let row = executor
            .get(
                &format!("SELECT record FROM {} WHERE id = ?", tables.documents),
                &[SqliteValue::Integer(id_integer(id))],
            )
            .await
            .map_err(database_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let record: DocumentRecord = record_of(&row)?;
        if at != DocumentPoint::Current && is_current_only(&record) {
            return Err(request_error(format!(
                "Document {id} does not retain historical content"
            )));
        }
        if !is_alive_at(&record, at) {
            return Ok(None);
        }
        let upper = match at {
            DocumentPoint::Current => MAX_SAFE_INTEGER,
            DocumentPoint::Seq(seq) => i64::try_from(seq.0).unwrap_or(MAX_SAFE_INTEGER),
        };
        let base = executor
            .get(
                &format!(
                    "SELECT seq, kind, version, content FROM {}
				WHERE document_id = ? AND kind = 'base' AND seq <= ? ORDER BY seq DESC LIMIT 1",
                    tables.document_revisions
                ),
                &[
                    SqliteValue::Integer(id_integer(id)),
                    SqliteValue::Integer(upper),
                ],
            )
            .await
            .map_err(database_error)?;
        let Some(base) = base else {
            return Err(error(format!("Document {id} is missing a required base")));
        };
        let base = revision_of(&base)?;
        let mut value: JsonObject = parse_json::<Json>(&base.content).map_err(parse_error)?;
        let tail = executor
            .all(
                &format!(
                    "SELECT seq, kind, version, content FROM {}
				WHERE document_id = ? AND seq > ? AND seq <= ? ORDER BY seq",
                    tables.document_revisions
                ),
                &[
                    SqliteValue::Integer(id_integer(id)),
                    SqliteValue::Integer(base.seq),
                    SqliteValue::Integer(upper),
                ],
            )
            .await
            .map_err(database_error)?;
        for revision in &tail {
            let revision = revision_of(revision)?;
            if revision.kind != "delta" || revision.version != base.version {
                return Err(error(format!(
                    "Document {id} crosses a stored version boundary without a base"
                )));
            }
            let ops: Vec<Op> = parse_json(&revision.content).map_err(parse_error)?;
            value = apply(value, &ops).map_err(AbortReason::error)?;
        }
        Ok(Some(StoredDocument {
            record,
            version: u32::try_from(base.version).unwrap_or_default(),
            value,
            deltas_since_base: tail.len(),
        }))
    }

    fn candidate_next_id(next_id: &Mutex<u64>, writes: &[StorageWrite]) -> u64 {
        let mut next_id = *next_id.lock();
        for write in writes {
            if let Some(claim) = claim_of(write) {
                next_id = next_id.max(claim.id + 1);
            }
        }
        next_id
    }

    /// Resolve each copy to a base of its source's state before this batch, which may not change the source.
    async fn resolve_copies(
        schema: &SqliteSchema,
        executor: &dyn SqliteExecutor,
        actions: &mut IndexMap<DocumentId, DocumentAction>,
    ) -> Result<(), AbortReason> {
        for (id, action) in actions.iter_mut() {
            let Some(copy) = action.copy else {
                continue;
            };
            let resolved = async {
                let Some(stored) = Self::materialize_document(schema, executor, copy.id, copy.at)
                    .returned()
                    .await?
                else {
                    return Err(error(format!(
                        "Fork source document {} cannot be read",
                        copy.id
                    )));
                };
                let create = action
                    .create
                    .as_ref()
                    .expect("a copy action holds its creation");
                if !matches!(stored.record.scope, DocumentScope::Conversation { .. })
                    || !matches!(create.scope, DocumentScope::Conversation { .. })
                    || stored.record.kind != create.kind
                    || stored.record.key != create.key
                    || stored.record.history != create.history
                    || stored.record.fork != create.fork
                {
                    return Err(error(format!(
                        "Fork source document {} does not match the copied record",
                        copy.id
                    )));
                }
                Ok(DocumentContent::Base {
                    version: stored.version,
                    value: stored.value,
                })
            }
            .await;
            match resolved {
                Ok(content) => action.content = Some(content),
                Err(cause) => {
                    return Err(AbortReason::error(SqliteStorageError::with_cause(
                        format!("Document copy {id} was rejected"),
                        cause,
                    )));
                }
            }
        }
        Ok(())
    }

    fn assert_open(&self) -> Result<(), AbortReason> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(error("SqliteStorage is closed"));
        }
        Ok(())
    }
}

#[async_trait]
impl Storage for SqliteStorage {
    /// Commit `batches` in one SQL transaction, each with its own seq. Each batch is checked before it writes anything,
    /// against the state the earlier ones left, and the first one refused ends the batch: the transaction commits the ones
    /// before it. No savepoints, which Durable Objects do not allow: the checks run before the writes instead. The checks
    /// read the stored state of all batches up front and run in memory, and the accepted batches are written per table in
    /// multi-row statements (`commit.rs`), so a call costs a few statements whatever its number of batches. A batch with a
    /// copy reads the copy's source from the database: the batches before it are written first, so a call of many fork
    /// batches costs a few statements per fork.
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        _context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.assert_open()?;
        let initial_next_id = *self.next_id.lock();
        let schema = self.schema.clone();
        let next_id = self.next_id.clone();
        let batches = batches.to_vec();
        let (seqs, refused, candidate_next_id) = self
            .db
            .transaction(move |transaction| async move {
                let transaction: &dyn SqliteExecutor = &*transaction;
                let tables = &schema.tables;
                let batches = batches.as_slice();
                let metadata = Self::read_metadata(&schema, transaction).returned().await?;
                let mut next = metadata.next_seq;
                let mut seqs: Vec<Seq> = Vec::new();
                let mut refused: Option<AbortReason> = None;
                let mut candidate_next_id = initial_next_id;
                // A failure of the database rejects the call and rolls back the batches before it with the transaction.
                let mut state = CommitState::read(transaction, tables, batches)
                    .returned()
                    .await?;
                let mut pending = PendingWrites::new();
                for writes in batches {
                    let actions =
                        match Self::check_batch(&schema, transaction, &state, &mut pending, writes)
                            .returned()
                            .await?
                        {
                            CheckedBatch::Refused(error) => {
                                refused = Some(error);
                                break;
                            }
                            CheckedBatch::Checked(actions) => actions,
                        };
                    let seq = seq_from_number(next);
                    next += 1;
                    state.apply(writes, &actions, seq);
                    pending.add(writes, &actions, seq, &state);
                    seqs.push(seq);
                    candidate_next_id =
                        candidate_next_id.max(Self::candidate_next_id(&next_id, writes));
                }
                pending.flush(transaction, tables).returned().await?;
                if !seqs.is_empty() {
                    Self::write_metadata(
                        &schema,
                        transaction,
                        metadata.next_id.max(candidate_next_id),
                        next,
                    )
                    .returned()
                    .await?;
                }
                Ok::<_, Thrown>((seqs, refused, candidate_next_id))
            })
            .await
            .map_err(|Thrown(error)| error)?;
        {
            let mut next_id = self.next_id.lock();
            *next_id = (*next_id).max(candidate_next_id);
        }
        // `COMMIT` returned: the stored batches are durable.
        for (index, seq) in seqs.iter().enumerate() {
            receive(index, *seq);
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
        self.assert_open()?;
        let mut next_id = self.next_id.lock();
        if *next_id > MAX_SAFE_INTEGER as u64 {
            return Err(error("ID space is exhausted"));
        }
        let id = *next_id;
        *next_id += 1;
        Ok(id)
    }

    async fn conversation(
        &self,
        id: ConversationId,
        _context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.assert_open()?;
        self.read_conversation(id).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.assert_open()?;
        let start =
            scan_start(query.order, cursor, ScanOrder::Ascending).map_err(AbortReason::error)?;
        let scan = scan_sql(start);
        let mut clauses = vec![scan.clause];
        let mut params = vec![SqliteValue::Integer(scan.param)];
        if let Some(owner_conversation_id) = query.owner_conversation_id {
            clauses.push("owner_conversation_id = ?");
            params.push(SqliteValue::Integer(id_integer(owner_conversation_id)));
        }
        if let Some(owner_task_id) = query.owner_task_id {
            clauses.push("owner_task_id = ?");
            params.push(SqliteValue::Integer(id_integer(owner_task_id)));
        }
        params.push(limit_param(limit + 1));
        let rows = self
            .db
            .all(
                &format!(
                    "SELECT record FROM {} WHERE {} ORDER BY id {} {BOUND_LIMIT}",
                    self.schema.tables.conversations,
                    clauses.join(" AND "),
                    scan.direction
                ),
                &params,
            )
            .await
            .map_err(database_error)?;
        page(records_of(&rows)?, limit, start.order)
    }

    async fn entry(
        &self,
        id: EntryId,
        _context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.admit_read(self.read_entry(None, id)).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        _context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.admit_read(self.read_entry(Some(conversation_id), id))
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        _context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.admit_read(self.read_latest_head_marker(conversation_id, at_or_before_entry_id))
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.admit_read(self.read_entries(query, limit, cursor))
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        _context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.assert_open()?;
        let row = self
            .db
            .get(
                &format!(
                    "SELECT record FROM {} WHERE id = ?",
                    self.schema.tables.tasks
                ),
                &[SqliteValue::Integer(id_integer(id))],
            )
            .await
            .map_err(database_error)?;
        row.as_ref().map(record_of).transpose()
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.assert_open()?;
        let start =
            scan_start(query.order, cursor, ScanOrder::Ascending).map_err(AbortReason::error)?;
        let scan = scan_sql(start);
        let mut clauses = vec![scan.clause];
        let mut params = vec![SqliteValue::Integer(scan.param)];
        if let Some(conversation_id) = query.conversation_id {
            clauses.push("conversation_id = ?");
            params.push(SqliteValue::Integer(id_integer(conversation_id)));
        }
        if let Some(kind) = &query.kind {
            clauses.push("kind = ?");
            params.push(SqliteValue::Text(kind.clone()));
        }
        if let Some(status) = query.status {
            clauses.push("status = ?");
            params.push(SqliteValue::Text(status.as_str().to_owned()));
        }
        if let Some(abort_requested) = query.abort_requested {
            clauses.push("abort_requested = ?");
            params.push(SqliteValue::Integer(abort_requested.into()));
        }
        if let Some(background) = query.background {
            clauses.push("background = ?");
            params.push(SqliteValue::Integer(background.into()));
        }
        params.push(limit_param(limit + 1));
        let rows = self
            .db
            .all(
                &format!(
                    "SELECT record FROM {} WHERE {} ORDER BY id {} {BOUND_LIMIT}",
                    self.schema.tables.tasks,
                    clauses.join(" AND "),
                    scan.direction
                ),
                &params,
            )
            .await
            .map_err(database_error)?;
        page(records_of(&rows)?, limit, start.order)
    }

    async fn submission(
        &self,
        id: SubmissionId,
        _context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.assert_open()?;
        let row = self
            .db
            .get(
                &format!(
                    "SELECT record FROM {} WHERE id = ?",
                    self.schema.tables.submissions
                ),
                &[SqliteValue::Integer(id_integer(id))],
            )
            .await
            .map_err(database_error)?;
        row.as_ref().map(record_of).transpose()
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.assert_open()?;
        let start =
            scan_start(query.order, cursor, ScanOrder::Ascending).map_err(AbortReason::error)?;
        let scan = scan_sql(start);
        let mut clauses = vec![scan.clause];
        let mut params = vec![SqliteValue::Integer(scan.param)];
        if let Some(conversation_id) = query.conversation_id {
            clauses.push("conversation_id = ?");
            params.push(SqliteValue::Integer(id_integer(conversation_id)));
        }
        if let Some(status) = query.status {
            clauses.push("status = ?");
            params.push(SqliteValue::Text(status.as_str().to_owned()));
        }
        params.push(limit_param(limit + 1));
        let rows = self
            .db
            .all(
                &format!(
                    "SELECT record FROM {} WHERE {} ORDER BY id {} {BOUND_LIMIT}",
                    self.schema.tables.submissions,
                    clauses.join(" AND "),
                    scan.direction
                ),
                &params,
            )
            .await
            .map_err(database_error)?;
        page(records_of(&rows)?, limit, start.order)
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        _context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.assert_open()?;
        let row = self
            .db
            .get(
                &format!(
                    "SELECT record FROM {} WHERE conversation_id = ? AND request_id = ?",
                    self.schema.tables.submissions
                ),
                &[
                    SqliteValue::Integer(id_integer(conversation_id)),
                    SqliteValue::Text(request_id.to_owned()),
                ],
            )
            .await
            .map_err(database_error)?;
        row.as_ref().map(record_of).transpose()
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        _context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.assert_open()?;
        let parts = address_parts(address);
        let documents = &self.schema.tables.documents;
        let sql = match at {
            DocumentPoint::Current => format!(
                "SELECT record FROM {documents}
					WHERE kind = ? AND scope_kind = ? AND owner_id = ? AND family = ? AND key_value = ?
					AND retired_at IS NULL ORDER BY created_at DESC LIMIT 1"
            ),
            DocumentPoint::Seq(_) => format!(
                "SELECT record FROM {documents}
					WHERE kind = ? AND scope_kind = ? AND owner_id = ? AND family = ? AND key_value = ?
					AND created_at <= ? AND (retired_at IS NULL OR retired_at > ?)
					ORDER BY created_at DESC LIMIT 1"
            ),
        };
        let mut params = vec![
            SqliteValue::Text(parts.kind),
            SqliteValue::Text(parts.scope_kind.to_owned()),
            SqliteValue::Integer(parts.owner_id),
            SqliteValue::Integer(parts.family),
            SqliteValue::Text(parts.key_value),
        ];
        if let DocumentPoint::Seq(at) = at {
            let at = i64::try_from(at.0).unwrap_or(MAX_SAFE_INTEGER);
            params.push(SqliteValue::Integer(at));
            params.push(SqliteValue::Integer(at));
        }
        let row = self.db.get(&sql, &params).await.map_err(database_error)?;
        row.as_ref().map(record_of).transpose()
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        _context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.assert_open()?;
        // The record and revision queries must observe one committed state; a commit between them can replace the base.
        let schema = self.schema.clone();
        self.db
            .transaction(move |transaction| async move {
                Self::materialize_document(&schema, &*transaction, id, at)
                    .await
                    .map_err(Thrown)
            })
            .await
            .map_err(|Thrown(error)| error)
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        _context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.assert_open()?;
        let scope = scope_columns(&query.scope);
        let mut clauses = vec!["scope_kind = ?", "owner_id = ?", "id > ?"];
        let mut params = vec![
            SqliteValue::Text(scope.scope_kind.to_owned()),
            SqliteValue::Integer(scope.owner_id),
            SqliteValue::Integer(cursor_id(cursor)?.unwrap_or(-1)),
        ];
        if let Some(kind) = &query.kind {
            clauses.push("kind = ?");
            params.push(SqliteValue::Text(kind.clone()));
        }
        match query.at {
            DocumentPoint::Current => clauses.push("retired_at IS NULL"),
            DocumentPoint::Seq(at) => {
                clauses.push("created_at <= ?");
                clauses.push("(retired_at IS NULL OR retired_at > ?)");
                let at = i64::try_from(at.0).unwrap_or(MAX_SAFE_INTEGER);
                params.push(SqliteValue::Integer(at));
                params.push(SqliteValue::Integer(at));
            }
        }
        params.push(limit_param(limit + 1));
        let rows = self
            .db
            .all(
                &format!(
                    "SELECT record FROM {} WHERE {} ORDER BY id {BOUND_LIMIT}",
                    self.schema.tables.documents,
                    clauses.join(" AND ")
                ),
                &params,
            )
            .await
            .map_err(database_error)?;
        page(records_of(&rows)?, limit, ScanOrder::Ascending)
    }

    async fn close(&self, _context: &Context) -> Result<(), AbortReason> {
        self.closed.store(true, Ordering::SeqCst);
        let mut closing = self.closing.lock().await;
        if let Some(result) = &*closing {
            return result.clone();
        }
        let result = self.close_database().await;
        *closing = Some(result.clone());
        result
    }
}
