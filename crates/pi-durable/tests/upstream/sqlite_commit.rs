//! Port of packages/durable/test/sqlite-commit.test.ts at upstream 867444aa6.
//!
//! `SqliteStorage.commit()` over its batch path (src/storage/sqlite/commit.rs): random batch calls compared against
//! the memory reference storage, and the statement count of a call, which must not grow with its batches.
//!
//! Deviations from upstream:
//! - Each test keeps its temporary directories in `TempDir`s, which remove them when dropped, instead of `afterEach`.
//! - The storage owns its database, so the test reaches the same database through [`RecordingDatabase`], which shares
//!   it behind an `Arc` and records the statements its transactions run (`recordStatements`).
//! - Writes and records are JSON values in upstream's shape, read into the storage types with serde; `undefined` read
//!   results are JSON `null` in both storages' snapshots.
//! - The terminal task state's outcome is `{ status: "completed", result: 1 }` where upstream casts the invalid
//!   `{ kind: "returned", value: 1 }` to a task record (`task_states`).

use std::sync::Arc;

use chord::context::{BACKGROUND_CONTEXT, Context};
use chord::sqlite::database::{SqliteFuture, TransactionCallback, TransactionFailure};
use chord::sqlite::node::NodeSqliteDatabase;
use chord::sqlite::{SqliteDatabase, SqliteExecutor, SqliteRow, SqliteValue};
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::errors::error_message;
use pi_durable::ids::id_from_number;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_database;
use pi_durable::storage::sqlite::storage::SqliteStorage;
use pi_durable::types::{
    CommitResult, ConversationQuery, DocumentAddress, DocumentPoint, DocumentQuery, EntryQuery,
    Seq, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionQuery, TaskQuery,
};
use pi_js::AbortReason;
use serde::Serialize;
use serde_json::{Value, json};
use tempfile::TempDir;

fn context() -> &'static Context {
    &BACKGROUND_CONTEXT
}

/// A statement a transaction ran, with its parameters.
#[derive(Debug, Clone)]
struct Ran {
    sql: String,
    params: Vec<SqliteValue>,
}

type Recorded = Arc<Mutex<Vec<Ran>>>;

/// `recordStatements(db)`: `db`, shared with the test, recording the statements it and its transactions run.
struct RecordingDatabase {
    db: Arc<NodeSqliteDatabase>,
    ran: Recorded,
}

struct RecordingExecutor<E> {
    executor: E,
    ran: Recorded,
}

impl<E: std::ops::Deref<Target = X> + Send + Sync, X: SqliteExecutor + ?Sized> SqliteExecutor
    for RecordingExecutor<E>
{
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        self.ran.lock().push(Ran {
            sql: sql.to_owned(),
            params: Vec::new(),
        });
        self.executor.exec(sql)
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        self.record(sql, params);
        self.executor.run(sql, params)
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        self.record(sql, params);
        self.executor.run_counted(sql, params)
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        self.record(sql, params);
        self.executor.get(sql, params)
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        self.record(sql, params);
        self.executor.all(sql, params)
    }
}

impl<E> RecordingExecutor<E> {
    fn record(&self, sql: &str, params: &[SqliteValue]) {
        self.ran.lock().push(Ran {
            sql: sql.to_owned(),
            params: params.to_vec(),
        });
    }
}

impl RecordingDatabase {
    fn executor(&self) -> RecordingExecutor<&NodeSqliteDatabase> {
        RecordingExecutor {
            executor: &self.db,
            ran: self.ran.clone(),
        }
    }
}

impl SqliteExecutor for RecordingDatabase {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        self.executor().exec(sql)
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        self.executor().run(sql, params)
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        self.executor().run_counted(sql, params)
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        self.executor().get(sql, params)
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        self.executor().all(sql, params)
    }
}

impl SqliteDatabase for RecordingDatabase {
    fn transaction_dyn<'a>(
        &'a self,
        callback: TransactionCallback<'a>,
    ) -> BoxFuture<'a, Result<(), TransactionFailure>> {
        let ran = self.ran.clone();
        self.db.transaction_dyn(Box::new(move |transaction| {
            callback(Arc::new(RecordingExecutor {
                executor: transaction,
                ran,
            }))
        }))
    }

    fn close(&self) -> SqliteFuture<()> {
        self.db.close()
    }
}

fn record_statements(db: Arc<NodeSqliteDatabase>) -> (RecordingDatabase, Recorded) {
    let ran: Recorded = Arc::default();
    (
        RecordingDatabase {
            db,
            ran: ran.clone(),
        },
        ran,
    )
}

/// A SQLite database in a fresh directory, which lives as long as the `TempDir`.
async fn open_database() -> (TempDir, Arc<NodeSqliteDatabase>) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-sqlite-commit-")
        .tempdir()
        .unwrap();
    let db = open_node_sqlite_database(directory.path().join("storage.sqlite"), Default::default())
        .await
        .unwrap();
    (directory, Arc::new(db))
}

async fn open_storage(db: RecordingDatabase) -> SqliteStorage {
    SqliteStorage::open(db, Default::default()).await.unwrap()
}

/// Deterministic pseudo-random numbers (mulberry32), so a failing seed reproduces.
struct Random {
    state: u32,
}

impl Random {
    fn new(seed: u32) -> Self {
        Self { state: seed }
    }

    fn next(&mut self) -> f64 {
        self.state = self.state.wrapping_add(0x6d2b_79f5);
        let mut t = self.state;
        t = (t ^ (t >> 15)).wrapping_mul(t | 1);
        t ^= t.wrapping_add((t ^ (t >> 7)).wrapping_mul(t | 61));
        f64::from(t ^ (t >> 14)) / 4_294_967_296.0
    }

    fn int(&mut self, max: usize) -> usize {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let value = (self.next() * max as f64).floor() as usize;
        value
    }

    fn pick<T: Clone>(&mut self, values: &[T]) -> T {
        values[self.int(values.len())].clone()
    }

    fn chance(&mut self, p: f64) -> bool {
        self.next() < p
    }
}

/// What the generator has proposed so far: the pools later writes reuse, valid or not.
struct World {
    next_id: u64,
    conversations: Vec<u64>,
    entries: Vec<u64>,
    tasks: Vec<u64>,
    submissions: Vec<u64>,
    /// Each document's ID and its `DocumentCreate` record.
    documents: Vec<(u64, Value)>,
    seqs: Vec<u64>,
    /// The documents the current call created or changed, with the version it gave them last, and the addresses it
    /// retired: later batches of the call target them, so batches depend on the ones before them in the same call.
    call: IndexMap<u64, u64>,
    retired: Vec<Value>,
}

/// `TASK_STATES`. Upstream's terminal state has the outcome `{ kind: "returned", value: 1 }`, which a `TaskOutcome`
/// cannot hold; the terminal state here completes with the result 1, which both storages keep the same way.
fn task_states() -> [Value; 3] {
    [
        json!({ "status": "pending", "checkpoint": { "phase": "ready" } }),
        json!({ "status": "running", "checkpoint": { "phase": "ready" } }),
        json!({ "status": "terminal", "outcome": { "status": "completed", "result": 1 } }),
    ]
}

fn fresh(world: &mut World) -> u64 {
    let id = world.next_id;
    world.next_id += 1;
    id
}

/// Any ID the world knows, of any table: a write reusing it is often refused.
fn any_id(world: &mut World, rng: &mut Random) -> u64 {
    let pools: Vec<Vec<u64>> = [
        world.conversations.clone(),
        world.entries.clone(),
        world.tasks.clone(),
        world.submissions.clone(),
        world.documents.iter().map(|(id, _)| *id).collect(),
    ]
    .into_iter()
    .filter(|pool| !pool.is_empty())
    .collect();
    if pools.is_empty() {
        return fresh(world);
    }
    let pool = rng.pick(&pools);
    rng.pick(&pool)
}

/// `{ ...record, id }`: the record with its `id` replaced in place.
fn with_id(record: &Value, id: u64) -> Value {
    let mut record = record.clone();
    record["id"] = json!(id);
    record
}

fn random_address(world: &World, rng: &mut Random, id: u64) -> Value {
    let kind = rng.pick(&["a", "b"]);
    let key = if rng.chance(0.5) {
        None
    } else {
        Some(rng.pick(&["x", "y"]))
    };
    let mut base = json!({ "id": id, "kind": kind });
    if let Some(key) = key {
        base["key"] = json!(key);
    }
    let scope = rng.int(3);
    if scope == 0 {
        base["scope"] = json!({ "kind": "session" });
        return base;
    }
    if scope == 1 && !world.tasks.is_empty() {
        base["scope"] = json!({ "kind": "task", "taskId": rng.pick(&world.tasks) });
        return base;
    }
    let conversation_id = rng.pick(&world.conversations);
    base["scope"] = json!({ "kind": "conversation", "conversationId": conversation_id });
    if rng.chance(0.5) {
        base["history"] = json!("latest");
        base["fork"] = json!("current");
    } else {
        base["history"] = json!("rewindable");
        base["fork"] = json!("asOf");
    }
    base
}

fn random_content(rng: &mut Random, version: u64) -> Value {
    if rng.chance(0.4) {
        let version = if rng.chance(0.8) {
            version
        } else {
            version + 1
        };
        let n = rng.int(100);
        let at = rng.int(5);
        json!({ "kind": "base", "version": version, "value": { "n": n, "at": at } })
    } else {
        let version = if rng.chance(0.85) {
            version
        } else {
            version + 1
        };
        json!({ "kind": "delta", "version": version, "ops": [["s", ["n"], rng.int(100)]] })
    }
}

async fn current_document(reference: &MemoryStorage, id: u64) -> Option<StoredDocument> {
    reference
        .document(id_from_number(id), DocumentPoint::Current, context())
        .await
        .unwrap()
}

/// One random write, biased toward valid ones, with `reference` telling which documents are live.
fn random_write<'a>(
    world: &'a mut World,
    rng: &'a mut Random,
    reference: &'a MemoryStorage,
) -> BoxFuture<'a, Value> {
    Box::pin(async move {
        match rng.int(9) {
            0 => {
                let id = if rng.chance(0.85) {
                    fresh(world)
                } else {
                    any_id(world, rng)
                };
                world.conversations.push(id);
                json!({ "type": "conversation", "value": { "id": id } })
            }
            1 | 2 => {
                let id = if rng.chance(0.9) {
                    fresh(world)
                } else {
                    any_id(world, rng)
                };
                world.entries.push(id);
                let head = (rng.chance(0.2) && !world.entries.is_empty())
                    .then(|| rng.pick(&world.entries));
                let mut value = json!({
                    "id": id,
                    "conversationId": rng.pick(&world.conversations),
                    "kind": "note",
                    "data": rng.int(1000),
                });
                if let Some(head) = head {
                    value["head"] = json!(head);
                }
                json!({ "type": "entry", "value": value })
            }
            3 => {
                let id = if !world.tasks.is_empty() && rng.chance(0.6) {
                    rng.pick(&world.tasks)
                } else if rng.chance(0.9) {
                    fresh(world)
                } else {
                    any_id(world, rng)
                };
                world.tasks.push(id);
                let task = json!({
                    "id": id,
                    "conversationId": rng.pick(&world.conversations),
                    "kind": rng.pick(&["t.one", "t.two"]),
                    "version": 1,
                    "input": { "value": rng.int(10) },
                    "state": rng.pick(&task_states()),
                    "background": rng.chance(0.5),
                    "abortRequested": rng.chance(0.2),
                });
                json!({ "type": "task", "value": task })
            }
            4 => {
                let id = if !world.submissions.is_empty() && rng.chance(0.5) {
                    rng.pick(&world.submissions)
                } else if rng.chance(0.9) {
                    fresh(world)
                } else {
                    any_id(world, rng)
                };
                world.submissions.push(id);
                // One request ID per submission: storages differ on duplicates, which the Session never writes.
                let request_id = rng.chance(0.5).then(|| format!("r{id}"));
                let mut value = json!({
                    "id": id,
                    "conversationId": rng.pick(&world.conversations),
                    "type": "input",
                    "status": "queued",
                });
                if let Some(request_id) = request_id {
                    value["requestId"] = json!(request_id);
                }
                json!({ "type": "submission", "value": value })
            }
            5 => {
                let id = if rng.chance(0.9) {
                    fresh(world)
                } else {
                    any_id(world, rng)
                };
                // Often at an address the call retired or another document has: the address's live count decides.
                let record = if !world.retired.is_empty() && rng.chance(0.5) {
                    with_id(&rng.pick(&world.retired), id)
                } else if !world.documents.is_empty() && rng.chance(0.3) {
                    with_id(&rng.pick(&world.documents).1, id)
                } else {
                    random_address(world, rng, id)
                };
                world.documents.push((id, record.clone()));
                world.call.insert(id, 1);
                json!({
                    "type": "document.create",
                    "record": record,
                    "content": { "kind": "base", "version": 1, "value": { "n": 0, "at": 0 } },
                })
            }
            6 | 7 => {
                if world.documents.is_empty() {
                    return random_write(world, rng, reference).await;
                }
                let id = if !world.call.is_empty() && rng.chance(0.4) {
                    let keys: Vec<u64> = world.call.keys().copied().collect();
                    rng.pick(&keys)
                } else {
                    pick_document(rng, reference, &world.documents).await.0
                };
                if rng.chance(0.25) {
                    let record = world
                        .documents
                        .iter()
                        .find(|(document, _)| *document == id)
                        .expect("a picked document is in the world")
                        .1
                        .clone();
                    world.retired.push(record);
                    world.call.shift_remove(&id);
                    return json!({ "type": "document.retire", "id": id });
                }
                let version = match world.call.get(&id) {
                    Some(version) => *version,
                    None => current_document(reference, id)
                        .await
                        .map_or(1, |stored| u64::from(stored.version)),
                };
                let content = random_content(rng, version);
                world.call.insert(id, content["version"].as_u64().unwrap());
                json!({ "type": "document.change", "id": id, "content": content })
            }
            _ => {
                let sources: Vec<(u64, Value)> = world
                    .documents
                    .iter()
                    .filter(|(_, record)| record["scope"]["kind"] == "conversation")
                    .cloned()
                    .collect();
                if sources.is_empty() {
                    return random_write(world, rng, reference).await;
                }
                let source = pick_document(rng, reference, &sources).await;
                let id = fresh(world);
                let conversation_id = rng.pick(&world.conversations);
                let record = if rng.chance(0.85) {
                    let mut record = with_id(&source.1, id);
                    record["scope"] =
                        json!({ "kind": "conversation", "conversationId": conversation_id });
                    record
                } else {
                    random_address(world, rng, id)
                };
                world.documents.push((id, record.clone()));
                let historical = if source.1["history"] == "rewindable" {
                    0.4
                } else {
                    0.05
                };
                let at = if !world.seqs.is_empty() && rng.chance(historical) {
                    json!(rng.pick(&world.seqs))
                } else {
                    json!("current")
                };
                json!({ "type": "document.copy", "record": record, "source": { "id": source.0, "at": at } })
            }
        }
    })
}

/// A document's replacement in one batch: a new incarnation at its address and its retirement, in either order, so the
/// address's current incarnation changes within the batch.
async fn replacement(world: &mut World, rng: &mut Random, reference: &MemoryStorage) -> Vec<Value> {
    if world.documents.is_empty() {
        return Vec::new();
    }
    let target = pick_document(rng, reference, &world.documents).await;
    let id = fresh(world);
    let record = with_id(&target.1, id);
    world.documents.push((id, record.clone()));
    world.call.insert(id, 1);
    world.call.shift_remove(&target.0);
    world.retired.push(target.1.clone());
    let mut pair = vec![
        json!({
            "type": "document.create",
            "record": record,
            "content": { "kind": "base", "version": 1, "value": { "n": 0, "at": 0 } },
        }),
        json!({ "type": "document.retire", "id": target.0 }),
    ];
    if !rng.chance(0.5) {
        pair.reverse();
    }
    pair
}

/// One of `documents`, mostly a live one (as `reference` stores it).
async fn pick_document(
    rng: &mut Random,
    reference: &MemoryStorage,
    documents: &[(u64, Value)],
) -> (u64, Value) {
    if rng.chance(0.15) {
        return rng.pick(documents);
    }
    let mut live = Vec::new();
    for document in documents {
        if current_document(reference, document.0).await.is_some() {
            live.push(document.clone());
        }
    }
    if live.is_empty() {
        rng.pick(documents)
    } else {
        rng.pick(&live)
    }
}

/// A read's result, or its error's message: both storages must agree on either.
fn settle<T: Serialize>(read: Result<T, AbortReason>) -> Value {
    match read {
        Ok(value) => json!({ "value": value }),
        Err(error) => json!({ "error": error_message(&error) }),
    }
}

fn stored_entry(stored: Option<StoredEntry>) -> Value {
    stored.map_or(
        Value::Null,
        |stored| json!({ "entry": stored.entry, "commitSeq": stored.commit_seq }),
    )
}

/// `[...new Set(values)]`.
fn unique(values: &[u64]) -> Vec<u64> {
    let mut seen = indexmap::IndexSet::new();
    for value in values {
        seen.insert(*value);
    }
    seen.into_iter().collect()
}

fn query<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Everything a storage exposes about the world's records, at `"current"` and at `seqs`.
async fn snapshot(storage: &dyn Storage, world: &World, seqs: &[u64]) -> Value {
    let all = 10_000;
    let document_ids = unique(
        &world
            .documents
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
    );
    let mut scopes = vec![json!({ "kind": "session" })];
    scopes.extend(world.conversations.iter().map(
        |conversation_id| json!({ "kind": "conversation", "conversationId": conversation_id }),
    ));
    scopes.extend(
        world
            .tasks
            .iter()
            .map(|task_id| json!({ "kind": "task", "taskId": task_id })),
    );
    let conversations = storage
        .scan_conversations(&ConversationQuery::default(), all, None, context())
        .await
        .unwrap()
        .items;
    let mut entries = Vec::new();
    for id in unique(&world.entries) {
        entries.push(settle(
            storage
                .entry(id_from_number(id), context())
                .await
                .map(stored_entry),
        ));
    }
    let mut transcripts = Vec::new();
    for conversation_id in unique(&world.conversations) {
        let entries: EntryQuery =
            query(json!({ "conversationId": conversation_id, "order": "ascending" }));
        transcripts.push(settle(
            storage.scan_entries(&entries, all, None, context()).await,
        ));
    }
    let tasks = storage
        .scan_tasks(&TaskQuery::default(), all, None, context())
        .await
        .unwrap()
        .items;
    let submissions = storage
        .scan_submissions(&SubmissionQuery::default(), all, None, context())
        .await
        .unwrap()
        .items;
    let mut requests = Vec::new();
    for conversation_id in unique(&world.conversations) {
        for id in unique(&world.submissions) {
            requests.push(settle(
                storage
                    .submission_by_request(
                        id_from_number(conversation_id),
                        &format!("r{id}"),
                        context(),
                    )
                    .await,
            ));
        }
    }
    let mut documents = Vec::new();
    for id in document_ids {
        let points = std::iter::once(DocumentPoint::Current)
            .chain(seqs.iter().map(|seq| DocumentPoint::Seq(Seq(*seq))));
        for at in points {
            documents.push(settle(
                storage.document(id_from_number(id), at, context()).await,
            ));
        }
    }
    let mut scanned = Vec::new();
    for scope in scopes {
        let scan: DocumentQuery = query(json!({ "scope": scope, "at": "current" }));
        scanned.push(settle(
            storage.scan_documents(&scan, all, None, context()).await,
        ));
    }
    let mut addresses = Vec::new();
    for (_, record) in &world.documents {
        let mut address = json!({ "kind": record["kind"], "scope": record["scope"] });
        if let Some(key) = record.get("key") {
            address["key"] = key.clone();
        }
        let address: DocumentAddress = query(address);
        addresses.push(settle(
            storage
                .find_document(&address, DocumentPoint::Current, context())
                .await,
        ));
    }
    json!({
        "conversations": conversations,
        "entries": entries,
        "transcripts": transcripts,
        "tasks": tasks,
        "submissions": submissions,
        "requests": requests,
        "documents": documents,
        "scopes": scanned,
        "addresses": addresses,
    })
}

fn rows_json(rows: &[SqliteRow]) -> Value {
    Value::Array(rows.iter().map(SqliteRow::to_json).collect())
}

/// Every row of a SQLite storage's tables, in key order: also what reads do not show, such as the revisions a
/// current-only document dropped.
async fn dump_tables(db: &NodeSqliteDatabase) -> Value {
    let tables = [
        "durable_metadata",
        "record_ids",
        "conversations",
        "entries",
        "tasks",
        "submissions",
        "documents",
        "document_revisions",
    ];
    let mut dump = serde_json::Map::new();
    for table in tables {
        let rows = db
            .all(&format!("SELECT * FROM {table} ORDER BY 1, 2"), &[])
            .await
            .unwrap();
        dump.insert(table.to_owned(), rows_json(&rows));
    }
    Value::Object(dump)
}

/// The revisions a current-only document should have dropped, which no read shows: one older than its latest base, or
/// any once it is retired.
async fn stale_revisions(db: &NodeSqliteDatabase) -> Value {
    rows_json(
        &db.all(
            "SELECT revision.document_id, revision.seq FROM document_revisions AS revision
			JOIN documents AS document ON document.id = revision.document_id
			WHERE (document.scope_kind != 'conversation' OR json_extract(document.record, '$.history') = 'latest')
			AND (document.retired_at IS NOT NULL OR revision.seq < (
				SELECT MAX(seq) FROM document_revisions WHERE document_id = revision.document_id AND kind = 'base'
			))",
            &[],
        )
        .await
        .unwrap(),
    )
}

fn stored_of(result: &CommitResult) -> usize {
    match result {
        CommitResult::Stored { stored } | CommitResult::Refused { stored, .. } => *stored,
    }
}

/// Commits `batches` one call each until one is refused: what one call of all of them must store.
async fn commit_each(storage: &dyn Storage, batches: &[Vec<StorageWrite>]) {
    for batch in batches {
        let result = storage
            .commit(std::slice::from_ref(batch), &mut |_, _| {}, context())
            .await
            .unwrap();
        if stored_of(&result) == 0 {
            return;
        }
    }
}

/// What `commitOutcome` returns: the stored count, refused or not, and the receipts.
#[derive(Debug, Clone, PartialEq)]
struct Outcome {
    stored: usize,
    refused: bool,
    receipts: Vec<(usize, Seq)>,
}

/// Commits `batches` and returns what the call reported: stored count, refused or not, and the receipts.
async fn commit_outcome(storage: &dyn Storage, batches: &[Vec<StorageWrite>]) -> Outcome {
    let mut receipts: Vec<(usize, Seq)> = Vec::new();
    let result = storage
        .commit(
            batches,
            &mut |index, seq| receipts.push((index, seq)),
            context(),
        )
        .await
        .unwrap();
    Outcome {
        stored: stored_of(&result),
        refused: matches!(result, CommitResult::Refused { .. }),
        receipts,
    }
}

fn to_writes(batches: &[Vec<Value>]) -> Vec<Vec<StorageWrite>> {
    serde_json::from_value(json!(batches)).unwrap()
}

mod sqlitestorage_batch_commits_against_the_memory_reference {
    use super::*;
    use pretty_assertions::assert_eq;

    /// `agrees with MemoryStorage on random batch calls (seed ${seed})`.
    async fn agrees_with_memorystorage_on_random_batch_calls(seed: u32) {
        let mut rng = Random::new(seed);
        let reference = MemoryStorage::new();
        let (_grouped_directory, grouped_db) = open_database().await;
        let sqlite = open_storage(record_statements(grouped_db.clone()).0).await;
        // The same batches, one call each: a group must leave exactly the rows its batches leave alone.
        let (_single_directory, single_db) = open_database().await;
        let single = open_storage(record_statements(single_db.clone()).0).await;
        let mut world = World {
            next_id: 2,
            conversations: vec![1],
            entries: Vec::new(),
            tasks: Vec::new(),
            submissions: Vec::new(),
            documents: Vec::new(),
            seqs: Vec::new(),
            call: IndexMap::new(),
            retired: Vec::new(),
        };
        let root = to_writes(&[vec![
            json!({ "type": "conversation", "value": { "id": 1 } }),
        ]]);
        assert_eq!(
            commit_outcome(&sqlite, &root).await,
            commit_outcome(&reference, &root).await
        );
        commit_each(&single, &root).await;
        let mut refusals = 0;
        let mut prefixes = 0;
        let mut groups = 0;
        for round in 0..120 {
            let mut batches: Vec<Vec<Value>> = Vec::new();
            world.call.clear();
            world.retired.clear();
            let count = 1 + rng.int(6);
            for _ in 0..count {
                let mut writes: Vec<Value> = Vec::new();
                let size = 1 + rng.int(4);
                for _ in 0..size {
                    writes.push(random_write(&mut world, &mut rng, &reference).await);
                }
                if rng.chance(0.2) {
                    writes.extend(replacement(&mut world, &mut rng, &reference).await);
                }
                batches.push(writes);
            }
            let typed = to_writes(&batches);
            let expected = commit_outcome(&reference, &typed).await;
            let actual = commit_outcome(&sqlite, &typed).await;
            assert_eq!(
                actual,
                expected,
                "round {round}: {}",
                pi_js::stringify(&json!(batches))
            );
            commit_each(&single, &typed).await;
            assert_eq!(
                dump_tables(&grouped_db).await,
                dump_tables(&single_db).await,
                "round {round} tables"
            );
            assert_eq!(
                stale_revisions(&grouped_db).await,
                json!([]),
                "round {round} revisions"
            );
            if expected.refused {
                refusals += 1;
            }
            if expected.refused && expected.stored > 0 {
                prefixes += 1;
            }
            if !expected.refused && batches.len() > 1 {
                groups += 1;
            }
            world
                .seqs
                .extend(expected.receipts.iter().map(|(_, seq)| seq.0));
            let seqs = if world.seqs.is_empty() {
                Vec::new()
            } else {
                vec![world.seqs[rng.int(world.seqs.len())]]
            };
            assert_eq!(
                snapshot(&sqlite, &world, &seqs).await,
                snapshot(&reference, &world, &seqs).await,
                "round {round}"
            );
        }
        assert_eq!(
            snapshot(&sqlite, &world, &world.seqs).await,
            snapshot(&reference, &world, &world.seqs).await
        );
        // The generator must exercise every path: refusals, refused prefixes, accepted groups.
        assert!(refusals > 10, "{refusals} refusals");
        assert!(prefixes > 10, "{prefixes} refused prefixes");
        assert!(groups > 10, "{groups} accepted groups");
        sqlite.close(context()).await.unwrap();
        single.close(context()).await.unwrap();
        reference.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn agrees_with_memorystorage_on_random_batch_calls_seed_1() {
        agrees_with_memorystorage_on_random_batch_calls(1).await;
    }

    #[tokio::test]
    async fn agrees_with_memorystorage_on_random_batch_calls_seed_2() {
        agrees_with_memorystorage_on_random_batch_calls(2).await;
    }

    #[tokio::test]
    async fn agrees_with_memorystorage_on_random_batch_calls_seed_3() {
        agrees_with_memorystorage_on_random_batch_calls(3).await;
    }

    #[tokio::test]
    async fn agrees_with_memorystorage_on_random_batch_calls_seed_4() {
        agrees_with_memorystorage_on_random_batch_calls(4).await;
    }

    #[tokio::test]
    async fn agrees_with_memorystorage_on_random_batch_calls_seed_5() {
        agrees_with_memorystorage_on_random_batch_calls(5).await;
    }

    #[tokio::test]
    async fn agrees_with_memorystorage_on_random_batch_calls_seed_6() {
        agrees_with_memorystorage_on_random_batch_calls(6).await;
    }
}

mod sqlitestorage_batch_commit_statements {
    use super::*;
    use pretty_assertions::assert_eq;

    /// What `groupOf` returns: the statements of the second call, and the database.
    struct Group {
        statements: Vec<Ran>,
        database: Arc<NodeSqliteDatabase>,
        _directory: TempDir,
    }

    /// One call of `count` batches, each a document delta and an entry (as a Session turn writes), after a call that
    /// creates the documents: the statements of the second call, and the database.
    async fn group_of(count: usize, data: Value) -> Group {
        let (directory, database) = open_database().await;
        let (recording, ran) = record_statements(database.clone());
        let storage = open_storage(recording).await;
        let mut setup = vec![json!({ "type": "conversation", "value": { "id": 1 } })];
        let mut documents = Vec::new();
        for _ in 0..count {
            let id = storage.mint_id().await.unwrap();
            documents.push(id);
            setup.push(json!({
                "type": "document.create",
                "record": { "id": id, "kind": "counter", "scope": { "kind": "session" }, "key": id.to_string() },
                "content": { "kind": "base", "version": 1, "value": { "n": 0 } },
            }));
        }
        storage
            .commit(&to_writes(&[setup]), &mut |_, _| {}, context())
            .await
            .unwrap();
        let mut batches = Vec::new();
        for id in documents {
            let entry_id = storage.mint_id().await.unwrap();
            batches.push(vec![
                json!({ "type": "document.change", "id": id, "content": { "kind": "delta", "version": 1, "ops": [["s", ["n"], 1]] } }),
                json!({
                    "type": "entry",
                    "value": { "id": entry_id, "conversationId": 1, "kind": "note", "data": data },
                }),
            ]);
        }
        let before = ran.lock().len();
        let result = storage
            .commit(&to_writes(&batches), &mut |_, _| {}, context())
            .await
            .unwrap();
        assert_eq!(stored_of(&result), count);
        let statements = ran.lock()[before..].to_vec();
        Group {
            statements,
            database,
            _directory: directory,
        }
    }

    fn sql_of(statements: &[Ran]) -> Vec<String> {
        statements
            .iter()
            .map(|statement| statement.sql.clone())
            .collect()
    }

    fn entry_inserts(statements: &[Ran]) -> Vec<&Ran> {
        statements
            .iter()
            .filter(|statement| statement.sql.starts_with("INSERT INTO entries"))
            .collect()
    }

    #[tokio::test]
    async fn runs_the_same_eight_statements_for_one_batch_and_for_a_group_of_150() {
        // Metadata read, three check reads (IDs, documents, latest versions), three inserts, metadata write.
        assert_eq!(group_of(1, json!(0)).await.statements.len(), 8);
        let group = group_of(150, json!(0)).await;
        assert_eq!(group.statements.len(), 8);
        // One SQL text per table whatever the group's size: prepared statements are reused.
        assert_eq!(
            sql_of(&group.statements),
            sql_of(&group_of(3, json!(0)).await.statements)
        );
    }

    #[tokio::test]
    async fn splits_the_json_array_of_small_rows_only_by_size_at_most_512_ki_characters_each() {
        // 100 entries of 7,000 characters: under the large-row bound each, 700 K characters together.
        let Group { statements, .. } = group_of(100, json!("x".repeat(7_000))).await;
        let inserts = entry_inserts(&statements);
        assert_eq!(
            inserts
                .iter()
                .map(|statement| statement.sql.contains("json_each"))
                .collect::<Vec<_>>(),
            [true, true]
        );
        assert!(inserts.iter().all(|statement| {
            let SqliteValue::Text(array) = &statement.params[0] else {
                return false;
            };
            pi_js::utf16_len(array) <= 512 * 1024
        }));
        assert_eq!(statements.len(), 9);
    }

    #[tokio::test]
    async fn binds_rows_with_much_text_column_by_column_1_2_4_rows_per_statement_within_100_parameters()
     {
        // Records full of quotes, which a JSON array would escape a second time: 2 of 400,000 quotes, then 19 of 10,000.
        let quotes = "\"".repeat(400_000);
        let Group {
            statements,
            database,
            _directory,
        } = group_of(2, json!(quotes)).await;
        let inserts = entry_inserts(&statements);
        assert_eq!(
            inserts
                .iter()
                .map(|statement| statement.params.len())
                .collect::<Vec<_>>(),
            [10]
        );
        let rows = database
            .all("SELECT record FROM entries", &[])
            .await
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| {
                    let record: Value =
                        serde_json::from_str(row.get("record").unwrap().as_str().unwrap()).unwrap();
                    record["data"] == json!(quotes)
                })
                .collect::<Vec<_>>(),
            [true, true]
        );
        // 19 rows of 5 cells: 16 + 2 + 1, the largest power of two within 100 parameters first.
        let many = group_of(19, json!("\"".repeat(10_000))).await.statements;
        assert_eq!(
            entry_inserts(&many)
                .iter()
                .map(|statement| statement.params.len())
                .collect::<Vec<_>>(),
            [80, 10, 5]
        );
    }

    #[tokio::test]
    async fn reads_and_writes_through_indexes_no_statement_of_a_call_scans_a_stored_table() {
        let (_directory, database) = open_database().await;
        let (recording, ran) = record_statements(database.clone());
        let storage = open_storage(recording).await;
        let record = |id: u64| {
            json!({
                "id": id,
                "kind": "plan",
                "scope": { "kind": "conversation", "conversationId": 1 },
                "history": "latest",
                "fork": "current",
            })
        };
        let first = storage.mint_id().await.unwrap();
        let second = storage.mint_id().await.unwrap();
        storage
            .commit(
                &to_writes(&[
                    vec![json!({ "type": "conversation", "value": { "id": 1 } })],
                    vec![json!({
                        "type": "document.create",
                        "record": record(first),
                        "content": { "kind": "base", "version": 1, "value": { "n": 0 } },
                    })],
                ]),
                &mut |_, _| {},
                context(),
            )
            .await
            .unwrap();
        let before = ran.lock().len();
        let entry_id = storage.mint_id().await.unwrap();
        // Every read and write the batch path has: IDs, documents, versions, addresses, the upsert, revision drops.
        storage
            .commit(
                &to_writes(&[
                    vec![json!({ "type": "document.change", "id": first, "content": { "kind": "delta", "version": 1, "ops": [["s", ["n"], 1]] } })],
                    vec![
                        json!({ "type": "document.change", "id": first, "content": { "kind": "base", "version": 1, "value": { "n": 2 } } }),
                        json!({ "type": "entry", "value": { "id": entry_id, "conversationId": 1, "kind": "note" } }),
                    ],
                    vec![
                        json!({ "type": "document.retire", "id": first }),
                        json!({ "type": "document.create", "record": record(second), "content": { "kind": "base", "version": 1, "value": {} } }),
                    ],
                ]),
                &mut |_, _| {},
                context(),
            )
            .await
            .unwrap();
        let batched: Vec<Ran> = ran.lock()[before..]
            .iter()
            .filter(|statement| statement.sql.contains("json_each"))
            .cloned()
            .collect();
        assert!(batched.len() > 5, "{} batched statements", batched.len());
        for Ran { sql, params } in batched {
            let plan = database
                .all(&format!("EXPLAIN QUERY PLAN {sql}"), &params)
                .await
                .unwrap();
            let scans: Vec<String> = plan
                .iter()
                .map(|row| row.get("detail").unwrap().as_str().unwrap().to_owned())
                .filter(|detail| detail.starts_with("SCAN") && !detail.contains("VIRTUAL TABLE"))
                .collect();
            assert_eq!(scans, Vec::<String>::new(), "{sql}");
        }
        storage.close(context()).await.unwrap();
    }
}

mod sqlitestorage_batch_commit_regressions {
    use super::*;
    use pretty_assertions::assert_eq;

    /// `refuses a third incarnation after a replacement in an earlier batch of the call (${order})`.
    async fn refuses_a_third_incarnation_after_a_replacement(creation_first: bool) {
        // Review finding: retiring A after creating B in one batch must leave B the address's current incarnation.
        let (_directory, database) = open_database().await;
        let storages: Vec<Box<dyn Storage>> = vec![
            Box::new(MemoryStorage::new()),
            Box::new(open_storage(record_statements(database).0).await),
        ];
        let mut outcomes = Vec::new();
        for storage in &storages {
            let create = |n: u64| {
                json!({
                    "type": "document.create",
                    "record": { "id": n, "kind": "slot", "scope": { "kind": "session" } },
                    "content": { "kind": "base", "version": 1, "value": {} },
                })
            };
            storage
                .commit(&to_writes(&[vec![create(10)]]), &mut |_, _| {}, context())
                .await
                .unwrap();
            let mut replace = vec![create(11), json!({ "type": "document.retire", "id": 10 })];
            if !creation_first {
                replace.reverse();
            }
            let result = storage
                .commit(
                    &to_writes(&[replace, vec![create(12)]]),
                    &mut |_, _| {},
                    context(),
                )
                .await
                .unwrap();
            outcomes.push(json!({
                "stored": stored_of(&result),
                "refused": match &result {
                    CommitResult::Refused { refused, .. } => format!("Error: {}", error_message(refused)),
                    CommitResult::Stored { .. } => "undefined".to_owned(),
                },
            }));
        }
        assert_eq!(
            outcomes[1],
            json!({ "stored": 1, "refused": "Error: Document address already has a current incarnation" })
        );
        assert_eq!(outcomes[1], outcomes[0]);
        for storage in &storages {
            storage.close(context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn refuses_a_third_incarnation_after_a_replacement_in_an_earlier_batch_of_the_call_creation_first()
     {
        refuses_a_third_incarnation_after_a_replacement(true).await;
    }

    #[tokio::test]
    async fn refuses_a_third_incarnation_after_a_replacement_in_an_earlier_batch_of_the_call_retirement_first()
     {
        refuses_a_third_incarnation_after_a_replacement(false).await;
    }
}
