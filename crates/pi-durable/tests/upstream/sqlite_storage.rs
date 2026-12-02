//! Port of packages/durable/test/sqlite-storage.test.ts at upstream 0b251093e.
//!
//! `registerStorageConformance` registers the storage conformance suite twice, under `describe("SqliteStorage")` and
//! `describe("SqliteStorage across reopen")`. Rust's test harness cannot register tests at run time, so a
//! [`CollectingRunner`] collects the cases, and the modules `sqlitestorage` and `sqlitestorage_across_reopen` have one
//! test per case that runs it by name, as memory_storage.rs does for `MemoryStorage`.
//!
//! Deviations from upstream:
//! - Each test keeps its temporary directory in a `TempDir`, which removes it when dropped, instead of `afterEach`.
//! - `new DatabaseSync(path)` beside the storage is a rusqlite `Connection` on the same file.
//! - "rolls SQL rows and sequence allocation back as one transaction": Rust values cannot be circular, so no record
//!   fails to encode. The task's insert fails instead, with the message `JSON.stringify` throws for a circular input,
//!   through a database that fails that statement; the entry's insert ran before it in the same transaction.
//! - `faultyDatabase`'s failures are `Err(SqliteError)` futures: Rust has no synchronous throw or `undefined`
//!   rejection, so those cases fail with an error of that name.
//! - `compileCounting` is ported here from packages/chord/test/sqlite/helpers.ts, which is chord's test helper and not
//!   reachable from this test target.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::{BACKGROUND_CONTEXT, Context};
use chord::sqlite::database::{SqliteFuture, TransactionCallback, TransactionFailure};
use chord::sqlite::node::{
    DatabaseSync, DatabaseSyncOptions, NodeSqliteDatabase, NodeSqliteDatabaseOptions,
    NodeSqliteMode,
};
use chord::sqlite::{SqliteDatabase, SqliteError, SqliteExecutor, SqliteRow, SqliteValue};
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::errors::error_message;
use pi_durable::ids::id_from_number;
use pi_durable::storage::sqlite::node::{
    NodeSqliteStorageOptions, open_node_sqlite_database, open_node_sqlite_storage,
};
use pi_durable::storage::sqlite::{SqliteStorage, SqliteStorageOptions};
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::testing::runner::{CollectingRunner, register_storage_conformance};
use pi_durable::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, EntryId, EntryQuery, EntryRecord,
    HeadMarker, Page, ROOT_CONVERSATION_ID, Seq, Storage, StorageWrite, StoredDocument,
    StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use pi_js::AbortReason;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use tempfile::TempDir;

fn context() -> &'static Context {
    &BACKGROUND_CONTEXT
}

fn temp_directory() -> TempDir {
    tempfile::Builder::new()
        .prefix("pi-durable-sqlite-")
        .tempdir()
        .unwrap()
}

/// A storage in a fresh directory, which lives as long as `_directory`.
struct Created {
    storage: SqliteStorage,
    path: PathBuf,
    _directory: TempDir,
}

async fn create_sqlite_storage(options: NodeSqliteDatabaseOptions) -> Created {
    let directory = temp_directory();
    let path = directory.path().join("storage.sqlite");
    let storage = open_node_sqlite_storage(
        &path,
        NodeSqliteStorageOptions {
            database: options,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    Created {
        storage,
        path,
        _directory: directory,
    }
}

/// Closes and reopens its storage after every commit, so every read after a commit reads the reopened file.
struct ReopeningStorage {
    current: Mutex<Arc<SqliteStorage>>,
    path: PathBuf,
    options: NodeSqliteStorageOptions,
    closed: AtomicBool,
}

impl ReopeningStorage {
    fn new(current: SqliteStorage, path: PathBuf, options: NodeSqliteStorageOptions) -> Self {
        Self {
            current: Mutex::new(Arc::new(current)),
            path,
            options,
            closed: AtomicBool::new(false),
        }
    }

    fn current(&self) -> Arc<SqliteStorage> {
        self.current.lock().clone()
    }
}

#[async_trait]
impl Storage for ReopeningStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let current = self.current();
        if self.closed.load(Ordering::SeqCst) {
            return current.commit(batches, receive, commit_context).await;
        }
        let result = current.commit(batches, receive, commit_context).await;
        current.close(context()).await?;
        let reopened = open_node_sqlite_storage(&self.path, self.options.clone()).await?;
        *self.current.lock() = Arc::new(reopened);
        result
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.current().mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        read_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.current().conversation(id, read_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.current()
            .scan_conversations(query, limit, cursor, read_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        read_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.current().entry(id, read_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        read_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.current()
            .entry_in(conversation_id, id, read_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at: Option<EntryId>,
        read_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.current()
            .find_latest_head_marker(conversation_id, at, read_context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.current()
            .scan_entries(query, limit, cursor, read_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        read_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.current().task(id, read_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.current()
            .scan_tasks(query, limit, cursor, read_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        read_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.current().submission(id, read_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.current()
            .scan_submissions(query, limit, cursor, read_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        read_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.current()
            .submission_by_request(conversation_id, request_id, read_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        read_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.current()
            .find_document(address, at, read_context)
            .await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        read_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.current().document(id, at, read_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        read_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.current()
            .scan_documents(query, limit, cursor, read_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.current().close(close_context).await
    }
}

macro_rules! conformance_cases {
    ($($test:ident => $name:literal,)*) => {
        const CASES: &[&str] = &[$($name),*];

        $(
            #[tokio::test(flavor = "multi_thread")]
            async fn $test() {
                run($name).await;
            }
        )*
    };
}

/// Runs the conformance case `name` of `runner`'s suite `suite`.
async fn run_case(runner: CollectingRunner, suite: &str, name: &str) {
    let full_name = format!("{suite} > {name}");
    let case = runner
        .cases()
        .into_iter()
        .find(|case| case.name == full_name)
        .unwrap_or_else(|| panic!("no conformance case {full_name:?}"));
    if let Err(error) = (case.run)().await {
        panic!("{full_name}: {}", error_message(&error));
    }
}

fn case_names(runner: CollectingRunner) -> Vec<String> {
    runner.cases().into_iter().map(|case| case.name).collect()
}

mod sqlitestorage {
    use super::*;
    use pretty_assertions::assert_eq;

    fn runner() -> CollectingRunner {
        let runner = CollectingRunner::new();
        register_storage_conformance(
            &runner,
            "SqliteStorage",
            Arc::new(|use_storage| {
                Box::pin(async move {
                    let created = create_sqlite_storage(Default::default()).await;
                    let storage: Arc<dyn Storage> = Arc::new(created.storage);
                    let result = use_storage(storage.clone()).await;
                    drop(storage.close(context()).await);
                    result
                })
            }),
        );
        runner
    }

    async fn run(name: &str) {
        run_case(runner(), "SqliteStorage", name).await;
    }

    #[test]
    fn registers_every_case() {
        let expected: Vec<String> = CASES
            .iter()
            .map(|name| format!("SqliteStorage > {name}"))
            .collect();
        assert_eq!(case_names(runner()), expected);
    }

    conformance_cases! {
        reserves_id_1_for_the_immutable_root_conversation =>
            "reserves ID 1 for the immutable root conversation",
        receives_a_durable_commit_once_before_resolving_and_never_a_refused_one =>
            "receives a durable commit once before resolving, and never a refused one",
        commits_mixed_table_writes_atomically_and_rolls_all_of_them_back_on_failure =>
            "commits mixed table writes atomically and rolls all of them back on failure",
        detaches_retained_writes_and_every_returned_record =>
            "detaches retained writes and every returned record",
        detaches_prototype_like_json_keys_without_changing_object_prototypes =>
            "detaches prototype-like JSON keys without changing object prototypes",
        indexes_entries_committed_out_of_id_order =>
            "indexes entries committed out of ID order",
        continues_an_entry_cursor_below_its_last_item_after_a_newer_commit =>
            "continues an entry cursor below its last item after a newer commit",
        paginates_conversations_by_opaque_cursor_in_ascending_id_order =>
            "paginates conversations by opaque cursor in ascending ID order",
        filters_and_pages_conversations_by_durable_owner_edges =>
            "filters and pages conversations by durable owner edges",
        scans_deep_fork_history_newest_first_through_every_ancestor_cap =>
            "scans deep fork history newest-first through every ancestor cap",
        scans_tables_in_either_id_order_and_continues_a_cursor_in_its_order =>
            "scans tables in either ID order and continues a cursor in its order",
        replaces_complete_task_records_and_pages_filtered_task_scans =>
            "replaces complete task records and pages filtered task scans",
        stores_owners_and_scans_waiting_and_completing_tasks_by_status =>
            "stores owners and scans waiting and completing tasks by status",
        stores_and_scans_sleeping_tasks_by_status =>
            "stores and scans sleeping tasks by status",
        round_trips_sleeps_on_signals_any_waits_and_wakes =>
            "round-trips sleeps on signals, any waits, and wakes",
        indexes_request_ids_per_conversation_and_replaces_complete_submission_records =>
            "indexes request IDs per conversation and replaces complete submission records",
        stores_passive_write_submissions_without_input_only_lifecycle_states =>
            "stores passive write submissions without input-only lifecycle states",
        stores_continue_submissions_which_have_no_entry_and_are_never_queued =>
            "stores continue submissions, which have no entry and are never queued",
        reconstructs_rewindable_documents_and_preserves_half_open_incarnations =>
            "reconstructs rewindable documents and preserves half-open incarnations",
        streams_long_document_tails_across_root_replacement_deltas =>
            "streams long document tails across root replacement deltas",
        copies_stored_document_bases_independently_and_rejects_ambiguous_sources =>
            "copies stored document bases independently and rejects ambiguous sources",
        uses_bases_for_version_transitions_and_rejects_historical_reads_of_current_only_documents =>
            "uses bases for version transitions and rejects historical reads of current-only documents",
        indexes_logical_addresses_and_exact_scope_scans_independently =>
            "indexes logical addresses and exact-scope scans independently",
        keeps_document_lifecycle_failures_atomic_and_gives_create_plus_retire_an_empty_lifetime =>
            "keeps document lifecycle failures atomic and gives create-plus-retire an empty lifetime",
        refuses_a_creation_and_a_change_of_one_document_in_one_commit_in_either_order =>
            "refuses a creation and a change of one document in one commit, in either order",
        rolls_back_record_tables_and_secondary_indexes_when_a_document_command_fails =>
            "rolls back record tables and secondary indexes when a document command fails",
        keeps_one_global_record_id_namespace_and_rejects_exhausted_id_minting =>
            "keeps one global record ID namespace and rejects exhausted ID minting",
        commits_batches_in_order_each_with_its_seq_checked_against_the_earlier_ones =>
            "commits batches in order, each with its seq, checked against the earlier ones",
        stores_the_batches_before_the_first_one_refused_and_none_after_it =>
            "stores the batches before the first one refused, and none after it",
        refuses_a_later_batch_its_own_malformed_actions_fail_keeping_the_batches_before_it =>
            "refuses a later batch its own malformed actions fail, keeping the batches before it",
        resolves_a_batched_copy_against_the_state_the_earlier_batches_left =>
            "resolves a batched copy against the state the earlier batches left",
        rejects_every_operation_after_close =>
            "rejects every operation after close",
    }
}

mod sqlitestorage_across_reopen {
    use super::*;
    use pretty_assertions::assert_eq;

    fn runner() -> CollectingRunner {
        let runner = CollectingRunner::new();
        register_storage_conformance(
            &runner,
            "SqliteStorage across reopen",
            Arc::new(|use_storage| {
                Box::pin(async move {
                    let directory = tempfile::Builder::new()
                        .prefix("pi-durable-sqlite-conformance-")
                        .tempdir()
                        .unwrap();
                    let path = directory.path().join("storage.sqlite");
                    let created = open_node_sqlite_storage(&path, Default::default()).await?;
                    created.close(context()).await?;
                    let storage: Arc<dyn Storage> = Arc::new(ReopeningStorage::new(
                        open_node_sqlite_storage(&path, Default::default()).await?,
                        path,
                        Default::default(),
                    ));
                    let result = use_storage(storage.clone()).await;
                    storage.close(context()).await?;
                    drop(directory);
                    result
                })
            }),
        );
        runner
    }

    async fn run(name: &str) {
        run_case(runner(), "SqliteStorage across reopen", name).await;
    }

    #[test]
    fn registers_every_case() {
        let expected: Vec<String> = CASES
            .iter()
            .map(|name| format!("SqliteStorage across reopen > {name}"))
            .collect();
        assert_eq!(case_names(runner()), expected);
    }

    conformance_cases! {
        reserves_id_1_for_the_immutable_root_conversation =>
            "reserves ID 1 for the immutable root conversation",
        receives_a_durable_commit_once_before_resolving_and_never_a_refused_one =>
            "receives a durable commit once before resolving, and never a refused one",
        commits_mixed_table_writes_atomically_and_rolls_all_of_them_back_on_failure =>
            "commits mixed table writes atomically and rolls all of them back on failure",
        detaches_retained_writes_and_every_returned_record =>
            "detaches retained writes and every returned record",
        detaches_prototype_like_json_keys_without_changing_object_prototypes =>
            "detaches prototype-like JSON keys without changing object prototypes",
        indexes_entries_committed_out_of_id_order =>
            "indexes entries committed out of ID order",
        continues_an_entry_cursor_below_its_last_item_after_a_newer_commit =>
            "continues an entry cursor below its last item after a newer commit",
        paginates_conversations_by_opaque_cursor_in_ascending_id_order =>
            "paginates conversations by opaque cursor in ascending ID order",
        filters_and_pages_conversations_by_durable_owner_edges =>
            "filters and pages conversations by durable owner edges",
        scans_deep_fork_history_newest_first_through_every_ancestor_cap =>
            "scans deep fork history newest-first through every ancestor cap",
        scans_tables_in_either_id_order_and_continues_a_cursor_in_its_order =>
            "scans tables in either ID order and continues a cursor in its order",
        replaces_complete_task_records_and_pages_filtered_task_scans =>
            "replaces complete task records and pages filtered task scans",
        stores_owners_and_scans_waiting_and_completing_tasks_by_status =>
            "stores owners and scans waiting and completing tasks by status",
        stores_and_scans_sleeping_tasks_by_status =>
            "stores and scans sleeping tasks by status",
        round_trips_sleeps_on_signals_any_waits_and_wakes =>
            "round-trips sleeps on signals, any waits, and wakes",
        indexes_request_ids_per_conversation_and_replaces_complete_submission_records =>
            "indexes request IDs per conversation and replaces complete submission records",
        stores_passive_write_submissions_without_input_only_lifecycle_states =>
            "stores passive write submissions without input-only lifecycle states",
        stores_continue_submissions_which_have_no_entry_and_are_never_queued =>
            "stores continue submissions, which have no entry and are never queued",
        reconstructs_rewindable_documents_and_preserves_half_open_incarnations =>
            "reconstructs rewindable documents and preserves half-open incarnations",
        streams_long_document_tails_across_root_replacement_deltas =>
            "streams long document tails across root replacement deltas",
        copies_stored_document_bases_independently_and_rejects_ambiguous_sources =>
            "copies stored document bases independently and rejects ambiguous sources",
        uses_bases_for_version_transitions_and_rejects_historical_reads_of_current_only_documents =>
            "uses bases for version transitions and rejects historical reads of current-only documents",
        indexes_logical_addresses_and_exact_scope_scans_independently =>
            "indexes logical addresses and exact-scope scans independently",
        keeps_document_lifecycle_failures_atomic_and_gives_create_plus_retire_an_empty_lifetime =>
            "keeps document lifecycle failures atomic and gives create-plus-retire an empty lifetime",
        refuses_a_creation_and_a_change_of_one_document_in_one_commit_in_either_order =>
            "refuses a creation and a change of one document in one commit, in either order",
        rolls_back_record_tables_and_secondary_indexes_when_a_document_command_fails =>
            "rolls back record tables and secondary indexes when a document command fails",
        keeps_one_global_record_id_namespace_and_rejects_exhausted_id_minting =>
            "keeps one global record ID namespace and rejects exhausted ID minting",
        commits_batches_in_order_each_with_its_seq_checked_against_the_earlier_ones =>
            "commits batches in order, each with its seq, checked against the earlier ones",
        stores_the_batches_before_the_first_one_refused_and_none_after_it =>
            "stores the batches before the first one refused, and none after it",
        refuses_a_later_batch_its_own_malformed_actions_fail_keeping_the_batches_before_it =>
            "refuses a later batch its own malformed actions fail, keeping the batches before it",
        resolves_a_batched_copy_against_the_state_the_earlier_batches_left =>
            "resolves a batched copy against the state the earlier batches left",
        rejects_every_operation_after_close =>
            "rejects every operation after close",
    }
}

fn write(value: Value) -> StorageWrite {
    serde_json::from_value(value).unwrap()
}

fn writes(values: Value) -> Vec<StorageWrite> {
    serde_json::from_value(values).unwrap()
}

fn entry(id: u64, conversation_id: ConversationId, data: Option<Value>) -> Value {
    let mut entry = json!({ "id": id, "conversationId": conversation_id, "kind": "message" });
    if let Some(data) = data {
        entry["data"] = data;
    }
    entry
}

async fn create_root(storage: &(impl Storage + ?Sized)) -> Seq {
    commit_writes(
        storage,
        vec![write(
            json!({ "type": "conversation", "value": { "id": ROOT_CONVERSATION_ID } }),
        )],
        context(),
    )
    .await
    .unwrap()
}

fn pending_task(id: u64) -> Value {
    json!({
        "id": id,
        "conversationId": ROOT_CONVERSATION_ID,
        "kind": "test.task",
        "version": 1,
        "input": null,
        "state": { "status": "pending", "checkpoint": { "phase": "ready" } },
        "background": false,
        "abortRequested": false,
    })
}

fn scalar(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |row| row.get("value")).unwrap()
}

fn open_read_only(path: &Path) -> Connection {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

fn revision_count(path: &Path, document_id: u64) -> i64 {
    let document_id = i64::try_from(document_id).unwrap();
    let db = open_read_only(path);
    db.query_row(
        "SELECT count(*) AS count FROM document_revisions WHERE document_id = ?",
        [document_id],
        |row| row.get("count"),
    )
    .unwrap()
}

fn stored_entry(stored: Option<StoredEntry>) -> Value {
    match stored {
        None => Value::Null,
        Some(stored) => json!({ "entry": stored.entry, "commitSeq": stored.commit_seq }),
    }
}

/// `COUNTS_COMPILES` and `compileCounting` of packages/chord/test/sqlite/helpers.ts: a SQLite facade on `:memory:`
/// counting the `SELECT`s SQLite compiles. Its authorizer is asked only while a statement compiles.
const COUNTS_COMPILES: bool = true;

struct CompileCounting {
    db: NodeSqliteDatabase,
    compiles: Arc<AtomicUsize>,
}

fn compile_counting() -> CompileCounting {
    let mut database = DatabaseSync::open(":memory:", DatabaseSyncOptions::default()).unwrap();
    let compiles = Arc::new(AtomicUsize::new(0));
    let counted = compiles.clone();
    database
        .connection_mut()
        .authorizer(Some(move |context: rusqlite::hooks::AuthContext<'_>| {
            if matches!(context.action, rusqlite::hooks::AuthAction::Select) {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            rusqlite::hooks::Authorization::Allow
        }))
        .unwrap();
    CompileCounting {
        db: NodeSqliteDatabase::new(database, NodeSqliteMode::ReadWrite),
        compiles,
    }
}

fn doc_point(at: Seq) -> DocumentPoint {
    DocumentPoint::Seq(at)
}

mod pico_sqlitestorage {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn persists_records_sequence_allocation_and_global_id_allocation_across_reopen() {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        assert_eq!(create_root(&storage).await, Seq(1));
        let entry_id = storage.mint_id().await.unwrap();
        assert_eq!(
            commit_writes(
                &storage,
                vec![write(
                    json!({ "type": "entry", "value": entry(entry_id, ROOT_CONVERSATION_ID, None) })
                )],
                context(),
            )
            .await
            .unwrap(),
            Seq(2)
        );
        storage.close(context()).await.unwrap();

        let reopened = open_node_sqlite_storage(&path, Default::default())
            .await
            .unwrap();
        assert_eq!(
            stored_entry(
                reopened
                    .entry(id_from_number(entry_id), context())
                    .await
                    .unwrap()
            ),
            json!({ "entry": entry(entry_id, ROOT_CONVERSATION_ID, None), "commitSeq": 2 })
        );
        assert_eq!(reopened.mint_id().await.unwrap(), entry_id + 1);
        let task_id = reopened.mint_id().await.unwrap();
        assert_eq!(
            commit_writes(
                &reopened,
                vec![write(
                    json!({ "type": "task", "value": pending_task(task_id) })
                )],
                context(),
            )
            .await
            .unwrap(),
            Seq(3)
        );
        reopened.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn namespaces_tables_and_indexes_with_a_prefix_across_reopen() {
        let directory = temp_directory();
        let path = directory.path().join("storage.sqlite");
        {
            let host = Connection::open(&path).unwrap();
            host.execute_batch("CREATE TABLE tasks (text TEXT)")
                .unwrap();
        }
        let prefixed = || NodeSqliteStorageOptions {
            storage: SqliteStorageOptions {
                prefix: Some("pi_".to_owned()),
            },
            ..Default::default()
        };
        let storage = open_node_sqlite_storage(&path, prefixed()).await.unwrap();
        assert_eq!(create_root(&storage).await, Seq(1));
        storage.close(context()).await.unwrap();

        let reopened = open_node_sqlite_storage(&path, prefixed()).await.unwrap();
        assert_eq!(
            reopened
                .conversation(ROOT_CONVERSATION_ID, context())
                .await
                .unwrap()
                .map(|record| serde_json::to_value(record).unwrap()),
            Some(json!({ "id": ROOT_CONVERSATION_ID }))
        );
        let database = Connection::open(&path).unwrap();
        let mut statement = database
            .prepare("SELECT name FROM sqlite_master WHERE type IN ('table', 'index') AND name NOT LIKE 'sqlite_%'")
            .unwrap();
        let names: Vec<String> = statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            names
                .iter()
                .filter(|name| !name.starts_with("pi_"))
                .collect::<Vec<_>>(),
            ["tasks"]
        );
        assert!(names.iter().any(|name| name == "pi_tasks"));
        drop(statement);
        drop(database);
        reopened.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_an_invalid_prefix_before_creating_the_database() {
        let directory = temp_directory();
        let database_directory = directory.path().join("nested");
        let Err(error) = open_node_sqlite_storage(
            database_directory.join("storage.sqlite"),
            NodeSqliteStorageOptions {
                storage: SqliteStorageOptions {
                    prefix: Some("bad-prefix".to_owned()),
                },
                ..Default::default()
            },
        )
        .await
        else {
            panic!("an invalid prefix opens");
        };
        assert!(
            error_message(&error).contains("Invalid SQLite schema prefix"),
            "{error}"
        );
        assert_eq!(
            std::fs::metadata(&database_directory).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
    }

    #[tokio::test]
    async fn rejects_persisted_metadata_corruption_on_reopen() {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        storage.close(context()).await.unwrap();
        {
            let database = Connection::open(&path).unwrap();
            database
                .execute_batch("DELETE FROM durable_metadata")
                .unwrap();
        }
        let Err(error) = open_node_sqlite_storage(&path, Default::default()).await else {
            panic!("corrupt metadata opens");
        };
        assert!(
            error_message(&error).contains("Durable SQLite metadata is missing"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rejects_a_document_whose_required_base_is_missing() {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        create_root(&storage).await;
        let id = storage.mint_id().await.unwrap();
        let row_id = i64::try_from(id).unwrap();
        commit_writes(
            &storage,
            writes(json!([{
                "type": "document.create",
                "record": { "id": id, "kind": "corrupt", "scope": { "kind": "session" } },
                "content": { "kind": "base", "version": 1, "value": { "retained": true } },
            }])),
            context(),
        )
        .await
        .unwrap();
        {
            let database = Connection::open(&path).unwrap();
            database
                .execute(
                    "DELETE FROM document_revisions WHERE document_id = ?",
                    [row_id],
                )
                .unwrap();
        }
        let error = storage
            .document(id_from_number(id), DocumentPoint::Current, context())
            .await
            .unwrap_err();
        assert!(
            error_message(&error).contains(&format!("Document {id} is missing a required base")),
            "{error}"
        );
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn replays_detached_root_replacements_and_follow_up_edits_while_rejecting_corrupt_operations()
     {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        create_root(&storage).await;
        let id = storage.mint_id().await.unwrap();
        for batch in [
            json!([{
                "type": "document.create",
                "record": { "id": id, "kind": "replay", "scope": { "kind": "session" } },
                "content": { "kind": "base", "version": 1, "value": { "nested": { "value": 1 }, "rows": [] } },
            }]),
            json!([{
                "type": "document.change",
                "id": id,
                "content": {
                    "kind": "delta",
                    "version": 1,
                    "ops": [["r", { "nested": { "value": 2 }, "rows": [{ "id": 1 }] }]],
                },
            }]),
            json!([{
                "type": "document.change",
                "id": id,
                "content": {
                    "kind": "delta",
                    "version": 1,
                    "ops": [
                        ["s", ["nested", "value"], 3],
                        ["p", ["rows"], 1, 0, [{ "id": 2 }]],
                        ["m", ["rows"], [1, 0]],
                    ],
                },
            }]),
            json!([{
                "type": "document.change",
                "id": id,
                "content": { "kind": "delta", "version": 1, "ops": [["s", ["nested", "value"], 4]] },
            }]),
        ] {
            commit_writes(&storage, writes(batch), context())
                .await
                .unwrap();
        }

        let expected = json!({ "nested": { "value": 4 }, "rows": [{ "id": 2 }, { "id": 1 }] });
        let first = storage
            .document(id_from_number(id), DocumentPoint::Current, context())
            .await
            .unwrap()
            .unwrap();
        let mut value = serde_json::to_value(&first.value).unwrap();
        assert_eq!(value, expected);
        // The returned value is the caller's own: changing it changes no later read.
        value["nested"]["value"] = json!(99);
        value["rows"][0]["id"] = json!(99);
        assert_eq!(
            serde_json::to_value(
                storage
                    .document(id_from_number(id), DocumentPoint::Current, context())
                    .await
                    .unwrap()
                    .unwrap()
                    .value
            )
            .unwrap(),
            expected
        );

        {
            let database = Connection::open(&path).unwrap();
            database
                .execute(
                    "UPDATE document_revisions SET content = ? WHERE document_id = ? AND seq =
					(SELECT max(seq) FROM document_revisions WHERE document_id = ?)",
                    rusqlite::params![r#"[["unknown"]]"#, id as i64, id as i64],
                )
                .unwrap();
        }
        let error = storage
            .document(id_from_number(id), DocumentPoint::Current, context())
            .await
            .unwrap_err();
        assert!(
            error_message(&error).contains("unknown op verb"),
            "{}",
            error_message(&error)
        );
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn rolls_sql_rows_and_sequence_allocation_back_as_one_transaction() {
        let directory = temp_directory();
        let path = directory.path().join("storage.sqlite");
        let fail_tasks = Arc::new(AtomicBool::new(true));
        let failing = fail_tasks.clone();
        let storage = SqliteStorage::open(
            FaultyDatabase::new(
                open_node_sqlite_database(&path, Default::default())
                    .await
                    .unwrap(),
                Arc::new(move |method, sql| {
                    (failing.load(Ordering::SeqCst)
                        && method == "run"
                        && sql.starts_with("INSERT INTO tasks"))
                    .then(|| SqliteError::message("Converting circular structure to JSON"))
                }),
            ),
            Default::default(),
        )
        .await
        .unwrap();
        create_root(&storage).await;
        let transient_id = storage.mint_id().await.unwrap();
        let transient_task_id = storage.mint_id().await.unwrap();
        let error = commit_writes(
            &storage,
            writes(json!([
                { "type": "entry", "value": entry(transient_id, ROOT_CONVERSATION_ID, None) },
                { "type": "task", "value": pending_task(transient_task_id) },
            ])),
            context(),
        )
        .await
        .unwrap_err();
        assert!(
            error_message(&error).contains("circular structure"),
            "{}",
            error_message(&error)
        );
        fail_tasks.store(false, Ordering::SeqCst);
        assert!(
            storage
                .entry(id_from_number(transient_id), context())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            storage
                .task(id_from_number(transient_task_id), context())
                .await
                .unwrap()
                .is_none()
        );
        let committed_id = storage.mint_id().await.unwrap();
        assert_eq!(
            commit_writes(
                &storage,
                vec![write(json!({ "type": "entry", "value": entry(committed_id, ROOT_CONVERSATION_ID, None) }))],
                context(),
            )
            .await
            .unwrap(),
            Seq(2)
        );

        let db = open_read_only(&path);
        assert_eq!(scalar(&db, "SELECT count(*) AS value FROM entries"), 1);
        assert_eq!(
            scalar(
                &db,
                "SELECT next_seq AS value FROM durable_metadata WHERE singleton = 1"
            ),
            3
        );
        drop(db);
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn reconstructs_recent_and_ancient_rewindable_points_after_reopen() {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        create_root(&storage).await;
        let id = storage.mint_id().await.unwrap();
        let record = json!({
            "id": id,
            "kind": "history",
            "scope": { "kind": "conversation", "conversationId": ROOT_CONVERSATION_ID },
            "history": "rewindable",
            "fork": "asOf",
        });
        let created_at = commit_writes(
            &storage,
            writes(json!([{
                "type": "document.create",
                "record": record,
                "content": { "kind": "base", "version": 1, "value": { "count": 0 } },
            }])),
            context(),
        )
        .await
        .unwrap();
        let mut ancient_at = created_at;
        let mut recent_at = created_at;
        for count in 1..=40 {
            let content = if count == 20 {
                json!({ "kind": "base", "version": 1, "value": { "count": count } })
            } else {
                json!({ "kind": "delta", "version": 1, "ops": [["s", ["count"], count]] })
            };
            recent_at = commit_writes(
                &storage,
                writes(json!([{ "type": "document.change", "id": id, "content": content }])),
                context(),
            )
            .await
            .unwrap();
            if count == 5 {
                ancient_at = recent_at;
            }
        }
        storage.close(context()).await.unwrap();
        let reopened = open_node_sqlite_storage(&path, Default::default())
            .await
            .unwrap();
        let value_at = async |at: Seq| {
            reopened
                .document(id_from_number(id), doc_point(at), context())
                .await
                .unwrap()
                .map(|stored| serde_json::to_value(stored.value).unwrap())
        };
        assert_eq!(value_at(ancient_at).await, Some(json!({ "count": 5 })));
        assert_eq!(value_at(recent_at).await, Some(json!({ "count": 40 })));
        reopened.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn uses_indexes_for_exact_addresses_exact_scopes_entry_history_and_document_revision_tails()
     {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        storage.close(context()).await.unwrap();
        let db = open_read_only(&path);
        let plan = |sql: &str, params: &[&dyn rusqlite::ToSql]| -> String {
            let mut statement = db.prepare(sql).unwrap();
            let details: Vec<String> = statement
                .query_map(params, |row| row.get("detail"))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            details.join("\n")
        };
        let details = [
            plan(
                "EXPLAIN QUERY PLAN SELECT record FROM documents
						WHERE kind = ? AND scope_kind = ? AND owner_id = ? AND family = ? AND key_value = ?
						AND retired_at IS NULL ORDER BY created_at DESC LIMIT 1",
                rusqlite::params!["kind", "session", 0, 0, ""],
            ),
            plan(
                "EXPLAIN QUERY PLAN SELECT record FROM documents
						WHERE kind = ? AND scope_kind = ? AND owner_id = ? AND family = ? AND key_value = ?
						AND created_at <= ? AND (retired_at IS NULL OR retired_at > ?)
						ORDER BY created_at DESC LIMIT 1",
                rusqlite::params!["kind", "conversation", 1, 0, "", 10, 10],
            ),
            plan(
                "EXPLAIN QUERY PLAN SELECT record FROM documents
						WHERE scope_kind = ? AND owner_id = ? AND kind = ? AND id > ? ORDER BY id LIMIT +?",
                rusqlite::params!["task", 1, "kind", 0, 10],
            ),
            plan(
                "EXPLAIN QUERY PLAN SELECT record FROM entries
						WHERE conversation_id = ? AND id <= ? ORDER BY id DESC LIMIT +?",
                rusqlite::params![1, 10, 10],
            ),
            plan(
                "EXPLAIN QUERY PLAN SELECT record FROM entries
						WHERE conversation_id = ? AND head IS NOT NULL AND id <= ? ORDER BY id DESC LIMIT 1",
                rusqlite::params![1, 10],
            ),
            plan(
                "EXPLAIN QUERY PLAN SELECT record FROM tasks WHERE status = ? AND id > ? ORDER BY id LIMIT +?",
                rusqlite::params!["pending", 0, 10],
            ),
            plan(
                "EXPLAIN QUERY PLAN SELECT seq, kind, version, content FROM document_revisions
						WHERE document_id = ? AND kind = 'base' AND seq <= ? ORDER BY seq DESC LIMIT 1",
                rusqlite::params![1, 10],
            ),
            plan(
                "EXPLAIN QUERY PLAN SELECT seq, kind, version, content FROM document_revisions
						WHERE document_id = ? AND seq > ? AND seq <= ? ORDER BY seq",
                rusqlite::params![1, 5, 10],
            ),
        ];
        let contains = |index: usize, needle: &str| {
            assert!(
                details[index].contains(needle),
                "plan {index}: {}",
                details[index]
            );
        };
        contains(0, "documents_by_address");
        contains(1, "documents_by_address");
        contains(2, "documents_by_scope_kind");
        contains(3, "entries_by_conversation");
        contains(4, "entry_heads_by_conversation");
        contains(5, "tasks_by_status");
        contains(6, "document_revisions_by_kind");
        contains(7, "sqlite_autoindex_document_revisions_1");
        for detail in &details[0..3] {
            assert!(!detail.contains("SCAN documents"), "{detail}");
        }
        assert!(
            !details[7].contains("SCAN document_revisions"),
            "{}",
            details[7]
        );
    }

    // D83: with a bound `LIMIT ?`, SQLite compiled a scan's statement again at every call.
    #[tokio::test]
    #[ignore = "deferred: SQLite 3.54 compiles a statement with an equality on a bound parameter (`conversation_id = ?`, `status = ?`, `scope_kind = ?`) again at every run; upstream fails the same way under the dev shell's Node 24.22.3 (SQLite 3.54.0) with [1, 4]"]
    async fn scans_of_another_limit_compile_nothing_once_their_statements_are_prepared_skipped_where_node_sqlite_has_no_setauthorizer()
     {
        if !COUNTS_COMPILES {
            return;
        }
        let CompileCounting { db, compiles } = compile_counting();
        let storage = SqliteStorage::open(db, Default::default()).await.unwrap();
        create_root(&storage).await;
        let scans = async |limit: usize| {
            let session = serde_json::from_value::<DocumentQuery>(
                json!({ "scope": { "kind": "session" }, "at": "current" }),
            )
            .unwrap();
            let entries = EntryQuery {
                conversation_id: ROOT_CONVERSATION_ID,
                ..serde_json::from_value(json!({ "conversationId": 1 })).unwrap()
            };
            let ascending: EntryQuery =
                serde_json::from_value(json!({ "conversationId": 1, "order": "ascending" }))
                    .unwrap();
            let pending: TaskQuery =
                serde_json::from_value(json!({ "status": "pending" })).unwrap();
            let all_conversations = ConversationQuery::default();
            let all_submissions = SubmissionQuery::default();
            let (conversations, _, _, _, _, _) = futures::join!(
                storage.scan_conversations(&all_conversations, limit, None, context()),
                storage.scan_entries(&entries, limit, None, context()),
                storage.scan_entries(&ascending, limit, None, context()),
                storage.scan_tasks(&pending, limit, None, context()),
                storage.scan_submissions(&all_submissions, limit, None, context()),
                storage.scan_documents(&session, limit, None, context()),
            );
            conversations.unwrap().items.len()
        };
        scans(1).await;
        let before = compiles.load(Ordering::SeqCst);
        let first_page = scans(5).await;
        assert_eq!(
            (first_page, compiles.load(Ordering::SeqCst) - before),
            (1, 0)
        );
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn reclaims_current_only_revisions_only_after_a_base_or_retirement() {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        create_root(&storage).await;
        let id = storage.mint_id().await.unwrap();
        let commit = async |batch: Value| {
            commit_writes(&storage, writes(batch), context())
                .await
                .unwrap();
        };
        commit(json!([{
            "type": "document.create",
            "record": { "id": id, "kind": "latest", "scope": { "kind": "session" } },
            "content": { "kind": "base", "version": 1, "value": { "count": 0 } },
        }]))
        .await;
        for count in 1..=10 {
            commit(json!([{
                "type": "document.change",
                "id": id,
                "content": { "kind": "delta", "version": 1, "ops": [["s", ["count"], count]] },
            }]))
            .await;
        }
        assert_eq!(revision_count(&path, id), 11);
        {
            let revisions = open_read_only(&path);
            let content: String = revisions
                .query_row(
                    "SELECT content FROM document_revisions WHERE document_id = ? AND kind = 'delta' ORDER BY seq DESC LIMIT 1",
                    [id as i64],
                    |row| row.get("content"),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&content).unwrap(),
                json!([["s", ["count"], 10]])
            );
        }
        commit(json!([{
            "type": "document.change",
            "id": id,
            "content": { "kind": "base", "version": 1, "value": { "count": 11 } },
        }]))
        .await;
        assert_eq!(revision_count(&path, id), 1);
        commit(json!([{
            "type": "document.change",
            "id": id,
            "content": { "kind": "delta", "version": 1, "ops": [["r", { "count": 12 }]] },
        }]))
        .await;
        assert_eq!(revision_count(&path, id), 2);
        commit(json!([{ "type": "document.retire", "id": id }])).await;
        assert_eq!(revision_count(&path, id), 0);
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn auto_checkpoints_wal_frames_and_truncates_the_wal_on_close() {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(NodeSqliteDatabaseOptions {
            wal_auto_checkpoint_pages: Some(1),
            ..Default::default()
        })
        .await;
        create_root(&storage).await;
        for index in 0..20 {
            let id = storage.mint_id().await.unwrap();
            commit_writes(
                &storage,
                vec![write(json!({
                    "type": "entry",
                    "value": entry(id, ROOT_CONVERSATION_ID, Some(json!({ "text": "x".repeat(32 * 1024), "index": index }))),
                }))],
                context(),
            )
            .await
            .unwrap();
        }
        let wal_path = PathBuf::from(format!("{}-wal", path.display()));
        assert!(std::fs::metadata(&wal_path).unwrap().len() < 512 * 1024);
        let observer = open_read_only(&path);
        assert_eq!(
            scalar(&observer, "SELECT count(*) AS value FROM entries"),
            20
        );
        storage.close(context()).await.unwrap();
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), 0);
        drop(observer);
    }

    #[tokio::test]
    async fn reuses_pages_released_by_current_only_checkpoints() {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        create_root(&storage).await;
        let id = storage.mint_id().await.unwrap();
        let large = "x".repeat(512 * 1024);
        commit_writes(
            &storage,
            writes(json!([{
                "type": "document.create",
                "record": { "id": id, "kind": "reuse", "scope": { "kind": "session" } },
                "content": { "kind": "base", "version": 1, "value": { "text": large } },
            }])),
            context(),
        )
        .await
        .unwrap();
        commit_writes(
            &storage,
            writes(json!([{
                "type": "document.change",
                "id": id,
                "content": { "kind": "base", "version": 1, "value": { "text": "small" } },
            }])),
            context(),
        )
        .await
        .unwrap();
        let (pages_after_delete, free_after_delete) = {
            let before = open_read_only(&path);
            (
                scalar(
                    &before,
                    "SELECT page_count AS value FROM pragma_page_count() ",
                ),
                scalar(
                    &before,
                    "SELECT freelist_count AS value FROM pragma_freelist_count() ",
                ),
            )
        };
        assert!(free_after_delete > 0);
        commit_writes(
            &storage,
            writes(json!([{
                "type": "document.change",
                "id": id,
                "content": { "kind": "base", "version": 1, "value": { "text": large } },
            }])),
            context(),
        )
        .await
        .unwrap();
        let after = open_read_only(&path);
        let pages_after_reuse = scalar(
            &after,
            "SELECT page_count AS value FROM pragma_page_count() ",
        );
        let free_after_reuse = scalar(
            &after,
            "SELECT freelist_count AS value FROM pragma_freelist_count() ",
        );
        assert!(pages_after_reuse <= pages_after_delete + 2);
        assert!(free_after_reuse < free_after_delete);
        drop(after);
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_representative_row_and_document_storage_bounded() {
        let Created {
            storage,
            path,
            _directory,
        } = create_sqlite_storage(Default::default()).await;
        create_root(&storage).await;
        for index in 0..100 {
            let id = storage.mint_id().await.unwrap();
            commit_writes(
                &storage,
                vec![write(json!({
                    "type": "entry",
                    "value": entry(id, ROOT_CONVERSATION_ID, Some(json!({ "index": index, "text": "x".repeat(1_024) }))),
                }))],
                context(),
            )
            .await
            .unwrap();
        }
        let document_id = storage.mint_id().await.unwrap();
        commit_writes(
            &storage,
            writes(json!([{
                "type": "document.create",
                "record": {
                    "id": document_id,
                    "kind": "size.history",
                    "scope": { "kind": "conversation", "conversationId": ROOT_CONVERSATION_ID },
                    "history": "rewindable",
                    "fork": "asOf",
                },
                "content": { "kind": "base", "version": 1, "value": { "count": 0 } },
            }])),
            context(),
        )
        .await
        .unwrap();
        for count in 1..=100 {
            commit_writes(
                &storage,
                writes(json!([{
                    "type": "document.change",
                    "id": document_id,
                    "content": { "kind": "delta", "version": 1, "ops": [["s", ["count"], count]] },
                }])),
                context(),
            )
            .await
            .unwrap();
        }
        storage.close(context()).await.unwrap();
        assert!(std::fs::metadata(&path).unwrap().len() < 1024 * 1024);
    }
}

/// Where `faultyDatabase` fails a call of a transaction handle: the method (`get`, `all`, or `run` for the rollback
/// case) and the SQL, to the error the call fails with.
type Fail = Arc<dyn Fn(&str, &str) -> Option<SqliteError> + Send + Sync>;

/// `faultyDatabase`: `database` whose transactions' calls fail where `fail` returns a failure for the call.
struct FaultyDatabase {
    database: NodeSqliteDatabase,
    fail: Fail,
}

impl FaultyDatabase {
    fn new(database: NodeSqliteDatabase, fail: Fail) -> Self {
        Self { database, fail }
    }
}

impl SqliteExecutor for FaultyDatabase {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        self.database.exec(sql)
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        self.database.run(sql, params)
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        self.database.run_counted(sql, params)
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        self.database.get(sql, params)
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        self.database.all(sql, params)
    }
}

impl SqliteDatabase for FaultyDatabase {
    fn transaction_dyn<'a>(
        &'a self,
        callback: TransactionCallback<'a>,
    ) -> BoxFuture<'a, Result<(), TransactionFailure>> {
        let fail = self.fail.clone();
        self.database.transaction_dyn(Box::new(move |transaction| {
            callback(Arc::new(FaultyTransaction { transaction, fail }))
        }))
    }

    fn close(&self) -> SqliteFuture<()> {
        self.database.close()
    }
}

struct FaultyTransaction {
    transaction: Arc<dyn SqliteExecutor>,
    fail: Fail,
}

impl FaultyTransaction {
    fn failure<T: Send + 'static>(&self, method: &str, sql: &str) -> Option<SqliteFuture<T>> {
        (self.fail)(method, sql)
            .map(|error| -> SqliteFuture<T> { Box::pin(async move { Err(error) }) })
    }
}

impl SqliteExecutor for FaultyTransaction {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        self.transaction.exec(sql)
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        self.failure("run", sql)
            .unwrap_or_else(|| self.transaction.run(sql, params))
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        self.transaction.run_counted(sql, params)
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        self.failure("get", sql)
            .unwrap_or_else(|| self.transaction.get(sql, params))
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        self.failure("all", sql)
            .unwrap_or_else(|| self.transaction.all(sql, params))
    }
}

mod sqlitestorage_batches {
    use super::*;
    use pretty_assertions::assert_eq;

    async fn open_database(directory: &TempDir) -> NodeSqliteDatabase {
        open_node_sqlite_database(directory.path().join("storage.sqlite"), Default::default())
            .await
            .unwrap()
    }

    /// `rejects the whole call, the batches written before it included, when a copy's source read fails with a
    /// ${mode}`.
    async fn rejects_the_whole_call_when_a_copy_source_read_fails(failure: &'static str) {
        // The first batch passes its checks; the second batch's copy reads its source from the database, so the first
        // is written before that read, which fails.
        let directory = temp_directory();
        let fail_copy = Arc::new(AtomicBool::new(false));
        let armed = fail_copy.clone();
        let storage = SqliteStorage::open(
            FaultyDatabase::new(
                open_database(&directory).await,
                Arc::new(move |method, sql| {
                    (armed.load(Ordering::SeqCst)
                        && method == "get"
                        && sql.contains("SELECT record FROM documents WHERE id = ?"))
                    .then(|| SqliteError::message(failure))
                }),
            ),
            Default::default(),
        )
        .await
        .unwrap();
        create_root(&storage).await;
        let record = |id: u64, conversation_id: u64| {
            json!({
                "id": id,
                "kind": "copied",
                "scope": { "kind": "conversation", "conversationId": conversation_id },
                "history": "rewindable",
                "fork": "asOf",
            })
        };
        let source_id = storage.mint_id().await.unwrap();
        commit_writes(
            &storage,
            writes(json!([{
                "type": "document.create",
                "record": record(source_id, 1),
                "content": { "kind": "base", "version": 1, "value": { "n": 1 } },
            }])),
            context(),
        )
        .await
        .unwrap();
        let entry_id = storage.mint_id().await.unwrap();
        let child_id = storage.mint_id().await.unwrap();
        let copy_id = storage.mint_id().await.unwrap();
        let batches: Vec<Vec<StorageWrite>> = serde_json::from_value(json!([
            [{ "type": "entry", "value": { "id": entry_id, "conversationId": 1, "kind": "note" } }],
            [
                { "type": "conversation", "value": { "id": child_id } },
                {
                    "type": "document.copy",
                    "record": record(copy_id, child_id),
                    "source": { "id": source_id, "at": "current" },
                },
            ],
        ]))
        .unwrap();
        fail_copy.store(true, Ordering::SeqCst);
        let mut receipts: Vec<usize> = Vec::new();
        let outcome = storage
            .commit(&batches, &mut |index, _seq| receipts.push(index), context())
            .await;
        fail_copy.store(false, Ordering::SeqCst);
        assert!(outcome.is_err(), "the call resolved");
        assert_eq!(receipts, Vec::<usize>::new());
        assert!(
            storage
                .entry(id_from_number(entry_id), context())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            storage
                .conversation(id_from_number(child_id), context())
                .await
                .unwrap()
                .is_none()
        );
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_the_whole_call_the_batches_written_before_it_included_when_a_copy_s_source_read_fails_with_an_undefined_rejection()
     {
        rejects_the_whole_call_when_a_copy_source_read_fails("undefined").await;
    }

    #[tokio::test]
    async fn rejects_the_whole_call_the_batches_written_before_it_included_when_a_copy_s_source_read_fails_with_a_synchronous_throw()
     {
        rejects_the_whole_call_when_a_copy_source_read_fails("sync driver failure").await;
    }

    /// `rejects a batch call whose check read fails in the database with ${name}, and refuses only for its own
    /// checks`.
    async fn rejects_a_batch_call_whose_check_read_fails(failure: &'static str) {
        // A driver failure in the checks' read of record types, armed for the next batch call.
        let directory = temp_directory();
        let fail_check = Arc::new(AtomicBool::new(false));
        let armed = fail_check.clone();
        let storage = SqliteStorage::open(
            FaultyDatabase::new(
                open_database(&directory).await,
                Arc::new(move |method, sql| {
                    (armed.load(Ordering::SeqCst) && method != "run" && sql.contains("record_type"))
                        .then(|| SqliteError::message(failure))
                }),
            ),
            Default::default(),
        )
        .await
        .unwrap();
        create_root(&storage).await;
        let first = storage.mint_id().await.unwrap();
        let second = storage.mint_id().await.unwrap();
        let batches: Vec<Vec<StorageWrite>> = [first, second]
            .into_iter()
            .map(|id| {
                vec![write(json!({
                    "type": "entry",
                    "value": { "id": id, "conversationId": 1, "kind": "note" },
                }))]
            })
            .collect();
        fail_check.store(true, Ordering::SeqCst);
        let mut receipts: Vec<usize> = Vec::new();
        let outcome = storage
            .commit(&batches, &mut |index, _seq| receipts.push(index), context())
            .await;
        fail_check.store(false, Ordering::SeqCst);
        // Unknown outcome, rolled back whole: nothing received, nothing stored.
        assert!(outcome.is_err(), "the call resolved");
        assert_eq!(receipts, Vec::<usize>::new());
        assert!(
            storage
                .entry(id_from_number(first), context())
                .await
                .unwrap()
                .is_none()
        );
        // Durable's own check still refuses, keeping the batches before it.
        let refused = storage
            .commit(
                &[
                    batches[0].clone(),
                    vec![write(
                        json!({ "type": "conversation", "value": { "id": 1 } }),
                    )],
                ],
                &mut |index, _seq| receipts.push(index),
                context(),
            )
            .await
            .unwrap();
        let CommitResult::Refused { stored, refused } = refused else {
            panic!("the call stored every batch");
        };
        assert_eq!(stored, 1);
        assert!(
            error_message(&refused).contains("already belongs to conversation"),
            "{refused}"
        );
        assert_eq!(receipts, [0]);
        assert!(
            storage
                .entry(id_from_number(first), context())
                .await
                .unwrap()
                .is_some()
        );
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_batch_call_whose_check_read_fails_in_the_database_with_an_error_rejection_and_refuses_only_for_its_own_checks()
     {
        rejects_a_batch_call_whose_check_read_fails("disk I/O error").await;
    }

    #[tokio::test]
    async fn rejects_a_batch_call_whose_check_read_fails_in_the_database_with_a_synchronous_throw_and_refuses_only_for_its_own_checks()
     {
        rejects_a_batch_call_whose_check_read_fails("disk I/O error").await;
    }

    #[tokio::test]
    async fn rejects_a_batch_call_whose_check_read_fails_in_the_database_with_a_primitive_rejection_and_refuses_only_for_its_own_checks()
     {
        rejects_a_batch_call_whose_check_read_fails("disk I/O error").await;
    }

    #[tokio::test]
    async fn rejects_a_batch_call_whose_check_read_fails_in_the_database_with_an_undefined_rejection_and_refuses_only_for_its_own_checks()
     {
        rejects_a_batch_call_whose_check_read_fails("undefined").await;
    }
}
