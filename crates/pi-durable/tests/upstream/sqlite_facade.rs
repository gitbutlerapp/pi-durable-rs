//! Port of packages/durable/test/sqlite-facade.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - "re-exports the Chord driver classes and Node opener without wrapping them" compares the types' and the opener's
//!   `TypeId`s, Rust's identity of a type and a function item. The Cloudflare adapter (`DurableObjectSqliteDatabase`)
//!   is out of the port's scope (Cloudflare Workers runtime), so its assertion is left out.
//! - `PrepareCountingDatabaseSync` is a `DatabaseSync` with a prepare spy, which counts what it prepares by SQL.
//! - A read or commit started without `await` is a future polled once with `futures::poll!`, as calling an async
//!   JavaScript function runs it to its first `await`. Rust futures do nothing between polls, where a JavaScript
//!   promise goes on by itself; each case polls its futures again where upstream lets them run.
//! - `ControlledSettlementDatabase` shares its state with the test through an `Arc`, since the storage owns its
//!   database. A rejected settlement rolls the transaction back and fails with the controlled error as a
//!   `SqliteError`, since Rust's transaction callback cannot throw a value of its own through the delegate.
//! - `expect(storage.close()).toBe(closed)` (one promise for every close) is a second close that settles with the
//!   first one's result.

use std::any::TypeId;
use std::collections::HashMap;
use std::sync::Arc;
use std::task::Poll;

use chord::context::{BACKGROUND_CONTEXT, Context};
use chord::sqlite::database::{
    CallbackSettled, SqliteFuture, TransactionCallback, TransactionFailure,
};
use chord::sqlite::node::{
    DatabaseSync, DatabaseSyncOptions, NodeSqliteDatabase, NodeSqliteDatabaseOptions,
    NodeSqliteMode,
};
use chord::sqlite::{SqliteDatabase, SqliteError, SqliteExecutor, SqliteRow, SqliteValue};
use futures::future::BoxFuture;
use futures::poll;
use parking_lot::Mutex;
use pi_durable::errors::error_message;
use pi_durable::ids::id_from_number;
use pi_durable::storage::sqlite::SqliteStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_database;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    DocumentPoint, EntryQuery, Id, ROOT_CONVERSATION_ID, Seq, Storage, StorageWrite,
};
use serde_json::{Value, json};
use tokio::sync::oneshot;

fn context() -> &'static Context {
    &BACKGROUND_CONTEXT
}

fn writes(values: Value) -> Vec<StorageWrite> {
    serde_json::from_value(values).unwrap()
}

fn root() -> Vec<StorageWrite> {
    writes(json!([{ "type": "conversation", "value": { "id": ROOT_CONVERSATION_ID } }]))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettlementMode {
    Immediate,
    Delay,
    Reject,
}

struct Settlement {
    mode: SettlementMode,
    pending: Option<oneshot::Sender<()>>,
}

/// A database whose next transaction settles only when the test calls `settle()`, and rejects after its callback
/// resolved in `Reject` mode.
#[derive(Clone)]
struct ControlledSettlementDatabase {
    delegate: Arc<NodeSqliteDatabase>,
    settlement: Arc<Mutex<Settlement>>,
}

impl ControlledSettlementDatabase {
    fn new(delegate: NodeSqliteDatabase) -> Self {
        Self {
            delegate: Arc::new(delegate),
            settlement: Arc::new(Mutex::new(Settlement {
                mode: SettlementMode::Immediate,
                pending: None,
            })),
        }
    }

    fn control_next_settlement(&self, mode: SettlementMode) {
        assert_ne!(mode, SettlementMode::Immediate);
        let mut settlement = self.settlement.lock();
        assert!(
            settlement.pending.is_none(),
            "A settlement is already pending"
        );
        settlement.mode = mode;
    }

    fn settle(&self) {
        let pending = self.settlement.lock().pending.take();
        let Some(settle) = pending else {
            panic!("No settlement is pending");
        };
        // The settlement may have been dropped with its transaction.
        let _ = settle.send(());
    }
}

impl SqliteExecutor for ControlledSettlementDatabase {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        self.delegate.exec(sql)
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        self.delegate.run(sql, params)
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        self.delegate.run_counted(sql, params)
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        self.delegate.get(sql, params)
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        self.delegate.all(sql, params)
    }
}

impl SqliteDatabase for ControlledSettlementDatabase {
    fn transaction_dyn<'a>(
        &'a self,
        callback: TransactionCallback<'a>,
    ) -> BoxFuture<'a, Result<(), TransactionFailure>> {
        let (mode, settled) = {
            let mut settlement = self.settlement.lock();
            let mode = std::mem::replace(&mut settlement.mode, SettlementMode::Immediate);
            if mode == SettlementMode::Immediate {
                (mode, None)
            } else {
                let (settle, settled) = oneshot::channel();
                settlement.pending = Some(settle);
                (mode, Some(settled))
            }
        };
        let Some(settled) = settled else {
            return self.delegate.transaction_dyn(callback);
        };
        let resolved = Arc::new(Mutex::new(false));
        let callback_resolved = resolved.clone();
        let settlement = self.delegate.transaction_dyn(Box::new(move |transaction| {
            Box::pin(async move {
                let outcome = callback(transaction).await;
                *callback_resolved.lock() = outcome == CallbackSettled::Resolved;
                if mode == SettlementMode::Reject {
                    CallbackSettled::Rejected
                } else {
                    outcome
                }
            })
        }));
        Box::pin(async move {
            let result = settlement.await;
            drop(settled.await);
            match result {
                Err(TransactionFailure::RolledBack) if *resolved.lock() => {
                    Err(TransactionFailure::Statement(SqliteError::message(
                        "controlled settlement rejection",
                    )))
                }
                result => result,
            }
        })
    }

    fn close(&self) -> SqliteFuture<()> {
        self.delegate.close()
    }
}

/// `PrepareCountingDatabaseSync`: a connection counting what it prepares, by SQL.
struct PrepareCounts(Arc<Mutex<Vec<(String, usize)>>>);

impl PrepareCounts {
    fn repeated_prepares(&self) -> Vec<String> {
        self.0
            .lock()
            .iter()
            .filter(|(_, count)| *count > 1)
            .map(|(sql, _)| sql.clone())
            .collect()
    }
}

fn prepare_counting_database_sync() -> (DatabaseSync, PrepareCounts) {
    let mut connection = DatabaseSync::open(":memory:", DatabaseSyncOptions::default()).unwrap();
    let counts: Arc<Mutex<Vec<(String, usize)>>> = Arc::default();
    let counted = counts.clone();
    let mut index: HashMap<String, usize> = HashMap::new();
    connection.set_prepare_spy(Box::new(move |sql| {
        let mut counts = counted.lock();
        let at = *index.entry(sql.to_owned()).or_insert_with(|| {
            counts.push((sql.to_owned(), 0));
            counts.len() - 1
        });
        counts[at].1 += 1;
    }));
    (connection, PrepareCounts(counts))
}

fn entry_write(id: u64, kind: &str) -> Value {
    json!({ "type": "entry", "value": { "id": id, "conversationId": ROOT_CONVERSATION_ID, "kind": kind } })
}

fn type_id_of<T: 'static>(_: &T) -> TypeId {
    TypeId::of::<T>()
}

mod portable_sqlite_facade_settlement {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn re_exports_the_chord_driver_classes_and_node_opener_without_wrapping_them() {
        assert_eq!(
            TypeId::of::<pi_durable::storage::sqlite::node::NodeSqliteDatabase>(),
            TypeId::of::<chord::sqlite::node::NodeSqliteDatabase>()
        );
        // A wrapper would return a future of its own type.
        let durable: fn(&'static str, NodeSqliteDatabaseOptions) -> _ =
            pi_durable::storage::sqlite::node::open_node_sqlite_database;
        let chord: fn(&'static str, NodeSqliteDatabaseOptions) -> _ =
            chord::sqlite::node::open_node_sqlite_database;
        assert_eq!(type_id_of(&durable), type_id_of(&chord));
    }

    #[tokio::test]
    async fn prepares_each_storage_statement_once_per_connection_and_reuses_it_across_transactions()
    {
        let (connection, counts) = prepare_counting_database_sync();
        let storage = SqliteStorage::open(
            NodeSqliteDatabase::new(connection, NodeSqliteMode::ReadWrite),
            Default::default(),
        )
        .await
        .unwrap();
        commit_writes(&storage, root(), context()).await.unwrap();
        commit_writes(
            &storage,
            writes(Value::Array(
                (0..100)
                    .map(|index| entry_write(index + 2, "cached"))
                    .collect(),
            )),
            context(),
        )
        .await
        .unwrap();
        commit_writes(
            &storage,
            writes(json!([entry_write(102, "cached-again")])),
            context(),
        )
        .await
        .unwrap();
        let kind = async |id: u64| {
            storage
                .entry(id_from_number(id), context())
                .await
                .unwrap()
                .map(|stored| stored.entry.kind)
        };
        assert_eq!(kind(2).await.as_deref(), Some("cached"));
        assert_eq!(kind(102).await.as_deref(), Some("cached-again"));
        let error = commit_writes(&storage, root(), context())
            .await
            .unwrap_err();
        assert!(
            error_message(&error).contains("ID 1 already belongs to conversation"),
            "{error}"
        );
        assert_eq!(kind(2).await.as_deref(), Some("cached"));
        assert_eq!(counts.repeated_prepares(), Vec::<String>::new());
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_storage_commits_in_call_order() {
        let database = open_node_sqlite_database(":memory:", Default::default())
            .await
            .unwrap();
        let storage = SqliteStorage::open(database, Default::default())
            .await
            .unwrap();
        let batches = [root()];
        let mut receive = |_: usize, _: Seq| {};
        let mut commit = Box::pin(storage.commit(&batches, &mut receive, context()));
        assert!(poll!(&mut commit).is_pending());
        let read = storage.conversation(ROOT_CONVERSATION_ID, context());
        let (committed, read) = futures::join!(commit, read);
        committed.unwrap();
        assert_eq!(
            serde_json::to_value(read.unwrap()).unwrap(),
            json!({ "id": ROOT_CONVERSATION_ID })
        );
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_admitted_multi_query_reads_finish_before_storage_closes() {
        let storage = SqliteStorage::open(
            open_node_sqlite_database(":memory:", Default::default())
                .await
                .unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
        let entry_id = 2;
        commit_writes(
            &storage,
            writes(json!([
                { "type": "conversation", "value": { "id": ROOT_CONVERSATION_ID } },
                entry_write(entry_id, "probe"),
            ])),
            context(),
        )
        .await
        .unwrap();
        let query = EntryQuery {
            conversation_id: ROOT_CONVERSATION_ID,
            min_entry_id: None,
            max_entry_id: None,
            order: None,
        };
        let mut scan = Box::pin(storage.scan_entries(&query, 10, None, context()));
        let mut entry =
            Box::pin(storage.entry_in(ROOT_CONVERSATION_ID, id_from_number(entry_id), context()));
        let mut head =
            Box::pin(storage.find_latest_head_marker(ROOT_CONVERSATION_ID, None, context()));
        assert!(poll!(&mut scan).is_pending());
        assert!(poll!(&mut entry).is_pending());
        assert!(poll!(&mut head).is_pending());
        let mut closed = Box::pin(storage.close(context()));
        assert!(poll!(&mut closed).is_pending());
        // A repeated close settles only when the database is closed.
        let closed_again = storage.close(context());
        let (scan, entry, head, closed, closed_again) =
            futures::join!(scan, entry, head, closed, closed_again);
        assert_eq!(
            scan.unwrap()
                .items
                .iter()
                .map(|item| item.id.get())
                .collect::<Vec<_>>(),
            [entry_id]
        );
        assert_eq!(
            entry.unwrap().map(|stored| stored.entry.kind).as_deref(),
            Some("probe")
        );
        assert!(head.unwrap().is_none());
        closed.unwrap();
        closed_again.unwrap();
        let error = storage
            .scan_entries(&query, 10, None, context())
            .await
            .unwrap_err();
        assert!(
            error_message(&error).contains("SqliteStorage is closed"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn awaits_async_transaction_settlement_and_adopts_ids_only_after_success() {
        let database = ControlledSettlementDatabase::new(
            open_node_sqlite_database(":memory:", Default::default())
                .await
                .unwrap(),
        );
        database.control_next_settlement(SettlementMode::Delay);
        let mut opening = Box::pin(SqliteStorage::open(database.clone(), Default::default()));
        assert!(poll!(&mut opening).is_pending());
        tokio::task::yield_now().await;
        assert!(poll!(&mut opening).is_pending());
        database.settle();
        let storage = opening.await.unwrap();

        database.control_next_settlement(SettlementMode::Delay);
        let settled = writes(json!([entry_write(100, "settled")]));
        let mut committing = Box::pin(commit_writes(&storage, settled, context()));
        assert!(poll!(&mut committing).is_pending());
        assert_eq!(storage.mint_id().await.unwrap(), 2);
        database.settle();
        assert_eq!(committing.await.unwrap(), Seq(1));
        assert_eq!(storage.mint_id().await.unwrap(), 101);

        database.control_next_settlement(SettlementMode::Reject);
        let rejected = writes(json!([entry_write(200, "rejected")]));
        let mut rejecting = Box::pin(commit_writes(&storage, rejected, context()));
        assert!(poll!(&mut rejecting).is_pending());
        assert_eq!(storage.mint_id().await.unwrap(), 102);
        database.settle();
        let error = rejecting.await.unwrap_err();
        assert!(
            error_message(&error).contains("controlled settlement rejection"),
            "{error}"
        );
        assert_eq!(storage.mint_id().await.unwrap(), 103);
        assert!(
            storage
                .entry(id_from_number(200), context())
                .await
                .unwrap()
                .is_none()
        );
        storage.close(context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_a_document_from_one_committed_state_while_a_commit_replaces_its_base() {
        let id = 5;
        // Each yield count starts the commit at a different point of the read's record and revision queries.
        for yields in 0..16 {
            let storage = SqliteStorage::open(
                open_node_sqlite_database(":memory:", Default::default())
                    .await
                    .unwrap(),
                Default::default(),
            )
            .await
            .unwrap();
            commit_writes(
                &storage,
                writes(json!([{
                    "type": "document.create",
                    "record": { "id": id, "kind": "replaced", "scope": { "kind": "session" } },
                    "content": { "kind": "base", "version": 1, "value": { "value": 1 } },
                }])),
                context(),
            )
            .await
            .unwrap();
            let mut read =
                Box::pin(storage.document(id_from_number(id), DocumentPoint::Current, context()));
            let mut stored = match poll!(&mut read) {
                Poll::Ready(stored) => Some(stored),
                Poll::Pending => None,
            };
            for _ in 0..yields {
                tokio::task::yield_now().await;
                if stored.is_none()
                    && let Poll::Ready(read) = poll!(&mut read)
                {
                    stored = Some(read);
                }
            }
            let replace = commit_writes(
                &storage,
                writes(json!([{
                    "type": "document.change",
                    "id": id,
                    "content": { "kind": "base", "version": 1, "value": { "value": 2 } },
                }])),
                context(),
            );
            let stored = match stored {
                Some(stored) => {
                    replace.await.unwrap();
                    stored
                }
                None => {
                    let (stored, replaced) = futures::join!(read, replace);
                    replaced.unwrap();
                    stored
                }
            };
            let value = serde_json::to_value(stored.unwrap().map(|stored| stored.value)).unwrap();
            assert!(
                [json!({ "value": 1 }), json!({ "value": 2 })].contains(&value),
                "{value}"
            );
            storage.close(context()).await.unwrap();
        }
    }
}
