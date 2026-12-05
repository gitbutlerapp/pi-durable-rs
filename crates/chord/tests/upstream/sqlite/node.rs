//! Port of packages/chord/test/sqlite/node.test.ts at upstream 0b251093e.
//!
//! A promise that runs without being awaited is a spawned task (a Rust future runs only when polled); the database
//! is shared through an `Arc` to reach it. `await Promise.resolve()` yields to the runtime and gives the connection
//! thread a moment, so an operation that wrongly ran would have settled. Spies on `DatabaseSync.prototype` are
//! `DatabaseSync`'s exec and prepare hooks, set on a connection the case opens and hands to `NodeSqliteDatabase::new`
//! as `openNodeSqliteDatabase` does. `AggregateError` is `SqliteError::RollbackFailed`; `toBe(own)` checks that the
//! callback's own error came back.

use std::sync::Arc;
use std::time::Duration;

use chord::sqlite::node::{
    DatabaseSync, DatabaseSyncOptions, NodeSqliteDatabase, NodeSqliteDatabaseOptions,
    NodeSqliteMode, exec_sql, open_node_sqlite_database,
};
use chord::sqlite::{SqliteDatabase, SqliteDatabaseExt, SqliteError, SqliteExecutor};
use parking_lot::Mutex;
use serde_json::json;

use crate::sqlite::helpers::{Thrown, row_json, rows_json, run_changes, run_changes_expected};

async fn open() -> NodeSqliteDatabase {
    open_node_sqlite_database(":memory:", NodeSqliteDatabaseOptions::default())
        .await
        .unwrap()
}

/// `await Promise.resolve()`, with time for the connection thread to run anything it wrongly could.
async fn settle() {
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    tokio::task::yield_now().await;
}

mod node_sqlite_driver {
    use super::*;

    #[tokio::test]
    async fn configures_connection_defaults_and_accepts_explicit_settings() {
        for options in [
            NodeSqliteDatabaseOptions::default(),
            NodeSqliteDatabaseOptions {
                busy_timeout_ms: Some(123),
                wal_auto_checkpoint_pages: Some(0),
                ..Default::default()
            },
        ] {
            let database = open_node_sqlite_database(":memory:", options)
                .await
                .unwrap();
            assert_eq!(
                row_json(
                    database
                        .get("PRAGMA busy_timeout", &[])
                        .await
                        .unwrap()
                        .as_ref()
                ),
                json!({ "timeout": options.busy_timeout_ms.unwrap_or(5_000) })
            );
            assert_eq!(
                row_json(
                    database
                        .get("PRAGMA wal_autocheckpoint", &[])
                        .await
                        .unwrap()
                        .as_ref()
                ),
                json!({ "wal_autocheckpoint": options.wal_auto_checkpoint_pages.unwrap_or(1_000) })
            );
            assert_eq!(
                row_json(
                    database
                        .get("PRAGMA synchronous", &[])
                        .await
                        .unwrap()
                        .as_ref()
                ),
                json!({ "synchronous": 1 })
            );
            database.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn keeps_the_most_recently_used_prepared_statements_and_prepares_evicted_ones_again() {
        let mut connection = DatabaseSync::open(
            ":memory:",
            DatabaseSyncOptions {
                timeout: 5_000,
                read_only: false,
            },
        )
        .unwrap();
        let prepare = Arc::new(Mutex::new(Vec::<String>::new()));
        let calls = prepare.clone();
        connection.set_prepare_spy(Box::new(move |sql| calls.lock().push(sql.to_owned())));
        let database = NodeSqliteDatabase::new(connection, NodeSqliteMode::ReadWrite);
        for i in 0..300 {
            database
                .get(&format!("SELECT {i} AS n"), &[])
                .await
                .unwrap();
        }
        let prepared = prepare.lock().len();
        assert_eq!(
            row_json(database.get("SELECT 299 AS n", &[]).await.unwrap().as_ref()),
            json!({ "n": 299 })
        );
        assert_eq!(prepare.lock().len(), prepared);
        assert_eq!(
            row_json(database.get("SELECT 0 AS n", &[]).await.unwrap().as_ref()),
            json!({ "n": 0 })
        );
        assert_eq!(prepare.lock().len(), prepared + 1);
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn reports_the_rows_a_statement_changed_without_index_writes() {
        let database = open().await;
        assert_eq!(run_changes(&database).await, run_changes_expected());
        let in_transaction = database
            .transaction(|handle| async move {
                handle
                    .run_counted(
                        "INSERT INTO changes_probe VALUES (?, ?, ?)",
                        &["t".into(), "t/1".into(), 1.into()],
                    )
                    .await
            })
            .await
            .unwrap();
        assert_eq!(in_transaction, 1);
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn commits_work_done_through_the_transaction_handle_and_closes_idempotently() {
        let database = open().await;
        database
            .transaction(|transaction| async move {
                transaction
                    .exec("CREATE TABLE async_probe (value INTEGER)")
                    .await?;
                transaction
                    .run("INSERT INTO async_probe (value) VALUES (?)", &[1.into()])
                    .await
            })
            .await
            .unwrap();
        assert_eq!(
            row_json(
                database
                    .get("SELECT value FROM async_probe", &[])
                    .await
                    .unwrap()
                    .as_ref()
            ),
            json!({ "value": 1 })
        );
        database.close().await.unwrap();
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn serializes_concurrent_transactions() {
        let database = Arc::new(open().await);
        database
            .exec("CREATE TABLE transaction_queue (value INTEGER)")
            .await
            .unwrap();
        let (mark_first_started, first_started) = tokio::sync::oneshot::channel::<()>();
        let (release_first, first_gate) = tokio::sync::oneshot::channel::<()>();
        let first = tokio::spawn({
            let database = database.clone();
            async move {
                database
                    .transaction(|transaction| async move {
                        transaction
                            .exec("INSERT INTO transaction_queue (value) VALUES (1)")
                            .await?;
                        mark_first_started.send(()).unwrap();
                        first_gate.await.unwrap();
                        Ok::<_, SqliteError>(())
                    })
                    .await
            }
        });
        first_started.await.unwrap();

        let second_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let second = tokio::spawn({
            let database = database.clone();
            let second_started = second_started.clone();
            async move {
                database
                    .transaction(|transaction| async move {
                        second_started.store(true, std::sync::atomic::Ordering::SeqCst);
                        transaction
                            .exec("INSERT INTO transaction_queue (value) VALUES (2)")
                            .await
                    })
                    .await
            }
        });
        settle().await;
        assert!(!second_started.load(std::sync::atomic::Ordering::SeqCst));

        release_first.send(()).unwrap();
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        assert_eq!(
            rows_json(
                &database
                    .all("SELECT value FROM transaction_queue ORDER BY value", &[])
                    .await
                    .unwrap()
            ),
            json!([{ "value": 1 }, { "value": 2 }])
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn runs_operations_in_call_order_whether_they_start_immediately_or_wait() {
        let database = open().await;
        database
            .exec("CREATE TABLE call_order (value INTEGER)")
            .await
            .unwrap();
        // Operations called during a transaction must neither see its uncommitted rows nor join its rollback.
        let transaction = database.transaction(|handle| async move {
            handle
                .run("INSERT INTO call_order (value) VALUES (?)", &[1.into()])
                .await?;
            tokio::task::yield_now().await;
            Err::<(), _>(Thrown::error("roll back"))
        });
        let before_write = database.all("SELECT value FROM call_order ORDER BY value", &[]);
        let write = database.run("INSERT INTO call_order (value) VALUES (?)", &[2.into()]);
        let after_write = database.all("SELECT value FROM call_order ORDER BY value", &[]);
        let error = transaction.await.unwrap_err();
        assert!(error.to_string().contains("roll back"), "{error}");
        write.await.unwrap();
        assert_eq!(rows_json(&before_write.await.unwrap()), json!([]));
        assert_eq!(
            rows_json(&after_write.await.unwrap()),
            json!([{ "value": 2 }])
        );

        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn queues_ordinary_operations_behind_an_active_transaction() {
        let database = Arc::new(open().await);
        database
            .exec("CREATE TABLE operation_queue (value INTEGER)")
            .await
            .unwrap();
        let (mark_transaction_started, transaction_started) = tokio::sync::oneshot::channel::<()>();
        let (release_transaction, transaction_gate) = tokio::sync::oneshot::channel::<()>();
        let pending = tokio::spawn({
            let database = database.clone();
            async move {
                database
                    .transaction(|transaction| async move {
                        transaction
                            .exec("INSERT INTO operation_queue (value) VALUES (1)")
                            .await?;
                        mark_transaction_started.send(()).unwrap();
                        transaction_gate.await.unwrap();
                        Ok::<_, SqliteError>(())
                    })
                    .await
            }
        });
        transaction_started.await.unwrap();

        let write = tokio::spawn(database.exec("INSERT INTO operation_queue (value) VALUES (2)"));
        let read =
            tokio::spawn(database.all("SELECT value FROM operation_queue ORDER BY value", &[]));
        settle().await;
        assert!(!write.is_finished());
        assert!(!read.is_finished());

        release_transaction.send(()).unwrap();
        pending.await.unwrap().unwrap();
        write.await.unwrap().unwrap();
        assert_eq!(
            rows_json(&read.await.unwrap().unwrap()),
            json!([{ "value": 1 }, { "value": 2 }])
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn queues_database_calls_made_synchronously_by_a_transaction_that_started_immediately() {
        let database = Arc::new(open().await);
        database
            .exec("CREATE TABLE barrier_probe (value INTEGER)")
            .await
            .unwrap();
        let outside = Arc::new(Mutex::new(None));
        let (database_in_callback, outside_in_callback) = (database.clone(), outside.clone());
        let transaction = database.transaction(move |handle| {
            // Misuse: this call must wait for the transaction instead of joining it.
            *outside_in_callback.lock() = Some(
                database_in_callback
                    .run("INSERT INTO barrier_probe (value) VALUES (?)", &[2.into()]),
            );
            async move {
                handle
                    .run("INSERT INTO barrier_probe (value) VALUES (?)", &[1.into()])
                    .await?;
                tokio::task::yield_now().await;
                Err::<(), _>(Thrown::error("roll back"))
            }
        });
        let error = transaction.await.unwrap_err();
        assert!(error.to_string().contains("roll back"), "{error}");
        let outside = outside.lock().take().unwrap();
        outside.await.unwrap();
        assert_eq!(
            rows_json(
                &database
                    .all("SELECT value FROM barrier_probe", &[])
                    .await
                    .unwrap()
            ),
            json!([{ "value": 2 }])
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_transaction_handle_used_after_its_transaction_settles() {
        let database = open().await;
        database
            .exec("CREATE TABLE stale_probe (value INTEGER)")
            .await
            .unwrap();
        let handle: Arc<Mutex<Option<Arc<dyn SqliteExecutor>>>> = Arc::default();
        let slot = handle.clone();
        database
            .transaction(move |transaction| async move {
                *slot.lock() = Some(transaction.clone());
                transaction
                    .run("INSERT INTO stale_probe (value) VALUES (?)", &[1.into()])
                    .await
            })
            .await
            .unwrap();
        let handle = handle.lock().take().unwrap();
        let stale = "SQLite transaction handle is no longer active";
        let error = handle
            .exec("INSERT INTO stale_probe (value) VALUES (2)")
            .await
            .unwrap_err();
        assert!(error.to_string().contains(stale), "{error}");
        let error = handle
            .run("INSERT INTO stale_probe (value) VALUES (?)", &[3.into()])
            .await
            .unwrap_err();
        assert!(error.to_string().contains(stale), "{error}");
        assert_eq!(
            rows_json(
                &database
                    .all("SELECT value FROM stale_probe", &[])
                    .await
                    .unwrap()
            ),
            json!([{ "value": 1 }])
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn does_not_preserve_the_callback_error_when_rollback_itself_fails() {
        let database = open().await;
        database
            .exec("CREATE TABLE rollback_probe (value INTEGER)")
            .await
            .unwrap();
        let error = database
            .transaction(|transaction| async move {
                transaction
                    .exec("INSERT INTO rollback_probe (value) VALUES (1)")
                    .await?;
                transaction.exec("COMMIT").await?;
                Err::<(), _>(Thrown::error("rejected after an escaped commit"))
            })
            .await
            .unwrap_err();
        assert!(
            matches!(error, Thrown::Sqlite(SqliteError::RollbackFailed { .. })),
            "{error:?}"
        );
        assert_eq!(
            row_json(
                database
                    .get("SELECT value FROM rollback_probe", &[])
                    .await
                    .unwrap()
                    .as_ref()
            ),
            json!({ "value": 1 })
        );
        database.close().await.unwrap();
    }
}

mod read_only_connections {
    use super::*;

    #[tokio::test]
    async fn read_a_file_another_connection_writes_in_deferred_transactions_and_never_write_it() {
        let dir = tempfile::Builder::new()
            .prefix("chord-sqlite-")
            .tempdir()
            .unwrap();
        let file = dir.path().join("data.sqlite");
        let writer = Arc::new(
            open_node_sqlite_database(&file, NodeSqliteDatabaseOptions::default())
                .await
                .unwrap(),
        );
        writer
            .exec("CREATE TABLE probe (value INTEGER)")
            .await
            .unwrap();
        writer
            .run("INSERT INTO probe VALUES (1)", &[])
            .await
            .unwrap();
        // `openNodeSqliteDatabase(file, { mode: "read-only" })`, with a spy on its connection's exec.
        let mut connection = DatabaseSync::open(
            &file,
            DatabaseSyncOptions {
                timeout: 5_000,
                read_only: true,
            },
        )
        .unwrap();
        let exec = Arc::new(Mutex::new(Vec::<String>::new()));
        let calls = exec.clone();
        connection.set_exec(Box::new(move |connection, sql| {
            calls.lock().push(sql.to_owned());
            exec_sql(connection, sql)
        }));
        let reader = NodeSqliteDatabase::new(connection, NodeSqliteMode::ReadOnly);
        // One snapshot per transaction: a write committed meanwhile shows in the next one.
        let (before, after) = reader
            .transaction({
                let writer = writer.clone();
                move |tx| async move {
                    let before = tx.all("SELECT value FROM probe", &[]).await?;
                    writer.run("INSERT INTO probe VALUES (2)", &[]).await?;
                    Ok::<_, SqliteError>((before, tx.all("SELECT value FROM probe", &[]).await?))
                }
            })
            .await
            .unwrap();
        assert_eq!(
            json!([rows_json(&before), rows_json(&after)]),
            json!([[{ "value": 1 }], [{ "value": 1 }]])
        );
        assert_eq!(*exec.lock(), ["BEGIN", "COMMIT"]);
        assert_eq!(
            rows_json(&reader.all("SELECT value FROM probe", &[]).await.unwrap()),
            json!([{ "value": 1 }, { "value": 2 }])
        );
        let error = reader
            .run("INSERT INTO probe VALUES (3)", &[])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("readonly"), "{error}");
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        assert!(
            open_node_sqlite_database(
                dir.path().join("missing.sqlite"),
                NodeSqliteDatabaseOptions {
                    mode: Some(NodeSqliteMode::ReadOnly),
                    ..Default::default()
                },
            )
            .await
            .is_err()
        );
    }
}

mod the_outcome_of_a_transaction_slice_6b_d4 {
    use super::*;

    /// A facade on `:memory:` whose next `statement` throws (and a `ROLLBACK` still rolls back).
    fn faulty(statement: Option<&'static str>) -> NodeSqliteDatabase {
        let mut database = DatabaseSync::open(":memory:", DatabaseSyncOptions::default()).unwrap();
        let mut failing = statement;
        database.set_exec(Box::new(move |connection, sql| {
            if Some(sql) != failing {
                return exec_sql(connection, sql);
            }
            failing = None;
            if sql == "ROLLBACK" {
                exec_sql(connection, sql)?;
            }
            Err(SqliteError::message(format!("{sql} failed")))
        }));
        NodeSqliteDatabase::new(database, NodeSqliteMode::ReadWrite)
    }

    #[tokio::test]
    async fn rejects_with_the_callback_s_own_error_after_a_rollback_the_caller_knows_it_never_committed()
     {
        let database = faulty(None);
        database.exec("CREATE TABLE t (n INTEGER)").await.unwrap();
        let outcome = database
            .transaction(|handle| async move {
                handle.run("INSERT INTO t VALUES (1)", &[]).await?;
                Err::<(), _>(Thrown::error("refused"))
            })
            .await;
        assert!(
            matches!(outcome, Err(Thrown::Error(ref own)) if own == "refused"),
            "{outcome:?}"
        );
        assert_eq!(
            rows_json(&database.all("SELECT n FROM t", &[]).await.unwrap()),
            json!([])
        );
    }

    async fn rejects_with_another_error_when_fails(statement: &'static str) {
        let database = faulty(Some(statement));
        let outcome = database.transaction(|_| async { Ok::<_, Thrown>(1) }).await;
        let error = outcome.unwrap_err();
        assert!(
            error.to_string().contains(&format!("{statement} failed")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rejects_with_another_error_when_begin_immediate_fails() {
        rejects_with_another_error_when_fails("BEGIN IMMEDIATE").await;
    }

    #[tokio::test]
    async fn rejects_with_another_error_when_commit_fails() {
        rejects_with_another_error_when_fails("COMMIT").await;
    }

    #[tokio::test]
    async fn rejects_with_an_aggregateerror_not_the_callback_s_error_when_its_rollback_fails() {
        let database = faulty(Some("ROLLBACK"));
        let error = database
            .transaction(|_| async { Err::<(), _>(Thrown::error("refused")) })
            .await
            .unwrap_err();
        assert!(
            matches!(error, Thrown::Sqlite(SqliteError::RollbackFailed { .. })),
            "{error:?}"
        );
        assert!(!matches!(error, Thrown::Error(_)));
    }
}

/// Rust-only cases: what the queue does where a Rust future, unlike a promise, can be dropped.
mod rust_port {
    use super::*;

    /// A transaction waiting behind another whose future is dropped still runs its callback and commits, as upstream's
    /// promise chain runs whether or not anyone awaits it: it is a task of the caller's runtime.
    #[tokio::test]
    async fn a_transaction_whose_future_is_dropped_still_runs_and_commits() {
        let database = open().await;
        database
            .exec("CREATE TABLE dropped_runs (value INTEGER)")
            .await
            .unwrap();
        let (release_first, first_gate) = tokio::sync::oneshot::channel::<()>();
        let first = database.transaction(|transaction| async move {
            transaction
                .exec("INSERT INTO dropped_runs (value) VALUES (1)")
                .await?;
            first_gate.await.unwrap();
            Ok::<_, SqliteError>(())
        });
        drop(database.transaction(|transaction| async move {
            transaction
                .exec("INSERT INTO dropped_runs (value) VALUES (2)")
                .await
        }));
        let write = database.run("INSERT INTO dropped_runs (value) VALUES (?)", &[3.into()]);
        release_first.send(()).unwrap();
        first.await.unwrap();
        write.await.unwrap();
        assert_eq!(
            rows_json(
                &database
                    .all("SELECT value FROM dropped_runs ORDER BY value", &[])
                    .await
                    .unwrap()
            ),
            json!([{ "value": 1 }, { "value": 2 }, { "value": 3 }])
        );
        database.close().await.unwrap();
    }

    /// Outside a tokio runtime the caller's future runs a transaction's chain. A transaction waiting behind another
    /// whose future is dropped there begins, finds nobody to run its callback, and rolls back once the one before it
    /// ended. What waited behind it then waits for the next transaction, as upstream's queue runs nothing while a
    /// transaction holds the connection: the plain write after that transaction is not part of it, so its rollback
    /// keeps the write, and the transaction after the write begins once the write ran.
    #[test]
    fn a_dropped_waiting_transaction_lets_the_next_transaction_hold_the_connection_alone() {
        futures::executor::block_on(a_dropped_waiting_transaction_outside_a_runtime());
    }

    async fn a_dropped_waiting_transaction_outside_a_runtime() {
        let database = open().await;
        database
            .exec("CREATE TABLE dropped_waiter (value INTEGER)")
            .await
            .unwrap();
        let (release_first, first_gate) = tokio::sync::oneshot::channel::<()>();
        let first = database.transaction(|transaction| async move {
            transaction
                .exec("INSERT INTO dropped_waiter (value) VALUES (1)")
                .await?;
            first_gate.await.unwrap();
            Ok::<_, SqliteError>(())
        });
        drop(database.transaction(|transaction| async move {
            transaction
                .exec("INSERT INTO dropped_waiter (value) VALUES (2)")
                .await
        }));
        let rolled_back = database.transaction(|transaction| async move {
            transaction
                .exec("INSERT INTO dropped_waiter (value) VALUES (3)")
                .await?;
            Err::<(), _>(Thrown::error("roll back"))
        });
        let write = database.run("INSERT INTO dropped_waiter (value) VALUES (?)", &[4.into()]);
        let last = database.transaction(|transaction| async move {
            transaction
                .exec("INSERT INTO dropped_waiter (value) VALUES (5)")
                .await
        });
        release_first.send(()).unwrap();
        let (first, rolled_back, write, last) = tokio::join!(first, rolled_back, write, last);
        first.unwrap();
        let error = rolled_back.unwrap_err();
        assert!(error.to_string().contains("roll back"), "{error}");
        write.unwrap();
        last.unwrap();
        assert_eq!(
            rows_json(
                &database
                    .all("SELECT value FROM dropped_waiter ORDER BY value", &[])
                    .await
                    .unwrap()
            ),
            json!([{ "value": 1 }, { "value": 4 }, { "value": 5 }])
        );
        database.close().await.unwrap();
    }
}
