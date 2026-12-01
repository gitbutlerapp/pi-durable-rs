//! Port of packages/chord/test/sqlite/database.test.ts at upstream 0b251093e.
//!
//! Tests of the portable SQLite facade's shared rules (`src/sqlite/database.ts`): a bound limit (`BOUND_LIMIT`) limits
//! the rows as `LIMIT ?` does, and SQLite compiles its statement once, where a bare `LIMIT ?` compiles at every run.

use std::sync::LazyLock;

use chord::sqlite::node::{NodeSqliteDatabaseOptions, open_node_sqlite_database};
use chord::sqlite::{BOUND_LIMIT, SqliteDatabase, SqliteExecutor};

static SELECT_BARE: &str = "SELECT n FROM numbers WHERE n >= ? ORDER BY n LIMIT ?";
static SELECT_BOUND: LazyLock<String> =
    LazyLock::new(|| format!("SELECT n FROM numbers WHERE n >= ? ORDER BY n {BOUND_LIMIT}"));

/// `db` with a table of the numbers 0 to 9.
async fn numbers<D: SqliteDatabase>(db: D) -> D {
    db.exec("CREATE TABLE numbers (n INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    for n in 0..10 {
        db.run("INSERT INTO numbers VALUES (?)", &[n.into()])
            .await
            .unwrap();
    }
    db
}

mod a_bound_limit {
    use super::*;
    use crate::sqlite::helpers::{COUNTS_COMPILES, compile_counting};

    #[tokio::test]
    async fn limits_the_rows_as_limit_does_1_for_all() {
        let db = numbers(
            open_node_sqlite_database(":memory:", NodeSqliteDatabaseOptions::default())
                .await
                .unwrap(),
        )
        .await;
        let rows = async |sql: &str, limit: i64| -> Vec<i64> {
            db.all(sql, &[4.into(), limit.into()])
                .await
                .unwrap()
                .iter()
                .map(|row| row.get("n").and_then(|n| n.as_i64()).unwrap())
                .collect()
        };
        assert_eq!(rows(&SELECT_BOUND, 2).await, [4, 5]);
        assert_eq!(rows(&SELECT_BOUND, -1).await, [4, 5, 6, 7, 8, 9]);
        assert_eq!(rows(&SELECT_BOUND, 0).await, rows(SELECT_BARE, 0).await);
        db.close().await.unwrap();
    }

    // D83: SQLite's planner reads a bare `LIMIT ?`'s value, so each bind expires the statement and the next run
    // compiles it again (b1177's 11 µs against 0.9 µs a lookup). If a SQLite version stops doing either, this says so.
    #[tokio::test]
    async fn is_compiled_once_whatever_the_limit_a_bare_limit_compiles_at_every_run_skipped_where_node_sqlite_has_no_setauthorizer()
     {
        if !COUNTS_COMPILES {
            return;
        }
        let counting = compile_counting();
        let db = numbers(counting.db).await;
        let compiles = counting.compiles;
        let count = || compiles.load(std::sync::atomic::Ordering::SeqCst);
        let runs = async |sql: &str| -> usize {
            db.all(sql, &[0.into(), 1.into()]).await.unwrap();
            let before = count();
            for limit in [1, 1, 5, -1] {
                db.all(sql, &[0.into(), limit.into()]).await.unwrap();
            }
            count() - before
        };
        assert_eq!(runs(&SELECT_BOUND).await, 0);
        assert_eq!(runs(SELECT_BARE).await, 4);
        db.close().await.unwrap();
    }
}
