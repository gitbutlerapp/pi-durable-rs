//! Port of packages/chord/test/sqlite/helpers.ts at upstream 867444aa6.
//!
//! Not ported: durableObjectStorage: a stand-in for Cloudflare's Durable Object storage, which only the Cloudflare
//! adapter's tests (out of scope: Cloudflare Workers runtime) use.
//! Not ported: `listCounting`, `visitCounting` and their helpers `reads`, `LIST_PLACEHOLDER`, `listSlots`, `OWN_FROM`,
//! `visiting`: facades counting the list values and rows a read reaches, which only Chord's store tests (out of scope,
//! PLAN.md section 2) and their own test file, sqlite/helpers.test.ts, use.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chord::sqlite::node::{DatabaseSync, DatabaseSyncOptions, NodeSqliteDatabase, NodeSqliteMode};
use chord::sqlite::{SqliteExecutor, SqliteRow, SqliteValue};
use rusqlite::hooks::{AuthAction, Authorization};
use serde_json::{Value, json};

/// Rows as JavaScript sees them: an array of row objects.
pub fn rows_json(rows: &[SqliteRow]) -> Value {
    Value::Array(rows.iter().map(SqliteRow::to_json).collect())
}

/// A row as JavaScript sees it: its object, or `undefined` (`null` here).
pub fn row_json(row: Option<&SqliteRow>) -> Value {
    row.map_or(Value::Null, SqliteRow::to_json)
}

/// `new Error(message)`, thrown by a transaction callback.
#[derive(Debug, thiserror::Error)]
pub enum Thrown {
    #[error("{0}")]
    Error(String),
    #[error(transparent)]
    Sqlite(#[from] chord::sqlite::SqliteError),
}

impl Thrown {
    pub fn error(message: &str) -> Self {
        Self::Error(message.to_owned())
    }
}

/// The rows each kind of statement changes, as `run_counted` reports them: on a table with two indexes, so a driver that counted
/// index writes (a Durable Object cursor's `rowsWritten`) would report more.
pub async fn run_changes(database: &dyn SqliteExecutor) -> Value {
    database
        .exec(
            "CREATE TABLE changes_probe (id TEXT PRIMARY KEY, path TEXT NOT NULL, n INTEGER NOT NULL) STRICT, WITHOUT ROWID",
        )
        .await
        .unwrap();
    database
        .exec("CREATE INDEX changes_probe_path ON changes_probe (path, id)")
        .await
        .unwrap();
    database
        .exec("CREATE INDEX changes_probe_n ON changes_probe (n, id)")
        .await
        .unwrap();
    for i in 0..10 {
        database
            .run(
                "INSERT INTO changes_probe VALUES (?, ?, ?)",
                &[format!("k{i}").into(), format!("a/{i}").into(), i.into()],
            )
            .await
            .unwrap();
    }
    let changes =
        async |sql: &str, params: &[SqliteValue]| database.run_counted(sql, params).await.unwrap();
    json!({
        "insert": changes("INSERT INTO changes_probe VALUES (?, ?, ?)", &["x".into(), "a/x".into(), 99.into()]).await,
        "update": changes("UPDATE changes_probe SET path = ? WHERE id = ?", &["b/x".into(), "x".into()]).await,
        "none": changes("UPDATE changes_probe SET n = 0 WHERE id = ?", &["absent".into()]).await,
        "bulk": changes("UPDATE changes_probe SET path = 'c/' || substr(path, 3) WHERE path >= 'a/' AND path < 'a0'", &[]).await,
        "upsert": changes(
            "INSERT INTO changes_probe VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET n = excluded.n",
            &["x".into(), "b/x".into(), 5.into()],
        )
        .await,
        "delete": changes("DELETE FROM changes_probe WHERE id = ?", &["x".into()]).await,
        "bulkDelete": changes("DELETE FROM changes_probe WHERE path >= 'c/' AND path < 'c0'", &[]).await,
    })
}

/// What `run_changes` reports on every driver.
pub fn run_changes_expected() -> Value {
    json!({ "insert": 1, "update": 1, "none": 0, "bulk": 10, "upsert": 1, "delete": 1, "bulkDelete": 10 })
}

/// Whether the driver can count compiles: rusqlite's authorizer always can, where node:sqlite needs
/// `DatabaseSync.setAuthorizer` (Node 26 has it, Node 24.4 has not).
pub const COUNTS_COMPILES: bool = true;

/// A SQLite facade on `:memory:` counting the `SELECT`s SQLite compiles: its authorizer is asked only while a
/// statement compiles, so a cached statement that counts again was prepared again (a bound `LIMIT ?` does that at every
/// run, D83).
pub struct CompileCounting {
    pub db: NodeSqliteDatabase,
    pub compiles: Arc<AtomicUsize>,
}

impl CompileCounting {
    pub fn compiles(&self) -> usize {
        self.compiles.load(Ordering::SeqCst)
    }
}

pub fn compile_counting() -> CompileCounting {
    let mut database = DatabaseSync::open(":memory:", DatabaseSyncOptions::default()).unwrap();
    let compiles = Arc::new(AtomicUsize::new(0));
    let counted = compiles.clone();
    database
        .connection_mut()
        .authorizer(Some(move |context: rusqlite::hooks::AuthContext<'_>| {
            if matches!(context.action, AuthAction::Select) {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            Authorization::Allow
        }))
        .unwrap();
    CompileCounting {
        db: NodeSqliteDatabase::new(database, NodeSqliteMode::ReadWrite),
        compiles,
    }
}
