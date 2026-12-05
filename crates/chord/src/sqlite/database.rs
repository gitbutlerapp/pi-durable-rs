//! Port of packages/chord/src/sqlite/database.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `SqliteValue` keeps SQLite's own storage classes. Upstream's `number | bigint` is `Integer` or `Real`: node:sqlite
//!   reads every INTEGER as a JavaScript number and binds every number as a REAL, which an INTEGER, NUMERIC or STRICT
//!   INTEGER column stores as the same integer. Callers bind `Integer` where upstream binds an integral number.
//! - Rows are `SqliteRow`, an ordered map of column names to values, instead of `T extends object`.
//!   `SqliteRow::deserialize` reads one into a serde type.
//! - Every executor method takes its place in the operation order when it is called, as a JavaScript promise does,
//!   and returns a `'static` future of the result. Dropping the future does not withdraw the operation.
//! - The generic `transaction<T>` is `SqliteDatabaseExt::transaction` over the object safe
//!   `SqliteDatabase::transaction_dyn`, as `TelemetryContextExt::start_span` does in pi-telemetry. The callback's own
//!   error comes back unchanged; a failed `BEGIN`, `COMMIT` or `ROLLBACK` comes back as `E::from(SqliteError)`.
//! - The callback and its future are `'static`: a transaction runs whether or not anyone awaits it, as upstream's
//!   promise chain does, so it cannot borrow from its caller.
//! - Thrown `Error`s are `SqliteError` variants with upstream's messages; `AggregateError` is
//!   `SqliteError::RollbackFailed`.

use std::error::Error as StdError;
use std::future::Future;
use std::sync::Arc;

use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Serialize, Serializer};

/// Values supported by the portable SQLite drivers.
#[derive(Debug, Clone, PartialEq)]
pub enum SqliteValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl SqliteValue {
    /// The value as an integer, for an `Integer` (and a `Real` without a fraction, as a JavaScript number reads).
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Integer(value) => Some(*value),
            #[allow(clippy::cast_possible_truncation)]
            Self::Real(value) if value.fract() == 0.0 && value.is_finite() => Some(*value as i64),
            _ => None,
        }
    }

    /// The value as a JavaScript number, for an `Integer` or a `Real`.
    #[allow(clippy::cast_precision_loss)]
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Integer(value) => Some(*value as f64),
            Self::Real(value) => Some(*value),
            _ => None,
        }
    }

    /// The value as text, for a `Text`.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(value) => Some(value),
            _ => None,
        }
    }

    /// The value as bytes, for a `Blob`.
    pub fn as_blob(&self) -> Option<&[u8]> {
        match self {
            Self::Blob(value) => Some(value),
            _ => None,
        }
    }

    /// Whether the value is `Null`.
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

impl Serialize for SqliteValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Null => serializer.serialize_unit(),
            Self::Integer(value) => serializer.serialize_i64(*value),
            Self::Real(value) => serializer.serialize_f64(*value),
            Self::Text(value) => serializer.serialize_str(value),
            Self::Blob(value) => serializer.serialize_bytes(value),
        }
    }
}

impl From<i64> for SqliteValue {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<i32> for SqliteValue {
    fn from(value: i32) -> Self {
        Self::Integer(value.into())
    }
}

impl From<u32> for SqliteValue {
    fn from(value: u32) -> Self {
        Self::Integer(value.into())
    }
}

impl From<f64> for SqliteValue {
    fn from(value: f64) -> Self {
        Self::Real(value)
    }
}

impl From<bool> for SqliteValue {
    fn from(value: bool) -> Self {
        Self::Integer(value.into())
    }
}

impl From<&str> for SqliteValue {
    fn from(value: &str) -> Self {
        Self::Text(value.to_owned())
    }
}

impl From<String> for SqliteValue {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<&String> for SqliteValue {
    fn from(value: &String) -> Self {
        Self::Text(value.clone())
    }
}

impl From<Vec<u8>> for SqliteValue {
    fn from(value: Vec<u8>) -> Self {
        Self::Blob(value)
    }
}

impl From<&[u8]> for SqliteValue {
    fn from(value: &[u8]) -> Self {
        Self::Blob(value.to_vec())
    }
}

impl<T: Into<SqliteValue>> From<Option<T>> for SqliteValue {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

/// One result row: its columns by name, in the statement's column order. A name that occurs twice keeps its first
/// place and its last value, as node:sqlite's row objects do.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct SqliteRow(IndexMap<String, SqliteValue>);

impl SqliteRow {
    /// An empty row.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a column's value.
    pub fn insert(&mut self, column: impl Into<String>, value: SqliteValue) {
        self.0.insert(column.into(), value);
    }

    /// A column's value.
    pub fn get(&self, column: &str) -> Option<&SqliteValue> {
        self.0.get(column)
    }

    /// The columns and their values, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &SqliteValue)> {
        self.0
            .iter()
            .map(|(column, value)| (column.as_str(), value))
    }

    /// How many columns the row has.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the row has no columns.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The row as a JSON object, as JavaScript sees the row object (a blob is an array of its bytes).
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("a SQLite row is a JSON object")
    }

    /// Reads the row into `T` through its JSON object.
    pub fn deserialize<T: serde::de::DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        pi_js::from_value(self.to_json())
    }
}

impl Serialize for SqliteRow {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter())
    }
}

impl FromIterator<(String, SqliteValue)> for SqliteRow {
    fn from_iter<I: IntoIterator<Item = (String, SqliteValue)>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

/// Any error, as a JavaScript `throw` carries one.
pub type BoxError = Box<dyn StdError + Send + Sync + 'static>;

/// What a SQLite operation, a transaction or a migration rejects with.
#[derive(Debug, thiserror::Error)]
pub enum SqliteError {
    /// An error SQLite or the driver reported, with its message and SQLite's extended result code when it has one.
    #[error("{message}")]
    Sqlite { message: String, code: Option<i32> },
    /// The connection is closed (node:sqlite's message), or its thread stopped.
    #[error("database is not open")]
    NotOpen,
    /// A transaction handle used after its transaction settled.
    #[error("SQLite transaction handle is no longer active")]
    TransactionInactive,
    /// The callback or `COMMIT` failed and `ROLLBACK` failed too (upstream's `AggregateError`), so the transaction
    /// may not have rolled back.
    #[error("SQLite transaction failed and rollback failed")]
    RollbackFailed {
        error: BoxError,
        rollback: Box<SqliteError>,
    },
    /// The file system refused something the driver needs, such as the database's directory.
    #[error("{0}")]
    Io(#[from] std::io::Error),
    /// From `validateSqliteSchemaPrefix`.
    #[error("Invalid SQLite schema prefix {}", json_string(.0))]
    InvalidSchemaPrefix(String),
    /// From `validateSqliteSchemaPrefix`.
    #[error("SQLite schema prefix {} is reserved", json_string(.0))]
    ReservedSchemaPrefix(String),
    /// From `applySqliteMigrations`.
    #[error("SQLite migrations must have contiguous versions starting at 1")]
    NonContiguousMigrations,
    /// From `applySqliteMigrations`.
    #[error("SQLite schema metadata is missing")]
    MissingSchemaMetadata,
    /// From `applySqliteMigrations`.
    #[error("SQLite schema version {version} is newer than supported version {supported}")]
    SchemaVersionTooNew { version: i64, supported: i64 },
}

impl SqliteError {
    /// An error with only a message, as a driver throws one.
    pub fn message(message: impl Into<String>) -> Self {
        Self::Sqlite {
            message: message.into(),
            code: None,
        }
    }

    /// The errors an `AggregateError` holds: the callback's (or `COMMIT`'s) and the rollback's.
    pub fn errors(&self) -> Option<[&(dyn StdError + Send + Sync + 'static); 2]> {
        match self {
            Self::RollbackFailed { error, rollback } => Some([error.as_ref(), rollback.as_ref()]),
            _ => None,
        }
    }
}

fn json_string(value: &str) -> String {
    pi_js::stringify(&serde_json::Value::String(value.to_owned()))
}

/// The result of an operation, settled when the driver ran it.
pub type SqliteFuture<T> = BoxFuture<'static, Result<T, SqliteError>>;

/// Asynchronous SQL operations shared by a database and its transaction handles.
///
/// `exec` runs SQL text without bindings and may contain several statements. `run`, `get`, and `all`
/// execute one statement with positional bindings. `run_counted` runs one like `run` and resolves with the rows it
/// inserted, updated or deleted, as SQLite's `changes()` counts them (index writes and rows changed by triggers do not
/// count); it may cost a statement more than `run`, so callers that need no count use `run`. Adapters may cache
/// prepared statements by SQL text, so callers pass values as bindings instead of interpolating them.
///
/// An operation takes its place when the method is called, not when its future is first polled.
pub trait SqliteExecutor: Send + Sync {
    fn exec(&self, sql: &str) -> SqliteFuture<()>;
    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()>;
    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64>;
    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>>;
    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>>;
}

/// How a transaction callback settled: `Rejected` rolls the transaction back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallbackSettled {
    Resolved,
    Rejected,
}

/// The callback `transaction_dyn` runs once with the transaction's handle. It owns what it uses (`'static`), since the
/// transaction runs whether or not its caller awaits it, as upstream's promise chain does.
pub type TransactionCallback =
    Box<dyn FnOnce(Arc<dyn SqliteExecutor>) -> BoxFuture<'static, CallbackSettled> + Send>;

/// Why a transaction did not commit.
#[derive(Debug)]
pub enum TransactionFailure {
    /// The callback rejected and the transaction rolled back.
    RolledBack,
    /// `BEGIN` failed, or `COMMIT` failed and the transaction rolled back.
    Statement(SqliteError),
    /// The callback (`commit` is `None`) or `COMMIT` failed, and `ROLLBACK` failed too.
    RollbackFailed {
        commit: Option<SqliteError>,
        rollback: SqliteError,
    },
}

/// Minimal portable SQLite database facade.
///
/// All operations are asynchronous so adapters may execute outside the caller's runtime.
///
/// `transaction` passes the callback a transaction handle. All work in the transaction
/// must use that handle; the handle is invalid after the callback settles. Adapters must
/// queue unrelated operations and other transactions until the transaction finishes. The
/// returned future settles after commit or rollback. Calling the database itself (including
/// `transaction` or `close`) from inside a callback and awaiting it therefore waits for that transaction and
/// never settles.
///
/// When the callback rejects, the adapter must roll the transaction back before rejecting
/// with that same error. If rollback fails, it must reject with a different error
/// (`SqliteError::RollbackFailed`) so callers cannot mistake the callback error for a
/// guaranteed rollback.
pub trait SqliteDatabase: SqliteExecutor {
    /// Runs `callback` in a transaction and settles after commit or rollback. Callers use
    /// [`SqliteDatabaseExt::transaction`]. The transaction takes its place in the operation order when this is called
    /// and runs whether or not its future is polled; dropping the future does not withdraw it.
    fn transaction_dyn(
        &self,
        callback: TransactionCallback,
    ) -> BoxFuture<'static, Result<(), TransactionFailure>>;
    fn close(&self) -> SqliteFuture<()>;
}

/// Upstream's generic `transaction<T>`, for every database.
pub trait SqliteDatabaseExt: SqliteDatabase {
    /// Runs `callback` with the transaction's handle and commits when it returns `Ok`. Its `Err` comes back unchanged
    /// after the rollback. A failed `BEGIN` or `COMMIT`, or a failed `ROLLBACK`, comes back as `E::from` a
    /// `SqliteError`.
    fn transaction<T, E, F, Fut>(
        &self,
        callback: F,
    ) -> impl Future<Output = Result<T, E>> + Send + 'static
    where
        F: FnOnce(Arc<dyn SqliteExecutor>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
        T: Send + 'static,
        E: From<SqliteError> + Into<BoxError> + Send + 'static,
    {
        let slot = Arc::new(Mutex::new(None));
        let written = slot.clone();
        let settled = self.transaction_dyn(Box::new(move |handle| {
            Box::pin(async move {
                let outcome = callback(handle).await;
                let settled = if outcome.is_ok() {
                    CallbackSettled::Resolved
                } else {
                    CallbackSettled::Rejected
                };
                *written.lock() = Some(outcome);
                settled
            })
        }));
        async move {
            let failure = settled.await;
            let outcome = slot.lock().take();
            match failure {
                Ok(()) => outcome.expect("a committed transaction ran its callback"),
                Err(TransactionFailure::RolledBack) => match outcome {
                    Some(Err(error)) => Err(error),
                    _ => unreachable!("a transaction rolls back after its callback rejected"),
                },
                Err(TransactionFailure::Statement(error)) => Err(E::from(error)),
                Err(TransactionFailure::RollbackFailed { commit, rollback }) => {
                    let error: BoxError = match (commit, outcome) {
                        (Some(commit), _) => Box::new(commit),
                        (None, Some(Err(error))) => error.into(),
                        (None, _) => {
                            unreachable!("a rollback without a commit follows a rejected callback")
                        }
                    };
                    Err(E::from(SqliteError::RollbackFailed {
                        error,
                        rollback: Box::new(rollback),
                    }))
                }
            }
        }
    }
}

impl<D: SqliteDatabase + ?Sized> SqliteDatabaseExt for D {}

/// A statement's limit as a parameter: `LIMIT +?`. SQLite's planner reads the value bound to a bare `LIMIT ?`, so every
/// bind of it expires the prepared statement and each run compiles it again (5 to 18 µs a run, about 15 for a first page
/// with an `exists`); the unary plus keeps the limit a parameter the planner does not read, and the statement prepared once
/// (D83, ERNDL-1297). Callers that bind a limit write this instead of `LIMIT ?`; a limit that is a constant of the
/// statement stays a literal in its text.
pub const BOUND_LIMIT: &str = "LIMIT +?";
