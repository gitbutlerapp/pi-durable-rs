//! Port of packages/chord/src/sqlite/node.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `node:sqlite` is rusqlite (bundled SQLite). `DatabaseSync` is a small stand-in for node:sqlite's class: it opens
//!   a connection with node:sqlite's defaults (foreign keys on, double-quoted string literals off) and runs `exec` as
//!   `sqlite3_exec` does. Its `exec` and `prepare` can be replaced or watched, as tests replace or spy on node:sqlite's
//!   methods.
//! - Each `NodeSqliteDatabase` owns a thread that owns the connection (PLAN section 4). Its request channel is
//!   upstream's `SerialOperationQueue`: operations run in the order they were called, and a transaction holds the
//!   queue from its call until it commits or rolls back, while its own handle's operations go to the thread on a
//!   channel of the transaction.
//! - Integers read as `SqliteValue::Integer` without loss, where node:sqlite reads a JavaScript number.
//! - Rust only: [`track_requests`] counts a thread's requests in flight, for tests that wait until the work a thread
//!   started has settled, as node:sqlite's synchronous calls have settled when they return.
//! - Rust only: [`route_replies`] hands the answers to a thread's requests to that thread's event loop, so each one
//!   arrives there as an event of its own, never in the middle of the work the thread runs. Without it a request's
//!   future sees its answer whenever it is next polled, which depends on how fast the connection thread was.

use std::cell::RefCell;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use futures::future::BoxFuture;
use indexmap::IndexMap;
use rusqlite::config::DbConfig;
use rusqlite::fallible_iterator::FallibleIterator;
use rusqlite::types::{ToSqlOutput, ValueRef};
use rusqlite::{Batch, Connection, OpenFlags, Statement, ToSql};
use tokio::sync::oneshot;

use super::database::{
    CallbackSettled, SqliteDatabase, SqliteError, SqliteExecutor, SqliteFuture, SqliteRow,
    SqliteValue, TransactionCallback, TransactionFailure,
};

/// Node SQLite connection settings for a database file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NodeSqliteDatabaseOptions {
    /// `ReadOnly` opens an existing file for reads (another process may write it): no directory is made, nothing is
    /// configured or checkpointed, and transactions are deferred (`BEGIN`), reading one snapshot. `ReadWrite` by
    /// default.
    pub mode: Option<NodeSqliteMode>,
    /// SQLite WAL auto-checkpoint threshold. SQLite and this adapter default to 1,000 pages; 0 disables it.
    pub wal_auto_checkpoint_pages: Option<u32>,
    /// Time SQLite waits for a competing file lock. SQLite defaults to 0; this adapter defaults to 5,000 ms.
    pub busy_timeout_ms: Option<u32>,
}

/// How a connection opens its file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NodeSqliteMode {
    #[default]
    ReadWrite,
    ReadOnly,
}

const DEFAULT_WAL_AUTO_CHECKPOINT_PAGES: u32 = 1_000;
const DEFAULT_BUSY_TIMEOUT_MS: u32 = 5_000;

impl From<rusqlite::Error> for SqliteError {
    fn from(error: rusqlite::Error) -> Self {
        let code = match &error {
            rusqlite::Error::SqliteFailure(failure, _) => Some(failure.extended_code),
            _ => None,
        };
        SqliteError::Sqlite {
            message: error.to_string(),
            code,
        }
    }
}

impl ToSql for SqliteValue {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(match self {
            SqliteValue::Null => ValueRef::Null,
            SqliteValue::Integer(value) => ValueRef::Integer(*value),
            SqliteValue::Real(value) => ValueRef::Real(*value),
            SqliteValue::Text(value) => ValueRef::Text(value.as_bytes()),
            SqliteValue::Blob(value) => ValueRef::Blob(value),
        }))
    }
}

fn value_of(value: ValueRef<'_>) -> SqliteValue {
    match value {
        ValueRef::Null => SqliteValue::Null,
        ValueRef::Integer(value) => SqliteValue::Integer(value),
        ValueRef::Real(value) => SqliteValue::Real(value),
        ValueRef::Text(text) => SqliteValue::Text(String::from_utf8_lossy(text).into_owned()),
        ValueRef::Blob(bytes) => SqliteValue::Blob(bytes.to_vec()),
    }
}

/// How `DatabaseSync` runs SQL text without bindings; replaceable, as node:sqlite's `exec` is in tests.
pub type ExecFn = Box<dyn FnMut(&Connection, &str) -> Result<(), SqliteError> + Send>;

/// Called with the SQL of every statement `DatabaseSync` prepares, as a spy on node:sqlite's `prepare`.
pub type PrepareSpy = Box<dyn FnMut(&str) + Send>;

/// node:sqlite's `DatabaseSync` constructor options this adapter uses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DatabaseSyncOptions {
    /// The busy timeout in milliseconds; node:sqlite defaults to 0.
    pub timeout: u32,
    pub read_only: bool,
}

/// The connection a `NodeSqliteDatabase` drives, standing in for node:sqlite's `DatabaseSync`.
pub struct DatabaseSync {
    connection: Connection,
    exec: ExecFn,
    prepare_spy: Option<PrepareSpy>,
}

impl DatabaseSync {
    /// Opens `path` as `new DatabaseSync(path, options)` does: read-write and created if missing, or read-only, with
    /// foreign key constraints on and double-quoted string literals off.
    pub fn open(path: impl AsRef<Path>, options: DatabaseSyncOptions) -> Result<Self, SqliteError> {
        let flags = if options.read_only {
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
        } else {
            OpenFlags::default()
        };
        let connection = Connection::open_with_flags(path, flags)?;
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, true)?;
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DML, false)?;
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DDL, false)?;
        connection.busy_timeout(Duration::from_millis(options.timeout.into()))?;
        Ok(Self::new(connection))
    }

    /// Wraps a connection as it is.
    pub fn new(connection: Connection) -> Self {
        Self {
            connection,
            exec: Box::new(exec_sql),
            prepare_spy: None,
        }
    }

    /// The connection, to configure it (an authorizer, say) before a `NodeSqliteDatabase` takes it.
    pub fn connection_mut(&mut self) -> &mut Connection {
        &mut self.connection
    }

    /// Replaces `exec`. `exec_sql` is the original.
    pub fn set_exec(&mut self, exec: ExecFn) {
        self.exec = exec;
    }

    /// Watches `prepare`.
    pub fn set_prepare_spy(&mut self, spy: PrepareSpy) {
        self.prepare_spy = Some(spy);
    }
}

/// Runs SQL text without bindings, every statement to its end, as `sqlite3_exec` (node:sqlite's `exec`) does.
pub fn exec_sql(connection: &Connection, sql: &str) -> Result<(), SqliteError> {
    let mut batch = Batch::new(connection, sql);
    while let Some(mut statement) = batch.next()? {
        let mut rows = statement.raw_query();
        while rows.next()?.is_some() {}
    }
    Ok(())
}

/// Where the answer to one request goes: sent on the connection thread, or handed to the route the requesting thread
/// set ([`route_replies`]), which sends it on that thread.
struct Routed<V> {
    sender: Option<oneshot::Sender<V>>,
    route: Option<ReplyRoute>,
    /// Set once the reply is sent or dropped, for [`wait_for_answers`].
    #[cfg(feature = "test-hooks")]
    answered: Option<Arc<Answered>>,
}

impl<V: Send + 'static> Routed<V> {
    /// A reply to the request the calling thread is about to send, its receiver, and what the thread waits on once it
    /// sent the request.
    fn channel() -> (Self, oneshot::Receiver<V>, AnswerWait) {
        let (sender, receiver) = oneshot::channel();
        let route = ROUTE.with(|route| route.borrow().clone());
        #[cfg(feature = "test-hooks")]
        let answered = WAIT
            .with(std::cell::Cell::get)
            .then(|| Arc::new(Answered::default()));
        let wait = AnswerWait {
            #[cfg(feature = "test-hooks")]
            answered: answered.clone(),
        };
        let reply = Self {
            sender: Some(sender),
            route,
            #[cfg(feature = "test-hooks")]
            answered,
        };
        (reply, receiver, wait)
    }

    fn send(mut self, value: V) {
        let Some(sender) = self.sender.take() else {
            return;
        };
        match self.route.take() {
            Some(route) => route(Box::new(move || drop(sender.send(value)))),
            None => drop(sender.send(value)),
        }
    }
}

#[cfg(feature = "test-hooks")]
impl<V> Drop for Routed<V> {
    fn drop(&mut self) {
        if let Some(answered) = self.answered.take() {
            answered.set();
        }
    }
}

/// What a thread waits on once it sent a request, while [`wait_for_answers`] is on; nothing otherwise.
struct AnswerWait {
    #[cfg(feature = "test-hooks")]
    answered: Option<Arc<Answered>>,
}

impl AnswerWait {
    fn wait(self) {
        #[cfg(feature = "test-hooks")]
        if let Some(answered) = self.answered {
            answered.wait();
        }
    }
}

/// Whether a reply was sent or dropped.
#[cfg(feature = "test-hooks")]
#[derive(Default)]
struct Answered {
    done: std::sync::Mutex<bool>,
    changed: std::sync::Condvar,
}

#[cfg(feature = "test-hooks")]
impl Answered {
    fn set(&self) {
        *self
            .done
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = true;
        self.changed.notify_all();
    }

    /// Wait until the reply is sent, for at most [`ANSWER_WAIT`]: the connection thread may be held by a transaction
    /// that waits for this thread, which then goes on.
    fn wait(&self) {
        let done = self
            .done
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        drop(
            self.changed
                .wait_timeout_while(done, ANSWER_WAIT, |done| !*done)
                .unwrap_or_else(|poison| poison.into_inner()),
        );
    }
}

/// How long a thread waits for an answer under [`wait_for_answers`] before it goes on.
#[cfg(feature = "test-hooks")]
const ANSWER_WAIT: Duration = Duration::from_millis(50);

type Reply<T> = Routed<Result<T, SqliteError>>;

/// Runs a reply's delivery, a closure that sends the answer, on the thread that made the request.
pub type ReplyRoute = Arc<dyn Fn(Box<dyn FnOnce() + Send>) + Send + Sync>;

thread_local! {
    /// The counter [`track_requests`] set for this thread.
    static TRACKER: RefCell<Option<Arc<AtomicUsize>>> = const { RefCell::new(None) };
    /// The route [`route_replies`] set for this thread.
    static ROUTE: RefCell<Option<ReplyRoute>> = const { RefCell::new(None) };
    /// Whether [`wait_for_answers`] is on for this thread.
    #[cfg(feature = "test-hooks")]
    static WAIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// For tests: while `wait` is on, a request this thread sends blocks the thread until the connection thread answered
/// it (at most 50 ms, as the connection thread may be held by a transaction that waits for this thread). The answer is
/// then there before the request's future is first polled, as when the connection thread runs right after the send,
/// before the requesting thread goes on, which a loaded machine does at random.
#[cfg(feature = "test-hooks")]
pub fn wait_for_answers(wait: bool) {
    WAIT.with(|current| current.set(wait));
}

/// Deliver the answers to the requests this thread sends to SQLite connection threads through `route`: the connection
/// thread hands it each answer as a closure that sends it, and `route` runs the closure on this thread, as an event of
/// its own on its event loop. A Session's core thread sets it, so an answer reaches the core only from its inbox, after
/// the work the core can run without it, as node:sqlite's answer comes before any of that work in upstream and
/// never in the middle of it. Without a route, a request's future sees its answer whenever it is next polled, such as
/// by a task that was spawned after the request and polled before the answer came: how far the core got then depends
/// on how fast the connection thread was. `None` sends answers on the connection thread.
pub fn route_replies(route: Option<ReplyRoute>) {
    ROUTE.with(|current| *current.borrow_mut() = route);
}

/// Count the requests this thread sends to SQLite connection threads in `counter` while they are in flight: from the
/// call until the caller took the answer or dropped the future. `None` stops counting. A test that waits until a
/// Session's core thread has nothing left to do waits for these too.
pub fn track_requests(counter: Option<Arc<AtomicUsize>>) {
    TRACKER.with(|tracker| *tracker.borrow_mut() = counter);
}

/// One request in flight, counted for [`track_requests`] from its creation until it is dropped.
struct InFlight(Option<Arc<AtomicUsize>>);

impl InFlight {
    fn start() -> Self {
        let counter = TRACKER.with(|tracker| tracker.borrow().clone());
        if let Some(counter) = &counter {
            counter.fetch_add(1, Ordering::SeqCst);
        }
        Self(counter)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(counter) = &self.0 {
            counter.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// One operation for the connection thread, with where its result goes.
enum Operation {
    Exec(String, Reply<()>),
    Run(String, Vec<SqliteValue>, Reply<()>),
    RunCounted(String, Vec<SqliteValue>, Reply<u64>),
    Get(String, Vec<SqliteValue>, Reply<Option<SqliteRow>>),
    All(String, Vec<SqliteValue>, Reply<Vec<SqliteRow>>),
}

impl Operation {
    /// Answers without running: the connection is closed or the transaction ended.
    fn refuse(self, error: fn() -> SqliteError) {
        match self {
            Self::Exec(_, reply) | Self::Run(_, _, reply) => reply.send(Err(error())),
            Self::RunCounted(_, _, reply) => reply.send(Err(error())),
            Self::Get(_, _, reply) => reply.send(Err(error())),
            Self::All(_, _, reply) => reply.send(Err(error())),
        }
    }
}

/// A request on the database's queue.
enum Request {
    Operation(Operation),
    Transaction {
        begin: &'static str,
        started: Reply<()>,
        requests: mpsc::Receiver<TransactionRequest>,
    },
    Close(Reply<()>),
}

/// A request on a transaction's own channel.
enum TransactionRequest {
    Operation(Operation),
    /// Commit (`commit`) or roll back; `reply` is `None` when the transaction's future was dropped.
    End {
        commit: bool,
        reply: Option<Routed<Result<(), TransactionFailure>>>,
    },
}

/// Runs operations in call order. An operation starts immediately when nothing is running or waiting;
/// otherwise it waits for everything before it. A transaction holds the queue until it settles.
///
/// The queue is the connection thread's request channel: the thread takes requests in the order they were sent.
struct SerialOperationQueue {
    requests: mpsc::Sender<Request>,
}

impl SerialOperationQueue {
    fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Reply<T>) -> Request,
    ) -> SqliteFuture<T> {
        let (reply, result, answer) = Routed::channel();
        let in_flight = InFlight::start();
        let sent = self.requests.send(operation(reply)).is_ok();
        answer.wait();
        Box::pin(async move {
            let _in_flight = in_flight;
            if !sent {
                return Err(SqliteError::NotOpen);
            }
            result.await.unwrap_or(Err(SqliteError::NotOpen))
        })
    }
}

/// How many prepared statements one connection keeps.
const STATEMENT_CACHE_LIMIT: usize = 256;

/// Executes SQL on one connection, on its thread. Prepared statements are cached per connection by SQL text, so the
/// database and its transaction handles share them across transactions. The cache keeps the
/// `STATEMENT_CACHE_LIMIT` most recently used statements, so callers generating SQL of unbounded shapes
/// cannot grow it without bound.
struct NodeSqliteExecutor<'c> {
    database: &'c Connection,
    exec: &'c mut ExecFn,
    prepare_spy: Option<PrepareSpy>,
    statements: IndexMap<String, Statement<'c>>,
}

impl<'c> NodeSqliteExecutor<'c> {
    fn exec(&mut self, sql: &str) -> Result<(), SqliteError> {
        (self.exec)(self.database, sql)
    }

    fn run(&mut self, sql: &str, params: &[SqliteValue]) -> Result<(), SqliteError> {
        let statement = self.statement(sql)?;
        bind(statement, params)?;
        let mut rows = statement.raw_query();
        while rows.next()?.is_some() {}
        Ok(())
    }

    fn run_counted(&mut self, sql: &str, params: &[SqliteValue]) -> Result<u64, SqliteError> {
        self.run(sql, params)?;
        Ok(self.database.changes())
    }

    fn get(&mut self, sql: &str, params: &[SqliteValue]) -> Result<Option<SqliteRow>, SqliteError> {
        let statement = self.statement(sql)?;
        bind(statement, params)?;
        let columns = column_names(statement);
        let mut rows = statement.raw_query();
        let row = match rows.next()? {
            Some(row) => Some(read_row(&columns, row)?),
            None => None,
        };
        Ok(row)
    }

    fn all(&mut self, sql: &str, params: &[SqliteValue]) -> Result<Vec<SqliteRow>, SqliteError> {
        let statement = self.statement(sql)?;
        bind(statement, params)?;
        let columns = column_names(statement);
        let mut rows = statement.raw_query();
        let mut all = Vec::new();
        while let Some(row) = rows.next()? {
            all.push(read_row(&columns, row)?);
        }
        Ok(all)
    }

    fn operate(&mut self, operation: Operation) {
        match operation {
            Operation::Exec(sql, reply) => reply.send(self.exec(&sql)),
            Operation::Run(sql, params, reply) => reply.send(self.run(&sql, &params)),
            Operation::RunCounted(sql, params, reply) => {
                reply.send(self.run_counted(&sql, &params))
            }
            Operation::Get(sql, params, reply) => reply.send(self.get(&sql, &params)),
            Operation::All(sql, params, reply) => reply.send(self.all(&sql, &params)),
        }
    }

    fn statement(&mut self, sql: &str) -> Result<&mut Statement<'c>, SqliteError> {
        let statements = &mut self.statements;
        if let Some(index) = statements.get_index_of(sql) {
            // Recency matters only once evictions come near: a small cache keeps one lookup per statement.
            let index = if statements.len() > STATEMENT_CACHE_LIMIT / 2 {
                let last = statements.len() - 1;
                statements.move_index(index, last);
                last
            } else {
                index
            };
            return Ok(statements
                .get_index_mut(index)
                .expect("a cached statement")
                .1);
        }
        if let Some(spy) = &mut self.prepare_spy {
            spy(sql);
        }
        let statement = self.database.prepare(sql)?;
        statements.insert(sql.to_owned(), statement);
        // The map keeps insertion order: its first key is the least recently used statement.
        if statements.len() > STATEMENT_CACHE_LIMIT {
            statements.shift_remove_index(0);
        }
        Ok(statements.last_mut().expect("the statement just cached").1)
    }

    /// Runs one transaction: `BEGIN`, its handle's operations, then `COMMIT` or `ROLLBACK`.
    fn transaction(
        &mut self,
        begin: &str,
        started: Reply<()>,
        requests: &mpsc::Receiver<TransactionRequest>,
    ) {
        if let Err(error) = self.exec(begin) {
            started.send(Err(error));
            return;
        }
        started.send(Ok(()));
        loop {
            match requests.recv() {
                Ok(TransactionRequest::Operation(operation)) => self.operate(operation),
                Ok(TransactionRequest::End { commit, reply }) => {
                    let outcome = self.end(commit);
                    if let Some(reply) = reply {
                        reply.send(outcome);
                    }
                    return;
                }
                Err(mpsc::RecvError) => {
                    drop(self.end(false));
                    return;
                }
            }
        }
    }

    fn end(&mut self, commit: bool) -> Result<(), TransactionFailure> {
        let commit = if commit {
            match self.exec("COMMIT") {
                Ok(()) => return Ok(()),
                Err(error) => Some(error),
            }
        } else {
            None
        };
        match (self.exec("ROLLBACK"), commit) {
            (Ok(()), None) => Err(TransactionFailure::RolledBack),
            (Ok(()), Some(commit)) => Err(TransactionFailure::Statement(commit)),
            (Err(rollback), commit) => Err(TransactionFailure::RollbackFailed { commit, rollback }),
        }
    }
}

fn bind(statement: &mut Statement<'_>, params: &[SqliteValue]) -> Result<(), SqliteError> {
    statement.clear_bindings();
    for (index, param) in params.iter().enumerate() {
        statement.raw_bind_parameter(index + 1, param)?;
    }
    Ok(())
}

fn column_names(statement: &Statement<'_>) -> Vec<String> {
    statement.column_names().map(str::to_owned).collect()
}

fn read_row(columns: &[String], row: &rusqlite::Row<'_>) -> Result<SqliteRow, SqliteError> {
    let mut read = SqliteRow::new();
    for (index, column) in columns.iter().enumerate() {
        read.insert(column.clone(), value_of(row.get_ref(index)?));
    }
    Ok(read)
}

/// The connection thread: serves the queue until every sender is gone.
fn serve(database: DatabaseSync, mode: NodeSqliteMode, requests: &mpsc::Receiver<Request>) {
    let DatabaseSync {
        connection,
        mut exec,
        prepare_spy,
    } = database;
    let close = {
        let mut executor = NodeSqliteExecutor {
            database: &connection,
            exec: &mut exec,
            prepare_spy,
            statements: IndexMap::new(),
        };
        loop {
            match requests.recv() {
                Ok(Request::Operation(operation)) => executor.operate(operation),
                Ok(Request::Transaction {
                    begin,
                    started,
                    requests,
                }) => executor.transaction(begin, started, &requests),
                Ok(Request::Close(reply)) => break reply,
                Err(mpsc::RecvError) => return,
            }
        }
        // Dropping the executor finalizes its statements.
    };
    let checkpoint = match mode {
        NodeSqliteMode::ReadWrite => exec(&connection, "PRAGMA wal_checkpoint(TRUNCATE)"),
        NodeSqliteMode::ReadOnly => Ok(()),
    };
    let closed = connection
        .close()
        .map_err(|(_, error)| SqliteError::from(error));
    close.send(checkpoint.and(closed));
    for request in requests {
        match request {
            Request::Operation(operation) => operation.refuse(|| SqliteError::NotOpen),
            Request::Transaction { started, .. } => started.send(Err(SqliteError::NotOpen)),
            Request::Close(reply) => reply.send(Ok(())),
        }
    }
}

/// The handle a transaction callback gets: its operations go to the transaction's channel while it is active.
struct NodeSqliteTransaction {
    requests: mpsc::Sender<TransactionRequest>,
    scope: Arc<AtomicBool>,
}

impl NodeSqliteTransaction {
    fn run_operation<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Reply<T>) -> Operation,
    ) -> SqliteFuture<T> {
        if !self.scope.load(Ordering::SeqCst) {
            return Box::pin(async { Err(SqliteError::TransactionInactive) });
        }
        let (reply, result, answer) = Routed::channel();
        let in_flight = InFlight::start();
        let sent = self
            .requests
            .send(TransactionRequest::Operation(operation(reply)))
            .is_ok();
        answer.wait();
        Box::pin(async move {
            let _in_flight = in_flight;
            if !sent {
                return Err(SqliteError::TransactionInactive);
            }
            result
                .await
                .unwrap_or(Err(SqliteError::TransactionInactive))
        })
    }
}

impl SqliteExecutor for NodeSqliteTransaction {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        self.run_operation(|reply| Operation::Exec(sql.to_owned(), reply))
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        self.run_operation(|reply| Operation::Run(sql.to_owned(), params.to_vec(), reply))
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        self.run_operation(|reply| Operation::RunCounted(sql.to_owned(), params.to_vec(), reply))
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        self.run_operation(|reply| Operation::Get(sql.to_owned(), params.to_vec(), reply))
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        self.run_operation(|reply| Operation::All(sql.to_owned(), params.to_vec(), reply))
    }
}

/// Ends a transaction once: with `COMMIT` or `ROLLBACK` when its future gets there, with `ROLLBACK` when the future is
/// dropped first.
struct TransactionEnd {
    requests: Option<mpsc::Sender<TransactionRequest>>,
}

impl TransactionEnd {
    fn end(&mut self, commit: bool) -> oneshot::Receiver<Result<(), TransactionFailure>> {
        let (reply, outcome, answer) = Routed::channel();
        match self.requests.take() {
            Some(requests) => drop(requests.send(TransactionRequest::End {
                commit,
                reply: Some(reply),
            })),
            None => drop(reply),
        }
        answer.wait();
        outcome
    }
}

impl Drop for TransactionEnd {
    fn drop(&mut self) {
        if let Some(requests) = self.requests.take() {
            drop(requests.send(TransactionRequest::End {
                commit: false,
                reply: None,
            }));
        }
    }
}

/// `SqliteDatabase` adapter backed by a rusqlite connection on its own thread.
pub struct NodeSqliteDatabase {
    access: SerialOperationQueue,
    mode: NodeSqliteMode,
}

impl NodeSqliteDatabase {
    /// Takes `database` to a thread of its own, which runs every operation on it.
    pub fn new(database: DatabaseSync, mode: NodeSqliteMode) -> Self {
        let (requests, received) = mpsc::channel();
        std::thread::Builder::new()
            .name("chord-sqlite".to_owned())
            .spawn(move || serve(database, mode, &received))
            .expect("the SQLite connection thread starts");
        Self {
            access: SerialOperationQueue { requests },
            mode,
        }
    }

    fn run_operation<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Reply<T>) -> Operation,
    ) -> SqliteFuture<T> {
        self.access
            .run(|reply| Request::Operation(operation(reply)))
    }
}

impl SqliteExecutor for NodeSqliteDatabase {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        self.run_operation(|reply| Operation::Exec(sql.to_owned(), reply))
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        self.run_operation(|reply| Operation::Run(sql.to_owned(), params.to_vec(), reply))
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        self.run_operation(|reply| Operation::RunCounted(sql.to_owned(), params.to_vec(), reply))
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        self.run_operation(|reply| Operation::Get(sql.to_owned(), params.to_vec(), reply))
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        self.run_operation(|reply| Operation::All(sql.to_owned(), params.to_vec(), reply))
    }
}

impl SqliteDatabase for NodeSqliteDatabase {
    fn transaction_dyn<'a>(
        &'a self,
        callback: TransactionCallback<'a>,
    ) -> BoxFuture<'a, Result<(), TransactionFailure>> {
        // A writer takes the write lock at once; a read-only connection cannot, and reads one snapshot.
        let begin = match self.mode {
            NodeSqliteMode::ReadOnly => "BEGIN",
            NodeSqliteMode::ReadWrite => "BEGIN IMMEDIATE",
        };
        let (requests, received) = mpsc::channel();
        let started = self.access.run(|started| Request::Transaction {
            begin,
            started,
            requests: received,
        });
        let mut end = TransactionEnd {
            requests: Some(requests.clone()),
        };
        Box::pin(async move {
            started.await.map_err(TransactionFailure::Statement)?;
            let scope = Arc::new(AtomicBool::new(true));
            let handle = Arc::new(NodeSqliteTransaction {
                requests,
                scope: scope.clone(),
            });
            let settled = callback(handle).await;
            scope.store(false, Ordering::SeqCst);
            let _in_flight = InFlight::start();
            end.end(settled == CallbackSettled::Resolved)
                .await
                .unwrap_or(Err(TransactionFailure::Statement(SqliteError::NotOpen)))
        })
    }

    fn close(&self) -> SqliteFuture<()> {
        self.access.run(Request::Close)
    }
}

/// Open and configure a rusqlite-backed SQLite database facade.
pub async fn open_node_sqlite_database(
    path: impl AsRef<Path>,
    options: NodeSqliteDatabaseOptions,
) -> Result<NodeSqliteDatabase, SqliteError> {
    let path = path.as_ref();
    let checkpoint_pages = options
        .wal_auto_checkpoint_pages
        .unwrap_or(DEFAULT_WAL_AUTO_CHECKPOINT_PAGES);
    let timeout = options.busy_timeout_ms.unwrap_or(DEFAULT_BUSY_TIMEOUT_MS);
    if options.mode == Some(NodeSqliteMode::ReadOnly) {
        let database = DatabaseSync::open(
            path,
            DatabaseSyncOptions {
                timeout,
                read_only: true,
            },
        )?;
        return Ok(NodeSqliteDatabase::new(database, NodeSqliteMode::ReadOnly));
    }
    if path.as_os_str() != ":memory:"
        && let Some(directory) = path
            .parent()
            .filter(|directory| !directory.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(directory).await?;
    }
    let database = DatabaseSync::open(
        path,
        DatabaseSyncOptions {
            timeout,
            read_only: false,
        },
    )?;
    let adapter = NodeSqliteDatabase::new(database, NodeSqliteMode::ReadWrite);
    let configured = async {
        adapter.exec("PRAGMA journal_mode = WAL").await?;
        adapter.exec("PRAGMA synchronous = NORMAL").await?;
        adapter
            .exec(&format!("PRAGMA wal_autocheckpoint = {checkpoint_pages}"))
            .await
    }
    .await;
    match configured {
        Ok(()) => Ok(adapter),
        Err(error) => {
            // Preserve the configuration failure.
            drop(adapter.close().await);
            Err(error)
        }
    }
}
