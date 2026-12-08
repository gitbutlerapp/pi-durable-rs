//! - `node:sqlite` is rusqlite (bundled SQLite). `DatabaseSync` is a small stand-in for node:sqlite's class: it opens
//!   a connection with node:sqlite's defaults (foreign keys on, double-quoted string literals off) and runs `exec` as
//!   `sqlite3_exec` does. Its `exec` and `prepare` can be replaced or watched, as tests replace or spy on node:sqlite's
//!   methods.
//! - Each `NodeSqliteDatabase` owns a thread that owns the connection, and the caller's thread waits for it: an
//!   operation that runs runs at once, as node:sqlite's synchronous calls block Node's thread, and its future has
//!   settled when the call returns. `SerialOperationQueue` keeps TypeScript chord's `pending` count and `tail`, so an
//!   operation runs at the call exactly when TypeScript chord's would, and otherwise waits behind the operations before
//!   it.
//! - The futures settle in the promise jobs TypeScript chord's promises do (`job`, `await_settled`, `finally`):
//!   awaiting an operation that ran resumes a job later, and a transaction settles after its callback in the jobs of
//!   the `await callback(...)`, `started.finally(...)` and the caller's `await`. The scheduler of a Session's core
//!   counts on it: how many jobs a commit takes decides which later commits join the next storage call.
//! - TypeScript chord's promise chain runs whether or not anyone awaits it. Every operation or transaction queued
//!   behind a transaction or another queued operation moves the queue's `tail` to a promise of its own (`Signal`), as
//!   TypeScript chord's `this.tail = settled.then(ignore, ignore)` does, and its chain (`tail.then(operation)`,
//!   `finally`, the new `tail`) is a task of the caller's runtime, spawned in the job the tail it waited for settled
//!   in. So `pending` and the tail advance and the operation settles in the jobs TypeScript chord's does, counted from
//!   when that tail settled, whether its caller polls its future at once, later or never, and a caller may await a
//!   later operation before an earlier one. A transaction called while nothing is pending runs its callback up to its
//!   first wait in the call, as `runAsync` calls the operation, and the rest is a task of the caller's runtime too. So
//!   a transaction's callback is `'static`. Called outside a tokio runtime, the caller's future runs the chain, and
//!   dropping it drops the chain.
//! - A transaction's `BEGIN` runs where TypeScript chord's would: at the call when nothing is pending, else when the
//!   transaction before it ended. An operation queued behind a transaction runs on the connection right after that
//!   transaction ended.
//! - A transaction whose chain was dropped while it waited for the connection (its runtime shut down, or its caller
//!   outside a runtime dropped its future) has no callback to run: it is begun and ended at once when its turn comes.
//!   Ending it runs what waited behind it up to the next transaction, which then holds the connection alone.
//! - Integers read as `SqliteValue::Integer` without loss, where node:sqlite reads a JavaScript number.
//! - [`track_requests`] counts a thread's queued operations, for tests that wait until the work a thread started has
//!   settled, as node:sqlite's synchronous calls have settled when they return.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::channel::oneshot;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::ReentrantMutex;
use rusqlite::config::DbConfig;
use rusqlite::fallible_iterator::FallibleIterator;
use rusqlite::types::{ToSqlOutput, ValueRef};
use rusqlite::{Batch, Connection, OpenFlags, Statement, ToSql};
use tokio::runtime::Handle;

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

/// Where the connection thread sends the answer to one request: the thread that made it waits for it.
type Reply<T> = mpsc::SyncSender<Result<T, SqliteError>>;

thread_local! {
    /// The counter [`track_requests`] set for this thread.
    static TRACKER: RefCell<Option<Arc<AtomicUsize>>> = const { RefCell::new(None) };
}

/// Count the operations and transactions this thread queues behind a transaction or another queued operation in
/// `counter` while they wait: from the call until the operation settled or its chain was dropped. `None` stops counting. An operation that
/// runs at once has settled when its call returns, as node:sqlite's synchronous call has. A test that waits until a
/// Session's core thread has nothing left to do waits for these too.
pub fn track_requests(counter: Option<Arc<AtomicUsize>>) {
    TRACKER.with(|tracker| *tracker.borrow_mut() = counter);
}

/// One queued operation, counted for [`track_requests`] from its creation until it is dropped.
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

/// One promise job: the task wakes itself once, which puts it at the end of its runtime's local queue, behind the
/// tasks woken before it, as a promise reaction job joins the end of JavaScript's microtask queue.
async fn job() {
    struct Job(bool);
    impl Future for Job {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                return Poll::Ready(());
            }
            self.0 = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    }
    Job(false).await;
}

/// `await promise` for a promise that settled already: the continuation is a reaction job of its own.
async fn await_settled<T>(value: T) -> T {
    job().await;
    value
}

/// `promise.finally(onFinally)` for a promise that just settled with `value`, as V8 runs it: the reaction job calls
/// `onFinally` (`thenFinally`), which resolves the result with `PromiseResolve(onFinally()).then(() => value)`; that
/// `then` runs a job, and resolving the result with its promise, a thenable, runs `NewPromiseResolveThenableJob` and
/// then the reaction that settles it.
async fn finally<T>(value: T, on_finally: impl FnOnce()) -> T {
    job().await;
    on_finally();
    job().await;
    job().await;
    value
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
    /// Answers without running: the connection is closed.
    fn refuse(self, error: fn() -> SqliteError) {
        match self {
            Self::Exec(_, reply) | Self::Run(_, _, reply) => drop(reply.send(Err(error()))),
            Self::RunCounted(_, _, reply) => drop(reply.send(Err(error()))),
            Self::Get(_, _, reply) => drop(reply.send(Err(error()))),
            Self::All(_, _, reply) => drop(reply.send(Err(error()))),
        }
    }
}

/// A request for the connection thread, which runs them one at a time in the order they come. The queue
/// ([`SerialOperationQueue`]) sends one only when it may run, and its sender waits for the answer.
enum Request {
    Operation(Operation),
    /// End the open transaction: `COMMIT` (`commit`), or `ROLLBACK`.
    End {
        commit: bool,
        reply: mpsc::SyncSender<Result<(), TransactionFailure>>,
    },
    Close(Reply<()>),
}

/// Builds the request of one operation once it may run.
type Start<T> = Box<dyn FnOnce(Reply<T>) -> Operation + Send>;

/// One operation or `close`, run on the connection once it may run; it sends its result to its caller's future.
type Run = Box<dyn FnOnce(&SerialOperationQueue) + Send>;

/// An entry that waits for the transaction that holds the connection.
enum Waiting {
    Operation(Run),
    /// A transaction's `BEGIN`: once it ran, the transaction holds the connection, and its future gets the open
    /// transaction.
    Transaction {
        begin: &'static str,
        begun: oneshot::Sender<Result<Open, SqliteError>>,
    },
}

/// What the queue knows of the operations that hold it.
struct QueueState {
    /// TypeScript chord's `pending`: the transactions not settled and the operations that waited and have not settled.
    pending: usize,
    /// A transaction ran `BEGIN` and has not ended.
    holder: bool,
    /// What waits for the transaction that holds the connection, in call order.
    waiting: VecDeque<Waiting>,
    /// TypeScript chord's `tail`.
    tail: Signal,
}

/// A promise of TypeScript chord's queue that settles once, with nothing: `tail`, or a transaction's barrier. What
/// reacts to it runs in a job of its own after it settled, as a promise reaction job does, whether or not anyone polls
/// a future for it: TypeScript chord's promise chain runs whether anyone awaits it or not, and a caller may await a
/// later operation before an earlier one.
#[derive(Clone, Default)]
struct Signal(Arc<parking_lot::Mutex<SignalState>>);

#[derive(Default)]
struct SignalState {
    settled: bool,
    /// What runs once it settles, in the order it was registered.
    reactions: Vec<Reaction>,
}

/// What runs in the job after a [`Signal`] settled.
enum Reaction {
    /// Start a task: spawned when the signal settles, it joins the end of its runtime's local queue then, as a
    /// reaction job joins the end of the microtask queue.
    Spawn(Handle, BoxFuture<'static, ()>),
    /// Wake the future that waits on the receiver.
    Wake(oneshot::Sender<()>),
}

impl Reaction {
    fn run(self) {
        match self {
            Self::Spawn(handle, task) => drop(handle.spawn(tokio::task::unconstrained(task))),
            Self::Wake(wake) => drop(wake.send(())),
        }
    }
}

impl Signal {
    /// `promise.then(reaction)`: runs `reaction` once the signal settled, at once if it has.
    fn react(&self, reaction: Reaction) {
        let mut state = self.0.lock();
        if state.settled {
            drop(state);
            reaction.run();
        } else {
            state.reactions.push(reaction);
        }
    }

    /// Settles the signal, once, and runs what reacts to it, in order.
    fn settle(&self) {
        let reactions = {
            let mut state = self.0.lock();
            if state.settled {
                return;
            }
            state.settled = true;
            std::mem::take(&mut state.reactions)
        };
        for reaction in reactions {
            reaction.run();
        }
    }

    /// `await this.tail.then(...)` in a future that runs only when polled: resolves in the job after the signal
    /// settled, or a job after the first poll when it had settled before.
    async fn then(&self) {
        let (wake, woken) = oneshot::channel();
        self.react(Reaction::Wake(wake));
        let _ = reaction(woken).await;
    }
}

/// Settles an operation's or a transaction's signal, TypeScript chord's `tail` or barrier, once: when TypeScript
/// chord's settles, or when what would settle it is dropped.
struct Barrier(Signal);

impl Barrier {
    fn release(&mut self) {
        self.0.settle();
    }
}

impl Drop for Barrier {
    fn drop(&mut self) {
        self.release();
    }
}

/// Runs operations in call order. An operation starts immediately when nothing is running or waiting;
/// otherwise it waits for everything before it. A transaction holds the queue until it settles.
///
/// TypeScript chord's queue decides how an operation settles: an operation called while nothing is pending runs at the
/// call and its caller resumes a job later; one called while something is pending waits for the `tail`, and its caller
/// resumes jobs after the operation ran (`enqueue`, `release`). This queue makes the same decision by the same
/// `pending` count. Where the operation runs on the connection is a separate matter: every operation runs at its call
/// unless a transaction holds the connection, and then right after that transaction ends, in call order, whether its
/// future was polled or not, as TypeScript chord's promise jobs run whoever awaits them.
///
/// The calling thread sends an operation to the connection thread and waits for the answer, as node:sqlite's
/// synchronous call blocks the event loop. The lock of `state` is held from the decision to run until the answer is
/// there, so no other thread's operation runs in between or inside a transaction it did not start. The lock is
/// reentrant: an open transaction dropped while its thread holds it, inside a channel's send, rolls back there.
struct SerialOperationQueue {
    requests: mpsc::Sender<Request>,
    state: ReentrantMutex<RefCell<QueueState>>,
}

/// One operation or transaction counted in `pending`, uncounted once (`this.pending--`): when TypeScript chord does, or
/// when the chain or the transaction future that holds it is dropped.
struct Pending {
    queue: Arc<SerialOperationQueue>,
    counted: bool,
}

impl Pending {
    fn uncount(&mut self) {
        if std::mem::take(&mut self.counted) {
            let state = self.queue.state.lock();
            state.borrow_mut().pending -= 1;
        }
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.uncount();
    }
}

/// Polls `future` to its end, then one promise job more if it was ready at its first poll: `this.tail.then(...)` on a
/// tail that settled already runs its reaction a job later, and on one that settles later in the job its wakeup is.
async fn reaction<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut waited = false;
    let (value, at_once) = std::future::poll_fn(|context| match future.as_mut().poll(context) {
        Poll::Ready(value) => Poll::Ready((value, !waited)),
        Poll::Pending => {
            waited = true;
            Poll::Pending
        }
    })
    .await;
    if at_once {
        job().await;
    }
    value
}

impl SerialOperationQueue {
    fn new(requests: mpsc::Sender<Request>) -> Self {
        Self {
            requests,
            state: ReentrantMutex::new(RefCell::new(QueueState {
                pending: 0,
                holder: false,
                waiting: VecDeque::new(),
                tail: Signal::default(),
            })),
        }
    }

    /// Send `request` to the connection thread and wait for its answer; `closed()` when the thread is gone. Called only
    /// by the holder of the lock of `state`.
    fn call<T>(
        &self,
        request: impl FnOnce(mpsc::SyncSender<T>) -> Request,
        closed: impl FnOnce() -> T,
    ) -> T {
        let (reply, answer) = mpsc::sync_channel(1);
        if self.requests.send(request(reply)).is_err() {
            return closed();
        }
        answer.recv().unwrap_or_else(|_| closed())
    }

    /// Run one operation on the connection thread now.
    fn operate<T>(&self, start: Start<T>) -> Result<T, SqliteError> {
        self.call(
            |reply| Request::Operation(start(reply)),
            || Err(SqliteError::NotOpen),
        )
    }

    /// A new signal as the queue's `tail`: the tail before it, and the barrier that settles the new one.
    fn barrier(state: &mut QueueState) -> (Signal, Barrier) {
        let tail = std::mem::take(&mut state.tail);
        (tail, Barrier(state.tail.clone()))
    }

    /// `this.pending++`.
    fn count(self: &Arc<Self>, state: &mut QueueState) -> Pending {
        state.pending += 1;
        Pending {
            queue: self.clone(),
            counted: true,
        }
    }

    /// TypeScript chord's `run`: at once when nothing is pending, else behind everything before it (`enqueue`).
    fn run<T: Send + 'static>(self: &Arc<Self>, start: Start<T>) -> SqliteFuture<T> {
        self.run_with(move |queue| queue.operate(start))
    }

    /// `run` of the synchronous `operation` on the connection.
    fn run_with<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&SerialOperationQueue) -> Result<T, SqliteError> + Send + 'static,
    ) -> SqliteFuture<T> {
        let guard = self.state.lock();
        let mut state = guard.borrow_mut();
        if state.pending == 0 {
            drop(state);
            // `Promise.resolve(operation())`, which the caller awaits.
            let result = operation(self);
            drop(guard);
            return Box::pin(await_settled(result));
        }
        let mut pending = self.count(&mut state);
        let (tail, mut next) = Self::barrier(&mut state);
        let (sender, result) = oneshot::channel();
        let run: Run = Box::new(move |queue| {
            let _ = sender.send(operation(queue));
        });
        if state.holder || !state.waiting.is_empty() {
            state.waiting.push_back(Waiting::Operation(run));
            drop(state);
        } else {
            drop(state);
            run(self);
        }
        let in_flight = InFlight::start();
        // `release(this.tail.then(operation))`: the chain starts in the job after the tail it waited for settled. The
        // operation ran on the connection as soon as the transaction before it ended.
        let (settle, settled) = oneshot::channel();
        let chain = async move {
            let _in_flight = in_flight;
            let result = result.await.unwrap_or(Err(SqliteError::NotOpen));
            // `operation.finally(() => this.pending--)`: the caller's `await` resumes in the job after it settled.
            let result = finally(result, || pending.uncount()).await;
            let _ = settle.send(result);
            // `this.tail = settled.then(ignore, ignore)`.
            job().await;
            next.release();
        };
        let settled = async move { settled.await.unwrap_or(Err(SqliteError::NotOpen)) };
        match Handle::try_current() {
            // The chain is a task of the caller's runtime, so it runs whether or not the caller polls its future.
            Ok(handle) => {
                tail.react(Reaction::Spawn(handle, Box::pin(chain)));
                drop(guard);
                Box::pin(reaction(settled))
            }
            // Without a runtime nothing else can run it: the caller's future does.
            Err(_) => {
                drop(guard);
                Box::pin(async move {
                    tail.then().await;
                    chain.await;
                    settled.await
                })
            }
        }
    }

    /// The transaction that held the connection ended: run what waited for it, in call order, up to the next
    /// transaction, which then holds the connection.
    fn release(self: &Arc<Self>) {
        let guard = self.state.lock();
        guard.borrow_mut().holder = false;
        loop {
            let next = guard.borrow_mut().waiting.pop_front();
            match next {
                None => return,
                Some(Waiting::Operation(run)) => run(self),
                Some(Waiting::Transaction { begin, begun }) => {
                    match self.begin(begin) {
                        Ok(open) => {
                            if let Err(Ok(mut open)) = begun.send(Ok(open)) {
                                // Its future is gone: nothing else will end it. Ending it runs what waited behind it,
                                // up to the next transaction, which then holds the connection: what is left waits for
                                // that one.
                                drop(open.end(false));
                            }
                            return;
                        }
                        Err(error) => {
                            let _ = begun.send(Err(error));
                        }
                    }
                }
            }
        }
    }

    /// Run `begin` now; once it ran, the transaction holds the connection.
    fn begin(self: &Arc<Self>, begin: &'static str) -> Result<Open, SqliteError> {
        let guard = self.state.lock();
        self.operate(Box::new(move |reply| {
            Operation::Exec(begin.to_owned(), reply)
        }))?;
        guard.borrow_mut().holder = true;
        Ok(Open {
            queue: self.clone(),
            open: true,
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
            Operation::Exec(sql, reply) => drop(reply.send(self.exec(&sql))),
            Operation::Run(sql, params, reply) => drop(reply.send(self.run(&sql, &params))),
            Operation::RunCounted(sql, params, reply) => {
                drop(reply.send(self.run_counted(&sql, &params)))
            }
            Operation::Get(sql, params, reply) => drop(reply.send(self.get(&sql, &params))),
            Operation::All(sql, params, reply) => drop(reply.send(self.all(&sql, &params))),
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
                Ok(Request::End { commit, reply }) => drop(reply.send(executor.end(commit))),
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
    drop(close.send(checkpoint.and(closed)));
    for request in requests {
        match request {
            Request::Operation(operation) => operation.refuse(|| SqliteError::NotOpen),
            Request::End { reply, .. } => {
                drop(reply.send(Err(TransactionFailure::Statement(SqliteError::NotOpen))))
            }
            Request::Close(reply) => drop(reply.send(Ok(()))),
        }
    }
}

/// The handle a transaction callback gets: its operations run at once while the transaction is active, as the holder
/// of the connection.
struct NodeSqliteTransaction {
    queue: Arc<SerialOperationQueue>,
    scope: Arc<AtomicBool>,
}

impl NodeSqliteTransaction {
    /// TypeScript chord's `async runOperation`: rejects once the transaction ended, else runs the operation at once.
    fn run_operation<T: Send + 'static>(&self, start: Start<T>) -> SqliteFuture<T> {
        let result = if self.scope.load(Ordering::SeqCst) {
            let _state = self.queue.state.lock();
            self.queue.operate(start)
        } else {
            Err(SqliteError::TransactionInactive)
        };
        Box::pin(await_settled(result))
    }
}

impl SqliteExecutor for NodeSqliteTransaction {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        let sql = sql.to_owned();
        self.run_operation(Box::new(move |reply| Operation::Exec(sql, reply)))
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        let (sql, params) = (sql.to_owned(), params.to_vec());
        self.run_operation(Box::new(move |reply| Operation::Run(sql, params, reply)))
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        let (sql, params) = (sql.to_owned(), params.to_vec());
        self.run_operation(Box::new(move |reply| {
            Operation::RunCounted(sql, params, reply)
        }))
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        let (sql, params) = (sql.to_owned(), params.to_vec());
        self.run_operation(Box::new(move |reply| Operation::Get(sql, params, reply)))
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        let (sql, params) = (sql.to_owned(), params.to_vec());
        self.run_operation(Box::new(move |reply| Operation::All(sql, params, reply)))
    }
}

/// A transaction that ran `BEGIN` and holds the connection: rolled back when it is dropped before it ended, as
/// nothing else ends it then.
struct Open {
    queue: Arc<SerialOperationQueue>,
    open: bool,
}

impl Open {
    /// `COMMIT` or `ROLLBACK`, at once, then what waited for the connection runs.
    fn end(&mut self, commit: bool) -> Result<(), TransactionFailure> {
        self.open = false;
        let outcome = {
            let _state = self.queue.state.lock();
            self.queue.call(
                |reply| Request::End { commit, reply },
                || Err(TransactionFailure::Statement(SqliteError::NotOpen)),
            )
        };
        self.queue.release();
        outcome
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        if self.open {
            drop(self.end(false));
        }
    }
}

/// `SqliteDatabase` adapter backed by a rusqlite connection on its own thread.
pub struct NodeSqliteDatabase {
    access: Arc<SerialOperationQueue>,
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
            access: Arc::new(SerialOperationQueue::new(requests)),
            mode,
        }
    }

    fn run_operation<T: Send + 'static>(&self, start: Start<T>) -> SqliteFuture<T> {
        self.access.run(start)
    }
}

impl SqliteExecutor for NodeSqliteDatabase {
    fn exec(&self, sql: &str) -> SqliteFuture<()> {
        let sql = sql.to_owned();
        self.run_operation(Box::new(move |reply| Operation::Exec(sql, reply)))
    }

    fn run(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<()> {
        let (sql, params) = (sql.to_owned(), params.to_vec());
        self.run_operation(Box::new(move |reply| Operation::Run(sql, params, reply)))
    }

    fn run_counted(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<u64> {
        let (sql, params) = (sql.to_owned(), params.to_vec());
        self.run_operation(Box::new(move |reply| {
            Operation::RunCounted(sql, params, reply)
        }))
    }

    fn get(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Option<SqliteRow>> {
        let (sql, params) = (sql.to_owned(), params.to_vec());
        self.run_operation(Box::new(move |reply| Operation::Get(sql, params, reply)))
    }

    fn all(&self, sql: &str, params: &[SqliteValue]) -> SqliteFuture<Vec<SqliteRow>> {
        let (sql, params) = (sql.to_owned(), params.to_vec());
        self.run_operation(Box::new(move |reply| Operation::All(sql, params, reply)))
    }
}

/// The async operation TypeScript chord's `transaction` queues, from its `BEGIN` on: the callback, then `COMMIT` or
/// `ROLLBACK`. `begun` is the open transaction, or the failure of its `BEGIN`.
async fn transaction_body(
    queue: Arc<SerialOperationQueue>,
    begun: Result<Open, SqliteError>,
    callback: TransactionCallback,
) -> Result<(), TransactionFailure> {
    let mut open = begun.map_err(TransactionFailure::Statement)?;
    let scope = Arc::new(AtomicBool::new(true));
    let handle = Arc::new(NodeSqliteTransaction {
        queue,
        scope: scope.clone(),
    });
    // `await callback(...)`.
    let settled = callback(handle).await;
    job().await;
    scope.store(false, Ordering::SeqCst);
    open.end(settled == CallbackSettled::Resolved)
}

/// The waker of a future's first poll, made in the call: it records the wakeup and passes it to the task that goes on
/// with the future.
#[derive(Default)]
struct Kick {
    woken: AtomicBool,
    task: futures::task::AtomicWaker,
}

impl futures::task::ArcWake for Kick {
    fn wake_by_ref(kick: &Arc<Self>) {
        kick.woken.store(true, Ordering::SeqCst);
        kick.task.wake();
    }
}

/// Runs `future` up to its first wait in the call, as calling a JavaScript async function runs it up to its first
/// `await`, and returns what is left: a future that waits for the wakeup of that first poll and then goes on with it.
/// It joins the end of its runtime's queue when it is woken, as the reaction job of that `await` would.
fn start_in_call(future: BoxFuture<'static, ()>) -> Option<BoxFuture<'static, ()>> {
    let mut future = future;
    let kick = Arc::new(Kick::default());
    let waker = futures::task::waker(kick.clone());
    if future
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_ready()
    {
        return None;
    }
    Some(Box::pin(async move {
        std::future::poll_fn(|context| {
            kick.task.register(context.waker());
            if kick.woken.load(Ordering::SeqCst) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        future.await;
    }))
}

impl SqliteDatabase for NodeSqliteDatabase {
    fn transaction_dyn(
        &self,
        callback: TransactionCallback,
    ) -> BoxFuture<'static, Result<(), TransactionFailure>> {
        // A writer takes the write lock at once; a read-only connection cannot, and reads one snapshot.
        let begin = match self.mode {
            NodeSqliteMode::ReadOnly => "BEGIN",
            NodeSqliteMode::ReadWrite => "BEGIN IMMEDIATE",
        };
        let queue = self.access.clone();
        let guard = queue.state.lock();
        let mut state = guard.borrow_mut();
        // TypeScript chord's `runAsync`: at once when nothing is pending; else behind everything before it (`enqueue`).
        let immediate = state.pending == 0;
        let mut pending = queue.count(&mut state);
        let (tail, mut barrier) = SerialOperationQueue::barrier(&mut state);
        let (sender, begun) = oneshot::channel();
        if state.holder || !state.waiting.is_empty() {
            state.waiting.push_back(Waiting::Transaction {
                begin,
                begun: sender,
            });
            drop(state);
        } else {
            drop(state);
            let _ = sender.send(queue.begin(begin));
        }
        drop(guard);
        let (settle, settled) = oneshot::channel();
        let settled = async move {
            settled
                .await
                .unwrap_or(Err(TransactionFailure::Statement(SqliteError::NotOpen)))
        };
        if immediate {
            // The operation starts in the call and runs whether or not anyone awaits it: the callback runs up to its
            // first wait here, and the rest is a task of the caller's runtime.
            let operation = Box::pin(async move {
                let begun = begun.await.unwrap_or(Err(SqliteError::NotOpen));
                let outcome = transaction_body(queue, begun, callback).await;
                // `started.finally(() => { this.pending--; releaseBarrier(); })`, which the caller awaits.
                let outcome = finally(outcome, || {
                    pending.uncount();
                    barrier.release();
                })
                .await;
                let _ = settle.send(outcome);
            });
            return match (start_in_call(operation), Handle::try_current()) {
                (None, _) => Box::pin(reaction(settled)),
                (Some(rest), Ok(handle)) => {
                    drop(handle.spawn(tokio::task::unconstrained(rest)));
                    Box::pin(reaction(settled))
                }
                // Without a runtime nothing else can run it: the caller's future does.
                (Some(rest), Err(_)) => Box::pin(async move {
                    rest.await;
                    settled.await
                }),
            };
        }
        let in_flight = InFlight::start();
        // `release(this.tail.then(operation))`: the operation starts in the reaction job after the tail settled, and
        // runs whether or not anyone awaits it. Its `BEGIN` ran as soon as the transaction before it ended.
        let chain = async move {
            let _in_flight = in_flight;
            let begun = begun.await.unwrap_or(Err(SqliteError::NotOpen));
            let begin_failed = begun.is_err();
            let outcome = transaction_body(queue, begun, callback).await;
            // The promise `then` returned is resolved with the operation's promise, a thenable. Its
            // `NewPromiseResolveThenableJob` runs in the job after the operation started, and the reaction that
            // settles it a job after both. The callback's `await` takes at least that job, so it settles a job after
            // the operation did; a `BEGIN` that throws rejects the operation at its start, two jobs before.
            job().await;
            if begin_failed {
                job().await;
            }
            // `finally(() => this.pending--)`: the caller's `await` resumes in the job after it settled.
            let outcome = finally(outcome, || pending.uncount()).await;
            let _ = settle.send(outcome);
            // `this.tail = settled.then(ignore, ignore)`.
            job().await;
            barrier.release();
        };
        match Handle::try_current() {
            Ok(handle) => {
                tail.react(Reaction::Spawn(handle, Box::pin(chain)));
                Box::pin(reaction(settled))
            }
            // Without a runtime nothing else can run it: the caller's future does.
            Err(_) => Box::pin(async move {
                tail.then().await;
                chain.await;
                settled.await
            }),
        }
    }

    fn close(&self) -> SqliteFuture<()> {
        self.access
            .run_with(|queue| queue.call(Request::Close, || Ok(())))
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
