use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs::session::session::{ObservedCommit, SessionImpl, SessionOptions};
use pi_durable_rs::session::transaction::Transaction;
use pi_durable_rs::storage::memory::{MemoryStorage, MemoryStorageError};
use pi_durable_rs::types::{
    CommitChange, CommitObserver, CommitPublication, CommitResult, ConversationId,
    ConversationOwnership, ConversationQuery, ConversationRecord, Cursor, Detach, DocumentAddress,
    DocumentCommitChange, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, EntryId,
    EntryQuery, EntryRecord, HeadMarker, Page, Seq, Storage, StorageWrite, StoredDocument,
    StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, Context};
use pi_durable_rs_chord::delta::Op;
use pi_durable_rs_chord::watch::{PlainError, WatchCall};
use pi_durable_rs_js::AbortReason;

/// `BACKGROUND_CONTEXT`.
pub fn context() -> Context {
    BACKGROUND_CONTEXT.clone()
}

/// A watch's `value` call.
#[derive(Debug, Clone)]
pub struct ValueCall<T> {
    pub value: T,
    pub ops: Arc<[Op]>,
    pub retired: bool,
}

/// A watch listener for value calls: Durable's watches never send a `failed` call (their failures end them), so one
/// here throws, which ends the watch `listener_error`.
pub fn on_value<T, L, Fut>(
    listener: L,
) -> impl Fn(WatchCall<T>, Context) -> BoxFuture<'static, Result<(), AbortReason>> + Send + Sync + 'static
where
    T: Send + 'static,
    L: Fn(ValueCall<T>, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    move |call, delivery_context| match call {
        WatchCall::Value {
            value,
            ops,
            retired,
        } => listener(
            ValueCall {
                value,
                ops,
                retired,
            },
            delivery_context,
        )
        .boxed(),
        WatchCall::Failed { .. } => {
            futures::future::ready(Err(plain_error("Unexpected failed watch call"))).boxed()
        }
    }
}

/// `new Error(message)`.
pub fn plain_error(message: &str) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.to_owned(),
    })
}

/// A promise with its `resolve`.
#[derive(Clone, Default)]
struct Deferred {
    inner: Arc<DeferredInner>,
}

#[derive(Default)]
struct DeferredInner {
    resolved: AtomicBool,
    notify: tokio::sync::Notify,
}

impl Deferred {
    fn resolve(&self) {
        self.inner.resolved.store(true, Ordering::SeqCst);
        self.inner.notify.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.resolved.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

/// A held call: the gate it waits at and the signal of its arrival.
#[derive(Clone, Default)]
struct Held {
    gate: Deferred,
    entered: Deferred,
}

impl Held {
    fn same(&self, other: &Held) -> bool {
        Arc::ptr_eq(&self.gate.inner, &other.gate.inner)
    }
}

/// A gate that holds calls until released and reports when the first held call arrives.
pub struct Gate {
    held: Held,
    slot: Arc<Mutex<Option<Held>>>,
}

impl Gate {
    /// Resolves once the first held call arrived.
    pub async fn entered(&self) {
        self.held.entered.wait().await;
    }

    pub fn release(&self) {
        {
            let mut slot = self.slot.lock();
            if slot
                .as_ref()
                .is_some_and(|current| current.same(&self.held))
            {
                *slot = None;
            }
        }
        self.held.gate.resolve();
    }
}

/// Commits `batches` through `commit` up to the first one `refuses` matches, which it refuses with `error`: what a
/// storage does whose own check refuses that batch.
pub async fn refusing_at(
    storage: &(impl Storage + ?Sized),
    batches: &[Vec<StorageWrite>],
    receive: &mut (dyn FnMut(usize, Seq) + Send),
    commit_context: &Context,
    refuses: impl Fn(&[StorageWrite]) -> bool,
    error: AbortReason,
) -> Result<CommitResult, AbortReason> {
    let Some(at) = batches.iter().position(|writes| refuses(writes)) else {
        return storage.commit(batches, receive, commit_context).await;
    };
    let result = storage
        .commit(&batches[..at], receive, commit_context)
        .await?;
    Ok(match result {
        CommitResult::Stored { stored } | CommitResult::Refused { stored, .. } if stored < at => {
            result
        }
        _ => CommitResult::Refused {
            stored: at,
            refused: error,
        },
    })
}

/// A hook run once in a commit's synchronous step.
pub type AfterAdopt = Box<dyn FnOnce() + Send>;

/// Memory storage with observable commits, held calls, and injected commit failures.
#[derive(Default)]
pub struct ControlledStorage {
    memory: MemoryStorage,
    /// Batches admitted by Session, cloned: their document values and ops share the admitted containers.
    pub admitted_commits: Mutex<Vec<Vec<StorageWrite>>>,
    /// Detached batches for value assertions.
    pub commits: Mutex<Vec<Vec<StorageWrite>>>,
    pub mint_count: AtomicUsize,
    pub document_read_count: AtomicUsize,
    /// Calls of `submission()`.
    pub submission_read_count: AtomicUsize,
    /// Set while a receipt runs, the storage's synchronous step: code that sees it set runs inside `commit()`'s
    /// `receive`.
    pub adopting: AtomicBool,
    /// Runs once, in the next commit's synchronous step right after its first receipt returned.
    pub after_adopt: Mutex<Option<AfterAdopt>>,
    /// Runs once, in the synchronous step of the first batch the predicate matches, right after its receipt.
    on_batch: Mutex<Option<(BatchPredicate, AfterAdopt)>>,
    commit_gate: Arc<Mutex<Option<Held>>>,
    /// Which commit `hold_commit_when()` holds, and the gate it waits at.
    hold_when: Mutex<Option<CommitPredicate>>,
    when_gate: Arc<Mutex<Option<Held>>>,
    cutter: Mutex<Option<Cutter>>,
    find_gate: Arc<Mutex<Option<Held>>>,
    commit_failure: Mutex<Option<AbortReason>>,
    closed: AtomicBool,
}

impl ControlledStorage {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn hold_commits(&self) -> Gate {
        let held = Held::default();
        *self.commit_gate.lock() = Some(held.clone());
        Gate {
            held,
            slot: self.commit_gate.clone(),
        }
    }

    /// Hold the first commit whose batches `predicate` matches, and later commits behind it, until released. The
    /// predicate sees every commit before it, in order.
    pub fn hold_commit_when(&self, predicate: CommitPredicate) -> Gate {
        let held = Held::default();
        *self.hold_when.lock() = Some(predicate);
        *self.when_gate.lock() = Some(held.clone());
        Gate {
            held,
            slot: self.when_gate.clone(),
        }
    }

    /// Let `cutter` see every commit, before anything else does, until it cuts one: the process dies there.
    pub fn cut_when(&self, cutter: Cutter) {
        *self.cutter.lock() = Some(cutter);
    }

    /// Run `run` once, in the synchronous step of the first batch `predicate` matches, right after its receipt.
    pub fn on_batch(&self, predicate: BatchPredicate, run: AfterAdopt) {
        *self.on_batch.lock() = Some((predicate, run));
    }

    pub fn hold_find_document(&self) -> Gate {
        let held = Held::default();
        *self.find_gate.lock() = Some(held.clone());
        Gate {
            held,
            slot: self.find_gate.clone(),
        }
    }

    /// Simulate a crash during the held commit: it never reaches storage, and later commits proceed.
    pub fn crash(&self) {
        *self.commit_gate.lock() = None;
    }

    pub fn fail_next_commit(&self, error: AbortReason) {
        *self.commit_failure.lock() = Some(error);
    }

    /// Reopen after `close()`, as a fresh process would reopen the same database, keeping every committed record.
    pub fn reopen(&self) -> &Self {
        self.closed.store(false, Ordering::SeqCst);
        self
    }

    /// The last batch stored or refused, cloned.
    pub fn last_commit(&self) -> Vec<StorageWrite> {
        self.commits
            .lock()
            .last()
            .cloned()
            .expect("a commit reached storage")
    }

    /// The last batch Session admitted.
    pub fn last_admitted(&self) -> Vec<StorageWrite> {
        self.admitted_commits
            .lock()
            .last()
            .cloned()
            .expect("a commit reached storage")
    }

    pub fn commit_count(&self) -> usize {
        self.commits.lock().len()
    }

    fn check_open(&self) -> Result<(), AbortReason> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AbortReason::error(MemoryStorageError::new(
                "MemoryStorage is closed",
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl Storage for ControlledStorage {
    /// Records and holds the call, then fails its first batch if a failure is set (a refusal: nothing stored), or
    /// commits it in memory, `adopting` set while each receipt runs and `after_adopt` run after the first one.
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let cut = {
            let mut cutter = self.cutter.lock();
            let cut = cutter.as_mut().and_then(|cutter| cutter(batches));
            if cut.is_some() {
                *cutter = None;
            }
            cut
        };
        match cut {
            None => {}
            Some(Cut::Before(at)) => {
                let refused = &batches[at];
                return refusing_at(
                    self,
                    batches,
                    receive,
                    commit_context,
                    |writes| std::ptr::eq(writes, refused.as_slice()),
                    plain_error("the process died"),
                )
                .await;
            }
            Some(Cut::After(at, die)) => {
                let result = self.commit(&batches[..=at], receive, commit_context).await;
                die();
                return result;
            }
        }
        let held = self.commit_gate.lock().clone();
        if let Some(held) = held {
            held.entered.resolve();
            held.gate.wait().await;
        }
        let matched = self
            .hold_when
            .lock()
            .as_mut()
            .is_some_and(|predicate| predicate(batches));
        if matched {
            *self.hold_when.lock() = None;
            let held = self.when_gate.lock().clone();
            if let Some(held) = held {
                held.entered.resolve();
                held.gate.wait().await;
            }
        }
        let failure = self.commit_failure.lock().clone();
        let recorded = if failure.is_none() {
            batches
        } else {
            &batches[..batches.len().min(1)]
        };
        for writes in recorded {
            self.admitted_commits.lock().push(writes.clone());
            self.commits.lock().push(writes.clone());
        }
        if let Some(failure) = failure {
            *self.commit_failure.lock() = None;
            return Ok(CommitResult::Refused {
                stored: 0,
                refused: failure,
            });
        }
        self.check_open()?;
        let mut step = |index: usize, seq: Seq| {
            self.adopting.store(true, Ordering::SeqCst);
            receive(index, seq);
            self.adopting.store(false, Ordering::SeqCst);
            let after = self.after_adopt.lock().take();
            if let Some(after) = after {
                after();
            }
            let matched = self
                .on_batch
                .lock()
                .as_ref()
                .is_some_and(|(predicate, _)| predicate(&batches[index]));
            if matched && let Some((_, run)) = self.on_batch.lock().take() {
                run();
            }
        };
        self.memory.commit(batches, &mut step, commit_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.memory.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.mint_count.fetch_add(1, Ordering::SeqCst);
        self.check_open()?;
        self.memory.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.check_open()?;
        self.memory.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.check_open()?;
        self.memory
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.check_open()?;
        self.memory.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.check_open()?;
        self.memory
            .entry_in(conversation_id, id, call_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.check_open()?;
        self.memory
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, call_context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.check_open()?;
        self.memory
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.check_open()?;
        self.memory.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.check_open()?;
        self.memory
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.submission_read_count.fetch_add(1, Ordering::SeqCst);
        self.check_open()?;
        self.memory.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.check_open()?;
        self.memory
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.check_open()?;
        self.memory
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        let held = self.find_gate.lock().clone();
        if let Some(held) = held {
            held.entered.resolve();
            held.gate.wait().await;
        }
        self.check_open()?;
        self.memory.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.document_read_count.fetch_add(1, Ordering::SeqCst);
        self.check_open()?;
        self.memory.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.check_open()?;
        self.memory
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, _context: &Context) -> Result<(), AbortReason> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// A predicate on a stored batch.
pub type BatchPredicate = Box<dyn Fn(&[StorageWrite]) -> bool + Send + Sync>;

/// A predicate on a commit's batches, which may keep state across commits.
pub type CommitPredicate = Box<dyn FnMut(&[Vec<StorageWrite>]) -> bool + Send>;

/// Where the process dies in a commit: `Before` its batch at the index is stored (Storage refuses it, as Session sees a
/// refusal: nothing of that batch is stored), or right `After` it was, the batches up to it stored and nothing later,
/// when the closure fails the Session.
pub enum Cut {
    Before(usize),
    After(usize, Box<dyn FnOnce() + Send>),
}

/// Decides, for each commit's batches, whether the process dies in it; it may keep state across commits.
pub type Cutter = Box<dyn FnMut(&[Vec<StorageWrite>]) -> Option<Cut> + Send>;

/// Controlled storage whose commits resolve a macrotask after they adopted the batch, as a storage with work after
/// durability does (JSONL reclaims sidecars): code woken inside `adopt` runs before the commit resolves. `gap` runs in
/// that work, a macrotask after adoption, and `reject_after_adopt` makes a commit it matches reject there, durable and
/// adopted, as a failed reclaim does; each fires once.
#[derive(Default)]
pub struct LateResolvingStorage {
    controlled: ControlledStorage,
    /// Set from a commit's start until it resolves.
    pub committing: AtomicBool,
    pub gap: Mutex<Option<BatchPredicate>>,
    pub reject_after_adopt: Mutex<Option<BatchPredicate>>,
}

impl LateResolvingStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Deref for LateResolvingStorage {
    type Target = ControlledStorage;

    fn deref(&self) -> &ControlledStorage {
        &self.controlled
    }
}

/// Clears `committing` when the commit settles, whichever way.
struct Committing<'a>(&'a AtomicBool);

impl Drop for Committing<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Whether `predicate`, if set, matches one of `stored`; a match clears it.
fn fire_once(predicate: &Mutex<Option<BatchPredicate>>, stored: &[Vec<StorageWrite>]) -> bool {
    let mut slot = predicate.lock();
    let matched = slot
        .as_ref()
        .is_some_and(|predicate| stored.iter().any(|writes| predicate(writes)));
    if matched {
        *slot = None;
    }
    matched
}

#[async_trait]
impl Storage for LateResolvingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.committing.store(true, Ordering::SeqCst);
        let _committing = Committing(&self.committing);
        let result = self
            .controlled
            .commit(batches, receive, commit_context)
            .await?;
        let stored_count = match &result {
            CommitResult::Stored { stored } | CommitResult::Refused { stored, .. } => *stored,
        };
        let stored = &batches[..stored_count.min(batches.len())];
        flush().await;
        if fire_once(&self.gap, stored) {
            // What the gap started runs before the commit resolves.
            flush().await;
        }
        if fire_once(&self.reject_after_adopt, stored) {
            return Err(plain_error("reclaim failed"));
        }
        Ok(result)
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.controlled.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.controlled.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.controlled.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.controlled.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.controlled
            .entry_in(conversation_id, id, call_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.controlled
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, call_context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.controlled.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.controlled.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.controlled
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.controlled
            .find_document(address, at, call_context)
            .await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.controlled.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.controlled.close(close_context).await
    }
}

/// Every publication a commit observer got.
#[derive(Clone, Default)]
pub struct Publications(Arc<Mutex<Vec<CommitPublication>>>);

impl Publications {
    pub fn len(&self) -> usize {
        self.0.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.lock().is_empty()
    }

    /// `publications.at(-1)!`.
    pub fn last(&self) -> CommitPublication {
        self.0
            .lock()
            .last()
            .cloned()
            .expect("a commit was published")
    }

    pub fn all(&self) -> Vec<CommitPublication> {
        self.0.lock().clone()
    }
}

impl CommitObserver for Publications {
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable_rs::types::ObserverAdvance {
        self.0.lock().push(publication.clone());
        Ok(None)
    }

    fn end(
        &self,
        _end: pi_durable_rs_chord::watch::WatchEnd,
    ) -> Result<(), pi_durable_rs_js::AbortReason> {
        Ok(())
    }
}

/// Session kernel plus its controlled storage and every committed publication.
pub struct TestSession {
    pub storage: Arc<ControlledStorage>,
    pub session: Arc<SessionImpl>,
    pub publications: Publications,
}

/// Session kernel plus its controlled storage and every committed publication.
pub fn open_test_session() -> TestSession {
    crate::setup_document_retention::setup();
    let storage = Arc::new(ControlledStorage::new());
    // These tests pin the cache's identities and loads, so documents stay as long as the default keeps them.
    let session = SessionImpl::new(
        storage.clone(),
        SessionOptions {
            document_retention_ms: Some(Arc::new(|| Ok(Some(600_000.0)))),
            ..SessionOptions::default()
        },
    );
    let publications = Publications::default();
    session
        .try_observe_commits(Arc::new(publications.clone()))
        .expect("a new Session takes observers");
    TestSession {
        storage,
        session,
        publications,
    }
}

/// The document changes of `publication`: creations, updates, retirements, and copies.
pub fn document_changes(publication: &CommitPublication) -> Vec<DocumentCommitChange> {
    publication
        .changes
        .iter()
        .filter_map(|change| match change {
            CommitChange::Document(
                document @ (DocumentCommitChange::Change { .. }
                | DocumentCommitChange::Retire { .. }),
            ) => Some(document.clone()),
            _ => None,
        })
        .collect()
}

/// Follow every commit as memory adopts it, deferred ones before they are stored, as views and document watches do;
/// `observe_commits()` sees only what was stored.
pub fn follow_commits(
    session: &SessionImpl,
    listener: impl Fn(&ObservedCommit, &Context) + Send + Sync + 'static,
) -> Detach {
    session
        .follow_commits(Arc::new(move |publication, delivery_context| {
            listener(publication, delivery_context);
            Ok(())
        }))
        .expect("the Session takes followers")
}

/// The document changes of `publication` that carry a value: creations and updates, no retirements.
pub fn document_values(publication: &CommitPublication) -> Vec<DocumentCommitChange> {
    publication
        .changes
        .iter()
        .filter_map(|change| match change {
            CommitChange::Document(document @ DocumentCommitChange::Change { .. }) => {
                Some(document.clone())
            }
            _ => None,
        })
        .collect()
}

pub fn document_copy_changes(publication: &CommitPublication) -> Vec<DocumentCommitChange> {
    publication
        .changes
        .iter()
        .filter_map(|change| match change {
            CommitChange::Document(document @ DocumentCommitChange::Copy { .. }) => {
                Some(document.clone())
            }
            _ => None,
        })
        .collect()
}

/// Create one conversation and return its ID.
pub async fn create_conversation(session: &SessionImpl) -> ConversationId {
    session
        .commit_with(
            change(|tx| {
                async move {
                    Ok(tx
                        .create_conversation(ConversationOwnership::Ownerless)
                        .await?
                        .id)
                }
                .boxed()
            }),
            &context(),
            None,
            None,
        )
        .await
        .expect("the conversation is created")
}

/// `flush()`: resolve once the Session cores opened on this runtime have run everything they can, and this runtime
/// what they handed it (`core_thread::flush`).
pub async fn flush() {
    pi_durable_rs::session::core_thread::flush().await;
}

/// A commit callback over the concrete transaction (`commitWith`), with the closure's lifetimes inferred.
pub fn change<T, F>(f: F) -> pi_durable_rs::session::session::CommitWithFn<'static, T>
where
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    Box::new(f)
}

/// A `Session::commit` callback over `&dyn Tx`, with the closure's lifetimes inferred.
pub fn tx_change<T, F>(f: F) -> pi_durable_rs::types::CommitChangeFn<'static, T>
where
    F: for<'t> FnOnce(&'t dyn pi_durable_rs::types::Tx) -> BoxFuture<'t, Result<T, AbortReason>>
        + Send
        + 'static,
{
    Box::new(f)
}

/// The message of a thrown value.
pub fn message(error: &AbortReason) -> String {
    pi_durable_rs::errors::error_message(error)
}

/// Asserts that `result` failed with a message containing `expected`.
#[track_caller]
pub fn assert_throws<T: std::fmt::Debug>(result: Result<T, AbortReason>, expected: &str) {
    match result {
        Ok(value) => panic!("expected a rejection with {expected:?}, got {value:?}"),
        Err(error) => {
            let text = message(&error);
            assert!(text.contains(expected), "expected {expected:?} in {text:?}");
        }
    }
}

/// Poll `future` once, as a JavaScript call starts its promise's work at the call: what it does before its first
/// suspension happens now. The returned future resolves with its outcome.
pub async fn started<'a, T: Send + 'a>(future: BoxFuture<'a, T>) -> BoxFuture<'a, T> {
    let mut future = future;
    match futures::poll!(&mut future) {
        std::task::Poll::Ready(value) => futures::future::ready(value).boxed(),
        std::task::Poll::Pending => future,
    }
}

/// Asserts that `actual` has every member `expected` has, recursively; arrays element by element with the same length.
#[track_caller]
pub fn assert_match_object(actual: &serde_json::Value, expected: &serde_json::Value) {
    fn matches(actual: &serde_json::Value, expected: &serde_json::Value) -> bool {
        use serde_json::Value;
        match (actual, expected) {
            (Value::Object(actual), Value::Object(expected)) => {
                expected.iter().all(|(key, expected)| {
                    actual
                        .get(key)
                        .is_some_and(|actual| matches(actual, expected))
                })
            }
            (Value::Array(actual), Value::Array(expected)) => {
                actual.len() == expected.len()
                    && actual
                        .iter()
                        .zip(expected)
                        .all(|(actual, expected)| matches(actual, expected))
            }
            _ => actual == expected,
        }
    }
    assert!(
        matches(actual, expected),
        "expected {actual} to match {expected}"
    );
}
