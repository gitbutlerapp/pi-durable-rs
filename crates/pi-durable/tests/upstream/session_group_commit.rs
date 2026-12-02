//! Port of packages/durable/test/session-group-commit.test.ts at upstream 0b251093e.
//!
//! Group commit on the Session line (docs/group-commit.md): batching, gates, outcome fences, publication, failures per
//! part, upkeep through the writer, backpressure, bounds, and a randomized interleaving against an oracle.
//!
//! Deviations from upstream:
//! - `BatchStorage extends ControlledStorage` wraps a [`ControlledStorage`] and implements [`Storage`] by delegation.
//!   Its `task` spy (`vi.spyOn(storage, "task").mockRejectedValue(...)`) is `task_failure`, its `publishing` scope a
//!   replaceable closure.
//! - `vi.spyOn(Transaction.prototype, ...)` and `vi.spyOn(CachedStorage.prototype, "published")` are the test hooks
//!   `spy_adopt`, `spy_adopt_held` and `spy_published`, set per thread and cleared when the test ends. `published()`
//!   cannot fail, so its hook panics, which the writer takes as an adoption failure: the error is then a plain error
//!   with the panic's message, compared by message where upstream compares the thrown object.
//! - Promises that upstream awaits more than once, or chains `.then` on, are shared futures. A `.then` continuation is
//!   a spawned task; `settleOrder` spawns one per outcome.
//! - `new Error(message)` compares by message where upstream's `toEqual` does; identity (`toBe`) is
//!   `AbortReason::ptr_eq`. `undefined` and `null` rejection values are `AbortReason::value(())` and
//!   `AbortReason::value(JsonValue::Null)`.
//! - Latency is a tokio sleep and `setTimeout(publish, 0)` a spawned task that yields once.
//! - "publishes no part of a call after a failure that a continuation of an earlier part caused", "publishes no part
//!   of a call after the Session fails in a continuation of an earlier part" and "publishes the parts of one call a
//!   macrotask apart: what one resolves runs before the next is published" run their bodies on the Session's core with
//!   `SessionImpl::run_on_core`, as upstream's run on its event loop: the continuation of an earlier part must run in
//!   the writer's hop before the next part is published, and only a continuation on the core is sure to (PORTING.md,
//!   "Runtime"). Their `.then` continuations are tasks of the core (`spawn_on_core`).
//! - The randomized cases draw from the same generator, in `f64` as JavaScript computes it; the storage's latency
//!   draws from it too, so the sequence each seed gives depends on the runtime's scheduling, as upstream's does.

use std::collections::HashSet;
use std::marker::PhantomData;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, OnceLock, Weak};

use async_trait::async_trait;
use chord::context::Context;
use chord::delta::{Draft, Json};
use chord::json::{JsonValue, TypeError};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared, maybe_done};
use parking_lot::Mutex;
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::errors::SessionFailed;
use pi_durable::ids::id_from_number;
use pi_durable::session::cached_storage::spy_published;
use pi_durable::session::core_thread::spawn_on_core;
use pi_durable::session::session::{ObservedCommit, SessionHooks, SessionImpl, SessionOptions};
use pi_durable::session::transaction::{SpyHook, Transaction, spy_adopt, spy_adopt_held};
use pi_durable::types::{
    CommitChange, CommitOptions, CommitPersistence, CommitResult, CommonDocDefinition,
    ConversationId, ConversationOwnership, ConversationQuery, ConversationRecord, Cursor, DocArgs,
    DocDefinition, DocumentAddress, DocumentFork, DocumentHistory, DocumentId, DocumentPoint,
    DocumentQuery, DocumentReader, DocumentRecord, DocumentScope, DocumentSemantics, EntryDraft,
    EntryId, EntryQuery, EntryRecord, HeadMarker, JsonObject, Page, ReportInfo, Seq, Session,
    SessionEnd, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery,
    SubmissionRecord, TableCommitChange, TaskId, TaskQuery, TaskRecord,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{
    ControlledStorage, change, context, flush, follow_commits, message, plain_error, refusing_at,
};
use crate::task_support::{Deferred, deferred, eventually, settled};

fn error(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

fn note_definition(version: u32, initial: JsonValue, migrated: bool) -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common: CommonDocDefinition {
            kind: "gc.note".to_owned(),
            version,
            migrate: migrated.then(|| {
                Arc::new(|value: JsonObject, _| {
                    let mut value = value.to_value();
                    value["migrated"] = json!(true);
                    Ok(Json::from(value))
                }) as pi_durable::types::DocMigrate
            }),
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(move || Ok(Json::from(initial.clone()))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

/// A latest, initial-fork conversation document: one key per conversation, and one a deferred commit may hold.
static NOTE: LazyLock<AnyDocToken> = LazyLock::new(|| note_definition(1, json!({ "n": 0 }), false));

static SHARED: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define_doc(DocDefinition::<JsonObject> {
        common: CommonDocDefinition {
            kind: "gc.shared".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics: DocumentSemantics::Session,
        initial: Arc::new(|| Ok(Json::from(json!({ "n": 0 })))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
});

const DEFERRED: CommitOptions = CommitOptions {
    persistence: Some(CommitPersistence::Deferred {
        within_ms: Some(f64::INFINITY),
    }),
};

/// Storage's publication scope (`Storage::publishing`), replaceable by a test.
type Publishing =
    Arc<dyn Fn(Box<dyn FnOnce() + Send>, &Context) -> Result<(), AbortReason> + Send + Sync>;

/// A predicate on a batch.
type Refuse = Box<dyn Fn(&[StorageWrite]) -> bool + Send + Sync>;

/// A held call: the gate it waits at and the signal of its arrival.
#[derive(Clone)]
struct HeldCall {
    entered: Deferred,
    gate: Deferred,
}

/// The handle of `hold()`.
struct Hold {
    held: HeldCall,
}

impl Hold {
    async fn entered(&self) {
        self.held.entered.promise.clone().await.unwrap();
    }

    fn release(&self) {
        self.held.gate.resolve(());
    }
}

/// Memory storage whose `commit()` calls are recorded and can be held in flight, and whose batches can be refused
/// (failed before adoption) or whose calls can reject after their receipts.
#[derive(Default)]
struct BatchStorage {
    controlled: ControlledStorage,
    calls: Mutex<Vec<Vec<Vec<StorageWrite>>>>,
    /// Refuse the next batch this matches, with `refusal`.
    refuse: Mutex<Option<Refuse>>,
    refusal: Mutex<Option<AbortReason>>,
    /// Reject the call with this index after its batches are stored, with `rejection`.
    reject_call: Mutex<Option<usize>>,
    rejection: Mutex<Option<AbortReason>>,
    /// Delay each call by up to this many milliseconds, at random.
    latency: Mutex<Option<Box<dyn Fn() -> u64 + Send + Sync>>>,
    held: Mutex<Option<HeldCall>>,
    /// `vi.spyOn(storage, "task").mockRejectedValue(...)`: the error, and whether only once.
    task_failure: Mutex<Option<(AbortReason, bool)>>,
    publishing: Mutex<Option<Publishing>>,
}

impl BatchStorage {
    /// Hold the next call in flight until released.
    fn hold(&self) -> Hold {
        let held = HeldCall {
            entered: deferred(),
            gate: deferred(),
        };
        *self.held.lock() = Some(held.clone());
        Hold { held }
    }

    fn calls(&self) -> Vec<Vec<Vec<StorageWrite>>> {
        self.calls.lock().clone()
    }

    fn call_count(&self) -> usize {
        self.calls.lock().len()
    }

    fn last_call(&self) -> Vec<Vec<StorageWrite>> {
        self.calls.lock().last().cloned().expect("a call was made")
    }

    fn set_refuse(&self, refuse: impl Fn(&[StorageWrite]) -> bool + Send + Sync + 'static) {
        *self.refuse.lock() = Some(Box::new(refuse));
    }

    fn set_publishing(
        &self,
        publishing: impl Fn(Box<dyn FnOnce() + Send>, &Context) -> Result<(), AbortReason>
        + Send
        + Sync
        + 'static,
    ) {
        *self.publishing.lock() = Some(Arc::new(publishing));
    }

    fn reopen(&self) -> &Self {
        self.controlled.reopen();
        self
    }
}

#[async_trait]
impl Storage for BatchStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let call = {
            let mut calls = self.calls.lock();
            calls.push(batches.to_vec());
            calls.len() - 1
        };
        let held = self.held.lock().take();
        if let Some(held) = held {
            held.entered.resolve(());
            held.gate.promise.clone().await.unwrap();
        }
        let delay = self.latency.lock().as_ref().map(|latency| latency());
        if let Some(delay) = delay {
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
        }
        let refuses = |writes: &[StorageWrite]| -> bool {
            let mut refuse = self.refuse.lock();
            if !refuse.as_ref().is_some_and(|refuse| refuse(writes)) {
                return false;
            }
            *refuse = None;
            true
        };
        let refusal = self
            .refusal
            .lock()
            .clone()
            .unwrap_or_else(|| plain_error("refused"));
        let result = refusing_at(
            &self.controlled,
            batches,
            receive,
            commit_context,
            refuses,
            refusal,
        )
        .await?;
        if *self.reject_call.lock() == Some(call) {
            return Err(self
                .rejection
                .lock()
                .clone()
                .unwrap_or_else(|| plain_error("connection lost")));
        }
        Ok(result)
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        let publishing = self.publishing.lock().clone();
        match publishing {
            Some(publishing) => publishing(publish, publish_context),
            None => self.controlled.publishing(publish, publish_context),
        }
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
        let failure = {
            let mut failure = self.task_failure.lock();
            let current = failure.clone();
            if current.as_ref().is_some_and(|(_, once)| *once) {
                *failure = None;
            }
            current
        };
        if let Some((error, _)) = failure {
            return Err(error);
        }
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

    async fn close(&self, call_context: &Context) -> Result<(), AbortReason> {
        self.controlled.close(call_context).await
    }
}

/// `afterEach(() => vi.restoreAllMocks())`: clears this thread's spies when the test ends.
struct RestoreMocks;

impl Drop for RestoreMocks {
    fn drop(&mut self) {
        spy_adopt(None);
        spy_adopt_held(None);
        spy_published(None);
    }
}

type Published = Arc<Mutex<Vec<ObservedCommit>>>;

struct Opened {
    storage: Arc<BatchStorage>,
    session: Arc<SessionImpl>,
    ids: Vec<ConversationId>,
    published: Published,
}

fn new_session(storage: Arc<dyn Storage>) -> Arc<SessionImpl> {
    SessionImpl::new(
        storage,
        SessionOptions {
            document_retention_ms: Some(Arc::new(|| Ok(Some(600_000.0)))),
            ..SessionOptions::default()
        },
    )
}

async fn open(conversations: usize) -> Opened {
    let storage = Arc::new(BatchStorage::default());
    let session = new_session(storage.clone());
    let ids = commit(&session, None, move |tx| {
        async move {
            let mut created = Vec::new();
            for _ in 0..conversations {
                created.push(
                    tx.create_conversation(ConversationOwnership::Ownerless)
                        .await?
                        .id,
                );
            }
            Ok(created)
        }
        .boxed()
    })
    .await
    .unwrap();
    let published: Published = Arc::default();
    {
        let published = published.clone();
        follow_commits(&session, move |publication, _| {
            published.lock().push(publication.clone());
        });
    }
    Opened {
        storage,
        session,
        ids,
        published,
    }
}

/// A commit whose callback gets the concrete transaction, registered on the line at the call.
fn commit<T, F>(
    session: &SessionImpl,
    options: Option<CommitOptions>,
    f: F,
) -> BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    session.commit_with(change(f), &context(), None, options)
}

/// `draft.n++`: the value it read.
fn increment(draft: &Draft) -> Result<f64, AbortReason> {
    let n = draft
        .get("n")
        .map_err(error)?
        .and_then(|value| value.as_f64())
        .unwrap_or(0.0);
    draft.set("n", n + 1.0).map_err(error)?;
    Ok(n)
}

/// Increment conversation `id`'s note; resolves with the value it read.
fn bump(
    session: &SessionImpl,
    id: ConversationId,
    options: Option<CommitOptions>,
) -> BoxFuture<'static, Result<f64, AbortReason>> {
    commit(session, options, move |tx| {
        async move { increment(&tx.doc(&NOTE, DocArgs::owned(id), None).await?) }.boxed()
    })
}

/// `tx.appendEntry(id, { kind })`.
fn append(
    session: &SessionImpl,
    id: ConversationId,
    kind: &str,
) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
    let kind = kind.to_owned();
    commit(session, None, move |tx| {
        async move { tx.append_entry(id, EntryDraft::new(kind)).await }.boxed()
    })
}

/// Record the order in which `promises` settle, by name; a rejection as `name!`. Returns the order and the handles
/// of the tasks that wait for them.
fn settle_order(
    promises: Vec<(&'static str, BoxFuture<'static, Result<(), AbortReason>>)>,
) -> (Arc<Mutex<Vec<String>>>, Vec<tokio::task::JoinHandle<()>>) {
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    let handles = promises
        .into_iter()
        .map(|(name, promise)| {
            let order = order.clone();
            tokio::spawn(async move {
                match promise.await {
                    Ok(()) => order.lock().push(name.to_owned()),
                    Err(_) => order.lock().push(format!("{name}!")),
                }
            })
        })
        .collect();
    (order, handles)
}

fn unit<T: Send + 'static>(
    promise: BoxFuture<'static, Result<T, AbortReason>>,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    promise.map(|result| result.map(|_| ())).boxed()
}

/// The note values a reopened Session over `storage` reads, per conversation.
async fn notes(storage: &Arc<BatchStorage>, ids: &[ConversationId]) -> Vec<f64> {
    storage.reopen();
    let reopened = SessionImpl::new(storage.clone(), SessionOptions::default());
    let mut values = Vec::new();
    for id in ids {
        values.push(note_value(&reopened, *id).await.unwrap_or(0.0));
    }
    reopened.close(&context()).await.unwrap();
    values
}

async fn note_value(session: &SessionImpl, id: ConversationId) -> Option<f64> {
    session
        .snapshot(&NOTE, DocArgs::owned(id), &context())
        .await
        .unwrap()
        .and_then(|value| value.get("n").and_then(Json::as_f64))
}

/// The kinds of the entries `published` holds, in order.
fn entry_kinds(published: &Published) -> Vec<String> {
    published
        .lock()
        .iter()
        .flat_map(|publication| match publication {
            ObservedCommit::Stored { changes, .. } => changes
                .iter()
                .filter_map(|change| match change {
                    CommitChange::Table(TableCommitChange::Entry { value }) => {
                        Some(value.kind.clone())
                    }
                    _ => None,
                })
                .collect(),
            ObservedCommit::Memory { .. } => Vec::new(),
        })
        .collect()
}

fn write_type(write: &StorageWrite) -> &'static str {
    match write {
        StorageWrite::Conversation { .. } => "conversation",
        StorageWrite::Entry { .. } => "entry",
        StorageWrite::Task { .. } => "task",
        StorageWrite::Submission { .. } => "submission",
        StorageWrite::DocumentCreate { .. } => "document.create",
        StorageWrite::DocumentCopy { .. } => "document.copy",
        StorageWrite::DocumentChange { .. } => "document.change",
        StorageWrite::DocumentRetire { .. } => "document.retire",
    }
}

/// `writes.some((write) => write.type === "entry" && write.value.kind === kind)`.
fn has_entry(writes: &[StorageWrite], kind: &str) -> bool {
    writes
        .iter()
        .any(|write| matches!(write, StorageWrite::Entry { value } if value.kind == kind))
}

#[track_caller]
fn assert_session_failed(error: &AbortReason) {
    assert!(
        error.downcast_ref::<SessionFailed>().is_some(),
        "expected SessionFailed, got {error:?}"
    );
}

/// `expect(await session.closed).toEqual({ kind: "failed", error: new Error(text) })`.
async fn assert_closed_failed_with_message(session: &SessionImpl, text: &str) {
    match session.closed_future().await {
        SessionEnd::Failed { error } => assert_eq!(message(&error), text),
        SessionEnd::Closed => panic!("expected a failed Session"),
    }
}

/// `expect(await session.closed).toEqual({ kind: "failed", error })` of the very error.
async fn assert_closed_failed_with(session: &SessionImpl, expected: &AbortReason) {
    match session.closed_future().await {
        SessionEnd::Failed { error } => assert!(error.ptr_eq(expected), "{error:?}"),
        SessionEnd::Closed => panic!("expected a failed Session"),
    }
}

fn stored_seqs(published: &Published) -> Vec<Seq> {
    published
        .lock()
        .iter()
        .map(|publication| match publication {
            ObservedCommit::Stored { seq, .. } => *seq,
            ObservedCommit::Memory { .. } => Seq(0),
        })
        .collect()
}

fn observed_kinds(published: &Published) -> Vec<&'static str> {
    published
        .lock()
        .iter()
        .map(|publication| match publication {
            ObservedCommit::Stored { .. } => "stored",
            ObservedCommit::Memory { .. } => "memory",
        })
        .collect()
}

fn shared<T: Clone + Send + Sync + 'static>(
    promise: BoxFuture<'static, Result<T, AbortReason>>,
) -> Shared<BoxFuture<'static, Result<T, AbortReason>>> {
    promise.shared()
}

mod group_commit_batching {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn stores_the_commits_admitted_while_a_call_is_in_flight_in_one_call_each_with_its_seq_published_in_order()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(3).await;
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let ran: Arc<Mutex<Vec<&str>>> = Arc::default();
        let touch = |id: ConversationId, name: &'static str| {
            let ran = ran.clone();
            commit(&session, None, move |tx| {
                async move {
                    increment(&tx.doc(&NOTE, DocArgs::owned(id), None).await?)?;
                    ran.lock().push(name);
                    Ok(())
                }
                .boxed()
            })
        };
        let second = touch(b, "b");
        let third = touch(c, "c");
        // Their callbacks run while the first commit is in flight: they touch nothing it writes.
        eventually(|| ran.lock().len() == 2).await;
        assert_eq!(published.lock().len(), 0);
        let (order, handles) = settle_order(vec![("a", unit(first)), ("b", second), ("c", third)]);
        held.release();
        for handle in handles {
            handle.await.unwrap();
        }
        assert_eq!(*order.lock(), ["a", "b", "c"]);
        let calls = storage.calls();
        let lengths: Vec<usize> = calls[calls.len() - 2..].iter().map(Vec::len).collect();
        assert_eq!(lengths, [1, 2]);
        let seqs = stored_seqs(&published);
        let mut sorted = seqs.clone();
        sorted.sort();
        assert_eq!(seqs, sorted);
        assert_eq!(seqs.iter().collect::<HashSet<_>>().len(), 3);
        session.close(&context()).await.unwrap();
    }
}

mod group_commit_gates {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn makes_a_read_of_an_entry_id_leaked_by_an_unpublished_commit_wait_for_its_publication()
    {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(1).await;
        let id = ids[0];
        let held = storage.hold();
        let leaked: Arc<Mutex<Option<EntryId>>> = Arc::default();
        let appending = {
            let leaked = leaked.clone();
            commit(&session, None, move |tx| {
                async move {
                    *leaked.lock() = Some(tx.append_entry(id, EntryDraft::new("note")).await?.id);
                    Ok(())
                }
                .boxed()
            })
        };
        held.entered().await;
        let reading = {
            let leaked = leaked.clone();
            commit(&session, None, move |tx| {
                async move {
                    let id = leaked.lock().unwrap();
                    tx.entry(id).await
                }
                .boxed()
            })
        };
        let mut reading = pin!(maybe_done(reading));
        assert!(!settled(reading.as_mut()).await);
        held.release();
        appending.await.unwrap();
        reading.as_mut().await;
        let entry = reading.as_mut().take_output().unwrap().unwrap();
        assert_eq!(entry.map(|entry| entry.id), *leaked.lock());
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_a_job_wait_for_an_unpublished_creation_at_a_document_address_instead_of_creating_it_again()
     {
        let Opened {
            storage, session, ..
        } = open(0).await;
        let held = storage.hold();
        let first = commit(&session, None, |tx| {
            async move {
                increment(&tx.doc(&SHARED, DocArgs::session(), None).await?)?;
                Ok(())
            }
            .boxed()
        });
        held.entered().await;
        let second = commit(&session, None, |tx| {
            async move {
                let shared = tx.doc(&SHARED, DocArgs::session(), None).await?;
                Ok(increment(&shared)? + 1.0)
            }
            .boxed()
        });
        let mut second = pin!(maybe_done(second));
        assert!(!settled(second.as_mut()).await);
        held.release();
        first.await.unwrap();
        second.as_mut().await;
        assert_eq!(second.as_mut().take_output().unwrap().unwrap(), 2.0);
        let creations = storage
            .calls()
            .into_iter()
            .flatten()
            .flatten()
            .filter(|write| {
                matches!(write, StorageWrite::DocumentCreate { record, .. } if record.kind == "gc.shared")
            })
            .count();
        assert_eq!(creations, 1);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_a_write_to_a_conversation_an_unpublished_commit_creates_wait_for_it() {
        let Opened {
            storage, session, ..
        } = open(0).await;
        let held = storage.hold();
        let leaked: Arc<Mutex<Option<ConversationId>>> = Arc::default();
        let creating = {
            let leaked = leaked.clone();
            commit(&session, None, move |tx| {
                async move {
                    *leaked.lock() = Some(
                        tx.create_conversation(ConversationOwnership::Ownerless)
                            .await?
                            .id,
                    );
                    Ok(())
                }
                .boxed()
            })
        };
        held.entered().await;
        let appending = {
            let leaked = leaked.clone();
            commit(&session, None, move |tx| {
                async move {
                    let id = leaked.lock().unwrap();
                    tx.append_entry(id, EntryDraft::new("note")).await
                }
                .boxed()
            })
        };
        let mut appending = pin!(maybe_done(appending));
        assert!(!settled(appending.as_mut()).await);
        held.release();
        creating.await.unwrap();
        appending.as_mut().await;
        let entry = appending.as_mut().take_output().unwrap().unwrap();
        assert_eq!(Some(entry.conversation_id), *leaked.lock());
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_each_read_of_the_entries_of_a_conversation_an_unpublished_commit_creates_wait_for_its_creation()
     {
        // The Session's own helpers (newest entry, head marker), a transaction's scan, and the line's reads, each alone
        // behind the creation, of a conversation Storage does not have yet. Each read's value: whether it is empty.
        type Read =
            fn(&SessionImpl, ConversationId) -> BoxFuture<'static, Result<bool, AbortReason>>;
        let reads: Vec<(&str, Read)> = vec![
            ("latestEntryId", |session, id| {
                commit(session, None, move |tx| {
                    async move { Ok(tx.latest_entry_id(id).await?.is_none()) }.boxed()
                })
            }),
            ("latestHeadMarker", |session, id| {
                commit(session, None, move |tx| {
                    async move { Ok(tx.latest_head_marker(id).await?.is_none()) }.boxed()
                })
            }),
            ("tx.scanEntries", |session, id| {
                commit(session, None, move |tx| {
                    async move {
                        Ok(tx
                            .scan_entries(EntryQuery::new(id), 1, None)
                            .await?
                            .items
                            .is_empty())
                    }
                    .boxed()
                })
            }),
            ("line scanEntries", |session, id| {
                session.read_on_line(move |line| {
                    async move {
                        Ok(line
                            .scan_entries(&EntryQuery::new(id), 1, None, &context())
                            .await?
                            .items
                            .is_empty())
                    }
                    .boxed()
                })
            }),
            ("line findLatestHeadMarker", |session, id| {
                session.read_on_line(move |line| {
                    async move {
                        Ok(line
                            .find_latest_head_marker(id, None, &context())
                            .await?
                            .is_none())
                    }
                    .boxed()
                })
            }),
        ];
        for (name, read) in reads {
            let Opened {
                storage, session, ..
            } = open(0).await;
            let held = storage.hold();
            let leaked: Arc<Mutex<Option<ConversationId>>> = Arc::default();
            let creating = {
                let leaked = leaked.clone();
                commit(&session, None, move |tx| {
                    async move {
                        *leaked.lock() = Some(
                            tx.create_conversation(ConversationOwnership::Ownerless)
                                .await?
                                .id,
                        );
                        Ok(())
                    }
                    .boxed()
                })
            };
            held.entered().await;
            let id = leaked.lock().unwrap();
            let reading = read(&session, id);
            flush().await;
            held.release();
            creating.await.unwrap();
            let result = reading.await;
            assert!(matches!(result, Ok(true)), "{name}: {result:?}");
            session.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn makes_a_scan_that_cannot_be_keyed_wait_for_every_unpublished_commit() {
        let Opened {
            storage, session, ..
        } = open(0).await;
        let held = storage.hold();
        let creating = commit(&session, None, |tx| {
            async move {
                Ok(tx
                    .create_conversation(ConversationOwnership::Ownerless)
                    .await?
                    .id)
            }
            .boxed()
        });
        held.entered().await;
        let scanning = commit(&session, None, |tx| {
            async move {
                Ok(tx
                    .scan_conversations(ConversationQuery::default(), 10, None)
                    .await?
                    .items
                    .into_iter()
                    .map(|conversation| conversation.id)
                    .collect::<Vec<_>>())
            }
            .boxed()
        });
        let mut scanning = pin!(maybe_done(scanning));
        assert!(!settled(scanning.as_mut()).await);
        held.release();
        scanning.as_mut().await;
        let scanned = scanning.as_mut().take_output().unwrap().unwrap();
        assert!(scanned.contains(&creating.await.unwrap()));
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_a_line_read_after_an_un_awaited_commit_see_it() {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(1).await;
        let id = ids[0];
        let held = storage.hold();
        let leaked: Arc<Mutex<Option<EntryId>>> = Arc::default();
        {
            let leaked = leaked.clone();
            // Not awaited: the job runs whether or not its handle is polled.
            drop(commit(&session, None, move |tx| {
                async move {
                    *leaked.lock() = Some(tx.append_entry(id, EntryDraft::new("note")).await?.id);
                    Ok(())
                }
                .boxed()
            }));
        }
        held.entered().await;
        let reading = {
            let leaked = leaked.clone();
            session.read_on_line(move |storage| {
                async move {
                    let id = leaked.lock().unwrap();
                    storage.entry(id, &context()).await
                }
                .boxed()
            })
        };
        flush().await;
        held.release();
        let entry = reading.await.unwrap();
        assert_eq!(entry.map(|stored| stored.entry.id), *leaked.lock());
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_a_reader_of_a_document_whose_held_changes_an_unpublished_commit_stores_wait_and_store_them_once()
     {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(1).await;
        let id = ids[0];
        bump(&session, id, None).await.unwrap();
        bump(&session, id, Some(DEFERRED)).await.unwrap();
        // The first commit only reads the held document: storing its held changes is its write of it.
        let held = storage.hold();
        let storing = commit(&session, None, move |tx| {
            async move {
                tx.doc(&NOTE, DocArgs::owned(id), None).await?;
                tx.append_entry(id, EntryDraft::new("a")).await?;
                Ok(())
            }
            .boxed()
        });
        held.entered().await;
        let read = Arc::new(AtomicBool::new(false));
        let reading = {
            let read = read.clone();
            commit(&session, None, move |tx| {
                async move {
                    tx.doc(&NOTE, DocArgs::owned(id), None).await?;
                    read.store(true, Ordering::SeqCst);
                    tx.append_entry(id, EntryDraft::new("b")).await?;
                    Ok(())
                }
                .boxed()
            })
        };
        flush().await;
        assert!(!read.load(Ordering::SeqCst));
        held.release();
        storing.await.unwrap();
        reading.await.unwrap();
        let calls = storage.calls();
        let changes: Vec<usize> = calls[calls.len() - 2..]
            .iter()
            .map(|call| {
                call.iter()
                    .flatten()
                    .filter(|write| write_type(write) == "document.change")
                    .count()
            })
            .collect();
        assert_eq!(changes, [1, 0]);
        let record = storage
            .find_document(
                &DocumentAddress {
                    kind: "gc.note".to_owned(),
                    scope: DocumentScope::Conversation {
                        conversation_id: id,
                    },
                    key: None,
                },
                DocumentPoint::Current,
                &context(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            storage
                .document(record.id, DocumentPoint::Current, &context())
                .await
                .unwrap()
                .map(|document| document.deltas_since_base),
            Some(1)
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_a_reader_of_a_document_held_by_a_deferred_commit_behind_a_call_wait_for_it_and_store_it()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        bump(&session, a, None).await.unwrap();
        let held = storage.hold();
        let first = bump(&session, b, None);
        held.entered().await;
        let deferred_commit = commit(&session, Some(DEFERRED), move |tx| {
            async move {
                tx.doc(&NOTE, DocArgs::owned(a), None)
                    .await?
                    .set("n", 5.0)
                    .map_err(error)
            }
            .boxed()
        });
        let reader = bump(&session, a, None);
        flush().await;
        // Nothing is published while the first commit is in flight, the deferred one neither.
        assert_eq!(published.lock().len(), 1);
        held.release();
        first.await.unwrap();
        deferred_commit.await.unwrap();
        assert_eq!(reader.await.unwrap(), 5.0);
        // The reader's own batch stored what the deferred commit held.
        let stored: Vec<StorageWrite> = storage.last_call().into_iter().flatten().collect();
        assert_eq!(
            stored
                .iter()
                .filter(|write| write_type(write) == "document.change")
                .count(),
            1
        );
        session.close(&context()).await.unwrap();
        assert_eq!(notes(&storage, &[a, b]).await, [6.0, 1.0]);
    }
}

mod group_commit_outcomes {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn delivers_a_read_a_commit_without_writes_a_callback_error_and_a_deferred_commit_after_an_earlier_commit()
     {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let (order, handles) = settle_order(vec![
            ("first", unit(first)),
            (
                "read",
                unit(session.read_on_line(|_| async { Ok("read") }.boxed())),
            ),
            (
                "none",
                unit(commit(&session, None, |_| async { Ok("none") }.boxed())),
            ),
            (
                "error",
                commit(&session, None, |_| {
                    async { Err::<(), _>(plain_error("own")) }.boxed()
                }),
            ),
            ("deferred", unit(bump(&session, b, Some(DEFERRED)))),
        ]);
        flush().await;
        assert_eq!(*order.lock(), Vec::<String>::new());
        held.release();
        eventually(|| order.lock().len() == 5).await;
        // A callback's own error affects only its job.
        assert_eq!(
            *order.lock(),
            ["first", "read", "none", "error!", "deferred"]
        );
        for handle in handles {
            handle.await.unwrap();
        }
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_every_outcome_after_a_fatal_failure_sessionfailed_and_keeps_the_earlier_ones() {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(4).await;
        let (a, b, c, d) = (ids[0], ids[1], ids[2], ids[3]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let stored = bump(&session, b, None);
        let refused = append(&session, c, "refuse");
        let after = bump(&session, d, None);
        let read = session.read_on_line(|_| async { Ok("read") }.boxed());
        storage.set_refuse(|writes| has_entry(writes, "refuse"));
        // Every callback has run, so the three are admitted while the first call is in flight.
        flush().await;
        held.release();
        assert_eq!(first.await.unwrap(), 0.0);
        assert_eq!(stored.await.unwrap(), 0.0);
        assert_eq!(message(&refused.await.unwrap_err()), "refused");
        assert_session_failed(&after.await.unwrap_err());
        assert_session_failed(&read.await.unwrap_err());
        assert_closed_failed_with_message(&session, "refused").await;
        // One call stored the first two of the three batches it got; the refused one and the one after it are not
        // stored.
        assert_eq!(storage.last_call().len(), 3);
        assert_eq!(notes(&storage, &[a, b, d]).await, [1.0, 1.0, 0.0]);
    }
}

mod group_commit_failures_per_part {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn publishes_the_parts_received_before_a_call_rejects_then_rejects_them_with_its_error() {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(3).await;
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let second = bump(&session, b, None);
        let third = bump(&session, c, None);
        *storage.reject_call.lock() = Some(storage.call_count());
        flush().await;
        held.release();
        first.await.unwrap();
        assert_eq!(message(&second.await.unwrap_err()), "connection lost");
        assert_eq!(message(&third.await.unwrap_err()), "connection lost");
        // Durable, so published.
        assert_eq!(published.lock().len(), 3);
        assert_closed_failed_with_message(&session, "connection lost").await;
        assert_eq!(notes(&storage, &[a, b, c]).await, [1.0, 1.0, 1.0]);
    }

    #[tokio::test]
    async fn fails_every_job_after_the_first_part_of_a_call_that_rejects_except_its_other_parts_with_their_storage_error()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(1).await;
        let id = ids[0];
        let held = storage.hold();
        let first = append(&session, id, "a");
        held.entered().await;
        // Between the two parts of the failing call, a job without writes.
        let before = append(&session, id, "b");
        let between = commit(&session, None, |_| async { Ok("no write") }.boxed());
        let after = append(&session, id, "d");
        let outcomes =
            tokio::spawn(async move { (first.await, before.await, between.await, after.await) });
        flush().await;
        *storage.reject_call.lock() = Some(storage.call_count());
        held.release();
        let (a, b, n, d) = outcomes.await.unwrap();
        assert!(a.is_ok());
        assert_eq!(message(&b.unwrap_err()), "connection lost");
        assert_session_failed(&n.unwrap_err());
        assert_eq!(message(&d.unwrap_err()), "connection lost");
        // Both parts were received, so they were published before they rejected.
        assert_eq!(storage.last_call().len(), 2);
        assert_eq!(published.lock().len(), 3);
        assert_closed_failed_with_message(&session, "connection lost").await;
    }

    #[tokio::test]
    async fn reports_sessionfailed_with_the_first_error_for_a_call_that_rejects_after_another_failure_failed_the_session()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(1).await;
        let id = ids[0];
        let held = storage.hold();
        let in_flight = append(&session, id, "a");
        held.entered().await;
        // A later job's read fails first, and fails the Session; then the call in flight rejects with another error.
        let first = plain_error("first failure: read");
        *storage.task_failure.lock() = Some((first.clone(), true));
        let reading = commit(&session, None, |tx| {
            async move { tx.task(id_from_number::<TaskId>(999)).await }.boxed()
        });
        flush().await;
        assert!(
            session
                .failure()
                .is_some_and(|failure| failure.ptr_eq(&first))
        );
        *storage.reject_call.lock() = Some(storage.call_count() - 1);
        held.release();
        assert!(reading.await.unwrap_err().ptr_eq(&first));
        let outcome = in_flight.await.unwrap_err();
        let failed = outcome
            .downcast_ref::<SessionFailed>()
            .expect("SessionFailed");
        assert!(failed.cause.ptr_eq(&first));
        // Nothing of the call is published once the Session failed.
        assert_eq!(published.lock().len(), 0);
        assert_closed_failed_with(&session, &first).await;
    }

    /// `rejects every part of a call with its rejection value, ${value} included`.
    async fn rejects_every_part_of_a_call_with_its_rejection_value(value: AbortReason) {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(3).await;
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let parts = [bump(&session, b, None), bump(&session, c, None)];
        flush().await;
        *storage.rejection.lock() = Some(value.clone());
        *storage.reject_call.lock() = Some(storage.call_count());
        held.release();
        first.await.unwrap();
        for part in parts {
            assert!(part.await.unwrap_err().ptr_eq(&value));
        }
        assert_closed_failed_with(&session, &value).await;
    }

    #[tokio::test]
    async fn rejects_every_part_of_a_call_with_its_rejection_value_undefined_included() {
        rejects_every_part_of_a_call_with_its_rejection_value(AbortReason::value(())).await;
    }

    #[tokio::test]
    async fn rejects_every_part_of_a_call_with_its_rejection_value_null_included() {
        rejects_every_part_of_a_call_with_its_rejection_value(AbortReason::value(JsonValue::Null))
            .await;
    }

    /// `rejects a refused part with its refusal, ${value} included, and the parts after it with SessionFailed`.
    async fn rejects_a_refused_part_with_its_refusal(value: AbortReason) {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(3).await;
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let refused = append(&session, b, "refuse");
        let after = bump(&session, c, None);
        flush().await;
        *storage.refusal.lock() = Some(value.clone());
        storage.set_refuse(|writes| has_entry(writes, "refuse"));
        held.release();
        first.await.unwrap();
        assert!(refused.await.unwrap_err().ptr_eq(&value));
        assert_session_failed(&after.await.unwrap_err());
        assert_closed_failed_with(&session, &value).await;
    }

    #[tokio::test]
    async fn rejects_a_refused_part_with_its_refusal_undefined_included_and_the_parts_after_it_with_sessionfailed()
     {
        rejects_a_refused_part_with_its_refusal(AbortReason::value(())).await;
    }

    #[tokio::test]
    async fn rejects_a_refused_part_with_its_refusal_null_included_and_the_parts_after_it_with_sessionfailed()
     {
        rejects_a_refused_part_with_its_refusal(AbortReason::value(JsonValue::Null)).await;
    }

    #[tokio::test]
    async fn leaves_the_parts_after_one_whose_adoption_throws_unpublished_rejected_with_sessionfailed()
     {
        let _restore = RestoreMocks;
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(4).await;
        let (a, b, c, d) = (ids[0], ids[1], ids[2], ids[3]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let before = bump(&session, b, None);
        let failing = bump(&session, c, None);
        let after = bump(&session, d, None);
        let failure = plain_error("adoption failed");
        let mut adoptions = 0;
        {
            let failure = failure.clone();
            spy_adopt(Some(Box::new(move || {
                adoptions += 1;
                if adoptions == 3 {
                    return Err(failure.clone());
                }
                Ok(())
            }) as SpyHook));
        }
        flush().await;
        held.release();
        first.await.unwrap();
        before.await.unwrap();
        assert!(failing.await.unwrap_err().ptr_eq(&failure));
        assert_session_failed(&after.await.unwrap_err());
        assert_eq!(published.lock().len(), 2);
        assert_closed_failed_with(&session, &failure).await;
        // All four are durable: reopening recovers the unpublished one.
        spy_adopt(None);
        assert_eq!(notes(&storage, &[a, b, c, d]).await, [1.0, 1.0, 1.0, 1.0]);
    }
}

mod group_commit_a_publication_that_throws {
    use super::*;
    use pretty_assertions::assert_eq;

    /// `vi.spyOn(Transaction.prototype, "adoptHeld").mockImplementationOnce(() => { throw failure; })`.
    fn fail_next_held_adoption(failure: &AbortReason) {
        let failure = failure.clone();
        let mut once = true;
        spy_adopt_held(Some(Box::new(move || {
            if std::mem::take(&mut once) {
                return Err(failure.clone());
            }
            Ok(())
        })));
    }

    #[tokio::test]
    async fn fails_the_session_for_a_deferred_commit_memory_cannot_adopt_and_still_closes() {
        let _restore = RestoreMocks;
        let Opened {
            session,
            ids,
            published,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        bump(&session, a, None).await.unwrap();
        bump(&session, b, None).await.unwrap();
        published.lock().clear();
        let failure = plain_error("held adoption failed");
        fail_next_held_adoption(&failure);
        let held = bump(&session, a, Some(DEFERRED));
        let after = bump(&session, b, None);
        assert!(held.await.unwrap_err().ptr_eq(&failure));
        assert_session_failed(&after.await.unwrap_err());
        assert_eq!(published.lock().len(), 0);
        assert_closed_failed_with(&session, &failure).await;
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_a_deferred_commit_whose_adoption_throws_alone_and_closes() {
        let _restore = RestoreMocks;
        // Astra's: the only commit is the deferred one, on a storage that runs nothing else.
        let storage = Arc::new(ControlledStorage::new());
        let session = SessionImpl::new(storage.clone(), SessionOptions::default());
        let id = commit(&session, None, |tx| {
            async move {
                let conversation = tx
                    .create_conversation(ConversationOwnership::Ownerless)
                    .await?;
                tx.doc(&NOTE, DocArgs::owned(conversation.id), None).await?;
                Ok(conversation.id)
            }
            .boxed()
        })
        .await
        .unwrap();
        let failure = plain_error("injected held adoption failure");
        fail_next_held_adoption(&failure);
        assert!(
            bump(&session, id, Some(DEFERRED))
                .await
                .unwrap_err()
                .ptr_eq(&failure)
        );
        assert!(
            session
                .failure()
                .is_some_and(|error| error.ptr_eq(&failure))
        );
        session.close(&context()).await.unwrap();
        assert_closed_failed_with(&session, &failure).await;
        let sizes = session.line_sizes();
        assert_eq!(
            (sizes.outstanding, sizes.unpublished, sizes.reads),
            (0, 0, 0)
        );
    }

    #[tokio::test]
    async fn fails_the_session_for_a_throw_in_the_read_caches_write_through_and_leaves_the_later_parts_unpublished()
     {
        let _restore = RestoreMocks;
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(3).await;
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let failing = bump(&session, b, None);
        let after = bump(&session, c, None);
        flush().await;
        let mut writes = 0;
        spy_published(Some(Box::new(move || {
            writes += 1;
            if writes == 2 {
                // `published()` cannot throw: the writer takes this panic as upstream's throw.
                panic!("cache write failed");
            }
        })));
        held.release();
        first.await.unwrap();
        assert_eq!(message(&failing.await.unwrap_err()), "cache write failed");
        assert_session_failed(&after.await.unwrap_err());
        assert_eq!(published.lock().len(), 1);
        assert_closed_failed_with_message(&session, "cache write failed").await;
        session.close(&context()).await.unwrap();
    }
}

mod group_commit_deferred_commits {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn publishes_a_deferred_commit_only_once_the_commit_before_it_is_published() {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        // Only a change of an existing document is held.
        bump(&session, b, None).await.unwrap();
        published.lock().clear();
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let later = bump(&session, b, Some(DEFERRED));
        flush().await;
        assert_eq!(published.lock().len(), 0);
        held.release();
        first.await.unwrap();
        later.await.unwrap();
        assert_eq!(observed_kinds(&published), ["stored", "memory"]);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_publishes_a_deferred_commit_behind_a_commit_that_fails() {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        bump(&session, b, None).await.unwrap();
        published.lock().clear();
        let held = storage.hold();
        let first = append(&session, a, "refuse");
        held.entered().await;
        let later = bump(&session, b, Some(DEFERRED));
        storage.set_refuse(|writes| has_entry(writes, "refuse"));
        held.release();
        assert_eq!(message(&first.await.unwrap_err()), "refused");
        assert_session_failed(&later.await.unwrap_err());
        assert_eq!(published.lock().len(), 0);
    }
}

mod group_commit_publication {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn publishes_the_parts_of_one_call_a_macrotask_apart_what_one_resolves_runs_before_the_next_is_published()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(3).await;
        // The body runs on the Session's core, as upstream's runs on its event loop: the continuation of `second` runs
        // before the next part is published, which holds only for a continuation on the core.
        let on_core = session.clone();
        on_core
            .run_on_core(move || async move {
                let (a, b, c) = (ids[0], ids[1], ids[2]);
                let held = storage.hold();
                let first = bump(&session, a, None);
                held.entered().await;
                let second = shared(bump(&session, b, None));
                let third = bump(&session, c, None);
                let seen_at_second: Arc<Mutex<Option<usize>>> = Arc::default();
                {
                    let second = second.clone();
                    let seen_at_second = seen_at_second.clone();
                    let published = published.clone();
                    spawn_on_core(async move {
                        if second.await.is_ok() {
                            *seen_at_second.lock() = Some(published.lock().len());
                        }
                    });
                }
                flush().await;
                held.release();
                first.await.unwrap();
                second.await.unwrap();
                third.await.unwrap();
                assert_eq!(storage.last_call().len(), 2);
                assert_eq!(*seen_at_second.lock(), Some(2));
                assert_eq!(published.lock().len(), 3);
                session.close(&context()).await.unwrap();
            })
            .await;
    }
}

mod group_commit_the_storage_s_publication_scope {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn publishes_each_commit_inside_the_storage_s_scope_the_next_only_once_one_it_runs_later_ran()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(3).await;
        let (a, b, c) = (ids[0], ids[1], ids[2]);
        let scopes: Arc<Mutex<Vec<String>>> = Arc::default();
        let depth = Arc::new(AtomicUsize::new(0));
        // Runs each publication a macrotask later, inside a scope of its own.
        {
            let scopes = scopes.clone();
            let depth = depth.clone();
            let published = published.clone();
            storage.set_publishing(move |publish, _| {
                let scopes = scopes.clone();
                let depth = depth.clone();
                let published = published.clone();
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    depth.fetch_add(1, Ordering::SeqCst);
                    scopes
                        .lock()
                        .push(format!("open {}", published.lock().len()));
                    publish();
                    scopes
                        .lock()
                        .push(format!("close {}", published.lock().len()));
                    depth.fetch_sub(1, Ordering::SeqCst);
                });
                Ok(())
            });
        }
        let inside: Arc<Mutex<Vec<bool>>> = Arc::default();
        {
            let inside = inside.clone();
            let depth = depth.clone();
            follow_commits(&session, move |_, _| {
                inside.lock().push(depth.load(Ordering::SeqCst) == 1);
            });
        }
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let rest = [bump(&session, b, None), bump(&session, c, None)];
        flush().await;
        inside.lock().clear();
        held.release();
        first.await.unwrap();
        for part in rest {
            part.await.unwrap();
        }
        assert_eq!(*inside.lock(), [true, true, true]);
        assert_eq!(
            *scopes.lock(),
            [
                "open 0", "close 1", "open 1", "close 2", "open 2", "close 3"
            ]
        );
        session.close(&context()).await.unwrap();
    }

    /// `session.report = (error) => { reports.push(error); }`.
    struct Reports(Mutex<Vec<AbortReason>>);

    #[async_trait]
    impl SessionHooks for Reports {
        fn report(&self, error: AbortReason, _info: ReportInfo, _context: Option<&Context>) {
            self.0.lock().push(error);
        }
    }

    #[tokio::test]
    async fn reports_a_scope_that_throws_instead_of_running_the_publication_and_publishes_the_commit()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(1).await;
        let reports = Arc::new(Reports(Mutex::new(Vec::new())));
        let hooks: Arc<dyn SessionHooks> = reports.clone();
        session.set_hooks(Arc::downgrade(&hooks));
        storage.set_publishing(|_, _| Err(plain_error("no scope")));
        assert_eq!(bump(&session, ids[0], None).await.unwrap(), 0.0);
        assert_eq!(published.lock().len(), 1);
        let messages: Vec<String> = reports.0.lock().iter().map(message).collect();
        assert_eq!(messages, ["no scope"]);
        session.close(&context()).await.unwrap();
    }
}

mod group_commit_a_failure_between_two_publications {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn publishes_no_part_of_a_call_after_a_failure_that_a_continuation_of_an_earlier_part_caused()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(1).await;
        // The body runs on the Session's core, as upstream's runs on its event loop: the continuation of `one` runs in
        // the writer's hop before `two` is published, which holds only for a continuation on the core.
        let on_core = session.clone();
        on_core
            .run_on_core(move || async move {
                let id = ids[0];
                let held = storage.hold();
                let lead = append(&session, id, "lead");
                held.entered().await;
                let one = shared(append(&session, id, "one"));
                let two = shared(append(&session, id, "two"));
                // What `one` resolves runs in the hop before `two` is published: a read there fails the Session.
                let read = plain_error("read failed between publications");
                *storage.task_failure.lock() = Some((read.clone(), false));
                let failing = {
                    let one = one.clone();
                    let session = session.clone();
                    spawn_on_core(async move {
                        if one.await.is_ok() {
                            let _ = commit(&session, None, |tx| {
                                async move { tx.task(id_from_number::<TaskId>(999)).await }.boxed()
                            })
                            .await;
                        }
                    })
                };
                flush().await;
                held.release();
                let _ = lead.await;
                let _ = one.clone().await;
                let _ = two.clone().await;
                failing.await.unwrap();
                assert_eq!(entry_kinds(&published), ["lead", "one"]);
                let outcome = two.await.unwrap_err();
                let failed = outcome
                    .downcast_ref::<SessionFailed>()
                    .expect("SessionFailed");
                assert!(failed.cause.ptr_eq(&read));
            })
            .await;
    }

    #[tokio::test]
    async fn publishes_no_part_of_a_call_after_the_session_fails_in_a_continuation_of_an_earlier_part()
     {
        // Sol's: `one`'s continuation fails the Session itself.
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(1).await;
        // The body runs on the Session's core, as upstream's runs on its event loop: the continuation of `one` runs in
        // the writer's hop before `two` is published, which holds only for a continuation on the core.
        let on_core = session.clone();
        on_core
            .run_on_core(move || async move {
                let id = ids[0];
                let held = storage.hold();
                let lead = append(&session, id, "lead");
                held.entered().await;
                let failure = plain_error("failed between publications");
                let one = shared(append(&session, id, "one"));
                {
                    let one = one.clone();
                    let session = session.clone();
                    spawn_on_core(async move {
                        if one.await.is_ok() {
                            session.fail(failure, None, None, None);
                        }
                    });
                }
                let two = shared(append(&session, id, "two"));
                flush().await;
                held.release();
                let _ = lead.await;
                let _ = one.clone().await;
                let _ = two.clone().await;
                assert_eq!(entry_kinds(&published), ["lead", "one"]);
                assert_session_failed(&two.await.unwrap_err());
            })
            .await;
    }

    #[tokio::test]
    async fn checks_the_failure_when_a_storage_s_scope_runs_a_publication_it_deferred_not_when_it_was_asked_to()
     {
        let Opened {
            storage,
            session,
            ids,
            published,
            ..
        } = open(1).await;
        let id = ids[0];
        let failure = plain_error("failed before a deferred publication ran");
        let calls = Arc::new(AtomicUsize::new(0));
        let failing: Arc<OnceLock<Weak<SessionImpl>>> = Arc::default();
        failing.set(Arc::downgrade(&session)).unwrap();
        // The second publication's scope is entered before the failure; it runs the publication only after it.
        storage.set_publishing(move |publish, _| {
            if calls.fetch_add(1, Ordering::SeqCst) + 1 == 2
                && let Some(session) = failing.get().and_then(Weak::upgrade)
            {
                session.fail(failure.clone(), None, None, None);
            }
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                publish();
            });
            Ok(())
        });
        let held = storage.hold();
        let lead = append(&session, id, "lead");
        held.entered().await;
        let one = append(&session, id, "one");
        let one = tokio::spawn(one);
        flush().await;
        held.release();
        let _ = lead.await;
        let one = one.await.unwrap();
        assert_eq!(entry_kinds(&published), ["lead"]);
        assert_session_failed(&one.unwrap_err());
    }
}

mod group_commit_upkeep_through_the_writer {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn stores_held_changes_for_an_unload_after_the_call_in_flight() {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        bump(&session, a, None).await.unwrap();
        bump(&session, b, Some(DEFERRED)).await.unwrap();
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let unloading = session.unload_documents();
        let mut unloading = pin!(maybe_done(unloading));
        assert!(!settled(unloading.as_mut()).await);
        held.release();
        first.await.unwrap();
        unloading.as_mut().await;
        unloading.as_mut().take_output().unwrap().unwrap();
        let last: Vec<&str> = storage
            .last_call()
            .iter()
            .flatten()
            .map(write_type)
            .collect();
        assert_eq!(last, ["document.change"]);
        assert_eq!(note_value(&session, b).await, Some(1.0));
        session.close(&context()).await.unwrap();
        assert_eq!(notes(&storage, &[a, b]).await, [2.0, 1.0]);
    }

    #[tokio::test]
    async fn stores_held_changes_for_a_version_reload_inside_a_callback_after_the_call_in_flight() {
        let note_v2 = note_definition(2, json!({ "n": 0, "migrated": true }), true);
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        bump(&session, a, None).await.unwrap();
        bump(&session, b, None).await.unwrap();
        bump(&session, b, Some(DEFERRED)).await.unwrap();
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let reloading = commit(&session, None, move |tx| {
            async move {
                Ok(tx
                    .doc(&note_v2, DocArgs::owned(b), None)
                    .await?
                    .get("n")
                    .map_err(error)?
                    .and_then(|value| value.as_f64()))
            }
            .boxed()
        });
        let mut reloading = pin!(maybe_done(reloading));
        assert!(!settled(reloading.as_mut()).await);
        held.release();
        first.await.unwrap();
        // The reload found what memory held, stored first.
        reloading.as_mut().await;
        assert_eq!(
            reloading.as_mut().take_output().unwrap().unwrap(),
            Some(2.0)
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stores_held_changes_at_their_deadline_after_the_call_in_flight() {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        bump(&session, a, None).await.unwrap();
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let later = bump(
            &session,
            b,
            Some(CommitOptions {
                persistence: Some(CommitPersistence::Deferred {
                    within_ms: Some(0.0),
                }),
            }),
        );
        flush().await;
        let calls = storage.call_count();
        held.release();
        first.await.unwrap();
        later.await.unwrap();
        eventually(|| storage.call_count() == calls + 1).await;
        let last: Vec<&str> = storage
            .last_call()
            .iter()
            .flatten()
            .map(write_type)
            .collect();
        assert_eq!(last, ["document.create"]);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drains_the_calls_in_flight_and_stores_held_changes_when_it_closes() {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let later = bump(&session, b, Some(DEFERRED));
        flush().await;
        let closing = session.close(&context());
        held.release();
        first.await.unwrap();
        later.await.unwrap();
        closing.await.unwrap();
        assert!(matches!(session.closed_future().await, SessionEnd::Closed));
        assert_eq!(notes(&storage, &[a, b]).await, [1.0, 1.0]);
    }
}

mod group_commit_backpressure_and_bounds {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn starts_no_job_past_256_without_a_delivered_outcome_and_returns_its_line_state_to_zero_when_idle()
     {
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(2).await;
        let (a, b) = (ids[0], ids[1]);
        let held = storage.hold();
        let first = bump(&session, a, None);
        held.entered().await;
        let ran = Arc::new(AtomicUsize::new(0));
        let mut appends = Vec::new();
        for _ in 0..300 {
            let ran = ran.clone();
            appends.push(commit(&session, None, move |tx| {
                async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    tx.append_entry(b, EntryDraft::new("note")).await?;
                    Ok(())
                }
                .boxed()
            }));
        }
        eventually(|| ran.load(Ordering::SeqCst) == 255).await;
        flush().await;
        assert_eq!(ran.load(Ordering::SeqCst), 255);
        assert_eq!(session.line_sizes().outstanding, 256);
        held.release();
        first.await.unwrap();
        for append in appends {
            append.await.unwrap();
        }
        assert_eq!(ran.load(Ordering::SeqCst), 300);
        let sizes = session.line_sizes();
        assert_eq!(
            (sizes.outstanding, sizes.unpublished, sizes.reads),
            (0, 0, 0)
        );
        session.close(&context()).await.unwrap();
    }
}

mod group_commit_randomized_interleavings {
    use super::*;
    use pretty_assertions::assert_eq;

    /// A small deterministic generator, so a failing seed reproduces; in `f64`, as JavaScript computes it.
    fn random(seed: f64) -> impl FnMut() -> f64 + Send + Sync {
        let mut state = seed;
        move || {
            state = (state * 1_103_515_245.0 + 12_345.0) % 2_147_483_648.0;
            state / 2_147_483_648.0
        }
    }

    /// `stores, publishes, and reads only what an order of the commits implies (seed ${seed})`.
    async fn stores_publishes_and_reads_only_what_an_order_of_the_commits_implies(seed: u32) {
        let next = Arc::new(Mutex::new(random(f64::from(seed))));
        let next = move || (next.lock())();
        let Opened {
            storage,
            session,
            ids,
            ..
        } = open(4).await;
        let log = ids[0];
        {
            let next = next.clone();
            *storage.latency.lock() = Some(Box::new(move || (next() * 3.0).floor() as u64));
        }
        let refuse_at: i64 = if seed.is_multiple_of(2) {
            (next() * 60.0).floor() as i64
        } else {
            -1
        };
        storage.set_refuse(move |writes| {
            writes.iter().any(|write| {
                matches!(write, StorageWrite::Entry { value }
                    if value.data.as_ref().and_then(|data| data.get("index")).and_then(JsonValue::as_i64)
                        == Some(refuse_at))
            })
        });
        // Per commit, in line order: the notes it increments and the values it read.
        let mut plans: Vec<Vec<ConversationId>> = Vec::new();
        let reads: Arc<Mutex<Vec<Option<Vec<f64>>>>> = Arc::new(Mutex::new(vec![None; 60]));
        let mut outcomes = Vec::new();
        for index in 0..60usize {
            let touched: Vec<ConversationId> =
                ids.iter().copied().filter(|_| next() < 0.4).collect();
            plans.push(touched.clone());
            let reads = reads.clone();
            let outcome = shared(commit(&session, None, move |tx| {
                async move {
                    let mut values = Vec::new();
                    for id in touched {
                        values.push(increment(&tx.doc(&NOTE, DocArgs::owned(id), None).await?)?);
                    }
                    reads.lock()[index] = Some(values);
                    let mut draft = EntryDraft::new("log");
                    draft.data = Some(json!({ "index": index }));
                    tx.append_entry(log, draft).await?;
                    Ok(())
                }
                .boxed()
            }));
            outcomes.push(outcome.clone());
            let pause = next();
            if pause < 0.3 {
                let _ = outcome.await;
            } else if pause < 0.5 {
                flush().await;
            }
        }
        let mut results = Vec::new();
        for outcome in outcomes {
            results.push(outcome.await);
        }
        if refuse_at >= 0 {
            session.closed_future().await;
        } else {
            session.close(&context()).await.unwrap();
        }
        // Outcomes match storage: a commit resolved exactly when its log entry is stored.
        storage.reopen();
        let reopened = SessionImpl::new(storage.clone(), SessionOptions::default());
        let entries = commit(&reopened, None, move |tx| {
            async move { tx.scan_entries(EntryQuery::new(log), 1_000, None).await }.boxed()
        })
        .await
        .unwrap();
        let logged: HashSet<i64> = entries
            .items
            .iter()
            .filter_map(|entry| entry.data.as_ref()?.get("index")?.as_i64())
            .collect();
        let stored: Vec<bool> = results.iter().map(Result::is_ok).collect();
        for (index, ok) in stored.iter().enumerate() {
            assert_eq!(logged.contains(&(index as i64)), *ok, "commit {index}");
        }
        // Each callback read every earlier stored increment of what it touched, and nothing else.
        for (index, values) in reads.lock().iter().enumerate() {
            let Some(values) = values else {
                continue;
            };
            for (position, id) in plans[index].iter().enumerate() {
                let expected = plans[..index]
                    .iter()
                    .enumerate()
                    .filter(|(earlier, touched)| stored[*earlier] && touched.contains(id))
                    .count();
                assert_eq!(
                    values[position], expected as f64,
                    "commit {index} read of {id:?}"
                );
            }
        }
        // Storage equals the stored commits replayed in order.
        for id in &ids {
            let increments = plans
                .iter()
                .enumerate()
                .filter(|(index, touched)| stored[*index] && touched.contains(id))
                .count();
            assert_eq!(
                note_value(&reopened, *id).await.unwrap_or(0.0),
                increments as f64
            );
        }
        let sizes = session.line_sizes();
        assert_eq!(
            (sizes.outstanding, sizes.unpublished, sizes.reads),
            (0, 0, 0)
        );
        reopened.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stores_publishes_and_reads_only_what_an_order_of_the_commits_implies_seed_1() {
        stores_publishes_and_reads_only_what_an_order_of_the_commits_implies(1).await;
    }

    #[tokio::test]
    async fn stores_publishes_and_reads_only_what_an_order_of_the_commits_implies_seed_7() {
        stores_publishes_and_reads_only_what_an_order_of_the_commits_implies(7).await;
    }

    #[tokio::test]
    async fn stores_publishes_and_reads_only_what_an_order_of_the_commits_implies_seed_42() {
        stores_publishes_and_reads_only_what_an_order_of_the_commits_implies(42).await;
    }

    #[tokio::test]
    async fn stores_publishes_and_reads_only_what_an_order_of_the_commits_implies_seed_1234() {
        stores_publishes_and_reads_only_what_an_order_of_the_commits_implies(1_234).await;
    }

    #[tokio::test]
    async fn stores_publishes_and_reads_only_what_an_order_of_the_commits_implies_seed_99991() {
        stores_publishes_and_reads_only_what_an_order_of_the_commits_implies(99_991).await;
    }
}
