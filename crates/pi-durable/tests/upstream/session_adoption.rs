//! Port of packages/durable/test/session-adoption.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `FaultyStorage extends ControlledStorage` wraps a [`ControlledStorage`] and implements [`Storage`] by delegation.
//! - `vi.spyOn(Transaction.prototype, "adopt" | "discard")` is `spy_adopt` and `spy_discard` (pi-durable
//!   transaction.rs), set per thread and cleared when the test ends (each test binds the `RestoreMocks` guard
//!   `open()` returns).
//! - `vi.spyOn(storage, "commit").mockRejectedValueOnce(...)` on a `MemoryStorage` is a `FaultyStorage` whose next
//!   commit rejects before it reaches its storage (`Fault::RejectCommit`).
//! - Drafts are Chord's explicit draft handles (`count++` is `draft.set("count", count + 1)`).
//! - Errors compare as vitest's `toEqual` compares them, by message; `rejects.toBe(failure)` is `AbortReason::ptr_eq`.
//! - "publishes a JSONL commit once the storage reclaimed its sidecar and resolved" needs JSONL storage, which comes in
//!   phase 7; the case is ignored until then.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use async_trait::async_trait;
use chord::context::Context;
use chord::delta::Json;
use chord::json::{JsonValue, TypeError};
use chord::watch::WatchEnd;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::session::session::{ObservedCommit, SessionImpl, SessionOptions};
use pi_durable::session::transaction::{SpyHook, Transaction, spy_adopt, spy_discard};
use pi_durable::types::{
    CommitChange, CommitObserver, CommitOptions, CommitPersistence, CommitPublication,
    CommitResult, CommonDocDefinition, ConversationId, ConversationQuery, ConversationRecord,
    Cursor, DocArgs, DocDefinition, DocumentAddress, DocumentCommitChange, DocumentFork,
    DocumentHistory, DocumentId, DocumentPoint, DocumentQuery, DocumentReader, DocumentRecord,
    DocumentSemantics, EntryId, EntryQuery, EntryRecord, HeadMarker, JsonObject, Page, Seq,
    Session, SessionEnd, Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId,
    SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{
    ControlledStorage, change, context, create_conversation, document_values, message, plain_error,
};

fn common(kind: &str) -> CommonDocDefinition {
    CommonDocDefinition {
        kind: kind.to_owned(),
        version: 1,
        migrate: None,
        checkpoint_when: Arc::new(|_, _, _| Ok(false)),
    }
}

/// `{ count: number }`, Session-scoped.
static COUNTER_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define_doc(DocDefinition::<JsonObject> {
        common: common("adoption.counter"),
        semantics: DocumentSemantics::Session,
        initial: Arc::new(|| Ok(Json::from(json!({ "count": 0 })))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
});

/// A latest, initial-fork conversation document, the kind a deferred commit may hold.
static NOTE_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define_doc(DocDefinition::<JsonObject> {
        common: common("adoption.note"),
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(|| Ok(Json::from(json!({})))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
});

/// How the next commit misbehaves.
#[derive(Clone)]
enum Fault {
    RejectAfterAdopt,
    SkipAdopt,
    /// `vi.spyOn(storage, "commit").mockRejectedValueOnce(error)`: rejects before anything is stored.
    RejectCommit(AbortReason),
}

/// Controlled storage that records `adopt` and its own resolution in `order`; its next commit misbehaves as `fault`
/// says.
#[derive(Default)]
struct FaultyStorage {
    controlled: ControlledStorage,
    fault: Mutex<Option<Fault>>,
    order: Mutex<Vec<String>>,
}

impl FaultyStorage {
    fn set_fault(&self, fault: Fault) {
        *self.fault.lock() = Some(fault);
    }

    fn push(&self, event: impl Into<String>) {
        self.order.lock().push(event.into());
    }

    fn order(&self) -> Vec<String> {
        self.order.lock().clone()
    }

    fn adopting(&self) -> bool {
        self.controlled.adopting.load(Ordering::SeqCst)
    }

    fn reopen(&self) -> &Self {
        self.controlled.reopen();
        self
    }
}

#[async_trait]
impl Storage for FaultyStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let fault = self.fault.lock().take();
        match fault {
            Some(Fault::SkipAdopt) => {
                return self
                    .controlled
                    .commit(batches, &mut |_, _| {}, commit_context)
                    .await;
            }
            Some(Fault::RejectCommit(error)) => return Err(error),
            _ => {}
        }
        let order = &self.order;
        let result = self
            .controlled
            .commit(
                batches,
                &mut |index, committed| {
                    order.lock().push("adopt".to_owned());
                    receive(index, committed);
                    order.lock().push("adopted".to_owned());
                },
                commit_context,
            )
            .await;
        self.push("resolve");
        if matches!(fault, Some(Fault::RejectAfterAdopt)) {
            return Err(plain_error("reclaim failed"));
        }
        result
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

    async fn close(&self, call_context: &Context) -> Result<(), AbortReason> {
        self.controlled.close(call_context).await
    }
}

/// `afterEach(() => vi.restoreAllMocks())`: clears this thread's spies when the test ends.
struct RestoreMocks;

impl Drop for RestoreMocks {
    fn drop(&mut self) {
        spy_adopt(None);
        spy_discard(None);
    }
}

struct Opened {
    storage: Arc<FaultyStorage>,
    session: Arc<SessionImpl>,
    _restore: RestoreMocks,
}

fn open() -> Opened {
    let storage = Arc::new(FaultyStorage::default());
    let session = SessionImpl::new(storage.clone(), SessionOptions::default());
    Opened {
        storage,
        session,
        _restore: RestoreMocks,
    }
}

fn type_error(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

/// A commit whose callback gets the concrete transaction, with `options`.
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

/// `(await tx.doc(CounterDoc)).count++`.
fn bump(session: &SessionImpl) -> BoxFuture<'static, Result<(), AbortReason>> {
    commit(session, None, |tx| {
        async move {
            let draft = tx.doc(&COUNTER_DOC, DocArgs::session(), None).await?;
            let count = draft
                .get("count")
                .map_err(type_error)?
                .and_then(|value| value.as_f64())
                .unwrap_or(0.0);
            draft.set("count", count + 1.0).map_err(type_error)
        }
        .boxed()
    })
}

async fn counter(session: &SessionImpl) -> JsonValue {
    session
        .snapshot(&COUNTER_DOC, DocArgs::session(), &context())
        .await
        .unwrap()
        .expect("the counter exists")
        .to_value()
}

/// `await tx.doc(NoteDoc, conversationId)`.
async fn create_note(session: &SessionImpl, conversation_id: ConversationId) {
    commit(session, None, move |tx| {
        async move {
            tx.doc(&NOTE_DOC, DocArgs::owned(conversation_id), None)
                .await?;
            Ok(())
        }
        .boxed()
    })
    .await
    .unwrap();
}

/// `(await tx.doc(NoteDoc, conversationId))[key] = value`, with `options`.
fn set_note(
    session: &SessionImpl,
    conversation_id: ConversationId,
    key: &'static str,
    value: f64,
    options: Option<CommitOptions>,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    commit(session, options, move |tx| {
        async move {
            tx.doc(&NOTE_DOC, DocArgs::owned(conversation_id), None)
                .await?
                .set(key, value)
                .map_err(type_error)
        }
        .boxed()
    })
}

fn deferred_forever() -> Option<CommitOptions> {
    Some(CommitOptions {
        persistence: Some(CommitPersistence::Deferred {
            within_ms: Some(f64::INFINITY),
        }),
    })
}

/// A Session follower that runs `listener` and never throws.
fn follow(session: &SessionImpl, listener: impl Fn(&ObservedCommit) + Send + Sync + 'static) {
    session
        .follow_commits(Arc::new(move |publication, _| {
            listener(publication);
            Ok(())
        }))
        .unwrap();
}

/// A host commit observer from a closure; `end` does nothing.
struct Host<A>(A);

impl<A> CommitObserver for Host<A>
where
    A: Fn(&CommitPublication) + Send + Sync,
{
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        (self.0)(publication);
        Ok(None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

fn host(advance: impl Fn(&CommitPublication) + Send + Sync + 'static) -> Arc<dyn CommitObserver> {
    Arc::new(Host(advance))
}

/// The ops of each document value an observed commit changed.
fn observed_ops(publication: &ObservedCommit) -> JsonValue {
    let changes: Vec<DocumentCommitChange> = match publication {
        ObservedCommit::Stored { changes, .. } => changes
            .iter()
            .filter_map(|change| match change {
                CommitChange::Document(document @ DocumentCommitChange::Change { .. }) => {
                    Some(document.clone())
                }
                _ => None,
            })
            .collect(),
        ObservedCommit::Memory { changes } => changes
            .iter()
            .filter(|change| matches!(change, DocumentCommitChange::Change { .. }))
            .cloned()
            .collect(),
    };
    changes_ops(&changes)
}

fn changes_ops(changes: &[DocumentCommitChange]) -> JsonValue {
    JsonValue::Array(
        changes
            .iter()
            .map(|change| match change {
                DocumentCommitChange::Change { ops, .. } => serde_json::to_value(&ops[..]).unwrap(),
                _ => unreachable!("document values are changes"),
            })
            .collect(),
    )
}

/// The end of a failed Session.
fn failed_error(end: SessionEnd) -> AbortReason {
    match end {
        SessionEnd::Failed { error } => error,
        SessionEnd::Closed => panic!("expected a failed Session"),
    }
}

mod session_adoption_after_storage_stored_a_commit {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn takes_the_durability_receipt_inside_the_commit_and_adopts_once_storage_resolved() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        let adopt = Arc::new(AtomicUsize::new(0));
        {
            let adopt = adopt.clone();
            spy_adopt(Some(Box::new(move || {
                adopt.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }) as SpyHook));
        }
        bump(&session).await.unwrap();
        assert_eq!(storage.order(), ["adopt", "adopted", "resolve"]);
        assert_eq!(adopt.load(Ordering::SeqCst), 1);
        assert_eq!(counter(&session).await, json!({ "count": 1 }));
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_the_session_without_discarding_when_storage_rejects_after_adoption() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        bump(&session).await.unwrap();
        let discard = Arc::new(AtomicUsize::new(0));
        {
            let discard = discard.clone();
            spy_discard(Some(Box::new(move || {
                discard.fetch_add(1, Ordering::SeqCst);
            })));
        }
        storage.set_fault(Fault::RejectAfterAdopt);
        let error = bump(&session).await.unwrap_err();
        assert!(message(&error).contains("reclaim failed"));
        assert_eq!(discard.load(Ordering::SeqCst), 0);
        assert_eq!(
            message(&failed_error(session.closed().await)),
            "reclaim failed"
        );
    }

    #[tokio::test]
    async fn discards_the_staged_changes_when_storage_rejects_before_adoption() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        bump(&session).await.unwrap();
        let discard = Arc::new(AtomicUsize::new(0));
        {
            let discard = discard.clone();
            spy_discard(Some(Box::new(move || {
                discard.fetch_add(1, Ordering::SeqCst);
            })));
        }
        storage.set_fault(Fault::RejectCommit(plain_error("disk full")));
        let error = bump(&session).await.unwrap_err();
        assert!(message(&error).contains("disk full"));
        assert_eq!(discard.load(Ordering::SeqCst), 1);
        failed_error(session.closed().await);
    }

    #[tokio::test]
    async fn fails_the_session_with_its_own_adoption_error_which_never_reaches_storage() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        bump(&session).await.unwrap();
        let failure = plain_error("adoption failed");
        {
            let failure = failure.clone();
            let mut once = Some(failure);
            spy_adopt(Some(Box::new(move || match once.take() {
                Some(failure) => Err(failure),
                None => Ok(()),
            }) as SpyHook));
        }
        let error = bump(&session).await.unwrap_err();
        assert!(error.ptr_eq(&failure));
        // Storage saw a normal adoption and resolved.
        let order = storage.order();
        assert_eq!(order[order.len() - 3..], ["adopt", "adopted", "resolve"]);
        let closed = failed_error(session.closed().await);
        assert_eq!(message(&closed), "adoption failed");
        assert!(closed.ptr_eq(&failure));
    }

    #[tokio::test]
    async fn fails_the_session_when_storage_resolves_without_adopting() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        storage.set_fault(Fault::SkipAdopt);
        let error = bump(&session).await.unwrap_err();
        assert!(message(&error).contains("without adopting"), "{error:?}");
        failed_error(session.closed().await);
    }
}

mod publication_after_storage {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn runs_its_own_observers_once_storage_resolved_and_host_listeners_one_microtask_later() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        {
            let storage = storage.clone();
            follow(&session, move |_| {
                storage.push(format!("observed adopting={}", storage.adopting()));
            });
        }
        {
            let storage = storage.clone();
            session.observe_commits(host(move |_| {
                storage.push(format!("host adopting={}", storage.adopting()));
            }));
        }
        bump(&session).await.unwrap();
        assert_eq!(
            storage.order(),
            [
                "adopt",
                "adopted",
                "resolve",
                "observed adopting=false",
                "host adopting=false"
            ]
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn calls_the_host_listeners_registered_when_its_dispatch_runs_and_none_for_a_commit_published_without_one()
     {
        let Opened {
            session, _restore, ..
        } = open();
        let calls: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        let removed = {
            let calls = calls.clone();
            session.observe_commits(host(move |_| calls.lock().push("removed")))
        };
        {
            let calls = calls.clone();
            session.observe_commits(host(move |_| calls.lock().push("kept")));
        }
        // During the publication, after the dispatch was queued.
        {
            let changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let weak: Weak<SessionImpl> = Arc::downgrade(&session);
            let calls = calls.clone();
            follow(&session, move |_| {
                if changed.swap(true, Ordering::SeqCst) {
                    return;
                }
                removed.detach();
                let calls = calls.clone();
                weak.upgrade()
                    .unwrap()
                    .observe_commits(host(move |_| calls.lock().push("added")));
            });
        }
        bump(&session).await.unwrap();
        assert_eq!(*calls.lock(), ["kept", "added"]);
        // A Session with no host listener at the publication queues no dispatch, so one added during it misses it.
        let bare = open();
        let late: Arc<Mutex<Vec<Seq>>> = Arc::default();
        {
            let added = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let weak: Weak<SessionImpl> = Arc::downgrade(&bare.session);
            let late = late.clone();
            follow(&bare.session, move |_| {
                if added.swap(true, Ordering::SeqCst) {
                    return;
                }
                let late = late.clone();
                weak.upgrade()
                    .unwrap()
                    .observe_commits(host(move |publication| late.lock().push(publication.seq)));
            });
        }
        bump(&bare.session).await.unwrap();
        assert!(late.lock().is_empty());
        bump(&bare.session).await.unwrap();
        assert_eq!(late.lock().len(), 1);
        session.close(&context()).await.unwrap();
        bare.session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_the_session_after_storage_returned_for_a_throw_of_its_own_observers_the_others_and_hosts_got_the_commit()
     {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        let bug = plain_error("observer bug");
        {
            let (storage, bug) = (storage.clone(), bug.clone());
            session
                .follow_commits(Arc::new(move |_, _| {
                    storage.push("observed");
                    Err(bug.clone())
                }))
                .unwrap();
        }
        {
            let storage = storage.clone();
            follow(&session, move |_| storage.push("observed after"));
        }
        {
            let storage = storage.clone();
            let weak: Weak<SessionImpl> = Arc::downgrade(&session);
            session.observe_commits(host(move |_| {
                let failed = weak.upgrade().unwrap().failure().is_some();
                storage.push(format!("host failed={failed}"));
            }));
        }
        {
            let storage = storage.clone();
            session.subscribe_close(Box::new(move || {
                storage.push("close");
                Ok(())
            }));
        }
        bump(&session).await.unwrap();
        // Published once Storage resolved; the Session failed only after the hosts got the commit.
        assert_eq!(
            storage.order(),
            [
                "adopt",
                "adopted",
                "resolve",
                "observed",
                "observed after",
                "host failed=false",
                "close",
            ]
        );
        let closed = failed_error(session.closed().await);
        assert_eq!(message(&closed), "observer bug");
        storage.reopen();
        let reopened = SessionImpl::new(storage.clone(), SessionOptions::default());
        assert_eq!(counter(&reopened).await, json!({ "count": 1 }));
        reopened.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn publishes_a_commit_that_storage_rejects_after_adopting_it_then_fails_the_session() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        bump(&session).await.unwrap();
        let stored: Arc<Mutex<Vec<Seq>>> = Arc::default();
        {
            let storage = storage.clone();
            follow(&session, move |_| storage.push("observed"));
        }
        {
            let (storage, stored) = (storage.clone(), stored.clone());
            session.observe_commits(host(move |publication| {
                storage.push("host");
                stored.lock().push(publication.seq);
            }));
        }
        storage.order.lock().clear();
        storage.set_fault(Fault::RejectAfterAdopt);
        let error = bump(&session).await.unwrap_err();
        assert!(message(&error).contains("reclaim failed"));
        assert_eq!(
            storage.order(),
            ["adopt", "adopted", "resolve", "observed", "host"]
        );
        assert_eq!(stored.lock().len(), 1);
        failed_error(session.closed().await);
        storage.reopen();
        let reopened = SessionImpl::new(storage.clone(), SessionOptions::default());
        assert_eq!(counter(&reopened).await, json!({ "count": 2 }));
        reopened.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_what_host_listeners_get_exactly_what_was_stored_held_changes_included() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        let conversation_id = create_conversation(&session).await;
        create_note(&session, conversation_id).await;
        let observed: Arc<Mutex<Vec<ObservedCommit>>> = Arc::default();
        let stored: Arc<Mutex<Vec<CommitPublication>>> = Arc::default();
        {
            let (storage, observed) = (storage.clone(), observed.clone());
            follow(&session, move |publication| {
                storage.push("observed");
                observed.lock().push(publication.clone());
            });
        }
        {
            let (storage, stored) = (storage.clone(), stored.clone());
            session.observe_commits(host(move |publication| {
                storage.push("host");
                stored.lock().push(publication.clone());
            }));
        }
        storage.order.lock().clear();
        set_note(&session, conversation_id, "a", 1.0, deferred_forever())
            .await
            .unwrap();
        // Held in memory: observed at once, nothing stored.
        assert_eq!(storage.order(), ["observed"]);
        set_note(&session, conversation_id, "b", 2.0, None)
            .await
            .unwrap();
        assert_eq!(
            storage.order(),
            [
                "observed", "adopt", "adopted", "resolve", "observed", "host"
            ]
        );
        let observed = observed.lock().clone();
        let stored = stored.lock().clone();
        assert_eq!(observed_ops(&observed[1]), json!([[["s", ["b"], 2]]]));
        assert_eq!(stored.len(), 1);
        assert_eq!(
            changes_ops(&document_values(&stored[0])),
            json!([[["s", ["a"], 1], ["s", ["b"], 2]]])
        );
        match &observed[1] {
            ObservedCommit::Stored { seq, .. } => assert_eq!(stored[0].seq, *seq),
            ObservedCommit::Memory { .. } => panic!("expected a stored commit"),
        }
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn publishes_a_store_of_held_changes_to_host_listeners_once_storage_resolved() {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        let conversation_id = create_conversation(&session).await;
        create_note(&session, conversation_id).await;
        {
            let storage = storage.clone();
            session.observe_commits(host(move |_| {
                storage.push(format!("host adopting={}", storage.adopting()));
            }));
        }
        set_note(&session, conversation_id, "a", 1.0, deferred_forever())
            .await
            .unwrap();
        storage.order.lock().clear();
        session.unload_documents().await.unwrap();
        assert_eq!(
            storage.order(),
            ["adopt", "adopted", "resolve", "host adopting=false"]
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "phase 7: JSONL storage (storage/jsonl/); the app opens only SQLite storage (server/src/agent.ts, openNodeSqliteStorage)"]
    async fn publishes_a_jsonl_commit_once_the_storage_reclaimed_its_sidecar_and_resolved() {
        // Upstream: a Session over `JsonlStorage.open(directory, env)`, whose Node environment logs each sidecar rename.
        // A document whose `checkpointWhen` is `count === 2` makes JSONL rewrite its sidecar after adopting the second
        // commit; a host observer attached after the first commit pushes "host", and the order after the second commit
        // resolves is `[rename doc-<n>.jsonl, "host", "resolved"]`.
    }

    #[tokio::test]
    async fn publishes_a_store_of_held_changes_that_storage_rejects_after_adopting_it_then_fails_the_session()
     {
        let Opened {
            storage,
            session,
            _restore,
        } = open();
        let conversation_id = create_conversation(&session).await;
        create_note(&session, conversation_id).await;
        let stored: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let stored = stored.clone();
            session.observe_commits(host(move |publication| {
                stored
                    .lock()
                    .push(changes_ops(&document_values(publication)));
            }));
        }
        set_note(&session, conversation_id, "a", 1.0, deferred_forever())
            .await
            .unwrap();
        storage.order.lock().clear();
        storage.set_fault(Fault::RejectAfterAdopt);
        let error = session.unload_documents().await.unwrap_err();
        assert!(message(&error).contains("reclaim failed"));
        assert_eq!(storage.order(), ["adopt", "adopted", "resolve"]);
        assert_eq!(*stored.lock(), [json!([[["s", ["a"], 1]]])]);
        assert_eq!(
            message(&failed_error(session.closed().await)),
            "reclaim failed"
        );
    }
}
