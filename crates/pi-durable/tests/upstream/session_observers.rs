//! Port of packages/durable/test/session-observers.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `ReportingSession extends SessionImpl` is a plain Session whose `SessionHooks::report` keeps the reports.
//! - Drafts are Chord's explicit draft handles (`count += by` is `draft.set("count", count + by)`). Identity (`toBe`)
//!   of values is `Json::same`.
//! - Errors compare as vitest's `toEqual` compares them: by kind and message. Where upstream checks that two errors are
//!   distinct objects (`not.toBe`), the case uses `AbortReason::ptr_eq`.
//! - An `Observer`'s `advance` is synchronous and returns its throw as `Err`; there are no thenables. "observeDoc
//!   throwing asynchronously" ports the observable outcome: an observer whose call fails is called once, reported,
//!   detached and ended `listener_error`, also across a flush.
//! - The garbage collection cases (`--expose-gc`, `WeakRef`) hold `Weak` references to the `Arc`s upstream holds
//!   `WeakRef`s to: the observer, and the object of the document's last value. `collect()` yields to the runtime so
//!   spawned work that holds them finishes.
//! - `undefined as ConversationId` is `DocArgs` with no owner; its rejection is the `TypeError` resolving the address
//!   gives.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use async_trait::async_trait;
use chord::context::{Context, with_abort_signal};
use chord::delta::Json;
use chord::json::{JsonValue, TypeError};
use chord::watch::{WatchCall, WatchEnd};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::MemoryStorage;
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::session::session::{SessionHooks, SessionImpl, SessionOptions};
use pi_durable::session::transaction::Transaction;
use pi_durable::types::{
    CommitObserver, CommitOptions, CommitPersistence, CommitPublication, CommonDocDefinition,
    DocArgs, DocDefinition, DocumentFork, DocumentHistory, DocumentObserver, DocumentReader,
    JsonObject, Observation, Observer, ReportInfo, Session,
};
use pi_js::AbortReason;
use pi_js::abort::AbortController;
use serde_json::json;

use crate::session_support::{
    ControlledStorage, change, context, create_conversation, flush, message, plain_error,
};

fn counter(kind: &str, semantics: pi_durable::types::DocumentSemantics) -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common: CommonDocDefinition {
            kind: kind.to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics,
        initial: Arc::new(|| Ok(Json::from(json!({ "count": 0 })))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

/// `type Counter = { count: number }`, Session-scoped.
static SESSION_COUNTER: LazyLock<AnyDocToken> = LazyLock::new(|| {
    counter(
        "observe.session-counter",
        pi_durable::types::DocumentSemantics::Session,
    )
});

/// A latest, initial-fork conversation document, the kind a deferred commit may hold.
static CONVERSATION_COUNTER: LazyLock<AnyDocToken> = LazyLock::new(|| {
    counter(
        "observe.conversation-counter",
        pi_durable::types::DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
    )
});

/// `ReportingSession`: the reports a plain Session drops.
#[derive(Default)]
struct Reports(Mutex<Vec<(AbortReason, ReportInfo)>>);

#[async_trait]
impl SessionHooks for Reports {
    fn report(&self, error: AbortReason, info: ReportInfo, _context: Option<&Context>) {
        self.0.lock().push((error, info));
    }
}

impl Reports {
    /// The reports as `{ error, info }`, errors by message.
    fn json(&self) -> JsonValue {
        JsonValue::Array(
            self.0
                .lock()
                .iter()
                .map(|(error, info)| {
                    json!({ "error": message(error), "info": serde_json::to_value(info).unwrap() })
                })
                .collect(),
        )
    }
}

/// An end as vitest's `toEqual` sees it: its kind, and its error's message.
fn end_json(end: &WatchEnd) -> JsonValue {
    match end {
        WatchEnd::ListenerError { error } | WatchEnd::Failed { error } => {
            json!({ "kind": end.kind(), "error": message(error) })
        }
        _ => json!({ "kind": end.kind() }),
    }
}

/// A recorded observer call.
#[derive(Clone)]
enum Call {
    Advance {
        call: WatchCall<JsonObject>,
        adopting: bool,
    },
    End(WatchEnd),
}

impl Call {
    fn json(&self) -> JsonValue {
        match self {
            Call::Advance { call, adopting } => {
                json!({ "advance": serde_json::to_value(call).unwrap(), "adopting": adopting })
            }
            Call::End(end) => json!({ "end": end_json(end) }),
        }
    }
}

type Calls = Arc<Mutex<Vec<Call>>>;

fn calls_json(calls: &Calls) -> JsonValue {
    JsonValue::Array(calls.lock().iter().map(Call::json).collect())
}

/// An observer that records each call, and whether it ran inside the storage's `adopt`.
struct Recorder {
    calls: Calls,
    storage: Arc<ControlledStorage>,
}

impl Observer<JsonObject> for Recorder {
    fn advance(
        &self,
        call: WatchCall<JsonObject>,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        let adopting = self.storage.adopting.load(Ordering::SeqCst);
        self.calls.lock().push(Call::Advance { call, adopting });
        Ok(None)
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        self.calls.lock().push(Call::End(end));
        Ok(())
    }
}

fn recorder(storage: &Arc<ControlledStorage>) -> (Calls, Arc<dyn Observer<JsonObject>>) {
    let calls: Calls = Arc::default();
    let observer = Arc::new(Recorder {
        calls: calls.clone(),
        storage: storage.clone(),
    });
    (calls, observer)
}

/// An observer from two closures.
struct FnObserver<A, E> {
    advance: A,
    end: E,
}

impl<A, E> Observer<JsonObject> for FnObserver<A, E>
where
    A: Fn(WatchCall<JsonObject>) -> Result<(), AbortReason> + Send + Sync,
    E: Fn(WatchEnd) + Send + Sync,
{
    fn advance(
        &self,
        call: WatchCall<JsonObject>,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        (self.advance)(call).map(|()| None)
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        (self.end)(end);
        Ok(())
    }
}

fn observer(
    advance: impl Fn(WatchCall<JsonObject>) -> Result<(), AbortReason> + Send + Sync + 'static,
    end: impl Fn(WatchEnd) + Send + Sync + 'static,
) -> Arc<dyn Observer<JsonObject>> {
    Arc::new(FnObserver { advance, end })
}

struct Opened {
    storage: Arc<ControlledStorage>,
    session: Arc<SessionImpl>,
    reports: Arc<Reports>,
}

fn open() -> Opened {
    let storage = Arc::new(ControlledStorage::new());
    let session = SessionImpl::new(storage.clone(), SessionOptions::default());
    let reports = Arc::new(Reports::default());
    let hooks: Arc<dyn SessionHooks> = reports.clone();
    session.set_hooks(Arc::downgrade(&hooks));
    Opened {
        storage,
        session,
        reports,
    }
}

/// A commit whose callback gets the concrete transaction.
fn commit<T, F>(session: &SessionImpl, f: F) -> BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    session.commit_with(change(f), &context(), None, None)
}

fn type_error(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

/// `(await tx.doc(SessionCounter)).count += by`.
fn add(session: &SessionImpl, by: f64) -> BoxFuture<'static, Result<(), AbortReason>> {
    commit(session, move |tx| {
        async move {
            let draft = tx.doc(&SESSION_COUNTER, DocArgs::session(), None).await?;
            let count = draft
                .get("count")
                .map_err(type_error)?
                .and_then(|value| value.as_f64())
                .unwrap_or(0.0);
            draft.set("count", count + by).map_err(type_error)
        }
        .boxed()
    })
}

/// `(await tx.doc(ConversationCounter, conversationId)).count = count`, with `options`.
fn set_conversation_count(
    session: &SessionImpl,
    conversation_id: pi_durable::types::ConversationId,
    count: f64,
    options: Option<CommitOptions>,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    session.commit_with(
        change(move |tx| {
            async move {
                tx.doc(&CONVERSATION_COUNTER, DocArgs::owned(conversation_id), None)
                    .await?
                    .set("count", count)
                    .map_err(type_error)
            }
            .boxed()
        }),
        &context(),
        None,
        options,
    )
}

/// `await tx.doc(ConversationCounter, conversationId)`.
async fn create_conversation_counter(
    session: &SessionImpl,
    conversation_id: pi_durable::types::ConversationId,
) {
    commit(session, move |tx| {
        async move {
            tx.doc(&CONVERSATION_COUNTER, DocArgs::owned(conversation_id), None)
                .await?;
            Ok(())
        }
        .boxed()
    })
    .await
    .unwrap();
}

/// `tx.retireDoc(ConversationCounter, conversationId)`.
async fn retire_conversation_counter(
    session: &SessionImpl,
    conversation_id: pi_durable::types::ConversationId,
) {
    commit(session, move |tx| {
        async move {
            tx.retire_doc(&CONVERSATION_COUNTER, DocArgs::owned(conversation_id))
                .await
        }
        .boxed()
    })
    .await
    .unwrap();
}

async fn observe_session_counter(
    session: &SessionImpl,
    observer: Arc<dyn Observer<JsonObject>>,
) -> Option<Observation<JsonObject>> {
    session
        .observe_doc(&SESSION_COUNTER, DocArgs::session(), observer, &context())
        .await
        .unwrap()
}

async fn observe_conversation_counter(
    session: &SessionImpl,
    conversation_id: pi_durable::types::ConversationId,
    observer: Arc<dyn Observer<JsonObject>>,
) -> Option<Observation<JsonObject>> {
    session
        .observe_doc(
            &CONVERSATION_COUNTER,
            DocArgs::owned(conversation_id),
            observer,
            &context(),
        )
        .await
        .unwrap()
}

fn deferred_forever() -> Option<CommitOptions> {
    Some(CommitOptions {
        persistence: Some(CommitPersistence::Deferred {
            within_ms: Some(f64::INFINITY),
        }),
    })
}

/// Yields until spawned work that may hold what the case watches has finished.
async fn collect() {
    for _ in 0..5 {
        flush().await;
    }
}

mod observedoc {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn returns_undefined_for_an_absent_address_and_attaches_nothing() {
        let Opened {
            storage, session, ..
        } = open();
        let (calls, observer) = recorder(&storage);
        assert!(observe_session_counter(&session, observer).await.is_none());
        add(&session, 1.0).await.unwrap();
        assert_eq!(calls_json(&calls), json!([]));
        assert_eq!(session.document_cache_sizes().attached, 0);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn starts_at_the_committed_value_and_advances_at_the_publication_of_each_stored_commit_with_its_ops()
     {
        let Opened {
            storage, session, ..
        } = open();
        add(&session, 1.0).await.unwrap();
        let (calls, observer) = recorder(&storage);
        let observation = observe_session_counter(&session, observer).await.unwrap();
        assert_eq!(observation.value.to_value(), json!({ "count": 1 }));
        let committing = add(&session, 2.0);
        committing.await.unwrap();
        assert_eq!(
            calls_json(&calls),
            json!([{
                "advance": { "kind": "value", "value": { "count": 3 }, "ops": [["s", ["count"], 3]], "retired": false },
                "adopting": false,
            }])
        );
        observation.detach();
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn advances_when_memory_adopts_a_held_commit_before_anything_is_stored() {
        let Opened {
            storage, session, ..
        } = open();
        let conversation_id = create_conversation(&session).await;
        create_conversation_counter(&session, conversation_id).await;
        let (calls, observer) = recorder(&storage);
        let observation = observe_conversation_counter(&session, conversation_id, observer)
            .await
            .unwrap();
        let stored = storage.commit_count();
        set_conversation_count(&session, conversation_id, 5.0, deferred_forever())
            .await
            .unwrap();
        assert_eq!(storage.commit_count(), stored);
        assert_eq!(
            calls_json(&calls),
            json!([{
                "advance": { "kind": "value", "value": { "count": 5 }, "ops": [["s", ["count"], 5]], "retired": false },
                "adopting": false,
            }])
        );
        observation.detach();
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn follows_a_conversation_document_s_address_a_retirement_with_the_last_value_then_the_new_incarnation()
     {
        let Opened {
            storage, session, ..
        } = open();
        let conversation_id = create_conversation(&session).await;
        set_conversation_count(&session, conversation_id, 2.0, None)
            .await
            .unwrap();
        let (calls, observer) = recorder(&storage);
        let observation = observe_conversation_counter(&session, conversation_id, observer)
            .await
            .unwrap();
        retire_conversation_counter(&session, conversation_id).await;
        // The address is absent now: a new attachment finds nothing, the existing one goes on.
        assert!(
            observe_conversation_counter(&session, conversation_id, recorder(&storage).1)
                .await
                .is_none()
        );
        set_conversation_count(&session, conversation_id, 9.0, None)
            .await
            .unwrap();
        assert_eq!(
            calls_json(&calls),
            json!([
                {
                    "advance": { "kind": "value", "value": observation.value.to_value(), "ops": [], "retired": true },
                    "adopting": false,
                },
                {
                    "advance": { "kind": "value", "value": { "count": 9 }, "ops": [["r", { "count": 9 }]], "retired": false },
                    "adopting": false,
                },
            ])
        );
        match &calls.lock()[0] {
            Call::Advance {
                call: WatchCall::Value { value, .. },
                ..
            } => assert!(value.same(&observation.value)),
            _ => panic!("expected a value call"),
        }
        observation.detach();
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn gets_nothing_after_detach_which_is_idempotent_and_unpins_the_document() {
        let Opened {
            storage, session, ..
        } = open();
        add(&session, 1.0).await.unwrap();
        let (calls, observer) = recorder(&storage);
        let observation = observe_session_counter(&session, observer).await.unwrap();
        assert_eq!(session.document_cache_sizes().attached, 1);
        observation.detach();
        observation.detach();
        assert_eq!(session.document_cache_sizes().attached, 0);
        add(&session, 1.0).await.unwrap();
        session.close(&context()).await.unwrap();
        assert_eq!(calls_json(&calls), json!([]));
    }

    #[tokio::test]
    async fn ends_once_when_the_session_closes_failed_s1_an_adapter_follows_the_next_session_a_watch_ended()
     {
        let Opened {
            storage, session, ..
        } = open();
        add(&session, 1.0).await.unwrap();
        let (calls, observer) = recorder(&storage);
        observe_session_counter(&session, observer).await;
        let watch = session
            .watch_doc(&SESSION_COUNTER, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        session.close(&context()).await.unwrap();
        assert_eq!(
            calls_json(&calls),
            json!([{ "end": { "kind": "failed", "error": "session closed" } }])
        );
        assert_eq!(watch.closed().await, WatchEnd::Ended);
    }

    #[tokio::test]
    async fn ends_each_close_s_observers_with_an_error_of_that_close_not_one_shared_by_every_session()
     {
        let errors: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
        for _ in 0..2 {
            let Opened { session, .. } = open();
            add(&session, 1.0).await.unwrap();
            let errors = errors.clone();
            observe_session_counter(
                &session,
                observer(
                    |_| Ok(()),
                    move |end| match end {
                        WatchEnd::Failed { error } => errors.lock().push(error),
                        other => errors.lock().push(plain_error(other.kind())),
                    },
                ),
            )
            .await;
            session.close(&context()).await.unwrap();
        }
        let errors = errors.lock().clone();
        assert_eq!(
            errors.iter().map(message).collect::<Vec<_>>(),
            ["session closed", "session closed"]
        );
        assert!(!errors[0].ptr_eq(&errors[1]));
    }

    #[tokio::test]
    async fn ends_with_the_error_that_failed_the_session() {
        let Opened {
            storage, session, ..
        } = open();
        add(&session, 1.0).await.unwrap();
        let (calls, observer) = recorder(&storage);
        observe_session_counter(&session, observer).await;
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        let error = add(&session, 1.0).await.unwrap_err();
        assert!(message(&error).contains("disk gone"));
        session.closed().await;
        assert_eq!(
            calls_json(&calls),
            json!([{ "end": { "kind": "failed", "error": "disk gone" } }])
        );
        match &calls.lock()[0] {
            Call::End(WatchEnd::Failed { error }) => assert!(error.ptr_eq(&failure)),
            _ => panic!("expected a failed end"),
        }
    }

    #[tokio::test]
    async fn reports_a_throwing_observer_detaches_it_and_ends_it_with_the_error_the_commit_and_other_observers_go_on()
     {
        let Opened {
            storage,
            session,
            reports,
        } = open();
        add(&session, 1.0).await.unwrap();
        let bug = plain_error("observer bug");
        let ends: Arc<Mutex<Vec<WatchEnd>>> = Arc::default();
        let throwing = {
            let (bug, ends) = (bug.clone(), ends.clone());
            observer(move |_| Err(bug.clone()), move |end| ends.lock().push(end))
        };
        observe_session_counter(&session, throwing).await;
        let (healthy, healthy_observer) = recorder(&storage);
        observe_session_counter(&session, healthy_observer).await;
        add(&session, 1.0).await.unwrap();
        add(&session, 1.0).await.unwrap();
        assert_eq!(
            reports.json(),
            json!([{ "error": "observer bug", "info": { "kind": "listener_error" } }])
        );
        assert!(reports.0.lock()[0].0.ptr_eq(&bug));
        assert_eq!(
            *ends.lock(),
            [WatchEnd::ListenerError { error: bug.clone() }]
        );
        assert_eq!(healthy.lock().len(), 2);
        assert_eq!(
            session
                .snapshot(&SESSION_COUNTER, DocArgs::session(), &context())
                .await
                .unwrap()
                .unwrap()
                .to_value(),
            json!({ "count": 3 })
        );
        session.close(&context()).await.unwrap();
        // Detached at its throw: the close does not end it again.
        assert_eq!(ends.lock().len(), 1);
        assert!(session.failure().is_none());
    }

    #[tokio::test]
    async fn attaches_atomically_on_the_line_a_commit_queued_before_the_attachment_is_in_its_value()
    {
        let Opened {
            storage, session, ..
        } = open();
        add(&session, 1.0).await.unwrap();
        let (calls, observer) = recorder(&storage);
        let committing = add(&session, 10.0);
        let observation = observe_session_counter(&session, observer).await.unwrap();
        committing.await.unwrap();
        assert_eq!(observation.value.to_value(), json!({ "count": 11 }));
        assert_eq!(calls_json(&calls), json!([]));
        observation.detach();
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_an_attachment_whose_context_is_cancelled_and_attaches_nothing() {
        let Opened {
            storage, session, ..
        } = open();
        add(&session, 1.0).await.unwrap();
        let controller = AbortController::new();
        controller.abort(Some(plain_error("gone")));
        let cancelled = with_abort_signal(controller.signal(), &context());
        let error = session
            .observe_doc(
                &SESSION_COUNTER,
                DocArgs::session(),
                recorder(&storage).1,
                &cancelled,
            )
            .await
            .err()
            .expect("the attachment rejects");
        assert!(message(&error).contains("gone"));
        assert_eq!(session.document_cache_sizes().attached, 0);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_no_detached_observer_alive() {
        let session = SessionImpl::new(Arc::new(MemoryStorage::new()), SessionOptions::default());
        add(&session, 1.0).await.unwrap();
        /// Attach an observer only the Session references; `detach` says whether to detach it before returning.
        async fn attach(
            session: &SessionImpl,
            detach: bool,
        ) -> (Observation<JsonObject>, Weak<dyn Observer<JsonObject>>) {
            let observer = observer(|_| Ok(()), |_| {});
            let weak = Arc::downgrade(&observer);
            let observation = observe_session_counter(session, observer).await.unwrap();
            if detach {
                observation.detach();
            }
            (observation, weak)
        }
        // Control: an attached observer stays, so the collection below is real.
        let attached = attach(&session, false).await;
        collect().await;
        assert!(attached.1.upgrade().is_some());
        attached.0.detach();

        let detached = attach(&session, true).await;
        collect().await;
        assert!(detached.1.upgrade().is_none());
        flush().await;
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_never_throws_on_a_closed_session_or_a_missing_scope_id() {
        let Opened {
            storage, session, ..
        } = open();
        let missing = session.observe_doc(
            &CONVERSATION_COUNTER,
            DocArgs::default(),
            recorder(&storage).1,
            &context(),
        );
        let error = missing.await.err().expect("a missing scope ID rejects");
        assert!(error.downcast_ref::<TypeError>().is_some(), "{error:?}");
        session.close(&context()).await.unwrap();
        let closed = session.observe_doc(
            &SESSION_COUNTER,
            DocArgs::session(),
            recorder(&storage).1,
            &context(),
        );
        let error = closed.await.err().expect("a closed Session rejects");
        assert!(message(&error).contains("Session is closed"));
    }

    #[tokio::test]
    async fn keeps_no_value_of_a_document_retired_for_good_while_still_attached() {
        let session = SessionImpl::new(Arc::new(MemoryStorage::new()), SessionOptions::default());
        let conversation_id = create_conversation(&session).await;
        create_conversation_counter(&session, conversation_id).await;
        /// Attach an observer that keeps nothing, change the document, and retire it: only a `Weak` to its last value.
        async fn retire(
            session: &SessionImpl,
            conversation_id: pi_durable::types::ConversationId,
        ) -> (Observation<JsonObject>, Weak<chord::delta::JsonObject>) {
            let last: Arc<Mutex<Option<Weak<chord::delta::JsonObject>>>> = Arc::default();
            let keep = last.clone();
            let observation = observe_conversation_counter(
                session,
                conversation_id,
                observer(
                    move |change| {
                        if let WatchCall::Value {
                            value: Json::Object(members),
                            retired: false,
                            ..
                        } = &change
                        {
                            *keep.lock() = Some(Arc::downgrade(members));
                        }
                        Ok(())
                    },
                    |_| {},
                ),
            )
            .await
            .unwrap();
            set_conversation_count(session, conversation_id, 7.0, None)
                .await
                .unwrap();
            retire_conversation_counter(session, conversation_id).await;
            session.unload_documents().await.unwrap();
            let last = last.lock().clone().expect("a value was delivered");
            (observation, last)
        }
        let (observation, last) = retire(&session, conversation_id).await;
        collect().await;
        assert!(last.upgrade().is_none());
        observation.detach();
        session.close(&context()).await.unwrap();
    }
}

mod observedoc_throwing_asynchronously {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn reports_an_observer_whose_call_returns_a_rejected_promise_then_detaches_it_and_ends_it_listener_error()
     {
        let Opened {
            session, reports, ..
        } = open();
        add(&session, 1.0).await.unwrap();
        let bug = plain_error("async observer bug");
        let ends: Arc<Mutex<Vec<WatchEnd>>> = Arc::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let failing = {
            let (bug, ends, calls) = (bug.clone(), ends.clone(), calls.clone());
            observer(
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(bug.clone())
                },
                move |end| ends.lock().push(end),
            )
        };
        observe_session_counter(&session, failing).await;
        add(&session, 1.0).await.unwrap();
        flush().await;
        add(&session, 1.0).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            reports.json(),
            json!([{ "error": "async observer bug", "info": { "kind": "listener_error" } }])
        );
        assert_eq!(*ends.lock(), [WatchEnd::ListenerError { error: bug }]);
        session.close(&context()).await.unwrap();
        assert_eq!(ends.lock().len(), 1);
    }
}

mod observecommits {
    use super::*;
    use pretty_assertions::assert_eq;

    /// A commit observer recording each seq and its end.
    #[derive(Clone, Default)]
    struct Commits(Arc<Mutex<Vec<JsonValue>>>);

    impl CommitObserver for Commits {
        fn advance(
            &self,
            publication: &CommitPublication,
            _context: &Context,
        ) -> pi_durable::types::ObserverAdvance {
            self.0.lock().push(json!({ "seq": publication.seq }));
            Ok(None)
        }

        fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
            self.0.lock().push(json!({ "end": end_json(&end) }));
            Ok(())
        }
    }

    /// A commit observer from two closures.
    struct FnCommits<A, E> {
        advance: A,
        end: E,
    }

    impl<A, E> CommitObserver for FnCommits<A, E>
    where
        A: Fn() -> Result<(), AbortReason> + Send + Sync,
        E: Fn(WatchEnd) + Send + Sync,
    {
        fn advance(
            &self,
            _publication: &CommitPublication,
            _context: &Context,
        ) -> pi_durable::types::ObserverAdvance {
            (self.advance)().map(|()| None)
        }

        fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
            (self.end)(end);
            Ok(())
        }
    }

    #[tokio::test]
    async fn gets_every_stored_commit_then_failed_once_the_session_closed_s1_after_its_last_publication()
     {
        let Opened { session, .. } = open();
        let commits = Commits::default();
        session.observe_commits(Arc::new(commits.clone()));
        add(&session, 1.0).await.unwrap();
        add(&session, 1.0).await.unwrap();
        session.close(&context()).await.unwrap();
        let calls = commits.0.lock().clone();
        assert_eq!(calls.len(), 3);
        assert!(calls[0]["seq"].is_number());
        assert!(calls[1]["seq"].is_number());
        assert_eq!(
            calls[2],
            json!({ "end": { "kind": "failed", "error": "session closed" } })
        );
    }

    #[tokio::test]
    async fn ends_failed_with_the_error_that_failed_the_session() {
        let Opened {
            storage, session, ..
        } = open();
        let commits = Commits::default();
        session.observe_commits(Arc::new(commits.clone()));
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure);
        let error = add(&session, 1.0).await.unwrap_err();
        assert!(message(&error).contains("disk gone"));
        session.closed().await;
        assert_eq!(
            *commits.0.lock(),
            [json!({ "end": { "kind": "failed", "error": "disk gone" } })]
        );
    }

    #[tokio::test]
    async fn gets_nothing_after_detach_which_is_idempotent_not_even_its_end() {
        let Opened { session, .. } = open();
        let commits = Commits::default();
        let observation = session.observe_commits(Arc::new(commits.clone()));
        add(&session, 1.0).await.unwrap();
        flush().await;
        observation.detach();
        observation.detach();
        add(&session, 1.0).await.unwrap();
        session.close(&context()).await.unwrap();
        assert_eq!(commits.0.lock().len(), 1);
    }

    #[tokio::test]
    async fn reports_a_throwing_observer_detaches_it_and_ends_it_listener_error_the_others_go_on() {
        let Opened {
            session, reports, ..
        } = open();
        let bug = plain_error("commit observer bug");
        let ends: Arc<Mutex<Vec<WatchEnd>>> = Arc::default();
        let thrown = Arc::new(AtomicUsize::new(0));
        {
            let (bug, ends, thrown) = (bug.clone(), ends.clone(), thrown.clone());
            session.observe_commits(Arc::new(FnCommits {
                advance: move || {
                    thrown.fetch_add(1, Ordering::SeqCst);
                    Err(bug.clone())
                },
                end: move |end| ends.lock().push(end),
            }));
        }
        let healthy = Commits::default();
        session.observe_commits(Arc::new(healthy.clone()));
        add(&session, 1.0).await.unwrap();
        add(&session, 1.0).await.unwrap();
        flush().await;
        assert_eq!(thrown.load(Ordering::SeqCst), 1);
        assert_eq!(
            reports.json(),
            json!([{ "error": "commit observer bug", "info": { "kind": "listener_error" } }])
        );
        assert_eq!(*ends.lock(), [WatchEnd::ListenerError { error: bug }]);
        assert_eq!(healthy.0.lock().len(), 2);
        session.close(&context()).await.unwrap();
        assert_eq!(ends.lock().len(), 1);
    }
}

mod observedoc_detached_during_a_commit {
    use super::*;
    use pretty_assertions::assert_eq;

    /// A Session with a conversation counter at 1, and the commit that retires it and creates it again at 2.
    async fn retiring() -> (Opened, pi_durable::types::ConversationId) {
        let opened = open();
        let conversation_id = create_conversation(&opened.session).await;
        set_conversation_count(&opened.session, conversation_id, 1.0, None)
            .await
            .unwrap();
        (opened, conversation_id)
    }

    async fn recreate(session: &SessionImpl, conversation_id: pi_durable::types::ConversationId) {
        commit(session, move |tx| {
            async move {
                tx.retire_doc(&CONVERSATION_COUNTER, DocArgs::owned(conversation_id))
                    .await?;
                tx.doc(&CONVERSATION_COUNTER, DocArgs::owned(conversation_id), None)
                    .await?
                    .set("count", 2.0)
                    .map_err(type_error)
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    fn retirement_of(value: &Json) -> JsonValue {
        json!([{ "kind": "value", "value": value.to_value(), "ops": [], "retired": true }])
    }

    #[tokio::test]
    async fn gets_nothing_more_of_the_commit_once_it_throws_on_the_retirement_and_pins_nothing_for_the_recreation()
     {
        let (
            Opened {
                session, reports, ..
            },
            conversation_id,
        ) = retiring().await;
        let bug = plain_error("observer bug");
        let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
        let ends: Arc<Mutex<Vec<WatchEnd>>> = Arc::default();
        let throwing = {
            let (bug, changes, ends) = (bug.clone(), changes.clone(), ends.clone());
            observer(
                move |change| {
                    changes.lock().push(change);
                    Err(bug.clone())
                },
                move |end| ends.lock().push(end),
            )
        };
        let observation = observe_conversation_counter(&session, conversation_id, throwing)
            .await
            .unwrap();
        recreate(&session, conversation_id).await;
        assert_eq!(
            serde_json::to_value(&*changes.lock()).unwrap(),
            retirement_of(&observation.value)
        );
        assert_eq!(*ends.lock(), [WatchEnd::ListenerError { error: bug }]);
        assert_eq!(
            reports.json(),
            json!([{ "error": "observer bug", "info": { "kind": "listener_error" } }])
        );
        assert_eq!(session.document_cache_sizes().attached, 0);
        observation.detach();
        assert_eq!(session.document_cache_sizes().attached, 0);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn gets_nothing_more_of_the_commit_once_it_detaches_in_the_retirement_call_and_pins_nothing()
     {
        let (Opened { session, .. }, conversation_id) = retiring().await;
        let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
        let ends: Arc<Mutex<Vec<WatchEnd>>> = Arc::default();
        let observation: Arc<Mutex<Option<Observation<JsonObject>>>> = Arc::default();
        let detaching = {
            let (changes, ends, observation) = (changes.clone(), ends.clone(), observation.clone());
            observer(
                move |change| {
                    changes.lock().push(change);
                    let attached = observation.lock().clone();
                    if let Some(attached) = attached {
                        attached.detach();
                    }
                    Ok(())
                },
                move |end| ends.lock().push(end),
            )
        };
        let attached = observe_conversation_counter(&session, conversation_id, detaching).await;
        *observation.lock() = attached.clone();
        recreate(&session, conversation_id).await;
        assert_eq!(
            serde_json::to_value(&*changes.lock()).unwrap(),
            retirement_of(&attached.unwrap().value)
        );
        assert_eq!(session.document_cache_sizes().attached, 0);
        session.close(&context()).await.unwrap();
        assert!(ends.lock().is_empty());
    }

    #[tokio::test]
    async fn gets_nothing_of_the_commit_when_another_observer_s_call_detached_it_first_and_pins_nothing()
     {
        let (
            Opened {
                storage, session, ..
            },
            conversation_id,
        ) = retiring().await;
        let second: Arc<Mutex<Option<Observation<JsonObject>>>> = Arc::default();
        let first = {
            let second = second.clone();
            observe_conversation_counter(
                &session,
                conversation_id,
                observer(
                    move |_| {
                        let attached = second.lock().clone();
                        if let Some(attached) = attached {
                            attached.detach();
                        }
                        Ok(())
                    },
                    |_| {},
                ),
            )
            .await
            .unwrap()
        };
        let (detached, detached_observer) = recorder(&storage);
        *second.lock() =
            observe_conversation_counter(&session, conversation_id, detached_observer).await;
        recreate(&session, conversation_id).await;
        assert_eq!(calls_json(&detached), json!([]));
        // Only the first observer pins the new incarnation; its detach leaves nothing pinned.
        first.detach();
        assert_eq!(session.document_cache_sizes().attached, 0);
        session.close(&context()).await.unwrap();
    }
}
