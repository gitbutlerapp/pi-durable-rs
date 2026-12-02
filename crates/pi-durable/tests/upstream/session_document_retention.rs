//! Port of packages/durable/test/session-document-retention.test.ts at upstream 0b251093e.
//!
//! The Session's document cache is bounded by use: unattached documents leave it after the retention period and load
//! from Storage again; documents with a watch or a document state never leave it.
//!
//! Deviations from upstream:
//! - A clock or a checkpoint predicate that throws returns `Err`.
//! - A retention that is not a number (`"soon"`) is `None`: the retention callback returns an `Option<f64>`.
//! - Recording the batches Storage gets is `ControlledStorage.commits`, which records every batch, instead of a
//!   replaced `commit` method.
//! - Timers that cannot be unreferenced (Cloudflare Workers) are a host `setTimer` that declines background timers,
//!   which is how the Rust Session learns that it cannot keep an eviction timer.
//! - `setDefaultDocumentRetention()` changes a process-wide default; the cases that set it restore the default of the
//!   run when they end, as upstream's `onTestFinished` does.
//! - A `setTimeout(0)` turn is `tokio::task::yield_now()`.

use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chord::delta::{Draft, Json};
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxToolCallOptions, RegisterFauxProviderOptions,
    faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::StopReason;
use pi_durable::documents::AnyDocToken;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::types::{
    CommitValue, OutputChunk, PartialProgressPolicy, SubmissionDraft, ToolReturn,
};
use pi_durable::session::session::{
    DocumentCacheSizes, SessionImpl, SessionOptions, set_default_document_retention,
};
use pi_durable::timers::native_timer;
use pi_durable::types::{DocArgs, DocumentFork, DocumentHistory, DocumentSemantics, SetTimer};
use pi_durable::{
    CommonDocDefinition, ConversationId, ConversationOwnership, DocDefinition, DocFamilyDefinition,
    DocumentObserver, DocumentReader, EntryDraft, JsonObject, MemoryStorage, Session, StorageWrite,
    ToolExecutionResult, ToolRegistration, Tx, define_doc, define_doc_family, define_tool,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj};
use serde_json::json;

use crate::chat_support::{OpenedChat, chat_setup, open_chat};
use crate::harness_support::add_tool;
use crate::live_support::view_history;
use crate::session_support::{
    ControlledStorage, assert_throws, context, create_conversation, on_value, plain_error,
    tx_change,
};
use crate::task_support::{deferred, eventually};

fn common(kind: &str, version: u32) -> CommonDocDefinition {
    CommonDocDefinition {
        kind: kind.to_owned(),
        version,
        migrate: None,
        checkpoint_when: Arc::new(|_, _, _| Ok(false)),
    }
}

fn counter(count: f64) -> JsonObject {
    Json::from(json!({ "count": count }))
}

fn conversation_doc(kind: &str, history: DocumentHistory, fork: DocumentFork) -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common: common(kind, 1),
        semantics: DocumentSemantics::Conversation { history, fork },
        initial: Arc::new(|| Ok(counter(0.0))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

/// `type Counter = { count: number }`, a conversation document.
fn counter_doc() -> AnyDocToken {
    conversation_doc(
        "test.retention.counter",
        DocumentHistory::Latest,
        DocumentFork::Initial,
    )
}

fn rewindable_doc() -> AnyDocToken {
    conversation_doc(
        "test.retention.rewindable",
        DocumentHistory::Rewindable,
        DocumentFork::AsOf,
    )
}

/// A third-party conversation family: one member per event.
fn event_doc() -> AnyDocToken {
    define_doc_family(DocFamilyDefinition::<JsonObject, f64> {
        common: common("test.retention.event", 1),
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(|seq: &JsonValue| Ok(Json::from(json!({ "seq": seq })))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

fn session_counter_doc() -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common: common("test.retention.session-counter", 1),
        semantics: DocumentSemantics::Session,
        initial: Arc::new(|| Ok(counter(0.0))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

/// A session document whose checkpoint predicate throws, so the commit that changes it fails while it settles.
fn failing() -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common: CommonDocDefinition {
            checkpoint_when: Arc::new(|_, _, _| Err(plain_error("checkpoint failed"))),
            ..common("test.retention.failing", 1)
        },
        semantics: DocumentSemantics::Session,
        initial: Arc::new(|| Ok(counter(0.0))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

/// The default retention of this run, as the setup file set it.
fn default_for_run() -> f64 {
    std::env::var("PI_DURABLE_DOCUMENT_RETENTION_MS")
        .map_or(600_000.0, |value| pi_js::string_to_number(&value))
}

/// Sets the default retention as shipped and restores the run's default when dropped.
struct DefaultRetention;

impl DefaultRetention {
    fn shipped() -> Self {
        set_default_document_retention(600_000.0);
        Self
    }
}

impl Drop for DefaultRetention {
    fn drop(&mut self) {
        set_default_document_retention(default_for_run());
    }
}

/// A conversation document any Harness test can read.
fn test_doc() -> AnyDocToken {
    conversation_doc(
        "test.retention.harness",
        DocumentHistory::Latest,
        DocumentFork::Initial,
    )
}

/// A clock a test moves.
#[derive(Clone, Default)]
struct Clock(Arc<Mutex<f64>>);

impl Clock {
    fn new(now: f64) -> Self {
        Self(Arc::new(Mutex::new(now)))
    }

    fn now(&self) -> f64 {
        *self.0.lock()
    }

    fn advance(&self, ms: f64) {
        *self.0.lock() += ms;
    }
}

/// A Session with a controllable clock and retention.
struct Opened {
    storage: Arc<ControlledStorage>,
    session: Arc<SessionImpl>,
    clock: Clock,
}

impl Opened {
    fn sizes(&self) -> DocumentCacheSizes {
        self.session.document_cache_sizes()
    }
}

fn open_with(retention: Option<f64>) -> Opened {
    let clock = Clock::new(1_000.0);
    let storage = Arc::new(ControlledStorage::new());
    let now = clock.clone();
    let session = SessionImpl::new(
        storage.clone(),
        SessionOptions {
            now: Some(Arc::new(move || Ok(now.now()))),
            document_retention_ms: Some(Arc::new(move || Ok(retention))),
            ..SessionOptions::default()
        },
    );
    Opened {
        storage,
        session,
        clock,
    }
}

fn open(retention_ms: f64) -> Opened {
    open_with(Some(retention_ms))
}

/// Let the line run what is queued on it: an eviction job, then return.
async fn settle_line(session: &SessionImpl) {
    session
        .read_on_line(|_| async { Ok(()) }.boxed())
        .await
        .unwrap();
}

/// `session.commit(change, context)` over `&dyn Tx`.
fn commit<T, F>(session: &SessionImpl, f: F) -> BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    session.commit(tx_change(f), &context(), None)
}

fn type_error(error: chord::json::TypeError) -> AbortReason {
    AbortReason::error(error)
}

/// `draft.count += by`.
fn add(draft: &Draft, by: f64) -> Result<(), AbortReason> {
    let count = draft
        .get("count")
        .map_err(type_error)?
        .and_then(|value| value.as_f64())
        .unwrap_or(0.0);
    draft.set("count", count + by).map_err(type_error)
}

async fn bump_by(session: &SessionImpl, conversation_id: ConversationId, by: f64) {
    commit(session, move |tx| {
        async move {
            let draft = tx
                .doc(&counter_doc(), DocArgs::owned(conversation_id), None)
                .await?;
            add(&draft, by)
        }
        .boxed()
    })
    .await
    .unwrap();
}

async fn bump(session: &SessionImpl, conversation_id: ConversationId) {
    bump_by(session, conversation_id, 1.0).await;
}

/// `session.commit(async () => {}, context)`.
async fn empty_commit(session: &SessionImpl) {
    commit(session, |_| async { Ok(()) }.boxed()).await.unwrap();
}

/// `session.commit(async (tx) => { await tx.doc(SessionCounterDoc); }, context)`.
async fn touch_session_counter(session: &SessionImpl) {
    commit(session, |tx| {
        async move {
            tx.doc(&session_counter_doc(), DocArgs::session(), None)
                .await?;
            Ok(())
        }
        .boxed()
    })
    .await
    .unwrap();
}

async fn snapshot(
    session: &SessionImpl,
    token: &AnyDocToken,
    args: DocArgs,
) -> Option<serde_json::Value> {
    session
        .snapshot(token, args, &context())
        .await
        .unwrap()
        .map(|value| value.to_value())
}

async fn counter_of(
    session: &SessionImpl,
    conversation_id: ConversationId,
) -> Option<serde_json::Value> {
    snapshot(session, &counter_doc(), DocArgs::owned(conversation_id)).await
}

fn count_of(value: &JsonObject) -> f64 {
    value
        .get("count")
        .and_then(Json::as_f64)
        .unwrap_or(f64::NAN)
}

mod document_cache_retention {
    use super::*;

    #[tokio::test]
    async fn evicts_an_unattached_document_once_its_retention_passed_and_loads_it_again_with_the_same_value()
     {
        let opened = open(60_000.0);
        let (session, storage, clock) = (&opened.session, &opened.storage, &opened.clock);
        let conversation_id = create_conversation(session).await;
        bump_by(session, conversation_id, 3.0).await;
        assert!(opened.sizes().cached > 0);
        // Not yet: inside the retention period.
        clock.advance(59_000.0);
        bump_by(session, conversation_id, 0.0).await;
        settle_line(session).await;
        assert!(opened.sizes().cached > 0);
        // Past it, with no use since: the next commit evicts it.
        clock.advance(61_000.0);
        empty_commit(session).await;
        touch_session_counter(session).await;
        settle_line(session).await;
        let reads = storage.document_read_count.load(Ordering::SeqCst);
        assert_eq!(
            counter_of(session, conversation_id).await,
            Some(json!({ "count": 3 }))
        );
        assert!(storage.document_read_count.load(Ordering::SeqCst) > reads);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn evicts_with_retention_0_right_after_use_on_the_line() {
        let opened = open(0.0);
        let session = &opened.session;
        let conversation_id = create_conversation(session).await;
        bump(session, conversation_id).await;
        eventually(|| {
            async {
                settle_line(session).await;
                opened.sizes().cached == 0
            }
            .boxed()
        })
        .await;
        assert_eq!(
            counter_of(session, conversation_id).await,
            Some(json!({ "count": 1 }))
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_evicts_a_document_a_watch_observes_and_evicts_it_once_the_last_watch_detaches() {
        let opened = open(1_000.0);
        let (session, storage, clock) = (&opened.session, &opened.storage, &opened.clock);
        let conversation_id = create_conversation(session).await;
        bump(session, conversation_id).await;
        let watch = session
            .watch_doc(&counter_doc(), DocArgs::owned(conversation_id), &context())
            .await
            .unwrap()
            .unwrap();
        let kept = session
            .watch_doc(&counter_doc(), DocArgs::owned(conversation_id), &context())
            .await
            .unwrap()
            .unwrap();
        kept.start(Arc::new(|_, _| async { Ok(()) }.boxed()))
            .unwrap();
        let seen: Arc<Mutex<Vec<f64>>> = Arc::default();
        {
            let seen = seen.clone();
            watch
                .start(Arc::new(on_value(
                    move |call: crate::session_support::ValueCall<JsonObject>, _| {
                        seen.lock().push(count_of(&call.value));
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        clock.advance(1_000_000.0);
        bump(session, conversation_id).await;
        settle_line(session).await;
        // Still cached: a read long after its retention passed loads nothing from Storage.
        eventually(|| seen.lock().contains(&2.0) && count_of(&kept.value()) == 2.0).await;
        let reads = storage.document_read_count.load(Ordering::SeqCst);
        clock.advance(1_000_000.0);
        touch_session_counter(session).await;
        settle_line(session).await;
        assert_eq!(
            counter_of(session, conversation_id).await,
            Some(json!({ "count": 2 }))
        );
        assert_eq!(storage.document_read_count.load(Ordering::SeqCst), reads);
        watch.stop().await;
        clock.advance(1_000_000.0);
        bump(session, conversation_id).await;
        settle_line(session).await;
        eventually(|| count_of(&kept.value()) == 3.0).await;
        kept.stop().await;
        clock.advance(1_000_000.0);
        empty_commit(session).await;
        touch_session_counter(session).await;
        settle_line(session).await;
        // The session document was just used; the counter is gone.
        assert_eq!(opened.sizes().cached, 1);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_takes_a_tracker_from_a_transaction_that_holds_it() {
        let opened = open(0.0);
        let (session, clock) = (&opened.session, &opened.clock);
        let conversation_id = create_conversation(session).await;
        bump(session, conversation_id).await;
        let inside = deferred::<()>();
        let release = deferred::<()>();
        let committing = {
            let (inside, release) = (inside.clone(), release.clone());
            commit(session, move |tx| {
                async move {
                    let draft = tx
                        .doc(&counter_doc(), DocArgs::owned(conversation_id), None)
                        .await?;
                    inside.resolve(());
                    release.promise.await?;
                    add(&draft, 10.0)
                }
                .boxed()
            })
        };
        inside.promise.clone().await.unwrap();
        // Retention passes while the transaction holds the document; eviction waits on the line behind it.
        clock.advance(1_000_000.0);
        release.resolve(());
        committing.await.unwrap();
        assert_eq!(
            counter_of(session, conversation_id).await,
            Some(json!({ "count": 11 }))
        );
        bump(session, conversation_id).await;
        assert_eq!(
            counter_of(session, conversation_id).await,
            Some(json!({ "count": 12 }))
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn writes_after_a_reload_continue_the_stored_deltas_and_bases() {
        let opened = open(0.0);
        let (session, storage) = (&opened.session, &opened.storage);
        let conversation_id = create_conversation(session).await;
        let recorded = storage.commits.lock().len();
        for _ in 0..5 {
            bump(session, conversation_id).await;
            settle_line(session).await;
        }
        assert_eq!(
            counter_of(session, conversation_id).await,
            Some(json!({ "count": 5 }))
        );
        // Every bump after the first is a change of the same incarnation, never a second creation.
        let kind = counter_doc().definition.kind.clone();
        let creations = storage.commits.lock()[recorded..]
            .iter()
            .flatten()
            .filter(|write| matches!(write, StorageWrite::DocumentCreate { record, .. } if record.kind == kind))
            .count();
        assert_eq!(creations, 1);
        session.close(&context()).await.unwrap();
        // And a fresh Session over the same storage reads the same value.
        storage.reopen();
        let reopened = SessionImpl::new(
            storage.clone(),
            SessionOptions {
                document_retention_ms: Some(Arc::new(|| Ok(Some(0.0)))),
                ..SessionOptions::default()
            },
        );
        assert_eq!(
            counter_of(&reopened, conversation_id).await,
            Some(json!({ "count": 5 }))
        );
        reopened.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_history_and_forks_of_rewindable_documents_after_eviction() {
        let opened = open(0.0);
        let session = &opened.session;
        let conversation_id = create_conversation(session).await;
        let set_and_note = |count: f64| {
            commit(session, move |tx| {
                async move {
                    let draft = tx
                        .doc(&rewindable_doc(), DocArgs::owned(conversation_id), None)
                        .await?;
                    draft.set("count", count).map_err(type_error)?;
                    let mut note = EntryDraft::new("note");
                    note.data = Some(JsonValue::Null);
                    Ok(tx.append_entry(conversation_id, note).await?.id)
                }
                .boxed()
            })
        };
        let first = set_and_note(1.0).await.unwrap();
        settle_line(session).await;
        let second = set_and_note(2.0).await.unwrap();
        settle_line(session).await;
        let as_of = |at| {
            session.snapshot_as_of(
                &rewindable_doc(),
                DocArgs::owned(conversation_id),
                at,
                &context(),
            )
        };
        assert_eq!(
            as_of(first).await.unwrap().map(|value| value.to_value()),
            Some(json!({ "count": 1 }))
        );
        assert_eq!(
            as_of(second).await.unwrap().map(|value| value.to_value()),
            Some(json!({ "count": 2 }))
        );
        let fork = commit(session, move |tx| {
            async move {
                Ok(tx
                    .fork_conversation(conversation_id, first, ConversationOwnership::Ownerless)
                    .await?
                    .id)
            }
            .boxed()
        })
        .await
        .unwrap();
        settle_line(session).await;
        assert_eq!(
            snapshot(session, &rewindable_doc(), DocArgs::owned(fork)).await,
            Some(json!({ "count": 1 }))
        );
        assert_eq!(
            snapshot(session, &rewindable_doc(), DocArgs::owned(conversation_id)).await,
            Some(json!({ "count": 2 }))
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn bounds_a_third_party_family_with_a_member_per_event() {
        let opened = open(0.0);
        let session = &opened.session;
        let conversation_id = create_conversation(session).await;
        for seq in 0..200 {
            commit(session, move |tx| {
                async move {
                    tx.doc(
                        &event_doc(),
                        DocArgs::owned_key(conversation_id, seq.to_string()),
                        Some(json!(seq)),
                    )
                    .await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        eventually(|| {
            async {
                settle_line(session).await;
                opened.sizes().cached == 0
            }
            .boxed()
        })
        .await;
        assert_eq!(
            snapshot(
                session,
                &event_doc(),
                DocArgs::owned_key(conversation_id, "123")
            )
            .await,
            Some(json!({ "seq": 123 }))
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_cache_of_a_long_lived_session_bounded_across_many_conversations() {
        let opened = open(10_000.0);
        let (session, clock) = (&opened.session, &opened.clock);
        for _ in 0..300 {
            let conversation_id = create_conversation(session).await;
            bump(session, conversation_id).await;
            clock.advance(1_000.0);
        }
        settle_line(session).await;
        // Only what was used in the last 10 s, about ten conversations' worth.
        assert!(opened.sizes().cached <= 12, "{:?}", opened.sizes());
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_changes_the_outcome_of_a_commit_when_the_clock_throws() {
        let clock = Clock::new(1_000.0);
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let storage = Arc::new(ControlledStorage::new());
        let session = {
            let (clock, fail) = (clock.clone(), fail.clone());
            SessionImpl::new(
                storage,
                SessionOptions {
                    now: Some(Arc::new(move || {
                        if fail.load(Ordering::SeqCst) {
                            return Err(plain_error("clock"));
                        }
                        Ok(clock.now())
                    })),
                    document_retention_ms: Some(Arc::new(|| Ok(Some(0.0)))),
                    ..SessionOptions::default()
                },
            )
        };
        let conversation_id = create_conversation(&session).await;
        fail.store(true, Ordering::SeqCst);
        bump_by(&session, conversation_id, 42.0).await;
        fail.store(false, Ordering::SeqCst);
        assert_eq!(
            counter_of(&session, conversation_id).await,
            Some(json!({ "count": 42 }))
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn evicts_after_a_commit_whose_settlement_fails() {
        let opened = open(10_000.0);
        let (session, clock) = (&opened.session, opened.clock.clone());
        let conversation_id = create_conversation(session).await;
        bump(session, conversation_id).await;
        // Created first: the predicate runs only for changes to an existing document.
        commit(session, |tx| {
            async move {
                tx.doc(&failing(), DocArgs::session(), None).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        settle_line(session).await;
        // Retention passes inside a commit whose checkpoint predicate throws while it settles.
        assert_throws(
            commit(session, move |tx| {
                async move {
                    let draft = tx.doc(&failing(), DocArgs::session(), None).await?;
                    add(&draft, 1.0)?;
                    clock.advance(1_000_000.0);
                    Ok(())
                }
                .boxed()
            })
            .await,
            "checkpoint failed",
        );
        assert_eq!(opened.sizes().cached, 0);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn evicts_promptly_once_the_retention_is_shortened() {
        let retention = Arc::new(Mutex::new(600_000.0));
        let storage = Arc::new(ControlledStorage::new());
        let clock = Clock::new(1_000.0);
        let session = {
            let (retention, clock) = (retention.clone(), clock.clone());
            SessionImpl::new(
                storage,
                SessionOptions {
                    now: Some(Arc::new(move || Ok(clock.now()))),
                    document_retention_ms: Some(Arc::new(move || Ok(Some(*retention.lock())))),
                    ..SessionOptions::default()
                },
            )
        };
        let conversation_id = create_conversation(&session).await;
        bump(&session, conversation_id).await;
        *retention.lock() = 0.0;
        clock.advance(2_000.0);
        // A read, no commit: the sweep pending for ten minutes from now moves up.
        counter_of(&session, conversation_id).await;
        eventually(|| {
            async {
                settle_line(&session).await;
                session.document_cache_sizes().cached == 0
            }
            .boxed()
        })
        .await;
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn pins_only_what_is_at_the_address_a_watch_follows_nothing_while_retired_then_the_new_incarnation()
     {
        let opened = open(0.0);
        let session = &opened.session;
        let conversation_id = create_conversation(session).await;
        bump(session, conversation_id).await;
        let watch = session
            .watch_doc(&counter_doc(), DocArgs::owned(conversation_id), &context())
            .await
            .unwrap()
            .unwrap();
        watch
            .start(Arc::new(|_, _| async { Ok(()) }.boxed()))
            .unwrap();
        commit(session, move |tx| {
            async move {
                tx.retire_doc(&counter_doc(), DocArgs::owned(conversation_id))
                    .await
            }
            .boxed()
        })
        .await
        .unwrap();
        eventually(|| {
            async {
                settle_line(session).await;
                opened.sizes().cached == 0
            }
            .boxed()
        })
        .await;
        assert_eq!(opened.sizes().attached, 0);
        bump_by(session, conversation_id, 5.0).await;
        settle_line(session).await;
        let sizes = opened.sizes();
        assert_eq!((sizes.cached, sizes.attached), (1, 1));
        eventually(|| count_of(&watch.value()) == 5.0).await;
        watch.stop().await;
        eventually(|| {
            async {
                settle_line(session).await;
                opened.sizes().cached == 0
            }
            .boxed()
        })
        .await;
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_no_pin_behind_when_an_observer_s_load_loses_a_race_with_close() {
        let opened = open(0.0);
        let (session, storage) = (&opened.session, &opened.storage);
        let conversation_id = create_conversation(session).await;
        bump(session, conversation_id).await;
        eventually(|| {
            async {
                settle_line(session).await;
                session.document_cache_sizes().cached == 0
            }
            .boxed()
        })
        .await;
        let gate = storage.hold_find_document();
        let attaching =
            session.watch_doc(&counter_doc(), DocArgs::owned(conversation_id), &context());
        gate.entered().await;
        let closing = session.close(&context());
        gate.release();
        assert!(attaching.await.is_err());
        closing.await.unwrap();
        let sizes = session.document_cache_sizes();
        assert_eq!((sizes.cached, sizes.idle, sizes.attached), (0, 0, 0));
    }

    #[tokio::test]
    async fn evicts_on_its_timer_without_a_commit_and_tolerates_a_stop_called_twice() {
        let storage = Arc::new(ControlledStorage::new());
        let session = SessionImpl::new(
            storage,
            SessionOptions {
                document_retention_ms: Some(Arc::new(|| Ok(Some(20.0)))),
                ..SessionOptions::default()
            },
        );
        let conversation_id = create_conversation(&session).await;
        bump(&session, conversation_id).await;
        let watch = session
            .watch_doc(&counter_doc(), DocArgs::owned(conversation_id), &context())
            .await
            .unwrap()
            .unwrap();
        watch.stop().await;
        watch.stop().await;
        let until = std::time::Instant::now() + Duration::from_millis(2_000);
        while session.document_cache_sizes().cached > 0 && std::time::Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(session.document_cache_sizes().cached, 0);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn migrates_a_document_again_after_its_eviction() {
        let v1 = define_doc(DocDefinition::<JsonObject> {
            common: common("test.retention.migrating", 1),
            semantics: DocumentSemantics::Session,
            initial: Arc::new(|| Ok(counter(1.0))),
            _value: PhantomData,
        })
        .unwrap()
        .erased();
        let migrations = Arc::new(AtomicUsize::new(0));
        let v2 = {
            let migrations = migrations.clone();
            define_doc(DocDefinition::<JsonObject> {
                common: CommonDocDefinition {
                    migrate: Some(Arc::new(move |value, _from| {
                        migrations.fetch_add(1, Ordering::SeqCst);
                        Ok(Json::from(
                            json!({ "count": count_of(&value), "migrated": true }),
                        ))
                    })),
                    ..common("test.retention.migrating", 2)
                },
                semantics: DocumentSemantics::Session,
                initial: Arc::new(|| Ok(Json::from(json!({ "count": 0, "migrated": true })))),
                _value: PhantomData,
            })
            .unwrap()
            .erased()
        };
        let opened = open(0.0);
        let session = &opened.session;
        commit(session, move |tx| {
            async move {
                tx.doc(&v1, DocArgs::session(), None).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        settle_line(session).await;
        assert_eq!(
            snapshot(session, &v2, DocArgs::session()).await,
            Some(json!({ "count": 1, "migrated": true }))
        );
        settle_line(session).await;
        assert_eq!(
            snapshot(session, &v2, DocArgs::session()).await,
            Some(json!({ "count": 1, "migrated": true }))
        );
        // Not written back, so each cold load migrates again.
        assert_eq!(migrations.load(Ordering::SeqCst), 2);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn treats_a_retention_that_is_not_a_number_of_milliseconds_as_the_default_and_infinity_as_never()
     {
        // The default as shipped, also in the suite run that forces another.
        let _restore = DefaultRetention::shipped();
        for retention in [Some(f64::NAN), Some(-5.0), None] {
            let opened = open_with(retention);
            let (session, clock) = (&opened.session, &opened.clock);
            let conversation_id = create_conversation(session).await;
            bump(session, conversation_id).await;
            clock.advance(60_000.0);
            empty_commit(session).await;
            settle_line(session).await;
            // Not dropped at once, as a retention of 0 would: the ten-minute default holds it.
            assert_eq!(opened.sizes().cached, 1);
            session.close(&context()).await.unwrap();
        }
        let opened = open(f64::INFINITY);
        let (session, clock) = (&opened.session, &opened.clock);
        let conversation_id = create_conversation(session).await;
        bump(session, conversation_id).await;
        clock.advance(1e15);
        empty_commit(session).await;
        settle_line(session).await;
        assert_eq!(opened.sizes().cached, 1);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_no_timer_where_timers_cannot_be_unreferenced_and_evicts_on_commits() {
        let timers = Arc::new(AtomicUsize::new(0));
        // As in Cloudflare Workers: a timer that only frees memory would keep the isolate alive, so it is declined.
        let set_timer: SetTimer = {
            let timers = timers.clone();
            Arc::new(move |callback, delay_ms, options| {
                timers.fetch_add(1, Ordering::SeqCst);
                if options.background {
                    return Ok(None);
                }
                Ok(Some(native_timer(callback, delay_ms, options)))
            })
        };
        let clock = Clock::new(1_000.0);
        let storage = Arc::new(ControlledStorage::new());
        let now = clock.clone();
        let session = SessionImpl::new(
            storage,
            SessionOptions {
                now: Some(Arc::new(move || Ok(now.now()))),
                document_retention_ms: Some(Arc::new(|| Ok(Some(1_000.0)))),
                set_timer: Some(set_timer),
                ..SessionOptions::default()
            },
        );
        let conversation_id = create_conversation(&session).await;
        bump(&session, conversation_id).await;
        bump(&session, conversation_id).await;
        // Tried once, then never again.
        assert!(timers.load(Ordering::SeqCst) <= 1);
        clock.advance(10_000.0);
        empty_commit(&session).await;
        settle_line(&session).await;
        assert_eq!(session.document_cache_sizes().cached, 0);
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn follows_a_harness_settings_change_at_the_next_use() {
        let _restore = DefaultRetention::shipped();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let root_id = root.id();
        root.commit(
            Box::new(move |tx: &dyn Tx| {
                async move {
                    let draft = tx.doc(&test_doc(), DocArgs::owned(root_id), None).await?;
                    add(&draft, 1.0)?;
                    Ok(Box::new(()) as CommitValue)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap();
        // `harness as unknown as SessionImpl`: the Harness's Session, for its cache sizes and its line.
        let session = harness_impl(harness.as_ref())
            .expect("a Harness")
            .session()
            .clone();
        assert!(session.document_cache_sizes().cached > 0);
        setup.settings.lock().document_retention_ms = Some(0.0);
        harness
            .snapshot(&test_doc(), DocArgs::owned(root_id), &context())
            .await
            .unwrap();
        eventually(|| {
            async {
                settle_line(&session).await;
                session.document_cache_sizes().cached == 0
            }
            .boxed()
        })
        .await;
        harness.close(&context()).await.unwrap();
    }

    /// The views of one run, as lines that leave out what differs between runs.
    async fn run(document_retention_ms: f64) -> Vec<String> {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        {
            let mut settings = setup.settings.lock();
            settings.document_retention_ms = Some(document_retention_ms);
            settings.progress = Some(PartialProgressPolicy {
                output_interval_ms: Some(0.0),
                ..PartialProgressPolicy::default()
            });
        }
        add_tool(
            &setup.registry,
            define_tool(ToolRegistration {
                name: "steps".to_owned(),
                description: "Streams three steps".to_owned(),
                parameters: obj(Vec::<(String, Property)>::new()).into_value(),
                constrained_sampling: None,
                replay: None,
                execution_mode: None,
                prepare_arguments: None,
                structured_output_schema: None,
                callers: None,
                deferred: false,
                output_limits: None,
                execute: Arc::new(|_args, api, _context| {
                    async move {
                        for step in ["a\n", "b\n", "c\n"] {
                            api.output(OutputChunk::Text(step), None)?;
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        Ok(ToolReturn::Result(ToolExecutionResult::default()))
                    }
                    .boxed()
                }),
                cancel: None,
            }),
            None,
        );
        setup.faux.set_responses(vec![
            faux_assistant_message(
                faux_tool_call(
                    "steps",
                    Default::default(),
                    FauxToolCallOptions {
                        id: Some("s1".to_owned()),
                    },
                ),
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..Default::default()
                },
            )
            .into(),
            faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default())
                .into(),
        ]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let input: SubmissionDraft =
            serde_json::from_value(json!({ "type": "input", "content": "go" }))
                .expect("an input draft");
        root.submit(input, &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        history.detach();
        harness.close(&context()).await.unwrap();
        // Ids and times differ between runs; the sequence of entries, run states, and tool outputs must not.
        let views = history.views.lock();
        views
            .iter()
            .map(|view| {
                let live = view
                    .docs
                    .get("pi.live")
                    .map_or_else(|| json!({}), |value| value.to_value());
                let tools: Vec<String> = live
                    .get("tools")
                    .and_then(|tools| tools.as_array())
                    .map(|tools| {
                        tools
                            .iter()
                            .map(|slot| {
                                let text = |key: &str| match slot.get(key) {
                                    Some(serde_json::Value::String(text)) => text.clone(),
                                    Some(other) => other.to_string(),
                                    None => String::new(),
                                };
                                format!("{}:{}:{}", text("callId"), text("status"), text("output"))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let kinds: Vec<&str> = view
                    .entries
                    .iter()
                    .map(|entry| entry.kind.as_str())
                    .collect();
                format!(
                    "{} run:{} generation:{} {}",
                    kinds.join(","),
                    live.get("run").is_some(),
                    live.get("generation").is_some(),
                    tools.join(" ")
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn gives_the_same_views_with_documents_evicted_right_after_use_as_with_documents_kept() {
        assert_eq!(run(0.0).await, run(600_000.0).await);
    }

    #[tokio::test]
    async fn keeps_a_reloaded_newer_version_cached_while_an_observer_of_the_older_one_is_attached()
    {
        let v1 = define_doc(DocDefinition::<JsonObject> {
            common: common("test.retention.versioned", 1),
            semantics: DocumentSemantics::Session,
            initial: Arc::new(|| Ok(counter(3.0))),
            _value: PhantomData,
        })
        .unwrap()
        .erased();
        let v2 = define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                migrate: Some(Arc::new(|value, _from| {
                    Ok(Json::from(json!({ "count": count_of(&value), "v2": true })))
                })),
                ..common("test.retention.versioned", 2)
            },
            semantics: DocumentSemantics::Session,
            initial: Arc::new(|| Ok(Json::from(json!({ "count": 0, "v2": true })))),
            _value: PhantomData,
        })
        .unwrap()
        .erased();
        let opened = open(0.0);
        let session = &opened.session;
        {
            let v1 = v1.clone();
            commit(session, move |tx| {
                async move {
                    tx.doc(&v1, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let watch = session
            .watch_doc(&v1, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot(session, &v2, DocArgs::session()).await,
            Some(json!({ "count": 3, "v2": true }))
        );
        settle_line(session).await;
        assert_eq!(opened.sizes().cached, 1);
        watch.stop().await;
        eventually(|| {
            async {
                settle_line(session).await;
                opened.sizes().cached == 0
            }
            .boxed()
        })
        .await;
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn queues_one_sweep_job_not_one_per_document_while_a_commit_holds_the_line() {
        let opened = open(0.0);
        let session = &opened.session;
        let mut conversation_ids: Vec<ConversationId> = Vec::new();
        for _ in 0..50 {
            let id = create_conversation(session).await;
            bump(session, id).await;
            conversation_ids.push(id);
        }
        eventually(|| {
            async {
                settle_line(session).await;
                session.document_cache_sizes().cached == 0
            }
            .boxed()
        })
        .await;
        let before = session.document_cache_sizes().sweeps;
        // One commit loads 50 evicted documents from storage, each touched as it loads; the sweep job stays pending
        // while the line is held.
        commit(session, move |tx| {
            async move {
                for id in conversation_ids {
                    let draft = tx.doc(&counter_doc(), DocArgs::owned(id), None).await?;
                    add(&draft, 1.0)?;
                    tokio::task::yield_now().await;
                }
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        settle_line(session).await;
        assert_eq!(session.document_cache_sizes().cached, 0);
        assert!(session.document_cache_sizes().sweeps - before <= 2);
        session.close(&context()).await.unwrap();
    }
}
