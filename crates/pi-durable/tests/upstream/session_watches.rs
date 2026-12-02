//! Port of packages/durable/test/session-watches.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Documents are JSON values; drafts are Chord's explicit draft handles (`state.value = 1` is
//!   `draft.set("value", 1)`). Identity (`toBe`) of values and their subtrees is `Json::same`, of op batches
//!   `Arc::ptr_eq`.
//! - A listener that asserts records what it saw, and the case asserts after the delivery: a panic in a listener ends
//!   only the watch's spawned task, where upstream's failed `expect` rejects the listener.
//! - `stop()` returns a new future per call, so "second toBe first" checks that both resolve to the same end.
//! - The garbage collection cases (`--expose-gc`, `WeakRef`) hold `Weak` references to the `Arc`s upstream holds
//!   `WeakRef`s to: the value's subtree, the watch handle, the listener and the Session. A `collect()` yields to the
//!   runtime so spawned work that holds them finishes.
//! - A running watch holds its Session weakly (session.rs: the hosts hold a `Weak` reference to it), so the control
//!   of "retains neither its Session nor its listener" checks that a running watch keeps its listener, where upstream
//!   checks that it keeps its Session.
//! - An unloaded document reloads with the same content; MemoryStorage's values share their containers, so "continues
//!   after the tracker cache unloads" checks that the reload read storage, where upstream also checks that the reload
//!   is a new value.
//! - "takes the version of a recreation written by a newer definition, then its ops" runs its body after the open
//!   through `SessionImpl::run_on_core`, as upstream's runs on the Session's event loop: a caller off the core is only
//!   resumed before the core's next step (PORTING.md, "Runtime"), and the commit after `start()` must enter before
//!   the core runs the listener's first call.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use chord::context::{
    BACKGROUND_CONTEXT, Context, create_context_key, with_abort_signal, with_cancel,
    with_context_value,
};
use chord::delta::{Draft, Json, Op, apply_immutable};
use chord::json::JsonValue;
use chord::watch::{Listener, WatchCall, WatchEnd, WatchHandle};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::MemoryStorage;
use pi_durable::documents::{AnyDocToken, define_doc, define_doc_family};
use pi_durable::session::session::{SessionImpl, SessionOptions};
use pi_durable::session::transaction::Transaction;
use pi_durable::types::{
    CommonDocDefinition, ConversationId, DocArgs, DocDefinition, DocFamilyDefinition,
    DocumentCommitChange, DocumentFork, DocumentHistory, DocumentObserver, DocumentReader,
    DocumentSemantics, DocumentWatch, JsonObject, Session, StorageWrite,
};
use pi_js::AbortReason;
use pi_js::abort::AbortController;
use serde_json::json;

use crate::session_support::{
    TestSession, ValueCall, change, context, create_conversation, document_values, flush, message,
    on_value, open_test_session, plain_error,
};
use crate::task_support::{Deferred, deferred};

fn common(kind: &str, version: u32) -> CommonDocDefinition {
    CommonDocDefinition {
        kind: kind.to_owned(),
        version,
        migrate: None,
        checkpoint_when: Arc::new(|_, _, _| Ok(false)),
    }
}

fn define(
    common: CommonDocDefinition,
    semantics: DocumentSemantics,
    initial: JsonValue,
) -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common,
        semantics,
        initial: Arc::new(move || Ok(Json::from(initial.clone()))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

/// `type State = { value: number; items: string[]; retained: { label: string } }`.
static STATE_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define(
        common("watch.state", 1),
        DocumentSemantics::Session,
        json!({ "value": 0, "items": ["a", "b"], "retained": { "label": "stable" } }),
    )
});

/// `type Keys = { keys: Record<string, number> }`.
static KEYS_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define(
        common("watch.keys", 1),
        DocumentSemantics::Session,
        json!({ "keys": {} }),
    )
});

/// A migration that keeps `value` and sets `migrated`.
fn migrated_v2(kind: &str) -> CommonDocDefinition {
    CommonDocDefinition {
        migrate: Some(Arc::new(|value: JsonObject, _| {
            Ok(Json::from(
                json!({ "value": number(&value, "value"), "migrated": true }),
            ))
        })),
        ..common(kind, 2)
    }
}

fn type_error(error: chord::json::TypeError) -> AbortReason {
    AbortReason::error(error)
}

/// `draft[key] = value`.
fn set(draft: &Draft, key: &str, value: impl Into<Json>) -> Result<(), AbortReason> {
    draft.set(key, value).map_err(type_error)
}

/// `value[key]` as a number.
fn number(value: &Json, key: &str) -> f64 {
    value.get(key).and_then(Json::as_f64).expect("a number")
}

fn ops_json(ops: &[Op]) -> JsonValue {
    serde_json::to_value(ops).unwrap()
}

fn call_json(call: &WatchCall<JsonObject>) -> JsonValue {
    serde_json::to_value(call).unwrap()
}

fn value_call(value: &Json, ops: JsonValue, retired: bool) -> JsonValue {
    json!({ "kind": "value", "value": value.to_value(), "ops": ops, "retired": retired })
}

/// A commit whose callback gets the concrete transaction.
fn commit<T, F>(session: &SessionImpl, f: F) -> BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    session.commit_with(change(f), &context(), None, None)
}

/// `(await tx.doc(StateDoc)).value = value`.
async fn set_state_value(session: &SessionImpl, value: f64) {
    commit(session, move |tx| {
        async move {
            set(
                &tx.doc(&STATE_DOC, DocArgs::session(), None).await?,
                "value",
                value,
            )
        }
        .boxed()
    })
    .await
    .unwrap();
}

/// `tx.retireDoc(StateDoc)`.
async fn retire_state(session: &SessionImpl) {
    commit(session, |tx| {
        async move { tx.retire_doc(&STATE_DOC, DocArgs::session()).await }.boxed()
    })
    .await
    .unwrap();
}

async fn watch_state(session: &SessionImpl, watch_context: &Context) -> DocumentWatch {
    session
        .watch_doc(&STATE_DOC, DocArgs::session(), watch_context)
        .await
        .unwrap()
        .expect("the document exists")
}

/// A listener that records every call.
fn recording(calls: &Arc<Mutex<Vec<WatchCall<JsonObject>>>>) -> Listener<WatchCall<JsonObject>> {
    let calls = calls.clone();
    Arc::new(move |call, _| {
        calls.lock().push(call);
        async { Ok(()) }.boxed()
    })
}

/// A listener that does nothing.
fn noop() -> Listener<WatchCall<JsonObject>> {
    Arc::new(|_, _| async { Ok(()) }.boxed())
}

/// A listener of value calls.
fn values<L, Fut>(listener: L) -> Listener<WatchCall<JsonObject>>
where
    L: Fn(ValueCall<JsonObject>, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(on_value(listener))
}

/// A listener that records its delivery context, signals `entered`, and waits for `release`.
fn holding(
    entered: &Deferred,
    release: &Deferred,
    delivery_context: &Arc<Mutex<Option<Context>>>,
) -> Listener<WatchCall<JsonObject>> {
    let (entered, release, delivery_context) =
        (entered.clone(), release.clone(), delivery_context.clone());
    Arc::new(move |_change, delivered| {
        *delivery_context.lock() = Some(delivered);
        entered.resolve(());
        let release = release.clone();
        async move {
            let _ = release.promise.await;
            Ok(())
        }
        .boxed()
    })
}

/// The end of `closed`, or `None` while the watch is open.
fn end_of(watch: &DocumentWatch) -> Arc<Mutex<Option<WatchEnd>>> {
    let settled: Arc<Mutex<Option<WatchEnd>>> = Arc::default();
    let closed = watch.closed();
    let slot = settled.clone();
    tokio::spawn(async move {
        *slot.lock() = Some(closed.await);
    });
    settled
}

async fn create_state() -> TestSession {
    let harness = open_test_session();
    commit(&harness.session, |tx| {
        async move {
            tx.doc(&STATE_DOC, DocArgs::session(), None).await?;
            Ok(())
        }
        .boxed()
    })
    .await
    .unwrap();
    harness
}

/// Yields until spawned work that may hold what the case watches has finished.
async fn collect() {
    for _ in 0..5 {
        flush().await;
    }
}

mod session_document_watches {
    use super::*;

    #[tokio::test]
    async fn never_creates_an_absent_document() {
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        let commits = storage.commit_count();
        assert!(
            session
                .watch_doc(&STATE_DOC, DocArgs::session(), &context())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(storage.mint_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn keeps_the_acquisition_revision_until_start_then_delivers_the_commits_since_in_one_call()
     {
        let test = create_state().await;
        let (session, publications) = (&test.session, &test.publications);
        let watch = watch_state(session, &context()).await;
        let initial = watch.value();
        set_state_value(session, 1.0).await;
        flush().await;
        let first_published = document_values(&publications.last())[0].clone();
        set_state_value(session, 2.0).await;
        flush().await;
        let second_published = document_values(&publications.last())[0].clone();
        assert!(watch.value().same(&initial));

        let inline = Arc::new(AtomicBool::new(true));
        // A delivery, whether it ran inline, and whether `watch.value` was its value.
        type Delivery = (Json, Arc<[Op]>, bool, bool);
        let deliveries: Arc<Mutex<Vec<Delivery>>> = Arc::default();
        {
            let (inline, deliveries) = (inline.clone(), deliveries.clone());
            let handle: Weak<dyn WatchHandle<JsonObject>> = Arc::downgrade(&watch);
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    let current = handle
                        .upgrade()
                        .is_some_and(|watch| watch.value().same(&call.value));
                    deliveries.lock().push((
                        call.value,
                        call.ops,
                        inline.load(Ordering::SeqCst),
                        current,
                    ));
                    async { Ok(()) }
                }))
                .unwrap();
        }
        inline.store(false, Ordering::SeqCst);
        assert_eq!(deliveries.lock().len(), 0);
        flush().await;
        // Both commits set `value`: folded, the second set replaces the first.
        let DocumentCommitChange::Change { ops: first_ops, .. } = &first_published else {
            unreachable!()
        };
        assert_eq!(ops_json(first_ops), json!([["s", ["value"], 1]]));
        let DocumentCommitChange::Change {
            value: second_value,
            ops: second_ops,
            ..
        } = &second_published
        else {
            unreachable!()
        };
        {
            let deliveries = deliveries.lock();
            assert_eq!(deliveries.len(), 1);
            let (value, ops, was_inline, current) = &deliveries[0];
            assert!(!was_inline);
            assert!(current);
            assert_eq!(value, second_value);
            assert_eq!(ops_json(ops), ops_json(second_ops));
            assert!(value.same(second_value));
        }
        assert_eq!(number(&initial, "value"), 0.0);

        // A listener that keeps up gets each commit's ops as published.
        set_state_value(session, 3.0).await;
        flush().await;
        let third_published = document_values(&publications.last())[0].clone();
        let DocumentCommitChange::Change {
            value: third_value,
            ops: third_ops,
            ..
        } = &third_published
        else {
            unreachable!()
        };
        {
            let deliveries = deliveries.lock();
            assert_eq!(deliveries.len(), 2);
            let (value, ops, was_inline, current) = &deliveries[1];
            assert!(!was_inline);
            assert!(current);
            assert!(value.same(third_value));
            assert!(Arc::ptr_eq(ops, third_ops));
        }
        watch.stop().await;
    }

    #[tokio::test]
    async fn serializes_callbacks_and_folds_the_commits_made_while_one_is_in_flight_into_the_next()
    {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let seen: Arc<Mutex<Vec<f64>>> = Arc::default();
        let batches: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        {
            let (entered, release, seen, batches, active, max_active) = (
                entered.clone(),
                release.clone(),
                seen.clone(),
                batches.clone(),
                active.clone(),
                max_active.clone(),
            );
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_active.fetch_max(now, Ordering::SeqCst);
                    let count = {
                        let mut seen = seen.lock();
                        seen.push(number(&call.value, "value"));
                        seen.len()
                    };
                    batches.lock().push(ops_json(&call.ops));
                    let (entered, release, active) =
                        (entered.clone(), release.clone(), active.clone());
                    async move {
                        if count == 1 {
                            entered.resolve(());
                            let _ = release.promise.await;
                        }
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    }
                }))
                .unwrap();
        }
        set_state_value(session, 1.0).await;
        let _ = entered.promise.clone().await;
        for value in 2..=20 {
            set_state_value(session, f64::from(value)).await;
        }
        assert_eq!(*seen.lock(), vec![1.0]);
        release.resolve(());
        flush().await;
        assert_eq!(max_active.load(Ordering::SeqCst), 1);
        assert_eq!(*seen.lock(), vec![1.0, 20.0]);
        assert_eq!(batches.lock()[1], json!([["s", ["value"], 20]]));
        watch.stop().await;
    }

    #[tokio::test]
    async fn allows_a_listener_to_initiate_a_later_session_commit() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let completed = deferred::<()>();
        let seen: Arc<Mutex<Vec<f64>>> = Arc::default();
        {
            let (completed, seen) = (completed.clone(), seen.clone());
            let weak = Arc::downgrade(session);
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    let current = number(&call.value, "value");
                    seen.lock().push(current);
                    let (completed, weak) = (completed.clone(), weak.clone());
                    async move {
                        if current == 1.0 {
                            let session = weak.upgrade().expect("the Session is open");
                            set_state_value(&session, 2.0).await;
                        } else {
                            completed.resolve(());
                        }
                        Ok(())
                    }
                }))
                .unwrap();
        }
        set_state_value(session, 1.0).await;
        let _ = completed.promise.clone().await;
        assert_eq!(*seen.lock(), vec![1.0, 2.0]);
        watch.stop().await;
    }

    #[tokio::test]
    async fn folds_101_pending_commits_of_one_field_into_one_set() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        for value in 1..=101 {
            set_state_value(session, f64::from(value)).await;
        }
        let deliveries: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let deliveries = deliveries.clone();
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    deliveries
                        .lock()
                        .push(json!({ "value": call.value.get("value").unwrap().to_value(), "ops": ops_json(&call.ops) }));
                    async { Ok(()) }
                }))
                .unwrap();
        }
        flush().await;
        assert_eq!(
            *deliveries.lock(),
            vec![json!({ "value": 101, "ops": [["s", ["value"], 101]] })]
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn replaces_the_root_once_more_than_10_000_ops_are_pending_after_folding() {
        let test = open_test_session();
        let session = &test.session;
        commit(session, |tx| {
            async move {
                tx.doc(&KEYS_DOC, DocArgs::session(), None).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let watch = session
            .watch_doc(&KEYS_DOC, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        // Sets of distinct keys, in commits small enough to stay ops: 4,000 + 4,000 + 2,001 pending ops.
        for (from, to) in [(0, 4_000), (4_000, 8_000), (8_000, 10_001)] {
            commit(session, move |tx| {
                async move {
                    let state = tx.doc(&KEYS_DOC, DocArgs::session(), None).await?;
                    let keys = state.at("keys").map_err(type_error)?;
                    for index in from..to {
                        set(&keys, &format!("k{index}"), f64::from(index))?;
                    }
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let deliveries: Arc<Mutex<Vec<Batch>>> = Arc::default();
        {
            let deliveries = deliveries.clone();
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    deliveries.lock().push((call.value, call.ops));
                    async { Ok(()) }
                }))
                .unwrap();
        }
        flush().await;
        let current = watch.value();
        {
            let deliveries = deliveries.lock();
            assert_eq!(deliveries.len(), 1);
            assert_eq!(deliveries[0].0, current);
            assert_eq!(
                ops_json(&deliveries[0].1),
                json!([["r", current.to_value()]])
            );
        }
        assert_eq!(
            current.get("keys").unwrap().as_object().unwrap().len(),
            10_001
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn never_folds_the_in_flight_frame_into_the_next_call() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let deliveries: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let (entered, release, deliveries) =
                (entered.clone(), release.clone(), deliveries.clone());
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    let count = {
                        let mut deliveries = deliveries.lock();
                        deliveries
                            .push(json!({ "value": call.value.get("value").unwrap().to_value(), "ops": ops_json(&call.ops) }));
                        deliveries.len()
                    };
                    let (entered, release) = (entered.clone(), release.clone());
                    async move {
                        if count == 1 {
                            entered.resolve(());
                            let _ = release.promise.await;
                        }
                        Ok(())
                    }
                }))
                .unwrap();
        }
        set_state_value(session, 1.0).await;
        let _ = entered.promise.clone().await;
        for value in 2..=102 {
            set_state_value(session, f64::from(value)).await;
        }
        release.resolve(());
        flush().await;
        let deliveries = deliveries.lock().clone();
        assert_eq!(deliveries[0]["value"], json!(1));
        assert_eq!(
            deliveries[1],
            json!({ "value": 102, "ops": [["s", ["value"], 102]] })
        );
        assert_eq!(deliveries.len(), 2);
        watch.stop().await;
    }

    #[tokio::test]
    async fn folds_a_retirement_into_the_pending_commits_call_which_reports_it_with_the_last_value_and_goes_on()
     {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        for value in 1..=100 {
            set_state_value(session, f64::from(value)).await;
        }
        let last = session
            .snapshot(&STATE_DOC, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        retire_state(session).await;
        let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
        watch.start(recording(&changes)).unwrap();
        flush().await;
        {
            let changes = changes.lock();
            assert_eq!(
                changes.iter().map(call_json).collect::<Vec<_>>(),
                vec![value_call(&last, json!([["s", ["value"], 100]]), true)]
            );
            let WatchCall::Value { value, .. } = &changes[0] else {
                unreachable!()
            };
            assert!(value.same(&last));
        }
        assert!(watch.value().same(&last));
        set_state_value(session, 7.0).await;
        flush().await;
        let mut expected = last.to_value();
        expected["value"] = json!(7);
        assert_eq!(
            call_json(&changes.lock()[1]),
            json!({ "kind": "value", "value": expected, "ops": [["r", expected]], "retired": false })
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn delivers_replayable_structural_no_op_commits_instead_of_suppressing_them() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let initial = watch.value();
        commit(session, |tx| {
            async move {
                let state = tx.doc(&STATE_DOC, DocArgs::session(), None).await?;
                let items = state.at("items").map_err(type_error)?;
                let first = items.shift().map_err(type_error)?.expect("an item");
                items.unshift([first]).map_err(type_error)?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let newest = session
            .snapshot(&STATE_DOC, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        assert!(!newest.same(&initial));
        assert_eq!(newest, initial);
        let batches: Arc<Mutex<Vec<NewestBatch>>> = Arc::default();
        {
            let (batches, newest) = (batches.clone(), newest.clone());
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    batches.lock().push((call.ops, call.value.same(&newest)));
                    async { Ok(()) }
                }))
                .unwrap();
        }
        flush().await;
        {
            let batches = batches.lock();
            assert_eq!(batches.len(), 1);
            assert!(batches[0].1);
            assert!(!batches[0].0.is_empty());
        }
        watch.stop().await;
    }

    #[tokio::test]
    async fn preserves_commit_context_values_without_inheriting_producer_cancellation() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let key = create_context_key::<String>("watch-test");
        let parent_controller = AbortController::new();
        let commit_context = with_context_value(
            &key,
            "newest-commit".to_owned(),
            &with_abort_signal(parent_controller.signal(), &BACKGROUND_CONTEXT),
        );
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let delivery_context: Arc<Mutex<Option<Context>>> = Arc::default();
        watch
            .start(holding(&entered, &release, &delivery_context))
            .unwrap();
        session
            .commit_with(
                change(|tx| {
                    async move {
                        set(
                            &tx.doc(&STATE_DOC, DocArgs::session(), None).await?,
                            "value",
                            1.0,
                        )
                    }
                    .boxed()
                }),
                &commit_context,
                None,
                None,
            )
            .await
            .unwrap();
        let _ = entered.promise.clone().await;
        let delivered = delivery_context.lock().clone().expect("delivered");
        assert_eq!(
            delivered.value(&key).map(String::as_str),
            Some("newest-commit")
        );
        assert!(delivered.abort_signal().is_none());
        parent_controller.abort(Some(AbortReason::value("caller finished".to_owned())));
        let stopped = watch.stop();
        assert_eq!(stopped.await, WatchEnd::Stopped);
        assert!(delivered.abort_signal().is_none());
        release.resolve(());
    }

    #[tokio::test]
    async fn keeps_earlier_immutable_revisions_stable() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let initial = watch.value();
        let delivered: Arc<Mutex<Option<Json>>> = Arc::default();
        {
            let delivered = delivered.clone();
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    *delivered.lock() = Some(call.value);
                    async { Ok(()) }
                }))
                .unwrap();
        }
        set_state_value(session, 1.0).await;
        flush().await;
        let delivered = delivered.lock().clone().expect("delivered");
        assert!(delivered.same(&watch.value()));
        assert!(!delivered.same(&initial));
        assert!(
            delivered
                .get("retained")
                .unwrap()
                .same(initial.get("retained").unwrap())
        );
        assert_eq!(number(&initial, "value"), 0.0);
        watch.stop().await;
    }

    #[tokio::test]
    async fn reports_a_change_and_a_retirement_in_one_commit_as_the_retirement_with_the_value_it_was_given_before()
     {
        let test = create_state().await;
        let (session, storage) = (&test.session, &test.storage);
        let watch = watch_state(session, &context()).await;
        let before = watch.value();
        let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
        watch.start(recording(&changes)).unwrap();
        commit(session, |tx| {
            async move {
                set(
                    &tx.doc(&STATE_DOC, DocArgs::session(), None).await?,
                    "value",
                    5.0,
                )?;
                tx.retire_doc(&STATE_DOC, DocArgs::session()).await
            }
            .boxed()
        })
        .await
        .unwrap();
        flush().await;
        // Storage got the change, then the retirement; the commit publishes the retirement only.
        let types: Vec<&str> = storage
            .last_commit()
            .iter()
            .map(|write| match write {
                StorageWrite::DocumentChange { .. } => "document.change",
                StorageWrite::DocumentRetire { .. } => "document.retire",
                _ => "other",
            })
            .collect();
        assert_eq!(types, vec!["document.change", "document.retire"]);
        let changes = changes.lock().clone();
        assert_eq!(
            changes.iter().map(call_json).collect::<Vec<_>>(),
            vec![value_call(&before, json!([]), true)]
        );
        let WatchCall::Value { value, .. } = &changes[0] else {
            unreachable!()
        };
        assert!(value.same(&before));
        watch.stop().await;
    }

    #[tokio::test]
    async fn follows_its_address_across_a_retirement_and_a_recreation_in_one_commit_in_one_call() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let settled = end_of(&watch);
        let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
        watch.start(recording(&changes)).unwrap();
        commit(session, |tx| {
            async move {
                tx.retire_doc(&STATE_DOC, DocArgs::session()).await?;
                set(
                    &tx.doc(&STATE_DOC, DocArgs::session(), None).await?,
                    "value",
                    10.0,
                )
            }
            .boxed()
        })
        .await
        .unwrap();
        flush().await;
        let recreated = session
            .snapshot(&STATE_DOC, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(changes.lock().len(), 1);
        assert_eq!(
            call_json(&changes.lock()[0]),
            value_call(&recreated, json!([["r", recreated.to_value()]]), true)
        );
        set_state_value(session, 11.0).await;
        flush().await;
        assert_eq!(
            call_json(&changes.lock()[1]),
            value_call(&watch.value(), json!([["s", ["value"], 11]]), false)
        );
        assert_eq!(number(&watch.value(), "value"), 11.0);
        assert!(settled.lock().is_none());
        watch.stop().await;
    }

    #[tokio::test]
    async fn session_close_discards_retirement_buffered_before_start() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let baseline = watch.value();
        retire_state(session).await;
        session.close(&context()).await.unwrap();
        assert_eq!(watch.closed().await, WatchEnd::Ended);
        assert!(watch.value().same(&baseline));
        let error = watch.start(noop()).unwrap_err();
        assert!(error.to_string().contains("stopped"), "{error}");
    }

    #[tokio::test]
    async fn session_close_discards_retirement_behind_an_in_flight_callback() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let seen: Arc<Mutex<Vec<f64>>> = Arc::default();
        {
            let (entered, release, seen) = (entered.clone(), release.clone(), seen.clone());
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    seen.lock().push(number(&call.value, "value"));
                    entered.resolve(());
                    let release = release.clone();
                    async move {
                        let _ = release.promise.await;
                        Ok(())
                    }
                }))
                .unwrap();
        }
        set_state_value(session, 1.0).await;
        let _ = entered.promise.clone().await;
        retire_state(session).await;
        session.close(&context()).await.unwrap();
        assert_eq!(watch.closed().await, WatchEnd::Ended);
        release.resolve(());
        flush().await;
        assert_eq!(*seen.lock(), vec![1.0]);
    }

    #[tokio::test]
    async fn supports_idempotent_stop_and_rejects_repeated_or_late_start() {
        let test = create_state().await;
        let session = &test.session;
        let started = watch_state(session, &context()).await;
        started.start(noop()).unwrap();
        let error = started.start(noop()).unwrap_err();
        assert!(error.to_string().contains("already started"), "{error}");
        let first = started.stop();
        let second = started.stop();
        assert_eq!(second.await, WatchEnd::Stopped);
        assert_eq!(first.await, WatchEnd::Stopped);

        let stopped = watch_state(session, &context()).await;
        stopped.stop().await;
        let error = stopped.start(noop()).unwrap_err();
        assert!(error.to_string().contains("stopped"), "{error}");
    }

    #[tokio::test]
    async fn cancels_acquisition_without_leaking_a_registered_watch() {
        let test = create_state().await;
        let (session, storage) = (&test.session, &test.storage);
        session.unload_documents().await.unwrap();
        let gate = storage.hold_find_document();
        let child = with_cancel(&context());
        let acquisition = session.watch_doc(&STATE_DOC, DocArgs::session(), &child.context);
        gate.entered().await;
        child.cancel(Some(plain_error("cancel acquisition")));
        gate.release();
        match acquisition.await {
            Ok(_) => panic!("expected the acquisition to reject"),
            Err(error) => assert!(message(&error).contains("cancel acquisition"), "{error:?}"),
        }
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn cancels_future_delivery_without_aborting_an_in_flight_callback() {
        let test = create_state().await;
        let session = &test.session;
        let child = with_cancel(&context());
        let watch = watch_state(session, &child.context).await;
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let delivery_context: Arc<Mutex<Option<Context>>> = Arc::default();
        watch
            .start(holding(&entered, &release, &delivery_context))
            .unwrap();
        set_state_value(session, 1.0).await;
        let _ = entered.promise.clone().await;
        child.cancel(None);
        assert_eq!(watch.closed().await, WatchEnd::Aborted);
        assert!(
            delivery_context
                .lock()
                .as_ref()
                .unwrap()
                .abort_signal()
                .is_none()
        );
        release.resolve(());
    }

    #[tokio::test]
    async fn session_close_stops_future_delivery_without_joining_an_in_flight_callback() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let delivery_context: Arc<Mutex<Option<Context>>> = Arc::default();
        watch
            .start(holding(&entered, &release, &delivery_context))
            .unwrap();
        set_state_value(session, 1.0).await;
        let _ = entered.promise.clone().await;
        session.close(&context()).await.unwrap();
        assert!(
            delivery_context
                .lock()
                .as_ref()
                .unwrap()
                .abort_signal()
                .is_none()
        );
        assert_eq!(watch.closed().await, WatchEnd::Ended);
        release.resolve(());
    }

    #[tokio::test]
    async fn settles_listener_failure_on_only_the_affected_watch() {
        let test = create_state().await;
        let session = &test.session;
        let failed = watch_state(session, &context()).await;
        let healthy = watch_state(session, &context()).await;
        failed
            .start(Arc::new(|_, _| {
                async { Err(plain_error("listener failed")) }.boxed()
            }))
            .unwrap();
        let healthy_calls = Arc::new(AtomicUsize::new(0));
        {
            let healthy_calls = healthy_calls.clone();
            healthy
                .start(Arc::new(move |_, _| {
                    healthy_calls.fetch_add(1, Ordering::SeqCst);
                    async { Ok(()) }.boxed()
                }))
                .unwrap();
        }
        set_state_value(session, 1.0).await;
        let end = failed.closed().await;
        assert_eq!(end.kind(), "listener_error");
        if let WatchEnd::ListenerError { error } = &end {
            assert_eq!(message(error), "listener failed");
        }
        flush().await;
        assert_eq!(healthy_calls.load(Ordering::SeqCst), 1);
        healthy.stop().await;
    }

    #[tokio::test]
    async fn hydrates_migration_without_writing_and_observes_the_later_exact_edit() {
        let old = define(
            common("watch.migration", 1),
            DocumentSemantics::Session,
            json!({ "value": 3 }),
        );
        let current = define(
            migrated_v2("watch.migration"),
            DocumentSemantics::Session,
            json!({ "value": 0, "migrated": false }),
        );
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        {
            let old = old.clone();
            commit(session, move |tx| {
                async move {
                    tx.doc(&old, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        session.unload_documents().await.unwrap();
        let commits = storage.commit_count();
        let watch = session
            .watch_doc(&current, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            watch.value(),
            Json::from(json!({ "value": 3, "migrated": true }))
        );
        assert_eq!(storage.commit_count(), commits);
        let seen: Arc<Mutex<Vec<f64>>> = Arc::default();
        {
            let seen = seen.clone();
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    seen.lock().push(number(&call.value, "value"));
                    async { Ok(()) }
                }))
                .unwrap();
        }
        {
            let current = current.clone();
            commit(session, move |tx| {
                async move {
                    tx.doc(&current, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        flush().await;
        assert_eq!(*seen.lock(), Vec::<f64>::new());
        {
            let current = current.clone();
            commit(session, move |tx| {
                async move {
                    set(
                        &tx.doc(&current, DocArgs::session(), None).await?,
                        "value",
                        4.0,
                    )
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        flush().await;
        assert_eq!(*seen.lock(), vec![4.0]);
        watch.stop().await;
    }

    #[tokio::test]
    async fn can_replay_every_delivered_exact_operation_batch_from_the_acquisition_revision() {
        let test = create_state().await;
        let session = &test.session;
        let watch = watch_state(session, &context()).await;
        let replica = Arc::new(Mutex::new(watch.value()));
        let mismatches = Arc::new(AtomicUsize::new(0));
        {
            let (replica, mismatches) = (replica.clone(), mismatches.clone());
            watch
                .start(values(move |call: ValueCall<JsonObject>, _| {
                    let mut replica = replica.lock();
                    *replica = apply_immutable(&replica, &call.ops).expect("the ops apply");
                    if *replica != call.value {
                        mismatches.fetch_add(1, Ordering::SeqCst);
                    }
                    async { Ok(()) }
                }))
                .unwrap();
        }
        commit(session, |tx| {
            async move {
                let state = tx.doc(&STATE_DOC, DocArgs::session(), None).await?;
                set(&state, "value", 3.0)?;
                state
                    .at("items")
                    .map_err(type_error)?
                    .splice(0, 1, [])
                    .map_err(type_error)?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        flush().await;
        assert_eq!(mismatches.load(Ordering::SeqCst), 0);
        assert_eq!(*replica.lock(), watch.value());
        watch.stop().await;
    }

    #[tokio::test]
    async fn continues_after_the_tracker_cache_unloads() {
        let test = create_state().await;
        let (session, storage) = (&test.session, &test.storage);
        let watch = watch_state(session, &context()).await;
        let baseline = watch.value();
        let reads = storage.document_read_count.load(Ordering::SeqCst);
        session.unload_documents().await.unwrap();
        let reloaded = session
            .snapshot(&STATE_DOC, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reloaded, baseline);
        // MemoryStorage's values share their containers, so the reload is checked by its read of storage.
        assert!(storage.document_read_count.load(Ordering::SeqCst) > reads);
        watch.start(noop()).unwrap();
        set_state_value(session, 7.0).await;
        flush().await;
        assert_eq!(number(&watch.value(), "value"), 7.0);
        watch.stop().await;
    }

    #[tokio::test]
    async fn ignores_the_same_kind_in_another_conversation_and_under_another_family_key() {
        let notes = define(
            common("watch.scoped-notes", 1),
            DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
            json!({ "text": "" }),
        );
        let members = define_doc_family(DocFamilyDefinition::<JsonObject, JsonValue> {
            common: common("watch.members", 1),
            semantics: DocumentSemantics::Session,
            initial: Arc::new(|_seed: &JsonValue| Ok(Json::from(json!({ "text": "" })))),
            _value: PhantomData,
        })
        .unwrap()
        .erased();
        let test = open_test_session();
        let session = &test.session;
        let watched = create_conversation(session).await;
        let other = create_conversation(session).await;
        /// Sets `text` of the notes of `conversation` and of the member `key`.
        async fn write(
            session: &SessionImpl,
            notes: &AnyDocToken,
            members: &AnyDocToken,
            conversation: ConversationId,
            key: &str,
            text: &str,
        ) {
            let (notes, members, key, text) = (
                notes.clone(),
                members.clone(),
                key.to_owned(),
                text.to_owned(),
            );
            commit(session, move |tx| {
                async move {
                    set(
                        &tx.doc(&notes, DocArgs::owned(conversation), None).await?,
                        "text",
                        text.as_str(),
                    )?;
                    set(
                        &tx.doc(&members, DocArgs::key(key), Some(JsonValue::Null))
                            .await?,
                        "text",
                        text.as_str(),
                    )
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        write(session, &notes, &members, watched, "watched", "a").await;
        let notes_watch = session
            .watch_doc(&notes, DocArgs::owned(watched), &context())
            .await
            .unwrap()
            .unwrap();
        let member_watch = session
            .watch_doc(&members, DocArgs::key("watched"), &context())
            .await
            .unwrap()
            .unwrap();
        let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
        notes_watch.start(recording(&changes)).unwrap();
        member_watch.start(recording(&changes)).unwrap();
        // The same kinds at other addresses: created, changed, retired, and created again.
        write(session, &notes, &members, other, "other", "other").await;
        {
            let (notes, members) = (notes.clone(), members.clone());
            commit(session, move |tx| {
                async move {
                    tx.retire_doc(&notes, DocArgs::owned(other)).await?;
                    tx.retire_doc(&members, DocArgs::key("other")).await
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        write(session, &notes, &members, other, "other", "again").await;
        flush().await;
        assert!(changes.lock().is_empty());
        assert_eq!(session.document_cache_sizes().attached, 2);
        notes_watch.stop().await;
        member_watch.stop().await;
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn takes_the_version_of_a_recreation_written_by_a_newer_definition_then_its_ops() {
        let old = define(
            common("watch.recreated-version", 1),
            DocumentSemantics::Session,
            json!({ "value": 1 }),
        );
        let current = define(
            migrated_v2("watch.recreated-version"),
            DocumentSemantics::Session,
            json!({ "value": 0, "migrated": false }),
        );
        let test = open_test_session();
        // The body runs on the Session's core, as upstream's runs on its event loop: the commit after `start()`
        // enters before the core runs the listener's first call.
        let on_core = test.session.clone();
        on_core
            .run_on_core(move || async move {
                let session = &test.session;
                {
                    let old = old.clone();
                    commit(session, move |tx| {
                        async move {
                            tx.doc(&old, DocArgs::session(), None).await?;
                            Ok(())
                        }
                        .boxed()
                    })
                    .await
                    .unwrap();
                }
                let watch = session
                    .watch_doc(&old, DocArgs::session(), &context())
                    .await
                    .unwrap()
                    .unwrap();
                let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
                watch.start(recording(&changes)).unwrap();
                {
                    let current = current.clone();
                    commit(session, move |tx| {
                        async move {
                            tx.retire_doc(&current, DocArgs::session()).await?;
                            set(
                                &tx.doc(&current, DocArgs::session(), None).await?,
                                "value",
                                5.0,
                            )
                        }
                        .boxed()
                    })
                    .await
                    .unwrap();
                }
                flush().await;
                {
                    let current = current.clone();
                    commit(session, move |tx| {
                        async move {
                            set(
                                &tx.doc(&current, DocArgs::session(), None).await?,
                                "value",
                                6.0,
                            )
                        }
                        .boxed()
                    })
                    .await
                    .unwrap();
                }
                flush().await;
                assert_eq!(
                    changes.lock().iter().map(call_json).collect::<Vec<_>>(),
                    vec![
                        json!({
                            "kind": "value",
                            "value": { "value": 5, "migrated": false },
                            "ops": [["r", { "value": 5, "migrated": false }]],
                            "retired": true,
                        }),
                        json!({
                            "kind": "value",
                            "value": { "value": 6, "migrated": false },
                            "ops": [["s", ["value"], 6]],
                            "retired": false,
                        }),
                    ]
                );
                watch.stop().await;
                session.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn keeps_no_earlier_incarnation_alive_after_a_retirement_and_a_recreation_while_it_goes_on()
     {
        /// Watch the document, retire and recreate it, and deliver the new value; `drop` then unloads the cache.
        async fn follow(
            session: &SessionImpl,
            drop: bool,
        ) -> (DocumentWatch, Weak<JsonObjectMembers>) {
            commit(session, |tx| {
                async move {
                    set(
                        &tx.doc(&STATE_DOC, DocArgs::session(), None).await?,
                        "retained",
                        Json::from(json!({ "label": "first incarnation" })),
                    )
                }
                .boxed()
            })
            .await
            .unwrap();
            let watch = watch_state(session, &context()).await;
            let first = match watch.value().get("retained") {
                Some(Json::Object(members)) => Arc::downgrade(members),
                other => panic!("expected an object, got {other:?}"),
            };
            watch.start(noop()).unwrap();
            commit(session, |tx| {
                async move {
                    tx.retire_doc(&STATE_DOC, DocArgs::session()).await?;
                    set(
                        &tx.doc(&STATE_DOC, DocArgs::session(), None).await?,
                        "value",
                        2.0,
                    )
                }
                .boxed()
            })
            .await
            .unwrap();
            flush().await;
            if drop {
                session.unload_documents().await.unwrap();
            }
            (watch, first)
        }
        // Retention 0 evicts the retired incarnation at once; the default keeps the cache until it is unloaded.
        for (retention, drop) in [(0.0, false), (600_000.0, true)] {
            let session = SessionImpl::new(
                Arc::new(MemoryStorage::new()),
                SessionOptions {
                    document_retention_ms: Some(Arc::new(move || Ok(Some(retention)))),
                    ..SessionOptions::default()
                },
            );
            let (watch, first) = follow(&session, drop).await;
            collect().await;
            assert_eq!(number(&watch.value(), "value"), 2.0);
            assert_eq!(
                watch.value().get("retained").unwrap().to_value(),
                json!({ "label": "stable" })
            );
            assert!(first.upgrade().is_none());
            watch.stop().await;
            session.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn keeps_a_watch_of_a_retired_conversation_document_until_it_is_stopped_then_nothing_of_it()
     {
        let notes = define(
            common("watch.notes", 1),
            DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
            json!({ "text": "" }),
        );
        let test = open_test_session();
        let session = &test.session;
        let conversation_id = create_conversation(session).await;
        type Acquired = (
            Weak<dyn WatchHandle<JsonObject>>,
            Weak<
                dyn Fn(
                        WatchCall<JsonObject>,
                        Context,
                    ) -> BoxFuture<'static, Result<(), AbortReason>>
                    + Send
                    + Sync,
            >,
        );
        // A started watch of a document that is then retired; `stop` says whether to stop it before returning.
        let acquire = |stop: bool| {
            let notes = notes.clone();
            async move {
                {
                    let notes = notes.clone();
                    commit(session, move |tx| {
                        async move {
                            set(
                                &tx.doc(&notes, DocArgs::owned(conversation_id), None)
                                    .await?,
                                "text",
                                "kept",
                            )
                        }
                        .boxed()
                    })
                    .await
                    .unwrap();
                }
                let watch = session
                    .watch_doc(&notes, DocArgs::owned(conversation_id), &context())
                    .await
                    .unwrap()
                    .unwrap();
                let listener = noop();
                watch.start(listener.clone()).unwrap();
                {
                    let notes = notes.clone();
                    commit(session, move |tx| {
                        async move { tx.retire_doc(&notes, DocArgs::owned(conversation_id)).await }
                            .boxed()
                    })
                    .await
                    .unwrap();
                }
                flush().await;
                if stop {
                    watch.stop().await;
                }
                let acquired: Acquired = (Arc::downgrade(&watch), Arc::downgrade(&listener));
                acquired
            }
        };
        // A watch follows its address, so a forgotten one stays until it is stopped or the Session ends.
        let forgotten = acquire(false).await;
        collect().await;
        let kept = forgotten.0.upgrade();
        assert!(kept.is_some());
        kept.unwrap().stop().await;

        let stopped = acquire(true).await;
        collect().await;
        assert!(stopped.0.upgrade().is_none());
        assert!(stopped.1.upgrade().is_none());
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn retains_neither_its_session_nor_its_listener_once_stopped_while_still_referenced() {
        type Acquired = (
            DocumentWatch,
            Weak<SessionImpl>,
            Weak<
                dyn Fn(
                        WatchCall<JsonObject>,
                        Context,
                    ) -> BoxFuture<'static, Result<(), AbortReason>>
                    + Send
                    + Sync,
            >,
        );
        /// A watch of a Session nothing else references; `stop` says whether to stop it before returning.
        async fn acquire(stop: bool) -> Acquired {
            // No eviction timer, so nothing but the watch can keep the Session alive.
            let session = SessionImpl::new(
                Arc::new(MemoryStorage::new()),
                SessionOptions {
                    document_retention_ms: Some(Arc::new(|| Ok(Some(f64::INFINITY)))),
                    set_timer: Some(Arc::new(|_, _, _| Ok(Some(Box::new(|| {}) as _)))),
                    ..SessionOptions::default()
                },
            );
            commit(&session, |tx| {
                async move {
                    tx.doc(&STATE_DOC, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
            let watch = watch_state(&session, &context()).await;
            let listener = noop();
            watch.start(listener.clone()).unwrap();
            set_state_value(&session, 1.0).await;
            flush().await;
            if stop {
                watch.stop().await;
            }
            (watch, Arc::downgrade(&session), Arc::downgrade(&listener))
        }

        // Control: a running watch keeps its Session, so the collection below is real.
        let running = acquire(false).await;
        collect().await;
        assert!(running.1.upgrade().is_some());
        running.0.stop().await;

        let stopped = acquire(true).await;
        collect().await;
        assert!(stopped.1.upgrade().is_none());
        assert!(stopped.2.upgrade().is_none());
        // What it delivered last stays readable.
        assert_eq!(number(&stopped.0.value(), "value"), 1.0);
        assert_eq!(stopped.0.closed().await, WatchEnd::Stopped);
    }
}

/// A delivered value and its ops.
type Batch = (Json, Arc<[Op]>);

/// A delivered batch's ops and whether its value was the newest snapshot.
type NewestBatch = (Arc<[Op]>, bool);

/// The members of a JSON object, which a `Json::Object` holds behind an `Arc`.
type JsonObjectMembers = chord::delta::JsonObject;
