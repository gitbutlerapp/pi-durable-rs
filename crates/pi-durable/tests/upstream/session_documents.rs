//! Port of packages/durable/test/session-documents.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Drafts are Chord's explicit draft handles (PORTING.md): `live.items.push("a")` is
//!   `live.at("items")?.push(...)`, `live.message = "x"` is `live.set("message", "x")`.
//! - Identity (`toBe`) of document values and their subtrees is `Json::same`. A draft handle has no identity, so where
//!   upstream checks that two acquisitions return the same draft, the case checks that they reach the same value.
//! - `liveInitCount` and `seeds` are per test (each test defines the documents it counts), as Rust runs the tests of a
//!   file in parallel.
//! - Upstream starts a Tx operation at the call; a Rust future starts at its first poll, so a case that starts
//!   operations without awaiting them polls each once at the point upstream calls it (`started`).
//! - Upstream's non-JSON values (`new Date()`, `undefined`) cannot be a `Json`; the strict JSON cases use `NaN`, the
//!   non-JSON value a `Json` can hold.
//! - A published delta's ops are an `Arc<[Op]>` and the admitted write's a `Vec<Op>`, so the case compares them by
//!   value; the payload of the `s` op is still the snapshot's own subtree.
//! - An unloaded document reloads with the same content; MemoryStorage's values share their containers, so the case
//!   checks that the reload read storage, where upstream checks that the reload is a new value.

use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chord::delta::{Draft, Json, Op, Seg};
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::documents::{AnyDocToken, define_doc, define_doc_family};
use pi_durable::errors::SessionFailed;
use pi_durable::ids::id_from_number;
use pi_durable::session::session::SessionImpl;
use pi_durable::session::transaction::Transaction;
use pi_durable::types::{
    CommitObserver, CommitPublication, CommonDocDefinition, ConversationId, DocArgs, DocDefinition,
    DocFamilyDefinition, DocumentAddress, DocumentCommitChange, DocumentContent, DocumentFork,
    DocumentHistory, DocumentPoint, DocumentReader, DocumentScope, DocumentSemantics, JsonObject,
    Session, Storage, StorageWrite, TaskRecord, TaskState,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{
    TestSession, assert_match_object, assert_throws, change, context, create_conversation,
    document_changes, document_values, flush, open_test_session, plain_error, started,
};

fn common(kind: &str, version: u32) -> CommonDocDefinition {
    CommonDocDefinition {
        kind: kind.to_owned(),
        version,
        migrate: None,
        checkpoint_when: Arc::new(|_, _, _| Ok(false)),
    }
}

/// `{ items: [], nested: { count: 0 }, other: { label: "x" } }`.
fn live_initial() -> JsonObject {
    Json::from(json!({ "items": [], "nested": { "count": 0 }, "other": { "label": "x" } }))
}

fn live_definition(
    version: u32,
    history: DocumentHistory,
    fork: DocumentFork,
    init_count: Option<Arc<AtomicUsize>>,
) -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common: common("test.live", version),
        semantics: DocumentSemantics::Conversation { history, fork },
        initial: Arc::new(move || {
            if let Some(count) = &init_count {
                count.fetch_add(1, Ordering::SeqCst);
            }
            Ok(live_initial())
        }),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

/// `LiveDoc`, counting its initializations in `init_count`.
fn live_doc_counting(init_count: Arc<AtomicUsize>) -> AnyDocToken {
    live_definition(
        1,
        DocumentHistory::Latest,
        DocumentFork::Initial,
        Some(init_count),
    )
}

fn live_doc() -> AnyDocToken {
    live_definition(1, DocumentHistory::Latest, DocumentFork::Initial, None)
}

fn rewindable_live_doc() -> AnyDocToken {
    live_definition(1, DocumentHistory::Rewindable, DocumentFork::AsOf, None)
}

fn live_doc_v2() -> AnyDocToken {
    live_definition(2, DocumentHistory::Latest, DocumentFork::Initial, None)
}

/// `type Counter = { count: number }`, Session-scoped.
fn counter_doc() -> AnyDocToken {
    counter_kind("test.counter", None)
}

fn counter_kind(kind: &str, init_count: Option<Arc<AtomicUsize>>) -> AnyDocToken {
    define_doc(DocDefinition::<JsonObject> {
        common: common(kind, 1),
        semantics: DocumentSemantics::Session,
        initial: Arc::new(move || {
            if let Some(count) = &init_count {
                count.fetch_add(1, Ordering::SeqCst);
            }
            Ok(Json::from(json!({ "count": 0 })))
        }),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

/// `type Member = { seed: string; hits: number }`, a Session family recording its seeds in `seeds`.
fn member_doc_recording(seeds: Arc<Mutex<Vec<String>>>) -> AnyDocToken {
    define_doc_family(DocFamilyDefinition::<JsonObject, String> {
        common: common("test.member", 1),
        semantics: DocumentSemantics::Session,
        initial: Arc::new(move |seed: &JsonValue| {
            let seed = seed.as_str().unwrap_or_default().to_owned();
            seeds.lock().push(seed.clone());
            Ok(Json::from(json!({ "seed": seed, "hits": 0 })))
        }),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

fn member_doc() -> AnyDocToken {
    member_doc_recording(Arc::default())
}

fn conv(conversation_id: ConversationId) -> DocArgs {
    DocArgs::owned(conversation_id)
}

fn error(error: chord::json::TypeError) -> AbortReason {
    AbortReason::error(error)
}

/// `draft.items.push(...items)`.
fn push_items(draft: &Draft, items: &[&str]) -> Result<(), AbortReason> {
    draft
        .at("items")
        .map_err(error)?
        .push(items.iter().map(|item| Json::from(*item)))
        .map_err(error)?;
    Ok(())
}

/// `draft.message = message`.
fn set_message(draft: &Draft, message: &str) -> Result<(), AbortReason> {
    draft.set("message", message).map_err(error)
}

/// `draft[key]++` of a number.
fn increment(draft: &Draft, key: &str) -> Result<(), AbortReason> {
    let value = draft
        .get(key)
        .map_err(error)?
        .and_then(|value| value.as_f64())
        .unwrap_or(0.0);
    draft.set(key, value + 1.0).map_err(error)
}

fn get<'a>(value: &'a Json, key: &str) -> &'a Json {
    value.get(key).unwrap_or(&Json::Null)
}

/// A snapshot of `token` at `args`.
async fn snapshot(
    session: &SessionImpl,
    token: &AnyDocToken,
    args: DocArgs,
) -> Result<Option<JsonObject>, AbortReason> {
    session.snapshot(token, args, &context()).await
}

/// A commit whose callback gets the concrete transaction.
fn commit<T, F>(session: &SessionImpl, f: F) -> BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    session.commit_with(change(f), &context(), None, None)
}

/// The document `type` of a write, as upstream's `write.type`.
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

fn count_type(writes: &[StorageWrite], kind: &str) -> usize {
    writes
        .iter()
        .filter(|write| write_type(write) == kind)
        .count()
}

fn record_of(change: &DocumentCommitChange) -> &pi_durable::types::DocumentRecord {
    match change {
        DocumentCommitChange::Change { record, .. }
        | DocumentCommitChange::Retire { record, .. }
        | DocumentCommitChange::Copy { record, .. } => record,
    }
}

/// The value and ops of a `kind: "change"` document change.
fn value_of(change: &DocumentCommitChange) -> (&Json, &Arc<[Op]>) {
    match change {
        DocumentCommitChange::Change { value, ops, .. } => (value, ops),
        other => panic!("expected a change, got {other:?}"),
    }
}

/// `setupLive()`: a test session with one conversation whose `LiveDoc` holds the items `a` and `b`.
async fn setup_live() -> (TestSession, ConversationId) {
    let harness = open_test_session();
    let conversation_id = create_conversation(&harness.session).await;
    commit(&harness.session, move |tx| {
        async move {
            let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
            push_items(&live, &["a", "b"])
        }
        .boxed()
    })
    .await
    .unwrap();
    (harness, conversation_id)
}

fn json_of(value: &impl serde::Serialize) -> JsonValue {
    serde_json::to_value(value).unwrap()
}

/// A record of a task that does not exist.
fn missing_task(conversation_id: ConversationId) -> TaskRecord {
    TaskRecord {
        trace: None,
        links: None,
        id: id_from_number(999),
        conversation_id,
        kind: "missing".to_owned(),
        version: 1,
        input: JsonValue::Null,
        owner: None,
        background: false,
        abort_requested: false,
        abort_reason: None,
        abandon_on_restart: None,
        state: TaskState::Pending {
            checkpoint: json!({ "phase": "start" }),
            wake: None,
        },
        started_at: None,
        ended_at: None,
        restarts: None,
        memos: None,
        key_order: Default::default(),
    }
}

/// A future upstream starts in a callback and awaits after it, kept across the commit.
type Pending = Arc<Mutex<Option<BoxFuture<'static, Result<Draft, AbortReason>>>>>;

async fn take_pending(pending: &Pending) -> Result<Draft, AbortReason> {
    let future = pending.lock().take().expect("the callback started it");
    future.await
}

mod session_document_transactions {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn creates_an_initial_base_on_first_access_and_adopts_it_after_storage_success() {
        let TestSession {
            session,
            storage,
            publications,
        } = open_test_session();
        let conversation_id = create_conversation(&session).await;
        commit(&session, move |tx| {
            async move {
                let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                set_message(&live, "hello")
            }
            .boxed()
        })
        .await
        .unwrap();
        let writes = storage.last_commit();
        assert_eq!(writes.len(), 1);
        assert_match_object(
            &json_of(&writes[0]),
            &json!({
                "type": "document.create",
                "record": {
                    "kind": "test.live",
                    "scope": { "kind": "conversation", "conversationId": conversation_id },
                    "history": "latest",
                    "fork": "initial",
                },
                "content": {
                    "kind": "base",
                    "version": 1,
                    "value": { "message": "hello", "items": [], "nested": { "count": 0 } },
                },
            }),
        );
        let snapshot = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot,
            Json::from(json!({
                "message": "hello",
                "items": [],
                "nested": { "count": 0 },
                "other": { "label": "x" },
            }))
        );
        flush().await;
        let publication = publications.last();
        let published = document_values(&publication).remove(0);
        let DocumentCommitChange::Change {
            record,
            value,
            conversation_id: published_conversation,
            ..
        } = &published
        else {
            panic!("expected a change");
        };
        assert_eq!(record.created_at, publication.seq);
        assert!(value.same(&snapshot));
        assert_eq!(*published_conversation, Some(conversation_id));
        let create = storage
            .last_admitted()
            .into_iter()
            .find_map(|write| match write {
                StorageWrite::DocumentCreate {
                    content: DocumentContent::Base { value, .. },
                    ..
                } => Some(value),
                _ => None,
            })
            .expect("a document.create was admitted");
        assert!(create.same(value));
    }

    #[tokio::test]
    async fn never_creates_on_snapshot_and_returns_undefined_when_absent() {
        let TestSession {
            session, storage, ..
        } = open_test_session();
        let conversation_id = create_conversation(&session).await;
        let before = storage.commit_count();
        assert_eq!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            snapshot(&session, &counter_doc(), DocArgs::session())
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            snapshot(&session, &member_doc(), DocArgs::key("k"))
                .await
                .unwrap(),
            None
        );
        assert_eq!(storage.commit_count(), before);
        assert_eq!(storage.mint_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn returns_shared_immutable_snapshots_and_keeps_prior_revisions_stable() {
        let (TestSession { session, .. }, conversation_id) = setup_live().await;
        let first = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        assert!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap()
                .unwrap()
                .same(&first)
        );
        commit(&session, move |tx| {
            async move {
                let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                live.at("nested")
                    .map_err(error)?
                    .set("count", 1.0)
                    .map_err(error)
            }
            .boxed()
        })
        .await
        .unwrap();
        let second = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        assert!(!second.same(&first));
        assert_eq!(*get(get(&first, "nested"), "count"), Json::from(0.0));
        assert_eq!(*get(get(&second, "nested"), "count"), Json::from(1.0));
        // Unchanged subtrees are structurally shared between immutable revisions.
        assert!(get(&second, "items").same(get(&first, "items")));
        assert!(get(&second, "other").same(get(&first, "other")));
    }

    #[tokio::test]
    async fn adopts_by_pointer_swap_and_shares_operation_payloads_with_the_published_revision() {
        let (
            TestSession {
                session,
                storage,
                publications,
            },
            conversation_id,
        ) = setup_live().await;
        commit(&session, move |tx| {
            async move {
                let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                live.set("other", Json::from(json!({ "label": "y" })))
                    .map_err(error)?;
                push_items(&live, &["c"])
            }
            .boxed()
        })
        .await
        .unwrap();
        flush().await;
        let snapshot = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        let published = document_values(&publications.last()).remove(0);
        let (value, ops) = value_of(&published);
        assert!(value.same(&snapshot));
        let admitted = storage
            .last_admitted()
            .into_iter()
            .find_map(|write| match write {
                StorageWrite::DocumentChange { content, .. } => Some(content),
                _ => None,
            })
            .expect("a document.change was admitted");
        let DocumentContent::Delta {
            ops: admitted_ops, ..
        } = admitted
        else {
            panic!("Expected delta");
        };
        assert_eq!(&ops[..], &admitted_ops[..]);
        let set = ops
            .iter()
            .find(|op| op.verb() == "s")
            .expect("a set op")
            .clone();
        let Op::Set(path, payload) = &set else {
            unreachable!("the verb is s");
        };
        assert_eq!(path, &vec![Seg::from("other")]);
        assert_eq!(*payload, Json::from(json!({ "label": "y" })));
        // Trusted immutability: the Session makes no second copy of operation payloads.
        assert!(payload.same(get(&snapshot, "other")));
    }

    #[tokio::test]
    async fn copies_assigned_values_per_placement() {
        let (TestSession { session, .. }, conversation_id) = setup_live().await;
        let mut value = json!({ "label": "shared" });
        let placed = Json::from(value.clone());
        commit(&session, move |tx| {
            async move {
                let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                live.set("other", placed.clone()).map_err(error)?;
                live.set("copy", placed).map_err(error)
            }
            .boxed()
        })
        .await
        .unwrap();
        value["label"] = json!("mutated");
        let snapshot = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            *get(&snapshot, "other"),
            Json::from(json!({ "label": "shared" }))
        );
        assert_eq!(
            *get(&snapshot, "copy"),
            Json::from(json!({ "label": "shared" }))
        );
        assert!(!get(&snapshot, "copy").same(get(&snapshot, "other")));
        assert_ne!(Json::from(value), *get(&snapshot, "other"));
    }

    #[tokio::test]
    async fn suppresses_writes_and_publications_for_empty_batches() {
        let (
            TestSession {
                session,
                storage,
                publications,
            },
            conversation_id,
        ) = setup_live().await;
        flush().await;
        let commits = storage.commit_count();
        let published = publications.len();
        commit(&session, move |tx| {
            async move {
                let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                live.at("nested")
                    .map_err(error)?
                    .set("count", 0.0)
                    .map_err(error)?;
                push_items(&live, &["z"])?;
                live.at("items").map_err(error)?.pop().map_err(error)?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        flush().await;
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(publications.len(), published);
    }

    #[tokio::test]
    async fn writes_and_publishes_replayable_nonempty_structural_no_ops() {
        let (
            TestSession {
                session,
                storage,
                publications,
            },
            conversation_id,
        ) = setup_live().await;
        let before = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        commit(&session, move |tx| {
            async move {
                let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                let items = live.at("items").map_err(error)?;
                let first = items.shift().map_err(error)?.unwrap();
                items.unshift([first]).map_err(error)?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        flush().await;
        let writes = storage.last_commit();
        assert_match_object(
            &json_of(&writes[0]),
            &json!({ "type": "document.change", "content": { "kind": "delta" } }),
        );
        let after = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after, before);
        assert!(!after.same(&before));
        let published = document_values(&publications.last()).remove(0);
        assert!(!value_of(&published).1.is_empty());
    }

    #[tokio::test]
    async fn revokes_escaped_drafts_when_the_callback_settles() {
        let (TestSession { session, .. }, conversation_id) = setup_live().await;
        let (escaped, items) = commit(&session, move |tx| {
            async move {
                let escaped = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                let items = escaped.at("items").map_err(error)?;
                set_message(&escaped, "inside")?;
                Ok((escaped, items))
            }
            .boxed()
        })
        .await
        .unwrap();
        assert!(escaped.get("message").is_err());
        assert!(escaped.set("message", "outside").is_err());
        assert!(items.len().is_err());
        assert!(items.push([Json::from("outside")]).is_err());
        assert_eq!(
            *get(
                &snapshot(&session, &live_doc(), conv(conversation_id))
                    .await
                    .unwrap()
                    .unwrap(),
                "message"
            ),
            Json::from("inside")
        );

        let returned = commit(&session, move |tx| {
            async move { tx.doc(&live_doc(), conv(conversation_id), None).await }.boxed()
        })
        .await
        .unwrap();
        assert!(returned.get("message").is_err());
    }

    #[tokio::test]
    async fn aborts_every_change_when_the_callback_fails() {
        let (
            TestSession {
                session, storage, ..
            },
            conversation_id,
        ) = setup_live().await;
        let before = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        let commits = storage.commit_count();
        assert_throws(
            commit(&session, move |tx| {
                async move {
                    let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                    let counter = tx.doc(&counter_doc(), DocArgs::session(), None).await?;
                    set_message(&live, "lost")?;
                    counter.set("count", 5.0).map_err(error)?;
                    Err::<(), _>(plain_error("callback failed"))
                }
                .boxed()
            })
            .await,
            "callback failed",
        );
        assert_eq!(storage.commit_count(), commits);
        assert!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap()
                .unwrap()
                .same(&before)
        );
        assert_eq!(
            snapshot(&session, &counter_doc(), DocArgs::session())
                .await
                .unwrap(),
            None
        );
        commit(&session, move |tx| {
            async move {
                set_message(
                    &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                    "kept",
                )
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            *get(
                &snapshot(&session, &live_doc(), conv(conversation_id))
                    .await
                    .unwrap()
                    .unwrap(),
                "message"
            ),
            Json::from("kept")
        );
    }

    #[tokio::test]
    async fn memoizes_concurrent_duplicate_acquisition_and_initializes_once() {
        let TestSession {
            session, storage, ..
        } = open_test_session();
        let conversation_id = create_conversation(&session).await;
        let live_init_count = Arc::new(AtomicUsize::new(0));
        let token = live_doc_counting(live_init_count.clone());
        let init_count = live_init_count.load(Ordering::SeqCst);
        let mints = storage.mint_count.load(Ordering::SeqCst);
        commit(&session, move |tx| {
            async move {
                let (first, second) = futures::join!(
                    tx.doc(&token, conv(conversation_id), None),
                    tx.doc(&token, conv(conversation_id), None)
                );
                let (first, second) = (first?, second?);
                let third = tx.doc(&token, conv(conversation_id), None).await?;
                set_message(&first, "once")?;
                // One draft: a write through the first is the value of the others.
                assert_eq!(second.get("message").unwrap(), Some(Json::from("once")));
                assert_eq!(third.get("message").unwrap(), Some(Json::from("once")));
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(live_init_count.load(Ordering::SeqCst), init_count + 1);
        assert_eq!(storage.mint_count.load(Ordering::SeqCst), mints + 1);
        assert_eq!(count_type(&storage.last_commit(), "document.create"), 1);
    }

    #[tokio::test]
    async fn uses_the_first_family_seed_and_ignores_seeds_for_existing_members() {
        let TestSession { session, .. } = open_test_session();
        let seeds = Arc::new(Mutex::new(Vec::new()));
        let token = member_doc_recording(seeds.clone());
        let member_token = token.clone();
        commit(&session, move |tx| {
            async move {
                let first = tx
                    .doc(&member_token, DocArgs::key("k"), Some(json!("first")))
                    .await?;
                let second = tx
                    .doc(&member_token, DocArgs::key("k"), Some(json!("second")))
                    .await?;
                increment(&first, "hits")?;
                assert_eq!(second.get("hits").unwrap(), Some(Json::from(1.0)));
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let member_token = token.clone();
        commit(&session, move |tx| {
            async move {
                increment(
                    &tx.doc(&member_token, DocArgs::key("k"), Some(json!("third")))
                        .await?,
                    "hits",
                )?;
                increment(
                    &tx.doc(&member_token, DocArgs::key("other"), Some(json!("fourth")))
                        .await?,
                    "hits",
                )
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(*seeds.lock(), vec!["first".to_owned(), "fourth".to_owned()]);
        assert_eq!(
            snapshot(&session, &token, DocArgs::key("k")).await.unwrap(),
            Some(Json::from(json!({ "seed": "first", "hits": 2 })))
        );
        assert_eq!(
            snapshot(&session, &token, DocArgs::key("other"))
                .await
                .unwrap(),
            Some(Json::from(json!({ "seed": "fourth", "hits": 1 })))
        );
    }

    #[tokio::test]
    async fn rejects_a_callback_that_succeeds_with_a_pending_acquisition_and_drains_it() {
        let (
            TestSession {
                session, storage, ..
            },
            conversation_id,
        ) = setup_live().await;
        session.unload_documents().await.unwrap();
        let gate = storage.hold_find_document();
        let commits = storage.commit_count();
        let pending: Pending = Arc::default();
        let stash = pending.clone();
        let mut commit = commit(&session, move |tx| {
            async move {
                let tx = tx.clone();
                let acquisition =
                    async move { tx.doc(&live_doc(), conv(conversation_id), None).await }.boxed();
                *stash.lock() = Some(started(acquisition).await);
                Ok(())
            }
            .boxed()
        });
        gate.entered().await;
        flush().await;
        // The line stays held until the late acquisition settles.
        assert!(futures::poll!(&mut commit).is_pending());
        gate.release();
        assert_throws(commit.await, "pending Tx operations");
        assert_throws(take_pending(&pending).await, "Transaction has settled");
        assert_eq!(storage.commit_count(), commits);
        session
            .commit_with(
                change(move |tx| {
                    async move {
                        set_message(
                            &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                            "after",
                        )
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            *get(
                &snapshot(&session, &live_doc(), conv(conversation_id))
                    .await
                    .unwrap()
                    .unwrap(),
                "message"
            ),
            Json::from("after")
        );
    }

    #[tokio::test]
    async fn does_not_initialize_or_mint_for_an_absent_acquisition_that_finishes_after_settlement()
    {
        let TestSession {
            session, storage, ..
        } = open_test_session();
        let initialized = Arc::new(AtomicUsize::new(0));
        let late_doc = counter_kind("test.late", Some(initialized.clone()));
        let gate = storage.hold_find_document();
        let mints = storage.mint_count.load(Ordering::SeqCst);
        let pending: Pending = Arc::default();
        let stash = pending.clone();
        // On the core, as upstream's test runs on the Session's event loop: the continuation after `gate.entered`
        // runs once the callback's synchronous part is done, so the release cannot reach the acquisition before the
        // callback returns. From the test's own thread it raced the callback's poll.
        let on_core = session.clone();
        let held = storage.clone();
        session
            .run_on_core(move || async move {
                let commit = commit(&on_core, move |tx| {
                    async move {
                        let tx = tx.clone();
                        let acquisition =
                            async move { tx.doc(&late_doc, DocArgs::session(), None).await }
                                .boxed();
                        *stash.lock() = Some(started(acquisition).await);
                        Ok(())
                    }
                    .boxed()
                });
                gate.entered().await;
                gate.release();
                assert_throws(commit.await, "pending Tx operations");
                assert_throws(take_pending(&pending).await, "Transaction has settled");
                assert_eq!(initialized.load(Ordering::SeqCst), 0);
                assert_eq!(held.mint_count.load(Ordering::SeqCst), mints);
            })
            .await;
    }

    #[tokio::test]
    async fn rejects_with_the_callback_error_when_it_fails_with_a_pending_acquisition() {
        let (
            TestSession {
                session, storage, ..
            },
            conversation_id,
        ) = setup_live().await;
        session.unload_documents().await.unwrap();
        let gate = storage.hold_find_document();
        let pending: Pending = Arc::default();
        let stash = pending.clone();
        // On the core, so the release cannot race the callback's poll (see the test above).
        let on_core = session.clone();
        session
            .run_on_core(move || async move {
                let commit = commit(&on_core, move |tx| {
                    async move {
                        let tx = tx.clone();
                        let acquisition =
                            async move { tx.doc(&live_doc(), conv(conversation_id), None).await }
                                .boxed();
                        *stash.lock() = Some(started(acquisition).await);
                        Err::<(), _>(plain_error("callback failed"))
                    }
                    .boxed()
                });
                gate.entered().await;
                gate.release();
                assert_throws(commit.await, "callback failed");
                assert_throws(take_pending(&pending).await, "Transaction has settled");
            })
            .await;
    }

    #[tokio::test]
    async fn rejects_tx_use_after_the_callback_settles() {
        let (TestSession { session, .. }, conversation_id) = setup_live().await;
        let captured = commit(&session, |tx| async move { Ok(tx.clone()) }.boxed())
            .await
            .unwrap();
        assert_throws(
            captured.doc(&live_doc(), conv(conversation_id), None).await,
            "Transaction has settled",
        );
        assert_throws(
            captured.conversation(conversation_id).await,
            "Transaction has settled",
        );
        assert_throws(
            captured.set_task(missing_task(conversation_id)),
            "Transaction has settled",
        );
    }

    #[tokio::test]
    async fn rejects_tokens_whose_semantics_or_version_disagree_with_the_stored_incarnation() {
        let (TestSession { session, .. }, conversation_id) = setup_live().await;
        assert_throws(
            snapshot(&session, &rewindable_live_doc(), conv(conversation_id)).await,
            "does not match the supplied definition semantics",
        );
        assert_throws(
            commit(&session, move |tx| {
                async move {
                    tx.doc(&rewindable_live_doc(), conv(conversation_id), None)
                        .await
                        .map(|_| ())
                }
                .boxed()
            })
            .await,
            "does not match the supplied definition semantics",
        );
        assert_throws(
            commit(&session, move |tx| {
                async move {
                    tx.doc(&live_doc_v2(), conv(conversation_id), None)
                        .await
                        .map(|_| ())
                }
                .boxed()
            })
            .await,
            "requires migration from version 1",
        );
    }

    #[tokio::test]
    async fn rejects_non_json_initializer_values_and_draft_placements_before_storage_admission() {
        let TestSession {
            session, storage, ..
        } = open_test_session();
        let conversation_id = create_conversation(&session).await;
        let date_doc = define_doc(DocDefinition::<JsonObject> {
            common: common("test.date", 1),
            semantics: DocumentSemantics::Session,
            initial: Arc::new(|| {
                let mut members = chord::delta::JsonObject::new();
                members.insert("at".to_owned(), Json::Number(f64::NAN));
                Ok(Json::object(members))
            }),
            _value: PhantomData,
        })
        .unwrap()
        .erased();
        assert_throws(
            commit(&session, move |tx| {
                async move {
                    tx.doc(&date_doc, DocArgs::session(), None)
                        .await
                        .map(|_| ())
                }
                .boxed()
            })
            .await,
            "strict JSON",
        );
        let commits = storage.commit_count();
        assert_throws(
            commit(&session, move |tx| {
                async move {
                    let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                    live.at("items")
                        .map_err(error)?
                        .push([Json::Number(f64::NAN)])
                        .map_err(error)?;
                    Ok(())
                }
                .boxed()
            })
            .await,
            "strict JSON",
        );
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn rolls_back_prepared_documents_when_batch_assembly_fails() {
        let (
            TestSession {
                session, storage, ..
            },
            conversation_id,
        ) = setup_live().await;
        commit(&session, |tx| {
            async move {
                tx.doc(&counter_doc(), DocArgs::session(), None)
                    .await?
                    .set("count", 1.0)
                    .map_err(error)
            }
            .boxed()
        })
        .await
        .unwrap();
        let live = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        let counter = snapshot(&session, &counter_doc(), DocArgs::session())
            .await
            .unwrap()
            .unwrap();
        let commits = storage.commit_count();
        assert_throws(
            commit(&session, move |tx| {
                async move {
                    set_message(
                        &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                        "lost",
                    )?;
                    tx.doc(&counter_doc(), DocArgs::session(), None)
                        .await?
                        .set("count", 2.0)
                        .map_err(error)?;
                    // Replacing a missing task fails during assembly, after every change was prepared.
                    tx.set_task(missing_task(conversation_id))
                }
                .boxed()
            })
            .await,
            "Task 999 does not exist",
        );
        assert_eq!(storage.commit_count(), commits);
        assert!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap()
                .unwrap()
                .same(&live)
        );
        assert!(
            snapshot(&session, &counter_doc(), DocArgs::session())
                .await
                .unwrap()
                .unwrap()
                .same(&counter)
        );
        commit(&session, move |tx| {
            async move {
                set_message(
                    &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                    "next",
                )?;
                tx.doc(&counter_doc(), DocArgs::session(), None)
                    .await?
                    .set("count", 3.0)
                    .map_err(error)
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            *get(
                &snapshot(&session, &counter_doc(), DocArgs::session())
                    .await
                    .unwrap()
                    .unwrap(),
                "count"
            ),
            Json::from(3.0)
        );
    }

    #[tokio::test]
    async fn fails_the_session_after_a_storage_failure_and_publishes_nothing() {
        let (
            TestSession {
                session,
                storage,
                publications,
            },
            conversation_id,
        ) = setup_live().await;
        flush().await;
        let before = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        let published = publications.len();
        storage.fail_next_commit(plain_error("disk vanished"));
        assert_throws(
            commit(&session, move |tx| {
                async move {
                    set_message(
                        &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                        "uncertain",
                    )
                }
                .boxed()
            })
            .await,
            "disk vanished",
        );
        flush().await;
        assert_eq!(publications.len(), published);
        assert!(before.get("message").is_none());
        let failed = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap_err();
        assert!(
            failed.downcast_ref::<SessionFailed>().is_some(),
            "{failed:?}"
        );
        let failed = commit(&session, |_tx| async move { Ok(()) }.boxed())
            .await
            .unwrap_err();
        assert!(
            failed.downcast_ref::<SessionFailed>().is_some(),
            "{failed:?}"
        );
        session.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_previous_revision_unchanged_through_storage_settlement() {
        let (
            TestSession {
                session, storage, ..
            },
            conversation_id,
        ) = setup_live().await;
        let before = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        let copy = Json::from(before.to_value());
        let gate = storage.hold_commits();
        let commit = commit(&session, move |tx| {
            async move {
                let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                push_items(&live, &["c"])?;
                live.at("nested")
                    .map_err(error)?
                    .set("count", 9.0)
                    .map_err(error)
            }
            .boxed()
        });
        gate.entered().await;
        assert!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap()
                .unwrap()
                .same(&before)
        );
        assert_eq!(before, copy);
        gate.release();
        commit.await.unwrap();
        let after = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*get(&after, "items"), Json::from(json!(["a", "b", "c"])));
        assert_eq!(before, copy);
    }

    #[tokio::test]
    async fn retires_documents_and_creates_a_new_incarnation_at_the_same_address() {
        let (
            TestSession {
                session,
                storage,
                publications,
            },
            conversation_id,
        ) = setup_live().await;
        flush().await;
        let old_id = record_of(&document_changes(&publications.last())[0]).id;
        commit(&session, move |tx| {
            async move {
                let live = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                set_message(&live, "final")?;
                tx.retire_doc(&live_doc(), conv(conversation_id)).await?;
                let replacement = tx.doc(&live_doc(), conv(conversation_id), None).await?;
                // A new incarnation: its own value, from `initial()`.
                assert_eq!(replacement.get("message").unwrap(), None);
                set_message(&replacement, "new")
            }
            .boxed()
        })
        .await
        .unwrap();
        let writes = storage.last_commit();
        assert_eq!(writes.len(), 3);
        assert!(writes.iter().any(
            |write| matches!(write, StorageWrite::DocumentChange { id, .. } if *id == old_id)
        ));
        assert!(writes.contains(&StorageWrite::DocumentRetire { id: old_id }));
        assert!(writes.iter().any(|write| matches!(
            write,
            StorageWrite::DocumentCreate { record, .. } if record.kind == "test.live"
        )));
        flush().await;
        let publication = publications.last();
        let changes = document_changes(&publication);
        let [retired, created] = &changes[..] else {
            panic!("expected a retirement and a creation: {changes:?}");
        };
        assert_eq!(
            *retired,
            DocumentCommitChange::Retire {
                record: record_of(retired).clone(),
                conversation_id: Some(conversation_id),
            }
        );
        assert_eq!(record_of(retired).id, old_id);
        assert_eq!(record_of(retired).retired_at, Some(publication.seq));
        assert_ne!(record_of(created).id, old_id);
        assert_eq!(record_of(created).created_at, publication.seq);
        let (value, ops) = value_of(created);
        assert_eq!(*get(value, "message"), Json::from("new"));
        assert_eq!(*get(value, "items"), Json::from(json!([])));
        assert!(ops.is_empty());
        assert!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap()
                .unwrap()
                .same(value)
        );

        commit(&session, move |tx| {
            async move { tx.retire_doc(&live_doc(), conv(conversation_id)).await }.boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap(),
            None
        );
        session.unload_documents().await.unwrap();
        assert_eq!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap(),
            None
        );
        // Retiring an absent address is a no-op.
        let commits = storage.commit_count();
        commit(&session, move |tx| {
            async move { tx.retire_doc(&live_doc(), conv(conversation_id)).await }.boxed()
        })
        .await
        .unwrap();
        assert_eq!(storage.commit_count(), commits);
    }

    #[tokio::test]
    async fn retires_without_acquisition_and_recreates_both_existing_and_absent_addresses() {
        let (
            TestSession {
                session,
                storage,
                publications,
            },
            conversation_id,
        ) = setup_live().await;
        flush().await;
        let old_id = record_of(&document_changes(&publications.last())[0]).id;
        session.unload_documents().await.unwrap();
        commit(&session, move |tx| {
            async move {
                let live_token = live_doc();
                let retired =
                    started(tx.retire_doc(&live_token, conv(conversation_id)).boxed()).await;
                let replacement =
                    started(tx.doc(&live_token, conv(conversation_id), None).boxed()).await;
                let (live, retired) = futures::join!(replacement, retired);
                retired?;
                set_message(&live?, "replacement")
            }
            .boxed()
        })
        .await
        .unwrap();
        let existing_writes = storage.last_commit();
        assert_eq!(existing_writes.len(), 2);
        assert!(existing_writes.contains(&StorageWrite::DocumentRetire { id: old_id }));
        assert!(existing_writes.iter().any(|write| matches!(
            write,
            StorageWrite::DocumentCreate { record, .. } if record.kind == "test.live"
        )));

        commit(&session, |tx| {
            async move {
                let member_token = member_doc();
                let retired =
                    started(tx.retire_doc(&member_token, DocArgs::key("absent")).boxed()).await;
                let replacement = started(
                    tx.doc(&member_token, DocArgs::key("absent"), Some(json!("seed")))
                        .boxed(),
                )
                .await;
                let (member, retired) = futures::join!(replacement, retired);
                retired?;
                member?.set("hits", 1.0).map_err(error)
            }
            .boxed()
        })
        .await
        .unwrap();
        let absent_writes = storage.last_commit();
        assert_eq!(count_type(&absent_writes, "document.retire"), 0);
        assert_eq!(count_type(&absent_writes, "document.create"), 1);
        assert_eq!(
            snapshot(&session, &member_doc(), DocArgs::key("absent"))
                .await
                .unwrap(),
            Some(Json::from(json!({ "seed": "seed", "hits": 1 })))
        );
    }

    #[tokio::test]
    async fn retires_the_existing_incarnation_when_retirement_races_a_pending_acquisition() {
        let (
            TestSession {
                session,
                storage,
                publications,
            },
            conversation_id,
        ) = setup_live().await;
        flush().await;
        let old_id = record_of(&document_changes(&publications.last())[0]).id;
        commit(&session, move |tx| {
            async move {
                let live_token = live_doc();
                let acquired =
                    started(tx.doc(&live_token, conv(conversation_id), None).boxed()).await;
                let retired =
                    started(tx.retire_doc(&live_token, conv(conversation_id)).boxed()).await;
                set_message(&acquired.await?, "final")?;
                retired.await
            }
            .boxed()
        })
        .await
        .unwrap();
        let first_writes = storage.last_commit();
        assert_eq!(first_writes.len(), 2);
        assert!(first_writes.iter().any(|write| matches!(
            write,
            StorageWrite::DocumentChange { id, content: DocumentContent::Delta { .. } } if *id == old_id
        )));
        assert!(first_writes.contains(&StorageWrite::DocumentRetire { id: old_id }));
        assert_eq!(
            snapshot(&session, &live_doc(), conv(conversation_id))
                .await
                .unwrap(),
            None
        );

        commit(&session, move |tx| {
            async move {
                set_message(
                    &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                    "second",
                )
            }
            .boxed()
        })
        .await
        .unwrap();
        flush().await;
        let second_id = record_of(&document_changes(&publications.last())[0]).id;
        commit(&session, move |tx| {
            async move {
                let live_token = live_doc();
                let acquired =
                    started(tx.doc(&live_token, conv(conversation_id), None).boxed()).await;
                let retired =
                    started(tx.retire_doc(&live_token, conv(conversation_id)).boxed()).await;
                let recreated =
                    started(tx.doc(&live_token, conv(conversation_id), None).boxed()).await;
                let (old, fresh, retired) = futures::join!(acquired, recreated, retired);
                let (old, fresh) = (old?, fresh?);
                retired?;
                set_message(&fresh, "third")?;
                // Two incarnations: the old draft keeps its own value.
                assert_eq!(old.get("message").unwrap(), Some(Json::from("second")));
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let writes = storage.last_commit();
        assert_eq!(writes.len(), 2);
        assert!(writes.contains(&StorageWrite::DocumentRetire { id: second_id }));
        assert!(writes.iter().any(|write| matches!(
            write,
            StorageWrite::DocumentCreate { record, .. } if record.kind == "test.live"
        )));
        assert_eq!(
            *get(
                &snapshot(&session, &live_doc(), conv(conversation_id))
                    .await
                    .unwrap()
                    .unwrap(),
                "message"
            ),
            Json::from("third")
        );
    }

    #[tokio::test]
    async fn reloads_an_unloaded_document_from_storage() {
        let (
            TestSession {
                session, storage, ..
            },
            conversation_id,
        ) = setup_live().await;
        let reads = || storage.document_read_count.load(Ordering::SeqCst);
        let loaded = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        let before = reads();
        session.unload_documents().await.unwrap();
        let reloaded = snapshot(&session, &live_doc(), conv(conversation_id))
            .await
            .unwrap()
            .unwrap();
        // Upstream's reload is a new object (`not.toBe`). MemoryStorage keeps document values as persistent `Json`
        // whose clones share their containers (memory.rs), so the reload may share the stored value; the read count
        // shows that unloading dropped the document and the snapshot read it back from storage.
        assert!(reads() > before);
        assert_eq!(reloaded, loaded);
        commit(&session, move |tx| {
            async move {
                push_items(
                    &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                    &["c"],
                )
            }
            .boxed()
        })
        .await
        .unwrap();
        let before = reads();
        session.unload_documents().await.unwrap();
        assert_eq!(
            *get(
                &snapshot(&session, &live_doc(), conv(conversation_id))
                    .await
                    .unwrap()
                    .unwrap(),
                "items"
            ),
            Json::from(json!(["a", "b", "c"]))
        );
        assert!(reads() > before);
    }

    /// Records the context of the last publication it got.
    #[derive(Default)]
    struct ContextObserver(Mutex<Option<chord::context::Context>>);

    impl CommitObserver for ContextObserver {
        fn advance(
            &self,
            _publication: &CommitPublication,
            delivered_context: &chord::context::Context,
        ) -> pi_durable::types::ObserverAdvance {
            *self.0.lock() = Some(delivered_context.clone());
            Ok(None)
        }

        fn end(&self, _end: chord::watch::WatchEnd) -> Result<(), pi_js::AbortReason> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn delivers_complete_publications_synchronously_after_adoption() {
        let (
            TestSession {
                session,
                publications,
                ..
            },
            conversation_id,
        ) = setup_live().await;
        let published = publications.len();
        let listener = Arc::new(ContextObserver::default());
        let observation = Session::observe_commits(&*session, listener.clone());
        let commit_context = context();
        let result = session
            .commit_with(
                change(move |tx| {
                    async move {
                        set_message(
                            &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                            "m",
                        )?;
                        Ok("done")
                    }
                    .boxed()
                }),
                &commit_context,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(result, "done");
        let listener_context = listener.0.lock().clone().expect("the listener ran");
        assert!(listener_context.ptr_eq(&commit_context));
        assert_eq!(publications.len(), published + 1);
        observation.detach();
    }

    #[tokio::test]
    async fn publishes_close_synchronously_and_supports_unsubscription() {
        let TestSession { session, .. } = open_test_session();
        let calls = Arc::new(Mutex::new(Vec::<&str>::new()));
        let active = calls.clone();
        session.subscribe_close(Box::new(move || {
            active.lock().push("active");
            Ok(())
        }));
        let removed = calls.clone();
        let unsubscribe = session.subscribe_close(Box::new(move || {
            removed.lock().push("removed");
            Ok(())
        }));
        unsubscribe();
        session.close(&context()).await.unwrap();
        assert_eq!(*calls.lock(), vec!["active"]);
    }

    #[tokio::test]
    async fn settles_admitted_commits_before_close_and_rejects_later_admission() {
        let (
            TestSession {
                session, storage, ..
            },
            conversation_id,
        ) = setup_live().await;
        let gate = storage.hold_commits();
        let admitted = commit(&session, move |tx| {
            async move {
                set_message(
                    &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                    "admitted",
                )
            }
            .boxed()
        });
        gate.entered().await;
        let queued = commit(&session, move |tx| {
            async move {
                set_message(
                    &tx.doc(&live_doc(), conv(conversation_id), None).await?,
                    "queued",
                )
            }
            .boxed()
        });
        let admitted_snapshot = session.snapshot(&member_doc(), DocArgs::key("absent"), &context());
        let closed = session.close(&context());
        assert_throws(
            commit(&session, |_tx| async move { Ok(()) }.boxed()).await,
            "closed",
        );
        assert_throws(
            snapshot(&session, &live_doc(), conv(conversation_id)).await,
            "closed",
        );
        gate.release();
        admitted.await.unwrap();
        queued.await.unwrap();
        assert_eq!(admitted_snapshot.await.unwrap(), None);
        closed.await.unwrap();
        let stored = storage
            .find_document(
                &DocumentAddress {
                    kind: "test.live".to_owned(),
                    scope: DocumentScope::Conversation { conversation_id },
                    key: None,
                },
                DocumentPoint::Current,
                &context(),
            )
            .await;
        assert!(stored.is_err());
    }
}
