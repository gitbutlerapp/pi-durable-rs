//! Port of packages/durable/test/session-checkpoints-migrations.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Drafts are Chord's explicit draft handles (PORTING.md): `value.items.push("x")` is
//!   `draft.at("items")?.push(...)`, `value.count = 1` is `draft.set("count", 1)`.
//! - Identity (`toBe`) of document values is `Json::same`; of the ops a checkpoint predicate gets and a publication
//!   carries, the address of the slice. An admitted delta's ops are a `Vec<Op>`, so the case compares them with the
//!   predicate's by value.
//! - `checkpointWhen` has no receiver in Rust: "calls checkpointWhen with its definition as the receiver" reads the
//!   definition's `initial` through the closure that the definition also holds.
//! - Document values are immutable `Json`: a later change to what `migrate` returned cannot reach the cached value, so
//!   "copies the callback result" checks that the snapshot equals the callback's result and keeps it after a second
//!   read, without mutating it.
//! - Upstream's non-JSON migration result (`{ invalid: new Date() }`) cannot be a `Json`; the strict JSON case uses
//!   `NaN`, the non-JSON value a `Json` can hold.
//! - Counters the callbacks keep are per test, as Rust runs the tests of a file in parallel.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use chord::delta::{Draft, Json, Op};
use chord::json::{JsonValue, TypeError};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::documents::{AnyDocToken, define_doc, define_doc_family};
use pi_durable::session::session::SessionImpl;
use pi_durable::session::transaction::Transaction;
use pi_durable::types::{
    CheckpointWhen, CommonDocDefinition, ConversationOwnership, DocArgs, DocDefinition,
    DocFamilyDefinition, DocMigrate, DocumentAddress, DocumentCommitChange, DocumentContent,
    DocumentFork, DocumentHistory, DocumentObserver, DocumentPoint, DocumentReader, DocumentScope,
    DocumentSemantics, EntryDraft, EntryId, JsonObject, Session, Storage, StorageWrite,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{
    TestSession, ValueCall, assert_match_object, assert_throws, change, context,
    create_conversation, document_changes, document_values, flush, on_value, open_test_session,
    plain_error,
};
use crate::task_support::deferred;

/// The document creations, changes and retirements of a batch.
fn document_writes(writes: &[StorageWrite]) -> Vec<StorageWrite> {
    writes
        .iter()
        .filter(|write| {
            matches!(
                write,
                StorageWrite::DocumentCreate { .. }
                    | StorageWrite::DocumentChange { .. }
                    | StorageWrite::DocumentRetire { .. }
            )
        })
        .cloned()
        .collect()
}

fn write_json(write: &StorageWrite) -> JsonValue {
    serde_json::to_value(write).unwrap()
}

fn writes_json(writes: &[StorageWrite]) -> Vec<JsonValue> {
    writes.iter().map(write_json).collect()
}

/// `write.content.kind` of a `document.change`.
fn change_kind(write: &StorageWrite) -> Option<&'static str> {
    match write {
        StorageWrite::DocumentChange {
            content: DocumentContent::Base { .. },
            ..
        } => Some("base"),
        StorageWrite::DocumentChange {
            content: DocumentContent::Delta { .. },
            ..
        } => Some("delta"),
        _ => None,
    }
}

/// A definition's checkpoint predicate that never selects a base.
fn never() -> CheckpointWhen {
    Arc::new(|_, _, _| Ok(false))
}

struct Def {
    kind: &'static str,
    version: u32,
    semantics: DocumentSemantics,
    initial: JsonValue,
    migrate: Option<DocMigrate>,
    checkpoint_when: CheckpointWhen,
}

impl Def {
    fn session(kind: &'static str, version: u32, initial: JsonValue) -> Self {
        Self {
            kind,
            version,
            semantics: DocumentSemantics::Session,
            initial,
            migrate: None,
            checkpoint_when: never(),
        }
    }

    fn migrate(
        mut self,
        migrate: impl Fn(JsonObject, u32) -> Result<JsonObject, AbortReason> + Send + Sync + 'static,
    ) -> Self {
        self.migrate = Some(Arc::new(migrate));
        self
    }

    fn checkpoint_when(
        mut self,
        checkpoint_when: impl Fn(
            &JsonObject,
            &[Op],
            pi_durable::types::CheckpointInfo,
        ) -> Result<bool, AbortReason>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.checkpoint_when = Arc::new(checkpoint_when);
        self
    }

    fn rewindable(mut self) -> Self {
        self.semantics = DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::AsOf,
        };
        self
    }

    fn define(self) -> AnyDocToken {
        let initial = self.initial;
        define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                kind: self.kind.to_owned(),
                version: self.version,
                migrate: self.migrate,
                checkpoint_when: self.checkpoint_when,
            },
            semantics: self.semantics,
            initial: Arc::new(move || Ok(Json::from(initial.clone()))),
            _value: PhantomData,
        })
        .unwrap()
        .erased()
    }
}

fn type_error(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

/// A commit whose callback gets the concrete transaction.
fn commit<T, F>(session: &SessionImpl, f: F) -> BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    session.commit_with(change(f), &context(), None, None)
}

/// `session.commit((tx) => tx.doc(token).then(() => undefined))`.
fn touch(
    session: &SessionImpl,
    token: &AnyDocToken,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    let token = token.clone();
    commit(session, move |tx| {
        async move {
            tx.doc(&token, DocArgs::session(), None).await?;
            Ok(())
        }
        .boxed()
    })
}

/// `(await tx.doc(token))[key] = value` for each pair.
fn assign(
    session: &SessionImpl,
    token: &AnyDocToken,
    pairs: Vec<(&'static str, Json)>,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    let token = token.clone();
    commit(session, move |tx| {
        async move {
            let draft = tx.doc(&token, DocArgs::session(), None).await?;
            for (key, value) in pairs {
                draft.set(key, value).map_err(type_error)?;
            }
            Ok(())
        }
        .boxed()
    })
}

/// `draft[key]++`.
fn increment(draft: &Draft, key: &str) -> Result<(), AbortReason> {
    let value = draft
        .get(key)
        .map_err(type_error)?
        .and_then(|value| value.as_f64())
        .unwrap_or(0.0);
    draft.set(key, value + 1.0).map_err(type_error)
}

/// `draft[key].push(item)`.
fn push(draft: &Draft, key: &str, item: impl Into<Json>) -> Result<(), AbortReason> {
    draft
        .at(key)
        .map_err(type_error)?
        .push([item.into()])
        .map_err(type_error)?;
    Ok(())
}

async fn snapshot(
    session: &SessionImpl,
    token: &AnyDocToken,
) -> Result<Option<JsonObject>, AbortReason> {
    session
        .snapshot(token, DocArgs::session(), &context())
        .await
}

/// A snapshot that exists.
async fn value_of(session: &SessionImpl, token: &AnyDocToken) -> JsonObject {
    snapshot(session, token)
        .await
        .unwrap()
        .expect("the document exists")
}

fn last_commit(test: &TestSession) -> Vec<StorageWrite> {
    test.storage.last_commit()
}

mod session_document_checkpoints {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn calls_checkpointwhen_with_its_definition_as_the_receiver() {
        let initial: Arc<dyn Fn() -> JsonValue + Send + Sync> = Arc::new(|| json!({ "count": 0 }));
        let receiver = initial.clone();
        let doc = Def::session("checkpoint.receiver", 1, initial())
            .checkpoint_when(move |value, _, _| {
                Ok(value.get("count").and_then(Json::as_f64)
                    == receiver()["count"].as_f64().map(|count| count + 2.0))
            })
            .define();
        let test = open_test_session();
        for count in 0..=2 {
            assign(
                &test.session,
                &doc,
                vec![("count", Json::from(count as f64))],
            )
            .await
            .unwrap();
        }
        let kinds: Vec<&str> = test
            .storage
            .commits
            .lock()
            .iter()
            .flat_map(|writes| writes.iter().filter_map(change_kind).collect::<Vec<_>>())
            .collect();
        assert_eq!(kinds, ["delta", "base"]);
    }

    /// What a checkpoint predicate got: the value, and its ops with their address.
    #[derive(Clone)]
    struct CheckpointCall {
        value: JsonObject,
        ops: Vec<Op>,
        ops_at: usize,
    }

    fn record(calls: &Arc<Mutex<Vec<CheckpointCall>>>, value: &JsonObject, ops: &[Op]) {
        calls.lock().push(CheckpointCall {
            value: value.clone(),
            ops: ops.to_vec(),
            ops_at: ops.as_ptr() as usize,
        });
    }

    #[tokio::test]
    async fn selects_bases_only_for_nonempty_ordinary_batches_and_passes_the_exact_prepared_revision_and_ops()
     {
        let calls: Arc<Mutex<Vec<CheckpointCall>>> = Arc::default();
        let false_calls: Arc<Mutex<Vec<CheckpointCall>>> = Arc::default();
        let base_doc = {
            let calls = calls.clone();
            Def::session("checkpoint.base", 1, json!({ "items": [] }))
                .checkpoint_when(move |value, ops, _| {
                    record(&calls, value, ops);
                    Ok(true)
                })
                .define()
        };
        let delta_doc = {
            let false_calls = false_calls.clone();
            Def::session("checkpoint.delta", 1, json!({ "count": 0 }))
                .checkpoint_when(move |value, ops, _| {
                    record(&false_calls, value, ops);
                    Ok(false)
                })
                .define()
        };
        let default_doc = Def::session("checkpoint.default", 1, json!({ "count": 0 })).define();
        let test = open_test_session();
        let (session, storage, publications) = (&test.session, &test.storage, &test.publications);

        {
            let (base_doc, delta_doc, default_doc) =
                (base_doc.clone(), delta_doc.clone(), default_doc.clone());
            commit(session, move |tx| {
                async move {
                    tx.doc(&base_doc, DocArgs::session(), None).await?;
                    tx.doc(&delta_doc, DocArgs::session(), None).await?;
                    tx.doc(&default_doc, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        assert_eq!(calls.lock().len(), 0);
        assert_eq!(false_calls.lock().len(), 0);
        assert!(
            document_writes(&last_commit(&test))
                .iter()
                .all(|write| matches!(
                    write,
                    StorageWrite::DocumentCreate {
                        content: DocumentContent::Base { .. },
                        ..
                    }
                ))
        );

        {
            let (base_doc, delta_doc, default_doc) =
                (base_doc.clone(), delta_doc.clone(), default_doc.clone());
            commit(session, move |tx| {
                async move {
                    push(
                        &tx.doc(&base_doc, DocArgs::session(), None).await?,
                        "items",
                        "x",
                    )?;
                    increment(
                        &tx.doc(&delta_doc, DocArgs::session(), None).await?,
                        "count",
                    )?;
                    increment(
                        &tx.doc(&default_doc, DocArgs::session(), None).await?,
                        "count",
                    )?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        flush().await;
        let writes: Vec<StorageWrite> = storage
            .last_admitted()
            .into_iter()
            .filter(|write| matches!(write, StorageWrite::DocumentChange { .. }))
            .collect();
        assert_eq!(
            writes.iter().filter_map(change_kind).collect::<Vec<_>>(),
            ["base", "delta", "delta"]
        );
        assert_eq!(calls.lock().len(), 1);
        assert_eq!(false_calls.lock().len(), 1);
        let snapshot = value_of(session, &base_doc).await;
        let delta_snapshot = value_of(session, &delta_doc).await;
        let values = document_values(&publications.last());
        let (published_ops, published_delta_ops) = match (&values[0], &values[1]) {
            (
                DocumentCommitChange::Change { ops: first, .. },
                DocumentCommitChange::Change { ops: second, .. },
            ) => (first.clone(), second.clone()),
            _ => panic!("expected two changes"),
        };
        let call = calls.lock()[0].clone();
        let false_call = false_calls.lock()[0].clone();
        assert!(call.value.same(&snapshot));
        assert_eq!(call.ops_at, published_ops.as_ptr() as usize);
        assert!(false_call.value.same(&delta_snapshot));
        assert_eq!(false_call.ops_at, published_delta_ops.as_ptr() as usize);
        match &writes[1] {
            StorageWrite::DocumentChange {
                content: DocumentContent::Delta { ops, .. },
                ..
            } => assert_eq!(*ops, false_call.ops),
            _ => panic!("Expected ordinary delta"),
        }
        match &writes[0] {
            StorageWrite::DocumentChange {
                content: DocumentContent::Base { value, .. },
                ..
            } => assert!(value.same(&snapshot)),
            _ => panic!("Expected checkpoint base"),
        }
    }

    #[tokio::test]
    async fn passes_the_stored_delta_count_since_the_newest_base_including_after_unload_and_version_bases()
     {
        let seen: Arc<Mutex<Vec<usize>>> = Arc::default();
        let v1 = {
            let seen = seen.clone();
            Def::session("checkpoint.deltas-since-base", 1, json!({ "count": 0 }))
                .checkpoint_when(move |_, _, info| {
                    seen.lock().push(info.deltas_since_base);
                    Ok(info.deltas_since_base >= 2)
                })
                .define()
        };
        let v2 = {
            let seen = seen.clone();
            Def::session("checkpoint.deltas-since-base", 2, json!({ "count": 0 }))
                .migrate(|value, _| {
                    Ok(Json::from(
                        json!({ "count": value.get("count").and_then(Json::as_f64) }),
                    ))
                })
                .checkpoint_when(move |_, _, info| {
                    seen.lock().push(info.deltas_since_base);
                    Ok(false)
                })
                .define()
        };
        let test = open_test_session();
        let session = &test.session;
        let increment_doc = |token: &AnyDocToken| {
            let token = token.clone();
            commit(session, move |tx| {
                async move { increment(&tx.doc(&token, DocArgs::session(), None).await?, "count") }
                    .boxed()
            })
        };
        touch(session, &v1).await.unwrap();
        increment_doc(&v1).await.unwrap();
        increment_doc(&v1).await.unwrap();
        increment_doc(&v1).await.unwrap();
        session.unload_documents().await.unwrap();
        increment_doc(&v1).await.unwrap();
        assert_eq!(*seen.lock(), [0, 1, 2, 0]);
        let commits = test.storage.commits.lock().clone();
        let kinds: Vec<String> = commits[commits.len() - 4..]
            .iter()
            .map(|writes| match change_kind(&writes[0]) {
                Some(kind) => kind.to_owned(),
                None => write_json(&writes[0])["type"].as_str().unwrap().to_owned(),
            })
            .collect();
        assert_eq!(kinds, ["delta", "delta", "base", "delta"]);

        // A required version base resets the count without calling the predicate.
        increment_doc(&v2).await.unwrap();
        increment_doc(&v2).await.unwrap();
        assert_eq!(*seen.lock(), [0, 1, 2, 0, 0]);
        let commits = test.storage.commits.lock().clone();
        assert_match_object(
            &write_json(&commits[commits.len() - 2][0]),
            &json!({ "content": { "kind": "base", "version": 2 } }),
        );
    }

    #[tokio::test]
    async fn skips_the_predicate_for_empty_batches_but_calls_it_for_nonempty_structural_no_ops() {
        let calls = Arc::new(AtomicUsize::new(0));
        let doc = {
            let calls = calls.clone();
            Def::session("checkpoint.no-op", 1, json!({ "items": ["a", "b"] }))
                .checkpoint_when(move |_, _, _| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(false)
                })
                .define()
        };
        let test = open_test_session();
        let session = &test.session;
        touch(session, &doc).await.unwrap();
        let commits = test.storage.commit_count();

        {
            let doc = doc.clone();
            commit(session, move |tx| {
                async move {
                    let items = tx
                        .doc(&doc, DocArgs::session(), None)
                        .await?
                        .at("items")
                        .map_err(type_error)?;
                    items.push([Json::from("x")]).map_err(type_error)?;
                    items.pop().map_err(type_error)?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(test.storage.commit_count(), commits);

        {
            let doc = doc.clone();
            commit(session, move |tx| {
                async move {
                    let items = tx
                        .doc(&doc, DocArgs::session(), None)
                        .await?
                        .at("items")
                        .map_err(type_error)?;
                    let first = items.shift().map_err(type_error)?.unwrap();
                    items.unshift([first]).map_err(type_error)?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_match_object(
            &write_json(&last_commit(&test)[0]),
            &json!({ "type": "document.change", "content": { "kind": "delta" } }),
        );
    }

    #[tokio::test]
    async fn rolls_back_every_prepared_document_when_a_checkpoint_predicate_throws() {
        let throw_checkpoint = Arc::new(AtomicBool::new(true));
        let first_calls = Arc::new(AtomicUsize::new(0));
        let first_doc = {
            let first_calls = first_calls.clone();
            Def::session("checkpoint.rollback.first", 1, json!({ "count": 0 }))
                .checkpoint_when(move |_, _, _| {
                    first_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(false)
                })
                .define()
        };
        let second_doc = {
            let throw_checkpoint = throw_checkpoint.clone();
            Def::session("checkpoint.rollback.second", 1, json!({ "count": 0 }))
                .checkpoint_when(move |_, _, _| {
                    if throw_checkpoint.load(Ordering::SeqCst) {
                        return Err(plain_error("checkpoint failed"));
                    }
                    Ok(false)
                })
                .define()
        };
        let test = open_test_session();
        let (session, storage, publications) = (&test.session, &test.storage, &test.publications);
        let both = |first: f64, second: f64| {
            let (first_doc, second_doc) = (first_doc.clone(), second_doc.clone());
            commit(session, move |tx| {
                async move {
                    let first_draft = tx.doc(&first_doc, DocArgs::session(), None).await?;
                    if first >= 0.0 {
                        first_draft.set("count", first).map_err(type_error)?;
                    }
                    let second_draft = tx.doc(&second_doc, DocArgs::session(), None).await?;
                    if second >= 0.0 {
                        second_draft.set("count", second).map_err(type_error)?;
                    }
                    Ok(())
                }
                .boxed()
            })
        };
        both(-1.0, -1.0).await.unwrap();
        flush().await;
        let first = value_of(session, &first_doc).await;
        let second = value_of(session, &second_doc).await;
        let commits = storage.commit_count();
        let published = publications.len();

        assert_throws(both(1.0, 2.0).await, "checkpoint failed");
        flush().await;
        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(publications.len(), published);
        assert!(value_of(session, &first_doc).await.same(&first));
        assert!(value_of(session, &second_doc).await.same(&second));

        throw_checkpoint.store(false, Ordering::SeqCst);
        both(3.0, 4.0).await.unwrap();
        assert_eq!(
            value_of(session, &first_doc).await.to_value(),
            json!({ "count": 3 })
        );
        assert_eq!(
            value_of(session, &second_doc).await.to_value(),
            json!({ "count": 4 })
        );
    }

    #[tokio::test]
    async fn persists_repeated_false_decisions_as_deltas_and_replays_the_complete_tail() {
        let calls = Arc::new(AtomicUsize::new(0));
        let doc = {
            let calls = calls.clone();
            Def::session("checkpoint.tail", 1, json!({ "values": [] }))
                .checkpoint_when(move |_, _, _| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(false)
                })
                .define()
        };
        let test = open_test_session();
        let session = &test.session;
        touch(session, &doc).await.unwrap();
        for value in 1..=8 {
            let doc = doc.clone();
            commit(session, move |tx| {
                async move {
                    push(
                        &tx.doc(&doc, DocArgs::session(), None).await?,
                        "values",
                        value as f64,
                    )
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let changes: Vec<StorageWrite> = test
            .storage
            .commits
            .lock()
            .iter()
            .flatten()
            .filter(|write| matches!(write, StorageWrite::DocumentChange { .. }))
            .cloned()
            .collect();
        assert_eq!(changes.len(), 8);
        assert!(
            changes
                .iter()
                .all(|write| change_kind(write) == Some("delta"))
        );
        assert_eq!(calls.load(Ordering::SeqCst), 8);
        session.unload_documents().await.unwrap();
        assert_eq!(
            value_of(session, &doc).await.to_value(),
            json!({ "values": [1, 2, 3, 4, 5, 6, 7, 8] })
        );
    }

    #[tokio::test]
    async fn keeps_a_prepared_root_replacement_as_a_delta_when_the_predicate_is_false() {
        let mut initial = serde_json::Map::new();
        for index in 0..4_100 {
            initial.insert(format!("field{index}"), json!(0));
        }
        let doc =
            Def::session("checkpoint.root-replacement", 1, JsonValue::Object(initial)).define();
        let test = open_test_session();
        let session = &test.session;
        touch(session, &doc).await.unwrap();
        {
            let doc = doc.clone();
            commit(session, move |tx| {
                async move {
                    let value = tx.doc(&doc, DocArgs::session(), None).await?;
                    for index in 0..4_100 {
                        value
                            .set(format!("field{index}").as_str(), 1.0)
                            .map_err(type_error)?;
                    }
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let write = last_commit(&test)[0].clone();
        match &write {
            StorageWrite::DocumentChange {
                content: DocumentContent::Delta { ops, .. },
                ..
            } => {
                assert_eq!(ops.len(), 1);
                assert_eq!(serde_json::to_value(&ops[0]).unwrap()[0], json!("r"));
            }
            _ => panic!("Expected root replacement delta"),
        }
        session.unload_documents().await.unwrap();
        assert_eq!(
            value_of(session, &doc)
                .await
                .get("field4099")
                .and_then(Json::as_f64),
            Some(1.0)
        );
    }

    #[tokio::test]
    async fn uses_ordinary_checkpoint_selection_before_retirement() {
        let calls = Arc::new(AtomicUsize::new(0));
        let doc = {
            let calls = calls.clone();
            Def::session("checkpoint.retire", 1, json!({ "count": 0 }))
                .checkpoint_when(move |_, _, _| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(true)
                })
                .define()
        };
        let test = open_test_session();
        let session = &test.session;
        touch(session, &doc).await.unwrap();
        {
            let doc = doc.clone();
            commit(session, move |tx| {
                async move {
                    tx.doc(&doc, DocArgs::session(), None)
                        .await?
                        .set("count", 1.0)
                        .map_err(type_error)?;
                    tx.retire_doc(&doc, DocArgs::session()).await
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let writes = document_writes(&last_commit(&test));
        assert_eq!(writes.len(), 2);
        assert_match_object(
            &write_json(&writes[0]),
            &json!({ "type": "document.change", "content": { "kind": "base" } }),
        );
        assert_match_object(
            &write_json(&writes[1]),
            &json!({ "type": "document.retire" }),
        );
    }
}

mod session_document_migrations {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn migrates_read_only_once_per_cold_load_copies_the_callback_result_and_writes_nothing() {
        let old = Def::session("migration.read-only", 1, json!({ "count": 2 })).define();
        let calls = Arc::new(AtomicUsize::new(0));
        let from_versions: Arc<Mutex<Vec<u32>>> = Arc::default();
        let retained: Arc<Mutex<Option<JsonObject>>> = Arc::default();
        let current = {
            let (calls, from_versions, retained) =
                (calls.clone(), from_versions.clone(), retained.clone());
            Def::session(
                "migration.read-only",
                3,
                json!({ "count": 0, "labels": [] }),
            )
            .migrate(move |value, from_version| {
                from_versions.lock().push(from_version);
                calls.fetch_add(1, Ordering::SeqCst);
                let result = Json::from(json!({
                    "count": value.get("count").and_then(Json::as_f64),
                    "labels": ["migrated"],
                }));
                *retained.lock() = Some(result.clone());
                Ok(result)
            })
            .define()
        };
        let test = open_test_session();
        let session = &test.session;
        touch(session, &old).await.unwrap();
        session.unload_documents().await.unwrap();
        let commits = test.storage.commit_count();

        let first = value_of(session, &current).await;
        assert!(value_of(session, &current).await.same(&first));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(*from_versions.lock(), [1]);
        assert_eq!(test.storage.commit_count(), commits);
        assert!(retained.lock().is_some());
        assert_eq!(
            first.to_value(),
            json!({ "count": 2, "labels": ["migrated"] })
        );

        session.unload_documents().await.unwrap();
        let second = value_of(session, &current).await;
        assert!(!second.same(&first));
        assert_eq!(second.to_value(), first.to_value());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(test.storage.commit_count(), commits);
    }

    #[tokio::test]
    async fn writes_the_required_base_on_the_first_successful_transaction_then_writes_deltas() {
        let old = Def::session("migration.transition", 1, json!({ "count": 4 })).define();
        let checkpoints = Arc::new(AtomicUsize::new(0));
        let current = {
            let checkpoints = checkpoints.clone();
            Def::session("migration.transition", 3, json!({ "count": 0 }))
                .migrate(|value, from_version| {
                    let count = value.get("count").and_then(Json::as_f64).unwrap();
                    Ok(Json::from(
                        json!({ "count": count + f64::from(from_version) - 1.0 }),
                    ))
                })
                .checkpoint_when(move |_, _, _| {
                    checkpoints.fetch_add(1, Ordering::SeqCst);
                    Ok(false)
                })
                .define()
        };
        let test = open_test_session();
        let (session, publications) = (&test.session, &test.publications);
        touch(session, &old).await.unwrap();
        session.unload_documents().await.unwrap();
        // An observer of the older shape.
        let watch = session
            .watch_doc(&old, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        let frames: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let frames = frames.clone();
            watch
                .start(Arc::new(on_value(
                    move |ValueCall { value, ops, .. }: ValueCall<JsonObject>, _| {
                        frames.lock().push(json!({
                            "value": value.to_value(),
                            "ops": serde_json::to_value(&ops[..]).unwrap(),
                        }));
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        assert_eq!(
            value_of(session, &current).await.to_value(),
            json!({ "count": 4 })
        );
        let snapshot = value_of(session, &current).await;
        // An observer of the new shape: the migration changes nothing it sees.
        let current_watch = session
            .watch_doc(&current, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        let current_frames: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let current_frames = current_frames.clone();
            current_watch
                .start(Arc::new(on_value(
                    move |ValueCall { value, .. }: ValueCall<JsonObject>, _| {
                        current_frames.lock().push(value.to_value());
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }

        touch(session, &current).await.unwrap();
        flush().await;
        assert_match_object(
            &write_json(&last_commit(&test)[0]),
            &json!({
                "type": "document.change",
                "content": { "kind": "base", "version": 3, "value": { "count": 4 } },
            }),
        );
        assert_eq!(checkpoints.load(Ordering::SeqCst), 0);
        // The migration-only base is published, so the older-shape watch receives the new value as a root replacement.
        let changes: Vec<JsonValue> = document_changes(&publications.last())
            .iter()
            .map(|change| match change {
                DocumentCommitChange::Change {
                    version,
                    value,
                    ops,
                    ..
                } => json!({
                    "version": version,
                    "value": value.to_value(),
                    "ops": serde_json::to_value(&ops[..]).unwrap(),
                }),
                _ => json!({ "kind": "retire" }),
            })
            .collect();
        assert_match_object(
            &JsonValue::Array(changes),
            &json!([{ "version": 3, "value": { "count": 4 }, "ops": [] }]),
        );
        assert_eq!(
            *frames.lock(),
            [json!({ "value": { "count": 4 }, "ops": [["r", { "count": 4 }]] })]
        );
        assert!(current_frames.lock().is_empty());
        watch.stop().await;
        current_watch.stop().await;
        assert!(value_of(session, &current).await.same(&snapshot));

        assign(session, &current, vec![("count", Json::from(7.0))])
            .await
            .unwrap();
        assert_match_object(
            &write_json(&last_commit(&test)[0]),
            &json!({ "type": "document.change", "content": { "kind": "delta", "version": 3 } }),
        );
        assert_eq!(checkpoints.load(Ordering::SeqCst), 1);
        session.unload_documents().await.unwrap();
        assert_eq!(
            value_of(session, &current).await.to_value(),
            json!({ "count": 7 })
        );
    }

    #[tokio::test]
    async fn rolls_migration_and_edits_back_with_the_callback_then_coalesces_later_edits_into_one_base()
     {
        let old = Def::session("migration.rollback", 1, json!({ "count": 1 })).define();
        let migrations = Arc::new(AtomicUsize::new(0));
        let current = {
            let migrations = migrations.clone();
            Def::session(
                "migration.rollback",
                2,
                json!({ "count": 0, "migrated": false }),
            )
            .migrate(move |value, _| {
                migrations.fetch_add(1, Ordering::SeqCst);
                Ok(Json::from(json!({
                    "count": value.get("count").and_then(Json::as_f64),
                    "migrated": true,
                })))
            })
            .define()
        };
        let test = open_test_session();
        let (session, storage, publications) = (&test.session, &test.storage, &test.publications);
        touch(session, &old).await.unwrap();
        session.unload_documents().await.unwrap();
        let commits = storage.commit_count();

        {
            let current = current.clone();
            let result: Result<(), AbortReason> = commit(session, move |tx| {
                async move {
                    tx.doc(&current, DocArgs::session(), None)
                        .await?
                        .set("count", 8.0)
                        .map_err(type_error)?;
                    Err(plain_error("rollback"))
                }
                .boxed()
            })
            .await;
            assert_throws(result, "rollback");
        }
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(
            value_of(session, &current).await.to_value(),
            json!({ "count": 1, "migrated": true })
        );
        assert_eq!(migrations.load(Ordering::SeqCst), 1);

        assign(
            session,
            &current,
            vec![("count", Json::from(9.0)), ("migrated", Json::from(false))],
        )
        .await
        .unwrap();
        let writes = document_writes(&last_commit(&test));
        assert_eq!(writes.len(), 1);
        assert_match_object(
            &write_json(&writes[0]),
            &json!({ "type": "document.change" }),
        );
        assert_eq!(
            write_json(&writes[0])["content"],
            json!({ "version": 2, "kind": "base", "value": { "count": 9, "migrated": false } })
        );
        flush().await;
        let published = document_values(&publications.last())[0].clone();
        let admitted = storage.last_admitted()[0].clone();
        let StorageWrite::DocumentChange {
            content:
                DocumentContent::Base {
                    value: admitted_value,
                    ..
                },
            ..
        } = admitted
        else {
            panic!("Expected migration base");
        };
        let DocumentCommitChange::Change { value, ops, .. } = published else {
            panic!("Expected a change");
        };
        assert!(value.same(&value_of(session, &current).await));
        assert!(value.same(&admitted_value));
        assert!(!ops.is_empty());
        assert_eq!(migrations.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn strict_checks_migration_results_before_tracker_ownership_and_remains_usable_after_rejection()
     {
        let old = Def::session("migration.invalid", 1, json!({ "count": 1 })).define();
        let invalid = Def::session("migration.invalid", 2, json!({}))
            .migrate(|_, _| {
                let mut members = chord::delta::JsonObject::new();
                members.insert("invalid".to_owned(), Json::Number(f64::NAN));
                Ok(Json::object(members))
            })
            .define();
        let other = Def::session("migration.invalid.other", 1, json!({ "ok": true })).define();
        let test = open_test_session();
        let session = &test.session;
        touch(session, &old).await.unwrap();
        session.unload_documents().await.unwrap();
        let commits = test.storage.commit_count();
        assert_throws(snapshot(session, &invalid).await, "strict JSON");
        assert_throws(touch(session, &invalid).await, "strict JSON");
        assert_eq!(test.storage.commit_count(), commits);
        touch(session, &other).await.unwrap();
        assert_eq!(
            value_of(session, &other).await.to_value(),
            json!({ "ok": true })
        );
    }

    #[tokio::test]
    async fn rejects_newer_stored_versions_and_older_versions_without_migration_for_snapshots_and_transactions()
     {
        let v2 = Def::session("migration.compatibility", 2, json!({ "count": 2 })).define();
        let v1 = Def::session("migration.compatibility", 1, json!({ "count": 1 })).define();
        let v3_without_migration =
            Def::session("migration.compatibility", 3, json!({ "count": 3 })).define();
        let test = open_test_session();
        let session = &test.session;
        touch(session, &v2).await.unwrap();
        session.unload_documents().await.unwrap();
        let commits = test.storage.commit_count();

        assert_throws(snapshot(session, &v1).await, "newer version 2 than 1");
        assert_throws(touch(session, &v1).await, "newer version 2 than 1");
        assert_throws(
            snapshot(session, &v3_without_migration).await,
            "requires migration from version 2",
        );
        assert_throws(
            touch(session, &v3_without_migration).await,
            "requires migration from version 2",
        );
        assert_eq!(test.storage.commit_count(), commits);
    }

    #[tokio::test]
    async fn persists_a_required_migration_base_before_retirement_without_consulting_the_checkpoint_predicate()
     {
        let old = Def::session("migration.retire", 1, json!({ "count": 1 })).define();
        let current = Def::session("migration.retire", 2, json!({ "count": 0 }))
            .migrate(|value, _| {
                Ok(Json::from(
                    json!({ "count": value.get("count").and_then(Json::as_f64) }),
                ))
            })
            .checkpoint_when(|_, _, _| Err(plain_error("must not run")))
            .define();
        let test = open_test_session();
        let session = &test.session;
        touch(session, &old).await.unwrap();
        session.unload_documents().await.unwrap();
        {
            let current = current.clone();
            commit(session, move |tx| {
                async move {
                    tx.doc(&current, DocArgs::session(), None).await?;
                    tx.retire_doc(&current, DocArgs::session()).await
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let writes = document_writes(&last_commit(&test));
        assert_eq!(writes.len(), 2);
        assert_match_object(
            &write_json(&writes[0]),
            &json!({ "type": "document.change" }),
        );
        assert_eq!(
            write_json(&writes[0])["content"],
            json!({ "version": 2, "kind": "base", "value": { "count": 1 } })
        );
        assert_match_object(
            &write_json(&writes[1]),
            &json!({ "type": "document.retire" }),
        );
    }

    #[tokio::test]
    async fn leaves_unaccessed_older_documents_and_unavailable_definitions_untouched() {
        let first_v1 = Def::session("migration.lazy.first", 1, json!({ "count": 1 })).define();
        let second_v1 = Def::session("migration.lazy.second", 1, json!({ "count": 2 })).define();
        let second_migrations = Arc::new(AtomicUsize::new(0));
        let migrate_count = |value: JsonObject, _| {
            Ok(Json::from(
                json!({ "count": value.get("count").and_then(Json::as_f64) }),
            ))
        };
        let first_v2 = Def::session("migration.lazy.first", 2, json!({ "count": 0 }))
            .migrate(migrate_count)
            .define();
        {
            let second_migrations = second_migrations.clone();
            Def::session("migration.lazy.second", 2, json!({ "count": 0 }))
                .migrate(move |value, from| {
                    second_migrations.fetch_add(1, Ordering::SeqCst);
                    migrate_count(value, from)
                })
                .define();
        }
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        {
            let (first_v1, second_v1) = (first_v1.clone(), second_v1.clone());
            commit(session, move |tx| {
                async move {
                    tx.doc(&first_v1, DocArgs::session(), None).await?;
                    tx.doc(&second_v1, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        session.unload_documents().await.unwrap();
        let commits = storage.commit_count();
        assert_eq!(
            value_of(session, &first_v2).await.to_value(),
            json!({ "count": 1 })
        );
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(second_migrations.load(Ordering::SeqCst), 0);
        let second_record = storage
            .find_document(
                &DocumentAddress {
                    kind: "migration.lazy.second".to_owned(),
                    scope: DocumentScope::Session,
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
                .document(second_record.id, DocumentPoint::Current, &context())
                .await
                .unwrap()
                .unwrap()
                .version,
            1
        );
    }
}

mod session_historical_document_snapshots {
    use super::*;
    use pretty_assertions::assert_eq;

    /// `(await tx.appendEntry(conversationId, { kind })).id`.
    async fn append(
        tx: &Transaction,
        conversation_id: pi_durable::types::ConversationId,
        kind: &str,
    ) -> Result<EntryId, AbortReason> {
        Ok(tx
            .append_entry(conversation_id, EntryDraft::new(kind))
            .await?
            .id)
    }

    #[tokio::test]
    async fn migrates_current_and_historical_rewindable_values_independently_and_follows_fork_ancestry()
     {
        let v1 = Def::session("history.migration", 1, json!({ "count": 0 }))
            .rewindable()
            .define();
        let family = define_doc_family(DocFamilyDefinition::<JsonObject, String> {
            common: CommonDocDefinition {
                kind: "history.family".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: never(),
            },
            semantics: DocumentSemantics::Conversation {
                history: DocumentHistory::Rewindable,
                fork: DocumentFork::AsOf,
            },
            initial: Arc::new(|seed: &JsonValue| {
                Ok(Json::from(json!({ "seed": seed, "count": 0 })))
            }),
            _value: PhantomData,
        })
        .unwrap()
        .erased();
        let migrations: Arc<Mutex<Vec<u32>>> = Arc::default();
        let v3 = {
            let migrations = migrations.clone();
            Def::session("history.migration", 3, json!({ "count": 0, "version": 3 }))
                .rewindable()
                .migrate(move |value, from_version| {
                    migrations.lock().push(from_version);
                    Ok(Json::from(json!({
                        "count": value.get("count").and_then(Json::as_f64),
                        "version": 3,
                    })))
                })
                .define()
        };
        let test = open_test_session();
        let session = &test.session;
        let conversation_id = create_conversation(session).await;
        let member = |owner| DocArgs {
            owner: Some(pi_durable::types::Id::get(owner)),
            key: Some("member".to_owned()),
        };
        let first_entry = {
            let (v1, family) = (v1.clone(), family.clone());
            commit(session, move |tx| {
                async move {
                    let entry = append(tx, conversation_id, "first").await?;
                    tx.doc(&v1, DocArgs::owned(conversation_id), None)
                        .await?
                        .set("count", 1.0)
                        .map_err(type_error)?;
                    tx.doc(&family, member(conversation_id), Some(json!("seed")))
                        .await?
                        .set("count", 1.0)
                        .map_err(type_error)?;
                    Ok(entry)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let second_entry = {
            let v1 = v1.clone();
            commit(session, move |tx| {
                async move {
                    let entry = append(tx, conversation_id, "second").await?;
                    tx.doc(&v1, DocArgs::owned(conversation_id), None)
                        .await?
                        .set("count", 2.0)
                        .map_err(type_error)?;
                    Ok(entry)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        session.unload_documents().await.unwrap();
        let commits = test.storage.commit_count();
        assert_eq!(
            session
                .snapshot(&v3, DocArgs::owned(conversation_id), &context())
                .await
                .unwrap()
                .unwrap()
                .to_value(),
            json!({ "count": 2, "version": 3 })
        );
        assert_eq!(*migrations.lock(), [1]);
        assert_eq!(test.storage.commit_count(), commits);

        let third_entry = {
            let v3 = v3.clone();
            commit(session, move |tx| {
                async move {
                    let entry = append(tx, conversation_id, "third").await?;
                    tx.doc(&v3, DocArgs::owned(conversation_id), None).await?;
                    Ok(entry)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        assert!(last_commit(&test).iter().any(|write| {
            let write = write_json(write);
            write["type"] == "document.change"
                && write["content"]["kind"] == "base"
                && write["content"]["version"] == 3
        }));

        let as_of = |token: &AnyDocToken, args: DocArgs, at: EntryId| {
            session.snapshot_as_of(token, args, at, &context())
        };
        let value = |result: Result<Option<JsonObject>, AbortReason>| {
            result.unwrap().map(|value| value.to_value())
        };
        assert_eq!(
            value(as_of(&v3, DocArgs::owned(conversation_id), first_entry).await),
            Some(json!({ "count": 1, "version": 3 }))
        );
        assert_eq!(
            value(as_of(&v3, DocArgs::owned(conversation_id), second_entry).await),
            Some(json!({ "count": 2, "version": 3 }))
        );
        assert_eq!(
            value(as_of(&v3, DocArgs::owned(conversation_id), third_entry).await),
            Some(json!({ "count": 2, "version": 3 }))
        );
        assert_eq!(*migrations.lock(), [1, 1, 1]);
        assert_eq!(
            value(as_of(&family, member(conversation_id), first_entry).await),
            Some(json!({ "seed": "seed", "count": 1 }))
        );

        let child_id = commit(session, move |tx| {
            async move {
                Ok(tx
                    .fork_conversation(
                        conversation_id,
                        second_entry,
                        ConversationOwnership::Ownerless,
                    )
                    .await?
                    .id)
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            value(as_of(&v3, DocArgs::owned(child_id), first_entry).await),
            Some(json!({ "count": 1, "version": 3 }))
        );
        assert_eq!(
            value(as_of(&v3, DocArgs::owned(child_id), second_entry).await),
            Some(json!({ "count": 2, "version": 3 }))
        );
        assert_eq!(
            value(as_of(&family, member(child_id), first_entry).await),
            Some(json!({ "seed": "seed", "count": 1 }))
        );
        assert_throws(
            as_of(&v3, DocArgs::owned(child_id), third_entry).await,
            &format!("Entry {third_entry} is not visible"),
        );
    }

    #[tokio::test]
    async fn selects_the_incarnation_alive_at_the_entry_commit_across_retirement_and_recreation() {
        let doc = Def::session("history.incarnation", 1, json!({ "value": "initial" }))
            .rewindable()
            .define();
        let test = open_test_session();
        let session = &test.session;
        let conversation_id = create_conversation(session).await;
        let before_creation = commit(session, move |tx| {
            async move { append(tx, conversation_id, "before").await }.boxed()
        })
        .await
        .unwrap();
        let created_at = {
            let doc = doc.clone();
            commit(session, move |tx| {
                async move {
                    let entry = append(tx, conversation_id, "create").await?;
                    tx.doc(&doc, DocArgs::owned(conversation_id), None)
                        .await?
                        .set("value", "old")
                        .map_err(type_error)?;
                    Ok(entry)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let retired_at = {
            let doc = doc.clone();
            commit(session, move |tx| {
                async move {
                    let entry = append(tx, conversation_id, "retire").await?;
                    tx.retire_doc(&doc, DocArgs::owned(conversation_id)).await?;
                    Ok(entry)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let recreated_at = {
            let doc = doc.clone();
            commit(session, move |tx| {
                async move {
                    let entry = append(tx, conversation_id, "recreate").await?;
                    tx.doc(&doc, DocArgs::owned(conversation_id), None)
                        .await?
                        .set("value", "new")
                        .map_err(type_error)?;
                    Ok(entry)
                }
                .boxed()
            })
            .await
            .unwrap()
        };

        let as_of = |at: EntryId| {
            session.snapshot_as_of(&doc, DocArgs::owned(conversation_id), at, &context())
        };
        let value = |result: Result<Option<JsonObject>, AbortReason>| {
            result.unwrap().map(|value| value.to_value())
        };
        assert_eq!(value(as_of(before_creation).await), None);
        assert_eq!(
            value(as_of(created_at).await),
            Some(json!({ "value": "old" }))
        );
        assert_eq!(value(as_of(retired_at).await), None);
        assert_eq!(
            value(as_of(recreated_at).await),
            Some(json!({ "value": "new" }))
        );
        session.close(&context()).await.unwrap();
        assert_throws(as_of(recreated_at).await, "closed");
    }
}

mod session_tracker_cache_across_definition_versions {
    use super::*;
    use pretty_assertions::assert_eq;

    /// `type V1 = { name: string }`.
    static V1_DOC: LazyLock<AnyDocToken> =
        LazyLock::new(|| Def::session("cache.versioned", 1, json!({ "name": "first" })).define());

    /// `type V2 = { names: string[] }`.
    static V2_DOC: LazyLock<AnyDocToken> = LazyLock::new(|| {
        Def::session("cache.versioned", 2, json!({ "names": [] }))
            .migrate(|value, _| {
                Ok(Json::from(
                    json!({ "names": [value.get("name").map(Json::to_value)] }),
                ))
            })
            .define()
    });

    /// `(await tx.doc(V2Doc)).names.push(name)`.
    fn push_name(
        session: &SessionImpl,
        name: &'static str,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        commit(session, move |tx| {
            async move {
                push(
                    &tx.doc(&V2_DOC, DocArgs::session(), None).await?,
                    "names",
                    name,
                )
            }
            .boxed()
        })
    }

    #[tokio::test]
    async fn migrates_a_document_cached_by_an_older_token_without_unloading() {
        let test = open_test_session();
        let session = &test.session;
        touch(session, &V1_DOC).await.unwrap();
        assert_eq!(
            value_of(session, &V1_DOC).await.to_value(),
            json!({ "name": "first" })
        );

        // Reloaded extension code accesses the still-cached document with a newer token.
        assert_eq!(
            value_of(session, &V2_DOC).await.to_value(),
            json!({ "names": ["first"] })
        );
        push_name(session, "second").await.unwrap();
        let write = document_writes(&last_commit(&test))[0].clone();
        assert_match_object(
            &write_json(&write),
            &json!({
                "type": "document.change",
                "content": { "version": 2, "kind": "base", "value": { "names": ["first", "second"] } },
            }),
        );
        assert_throws(snapshot(session, &V1_DOC).await, "newer version 2");
    }

    #[tokio::test]
    async fn sends_observers_of_an_older_shape_a_root_replacement_after_a_newer_token_writes() {
        let test = open_test_session();
        let session = &test.session;
        touch(session, &V1_DOC).await.unwrap();
        let watch = session
            .watch_doc(&V1_DOC, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        let frames: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let delivered = deferred::<()>();
        {
            let (frames, delivered) = (frames.clone(), delivered.clone());
            watch
                .start(Arc::new(on_value(
                    move |ValueCall { ops, .. }: ValueCall<JsonObject>, _| {
                        frames.lock().push(serde_json::to_value(&ops[..]).unwrap());
                        delivered.resolve(());
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        push_name(session, "second").await.unwrap();
        let _ = delivered.promise.clone().await;
        assert_eq!(
            watch.value().to_value(),
            json!({ "names": ["first", "second"] })
        );
        assert_eq!(
            *frames.lock(),
            [json!([["r", { "names": ["first", "second"] }]])]
        );
        watch.stop().await;
    }

    #[tokio::test]
    async fn serves_an_older_token_from_storage_after_a_newer_token_migrated_only_in_memory() {
        let test = open_test_session();
        let session = &test.session;
        touch(session, &V1_DOC).await.unwrap();
        session.unload_documents().await.unwrap();
        assert_eq!(
            value_of(session, &V2_DOC).await.to_value(),
            json!({ "names": ["first"] })
        );
        assert_eq!(
            value_of(session, &V1_DOC).await.to_value(),
            json!({ "name": "first" })
        );
        assign(session, &V1_DOC, vec![("name", Json::from("renamed"))])
            .await
            .unwrap();
        assert_eq!(
            value_of(session, &V2_DOC).await.to_value(),
            json!({ "names": ["renamed"] })
        );
    }
}
