//! Port of packages/durable/test/session-forks.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Documents are JSON values; `(await tx.doc(Doc, id)).value = "x"` is `draft.set("value", "x")`.
//! - Values a commit callback assigns to outer variables (`forkAt`, `childId`) go through a shared slot or the
//!   commit's result.
//! - `Promise.all` over 260 `tx.doc()` calls is `try_join_all`.

use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chord::delta::{Draft, Json};
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable::documents::{AnyDocToken, define_doc, define_doc_family};
use pi_durable::errors::SessionFailed;
use pi_durable::session::session::SessionImpl;
use pi_durable::session::transaction::Transaction;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommonDocDefinition, ConversationId, ConversationOwnership, ConversationRecord, DocArgs,
    DocDefinition, DocFamilyDefinition, DocMigrate, DocumentAddress, DocumentCommitChange,
    DocumentContent, DocumentFork, DocumentHistory, DocumentPoint, DocumentReader, DocumentScope,
    DocumentSemantics, EntryDraft, EntryId, EntryQuery, JsonObject, SessionEnd, Storage,
    StorageWrite, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{
    ControlledStorage, assert_match_object, assert_throws, change, context, create_conversation,
    document_changes, document_copy_changes, flush, open_test_session, plain_error,
};

fn document_creates(writes: &[StorageWrite]) -> Vec<StorageWrite> {
    writes
        .iter()
        .filter(|write| matches!(write, StorageWrite::DocumentCreate { .. }))
        .cloned()
        .collect()
}

fn document_copies(writes: &[StorageWrite]) -> Vec<StorageWrite> {
    writes
        .iter()
        .filter(|write| matches!(write, StorageWrite::DocumentCopy { .. }))
        .cloned()
        .collect()
}

fn count_type(writes: &[StorageWrite], matches: fn(&StorageWrite) -> bool) -> usize {
    writes.iter().filter(|write| matches(write)).count()
}

fn never_checkpoint(kind: &str, version: u32, migrate: Option<DocMigrate>) -> CommonDocDefinition {
    CommonDocDefinition {
        kind: kind.to_owned(),
        version,
        migrate,
        checkpoint_when: Arc::new(|_, _, _| Ok(false)),
    }
}

fn conversation(history: DocumentHistory, fork: DocumentFork) -> DocumentSemantics {
    DocumentSemantics::Conversation { history, fork }
}

/// `defineDoc({ kind, version: 1, ...semantics, initial: () => initial })` that never checkpoints.
fn doc(kind: &str, semantics: DocumentSemantics, initial: JsonValue) -> AnyDocToken {
    doc_with(never_checkpoint(kind, 1, None), semantics, initial)
}

fn doc_with(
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

/// `defineDocFamily({ kind, version: 1, family: true, ...semantics, initial: (seed) => ({ value: seed }) })`.
fn family(kind: &str, semantics: DocumentSemantics) -> AnyDocToken {
    define_doc_family(DocFamilyDefinition::<JsonObject, JsonValue> {
        common: never_checkpoint(kind, 1, None),
        semantics,
        initial: Arc::new(|seed: &JsonValue| Ok(Json::from(json!({ "value": seed })))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

fn type_error(error: chord::json::TypeError) -> AbortReason {
    AbortReason::error(error)
}

/// `draft[key] = value`.
fn set(draft: &Draft, key: &str, value: impl Into<Json>) -> Result<(), AbortReason> {
    draft.set(key, value).map_err(type_error)
}

fn value(text: &str) -> Option<Json> {
    Some(Json::from(json!({ "value": text })))
}

/// A commit whose callback gets the concrete transaction.
fn commit<T, F>(session: &SessionImpl, f: F) -> BoxFuture<'static, Result<T, AbortReason>>
where
    T: Send + 'static,
    F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
{
    session.commit_with(change(f), &context(), None, None)
}

/// `session.commit((tx) => tx.forkConversation(parentId, at, { ownership: { kind: "ownerless" } }), context)`.
fn fork(
    session: &SessionImpl,
    parent_id: ConversationId,
    at: EntryId,
) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
    commit(session, move |tx| {
        tx.fork_conversation(parent_id, at, ConversationOwnership::Ownerless)
            .boxed()
    })
}

/// `session.commit((tx) => tx.createConversation({ ownership: { kind: "ownerless" } }), context)`.
fn create_ownerless(
    session: &SessionImpl,
) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
    commit(session, |tx| {
        tx.create_conversation(ConversationOwnership::Ownerless)
            .boxed()
    })
}

async fn snapshot(session: &SessionImpl, token: &AnyDocToken, args: DocArgs) -> Option<Json> {
    session.snapshot(token, args, &context()).await.unwrap()
}

/// `storage.findDocument({ kind, scope: { kind: "conversation", conversationId } }, "current", context)`.
async fn find_conversation_document(
    storage: &ControlledStorage,
    token: &AnyDocToken,
    conversation_id: ConversationId,
) -> Option<pi_durable::types::DocumentRecord> {
    storage
        .find_document(
            &DocumentAddress {
                kind: token.definition.kind.clone(),
                scope: DocumentScope::Conversation { conversation_id },
                key: None,
            },
            DocumentPoint::Current,
            &context(),
        )
        .await
        .unwrap()
}

fn copy_parts(
    write: &StorageWrite,
) -> (
    &pi_durable::types::DocumentCreate,
    &pi_durable::types::DocumentCopySource,
) {
    match write {
        StorageWrite::DocumentCopy { record, source } => (record, source),
        other => panic!("expected a document.copy, got {other:?}"),
    }
}

fn copy_change_parts(
    change: &DocumentCommitChange,
) -> (
    &pi_durable::types::DocumentRecord,
    ConversationId,
    &pi_durable::types::DocumentCopySource,
) {
    match change {
        DocumentCommitChange::Copy {
            record,
            conversation_id,
            source,
        } => (record, *conversation_id, source),
        other => panic!("expected a document copy, got {other:?}"),
    }
}

/// A slot a commit callback fills, as upstream assigns an outer `let`.
fn slot<T>() -> Arc<Mutex<Option<T>>> {
    Arc::new(Mutex::new(None))
}

mod session_conversation_document_forks {
    use super::*;

    #[tokio::test]
    async fn copies_as_of_and_current_singleton_and_family_bases_while_leaving_initial_documents_absent()
     {
        let as_of = doc(
            "fork.policies.as-of",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "as-initial" }),
        );
        let current = doc(
            "fork.policies.current",
            conversation(DocumentHistory::Latest, DocumentFork::Current),
            json!({ "value": "current-initial" }),
        );
        let initial = doc(
            "fork.policies.initial",
            conversation(DocumentHistory::Latest, DocumentFork::Initial),
            json!({ "value": "fresh" }),
        );
        let as_of_family = family(
            "fork.policies.as-of-family",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
        );
        let current_family = family(
            "fork.policies.current-family",
            conversation(DocumentHistory::Latest, DocumentFork::Current),
        );
        let test = open_test_session();
        let (session, storage, publications) = (&test.session, &test.storage, &test.publications);
        let parent_id = create_conversation(session).await;
        let fork_at = {
            let (as_of, current, initial, as_of_family, current_family) = (
                as_of.clone(),
                current.clone(),
                initial.clone(),
                as_of_family.clone(),
                current_family.clone(),
            );
            commit(session, move |tx| {
                async move {
                    let fork_at = tx
                        .append_entry(parent_id, EntryDraft::new("fork-point"))
                        .await?
                        .id;
                    set(
                        &tx.doc(&as_of, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "as-at-fork",
                    )?;
                    set(
                        &tx.doc(&current, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "current-at-fork",
                    )?;
                    set(
                        &tx.doc(&initial, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "parent-only",
                    )?;
                    set(
                        &tx.doc(
                            &as_of_family,
                            DocArgs::owned_key(parent_id, "a"),
                            Some(json!("unused")),
                        )
                        .await?,
                        "value",
                        "family-as-a",
                    )?;
                    set(
                        &tx.doc(
                            &as_of_family,
                            DocArgs::owned_key(parent_id, "b"),
                            Some(json!("unused")),
                        )
                        .await?,
                        "value",
                        "family-as-b",
                    )?;
                    set(
                        &tx.doc(
                            &current_family,
                            DocArgs::owned_key(parent_id, "a"),
                            Some(json!("unused")),
                        )
                        .await?,
                        "value",
                        "family-current-a",
                    )?;
                    Ok(fork_at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        {
            let (as_of, current, as_of_family, current_family) = (
                as_of.clone(),
                current.clone(),
                as_of_family.clone(),
                current_family.clone(),
            );
            commit(session, move |tx| {
                async move {
                    set(
                        &tx.doc(&as_of, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "as-after-fork",
                    )?;
                    set(
                        &tx.doc(&current, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "current-when-copied",
                    )?;
                    set(
                        &tx.doc(
                            &as_of_family,
                            DocArgs::owned_key(parent_id, "a"),
                            Some(json!("unused")),
                        )
                        .await?,
                        "value",
                        "family-as-after",
                    )?;
                    set(
                        &tx.doc(
                            &current_family,
                            DocArgs::owned_key(parent_id, "a"),
                            Some(json!("unused")),
                        )
                        .await?,
                        "value",
                        "family-current-when-copied",
                    )?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        flush().await;
        let document_reads = storage.document_read_count.load(Ordering::SeqCst);

        let child = fork(session, parent_id, fork_at).await.unwrap();
        flush().await;
        assert_eq!(
            storage.document_read_count.load(Ordering::SeqCst),
            document_reads
        );

        assert_eq!(
            snapshot(session, &as_of, DocArgs::owned(child.id)).await,
            value("as-at-fork")
        );
        assert_eq!(
            snapshot(session, &current, DocArgs::owned(child.id)).await,
            value("current-when-copied")
        );
        assert_eq!(
            snapshot(session, &initial, DocArgs::owned(child.id)).await,
            None
        );
        assert_eq!(
            snapshot(session, &as_of_family, DocArgs::owned_key(child.id, "a")).await,
            value("family-as-a")
        );
        assert_eq!(
            snapshot(session, &as_of_family, DocArgs::owned_key(child.id, "b")).await,
            value("family-as-b")
        );
        assert_eq!(
            snapshot(session, &current_family, DocArgs::owned_key(child.id, "a")).await,
            value("family-current-when-copied")
        );

        let admitted = storage.last_admitted();
        let copies = document_copies(&admitted);
        assert_eq!(copies.len(), 5);
        assert!(copies.iter().all(|write| matches!(
            copy_parts(write).0.scope,
            DocumentScope::Conversation { .. }
        )));
        assert!(copies.iter().all(|write| matches!(
            copy_parts(write).0.scope,
            DocumentScope::Conversation { conversation_id } if conversation_id == child.id
        )));
        let publication = publications.last();
        let copied = document_copy_changes(&publication);
        assert_eq!(copied.len(), 5);
        for change in &copied {
            let (record, conversation_id, source) = copy_change_parts(change);
            assert_eq!(record.created_at, publication.seq);
            assert_eq!(conversation_id, child.id);
            let write = copies
                .iter()
                .find(|candidate| copy_parts(candidate).0.id == record.id)
                .unwrap();
            assert_eq!(source, copy_parts(write).1);
        }

        let parent_record = find_conversation_document(storage, &as_of, parent_id).await;
        let child_record = find_conversation_document(storage, &as_of, child.id).await;
        assert_ne!(child_record.unwrap().id, parent_record.unwrap().id);

        {
            let as_of = as_of.clone();
            let child_id = child.id;
            commit(session, move |tx| {
                async move {
                    set(
                        &tx.doc(&as_of, DocArgs::owned(child_id), None).await?,
                        "value",
                        "child-independent",
                    )
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        assert_eq!(
            snapshot(session, &as_of, DocArgs::owned(parent_id)).await,
            value("as-after-fork")
        );
        assert_eq!(
            snapshot(session, &as_of, DocArgs::owned(child.id)).await,
            value("child-independent")
        );
        {
            let initial = initial.clone();
            let child_id = child.id;
            commit(session, move |tx| {
                async move {
                    set(
                        &tx.doc(&initial, DocArgs::owned(child_id), None).await?,
                        "value",
                        "child-created",
                    )
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        assert_eq!(
            snapshot(session, &initial, DocArgs::owned(child.id)).await,
            value("child-created")
        );
    }

    #[tokio::test]
    async fn uses_final_document_state_from_the_fork_entry_commit_while_excluding_later_same_commit_entries()
     {
        let doc_token = doc(
            "fork.same-commit",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "initial" }),
        );
        let test = open_test_session();
        let session = &test.session;
        let parent_id = create_conversation(session).await;
        let (fork_at, excluded) = {
            let doc_token = doc_token.clone();
            commit(session, move |tx| {
                async move {
                    let fork_at = tx
                        .append_entry(parent_id, EntryDraft::new("included"))
                        .await?
                        .id;
                    set(
                        &tx.doc(&doc_token, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "final-state-of-commit",
                    )?;
                    let excluded = tx
                        .append_entry(parent_id, EntryDraft::new("excluded"))
                        .await?
                        .id;
                    Ok((fork_at, excluded))
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let child = fork(session, parent_id, fork_at).await.unwrap();
        assert_eq!(
            snapshot(session, &doc_token, DocArgs::owned(child.id)).await,
            value("final-state-of-commit")
        );
        let child_id = child.id;
        let visible = commit(session, move |tx| {
            tx.scan_entries(EntryQuery::new(child_id), 10, None).boxed()
        })
        .await
        .unwrap();
        let ids: Vec<EntryId> = visible.items.iter().map(|entry| entry.id).collect();
        assert!(ids.contains(&fork_at));
        assert!(!ids.contains(&excluded));
    }

    #[tokio::test]
    async fn selects_the_entry_owning_ancestor_for_as_of_copies_and_the_immediate_parent_for_current_copies()
     {
        let as_of = doc(
            "fork.ancestry.as-of",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "initial" }),
        );
        let current = doc(
            "fork.ancestry.current",
            conversation(DocumentHistory::Latest, DocumentFork::Current),
            json!({ "value": "initial" }),
        );
        let test = open_test_session();
        let session = &test.session;
        let root_id = create_conversation(session).await;
        let inherited = {
            let (as_of, current) = (as_of.clone(), current.clone());
            commit(session, move |tx| {
                async move {
                    let inherited = tx.append_entry(root_id, EntryDraft::new("root")).await?.id;
                    set(
                        &tx.doc(&as_of, DocArgs::owned(root_id), None).await?,
                        "value",
                        "root-at-entry",
                    )?;
                    set(
                        &tx.doc(&current, DocArgs::owned(root_id), None).await?,
                        "value",
                        "root-current",
                    )?;
                    Ok(inherited)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let parent = fork(session, root_id, inherited).await.unwrap();
        let parent_entry = {
            let (as_of, current) = (as_of.clone(), current.clone());
            let parent_id = parent.id;
            commit(session, move |tx| {
                async move {
                    let entry = tx
                        .append_entry(parent_id, EntryDraft::new("parent"))
                        .await?
                        .id;
                    set(
                        &tx.doc(&as_of, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "parent-at-own-entry",
                    )?;
                    set(
                        &tx.doc(&current, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "parent-current",
                    )?;
                    Ok(entry)
                }
                .boxed()
            })
            .await
            .unwrap()
        };

        let inherited_fork = fork(session, parent.id, inherited).await.unwrap();
        assert_eq!(
            snapshot(session, &as_of, DocArgs::owned(inherited_fork.id)).await,
            value("root-at-entry")
        );
        assert_eq!(
            snapshot(session, &current, DocArgs::owned(inherited_fork.id)).await,
            value("parent-current")
        );

        let own_entry_fork = fork(session, parent.id, parent_entry).await.unwrap();
        assert_eq!(
            snapshot(session, &as_of, DocArgs::owned(own_entry_fork.id)).await,
            value("parent-at-own-entry")
        );
        assert_eq!(
            snapshot(session, &current, DocArgs::owned(own_entry_fork.id)).await,
            value("parent-current")
        );
    }

    #[tokio::test]
    async fn copies_the_stored_value_and_version_without_consulting_migration_definitions_or_migrated_caches()
     {
        let v1 = doc(
            "fork.stored-version",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "count": 1 }),
        );
        let migrations = Arc::new(AtomicUsize::new(0));
        let counted = migrations.clone();
        let v3 = doc_with(
            never_checkpoint(
                "fork.stored-version",
                3,
                Some(Arc::new(move |value: JsonObject, from_version: u32| {
                    assert_eq!(from_version, 1);
                    counted.fetch_add(1, Ordering::SeqCst);
                    let count = value
                        .get("count")
                        .and_then(Json::as_f64)
                        .unwrap_or_default();
                    Ok(Json::from(json!({ "count": count, "migrated": true })))
                })),
            ),
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "count": 0, "migrated": false }),
        );
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        let parent_id = create_conversation(session).await;
        let fork_at = {
            let v1 = v1.clone();
            commit(session, move |tx| {
                async move {
                    let fork_at = tx
                        .append_entry(parent_id, EntryDraft::new("point"))
                        .await?
                        .id;
                    tx.doc(&v1, DocArgs::owned(parent_id), None).await?;
                    Ok(fork_at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        session.unload_documents().await.unwrap();
        assert_eq!(
            snapshot(session, &v3, DocArgs::owned(parent_id)).await,
            Some(Json::from(json!({ "count": 1, "migrated": true })))
        );
        assert_eq!(migrations.load(Ordering::SeqCst), 1);

        let child = fork(session, parent_id, fork_at).await.unwrap();
        assert_eq!(migrations.load(Ordering::SeqCst), 1);
        let child_record = find_conversation_document(storage, &v1, child.id).await;
        let child_stored = storage
            .document(child_record.unwrap().id, DocumentPoint::Current, &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(child_stored.version, 1);
        assert_match_object(&child_stored.value.to_value(), &json!({ "count": 1 }));
        assert_eq!(
            snapshot(session, &v3, DocArgs::owned(child.id)).await,
            Some(Json::from(json!({ "count": 1, "migrated": true })))
        );
        assert_eq!(migrations.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn coalesces_a_typed_migration_and_override_into_the_copied_creation_base() {
        let v1 = doc(
            "fork.override",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "count": 2 }),
        );
        let checkpoints = Arc::new(AtomicUsize::new(0));
        let counted = checkpoints.clone();
        let v2 = doc_with(
            CommonDocDefinition {
                kind: "fork.override".to_owned(),
                version: 2,
                migrate: Some(Arc::new(|value: JsonObject, _| {
                    let count = value
                        .get("count")
                        .and_then(Json::as_f64)
                        .unwrap_or_default();
                    Ok(Json::from(json!({ "count": count, "migrated": true })))
                })),
                checkpoint_when: Arc::new(move |_, _, _| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Ok(false)
                }),
            },
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "count": 0, "migrated": false }),
        );
        let test = open_test_session();
        let (session, storage, publications) = (&test.session, &test.storage, &test.publications);
        let parent_id = create_conversation(session).await;
        let fork_at = {
            let v1 = v1.clone();
            commit(session, move |tx| {
                async move {
                    let fork_at = tx
                        .append_entry(parent_id, EntryDraft::new("point"))
                        .await?
                        .id;
                    tx.doc(&v1, DocArgs::owned(parent_id), None).await?;
                    Ok(fork_at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };

        let document_reads = storage.document_read_count.load(Ordering::SeqCst);
        let child = {
            let v2 = v2.clone();
            commit(session, move |tx| {
                async move {
                    let created = tx
                        .fork_conversation(parent_id, fork_at, ConversationOwnership::Ownerless)
                        .await?;
                    let value = tx.doc(&v2, DocArgs::owned(created.id), None).await?;
                    set(&value, "count", 9.0)?;
                    Ok(created)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        flush().await;
        assert_eq!(
            storage.document_read_count.load(Ordering::SeqCst),
            document_reads + 1
        );
        let creates = document_creates(&storage.last_admitted());
        assert_eq!(creates.len(), 1);
        let StorageWrite::DocumentCreate { content, .. } = &creates[0] else {
            unreachable!()
        };
        match content {
            DocumentContent::Base { version, value } => {
                assert_eq!(*version, 2);
                assert_match_object(&value.to_value(), &json!({ "count": 9, "migrated": true }));
            }
            other => panic!("expected a base, got {other:?}"),
        }
        assert_eq!(checkpoints.load(Ordering::SeqCst), 0);
        let changes = document_changes(&publications.last());
        assert_eq!(changes.len(), 1);
        assert!(matches!(
            changes[0],
            DocumentCommitChange::Change { version: 2, .. }
        ));
        assert_eq!(
            snapshot(session, &v2, DocArgs::owned(child.id)).await,
            Some(Json::from(json!({ "count": 9, "migrated": true })))
        );
        let parent_record = find_conversation_document(storage, &v1, parent_id).await;
        assert_eq!(
            storage
                .document(
                    parent_record.unwrap().id,
                    DocumentPoint::Current,
                    &context()
                )
                .await
                .unwrap()
                .unwrap()
                .version,
            1
        );
    }

    #[tokio::test]
    async fn copies_the_incarnation_alive_at_the_fork_point_across_retirement_and_recreation() {
        let doc_token = doc(
            "fork.incarnations",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "initial" }),
        );
        let test = open_test_session();
        let session = &test.session;
        let parent_id = create_conversation(session).await;
        let old_at = {
            let doc_token = doc_token.clone();
            commit(session, move |tx| {
                async move {
                    let at = tx.append_entry(parent_id, EntryDraft::new("old")).await?.id;
                    set(
                        &tx.doc(&doc_token, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "old",
                    )?;
                    Ok(at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let retired_at = {
            let doc_token = doc_token.clone();
            commit(session, move |tx| {
                async move {
                    let at = tx
                        .append_entry(parent_id, EntryDraft::new("retired"))
                        .await?
                        .id;
                    tx.retire_doc(&doc_token, DocArgs::owned(parent_id)).await?;
                    Ok(at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let new_at = {
            let doc_token = doc_token.clone();
            commit(session, move |tx| {
                async move {
                    let at = tx.append_entry(parent_id, EntryDraft::new("new")).await?.id;
                    set(
                        &tx.doc(&doc_token, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "new",
                    )?;
                    Ok(at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };

        let old_child = fork(session, parent_id, old_at).await.unwrap();
        let empty_child = fork(session, parent_id, retired_at).await.unwrap();
        let new_child = fork(session, parent_id, new_at).await.unwrap();
        assert_eq!(
            snapshot(session, &doc_token, DocArgs::owned(old_child.id)).await,
            value("old")
        );
        assert_eq!(
            snapshot(session, &doc_token, DocArgs::owned(empty_child.id)).await,
            None
        );
        assert_eq!(
            snapshot(session, &doc_token, DocArgs::owned(new_child.id)).await,
            value("new")
        );
    }

    #[tokio::test]
    async fn rejects_invisible_fork_points_before_admission_and_remains_usable() {
        let test = open_test_session();
        let (session, storage, publications) = (&test.session, &test.storage, &test.publications);
        let root_id = create_conversation(session).await;
        let (visible, hidden) = commit(session, move |tx| {
            async move {
                let visible = tx
                    .append_entry(root_id, EntryDraft::new("visible"))
                    .await?
                    .id;
                let hidden = tx
                    .append_entry(root_id, EntryDraft::new("hidden"))
                    .await?
                    .id;
                Ok((visible, hidden))
            }
            .boxed()
        })
        .await
        .unwrap();
        let parent = fork(session, root_id, visible).await.unwrap();
        flush().await;
        let commits = storage.commit_count();
        let published = publications.len();
        assert_throws(
            fork(session, parent.id, hidden).await,
            &format!("Entry {hidden} is not visible"),
        );
        flush().await;
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(publications.len(), published);
        let independent = create_ownerless(session).await.unwrap();
        assert_eq!(
            storage
                .conversation(independent.id, &context())
                .await
                .unwrap(),
            Some(independent)
        );
    }

    #[tokio::test]
    async fn rejects_duplicate_as_of_and_current_selections_for_one_child_address_before_admission()
    {
        let as_of = doc(
            "fork.duplicate-policy",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "as-of" }),
        );
        let current = doc(
            "fork.duplicate-policy",
            conversation(DocumentHistory::Latest, DocumentFork::Current),
            json!({ "value": "current" }),
        );
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        let parent_id = create_conversation(session).await;
        let old_at = {
            let as_of = as_of.clone();
            commit(session, move |tx| {
                async move {
                    let at = tx.append_entry(parent_id, EntryDraft::new("old")).await?.id;
                    tx.doc(&as_of, DocArgs::owned(parent_id), None).await?;
                    Ok(at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        {
            let as_of = as_of.clone();
            commit(session, move |tx| {
                async move { tx.retire_doc(&as_of, DocArgs::owned(parent_id)).await }.boxed()
            })
            .await
            .unwrap();
        }
        {
            let current = current.clone();
            commit(session, move |tx| {
                async move {
                    tx.doc(&current, DocArgs::owned(parent_id), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let commits = storage.commit_count();
        assert_throws(
            fork(session, parent_id, old_at).await,
            "Fork selects multiple source documents",
        );
        assert_eq!(storage.commit_count(), commits);
        let independent = create_ownerless(session).await.unwrap();
        assert_eq!(
            storage
                .conversation(independent.id, &context())
                .await
                .unwrap(),
            Some(independent)
        );
    }

    #[tokio::test]
    async fn rejects_current_and_as_of_source_writes_in_the_fork_transaction() {
        let current = doc(
            "fork.same-transaction-current",
            conversation(DocumentHistory::Latest, DocumentFork::Current),
            json!({ "value": "committed" }),
        );
        let as_of = doc(
            "fork.same-transaction-as-of",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "committed" }),
        );
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        let parent_id = create_conversation(session).await;
        let fork_at = {
            let (current, as_of) = (current.clone(), as_of.clone());
            commit(session, move |tx| {
                async move {
                    let at = tx
                        .append_entry(parent_id, EntryDraft::new("point"))
                        .await?
                        .id;
                    tx.doc(&current, DocArgs::owned(parent_id), None).await?;
                    tx.doc(&as_of, DocArgs::owned(parent_id), None).await?;
                    Ok(at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let commits = storage.commit_count();
        {
            let current = current.clone();
            assert_throws(
                commit(session, move |tx| {
                    async move {
                        set(
                            &tx.doc(&current, DocArgs::owned(parent_id), None).await?,
                            "value",
                            "before-fork",
                        )?;
                        tx.fork_conversation(parent_id, fork_at, ConversationOwnership::Ownerless)
                            .await?;
                        Ok(())
                    }
                    .boxed()
                })
                .await,
                "Cannot change fork source document",
            );
        }
        {
            let current = current.clone();
            assert_throws(
                commit(session, move |tx| {
                    async move {
                        tx.fork_conversation(parent_id, fork_at, ConversationOwnership::Ownerless)
                            .await?;
                        set(
                            &tx.doc(&current, DocArgs::owned(parent_id), None).await?,
                            "value",
                            "after-fork",
                        )
                    }
                    .boxed()
                })
                .await,
                "Cannot change fork source document",
            );
        }
        {
            let as_of = as_of.clone();
            assert_throws(
                commit(session, move |tx| {
                    async move {
                        set(
                            &tx.doc(&as_of, DocArgs::owned(parent_id), None).await?,
                            "value",
                            "as-of-write",
                        )?;
                        tx.fork_conversation(parent_id, fork_at, ConversationOwnership::Ownerless)
                            .await?;
                        Ok(())
                    }
                    .boxed()
                })
                .await,
                "Cannot change fork source document",
            );
        }
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(
            snapshot(session, &current, DocArgs::owned(parent_id)).await,
            value("committed")
        );
        let child = fork(session, parent_id, fork_at).await.unwrap();
        assert_eq!(
            snapshot(session, &current, DocArgs::owned(child.id)).await,
            value("committed")
        );
    }

    #[tokio::test]
    async fn rolls_every_copied_base_back_when_later_pre_admission_assembly_fails() {
        let copied = doc(
            "fork.rollback.copied",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "copied" }),
        );
        let fail_checkpoint = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let failing = fail_checkpoint.clone();
        let failure = doc_with(
            CommonDocDefinition {
                kind: "fork.rollback.failure".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(move |_, _, _| {
                    if failing.load(Ordering::SeqCst) {
                        return Err(plain_error("checkpoint failed"));
                    }
                    Ok(false)
                }),
            },
            DocumentSemantics::Session,
            json!({ "count": 0 }),
        );
        let test = open_test_session();
        let (session, storage, publications) = (&test.session, &test.storage, &test.publications);
        let parent_id = create_conversation(session).await;
        let fork_at = {
            let (copied, failure) = (copied.clone(), failure.clone());
            commit(session, move |tx| {
                async move {
                    let at = tx
                        .append_entry(parent_id, EntryDraft::new("point"))
                        .await?
                        .id;
                    tx.doc(&copied, DocArgs::owned(parent_id), None).await?;
                    tx.doc(&failure, DocArgs::session(), None).await?;
                    Ok(at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        flush().await;
        let commits = storage.commit_count();
        let published = publications.len();
        let child_id = slot::<ConversationId>();
        {
            let (failure, child_id) = (failure.clone(), child_id.clone());
            assert_throws(
                commit(session, move |tx| {
                    async move {
                        let created = tx
                            .fork_conversation(parent_id, fork_at, ConversationOwnership::Ownerless)
                            .await?;
                        *child_id.lock() = Some(created.id);
                        set(
                            &tx.doc(&failure, DocArgs::session(), None).await?,
                            "count",
                            1.0,
                        )
                    }
                    .boxed()
                })
                .await,
                "checkpoint failed",
            );
        }
        flush().await;
        assert_eq!(storage.commit_count(), commits);
        assert_eq!(publications.len(), published);
        let child_id = child_id.lock().expect("the fork ran");
        assert_eq!(
            storage.conversation(child_id, &context()).await.unwrap(),
            None
        );
        fail_checkpoint.store(false, Ordering::SeqCst);
        {
            let failure = failure.clone();
            commit(session, move |tx| {
                async move {
                    set(
                        &tx.doc(&failure, DocArgs::session(), None).await?,
                        "count",
                        2.0,
                    )
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        assert_eq!(
            snapshot(session, &failure, DocArgs::session()).await,
            Some(Json::from(json!({ "count": 2 })))
        );
        assert_eq!(
            snapshot(session, &copied, DocArgs::owned(parent_id)).await,
            value("copied")
        );
    }

    #[tokio::test]
    async fn fails_the_session_on_a_rejected_fork_commit_which_leaves_no_effect() {
        let doc_token = doc(
            "fork.storage-rejected",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "source" }),
        );
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        let parent_id = create_conversation(session).await;
        let fork_at = {
            let doc_token = doc_token.clone();
            commit(session, move |tx| {
                async move {
                    let at = tx
                        .append_entry(parent_id, EntryDraft::new("point"))
                        .await?
                        .id;
                    tx.doc(&doc_token, DocArgs::owned(parent_id), None).await?;
                    Ok(at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let rejected_child_id = slot::<ConversationId>();
        let rejection = plain_error("copy rejected");
        storage.fail_next_commit(rejection.clone());
        let rejected = {
            let rejected_child_id = rejected_child_id.clone();
            commit(session, move |tx| {
                async move {
                    let created = tx
                        .fork_conversation(parent_id, fork_at, ConversationOwnership::Ownerless)
                        .await?;
                    *rejected_child_id.lock() = Some(created.id);
                    Ok(())
                }
                .boxed()
            })
            .await
        };
        assert!(rejected.unwrap_err().ptr_eq(&rejection));
        let failed = create_ownerless(session).await.unwrap_err();
        let failed = failed
            .downcast_ref::<SessionFailed>()
            .expect("expected SessionFailed");
        assert!(failed.cause.ptr_eq(&rejection));
        // The failed Session closed its Storage; reopened, it holds nothing of the batch.
        match session.closed_future().await {
            SessionEnd::Failed { error } => assert!(error.ptr_eq(&rejection)),
            SessionEnd::Closed => panic!("expected a failed Session"),
        }
        let rejected_child_id = rejected_child_id.lock().expect("the fork ran");
        assert_eq!(
            storage
                .reopen()
                .conversation(rejected_child_id, &context())
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn retires_a_copied_document_and_can_recreate_the_address_in_the_fork_transaction() {
        let doc_token = doc(
            "fork.retire-recreate",
            conversation(DocumentHistory::Rewindable, DocumentFork::AsOf),
            json!({ "value": "fresh" }),
        );
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        let parent_id = create_conversation(session).await;
        let fork_at = {
            let doc_token = doc_token.clone();
            commit(session, move |tx| {
                async move {
                    let at = tx
                        .append_entry(parent_id, EntryDraft::new("point"))
                        .await?
                        .id;
                    set(
                        &tx.doc(&doc_token, DocArgs::owned(parent_id), None).await?,
                        "value",
                        "copied",
                    )?;
                    Ok(at)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let child = {
            let doc_token = doc_token.clone();
            commit(session, move |tx| {
                async move {
                    let created = tx
                        .fork_conversation(parent_id, fork_at, ConversationOwnership::Ownerless)
                        .await?;
                    tx.retire_doc(&doc_token, DocArgs::owned(created.id))
                        .await?;
                    set(
                        &tx.doc(&doc_token, DocArgs::owned(created.id), None).await?,
                        "value",
                        "replacement",
                    )?;
                    Ok(created)
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let writes = storage.last_commit();
        assert_eq!(
            count_type(&writes, |write| matches!(
                write,
                StorageWrite::DocumentCopy { .. }
            )),
            1
        );
        assert_eq!(
            count_type(&writes, |write| matches!(
                write,
                StorageWrite::DocumentCreate { .. }
            )),
            1
        );
        assert_eq!(
            count_type(&writes, |write| matches!(
                write,
                StorageWrite::DocumentRetire { .. }
            )),
            1
        );
        assert_eq!(
            snapshot(session, &doc_token, DocArgs::owned(child.id)).await,
            value("replacement")
        );
    }

    #[tokio::test]
    async fn copies_only_conversation_documents_leaving_session_and_task_documents_in_their_original_scopes()
     {
        let copied = doc(
            "fork.scope.conversation",
            conversation(DocumentHistory::Latest, DocumentFork::Current),
            json!({ "value": "conversation" }),
        );
        let session_only = doc(
            "fork.scope.session",
            DocumentSemantics::Session,
            json!({ "value": "session" }),
        );
        let task_only = doc(
            "fork.scope.task",
            DocumentSemantics::Task,
            json!({ "value": "task" }),
        );
        let mut phases = indexmap::IndexMap::new();
        phases.insert(
            "start".to_owned(),
            Arc::new(|_, _, _| async { Ok(()) }.boxed()) as _,
        );
        let work: Task<JsonValue, JsonValue, JsonValue, ()> = define_task(TaskDefinition {
            name: "fork.scope.work".to_owned(),
            version: 1,
            initial: Arc::new(|_input: &JsonValue| Ok(json!({ "phase": "start" }))),
            phases,
            abort: Arc::new(|_, _, _| async { Ok(()) }.boxed()),
            migrate: None,
            hooks: None,
        })
        .unwrap();
        let work = Arc::new(work);
        let test = open_test_session();
        let (session, storage, publications) = (&test.session, &test.storage, &test.publications);
        let parent_id = create_conversation(session).await;
        let (fork_at, task_id): (EntryId, TaskId) = {
            let (copied, session_only, task_only, work) = (
                copied.clone(),
                session_only.clone(),
                task_only.clone(),
                work.clone(),
            );
            commit(session, move |tx| {
                async move {
                    let at = tx
                        .append_entry(parent_id, EntryDraft::new("point"))
                        .await?
                        .id;
                    let task_id = tx
                        .create_task(
                            &*work,
                            JsonValue::Null,
                            TaskOptions {
                                conversation_id: Some(parent_id),
                                ..TaskOptions::new(TaskOwnership::Conversation)
                            }
                            .into(),
                        )
                        .await?;
                    tx.doc(&copied, DocArgs::owned(parent_id), None).await?;
                    tx.doc(&session_only, DocArgs::session(), None).await?;
                    tx.doc(&task_only, DocArgs::owned(task_id), None).await?;
                    Ok((at, task_id))
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let child = fork(session, parent_id, fork_at).await.unwrap();
        flush().await;
        let copies = document_copies(&storage.last_commit());
        assert_eq!(
            copies
                .iter()
                .map(|write| copy_parts(write).0.kind.clone())
                .collect::<Vec<_>>(),
            vec![copied.definition.kind.clone()]
        );
        assert_eq!(
            document_copy_changes(&publications.last())
                .iter()
                .map(|change| copy_change_parts(change).0.kind.clone())
                .collect::<Vec<_>>(),
            vec![copied.definition.kind.clone()]
        );
        assert_eq!(
            snapshot(session, &copied, DocArgs::owned(child.id)).await,
            value("conversation")
        );
        assert_eq!(
            snapshot(session, &session_only, DocArgs::session()).await,
            value("session")
        );
        assert_eq!(
            snapshot(session, &task_only, DocArgs::owned(task_id)).await,
            value("task")
        );
    }

    #[tokio::test]
    async fn copies_every_family_member_across_storage_scan_pages() {
        let family_token = family(
            "fork.pagination",
            conversation(DocumentHistory::Latest, DocumentFork::Current),
        );
        let test = open_test_session();
        let (session, storage) = (&test.session, &test.storage);
        let parent_id = create_conversation(session).await;
        let fork_at = commit(session, move |tx| {
            async move {
                Ok(tx
                    .append_entry(parent_id, EntryDraft::new("point"))
                    .await?
                    .id)
            }
            .boxed()
        })
        .await
        .unwrap();
        {
            let family_token = family_token.clone();
            commit(session, move |tx| {
                async move {
                    let family_token = &family_token;
                    futures::future::try_join_all((0..260).map(|index| async move {
                        tx.doc(
                            family_token,
                            DocArgs::owned_key(parent_id, format!("member-{index}")),
                            Some(json!(index)),
                        )
                        .await
                    }))
                    .await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let child = fork(session, parent_id, fork_at).await.unwrap();
        assert_eq!(document_copies(&storage.last_commit()).len(), 260);
        assert_eq!(
            snapshot(
                session,
                &family_token,
                DocArgs::owned_key(child.id, "member-0")
            )
            .await,
            Some(Json::from(json!({ "value": 0 })))
        );
        assert_eq!(
            snapshot(
                session,
                &family_token,
                DocArgs::owned_key(child.id, "member-259")
            )
            .await,
            Some(Json::from(json!({ "value": 259 })))
        );
    }
}
