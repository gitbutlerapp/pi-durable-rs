//! Port of packages/durable/test/session-definitions.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Upstream's cases check TypeScript types with `expectTypeOf` and `@ts-expect-error`. Rust checks the same at
//!   compile time: each `check` function binds what a call returns to the type upstream expects, and the forms
//!   upstream marks as errors (a definition without `checkpoint_when`, a fractional version, a seed of the wrong type)
//!   do not compile, so they are left out. The overloads take their owner and key as `DocArgs`, which the types cannot
//!   tie to the token's scope; the Session checks them at run time (session-tables cases).
//! - Typed entries: `Tx.entry(token, id)` is `entry_of`, `Tx.appendEntry(token, ...)` is `append_typed_entry`, and both
//!   return the `EntryRecord`.

use std::marker::PhantomData;
use std::sync::Arc;

use chord::delta::{Draft, Json};
use chord::json::JsonValue;
use pi_durable::documents::{AnyDocToken, define_doc, define_doc_family};
use pi_durable::entries::define_entry;
use pi_durable::session::session::create_session;
use pi_durable::session::transaction::Transaction;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::types::{
    CommonDocDefinition, ConversationId, DocArgs, DocDefinition, DocFamilyDefinition,
    DocFamilyToken, DocToken, DocumentFork, DocumentHistory, DocumentReader, DocumentSemantics,
    DocumentWatch, EntryDraft, EntryId, EntryRecord, JsonObject, NoData, ROOT_CONVERSATION_ID,
    Session, TaskId, Tx, TypedEntryDraft,
};
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::session_support::context;

/// `type State = { value: number }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct State {
    value: f64,
}

fn initial() -> Result<JsonObject, AbortReason> {
    Ok(Json::from(json!({ "value": 0 })))
}

fn common(kind: &str) -> CommonDocDefinition {
    CommonDocDefinition {
        kind: kind.to_owned(),
        version: 1,
        migrate: None,
        checkpoint_when: Arc::new(|_, _, _| Ok(false)),
    }
}

fn doc(kind: &str, semantics: DocumentSemantics) -> DocToken<State> {
    define_doc(DocDefinition::<State> {
        common: common(kind),
        semantics,
        initial: Arc::new(initial),
        _value: PhantomData,
    })
    .unwrap()
}

fn family(kind: &str, semantics: DocumentSemantics) -> DocFamilyToken<State, f64> {
    define_doc_family(DocFamilyDefinition::<State, f64> {
        common: common(kind),
        semantics,
        initial: Arc::new(|seed: &JsonValue| Ok(Json::from(json!({ "value": seed })))),
        _value: PhantomData,
    })
    .unwrap()
}

fn session_doc() -> DocToken<State> {
    doc("t.session", DocumentSemantics::Session)
}

fn latest_doc() -> DocToken<State> {
    doc(
        "t.latest",
        DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Current,
        },
    )
}

fn rewindable_doc() -> DocToken<State> {
    doc(
        "t.rewindable",
        DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::AsOf,
        },
    )
}

fn task_doc() -> DocToken<State> {
    doc("t.task", DocumentSemantics::Task)
}

fn session_family() -> DocFamilyToken<State, f64> {
    family("t.session-family", DocumentSemantics::Session)
}

fn conversation_family() -> DocFamilyToken<State, f64> {
    family(
        "t.conversation-family",
        DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::Initial,
        },
    )
}

fn task_family() -> DocFamilyToken<State, f64> {
    family("t.task-family", DocumentSemantics::Task)
}

fn erased<T>(token: &DocToken<T>) -> AnyDocToken {
    token.erased()
}

fn erased_family<T, I>(token: &DocFamilyToken<T, I>) -> AnyDocToken {
    token.erased()
}

mod document_definitions {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn requires_an_explicit_checkpoint_predicate_for_documents_and_families() {
        // `checkpoint_when` is a required field of `CommonDocDefinition`: a definition without it does not compile.
        let check = || {
            define_doc(DocDefinition::<State> {
                common: common("t.missing-checkpoint"),
                semantics: DocumentSemantics::Session,
                initial: Arc::new(initial),
                _value: PhantomData,
            })
            .unwrap();
            family("t.missing-family-checkpoint", DocumentSemantics::Session);
        };
        check();
    }

    #[test]
    fn validates_persisted_version_semantics() {
        let versioned = |version: u32| {
            define_doc(DocDefinition::<State> {
                common: CommonDocDefinition {
                    version,
                    ..common("k")
                },
                semantics: DocumentSemantics::Session,
                initial: Arc::new(initial),
                _value: PhantomData,
            })
        };
        let refused = versioned(0).err().expect("version 0 is refused");
        assert!(
            refused.message.contains("positive integer"),
            "{}",
            refused.message
        );
        // A fractional version (`1.5`) is not a `u32`: it does not compile.
        assert_eq!(doc("", DocumentSemantics::Session).definition.kind, "");
        assert_eq!(session_doc().definition.kind, "t.session");
    }

    /// The draft every document overload returns, and the retirements of every scope.
    async fn check_overloads(
        tx: &Transaction,
        conversation_id: ConversationId,
        task_id: TaskId,
    ) -> Result<(), AbortReason> {
        let _: Draft = tx
            .doc(&erased(&session_doc()), DocArgs::session(), None)
            .await?;
        let _: Draft = tx
            .doc(
                &erased(&latest_doc()),
                DocArgs::owned(conversation_id),
                None,
            )
            .await?;
        let _: Draft = tx
            .doc(
                &erased(&rewindable_doc()),
                DocArgs::owned(conversation_id),
                None,
            )
            .await?;
        let _: Draft = tx
            .doc(&erased(&task_doc()), DocArgs::owned(task_id), None)
            .await?;
        let _: Draft = tx
            .doc(
                &erased_family(&session_family()),
                DocArgs::key("k"),
                Some(json!(1)),
            )
            .await?;
        let _: Draft = tx
            .doc(
                &erased_family(&conversation_family()),
                DocArgs::owned_key(conversation_id, "k"),
                Some(json!(1)),
            )
            .await?;
        let _: Draft = tx
            .doc(
                &erased_family(&task_family()),
                DocArgs::owned_key(task_id, "k"),
                Some(json!(1)),
            )
            .await?;
        tx.retire_doc(&erased(&session_doc()), DocArgs::session())
            .await?;
        tx.retire_doc(&erased(&latest_doc()), DocArgs::owned(conversation_id))
            .await?;
        tx.retire_doc(&erased(&task_doc()), DocArgs::owned(task_id))
            .await?;
        tx.retire_doc(&erased_family(&session_family()), DocArgs::key("k"))
            .await?;
        tx.retire_doc(
            &erased_family(&conversation_family()),
            DocArgs::owned_key(conversation_id, "k"),
        )
        .await?;
        tx.retire_doc(
            &erased_family(&task_family()),
            DocArgs::owned_key(task_id, "k"),
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn types_every_owner_key_and_seed_overload() {
        let session = create_session(Arc::new(MemoryStorage::new()), None);
        // The overloads type-check; `check_overloads` is not run, as upstream's `check` is not.
        let _check = check_overloads;

        let _: Option<JsonObject> = session
            .snapshot(&erased(&session_doc()), DocArgs::session(), &context())
            .await
            .unwrap();
        let task_id: TaskId = pi_durable::ids::id_from_number(1);
        let _: Option<JsonObject> = session
            .snapshot(
                &erased(&latest_doc()),
                DocArgs::owned(ROOT_CONVERSATION_ID),
                &context(),
            )
            .await
            .unwrap();
        let _: Option<JsonObject> = session
            .snapshot(&erased(&task_doc()), DocArgs::owned(task_id), &context())
            .await
            .unwrap();
        let _: Option<JsonObject> = session
            .snapshot(
                &erased_family(&session_family()),
                DocArgs::key("k"),
                &context(),
            )
            .await
            .unwrap();
        let _: Option<JsonObject> = session
            .snapshot(
                &erased_family(&conversation_family()),
                DocArgs::owned_key(ROOT_CONVERSATION_ID, "k"),
                &context(),
            )
            .await
            .unwrap();
        let _: Option<JsonObject> = session
            .snapshot(
                &erased_family(&task_family()),
                DocArgs::owned_key(task_id, "k"),
                &context(),
            )
            .await
            .unwrap();
        // A snapshot takes no creation seed: `snapshot` has no seed parameter.
        session.close(&context()).await.unwrap();
    }

    /// Historical reads, watches, and typed entries, with the types upstream expects.
    async fn check_reads(
        session: &dyn Session,
        tx: &Transaction,
        conversation_id: ConversationId,
        task_id: TaskId,
        at: EntryId,
    ) -> Result<(), AbortReason> {
        #[derive(Serialize)]
        struct Text {
            text: String,
        }
        let note = define_entry::<Text>("t.note").map_err(AbortReason::error)?;
        let marker = define_entry::<NoData>("t.marker").map_err(AbortReason::error)?;
        let _: Option<JsonObject> = session
            .snapshot_as_of(
                &erased(&rewindable_doc()),
                DocArgs::owned(conversation_id),
                at,
                &context(),
            )
            .await?;
        let _: Option<JsonObject> = session
            .snapshot_as_of(
                &erased_family(&conversation_family()),
                DocArgs::owned_key(conversation_id, "k"),
                at,
                &context(),
            )
            .await?;

        let _: Option<DocumentWatch> = session
            .watch_doc(&erased(&session_doc()), DocArgs::session(), &context())
            .await?;
        let _: Option<DocumentWatch> = session
            .watch_doc(
                &erased(&latest_doc()),
                DocArgs::owned(conversation_id),
                &context(),
            )
            .await?;
        let _: Option<DocumentWatch> = session
            .watch_doc(&erased(&task_doc()), DocArgs::owned(task_id), &context())
            .await?;
        let _: Option<DocumentWatch> = session
            .watch_doc(
                &erased_family(&session_family()),
                DocArgs::key("k"),
                &context(),
            )
            .await?;
        let _: Option<DocumentWatch> = session
            .watch_doc(
                &erased_family(&conversation_family()),
                DocArgs::owned_key(conversation_id, "k"),
                &context(),
            )
            .await?;
        let _: Option<DocumentWatch> = session
            .watch_doc(
                &erased_family(&task_family()),
                DocArgs::owned_key(task_id, "k"),
                &context(),
            )
            .await?;

        let _: Option<EntryRecord> = Tx::entry(tx, at).await?;
        let _: Option<EntryRecord> = tx.entry_of(&note, at).await?;
        let _: EntryRecord = tx
            .append_entry(conversation_id, EntryDraft::new("t.raw"))
            .await?;
        let appended: EntryRecord = tx
            .append_typed_entry(
                &note,
                conversation_id,
                TypedEntryDraft {
                    model: None,
                    data: Some(Text {
                        text: "x".to_owned(),
                    }),
                    head: None,
                    edits: None,
                },
            )
            .await?;
        let _: Option<JsonValue> = appended.data;
        let _: EntryRecord = tx
            .append_typed_entry(
                &marker,
                conversation_id,
                TypedEntryDraft {
                    model: None,
                    data: None,
                    head: None,
                    edits: None,
                },
            )
            .await?;
        Ok(())
    }

    #[test]
    fn types_historical_reads_states_watches_and_typed_entries() {
        // The reads type-check; `check_reads` is not run, as upstream's `check` is not.
        let _check = check_reads;
    }
}
