//! Port of packages/durable/test/codemode-checkpoints.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `storage.commits.at(-1)` is `ControlledStorage::last_commit()`, compared as the JSON each write serializes to.

mod built_in_document_checkpoint_policies {
    use chord::delta::Json;
    use futures::FutureExt;
    use pi_durable::EntryId;
    use pi_durable::codemode::codemode::{
        CODEMODE_JOURNAL_DOC, CODEMODE_RUN_DOC, CODEMODE_STORE_DOC,
    };
    use pi_durable::harness::tool::NESTED_CALL_DOC;
    use pi_durable::types::{
        CheckpointInfo, ConversationOwnership, DocArgs, DocumentAddress, DocumentPoint,
        DocumentReader, DocumentScope, EntryDraft, Session, Storage, Tx,
    };
    use serde_json::json;

    use crate::session_support::{context, create_conversation, open_test_session, tx_change};

    #[test]
    fn keeps_task_scoped_documents_as_deltas_until_their_task_retires() {
        let info = CheckpointInfo {
            deltas_since_base: 1000,
        };
        assert!(
            !(NESTED_CALL_DOC.definition.checkpoint_when)(&Json::from(json!({})), &[], info)
                .unwrap()
        );
        assert!(
            !(CODEMODE_RUN_DOC.definition.checkpoint_when)(&Json::from(json!({})), &[], info)
                .unwrap()
        );
        assert!(
            !(CODEMODE_JOURNAL_DOC.definition.checkpoint_when)(
                &Json::from(json!({ "entries": [] })),
                &[],
                info
            )
            .unwrap()
        );
    }

    /// `(await tx.doc(CodemodeStoreDoc, conversationId)).values.counter = counter`, and an entry when `entry`.
    async fn set_counter(
        session: &pi_durable::session::session::SessionImpl,
        conversation_id: pi_durable::ConversationId,
        counter: f64,
        entry: bool,
    ) -> Option<EntryId> {
        session
            .commit(
                tx_change(move |tx: &dyn Tx| {
                    async move {
                        let draft = tx
                            .doc(
                                &CODEMODE_STORE_DOC.erased(),
                                DocArgs::owned(conversation_id),
                                None,
                            )
                            .await?;
                        draft
                            .at("values")
                            .and_then(|values| values.set("counter", counter))
                            .map_err(pi_js::AbortReason::error)?;
                        if !entry {
                            return Ok(None);
                        }
                        Ok(Some(
                            tx.append_entry(conversation_id, EntryDraft::new("test.counter"))
                                .await?
                                .id,
                        ))
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn checkpoints_the_codemode_store_after_64_deltas_without_changing_historical_reads_or_forks()
     {
        let opened = open_test_session();
        let (session, storage) = (&opened.session, &opened.storage);
        let conversation_id = create_conversation(session).await;
        let mut cutoff = set_counter(session, conversation_id, 0.0, true)
            .await
            .unwrap();
        let record = storage
            .find_document(
                &DocumentAddress {
                    kind: CODEMODE_STORE_DOC.definition.kind.clone(),
                    scope: DocumentScope::Conversation { conversation_id },
                    key: None,
                },
                DocumentPoint::Current,
                &context(),
            )
            .await
            .unwrap()
            .expect("Expected codemode store");
        for counter in 1..=64 {
            let entry = set_counter(session, conversation_id, f64::from(counter), true)
                .await
                .unwrap();
            if counter == 32 {
                cutoff = entry;
            }
        }
        let deltas = || async {
            storage
                .document(record.id, DocumentPoint::Current, &context())
                .await
                .unwrap()
                .map(|document| document.deltas_since_base)
        };
        assert_eq!(deltas().await, Some(64));
        set_counter(session, conversation_id, 65.0, false).await;
        assert_eq!(deltas().await, Some(0));
        let last: Vec<serde_json::Value> = storage
            .last_commit()
            .iter()
            .map(|write| serde_json::to_value(write).unwrap())
            .collect();
        assert!(
            last.contains(&json!({
                "type": "document.change",
                "id": serde_json::to_value(record.id).unwrap(),
                "content": { "kind": "base", "version": 1, "value": { "values": { "counter": 65 } } },
            })),
            "{last:?}"
        );
        assert_eq!(
            session
                .snapshot_as_of(
                    &CODEMODE_STORE_DOC.erased(),
                    DocArgs::owned(conversation_id),
                    cutoff,
                    &context()
                )
                .await
                .unwrap()
                .map(|value| value.to_value()),
            Some(json!({ "values": { "counter": 32 } }))
        );
        let fork = session
            .commit(
                tx_change(move |tx: &dyn Tx| {
                    async move {
                        Ok(tx
                            .fork_conversation(
                                conversation_id,
                                cutoff,
                                ConversationOwnership::Ownerless,
                            )
                            .await?
                            .id)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .snapshot(
                    &CODEMODE_STORE_DOC.erased(),
                    DocArgs::owned(fork),
                    &context()
                )
                .await
                .unwrap()
                .map(|value| value.to_value()),
            Some(json!({ "values": { "counter": 32 } }))
        );
        set_counter(session, conversation_id, 66.0, false).await;
        assert_eq!(deltas().await, Some(1));
        session.close(&context()).await.unwrap();
    }
}
