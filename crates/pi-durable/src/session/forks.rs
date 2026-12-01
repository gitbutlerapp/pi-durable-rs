//! Port of packages/durable/src/session/forks.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - A thrown `new Error(message)` is an [`AbortReason`] holding a [`PlainError`] with the same message.
//! - `copiedAddresses` is a `HashSet<String>` of `address_id()` texts, as upstream's `Set<string>`.

use std::collections::HashSet;

use chord::context::Context;
use chord::watch::PlainError;
use pi_js::AbortReason;

use crate::documents::address_id;
use crate::ids::id_from_number;
use crate::types::{
    ConversationId, Cursor, DocumentAddress, DocumentCopySource, DocumentCreate, DocumentFork,
    DocumentHistory, DocumentId, DocumentPoint, DocumentQuery, DocumentScope, EntryId, Storage,
};

const SCAN_PAGE_SIZE: usize = 256;

/// `ForkPolicy`: the `fork` setting a pass of the scan copies, `asOf` or `current`.
type ForkPolicy = DocumentFork;

/// One definition-free document copy to create with a forked conversation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkDocumentCopy {
    pub record: DocumentCreate,
    pub source: DocumentCopySource,
}

/// Select every persisted conversation document copied by one fork.
pub async fn prepare_fork_document_copies(
    storage: &dyn Storage,
    parent_conversation_id: ConversationId,
    at: EntryId,
    child_conversation_id: ConversationId,
    context: &Context,
) -> Result<Vec<ForkDocumentCopy>, AbortReason> {
    let Some(entry) = storage
        .entry_in(parent_conversation_id, at, context)
        .await?
    else {
        return Err(AbortReason::error(PlainError {
            message: format!(
                "Entry {at} is not visible from conversation {parent_conversation_id}"
            ),
        }));
    };

    let mut copies = Vec::new();
    let mut copied_addresses = HashSet::new();
    collect_copies(
        storage,
        entry.entry.conversation_id,
        DocumentPoint::Seq(entry.commit_seq),
        DocumentFork::AsOf,
        child_conversation_id,
        &mut copies,
        &mut copied_addresses,
        context,
    )
    .await?;
    collect_copies(
        storage,
        parent_conversation_id,
        DocumentPoint::Current,
        DocumentFork::Current,
        child_conversation_id,
        &mut copies,
        &mut copied_addresses,
        context,
    )
    .await?;
    Ok(copies)
}

/// `scope` is the conversation scope `{ kind: "conversation", conversationId: scope_conversation_id }`.
#[allow(clippy::too_many_arguments)]
async fn collect_copies(
    storage: &dyn Storage,
    scope_conversation_id: ConversationId,
    at: DocumentPoint,
    policy: ForkPolicy,
    child_conversation_id: ConversationId,
    copies: &mut Vec<ForkDocumentCopy>,
    copied_addresses: &mut HashSet<String>,
    context: &Context,
) -> Result<(), AbortReason> {
    let scope = DocumentScope::Conversation {
        conversation_id: scope_conversation_id,
    };
    let query = DocumentQuery {
        scope,
        at,
        kind: None,
    };
    let mut cursor: Option<Cursor> = None;
    loop {
        let page = storage
            .scan_documents(&query, SCAN_PAGE_SIZE, cursor.as_ref(), context)
            .await?;
        for source in page.items {
            if source.scope.kind() != "conversation" || source.fork != Some(policy) {
                continue;
            }
            let id: DocumentId = id_from_number(storage.mint_id().await?);
            let history = if source.history == Some(DocumentHistory::Latest) {
                DocumentHistory::Latest
            } else {
                DocumentHistory::Rewindable
            };
            let record = DocumentCreate {
                id,
                kind: source.kind.clone(),
                key: source.key.clone(),
                scope: DocumentScope::Conversation {
                    conversation_id: child_conversation_id,
                },
                history: Some(history),
                fork: source.fork,
            };
            let copy_address = address_id(&DocumentAddress {
                kind: record.kind.clone(),
                scope: record.scope,
                key: record.key.clone(),
            });
            if copied_addresses.contains(&copy_address) {
                let member = match &record.key {
                    None => record.kind.clone(),
                    Some(key) => format!("{}/{key}", record.kind),
                };
                return Err(AbortReason::error(PlainError {
                    message: format!("Fork selects multiple source documents for {member}"),
                }));
            }
            copied_addresses.insert(copy_address);
            copies.push(ForkDocumentCopy {
                record,
                source: DocumentCopySource { id: source.id, at },
            });
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::cached_storage::tests::FakeStorage;
    use crate::types::{DocumentRecord, EntryRecord, Seq, StoredEntry};
    use chord::context::BACKGROUND_CONTEXT;

    fn document(
        id: u64,
        key: Option<&str>,
        conversation: u64,
        fork: DocumentFork,
    ) -> DocumentRecord {
        DocumentRecord {
            id: DocumentId(id),
            kind: "notes".to_owned(),
            key: key.map(str::to_owned),
            scope: DocumentScope::Conversation {
                conversation_id: ConversationId(conversation),
            },
            history: Some(DocumentHistory::Rewindable),
            fork: Some(fork),
            created_at: Seq(1),
            retired_at: None,
        }
    }

    fn storage_with(documents: Vec<DocumentRecord>) -> FakeStorage {
        let storage = FakeStorage::default();
        storage.entries.lock().insert(
            EntryId(10),
            StoredEntry {
                entry: EntryRecord {
                    id: EntryId(10),
                    conversation_id: ConversationId(1),
                    kind: "note".to_owned(),
                    model: None,
                    data: None,
                    head: None,
                    edits: None,
                    by_task_id: None,
                    key_order: Default::default(),
                },
                commit_seq: Seq(4),
            },
        );
        *storage.documents.lock() = documents;
        storage
    }

    #[tokio::test]
    async fn copies_as_of_documents_at_the_fork_point_and_current_ones_now() {
        let storage = storage_with(vec![
            document(20, Some("a"), 1, DocumentFork::AsOf),
            document(21, Some("b"), 1, DocumentFork::Current),
            document(22, Some("c"), 1, DocumentFork::Initial),
        ]);
        let copies = prepare_fork_document_copies(
            &storage,
            ConversationId(1),
            EntryId(10),
            ConversationId(2),
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
        let sources: Vec<_> = copies
            .iter()
            .map(|copy| (copy.record.key.clone(), copy.source))
            .collect();
        assert_eq!(
            sources,
            [
                (
                    Some("a".to_owned()),
                    DocumentCopySource {
                        id: DocumentId(20),
                        at: DocumentPoint::Seq(Seq(4)),
                    }
                ),
                (
                    Some("b".to_owned()),
                    DocumentCopySource {
                        id: DocumentId(21),
                        at: DocumentPoint::Current,
                    }
                ),
            ]
        );
        assert_eq!(
            copies[0].record.scope,
            DocumentScope::Conversation {
                conversation_id: ConversationId(2)
            }
        );
        assert_eq!(copies[0].record.id, DocumentId(1000));
    }

    #[tokio::test]
    async fn refuses_an_entry_the_parent_cannot_see_and_two_sources_for_one_address() {
        let storage = storage_with(Vec::new());
        let error = prepare_fork_document_copies(
            &storage,
            ConversationId(1),
            EntryId(11),
            ConversationId(2),
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Entry 11 is not visible from conversation 1"
        );

        let storage = storage_with(vec![
            document(20, Some("a"), 1, DocumentFork::AsOf),
            document(21, Some("a"), 1, DocumentFork::Current),
        ]);
        let error = prepare_fork_document_copies(
            &storage,
            ConversationId(1),
            EntryId(10),
            ConversationId(2),
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Fork selects multiple source documents for notes/a"
        );
    }
}
