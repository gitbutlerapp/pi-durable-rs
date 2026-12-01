//! Port of packages/durable/src/testing/commit-writes.ts at upstream 0b251093e.
//!
//! One batch through `Storage.commit()`, for tests and suites that seed or write a storage directly.
//!
//! Deviations from upstream:
//! - A storage that stores the batch without a receipt breaks the `Storage` contract; upstream resolves with
//!   `undefined` then, and Rust fails with an error that says so.

use chord::context::Context;
use pi_js::AbortReason;

use crate::storage::memory::MemoryStorageError;
use crate::types::{CommitResult, Seq, Storage, StorageWrite};

/// Commits `writes` as one batch and resolves with its seq; rejects with the refusal if the storage refused it.
pub async fn commit_writes(
    storage: &(impl Storage + ?Sized),
    writes: Vec<StorageWrite>,
    context: &Context,
) -> Result<Seq, AbortReason> {
    let mut stored: Option<Seq> = None;
    let result = storage
        .commit(
            &[writes],
            &mut |_index, seq| {
                stored = Some(seq);
            },
            context,
        )
        .await?;
    if let CommitResult::Refused { refused, .. } = result {
        return Err(refused);
    }
    stored.ok_or_else(|| {
        AbortReason::error(MemoryStorageError::new(
            "Storage.commit() stored the batch without a receipt",
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::MemoryStorage;
    use crate::types::{ConversationRecord, ROOT_CONVERSATION_ID};
    use chord::context::BACKGROUND_CONTEXT;

    fn root() -> StorageWrite {
        StorageWrite::Conversation {
            value: ConversationRecord {
                id: ROOT_CONVERSATION_ID,
                parent: None,
                owner: None,
            },
        }
    }

    #[tokio::test]
    async fn resolves_with_the_seq_of_the_stored_batch() {
        let storage = MemoryStorage::new();
        assert_eq!(
            commit_writes(&storage, vec![root()], &BACKGROUND_CONTEXT)
                .await
                .unwrap(),
            Seq(1)
        );
    }

    #[tokio::test]
    async fn rejects_with_the_refusal() {
        let storage = MemoryStorage::new();
        commit_writes(&storage, vec![root()], &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let error = commit_writes(&storage, vec![root()], &BACKGROUND_CONTEXT)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "ID 1 already belongs to conversation");
    }
}
