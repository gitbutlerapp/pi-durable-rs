//! Port of packages/durable/test/session-conversation-tails.test.ts at upstream 0b251093e.

use pi_durable::ids::id_from_number;
use pi_durable::session::conversation_tails::{ConversationTails, HeadMarker};
use pi_durable::types::{
    ConversationId, ConversationParent, ConversationRecord, EntryId, EntryRecord, StorageWrite,
};
use pi_js::AbortReason;

fn conversation(id: u64) -> ConversationId {
    id_from_number(id)
}

fn entry_id(id: u64) -> EntryId {
    id_from_number(id)
}

fn entry(id: u64, conversation_id: u64, head: Option<u64>) -> StorageWrite {
    let value = EntryRecord {
        id: entry_id(id),
        conversation_id: conversation(conversation_id),
        kind: "note".to_owned(),
        model: None,
        data: None,
        head: head.map(entry_id),
        edits: None,
        by_task_id: None,
        key_order: Default::default(),
    };
    StorageWrite::Entry { value }
}

fn conversation_write(id: u64, parent: Option<ConversationParent>) -> StorageWrite {
    StorageWrite::Conversation {
        value: ConversationRecord {
            id: conversation(id),
            parent,
            owner: None,
        },
    }
}

async fn never<T>() -> Result<T, AbortReason> {
    Err(AbortReason::error(chord::watch::PlainError {
        message: "read".to_owned(),
    }))
}

mod conversation_tails {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn reads_once_then_follows_the_commits() {
        let tails = ConversationTails::new();
        let reads = AtomicUsize::new(0);
        let read = || async {
            reads.fetch_add(1, Ordering::SeqCst);
            Ok(Some(entry_id(5)))
        };
        assert_eq!(
            tails.latest(conversation(1), read).await.unwrap(),
            Some(entry_id(5))
        );
        assert_eq!(
            tails.latest(conversation(1), read).await.unwrap(),
            Some(entry_id(5))
        );
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        tails.apply(&[entry(9, 1, None)]);
        assert_eq!(
            tails.latest(conversation(1), never).await.unwrap(),
            Some(entry_id(9))
        );
    }

    #[tokio::test]
    async fn knows_a_new_root_conversation_is_empty_and_a_fork_only_once_read_or_written() {
        let tails = ConversationTails::new();
        tails.apply(&[
            conversation_write(2, None),
            conversation_write(
                3,
                Some(ConversationParent {
                    conversation_id: conversation(2),
                    at: entry_id(4),
                }),
            ),
        ]);
        assert_eq!(tails.latest(conversation(2), never).await.unwrap(), None);
        assert!(
            tails
                .marker(conversation(2), None, never)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            tails
                .latest(conversation(3), || async { Ok(Some(entry_id(4))) })
                .await
                .unwrap(),
            Some(entry_id(4))
        );
    }

    #[tokio::test]
    async fn answers_a_cutoff_from_the_newest_marker_only_at_or_after_it() {
        let tails = ConversationTails::new();
        tails.apply(&[
            conversation_write(1, None),
            entry(10, 1, None),
            entry(11, 1, Some(10)),
        ]);
        let marker = tails
            .marker(conversation(1), None, never)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(marker.id, entry_id(11));
        assert_eq!(
            tails
                .marker(conversation(1), Some(entry_id(12)), never)
                .await
                .unwrap()
                .map(|marker| marker.id),
            Some(entry_id(11))
        );
        // An older cutoff may have an older marker: read, and not kept.
        let reads = AtomicUsize::new(0);
        let older = || async {
            reads.fetch_add(1, Ordering::SeqCst);
            Ok::<Option<HeadMarker>, AbortReason>(None)
        };
        assert!(
            tails
                .marker(conversation(1), Some(entry_id(10)), older)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            tails
                .marker(conversation(1), Some(entry_id(10)), older)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(reads.load(Ordering::SeqCst), 2);
        assert_eq!(
            tails
                .marker(conversation(1), None, never)
                .await
                .unwrap()
                .map(|marker| marker.id),
            Some(entry_id(11))
        );
    }

    #[test]
    fn keeps_a_bounded_number_of_conversations_fewer_with_markers() {
        let tails = ConversationTails::new();
        for id in 1..=5000 {
            tails.apply(&[entry(2 * id, id, None), entry(2 * id + 1, id, Some(2 * id))]);
        }
        assert_eq!(tails.size(), 4096);
        assert_eq!(tails.markers(), 256);
    }

    /// Upstream checks `Object.isFrozen` on the applied write's value. Rust keeps its own immutable copy, so the
    /// observable property is that a later change to the write does not reach the kept marker.
    #[tokio::test]
    async fn freezes_the_markers_it_keeps() {
        let tails = ConversationTails::new();
        let mut write = entry(2, 1, Some(1));
        tails.apply(std::slice::from_ref(&write));
        if let StorageWrite::Entry { value } = &mut write {
            value.kind = "changed".to_owned();
        }
        let kept = tails
            .marker(conversation(1), None, never)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(kept.kind, "note");
    }
}
