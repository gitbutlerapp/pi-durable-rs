//! Port of packages/durable/src/session/conversation-tails.ts at upstream 0b251093e.
//!
//! The newest entry and newest head marker of each recently used conversation, kept current from the Session's commits.
//!
//! Deviations from upstream:
//! - The maps sit behind a mutex, so `latest()` and `marker()` take `&self` while their read is in flight; the lock is
//!   never held across a read.
//! - Kept markers are `Arc`s of a copy instead of the frozen record: entry records are immutable, and the copy is what
//!   freezing guarantees, a kept marker that nothing changes. `marker()` returns the `Arc`.
//! - `read` returns a `Result`: a rejected read rejects the call and keeps nothing, as upstream's rejection does.
//! - `peek()` returns `Option<Option<EntryId>>`: `None` is upstream's `undefined` (unknown), `Some(None)` its `null`
//!   (no entry).

use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::AbortReason;

use crate::types::{ConversationId, EntryId, EntryRecord, StorageWrite};

/// An entry that carries a `head`: the marker of a context range.
pub type HeadMarker = EntryRecord;

/// Conversations whose newest entry ID is kept: IDs only, so many.
const LATEST_CAPACITY: usize = 4096;

/// Conversations whose newest head marker is kept: whole entries (a compaction summary is one), so fewer.
const MARKER_CAPACITY: usize = 256;

#[derive(Default)]
struct Tails {
    /// Newest entry ID per conversation, `None` for none.
    latest: IndexMap<ConversationId, Option<EntryId>>,
    /// Newest head marker per conversation, `None` for none.
    markers: IndexMap<ConversationId, Option<Arc<HeadMarker>>>,
}

/// The newest entry ID and newest head marker per conversation, for the Session that owns its Storage: every entry is
/// written by one of its commits, so `apply` keeps both current, and a value read from Storage stays valid until the
/// next entry of that conversation. Read only on the Session line after touching the conversation's appends, so no
/// commit that appends to it is unpublished and a value read from Storage can be kept. The newest entry visible from a
/// conversation is its own newest, or for a fork without entries of its own the parent's entry at the fork point: IDs
/// grow, so a conversation's own new entry is always the newest. Each map is bounded by a count, the least recently
/// used conversation leaving first. Kept markers are immutable: entry records are immutable (`Tx.appendEntry()`).
#[derive(Default)]
pub struct ConversationTails {
    state: Mutex<Tails>,
}

impl ConversationTails {
    pub fn new() -> Self {
        Self::default()
    }

    /// The newest entry ID visible from `conversation_id`, read with `read` when not known.
    pub async fn latest<F, Fut>(
        &self,
        conversation_id: ConversationId,
        read: F,
    ) -> Result<Option<EntryId>, AbortReason>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<EntryId>, AbortReason>>,
    {
        let known = use_(&mut self.state.lock().latest, &conversation_id);
        if let Some(known) = known {
            return Ok(known);
        }
        let latest = read().await?;
        put(
            &mut self.state.lock().latest,
            conversation_id,
            latest,
            LATEST_CAPACITY,
        );
        Ok(latest)
    }

    /// The newest visible head marker at or before `at_or_before` (any when `None`), read with `read` when not known.
    /// The newest marker answers every cutoff at or after it, and no marker answers every cutoff.
    pub async fn marker<F, Fut>(
        &self,
        conversation_id: ConversationId,
        at_or_before: Option<EntryId>,
        read: F,
    ) -> Result<Option<Arc<HeadMarker>>, AbortReason>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<HeadMarker>, AbortReason>>,
    {
        let latest = {
            let mut state = self.state.lock();
            let marker = use_(&mut state.markers, &conversation_id);
            match marker {
                Some(None) => return Ok(None),
                Some(Some(marker))
                    if at_or_before.is_none_or(|at_or_before| at_or_before >= marker.id) =>
                {
                    return Ok(Some(marker));
                }
                _ => {}
            }
            state.latest.get(&conversation_id).copied()
        };
        let found = read().await?.map(Arc::new);
        // Only a read that no newer entry can change: no cutoff, or one at or after the newest entry.
        let keep = match (at_or_before, latest) {
            (None, _) => true,
            (Some(at_or_before), Some(latest)) => {
                latest.map_or(0, |latest| latest.0) <= at_or_before.0
            }
            (Some(_), None) => false,
        };
        if keep {
            put(
                &mut self.state.lock().markers,
                conversation_id,
                found.clone(),
                MARKER_CAPACITY,
            );
        }
        Ok(found)
    }

    /// The newest entry ID of `conversation_id` if known, without reading: `Some(None)` for none, `None` when unknown.
    pub fn peek(&self, conversation_id: ConversationId) -> Option<Option<EntryId>> {
        self.state.lock().latest.get(&conversation_id).copied()
    }

    /// At a commit's publication: apply a durable batch.
    pub fn apply(&self, writes: &[StorageWrite]) {
        let mut state = self.state.lock();
        for write in writes {
            match write {
                StorageWrite::Conversation { value } => {
                    // A new root conversation sees no entries; a fork sees its parent's up to the fork point.
                    if value.parent.is_some() {
                        continue;
                    }
                    put(&mut state.latest, value.id, None, LATEST_CAPACITY);
                    put(&mut state.markers, value.id, None, MARKER_CAPACITY);
                }
                StorageWrite::Entry { value: entry } => {
                    put(
                        &mut state.latest,
                        entry.conversation_id,
                        Some(entry.id),
                        LATEST_CAPACITY,
                    );
                    if entry.head.is_some() {
                        put(
                            &mut state.markers,
                            entry.conversation_id,
                            Some(Arc::new(entry.clone())),
                            MARKER_CAPACITY,
                        );
                    }
                }
                _ => {}
            }
        }
    }

    /// How many conversations have their newest entry kept, for tests that bound memory.
    pub fn size(&self) -> usize {
        self.state.lock().latest.len()
    }

    /// How many conversations have their newest head marker kept, for tests that bound memory.
    pub fn markers(&self) -> usize {
        self.state.lock().markers.len()
    }
}

/// `map`'s value for `key`, made the most recently used.
fn use_<K: Hash + Eq + Clone, V: Clone>(map: &mut IndexMap<K, V>, key: &K) -> Option<V> {
    let value = map.shift_remove(key)?;
    map.insert(key.clone(), value.clone());
    Some(value)
}

/// Set `key` as the most recently used, dropping the least recently used beyond `capacity`.
fn put<K: Hash + Eq, V>(map: &mut IndexMap<K, V>, key: K, value: V, capacity: usize) {
    map.shift_remove(&key);
    map.insert(key, value);
    if map.len() > capacity {
        map.shift_remove_index(0);
    }
}
