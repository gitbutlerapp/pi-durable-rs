//! Port of packages/durable/src/harness/view.ts at upstream 0b251093e. Task durable-harness-context: replace this stub.

// skeleton: filled by durable-harness-context
//
// Not declared yet: `attach`, which the methods below build on.
#![allow(unused_variables)]

use std::sync::Arc;

use chord::context::Context;
use chord::watch::{WatchCall, WatchEnd, WatchHandle};
use indexmap::IndexMap;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::types::{
    ConversationId, ConversationRecord, EntryId, EntryRecord, JsonObject, Observation, Observer,
};

/// Structural view of one conversation: a window over its transcript and its built-in documents (spec §9.3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConversationView {
    pub conversation: ConversationRecord,
    /// A window over the transcript, its fork-aware history (`Conversation.entries()`), in entry ID order. Head
    /// markers such as compaction summaries sit where they were written; their `head` tells where the entries they
    /// summarize end.
    pub entries: Vec<EntryRecord>,
    /// ID of the entry just before the window; absent when the window starts the transcript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<EntryId>,
    /// Built-in conversation documents keyed by kind; absent documents are absent.
    pub docs: IndexMap<String, JsonObject>,
}

/// Which entries a view's window holds (spec §9.3). The window holds between `min` and `max` entries: it starts with
/// the newest `min` entries, takes appends, and once it would hold more than `max`, drops its oldest in one splice down
/// to `min`. With `from`, it starts at `from` instead when at most `max` entries are at or after it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct ConversationWindow {
    /// Where the first value's window starts, inclusive, such as right after the newest entry a client has
    /// (`ConversationTranscript.resume`). It selects only that first value: every entry committed after the attachment
    /// is appended, whatever its ID. A `from` past the newest entry starts the window empty, with `before` the newest
    /// entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<EntryId>,
    /// Default 50; an integer, at least 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// Default `2 * min`; an integer, at least `min`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
}

/// Receives each next revision of one observer's window, and the Session's close.
pub trait ViewObserver: Send + Sync {
    fn advance(&self, call: WatchCall<ConversationView>, context: &Context);
    /// The Session closed (`ended`), or failed (`failed`).
    fn end(&self, end: WatchEnd);
}

/// The view mounts of a Harness, for adapters built on them. Upstream finds them by the Harness object; Rust takes
/// the Harness's mounts directly.
pub fn conversation_views(
    harness: &dyn std::any::Any,
) -> Result<Arc<ConversationViews>, AbortReason> {
    todo!()
}

/// The Harness's conversation view mounts: at most one per conversation, built on the Session line by its first
/// observer and dropped with its last. Each mount advances from the Session's commits as memory adopts them, deferred
/// ones (`CommitPersistence`) before they are stored, and hands each observer the next revision of its own window.
pub struct ConversationViews {}

impl ConversationViews {
    pub fn new(session: Arc<crate::session::session::SessionImpl>) -> Arc<Self> {
        // skeleton: filled by durable-harness-context
        todo!()
    }

    /// Report an observer's listener error through the Harness.
    pub fn report(&self, error: AbortReason) {
        todo!()
    }

    /// Attach a synchronous observer of the view (`Harness.observeConversation()`), behind `guardObserver()`;
    /// `context` governs only the attachment.
    pub async fn observe(
        &self,
        id: ConversationId,
        observer: Arc<dyn Observer<ConversationView>>,
        context: &Context,
        window: Option<ConversationWindow>,
    ) -> Result<Observation<ConversationView>, AbortReason> {
        todo!()
    }

    /// A serialized watch of the view, an observer of its mount; aborting `context` ends it `aborted`.
    pub async fn watch(
        &self,
        id: ConversationId,
        context: &Context,
        window: Option<ConversationWindow>,
    ) -> Result<Arc<dyn WatchHandle<ConversationView>>, AbortReason> {
        todo!()
    }
}
