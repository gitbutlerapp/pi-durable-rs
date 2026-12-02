//! Port of packages/durable/src/harness/transcript.ts at upstream 0b251093e. Task durable-harness-context: replace this stub.

// skeleton: filled by durable-harness-context
#![allow(unused_variables)]

use std::sync::Arc;

use chord::context::Context;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::view::{ConversationView, ConversationWindow};
use crate::types::{
    ConversationRecord, Cursor, EntryId, EntryQuery, EntryRecord, JsonObject, Page,
};

/// One row of a client's transcript.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum TranscriptItem {
    Entry {
        entry: EntryRecord,
    },
    /// Entries strictly between `after` and `upTo` are missing: render "load more" and call `fillGap()`.
    #[serde(rename_all = "camelCase")]
    Gap {
        after: EntryId,
        up_to: EntryId,
    },
    /// The transcript continues above: render "load earlier" and call `loadEarlier()`. Always the first item.
    Earlier,
}

/// The conversation view as a renderer sees it: `items`, the client's whole transcript, instead of the window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TranscriptView {
    pub conversation: ConversationRecord,
    pub docs: IndexMap<String, JsonObject>,
    pub items: Arc<Vec<TranscriptItem>>,
}

/// Pages a conversation's entries, as `Conversation.entries()` does without a cursor. `query.conversation_id` is
/// ignored.
pub type EntryLoader = Arc<
    dyn Fn(
            EntryQuery,
            usize,
            Context,
        ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>>
        + Send
        + Sync,
>;

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ConversationTranscriptOptions {
    /// Entries `loadEarlier()` and `fillGap()` load per call; default 50.
    pub page_size: Option<f64>,
}

/// What a client has of one conversation: every entry it got from a view or fetched, and the gaps between (spec
/// §9.3). Call `merge()` with every value of the view; it returns the view with the client's whole transcript as
/// `items` instead of the window.
pub struct ConversationTranscript {}

impl ConversationTranscript {
    /// Fails with a `RangeError` unless `page_size` is an integer `1` or more.
    pub fn new(
        load: EntryLoader,
        options: Option<ConversationTranscriptOptions>,
    ) -> Result<Self, AbortReason> {
        todo!()
    }

    /// The newest entry the client has.
    pub fn newest(&self) -> Option<EntryId> {
        todo!()
    }

    /// The window a new watch continues the transcript with, after a drop.
    pub fn resume(&self) -> Option<ConversationWindow> {
        todo!()
    }

    /// Take one value of the view: its window's entries join the transcript.
    pub fn merge(&self, view: &ConversationView) -> TranscriptView {
        todo!()
    }

    /// Load the page before the oldest entry held. Without anything earlier, returns the current view.
    pub async fn load_earlier(&self, context: &Context) -> Result<TranscriptView, AbortReason> {
        todo!()
    }

    /// `gap` is a `TranscriptItem::Gap`.
    pub async fn fill_gap(
        &self,
        gap: &TranscriptItem,
        context: &Context,
    ) -> Result<TranscriptView, AbortReason> {
        todo!()
    }
}
