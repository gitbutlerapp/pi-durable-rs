//! Port of packages/durable/src/harness/context.ts at upstream 0b251093e. Task durable-harness-context: replace this stub.

// skeleton: filled by durable-harness-context
//
// Not declared yet: `captureContextBounds`, `readContextFrom` and `readContext`, which take the Session core's
// `SessionImpl` (durable-session-core).
#![allow(unused_variables)]

use std::collections::HashSet;

use chord::context::Context;
use pi_ai::types::Message;
use pi_js::AbortReason;

use crate::harness::types::ContextView;
use crate::types::{ConversationId, EntryId, EntryRecord, Storage};

/// Head marker and newest visible entry that fix one committed context range. `head`, when present, is a head marker:
/// its `head` is set.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextBounds {
    pub head: Option<EntryRecord>,
    pub tail: EntryId,
}

/// A baseline's system message, `Unknown` while a later entry may be one, or `None` when the range cannot have one.
#[derive(Debug, Clone, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "values are passed by value as upstream passes objects"
)]
pub enum Baseline {
    Message(Message),
    None,
    Unknown,
}

/// One context read: the visible entries it scanned, from the head marker's head, or transcript start, through
/// `bounds.tail`, oldest first, and the view derived from them. Entries at or below the tail never change, so a later
/// read with the same head marker extends both.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextRange {
    pub bounds: ContextBounds,
    pub entries: Vec<EntryRecord>,
    pub view: ContextView,
    /// Targets of the edits in `entries`.
    pub edited: HashSet<EntryId>,
    /// `view.messages` from the contributed messages before the last assistant message.
    pub settled: Vec<Message>,
    /// Contributed messages from the last assistant message on, before tool result ordering.
    pub open: Vec<Message>,
    /// The baseline's system message; see `findBaseline()`.
    pub baseline: Baseline,
    /// Whether the range reached the conversation's newest entry when it was read, so the entries of later commits
    /// extend it (`advanceRange()`); a range cut off at an earlier entry is not.
    pub current: bool,
}

/// Derive the active transcript and model context of one conversation within captured bounds.
pub async fn derive_context(
    storage: &dyn Storage,
    conversation_id: ConversationId,
    bounds: Option<&ContextBounds>,
    context: &Context,
) -> Result<ContextView, AbortReason> {
    todo!()
}

/// Entry `id` of `range`, by binary search: a range holds its entries in ID order, every one visible from its
/// conversation.
pub fn range_entry(range: &ContextRange, id: EntryId) -> Option<&EntryRecord> {
    todo!()
}

/// `range` with the entries one commit appended to its conversation, in ID order, without reading Storage. A range
/// that is not `current` stays as it is; the next read extends it from Storage. `None` drops the range.
pub fn advance_range(range: &ContextRange, appended: &[EntryRecord]) -> Option<ContextRange> {
    todo!()
}

/// Place each assistant's tool results directly after it in call order. Results are taken from the messages before
/// the next assistant; a missing result is synthesized and unmatched results are dropped.
pub fn order_tool_results(messages: &[Message]) -> Vec<Message> {
    todo!()
}
