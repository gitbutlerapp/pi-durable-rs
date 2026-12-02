//! Port of packages/durable/src/harness/inbox.ts at upstream 0b251093e. Task durable-harness-docs: replace this stub.

// skeleton: filled by durable-harness-docs
#![allow(unused_variables)]

use std::sync::LazyLock;

use chord::delta::Draft;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::types::{InputEntry, QueueMode, UserInput};
use crate::types::{
    ConversationDocToken, ConversationId, EntryDraft, EntryId, EntryRecord, SubmissionId, Tx,
};

/// `InboxItem.mode` of an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InboxInputMode {
    Steer,
    FollowUp,
}

/// `InboxItem.onAbort`: submitted with `onAbort: "keep"`, so an abort leaves it queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InboxOnAbort {
    Keep,
}

/// A queued submission: user input for a run, with the entry it is placed as when not `pi.user`, or an entry write.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum InboxItem {
    Input {
        id: SubmissionId,
        mode: InboxInputMode,
        content: UserInput,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry: Option<InputEntry>,
        #[serde(rename = "onAbort", default, skip_serializing_if = "Option::is_none")]
        on_abort: Option<InboxOnAbort>,
    },
    /// `entry` is an `EntryDraft`, stored as plain JSON.
    Write {
        id: SubmissionId,
        mode: InboxWriteMode,
        entry: EntryDraft,
    },
}

/// `InboxItem.mode` of a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InboxWriteMode {
    Write,
}

/// Built-in queue of one conversation's submissions waiting for a boundary, in ID order.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InboxState {
    pub items: Vec<InboxItem>,
}

/// `pi.inbox`, v1: conversation scope, history `latest`, fork `initial`, checkpointed when empty.
pub static INBOX_DOC: LazyLock<ConversationDocToken<InboxState>> = LazyLock::new(|| todo!());

/// The settings a boundary reads, on the Session line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueModes {
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
}

/// What a boundary reads before the commit's first table write, and the newest head it has seen so far.
pub struct Boundary {
    pub conversation_id: ConversationId,
    /// The draft of `pi.inbox`.
    pub inbox: Draft,
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
    /// Start of the active range, the newest head marker's `head`; advanced by heads written in this commit.
    pub head: Option<EntryId>,
}

/// Selected user items, in ID order, the first entry the boundary placed, a write's or a user item's (a run it
/// starts begins there, `LiveRun.first`), and whether a `head: "self"` write (a reset) was placed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundaryResult {
    pub users: Vec<SubmissionId>,
    pub first: Option<EntryId>,
    pub reset: bool,
}

/// Where a boundary is: after a tool round, or at the end of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BoundaryAt {
    PostTools,
    Final,
}

/// Read what a boundary needs. Table reads must precede the commit's first table write, so callers prepare the
/// boundary at the start of their commit.
pub async fn prepare_boundary(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    modes: QueueModes,
) -> Result<Boundary, AbortReason> {
    todo!()
}

/// Place queued writes and selected user items at a boundary; stale writes settle without an entry.
pub async fn apply_boundary(
    tx: &dyn Tx,
    boundary: &mut Boundary,
    at: BoundaryAt,
    now: f64,
) -> Result<BoundaryResult, AbortReason> {
    todo!()
}

/// Append the entry an input is placed as: `entry`'s kind and data, or `pi.user`, with the user message of
/// `content`.
pub async fn append_input(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    content: &UserInput,
    entry: Option<&InputEntry>,
    now: f64,
) -> Result<EntryRecord, AbortReason> {
    todo!()
}

/// The kind and data of an input's entry as strict JSON, without other fields an untyped caller might pass.
pub fn pick_input_entry(entry: &InputEntry) -> InputEntry {
    todo!()
}

/// Whether a write is display-only: it has no `model`, `head`, or `edits` (present counts, even if empty), so it
/// changes nothing the model sees and needs no boundary.
pub fn is_display_only(entry: &EntryDraft) -> bool {
    todo!()
}

/// Whether a reset (`head: "self"` write) is queued; entries appended before it leave the active range when it lands.
pub fn has_queued_reset(items: &[InboxItem]) -> bool {
    todo!()
}

/// Whether a head write targets an entry before the active range, so placing it would bring back cut history.
pub fn is_stale(boundary: &Boundary, entry: &EntryDraft) -> bool {
    todo!()
}

/// Remove a withdrawn submission's item; the caller settles the submission.
pub async fn remove_inbox_item(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    id: SubmissionId,
) -> Result<(), AbortReason> {
    todo!()
}

/// Withdraw the queued inputs of a conversation as `Conversation.abort()` and abort cascades do: each settles
/// `unanswered` with reason `aborted` and leaves the inbox, except those submitted with `onAbort: "keep"`; queued
/// writes stay for later placement.
pub async fn withdraw_aborted_inputs(
    tx: &dyn Tx,
    conversation_id: ConversationId,
) -> Result<(), AbortReason> {
    todo!()
}

/// Withdraw every queued input of a conversation, as a failed run does under `afterFailedRun: "withdraw"`: each
/// settles `unanswered` with `reason` and leaves the inbox; queued writes stay for later placement.
pub async fn withdraw_queued_inputs(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    reason: &str,
) -> Result<(), AbortReason> {
    todo!()
}
