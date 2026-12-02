//! Port of packages/durable/src/harness/partial-changes.ts at upstream 0b251093e. Task durable-harness-context: replace this stub.

// skeleton: filled by durable-harness-generation
//
// What a streamed answer changed in its partial message between two partial commits, so a commit costs the new text.
#![allow(unused_variables)]

use chord::delta::Draft;
use indexmap::IndexMap;
use pi_ai::types::{AssistantMessage, AssistantMessageEvent};
use pi_ai::utils::streaming_json::JsonChange;
use pi_js::AbortReason;

use crate::harness::json::AssignPlan;
use crate::harness::types::JsonMap;

/// A partial message as `pi.live.generation.message` holds it.
pub type PartialMessage = AssistantMessage;

/// One tracked tool call of a `PartialCommit`: its argument changes since the last commit, in order, and its snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct PartialToolCall {
    pub changes: Vec<JsonChange>,
    pub snapshot: JsonMap,
}

/// What one partial commit writes besides the partial message itself; from `PartialChanges.take()`.
#[derive(Debug, Clone, PartialEq)]
pub struct PartialCommit {
    /// The plan `assignJson()` writes the message with: text appends, and the arguments it leaves to `changes`.
    pub plan: AssignPlan,
    /// Each tracked tool call by content index.
    pub tool_calls: IndexMap<usize, PartialToolCall>,
}

/// Collects, from a response's events, what changed in its partial message since the last commit, so the commit
/// appends new text instead of reassigning growing strings.
#[derive(Default)]
pub struct PartialChanges {}

impl PartialChanges {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record what `event` changed.
    pub fn observe(&mut self, event: &AssistantMessageEvent) {
        todo!()
    }

    /// Take what changed since the last call, for a commit of `message`, a copy of the partial. Clears the arguments
    /// of tracked tool calls in `message`: the commit writes them from the changes. Call `restore()` if the commit
    /// fails.
    pub fn take(&mut self, message: &mut PartialMessage) -> PartialCommit {
        todo!()
    }

    /// Write `message` with what `commit` took into `generation.message` (`generation` is the draft of
    /// `pi.live.generation`): the message leaf by leaf with the plan, then the argument changes.
    pub fn commit(
        &mut self,
        generation: &Draft,
        message: &mut PartialMessage,
        commit: &PartialCommit,
    ) -> Result<(), AbortReason> {
        todo!()
    }

    /// Put back what a failed commit took, so the next commit applies it first.
    pub fn restore(&mut self, commit: PartialCommit) {
        todo!()
    }
}
