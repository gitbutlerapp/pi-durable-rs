//! Port of packages/durable/src/harness/prompt.ts at upstream 0b251093e. Task durable-harness-context: replace this stub.

// skeleton: filled by durable-harness-context
#![allow(unused_variables)]

use std::sync::Arc;

use chord::context::Context;
use indexmap::IndexMap;
use pi_ai::types::{Message, Tool};
use pi_js::AbortReason;

use crate::harness::types::{AsToolRegistration, ContextView, PromptInput, PromptSection};
use crate::types::EntryDraft;

/// Gets a section's render failure with the section.
pub type ReportSection<T> = Arc<dyn Fn(AbortReason, &PromptSection<T>) + Send + Sync>;

/// Sections in effect after replaying system messages in order: set in place, `null` deletes, re-adding appends.
pub fn replay_sections(messages: &[Message]) -> IndexMap<String, String> {
    todo!()
}

/// Render the agent's sections in order. `None` omits a section; tagged text is wrapped as `<key>\n...\n</key>`. A
/// section that throws keeps its shown text, if any, and is reported; errors after `context` is aborted propagate.
pub async fn render_sections<T: AsToolRegistration>(
    sections: &[PromptSection<T>],
    input: PromptInput<T>,
    shown: &IndexMap<String, String>,
    report: ReportSection<T>,
    context: &Context,
) -> Result<IndexMap<String, String>, AbortReason> {
    todo!()
}

/// Plan the `pi.system` entries that make the replayed sections and tools of `view` equal `desired` and `tools` in
/// values and order. Each draft is a `pi.system` entry (`TypedEntryDraft<never>`).
pub fn plan_system_entries(
    view: &ContextView,
    desired: &IndexMap<String, String>,
    tools: &[Tool],
    timestamp: f64,
) -> Vec<EntryDraft> {
    todo!()
}
