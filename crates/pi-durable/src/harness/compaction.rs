//! Port of packages/durable/src/harness/compaction.ts at upstream 0b251093e. Task durable-harness-tasks: replace this stub.

// skeleton: filled by durable-harness-tasks
#![allow(unused_variables)]

use std::sync::{Arc, LazyLock};

use indexmap::IndexMap;
use pi_ai::types::{Message, ModelThinkingLevel};
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::types::{
    CompactionHooks, CompactionPolicy, CompactionReason, CompactionResult, CompactionSettings,
    ContextView, ConversationStreamOptions, ModelRef, Settings,
};
use crate::tasks::define_task;
use crate::types::{ConversationId, EntryId, Task, TaskDefinition, TaskId, Tx};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompactionInput {
    pub reason: CompactionReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

/// The pinned summarization request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SummaryRequest {
    pub attempt: f64,
    pub model: ModelRef,
    pub thinking_level: ModelThinkingLevel,
    pub stream_options: ConversationStreamOptions,
    pub max_tokens: f64,
    /// Newest entry of the context the range was selected from.
    pub tail: EntryId,
    /// First entry kept verbatim; the summary's `head`.
    pub first_kept: EntryId,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum CompactionCheckpoint {
    Select,
    Summarize(SummaryRequest),
    /// Upstream writes `{ phase: "retry", ...request, until }`, so `until` comes after the request's fields.
    Retry {
        #[serde(flatten)]
        request: SummaryRequest,
        until: f64,
    },
}

/// Built-in compaction task (`pi.compaction`, v1, spec §8.7): select an old prefix of the model context, summarize
/// it, and place a summary entry whose `head` is the first kept entry. A compaction the generation owns blocks it and
/// appends directly; a conversation-owned one places its summary through a write submission.
pub static COMPACTION_TASK: LazyLock<
    Task<CompactionInput, CompactionCheckpoint, CompactionResult, CompactionHooks>,
> = LazyLock::new(|| {
    define_task(TaskDefinition {
        name: "pi.compaction".into(),
        version: 1,
        initial: Arc::new(|_| Ok(CompactionCheckpoint::Select)),
        phases: IndexMap::new(),
        abort: Arc::new(|_, _, _| todo!()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task kind")
});

/// Create a compaction task with its status in this commit. `owner` is the generation that waits for it (a blocking
/// compaction); without one it is conversation-owned, and `background` unless it is manual.
pub async fn create_compaction(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    input: CompactionInput,
    owner: Option<TaskId>,
) -> Result<TaskId, AbortReason> {
    todo!()
}

/// The compaction policy for `model` in a conversation, field by field: the conversation's `modelOverrides` entry,
/// the harness's, the conversation's own fields, then the harness-wide policy.
pub fn compaction_policy(
    settings: &Settings,
    model: &ModelRef,
    conversation: Option<&CompactionSettings>,
) -> CompactionPolicy {
    todo!()
}

/// Index in `view.entries` of the first entry a summary keeps, or `None` when there is nothing to compact (spec
/// §8.7).
pub fn select_cut(view: &ContextView, keep_recent_tokens: f64) -> Option<usize> {
    todo!()
}

/// Model messages of the entries before `cut`: the head marker first, ordered like model context (spec §2.1).
pub fn summarized_messages(view: &ContextView, cut: usize) -> Vec<Message> {
    todo!()
}

/// Size of a request over `view` followed by `extra` (spec §8.3).
pub fn estimate_context(view: &ContextView, extra: &[Message]) -> f64 {
    todo!()
}

/// Messages as plain text, so the summarizer reads a transcript instead of continuing it.
pub fn serialize_conversation(messages: &[Message]) -> String {
    todo!()
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn retry_checkpoints_keep_upstreams_key_order() {
        let stored = r#"{"phase":"retry","attempt":2,"model":{"provider":"p","modelId":"m"},"thinkingLevel":"off","streamOptions":{},"maxTokens":1000,"tail":7,"firstKept":3,"until":1700000000000}"#;
        let checkpoint: CompactionCheckpoint = serde_json::from_str(stored).unwrap();
        assert!(matches!(checkpoint, CompactionCheckpoint::Retry { until, .. } if until == 1.7e12));
        assert_eq!(
            pi_js::stringify(&serde_json::to_value(&checkpoint).unwrap()),
            stored
        );
    }
}
