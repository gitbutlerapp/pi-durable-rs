//! Port of packages/durable/src/harness/usage.ts at upstream 0b251093e. Task durable-harness-docs: replace this stub.

// skeleton: filled by durable-harness-docs
#![allow(unused_variables)]

use std::sync::LazyLock;

use chord::delta::Draft;
use indexmap::IndexMap;
use pi_ai::types::Usage;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::types::{ConversationDocToken, ConversationId, Tx};

/// Ledger of one conversation's own spend: its entries, and compaction summarization attempts, which have none.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageState {
    /// Assistant entries and summarization attempts, keyed `provider/modelId`.
    pub models: IndexMap<String, Usage>,
    /// Tool results, keyed by tool name; their usage has no model identity.
    pub tools: IndexMap<String, Usage>,
}

/// `pi.usage`, v1: conversation scope, history `latest`, fork `initial`, checkpointed on every change.
pub static USAGE_DOC: LazyLock<ConversationDocToken<UsageState>> = LazyLock::new(|| todo!());

/// A bucket of `UsageState` (`keyof UsageState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UsageBucket {
    Models,
    Tools,
}

/// Add `usage` to one bucket of the conversation's `pi.usage`, in the commit that records the response.
pub async fn record_usage(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    bucket: UsageBucket,
    key: &str,
    usage: &Usage,
) -> Result<(), AbortReason> {
    todo!()
}

/// Add every counter of `usage` to the draft `total`; optional counters are added once either side reports them.
pub fn add_usage(total: &Draft, usage: &Usage) -> Result<(), AbortReason> {
    todo!()
}

/// Add every counter of `usage` to `total`, a plain value (`addUsage(total: Usage, ...)`).
pub fn add_usage_value(total: &mut Usage, usage: &Usage) {
    todo!()
}

/// Add every bucket of `state` into `sum`.
pub fn add_usage_state(sum: &mut UsageState, state: &UsageState) {
    todo!()
}
