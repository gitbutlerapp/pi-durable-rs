//! Port of packages/durable/src/harness/provider.ts at upstream 0b251093e. Task durable-harness-docs: replace this stub.

// skeleton: filled by durable-harness-docs
//
// Upstream's `providerSessionsByRuntime` (a WeakMap from a task runtime to its Harness's provider session IDs) is the
// scheduler's `TaskScheduler.provider_session_ids`, which `ensure_provider_session_id` gets passed.
#![allow(unused_variables)]

use std::collections::HashSet;
use std::sync::LazyLock;

use chord::context::Context;
use parking_lot::Mutex;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::types::{ConversationDocToken, TaskRuntime};

/// Stable provider-facing identity of one conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderState {
    pub session_id: String,
}

/// Built-in provider state (`pi.provider`, v1); every fork starts with a fresh identity instead of copying its parent.
pub static PROVIDER_DOC: LazyLock<ConversationDocToken<ProviderState>> = LazyLock::new(|| todo!());

/// Return and record the persisted provider identity without writing in the normal path. A legacy conversation
/// without `pi.provider` gets one migration commit whose `tx.doc()` runs `initial()` before the provider request
/// starts. `sessions` is the runtime's Harness's provider session IDs.
pub async fn ensure_provider_session_id<I, S, R, H>(
    runtime: &dyn TaskRuntime<I, S, R, H>,
    sessions: &Mutex<HashSet<String>>,
    context: &Context,
) -> Result<String, AbortReason> {
    todo!()
}
