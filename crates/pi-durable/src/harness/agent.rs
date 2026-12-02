//! Port of packages/durable/src/harness/agent.ts at upstream 0b251093e. Task durable-harness-docs: replace this stub.

// skeleton: filled by durable-harness-docs
#![allow(unused_variables)]

use std::sync::{Arc, LazyLock};

use pi_js::AbortReason;

use crate::harness::types::{
    Agent, AgentChange, AgentState, AsToolRegistration, CompactionPolicy, ConversationRetryPolicy,
    HarnessSettings, ProgressPolicy, RegistrySnapshot, Settings,
};
use crate::types::{ConversationDocToken, ConversationId, ConversationRecord, Tx};

pub const DEFAULT_RETRY_POLICY: ConversationRetryPolicy = ConversationRetryPolicy {
    enabled: true,
    max_retries: 3.0,
    base_delay_ms: 2000.0,
    max_agent_delay_ms: Some(60000.0),
};

pub const DEFAULT_COMPACTION_POLICY: CompactionPolicy = CompactionPolicy {
    enabled: true,
    reserve_tokens: 16384.0,
    keep_recent_tokens: 20000.0,
    background_tokens: 32768.0,
};

pub const DEFAULT_PROGRESS_POLICY: ProgressPolicy = ProgressPolicy {
    partial_interval_ms: 100.0,
    output_interval_ms: 100.0,
    persist_within_ms: 1_000.0,
};

/// The reserved section key of the agent's `instructions`.
pub const INSTRUCTIONS_KEY: &str = "instructions";

/// Built-in agent document (`pi.agent`, v1); rewindable so forks start from the agent at their fork entry.
pub static AGENT_DOC: LazyLock<ConversationDocToken<AgentState>> = LazyLock::new(|| todo!());

/// Default `settings.restartLimit`.
pub const DEFAULT_RESTART_LIMIT: f64 = 5.0;

/// Resolve the host settings: every field over its built-in default, object fields merged.
pub fn resolve_settings(settings: Option<&HarnessSettings>) -> Settings {
    todo!()
}

/// Apply one change to `pi.agent`: a given field replaces the stored one, `null` clears it, `undefined` changes
/// nothing.
pub async fn configure(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    change: &AgentChange,
) -> Result<(), AbortReason> {
    todo!()
}

/// `addTools` of a tool round, applied to `tools` and `modelTools`, so the next request offers the tools.
pub async fn add_tools(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    added: &[String],
) -> Result<(), AbortReason> {
    todo!()
}

/// Built-in part of every Harness commit that creates or forks a conversation, for `pi.agent`: a fork keeps its
/// `asOf` copy; a new task-owned conversation copies the stored agent of its owner task's conversation; a new
/// ownerless one starts empty.
pub async fn create_agent(
    tx: &dyn Tx,
    conversation: &ConversationRecord,
) -> Result<(), AbortReason> {
    todo!()
}

/// One extension's hook handlers for a task name (`agentHooks()` lists them).
#[derive(Clone)]
pub struct AgentHook {
    pub extension: String,
    pub handlers: Arc<dyn std::any::Any + Send + Sync>,
}

/// Handlers of the selected extensions' hooks for a task name, in extension order.
pub fn agent_hooks<T: AsToolRegistration>(agent: &Agent<T>, task_name: &str) -> Vec<AgentHook> {
    todo!()
}

/// The extension whose code a section of `agent` runs: the last selected one that provides or wraps it.
pub fn section_extension<T: AsToolRegistration>(agent: &Agent<T>, key: &str) -> Option<String> {
    todo!()
}

/// The extension whose code a tool of `agent` runs: the last selected one that provides or wraps it.
pub fn tool_extension<T: AsToolRegistration>(agent: &Agent<T>, name: &str) -> Option<String> {
    todo!()
}

/// Resolve an agent from its stored state (absent: every field unset), a registry snapshot, and resolved settings. A
/// wrapper that throws or renames drops its target and is reported; a wrapper without a target does nothing.
/// `report` gets a wrapper's failure with the name of the wrapper's extension.
pub fn resolve_agent<T: AsToolRegistration>(
    state: Option<&AgentState>,
    snapshot: &dyn RegistrySnapshot<T>,
    settings: &Settings,
    report: &dyn Fn(AbortReason, &str),
) -> Agent<T> {
    todo!()
}
