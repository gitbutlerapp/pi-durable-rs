//! Port of packages/durable/src/harness/types.ts at upstream 0b251093e. Task durable-harness-skeleton: replace this stub.

// early: needed by durable-types. The records types.rs, entries.rs and signals.rs use; durable-harness-skeleton
// ports the rest of the file around them, in upstream's order.

use serde::{Deserialize, Serialize};

use chord::json::JsonValue;
use pi_ai::types::Message;

use crate::types::{EntryRecord, SubmissionRecord, TaskRecord};

/// A submission record whose `status` is `done` or `unanswered`.
pub type SettledSubmissionRecord = SubmissionRecord;

/// A task record whose state is `terminal`.
pub type SettledTask<R = JsonValue> = TaskRecord<JsonValue, JsonValue, R>;

/// Remark about a call for the model and the UI, such as truncation or a spill path; never part of the tool's data.
///
/// Fields in the order upstream writes them, `{ severity, code, message }` (tool.ts and codemode.ts), not the order
/// the type declares them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDiagnostic {
    pub severity: ToolDiagnosticSeverity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub message: String,
}

/// `ToolDiagnostic.severity`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolDiagnosticSeverity {
    Info,
    Warn,
    Error,
}

/// Why a compaction runs: `compact()`, a threshold in generation preparation, or a context overflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CompactionReason {
    Manual,
    Threshold,
    Overflow,
}

/// Raw active transcript and derived model context.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextView {
    /// Newest applicable head marker, if any.
    pub head: Option<EntryRecord>,
    /// Raw active entries: the head marker followed by non-head entries from its head through the tail.
    pub entries: Vec<EntryRecord>,
    /// Per entry of `entries`, its model messages after edits and excluded stop reasons, before tool result ordering.
    pub contributions: Vec<Vec<Message>>,
    /// Model context for the next provider request.
    pub messages: Vec<Message>,
}
