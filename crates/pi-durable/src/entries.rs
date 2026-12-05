//! Port of packages/durable/src/entries.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `defineEntry` returns the `TypeError` instead of throwing it; a non-string kind cannot exist in Rust.
//! - The built-in kinds are statics, `UserEntry` as `USER_ENTRY` and so on.

use std::marker::PhantomData;
use std::sync::LazyLock;

use chord::json::TypeError;
use serde::{Deserialize, Serialize};

use crate::harness::types::{CompactionReason, ToolDiagnostic};
use crate::types::{Entry, NoData};

/// Define a typed entry kind whose `is()` guard narrows by `EntryRecord.kind`.
pub fn define_entry<D>(kind: &str) -> Result<Entry<D>, TypeError> {
    if kind.is_empty() {
        return Err(TypeError {
            message: "Entry kind must be a non-empty string".to_owned(),
        });
    }
    Ok(Entry {
        kind: kind.to_owned(),
        _data: PhantomData,
    })
}

fn built_in<D>(kind: &str) -> Entry<D> {
    define_entry(kind).expect("built-in entry kinds are not empty")
}

/// The data of a `pi.tool-result` entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolResultData {
    pub diagnostics: Vec<ToolDiagnostic>,
}

/// The data of a `pi.compaction` entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionData {
    pub reason: CompactionReason,
    /// From selecting the range to the summary, absent for a summary a hook supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
}

/// User input: `model` is `[UserMessage]`. Written by submissions.
pub static USER_ENTRY: LazyLock<Entry<NoData>> = LazyLock::new(|| built_in("pi.user"));
/// Provider result with any stop reason: `model` is `[AssistantMessage]`. Written by generation.
pub static ASSISTANT_ENTRY: LazyLock<Entry<NoData>> = LazyLock::new(|| built_in("pi.assistant"));
/// Positional prompt and tool change: `model` is `[SystemMessage]` with empty `content`.
pub static SYSTEM_ENTRY: LazyLock<Entry<NoData>> = LazyLock::new(|| built_in("pi.system"));
/// Tool result: `model` is `[ToolResultMessage]`, whose content ends with the rendered diagnostics block; `data`
/// holds the structured diagnostics, possibly none. Written by tool tasks, and by generation for calls it did not
/// offer.
pub static TOOL_RESULT_ENTRY: LazyLock<Entry<ToolResultData>> =
    LazyLock::new(|| built_in("pi.tool-result"));
/// Start of a new context: always `head: "self"`, with `model` absent for a plain reset or `[UserMessage]` carrying
/// the handoff text. Written by `Conversation.reset()` and the `handoff` tool control.
pub static RESET_ENTRY: LazyLock<Entry<NoData>> = LazyLock::new(|| built_in("pi.reset"));
/// Compaction summary: `model` is `[UserMessage]` with the wrapped summary, `head` the first kept entry. Written by
/// compaction tasks, directly or through a write submission.
pub static COMPACTION_ENTRY: LazyLock<Entry<CompactionData>> =
    LazyLock::new(|| built_in("pi.compaction"));

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ConversationId, EntryId, EntryRecord};

    #[test]
    fn guards_narrow_by_kind() {
        let record = EntryRecord {
            id: EntryId(1),
            conversation_id: ConversationId(1),
            kind: "pi.user".to_owned(),
            model: None,
            data: None,
            head: None,
            edits: None,
            by_task_id: None,
            key_order: Default::default(),
        };
        assert!(USER_ENTRY.is(Some(&record)));
        assert!(!ASSISTANT_ENTRY.is(Some(&record)));
        assert!(!USER_ENTRY.is(None));
        assert_eq!(TOOL_RESULT_ENTRY.kind, "pi.tool-result");
        assert_eq!(COMPACTION_ENTRY.kind, "pi.compaction");
        assert_eq!(
            define_entry::<NoData>("").unwrap_err().message,
            "Entry kind must be a non-empty string"
        );
    }

    #[test]
    fn built_in_data_round_trips() {
        let data = serde_json::json!({ "diagnostics": [{ "severity": "error", "code": "aborted", "message": "m" }] });
        let parsed: ToolResultData = pi_js::from_value(data.clone()).unwrap();
        assert_eq!(pi_js::to_string(&parsed).unwrap(), pi_js::stringify(&data));
        let data = serde_json::json!({ "reason": "manual" });
        let parsed: CompactionData = pi_js::from_value(data.clone()).unwrap();
        assert_eq!(pi_js::to_string(&parsed).unwrap(), pi_js::stringify(&data));
    }
}
