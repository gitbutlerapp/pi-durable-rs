//! Port of packages/durable/src/harness/tool.ts at upstream 0b251093e. Task durable-harness-tool: replace this stub.

// skeleton: filled by durable-harness-tool
#![allow(unused_variables)]

use std::sync::{Arc, LazyLock};

use chord::json::JsonValue;
use indexmap::IndexMap;
use pi_ai::types::ToolCall;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::types::{
    JsonMap, NestedToolExecutionResult, ToolControl, ToolDiagnostic, ToolExecutionResult,
    ToolHooks, ToolReplay,
};
use crate::tasks::define_task;
use crate::types::{
    ConversationId, EntryId, Task, TaskDefinition, TaskDocFamilyToken, TaskId, TaskRecord, Tx,
    TypedEntry, WakeReason,
};

/// A model-issued call, read from its assistant entry, or a nested call a running tool made through `executeTool()`,
/// whose call the input carries because no entry holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
#[allow(
    clippy::large_enum_variant,
    reason = "values are passed by value as upstream passes objects"
)]
pub enum ToolTaskInput {
    #[serde(rename_all = "camelCase")]
    Model {
        assistant: EntryId,
        call_id: String,
        /// A call to a tool its request did not offer: settles `tool_unavailable` without resolving the name.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        unoffered: Option<bool>,
    },
    #[serde(rename_all = "camelCase")]
    Nested {
        parent: TaskId,
        parent_call_id: String,
        key: String,
        call: ToolCall,
        /// `false`: commit no running output, details, or diagnostics to the slot; the result still gets them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        progress: Option<bool>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum ToolTaskCheckpoint {
    Call,
    /// Durable intent: the final arguments and the replay policy recorded before execution, and for a run after a
    /// park, why it woke and what it parked with. `execute()` runs in the phase that commits it; this phase is
    /// reached only by recovery.
    Execute {
        arguments: JsonMap,
        replay: ToolReplay,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
        #[serde(
            default,
            deserialize_with = "crate::types::present",
            skip_serializing_if = "Option::is_none"
        )]
        checkpoint: Option<JsonValue>,
    },
    /// The call is parked: the `sleeping` or `waiting` state holds this checkpoint (spec suspendable §4.2).
    Parked {
        arguments: JsonMap,
        replay: ToolReplay,
        #[serde(
            default,
            deserialize_with = "crate::types::present",
            skip_serializing_if = "Option::is_none"
        )]
        checkpoint: Option<JsonValue>,
    },
}

/// A model-issued call's result is its transcript entry; a nested call's result is in its caller's `NestedCallDoc`,
/// so the receipt stays small and the result retires with the caller. A version 1 result has no `kind`; treat it as
/// a model-issued call's.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", remote = "Self")]
pub enum ToolTaskResult {
    #[serde(rename_all = "camelCase")]
    Model {
        entry_id: EntryId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        control: Option<ToolControl>,
    },
    Nested,
}

impl Serialize for ToolTaskResult {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ToolTaskResult::serialize(self, serializer)
    }
}

impl<'de> Deserialize<'de> for ToolTaskResult {
    /// A result without `kind` is a version 1 result, `{ entryId, control? }`: a model-issued call's, as upstream
    /// reads it (`outcome.result.kind !== "nested"`, generation.ts).
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut value = JsonValue::deserialize(deserializer)?;
        if let JsonValue::Object(object) = &mut value
            && !object.contains_key("kind")
        {
            object.insert("kind".into(), JsonValue::String("model".into()));
        }
        ToolTaskResult::deserialize(value).map_err(serde::de::Error::custom)
    }
}

/// `NestedCallState.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NestedCallKind {
    Nested,
    Task,
}

/// One key of a running tool: a nested call, its task and once it ended its result, or a task created under the key
/// (`createTask()` with `key`). A member without `kind`, written before keyed tasks, is a nested call's.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NestedCallState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<NestedCallKind>,
    /// Absent only inside the commit that creates the member; a creation that fails leaves no member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    /// Exactly what `executeTool()` returns; absent while running, and for a call the scheduler faulted or orphaned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<NestedToolExecutionResult>,
}

/// The nested calls of a tool call (`pi.tool.nested-call`, v1), a task-scoped family of the calling task keyed by
/// the nested call's key. Retires with the caller.
pub static NESTED_CALL_DOC: LazyLock<TaskDocFamilyToken<NestedCallState, ()>> =
    LazyLock::new(|| todo!());

/// Built-in tool task (`pi.tool`, v4): resolves the called tool among its phase agent's tools, validates, runs
/// `beforeTool`, records intent, executes, runs `afterTool`, and settles the result.
pub static TOOL_TASK: LazyLock<Task<ToolTaskInput, ToolTaskCheckpoint, ToolTaskResult, ToolHooks>> =
    LazyLock::new(|| {
        define_task(TaskDefinition {
            name: "pi.tool".into(),
            version: 4,
            initial: Arc::new(|_| Ok(ToolTaskCheckpoint::Call)),
            phases: IndexMap::new(),
            abort: Arc::new(|_, _, _| todo!()),
            migrate: Some(Arc::new(|_, _, _| todo!())),
            hooks: None,
        })
        .expect("a valid task kind")
    });

/// Whether a sleeping task is a tool call parked at its gates, before its intent (spec suspendable §5.2): the
/// registry, and every open, wake it, so the gates installed then decide.
pub fn gated_call(record: &TaskRecord) -> bool {
    todo!()
}

/// Whether a task's `abandonOnRestart` children survive a restart (spec suspendable §2.5): it is a tool call that was
/// not cut off while running, parked or not started yet, whatever its status.
pub fn keeps_children(record: &TaskRecord) -> bool {
    todo!()
}

/// An error result the Harness writes itself: no content and one `error` diagnostic with `code`.
pub fn harness_error(code: &str, message: &str) -> ToolExecutionResult {
    todo!()
}

/// The data of a `pi.tool-result` entry: the structured diagnostics.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ToolResultData {
    pub diagnostics: Vec<ToolDiagnostic>,
}

/// The `meta` of `appendToolResult()`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ToolResultMeta {
    pub timestamp: f64,
    pub duration_ms: Option<f64>,
}

/// Append a `pi.tool-result` entry. The content ends with the rendered diagnostics, so the stored message is exactly
/// what the model sees; `data` keeps the structured list. A result's usage is added to `pi.usage` in the same commit.
pub async fn append_tool_result(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    call: &ToolCall,
    result: &ToolExecutionResult,
    meta: ToolResultMeta,
) -> Result<TypedEntry<ToolResultData>, AbortReason> {
    todo!()
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;

    #[test]
    fn tool_task_results_read_a_version_1_result_as_a_model_issued_calls() {
        let v1: ToolTaskResult =
            serde_json::from_value(json!({ "entryId": 4, "control": { "terminate": true } }))
                .unwrap();
        assert_eq!(
            serde_json::to_value(&v1).unwrap(),
            json!({ "kind": "model", "entryId": 4, "control": { "terminate": true } })
        );
        let model: ToolTaskResult =
            serde_json::from_value(json!({ "kind": "model", "entryId": 5 })).unwrap();
        assert_eq!(
            pi_js::stringify(&serde_json::to_value(&model).unwrap()),
            r#"{"kind":"model","entryId":5}"#
        );
        let nested: ToolTaskResult = serde_json::from_value(json!({ "kind": "nested" })).unwrap();
        assert_eq!(nested, ToolTaskResult::Nested);
        assert!(serde_json::from_value::<ToolTaskResult>(json!({ "kind": "other" })).is_err());
        assert!(serde_json::from_value::<ToolTaskResult>(json!({})).is_err());
    }
}
