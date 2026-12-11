//! Messages between the host (main thread) and the worker. Tool arguments, results, and values cross as JSON
//! strings: the worker passes them into and out of the QuickJS VM as strings and never builds structured values
//! itself.
//!
//! - The messages are Rust values sent over channels, not structured clones, so `isWorkerToHostMessage` and
//!   `isHostToWorkerMessage` check a `serde_json::Value` in the messages' JSON form.
//! - `WorkerData` holds the start data as a field instead of extending it, and its interrupt is
//!   `runtime::worker::Interrupt` in place of a `SharedArrayBuffer`.
//! - `VmStartData.store` maps keys to JSON text as `serde_json::Value` strings in a `Map`, which keeps the keys'
//!   insertion order as a JavaScript object does.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::runtime::worker::Interrupt;
use crate::types::{CodemodeDuring, CodemodeHostCallTarget, CodemodeOutputItem, False, True};
use crate::wasm::CodemodeWasmModule;

/// A tool in `VmStartData`: `jsName` is the identifier the script uses; `description` is listed in `ALL_TOOLS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VmStartTool {
    pub name: String,
    pub js_name: String,
    pub description: String,
}

/// A global in `VmStartData`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VmStartGlobal {
    pub name: String,
    pub spread: bool,
}

/// `VmStartData.deterministic`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VmDeterministic {
    pub started_at: f64,
    pub seed: u32,
}

/// Everything a VM needs to run one script, independent of where it runs. Plain data, so it can cross a
/// `postMessage` or a Workers RPC call unchanged.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VmStartData {
    pub code: String,
    /// `jsName` is the identifier the script uses; `description` is listed in `ALL_TOOLS`.
    pub tools: Vec<VmStartTool>,
    pub globals: Vec<VmStartGlobal>,
    /// Namespaces whose tools may arrive while the script runs: their undeclared members call by name.
    pub pending_namespaces: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_limit_bytes: Option<u64>,
    /// Snapshot for `load()`: key to JSON text.
    pub store: Map<String, Value>,
    /// Run deterministically (`CodemodeSandboxBase.start()`): UTC, a virtual clock starting at `startedAt` (ms since
    /// the epoch) that moves only with delivered results, randomness from `seed`, no `WeakRef`, results applied in
    /// `seq` order, and `started`/`idle` messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deterministic: Option<VmDeterministic>,
}

pub struct WorkerData {
    pub data: VmStartData,
    /// Compiled `quickjs-wasi` module. Clones share the compiled code with the worker.
    pub wasm: CodemodeWasmModule,
    /// The flag the host sets before terminating the worker. The VM's interrupt handler polls it, because a thread
    /// that is spinning in wasm cannot be stopped from outside otherwise.
    pub interrupt: Interrupt,
}

/// JSON-encoded `{ name?, message, stack? }` of an error thrown by the script.
pub type ScriptErrorJson = String;

/// A `done` message: the script settled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WorkerDone {
    /// `writes` is a JSON array of `[key, json]` for `store()` and `[key]` for deletions. Deterministic mode:
    /// `during` is the result the VM was processing when the script finished (0: its first run) and the calls issued
    /// by then.
    Ok {
        ok: True,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<String>,
        writes: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        during: Option<CodemodeDuring>,
    },
    Err {
        ok: False,
        error: ScriptErrorJson,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        during: Option<CodemodeDuring>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum WorkerToHostMessage {
    Call {
        id: u64,
        target: CodemodeHostCallTarget,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        args: Option<String>,
    },
    Output {
        item: CodemodeOutputItem,
    },
    Done(WorkerDone),
    /// The VM failed outside the script's control, for example a wasm trap.
    Crash {
        message: String,
    },
    /// Deterministic mode, before the script runs: what the VM is, so a replay can refuse a different one.
    Started {
        fingerprint: String,
    },
    /// Deterministic mode, after the script waits again: having processed result `seq` (0: the script's first run),
    /// it has issued `issued` calls in total.
    Idle {
        seq: u64,
        issued: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum HostToWorkerMessage {
    /// `payload` is the JSON result when `ok`, otherwise the error message. Deterministic mode: `seq` numbers the
    /// results from 1 in the order the VM applies them, and the VM's clock reads `now` while it processes this one.
    Result {
        id: u64,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        payload: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seq: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        now: Option<f64>,
        /// Deterministic mode, `ok: false`: a JSON object whose properties the script's `Error` gets.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        properties: Option<String>,
    },
}

pub fn is_worker_to_host_message(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    matches!(
        object.get("type").and_then(Value::as_str),
        Some("call" | "output" | "done" | "crash" | "started" | "idle")
    )
}

pub fn is_host_to_worker_message(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.get("type").and_then(Value::as_str) == Some("result"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn messages_have_typescript_json_shapes() {
        let done = WorkerToHostMessage::Done(WorkerDone::Ok {
            ok: True,
            value: None,
            writes: "[]".to_owned(),
            during: Some(CodemodeDuring { seq: 2, issued: 3 }),
        });
        let value = serde_json::to_value(&done).unwrap();
        assert_eq!(
            value,
            json!({ "type": "done", "ok": true, "writes": "[]", "during": { "seq": 2, "issued": 3 } })
        );
        assert!(is_worker_to_host_message(&value));
        assert!(!is_host_to_worker_message(&value));
        assert_eq!(
            pi_durable_rs_js::from_value::<WorkerToHostMessage>(value).unwrap(),
            done
        );

        let call = WorkerToHostMessage::Call {
            id: 1,
            target: CodemodeHostCallTarget::Global,
            name: "search".to_owned(),
            args: Some("[\"x\"]".to_owned()),
        };
        assert_eq!(
            serde_json::to_value(&call).unwrap(),
            json!({ "type": "call", "id": 1, "target": "global", "name": "search", "args": "[\"x\"]" })
        );

        let result = HostToWorkerMessage::Result {
            id: 4,
            ok: false,
            payload: Some("no".to_owned()),
            seq: Some(1),
            now: Some(5.0),
            properties: None,
        };
        let value = serde_json::to_value(&result).unwrap();
        assert_eq!(
            value,
            json!({ "type": "result", "id": 4, "ok": false, "payload": "no", "seq": 1, "now": 5.0 })
        );
        assert!(is_host_to_worker_message(&value));
        assert!(!is_worker_to_host_message(&json!(null)));
        assert!(!is_worker_to_host_message(&json!({ "type": "result" })));
    }
}
