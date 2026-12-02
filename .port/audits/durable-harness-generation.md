# Audit of durable-harness-generation at ccb7c70c7

AUDIT: findings
FINDINGS:
- [format-differs] crates/pi-durable/src/harness/generation.rs:1818: upstream `convertPartial` appends `{ ...copyJson(partial), stopReason: "aborted" }`, keeping the stored partial's key order and every field it holds; Rust deserializes the partial into the `AssistantMessage` struct and re-serializes it, so a partial whose keys are in another order (such as `responseId` set mid-stream after `timestamp`, as a TypeScript-written partial has it) or that holds fields the struct does not model is appended reordered or without those fields
