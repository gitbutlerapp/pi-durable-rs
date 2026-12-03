# Audit of verify-skips-rest at 8699404e7

AUDIT: findings
FINDINGS:
- [skip-unjustified] crates/pi-durable/tests/upstream/harness_tasks.rs:1382: Upstream has more ways to fail an agent resolution than the throwing settings getter. `HarnessImpl.resolveAgent` (harness/harness.ts:284) awaits `this.snapshot(AgentDoc, id, context)`. Once the 10-minute document retention evicts pi.agent, which the app keeps at its default, that snapshot reloads the document from storage. It rejects on a storage read error, on a session that already failed (`#assertHealthy`), after close (`assertUsable`), or when the stored version is newer (`checkRecordVersion`). The scheduler then shares that failed resolution across the phase (scheduler.ts `#runtime`, `phase.agent.catch(() => {})`). Rust fails the same way: `resolve_agent` returns `Result<Agent, AbortReason>` and does `state.await?` on `DocumentReader::snapshot` (harness.rs:590-646), and `shared_agent` shares the future (scheduler.rs:5099). So "a Rust settings source ... cannot fail" does not cover the case. Port it with the agent-state read failing, for example through failing storage or a newer stored pi.agent version, and assert that the later `runtime.agent(ctx)` gets the same error.
- [skip-unjustified] crates/pi-schema/tests/upstream/validator.rs:194: Wire input does reach this case upstream. A model's tool call `{"x":1e400}` goes through `parseToolCallArguments`, where `JSON.parse` reads it as `{x: Infinity}`. The validator then rejects it with "expected number, got Infinity", and that message goes back to the model. The skip reason says this input "already fails Rust's json_parse", which admits that Rust takes a different path on the same wire input, so the input is not one that "can't occur in Rust". Rust's `parse_tool_call_arguments` (crates/pi-ai/src/utils/json_parse.rs) returns `arguments: {}` with an argumentsError holding serde's "number out of range at line 1 column N" text.
- [other] crates/pi-js/src/json_parse.rs:36: V8's `JSON.parse` accepts numbers outside the f64 range, such as `1e400` and `-1e400`, and reads them as ±Infinity. `json_parse` rejects them with serde_json's own message, because `v8_json_parse_error` finds no V8 error and falls back to serde's. The module doc lists only lone surrogates as a remaining difference. Matching upstream needs a decision on how a `serde_json::Value` carries a non-finite number, so the Infinity validation path and its error text can be reached.

I checked the rest and found nothing wrong:

- **Portable codemode (7 skips).** In ~/code/agent outside node_modules, only `CodemodeSandbox` from `@earendil-works/pi-codemode` is used (server/src/app.ts:210 and type imports). Upstream durable's codemode.ts imports from `/portable` with `import type` only.
- **JSONL ignores.** The app opens only `openNodeSqliteStorage` (server/src/agent.ts:62 and recording/verify.ts:105).
- **The newly ported env_truncate Buffer case.** It asserts what the fixture prints: the lengths `[0,5,2,3,4,3,3,6,8]` match TextEncoder, and the head is `aé🙂` with 7 bytes, truncated by bytes. Only `bufferAvailable` is left out, which has no meaning in Rust.
- **The other js-only skips** hold:
  - bigint and undefined values in coerce and coerce_typebox.
  - The Uint8Array case: JSON, the wire and storage never produce bytes.
  - Proxy and identity cases in tracker.
  - Counting `JSON.stringify` calls in delta_pending.
  - TypeScript-type-only cases in typebox_static and message_types.
  - The validator cache keyed by object identity (WeakMap).
  - model_runtime_images: Rust `Model.type` only deserializes "chat".
