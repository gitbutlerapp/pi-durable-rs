# Port progress

Upstream pin `0b251093e152`, 4 slots. Written by `scripts/tasks.py` at 2026-12-02T00:08:07+01:00; do not edit.

## Status

The port is running since 2026-12-01T23:15:17+01:00.

Tasks: 20 done, 0 failed, 0 deferred, 3 running, 100 todo, of 123.
- Phase 0: 4 of 4 done
- Phase 1: 13 of 28 done
- Phase 2: 1 of 19 done
- Phase 3: 2 of 23 done
- Phase 4: 0 of 36 done
- Phase 5: 0 of 13 done

## Next

Ready: ai-transcript, durable-types, ai-streaming-json, chord-sqlite, codemode-declarations, durable-env-node, ca-config, mcp-protocol.
Running: ai-auth (agent 2396, slot 1), ai-events-validation (agent 2398, slot 2), ai-models-schema (agent 2399, slot 4).

## For David

Standing items (RUNBOOK.md, 'Nothing waits on David'):

- Upstreaming the app's pi-durable patch: the port follows upstream at the pin without it (PLAN section 1, decision 1).
- GitHub remote: the repo stays local; create davidpdrsn/pi-durable-rust and push when you want.
- Tests that need API keys or subscription tokens are ported as #[ignore = "credentials: ..."]; upstream files that are entirely live tests are class deferred in sync/paths.toml.
- Live smoke tests with your Anthropic and Codex subscriptions, real OAuth logins, and recording real provider traffic for fixtures.
- Connecting the app's configured MCP servers (phase 5's live check).
- Storage format surprises and unmapped upstream files, listed under 'Found during the port' when they happen.
- Starting the daily upstream sync (RUNBOOK.md, 'After the port').

Found during the port:

- 2026-12-01 fix-setup-js-compat-1: When a cut splits a surrogate pair, the JSON differs from TypeScript's. JSON.stringify("a😀".slice(0, 2)) writes the escape "a\ud83d", and Rust writes "a" followed by U+FFFD as UTF-8, because a Rust String cannot hold a lone surrogate. PLAN.md section 3 item 6 already says Rust never writes lone surrogates. The test utf16::tests::json_of_a_split_pair_matches_javascript holds Node 24's expected output and is ignored as deferred. To match TypeScript, David would have to approve a string type that can carry lone surrogates, either a WTF-16 type or private-use sentinel characters that pi_js::stringify escapes. That type would also be needed in every record type that holds strings.
- 2026-12-01 schema-core: audit finding [other] crates/pi-schema/tests/upstream/typebox_static.rs:162 and 179: the header (line 6) says these schemas are what TypeBox 1.x's builders return. TypeBox 1.3.27's `Type.Tuple` emits `{ type: "array", additionalItems: false, items, minItems }` with no `maxItems`, but the test adds `"maxItems": 2`. So the `[1, 2, 3]` rejection at line 165 passes because of the added `maxItems`, and the test never checks `additionalItems: false` on TypeBox's real JSON.
- 2026-12-01 schema-core: audit finding [other] crates/pi-schema/src/shared.rs:72: `Drop for SharedRegex` holds the `REGEXES` lock while it upgrades the entry that replaced it. If another thread drops its last `Arc` of that new regex between the upgrade and the release of the temporary, the new regex is dropped inside the lock. Its `Drop` then locks the same mutex again and the thread deadlocks. The window is narrow but real. Upstream has no such case, since its cleanup is single-threaded and runs in a FinalizationRegistry.
- 2026-12-01 schema-core: audit finding [other] crates/pi-schema/src/annotations.rs:90-95 (with compiler.rs:97, 386, 799): each compiled validator has one dynamic scope, an `Arc<Mutex<Vec<String>>>` that every call shares. Checks are `Send + Sync`, so two threads checking values with the same validator push and pop each other's URIs. That can resolve a `$dynamicRef` against the wrong scope. Upstream is single-threaded, so the scope is always per call. A per-call or thread-local scope avoids this.
- 2026-12-01 scenarios-record: audit finding [other] crates/pi-durable/tests/scenarios/main.rs:282: TypeScript has no equivalent, since this is the target's own gate. `required_kinds` accepts any name in `PI_SCENARIOS_REQUIRE`. A misspelled kind, such as `provder`, matches no check, so a task check command with a typo passes without requiring anything. Unknown kinds should fail the target.
- 2026-12-01 scenarios-record: audit finding [other] crates/pi-durable/tests/scenarios/main.rs:298 and :344: TypeScript has no equivalent here either. An entry in `protected.txt` is only checked when a scenario with that name exists. If a scenario is renamed or removed (and `scripts/record-scenarios.sh` deletes the expected files of removed scenarios), its protected checks drop out without any message. Protected entries that name no scenario or check should fail the target.
- 2026-12-01 scenarios-record: audit finding [other] fixtures/scenarios/: the task asked for MCP through the in-memory transport "if it fits". No scenario covers MCP, and neither the README nor the commit says why it was left out. The other categories are all covered across the 31 scenarios, including codemode, structured output, signals, sleep and five crash-and-resume runs.
- 2026-12-01 chord-context-json: `withLinkedAbortSignal` from packages/chord/src/host/ctx.ts is out of scope. The abort-origin tests need it, so a minimal port of it lives in the test file crates/chord/tests/upstream/context/abort_origin.rs.
- 2026-12-01 chord-delta-core: delta_append_text::appendtext_cost::costs_o_chunk_per_change_a_500_kb_stream_allocates_linearly is ignored as deferred. `Json` strings are `Arc<str>`, so each append copies the whole string, which costs O(length) per change. A linear-cost stream needs a rope or shared-buffer string inside `Json`. That is a choice of value representation for David.

## Score

After fix-schema-compiler-1 at 2026-12-02T00:07:56+01:00:

- Upstream cases: 229 of 3388 passing; 230 ported, 5 skipped, 1 ignored.
- Differential tests: 0 of 0 passing.
- Scenarios: 0 of 40 match TypeScript end to end; checks 0 of 120, provider 0/40, storage 0/40, harness 0/40.

| day | upstream passing | differential | scenario checks | landings |
| --- | --- | --- | --- | --- |
| 2026-12-01 | 0 to 178 | 0 to 0 | 0 to 0 | 16 |
| 2026-12-02 | 178 to 229 | 0 to 0 | 0 to 0 | 4 |


| crate | cases | ported | passing | skipped | ignored | differential |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| chord | 299 | 128 | 127 | 0 | 1 | 0/0 |
| pi-ai | 649 | 18 | 18 | 1 | 0 | 0/0 |
| pi-codemode | 109 | 0 | 0 | 0 | 0 | 0/0 |
| pi-coding-agent | 269 | 0 | 0 | 0 | 0 | 0/0 |
| pi-durable | 1523 | 4 | 4 | 0 | 0 | 0/0 |
| pi-mcp | 177 | 0 | 0 | 0 | 0 | 0/0 |
| pi-schema | 329 | 55 | 55 | 4 | 0 | 0/0 |
| pi-telemetry | 33 | 25 | 25 | 0 | 0 | 0/0 |

## Tests per crate

| crate | upstream cases | ported | skipped | passed | failed | ignored | unit, diff and compat tests passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| chord | 299 | 130 | 0 | 129 | 0 | 1 | 7 |
| pi-ai | 649 | 23 | 1 | 23 | 0 | 0 | 19 |
| pi-codemode | 109 | 0 | 0 | 0 | 0 | 0 | 21 |
| pi-coding-agent | 269 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-durable | 1523 | 4 | 0 | 4 | 0 | 0 | 4 |
| pi-mcp | 177 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-schema | 329 | 55 | 4 | 55 | 0 | 0 | 66 |
| pi-telemetry | 33 | 26 | 0 | 26 | 0 | 0 | 0 |

## Skips and ignores

| task | file | kind | reason |
| --- | --- | --- | --- |
| schema-core | crates/pi-schema/tests/upstream/typebox_static.rs | skip | types compile() and parse() for TypeBox schemas: js-only: it checks only the TypeScript type of parse()'s value, which has no Rust counterpart (a parsed value is a serde_json::Value) |
| schema-compiler | crates/pi-schema/tests/upstream/validator.rs | skip | does not treat bytes as an object: js-only: a Uint8Array has no serde_json::Value, so no value can be both bytes and an object |
| schema-compiler | crates/pi-schema/tests/upstream/validator.rs | skip | rejects NaN and Infinity as a number or an integer, with or without bounds, as TypeBox does: js-only: a serde_json::Value number is always finite, so NaN and Infinity cannot reach a check |
| schema-compiler | crates/pi-schema/tests/upstream/validator.rs | skip | check multipleOf of bigints exactly, however large: js-only: no serde_json::Value is a bigint, so a bigint multipleOf has no value to check |
| chord-delta-core | crates/chord/tests/upstream/delta_append_text.rs | ignore `costs_o_chunk_per_change_a_500_kb_stream_allocates_linearly` | deferred: Json strings are Arc<str>, so every append copies the whole string (O(length) per change); linear streaming needs a rope or shared-buffer string in Json, a value representation decision |
| ai-types | crates/pi-ai/tests/upstream/message_types.rs | skip | rejects non-JSON detail types: js-only: checks TypeScript types with expectTypeOf; Rust has no type-level JSON check |
| fix-schema-core-1 | crates/pi-schema/tests/upstream/typebox_static.rs | skip | types compile() and parse() for TypeBox schemas: js-only: it checks only the TypeScript type of parse()'s value, which has no Rust counterpart (a parsed value is a serde_json::Value) |
| fix-ai-types-1 | crates/pi-ai/tests/upstream/message_types.rs | skip | rejects non-JSON detail types: js-only: checks TypeScript types with expectTypeOf; Rust has no type-level JSON check |
| fix-schema-compiler-1 | crates/pi-schema/tests/upstream/validator.rs | skip | does not treat bytes as an object: js-only: a Uint8Array has no serde_json::Value, so no value can be both bytes and an object |
| fix-schema-compiler-1 | crates/pi-schema/tests/upstream/validator.rs | skip | rejects NaN and Infinity as a number or an integer, with or without bounds, as TypeBox does: js-only: a serde_json::Value number is always finite, so NaN and Infinity cannot reach a check |
| fix-schema-compiler-1 | crates/pi-schema/tests/upstream/validator.rs | skip | check multipleOf of bigints exactly, however large: js-only: no serde_json::Value is a bigint, so a bigint multipleOf has no value to check |

## Audits

| task | status | result | report |
| --- | --- | --- | --- |
| durable-env-core | done | 0 findings | .port/audits/durable-env-core.md |
| scenarios-record | done | 4 findings, fix task fix-scenarios-record-1 | .port/audits/scenarios-record.md |
| schema-compiler | done | 5 findings, fix task fix-schema-compiler-1 | .port/audits/schema-compiler.md |
| schema-core | done | 5 findings, fix task fix-schema-core-1 | .port/audits/schema-core.md |
| schema-formats | done | 2 findings, fix task fix-schema-formats-1 | .port/audits/schema-formats.md |
| setup-js-compat | done | 1 findings, fix task fix-setup-js-compat-1 | .port/audits/setup-js-compat.md |

## Done

| task | landed | attempts | commit |
| --- | --- | --- | --- |
| setup-js-compat | 2026-12-01T23:19 | 1 | a4b35302e |
| setup-oracle | 2026-12-01T23:23 | 1 | 2b22a20cf |
| setup-catalog-data | 2026-12-01T23:25 | 1 | c0dd2520f |
| scenarios-record | 2026-12-01T23:35 | 1 | 679e4cfe7 |
| schema-core | 2026-12-01T23:34 | 1 | ba7aedbe5 |
| schema-formats | 2026-12-01T23:48 | 1 | 2321846f7 |
| telemetry-core | 2026-12-01T23:26 | 1 | 114f2db58 |
| chord-context-json | 2026-12-01T23:38 | 1 | db3744a68 |
| schema-compiler | 2026-12-01T23:55 | 1 | 5e528c0bd |
| chord-delta-core | 2026-12-01T23:56 | 1 | 43d38a430 |
| chord-watch | 2026-12-02T00:03 | 1 | 5aa44b854 |
| codemode-quickjs-host | 2026-12-01T23:38 | 1 | 8fa79ee0e |
| durable-env-core | 2026-12-02T00:04 | 1 | 395f94a12 |
| ai-types | 2026-12-01T23:50 | 1 | 304f69311 |
| fix-setup-js-compat-1 | 2026-12-01T23:22 | 1 | 04c80d033 |
| fix-schema-core-1 | 2026-12-01T23:57 | 1 | 0e3d32f4c |
| fix-scenarios-record-1 | 2026-12-01T23:39 | 1 | b4d916e2e |
| fix-ai-types-1 | 2026-12-02T00:04 | 1 | e5d7851e7 |
| fix-schema-formats-1 | 2026-12-01T23:58 | 1 | 8038b0996 |
| fix-schema-compiler-1 | 2026-12-02T00:08 | 1 | b79b81392 |

## Failed and deferred

| task | status | reason | branch |
| --- | --- | --- | --- |

## Last events

- 2026-12-01T23:57:50+01:00 done task=fix-schema-core-1, commit=0e3d32f4ceae166114386f9add1cd151a486fbf9
- 2026-12-01T23:57:50+01:00 finished task=fix-schema-core-1, state=done, outcome=DONE
- 2026-12-01T23:57:50+01:00 claim task=durable-env-core, slot=4, attempt=1
- 2026-12-01T23:57:50+01:00 started task=durable-env-core, agent=2395
- 2026-12-01T23:58:01+01:00 done task=fix-schema-formats-1, commit=8038b0996b770e0fa9532c3a2b3a1e3b3c47d118
- 2026-12-01T23:58:01+01:00 finished task=fix-schema-formats-1, state=done, outcome=DONE
- 2026-12-01T23:58:01+01:00 claim task=ai-auth, slot=1, attempt=1
- 2026-12-01T23:58:02+01:00 started task=ai-auth, agent=2396
- 2026-12-01T23:59:06+01:00 fix-added task=fix-schema-compiler-1, source=schema-compiler, findings=5
- 2026-12-01T23:59:06+01:00 audit-done task=schema-compiler, findings=5, fix=fix-schema-compiler-1
- 2026-12-01T23:59:06+01:00 finished task=audit:schema-compiler, state=done, outcome=AUDITED
- 2026-12-01T23:59:12+01:00 notes-added task=fix-schema-compiler-1, text=dynamic scope finding already fixed by fix-schema-core-1
- 2026-12-02T00:03:39+01:00 done task=chord-watch, commit=5aa44b854473c8413d0ff4e4b287d98954d43567
- 2026-12-02T00:03:39+01:00 finished task=chord-watch, state=done, outcome=DONE
- 2026-12-02T00:03:39+01:00 claim task=fix-schema-compiler-1, slot=3, attempt=1
- 2026-12-02T00:03:39+01:00 started task=fix-schema-compiler-1, agent=2397
- 2026-12-02T00:04:19+01:00 done task=fix-ai-types-1, commit=e5d7851e78ec83b3e2fc367a17184ffca39d06c7
- 2026-12-02T00:04:19+01:00 finished task=fix-ai-types-1, state=done, outcome=DONE
- 2026-12-02T00:04:19+01:00 claim task=ai-events-validation, slot=2, attempt=1
- 2026-12-02T00:04:19+01:00 started task=ai-events-validation, agent=2398
- 2026-12-02T00:04:51+01:00 done task=durable-env-core, commit=395f94a12055e910986c6f069725b0ebfd322705
- 2026-12-02T00:04:51+01:00 finished task=durable-env-core, state=done, outcome=DONE
- 2026-12-02T00:04:52+01:00 claim task=ai-models-schema, slot=4, attempt=1
- 2026-12-02T00:04:52+01:00 audit-claim task=durable-env-core, attempt=1
- 2026-12-02T00:04:52+01:00 started task=ai-models-schema, agent=2399
- 2026-12-02T00:04:52+01:00 started task=audit:durable-env-core, agent=2400
- 2026-12-02T00:06:05+01:00 audit-done task=durable-env-core, findings=0, fix=
- 2026-12-02T00:06:05+01:00 finished task=audit:durable-env-core, state=done, outcome=AUDITED
- 2026-12-02T00:08:07+01:00 done task=fix-schema-compiler-1, commit=b79b81392819812ca3d8e14396287d34dd49963f
- 2026-12-02T00:08:07+01:00 finished task=fix-schema-compiler-1, state=done, outcome=DONE
