# Port progress

Upstream pin `0b251093e152`, 4 slots. Written by `scripts/tasks.py` at 2026-12-01T23:48:16+01:00; do not edit.

## Status

The port is running since 2026-12-01T23:15:17+01:00.

Tasks: 11 done, 0 failed, 0 deferred, 3 running, 106 todo, of 120.
- Phase 0: 4 of 4 done
- Phase 1: 7 of 26 done
- Phase 2: 0 of 19 done
- Phase 3: 0 of 22 done
- Phase 4: 0 of 36 done
- Phase 5: 0 of 13 done

## Next

Ready: schema-compiler, chord-watch, durable-env-core, chord-sqlite, codemode-declarations, chord-output, telemetry-memory.
Running: chord-delta-core (agent 2388, slot 2), ai-types (agent 2384, slot 3), fix-schema-core-1 (agent 2387, slot 4).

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

## Score

After schema-formats at 2026-12-01T23:48:03+01:00:

- Upstream cases: 60 of 3388 passing; 60 ported, 1 skipped, 0 ignored.
- Differential tests: 0 of 0 passing.
- Scenarios: 0 of 40 match TypeScript end to end; checks 0 of 120, provider 0/40, storage 0/40, harness 0/40.

| day | upstream passing | differential | scenario checks | landings |
| --- | --- | --- | --- | --- |
| 2026-12-01 | 0 to 60 | 0 to 0 | 0 to 0 | 11 |


| crate | cases | ported | passing | skipped | ignored | differential |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| chord | 299 | 17 | 17 | 0 | 0 | 0/0 |
| pi-ai | 649 | 0 | 0 | 0 | 0 | 0/0 |
| pi-codemode | 109 | 0 | 0 | 0 | 0 | 0/0 |
| pi-coding-agent | 269 | 0 | 0 | 0 | 0 | 0/0 |
| pi-durable | 1523 | 0 | 0 | 0 | 0 | 0/0 |
| pi-mcp | 177 | 0 | 0 | 0 | 0 | 0/0 |
| pi-schema | 329 | 18 | 18 | 1 | 0 | 0/0 |
| pi-telemetry | 33 | 25 | 25 | 0 | 0 | 0/0 |

## Tests per crate

| crate | upstream cases | ported | skipped | passed | failed | ignored | unit, diff and compat tests passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| chord | 299 | 18 | 0 | 18 | 0 | 0 | 0 |
| pi-ai | 649 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-codemode | 109 | 0 | 0 | 0 | 0 | 0 | 21 |
| pi-coding-agent | 269 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-durable | 1523 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-mcp | 177 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-schema | 329 | 18 | 1 | 18 | 0 | 0 | 56 |
| pi-telemetry | 33 | 26 | 0 | 26 | 0 | 0 | 0 |

## Skips and ignores

| task | file | kind | reason |
| --- | --- | --- | --- |
| schema-core | crates/pi-schema/tests/upstream/typebox_static.rs | skip | types compile() and parse() for TypeBox schemas: js-only: it checks only the TypeScript type of parse()'s value, which has no Rust counterpart (a parsed value is a serde_json::Value) |

## Audits

| task | status | result | report |
| --- | --- | --- | --- |
| scenarios-record | done | 4 findings, fix task fix-scenarios-record-1 | .port/audits/scenarios-record.md |
| schema-core | done | 5 findings, fix task fix-schema-core-1 | .port/audits/schema-core.md |
| schema-formats | todo |  |  |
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
| codemode-quickjs-host | 2026-12-01T23:38 | 1 | 8fa79ee0e |
| fix-setup-js-compat-1 | 2026-12-01T23:22 | 1 | 04c80d033 |
| fix-scenarios-record-1 | 2026-12-01T23:39 | 1 | b4d916e2e |

## Failed and deferred

| task | status | reason | branch |
| --- | --- | --- | --- |

## Last events

- 2026-12-01T23:35:05+01:00 started task=audit:scenarios-record, agent=2385
- 2026-12-01T23:37:26+01:00 for-david task=schema-core, item=audit finding [other] crates/pi-schema/tests/upstream/typebox_static.rs:162 and 179: the header (line 6) says these schemas are what TypeBox 1.x's builders return. TypeBox 1.3.27's `Type.Tuple` emits `{ type: "array", additionalItems: false, items, minItems }` with no `maxItems`, but the test adds `"maxItems": 2`. So the `[1, 2, 3]` rejection at line 165 passes because of the added `maxItems`, and the test never checks `additionalItems: false` on TypeBox's real JSON.
- 2026-12-01T23:37:26+01:00 for-david task=schema-core, item=audit finding [other] crates/pi-schema/src/shared.rs:72: `Drop for SharedRegex` holds the `REGEXES` lock while it upgrades the entry that replaced it. If another thread drops its last `Arc` of that new regex between the upgrade and the release of the temporary, the new regex is dropped inside the lock. Its `Drop` then locks the same mutex again and the thread deadlocks. The window is narrow but real. Upstream has no such case, since its cleanup is single-threaded and runs in a FinalizationRegistry.
- 2026-12-01T23:37:26+01:00 for-david task=schema-core, item=audit finding [other] crates/pi-schema/src/annotations.rs:90-95 (with compiler.rs:97, 386, 799): each compiled validator has one dynamic scope, an `Arc<Mutex<Vec<String>>>` that every call shares. Checks are `Send + Sync`, so two threads checking values with the same validator push and pop each other's URIs. That can resolve a `$dynamicRef` against the wrong scope. Upstream is single-threaded, so the scope is always per call. A per-call or thread-local scope avoids this.
- 2026-12-01T23:37:26+01:00 fix-added task=fix-schema-core-1, source=schema-core, findings=2
- 2026-12-01T23:37:26+01:00 audit-done task=schema-core, findings=5, fix=fix-schema-core-1
- 2026-12-01T23:37:26+01:00 finished task=audit:schema-core, state=done, outcome=AUDITED
- 2026-12-01T23:37:35+01:00 notes-added task=fix-schema-core-1, text=the audit's three [other] findings
- 2026-12-01T23:37:49+01:00 for-david task=scenarios-record, item=audit finding [other] crates/pi-durable/tests/scenarios/main.rs:282: TypeScript has no equivalent, since this is the target's own gate. `required_kinds` accepts any name in `PI_SCENARIOS_REQUIRE`. A misspelled kind, such as `provder`, matches no check, so a task check command with a typo passes without requiring anything. Unknown kinds should fail the target.
- 2026-12-01T23:37:49+01:00 for-david task=scenarios-record, item=audit finding [other] crates/pi-durable/tests/scenarios/main.rs:298 and :344: TypeScript has no equivalent here either. An entry in `protected.txt` is only checked when a scenario with that name exists. If a scenario is renamed or removed (and `scripts/record-scenarios.sh` deletes the expected files of removed scenarios), its protected checks drop out without any message. Protected entries that name no scenario or check should fail the target.
- 2026-12-01T23:37:49+01:00 for-david task=scenarios-record, item=audit finding [other] fixtures/scenarios/: the task asked for MCP through the in-memory transport "if it fits". No scenario covers MCP, and neither the README nor the commit says why it was left out. The other categories are all covered across the 31 scenarios, including codemode, structured output, signals, sleep and five crash-and-resume runs.
- 2026-12-01T23:37:49+01:00 fix-added task=fix-scenarios-record-1, source=scenarios-record, findings=1
- 2026-12-01T23:37:49+01:00 audit-done task=scenarios-record, findings=4, fix=fix-scenarios-record-1
- 2026-12-01T23:37:49+01:00 finished task=audit:scenarios-record, state=done, outcome=AUDITED
- 2026-12-01T23:38:09+01:00 notes-added task=fix-scenarios-record-1, text=two [other] audit findings that are gate bugs
- 2026-12-01T23:38:18+01:00 done task=chord-context-json, commit=db3744a689e131fca78fb875cec79ccd0516bf16
- 2026-12-01T23:38:18+01:00 for-david task=chord-context-json, item=`withLinkedAbortSignal` from packages/chord/src/host/ctx.ts is out of scope. The abort-origin tests need it, so a minimal port of it lives in the test file crates/chord/tests/upstream/context/abort_origin.rs.
- 2026-12-01T23:38:18+01:00 finished task=chord-context-json, state=done, outcome=DONE
- 2026-12-01T23:38:18+01:00 claim task=fix-scenarios-record-1, slot=2, attempt=1
- 2026-12-01T23:38:19+01:00 started task=fix-scenarios-record-1, agent=2386
- 2026-12-01T23:38:37+01:00 done task=codemode-quickjs-host, commit=8fa79ee0eefcdd7ae17836a541c814811375ce77
- 2026-12-01T23:38:37+01:00 finished task=codemode-quickjs-host, state=done, outcome=DONE
- 2026-12-01T23:38:37+01:00 claim task=fix-schema-core-1, slot=4, attempt=1
- 2026-12-01T23:38:37+01:00 started task=fix-schema-core-1, agent=2387
- 2026-12-01T23:39:40+01:00 done task=fix-scenarios-record-1, commit=b4d916e2ed70c568f20871a1368ad6392acda1ac
- 2026-12-01T23:39:40+01:00 finished task=fix-scenarios-record-1, state=done, outcome=DONE
- 2026-12-01T23:39:40+01:00 claim task=chord-delta-core, slot=2, attempt=1
- 2026-12-01T23:39:41+01:00 started task=chord-delta-core, agent=2388
- 2026-12-01T23:48:16+01:00 done task=schema-formats, commit=2321846f736a1a0f904f8599daa2ab93df45dc4c
- 2026-12-01T23:48:16+01:00 finished task=schema-formats, state=done, outcome=DONE
