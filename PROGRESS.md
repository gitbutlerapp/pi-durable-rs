# Port progress

Upstream pin `0b251093e152`, 4 slots. Written by `scripts/tasks.py` at 2026-12-01T23:35:04+01:00; do not edit.

## Status

The port is running since 2026-12-01T23:15:17+01:00.

Tasks: 7 done, 0 failed, 0 deferred, 3 running, 108 todo, of 118.
- Phase 0: 4 of 4 done
- Phase 1: 3 of 24 done
- Phase 2: 0 of 19 done
- Phase 3: 0 of 22 done
- Phase 4: 0 of 36 done
- Phase 5: 0 of 13 done

## Next

Ready: ai-types, codemode-declarations, telemetry-memory.
Running: schema-formats (agent 2382, slot 1), chord-context-json (agent 2381, slot 2), codemode-quickjs-host (agent 2380, slot 4).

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

## Score

After scenarios-record at 2026-12-01T23:34:52+01:00:

- Upstream cases: 43 of 3388 passing; 43 ported, 1 skipped, 0 ignored.
- Differential tests: 0 of 0 passing.
- Scenarios: 0 of 40 match TypeScript end to end; checks 0 of 120, provider 0/40, storage 0/40, harness 0/40.

| day | upstream passing | differential | scenario checks | landings |
| --- | --- | --- | --- | --- |
| 2026-12-01 | 0 to 43 | 0 to 0 | 0 to 0 | 7 |


| crate | cases | ported | passing | skipped | ignored | differential |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| chord | 299 | 0 | 0 | 0 | 0 | 0/0 |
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
| chord | 299 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-ai | 649 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-codemode | 109 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-coding-agent | 269 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-durable | 1523 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-mcp | 177 | 0 | 0 | 0 | 0 | 0 | 0 |
| pi-schema | 329 | 18 | 1 | 18 | 0 | 0 | 12 |
| pi-telemetry | 33 | 26 | 0 | 26 | 0 | 0 | 0 |

## Skips and ignores

| task | file | kind | reason |
| --- | --- | --- | --- |
| schema-core | crates/pi-schema/tests/upstream/typebox_static.rs | skip | types compile() and parse() for TypeBox schemas: js-only: it checks only the TypeScript type of parse()'s value, which has no Rust counterpart (a parsed value is a serde_json::Value) |

## Audits

| task | status | result | report |
| --- | --- | --- | --- |
| scenarios-record | todo |  |  |
| schema-core | running |  |  |
| setup-js-compat | done | 1 findings, fix task fix-setup-js-compat-1 | .port/audits/setup-js-compat.md |

## Done

| task | landed | attempts | commit |
| --- | --- | --- | --- |
| setup-js-compat | 2026-12-01T23:19 | 1 | a4b35302e |
| setup-oracle | 2026-12-01T23:23 | 1 | 2b22a20cf |
| setup-catalog-data | 2026-12-01T23:25 | 1 | c0dd2520f |
| scenarios-record | 2026-12-01T23:35 | 1 | 679e4cfe7 |
| schema-core | 2026-12-01T23:34 | 1 | ba7aedbe5 |
| telemetry-core | 2026-12-01T23:26 | 1 | 114f2db58 |
| fix-setup-js-compat-1 | 2026-12-01T23:22 | 1 | 04c80d033 |

## Failed and deferred

| task | status | reason | branch |
| --- | --- | --- | --- |

## Last events

- 2026-12-01T23:20:17+01:00 audit-done task=setup-js-compat, findings=1, fix=fix-setup-js-compat-1
- 2026-12-01T23:20:17+01:00 finished task=audit:setup-js-compat, state=done, outcome=AUDITED
- 2026-12-01T23:20:17+01:00 step-error error=TOMLDecodeError('Escaped character is not a Unicode scalar value (at line 5469, column 449)')
- 2026-12-01T23:20:42+01:00 claim task=fix-setup-js-compat-1, slot=4, attempt=1
- 2026-12-01T23:20:42+01:00 started task=fix-setup-js-compat-1, agent=2376
- 2026-12-01T23:22:49+01:00 done task=fix-setup-js-compat-1, commit=04c80d033a1b58a08ab519859353d4afdbe3a34b
- 2026-12-01T23:22:49+01:00 for-david task=fix-setup-js-compat-1, item=When a cut splits a surrogate pair, the JSON differs from TypeScript's. JSON.stringify("a😀".slice(0, 2)) writes the escape "a\ud83d", and Rust writes "a" followed by U+FFFD as UTF-8, because a Rust String cannot hold a lone surrogate. PLAN.md section 3 item 6 already says Rust never writes lone surrogates. The test utf16::tests::json_of_a_split_pair_matches_javascript holds Node 24's expected output and is ignored as deferred. To match TypeScript, David would have to approve a string type that can carry lone surrogates, either a WTF-16 type or private-use sentinel characters that pi_js::stringify escapes. That type would also be needed in every record type that holds strings.
- 2026-12-01T23:22:49+01:00 finished task=fix-setup-js-compat-1, state=done, outcome=DONE
- 2026-12-01T23:23:40+01:00 done task=setup-oracle, commit=2b22a20cfde7e5fe010d8dfe2224359a366cd2ad
- 2026-12-01T23:23:40+01:00 finished task=setup-oracle, state=done, outcome=DONE
- 2026-12-01T23:23:40+01:00 claim task=scenarios-record, slot=3, attempt=1
- 2026-12-01T23:23:40+01:00 claim task=setup-catalog-data, slot=4, attempt=1
- 2026-12-01T23:23:40+01:00 started task=scenarios-record, agent=2377
- 2026-12-01T23:23:40+01:00 started task=setup-catalog-data, agent=2378
- 2026-12-01T23:25:08+01:00 done task=setup-catalog-data, commit=c0dd2520f4e3026de74f6607f74ed9dcf6fb940a
- 2026-12-01T23:25:08+01:00 finished task=setup-catalog-data, state=done, outcome=DONE
- 2026-12-01T23:25:08+01:00 claim task=codemode-quickjs-host, slot=4, attempt=1
- 2026-12-01T23:25:08+01:00 started task=codemode-quickjs-host, agent=2380
- 2026-12-01T23:26:42+01:00 done task=telemetry-core, commit=114f2db58f3a897fb3b433b7ed43ccc8f4752af2
- 2026-12-01T23:26:42+01:00 finished task=telemetry-core, state=done, outcome=DONE
- 2026-12-01T23:26:42+01:00 claim task=chord-context-json, slot=2, attempt=1
- 2026-12-01T23:26:42+01:00 started task=chord-context-json, agent=2381
- 2026-12-01T23:34:50+01:00 done task=schema-core, commit=ba7aedbe5fe4ad5dcbac2c4567a456ca66396723
- 2026-12-01T23:34:50+01:00 finished task=schema-core, state=done, outcome=DONE
- 2026-12-01T23:34:50+01:00 claim task=schema-formats, slot=1, attempt=1
- 2026-12-01T23:34:50+01:00 audit-claim task=schema-core, attempt=1
- 2026-12-01T23:34:50+01:00 started task=schema-formats, agent=2382
- 2026-12-01T23:34:50+01:00 started task=audit:schema-core, agent=2383
- 2026-12-01T23:35:04+01:00 done task=scenarios-record, commit=679e4cfe7e61ca12d45dc6405471d2bdfe1bb461
- 2026-12-01T23:35:04+01:00 finished task=scenarios-record, state=done, outcome=DONE
