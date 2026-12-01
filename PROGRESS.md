# Port progress

Upstream pin `0b251093e152`, 4 slots. Written by `scripts/tasks.py` at 2026-12-01T23:15:18+01:00; do not edit.

## Status

The port is running since 2026-12-01T23:15:17+01:00.

Tasks: 0 done, 0 failed, 0 deferred, 3 running, 114 todo, of 117.
- Phase 0: 0 of 3 done
- Phase 1: 0 of 24 done
- Phase 2: 0 of 19 done
- Phase 3: 0 of 22 done
- Phase 4: 0 of 36 done
- Phase 5: 0 of 13 done

## Next

Ready: none.
Running: setup-js-compat (agent 2371, slot 1), setup-oracle (agent 2373, slot 3), telemetry-core (agent 2372, slot 2).

## For David

Standing items (RUNBOOK.md, 'Nothing waits on David'):

- Upstreaming the app's pi-durable patch: the port follows upstream at the pin without it (PLAN section 1, decision 1).
- GitHub remote: the repo stays local; create davidpdrsn/pi-durable-rust and push when you want.
- Tests that need API keys or subscription tokens are ported as #[ignore = "credentials: ..."]; upstream files that are entirely live tests are class deferred in sync/paths.toml.
- Live smoke tests with your Anthropic and Codex subscriptions, real OAuth logins, and recording real provider traffic for fixtures.
- Connecting the app's configured MCP servers (phase 5's live check).
- Storage format surprises and unmapped upstream files, listed under 'Found during the port' when they happen.
- Starting the daily upstream sync (RUNBOOK.md, 'After the port').

## Score

No landing recorded a score yet.

## Tests per crate

| crate | upstream cases | ported | skipped | passed | failed | ignored | unit, diff and compat tests passed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| chord | 299 | 0 | 0 | - | - | - | 0 |
| pi-ai | 649 | 0 | 0 | - | - | - | 0 |
| pi-codemode | 109 | 0 | 0 | - | - | - | 0 |
| pi-coding-agent | 269 | 0 | 0 | - | - | - | 0 |
| pi-durable | 1523 | 0 | 0 | - | - | - | 0 |
| pi-mcp | 177 | 0 | 0 | - | - | - | 0 |
| pi-schema | 329 | 0 | 0 | - | - | - | 0 |
| pi-telemetry | 33 | 0 | 0 | - | - | - | 0 |

## Skips and ignores

None.

## Audits

None yet.

## Done

| task | landed | attempts | commit |
| --- | --- | --- | --- |

## Failed and deferred

| task | status | reason | branch |
| --- | --- | --- | --- |

## Last events

- 2026-12-01T23:15:17+01:00 go project=pi-durable-rust
- 2026-12-01T23:15:18+01:00 claim task=setup-js-compat, slot=1, attempt=1
- 2026-12-01T23:15:18+01:00 claim task=telemetry-core, slot=2, attempt=1
- 2026-12-01T23:15:18+01:00 claim task=setup-oracle, slot=3, attempt=1
- 2026-12-01T23:15:18+01:00 started task=setup-js-compat, agent=2371
- 2026-12-01T23:15:18+01:00 started task=telemetry-core, agent=2372
- 2026-12-01T23:15:18+01:00 started task=setup-oracle, agent=2373
