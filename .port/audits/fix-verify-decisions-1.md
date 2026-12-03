# Audit of fix-verify-decisions-1 at 9fbf68757

AUDIT: findings
FINDINGS:
- [bug] docs/decisions-for-david.md:193: D9's "From:" line still lists ai-events-validation. That task's only PROGRESS.md item, the telemetry stand-ins, is also under "Already resolved" at line 309. At the commit, telemetry.rs and telemetry_options.rs have no stand-in left, so the item appears twice and D9 has no copy from it.
- [bug] docs/decisions-for-david.md:25-26: D1 lists the files the patch changes as "harness agent.ts, compaction.ts, generation.ts, prompt.ts, scheduler.ts and codemode describe.ts". The patch (server/patches/pi-durable.patch, 11 file diffs) also changes codemode/codemode, entries, harness/types and types. All 10 are ported at the commit (sync/paths.toml maps each to a Rust file), so the claim "porting has reached every file" holds, but the list leaves out 4 of the 10 files.
- [bug] docs/decisions-for-david.md:301: "(25 items)" counts bullets, but the bullets at 337 and 340 each say "(two items)". Several other bullets merge two or three PROGRESS.md items too. The list covers 33 PROGRESS.md items in 25 bullets, so the heading uses "items" for two different things.
- [bug] PROGRESS.md:103 and 105: the "For David" summary lines that verify-decisions added are now stale against the corrected document. The D1 line still offers "Upstream it first, carry it as patches/, or drop it" and recommends "upstream first, with patches/ as the fallback". The document dropped the "drop it" option, states decision 1 and recommends carrying patches/ now. The D3 line still names only "the 7 credential-ignored tests" and leaves out the 27 deferred files.

The rest checks out:
- The five earlier findings are fixed. D1 states decision 1 and labels option b as a change to it. D2 states David's 2026-12-03 order and drops "go now". D9 gives each copy its paths.toml class: openrouter-cost, github-copilot-headers, compat/extension-oauth-types, openrouter-api, radius and openrouter.ts are "later". coding-agent utils/json, pi-user-agent, session-manager, sdk and agent-session, plus ai compat.ts, chord host/ctx, registries/registry, state/native-source and ai catalog/ are "out". D3's 27 deferred files are right (2 durable and 25 pi-ai, 9,508 lines, none mapped to Rust). ModelRegistry is present.
- D1's new claims hold. The commit has no patches/ directory, and PLAN.md section 11 decision 1 is quoted correctly.
- No entry decides for David.
