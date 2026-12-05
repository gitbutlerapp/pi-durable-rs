# Audit of d1-patch-2 at 5924adfdf

The audit of d1-patch-2 (commit 5924adfdfec4) found no real differences. I only read files: no edits, builds or test runs, and I did not re-run the golden read.

- **Source against the patch.** The summary request, the overflow path, the prompts, the settings `instructions` and `summaryNote`, and the stored `startedAt` and `durationMs` all match the patched TypeScript, key order included. A 500-unit cut through a surrogate pair gives U+FFFD in Rust; PORTING.md already lists that as a known difference.
- **`toolChoice` coverage.** The provider check now ignores it, but the harness stage still compares the recorded request options exactly, and the recording has `"toolChoice":"none"`.
- **Scenario runners.** Both runners detect summary requests the same way and record `released` the same way, so a request made before versus after a gate opens still fails the harness check.
- **Stored bytes.** The re-recorded scenarios show `startedAt` after `firstKept` and `durationMs` after `reason`. I couldn't confirm the reported golden-read result (501 entries and 510 tasks identical) myself.
- **Stored agent settings.** The `pi.agent` shape is unchanged; the new settings exist only in the harness settings.
- **Patched cases.** The 70 rows match the 63 cases in `patches/cases.toml` exactly (three computed titles expand to 3, 5 and 2 rows). Changed assertions still check exact values. Two tests now count input plus cache reads and writes, because the faux provider reports input as 0 when caching is on.
- No `// skip:` or `#[ignore]` was added.

AUDIT: clean
FINDINGS:
- none
