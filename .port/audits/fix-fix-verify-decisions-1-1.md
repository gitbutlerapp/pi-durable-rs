# Audit of fix-fix-verify-decisions-1-1 at 7ee96612e

AUDIT: findings
FINDINGS:
- [missing-check] docs/decisions-for-david.md:3: PROGRESS.md "For David" has 7 standing items (lines 5-11), and the document says it covers the standing items. Six of them appear in D1, D2, D3 or D13. The seventh, "Storage format surprises and unmapped upstream files, listed under 'Found during the port' when they happen" (PROGRESS.md:10), is in no entry and not under "Nothing to decide". Its instances are D1 (compat-golden-read) and D9 (unowned upstream copies). A line under "Nothing to decide" saying so would cover it.

What I checked (commit 7ee96612; the audit copy is byte-identical to the commit's file):
- The three document findings of the last audit are fixed. ai-events-validation is gone from D9's "From:" line (195-196) and now appears only under "Already resolved" (312). D1 (25-29) lists all 10 files the patch changes (11 file diffs, two of them for compaction), and sync/paths.toml maps each one. The "Already resolved" heading counts PROGRESS.md items and says so: 25 bullets cover 33 items, and each of the seven bullets that merges items gives its count.
- Every "Found during the port" item appears in exactly one place. The "From:" counts are right: D5 two items, D10 three plus fix-ai-anthropic-src-1, D12 three, D9 four for ca-model-runtime-src. The guard line of 2026-12-03 is split by topic across D1, D2 and "Nothing to decide". The only line not covered is the one pointing at the document, which is the allowed exception.
- No entry decides for David. D1 cites his own decision of 2026-12-01. D5, D6 and D10 describe the supervisor's interim choices and still give options. Every entry has what differs, an example, options with costs and a recommendation. The facts I spot-checked match the commit: upstream harness/types.ts:663, the 728-line patch with 6 changes, no patches/ directory, and 1,587 commits at 230ef406.
