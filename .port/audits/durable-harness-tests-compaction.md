# Audit of durable-harness-tests-compaction at 0cb09f1b1

I compared all 102 upstream cases in harness-compaction.test.ts with their Rust tests in crates/pi-durable/tests/upstream/harness_compaction.rs. Every case is ported with the same inputs. Almost every assertion keeps upstream's strength, and the documented deviations are faithful: ThrowingModels, js_numbers, and the timestamp-number check for `expect.any(Number)`. The commit changed only the test file, so check 2 had no source code to review. The file has no `// skip:` or `#[ignore]`. I found two small differences.

AUDIT: findings
FINDINGS:
- [weakened-assertion] crates/pi-durable/tests/upstream/harness_compaction.rs:2208, 2244, 2386, 2423, 2467: upstream asserts `(await live(chat)).compactions` / `.compactionFailure` with `toBeUndefined()`, so the field must be absent; Rust uses `live(&chat).await["…"].is_null()`, which also passes when the stored `pi.live` holds an explicit `null`. Other tests in the same file use the strict `.get("…").is_none()`. Line 2209 (`ended(manual).compactionFailure`, read from viewHistory states) has the same loose check; the strict form there is `compaction_failure.is_none()` on the struct.
- [format-differs] crates/pi-durable/tests/upstream/harness_compaction.rs:3380: upstream's `defineChildTask` abort commits `{ status: "terminal", outcome: { status: "aborted" } }` with no reason; Rust commits `aborted_with("")`, which writes `reason: ""`. No current assertion runs this abort path, so the difference is in the test's inputs only.
