# Audit of fix-durable-harness-tests-context-1 at 569ae97ea

AUDIT: findings
FINDINGS:
- [weakened-assertion] crates/pi-durable/tests/upstream/harness_view.rs:1273: upstream's WeakRef/gc() check also covers the splice ops, whose inserted items are the entry objects themselves (view.ts:375 `inserted = appended`, :382), so ops retained by pending or folded calls would keep the first entry alive and fail the test; Rust's `Weak` follows only the entry's `Arc`, while `advance` (src/harness/view.rs:825) puts `entry_json` copies into `Op::Splice`, so a leak of delivered or pending ops still passes. The task asked for a retained-bytes bound in that case, and none was added. The module doc's claim at :13 that "pending calls" are covered holds only for the call's `value`, not its `ops`.
