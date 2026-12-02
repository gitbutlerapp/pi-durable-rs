# Audit of durable-harness-tests-recovery at b6ce2ea97

AUDIT: findings
FINDINGS:
- [weakened-assertion] crates/pi-durable/tests/upstream/harness_storage_failure.rs:1095: upstream `await closing;` asserts that the host close started during the failed commit resolves; Rust `let _ = closing.await.unwrap();` discards the close's Result, so a close that returns Err still passes. The same pattern, `let _ = harness.close(&context()).await` where upstream's `await harness.close(context)` would throw on rejection, is at lines 671, 688, 723, 827, 897, 907, 934, 945, 1075 and 1164.
