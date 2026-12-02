# Audit of durable-harness-tests-hooks at 4f60ef355

AUDIT: findings
FINDINGS:
- [bug] crates/pi-durable/tests/upstream/harness_turn_limit.rs:245: upstream's Proxy wraps a SQLite storage that has no `publishing` (only `cached-storage.ts`, `session.ts` and test stubs define it), so after the simulated crash the Session still publishes stored commits directly, as `harness_tool_hooks.rs:89` copies and documents; `KillableStorage::publishing` instead drops the publication with `std::mem::forget(publish)` once `dead` is set, under the false comment "A hung call never returns", so the killed Harness stops publishing and leaks the closure. No assertion depends on it, but the helper should delegate as the tool-hooks one does.
