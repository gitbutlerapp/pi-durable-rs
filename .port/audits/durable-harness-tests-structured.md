# Audit of durable-harness-tests-structured at e4a1cf165

AUDIT: findings
FINDINGS:
- [weakened-assertion] crates/pi-durable/tests/upstream/harness_structured.rs:3070: upstream checks `runFailure.detail` for an exact string ("Value contains a non-JSON function; expected strict JSON"); Rust only asserts the detail contains "non-finite number", and its later `assert_eq!` compares `detail` with itself. Rust's error text is fixed: chord json.rs NON_FINITE is "Value contains a non-finite number and is not strict JSON". The test should assert that exact string.
- [missing-check] crates/pi-durable/tests/upstream/harness_structured.rs:3182: upstream's `toEqual({ kind: "blocked", reason: "missing_task" })` also requires the inspection state to have no `error`; Rust matches `Blocked { reason, .. }` and ignores `error`, so a blocked state that carries an error would still pass. It should also assert `error.is_none()`.
