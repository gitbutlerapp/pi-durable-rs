# Audit of verify-case-map at eb6b7c531

AUDIT: findings
FINDINGS:
- [bug] crates/port-check/src/lib.rs:182-209: The task asked the table to stop crediting a case to an unrelated test. For a passing or ignored row, `check` only confirms that the named test exists in the named target and crate. It never checks the target and module against the upstream file's Rust test file in sync/paths.toml, which `Sources.rust_files` already holds. A row can therefore name a test from another upstream file's module, or from another crate, and the gate accepts it. Today all 4,103 rows are in their own file's module, but nothing enforces it. The fix is to require `target`, `crate` and the `<module>::` prefix to match `cases::target_of(rust_file)`, with a unit test that fails without the check.
- [bug] crates/port-check/src/lib.rs:564-565: The supervisor asked that a stale test binary fail with a clear message. `newer_source` returns `Ok(None)`, meaning "not stale", when the binary's dep-info file (`<binary>.d`) is missing or unreadable. port-check then reads the test list of a binary whose staleness it never checked, and passes on it. It should fail with a message that says to run `cargo test --workspace`. Cargo writes the dep-info file in both build layouts, so the gap only opens when that file is gone. No unit test covers it, and none covers the missing-binary and renamed-target errors either.

What I checked for the supervisor's four items, all clean apart from the two findings above:
1. port-check refuses to pass on no data:
   - A missing binary gives "no binary of test target … run `cargo test --workspace`".
   - A renamed target gives "crates/<crate>/Cargo.toml declares no test target".
   - A stale binary gives "… is older than <source>", as long as its dep-info file exists.
   - A binary that lists no tests gives "no such test" for every row.
   - An ignored test with no reason line gives "printed no ignore line".
   - `cargo test -p port-check` alone fails if the other binaries are missing, and is correct if they are current. land.sh runs `cargo build --workspace --all-targets` before `cargo test --workspace`.
   - Test target names are unique across crates, so the binary name match can't pick up another target's binary.
2. Every condition the task listed has a check in `check`/`check_test` and a unit test that fails without it. `one_problem` asserts exactly one matching problem, so a missing check leaves zero problems and the test fails.
3. The three computed cases set by hand map to the right Rust tests:
   - conformance.test.ts:42 has 144 rows, one per suite file. Each Rust test runs both upstream cases of every suite test in that file.
   - harness-structured.test.ts:373 maps to `waiting::fails_fast_when_a_child_ends_{failed,faulted}`, which matches the loop over `["failed", "throw"]`.
   - http-headers.test.ts:11 has 8 rows for the 8 `it.each` inputs.
   - A computed case whose rows include an ignored one can't count as passing. `case_state` puts ignored ahead of passing, and `passing()` requires every row to be passing with its test ok.
4. The three cases that moved from passing to ignored are right:
   - streaming-tool-arguments.test.ts:341, 362 and 374 each run for 6 paths. For each line, the 3 paths openai-completions, mistral-conversations and pi-messages are `#[ignore = "phase 7: …"]`.
   - provider-error-response.test.ts:83 has 5 adapters, 4 of them ignored.
   - cache-retention.test.ts:243 has 9 models, all 9 passing.

From the table, the totals are 3,159 passing, 87 ignored and 142 skipped of 3,388 cases, and the per-crate counts in NOTES match.
