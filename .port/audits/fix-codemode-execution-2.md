# Audit of fix-codemode-execution-2 at 1fff5aa3a

AUDIT: findings
FINDINGS:
- [bug] crates/pi-codemode/tests/upstream/sandbox.rs:1850: (Rust-only test, no upstream counterpart) before this commit the run's 10 s deadline bounded the test; now `timeout_ms: None` leaves the `select!` at 1859 and `run.result().await` at 1903 with no limit, so a sandbox regression where the VM never calls `wait`, never settles, or ignores the final `deliver` hangs `cargo test` forever instead of failing. Wrap those waits in a test-side real-time limit, such as the 120 s `CALL_LIMIT` that `Called::next` uses.

The `settles_*` tests and `aborts_via_signal...` are sound. I changed nothing.

1. Paused clock and `spawn_blocking` (tokio 1.54.1): the claim holds. `spawn_blocking` creates `BlockingSchedule::new` (runtime/blocking/pool.rs:446), which on a current-thread runtime calls `inhibit_auto_advance()`; the task's `release` calls `allow_auto_advance()` and `unpark()`. `park_thread_timeout` (runtime/time/mod.rs:263) moves the clock only when `can_auto_advance()` is true (no `unfrozen` and an inhibit count of 0). The sandbox deadline is only `tokio::time::sleep` in `Execution::new` (execution.rs:444-466) on the host side. The worker has no real-time deadline: vm.rs reads only virtual WASI time and the interrupt flag. `WorkerChannel::stop` returns at once, and `finish()` cancels the 100 ms timer in the abort and close cases. The `timeout(5 s, pending)` wrapper on the paused clock would fail if settling needed the worker thread, so the test still proves the result settles without waiting for it.

2. Order against upstream's fake timers is the same: wait for the call; abort, advance 100 ms or start `close()`; check the result settles without time passing; check the result, tool signal, interrupt, `exits` and `did_exit`; wait for `close()`, close again and send the late `done`; release the worker, wait for its exit and check `did_exit`. Upstream's `terminateSpy` count and its check that `await pending` returns the same object have no exact Rust form; the file header already documents this.

3. `deep_values::leaves_a_call_waiting...` can hang forever, as the finding says.

4. Upstream's "fails a script whose output passes the limits" uses `createSandbox()` with a real 10 s timeout, and sandbox.test.ts never uses fake timers, so I report nothing for it. The 100000-levels test is in `deep_values`, which is Rust-only with no upstream test, so there is nothing to report either.

Every skip I checked has a true reason: the inline and remote backends are out of scope in sync/paths.toml. Neither changed file has an `#[ignore]` or a `// skip:`.
