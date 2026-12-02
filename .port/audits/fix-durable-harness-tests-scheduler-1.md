# Audit of fix-durable-harness-tests-scheduler-1 at 1887a92ec

AUDIT: clean
FINDINGS:
- none

What I checked for commit 1887a92ece97 (read only, no builds or edits):

- The four ported test files, case by case against upstream:
  - harness_group_commit.rs
  - harness_observers.rs
  - harness_scheduler_indexes.rs
  - harness_scheduler_retention.rs
- In all four, the inputs match upstream and no assertion is weaker. Error texts match: "wait cycle", "cannot migrate", "Session is closed", "gone", "Conversation 12345 does not exist", "invocation has ended", "Watch is stopped", "disk gone" and "session closed".
- The commit replaced real-time waits with `core_thread::flush()`, which matches upstream's `flush()`, `eventually()` (200 flushes) and `settled()` (one flush). Upstream's own `setTimeout(20)` is still a real 20 ms sleep. A few extra `flush()` calls before `settled()` are harmless.
- The one skip is the `(store)` variant of "is never made for an absent conversation". It is justified: `sync/paths.toml` classes store-storage as an excluded storage backend.
- The source changes add `JsMap` and `JsSet` in place of the scheduler's and Session's `IndexMap` and `IndexSet` indexes, plus test-only `flush` and work counters. They change no stored or sent JSON and no error text. The new maps keep insertion order, keep a re-inserted key in place, sort stably and track their tombstones correctly.
- The SQLite request counting in `node.rs` and the flush bookkeeping in `core_thread.rs` miss no wakeups that I could find.
- The Rust-only 20,000-task linear-work test is valid.
- The other changed test files only swapped their waits the same way.

One note, not a finding: upstream's 200 flushes take about 200 ms of real time, while Rust's take almost none. So an `eventually` that waits on a real timer longer than a few milliseconds would fail in Rust where upstream passes. None of the cases I reviewed waits on such a timer.
