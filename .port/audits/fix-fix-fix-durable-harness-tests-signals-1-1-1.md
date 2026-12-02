# Audit of fix-fix-fix-durable-harness-tests-signals-1-1-1 at 973096017

Item 1 is a real defect, but in the watch itself: it can stop delivering for good. It does not stall the Session or the Harness. Items 2 to 4 are clean.

**1. Watches started off the core.** `start()` (crates/chord/src/watch.rs:333, reached from `WatchHandle::start` at :811) calls `schedule()` at :423. That runs `tokio::spawn` on the starting thread's runtime and sets `scheduled = true`. Only that spawned task clears the flag. Until it runs, every feed from the core returns early at the `scheduled` check (:424), so nothing is delivered.
- If the starting runtime shuts down, the task is dropped unrun, the flag stays set, and the watch never delivers again.
- If it is a current-thread runtime that nobody drives, delivery waits for that runtime.
- On a thread with no tokio runtime, `start()` panics.
- While a listener call runs on that runtime, the drain loop also takes the frames that arrive meanwhile there, not on the core.

None of this stalls the Session or the Harness. The observers' feeds are synchronous, nothing in the Session waits on a watch's drain, and `stop()` ends a watch synchronously. Invocation watches are started on the core. The three watches handed to callers are made at task_graph.rs:363, view.rs:463 and session.rs:3708. To run deliveries on the core, either give chord's `Watch` a spawner that those three sites set to the Session's `CoreHandle::spawn`, or route `start()` through the core the way `detach_here` does.

**2. The `as_promise` Forward waker.** I found no lost wakeup.
- A wake during the first poll, or between the poll and `install()`, sets `woken` under the lock, and `install()` then spawns the rest.
- A wake that comes after the task is spawned is ignored. The task has already polled the operation with its own waker, and the operation is not polled by anything else.
- The path with no spawner re-polls the operation with the caller's waker at once.
- `microtask()` wakes during the poll, which only means the rest is spawned at `install()`.
- `wake_by_ref` and `install()` release the lock before spawning.

The only leftover cases are a reference cycle if the operation is never woken, and a hang if the core drops the spawned rest at shutdown. Both are harmless.

**3. The moved tests and spec.rs.** The spec.rs change only removes false violations. A job that was not logged when the poll read the positions logged later, so its real position is after every position read in that poll. The same-poll comparisons give the same result as the old `usize::MAX`. Later polls used to keep that `MAX` and flag every pending job. They now use the true position, which still flags every job that really is out of order. The two test bodies moved to `run_on_core` (harness_tasks finalize-holder and harness_continue places-inputs) keep every assertion unchanged. So does the harness_signals sleep test.

**4. The clock-read sweep.** It matches upstream for every read a counting-clock test can observe:
- `#advanceContexts` reads the clock once per idle kept range with an expiry that the commit appends to, in first-entry order.
- `context()` reads the retention, then the clock only for a new idle period (when retention is above 0), then the retention again for the expiry.
- `#inspectTask` reads it per record that is not running, completing or waiting.
- generation abort reads it per result, inside the commit.
- wake, settle_idle, the expiry timer, reconcile, arm, `wakeDue` and reserve each read it one-to-one.

The tests assert the oracle's exact stamps: 19, 39, 170, 86, 67, 82, 120, and sleepers+2 for admit.

In the four upstream test files, assertions are the same strength, no checks were dropped, and the error texts match upstream byte for byte. The new session.rs test asserts the oracle's "Session commit callback settled before its pending Tx operations" and "Transaction has settled".

AUDIT: findings
FINDINGS:
- [bug] crates/chord/src/watch.rs:423: upstream's `queueMicrotask` runs a started watch's deliveries on the one event loop, so they always happen. Rust's `schedule()` (called from `start()` at :333 and :811) runs `tokio::spawn` on the starting thread's runtime and sets `scheduled`, so feeds from the core skip scheduling (:424) until that task runs. A starting runtime that shuts down leaves the watch delivering nothing for good, an undriven current-thread runtime delays delivery, and a thread with no runtime panics. The watches handed to callers are made at harness/task_graph.rs:363, harness/view.rs:463 and session/session.rs:3708. The Session and the Harness do not stall: feeds are synchronous and nothing in them waits on a watch's drain. Fix by running the drain on the Session's core, either with a spawner given to `Watch::new` at those sites (`CoreHandle::spawn`) or by routing `start()` onto the core as `detach_here` does.
