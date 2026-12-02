# Audit of fix-fix-fix-fix-durable-harness-tests-signals-1-1-1-1 at 09648212a

I found three defects. All of them are in chord, on paths the fix added or left open. The four upstream test files have not changed since the last audit, which found them clean. They still have no `// skip:` or `#[ignore]`.

**1. Progress marks from another thread.** Order matches upstream.
- `output`, `diagnostic` and `details` write into `reported` on the calling thread first. Then `Api::with_progress` runs the mark on the core through `call_sync`, and the calling thread blocks until the mark has run.
- So a tool that calls `output("a")` on a std thread, joins it and returns has "a" in `reported` and marked before its return value. The same holds before a later mark, a nested call or a park, and the result stores it.
- Marks from one thread stay in call order, because each `call_sync` blocks until it is done.
- I found no ordering bug. One side effect: a tool that blocks the core thread itself, such as a synchronous join of a thread that calls `output`, now deadlocks. Before this commit it panicked in `tokio::spawn`. Blocking the core is outside the core_thread contract, so I did not list it.
- There is still a panic path, after the core has stopped. It is the third finding below.

**2. Watches without a spawner.** None are left. pi-durable creates only three Watch values, and all three use `Watch::with_spawn` with `CoreHandle::watch_spawn`:
- `task_graph.rs:364`
- `view.rs:464`
- `session.rs:3717`

No crate outside tests calls `Watch::new` or `NativeWatch::new`.

**3. The `DrainClaim` guard.**
- **Dropped mid-call.** The in-flight listener call is cancelled and is not repeated. Its frames were already taken and `state.value` already updated, so the next call folds on top of them.
- **Frame fed during that call.** It is not delivered until a later feed or start. The drop clears the flags but schedules nothing.
- **Overlapping deliveries.** The guard can also break the rule of one delivery at a time when two deliveries overlap. This and the stuck-watch case are the first two findings.
- **Watches the core hands out.** With the core spawner both tasks run on the one core thread, and a dropped task means the core stopped. So these watches are not affected.

The new ordering tests in `rust_port.rs` cover all three starters (an idle runtime, a runtime that shuts down, a plain thread). They would fail on the old code.

AUDIT: findings
FINDINGS:
- [bug] crates/chord/src/watch.rs:583: upstream's watch makes one listener call at a time. Rust's `DrainClaim::drop` clears `running` even when another delivery set it. Task A clears `scheduled` at the start of its poll and then calls `drain()`, which sets `running`. In that gap a feed from another thread can claim and spawn task B. If B's runtime then drops it unrun, B's drop sets `running = false` while A is inside a listener call. The next feed then starts drain C next to A, so two listener calls overlap and both take frames. Fix: the claim clears `scheduled` only while it still holds it, and clears `running` only if its own `drain()` set it.
- [bug] crates/chord/src/watch.rs:414: upstream's `endAfterDelivery` always delivers what is pending and then ends `ended`. Rust's version neither terminates nor schedules when frames are pending and no drain runs (:420). It relies on a delivery already being scheduled, which no longer holds. A feed without a spawner on a thread with no runtime returns false from `schedule()` (:448), and a delivery dropped by its runtime clears its claim. In both cases a later `end_after_delivery` leaves the watch open with `ending` set. It never delivers the pending frames and never settles `closed()`, because `feed()` now rejects every frame (`!open()`). Fix: when started, `end_after_delivery` claims and spawns a drain as `feed` does.
- [bug] crates/chord/src/output.rs:736: upstream's `#flush` runs on the event loop. Rust's `Progress::flush` calls `tokio::spawn`, which panics on a thread with no runtime. `Api::with_progress` (crates/pi-durable/src/harness/tool.rs:1396) reaches it from such a thread in two cases. Once the core has stopped, `CoreHandle::enter` runs the mark through `run_stopped` on the caller's thread, which panics on that tool thread's first mark (`next_at` 0). And when `Api.core` is `None`, the mark runs on the caller's thread directly. Fix: the write should start through a spawner that `Progress` is given, such as the core's, or be dropped when no runtime is current, as `CoreHandle::spawn` drops a task on a stopped core.
