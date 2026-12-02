# Audit of fix-fix-durable-harness-tests-telemetry-1-1 at 91f7ef482

The commit fixes both findings from the last audit, and I found nothing new to report.

**Async observers.** `Observer<T>::advance` now returns `ObserverAdvance`, the same type `CommitObserver` returns. The document, view and task graph adapters now pass along any work an observer returns instead of dropping it (`session.rs` `DocumentObserverAdapter`, `view.rs:128`, `task_graph.rs:170`). That work goes through the same `GuardedObserver` path as commit observers. The reports match upstream:
- Commit observers call `guard_report(true)`, which reports with the call's context, as upstream's `session.ts:906` does.
- Document, view and task graph observers call `guard_report(false)`, which reports with no context. This matches upstream's `(error) => this.report(error)` at `session.ts:1486`, `view.ts:197` and `task-graph.ts:137`. The default info is `LISTENER`, as at `session.ts:848`.

`fault` reports with the report taken when `advance` ran, then releases the guard and ends the observer `listener_error`. Upstream's `fault(current, ...)` at `session.ts:1790-1796` does the same. There are three new cases, one each for a document, a conversation view and a task graph. In each, the returned work rejects later. The case checks that nothing is reported while the work is pending, that commits keep arriving until it rejects, and that afterwards there is exactly one report, `ListenerError` with no context. After the rejection no further calls arrive, and the end is `listener_error` with the same message.

**The keep-alive cycle.** The spawned work now holds only a `Weak` of the guard's slot and a report that holds the Session weakly. It no longer holds the observer. While the observer is attached, the `KeepAlive` lives in the guard's `detach` closure, so an attached observer still keeps its Session alive, as before.

The new GC test, `pending_observer_work_does_not_keep_its_session_alive` in `tests/ordering/rust_port.rs`, would have failed before the fix. It covers two Sessions, one whose observer detached and one that closed. In both, the core thread stops and the observer Arc held by the never-settling work is freed. The path where `advance` returns no work adds only Arc clones, no allocations.

**Unchanged files.** The four test files in scope (`harness_telemetry.rs`, `harness_live_deltas.rs`, `harness_deferred_progress.rs` and `harness_blocked.rs`) are not touched by this commit. The previous audit found them clean apart from the two fixed findings, and they have no `// skip:` or `#[ignore]`. The other test-file edits only change observer signatures to return `Ok(None)` or `.map(|()| None)`; no assertion changed.

One difference from upstream is intended. Upstream keeps a pending promise reachable for as long as something outside it, such as a timer, can still settle it. Rust drops pending observer work once the Session is dropped. The supervisor's notes asked for exactly this, and PORTING.md now records it, so I have not listed it as a finding.

AUDIT: clean
FINDINGS:
- none
