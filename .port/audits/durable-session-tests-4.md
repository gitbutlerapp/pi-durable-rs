# Audit of durable-session-tests-4 at 9996ca506

I audited the three test files against upstream at the pin and read the source changes in 9996ca506a82. All 37 upstream cases have a Rust test: 22 in observers, 13 in adoption (one ignored) and 20 in checkpoints-migrations. Inputs, error texts and assertion strength match. The deviations listed in each file header are real Rust constraints. The JSONL case is correctly `#[ignore = "phase 7: JSONL storage"]`, because JSONL storage is phase 7 in PLAN.md. I found two small test-code defects and nothing wrong in the source.

Answers to the supervisor's five questions:

1. **Writer order.** Every outcome goes through the same `#publish` loop: stored, held (`#hold`), held stores (`#storeHolds`), group parts, adoption throws (`kind: "adoption"`), storage rejections and refusals. The Rust change touches only one branch: the part whose own observer threw, when the call did not reject.
   - Upstream resolves that part before `await Promise.resolve(); host.fail(...)`. Rust resolves it right after `host.fail`.
   - The gate opening (`#open`) still happens in the loop, as upstream. The parts after the stop still settle after `fail`, in the same relative order.
   - `fail(at = part.index)` keeps that part's own Ok outcome, so the caller still resolves Ok and finds the Session failed, with close listeners run inside `fail`.
   - In every other case (no failure, adoption throw, rejected call with an observer throw that gets reported, refusal, external failure) Rust matches upstream line by line.
   - One case can't occur: `resolve_after_fail` set while `fail` never runs. Every path that sets it also sets `stop`.
2. **Async observers.**
   - **Upstream:** `guardObserver` does not await a promise returned by `advance`, and the next delivery does not wait for it. A rejection is caught later through `Promise.resolve(result).catch(...)`, then reported as `listener_error`, the observer detached, and ended `listener_error`.
   - **Rust:** `Observer::advance` is synchronous and returns `Result`, so a caller cannot express a failure that comes after the call returns. The "observeDoc throwing asynchronously" port therefore exercises the same synchronous path as the case before it. The file header says so.
   - **App and Harness:** every app server observer is synchronous and returns void: `server/src/agent.ts:107`, `chats.ts:194`, `factory/factory.ts:369`, `stats/recorder.ts:61`, `wokenRuns.ts:19`. The upstream Harness also attaches only synchronous observers, and README.md:627 forbids awaits in them. Nothing the app uses is lost.
3. **`check_strict_json`.**
   - Upstream `copyJson` rejects non-finite numbers, non-JSON types such as undefined, functions and Date, cycles, sparse or exotic arrays, symbol keys, accessors and non-plain prototypes.
   - A Rust `Json` can hold none of those except a non-finite number, so checking only that is complete.
   - The text "Value contains a non-finite number and is not strict JSON" equals upstream's byte for byte, and the check runs at the same place, after `migrate` and before the tracker takes the value.
   - On allowed input `copyJson` changes nothing that is observable, and `-0` stays `-0`.
4. **Shared ops.** `PlanChange.ops` is an `Arc<[Op]>`, which cannot be changed in place, and nothing calls `get_mut` or `make_mut` on it. The checkpoint predicate (transaction.rs:2079), the publication (1665), the held changes (1630) and `describe` (2726) all clone the same `Arc`. The stored delta is a separate `to_vec()` of the same `prepared.ops()` (2678). The test compares those by value, which its header documents.
5. **`count_of`** in session_observers.rs:233 is never used; the crate-wide `#![allow(dead_code)]` in `tests/upstream/main.rs` hides it. It is listed below for removal.

AUDIT: findings
FINDINGS:
- [bug] crates/pi-durable/tests/upstream/session_observers.rs:233: upstream has no such helper; `fn count_of` is dead code, hidden by the crate-wide `#![allow(dead_code)]`. Remove it.
- [bug] crates/pi-durable/tests/upstream/session_adoption.rs:339: upstream's `afterEach(() => vi.restoreAllMocks())` restores spies after each test. In Rust, every test unpacks with `let Opened { storage, session, .. } = open();`, so the `_restore: RestoreMocks` guard drops at that statement and clears the spies before the test sets them. They are never cleared at test end, contrary to the header (lines 5-6). It is harmless today only because libtest gives each test its own thread. Bind the guard, for example `_restore`, or clear the spies explicitly at the end of each test.
