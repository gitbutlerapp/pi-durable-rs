# Audit of fix-fix-sqlite-answer-order-1-1 at 09ece3dca

Audit of fix-fix-sqlite-answer-order-1-1 (09ece3dcad92). I changed nothing. My only write was a /tmp file, created by mistake and deleted at once. The Node probes read from stdin and wrote no files.

**Supervisor's points**
1. **Runtimes and shutdown.** I found no hang or reordering that the new chain causes by itself.
   - Same runtime: the chain is spawned on the handle the caller had at the call. It is spawned in the job its tail settled in and first polled one job later. That matches upstream's `tail.then(op)`.
   - Another runtime: a spawn from another thread goes to that runtime's remote queue. The connection order still comes from `waiting` and the lock, so nothing runs out of order.
   - No runtime: the caller's future runs `tail.then()`, then the chain, as the header says.
   - Shutdown: a spawn onto a runtime that has shut down drops the chain. `Pending` then uncounts, the `next` Barrier settles and the waiting caller gets `NotOpen`. No `RefCell` borrow is held where a `Signal` settles, and the signal lock is never held while the queue lock is taken.
2. **Queued transactions that nobody polls.** This case does give an order Node can't produce: a hang. Finding 1 below has the oracle numbers.
3. **The two new tests.** I re-ran both on the oracle build of the pin and both match:
   - first test: `[t1 callback end,1] [t1,6] [b1,8] [b2,13,[1,2]]`
   - second test: `[t1 callback end,1] [t1,6] [c0,5,13,2] [c1,23,24,2] [c2,34,35,2] [c3,45,46,2] [b1,56,57]`
4. **The added `.returned()` calls.** Every one matches an `await f()` or a phase's `return f()` in tool.ts (lines 171-208, 217-234, 239-266, 270-298, 333, 398-400, 415-416, 443-447, 563, 591, 599-600, 885, 907, 925, 1052, 1201).
   - `tool_for_limits`' two extra microtasks are right. `.catch` settles one microtask after `resolveTool`, which is still pending then, and the async function's promise adopts it one later. So the caller resumes 3 microtasks after `resolveTool` settles, in Rust as in upstream.
   - The abort path's `promise(stop()).returned()` matches `end()`.
   - None was added where upstream doesn't await. Two awaits in upstream still lack their microtasks in Rust (findings 2 and 3).

AUDIT: findings
FINDINGS:
- [bug] crates/chord/src/sqlite/node.rs:965: in upstream, a transaction called while something is pending is `tail.then(operation)`, and one called at `pending == 0` starts its callback in the call. Both run whether or not anyone awaits them. On the oracle, T1 holds the connection, T2 is queued and not awaited, and O3 (`all`) comes after T2. T2's callback starts in lap 4 and O3 resolves in lap 16 with rows [1,2], even though O3 is awaited before T2. Likewise, an immediate transaction that nobody awaits does not block a later `get` (which reads count 3). In Rust, the transaction's callback and its barrier (lines 980, 1006-1022) advance only when its future is polled. T2's `BEGIN` takes the connection when T1 ends, so O3 waits in `waiting` and its chain waits in the reactions of T2's barrier. Awaiting O3 before T2 then never returns, and the same holds for an immediate transaction held while a later call is awaited. While T2 is held, `pending` stays above 0 and the `InFlight` count never drops, so `track_requests` waiters hang too. A first poll that is only late shifts every later operation's microtask count. The header (lines 16-22) says a caller may await a later operation before an earlier one, but only plain operations get that. Spawning the transaction body as well needs a `'static` callback; otherwise the hang has to be documented as a deviation.
- [bug] crates/pi-durable/src/harness/tool.rs:2879: upstream's `appendToolResult` (tool.ts:1449) ends with `return tx.appendEntry(...)` while that promise is still pending (`#appendEntry` awaits storage). Its promise adopts that one a microtask after it settles, and `await appendToolResult(...)` in `settle` (tool.ts:1201) resumes 2 microtasks after `appendEntry` settled. In Rust, `append_tool_result` awaits `tx.append_entry` plainly (line 3318) and the caller adds one `.returned()`, so it resumes 1 microtask after. This offset is missing from PORTING.md's "Microtask offsets no test observes" table, and the PORTING.md:71 claim doesn't cover it.
- [bug] crates/pi-durable/src/harness/tool.rs:2228: in upstream's `cancel` (tool.ts:921), `await tool.cancel(...)` resumes a microtask after the tool's `cancel` returns or settles, as `await` always does. That is the same as `await tool.execute(...)`, for which Rust's `run` adds `microtask()` (line 1284). Rust's `cancel` awaits `cleanup(...)` and goes on in the same poll, and the offset is not in the "Microtask offsets no test observes" table.
