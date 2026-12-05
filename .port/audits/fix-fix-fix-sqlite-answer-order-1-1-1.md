# Audit of fix-fix-fix-sqlite-answer-order-1-1-1 at 1fd3c3d6d

I found no defects in commit 1fd3c3d6d7f4. The only finding is a performance question that needs David's decision. I made no builds or cargo runs, as the audit task forbids. I did run three Node probes against the oracle's build of the pin, reading from stdin and writing no files.

**The three earlier findings are fixed.**
- **Transactions run unawaited.** In `crates/chord/src/sqlite/node.rs`, a transaction queued behind another is now a task spawned when the queue's tail settles, the same way plain operations work. One called while nothing is pending runs its callback up to its first wait inside the call (`start_in_call`), and the rest is a task. I re-ran both new ordering tests on the oracle and the output equals the Rust assertions:
  - queued: `[t1 callback end,1] [t2 callback,4] [t1,6] [o3,16,[1,2]] [t2,16,17]`
  - immediate: `[t callback,0] [t callback end,1] [g,8,3] [t,8,9]`
- **`append_tool_result`** now uses `adopted(tx.append_entry(...))`, so its caller resumes 2 microtasks after `appendEntry` settles. `settle` dropped its extra `.returned()`, so it still lands on 2.
- **`cancel`** adds `microtask()` after the tool's cleanup, the same way `run` does after `execute`.

**Your five points:**
1. **Callers of the `'static` API behave the same.** Storage `commit` runs the same SQL in the same order. It reads `initial_next_id` before the transaction, and `candidate_next_id` reads the shared `next_id` inside the callback, both as upstream does. `document` and migrations are unchanged apart from owned copies. The facade and chord test doubles only forward the callback. The chord test "queues database calls made synchronously by a transaction that started immediately" keeps the same inputs and assertions.
2. **A callback with several awaits matches upstream.** On the oracle, an immediate transaction with five awaits (`tx.run`, `tx.get`, `null`, `tx.all`) gave `a0 b1 c2 d3 e4`. The transaction settled in lap 9 and a later `get` in lap 11. Walking through the Rust code gives the same numbers: one job per transaction call, one for `await callback`, then `finally`'s three jobs plus the caller's one. A later read takes the queued chain from the barrier in lap 6. I checked this by reading the code, not by running Rust.
3. **Nothing relied on dropping a transaction future to cancel it.**
   - The only transaction callers are commit, `document` and migrations. No `select`, timeout or abort sits around a storage commit.
   - When the core's runtime shuts down, it drops the spawned task. The open transaction then rolls back in `Open::drop`, and the caller gets `NotOpen`, the same as before.
   - Close is queued behind pending work, as upstream's `access.run` is.
   - Outside a tokio runtime, dropping the future still drops the transaction. The module header and PORTING.md say so.
4. **I did not measure the clone's cost**, because the audit task forbids builds.
5. **The `generation.rs` caller is now correct.** The caller at line 1186 used to resume right after `append_entry` (0 microtasks). It now resumes 2 microtasks later, which matches `await appendToolResult(...)` at `generation.ts:473`. That function ends with `return tx.appendEntry(...)` on a pending promise.

AUDIT: findings
FINDINGS:
- [other] crates/pi-durable/src/storage/sqlite/storage.rs:946: upstream's `commit` hands its `batches` array to the transaction callback by reference, with no copy; Rust's `commit` now clones every batch (`batches.to_vec()`) on each call so the `'static` callback can own them, which is one deep copy of every `StorageWrite` per storage call. The batches can't be moved without changing `Storage::commit`'s signature. The writer (`crates/pi-durable/src/session/writer.rs:351-383`) already wraps the batches in an `Arc` after the commit for `publish`. It could build `Arc<[Vec<StorageWrite>]>` before the call and pass it to `commit`. `SqliteStorage` would then clone only the `Arc`. Every `Storage` implementation and wrapper would change to match (memory, cached_storage, keys, the session wrappers, test doubles). The cost is not measured.
