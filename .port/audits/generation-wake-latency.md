# Audit of generation-wake-latency at 95eaa17a7

I found nothing wrong with commit 95eaa17a7b51. I read the code and changed nothing. I did not build or run anything, so the latency numbers and the test failing on the parent commit come from the port agent's notes, not from my own runs.

1. Upstream reads `modelOverrides` in two places at the pin. `compaction.ts:284-287` looks it up by key, and Rust's `ModelOverrides::get` does the same for a map and a lookup. `agent.ts:175-178`, inside `configure()`, lists it with `Object.entries` to build the stored copy. Rust's `entries()` lists nothing for a lookup, as `Object.entries` of a `Proxy` over `{}` does in Node. Both store `modelOverrides: {}`. `resolveSettings` only spreads the field through. Nothing else in pi-durable lists or serializes it.
2. Stored data is unchanged. `configure()` always builds a map, so a lookup never reaches a document, and the identity-based equality for lookups never matters for stored data. A map serializes its entries in insertion order, like the `IndexMap` it replaces, and reading it back goes through `IndexMap::deserialize` as before. JSON of a lookup is `{}`, the same as `JSON.stringify` of such a `Proxy`.
3. The non-test code of `scheduler.rs`, `generation.rs`, `session.rs`, `writer.rs` and `sqlite/storage.rs` has no poll or timer between the child's end, the parent's end and the next start. The only sleeps there are the sleeping-task timers, and every `tokio::time::sleep` in `harness.rs` is in tests. The agent's numbers agree: with default settings, before the fix, the gaps were 0.53 and 0.18 ms at p50, against Node's 0.36 and 0.15 ms. The real cost was copying the catalog-sized overrides map at each settings read.
4. The latency test can't compile on the parent commit, because `ModelOverrides` is new. By the agent's numbers the parent's code fails the baseline check: 1.50 ms against a limit of 0.96 ms in release, and 4.1 ms against 2.2 ms in debug. Two heavy tests run in parallel, under the limit of 3. Each runs its baseline right after its measured run, not interleaved, so a burst of load during only one of the two runs could still trip it.

The agent app only gets faster once it builds its overrides with `ModelOverrides::lookup`. The task ruled out app changes, and the port agent's notes spell out that change.

AUDIT: clean
FINDINGS:
- none
