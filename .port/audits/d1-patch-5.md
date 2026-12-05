# Audit of d1-patch-5 at ffc152c54

I found no difference in the source. The new tests have one missing check and one wrong comment. Everything else matches the patched TypeScript, `patches/ts/05-context-retention.patch` on top of the v1.8.0 pin.

**Byte limit and drop order.** `json_bytes` and `range_bytes` (scheduler.rs) count bytes the same way as upstream's `jsonBytes` and `rangeBytes`:
- A string counts its UTF-16 length plus 2.
- Every number, boolean and null counts 8.
- An array counts 2, plus each item and 1 per item.
- An object counts 2, plus each key's length, 4 and its value.

TypeScript entries carry no keys whose value is undefined, because `copyJson` and the storage parse remove them. So `serde_json::to_value(EntryRecord)` measures the same fields, and the golden read shows Rust writes entries back byte for byte. I checked the 166 bytes the tests expect for two notes by hand: each note is 83.

`keep_context` follows `#keepContext`:
- It moves the context to the end of the map, so it counts as the most recently used.
- It then drops idle contexts in map order, then active ones, never the one it just kept, and stops once the total is at or under the limit.
- A read keeps a context in the same two places as upstream: when the conversation is active, and when it is idle with a retention and doesn't sleep on signals. Extending a range in `advance_contexts` also calls `keep_context`.
- `drop_context` and close subtract the bytes correctly.
- The host's clock and settings are read in the same order as upstream in `advance_contexts`, `settle_idle` and `InvocationRuntime::context`.

**Dropping a context while the conversation sleeps on signals.** `sleeps_on_signals` checks the same things as `#sleepsOnSignals`:
- The task is live, not background, and sleeping.
- It has no deadline, or it waits on at least one signal and its deadline is later than now plus the retention.

It is called in the same places: in `settle_idle` for every inactive kept context when the retention is above 0, whether or not it is already idle, and in the read path only after the retention check passes. The next turn has no kept range, so it reads the conversation from Storage as a cold read does. No request depends on the kept range.

**The two changed counts.** I ran upstream's restart-limit test steps with node on the TypeScript sources. The patched build (`867444aa…-patched-915534aca109`) gives 45 settings resolutions per round, and the unpatched v1.8.0 build gives 35, so the change from 35 to 45 matches. The timestamp change from 120 to 121 is in a test only Rust has (tool.rs). `#sleepsOnSignals` reads the clock once when the parked call leaves the conversation inactive, which explains it. I did not run that test against TypeScript because it has no upstream counterpart.

**Patched cases.** Both cases are marked in `sync/case-map.toml` and `patches/cases.toml` and have their `// patched:` lines. Their new expectations follow from the patch, and they now also assert `contextBytes`, which makes them stronger. The commit adds no skips or ignores.

**The `pi.live` key order in the golden read.** This is not a stored-bytes difference, so I did not list it as `format-differs`. It appears only in the typed check, which reports it without failing, and the run still printed PASSED. An example from `/tmp/d1p5-golden.log`: "document value pi.live: 3 writes back differently: $.tools[] has its keys in another order: ["callId", "name", "status", "taskId"] for ["callId", "name", "taskId", "status"] (first: 883728)".
- The cause is the typed `ToolSlot`. It flattens `SlotProgress`, so `status` always comes before `taskId`.
- TypeScript stores two orders: `{callId, name, taskId, status}` in a parallel round (generation.ts:1202), and `{callId, name, status}` with `taskId` added later in a sequential one. No single typed order can match both.
- Rust never writes `pi.live` from the typed shape. It builds slots as JSON in TypeScript's order (generation.rs:2761 and 2778). The golden write compared the bytes Rust wrote and found them the same (15077 rows), with 1177 of 1177 key layouts covered.

AUDIT: findings
FINDINGS:
- [missing-check] crates/pi-durable/tests/upstream/harness_idle_scopes.rs:1826: the app's test of this change (`server/test/contexts.ts`, "a conversation keeps no context while it waits on the human, and reads it again when the answer comes") checks that the context is dropped while the conversation waits on a signal, then sends the signal and asserts `contextBytes >= SEED_BYTES` once the woken run ends ("once the run ends, its context is kept again for a while"); the Rust test checks only the drop and never signals the sleeper to check that the context is read and kept again. Its comment at line 1698 also says "the first test here checks the same rule", but `drops_the_context_of_a_conversation_sleeping_on_signals_past_the_retention_and_keeps_others` is the second test in the module.
