# Audit of durable-session-helpers at aed6e2228

I found no real differences between the Rust port and upstream at commit aed6e2228539.

- **Test file `session_conversation_tails.rs`.** All 5 upstream cases are ported with the same inputs and assertions as strong as upstream's. Upstream's `Object.isFrozen` check becomes a check that changing the write after `apply` does not reach the kept marker. That fits the documented change to keeping a copy behind an `Arc`.
- **`conversation_tails.rs`.** The capacities, the least-recently-used eviction, the root and fork handling in `apply`, and the rule for when `marker()` keeps a read all match upstream.
- **`keys.rs`.** Every key string matches byte for byte, and each read touches the same keys in the same order.
- **`writer.rs`.** The publication logic matches upstream, and the error text "Storage committed without adopting the batch" is identical. The timing and `fail(at)` differences are listed as deviations in the file header.
- **`cached_storage.rs`.** The table bounds (4096, 256, 256), the waits bookkeeping and the version check on reads in flight match upstream.
- **`forks.rs`.** Both error texts are identical. The page size of 256, the as-of and current passes and the copy sources also match.
- **Skips.** The changed files have no `// skip:` or `#[ignore]` markers.

AUDIT: clean
FINDINGS:
- none
