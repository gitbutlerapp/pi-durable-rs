# Audit of durable-harness-tests-signals at ff0ea24d6

AUDIT: clean
FINDINGS:
- none

I compared all four test files with upstream case by case, and found no weakened, missing or wrongly skipped check.

- Every upstream case has a Rust test with the same inputs and assertions of the same strength. Error messages are compared in full, and so are outcomes, wakes and idle state. Partial matches stay partial and exact comparisons stay exact.
- One delivery is left out, at harness_signals.rs:437. Upstream also sends `{ text: "x", n: NaN }` through an open schema and expects `invalid`. The file header gives the reason, and it holds: `Harness::signal` takes a `serde_json::Value`, which cannot hold NaN. The other deliveries in that case are all checked.
- The source change makes `Tx::signal` in transaction.rs and types.rs run its read check (`ReadAfterWrite("Tx.signal()")`) and join the transaction when it is called, not when awaited. Upstream's `#read()` does the same before its first `await`, so deliveries started together in `join!` all count as reads. The change to harness_submit_in_commit.rs only adapts its wrapper to the new signature.
- The memo keys in the park-children tests are `pi.signal.pi.submission-settled/<key>`, as upstream writes them. Their order check is real because the workspace enables serde_json's `preserve_order`.
- None of the four files has a `// skip:` line or an `#[ignore]`.
