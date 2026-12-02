# Audit of durable-session-transaction at 4347f45a8

I found no differences between crates/pi-durable/src/session/transaction.rs and upstream packages/durable/src/session/transaction.ts.

There is no upstream test file for this task (0 cases), so check 1 had nothing to compare. The Rust tests in the file are extras, and none of them passes for the wrong reason. There are no `// skip:` or `#[ignore]` markers, so check 3 had nothing to judge.

For check 2, every error message matches upstream byte for byte and keeps upstream's error class, including ReadAfterWrite. The stored JSON has upstream's key order, because Rust builds each object spread with `spread_keys` and serde_json has preserve_order on. That covers submission placement and settlement, task memo merging, the startedAt/endedAt stamps, task creation (TASK_KEY_ORDER) and entry records. Batch assembly runs its steps in upstream's order, and the held-commit and adoption code (holdable, adoptHeld, takeHeld, storeHeld, writeKeys, adopt, describe) matches upstream's logic. The only behaviour that differs is documented in the file header: an operation registers when it is first polled rather than when it is called, and settleSuccess returns a copy of the batch.

AUDIT: clean
FINDINGS:
- none
