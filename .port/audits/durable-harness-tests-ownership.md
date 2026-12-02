# Audit of durable-harness-tests-ownership at 2c747faa1

AUDIT: findings
FINDINGS:
- [weakened-assertion] crates/pi-durable/tests/upstream/harness_submit_in_commit.rs:163: upstream asserts `(await harness.snapshot(LiveDoc, id))?.run` is `toBeUndefined()`, which fails if `run` is stored as `null`; `run_of` drops a `null` run (`.filter(|run| !run.is_null())`), so every `assert_eq!(run_of(..), None)` in the file also passes when `pi.live` holds `"run": null`. That would hide a stored-JSON difference from upstream, since upstream deletes the member.
- [weakened-assertion] crates/pi-durable/tests/upstream/harness_ownership.rs:858: upstream awaits `harness.abortTask(tree.owner)` in "marks work admitted after reopen below a cancelled owner whose edge was not loaded" and in "applies marks found through an edge loaded after reopen once a failed cascade commit is reopened", and the test fails if it rejects; `abort_then_close` discards the result with `let _ = aborting.await`, so it never checks that the abort resolved to `marked` or that it rejected only for the reason the comment gives (the close ending the run invocation's wait).
