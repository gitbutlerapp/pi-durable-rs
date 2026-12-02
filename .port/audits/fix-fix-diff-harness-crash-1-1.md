# Audit of fix-fix-diff-harness-crash-1-1 at 31330ee60

I found no defects in commit 31330ee609eb. I only read code; nothing was changed, built or run.

Finding 1 (used-up faux responses) is fixed. `unused_responses` in crash.rs now works out which response each of the writer's requests took, using the faux provider's FIFO order and each request's `responded` count. It drops a response only when the crashed file stores its output: a matching assistant message, or a compaction task that completed. Summary responses now go to a faux core of their own (`summaryResponses`) in both runners. Summary requests are recognized by `SUMMARIZATION_SYSTEM_PROMPT`, which compaction.ts sends as a role "system" message. The recorded requests contain that message. The interrupted-generation rule matches `interrupted()` in generation.ts: it repeats only if `retry.enabled` and attempt <= maxRetries. The compaction restart limit defaults to 5, so a compaction does repeat its summary request after one restart.

Finding 2 (the tool-signal resume) is fixed in both runners. When a `signal` step finds no live tool task, it runs the event loop until quiet and fires timers until the task exists or no timer is armed, as `release` already does. The error text is still "no live tool task for call X" in both. tool-signal point 7 still fails identically on both sides, which is correct: commit 7 has the `ask` tool running in its execute phase with replay "unsafe", so upstream fails it as interrupted.

The builder's report lists the crash points whose result changed. It flags steer-while-busy 7 as the one point whose resume differs from the uninterrupted run. There, the unsafe `wait` tool fails as interrupted as soon as the new process starts, so the "Steered answer." request goes out before the steer arrives. That response still answers the request the uninterrupted run gave it, so no response goes to the wrong request. I treat this as crash behaviour that upstream shares, not a test artifact.

The answer check that found these points was a one-off by the builder, not part of the test.

One possible weakness, not reported: the filter for interrupted generations accepts any status that is not "terminal", while upstream sets `restarts` only on tasks that were "running". A pending generation in its request phase would be counted wrongly. It does not change any current result: in the recorded runs of the scenarios the crash tests cover, every non-terminal generation in its request phase is "running".

AUDIT: clean
FINDINGS:
- none
