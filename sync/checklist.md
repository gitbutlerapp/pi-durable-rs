# Checklist for the next upstream sync

Things the first sync after the pin (`0b251093e`) must look at, beside porting the diff. Each item says where it
came from and when it is done.

## Stored fields the pin's types do not hold

The agent app's database holds fields that its patch of pi-durable (PLAN.md section 1, "The app's patch") writes and
the pin does not know. Rust reads them and keeps them where upstream keeps unknown JSON, but its typed shapes drop
them, and the pin's code cannot write them, so the golden write (`scripts/golden-read.sh`, step 5) leaves them out.

- [ ] `cacheRetention` in `pi.agent` (`AgentState`, `AgentChange`, `applyChange()` in harness/agent.ts): the app's
  patch, item 4. In the app's copy of 2026-12-03, 611 stored `pi.agent` values have it, in 13 key layouts (the
  golden write's coverage lists them). When upstream (or the patch layer, PLAN.md section 1) adds it, port it in the place
  `applyChange()` sets it, remove it from `AGENT_FIELDS_AFTER_PIN` in `scripts/golden-write.py`, and check that
  the golden write's coverage lists no `pi.agent` layout as newer than the pin.
- [ ] `durationMs` in the data of `pi.compaction` entries (`CompactionEntry`, `CompactionData` in entries.rs): the
  app's patch, item 2. 396 stored entries have it, after `reason`. Entries are written once and the golden write
  appends them with their data as JSON, so it compares their bytes already; the typed `CompactionData` drops it.
  When upstream adds it, add it to `CompactionData` after `reason` and to the compaction task's entry.
- [ ] `startedAt` in `pi.compaction` task checkpoints: the app's patch, item 2. Port it with `durationMs`.
