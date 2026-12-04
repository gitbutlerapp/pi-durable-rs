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

## The app's patch

The port follows the app's patch of pi-durable as six TypeScript patches in `patches/ts/`, applied to the pin in the
order of `patches/series` (`patches/README.md`). They are against the pin's sources, so the first sync moves them.

- [ ] Before porting the diff, run `scripts/patches.sh check` at the new pin. For each patch, decide by its section of
  `patches/README.md`: upstream took it (drop it from `patches/series` and `patches/ts/`, set its patched rows in
  `sync/case-map.toml` back to passing, and remove their `// patched:` lines and its `patches/cases.toml` entries), it
  no longer applies (rebase it on the new upstream in TypeScript, update its section and `patches/cases.toml` from
  upstream's tests on the patched build), or it applies as it is. Then rebuild the oracle and re-record the
  scenarios a patch of the series changes. Done when `scripts/patches.sh check-orders` passes at the new pin and
  every patch has a line in its README section saying which of the three it was.
- [ ] Compare the patches with the app's patch of the version the app then runs
  (`~/code/agent/server/patches/pi-durable.patch`, read only): `scripts/patches.sh compare-app` prints the lines that
  differ. The app rebases its patch on each pi-durable release, so a hunk it dropped or added is a change to port.
