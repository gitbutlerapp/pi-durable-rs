# Checklist for the next upstream sync

Things each sync to the app's next release must look at, beside porting the diff. Each item says where it came from
and when it is done. The port follows the release the agent app runs (docs/decisions-for-david.md, D2): the first
sync, sync-v1-8-0, moved the pin from `0b251093e` (main of 2026-12-01) to v1.8.0 (`867444aa6`). Nothing is tagged
here; David tags and pushes.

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

At v1.8.0 (sync-v1-8-0) these three stay open: `packages/durable/src` is the same at v1.8.0 as at `0b251093e`, so
upstream added none of them, and only patches 02 and 04 of `patches/ts/` carry them.

## The app's patch

The port follows the app's patch of pi-durable as six TypeScript patches in `patches/ts/`, applied to the pin in the
order of `patches/series` (`patches/README.md`). They are against the pin's sources, so the first sync moves them.

- [x] Before porting the diff, run `scripts/patches.sh check` at the new pin. For each patch, decide by its section of
  `patches/README.md`: upstream took it (drop it from `patches/series` and `patches/ts/`, set its patched rows in
  `sync/case-map.toml` back to passing, and remove their `// patched:` lines and its `patches/cases.toml` entries), it
  no longer applies (rebase it on the new upstream in TypeScript, update its section and `patches/cases.toml` from
  upstream's tests on the patched build), or it applies as it is. Then rebuild the oracle and re-record the
  scenarios a patch of the series changes. Done when `scripts/patches.sh check-orders` passes at the new pin and
  every patch has a line in its README section saying which of the three it was.
  - v1.8.0 (sync-v1-8-0): every patch applies as it is. `packages/durable/src` did not change between `0b251093e`
    and v1.8.0, so upstream took none of them, and `check` (39 orders) and `check-orders` (711 orders) pass with no
    failure. The oracle was rebuilt at v1.8.0 (`--unpatched`, the series of main, `--series patches/series-all`), and
    all 48 scenarios recorded again give the same expected files. Of the test files whose cases a patch changes,
    none changed at v1.8.0, and `codemode.test.ts` and `harness-sleep.test.ts`, which did, pass unpatched and with
    every patch, so `patches/cases.toml` stays.
- [x] Compare the patches with the app's patch of the version the app then runs
  (`~/code/agent/server/patches/pi-durable.patch`, read only): `scripts/patches.sh compare-app` prints the lines that
  differ. The app rebases its patch on each pi-durable release, so a hunk it dropped or added is a change to port.
  - v1.8.0 (sync-v1-8-0): against the app's patch of 2026-12-03, regenerated on 1.8.0, `compare-app` prints only the
    two kinds of difference `patches/README.md` ("What the patches reproduce") expects: tsc's line breaks in the
    compaction entry's `data:`, `#sleepsOnSignals()` and `conversationStreamOptions()`, and change 2's typed hook
    calls (`generationHooks(runtime)`, the early return in `noteAfterSummary()`). The app added and dropped no hunk.
