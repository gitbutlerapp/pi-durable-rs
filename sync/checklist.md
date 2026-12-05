# Checklist for the next upstream sync

Things each sync to the app's next release must look at, beside porting the diff. Each item says where it came from
and when it is done. The port follows the release the agent app runs (docs/decisions-for-david.md, D2): the first
sync, sync-v1-8-0, moved the pin from `0b251093e` (main of 2026-12-01) to v1.8.0 (`867444aa6`). Nothing is tagged
here; David tags and pushes.

## Stored fields the pin's types do not hold

The agent app's database holds fields that its patch of pi-durable (PLAN.md section 1, "The app's patch") writes and
the pin does not know. The port carries the patch (`patches/README.md`), so Rust now writes them as the app does, and
the golden write (`scripts/golden-read.sh`, step 5) leaves none of them out. Checked by d1-final-check on 2026-12-05
against a copy of the app's database taken that day (`golden-read: PASSED`, 15,112 rows the same bytes, 1,177 of 1,177
key layouts compared, no `left out` line).

- [x] `cacheRetention` in `pi.agent` (`AgentState`, `AgentChange`, `applyChange()` in harness/agent.ts): the app's
  patch, item 4, ported in `b1fcf437` (d1-patch-4), which emptied `AGENT_FIELDS_AFTER_PIN` in
  `scripts/golden-write.py`. In the copy of 2026-12-05, 708 of 11,945 stored `pi.agent` revisions have it; the golden
  write replays all 1,057 `pi.agent` lives, `cacheRetention` included, and its coverage lists no layout as newer than the pin.
- [x] `durationMs` in the data of `pi.compaction` entries (`CompactionEntry`, `CompactionData` in entries.rs): the
  app's patch, item 2, ported in `5924adfd` (d1-patch-2) as `CompactionData::duration_ms` after `reason`. 498 of the
  copy's 505 compaction entries have it; Rust reads all 505 into `CompactionData` and writes them back as stored, and
  the golden write appends 495 of them with the same bytes as TypeScript. The scenarios `compaction-threshold` and
  `compaction-then-turn` compare the entry the compaction task writes with the patched TypeScript's, `durationMs`
  included.
- [x] `startedAt` in `pi.compaction` task checkpoints: the app's patch, item 2, ported with `durationMs`. The app's
  database cannot prove it: a task's checkpoint is gone once it is terminal, and all 514 stored compaction tasks are.
  The scenarios `compaction-threshold` and `compaction-then-turn` compare the summarize checkpoint, `startedAt`
  included, byte for byte with the patched TypeScript's, as do the differential tests `crash::compaction_threshold`
  and `crash::compaction_then_turn`.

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
