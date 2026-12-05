# Audit of d1-final-check at 578e6a12d

I found no real differences in d1-final-check (578e6a12). I checked its claims against files on disk and git history, using only reads: no builds, no test runs, nothing written.

- **Series and commits.** `patches/series` lists all six patches in the same order as `series-all`, and `scripts/oracle-cache.sh` gives both the same key, `867444aa6…-patched-28aa4d4ea652`. Each d1-patch commit added one line to the series, and the last one was `5924adfd`. All commits listed in README and D1 are on main: `d27c71f3`, `5924adfd`, `ba52a84f`, `b1fcf437`, `77a931eb`, `ffc152c5`, `d1148f55` and `d17adb45`.
- **711 orders.** The patches' `Needs:` rule (02 needs 04 and 06) allows 326 orders without 02 and 386 with it. That is 712, or 711 without the empty set, which matches the evidence.
- **App dist against the unpatched build.** `diff -rq` between `~/code/agent/server/node_modules/@earendil-works/pi-durable/dist` and the unpatched build's dist shows exactly the 11 files the app's patch touches: 7 `.js` and 4 `.d.ts`. The app's patch reverse-applies cleanly in a dry run, so the unpatched build is the published 1.8.0 dist with the patch on top.
- **App dist against the all-patches build.** 27 files differ: 20 `.map` files, the 4 listed `.d.ts` files, and `compaction.js`, `generation.js` and `scheduler.js`. In those three `.js` files the differences are only the formatting, `generationHooks`, `noteAfterSummary` early-return and `#sleepsOnSignals` lines that README lists. No other `.js` file differs.
- **startedAt.** The recorded `commits.jsonl` of `compaction-threshold` and `compaction-then-turn` holds the summarize checkpoint with `"startedAt":1767225600000`. Both the scenarios and `crash.rs` compare every commit line through `pi_js::stringify`, so they compare it byte for byte. Neither `tests/diff` nor `tests/compat` has an `#[ignore]`.
- **Wake steps.** All five replacements in `evidence/d1-idle-scopes-wake.py` match text in upstream's `harness-idle-scopes.test.ts`, and each must match once, so the script would stop on a mismatch. Its `DeadlineParker` and steps mirror the Rust test: 0/0, then 1/166, 2/332 and 3/498.
- **Patched rows and golden-write.** `sync/case-map.toml` has 78 patched rows covering 71 distinct cases, as D1 says. `AGENT_FIELDS_AFTER_PIN` was emptied in `b1fcf437`.

Some claims I could not re-check:
- **Database numbers.** The copy the builder used, `.cache/d1-final-check-agent-copy.sqlite`, has been deleted. Read-only queries on the earlier copy from 12:19 give numbers that fit the 14:50 claims: 494 of 501 compaction entries have `durationMs`, all 510 compaction tasks are terminal with no checkpoint, and 706 of 11,890 `pi.agent` revisions have `cacheRetention`.
- **Results from runs.** No logs are left of the check-task run, the scenario re-recording or the golden read itself, so I took the evidence file's word for those.

AUDIT: clean
FINDINGS:
- none
