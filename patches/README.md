# The app's patch of pi-durable

The agent app runs pi-durable with a patch of its own, `~/code/agent/server/patches/pi-durable.patch` (PLAN.md, "The
app's patch"). It patches the published dist of 1.8.0, so it can't be applied to the pin's TypeScript sources. This
directory holds the same six changes as TypeScript patches against the pin's `packages/durable/src`, one per change, so
the oracle can run the TypeScript the app runs and the Rust port can follow it change by change.

| Path | What |
| --- | --- |
| `ts/0N-<name>.patch` | One change, against `packages/durable/src` at the pin, with `-p1` paths from the repository root. Its header says which patches it needs (`Needs:`) |
| `series` | The patches the oracle applies, in this order. Each d1-patch-N added its patch in the same commit as its Rust change; since d1-patch-2 (`5924adfd`) it holds all six, in the order of `series-all` |
| `series-all` | Every patch, in an order they apply in, for checks and for the build with every change |
| `cases.toml` | The upstream test cases whose expectation each patch changes (PORTING.md, "Patched cases") |

`scripts/oracle-build.sh` builds the pin with the patches of `series` into `.cache/upstream/<pin>-patched-<hash>/`
(`scripts/oracle-cache.sh` computes the key, and `crates/pi-oracle` computes the same one), or into
`.cache/upstream/<pin>/` while the series is empty. `--unpatched` builds the pin alone, `--series patches/series-all`
builds every change. `scripts/record-scenarios.sh` and `scripts/golden-read.sh` use the same build.
`scripts/patches.sh check` checks that every patch applies, alone with what it needs and in every combination.

## Order

Patches 01, 03, 04, 05 and 06 each apply to the pin alone and in any combination and order. Patch 02 needs 04 and 06:
its summary request uses `conversationStreamOptions()` from 04 and `hooks.each(name, invoke, task)` and the
`beforeRequest` request's `model` and `streamOptions` from 06. So 02 applies after 04 and 06, and d1-patch-2 waits for
d1-patch-4 and d1-patch-6. No other task waits for another. `scripts/patches.sh check-orders` applies every order of
every subset in which 02 comes after 04 and 06 (711 orders, about ten minutes). Every patch applies with `patch -F0`,
without fuzz.

## What the patches reproduce

With every patch applied, the build's dist differs from the pin's dist in the same lines as the app's patch, apart
from formatting (`scripts/patches.sh compare-app`, after `scripts/oracle-build.sh --series patches/series-all`). The
remaining differences are of two kinds:

- Line breaks and indentation: the app's patch was written by hand in the dist, the patches here are TypeScript that
  tsc prints in its own layout, such as the `data:` object of the compaction entry and the `if` of
  `#sleepsOnSignals()`.
- Change 2 types its hook calls. The app's dist calls `runtime.hooks.each(...)` on any task's runtime. In TypeScript
  `runtime.hooks` of a compaction is a `HookRunner<CompactionHooks>`, so `modelRequest()` and `providerPayload()` call
  it through `generationHooks(runtime)`, a cast that compiles to returning `runtime.hooks`. `noteAfterSummary()`
  returns early instead of reading the entry under a condition. Both behave the same.

The app's patch changes only `.js` files and 4 of the `.d.ts` files, and no source maps. So the dist the app runs,
1.8.0's dist with the app's patch applied by its postinstall command (`server/package.json`), also differs from the
all-patches build in the types of 4 more `.d.ts` files, which the TypeScript patches change and the app's patch leaves
as they are: `codemode/describe.d.ts` (`codemodeSection()` takes `offered`), `harness/generation.d.ts`
(`conversationStreamOptions()` and `modelRequest()` are exported), `harness/prompt.d.ts` (the doc comment of
`planSystemEntries()`) and `harness/scheduler.d.ts` (`idleState` has `contextBytes`), and in the 20 `.map` files of
the patched modules. None of these runs.

d1-final-check checked this on 2026-12-05: `scripts/patches.sh check-orders` passed (711 orders), `compare-app`
printed only the differences above, and the app's patch applied with the app's postinstall command to a copy of the
oracle's unpatched build gives a dist that equals `~/code/agent/server/node_modules/@earendil-works/pi-durable/dist`
byte for byte and differs from the all-patches build only as listed here.

The app runs pi-durable 1.8.0 with the patch, and the pin is v1.8.0 (`867444aa6`) since sync-v1-8-0. The patches were
written against `0b251093e`, whose `packages/durable/src` is the same as v1.8.0's, so they apply to v1.8.0 unchanged.

## 1. codemode-section

- What: the `codemode` section lists only the tools a script can call that the model is not offered directly, and its
  intro tells the model that every tool it is offered can also be called from a script. The tool's description says
  the section lists the tools "that you are not offered directly".
- Default or setting: changes the default. Every conversation with code mode gets the new section text and tool list.
- Upstream files: `packages/durable/src/codemode/codemode.ts`, `packages/durable/src/codemode/describe.ts`.
- Rust files: `crates/pi-durable/src/codemode/codemode.rs`, `crates/pi-durable/src/codemode/describe.rs`.
- TypeScript patch: `ts/01-codemode-section.patch`. Needs none.
- Rust commit: `d27c71f3` (d1-patch-1).
- Sync to v1.8.0 (sync-v1-8-0): applies as it is. Upstream did not take it: `packages/durable/src` did not change
  between `0b251093e` and v1.8.0.
- What differs from Rust once it is in the series:
  - Upstream cases, 5 in `packages/durable/test/codemode-describe.test.ts` ("code mode description and section"),
    lines 62, 80, 86, 97 and 109: they assert the old intro and the full tool list.
  - Differential tests, `pi_durable_diff`: `crash::codemode_script`, `crash::codemode_journal`,
    `codemode_journal::one_call_script_resumes_in_rust_after_every_commit` and
    `codemode_journal::journaled_script_resumes_in_rust_after_every_commit`: the stored `pi.system` entry holds the
    section text.
  - Scenarios: `codemode-crash-replay`, `codemode-journal`, `codemode-script` and `mcp-codemode`, all three checks of
    each. They are protected, so d1-patch-1 records them again with the patched build
    (`scripts/record-scenarios.sh <name>`).
  - The app's own test of the change, from `server/test/toolDeclarations.ts` in the agent app, is
    `codemode_describe::app_codemode_section` in `pi_durable_upstream`.

## 2. compaction-continuation

- What: a compaction's summary request continues the conversation's own request instead of sending a transcript. It
  sends the conversation's messages through the generation's `beforeRequest` and `beforeProviderRequest` hooks, with
  the same tools, stream options and cache retention, then one last user message that asks for the summary, quotes
  the start of the kept messages (at most 500 characters) to mark where the range ends, and sets `toolChoice: "none"`.
  An `overflow` compaction keeps the transcript request, uncached, since the context doesn't fit again. The summary
  request's checkpoint records `startedAt`, and the `pi.compaction` entry records `durationMs` from selection to the
  summary. Two settings: `compaction.instructions` focuses every summary whose compaction gives no instructions of its
  own, such as a threshold compaction, and `compaction.summaryNote` returns text placed after every summary (the app
  says where the full history can be read).
- Default or setting: changes the default (the summary request, `startedAt`, `durationMs`) and adds two settings,
  `HarnessSettings.compaction.instructions` and `.summaryNote`, both unset by default. The app sets both
  (`~/code/agent/server/src/compaction.ts`). Rust keeps them unset by default; the app's values come from its config.
- Upstream files: `packages/durable/src/entries.ts`, `packages/durable/src/harness/compaction.ts`,
  `packages/durable/src/harness/generation.ts`, `packages/durable/src/harness/types.ts`.
- Rust files: `crates/pi-durable/src/entries.rs`, `crates/pi-durable/src/harness/compaction.rs`,
  `crates/pi-durable/src/harness/generation.rs`, `crates/pi-durable/src/harness/types.rs`.
- TypeScript patch: `ts/02-compaction-continuation.patch`. Needs `04-cache-retention.patch` and
  `06-hooks-each.patch`, so d1-patch-2 waits for d1-patch-4 and d1-patch-6.
- Rust commit: `5924adfd` (d1-patch-2).
- Sync to v1.8.0 (sync-v1-8-0): applies as it is. Upstream did not take it: `packages/durable/src` did not change
  between `0b251093e` and v1.8.0.
- What differs from Rust once it is in the series:
  - Upstream cases, 63 in `packages/durable/test/harness-compaction.test.ts`, listed in `cases.toml`: most assert the
    summary request's messages or options, or a checkpoint without `startedAt`; a computed title counts once.
  - Differential tests, `pi_durable_diff`: `crash::compaction_threshold` and `crash::compaction_then_turn`: the
    checkpoint has `startedAt`, and the request and entry differ.
  - Scenarios: `compaction-then-turn` and `compaction-threshold`, all three checks of each, protected; record them
    again with the patched build.
  - Compatibility: `sync/checklist.md` lists `durationMs` and `startedAt` as stored fields the pin lacks; this change
    adds them, so the golden write can stop leaving them out.

## 3. tool-state-changes

- What: tool planning in `planSystemEntries()` uses pi-ai's `getToolStateChanges()`: a `pi.system` entry adds,
  removes or replaces only the tools that changed, and never re-declares an unchanged tool to restore the desired
  order. The pin's `planTools()`, which removed and re-added every tool when the order differed, goes.
- Default or setting: changes the default.
- Upstream files: `packages/durable/src/harness/prompt.ts` (and `getToolStateChanges()` in
  `packages/ai/src/utils/transcript.ts`, which the pin has).
- Rust files: `crates/pi-durable/src/harness/prompt.rs` (and `get_tool_state_changes` in pi-ai's transcript module).
- TypeScript patch: `ts/03-tool-state-changes.patch`. Needs none.
- Rust commit: `ba52a84f` (d1-patch-3).
- Sync to v1.8.0 (sync-v1-8-0): applies as it is. Upstream did not take it: `packages/durable/src` did not change
  between `0b251093e` and v1.8.0.
- What differs from Rust once it is in the series:
  - Upstream cases, 1: `packages/durable/test/harness-prompt.test.ts` line 241, "tool loadout preparation > adds,
    removes, replaces changed declarations, and rewrites the order when needed".
  - No differential test, compatibility test or scenario differs.

## 4. cache-retention

- What: a conversation can set its own prompt cache retention: `AgentState.cacheRetention`, `AgentChange.cacheRetention`
  (`configure()` throws a `RangeError` unless it is `none`, `short`, `long` or `null`) and `Agent.cacheRetention`. It
  overrides the harness's `stream.cacheRetention` in the conversation's requests (`conversationStreamOptions()`) and in
  the stream options a compaction pins.
- Default or setting: a per-conversation setting, with no change while unset. The app sets it on every chat
  (`~/code/agent/server/src/chats.ts`).
- Upstream files: `packages/durable/src/harness/agent.ts`, `packages/durable/src/harness/compaction.ts`,
  `packages/durable/src/harness/generation.ts`, `packages/durable/src/harness/types.ts`.
- Rust files: `crates/pi-durable/src/harness/agent.rs`, `crates/pi-durable/src/harness/compaction.rs`,
  `crates/pi-durable/src/harness/generation.rs`, `crates/pi-durable/src/harness/types.rs`.
- TypeScript patch: `ts/04-cache-retention.patch`. Needs none.
- Rust commit: `b1fcf437` (d1-patch-4), with the audit's fixes in `77a931eb` (fix-d1-patch-4-1).
- Sync to v1.8.0 (sync-v1-8-0): applies as it is. Upstream did not take it: `packages/durable/src` did not change
  between `0b251093e` and v1.8.0.
- What differs from Rust once it is in the series: no upstream case, differential test or scenario. The golden write
  leaves `cacheRetention` out of `pi.agent` values (`sync/checklist.md`, `AGENT_FIELDS_AFTER_PIN` in
  `scripts/golden-write.py`); with this change Rust stores it, so d1-patch-4 removes it there.

## 5. context-retention

- What: the scheduler keeps the contexts of conversations within `contextRetentionBytes`, an estimate of their
  entries' JSON length (`jsonBytes()`, each entry measured once), dropping idle ones first and then active ones, least
  recently used first in each. It also drops the context of an inactive conversation at once when its foreground live
  work sleeps with no deadline, or on signals with a deadline past the retention time, since no run needs it soon.
  `idleState` reports `contextBytes`.
- Default or setting: adds the setting `HarnessSettings.contextRetentionBytes`, default `Infinity` (no byte limit);
  the app sets 128 MiB (`KEPT_CONTEXTS_BYTES` in `~/code/agent/server/src/agent.ts`). Rust's default stays `Infinity`,
  the app's value comes from its config. Dropping the context of a conversation sleeping on signals changes the
  default, and `Settings` gains the field, so the resolved settings change too.
- Upstream files: `packages/durable/src/harness/agent.ts`, `packages/durable/src/harness/scheduler.ts`,
  `packages/durable/src/harness/types.ts`.
- Rust files: `crates/pi-durable/src/harness/agent.rs`, `crates/pi-durable/src/harness/scheduler.rs`,
  `crates/pi-durable/src/harness/types.rs`.
- TypeScript patch: `ts/05-context-retention.patch`. Needs none.
- Rust commit: `ffc152c5` (d1-patch-5), with the audit's fixes in `d1148f55` (fix-d1-patch-5-1).
- Sync to v1.8.0 (sync-v1-8-0): applies as it is. Upstream did not take it: `packages/durable/src` did not change
  between `0b251093e` and v1.8.0.
- What differs from Rust once it is in the series:
  - Upstream cases, 2: `packages/durable/test/harness-generation.test.ts` line 555, "generation > resolves settings
    over the built-in defaults" (the resolved settings gain `contextRetentionBytes`), and
    `packages/durable/test/harness-idle-scopes.test.ts` line 269, "kept context ranges > count a conversation whose live
    work is all parked as inactive, and as busy once it runs again" (the parked conversation's context is dropped).
  - No differential test, compatibility test or scenario differs.

## 6. hooks-each

- What: `HookRunner.each(name, invoke, task?)` takes the name of another task whose hooks run instead of the current
  task's, and the `beforeRequest` hook's request carries the `model` and `streamOptions` it is sent with. The app's
  hooks read them (`~/code/agent/server/src/modelImages.ts`), and change 2 uses both.
- Default or setting: an addition to the API, with no change to default behaviour.
- Upstream files: `packages/durable/src/types.ts`, `packages/durable/src/harness/scheduler.ts`,
  `packages/durable/src/harness/generation.ts`, `packages/durable/src/harness/types.ts`.
- Rust files: `crates/pi-durable/src/types.rs`, `crates/pi-durable/src/harness/scheduler.rs`,
  `crates/pi-durable/src/harness/generation.rs`, `crates/pi-durable/src/harness/types.rs`.
- TypeScript patch: `ts/06-hooks-each.patch`. Needs none.
- Rust commit: `d17adb45` (d1-patch-6).
- Sync to v1.8.0 (sync-v1-8-0): applies as it is. Upstream did not take it: `packages/durable/src` did not change
  between `0b251093e` and v1.8.0.
- What differs from Rust once it is in the series: no upstream case, differential test or scenario.

## Porting a change (d1-patch-N)

1. Port the change to the Rust files of its section, following the TypeScript patch as PORTING.md says for upstream.
2. Add the patch to `series`, after the patches it needs and those already there.
3. Build the oracle: `scripts/oracle-build.sh` builds the slot's series under its own key.
4. Record the scenarios the section names again: `scripts/record-scenarios.sh <name> ...`, which runs the patched
   build. Never edit an expected file by hand.
5. Mark the section's upstream cases patched (PORTING.md, "Patched cases"): change each Rust test to assert what the
   patched TypeScript does, add its `// patched:` line, and set its row in `sync/case-map.toml` to `patched` with
   `patch` and `reason`. `crates/port-check` fails on a case of `cases.toml` for a patch of the series that is still
   passing.
6. Fill in the section's Rust commit after landing, in the next task that touches this file, or leave it to the
   supervisor.

## Finding the cases

`cases.toml` comes from upstream's own tests run on the patched TypeScript. To find them again, such as after a sync
moved a patch:

```sh
scripts/oracle-build.sh --unpatched
scripts/patches.sh vitest /tmp/unpatched.json --unpatched
printf '%s\n' 01-codemode-section.patch > /tmp/01.series
scripts/patches.sh vitest /tmp/01.json --series /tmp/01.series
# ... one report per patch, with the patches it needs, and one with only what 02 needs (04 and 06)
python3 scripts/patch-cases.py --unpatched /tmp/unpatched.json \
  --patch 01-codemode-section /tmp/unpatched.json /tmp/01.json \
  --patch 02-compaction-continuation /tmp/0406.json /tmp/040602.json  # and so on
```

A case belongs to a patch when one of its tests fails with the patch and passes without it. A case that fails at the
pin already, such as the two `setAuthorizer` tests on a Node without it, belongs to none. Tests with timeouts and
worker pools fail under load (20 of 2128 on 2026-12-04 while other builds ran), so run the reports on a quiet machine,
or limited to the test files whose cases change, and check each case the script finds against the patch's diff. The runs cover vitest's
default configuration; `npm test` also runs it with `PI_DURABLE_DOCUMENT_RETENTION_MS=0` and runs the store and
workers configurations, which these patches don't touch.

To find the differential tests and scenarios a patch changes, build the series with it (`scripts/oracle-build.sh
--series <file>`), run `PI_ORACLE_CACHE=<the build> cargo test -p pi-durable --test pi_durable_diff --test
pi_durable_compat`, and run each scenario with `node oracle/run-scenario.mjs <the build> <scenario> <dir>` against
its expected files.

## Sync

The upstream sync (RUNBOOK.md, "After the port", and `sync/checklist.md`) carries the patches to each new pin. For
each upstream commit it ports that touches a file a patch changes (the "Upstream files" of the sections above):

1. Port the upstream commit to Rust as usual.
2. Apply the patches to the new pin: `scripts/patches.sh check`.
   - A patch whose change upstream took, in full or in its own words, leaves `series`, `series-all`, `ts/` and
     `cases.toml`. Its patched rows go back to passing with upstream's expectation and lose their `// patched:` lines.
     Its section here says when it left and in which upstream commit.
   - A patch that no longer applies is rebased on the new upstream by hand, in TypeScript, keeping what the app's
     patch does; `patch -F0` must apply it. Then find its cases again ("Finding the cases") and update its section.
   - A patch that applies as it is stays; find its cases again when upstream changed the tests of its files.
3. Check that the Rust change still holds: rebuild the oracle (`scripts/oracle-build.sh`), record the scenarios a
   patch of the series changes again, and run the workspace's tests, which compare Rust with the patched TypeScript.
4. Run `scripts/patches.sh compare-app` against the app's patch of the version the app runs then: a hunk the app added
   or dropped is a change to port, as a new patch here or a change to one.
