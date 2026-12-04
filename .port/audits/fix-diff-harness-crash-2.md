# Audit of fix-diff-harness-crash-2 at a9dee9a8c

I audited only the flake 1 fix in a9dee9a8, `enter_step` and `current_step` in crates/pi-durable/tests/scenarios/stage_harness.rs, as the supervisor asked. I compared it with `runSteps`, `runStep`, `settle`, `Gates` and `recordingStorage` in oracle/run-scenario.mjs. I left flake 2 alone, as the supervisor said.

**When TypeScript moves to the next step.**
- **Release.** `runStep` calls `gates.release(name)` without waiting, so `currentStep = index + 1` is set one microtask later. The work the gate held starts in that same microtask round. It then needs many more microtasks before `recordingStorage` runs its crash check, which comes after `await target.commit(...)`. So a crash inside the released work names `index + 1`. Rust now sets `index + 1` before `gates.release` runs. The mutex write happens before `caller` hands the release to the core, so it holds in both runtime modes.
- **Respond and resume.** Both are synchronous calls in TypeScript. `current_step` makes them count as the next step that waits, and every other step type waits at least one `setImmediate` turn in `settle` or `turn()`.
- **Last step.** If the step after a release, respond or resume is the last one or there is none, `current_step` returns the last index, or the `index < len` guard leaves the step as it is. That equals TypeScript's `currentStep`, which stays at the last index during the final `waitForIdle`.
- **Crash before the gate opens.** A crash while the release step is still waiting for idle or firing timers still names the release step in both. Rust calls `enter_step(index + 1)` only after `run_until_idle` returns with nothing in flight, so no other commit can fall between it and the gate opening.
- **One limit.** The "more than the microtasks between two steps" argument could fail only for a long run of `respond` or `resume` steps right after a release. No scenario has one: the only scenarios with `release` are nested-tools-park, parallel-tools and compaction-threshold, and none of them has respond or resume steps.

**Can it hide a real difference?** No. The change touches only the `step` field of stopped.json. crates/pi-durable/tests/diff/crash.rs is unchanged by the commit. `run_difference` still compares the whole stopped.json byte for byte, then events, requests, commits and the dump. A Rust commit that happened before the gate opened would still show up in commits, events and the dump.

The commit adds no skips or ignores and changes no assertions or source error texts.

AUDIT: clean
FINDINGS:
- none
