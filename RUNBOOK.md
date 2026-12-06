# Runbook

How the port of phases 0 to 5 (PLAN.md section 7) runs. David says "go" in the supervisor chat; the supervisor starts
coding agents on small tasks, four at a time, each in its own git worktree, until every task is done or blocked. He
says "stop" to pause it and "go" to continue. Nothing waits on David: what needs him goes into `PROGRESS.md`.

The port doesn't touch the agent app, `~/code/pi`, upstream's repository or GitHub. Only a sync task moves the upstream
pin ("After the port").

## Go and stop

The supervisor is the chat David says "go" in. At the first go it:

1. runs `template/bootstrap.sh`, which creates `~/code/pi-durable-rust` (local git repository on `main`) with the plan,
   the task list, a `flake.nix` dev shell, every crate scaffolded as stubs, and four slots in
   `~/code/pi-durable-rust-slots/slot-1` to `slot-4`;
2. adds the repository as a project with the UI command `add-project-from-folder ~/code/pi-durable-rust`, or asks chat
   459005 to add it if the command is missing;
3. runs `scripts/loop.js` with `MODE = "go"` ("The loop").

A later go is step 3 only. It continues from `tasks.toml`. "stop" runs the loop with `MODE = "stop"`: it cancels the
running agents and the supervisor's watches, and puts their tasks back to `todo` without counting an attempt. Their
branches `task/<id>` keep the work, and the next attempt continues them.

The supervisor never edits `~/code/pi`, even though it is the chat's project directory.

## Tasks

`tasks.toml` holds 117 tasks of about an hour each, generated once from upstream at the first pin `0b251093e` by
`generate-tasks.mjs` (kept in `tools/`). Every upstream file at the pin is in exactly one task or has a class and a
reason in `sync/paths.toml`. A task starts when its dependencies are done, highest `priority` first (the length of the
chain waiting on it). Each task names its upstream files, their Rust paths, its check command and notes;
`python3 scripts/tasks.py show <id>` prints them.

A task is done when `python3 scripts/check-task.py <id>` passes:

1. every Rust file of the task exists, is no longer the stub, and has no `todo!()`;
2. every upstream test case is a Rust test of the expected name (`--names` lists them, from `sync/cases.json`), or a
   skip or ignore with an allowed reason (PORTING.md, "Skips"), within the task's skip limit;
3. the workspace builds, and clippy is clean on the crate;
4. the check command passes and ran at least one test.

Every run prints PROGRESS first, passing or not: cases ported and passing per upstream test file, scenario checks
and differential tests next to main's numbers.

## Slots and landing

Four slots are fixed git worktrees of the repository, each with its own `target/`. The supervisor gives a task a free
slot; the agent runs `scripts/slot.sh <id>` there (branch `task/<id>`, continued if an earlier attempt left it),
commits wip often, runs check-task until it passes, and lands with `scripts/land.sh <id>`.

`land.sh` takes the land lock, squashes the branch into `port(<id>): <title>`, rebases it on `main`, runs the
workspace's build, clippy and tests plus check-task, records the score, and fast-forwards `main`. So `main` is always
green. A rebase conflict (exit 3) or a red workspace after the rebase (exit 4) goes back to the agent to fix; three
tries, then it reports failed.

Only the supervisor writes `tasks.toml`, `PROGRESS.md` and `.port/` in the main checkout, and nobody else writes there.
A stray file in the main checkout (an agent that used a relative path) would block every landing, so the loop moves
it into a named git stash and lists it in PROGRESS.md.

Tools come from the dev shell in `flake.nix`; commands start with `. scripts/dev-env.sh && `. A tool the port needs
goes into `flake.nix` when a task needs it.

## Agents

`tasks.py` writes each agent's prompt (`agent_prompt()`, the one place it is defined). The agent works only in its
slot, reads upstream only through `scripts/upstream.sh`, never asks anyone, and ends with a fixed summary: RESULT
(done, failed or deferred), LANDED, TESTS with the PROGRESS numbers, DEFERRED items for David, files changed outside
the task, and NOTES. Its time box is 150 minutes of work.

Outcomes:

- a `port(<id>):` commit on `main` means done, whatever the agent said;
- failed: retried once on the same branch with the first summary in the prompt, then `failed`;
- deferred: the task needs a decision or credentials from David; it and its dependents wait;
- requeued without counting an attempt: a stop, a usage limit on a tool call (NOTES says so), a dirty main checkout,
  or an agent that start_agent refused or that vanished.

An agent that waits on the model because of a usage limit stays working: the app retries it. The loop doesn't count
that time as work and never cancels or fails an agent for it. It cancels an agent that asks a question (the task is
retried with "never ask" in its notes) and one past 180 minutes of work.

## Score

Every landing appends a line to `.port/score.jsonl`: upstream cases passing out of 3,388, ported, skipped and ignored;
differential tests passing; and scenario checks matching TypeScript. The main target is the scenario count.

Task `scenarios-record` runs first, after the oracle: it records 30 to 40 whole conversations run on TypeScript
through the faux provider (requests, storage commits, database dump, events). The test target `pi_durable_scenarios`
checks each against Rust: fixture, provider, storage and harness. A check that can't run yet or differs is reported
and doesn't fail the target, so `main` stays green; task checks require their kind with `PI_SCENARIOS_REQUIRE`. Once a
check matches, `score.py protect` lists it in `fixtures/scenarios/protected.txt`, and the target fails if it stops
matching. The score can drop only when a landing deletes or newly ignores a test, and PROGRESS.md names that landing.

PROGRESS.md shows the current score, a trend per day, the counts per crate, and a stall: the score flat over 3
landings that port tests, or no landing for 2 hours while agents work. A stall is only reported.

## Audits

61 tasks have `audit = true` (the longest dependency chains, storage, the Harness tests, the differential and
scenario tests). After one lands, a read-only auditor compares it with upstream: assertions kept at the same strength,
error texts and stored JSON identical, skip reasons true. At most 2 run at once, beside the slots. Findings become a fix
task `fix-<id>-<n>` with the highest priority; `[other]` findings go to PROGRESS.md for David.

## The loop

The supervisor runs `scripts/loop.js` with codemode:

```js
// @options: {"timeout_ms": 3600000, "max_output_tokens": 4000}
const r = await tools.bash({ command: "cat ~/code/pi-durable-rust/scripts/loop.js" });
const src = typeof r === "string" ? r : r.output;
return await new (async () => {}).constructor("tools", "MODE", src)(tools, "loop");
```

The script calls `scripts/tasks.py step` in rounds. Each round reads the previous round's tool results, decides,
updates `tasks.toml`, `.port/` and PROGRESS.md, and names the next tool calls: get_agent and read_conversation for the
running agents, cancel_agent, start_agent with the project's id, create_watch and cancel_watch. The script makes the
calls and runs the next round, then returns RUNNING, STOPPED or an error.

At go, the loop creates three repeating watches that wake the supervisor with "Run the port loop": `pi-port: agent
finished` (an agent in the project ended), `pi-port: agent asks` (one waits on a question), and `pi-port: check`
(every 30 minutes, for time boxes and stray files). On every wake the supervisor runs the loop with `MODE = "loop"`
and ends its turn. When no task can start and nothing runs, the loop cancels its watches and says so.

If the loop fails (STEP ERROR, a tool that behaves differently than expected), the supervisor fixes the script, commits
the fix, and runs the loop again. No state is lost: everything is in `tasks.toml` and `.port/`.

## Nothing waits on David

Agents and the supervisor never ask. These go into PROGRESS.md under "For David":

- upstreaming the app's patch;
- tests that need API keys or subscription tokens, ported as `#[ignore = "credentials: <VAR>"]`, and live smoke tests,
  real logins and the app's real MCP servers;
- stored data Rust can't write identically: the test is ignored as deferred, and the format never changes to make a
  test pass;
- upstream files a task needs that no task ports: the agent writes the minimum with a comment naming the source;
- deferred and failed tasks with what they block, `[other]` audit findings, and stashed stray files.

To retry a failed task, set its `status` to `todo` and `attempts` to 0 in `tasks.toml`.

## Guardrails

For the supervisor and every agent, repeated in AGENTS.md and every prompt:

- Read `~/code/pi` only with git; never edit, check out or build in it. The oracle builds from `git archive` output in
  `.cache/`.
- Never change the agent app. Read the app database only through `sqlite3 "file:<path>?mode=ro" ".backup <dest>"`.
- Never open a window, an app, a browser or a URL with the system handler.
- Never read credentials, push, add a remote, or create a GitHub repository. The one exception is the supervisor's
  `scripts/tasks.py`, which pushes `main` to origin (below).

## After the port

When every task is done or deferred, `cargo test --workspace` passes and `scripts/golden-read.sh` passes against a
fresh copy of the app database, PROGRESS.md says the port is done.

The port follows the upstream release the agent app runs, not upstream's main (docs/decisions-for-david.md, D2). The
pin is the `[pin]` of `sync/state.toml`, which every script and `crates/pi-oracle` read; `[crates]` gives the commit
each crate follows, the pin for every crate. It moves only when the app moves to a new release, in one sync task per
release: task sync-v1-8-0 moved it from `0b251093e` (main of 2026-12-01) to v1.8.0 (`867444aa6`). `tasks.toml`'s
`pin` line is the supervisor's copy, which it updates after the sync lands, and `scripts/tasks.py` preflight checks
that the two agree. Nothing in the repository is tagged; David tags.

The agent app depends on the port as a git dependency on https://github.com/davidpdrsn/pi-durable-rust, pinned by
rev (David, 2026-12-05). After each of its commits on `main`, `scripts/tasks.py` pushes `main` to origin as a plain
fast-forward push: never a force push, never rewritten history. A failed push is logged as `push-failed` in
`.port/log.jsonl` and retried at the next commit. The app's builders never patch the port; a gap or bug they hit
comes in as a task.

A sync to a new release, as one landing:

1. `git -C ~/code/pi diff <pin> <release> -- packages` (read only), each changed and new file checked against
   `sync/paths.toml`: a new file gets a `[[file]]` row or a `[[rule]]` with a class and reason, a changed declaration
   copied into a Rust file of another task (the rows with `functions`) is ported there.
2. Move `sync/state.toml` and the `pin` of `sync/paths.toml` to the release, build the oracle there (step 4), and
   write `sync/cases.json` again from the release's test files with `node scripts/sync-cases.mjs` (the case
   extractor of `tools/generate-tasks.mjs`); `python3 scripts/case-map.py --write` then updates
   `sync/case-map.toml`.
3. Port every in-scope change, source and tests, and set the header line of each Rust file it ports to the release's
   commit (PORTING.md, "Files"). Refresh `crates/pi-ai/data/` from the new build (its SOURCE.md) and check the wasm
   files' sha256 against the build's `node_modules`.
4. Build the oracle at the release (`scripts/oracle-build.sh`, `--unpatched`, and `--series patches/series-all`),
   record every scenario again (`scripts/record-scenarios.sh`) and name each expected file that changed.
5. Carry the app's patch (`patches/README.md`, "Sync"): `scripts/patches.sh check` and `check-orders` at the new pin,
   `scripts/patches.sh compare-app` against the app's patch of the release, and `sync/checklist.md`.
6. Run `scripts/golden-read.sh`.

`scripts/oracle-build.sh --unpatched` builds upstream alone, to check the port against upstream as it is.

## Estimate

A simulation of the task graph (`node generate-tasks.mjs --simulate`) gives 185 agent-hours, done after 53 hours of
running time at 4 slots (67 at 3, 45 at 5). The critical path is 17 tasks, about 26 hours even with unlimited slots.
Audits add 20 to 60 agent-hours beside the slots, plus their fix tasks. Usage limits stretch the running time.
