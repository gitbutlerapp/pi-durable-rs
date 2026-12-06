# pi-durable-rust

The Rust port of pi-durable and the parts of pi it depends on, following upstream pi (`~/code/pi`) file by file.
PLAN.md says what is ported and why, RUNBOOK.md how the port runs, PORTING.md how to write the code.

## Version control

This repository uses plain git, not GitButler. Do not run `but` here, even if your global instructions say so.

- `main` is always green: every commit on it passed the whole workspace's build, clippy and tests. Only
  `scripts/land.sh` (from a slot) and `scripts/tasks.py` (the supervisor's files) write to `main`.
- Each task is worked on in a slot (`~/code/pi-durable-rust-slots/slot-K`, a git worktree) on branch `task/<id>`.
- Never push, add a remote, or create a GitHub repository. Only the supervisor's `scripts/tasks.py` pushes `main`
  to origin, fast-forward only, after each landing.
- Never rewrite `main`'s history, and never delete a `task/*` branch: it may hold a failed attempt's work.

## Where things are

| Path | What |
| --- | --- |
| `crates/<crate>/src/` | Ported source, one Rust file per upstream file (PORTING.md, "Files") |
| `crates/<crate>/tests/upstream/` | Ported upstream tests, one module per upstream test file |
| `crates/<crate>/tests/diff/`, `crates/pi-durable/tests/compat/` | Differential and storage compatibility tests |
| `crates/pi-js` | JSON text and UTF-16 lengths as JavaScript computes them |
| `crates/pi-oracle`, `oracle/` | Runs upstream TypeScript at the pin for differential tests (dev only) |
| `tasks.toml` | The task list with status per task; only the supervisor changes it, through `scripts/tasks.py` |
| `sync/paths.toml` | Every upstream file mapped to a Rust path and task, or a class with a reason |
| `sync/state.toml` | The upstream commit each crate follows; fixed at the pin until the upstream sync starts |
| `PROGRESS.md`, `.port/` | The progress report, the supervisor's event log, the score per landing, audit reports |
| `fixtures/scenarios/` | Scenario files, TypeScript's recorded runs (`expected/`), and `protected.txt`. Never edit an expected file to match Rust |
| `.cache/` | Upstream builds for the oracle, a copy of the app database (gitignored) |
| `evidence/` | The measurements PLAN.md cites |
| `flake.nix`, `flake.lock`, `scripts/dev-env.sh` | The dev shell with every tool the port uses, and the script that enters it |
| `sync/cases.json` | Every upstream test case at the pin with its describe scope; check-task reads it |
| `tools/generate-tasks.mjs` | Generated `tasks.toml`, `sync/paths.toml` and `sync/cases.json` before the port; not run during it |

## Commands

Rust, Node, Python, SQLite and git come from the dev shell in `flake.nix`. Start every shell command that runs one of
them with `. scripts/dev-env.sh && ` (it takes milliseconds); `check-task.py` and `land.sh` do it themselves. Never
install a tool any other way; a tool the port needs goes into `flake.nix`.

- `python3 scripts/check-task.py <id>`: the definition of done for a task. It prints PROGRESS first, passing or not:
  cases ported and passing per upstream test file, scenario checks matching TypeScript, differential tests. With
  `--names`, the Rust test path it expects for every upstream case.
- `cargo test -p pi-durable --test pi_durable_scenarios`: the end-to-end scenarios against TypeScript's recorded runs
  (RUNBOOK.md, "Score"). Checks listed in `fixtures/scenarios/protected.txt` must keep matching.
- `scripts/land.sh <id>`: land a task from its slot.
- `python3 scripts/tasks.py show <id>`: a task's files, check command and notes. The other `tasks.py` commands are for
  the supervisor and David (RUNBOOK.md).
- `scripts/upstream.sh show|ls|grep|log`: read upstream at the pin.
- `cargo test --workspace`: everything that runs offline.
- `scripts/oracle-build.sh` (written by task setup-oracle): build upstream at the pin into `.cache/upstream/`.
  Idempotent.
- `scripts/golden-read.sh` (task compat-golden-read): compare Rust and TypeScript reads of a copy of the app
  database. Slow, not part of landing.
- `scripts/deep-diff.sh` (task diff-schema): the differential tests with 100,000 cases each.

## Guardrails

These hold for every agent and the supervisor, always.

- Never edit, check out, build in or delete anything in `~/code/pi`. Read it only with `git show`, `git ls-tree`,
  `git log`, `git grep` and `git archive` (into `.cache/`), as `scripts/upstream.sh` and `scripts/oracle-build.sh` do.
- Never change the agent app: not `~/code/agent`, not `~/Library/Application Support/Agent`. The app database is read
  only through a copy made with
  `sqlite3 "file:<path>?mode=ro" ".backup <dest under .cache/>"`, which `scripts/golden-read.sh` does. Never open the
  original any other way.
- Never open a window, an app, a browser or a URL with the system handler (`open`, `xdg-open`, `osascript`). OAuth code
  takes a callback for the authorization URL; tests pass a fake.
- Never read credentials: not `~/.pi`, not the app's accounts, not keychains, not tokens in the environment. Tests
  that need them are ignored (PORTING.md, "Skips").
- Never ask David anything. Decide by PLAN.md, RUNBOOK.md and PORTING.md, take the option closest to
  upstream, and write down what needs him (RUNBOOK.md, "Nothing waits on David").
- Network in tests: localhost only. The oracle build fetches npm packages and public model catalogs once.
- Work only in your slot, with absolute paths. A file written in the main checkout blocks every landing; the
  supervisor moves such files into a git stash.
- If a tool call fails with a usage or rate limit, commit your work as wip and stop with `RESULT: failed` and
  `NOTES: usage limit`. When the model itself is limited, the app waits and retries; carry on.

## Writing

Code comments, commit messages and reports: plain words, sentence case, no em dashes, no filler. Say what the code
does and why, with names and numbers.
