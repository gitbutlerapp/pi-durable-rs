#!/usr/bin/env python3
# The definition of done for one task, run in a slot: every file of the task is ported (no stub, no todo!), every
# upstream test case has a row in sync/case-map.toml naming its Rust test or skip line (crates/port-check checks the
# rows against the sources) and skips and ignores have allowed reasons, the workspace builds,
# clippy is clean on the crate, and the task's check command passes with at least one test run. It always prints how
# far the task is (PROGRESS), passing or not, then what is missing, and exits non-zero until it is done.
# Usage: check-task.py <task id> [--names] [--no-progress]
#   --names        print the Rust test path every upstream case must have, and nothing else
#   --no-progress  skip the scenario and differential runs (land.sh, which runs the whole workspace anyway)
import os
import sys

if "PI_PORT_DEV_ENV" not in os.environ:
    # cargo and this script's Python come from the flake's dev shell; re-run inside it before importing anything else.
    os.execvp("bash", ["bash", "-c", '. "$(dirname "$0")/dev-env.sh" && exec python3 "$0" "$@"', __file__, *sys.argv[1:]])

import json  # noqa: E402
import re  # noqa: E402
import subprocess  # noqa: E402
from pathlib import Path  # noqa: E402

import cases as C  # noqa: E402

ROOT = Path.cwd()
STUB_MARK = "replace this stub."
TODO_RE = re.compile(r"\b(todo|unimplemented)!\(")
# The skeleton task leaves todo!() in other tasks' harness files on purpose (tasks.toml notes).
TODO_ALLOWED = {"durable-harness-skeleton", "durable-harness-scheduler-1"}
# The task that completes the Harness checks that the skeleton's todo!() bodies are gone from every Harness file.
NO_TODO_UNDER = {"durable-harness-scheduler-2": ["crates/pi-durable/src/harness"]}


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if len(args) != 1:
        sys.exit("usage: check-task.py <task id> [--names] [--no-progress]")
    data = C.load_tasks(ROOT)
    task = next((t for t in data["task"] if t["id"] == args[0]), None)
    if task is None:
        sys.exit(f"no task {args[0]}")
    if "--names" in sys.argv:
        print_names(data, task)
        return
    problems = check_files(data, task)
    build = run("cargo build --workspace --all-targets --quiet")
    if build.returncode != 0:
        print(output_of(build)[-12000:])
        report(problems + ["the workspace does not build (output above); no progress numbers until it does"])
    check = run(task["check"])
    check_output = output_of(check)
    check, check_output = retry_watch_cases(check, check_output)
    files = test_file_status(data, task, check_output)
    print("PROGRESS")
    for f in files:
        s = f["status"]
        print(f"- {f['upstream']}: {s['ported']} of {s['cases']} cases ported, {f['passing']} passing, {s['skipped']} skipped, {s['ignored']} ignored" + (f", {s['patched']} patched" if s['patched'] else ""))
    if "--no-progress" not in sys.argv:
        print_wider_progress(task)
    for f in files:
        rust = f["rust"]
        problems += [f"{rust}: {p}" for p in f["status"]["problems"]]
        missing = f["status"]["missing"]
        if missing:
            problems.append(
                f"{rust}: {len(missing)} upstream cases have no row in sync/case-map.toml or an unmapped one; port each as the "
                "Rust test below (or skip it), then `python3 scripts/case-map.py --write` proposes its row:"
            )
            problems += [f"  {f['module']}::{shown} (upstream line {case['line']}: {case['title']!r})" for case, shown in missing[:15]]
            if len(missing) > 15:
                problems.append(f"  ... and {len(missing) - 15} more")
    clippy = run(f"cargo clippy -p {task['crate']} --all-targets --quiet -- -D warnings" if task["crate"] else "cargo clippy --workspace --all-targets --quiet -- -D warnings")
    if clippy.returncode != 0:
        problems.append("clippy failed:\n" + output_of(clippy)[-6000:])
    if check.returncode != 0:
        problems.append(f"the check command failed: {task['check']}\n" + check_output[-12000:])
    elif "cargo test" in task["check"] and sum(int(n) for n in re.findall(r"test result: \w+\. (\d+) passed", check_output)) == 0:
        problems.append(f"the check command ran no tests (filter matches nothing?): {task['check']}")
    report(problems)
    print(f"DONE: {task['id']}")


# The native env watch cases depend on macOS's fseventsd, which on this machine delivered events 1 to 9 s late or not
# at all while it was overloaded (2026-12-04, 07:01 to 08:41). As in land.sh, when they are the only failures they run
# again alone, up to 3 times, and the check passes once a run passes them all. The polling watch cases
# (nodeexecutionenv_conformance_with_polling_watches) stat every 100 ms, never use fseventsd, and are never retried.
# What the retry can hide: a Rust-only native watch failure that shows up only while the check runs the cases
# together with others and passes when the case reruns alone. It is accepted for now by David's rule of 2026-12-03,
# "if upstream fails in the same way then leave it", and the 2026-12-04 evidence: at 06:45 upstream's TypeScript suite
# failed the same cases on this machine while events came 1 to 9 s late. From 07:35 to 07:41 upstream failed 0 of 9
# runs and Rust 4 of 9, before fe8bfae2, and scripts/env-watch-compare.py never compared the two with FSEvents that
# late (evidence/env-watch-compare.txt). Whether to keep the retry is D16 in docs/decisions-for-david.md.
WATCH_CASE_RE = re.compile(r"^env_node_conformance::nodeexecutionenv_conformance::watch_")
WATCH_TARGET = "`-p pi-durable --test pi_durable_upstream`"


def retry_watch_cases(check, output):
    if check.returncode == 0:
        return check, output
    failed = sorted(set(re.findall(r"^---- (\S+) stdout ----$", output, re.M)))
    targets = set(re.findall(r"`-p [^`]*`", output))
    if not failed or targets != {WATCH_TARGET} or not all(WATCH_CASE_RE.match(name) for name in failed):
        return check, output
    for attempt in range(1, 4):
        print(f"watch cases failed; running them again alone ({attempt} of 3): {' '.join(failed)}", flush=True)
        again = run("cargo test -p pi-durable --test pi_durable_upstream -- --exact " + " ".join(failed))
        output += "\n" + output_of(again)
        if again.returncode == 0:
            return again, output
    return check, output


def run(command):
    # stderr into stdout, in order: cargo's "Running <target>" lines (stderr) must precede their tests' lines (stdout).
    return subprocess.run(command, shell=True, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def output_of(result):
    return result.stdout


def report(problems):
    if problems:
        print("NOT DONE\n" + "\n".join(f"- {p}" for p in problems))
        sys.exit(1)


def check_files(data, task):
    problems = []
    for path in task["rust_src"] + task["rust_tests"]:
        file = ROOT / path
        if not file.exists():
            problems.append(f"{path} is missing")
            continue
        text = file.read_text()
        if STUB_MARK in text:
            problems.append(f"{path} is still the stub")
        if not text.startswith("//! Port of "):
            problems.append(f"{path} lost its header line (//! Port of <upstream> at upstream <pin>...)")
        if task["id"] not in TODO_ALLOWED and TODO_RE.search(text):
            problems.append(f"{path} has todo!() or unimplemented!()")
    # A source file finished by a later task (the scheduler's second half) must have no todo!() left after it.
    for note in task["partial"]:
        upstream = note.split(":")[0]
        if "/src/" in upstream and upstream not in task["upstream_src"]:
            rust = rust_path(data, upstream)
            if TODO_RE.search((ROOT / rust).read_text()):
                problems.append(f"{rust} still has todo!() or unimplemented!()")
    for directory in NO_TODO_UNDER.get(task["id"], []):
        for file in sorted((ROOT / directory).rglob("*.rs")):
            if TODO_RE.search(file.read_text()):
                problems.append(f"{file.relative_to(ROOT)} still has todo!() (this task finishes the skeleton)")
    return problems


def test_files(data, task):
    # (upstream test file, Rust file, partial note) for each file this task must complete. A test file split over two
    # tasks is checked by the task that finishes it.
    continued = {
        p.split(":")[0] for t in data["task"] if t["id"] != task["id"] for p in t["partial"] if p.split(":")[0] not in t["upstream_tests"]
    }
    notes = {p.split(":")[0]: p.split(":", 1)[1].strip() for p in task["partial"]}
    out = [(u, r, notes.get(u)) for u, r in zip(task["upstream_tests"], task["rust_tests"]) if u.endswith(".test.ts") and u not in continued]
    out += [(u, rust_path(data, u), n) for u, n in notes.items() if u.endswith(".test.ts") and u not in task["upstream_tests"]]
    return out


def test_file_status(data, task, check_output):
    all_cases = C.load_cases(ROOT)
    rows = C.rows_by_file(ROOT)
    results = C.test_results(check_output)
    listed = {}
    out = []
    for upstream, rust, note in test_files(data, task):
        crate, target, module = C.target_of(rust)
        if target not in listed:
            listed[target] = set(listed_tests(crate, target))
        text = (ROOT / rust).read_text() if (ROOT / rust).exists() else ""
        status = C.file_status(upstream, all_cases[upstream], rows.get(upstream, []), text, note is not None, task["skip_limit"], listed[target])
        out.append({"upstream": upstream, "rust": rust, "module": module, "status": status, "passing": C.passing(status, results)})
    return out


def listed_tests(crate, target):
    # Every test of a target, ignored ones included.
    result = subprocess.run(
        f"cargo test -q -p {crate} --test {target} -- --list --format terse", shell=True, cwd=ROOT, capture_output=True, text=True
    )
    return [line[: -len(": test")] for line in result.stdout.splitlines() if line.endswith(": test")]


def print_wider_progress(task):
    # The scenario checks (every layer feeds them) and the differential tests of the task's crate, next to main's
    # last score, so the agent sees what its work moves.
    main_score = last_main_score()
    scenarios = run(f"cargo test -p pi-durable --test {C.SCENARIO_TARGET}")
    counts = C.scenario_counts(C.test_results(output_of(scenarios)))
    line = "- " + C.describe_scenarios(counts)
    if main_score:
        line += f" (main: {main_score['scenarios']['matching']}/{main_score['scenarios']['total']})"
    print(line)
    crates = {task["crate"]} if task["crate"] else set(re.findall(r"-p ([a-z-]+)", task["check"]))
    for crate in sorted(crates):
        for kind in ("diff", "compat"):
            target = f"{crate.replace('-', '_')}_{kind}"
            if f'name = "{target}"' not in (ROOT / "crates" / crate / "Cargo.toml").read_text():
                continue
            result = run(f"PROPTEST_CASES=256 cargo test -p {crate} --test {target}")
            ok, total = C.diff_counts(C.test_results(output_of(result))).get(target, [0, 0])
            print(f"- {target}: {ok} of {total} differential tests passing")


def last_main_score():
    common = Path(subprocess.run(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=ROOT, capture_output=True, text=True).stdout.strip())
    score = common.parent / ".port" / "score.jsonl"
    if not score.exists() or not score.read_text().strip():
        return None
    return json.loads(score.read_text().strip().splitlines()[-1])


def print_names(data, task):
    # The Rust test path each case should have, and its row in sync/case-map.toml.
    all_cases = C.load_cases(ROOT)
    rows = C.rows_by_file(ROOT)
    for upstream, rust, note in test_files(data, task):
        _, target, module = C.target_of(rust)
        by_key = {}
        for row in rows.get(upstream, []):
            by_key.setdefault(C.row_key(row), []).append(row)
        print(f"{upstream} -> {rust} (test target {target}){' partial: ' + note if note else ''}")
        for case, shown, _ in C.expected(all_cases[upstream]):
            case_rows = by_key.get(C.case_key(upstream, case), [])
            state = C.case_state(case_rows) if case_rows else "no row"
            if C.computed(case):
                # One source line, several cases: one Rust test each, named for its input, one row each.
                scope = shown.rsplit("::", 1)[0] + "::" if "::" in shown else ""
                line = f"  {module}::{scope}<one test per case of: {case['title']}>  [line {case['line']}, {state}"
            else:
                line = f"  {module}::{shown}  [line {case['line']}, {state}"
            print(line + (", upstream skips it]" if case["upstream_skip"] else "]"))
            if C.computed(case):
                for row in case_rows:
                    if "test" in row:
                        print(f"      {row['test']}  [{row['state']}]")


def rust_path(data, upstream):
    for t in data["task"]:
        for kind in ("src", "tests"):
            for u, r in zip(t[f"upstream_{kind}"], t[f"rust_{kind}"]):
                if u == upstream:
                    return r
    raise SystemExit(f"no Rust path for {upstream}")


if __name__ == "__main__":
    main()
