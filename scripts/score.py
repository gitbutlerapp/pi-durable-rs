#!/usr/bin/env python3
# The port's score, from the output of `cargo test --workspace` at a landing and sync/case-map.toml: upstream cases
# ported (passing, patched or ignored in the table), skipped, ignored and patched as the table says, and passing when every Rust test of
# the case passed in the run; differential tests passing; and scenario checks matching TypeScript; overall and per
# crate (RUNBOOK.md, "Score").
# land.sh runs it in the slot after the workspace passed:
#   score.py protect <log>   adds every scenario check that matched to fixtures/scenarios/protected.txt, so the
#                            scoreboard target fails if it stops matching later
#   score.py record <log> --task <id> --commit <sha> --out <main>/.port/score.jsonl
#                            appends one JSON line with the numbers and prints a summary
import argparse
import datetime as dt
import json
from pathlib import Path

import cases as C

ROOT = Path.cwd()
PROTECTED = ROOT / "fixtures" / "scenarios" / "protected.txt"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["protect", "record"])
    p.add_argument("log")
    p.add_argument("--task", default="")
    p.add_argument("--commit", default="")
    p.add_argument("--out")
    args = p.parse_args()
    results = C.test_results(Path(args.log).read_text(errors="replace"))
    if args.command == "protect":
        protect(results)
    else:
        record(results, args)


def protect(results):
    ok = C.scenario_counts(results)["ok"]
    known = set(PROTECTED.read_text().split()) if PROTECTED.exists() else set()
    added = sorted(set(ok) - known)
    if added:
        PROTECTED.parent.mkdir(parents=True, exist_ok=True)
        PROTECTED.write_text("".join(f"{name}\n" for name in sorted(known | set(added))))
    print(f"protected scenario checks: {len(known) + len(added)} ({len(added)} new)")


def record(results, args):
    score = compute(results)
    out = Path(args.out)
    line = {"time": dt.datetime.now().astimezone().isoformat(timespec="seconds"), "task": args.task, "commit": args.commit, **score}
    with out.open("a") as f:
        f.write(json.dumps(line) + "\n")
    print(summary(score))


def compute(results):
    data = C.load_tasks(ROOT)
    all_cases = C.load_cases(ROOT)
    skip_limit = {u: t["skip_limit"] for t in data["task"] for u in t["upstream_tests"]}
    partial = {p.split(":")[0] for t in data["task"] for p in t["partial"]}
    crates = {}
    rows = C.rows_by_file(ROOT)
    for upstream, rust in sorted(C.upstream_test_files(data).items()):
        crate, _, _ = C.target_of(rust)
        text = (ROOT / rust).read_text() if (ROOT / rust).exists() else ""
        status = C.file_status(upstream, all_cases[upstream], rows.get(upstream, []), text, upstream in partial, skip_limit.get(upstream, 10))
        c = crates.setdefault(crate, empty())
        c["cases"] += status["cases"]
        c["ported"] += status["ported"]
        c["skipped"] += status["skipped"]
        c["ignored"] += status["ignored"]
        c["patched"] += status["patched"]
        c["passing"] += C.passing(status, results)
    for target, (ok, total) in C.diff_counts(results).items():
        crate = next((name for name in crates if target.startswith(name.replace("-", "_") + "_")), target.rsplit("_", 1)[0])
        c = crates.setdefault(crate, empty())
        c["diff_passing"] += ok
        c["diff_total"] += total
    upstream = {k: sum(c[k] for c in crates.values()) for k in ("cases", "ported", "passing", "skipped", "ignored", "patched")}
    diff = {"passing": sum(c["diff_passing"] for c in crates.values()), "total": sum(c["diff_total"] for c in crates.values())}
    scenarios = C.scenario_counts(results)
    scenarios.pop("ok")
    return {"upstream": upstream, "diff": diff, "scenarios": scenarios, "crates": crates}


def empty():
    return {"cases": 0, "ported": 0, "passing": 0, "skipped": 0, "ignored": 0, "patched": 0, "diff_passing": 0, "diff_total": 0}


def summary(score):
    u, d = score["upstream"], score["diff"]
    return (
        f"score: upstream cases {u['passing']} of {u['cases']} passing ({u['ported']} ported, {u['skipped']} skipped, "
        f"{u['ignored']} ignored, {u['patched']} patched); differential {d['passing']} of {d['total']}; {C.describe_scenarios(score['scenarios'])}"
    )


if __name__ == "__main__":
    main()
