#!/usr/bin/env python3
# Proposes sync/case-map.toml, the table that maps every upstream test case in sync/cases.json to one state (PORTING.md,
# "Tests"): passing, patched or ignored with its Rust tests, skipped with the skip line's class and reason, or unmapped. It reads
# the sources: the Rust tests each upstream test target lists (cargo builds them), their ignore reasons, and the
# `// skip:` lines of the Rust test files.
#
# Usage: case-map.py [--write] [--report]
#   (no flag)  print what would change against the checked-in table, and the cases left unmapped
#   --write    write the proposal to sync/case-map.toml
#   --report   print the counts per state, overall and per crate
#
# A row that still names existing tests keeps them, with its state and ignore reason refreshed from the test list (a
# patched row whose test still runs stays as written: its patch and reason come from the `// patched:` line, by hand);
# a case whose line moved keeps the row of the same file, scope and title. A case with no row gets one:
#   - a static title: the Rust test of the name PORTING.md gives (cases.expected), else its skip line, else unmapped;
#   - a computed title (.each, loops, templates): the tests of its file's module that match the title's template and
#     that neither a static case nor a more specific template claims. Check every such proposal by hand; the table is
#     the record, and a row edited by hand stays as it is.
# The workspace test crates/port-check checks the table against the sources on every `cargo test --workspace`.
import os
import sys

if "PI_PORT_DEV_ENV" not in os.environ:
    os.execvp("bash", ["bash", "-c", '. "$(dirname "$0")/dev-env.sh" && exec python3 "$0" "$@"', __file__, *sys.argv[1:]])

import re  # noqa: E402
import subprocess  # noqa: E402
from collections import Counter  # noqa: E402
from pathlib import Path  # noqa: E402

import cases as C  # noqa: E402

ROOT = Path.cwd()


def main():
    data = C.load_tasks(ROOT)
    all_cases = C.load_cases(ROOT)
    old = {}
    for row in C.load_case_map(ROOT):
        old.setdefault(C.row_key(row), []).append(row)
    tests = {target: list_target(crate, target) for crate, target in sorted(C.upstream_targets(data))}
    rows = propose(data, all_cases, old, tests)
    if "--write" in sys.argv:
        C.write_case_map(ROOT, rows)
        print(f"wrote {C.CASE_MAP.relative_to(ROOT)}: {len(rows)} rows")
    else:
        changed = [r for r in rows if r not in old.get(C.row_key(r), [])]
        gone = set(old) - {C.row_key(r) for r in rows}
        for r in changed:
            print(f"{'changed' if C.row_key(r) in old else 'new'}: {describe(r)}")
        for key in sorted(gone, key=str):
            print(f"gone: {key}")
        print(f"{len(changed)} rows new or changed, {len(gone)} gone; run with --write to write them")
    unmapped = [r for r in rows if r["state"] == "unmapped"]
    for r in unmapped:
        print(f"unmapped: {describe(r)}")
    if "--report" in sys.argv:
        report(rows)


def describe(row):
    where = " > ".join([*row["scope"], row["title"]])
    return f"{row['file']}:{row['line']} {where!r} -> {row['state']} {row.get('test') or row.get('reason') or ''}"


def list_target(crate, target):
    # {test name: None, or the ignore reason}: every test of the target, ignored ones included.
    base = f"cargo test -q -p {crate} --test {target} --"
    names = lines(f"{base} --list --format terse")
    ignored = lines(f"{base} --list --ignored --format terse")
    out = {n: None for n in names}
    if ignored:
        # Run with the ignored names as exact filters: libtest prints "test <name> ... ignored, <reason>" and runs nothing.
        result = run(f"cargo test -p {crate} --test {target} -- --exact " + " ".join(ignored))
        for line in result.splitlines():
            m = C.TEST_LINE_RE.match(line.strip())
            if m and m.group(2) == "ignored":
                out[m.group(1)] = m.group(3) or ""
        missing = [n for n in ignored if out[n] is None]
        if missing:
            sys.exit(f"{target}: no ignore reason printed for {missing[:5]}")
    return out


def lines(command):
    return [line[: -len(": test")] for line in run(command).splitlines() if line.endswith(": test")]


def run(command):
    result = subprocess.run(command, shell=True, cwd=ROOT, capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"{command} failed:\n{result.stdout[-4000:]}{result.stderr[-4000:]}")
    return result.stdout


def propose(data, all_cases, old, tests):
    # old: {case key: [rows]}. A computed title has one row per Rust test; every other case has one row.
    by_title = {}
    for key, rows in old.items():
        by_title.setdefault(key[:3], []).append(key)
    out = []
    for upstream, rust in C.upstream_test_files(data).items():
        crate, target, module = C.target_of(rust)
        target_tests = tests[target]
        names = {n[len(module) + 2 :] for n in target_tests if n.startswith(module + "::")}
        text = (ROOT / rust).read_text() if (ROOT / rust).exists() else ""
        skips = Counter(C.SKIP_LINE.findall(text))
        cases = all_cases[upstream]
        keys = {C.case_key(upstream, c) for c in cases}
        file_rows = {}
        # Rows that still name existing tests or skip lines stay; a moved line keeps the rows of the same scope and title.
        for case in cases:
            key = C.case_key(upstream, case)
            old_key = key if key in old else None
            if old_key is None:
                moved = [k for k in by_title.get(key[:3], []) if k not in keys]
                old_key = moved[0] if len(moved) == 1 else None
            if old_key is None:
                continue
            kept = [keep(row, key, crate, target, target_tests, skips) for row in old[old_key]]
            if kept and all(r is not None for r in kept):
                file_rows[key] = kept
        claimed = {r["test"][len(module) + 2 :] for rows in file_rows.values() for r in rows if "test" in r}
        unclaimed = names - claimed
        # Static titles: the expected name, else the skip line.
        for case, _, pattern in C.expected(cases):
            key = C.case_key(upstream, case)
            if key in file_rows or C.computed(case):
                continue
            hit = next((n for n in sorted(unclaimed) if pattern.fullmatch(n)), None)
            if hit is not None:
                unclaimed.discard(hit)
                file_rows[key] = [tested(key, crate, target, f"{module}::{hit}", target_tests)]
            elif (skip := take_skip(skips, case["title"])) is not None:
                file_rows[key] = [skip_row(key, skip)]
        # Computed titles and computed describe titles: the unclaimed tests that match the template; a test matching several goes to the template
        # with the most literal text.
        dynamic = [(case, template_pattern(case)) for case in cases if C.computed(case) and C.case_key(upstream, case) not in file_rows]
        assigned = {}
        for name in sorted(unclaimed):
            best = None
            for case, (pattern, weight) in dynamic:
                if pattern.fullmatch(name) and (best is None or weight > best[1]):
                    best = (case, weight)
            if best is not None:
                assigned.setdefault(C.case_key(upstream, best[0]), []).append(f"{module}::{name}")
        for case, _ in dynamic:
            key = C.case_key(upstream, case)
            if key in assigned:
                file_rows[key] = [tested(key, crate, target, name, target_tests) for name in assigned[key]]
            elif (skip := take_skip(skips, case["title"])) is not None:
                file_rows[key] = [skip_row(key, skip)]
        for case in cases:
            key = C.case_key(upstream, case)
            out += file_rows.get(key) or [C.make_row(key, "unmapped")]
    return out


def take_skip(skips, title):
    skip = next((s for s in skips if s[0] == title and skips[s] > 0), None)
    if skip is not None:
        skips[skip] -= 1
    return skip


def keep(row, key, crate, target, target_tests, skips):
    if row["state"] in ("passing", "patched", "ignored"):
        if row["target"] != target or row["test"] not in target_tests:
            return None
        if row["state"] == "patched" and target_tests[row["test"]] is None:
            return C.make_row(key, "patched", crate=crate, target=target, test=row["test"], patch=row["patch"], reason=row["reason"])
        return tested(key, crate, target, row["test"], target_tests)
    if row["state"] == "skipped":
        skip = (key[2], row["class"], row["reason"])
        if skips[skip] > 0:
            skips[skip] -= 1
            return skip_row(key, skip)
    return None


def tested(key, crate, target, name, target_tests):
    reason = target_tests[name]
    if reason is None:
        return C.make_row(key, "passing", crate=crate, target=target, test=name)
    cls, _, why = reason.partition(":")
    return C.make_row(key, "ignored", crate=crate, target=target, test=name, cls=cls.strip(), reason=why.strip())


def skip_row(key, skip):
    return C.make_row(key, "skipped", cls=skip[1], reason=skip[2])


PLACEHOLDER = re.compile(r"\$\{[^}]*\}|%[sdifjoOc#%]|%,i|\$[A-Za-z_][\w.]*")
SENTINEL = "qqxqq"


def template_pattern(case):
    # (regex over the test name below the file's module, weight): the title's literal words in snake_case in order,
    # anything between and after them, any module for a computed describe title. A title that is an expression
    # ('key', 'testCase.name', a ternary) matches any test of its scope, with weight 0.
    title = case["title"]
    scope = "".join("(?:[a-z0-9_]+::)*" if s is None else re.escape(C.snake(s)) + "::" for s in case["scope"])
    if title.startswith("`") and title.endswith("`"):
        title = title[1:-1]
    elif case["dynamic"] and (re.fullmatch(r"[A-Za-z_$][\w$.]*", title) or " ? " in title):
        return re.compile(scope + "[a-z0-9_]+"), 0
    snake = C.snake(PLACEHOLDER.sub(f" {SENTINEL} ", title))
    pieces = [p.strip("_") for p in snake.split(SENTINEL)]
    body = ".*".join(re.escape(p) for p in pieces)
    if pieces[-1]:
        body += "(?:_[a-z0-9_]+)?"
    return re.compile(scope + body), sum(len(p) for p in pieces)


def report(rows):
    # Counts per state of the cases (a computed title counts once, by C.case_state) and of the rows.
    data = C.load_tasks(ROOT)
    crate_of = {u: C.target_of(r)[0] for u, r in C.upstream_test_files(data).items()}
    by_case = {}
    for r in rows:
        by_case.setdefault(C.row_key(r), []).append(r)
    per = {}
    for key, case_rows in by_case.items():
        for scope in ("overall", crate_of[key[0]]):
            counts = per.setdefault(scope, (Counter(), Counter()))
            counts[0][C.case_state(case_rows)] += 1
            counts[1].update(r["state"] for r in case_rows)
    for scope in ["overall", *sorted(s for s in per if s != "overall")]:
        cases, row_counts = per[scope]
        print(
            f"{scope}: cases " + ", ".join(f"{cases[s]} {s}" for s in C.STATES) + f" of {sum(cases.values())}; rows "
            + ", ".join(f"{row_counts[s]} {s}" for s in C.STATES) + f" of {sum(row_counts.values())}"
        )


if __name__ == "__main__":
    main()
