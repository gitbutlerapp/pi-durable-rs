# Upstream test cases and their Rust tests, shared by check-task.py, score.py and case-map.py: the Rust test path each
# case should have (PORTING.md, "Tests"), the table sync/case-map.toml that maps every case to its state, skip lines and
# ignored tests (PORTING.md, "Skips"), libtest output, and the scenario checks. One place, so the agent's progress
# lines, the score and the table count the same way.
import json
import re
import tomllib
from pathlib import Path

SKIP_CLASSES = {"js-only", "out-of-scope"}
IGNORE_CLASSES = {"credentials", "phase 7", "deferred", "upstream-skips"}
# Classes that count against a task's skip_limit (percent of a file's cases with such a skip or ignore).
LIMITED = {"js-only", "deferred"}
RUST_KEYWORDS = set(
    "as break const continue crate else enum extern false fn for if impl in let loop match mod move mut pub ref return "
    "self static struct super trait true type unsafe use where while async await dyn abstract become box do final macro "
    "override priv typeof unsized virtual yield try gen".split()
)
SCENARIO_TARGET = "pi_durable_scenarios"
SCENARIO_CHECKS = ["provider", "storage", "harness"]


def load_tasks(root):
    return tomllib.loads((root / "tasks.toml").read_text())


def load_cases(root):
    return json.loads((root / "sync" / "cases.json").read_text())["files"]


def upstream_test_files(data):
    # Every upstream test file a task ports, with its Rust file: {upstream: rust}. A test file a fix task ported after
    # the scaffold has no row in tasks.toml; its [[file]] row in sync/paths.toml and its cases in sync/cases.json
    # count it, as crates/port-check counts it.
    files = {u: r for t in data["task"] for u, r in zip(t["upstream_tests"], t["rust_tests"]) if u.endswith(".test.ts")}
    root = CASE_MAP.parent.parent
    cases = load_cases(root)
    for entry in tomllib.loads((root / "sync" / "paths.toml").read_text()).get("file", []):
        upstream, rust = entry["upstream"], entry.get("rust")
        if upstream.endswith(".test.ts") and upstream in cases and rust and "/tests/upstream/" in rust:
            files.setdefault(upstream, rust)
    return files


def upstream_targets(data):
    # {(crate, test target)} of every upstream test file.
    return {target_of(r)[:2] for r in upstream_test_files(data).values()}


# sync/case-map.toml: one row per upstream case of sync/cases.json, keyed by file, describe scope (a computed describe
# title is COMPUTED), title and line, in one state. passing, patched and ignored rows name their Rust test (crate,
# target, and the test path in that target); ignored and skipped rows give the class and reason of the #[ignore] or the
# `// skip:` line; a patched row's test asserts what the app's patched TypeScript does with upstream's inputs, and the
# row names the patch (patches/ts/<patch>.patch, applied by patches/series) and the reason of its `// patched:` line
# (PORTING.md, "Patched cases"). A patched case counts as ported and, when its test passes, as passing. A computed title (.each, loops, templates) makes several cases from one source line: it has one row per Rust
# test, one for each case its source makes, all with its key. scripts/case-map.py proposes rows, crates/port-check
# checks them against the sources, and check-task.py and score.py count them.
CASE_MAP = Path(__file__).resolve().parent.parent / "sync" / "case-map.toml"
STATES = ["passing", "patched", "ignored", "skipped", "unmapped"]
# The states whose Rust test runs and counts as passing when it passed.
RUNNING = ("passing", "patched")
COMPUTED = "<computed>"
ROW_FIELDS = ["file", "scope", "title", "line", "state", "crate", "target", "test", "patch", "class", "reason"]


def case_key(upstream, case):
    return (upstream, tuple(COMPUTED if s is None else s for s in case["scope"]), case["title"], case["line"])


def row_key(row):
    return (row["file"], tuple(row["scope"]), row["title"], row["line"])


def make_row(key, state, crate=None, target=None, test=None, cls=None, reason=None, patch=None):
    row = {"file": key[0], "scope": list(key[1]), "title": key[2], "line": key[3], "state": state}
    for field, value in (("crate", crate), ("target", target), ("test", test), ("patch", patch), ("class", cls), ("reason", reason)):
        if value is not None:
            row[field] = value
    return row


def computed(case):
    # One source line that makes several cases: a computed title (.each, a loop, a template) or a case in a describe
    # with a computed title (describe.each). Such a case has one row per Rust test.
    return case["dynamic"] or None in case["scope"]


def case_state(rows):
    # The state of one case from its rows: a computed title whose cases are partly ignored counts as ignored, and one
    # with a patched row as patched.
    states = {r["state"] for r in rows}
    for state in ("unmapped", "skipped", "ignored", "patched"):
        if state in states:
            return state
    return "passing"


def load_case_map(root):
    path = root / "sync" / "case-map.toml"
    return tomllib.loads(path.read_text())["case"] if path.exists() else []


def rows_by_file(root):
    out = {}
    for row in load_case_map(root):
        out.setdefault(row["file"], []).append(row)
    return out


def write_case_map(root, rows):
    # TOML by hand (tomllib only reads); JSON string escapes are valid TOML basic strings.
    def value(v):
        if isinstance(v, list):
            return "[" + ", ".join(value(x) for x in v) + "]"
        if isinstance(v, int):
            return str(v)
        return json.dumps(v, ensure_ascii=False)

    out = [
        "# Every upstream test case of sync/cases.json in one state: passing, patched, ignored, skipped or unmapped (PORTING.md,",
        "# \"Tests\"). Keyed by file, scope (\"<computed>\" for a computed describe title), title and line. A task that adds,",
        "# ports or skips a case updates its row; scripts/case-map.py proposes rows from the sources, and the workspace test",
        "# crates/port-check checks every row against them.",
    ]
    for row in rows:
        out.append("")
        out.append("[[case]]")
        out += [f"{field} = {value(row[field])}" for field in ROW_FIELDS if field in row]
    (root / "sync" / "case-map.toml").write_text("\n".join(out) + "\n")


def target_of(rust):
    # crates/pi-ai/tests/upstream/foo/bar.rs -> ("pi-ai", "pi_ai_upstream", "foo::bar")
    m = re.match(r"crates/([^/]+)/tests/upstream/(.+)\.rs$", rust)
    module = re.sub(r"/mod$", "", m.group(2)).replace("/", "::")
    return m.group(1), f"{m.group(1).replace('-', '_')}_upstream", module


def snake(title):
    name = re.sub(r"[^a-z0-9]+", "_", title.lower()).strip("_") or "case"
    if name[0].isdigit():
        name = "t_" + name
    return name + "_" if name in RUST_KEYWORDS else name


def expected(cases):
    # (case, shown path, pattern) per case: describe titles and the case title in snake_case below the file's module, a
    # second case of the same name in the same scope with _2 appended, and so on. A computed describe title (null)
    # matches one module of any name or none.
    seen = {}
    out = []
    for case in cases:
        scope = tuple(case["scope"])
        name = snake(case["title"])
        key = (tuple(s if s is None else snake(s) for s in scope), name)
        seen[key] = seen.get(key, 0) + 1
        if seen[key] > 1:
            name = f"{name}_{seen[key]}"
        parts = ["(?:[a-z0-9_]+::)?" if s is None else re.escape(snake(s)) + "::" for s in scope]
        shown = "".join("<any>::" if s is None else snake(s) + "::" for s in scope) + name
        out.append((case, shown, re.compile("".join(parts) + re.escape(name))))
    return out


SKIP_LINE = re.compile(r"^\s*// skip: (.+): (js-only|out-of-scope|[a-z][a-z0-9 -]*): (.+)$", re.M)
IGNORE_ATTR = re.compile(r"#\[ignore(?:\s*=\s*\"([^\"]*)\")?\]((?:\s*#\[[^\]]*\])*)\s*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)")


def file_status(upstream, cases, rows, text, partial, skip_limit, tests=None):
    # How far one Rust test file covers its upstream file, from the table's rows for it (sync/case-map.toml). text: the
    # Rust test file, whose skip lines and #[ignore] reasons must have an allowed class. tests: the names of the file's
    # test target, when listed, to report rows that name a test that does not exist (crates/port-check checks every
    # row on each `cargo test --workspace`). Returns counts of cases per state, the cases with no row or an unmapped
    # one, rule problems, and the rows naming a Rust test.
    problems = []
    for title, cls, _ in SKIP_LINE.findall(text):
        if cls not in SKIP_CLASSES:
            problems.append(f"skip of {title!r} has class {cls!r}; allowed: {', '.join(sorted(SKIP_CLASSES))}")
        if cls == "out-of-scope" and not partial:
            problems.append(f"out-of-scope skip of {title!r} in a file this task ports in full")
    for reason, _, fn in IGNORE_ATTR.findall(text):
        cls = reason.split(":")[0].strip() if ":" in reason else ""
        if cls not in IGNORE_CLASSES:
            problems.append(f"#[ignore] on {fn} needs a reason \"<class>: <why>\" with class one of {', '.join(sorted(IGNORE_CLASSES))}")
    by_key = {}
    for row in rows:
        by_key.setdefault(row_key(row), []).append(row)
    counts = {state: 0 for state in STATES}
    missing = []
    limited = 0
    for case, shown, _ in expected(cases):
        case_rows = by_key.get(case_key(upstream, case), [])
        state = case_state(case_rows) if case_rows else "unmapped"
        counts[state] += 1
        if state == "unmapped":
            missing.append((case, shown))
        limited += any(r["state"] in ("skipped", "ignored") and r.get("class") in LIMITED for r in case_rows)
        if tests is not None:
            problems += [f"the row of {shown} names {r['test']}, which does not exist" for r in case_rows if "test" in r and r["test"] not in tests]
    allowed = max(1, len(cases) * skip_limit // 100)
    if limited > allowed:
        problems.append(f"{limited} cases with js-only skips or deferred ignores of {len(cases)}; at most {allowed} ({skip_limit}%)")
    return {
        "cases": len(cases),
        "ported": counts["passing"] + counts["patched"] + counts["ignored"],
        "patched": counts["patched"],
        "skipped": counts["skipped"],
        "ignored": counts["ignored"],
        "missing": missing,
        "problems": problems,
        "rows": [r for r in rows if "test" in r],
    }


RUNNING_RE = re.compile(r"Running (?:unittests )?\S+ \((?:.*/)?([A-Za-z0-9_]+)-[0-9a-f]+\)")
TEST_LINE_RE = re.compile(r"^test (\S+) \.\.\. (ok|FAILED|ignored)(?:, (.*))?$")


def test_results(output):
    # libtest output (cargo test, not quiet) as {target: {test name: (status, reason)}}.
    out = {}
    target = None
    for line in output.splitlines():
        m = RUNNING_RE.search(line)
        if m:
            target = m.group(1)
            out.setdefault(target, {})
            continue
        m = TEST_LINE_RE.match(line.strip())
        if m and target:
            out[target][m.group(1)] = (m.group(2), m.group(3) or "")
    return out


def passing(status, results):
    # Cases whose rows are all passing and whose Rust tests all passed in this run. results: {target: {test: (status,
    # reason)}} from test_results.
    by_key = {}
    for row in status["rows"]:
        by_key.setdefault(row_key(row), []).append(row)
    return sum(
        1
        for rows in by_key.values()
        if all(r["state"] in RUNNING and results.get(r["target"], {}).get(r["test"], ("",))[0] == "ok" for r in rows)
    )


def scenario_counts(results):
    # The scenario checks from the scoreboard target's lines (test <scenario>::<check> ... ok|ignored|FAILED).
    checks = results.get(SCENARIO_TARGET, {})
    scenarios = sorted({name.split("::")[0] for name in checks})
    by_check = {c: [0, len(scenarios)] for c in SCENARIO_CHECKS}
    full = 0
    for s in scenarios:
        oks = [checks.get(f"{s}::{c}", ("",))[0] == "ok" for c in SCENARIO_CHECKS]
        for c, ok in zip(SCENARIO_CHECKS, oks):
            by_check[c][0] += ok
        full += all(oks)
    return {
        "scenarios": len(scenarios),
        "full": full,
        "matching": sum(v[0] for v in by_check.values()),
        "total": sum(v[1] for v in by_check.values()),
        "checks": by_check,
        "ok": sorted(n for n, (st, _) in checks.items() if st == "ok" and n.split("::")[-1] in SCENARIO_CHECKS),
    }


def diff_counts(results):
    # Differential and compatibility test targets: passing out of existing, per target.
    return {t: [sum(1 for st, _ in r.values() if st == "ok"), len(r)] for t, r in results.items() if t.endswith(("_diff", "_compat"))}


def describe_scenarios(s):
    checks = ", ".join(f"{c} {s['checks'][c][0]}/{s['checks'][c][1]}" for c in SCENARIO_CHECKS)
    return f"scenarios: {s['full']} of {s['scenarios']} match end to end; checks {s['matching']}/{s['total']} ({checks})"
