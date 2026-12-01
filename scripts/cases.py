# Upstream test cases and their Rust tests, shared by check-task.py and score.py: the Rust test path each case must
# have (PORTING.md, "Tests"), skip lines and ignored tests (PORTING.md, "Skips"), libtest output, and the scenario
# checks. One place, so the agent's progress lines and the score count the same way.
import json
import re
import tomllib
from pathlib import Path

SKIP_CLASSES = {"js-only", "out-of-scope"}
IGNORE_CLASSES = {"credentials", "phase 7", "deferred", "upstream-skips"}
# Classes that count against a task's skip_limit (percent of a file's cases).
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
    # Every upstream test file a task ports, with its Rust file: {upstream: rust}.
    return {u: r for t in data["task"] for u, r in zip(t["upstream_tests"], t["rust_tests"]) if u.endswith(".test.ts")}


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


def file_status(cases, names, text, partial, skip_limit):
    # How far one Rust test file covers its upstream file. names: the Rust tests under the file's module, without the
    # module prefix. Returns counts, the cases with no test or skip, and rule problems.
    skips = SKIP_LINE.findall(text)
    ignores = {fn: reason for reason, _, fn in IGNORE_ATTR.findall(text)}
    problems = []
    limited = 0
    for title, cls, _ in skips:
        if cls not in SKIP_CLASSES:
            problems.append(f"skip of {title!r} has class {cls!r}; allowed: {', '.join(sorted(SKIP_CLASSES))}")
        if cls == "out-of-scope" and not partial:
            problems.append(f"out-of-scope skip of {title!r} in a file this task ports in full")
        limited += cls in LIMITED
    for fn, reason in ignores.items():
        cls = reason.split(":")[0].strip() if ":" in reason else ""
        if cls not in IGNORE_CLASSES:
            problems.append(f"#[ignore] on {fn} needs a reason \"<class>: <why>\" with class one of {', '.join(sorted(IGNORE_CLASSES))}")
        limited += cls in LIMITED
    skipped_titles = [title for title, _, _ in skips]
    unmatched = set(names)
    matched = set()
    missing = []
    dynamic = 0
    skipped = 0
    for case, shown, pattern in expected(cases):
        if case["dynamic"]:
            dynamic += 1
            continue
        hit = next((n for n in sorted(unmatched) if pattern.fullmatch(n)), None)
        if hit is not None:
            unmatched.discard(hit)
            matched.add(hit)
        elif case["title"] in skipped_titles:
            skipped_titles.remove(case["title"])
            skipped += 1
        else:
            missing.append((case, shown))
    # Computed titles (.each, loops, templates) are matched by count: the remaining tests, then the remaining skips.
    dynamic_tests = min(dynamic, len(unmatched))
    dynamic_skips = min(dynamic - dynamic_tests, len(skipped_titles))
    if dynamic_tests + dynamic_skips < dynamic:
        problems.append(f"{dynamic} upstream cases with computed titles, but only {dynamic_tests + dynamic_skips} other Rust tests or skips")
    allowed = max(1, len(cases) * skip_limit // 100)
    if limited > allowed:
        problems.append(f"{limited} js-only skips and deferred ignores for {len(cases)} cases; at most {allowed} ({skip_limit}%)")
    return {
        "cases": len(cases),
        "ported": len(matched) + dynamic_tests,
        "skipped": skipped + dynamic_skips,
        "ignored": len(ignores),
        "missing": missing,
        "problems": problems,
        "tests": matched | set(sorted(unmatched)[:dynamic_tests]),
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


def passing(status, results, module):
    # Ported cases whose Rust test passed, at most the ported count.
    ok = sum(1 for name in status["tests"] if results.get(f"{module}::{name}", ("",))[0] == "ok")
    return min(ok, status["ported"])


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
