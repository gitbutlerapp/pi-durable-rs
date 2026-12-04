#!/usr/bin/env python3
# Writes patches/cases.toml, the upstream test cases whose expectation each patch changes (PORTING.md, "Patched
# cases"), from vitest's JSON reports of upstream's durable tests (`scripts/patches.sh vitest`):
#
#   patch-cases.py --unpatched <report> --patch <name> <before> <after> [--patch ...] [--check]
#
# <unpatched> is the report at the pin, <before> the one with the patches <name> needs (the same as <unpatched> for a
# patch that needs none), <after> with <name> applied too. A case belongs to <name> when one of its tests fails in
# <after> and passes in <before> and <unpatched>; a case that fails at the pin already (a flaky or environment test)
# belongs to none. A computed title (`it.each`, a template) is one case for all its tests. --check compares with the
# checked-in file instead of writing it. patches/README.md, "Finding the cases", gives the whole procedure.
import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "patches" / "cases.toml"
HEADER = [
    "# The upstream test cases whose expectation each patch of patches/ts/ changes (PORTING.md, \"Patched cases\"): the",
    "# cases of upstream's own tests that pass at the pin and fail with the patch applied, keyed as sync/case-map.toml keys",
    "# them. scripts/patch-cases.py writes it from vitest's reports (patches/README.md, \"Finding the cases\").",
    "# crates/port-check fails on a passing row for a case listed here for a patch of patches/series, and on a patched row",
    "# whose case is not listed here for its patch.",
]


def failures(path):
    report = json.loads(Path(path).read_text())
    out = set()
    for result in report["testResults"]:
        file = "packages/durable/" + result["name"].split("packages/durable/", 1)[1]
        for test in result["assertionResults"]:
            if test["status"] == "failed":
                out.add((file, tuple(test["ancestorTitles"]), test["title"]))
    return out


def template(title):
    text = title[1:-1] if title.startswith("`") and title.endswith("`") else title
    return re.compile(".*".join(re.escape(part) for part in re.split(r"\$\{[^}]*\}", text)) + "$")


def case_of(cases, file, scope, title):
    hits = [
        case
        for case in cases.get(file, [])
        if tuple(case["scope"]) == scope and (case["title"] == title or (case["dynamic"] and template(case["title"]).match(title)))
    ]
    if len(hits) != 1:
        sys.exit(f"patch-cases: {len(hits)} cases of sync/cases.json match {file} {' > '.join(scope + (title,))!r}")
    return hits[0]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--unpatched", required=True)
    parser.add_argument("--patch", nargs=3, action="append", default=[], metavar=("NAME", "BEFORE", "AFTER"))
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    cases = json.loads((ROOT / "sync" / "cases.json").read_text())["files"]
    at_pin = failures(args.unpatched)
    rows = []
    for name, before, after in sorted(args.patch):
        keys = set()
        for file, scope, title in failures(after) - failures(before) - at_pin:
            case = case_of(cases, file, scope, title)
            keys.add((file, case["line"], tuple(case["scope"]), case["title"]))
        rows += [(name, key) for key in sorted(keys)]
    show = lambda value: json.dumps(value, ensure_ascii=False)  # noqa: E731
    out = list(HEADER)
    for name, (file, line, scope, title) in rows:
        out += ["", "[[case]]", f"patch = {show(name)}", f"file = {show(file)}"]
        out += [f"scope = [{', '.join(show(s) for s in scope)}]", f"title = {show(title)}", f"line = {line}"]
    text = "\n".join(out) + "\n"
    if args.check:
        if OUT.read_text() != text:
            sys.exit("patch-cases: patches/cases.toml differs from the reports")
        print(f"patch-cases: patches/cases.toml matches ({len(rows)} cases)")
    else:
        OUT.write_text(text)
        print(f"patch-cases: wrote {len(rows)} cases to patches/cases.toml")


if __name__ == "__main__":
    main()
