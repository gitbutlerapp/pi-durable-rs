#!/usr/bin/env python3
# The sync's view of upstream commits (PLAN.md section 8, "Process"), read through git from the mirror only.
#
#   sync-status.py status [--from <commit>] [--to <ref>]
#       Every upstream commit after the pin, oldest first, with each changed path classified by sync/paths.toml and
#       a verdict: port (the commit touches ported code), skip (it touches only paths out of the port), or stop (a
#       path sync/paths.toml does not know). --from defaults to the oldest crate commit in sync/state.toml, --to to
#       the mirror's main.
#   sync-status.py check
#       Every partial row of sync/paths.toml (a [[file]] row with `functions`) names declarations that exist in its
#       upstream file at the commit its crate follows, and a Rust file that exists and names each of them.
#   sync-status.py self-test
#       Runs the classification against a scratch git repository.
#
# A [[file]] row maps an upstream file to a Rust file. Without `functions` it covers the whole file. With
# `functions` it covers only those declarations: a copy of upstream code in a file of another task (docs/
# decisions-for-david.md, D9). Such a file is in scope for a commit only when the commit's diff touches one of the
# listed declarations; the file's [[rule]] (out or later) classifies the rest of it. A name is a top-level
# declaration (`stripJsonComments`) or a member of a top-level class (`AgentSession.setModel`). Otherwise the first
# [[rule]] whose `match` matches the path classifies it.
import os
import re
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MIRROR = Path(os.environ.get("PI_MIRROR", Path.home() / "code" / "pi"))
DECLARATION = re.compile(
    r"(?:export\s+)?(?:default\s+)?(?:declare\s+)?(?:abstract\s+)?(?:async\s+)?"
    r"(?:function\*?|const|let|var|class|interface|type|enum|namespace)\s+([A-Za-z_$][\w$]*)"
)
MEMBER = re.compile(
    r"(?:(?:public|private|protected|static|readonly|async|override|abstract|declare|get|set)\s+)*\*?#?"
    r"([A-Za-z_$][\w$]*)\s*[(<:=?!;]"
)
CLOSERS = ("}", ")", "]")
COMMENT = ("//", "/*", "*")


def git(mirror, *args, check=True):
    result = subprocess.run(["git", "-C", str(mirror), *args], capture_output=True, text=True)
    if check and result.returncode != 0:
        sys.exit(f"git {' '.join(args)}: {result.stderr.strip()}")
    return result


def show(mirror, commit, path):
    # The file's text at a commit, or None where it does not exist.
    result = git(mirror, "show", f"{commit}:{path}", check=False)
    return result.stdout if result.returncode == 0 else None


# Declaration spans: a declaration starts at a line with no indent beyond its level and runs to the line before the
# next such line, without the blank lines before it. A closing `}`, `)` or `]` at that level ends a declaration and
# starts none. The comment lines right above a declaration belong to it.


def boundaries(lines, lo, hi, indent):
    found = []
    for i in range(lo, hi):
        line = lines[i]
        if not line.startswith(indent) or line.strip() == "":
            continue
        rest = line[len(indent) :]
        if rest[0] in " \t" or rest.startswith(CLOSERS):
            continue
        found.append(i)
    return found


def spans_at(lines, lo, hi, indent, pattern):
    # {name: [(first, last)]} of the declarations between lines lo and hi (0-based, last inclusive).
    starts = boundaries(lines, lo, hi, indent)
    spans = {}
    for k, i in enumerate(starts):
        rest = lines[i][len(indent) :]
        if rest.startswith(COMMENT):
            continue
        match = pattern.match(rest)
        if not match:
            continue
        end = (starts[k + 1] if k + 1 < len(starts) else hi) - 1
        while end > i and lines[end].strip() == "":
            end -= 1
        first = i
        while first > lo and lines[first - 1].startswith(indent) and lines[first - 1].strip().startswith(COMMENT):
            first -= 1
        spans.setdefault(match.group(1), []).append((first, end))
    return spans


def declaration_spans(text, name):
    # The 0-based line spans of a declaration (`name`) or a class member (`Class.member`) in TypeScript source.
    lines = text.split("\n")
    top = spans_at(lines, 0, len(lines), "", DECLARATION)
    if "." not in name:
        return top.get(name, [])
    owner, member = name.split(".", 1)
    found = []
    for first, last in top.get(owner, []):
        found += spans_at(lines, first + 1, last, "\t", MEMBER).get(member, [])
    return found


HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", re.M)


def hunks(diff):
    # [(old first, old count, new first, new count)] of a -U0 diff, 1-based as git prints them.
    return [(int(a), int(b or 1), int(c), int(d or 1)) for a, b, c, d in HUNK.findall(diff)]


def touched_functions(old_text, new_text, diff, names):
    # The listed declarations a diff changes: a hunk's removed lines meet the declaration's span in the old text, or
    # its added lines meet the span in the new text. A file that appears or goes away touches every name.
    if old_text is None or new_text is None:
        return list(names)
    touched = []
    for name in names:
        old = declaration_spans(old_text, name)
        new = declaration_spans(new_text, name)
        for a, b, c, d in hunks(diff):
            removed = range(a - 1, a - 1 + b)
            added = range(c - 1, c - 1 + d)
            if any(first <= i <= last for first, last in old for i in removed) or any(
                first <= i <= last for first, last in new for i in added
            ):
                touched.append(name)
                break
        else:
            if not new and old:
                touched.append(name)
    return touched


def load_paths(root):
    data = tomllib.loads((root / "sync" / "paths.toml").read_text())
    files = {}
    for row in data.get("file", []):
        files.setdefault(row["upstream"], []).append(row)
    rules = [(re.compile(r["match"]), r) for r in data.get("rule", [])]
    return files, rules


def classify(mirror, files, rules, parent, commit, path):
    # (kind, detail): kind is port, skip or new.
    rows = files.get(path, [])
    whole = [r for r in rows if "functions" not in r]
    if whole:
        return "port", f"-> {whole[0]['rust']}"
    rule = next((r for pattern, r in rules if pattern.search(path)), None)
    rest = f"{rule['class']}: {rule['reason']}" if rule else None
    if rows:
        old, new = show(mirror, parent, path), show(mirror, commit, path)
        diff = git(mirror, "diff", "-U0", parent, commit, "--", path).stdout
        copies = []
        for row in rows:
            names = touched_functions(old, new, diff, row["functions"])
            if names:
                copies.append(f"{', '.join(names)} -> {row['rust']}")
        if copies:
            return "port", f"copied: {'; '.join(copies)}"
        return "skip", f"no copied declaration changed; rest {rest}"
    if rule is None:
        return "new", "not in sync/paths.toml"
    # No rule maps a path to Rust: out, later, deferred, reference and signal paths have nothing to port.
    return "skip", rest


def commit_report(mirror, files, rules, commit):
    parents = git(mirror, "rev-list", "--parents", "-n", "1", commit).stdout.split()
    parent = parents[1] if len(parents) > 1 else "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
    changes = git(mirror, "diff", "--name-status", "-M", parent, commit).stdout.splitlines()
    report = []
    for change in changes:
        status, *paths = change.split("\t")
        for path in paths:
            kind, detail = classify(mirror, files, rules, parent, commit, path)
            report.append((kind, status[0], path, detail))
    kinds = {kind for kind, *_ in report}
    verdict = "stop" if "new" in kinds else "port" if "port" in kinds else "skip"
    return verdict, report


def state_commits(root):
    state = tomllib.loads((root / "sync" / "state.toml").read_text())
    return state["crates"], state["pin"]["commit"]


def cmd_status(args, root=ROOT, mirror=MIRROR, out=print):
    crates, pin = state_commits(root)
    # By default the oldest commit a crate follows: every crate has to see the commits after it.
    start = git(mirror, "merge-base", "--octopus", pin, *crates.values()).stdout.strip()
    to = "main"
    while args:
        flag, value, *args = args if len(args) > 1 else (args[0], None)
        if flag == "--from" and value:
            start = value
        elif flag == "--to" and value:
            to = value
        else:
            sys.exit(f"bad option {flag}")
    files, rules = load_paths(root)
    commits = git(mirror, "log", "--reverse", "--format=%H %s", f"{start}..{to}").stdout.splitlines()
    results = []
    for line in commits:
        commit, _, subject = line.partition(" ")
        verdict, report = commit_report(mirror, files, rules, commit)
        results.append((commit, verdict, report))
        out(f"{commit[:9]} {verdict:5} {subject}")
        for kind, status, path, detail in report:
            out(f"  {kind:4} {status} {path} ({detail})")
    if not commits:
        out(f"no upstream commits after {start[:9]} on {to}")
    return results


def check(root=ROOT, mirror=MIRROR):
    crates, pin = state_commits(root)
    files, _ = load_paths(root)
    problems = []
    for upstream, rows in files.items():
        for row in rows:
            if "functions" not in row:
                continue
            rust = row.get("rust", "")
            crate = rust.split("/")[1] if rust.startswith("crates/") else None
            commit = crates.get(crate, pin)
            text = show(mirror, commit, upstream)
            if text is None:
                problems.append(f"{upstream}: not in upstream at {commit[:9]}")
                continue
            rust_path = root / rust
            if not rust_path.is_file():
                problems.append(f"{upstream}: Rust file {rust} does not exist")
                continue
            rust_text = rust_path.read_text()
            if not row["functions"]:
                problems.append(f"{upstream}: `functions` is empty")
            for name in row["functions"]:
                if not declaration_spans(text, name):
                    problems.append(f"{upstream}: no declaration {name} at {commit[:9]}")
                if not re.search(rf"\b{re.escape(name.split('.')[-1])}\b", rust_text):
                    problems.append(f"{upstream}: {rust} does not name {name}")
    return problems


def cmd_check():
    problems = check()
    for problem in problems:
        print(problem)
    if problems:
        sys.exit(1)
    count = sum(1 for rows in load_paths(ROOT)[0].values() for r in rows if "functions" in r)
    print(f"ok: {count} partial rows")


SELF_TEST_V1 = """import { x } from "./x.ts";

/** Strip comments. */
export function stripJsonComments(input: string): string {
\treturn input
\t\t.replace(/a/g, "");
}

export function other(): number {
\treturn 1;
}

export class Session {
\t/** The model. */
\tsetModel(model: string): void {
\t\tthis.model = model;
\t}

\tprompt(text: string): void {
\t\tsend(text);
\t}
}
"""


def self_test():
    with tempfile.TemporaryDirectory() as scratch:
        scratch = Path(scratch)
        mirror, root = scratch / "mirror", scratch / "port"
        (root / "sync").mkdir(parents=True)
        mirror.mkdir()
        path = "packages/coding-agent/src/utils/json.ts"

        def commit(text, message):
            target = mirror / path
            target.parent.mkdir(parents=True, exist_ok=True)
            if text is None:
                target.unlink()
            else:
                target.write_text(text)
            git(mirror, "add", "-A")
            git(mirror, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "commit", "-qm", message)
            return git(mirror, "rev-parse", "HEAD").stdout.strip()

        git(mirror, "init", "-q", "-b", "main")
        pin = commit(SELF_TEST_V1, "pin")
        (root / "crates" / "pi-coding-agent").mkdir(parents=True)
        (root / "crates" / "pi-coding-agent" / "copy.rs").write_text("// stripJsonComments, setModel\n")
        (root / "sync" / "state.toml").write_text(f'[pin]\ncommit = "{pin}"\n\n[crates]\npi-coding-agent = "{pin}"\n')
        (root / "sync" / "paths.toml").write_text(
            f'[[file]]\nupstream = "{path}"\nrust = "crates/pi-coding-agent/copy.rs"\ntask = "t"\n'
            'functions = ["stripJsonComments", "Session.setModel"]\n\n'
            '[[rule]]\nmatch = "^packages/coding-agent/"\nclass = "out"\nreason = "rest"\n'
        )
        assert check(root, mirror) == [], check(root, mirror)

        v2 = SELF_TEST_V1.replace('.replace(/a/g, "")', '.replace(/b/g, "")')
        commit(v2, "body of the copied function")
        v3 = v2.replace("return 1;", "return 2;")
        commit(v3, "body of another function")
        v4 = v3.replace("\nexport class", "\nexport function added(): void {}\n\nexport class")
        commit(v4, "a function added between two")
        v5 = v4.replace("/** Strip comments. */", "/** Strip `//` comments. */")
        commit(v5, "doc comment of the copied function")
        v6 = v5.replace("send(text);", "send(text.trim());")
        commit(v6, "another member of the class")
        v7 = v6.replace("this.model = model;", "this.model = model.trim();")
        commit(v7, "the copied member")
        v8 = v7.replace("stripJsonComments", "stripComments")
        commit(v8, "renamed copied function")
        commit(None, "file deleted")

        lines = []
        results = cmd_status([], root, mirror, lines.append)
        verdicts = [verdict for _, verdict, _ in results]
        expected = ["port", "skip", "skip", "port", "skip", "port", "port", "port"]
        assert verdicts == expected, "\n".join(lines)
        assert "copied: stripJsonComments -> crates/pi-coding-agent/copy.rs" in lines[1], lines
        assert "copied: Session.setModel" in "\n".join(lines), lines

        (root / "crates" / "pi-coding-agent" / "copy.rs").write_text("// nothing\n")
        problems = check(root, mirror)
        assert problems == [
            f"{path}: crates/pi-coding-agent/copy.rs does not name stripJsonComments",
            f"{path}: crates/pi-coding-agent/copy.rs does not name Session.setModel",
        ], problems
    print("ok: self-test")


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "status"
    if command == "status":
        cmd_status(sys.argv[2:])
    elif command == "check":
        cmd_check()
    elif command == "self-test":
        self_test()
    else:
        sys.exit("usage: sync-status.py status [--from <commit>] [--to <ref>] | check | self-test")
