#!/usr/bin/env python3
# The port supervisor's logic (RUNBOOK.md, "The loop"). The supervisor chat runs scripts/loop.js, which calls
# `tasks.py step` in rounds: each round reads the results of the tool calls the previous round asked for, updates
# tasks.toml, .port/ and PROGRESS.md, and prints JSON naming the next tool calls (get_agent, cancel_agent,
# start_agent, create_watch, ...). All decisions live here. Agents only use `show`.
import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TASKS = ROOT / "tasks.toml"
PORT_DIR = ROOT / ".port"
LOG = PORT_DIR / "log.jsonl"
SCORE = PORT_DIR / "score.jsonl"
AUDITS = PORT_DIR / "audits.json"
PROJECT = PORT_DIR / "project"
PROMPTS = PORT_DIR / "prompts"
AGENT_TEXTS = PORT_DIR / "agents"
CANCELS = PORT_DIR / "cancel"
STEP_STATE = PORT_DIR / "step.json"
STEP_RESULTS = PORT_DIR / "step-results.json"
PROGRESS = ROOT / "PROGRESS.md"
SLOTS_DIR = Path(os.environ.get("PI_PORT_SLOTS", Path.home() / "code" / "pi-durable-rust-slots"))
MIRROR = Path(os.environ.get("PI_MIRROR", Path.home() / "code" / "pi"))
# Committed with every supervisor commit; everything else in .port/ is gitignored scratch.
SUPERVISOR_FILES = ["tasks.toml", "PROGRESS.md", ".port/log.jsonl", ".port/score.jsonl", ".port/audits.json", ".port/audits"]

MAX_ATTEMPTS = 2
MAX_AUDITS = 2
MAX_AUDIT_ATTEMPTS = 2
# Text an agent's own NOTES line carries when a usage limit on a tool call ended it: requeued, no attempt counted.
LIMIT_RE = re.compile(r"usage limit|rate.?limit|too many requests|\b429\b|quota|limit (reached|exceeded)|overloaded|\b529\b|used up until", re.I)
# Minutes of work, not counting time the app spent waiting on the model: agents stop themselves at 150; the loop
# cancels a port agent past 180 and an auditor past 90.
STUCK_MINUTES = {"port": 180, "audit": 90}
# Reported in PROGRESS.md only: the score unchanged over this many landings of tasks that port tests, or no landing
# for this many hours while agents work.
STALL_LANDINGS = 3
STALL_HOURS = 2
WATCH_PREFIX = "pi-port: "


def git(*args, cwd=ROOT, check=True):
    return subprocess.run(["git", *args], cwd=cwd, check=check, capture_output=True, text=True).stdout.strip()


def load():
    return tomllib.loads(TASKS.read_text())


def now_dt():
    return dt.datetime.now().astimezone()


def now():
    return now_dt().isoformat(timespec="seconds")


def parse_time(text):
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone()


def read_json(path, default):
    return json.loads(path.read_text()) if path.exists() else default


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=1) + "\n")


def log(event, **fields):
    LOG.parent.mkdir(parents=True, exist_ok=True)
    with LOG.open("a") as f:
        f.write(json.dumps({"time": now(), "event": event, **fields}) + "\n")


def events():
    if not LOG.exists():
        return []
    return [json.loads(line) for line in LOG.read_text().splitlines() if line.strip()]


def toml_string(v):
    # A TOML basic string. json.dumps's default escapes non-BMP characters as surrogate pairs, which TOML rejects.
    return json.dumps(v, ensure_ascii=False)


def set_fields(task_id, **fields):
    # tasks.toml is generated with one `key = value` line per field, so a field is replaced within its task block.
    text = TASKS.read_text()
    blocks = text.split("[[task]]\n")
    for i, block in enumerate(blocks):
        if re.search(rf'^id = "{re.escape(task_id)}"$', block, re.M):
            for key, value in fields.items():
                literal = toml_value(value)
                # A list field spans lines up to its closing bracket; a scalar is one line.
                pattern = rf"^{key} = \[[^\]]*\]$" if isinstance(value, list) else rf"^{key} = .*$"
                block, n = re.subn(pattern, lambda _: f"{key} = {literal}", block, count=1, flags=re.M)
                if n != 1:
                    sys.exit(f"field {key} missing in task {task_id}")
            blocks[i] = block
            TASKS.write_text("[[task]]\n".join(blocks))
            return
    sys.exit(f"no task {task_id}")


LOCK = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir")) / "land.lock"
STALE_LOCK_SECONDS = 40 * 60


def lock_owner_gone():
    # A lander whose process is gone (its server quit and killed its process group) never frees the lock; the owner's
    # second field is its pid. Renamed first, as land.sh does, so a lock another waiter took meanwhile is put back.
    try:
        owner = (LOCK / "owner").read_text()
        pid = int(owner.split()[1])
    except (FileNotFoundError, IndexError, ValueError):
        return False
    try:
        os.kill(pid, 0)
        return False
    except ProcessLookupError:
        pass
    except PermissionError:
        return False
    dead = LOCK.with_name(f"land.lock.dead.{os.getpid()}")
    try:
        LOCK.rename(dead)
    except OSError:
        return True
    if (dead / "owner").read_text() == owner:
        subprocess.run(["rm", "-rf", str(dead)])
    else:
        try:
            dead.rename(LOCK)
        except OSError:
            pass
    return True


def take_lock(wait):
    # The lock scripts/land.sh holds from rebase to fast-forward; a commit on main in between would break the merge.
    # A landing holds it for minutes; 20 minutes of waiting stays inside loop.js's 30-minute bash timeout.
    deadline = time.time() + 20 * 60
    # The app kills a bash call that prints nothing for 5 minutes, so a long wait says so once a minute.
    next_note = time.time() + 60
    while True:
        try:
            LOCK.mkdir()
            (LOCK / "owner").write_text(f"supervisor {os.getpid()} {now()}\n")
            return True
        except FileExistsError:
            try:
                age = time.time() - LOCK.stat().st_mtime
                if age > STALE_LOCK_SECONDS:
                    subprocess.run(["rm", "-rf", str(LOCK)])
                    continue
                if age > 60 and lock_owner_gone():
                    continue
            except FileNotFoundError:
                continue
            if not wait or time.time() > deadline:
                return False
            if time.time() > next_note:
                print(f"waiting for the land lock ({LOCK})", file=sys.stderr, flush=True)
                next_note = time.time() + 60
            time.sleep(5)


def commit(message, wait=False):
    # The supervisor's files change in the main checkout; tasks never touch them, so a fast-forward of main works
    # while they are uncommitted. They are committed when the lock is free, and always at go and stop.
    # `git commit -- <paths>` commits only these files, whatever else is staged.
    if not take_lock(wait):
        return
    try:
        present = [f for f in SUPERVISOR_FILES if (ROOT / f).exists()]
        git("add", "--", *present)
        if git("diff", "--cached", "--name-only", "--", *present):
            git("commit", "-q", "-m", message, "--", *present)
    finally:
        subprocess.run(["rm", "-rf", str(LOCK)])
    push_main()


def push_main():
    # The agent app depends on this repository through GitHub, pinned by rev (David, 2026-12-05), so main goes to origin
    # after every landing. Fast-forward only: a plain push that git refuses unless origin's main is an ancestor, never
    # a force push. A failure is logged and the next commit tries again; it never stops the loop.
    head = git("rev-parse", "main")
    if git("rev-parse", "--verify", "-q", "refs/remotes/origin/main", check=False) == head:
        return
    try:
        r = subprocess.run(["git", "push", "-q", "origin", "main:main"], cwd=ROOT, capture_output=True, text=True, timeout=120)
        error = r.stderr.strip() if r.returncode else ""
    except subprocess.TimeoutExpired:
        error = "git push timed out after 120 s"
    if error:
        log("push-failed", commit=head, error=error[-500:])


def by_id(data):
    return {t["id"]: t for t in data["task"]}


def ready(data):
    tasks = by_id(data)
    out = [t for t in data["task"] if t["status"] == "todo" and all(tasks[d]["status"] == "done" for d in t["depends_on"])]
    return sorted(out, key=lambda t: (-t["priority"], t["phase"], t["id"]))


def running(data):
    return [t for t in data["task"] if t["status"] == "running"]


def free_slots(data):
    used = {t["slot"] for t in running(data)}
    return [s for s in range(1, data["slots"] + 1) if s not in used]


def blocked_by(data, task_id):
    out = set()
    todo = [task_id]
    while todo:
        current = todo.pop()
        for t in data["task"]:
            if current in t["depends_on"] and t["id"] not in out:
                out.add(t["id"])
                todo.append(t["id"])
    return sorted(out)


def landed_commit(task_id):
    found = git("log", "main", "--format=%H", f"--grep=^port({task_id}):", check=False)
    return found.splitlines()[0] if found else ""


def is_running():
    # Between a go and a stop.
    marks = [e["event"] for e in events() if e["event"] in ("go", "stop", "all-done")]
    return bool(marks) and marks[-1] == "go"


# ---------------------------------------------------------------------------------------------------------------
# Checks at go, and the guard against stray edits in the main checkout.


def preflight():
    # Returns a list of problems.
    problems = []
    if git("branch", "--show-current") != "main":
        problems.append("main checkout is not on branch main")
    commit("port: supervisor files left uncommitted", wait=True)
    guard()
    data = load()
    pin = data["pin"]
    if subprocess.run(["git", "-C", str(MIRROR), "cat-file", "-e", f"{pin}^{{commit}}"]).returncode != 0:
        problems.append(f"the pin {pin} is not in {MIRROR}")
    state = tomllib.loads((ROOT / "sync" / "state.toml").read_text())
    if state["pin"]["commit"] != pin or any(c != pin for c in state["crates"].values()):
        problems.append("sync/state.toml moved away from the pin; the port must stay at the pin until sync starts")
    worktrees = {Path(line[9:]).resolve() for line in git("worktree", "list", "--porcelain").splitlines() if line.startswith("worktree ")}
    for slot in range(1, data["slots"] + 1):
        if (SLOTS_DIR / f"slot-{slot}").resolve() not in worktrees:
            problems.append(f"slot {slot} missing: git worktree add {SLOTS_DIR / f'slot-{slot}'} --detach main")
    return problems


def guard():
    # Stray changes in the main checkout (an agent that edited a relative path) would make every landing exit 5. They
    # are saved as a named stash, never discarded, and listed in PROGRESS.md.
    if not stray_paths():
        return None
    if not take_lock(wait=False):
        return None
    try:
        paths = stray_paths()
        if not paths:
            return None
        message = f"port guard {now()}: stray changes in the main checkout"
        git("stash", "push", "--include-untracked", "-m", message, "--", *paths)
    finally:
        subprocess.run(["rm", "-rf", str(LOCK)])
    data = load()
    suspects = [
        f"{t['id']} (agent {t['agent']})"
        for t in running(data)
        if any(p in t["rust_src"] + t["rust_tests"] or (t["crate"] and p.startswith(f"crates/{t['crate']}/")) for p in paths)
    ] or [f"{t['id']} (agent {t['agent']})" for t in running(data)] or ["unknown"]
    item = f"The main checkout had stray changes in {', '.join(paths)}; saved as git stash \"{message}\". Likely from: {', '.join(suspects)}."
    log("guard", paths=paths, suspects=suspects)
    log("for-david", task="guard", item=item)
    return item


def stray_paths():
    # Changed or untracked paths in the main checkout outside the supervisor's files. -z output: "XY path\0", and a
    # rename adds its old path as the next entry.
    out = subprocess.run(
        ["git", "status", "--porcelain=v1", "-z", "--untracked-files=all", "--", ".", ":!tasks.toml", ":!PROGRESS.md", ":!.port"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    entries = out.split("\0")
    paths = []
    i = 0
    while i < len(entries) and entries[i]:
        code, path = entries[i][:2], entries[i][3:]
        paths.append(path)
        i += 2 if code[0] == "R" else 1
    return sorted(set(paths))


# ---------------------------------------------------------------------------------------------------------------
# Running agents: port tasks and audits, each under a key ("<task id>" or "audit:<task id>").


def running_keys(data):
    out = [(t["id"], t["agent"]) for t in running(data) if t["agent"]]
    out += [(f"audit:{tid}", a["agent"]) for tid, a in read_json(AUDITS, {}).items() if a["status"] == "running" and a["agent"]]
    return out


def file_key(key):
    return key.replace(":", "-")


EVENT_RE = re.compile(r"^- (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z) ", re.M)


def parse_agent(text):
    # get_agent's text with full: true: "state: <state>", "conversation: <id>", and "events:" with one
    # "- <ISO time> <text>" entry each, possibly over several lines, up to "the end of its conversation:".
    state = re.search(r"^state: (\w+)", text, re.M)
    conversation = re.search(r"^conversation: (\d+)", text, re.M)
    body = text.split("\nevents:\n", 1)[1] if "\nevents:\n" in text else ""
    body = body.split("\nthe end of its conversation:", 1)[0]
    marks = list(EVENT_RE.finditer(body))
    evs = []
    for i, m in enumerate(marks):
        end = marks[i + 1].start() if i + 1 < len(marks) else len(body)
        evs.append((parse_time(m.group(1)), body[m.end() : end].strip()))
    return {
        "state": state.group(1) if state else "missing",
        "conversation": int(conversation.group(1)) if conversation else 0,
        "events": evs,
    }


RETRY_RE = re.compile(r"^update: its model run failed.*?trying again in (\d+) (ms|s|min)", re.S)
UNTIL_RE = re.compile(r"used up until (\d{4}-\d\d-\d\dT[\d:.]+Z)")


def model_waits(info):
    # The app retries an agent whose model run failed (usage limit, network) and keeps it working; its events say so.
    # Each wait is (start, end): until the retry or the account reset it names, whichever is later.
    out = []
    for at, text in info["events"]:
        m = RETRY_RE.match(text)
        if not m:
            continue
        n, unit = int(m.group(1)), m.group(2)
        retry = dt.timedelta(milliseconds=n) if unit == "ms" else dt.timedelta(seconds=n) if unit == "s" else dt.timedelta(minutes=n)
        untils = [parse_time(u) for u in UNTIL_RE.findall(text)]
        reset = min(untils) if untils else None
        out.append((at, max(at + retry, reset or at)))
    return out


def worked_minutes(info):
    # Minutes since the agent first worked, minus time its model runs spent waiting (merged, clipped to now).
    started = next((at for at, text in info["events"] if text.startswith("working")), None)
    if started is None:
        return 0, None
    current = now_dt()
    windows = sorted((max(a, started), min(b, current)) for a, b in model_waits(info) if b > started)
    waited = dt.timedelta()
    edge = started
    for a, b in windows:
        a = max(a, edge)
        if b > a:
            waited += b - a
            edge = b
    return int((current - started - waited).total_seconds() // 60), started


# ---------------------------------------------------------------------------------------------------------------
# Outcomes.


def final_summary(info):
    if not info["events"]:
        return ""
    return re.sub(r"^(done|failed|cancelled): ", "", info["events"][-1][1])


def record_outcome(data, t, state, summary):
    # A landed commit decides "done", whatever the agent said; a usage limit on a tool call, a dirty main checkout, a
    # stop or a cancel from outside the supervisor doesn't count as an attempt.
    result = field(summary, "RESULT").lower()
    landed = landed_commit(t["id"])
    if landed:
        set_fields(t["id"], status="done", agent=0, slot=0, reason="")
        log("done", task=t["id"], commit=landed, tests=lines_of(summary, "TESTS"))
        if t["audit"]:
            audits = read_json(AUDITS, {})
            audits[t["id"]] = {"status": "todo", "commit": landed, "agent": 0, "attempts": 0, "result": ""}
            write_json(AUDITS, audits)
        return "DONE"
    requeue = None
    # Only the agent's own NOTES line counts: a cancel by the loop quotes the agent's events, which may name a limit.
    if result != "done" and LIMIT_RE.search(field(summary, "NOTES")):
        requeue = "interrupted by the usage limit"
    elif "MAIN CHECKOUT DIRTY" in summary:
        requeue = "the main checkout was dirty when it tried to land"
    elif summary.startswith("LOST:"):
        requeue = summary[5:].strip()
    if requeue:
        set_fields(t["id"], status="todo", agent=0, slot=0, attempts=max(0, t["attempts"] - 1), reason=requeue)
        log("requeue", task=t["id"], reason=requeue, text=summary[-500:])
        return "REQUEUE"
    reason = (field(summary, "NOTES") or f"agent ended in state {state} without landing")[:1000]
    if result == "deferred":
        set_fields(t["id"], status="deferred", agent=0, slot=0, reason=reason)
        log("deferred", task=t["id"], reason=reason, blocks=blocked_by(data, t["id"]))
        return "DEFERRED"
    if t["attempts"] < MAX_ATTEMPTS:
        (PORT_DIR / "retry").mkdir(parents=True, exist_ok=True)
        (PORT_DIR / "retry" / f"{t['id']}.md").write_text(summary or reason)
        set_fields(t["id"], status="todo", agent=0, slot=0, reason=f"attempt {t['attempts']} failed: {reason[:300]}")
        log("retry", task=t["id"], reason=reason)
        return "RETRY"
    set_fields(t["id"], status="failed", agent=0, slot=0, reason=reason)
    log("failed", task=t["id"], reason=reason, blocks=blocked_by(data, t["id"]))
    return "FAILED"


def finish_port(data, t, state, summary):
    outcome = record_outcome(data, t, state, summary)
    if outcome in ("DONE", "DEFERRED", "FAILED"):
        for item in lines_of(summary, "DEFERRED"):
            log("for-david", task=t["id"], item=item)
    return outcome


FIX_CLASSES = {"weakened-assertion", "missing-check", "format-differs", "error-text", "skip-unjustified", "bug"}
FINDING_RE = re.compile(r"^- \[([a-z-]+)\] (.+)$", re.M)


def finish_audit(task_id, state, summary):
    audits = read_json(AUDITS, {})
    a = audits[task_id]
    verdict = field(summary, "AUDIT").lower()
    if summary.startswith("LOST:") or (verdict not in ("clean", "findings") and LIMIT_RE.search(field(summary, "NOTES"))):
        a.update(status="todo", agent=0, attempts=max(0, a["attempts"] - 1))
        write_json(AUDITS, audits)
        log("audit-requeue", task=task_id, reason=summary[:300])
        return "REQUEUE"
    if verdict not in ("clean", "findings"):
        if a["attempts"] < MAX_AUDIT_ATTEMPTS:
            a.update(status="todo", agent=0)
            outcome = "RETRY"
        else:
            a.update(status="failed", agent=0, result=summary[-300:])
            log("for-david", task=task_id, item=f"The audit of {task_id} failed twice: {summary[-300:]}")
            outcome = "FAILED"
        write_json(AUDITS, audits)
        log("audit-" + outcome.lower(), task=task_id)
        return outcome
    report_file = PORT_DIR / "audits" / f"{task_id}.md"
    report_file.parent.mkdir(parents=True, exist_ok=True)
    report_file.write_text(f"# Audit of {task_id} at {a['commit'][:9]}\n\n{summary.strip()}\n")
    findings = FINDING_RE.findall(lines_block(summary, "FINDINGS"))
    fixes = [(c, text) for c, text in findings if c in FIX_CLASSES]
    for c, text in findings:
        if c not in FIX_CLASSES:
            log("for-david", task=task_id, item=f"audit finding [{c}] {text}")
    fix_id = add_fix(task_id, fixes, report_file) if fixes else ""
    a.update(status="done", agent=0, result=f"{len(findings)} findings" + (f", fix task {fix_id}" if fix_id else ""))
    write_json(AUDITS, audits)
    log("audit-done", task=task_id, findings=len(findings), fix=fix_id)
    return "AUDITED"


def add_fix(task_id, findings, report_file):
    # A fix task for an audited task: same files and check command, the findings as its notes, started before any other
    # ready task. It is not audited again.
    data = load()
    t = by_id(data)[task_id]
    n = 1 + sum(1 for x in data["task"] if x["id"].startswith(f"fix-{task_id}-"))
    fix_id = f"fix-{task_id}-{n}"
    notes = (
        f"Fix the findings of the audit of {task_id} ({report_file.relative_to(ROOT)}). Make the Rust code and tests do "
        "what upstream does; never weaken a test further. A finding you are sure is wrong: change nothing for it and "
        "explain why in NOTES; if every finding is wrong, report RESULT: deferred.\n"
        + "\n".join(f"- [{c}] {text}" for c, text in findings)
    )
    fields = dict(t)
    fields.update(
        id=fix_id,
        title=f"Fix audit findings in {task_id}",
        kind="fix",
        depends_on=[],
        upstream_cases=0,
        priority=max(x["priority"] for x in data["task"]) + 1,
        audit=False,
        done=f"python3 scripts/check-task.py {fix_id}",
        notes=notes,
        status="todo",
        attempts=0,
        agent=0,
        slot=0,
        reason="",
    )
    block = "[[task]]\n" + "".join(f"{k} = {toml_value(v)}\n" for k, v in fields.items()) + "\n"
    TASKS.write_text(TASKS.read_text().rstrip("\n") + "\n\n" + block)
    log("fix-added", task=fix_id, source=task_id, findings=len(findings))
    return fix_id


def toml_value(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, list):
        return "[\n" + "".join(f"  {toml_string(x)},\n" for x in v) + "]" if v else "[]"
    return toml_string(v)


# ---------------------------------------------------------------------------------------------------------------
# The step machine. Each round returns {"calls": [...]} for loop.js to run, or {"done": true, "message"}. A call is
# {"key", "tool", "args"}; its result comes back in .port/step-results.json as {"<key>": {"ok", "text"}}.
#   go:   preflight, then list_projects and list_watches -> setup (the three watches) -> the loop below
#   loop: collect (get_agent) -> inspect (read_conversation) -> act (record, cancel, claim, start_agent) -> started
#         -> close
#   stop: list_watches -> stopping (cancel our watches and agents)


def watch(title, when, message):
    return {"title": WATCH_PREFIX + title, "when": when, "do": [{"kind": "message", "text": message}], "repeat": True}


def call(key, tool, args):
    return {"key": key, "tool": tool, "args": args}


def step(mode, results):
    state = read_json(STEP_STATE, {}) if results else {}
    phase = state.get("phase") or {"go": "go", "loop": "collect", "stop": "stop"}[mode]
    while True:
        out = PHASES[phase](state, results)
        results = {}
        if "next" in out:
            state["phase"] = phase = out["next"]
            if out.get("calls"):
                write_json(STEP_STATE, state)
                return {"calls": out["calls"]}
            continue
        STEP_STATE.unlink(missing_ok=True)
        return out


def phase_go(state, _):
    problems = preflight()
    if problems:
        log("preflight-failed", problems=problems)
        report()
        commit("port: preflight failed", wait=True)
        return {"done": True, "message": "PREFLIGHT FAILED. Nothing started.\n" + "\n".join(problems)}
    return {"next": "setup", "calls": [call("projects", "list_projects", {}), call("watches", "list_watches", {"states": ["active"]})]}


def phase_setup(state, results):
    project = None
    for line in results["projects"]["text"].splitlines():
        m = re.match(r"^(\S+) \".*\" at (.+?)(?: \(.*\))?$", line)
        if m and Path(m.group(2).replace("~", str(Path.home()), 1)).resolve() == ROOT.resolve():
            project = m.group(1)
    if project is None:
        return {"done": True, "message": f"No project at {ROOT}. Add it with the UI command add-project-from-folder, then go again."}
    PROJECT.write_text(project)
    log("go", project=project)
    report()
    commit("port: go", wait=True)
    calls = [call(f"cancel-{i}", "cancel_watch", {"id": i}) for i in our_watches(results["watches"]["text"])]
    run = "Run the port loop (RUNBOOK.md, 'The loop')."
    calls += [
        call("w-finished", "create_watch", watch("agent finished", {"kind": "agent", "project": project, "states": ["done", "failed", "cancelled"]}, f"An agent finished. {run}")),
        call("w-asks", "create_watch", watch("agent asks", {"kind": "waiting", "project": project}, f"An agent waits on a question. {run}")),
        call("w-check", "create_watch", watch("check", {"kind": "timer", "every": "30m"}, f"Half-hourly check. {run}")),
    ]
    return {"next": "collect", "calls": calls}


def our_watches(text):
    # Ids of this repository's watches in list_watches text ("watch <id> active ... \"pi-port: ...\"").
    return [int(m.group(1)) for m in re.finditer(r'^watch (\d+) active.*?"pi-port: [^"]*"', text, re.M)]


def phase_collect(state, _):
    if not is_running():
        return {"done": True, "message": "STOPPED. The port is stopped; say go to start it."}
    guard()
    keys = running_keys(load())
    state["keys"] = [k for k, _ in keys]
    return {"next": "inspect", "calls": [call(f"agent:{k}", "get_agent", {"id": agent, "full": True}) for k, agent in keys]}


def phase_inspect(state, results):
    AGENT_TEXTS.mkdir(parents=True, exist_ok=True)
    calls = []
    for key in state["keys"]:
        r = results[f"agent:{key}"]
        text = r["text"] if r.get("ok", True) else f"MISSING: {r['text']}"
        (AGENT_TEXTS / f"{file_key(key)}.txt").write_text(text)
        (AGENT_TEXTS / f"{file_key(key)}.conv.txt").unlink(missing_ok=True)
        info = parse_agent(text)
        if info["state"] == "working" and info["conversation"]:
            calls.append(call(f"conv:{key}", "read_conversation", {"id": info["conversation"], "limit": 1}))
    return {"next": "act", "calls": calls}


def phase_act(state, results):
    for key, r in results.items():
        (AGENT_TEXTS / f"{file_key(key[5:])}.conv.txt").write_text(r["text"])
    return {"next": "started", "calls": observe(state) + claims()}


def observe(state):
    # Decides for every running agent from its get_agent text: record a finished one, and cancel one that asks a
    # question or is past its time box. An agent waiting on the model (a usage limit) is left alone.
    tasks = by_id(load())
    calls = []
    for key in state["keys"]:
        kind = "audit" if key.startswith("audit:") else "port"
        text = (AGENT_TEXTS / f"{file_key(key)}.txt").read_text()
        conv_file = AGENT_TEXTS / f"{file_key(key)}.conv.txt"
        conversation = conv_file.read_text() if conv_file.exists() else ""
        cancel_file = CANCELS / file_key(key)
        agent = tasks[key]["agent"] if kind == "port" else read_json(AUDITS, {})[key[6:]]["agent"]
        if text.startswith("MISSING:"):
            # Only "there is no agent <id>" means it is gone; any other error may be passing, so look again next time.
            if "there is no agent" in text:
                finish(key, "missing", "LOST: the agent no longer exists: " + text[8:300])
            continue
        info = parse_agent(text)
        if info["state"] in ("done", "failed", "cancelled"):
            if cancel_file.exists():
                summary = cancel_file.read_text()
                cancel_file.unlink()
            elif info["state"] == "cancelled":
                summary = "LOST: cancelled outside the supervisor"
            else:
                summary = final_summary(info) or f"the agent ended {info['state']} with no summary"
            finish(key, info["state"], summary)
            continue
        if "It waits for the human" in conversation:
            question = " ".join(conversation.split("It waits for the human", 1)[1][:600].split())
            write_cancel(key, f"RESULT: failed\nNOTES: asked a question instead of deciding: {question} Never ask; take the option closest to upstream and say so in NOTES.")
            calls.append(call(f"cancel:{key}", "cancel_agent", {"id": agent}))
            continue
        worked, _ = worked_minutes(info)
        # A task may set `minutes`, its own time box; the loop cancels 30 minutes past it.
        limit = tasks[key].get("minutes", 150) + 30 if kind == "port" else STUCK_MINUTES[kind]
        if worked > limit:
            last = "; ".join(t[:200] for _, t in info["events"][-3:])
            write_cancel(key, f"RESULT: failed\nNOTES: cancelled after {worked} minutes of work without finishing.\nLAST EVENTS: {last}")
            calls.append(call(f"cancel:{key}", "cancel_agent", {"id": agent}))
    return calls


def write_cancel(key, text):
    CANCELS.mkdir(parents=True, exist_ok=True)
    (CANCELS / file_key(key)).write_text(text)


def finish(key, agent_state, summary):
    (PORT_DIR / "summaries").mkdir(parents=True, exist_ok=True)
    data = load()
    if key.startswith("audit:"):
        attempt = read_json(AUDITS, {})[key[6:]]["attempts"]
        (PORT_DIR / "summaries" / f"{file_key(key)}.{attempt}.md").write_text(summary)
        outcome = finish_audit(key[6:], agent_state, summary)
    else:
        t = by_id(data)[key]
        (PORT_DIR / "summaries" / f"{key}.{t['attempts']}.md").write_text(summary)
        outcome = finish_port(data, t, agent_state, summary)
    log("finished", task=key, state=agent_state, outcome=outcome)
    report()
    commit(f"port: {key} finished ({outcome})")


def claims():
    # Claims ready tasks for free slots and waiting audits up to MAX_AUDITS, writes their prompts, and asks for
    # start_agent calls in the project.
    data = load()
    project = PROJECT.read_text().strip()
    calls = []
    for t, slot in zip(ready(data), free_slots(data)):
        attempt = t["attempts"] + 1
        prompt = PROMPTS / f"{t['id']}.{attempt}.md"
        PROMPTS.mkdir(parents=True, exist_ok=True)
        prompt.write_text(agent_prompt(t, slot, attempt))
        set_fields(t["id"], status="running", slot=slot, attempts=attempt, agent=0, reason="")
        log("claim", task=t["id"], slot=slot, attempt=attempt)
        calls.append(call(f"start:{t['id']}", "start_agent", {"title": f"port: {t['id']}", "task": prompt.read_text(), "project": project}))
    audits = read_json(AUDITS, {})
    busy = sum(1 for a in audits.values() if a["status"] == "running")
    for task_id, a in sorted(audits.items()):
        if a["status"] != "todo" or busy >= MAX_AUDITS:
            continue
        busy += 1
        a.update(status="running", attempts=a["attempts"] + 1, agent=0)
        t = by_id(data)[task_id]
        copy = PORT_DIR / "audit" / task_id
        subprocess.run(["rm", "-rf", str(copy)])
        copy.mkdir(parents=True)
        # The copy holds what the landed commit changed: the task's files and any it touched outside them.
        changed = git("diff-tree", "--no-commit-id", "--name-only", "-r", "--diff-filter=AM", a["commit"]).splitlines()
        if changed:
            archive = subprocess.run(["git", "archive", a["commit"], "--", *changed], cwd=ROOT, capture_output=True, check=True)
            subprocess.run(["tar", "-x", "-C", str(copy)], input=archive.stdout, check=True)
        prompt = PROMPTS / f"audit-{task_id}.{a['attempts']}.md"
        prompt.write_text(audit_prompt(t, a["commit"], copy, changed))
        log("audit-claim", task=task_id, attempt=a["attempts"])
        calls.append(call(f"start:audit:{task_id}", "start_agent", {"title": f"audit: {task_id}", "task": prompt.read_text(), "project": project}))
    write_json(AUDITS, audits)
    if calls:
        # Wait for the land lock: an agent's slot starts from main, so main must hold the claimed task before it starts.
        commit("port: claims", wait=True)
    return calls


def phase_started(state, results):
    audits = read_json(AUDITS, {})
    for key, r in results.items():
        if key.startswith("start:"):
            target = key[6:]
            m = re.search(r"Started agent (\d+)", r["text"]) if r.get("ok", True) else None
            if not m:
                # The app refused to start it: back to todo, no attempt counted; the next round tries again.
                finish(target, "failed", f"LOST: start_agent failed: {r['text'][:500]}")
                audits = read_json(AUDITS, {})
                continue
            agent = int(m.group(1))
            if target.startswith("audit:"):
                audits[target[6:]]["agent"] = agent
            else:
                set_fields(target, agent=agent)
            log("started", task=target, agent=agent)
        elif r.get("ok", True) is False and not key.startswith("cancel"):
            log("tool-error", call=key, text=r["text"][:300])
    write_json(AUDITS, audits)
    report()
    commit("port: started agents")
    return {"next": "close"}


def phase_close(state, results):
    data = load()
    counts = {}
    for t in data["task"]:
        counts[t["status"]] = counts.get(t["status"], 0) + 1
    line = " ".join(f"{k}={v}" for k, v in sorted(counts.items())) + f" ready={len(ready(data))} free_slots={len(free_slots(data))}"
    audits = read_json(AUDITS, {}).values()
    check_stall(data)
    if running(data) or any(a["status"] in ("running", "todo") for a in audits) or ready(data):
        return {"done": True, "message": f"{line}\nRUNNING. End your turn; a watch wakes you."}
    log("all-done")
    report()
    commit("port: nothing left to start", wait=True)
    return {"next": "stopping-watches", "calls": [call("watches", "list_watches", {"states": ["active"]})]}


def phase_stop(state, _):
    return {"next": "stopping", "calls": [call("watches", "list_watches", {"states": ["active"]})]}


def phase_stopping(state, results):
    # Cancels our watches and every running agent. Their tasks go back to todo without counting an attempt; their
    # branches keep the work, and the next go continues them.
    calls = [call(f"cancel-w{i}", "cancel_watch", {"id": i}) for i in our_watches(results["watches"]["text"])]
    data = load()
    for key, agent in running_keys(data):
        calls.append(call(f"cancel:{key}", "cancel_agent", {"id": agent}))
    for t in running(data):
        set_fields(t["id"], status="todo", agent=0, slot=0, attempts=max(0, t["attempts"] - 1), reason="stopped")
    audits = read_json(AUDITS, {})
    for a in audits.values():
        if a["status"] == "running":
            a.update(status="todo", agent=0, attempts=max(0, a["attempts"] - 1))
    write_json(AUDITS, audits)
    subprocess.run(["rm", "-rf", str(CANCELS)])
    log("stop", agents=len(calls))
    report()
    commit("port: stop", wait=True)
    return {"next": "stopped", "calls": calls}


def phase_stopping_watches(state, results):
    return {"next": "stopped", "calls": [call(f"cancel-w{i}", "cancel_watch", {"id": i}) for i in our_watches(results["watches"]["text"])]}


def phase_stopped(state, _):
    head = "\n".join(PROGRESS.read_text().splitlines()[:12])
    return {"done": True, "message": f"STOPPED. Watches cancelled, no agent running.\n{head}"}


def scores():
    if not SCORE.exists():
        return []
    return [json.loads(line) for line in SCORE.read_text().splitlines() if line.strip()]


def headline(score):
    return (score["upstream"]["passing"], score["upstream"]["ported"], score["diff"]["passing"], score["scenarios"]["matching"])


def check_stall(data):
    # Notes a stall in the log, and so in PROGRESS.md, once per occurrence. It changes nothing else.
    # Only landings that port upstream test files can move the score. Tool and source-only tasks port none, and fix
    # tasks change code and tests that are already counted, so their landings never count for a flat score.
    counts = {t["id"] for t in data["task"] if t["kind"] in ("port", "tests") and t["upstream_tests"]}
    history = scores()
    moving = [i for i, sc in enumerate(history) if sc["task"] in counts]
    found = None
    if len(moving) >= STALL_LANDINGS and moving[-STALL_LANDINGS] > 0:
        first = moving[-STALL_LANDINGS]
        if headline(history[-1]) == headline(history[first - 1]):
            names = ", ".join(history[i]["task"] for i in moving[-STALL_LANDINGS:])
            found = (f"flat:{history[-1]['commit']}", f"the score did not change over the last {STALL_LANDINGS} landings that port tests ({names})")
    gos = [e for e in events() if e["event"] == "go"]
    if found is None and gos and running(data):
        since = max([parse_time(gos[-1]["time"])] + [parse_time(sc["time"]) for sc in history[-1:]])
        if now_dt() - since > dt.timedelta(hours=STALL_HOURS):
            found = (f"no-landing:{since.isoformat()}", f"no landing since {since.isoformat(timespec='minutes')} while {len(running(data))} agents work")
    if found and not any(e["event"] == "stall" and e.get("key") == found[0] for e in events()):
        log("stall", key=found[0], text=found[1])
        report()


PHASES = {
    "go": phase_go,
    "setup": phase_setup,
    "collect": phase_collect,
    "inspect": phase_inspect,
    "act": phase_act,
    "started": phase_started,
    "close": phase_close,
    "stop": phase_stop,
    "stopping": phase_stopping,
    "stopping-watches": phase_stopping_watches,
    "stopped": phase_stopped,
}


# ---------------------------------------------------------------------------------------------------------------
# Commands.


def cmd_step(args):
    results = read_json(STEP_RESULTS, {}) if args.round > 1 else {}
    try:
        out = step(args.mode, results)
    except Exception as error:  # loop.js must always get JSON back
        log("step-error", error=repr(error)[:500])
        STEP_STATE.unlink(missing_ok=True)
        out = {"done": True, "message": f"STEP ERROR: {error!r}. Fix the script, then run the loop again."}
    print(json.dumps(out))


def cmd_guard(_):
    print(guard() or "clean")


def cmd_show(args):
    t = by_id(load())[args.id]
    for key, value in t.items():
        if isinstance(value, list):
            print(f"{key}:" + ("".join(f"\n  {v}" for v in value) if value else " none"))
        else:
            print(f"{key}: {value}")


def cmd_report(_):
    report()
    commit("port: report")
    print(f"wrote {PROGRESS.name}")


def cmd_set_slots(args):
    text = TASKS.read_text()
    TASKS.write_text(re.sub(r"^slots = \d+$", f"slots = {args.n}", text, count=1, flags=re.M))
    log("set-slots", slots=args.n)
    commit(f"port: {args.n} slots", wait=True)
    print(f"slots = {args.n}")


def cmd_add_fix(args):
    text = Path(args.from_file).read_text()
    print(add_fix(args.id, FINDING_RE.findall(text), Path(args.from_file).resolve()))
    report()
    commit(f"port: fix task for {args.id}", wait=True)


def cmd_preflight(_):
    problems = preflight()
    print("PREFLIGHT FAILED\n" + "\n".join(problems) if problems else "PREFLIGHT OK")


def field(text, name):
    m = re.search(rf"^{name}:\s*(.*)$", text, re.M)
    return m.group(1).strip() if m else ""


def lines_block(text, name):
    m = re.search(rf"^{name}:(.*?)(?=^[A-Z][A-Z ]+:|\Z)", text, re.M | re.S)
    return m.group(1) if m else ""


def lines_of(text, name):
    # A field's value plus following lines up to the next FIELD: line; "none" counts as empty.
    out = [line.strip(" -\t") for line in lines_block(text, name).strip().splitlines() if line.strip()]
    return [] if out in ([], ["none"]) else out


# ---------------------------------------------------------------------------------------------------------------
# The agent and audit prompts. RUNBOOK.md, "Agents", explains them; this is the one place they are written down.


def agent_prompt(t, slot, attempt):
    retry = PORT_DIR / "retry" / f"{t['id']}.md"
    retry_text = ""
    if attempt > 1 and retry.exists():
        retry_text = f"""
## This is attempt {attempt} of {MAX_ATTEMPTS}

The previous attempt failed. Its work is on branch task/{t['id']}; scripts/slot.sh checks it out, so continue from it
rather than starting over, unless its approach is the reason it failed. Its final summary:

```
{retry.read_text().strip()[:6000]}
```
"""
    slot_dir = SLOTS_DIR / f"slot-{slot}"
    return f"""# Port task {t['id']}: {t['title']}

You are a coding agent working on pi-durable-rust, the Rust port of pi-durable (repo {ROOT}). The port's
supervisor started you; nobody else is around. Do not ask anyone anything: decide by RUNBOOK.md, PORTING.md and this
prompt, and write down what needs David in your final summary.

Attempt {attempt} of {MAX_ATTEMPTS}. Your slot: {slot_dir}.
{retry_text}
## Where you work

You start in the main checkout {ROOT}. Never edit, build, commit or run git commands that write there:
it belongs to the supervisor and to scripts/land.sh. Do all work in your slot, a git worktree of the same repository:

    cd {slot_dir} && scripts/slot.sh {t['id']}

That puts the slot on branch task/{t['id']} (continuing it if an earlier attempt left work), with a target/ directory
of its own. Your shell starts in the main checkout for every command, so begin every bash command with
`cd {slot_dir} && . scripts/dev-env.sh && `, which also puts the flake's dev shell (cargo, node, python3, sqlite3) on
PATH, and give read, edit and write tools absolute paths under {slot_dir}.

Builds and tests take minutes: run check-task.py with a bash timeout of 1800 seconds and land.sh with 3600 seconds
(it may wait for another slot's landing). Don't pipe either through `tail` or `head`: the bash tool kills a command
that prints nothing for 5 minutes, and a pipe holds back the progress lines they print while they wait.

## What to do

1. Read AGENTS.md and PORTING.md in the slot, then `python3 scripts/tasks.py show {t['id']}`: your upstream files,
   their Rust paths, partial-file notes, the check command and notes. Read the PLAN.md sections the notes cite.
2. Read upstream only at the pinned commit: `scripts/upstream.sh show <upstream path>`, `scripts/upstream.sh ls <dir>`,
   `scripts/upstream.sh grep <pattern> [path]`. Never open, edit, check out or build anything in ~/code/pi.
3. Port every file in rust_src and rust_tests, replacing the stub. Keep upstream's names, order and structure so the
   sync agents can follow diffs file by file. One Rust test per upstream case, named as
   `python3 scripts/check-task.py {t['id']} --names` lists them, and give each case its row in sync/case-map.toml
   (`python3 scripts/case-map.py --write`, PORTING.md, "Tests"); check-task fails on a case without one. Skip a case
   only as PORTING.md, "Skips", allows, with the exact upstream title.
4. Commit often on your branch: `git add -A && git commit -qm "wip({t['id']}): <what>"`. A crash or a stop then
   loses nothing.
5. Run `python3 scripts/check-task.py {t['id']}` until it passes. It runs: {t['check']}
   Passing or not, it prints PROGRESS first: per upstream test file "37 of 52 cases ported, 31 passing", then the
   scenario checks matching TypeScript and your crate's differential tests, next to main's numbers. Work to raise
   these numbers: port the missing cases, then make them pass, then look at what the scenarios and differential
   tests say differs. Report the last PROGRESS numbers in TESTS.
6. Land: `scripts/land.sh {t['id']}`. It squashes your branch into one commit, rebases on main, runs the whole
   workspace's build, clippy and tests under a lock, and fast-forwards main. Exit codes: 0 landed; 3 rebase conflict
   (resolve it in your slot with `git rebase main`, keeping both sides' intent, commit, run land.sh again); 4 the
   workspace check failed after the rebase (fix it in your slot, commit, run land.sh again); 5: the main checkout is
   dirty, so stop at once with RESULT: failed and NOTES: MAIN CHECKOUT DIRTY (the supervisor saves the stray files and
   restarts the task without counting this attempt); 6 or more: stop and report. Try at most 3 times.
7. End with the summary below as your final message, nothing after it.

Time box: {t.get('minutes', 150)} minutes of work. Run `date` when you start and now and then. A gap of more than 10 minutes between two
of your own commands is time the app spent waiting for the model (a usage limit) and doesn't count. If the check still
fails after {t.get('minutes', 150)} minutes of work, stop: commit your work as wip, do not land, and report RESULT: failed with exactly
what is left. The supervisor cancels an agent past {t.get('minutes', 150) + 30} minutes of work.

## Rules

- Change only your task's files, plus what PORTING.md allows elsewhere (fixes in files of done tasks that your tests
  expose, a dependency line in your crate's Cargo.toml). Never edit tasks.toml, PROGRESS.md, .port/, sync/ or PLAN.md.
- Never edit ~/code/pi or the agent app (~/code/agent and ~/Library/Application Support/Agent). The only access to the
  app database is the read-only backup command in RUNBOOK.md, run by scripts/golden-read.sh.
- Never open a window, an app, a browser or a URL with the system handler (no `open`, `xdg-open`, `osascript`).
  OAuth code takes a callback for the authorization URL; tests pass a fake.
- No network credentials: never read ~/.pi, the app's accounts or any token. A test that needs a key or token is
  ported with `#[ignore = "credentials: <ENV VAR>"]` and listed under DEFERRED.
- Don't push, don't add remotes, don't create GitHub repos.
- Never change the storage format, a record shape or a document version to make a test pass. If Rust cannot match
  upstream's stored data, mark the test `#[ignore = "deferred: <reason>"]` and list it under DEFERRED.
- An upstream file you need that has no task (out of scope or unmapped) is not ported: write the minimum your task
  needs inside your own files with a comment naming the upstream source, and list it under DEFERRED.
- Don't ask questions; if a choice is unclear, take the option closest to upstream's behaviour and say so in NOTES.
- Use absolute paths under your slot for every file you write. A file written in the main checkout blocks every
  agent's landing.
- If a tool call fails because of a usage or rate limit, commit your work as wip and end with RESULT: failed and
  NOTES: usage limit. (When the model itself is limited, the app waits and retries for you; just carry on.)

## Final summary (exactly these fields)

RESULT is done only if land.sh printed LANDED. Use deferred only when the task cannot be finished without a decision
or credentials from David; NOTES then says exactly what he must decide. Anything else unfinished is failed.

    RESULT: done | failed | deferred
    LANDED: <commit sha on main, or none>
    TESTS:
    - <upstream test file>: <ported> of <cases> cases ported, <passing> passing, <n> skipped, <n> ignored
    - scenarios: <matching>/<total> checks (main: <matching>/<total>); <target>: <passing> of <total> differential
    DEFERRED:
    - <one line per item for David, or none>
    CHANGED OUTSIDE TASK FILES:
    - <path: why, or none>
    NOTES: <one paragraph: what a retry or the next task needs to know; for failed, exactly what is left>
"""


def audit_prompt(t, commit_sha, copy, changed):
    pairs = "\n".join(f"- {u} -> {r}" for u, r in zip(t["upstream_src"] + t["upstream_tests"], t["rust_src"] + t["rust_tests"]))
    pairs = pairs or f"- none: a tool task; its notes say what it builds:\n  {t['notes']}"
    changed_text = "\n".join(f"- {c}" for c in changed)
    return f"""# Audit of task {t['id']}: {t['title']}

You are a read-only auditor of pi-durable-rust, the Rust port of pi-durable. Nobody is around: do not ask anything.
Task {t['id']} landed as commit {commit_sha[:12]}. A copy of the files it changed is in {copy}. Read upstream
with `cd {ROOT} && scripts/upstream.sh show <path>`, and other Rust files with `cd {ROOT} && git show
{commit_sha[:12]}:<path>`. Change nothing: no edits, commits, builds or cargo runs; write no files.

Files (upstream -> Rust):
{pairs}

Changed by the commit:
{changed_text}

Check, file by file:
1. Each upstream test case against its Rust test: same inputs, and every assertion kept at the same strength (an exact
   value is not replaced by is_ok(), contains or a length; no check dropped; same error codes and messages).
2. Source: error texts and codes equal upstream's byte for byte; stored and sent JSON (field names, optional fields,
   tags, versions, number and string formatting) equals what upstream writes.
3. Every `// skip:` and `#[ignore]` reason is true (PORTING.md, "Skips").
Report only real differences, with the line. Time box: 60 minutes.

End with exactly this as your final message:

    AUDIT: clean | findings
    FINDINGS:
    - [weakened-assertion|missing-check|format-differs|error-text|skip-unjustified|bug|other] <rust file>:<line>: <what upstream does>; <what Rust does>
    - (or none)

[bug] is a defect with no upstream counterpart that an agent can fix without a decision: a race, a deadlock, a test
that passes for the wrong reason, a gate or script that accepts wrong input. [other] is only for what needs a
decision from David. Everything but [other] becomes a fix task.
"""


# ---------------------------------------------------------------------------------------------------------------
# PROGRESS.md.


def report():
    data = load()
    tasks = data["task"]
    ev = events()
    by_status = {}
    for t in tasks:
        by_status.setdefault(t["status"], []).append(t)
    marks = [e for e in ev if e["event"] in ("go", "stop", "all-done")]
    state = {"go": "running", "stop": "stopped", "all-done": "nothing left to start"}[marks[-1]["event"]] if marks else "not started"
    out = [
        "# Port progress",
        "",
        f"Upstream pin `{data['pin'][:12]}`, {data['slots']} slots. Written by `scripts/tasks.py` at {now()}; do not edit.",
        "",
        "## Status",
        "",
        f"The port is {state}" + (f" since {marks[-1]['time']}." if marks else "."),
    ]
    if ev and ev[-1]["event"] == "preflight-failed":
        out.append(f"The last go failed its checks at {ev[-1]['time']}: " + "; ".join(ev[-1]["problems"]))
    out.append("")
    out.append(
        f"Tasks: {len(by_status.get('done', []))} done, {len(by_status.get('failed', []))} failed, "
        f"{len(by_status.get('deferred', []))} deferred, {len(by_status.get('running', []))} running, "
        f"{len(by_status.get('todo', []))} todo, of {len(tasks)}."
    )
    for phase in sorted({t["phase"] for t in tasks}):
        p = [t for t in tasks if t["phase"] == phase]
        out.append(f"- Phase {phase}: {len([t for t in p if t['status'] == 'done'])} of {len(p)} done")
    out += ["", "## Next", ""]
    r = ready(data)
    out.append("Ready: " + (", ".join(t["id"] for t in r[:8]) if r else "none") + ".")
    if by_status.get("running"):
        out.append("Running: " + ", ".join(f"{t['id']} (agent {t['agent']}, slot {t['slot']})" for t in by_status["running"]) + ".")
    for t in by_status.get("failed", []) + by_status.get("deferred", []):
        blocks = blocked_by(data, t["id"])
        if blocks:
            out.append(f"{t['id']} ({t['status']}) blocks {len(blocks)} tasks: {', '.join(blocks[:6])}{' ...' if len(blocks) > 6 else ''}.")
    if all(t["status"] in ("done", "deferred") for t in tasks):
        out.append("All tasks of phases 0 to 5 are done or deferred: the daily upstream sync is disabled until David turns it on (decided 2026-12-03).")
    out += ["", "## For David", "", "Standing items (RUNBOOK.md, 'Nothing waits on David'):", ""]
    out += [f"- {s}" for s in STANDING]
    # A "decided" event names a for-david item by its time, task and the start of its text, and moves it to the
    # Decided list.
    decided = {(e["ref_time"], e["task"], e["ref_item"]): e["decision"] for e in ev if e["event"] == "decided"}
    key = lambda e: (e["time"], e["task"], e["item"][:80])
    found = [e for e in ev if e["event"] == "for-david" and key(e) not in decided]
    if found:
        out += ["", "Found during the port:", ""]
        out += [f"- {e['time'][:10]} {e['task']}: {e['item']}" for e in found]
    closed = [e for e in ev if e["event"] == "for-david" and key(e) in decided]
    if closed:
        out += ["", "Decided:", ""]
        out += [f"- {e['time'][:10]} {e['task']}: {e['item']} {decided[key(e)]}" for e in closed]
    out += ["", "## Score", ""] + score_section(ev)
    out += ["", "## Tests per crate", "", test_table(data), "", "## Skips and ignores", ""]
    out += skips_table(data)
    out += ["", "## Audits", ""]
    audits = read_json(AUDITS, {})
    if audits:
        out += ["| task | status | result | report |", "| --- | --- | --- | --- |"]
        for task_id, a in sorted(audits.items()):
            report_file = PORT_DIR / "audits" / f"{task_id}.md"
            out.append(f"| {task_id} | {a['status']} | {a['result']} | {report_file.relative_to(ROOT) if report_file.exists() else ''} |")
    else:
        out.append("None yet.")
    out += ["", "## Done", "", "| task | landed | attempts | commit |", "| --- | --- | --- | --- |"]
    done_events = {e["task"]: e for e in ev if e["event"] == "done"}
    for t in by_status.get("done", []):
        e = done_events.get(t["id"], {})
        out.append(f"| {t['id']} | {e.get('time', '')[:16]} | {t['attempts']} | {e.get('commit', '')[:9]} |")
    out += ["", "## Failed and deferred", "", "| task | status | reason | branch |", "| --- | --- | --- | --- |"]
    for t in by_status.get("failed", []) + by_status.get("deferred", []):
        reason = t["reason"].replace("|", "/").replace("\n", " ")
        out.append(f"| {t['id']} | {t['status']} | {reason} | task/{t['id']} |")
    out += ["", "## Last events", ""]
    for e in ev[-30:]:
        detail = ", ".join(f"{k}={v}" for k, v in e.items() if k not in ("time", "event") and not isinstance(v, list))
        out.append(f"- {e['time']} {e['event']} {detail}")
    PROGRESS.write_text("\n".join(out) + "\n")


def score_section(ev):
    # The score after the newest landing, its trend per day, stalls, and any drop between two landings.
    history = scores()
    if not history:
        return ["No landing recorded a score yet."]
    cur = history[-1]
    u, d, sc = cur["upstream"], cur["diff"], cur["scenarios"]
    out = [
        f"After {cur['task']} at {cur['time']}:",
        "",
        f"- Upstream cases: {u['passing']} of {u['cases']} passing; {u['ported']} ported, {u['skipped']} skipped, {u['ignored']} ignored.",
        f"- Differential tests: {d['passing']} of {d['total']} passing.",
        f"- Scenarios: {sc['full']} of {sc['scenarios']} match TypeScript end to end; checks {sc['matching']} of {sc['total']}"
        + "".join(f", {c} {v[0]}/{v[1]}" for c, v in sc["checks"].items())
        + ".",
        "",
        "| day | upstream passing | differential | scenario checks | landings |",
        "| --- | --- | --- | --- | --- |",
    ]
    zero = {"upstream": {"passing": 0}, "diff": {"passing": 0}, "scenarios": {"matching": 0}}
    days = sorted({s["time"][:10] for s in history})
    for day in days:
        before = [s for s in history if s["time"][:10] < day]
        start = before[-1] if before else zero
        end = [s for s in history if s["time"][:10] == day][-1]
        landings = sum(1 for s in history if s["time"][:10] == day)
        cells = [f"{start[k][f]} to {end[k][f]}" for k, f in (("upstream", "passing"), ("diff", "passing"), ("scenarios", "matching"))]
        out.append(f"| {day} | " + " | ".join(cells) + f" | {landings} |")
    stalls = [e for e in ev if e["event"] == "stall"][-3:]
    out += [""] + [f"- Stall at {e['time']}: {e['text']}." for e in stalls]
    drops = [b["task"] for a, b in zip(history, history[1:]) if any(y < x for x, y in zip(headline(a), headline(b)))]
    if drops:
        out.append("- The score dropped at the landing of: " + ", ".join(drops) + " (a test deleted or newly ignored).")
    out += ["", "| crate | cases | ported | passing | skipped | ignored | differential |", "| --- | ---: | ---: | ---: | ---: | ---: | --- |"]
    for crate, c in sorted(cur["crates"].items()):
        out.append(f"| {crate} | {c['cases']} | {c['ported']} | {c['passing']} | {c['skipped']} | {c['ignored']} | {c['diff_passing']}/{c['diff_total']} |")
    return out


SKIP_RE = re.compile(r"^\s*// skip: (.+)$", re.M)
IGNORE_RE = re.compile(r"#\[ignore(?:\s*=\s*\"([^\"]*)\")?\][\s\S]*?fn\s+(\w+)")


def skips_table(data):
    # Every `// skip:` line and ignored test in the Rust test files of done tasks, by task.
    rows = []
    for t in data["task"]:
        if t["status"] != "done":
            continue
        for rust in t["rust_tests"]:
            path = ROOT / rust
            if not path.exists():
                continue
            text = path.read_text()
            rows += [f"| {t['id']} | {rust} | skip | {m.replace('|', '/')} |" for m in SKIP_RE.findall(text)]
            rows += [f"| {t['id']} | {rust} | ignore `{fn}` | {reason.replace('|', '/')} |" for reason, fn in IGNORE_RE.findall(text)]
    if not rows:
        return ["None."]
    return ["| task | file | kind | reason |", "| --- | --- | --- | --- |", *rows]


STANDING = [
    "Upstreaming the app's pi-durable patch: the port follows upstream at the pin without it (PLAN section 1, decision 1).",
    "GitHub remote: the repo stays local; create davidpdrsn/pi-durable-rust and push when you want.",
    "Tests that need API keys or subscription tokens are ported as #[ignore = \"credentials: ...\"]; upstream files that are entirely live tests are class deferred in sync/paths.toml.",
    "Live smoke tests with your Anthropic and Codex subscriptions, real OAuth logins, and recording real provider traffic for fixtures.",
    "Connecting the app's configured MCP servers (phase 5's live check).",
    "Storage format surprises and unmapped upstream files, listed under 'Found during the port' when they happen.",
    "The daily upstream sync is disabled until you turn it on (your decision of 2026-12-03).",
]


def test_table(data):
    # Upstream cases come from tasks.toml, ported tests from the Rust files on main, results from the last landing's
    # workspace test run (written by scripts/land.sh).
    counts_file = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir")) / "port" / "counts.json"
    results = json.loads(counts_file.read_text()) if counts_file.exists() else {}
    rows = [
        "| crate | upstream cases | ported | skipped | passed | failed | ignored | unit, diff and compat tests passed |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    crates = sorted({t["crate"] for t in data["task"] if t["crate"]})
    for crate in crates:
        upstream = sum(t["upstream_cases"] for t in data["task"] if t["crate"] == crate)
        tests_dir = ROOT / "crates" / crate / "tests" / "upstream"
        texts = [p.read_text() for p in tests_dir.rglob("*.rs")] if tests_dir.exists() else []
        ported = sum(len(re.findall(r"#\[(?:tokio::)?test\b", t)) for t in texts)
        skipped = sum(len(re.findall(r"^\s*// skip: ", t, re.M)) for t in texts)
        snake = crate.replace("-", "_")
        r = results.get(f"{snake}_upstream", {})
        other = sum(results.get(f"{snake}{suffix}", {}).get("passed", 0) for suffix in ("", "_diff", "_compat"))
        rows.append(
            f"| {crate} | {upstream} | {ported} | {skipped} | {r.get('passed', '-')} | {r.get('failed', '-')} | {r.get('ignored', '-')} | {other} |"
        )
    return "\n".join(rows)


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    st = sub.add_parser("step")
    st.add_argument("--mode", choices=["go", "loop", "stop"], default="loop")
    st.add_argument("--round", type=int, required=True)
    for name in ("guard", "report", "preflight"):
        sub.add_parser(name)
    sub.add_parser("show").add_argument("id")
    sub.add_parser("set-slots").add_argument("n", type=int)
    f = sub.add_parser("add-fix")
    f.add_argument("id")
    f.add_argument("--from", dest="from_file", required=True)
    args = p.parse_args()
    globals()[f"cmd_{args.cmd.replace('-', '_')}"](args)


if __name__ == "__main__":
    main()
