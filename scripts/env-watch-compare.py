#!/usr/bin/env python3
"""Compares how often upstream's and Rust's env watch conformance cases fail on this machine.

Usage: python3 scripts/env-watch-compare.py [--pairs N] [--stress N] [--min-delay-ms MS] [--log FILE]
       python3 scripts/env-watch-compare.py --summary FILE... [--min-delay-ms MS]

On macOS the native watch cases depend on fseventsd, which at times runs at 100% CPU and delivers FSEvents seconds
late or not at all (env-watch-compare, fix-durable-env-node-tests-2). To tell whether Rust fails more often than
upstream under the same conditions, each pair runs upstream's
`vitest --run test/env-node-conformance.test.ts -t watch` in the unpatched oracle build at the pin and the same cases
in this checkout's `cargo test -p pi-durable --test pi_durable_upstream -- --exact <cases>`, one after the other with
the order alternating per pair, never in parallel, and only while no scripts/land.sh holds the land lock. The case
list comes from `vitest list --json` with the same filter, so both sides run the same 34 cases at the pin. Vitest runs
them in order, cargo in parallel threads as in land.sh.

Before each run it records fseventsd's CPU (top, over one second), the load average, and FSEvents' delivery delay
through Node's fs.watch (10 writes, 200 ms apart). Each run's per case pass or fail goes to the log as one JSON line.
A run that hits the 600 s timeout is logged as a failed run with `timeout` set, and the pairs go on. The summary
leaves out runs a landing overlapped (`lock_after`), then for each FSEvents delay band counts failed runs per side and
compares failures case by case. `--stress N` starts N processes that create, rename and remove files under a
temporary directory while the pairs run, to load fseventsd. `--min-delay-ms MS` runs a case only while the probe
shows a delay of at least MS (or lost events), waiting and probing again otherwise; with `--summary` it counts only
such runs.

The question env-watch-compare set, whether Rust fails more often than upstream while FSEvents arrive 1 to 9 s late,
needs `python3 scripts/env-watch-compare.py --pairs 40 --min-delay-ms 1000` while that condition lasts.

Build the upstream side first with `scripts/oracle-build.sh --unpatched`.
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections import Counter

ROOT = subprocess.run(["git", "rev-parse", "--show-toplevel"], capture_output=True, text=True,
                      check=True).stdout.strip()
COMMON = subprocess.run(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=ROOT,
                        capture_output=True, text=True, check=True).stdout.strip()
MAIN = os.path.dirname(COMMON)
LOCK = os.path.join(COMMON, "land.lock")
DEV_ENV = f". {ROOT}/scripts/dev-env.sh && "
TIMEOUT = 600

# Writes a file every 200 ms into a watched directory and prints the delays until fs.watch reports each one.
LATENCY_PROBE = r"""
const { mkdtempSync, watch, writeFileSync, rmSync } = require("node:fs");
const { join } = require("node:path");
const dir = mkdtempSync(join(require("node:os").tmpdir(), "env-watch-compare-"));
const sent = new Map();
const delays = [];
const watcher = watch(dir, (_event, name) => {
  if (sent.has(name)) { delays.push(Date.now() - sent.get(name)); sent.delete(name); }
});
(async () => {
  await new Promise((r) => setTimeout(r, 500));
  for (let i = 0; i < 10; i++) {
    sent.set(`f${i}`, Date.now());
    writeFileSync(join(dir, `f${i}`), "x");
    await new Promise((r) => setTimeout(r, 200));
  }
  await new Promise((r) => setTimeout(r, 3000));
  watcher.close();
  rmSync(dir, { recursive: true, force: true });
  delays.sort((a, b) => a - b);
  console.log(JSON.stringify({ lost: sent.size, p50: delays[delays.length >> 1] ?? null, max: delays.at(-1) ?? null }));
})();
"""

# Creates, renames and removes files as fast as it can, to load fseventsd.
STRESS = r"""
import os, sys
root = sys.argv[1]
i = 0
while True:
    d = os.path.join(root, f"d{i % 50}")
    os.makedirs(d, exist_ok=True)
    p = os.path.join(d, f"f{i}")
    with open(p, "w") as f:
        f.write("x")
    os.rename(p, p + ".r")
    os.remove(p + ".r")
    i += 1
"""


def slug(text):
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def delay_ms(record):
    """The probe's slowest delay before a run, infinite when an event never arrived, None when the probe failed."""
    latency = record.get("fsevents_ms")
    if not latency:
        return None
    if latency.get("lost"):
        return float("inf")
    return latency.get("max")


DELAY_BANDS = ["under 100 ms", "100 ms to 1 s", "1 s or more, or lost", "probe failed"]


def band_of(record):
    delay = delay_ms(record)
    if delay is None:
        return "probe failed"
    if delay < 100:
        return "under 100 ms"
    return "100 ms to 1 s" if delay < 1000 else "1 s or more, or lost"


def list_cases(upstream):
    """The cases `vitest -t watch` selects, by the Rust test name each maps to under env_node_conformance::."""
    proc = subprocess.run(["bash", "-c", DEV_ENV + "npx vitest list test/env-node-conformance.test.ts -t watch --json"],
                          cwd=upstream, capture_output=True, text=True, timeout=TIMEOUT)
    names = [case_name(case["name"].split(" > ")) for case in json.loads(proc.stdout)]
    listed = subprocess.run(["bash", "-c", DEV_ENV + "cargo test -p pi-durable --test pi_durable_upstream -- "
                             "env_node_conformance:: --list"], cwd=ROOT, capture_output=True, text=True,
                            check=True).stdout
    rust = set(re.findall(r"^env_node_conformance::(\S+): test$", listed, re.M))
    missing = [name for name in names if name not in rust]
    if not names or missing:
        sys.exit(f"vitest selected {len(names)} cases; no Rust test for: {missing}")
    return names


def case_name(titles):
    return slug(titles[0]) + "::" + slug(" ".join(titles[1:]))


def pin():
    text = open(os.path.join(ROOT, "sync/state.toml")).read()
    return re.search(r'^\[pin\]\ncommit = "([0-9a-f]+)"', text, re.M).group(1)


def sample():
    cpu = None
    pid = subprocess.run(["pgrep", "-x", "fseventsd"], capture_output=True, text=True).stdout.split()
    if pid:
        out = subprocess.run(["top", "-l", "2", "-s", "1", "-pid", pid[0], "-stats", "pid,cpu"], capture_output=True,
                             text=True).stdout.strip().splitlines()
        try:
            cpu = float(out[-1].split()[1])
        except (IndexError, ValueError):
            pass
    load = float(subprocess.run(["sysctl", "-n", "vm.loadavg"], capture_output=True, text=True).stdout.split()[1])
    probe = subprocess.run(["bash", "-c", DEV_ENV + "node -e \"$0\"", LATENCY_PROBE], cwd=ROOT, capture_output=True,
                           text=True)
    try:
        latency = json.loads(probe.stdout.strip().splitlines()[-1])
    except (IndexError, ValueError):
        latency = None
    return {"fseventsd_cpu": cpu, "load1": load, "fsevents_ms": latency}


def wait_for_land_lock():
    waited = 0
    while os.path.isdir(LOCK):
        time.sleep(5)
        waited += 5
    return waited


def run_timed(command, cwd):
    """Runs a bash command in a process group of its own; on the timeout it kills the whole group, so no vitest or
    test process from a hung run keeps going into the next one, and raises subprocess.TimeoutExpired."""
    proc = subprocess.Popen(["bash", "-c", DEV_ENV + command], cwd=cwd, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, start_new_session=True)
    try:
        stdout, stderr = proc.communicate(timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate()
        raise
    return subprocess.CompletedProcess(proc.args, proc.returncode, stdout, stderr)


def run_upstream(upstream):
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, "report.json")
        try:
            proc = run_timed("npx vitest --run test/env-node-conformance.test.ts -t watch --reporter=json "
                             f"--outputFile={out}", upstream)
        except subprocess.TimeoutExpired:
            return None, {"_run": {"ok": False, "error": f"timed out after {TIMEOUT} s"}}
        cases = {}
        try:
            report = json.load(open(out))
        except (OSError, ValueError):
            report = {"testResults": []}
    for file in report["testResults"]:
        for case in file["assertionResults"]:
            if case["status"] not in ("passed", "failed"):
                continue
            name = case_name(case["ancestorTitles"] + [case["title"]])
            cases[name] = {"ok": case["status"] == "passed", "error": (case.get("failureMessages") or [None])[0]}
    if not cases:
        cases["_run"] = {"ok": False, "error": (proc.stdout + proc.stderr)[-3000:]}
    return proc.returncode, cases


def run_rust(names):
    selected = " ".join(f"env_node_conformance::{name}" for name in names)
    try:
        proc = run_timed(f"cargo test -p pi-durable --test pi_durable_upstream -- --exact {selected}", ROOT)
    except subprocess.TimeoutExpired:
        return None, {"_run": {"ok": False, "error": f"timed out after {TIMEOUT} s"}}
    cases = {}
    for line in proc.stdout.splitlines():
        m = re.match(r"^test env_node_conformance::(\S+) \.\.\. (ok|FAILED)$", line)
        if m:
            cases[m.group(1)] = {"ok": m.group(2) == "ok", "error": None}
    for m in re.finditer(r"---- env_node_conformance::(\S+) stdout ----\n(.*?)(?=\n---- |\nfailures:\n)",
                         proc.stdout, re.S):
        if m.group(1) in cases:
            cases[m.group(1)]["error"] = m.group(2)[:3000]
    if not cases:
        cases["_run"] = {"ok": False, "error": (proc.stdout + proc.stderr)[-3000:]}
    return proc.returncode, cases


def summary(paths, min_delay_ms=None):
    for path in paths:
        records = [json.loads(line) for line in open(path)]
        if not records:
            continue
        print(f"== {path}: {records[0]['at']} to {records[-1]['at']}")
        overlapped = [r for r in records if r.get("lock_after")]
        records = [r for r in records if not r.get("lock_after")]
        if overlapped:
            print(f"left out {len(overlapped)} runs a landing overlapped (lock_after)")
        if min_delay_ms is not None:
            slow = [r for r in records if (delay_ms(r) or 0) >= min_delay_ms]
            print(f"left out {len(records) - len(slow)} runs with an FSEvents delay under {min_delay_ms} ms or no probe")
            records = slow
        timeouts = [r for r in records if r.get("timeout")]
        if timeouts:
            print(f"{len(timeouts)} runs timed out after {TIMEOUT} s, counted as failed: "
                  + ", ".join(f"pair {r['pair']} {r['side']}" for r in timeouts))
        for band in DELAY_BANDS:
            in_band = [r for r in records if band_of(r) == band]
            if not in_band:
                continue
            print(f"-- FSEvents delay (slowest of 10 writes) {band}")
            sides = {}
            for side in ("upstream", "rust"):
                runs = [r for r in in_band if r["side"] == side]
                if not runs:
                    continue
                sides[side] = runs
                failed = [r for r in runs if any(not c["ok"] for c in r["cases"].values())]
                cpus = sorted(r["fseventsd_cpu"] for r in runs if r["fseventsd_cpu"] is not None)
                delays = sorted(d for d in map(delay_ms, runs) if d is not None)
                shown = ["-" if not delays else "lost" if d == float("inf") else f"{d} ms"
                         for d in (delays[len(delays) // 2] if delays else None, delays[-1] if delays else None)]
                print(f"{side}: {len(failed)} of {len(runs)} runs failed; fseventsd CPU median "
                      f"{cpus[len(cpus) // 2] if cpus else '-'}% max {cpus[-1] if cpus else '-'}%; FSEvents delay "
                      f"median {shown[0]} max {shown[1]}")
            # Case by case: failures over the runs that reported the case, per side.
            names = sorted({n for runs in sides.values() for r in runs for n in r["cases"]})
            rows = []
            for name in names:
                cells = []
                for side in ("upstream", "rust"):
                    reported = [r["cases"][name] for r in sides.get(side, []) if name in r["cases"]]
                    failures = sum(not c["ok"] for c in reported)
                    cells.append((failures, f"{failures} of {len(reported)}" if reported else "not run"))
                if any(failures for failures, _ in cells):
                    shown = "(the whole run: no report, a crash or a timeout)" if name == "_run" else name
                    rows.append(f"  {cells[0][1]:>10}  {cells[1][1]:>10}  {shown}")
            if rows:
                print(f"  {'upstream':>10}  {'rust':>10}  failed case")
                print("\n".join(rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--pairs", type=int, default=40)
    parser.add_argument("--stress", type=int, default=0, help="processes that churn files to load fseventsd")
    parser.add_argument("--log", default=os.path.join(tempfile.gettempdir(),
                                                      f"env-watch-compare-{time.strftime('%Y%m%dT%H%M%S')}.jsonl"))
    parser.add_argument("--min-delay-ms", type=int, metavar="MS",
                        help="run only while the FSEvents probe shows a delay of at least MS ms or lost events; with "
                             "--summary, count only such runs")
    parser.add_argument("--summary", nargs="+", metavar="FILE", help="only summarize earlier logs")
    args = parser.parse_args()
    if args.summary:
        summary(args.summary, args.min_delay_ms)
        return
    upstream = os.path.join(MAIN, ".cache/upstream", pin(), "packages/durable")
    if not os.path.isfile(os.path.join(upstream, "../../.built")):
        sys.exit(f"no unpatched upstream build at {upstream}: run scripts/oracle-build.sh --unpatched")
    subprocess.run(["bash", "-c", DEV_ENV + "cargo test -p pi-durable --test pi_durable_upstream --no-run"],
                   cwd=ROOT, check=True)
    names = list_cases(upstream)
    print(f"{len(names)} cases; logging to {args.log}", flush=True)
    churn = tempfile.mkdtemp(prefix="env-watch-compare-churn-") if args.stress else None
    stress = [subprocess.Popen([sys.executable, "-c", STRESS, os.path.join(churn, str(n))])
              for n in range(args.stress)]
    try:
        with open(args.log, "a") as log:
            for pair in range(args.pairs):
                for side in (("upstream", "rust") if pair % 2 == 0 else ("rust", "upstream")):
                    lock_wait = wait_for_land_lock()
                    conditions = sample()
                    while args.min_delay_ms is not None and (delay_ms(conditions) or 0) < args.min_delay_ms:
                        print(f"{time.strftime('%H:%M:%S')} FSEvents {conditions['fsevents_ms']}, under "
                              f"{args.min_delay_ms} ms; probing again in 60 s", flush=True)
                        time.sleep(60)
                        lock_wait += wait_for_land_lock()
                        conditions = sample()
                    record = {"pair": pair, "side": side, "at": time.strftime("%Y-%m-%dT%H:%M:%S"),
                              "lock_wait": lock_wait, "stress": args.stress, **conditions}
                    start = time.time()
                    code, cases = run_upstream(upstream) if side == "upstream" else run_rust(names)
                    if "_run" not in cases:
                        # A selected case the run did not report, passing or failing, counts as a failure.
                        cases.update({n: {"ok": False, "error": "not reported"} for n in names if n not in cases})
                    # A landing that took the lock while this run went on overlapped it; the summary leaves it out.
                    record.update({"exit": code, "timeout": code is None, "secs": round(time.time() - start, 1),
                                   "cases": cases, "lock_after": os.path.isdir(LOCK)})
                    log.write(json.dumps(record) + "\n")
                    log.flush()
                    failed = sorted(n for n, c in cases.items() if not c["ok"])
                    print(f"{record['at']} pair {pair} {side}: fseventsd {record['fseventsd_cpu']}% "
                          f"load {record['load1']} FSEvents {record['fsevents_ms']} failed {failed}", flush=True)
    finally:
        for process in stress:
            process.terminate()
            process.wait()
        if churn:
            shutil.rmtree(churn, ignore_errors=True)
    summary([args.log], args.min_delay_ms)


main()
