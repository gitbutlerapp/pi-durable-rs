#!/usr/bin/env python3
# Reads the output of `cargo test --workspace` and prints passed, failed and ignored counts per test target as JSON,
# for PROGRESS.md's test table. Usage: counts.py <log file>.
import json
import re
import sys

counts = {}
target = None
for line in open(sys.argv[1], errors="replace"):
    # "Running tests/upstream/main.rs (target/debug/.../pi_durable_upstream-<hash>)"; unit tests are named after the crate.
    m = re.search(r"Running (?:unittests )?\S+ \((?:.*/)?([A-Za-z0-9_]+)-[0-9a-f]+\)", line)
    if m:
        target = m.group(1)
        continue
    m = re.search(r"test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored", line)
    if m and target:
        counts[target] = {"passed": int(m.group(1)), "failed": int(m.group(2)), "ignored": int(m.group(3))}
        target = None
print(json.dumps(counts, indent=1, sort_keys=True))
