#!/usr/bin/env bash
# The golden read (PLAN.md section 5, "Storage compatibility suite"): TypeScript at the pin and Rust read a copy of the
# agent app's database through their Storage interfaces and must write the same JSON lines.
#
# 1. Copies the app database to <main checkout>/.cache/agent-copy.sqlite with the SQLite backup API over a read-only
#    connection, the only way the port opens it (RUNBOOK.md, "Guardrails"). A copy taken today is reused.
#    GOLDEN_READ_DB=<file> reads that file instead, such as a fixture database.
# 2. Writes the plan of reads at earlier points from the copy (oracle/golden-read.mjs says what it holds), then makes
#    two copies of the copy.
# 3. TypeScript (oracle/golden-read.mjs) opens one, which migrates it to schema v3, and dumps it; Rust
#    (crates/pi-durable/examples/golden_read.rs) opens the other and dumps the same reads. The dumps must be the same
#    bytes; on a difference it prints the first differing lines of each.
# 4. Rust reads every stored entry, task, submission, conversation and document record, and every value of a built-in
#    document (each stored base, each current value and each value at the plan's revision seqs, the last two replayed
#    from a base and its deltas), into its typed Rust shape, writes it back and checks it gives the same text byte for
#    byte.
#    It prints every failure grouped by record type, kind and cause; a document value or entry datum that reads but
#    would write back differently is only reported, since Rust never writes those back typed. Step 5 checks the bytes
#    Rust writes for those.
# 5. The golden write: scripts/golden-write.py builds write programs from the copy (each pi.agent life as the
#    `configure()` calls that set its fields in the app's order, each stored usage through `recordUsage()`, and the
#    app's entries of every kind and key layout through `tx.appendEntry()`), and TypeScript
#    (oracle/golden-write.mjs) and Rust (golden_read.rs `write`) run them through their Session and Harness functions on
#    fresh files. The rows they store must be the same bytes. Then it lists the key layouts of the copy's built-in
#    documents and entries that neither the golden write nor a scenario (fixtures/scenarios, whose `harness` check
#    compares Rust's run with TypeScript's byte for byte) compares; that list does not fail the check.
#
# TypeScript also prints to stderr what the port would not expect (lone surrogates, record kinds outside pi's
# built-ins and the app's `app.` namespace) as "surprise" lines.
#
# Slow (minutes) and needs the app database, so it is not part of landing. Exits non-zero on any difference.
# Usage: scripts/golden-read.sh   (GOLDEN_READ_KEEP=1 keeps the work directory under .cache/golden-read/)
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
main="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
pin="$(sed -n '/^\[pin\]/,/^\[/s/^commit = "\(.*\)"$/\1/p' "$root/sync/state.toml" | head -1)"
# The pin with the patches of patches/series (scripts/oracle-cache.sh); PI_ORACLE_CACHE picks another build.
cache="$("$root/scripts/oracle-cache.sh")"
app_db="$HOME/Library/Application Support/Agent/instances/main/server/agent.sqlite"
copy="$main/.cache/agent-copy.sqlite"

[[ -n "${PI_PORT_DEV_ENV:-}" ]] || . "$root/scripts/dev-env.sh"
"$root/scripts/oracle-build.sh" > /dev/null

if [[ -n "${GOLDEN_READ_DB:-}" ]]; then
  copy="$GOLDEN_READ_DB"
elif [[ -f "$copy" && "$(date -r "$copy" +%F)" == "$(date +%F)" ]]; then
  echo "golden-read: using today's copy $copy"
else
  [[ -f "$app_db" ]] || { echo "golden-read: no app database at $app_db"; exit 2; }
  echo "golden-read: copying the app database to $copy"
  mkdir -p "$main/.cache"
  rm -f "$copy.tmp"
  sqlite3 "file:$app_db?mode=ro" ".backup '$copy.tmp'"
  mv "$copy.tmp" "$copy"
fi

work="$main/.cache/golden-read"
rm -rf "$work"
mkdir -p "$work"
[[ -n "${GOLDEN_READ_KEEP:-}" ]] || trap 'rm -rf "$work"' EXIT

python3 - "$copy" "$work/plan.json" <<'EOF'
# The plan of reads at earlier points, from the copy before either side migrates it (oracle/golden-read.mjs).
import json, sqlite3, sys
from collections import defaultdict

database, out = sys.argv[1:]
db = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
next_seq = db.execute("SELECT next_seq FROM durable_metadata").fetchone()[0]
last = next_seq - 1
seqs = sorted({max(1, round(i * last / 50)) for i in range(1, 51)}) if last > 0 else []
points = defaultdict(set)
for owner, created, retired in db.execute(
    "SELECT owner_id, created_at, retired_at FROM documents WHERE scope_kind IN ('task', '\"task\"')"
):
    end = retired if retired is not None else next_seq
    points[owner].update({created, end - 1})
    if retired is not None:
        points[owner].add(retired)
revisions = defaultdict(list)
for document, seq in db.execute("SELECT document_id, seq FROM document_revisions ORDER BY document_id, seq"):
    revisions[document].append(seq)
plan = {
    "nextSeq": next_seq,
    "seqs": seqs,
    "taskScopes": [[owner, sorted(points[owner])] for owner in sorted(points)],
    "revisions": [[document, seqs] for document, seqs in revisions.items()],
}
with open(out, "w") as file:
    json.dump(plan, file)
print(
    f"golden-read: plan: {len(seqs)} seqs up to {last}, {len(plan['taskScopes'])} task scopes, "
    f"{sum(len(s) for s in revisions.values())} revisions of {len(revisions)} documents"
)
EOF

echo "golden-read: copying the copy twice"
cp "$copy" "$work/typescript.sqlite"
cp "$copy" "$work/rust.sqlite"

echo "golden-read: building the Rust reader"
cargo build -q -p pi-durable --example golden_read
reader="$root/target/debug/examples/golden_read"

start=$SECONDS
echo "golden-read: TypeScript reads its copy"
node "$root/oracle/golden-read.mjs" "$cache" "$work/typescript.sqlite" "$work/plan.json" "$work/typescript.jsonl" &
typescript=$!
echo "golden-read: Rust reads its copy"
"$reader" dump "$work/rust.sqlite" "$work/plan.json" "$work/rust.jsonl" &
rust=$!
status=0
wait "$typescript" || { echo "golden-read: TypeScript failed"; status=1; }
wait "$rust" || { echo "golden-read: Rust failed"; status=1; }
echo "golden-read: both read in $((SECONDS - start))s: $(wc -l < "$work/typescript.jsonl") lines from TypeScript, $(wc -l < "$work/rust.jsonl") from Rust"

if [[ $status == 0 ]]; then
  if cmp -s "$work/typescript.jsonl" "$work/rust.jsonl"; then
    echo "golden-read: the dumps are the same ($(wc -c < "$work/rust.jsonl") bytes)"
  else
    status=1
    line="$(cmp "$work/typescript.jsonl" "$work/rust.jsonl" | sed -n 's/.* line \([0-9]*\).*/\1/p')"
    line="${line:-1}"
    echo "golden-read: the dumps differ from line $line on (lines $line to $((line + 4)), cut at 3000 characters)"
    echo "TypeScript:"
    sed -n "${line},$((line + 4))p" "$work/typescript.jsonl" | cut -c1-3000
    echo "Rust:"
    sed -n "${line},$((line + 4))p" "$work/rust.jsonl" | cut -c1-3000
  fi
fi

echo "golden-read: Rust reads every stored record into its typed shape"
"$reader" typed "$work/rust.sqlite" "$work/plan.json" || status=1

echo "golden-read: the golden write"
python3 "$root/scripts/golden-write.py" programs "$copy" "$work/programs.json"
node "$root/oracle/golden-write.mjs" "$cache" "$work/programs.json" "$work/write-typescript.sqlite" \
  "$work/write-typescript.jsonl" &
typescript=$!
"$reader" write "$work/programs.json" "$work/write-rust.sqlite" "$work/write-rust.jsonl" &
rust=$!
written=0
wait "$typescript" || { echo "golden-read: TypeScript failed to write"; written=1; }
wait "$rust" || { echo "golden-read: Rust failed to write"; written=1; }
if [[ $written == 0 ]]; then
  if cmp -s "$work/write-typescript.jsonl" "$work/write-rust.jsonl"; then
    echo "golden-read: Rust and TypeScript wrote the same bytes ($(wc -l < "$work/write-rust.jsonl") rows)"
    python3 "$root/scripts/golden-write.py" coverage "$copy" "$root/fixtures/scenarios/expected" \
      "$work/write-typescript.jsonl"
  else
    written=1
    line="$(cmp "$work/write-typescript.jsonl" "$work/write-rust.jsonl" | sed -n 's/.* line \([0-9]*\).*/\1/p')"
    line="${line:-1}"
    echo "golden-read: the written rows differ from line $line on (cut at 3000 characters)"
    echo "TypeScript:"
    sed -n "${line},$((line + 2))p" "$work/write-typescript.jsonl" | cut -c1-3000
    echo "Rust:"
    sed -n "${line},$((line + 2))p" "$work/write-rust.jsonl" | cut -c1-3000
  fi
fi
[[ $written == 0 ]] || status=1

if [[ $status == 0 ]]; then
  echo "golden-read: PASSED"
else
  echo "golden-read: FAILED"
fi
exit $status
