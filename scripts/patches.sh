#!/usr/bin/env bash
# Checks the app's TypeScript patches of patches/ts/ (patches/README.md) against upstream at the pin, without building.
#
#   check            Each patch applies to the pin's packages/durable/src after the patches its `Needs:` line names;
#                    patches/series and patches/series-all apply in their order; and every subset of series-all that
#                    holds the patches its members need applies in series-all order. All with `patch -p1 -F0`: no fuzz,
#                    as scripts/oracle-build.sh applies them.
#   check-orders     As check, plus every order of every such subset that keeps each patch after the ones it needs,
#                    since d1-patch tasks may add their patches to patches/series in any such order.
#   tree <dir> [--series FILE]
#                    Writes the pin's packages/durable/src into <dir> with the patches of patches/series (or FILE)
#                    applied, to read or diff the patched TypeScript.
#   vitest <report.json> [--series FILE | --unpatched]
#                    Runs upstream's durable tests (vitest, default config) on the pin's TypeScript with the patches of
#                    patches/series (or FILE) applied, in a copy of the unpatched oracle build, and writes vitest's JSON
#                    report. scripts/patch-cases.py turns such reports into patches/cases.toml.
#   compare-app      Diffs the dist of the oracle's build with every patch (scripts/oracle-build.sh --series
#                    patches/series-all) against the build of the pin, and compares the changed lines with the agent
#                    app's dist patch (~/code/agent/server/patches/pi-durable.patch, read only). Prints the lines that
#                    differ beyond indentation; patches/README.md lists the expected ones.
#
# Usage: scripts/patches.sh check | check-orders | tree <dir> [--series FILE] | vitest <report.json> [...] | compare-app
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
mirror="${PI_MIRROR:-$HOME/code/pi}"
pin="$(sed -n '/^\[pin\]/,/^\[/s/^commit = "\(.*\)"$/\1/p' "$root/sync/state.toml" | head -1)"
[[ -n "${PI_PORT_DEV_ENV:-}" ]] || . "$root/scripts/dev-env.sh"
cmd="${1:?usage: patches.sh check | check-orders | tree <dir> [--series FILE] | compare-app}"
shift

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# The pin's durable sources, exported once (the only access to ~/code/pi is git).
pristine="$work/pristine"
mkdir -p "$pristine"
git -C "$mirror" archive "$pin" packages/durable/src | tar -x -C "$pristine"

case "$cmd" in
  check | check-orders)
    python3 - "$root" "$pristine" "$work/tree" "$cmd" <<'EOF'
import itertools, shutil, subprocess, sys
from pathlib import Path

root, pristine, tree, cmd = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), sys.argv[4]
ts = root / "patches" / "ts"

def series(path):
    if not path.exists():
        return []
    names = [line.split("#")[0].strip() for line in path.read_text().splitlines()]
    return [name for name in names if name]

patches = sorted(p.name for p in ts.glob("*.patch"))
needs = {}
for name in patches:
    line = next((l for l in (ts / name).read_text().splitlines() if l.startswith("Needs:")), None)
    if line is None:
        sys.exit(f"patches/ts/{name} has no `Needs:` line")
    needs[name] = line[len("Needs:"):].split()
    for need in needs[name]:
        if need not in patches:
            sys.exit(f"patches/ts/{name} needs {need}, which patches/ts/ lacks")

def apply(order):
    # The pin with `order` applied; the name of the first patch that does not apply, or None.
    shutil.rmtree(tree, ignore_errors=True)
    shutil.copytree(pristine, tree, symlinks=True)
    for name in order:
        r = subprocess.run(
            ["patch", "-p1", "-F0", "-s", "--batch", "--forward", "--no-backup-if-mismatch", "-r", "-", "-i", str(ts / name)],
            cwd=tree, capture_output=True, text=True,
        )
        if r.returncode != 0:
            return f"{name}: {(r.stdout + r.stderr).strip()[:400]}"
    return None

def closed(order):
    return all(need in order[: order.index(name)] for name in order for need in needs[name])

failures = []
def check(label, order):
    problem = apply(order)
    if problem is not None:
        failures.append(f"{label} ({' '.join(order) or 'none'}): {problem}")

def with_needs(name, seen=()):
    out = []
    for need in needs[name]:
        if need in seen:
            sys.exit(f"patches/ts/{name}: a cycle of needs")
        out += [n for n in with_needs(need, seen + (name,)) if n not in out]
    return out + [name]

for name in patches:
    check(f"{name} on the patches it needs", with_needs(name))
for label, path in (("patches/series", root / "patches" / "series"), ("patches/series-all", root / "patches" / "series-all")):
    order = series(path)
    missing = [name for name in order if name not in patches]
    if missing:
        failures.append(f"{label} lists {', '.join(missing)}, which patches/ts/ lacks")
        continue
    if not closed(order):
        failures.append(f"{label} lists a patch before one it needs")
    check(label, order)
everything = series(root / "patches" / "series-all")
if sorted(everything) != patches:
    failures.append("patches/series-all does not list every patch of patches/ts/ once")
tried = 0
for size in range(1, len(everything) + 1):
    for subset in itertools.combinations(everything, size):
        if not closed(list(subset)):
            continue
        orders = itertools.permutations(subset) if cmd == "check-orders" else [subset]
        for order in orders:
            if closed(list(order)):
                tried += 1
                check("subset", list(order))
for failure in failures:
    print(f"FAIL {failure}")
print(f"patches: {len(patches)} patches, {tried} orders of subsets tried, {len(failures)} failures")
sys.exit(1 if failures else 0)
EOF
    ;;
  tree)
    dir="${1:?usage: patches.sh tree <dir> [--series FILE]}"
    shift
    [[ ! -e "$dir" ]] || { echo "patches: $dir exists"; exit 2; }
    mkdir -p "$dir"
    cp -R "$pristine/." "$dir/"
    while IFS= read -r file; do
      patch -d "$dir" -p1 -F0 -s --batch --forward --no-backup-if-mismatch -r - -i "$file"
    done < <(PI_ORACLE_CACHE='' "$root/scripts/oracle-cache.sh" "$@" --patches)
    echo "patches: wrote $dir"
    ;;
  vitest)
    report="${1:?usage: patches.sh vitest <report.json> [--series FILE | --unpatched]}"
    shift
    [[ "$report" == /* ]] || report="$PWD/$report"
    plain="$(PI_ORACLE_CACHE='' "$root/scripts/oracle-cache.sh" --unpatched)"
    [[ -f "$plain/.built" ]] || { echo "patches: no build at $plain; run scripts/oracle-build.sh --unpatched"; exit 2; }
    copy="$work/build"
    # A clone of the build where the file system has them (APFS), else a plain copy.
    /bin/cp -cR "$plain" "$copy" 2> /dev/null || cp -R "$plain" "$copy"
    rm -rf "$copy/packages/durable/src"
    cp -R "$pristine/packages/durable/src" "$copy/packages/durable/src"
    while IFS= read -r file; do
      echo "patches: applying $(basename "$file")"
      patch -d "$copy" -p1 -F0 -s --batch --forward --no-backup-if-mismatch -r - -i "$file"
    done < <(PI_ORACLE_CACHE='' "$root/scripts/oracle-cache.sh" "$@" --patches)
    # vitest resolves the packages' "source" condition, so the tests run the patched TypeScript, not the build's dist.
    (cd "$copy/packages/durable" && npx vitest --run --reporter=json --outputFile="$report" > "$work/vitest.log" 2>&1) || true
    [[ -s "$report" ]] || { tail -20 "$work/vitest.log"; echo "patches: vitest wrote no report"; exit 1; }
    echo "patches: wrote $report"
    ;;
  compare-app)
    app_patch="${PI_APP_PATCH:-$HOME/code/agent/server/patches/pi-durable.patch}"
    plain="$(PI_ORACLE_CACHE='' "$root/scripts/oracle-cache.sh" --unpatched)/packages/durable/dist"
    patched="$(PI_ORACLE_CACHE='' "$root/scripts/oracle-cache.sh" --series "$root/patches/series-all")/packages/durable/dist"
    for dir in "$plain" "$patched"; do
      [[ -d "$dir" ]] || { echo "patches: no build at $dir; run scripts/oracle-build.sh (--series patches/series-all)"; exit 2; }
    done
    files="$(grep '^+++ new/dist/' "$app_patch" | sed 's|^+++ new/dist/||')"
    for file in $files; do
      diff -u --label "orig/dist/$file" --label "new/dist/$file" "$plain/$file" "$patched/$file" || true
    done > "$work/ours.patch"
    # The changed lines of each, without indentation, as the formatter of the app's dist and of the TypeScript differ.
    changed() { grep -E '^[-+]' "$1" | grep -vE '^(\+\+\+|---) ' | sed -E 's/^([-+])[[:space:]]+/\1/'; }
    if diff <(changed "$app_patch") <(changed "$work/ours.patch"); then
      echo "patches: the patched build changes the dist as the app's patch does"
    else
      echo "patches: the lines above differ (<: the app's patch, >: the patched build); patches/README.md lists the expected ones"
    fi
    ;;
  *)
    echo "patches: unknown command $cmd"
    exit 2
    ;;
esac
