#!/usr/bin/env bash
# Prints where the oracle's build of the pin lives: <main checkout>/.cache/upstream/<key>/. The build is upstream at the
# pin plus the TypeScript patches that patches/series lists, in its order (patches/README.md). The key is the pin when
# the series lists none, else `<pin>-patched-<hash>`, where the hash is the first 12 hex digits of the SHA-256 of each
# listed patch's name, a newline and its bytes, in series order. crates/pi-oracle (`default_cache`) computes the same
# key, so a slot whose series adds a patch gets a build of its own and main keeps its build.
#
# PI_ORACLE_CACHE, when set, is printed as it is, as pi-oracle uses it.
#
# Usage: scripts/oracle-cache.sh [--unpatched | --series FILE] [--patches]
#   --unpatched   the pin without patches (the sync's own checks against upstream as it is)
#   --series FILE another series file, such as one listing every patch
#   --patches     print the patch files to apply, one per line, in order, instead of the directory
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
main="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
pin="$(sed -n '/^\[pin\]/,/^\[/s/^commit = "\(.*\)"$/\1/p' "$root/sync/state.toml" | head -1)"
[[ -n "$pin" ]] || { echo "oracle-cache: no pin in $root/sync/state.toml" >&2; exit 2; }

series="$root/patches/series"
unpatched=0
list=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --unpatched) unpatched=1 ;;
    --series) series="${2:?--series needs a file}"; shift ;;
    --patches) list=1 ;;
    *) echo "oracle-cache: unknown argument $1" >&2; exit 2 ;;
  esac
  shift
done

# The series: one patch file name of patches/ts/ per line; `#` starts a comment; blank lines are skipped.
names=()
if [[ "$unpatched" == 0 && -f "$series" ]]; then
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%%#*}"
    line="$(printf '%s' "$line" | tr -d '[:space:]')"
    [[ -n "$line" ]] || continue
    [[ -f "$root/patches/ts/$line" ]] || { echo "oracle-cache: $series lists $line, which patches/ts/ lacks" >&2; exit 2; }
    names+=("$line")
  done < "$series"
fi

if [[ "$list" == 1 ]]; then
  for name in ${names[@]+"${names[@]}"}; do echo "$root/patches/ts/$name"; done
  exit 0
fi

if [[ -n "${PI_ORACLE_CACHE:-}" ]]; then
  echo "$PI_ORACLE_CACHE"
  exit 0
fi

if [[ ${#names[@]} -eq 0 ]]; then
  echo "$main/.cache/upstream/$pin"
else
  hash="$(for name in "${names[@]}"; do printf '%s\n' "$name"; cat "$root/patches/ts/$name"; done | sha256sum | cut -c1-12)"
  echo "$main/.cache/upstream/$pin-patched-$hash"
fi
