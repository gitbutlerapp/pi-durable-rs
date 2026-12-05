#!/usr/bin/env bash
# Records every scenario (fixtures/scenarios/<name>.json) on upstream TypeScript at the pin, with the app's patches
# that patches/series applies (patches/README.md), with
# oracle/run-scenario.mjs, into fixtures/scenarios/expected/<name>/. Each scenario runs twice and must give the same
# files both times, so a recording never depends on timing. Needs the oracle build (scripts/oracle-build.sh).
# Usage: scripts/record-scenarios.sh [name ...]   (default: every scenario; expected files of removed scenarios go)
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
main="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
pin="$(sed -n '/^\[pin\]/,/^\[/s/^commit = "\(.*\)"$/\1/p' "$root/sync/state.toml" | head -1)"
# The pin with the patches of patches/series (scripts/oracle-cache.sh); PI_ORACLE_CACHE picks another build.
cache="$("$root/scripts/oracle-cache.sh")"
[[ -n "${PI_PORT_DEV_ENV:-}" ]] || . "$root/scripts/dev-env.sh"
[[ -f "$cache/.built" ]] || { echo "record-scenarios: no upstream build at $cache; run scripts/oracle-build.sh"; exit 2; }

dir="$root/fixtures/scenarios"
if [[ $# -gt 0 ]]; then
  names=("$@")
else
  names=()
  for file in "$dir"/*.json; do names+=("$(basename "$file" .json)"); done
  # Expected files of scenarios that no longer exist.
  if [[ -d "$dir/expected" ]]; then
    for old in "$dir/expected"/*/; do
      [[ -d "$old" ]] || continue
      name="$(basename "$old")"
      [[ -f "$dir/$name.json" ]] || { echo "record-scenarios: removing expected/$name"; rm -rf "$old"; }
    done
  fi
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

record() {
  local name="$1"
  local a="$work/$name/a" b="$work/$name/b"
  if ! node "$root/oracle/run-scenario.mjs" "$cache" "$dir/$name.json" "$a" 2> "$work/$name.log" ||
    ! node "$root/oracle/run-scenario.mjs" "$cache" "$dir/$name.json" "$b" 2>> "$work/$name.log"; then
    echo "FAILED $name"
    sed 's/^/  /' "$work/$name.log"
    return 1
  fi
  if ! diff -rq "$a" "$b" > /dev/null; then
    echo "NONDETERMINISTIC $name"
    diff -r "$a" "$b" | head -5 | cut -c1-300 | sed 's/^/  /'
    return 1
  fi
  rm -rf "$dir/expected/$name"
  mkdir -p "$dir/expected"
  mv "$a" "$dir/expected/$name"
  echo "recorded $name"
}
export -f record
export root cache dir work

printf '%s\n' "${names[@]}" | xargs -P "${PI_SCENARIOS_JOBS:-8}" -I{} bash -c 'record "$@"' _ {}
