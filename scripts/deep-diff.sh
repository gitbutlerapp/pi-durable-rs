#!/usr/bin/env bash
# Runs every differential test target (a [[test]] named <crate>_diff in crates/*/Cargo.toml) with PROPTEST_CASES=100000,
# where landing runs them with each target's default (2000 for most). It finds the targets itself, so a diff task that
# adds one needs no change here. Slow (minutes per target) and not part of landing.
#
# Usage: scripts/deep-diff.sh [target...]   e.g. scripts/deep-diff.sh pi_schema_diff chord_diff
# PROPTEST_CASES in the environment overrides 100000. Exits non-zero if any target fails, after running all of them.
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
[[ -n "${PI_PORT_DEV_ENV:-}" ]] || . "$root/scripts/dev-env.sh"
cd "$root"

cases="${PROPTEST_CASES:-100000}"
wanted=("$@")

# "<crate> <target>" per differential target, in crate order.
targets=()
for manifest in crates/*/Cargo.toml; do
  crate="$(sed -n 's/^name = "\(.*\)"$/\1/p' "$manifest" | head -1)"
  while read -r target; do
    [[ -n "$target" ]] && targets+=("$crate $target")
  done < <(sed -n 's/^name = "\(.*_diff\)"$/\1/p' "$manifest")
done

failed=()
ran=0
for entry in "${targets[@]}"; do
  read -r crate target <<<"$entry"
  if [[ ${#wanted[@]} -gt 0 && ! " ${wanted[*]} " =~ " $target " ]]; then
    continue
  fi
  ran=$((ran + 1))
  echo "== $target (-p $crate, PROPTEST_CASES=$cases)"
  if ! PROPTEST_CASES="$cases" cargo test -p "$crate" --test "$target"; then
    failed+=("$target")
  fi
done

if [[ $ran -eq 0 ]]; then
  echo "deep-diff: no differential target matches: ${wanted[*]}"
  exit 2
fi
if [[ ${#failed[@]} -gt 0 ]]; then
  echo "deep-diff: failed: ${failed[*]}"
  exit 1
fi
echo "deep-diff: $ran targets passed with PROPTEST_CASES=$cases"
