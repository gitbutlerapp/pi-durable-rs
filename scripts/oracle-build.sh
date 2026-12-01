#!/usr/bin/env bash
# Builds upstream pi at the pin into <main checkout>/.cache/upstream/<pin>/ for the oracle (oracle/runner.mjs). It
# exports the pin with `git archive` (the only access to ~/code/pi), installs with `npm ci --ignore-scripts`, fetches
# the public model catalogs with pi-ai's hydrate-model-data (no credentials), and builds telemetry, schema, chord,
# codemode, mcp, ai (build:offline) and durable in that order, as upstream's root `build:offline` script does.
#
# Idempotent and shared by every slot: a finished build leaves .built and is skipped next time. A lock directory keeps
# two slots from building at once; a build that stopped half way (no .built) is removed and redone.
# Usage: scripts/oracle-build.sh [--force]
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
main="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
mirror="${PI_MIRROR:-$HOME/code/pi}"
pin="$(sed -n 's/^pin = "\(.*\)"$/\1/p' "$root/tasks.toml" | head -1)"
[[ -n "$pin" ]] || { echo "oracle-build: no pin in $root/tasks.toml"; exit 2; }
cache="$main/.cache/upstream/$pin"
lock="$main/.cache/upstream/$pin.lock"

[[ -n "${PI_PORT_DEV_ENV:-}" ]] || . "$root/scripts/dev-env.sh"

if [[ "${1:-}" == "--force" ]]; then
  rm -f "$cache/.built"
fi
if [[ -f "$cache/.built" ]]; then
  echo "oracle-build: $cache is built"
  exit 0
fi

mkdir -p "$main/.cache/upstream"
# mkdir is atomic; the lock holds the builder's pid so a lock left by a dead process is taken over.
until mkdir "$lock" 2>/dev/null; do
  holder="$(cat "$lock/pid" 2>/dev/null || true)"
  if [[ -n "$holder" ]] && ! kill -0 "$holder" 2>/dev/null; then
    echo "oracle-build: removing the lock of stopped build $holder"
    rm -rf "$lock"
    continue
  fi
  echo "oracle-build: waiting for build ${holder:-?} to finish"
  sleep 10
done
echo $$ > "$lock/pid"
trap 'rm -rf "$lock"' EXIT

# Another slot may have finished while this one waited.
if [[ -f "$cache/.built" ]]; then
  echo "oracle-build: $cache is built"
  exit 0
fi

rm -rf "$cache"
mkdir -p "$cache"
echo "oracle-build: exporting $pin from $mirror"
git -C "$mirror" archive "$pin" | tar -x -C "$cache"

cd "$cache"
echo "oracle-build: npm ci"
npm ci --ignore-scripts --no-audit --no-fund
echo "oracle-build: hydrating model data"
npm --prefix packages/ai run hydrate-model-data
for pkg in telemetry schema chord codemode mcp ai durable; do
  script=build
  [[ "$pkg" == ai ]] && script=build:offline
  echo "oracle-build: building packages/$pkg ($script)"
  npm --prefix "packages/$pkg" run "$script"
done

echo "$pin" > "$cache/.built"
echo "oracle-build: built $cache"
