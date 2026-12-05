#!/usr/bin/env bash
# Builds upstream pi at the pin into <main checkout>/.cache/upstream/<key>/ for the oracle (oracle/runner.mjs). It
# exports the pin with `git archive` (the only access to ~/code/pi), applies the TypeScript patches patches/series lists
# (patches/README.md) in its order, installs with `npm ci --ignore-scripts`, fetches
# the public model catalogs with pi-ai's hydrate-model-data (no credentials), and builds telemetry, schema, chord,
# codemode, mcp, ai (build:offline) and durable in that order, as upstream's root `build:offline` script does.
#
# With refs, such as `scripts/oracle-build.sh v1.3.0 v1.6.1`, it builds those upstream tags or commits the same way
# into .cache/upstream/<ref>/ instead of the pin. scripts/make-fixture-dbs.sh uses the release builds to write the
# fixture databases of older schema versions. Each ref builds the packages its own root `build:offline` script lists,
# in that order, up to durable and without tui: at the pin that is the list above, and v1.3.0 has no schema package
# and builds chord first.
#
# The key is the pin when the series lists no patch, else `<pin>-patched-<hash of the listed patches>`
# (scripts/oracle-cache.sh, which crates/pi-oracle follows). `--unpatched` builds the pin without patches into
# .cache/upstream/<pin>/, for the sync's checks against upstream as it is; `--series FILE` builds the pin with the
# patches another series file lists, such as every patch at once. Refs are always built without patches.
#
# Idempotent and shared by every slot: a finished build leaves .built and is skipped next time. A lock directory per
# key keeps two slots from building it at once; a build that stopped half way (no .built) is removed and redone.
# Usage: scripts/oracle-build.sh [--force] [--unpatched | --series FILE] [ref...]
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
main="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
mirror="${PI_MIRROR:-$HOME/code/pi}"
pin="$(sed -n '/^\[pin\]/,/^\[/s/^commit = "\(.*\)"$/\1/p' "$root/sync/state.toml" | head -1)"
[[ -n "$pin" ]] || { echo "oracle-build: no pin in $root/sync/state.toml"; exit 2; }

[[ -n "${PI_PORT_DEV_ENV:-}" ]] || . "$root/scripts/dev-env.sh"

force=0
patch_options=()
refs=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --force) force=1 ;;
    --unpatched) patch_options+=(--unpatched) ;;
    --series) patch_options+=(--series "${2:?--series needs a file}"); shift ;;
    *) refs+=("$1") ;;
  esac
  shift
done

# Builds one ref into .cache/upstream/<key>/, with the patch files after the key applied in order. It runs in a
# subshell, so its lock trap and its cd stay its own.
build() (
  ref="$1"
  key="$2"
  shift 2
  patches=("$@")
  cache="$main/.cache/upstream/$key"
  lock="$main/.cache/upstream/$key.lock"

  if [[ "$force" == 1 ]]; then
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
    echo "oracle-build: waiting for build ${holder:-?} of $ref to finish"
    sleep 10
  done
  echo "$BASHPID" > "$lock/pid"
  trap 'rm -rf "$lock"' EXIT

  # Another slot may have finished while this one waited.
  if [[ -f "$cache/.built" ]]; then
    echo "oracle-build: $cache is built"
    exit 0
  fi

  rm -rf "$cache"
  mkdir -p "$cache"
  echo "oracle-build: exporting $ref from $mirror"
  git -C "$mirror" archive "$ref" | tar -x -C "$cache"

  cd "$cache"
  # The patches, each without fuzz: one that no longer applies is fixed in patches/ts/, never applied loosely.
  for patch_file in ${patches[@]+"${patches[@]}"}; do
    echo "oracle-build: applying $(basename "$patch_file")"
    patch -p1 -F0 -s --batch --forward --no-backup-if-mismatch -r - -i "$patch_file"
    mkdir -p .patches
    cp "$patch_file" .patches/
  done
  # The packages of the root build:offline script ("cd packages/X && ...", "cd ../Y && ..."), in its order, up to
  # durable, without tui.
  packages="$(node -e '
    const script = require("./package.json").scripts["build:offline"];
    const names = [...script.matchAll(/cd (?:packages\/|\.\.\/)([a-z-]+)/g)].map((match) => match[1]);
    const upTo = names.slice(0, names.indexOf("durable") + 1).filter((name) => name !== "tui");
    if (!upTo.includes("durable")) throw new Error("build:offline does not build durable");
    console.log(upTo.join(" "));
  ')"
  echo "oracle-build: npm ci"
  npm ci --ignore-scripts --no-audit --no-fund
  echo "oracle-build: hydrating model data"
  npm --prefix packages/ai run hydrate-model-data
  for pkg in $packages; do
    script=build
    [[ "$pkg" == ai ]] && script=build:offline
    echo "oracle-build: building packages/$pkg ($script)"
    npm --prefix "packages/$pkg" run "$script"
  done

  echo "$ref" > "$cache/.built"
  echo "oracle-build: built $cache"
)

if [[ ${#refs[@]} -eq 0 ]]; then
  cache="$(PI_ORACLE_CACHE='' "$root/scripts/oracle-cache.sh" ${patch_options[@]+"${patch_options[@]}"})"
  patch_files=()
  while IFS= read -r file; do patch_files+=("$file"); done \
    < <("$root/scripts/oracle-cache.sh" ${patch_options[@]+"${patch_options[@]}"} --patches)
  build "$pin" "$(basename "$cache")" ${patch_files[@]+"${patch_files[@]}"}
else
  [[ ${#patch_options[@]} -eq 0 ]] || { echo "oracle-build: --unpatched and --series are for the pin, not refs"; exit 2; }
  for ref in "${refs[@]}"; do
    build "$ref" "$ref"
  done
fi
