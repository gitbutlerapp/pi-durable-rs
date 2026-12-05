#!/usr/bin/env bash
# Reads upstream pi at the pinned commit without touching the mirror's checkout: show a file, list a directory, grep,
# or show the log. The pin comes from sync/state.toml. Usage: scripts/upstream.sh show|ls|grep|log [args].
# `status` lists the upstream commits after the pin as the sync sees them, and `copies` checks the partial rows of
# sync/paths.toml (scripts/sync-status.py).
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
mirror="${PI_MIRROR:-$HOME/code/pi}"
pin="$(sed -n '/^\[pin\]/,/^\[/s/^commit = "\(.*\)"$/\1/p' "$root/sync/state.toml" | head -1)"
cmd="${1:?usage: upstream.sh show <path> | ls <dir> | grep <pattern> [path] | log [path] | status [--from <commit>] [--to <ref>] | copies}"
shift
case "$cmd" in
  show) git -C "$mirror" show "$pin:${1:?path}" ;;
  ls) git -C "$mirror" ls-tree -r --name-only "$pin" -- "${1:-.}" ;;
  grep) git -C "$mirror" grep -n -e "${1:?pattern}" "$pin" -- "${2:-packages}" | sed "s/^$pin://" ;;
  log) git -C "$mirror" log --oneline -n 30 "$pin" -- "${1:-.}" ;;
  pin) echo "$pin" ;;
  status) exec python3 "$root/scripts/sync-status.py" status "$@" ;;
  copies) exec python3 "$root/scripts/sync-status.py" check ;;
  *) echo "unknown command $cmd"; exit 2 ;;
esac
