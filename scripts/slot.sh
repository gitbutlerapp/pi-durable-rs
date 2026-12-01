#!/usr/bin/env bash
# Puts this slot on the task's branch: continues task/<id> if an earlier attempt left it, else creates it from main.
# Never destroys work: leftovers of the slot's previous task are committed on that task's branch first.
# Run it in the slot: scripts/slot.sh <task id>.
set -euo pipefail

id="${1:?usage: scripts/slot.sh <task id>}"
slot="$(git rev-parse --show-toplevel)"
main="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
branch="task/$id"
[[ "$slot" != "$main" ]] || { echo "run slot.sh in a slot (~/code/pi-durable-rust-slots/slot-K), not in the main checkout"; exit 2; }

# A rebase or merge left half done by a crashed agent is aborted; the branch keeps its commits.
git rebase --abort 2>/dev/null || true
git merge --abort 2>/dev/null || true

current="$(git branch --show-current)"
if [[ -n "$(git status --porcelain)" ]]; then
  if [[ -n "$current" ]]; then
    git add -A && git commit -qm "wip: left in the slot by an earlier agent"
  else
    git stash push -q -u -m "left on a detached slot $(date -Iseconds)" && echo "saved leftovers of a detached slot in the stash"
  fi
fi

# A branch can be checked out in one worktree only; another slot holding it is detached first (its work is committed).
holder="$(git worktree list --porcelain | awk -v b="refs/heads/$branch" '/^worktree /{w=substr($0,10)} $0=="branch "b{print w}')"
if [[ -n "$holder" && "$holder" != "$slot" ]]; then
  if [[ -n "$(git -C "$holder" status --porcelain)" ]]; then
    git -C "$holder" add -A && git -C "$holder" commit -qm "wip: left in another slot"
  fi
  git -C "$holder" checkout -q --detach
fi

if git show-ref -q --verify "refs/heads/$branch"; then
  git checkout -q "$branch"
  echo "continuing $branch ($(git rev-list --count main..HEAD) commits ahead of main, $(git rev-list --count HEAD..main) behind)"
  echo "to take main's newest work: git rebase main"
else
  git checkout -q -b "$branch" main
  echo "created $branch from main $(git rev-parse --short main)"
fi
