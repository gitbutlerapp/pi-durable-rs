#!/usr/bin/env bash
# Writes the fixture databases of crates/pi-durable/tests/compat/fixture_dbs.rs: fixtures/db/v1.sqlite with upstream
# v1.3.0 (schema v1), v2.sqlite with v1.6.1 (schema v2) and v3.sqlite with the pin (schema v3), each by
# oracle/make-fixture-db.mjs on that release's build, which scripts/oracle-build.sh makes first.
#
# Run it again only when a fixture has to change, such as for a new schema version (PLAN.md section 10: a
# format-sensitive change gets a new fixture database and goes to David).
# Usage: scripts/make-fixture-dbs.sh
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
main="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
pin="$(sed -n '/^\[pin\]/,/^\[/s/^commit = "\(.*\)"$/\1/p' "$root/sync/state.toml" | head -1)"

[[ -n "${PI_PORT_DEV_ENV:-}" ]] || . "$root/scripts/dev-env.sh"

"$root/scripts/oracle-build.sh" "$pin" v1.3.0 v1.6.1
mkdir -p "$root/fixtures/db"
for pair in "v1:v1.3.0" "v2:v1.6.1" "v3:$pin"; do
  name="${pair%%:*}"
  ref="${pair#*:}"
  echo "make-fixture-dbs: fixtures/db/$name.sqlite from $ref"
  node "$root/oracle/make-fixture-db.mjs" "$main/.cache/upstream/$ref" "$root/fixtures/db/$name.sqlite"
done
