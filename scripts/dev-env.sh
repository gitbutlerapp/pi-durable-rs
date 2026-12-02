# Puts the flake's dev shell (Rust, Node, Python, SQLite, git) into the current shell. Source it in the repository or a
# slot before any command that needs those tools: `. scripts/dev-env.sh && cargo test ...`. The scripts that need it
# source it themselves. It caches the dev shell's exported variables per flake.nix and flake.lock in the git
# directory, as plain `export` lines that any bash (macOS's 3.2 too) can source in milliseconds; the first run after a
# flake change takes a few seconds.
if [[ -z "${PI_PORT_DEV_ENV:-}" ]]; then
  _dev_root="$(git rev-parse --show-toplevel)"
  _dev_key="$(cat "$_dev_root/flake.nix" "$_dev_root/flake.lock" | shasum -a 256 | cut -c1-16)"
  _dev_cache="$(git rev-parse --path-format=absolute --git-common-dir)/dev-env/$_dev_key.sh"
  if [[ ! -s "$_dev_cache" ]]; then
    mkdir -p "$(dirname "$_dev_cache")"
    # The variables `nix develop` leaves out too (SSL_CERT_FILE would break downloads), plus the build's temp dir.
    nix print-dev-env --json "$_dev_root" | /usr/bin/env python3 -c '
import json, shlex, sys
skip = {"BASHOPTS", "HOME", "NIX_BUILD_TOP", "NIX_ENFORCE_PURITY", "NIX_LOG_FD", "NIX_REMOTE", "OLDPWD", "PPID", "PWD",
        "SHELL", "SHELLOPTS", "SHLVL", "SSL_CERT_FILE", "TEMP", "TEMPDIR", "TERM", "TMP", "TMPDIR", "TZ", "UID", "out", "outputs"}
for name, v in sorted(json.load(sys.stdin)["variables"].items()):
    if v["type"] != "exported" or name in skip:
        continue
    rest = "${" + name + ":+:$" + name + "}" if name in ("PATH", "XDG_DATA_DIRS") else ""
    print("export " + name + "=" + shlex.quote(v["value"]) + rest)
' > "$_dev_cache.$$" && mv "$_dev_cache.$$" "$_dev_cache"
  fi
  . "$_dev_cache"
  # David's cargo fork marks the build units each build uses, so `cargo clean gc` (run hourly on the slots) can drop
  # the stale ones; without it the slots' target dirs grow by about 100 GB a day.
  if [[ -x "$HOME/.local/share/patched-cargo/bin/cargo" ]]; then
    export PATH="$HOME/.local/share/patched-cargo/bin:$PATH"
  fi
  export PI_PORT_DEV_ENV="$_dev_key"
  unset _dev_root _dev_key _dev_cache
fi
