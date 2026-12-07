# Audit of fix-spawn-cloexec-1 at 6468f4934

Both commits fix the four findings from the spawn-cloexec audit. I found three remaining differences from upstream: two in error texts and one bug. None of them comes from the new `pass_fd` or `get_env` code. I changed nothing and ran no builds.

Answers to the supervisor's four points:
1. The `unsafe` block in `add_chdir` is sound. nix 0.31.4 declares `PosixSpawnFileActions` `#[repr(transparent)]` over the `posix_spawn_file_actions_t` its `init` sets up. Apple's `addchdir_np` copies the path, and it returns the error number directly, which `from_raw_os_error` wraps correctly. It is the only `unsafe` in pi-spawn, and the crate denies `unsafe_code` everywhere else.
2. `resolve_and_spawn` matches libuv's `uv__spawn_resolve_and_spawn` line by line: the EINTR retry, the 255-byte name limit, skipping PATH entries of 1024 bytes or more, an empty entry, a name with `/`, `/usr/bin:/bin` without PATH, and EACCES winning over ENOENT and ENOTDIR. The error messages differ from Node's, as findings 1 and 2 describe.
3. `pass_fd` matches the app's `Wiring` at ed02fe6. Sources at or below the highest target are copied above it first, the copies are dropped once `start` returns, and a passed descriptor stays open under `POSIX_SPAWN_CLOEXEC_DEFAULT`. A number of 2 or less, or one passed twice, fails with `InvalidInput`.
4. The command-fds path is type-correct for Linux by reading its 0.3.3 API. I did not run `cargo check`.

AUDIT: findings
FINDINGS:
- [error-text] crates/pi-durable/src/env/node.rs:2012: upstream's `spawn` throws synchronously for errors other than EACCES, EAGAIN, EMFILE, ENFILE and ENOENT (ENOEXEC, ELOOP, ENOTDIR for a cwd that is a file, ENAMETOOLONG). Node.ts's catch then gives `ExecutionError("spawn_error", "spawn ENOEXEC")`, whose cause has syscall "spawn" and no path. I checked this with Node v24.22.3, which prints "spawn ENOTDIR" and "spawn ENAMETOOLONG". Rust always writes "spawn <program> <CODE>", with path Some(program) and syscall "spawn <program>"
- [error-text] crates/pi-mcp/src/transports/stdio.rs:309: for the same synchronous errors upstream's `start()` rejects with "spawn <CODE>" (syscall "spawn"), and no child exists, so no close event is emitted. Rust rejects with "spawn <command> <CODE>" and always emits close afterwards through `child_close`
- [bug] crates/pi-spawn/src/posix_spawn.rs:206: Node resets every inherited SIG_IGN to SIG_DFL at startup (apart from SIGPIPE and SIGXFSZ), and libuv sets POSIX_SPAWN_SETSIGDEF with a full signal set, so a child starts with every signal at its default. Rust defaults only SIGPIPE, so a signal pi's own launcher ignored (SIGHUP under nohup, SIGINT and SIGQUIT for an `&` job in sh) stays ignored in every exec and MCP child
