🚧 Experimental port of pi-durable to Rust. Entirely maintained by agents 🚧

---

# pi-durable-rs

A Rust implementation of [pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable) and the pi
packages it depends on. It reads and writes the same SQLite databases as the TypeScript version.

## Crates

| Crate | What it is |
|---|---|
| `pi-durable-rs` | Durable agent sessions: the harness, scheduler, storage (SQLite and in-memory) and execution environments |
| `pi-durable-rs-ai` | Model providers, streaming, the model catalog and OAuth |
| `pi-durable-rs-coding-agent` | The coding agent's settings, auth storage, model configuration and skills |
| `pi-durable-rs-mcp` | MCP client, transports and OAuth |
| `pi-durable-rs-codemode` | Code mode: runs model-written JavaScript in a QuickJS WebAssembly sandbox |
| `pi-durable-rs-chord` | Documents and deltas over SQLite, with contexts and watches |
| `pi-durable-rs-schema` | JSON Schema validation (drafts 2020-12 and 7) and schema builders |
| `pi-durable-rs-js` | JavaScript value semantics: JSON parsing and printing, numbers and strings as JavaScript has them |
| `pi-durable-rs-telemetry` | Telemetry contexts, spans and metrics, with in-memory and no-op adapters |
| `pi-durable-rs-spawn` | Child process spawning that passes a child only the descriptors it is given |

The `test-hooks` features of the crates are unstable and only for the tests of this workspace.

## Versions

`main` follows pi's `main`. Each pi release gets a tag here and a new minor version of the crates. The pi release a
version follows is in its build metadata: `0.6.0+pi.1.12.0` follows pi 1.12.0.

| pi-durable-rs | pi |
|---|---|
| 0.1.0 | 1.8.0 |
| 0.2.0 | 1.9.0 |
| 0.3.0 | 1.9.1 |
| 0.4.0 | 1.10.0 |
| 0.5.0 | 1.11.0 |
| 0.6.0 | 1.12.0 |

## Development

`nix develop` (or direnv) gives the toolchain. Then:

```sh
cargo build --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The tests run on macOS. To check that the crates still compile for Linux and Windows, the flake has those targets and
zig as their C compiler:

```sh
cargo-zigbuild check --workspace --all-targets --target x86_64-unknown-linux-gnu
cargo-zigbuild check --workspace --all-targets --target aarch64-unknown-linux-gnu
cargo-zigbuild check --workspace --all-targets --target x86_64-pc-windows-gnu
```

The flake has the iOS targets too. Their C code needs the iOS SDK of an installed Xcode, so these commands use Apple's
tools in place of the flake's:

```sh
env -u SDKROOT -u DEVELOPER_DIR -u CC -u CXX PATH="/usr/bin:$PATH" cargo check --workspace --all-targets --target aarch64-apple-ios
env -u SDKROOT -u DEVELOPER_DIR -u CC -u CXX PATH="/usr/bin:$PATH" cargo check --workspace --all-targets --target aarch64-apple-ios-sim
```

## License

MIT, in [LICENSE](LICENSE). This is a derivative of pi, Copyright (c) 2026 Earendil Inc., under the MIT license.
[THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES) lists the other projects the crates embed or adapt code from, with their
notices.
