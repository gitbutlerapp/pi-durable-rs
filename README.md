# pi-durable-rust

A Rust implementation of [pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable) and the pi
packages it depends on. It reads and writes the same SQLite databases as the TypeScript version.

## Crates

| Crate | What it is |
|---|---|
| `pi-durable` | Durable agent sessions: the harness, scheduler, storage (SQLite and in-memory) and execution environments |
| `pi-ai` | Model providers, streaming, the model catalog and OAuth |
| `pi-coding-agent` | The coding agent's settings, auth storage, model configuration and skills |
| `pi-mcp` | MCP client, transports and OAuth |
| `pi-codemode` | Code mode: runs model-written JavaScript in a QuickJS WebAssembly sandbox |
| `chord` | Documents and deltas over SQLite, with contexts and watches |
| `pi-schema` | JSON Schema validation (drafts 2020-12 and 7) and schema builders |
| `pi-js` | JavaScript value semantics: JSON parsing and printing, numbers and strings as JavaScript has them |
| `pi-yaml` | YAML parsing with the results of the `yaml` npm package |
| `pi-telemetry` | Telemetry contexts, spans and metrics, with in-memory and no-op adapters |
| `pi-spawn` | Child process spawning that passes a child only the descriptors it is given |

## Development

`nix develop` (or direnv) gives the toolchain. Then:

```sh
cargo build --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
