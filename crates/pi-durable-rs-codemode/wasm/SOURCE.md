# quickjs.wasm

`quickjs.wasm` is the file of the same name from the npm package `quickjs-wasi` 3.6.2
(`node_modules/quickjs-wasi/quickjs.wasm`), the version the TypeScript pi uses. It is copied unchanged, so the engine,
and with it the codemode VM fingerprint, is the same as the TypeScript pi's.

- Size: 637,405 bytes
- sha256: `d4c9375f2b1ca4dc95f72c8aa2982a7a9951ac8011490d79c6582df732b4bbd9`

`crates/pi-durable-rs-codemode/src/wasm.rs` embeds it, and `crates/pi-durable-rs-codemode/src/runtime/host.rs` runs it under wasmtime. A
`quickjs-wasi` bump replaces this file and this note together.
