# quickjs.wasm

`quickjs.wasm` is the file of the same name from the npm package `quickjs-wasi` 3.6.2, the version upstream pi pins at
0b251093e and at v1.8.0 (867444aa6; the same sha256) (`node_modules/quickjs-wasi/quickjs.wasm` after `npm ci` in a
checkout of upstream at the pin). It is copied unchanged, so the engine, and with it the codemode VM fingerprint, is
the same as TypeScript's.

- Size: 637,405 bytes
- sha256: `d4c9375f2b1ca4dc95f72c8aa2982a7a9951ac8011490d79c6582df732b4bbd9`

`crates/pi-codemode/src/wasm.rs` embeds it, and `crates/pi-codemode/src/runtime/host.rs` runs it under wasmtime. A
`quickjs-wasi` bump upstream replaces this file and this note together.
