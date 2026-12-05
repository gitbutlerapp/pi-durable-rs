# pi-images.wasm

`pi-images.wasm` is the file of the same name from the npm package `@earendil-works/pi-images` 0.1.1, the version
upstream pi pins at 0b251093e and at v1.8.0 (867444aa6; the same sha256) (`node_modules/@earendil-works/pi-images/pi-images.wasm` after `npm ci` in
`.cache/upstream/<pin>/`; package-lock integrity
`sha512-VJ9BmagUew162uPN8fpHbqeCwNmAzrolbrTtssw8L+Lt+U6MKPjadfGywrLrj1XMxLD56kEXID+2fS6sQYjmvw==`). It is copied
unchanged, so every image decodes and encodes to the bytes TypeScript gets, and traps where TypeScript's instance
traps.

- Size: 560,566 bytes
- sha256: `6c11f3c933d8888b09388d7ab1e5255bdcf2b3b834f662f2a4abb375b94bab70`
- Memory: 18 pages initial, 8192 maximum (512 MiB), declared in the module, so wasmtime enforces the same ceiling as V8.

`crates/pi-durable/src/images/pi_images/processor.rs` embeds it and runs it under wasmtime, one instance per job. A
`@earendil-works/pi-images` bump upstream replaces this file and this note together.

`crates/pi-durable/tests/diff/pi_images.rs` checks that this file equals the oracle build's installed copy, and that
the port prepares the images of `fixtures/images/` to the bytes Node's `createNodePiImages()` gives.
