# pi-images.wasm

`pi-images.wasm` is the file of the same name from the npm package `@earendil-works/pi-images` 0.1.1, the version
the TypeScript pi 1.8.0 uses (`node_modules/@earendil-works/pi-images/pi-images.wasm`; package-lock integrity
`sha512-VJ9BmagUew162uPN8fpHbqeCwNmAzrolbrTtssw8L+Lt+U6MKPjadfGywrLrj1XMxLD56kEXID+2fS6sQYjmvw==`). It is copied
unchanged, so every image decodes and encodes to the bytes TypeScript gets, and traps where TypeScript's instance
traps.

- Size: 560,566 bytes
- sha256: `6c11f3c933d8888b09388d7ab1e5255bdcf2b3b834f662f2a4abb375b94bab70`
- Memory: 18 pages initial, 8192 maximum (512 MiB), declared in the module, so wasmtime enforces the same ceiling as V8.

`crates/pi-durable-rs/src/images/pi_images/processor.rs` embeds it and runs it under wasmtime, one instance per job. A
new `@earendil-works/pi-images` version replaces this file and this note together.
