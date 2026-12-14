# pi-durable-rs-codemode

Code mode: runs JavaScript that a model writes in a QuickJS sandbox. The sandbox is QuickJS compiled to WebAssembly
(`wasm/quickjs.wasm`, from the npm package quickjs-wasi), which wasmtime runs with limits on memory, stack and time. A
script calls the host's tools as async functions.

It is one of the crates of [pi-durable-rs](https://github.com/gitbutlerapp/pi-durable-rs), a Rust implementation of
[pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable) and the pi packages it uses.

## License

MIT, in [LICENSE](LICENSE). pi-durable-rs is derived from pi (Copyright (c) 2026 Earendil Inc., MIT).
[THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES) has the notices of the other projects it embeds or adapts code from.
