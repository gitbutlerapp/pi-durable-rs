# pi-durable-rs-js

JavaScript value semantics in Rust: JSON parsing and printing as `JSON.parse` and `JSON.stringify` do, numbers
as JavaScript prints and parses them, string lengths and slices in UTF-16 code units, `AbortController` and
`AbortSignal`, and a streaming UTF-8 decoder.

It is one of the crates of [pi-durable-rs](https://github.com/davidpdrsn/pi-durable-rust), a Rust implementation of
[pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable) and the pi packages it uses.

## Example

```rust
use serde_json::json;

assert_eq!(pi_durable_rs_js::stringify(&json!({ "a": [1, 2.5] })), r#"{"a":[1,2.5]}"#);
assert_eq!(pi_durable_rs_js::number_to_string(1e21), "1e+21");
assert_eq!(pi_durable_rs_js::utf16_len("😀"), 2);
```

## Features

The `test-hooks` feature is unstable and only for the tests of this workspace. It has no semver guarantee.

## License

MIT, in [LICENSE](LICENSE). pi-durable-rs is derived from pi (Copyright (c) 2026 Earendil Inc., MIT).
[THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES) has the notices of the other projects it embeds or adapts code from.
