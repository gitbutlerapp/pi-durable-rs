# pi-durable-rs-schema

JSON Schema validation (drafts 2020-12 and 7) without eval, and builders for schemas typed with the values they
accept. A schema compiles once into closures.

It is one of the crates of [pi-durable-rs](https://github.com/davidpdrsn/pi-durable-rust), a Rust implementation of
[pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable) and the pi packages it uses.

## Example

```rust
use pi_durable_rs_schema::{CompileOptions, compile};
use serde_json::json;

let schema = json!({
    "type": "object",
    "properties": { "name": { "type": "string" } },
    "required": ["name"],
});
let validator = compile(&schema, &CompileOptions::default()).unwrap();
assert!(validator.check(&json!({ "name": "pi" })).unwrap());

let errors = validator.errors(&json!({})).unwrap();
assert_eq!(errors[0].keyword, "required");
```

## License

MIT, in [LICENSE](LICENSE). pi-durable-rs is derived from pi (Copyright (c) 2026 Earendil Inc., MIT).
[THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES) has the notices of the other projects it embeds or adapts code from.
