# Model catalog data

These files are pi-ai's model catalog, copied unchanged from the TypeScript pi repository, where
`npm --prefix packages/ai run hydrate-model-data` fetches the public model catalogs and writes one `<provider>.json` per
provider plus `.manifest.json`. This crate has no generator and reads these files instead.

- Hydrated: 2026-12-05T11:15:46.141Z (`generatedAt` in `.manifest.json`)

Each `<provider>.json` maps an API name to its models, keyed `<kind>:<model id>` with kind `chat`, `image` or
`classifier`. `.manifest.json` holds the schema version, the generation time, the structure hash and the sha256 of
every provider file. `crates/pi-durable-rs-ai/tests/catalog_data.rs` checks that every file parses and that the hashes match.

To refresh the data, run the hydrate step in a checkout of the TypeScript pi repository, copy its
`packages/ai/src/providers/data/*.json` and `.manifest.json` here, and update the date above.
