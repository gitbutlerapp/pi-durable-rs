# Model catalog data

These files are pi-ai's model catalog, copied unchanged from upstream pi's `packages/ai/src/providers/data/`. Upstream
gitignores that directory: `npm --prefix packages/ai run hydrate-model-data` (`node catalog/generate.ts --strict
--data-only`) fetches the public model catalogs and writes one `<provider>.json` per provider plus `.manifest.json`.
The Rust port does not port the generator (PLAN.md, section 6) and reads these files instead.

- Upstream commit: 867444aa64f64a5dd69efe74a620530fa5fd37ea (v1.8.0)
- Hydrated: 2026-12-05T11:15:46.141Z (`generatedAt` in `.manifest.json`)
- Made by: `npm ci` and `npm --prefix packages/ai run hydrate-model-data` in a checkout of upstream at that commit

Each `<provider>.json` maps an API name to its models, keyed `<kind>:<model id>` with kind `chat`, `image` or
`classifier`. `.manifest.json` holds the schema version, the generation time, the structure hash and the sha256 of
every provider file. `crates/pi-ai/tests/catalog_data.rs` checks that every file parses, that the hashes match and
that the commit above is the one `sync/state.toml` gives for pi-ai.

The data changes daily upstream. The sync process refreshes these files when it moves pi-ai's pin: rerun
the hydrate step in a checkout of upstream at the new pin, copy the directory's `*.json` and `.manifest.json`
here, and update the commit and date above.
