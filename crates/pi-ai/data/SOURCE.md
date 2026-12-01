# Model catalog data

These files are pi-ai's model catalog, copied unchanged from upstream pi's `packages/ai/src/providers/data/`. Upstream
gitignores that directory: `npm --prefix packages/ai run hydrate-model-data` (`node catalog/generate.ts --strict
--data-only`) fetches the public model catalogs and writes one `<provider>.json` per provider plus `.manifest.json`.
The Rust port does not port the generator (PLAN.md, section 6) and reads these files instead.

- Upstream commit: 0b251093e152f0c5c2f022c1df5d287b3ad156d8
- Hydrated: 2026-12-01T22:16:08.762Z (`generatedAt` in `.manifest.json`)
- Made by: `scripts/oracle-build.sh`, which hydrates into `.cache/upstream/<pin>/packages/ai/src/providers/data/`

Each `<provider>.json` maps an API name to its models, keyed `<kind>:<model id>` with kind `chat`, `image` or
`classifier`. `.manifest.json` holds the schema version, the generation time, the structure hash and the sha256 of
every provider file. `crates/pi-ai/tests/catalog_data.rs` checks that every file parses, that the hashes match and
that the commit above is the one `sync/state.toml` gives for pi-ai.

The data changes daily upstream. The sync process refreshes these files when it moves pi-ai's pin: rerun
`scripts/oracle-build.sh` at the new pin, copy the directory's `*.json` and `.manifest.json` here, and update the
commit and date above.
