# Audit of scenarios-storage at c504eb8e5

I found two gaps in the storage check's test file, and neither is a known failure. I did no builds or runs, so I couldn't confirm the 40 checks in protected.txt pass.

The rest of crates/pi-durable/tests/scenarios/stage_storage.rs matches the oracle (oracle/run-scenario.mjs):
- It groups the recorded batches by call, checks each receipt's index and seq, and treats a refused batch as a difference.
- For crash scenarios it closes and reopens the storage after crash.afterCommit batches, as the oracle does.
- The dump uses the same sqlite_master query, PRAGMA table_info columns and JSON_COLUMNS. Blobs come out as base64, integral reals print as JS numbers, and user_version and normalize_dump match too.
- protected.txt lists the storage check of all 40 scenarios.
- No storage writes happen outside commit: mint_id only counts in memory.

The task has no `// skip:` or `#[ignore]` lines.

AUDIT: findings
FINDINGS:
- [missing-check] crates/pi-durable/tests/scenarios/stage_storage.rs:213: TypeScript's stored JSON columns hold the JSON text TypeScript wrote, and only that text's parsed value reaches dump.json. The Rust check parses each JSON column with serde_json::from_str and compares only the parsed value. So text that parses the same but is written differently still passes: `1.0` for `1`, other escapes such as `\u00e9` for `é` or `\u2028`, or whitespace. A storage that writes different bytes than TypeScript passes the check. Add a check that each JSON column's text equals pi_js::stringify of its parsed value, which is the JSON.stringify form upstream writes.
- [bug] crates/pi-durable/tests/scenarios/stage_storage.rs:250: JSON.parse treats a key as an array index, and moves it to the front, only if it is the canonical decimal form of an integer below 2^32-1. index() uses Rust's str::parse::<u32>, which also accepts a leading '+'. So a key like "+1" counts as index 1 and moves ahead of the other keys, where JavaScript keeps it in text order. The check would then report a difference that isn't there. Require every character to be an ASCII digit before parsing.
