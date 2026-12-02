# Audit of compat-fixture-dbs at c8e6608b2

I found one real gap. This is a tool task with no upstream test cases, so I read the test, both oracle scripts and the build script, and queried the three fixtures read-only with sqlite3.

The rest checks out:
- The test compares the whole `.dump` text of both copies, and each `readAll` part as stringified JSON.
- serde_json has `preserve_order`, so key order counts, and the `{entry, commitSeq}` order matches upstream `storage.ts:357`.
- The fixtures hold the schema versions 1, 2 and 3 and every record kind the test lists. v1 ends with a running tool task, v2 and v3 with a sleeping one.
- The test has no skips and no `#[ignore]`.
- `oracle-build.sh` reads the package list from each tag's `build:offline`. At the pin that gives the same list as before, and v1.3.0 has no schema package.

The gap: the reads only look at current documents, and the only keyed documents in the fixtures are retired. In every fixture the two `pi.tool.nested-call` documents, ids 18 and 21, have family 1, keys `"1"` and `"second"`, and a `retired_at` set. Since `readAll` excludes retired documents, neither language ever reads them by id or by address. So the keyed `key_value` text that the v3 migration rewrites (`"1"` to `1`) is checked only by the dump. No Rust read of a keyed document against migrated data happens, even though the coverage test requires these documents to exist.

AUDIT: findings
FINDINGS:
- [missing-check] crates/pi-durable/tests/compat/fixture_dbs.rs:324: the task asks that "Rust reads every record", and the fixtures' only keyed (family 1) documents, the retired pi.tool.nested-call ids 18 and 21 with key_value "1" and "second" rewritten by the v3 migration, are among them; read_all (and readAll in oracle/adapters/fixture-dbs.mjs:78) scans, reads by id (line 338) and finds by address (line 349) only at DocumentPoint::Current, which excludes retired documents, so no Rust read ever queries a keyed address or a retired document's revisions. Reading each document also at a point before its retirement, such as its createdAt, in both readAll and read_all would cover them.
