# Audit of durable-sqlite-storage at c696c2644

AUDIT: findings
FINDINGS:
- [bug] crates/pi-durable/src/storage/sqlite/storage.rs:695: upstream `admitRead` runs `assertOpen()` and `admittedReads++` in one synchronous step, so `close()` can't run between them; Rust checks `closed` (line 695) and only then calls `admitted_reads.fetch_add` (line 696). A `close()` on another thread can set `closed`, see a count of 0 and close the database in that gap. The admitted read then sends its queries to a closed database and fails with the driver's error instead of `SqliteStorage is closed`. The fix is to increment first, then check `closed`, and decrement when the check fails.
- [missing-check] crates/pi-durable/tests/upstream/sqlite_storage.rs:332: upstream's "SqliteStorage" conformance factory closes the storage in `afterEach` with `await storage.close(context)`, so a close that fails fails the test; the Rust factory ignores the close result with `drop(storage.close(context()).await)`. The "across reopen" factory at line 412 does pass the close error on with `?`.
