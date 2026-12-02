# Audit of chord-delta-tracker at 2e50ebf5c

AUDIT: findings
FINDINGS:
- [missing-check] crates/pi-durable/tests/upstream/session_documents.rs:529: upstream "copies assigned values per placement" asserts `expect(snapshot.copy).not.toBe(snapshot.other)`; Rust never checks that the two placements are distinct (no `!get(&snapshot, "copy").same(get(&snapshot, "other"))`). The module doc at line 18 says "two placements of one value share it", but since this commit `set_property` copies every placement through `clone_placement`, so the reason no longer holds: restore the assertion and drop that doc bullet.
