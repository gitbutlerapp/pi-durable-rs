# Audit of durable-storage-memory at a3a792ff2

AUDIT: findings
FINDINGS:
- [bug] crates/pi-durable/src/storage/memory.rs:479: upstream's `commit()` runs `prepareCommit()` and `apply()` back to back in single-threaded JavaScript, so no other commit can change state between the check and the write; Rust releases the mutex after checking (`drop(inner)`, line 479) and takes it again in `apply` (line 488) without checking again, so two concurrent `commit()` calls (line 738, `prepare_commit` at line 749) on a multi-threaded runtime can both pass `check_global_ids` and `check_document_actions` against the same state and the same `next_seq`, then both apply: a duplicate seq, an overwritten record, a duplicate ID in the sorted index vectors, and `next_seq` set from a stale seq (line 722)
