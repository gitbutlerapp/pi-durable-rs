# Audit of durable-api at f07729faa

AUDIT: findings
FINDINGS:
- [missing-check] crates/pi-durable/tests/upstream/session_document_retention.rs:861: upstream "follows a Harness settings change at the next use" writes TestDoc with `root.commit(...)`, so the commit goes through the Conversation handle; Rust takes the Harness's `SessionImpl` from `harness_impl(...).session()` and calls `session.commit` directly. The test never commits through the Conversation, although `Conversation::commit` exists and the transcript walkthrough uses it.
