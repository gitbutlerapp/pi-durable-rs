# Audit of compat-golden-read at 3d5b6f93d

AUDIT: findings
FINDINGS:
- [missing-check] crates/pi-durable/examples/golden_read.rs:736: the task asks for every built-in document value to be read into its Rust type, written back and compared byte for byte; the typed check reads only the stored base revisions (`WHERE r.kind = 'base'`). A value that only exists after deltas are applied, such as the current value of a document with deltas after its base (the app database has 4,080 delta revisions), is never read into `AgentState`, `InboxState` and the other value types. A delta that gives a value a shape the Rust types reject goes unreported, because the dump compares only the raw JSON from replay.
