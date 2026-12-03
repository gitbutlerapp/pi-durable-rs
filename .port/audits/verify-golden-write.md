# Audit of verify-golden-write at 5ab2bcdd9

I found no real differences in the files that commit 5ab2bcdd9622 changed. This was a tool task: it has no upstream tests and changed no Rust source, so there were no ported tests to compare and no `// skip:` or `#[ignore]` lines to check.

What I checked:
- **The two runners do the same operations.** `oracle/adapters/golden-write.mjs` and `run_program` in `crates/pi-durable/tests/compat/golden_write.rs` run each operation through the same call on each side: `configure`, `addTools`, `createAgent`, `recordUsage` and `appendEntry`. Change arguments are parsed the same way, and errors come out the same way.
- **Both sides write the same rows.** Each writes the same JSON lines (same key order and the same JSON columns) for the `documents`, `document_revisions` and `entries` tables. The workspace builds serde_json with `preserve_order`, so the Rust lines keep their key order.
- **The compat tests are strict.** Each one compares every line for exact equality and also asserts that TypeScript wrote at least one line.
- **The tests use a real oracle.** The oracle runner passes the cache directory as `argv[2]`, which is where the adapter reads it.
- **Byte-level matches are already in the source.** `configure`, `add_tools` and `create_agent` in `harness/agent.rs` write field by field, as upstream's `applyChange`, `addTools` and `createAgent` do. `record_usage` keeps the key order of the usage it was given, as `copyJson` does.
- **All built-in entry kinds are covered.** The constructed programs cover all six entry kinds upstream defines: pi.user, pi.assistant, pi.system, pi.reset, pi.tool-result and pi.compaction.
- **The other document kinds are covered by the scenarios.** pi.live, pi.inbox, pi.provider, the code mode documents and the nested call documents go through the scenarios' `harness` check. That check compares the dump and the commits as stringified JSON text, and all 44 scenarios have it in `fixtures/scenarios/protected.txt`.
- **The script logic holds up.** In `scripts/golden-write.py`, rebuilding each pi.agent's history from its stored versions, recording usages, sampling entries and stamping `byTaskId` through task-scoped commits are all sound. The coverage report only prints information and does not fail the run. In `scripts/golden-read.sh`, step 5 fails the run on any difference or any write error.
- **The checklist is fine.** `sync/checklist.md` lists `cacheRetention`, `durationMs` and `startedAt` as the task asked.

The builder's notes say why the typed-shape differences the task mentioned (`cwd` after `tools` in pi.agent, `status` before `taskId` in pi.live tool slots) were left as reported lines rather than fixed. The Rust structs are only used to read those documents, and the Harness writes them field by field.

AUDIT: clean
FINDINGS:
- none
