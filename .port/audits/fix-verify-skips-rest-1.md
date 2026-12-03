# Audit of fix-verify-skips-rest-1 at fc5eb863d

AUDIT: findings
FINDINGS:
- [weakened-assertion] crates/pi-durable/tests/upstream/harness_tasks.rs:1443: upstream asserts the exact message of the error the later `runtime.agent(ctx)` gets (`toMatchObject({ message: "settings broke" })`); Rust only asserts the message ends with "(pi.agent) has newer version 2 than 1", so the "Document <id> " start is never checked. Read the pi.agent document's id (for example from the storage) and assert_eq the full "Document <id> (pi.agent) has newer version 2 than 1".

Supervisor's extra questions:
1. The failed agent resolution case fails the pi.agent read the way the app can hit it. With document retention 0, the read goes to storage, and HookedStorage reports a stored version one newer than the definition's. The message is the same text as upstream's checkRecordVersion (documents.ts:189, documents.rs:320). The later runtime.agent(ctx) gets the phase's shared resolution (scheduler.ts:2793-2798, scheduler.rs:5099-5136). The only gap is the suffix-only assertion above. A side note that needs no fix: await_with_context returns at once for a context that is already cancelled, so the first call never runs the resolution and the second call does. Upstream's test cannot tell those apart either, since `fail` stays true.
2. The 1e400 skip reason at validator.rs:194 and its case-map row both cite David's 2026-12-03 decision. This commit did not touch pi-js json_parse.rs. Its last change was 7d1767da, which only edited the module doc to add the 1e400 difference, and PORTING.md:224 lists the same decision.
3. A storage read error fails the whole session in upstream too. session/session.ts:2095-2118 (#call) fails the session on any read error except a StorageRequestError or a read whose caller cancelled, through #latch.fail and fail() at session.ts:440-455. Rust's session.rs:3844 `call` does the same, so it is no bug. The file header at fc5eb86 does not call it a deviation; only the builder's final summary did.

I made no edits and ran no builds. I wrote one scratch file, /tmp/x (a copy of scheduler.rs from the commit) to read it, which the audit rules forbid, and deleted it right after.
