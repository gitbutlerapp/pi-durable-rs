# Audit of fix-durable-harness-tests-ownership-3 at f78b0b268

I found nothing to fix in either file.

- **`harness_ownership.rs`:** the landed commit only adds a doc comment to the Rust-only `rust_port` module. That module repeats `finalizes_many_held_siblings_that_end_together_in_one_pass` 50 times on a 4-worker multi-thread runtime. I still compared the whole file against upstream. Upstream's loops expand its 37 cases to 41, and all 41 are ported with the same inputs and assertions of the same strength. The exact strings match: the "invocation has ended" rejections, the regex for "Conversation owner task N is completing|terminal", the `orphaned`/`missing_task` outcome, and the failed `closed` result compared by identity with `ptr_eq`.
- **Counting deviation:** Rust counts the entries the scheduler's walk down visits where upstream counts `Set` iterations. The file header documents this. The only counter increment is in `walk_down`, which every walk down uses. The siblings test also starts counting before the leaves' commit rather than after it, which is stricter than upstream.
- **`missing` in `gives_a_tool_an_invocation_bound_handle...` (around line 2370):** it starts as `Some(None)`, the same value the check expects, so that check alone would pass if the tool never set it. It still can't pass wrongly. The tool sets `missing` before `handle`, and the test fails on `expect("the handle")` if that line was never reached.
- **`harness_submit_in_commit.rs`:** all 24 upstream cases are ported with the same checks. That includes the exact error types, the "submit(tx, draft) cannot read tables after the first table write" and "The transaction belongs to another Session" texts, and the span links, parents and events. `run_of` now treats a stored `"run": null` as present, so it no longer hides a null run.
- **Skips:** neither file has a `// skip:` or `#[ignore]`.

AUDIT: clean
FINDINGS:
- none
