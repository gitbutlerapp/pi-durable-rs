# Audit of fix-chord-delta-core-1 at d7dade820

I found no differences in commit d7dade820604.

**`crates/pi-js/src/shared_text.rs` soundness.** I checked every interleaving you listed and found no race.
- **Append against reads on other threads.** The in-place write and the tail-sharing comparison both run under the `filled` mutex. The write only touches bytes at or past `filled`. `as_str` reads without the lock, but only below the value's own `len`, which is never more than `filled`, and `filled` only grows.
- **Visibility.** A value gets a `len` past the bytes it wrote itself only by taking the mutex. Otherwise it reaches another thread through a clone or a `WeakText`, which safe Rust can only send with synchronization.
- **Tail-sharing comparison.** It reads bytes only when `len <= filled`, under the lock, where no writer can be. A shared tail equals `text` byte for byte, and `text` is a `&str`, so the result always ends on a char boundary.
- **Buffer growth.** The buffer never reallocates. The copy path makes a new buffer, and older clones keep the old one alive through its `Arc`.
- **Drop, `WeakText` and `Send`/`Sync`.** `Vec::from_raw_parts(data, 0, capacity)` is valid, including for a capacity of 0. `WeakText::upgrade` returns `None` once the last strong clone is gone. The `Send`/`Sync` impls rely only on the invariant above.
- **Values never change.** A value handed out keeps showing the same bytes, and nothing can panic while the lock is held.

**Json equality.** It matches upstream's `equalJson` in `diff.ts`, which also returns `true` first on `left === right`.
- **Primitives.** Strings compare by content, with the same-buffer check as a shortcut. `f64 ==` gives the same results as `===` for `NaN` and `-0`.
- **Containers.** The same `Arc` counts as equal, as the same JS object does. `IndexMap` equality ignores key order, as `equalJson` does.

**500 KB cost test.** It is no longer ignored and asserts upstream's bounds exactly: `large / small < 20` and `large / 12_500 < 40_000`. A counting global allocator per thread stands in for upstream's `allocatedBytes`.

**Rest of the commit.**
- **Append paths.** All of them now call `push_str` on a clone of the old string: `apply_op`, the trusted apply, the pending queue's merge and the tracker's `append_text`. The error texts are unchanged.
- **Diff hook.** The `appended` hook and the "early tracker" header lines are gone from `diff.rs`.
- **Retention tests.** `delta_op_text_retention` keeps the 2 MB bounds and counts `capacity()`. `delta_pending` swaps `Weak<str>` for `WeakText` without weakening the test.
- **Docs.** PORTING.md matches the code.
- **Skips.** None of the five listed test files has a `// skip:` or `#[ignore]`.
- **Earlier audit.** The commit fixes its one finding (`.port/manual/chord-delta-core.md`).

AUDIT: clean
FINDINGS:
- none
