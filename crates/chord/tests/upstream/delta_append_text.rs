//! Port of packages/chord/test/delta-append-text.test.ts at upstream 0b251093e.
//!
//! #9265: streaming writers appended to growing strings by assignment, and the tracker's prefix check copied the whole
//! string on every change.
//!
//! Drafts are the explicit handles of `chord::delta::Draft`; `draft.text += x` is a read and a `set`. `StringKeys<T>`
//! is a TypeScript type with no Rust counterpart: `append_text` takes any key and checks at run time, as upstream does
//! for JavaScript callers. The V8 heap measurement becomes the capacity of each op text, and `allocatedBytes` a
//! counting global allocator (`appendtext_cost`).

use chord::delta::{Draft, Json, Op, Tracker, apply_immutable};
use serde_json::json;

use crate::delta::j;

fn doc() -> Json {
    j(
        json!({ "title": "t", "content": [{ "type": "text", "text": "hello", "tags": ["a"] }], "meta": { "note": "n" } }),
    )
}

/// Run `mutate` in one change, adopt it, and return its ops; checks that replaying the ops gives the new value.
fn commit(tracker: &Tracker, mutate: impl FnOnce(&Draft)) -> Vec<Op> {
    let base = tracker.value();
    let mut change = tracker.begin_change();
    mutate(&change.state().unwrap());
    let prepared = change.prepare().unwrap();
    assert_eq!(
        apply_immutable(&base, prepared.ops()).unwrap(),
        *prepared.value()
    );
    tracker.adopt(&prepared).unwrap();
    prepared.ops().to_vec()
}

fn op(value: serde_json::Value) -> Op {
    crate::delta::op(value)
}

/// `draft[key] += text`, a plain assignment.
fn concat(draft: &Draft, key: &str, text: &str) {
    let current = draft.get(key).unwrap().unwrap();
    draft
        .set(key, format!("{}{text}", current.as_str().unwrap()))
        .unwrap();
}

mod appendtext {
    use chord::delta::{append_text, track};
    use serde_json::json;

    use super::{commit, concat, doc, op};
    use crate::delta::j;

    #[test]
    fn records_an_append_op_and_the_appended_value() {
        let tracker = track(doc());
        let before = tracker.value();
        assert_eq!(
            commit(&tracker, |draft| append_text(
                &draft.at("content").unwrap().at(0).unwrap(),
                "text",
                " world"
            )
            .unwrap()),
            vec![op(json!(["a", ["content", 0, "text"], " world"]))]
        );
        assert_eq!(
            tracker.value()["content"][0]["text"],
            j(json!("hello world"))
        );
        assert_eq!(before["content"][0]["text"], j(json!("hello")));
        assert_eq!(
            commit(&tracker, |draft| append_text(draft, "title", "!").unwrap()),
            vec![op(json!(["a", ["title"], "!"]))]
        );
        assert_eq!(
            commit(&tracker, |draft| append_text(
                &draft.at("meta").unwrap(),
                "note",
                "ote"
            )
            .unwrap()),
            vec![op(json!(["a", ["meta", "note"], "ote"]))]
        );
        assert_eq!(
            tracker.value(),
            j(json!({
                "title": "t!",
                "content": [{ "type": "text", "text": "hello world", "tags": ["a"] }],
                "meta": { "note": "note" },
            }))
        );
    }

    #[test]
    fn joins_several_appends_to_one_key_in_one_change_into_one_op_next_to_other_changes() {
        let tracker = track(doc());
        let ops = commit(&tracker, |draft| {
            let block = draft.at("content").unwrap().at(0).unwrap();
            append_text(&block, "text", " a").unwrap();
            draft.set("title", "new").unwrap();
            append_text(&block, "text", " b").unwrap();
            append_text(&block, "text", "").unwrap();
            append_text(&block, "text", " c").unwrap();
        });
        assert!(ops.contains(&op(json!(["a", ["content", 0, "text"], " a b c"]))));
        assert!(ops.contains(&op(json!(["s", ["title"], "new"]))));
        assert_eq!(ops.len(), 2);
        assert_eq!(
            tracker.value()["content"][0]["text"],
            j(json!("hello a b c"))
        );
    }

    #[test]
    fn falls_back_to_the_string_comparison_when_the_same_key_is_also_assigned_or_deleted() {
        let tracker = track(doc());
        assert_eq!(
            commit(&tracker, |draft| {
                let block = draft.at("content").unwrap().at(0).unwrap();
                append_text(&block, "text", " x").unwrap();
                concat(&block, "text", " y");
            }),
            vec![op(json!(["a", ["content", 0, "text"], " x y"]))]
        );
        assert_eq!(
            commit(&tracker, |draft| {
                let block = draft.at("content").unwrap().at(0).unwrap();
                append_text(&block, "text", " z").unwrap();
                block.set("text", "replaced").unwrap();
            }),
            vec![op(json!(["s", ["content", 0, "text"], "replaced"]))]
        );
        assert_eq!(
            commit(&tracker, |draft| {
                draft.set("title", "assigned").unwrap();
                append_text(draft, "title", " then appended").unwrap();
            }),
            vec![op(json!(["s", ["title"], "assigned then appended"]))]
        );
        assert_eq!(
            commit(&tracker, |draft| {
                let meta = draft.at("meta").unwrap();
                append_text(&meta, "note", "x").unwrap();
                meta.delete("note").unwrap();
            }),
            vec![op(json!(["d", ["meta", "note"]]))]
        );
    }

    #[test]
    fn appends_inside_a_block_the_same_change_inserted_or_replaced() {
        let tracker = track(doc());
        commit(&tracker, |draft| {
            let content = draft.at("content").unwrap();
            content
                .push([j(json!({ "type": "text", "text": "new", "tags": [] }))])
                .unwrap();
            append_text(&content.at(1).unwrap(), "text", " block").unwrap();
            content
                .set(0, j(json!({ "type": "text", "text": "other", "tags": [] })))
                .unwrap();
            append_text(&content.at(0).unwrap(), "text", " one").unwrap();
        });
        let texts: Vec<_> = tracker.value()["content"]
            .as_array()
            .unwrap()
            .iter()
            .map(|block| block["text"].clone())
            .collect();
        assert_eq!(texts, vec![j(json!("other one")), j(json!("new block"))]);
    }

    #[test]
    fn rejects_what_a_javascript_caller_can_get_wrong() {
        let tracker = track(doc());
        // `append_text` takes a `&Draft`, so a plain object cannot be passed ("appendText() needs a draft").
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let message = |result: Result<(), chord::delta::TypeError>| result.unwrap_err().message;
        assert_eq!(
            message(append_text(&state, "content", "x")),
            r#"appendText() needs a string at "content""#
        );
        assert_eq!(
            message(append_text(&state, "missing", "x")),
            r#"appendText() needs a string at "missing""#
        );
        assert_eq!(
            message(append_text(&state.at("content").unwrap(), "0", "x")),
            r#"appendText() needs a string at "0""#
        );
        let block = state.at("content").unwrap().at(0).unwrap();
        change.prepare().unwrap();
        assert_eq!(
            message(append_text(&block, "text", "x")),
            "Cannot use a settled overlay"
        );
        let mut aborted = tracker.begin_change();
        let state = aborted.state().unwrap();
        aborted.abort();
        assert_eq!(
            message(append_text(&state, "title", "x")),
            "Cannot use a settled overlay"
        );
    }

    #[test]
    fn accepts_only_keys_whose_type_is_exactly_string() {
        // `StringKeys<Block>` is a compile-time check in TypeScript; Rust checks the value at run time.
        let tracker = track(doc());
        let mut change = tracker.begin_change();
        let block = change
            .state()
            .unwrap()
            .at("content")
            .unwrap()
            .at(0)
            .unwrap();
        // A string literal type: a string at run time.
        assert!(append_text(&block, "type", "x").is_ok());
        // An optional string, absent here.
        assert!(append_text(&block, "signature", "x").is_err());
        // An array.
        assert!(append_text(&block, "tags", "x").is_err());
        // Array keys.
        assert!(append_text(&change.state().unwrap().at("content").unwrap(), 0, "x").is_err());
        change.abort();
    }

    #[test]
    fn keeps_an_op_text_that_does_not_hold_a_larger_string_it_was_cut_from_alive() {
        let tracker = track(doc());
        let mut ops = Vec::new();
        for index in 0..50 {
            let source = index.to_string().repeat(100_000);
            ops.extend(commit(&tracker, |draft| {
                append_text(
                    &draft.at("content").unwrap().at(0).unwrap(),
                    "text",
                    &source[..40],
                )
                .unwrap()
            }));
        }
        // Upstream measures the heap after a collection; here each op text keeps exactly its own 40 bytes.
        let kept: usize = ops
            .iter()
            .map(|op| match op {
                chord::delta::Op::Append(_, text) => text.capacity(),
                _ => 0,
            })
            .sum();
        assert!(kept < 1_000_000);
        assert_eq!(ops.len(), 50);
    }
}

mod appendtext_cost {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    use chord::delta::{append_text, track};

    use super::doc;

    // The part of upstream's test/memory-helpers.ts this test uses, which has no task: bytes a function allocates. A
    // global allocator counts the bytes the current thread allocates while counting is on, including what it frees
    // again, as upstream adds back what collections freed.
    struct CountingAllocator;

    thread_local! {
        static COUNTING: Cell<bool> = const { Cell::new(false) };
        static ALLOCATED: Cell<usize> = const { Cell::new(0) };
    }

    fn record(size: usize) {
        let _ = COUNTING.try_with(|counting| {
            if counting.get() {
                let _ = ALLOCATED.try_with(|allocated| allocated.set(allocated.get() + size));
            }
        });
    }

    // SAFETY: every call goes to `System` unchanged; the counters are const thread locals without destructors, so
    // touching them never allocates.
    unsafe impl GlobalAlloc for CountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            // SAFETY: the caller's contract for `alloc` holds for `System.alloc`.
            unsafe { System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            // SAFETY: as for `alloc`.
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            // SAFETY: `ptr` came from `System` with `layout`.
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            record(new_size);
            // SAFETY: `ptr` came from `System` with `layout`.
            unsafe { System.realloc(ptr, layout, new_size) }
        }
    }

    #[global_allocator]
    static ALLOCATOR: CountingAllocator = CountingAllocator;

    /// Bytes `run` allocates on this thread, including what it frees again.
    fn allocated_bytes(run: impl FnOnce()) -> usize {
        ALLOCATED.with(|allocated| allocated.set(0));
        COUNTING.with(|counting| counting.set(true));
        run();
        COUNTING.with(|counting| counting.set(false));
        ALLOCATED.with(Cell::get)
    }

    /// One change per 40-character chunk, appended to one streamed text until it has `length` characters.
    fn stream(length: usize) -> usize {
        let tracker = track(doc());
        let chunk = "0123456789abcdefghij0123456789abcdefghij";
        allocated_bytes(|| {
            let mut streamed = 0;
            while streamed < length {
                let mut change = tracker.begin_change();
                append_text(
                    &change
                        .state()
                        .unwrap()
                        .at("content")
                        .unwrap()
                        .at(0)
                        .unwrap(),
                    "text",
                    chunk,
                )
                .unwrap();
                tracker.adopt(&change.prepare().unwrap()).unwrap();
                streamed += chunk.len();
            }
        })
    }

    #[test]
    fn costs_o_chunk_per_change_a_500_kb_stream_allocates_linearly() {
        let small = stream(50_000);
        let large = stream(500_000);
        // Ten times the text: linear growth is about 10x.
        assert!(
            (large as f64) / (small as f64) < 20.0,
            "{large} bytes for 500 KB, {small} for 50 KB"
        );
        assert!(
            (large as f64) / 12_500.0 < 40_000.0,
            "{} bytes per change",
            large / 12_500
        );
    }
}
