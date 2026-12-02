//! Port of packages/chord/test/delta-op-text-retention.test.ts at upstream 0b251093e.
//!
//! Upstream measures V8 heap growth after forced collections: a sliced string kept its whole source alive. Rust has no
//! sliced strings and no collector, so the bytes an op or a replica keeps are the capacities of the strings it holds,
//! which these tests add up against the same 2 MB bound.

mod append_op_text {
    use chord::delta::{Json, Op, apply_immutable, diff_revisions, track};
    use serde_json::json;

    use crate::delta::j;

    const COMMITS: usize = 300;

    fn base() -> String {
        "x".repeat(100_000)
    }

    fn piece(index: usize) -> String {
        format!("line {index} of a long streamed text\n")
    }

    /// The string bytes `ops` keep.
    fn op_bytes(ops: &[Op]) -> usize {
        ops.iter()
            .map(|op| match op {
                Op::Append(_, text) => text.capacity(),
                _ => 0,
            })
            .sum()
    }

    /// The string bytes `value` keeps.
    fn value_bytes(value: &Json) -> usize {
        match value {
            Json::String(text) => text.capacity(),
            Json::Array(items) => items.iter().map(value_bytes).sum(),
            Json::Object(members) => members
                .iter()
                .map(|(key, value)| key.capacity() + value_bytes(value))
                .sum(),
            _ => 0,
        }
    }

    #[test]
    fn tracker_append_ops_do_not_retain_the_string_they_were_cut_from() {
        let tracker = track(j(json!({ "text": base() })));
        let mut ops: Vec<Op> = Vec::new();
        for index in 0..COMMITS {
            let mut change = tracker.begin_change();
            let text = format!(
                "{}{}",
                tracker.value()["text"].as_str().unwrap(),
                piece(index)
            );
            change.state().unwrap().set("text", text).unwrap();
            let prepared = change.prepare().unwrap();
            ops.extend_from_slice(prepared.ops());
            tracker.adopt(&prepared).unwrap();
        }
        assert!(ops.iter().all(|op| op.verb() == "a"));
        // One copy of the text plus the op texts: well under a megabyte.
        assert!(op_bytes(&ops) + value_bytes(&tracker.value()) < 2_000_000);
    }

    #[test]
    fn diffrevisions_append_ops_do_not_retain_the_string_they_were_cut_from() {
        let mut ops: Vec<Op> = Vec::new();
        let mut text = base();
        for index in 0..COMMITS {
            let next = format!("{text}{}", piece(index));
            ops.extend(diff_revisions(
                &j(json!({ "text": text })),
                &j(json!({ "text": next })),
            ));
            text = next;
        }
        assert!(ops.iter().all(|op| op.verb() == "a"));
        assert!(op_bytes(&ops) + text.capacity() < 2_000_000);
    }

    #[test]
    fn a_replica_that_applies_a_long_stream_of_appends_retains_the_text_once_not_once_per_commit() {
        let tracker = track(j(json!({ "text": base() })));
        // Like a watch, a remote replica or Durable's conversation view: a value kept current by applying ops.
        let mut replica = j(json!({ "text": base() }));
        for index in 0..COMMITS {
            let mut change = tracker.begin_change();
            let text = format!(
                "{}{}",
                tracker.value()["text"].as_str().unwrap(),
                piece(index)
            );
            change.state().unwrap().set("text", text).unwrap();
            let prepared = change.prepare().unwrap();
            tracker.adopt(&prepared).unwrap();
            replica = apply_immutable(&replica, prepared.ops()).unwrap();
        }
        assert!(value_bytes(&replica) < 2_000_000);
        assert_eq!(replica, tracker.value());
    }
}
