//! Port of packages/chord/test/delta-tracker/tracker.test.ts at upstream 0b251093e.
//!
//! Drafts are the explicit handles of `chord::delta::Draft` (PLAN.md, section 4, "Chord delta"): `draft.key` is
//! `get` or `at`, an assignment is `set`, `delete` is `delete`, and the array mutators are methods. A read of a
//! container returns its current value where upstream returns a Proxy, so a placement taken from the draft is a
//! value. Identity (`toBe` on containers) is `Json::same`. JavaScript-only parts of a case have no Rust counterpart
//! and are left out with a comment: `isProxy` (a prepared value is a plain `Json`, never a draft), property
//! descriptors, prototypes and `Object.prototype` setters, `valueOf` coercion, `WeakRef` counts (the tracker keeps
//! its competitors in a private map), `then` lookups by Promise resolution, and values Rust's `Json` cannot hold
//! (`undefined`, functions, symbols, bigints, dates, sparse arrays, cycles, accessors).

use std::collections::HashSet;
use std::fmt::{Debug, Display};

use chord::delta::{Draft, Json, Op, Tracker, apply, assert_valid_op};

pub(crate) fn j(value: serde_json::Value) -> Json {
    Json::from(value)
}

/// `JSON.parse(JSON.stringify(value))`: a copy with containers of its own.
fn clone(value: &Json) -> Json {
    Json::from(value.to_value())
}

fn ops_json(ops: &[Op]) -> Json {
    Json::array(ops.iter().map(Op::to_json).collect())
}

fn replay(base: &Json, operations: &[Op]) -> Json {
    let operations: Vec<Op> = operations
        .iter()
        .map(|operation| assert_valid_op(&clone(&operation.to_json())).expect("a valid op"))
        .collect();
    apply(clone(base), &operations).expect("replay applies")
}

fn container_address(value: &Json) -> Option<usize> {
    match value {
        Json::Array(items) => Some(std::sync::Arc::as_ptr(items) as usize),
        Json::Object(members) => Some(std::sync::Arc::as_ptr(members) as usize),
        _ => None,
    }
}

fn expect_alias_free(value: &Json) {
    fn visit(current: &Json, path: String, seen: &mut HashSet<usize>) {
        let Some(address) = container_address(current) else {
            return;
        };
        assert!(seen.insert(address), "container at {path} aliases another");
        match current {
            Json::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    visit(item, format!("{path}[{index}]"), seen);
                }
            }
            Json::Object(members) => {
                for (key, member) in members.iter() {
                    visit(member, format!("{path}.{key}"), seen);
                }
            }
            _ => {}
        }
    }
    visit(value, "$root".to_owned(), &mut HashSet::new());
}

fn settle(tracker: &Tracker, mutate: impl FnOnce(&Draft)) -> Json {
    let base_root = tracker.value();
    let base = clone(&base_root);
    let mut change = tracker.begin_change();
    mutate(&change.state().unwrap());
    let prepared = change.prepare().unwrap();
    let candidate = clone(prepared.value());
    assert_eq!(replay(&base, prepared.ops()), candidate);
    assert_eq!(base_root, base);
    tracker.adopt(&prepared).unwrap();
    assert_eq!(base_root, base);
    assert!(tracker.value().same(prepared.value()));
    assert_eq!(tracker.value(), candidate);
    candidate
}

/// `expect(() => ...).toThrow(pattern)`.
fn throws<T: Debug, E: Display>(result: Result<T, E>, pattern: &str) {
    match result {
        Ok(value) => panic!("expected an error matching {pattern:?}, got {value:?}"),
        Err(error) => {
            let message = error.to_string();
            assert!(
                message.contains(pattern),
                "expected an error matching {pattern:?}, got {message:?}"
            );
        }
    }
}

fn keys(value: &Json) -> Vec<String> {
    value
        .as_object()
        .expect("an object")
        .keys()
        .cloned()
        .collect()
}

fn number(draft: &Draft, key: &str) -> f64 {
    draft
        .get(key)
        .unwrap()
        .and_then(|value| value.as_f64())
        .expect("a number")
}

mod delta_tracker_transactional_overlay_lifecycle {
    use chord::delta::{Op, track};
    use serde_json::json;

    use super::{j, keys, ops_json, throws};

    #[test]
    fn materializes_an_immutable_next_revision_and_adopts_it_by_pointer_swap() {
        let initial = j(json!({ "count": 1, "nested": { "text": "a" }, "values": [1] }));
        let tracker = track(initial.clone());
        assert!(tracker.value().same(&initial));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.set("count", 2.0).unwrap();
        let nested = state.at("nested").unwrap();
        let text = nested.get("text").unwrap().unwrap();
        nested
            .set("text", format!("{}b", text.as_str().unwrap()))
            .unwrap();
        state.at("values").unwrap().push([j(json!(2))]).unwrap();
        assert_eq!(
            initial,
            j(json!({ "count": 1, "nested": { "text": "a" }, "values": [1] }))
        );
        let prepared = change.prepare().unwrap();
        let next = prepared.value().clone();
        assert_eq!(prepared.base_revision(), 0);
        assert!(prepared.base().same(&initial));
        assert!(!next.same(&initial));
        // isProxy: a prepared value is a plain Json.
        assert_eq!(
            next,
            j(json!({ "count": 2, "nested": { "text": "ab" }, "values": [1, 2] }))
        );
        assert_eq!(
            ops_json(prepared.ops()),
            j(json!([
                ["s", ["count"], 2],
                ["a", ["nested", "text"], "b"],
                ["p", ["values"], 1, 0, [2]],
            ]))
        );
        assert!(tracker.value().same(&initial));
        tracker.adopt(&prepared).unwrap();
        assert_eq!(
            initial,
            j(json!({ "count": 1, "nested": { "text": "a" }, "values": [1] }))
        );
        assert!(tracker.value().same(&next));
        assert!(prepared.value().same(&next));
        assert!(prepared.base().same(&initial));
        assert!(change.state().is_err());
        assert!(state.get("count").is_err());
    }

    #[tokio::test]
    async fn keeps_a_transaction_live_across_await_and_seals_it_only_at_prepare() {
        let tracker = track(j(json!({ "left": 0, "nested": { "right": 0 } })));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.set("left", 1.0).unwrap();
        tokio::task::yield_now().await;
        state.at("nested").unwrap().set("right", 2.0).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            *prepared.value(),
            j(json!({ "left": 1, "nested": { "right": 2 } }))
        );
        throws(state.set("left", 3.0), "settled");
        tracker.adopt(&prepared).unwrap();
    }

    #[tokio::test]
    async fn allows_promise_resolution_to_inspect_a_settled_draft_without_reporting_a_false_failure()
     {
        // Promise resolution looks up `then` on a resolved Proxy; a Rust draft is a handle that nothing inspects, so
        // what remains is that a `then` key is ordinary document data and a settled draft throws on use.
        let initial: serde_json::Value =
            serde_json::from_str(r#"{"then":"document-value","value":1}"#).unwrap();
        let tracker = track(j(initial));
        let mut change = tracker.begin_change();
        let draft = change.state().unwrap();
        assert_eq!(draft.get("then").unwrap(), Some(j(json!("document-value"))));
        draft.set("value", 2.0).unwrap();
        let prepared = change.prepare().unwrap();

        tokio::task::yield_now().await;
        let resolved = draft.clone();
        throws(resolved.get("value"), "settled");

        tracker.adopt(&prepared).unwrap();
        assert_eq!(tracker.value()["then"], j(json!("document-value")));
        assert_eq!(tracker.value()["value"], j(json!(2)));

        let rows: Vec<serde_json::Value> =
            (0..4_100).map(|value| json!({ "value": value })).collect();
        let large_tracker = track(j(json!({ "rows": rows })));
        let mut large_change = large_tracker.begin_change();
        let large_draft = large_change.state().unwrap();
        let draft_rows = large_draft.at("rows").unwrap();
        for index in 0..draft_rows.len().unwrap() {
            assert!(super::number(&draft_rows.at(index).unwrap(), "value") >= 0.0);
        }
        draft_rows.at(0).unwrap().set("value", -1.0).unwrap();
        let large_prepared = large_change.prepare().unwrap();
        tokio::task::yield_now().await;
        throws(large_draft.at("rows"), "settled");
        large_tracker.adopt(&large_prepared).unwrap();
    }

    #[test]
    fn aborts_idempotently_and_revokes_held_descendants() {
        let tracker = track(j(json!({ "child": { "value": 1 } })));
        let mut change = tracker.begin_change();
        let child = change.state().unwrap().at("child").unwrap();
        child.set("value", 2.0).unwrap();
        change.abort();
        change.abort();
        assert_eq!(tracker.value()["child"]["value"], j(json!(1)));
        assert!(child.get("value").is_err());
        throws(change.prepare(), "settled");
    }

    #[test]
    fn allows_competing_contexts_and_invalidates_loser_views() {
        let tracker = track(j(json!({ "value": 0 })));
        let mut first = tracker.begin_change();
        let mut second = tracker.begin_change();
        first.state().unwrap().set("value", 1.0).unwrap();
        second.state().unwrap().set("value", 2.0).unwrap();
        let first_prepared = first.prepare().unwrap();
        let second_prepared = second.prepare().unwrap();
        let held = second_prepared.value().clone();
        tracker.adopt(&first_prepared).unwrap();
        assert_eq!(tracker.value()["value"], j(json!(1)));
        assert_eq!(held["value"], j(json!(2)));
        throws(tracker.adopt(&second_prepared), "stale");
        throws(tracker.adopt(&first_prepared), "already been used");
    }

    #[test]
    fn invalidates_competing_open_overlays_without_changing_their_base_revision() {
        let initial = j(json!({ "rows": [{ "value": 0 }, { "value": 1 }] }));
        let tracker = track(initial.clone());
        let mut stale_change = tracker.begin_change();
        let held = stale_change
            .state()
            .unwrap()
            .at("rows")
            .unwrap()
            .at(1)
            .unwrap();
        held.set("value", 2.0).unwrap();

        let mut winner = tracker.begin_change();
        winner
            .state()
            .unwrap()
            .at("rows")
            .unwrap()
            .at(0)
            .unwrap()
            .set("value", 3.0)
            .unwrap();
        let prepared = winner.prepare().unwrap();
        tracker.adopt(&prepared).unwrap();

        assert_eq!(
            initial,
            j(json!({ "rows": [{ "value": 0 }, { "value": 1 }] }))
        );
        assert_eq!(
            tracker.value(),
            j(json!({ "rows": [{ "value": 3 }, { "value": 1 }] }))
        );
        throws(held.get("value"), "settled");
        throws(stale_change.prepare(), "settled");
        stale_change.abort();
    }

    #[test]
    fn adopts_object_edits_as_ordinary_fast_layout_immutable_revisions() {
        let initial = j(json!({ "first": 1, "second": 2 }));
        let tracker = track(initial.clone());
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.set("first", 3.0).unwrap();
        state.delete("second").unwrap();
        state.set("third", 4.0).unwrap();
        let prepared = change.prepare().unwrap();
        tracker.adopt(&prepared).unwrap();
        assert!(!tracker.value().same(&initial));
        assert_eq!(initial, j(json!({ "first": 1, "second": 2 })));
        assert_eq!(tracker.value(), j(json!({ "first": 3, "third": 4 })));
        // Property descriptors: a Json member is a plain value.
        assert_eq!(keys(&tracker.value()), ["first", "third"]);
    }

    #[test]
    fn supports_adopt_then_publish_ordering_and_retained_publication_reads() {
        let tracker = track(j(json!({ "value": 0, "nested": { "count": 0 } })));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.set("value", 1.0).unwrap();
        state.at("nested").unwrap().set("count", 1.0).unwrap();
        let prepared = change.prepare().unwrap();
        let operations = prepared.ops().as_ptr();
        tracker.adopt(&prepared).unwrap();
        // Matches services/state.ts: adopt first, then inspect ops and publish prepared.value.
        assert!(std::ptr::eq(prepared.ops().as_ptr(), operations));
        let published = if prepared.ops().is_empty() {
            None
        } else {
            Some(prepared.value().clone())
        };
        assert_eq!(prepared.ops().len(), 2);
        let published = published.expect("published");
        assert!(published.same(&tracker.value()));
        assert_eq!(
            super::clone(&published),
            j(json!({ "value": 1, "nested": { "count": 1 } }))
        );

        let mut next = tracker.begin_change();
        next.state().unwrap().set("value", 2.0).unwrap();
        let next_prepared = next.prepare().unwrap();
        tracker.adopt(&next_prepared).unwrap();
        // Retained immutable publications remain at their original revision.
        assert!(!published.same(&tracker.value()));
        assert_eq!(
            *prepared.value(),
            j(json!({ "value": 1, "nested": { "count": 1 } }))
        );
        assert_eq!(
            tracker.value(),
            j(json!({ "value": 2, "nested": { "count": 1 } }))
        );
    }

    #[test]
    fn keeps_replacement_base_value_structurally_compatible_and_readable_after_adoption() {
        let original = j(json!({ "value": 0 }));
        let replacement = j(json!({ "value": 1 }));
        let tracker = track(original.clone());
        let prepared = tracker.prepare_replace(replacement.clone()).unwrap();
        assert!(prepared.base().same(&original));
        assert!(prepared.value().same(&replacement));
        tracker.adopt(&prepared).unwrap();
        assert!(prepared.base().same(&original));
        assert!(prepared.value().same(&replacement));
        assert!(prepared.value().same(&tracker.value()));
    }

    #[test]
    fn keeps_aborted_and_stale_materialized_candidates_readable() {
        let tracker = track(j(json!({ "value": 0 })));
        let mut aborted_change = tracker.begin_change();
        aborted_change.state().unwrap().set("value", 1.0).unwrap();
        let aborted = aborted_change.prepare().unwrap();
        let aborted_view = aborted.value().clone();
        aborted.abort();
        assert_eq!(aborted_view["value"], j(json!(1)));
        assert_eq!(aborted.value()["value"], j(json!(1)));

        let mut loser_change = tracker.begin_change();
        loser_change.state().unwrap().set("value", 2.0).unwrap();
        let loser = loser_change.prepare().unwrap();
        let loser_view = loser.value().clone();
        let winner = tracker.prepare_replace(j(json!({ "value": 3 }))).unwrap();
        tracker.adopt(&winner).unwrap();
        assert_eq!(loser_view["value"], j(json!(2)));
        assert_eq!(loser.value()["value"], j(json!(2)));
    }

    #[test]
    fn lets_a_settled_change_abort_its_prepared_result_without_retaining_its_context() {
        let tracker = track(j(json!({ "value": 0, "nested": { "value": 1 } })));
        let mut change = tracker.begin_change();
        change.state().unwrap().set("value", 1.0).unwrap();
        let prepared = change.prepare().unwrap();
        let operations = prepared.ops().as_ptr();
        change.abort();
        change.abort();
        assert!(std::ptr::eq(prepared.ops().as_ptr(), operations));
        assert_eq!(
            *prepared.value(),
            j(json!({ "value": 1, "nested": { "value": 1 } }))
        );
        throws(tracker.adopt(&prepared), "aborted");
    }

    #[test]
    fn rejects_foreign_and_aborted_prepared_values() {
        let first = track(j(json!({ "value": 0 })));
        let second = track(j(json!({ "value": 0 })));
        let prepared = first.prepare_replace(j(json!({ "value": 1 }))).unwrap();
        throws(second.adopt(&prepared), "different tracker");
        prepared.abort();
        prepared.abort();
        throws(first.adopt(&prepared), "aborted");
    }

    #[test]
    fn reads_deleted_own_properties_as_absent() {
        // The inherited `Object.prototype` property has no Rust counterpart: a Json object has only own members.
        let tracker = track(j(json!({ "value": 1 })));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.delete("value").unwrap();
        state.set("trackerInherited", 1.0).unwrap();
        state.delete("trackerInherited").unwrap();
        assert_eq!(state.get("value").unwrap(), None);
        assert_eq!(state.get("trackerInherited").unwrap(), None);
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.value().get("value"), None);
        tracker.adopt(&prepared).unwrap();
        assert!(keys(&tracker.value()).is_empty());
    }

    #[test]
    fn detaches_old_handles_for_deeply_equal_object_and_array_assignments_before_normalizing() {
        let initial = j(json!({
            "object": { "nested": { "value": 1 } },
            "array": [{ "value": 1 }],
            "rows": [{ "value": 1 }],
        }));
        let tracker = track(initial.clone());
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let old_object = state.at("object").unwrap();
        let old_array = state.at("array").unwrap();
        let old_row = state.at("rows").unwrap().at(0).unwrap();
        state
            .set("object", j(json!({ "nested": { "value": 1 } })))
            .unwrap();
        state.set("array", j(json!([{ "value": 1 }]))).unwrap();
        state
            .at("rows")
            .unwrap()
            .set(0, j(json!({ "value": 1 })))
            .unwrap();
        // `not.toBe(oldObject)`: Proxy identity; the writes below show that the old handles are detached.
        old_object.at("nested").unwrap().set("value", 9.0).unwrap();
        old_array.at(0).unwrap().set("value", 9.0).unwrap();
        old_row.set("value", 9.0).unwrap();
        assert_eq!(
            state.value().unwrap(),
            j(json!({
                "object": { "nested": { "value": 1 } },
                "array": [{ "value": 1 }],
                "rows": [{ "value": 1 }],
            }))
        );
        let prepared = change.prepare().unwrap();
        assert!(prepared.ops().is_empty());
        tracker.adopt(&prepared).unwrap();
        let value = tracker.value();
        assert!(value.same(&initial));
        assert!(value["object"].same(&initial["object"]));
        assert!(value["array"].same(&initial["array"]));
        assert!(value["rows"][0].same(&initial["rows"][0]));
    }

    #[test]
    fn normalizes_a_deeply_equal_replacement_without_changing_committed_identity() {
        let initial = j(json!({ "nested": { "value": 1 }, "rows": [1, 2, 3] }));
        let tracker = track(initial.clone());
        let prepared = tracker
            .prepare_replace(j(json!({ "nested": { "value": 1 }, "rows": [1, 2, 3] })))
            .unwrap();
        assert!(prepared.ops().is_empty());
        tracker.adopt(&prepared).unwrap();
        assert!(tracker.value().same(&initial));
    }

    #[test]
    fn takes_o_1_immutable_ownership_for_replacement_and_its_operation_payload() {
        let tracker = track(j(json!({ "value": 0, "rows": [] })));
        let replacement = j(json!({ "value": 1, "rows": [{ "value": 2 }] }));
        let prepared = tracker.prepare_replace(replacement.clone()).unwrap();
        assert!(prepared.base().same(&tracker.value()));
        assert!(prepared.value().same(&replacement));
        let operations = prepared.ops();
        assert_eq!(
            ops_json(operations),
            j(json!([["r", { "value": 1, "rows": [{ "value": 2 }] }]]))
        );
        let Op::Replace(payload) = &operations[0] else {
            panic!("expected a replace op");
        };
        assert!(payload.same(&replacement));
        tracker.adopt(&prepared).unwrap();
        assert!(tracker.value().same(&replacement));
    }
}

mod delta_tracker_competing_changes {
    use chord::delta::{Change, track};
    use serde_json::json;

    use super::{j, throws};

    // `countWeakRefs` counts `WeakRef` constructions; the Rust tracker keeps its competitors in a private map, so these
    // cases check the values and stale results only.

    #[test]
    fn tracks_one_change_at_a_time_without_a_weakref() {
        let tracker = track(j(json!({ "value": 0, "child": { "rows": [0] } })));
        for index in 1..=100 {
            let index = f64::from(index);
            let mut change = tracker.begin_change();
            let state = change.state().unwrap();
            state.set("value", index).unwrap();
            state
                .at("child")
                .unwrap()
                .at("rows")
                .unwrap()
                .push([j(json!(index))])
                .unwrap();
            state.set("child", j(json!({ "rows": [index] }))).unwrap();
            tracker.adopt(&change.prepare().unwrap()).unwrap();
            tracker.begin_change().abort();
            let mut aborted = tracker.begin_change();
            aborted.state().unwrap().set("value", -1.0).unwrap();
            aborted.prepare().unwrap().abort();
            tracker
                .adopt(
                    &tracker
                        .prepare_replace(j(json!({ "value": index, "child": { "rows": [index] } })))
                        .unwrap(),
                )
                .unwrap();
        }
        assert_eq!(
            tracker.value(),
            j(json!({ "value": 100, "child": { "rows": [100] } }))
        );
        assert_eq!(tracker.revision(), 200);
    }

    #[test]
    fn makes_the_older_of_two_open_drafts_stale_when_the_newer_is_adopted() {
        let tracker = track(j(json!({ "value": 0, "child": { "value": 0 } })));
        let mut older = tracker.begin_change();
        let held = older.state().unwrap().at("child").unwrap();
        held.set("value", 1.0).unwrap();
        let mut newer = tracker.begin_change();
        newer.state().unwrap().set("value", 2.0).unwrap();
        tracker.adopt(&newer.prepare().unwrap()).unwrap();
        assert_eq!(
            tracker.value(),
            j(json!({ "value": 2, "child": { "value": 0 } }))
        );
        throws(held.get("value"), "settled");
        throws(older.state(), "settled");
        throws(older.prepare(), "settled");
        older.abort();
    }

    #[test]
    fn makes_the_newer_of_two_open_drafts_stale_when_the_older_is_adopted() {
        let tracker = track(j(json!({ "value": 0, "child": { "value": 0 } })));
        let mut older = tracker.begin_change();
        older.state().unwrap().set("value", 1.0).unwrap();
        let mut newer = tracker.begin_change();
        let held = newer.state().unwrap().at("child").unwrap();
        held.set("value", 2.0).unwrap();
        tracker.adopt(&older.prepare().unwrap()).unwrap();
        assert_eq!(
            tracker.value(),
            j(json!({ "value": 1, "child": { "value": 0 } }))
        );
        throws(held.get("value"), "settled");
        throws(newer.prepare(), "settled");
        // The tracker moved on: the next change is tracked as the only one again.
        let mut next = tracker.begin_change();
        next.state().unwrap().set("value", 3.0).unwrap();
        tracker.adopt(&next.prepare().unwrap()).unwrap();
        assert_eq!(
            tracker.value(),
            j(json!({ "value": 3, "child": { "value": 0 } }))
        );
    }

    #[test]
    fn makes_every_other_of_three_drafts_stale_open_or_prepared_whichever_is_adopted() {
        for winner in [0usize, 1, 2] {
            let tracker = track(j(json!({ "value": 0, "rows": [{ "value": 0 }] })));
            let mut changes: Vec<Change> = vec![
                tracker.begin_change(),
                tracker.begin_change(),
                tracker.begin_change(),
            ];
            let held: Vec<_> = changes
                .iter()
                .map(|change| change.state().unwrap().at("rows").unwrap().at(0).unwrap())
                .collect();
            for (index, row) in held.iter().enumerate() {
                row.set("value", (index + 1) as f64).unwrap();
            }
            let prepared = changes[(winner + 1) % 3].prepare().unwrap();
            tracker.adopt(&changes[winner].prepare().unwrap()).unwrap();
            assert_eq!(
                tracker.value(),
                j(json!({ "value": 0, "rows": [{ "value": winner + 1 }] }))
            );
            throws(tracker.adopt(&prepared), "stale");
            throws(held[(winner + 2) % 3].get("value"), "settled");
            throws(changes[(winner + 2) % 3].prepare(), "settled");
            assert_eq!(
                *prepared.value(),
                j(json!({ "value": 0, "rows": [{ "value": ((winner + 1) % 3) + 1 }] }))
            );
        }
    }

    #[test]
    fn keeps_an_abandoned_draft_a_competitor_of_the_next_change_through_one_weakref() {
        let tracker = track(j(json!({ "value": 0, "child": { "value": 0 } })));
        let mut abandoned = tracker.begin_change();
        let abandoned_child = abandoned.state().unwrap().at("child").unwrap();
        abandoned_child.set("value", 1.0).unwrap();
        let mut next = tracker.begin_change();
        next.state().unwrap().set("value", 2.0).unwrap();
        tracker.adopt(&next.prepare().unwrap()).unwrap();
        let mut after = tracker.begin_change();
        after.state().unwrap().set("value", 3.0).unwrap();
        tracker.adopt(&after.prepare().unwrap()).unwrap();
        assert_eq!(
            tracker.value(),
            j(json!({ "value": 3, "child": { "value": 0 } }))
        );
        throws(abandoned_child.get("value"), "settled");
        throws(abandoned.prepare(), "settled");
    }
}

mod delta_tracker_policy_view {
    use chord::delta::{Json, decoder, encoder, track};
    use serde_json::json;

    use super::{clone, j, keys, ops_json, replay, settle, throws};

    #[test]
    fn supports_native_reads_descriptors_keys_iteration_map_and_json() {
        let tracker = track(j(json!({ "values": [1, 2, 3], "object": { "a": 1 } })));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let values = state.at("values").unwrap();
        let object = state.at("object").unwrap();
        values.splice(1, 1, [j(json!(4)), j(json!(5))]).unwrap();
        object.set("b", 2.0).unwrap();
        // Array.isArray, Object.keys of an array and descriptors read the Proxy; a handle reads its value.
        assert!(values.value().unwrap().as_array().is_some());
        assert_eq!(values.len().unwrap(), 4);
        assert_eq!(values.value().unwrap(), j(json!([1, 4, 5, 3])));
        let doubled: Vec<f64> = values
            .value()
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value.as_f64().unwrap() * 2.0)
            .collect();
        assert_eq!(doubled, [2.0, 8.0, 10.0, 6.0]);
        assert_eq!(values.get(2).unwrap(), Some(j(json!(5))));
        assert_eq!(keys(&object.value().unwrap()), ["a", "b"]);
        assert_eq!(
            clone(&state.value().unwrap()),
            j(json!({ "values": [1, 4, 5, 3], "object": { "a": 1, "b": 2 } }))
        );
        change.abort();
    }

    #[test]
    fn keeps_document_keys_distinct_from_object_proxy_target_fields() {
        let tracker = track(j(json!({
            "object": {
                "context": 1,
                "base": 2,
                "parent": 3,
                "dirty": 4,
                "target": 5,
                "proxy": 6,
            },
        })));
        let mut change = tracker.begin_change();
        let object = change.state().unwrap().at("object").unwrap();
        object.set("context", 7.0).unwrap();
        object.set("proxy", 8.0).unwrap();
        assert_eq!(
            keys(&object.value().unwrap()),
            ["context", "base", "parent", "dirty", "target", "proxy"]
        );
        let prepared = change.prepare().unwrap();
        assert_eq!(
            prepared.value()["object"],
            j(json!({ "context": 7, "base": 2, "parent": 3, "dirty": 4, "target": 5, "proxy": 8 }))
        );
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn keeps_native_coercion_side_effects_and_string_operation_forms() {
        let tracker = track(j(
            json!({ "text": "abcdefgh", "values": [1, 2, 3], "marker": 0 }),
        ));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let text = state.get("text").unwrap().unwrap();
        state
            .set("text", format!("{}xyz", &text.as_str().unwrap()[3..]))
            .unwrap();
        // `splice` coerces its start with `valueOf`, which writes `marker` before the splice; Rust evaluates the
        // arguments first, so the write comes first here too.
        state.set("marker", 1.0).unwrap();
        state
            .at("values")
            .unwrap()
            .splice(1, 1, [j(json!(4))])
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            *prepared.value(),
            j(json!({ "text": "defghxyz", "values": [1, 4, 3], "marker": 1 }))
        );
        let operations = ops_json(prepared.ops());
        let operations = operations.as_array().unwrap();
        assert!(operations.contains(&j(json!(["t", ["text"], 3]))));
        assert!(operations.contains(&j(json!(["a", ["text"], "xyz"]))));
        let wire = encoder().encode(prepared.ops());
        let decoded = decoder().decode_wire(&wire).unwrap();
        assert_eq!(replay(&tracker.value(), &decoded), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn emits_deletion_and_supports_root_arrays() {
        let object_tracker = track(j(json!({ "keep": 1, "remove": 2 })));
        settle(&object_tracker, |draft| {
            draft.delete("remove").unwrap();
        });
        assert_eq!(object_tracker.value(), j(json!({ "keep": 1 })));

        let array_tracker = track(j(json!([1, 2, 3])));
        settle(&array_tracker, |draft| {
            draft.reverse().unwrap();
            draft.push([j(json!(4))]).unwrap();
        });
        assert_eq!(array_tracker.value(), j(json!([3, 2, 1, 4])));
    }

    #[test]
    fn preserves_native_object_key_order_after_delete_and_re_add() {
        let tracker = track(j(json!({ "first": 1, "second": 2 })));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.delete("first").unwrap();
        state.set("first", 1.0).unwrap();
        assert_eq!(keys(&state.value().unwrap()), ["second", "first"]);
        let prepared = change.prepare().unwrap();
        tracker.adopt(&prepared).unwrap();
        assert_eq!(keys(&tracker.value()), ["second", "first"]);
    }

    #[test]
    fn orders_new_integer_like_object_keys_before_strings_for_recipe_visible_reads() {
        let tracker = track(j(json!({ "object": { "label": "x" }, "first": "" })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let object = state.at("object").unwrap();
        object.set("2", "two").unwrap();
        object.set("1", "one").unwrap();
        assert_eq!(keys(&object.value().unwrap()), ["1", "2", "label"]);
        let first = keys(&object.value().unwrap())[0].clone();
        state.set("first", first.as_str()).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.value()["first"], j(json!("1")));
        assert_eq!(keys(&prepared.value()["object"]), ["1", "2", "label"]);
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
        assert_eq!(tracker.value()["first"], j(json!("1")));
        assert_eq!(keys(&tracker.value()["object"]), ["1", "2", "label"]);
    }

    #[test]
    fn normalizes_deeply_equal_container_assignments_before_direct_candidate_materialization() {
        let initial = j(json!({ "child": { "a": 1, "b": 2 }, "count": 0 }));
        let tracker = track(initial.clone());
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.set("child", j(json!({ "b": 2, "a": 1 }))).unwrap();
        state.set("count", 1.0).unwrap();
        let prepared = change.prepare().unwrap();
        let replayed = replay(&initial, prepared.ops());
        assert_eq!(ops_json(prepared.ops()), j(json!([["s", ["count"], 1]])));
        assert_eq!(keys(&prepared.value()["child"]), ["a", "b"]);
        assert_eq!(keys(&replayed["child"]), ["a", "b"]);
        assert_eq!(*prepared.value(), replayed);
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn keeps_native_integer_and_string_ordering_across_deletion_and_re_addition() {
        let tracker = track(j(json!({
            "object": { "1": "one", "2": "two", "first": "a", "second": "b" },
        })));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let object = state.at("object").unwrap();
        object.delete("2").unwrap();
        object.set("2", "two").unwrap();
        object.delete("first").unwrap();
        object.set("first", "a").unwrap();
        object.set("3", "three").unwrap();
        object.set("0", "zero").unwrap();
        assert_eq!(
            keys(&object.value().unwrap()),
            ["0", "1", "2", "3", "second", "first"]
        );
        let prepared = change.prepare().unwrap();
        assert_eq!(
            keys(&prepared.value()["object"]),
            ["0", "1", "2", "3", "second", "first"]
        );
        tracker.adopt(&prepared).unwrap();
        assert_eq!(
            keys(&tracker.value()["object"]),
            ["0", "1", "2", "3", "second", "first"]
        );
    }

    /// Rust objects have no prototype, so this ports the key order on the object upstream builds with
    /// `Object.create(null)`; the prototype assertions have no Rust meaning.
    #[test]
    fn orders_integer_like_keys_on_null_prototype_objects() {
        let mut object = chord::delta::JsonObject::new();
        object.insert("label".to_owned(), j(json!("x")));
        let mut root = chord::delta::JsonObject::new();
        root.insert("object".to_owned(), Json::object(object));
        let tracker = track(Json::object(root));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let object = state.at("object").unwrap();
        object.set("2", "two").unwrap();
        object.set("1", "one").unwrap();
        assert_eq!(keys(&object.value().unwrap()), ["1", "2", "label"]);
        let prepared = change.prepare().unwrap();
        assert_eq!(keys(&prepared.value()["object"]), ["1", "2", "label"]);
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
        assert_eq!(keys(&tracker.value()["object"]), ["1", "2", "label"]);
    }

    // skip: forwards borrowed mutators to ordinary generic array receivers: js-only: a draft's array methods are Rust methods of the handle and cannot be called on another receiver

    // skip: matches native structural coercion ordering for splice, fill, and copyWithin: js-only: `valueOf` coercion of offsets inside native array methods; Rust offsets are integers evaluated before the call

    // skip: does not report inherited methods as own array properties: js-only: property descriptors and inherited methods of a Proxy

    #[test]
    fn keeps_repeated_identical_writes_instead_of_reverting_their_pending_override() {
        let tracker = track(j(json!({ "value": 0, "values": [0] })));
        settle(&tracker, |draft| {
            draft.set("value", 1.0).unwrap();
            draft.set("value", 1.0).unwrap();
            let values = draft.at("values").unwrap();
            values.set(0, Json::Null).unwrap();
            values.set(0, Json::Null).unwrap();
            values.push([j(json!(2))]).unwrap();
            values.set(1, Json::Null).unwrap();
            values.set(1, Json::Null).unwrap();
        });
        assert_eq!(
            tracker.value(),
            j(json!({ "value": 1, "values": [null, null] }))
        );
    }

    #[test]
    fn rejects_array_index_gaps_without_mutation_while_allowing_replacement_and_append() {
        let tracker = track(j(json!({ "values": [1, 2] })));
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        throws(values.set(3, 4.0), "holes");
        assert_eq!(values.value().unwrap(), j(json!([1, 2])));
        assert_eq!(tracker.value()["values"], j(json!([1, 2])));

        values.set(1, 9.0).unwrap();
        values.set(2, 3.0).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.value()["values"], j(json!([1, 9, 3])));
        assert_eq!(replay(&tracker.value(), prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
        assert_eq!(tracker.value()["values"], j(json!([1, 9, 3])));
    }

    #[test]
    fn supports_optional_deletion_explicit_null_length_growth_shrinking_and_default_sort() {
        let tracker = track(j(json!({ "optional": "remove", "values": [3, 1, 2] })));
        settle(&tracker, |draft| {
            // `draft.optional = undefined` deletes the key.
            draft.delete("optional").unwrap();
            let values = draft.at("values").unwrap();
            values.set_len(5).unwrap();
            assert_eq!(values.value().unwrap(), j(json!([3, 1, 2, null, null])));
            values.set_len(4).unwrap();
            values.sort().unwrap();
            throws(values.delete(0), "holes");
        });
        assert_eq!(tracker.value(), j(json!({ "values": [1, 2, 3, null] })));
    }

    #[test]
    fn enumerates_wide_objects_without_duplicate_keys() {
        let tracker = track(j(json!({ "values": {} })));
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        for index in 0..20_000 {
            values
                .set(format!("field{index}"), f64::from(index))
                .unwrap();
        }
        let keys = keys(&values.value().unwrap());
        assert_eq!(keys.len(), 20_000);
        assert_eq!(keys[0], "field0");
        assert_eq!(keys.last().unwrap(), "field19999");
        change.abort();
    }

    #[test]
    fn does_not_dirty_read_only_traversals() {
        let tracker = track(j(json!({ "nested": { "rows": [{ "value": 1 }] } })));
        let mut change = tracker.begin_change();
        assert_eq!(
            change
                .state()
                .unwrap()
                .at("nested")
                .unwrap()
                .at("rows")
                .unwrap()
                .at(0)
                .unwrap()
                .get("value")
                .unwrap(),
            Some(j(json!(1)))
        );
        let prepared = change.prepare().unwrap();
        assert!(prepared.ops().is_empty());
        tracker.adopt(&prepared).unwrap();
    }

    // skip: uses one proxy identity per accessed container: js-only: Proxy identity; a Rust draft handle has no identity to compare
}

mod delta_tracker_by_value_placements {
    use std::sync::Arc;

    use chord::delta::{Json, Op, track};
    use serde_json::json;

    use super::{clone, expect_alias_free, j, ops_json, replay, throws};

    #[test]
    fn clones_property_index_push_unshift_splice_fill_and_copywithin_placements() {
        let tracker = track(j(json!({
            "property": null,
            "values": [{ "value": 0 }, { "value": 1 }, { "value": 2 }],
        })));
        let mut external = j(json!({ "value": 5 }));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let values = state.at("values").unwrap();
        state.set("property", external.clone()).unwrap();
        values.set(0, external.clone()).unwrap();
        values.push([external.clone()]).unwrap();
        values.unshift([external.clone()]).unwrap();
        values.splice(2, 0, [external.clone()]).unwrap();
        // `external.value = 99`: the caller changes its own value after placing it.
        let Json::Object(members) = &mut external else {
            unreachable!()
        };
        Arc::make_mut(members).insert("value".to_owned(), j(json!(99)));
        values
            .fill(values.get(0).unwrap().unwrap(), Some(1), Some(3))
            .unwrap();
        values.copy_within(3, 0, Some(2)).unwrap();
        let prepared = change.prepare().unwrap();
        let candidate = clone(prepared.value());
        assert_eq!(candidate["property"], j(json!({ "value": 5 })));
        assert_eq!(
            Json::array(candidate["values"].as_array().unwrap()[0..5].to_vec()),
            j(json!([
                { "value": 5 },
                { "value": 5 },
                { "value": 5 },
                { "value": 5 },
                { "value": 5 },
            ]))
        );
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn rejects_non_strict_json_placements_before_changing_the_draft() {
        // `undefined`, functions, symbols, bigints, dates, sparse arrays, cycles and accessors cannot be put in a
        // Json; the non-finite numbers can.
        let initial = j(json!({
            "optional": "remove",
            "payload": null,
            "number": 0,
            "values": [1, 2],
        }));
        let tracker = track(initial.clone());
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let values = state.at("values").unwrap();

        throws(values.set(0, f64::NAN), "strict JSON");
        throws(
            values.push([j(json!({ "staged": true })), Json::Number(f64::NAN)]),
            "strict JSON",
        );
        throws(values.unshift([Json::Number(f64::INFINITY)]), "strict JSON");
        throws(values.splice(1, 0, [Json::Number(f64::NAN)]), "strict JSON");
        throws(values.fill(f64::NAN, None, None), "strict JSON");
        let mut nested = chord::delta::JsonObject::new();
        nested.insert("nested".to_owned(), Json::Number(f64::NAN));
        throws(state.set("payload", Json::object(nested)), "strict JSON");
        throws(state.set("number", f64::NAN), "strict JSON");
        throws(state.set("number", f64::INFINITY), "strict JSON");

        assert_eq!(state.value().unwrap(), initial);
        state.delete("optional").unwrap();
        state.set("payload", j(json!({ "valid": true }))).unwrap();
        values.push([j(json!({ "valid": true }))]).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            *prepared.value(),
            j(
                json!({ "payload": { "valid": true }, "number": 0, "values": [1, 2, { "valid": true }] })
            )
        );
        assert_eq!(replay(&initial, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn expands_repeated_source_aliases_into_independent_placements() {
        let tracker = track(j(json!({ "left": null, "right": null, "rows": [] })));
        let shared = j(json!({ "nested": { "value": 1 } }));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.set("left", shared.clone()).unwrap();
        state.set("right", shared.clone()).unwrap();
        let rows = state.at("rows").unwrap();
        rows.push([shared.clone(), shared.clone()]).unwrap();
        state
            .at("left")
            .unwrap()
            .at("nested")
            .unwrap()
            .set("value", 9.0)
            .unwrap();
        rows.at(0)
            .unwrap()
            .at("nested")
            .unwrap()
            .set("value", 8.0)
            .unwrap();
        let prepared = change.prepare().unwrap();
        let value = prepared.value();
        assert_eq!(
            *value,
            j(json!({
                "left": { "nested": { "value": 9 } },
                "right": { "nested": { "value": 1 } },
                "rows": [{ "nested": { "value": 8 } }, { "nested": { "value": 1 } }],
            }))
        );
        assert!(!value["left"].same(&value["right"]));
        assert!(!value["rows"][0].same(&value["rows"][1]));
        assert_eq!(replay(&tracker.value(), prepared.ops()), *value);
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn deep_clones_draft_sourced_placements_within_and_across_revisions() {
        let tracker = track(j(json!({
            "a": { "child": { "value": 1 } },
            "b": null,
            "rows": [{ "child": { "value": 1 } }, { "child": { "value": 2 } }],
        })));
        let mut first = tracker.begin_change();
        let state = first.state().unwrap();
        state.set("b", state.get("a").unwrap().unwrap()).unwrap();
        state
            .at("b")
            .unwrap()
            .at("child")
            .unwrap()
            .set("value", 3.0)
            .unwrap();
        let rows = state.at("rows").unwrap();
        rows.set(1, rows.get(0).unwrap().unwrap()).unwrap();
        let first_prepared = first.prepare().unwrap();
        let value = first_prepared.value();
        assert_eq!(value["a"]["child"]["value"], j(json!(1)));
        assert_eq!(value["b"]["child"]["value"], j(json!(3)));
        assert!(!value["a"].same(&value["b"]));
        assert!(!value["a"]["child"].same(&value["b"]["child"]));
        assert!(!value["rows"][0].same(&value["rows"][1]));
        assert!(!value["rows"][0]["child"].same(&value["rows"][1]["child"]));
        expect_alias_free(value);
        tracker.adopt(&first_prepared).unwrap();

        let base = clone(&tracker.value());
        let mut second = tracker.begin_change();
        second
            .state()
            .unwrap()
            .at("rows")
            .unwrap()
            .at(1)
            .unwrap()
            .at("child")
            .unwrap()
            .set("value", 4.0)
            .unwrap();
        let second_prepared = second.prepare().unwrap();
        let child_values: Vec<Json> = second_prepared.value()["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["child"]["value"].clone())
            .collect();
        assert_eq!(Json::array(child_values), j(json!([1, 4])));
        assert_eq!(
            replay(&base, second_prepared.ops()),
            *second_prepared.value()
        );
        expect_alias_free(second_prepared.value());
        tracker.adopt(&second_prepared).unwrap();
    }

    #[test]
    fn distinguishes_raw_committed_references_from_draft_references() {
        let tracker = track(j(
            json!({ "source": { "value": 1 }, "rawCopy": null, "draftCopy": null }),
        ));
        let raw = tracker.value()["source"].clone();
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.at("source").unwrap().set("value", 2.0).unwrap();
        state.set("rawCopy", raw).unwrap();
        state
            .set("draftCopy", state.get("source").unwrap().unwrap())
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            *prepared.value(),
            j(
                json!({ "source": { "value": 2 }, "rawCopy": { "value": 1 }, "draftCopy": { "value": 2 } })
            )
        );
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn folds_edits_to_introduced_object_and_array_subtrees_into_placement_payloads() {
        let tracker = track(j(json!({ "nested": null, "rows": [] })));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state
            .set("nested", j(json!({ "rows": [{ "value": 1 }] })))
            .unwrap();
        let nested_rows = state.at("nested").unwrap().at("rows").unwrap();
        nested_rows.at(0).unwrap().set("value", 2.0).unwrap();
        nested_rows.push([j(json!({ "value": 3 }))]).unwrap();
        let rows = state.at("rows").unwrap();
        rows.push([j(json!({ "values": [1] }))]).unwrap();
        rows.at(0)
            .unwrap()
            .at("values")
            .unwrap()
            .push([j(json!(2))])
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            ops_json(prepared.ops()),
            j(json!([
                ["s", ["nested"], { "rows": [{ "value": 2 }, { "value": 3 }] }],
                ["p", ["rows"], 0, 0, [{ "values": [1, 2] }]],
            ]))
        );
        assert_eq!(replay(&tracker.value(), prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn folds_pathological_operation_counts_without_payload_cost_estimation() {
        let wide: serde_json::Map<String, serde_json::Value> = (0..5_000)
            .map(|index| (format!("field{index}"), json!(0)))
            .collect();
        let wide_tracker = track(j(serde_json::Value::Object(wide)));
        let wide_base = clone(&wide_tracker.value());
        let mut wide_change = wide_tracker.begin_change();
        let wide_state = wide_change.state().unwrap();
        for index in 0..5_000 {
            wide_state.set(format!("field{index}"), 1.0).unwrap();
        }
        let wide_prepared = wide_change.prepare().unwrap();
        assert_eq!(wide_prepared.ops().len(), 1);
        assert_eq!(wide_prepared.ops()[0].verb(), "r");
        assert_eq!(
            replay(&wide_base, wide_prepared.ops()),
            *wide_prepared.value()
        );
        wide_tracker.adopt(&wide_prepared).unwrap();

        let rows: Vec<serde_json::Value> =
            (0..15_000).map(|value| json!({ "value": value })).collect();
        let sparse_tracker = track(j(json!({ "rows": rows })));
        let sparse_base = clone(&sparse_tracker.value());
        let mut sparse_change = sparse_tracker.begin_change();
        let sparse_rows = sparse_change.state().unwrap().at("rows").unwrap();
        for index in (0..15_000).step_by(3) {
            sparse_rows
                .at(index)
                .unwrap()
                .set("value", -(index as f64) - 1.0)
                .unwrap();
        }
        let sparse_prepared = sparse_change.prepare().unwrap();
        assert_eq!(sparse_prepared.ops().len(), 1);
        assert_eq!(sparse_prepared.ops()[0].verb(), "r");
        assert_eq!(
            replay(&sparse_base, sparse_prepared.ops()),
            *sparse_prepared.value()
        );
        sparse_tracker.adopt(&sparse_prepared).unwrap();
    }

    #[test]
    fn shares_immutable_operation_placements_with_the_materialized_candidate() {
        let tracker = track(j(json!({ "rows": [] })));
        let mut change = tracker.begin_change();
        change
            .state()
            .unwrap()
            .at("rows")
            .unwrap()
            .push([j(json!({ "value": 1 }))])
            .unwrap();
        let prepared = change.prepare().unwrap();
        // isProxy over every op value: ops hold plain Json.
        let Op::Splice(_, _, _, items) = &prepared.ops()[0] else {
            panic!("expected splice");
        };
        assert!(items[0].same(&prepared.value()["rows"][0]));
        tracker.adopt(&prepared).unwrap();
        assert!(tracker.value().same(prepared.value()));
    }
}

/// `(left, right) => left - right` on numbers.
fn by_number(left: &Json, right: &Json) -> std::cmp::Ordering {
    left.as_f64().unwrap().total_cmp(&right.as_f64().unwrap())
}

/// `(left, right) => left[key] - right[key]`.
fn by_key(key: &'static str) -> impl Fn(&Json, &Json) -> std::cmp::Ordering {
    move |left, right| by_number(&left[key], &right[key])
}

mod delta_tracker_piece_arrays {
    use chord::delta::{Draft, Json, Op, track};
    use serde_json::json;

    use super::{by_key, by_number, clone, expect_alias_free, j, number, ops_json, replay, settle};

    fn numbers(count: usize) -> Vec<serde_json::Value> {
        (0..count).map(|value| json!(value)).collect()
    }

    fn rows(count: usize) -> Vec<serde_json::Value> {
        (0..count).map(|value| json!({ "value": value })).collect()
    }

    #[test]
    fn emits_one_insert_for_an_append_to_a_long_array() {
        let tracker = track(j(json!({ "values": numbers(10_000) })));
        let mut change = tracker.begin_change();
        change
            .state()
            .unwrap()
            .at("values")
            .unwrap()
            .push([j(json!(-1))])
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            ops_json(prepared.ops()),
            j(json!([["p", ["values"], 10_000, 0, [-1]]]))
        );
        tracker.adopt(&prepared).unwrap();
        let values = tracker.value()["values"].as_array().unwrap().clone();
        assert_eq!(*values.last().unwrap(), j(json!(-1)));
        assert_eq!(values.len(), 10_001);
    }

    #[test]
    fn emits_removals_from_the_end_backwards_then_inserts_when_kept_elements_keep_their_order() {
        let mutate = |draft: &Draft| {
            draft.shift().unwrap(); // gap before the first kept element
            draft.splice(1, 2, [j(json!(20))]).unwrap(); // gap between kept elements, with an insert
            draft.splice(5, 1, []).unwrap(); // another gap
            draft.pop().unwrap(); // gap after the last kept element
            draft.push([j(json!(30))]).unwrap();
        };
        let tracker = track(j(json!({ "values": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9] })));
        let values = settle(&tracker, |draft| mutate(&draft.at("values").unwrap()));
        assert_eq!(values["values"], j(json!([1, 20, 4, 5, 6, 8, 30])));
        let other = track(j(json!({ "values": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9] })));
        let mut change = other.begin_change();
        mutate(&change.state().unwrap().at("values").unwrap());
        assert_eq!(
            ops_json(change.prepare().unwrap().ops()),
            j(json!([
                ["p", ["values"], 9, 1, []],
                ["p", ["values"], 7, 1, []],
                ["p", ["values"], 2, 2, []],
                ["p", ["values"], 0, 1, []],
                ["p", ["values"], 1, 0, [20]],
                ["p", ["values"], 6, 0, [30]],
            ]))
        );
    }

    #[test]
    fn emits_a_permutation_when_kept_elements_change_order() {
        type MutateNative = fn(&mut Vec<i64>);
        type MutateDraft = fn(&Draft);
        fn parity(left: i64, right: i64) -> std::cmp::Ordering {
            (left % 2).cmp(&(right % 2)).then(left.cmp(&right))
        }
        let mutations: [(MutateNative, MutateDraft); 2] = [
            (
                |values| values.reverse(),
                |values| values.reverse().unwrap(),
            ),
            (
                |values| values.sort_by(|left, right| parity(*left, *right)),
                |values| {
                    values
                        .sort_by(|left, right| {
                            parity(
                                left.as_f64().unwrap() as i64,
                                right.as_f64().unwrap() as i64,
                            )
                        })
                        .unwrap()
                },
            ),
        ];
        for (mutate_native, mutate_draft) in mutations {
            let tracker = track(j(json!({ "values": [0, 1, 2, 3, 4] })));
            let mut expected = vec![0, 1, 2, 3, 4];
            mutate_native(&mut expected);
            let mut change = tracker.begin_change();
            mutate_draft(&change.state().unwrap().at("values").unwrap());
            let prepared = change.prepare().unwrap();
            assert!(
                prepared
                    .ops()
                    .iter()
                    .any(|operation| operation.verb() == "m")
            );
            assert_eq!(
                replay(&tracker.value(), prepared.ops()),
                j(json!({ "values": expected }))
            );
        }
    }

    #[test]
    fn keeps_adoption_independent_from_mutable_detached_permutation_metadata() {
        let tracker = track(j(json!({ "values": [3, 1, 2] })));
        let mut change = tracker.begin_change();
        change
            .state()
            .unwrap()
            .at("values")
            .unwrap()
            .sort_by(by_number)
            .unwrap();
        let prepared = change.prepare().unwrap();
        let Some(Op::Permute(_, permutation)) = prepared
            .ops()
            .iter()
            .find(|operation| operation.verb() == "m")
        else {
            panic!("expected permutation");
        };
        // Prepared ops are immutable in Rust; reversing a copy of the permutation leaves adoption alone too.
        let mut permutation = permutation.clone();
        permutation.reverse();
        tracker.adopt(&prepared).unwrap();
        assert_eq!(tracker.value()["values"], j(json!([1, 2, 3])));
    }

    #[test]
    fn matches_native_splice_with_zero_or_one_argument() {
        // `splice()` is `splice(0, 0)`, and `splice(start)` removes everything from `start`.
        let no_arguments = track(j(json!({ "values": [1, 2, 3] })));
        let mut no_arguments_change = no_arguments.begin_change();
        assert!(
            no_arguments_change
                .state()
                .unwrap()
                .at("values")
                .unwrap()
                .splice(0, 0, [])
                .unwrap()
                .is_empty()
        );
        let no_arguments_prepared = no_arguments_change.prepare().unwrap();
        assert_eq!(no_arguments_prepared.value()["values"], j(json!([1, 2, 3])));
        assert!(no_arguments_prepared.ops().is_empty());
        no_arguments.adopt(&no_arguments_prepared).unwrap();

        let one_argument = track(j(json!({ "values": [1, 2, 3, 4] })));
        let mut one_argument_change = one_argument.begin_change();
        assert_eq!(
            Json::array(
                one_argument_change
                    .state()
                    .unwrap()
                    .at("values")
                    .unwrap()
                    .splice(1, usize::MAX, [])
                    .unwrap()
            ),
            j(json!([2, 3, 4]))
        );
        let one_argument_prepared = one_argument_change.prepare().unwrap();
        assert_eq!(one_argument_prepared.value()["values"], j(json!([1])));
        assert_eq!(
            replay(&one_argument.value(), one_argument_prepared.ops()),
            *one_argument_prepared.value()
        );
        one_argument.adopt(&one_argument_prepared).unwrap();

        let past_end = track(j(json!({ "values": [1, 2, 3] })));
        let mut past_end_change = past_end.begin_change();
        assert!(
            past_end_change
                .state()
                .unwrap()
                .at("values")
                .unwrap()
                .splice(3, usize::MAX, [])
                .unwrap()
                .is_empty()
        );
        let past_end_prepared = past_end_change.prepare().unwrap();
        assert_eq!(past_end_prepared.value()["values"], j(json!([1, 2, 3])));
        past_end.adopt(&past_end_prepared).unwrap();
    }

    #[test]
    fn supports_all_structural_mutators_and_native_return_values() {
        let tracker = track(j(json!({ "values": [3, 1, 2] })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        assert_eq!(values.push([j(json!(4))]).unwrap(), 4);
        assert_eq!(values.pop().unwrap(), Some(j(json!(4))));
        assert_eq!(values.unshift([j(json!(0))]).unwrap(), 4);
        assert_eq!(values.shift().unwrap(), Some(j(json!(0))));
        assert_eq!(
            values.splice(1, 1, [j(json!(5)), j(json!(4))]).unwrap(),
            vec![j(json!(1))]
        );
        // `sort` and `reverse` return the receiver Proxy; the handle stays the one that called them.
        values.sort_by(by_number).unwrap();
        values.reverse().unwrap();
        values.fill(9.0, Some(1), Some(3)).unwrap();
        values.copy_within(1, 0, Some(2)).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(*prepared.value(), j(json!({ "values": [5, 5, 9, 2] })));
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn tracks_held_handles_after_reindex_and_suppresses_detached_writes() {
        let tracker = track(j(
            json!({ "values": [{ "value": "a" }, { "value": "b" }, { "value": "c" }] }),
        ));
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        let held = values.at(1).unwrap();
        values.unshift([j(json!({ "value": "front" }))]).unwrap();
        held.set("value", "moved").unwrap();
        assert_eq!(
            values.at(2).unwrap().get("value").unwrap(),
            Some(j(json!("moved")))
        );
        values.splice(2, 1, []).unwrap();
        held.set("value", "detached").unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            *prepared.value(),
            j(json!({ "values": [{ "value": "front" }, { "value": "a" }, { "value": "c" }] }))
        );
        assert_eq!(replay(&tracker.value(), prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn replays_introduced_moved_then_edited_array_descendants() {
        let tracker = track(j(json!({ "values": [] })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        values.push([j(json!({ "id": 1, "nested": [1] }))]).unwrap();
        let held = values.at(0).unwrap();
        values
            .unshift([j(json!({ "id": 0, "nested": [] }))])
            .unwrap();
        held.at("nested").unwrap().push([j(json!(2))]).unwrap();
        values.reverse().unwrap();
        held.at("nested").unwrap().push([j(json!(3))]).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            *prepared.value(),
            j(json!({
                "values": [
                    { "id": 1, "nested": [1, 2, 3] },
                    { "id": 0, "nested": [] },
                ],
            }))
        );
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn combines_movement_and_edits_with_permutation_plus_final_paths() {
        let tracker = track(j(json!({
            "values": [
                { "rank": 3, "edited": 0 },
                { "rank": 1, "edited": 0 },
                { "rank": 2, "edited": 0 },
            ],
        })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        let held = values.at(0).unwrap();
        values.sort_by(by_key("rank")).unwrap();
        held.set("edited", 1.0).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            prepared.ops()[0].to_json(),
            j(json!(["m", ["values"], [1, 2, 0]]))
        );
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    /// The handles of `values`' elements by their `rank`. A Rust comparator gets the elements' values; it finds the
    /// element's handle by rank to write to it, as upstream's comparator writes to the element Proxies it gets.
    fn handles_by_rank(values: &Draft) -> Vec<(f64, Draft)> {
        (0..values.len().unwrap())
            .map(|index| {
                let handle = values.at(index).unwrap();
                (number(&handle, "rank"), handle)
            })
            .collect()
    }

    fn handle_of<'a>(handles: &'a [(f64, Draft)], value: &Json) -> &'a Draft {
        let rank = value["rank"].as_f64().unwrap();
        &handles.iter().find(|(held, _)| *held == rank).unwrap().1
    }

    #[test]
    fn keeps_comparator_writes_and_structurally_reentrant_appends() {
        let tracker = track(j(json!({
            "values": [
                { "rank": 2, "comparisons": 0 },
                { "rank": 1, "comparisons": 0 },
            ],
        })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        let handles = handles_by_rank(&values);
        let mut appended = false;
        values
            .sort_by(|left, right| {
                for side in [left, right] {
                    let handle = handle_of(&handles, side);
                    handle
                        .set("comparisons", number(handle, "comparisons") + 1.0)
                        .unwrap();
                }
                if !appended {
                    appended = true;
                    values
                        .set(0, j(json!({ "rank": 9, "comparisons": 0 })))
                        .unwrap();
                    values
                        .push([j(json!({ "rank": 3, "comparisons": 0 }))])
                        .unwrap();
                }
                by_key("rank")(left, right)
            })
            .unwrap();
        let prepared = change.prepare().unwrap();
        let field = |key: &str| -> Json {
            Json::array(
                prepared.value()["values"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| value[key].clone())
                    .collect(),
            )
        };
        assert_eq!(field("rank"), j(json!([1, 2, 3])));
        assert_eq!(field("comparisons"), j(json!([1, 1, 0])));
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn normalizes_duplicate_entries_created_by_structurally_reentrant_sort_callbacks() {
        let tracker = track(j(json!({
            "values": [
                { "rank": 2, "edited": 0, "nested": { "value": 0 } },
                { "rank": 1, "edited": 0, "nested": { "value": 0 } },
            ],
        })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        let handles = handles_by_rank(&values);
        let mut inserted = false;
        values
            .sort_by(|left, right| {
                for side in [left, right] {
                    let handle = handle_of(&handles, side);
                    let rank = side["rank"].as_f64().unwrap();
                    handle.set("edited", rank * 10.0).unwrap();
                    handle
                        .at("nested")
                        .unwrap()
                        .set("value", rank * 100.0)
                        .unwrap();
                }
                if !inserted {
                    inserted = true;
                    values
                        .unshift([j(
                            json!({ "rank": 4, "edited": 0, "nested": { "value": 0 } }),
                        )])
                        .unwrap();
                }
                by_key("rank")(left, right)
            })
            .unwrap();
        let prepared = change.prepare().unwrap();
        let rows = prepared.value()["values"].as_array().unwrap().clone();
        let field =
            |read: &dyn Fn(&Json) -> Json| -> Json { Json::array(rows.iter().map(read).collect()) };
        assert_eq!(field(&|value| value["rank"].clone()), j(json!([1, 2, 1])));
        assert_eq!(
            field(&|value| value["edited"].clone()),
            j(json!([10, 20, 10]))
        );
        assert_eq!(
            field(&|value| value["nested"]["value"].clone()),
            j(json!([100, 200, 100]))
        );
        assert!(!rows[0].same(&rows[2]));
        assert!(!rows[0]["nested"].same(&rows[2]["nested"]));
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        expect_alias_free(prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn folds_dense_child_and_direct_index_edits_into_one_full_array_operation() {
        let rows_tracker = track(j(json!({ "rows": rows(1_000) })));
        let rows_base = clone(&rows_tracker.value());
        let mut rows_change = rows_tracker.begin_change();
        let draft_rows = rows_change.state().unwrap().at("rows").unwrap();
        for index in 0..draft_rows.len().unwrap() {
            let row = draft_rows.at(index).unwrap();
            row.set("value", number(&row, "value") + 1.0).unwrap();
        }
        let rows_prepared = rows_change.prepare().unwrap();
        assert_eq!(rows_prepared.ops().len(), 1);
        assert_eq!(rows_prepared.ops()[0].verb(), "p");
        assert_eq!(
            replay(&rows_base, rows_prepared.ops()),
            *rows_prepared.value()
        );
        rows_tracker.adopt(&rows_prepared).unwrap();

        let values_tracker = track(j(json!({ "values": numbers(1_000) })));
        let values_base = clone(&values_tracker.value());
        let mut values_change = values_tracker.begin_change();
        let values = values_change.state().unwrap().at("values").unwrap();
        for index in 0..600 {
            values.set(index, -(index as f64) - 1.0).unwrap();
        }
        let values_prepared = values_change.prepare().unwrap();
        assert_eq!(values_prepared.ops().len(), 1);
        assert_eq!(values_prepared.ops()[0].verb(), "p");
        assert_eq!(
            replay(&values_base, values_prepared.ops()),
            *values_prepared.value()
        );
        values_tracker.adopt(&values_prepared).unwrap();
    }

    /// `operation.slice(0, 4)` of a splice: verb, path, index and remove count.
    fn splice_head(operation: &Op) -> Json {
        let Json::Array(items) = operation.to_json() else {
            unreachable!()
        };
        Json::array(items.iter().take(4).cloned().collect())
    }

    #[test]
    fn folds_only_a_deeply_nested_dense_array_region() {
        let rows: Vec<serde_json::Value> = (0..2_000)
            .map(|value| json!({ "nested": { "value": value } }))
            .collect();
        let tracker = track(j(json!({ "rows": rows })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let draft_rows = change.state().unwrap().at("rows").unwrap();
        draft_rows
            .at(0)
            .unwrap()
            .at("nested")
            .unwrap()
            .set("value", -1.0)
            .unwrap();
        for index in 500..1_000 {
            draft_rows
                .at(index)
                .unwrap()
                .at("nested")
                .unwrap()
                .set("value", -(index as f64))
                .unwrap();
        }
        let prepared = change.prepare().unwrap();
        let splice = prepared
            .ops()
            .iter()
            .find(|operation| operation.verb() == "p")
            .expect("expected regional splice");
        assert_eq!(splice_head(splice), j(json!(["p", ["rows"], 500, 500])));
        let Op::Splice(_, _, _, items) = splice else {
            unreachable!()
        };
        assert_eq!(items.len(), 500);
        assert_eq!(prepared.ops().len(), 2);
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn does_not_cache_emission_paths_for_nested_reserved_key_folds_covered_by_an_outer_region() {
        let mut rows: Vec<serde_json::Value> = (0..400).map(|_| json!({ "flag": 0 })).collect();
        let special = format!(
            r#"{{"__proto__":{{"values":[{}]}}}}"#,
            (0..400)
                .map(|value| value.to_string())
                .collect::<Vec<_>>()
                .join(",")
        );
        rows[100]["special"] = serde_json::from_str(&special).unwrap();
        let tracker = track(j(json!({ "rows": rows })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let draft_rows = change.state().unwrap().at("rows").unwrap();
        for index in 0..256 {
            draft_rows.at(index).unwrap().set("flag", 1.0).unwrap();
        }
        let values = draft_rows
            .at(100)
            .unwrap()
            .at("special")
            .unwrap()
            .at("__proto__")
            .unwrap()
            .at("values")
            .unwrap();
        for index in 0..256 {
            values.set(index, -(index as f64) - 1.0).unwrap();
        }
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.ops().len(), 1);
        assert_eq!(
            splice_head(&prepared.ops()[0]),
            j(json!(["p", ["rows"], 0, 256]))
        );
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn suppresses_nested_structural_and_leaf_operations_covered_by_an_outer_dense_region() {
        let initial_rows: Vec<serde_json::Value> = (0..400)
            .map(|index| {
                json!({
                    "flag": 0,
                    "values": if index == 100 { rows(400) } else { Vec::new() },
                })
            })
            .collect();
        let tracker = track(j(json!({ "rows": initial_rows })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let draft_rows = change.state().unwrap().at("rows").unwrap();
        for index in 0..256 {
            draft_rows.at(index).unwrap().set("flag", 1.0).unwrap();
        }
        let values = draft_rows.at(100).unwrap().at("values").unwrap();
        for index in 0..256 {
            values
                .at(index)
                .unwrap()
                .set("value", -(index as f64) - 1.0)
                .unwrap();
        }
        values.push([j(json!({ "value": 999 }))]).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.ops().len(), 1);
        assert_eq!(
            splice_head(&prepared.ops()[0]),
            j(json!(["p", ["rows"], 0, 256]))
        );
        assert_eq!(
            prepared.value()["rows"][100]["values"]
                .as_array()
                .unwrap()
                .len(),
            401
        );
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn emits_multiple_disjoint_dense_regions_and_preserves_operations_outside_their_boundaries() {
        let tracker = track(j(json!({ "values": rows(1_400) })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        let set = |index: usize| {
            values
                .at(index)
                .unwrap()
                .set("value", -(index as f64) - 1.0)
                .unwrap()
        };
        for index in [97, 358, 897, 1_158] {
            set(index);
        }
        (100..356).for_each(set);
        (900..1_156).for_each(set);
        let prepared = change.prepare().unwrap();
        let splices: Vec<Json> = prepared
            .ops()
            .iter()
            .filter(|operation| operation.verb() == "p")
            .map(splice_head)
            .collect();
        assert_eq!(
            Json::array(splices),
            j(json!([
                ["p", ["values"], 100, 256],
                ["p", ["values"], 900, 256]
            ]))
        );
        let operations = ops_json(prepared.ops());
        for index in [97, 358, 897, 1_158] {
            let expected = -(index as i64) - 1;
            assert!(operations.as_array().unwrap().contains(&j(json!([
                "s",
                ["values", index, "value"],
                expected
            ]))));
        }
        assert_eq!(prepared.ops().len(), 6);
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn normalizes_a_20_000_operation_queue_transaction_to_two_operations() {
        let tracker = track(j(json!({ "values": rows(20_000) })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        for index in 0..10_000 {
            values.shift().unwrap();
            values
                .push([j(json!({ "value": 20_000 + index }))])
                .unwrap();
        }
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.ops().len(), 2);
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn handles_adversarial_fragmentation_and_resolves_held_handles_without_piece_scans() {
        let size = 20_000;
        let tracker = track(j(json!({ "values": rows(size) })));
        let mut expected = json!({ "values": rows(size) });
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        let indices = [1, 1_001, 5_001, 10_001, 15_001, 19_999];
        let held: Vec<Draft> = indices
            .iter()
            .map(|index| values.at(*index).unwrap())
            .collect();
        for index in (0..size).step_by(2) {
            let replacement = json!({ "value": -(index as i64) - 1 });
            values.splice(index, 1, [j(replacement.clone())]).unwrap();
            expected["values"][index] = replacement;
        }
        for value in &held {
            value
                .set("value", number(value, "value") + 100_000.0)
                .unwrap();
        }
        for index in indices {
            let current = expected["values"][index]["value"].as_i64().unwrap();
            expected["values"][index]["value"] = json!(current + 100_000);
        }
        let prepared = change.prepare().unwrap();
        assert_eq!(*prepared.value(), j(expected));
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn normalizes_restored_overrides_and_cancelled_structural_edits_to_no_operations() {
        let tracker = track(j(json!({ "values": [1, 2, 3] })));
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        values.set(1, 9.0).unwrap();
        values.set(1, 2.0).unwrap();
        values.reverse().unwrap();
        values.reverse().unwrap();
        values.push([j(json!(4))]).unwrap();
        assert_eq!(values.pop().unwrap(), Some(j(json!(4))));
        let prepared = change.prepare().unwrap();
        assert_eq!(*prepared.value(), j(json!({ "values": [1, 2, 3] })));
        assert!(prepared.ops().is_empty());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn handles_null_sparse_overrides_without_confusing_absence() {
        let tracker = track(j(json!({ "values": numbers(10_000) })));
        settle(&tracker, |draft| {
            let values = draft.at("values").unwrap();
            values.set(17, Json::Null).unwrap();
            values.set(9_000, Json::Null).unwrap();
        });
        assert!(tracker.value()["values"][17].is_null());
        assert!(tracker.value()["values"][9_000].is_null());
    }

    #[test]
    fn supports_self_overlapping_fill_and_copywithin_by_value() {
        let tracker = track(j(
            json!({ "values": [{ "n": 0 }, { "n": 1 }, { "n": 2 }, { "n": 3 }] }),
        ));
        settle(&tracker, |draft| {
            let values = draft.at("values").unwrap();
            values.copy_within(1, 0, Some(3)).unwrap();
            values
                .fill(values.get(1).unwrap().unwrap(), Some(0), Some(2))
                .unwrap();
            values.at(0).unwrap().set("n", 9.0).unwrap();
        });
        let value = tracker.value();
        let ns: Vec<Json> = value["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value["n"].clone())
            .collect();
        assert_eq!(Json::array(ns), j(json!([9, 0, 1, 2])));
        assert!(!value["values"][0].same(&value["values"][1]));
    }

    /// `it.each(["unshift", "splice"])("inserts 100,000 items with %s")`.
    fn inserts_100_000_items_with(method: &str) {
        let tracker = track(j(json!({ "values": [-1] })));
        let base = clone(&tracker.value());
        let mut change = tracker.begin_change();
        let values = change.state().unwrap().at("values").unwrap();
        let items: Vec<Json> = (0..100_000).map(|value| j(json!(value))).collect();
        if method == "unshift" {
            values.unshift(items).unwrap();
        } else {
            values.splice(1, 0, items).unwrap();
        }
        let prepared = change.prepare().unwrap();
        let inserted = prepared.value()["values"].as_array().unwrap().clone();
        assert_eq!(inserted.len(), 100_001);
        assert_eq!(
            inserted[if method == "unshift" { 99_999 } else { 100_000 }],
            j(json!(99_999))
        );
        assert_eq!(replay(&base, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn inserts_100_000_items_with_unshift() {
        inserts_100_000_items_with("unshift");
    }

    #[test]
    fn inserts_100_000_items_with_splice() {
        inserts_100_000_items_with("splice");
    }
}

mod delta_tracker_randomized_transactions {
    use chord::delta::{Draft, track};
    use serde_json::json;

    use super::{by_key, clone, expect_alias_free, j, number, replay};

    /// The seeded generator upstream builds with `Math.imul` on 32-bit integers.
    fn random(mut seed: i32) -> impl FnMut() -> f64 {
        move || {
            seed = seed.wrapping_add(0x6d2b79f5);
            let mut value = (seed ^ ((seed as u32) >> 15) as i32).wrapping_mul(1 | seed);
            value = value
                .wrapping_add((value ^ ((value as u32) >> 7) as i32).wrapping_mul(61 | value))
                ^ value;
            f64::from((value ^ ((value as u32) >> 14) as i32) as u32) / 4_294_967_296.0
        }
    }

    fn item(value: i64) -> serde_json::Value {
        json!({ "id": value, "score": value % 7 })
    }

    /// `mutate` on the plain document.
    fn mutate_document(document: &mut serde_json::Value, choice: u32, value: i64) {
        let values = document["values"].as_array_mut().unwrap();
        match choice {
            0 => {
                let text = format!("{}-{value}", document["text"].as_str().unwrap());
                document["text"] = json!(text);
            }
            1 => values.push(item(value)),
            2 => values.insert(0, item(value)),
            3 => {
                if !values.is_empty() {
                    values.remove(0);
                }
            }
            4 => {
                values.pop();
            }
            5 => {
                let length = values.len() as i64;
                let index = if length == 0 { 0 } else { value % (length + 1) } as usize;
                let remove = if length == 0 { 0 } else { value % 2 } as usize;
                let end = (index + remove).min(values.len());
                values.splice(index..end, [item(value)]);
            }
            6 => values.reverse(),
            7 => values.sort_by_key(|value| value["id"].as_i64().unwrap()),
            8 => {
                if !values.is_empty() {
                    let index = value as usize % values.len();
                    values[index]["score"] = json!(value);
                }
            }
            9 => {
                let meta = &mut document["meta"];
                meta["revision"] = json!(meta["revision"].as_i64().unwrap() + 1);
                meta["label"] = json!(format!("r-{value}"));
            }
            _ => {
                document["meta"].as_object_mut().unwrap().remove("label");
            }
        }
    }

    /// `mutate` on the draft.
    fn mutate_draft(document: &Draft, choice: u32, value: i64) {
        let values = document.at("values").unwrap();
        let length = values.len().unwrap();
        match choice {
            0 => {
                let text = document.get("text").unwrap().unwrap();
                document
                    .set("text", format!("{}-{value}", text.as_str().unwrap()))
                    .unwrap();
            }
            1 => {
                values.push([j(item(value))]).unwrap();
            }
            2 => {
                values.unshift([j(item(value))]).unwrap();
            }
            3 => {
                if length > 0 {
                    values.shift().unwrap();
                }
            }
            4 => {
                if length > 0 {
                    values.pop().unwrap();
                }
            }
            5 => {
                let index = if length == 0 {
                    0
                } else {
                    value as usize % (length + 1)
                };
                let remove = if length == 0 { 0 } else { value as usize % 2 };
                values.splice(index, remove, [j(item(value))]).unwrap();
            }
            6 => values.reverse().unwrap(),
            7 => values.sort_by(by_key("id")).unwrap(),
            8 => {
                if length > 0 {
                    values
                        .at(value as usize % length)
                        .unwrap()
                        .set("score", value as f64)
                        .unwrap();
                }
            }
            9 => {
                let meta = document.at("meta").unwrap();
                meta.set("revision", number(&meta, "revision") + 1.0)
                    .unwrap();
                meta.set("label", format!("r-{value}")).unwrap();
            }
            _ => document.at("meta").unwrap().delete("label").unwrap(),
        }
    }

    #[test]
    fn matches_policy_detached_replay_and_adopted_state_after_multi_operation_transactions() {
        for seed in 1..=40 {
            let mut rng = random(seed);
            let initial = json!({
                "values": (0..4).map(|id| json!({ "id": id, "score": 0 })).collect::<Vec<_>>(),
                "text": "start",
                "meta": { "revision": 0 },
            });
            let tracker = track(j(initial.clone()));
            let mut expected = initial;
            for transaction in 0..25 {
                let base_root = tracker.value();
                let base = clone(&base_root);
                let mut change = tracker.begin_change();
                let state = change.state().unwrap();
                for operation in 0..5 {
                    let choice = (rng() * 11.0).floor() as u32;
                    let value = i64::from(seed) * 10_000 + transaction * 10 + operation;
                    mutate_document(&mut expected, choice, value);
                    mutate_draft(&state, choice, value);
                }
                let prepared = change.prepare().unwrap();
                let policy = clone(prepared.value());
                // isProxy: a prepared value is a plain Json.
                assert_eq!(
                    base_root, base,
                    "prepare changed base seed {seed} transaction {transaction}"
                );
                assert_eq!(
                    policy,
                    j(expected.clone()),
                    "policy seed {seed} transaction {transaction}"
                );
                assert_eq!(
                    replay(&base, prepared.ops()),
                    policy,
                    "replay seed {seed} transaction {transaction}"
                );
                tracker.adopt(&prepared).unwrap();
                assert_eq!(
                    base_root, base,
                    "adopt changed base seed {seed} transaction {transaction}"
                );
                assert!(
                    tracker.value().same(prepared.value()),
                    "adopt seed {seed} transaction {transaction}"
                );
                assert_eq!(
                    tracker.value(),
                    policy,
                    "adopt seed {seed} transaction {transaction}"
                );
                expect_alias_free(&tracker.value());
            }
        }
    }
}

mod delta_tracker_object_emission_scaling {
    use chord::delta::{Draft, Json, JsonObject, track};

    use super::{expect_alias_free, replay};

    #[test]
    fn orders_many_reverse_depth_object_edits_through_the_bounded_fallback() {
        let node = |value: f64, next: Option<Json>| {
            let mut members = JsonObject::new();
            members.insert("value".to_owned(), Json::Number(value));
            if let Some(next) = next {
                members.insert("next".to_owned(), next);
            }
            Json::object(members)
        };
        let mut initial = node(0.0, None);
        for _depth in 0..512 {
            initial = node(0.0, Some(initial));
        }
        let tracker = track(initial.clone());
        let mut change = tracker.begin_change();
        let mut nodes: Vec<Draft> = Vec::new();
        let mut current = Some(change.state().unwrap());
        while let Some(draft) = current {
            current = draft
                .get("next")
                .unwrap()
                .map(|_| draft.at("next").unwrap());
            nodes.push(draft);
        }
        for index in (0..nodes.len()).rev() {
            nodes[index].set("value", (index + 1) as f64).unwrap();
        }
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.ops().len(), nodes.len());
        assert_eq!(replay(&initial, prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
        expect_alias_free(&tracker.value());
    }
}

mod delta_tracker_security_and_storage_style_cloning {
    use chord::delta::{Json, track};
    use serde_json::json;

    use super::{j, replay, settle};

    #[test]
    fn defines_own_properties_without_invoking_inherited_setters() {
        // The setter on `Object.prototype` has no Rust counterpart; the key is an own member like any other.
        let tracker = track(j(json!({})));
        settle(&tracker, |draft| {
            draft.set("trap", 1.0).unwrap();
        });
        assert_eq!(tracker.value(), j(json!({ "trap": 1 })));
    }

    #[test]
    fn handles_reserved_own_keys_without_prototype_pollution() {
        let initial: serde_json::Value =
            serde_json::from_str(r#"{"safe":{"__proto__":{"value":1}}}"#).unwrap();
        let tracker = track(j(initial));
        let mut change = tracker.begin_change();
        change
            .state()
            .unwrap()
            .at("safe")
            .unwrap()
            .at("__proto__")
            .unwrap()
            .set("value", 2.0)
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.value()["safe"]["__proto__"]["value"], j(json!(2)));
        assert_eq!(replay(&tracker.value(), prepared.ops()), *prepared.value());
        tracker.adopt(&prepared).unwrap();
        // `({}).value` stays undefined: a Json object has no prototype to pollute.
        assert_eq!(j(json!({})).get("value"), None);
    }

    #[test]
    fn supports_a_memorystorage_style_recursive_clone_of_prepared_value() {
        fn storage_clone(value: &Json) -> Json {
            match value {
                Json::Array(items) => Json::array(items.iter().map(storage_clone).collect()),
                Json::Object(members) => Json::object(
                    members
                        .iter()
                        .map(|(key, member)| (key.clone(), storage_clone(member)))
                        .collect(),
                ),
                other => other.clone(),
            }
        }
        let tracker = track(j(json!({ "rows": [{ "value": 1 }] })));
        let mut change = tracker.begin_change();
        let rows = change.state().unwrap().at("rows").unwrap();
        rows.at(0).unwrap().set("value", 2.0).unwrap();
        rows.push([j(json!({ "value": 3 }))]).unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            storage_clone(prepared.value()),
            j(json!({ "rows": [{ "value": 2 }, { "value": 3 }] }))
        );
        tracker.adopt(&prepared).unwrap();
    }
}
