//! Values are `pi_durable_rs_chord::delta::Json` and ops are typed; an op TypeScript chord writes as a tuple literal is parsed from
//! JSON with `assert_valid_op`, so a malformed tuple fails there with the error `apply` would throw. Drafts are the
//! explicit handles of `pi_durable_rs_chord::delta::Draft`. JavaScript-only parts of a case have no Rust counterpart and are left out
//! with a comment: `Object.isFrozen` (nothing is frozen in either language), getters on the target (a `Json` has none),
//! and setters on `Object.prototype` (Rust has no prototypes).

use pi_durable_rs_chord::delta::{
    DeltaError, Json, Op, WireOp, assert_valid_op, assert_valid_wire_op,
};
use serde_json::json;

pub(crate) fn j(value: serde_json::Value) -> Json {
    Json::from(value)
}

pub(crate) fn op(value: serde_json::Value) -> Op {
    assert_valid_op(&j(value)).expect("a valid op")
}

pub(crate) fn ops(value: serde_json::Value) -> Vec<Op> {
    let serde_json::Value::Array(items) = value else {
        panic!("ops are an array")
    };
    items.into_iter().map(op).collect()
}

pub(crate) fn ops_json(ops: &[Op]) -> Json {
    Json::array(ops.iter().map(Op::to_json).collect())
}

pub(crate) fn wire_json(ops: &[WireOp]) -> Json {
    Json::array(ops.iter().map(WireOp::to_json).collect())
}

fn raw(value: serde_json::Value) -> Vec<Json> {
    let serde_json::Value::Array(items) = value else {
        panic!("a batch is an array")
    };
    items.into_iter().map(Json::from).collect()
}

fn is_unsafe_path(error: &DeltaError) -> bool {
    matches!(error, DeltaError::UnsafePath(_))
}

mod immutable_tracker_lifecycle {
    use pi_durable_rs_chord::delta::{Json, apply_immutable, track};
    use serde_json::json;

    use super::{j, ops_json};

    #[tokio::test]
    async fn keeps_a_draft_alive_across_await_and_adopts_only_a_prepared_change() {
        let input = j(json!({ "count": 1, "nested": { "text": "a" }, "values": [1] }));
        let tracker = track(input.clone());
        assert!(tracker.value().same(&input));
        // Object.isFrozen: nothing is frozen.

        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.set("count", 2.0).unwrap();
        tokio::task::yield_now().await;
        let nested = state.at("nested").unwrap();
        let text = nested.get("text").unwrap().unwrap();
        nested
            .set("text", format!("{}b", text.as_str().unwrap()))
            .unwrap();
        state.at("values").unwrap().push([j(json!(2))]).unwrap();
        assert_eq!(tracker.value(), input);

        let prepared = change.prepare().unwrap();
        assert!(prepared.base().same(&tracker.value()));
        assert_eq!(
            *prepared.value(),
            j(json!({ "count": 2, "nested": { "text": "ab" }, "values": [1, 2] }))
        );
        assert_eq!(
            ops_json(prepared.ops()),
            j(json!([
                ["s", ["count"], 2],
                ["a", ["nested", "text"], "b"],
                ["p", ["values"], 1, 0, [2]]
            ]))
        );
        assert!(state.get("count").is_err());
        assert_eq!(tracker.value(), input);

        tracker.adopt(&prepared).unwrap();
        assert!(tracker.value().same(prepared.value()));
    }

    #[test]
    fn aborts_and_revokes_without_changing_the_committed_value() {
        let tracker = track(j(json!({ "child": { "value": 1 } })));
        let mut change = tracker.begin_change();
        let child = change.state().unwrap().at("child").unwrap();
        child.set("value", 2.0).unwrap();
        change.abort();
        assert_eq!(tracker.value()["child"]["value"], j(json!(1)));
        assert!(child.get("value").is_err());
        change.abort();
        assert!(
            change
                .prepare()
                .unwrap_err()
                .to_string()
                .contains("settled")
        );
        let mut next = tracker.begin_change();
        next.abort();
    }

    #[test]
    fn grows_arrays_with_explicit_nulls_and_revokes_drafts_after_preparation() {
        let tracker = track(j(json!({ "values": [1, 2] })));
        let mut change = tracker.begin_change();
        change
            .state()
            .unwrap()
            .at("values")
            .unwrap()
            .set_len(4)
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.value()["values"], j(json!([1, 2, null, null])));
        assert!(change.state().is_err());
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn normalizes_a_deep_no_op_to_exact_previous_identity() {
        let tracker = track(j(json!({ "value": { "nested": [1, 2] } })));
        let mut change = tracker.begin_change();
        change
            .state()
            .unwrap()
            .set("value", j(json!({ "nested": [1, 2] })))
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert!(prepared.value().same(prepared.base()));
        assert!(prepared.ops().is_empty());
        tracker.adopt(&prepared).unwrap();
        assert!(tracker.value().same(prepared.base()));
    }

    #[test]
    fn takes_immutable_ownership_of_replacement_input_and_applies_no_op_normalization() {
        let tracker = track(j(json!({ "nested": { "value": 1 } })));
        let replacement = j(json!({ "nested": { "value": 2 } }));
        let prepared = tracker.prepare_replace(replacement.clone()).unwrap();
        assert!(prepared.value().same(&replacement));
        assert_eq!(
            ops_json(prepared.ops()),
            j(json!([["r", { "nested": { "value": 2 } }]]))
        );
        tracker.adopt(&prepared).unwrap();

        let no_op = tracker
            .prepare_replace(j(json!({ "nested": { "value": 2 } })))
            .unwrap();
        assert!(no_op.value().same(&tracker.value()));
        assert!(no_op.ops().is_empty());
    }

    #[test]
    fn shares_immutable_operation_placements_with_the_prepared_candidate() {
        let tracker = track(j(json!({ "rows": [] })));
        let mut change = tracker.begin_change();
        change
            .state()
            .unwrap()
            .at("rows")
            .unwrap()
            .push([j(json!({ "id": 1 }))])
            .unwrap();
        let prepared = change.prepare().unwrap();
        let pi_durable_rs_chord::delta::Op::Splice(_, _, _, items) = &prepared.ops()[0] else {
            panic!("expected splice");
        };
        assert!(items[0].same(&prepared.value()["rows"][0]));
        // Object.isFrozen: nothing is frozen.
    }

    #[test]
    fn rejects_foreign_stale_and_repeated_preparations_while_allowing_competing_changes() {
        let first = track(j(json!({ "value": 0 })));
        let second = track(j(json!({ "value": 0 })));
        let mut change = first.begin_change();
        let mut competing = first.begin_change();
        change.state().unwrap().set("value", 1.0).unwrap();
        competing.state().unwrap().set("value", 2.0).unwrap();
        let prepared = change.prepare().unwrap();
        let competing_prepared = competing.prepare().unwrap();
        assert!(
            second
                .adopt(&prepared)
                .unwrap_err()
                .to_string()
                .contains("different tracker")
        );
        first.adopt(&prepared).unwrap();
        assert!(
            first
                .adopt(&prepared)
                .unwrap_err()
                .to_string()
                .contains("already been used")
        );
        assert!(
            first
                .adopt(&competing_prepared)
                .unwrap_err()
                .to_string()
                .contains("stale")
        );

        let stale = first.prepare_replace(j(json!({ "value": 2 }))).unwrap();
        let winner = first.prepare_replace(j(json!({ "value": 3 }))).unwrap();
        first.adopt(&winner).unwrap();
        assert!(
            first
                .adopt(&stale)
                .unwrap_err()
                .to_string()
                .contains("stale")
        );
        assert!(
            first
                .adopt(&stale)
                .unwrap_err()
                .to_string()
                .contains("stale")
        );
    }

    #[test]
    fn invalidates_a_prepared_result_when_its_change_is_aborted() {
        let tracker = track(j(json!({ "value": 0 })));
        let mut change = tracker.begin_change();
        change.state().unwrap().set("value", 1.0).unwrap();
        let prepared = change.prepare().unwrap();
        change.abort();
        assert!(
            tracker
                .adopt(&prepared)
                .unwrap_err()
                .to_string()
                .contains("aborted")
        );
        change.abort();
    }

    #[test]
    fn makes_competing_same_base_preparations_stale_after_adopting_a_no_op() {
        let tracker = track(j(json!({ "value": { "count": 1 } })));
        let first = tracker
            .prepare_replace(j(json!({ "value": { "count": 1 } })))
            .unwrap();
        let competing = tracker
            .prepare_replace(j(json!({ "value": { "count": 1 } })))
            .unwrap();
        assert!(first.value().same(first.base()));
        assert!(competing.value().same(competing.base()));
        tracker.adopt(&first).unwrap();
        assert!(
            tracker
                .adopt(&first)
                .unwrap_err()
                .to_string()
                .contains("already been used")
        );
        assert!(
            tracker
                .adopt(&competing)
                .unwrap_err()
                .to_string()
                .contains("stale")
        );
    }

    #[test]
    fn emits_an_owned_root_replacement_without_traversing_large_replacement_input() {
        let rows: Vec<serde_json::Value> = (0..10_000)
            .map(|value| json!({ "value": value, "stable": { "value": value } }))
            .collect();
        let tracker = track(j(json!({ "rows": rows })));
        let mut replacement_rows = tracker.value()["rows"].as_array().unwrap().clone();
        let stable = replacement_rows[5_000]["stable"].clone();
        let mut row = pi_durable_rs_chord::delta::JsonObject::new();
        row.insert("value".to_owned(), j(json!(-1)));
        row.insert("stable".to_owned(), stable);
        replacement_rows[5_000] = Json::object(row);
        let mut members = pi_durable_rs_chord::delta::JsonObject::new();
        members.insert("rows".to_owned(), Json::array(replacement_rows));
        let replacement = Json::object(members);
        let prepared = tracker.prepare_replace(replacement.clone()).unwrap();
        assert!(prepared.value().same(&replacement));
        assert_eq!(
            prepared.ops(),
            &[pi_durable_rs_chord::delta::Op::Replace(replacement.clone())]
        );
        assert_eq!(
            apply_immutable(prepared.base(), prepared.ops()).unwrap(),
            *prepared.value()
        );
    }
}

mod canonical_strings {
    use pi_durable_rs_chord::delta::{overlap, track};
    use serde_json::json;

    use super::{j, ops_json};

    #[test]
    fn emits_append_and_rolling_window_operations() {
        let tracker = track(j(json!({ "text": "abcdefgh" })));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let text = state.get("text").unwrap().unwrap();
        state
            .set("text", format!("{}ij", text.as_str().unwrap()))
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(ops_json(prepared.ops()), j(json!([["a", ["text"], "ij"]])));
        tracker.adopt(&prepared).unwrap();

        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        let text = state.get("text").unwrap().unwrap();
        state
            .set("text", format!("{}xyz", &text.as_str().unwrap()[3..]))
            .unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            ops_json(prepared.ops()),
            j(json!([["t", ["text"], 3], ["a", ["text"], "xyz"]]))
        );
    }

    #[test]
    fn finds_bounded_overlaps() {
        assert_eq!(overlap("abcdefgh", "defghxyz", 65_536), 5);
        assert_eq!(overlap("abcdef", "defghi", 0), 0);
    }
}

mod operation_application_and_validation {
    use pi_durable_rs_chord::delta::{
        DeltaError, Json, apply, apply_immutable, assert_valid_op, assert_valid_wire_op, is_base,
    };
    use serde_json::json;

    use super::{is_unsafe_path, j, op, ops};

    #[test]
    fn applies_mutable_and_immutable_operations() {
        let operations = ops(json!([
            ["a", ["text"], "b"],
            ["p", ["values"], 1, 1, [3, 4]],
            ["s", ["nested", "value"], 2]
        ]));
        let base = j(
            json!({ "text": "a", "values": [1, 2], "nested": { "value": 1 }, "stable": { "value": 9 } }),
        );
        let immutable = apply_immutable(&base, &operations).unwrap();
        assert_eq!(
            immutable,
            j(
                json!({ "text": "ab", "values": [1, 3, 4], "nested": { "value": 2 }, "stable": { "value": 9 } })
            )
        );
        assert_eq!(
            base,
            j(
                json!({ "text": "a", "values": [1, 2], "nested": { "value": 1 }, "stable": { "value": 9 } })
            )
        );
        assert!(immutable["stable"].same(&base["stable"]));
        // structuredClone: a deep copy, so `apply` owns every container.
        let cloned = j(base.to_value());
        assert_eq!(apply(cloned, &operations).unwrap(), immutable);
    }

    #[test]
    fn supports_root_replacement_root_splice_and_permutations() {
        let base = ops(json!([["r", [1, 2, 3]]]));
        assert!(is_base(&base));
        let mut value = apply(Json::Null, &base).unwrap();
        value = apply(value, &ops(json!([["p", [], 1, 1, [4]]]))).unwrap();
        value = apply(value, &ops(json!([["m", [], [2, 0, 1]]]))).unwrap();
        assert_eq!(value, j(json!([3, 1, 4])));
    }

    #[test]
    fn rejects_unsafe_and_malformed_paths() {
        assert!(is_unsafe_path(
            &assert_valid_op(&j(json!(["s", ["constructor", "prototype", "x"], true])))
                .unwrap_err()
        ));
        let typed = pi_durable_rs_chord::delta::Op::Set(
            vec!["constructor".into(), "prototype".into(), "x".into()],
            Json::Bool(true),
        );
        assert!(is_unsafe_path(&apply(j(json!({})), &[typed]).unwrap_err()));
        assert!(is_unsafe_path(
            &apply(
                j(json!({ "values": [1] })),
                &[op(json!(["s", ["values", 3], 2]))]
            )
            .unwrap_err()
        ));
        assert!(
            apply(
                j(json!({ "value": 1 })),
                &[op(json!(["a", ["value"], "x"]))]
            )
            .is_err()
        );
        assert!(assert_valid_op(&j(json!(["s", "value", 1]))).is_err());
        assert!(
            assert_valid_op(&j(json!(["m", [], [0, 0]])))
                .unwrap_err()
                .to_string()
                .contains("bijection")
        );
    }

    #[test]
    fn validates_immutable_operations_before_traversing_the_target() {
        // A malformed op fails validation; a `Json` target has no getter to count reads with.
        let error = assert_valid_op(&j(json!(["s", "bad-path", 1]))).unwrap_err();
        assert!(matches!(error, DeltaError::Type(_)));
        assert!(error.to_string().contains("path"));
    }

    #[test]
    fn validates_decoded_and_wire_vocabularies_separately() {
        assert!(assert_valid_op(&j(json!(["s", ["value"], 1]))).is_ok());
        assert!(assert_valid_op(&j(json!(["s", 1]))).is_err());
        assert!(assert_valid_wire_op(&j(json!(["s", 1]))).is_ok());
        assert!(assert_valid_wire_op(&j(json!(["#", 0, ["value"]]))).is_ok());
    }
}

mod codec {
    use pi_durable_rs_chord::delta::{decoder, encoder};
    use serde_json::json;

    use super::{is_unsafe_path, j, ops, raw, wire_json};

    #[test]
    fn interns_paths_omits_adjacent_paths_and_round_trips() {
        let mut enc = encoder();
        let mut dec = decoder();
        let first = ops(json!([
            ["t", ["nested", "text"], 1],
            ["a", ["nested", "text"], "x"]
        ]));
        assert_eq!(dec.decode_wire(&enc.encode(&first)).unwrap(), first);
        let second = ops(json!([["a", ["nested", "text"], "y"]]));
        let wire = enc.encode(&second);
        assert_eq!(
            wire_json(&wire),
            j(json!([["#", 0, ["nested", "text"]], ["a", 0, "y"]]))
        );
        assert_eq!(dec.decode_wire(&wire).unwrap(), second);
    }

    #[test]
    fn resets_path_dictionaries_on_a_base() {
        let mut enc = encoder();
        enc.encode(&ops(json!([["s", ["value"], 1]])));
        enc.encode(&ops(json!([["s", ["value"], 2]])));
        assert_eq!(
            wire_json(&enc.encode(&ops(json!([["r", { "value": 3 }]])))),
            j(json!([["r", { "value": 3 }]]))
        );
        assert_eq!(
            wire_json(&enc.encode(&ops(json!([["s", ["value"], 4]])))),
            j(json!([["s", ["value"], 4]]))
        );
    }

    #[test]
    fn rejects_unresolved_short_forms_and_unsafe_interned_paths() {
        assert!(decoder().decode(&raw(json!([["a", "x"]]))).is_err());
        let wire = raw(json!([["#", 0, ["__proto__"]], ["s", 0, true]]));
        assert!(is_unsafe_path(&decoder().decode(&wire).unwrap_err()));
    }

    #[test]
    fn omits_an_adjacent_repeated_path() {
        let mut enc = encoder();
        assert_eq!(
            wire_json(&enc.encode(&ops(json!([["s", ["value"], 1], ["s", ["value"], 2]])))),
            j(json!([["s", ["value"], 1], ["s", 2]]))
        );
    }

    #[test]
    fn interns_on_second_use_rather_than_first() {
        let mut enc = encoder();
        assert_eq!(
            wire_json(&enc.encode(&ops(json!([["a", ["a", "deep"], "1"]])))),
            j(json!([["a", ["a", "deep"], "1"]]))
        );
        assert_eq!(
            wire_json(&enc.encode(&ops(json!([["a", ["a", "deep"], "2"]])))),
            j(json!([["#", 0, ["a", "deep"]], ["a", 0, "2"]]))
        );
    }

    #[test]
    fn does_not_collide_paths_containing_null_characters() {
        let operations = ops(json!([["s", ["a\u{0000}b"], 1], ["s", ["a", "b"], 2]]));
        assert_eq!(
            decoder()
                .decode_wire(&encoder().encode(&operations))
                .unwrap(),
            operations
        );
    }

    #[test]
    fn clears_decoder_ids_on_a_base_batch() {
        let mut dec = decoder();
        dec.decode(&raw(json!([["#", 0, ["a"]], ["a", 0, "1"]])))
            .unwrap();
        dec.decode(&raw(json!([["r", { "a": "" }]]))).unwrap();
        assert!(dec.decode(&raw(json!([["a", 0, "2"]]))).is_err());
    }

    #[test]
    fn makes_batches_after_a_base_self_contained() {
        let mut enc = encoder();
        enc.encode(&ops(json!([["a", ["a", "deep"], "1"]])));
        enc.encode(&ops(json!([["a", ["a", "deep"], "2"]])));
        let base = enc.encode(&ops(json!([["r", { "a": { "deep": "x" } }]])));
        let after = enc.encode(&ops(json!([["a", ["a", "deep"], "3"]])));
        assert_eq!(wire_json(&after), j(json!([["a", ["a", "deep"], "3"]])));
        let mut dec = decoder();
        assert_eq!(
            dec.decode_wire(&base).unwrap(),
            ops(json!([["r", { "a": { "deep": "x" } }]]))
        );
        assert_eq!(
            dec.decode_wire(&after).unwrap(),
            ops(json!([["a", ["a", "deep"], "3"]]))
        );
    }

    #[test]
    fn round_trips_deterministic_mixed_operation_streams() {
        let batches: Vec<_> = (0..100)
            .map(|index| {
                ops(json!([
                    ["s", ["rows", index, "value"], index],
                    ["a", ["output"], index.to_string()],
                    ["p", ["tail"], index, 0, [index]],
                ]))
            })
            .collect();
        let mut enc = encoder();
        let mut dec = decoder();
        let decoded: Vec<_> = batches
            .iter()
            .map(|batch| dec.decode_wire(&enc.encode(batch)).unwrap())
            .collect();
        assert_eq!(decoded, batches);
    }
}

mod immutable_application_ownership {
    use pi_durable_rs_chord::delta::{Json, apply, apply_immutable};
    use serde_json::json;

    use super::{j, ops};

    #[test]
    fn does_not_mutate_a_replacement_payload_targeted_by_a_later_operation() {
        let replacement = j(json!({ "nested": { "value": 1 } }));
        let next = apply_immutable(
            &Json::Null,
            &[
                pi_durable_rs_chord::delta::Op::Replace(replacement.clone()),
                ops(json!([["s", ["nested", "value"], 2]])).remove(0),
            ],
        )
        .unwrap();
        assert_eq!(replacement["nested"]["value"], j(json!(1)));
        assert_eq!(next["nested"]["value"], j(json!(2)));
    }

    #[test]
    fn adopts_a_mutable_replacement_payload_rather_than_copying_it() {
        let batch = ops(json!([["r", { "value": 0 }]]));
        let first = apply(Json::Null, &batch).unwrap();
        let second = apply(Json::Null, &batch).unwrap();
        // A Rust value cannot be changed through a shared container; adopting it shows as identity.
        assert!(first.same(&second));
        let pi_durable_rs_chord::delta::Op::Replace(payload) = &batch[0] else {
            unreachable!()
        };
        assert!(first.same(payload));
    }
}

mod path_and_prototype_safety {
    use pi_durable_rs_chord::delta::{Json, apply, assert_valid_op, decoder, track};
    use serde_json::json;

    use super::{j, op, raw};

    #[test]
    fn rejects_constructor_walks_and_forbidden_interned_paths() {
        let parsed: Json =
            serde_json::from_str(r#"["s",["constructor","prototype","gadget"],true]"#).unwrap();
        assert!(assert_valid_op(&parsed).is_err());
        let wire = raw(json!([["#", 0, ["__proto__", "w"]], ["s", 0, true]]));
        assert!(decoder().decode(&wire).is_err());
    }

    #[test]
    fn does_not_run_inherited_setters() {
        // Rust has no prototype setters; the write lands as an own member.
        assert!(apply(j(json!({})), &[op(json!(["s", ["trap"], 1]))]).is_ok());
        assert_eq!(
            apply(j(json!({})), &[op(json!(["s", ["trap"], 1]))]).unwrap(),
            j(json!({ "trap": 1 }))
        );
    }

    #[test]
    fn allows_reserved_names_inside_values_without_prototype_pollution() {
        let value: Json = serde_json::from_str(r#"{"__proto__":{"z":1}}"#).unwrap();
        let out = apply(
            j(json!({})),
            &[pi_durable_rs_chord::delta::Op::Set(
                vec!["value".into()],
                value,
            )],
        )
        .unwrap();
        assert!(out["value"].as_object().unwrap().contains_key("__proto__"));
    }

    #[test]
    fn imports_own_properties_without_invoking_inherited_setters() {
        let root = j(json!({ "trap": 1 }));
        let tracker = track(root.clone());
        assert!(tracker.value().same(&root));
        let value = track(j(json!({ "values": [1, 2] }))).value();
        assert_eq!(value, j(json!({ "values": [1, 2] })));
    }
}

mod array_index_safety {
    use pi_durable_rs_chord::delta::{apply, assert_valid_op};
    use serde_json::json;

    use super::{j, op};

    #[test]
    fn writes_an_existing_index_and_appends_exactly_one_past_the_end() {
        assert_eq!(
            apply(
                j(json!({ "values": [1, 2, 3] })),
                &[op(json!(["s", ["values", 1], 9]))]
            )
            .unwrap(),
            j(json!({ "values": [1, 9, 3] }))
        );
        assert_eq!(
            apply(
                j(json!({ "values": [1, 2, 3] })),
                &[op(json!(["s", ["values", 3], 9]))]
            )
            .unwrap(),
            j(json!({ "values": [1, 2, 3, 9] }))
        );
    }

    #[test]
    fn rejects_gaps_huge_indices_and_string_spelled_indices() {
        assert!(
            apply(
                j(json!({ "values": [1, 2, 3] })),
                &[op(json!(["s", ["values", 5], 9]))]
            )
            .is_err()
        );
        assert!(
            apply(
                j(json!({ "values": [] })),
                &[op(json!(["s", ["values", 4_294_967_290_u64], 1]))]
            )
            .is_err()
        );
        assert!(
            apply(
                j(json!({ "values": [1] })),
                &[op(json!(["s", ["values", "0"], 9]))]
            )
            .is_err()
        );
        assert!(
            apply(
                j(json!({ "values": ["a"] })),
                &[op(json!(["a", ["values", "0"], "b"]))]
            )
            .is_err()
        );
        assert!(assert_valid_op(&j(json!(["s", ["values", -1], 1]))).is_err());
    }

    #[test]
    fn allows_explicit_growth_values_and_rejects_deletion_past_the_end() {
        assert_eq!(
            apply(
                j(json!({ "values": [1] })),
                &[op(json!(["p", ["values"], 1, 0, [null, null, 9]]))]
            )
            .unwrap(),
            j(json!({ "values": [1, null, null, 9] }))
        );
        assert!(
            apply(
                j(json!({ "values": [1] })),
                &[op(json!(["d", ["values", 1]]))]
            )
            .is_err()
        );
    }

    #[test]
    fn applies_large_splice_payloads_without_spreading_them_at_once() {
        let items = vec![pi_durable_rs_chord::delta::Json::Null; 300_000];
        let result = apply(
            j(json!({ "values": [] })),
            &[pi_durable_rs_chord::delta::Op::Splice(
                vec!["values".into()],
                0,
                0,
                items.clone(),
            )],
        )
        .unwrap();
        assert_eq!(result["values"].as_array().unwrap().len(), items.len());
    }
}

mod operation_structure_safety {
    use pi_durable_rs_chord::delta::{apply, assert_valid_op, decoder};
    use serde_json::json;

    use super::{j, op, raw};

    #[test]
    fn rejects_unknown_verbs_malformed_tuples_paths_and_splice_payloads() {
        // `apply` takes typed ops; a malformed tuple fails where JSON becomes an op.
        assert!(assert_valid_op(&j(json!(["ZZZ", ["value"], 9]))).is_err());
        assert!(assert_valid_op(&j(json!(["p", ["values"], 0, 0, "not-an-array"]))).is_err());
        assert!(assert_valid_op(&j(json!(["s", "value", 9]))).is_err());
        assert!(assert_valid_op(&j(json!({ "op": "s" }))).is_err());
        assert!(assert_valid_op(&j(json!(null))).is_err());
    }

    #[test]
    fn rejects_invalid_append_and_truncation_operations() {
        assert!(
            apply(
                j(json!({ "value": 1 })),
                &[op(json!(["a", ["missing"], "x"]))]
            )
            .is_err()
        );
        assert!(
            apply(
                j(json!({ "value": 1 })),
                &[op(json!(["a", ["value"], "x"]))]
            )
            .is_err()
        );
        assert!(assert_valid_op(&j(json!(["t", ["value"], -1]))).is_err());
        assert!(
            decoder()
                .decode(&raw(json!([["t", ["value"], -1]])))
                .is_err()
        );
    }

    #[test]
    fn clamps_splice_removal_past_the_end() {
        assert_eq!(
            apply(
                j(json!({ "values": [1, 2] })),
                &[op(json!(["p", ["values"], 0, 1e9, []]))]
            )
            .unwrap(),
            j(json!({ "values": [] }))
        );
    }
}

mod operation_assertions {
    use pi_durable_rs_chord::delta::{assert_valid_op, assert_valid_wire_op};
    use serde_json::json;

    use super::j;

    #[test]
    fn accepts_decoded_operations_and_rejects_wire_only_forms() {
        for operation in [
            json!(["r", { "value": 1 }]),
            json!(["s", ["value"], 1]),
            json!(["d", ["value"]]),
            json!(["a", ["value"], "x"]),
            json!(["t", ["value"], 2]),
            json!(["p", ["value"], 0, 0, []]),
            json!(["m", ["value"], [0]]),
        ] {
            assert!(
                assert_valid_op(&j(operation.clone())).is_ok(),
                "{operation}"
            );
        }
        for wire_only in [
            json!(["s", 1]),
            json!(["d"]),
            json!(["a", "x"]),
            json!(["t", 2]),
            json!(["p", 0, 0, []]),
            json!(["#", 0, ["value"]]),
            json!(["s", 0, 1]),
        ] {
            assert!(
                assert_valid_op(&j(wire_only.clone())).is_err(),
                "{wire_only}"
            );
            assert!(
                assert_valid_wire_op(&j(wire_only.clone())).is_ok(),
                "{wire_only}"
            );
        }
    }

    #[test]
    fn does_not_recursively_inspect_operation_payloads() {
        // A Map or a Date cannot be a `Json`; a payload of any shape passes without being walked.
        assert!(
            assert_valid_op(&j(
                json!(["s", ["value"], { "__proto__": { "x": [1e300] } }])
            ))
            .is_ok()
        );
        assert!(assert_valid_wire_op(&j(json!(["r", { "constructor": "Date" }]))).is_ok());
    }
}

#[test]
fn ops_serialize_as_typescript_tuples() {
    let operation = op(json!(["p", ["rows", 0], 1, 2, [{ "a": "b" }]]));
    assert_eq!(
        serde_json::to_value(&operation).unwrap(),
        json!(["p", ["rows", 0], 1, 2, [{ "a": "b" }]])
    );
    let parsed: Op = serde_json::from_value(json!(["t", ["text"], 3])).unwrap();
    assert_eq!(parsed, op(json!(["t", ["text"], 3])));
    assert!(serde_json::from_value::<Op>(json!(["t", ["text"], -3])).is_err());
    assert!(assert_valid_wire_op(&j(json!(["d"]))).is_ok());
}
