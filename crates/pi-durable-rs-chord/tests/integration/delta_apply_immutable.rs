//! `freezeDeep` has no counterpart: a `Json` value cannot change, so every base stays as it was and the checks on it
//! read it again. `clone` (a JSON round trip) is `Json::from(value.to_value())`, a copy with no shared containers.
//! Identity (`toBe`) is `Json::same`.

use pi_durable_rs_chord::delta::{Json, Op, Path, assert_valid_op};
use serde_json::json;

use crate::delta::{j, op, ops};

/// A deep copy that shares no container with `value`, as `JSON.parse(JSON.stringify(value))` makes.
fn clone(value: &Json) -> Json {
    Json::from(value.to_value())
}

fn path(value: serde_json::Value) -> Path {
    match assert_valid_op(&j(json!(["d", value]))).unwrap() {
        Op::Delete(path) => path,
        _ => unreachable!(),
    }
}

fn set(at: serde_json::Value, value: &Json) -> Op {
    Op::Set(path(at), value.clone())
}

mod checked_immutable_operation_application {
    use std::cell::Cell;
    use std::rc::Rc;

    use pi_durable_rs_chord::delta::{
        DeltaError, Json, Op, PathError, apply, apply_immutable, apply_immutable_batches,
        assert_valid_op, track,
    };
    use serde_json::json;

    use super::{clone, j, op, ops, path, set};

    #[test]
    fn copies_each_touched_container_once_while_preserving_input_and_payload_ownership() {
        let shared = j(json!({ "nested": { "value": 1 } }));
        let untouched = j(json!({ "value": 9 }));
        let row_payload = j(json!({ "id": 4, "label": "placed" }));
        let base = j(json!({
            "text": "abcdef",
            "stable": { "value": 7 },
            "branch": { "value": 1 },
            "copy": null,
            "placed": null,
            "untouched": null,
            "left": null,
            "right": null,
            "meta": { "count": 0, "obsolete": true },
            "rows": [
                { "id": 1, "label": "one" },
                { "id": 2, "label": "two" },
                { "id": 3, "label": "three" },
            ],
        }));
        let operations = vec![
            op(json!(["t", ["text"], 2])),
            op(json!(["a", ["text"], "!"])),
            op(json!(["s", ["meta", "count"], 1])),
            op(json!(["s", ["meta", "count"], 2])),
            op(json!(["d", ["meta", "obsolete"]])),
            set(json!(["copy"]), &base["branch"]),
            op(json!(["s", ["copy", "value"], 2])),
            set(json!(["placed"]), &shared),
            op(json!(["s", ["placed", "nested", "value"], 2])),
            set(json!(["untouched"]), &untouched),
            set(json!(["left"]), &shared),
            set(json!(["right"]), &shared),
            op(json!(["s", ["left", "nested", "value"], 3])),
            Op::Splice(path(json!(["rows"])), 1, 1, vec![row_payload.clone()]),
            op(json!(["s", ["rows", 1, "label"], "edited"])),
            op(json!(["m", ["rows"], [1, 0, 2]])),
            op(json!(["s", ["rows", 0, "label"], "moved"])),
        ];

        let result = apply_immutable(&base, &operations).unwrap();
        let cloned_operations: Vec<Op> = operations
            .iter()
            .map(|operation| assert_valid_op(&clone(&operation.to_json())).unwrap())
            .collect();
        let mutable_result = apply(clone(&base), &cloned_operations).unwrap();

        assert_eq!(result, mutable_result);
        assert_eq!(result["text"], j(json!("cdef!")));
        assert!(result["stable"].same(&base["stable"]));
        assert!(result["untouched"].same(&untouched));
        assert!(!result["copy"].same(&base["branch"]));
        assert_eq!(result["copy"], j(json!({ "value": 2 })));
        assert!(!result["placed"].same(&shared));
        assert_eq!(result["placed"], j(json!({ "nested": { "value": 2 } })));
        assert!(!result["left"].same(&shared));
        assert!(result["right"].same(&shared));
        assert!(!result["rows"][0].same(&row_payload));
        assert_eq!(result["rows"][0], j(json!({ "id": 4, "label": "moved" })));
        assert_eq!(base["branch"]["value"], j(json!(1)));
        assert_eq!(shared["nested"]["value"], j(json!(1)));
        assert_eq!(row_payload["label"], j(json!("placed")));
    }

    #[test]
    fn protects_root_replacement_payloads_before_later_object_and_array_edits() {
        let replacement = j(json!({ "nested": { "value": 1 }, "values": [1, 2, 3] }));
        let result = apply_immutable_batches(
            &Json::Null,
            [
                vec![Op::Replace(replacement.clone())],
                ops(json!([["s", ["nested", "value"], 2]])),
                ops(json!([
                    ["p", ["values"], 1, 1, [4, 5]],
                    ["m", ["values"], [3, 0, 1, 2]]
                ])),
            ],
        )
        .unwrap();
        assert_eq!(
            result,
            j(json!({ "nested": { "value": 2 }, "values": [3, 1, 4, 5] }))
        );
        assert_eq!(
            replacement,
            j(json!({ "nested": { "value": 1 }, "values": [1, 2, 3] }))
        );

        let array = j(json!([1, 2, 3]));
        let array_result = apply_immutable(
            &array,
            &ops(json!([
                ["p", [], 1, 1, [4, 5]],
                ["m", [], [3, 0, 1, 2]],
                ["d", [1]]
            ])),
        )
        .unwrap();
        assert_eq!(array_result, j(json!([3, 4, 5])));
        assert_eq!(array, j(json!([1, 2, 3])));
    }

    #[test]
    fn shares_one_private_copy_on_write_scope_across_batch_partitions() {
        let base = j(json!({
            "text": "abcdef",
            "meta": { "count": 0 },
            "values": [
                { "id": 1, "value": 1 },
                { "id": 2, "value": 2 },
                { "id": 3, "value": 3 },
            ],
        }));
        let batches = [
            ops(
                json!([["s", ["meta", "count"], 1], ["p", ["values"], 1, 1, [{ "id": 4, "value": 4 }]]]),
            ),
            vec![],
            ops(json!([
                ["m", ["values"], [2, 0, 1]],
                ["s", ["values", 2, "value"], 40]
            ])),
            ops(json!([["t", ["text"], 2], ["a", ["text"], "!"]])),
        ];

        let intermediate = apply_immutable(&base, &batches[0]).unwrap();
        let intermediate_snapshot = clone(&intermediate);
        let mut sequential = intermediate.clone();
        for batch in &batches[1..] {
            sequential = apply_immutable(&sequential, batch).unwrap();
        }
        let streamed = apply_immutable_batches(&base, &batches).unwrap();
        let flattened = apply_immutable(&base, &batches.concat()).unwrap();

        assert_eq!(streamed, sequential);
        assert_eq!(streamed, flattened);
        assert_eq!(intermediate, intermediate_snapshot);
        assert_eq!(base["meta"]["count"], j(json!(0)));
        assert_eq!(base["values"][1]["id"], j(json!(2)));
    }

    #[test]
    fn handles_tracker_produced_batches_across_arbitrary_revision_boundaries() {
        let values: Vec<serde_json::Value> =
            (0..8).map(|id| json!({ "id": id, "score": 0 })).collect();
        let initial = j(json!({ "text": "start", "values": values, "revision": 0 }));
        let tracker = track(initial.clone());
        let mut batches: Vec<Vec<Op>> = Vec::new();
        for revision in 1..=40_usize {
            let mut change = tracker.begin_change();
            let state = change.state().unwrap();
            state.set("revision", revision).unwrap();
            let text = state.get("text").unwrap().unwrap();
            state
                .set(
                    "text",
                    format!("{}{revision}", &text.as_str().unwrap()[1..]),
                )
                .unwrap();
            let values = state.at("values").unwrap();
            match revision % 5 {
                0 => values.reverse().unwrap(),
                1 => {
                    values
                        .push([j(json!({ "id": 100 + revision, "score": revision }))])
                        .unwrap();
                }
                2 => {
                    values.shift().unwrap();
                }
                3 => {
                    let index = revision % values.len().unwrap();
                    values.at(index).unwrap().set("score", revision).unwrap();
                }
                _ => {
                    values
                        .splice(
                            1,
                            1,
                            [j(json!({ "id": 200 + revision, "score": revision }))],
                        )
                        .unwrap();
                }
            }
            let prepared = change.prepare().unwrap();
            batches.push(prepared.ops().to_vec());
            tracker.adopt(&prepared).unwrap();
        }

        assert_eq!(
            apply_immutable_batches(&initial, &batches).unwrap(),
            tracker.value()
        );
    }

    #[test]
    fn does_not_expose_partial_application_when_validation_or_iteration_fails() {
        let base = j(json!({ "nested": { "value": 1 } }));
        let invalid_batches = [
            ops(json!([["s", ["nested", "value"], 2]])),
            vec![Op::Set(
                path_of(&["constructor", "prototype", "polluted"]),
                Json::Bool(true),
            )],
        ];
        assert!(apply_immutable_batches(&base, &invalid_batches).is_err());
        assert_eq!(base["nested"]["value"], j(json!(1)));

        // A Rust iterator cannot throw; a batch stream that fails ends with an error before replay, so only the
        // invalid-op half of the generator cases applies.

        let advanced_past_invalid = Rc::new(Cell::new(false));
        let iterator_closed = Rc::new(Cell::new(false));
        struct Closed(Rc<Cell<bool>>);
        impl Drop for Closed {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        let closed = Closed(iterator_closed.clone());
        let mut step = 0;
        let advanced = advanced_past_invalid.clone();
        let invalid_operation_batches = std::iter::from_fn(move || {
            let _closed = &closed;
            step += 1;
            match step {
                1 => Some(ops(json!([["s", ["nested", "value"], 4]]))),
                2 => Some(vec![Op::Set(
                    path_of(&["__proto__", "polluted"]),
                    Json::Bool(true),
                )]),
                _ => {
                    advanced.set(true);
                    None
                }
            }
        });
        let error = apply_immutable_batches(&base, invalid_operation_batches).unwrap_err();
        assert!(matches!(error, DeltaError::UnsafePath(_)));
        assert!(!advanced_past_invalid.get());
        assert!(iterator_closed.get());
        assert_eq!(base["nested"]["value"], j(json!(1)));

        // A `Json` target has no getter to count reads with; the malformed op fails before any target is read.
        let error = assert_valid_op(&j(json!(["s", "bad-path", 1]))).unwrap_err();
        assert!(error.to_string().contains("path"));

        let error = apply_immutable(
            &j(json!({ "values": [] })),
            &[op(json!(["s", ["values", "missing", "value"], 1]))],
        )
        .unwrap_err();
        assert!(matches!(error, DeltaError::Path(PathError { .. })));
        let error = apply_immutable(
            &j(json!({ "values": [{}] })),
            &[op(json!(["s", ["values", "0", "value"], 1]))],
        )
        .unwrap_err();
        assert!(matches!(error, DeltaError::UnsafePath(_)));
    }

    fn path_of(keys: &[&str]) -> pi_durable_rs_chord::delta::Path {
        keys.iter().map(|key| (*key).into()).collect()
    }

    #[test]
    fn allows_one_immutable_batch_to_fan_out_without_mutating_shared_payloads() {
        let payload = j(json!({ "nested": { "value": 1 } }));
        let operations = vec![
            set(json!(["placed"]), &payload),
            op(json!(["s", ["placed", "nested", "value"], 2])),
        ];
        let base = j(json!({ "placed": null }));
        let first = apply_immutable(&base, &operations).unwrap();
        let second = apply_immutable(&base, &operations).unwrap();
        assert_eq!(first, second);
        assert!(!first.same(&second));
        assert!(!first["placed"].same(&second["placed"]));
        assert_eq!(payload["nested"]["value"], j(json!(1)));
    }
}

mod immutable_container_copies {
    use pi_durable_rs_chord::delta::{Json, apply_immutable, track};
    use serde_json::json;

    use super::{j, op};

    #[test]
    fn keep_an_own_proto_member_as_data_and_the_prototype_of_the_copied_object() {
        let plain: Json = serde_json::from_str(r#"{"__proto__":{"polluted":true},"n":1}"#).unwrap();
        // A null-prototype object is a plain `Json` object; Rust values have no prototype to keep.
        let bare = j(json!({ "n": 1 }));
        for base in [&plain, &bare] {
            let checked = apply_immutable(base, &[op(json!(["s", ["n"], 2]))]).unwrap();
            // Tracker revisions copy through the trusted path.
            let tracker = track(base.clone());
            let mut change = tracker.begin_change();
            change.state().unwrap().set("n", 2.0).unwrap();
            tracker.adopt(&change.prepare().unwrap()).unwrap();
            for copy in [checked, tracker.value()] {
                assert!(!copy.same(base));
                let keys = |value: &Json| {
                    value
                        .as_object()
                        .unwrap()
                        .keys()
                        .cloned()
                        .collect::<Vec<_>>()
                };
                assert_eq!(keys(&copy), keys(base));
                assert_eq!(copy["n"], j(json!(2)));
                if base.same(&plain) {
                    assert_eq!(copy["__proto__"], j(json!({ "polluted": true })));
                }
            }
        }
    }
}

mod immutable_application_complexity {
    use pi_durable_rs_chord::delta::{
        DeltaError, Json, JsonObject, apply_immutable, assert_valid_op,
    };
    use serde_json::json;

    use super::{j, op, ops};

    #[test]
    fn appends_to_an_array_not_yet_copied_in_one_copy_sharing_everything_else() {
        let entries: Vec<serde_json::Value> =
            (0..1_000).map(|index| json!({ "index": index })).collect();
        let base = j(
            json!({ "log": { "entries": entries, "meta": { "count": 1_000 } }, "other": { "value": 1 } }),
        );
        let result = apply_immutable(
            &base,
            &ops(json!([
                ["p", ["log", "entries"], 1_000, 0, [{ "index": 1_000 }]],
                ["p", ["log", "entries"], 1_001, 0, [{ "index": 1_001 }]],
            ])),
        )
        .unwrap();
        let result_entries = result["log"]["entries"].as_array().unwrap();
        assert_eq!(result_entries.len(), 1_002);
        assert_eq!(
            result_entries[1_000..],
            [j(json!({ "index": 1_000 })), j(json!({ "index": 1_001 }))]
        );
        assert_eq!(base["log"]["entries"].as_array().unwrap().len(), 1_000);
        assert!(result["log"]["entries"][0].same(&base["log"]["entries"][0]));
        assert!(result["log"]["meta"].same(&base["log"]["meta"]));
        assert!(result["other"].same(&base["other"]));
        assert!(!result["log"].same(&base["log"]));

        let root_array = j(json!([1, 2]));
        assert_eq!(
            apply_immutable(&root_array, &[op(json!(["p", [], 2, 0, [3]]))]).unwrap(),
            j(json!([1, 2, 3]))
        );
        assert_eq!(root_array, j(json!([1, 2])));
        // An appended item that is itself an array stays one element.
        assert_eq!(
            apply_immutable(&root_array, &[op(json!(["p", [], 2, 0, [[3, 4]]]))]).unwrap(),
            j(json!([1, 2, [3, 4]]))
        );
        // Invalid paths fail with the general path's errors. A path Rust cannot type (-1, 1.5, a reserved key) fails
        // where JSON becomes an op, with the same error.
        let path_error = |error: &DeltaError| matches!(error, DeltaError::Path(_));
        let unsafe_path = |error: &DeltaError| matches!(error, DeltaError::UnsafePath(_));
        type Expected<'a> = &'a dyn Fn(&DeltaError) -> bool;
        let invalid: [(serde_json::Value, Expected); 9] = [
            (json!(["p", ["values", "missing"], 0, 0, []]), &path_error),
            (json!(["p", ["missing"], 0, 0, []]), &path_error),
            (json!(["p", ["values", 0], 0, 0, []]), &path_error),
            (json!(["p", ["__proto__"], 0, 0, []]), &unsafe_path),
            (json!(["p", ["list", "x"], 0, 0, []]), &path_error),
            (json!(["p", ["text"], 0, 0, []]), &path_error),
            (json!(["p", ["list", -1], 0, 0, []]), &unsafe_path),
            (json!(["p", ["list", 1.5], 0, 0, []]), &unsafe_path),
            (
                json!(["p", ["list", 0, "constructor"], 0, 0, []]),
                &unsafe_path,
            ),
        ];
        let document = j(json!({ "values": [], "list": [[1]], "text": "a" }));
        for (operation, expected) in invalid {
            let error = assert_valid_op(&j(operation.clone()))
                .and_then(|operation| apply_immutable(&document, &[operation]))
                .unwrap_err();
            assert!(expected(&error), "{operation}: {error}");
        }
        // An insert that is not at the end takes the general path.
        assert_eq!(
            apply_immutable(&root_array, &[op(json!(["p", [], 1, 0, [9]]))]).unwrap(),
            j(json!([1, 9, 2]))
        );
    }

    #[test]
    fn copies_a_wide_object_once_rather_than_once_per_repeated_write() {
        let width: usize = 20_000;
        let mut members = JsonObject::new();
        for index in 0..width {
            members.insert(format!("field{index}"), Json::from(index));
        }
        let base = Json::object(members);
        let operations: Vec<_> = (0..1_000)
            .map(|index| op(json!(["s", [format!("field{index}")], -(index as i64)])))
            .collect();
        // TypeScript chord counts key listings through a Proxy; `Arc::make_mut` copies a container only while something
        // else holds it, so the first write copies the object and the other 999 write into that copy.
        let result = apply_immutable(&base, &operations).unwrap();

        assert_eq!(result["field999"], j(json!(-999)));
        assert_eq!(base["field999"], j(json!(999)));
    }
}
