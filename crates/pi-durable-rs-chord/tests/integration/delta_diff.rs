//! TypeScript chord reuses one object in several places to make items `===`; here they are clones of one `Json`, which
//! share its container (`Json::same`). `structuredClone` is `Json::from(value.to_value())`, a copy that shares nothing.

use pi_durable_rs_chord::delta::{Json, JsonObject, Op, apply_immutable, diff_revisions};
use serde_json::json;

use crate::delta::{j, ops_json};

/// `{ key: value, ... }` with the given members, shared as they are.
fn obj(members: Vec<(&str, Json)>) -> Json {
    Json::object(
        members
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect::<JsonObject>(),
    )
}

/// `{ values: items }`
fn values(items: Vec<Json>) -> Json {
    obj(vec![("values", Json::array(items))])
}

/// `{ rows: items }`
fn rows_of(items: Vec<Json>) -> Json {
    obj(vec![("rows", Json::array(items))])
}

/// The ops as JSON, to compare with a `json!` literal.
fn as_json(operations: &[Op]) -> Json {
    ops_json(operations)
}

/// `JSON.stringify(operations).length`
fn stringified_length(operations: &[Op]) -> usize {
    pi_durable_rs_js::stringify(&ops_json(operations).to_value()).len()
}

fn expect_diff(before: &Json, after: &Json, expected: serde_json::Value) {
    let operations = diff_revisions(before, after);
    assert_eq!(as_json(&operations), j(expected));
    assert_eq!(apply_immutable(before, &operations).unwrap(), *after);
}

fn ids(names: &[&str]) -> Vec<Json> {
    names.iter().map(|id| j(json!({ "id": id }))).collect()
}

fn items(of: &Json) -> Vec<Json> {
    of.as_array().unwrap().clone()
}

mod immutable_revision_diff {
    use pi_durable_rs_chord::delta::diff::item_reads;
    use pi_durable_rs_chord::delta::{
        Json, Op, apply_immutable, assert_valid_op, assert_valid_wire_op, decoder, diff_revisions,
        encoder,
    };
    use serde_json::json;

    use super::{as_json, expect_diff, ids, items, obj, rows_of, stringified_length, values};
    use crate::delta::{j, op, wire_json};

    #[test]
    fn emits_sets_and_deletes() {
        expect_diff(
            &j(json!({ "keep": 1, "change": 1, "remove": true })),
            &j(json!({ "keep": 1, "change": 2, "add": 3 })),
            json!([["s", ["change"], 2], ["s", ["add"], 3], ["d", ["remove"]]]),
        );
    }

    #[test]
    fn emits_string_append_and_front_truncation() {
        expect_diff(
            &j(json!({ "text": "hello" })),
            &j(json!({ "text": "hello world" })),
            json!([["a", ["text"], " world"]]),
        );
        expect_diff(
            &j(json!({ "text": "hello world" })),
            &j(json!({ "text": "world" })),
            json!([["t", ["text"], 6]]),
        );
        expect_diff(
            &j(json!({ "text": "abcdefgh" })),
            &j(json!({ "text": "defghxyz" })),
            json!([["t", ["text"], 3], ["a", ["text"], "xyz"]]),
        );
    }

    #[test]
    fn represents_array_insertion_removal_and_shift_with_splices() {
        let [a, b, c] = <[Json; 3]>::try_from(ids(&["a", "b", "c"])).unwrap();
        expect_diff(
            &values(vec![a.clone(), b.clone()]),
            &values(vec![a.clone(), c.clone(), b.clone()]),
            json!([["p", ["values"], 1, 0, [c.to_value()]]]),
        );
        expect_diff(
            &values(vec![a.clone(), b.clone(), c.clone()]),
            &values(vec![b.clone(), c.clone()]),
            json!([["p", ["values"], 0, 1, []]]),
        );
    }

    #[test]
    fn collapses_a_same_length_queue_update_to_two_splices() {
        let [a, b, c, d] = <[Json; 4]>::try_from(ids(&["a", "b", "c", "d"])).unwrap();
        expect_diff(
            &values(vec![a, b.clone(), c.clone()]),
            &values(vec![b, c, d.clone()]),
            json!([
                ["p", ["values"], 0, 1, []],
                ["p", ["values"], 2, 0, [d.to_value()]]
            ]),
        );
    }

    #[test]
    fn emits_a_permutation_for_a_pure_reorder() {
        let [a, b, c] = <[Json; 3]>::try_from(ids(&["a", "b", "c"])).unwrap();
        expect_diff(
            &values(vec![a.clone(), b.clone(), c.clone()]),
            &values(vec![c, a, b]),
            json!([["m", ["values"], [2, 0, 1]]]),
        );
    }

    #[test]
    fn normalizes_reordered_distinct_deeply_equal_objects_to_a_no_op() {
        let first = j(json!({ "nested": { "value": 1 } }));
        let second = j(json!({ "nested": { "value": 1 } }));
        assert!(!first.same(&second));
        assert!(
            diff_revisions(
                &values(vec![first.clone(), second.clone()]),
                &values(vec![second, first])
            )
            .is_empty()
        );
    }

    #[test]
    fn validates_and_encodes_permutations() {
        let operations: Vec<Op> = vec![
            op(json!(["m", ["values"], [2, 0, 1]])),
            op(json!(["m", ["values"], [1, 2, 0]])),
        ];
        for operation in &operations {
            assert_valid_op(&operation.to_json()).unwrap();
        }
        let wire = encoder().encode(&operations);
        assert_eq!(
            wire_json(&wire),
            j(json!([["m", ["values"], [2, 0, 1]], ["m", [1, 2, 0]]]))
        );
        let raw: Vec<Json> = wire.iter().map(|operation| operation.to_json()).collect();
        for operation in &raw {
            assert_valid_wire_op(operation).unwrap();
        }
        assert_eq!(decoder().decode(&raw).unwrap(), operations);
        assert!(
            assert_valid_op(&j(json!(["m", ["values"], [0, 0]])))
                .unwrap_err()
                .to_string()
                .contains("bijection")
        );
    }

    #[test]
    fn emits_nothing_for_deeply_equal_reconstructed_values() {
        assert!(
            diff_revisions(
                &j(json!({ "value": { "nested": [1, 2] } })),
                &j(json!({ "value": { "nested": [1, 2] } }))
            )
            .is_empty()
        );
        assert!(
            diff_revisions(
                &j(json!({ "values": [{ "id": 1 }, { "id": 2 }] })),
                &j(json!({ "values": [{ "id": 1 }, { "id": 2 }] }))
            )
            .is_empty()
        );
        assert!(
            diff_revisions(
                &j(json!({ "values": [true, true, true] })),
                &j(json!({ "values": [true, true, true] }))
            )
            .is_empty()
        );
    }

    #[test]
    fn keeps_a_leaf_edit_inside_a_reconstructed_array_narrow() {
        expect_diff(
            &j(json!({
                "values": [
                    { "id": 1, "label": "one" },
                    { "id": 2, "label": "two" },
                ],
            })),
            &j(json!({
                "values": [
                    { "id": 1, "label": "one" },
                    { "id": 2, "label": "changed" },
                ],
            })),
            json!([["s", ["values", 1, "label"], "changed"]]),
        );
    }

    #[test]
    fn emits_payload_free_splices_for_scattered_removals() {
        let [a, b, c, d, e] = <[Json; 5]>::try_from(ids(&["a", "b", "c", "d", "e"])).unwrap();
        expect_diff(
            &values(vec![a.clone(), b, c.clone(), d, e.clone()]),
            &values(vec![a, c, e]),
            json!([["p", ["values"], 1, 1, []], ["p", ["values"], 2, 1, []]]),
        );
    }

    /// `encodes %s removal canonically`
    fn encodes_removal_canonically(
        before: serde_json::Value,
        after: serde_json::Value,
        expected: serde_json::Value,
    ) {
        expect_diff(
            &j(json!({ "values": before })),
            &j(json!({ "values": after })),
            expected,
        );
    }

    #[test]
    fn encodes_front_removal_canonically() {
        encodes_removal_canonically(
            json!([1, 2, 3, 4]),
            json!([2, 3, 4]),
            json!([["p", ["values"], 0, 1, []]]),
        );
    }

    #[test]
    fn encodes_tail_removal_canonically() {
        encodes_removal_canonically(
            json!([1, 2, 3, 4]),
            json!([1, 2, 3]),
            json!([["p", ["values"], 3, 1, []]]),
        );
    }

    #[test]
    fn encodes_middle_removal_canonically() {
        encodes_removal_canonically(
            json!([1, 2, 3, 4]),
            json!([1, 3, 4]),
            json!([["p", ["values"], 1, 1, []]]),
        );
    }

    #[test]
    fn encodes_all_removal_canonically() {
        encodes_removal_canonically(
            json!([1, 2, 3, 4]),
            json!([]),
            json!([["p", ["values"], 0, 4, []]]),
        );
    }

    #[test]
    fn encodes_none_removal_canonically() {
        encodes_removal_canonically(json!([1, 2, 3, 4]), json!([1, 2, 3, 4]), json!([]));
    }

    #[test]
    fn does_not_field_diff_unrelated_shifted_objects_with_common_fields() {
        let before = [1, 2, 3]
            .map(|value| j(json!({ "type": "row", "value": value })))
            .to_vec();
        let after = [2, 3, 4]
            .map(|value| j(json!({ "type": "row", "value": value })))
            .to_vec();
        expect_diff(
            &values(before),
            &values(after),
            json!([
                ["p", ["values"], 0, 1, []],
                ["p", ["values"], 2, 0, [{ "type": "row", "value": 4 }]],
            ]),
        );
    }

    #[test]
    fn does_not_treat_coincidental_id_or_key_fields_as_structural_identity() {
        let left = j(json!({ "value": "left" }));
        let right = j(json!({ "value": "right" }));
        let before = vec![
            left.clone(),
            j(json!({ "id": 1, "key": "a", "value": "first" })),
            j(json!({ "id": 2, "key": "b", "value": "second" })),
            right.clone(),
        ];
        let replacements = vec![
            j(json!({ "id": 2, "key": "b", "value": "edited-second" })),
            j(json!({ "id": 1, "key": "a", "value": "edited-first" })),
        ];
        let after = [vec![left], replacements.clone(), vec![right]].concat();
        expect_diff(
            &values(before),
            &values(after),
            json!([["p", ["values"], 1, 2, Json::array(replacements).to_value()]]),
        );
    }

    #[test]
    fn combines_removals_append_and_a_shared_subtree_survivor_edit() {
        let row = |id: &str| {
            obj(vec![
                ("id", Json::from(id)),
                ("stable", j(json!({}))),
                ("detail", j(json!({ "text": id }))),
            ])
        };
        let [a, b, c, d] = ["a", "b", "c", "d"].map(row);
        let changed_c = obj(vec![
            ("id", Json::from("c")),
            ("stable", c["stable"].clone()),
            ("detail", j(json!({ "text": "changed" }))),
        ]);
        let appended = row("e");
        expect_diff(
            &values(vec![a.clone(), b, c, d.clone()]),
            &values(vec![a, changed_c, d, appended.clone()]),
            json!([
                ["p", ["values"], 1, 1, []],
                ["a", ["values", 1, "detail", "text"], "hanged"],
                ["p", ["values"], 3, 0, [appended.to_value()]],
            ]),
        );
    }

    /// `does not retain a %i-byte removed-neighbor payload`
    fn does_not_retain_a_removed_neighbor_payload(size: usize) {
        let payload = Json::from("x".repeat(size));
        let retained: Vec<Json> = ["a", "b", "c", "d", "e"]
            .map(|id| obj(vec![("id", Json::from(id)), ("payload", payload.clone())]))
            .to_vec();
        let before = values(retained.clone());
        let after = values(vec![
            retained[0].clone(),
            retained[2].clone(),
            retained[4].clone(),
        ]);
        let operations = diff_revisions(&before, &after);
        assert_eq!(
            as_json(&operations),
            j(json!([
                ["p", ["values"], 1, 1, []],
                ["p", ["values"], 2, 1, []]
            ]))
        );
        assert!(stringified_length(&operations) < 100);
        assert_eq!(apply_immutable(&before, &operations).unwrap(), after);
        assert_eq!(before["values"], Json::array(retained));
    }

    #[test]
    fn does_not_retain_a_262144_byte_removed_neighbor_payload() {
        does_not_retain_a_removed_neighbor_payload(256 * 1024);
    }

    #[test]
    fn does_not_retain_a_1048576_byte_removed_neighbor_payload() {
        does_not_retain_a_removed_neighbor_payload(1024 * 1024);
    }

    /// `keeps push, pop, and middle removal narrow at %,i items`
    fn keeps_push_pop_and_middle_removal_narrow(size: usize) {
        let rows: Vec<Json> = (0..size)
            .map(|value| j(json!({ "value": value })))
            .collect();
        let appended = j(json!({ "value": size }));
        let before = values(rows.clone());
        expect_diff(
            &before,
            &values([rows.clone(), vec![appended.clone()]].concat()),
            json!([["p", ["values"], size, 0, [appended.to_value()]]]),
        );
        expect_diff(
            &before,
            &values(rows[..size - 1].to_vec()),
            json!([["p", ["values"], size - 1, 1, []]]),
        );
        let middle = size / 2;
        expect_diff(
            &before,
            &values([&rows[..middle], &rows[middle + 1..]].concat()),
            json!([["p", ["values"], middle, 1, []]]),
        );
    }

    #[test]
    fn keeps_push_pop_and_middle_removal_narrow_at_1_001_items() {
        keeps_push_pop_and_middle_removal_narrow(1_001);
    }

    #[test]
    fn keeps_push_pop_and_middle_removal_narrow_at_10_000_items() {
        keeps_push_pop_and_middle_removal_narrow(10_000);
    }

    #[test]
    fn keeps_forty_thousand_row_sparse_edits_narrow() {
        let rows: Vec<Json> = (0..40_000)
            .map(|value| j(json!({ "value": value, "stable": { "value": value } })))
            .collect();
        let mut after = rows.clone();
        let mut changed = Vec::new();
        for index in (100..after.len()).step_by(400) {
            after[index] = obj(vec![
                ("value", Json::from(-(index as i64))),
                ("stable", rows[index]["stable"].clone()),
            ]);
            changed.push(index);
        }
        let operations = diff_revisions(&values(rows.clone()), &values(after.clone()));
        let expected: Vec<serde_json::Value> = changed
            .iter()
            .map(|&index| json!(["s", ["values", index, "value"], -(index as i64)]))
            .collect();
        assert_eq!(as_json(&operations), j(serde_json::Value::Array(expected)));
        assert!(stringified_length(&operations) < 7_500);
        assert_eq!(
            apply_immutable(&values(rows), &operations).unwrap(),
            values(after)
        );
    }

    #[test]
    fn keeps_a_reconstructed_large_array_leaf_edit_narrow() {
        let before = j(json!(
            (0..1_000)
                .map(|value| json!({ "value": value, "label": format!("row-{value}") }))
                .collect::<Vec<_>>()
        ));
        let mut after = before.to_value();
        after[700]["label"] = json!("changed");
        let after = j(after);
        let operations = diff_revisions(&values(items(&before)), &values(items(&after)));
        assert_eq!(
            as_json(&operations),
            j(json!([["s", ["values", 700, "label"], "changed"]]))
        );
        assert!(stringified_length(&operations) < 100);
        assert_eq!(
            apply_immutable(&values(items(&before)), &operations).unwrap(),
            values(items(&after))
        );
    }

    #[test]
    fn splices_an_ambiguous_equal_count_moved_and_edited_gap() {
        let left = j(json!({ "value": "left" }));
        let right = j(json!({ "value": "right" }));
        let before = vec![
            left.clone(),
            j(json!({ "id": 1, "value": "a" })),
            j(json!({ "id": 2, "value": "b" })),
            right.clone(),
        ];
        let replacements = vec![
            j(json!({ "id": 2, "value": "edited" })),
            j(json!({ "id": 1, "value": "also-edited" })),
        ];
        let after = [vec![left], replacements.clone(), vec![right]].concat();
        expect_diff(
            &values(before),
            &values(after),
            json!([["p", ["values"], 1, 2, Json::array(replacements).to_value()]]),
        );
    }

    #[test]
    fn keeps_a_large_rotation_payload_free() {
        let rows: Vec<Json> = (0..10_000)
            .map(|value| j(json!({ "value": value })))
            .collect();
        let rotated = [&rows[1_000..], &rows[..1_000]].concat();
        let operations = diff_revisions(&values(rows.clone()), &values(rotated.clone()));
        assert_eq!(operations.len(), 1);
        assert_eq!(operations[0].verb(), "m");
        assert!(stringified_length(&operations) < 60_000);
        assert_eq!(
            apply_immutable(&values(rows), &operations).unwrap(),
            values(rotated)
        );
    }

    #[test]
    fn finds_a_window_moved_by_k_items_by_identity_with_the_region_diff_s_ops_erndl_1176_step_4() {
        let rows: Vec<Json> = (0..50).map(|id| j(json!({ "id": id }))).collect();
        let came = vec![j(json!({ "id": 100 })), j(json!({ "id": 101 }))];
        let came_json = Json::array(came.clone()).to_value();
        // Newest first: two rows on top, the last two gone.
        expect_diff(
            &rows_of(rows.clone()),
            &rows_of([came.clone(), rows[..48].to_vec()].concat()),
            json!([["p", ["rows"], 0, 0, came_json], ["p", ["rows"], 50, 2, []]]),
        );
        // Oldest first: the first two gone, two rows behind.
        expect_diff(
            &rows_of(rows.clone()),
            &rows_of([rows[2..].to_vec(), came.clone()].concat()),
            json!([["p", ["rows"], 0, 2, []], ["p", ["rows"], 48, 0, came_json]]),
        );
        // The rows that left come back (a rotation): a permutation, as before.
        assert_eq!(
            diff_revisions(
                &rows_of(rows.clone()),
                &rows_of([&rows[48..], &rows[..48]].concat())
            )[0]
            .verb(),
            "m"
        );
    }

    #[test]
    fn reads_a_shifted_window_s_items_about_twice_not_eight_times_erndl_1176_step_4_issue_test_9() {
        // Before the shift's own path: a permutation's map, the positional pass, the identity anchors and their matches
        // read 8n + 10 items of a window of n; now finding the shift and confirming it read 2n + 9. TypeScript chord
        // counts the reads through a Proxy on both arrays; the diff reads every array item through one counted
        // accessor.
        for length in [50, 500] {
            let rows: Vec<Json> = (0..length).map(|id| j(json!({ "id": id }))).collect();
            let before = rows_of(rows.clone());
            let after =
                rows_of([vec![j(json!({ "id": -1 }))], rows[..length - 1].to_vec()].concat());
            let reads_before = item_reads();
            let operations = diff_revisions(&before, &after);
            let reads = item_reads() - reads_before;
            assert_eq!(operations.len(), 2);
            assert!(
                reads <= 2 * length + 9,
                "{reads} reads of a window of {length}"
            );
        }
    }

    #[test]
    fn diffs_every_shift_rotation_and_near_shift_both_ways_into_ops_that_give_the_new_value_erndl_1176_step_4()
     {
        let mut seed: f64 = 7.0;
        // The high bits of a linear congruential generator: its low bits repeat with a short period. The arithmetic
        // is JavaScript's, in doubles.
        let mut random = |below: usize| -> usize {
            seed = (seed * 1_103_515_245.0 + 12_345.0) % 2_147_483_648.0;
            ((seed / 65_536.0).floor() % below as f64) as usize
        };
        for direction in ["down", "up"] {
            for _round in 0..500 {
                let length = 2 + random(30);
                let rows: Vec<Json> = (0..length).map(|id| j(json!({ "id": id }))).collect();
                let k = 1 + random(length - 1);
                let fresh: Vec<Json> = (0..k).map(|id| j(json!({ "id": 1_000 + id }))).collect();
                let left = if direction == "down" {
                    rows[length - k..].to_vec()
                } else {
                    rows[..k].to_vec()
                };
                // New rows, the rows that left coming back, some of each, or a copy of one (equal, not the same object).
                let copy = j(rows[0].to_value());
                let choices = [
                    fresh.clone(),
                    left.clone(),
                    [vec![left[0].clone()], fresh[1..].to_vec()].concat(),
                    [fresh[1..].to_vec(), vec![copy]].concat(),
                ];
                let came = choices[random(4)].clone();
                let mut after = if direction == "down" {
                    [came, rows[..length - k].to_vec()].concat()
                } else {
                    [rows[k..].to_vec(), came].concat()
                };
                if random(4) == 0 {
                    let at = random(length);
                    after[at] = j(json!({ "id": -1 }));
                }
                let operations = diff_revisions(&rows_of(rows.clone()), &rows_of(after.clone()));
                assert_eq!(
                    apply_immutable(&rows_of(rows), &operations).unwrap(),
                    rows_of(after)
                );
            }
        }
    }

    #[test]
    fn keeps_an_edited_one_row_rotation_narrow_no_shift_taken_from_the_wrong_end_erndl_1176_step_4_review_astra()
     {
        let rows: Vec<Json> = (0..500)
            .map(|id| j(json!({ "id": id, "label": "x".repeat(1024) })))
            .collect();
        for mut after in [
            [&rows[1..], &rows[..1]].concat(),
            [&rows[499..], &rows[..499]].concat(),
        ] {
            let mut edited = after[250].as_object().unwrap().clone();
            edited.insert("id".to_owned(), Json::from(999_i64));
            after[250] = Json::object(edited);
            let operations = diff_revisions(&rows_of(rows.clone()), &rows_of(after.clone()));
            assert_eq!(
                apply_immutable(&rows_of(rows.clone()), &operations).unwrap(),
                rows_of(after)
            );
            // One row moved and one leaf edit: none of the other 498 rows is sent again.
            assert!(stringified_length(&operations) < 2_000);
        }
    }

    #[test]
    fn encodes_five_hundred_unshifts_without_snapshotting_retained_rows() {
        let retained: Vec<Json> = (0..10_000)
            .map(|value| j(json!({ "value": value, "payload": "x".repeat(100) })))
            .collect();
        let inserted: Vec<Json> = (0..500)
            .map(|value: i64| j(json!({ "value": -value - 1 })))
            .collect();
        let after = [inserted.clone(), retained.clone()].concat();
        let operations = diff_revisions(&values(retained.clone()), &values(after.clone()));
        assert_eq!(
            as_json(&operations),
            j(json!([[
                "p",
                ["values"],
                0,
                0,
                Json::array(inserted).to_value()
            ]]))
        );
        assert!(stringified_length(&operations) < 20_000);
        assert_eq!(
            apply_immutable(&values(retained), &operations).unwrap(),
            values(after)
        );
    }

    #[test]
    fn bounds_wide_object_operation_emission_with_a_root_replacement() {
        let mut before = serde_json::Map::new();
        let mut after = serde_json::Map::new();
        for index in 0..20_000 {
            before.insert(format!("field{index}"), json!(0));
            after.insert(format!("field{index}"), json!(1));
        }
        let after = j(serde_json::Value::Object(after));
        assert_eq!(
            diff_revisions(&j(serde_json::Value::Object(before)), &after),
            vec![Op::Replace(after)]
        );
    }

    #[test]
    fn bounds_a_wide_normalized_array_fallback_with_a_root_replacement() {
        let before = j(json!({ "values": vec![0; 40_000] }));
        let after = j(json!({ "values": vec![1; 40_000] }));
        let operations = diff_revisions(&before, &after);
        assert_eq!(operations, vec![Op::Replace(after.clone())]);
        assert_eq!(apply_immutable(&before, &operations).unwrap(), after);
    }
}
