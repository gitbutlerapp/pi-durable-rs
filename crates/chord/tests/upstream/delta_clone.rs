//! Port of packages/chord/test/delta-clone.test.ts at upstream 0b251093e.
//!
//! Identity (`toBe`) is `Json::same`. A `Json` value cannot change, so `Object.isFrozen` and the later mutation of
//! the caller's object have no counterpart; a draft stores the value it was given, which nobody can change.

mod tracker_ownership {
    use chord::delta::{Json, apply, track};
    use serde_json::json;

    use crate::delta::j;

    #[test]
    fn takes_immutable_ownership_of_the_imported_revision_in_o_1() {
        let input = j(json!({
            "point": { "x": 3, "y": 7, "pressure": 0.1 },
            "rows": [{ "values": [0, false, null, "text", { "n": 1 }] }],
        }));
        let tracker = track(input.clone());
        assert!(tracker.value().same(&input));
        assert!(tracker.value()["point"].same(&input["point"]));
        assert!(tracker.value()["rows"][0]["values"][4].same(&input["rows"][0]["values"][4]));
    }

    #[test]
    fn preserves_null_prototypes_in_an_alias_free_owned_root() {
        // A null-prototype object is a plain `Json` object.
        let dictionary = j(json!({ "enabled": true, "child": { "n": 1 } }));
        let mut root = chord::delta::JsonObject::new();
        root.insert("dictionary".to_owned(), dictionary.clone());
        root.insert("left".to_owned(), j(json!({ "nested": [{ "n": 1 }] })));
        root.insert("right".to_owned(), j(json!({ "nested": [{ "n": 1 }] })));
        let tracker = track(Json::object(root));
        assert!(tracker.value()["dictionary"].same(&dictionary));
        assert!(!tracker.value()["left"].same(&tracker.value()["right"]));
        assert!(!tracker.value()["left"]["nested"][0].same(&tracker.value()["right"]["nested"][0]));
    }

    #[test]
    fn does_not_traverse_a_trusted_root_while_taking_ownership() {
        // A `Json` has no accessor to count reads with; ownership is a pointer copy.
        let input = j(json!({ "untrustedAccessor": { "deep": [1, 2, 3] } }));
        let tracker = track(input.clone());
        assert!(tracker.value().same(&input));
    }

    #[test]
    fn copies_assigned_and_inserted_values_immediately() {
        let tracker = track(j(json!({ "rows": [] })));
        let assigned = j(json!({ "nested": { "value": 1 } }));
        let mut change = tracker.begin_change();
        change
            .state()
            .unwrap()
            .at("rows")
            .unwrap()
            .push([assigned.clone()])
            .unwrap();
        // `assigned.nested.value = 9` cannot be written: the draft keeps the value it was given.
        let row = change
            .state()
            .unwrap()
            .at("rows")
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap();
        assert_eq!(row["nested"]["value"], j(json!(1)));
        let prepared = change.prepare().unwrap();
        assert_eq!(prepared.value()["rows"][0]["nested"]["value"], j(json!(1)));
        let replica = apply(Json::from(prepared.base().to_value()), prepared.ops()).unwrap();
        assert_eq!(replica, *prepared.value());
    }
}
