//! Object key order against TypeScript: sequences of tracker changes that write integer-like and string keys, run by
//! Rust and by upstream at the pin (`oracle/adapters/chord-key-order.mjs`). JavaScript lists array-index keys first,
//! ascending, then the other keys in insertion order; Chord's `JsonObject` keeps that order, so the keys a recipe
//! reads, the ops a change emits, its value, `diff_revisions` and the replayed ops come out in the same order.
//!
//! Both sides compare as JSON text in their own key order (`serde_json` with `preserve_order` on the Rust side,
//! `JSON.stringify` on the TypeScript side). `pi_js::stringify` would sort index keys first and hide a difference.

use chord::delta::{Json, Op, apply_immutable, diff_revisions, track};
use proptest::prelude::*;
use serde_json::{Value, json};

/// Keys that are array indices (`"0"`, `"2"`, `"10"`, `"4294967294"`) and keys that only look like numbers.
const KEYS: &[&str] = &[
    "0",
    "1",
    "2",
    "10",
    "4294967294",
    "4294967295",
    "01",
    "-1",
    "1.5",
    "a",
    "b",
    "label",
];

#[derive(Debug, Clone)]
struct Write {
    root: bool,
    key: &'static str,
    /// `None` deletes the key.
    value: Option<Value>,
}

fn key() -> impl Strategy<Value = &'static str> {
    prop::sample::select(KEYS)
}

/// A small object in the order its keys were generated, as a placement a recipe writes.
fn object() -> impl Strategy<Value = Value> {
    prop::collection::vec((key(), 0..100i64), 0..4).prop_map(|members| {
        let mut object = serde_json::Map::new();
        for (key, value) in members {
            object.insert(key.to_owned(), json!(value));
        }
        Value::Object(object)
    })
}

fn value() -> impl Strategy<Value = Value> {
    prop_oneof![3 => (0..100i64).prop_map(|value| json!(value)), 1 => object()]
}

fn write() -> impl Strategy<Value = Write> {
    (any::<bool>(), key(), prop::option::weighted(0.75, value()))
        .prop_map(|(root, key, value)| Write { root, key, value })
}

/// The tracked value: a root with some of the keys and an `object` member with some of the keys.
fn initial() -> impl Strategy<Value = Value> {
    (object(), object()).prop_map(|(root, nested)| {
        let mut root = root.as_object().cloned().unwrap_or_default();
        root.insert("object".to_owned(), nested);
        Value::Object(root)
    })
}

fn changes() -> impl Strategy<Value = Vec<Vec<Write>>> {
    prop::collection::vec(prop::collection::vec(write(), 1..6), 1..4)
}

fn ops_value(ops: &[Op]) -> Value {
    Value::Array(ops.iter().map(|op| op.to_json().to_value()).collect())
}

fn keys(value: &Json) -> Value {
    Value::Array(
        value
            .as_object()
            .expect("an object")
            .keys()
            .map(|key| json!(key))
            .collect(),
    )
}

/// What `trackWrites` in the adapter returns, computed by Rust.
fn rust_track_writes(initial: &Value, changes: &[Vec<Write>]) -> Value {
    let tracker = track(Json::from(initial.clone()));
    let mut results = Vec::new();
    for writes in changes {
        let base = tracker.value();
        let mut change = tracker.begin_change();
        let state = change.state().expect("an open change");
        let mut reads = Vec::new();
        for write in writes {
            let object = if write.root {
                state.clone()
            } else {
                state.at("object").expect("the object member")
            };
            match &write.value {
                Some(value) => object.set(write.key, Json::from(value.clone())),
                None => object.delete(write.key),
            }
            .expect("a valid write");
            reads.push(keys(&object.value().expect("an open change")));
        }
        let prepared = change.prepare().expect("the change prepares");
        let value = prepared.value().clone();
        let replayed = apply_immutable(&base, prepared.ops()).expect("the ops apply");
        results.push(json!({
            "reads": reads,
            "ops": ops_value(prepared.ops()),
            "value": value.to_value(),
            "diff": ops_value(&diff_revisions(&base, &value)),
            "replayed": replayed.to_value(),
        }));
        tracker.adopt(&prepared).expect("the change adopts");
    }
    json!({ "results": results, "value": tracker.value().to_value() })
}

fn upstream_track_writes(initial: &Value, changes: &[Vec<Write>]) -> Value {
    let changes: Vec<Vec<Value>> = changes
        .iter()
        .map(|writes| {
            writes
                .iter()
                .map(|write| {
                    let target = if write.root { "root" } else { "object" };
                    match &write.value {
                        Some(value) => json!([target, write.key, value]),
                        None => json!([target, write.key]),
                    }
                })
                .collect()
        })
        .collect();
    let text = pi_oracle::Oracle::shared()
        .call(
            "./adapters/chord-key-order.mjs",
            "trackWrites",
            &[
                json!(serde_json::to_string(initial).unwrap()),
                json!(serde_json::to_string(&changes).unwrap()),
            ],
        )
        .expect("the oracle runs trackWrites");
    serde_json::from_str(text.as_str().expect("JSON text")).expect("valid JSON")
}

fn check(initial: &Value, changes: &[Vec<Write>]) -> Result<(), TestCaseError> {
    let rust = serde_json::to_string(&rust_track_writes(initial, changes)).unwrap();
    let upstream = serde_json::to_string(&upstream_track_writes(initial, changes)).unwrap();
    prop_assert_eq!(rust, upstream);
    Ok(())
}

#[test]
fn integer_like_keys_after_deletion_and_re_addition() {
    let initial = json!({ "object": { "1": "one", "2": "two", "first": "a", "second": "b" } });
    let set = |key, value| Write {
        root: false,
        key,
        value: Some(value),
    };
    let delete = |key| Write {
        root: false,
        key,
        value: None,
    };
    let changes = vec![
        vec![
            delete("2"),
            set("2", json!("two")),
            delete("first"),
            set("first", json!("a")),
            set("3", json!("three")),
            set("0", json!("zero")),
        ],
        vec![
            set("label", json!({ "b": 1, "10": 2, "a": 3, "1": 4 })),
            delete("1"),
        ],
    ];
    check(&initial, &changes).unwrap();
}

proptest! {
    #[test]
    fn tracker_writes_order_keys_as_typescript(initial in initial(), changes in changes()) {
        check(&initial, &changes)?;
    }
}
