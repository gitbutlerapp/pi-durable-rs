//! Port of packages/chord/test/delta-pending.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Rust strings hold no lone surrogates: the fuzzer's texts leave out `"\ud83d"` and `"\ude00"`, and the case that
//!   keeps split surrogates appends the code point whole.
//! - `Object.freeze` on received batches: a received batch is an `Arc<[Op]>`, which the queue cannot write into. The
//!   check that its JSON text is unchanged after folding stays.
//! - Sorting by `JSON.stringify(a).localeCompare(JSON.stringify(b))` compares the JSON texts by code point.
//! - The garbage collection case checks `Arc` strong counts through weak references. The op that a later set folds
//!   over sets a string instead of the number 1, so it owns an `Arc` whose release the test can see.

// Tests for Delta's pending queue: folding is invisible to a replica, the cap, ownership of received ops, cost, GC.

use std::sync::Arc;

use chord::delta::pending::MAX_PENDING_OPS;
use chord::delta::{
    Draft, Json, JsonObject, Op, PendingOps, PendingTake, Prepared, Seg, append_text,
    apply_immutable, assert_valid_op, decoder, diff_revisions, encoder, track,
};

/// A seeded generator, so a failing sequence reproduces from its seed.
struct Random {
    state: u32,
}

// Surrogate halves and separators: an append may split a code point, and paths hold any string. Rust strings have no
// lone surrogates, so `"\ud83d"` and `"\ude00"` are left out.
const TEXTS: [&str; 11] = [
    "a",
    "bc",
    " tok",
    "é",
    "😀",
    "\u{2028}",
    "日本語",
    "\"q\"",
    "\\",
    "",
    "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
];

const KEYS: [&str; 9] = ["a", "b", "0", "1", "01", "a.b", "x y", "text", "list"];

fn random(seed: u32) -> Random {
    Random { state: seed }
}

impl Random {
    fn next(&mut self) -> f64 {
        self.state = self.state.wrapping_mul(1664525).wrapping_add(1013904223);
        f64::from(self.state) / 4294967296.0
    }

    fn int(&mut self, max: usize) -> usize {
        (self.next() * max as f64).floor() as usize
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.int(items.len())].clone()
    }

    fn text(&mut self) -> String {
        self.pick(&TEXTS).to_owned()
    }

    fn primitive(&mut self) -> Json {
        match self.int(4) {
            0 => Json::from(self.int(100)),
            1 => Json::from(self.text()),
            2 => Json::from(self.next() < 0.5),
            _ => Json::Null,
        }
    }

    fn value(&mut self, depth: usize) -> Json {
        let roll = self.next();
        if depth > 2 || roll < 0.4 {
            return self.primitive();
        }
        if roll < 0.7 {
            let length = self.int(4);
            return Json::array((0..length).map(|_| self.value(depth + 1)).collect());
        }
        let mut object = JsonObject::new();
        let mut count = self.int(4) as isize;
        while count >= 0 {
            let key = self.pick(&KEYS);
            let value = self.value(depth + 1);
            object.insert(key.to_owned(), value);
            count -= 1;
        }
        Json::object(object)
    }

    fn root(&mut self) -> Json {
        let mut object = JsonObject::new();
        let mut count = self.int(4) as isize + 1;
        while count >= 0 {
            let key = self.pick(&KEYS);
            let value = self.value(0);
            object.insert(key.to_owned(), value);
            count -= 1;
        }
        Json::object(object)
    }
}

/// Every (parent, key) slot under `node`, parents first, as the path of the parent and the key.
fn slots(node: &Json, at: &mut Vec<Seg>, out: &mut Vec<(Vec<Seg>, Seg)>) {
    let keys: Vec<Seg> = match node {
        Json::Array(items) => (0..items.len()).map(Seg::Index).collect(),
        Json::Object(members) => members.keys().map(|key| Seg::from(key.as_str())).collect(),
        _ => return,
    };
    for key in keys {
        out.push((at.clone(), key.clone()));
        let child = node.get(key.clone()).expect("a slot's value").clone();
        at.push(key);
        slots(&child, at, out);
        at.pop();
    }
}

fn joined(parent: &[Seg], key: &Seg) -> Vec<Seg> {
    let mut path = parent.to_vec();
    path.push(key.clone());
    path
}

/// An edit of an array, as the array mutators make it.
enum ArrayEdit {
    Push(Json),
    Splice(usize, usize, Vec<Json>),
    Reverse,
    Sort,
    Clear,
    Shift,
}

/// What the mutators write into: a change's draft, or a plain value. `append` is upstream's `Append` parameter:
/// `appendText()` on a draft, string concatenation on a value.
trait Target {
    fn value(&self) -> Json;
    fn set(&mut self, path: &[Seg], value: Json);
    fn delete(&mut self, path: &[Seg]);
    fn append(&mut self, parent: &[Seg], key: &str, text: &str);
    fn edit_array(&mut self, path: &[Seg], edit: ArrayEdit);
}

fn sorted(items: &[Json]) -> Vec<Json> {
    let mut items = items.to_vec();
    items.sort_by_key(|item| pi_js::stringify(&item.to_value()));
    items
}

/// Appends through `appendText()`, which a draft records without comparing strings.
struct DraftTarget(Draft);

impl DraftTarget {
    fn at(&self, path: &[Seg]) -> Draft {
        path.iter().fold(self.0.clone(), |draft, seg| {
            draft.at(seg.clone()).expect("a container")
        })
    }
}

impl Target for DraftTarget {
    fn value(&self) -> Json {
        self.0.value().unwrap()
    }

    fn set(&mut self, path: &[Seg], value: Json) {
        let (key, parent) = path.split_last().expect("a non-empty path");
        self.at(parent).set(key.clone(), value).unwrap();
    }

    fn delete(&mut self, path: &[Seg]) {
        let (key, parent) = path.split_last().expect("a non-empty path");
        self.at(parent).delete(key.clone()).unwrap();
    }

    fn append(&mut self, parent: &[Seg], key: &str, text: &str) {
        append_text(&self.at(parent), key, text).unwrap();
    }

    fn edit_array(&mut self, path: &[Seg], edit: ArrayEdit) {
        let draft = self.at(path);
        match edit {
            ArrayEdit::Push(value) => {
                draft.push([value]).unwrap();
            }
            ArrayEdit::Splice(start, remove, items) => {
                draft.splice(start, remove, items).unwrap();
            }
            ArrayEdit::Reverse => draft.reverse().unwrap(),
            ArrayEdit::Sort => {
                let Json::Array(items) = draft.value().unwrap() else {
                    panic!("an array");
                };
                draft.splice(0, items.len(), sorted(&items)).unwrap();
            }
            ArrayEdit::Clear => draft.set_len(0).unwrap(),
            ArrayEdit::Shift => {
                draft.shift().unwrap();
            }
        }
    }
}

struct ValueTarget(Json);

fn node_mut<'a>(node: &'a mut Json, path: &[Seg]) -> &'a mut Json {
    path.iter().fold(node, |node, seg| match (node, seg) {
        (Json::Array(items), Seg::Index(index)) => &mut Arc::make_mut(items)[*index],
        (Json::Object(members), seg) => Arc::make_mut(members)
            .get_mut(seg.key().as_ref())
            .expect("a member"),
        _ => panic!("no container at the path"),
    })
}

impl Target for ValueTarget {
    fn value(&self) -> Json {
        self.0.clone()
    }

    fn set(&mut self, path: &[Seg], value: Json) {
        let (key, parent) = path.split_last().expect("a non-empty path");
        match (node_mut(&mut self.0, parent), key) {
            (Json::Array(items), Seg::Index(index)) => Arc::make_mut(items)[*index] = value,
            (Json::Object(members), key) => {
                Arc::make_mut(members).insert(key.key().into_owned(), value);
            }
            _ => panic!("no container at the path"),
        }
    }

    fn delete(&mut self, path: &[Seg]) {
        let (key, parent) = path.split_last().expect("a non-empty path");
        let Json::Object(members) = node_mut(&mut self.0, parent) else {
            panic!("an object");
        };
        Arc::make_mut(members).shift_remove(key.key().as_ref());
    }

    fn append(&mut self, parent: &[Seg], key: &str, text: &str) {
        let node = node_mut(&mut self.0, &joined(parent, &Seg::from(key)));
        let current = node.as_str().expect("a string").to_owned();
        *node = Json::from(format!("{current}{text}"));
    }

    fn edit_array(&mut self, path: &[Seg], edit: ArrayEdit) {
        let Json::Array(items) = node_mut(&mut self.0, path) else {
            panic!("an array");
        };
        let items = Arc::make_mut(items);
        match edit {
            ArrayEdit::Push(value) => items.push(value),
            ArrayEdit::Splice(start, remove, inserted) => {
                let start = start.min(items.len());
                let end = (start + remove).min(items.len());
                items.splice(start..end, inserted);
            }
            ArrayEdit::Reverse => items.reverse(),
            ArrayEdit::Sort => *items = sorted(items),
            ArrayEdit::Clear => items.clear(),
            ArrayEdit::Shift => {
                if !items.is_empty() {
                    items.remove(0);
                }
            }
        }
    }
}

/// One random edit anywhere in `draft`: string appends and trims, array splices and reorders, object edits.
fn mutate_anywhere(draft: &mut dyn Target, rnd: &mut Random) {
    let mut all = Vec::new();
    slots(&draft.value(), &mut Vec::new(), &mut all);
    if all.is_empty() {
        let key = rnd.pick(&["a", "b"]);
        let value = rnd.value(0);
        draft.set(&[Seg::from(key)], value);
        return;
    }
    let (parent, key) = rnd.pick(&all);
    let path = joined(&parent, &key);
    let current = draft
        .value()
        .at_path(&path)
        .expect("a slot's value")
        .clone();
    let parent_is_array = matches!(key, Seg::Index(_));
    let roll = rnd.next();
    match &current {
        Json::String(current) => {
            if roll < 0.3 && !parent_is_array {
                let text = rnd.text();
                draft.append(&parent, &key.key(), &text);
            } else if roll < 0.6 {
                let text = rnd.text();
                draft.set(&path, Json::from(format!("{current}{text}")));
            } else if roll < 0.8 {
                let start = pi_js::utf16_len(current).min(rnd.int(3));
                draft.set(
                    &path,
                    Json::from(pi_js::utf16_slice(current, start as isize, None)),
                );
            } else {
                let value = rnd.primitive();
                draft.set(&path, value);
            }
        }
        Json::Array(items) => {
            let length = items.len();
            if roll < 0.3 {
                let value = rnd.value(0);
                draft.edit_array(&path, ArrayEdit::Push(value));
            } else if roll < 0.5 {
                let start = rnd.int(length + 1);
                let remove = rnd.int(2);
                let items = if rnd.next() < 0.5 {
                    vec![rnd.value(0)]
                } else {
                    vec![]
                };
                draft.edit_array(&path, ArrayEdit::Splice(start, remove, items));
            } else if roll < 0.65 && length > 0 {
                let index = rnd.int(length);
                let value = rnd.value(0);
                draft.set(&joined(&path, &Seg::Index(index)), value);
            } else if roll < 0.75 && length > 1 {
                draft.edit_array(&path, ArrayEdit::Reverse);
            } else if roll < 0.85 && length > 1 {
                draft.edit_array(&path, ArrayEdit::Sort);
            } else if roll < 0.95 {
                let value = rnd.value(0);
                draft.set(&path, value);
            } else {
                draft.edit_array(&path, ArrayEdit::Clear);
            }
        }
        Json::Object(members) => {
            let keys: Vec<String> = members.keys().cloned().collect();
            if roll < 0.4 {
                let key = rnd.pick(&["a", "b", "1", "x y"]);
                let value = rnd.value(0);
                draft.set(&joined(&path, &Seg::from(key)), value);
            } else if roll < 0.6 && !keys.is_empty() {
                let key = rnd.pick(&keys);
                draft.delete(&joined(&path, &Seg::from(key)));
            } else {
                let value = rnd.value(0);
                draft.set(&path, value);
            }
        }
        _ => {
            let value = if rnd.next() < 0.7 {
                rnd.primitive()
            } else {
                rnd.value(0)
            };
            draft.set(&path, value);
        }
    }
}

fn list_element(x: &str) -> Json {
    Json::from(serde_json::json!({ "x": x, "n": 0 }))
}

/// Leaf edits of a list of elements interleaved with splices, pushes and reorders of the list.
fn mutate_list(draft: &mut dyn Target, rnd: &mut Random) {
    let list_path = [Seg::from("list")];
    let Some(Json::Array(list)) = draft.value().get("list").cloned() else {
        draft.set(
            &list_path,
            Json::array(vec![list_element(""), list_element(""), list_element("")]),
        );
        return;
    };
    let length = list.len();
    let roll = rnd.next();
    if roll < 0.45 && length > 0 {
        let index = rnd.int(length);
        let element_path = joined(&list_path, &Seg::Index(index));
        if let Json::Object(element) = &list[index] {
            if rnd.next() < 0.3 {
                let text = rnd.text();
                draft.append(&element_path, "x", &text);
            } else if rnd.next() < 0.5 {
                let x = element["x"].as_str().expect("a string").to_owned();
                let text = rnd.text();
                draft.set(
                    &joined(&element_path, &Seg::from("x")),
                    Json::from(format!("{x}{text}")),
                );
            } else {
                let n = rnd.int(9);
                draft.set(&joined(&element_path, &Seg::from("n")), Json::from(n));
            }
        } else {
            let index = rnd.int(length);
            draft.set(&joined(&list_path, &Seg::Index(index)), list_element(""));
        }
    } else if roll < 0.6 {
        let start = rnd.int(length + 1);
        let remove = rnd.int(2);
        let items = if rnd.next() < 0.6 {
            vec![list_element(&rnd.text())]
        } else {
            vec![]
        };
        draft.edit_array(&list_path, ArrayEdit::Splice(start, remove, items));
    } else if roll < 0.7 {
        draft.edit_array(&list_path, ArrayEdit::Push(list_element("")));
    } else if roll < 0.8 && length > 1 {
        draft.edit_array(&list_path, ArrayEdit::Reverse);
    } else if roll < 0.9 && length > 0 {
        let index = rnd.int(length);
        let value = rnd.primitive();
        draft.set(&joined(&list_path, &Seg::Index(index)), value);
    } else if length > 0 {
        let start = rnd.int(length);
        draft.edit_array(&list_path, ArrayEdit::Splice(start, 1, vec![]));
    }
}

/// Edits of a root array: pushes, splices, reorders, element sets and shifts.
fn mutate_root_array(draft: &mut dyn Target, rnd: &mut Random) {
    let length = draft.value().as_array().expect("an array").len();
    match rnd.int(7) {
        0 => {
            let value = rnd.value(0);
            draft.edit_array(&[], ArrayEdit::Push(value));
        }
        1 => {
            let start = rnd.int(length + 1);
            let remove = rnd.int(4);
            let value = rnd.value(0);
            draft.edit_array(&[], ArrayEdit::Splice(start, remove, vec![value]));
        }
        2 => draft.edit_array(&[], ArrayEdit::Reverse),
        3 => draft.edit_array(&[], ArrayEdit::Sort),
        4 => {
            if length > 0 {
                let index = rnd.int(length);
                let value = rnd.value(0);
                draft.set(&[Seg::Index(index)], value);
            }
        }
        5 => draft.edit_array(&[], ArrayEdit::Shift),
        _ => {
            let start = rnd.int(length + 1);
            let remove = rnd.int(4);
            draft.edit_array(&[], ArrayEdit::Splice(start, remove, vec![]));
        }
    }
}

/// One commit of a sequence: its op batch and the value after it.
struct Commit {
    ops: Arc<[Op]>,
    value: Json,
}

/// One sequence of commits from a value: the commits' op batches and the value after each.
struct Sequence {
    initial: Json,
    commits: Vec<Commit>,
}

fn tracked_sequence(
    initial: Json,
    commits: usize,
    rnd: &mut Random,
    mutate: fn(&mut dyn Target, &mut Random),
    replace: &dyn Fn(&mut Random) -> Json,
) -> Sequence {
    let tracker = track(initial.clone());
    let mut out = Vec::new();
    for _index in 0..commits {
        let prepared: Prepared = if rnd.next() < 0.03 {
            tracker.prepare_replace(replace(rnd)).unwrap()
        } else {
            let mut change = tracker.begin_change();
            let mut draft = DraftTarget(change.state().unwrap());
            let mut edits = 1 + rnd.int(4);
            while edits > 0 {
                mutate(&mut draft, rnd);
                edits -= 1;
            }
            change.prepare().unwrap()
        };
        tracker.adopt(&prepared).unwrap();
        out.push(Commit {
            ops: Arc::from(prepared.ops()),
            value: tracker.value(),
        });
    }
    Sequence {
        initial,
        commits: out,
    }
}

/// Diffs between values, each an edit of the previous one or a new value.
fn diff_sequence(rnd: &mut Random, commits: usize) -> Sequence {
    let initial = rnd.value(0);
    let mut out = Vec::new();
    let mut value = initial.clone();
    for _index in 0..commits {
        let mut members = JsonObject::new();
        members.insert("value".to_owned(), value.clone());
        let mut edited = ValueTarget(Json::object(members));
        let mut edits = 1 + rnd.int(3);
        while edits > 0 {
            mutate_anywhere(&mut edited, rnd);
            edits -= 1;
        }
        let next = if rnd.next() < 0.2 {
            rnd.value(0)
        } else {
            edited.0["value"].clone()
        };
        out.push(Commit {
            ops: Arc::from(diff_revisions(&value, &next)),
            value: next.clone(),
        });
        value = next;
    }
    Sequence {
        initial,
        commits: out,
    }
}

fn ops_text(batches: &[&[Op]]) -> String {
    let value = serde_json::Value::Array(
        batches
            .iter()
            .map(|ops| {
                serde_json::Value::Array(ops.iter().map(|op| op.to_json().to_value()).collect())
            })
            .collect(),
    );
    pi_js::stringify(&value)
}

/// `decode.decode(JSON.parse(JSON.stringify(encode.encode(ops))))`.
fn round_trip(
    encode: &mut chord::delta::Encoder,
    decode: &mut chord::delta::Decoder,
    ops: &[Op],
) -> Vec<Op> {
    let text = pi_js::to_string(&encode.encode(ops)).unwrap();
    let wire = Json::from(serde_json::from_str::<serde_json::Value>(&text).unwrap());
    decode.decode(wire.as_array().expect("an array")).unwrap()
}

/// Feed the sequence through one queue, taking at random points as a slow consumer would, and replay what was taken
/// on a replica, once as ops and once through Delta's encoder and decoder. Both must reach the final value; the received
/// ops must be untouched.
fn check_sequence(sequence: &Sequence, rnd: &mut Random) -> (usize, usize) {
    // A received batch is an `Arc<[Op]>` the queue cannot write into; its text is checked below all the same.
    let batches: Vec<&[Op]> = sequence
        .commits
        .iter()
        .map(|commit| &commit.ops[..])
        .collect();
    let received = ops_text(&batches);
    let mut queue = PendingOps::new();
    let mut taken: Vec<(PendingTake, Json)> = Vec::new();
    for (index, commit) in sequence.commits.iter().enumerate() {
        queue.push(&commit.ops);
        if rnd.next() < 0.1 || index == sequence.commits.len() - 1 {
            taken.push((queue.take(), commit.value.clone()));
        }
    }
    let last = sequence.commits.last();
    let fin = last.map_or(&sequence.initial, |commit| &commit.value);
    let mut replica = sequence.initial.clone();
    let mut encode = encoder();
    let mut decode = decoder();
    let mut decoded = apply_immutable(
        &Json::Null,
        &round_trip(&mut encode, &mut decode, &[Op::Replace(replica.clone())]),
    )
    .unwrap();
    let mut folded = 0;
    for (batch, value) in &taken {
        let ops: Vec<Op> = match batch {
            PendingTake::Ops(ops) => ops.to_vec(),
            PendingTake::Replace => vec![Op::Replace(value.clone())],
        };
        folded += ops.len();
        replica = apply_immutable(&replica, &ops).unwrap();
        decoded = apply_immutable(&decoded, &round_trip(&mut encode, &mut decode, &ops)).unwrap();
    }
    assert_eq!(&replica, fin);
    assert_eq!(&decoded, fin);
    assert_eq!(ops_text(&batches), received);
    (
        sequence.commits.iter().map(|commit| commit.ops.len()).sum(),
        folded,
    )
}

mod pendingops_folding {
    use super::*;

    #[test]
    fn is_invisible_to_a_replica_tracker_edits_anywhere_appendtext_splices_and_reorders() {
        let mut rnd = random(1);
        let mut ops = 0;
        let mut folded = 0;
        for _run in 0..800 {
            let initial = rnd.root();
            let commits = 1 + rnd.int(30);
            let sequence = tracked_sequence(initial, commits, &mut rnd, mutate_anywhere, &|rnd| {
                rnd.root()
            });
            let result = check_sequence(&sequence, &mut rnd);
            ops += result.0;
            folded += result.1;
        }
        // The sequences fold: a fuzzer whose ops never merge proves nothing.
        assert!((folded as f64) < ops as f64 * 0.9, "{folded} of {ops}");
    }

    #[test]
    fn is_invisible_to_a_replica_leaf_edits_of_list_elements_between_splices_and_reorders_of_the_list()
     {
        let mut rnd = random(2);
        let mut ops = 0;
        let mut folded = 0;
        for _run in 0..800 {
            let initial = Json::from(serde_json::json!({
                "list": [
                    { "x": "a", "n": 0 },
                    { "x": "b", "n": 1 },
                ],
            }));
            let commits = 5 + rnd.int(40);
            let sequence = tracked_sequence(initial, commits, &mut rnd, mutate_list, &|_| {
                Json::from(serde_json::json!({ "list": [] }))
            });
            let result = check_sequence(&sequence, &mut rnd);
            ops += result.0;
            folded += result.1;
        }
        assert!((folded as f64) < ops as f64 * 0.9, "{folded} of {ops}");
    }

    #[test]
    fn is_invisible_to_a_replica_a_root_array() {
        let mut rnd = random(3);
        for _run in 0..300 {
            let length = rnd.int(6);
            let initial = Json::array((0..length).map(|_| rnd.value(0)).collect());
            let replace = |rnd: &mut Random| {
                let length = rnd.int(6);
                Json::array((0..length).map(|_| rnd.value(0)).collect())
            };
            let sequence = tracked_sequence(initial, 40, &mut rnd, mutate_root_array, &replace);
            check_sequence(&sequence, &mut rnd);
        }
    }

    #[test]
    fn is_invisible_to_a_replica_diffrevisions_between_arbitrary_values() {
        let mut rnd = random(4);
        for _run in 0..500 {
            let sequence = diff_sequence(&mut rnd, 30);
            check_sequence(&sequence, &mut rnd);
        }
    }
}

/// The ops of a JSON array of op tuples.
fn ops(value: serde_json::Value) -> Vec<Op> {
    value
        .as_array()
        .expect("an array of ops")
        .iter()
        .map(|op| assert_valid_op(&Json::from(op.clone())).unwrap())
        .collect()
}

fn batch(value: serde_json::Value) -> Arc<[Op]> {
    Arc::from(ops(value))
}

/// Push each op as its own batch, take, and check the replay; returns the folded ops.
fn fold_one_by_one(initial: serde_json::Value, ops: &[Op]) -> Vec<Op> {
    let initial = Json::from(initial);
    let mut queue = PendingOps::new();
    for op in ops {
        queue.push(&Arc::from(vec![op.clone()]));
    }
    let PendingTake::Ops(batch) = queue.take() else {
        panic!("unexpected overflow");
    };
    let expected = apply_immutable(&initial, ops).unwrap();
    assert_eq!(apply_immutable(&initial, &batch).unwrap(), expected);
    let mut encode = encoder();
    let mut decode = decoder();
    let base = apply_immutable(
        &Json::Null,
        &round_trip(&mut encode, &mut decode, &[Op::Replace(initial.clone())]),
    )
    .unwrap();
    assert_eq!(
        apply_immutable(&base, &round_trip(&mut encode, &mut decode, &batch)).unwrap(),
        expected
    );
    batch.to_vec()
}

mod pendingops_adversarial_sequences {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_leaf_set_in_an_array_element_a_splice_before_it_the_same_path_set_again() {
        let sets = ops(json!([
            ["s", ["arr", 2, "x"], 1],
            ["p", ["arr"], 0, 0, [{ "x": 9 }]],
            ["s", ["arr", 2, "x"], 2],
        ]));
        assert_eq!(
            fold_one_by_one(
                json!({ "arr": [{ "x": 0 }, { "x": 0 }, { "x": 0 }] }),
                &sets
            ),
            sets
        );
        let appends = ops(json!([
            ["a", ["arr", 0, "x"], "1"],
            ["p", ["arr"], 0, 0, [{ "x": "new" }]],
            ["a", ["arr", 0, "x"], "2"],
        ]));
        assert_eq!(
            fold_one_by_one(json!({ "arr": [{ "x": "a" }, { "x": "b" }] }), &appends),
            appends
        );
    }

    #[test]
    fn t_then_a_and_appends_around_a_trim() {
        assert_eq!(
            fold_one_by_one(
                json!({ "s": "hello" }),
                &ops(json!([["t", ["s"], 2], ["a", ["s"], "!"],]))
            )
            .len(),
            2
        );
        assert_eq!(
            fold_one_by_one(
                json!({ "s": "hello" }),
                &ops(json!([
                    ["a", ["s"], "AB"],
                    ["t", ["s"], 3],
                    ["a", ["s"], "C"],
                ]))
            )
            .len(),
            3
        );
    }

    #[test]
    fn an_object_s_at_a_parent_then_leaf_sets_below_it() {
        assert_eq!(
            fold_one_by_one(
                json!({ "o": { "a": 1 } }),
                &ops(json!([
                    ["s", ["o", "a"], 2],
                    ["s", ["o"], { "a": 5, "b": 6 }],
                    ["s", ["o", "a"], 7],
                ]))
            )
            .len(),
            3
        );
        assert_eq!(
            fold_one_by_one(
                json!({ "x": { "s": "a" } }),
                &ops(json!([
                    ["s", ["x"], { "s": "b" }],
                    ["a", ["x", "s"], "c"],
                    ["s", ["x", "s"], "d"],
                ]))
            ),
            ops(json!([
                ["s", ["x"], { "s": "b" }],
                ["s", ["x", "s"], "d"],
            ]))
        );
    }

    #[test]
    fn an_ancestor_primitive_s_between_leaf_ops_below_it() {
        assert_eq!(
            fold_one_by_one(
                json!({ "o": { "a": "x", "b": "y" } }),
                &ops(json!([
                    ["a", ["o", "a"], "1"],
                    ["s", ["o", "b"], "q"],
                    ["s", ["o"], "flat"],
                    ["a", ["o"], "!"],
                ]))
            ),
            ops(json!([
                ["a", ["o", "a"], "1"],
                ["s", ["o", "b"], "q"],
                ["s", ["o"], "flat!"],
            ]))
        );
        assert_eq!(
            fold_one_by_one(
                json!({ "a": { "b": 0 } }),
                &ops(json!([
                    ["s", ["a", "b"], 1],
                    ["s", ["a"], null],
                    ["s", ["a"], "x"],
                ]))
            ),
            ops(json!([["s", ["a", "b"], 1], ["s", ["a"], "x"],]))
        );
    }

    #[test]
    fn deletes_moves_and_splices_shift_what_a_path_names() {
        assert_eq!(
            fold_one_by_one(
                json!({ "arr": ["a", "b", "c"] }),
                &ops(json!([
                    ["s", ["arr", 2], "C"],
                    ["d", ["arr", 0]],
                    ["s", ["arr", 1], "Z"],
                ]))
            )
            .len(),
            3
        );
        assert_eq!(
            fold_one_by_one(
                json!({ "arr": [1, 2, 3] }),
                &ops(json!([
                    ["s", ["arr", 0], 10],
                    ["m", ["arr"], [2, 1, 0]],
                    ["s", ["arr", 0], 20],
                ]))
            )
            .len(),
            3
        );
        assert_eq!(
            fold_one_by_one(
                json!({ "arr": [{ "x": 0 }] }),
                &ops(json!([
                    ["s", ["arr", 0, "x"], 1],
                    ["p", ["arr"], 1, 0, [{ "x": 0 }]],
                    ["s", ["arr", 0, "x"], 2],
                    ["s", ["arr", 1, "x"], 3],
                ]))
            )
            .len(),
            4
        );
    }

    #[test]
    fn keys_of_one_parent_never_collide_a_b_and_a_b_1_on_an_object_and_on_an_array() {
        fold_one_by_one(
            json!({ "a": { "b": "x" }, "a.b": "z" }),
            &ops(json!([
                ["a", ["a", "b"], "1"],
                ["s", ["a.b"], "y"],
                ["a", ["a", "b"], "2"],
            ])),
        );
        fold_one_by_one(
            json!({ "o": { "1": "a" }, "arr": ["x", "y"] }),
            &ops(json!([
                ["s", ["o", "1"], "b"],
                ["s", ["arr", 1], "z"],
                ["s", ["o", "1"], "c"],
                ["s", ["arr", 1], "w"],
            ])),
        );
    }

    #[test]
    fn an_array_set_at_the_end_appends_and_a_later_set_of_that_index_folds_into_it() {
        assert_eq!(
            fold_one_by_one(
                json!({ "arr": [1] }),
                &ops(json!([
                    ["s", ["arr", 1], 2],
                    ["s", ["arr", 0], 9],
                    ["s", ["arr", 1], 3],
                ]))
            ),
            ops(json!([["s", ["arr", 1], 3], ["s", ["arr", 0], 9],]))
        );
    }

    #[test]
    fn r_drops_everything_before_it() {
        assert_eq!(
            fold_one_by_one(
                json!({ "a": 1 }),
                &ops(json!([
                    ["s", ["a"], 2],
                    ["r", { "b": "x" }],
                    ["a", ["b"], "y"],
                ]))
            ),
            ops(json!([
                ["r", { "b": "x" }],
                ["a", ["b"], "y"],
            ]))
        );
    }

    #[test]
    fn joins_appends_folds_appends_into_a_string_set_and_keeps_split_surrogates() {
        assert_eq!(
            fold_one_by_one(
                json!({ "s": "" }),
                &ops(json!([
                    ["s", ["s"], "ab"],
                    ["a", ["s"], "c"],
                    ["s", ["t"], 1],
                    ["a", ["s"], "d"],
                ]))
            ),
            ops(json!([["s", ["s"], "abcd"], ["s", ["t"], 1],]))
        );
        // Upstream appends "\ud83d" and "\ude00" as two ops; a Rust string holds no lone surrogate, so the code point
        // is appended whole.
        assert_eq!(
            fold_one_by_one(
                json!({ "s": "" }),
                &ops(json!([
                    ["a", ["s"], "😀"],
                    ["s", ["n"], 1],
                    ["a", ["s"], "é"],
                ]))
            ),
            ops(json!([["a", ["s"], "😀é"], ["s", ["n"], 1],]))
        );
    }

    #[test]
    fn interleaved_leaves_a_structural_op_then_the_same_leaves_again() {
        assert_eq!(
            fold_one_by_one(
                json!({ "a": "", "b": "", "list": [0] }),
                &ops(json!([
                    ["a", ["a"], "1"],
                    ["a", ["b"], "1"],
                    ["a", ["a"], "2"],
                    ["p", ["list"], 1, 0, [1]],
                    ["a", ["b"], "2"],
                    ["a", ["a"], "3"],
                ]))
            ),
            ops(json!([
                ["a", ["a"], "12"],
                ["a", ["b"], "1"],
                ["p", ["list"], 1, 0, [1]],
                ["a", ["b"], "2"],
                ["a", ["a"], "3"],
            ]))
        );
    }
}

/// `count` set ops on distinct paths.
fn distinct_sets(count: usize, from: usize) -> Arc<[Op]> {
    (0..count)
        .map(|index| {
            Op::Set(
                vec![Seg::from("k"), Seg::Index(from + index)],
                Json::from(index),
            )
        })
        .collect()
}

fn ops_len(take: &PendingTake) -> Option<usize> {
    match take {
        PendingTake::Ops(ops) => Some(ops.len()),
        PendingTake::Replace => None,
    }
}

fn is_batch(take: &PendingTake, batch: &Arc<[Op]>) -> bool {
    matches!(take, PendingTake::Ops(ops) if Arc::ptr_eq(ops, batch))
}

mod pendingops_cap {
    use serde_json::json;

    use super::*;

    // Upstream title: `keeps ${MAX_PENDING_OPS} pending ops and replaces past them`.
    #[test]
    fn keeps_max_pending_ops_10000_pending_ops_and_replaces_past_them() {
        let mut queue = PendingOps::new();
        queue.push(&Arc::from([]));
        queue.push(&distinct_sets(MAX_PENDING_OPS, 0));
        let exact = queue.take();
        assert_eq!(ops_len(&exact), Some(MAX_PENDING_OPS));

        queue.push(&distinct_sets(MAX_PENDING_OPS / 2, 0));
        queue.push(&distinct_sets(MAX_PENDING_OPS / 2, MAX_PENDING_OPS / 2));
        let full = queue.take();
        assert_eq!(ops_len(&full), Some(MAX_PENDING_OPS));

        queue.push(&distinct_sets(MAX_PENDING_OPS / 2, 0));
        queue.push(&distinct_sets(MAX_PENDING_OPS / 2 + 1, MAX_PENDING_OPS / 2));
        assert_eq!(queue.take(), PendingTake::Replace);
    }

    #[test]
    fn counts_ops_after_folding() {
        let mut queue = PendingOps::new();
        for _index in 0..3 * MAX_PENDING_OPS {
            queue.push(&batch(json!([["a", ["text"], "x"]])));
        }
        assert_eq!(
            queue.take(),
            PendingTake::Ops(batch(json!([[
                "a",
                ["text"],
                "x".repeat(3 * MAX_PENDING_OPS)
            ]])))
        );
    }

    #[test]
    fn accumulates_nothing_once_replaced_until_taken_or_a_batch_starting_with_r() {
        let mut queue = PendingOps::new();
        queue.push(&distinct_sets(1, 0));
        queue.push(&distinct_sets(MAX_PENDING_OPS + 1, 0));
        queue.push(&distinct_sets(3, 0));
        assert_eq!(queue.take(), PendingTake::Replace);
        assert_eq!(queue.take(), PendingTake::Ops(Arc::from([])));

        queue.push(&distinct_sets(1, 0));
        queue.push(&distinct_sets(MAX_PENDING_OPS + 1, 0));
        let fresh = batch(json!([["r", { "k": [0] }]]));
        queue.push(&fresh);
        let taken = queue.take();
        assert!(is_batch(&taken, &fresh));
        queue.push(&distinct_sets(1, 0));
        queue.push(&fresh);
        queue.push(&batch(json!([["s", ["n"], 1]])));
        assert_eq!(
            queue.take(),
            PendingTake::Ops(batch(json!([["r", { "k": [0] }], ["s", ["n"], 1]])))
        );
    }

    #[test]
    fn hands_one_batch_over_as_received_whatever_its_size() {
        let mut queue = PendingOps::new();
        let batch_ = distinct_sets(MAX_PENDING_OPS + 1, 0);
        queue.push(&batch_);
        let taken = queue.take();
        assert!(is_batch(&taken, &batch_));
        queue.push(&batch_);
        queue.push(&batch(json!([["s", ["n"], 1]])));
        assert_eq!(queue.take(), PendingTake::Replace);
    }
}

mod pendingops_ownership {
    use serde_json::json;

    use super::*;

    #[test]
    fn hands_over_a_received_batch_by_identity_and_never_mutates_batches_or_op_tuples() {
        let mut queue = PendingOps::new();
        let first = batch(json!([["a", ["s"], "1"]]));
        queue.push(&first);
        let alone = queue.take();
        assert!(is_batch(&alone, &first));

        let second = batch(json!([["a", ["s"], "2"]]));
        queue.push(&first);
        queue.push(&second);
        assert_eq!(
            queue.take(),
            PendingTake::Ops(batch(json!([["a", ["s"], "12"]])))
        );
        assert_eq!(&first[..], &ops(json!([["a", ["s"], "1"]]))[..]);
        assert_eq!(&second[..], &ops(json!([["a", ["s"], "2"]]))[..]);
    }
}

mod pendingops_size {
    use serde_json::json;

    use super::*;

    #[test]
    fn counts_pending_ops_after_folding_the_replacement_once_overflowed_and_nothing_once_taken() {
        let mut queue = PendingOps::new();
        assert_eq!(queue.size(), 0);
        queue.push(&Arc::from([]));
        assert_eq!(queue.size(), 0);
        queue.push(&batch(json!([["a", ["text"], "a"], ["s", ["n"], 1],])));
        assert_eq!(queue.size(), 2);
        queue.push(&batch(json!([
            ["a", ["text"], "b"],
            ["s", ["n"], 2],
            ["p", ["list"], 0, 0, [1]],
        ])));
        assert_eq!(queue.size(), 3);
        queue.take();
        assert_eq!(queue.size(), 0);

        queue.push(&distinct_sets(MAX_PENDING_OPS, 0));
        assert_eq!(queue.size(), MAX_PENDING_OPS);
        queue.push(&batch(json!([["s", ["n"], 1]])));
        assert_eq!(queue.size(), 1);
        assert_eq!(queue.take(), PendingTake::Replace);
        assert_eq!(queue.size(), 0);
    }
}

mod pendingops_cost {
    use serde_json::json;

    use super::*;

    // skip: computes one path key per leaf op once folding, none for one batch or structural ops: js-only: it counts JSON.stringify calls; Rust keys the leaf index by the path itself and computes no key text

    #[test]
    fn keeps_one_op_per_leaf_path_however_many_commits_write_it() {
        let mut queue = PendingOps::new();
        for index in 0..50_000 {
            queue.push(&batch(json!([
                ["a", ["entries", 0, "text"], "tok "],
                ["s", ["meta", "tokens"], index],
            ])));
        }
        let taken = queue.take();
        assert_eq!(
            taken,
            PendingTake::Ops(batch(json!([
                ["a", ["entries", 0, "text"], "tok ".repeat(50_000)],
                ["s", ["meta", "tokens"], 49_999],
            ])))
        );
    }
}

mod pendingops_references {
    use serde_json::json;

    use super::*;
    use crate::support::expect_collected;

    struct Pending {
        payload: std::sync::Weak<JsonObject>,
        replaced: std::sync::Weak<str>,
    }

    fn pending(queue: &mut PendingOps) -> Pending {
        let payload = Json::from(json!({ "big": "x".repeat(1000) }));
        // A string instead of upstream's 1, so the op owns an `Arc` to watch.
        let replaced = Op::Set(vec![Seg::from("n")], Json::from("1"));
        let (Json::Object(object), Op::Set(_, Json::String(text))) = (&payload, &replaced) else {
            unreachable!();
        };
        let weak = Pending {
            payload: Arc::downgrade(object),
            replaced: Arc::downgrade(text),
        };
        queue.push(&Arc::from(vec![replaced]));
        queue.push(&Arc::from(vec![
            Op::Set(vec![Seg::from("n")], Json::from(2.0)),
            Op::Set(vec![Seg::from("o")], payload),
        ]));
        weak
    }

    #[tokio::test]
    async fn releases_a_folded_over_op_and_the_index_and_everything_pending_once_taken() {
        let mut queue = PendingOps::new();
        let first = pending(&mut queue);
        // The set of `n` replaced the first one: only its newest op is held.
        expect_collected(&[&first.replaced]).await;
        assert!(first.payload.upgrade().is_some());
        queue.take();
        expect_collected(&[&first.payload]).await;

        // Taken while the folding state holds the index: nothing stays behind in the queue.
        let second = pending(&mut queue);
        queue.push(&batch(json!([["p", ["list"], 0, 0, [1]]])));
        queue.take();
        expect_collected(&[&second.payload]).await;
    }
}
