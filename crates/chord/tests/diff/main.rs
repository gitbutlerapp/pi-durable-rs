//! Differential tests against TypeScript at the pin through pi-oracle.
//!
//! Chord's delta code in Rust and in TypeScript gets the same generated JSON values and op lists, through
//! `oracle/adapters/chord-delta.mjs`, and the tests compare what each returns as `JSON.stringify` text: `apply`,
//! `applyImmutable` (per batch, as batches, and the trusted variant) with the containers the result shares with the
//! target, `PendingOps` folding, `diffRevisions` and the wire encoder and decoder. Errors compare by name and message.
//!
//! The generators keep to what both sides can hold. Paths that valid ops take put integer segments on objects as well
//! as on arrays (`["s", ["o", 1], v]`), so [`Seg::key`] runs in `apply`, `applyImmutable`, the pending queue and the
//! encoder; both sides key paths so that `1` and `"1"` differ (`JSON.stringify(path)` upstream, `Vec<Seg>` in Rust).
//! A trim never splits a surrogate pair, which would leave a lone surrogate that a Rust string cannot hold (PLAN.md,
//! section 3): `gen_op` cuts strings only between characters, and [`keep_pairs`] moves the cut of a raw op that turned
//! into a trim of a string it was not made for. A raw path segment or path id stays below 2^64 (see `delta`'s header).
//! Every random choice comes from a seed proptest generates, so a failing case prints its seeds and its inputs.
//!
//! `PROPTEST_CASES` sets the cases per property: 2000 by default, 100,000 in `scripts/deep-diff.sh`.
#![allow(dead_code)]

mod key_order;

use std::sync::Arc;

use chord::delta::{
    self, DeltaError, Json, JsonObject, Op, PendingOps, PendingTake, Seg,
    apply_immutable_trusted::apply_immutable_trusted,
};
use pi_oracle::Oracle;
use pretty_assertions::assert_eq;
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError};
use serde_json::{Value, json};

const ADAPTER: &str = "./adapters/chord-delta.mjs";

fn cases() -> u32 {
    std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(2000)
}

fn config() -> Config {
    Config {
        cases: cases(),
        failure_persistence: None,
        ..Config::default()
    }
}

/// Calls an export of the adapter with string arguments and returns its result in the wire form.
fn oracle(export: &str, args: &[&str]) -> Value {
    let args: Vec<Value> = args.iter().map(|arg| Value::from(*arg)).collect();
    Oracle::shared()
        .call(ADAPTER, export, &args)
        .unwrap_or_else(|error| panic!("oracle {export}: {error}"))
}

// ─── Random choices ──────────────────────────────────────────────────────────

/// splitmix64: every choice of a case comes from the seeds proptest generated for it.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `0..bound`; 0 when `bound` is 0.
    fn below(&mut self, bound: usize) -> usize {
        if bound == 0 {
            0
        } else {
            (self.next() % bound as u64) as usize
        }
    }

    /// True with `percent` percent probability.
    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

/// Object keys, array indices among them (JavaScript lists those first, as `JsonObject` does). The reserved ones make
/// ops fail with `UnsafePathError`.
const KEYS: [&str; 17] = [
    "0",
    "1",
    "10",
    "a",
    "b",
    "c",
    "text",
    "items",
    "x y",
    "é",
    "😀",
    "",
    "length",
    "a.b",
    "-1",
    "__proto__",
    "constructor",
];

const PIECES: [&str; 18] = [
    "a",
    "b",
    "hello",
    " world",
    "é",
    "😀",
    "\u{2028}",
    "\"",
    "\\",
    "\n",
    "\u{0}",
    "\u{7f}",
    "\u{fffe}",
    "ab",
    "abab",
    "</script>",
    "日本",
    "\t",
];

const NUMBERS: [f64; 16] = [
    0.0,
    -0.0,
    1.0,
    -1.0,
    42.0,
    0.1,
    -2.5,
    1e21,
    1e-7,
    123_456_789.123,
    9_007_199_254_740_993.0,
    1.7976931348623157e308,
    5e-324,
    0.000_001,
    1e300,
    100.0,
];

fn gen_key(rng: &mut Rng) -> String {
    // The reserved keys stay rare: an op through one fails at once.
    if rng.chance(4) {
        (*rng.pick(&KEYS[15..])).to_owned()
    } else {
        (*rng.pick(&KEYS[..15])).to_owned()
    }
}

/// Mostly short; one in five long enough for the diff's overlap search to probe and pick among candidates.
fn gen_string(rng: &mut Rng) -> String {
    let count = if rng.chance(20) {
        10 + rng.below(60)
    } else {
        rng.below(4)
    };
    (0..count).map(|_| *rng.pick(&PIECES)).collect()
}

fn gen_number(rng: &mut Rng) -> f64 {
    if rng.chance(30) {
        loop {
            let number = f64::from_bits(rng.next());
            if number.is_finite() {
                return number;
            }
        }
    }
    if rng.chance(30) {
        return rng.below(1000) as f64 - 500.0;
    }
    *rng.pick(&NUMBERS)
}

fn gen_value(rng: &mut Rng, depth: usize) -> Json {
    let kinds = if depth == 0 { 4 } else { 7 };
    match rng.below(kinds) {
        0 => Json::Null,
        1 => Json::Bool(rng.chance(50)),
        2 => Json::Number(gen_number(rng)),
        3 => Json::from(gen_string(rng)),
        4 | 5 => {
            let mut members = JsonObject::new();
            for _ in 0..rng.below(6) {
                let key = gen_key(rng);
                members.insert(key, gen_value(rng, depth - 1));
            }
            Json::object(members)
        }
        _ => Json::array(
            (0..rng.below(6))
                .map(|_| gen_value(rng, depth - 1))
                .collect(),
        ),
    }
}

/// A document: an object, or now and then an array, with members `depth` deep.
fn gen_root(rng: &mut Rng, depth: usize) -> Json {
    loop {
        let value = gen_value(rng, depth);
        if value.is_container() && (matches!(value, Json::Object(_)) || rng.chance(25)) {
            return value;
        }
    }
}

/// Every node of `value` with its path, root first, depth first.
fn nodes(value: &Json) -> Vec<(Vec<Seg>, Json)> {
    fn walk(value: &Json, path: &mut Vec<Seg>, out: &mut Vec<(Vec<Seg>, Json)>) {
        out.push((path.clone(), value.clone()));
        match value {
            Json::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    path.push(Seg::Index(index));
                    walk(item, path, out);
                    path.pop();
                }
            }
            Json::Object(members) => {
                for (key, member) in members.iter() {
                    path.push(Seg::Key(key.clone()));
                    walk(member, path, out);
                    path.pop();
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(value, &mut Vec::new(), &mut out);
    out
}

/// A random node whose value passes `filter`, or `None`. Now and then an object key that is a canonical integer
/// becomes an integer segment, which reaches the same member (`obj[1]` is `obj["1"]`).
fn pick_node(
    rng: &mut Rng,
    value: &Json,
    filter: impl Fn(&[Seg], &Json) -> bool,
) -> Option<(Vec<Seg>, Json)> {
    let matching: Vec<_> = nodes(value)
        .into_iter()
        .filter(|(path, node)| filter(path, node))
        .collect();
    if matching.is_empty() {
        return None;
    }
    let (path, node) = matching[rng.below(matching.len())].clone();
    let path = path
        .into_iter()
        .map(|seg| match seg {
            Seg::Key(key) if rng.chance(30) => match integer_key(&key) {
                Some(index) => Seg::Index(index),
                None => Seg::Key(key),
            },
            seg => seg,
        })
        .collect();
    Some((path, node))
}

/// The integer whose `String` is `key`, if there is one and it is a safe integer. A larger one would need the
/// shortest decimal of its double, which `INTEGER_SEGMENTS` covers.
fn integer_key(key: &str) -> Option<usize> {
    let index: usize = key.parse().ok()?;
    (index <= 9_007_199_254_740_991 && index.to_string() == key).then_some(index)
}

/// Integer segments for object members: array-index keys, the first integers that are not (2^32 - 1 and up), and one
/// past 2^53 whose key is the shortest decimal that reads back (`2 ** 60` is `"1152921504606847000"`).
const INTEGER_SEGMENTS: [usize; 8] = [
    0,
    1,
    2,
    10,
    4_294_967_294,
    4_294_967_295,
    10_000_000_000_000_000_000,
    1_152_921_504_606_846_976,
];

fn with(path: &[Seg], seg: Seg) -> Vec<Seg> {
    let mut path = path.to_vec();
    path.push(seg);
    path
}

/// A path to write a member at: an existing member or a new key of an object, either as a key or as an integer
/// segment, or an index up to one past the end of an array. `None` when the value holds no container.
fn member_path(rng: &mut Rng, value: &Json, existing_only: bool) -> Option<Vec<Seg>> {
    let (path, node) = pick_node(rng, value, |_, node| node.is_container())?;
    match &node {
        Json::Object(members) => {
            if members.is_empty() && existing_only {
                return None;
            }
            let seg = if !members.is_empty() && (existing_only || rng.chance(60)) {
                let key = members
                    .keys()
                    .nth(rng.below(members.len()))
                    .unwrap()
                    .clone();
                match integer_key(&key) {
                    Some(index) if rng.chance(30) => Seg::Index(index),
                    _ => Seg::Key(key),
                }
            } else if rng.chance(15) {
                Seg::Index(*rng.pick(&INTEGER_SEGMENTS))
            } else {
                Seg::Key(gen_key(rng))
            };
            Some(with(&path, seg))
        }
        Json::Array(items) => {
            let bound = if existing_only {
                items.len()
            } else {
                items.len() + 1
            };
            if bound == 0 {
                return None;
            }
            Some(with(&path, Seg::Index(rng.below(bound))))
        }
        _ => unreachable!("filtered to containers"),
    }
}

/// UTF-16 offsets of `text` that do not split a surrogate pair.
fn boundaries(text: &str) -> Vec<usize> {
    let mut out = vec![0];
    let mut offset = 0;
    for c in text.chars() {
        offset += c.len_utf16();
        out.push(offset);
    }
    out
}

fn gen_permutation(rng: &mut Rng, length: usize) -> Vec<usize> {
    let mut permutation: Vec<usize> = (0..length).collect();
    for index in (1..length).rev() {
        permutation.swap(index, rng.below(index + 1));
    }
    permutation
}

fn gen_items(rng: &mut Rng) -> Vec<Json> {
    (0..rng.below(4)).map(|_| gen_value(rng, 1)).collect()
}

/// Which ops [`gen_op`] makes.
#[derive(Clone, Copy, PartialEq)]
enum Ops {
    /// Mostly ops that apply; some fail on purpose: a path through a primitive or a missing member, a key into an
    /// array, an index past the end, a reserved segment, an empty path, an append or trim of something not a string, a
    /// permutation of the wrong length.
    Invalid,
    /// Ops that apply. A splice may remove past the end of its array, which `apply` clamps as `Array.splice` does.
    Valid,
    /// Ops that apply, with every count in range, as Delta's tracker makes them. `applyImmutableTrusted` takes only
    /// these: it writes past the end of an array for a splice that removes past it, where Rust clamps (see the header
    /// of `apply_immutable_trusted.rs`).
    Tracker,
}

/// One op on `value`, of the kind `ops` says.
fn gen_op(rng: &mut Rng, value: &Json, ops: Ops) -> Op {
    if ops == Ops::Invalid && rng.chance(4) {
        return gen_invalid_op(rng, value);
    }
    loop {
        let op = match rng.below(100) {
            0..=23 => member_path(rng, value, false).map(|path| Op::Set(path, gen_value(rng, 2))),
            24..=32 => member_path(rng, value, true).map(Op::Delete),
            33..=59 => {
                let string = pick_node(rng, value, |path, node| {
                    !path.is_empty() && matches!(node, Json::String(_))
                });
                match string {
                    Some((path, _)) => Some(Op::Append(path, gen_string(rng))),
                    // A new string member to append to next time.
                    None => member_path(rng, value, false)
                        .map(|path| Op::Set(path, Json::from(gen_string(rng)))),
                }
            }
            60..=67 => pick_node(rng, value, |path, node| {
                !path.is_empty() && matches!(node, Json::String(_))
            })
            .map(|(path, node)| {
                let text = node.as_str().unwrap_or_default().to_owned();
                let count = if ops != Ops::Tracker && rng.chance(10) {
                    pi_js::utf16_len(&text) + 1 + rng.below(3)
                } else {
                    *rng.pick(&boundaries(&text))
                };
                Op::Trim(path, count)
            }),
            68..=84 => pick_node(rng, value, |_, node| matches!(node, Json::Array(_))).map(
                |(path, node)| {
                    let length = node.as_array().map_or(0, Vec::len);
                    let index = rng.below(length + 1);
                    let slack = if ops == Ops::Tracker { 1 } else { 2 };
                    let remove = rng.below(length - index + slack);
                    Op::Splice(path, index, remove, gen_items(rng))
                },
            ),
            85..=96 => pick_node(rng, value, |_, node| matches!(node, Json::Array(_))).map(
                |(path, node)| {
                    let length = node.as_array().map_or(0, Vec::len);
                    Op::Permute(path, gen_permutation(rng, length))
                },
            ),
            _ => Some(Op::Replace(gen_value(rng, 3))),
        };
        if let Some(op) = op {
            return op;
        }
    }
}

fn gen_invalid_op(rng: &mut Rng, value: &Json) -> Op {
    let (path, node) = pick_node(rng, value, |_, _| true).expect("the root is a node");
    match rng.below(10) {
        // Through a primitive, or through a member that is not there.
        0 => {
            let path = if node.is_container() {
                with(&path, Seg::Key("missing".to_owned()))
            } else {
                path
            };
            Op::Set(with(&path, Seg::Key(gen_key(rng))), Json::Number(1.0))
        }
        // A key into an array.
        1 => Op::Set(with(&path, Seg::Key(gen_key(rng))), Json::Null),
        // An index past the end of an array, or of a member of an object.
        2 => {
            let length = node.as_array().map_or(0, Vec::len);
            let seg = Seg::Index(length + 1 + rng.below(3));
            match rng.below(3) {
                0 => Op::Set(with(&path, seg), Json::Bool(true)),
                1 => Op::Delete(with(&path, seg)),
                _ => Op::Append(with(&path, seg), "x".to_owned()),
            }
        }
        // A reserved segment.
        3 => Op::Set(
            with(
                &path,
                Seg::Key((*rng.pick(&["__proto__", "constructor", "prototype"])).to_owned()),
            ),
            Json::Bool(true),
        ),
        // An empty path where a member is needed.
        4 => match rng.below(4) {
            0 => Op::Set(Vec::new(), Json::Null),
            1 => Op::Delete(Vec::new()),
            2 => Op::Append(Vec::new(), "x".to_owned()),
            _ => Op::Trim(Vec::new(), 1),
        },
        // Append or trim something that is not a string.
        5 => {
            // Not a string: a trim of one would split a surrogate pair at the front.
            let path = match pick_node(rng, value, |path, node| {
                !path.is_empty() && !matches!(node, Json::String(_))
            }) {
                Some((path, _)) => path,
                None => vec![Seg::Key("a".to_owned())],
            };
            if rng.chance(50) {
                Op::Append(path, "x".to_owned())
            } else {
                Op::Trim(path, 1)
            }
        }
        // A splice or permutation of something not an array, or a permutation of the wrong length.
        6 => Op::Splice(path, 0, 1, vec![Json::Null]),
        7 => {
            let length = node.as_array().map_or(0, Vec::len);
            Op::Permute(path, gen_permutation(rng, length + 1))
        }
        // An index into an object on the way to the target.
        8 => Op::Set(
            with(&with(&path, Seg::Index(0)), Seg::Key("a".to_owned())),
            Json::Null,
        ),
        // A delete of a missing member is fine on an object and fails on an array.
        _ => Op::Delete(with(&path, Seg::Key("missing".to_owned()))),
    }
}

/// `count` ops, each made on the value the ones before it leave. Stops after an op that fails.
fn gen_ops(rng: &mut Rng, value: &Json, count: usize, ops_kind: Ops) -> (Vec<Op>, Json) {
    let mut current = value.clone();
    let mut ops = Vec::new();
    for _ in 0..count {
        let op = gen_op(rng, &current, ops_kind);
        ops.push(op.clone());
        match delta::apply(current.clone(), &[op]) {
            Ok(next) => current = next,
            Err(_) => break,
        }
    }
    (ops, current)
}

// ─── Text and comparison ─────────────────────────────────────────────────────

fn text(value: &Json) -> String {
    pi_js::stringify(&value.to_value())
}

fn ops_json(ops: &[Op]) -> Json {
    Json::array(ops.iter().map(Op::to_json).collect())
}

fn ops_text(ops: &[Op]) -> String {
    text(&ops_json(ops))
}

fn batches_text(batches: &[Vec<Op>]) -> String {
    text(&Json::array(
        batches.iter().map(|ops| ops_json(ops)).collect(),
    ))
}

fn error_json(error: &DeltaError) -> Value {
    let (name, message) = match error {
        DeltaError::Type(error) => ("TypeError", error.message.clone()),
        DeltaError::UnsafePath(error) => ("UnsafePathError", error.to_string()),
        DeltaError::Path(error) => ("PathError", error.to_string()),
    };
    json!({ "ok": false, "name": name, "message": message })
}

fn outcome(result: Result<Value, DeltaError>) -> Value {
    match result {
        Ok(Value::Object(mut fields)) => {
            fields.insert("ok".to_owned(), Value::Bool(true));
            Value::Object(fields)
        }
        Ok(other) => panic!("outcome takes an object, got {other}"),
        Err(error) => error_json(&error),
    }
}

/// Paths of the containers in `result` that are `target`'s container at that path, as the adapter's `sharedPaths`.
fn shared_paths(target: &Json, result: &Json) -> Value {
    fn walk(before: Option<&Json>, after: &Json, path: &mut Vec<Value>, out: &mut Vec<Value>) {
        if !after.is_container() {
            return;
        }
        if before.is_some_and(|before| before.same(after)) {
            out.push(Value::Array(path.clone()));
            return;
        }
        match (before, after) {
            (Some(Json::Array(before)), Json::Array(after)) => {
                for (index, item) in after.iter().enumerate() {
                    path.push(Value::from(index));
                    walk(before.get(index), item, path, out);
                    path.pop();
                }
            }
            (Some(Json::Object(before)), Json::Object(after)) => {
                for (key, member) in after.iter() {
                    path.push(Value::from(key.as_str()));
                    walk(before.get(key), member, path, out);
                    path.pop();
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(Some(target), result, &mut Vec::new(), &mut out);
    Value::Array(out)
}

fn check(
    name: &str,
    inputs: &[(&str, &str)],
    rust: &Value,
    typescript: &Value,
) -> Result<(), TestCaseError> {
    if rust == typescript {
        return Ok(());
    }
    let inputs: String = inputs
        .iter()
        .map(|(label, value)| format!("{label}: {value}\n"))
        .collect();
    Err(TestCaseError::fail(format!(
        "{name} differs\n{inputs}rust:       {}\ntypescript: {}",
        pi_js::stringify(rust),
        pi_js::stringify(typescript)
    )))
}

// ─── Properties ──────────────────────────────────────────────────────────────

fn seeds() -> impl Strategy<Value = (u64, Vec<u64>)> {
    (any::<u64>(), proptest::collection::vec(any::<u64>(), 0..12))
}

/// `apply` on one op list, ops that fail included.
fn apply_case(seed: u64, op_seeds: &[u64]) -> Result<(), TestCaseError> {
    let mut rng = Rng::new(seed);
    let target = if rng.chance(10) {
        gen_value(&mut rng, 3)
    } else {
        gen_root(&mut rng, 3)
    };
    let mut ops = Vec::new();
    let mut current = target.clone();
    for op_seed in op_seeds {
        let op = gen_op(&mut Rng::new(*op_seed), &current, Ops::Invalid);
        ops.push(op.clone());
        match delta::apply(current.clone(), &[op]) {
            Ok(next) => current = next,
            Err(_) => break,
        }
    }
    let rust =
        outcome(delta::apply(target.clone(), &ops).map(|value| json!({ "text": text(&value) })));
    let (target_text, ops_text) = (text(&target), ops_text(&ops));
    let typescript = oracle("apply", &[&target_text, &ops_text]);
    check(
        "apply",
        &[("target", &target_text), ("ops", &ops_text)],
        &rust,
        &typescript,
    )
}

/// `applyImmutable`, `applyImmutableBatches` and `applyImmutableTrusted` over batches: the result, the target left as
/// it was, and the containers the result shares with the target.
fn immutable_case(seed: u64, op_seeds: &[u64]) -> Result<(), TestCaseError> {
    let mut rng = Rng::new(seed);
    let target = if rng.chance(10) {
        gen_value(&mut rng, 3)
    } else {
        gen_root(&mut rng, 3)
    };
    let mode = *rng.pick(&["each", "batches", "trusted"]);
    let kind = if mode == "trusted" {
        Ops::Tracker
    } else {
        Ops::Invalid
    };
    let mut batches: Vec<Vec<Op>> = Vec::new();
    let mut current = target.clone();
    let mut failed = false;
    for op_seed in op_seeds {
        if batches.is_empty() || rng.chance(30) {
            batches.push(Vec::new());
        }
        let op = gen_op(&mut Rng::new(*op_seed), &current, kind);
        batches.last_mut().unwrap().push(op.clone());
        match delta::apply(current.clone(), &[op]) {
            Ok(next) => current = next,
            Err(_) => {
                failed = true;
                break;
            }
        }
    }
    // The trusted applier is for ops its own tracker made, which apply.
    if mode == "trusted" && failed {
        batches.last_mut().unwrap().pop();
    }
    let target_text = text(&target);
    let result = match mode {
        "batches" => delta::apply_immutable_batches(&target, &batches),
        "trusted" => batches.iter().try_fold(target.clone(), |value, ops| {
            apply_immutable_trusted(&value, ops).map_err(DeltaError::from)
        }),
        _ => batches.iter().try_fold(target.clone(), |value, ops| {
            delta::apply_immutable(&value, ops)
        }),
    };
    let rust = outcome(result.map(|value| {
        json!({
            "text": text(&value),
            "unchanged": text(&target) == target_text,
            "shared": shared_paths(&target, &value),
        })
    }));
    let batches_text = batches_text(&batches);
    let typescript = oracle("applyImmutable", &[&target_text, &batches_text, mode]);
    check(
        &format!("applyImmutable ({mode})"),
        &[("target", &target_text), ("batches", &batches_text)],
        &rust,
        &typescript,
    )
}

/// One `PendingOps` fed batches and takes; per step the size after a push or what a take hands over. The folded ops
/// must also replay to the value the batches replay to.
fn pending_case(seed: u64, op_seeds: &[u64]) -> Result<(), TestCaseError> {
    let mut rng = Rng::new(seed);
    let start = gen_root(&mut rng, 3);
    // A step: Some(batch) pushes, None takes.
    let mut steps: Vec<Option<Vec<Op>>> = Vec::new();
    let mut current = start.clone();
    for op_seed in op_seeds {
        let mut op_rng = Rng::new(*op_seed);
        if op_rng.chance(15) {
            steps.push(None);
        }
        let count = 1 + op_rng.below(4);
        let (ops, next) = gen_ops(&mut op_rng, &current, count, Ops::Valid);
        // Pending ops come from commits, which apply: drop a batch that fails.
        if delta::apply(current.clone(), &ops).is_err() {
            continue;
        }
        current = next;
        steps.push(Some(ops));
    }
    steps.push(None);

    let mut queue = PendingOps::new();
    let mut results = Vec::new();
    let mut replayed = Ok(start.clone());
    for step in &steps {
        match step {
            Some(ops) => {
                queue.push(&Arc::from(ops.clone()));
                results.push(Value::from(queue.size()));
            }
            None => match queue.take() {
                PendingTake::Replace => results.push(Value::from("replace")),
                PendingTake::Ops(ops) => {
                    replayed = replayed.and_then(|value| delta::apply(value, &ops));
                    results.push(Value::from(ops_text(&ops)));
                }
            },
        }
    }
    let steps_text = text(&Json::array(
        steps
            .iter()
            .map(|step| step.as_deref().map_or(Json::Null, ops_json))
            .collect(),
    ));
    let rust = json!({ "ok": true, "results": results, "unchanged": true });
    let typescript = oracle("pending", &[&steps_text]);
    check(
        "PendingOps",
        &[("start", &text(&start)), ("steps", &steps_text)],
        &rust,
        &typescript,
    )?;
    // Upstream's queue takes the tracker's ops, which name an object member by its key only. Steps that name one
    // member both as `1` and as `"1"` fold as two paths on both sides, and may replay out of order or not at all.
    if names_a_member_twice(&steps) {
        return Ok(());
    }
    match replayed {
        Ok(replayed) if text(&replayed) == text(&current) => Ok(()),
        Ok(replayed) => Err(TestCaseError::fail(format!(
            "folded ops replay to {} instead of {}\nstart: {}\nsteps: {steps_text}",
            text(&replayed),
            text(&current),
            text(&start)
        ))),
        Err(error) => Err(TestCaseError::fail(format!(
            "folded ops do not apply: {error}\nstart: {}\nsteps: {steps_text}",
            text(&start)
        ))),
    }
}

/// Whether two different paths of the ops in `steps` reach the same member, such as `["o", 1]` and `["o", "1"]`.
fn names_a_member_twice(steps: &[Option<Vec<Op>>]) -> bool {
    let mut seen: std::collections::HashMap<Vec<String>, &[Seg]> = std::collections::HashMap::new();
    steps.iter().flatten().flatten().any(|op| {
        let Some(path) = op.path() else {
            return false;
        };
        let keys = path.iter().map(|seg| seg.key().into_owned()).collect();
        *seen.entry(keys).or_insert(path) != path
    })
}

/// `diffRevisions(before, after)` with `after` from ops on `before` (sharing what they left alone), the same value
/// parsed again (sharing nothing), or an unrelated value; and the diff replayed on `before`.
fn diff_case(seed: u64, op_seeds: &[u64]) -> Result<(), TestCaseError> {
    let mut rng = Rng::new(seed);
    let before = gen_root(&mut rng, 4);
    let mut ops = Vec::new();
    let mut current = before.clone();
    for op_seed in op_seeds {
        let op = gen_op(&mut Rng::new(*op_seed), &current, Ops::Valid);
        match delta::apply(current.clone(), std::slice::from_ref(&op)) {
            Ok(next) => {
                current = next;
                ops.push(op);
            }
            Err(_) => break,
        }
    }
    let (mode, after, next_text) = match rng.below(10) {
        0..=5 => {
            let after = delta::apply_immutable(&before, &ops).expect("generated ops apply");
            ("ops", after, ops_text(&ops))
        }
        6..=8 => {
            let after_text = text(&current);
            let reparsed: Value = serde_json::from_str(&after_text).expect("valid JSON");
            ("value", Json::from(reparsed), after_text)
        }
        _ => {
            let other = gen_value(&mut rng, 4);
            let other_text = text(&other);
            ("value", other, other_text)
        }
    };
    compare_diff(&before, &after, mode, &next_text)
}

/// `diff_revisions(before, after)` against the adapter's `diff` with `mode` and `next_text` (the ops or the value that
/// make `after`).
fn compare_diff(
    before: &Json,
    after: &Json,
    mode: &str,
    next_text: &str,
) -> Result<(), TestCaseError> {
    let diff = delta::diff_revisions(before, after);
    let rust = outcome(delta::apply_immutable(before, &diff).map(|replayed| {
        json!({
            "after": text(after),
            "ops": ops_text(&diff),
            "replayed": text(&replayed),
        })
    }));
    let before_text = text(before);
    let typescript = oracle("diff", &[&before_text, next_text, mode]);
    check(
        &format!("diffRevisions ({mode})"),
        &[("before", &before_text), ("next", next_text)],
        &rust,
        &typescript,
    )
}

/// One encoder and one decoder over batches: the wire text of each batch and what it decodes to.
fn wire_case(seed: u64, op_seeds: &[u64]) -> Result<(), TestCaseError> {
    let mut rng = Rng::new(seed);
    let start = gen_root(&mut rng, 3);
    let mut batches: Vec<Vec<Op>> = Vec::new();
    let mut current = start;
    for op_seed in op_seeds {
        if batches.is_empty() || rng.chance(40) {
            batches.push(Vec::new());
        }
        let op = gen_op(&mut Rng::new(*op_seed), &current, Ops::Valid);
        batches.last_mut().unwrap().push(op.clone());
        if let Ok(next) = delta::apply(current.clone(), &[op]) {
            current = next;
        }
    }
    let mut encoder = delta::encoder();
    let mut decoder = delta::decoder();
    let mut wires = Vec::new();
    let mut decoded = Vec::new();
    let mut error = None;
    for ops in &batches {
        let wire = encoder.encode(ops);
        let wire_json: Vec<Json> = wire.iter().map(delta::WireOp::to_json).collect();
        wires.push(Value::from(text(&Json::array(wire_json.clone()))));
        match decoder.decode(&wire_json) {
            Ok(ops) => decoded.push(Value::from(ops_text(&ops))),
            Err(failure) => {
                error = Some(failure);
                break;
            }
        }
    }
    let rust = match error {
        Some(error) => error_json(&error),
        None => json!({ "ok": true, "wires": wires, "decoded": decoded }),
    };
    let batches_text = batches_text(&batches);
    let typescript = oracle("wire", &[&batches_text]);
    check(
        "encode and decode",
        &[("batches", &batches_text)],
        &rust,
        &typescript,
    )
}

/// Values that break an op's shape where they replace one of its elements.
fn gen_odd(rng: &mut Rng, value: &Json) -> Json {
    let odd = [
        Json::Number(-1.0),
        Json::Number(1.5),
        Json::Number(1e21),
        Json::Number(4_294_967_290.0),
        Json::Number(9_007_199_254_740_993.0),
        Json::Number(1e300),
        Json::from("1"),
        Json::from(""),
        Json::from("abc"),
        Json::Null,
        Json::Bool(true),
        Json::array(Vec::new()),
        Json::object(JsonObject::new()),
        Json::array(vec![Json::Number(-1.0)]),
        Json::array(vec![Json::Number(1.5)]),
        // Path segments past 2^53; one of 2^64 or more is a documented deviation (`delta`'s header), so none here.
        Json::array(vec![Json::Number(1e19)]),
        Json::array(vec![Json::Number(1_152_921_504_606_846_976.0)]),
        Json::array(vec![Json::Number(9_007_199_254_740_993.0), Json::from("a")]),
        Json::array(vec![Json::from("__proto__")]),
        Json::array(vec![Json::from("prototype"), Json::from("a")]),
        Json::array(vec![Json::array(vec![Json::Number(0.0)])]),
        Json::array(vec![Json::Null]),
        Json::array(vec![Json::Number(0.0), Json::Number(0.0)]),
        Json::array(vec![Json::Number(1.0), Json::Number(0.0)]),
        Json::array(vec![Json::Number(0.0), Json::Number(2.0)]),
    ];
    if rng.chance(20) {
        return gen_value(rng, 2);
    }
    if rng.chance(20) {
        // A path that exists, so the shape is the only fault.
        let (path, _) = pick_node(rng, value, |_, _| true).expect("the root is a node");
        return Json::array(path.iter().map(Seg::to_json).collect());
    }
    rng.pick(&odd).clone()
}

const VERBS: [&str; 9] = ["r", "s", "d", "a", "t", "p", "m", "#", "x"];

/// A tuple as `op` would be on the wire or in storage, with one element replaced, dropped or added, or its verb
/// changed; or no tuple at all.
fn gen_raw(rng: &mut Rng, op: Json, value: &Json) -> Json {
    let mut tuple = op.as_array().cloned().unwrap_or_default();
    match rng.below(10) {
        0..=3 if tuple.len() > 1 => {
            let at = 1 + rng.below(tuple.len() - 1);
            tuple[at] = gen_odd(rng, value);
        }
        4 if !tuple.is_empty() => {
            tuple.remove(rng.below(tuple.len()));
        }
        5 => tuple.push(gen_odd(rng, value)),
        6 => tuple[0] = Json::from(*rng.pick(&VERBS)),
        7 => {
            return match rng.below(4) {
                0 => Json::array(Vec::new()),
                1 => Json::from("s"),
                2 => Json::array(vec![Json::Number(1.0)]),
                _ => Json::Null,
            };
        }
        _ => {}
    }
    // A path segment or path id of 2^64 or more is a documented deviation (`delta`'s header), and so is the text of a
    // decoded count of 2^64 or more, which saturates: keep every number of the tuple below.
    Json::array(tuple.iter().map(below_2_64).collect())
}

/// `value` with every integer of 2^64 or more replaced by 1e19.
fn below_2_64(value: &Json) -> Json {
    match value {
        Json::Number(number)
            if number.fract() == 0.0 && number.abs() >= 18_446_744_073_709_551_616.0 =>
        {
            Json::Number(1e19)
        }
        Json::Array(items) => Json::array(items.iter().map(below_2_64).collect()),
        other => other.clone(),
    }
}

/// `raw_op` with the count of a trim that would split a surrogate pair of its string moved one code unit on, past the
/// pair. A broken tuple may turn into a valid trim whose count was meant for something else: a number from `gen_odd`
/// or a set's value, or another string's path. The lone surrogate such a cut leaves is the documented gap (PLAN.md,
/// section 3, item 6): TypeScript writes `"\ude00"` where Rust writes U+FFFD, and the texts would differ.
fn keep_pairs(raw_op: Json, value: &Json) -> Json {
    let Ok(Op::Trim(path, count)) = delta::assert_valid_op(&raw_op) else {
        return raw_op;
    };
    let Some(text) = value.at_path(&path).and_then(Json::as_str) else {
        return raw_op;
    };
    if count >= pi_js::utf16_len(text) || boundaries(text).contains(&count) {
        return raw_op;
    }
    let mut tuple = raw_op.as_array().expect("a trim is a tuple").clone();
    tuple[2] = Json::from(count + 1);
    Json::array(tuple)
}

/// `apply` on ops as JSON that may break the grammar: `assertValidOp` checks each before it applies.
fn raw_apply_case(seed: u64, op_seeds: &[u64]) -> Result<(), TestCaseError> {
    let mut rng = Rng::new(seed);
    let target = gen_root(&mut rng, 3);
    let mut raw = Vec::new();
    let mut current = target.clone();
    for op_seed in op_seeds {
        let mut op_rng = Rng::new(*op_seed);
        let op = gen_op(&mut op_rng, &current, Ops::Invalid);
        let raw_op = if op_rng.chance(30) {
            keep_pairs(gen_raw(&mut op_rng, op.to_json(), &current), &current)
        } else {
            op.to_json()
        };
        raw.push(raw_op.clone());
        match delta::assert_valid_op(&raw_op).and_then(|op| delta::apply(current.clone(), &[op])) {
            Ok(next) => current = next,
            Err(_) => break,
        }
    }
    let mut result = Ok(target.clone());
    for raw_op in &raw {
        result = result.and_then(|value| {
            delta::assert_valid_op(raw_op).and_then(|op| delta::apply(value, &[op]))
        });
    }
    let rust = outcome(result.map(|value| json!({ "text": text(&value) })));
    let (target_text, ops_text) = (text(&target), text(&Json::array(raw)));
    let typescript = oracle("apply", &[&target_text, &ops_text]);
    check(
        "apply (raw ops)",
        &[("target", &target_text), ("ops", &ops_text)],
        &rust,
        &typescript,
    )
}

/// One decoder over wire batches from an encoder, some tuples broken: `assertValidWireOp` and the path ids.
fn raw_wire_case(seed: u64, op_seeds: &[u64]) -> Result<(), TestCaseError> {
    let mut rng = Rng::new(seed);
    let start = gen_root(&mut rng, 3);
    let mut batches: Vec<Vec<Op>> = Vec::new();
    let mut current = start;
    for op_seed in op_seeds {
        if batches.is_empty() || rng.chance(40) {
            batches.push(Vec::new());
        }
        let op = gen_op(&mut Rng::new(*op_seed), &current, Ops::Valid);
        batches.last_mut().unwrap().push(op.clone());
        if let Ok(next) = delta::apply(current.clone(), &[op]) {
            current = next;
        }
    }
    let mut encoder = delta::encoder();
    let wires: Vec<Vec<Json>> = batches
        .iter()
        .map(|ops| {
            encoder
                .encode(ops)
                .iter()
                .map(|op| {
                    let op = op.to_json();
                    if rng.chance(10) {
                        gen_raw(&mut rng, op, &current)
                    } else {
                        op
                    }
                })
                .collect()
        })
        .collect();
    let mut decoder = delta::decoder();
    let rust = outcome(
        wires
            .iter()
            .map(|wire| decoder.decode(wire).map(|ops| Value::from(ops_text(&ops))))
            .collect::<Result<Vec<_>, _>>()
            .map(|decoded| json!({ "decoded": decoded })),
    );
    let wires_text = text(&Json::array(wires.into_iter().map(Json::array).collect()));
    let typescript = oracle("decode", &[&wires_text]);
    check(
        "decode (raw wire ops)",
        &[("wires", &wires_text)],
        &rust,
        &typescript,
    )
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn apply_matches_typescript((seed, op_seeds) in seeds()) {
        apply_case(seed, &op_seeds)?;
    }

    #[test]
    fn apply_immutable_matches_typescript((seed, op_seeds) in seeds()) {
        immutable_case(seed, &op_seeds)?;
    }

    #[test]
    fn pending_ops_fold_as_typescript((seed, op_seeds) in seeds()) {
        pending_case(seed, &op_seeds)?;
    }

    #[test]
    fn diff_revisions_matches_typescript((seed, op_seeds) in seeds()) {
        diff_case(seed, &op_seeds)?;
    }

    #[test]
    fn wire_encoding_matches_typescript((seed, op_seeds) in seeds()) {
        wire_case(seed, &op_seeds)?;
    }

    #[test]
    fn apply_checks_raw_ops_as_typescript((seed, op_seeds) in seeds()) {
        raw_apply_case(seed, &op_seeds)?;
    }

    #[test]
    fn decode_checks_raw_wire_ops_as_typescript((seed, op_seeds) in seeds()) {
        raw_wire_case(seed, &op_seeds)?;
    }
}

/// Seeds whose raw ops cut a surrogate pair before [`keep_pairs`]: an invalid trim of a non-string (`["t", path, 1]`)
/// whose path `gen_raw` replaced with the path of a string that starts with "😀".
#[test]
fn raw_trims_keep_surrogate_pairs() {
    let cases: [(u64, &[u64]); 2] = [
        (
            3_264_974_100_824_061_351,
            &[
                1_679_268_178_358_807_685,
                3_318_621_910_736_106_896,
                4_982_739_069_882_332_528,
                14_467_251_395_789_159_008,
            ],
        ),
        (
            3_914_182_821_367_104_203,
            &[
                7_294_078_315_203_521_758,
                7_117_368_010_457_049_264,
                15_303_074_082_418_224,
                13_656_122_447_201_560_791,
                12_328_138_387_310_410_541,
                6_957_341_667_520_812_278,
                10_363_381_362_195_409_703,
                4_789_166_071_098_262_860,
            ],
        ),
    ];
    for (seed, op_seeds) in cases {
        raw_apply_case(seed, op_seeds).unwrap();
    }
}

/// Past `MAX_PENDING_OPS` folded ops a queue hands over "replace"; a lone batch over the cap counts in full until a
/// second one arrives; a batch that starts with `r` clears the overflow.
#[test]
fn pending_ops_overflow_as_typescript() {
    let splices = |count: usize| -> Vec<Op> {
        (0..count)
            .map(|index| Op::Splice(Vec::new(), index, 0, vec![Json::from(index)]))
            .collect()
    };
    let cases: Vec<Vec<Option<Vec<Op>>>> = vec![
        vec![Some(splices(delta::pending::MAX_PENDING_OPS + 5)), None],
        vec![Some(splices(6000)), Some(splices(5000)), None],
        vec![
            Some(splices(6000)),
            Some(splices(5000)),
            Some(splices(1)),
            None,
            Some(splices(2)),
            None,
        ],
        vec![
            Some(splices(6000)),
            Some(splices(5000)),
            Some(vec![
                Op::Replace(Json::array(Vec::new())),
                Op::Splice(Vec::new(), 0, 0, vec![Json::Null]),
            ]),
            Some(splices(1)),
            None,
        ],
        vec![
            Some(splices(delta::pending::MAX_PENDING_OPS)),
            Some(splices(1)),
            None,
        ],
    ];
    for steps in cases {
        let mut queue = PendingOps::new();
        let mut results = Vec::new();
        for step in &steps {
            match step {
                Some(ops) => {
                    queue.push(&Arc::from(ops.clone()));
                    results.push(Value::from(queue.size()));
                }
                None => results.push(match queue.take() {
                    PendingTake::Replace => Value::from("replace"),
                    PendingTake::Ops(ops) => Value::from(ops_text(&ops)),
                }),
            }
        }
        let steps_text = text(&Json::array(
            steps
                .iter()
                .map(|step| step.as_deref().map_or(Json::Null, ops_json))
                .collect(),
        ));
        let typescript = oracle("pending", &[&steps_text]);
        assert_eq!(
            json!({ "ok": true, "results": results, "unchanged": true }),
            typescript
        );
    }
}

/// `diff_revisions` past its limits: more than `MAX_DELTA_OPERATIONS` (4096) ops, a delta whose cost passes 65,536 and
/// is weighed against the snapshot, arrays past the semantic match's 65,536 cells, and strings past the overlap scan of
/// 65,536 code units or with many overlap candidates.
#[test]
fn diff_revisions_of_large_values_matches_typescript() {
    let mut rng = Rng::new(7);
    let rows = |count: usize| -> Json {
        Json::array(
            (0..count)
                .map(|index| {
                    let mut row = JsonObject::new();
                    row.insert("n".to_owned(), Json::from(index));
                    row.insert("label".to_owned(), Json::from(format!("row {index}")));
                    Json::object(row)
                })
                .collect(),
        )
    };
    let sets = |count: usize, step: usize| -> Vec<Op> {
        (0..count)
            .map(|index| {
                Op::Set(
                    vec![Seg::Index(index * step), Seg::Key("n".to_owned())],
                    Json::from(-1.0 - index as f64),
                )
            })
            .collect()
    };
    let long = |unit: &str, count: usize| -> String { unit.repeat(count) };
    let text_root = |text: String| -> Json {
        let mut root = JsonObject::new();
        root.insert("text".to_owned(), Json::from(text));
        Json::object(root)
    };
    let strings = |count: usize, seed: &str| -> Json {
        let mut root = JsonObject::new();
        for index in 0..count {
            root.insert(
                format!("k{index}"),
                Json::from(format!("{seed}{index}").repeat(400)),
            );
        }
        Json::object(root)
    };
    let text_path = || vec![Seg::Key("text".to_owned())];

    let mut cases: Vec<(Json, Vec<Op>)> = vec![
        // Over the op limit: a replacement.
        (rows(5000), sets(5000, 1)),
        // Under it, and under the cost threshold.
        (rows(5000), sets(2000, 2)),
        // A splice in the middle of a long array of shared rows, and a permutation of one.
        (
            rows(3000),
            vec![Op::Splice(
                Vec::new(),
                1500,
                3,
                vec![Json::from("new"), Json::Null],
            )],
        ),
        (
            rows(400),
            vec![Op::Permute(Vec::new(), gen_permutation(&mut rng, 400))],
        ),
        // A text past the overlap scan: trimmed at the front and appended to, or only appended to.
        (
            text_root(long("abcdefghij", 20_000)),
            vec![
                Op::Trim(text_path(), 1003),
                Op::Append(text_path(), "tail".to_owned()),
            ],
        ),
        (
            text_root(long("abcdefghij", 20_000)),
            vec![Op::Append(text_path(), long("z", 70_000))],
        ),
        (
            text_root(long("ab", 40_000)),
            vec![
                Op::Trim(text_path(), 30_001),
                Op::Append(text_path(), "abba".to_owned()),
            ],
        ),
        (
            text_root(long("😀a", 1000)),
            vec![
                Op::Trim(text_path(), 3),
                Op::Append(text_path(), "😀".to_owned()),
            ],
        ),
    ];
    // Many long strings replaced: past the cost threshold, against the snapshot.
    for replaced in [30, 70, 99, 100] {
        let before = strings(100, "x");
        let ops = (0..replaced)
            .map(|index| {
                Op::Set(
                    vec![Seg::Key(format!("k{index}"))],
                    Json::from(format!("y{index}").repeat(400)),
                )
            })
            .collect();
        cases.push((before, ops));
    }

    for (before, ops) in cases {
        let after = delta::apply_immutable(&before, &ops).expect("the ops apply");
        compare_diff(&before, &after, "ops", &ops_text(&ops)).unwrap();
        // The same value parsed again: no container shared with `before`.
        let after_text = text(&after);
        let reparsed = Json::from(serde_json::from_str::<Value>(&after_text).expect("valid JSON"));
        compare_diff(&before, &reparsed, "value", &after_text).unwrap();
    }
    // Long arrays without shared items: past the semantic match's cells.
    for (before_count, after_count) in [(300, 300), (200, 400), (1000, 999)] {
        let before = rows(before_count);
        let mut after_items: Vec<Json> = rows(after_count).as_array().unwrap().clone();
        after_items.insert(after_count / 2, Json::from("inserted"));
        let after = Json::array(after_items);
        compare_diff(&before, &after, "value", &text(&after)).unwrap();
    }
}
