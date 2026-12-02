//! Port of packages/schema/src/checks.ts at upstream 0b251093e.
//!
//! Check factories: each returns a closure that captures only its arguments, never the compiler, so a compiled
//! schema keeps no compile-time state alive.
//!
//! Deviations:
//! - Values are `serde_json::Value`. `undefined`, bigints and Uint8Arrays do not exist there, so the checks of the
//!   `bytes`, `bigint` and `undefined` types pass no value, and a property is absent or has a value.
//! - Not ported: the leaf codes (`Leaf`, `leafOf`, `leafOk`, `NO_LEAF`, the leaf part of `CODE`): upstream registers
//!   leaf checks so object and array loops run them in a switch V8 inlines; Rust calls the closures, with the same
//!   results. `INHERITED` (a key that names an `Object.prototype` member) has no meaning for a JSON map.
//! - A recursive reference goes through a `Weak` slot (see `indirect`). Calling one whose slot was never set (its
//!   node failed to build) returns false and records the call for `catch_empty_slots`, where upstream's throws a
//!   TypeError.
//! - Numbers are `f64`, so `Bound` is `f64` and bigint bounds (TypeBox's `Type.BigInt`) are plain numbers.
//! - Rust-only: `MAX_DEPTH`, `deeper`, `grow`, `catch_overflow` and `deeper_than` stand for V8's call stack. A walk
//!   that follows references counts them, and past `MAX_DEPTH` the public call fails with `StackOverflow`
//!   ("Maximum call stack size exceeded") where upstream's throws a RangeError; the native stack grows as needed
//!   instead of overflowing, which would abort the process.

use std::cell::Cell;
use std::collections::HashSet;
use std::sync::{Arc, LazyLock, OnceLock, Weak};

use indexmap::IndexMap;
use serde_json::Value;

use crate::annotations::DynamicScope;
use crate::shared::{SharedRegex, js_entries, js_keys};
use crate::types::{Check, FormatCheck, StackOverflow};

pub static ALWAYS: LazyLock<Check> = LazyLock::new(|| Arc::new(|_| true));
pub static NEVER: LazyLock<Check> = LazyLock::new(|| Arc::new(|_| false));
static IS_STRING: LazyLock<Check> = LazyLock::new(|| Arc::new(|v| v.is_string()));
static IS_NUMBER: LazyLock<Check> = LazyLock::new(|| Arc::new(|v| v.is_number()));
static IS_INTEGER: LazyLock<Check> = LazyLock::new(|| Arc::new(is_integer));
static IS_BOOLEAN: LazyLock<Check> = LazyLock::new(|| Arc::new(|v| v.is_boolean()));
static IS_NULL: LazyLock<Check> = LazyLock::new(|| Arc::new(|v| v.is_null()));
pub static IS_ARRAY: LazyLock<Check> = LazyLock::new(|| Arc::new(|v| v.is_array()));
// A Uint8Array, a bigint and undefined are no JSON values.
static IS_BYTES: LazyLock<Check> = LazyLock::new(|| Arc::new(|_| false));
static IS_BIGINT: LazyLock<Check> = LazyLock::new(|| Arc::new(|_| false));
static IS_UNDEFINED: LazyLock<Check> = LazyLock::new(|| Arc::new(|_| false));
pub static IS_OBJECT: LazyLock<Check> = LazyLock::new(|| Arc::new(is_object));

/// Whether `v` is a JSON object: not null, an array or bytes.
pub fn is_object(v: &Value) -> bool {
    v.is_object()
}

/// `Number.isInteger(v)`: a number without a fraction.
pub fn is_integer(v: &Value) -> bool {
    v.as_f64().is_some_and(|f| f.fract() == 0.0)
}

/// The check of a `type` name. `bytes` (a Uint8Array), `bigint` (TypeBox's `Type.BigInt`) and `undefined`
/// (TypeBox's `Type.Undefined`) extend JSON Schema for values that never pass through JSON. A `number` is finite, as
/// in TypeBox: JSON has no NaN or Infinity, so only a value built in code can be one.
pub static TYPE_CHECKS: LazyLock<IndexMap<&'static str, Check>> = LazyLock::new(|| {
    IndexMap::from([
        ("string", IS_STRING.clone()),
        ("number", IS_NUMBER.clone()),
        ("integer", IS_INTEGER.clone()),
        ("boolean", IS_BOOLEAN.clone()),
        ("null", IS_NULL.clone()),
        ("array", IS_ARRAY.clone()),
        ("object", IS_OBJECT.clone()),
        ("bytes", IS_BYTES.clone()),
        ("bigint", IS_BIGINT.clone()),
        ("undefined", IS_UNDEFINED.clone()),
    ])
});

/// `===` on JSON values: primitives by value (numbers as JavaScript numbers), arrays and objects never, since two
/// JSON values are never the same object.
pub fn strict_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        (Value::String(x), Value::String(y)) => x == y,
        _ => false,
    }
}

fn in_bounds(x: f64, b: &Bounds) -> bool {
    x >= b.min && x <= b.max && x > b.xmin && x < b.xmax
}

/// Bounds of a number.
#[derive(Clone, Copy, Debug)]
struct Bounds {
    min: f64,
    max: f64,
    xmin: f64,
    xmax: f64,
}

/// Whether a combined object or array check also checks the type: not at all, strictly, or passing other types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Guard {
    None,
    Strict,
    Loose,
}

/// All of `parts`.
pub fn and(parts: Vec<Check>) -> Check {
    match parts.len() {
        0 => ALWAYS.clone(),
        1 => parts.into_iter().next().expect("one part"),
        _ => Arc::new(move |v| parts.iter().all(|part| part(v))),
    }
}

/// The slot a recursive reference goes through, set once the referenced check is built.
pub type Slot = Arc<OnceLock<Weak<dyn Fn(&Value) -> bool + Send + Sync>>>;

/// A check whose implementation is set later: the indirection a recursive reference goes through.
///
/// The slot holds its check weakly: the check is an ancestor of this closure in the tree of checks, which its
/// validator holds, so a strong reference would be a cycle that never drops.
pub fn indirect(slot: Slot) -> Check {
    Arc::new(move |v| {
        let Some(check) = slot.get() else {
            return empty_slot_called();
        };
        let check = check
            .upgrade()
            .expect("a recursive check outlives its root");
        deeper(|| false, || check(v))
    })
}

thread_local! {
    /// Whether a check called an indirection whose slot was never set, since the innermost `catch_empty_slots`.
    static EMPTY_SLOT_CALLED: Cell<bool> = const { Cell::new(false) };
}

/// Rust-only: what an indirection whose node failed to build does when called. Upstream calls `undefined` and
/// throws a TypeError; this records the call for `catch_empty_slots` and returns false.
pub fn empty_slot_called() -> bool {
    EMPTY_SLOT_CALLED.set(true);
    false
}

/// Rust-only: the result of `run`, or `None` when it called an indirection whose node failed to build, as
/// upstream's `try { ... } catch { return undefined; }` around a check call gives undefined when the check throws.
pub fn catch_empty_slots<T>(run: impl FnOnce() -> T) -> Option<T> {
    let outer = EMPTY_SLOT_CALLED.replace(false);
    let result = run();
    let called = EMPTY_SLOT_CALLED.replace(outer);
    (!called).then_some(result)
}

/// Rust-only: how many references a check (or the explainer's walk) may follow inside one another, and how deeply a
/// value given to coerce() may nest, before the call fails with "Maximum call stack size exceeded".
///
/// Upstream recurses on V8's call stack, and a `$ref` cycle that consumes nothing (`{ "$ref": "#" }`) or a value
/// nested deeper than the stack holds throws `RangeError: Maximum call stack size exceeded`, which its callers catch.
/// Rust's native stack overflow aborts the process instead, so every recursive walk counts its depth here and fails
/// the public call once it passes this limit. Node 24 ran out at the pin for nested arrays against
/// `{ "type": "array", "items": { "$ref": "#" } }` at 3,906 levels in check(), 1,171 in errors() and 2,343 in
/// parse(); the limit sits below the lowest of them, so a value Rust refuses fails upstream in some call too.
pub const MAX_DEPTH: usize = 1_000;

/// Rust-only: the stack a step of a recursive walk needs before the next step: the closures of one schema level, or
/// a clone, a comparison or a JSON text of a value at most [`MAX_DEPTH`] deep.
const RED_ZONE: usize = 512 * 1024;

/// Rust-only: the size of each stack segment a walk adds when the thread's stack runs low.
const STACK_SEGMENT: usize = 4 * 1024 * 1024;

thread_local! {
    /// How many references the running walks on this thread follow inside one another.
    static DEPTH: Cell<usize> = const { Cell::new(0) };
    /// Whether a walk passed [`MAX_DEPTH`] since the innermost `catch_overflow`: every later step returns at once,
    /// as upstream's throw unwinds every frame.
    static OVERFLOWED: Cell<bool> = const { Cell::new(false) };
    /// How many `catch_overflow` calls run on this thread, inside one another.
    static CATCHING: Cell<usize> = const { Cell::new(0) };
}

/// Rust-only: runs `f` on a stack with room for it, adding a segment when the thread's stack runs low. Walks whose
/// depth the value bounds (comparing, hashing) need no limit, only the stack.
pub fn grow<R>(f: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(RED_ZONE, STACK_SEGMENT, f)
}

/// Rust-only: one step of a walk through a reference: `step` one level deeper, or `tripped` once the walks are
/// [`MAX_DEPTH`] deep or one of them already passed it. `tripped` gives the step's result for a call that fails:
/// `catch_overflow` turns the whole call into the error.
pub fn deeper<R>(tripped: impl FnOnce() -> R, step: impl FnOnce() -> R) -> R {
    let depth = DEPTH.get();
    if depth == 0 && CATCHING.get() == 0 {
        // A compiled check called directly, outside any public call: an overflow of an earlier such call is over.
        OVERFLOWED.set(false);
    }
    if depth >= MAX_DEPTH || OVERFLOWED.get() {
        OVERFLOWED.set(true);
        return tripped();
    }
    DEPTH.set(depth + 1);
    let _restore = RestoreDepth(depth);
    grow(step)
}

/// Sets the depth back when a step ends, also when it panics.
struct RestoreDepth(usize);

impl Drop for RestoreDepth {
    fn drop(&mut self) {
        DEPTH.set(self.0);
    }
}

/// Ends a `catch_overflow` on this thread, also when its call panics.
struct EndCatch;

impl Drop for EndCatch {
    fn drop(&mut self) {
        CATCHING.set(CATCHING.get() - 1);
    }
}

/// Rust-only: the result of `run`, or `StackOverflow` when a walk in it passed [`MAX_DEPTH`], as upstream's
/// RangeError fails the call (or reaches the `catch` around it).
pub fn catch_overflow<T>(run: impl FnOnce() -> T) -> Result<T, StackOverflow> {
    let outer = OVERFLOWED.replace(false);
    CATCHING.set(CATCHING.get() + 1);
    let end = EndCatch;
    let result = run();
    drop(end);
    let overflowed = OVERFLOWED.replace(outer);
    if overflowed {
        Err(StackOverflow)
    } else {
        Ok(result)
    }
}

/// Rust-only: a copy of `value` that adds stack as it nests, where `Value::clone` would overflow the thread's stack.
pub fn clone_value(value: &Value) -> Value {
    match value {
        Value::Array(items) => grow(|| Value::Array(items.iter().map(clone_value).collect())),
        Value::Object(members) => grow(|| {
            Value::Object(
                members
                    .iter()
                    .map(|(k, v)| (k.clone(), clone_value(v)))
                    .collect(),
            )
        }),
        _ => value.clone(),
    }
}

/// Rust-only: whether `value` nests more than `limit` arrays and objects inside one another, found without recursion.
pub fn deeper_than(value: &Value, limit: usize) -> bool {
    enum Children<'v> {
        Items(std::slice::Iter<'v, Value>),
        Members(serde_json::map::Values<'v>),
    }
    impl<'v> Iterator for Children<'v> {
        type Item = &'v Value;
        fn next(&mut self) -> Option<&'v Value> {
            match self {
                Children::Items(items) => items.next(),
                Children::Members(members) => members.next(),
            }
        }
    }
    fn children(value: &Value) -> Option<Children<'_>> {
        match value {
            Value::Array(items) => Some(Children::Items(items.iter())),
            Value::Object(members) => Some(Children::Members(members.values())),
            _ => None,
        }
    }
    let Some(root) = children(value) else {
        return false;
    };
    let mut stack = vec![root];
    while let Some(top) = stack.last_mut() {
        match top.next() {
            Some(child) => {
                if let Some(grandchildren) = children(child) {
                    if stack.len() >= limit {
                        return true;
                    }
                    stack.push(grandchildren);
                }
            }
            None => {
                stack.pop();
            }
        }
    }
    false
}

/// `check` with `uri` pushed onto the dynamic scope while it runs (only for schemas with `$dynamicRef`).
pub fn scoped_check(scope: DynamicScope, uri: String, check: Check) -> Check {
    Arc::new(move |v| scope.enter(&uri, || check(v)))
}

/// Any of the named types.
pub fn type_check(types: &[Value]) -> Check {
    if types.len() == 1 {
        return types[0]
            .as_str()
            .and_then(|t| TYPE_CHECKS.get(t))
            .cloned()
            .unwrap_or_else(|| NEVER.clone());
    }
    mask_check(type_mask(types.iter().filter_map(Value::as_str)))
}

fn type_bit(t: &str) -> u32 {
    match t {
        "string" => 1,
        "number" => 2,
        "integer" => 4,
        "boolean" => 8,
        "null" => 16,
        "array" => 32,
        "object" => 64,
        "bytes" => 128,
        "bigint" => 256,
        "undefined" => 512,
        _ => 0,
    }
}

/// The bits of the named types; unknown names add none.
pub fn type_mask<'t>(types: impl IntoIterator<Item = &'t str>) -> u32 {
    types.into_iter().fold(0, |mask, t| mask | type_bit(t))
}

/// The type bits of `v`: an integer has the bits of `number` and `integer`.
fn type_bits(v: &Value) -> u32 {
    match v {
        Value::String(_) => 1,
        Value::Number(_) => {
            if is_integer(v) {
                6
            } else {
                2
            }
        }
        Value::Bool(_) => 8,
        Value::Null => 16,
        Value::Array(_) => 32,
        Value::Object(_) => 64,
    }
}

fn mask_check(mask: u32) -> Check {
    Arc::new(move |v| type_bits(v) & mask != 0)
}

/// `anyOf` whose bare-type branches have the types of `mask`: those by one type test, the others by their checks.
pub fn masked_any_check(mask: u32, checks: Vec<Check>) -> Check {
    if checks.is_empty() {
        return mask_check(mask);
    }
    let rest = if checks.len() == 1 {
        checks[0].clone()
    } else {
        any_check(checks)
    };
    Arc::new(move |v| type_bits(v) & mask != 0 || rest(v))
}

/// A Uint8Array within the length bounds: no JSON value is one.
pub fn bytes_check(_min: f64, _max: f64) -> Check {
    Arc::new(|_| false)
}

/// The number of Unicode code points of `s`: JSON Schema string lengths count code points, not UTF-16 units.
pub fn code_points(s: &str) -> usize {
    s.chars().count()
}

fn length_ok(s: &str, min: f64, max: f64) -> bool {
    let n = code_points(s) as f64;
    n >= min && n <= max
}

/// The string keywords: length bounds, pattern and format.
pub fn string_check(
    strict: bool,
    min: f64,
    max: f64,
    re: Option<Arc<SharedRegex>>,
    format: Option<FormatCheck>,
) -> Check {
    Arc::new(move |v| {
        let Value::String(s) = v else { return !strict };
        length_ok(s, min, max)
            && re.as_ref().is_none_or(|re| re.test(s))
            && format.as_ref().is_none_or(|format| format(s))
    })
}

/// A number bound. Upstream also takes a bigint (TypeBox's `Type.BigInt` writes its bounds as bigints); JSON has
/// only numbers.
pub type Bound = f64;

/// The number keywords. `mode`: 0 passes other types, 1 requires a number, 2 an integer, 3 a bigint (which no JSON
/// value is).
pub fn number_check(
    mode: u8,
    min: Bound,
    max: Bound,
    xmin: Bound,
    xmax: Bound,
    multiple_of: Option<Bound>,
) -> Check {
    let bounds = Bounds {
        min,
        max,
        xmin,
        xmax,
    };
    Arc::new(move |v| {
        let Some(x) = v.as_f64() else {
            return mode == 0;
        };
        if mode == 3 {
            return false;
        }
        if mode == 2 && x.fract() != 0.0 {
            return false;
        }
        in_bounds(x, &bounds) && multiple_of.is_none_or(|d| is_multiple(x, d))
    })
}

/// Whether `v` is a multiple of `d`, exactly for decimals: 0.0075 / 0.0001 is 74.99999999999999 in floating point.
pub fn is_multiple(v: Bound, d: Bound) -> bool {
    let q = v / d;
    if q.is_finite() && q.fract() == 0.0 {
        return true;
    }
    if !q.is_finite() {
        return v % d == 0.0;
    }
    // A finite quotient with a fraction is below 2^52, which bounds the products below (see `decimal`).
    let (vc, ve) = decimal(v);
    let (dc, de) = decimal(d);
    if ve >= de {
        match pow10(ve - de).and_then(|p| vc.checked_mul(p)) {
            Some(scaled) => dc != 0 && scaled % dc == 0,
            None => false,
        }
    } else {
        match pow10(de - ve).and_then(|p| dc.checked_mul(p)) {
            Some(divisor) => divisor != 0 && vc % divisor == 0,
            // A divisor beyond u128 is larger than `vc` (at most 17 digits): a multiple only of zero.
            None => vc == 0,
        }
    }
}

fn pow10(e: i64) -> Option<u128> {
    10u128.checked_pow(u32::try_from(e).ok()?)
}

fn decimal(x: f64) -> (u128, i64) {
    let text = pi_js::number_to_string(x.abs());
    let (mantissa, exponent) = match text.split_once('e') {
        Some((m, e)) => (m, e.trim_start_matches('+').parse::<i64>().unwrap_or(0)),
        None => (text.as_str(), 0),
    };
    let fraction = mantissa
        .find('.')
        .map_or(0, |point| mantissa.len() - point - 1) as i64;
    let digits: u128 = mantissa.replace('.', "").parse().unwrap_or(0);
    (digits, exponent - fraction)
}

/// `inner` for objects; other values pass unless `strict`.
pub fn guard_object(inner: Check, strict: bool) -> Check {
    if strict {
        Arc::new(move |v| is_object(v) && inner(v))
    } else {
        Arc::new(move |v| !is_object(v) || inner(v))
    }
}

/// `inner` for arrays; other values pass unless `strict`.
pub fn guard_array(inner: Check, strict: bool) -> Check {
    if strict {
        Arc::new(move |v| v.is_array() && inner(v))
    } else {
        Arc::new(move |v| !v.is_array() || inner(v))
    }
}

/// A declared property of an object check: its key, its check and whether it is required.
#[derive(Clone)]
pub struct Entry {
    pub key: String,
    pub check: Check,
    pub required: bool,
}

/// An object with declared properties: the value's own keys are each found among the declared names; `closed`
/// rejects any other key.
pub fn declared_object(
    entries: Vec<Entry>,
    required_count: usize,
    closed: bool,
    guard: Guard,
) -> Check {
    let n = entries.len();
    Arc::new(move |v| {
        let Value::Object(o) = v else {
            return guard == Guard::Loose || guard == Guard::None;
        };
        let mut required = 0;
        let mut next = 0;
        for (k, x) in js_entries(o) {
            // Keys usually come in the declared order: try the entry after the last match before searching.
            let mut i = next;
            if i >= n || entries[i].key != *k {
                i = 0;
                while i < n && entries[i].key != *k {
                    i += 1;
                }
                if i == n {
                    if closed {
                        return false;
                    }
                    continue;
                }
            }
            next = i + 1;
            let entry = &entries[i];
            if !(entry.check)(x) {
                return false;
            }
            if entry.required {
                required += 1;
            }
        }
        required == required_count
    })
}

/// An object with declared properties, required keys not declared, pattern properties and additional properties.
pub fn open_object(
    entries: Vec<Entry>,
    keys: Vec<String>,
    extra_required: Vec<String>,
    patterns: Vec<(Arc<SharedRegex>, Check)>,
    additional: Option<Check>,
    guard: Guard,
) -> Check {
    let known: Option<HashSet<String>> =
        (!patterns.is_empty() || additional.is_some()).then(|| keys.into_iter().collect());
    Arc::new(move |v| {
        let Value::Object(o) = v else {
            return guard == Guard::Loose || guard == Guard::None;
        };
        for entry in &entries {
            let Some(x) = o.get(&entry.key) else {
                if entry.required {
                    return false;
                }
                continue;
            };
            if !(entry.check)(x) {
                return false;
            }
        }
        for k in &extra_required {
            if !o.contains_key(k) {
                return false;
            }
        }
        let Some(known) = &known else { return true };
        for (k, x) in js_entries(o) {
            let mut matched = known.contains(k);
            for (re, check) in &patterns {
                if re.test(k) {
                    matched = true;
                    if !check(x) {
                        return false;
                    }
                }
            }
            if !matched
                && let Some(additional) = &additional
                && !additional(x)
            {
                return false;
            }
        }
        true
    })
}

/// Every property name passes `check` (`v` is an object).
pub fn property_names_check(check: Check) -> Check {
    Arc::new(move |v| match v {
        Value::Object(o) => js_keys(o).all(|k| check(&Value::String(k.clone()))),
        _ => true,
    })
}

/// `minProperties` and `maxProperties` (`v` is an object).
pub fn property_count_check(min: f64, max: f64) -> Check {
    Arc::new(move |v| match v {
        Value::Object(o) => {
            let n = o.len() as f64;
            n >= min && n <= max
        }
        _ => true,
    })
}

/// `dependentRequired` (`v` is an object).
pub fn dependent_required_check(entries: Vec<(String, Vec<Value>)>) -> Check {
    Arc::new(move |v| {
        let Value::Object(o) = v else { return true };
        for (k, list) in &entries {
            if o.contains_key(k) {
                for r in list {
                    // A name that is no string names no own property (`Object.hasOwn` converts it; JSON keys are
                    // strings, so only a string can match).
                    let present = match r {
                        Value::String(r) => o.contains_key(r),
                        other => o.contains_key(&js_string(other)),
                    };
                    if !present {
                        return false;
                    }
                }
            }
        }
        true
    })
}

/// JavaScript's `String(v)` of a JSON value, as a property key.
pub fn js_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => pi_js::number_to_string(n.as_f64().unwrap_or(f64::NAN)),
        Value::Bool(b) => b.to_string(),
        Value::Null => "null".to_string(),
        Value::Array(items) => items
            .iter()
            .map(|x| {
                if x.is_null() {
                    String::new()
                } else {
                    js_string(x)
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_string(),
    }
}

/// `dependentSchemas` (`v` is an object).
pub fn dependent_schemas_check(entries: Vec<(String, Check)>) -> Check {
    Arc::new(move |v| {
        let Value::Object(o) = v else { return true };
        entries
            .iter()
            .all(|(k, check)| !o.contains_key(k) || check(v))
    })
}

/// The common array: guard, length bounds, prefix items and the items after them, in one closure.
pub fn list_check(
    guard: Guard,
    min: f64,
    max: f64,
    prefix: Vec<Check>,
    rest: Option<Check>,
) -> Check {
    Arc::new(move |v| {
        let Value::Array(list) = v else {
            return guard == Guard::Loose || guard == Guard::None;
        };
        let length = list.len() as f64;
        if length < min || length > max {
            return false;
        }
        for (check, item) in prefix.iter().zip(list) {
            if !check(item) {
                return false;
            }
        }
        let Some(rest) = &rest else { return true };
        list.iter().skip(prefix.len()).all(|item| rest(item))
    })
}

/// Prefix items and the items after them (`v` is an array).
pub fn items_check(prefix: Vec<Check>, rest: Option<Check>) -> Check {
    list_check(Guard::None, 0.0, f64::INFINITY, prefix, rest)
}

/// `minItems` and `maxItems` (`v` is an array).
pub fn length_check(min: f64, max: f64) -> Check {
    Arc::new(move |v| match v {
        Value::Array(list) => {
            let n = list.len() as f64;
            n >= min && n <= max
        }
        _ => true,
    })
}

/// `contains` with its bounds (`v` is an array).
pub fn contains_check(check: Check, min: f64, max: f64) -> Check {
    Arc::new(move |v| {
        let Value::Array(list) = v else { return true };
        let mut n = 0.0;
        for item in list {
            if check(item) {
                n += 1.0;
                if n > max {
                    return false;
                }
            }
        }
        n >= min
    })
}

/// `uniqueItems` (`v` is an array).
pub fn unique_check(v: &Value) -> bool {
    let Value::Array(list) = v else { return true };
    for i in 1..list.len() {
        for j in 0..i {
            if deep_equal(&list[i], &list[j]) {
                return false;
            }
        }
    }
    true
}

/// The check of `uniqueItems`, as a shared closure.
pub static UNIQUE_CHECK: LazyLock<Check> = LazyLock::new(|| Arc::new(unique_check));

/// `enum`: primitives and objects alike by JSON equality.
pub fn enum_check(values: &[Value]) -> Check {
    let values = values.to_vec();
    Arc::new(move |v| values.iter().any(|x| deep_equal(v, x)))
}

/// `const`.
pub fn const_check(value: &Value) -> Check {
    let value = value.clone();
    Arc::new(move |v| deep_equal(v, &value))
}

/// `anyOf`.
pub fn any_check(checks: Vec<Check>) -> Check {
    Arc::new(move |v| checks.iter().any(|check| check(v)))
}

/// `oneOf`.
pub fn one_check(checks: Vec<Check>) -> Check {
    Arc::new(move |v| {
        let mut n = 0;
        for check in &checks {
            if check(v) {
                n += 1;
                if n > 1 {
                    return false;
                }
            }
        }
        n == 1
    })
}

/// `not`.
pub fn not_check(check: Check) -> Check {
    Arc::new(move |v| !check(v))
}

/// `if`, `then` and `else`.
pub fn if_check(cond: Check, then: Check, otherwise: Check) -> Check {
    Arc::new(move |v| if cond(v) { then(v) } else { otherwise(v) })
}

/// A union of objects tagged by a const on `key`: the tag selects the one branch that can match.
pub fn tagged_check(key: String, tags: Vec<Value>, checks: Vec<Check>) -> Check {
    Arc::new(move |v| {
        let Value::Object(o) = v else { return false };
        let Some(tag) = o.get(&key) else { return false };
        for (i, t) in tags.iter().enumerate() {
            if strict_equal(t, tag) {
                return checks[i](v);
            }
        }
        false
    })
}

/// JSON equality, as `const`, `enum` and `uniqueItems` compare: the same primitives, arrays with equal items in
/// order, objects with the same keys and equal values (key order does not matter).
///
/// Rust-only: it adds stack as the values nest, where upstream's throws a RangeError past V8's stack (a
/// `uniqueItems` array of two deeply nested equal items).
pub fn deep_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && grow(|| x.iter().zip(y).all(|(x, y)| deep_equal(x, y)))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && grow(|| {
                    x.iter()
                        .all(|(k, xv)| y.get(k).is_some_and(|yv| deep_equal(xv, yv)))
                })
        }
        _ => strict_equal(a, b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn is_multiple_is_exact_for_decimals() {
        assert!(is_multiple(0.0075, 0.0001));
        assert!(!is_multiple(0.00751, 0.0001));
        assert!(is_multiple(10.0, 2.0));
        assert!(!is_multiple(1e-300, 3.0));
    }

    #[test]
    fn deep_equal_ignores_key_order_and_number_form() {
        assert!(deep_equal(
            &json!({ "a": 1, "b": [1.0] }),
            &json!({ "b": [1], "a": 1.0 })
        ));
        assert!(!deep_equal(&json!([1]), &json!({ "0": 1 })));
    }
}
