//! How deeply JSON values may nest, and walks over them that never overflow the native stack.
//!
//! JavaScript recurses on V8's call stack: `JSON.stringify`, `structuredClone`, chord's `copyJson` and every recursive
//! copy or comparison of a value nested deeper than the stack holds throws `RangeError: Maximum call stack size
//! exceeded`, which the caller catches or which fails the call. A Rust recursion that runs out of stack aborts the
//! whole process instead. So code that walks a value from a model, a tool or the wire does one of two things:
//!
//! - Where JavaScript throws, it refuses a value nested more than [`MAX_DEPTH`] levels deep with [`StackOverflow`],
//!   found without recursion by [`deeper_than`] or [`check_depth`], before it copies or writes the value.
//! - Every recursive walk adds stack as it nests ([`grow`]), and a value that may nest deeply is dropped with
//!   [`drop_deep`] or held in a [`DropDeep`], since `serde_json::Value`'s own drop recurses.
//! - A value or text read into a typed `T` goes through [`from_value`] or [`crate::from_str`], which read a deep one
//!   on a stack sized for its depth, so serde's recursion and the drops of members `T` ignores or abandons on an
//!   error fit. That stack is at most [`MAX_READ_STACK`]: a value or text nested deeper than [`MAX_READ_DEPTH`]
//!   levels is refused with [`StackOverflow`], as is one whose stack the system does not give.
//! - A type that holds a deep value compares it with [`eq_value`] and formats it with [`DebugJson`], since `Value`'s
//!   own `PartialEq` and `Debug` recurse. [`DropDeep`] does all of this for a value it holds.
//!
//! Node 24 runs out of stack at 6,035 nested arrays in `JSON.stringify` and 3,192 in `structuredClone` (with an
//! otherwise empty stack; less inside the Harness). pi-schema found its walks ran out at 1,171 levels, so the limit
//! sits below every one of them: a value Rust accepts works in the TypeScript pi too. A value nested between this limit
//! and Node's, which depends on the stack in use, Rust refuses where Node may not; one nested deeper than Node's limit
//! fails in both.

use std::fmt;

use serde_json::Value;

/// How many arrays and objects a value may nest inside one another before a walk that JavaScript does recursively fails
/// with [`StackOverflow`].
pub const MAX_DEPTH: usize = 1_000;

/// The stack a step of a recursive walk needs before the next step: a clone, a comparison or a JSON text of a value
/// at most [`MAX_DEPTH`] deep, or the closures of one schema level.
const RED_ZONE: usize = 512 * 1024;

/// The size of each stack segment a walk adds when the thread's stack runs low.
const STACK_SEGMENT: usize = 4 * 1024 * 1024;

/// JavaScript's `RangeError: Maximum call stack size exceeded`: a value nested more than [`MAX_DEPTH`] levels deep
/// where JavaScript walks it recursively.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StackOverflow;

impl StackOverflow {
    /// The error's name, as JavaScript's `error.name` gives it.
    pub fn name(&self) -> &'static str {
        "RangeError"
    }
}

impl fmt::Display for StackOverflow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Maximum call stack size exceeded")
    }
}

impl std::error::Error for StackOverflow {}

/// Runs `f` on a stack with room for it, adding a segment when the thread's stack runs low. Walks whose depth the
/// value bounds need no limit, only the stack.
pub fn grow<R>(f: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(RED_ZONE, STACK_SEGMENT, f)
}

/// The stack one level of serde's recursion over a value needs at most: a `T`'s visitors reading a `Value` member or
/// text (1.4 KiB measured in a debug build for `serde_json::from_value`, under 0.5 KiB in a release build), with room
/// for internally tagged enums, which buffer the value once more.
const STACK_PER_LEVEL: usize = 4 * 1024;

/// How deep a value may nest before [`from_value`] and [`crate::from_str`] read it on a stack of its own.
const SHALLOW: usize = 64;

/// The most stack [`from_value`] and [`crate::from_str`] reserve for a deep value: 512 MiB of address space, whose
/// pages are committed only as the walk touches them.
pub const MAX_READ_STACK: usize = 512 * 1024 * 1024;

/// How deep a value or text [`from_value`] and [`crate::from_str`] read: as many levels as [`MAX_READ_STACK`] holds,
/// 130,944. `JSON.parse` reads any depth, but nearly every use of such a value in JavaScript (`JSON.stringify`,
/// `structuredClone`, `copyJson`, a recursive check) throws `RangeError` long before this depth (see the module docs),
/// so a deeper one is refused with that error here.
pub const MAX_READ_DEPTH: usize = (MAX_READ_STACK - RED_ZONE) / STACK_PER_LEVEL;

/// Runs `f`, a walk that recurses once per level of a value or text nested `depth` levels deep, on a stack with room
/// for all of them: the thread's own when it has that room, else a new one of that size. The new stack's pages are
/// committed only as the walk touches them.
///
/// `Err(StackOverflow)` without running `f` for a depth past [`MAX_READ_DEPTH`], or when the system refuses the
/// stack's address space (stacker panics then, before it runs `f`; a panic of `f` itself goes on unwinding).
pub(crate) fn on_stack_for<R>(depth: usize, f: impl FnOnce() -> R) -> Result<R, StackOverflow> {
    if depth <= SHALLOW {
        return Ok(f());
    }
    if depth > MAX_READ_DEPTH {
        return Err(StackOverflow);
    }
    let size = depth * STACK_PER_LEVEL + RED_ZONE;
    let started = std::cell::Cell::new(false);
    let grown = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        stacker::maybe_grow(size, size, || {
            started.set(true);
            f()
        })
    }));
    match grown {
        Ok(result) => Ok(result),
        Err(_) if !started.get() => Err(StackOverflow),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// How many arrays and objects `value` nests inside one another, found without recursion.
pub fn depth_of(value: &Value) -> usize {
    let Some(root) = children(value) else {
        return 0;
    };
    let mut deepest = 1;
    let mut stack = vec![root];
    while let Some(top) = stack.last_mut() {
        match top.next() {
            Some(child) => {
                if let Some(grandchildren) = children(child) {
                    stack.push(grandchildren);
                    deepest = deepest.max(stack.len());
                }
            }
            None => {
                stack.pop();
            }
        }
    }
    deepest
}

/// `serde_json::from_value` for a value from the wire, which may nest deeper than serde's recursion and `Value`'s
/// own drop fit on the thread's stack. A deep value is read borrowed, so the members `T` ignores are not dropped
/// recursively, on a stack sized for its depth (`on_stack_for`), and then dropped with [`drop_deep`]. A `T` that
/// keeps a deep member is the caller's to drop with [`drop_deep`] or [`DropDeep`].
///
/// A value nested more than [`MAX_READ_DEPTH`] levels deep fails with "Maximum call stack size exceeded".
pub fn from_value<T: serde::de::DeserializeOwned>(value: Value) -> serde_json::Result<T> {
    if !deeper_than(&value, SHALLOW) {
        return serde_json::from_value(value);
    }
    let result = on_stack_for(depth_of(&value), || {
        <T as serde::Deserialize>::deserialize(&value)
    })
    .unwrap_or_else(|overflow| Err(serde::de::Error::custom(overflow)));
    drop_deep(value);
    result
}

/// Whether `value` nests more than `limit` arrays and objects inside one another, found without recursion.
pub fn deeper_than(value: &Value, limit: usize) -> bool {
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

/// `Err(StackOverflow)` for a value nested more than [`MAX_DEPTH`] levels deep: where JavaScript's `JSON.stringify`,
/// `copyJson` or `structuredClone` of it throws.
pub fn check_depth(value: &Value) -> Result<(), StackOverflow> {
    if deeper_than(value, MAX_DEPTH) {
        Err(StackOverflow)
    } else {
        Ok(())
    }
}

/// The members of an array or object.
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

/// A copy of `value` that adds stack as it nests, where `Value::clone` would overflow the thread's stack.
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

/// A copy of an object that adds stack as it nests, as [`clone_value`].
pub fn clone_object(members: &serde_json::Map<String, Value>) -> serde_json::Map<String, Value> {
    members
        .iter()
        .map(|(key, value)| (key.clone(), clone_value(value)))
        .collect()
}

/// `a == b` for two values, found without recursion: `Value`'s own `PartialEq` recurses once per level and a deep
/// value would overflow the stack. Objects compare as `Map`'s `PartialEq` does, by their members whatever the order.
pub fn eq_value(a: &Value, b: &Value) -> bool {
    let mut pending = vec![(a, b)];
    while let Some(pair) = pending.pop() {
        match pair {
            (Value::Array(a), Value::Array(b)) => {
                if a.len() != b.len() {
                    return false;
                }
                pending.extend(a.iter().zip(b));
            }
            (Value::Object(a), Value::Object(b)) => {
                if a.len() != b.len() {
                    return false;
                }
                for (key, a) in a {
                    match b.get(key) {
                        Some(b) => pending.push((a, b)),
                        None => return false,
                    }
                }
            }
            (Value::Array(_) | Value::Object(_), _) | (_, Value::Array(_) | Value::Object(_)) => {
                return false;
            }
            (a, b) => {
                if a != b {
                    return false;
                }
            }
        }
    }
    true
}

/// [`eq_value`] of two objects.
pub fn eq_object(a: &serde_json::Map<String, Value>, b: &serde_json::Map<String, Value>) -> bool {
    a.len() == b.len()
        && a.iter()
            .all(|(key, a)| b.get(key).is_some_and(|b| eq_value(a, b)))
}

/// How many levels of a value [`DebugJson`] prints.
const DEBUG_DEPTH: usize = 64;

/// A value's `Debug` as `Value`'s own writes it, `Array [...]` and `Object {...}`, to `DEBUG_DEPTH` levels:
/// deeper arrays and objects that are not empty print as `Array [..]` and `Object {..}`. `Value`'s own `Debug`
/// recurses once per level, and a deep value would overflow the stack in a log line, an error or a failed assertion.
#[derive(Clone, Copy)]
pub struct DebugJson<'v>(pub &'v Value);

/// [`DebugJson`] of an object, as `Map`'s own `Debug` writes it: `{"key": ...}`.
#[derive(Clone, Copy)]
pub struct DebugObject<'v>(pub &'v serde_json::Map<String, Value>);

/// A value printed with the levels below it left.
struct DebugLevel<'v>(&'v Value, usize);

/// An object's members printed with the levels below it left.
struct DebugMembers<'v>(&'v serde_json::Map<String, Value>, usize);

impl fmt::Debug for DebugJson<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&DebugLevel(self.0, DEBUG_DEPTH), f)
    }
}

impl fmt::Debug for DebugObject<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&DebugMembers(self.0, DEBUG_DEPTH), f)
    }
}

impl fmt::Debug for DebugLevel<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let DebugLevel(value, levels) = *self;
        match value {
            Value::Array(items) => {
                f.write_str("Array ")?;
                if levels == 0 && !items.is_empty() {
                    return f.write_str("[..]");
                }
                f.debug_list()
                    .entries(
                        items
                            .iter()
                            .map(|item| DebugLevel(item, levels.saturating_sub(1))),
                    )
                    .finish()
            }
            Value::Object(members) => {
                f.write_str("Object ")?;
                fmt::Debug::fmt(&DebugMembers(members, levels), f)
            }
            leaf => fmt::Debug::fmt(leaf, f),
        }
    }
}

impl fmt::Debug for DebugMembers<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let DebugMembers(members, levels) = *self;
        if levels == 0 && !members.is_empty() {
            return f.write_str("{..}");
        }
        f.debug_map()
            .entries(
                members
                    .iter()
                    .map(|(key, value)| (key, DebugLevel(value, levels.saturating_sub(1)))),
            )
            .finish()
    }
}

/// A JSON value or object that [`DropDeep`] can hold: what it needs to drop, copy, compare, format and measure one
/// without recursion.
pub trait DeepJson: Default {
    /// Drops it, freeing nested values from a heap stack instead of the call stack.
    fn drop_deep(self);
    /// Copies it without recursion.
    fn clone_deep(&self) -> Self;
    /// Compares it with `other` without recursion.
    fn eq_deep(&self, other: &Self) -> bool;
    /// Formats it as `Debug` does, without recursion.
    fn fmt_deep(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;
    /// Whether it nests more than `limit` arrays and objects inside one another, itself included.
    fn deeper_than(&self, limit: usize) -> bool;
}

impl DeepJson for Value {
    fn drop_deep(self) {
        drop_deep(self);
    }

    fn clone_deep(&self) -> Value {
        clone_value(self)
    }

    fn eq_deep(&self, other: &Value) -> bool {
        eq_value(self, other)
    }

    fn fmt_deep(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&DebugJson(self), f)
    }

    fn deeper_than(&self, limit: usize) -> bool {
        deeper_than(self, limit)
    }
}

impl DeepJson for serde_json::Map<String, Value> {
    fn drop_deep(self) {
        drop_deep(Value::Object(self));
    }

    fn clone_deep(&self) -> Self {
        clone_object(self)
    }

    fn eq_deep(&self, other: &Self) -> bool {
        eq_object(self, other)
    }

    fn fmt_deep(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&DebugObject(self), f)
    }

    fn deeper_than(&self, limit: usize) -> bool {
        limit == 0 || self.values().any(|member| deeper_than(member, limit - 1))
    }
}

/// A value (or, as `DropDeep<Map<String, Value>>`, an object) that is dropped with [`drop_deep`]: for a value from
/// the wire, which may nest deeper than `Value`'s own drop fits on the stack, held in a scope that many paths leave
/// or in a field. It also clones, compares and formats without recursion ([`clone_value`], [`eq_value`],
/// [`DebugJson`]), so a type that holds one may derive those.
///
/// It serializes as the value it holds, and fails with [`StackOverflow`] for one nested more than [`MAX_DEPTH`] levels
/// deep, where JavaScript's `JSON.stringify` of it throws and serde's recursion would overflow the stack.
#[derive(Default)]
pub struct DropDeep<T: DeepJson = Value>(pub T);

impl<T: DeepJson> PartialEq for DropDeep<T> {
    fn eq(&self, other: &DropDeep<T>) -> bool {
        self.0.eq_deep(&other.0)
    }
}

impl<T: DeepJson> fmt::Debug for DropDeep<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct Inner<'a, T: DeepJson>(&'a T);
        impl<T: DeepJson> fmt::Debug for Inner<'_, T> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt_deep(f)
            }
        }
        f.debug_tuple("DropDeep").field(&Inner(&self.0)).finish()
    }
}

impl<T: DeepJson> Clone for DropDeep<T> {
    /// A copy made with [`clone_value`].
    fn clone(&self) -> DropDeep<T> {
        DropDeep(self.0.clone_deep())
    }
}

impl<T: DeepJson> DropDeep<T> {
    /// The value, which the caller then drops with [`drop_deep`] if it may nest deeply.
    pub fn into_inner(mut self) -> T {
        std::mem::take(&mut self.0)
    }
}

impl<T: DeepJson> std::ops::Deref for DropDeep<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: DeepJson> std::ops::DerefMut for DropDeep<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T: DeepJson> Drop for DropDeep<T> {
    fn drop(&mut self) {
        std::mem::take(&mut self.0).drop_deep();
    }
}

impl<T: DeepJson> From<T> for DropDeep<T> {
    fn from(value: T) -> DropDeep<T> {
        DropDeep(value)
    }
}

impl<T: DeepJson + serde::Serialize> serde::Serialize for DropDeep<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0.deeper_than(MAX_DEPTH) {
            return Err(serde::ser::Error::custom(StackOverflow));
        }
        self.0.serialize(serializer)
    }
}

impl<'de, T: DeepJson + serde::Deserialize<'de>> serde::Deserialize<'de> for DropDeep<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(DropDeep)
    }
}

fn is_leaf(value: &Value) -> bool {
    !matches!(value, Value::Array(_) | Value::Object(_))
}

/// Drops `value` without recursion, where `Value`'s own drop recurses once per level and a deep value would overflow
/// the stack.
pub fn drop_deep(value: Value) {
    match &value {
        Value::Array(elements) if elements.iter().all(is_leaf) => return,
        Value::Object(members) if members.values().all(is_leaf) => return,
        Value::Array(_) | Value::Object(_) => {}
        _ => return,
    }
    let mut stack = vec![value];
    while let Some(mut value) = stack.pop() {
        match &mut value {
            Value::Array(elements) => {
                stack.extend(elements.drain(..).filter(|value| !is_leaf(value)))
            }
            Value::Object(members) => stack.extend(
                std::mem::take(members)
                    .into_iter()
                    .map(|(_, member)| member)
                    .filter(|value| !is_leaf(value)),
            ),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// `depth` arrays inside one another, built without recursion.
    fn nested_arrays(depth: usize) -> Value {
        let mut value = json!([]);
        for _ in 1..depth {
            value = Value::Array(vec![value]);
        }
        value
    }

    #[test]
    fn depth_counts_nested_containers() {
        assert!(!deeper_than(&json!(1), 0));
        assert!(!deeper_than(&json!([]), 1));
        assert!(deeper_than(&json!([[]]), 1));
        assert!(deeper_than(&json!({ "a": [1, { "b": {} }] }), 3));
        assert!(!deeper_than(&json!({ "a": [1, { "b": {} }] }), 4));
        assert_eq!(check_depth(&nested_arrays(MAX_DEPTH)), Ok(()));
        assert_eq!(
            check_depth(&nested_arrays(MAX_DEPTH + 1)),
            Err(StackOverflow)
        );
        assert_eq!(
            StackOverflow.to_string(),
            "Maximum call stack size exceeded"
        );
    }

    #[test]
    fn a_value_nested_100_000_levels_is_cloned_written_and_dropped_without_overflowing() {
        let deep = nested_arrays(100_000);
        let copy = clone_value(&deep);
        let text = crate::stringify(&copy);
        assert_eq!(text.len(), 200_000);
        assert_eq!(crate::try_stringify(&copy), Err(StackOverflow));
        drop_deep(copy);
        drop_deep(deep);
    }

    /// Runs `f` on a thread with a 2 MiB stack, the size of a tokio worker's.
    fn on_small_stack(f: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn values_nested_100_000_levels_deep_compare_and_format_without_overflowing() {
        on_small_stack(|| {
            let object = |value: Value| {
                let mut members = serde_json::Map::new();
                members.insert("a".to_owned(), value);
                DropDeep(Value::Object(members))
            };
            let deep = object(nested_arrays(100_000));
            let same = deep.clone();
            assert_eq!(deep, same);
            let mut differs = json!([1]);
            for _ in 1..100_000 {
                differs = Value::Array(vec![differs]);
            }
            let other = object(differs);
            assert_ne!(deep, other);
            assert!(!eq_value(&json!({ "a": 1 }), &json!({ "b": 1 })));
            assert!(eq_value(
                &json!({ "a": 1, "b": [2] }),
                &json!({ "b": [2], "a": 1 })
            ));
            let printed = format!("{deep:?}");
            assert!(printed.starts_with("DropDeep(Object {\"a\": Array [Array ["));
            assert!(printed.ends_with(&format!("Array [..]{}}})", "]".repeat(DEBUG_DEPTH - 1))));
            assert_eq!(printed.matches("Array [").count(), DEBUG_DEPTH);
            let pretty = format!("{deep:#?}");
            assert!(pretty.contains("Array [..]"));
            let result = std::panic::catch_unwind(|| assert_eq!(deep, other));
            assert!(result.is_err());
        });
    }

    /// What lets a type keep a value checked against [`MAX_DEPTH`] in a plain `Value`: `Value`'s own recursive
    /// clone, comparison, `Debug` and drop of a value that deep fit on a 2 MiB stack.
    #[test]
    fn a_value_nested_max_depth_levels_uses_values_own_impls_on_a_2_mib_stack() {
        on_small_stack(|| {
            let mut deep = json!({ "a": 1 });
            for _ in 1..MAX_DEPTH {
                deep = Value::Array(vec![deep]);
            }
            assert!(!deeper_than(&deep, MAX_DEPTH));
            let copy = deep.clone();
            assert!(copy == deep);
            assert!(format!("{copy:?}").len() > MAX_DEPTH);
            assert!(format!("{copy:#?}").len() > MAX_DEPTH);
            drop(copy);
            drop(deep);
        });
    }

    #[test]
    fn debug_json_writes_a_shallow_value_as_value_does() {
        let value = json!({ "a": [1, "x", null, true, { "b": [] }], "c": {} });
        assert_eq!(format!("{:?}", DebugJson(&value)), format!("{value:?}"));
        assert_eq!(format!("{:#?}", DebugJson(&value)), format!("{value:#?}"));
        let object = value.as_object().unwrap();
        assert_eq!(format!("{:?}", DebugObject(object)), format!("{object:?}"));
    }

    #[test]
    fn reading_a_value_or_text_nested_past_the_read_limit_fails_with_a_range_error() {
        on_small_stack(|| {
            let depth = MAX_READ_DEPTH + 1;
            let text = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
            let error = crate::from_str::<Value>(&text).unwrap_err();
            assert_eq!(error.to_string(), "Maximum call stack size exceeded");
            let read: Value = crate::from_str(&text[1..text.len() - 1]).unwrap();
            assert_eq!(depth_of(&read), MAX_READ_DEPTH);
            let error = from_value::<Value>(Value::Array(vec![read])).unwrap_err();
            assert_eq!(error.to_string(), "Maximum call stack size exceeded");
        });
    }
}
