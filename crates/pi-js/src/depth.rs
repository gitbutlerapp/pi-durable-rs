//! How deeply JSON values may nest, and walks over them that never overflow the native stack.
//!
//! JavaScript recurses on V8's call stack: `JSON.stringify`, `structuredClone`, chord's `copyJson` and every recursive
//! copy or comparison of a value nested deeper than the stack holds throws `RangeError: Maximum call stack size
//! exceeded`, which the caller catches or which fails the call. A Rust recursion that runs out of stack aborts the
//! whole process instead. So code that walks a value from a model, a tool or the wire does one of two things:
//!
//! - Where upstream throws, it refuses a value nested more than [`MAX_DEPTH`] levels deep with [`StackOverflow`],
//!   found without recursion by [`deeper_than`] or [`check_depth`], before it copies or writes the value.
//! - Every recursive walk adds stack as it nests ([`grow`]), and a value that may nest deeply is dropped with
//!   [`drop_deep`] or held in a [`DropDeep`], since `serde_json::Value`'s own drop recurses.
//! - A value or text read into a typed `T` goes through [`from_value`] or [`crate::from_str`], which read a deep one
//!   on a stack sized for its depth, so serde's recursion and the drops of members `T` ignores or abandons on an
//!   error fit.
//!
//! Node 24 at the pin runs out of stack at 6,035 nested arrays in `JSON.stringify` and 3,192 in `structuredClone`
//! (with an otherwise empty stack; less inside the Harness). pi-schema found its walks ran out at 1,171 levels, so the
//! limit sits below every one of them: a value Rust accepts works upstream too. A value nested between this limit and
//! upstream's, which depends on the stack in use, Rust refuses where upstream may not; one nested deeper than
//! upstream's limit fails in both.

use std::fmt;

use serde_json::Value;

/// How many arrays and objects a value may nest inside one another before a walk that upstream does recursively fails
/// with [`StackOverflow`].
pub const MAX_DEPTH: usize = 1_000;

/// The stack a step of a recursive walk needs before the next step: a clone, a comparison or a JSON text of a value
/// at most [`MAX_DEPTH`] deep, or the closures of one schema level.
const RED_ZONE: usize = 512 * 1024;

/// The size of each stack segment a walk adds when the thread's stack runs low.
const STACK_SEGMENT: usize = 4 * 1024 * 1024;

/// Upstream's `RangeError: Maximum call stack size exceeded`: a value nested more than [`MAX_DEPTH`] levels deep where
/// upstream walks it recursively.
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

/// Runs `f`, a walk that recurses once per level of a value or text nested `depth` levels deep, on a stack with room
/// for all of them: the thread's own when it has that room, else a new one of that size. The new stack's pages are
/// committed only as the walk touches them.
pub(crate) fn on_stack_for<R>(depth: usize, f: impl FnOnce() -> R) -> R {
    if depth <= SHALLOW {
        return f();
    }
    let size = depth
        .saturating_mul(STACK_PER_LEVEL)
        .saturating_add(RED_ZONE);
    stacker::maybe_grow(size, size, f)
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
/// recursively, on a stack sized for its depth ([`on_stack_for`]), and then dropped with [`drop_deep`]. A `T` that
/// keeps a deep member is the caller's to drop with [`drop_deep`] or [`DropDeep`].
pub fn from_value<T: serde::de::DeserializeOwned>(value: Value) -> serde_json::Result<T> {
    if !deeper_than(&value, SHALLOW) {
        return serde_json::from_value(value);
    }
    let result = on_stack_for(depth_of(&value), || {
        <T as serde::Deserialize>::deserialize(&value)
    });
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

/// `Err(StackOverflow)` for a value nested more than [`MAX_DEPTH`] levels deep: where upstream's `JSON.stringify`,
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

/// A value that is dropped with [`drop_deep`]: for a value from the wire, which may nest deeper than `Value`'s own
/// drop fits on the stack, held in a scope that many paths leave.
#[derive(Debug, Default, PartialEq)]
pub struct DropDeep(pub Value);

impl Clone for DropDeep {
    /// A copy made with [`clone_value`].
    fn clone(&self) -> DropDeep {
        DropDeep(clone_value(&self.0))
    }
}

impl DropDeep {
    /// The value, which the caller then drops with [`drop_deep`] if it may nest deeply.
    pub fn into_inner(mut self) -> Value {
        std::mem::take(&mut self.0)
    }
}

impl std::ops::Deref for DropDeep {
    type Target = Value;

    fn deref(&self) -> &Value {
        &self.0
    }
}

impl std::ops::DerefMut for DropDeep {
    fn deref_mut(&mut self) -> &mut Value {
        &mut self.0
    }
}

impl Drop for DropDeep {
    fn drop(&mut self) {
        drop_deep(std::mem::take(&mut self.0));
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
}
