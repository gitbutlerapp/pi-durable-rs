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
//!   [`drop_deep`], since `serde_json::Value`'s own drop recurses.
//!
//! Node 24 at the pin runs out of stack at 6,035 nested arrays in `JSON.stringify` and 3,192 in `structuredClone`
//! (with an otherwise empty stack; less inside the Harness). pi-schema found its walks ran out at 1,171 levels, so the
//! limit sits below every one of them: a value Rust refuses also fails upstream, at a depth that depends on the stack
//! in use, and a value Rust accepts works upstream too, except between upstream's limit and this one, where upstream
//! may fail where Rust does not.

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

/// A value that is dropped with [`drop_deep`]: for a value from the wire, which may nest deeper than `Value`'s own
/// drop fits on the stack, held in a scope that many paths leave.
#[derive(Debug, Default)]
pub struct DropDeep(pub Value);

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
