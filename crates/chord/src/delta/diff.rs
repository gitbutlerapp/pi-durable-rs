//! Port of packages/chord/src/delta/diff.ts at upstream 0b251093e.
//!
//! early: needed by chord-delta-core (delta-op-text-retention.test.ts calls `diffRevisions`, and the early tracker
//! diffs its draft with `diff_value`). Task chord-delta-diff owns this file and finishes it.
//!
//! Ported: `emitOperation` with its 4,096-op overflow, `emitSet`, `equalJson`, `emitString`, `diffObject`,
//! `diffValue` and `diffRevisions`'s overflow fallback.
//! Not ported: `permutation`, `lcsMatches`, `semanticallyAligned`, `identitySubsequence`, `greedyIdentityAnchors`,
//! `identityAnchors`, `processArrayMatches`, `diffArrayRegion`, `shifted`, `sameRun`, `jsonCost`, `operationCost` and
//! the cost check in `diffRevisions`: task chord-delta-diff ports them. Until then `diff_array` keeps the common
//! prefix and suffix, diffs equal-length middles item by item, and splices the rest; the ops replay to the same value
//! but are not upstream's.
//! Deviation: `diff_value` takes an `appended` hook, the early tracker's way to emit an `appendText()` record without
//! comparing the strings; `diff_revisions` passes none.

use std::sync::Arc;

use super::{Json, JsonObject, Op, Seg, overlap, owned_slice};

const DEFAULT_OVERLAP_SCAN: usize = 65_536;
const MAX_DELTA_OPERATIONS: usize = 4_096;

/// The ops of one diff, and whether it overflowed `MAX_DELTA_OPERATIONS` (upstream's `overflowedBatches`).
#[derive(Default)]
pub(crate) struct Operations {
    pub(crate) ops: Vec<Op>,
    pub(crate) overflowed: bool,
}

/// The text an `appendText()` record appended to the string `before` at `path`, if it holds one for exactly that
/// string.
pub(crate) type Appended<'a> = &'a dyn Fn(&[Seg], &Arc<str>) -> Option<String>;

fn emit_operation(operations: &mut Operations, operation: Op) {
    if operations.overflowed {
        return;
    }
    if operations.ops.len() >= MAX_DELTA_OPERATIONS {
        operations.overflowed = true;
        return;
    }
    operations.ops.push(operation);
}

fn emit_set(path: &[Seg], value: &Json, operations: &mut Operations) {
    if path.is_empty() {
        emit_operation(operations, Op::Replace(value.clone()));
    } else {
        emit_operation(operations, Op::Set(path.to_vec(), value.clone()));
    }
}

/// Deep equality; object member order does not count.
pub(crate) fn equal_json(left: &Json, right: &Json) -> bool {
    left == right
}

// O(length): comparing two revisions reads both strings. A writer that knows what it appended records it with
// appendText() instead of diffing.
fn emit_string(before: &str, after: &str, path: &[Seg], operations: &mut Operations) {
    if before == after {
        return;
    }
    if after.len() > before.len() && after.starts_with(before) {
        emit_operation(
            operations,
            Op::Append(path.to_vec(), after[before.len()..].to_owned()),
        );
        return;
    }
    let shared = overlap(before, after, DEFAULT_OVERLAP_SCAN);
    if shared == 0 {
        emit_operation(operations, Op::Set(path.to_vec(), Json::from(after)));
        return;
    }
    let before_length = pi_js::utf16_len(before);
    emit_operation(operations, Op::Trim(path.to_vec(), before_length - shared));
    if pi_js::utf16_len(after) > shared {
        emit_operation(
            operations,
            Op::Append(path.to_vec(), owned_slice(after, shared, None)),
        );
    }
}

fn same_value(left: &Json, right: &Json) -> bool {
    left.same(right) || equal_json(left, right)
}

/// Early stand-in for upstream's `diffArray` (see the header).
fn diff_array(
    before: &[Json],
    after: &[Json],
    path: &[Seg],
    operations: &mut Operations,
    appended: Appended<'_>,
) {
    if before == after {
        return;
    }
    let mut prefix = 0;
    while prefix < before.len()
        && prefix < after.len()
        && same_value(&before[prefix], &after[prefix])
    {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < before.len() - prefix
        && suffix < after.len() - prefix
        && same_value(
            &before[before.len() - 1 - suffix],
            &after[after.len() - 1 - suffix],
        )
    {
        suffix += 1;
    }
    let before_end = before.len() - suffix;
    let after_end = after.len() - suffix;
    if before_end - prefix == after_end - prefix {
        for index in prefix..before_end {
            let mut item = path.to_vec();
            item.push(Seg::Index(index));
            diff_value(&before[index], &after[index], &item, operations, appended);
        }
        return;
    }
    emit_operation(
        operations,
        Op::Splice(
            path.to_vec(),
            prefix,
            before_end - prefix,
            after[prefix..after_end].to_vec(),
        ),
    );
}

fn diff_object(
    before: &JsonObject,
    after: &JsonObject,
    path: &[Seg],
    operations: &mut Operations,
    appended: Appended<'_>,
) {
    let reserved = |key: &String| super::is_reserved(key);
    if before.keys().any(reserved) || after.keys().any(reserved) {
        if before != after {
            emit_set(path, &Json::object(after.clone()), operations);
        }
        return;
    }
    for (key, value) in after {
        if operations.overflowed {
            return;
        }
        let mut child = path.to_vec();
        child.push(Seg::Key(key.clone()));
        match before.get(key) {
            Some(previous) => diff_value(previous, value, &child, operations, appended),
            None => emit_set(&child, value, operations),
        }
    }
    for key in before.keys() {
        if operations.overflowed {
            return;
        }
        if !after.contains_key(key) {
            let mut child = path.to_vec();
            child.push(Seg::Key(key.clone()));
            emit_operation(operations, Op::Delete(child));
        }
    }
}

pub(crate) fn diff_value(
    before: &Json,
    after: &Json,
    path: &[Seg],
    operations: &mut Operations,
    appended: Appended<'_>,
) {
    if before.same(after) || operations.overflowed {
        return;
    }
    match (before, after) {
        (Json::String(previous), Json::String(next)) if !path.is_empty() => {
            if Arc::ptr_eq(previous, next) {
                return;
            }
            match appended(path, previous) {
                Some(text) if !text.is_empty() => {
                    emit_operation(operations, Op::Append(path.to_vec(), text))
                }
                Some(_) => {}
                None => emit_string(previous, next, path, operations),
            }
        }
        (Json::Array(previous), Json::Array(next)) => {
            diff_array(previous, next, path, operations, appended)
        }
        (Json::Object(previous), Json::Object(next)) => {
            diff_object(previous, next, path, operations, appended)
        }
        _ if before == after => {}
        _ => emit_set(path, after, operations),
    }
}

/// The ops that turn the revision `before` into `after`.
pub fn diff_revisions(before: &Json, after: &Json) -> Vec<Op> {
    let mut operations = Operations::default();
    diff_value(before, after, &[], &mut operations, &|_, _| None);
    if operations.overflowed {
        return vec![Op::Replace(after.clone())];
    }
    operations.ops
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::delta::apply_immutable;

    #[test]
    fn diffs_strings_objects_and_arrays_into_ops_that_replay() {
        let before = Json::from(
            json!({ "text": "abcdef", "gone": 1, "rows": [1, 2, 3], "same": { "n": 1 } }),
        );
        let after = Json::from(
            json!({ "text": "defxyz", "rows": [1, 9, 3, 4], "same": { "n": 1 }, "new": true }),
        );
        let ops = diff_revisions(&before, &after);
        assert_eq!(apply_immutable(&before, &ops).unwrap(), after);
        assert!(ops.contains(&Op::Trim(vec![Seg::from("text")], 3)));
        assert!(ops.contains(&Op::Delete(vec![Seg::from("gone")])));
        assert!(diff_revisions(&before, &before.clone()).is_empty());
    }
}
