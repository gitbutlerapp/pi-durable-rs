//! Port of packages/chord/src/delta/pending.ts at upstream 0b251093e.
//!
//! early: needed by chord-watch (`Watch` folds its pending frames here). Task chord-delta-pending owns this file and
//! ports its tests; this port covers the whole upstream file.
//!
//! Deviations from upstream:
//! - A batch is an `Arc<[Op]>`, the batch kept by reference in the `batch` state and handed back by `take()` as the
//!   same allocation. Ops are owned values, so "received op arrays and tuples are never mutated" holds by type: a fold
//!   clones the ops it keeps.
//! - The leaf index is keyed by the path itself instead of its `JSON.stringify` text. Both are injective; a path with
//!   the index `1` and one with the key `"1"` are different keys here and may share one upstream, which the doc comment
//!   of `pathKey` says does not matter.
//! - `take()` on an empty queue returns an empty batch of its own instead of the shared `NO_OPS` object.
//! - An append that merges into a pending append extends that op's text in place instead of making a new tuple. The
//!   pending op is the queue's own clone, never a received one, and a JavaScript string concatenation is a rope that
//!   costs O(1), so copying the text on every merge would make a stream of appends quadratic here.

// The pending queue: the ops a slow consumer of one state has not taken yet, folded while they wait.

use std::collections::HashMap;
use std::sync::Arc;

use super::{Json, Op, Path};

/// What [`PendingOps::take`] hands over: the pending ops, folded, or `replace` after an overflow, which the owner of
/// the queue turns into a root replacement with the current value.
#[derive(Debug, Clone, PartialEq)]
pub enum PendingTake {
    Ops(Arc<[Op]>),
    Replace,
}

/// Pending ops past which only "replace with the current value" stays pending.
pub const MAX_PENDING_OPS: usize = 10_000;

struct Folding {
    /// Owned by the queue until `take()` hands it over; never one of the received op arrays.
    ops: Vec<Op>,
    /// Path to the position of the last pending leaf op on that path. Points at leaf ops only: an append, or a set of
    /// a primitive.
    leaves: HashMap<Path, usize>,
}

enum State {
    Empty,
    /// One batch, kept by reference: a consumer that keeps up never pays for folding.
    Batch(Arc<[Op]>),
    Folding(Folding),
    /// Overflowed: nothing more accumulates until `take()` or a batch that starts with `r`.
    Replace,
}

/// Pending ops of one state for one consumer, in order and raw (never encoded while they wait). `r` drops everything
/// before it. A leaf op merges into the last pending leaf op on the same path (`a` + `a` joined, `s` replaces `s` or
/// `a`, `a` after a string `s` appends into it); any other op clears the leaf index. Leaf ops on different paths
/// commute, except after an ancestor primitive `s`, after which the descendant cannot be written until a structural op
/// clears the index. Past [`MAX_PENDING_OPS`] only "replace with the current value" stays pending.
///
/// Ops are only those of Delta's tracker, `diffRevisions()` and `appendText()`; received op arrays and tuples are never
/// mutated (they feed other consumers too), a merge makes a new tuple.
pub struct PendingOps {
    state: State,
}

impl Default for PendingOps {
    fn default() -> Self {
        Self::new()
    }
}

impl PendingOps {
    pub fn new() -> Self {
        Self {
            state: State::Empty,
        }
    }

    /// Queue the ops of one commit.
    pub fn push(&mut self, ops: &Arc<[Op]>) {
        let Some(first) = ops.first() else {
            return;
        };
        // A batch that starts with `r` (the tracker's and `diffRevisions()`'s only place for it) drops everything
        // pending, also an overflow, and is kept as received.
        if matches!(first, Op::Replace(_)) {
            self.state = State::Batch(ops.clone());
            return;
        }
        match &mut self.state {
            State::Empty => {
                self.state = State::Batch(ops.clone());
            }
            State::Batch(batch) => {
                let batch = batch.clone();
                let mut folding = Folding {
                    ops: Vec::new(),
                    leaves: HashMap::new(),
                };
                let overflowed = !fold(&batch, &mut folding) || !fold(ops, &mut folding);
                self.state = if overflowed {
                    State::Replace
                } else {
                    State::Folding(folding)
                };
            }
            State::Folding(folding) => {
                if !fold(ops, folding) {
                    self.state = State::Replace;
                }
            }
            State::Replace => {}
        }
    }

    /// Pending ops after folding; 1 once overflowed (the replacement the owner sends). One batch is counted as
    /// received, so a single commit larger than [`MAX_PENDING_OPS`] counts in full until a second one arrives and
    /// overflows.
    pub fn size(&self) -> usize {
        match &self.state {
            State::Empty => 0,
            State::Batch(ops) => ops.len(),
            State::Folding(folding) => folding.ops.len(),
            State::Replace => 1,
        }
    }

    /// Hand over everything pending and start empty.
    pub fn take(&mut self) -> PendingTake {
        match std::mem::replace(&mut self.state, State::Empty) {
            State::Empty => PendingTake::Ops(Arc::from([])),
            State::Batch(ops) => PendingTake::Ops(ops),
            State::Folding(folding) => PendingTake::Ops(folding.ops.into()),
            State::Replace => PendingTake::Replace,
        }
    }
}

/// Fold `ops` into `folding`; false once the queue overflowed (the caller then switches to `replace`).
fn fold(ops: &[Op], folding: &mut Folding) -> bool {
    for op in ops {
        match op {
            Op::Replace(_) => {
                folding.ops.clear();
                folding.leaves.clear();
            }
            Op::Append(..) => {
                if merge_leaf(op, folding) {
                    continue;
                }
            }
            Op::Set(_, value) => {
                if is_primitive(value) {
                    if merge_leaf(op, folding) {
                        continue;
                    }
                } else if !folding.leaves.is_empty() {
                    folding.leaves.clear();
                }
            }
            _ => {
                if !folding.leaves.is_empty() {
                    folding.leaves.clear();
                }
            }
        }
        folding.ops.push(op.clone());
        if folding.ops.len() > MAX_PENDING_OPS {
            return false;
        }
    }
    true
}

fn is_primitive(value: &Json) -> bool {
    !value.is_container()
}

/// Merge the leaf op `op` into the last pending leaf op on its path, or index it as that op at the position it is
/// about to be pushed to. True when merged.
fn merge_leaf(op: &Op, folding: &mut Folding) -> bool {
    let key = path_key(op);
    if let Some(&at) = folding.leaves.get(key) {
        // The index points at leaf ops only.
        if let (Op::Append(_, previous), Op::Append(_, text)) = (&mut folding.ops[at], op) {
            previous.push_str(text);
            return true;
        }
        if let Some(merged) = merge(&folding.ops[at], op) {
            folding.ops[at] = merged;
            return true;
        }
    }
    folding.leaves.insert(key.clone(), folding.ops.len());
    false
}

/// The key of a leaf op's path in the leaf index. Injective, as merging two distinct paths would lose a write:
/// `["a.b"]` and `["a", "b"]` are different keys.
fn path_key(op: &Op) -> &Path {
    op.path().expect("a leaf op has a path")
}

/// `next` folded into `previous` (same path), or `None` when they do not fold.
fn merge(previous: &Op, next: &Op) -> Option<Op> {
    match (previous, next) {
        (_, Op::Set(..)) => Some(next.clone()),
        (Op::Append(path, previous), Op::Append(_, text)) => {
            Some(Op::Append(path.clone(), format!("{previous}{text}")))
        }
        // Only a string set takes an append; the tracker never appends to another primitive.
        (Op::Set(path, Json::String(previous)), Op::Append(_, text)) => {
            let mut merged = previous.clone();
            merged.push_str(text);
            Some(Op::Set(path.clone(), Json::String(merged)))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delta::Seg;

    fn set(key: &str, value: f64) -> Op {
        Op::Set(vec![Seg::from(key)], Json::from(value))
    }

    fn append(key: &str, text: &str) -> Op {
        Op::Append(vec![Seg::from(key)], text.to_owned())
    }

    #[test]
    fn keeps_a_lone_batch_by_reference_and_folds_two() {
        let mut pending = PendingOps::new();
        let first: Arc<[Op]> = Arc::from(vec![set("n", 1.0), append("t", "a")]);
        pending.push(&first);
        let PendingTake::Ops(taken) = pending.take() else {
            panic!("expected ops");
        };
        assert!(Arc::ptr_eq(&taken, &first));

        pending.push(&first);
        pending.push(&Arc::from(vec![set("n", 2.0), append("t", "b")]));
        assert_eq!(pending.size(), 2);
        assert_eq!(
            pending.take(),
            PendingTake::Ops(Arc::from(vec![set("n", 2.0), append("t", "ab")]))
        );
        assert_eq!(pending.take(), PendingTake::Ops(Arc::from([])));
    }

    #[test]
    fn replaces_past_the_cap_until_a_root_replacement() {
        let mut pending = PendingOps::new();
        for index in 0..=MAX_PENDING_OPS {
            pending.push(&Arc::from(vec![Op::Set(
                vec![Seg::Index(index)],
                Json::from(1.0),
            )]));
        }
        assert_eq!(pending.size(), 1);
        pending.push(&Arc::from(vec![set("n", 1.0)]));
        assert_eq!(pending.take(), PendingTake::Replace);
        pending.push(&Arc::from(vec![set("n", 1.0)]));
        pending.push(&Arc::from(vec![Op::Replace(Json::from(2.0))]));
        assert_eq!(
            pending.take(),
            PendingTake::Ops(Arc::from(vec![Op::Replace(Json::from(2.0))]))
        );
    }
}
