//! Port of packages/chord/src/delta/draft.ts at upstream 0b251093e.
//!
//! Upstream's `Draft<T>` is a mapped type: the mutable, Proxy-backed view of a tracked value that a change hands out.
//! Rust has no Proxies, so a draft is an explicit handle on an overlay node of the change (PLAN.md, section 4, "Chord
//! delta"): reads return values, `at` returns the handle of a nested container, and writes go through `set`,
//! `delete`, `set_len` and the array mutators. A handle follows its container as a Proxy does: through an array
//! reorder it still names the same element. It is usable while its change is open and throws upstream's `TypeError`s
//! after it settles. The tracker (`tracker.rs`) holds the overlay and records what the writes change.
//!
//! The writes follow upstream's draft rules: placements must be strict JSON and are copied, `set` of an object key is
//! an assignment (`delete` is `obj.key = undefined`), arrays stay dense (no writes past the next index, no deletions),
//! and growing the length inserts `null`.

use std::cmp::Ordering;

use super::tracker::{self, NodeId, OverlayContext, SharedContext};
use super::{Json, Seg, TypeError};

/// A mutable transaction-scoped view of a JSON value at one node of a change.
#[derive(Clone)]
pub struct Draft {
    context: SharedContext,
    node: NodeId,
}

fn type_error(message: impl Into<String>) -> TypeError {
    TypeError {
        message: message.into(),
    }
}

impl std::fmt::Debug for Draft {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Draft").field("node", &self.node).finish()
    }
}

impl Draft {
    pub(crate) fn new(context: SharedContext, node: NodeId) -> Self {
        Self { context, node }
    }

    pub(crate) fn context(&self) -> &SharedContext {
        &self.context
    }

    pub(crate) fn node(&self) -> NodeId {
        self.node
    }

    fn with<R>(&self, run: impl FnOnce(&mut OverlayContext, NodeId) -> R) -> R {
        run(&mut self.context.lock(), self.node)
    }

    /// The current value of this handle's container.
    pub fn value(&self) -> Result<Json, TypeError> {
        self.with(tracker::node_value)
    }

    /// `draft[key]` as a value; `None` for a missing key or an index past the end.
    pub fn get(&self, key: impl Into<Seg>) -> Result<Option<Json>, TypeError> {
        let key = key.into();
        self.with(|context, node| tracker::get_value(context, node, &key))
    }

    /// `draft[key]` as a draft handle. The value there must be an object or an array.
    pub fn at(&self, key: impl Into<Seg>) -> Result<Draft, TypeError> {
        let key = key.into();
        match self.with(|context, node| tracker::get_draft(context, node, &key))? {
            Some(node) => Ok(Draft::new(self.context.clone(), node)),
            None => Err(type_error(format!("Cannot read a draft at {}", key.key()))),
        }
    }

    /// `draft[key] = value`. On an array, `key` is an index at most one past the end, or `"length"`.
    pub fn set(&self, key: impl Into<Seg>, value: impl Into<Json>) -> Result<(), TypeError> {
        let key = key.into();
        let value = value.into();
        self.with(|context, node| tracker::set_property(context, node, key, value))
    }

    /// `delete draft[key]`. Arrays cannot have holes, so deleting an element throws.
    pub fn delete(&self, key: impl Into<Seg>) -> Result<(), TypeError> {
        let key = key.into();
        self.with(|context, node| tracker::delete_property(context, node, &key))
    }

    /// The length of this array handle.
    pub fn len(&self) -> Result<usize, TypeError> {
        self.with(tracker::array_length_of)?
            .ok_or_else(|| type_error("Draft is not an array"))
    }

    pub fn is_empty(&self) -> Result<bool, TypeError> {
        self.len().map(|length| length == 0)
    }

    /// `draft.length = length`: growing inserts `null`, shrinking removes elements.
    pub fn set_len(&self, length: usize) -> Result<(), TypeError> {
        self.set("length", length)
    }

    /// `draft.push(...items)`, returning the new length.
    pub fn push(&self, items: impl IntoIterator<Item = Json>) -> Result<usize, TypeError> {
        let items = items.into_iter().collect();
        self.with(|context, node| tracker::push(context, node, items))
    }

    /// `draft.pop()`.
    pub fn pop(&self) -> Result<Option<Json>, TypeError> {
        self.with(tracker::pop)
    }

    /// `draft.shift()`.
    pub fn shift(&self) -> Result<Option<Json>, TypeError> {
        self.with(tracker::shift)
    }

    /// `draft.unshift(...items)`, returning the new length.
    pub fn unshift(&self, items: impl IntoIterator<Item = Json>) -> Result<usize, TypeError> {
        let items = items.into_iter().collect();
        self.with(|context, node| tracker::unshift(context, node, items))
    }

    /// `draft.splice(start, remove, ...items)`, returning the removed elements. Offsets clamp to the array.
    pub fn splice(
        &self,
        start: usize,
        remove: usize,
        items: impl IntoIterator<Item = Json>,
    ) -> Result<Vec<Json>, TypeError> {
        let items = items.into_iter().collect();
        self.with(|context, node| tracker::splice(context, node, start, remove, items))
    }

    /// `draft.reverse()`.
    pub fn reverse(&self) -> Result<(), TypeError> {
        self.with(tracker::reverse)
    }

    /// `draft.sort()`: orders the elements by `String(element)`, compared by UTF-16 code units.
    pub fn sort(&self) -> Result<(), TypeError> {
        self.sort_by(tracker::default_compare)
    }

    /// `draft.sort(comparator)`, with the elements' current values. The comparator runs without the change's lock,
    /// so it may use the draft.
    pub fn sort_by(
        &self,
        mut compare: impl FnMut(&Json, &Json) -> Ordering,
    ) -> Result<(), TypeError> {
        let mut input = self.with(tracker::sort_input)?;
        tracker::sort_order(&mut input, &mut compare);
        self.with(|context, node| tracker::sort_finish(context, node, input))
    }

    /// `draft.fill(value, start, end)`; a negative offset counts from the end.
    pub fn fill(
        &self,
        value: impl Into<Json>,
        start: Option<isize>,
        end: Option<isize>,
    ) -> Result<(), TypeError> {
        let value = value.into();
        self.with(|context, node| tracker::fill(context, node, value, start, end))
    }

    /// `draft.copyWithin(target, start, end)`; a negative offset counts from the end.
    pub fn copy_within(
        &self,
        target: isize,
        start: isize,
        end: Option<isize>,
    ) -> Result<(), TypeError> {
        self.with(|context, node| tracker::copy_within(context, node, target, start, end))
    }
}
