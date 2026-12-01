//! Port of packages/chord/src/delta/draft.ts at upstream 0b251093e.
//!
//! Upstream's `Draft<T>` is a mapped type: the mutable, Proxy-backed view of a tracked value that a change hands out.
//! Rust has no Proxies, so a draft is an explicit handle on a path of the change's value (PLAN.md, section 4, "Chord
//! delta"): reads return values, `at` returns the handle of a nested container, and writes go through `set`,
//! `delete`, `set_len` and the array mutators. A handle is usable while its change is open and throws upstream's
//! `TypeError`s after it settles. The tracker (`tracker.rs`) records what the writes change.
//!
//! The writes follow upstream's draft rules: placements must be strict JSON, `set` of an object key with `Json` is an
//! assignment (`delete` is `obj.key = undefined`), arrays stay dense (no writes past the next index, no deletions),
//! and growing the length inserts `null`.

use std::sync::Arc;

use super::tracker::SharedContext;
use super::{Json, Path, Seg, TypeError};

/// A mutable transaction-scoped view of a JSON value at one path of a change.
#[derive(Clone)]
pub struct Draft {
    context: SharedContext,
    path: Path,
}

fn type_error(message: impl Into<String>) -> TypeError {
    TypeError {
        message: message.into(),
    }
}

/// `clonePlacement`'s check: a placement must be strict JSON. A [`Json`] can only break that with a non-finite number.
fn check_placement(value: &Json) -> Result<(), TypeError> {
    match value {
        Json::Number(number) if !number.is_finite() => Err(type_error(
            "Value contains a non-finite number and is not strict JSON",
        )),
        Json::Array(items) => items.iter().try_for_each(check_placement),
        Json::Object(members) => members.values().try_for_each(check_placement),
        _ => Ok(()),
    }
}

impl std::fmt::Debug for Draft {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Draft").field("path", &self.path).finish()
    }
}

impl Draft {
    pub(crate) fn new(context: SharedContext, path: Path) -> Self {
        Self { context, path }
    }

    pub(crate) fn context(&self) -> &SharedContext {
        &self.context
    }

    /// The path of this handle from the root of the change's value.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn child_path(&self, key: &Seg) -> Path {
        let mut path = self.path.clone();
        path.push(key.clone());
        path
    }

    /// The current value of this handle's container.
    pub fn value(&self) -> Result<Json, TypeError> {
        let context = self.context.lock();
        context.assert_readable()?;
        context
            .read(&self.path)
            .cloned()
            .ok_or_else(|| type_error("Draft node no longer exists"))
    }

    /// `draft[key]` as a value; `None` for a missing key or an index past the end.
    pub fn get(&self, key: impl Into<Seg>) -> Result<Option<Json>, TypeError> {
        let key = key.into();
        let context = self.context.lock();
        context.assert_readable()?;
        Ok(context
            .read(&self.path)
            .and_then(|node| node.get(key))
            .cloned())
    }

    /// `draft[key]` as a draft handle. The value there must be an object or an array.
    pub fn at(&self, key: impl Into<Seg>) -> Result<Draft, TypeError> {
        let key = key.into();
        let context = self.context.lock();
        context.assert_readable()?;
        match context
            .read(&self.path)
            .and_then(|node| node.get(key.clone()))
        {
            Some(child) if child.is_container() => {
                Ok(Draft::new(self.context.clone(), self.child_path(&key)))
            }
            _ => Err(type_error(format!("Cannot read a draft at {}", key.key()))),
        }
    }

    /// `draft[key] = value`. On an array, `key` is an index at most one past the end.
    pub fn set(&self, key: impl Into<Seg>, value: impl Into<Json>) -> Result<(), TypeError> {
        let key = key.into();
        let value = value.into();
        let mut context = self.context.lock();
        context.assert_writable()?;
        check_placement(&value)?;
        let child = self.child_path(&key);
        let Some(node) = context.container_mut(&self.path) else {
            // Writes through a handle whose element was removed from the draft are ignored.
            return Ok(());
        };
        match node {
            Json::Array(items) => {
                let Seg::Index(index) = key else {
                    return Err(type_error("Only array indices and length can be written"));
                };
                if index > items.len() {
                    return Err(type_error("Overlay arrays cannot contain holes"));
                }
                let items = Arc::make_mut(items);
                if index == items.len() {
                    items.push(value);
                } else {
                    items[index] = value;
                }
            }
            Json::Object(members) => {
                let name = key.key();
                if !value.is_container()
                    && members
                        .get(name.as_ref())
                        .is_some_and(|current| current.same(&value))
                {
                    return Ok(());
                }
                Arc::make_mut(members).insert(name.into_owned(), value);
            }
            _ => unreachable!("container_mut returns a container"),
        }
        context.clear_appends(&child);
        Ok(())
    }

    /// `delete draft[key]`. Arrays cannot have holes, so deleting an element throws.
    pub fn delete(&self, key: impl Into<Seg>) -> Result<(), TypeError> {
        let key = key.into();
        let mut context = self.context.lock();
        context.assert_writable()?;
        let child = self.child_path(&key);
        let Some(node) = context.container_mut(&self.path) else {
            return Ok(());
        };
        match node {
            Json::Array(_) => return Err(type_error("Overlay arrays cannot contain holes")),
            Json::Object(members) => {
                let name = key.key();
                if !members.contains_key(name.as_ref()) {
                    return Ok(());
                }
                Arc::make_mut(members).shift_remove(name.as_ref());
            }
            _ => unreachable!("container_mut returns a container"),
        }
        context.clear_appends(&child);
        Ok(())
    }

    /// The length of this array handle.
    pub fn len(&self) -> Result<usize, TypeError> {
        let context = self.context.lock();
        context.assert_readable()?;
        match context.read(&self.path) {
            Some(Json::Array(items)) => Ok(items.len()),
            _ => Err(type_error("Draft is not an array")),
        }
    }

    pub fn is_empty(&self) -> Result<bool, TypeError> {
        self.len().map(|length| length == 0)
    }

    /// Runs `edit` on this array handle's items, as one of the array mutators.
    fn edit_array<R>(&self, edit: impl FnOnce(&mut Vec<Json>) -> R) -> Result<R, TypeError> {
        let mut context = self.context.lock();
        context.assert_writable()?;
        let Some(node) = context.container_mut(&self.path) else {
            return Err(type_error("Draft node no longer exists"));
        };
        let Json::Array(items) = node else {
            return Err(type_error("Draft is not an array"));
        };
        let result = edit(Arc::make_mut(items));
        // Elements moved: append records below this array name other elements now.
        context.clear_appends(&self.path);
        Ok(result)
    }

    /// `draft.length = length`: growing inserts `null`, shrinking removes elements.
    pub fn set_len(&self, length: usize) -> Result<(), TypeError> {
        self.edit_array(|items| items.resize(length, Json::Null))
    }

    /// `draft.push(...items)`, returning the new length.
    pub fn push(&self, items: impl IntoIterator<Item = Json>) -> Result<usize, TypeError> {
        let items: Vec<Json> = items.into_iter().collect();
        items.iter().try_for_each(check_placement)?;
        self.edit_array(|array| {
            array.extend(items);
            array.len()
        })
    }

    /// `draft.pop()`.
    pub fn pop(&self) -> Result<Option<Json>, TypeError> {
        self.edit_array(Vec::pop)
    }

    /// `draft.shift()`.
    pub fn shift(&self) -> Result<Option<Json>, TypeError> {
        self.edit_array(|array| (!array.is_empty()).then(|| array.remove(0)))
    }

    /// `draft.unshift(...items)`, returning the new length.
    pub fn unshift(&self, items: impl IntoIterator<Item = Json>) -> Result<usize, TypeError> {
        let items: Vec<Json> = items.into_iter().collect();
        items.iter().try_for_each(check_placement)?;
        self.edit_array(|array| {
            array.splice(0..0, items);
            array.len()
        })
    }

    /// `draft.splice(start, remove, ...items)`, returning the removed elements. Offsets clamp to the array.
    pub fn splice(
        &self,
        start: usize,
        remove: usize,
        items: impl IntoIterator<Item = Json>,
    ) -> Result<Vec<Json>, TypeError> {
        let items: Vec<Json> = items.into_iter().collect();
        items.iter().try_for_each(check_placement)?;
        self.edit_array(|array| {
            let start = start.min(array.len());
            let end = start.saturating_add(remove).min(array.len());
            array.splice(start..end, items).collect()
        })
    }

    /// `draft.reverse()`.
    pub fn reverse(&self) -> Result<(), TypeError> {
        self.edit_array(|array| array.reverse())
    }
}
