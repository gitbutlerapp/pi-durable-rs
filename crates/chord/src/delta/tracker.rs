//! Port of packages/chord/src/delta/tracker.ts at upstream 0b251093e.
//!
//! early: needed by chord-delta-core (its tests track revisions and call `appendText`). Task chord-delta-tracker owns
//! this file and replaces this early version with the port of upstream's overlay.
//!
//! What this early version keeps from upstream: the public contract of `track`, `Tracker`, `Change`, `Prepared` and
//! `appendText` (ownership in O(1), drafts that stay usable until `prepare()` or `abort()`, competing changes made
//! stale by an adoption, the adopt errors, no-op normalization to the base revision, `prepareReplace`, append records
//! that skip the string comparison, and `materializeOperations`), with upstream's error messages.
//!
//! What it does differently, until task chord-delta-tracker ports the overlay:
//! - A draft is an explicit handle ([`Draft`]) on a path instead of a Proxy (PLAN.md, section 4, "Chord delta").
//!   Handles name a path, so a handle held across an array reorder sees the element now at its path; upstream's
//!   handles follow their element.
//! - The draft writes into a copy-on-write working value, and `prepare()` diffs it against the base with
//!   `diff::diff_value`. Upstream records writes on overlay nodes and emits ops from them; the ops here replay to the
//!   same value but may differ in shape for array edits.
//! - An `appendText()` record is used when the base still holds the string it started from (pointer identity) and no
//!   write to the key, an ancestor or an enclosing array's order cleared it.
//!
//! Not ported: piece trees, sort tokens, dense regions, `MAX_SIMPLE_OBJECT_NODES`, overlay release and the weak
//! competitor registry.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use super::apply_immutable_trusted::apply_immutable_trusted;
use super::diff::{Operations, diff_value};
use super::draft::Draft;
use super::{Json, Op, Path, Seg, TypeError, apply_immutable};

/// What the tracker throws: upstream's `TypeError` for misuse of a draft, `Error` for a rejected adoption.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum TrackerError {
    #[error(transparent)]
    Type(#[from] TypeError),
    #[error("{0}")]
    Error(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    Open,
    Prepared,
    Consumed,
    Aborted,
    Stale,
}

/// The text `appendText()` appended to a key in one change, and the string it started from.
struct AppendRecord {
    origin: Arc<str>,
    text: String,
}

pub(crate) struct OverlayContext {
    owner: u64,
    base_revision: u64,
    status: Status,
    base: Json,
    working: Json,
    appends: HashMap<Path, AppendRecord>,
    overlay_released: bool,
}

pub(crate) type SharedContext = Arc<Mutex<OverlayContext>>;

fn type_error(message: impl Into<String>) -> TypeError {
    TypeError {
        message: message.into(),
    }
}

impl OverlayContext {
    fn is_settled(&self) -> bool {
        self.overlay_released
            || matches!(
                self.status,
                Status::Consumed | Status::Aborted | Status::Stale
            )
    }

    pub(crate) fn assert_readable(&self) -> Result<(), TypeError> {
        if self.is_settled() {
            return Err(type_error("Cannot use a settled overlay"));
        }
        Ok(())
    }

    pub(crate) fn assert_writable(&self) -> Result<(), TypeError> {
        self.assert_readable()?;
        if self.status != Status::Open {
            return Err(type_error("Prepared overlays are read-only"));
        }
        Ok(())
    }

    /// The current draft value at `path`.
    pub(crate) fn read(&self, path: &[Seg]) -> Option<&Json> {
        self.working.at_path(path)
    }

    /// The container at `path`, made unique so it can be written. `None` when the path no longer names a container.
    pub(crate) fn container_mut(&mut self, path: &[Seg]) -> Option<&mut Json> {
        if !self.working.at_path(path).is_some_and(Json::is_container) {
            return None;
        }
        let mut node = &mut self.working;
        for seg in path {
            node = match node {
                Json::Array(items) => {
                    let Seg::Index(index) = seg else { return None };
                    Arc::make_mut(items).get_mut(*index)?
                }
                Json::Object(members) => Arc::make_mut(members).get_mut(seg.key().as_ref())?,
                _ => return None,
            };
        }
        Some(node)
    }

    /// Drop the append records at `path` and below it: a write there replaced what they extend.
    pub(crate) fn clear_appends(&mut self, path: &[Seg]) {
        if !self.appends.is_empty() {
            self.appends.retain(|key, _| !key.starts_with(path));
        }
    }

    fn release(&mut self) {
        self.overlay_released = true;
        self.appends.clear();
        self.working = Json::Null;
    }
}

/// A prepared change: the candidate revision and the ops that make it from `base`.
pub struct Prepared {
    context: SharedContext,
    base: Json,
    value: Json,
    ops: Vec<Op>,
    base_revision: u64,
}

impl std::fmt::Debug for Prepared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Prepared")
            .field("base", &self.base)
            .field("value", &self.value)
            .field("ops", &self.ops)
            .field("base_revision", &self.base_revision)
            .finish()
    }
}

impl Prepared {
    pub fn base(&self) -> &Json {
        &self.base
    }

    pub fn value(&self) -> &Json {
        &self.value
    }

    pub fn ops(&self) -> &[Op] {
        &self.ops
    }

    pub fn base_revision(&self) -> u64 {
        self.base_revision
    }

    pub fn abort(&self) {
        abort_context(&mut self.context.lock());
    }
}

/// An open change on a tracker's revision.
pub struct Change {
    context: Option<SharedContext>,
    prepared_status: Option<SharedContext>,
    settled: bool,
    tracker: Arc<Mutex<TrackerState>>,
}

impl Change {
    /// The draft of the root.
    pub fn state(&self) -> Result<Draft, TypeError> {
        match &self.context {
            Some(context) => Ok(Draft::new(context.clone(), Vec::new())),
            None => Err(type_error("Cannot use a settled overlay")),
        }
    }

    pub fn prepare(&mut self) -> Result<Prepared, TrackerError> {
        if self.settled {
            return Err(TrackerError::Error(
                "Change has already been settled".to_owned(),
            ));
        }
        let shared = self
            .context
            .clone()
            .expect("an unsettled change has a context");
        let mut context = shared.lock();
        context.assert_writable()?;
        context.status = Status::Prepared;
        let operations = emit_operations(&context);
        let prepared = materialize_prepared(&shared, &mut context, operations);
        drop(context);
        self.tracker.lock().release_context(&shared);
        self.prepared_status = Some(shared);
        self.settled = true;
        self.context = None;
        Ok(prepared)
    }

    pub fn abort(&mut self) {
        if self.settled {
            if let Some(context) = self.prepared_status.take() {
                let mut context = context.lock();
                if context.status == Status::Prepared {
                    context.status = Status::Aborted;
                }
            }
            return;
        }
        self.settled = true;
        if let Some(context) = self.context.take() {
            abort_context(&mut context.lock());
            self.tracker.lock().release_context(&context);
        }
    }
}

struct TrackerState {
    value: Json,
    revision: u64,
    open: Vec<std::sync::Weak<Mutex<OverlayContext>>>,
}

impl TrackerState {
    fn release_context(&mut self, context: &SharedContext) {
        let target = Arc::as_ptr(context);
        self.open
            .retain(|open| open.as_ptr() != target && open.strong_count() > 0);
    }
}

/// One revision sequence of a JSON value.
pub struct Tracker {
    owner: u64,
    state: Arc<Mutex<TrackerState>>,
}

static NEXT_OWNER: AtomicU64 = AtomicU64::new(1);

impl std::fmt::Debug for Tracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock();
        f.debug_struct("Tracker")
            .field("value", &state.value)
            .field("revision", &state.revision)
            .finish()
    }
}

impl Tracker {
    pub fn value(&self) -> Json {
        self.state.lock().value.clone()
    }

    pub fn revision(&self) -> u64 {
        self.state.lock().revision
    }

    pub fn begin_change(&self) -> Change {
        let mut state = self.state.lock();
        let context = Arc::new(Mutex::new(OverlayContext {
            owner: self.owner,
            base_revision: state.revision,
            status: Status::Open,
            base: state.value.clone(),
            working: state.value.clone(),
            appends: HashMap::new(),
            overlay_released: false,
        }));
        state.open.retain(|open| open.strong_count() > 0);
        state.open.push(Arc::downgrade(&context));
        Change {
            context: Some(context),
            prepared_status: None,
            settled: false,
            tracker: self.state.clone(),
        }
    }

    pub fn prepare_replace(&self, value: Json) -> Result<Prepared, TrackerError> {
        let state = self.state.lock();
        let base = state.value.clone();
        let ops = if value == base {
            Vec::new()
        } else {
            vec![Op::Replace(value.clone())]
        };
        let context = Arc::new(Mutex::new(OverlayContext {
            owner: self.owner,
            base_revision: state.revision,
            status: Status::Prepared,
            base: base.clone(),
            working: Json::Null,
            appends: HashMap::new(),
            overlay_released: true,
        }));
        let value = if ops.is_empty() { base.clone() } else { value };
        Ok(Prepared {
            context,
            base,
            value,
            ops,
            base_revision: state.revision,
        })
    }

    pub fn adopt(&self, prepared: &Prepared) -> Result<(), TrackerError> {
        let error = |message: &str| Err(TrackerError::Error(message.to_owned()));
        let mut context = prepared.context.lock();
        if context.owner != self.owner {
            return error("Prepared change belongs to a different tracker");
        }
        match context.status {
            Status::Consumed => return error("Prepared change has already been used"),
            Status::Aborted => return error("Prepared change has been aborted"),
            Status::Stale => return error("Prepared change is stale"),
            Status::Open => return error("Prepared change is not ready"),
            Status::Prepared => {}
        }
        let mut state = self.state.lock();
        if context.base_revision != state.revision || !state.value.same(&prepared.base) {
            context.status = Status::Stale;
            return error("Prepared change is stale");
        }
        // Materialization happened during prepare. Adoption is an infallible pointer
        // swap so storage failure can discard the candidate without touching authority.
        state.value = prepared.value.clone();
        context.status = Status::Consumed;
        state.revision += 1;
        drop(context);
        for open in std::mem::take(&mut state.open) {
            if let Some(open) = open.upgrade() {
                let mut open = open.lock();
                if matches!(open.status, Status::Open | Status::Prepared) {
                    open.status = Status::Stale;
                }
            }
        }
        Ok(())
    }
}

/// Take immutable ownership of an alias-free strict-JSON root in O(1).
pub fn track(initial: Json) -> Tracker {
    Tracker {
        owner: NEXT_OWNER.fetch_add(1, Ordering::Relaxed),
        state: Arc::new(Mutex::new(TrackerState {
            value: initial,
            revision: 0,
            open: Vec::new(),
        })),
    }
}

/// Append `text` to the string at `draft[key]`, costing no comparison of the old and new strings at `prepare()`. The
/// change is recorded as one append op (several appends to the same key in one change join into one op). A plain
/// assignment or deletion of the key in the same change falls back to the comparison.
pub fn append_text(draft: &Draft, key: impl Into<Seg>, text: &str) -> Result<(), TypeError> {
    let key = key.into();
    let mut context = draft.context().lock();
    context.assert_writable()?;
    let name = key.key().into_owned();
    let current = match context.read(draft.path()) {
        Some(Json::Object(members)) => members.get(&name).cloned(),
        _ => None,
    };
    let Some(Json::String(current)) = current else {
        return Err(type_error(format!(
            "appendText() needs a string at {}",
            pi_js::stringify(&serde_json::Value::String(name))
        )));
    };
    if text.is_empty() {
        return Ok(());
    }
    let mut path = draft.path().to_vec();
    path.push(Seg::Key(name.clone()));
    let next = Json::from(format!("{current}{text}"));
    let Some(Json::Object(members)) = context.container_mut(draft.path()) else {
        unreachable!("read above");
    };
    Arc::make_mut(members).insert(name, next);
    context
        .appends
        .entry(path)
        .and_modify(|record| record.text.push_str(text))
        .or_insert_with(|| AppendRecord {
            origin: current,
            text: text.to_owned(),
        });
    Ok(())
}

fn emit_operations(context: &OverlayContext) -> Vec<Op> {
    let mut operations = Operations::default();
    let appended = |path: &[Seg], before: &Arc<str>| {
        context
            .appends
            .get(path)
            .filter(|record| Arc::ptr_eq(&record.origin, before))
            .map(|record| record.text.clone())
    };
    diff_value(
        &context.base,
        &context.working,
        &[],
        &mut operations,
        &appended,
    );
    if operations.overflowed {
        return vec![Op::Replace(context.working.clone())];
    }
    operations.ops
}

fn materialize_prepared(
    shared: &SharedContext,
    context: &mut OverlayContext,
    operations: Vec<Op>,
) -> Prepared {
    let base = context.base.clone();
    // Operation payloads are already detached from the draft. The resulting revision and public batch share those
    // payloads under the trusted immutable-transfer contract.
    let value = if operations.is_empty() {
        base.clone()
    } else {
        materialize_operations(&base, &operations)
    };
    context.release();
    Prepared {
        context: shared.clone(),
        base,
        value,
        ops: operations,
        base_revision: context.base_revision,
    }
}

fn materialize_operations(base: &Json, operations: &[Op]) -> Json {
    let structural = operations
        .iter()
        .any(|operation| matches!(operation, Op::Splice(..) | Op::Permute(..)));
    let value = if structural {
        apply_immutable(base, operations).map_err(|error| error.to_string())
    } else {
        apply_immutable_trusted(base, operations).map_err(|error| error.to_string())
    };
    value.expect("ops diffed from the draft apply to their base")
}

fn abort_context(context: &mut OverlayContext) {
    if matches!(
        context.status,
        Status::Aborted | Status::Consumed | Status::Stale
    ) {
        return;
    }
    context.status = Status::Aborted;
    context.release();
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn records_set_append_splice_and_delete_ops() {
        let tracker = track(Json::from(
            json!({ "n": 1, "text": "ab", "rows": [1], "gone": true }),
        ));
        let mut change = tracker.begin_change();
        let state = change.state().unwrap();
        state.set("n", 2.0).unwrap();
        append_text(&state, "text", "c").unwrap();
        state.at("rows").unwrap().push([Json::from(2.0)]).unwrap();
        state.delete("gone").unwrap();
        let prepared = change.prepare().unwrap();
        assert_eq!(
            prepared.ops().iter().map(Op::to_json).collect::<Vec<_>>(),
            vec![
                Json::from(json!(["s", ["n"], 2])),
                Json::from(json!(["a", ["text"], "c"])),
                Json::from(json!(["p", ["rows"], 1, 0, [2]])),
                Json::from(json!(["d", ["gone"]])),
            ]
        );
        tracker.adopt(&prepared).unwrap();
        assert_eq!(
            tracker.value(),
            Json::from(json!({ "n": 2, "text": "abc", "rows": [1, 2] }))
        );
    }
}
