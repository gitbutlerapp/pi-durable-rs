//! Port of packages/chord/src/delta/tracker.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Drafts are explicit handles ([`Draft`], draft.rs) instead of Proxies (PLAN.md, section 4, "Chord delta"). A
//!   handle names an overlay node, as a Proxy does, so it follows its element through array reorders. The Proxy traps
//!   become the `pub(crate)` functions the handle calls: [`get_value`] and [`get_draft`] (`getProperty`, as a value or
//!   as a handle), [`set_property`], [`delete_property`], [`array_length`] and the array mutators ([`push`], [`pop`],
//!   [`shift`], [`unshift`], [`splice`], [`reverse`], [`sort`], [`fill`], [`copy_within`], [`set_array_length`]). A
//!   read of a container returns its current value (`cloneStored`) where upstream returns a Proxy. Traps with no Rust
//!   meaning (`defineProperty`, prototypes, `then`, symbols, descriptors) are not ported.
//! - Overlay nodes live in `OverlayContext::nodes` and refer to each other by index; `rawNodes` keys a container by
//!   its `Arc` pointer, which the node's `base` keeps alive. Insert sources live in their array overlay and are named
//!   by index. Written values are held in place, so `stored`, `StoredRef`, `storeValue` and `RELEASED` are gone.
//! - `writeKey`/`writes` and `deleteKey`/`deletes` are one insertion-ordered map and set each: upstream keeps a single
//!   key outside its `Map` to save the allocation, and emits it in the same order the map gives.
//! - Placements are copied with `deep_copy` (fresh containers, strings shared), as `copyJson` copies them.
//! - `sort` takes a comparator of current values; it runs without the context's lock, so it may use the draft. The
//!   default comparator compares `String(value)` by UTF-16 code units, as JavaScript does.
//! - The tracker keeps its competitors by context id, so it never locks a context while it holds its own state.
//! - `appendText` concatenates the string (O(length)), where V8 builds a rope.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use indexmap::{IndexMap, IndexSet};
use parking_lot::Mutex;

use super::apply_immutable_trusted::apply_immutable_trusted;
use super::draft::Draft;
use super::{
    Json, JsonObject, Op, Path, RESERVED_SEGMENTS, Seg, TypeError, apply_immutable, overlap,
    owned_slice,
};

/// What the tracker throws: upstream's `TypeError` for misuse of a draft, `Error` for a rejected adoption.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum TrackerError {
    #[error(transparent)]
    Type(#[from] TypeError),
    #[error("{0}")]
    Error(String),
}

pub(crate) type NodeId = usize;
type SourceId = usize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    Open,
    Prepared,
    Consumed,
    Aborted,
    Stale,
}

struct InsertSource {
    refs: Vec<Json>,
}

/// Object, base-array entry, inserted-array entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParentKind {
    Object,
    BaseEntry,
    InsertEntry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PieceKind {
    Base,
    Insert(SourceId),
}

#[derive(Debug, Clone, Copy)]
struct Piece {
    kind: PieceKind,
    start: usize,
    length: usize,
    step: isize,
}

impl Piece {
    /// `piece.start + piece.step * offset`.
    fn at(&self, offset: usize) -> usize {
        (self.start as isize + self.step * offset as isize) as usize
    }
}

struct PieceNode {
    piece: Piece,
    left: Tree,
    right: Tree,
    priority: u32,
    elements: usize,
}

type Tree = Option<Box<PieceNode>>;

#[derive(Clone, Copy)]
struct PieceLocation {
    piece: Piece,
    logical_start: usize,
    minimum: usize,
    maximum: usize,
}

#[derive(Clone, Copy)]
struct DenseRegion {
    start: usize,
    length: usize,
}

struct DenseCandidates {
    indices: Vec<usize>,
    bits: Option<Vec<u8>>,
    length: usize,
}

#[derive(Clone)]
struct ArrayPlan {
    remove_runs: Vec<usize>,
    permutation: Option<Vec<usize>>,
    insert_runs: Vec<usize>,
}

struct ArrayOverlay {
    root: Tree,
    pieces: Option<Vec<Piece>>,
    /// The insert sources of this array, named by `PieceKind::Insert`.
    sources: Vec<InsertSource>,
    base_overrides: IndexMap<usize, Json>,
    insert_overrides: HashMap<SourceId, HashMap<usize, Json>>,
    structural: bool,
    generation: u64,
    plan: Option<ArrayPlan>,
    seed: u32,
    base_locations: Option<Vec<PieceLocation>>,
    insert_locations: Option<HashMap<SourceId, Vec<PieceLocation>>>,
}

struct OverlayNode {
    base: Json,
    parent: Option<NodeId>,
    parent_kind: ParentKind,
    parent_key: Seg,
    parent_source: Option<SourceId>,
    parent_placement: bool,
    writes: IndexMap<String, Json>,
    deletes: IndexSet<String>,
    readded: IndexSet<String>,
    /// Keys whose only changes in this transaction are `appendText()` calls, with the text appended so far.
    /// `prepare()` records each as one append op without comparing the old and new strings.
    appends: HashMap<String, String>,
    array: Option<ArrayOverlay>,
    dirty: bool,
    subtree_dirty: bool,
    prepared_path: Option<Path>,
    /// The node's value as `cloneNode` made it, and the context's `write_generation` then.
    materialized: Option<(u64, Json)>,
}

pub(crate) struct OverlayContext {
    id: u64,
    owner: u64,
    tracker: Weak<Mutex<TrackerState>>,
    base_revision: u64,
    status: Status,
    root: Option<NodeId>,
    dirty: Vec<NodeId>,
    nodes: Vec<OverlayNode>,
    raw_nodes: HashMap<usize, NodeId>,
    ops: Option<Vec<Op>>,
    replacement: bool,
    replacement_noop: bool,
    base_value: Option<Json>,
    overlay_released: bool,
    simple_object_materialization: bool,
    /// Counts the writes, so a node's materialized value is reused until the next write.
    write_generation: u64,
}

pub(crate) type SharedContext = Arc<Mutex<OverlayContext>>;

const MAX_DELTA_OPERATIONS: usize = 4_096;
const MAX_SIMPLE_OBJECT_NODES: usize = 128;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn type_error(message: impl Into<String>) -> TypeError {
    TypeError {
        message: message.into(),
    }
}

/// A prepared change: the candidate revision and the ops that make it from `base`.
pub struct Prepared {
    context: SharedContext,
    value: Json,
    base: Json,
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
}

impl Change {
    /// The draft of the root.
    pub fn state(&self) -> Result<Draft, TypeError> {
        let settled = || type_error("Cannot use a settled overlay");
        let context = self.context.as_ref().ok_or_else(settled)?;
        let root = context.lock().root.ok_or_else(settled)?;
        Ok(Draft::new(context.clone(), root))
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
        assert_writable(&context)?;
        context.status = Status::Prepared;
        self.context = None;
        if !context.replacement {
            let operations = if context.dirty.is_empty() {
                Vec::new()
            } else {
                emit_operations(&mut context)
            };
            context.ops = Some(operations);
        }
        match materialize_prepared(&shared, &mut context) {
            Ok(prepared) => {
                drop(context);
                self.prepared_status = Some(shared);
                self.settled = true;
                Ok(prepared)
            }
            Err(error) => {
                context.status = Status::Aborted;
                clear_context(&mut context);
                self.settled = true;
                Err(error)
            }
        }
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
        }
    }
}

/// Open drafts are tracked so that adopting one change makes its open competitors stale at once. Prepared contexts
/// need no tracking: `prepare()` releases their overlay, and `adopt()` rejects them by revision.
///
/// The most recent open context is held strongly in `open`. A second `begin_change()` while one is open moves the
/// older context into `competitors` as a weak reference, so a draft the caller drops is freed.
struct TrackerState {
    value: Json,
    revision: u64,
    open: Option<(u64, SharedContext)>,
    competitors: HashMap<u64, Weak<Mutex<OverlayContext>>>,
    prune_budget: usize,
}

impl TrackerState {
    fn release_context(&mut self, id: u64) {
        if self.open.as_ref().is_some_and(|(open, _)| *open == id) {
            self.open = None;
        } else {
            self.competitors.remove(&id);
        }
    }

    fn demote(&mut self, id: u64, context: &SharedContext) {
        self.competitors.insert(id, Arc::downgrade(context));
        self.prune_budget -= 1;
        if self.prune_budget == 0 {
            self.competitors.retain(|_, entry| entry.strong_count() > 0);
            self.prune_budget = self.competitors.len().max(256);
        }
    }
}

/// One revision sequence of a JSON value.
pub struct Tracker {
    owner: u64,
    state: Arc<Mutex<TrackerState>>,
}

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
        let value = state.value.clone();
        let (id, context) = create_context(
            Arc::downgrade(&self.state),
            self.owner,
            state.revision,
            value.clone(),
            false,
            value,
        );
        let context = Arc::new(Mutex::new(context));
        if let Some((open_id, open)) = state.open.take() {
            state.demote(open_id, &open);
        }
        state.open = Some((id, context.clone()));
        Change {
            context: Some(context),
            prepared_status: None,
            settled: false,
        }
    }

    pub fn prepare_replace(&self, value: Json) -> Result<Prepared, TrackerError> {
        // Not tracked: materialization below releases the context before this returns, as `prepare()` does.
        let (revision, base) = {
            let state = self.state.lock();
            (state.revision, state.value.clone())
        };
        let (_, context) = create_context(
            Arc::downgrade(&self.state),
            self.owner,
            revision,
            value,
            true,
            base,
        );
        let shared = Arc::new(Mutex::new(context));
        let mut context = shared.lock();
        context.status = Status::Prepared;
        let result = materialize_prepared(&shared, &mut context);
        if result.is_err() {
            context.status = Status::Aborted;
            clear_context(&mut context);
        }
        result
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
        if context.base_revision != state.revision {
            context.status = Status::Stale;
            drop(state);
            clear_context(&mut context);
            return error("Prepared change is stale");
        }
        if !state.value.same(&prepared.base) {
            context.status = Status::Stale;
            return error("Prepared change is stale");
        }
        // Materialization happened during prepare. Adoption is an infallible pointer
        // swap so storage failure can discard the candidate without touching authority.
        state.value = prepared.value.clone();
        context.status = Status::Consumed;
        state.revision += 1;
        let winner = context.id;
        drop(context);
        // `#invalidate`: take the open contexts out under the state's lock, then stale them without it.
        let open = state.open.take();
        let competitors = std::mem::take(&mut state.competitors);
        state.prune_budget = 256;
        drop(state);
        if let Some((id, open)) = open {
            stale_competitor(id, &open, winner);
        }
        for (id, reference) in competitors {
            if let Some(context) = reference.upgrade() {
                stale_competitor(id, &context, winner);
            }
        }
        Ok(())
    }
}

fn stale_competitor(id: u64, context: &SharedContext, winner: u64) {
    if id == winner {
        return;
    }
    let mut context = context.lock();
    if matches!(context.status, Status::Open | Status::Prepared) {
        context.status = Status::Stale;
    }
    // Adoption must not walk every node touched by a competing draft. Drop the context's overlay in O(1); handles
    // still see the stale status.
    release_overlay_references(&mut context);
}

/// Take immutable ownership of an alias-free strict-JSON root in O(1).
pub fn track(initial: Json) -> Tracker {
    Tracker {
        owner: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        state: Arc::new(Mutex::new(TrackerState {
            value: initial,
            revision: 0,
            open: None,
            competitors: HashMap::new(),
            prune_budget: 256,
        })),
    }
}

/// Append `text` to the string at `draft[key]`, costing no comparison of the old and new strings at `prepare()`. The
/// change is recorded as one append op (several appends to the same key in one change join into one op). A plain
/// assignment of the extended string gives the same op, but `prepare()` then has to check that the new string extends
/// the old one, which reads the whole string. A plain assignment or deletion of the key in the same change falls back
/// to that check.
pub fn append_text(draft: &Draft, key: impl Into<Seg>, text: &str) -> Result<(), TypeError> {
    let name = key.into().key().into_owned();
    let mut context = draft.context().lock();
    let context = &mut *context;
    assert_writable(context)?;
    let node = draft.node();
    let current = if is_array_node(context, node) || !object_has(&context.nodes[node], &name) {
        None
    } else {
        object_value(&context.nodes[node], &name).cloned()
    };
    let Some(Json::String(mut current)) = current else {
        return Err(type_error(format!(
            "appendText() needs a string at {}",
            pi_js::stringify(&serde_json::Value::String(name))
        )));
    };
    if text.is_empty() {
        return Ok(());
    }
    let entry = &context.nodes[node];
    let appended = entry
        .appends
        .get(&name)
        .cloned()
        .or_else(|| (!has_object_write(entry, &name)).then(String::new));
    // The draft's string is the tip of the revision's buffer, so this appends in place (pi_js::SharedText).
    current.push_str(text);
    set_object_write(&mut context.nodes[node], &name, Json::String(current));
    mark_dirty(context, node);
    if let Some(appended) = appended {
        context.nodes[node].appends.insert(name, appended + text);
    }
    Ok(())
}

fn materialize_prepared(
    shared: &SharedContext,
    context: &mut OverlayContext,
) -> Result<Prepared, TrackerError> {
    let operations = ensure_operations(context)?;
    let base = context
        .base_value
        .clone()
        .expect("an unreleased context has a base");
    // Operation payloads are already detached from the overlay. The resulting revision and public batch share those
    // payloads under the trusted immutable-transfer contract.
    let value = if operations.is_empty() {
        base.clone()
    } else if context.simple_object_materialization {
        let root = context.root.expect("an unreleased context has a root");
        clone_node(context, root)
    } else {
        materialize_operations(&base, &operations)?
    };
    let prepared = Prepared {
        context: shared.clone(),
        value,
        base,
        ops: operations,
        base_revision: context.base_revision,
    };
    if context.nodes.len() > 4_096 {
        release_overlay_references(context);
    } else {
        clear_context(context);
    }
    Ok(prepared)
}

fn materialize_operations(base: &Json, operations: &[Op]) -> Result<Json, TrackerError> {
    let structural = operations
        .iter()
        .any(|operation| matches!(operation, Op::Splice(..) | Op::Permute(..)));
    // Native splice/permutation remains faster for large structural batches.
    let value = if structural {
        apply_immutable(base, operations).map_err(|error| error.to_string())
    } else {
        apply_immutable_trusted(base, operations).map_err(|error| error.to_string())
    };
    value.map_err(TrackerError::Error)
}

fn create_context(
    tracker: Weak<Mutex<TrackerState>>,
    owner: u64,
    base_revision: u64,
    root: Json,
    replacement: bool,
    base: Json,
) -> (u64, OverlayContext) {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let mut context = OverlayContext {
        id,
        owner,
        tracker,
        base_revision,
        status: Status::Open,
        root: None,
        dirty: Vec::new(),
        nodes: Vec::new(),
        raw_nodes: HashMap::new(),
        ops: None,
        replacement,
        replacement_noop: false,
        base_value: Some(base),
        overlay_released: false,
        simple_object_materialization: false,
        write_generation: 0,
    };
    let root = create_node(
        &mut context,
        root,
        None,
        ParentKind::Object,
        Seg::Key(String::new()),
        None,
        false,
    );
    context.root = Some(root);
    (id, context)
}

// ─── Draft operations (upstream's Proxy traps) ───────────────────────────────

/// The key of an array property: an index, or a key spelling one.
fn array_index(key: &Seg) -> Option<usize> {
    match key {
        Seg::Index(index) => Some(*index),
        Seg::Key(key) => pi_js::array_index(key).and_then(|index| usize::try_from(index).ok()),
    }
}

/// `getProperty`, for a read that wants a value: the current value at `key` (a container as `cloneStored` gives it).
pub(crate) fn get_value(
    context: &mut OverlayContext,
    node: NodeId,
    key: &Seg,
) -> Result<Option<Json>, TypeError> {
    assert_readable(context)?;
    let value = if is_array_node(context, node) {
        let Some(index) = array_index(key) else {
            return Ok(None);
        };
        if index >= array_length(context, node) {
            return Ok(None);
        }
        let (piece, offset) = locate_piece(overlay_of(context, node), index);
        entry_value_at(context, node, piece, piece.at(offset))
    } else {
        let name = key.key();
        let entry = &context.nodes[node];
        if !object_has(entry, &name) {
            return Ok(None);
        }
        object_value(entry, &name).cloned().expect("objectHas")
    };
    Ok(Some(clone_stored(context, value)))
}

/// `getProperty`, for a read that wants a draft: the node of the container at `key`, `None` when `key` holds no
/// container.
pub(crate) fn get_draft(
    context: &mut OverlayContext,
    node: NodeId,
    key: &Seg,
) -> Result<Option<NodeId>, TypeError> {
    assert_readable(context)?;
    if is_array_node(context, node) {
        let Some(index) = array_index(key) else {
            return Ok(None);
        };
        return Ok(get_array_index(context, node, index));
    }
    let name = key.key();
    let entry = &context.nodes[node];
    if !object_has(entry, &name) {
        return Ok(None);
    }
    let value = object_value(entry, &name).cloned().expect("objectHas");
    if !value.is_container() {
        return Ok(None);
    }
    let placement = has_object_write(entry, &name);
    Ok(Some(create_node(
        context,
        value,
        Some(node),
        ParentKind::Object,
        Seg::Key(name.into_owned()),
        None,
        placement,
    )))
}

/// The child node at an array index, as `getArrayIndex` returns its Proxy.
fn get_array_index(context: &mut OverlayContext, node: NodeId, index: usize) -> Option<NodeId> {
    if index >= array_length(context, node) {
        return None;
    }
    let overlay = overlay_of(context, node);
    let (piece, offset) = locate_piece(overlay, index);
    let source_index = piece.at(offset);
    let placement = matches!(piece.kind, PieceKind::Insert(_))
        || has_entry_override_at(overlay, piece, source_index);
    let value = entry_value_at(context, node, piece, source_index);
    if !value.is_container() {
        return None;
    }
    let (kind, source) = match piece.kind {
        PieceKind::Base => (ParentKind::BaseEntry, None),
        PieceKind::Insert(source) => (ParentKind::InsertEntry, Some(source)),
    };
    Some(create_node(
        context,
        value,
        Some(node),
        kind,
        Seg::Index(source_index),
        source,
        placement,
    ))
}

/// The current value at an array index (`getArrayIndex` read as a value).
fn array_value_at(context: &mut OverlayContext, node: NodeId, index: usize) -> Json {
    let (piece, offset) = locate_piece(overlay_of(context, node), index);
    let value = entry_value_at(context, node, piece, piece.at(offset));
    clone_stored(context, value)
}

/// The current value of a node (`cloneNode`).
pub(crate) fn node_value(context: &mut OverlayContext, node: NodeId) -> Result<Json, TypeError> {
    assert_readable(context)?;
    Ok(clone_node(context, node))
}

/// The length of an array node, `None` for an object.
pub(crate) fn array_length_of(
    context: &mut OverlayContext,
    node: NodeId,
) -> Result<Option<usize>, TypeError> {
    assert_readable(context)?;
    if !is_array_node(context, node) {
        return Ok(None);
    }
    Ok(Some(array_length(context, node)))
}

pub(crate) fn set_property(
    context: &mut OverlayContext,
    node: NodeId,
    key: Seg,
    supplied: Json,
) -> Result<(), TypeError> {
    assert_writable(context)?;
    if is_array_node(context, node) {
        if matches!(&key, Seg::Key(name) if name == "length") {
            set_array_length(context, node, to_array_length(&supplied)?);
            return Ok(());
        }
        let Some(index) = array_index(&key) else {
            return Err(type_error("Only array indices and length can be written"));
        };
        if index > array_length(context, node) {
            return Err(type_error("Overlay arrays cannot contain holes"));
        }
        let stored = clone_placement(&supplied)?;
        set_array_index(context, node, index, stored);
        return Ok(());
    }
    let key = key.key().into_owned();
    let stored = clone_placement(&supplied)?;
    let entry = &mut context.nodes[node];
    let was_deleted = is_object_deleted(entry, &key);
    if !was_deleted
        && !stored.is_container()
        && object_value(entry, &key).is_some_and(|current| current.same(&stored))
    {
        return Ok(());
    }
    entry.appends.remove(&key);
    set_object_write(entry, &key, stored);
    if was_deleted && base_has(entry, &key) {
        entry.readded.insert(key.clone());
    }
    entry.deletes.shift_remove(&key);
    mark_dirty(context, node);
    Ok(())
}

pub(crate) fn delete_property(
    context: &mut OverlayContext,
    node: NodeId,
    key: &Seg,
) -> Result<(), TypeError> {
    assert_writable(context)?;
    if is_array_node(context, node) {
        return Err(type_error("Overlay arrays cannot contain holes"));
    }
    let key = key.key();
    let entry = &mut context.nodes[node];
    if !object_has(entry, &key) {
        return Ok(());
    }
    entry.appends.remove(key.as_ref());
    entry.writes.shift_remove(key.as_ref());
    entry.readded.shift_remove(key.as_ref());
    entry.deletes.insert(key.into_owned());
    mark_dirty(context, node);
    Ok(())
}

/// The keys of an object node in JavaScript's order: the base's keys that remain, then the written keys the base did
/// not hold, with the array-index keys moved to the front in ascending order.
fn own_keys(node: &OverlayNode) -> Vec<String> {
    let base = node.base.as_object().expect("an object node");
    let existing_keys_only = node.deletes.is_empty()
        && node.readded.is_empty()
        && node.writes.keys().all(|key| base.contains_key(key));
    if existing_keys_only {
        return base.keys().cloned().collect();
    }
    let mut keys: Vec<String> = base
        .keys()
        .filter(|key| !is_object_deleted(node, key) && !node.readded.contains(key.as_str()))
        .cloned()
        .collect();
    for key in node.writes.keys() {
        if !base.contains_key(key) || node.readded.contains(key) {
            keys.push(key.clone());
        }
    }
    let mut indices: Vec<u32> = Vec::new();
    let mut strings: Vec<String> = Vec::new();
    for key in keys {
        match pi_js::array_index(&key) {
            None => strings.push(key),
            Some(index) => indices.push(index),
        }
    }
    indices.sort_unstable();
    indices
        .into_iter()
        .map(|index| index.to_string())
        .chain(strings)
        .collect()
}

fn create_node(
    context: &mut OverlayContext,
    base: Json,
    parent: Option<NodeId>,
    parent_kind: ParentKind,
    parent_key: Seg,
    parent_source: Option<SourceId>,
    parent_placement: bool,
) -> NodeId {
    let pointer = container_pointer(&base);
    if let Some(existing) = context.raw_nodes.get(&pointer) {
        return *existing;
    }
    let id = context.nodes.len();
    context.nodes.push(OverlayNode {
        base,
        parent,
        parent_kind,
        parent_key,
        parent_source,
        parent_placement,
        writes: IndexMap::new(),
        deletes: IndexSet::new(),
        readded: IndexSet::new(),
        appends: HashMap::new(),
        array: None,
        dirty: false,
        subtree_dirty: false,
        prepared_path: None,
        materialized: None,
    });
    // The root is never reached again through a child value (tracked values are alias-free), so a change that touches
    // only the root needs no map.
    if parent.is_some() {
        context.raw_nodes.insert(pointer, id);
    }
    id
}

/// The identity of a container, as a `WeakMap` key.
fn container_pointer(value: &Json) -> usize {
    match value {
        Json::Array(items) => Arc::as_ptr(items) as *const () as usize,
        Json::Object(members) => Arc::as_ptr(members) as *const () as usize,
        _ => 0,
    }
}

fn is_array_node(context: &OverlayContext, node: NodeId) -> bool {
    matches!(context.nodes[node].base, Json::Array(_))
}

fn base_items(node: &OverlayNode) -> &Arc<Vec<Json>> {
    match &node.base {
        Json::Array(items) => items,
        _ => unreachable!("an array node"),
    }
}

fn node_parent(context: &OverlayContext, node: NodeId) -> Option<NodeId> {
    context.nodes[node].parent
}

fn is_settled_context(context: &OverlayContext) -> bool {
    context.overlay_released
        || matches!(
            context.status,
            Status::Consumed | Status::Aborted | Status::Stale
        )
}

pub(crate) fn assert_readable(context: &OverlayContext) -> Result<(), TypeError> {
    if is_settled_context(context) {
        return Err(type_error("Cannot use a settled overlay"));
    }
    Ok(())
}

pub(crate) fn assert_writable(context: &OverlayContext) -> Result<(), TypeError> {
    assert_readable(context)?;
    if context.status != Status::Open {
        return Err(type_error("Prepared overlays are read-only"));
    }
    Ok(())
}

fn has_object_write(node: &OverlayNode, key: &str) -> bool {
    node.writes.contains_key(key)
}

fn set_object_write(node: &mut OverlayNode, key: &str, value: Json) {
    match node.writes.get_mut(key) {
        Some(current) => *current = value,
        None => {
            node.writes.insert(key.to_owned(), value);
        }
    }
}

fn is_object_deleted(node: &OverlayNode, key: &str) -> bool {
    node.deletes.contains(key)
}

fn base_has(node: &OverlayNode, key: &str) -> bool {
    node.base
        .as_object()
        .is_some_and(|base| base.contains_key(key))
}

fn object_has(node: &OverlayNode, key: &str) -> bool {
    if is_object_deleted(node, key) {
        return false;
    }
    has_object_write(node, key) || base_has(node, key)
}

fn object_value<'a>(node: &'a OverlayNode, key: &str) -> Option<&'a Json> {
    node.writes
        .get(key)
        .or_else(|| node.base.as_object().and_then(|base| base.get(key)))
}

fn mark_dirty(context: &mut OverlayContext, node: NodeId) {
    context.write_generation += 1;
    if context.nodes[node].dirty {
        return;
    }
    context.nodes[node].dirty = true;
    context.dirty.push(node);
    let mut parent = node_parent(context, node);
    while let Some(current) = parent {
        context.nodes[current].subtree_dirty = true;
        parent = node_parent(context, current);
    }
}

// ─── Array overlays ──────────────────────────────────────────────────────────

/// `arrayOverlay`: the overlay of an array node, made on first use.
fn array_overlay(context: &mut OverlayContext, node: NodeId) -> &mut ArrayOverlay {
    let entry = &mut context.nodes[node];
    if entry.array.is_none() {
        let length = base_items(entry).len();
        let mut overlay = ArrayOverlay {
            root: None,
            pieces: None,
            sources: Vec::new(),
            base_overrides: IndexMap::new(),
            insert_overrides: HashMap::new(),
            structural: false,
            generation: 0,
            plan: None,
            seed: 0x9e37_79b9,
            base_locations: None,
            insert_locations: None,
        };
        if length > 0 {
            overlay.root = Some(create_piece_node(
                &mut overlay.seed,
                Piece {
                    kind: PieceKind::Base,
                    start: 0,
                    length,
                    step: 1,
                },
            ));
        }
        entry.array = Some(overlay);
    }
    entry.array.as_mut().expect("made above")
}

/// The overlay of an array node, made on first use, read only.
fn overlay_of(context: &mut OverlayContext, node: NodeId) -> &ArrayOverlay {
    array_overlay(context, node)
}

fn next_piece_priority(seed: &mut u32) -> u32 {
    let mut value = *seed;
    value ^= value << 13;
    value ^= value >> 17;
    value ^= value << 5;
    *seed = value;
    value
}

fn tree_elements(node: &Tree) -> usize {
    node.as_ref().map_or(0, |node| node.elements)
}

fn update_piece_node(node: &mut PieceNode) {
    node.elements = tree_elements(&node.left) + node.piece.length + tree_elements(&node.right);
}

fn create_piece_node(seed: &mut u32, piece: Piece) -> Box<PieceNode> {
    Box::new(PieceNode {
        piece,
        left: None,
        right: None,
        priority: next_piece_priority(seed),
        elements: piece.length,
    })
}

fn merge_piece_trees(left: Tree, right: Tree) -> Tree {
    match (left, right) {
        (None, right) => right,
        (left, None) => left,
        (Some(mut left), Some(mut right)) => {
            if left.priority >= right.priority {
                left.right = merge_piece_trees(left.right.take(), Some(right));
                update_piece_node(&mut left);
                Some(left)
            } else {
                right.left = merge_piece_trees(Some(left), right.left.take());
                update_piece_node(&mut right);
                Some(right)
            }
        }
    }
}

fn split_piece_tree(seed: &mut u32, root: Tree, index: usize) -> (Tree, Tree) {
    let Some(mut root) = root else {
        return (None, None);
    };
    let left_length = tree_elements(&root.left);
    if index < left_length {
        let (left, right) = split_piece_tree(seed, root.left.take(), index);
        root.left = right;
        update_piece_node(&mut root);
        return (left, Some(root));
    }
    let piece_end = left_length + root.piece.length;
    if index > piece_end {
        let (left, right) = split_piece_tree(seed, root.right.take(), index - piece_end);
        root.right = left;
        update_piece_node(&mut root);
        return (Some(root), right);
    }
    if index == left_length {
        let left = root.left.take();
        update_piece_node(&mut root);
        return (left, Some(root));
    }
    if index == piece_end {
        let right = root.right.take();
        update_piece_node(&mut root);
        return (Some(root), right);
    }
    let offset = index - left_length;
    let first = Piece {
        length: offset,
        ..root.piece
    };
    let second = Piece {
        start: root.piece.at(offset),
        length: root.piece.length - offset,
        ..root.piece
    };
    let first = create_piece_node(seed, first);
    let second = create_piece_node(seed, second);
    (
        merge_piece_trees(root.left.take(), Some(first)),
        merge_piece_trees(Some(second), root.right.take()),
    )
}

fn leftmost_piece(node: &PieceNode) -> Piece {
    let mut node = node;
    while let Some(left) = &node.left {
        node = left;
    }
    node.piece
}

fn rightmost_piece(node: &PieceNode) -> Piece {
    let mut node = node;
    while let Some(right) = &node.right {
        node = right;
    }
    node.piece
}

fn mergeable_pieces(left: &Piece, right: &Piece) -> bool {
    if left.kind != right.kind {
        return false;
    }
    if left.length == 1 && right.length == 1 {
        return (right.start as isize - left.start as isize).abs() == 1;
    }
    left.step == right.step
        && left.start as isize + left.step * left.length as isize == right.start as isize
}

fn join_normalized(seed: &mut u32, left: Box<PieceNode>, right: Box<PieceNode>) -> Tree {
    let left_piece = rightmost_piece(&left);
    let right_piece = leftmost_piece(&right);
    if !mergeable_pieces(&left_piece, &right_piece) {
        return merge_piece_trees(Some(left), Some(right));
    }
    let left_total = left.elements;
    let (left_rest, _) = split_piece_tree(seed, Some(left), left_total - left_piece.length);
    let (_, right_rest) = split_piece_tree(seed, Some(right), right_piece.length);
    let step = if left_piece.length == 1 {
        right_piece.start as isize - left_piece.start as isize
    } else {
        left_piece.step
    };
    let combined = Piece {
        kind: left_piece.kind,
        start: left_piece.start,
        length: left_piece.length + right_piece.length,
        step,
    };
    let middle = Some(create_piece_node(seed, combined));
    let joined = join(seed, left_rest, middle);
    join(seed, joined, right_rest)
}

/// `joinNormalized` with its `undefined` cases.
fn join(seed: &mut u32, left: Tree, right: Tree) -> Tree {
    match (left, right) {
        (None, right) => right,
        (left, None) => left,
        (Some(left), Some(right)) => join_normalized(seed, left, right),
    }
}

fn flatten_piece_tree(node: &Tree, output: &mut Vec<Piece>) {
    if let Some(node) = node {
        flatten_piece_tree(&node.left, output);
        output.push(node.piece);
        flatten_piece_tree(&node.right, output);
    }
}

fn pieces_of(overlay: &mut ArrayOverlay) -> &Vec<Piece> {
    if overlay.pieces.is_none() {
        let mut pieces = Vec::new();
        flatten_piece_tree(&overlay.root, &mut pieces);
        overlay.pieces = Some(pieces);
    }
    overlay.pieces.as_ref().expect("made above")
}

fn tree_from_pieces(seed: &mut u32, mut pieces: Vec<Piece>) -> Tree {
    merge_pieces(&mut pieces);
    let mut root = None;
    for piece in pieces {
        root = merge_piece_trees(root, Some(create_piece_node(seed, piece)));
    }
    root
}

fn replace_all_pieces(overlay: &mut ArrayOverlay, pieces: Vec<Piece>) {
    overlay.root = tree_from_pieces(&mut overlay.seed, pieces);
    overlay.pieces = None;
    overlay.base_locations = None;
    overlay.insert_locations = None;
}

fn array_length(context: &mut OverlayContext, node: NodeId) -> usize {
    tree_elements(&array_overlay(context, node).root)
}

/// The piece at a logical index and the index's offset in it (upstream's `locatedOffset`).
fn locate_piece(overlay: &ArrayOverlay, index: usize) -> (Piece, usize) {
    let mut index = index;
    let mut node = overlay.root.as_deref();
    while let Some(current) = node {
        let left_length = tree_elements(&current.left);
        if index < left_length {
            node = current.left.as_deref();
        } else if index >= left_length + current.piece.length {
            index -= left_length + current.piece.length;
            node = current.right.as_deref();
        } else {
            return (current.piece, index - left_length);
        }
    }
    panic!("Array overlay index is out of range");
}

fn entry_value_at(
    context: &mut OverlayContext,
    node: NodeId,
    piece: Piece,
    source_index: usize,
) -> Json {
    array_overlay(context, node);
    let entry = &context.nodes[node];
    let overlay = entry.array.as_ref().expect("made above");
    match piece.kind {
        PieceKind::Base => overlay
            .base_overrides
            .get(&source_index)
            .cloned()
            .unwrap_or_else(|| base_items(entry)[source_index].clone()),
        PieceKind::Insert(source) => overlay
            .insert_overrides
            .get(&source)
            .and_then(|overrides| overrides.get(&source_index))
            .cloned()
            .unwrap_or_else(|| overlay.sources[source].refs[source_index].clone()),
    }
}

fn has_entry_override_at(overlay: &ArrayOverlay, piece: Piece, source_index: usize) -> bool {
    match piece.kind {
        PieceKind::Base => overlay.base_overrides.contains_key(&source_index),
        PieceKind::Insert(source) => overlay
            .insert_overrides
            .get(&source)
            .is_some_and(|overrides| overrides.contains_key(&source_index)),
    }
}

fn extend_rightmost_piece(node: &mut PieceNode, amount: usize) {
    match &mut node.right {
        Some(right) => extend_rightmost_piece(right, amount),
        None => node.piece.length += amount,
    }
    update_piece_node(node);
}

fn invalidate_piece_caches(overlay: &mut ArrayOverlay) {
    overlay.pieces = None;
    overlay.base_locations = None;
    overlay.insert_locations = None;
    overlay.plan = None;
}

fn replace_piece_range(
    context: &mut OverlayContext,
    node: NodeId,
    index: usize,
    remove: usize,
    inserted: Vec<Piece>,
) {
    if remove == 0 && inserted.is_empty() {
        return;
    }
    let length = array_length(context, node);
    let overlay = array_overlay(context, node);
    if remove == 0 && index == length && inserted.len() == 1 && overlay.root.is_some() {
        let addition = inserted[0];
        let tail = rightmost_piece(overlay.root.as_ref().expect("checked"));
        if let (PieceKind::Insert(addition_source), PieceKind::Insert(tail_source)) =
            (addition.kind, tail.kind)
            && tail.step == 1
            && tail.start + tail.length == overlay.sources[tail_source].refs.len()
        {
            let refs: Vec<Json> = (0..addition.length)
                .map(|offset| {
                    overlay.sources[addition_source].refs[addition.start + offset].clone()
                })
                .collect();
            overlay.sources[tail_source].refs.extend(refs);
            // The addition's source is no longer named by any piece.
            if addition_source + 1 == overlay.sources.len() {
                overlay.sources.pop();
            }
            extend_rightmost_piece(overlay.root.as_mut().expect("checked"), addition.length);
            invalidate_piece_caches(overlay);
            overlay.structural = true;
            overlay.generation += 1;
            mark_dirty(context, node);
            return;
        }
    }
    let seed = &mut overlay.seed;
    let (left, rest) = split_piece_tree(seed, overlay.root.take(), index);
    let (_, right) = split_piece_tree(seed, rest, remove);
    let middle = tree_from_pieces(seed, inserted);
    let joined = join(seed, left, middle);
    overlay.root = join(seed, joined, right);
    invalidate_piece_caches(overlay);
    overlay.structural = true;
    overlay.generation += 1;
    mark_dirty(context, node);
}

fn merge_pieces(pieces: &mut Vec<Piece>) {
    let mut index = 1;
    while index < pieces.len() {
        let left = pieces[index - 1];
        let right = pieces[index];
        let same_source = left.kind == right.kind;
        if same_source
            && left.length == 1
            && right.length == 1
            && (right.start as isize - left.start as isize).abs() == 1
        {
            pieces[index - 1].step = right.start as isize - left.start as isize;
            pieces[index - 1].length = 2;
            pieces.remove(index);
        } else if same_source
            && left.step == right.step
            && left.start as isize + left.step * left.length as isize == right.start as isize
        {
            pieces[index - 1].length += right.length;
            pieces.remove(index);
        } else {
            index += 1;
        }
    }
}

/// An insert piece over a new source holding `items` (already copied placements).
fn insert_piece(context: &mut OverlayContext, node: NodeId, items: Vec<Json>) -> Vec<Piece> {
    if items.is_empty() {
        return Vec::new();
    }
    let overlay = array_overlay(context, node);
    let length = items.len();
    let source = overlay.sources.len();
    overlay.sources.push(InsertSource { refs: items });
    vec![Piece {
        kind: PieceKind::Insert(source),
        start: 0,
        length,
        step: 1,
    }]
}

/// `insertPlacementPiece`: copies every placement first, so a value that is not strict JSON changes nothing.
fn clone_placements(values: Vec<Json>) -> Result<Vec<Json>, TypeError> {
    values.iter().map(clone_placement).collect()
}

fn set_array_index(context: &mut OverlayContext, node: NodeId, index: usize, stored: Json) {
    let length = array_length(context, node);
    if index == length {
        let pieces = insert_piece(context, node, vec![stored]);
        replace_piece_range(context, node, length, 0, pieces);
        return;
    }
    let (piece, offset) = locate_piece(overlay_of(context, node), index);
    let source_index = piece.at(offset);
    let current = entry_value_at(context, node, piece, source_index);
    if !stored.is_container() && current.same(&stored) {
        return;
    }
    let entry = &mut context.nodes[node];
    let base_value = match &entry.base {
        Json::Array(items) => items.get(source_index).cloned(),
        _ => None,
    };
    let overlay = entry.array.as_mut().expect("made above");
    match piece.kind {
        PieceKind::Base => {
            if !stored.is_container() && base_value.is_some_and(|base| stored.same(&base)) {
                overlay.base_overrides.shift_remove(&source_index);
            } else {
                overlay.base_overrides.insert(source_index, stored);
            }
        }
        PieceKind::Insert(source) => {
            if !stored.is_container() && stored.same(&overlay.sources[source].refs[source_index]) {
                if let Some(overrides) = overlay.insert_overrides.get_mut(&source) {
                    overrides.remove(&source_index);
                    if overrides.is_empty() {
                        overlay.insert_overrides.remove(&source);
                    }
                }
            } else {
                overlay
                    .insert_overrides
                    .entry(source)
                    .or_default()
                    .insert(source_index, stored);
            }
        }
    }
    mark_dirty(context, node);
}

pub(crate) fn set_array_length(context: &mut OverlayContext, node: NodeId, next: usize) {
    let current = array_length(context, node);
    if next == current {
        return;
    }
    if next < current {
        replace_piece_range(context, node, next, current - next, Vec::new());
    } else {
        let pieces = insert_piece(context, node, vec![Json::Null; next - current]);
        replace_piece_range(context, node, current, 0, pieces);
    }
}

fn to_array_length(value: &Json) -> Result<usize, TypeError> {
    match value {
        Json::Number(number)
            if number.fract() == 0.0 && *number >= 0.0 && *number < 4_294_967_296.0 =>
        {
            Ok(*number as usize)
        }
        _ => Err(type_error("Invalid array length")),
    }
}

/// `clampIndex(toIntegerOrInfinity(value), length)` for an integer argument: a negative one counts from the end.
fn clamp_index(value: isize, length: usize) -> usize {
    if value < 0 {
        length.saturating_sub(value.unsigned_abs())
    } else {
        (value as usize).min(length)
    }
}

/// `mutatorNode`: the array node a mutator runs on.
fn mutator_node(context: &OverlayContext, node: NodeId) -> Result<NodeId, TypeError> {
    assert_readable(context)?;
    if !is_array_node(context, node) {
        return Err(type_error("Array mutator called on incompatible receiver"));
    }
    assert_writable(context)?;
    Ok(node)
}

// The array mutators upstream's Proxy returns for `push`, `pop`, `shift`, `unshift`, `splice`, `reverse`, `sort`,
// `fill` and `copyWithin`.

pub(crate) fn push(
    context: &mut OverlayContext,
    node: NodeId,
    items: Vec<Json>,
) -> Result<usize, TypeError> {
    let node = mutator_node(context, node)?;
    let items = clone_placements(items)?;
    let length = array_length(context, node);
    let count = items.len();
    let pieces = insert_piece(context, node, items);
    replace_piece_range(context, node, length, 0, pieces);
    Ok(length + count)
}

pub(crate) fn pop(context: &mut OverlayContext, node: NodeId) -> Result<Option<Json>, TypeError> {
    let node = mutator_node(context, node)?;
    let length = array_length(context, node);
    if length == 0 {
        return Ok(None);
    }
    let value = array_value_at(context, node, length - 1);
    replace_piece_range(context, node, length - 1, 1, Vec::new());
    Ok(Some(value))
}

pub(crate) fn shift(context: &mut OverlayContext, node: NodeId) -> Result<Option<Json>, TypeError> {
    let node = mutator_node(context, node)?;
    let length = array_length(context, node);
    if length == 0 {
        return Ok(None);
    }
    let value = array_value_at(context, node, 0);
    replace_piece_range(context, node, 0, 1, Vec::new());
    Ok(Some(value))
}

pub(crate) fn unshift(
    context: &mut OverlayContext,
    node: NodeId,
    items: Vec<Json>,
) -> Result<usize, TypeError> {
    let node = mutator_node(context, node)?;
    let items = clone_placements(items)?;
    let pieces = insert_piece(context, node, items);
    replace_piece_range(context, node, 0, 0, pieces);
    Ok(array_length(context, node))
}

/// `splice(start, remove, ...items)`; `start` and `remove` clamp to the array.
pub(crate) fn splice(
    context: &mut OverlayContext,
    node: NodeId,
    start: usize,
    remove: usize,
    items: Vec<Json>,
) -> Result<Vec<Json>, TypeError> {
    let node = mutator_node(context, node)?;
    let items = clone_placements(items)?;
    let length = array_length(context, node);
    let start = start.min(length);
    let remove = remove.min(length - start);
    let removed = (0..remove)
        .map(|offset| array_value_at(context, node, start + offset))
        .collect();
    let item_count = items.len();
    let pieces = insert_piece(context, node, items);
    replace_piece_range(context, node, start, remove, pieces);
    set_array_length(context, node, length - remove + item_count);
    Ok(removed)
}

pub(crate) fn reverse(context: &mut OverlayContext, node: NodeId) -> Result<(), TypeError> {
    let node = mutator_node(context, node)?;
    if array_length(context, node) < 2 {
        return Ok(());
    }
    let overlay = array_overlay(context, node);
    let mut pieces = pieces_of(overlay).clone();
    pieces.reverse();
    for piece in &mut pieces {
        piece.start = piece.at(piece.length - 1);
        piece.step = -piece.step;
    }
    replace_all_pieces(overlay, pieces);
    overlay.structural = true;
    overlay.generation += 1;
    overlay.plan = None;
    mark_dirty(context, node);
    Ok(())
}

/// A sort token: a base index, or `-(position + 1)` in the inserted entries' lists.
type SortToken = isize;

/// What `sort` reads under the lock before it runs the comparator without it.
pub(crate) struct SortInput {
    inserted_sources: Vec<SourceId>,
    inserted_indices: Vec<usize>,
    order: Vec<SortToken>,
    values: Vec<Json>,
    base_snapshot: IndexMap<usize, Json>,
    insert_snapshots: HashMap<SourceId, HashMap<usize, Json>>,
    generation: u64,
}

/// The first half of `sort`: the order of the entries, their current values and the overrides to restore.
pub(crate) fn sort_input(
    context: &mut OverlayContext,
    node: NodeId,
) -> Result<SortInput, TypeError> {
    let node = mutator_node(context, node)?;
    let mut inserted_sources = Vec::new();
    let mut inserted_indices = Vec::new();
    let mut order = Vec::new();
    let mut values = Vec::new();
    let pieces = pieces_of(array_overlay(context, node)).clone();
    for piece in pieces {
        for offset in 0..piece.length {
            let source_index = piece.at(offset);
            match piece.kind {
                PieceKind::Base => order.push(source_index as isize),
                PieceKind::Insert(source) => {
                    inserted_sources.push(source);
                    inserted_indices.push(source_index);
                    order.push(-(inserted_sources.len() as isize));
                }
            }
            let value = entry_value_at(context, node, piece, source_index);
            values.push(clone_stored(context, value));
        }
    }
    let overlay = overlay_of(context, node);
    Ok(SortInput {
        inserted_sources,
        inserted_indices,
        order,
        values,
        base_snapshot: overlay.base_overrides.clone(),
        insert_snapshots: overlay.insert_overrides.clone(),
        generation: overlay.generation,
    })
}

/// The second half of `sort`, once the comparator ordered `input.order`.
pub(crate) fn sort_finish(
    context: &mut OverlayContext,
    node: NodeId,
    input: SortInput,
) -> Result<(), TypeError> {
    let node = mutator_node(context, node)?;
    // Restoring the overrides below writes without `mark_dirty`.
    context.write_generation += 1;
    let SortInput {
        inserted_sources,
        inserted_indices,
        order,
        base_snapshot,
        insert_snapshots,
        generation,
        ..
    } = input;
    let overlay = overlay_of(context, node);
    if !base_snapshot.is_empty()
        || !insert_snapshots.is_empty()
        || !overlay.base_overrides.is_empty()
        || !overlay.insert_overrides.is_empty()
    {
        for token in &order {
            restore_sort_override(
                context,
                node,
                *token,
                &inserted_sources,
                &inserted_indices,
                &base_snapshot,
                &insert_snapshots,
            );
        }
    }
    let comparator_was_structural = overlay_generation(context, node) != generation;
    let current_length = array_length(context, node);
    let overlay = overlay_of(context, node);
    let same_prefix = current_length >= order.len()
        && order.iter().enumerate().all(|(index, token)| {
            same_sort_token_at(overlay, index, *token, &inserted_sources, &inserted_indices)
        });
    if !same_prefix {
        let pieces = pieces_from_sort_order(&order, &inserted_sources, &inserted_indices);
        replace_piece_range(context, node, 0, order.len().min(current_length), pieces);
    }
    if comparator_was_structural {
        deduplicate_array_entries(context, node);
    }
    Ok(())
}

fn overlay_generation(context: &mut OverlayContext, node: NodeId) -> u64 {
    overlay_of(context, node).generation
}

/// Orders sort tokens by the comparator over their values (`order.sort(...)`).
pub(crate) fn sort_order(
    input: &mut SortInput,
    comparator: &mut dyn FnMut(&Json, &Json) -> CmpOrdering,
) {
    let positions: HashMap<SortToken, usize> = input
        .order
        .iter()
        .enumerate()
        .map(|(position, token)| (*token, position))
        .collect();
    let values = &input.values;
    input
        .order
        .sort_by(|left, right| comparator(&values[positions[left]], &values[positions[right]]));
}

/// The default comparator: `String(value)` compared by UTF-16 code units.
pub(crate) fn default_compare(left: &Json, right: &Json) -> CmpOrdering {
    let left = super::js_string(left);
    let right = super::js_string(right);
    left.encode_utf16().cmp(right.encode_utf16())
}

pub(crate) fn fill(
    context: &mut OverlayContext,
    node: NodeId,
    supplied: Json,
    start: Option<isize>,
    end: Option<isize>,
) -> Result<(), TypeError> {
    let node = mutator_node(context, node)?;
    let length = array_length(context, node);
    let start = start.map_or(0, |start| clamp_index(start, length));
    let end = end.map_or(length, |end| clamp_index(end, length));
    if end <= start {
        return Ok(());
    }
    let items = (start..end)
        .map(|_| clone_placement(&supplied))
        .collect::<Result<Vec<_>, _>>()?;
    let pieces = insert_piece(context, node, items);
    replace_piece_range(context, node, start, end - start, pieces);
    Ok(())
}

pub(crate) fn copy_within(
    context: &mut OverlayContext,
    node: NodeId,
    target: isize,
    start: isize,
    end: Option<isize>,
) -> Result<(), TypeError> {
    let node = mutator_node(context, node)?;
    let length = array_length(context, node);
    let target = clamp_index(target, length);
    let start = clamp_index(start, length);
    let end = end.map_or(length, |end| clamp_index(end, length));
    let count = end.saturating_sub(start).min(length - target);
    let values = (0..count)
        .map(|offset| clone_placement(&array_value_at(context, node, start + offset)))
        .collect::<Result<Vec<_>, _>>()?;
    let pieces = insert_piece(context, node, values);
    replace_piece_range(context, node, target, count, pieces);
    Ok(())
}

fn sort_token_source(token: SortToken, sources: &[SourceId]) -> Option<SourceId> {
    (token < 0).then(|| sources[(-token - 1) as usize])
}

fn sort_token_index(token: SortToken, indices: &[usize]) -> usize {
    if token < 0 {
        indices[(-token - 1) as usize]
    } else {
        token as usize
    }
}

fn restore_sort_override(
    context: &mut OverlayContext,
    node: NodeId,
    token: SortToken,
    sources: &[SourceId],
    indices: &[usize],
    base_snapshot: &IndexMap<usize, Json>,
    insert_snapshots: &HashMap<SourceId, HashMap<usize, Json>>,
) {
    let overlay = array_overlay(context, node);
    let source_index = sort_token_index(token, indices);
    let Some(source) = sort_token_source(token, sources) else {
        match base_snapshot.get(&source_index) {
            Some(value) => {
                overlay.base_overrides.insert(source_index, value.clone());
            }
            None => {
                overlay.base_overrides.shift_remove(&source_index);
            }
        }
        return;
    };
    match insert_snapshots
        .get(&source)
        .and_then(|snapshot| snapshot.get(&source_index))
    {
        Some(value) => {
            overlay
                .insert_overrides
                .entry(source)
                .or_default()
                .insert(source_index, value.clone());
        }
        None => {
            if let Some(overrides) = overlay.insert_overrides.get_mut(&source) {
                overrides.remove(&source_index);
                if overrides.is_empty() {
                    overlay.insert_overrides.remove(&source);
                }
            }
        }
    }
}

fn same_sort_token_at(
    overlay: &ArrayOverlay,
    logical_index: usize,
    token: SortToken,
    sources: &[SourceId],
    indices: &[usize],
) -> bool {
    let (piece, offset) = locate_piece(overlay, logical_index);
    let source_index = piece.at(offset);
    let token_source = sort_token_source(token, sources);
    source_index == sort_token_index(token, indices)
        && match (piece.kind, token_source) {
            (PieceKind::Base, None) => true,
            (PieceKind::Insert(source), Some(token_source)) => source == token_source,
            _ => false,
        }
}

fn deduplicate_array_entries(context: &mut OverlayContext, node: NodeId) {
    let mut seen_base = HashSet::new();
    let mut seen_insert: HashMap<SourceId, HashSet<usize>> = HashMap::new();
    let mut next: Vec<Piece> = Vec::new();
    let mut duplicated = false;
    let pieces = pieces_of(array_overlay(context, node)).clone();
    for piece in pieces {
        for offset in 0..piece.length {
            let source_index = piece.at(offset);
            let seen = match piece.kind {
                PieceKind::Base => !seen_base.insert(source_index),
                PieceKind::Insert(source) => {
                    !seen_insert.entry(source).or_default().insert(source_index)
                }
            };
            if seen {
                duplicated = true;
                let value = entry_value_at(context, node, piece, source_index);
                let value = deep_copy(&clone_stored(context, value));
                let inserted = insert_piece(context, node, vec![value])[0];
                append_merged_piece(&mut next, inserted);
            } else {
                append_merged_piece(&mut next, singleton_piece(piece, source_index));
            }
        }
    }
    if !duplicated {
        return;
    }
    let overlay = array_overlay(context, node);
    replace_all_pieces(overlay, next);
    overlay.structural = true;
    overlay.generation += 1;
    overlay.plan = None;
    mark_dirty(context, node);
}

fn pieces_from_sort_order(
    order: &[SortToken],
    sources: &[SourceId],
    indices: &[usize],
) -> Vec<Piece> {
    let mut pieces: Vec<Piece> = Vec::new();
    for token in order {
        let source = sort_token_source(*token, sources);
        let source_index = sort_token_index(*token, indices);
        if let Some(previous) = pieces.last_mut() {
            let same_source = match (source, previous.kind) {
                (None, PieceKind::Base) => true,
                (Some(source), PieceKind::Insert(previous)) => source == previous,
                _ => false,
            };
            if same_source {
                if previous.length == 1 {
                    let step = source_index as isize - previous.start as isize;
                    if step == 1 || step == -1 {
                        previous.step = step;
                        previous.length = 2;
                        continue;
                    }
                } else if previous.start as isize + previous.step * previous.length as isize
                    == source_index as isize
                {
                    previous.length += 1;
                    continue;
                }
            }
        }
        pieces.push(Piece {
            kind: source.map_or(PieceKind::Base, PieceKind::Insert),
            start: source_index,
            length: 1,
            step: 1,
        });
    }
    pieces
}

fn append_merged_piece(pieces: &mut Vec<Piece>, piece: Piece) {
    if let Some(previous) = pieces.last_mut() {
        let same_source = previous.kind == piece.kind;
        if same_source && previous.length == 1 && piece.length == 1 {
            let step = piece.start as isize - previous.start as isize;
            if step == 1 || step == -1 {
                previous.step = step;
                previous.length = 2;
                return;
            }
        }
        if same_source
            && previous.step == piece.step
            && previous.start as isize + previous.step * previous.length as isize
                == piece.start as isize
        {
            previous.length += piece.length;
            return;
        }
    }
    pieces.push(piece);
}

fn singleton_piece(piece: Piece, source_index: usize) -> Piece {
    Piece {
        kind: piece.kind,
        start: source_index,
        length: 1,
        step: 1,
    }
}

// ─── Cloning ─────────────────────────────────────────────────────────────────

/// `clonePlacement`: a placement must be strict JSON, and gets containers of its own (`copyJson`), so it never
/// aliases a value already in the draft.
fn clone_placement(value: &Json) -> Result<Json, TypeError> {
    check_placement(value)?;
    Ok(deep_copy(value))
}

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

/// A copy with containers of its own; strings stay shared, since they have no identity.
fn deep_copy(value: &Json) -> Json {
    match value {
        Json::Array(items) => Json::array(items.iter().map(deep_copy).collect()),
        Json::Object(members) => Json::object(
            members
                .iter()
                .map(|(key, value)| (key.clone(), deep_copy(value)))
                .collect(),
        ),
        _ => value.clone(),
    }
}

/// `cloneNode`. Rust reads a container as its current value where upstream hands out a Proxy, so the value is kept
/// until the next write: reading a draft again between writes costs nothing.
fn clone_node(context: &mut OverlayContext, node: NodeId) -> Json {
    let entry = &context.nodes[node];
    if !entry.dirty && !entry.subtree_dirty {
        // Nothing at or below the node changed: its value is its base, which `cloneStored` shares too.
        return entry.base.clone();
    }
    if let Some((generation, value)) = &context.nodes[node].materialized
        && *generation == context.write_generation
    {
        return value.clone();
    }
    let value = materialize_node(context, node);
    context.nodes[node].materialized = Some((context.write_generation, value.clone()));
    value
}

fn materialize_node(context: &mut OverlayContext, node: NodeId) -> Json {
    if is_array_node(context, node) {
        let pieces = pieces_of(array_overlay(context, node)).clone();
        let mut result = Vec::with_capacity(pieces.iter().map(|piece| piece.length).sum());
        for piece in pieces {
            for offset in 0..piece.length {
                let value = entry_value_at(context, node, piece, piece.at(offset));
                result.push(clone_stored(context, value));
            }
        }
        return Json::array(result);
    }
    let keys = own_keys(&context.nodes[node]);
    let mut result = JsonObject::with_capacity(keys.len());
    for key in keys {
        let value = object_value(&context.nodes[node], &key)
            .cloned()
            .expect("an own key");
        let value = clone_stored(context, value);
        result.insert(key, value);
    }
    Json::object(result)
}

fn clone_stored(context: &mut OverlayContext, value: Json) -> Json {
    if !value.is_container() {
        return value;
    }
    match context.raw_nodes.get(&container_pointer(&value)) {
        Some(&node) if context.nodes[node].dirty || context.nodes[node].subtree_dirty => {
            clone_node(context, node)
        }
        _ => value,
    }
}

// ─── Emitting operations ─────────────────────────────────────────────────────

fn is_reserved_segment(segment: &Seg) -> bool {
    matches!(segment, Seg::Key(key) if RESERVED_SEGMENTS.contains(&key.as_str()))
}

fn emit_operations(context: &mut OverlayContext) -> Vec<Op> {
    if let Some(simple) = emit_simple_object_operations(context) {
        return simple;
    }
    let mut operations = Vec::new();
    let mut forced_folds: IndexMap<NodeId, Path> = IndexMap::new();
    let mut emission_paths: IndexMap<NodeId, Path> = IndexMap::new();
    let mut dense_indices: IndexMap<NodeId, DenseCandidates> = IndexMap::new();
    let dirty = context.dirty.clone();
    for &node in &dirty {
        record_dense_array_position(context, node, &mut dense_indices);
        if is_array_node(context, node) {
            let base_length = base_items(&context.nodes[node]).len();
            let overlay = overlay_of(context, node);
            if !overlay.structural && !overlay.base_overrides.is_empty() {
                let indices: Vec<usize> = overlay.base_overrides.keys().copied().collect();
                let candidates = dense_indices
                    .entry(node)
                    .or_insert_with(|| DenseCandidates {
                        indices: Vec::new(),
                        bits: None,
                        length: base_length,
                    });
                for index in indices {
                    add_dense_candidate(candidates, index);
                }
            }
        }
    }
    let mut dense_regions: IndexMap<NodeId, Vec<DenseRegion>> = IndexMap::new();
    for (array, candidates) in &dense_indices {
        let Some(path) = resolve_path(context, *array) else {
            continue;
        };
        if path.iter().any(is_reserved_segment) {
            continue;
        }
        let regions = build_dense_regions(candidates);
        if !regions.is_empty() {
            dense_regions.insert(*array, regions);
        }
    }
    for &node in &dirty {
        let Some(path) = resolve_path(context, node) else {
            continue;
        };
        if has_covering_dense_region(context, node, &path, &dense_regions) {
            continue;
        }
        emission_paths.insert(node, path.clone());
        if !is_array_node(context, node) && has_reserved_mutation(&context.nodes[node]) {
            forced_folds.insert(node, path.clone());
        }
        if let Some(reserved_at) = path.iter().position(is_reserved_segment) {
            let mut ancestor = node;
            for _ in reserved_at..path.len() {
                ancestor = node_parent(context, ancestor).expect("a path segment has a parent");
            }
            forced_folds.insert(ancestor, path[..reserved_at].to_vec());
        }
    }
    for (node, path) in &forced_folds {
        emission_paths.insert(*node, path.clone());
    }
    let dense_nodes: Vec<NodeId> = dense_regions.keys().copied().collect();
    for node in dense_nodes {
        if let Some(path) = resolve_path(context, node)
            && !has_covering_dense_region(context, node, &path, &dense_regions)
        {
            emission_paths.insert(node, path);
        }
    }
    let max_depth = emission_paths.values().map(Vec::len).max().unwrap_or(0);
    let mut buckets: Vec<Vec<NodeId>> = vec![Vec::new(); max_depth + 1];
    for (node, path) in &emission_paths {
        buckets[path.len()].push(*node);
    }
    let mut folded = HashSet::new();
    for bucket in buckets {
        for node in bucket {
            let path = emission_paths[&node].clone();
            if has_placement_ancestor(context, node) || has_folded_ancestor(context, node, &folded)
            {
                continue;
            }
            if forced_folds.contains_key(&node) {
                let value = clone_node(context, node);
                emit_set(&mut operations, &path, value);
                folded.insert(node);
                continue;
            }
            if is_array_node(context, node) {
                emit_array_operations(
                    context,
                    node,
                    &path,
                    &mut operations,
                    dense_regions.get(&node),
                );
            } else {
                emit_object_operations(context, node, &path, &mut operations);
            }
            if operations.len() > MAX_DELTA_OPERATIONS {
                let root = context.root.expect("an unreleased context has a root");
                return vec![Op::Replace(clone_node(context, root))];
            }
        }
    }
    operations
}

fn emit_simple_object_operations(context: &mut OverlayContext) -> Option<Vec<Op>> {
    let mut nodes = Vec::new();
    for node in context.dirty.clone() {
        if is_array_node(context, node)
            || has_reserved_mutation(&context.nodes[node])
            || has_placement_ancestor(context, node)
        {
            return None;
        }
        let mut parent = node_parent(context, node);
        while let Some(current) = parent {
            if is_array_node(context, current) {
                return None;
            }
            parent = node_parent(context, current);
        }
        let Some(path) = resolve_path(context, node) else {
            continue;
        };
        if path.iter().any(is_reserved_segment) {
            return None;
        }
        nodes.push((node, path));
        if nodes.len() > MAX_SIMPLE_OBJECT_NODES {
            return None;
        }
    }
    // A stable sort by depth, as upstream's insertion sort.
    nodes.sort_by_key(|(_, path)| path.len());
    let mut operations = Vec::new();
    let mut can_materialize_directly = true;
    for (node, path) in nodes {
        if emit_object_operations(context, node, &path, &mut operations) {
            can_materialize_directly = false;
        }
        if operations.len() > MAX_DELTA_OPERATIONS {
            let root = context.root.expect("an unreleased context has a root");
            return Some(vec![Op::Replace(clone_node(context, root))]);
        }
    }
    context.simple_object_materialization = can_materialize_directly;
    Some(operations)
}

/// `locateDenseArrayPosition`: the base array entry a node lies under, if no array above it moved its entries.
fn locate_dense_array_position(
    context: &mut OverlayContext,
    node: NodeId,
) -> Option<(NodeId, usize)> {
    let mut child = node;
    while let Some(parent) = node_parent(context, child) {
        if is_array_node(context, parent) {
            array_overlay(context, parent);
            let overlay = context.nodes[parent].array.as_ref().expect("made above");
            let entry = &context.nodes[child];
            if entry.parent_kind != ParentKind::BaseEntry || overlay.structural {
                return None;
            }
            let Seg::Index(source_index) = entry.parent_key else {
                return None;
            };
            let current = overlay
                .base_overrides
                .get(&source_index)
                .cloned()
                .or_else(|| {
                    base_items(&context.nodes[parent])
                        .get(source_index)
                        .cloned()
                });
            if !current.is_some_and(|current| current.same(&context.nodes[child].base)) {
                return None;
            }
            return Some((parent, source_index));
        }
        child = parent;
    }
    None
}

fn has_covering_dense_region(
    context: &mut OverlayContext,
    node: NodeId,
    path: &[Seg],
    dense_regions: &IndexMap<NodeId, Vec<DenseRegion>>,
) -> bool {
    if dense_regions.is_empty() {
        return false;
    }
    let mut parent = node_parent(context, node);
    while let Some(current) = parent {
        parent = node_parent(context, current);
        let Some(regions) = dense_regions.get(&current) else {
            continue;
        };
        let Some(parent_path) = resolve_path(context, current) else {
            continue;
        };
        if path.len() <= parent_path.len() || path[..parent_path.len()] != parent_path[..] {
            continue;
        }
        if let Seg::Index(index) = path[parent_path.len()]
            && region_containing(regions, index)
        {
            return true;
        }
    }
    false
}

fn add_dense_candidate(candidates: &mut DenseCandidates, index: usize) {
    if let Some(bits) = &mut candidates.bits {
        bits[index] = 1;
        return;
    }
    candidates.indices.push(index);
    if candidates.indices.len() < 256 {
        return;
    }
    let mut bits = vec![0u8; candidates.length];
    for existing in candidates.indices.drain(..) {
        bits[existing] = 1;
    }
    candidates.bits = Some(bits);
}

fn record_dense_array_position(
    context: &mut OverlayContext,
    node: NodeId,
    groups: &mut IndexMap<NodeId, DenseCandidates>,
) {
    let Some((array, index)) = locate_dense_array_position(context, node) else {
        return;
    };
    let length = base_items(&context.nodes[array]).len();
    let candidates = groups.entry(array).or_insert_with(|| DenseCandidates {
        indices: Vec::new(),
        bits: None,
        length,
    });
    add_dense_candidate(candidates, index);
}

fn build_dense_regions(candidates: &DenseCandidates) -> Vec<DenseRegion> {
    let Some(bits) = &candidates.bits else {
        return Vec::new();
    };
    let mut regions = Vec::new();
    let mut at = 0;
    while at < bits.len() {
        while at < bits.len() && bits[at] == 0 {
            at += 1;
        }
        if at == bits.len() {
            break;
        }
        let start = at;
        let mut end = at;
        let mut count = 0;
        let mut gap = 0;
        while at < bits.len() {
            if bits[at] != 0 {
                count += 1;
                end = at;
                gap = 0;
            } else {
                gap += 1;
                if gap > 1 {
                    break;
                }
            }
            at += 1;
        }
        let length = end - start + 1;
        if count >= 256 && count * 2 >= length {
            regions.push(DenseRegion { start, length });
        }
    }
    regions
}

fn region_containing(regions: &[DenseRegion], index: usize) -> bool {
    regions
        .iter()
        .any(|region| index >= region.start && index < region.start + region.length)
}

fn has_reserved_mutation(node: &OverlayNode) -> bool {
    node.writes
        .keys()
        .chain(node.deletes.iter())
        .any(|key| RESERVED_SEGMENTS.contains(&key.as_str()))
}

fn has_folded_ancestor(context: &OverlayContext, node: NodeId, folded: &HashSet<NodeId>) -> bool {
    let mut parent = node_parent(context, node);
    while let Some(current) = parent {
        if folded.contains(&current) {
            return true;
        }
        parent = node_parent(context, current);
    }
    false
}

fn has_placement_ancestor(context: &OverlayContext, node: NodeId) -> bool {
    let mut current = Some(node);
    while let Some(id) = current {
        let entry = &context.nodes[id];
        if entry.parent.is_some() && entry.parent_placement {
            return true;
        }
        current = entry.parent;
    }
    false
}

fn child_path(path: &[Seg], segment: Seg) -> Path {
    let mut next = Vec::with_capacity(path.len() + 1);
    next.extend_from_slice(path);
    next.push(segment);
    next
}

fn emit_object_write(
    context: &mut OverlayContext,
    node: NodeId,
    path: &[Seg],
    operations: &mut Vec<Op>,
    key: &str,
    value: Json,
) -> bool {
    let next_path = child_path(path, Seg::Key(key.to_owned()));
    let entry = &context.nodes[node];
    if let Some(appended) = entry.appends.get(key) {
        operations.push(Op::Append(next_path, appended.clone()));
        return false;
    }
    let before = if entry.readded.contains(key) {
        None
    } else {
        entry
            .base
            .as_object()
            .and_then(|base| base.get(key))
            .cloned()
    };
    let after = clone_stored(context, value);
    let containers = before.as_ref().is_some_and(Json::is_container) && after.is_container();
    let emitted = emit_changed_value(operations, next_path, before.as_ref(), after);
    containers && !emitted
}

fn emit_object_operations(
    context: &mut OverlayContext,
    node: NodeId,
    path: &[Seg],
    operations: &mut Vec<Op>,
) -> bool {
    // Immutable replay must encode delete-and-readd explicitly so string-key insertion order matches the draft.
    let entry = &context.nodes[node];
    for key in &entry.readded {
        if base_has(entry, key) {
            operations.push(Op::Delete(child_path(path, Seg::Key(key.clone()))));
        }
    }
    let mut normalized_container_write = false;
    let writes: Vec<(String, Json)> = entry
        .writes
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    for (key, value) in writes {
        if operations.len() > MAX_DELTA_OPERATIONS {
            return normalized_container_write;
        }
        if emit_object_write(context, node, path, operations, &key, value) {
            normalized_container_write = true;
        }
    }
    let entry = &context.nodes[node];
    for key in &entry.deletes {
        if operations.len() > MAX_DELTA_OPERATIONS {
            return normalized_container_write;
        }
        if base_has(entry, key) {
            operations.push(Op::Delete(child_path(path, Seg::Key(key.clone()))));
        }
    }
    normalized_container_write
}

fn build_array_plan(context: &mut OverlayContext, node: NodeId) -> ArrayPlan {
    let base_length = base_items(&context.nodes[node]).len();
    let overlay = array_overlay(context, node);
    if let Some(plan) = &overlay.plan {
        return plan.clone();
    }
    let pieces = pieces_of(overlay);
    let plan = ordered_array_plan(base_length, pieces)
        .unwrap_or_else(|| element_array_plan(base_length, pieces));
    overlay.plan = Some(plan.clone());
    plan
}

/// The plan when the retained base elements keep their order, the common case of inserts and removals: computed from
/// the pieces alone, so appending to a long array costs no walk over its elements. `None` when base elements moved.
fn ordered_array_plan(base_length: usize, pieces: &[Piece]) -> Option<ArrayPlan> {
    // Retained base ranges in piece order, `[first, last]` each; ordered means strictly ascending without overlap.
    let mut ranges: Vec<usize> = Vec::new();
    for piece in pieces {
        if piece.kind != PieceKind::Base || piece.length == 0 {
            continue;
        }
        if piece.step != 1 && piece.length > 1 {
            return None;
        }
        if ranges.last().is_some_and(|last| piece.start <= *last) {
            return None;
        }
        ranges.push(piece.start);
        ranges.push(piece.start + piece.length - 1);
    }
    // Unretained runs from the end backwards, as `start, length` pairs: after the last range, between ranges, before
    // the first.
    let mut remove_runs = Vec::new();
    let mut end = base_length;
    let mut index = ranges.len() as isize - 2;
    while index >= -2 {
        let start = if index >= 0 {
            ranges[index as usize + 1] + 1
        } else {
            0
        };
        if end > start {
            remove_runs.push(start);
            remove_runs.push(end - start);
        }
        if index >= 0 {
            end = ranges[index as usize];
        }
        index -= 2;
    }
    Some(ArrayPlan {
        remove_runs,
        permutation: None,
        insert_runs: insert_runs_of(pieces),
    })
}

/// The plan from a walk over every base element, for pieces that moved base elements.
fn element_array_plan(base_length: usize, pieces: &[Piece]) -> ArrayPlan {
    let mut retained = vec![false; base_length];
    let mut target_base = Vec::new();
    for piece in pieces {
        if piece.kind != PieceKind::Base {
            continue;
        }
        for offset in 0..piece.length {
            let index = piece.at(offset);
            retained[index] = true;
            target_base.push(index);
        }
    }
    let mut remove_runs = Vec::new();
    let mut end = base_length;
    while end > 0 {
        if retained[end - 1] {
            end -= 1;
            continue;
        }
        let mut start = end - 1;
        while start > 0 && !retained[start - 1] {
            start -= 1;
        }
        remove_runs.push(start);
        remove_runs.push(end - start);
        end = start;
    }
    let retained_base: Vec<usize> = (0..base_length).filter(|index| retained[*index]).collect();
    let permutation = if target_base
        .iter()
        .zip(retained_base.iter())
        .any(|(target, retained)| target != retained)
    {
        let positions: HashMap<usize, usize> = retained_base
            .iter()
            .enumerate()
            .map(|(index, value)| (*value, index))
            .collect();
        Some(target_base.iter().map(|value| positions[value]).collect())
    } else {
        None
    };
    ArrayPlan {
        remove_runs,
        permutation,
        insert_runs: insert_runs_of(pieces),
    }
}

/// Runs of consecutive insert pieces as `logical index, first piece, end piece` triples.
fn insert_runs_of(pieces: &[Piece]) -> Vec<usize> {
    let mut insert_runs = Vec::new();
    let mut logical_index = 0;
    let mut piece_index = 0;
    while piece_index < pieces.len() {
        let piece = pieces[piece_index];
        if piece.kind == PieceKind::Base {
            logical_index += piece.length;
            piece_index += 1;
            continue;
        }
        let start_piece = piece_index;
        while piece_index < pieces.len() && pieces[piece_index].kind != PieceKind::Base {
            logical_index += pieces[piece_index].length;
            piece_index += 1;
        }
        insert_runs.push(logical_index - range_length(pieces, start_piece, piece_index));
        insert_runs.push(start_piece);
        insert_runs.push(piece_index);
    }
    insert_runs
}

fn range_length(pieces: &[Piece], start: usize, end: usize) -> usize {
    pieces[start..end].iter().map(|piece| piece.length).sum()
}

fn emit_array_operations(
    context: &mut OverlayContext,
    node: NodeId,
    path: &[Seg],
    operations: &mut Vec<Op>,
    dense_regions: Option<&Vec<DenseRegion>>,
) {
    if let Some(regions) = dense_regions {
        for region in regions {
            if operations.len() > MAX_DELTA_OPERATIONS {
                return;
            }
            let items = clone_array_region(context, node, *region);
            operations.push(Op::Splice(
                path.to_vec(),
                region.start,
                region.length,
                items,
            ));
        }
    }
    if overlay_of(context, node).structural {
        let plan = build_array_plan(context, node);
        for run in plan.remove_runs.chunks(2) {
            if operations.len() > MAX_DELTA_OPERATIONS {
                return;
            }
            operations.push(Op::Splice(path.to_vec(), run[0], run[1], Vec::new()));
        }
        if let Some(permutation) = plan.permutation {
            operations.push(Op::Permute(path.to_vec(), permutation));
        }
        let pieces = pieces_of(array_overlay(context, node)).clone();
        for run in plan.insert_runs.chunks(3) {
            if operations.len() > MAX_DELTA_OPERATIONS {
                return;
            }
            let logical_index = run[0];
            let mut items = Vec::new();
            for piece in &pieces[run[1]..run[2]] {
                for offset in 0..piece.length {
                    let value = entry_value_at(context, node, *piece, piece.at(offset));
                    items.push(clone_stored(context, value));
                }
            }
            operations.push(Op::Splice(path.to_vec(), logical_index, 0, items));
        }
    }
    let overrides: Vec<(usize, Json)> = overlay_of(context, node)
        .base_overrides
        .iter()
        .map(|(index, value)| (*index, value.clone()))
        .collect();
    for (base_index, value) in overrides {
        if operations.len() > MAX_DELTA_OPERATIONS {
            return;
        }
        let Some(index) = find_entry_index(
            array_overlay(context, node),
            ParentKind::BaseEntry,
            base_index,
            None,
        ) else {
            continue;
        };
        if dense_regions.is_some_and(|regions| region_containing(regions, index)) {
            continue;
        }
        let before = base_items(&context.nodes[node])[base_index].clone();
        let after = clone_stored(context, value);
        emit_changed_value(
            operations,
            child_path(path, Seg::Index(index)),
            Some(&before),
            after,
        );
    }
}

fn clone_array_region(
    context: &mut OverlayContext,
    node: NodeId,
    region: DenseRegion,
) -> Vec<Json> {
    (region.start..region.start + region.length)
        .map(|index| array_value_at(context, node, index))
        .collect()
}

fn emit_changed_value(
    operations: &mut Vec<Op>,
    path: Path,
    before: Option<&Json>,
    after: Json,
) -> bool {
    if !after.is_container() && before.is_some_and(|before| before.same(&after)) {
        return false;
    }
    if let Some(before) = before
        && before.is_container()
        && after.is_container()
        && equal_trusted_json(before, &after)
    {
        return false;
    }
    if let (Some(Json::String(before)), Json::String(after)) = (before, &after) {
        // O(length): a writer that only appended uses appendText(), which skips this check.
        if after.len() > before.len() && after.starts_with(&**before) {
            operations.push(Op::Append(path, after[before.len()..].to_owned()));
            return true;
        }
        let shared = overlap(before, after, 65_536);
        if shared > 0 {
            operations.push(Op::Trim(path.clone(), pi_js::utf16_len(before) - shared));
            if pi_js::utf16_len(after) > shared {
                operations.push(Op::Append(path, owned_slice(after, shared, None)));
            }
            return true;
        }
    }
    operations.push(Op::Set(path, after));
    true
}

fn emit_set(operations: &mut Vec<Op>, path: &[Seg], value: Json) {
    if path.is_empty() {
        operations.push(Op::Replace(value));
    } else {
        operations.push(Op::Set(path.to_vec(), value));
    }
}

fn resolve_path(context: &mut OverlayContext, node: NodeId) -> Option<Path> {
    if let Some(path) = &context.nodes[node].prepared_path {
        return Some(path.clone());
    }
    let Some(parent) = node_parent(context, node) else {
        context.nodes[node].prepared_path = Some(Vec::new());
        return Some(Vec::new());
    };
    let parent_path = resolve_path(context, parent)?;
    let entry = &context.nodes[node];
    let path = if entry.parent_kind == ParentKind::Object {
        let key = entry.parent_key.key();
        let parent_entry = &context.nodes[parent];
        if !object_has(parent_entry, &key)
            || !object_value(parent_entry, &key).is_some_and(|value| value.same(&entry.base))
        {
            return None;
        }
        child_path(&parent_path, Seg::Key(key.into_owned()))
    } else {
        let kind = entry.parent_kind;
        let Seg::Index(source_index) = entry.parent_key else {
            return None;
        };
        let source = entry.parent_source;
        let base = entry.base.clone();
        let index = find_entry_index(array_overlay(context, parent), kind, source_index, source)?;
        let (piece, _) = locate_piece(overlay_of(context, parent), index);
        if !entry_value_at(context, parent, piece, source_index).same(&base) {
            return None;
        }
        child_path(&parent_path, Seg::Index(index))
    };
    context.nodes[node].prepared_path = Some(path.clone());
    Some(path)
}

fn ensure_piece_locations(overlay: &mut ArrayOverlay) {
    if overlay.base_locations.is_some() {
        return;
    }
    let mut base_locations = Vec::new();
    let mut insert_locations: HashMap<SourceId, Vec<PieceLocation>> = HashMap::new();
    let mut logical_start = 0;
    for piece in pieces_of(overlay) {
        let last = piece.at(piece.length - 1);
        let location = PieceLocation {
            piece: *piece,
            logical_start,
            minimum: piece.start.min(last),
            maximum: piece.start.max(last),
        };
        match piece.kind {
            PieceKind::Base => base_locations.push(location),
            PieceKind::Insert(source) => insert_locations.entry(source).or_default().push(location),
        }
        logical_start += piece.length;
    }
    base_locations.sort_by_key(|location| location.minimum);
    for locations in insert_locations.values_mut() {
        locations.sort_by_key(|location| location.minimum);
    }
    overlay.base_locations = Some(base_locations);
    overlay.insert_locations = Some(insert_locations);
}

fn find_entry_index(
    overlay: &mut ArrayOverlay,
    kind: ParentKind,
    source_index: usize,
    source: Option<SourceId>,
) -> Option<usize> {
    if kind == ParentKind::BaseEntry && !overlay.structural {
        return Some(source_index);
    }
    ensure_piece_locations(overlay);
    let locations = if kind == ParentKind::BaseEntry {
        overlay.base_locations.as_ref()?
    } else {
        overlay.insert_locations.as_ref()?.get(&source?)?
    };
    let low = locations.partition_point(|location| location.minimum <= source_index);
    let location = locations.get(low.checked_sub(1)?)?;
    if source_index > location.maximum {
        return None;
    }
    let offset = (source_index as isize - location.piece.start as isize) / location.piece.step;
    (offset >= 0 && (offset as usize) < location.piece.length)
        .then(|| location.logical_start + offset as usize)
}

fn ensure_operations(context: &mut OverlayContext) -> Result<Vec<Op>, TypeError> {
    if let Some(ops) = &context.ops {
        return Ok(ops.clone());
    }
    assert_readable(context)?;
    let ops = if context.replacement {
        let root = context.root.expect("an unreleased context has a root");
        let value = context.nodes[root].base.clone();
        let base = context.tracker.upgrade().and_then(|tracker| {
            let state = tracker.lock();
            (state.revision == context.base_revision).then(|| state.value.clone())
        });
        context.replacement_noop = base.is_some_and(|base| equal_trusted_json(&base, &value));
        if context.replacement_noop {
            Vec::new()
        } else {
            vec![Op::Replace(value)]
        }
    } else {
        emit_operations(context)
    };
    context.ops = Some(ops.clone());
    Ok(ops)
}

fn equal_trusted_json(left: &Json, right: &Json) -> bool {
    left.same(right) || left == right
}

fn abort_context(context: &mut OverlayContext) {
    if matches!(
        context.status,
        Status::Aborted | Status::Consumed | Status::Stale
    ) {
        return;
    }
    context.status = Status::Aborted;
    clear_context(context);
}

fn release_tracker_context(context: &OverlayContext) {
    if let Some(tracker) = context.tracker.upgrade() {
        tracker.lock().release_context(context.id);
    }
}

fn release_overlay_references(context: &mut OverlayContext) {
    release_tracker_context(context);
    context.overlay_released = true;
    context.dirty = Vec::new();
    context.nodes = Vec::new();
    context.raw_nodes = HashMap::new();
    context.ops = None;
    context.root = None;
    context.base_value = None;
}

fn clear_context(context: &mut OverlayContext) {
    // Upstream also empties every node so that retained Proxies keep nothing alive; Rust handles hold only the
    // context, so dropping the nodes is the same.
    release_overlay_references(context);
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn ops_json(prepared: &Prepared) -> Vec<serde_json::Value> {
        prepared
            .ops()
            .iter()
            .map(|op| op.to_json().to_value())
            .collect()
    }

    fn prepare_with(value: serde_json::Value, edit: impl FnOnce(&Draft)) -> (Tracker, Prepared) {
        let tracker = track(Json::from(value));
        let mut change = tracker.begin_change();
        edit(&change.state().unwrap());
        let prepared = change.prepare().unwrap();
        (tracker, prepared)
    }

    /// Prepares `edit` on `value`, checks the ops and that they replay to the prepared value, and adopts it.
    fn check(
        value: serde_json::Value,
        edit: impl FnOnce(&Draft),
        ops: serde_json::Value,
        after: serde_json::Value,
    ) {
        let (tracker, prepared) = prepare_with(value, edit);
        assert_eq!(serde_json::Value::Array(ops_json(&prepared)), ops);
        assert_eq!(prepared.value().to_value(), after);
        assert_eq!(
            apply_immutable(prepared.base(), prepared.ops()).unwrap(),
            *prepared.value()
        );
        tracker.adopt(&prepared).unwrap();
        assert_eq!(tracker.value().to_value(), after);
        assert_eq!(tracker.revision(), 1);
    }

    #[test]
    fn records_set_append_splice_and_delete_ops() {
        check(
            json!({ "n": 1, "text": "ab", "rows": [1], "gone": true }),
            |state| {
                state.set("n", 2.0).unwrap();
                append_text(state, "text", "c").unwrap();
                state.at("rows").unwrap().push([Json::from(2.0)]).unwrap();
                state.delete("gone").unwrap();
            },
            json!([
                ["s", ["n"], 2],
                ["a", ["text"], "c"],
                ["d", ["gone"]],
                ["p", ["rows"], 1, 0, [2]]
            ]),
            json!({ "n": 2, "text": "abc", "rows": [1, 2] }),
        );
    }

    #[test]
    fn records_an_assigned_object_as_one_set() {
        check(
            json!({ "other": { "label": "x" } }),
            |state| {
                state
                    .set("other", Json::from(json!({ "label": "y" })))
                    .unwrap();
            },
            json!([["s", ["other"], { "label": "y" }]]),
            json!({ "other": { "label": "y" } }),
        );
    }

    #[test]
    fn records_nested_writes_at_their_paths() {
        check(
            json!({ "a": { "b": { "c": 1 } }, "list": [{ "x": 1 }, { "x": 2 }] }),
            |state| {
                state
                    .at("a")
                    .unwrap()
                    .at("b")
                    .unwrap()
                    .set("c", 2.0)
                    .unwrap();
                state
                    .at("list")
                    .unwrap()
                    .at(1)
                    .unwrap()
                    .set("x", 3.0)
                    .unwrap();
            },
            json!([["s", ["a", "b", "c"], 2], ["s", ["list", 1, "x"], 3]]),
            json!({ "a": { "b": { "c": 2 } }, "list": [{ "x": 1 }, { "x": 3 }] }),
        );
    }

    #[test]
    fn writes_into_an_assigned_object_fold_into_its_set() {
        check(
            json!({ "a": 1 }),
            |state| {
                state.set("o", Json::from(json!({ "x": 1 }))).unwrap();
                state.at("o").unwrap().set("y", 2.0).unwrap();
            },
            json!([["s", ["o"], { "x": 1, "y": 2 }]]),
            json!({ "a": 1, "o": { "x": 1, "y": 2 } }),
        );
    }

    #[test]
    fn shift_then_unshift_records_a_structural_no_op() {
        check(
            json!({ "items": ["a", "b"] }),
            |state| {
                let items = state.at("items").unwrap();
                let first = items.shift().unwrap().unwrap();
                items.unshift([first]).unwrap();
            },
            json!([["p", ["items"], 0, 1, []], ["p", ["items"], 0, 0, ["a"]]]),
            json!({ "items": ["a", "b"] }),
        );
    }

    #[test]
    fn records_pop_splice_and_set_len() {
        check(
            json!({ "items": [1, 2, 3, 4, 5] }),
            |state| {
                let items = state.at("items").unwrap();
                assert_eq!(items.pop().unwrap(), Some(Json::from(5.0)));
                assert_eq!(
                    items
                        .splice(1, 1, [Json::from(9.0), Json::from(8.0)])
                        .unwrap(),
                    vec![Json::from(2.0)]
                );
                items.set_len(6).unwrap();
            },
            json!([
                ["p", ["items"], 4, 1, []],
                ["p", ["items"], 1, 1, []],
                ["p", ["items"], 1, 0, [9, 8]],
                ["p", ["items"], 5, 0, [null]]
            ]),
            json!({ "items": [1, 9, 8, 3, 4, null] }),
        );
    }

    #[test]
    fn records_a_reverse_as_a_permutation() {
        check(
            json!([1, 2, 3]),
            |state| state.reverse().unwrap(),
            json!([["m", [], [2, 1, 0]]]),
            json!([3, 2, 1]),
        );
    }

    #[test]
    fn records_a_sort_fill_and_copy_within() {
        check(
            json!([3, 10, 2]),
            |state| state.sort().unwrap(),
            json!([["m", [], [1, 2, 0]]]),
            json!([10, 2, 3]),
        );
        check(
            json!([1, 2, 3, 4]),
            |state| state.fill(Json::from(0.0), Some(1), Some(-1)).unwrap(),
            json!([["p", [], 1, 2, []], ["p", [], 1, 0, [0, 0]]]),
            json!([1, 0, 0, 4]),
        );
        check(
            json!([1, 2, 3, 4]),
            |state| state.copy_within(0, 2, None).unwrap(),
            json!([["p", [], 0, 2, []], ["p", [], 0, 0, [3, 4]]]),
            json!([3, 4, 3, 4]),
        );
    }

    #[test]
    fn records_array_index_writes_and_appends() {
        check(
            json!({ "rows": ["a", "b"] }),
            |state| {
                let rows = state.at("rows").unwrap();
                rows.set(0, "z").unwrap();
                rows.set(2, "c").unwrap();
            },
            json!([["p", ["rows"], 2, 0, ["c"]], ["s", ["rows", 0], "z"]]),
            json!({ "rows": ["z", "b", "c"] }),
        );
    }

    #[test]
    fn records_string_edits_as_append_and_trim() {
        check(
            json!({ "a": "hello", "b": "hello world" }),
            |state| {
                state.set("a", "hello there").unwrap();
                state.set("b", "world!").unwrap();
            },
            json!([["a", ["a"], " there"], ["t", ["b"], 6], ["a", ["b"], "!"]]),
            json!({ "a": "hello there", "b": "world!" }),
        );
    }

    #[test]
    fn records_a_readded_key_as_delete_then_set() {
        check(
            json!({ "a": 1, "b": 2 }),
            |state| {
                state.delete("a").unwrap();
                state.set("a", 3.0).unwrap();
            },
            json!([["d", ["a"]], ["s", ["a"], 3]]),
            json!({ "b": 2, "a": 3 }),
        );
    }

    #[test]
    fn no_op_writes_prepare_no_ops_and_keep_the_base() {
        let (tracker, prepared) = prepare_with(json!({ "a": 1, "o": { "x": 1 } }), |state| {
            state.set("a", 1.0).unwrap();
            state.set("o", Json::from(json!({ "x": 1 }))).unwrap();
        });
        assert!(prepared.ops().is_empty());
        assert!(prepared.value().same(prepared.base()));
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn handles_follow_their_element_through_a_reorder() {
        check(
            json!([{ "id": 1 }, { "id": 2 }]),
            |state| {
                let first = state.at(0).unwrap();
                state.reverse().unwrap();
                first.set("seen", true).unwrap();
                assert_eq!(
                    state.get(1).unwrap().unwrap().to_value(),
                    json!({ "id": 1, "seen": true })
                );
            },
            json!([["m", [], [1, 0]], ["s", [1, "seen"], true]]),
            json!([{ "id": 2 }, { "id": 1, "seen": true }]),
        );
    }

    #[test]
    fn reserved_keys_fold_into_a_set_of_their_object() {
        check(
            json!({ "o": { "a": 1 } }),
            |state| state.at("o").unwrap().set("constructor", 1.0).unwrap(),
            json!([["s", ["o"], { "a": 1, "constructor": 1 }]]),
            json!({ "o": { "a": 1, "constructor": 1 } }),
        );
    }

    #[test]
    fn prepare_replace_records_a_replace_unless_equal() {
        let tracker = track(Json::from(json!({ "a": 1 })));
        let same = tracker
            .prepare_replace(Json::from(json!({ "a": 1 })))
            .unwrap();
        assert!(same.ops().is_empty());
        assert!(same.value().same(same.base()));
        let replaced = tracker
            .prepare_replace(Json::from(json!({ "b": 2 })))
            .unwrap();
        assert_eq!(ops_json(&replaced), vec![json!(["r", { "b": 2 }])]);
        tracker.adopt(&replaced).unwrap();
        assert_eq!(tracker.value().to_value(), json!({ "b": 2 }));
    }

    #[test]
    fn adopting_a_change_makes_its_competitors_stale() {
        let tracker = track(Json::from(json!({ "n": 0 })));
        let mut first = tracker.begin_change();
        let mut second = tracker.begin_change();
        let draft = second.state().unwrap();
        first.state().unwrap().set("n", 1.0).unwrap();
        let prepared = first.prepare().unwrap();
        tracker.adopt(&prepared).unwrap();
        assert_eq!(
            draft.set("n", 2.0).unwrap_err().message,
            "Cannot use a settled overlay"
        );
        assert_eq!(
            tracker.adopt(&prepared).unwrap_err(),
            TrackerError::Error("Prepared change has already been used".to_owned())
        );
        assert!(second.prepare().is_err());
    }

    #[test]
    fn joins_appends_and_falls_back_to_the_comparison_after_an_assignment() {
        check(
            json!({ "a": "x", "b": "y" }),
            |state| {
                append_text(state, "a", "1").unwrap();
                append_text(state, "a", "2").unwrap();
                state.set("b", "yz").unwrap();
                append_text(state, "b", "!").unwrap();
            },
            json!([["a", ["a"], "12"], ["a", ["b"], "z!"]]),
            json!({ "a": "x12", "b": "yz!" }),
        );
    }

    #[test]
    fn sort_by_runs_its_comparator_without_the_lock() {
        check(
            json!([{ "n": 2 }, { "n": 1 }]),
            |state| {
                state
                    .sort_by(|left, right| {
                        assert_eq!(state.len().unwrap(), 2);
                        let key = |value: &Json| value.get("n").and_then(Json::as_f64).unwrap();
                        key(left).total_cmp(&key(right))
                    })
                    .unwrap();
            },
            json!([["m", [], [1, 0]]]),
            json!([{ "n": 1 }, { "n": 2 }]),
        );
    }

    #[test]
    fn writes_through_a_replaced_handle_are_not_recorded() {
        check(
            json!({ "a": { "x": 0 } }),
            |state| {
                let old = state.at("a").unwrap();
                state.set("a", Json::from(json!({ "y": 1 }))).unwrap();
                old.set("x", 5.0).unwrap();
                assert_eq!(old.value().unwrap().to_value(), json!({ "x": 5 }));
            },
            json!([["s", ["a"], { "y": 1 }]]),
            json!({ "a": { "y": 1 } }),
        );
    }

    #[test]
    fn dense_element_writes_fold_into_one_region_splice() {
        let rows: Vec<serde_json::Value> = (0..300).map(|index| json!({ "i": index })).collect();
        let (tracker, prepared) = prepare_with(json!({ "rows": rows }), |state| {
            let rows = state.at("rows").unwrap();
            for index in 0..300 {
                rows.at(index).unwrap().set("done", true).unwrap();
            }
        });
        assert_eq!(prepared.ops().len(), 1);
        let Op::Splice(path, 0, 300, items) = &prepared.ops()[0] else {
            panic!("expected a region splice, got {:?}", prepared.ops());
        };
        assert_eq!(path, &vec![Seg::from("rows")]);
        assert_eq!(items[299].to_value(), json!({ "i": 299, "done": true }));
        assert_eq!(
            apply_immutable(prepared.base(), prepared.ops()).unwrap(),
            *prepared.value()
        );
        tracker.adopt(&prepared).unwrap();
    }

    #[test]
    fn more_than_4096_ops_become_one_replace() {
        let (_, prepared) = prepare_with(json!({}), |state| {
            for index in 0..5_000 {
                state.set(format!("k{index}"), 1.0).unwrap();
            }
        });
        assert_eq!(prepared.ops().len(), 1);
        assert_eq!(prepared.ops()[0].verb(), "r");
        assert_eq!(prepared.value().as_object().unwrap().len(), 5_000);
    }

    #[test]
    fn append_text_needs_a_string() {
        let tracker = track(Json::from(json!({ "n": 1 })));
        let change = tracker.begin_change();
        let state = change.state().unwrap();
        assert_eq!(
            append_text(&state, "n", "x").unwrap_err().message,
            "appendText() needs a string at \"n\""
        );
    }
}
