//! Port of packages/durable/src/harness/view.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `conversationViews()` finds the mounts by the Harness's Session: `harness` is the `SessionImpl` (or an `Arc` of
//!   it) the mounts were made for. Upstream keys a `WeakMap` by the Harness object.
//! - `ViewObserver` has `is_watch()`, for `closeEndOf()`'s `instanceof Watch`.
//! - `attach` returns the observer `create` made for the caller next to the one the mount advances, since Rust
//!   cannot narrow one trait object to its concrete type.
//! - The mounted documents are read on first use, not at module load: the built-in tokens are statics.
//! - `observe`, `watch` and `attach` are plain functions that put the attachment on the Session line at the call, as
//!   upstream's do before their first `await`, and return the rest as a future.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use chord::context::{Context, without_abort_signal};
use chord::delta::{Json, Op, Seg, apply_immutable, op_at};
use chord::watch::{PlainError, Watch, WatchCall, WatchEnd, WatchHandle};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::documents::AnyDocToken;
use crate::harness::agent::AGENT_DOC;
use crate::harness::inbox::INBOX_DOC;
use crate::harness::live::LIVE_DOC;
use crate::harness::provider::PROVIDER_DOC;
use crate::harness::usage::USAGE_DOC;
use crate::harness::util::closed_error;
use crate::ids::id_from_number;
use crate::session::session::{
    GuardedObserver, ObservedCommit, SessionImpl, SyncObserver, close_ends, contained,
    guard_observer,
};
use crate::types::{
    CommitChange, ConversationId, ConversationRecord, Cursor, DocumentCommitChange, DocumentId,
    EntryId, EntryQuery, EntryRecord, JsonObject, Observation, Observer, ObserverAdvance,
    ReportInfo, ScanOrder, Storage, TableCommitChange,
};

/// Structural view of one conversation: a window over its transcript and its built-in documents (spec §9.3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConversationView {
    pub conversation: ConversationRecord,
    /// A window over the transcript, its fork-aware history (`Conversation.entries()`), in entry ID order. Head
    /// markers such as compaction summaries sit where they were written; their `head` tells where the entries they
    /// summarize end. Revisions share the list while it is unchanged, and each entry while it stays in the window.
    pub entries: Arc<[Arc<EntryRecord>]>,
    /// ID of the entry just before the window; absent when the window starts the transcript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<EntryId>,
    /// Built-in conversation documents keyed by kind; absent documents are absent.
    pub docs: IndexMap<String, JsonObject>,
}

impl From<ConversationView> for Json {
    fn from(view: ConversationView) -> Self {
        Json::from(serde_json::to_value(&view).expect("a conversation view serializes"))
    }
}

/// Which entries a view's window holds (spec §9.3). The window holds between `min` and `max` entries: it starts with
/// the newest `min` entries, takes appends, and once it would hold more than `max`, drops its oldest in one splice down
/// to `min`. With `from`, it starts at `from` instead when at most `max` entries are at or after it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct ConversationWindow {
    /// Where the first value's window starts, inclusive, such as right after the newest entry a client has
    /// (`ConversationTranscript.resume`). It selects only that first value: every entry committed after the attachment
    /// is appended, whatever its ID. A `from` past the newest entry starts the window empty, with `before` the newest
    /// entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<EntryId>,
    /// Default 50; an integer, at least 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// Default `2 * min`; an integer, at least `min`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
}

/// Default `ConversationWindow.min`.
const DEFAULT_WINDOW_MIN: f64 = 50.0;

/// Receives each next revision of one observer's window, and the Session's close.
pub trait ViewObserver: Send + Sync {
    fn advance(&self, call: WatchCall<ConversationView>, context: &Context);
    /// The Session closed (`ended`), or failed (`failed`).
    fn end(&self, end: WatchEnd);
    /// Whether it is a watch (`instanceof Watch`), which a close ends as an app's watch.
    fn is_watch(&self) -> bool {
        false
    }
}

impl ViewObserver for Watch<ConversationView> {
    fn advance(&self, call: WatchCall<ConversationView>, context: &Context) {
        Watch::advance(self, call, context);
    }

    fn end(&self, end: WatchEnd) {
        Watch::end(self, end);
    }

    fn is_watch(&self) -> bool {
        true
    }
}

impl ViewObserver for GuardedObserver<WatchCall<ConversationView>> {
    fn advance(&self, call: WatchCall<ConversationView>, context: &Context) {
        GuardedObserver::advance(self, &call, context);
    }

    fn end(&self, end: WatchEnd) {
        GuardedObserver::end(self, end);
    }
}

/// A host's `Observer` of the view as the guard runs it.
struct ObserverAdapter(Arc<dyn Observer<ConversationView>>);

impl SyncObserver<WatchCall<ConversationView>> for ObserverAdapter {
    fn advance(&self, call: &WatchCall<ConversationView>, context: &Context) -> ObserverAdvance {
        self.0.advance(call.clone(), context)
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        self.0.end(end)
    }
}

/// The documents a mount shows, and their kinds.
pub(crate) struct Mounted {
    tokens: Vec<AnyDocToken>,
    kinds: HashSet<String>,
}

impl Mounted {
    pub(crate) fn new(tokens: Vec<AnyDocToken>) -> Self {
        let kinds = tokens
            .iter()
            .map(|token| token.definition.kind.clone())
            .collect();
        Self { tokens, kinds }
    }
}

static MOUNTED: LazyLock<Mounted> = LazyLock::new(|| {
    Mounted::new(vec![
        AGENT_DOC.erased(),
        LIVE_DOC.erased(),
        INBOX_DOC.erased(),
        PROVIDER_DOC.erased(),
        USAGE_DOC.erased(),
    ])
});

const SCAN_PAGE_SIZE: usize = 256;

/// One observer of a mount and its window: the bounds and the revision it was last given, from which the next one is
/// derived (its entries and `before`: a publication's splices are positions in it). Its `value` is replaced at each
/// revision, so the mount keeps no earlier one.
struct Windowed {
    min: usize,
    max: usize,
    value: Mutex<ConversationView>,
    observer: Arc<dyn ViewObserver>,
}

/// Where an observer's release finds its `Windowed`: none until it is registered; a release before that drops
/// nothing.
type WindowSlot = Arc<Mutex<Option<Arc<Windowed>>>>;

/// What changes in a mount.
struct MountState {
    docs: IndexMap<String, JsonObject>,
    /// Mounted incarnation and definition version per kind; another incarnation or version is set whole.
    incarnations: HashMap<String, (DocumentId, u32)>,
    observers: Vec<Arc<Windowed>>,
}

/// One conversation's mount: the documents it shows, shared by every observer, and the observers, each with its own
/// window over the entries.
struct Mount {
    conversation: ConversationRecord,
    state: Mutex<MountState>,
}

/// A Session and the mounts made for it.
type Registered = (Weak<SessionImpl>, Weak<ConversationViews>);

/// Mounts by the Session they were made for.
static VIEWS: LazyLock<Mutex<Vec<Registered>>> = LazyLock::new(|| Mutex::new(Vec::new()));

/// The view mounts of a Harness, for adapters built on them. Upstream finds them by the Harness object; Rust finds
/// them by its Session, `harness` being an `Arc<dyn Harness>`, the `SessionImpl`, or an `Arc<SessionImpl>`.
pub fn conversation_views(
    harness: &dyn std::any::Any,
) -> Result<Arc<ConversationViews>, AbortReason> {
    let of_harness = harness
        .downcast_ref::<Arc<dyn crate::harness::types::Harness>>()
        .and_then(|harness| crate::harness::harness::harness_impl(harness.as_ref()))
        .or_else(|| harness.downcast_ref::<crate::harness::harness::HarnessImpl>())
        .map(|harness| Arc::as_ptr(harness.session()));
    let session: Option<*const SessionImpl> = of_harness
        .or_else(|| {
            harness
                .downcast_ref::<SessionImpl>()
                .map(|session| session as *const SessionImpl)
        })
        .or_else(|| harness.downcast_ref::<Arc<SessionImpl>>().map(Arc::as_ptr));
    let found = session.and_then(|session| {
        VIEWS
            .lock()
            .iter()
            .find(|(each, _)| std::ptr::eq(each.as_ptr(), session))
            .and_then(|(_, views)| views.upgrade())
    });
    found.ok_or_else(|| plain_error("Not a Harness"))
}

fn plain_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

fn range_error(message: String) -> AbortReason {
    AbortReason::error(crate::env::line_scan::RangeError { message })
}

/// A window with its defaults applied.
#[derive(Debug, Clone, Copy)]
struct WindowBounds {
    from: Option<EntryId>,
    min: usize,
    max: usize,
}

/// `Number.isSafeInteger`.
fn is_safe_integer(value: f64) -> bool {
    value.is_finite() && value.trunc() == value && value.abs() <= 9_007_199_254_740_991.0
}

/// `window` with its defaults; fails with a `RangeError` for bounds that are not integers or `max` below `min`.
fn resolve_window(window: Option<&ConversationWindow>) -> Result<WindowBounds, AbortReason> {
    let min = window
        .and_then(|window| window.min)
        .unwrap_or(DEFAULT_WINDOW_MIN);
    if !is_safe_integer(min) || min < 1.0 {
        return Err(range_error(format!(
            "Window min must be an integer >= 1, got {}",
            pi_js::number_to_string(min)
        )));
    }
    let max = window.and_then(|window| window.max).unwrap_or(2.0 * min);
    if !is_safe_integer(max) || max < min {
        return Err(range_error(format!(
            "Window max must be an integer >= min ({}), got {}",
            pi_js::number_to_string(min),
            pi_js::number_to_string(max)
        )));
    }
    Ok(WindowBounds {
        from: window.and_then(|window| window.from),
        min: min as usize,
        max: max as usize,
    })
}

/// What `attach` resolves with: the observer `create` made for the caller, its release as `detach`, and the window's
/// first revision.
struct Attached<O> {
    observer: O,
    detach: crate::types::Detach,
    value: ConversationView,
}

/// The Harness's conversation view mounts: at most one per conversation, built on the Session line by its first
/// observer and dropped with its last. Each mount advances from the Session's commits as memory adopts them, deferred
/// ones (`CommitPersistence`) before they are stored, and hands each observer the next revision of its own window.
pub struct ConversationViews {
    session: Arc<SessionImpl>,
    mounts: Mutex<HashMap<ConversationId, Arc<Mount>>>,
    closed: AtomicBool,
    mounted: &'static LazyLock<Mounted>,
    weak: Weak<ConversationViews>,
}

impl ConversationViews {
    pub fn new(session: Arc<SessionImpl>) -> Arc<Self> {
        Self::with_mounted(session, &MOUNTED)
    }

    /// Mounts that show the documents of `mounted`.
    pub(crate) fn with_mounted(
        session: Arc<SessionImpl>,
        mounted: &'static LazyLock<Mounted>,
    ) -> Arc<Self> {
        let views = Arc::new_cyclic(|weak| Self {
            session: session.clone(),
            mounts: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            mounted,
            weak: weak.clone(),
        });
        {
            let mut registry = VIEWS.lock();
            registry.retain(|(session, _)| session.strong_count() > 0);
            registry.push((Arc::downgrade(&session), Arc::downgrade(&views)));
        }
        let follower = Arc::downgrade(&views);
        // A closed Session takes no listener; its mounts then never attach, as every read on its line fails.
        let _ = session.follow_commits(Arc::new(move |publication, context| {
            let Some(views) = follower.upgrade() else {
                return Ok(());
            };
            let mounts: Vec<(ConversationId, Arc<Mount>)> = views
                .mounts
                .lock()
                .iter()
                .map(|(id, mount)| (*id, mount.clone()))
                .collect();
            for (id, mount) in mounts {
                advance(
                    id,
                    &mount,
                    &views.mounted.kinds,
                    publication,
                    context,
                    &|error| views.report(error),
                )?;
            }
            Ok(())
        }));
        let closer = Arc::downgrade(&views);
        let _ = session.try_subscribe_close(Arc::new(move || {
            let Some(views) = closer.upgrade() else {
                return Ok(());
            };
            views.closed.store(true, Ordering::SeqCst);
            let ends = close_ends(views.session.failure().as_ref());
            let observers: Vec<Arc<dyn ViewObserver>> = views
                .mounts
                .lock()
                .values()
                .flat_map(|mount| {
                    mount
                        .state
                        .lock()
                        .observers
                        .iter()
                        .map(|windowed| windowed.observer.clone())
                        .collect::<Vec<_>>()
                })
                .collect();
            for observer in observers {
                let end = if observer.is_watch() {
                    ends.watch.clone()
                } else {
                    ends.observer.clone()
                };
                // A watch's end and a guarded observer's cannot fail: the guard reports the host observer's throw.
                observer.end(end);
            }
            views.mounts.lock().clear();
            Ok(())
        }));
        views
    }

    fn arc(&self) -> Arc<Self> {
        self.weak
            .upgrade()
            .expect("a ConversationViews method runs while it is alive")
    }

    // early: needed by durable-harness-tests-lifecycle
    /// The number of conversation view mounts, for tests that check no cancelled observer kept one; upstream's test
    /// compares view values by identity, which a Rust value does not have.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn mount_count(&self) -> usize {
        self.mounts.lock().len()
    }

    /// Report an observer's listener error through the Harness.
    pub fn report(&self, error: AbortReason) {
        self.session.report(error, ReportInfo::ListenerError, None);
    }

    /// Attach a synchronous observer of the view (`Harness.observeConversation()`), behind `guardObserver()`;
    /// `context` governs only the attachment. The attachment takes its place on the line at the call.
    pub fn observe(
        &self,
        id: ConversationId,
        observer: Arc<dyn Observer<ConversationView>>,
        context: &Context,
        window: Option<ConversationWindow>,
    ) -> BoxFuture<'static, Result<Observation<ConversationView>, AbortReason>> {
        // The guard drops its detach once it detaches or ends; until then the detach keeps the Session and its owner,
        // as upstream's report does. The report holds the Session weakly (`guard_report`), since work the observer's
        // `advance` returns holds it on the Session's core.
        let session = self.session.keep_alive();
        let attaching = self.attach(
            id,
            window,
            move |_value, release| {
                // `(error) => this.report(error)`: the guard's context is dropped, so a listener error records
                // no report event on a context.
                let report = session.guard_report(false);
                let guarded = Arc::new(guard_observer(
                    Arc::new(ObserverAdapter(observer))
                        as Arc<dyn SyncObserver<WatchCall<ConversationView>>>,
                    Box::new(move || {
                        release();
                        drop(session);
                    }),
                    report,
                ));
                (guarded.clone(), guarded as Arc<dyn ViewObserver>)
            },
            context,
        );
        let context = context.clone();
        async move {
            let attached = attaching.await?;
            if let Some(signal) = context.abort_signal()
                && signal.aborted()
            {
                (attached.detach)();
                return Err(signal.reason().unwrap_or_else(|| plain_error("aborted")));
            }
            let guarded = attached.observer;
            Ok(Observation {
                value: attached.value,
                detach: crate::session::core_thread::detach_here(Arc::new(move || {
                    guarded.detach()
                })),
            })
        }
        .boxed()
    }

    /// A serialized watch of the view, an observer of its mount; aborting `context` ends it `aborted`. The
    /// attachment takes its place on the line at the call.
    pub fn watch(
        &self,
        id: ConversationId,
        context: &Context,
        window: Option<ConversationWindow>,
    ) -> BoxFuture<'static, Result<Arc<dyn WatchHandle<ConversationView>>, AbortReason>> {
        // The watch drops the report once it ends; until then it keeps the Session and its owner, as upstream's does.
        let session = self.session.keep_alive();
        let spawn = self.session.core().watch_spawn();
        let attaching = self.attach(
            id,
            window,
            move |value, release| {
                let watch = Arc::new(Watch::with_spawn(
                    value,
                    move || release(),
                    move |error| session.report(error, ReportInfo::ListenerError, None),
                    spawn,
                ));
                (watch.clone(), watch as Arc<dyn ViewObserver>)
            },
            context,
        );
        let context = context.clone();
        async move {
            let observer = attaching.await?.observer;
            if let Some(signal) = context.abort_signal() {
                if signal.aborted() {
                    observer.abort();
                    return Err(signal.reason().unwrap_or_else(|| plain_error("aborted")));
                }
                // Installed once, on a fresh watch.
                let _ = observer.observe_abort(signal);
            }
            Ok(observer as Arc<dyn WatchHandle<ConversationView>>)
        }
        .boxed()
    }

    /// Register an observer created from its window's first revision, atomically on the Session line: it sees every
    /// later publication and nothing earlier. `release` drops it, and the mount with its last observer. Resolves with
    /// the observer, its release as `detach`, and that first revision, which the mount stops keeping at the next one.
    /// The mount is looked up after the window's read: one its last observer let go of meanwhile missed the
    /// publications since, so it is hydrated again rather than put back stale. An absent conversation is rejected
    /// before the read. The window is resolved, and the read takes its place on the line, at the call.
    fn attach<O: Send + 'static>(
        &self,
        id: ConversationId,
        window: Option<ConversationWindow>,
        create: impl FnOnce(ConversationView, crate::types::Detach) -> (O, Arc<dyn ViewObserver>)
        + Send
        + 'static,
        context: &Context,
    ) -> BoxFuture<'static, Result<Attached<O>, AbortReason>> {
        let bounds = match resolve_window(window.as_ref()) {
            Ok(bounds) => bounds,
            Err(error) => return futures::future::ready(Err(error)).boxed(),
        };
        let this = self.arc();
        let context = context.clone();
        self.session.read_on_line(move |storage| {
            async move {
                // The record never changes: a mount's, else the stored one (the read `build` made before), absent
                // rejected first.
                let mounted = this.mounts.lock().get(&id).cloned();
                let conversation = match mounted {
                    Some(mount) => Some(mount.conversation.clone()),
                    None => storage.conversation(id, &context).await?,
                };
                let Some(conversation) = conversation else {
                    return Err(plain_error(format!("Conversation {id} does not exist")));
                };
                let (entries, before) = load_window(&*storage, id, bounds, &context).await?;
                // No await between this lookup and the registration below once a mount is found: a mount found
                // here is the one publications advance.
                let existing = this.mounts.lock().get(&id).cloned();
                let mount = match existing {
                    Some(mount) => mount,
                    None => this.build(conversation, &context).await?,
                };
                let docs = mount.state.lock().docs.clone();
                let value = view(&mount.conversation, entries, before, docs);
                let slot: WindowSlot = Arc::new(Mutex::new(None));
                let detach = this.release(id, &mount, &slot);
                let (observer, advanced) = create(value.clone(), detach.clone());
                // Close or cancellation may begin while the mount hydrates; register nothing then.
                if this.closed.load(Ordering::SeqCst) {
                    return Err(closed_error(this.session.failure().as_ref()));
                }
                if let Some(signal) = context.abort_signal() {
                    signal.throw_if_aborted()?;
                }
                let windowed = Arc::new(Windowed {
                    min: bounds.min,
                    max: bounds.max,
                    value: Mutex::new(value.clone()),
                    observer: advanced,
                });
                *slot.lock() = Some(windowed.clone());
                this.mounts.lock().insert(id, mount.clone());
                mount.state.lock().observers.push(windowed);
                Ok(Attached {
                    observer,
                    detach,
                    value,
                })
            }
            .boxed()
        })
    }

    /// The release of the observer `slot` will hold: it drops that observer, and `mount` with its last one. Until it
    /// runs it keeps the views, their Session and its owner, and the mount, as upstream's closure does: an attached
    /// observer someone references keeps what it observes. The cycle through the mount's observers ends when it runs.
    fn release(
        &self,
        id: ConversationId,
        mount: &Arc<Mount>,
        slot: &WindowSlot,
    ) -> crate::types::Detach {
        let attached = Mutex::new(Some((self.arc(), mount.clone(), self.session.keep_alive())));
        let slot = slot.clone();
        Arc::new(move || {
            let Some((views, mount, _keep_alive)) = attached.lock().take() else {
                return;
            };
            let windowed = slot.lock().clone();
            let empty = {
                let mut state = mount.state.lock();
                if let Some(windowed) = windowed {
                    state.observers.retain(|each| !Arc::ptr_eq(each, &windowed));
                }
                state.observers.is_empty()
            };
            if empty {
                let mut mounts = views.mounts.lock();
                if mounts
                    .get(&id)
                    .is_some_and(|each| Arc::ptr_eq(each, &mount))
                {
                    mounts.remove(&id);
                }
            }
        })
    }

    /// Hydrate a mount of `conversation` on the line: its documents, read through the line.
    async fn build(
        &self,
        conversation: ConversationRecord,
        context: &Context,
    ) -> Result<Arc<Mount>, AbortReason> {
        let mut docs = IndexMap::new();
        let mut incarnations = HashMap::new();
        for token in &self.mounted.tokens {
            let Some(loaded) = self
                .session
                .conversation_document_on_line(token, conversation.id, context)
                .await?
            else {
                continue;
            };
            let kind = token.definition.kind.clone();
            docs.insert(kind.clone(), loaded.value);
            incarnations.insert(kind, (loaded.record.id, loaded.version));
        }
        Ok(Arc::new(Mount {
            conversation,
            state: Mutex::new(MountState {
                docs,
                incarnations,
                observers: Vec::new(),
            }),
        }))
    }
}

/// A view revision; `before` is a key only when set.
fn view(
    conversation: &ConversationRecord,
    entries: Arc<[Arc<EntryRecord>]>,
    before: Option<EntryId>,
    docs: IndexMap<String, JsonObject>,
) -> ConversationView {
    ConversationView {
        conversation: conversation.clone(),
        entries,
        before,
        docs,
    }
}

/// A new observer's window, read on the Session line with bounded scans: the entries from `from` when at most `max`
/// are at or after it, otherwise the newest `min`, and the entry before them.
async fn load_window(
    storage: &dyn Storage,
    conversation_id: ConversationId,
    bounds: WindowBounds,
    context: &Context,
) -> Result<(Arc<[Arc<EntryRecord>]>, Option<EntryId>), AbortReason> {
    let WindowBounds { from, min, max } = bounds;
    if let Some(from) = from {
        let query = EntryQuery {
            min_entry_id: Some(from),
            order: Some(ScanOrder::Ascending),
            ..EntryQuery::new(conversation_id)
        };
        let since = scan_up_to(storage, &query, max + 1, context).await?;
        if since.len() <= max {
            let previous = match from.0.checked_sub(1) {
                None => None,
                Some(before) => {
                    let query = EntryQuery {
                        max_entry_id: Some(id_from_number(before)),
                        ..EntryQuery::new(conversation_id)
                    };
                    storage
                        .scan_entries(&query, 1, None, context)
                        .await?
                        .items
                        .into_iter()
                        .next()
                }
            };
            return Ok((shared(since), previous.map(|entry| entry.id)));
        }
    }
    let mut newest =
        scan_up_to(storage, &EntryQuery::new(conversation_id), min + 1, context).await?;
    let before = if newest.len() > min {
        newest.pop().map(|entry| entry.id)
    } else {
        None
    };
    newest.reverse();
    Ok((shared(newest), before))
}

/// Entries as a view's shared list.
fn shared(entries: Vec<EntryRecord>) -> Arc<[Arc<EntryRecord>]> {
    entries.into_iter().map(Arc::new).collect()
}

/// Up to `limit` entries of `query`, following cursors past short pages.
async fn scan_up_to(
    storage: &dyn Storage,
    query: &EntryQuery,
    limit: usize,
    context: &Context,
) -> Result<Vec<EntryRecord>, AbortReason> {
    let mut entries = Vec::new();
    let mut cursor: Option<Cursor> = None;
    loop {
        let page = storage
            .scan_entries(
                query,
                SCAN_PAGE_SIZE.min(limit - entries.len()),
                cursor.as_ref(),
                context,
            )
            .await?;
        entries.extend(page.items);
        cursor = page.next;
        if cursor.is_none() || entries.len() >= limit {
            return Ok(entries);
        }
    }
}

/// An entry as the JSON a splice inserts.
fn entry_json(entry: &EntryRecord) -> Json {
    Json::from(serde_json::to_value(entry).expect("an entry record serializes"))
}

/// Derive the mount's operations from one publication and hand each observer the next revision of its window; one
/// that throws is reported through `report`, and the others still get theirs. Documents are applied once and shared;
/// each window takes the appended entries and, past its `max`, drops its oldest down to its `min` in one splice.
fn advance(
    id: ConversationId,
    mount: &Mount,
    kinds: &HashSet<String>,
    publication: &ObservedCommit,
    context: &Context,
    report: &dyn Fn(AbortReason),
) -> Result<(), AbortReason> {
    let mut doc_ops: Vec<Op> = Vec::new();
    // Entry writes are published in ID order.
    let mut appended: Vec<Arc<EntryRecord>> = Vec::new();
    let documents: Vec<&DocumentCommitChange> = match publication {
        ObservedCommit::Stored { changes, .. } => changes
            .iter()
            .filter_map(|change| match change {
                CommitChange::Table(TableCommitChange::Entry { value })
                    if value.conversation_id == id =>
                {
                    appended.push(Arc::new(value.clone()));
                    None
                }
                CommitChange::Document(change) => Some(change),
                _ => None,
            })
            .collect(),
        ObservedCommit::Memory { changes } => changes.iter().collect(),
    };
    let observers = {
        let mut state = mount.state.lock();
        for change in documents {
            let (record, conversation_id) = match change {
                DocumentCommitChange::Change {
                    record,
                    conversation_id,
                    ..
                }
                | DocumentCommitChange::Retire {
                    record,
                    conversation_id,
                } => (record, *conversation_id),
                DocumentCommitChange::Copy { .. } => continue,
            };
            if conversation_id != Some(id) {
                continue;
            }
            let kind = &record.kind;
            if !kinds.contains(kind) || record.key.is_some() {
                continue;
            }
            let path: Vec<Seg> = vec![Seg::Key("docs".to_owned()), Seg::Key(kind.clone())];
            let mounted = state.incarnations.get(kind).copied();
            match change {
                DocumentCommitChange::Retire { .. } => {
                    if mounted.map(|(id, _)| id) != Some(record.id) {
                        continue;
                    }
                    state.incarnations.remove(kind);
                    doc_ops.push(Op::Delete(path));
                }
                DocumentCommitChange::Change {
                    version,
                    value,
                    ops,
                    ..
                } => {
                    if mounted == Some((record.id, *version)) {
                        doc_ops.extend(ops.iter().map(|op| op_at(&path, op)));
                    } else {
                        state
                            .incarnations
                            .insert(kind.clone(), (record.id, *version));
                        doc_ops.push(Op::Set(path, value.clone()));
                    }
                }
                DocumentCommitChange::Copy { .. } => {}
            }
        }
        if doc_ops.is_empty() && appended.is_empty() {
            return Ok(());
        }
        if !doc_ops.is_empty() {
            let docs = Json::object(chord::delta::JsonObject::from_iter([(
                "docs".to_owned(),
                Json::object(state.docs.clone().into_iter().collect()),
            )]));
            let applied = apply_immutable(&docs, &doc_ops).map_err(AbortReason::error)?;
            state.docs = applied
                .get("docs")
                .and_then(Json::as_object)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .collect();
        }
        (state.observers.clone(), state.docs.clone())
    };
    let (observers, docs) = observers;
    let frame_context = without_abort_signal(context);
    let inserted: Vec<Json> = appended.iter().map(|entry| entry_json(entry)).collect();
    let entries_path = || vec![Seg::Key("entries".to_owned())];
    for windowed in observers {
        let call = {
            let mut value = windowed.value.lock();
            let mut entries = value.entries.clone();
            let mut before = value.before;
            let mut ops: Vec<Op> = doc_ops.clone();
            if !appended.is_empty() {
                ops.push(Op::Splice(
                    entries_path(),
                    entries.len(),
                    0,
                    inserted.clone(),
                ));
                let concatenated: Vec<Arc<EntryRecord>> =
                    entries.iter().chain(&appended).cloned().collect();
                entries = Arc::from(concatenated);
                if entries.len() > windowed.max {
                    let drop = entries.len() - windowed.min;
                    let dropped_before = entries[drop - 1].id;
                    before = Some(dropped_before);
                    entries = Arc::from(&entries[drop..]);
                    ops.push(Op::Splice(entries_path(), 0, drop, Vec::new()));
                    ops.push(Op::Set(
                        vec![Seg::Key("before".to_owned())],
                        Json::from(dropped_before.0 as f64),
                    ));
                }
            }
            *value = view(&mount.conversation, entries, before, docs.clone());
            WatchCall::Value {
                value: value.clone(),
                ops: Arc::from(ops),
                retired: false,
            }
        };
        let observer = windowed.observer.clone();
        contained(
            || {
                observer.advance(call, &frame_context);
                Ok(())
            },
            report,
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::marker::PhantomData;

    use futures::future::BoxFuture;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::documents::define_doc;
    use crate::harness::context::tests::{append, change, context, draft, session_with_root, user};
    use crate::session::transaction::Transaction;
    use crate::types::{
        CommonDocDefinition, DocArgs, DocDefinition, DocumentFork, DocumentHistory,
        DocumentSemantics, ROOT_CONVERSATION_ID, Session,
    };

    fn notes() -> AnyDocToken {
        let token = define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                kind: "notes".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
            initial: Arc::new(|| Ok(Json::from(json!({ "items": [] })))),
            _value: PhantomData,
        })
        .unwrap();
        AnyDocToken {
            definition: token.definition,
        }
    }

    static NOTES: LazyLock<Mounted> = LazyLock::new(|| Mounted::new(vec![notes()]));

    /// Records what the observer gets.
    #[derive(Default)]
    struct Calls {
        values: Mutex<Vec<(ConversationView, Vec<serde_json::Value>)>>,
        ends: Mutex<Vec<WatchEnd>>,
    }

    impl Observer<ConversationView> for Calls {
        fn advance(
            &self,
            call: WatchCall<ConversationView>,
            _context: &Context,
        ) -> crate::types::ObserverAdvance {
            if let WatchCall::Value { value, ops, .. } = call {
                let ops = ops.iter().map(|op| op.to_json().to_value()).collect();
                self.values.lock().push((value, ops));
            }
            Ok(None)
        }

        fn end(&self, end: WatchEnd) -> Result<(), pi_js::AbortReason> {
            self.ends.lock().push(end);
            Ok(())
        }
    }

    fn ids(view: &ConversationView) -> Vec<u64> {
        view.entries.iter().map(|entry| entry.id.0).collect()
    }

    fn push_note(item: &'static str) -> crate::session::session::CommitWithFn<'static, ()> {
        change(
            move |tx: &Transaction| -> BoxFuture<'_, Result<(), AbortReason>> {
                async move {
                    let draft = tx
                        .doc(&notes(), DocArgs::owned(ROOT_CONVERSATION_ID), None)
                        .await?;
                    draft
                        .at("items")
                        .map_err(AbortReason::error)?
                        .push([Json::from(item)])
                        .map_err(AbortReason::error)?;
                    Ok(())
                }
                .boxed()
            },
        )
    }

    #[test]
    fn resolves_window_defaults_and_rejects_bad_bounds() {
        let bounds = resolve_window(None).unwrap();
        assert_eq!((bounds.min, bounds.max), (50, 100));
        let error = resolve_window(Some(&ConversationWindow {
            min: Some(0.0),
            ..ConversationWindow::default()
        }))
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Window min must be an integer >= 1, got 0"
        );
        let error = resolve_window(Some(&ConversationWindow {
            min: Some(3.0),
            max: Some(2.0),
            ..ConversationWindow::default()
        }))
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Window max must be an integer >= min (3), got 2"
        );
    }

    #[tokio::test]
    async fn an_observer_gets_its_window_and_the_documents_as_commits_land() {
        let (_memory, session) = session_with_root().await;
        let views = ConversationViews::with_mounted(session.clone(), &NOTES);
        assert!(Arc::ptr_eq(&conversation_views(&session).unwrap(), &views));
        assert_eq!(
            conversation_views(&5_u32).err().unwrap().to_string(),
            "Not a Harness"
        );
        let first = append(
            &session,
            vec![
                draft("pi.user", vec![user("a")]),
                draft("pi.user", vec![user("b")]),
                draft("pi.user", vec![user("c")]),
            ],
        )
        .await;
        let calls = Arc::new(Calls::default());
        let window = ConversationWindow {
            min: Some(2.0),
            max: Some(3.0),
            ..ConversationWindow::default()
        };
        let observation = views
            .observe(
                ROOT_CONVERSATION_ID,
                calls.clone(),
                &context(),
                Some(window),
            )
            .await
            .unwrap();
        assert_eq!(ids(&observation.value), vec![first[1].id.0, first[2].id.0]);
        assert_eq!(observation.value.before, Some(first[0].id));
        assert!(observation.value.docs.is_empty());

        let d = append(&session, vec![draft("pi.user", vec![user("d")])]).await;
        let e = append(&session, vec![draft("pi.user", vec![user("e")])]).await;
        let values = calls.values.lock().clone();
        assert_eq!(values.len(), 2);
        assert_eq!(
            ids(&values[0].0),
            vec![first[1].id.0, first[2].id.0, d[0].id.0]
        );
        // Past `max`: the oldest drop down to `min` in one splice.
        assert_eq!(ids(&values[1].0), vec![d[0].id.0, e[0].id.0]);
        assert_eq!(values[1].0.before, Some(first[2].id));
        assert_eq!(values[1].1[1], json!(["p", ["entries"], 0, 2, []]));
        assert_eq!(values[1].1[2], json!(["s", ["before"], first[2].id.0]));

        // A document: set whole when it appears, then its own ops under `docs`.
        session
            .commit_with(push_note("x"), &context(), None, None)
            .await
            .unwrap();
        session
            .commit_with(push_note("y"), &context(), None, None)
            .await
            .unwrap();
        let values = calls.values.lock().clone();
        assert_eq!(values.len(), 4);
        assert_eq!(values[2].1[0][0], json!("s"));
        assert_eq!(values[2].1[0][1], json!(["docs", "notes"]));
        assert_eq!(
            values[3].1,
            vec![json!(["p", ["docs", "notes", "items"], 1, 0, ["y"]])]
        );
        assert_eq!(
            values[3].0.docs["notes"].to_value(),
            json!({ "items": ["x", "y"] })
        );

        // A second observer starts from the mount's documents.
        let later = views
            .observe(
                ROOT_CONVERSATION_ID,
                Arc::new(Calls::default()),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            later.value.docs["notes"].to_value(),
            json!({ "items": ["x", "y"] })
        );
        assert_eq!(later.value.before, None);
        later.detach();

        observation.detach();
        append(&session, vec![draft("pi.user", vec![user("f")])]).await;
        assert_eq!(calls.values.lock().len(), 4);
        assert!(views.mounts.lock().is_empty());
    }

    #[tokio::test]
    async fn a_window_from_an_entry_and_a_missing_conversation() {
        let (_memory, session) = session_with_root().await;
        let views = ConversationViews::with_mounted(session.clone(), &NOTES);
        let entries = append(
            &session,
            vec![
                draft("pi.user", vec![user("a")]),
                draft("pi.user", vec![user("b")]),
                draft("pi.user", vec![user("c")]),
            ],
        )
        .await;
        let window = ConversationWindow {
            from: Some(entries[1].id),
            min: Some(1.0),
            max: Some(2.0),
        };
        let watch = views
            .watch(ROOT_CONVERSATION_ID, &context(), Some(window))
            .await
            .unwrap();
        let value = watch.value();
        assert_eq!(ids(&value), vec![entries[1].id.0, entries[2].id.0]);
        assert_eq!(value.before, Some(entries[0].id));
        // Past the newest entry: empty, with the newest before it.
        let past = views
            .watch(
                ROOT_CONVERSATION_ID,
                &context(),
                Some(ConversationWindow {
                    from: Some(EntryId(entries[2].id.0 + 1)),
                    ..ConversationWindow::default()
                }),
            )
            .await
            .unwrap();
        assert_eq!(ids(&past.value()), Vec::<u64>::new());
        assert_eq!(past.value().before, Some(entries[2].id));
        let missing = views
            .watch(ConversationId(999), &context(), None)
            .await
            .err()
            .unwrap();
        assert_eq!(missing.to_string(), "Conversation 999 does not exist");
    }

    #[tokio::test]
    async fn close_ends_observers_and_watches() {
        let (_memory, session) = session_with_root().await;
        let views = ConversationViews::with_mounted(session.clone(), &NOTES);
        let calls = Arc::new(Calls::default());
        let _observation = views
            .observe(ROOT_CONVERSATION_ID, calls.clone(), &context(), None)
            .await
            .unwrap();
        let watch = views
            .watch(ROOT_CONVERSATION_ID, &context(), None)
            .await
            .unwrap();
        session.close(&context()).await.unwrap();
        assert_eq!(watch.closed().await, WatchEnd::Ended);
        let ends = calls.ends.lock().clone();
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].kind(), "failed");
        assert!(views.mounts.lock().is_empty());
    }

    #[tokio::test]
    async fn an_attached_watch_or_observation_keeps_the_views_and_their_session_until_it_ends() {
        use crate::session::session::{CreateSessionOptions, create_session};
        use crate::storage::memory::MemoryStorage;

        // No eviction timer, so only what observes the Session can keep it alive.
        let session = create_session(
            Arc::new(MemoryStorage::new()),
            Some(CreateSessionOptions {
                set_timer: Some(Arc::new(|_, _, _| {
                    Ok(Some(Box::new(|| {}) as crate::types::Disarm))
                })),
                ..CreateSessionOptions::default()
            }),
        );
        session
            .commit_with(
                change(|tx| async move { tx.create_root_conversation().await.map(|_| ()) }.boxed()),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        let views = ConversationViews::with_mounted(session.clone(), &NOTES);
        let watch = views
            .watch(ROOT_CONVERSATION_ID, &context(), None)
            .await
            .unwrap();
        let calls = Arc::new(Calls::default());
        let observation = views
            .observe(ROOT_CONVERSATION_ID, calls.clone(), &context(), None)
            .await
            .unwrap();
        let (weak_session, weak_views) = (Arc::downgrade(&session), Arc::downgrade(&views));
        drop((session, views));
        tokio::task::yield_now().await;
        // Upstream's release closes over the views, which hold the Session.
        assert!(weak_session.upgrade().is_some());
        assert!(weak_views.upgrade().is_some());
        watch.stop().await;
        assert!(weak_session.upgrade().is_some());
        (observation.detach)();
        assert!(weak_views.upgrade().is_none());
        assert!(weak_session.upgrade().is_none());
        assert!(calls.ends.lock().is_empty());
    }

    /// An observer whose listener throws.
    struct Throws;

    impl Observer<ConversationView> for Throws {
        fn advance(
            &self,
            _call: WatchCall<ConversationView>,
            _context: &Context,
        ) -> crate::types::ObserverAdvance {
            Err(AbortReason::error(PlainError {
                message: "listener broke".to_owned(),
            }))
        }

        fn end(&self, _end: WatchEnd) -> Result<(), pi_js::AbortReason> {
            Ok(())
        }
    }

    /// Records reports, and whether each came with a context.
    #[derive(Default)]
    struct Reports {
        reports: Mutex<Vec<(String, ReportInfo, bool)>>,
    }

    impl crate::session::session::SessionHooks for Reports {
        fn report(&self, error: AbortReason, info: ReportInfo, context: Option<&Context>) {
            self.reports
                .lock()
                .push((error.to_string(), info, context.is_some()));
        }
    }

    #[tokio::test]
    async fn an_observer_listener_error_is_reported_without_a_context() {
        let (_memory, session) = session_with_root().await;
        let reports = Arc::new(Reports::default());
        let hooks: Arc<dyn crate::session::session::SessionHooks> = reports.clone();
        session.set_hooks(Arc::downgrade(&hooks));
        let views = ConversationViews::with_mounted(session.clone(), &NOTES);
        let _observation = views
            .observe(ROOT_CONVERSATION_ID, Arc::new(Throws), &context(), None)
            .await
            .unwrap();
        append(&session, vec![draft("pi.user", vec![user("a")])]).await;
        // Upstream's guard report is `(error) => this.report(error)`: the commit's frame context is dropped, so the
        // Harness records no report event on it.
        assert_eq!(
            reports.reports.lock().clone(),
            vec![(
                "listener broke".to_owned(),
                ReportInfo::ListenerError,
                false
            )]
        );
    }

    /// Rust only: a view observer's `advance` may return work, as upstream's guard (`view.ts:197`) takes a returned
    /// promise. Until the work fails the observer gets every commit; its failure is reported without a context, and
    /// the observer is detached and ended `listener_error`.
    #[tokio::test]
    async fn an_observer_whose_work_fails_is_reported_then_and_gets_commits_until_then() {
        use crate::session::session::tests::rejecting;

        let (_memory, session) = session_with_root().await;
        let reports = Arc::new(Reports::default());
        let hooks: Arc<dyn crate::session::session::SessionHooks> = reports.clone();
        session.set_hooks(Arc::downgrade(&hooks));
        let (observer, fail, ended) = rejecting();
        let on_core = session.clone();
        let observed = observer.clone();
        session
            .run_on_core(move || async move {
                let session = on_core;
                let views = ConversationViews::with_mounted(session.clone(), &NOTES);
                let _observation = views
                    .observe(ROOT_CONVERSATION_ID, observed.clone(), &context(), None)
                    .await
                    .unwrap();
                append(&session, vec![draft("pi.user", vec![user("a")])]).await;
                append(&session, vec![draft("pi.user", vec![user("b")])]).await;
                // The work is pending: nothing is reported, and the observer stays attached.
                assert!(reports.reports.lock().is_empty());
                assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
                fail.send(AbortReason::error(PlainError {
                    message: "work broke".to_owned(),
                }))
                .unwrap();
                ended.await.unwrap();
                append(&session, vec![draft("pi.user", vec![user("c")])]).await;
                assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
                assert_eq!(
                    reports.reports.lock().clone(),
                    vec![("work broke".to_owned(), ReportInfo::ListenerError, false)]
                );
            })
            .await;
        let ends = observer.ends.lock().clone();
        assert_eq!(ends.len(), 1);
        let WatchEnd::ListenerError { error } = &ends[0] else {
            panic!("expected listener_error, got {ends:?}");
        };
        assert_eq!(error.to_string(), "work broke");
    }
}
