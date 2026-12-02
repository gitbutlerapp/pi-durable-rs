//! Port of packages/durable/src/harness/task-graph.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `TaskGraphNode` declares `conversations` before `blocked`, the order `nodeOf()` writes them in, so a node
//!   serializes with upstream's key order.
//! - The mount's value is a [`TaskGraph`] struct. A publication derives its operations and applies the same edits to
//!   a copy of the value (`applyImmutable`); a new task's key goes where JavaScript lists an integer-like key, in
//!   ascending ID order.
//! - `TaskGraphView` keeps its state behind an `Arc`, so the Session's listeners can reach it.
//! - `GraphObserver` has `is_watch()`, for `closeEndOf()`'s `instanceof Watch`.
//! - `observe`, `watch` and `attach` are plain functions that put the attachment on the Session line at the call, as
//!   upstream's do before their first `await`, and return the rest as a future.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use chord::context::{BACKGROUND_CONTEXT, Context, without_abort_signal};
use chord::delta::{Json, Op, Seg};
use chord::watch::{PlainError, Watch, WatchCall, WatchEnd, WatchHandle};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::scheduler::{BlockedReason, BlockedSubject, blocked_subject};
use crate::harness::util::{closed_error, scan_all};
use crate::session::session::{
    GuardedObserver, ObservedCommit, SessionImpl, SyncObserver, close_ends, contained,
    guard_observer,
};
use crate::types::{
    CommitChange, ConversationId, ConversationQuery, Detach, JoinPolicy, Observation, Observer,
    ObserverAdvance, ReportInfo, Storage, TableCommitChange, TaskId, TaskQuery, TaskRecord,
    TaskState, TaskStatus,
};

/// One signal key a sleeping task waits on, as the graph shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskGraphSignal {
    pub signal: String,
    pub key: String,
}

/// `TaskGraphState.outcome` of a `completing` task: its outcome's `status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TaskGraphOutcome {
    Completed,
    Failed,
    Aborted,
    Orphaned,
    Faulted,
}

/// A live task's durable status without its checkpoint and outcome payloads (spec §9.4).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum TaskGraphState {
    Pending {
        phase: String,
    },
    Running {
        phase: String,
    },
    Waiting {
        phase: String,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    /// Asleep until the Harness clock reaches `until`, or one of `signals` holds a value no wake used.
    Sleeping {
        phase: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signals: Option<Vec<TaskGraphSignal>>,
    },
    /// Outcome held until its ordinary owned work drains.
    Completing {
        outcome: TaskGraphOutcome,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskGraphNode {
    pub id: TaskId,
    pub kind: String,
    pub conversation_id: ConversationId,
    /// Owner task; absent for a conversation-owned task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<TaskId>,
    pub background: bool,
    pub abort_requested: bool,
    pub state: TaskGraphState,
    /// Conversations this task owns, in ID order.
    pub conversations: Vec<ConversationId>,
    /// Why it cannot run here, when it cannot: no registered definition takes it (`missing_task`, `task_too_old`,
    /// `migration_failed`). Follows registry changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<BlockedReason>,
}

/// Every live task of the Session (spec §9.4).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskGraph {
    /// Every live task, keyed by its decimal ID.
    pub tasks: IndexMap<String, TaskGraphNode>,
}

impl From<TaskGraph> for Json {
    fn from(graph: TaskGraph) -> Self {
        Json::from(serde_json::to_value(&graph).expect("a task graph serializes"))
    }
}

pub type TaskGraphWatch = Arc<dyn WatchHandle<TaskGraph>>;

/// `TaskGraphBlocking.blocked`.
pub type BlockedOf = Arc<dyn Fn(&BlockedSubject) -> Option<BlockedReason> + Send + Sync>;
/// `TaskGraphBlocking.subscribeBlocked`.
pub type SubscribeBlocked = Arc<dyn Fn(BlockedListener) -> Detach + Send + Sync>;

/// Called when blocked reasons may have changed without a commit; `Err` is its throw, which the scheduler reports.
pub type BlockedListener = Arc<dyn Fn() -> Result<(), AbortReason> + Send + Sync>;

/// What follows the graph: a watch, or a guarded host observer.
trait GraphObserver: Send + Sync {
    fn advance(&self, call: WatchCall<TaskGraph>, context: &Context);
    fn end(&self, end: WatchEnd);
    /// Whether it is a watch (`instanceof Watch`), which a close ends as an app's watch.
    fn is_watch(&self) -> bool;
}

impl GraphObserver for Watch<TaskGraph> {
    fn advance(&self, call: WatchCall<TaskGraph>, context: &Context) {
        Watch::advance(self, call, context);
    }

    fn end(&self, end: WatchEnd) {
        Watch::end(self, end);
    }

    fn is_watch(&self) -> bool {
        true
    }
}

impl GraphObserver for GuardedObserver<WatchCall<TaskGraph>> {
    fn advance(&self, call: WatchCall<TaskGraph>, context: &Context) {
        GuardedObserver::advance(self, &call, context);
    }

    fn end(&self, end: WatchEnd) {
        GuardedObserver::end(self, end);
    }

    fn is_watch(&self) -> bool {
        false
    }
}

/// A host's `Observer` of the graph as the guard runs it.
struct ObserverAdapter(Arc<dyn Observer<TaskGraph>>);

impl SyncObserver<WatchCall<TaskGraph>> for ObserverAdapter {
    fn advance(&self, call: &WatchCall<TaskGraph>, context: &Context) -> ObserverAdvance {
        self.0.advance(call.clone(), context)
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        self.0.end(end)
    }
}

struct Mount {
    value: TaskGraph,
    /// Watches and guarded host observers (`observeTaskGraph()`), in registration order.
    observers: Vec<Arc<dyn GraphObserver>>,
    /// What the blocked reason reads of each live task, so a registry change can derive it again without payloads.
    records: IndexMap<String, BlockedSubject>,
}

type SharedMount = Arc<Mutex<Mount>>;

/// Where an observer's release finds its observer: none until it is registered; a release before that drops nothing.
type ObserverSlot = Arc<Mutex<Option<Arc<dyn GraphObserver>>>>;

/// What the graph asks the scheduler: a task's blocked reason, and when reasons may change without a commit.
#[derive(Clone)]
pub struct TaskGraphBlocking {
    pub blocked: BlockedOf,
    pub subscribe_blocked: SubscribeBlocked,
}

const LIVE_STATUSES: [TaskStatus; 5] = [
    TaskStatus::Pending,
    TaskStatus::Running,
    TaskStatus::Waiting,
    TaskStatus::Sleeping,
    TaskStatus::Completing,
];
const SCAN_PAGE_SIZE: usize = 256;

/// The state a `TaskGraphView` shares with the Session's listeners.
struct Inner {
    session: Arc<SessionImpl>,
    blocking: TaskGraphBlocking,
    mount: Mutex<Option<SharedMount>>,
    closed: AtomicBool,
}

impl Inner {
    fn report(&self, error: AbortReason) {
        self.session.report(error, ReportInfo::ListenerError, None);
    }

    fn mount(&self) -> Option<SharedMount> {
        self.mount.lock().clone()
    }
}

/// What `attach` resolves with: the observer `create` made for the caller, its release as `detach`, and the first
/// revision.
struct Attached<O> {
    observer: O,
    detach: Detach,
    value: TaskGraph,
}

/// The Harness's task graph mount: built on the Session line by its first observer and dropped with its last. It
/// advances from the Session's commit publications, which are durable.
pub struct TaskGraphView {
    inner: Arc<Inner>,
}

impl TaskGraphView {
    pub fn new(session: Arc<SessionImpl>, blocking: TaskGraphBlocking) -> Self {
        let inner = Arc::new(Inner {
            session: session.clone(),
            blocking: blocking.clone(),
            mount: Mutex::new(None),
            closed: AtomicBool::new(false),
        });
        let follower = Arc::downgrade(&inner);
        // A closed Session takes no listener; its mount then never attaches, as every read on its line fails.
        let _ = session.follow_commits(Arc::new(move |publication, context| {
            let Some(inner) = follower.upgrade() else {
                return Ok(());
            };
            // A commit held in memory changes documents only, which the graph does not show.
            let Some(mount) = inner.mount() else {
                return Ok(());
            };
            if matches!(publication, ObservedCommit::Memory { .. }) {
                return Ok(());
            }
            advance(
                &mount,
                publication,
                context,
                &inner.blocking.blocked,
                &|error| inner.report(error),
            );
            Ok(())
        }));
        let refresher = Arc::downgrade(&inner);
        (blocking.subscribe_blocked)(Arc::new(move || {
            if let Some(inner) = refresher.upgrade() {
                refresh_blocked(&inner);
            }
            Ok(())
        }));
        let closer = Arc::downgrade(&inner);
        let _ = session.try_subscribe_close(Arc::new(move || {
            let Some(inner) = closer.upgrade() else {
                return Ok(());
            };
            inner.closed.store(true, Ordering::SeqCst);
            let ends = close_ends(inner.session.failure().as_ref());
            let observers = inner
                .mount()
                .map(|mount| mount.lock().observers.clone())
                .unwrap_or_default();
            for observer in observers {
                let end = if observer.is_watch() {
                    ends.watch.clone()
                } else {
                    ends.observer.clone()
                };
                // A watch's end and a guarded observer's cannot fail: the guard reports the host observer's throw.
                observer.end(end);
            }
            *inner.mount.lock() = None;
            Ok(())
        }));
        Self { inner }
    }

    /// Attach a synchronous observer of the graph (`Harness.observeTaskGraph()`), behind `guardObserver()`; `context`
    /// governs only the attachment. The attachment takes its place on the line at the call.
    pub fn observe(
        &self,
        observer: Arc<dyn Observer<TaskGraph>>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Observation<TaskGraph>, AbortReason>> {
        // The guard drops its detach once it detaches or ends; until then the detach keeps the Session and its owner,
        // as upstream's report does. The report holds the Session weakly (`guard_report`), since work the observer's
        // `advance` returns holds it on the Session's core.
        let session = self.inner.session.keep_alive();
        let attaching = attach(
            &self.inner,
            move |_value, release| {
                // `(error) => this.#session.report(error)`: the guard's context is dropped, so a listener error
                // records no report event on a context.
                let report = session.guard_report(false);
                let guarded = Arc::new(guard_observer(
                    Arc::new(ObserverAdapter(observer))
                        as Arc<dyn SyncObserver<WatchCall<TaskGraph>>>,
                    Box::new(move || {
                        release();
                        drop(session);
                    }),
                    report,
                ));
                (guarded.clone(), guarded as Arc<dyn GraphObserver>)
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

    /// A serialized watch of the graph, an observer of its mount; aborting `context` ends it `aborted`. The
    /// attachment takes its place on the line at the call.
    pub fn watch(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<TaskGraphWatch, AbortReason>> {
        // The watch drops the report once it ends; until then it keeps the Session and its owner, as upstream's does.
        let session = self.inner.session.keep_alive();
        let spawn = self.inner.session.core().watch_spawn();
        let attaching = attach(
            &self.inner,
            move |value, release| {
                let watch = Arc::new(Watch::with_spawn(
                    value,
                    move || release(),
                    move |error| session.report(error, ReportInfo::ListenerError, None),
                    spawn,
                ));
                (watch.clone(), watch as Arc<dyn GraphObserver>)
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
            Ok(observer as TaskGraphWatch)
        }
        .boxed()
    }
}

/// Register an observer created from the current revision, atomically on the Session line. Resolves with the
/// observer, its release as `detach`, and that revision. Takes its place on the line at the call.
fn attach<O: Send + 'static>(
    inner: &Arc<Inner>,
    create: impl FnOnce(TaskGraph, Detach) -> (O, Arc<dyn GraphObserver>) + Send + 'static,
    context: &Context,
) -> BoxFuture<'static, Result<Attached<O>, AbortReason>> {
    let inner = inner.clone();
    let context = context.clone();
    let session = inner.session.clone();
    session.read_on_line(move |storage| {
        async move {
            let mount = match inner.mount() {
                Some(mount) => mount,
                None => {
                    let (value, records) = build(&inner, storage, &context).await?;
                    Arc::new(Mutex::new(Mount {
                        value,
                        observers: Vec::new(),
                        records,
                    }))
                }
            };
            let slot: ObserverSlot = Arc::new(Mutex::new(None));
            let detach = release(&inner, &mount, &slot);
            let value = mount.lock().value.clone();
            let (observer, advanced) = create(value.clone(), detach.clone());
            // Close or cancellation may begin while the mount builds; register nothing then.
            if inner.closed.load(Ordering::SeqCst) {
                return Err(closed_error(inner.session.failure().as_ref()));
            }
            if let Some(signal) = context.abort_signal() {
                signal.throw_if_aborted()?;
            }
            *slot.lock() = Some(advanced.clone());
            *inner.mount.lock() = Some(mount.clone());
            mount.lock().observers.push(advanced);
            Ok(Attached {
                observer,
                detach,
                value,
            })
        }
        .boxed()
    })
}

/// Whether two observers are the same object.
fn same_observer(a: &Arc<dyn GraphObserver>, b: &Arc<dyn GraphObserver>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

/// The release of the observer `slot` will hold: it drops that observer, and `mount` with its last one. Until it runs
/// it keeps the graph, its Session and its owner, and the mount, as upstream's closure does: an attached observer
/// someone references keeps what it observes. The cycle through the mount's observers ends when it runs.
fn release(inner: &Arc<Inner>, mount: &SharedMount, slot: &ObserverSlot) -> Detach {
    let attached = Mutex::new(Some((
        inner.clone(),
        mount.clone(),
        inner.session.keep_alive(),
    )));
    let slot = slot.clone();
    Arc::new(move || {
        let Some((inner, mount, _keep_alive)) = attached.lock().take() else {
            return;
        };
        let observer = slot.lock().clone();
        let empty = {
            let mut state = mount.lock();
            if let Some(observer) = observer {
                state
                    .observers
                    .retain(|each| !same_observer(each, &observer));
            }
            state.observers.is_empty()
        };
        if empty {
            let mut current = inner.mount.lock();
            if current
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &mount))
            {
                *current = None;
            }
        }
    })
}

/// On the Session line: derive every node's blocked reason again, and publish the ones that changed.
fn refresh_blocked(inner: &Arc<Inner>) {
    if inner.mount().is_none() || inner.closed.load(Ordering::SeqCst) {
        return;
    }
    let job = inner.clone();
    // Rejected only once the Session is closing or failed. The line runs the job without the future being polled.
    drop(inner.session.read_on_line(move |_storage| {
        async move {
            let Some(mount) = job.mount() else {
                return Ok(());
            };
            let edits = {
                let state = mount.lock();
                let mut edits = Vec::new();
                for (key, record) in &state.records {
                    let blocked = (job.blocking.blocked)(record);
                    if blocked == state.value.tasks.get(key).and_then(|node| node.blocked) {
                        continue;
                    }
                    edits.push(Edit::Blocked(key.clone(), blocked));
                }
                edits
            };
            publish(&mount, edits, &BACKGROUND_CONTEXT, &|error| {
                job.report(error)
            });
            Ok(())
        }
        .boxed()
    }));
}

/// Read the graph on the line, through the line's `storage`.
async fn build(
    inner: &Inner,
    storage: Arc<dyn Storage>,
    context: &Context,
) -> Result<(TaskGraph, IndexMap<String, BlockedSubject>), AbortReason> {
    let mut tasks = IndexMap::new();
    let mut live = IndexMap::new();
    let mut records: Vec<TaskRecord> = Vec::new();
    for status in LIVE_STATUSES {
        let query = TaskQuery {
            status: Some(status),
            ..TaskQuery::default()
        };
        records.extend(
            scan_all(|cursor| {
                let storage = storage.clone();
                let query = query.clone();
                let context = context.clone();
                async move {
                    storage
                        .scan_tasks(&query, SCAN_PAGE_SIZE, cursor.as_ref(), &context)
                        .await
                }
            })
            .await?,
        );
    }
    records.sort_by_key(|record| record.id);
    for record in &records {
        let query = ConversationQuery {
            owner_task_id: Some(record.id),
            ..ConversationQuery::default()
        };
        let owned = scan_all(|cursor| {
            let storage = storage.clone();
            let query = query.clone();
            let context = context.clone();
            async move {
                storage
                    .scan_conversations(&query, SCAN_PAGE_SIZE, cursor.as_ref(), &context)
                    .await
            }
        })
        .await?;
        let mut conversations: Vec<ConversationId> =
            owned.iter().map(|conversation| conversation.id).collect();
        conversations.sort();
        let subject = blocked_subject(record);
        let blocked = (inner.blocking.blocked)(&subject);
        tasks.insert(
            record.id.to_string(),
            node_of(record, conversations, blocked),
        );
        live.insert(record.id.to_string(), subject);
    }
    Ok((TaskGraph { tasks }, live))
}

/// One change of the graph: its operation, and the same change of the value.
#[derive(Debug, Clone)]
enum Edit {
    /// `["s", ["tasks", key], node]`
    Node(String, Box<TaskGraphNode>),
    /// `["d", ["tasks", key]]`
    Remove(String),
    /// `["s", ["tasks", key, "conversations"], ids]`
    Conversations(String, Vec<ConversationId>),
    /// `["s", ["tasks", key, "blocked"], reason]`, or `["d", ["tasks", key, "blocked"]]` for none.
    Blocked(String, Option<BlockedReason>),
}

impl Edit {
    fn op(&self) -> Op {
        let path = |key: &str, field: Option<&str>| {
            let mut path = vec![Seg::from("tasks"), Seg::from(key)];
            path.extend(field.map(Seg::from));
            path
        };
        match self {
            Self::Node(key, node) => Op::Set(path(key, None), to_json(node)),
            Self::Remove(key) => Op::Delete(path(key, None)),
            Self::Conversations(key, ids) => {
                Op::Set(path(key, Some("conversations")), to_json(ids))
            }
            Self::Blocked(key, None) => Op::Delete(path(key, Some("blocked"))),
            Self::Blocked(key, Some(blocked)) => {
                Op::Set(path(key, Some("blocked")), to_json(blocked))
            }
        }
    }

    fn apply(self, graph: &mut TaskGraph) {
        match self {
            Self::Node(key, node) => insert_task(&mut graph.tasks, key, *node),
            Self::Remove(key) => {
                graph.tasks.shift_remove(&key);
            }
            Self::Conversations(key, ids) => {
                if let Some(node) = graph.tasks.get_mut(&key) {
                    node.conversations = ids;
                }
            }
            Self::Blocked(key, blocked) => {
                if let Some(node) = graph.tasks.get_mut(&key) {
                    node.blocked = blocked;
                }
            }
        }
    }
}

/// Set `tasks[key]`: in place when present, else where JavaScript lists an integer-like key, by ascending ID.
fn insert_task(tasks: &mut IndexMap<String, TaskGraphNode>, key: String, node: TaskGraphNode) {
    if let Some(existing) = tasks.get_mut(&key) {
        *existing = node;
        return;
    }
    let id = node.id;
    let index = tasks
        .values()
        .position(|each| each.id > id)
        .unwrap_or(tasks.len());
    tasks.shift_insert(index, key, node);
}

fn to_json(value: &impl Serialize) -> Json {
    Json::from(serde_json::to_value(value).expect("task graph values serialize"))
}

/// Derive the mount's operations from one publication, apply them, and hand the revision to every observer; one that
/// throws is reported through `report`, and the others still get it.
fn advance(
    mount: &SharedMount,
    publication: &ObservedCommit,
    context: &Context,
    blocked: &BlockedOf,
    report: &dyn Fn(AbortReason),
) {
    let ObservedCommit::Stored { changes, .. } = publication else {
        return;
    };
    let edits = {
        let mut state = mount.lock();
        let mut edits = Vec::new();
        // Nodes this publication set or deleted, over the mount's value.
        let mut changed: IndexMap<String, Option<TaskGraphNode>> = IndexMap::new();
        for change in changes {
            let CommitChange::Table(TableCommitChange::Task { value: record }) = change else {
                continue;
            };
            let key = record.id.to_string();
            let previous = match changed.get(&key) {
                Some(node) => node.clone(),
                None => state.value.tasks.get(&key).cloned(),
            };
            if record.state.status() == TaskStatus::Terminal {
                state.records.shift_remove(&key);
                if previous.is_none() {
                    continue;
                }
                edits.push(Edit::Remove(key.clone()));
                changed.insert(key, None);
                continue;
            }
            let subject = blocked_subject(record);
            let reason = blocked(&subject);
            state.records.insert(key.clone(), subject);
            let conversations = previous
                .as_ref()
                .map(|previous| previous.conversations.clone())
                .unwrap_or_default();
            let next = node_of(record, conversations, reason);
            if previous.as_ref() == Some(&next) {
                continue;
            }
            edits.push(Edit::Node(key.clone(), Box::new(next.clone())));
            changed.insert(key, Some(next));
        }
        // After the tasks, so a conversation created with its owner task in one commit finds the owner's node. Change
        // order within a publication is unspecified, so each owner's list is sorted again.
        let mut created: IndexMap<String, Vec<ConversationId>> = IndexMap::new();
        for change in changes {
            let CommitChange::Table(TableCommitChange::Conversation { value }) = change else {
                continue;
            };
            let Some(owner) = value.owner else {
                continue;
            };
            let key = owner.task_id.to_string();
            let present = match changed.get(&key) {
                Some(node) => node.is_some(),
                None => state.value.tasks.contains_key(&key),
            };
            if present {
                created.entry(key).or_default().push(value.id);
            }
        }
        for (key, ids) in created {
            let node = match changed.get(&key) {
                Some(node) => node.clone(),
                None => state.value.tasks.get(&key).cloned(),
            };
            let mut conversations = node.map(|node| node.conversations).unwrap_or_default();
            conversations.extend(ids);
            conversations.sort();
            edits.push(Edit::Conversations(key, conversations));
        }
        edits
    };
    publish(mount, edits, context, report);
}

/// Apply `edits` to the mount and hand the revision to every observer; one that throws is reported.
fn publish(mount: &SharedMount, edits: Vec<Edit>, context: &Context, report: &dyn Fn(AbortReason)) {
    if edits.is_empty() {
        return;
    }
    let ops: Arc<[Op]> = edits.iter().map(Edit::op).collect();
    let (value, observers) = {
        let mut state = mount.lock();
        let mut value = state.value.clone();
        for edit in edits {
            edit.apply(&mut value);
        }
        state.value = value.clone();
        (value, state.observers.clone())
    };
    let frame_context = without_abort_signal(context);
    for observer in observers {
        let call = WatchCall::Value {
            value: value.clone(),
            ops: ops.clone(),
            retired: false,
        };
        contained(
            || {
                observer.advance(call, &frame_context);
                Ok(())
            },
            report,
        );
    }
}

fn node_of(
    record: &TaskRecord,
    conversations: Vec<ConversationId>,
    blocked: Option<BlockedReason>,
) -> TaskGraphNode {
    TaskGraphNode {
        id: record.id,
        kind: record.kind.clone(),
        conversation_id: record.conversation_id,
        owner: record.owner,
        background: record.background,
        abort_requested: record.abort_requested,
        state: state_of(record),
        conversations,
        blocked,
    }
}

fn state_of(record: &TaskRecord) -> TaskGraphState {
    match &record.state {
        TaskState::Pending { checkpoint, .. } => TaskGraphState::Pending {
            phase: phase_of(checkpoint),
        },
        TaskState::Running { checkpoint, .. } => TaskGraphState::Running {
            phase: phase_of(checkpoint),
        },
        TaskState::Waiting {
            checkpoint,
            on,
            policy,
        } => TaskGraphState::Waiting {
            phase: phase_of(checkpoint),
            on: on.clone(),
            policy: *policy,
        },
        TaskState::Sleeping {
            checkpoint,
            until,
            signals,
        } => TaskGraphState::Sleeping {
            phase: phase_of(checkpoint),
            until: *until,
            signals: signals.as_ref().map(|signals| {
                signals
                    .iter()
                    .map(|signal| TaskGraphSignal {
                        signal: signal.signal.clone(),
                        key: signal.key.clone(),
                    })
                    .collect()
            }),
        },
        // Terminal records never reach here: they leave the graph.
        TaskState::Completing { outcome } | TaskState::Terminal { outcome } => {
            TaskGraphState::Completing {
                outcome: outcome_of(outcome.status()),
            }
        }
    }
}

fn outcome_of(status: &str) -> TaskGraphOutcome {
    match status {
        "completed" => TaskGraphOutcome::Completed,
        "failed" => TaskGraphOutcome::Failed,
        "aborted" => TaskGraphOutcome::Aborted,
        "orphaned" => TaskGraphOutcome::Orphaned,
        _ => TaskGraphOutcome::Faulted,
    }
}

fn phase_of(checkpoint: &serde_json::Value) -> String {
    checkpoint
        .get("phase")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn plain_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;

    fn record(value: serde_json::Value) -> TaskRecord {
        pi_js::from_value(value).unwrap()
    }

    fn task(id: u64, state: serde_json::Value) -> TaskRecord {
        record(json!({
            "id": id,
            "conversationId": 1,
            "kind": "app.job",
            "version": 1,
            "input": {},
            "owner": 2,
            "background": false,
            "abortRequested": false,
            "state": state,
        }))
    }

    #[test]
    fn nodes_have_upstreams_key_order() {
        let sleeping = task(
            5,
            json!({
                "status": "sleeping",
                "checkpoint": { "phase": "wait", "big": [1, 2, 3] },
                "until": 10,
                "signals": [{ "signal": "s", "key": "k" }],
            }),
        );
        let node = node_of(
            &sleeping,
            vec![ConversationId(3)],
            Some(BlockedReason::MissingTask),
        );
        assert_eq!(
            pi_js::stringify(&serde_json::to_value(&node).unwrap()),
            r#"{"id":5,"kind":"app.job","conversationId":1,"owner":2,"background":false,"abortRequested":false,"state":{"status":"sleeping","phase":"wait","until":10,"signals":[{"signal":"s","key":"k"}]},"conversations":[3],"blocked":"missing_task"}"#
        );
        let waiting = task(
            6,
            json!({
                "status": "waiting",
                "checkpoint": { "phase": "join" },
                "on": [7, 8],
                "policy": "failFast",
            }),
        );
        assert_eq!(
            serde_json::to_value(state_of(&waiting)).unwrap(),
            json!({ "status": "waiting", "phase": "join", "on": [7, 8], "policy": "failFast" })
        );
        let completing = task(
            7,
            json!({ "status": "completing", "outcome": { "status": "aborted" } }),
        );
        assert_eq!(
            state_of(&completing),
            TaskGraphState::Completing {
                outcome: TaskGraphOutcome::Aborted
            }
        );
    }

    #[test]
    fn edits_apply_as_their_operations_do() {
        let pending = task(
            9,
            json!({ "status": "pending", "checkpoint": { "phase": "a" } }),
        );
        let mut graph = TaskGraph::default();
        let edits = vec![
            Edit::Node("9".into(), Box::new(node_of(&pending, Vec::new(), None))),
            Edit::Node(
                "10".into(),
                Box::new(node_of(
                    &task(
                        10,
                        json!({ "status": "running", "checkpoint": { "phase": "b" } }),
                    ),
                    Vec::new(),
                    None,
                )),
            ),
            Edit::Node(
                "2".into(),
                Box::new(node_of(
                    &task(
                        2,
                        json!({ "status": "running", "checkpoint": { "phase": "c" } }),
                    ),
                    Vec::new(),
                    None,
                )),
            ),
            Edit::Conversations("9".into(), vec![ConversationId(4)]),
            Edit::Blocked("10".into(), Some(BlockedReason::TaskTooOld)),
            Edit::Remove("2".into()),
        ];
        let ops: Vec<serde_json::Value> = edits
            .iter()
            .map(|edit| edit.op().to_json().to_value())
            .collect();
        let mut json = Json::from(serde_json::to_value(&graph).unwrap());
        let typed: Vec<Op> = edits.iter().map(Edit::op).collect();
        json = chord::delta::apply_immutable(&json, &typed).unwrap();
        for edit in edits {
            edit.apply(&mut graph);
        }
        assert_eq!(
            pi_js::stringify(&serde_json::to_value(&graph).unwrap()),
            pi_js::stringify(&json.to_value())
        );
        assert_eq!(graph.tasks.keys().collect::<Vec<_>>(), ["9", "10"]);
        assert_eq!(
            ops[4],
            json!(["s", ["tasks", "10", "blocked"], "task_too_old"])
        );
        assert_eq!(ops[5], json!(["d", ["tasks", "2"]]));
    }

    /// An observer whose listener throws.
    struct Throws;

    impl Observer<TaskGraph> for Throws {
        fn advance(
            &self,
            _call: WatchCall<TaskGraph>,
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
        use crate::harness::compaction::COMPACTION_TASK;
        use crate::harness::inbox::tests::{commit, session_with_root};
        use crate::types::{ROOT_CONVERSATION_ID, TaskOptions, TaskOwnership};

        let session = session_with_root().await;
        let reports = Arc::new(Reports::default());
        let hooks: Arc<dyn crate::session::session::SessionHooks> = reports.clone();
        session.set_hooks(Arc::downgrade(&hooks));
        let graph = TaskGraphView::new(
            session.clone(),
            TaskGraphBlocking {
                blocked: Arc::new(|_| None),
                subscribe_blocked: Arc::new(|_| Arc::new(|| {})),
            },
        );
        let _observation = graph
            .observe(Arc::new(Throws), &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        commit(&session, |tx| {
            async move {
                let options = TaskOptions {
                    conversation_id: Some(ROOT_CONVERSATION_ID),
                    ..TaskOptions::new(TaskOwnership::Conversation)
                };
                tx.create_task(
                    &*COMPACTION_TASK,
                    json!({ "reason": "manual" }),
                    options.into(),
                )
                .await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        // Upstream's guard report is `(error) => this.#session.report(error)`: the commit's frame context is dropped,
        // so the Harness records no report event on it.
        assert_eq!(
            reports.reports.lock().clone(),
            vec![(
                "listener broke".to_owned(),
                ReportInfo::ListenerError,
                false
            )]
        );
    }

    /// Rust only: a graph observer's `advance` may return work, as upstream's guard (`task-graph.ts:137`) takes a
    /// returned promise. Until the work fails the observer gets every commit that changes the graph; its failure is
    /// reported without a context, and the observer is detached and ended `listener_error`.
    #[tokio::test]
    async fn an_observer_whose_work_fails_is_reported_then_and_gets_commits_until_then() {
        use crate::harness::compaction::COMPACTION_TASK;
        use crate::harness::inbox::tests::{commit, session_with_root};
        use crate::session::session::tests::rejecting;
        use crate::types::{ROOT_CONVERSATION_ID, TaskOptions, TaskOwnership};
        use std::sync::atomic::Ordering;

        async fn create_task(session: &SessionImpl) {
            commit(session, |tx| {
                async move {
                    let options = TaskOptions {
                        conversation_id: Some(ROOT_CONVERSATION_ID),
                        ..TaskOptions::new(TaskOwnership::Conversation)
                    };
                    tx.create_task(
                        &*COMPACTION_TASK,
                        json!({ "reason": "manual" }),
                        options.into(),
                    )
                    .await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }

        let session = session_with_root().await;
        let reports = Arc::new(Reports::default());
        let hooks: Arc<dyn crate::session::session::SessionHooks> = reports.clone();
        session.set_hooks(Arc::downgrade(&hooks));
        let (observer, fail, ended) = rejecting();
        let on_core = session.clone();
        let observed = observer.clone();
        session
            .run_on_core(move || async move {
                let session = on_core;
                let graph = TaskGraphView::new(
                    session.clone(),
                    TaskGraphBlocking {
                        blocked: Arc::new(|_| None),
                        subscribe_blocked: Arc::new(|_| Arc::new(|| {})),
                    },
                );
                let _observation = graph
                    .observe(observed.clone(), &BACKGROUND_CONTEXT)
                    .await
                    .unwrap();
                create_task(&session).await;
                create_task(&session).await;
                // The work is pending: nothing is reported, and the observer stays attached.
                assert!(reports.reports.lock().is_empty());
                assert_eq!(observed.calls.load(Ordering::SeqCst), 2);
                fail.send(AbortReason::error(PlainError {
                    message: "work broke".to_owned(),
                }))
                .unwrap();
                ended.await.unwrap();
                create_task(&session).await;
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
    /// A Session with the root conversation and no eviction timer, so only what observes it can keep it alive.
    async fn session_without_timers() -> Arc<SessionImpl> {
        use crate::harness::inbox::tests::commit;
        use crate::session::session::{CreateSessionOptions, create_session};
        use crate::storage::memory::MemoryStorage;

        let session = create_session(
            Arc::new(MemoryStorage::new()),
            Some(CreateSessionOptions {
                set_timer: Some(Arc::new(|_, _, _| {
                    Ok(Some(Box::new(|| {}) as crate::types::Disarm))
                })),
                ..CreateSessionOptions::default()
            }),
        );
        commit(&session, |tx| {
            async move {
                tx.create_root_conversation().await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        session
    }

    #[tokio::test]
    async fn an_attached_watch_or_observation_keeps_the_graph_and_its_session_until_it_ends() {
        let session = session_without_timers().await;
        let graph = TaskGraphView::new(
            session.clone(),
            TaskGraphBlocking {
                blocked: Arc::new(|_| None),
                subscribe_blocked: Arc::new(|_| Arc::new(|| {})),
            },
        );
        let watch = graph.watch(&BACKGROUND_CONTEXT).await.unwrap();
        let observation = graph
            .observe(Arc::new(Throws), &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let (weak_session, weak_inner) = (Arc::downgrade(&session), Arc::downgrade(&graph.inner));
        drop((session, graph));
        tokio::task::yield_now().await;
        // Upstream's release closes over the graph, which holds the Session.
        assert!(weak_session.upgrade().is_some());
        assert!(weak_inner.upgrade().is_some());
        watch.stop().await;
        assert!(weak_session.upgrade().is_some());
        observation.detach();
        assert!(weak_inner.upgrade().is_none());
        assert!(weak_session.upgrade().is_none());
    }
}
