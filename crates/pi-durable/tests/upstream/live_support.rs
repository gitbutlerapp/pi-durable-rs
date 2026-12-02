//! Port of packages/durable/test/live-support.ts at upstream 0b251093e.
//!
//! What tests of renderers' state read: every `pi.live` value of a conversation, and the results of nested calls.
//!
//! Deviations from upstream:
//! - The histories are shared vectors the synchronous observers fill; `live()` reads each view's `pi.live` value into
//!   a `LiveState`.
//! - `Slot` (a `ToolSlot` with the optional fields of a `NestedToolSlot`) is a struct with every field of both, built
//!   from either slot.
//! - `endedAt()` returns `-1` where nothing ended, as `findIndex` does.
//! - `nestedResults()` follows commits through the Harness's Session (`harness_impl`), as upstream's `followCommits`
//!   reaches the `SessionImpl` behind a Harness; the map keeps insertion order, as a `Map` does.

use std::sync::Arc;

use chord::context::Context;
use chord::watch::{WatchCall, WatchEnd};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::{
    LiveState, NestedToolSlot, NestedToolSummary, SlotProgress, SlotStatus, ToolSlot,
};
use pi_durable::harness::task_graph::{TaskGraph, TaskGraphNode};
use pi_durable::harness::tool::{NESTED_CALL_DOC, NestedCallState};
use pi_durable::harness::types::{Harness, JsonMap, NestedToolExecutionResult};
use pi_durable::harness::view::ConversationView;
use pi_durable::session::session::ObservedCommit;
use pi_durable::types::{
    CommitPublication, ConversationId, Detach, DocumentCommitChange, EntryId, Observer, TaskId,
};
use pi_js::AbortReason;
use serde::Serialize;

use crate::session_support::{context, document_changes, follow_commits};

/// A synchronous observer that keeps every value it is advanced with.
struct Recorder<T>(Arc<Mutex<Vec<T>>>);

impl<T: Send> Observer<T> for Recorder<T> {
    fn advance(
        &self,
        call: WatchCall<T>,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        if let WatchCall::Value { value, .. } = call {
            self.0.lock().push(value);
        }
        Ok(None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), pi_js::AbortReason> {
        Ok(())
    }
}

/// What [`view_history`] records.
pub struct ViewHistory {
    pub views: Arc<Mutex<Vec<ConversationView>>>,
    detach: Detach,
}

impl ViewHistory {
    /// The `pi.live` value of every view.
    pub fn live(&self) -> Vec<LiveState> {
        self.views
            .lock()
            .iter()
            .map(|view| match view.docs.get("pi.live") {
                Some(value) => {
                    serde_json::from_value(value.to_value()).expect("pi.live reads as LiveState")
                }
                None => LiveState::default(),
            })
            .collect()
    }

    pub fn detach(&self) {
        (self.detach)();
    }
}

/// Every view of `conversation_id` from now on, one per commit that changes it, unfolded: a synchronous observer, so
/// no transition is skipped. `live()` lists their `pi.live` values.
pub async fn view_history(
    harness: &dyn Harness,
    conversation_id: ConversationId,
) -> Result<ViewHistory, AbortReason> {
    let views: Arc<Mutex<Vec<ConversationView>>> = Arc::default();
    let observation = harness
        .observe_conversation(
            conversation_id,
            Arc::new(Recorder(views.clone())),
            &context(),
            None,
        )
        .await?;
    views.lock().push(observation.value);
    Ok(ViewHistory {
        views,
        detach: observation.detach,
    })
}

/// A model-issued or nested slot, read through the fields of both.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Slot {
    #[serde(flatten)]
    pub progress: SlotProgress,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<TaskId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unoffered: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entry: Option<EntryId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<TaskId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arguments: Option<JsonMap>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<NestedToolSummary>,
}

impl Slot {
    pub fn call_id(&self) -> &str {
        &self.progress.call_id
    }

    pub fn status(&self) -> SlotStatus {
        self.progress.status
    }
}

impl From<&ToolSlot> for Slot {
    fn from(slot: &ToolSlot) -> Self {
        Self {
            progress: slot.progress.clone(),
            task_id: slot.task_id,
            unoffered: slot.unoffered,
            entry: slot.entry,
            parent_call_id: None,
            parent_task_id: None,
            arguments: None,
            summary: None,
        }
    }
}

impl From<&NestedToolSlot> for Slot {
    fn from(slot: &NestedToolSlot) -> Self {
        Self {
            progress: slot.progress.clone(),
            task_id: Some(slot.task_id),
            unoffered: None,
            entry: None,
            parent_call_id: Some(slot.parent_call_id.clone()),
            parent_task_id: Some(slot.parent_task_id),
            arguments: Some(slot.arguments.clone()),
            summary: slot.summary.clone(),
        }
    }
}

/// The model-issued slots, then the nested ones, of one `pi.live` value.
fn all_slots(live: &LiveState) -> Vec<Slot> {
    live.tools
        .iter()
        .flatten()
        .map(Slot::from)
        .chain(live.nested_tools.iter().flatten().map(Slot::from))
        .collect()
}

/// The slots of tool call `call_id`, model-issued or nested, in each `pi.live` value; `None` where it is absent.
pub fn slots_of(history: &[LiveState], call_id: &str) -> Vec<Option<Slot>> {
    history
        .iter()
        .map(|live| {
            all_slots(live)
                .into_iter()
                .find(|slot| slot.progress.call_id == call_id)
        })
        .collect()
}

/// The index of the first value where call `call_id` ended: its slot is done, or gone after it was listed.
pub fn ended_at(history: &[LiveState], call_id: &str) -> isize {
    let slots = slots_of(history, call_id);
    let Some(listed) = slots.iter().position(Option::is_some) else {
        return -1;
    };
    slots
        .iter()
        .enumerate()
        .position(|(index, slot)| {
            index >= listed
                && slot
                    .as_ref()
                    .is_none_or(|slot| slot.progress.status == SlotStatus::Done)
        })
        .map_or(-1, |index| index as isize)
}

/// The calls whose slot went `running`, in the order they started.
pub fn start_order(history: &[LiveState]) -> Vec<String> {
    let mut started: Vec<String> = Vec::new();
    for live in history {
        for slot in all_slots(live) {
            if slot.progress.status == SlotStatus::Running
                && !started.contains(&slot.progress.call_id)
            {
                started.push(slot.progress.call_id);
            }
        }
    }
    started
}

/// The document changes of an observed commit, stored or adopted in memory only.
fn observed_document_changes(publication: &ObservedCommit) -> Vec<DocumentCommitChange> {
    match publication {
        ObservedCommit::Stored { seq, changes } => document_changes(&CommitPublication {
            seq: *seq,
            changes: changes.clone(),
        }),
        ObservedCommit::Memory { changes } => changes
            .iter()
            .filter(|change| {
                matches!(
                    change,
                    DocumentCommitChange::Change { .. } | DocumentCommitChange::Retire { .. }
                )
            })
            .cloned()
            .collect(),
    }
}

/// Nested call results by tool task, as [`nested_results`] collects them.
pub type NestedResults = Arc<Mutex<IndexMap<TaskId, NestedToolExecutionResult>>>;

/// The result of every nested call from now on, by its tool task, read from the `NestedCallDoc` its terminal commit
/// writes (spec §7.3), the place a client reads a live caller's nested results from.
pub fn nested_results(harness: &dyn Harness) -> NestedResults {
    let results: NestedResults = Arc::default();
    let kept = results.clone();
    let session = harness_impl(harness)
        .expect("a Harness opened by Harness::open")
        .session();
    let kind = NESTED_CALL_DOC.definition.kind.clone();
    // Upstream drops the unfollow function too: the results follow the Session until it closes.
    let _unfollow = follow_commits(session, move |publication, _context| {
        for change in observed_document_changes(publication) {
            let DocumentCommitChange::Change { record, value, .. } = change else {
                continue;
            };
            if record.kind != kind {
                continue;
            }
            let state: NestedCallState =
                serde_json::from_value(value.to_value()).expect("a nested call document");
            if let (Some(task_id), Some(result)) = (state.task_id, state.result) {
                kept.lock().insert(task_id, result);
            }
        }
    });
    results
}

/// The result of nested call `call_id`, found by the task its slot names.
pub fn nested_result_of(
    history: &[LiveState],
    results: &IndexMap<TaskId, NestedToolExecutionResult>,
    call_id: &str,
) -> Option<NestedToolExecutionResult> {
    let task_id = slots_of(history, call_id)
        .into_iter()
        .flatten()
        .find_map(|slot| slot.task_id)?;
    results.get(&task_id).cloned()
}

/// What [`graph_history`] records.
pub struct GraphHistory {
    pub graphs: Arc<Mutex<Vec<TaskGraph>>>,
    detach: Detach,
}

impl GraphHistory {
    pub fn detach(&self) {
        (self.detach)();
    }
}

/// Every task graph from now on, one per change, unfolded.
pub async fn graph_history(harness: &dyn Harness) -> Result<GraphHistory, AbortReason> {
    let graphs: Arc<Mutex<Vec<TaskGraph>>> = Arc::default();
    let observation = harness
        .observe_task_graph(Arc::new(Recorder(graphs.clone())), &context())
        .await?;
    graphs.lock().push(observation.value);
    Ok(GraphHistory {
        graphs,
        detach: observation.detach,
    })
}

/// The live `pi.generation` nodes of `graph`, in task ID order.
pub fn generations(graph: &TaskGraph) -> Vec<TaskGraphNode> {
    let mut nodes: Vec<TaskGraphNode> = graph
        .tasks
        .values()
        .filter(|node| node.kind == "pi.generation")
        .cloned()
        .collect();
    nodes.sort_by_key(|node| node.id);
    nodes
}
