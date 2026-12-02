//! Port of packages/durable/src/harness/task-graph.ts at upstream 0b251093e. Task durable-harness-tasks: replace this stub.

// skeleton: filled by durable-harness-tasks
#![allow(unused_variables)]

use std::sync::Arc;

use chord::context::Context;
use chord::watch::WatchHandle;
use indexmap::IndexMap;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::scheduler::{BlockedReason, BlockedSubject};
use crate::types::{ConversationId, Detach, JoinPolicy, Observation, Observer, TaskId};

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
    /// Why it cannot run here, when it cannot: no registered definition takes it (`missing_task`, `task_too_old`,
    /// `migration_failed`). Follows registry changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<BlockedReason>,
    /// Conversations this task owns, in ID order.
    pub conversations: Vec<ConversationId>,
}

/// Every live task of the Session (spec §9.4).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskGraph {
    /// Every live task, keyed by its decimal ID.
    pub tasks: IndexMap<String, TaskGraphNode>,
}

pub type TaskGraphWatch = Arc<dyn WatchHandle<TaskGraph>>;

/// `TaskGraphBlocking.blocked`.
pub type BlockedOf = Arc<dyn Fn(&BlockedSubject) -> Option<BlockedReason> + Send + Sync>;
/// `TaskGraphBlocking.subscribeBlocked`.
pub type SubscribeBlocked = Arc<dyn Fn(Arc<dyn Fn() + Send + Sync>) -> Detach + Send + Sync>;

/// What the graph asks the scheduler: a task's blocked reason, and when reasons may change without a commit.
#[derive(Clone)]
pub struct TaskGraphBlocking {
    pub blocked: BlockedOf,
    pub subscribe_blocked: SubscribeBlocked,
}

/// The Harness's task graph mount: built on the Session line by its first observer and dropped with its last. It
/// advances from the Session's commit publications, which are durable.
pub struct TaskGraphView {}

impl TaskGraphView {
    pub fn new(
        session: Arc<crate::session::session::SessionImpl>,
        blocking: TaskGraphBlocking,
    ) -> Self {
        // skeleton: filled by durable-harness-tasks
        todo!()
    }

    /// Attach a synchronous observer of the graph (`Harness.observeTaskGraph()`), behind `guardObserver()`; `context`
    /// governs only the attachment.
    pub async fn observe(
        &self,
        observer: Arc<dyn Observer<TaskGraph>>,
        context: &Context,
    ) -> Result<Observation<TaskGraph>, AbortReason> {
        todo!()
    }

    /// A serialized watch of the graph; aborting `context` ends it `aborted`.
    pub async fn watch(&self, context: &Context) -> Result<TaskGraphWatch, AbortReason> {
        todo!()
    }
}
