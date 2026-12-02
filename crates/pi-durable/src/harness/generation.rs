//! Port of packages/durable/src/harness/generation.ts at upstream 0b251093e. Task durable-harness-generation: replace this stub.

// skeleton: filled by durable-harness-generation
#![allow(unused_variables)]

use std::sync::{Arc, LazyLock};

use chord::delta::Draft;
use indexmap::IndexMap;
use pi_ai::types::{DeferredHandle, ModelThinkingLevel};
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::harness::types::{ConversationStreamOptions, GenerationHooks, ModelRef, RunSummary};
use crate::tasks::define_task;
use crate::types::{ConversationId, EntryId, SubmissionId, Task, TaskDefinition, TaskId, Tx};

/// `Record<string, never>`: a generation takes no input.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationInput {}

/// `GenerationCheckpoint.poll` of the `retry` phase: the deferred response a poll was fetching when the host died.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryPoll {
    pub model: ModelRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ModelThinkingLevel>,
    pub cutoff: EntryId,
    pub handle: DeferredHandle,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum GenerationCheckpoint {
    #[serde(rename_all = "camelCase")]
    Prepare {
        attempt: f64,
        /// The blocking compaction this generation waited for; it starts no other compaction (spec §8.3).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        /// Error text of the overflow that started `compacted`; checked once when `prepare` resumes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        overflow: Option<String>,
        /// Set when the blocking threshold started `compacted`; its outcome is checked once when `prepare` resumes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        threshold: Option<bool>,
    },
    #[serde(rename_all = "camelCase")]
    Request {
        attempt: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        model: ModelRef,
        thinking_level: ModelThinkingLevel,
        /// The settings' request options when preparation committed; a resend after recovery uses them unchanged.
        stream_options: ConversationStreamOptions,
        /// Newest entry included in the request.
        cutoff: EntryId,
    },
    #[serde(rename_all = "camelCase")]
    Retry {
        attempt: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        until: f64,
        /// The deferred response a poll was fetching when the host died: the next attempt polls it again instead of
        /// sending another request, so the provider's job is neither lost nor paid twice. Absent otherwise.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        poll: Option<RetryPoll>,
    },
    #[serde(rename_all = "camelCase")]
    Poll {
        attempt: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compacted: Option<TaskId>,
        model: ModelRef,
        /// Absent in checkpoints of earlier versions.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thinking_level: Option<ModelThinkingLevel>,
        cutoff: EntryId,
        handle: DeferredHandle,
        poll_at: f64,
    },
    /// Waiting on the round's tool tasks, which the generation owns (spec §8.5).
    Tools {
        /// The tool-calling answer.
        assistant: EntryId,
        /// Tool tasks created so far, in call order; grows by one per started call of a sequential round.
        tools: Vec<TaskId>,
        /// Calls of a sequential round not started yet, in call order.
        pending: Vec<String>,
    },
    /// The run answered: its answer is committed and its inputs settled, and it keeps `pi.live.run` while `afterRun`
    /// hooks are asked for tasks (spec §8.3). A crash here asks them again: nothing was created yet.
    Finish { run: RunSummary },
    /// Waiting on the tasks `afterRun` hooks asked for, which the generation owns; then the run ends.
    Drain { answer: EntryId, tasks: Vec<TaskId> },
    /// The round is complete and waits on the tasks `afterTools` hooks asked for, which the generation owns; then it
    /// ends as the `tools` phase ends it (spec suspendable §6). A crash before they exist asks the hooks again.
    #[serde(rename = "afterTools")]
    AfterTools {
        assistant: EntryId,
        tools: Vec<TaskId>,
        tasks: Vec<TaskId>,
    },
    /// The answer is appended, and the run's inputs stay open while the tasks an `onYield` hook asked for, which the
    /// generation owns, decide whether it stands (`LiveRun.yield`).
    Yield { answer: EntryId, tasks: Vec<TaskId> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationResult {
    pub entry_id: EntryId,
}

/// Built-in generation task (`pi.generation`, v3): prepares the positional system prompt and tool loadout, requests
/// or polls the model, retries, and classifies the response. The run's inputs live in `pi.live.run`.
pub static GENERATION_TASK: LazyLock<
    Task<GenerationInput, GenerationCheckpoint, GenerationResult, GenerationHooks>,
> = LazyLock::new(|| {
    define_task(TaskDefinition {
        name: "pi.generation".into(),
        version: 3,
        initial: Arc::new(|_| {
            Ok(GenerationCheckpoint::Prepare {
                attempt: 1.0,
                compacted: None,
                overflow: None,
                threshold: None,
            })
        }),
        phases: IndexMap::new(),
        abort: Arc::new(|_, _, _| todo!()),
        migrate: Some(Arc::new(|_, _, _| todo!())),
        hooks: None,
    })
    .expect("a valid task kind")
});

/// Append a committed partial left by an interrupted, aborted, faulted, or orphaned attempt as an aborted assistant
/// entry; the caller replaces or removes `generation`. `live` is the draft of `pi.live`.
pub async fn convert_partial(
    tx: &dyn Tx,
    live: &Draft,
    conversation_id: ConversationId,
) -> Result<(), AbortReason> {
    todo!()
}

/// The run `startRun()` starts: placed input submissions, and its first entry (`LiveRun.first`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartRun {
    pub inputs: Vec<SubmissionId>,
    pub first: Option<EntryId>,
}

/// The options of `startRun()`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StartRunOptions {
    pub keep_failure: Option<bool>,
}

/// Start a run for `inputs`, placed input submissions, whose first entry is `first` (`LiveRun.first`): a new
/// generation takes `pi.live.run`. Removes `runFailure`, unless `keepFailure`: a run started in the commit that ended
/// the failed one keeps its failure.
pub async fn start_run(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    live: &Draft,
    run: StartRun,
    options: Option<StartRunOptions>,
) -> Result<(), AbortReason> {
    todo!()
}

/// Hand run control from `from` to `to`; the run's inputs move with it.
pub fn hand_over(live: &Draft, from: TaskId, to: TaskId) -> Result<(), AbortReason> {
    todo!()
}
