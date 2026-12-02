//! Port of packages/durable/test/harness-live-deltas.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Operations are compared as their JSON, with numbers as JavaScript writes them ([`js`]). `expect.any(Number)`,
//!   `expect.any(String)` and `expect.any(Object)` are the placeholders [`ANY_NUMBER`], [`ANY_STRING`] and
//!   [`ANY_OBJECT`] in the expected JSON, and `expect.arrayContaining` is [`assert_contains_all`].
//! - `drive()`'s tool takes its actions from a channel; it rejects with the signal's reason once its call is aborted,
//!   as upstream's waiting promise does.
//! - `RecordingStorage` is a `Storage` that delegates to a `MemoryStorage`, since a Rust struct cannot extend one.
//! - The faulted tool's result holds details nested deeper than `pi_js::depth::MAX_DEPTH`, since a Rust value cannot
//!   hold a function: the result commit then throws, and the scheduler faults the task the same way.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chord::context::Context;
use chord::delta::{Json, Op};
use chord::watch::WatchEnd;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxTokenSize, FauxToolCallOptions, RegisterFauxProviderOptions,
    faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{AssistantContent, StopReason};
use pi_durable::harness::define::define_tool;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::{LIVE_DOC, LiveState, SlotStatus};
use pi_durable::harness::types::{
    Harness, OutputChunk, OutputRetain, PartialProgressPolicy, Submission, SubmissionDraft,
    ToolDiagnostic, ToolExecute, ToolExecutionApi, ToolExecutionMode, ToolExecutionResult,
    ToolOutputLimits, ToolRegistration, ToolReturn,
};
use pi_durable::session::session::ObservedCommit;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::types::{
    CheckpointInfo, CommitChange, CommitObserver, CommitPublication, CommitResult, ConversationId,
    ConversationQuery, ConversationRecord, Cursor, DocArgs, DocumentAddress, DocumentCommitChange,
    DocumentContent, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord, EntryId, EntryQuery,
    EntryRecord, HeadMarker, Page, ROOT_CONVERSATION_ID, Seq, Session, Storage, StorageWrite,
    StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord,
    TableCommitChange, TaskId, TaskQuery, TaskRecord, Tx,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj};
use serde_json::{Value as JsonValue, json};
use tokio::sync::mpsc;

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, chat_setup, open_chat, wait_for,
};
use crate::harness_support::add_tool;
use crate::session_support::{
    context, document_changes, document_values, follow_commits, tx_change,
};
use crate::task_support::aborted;

/// `value` with its numbers as JavaScript writes them, so `1.0` equals `1`.
fn js(value: &JsonValue) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(value)).unwrap()
}

fn json_of<T: serde::Serialize>(value: &T) -> JsonValue {
    js(&serde_json::to_value(value).unwrap())
}

/// `expect.any(Number)` in expected JSON.
const ANY_NUMBER: &str = "<any number>";
/// `expect.any(String)` in expected JSON.
const ANY_STRING: &str = "<any string>";
/// `expect.any(Object)` in expected JSON.
const ANY_OBJECT: &str = "<any object>";

/// `toEqual` with the placeholders above.
fn matches(actual: &JsonValue, expected: &JsonValue) -> bool {
    match (actual, expected) {
        (_, JsonValue::String(placeholder)) if placeholder == ANY_NUMBER => actual.is_number(),
        (_, JsonValue::String(placeholder)) if placeholder == ANY_STRING => actual.is_string(),
        (_, JsonValue::String(placeholder)) if placeholder == ANY_OBJECT => {
            actual.is_object() || actual.is_array()
        }
        (JsonValue::Object(actual), JsonValue::Object(expected)) => {
            actual.len() == expected.len()
                && expected.iter().all(|(key, expected)| {
                    actual
                        .get(key)
                        .is_some_and(|actual| matches(actual, expected))
                })
        }
        (JsonValue::Array(actual), JsonValue::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches(actual, expected))
        }
        _ => actual == expected,
    }
}

#[track_caller]
fn assert_matches(actual: &JsonValue, expected: &JsonValue) {
    assert!(
        matches(actual, expected),
        "expected {actual} to equal {expected}"
    );
}

/// `expect(actual).toEqual(expect.arrayContaining(expected))`.
#[track_caller]
fn assert_contains_all(actual: &[JsonValue], expected: &[JsonValue]) {
    for item in expected {
        assert!(
            actual.iter().any(|each| matches(each, item)),
            "expected {} to contain {item}",
            JsonValue::Array(actual.to_vec())
        );
    }
}

/// Operations as JSON.
fn ops_json(ops: &[Op]) -> Vec<JsonValue> {
    ops.iter().map(|op| js(&op.to_json().to_value())).collect()
}

/// The operations of every `pi.live` change with operations among `changes`.
fn live_ops<'a>(
    changes: impl IntoIterator<Item = &'a DocumentCommitChange>,
) -> Vec<Vec<JsonValue>> {
    changes
        .into_iter()
        .filter_map(|change| match change {
            DocumentCommitChange::Change { record, ops, .. }
                if record.kind == "pi.live" && !ops.is_empty() =>
            {
                Some(ops_json(ops))
            }
            _ => None,
        })
        .collect()
}

/// `documentValues()` of an observed commit, stored or adopted in memory only.
fn observed_values(publication: &ObservedCommit) -> Vec<DocumentCommitChange> {
    match publication {
        ObservedCommit::Stored { seq, changes } => document_values(&CommitPublication {
            seq: *seq,
            changes: changes.clone(),
        }),
        ObservedCommit::Memory { changes } => changes
            .iter()
            .filter(|change| matches!(change, DocumentCommitChange::Change { .. }))
            .cloned()
            .collect(),
    }
}

type Commits = Arc<Mutex<Vec<Vec<JsonValue>>>>;

/// `followCommits(harness, ...)` collecting the operations of every `pi.live` change, as memory adopts them.
fn follow_live(harness: &dyn Harness) -> Commits {
    let commits: Commits = Arc::default();
    let kept = commits.clone();
    let session = harness_impl(harness)
        .expect("a Harness opened by Harness::open")
        .session();
    // Upstream drops the unfollow function too: the listener follows the Session until it closes.
    let _unfollow = follow_commits(session, move |publication, _context| {
        kept.lock().extend(live_ops(&observed_values(publication)));
    });
    commits
}

/// A synchronous `observeCommits()` observer calling `advance` with each publication.
struct Advance<F>(F);

impl<F: Fn(&CommitPublication) + Send + Sync> CommitObserver for Advance<F> {
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        (self.0)(publication);
        Ok(None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

/// `harness.observeCommits()` collecting the operations of every stored `pi.live` change.
fn observe_live(harness: &dyn Harness) -> Commits {
    let commits: Commits = Arc::default();
    let kept = commits.clone();
    harness.observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
        kept.lock().extend(live_ops(&document_values(publication)));
    })));
    commits
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

fn no_parameters() -> JsonValue {
    obj(Vec::<(String, Property)>::new()).into_value()
}

fn registration(name: &str, description: &str, execute: ToolExecute) -> ToolRegistration {
    ToolRegistration {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters: no_parameters(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute,
        cancel: None,
    }
}

/// `noop`: returns `{ output: [] }`.
fn noop() -> ToolRegistration {
    define_tool(registration(
        "noop",
        "noop",
        Arc::new(|_args, _api, _call_context| {
            async {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(Vec::new().into()),
                    ..ToolExecutionResult::default()
                }))
            }
            .boxed()
        }),
    ))
}

/// An assistant message calling each `(name, id)` with `{}`, stopping for tool use.
fn calls(list: &[(&str, &str)]) -> pi_ai::types::AssistantMessage {
    let content: Vec<AssistantContent> = list
        .iter()
        .map(|(name, id)| {
            faux_tool_call(
                *name,
                serde_json::Map::new(),
                FauxToolCallOptions {
                    id: Some((*id).to_owned()),
                },
            )
            .into()
        })
        .collect();
    faux_assistant_message(
        content,
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    )
}

fn done() -> pi_ai::types::AssistantMessage {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default())
}

async fn open(storage: Arc<dyn Storage>, setup: &ChatSetup) -> OpenedChat {
    open_chat(storage, setup, OpenChatOptions::default())
        .await
        .unwrap()
}

/// One action of the driven tool; `false` lets the tool return.
type DriveAction = Box<
    dyn FnOnce(Arc<dyn ToolExecutionApi>) -> BoxFuture<'static, Result<bool, AbortReason>> + Send,
>;

/// A tool call driven step by step, with the exact Chord operations of every `pi.live` commit.
struct Driven {
    harness: Arc<dyn Harness>,
    /// Operations of every `pi.live` commit so far.
    commits: Commits,
    actions: mpsc::UnboundedSender<DriveAction>,
    submission: Arc<dyn Submission>,
}

impl Driven {
    fn commit_count(&self) -> usize {
        self.commits.lock().len()
    }

    /// Run one action inside the tool and return the operations of the commit it caused.
    async fn step(
        &self,
        action: impl FnOnce(Arc<dyn ToolExecutionApi>) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + 'static,
    ) -> Vec<JsonValue> {
        let before = self.commit_count();
        self.actions
            .send(Box::new(move |api| {
                async move {
                    action(api).await?;
                    Ok(true)
                }
                .boxed()
            }))
            .unwrap_or_else(|_| panic!("the driven tool runs"));
        let commits = self.commits.clone();
        wait_for(move || commits.lock().len() > before, None).await;
        self.commits.lock().last().cloned().unwrap()
    }

    /// Let the tool return and the run finish; returns the commits made meanwhile.
    async fn finish(&self) -> Vec<Vec<JsonValue>> {
        let before = self.commit_count();
        self.actions
            .send(Box::new(|_api| async { Ok(false) }.boxed()))
            .unwrap_or_else(|_| panic!("the driven tool runs"));
        self.submission.wait(&context()).await.unwrap();
        self.commits.lock()[before..].to_vec()
    }
}

/// Drive one tool call step by step and capture the exact Chord operations of every `pi.live` commit.
async fn drive(output_limits: ToolOutputLimits) -> Driven {
    let setup = chat_setup(RegisterFauxProviderOptions::default());
    let (sender, receiver) = mpsc::unbounded_channel::<DriveAction>();
    let receiver = Arc::new(tokio::sync::Mutex::new(receiver));
    let mut tool = registration(
        "drive",
        "Driven by the test",
        Arc::new(move |_args, api, call_context| {
            let receiver = receiver.clone();
            async move {
                let signal = call_context
                    .abort_signal()
                    .expect("a call context has a signal")
                    .clone();
                let mut receiver = receiver.lock().await;
                loop {
                    let action = tokio::select! {
                        action = receiver.recv() => action.expect("the test keeps its sender"),
                        rejected = aborted::<()>(signal.clone()) => return rejected.map(|()| unreachable!()),
                    };
                    if !action(api.clone()).await? {
                        return Ok(ToolReturn::Result(ToolExecutionResult::default()));
                    }
                }
            }
            .boxed()
        }),
    );
    tool.output_limits = Some(output_limits);
    add_tool(&setup.registry, define_tool(tool), None);
    setup
        .faux
        .set_responses(vec![calls(&[("drive", "c1")]).into(), done().into()]);
    let OpenedChat { harness, root } = open(Arc::new(MemoryStorage::new()), &setup).await;
    let commits = follow_live(harness.as_ref());
    let submission = root.submit(input("go"), &context()).await.unwrap();
    {
        let harness = harness.clone();
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let harness = harness.clone();
                async move {
                    live(harness.as_ref())
                        .await
                        .and_then(|live| live.tools?.first().map(|slot| slot.progress.status))
                        == Some(SlotStatus::Running)
                }
                .boxed()
            },
            None,
        )
        .await;
    }
    Driven {
        harness,
        commits,
        actions: sender,
        submission,
    }
}

async fn live(harness: &dyn Harness) -> Option<LiveState> {
    harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(ROOT_CONVERSATION_ID),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| serde_json::from_value(value.to_value()).expect("pi.live reads as LiveState"))
}

fn output_path() -> JsonValue {
    json!(["tools", 0, "output"])
}

fn is_output(op: &JsonValue) -> bool {
    op[1] == output_path()
}

fn limits(
    max_bytes: Option<f64>,
    max_lines: Option<f64>,
    retain: Option<OutputRetain>,
) -> ToolOutputLimits {
    ToolOutputLimits {
        max_bytes,
        max_lines,
        retain,
    }
}

/// `api.output(text)`.
fn output(
    text: String,
) -> impl FnOnce(Arc<dyn ToolExecutionApi>) -> BoxFuture<'static, Result<(), AbortReason>> {
    move |api| async move { api.output(OutputChunk::Text(&text), None) }.boxed()
}

/// `api.details(value, context)`.
fn details(
    value: JsonValue,
) -> impl FnOnce(Arc<dyn ToolExecutionApi>) -> BoxFuture<'static, Result<(), AbortReason>> {
    move |api| async move { api.details(value, &context()).await }.boxed()
}

/// `api.diagnostic(value)`.
fn diagnostic(
    value: JsonValue,
) -> impl FnOnce(Arc<dyn ToolExecutionApi>) -> BoxFuture<'static, Result<(), AbortReason>> {
    move |api| {
        async move {
            let diagnostic: ToolDiagnostic = serde_json::from_value(value).expect("a diagnostic");
            api.diagnostic(diagnostic)
        }
        .boxed()
    }
}

/// Storage that remembers whether each commit wrote pi.live as a base or a delta.
struct RecordingStorage {
    memory: MemoryStorage,
    written: Arc<Mutex<Vec<(Seq, &'static str)>>>,
    live_id: Arc<Mutex<Option<DocumentId>>>,
}

#[async_trait]
impl Storage for RecordingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let live_id = *self.live_id.lock();
        let kinds: Vec<Option<&'static str>> = batches
            .iter()
            .map(|writes| {
                let mut kind = None;
                for write in writes {
                    if let StorageWrite::DocumentChange { id, content } = write
                        && Some(*id) == live_id
                    {
                        kind = Some(match content {
                            DocumentContent::Base { .. } => "base",
                            DocumentContent::Delta { .. } => "delta",
                        });
                    }
                }
                kind
            })
            .collect();
        let written = self.written.clone();
        self.memory
            .commit(
                batches,
                &mut |index, seq| {
                    if let Some(kind) = kinds[index] {
                        let mut written = written.lock();
                        // A `Map` keeps the first insertion's place and the last value.
                        match written.iter_mut().find(|(each, _)| *each == seq) {
                            Some(entry) => entry.1 = kind,
                            None => written.push((seq, kind)),
                        }
                    }
                    receive(index, seq);
                },
                commit_context,
            )
            .await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.memory.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.memory.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.memory.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.memory
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.memory.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.memory
            .entry_in(conversation_id, id, call_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.memory
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, call_context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.memory
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.memory.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.memory
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.memory.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.memory
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.memory
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.memory.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.memory.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.memory
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.memory.close(close_context).await
    }
}

mod pi_live_deltas {
    use super::*;

    #[tokio::test]
    async fn hands_a_generation_over_to_its_tool_round_and_starts_a_tool_with_one_field_write_each()
    {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, noop(), None);
        setup
            .faux
            .set_responses(vec![calls(&[("noop", "c1")]).into(), done().into()]);
        let OpenedChat { harness, root } = open(Arc::new(MemoryStorage::new()), &setup).await;
        let commits = observe_live(harness.as_ref());
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let conversation_id = root.id();
        let tasks = harness_impl(harness.as_ref())
            .expect("a Harness")
            .commit(
                tx_change(move |tx: &dyn Tx| {
                    async move {
                        tx.scan_tasks(
                            TaskQuery {
                                conversation_id: Some(conversation_id),
                                ..TaskQuery::default()
                            },
                            20,
                            None,
                        )
                        .await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let id = |kind: &str| -> Vec<JsonValue> {
            tasks
                .items
                .iter()
                .filter(|task| task.kind == kind)
                .map(|task| json_of(&task.id))
                .collect()
        };
        let mut generations = id("pi.generation");
        generations.sort_by(|a, b| a.as_f64().partial_cmp(&b.as_f64()).unwrap());
        let (first_generation, second_generation) =
            (generations[0].clone(), generations[1].clone());
        let tool = id("pi.tool")[0].clone();
        let entries = root
            .entries(
                EntryQuery {
                    conversation_id: root.id(),
                    min_entry_id: None,
                    max_entry_id: None,
                    order: None,
                },
                10,
                None,
                &context(),
            )
            .await
            .unwrap();
        let result = json_of(
            &entries
                .items
                .iter()
                .find(|entry| entry.kind == "pi.tool-result")
                .unwrap()
                .id,
        );
        let commits = commits.lock().clone();
        assert_eq!(commits.len(), 5, "{commits:?}");
        // submission
        assert_matches(
            &JsonValue::Array(commits[0].clone()),
            &json!([[
                "s",
                ["run"],
                { "taskId": first_generation, "inputs": [ANY_NUMBER], "turns": 0, "first": ANY_NUMBER },
            ]]),
        );
        // the generation starts its tool round and keeps the run, counting the round as one turn (#11043); the request's
        // attempt is deferred, so it is stored here, its held operation first
        assert_matches(
            &JsonValue::Array(commits[1].clone()),
            &json!([
                ["s", ["generation"], { "attempt": 1 }],
                ["s", ["tools"], [{ "callId": "c1", "name": "noop", "taskId": tool, "status": "pending" }]],
                ["d", ["generation"]],
                ["s", ["run", "turns"], 1],
            ]),
        );
        // result: the running status is deferred like progress, so it is stored with the result, folded into its write
        assert_matches(
            &JsonValue::Array(commits[2].clone()),
            &json!([
                ["s", ["tools", 0, "status"], "done"],
                ["s", ["tools", 0, "entry"], result],
            ]),
        );
        // the generation's tools phase hands the run to the next generation
        assert_contains_all(
            &commits[3],
            &[
                json!(["d", ["tools"]]),
                json!(["s", ["run", "taskId"], second_generation]),
            ],
        );
        // the answer ends the run, with the second request's deferred attempt first
        assert_matches(
            &JsonValue::Array(commits[4].clone()),
            &json!([
                ["s", ["generation"], { "attempt": 1 }],
                ["d", ["run"]],
                ["d", ["generation"]],
            ]),
        );
        assert_eq!(commits[3].len(), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn appends_head_output_and_then_only_updates_the_dropped_counts_once_the_window_is_full()
    {
        let run = drive(limits(None, Some(2.0), None)).await;
        assert_eq!(
            run.step(output("one\n".into())).await,
            vec![json!(["s", output_path(), "one\n"])]
        );
        assert_eq!(
            run.step(output("two\n".into())).await,
            vec![json!(["a", output_path(), "two\n"])]
        );
        // The window is full: the retained text stays; only the counts change.
        assert_eq!(
            run.step(output("three\n".into())).await,
            vec![
                json!(["s", ["tools", 0, "droppedBytes"], 6]),
                json!(["s", ["tools", 0, "droppedLines"], 1]),
            ]
        );
        assert_eq!(
            run.step(output("four\n".into())).await,
            vec![
                json!(["s", ["tools", 0, "droppedBytes"], 11]),
                json!(["s", ["tools", 0, "droppedLines"], 2]),
            ]
        );
        run.finish().await;
        run.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn slides_a_tail_window_as_a_front_trim_plus_an_append() {
        let run = drive(limits(None, Some(3.0), Some(OutputRetain::Tail))).await;
        assert_eq!(
            run.step(output("line 1\nline 2\nline 3\n".into())).await,
            vec![json!(["s", output_path(), "line 1\nline 2\nline 3\n"])]
        );
        assert_eq!(
            run.step(output("line 4\n".into())).await,
            vec![
                json!(["t", output_path(), 7]),
                json!(["a", output_path(), "line 4\n"]),
                json!(["s", ["tools", 0, "droppedBytes"], 7]),
                json!(["s", ["tools", 0, "droppedLines"], 1]),
            ]
        );
        // The buffer keeps only the window, and later slides stay minimal and exact.
        assert_eq!(
            run.step(output("line 5\nline 6\n".into())).await,
            vec![
                json!(["t", output_path(), 14]),
                json!(["a", output_path(), "line 5\nline 6\n"]),
                json!(["s", ["tools", 0, "droppedBytes"], 21]),
                json!(["s", ["tools", 0, "droppedLines"], 3]),
            ]
        );
        let live = live(run.harness.as_ref()).await;
        assert_eq!(
            live.and_then(|live| live.tools?.first()?.progress.output.clone()),
            Some("line 4\nline 5\nline 6\n".to_owned())
        );
        run.finish().await;
        run.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn writes_the_whole_window_when_chord_s_overlap_search_cannot_find_the_shared_part() {
        // A retained window beyond the 64 KiB overlap scan.
        let wide = drive(limits(
            Some(100.0 * 1024.0),
            Some(1_000_000.0),
            Some(OutputRetain::Tail),
        ))
        .await;
        let line = |index: usize| format!("{index:0>10} {}\n", "x".repeat(989));
        let mut text = String::new();
        for index in 0..100 {
            text += &line(index);
        }
        wide.step(output(text)).await;
        let slid = wide
            .step(output(line(100) + &line(101) + &line(102) + &line(103)))
            .await;
        let kinds: Vec<JsonValue> = slid
            .iter()
            .filter(|op| is_output(op))
            .map(|op| op[0].clone())
            .collect();
        assert_eq!(kinds, vec![json!("s")]);
        wide.finish().await;
        wide.harness.close(&context()).await.unwrap();

        // Repetitive output still finds an overlap here; Chord's bounded candidate search can give up on other inputs
        // and then writes one window.
        let repetitive = drive(limits(None, Some(50.0), Some(OutputRetain::Tail))).await;
        repetitive.step(output("y\n".repeat(50))).await;
        let repeated = repetitive.step(output("z\n".into())).await;
        let outputs: Vec<JsonValue> = repeated.into_iter().filter(is_output).collect();
        assert_eq!(
            outputs,
            vec![
                json!(["t", output_path(), 2]),
                json!(["a", output_path(), "z\n"]),
            ]
        );
        repetitive.finish().await;
        repetitive.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn diffs_details_leaf_by_leaf_and_appends_diagnostics() {
        let run = drive(ToolOutputLimits::default()).await;
        let details_path = json!(["tools", 0, "details"]);
        assert_eq!(
            run.step(details(json!({ "step": 1, "log": "a" }))).await,
            vec![json!(["s", details_path, { "step": 1, "log": "a" }])]
        );
        let ops = run.step(details(json!({ "step": 2, "log": "ab" }))).await;
        assert_contains_all(
            &ops,
            &[
                json!(["s", ["tools", 0, "details", "step"], 2]),
                json!(["a", ["tools", 0, "details", "log"], "b"]),
            ],
        );
        assert_eq!(
            run.step(details(json!({ "step": 2 }))).await,
            vec![json!(["d", ["tools", 0, "details", "log"]])]
        );
        let diagnostics = json!(["tools", 0, "diagnostics"]);
        let first = json!({ "severity": "info", "message": "first" });
        let second = json!({ "severity": "warn", "message": "second" });
        assert_eq!(
            run.step(diagnostic(first.clone())).await,
            vec![json!(["s", diagnostics, [first]])]
        );
        assert_eq!(
            run.step(diagnostic(second.clone())).await,
            vec![json!(["p", diagnostics, 1, 0, [second]])]
        );
        // Settlement moves everything into the result entry and keeps the slot small.
        let finished = run.finish().await;
        let settled = finished.first().expect("the settlement commit");
        assert_contains_all(
            settled,
            &[
                json!(["s", ["tools", 0, "status"], "done"]),
                json!(["d", details_path]),
                json!(["d", diagnostics]),
            ],
        );
        run.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn streams_partial_text_as_appends() {
        let setup = chat_setup(RegisterFauxProviderOptions {
            tokens_per_second: Some(400.0),
            token_size: Some(FauxTokenSize {
                min: Some(4.0),
                max: Some(4.0),
            }),
            ..RegisterFauxProviderOptions::default()
        });
        setup.faux.set_responses(vec![
            faux_assistant_message(
                faux_text("word ".repeat(250)),
                FauxAssistantMessageOptions::default(),
            )
            .into(),
        ]);
        let OpenedChat { harness, root } = open(Arc::new(MemoryStorage::new()), &setup).await;
        let commits = follow_live(harness.as_ref());
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let commits = commits.lock().clone();
        let partials = &commits[2..commits.len() - 1];
        assert!(partials.len() > 2, "{commits:?}");
        assert_matches(
            &JsonValue::Array(partials[0].clone()),
            &json!([["s", ["generation", "message"], ANY_OBJECT]]),
        );
        for ops in &partials[1..] {
            assert_matches(
                &JsonValue::Array(ops.clone()),
                &json!([[
                    "a",
                    ["generation", "message", "content", 0, "text"],
                    ANY_STRING
                ]]),
            );
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stores_a_complete_base_exactly_in_the_commits_where_nothing_runs() {
        // Storage that remembers whether each commit wrote pi.live as a base or a delta.
        let written: Arc<Mutex<Vec<(Seq, &'static str)>>> = Arc::default();
        let live_id: Arc<Mutex<Option<DocumentId>>> = Arc::default();
        let storage = Arc::new(RecordingStorage {
            memory: MemoryStorage::new(),
            written: written.clone(),
            live_id: live_id.clone(),
        });
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        for name in ["first", "second"] {
            add_tool(
                &setup.registry,
                define_tool(registration(
                    name,
                    name,
                    Arc::new(move |_args, api, _call_context| {
                        async move {
                            api.output(OutputChunk::Text(&format!("{name} output\n")), None)?;
                            tokio::time::sleep(Duration::from_millis(150)).await;
                            api.output(OutputChunk::Text(&format!("{name} more\n")), None)?;
                            Ok(ToolReturn::Result(ToolExecutionResult::default()))
                        }
                        .boxed()
                    }),
                )),
                None,
            );
        }
        setup.faux.set_responses(vec![
            calls(&[("first", "a"), ("second", "b")]).into(),
            done().into(),
        ]);
        setup.settings.lock().tool_execution = Some(ToolExecutionMode::Sequential);
        // Store deferred progress within each tool's run, so running slots reach Storage as deltas.
        setup.settings.lock().progress = Some(PartialProgressPolicy {
            persist_within_ms: Some(50.0),
            ..Default::default()
        });
        let OpenedChat { harness, root } = open(storage, &setup).await;
        let values: Arc<Mutex<HashMap<Seq, LiveState>>> = Arc::default();
        {
            let values = values.clone();
            harness.observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
                for change in document_changes(publication) {
                    let record = match &change {
                        DocumentCommitChange::Change { record, .. }
                        | DocumentCommitChange::Retire { record, .. }
                        | DocumentCommitChange::Copy { record, .. } => record,
                    };
                    if record.kind != "pi.live" {
                        continue;
                    }
                    *live_id.lock() = Some(record.id);
                    if let DocumentCommitChange::Change { value, .. } = &change {
                        values.lock().insert(
                            publication.seq,
                            serde_json::from_value(value.to_value())
                                .expect("pi.live reads as LiveState"),
                        );
                    }
                }
            })));
        }
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let nothing_runs = |value: &LiveState| {
            value.generation.is_none()
                && !value
                    .tools
                    .iter()
                    .flatten()
                    .any(|slot| slot.progress.status == SlotStatus::Running)
        };
        let values = values.lock().clone();
        let kinds: Vec<&'static str> = written
            .lock()
            .iter()
            .map(|(seq, kind)| {
                assert_eq!(
                    *kind == "base",
                    nothing_runs(values.get(seq).expect("a pi.live value at this seq"))
                );
                *kind
            })
            .collect();
        // Bases at the handover, after each sequential tool, after the round, and when the run ends.
        assert!(
            kinds.iter().filter(|kind| **kind == "base").count() >= 5,
            "{kinds:?}"
        );
        assert!(kinds.contains(&"delta"));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn starts_calls_the_request_did_not_offer_as_flagged_tasks_and_marks_a_faulted_tool_s_slot_done_without_an_entry()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(
            &setup.registry,
            define_tool(registration(
                "bad",
                "bad",
                // Not strict JSON: the result commit throws and the scheduler faults the task.
                Arc::new(|_args, _api, _call_context| {
                    async {
                        let mut deep = json!(1);
                        for _ in 0..=pi_js::depth::MAX_DEPTH {
                            deep = json!([deep]);
                        }
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: Some(Vec::new().into()),
                            details: Some(json!({ "fn": deep })),
                            ..ToolExecutionResult::default()
                        }))
                    }
                    .boxed()
                }),
            )),
            None,
        );
        setup.faux.set_responses(vec![
            calls(&[("ghost", "g"), ("bad", "b")]).into(),
            done().into(),
        ]);
        let OpenedChat { harness, root } = open(Arc::new(MemoryStorage::new()), &setup).await;
        let commits = observe_live(harness.as_ref());
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let commits = commits.lock().clone();
        let handover = commits
            .iter()
            .find(|ops| ops.iter().any(|op| op[0] == "s" && op[1][0] == "tools"))
            .expect("the handover commit");
        // #11043: an unoffered call gets a task too, flagged on its slot.
        let expected = json!([
            "s",
            ["tools"],
            [
                { "callId": "g", "name": "ghost", "taskId": ANY_NUMBER, "status": "pending", "unoffered": true },
                { "callId": "b", "name": "bad", "taskId": ANY_NUMBER, "status": "pending" },
            ],
        ]);
        assert!(
            handover.iter().any(|op| matches(op, &expected)),
            "expected {handover:?} to contain {expected}"
        );
        // The fault cleanup writes only the status.
        assert!(
            commits.contains(&vec![json!(["s", ["tools", 1, "status"], "done"])]),
            "{commits:?}"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn commits_the_tool_calling_answer_its_tool_tasks_the_generation_s_wait_and_the_tool_round_in_one_commit()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, noop(), None);
        setup.faux.set_responses(vec![
            calls(&[("noop", "a"), ("noop", "b")]).into(),
            done().into(),
        ]);
        let OpenedChat { harness, root } = open(Arc::new(MemoryStorage::new()), &setup).await;
        let handover: Arc<Mutex<Option<CommitPublication>>> = Arc::default();
        {
            let handover = handover.clone();
            harness.observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
                for change in document_values(publication) {
                    if let DocumentCommitChange::Change { record, value, .. } = &change
                        && record.kind == "pi.live"
                        && value
                            .get("tools")
                            .and_then(Json::as_array)
                            .is_some_and(|tools| tools.len() == 2)
                    {
                        handover.lock().get_or_insert_with(|| publication.clone());
                    }
                }
            })));
        }
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let handover = handover.lock().clone().expect("the handover commit");
        let mut kinds: Vec<String> = handover
            .changes
            .iter()
            .filter_map(|change| match change {
                CommitChange::Table(TableCommitChange::Entry { value }) => Some(value.kind.clone()),
                CommitChange::Table(TableCommitChange::Task { value }) => Some(value.kind.clone()),
                _ => None,
            })
            .collect();
        kinds.sort();
        assert_eq!(
            kinds,
            vec!["pi.assistant", "pi.generation", "pi.tool", "pi.tool"]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn writes_an_aborted_tool_s_slot_with_field_level_ops() {
        let run = drive(ToolOutputLimits::default()).await;
        run.step(output("partial\n".into())).await;
        run.step(details(json!({ "n": 1 }))).await;
        let task_id = live(run.harness.as_ref())
            .await
            .and_then(|live| live.tools?.first()?.task_id)
            .expect("the slot's task");
        let before = run.commit_count();
        run.harness.abort_task(task_id, &context()).await.unwrap();
        let is_abort_commit = |ops: &[JsonValue]| {
            ops.iter()
                .any(|op| op[0] == "s" && op[1] == json!(["tools", 0, "status"]))
        };
        {
            let commits = run.commits.clone();
            wait_for(
                move || {
                    commits.lock()[before..]
                        .iter()
                        .any(|ops| is_abort_commit(ops))
                },
                None,
            )
            .await;
        }
        let abort_commit = run.commits.lock()[before..]
            .iter()
            .find(|ops| is_abort_commit(ops))
            .cloned()
            .unwrap();
        assert_contains_all(
            &abort_commit,
            &[
                json!(["s", ["tools", 0, "status"], "done"]),
                json!(["s", ["tools", 0, "entry"], ANY_NUMBER]),
                json!(["d", output_path()]),
                json!(["d", ["tools", 0, "details"]]),
            ],
        );
        assert_eq!(abort_commit.len(), 4, "{abort_commit:?}");
        run.harness.close(&context()).await.unwrap();
    }

    #[test]
    fn keeps_a_complete_base_exactly_while_nothing_runs() {
        let base = |value: JsonValue| {
            (LIVE_DOC.definition.checkpoint_when)(
                &Json::from(value),
                &[],
                CheckpointInfo {
                    deltas_since_base: 1000,
                },
            )
            .unwrap()
        };
        let slot = |status: &str| json!({ "callId": "c", "name": "n", "status": status });
        let run = json!({ "taskId": 1, "inputs": [], "turns": 0 });
        assert!(base(json!({})));
        assert!(!base(json!({ "run": run, "generation": { "attempt": 1 } })));
        assert!(base(
            json!({ "run": run, "tools": [slot("pending"), slot("done")] })
        ));
        assert!(!base(
            json!({ "run": run, "tools": [slot("done"), slot("running")] })
        ));
        assert!(base(json!({ "run": run })));
    }
}
