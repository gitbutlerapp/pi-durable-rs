//! `onRunEnd`: every run's end, however it ended, once, after the commit that ended it, by the process that published
//! that commit.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs::entries::USER_ENTRY;
use pi_durable_rs::harness::define::{define_extension, hook, hook_task};
use pi_durable_rs::harness::generation::GENERATION_TASK;
use pi_durable_rs::harness::harness::harness_impl;
use pi_durable_rs::harness::live::{LIVE_DOC, RunFailureReason};
use pi_durable_rs::harness::types::{
    AfterFailedRun, AgentChange, AnyTask, Conversation, ConversationStreamOptions, Extension,
    ExtensionsChange, GenerationHooks, Harness, HarnessModels, HarnessOptions, HarnessSettings,
    HarnessSettingsSource, HookTasks, ModelRef, PartialRetryPolicy, RootOptions, RunCut, RunEnd,
    RunSummary, RunSummaryReason, ToolRegistration, ToolReturn, YieldHookResult,
};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable_rs::tasks::define_task;
use pi_durable_rs::types::{
    CommitChange, CommitPublication, CommitResult, ConversationId, ConversationQuery,
    ConversationRecord, CreatableTask, Cursor, DocArgs, DocumentAddress, DocumentPoint,
    DocumentQuery, DocumentRecord, EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker, Page,
    PhaseHandler, ScanOrder, Seq, Session, SessionEnd, Storage, StorageWrite, StoredDocument,
    StoredEntry, SubmissionCreate, SubmissionId, SubmissionQuery, SubmissionRecord,
    SubmissionStatus, TableCommitChange, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership,
    TaskQuery, TaskRecord, Tx,
};
use pi_durable_rs_ai::providers::faux::{
    FauxDeferredOptions, FauxResponseStep, RegisterFauxProviderOptions,
};
use pi_durable_rs_ai::types::{DeferredOption, UserMessageContent};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::Json;
use pi_durable_rs_js::AbortReason;
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat, text_of, unanswered, wait_for,
};
use crate::harness_generation::generation::{invalid_final_stream, with_models, with_stream};
use crate::harness_inbox::{
    Advance, answer, calls, failure, gated, input, json_of, open, open_on, run_task, setup, submit,
    tool, tool_result,
};
use crate::harness_restart_failure::{CancelDeferred, OverridingModels};
use crate::harness_turn_limit::{Killable, Killed, open_killable};
use crate::session_support::{assert_match_object, context, flush, message, plain_error, started};
use crate::task_support::{Deferred, aborted, aborted_without_reason, completed, deferred};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

/// Every call of an `onRunEnd` hook: the end and the conversation it was about.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<(RunEnd, ConversationId)>>>);

impl Seen {
    fn push(&self, end: RunEnd, conversation_id: ConversationId) {
        self.0.lock().push((end, conversation_id));
    }

    fn calls(&self) -> Vec<(RunEnd, ConversationId)> {
        self.0.lock().clone()
    }

    fn ends(&self) -> Vec<RunEnd> {
        self.0.lock().iter().map(|(end, _)| end.clone()).collect()
    }

    fn len(&self) -> usize {
        self.0.lock().len()
    }

    /// The task ID of the `index`th end, for ends whose task ID a test does not know.
    fn task_id(&self, index: usize) -> TaskId {
        self.0.lock()[index].0.task_id()
    }
}

/// Lines in the order things happened.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn push(&self, line: impl Into<String>) {
        self.0.lock().push(line.into());
    }

    fn lines(&self) -> Vec<String> {
        self.0.lock().clone()
    }
}

/// `end.reason`: the summary's for an answered run, `runFailure`'s otherwise.
fn reason_of(end: &RunEnd) -> String {
    json_of(end)["reason"]
        .as_str()
        .expect("a reason")
        .to_owned()
}

fn first_of(end: &RunEnd) -> Option<EntryId> {
    match end {
        RunEnd::Answered { summary, .. } => Some(summary.first),
        RunEnd::Unanswered { first, .. } => *first,
    }
}

fn last_of(end: &RunEnd) -> Option<EntryId> {
    match end {
        RunEnd::Answered { summary, .. } => Some(summary.last),
        RunEnd::Unanswered { last, .. } => *last,
    }
}

fn answered(
    reason: RunSummaryReason,
    task_id: TaskId,
    first: EntryId,
    answer: EntryId,
    last: EntryId,
    cut: Option<RunCut>,
) -> RunEnd {
    RunEnd::Answered {
        summary: RunSummary {
            reason,
            first,
            answer,
            last,
        },
        task_id,
        cut,
    }
}

fn not_answered(
    reason: RunFailureReason,
    detail: Option<&str>,
    task_id: TaskId,
    first: Option<EntryId>,
    last: Option<EntryId>,
) -> RunEnd {
    RunEnd::Unanswered {
        reason,
        detail: detail.map(str::to_owned),
        task_id,
        first,
        last,
    }
}

fn install(setup: &ChatSetup, extension: Extension) {
    setup
        .registry
        .install(Arc::new(define_extension(extension)))
        .unwrap();
}

/// An extension of `tasks`, `tools`, and generation `hooks`.
fn extension(
    name: &str,
    tasks: Vec<AnyTask>,
    tools: Vec<ToolRegistration>,
    hooks: GenerationHooks,
) -> Extension {
    let mut extension = Extension::new(name);
    if !tasks.is_empty() {
        extension.tasks = Some(tasks);
    }
    if !tools.is_empty() {
        extension.tools = Some(tools);
    }
    extension.hooks = Some(Vec::from([hook(&GENERATION_TASK, hooks)]));
    extension
}

/// An extension whose `onRunEnd` hook records each call in `seen` and, with `log`, `end <reason>` (and `request` for
/// each request, from `beforeRequest`), so a test sees the order of runs' requests and ends.
fn observer(seen: &Seen, log: Option<&Log>, name: &str) -> Extension {
    let (requests, ends, seen) = (log.cloned(), log.cloned(), seen.clone());
    extension(
        name,
        Vec::new(),
        Vec::new(),
        GenerationHooks {
            before_request: Some(Arc::new(move |_request, _api, _context| {
                if let Some(log) = &requests {
                    log.push("request");
                }
                async { Ok(None) }.boxed()
            })),
            on_run_end: Some(Arc::new(move |end, api, _context| {
                if let Some(log) = &ends {
                    log.push(format!("end {}", reason_of(&end)));
                }
                seen.push(end, api.conversation_id());
                async { Ok(()) }.boxed()
            })),
            ..GenerationHooks::default()
        },
    )
}

/// A chat setup with `observer(seen, log)` installed.
fn observed(seen: &Seen, log: Option<&Log>) -> ChatSetup {
    let setup = setup();
    install(&setup, observer(seen, log, "observer"));
    setup
}

/// `pi.live` as JSON; `{}` when absent.
async fn live(harness: &dyn Harness, conversation_id: ConversationId) -> JsonValue {
    crate::harness_inbox::live(harness, conversation_id)
        .await
        .unwrap_or_else(|| json!({}))
}

/// Wait until `pi.live` satisfies `check`.
async fn live_until(
    harness: &Arc<dyn Harness>,
    conversation_id: ConversationId,
    check: fn(&JsonValue) -> bool,
) {
    let harness = harness.clone();
    wait_for(
        move || -> BoxFuture<'static, bool> {
            let harness = harness.clone();
            async move { check(&live(harness.as_ref(), conversation_id).await) }.boxed()
        },
        None,
    )
    .await;
}

async fn entries(conversation: &dyn Conversation) -> Vec<EntryRecord> {
    all_entries(conversation, None).await.unwrap()
}

/// The newest entry of `kind`.
fn newest(entries: &[EntryRecord], kind: &str) -> EntryId {
    entries
        .iter()
        .rev()
        .find(|entry| entry.kind == kind)
        .expect("an entry of the kind")
        .id
}

/// `harness.commit(change, context)`.
async fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> T {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
        .await
        .unwrap()
}

/// The newest generation task of a conversation, by ID.
async fn newest_generation(harness: &dyn Harness, conversation_id: ConversationId) -> TaskId {
    let query: TaskQuery = serde_json::from_value(json!({
        "conversationId": conversation_id,
        "kind": GENERATION_TASK.name(),
    }))
    .unwrap();
    let page = harness_commit(harness, move |tx| tx.scan_tasks(query, 100, None)).await;
    page.items
        .iter()
        .map(|record| record.id)
        .max()
        .expect("a generation")
}

/// A tool that finishes at once, with `control` when given.
fn noop(name: &str, control: Option<JsonValue>) -> ToolRegistration {
    let mut result = json!({ "output": [{ "type": "text", "text": format!("{name} done") }] });
    if let Some(control) = control {
        result["control"] = control;
    }
    tool(
        name,
        name,
        Arc::new(move |_, _, _| {
            let result = tool_result(result.clone());
            async move { Ok(ToolReturn::Result(result)) }.boxed()
        }),
    )
}

fn terminating() -> Option<JsonValue> {
    Some(json!({ "terminate": true }))
}

fn handing_off() -> Option<JsonValue> {
    Some(json!({ "handoff": "fresh start" }))
}

/// A tool that runs until `gate` opens or its call is aborted, telling `started` when it starts.
fn holding(gate: &Deferred, started: &Deferred) -> ToolRegistration {
    let (gate, started) = (gate.promise.clone(), started.clone());
    tool(
        "hold",
        "Waits",
        Arc::new(move |_, _, call_context| {
            let (gate, started) = (gate.clone(), started.clone());
            async move {
                started.resolve(());
                let signal = call_context.abort_signal().expect("a signal").clone();
                tokio::select! {
                    opened = gate => opened?,
                    rejected = aborted::<()>(signal) => rejected?,
                }
                Ok(ToolReturn::Result(tool_result(json!({ "output": [] }))))
            }
            .boxed()
        }),
    )
}

type JsonPhase = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// A task named `name` whose `run` phase is `run` and that aborts at once.
fn json_task(name: &str, run: JsonPhase) -> JsonTask {
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases: [("run".to_owned(), run)].into_iter().collect(),
        abort: Arc::new(|_task, runtime, ctx| {
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async { Ok(Some(aborted_without_reason())) }.boxed()
                        }),
                        &ctx,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// A task that completes once `gate` opens (or ends aborted), telling `started` when it runs.
fn gate_task(gate: &Deferred, started: Option<&Deferred>) -> JsonTask {
    let (gate, started) = (gate.promise.clone(), started.cloned());
    json_task(
        "test.gate",
        Arc::new(move |_task, runtime, ctx| {
            let (gate, started) = (gate.clone(), started.clone());
            async move {
                if let Some(started) = started {
                    started.resolve(());
                }
                tokio::select! {
                    opened = gate => opened?,
                    rejected = aborted::<()>(runtime.signal()) => rejected?,
                }
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async { Ok(Some(completed(JsonValue::Null))) }.boxed()
                        }),
                        &ctx,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    )
}

/// `hookTask(task, null)`.
fn tasks_of(task: &JsonTask) -> Result<Option<HookTasks>, AbortReason> {
    Ok(Some(HookTasks {
        tasks: Vec::from([hook_task(task.clone(), JsonValue::Null).map_err(AbortReason::error)?]),
    }))
}

fn call(name: &str, id: &str) -> FauxResponseStep {
    calls(&[(name, id)]).into()
}

fn done(text: &str) -> FauxResponseStep {
    answer(text).into()
}

async fn set_agent(conversation: &dyn Conversation, change: AgentChange) {
    conversation.configure(change, &context()).await.unwrap();
}

fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-run-end-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

/// A future that is pending once, waking itself, then resolves: a rejection after the call returned.
async fn later() {
    let mut polled = false;
    std::future::poll_fn(|cx| {
        if polled {
            return Poll::Ready(());
        }
        polled = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// Whether a storage call stores a run's end: an input settled `done`.
fn ending(batches: &[Vec<StorageWrite>]) -> bool {
    batches.iter().flatten().any(|write| {
        matches!(write, StorageWrite::Submission { value } if value.status == SubmissionStatus::Done)
    })
}

/// Whether a publication settles an input `done`.
fn publishes_an_end(publication: &CommitPublication) -> bool {
    publication.changes.iter().any(|change| {
        matches!(
            change,
            CommitChange::Table(TableCommitChange::Submission { value })
                if value.status == SubmissionStatus::Done
        )
    })
}

/// Where the storage call that stores a run's end fails.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fail {
    /// Before storing anything.
    Before,
    /// After storing it, and after `gate` opens.
    After,
}

/// A storage whose call that stores a run's end waits at `gate` once stored (the receipt, before the Session publishes
/// it), telling `stored`; `fail` makes that call fail before or after storing.
struct EndingStorage {
    inner: Arc<dyn Storage>,
    gate: Option<Deferred>,
    stored: Deferred,
    fail: Option<Fail>,
}

#[async_trait]
impl Storage for EndingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        if !ending(batches) {
            return self.inner.commit(batches, receive, commit_context).await;
        }
        if self.fail == Some(Fail::Before) {
            return Err(plain_error("storage failed"));
        }
        let receipt = self.inner.commit(batches, receive, commit_context).await?;
        self.stored.resolve(());
        if let Some(gate) = &self.gate {
            gate.promise.clone().await?;
        }
        if self.fail == Some(Fail::After) {
            return Err(plain_error("storage failed"));
        }
        Ok(receipt)
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.inner.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.inner
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry_in(conversation_id, id, call_context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.inner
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
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.inner.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.inner
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.inner
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.inner.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: pi_durable_rs::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.inner.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.inner
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.inner.close(close_context).await
    }
}

/// A chat over [`EndingStorage`], and the order of the ending commit's publication: `published <calls so far>` when an
/// `observeCommits()` observer gets it.
struct GatedChat {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    storage: Arc<EndingStorage>,
    gate: Deferred,
    stored: Deferred,
    order: Log,
}

/// A chat over SQLite at `path` whose storage call that stores the run's end waits at `gate` once stored, telling
/// `stored`; `fail` makes that call fail before or after storing. `order` counts the calls `seen` got.
async fn gated_chat(
    path: &std::path::Path,
    setup: &ChatSetup,
    seen: &Seen,
    fail: Option<Fail>,
) -> GatedChat {
    let inner: Arc<dyn Storage> = Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .unwrap(),
    );
    let (gate, stored) = (deferred(), deferred());
    let storage = Arc::new(EndingStorage {
        inner,
        gate: Some(gate.clone()),
        stored: stored.clone(),
        fail,
    });
    let opened = open_chat(storage.clone(), setup, OpenChatOptions::default())
        .await
        .unwrap();
    let order = Log::default();
    let (published, counted) = (order.clone(), seen.clone());
    opened
        .harness
        .observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
            if publishes_an_end(publication) {
                published.push(format!("published {}", counted.len()));
            }
        })));
    GatedChat {
        harness: opened.harness,
        root: opened.root,
        storage,
        gate,
        stored,
        order,
    }
}

/// An observer recording each call's end and whether its context was already aborted.
fn recording(seen: &Seen, aborts: &Arc<Mutex<Vec<bool>>>) -> Extension {
    let (seen, aborts) = (seen.clone(), aborts.clone());
    extension(
        "observer",
        Vec::new(),
        Vec::new(),
        GenerationHooks {
            on_run_end: Some(Arc::new(move |end, api, hook_context| {
                seen.push(end, api.conversation_id());
                aborts.lock().push(is_aborted(&hook_context));
                async { Ok(()) }.boxed()
            })),
            ..GenerationHooks::default()
        },
    )
}

fn is_aborted(hook_context: &Context) -> bool {
    hook_context
        .abort_signal()
        .expect("a hook's context has a signal")
        .aborted()
}

/// The JSON of each report info.
fn infos(setup: &ChatSetup) -> Vec<JsonValue> {
    setup.infos.lock().iter().map(json_of).collect()
}

fn reports(setup: &ChatSetup) -> Vec<String> {
    setup.reports.lock().iter().map(message).collect()
}

fn extension_error(extension: &str, conversation_id: ConversationId) -> JsonValue {
    json!({ "kind": "extension_error", "extension": extension, "conversationId": conversation_id })
}

fn status_of(settled: &impl serde::Serialize) -> JsonValue {
    json_of(settled)["status"].clone()
}

mod onrunend_runs_that_answer {
    use super::*;

    #[tokio::test]
    async fn is_called_once_for_an_answer_before_the_waits_its_commit_resolves_continue() {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        setup.faux.set_responses(Vec::from([done("hello")]));
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("hi")).await;
        submission.wait(&context()).await.unwrap();
        assert_eq!(seen.len(), 1);
        let task_id = newest_generation(harness.as_ref(), root.id()).await;
        let all = entries(root.as_ref()).await;
        let (user, answer) = (all[0].id, all[1].id);
        assert_eq!(
            seen.calls(),
            [(
                answered(
                    RunSummaryReason::Answer,
                    task_id,
                    user,
                    answer,
                    answer,
                    None
                ),
                root.id()
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_the_run_s_first_entry_and_its_last_generation_after_tool_rounds() {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        install(
            &setup,
            extension(
                "tools",
                Vec::new(),
                Vec::from([noop("noop", None)]),
                GenerationHooks::default(),
            ),
        );
        setup.faux.set_responses(Vec::from([
            call("noop", "c1"),
            call("noop", "c2"),
            done("done"),
        ]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("go"))
            .await
            .wait(&context())
            .await
            .unwrap();
        let all = entries(root.as_ref()).await;
        let answer = newest(&all, "pi.assistant");
        assert_eq!(
            seen.ends(),
            [answered(
                RunSummaryReason::Answer,
                newest_generation(harness.as_ref(), root.id()).await,
                all[0].id,
                answer,
                answer,
                None
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn is_called_for_a_round_whose_calls_all_asked_to_terminate_with_its_newest_result_as_the_last_entry()
     {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        install(
            &setup,
            extension(
                "tools",
                Vec::new(),
                Vec::from([noop("stop", terminating())]),
                GenerationHooks::default(),
            ),
        );
        setup.faux.set_responses(Vec::from([call("stop", "c1")]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("go"))
            .await
            .wait(&context())
            .await
            .unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            seen.ends(),
            [answered(
                RunSummaryReason::Terminate,
                seen.task_id(0),
                all[0].id,
                newest(&all, "pi.assistant"),
                newest(&all, "pi.tool-result"),
                None
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn is_called_once_for_a_round_an_aftertools_task_ended_with_its_handoff_s_reset_as_the_last_entry()
     {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let terminate = json_task(
            "test.terminate",
            Arc::new(|_task, runtime, ctx| {
                async move {
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async { Ok(Some(completed(json!({ "terminate": true })))) }.boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        let requested = terminate.clone();
        install(
            &setup,
            extension(
                "terminating",
                Vec::from([AnyTask::new(terminate)]),
                Vec::from([noop("handoff", handing_off())]),
                GenerationHooks {
                    after_tools: Some(Arc::new(move |_answer, _results, _api, _context| {
                        let requested = requested.clone();
                        async move { tasks_of(&requested) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(Vec::from([call("handoff", "c1")]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("go"))
            .await
            .wait(&context())
            .await
            .unwrap();
        let all = entries(root.as_ref()).await;
        let last = all.last().unwrap();
        assert_eq!(last.kind, "pi.reset");
        assert_eq!(
            seen.ends(),
            [answered(
                RunSummaryReason::Terminate,
                seen.task_id(0),
                all[0].id,
                newest(&all, "pi.assistant"),
                last.id,
                None
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    /// A run that answers, or ends in a `terminate` round, and then runs an after-run task until it is let go.
    async fn ends_after_its_after_run_task(terminating_round: bool) {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let gate = deferred();
        let task = gate_task(&gate, None);
        let requested = task.clone();
        install(
            &setup,
            extension(
                "after-run",
                Vec::from([AnyTask::new(task)]),
                Vec::from([noop("stop", terminating())]),
                GenerationHooks {
                    after_run: Some(Arc::new(move |_run, _api, _context| {
                        let requested = requested.clone();
                        async move { tasks_of(&requested) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(Vec::from([if terminating_round {
            call("stop", "c1")
        } else {
            done("answer")
        }]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("go"))
            .await
            .wait(&context())
            .await
            .unwrap();
        live_until(&harness, root.id(), |live| {
            !live["run"]["afterRun"]["tasks"].is_null()
        })
        .await;
        // Answered, its inputs settled: the run goes on until its after-run tasks end.
        assert_eq!(seen.ends(), []);
        gate.resolve(());
        root.wait_for_idle(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        let answer = newest(&all, "pi.assistant");
        let (reason, last) = if terminating_round {
            (RunSummaryReason::Terminate, newest(&all, "pi.tool-result"))
        } else {
            (RunSummaryReason::Answer, answer)
        };
        assert_eq!(
            seen.ends(),
            [answered(
                reason,
                seen.task_id(0),
                all[0].id,
                answer,
                last,
                None
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn is_called_once_an_answered_run_s_after_run_tasks_end_not_at_its_answer_with_the_summary_it_answered_with()
     {
        ends_after_its_after_run_task(false).await;
    }

    #[tokio::test]
    async fn is_called_once_a_terminate_round_s_after_run_tasks_end_not_at_its_answer_with_the_summary_it_ended_with()
     {
        ends_after_its_after_run_task(true).await;
    }

    #[tokio::test]
    async fn is_called_once_onyield_tasks_let_the_answer_stand() {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let gate = deferred();
        let task = gate_task(&gate, None);
        let requested = task.clone();
        install(
            &setup,
            extension(
                "reviewer",
                Vec::from([AnyTask::new(task)]),
                Vec::new(),
                GenerationHooks {
                    on_yield: Some(Arc::new(move |_answer, _api, _context| {
                        let requested = requested.clone();
                        async move {
                            Ok(Some(YieldHookResult::Tasks {
                                tasks: tasks_of(&requested)?.unwrap().tasks,
                            }))
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(Vec::from([done("answer")]));
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("go")).await;
        live_until(&harness, root.id(), |live| !live["run"]["yield"].is_null()).await;
        assert_eq!(seen.ends(), []);
        gate.resolve(());
        submission.wait(&context()).await.unwrap();
        let ends = seen.ends();
        assert_eq!(ends.len(), 1);
        assert!(
            matches!(
                &ends[0],
                RunEnd::Answered {
                    summary: RunSummary {
                        reason: RunSummaryReason::Answer,
                        ..
                    },
                    cut: None,
                    ..
                }
            ),
            "{ends:?}"
        );
        harness.close(&context()).await.unwrap();
    }

    /// When the generation of a run that answered faults: in `finish` with no work of its own (`None`) or with a child
    /// running (`Finish`), the same with the run held by an earlier version, which kept no summary, or in `drain`, with
    /// a child of an after-run task running.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum FaultStage {
        None,
        Finish,
        Drain,
        FinishHeldByAnEarlierVersion,
    }

    /// Whether the settings are read for a boundary's queue modes, as the final boundary of a run's end commit reads
    /// them. Other readers, such as the document sweep of every commit, read the same settings source.
    fn read_for_a_boundary() -> bool {
        std::backtrace::Backtrace::force_capture()
            .to_string()
            .contains("queue_modes")
    }

    /// A chat whose settings panic once, at the first read for a boundary's queue modes after `fail` is set. A Rust
    /// settings source cannot throw, and the generation counts a panic in its phase as a throw, so its end commit
    /// faults it.
    async fn open_with_failing_settings(
        setup: &ChatSetup,
        fail: &Arc<AtomicBool>,
    ) -> (Arc<dyn Harness>, Arc<dyn Conversation>) {
        let (reports, infos) = (setup.reports.clone(), setup.infos.clone());
        let fail = fail.clone();
        let harness = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(setup.models.clone()),
                identity: None,
                registry: setup.registry.clone(),
                settings: Some(HarnessSettingsSource::Current(Arc::new(move || {
                    if fail.load(Ordering::SeqCst) && read_for_a_boundary() {
                        fail.store(false, Ordering::SeqCst);
                        panic!("settings failed");
                    }
                    Some(HarnessSettings::default())
                }))),
                env: None,
                conversation_created: None,
                now: None,
                set_timer: None,
                on_wake: None,
                on_report: Some(Arc::new(move |report| {
                    reports.lock().push(report.error);
                    infos.lock().push(report.info);
                    Ok(())
                })),
                read_only: None,
            },
            &context(),
        )
        .await
        .unwrap();
        let root = harness
            .root(
                &context(),
                Some(RootOptions {
                    agent: Some(AgentChange {
                        model: Some(Some(ModelRef::new("faux", "faux-1"))),
                        ..AgentChange::default()
                    }),
                    init: None,
                }),
            )
            .await
            .unwrap();
        (harness, root)
    }

    async fn faulted_while_its_work_is_live(stage: FaultStage) {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let started = deferred();
        // Owned by the generation, so its fault holds as `completing` until this is aborted.
        let reach = started.clone();
        let child = json_task(
            "test.child",
            Arc::new(move |_task, runtime, _ctx| {
                reach.resolve(());
                aborted::<()>(runtime.signal()).boxed()
            }),
        );
        // An after-run task that starts a child of the generation before it completes.
        let (spawned, waiting) = (child.clone(), started.clone());
        let spawning = json_task(
            "test.spawning",
            Arc::new(move |task, runtime, ctx| {
                let (child, started) = (spawned.clone(), waiting.clone());
                async move {
                    let owner = task.owner.expect("an owner task");
                    runtime
                        .commit(
                            Box::new(move |tx, _current| {
                                async move {
                                    tx.create_task(
                                        &child,
                                        JsonValue::Null,
                                        TaskOptions::new(TaskOwnership::Task { task_id: owner }),
                                    )
                                    .await?;
                                    Ok(None)
                                }
                                .boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await?;
                    started.promise.clone().await?;
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async { Ok(Some(completed(JsonValue::Null))) }.boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        let fail = Arc::new(AtomicBool::new(false));
        let harness_slot: Arc<Mutex<Option<std::sync::Weak<dyn Harness>>>> = Arc::default();
        let (requested, owned, failing, slot, waiting) = (
            spawning.clone(),
            child.clone(),
            fail.clone(),
            harness_slot.clone(),
            started.clone(),
        );
        install(
            &setup,
            extension(
                "after-run",
                Vec::from([AnyTask::new(child), AnyTask::new(spawning)]),
                Vec::new(),
                GenerationHooks {
                    after_run: Some(Arc::new(move |_run, api, _context| {
                        let (requested, child, fail, started) = (
                            requested.clone(),
                            owned.clone(),
                            failing.clone(),
                            waiting.clone(),
                        );
                        let harness = slot.lock().clone().and_then(|weak| weak.upgrade());
                        async move {
                            if stage == FaultStage::Drain {
                                return tasks_of(&requested);
                            }
                            if stage != FaultStage::None {
                                let (task_id, conversation_id) =
                                    (api.task_id(), api.conversation_id());
                                harness_commit(harness.expect("the Harness").as_ref(), move |tx| {
                                    async move {
                                        tx.create_task(
                                            &child,
                                            JsonValue::Null,
                                            TaskOptions::new(TaskOwnership::Task { task_id }),
                                        )
                                        .await?;
                                        // An earlier version kept no summary in `pi.live.run.afterRun`.
                                        if stage == FaultStage::FinishHeldByAnEarlierVersion {
                                            tx.doc(
                                                &LIVE_DOC.erased(),
                                                DocArgs::owned(conversation_id),
                                                None,
                                            )
                                            .await?
                                            .at("run")
                                            .and_then(|run| run.at("afterRun"))
                                            .and_then(|after| after.delete("summary"))
                                            .map_err(AbortReason::error)?;
                                        }
                                        Ok(())
                                    }
                                    .boxed()
                                })
                                .await;
                                started.promise.clone().await?;
                            }
                            fail.store(true, Ordering::SeqCst);
                            Ok(None)
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(Vec::from([done("answer")]));
        let (harness, root) = open_with_failing_settings(&setup, &fail).await;
        *harness_slot.lock() = Some(Arc::downgrade(&harness));
        if stage == FaultStage::Drain {
            // The run's end commit, in `drain`, is the one that fails.
            let failing = fail.clone();
            harness.observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
                let draining = publication.changes.iter().any(|change| match change {
                    CommitChange::Table(TableCommitChange::Task { value }) => {
                        let state = &json_of(&**value)["state"];
                        value.kind == GENERATION_TASK.name()
                            && state["status"] == "running"
                            && state["checkpoint"]["phase"] == "drain"
                    }
                    _ => false,
                });
                if draining {
                    failing.store(true, Ordering::SeqCst);
                }
            })));
        }
        submit(root.as_ref(), input("go"))
            .await
            .wait(&context())
            .await
            .unwrap();
        root.wait_for_idle(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        let answer = newest(&all, "pi.assistant");
        // A held outcome keeps no checkpoint: a run held without a summary has nothing to tell its answer by.
        let expected = if stage == FaultStage::FinishHeldByAnEarlierVersion {
            not_answered(
                RunFailureReason::Faulted,
                Some("settings failed"),
                seen.task_id(0),
                Some(all[0].id),
                Some(answer),
            )
        } else {
            answered(
                RunSummaryReason::Answer,
                seen.task_id(0),
                all[0].id,
                answer,
                answer,
                Some(RunCut::Faulted),
            )
        };
        assert_eq!(seen.ends(), [expected]);
        assert_match_object(
            &JsonValue::Array(infos(&setup)),
            &json!([{ "kind": "task_faulted" }]),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_an_answered_run_whose_generation_faults_in_finish_with_no_work_of_its_own_as_answered_and_cut()
     {
        faulted_while_its_work_is_live(FaultStage::None).await;
    }

    #[tokio::test]
    async fn reports_an_answered_run_whose_generation_faults_in_finish_with_a_child_running_as_answered_and_cut()
     {
        faulted_while_its_work_is_live(FaultStage::Finish).await;
    }

    #[tokio::test]
    async fn reports_an_answered_run_whose_generation_faults_in_drain_with_a_child_of_an_after_run_task_running_as_answered_and_cut()
     {
        faulted_while_its_work_is_live(FaultStage::Drain).await;
    }

    #[tokio::test]
    async fn reports_an_answered_run_held_by_an_earlier_version_whose_generation_faults_in_finish_with_a_child_running_as_answered_and_cut()
     {
        faulted_while_its_work_is_live(FaultStage::FinishHeldByAnEarlierVersion).await;
    }

    /// Where Stop comes in a run that answered: while its `afterRun` hook runs (`finish`), while the tasks it asked for
    /// run (`drain`), or while its `onYield` tasks run (`yield`).
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum AbortStage {
        Finish,
        Drain,
        Yield,
    }

    async fn aborted_while_its_after_answer_tasks_run(stage: AbortStage) {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let (gate, started, asked) = (deferred(), deferred(), deferred());
        let task = gate_task(&gate, Some(&started));
        let requested = task.clone();
        let hooks = match stage {
            AbortStage::Yield => GenerationHooks {
                on_yield: Some(Arc::new(move |_answer, _api, _context| {
                    let requested = requested.clone();
                    async move {
                        Ok(Some(YieldHookResult::Tasks {
                            tasks: tasks_of(&requested)?.unwrap().tasks,
                        }))
                    }
                    .boxed()
                })),
                ..GenerationHooks::default()
            },
            AbortStage::Finish | AbortStage::Drain => {
                let asked = asked.clone();
                GenerationHooks {
                    after_run: Some(Arc::new(move |_run, _api, hook_context| {
                        let (requested, asked) = (requested.clone(), asked.clone());
                        async move {
                            asked.resolve(());
                            // In `finish`, the hook itself is under way when Stop comes.
                            if stage == AbortStage::Finish {
                                let signal = hook_context.abort_signal().unwrap().clone();
                                aborted::<()>(signal).await?;
                            }
                            tasks_of(&requested)
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                }
            }
        };
        install(
            &setup,
            extension(
                "after-answer",
                Vec::from([AnyTask::new(task)]),
                Vec::new(),
                hooks,
            ),
        );
        setup.faux.set_responses(Vec::from([done("answer")]));
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("go")).await;
        if stage == AbortStage::Finish {
            asked.promise.clone().await.unwrap();
        } else {
            started.promise.clone().await.unwrap();
        }
        root.abort(&context(), None).await.unwrap();
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "done"
        );
        let all = entries(root.as_ref()).await;
        let answer = newest(&all, "pi.assistant");
        assert_eq!(
            seen.ends(),
            [answered(
                RunSummaryReason::Answer,
                seen.task_id(0),
                all[0].id,
                answer,
                answer,
                Some(RunCut::Aborted)
            )]
        );
        assert_eq!(
            live(harness.as_ref(), root.id()).await.get("runFailure"),
            None
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_an_answered_run_aborted_while_its_after_run_hook_runs_as_answered_and_cut() {
        aborted_while_its_after_answer_tasks_run(AbortStage::Finish).await;
    }

    #[tokio::test]
    async fn reports_an_answered_run_aborted_while_the_tasks_its_after_run_hook_asked_for_run_as_answered_and_cut()
     {
        aborted_while_its_after_answer_tasks_run(AbortStage::Drain).await;
    }

    #[tokio::test]
    async fn reports_an_answered_run_aborted_while_its_onyield_tasks_run_as_answered_and_cut() {
        aborted_while_its_after_answer_tasks_run(AbortStage::Yield).await;
    }
}

mod onrunend_runs_that_end_without_an_answer {
    use super::*;

    #[tokio::test]
    async fn reports_a_model_error_with_runfailure_s_reason_and_detail_and_the_error_answer_as_the_last_entry()
     {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        setup
            .faux
            .set_responses(Vec::from([failure("Invalid request").into()]));
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("hi")).await;
        submission.wait(&context()).await.unwrap();
        let task_id = newest_generation(harness.as_ref(), root.id()).await;
        let all = entries(root.as_ref()).await;
        assert_eq!(
            seen.ends(),
            [not_answered(
                RunFailureReason::ModelError,
                Some("Invalid request"),
                task_id,
                Some(all[0].id),
                Some(all[1].id)
            )]
        );
        let failure = &live(harness.as_ref(), root.id()).await["runFailure"];
        assert_eq!(
            [&failure["reason"], &failure["detail"], &failure["taskId"]],
            [
                &json!("model_error"),
                &json!("Invalid request"),
                &json_of(&task_id)
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_missing_model() {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let (harness, root) = open(&setup).await;
        set_agent(
            root.as_ref(),
            AgentChange {
                model: Some(Some(ModelRef::new("faux", "gone"))),
                ..AgentChange::default()
            },
        )
        .await;
        submit(root.as_ref(), input("hi"))
            .await
            .wait(&context())
            .await
            .unwrap();
        let user = entries(root.as_ref()).await[0].id;
        assert_eq!(
            seen.ends(),
            [not_answered(
                RunFailureReason::NoModel,
                Some("Model faux/gone is not available"),
                seen.task_id(0),
                Some(user),
                Some(user)
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_continue_with_nothing_to_answer_which_has_no_first_entry() {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        setup.faux.set_responses(Vec::from([done("hello")]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("hi"))
            .await
            .wait(&context())
            .await
            .unwrap();
        submit(root.as_ref(), json!({ "type": "continue" }))
            .await
            .wait(&context())
            .await
            .unwrap();
        let answer = newest(&entries(root.as_ref()).await, "pi.assistant");
        let ends = seen.ends();
        assert_eq!(ends.len(), 2);
        assert!(matches!(ends[0], RunEnd::Answered { .. }), "{ends:?}");
        assert_eq!(
            ends[1],
            not_answered(
                RunFailureReason::NothingToAnswer,
                None,
                seen.task_id(1),
                None,
                Some(answer)
            )
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_the_turn_limit_with_the_count_and_a_continue_s_end_with_the_failed_run_s_first_entry()
     {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        install(
            &setup,
            extension(
                "tools",
                Vec::new(),
                Vec::from([noop("noop", None)]),
                GenerationHooks::default(),
            ),
        );
        setup
            .faux
            .set_responses(Vec::from([call("noop", "c1"), done("done")]));
        let (harness, root) = open(&setup).await;
        set_agent(
            root.as_ref(),
            AgentChange {
                max_turns: Some(Some(1.0)),
                ..AgentChange::default()
            },
        )
        .await;
        submit(root.as_ref(), input("go"))
            .await
            .wait(&context())
            .await
            .unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            seen.ends(),
            [not_answered(
                RunFailureReason::TurnLimit,
                Some("1 turn"),
                seen.task_id(0),
                Some(all[0].id),
                Some(newest(&all, "pi.tool-result"))
            )]
        );
        submit(root.as_ref(), json!({ "type": "continue" }))
            .await
            .wait(&context())
            .await
            .unwrap();
        let ends = seen.ends();
        assert!(
            matches!(
                &ends[1],
                RunEnd::Answered {
                    summary: RunSummary {
                        reason: RunSummaryReason::Answer,
                        first,
                        ..
                    },
                    ..
                } if *first == all[0].id
            ),
            "{ends:?}"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_queued_reset_that_ended_the_run_without_what_the_reset_placed() {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let (gate, started) = (deferred(), deferred());
        install(
            &setup,
            extension(
                "tools",
                Vec::new(),
                Vec::from([holding(&gate, &started)]),
                GenerationHooks::default(),
            ),
        );
        let second = unanswered();
        setup
            .faux
            .set_responses(Vec::from([call("hold", "c1"), second.step]));
        let (harness, root) = open(&setup).await;
        let first = submit(root.as_ref(), input("go")).await;
        started.promise.clone().await.unwrap();
        root.reset(None, &context()).await.unwrap();
        submit(
            root.as_ref(),
            json!({ "type": "input", "content": "next", "whenBusy": "followUp" }),
        )
        .await;
        gate.resolve(());
        first.wait(&context()).await.unwrap();
        second.reached.clone().await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            seen.ends(),
            [not_answered(
                RunFailureReason::Reset,
                None,
                seen.task_id(0),
                Some(all[0].id),
                Some(newest(&all, "pi.tool-result"))
            )]
        );
        root.abort(&context(), None).await.unwrap();
        // The follow-up's run, started in the commit that ended the first, ends on its own; it starts at the reset its
        // boundary placed first.
        assert_eq!(
            seen.ends().iter().map(reason_of).collect::<Vec<_>>(),
            ["reset", "aborted"]
        );
        assert_eq!(first_of(&seen.ends()[1]), Some(newest(&all, "pi.reset")));
        harness.close(&context()).await.unwrap();
    }

    /// Stop while the model answers (`request`) or while a tool runs.
    async fn aborted_at(while_the_model_answers: bool) {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let (gate, started) = (deferred(), deferred());
        install(
            &setup,
            extension(
                "tools",
                Vec::new(),
                Vec::from([holding(&gate, &started)]),
                GenerationHooks::default(),
            ),
        );
        let busy = unanswered();
        let reached = busy.reached.clone();
        setup
            .faux
            .set_responses(Vec::from([if while_the_model_answers {
                busy.step
            } else {
                call("hold", "c1")
            }]));
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("go")).await;
        if while_the_model_answers {
            reached.await.unwrap();
        } else {
            started.promise.clone().await.unwrap();
        }
        let task_id = run_task(harness.as_ref(), root.id()).await;
        root.abort(&context(), None).await.unwrap();
        submission.wait(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            seen.ends(),
            [not_answered(
                RunFailureReason::Aborted,
                None,
                task_id,
                Some(all[0].id),
                Some(all.last().unwrap().id)
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_an_abort_while_the_model_answers() {
        aborted_at(true).await;
    }

    #[tokio::test]
    async fn reports_an_abort_while_tools_run() {
        aborted_at(false).await;
    }

    #[tokio::test]
    async fn reports_a_faulted_run_with_its_converted_partial_as_the_last_entry() {
        let seen = Seen::default();
        let base = observed(&seen, None);
        let models = with_stream(&base.models, invalid_final_stream());
        let setup = with_models(&base, models);
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("hi"))
            .await
            .wait(&context())
            .await
            .unwrap();
        let all = entries(root.as_ref()).await;
        let ends = seen.ends();
        let RunEnd::Unanswered { reason, detail, .. } = &ends[0] else {
            panic!("an unanswered end: {ends:?}");
        };
        assert!(
            detail
                .as_deref()
                .is_some_and(|detail| detail.contains("not strict JSON")),
            "{detail:?}"
        );
        assert_eq!(*reason, RunFailureReason::Faulted);
        assert_eq!(
            ends,
            [not_answered(
                RunFailureReason::Faulted,
                detail.as_deref(),
                seen.task_id(0),
                Some(all[0].id),
                Some(all[1].id)
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    /// `{ ...GenerationTask.definition, version: GenerationTask.definition.version + 1 }`.
    struct NewerGeneration;

    impl CreatableTask for NewerGeneration {
        fn name(&self) -> &str {
            GENERATION_TASK.name()
        }

        fn version(&self) -> u32 {
            GENERATION_TASK.version() + 1
        }

        fn initial_json(&self, input: &JsonValue) -> Result<JsonValue, AbortReason> {
            GENERATION_TASK.initial_json(input)
        }
    }

    #[tokio::test]
    async fn reports_an_orphaned_run() {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let (harness, root) = open(&setup).await;
        let id = root.id();
        // A run whose task was stored by a newer generation definition this process cannot run.
        let (task_id, user) = harness_impl(harness.as_ref())
            .unwrap()
            .session()
            .commit_with(
                crate::session_support::change(move |tx| {
                    async move {
                        let mut draft = EntryDraft::new(USER_ENTRY.kind.clone());
                        draft.model = Some(Vec::from([serde_json::from_value(
                            json!({ "role": "user", "content": "hi", "timestamp": 1 }),
                        )
                        .unwrap()]));
                        let entry = tx.append_entry(id, draft).await?;
                        let submission = tx
                            .create_submission(
                                serde_json::from_value::<SubmissionCreate>(json!({
                                    "conversationId": id,
                                    "type": "input",
                                    "status": "placed",
                                    "entry": entry.id,
                                }))
                                .unwrap(),
                            )
                            .await?;
                        let task_id = tx
                            .create_task(
                                &NewerGeneration,
                                json!({}),
                                TaskOptions {
                                    conversation_id: Some(id),
                                    ..TaskOptions::new(TaskOwnership::Conversation)
                                }
                                .into(),
                            )
                            .await?;
                        let live = tx.doc(&LIVE_DOC.erased(), DocArgs::owned(id), None).await?;
                        live.set(
                            "run",
                            Json::from(json!({
                                "taskId": task_id,
                                "inputs": [submission.id],
                                "turns": 0,
                            })),
                        )
                        .map_err(AbortReason::error)?;
                        Ok((task_id, entry.id))
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        harness.resume().unwrap();
        harness.abort_task(task_id, &context()).await.unwrap();
        harness.wait_for_task(task_id, &context()).await.unwrap();
        assert_eq!(
            seen.ends(),
            [not_answered(
                RunFailureReason::Orphaned,
                Some("task_too_old"),
                task_id,
                None,
                Some(user)
            )]
        );
        harness.close(&context()).await.unwrap();
    }
}

mod onrunend_what_is_not_a_run_s_end {
    use super::*;

    #[tokio::test]
    async fn is_not_called_for_a_continuation_a_tool_round_s_hand_over_or_a_handoff_only_at_the_run_s_end()
     {
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let yields = Arc::new(AtomicUsize::new(0));
        install(
            &setup,
            extension(
                "flow",
                Vec::new(),
                Vec::from([noop("noop", None), noop("handoff", handing_off())]),
                GenerationHooks {
                    on_yield: Some(Arc::new(move |_answer, _api, _context| {
                        let first = yields.fetch_add(1, Ordering::SeqCst) == 0;
                        async move {
                            Ok(first.then(|| YieldHookResult::Continue {
                                continue_: UserMessageContent::Text("again".to_owned()),
                            }))
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(Vec::from([
            call("noop", "c1"),
            call("handoff", "c2"),
            done("first"),
            done("final"),
        ]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("go"))
            .await
            .wait(&context())
            .await
            .unwrap();
        let all = entries(root.as_ref()).await;
        let last_answer = all
            .iter()
            .rev()
            .find(|entry| entry.kind == "pi.assistant")
            .unwrap();
        assert_eq!(
            text_of(last_answer.model.as_ref().and_then(|model| model.first())),
            Some("final".to_owned())
        );
        let ends = seen.ends();
        assert!(
            matches!(
                ends.as_slice(),
                [RunEnd::Answered { summary, .. }]
                    if summary.first == all[0].id && summary.answer == last_answer.id
            ),
            "{ends:?}"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn is_not_called_for_a_reset_or_a_write_while_idle() {
        let seen = Seen::default();
        let (harness, root) = open(&observed(&seen, None)).await;
        root.reset(Some("start over".to_owned()), &context())
            .await
            .unwrap();
        submit(
            root.as_ref(),
            json!({ "type": "write", "entry": { "kind": "app.note", "data": "seen" } }),
        )
        .await;
        flush().await;
        assert_eq!(seen.ends(), []);
        harness.close(&context()).await.unwrap();
    }
}

mod onrunend_order {
    use super::*;

    #[tokio::test]
    async fn ends_a_run_before_the_next_run_started_in_the_same_commit_sends_its_first_request() {
        let log = Log::default();
        let setup = observed(&Seen::default(), Some(&log));
        let first = gated(answer("one"));
        let reached = first.reached.clone();
        setup
            .faux
            .set_responses(Vec::from([first.step.clone(), done("two")]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("first")).await;
        reached.await.unwrap();
        let next = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "second", "whenBusy": "followUp" }),
        )
        .await;
        first.release();
        next.wait(&context()).await.unwrap();
        assert_eq!(
            log.lines(),
            ["request", "end answer", "request", "end answer"]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_a_failed_run_before_the_run_afterfailedrun_continue_starts_with_the_queue() {
        let log = Log::default();
        let setup = observed(&Seen::default(), Some(&log));
        setup.settings.lock().after_failed_run = Some(AfterFailedRun::Continue);
        let first = gated(failure("Invalid request"));
        let reached = first.reached.clone();
        setup
            .faux
            .set_responses(Vec::from([first.step.clone(), done("two")]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("first")).await;
        reached.await.unwrap();
        let next = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "second", "whenBusy": "followUp" }),
        )
        .await;
        first.release();
        next.wait(&context()).await.unwrap();
        assert_eq!(
            log.lines(),
            ["request", "end model_error", "request", "end answer"]
        );
        harness.close(&context()).await.unwrap();
    }
}

mod onrunend_hooks_that_throw_hang_or_are_not_selected {
    use super::*;

    /// An extension whose only hook is `onRunEnd`.
    fn on_run_end(
        name: &str,
        hook: impl Fn(RunEnd, Context) -> BoxFuture<'static, Result<(), AbortReason>>
        + Send
        + Sync
        + 'static,
    ) -> Extension {
        extension(
            name,
            Vec::new(),
            Vec::new(),
            GenerationHooks {
                on_run_end: Some(Arc::new(move |end, _api, hook_context| {
                    hook(end, hook_context)
                })),
                ..GenerationHooks::default()
            },
        )
    }

    #[tokio::test]
    async fn reports_a_throw_and_a_rejection_against_the_hook_s_extension_and_still_calls_the_others()
     {
        let seen = Seen::default();
        let setup = setup();
        install(
            &setup,
            on_run_end("thrower", |_end, _context| {
                async { Err(plain_error("thrown")) }.boxed()
            }),
        );
        install(
            &setup,
            on_run_end("rejecter", |_end, _context| {
                async {
                    later().await;
                    Err(plain_error("rejected"))
                }
                .boxed()
            }),
        );
        install(&setup, observer(&seen, None, "observer"));
        setup.faux.set_responses(Vec::from([done("hello")]));
        let (harness, root) = open(&setup).await;
        let settled = submit(root.as_ref(), input("hi"))
            .await
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&settled), "done");
        assert_eq!(seen.len(), 1);
        let reported = setup.infos.clone();
        wait_for(move || reported.lock().len() == 2, None).await;
        assert_eq!(
            infos(&setup),
            [
                extension_error("thrower", root.id()),
                extension_error("rejecter", root.id())
            ]
        );
        assert_eq!(reports(&setup), ["thrown", "rejected"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_waits_for_a_hook_one_that_never_settles_delays_no_later_end_no_idle_and_no_close()
     {
        let contexts: Arc<Mutex<Vec<Context>>> = Arc::default();
        let setup = setup();
        let kept = contexts.clone();
        install(
            &setup,
            on_run_end("hanging", move |_end, hook_context| {
                kept.lock().push(hook_context);
                std::future::pending().boxed()
            }),
        );
        setup
            .faux
            .set_responses(Vec::from([done("one"), done("two")]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("1"))
            .await
            .wait(&context())
            .await
            .unwrap();
        submit(root.as_ref(), input("2"))
            .await
            .wait(&context())
            .await
            .unwrap();
        root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(contexts.lock().len(), 2);
        assert!(!is_aborted(&contexts.lock()[0]));
        harness.close(&context()).await.unwrap();
        // Its context ends when the Harness closes.
        assert!(is_aborted(&contexts.lock()[0]));
    }

    /// A memory storage whose call that stores a run's end stores it and then fails: the commit is published, and the
    /// Session fails.
    fn failing_after_the_end() -> Arc<EndingStorage> {
        Arc::new(EndingStorage {
            inner: Arc::new(MemoryStorage::new()),
            gate: None,
            stored: deferred(),
            fail: Some(Fail::After),
        })
    }

    #[tokio::test]
    async fn reports_a_synchronous_throw_though_the_session_fails_right_after_the_end_s_publication()
     {
        let setup = setup();
        let aborts: Arc<Mutex<Vec<bool>>> = Arc::default();
        let kept = aborts.clone();
        install(
            &setup,
            on_run_end("throwing", move |_end, hook_context| {
                kept.lock().push(is_aborted(&hook_context));
                async { Err(plain_error("thrown")) }.boxed()
            }),
        );
        setup.faux.set_responses(Vec::from([done("hello")]));
        let (harness, root) = open_on(failing_after_the_end(), &setup).await;
        submit(root.as_ref(), input("hi")).await;
        assert!(matches!(harness.closed().await, SessionEnd::Failed { .. }));
        flush().await;
        assert_eq!(*aborts.lock(), [false]);
        assert!(
            infos(&setup).contains(&extension_error("throwing", root.id())),
            "{:?}",
            infos(&setup)
        );
    }

    #[tokio::test]
    async fn reports_no_rejection_of_a_hook_that_honours_its_context_s_abort_at_close() {
        let setup = setup();
        install(
            &setup,
            on_run_end("polite", |_end, hook_context| {
                let signal = hook_context.abort_signal().unwrap().clone();
                aborted::<()>(signal).boxed()
            }),
        );
        setup.faux.set_responses(Vec::from([done("one")]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("1"))
            .await
            .wait(&context())
            .await
            .unwrap();
        harness.close(&context()).await.unwrap();
        flush().await;
        assert_eq!(infos(&setup), Vec::<JsonValue>::new());
    }

    #[tokio::test]
    async fn calls_only_the_hooks_of_the_extensions_the_conversation_selects() {
        let seen = Seen::default();
        let setup = setup();
        let observing = Arc::new(define_extension(observer(&seen, None, "observer")));
        setup.registry.install(observing.clone()).unwrap();
        setup
            .faux
            .set_responses(Vec::from([done("one"), done("two")]));
        let (harness, root) = open(&setup).await;
        set_agent(
            root.as_ref(),
            AgentChange {
                extensions: Some(Some(ExtensionsChange::Edit {
                    add: None,
                    remove: Some(Vec::from([observing])),
                })),
                ..AgentChange::default()
            },
        )
        .await;
        submit(root.as_ref(), input("1"))
            .await
            .wait(&context())
            .await
            .unwrap();
        flush().await;
        assert_eq!(seen.ends(), []);
        set_agent(
            root.as_ref(),
            AgentChange {
                extensions: Some(None),
                ..AgentChange::default()
            },
        )
        .await;
        submit(root.as_ref(), input("2"))
            .await
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(seen.len(), 1);
        harness.close(&context()).await.unwrap();
    }

    /// The kinds of the entries an `onRunEnd` hook read, and `pi.live` as it read it.
    type Read = (Vec<String>, Option<JsonValue>);

    #[tokio::test]
    async fn gives_the_hook_committed_reads_of_the_conversation_the_run_s_entries_from_first_to_last_the_ended_run()
     {
        let read: Arc<Mutex<Vec<Read>>> = Arc::default();
        let setup = setup();
        let kept = read.clone();
        install(
            &setup,
            extension(
                "reader",
                Vec::new(),
                Vec::new(),
                GenerationHooks {
                    on_run_end: Some(Arc::new(move |end, api, hook_context| {
                        let kept = kept.clone();
                        async move {
                            let page = api
                                .entries(
                                    EntryQuery {
                                        conversation_id: api.conversation_id(),
                                        min_entry_id: first_of(&end),
                                        max_entry_id: last_of(&end),
                                        order: Some(ScanOrder::Ascending),
                                    },
                                    100,
                                    None,
                                    &hook_context,
                                )
                                .await?;
                            let live = api
                                .snapshot(
                                    &LIVE_DOC.erased(),
                                    DocArgs::owned(api.conversation_id()),
                                    &hook_context,
                                )
                                .await?;
                            kept.lock().push((
                                page.items.iter().map(|entry| entry.kind.clone()).collect(),
                                live.map(|live| json_of(&live.to_value())),
                            ));
                            Ok(())
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(Vec::from([done("hello")]));
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("hi"))
            .await
            .wait(&context())
            .await
            .unwrap();
        let counted = read.clone();
        wait_for(move || counted.lock().len() == 1, None).await;
        assert_eq!(
            *read.lock(),
            [(
                Vec::from(["pi.user".to_owned(), "pi.assistant".to_owned()]),
                Some(json!({}))
            )]
        );
        harness.close(&context()).await.unwrap();
    }
}

mod onrunend_crashes_and_restarts {
    use super::*;

    #[tokio::test]
    async fn is_called_by_the_process_that_published_the_end_only_a_reopened_harness_never_calls_it_again()
     {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let setup = observed(&seen, None);
        setup.faux.set_responses(Vec::from([done("hello")]));
        let opened = open_killable(&path, &setup).await;
        submit(opened.root.as_ref(), input("hi"))
            .await
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(seen.len(), 1);
        opened.kill(&killed);
        let opened = open_killable(&path, &setup).await.resumed();
        opened.root.wait_for_idle(&context()).await.unwrap();
        flush().await;
        assert_eq!(seen.len(), 1);
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    #[tokio::test]
    async fn is_called_once_by_the_process_that_ends_a_run_a_crash_cut_off_and_never_for_an_end_that_was_not_stored()
     {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let setup = observed(&seen, None);
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(false),
            ..PartialRetryPolicy::default()
        });
        let lost = gated(answer("lost"));
        let reached = lost.reached.clone();
        setup.faux.set_responses(Vec::from([lost.step.clone()]));
        let opened = open_killable(&path, &setup).await;
        let id = submit(opened.root.as_ref(), input("hi")).await.id();
        reached.await.unwrap();
        opened.kill(&killed);
        // The answer's commit never lands: nothing is called for it.
        lost.release();
        flush().await;
        assert_eq!(seen.ends(), []);
        let opened = open_killable(&path, &setup).await.resumed();
        settle(&opened, id).await;
        let ends = seen.ends();
        assert!(
            matches!(
                ends.as_slice(),
                [RunEnd::Unanswered {
                    reason: RunFailureReason::Interrupted,
                    detail: Some(detail),
                    ..
                }] if detail == "The host stopped while the model was answering, on attempt 1"
            ),
            "{ends:?}"
        );
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    /// Wait for submission `id` of the chat to settle.
    async fn settle(opened: &Killable, id: SubmissionId) {
        opened
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("the submission")
            .wait(&context())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn is_called_once_after_a_close_in_the_middle_of_a_run_by_the_process_that_resends_and_answers()
     {
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let busy = unanswered();
        let reached = busy.reached.clone();
        setup
            .faux
            .set_responses(Vec::from([busy.step, done("answer")]));
        let opened = open_killable(&path, &setup).await;
        let id = submit(opened.root.as_ref(), input("hi")).await.id();
        reached.await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        assert_eq!(seen.ends(), []);
        let opened = open_killable(&path, &setup).await.resumed();
        settle(&opened, id).await;
        let ends = seen.ends();
        assert!(
            matches!(
                ends.as_slice(),
                [RunEnd::Answered {
                    summary: RunSummary {
                        reason: RunSummaryReason::Answer,
                        ..
                    },
                    ..
                }]
            ),
            "{ends:?}"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    /// A generation cut off once, with `restartLimit` 1: after it answered, while its `afterRun` hook never finishes,
    /// or before, while its preparation never finishes.
    async fn cut_off_restart_limit_times(answered_first: bool) {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let setup = observed(&seen, None);
        setup.settings.lock().restart_limit = Some(1.0);
        let reached = deferred();
        if answered_first {
            // The run answered; its `afterRun` hook never finishes, as one that exhausts the host's memory would not.
            let reach = reached.clone();
            install(
                &setup,
                extension(
                    "after-run",
                    Vec::new(),
                    Vec::new(),
                    GenerationHooks {
                        after_run: Some(Arc::new(move |_run, _api, hook_context| {
                            reach.resolve(());
                            let signal = hook_context.abort_signal().unwrap().clone();
                            aborted(signal).boxed()
                        })),
                        ..GenerationHooks::default()
                    },
                ),
            );
            setup.faux.set_responses(Vec::from([done("answer")]));
        } else {
            // Preparation never finishes.
            let reach = reached.clone();
            crate::harness_support::add_section(
                &setup.registry,
                "preamble",
                Arc::new(move |_input, section_context: Context| {
                    let reach = reach.clone();
                    async move {
                        reach.resolve(());
                        aborted(section_context.abort_signal().unwrap().clone()).await
                    }
                    .boxed()
                }),
                None,
                None,
            );
        }
        let opened = open_killable(&path, &setup).await.resumed();
        submit(opened.root.as_ref(), input("hi")).await;
        reached.promise.clone().await.unwrap();
        opened.kill(&killed);
        let opened = open_killable(&path, &setup).await.resumed();
        opened.root.wait_for_idle(&context()).await.unwrap();
        let all = entries(opened.root.as_ref()).await;
        let expected = if answered_first {
            let answer = newest(&all, "pi.assistant");
            answered(
                RunSummaryReason::Answer,
                seen.task_id(0),
                all[0].id,
                answer,
                answer,
                Some(RunCut::RestartLimit),
            )
        } else {
            not_answered(
                RunFailureReason::RestartLimit,
                Some("The generation was interrupted once in its prepare phase"),
                seen.task_id(0),
                Some(all[0].id),
                Some(all[0].id),
            )
        };
        assert_eq!(seen.ends(), [expected]);
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    #[tokio::test]
    async fn reports_a_generation_cut_off_restartlimit_times_before_it_answered() {
        cut_off_restart_limit_times(false).await;
    }

    #[tokio::test]
    async fn reports_a_generation_cut_off_restartlimit_times_after_it_answered() {
        cut_off_restart_limit_times(true).await;
    }

    #[tokio::test]
    async fn reports_a_run_someone_aborted_as_aborted_when_its_abort_handler_is_cut_off_restartlimit_times()
     {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let base = chat_setup(RegisterFauxProviderOptions {
            deferred: Some(FauxDeferredOptions {
                poll_after_ms: Some(3_600_000.0),
                pending_fetches: None,
            }),
            ..Default::default()
        });
        install(&base, observer(&seen, None, "observer"));
        {
            let mut settings = base.settings.lock();
            settings.restart_limit = Some(1.0);
            settings.stream = Some(ConversationStreamOptions {
                deferred: Some(DeferredOption::Enabled(true)),
                ..Default::default()
            });
        }
        base.faux.set_responses(Vec::from([done("never")]));
        let cancels = Arc::new(AtomicUsize::new(0));
        // The abort handler of a polling generation cancels its response: make that hang.
        let cancel_deferred: CancelDeferred = {
            let cancels = cancels.clone();
            Arc::new(move || {
                cancels.fetch_add(1, Ordering::SeqCst);
                std::future::pending().boxed()
            })
        };
        let models = Arc::new(OverridingModels {
            inner: base.models.clone(),
            fetch_deferred: None,
            cancel_deferred: Some(cancel_deferred),
        });
        let setup = crate::harness_restart_failure::with_models(base, models);
        let opened = open_killable(&path, &setup).await.resumed();
        let id = submit(opened.root.as_ref(), input("hi")).await.id();
        let task_id = run_task(opened.harness.as_ref(), opened.root.id()).await;
        let harness = opened.harness.clone();
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let harness = harness.clone();
                async move {
                    harness
                        .get_task(task_id, &context())
                        .await
                        .unwrap()
                        .is_some_and(|task| json_of(&task)["state"]["status"] == "sleeping")
                }
                .boxed()
            },
            None,
        )
        .await;
        {
            let aborting = opened.root.abort(&context(), None);
            tokio::spawn(async move {
                let _ = aborting.await;
            });
        }
        let counted = cancels.clone();
        wait_for(move || counted.load(Ordering::SeqCst) == 1, None).await;
        opened.kill(&killed);
        let opened = open_killable(&path, &setup).await.resumed();
        settle(&opened, id).await;
        let ends = seen.ends();
        let detail = format!("Abort handler of task {task_id} (pi.generation) was cut off 1 times");
        assert!(
            matches!(
                ends.as_slice(),
                [RunEnd::Unanswered {
                    reason: RunFailureReason::Aborted,
                    detail: Some(found),
                    task_id: ended,
                    ..
                }] if *found == detail && *ended == task_id
            ),
            "{ends:?}"
        );
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    /// Where an earlier version held the run for its after-run tasks: waiting for them (`drain`), or in its `afterRun`
    /// hook (`finish`), which, after the reopen, asks for no task or for the gate task.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum HeldStage {
        Drain,
        FinishNoTasks,
        FinishTasks,
    }

    async fn held_by_an_earlier_version(stage: HeldStage) {
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let setup = observed(&seen, None);
        let (gate, started) = (deferred(), deferred());
        let task = gate_task(&gate, Some(&started));
        // Before the reopen, the hook never finishes in `finish`; after it, it asks for the gate task, or for none.
        let before = Arc::new(AtomicBool::new(stage != HeldStage::Drain));
        let (requested, asking, reach) = (task.clone(), before.clone(), started.clone());
        install(
            &setup,
            extension(
                "after-run",
                Vec::from([AnyTask::new(task)]),
                Vec::from([noop("stop", terminating())]),
                GenerationHooks {
                    after_run: Some(Arc::new(move |_run, _api, hook_context| {
                        if asking.load(Ordering::SeqCst) {
                            reach.resolve(());
                            let signal = hook_context.abort_signal().unwrap().clone();
                            return aborted(signal).boxed();
                        }
                        let requested = requested.clone();
                        async move {
                            if stage == HeldStage::FinishNoTasks {
                                Ok(None)
                            } else {
                                tasks_of(&requested)
                            }
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        // A `terminate` round, whose summary only `finish`'s checkpoint keeps.
        setup.faux.set_responses(Vec::from([call("stop", "c1")]));
        let opened = open_killable(&path, &setup).await;
        submit(opened.root.as_ref(), input("go"))
            .await
            .wait(&context())
            .await
            .unwrap();
        started.promise.clone().await.unwrap();
        // An earlier version kept no summary in `pi.live.run.afterRun`.
        let id = opened.root.id();
        harness_commit(opened.harness.as_ref(), move |tx| {
            async move {
                let live = tx.doc(&LIVE_DOC.erased(), DocArgs::owned(id), None).await?;
                live.at("run")
                    .and_then(|run| run.at("afterRun"))
                    .and_then(|after| after.delete("summary"))
                    .map_err(AbortReason::error)
            }
            .boxed()
        })
        .await;
        opened.harness.close(&context()).await.unwrap();
        before.store(false, Ordering::SeqCst);
        let opened = open_killable(&path, &setup).await;
        let after_run = &live(opened.harness.as_ref(), id).await["run"]["afterRun"];
        assert!(after_run.is_object(), "{after_run}");
        assert_eq!(after_run.get("summary"), None);
        gate.resolve(());
        let opened = opened.resumed();
        opened.root.wait_for_idle(&context()).await.unwrap();
        let all = entries(opened.root.as_ref()).await;
        let answer = newest(&all, "pi.assistant");
        // `drain`'s checkpoint keeps only the answer: reason `answer`, the answer as the last entry.
        let (reason, last) = if stage == HeldStage::Drain {
            (RunSummaryReason::Answer, answer)
        } else {
            (RunSummaryReason::Terminate, newest(&all, "pi.tool-result"))
        };
        assert_eq!(
            seen.ends(),
            [answered(
                reason,
                seen.task_id(0),
                all[0].id,
                answer,
                last,
                None
            )]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn opens_a_run_an_earlier_version_held_waiting_for_its_after_run_tasks_with_the_summary_its_checkpoint_keeps()
     {
        held_by_an_earlier_version(HeldStage::Drain).await;
    }

    #[tokio::test]
    async fn opens_a_run_an_earlier_version_held_in_its_after_run_hook_that_asks_for_no_task_with_the_summary_its_checkpoint_keeps()
     {
        held_by_an_earlier_version(HeldStage::FinishNoTasks).await;
    }

    #[tokio::test]
    async fn opens_a_run_an_earlier_version_held_in_its_after_run_hook_that_asks_for_a_task_with_the_summary_its_checkpoint_keeps()
     {
        held_by_an_earlier_version(HeldStage::FinishTasks).await;
    }
}

mod onrunend_at_the_ending_commit_s_publication {
    use super::*;

    #[tokio::test]
    async fn calls_the_hooks_before_the_commit_s_observecommits_observers_once_storage_stored_it() {
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let aborts: Arc<Mutex<Vec<bool>>> = Arc::default();
        let setup = setup();
        install(&setup, recording(&seen, &aborts));
        setup.faux.set_responses(Vec::from([done("hello")]));
        let opened = gated_chat(&path, &setup, &seen, None).await;
        submit(opened.root.as_ref(), input("hi")).await;
        opened.stored.promise.clone().await.unwrap();
        flush().await;
        // Stored, not published: nothing yet.
        assert_eq!(seen.ends(), []);
        opened.gate.resolve(());
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(opened.order.lines(), ["published 1"]);
        assert_eq!(*aborts.lock(), [false]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn calls_nothing_in_any_process_for_an_end_stored_but_never_published_a_crash_between_the_two()
     {
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let setup = setup();
        install(&setup, recording(&seen, &Arc::default()));
        setup.faux.set_responses(Vec::from([done("hello")]));
        let opened = gated_chat(&path, &setup, &seen, None).await;
        let id = submit(opened.root.as_ref(), input("hi")).await.id();
        opened.stored.promise.clone().await.unwrap();
        // The process dies here: the end is durable, its publication never comes.
        let next = open_killable(&path, &setup).await.resumed();
        let settled = next
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("the submission")
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&settled), "done");
        next.root.wait_for_idle(&context()).await.unwrap();
        flush().await;
        assert_eq!(seen.ends(), []);
        next.harness.close(&context()).await.unwrap();
        let _ = opened.storage.inner.close(&context()).await;
    }

    #[tokio::test]
    async fn calls_the_hooks_of_a_commit_admitted_before_close_published_during_it_with_their_context_aborted()
     {
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let aborts: Arc<Mutex<Vec<bool>>> = Arc::default();
        let setup = setup();
        install(&setup, recording(&seen, &aborts));
        setup.faux.set_responses(Vec::from([done("hello")]));
        let opened = gated_chat(&path, &setup, &seen, None).await;
        submit(opened.root.as_ref(), input("hi")).await;
        opened.stored.promise.clone().await.unwrap();
        let closing = started(opened.harness.close(&context())).await;
        opened.gate.resolve(());
        closing.await.unwrap();
        assert_eq!(opened.order.lines(), ["published 1"]);
        assert_eq!(*aborts.lock(), [true]);
    }

    async fn failing_storage_call(fail: Fail) {
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let aborts: Arc<Mutex<Vec<bool>>> = Arc::default();
        let setup = setup();
        install(&setup, recording(&seen, &aborts));
        setup.faux.set_responses(Vec::from([done("hello")]));
        let opened = gated_chat(&path, &setup, &seen, Some(fail)).await;
        submit(opened.root.as_ref(), input("hi")).await;
        if fail == Fail::After {
            opened.stored.promise.clone().await.unwrap();
            opened.gate.resolve(());
        }
        assert!(matches!(
            opened.harness.closed().await,
            SessionEnd::Failed { .. }
        ));
        flush().await;
        if fail == Fail::After {
            // Published before the failure took effect: called, its context not aborted yet.
            assert_eq!(opened.order.lines(), ["published 1"]);
            assert_eq!(*aborts.lock(), [false]);
        } else {
            assert_eq!(seen.ends(), []);
        }
    }

    #[tokio::test]
    async fn calls_the_hooks_of_an_end_storage_made_durable_before_its_call_rejected() {
        failing_storage_call(Fail::After).await;
    }

    #[tokio::test]
    async fn calls_no_hook_for_an_end_storage_never_stored_before_its_call_rejected() {
        failing_storage_call(Fail::Before).await;
    }

    #[tokio::test]
    async fn resolves_the_hooks_when_they_are_called_an_extension_installed_again_meanwhile_is_the_one_called()
     {
        let (_directory, path) = sqlite_path();
        let seen = Seen::default();
        let setup = setup();
        install(&setup, recording(&seen, &Arc::default()));
        setup.faux.set_responses(Vec::from([done("hello")]));
        let replaced = Seen::default();
        // The publication counts the replacement's calls.
        let opened = gated_chat(&path, &setup, &replaced, None).await;
        submit(opened.root.as_ref(), input("hi")).await;
        opened.stored.promise.clone().await.unwrap();
        install(&setup, recording(&replaced, &Arc::default()));
        opened.gate.resolve(());
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!([seen.len(), replaced.len()], [0, 1]);
        assert_eq!(opened.order.lines(), ["published 1"]);
        opened.harness.close(&context()).await.unwrap();
    }
}
