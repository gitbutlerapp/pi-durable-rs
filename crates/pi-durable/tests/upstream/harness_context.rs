//! Port of packages/durable/test/harness-context.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `{}` input is `json!({})`.
//! - `countingSetup()`'s Proxy over MemoryStorage is [`CountingStorage`], which delegates every Storage method and
//!   counts the rows `scan_entries` returns. `hold.scan` is a shared promise the next range scan waits for.
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle ([`harness_commit`]).
//! - An `expect` inside a task phase panics there; the scheduler reports the panic as a `task_error`, and
//!   [`wait_done`] fails the test with it instead of waiting for a task that never ends.
//! - `whole.messages[0] === contributed[first]` compares by value: every system message the test writes has its own
//!   section text, so equal messages are the same message.
//! - "keeps returned views and kept ranges apart" and "freezes kept entries deeply ...": a Rust `ContextView` owns its
//!   values, so the test changes the returned view, including a contributed message's content, where upstream checks
//!   that the change throws, and checks that the next read is unchanged. The second test's storage passes records
//!   through, as every Rust read returns fresh copies.
//! - `late` is a spawned tokio task, started with the phase's runtime, and the phase waits until its range scan holds
//!   before it commits, so the read is in flight when the task ends, as upstream's call starts it at once.
//! - `vi.useFakeTimers()` is a fake `HarnessOptions.setTimer` and `now` ([`FakeTimers`]): `getTimerCount()` counts its
//!   pending timers and `advanceTimersByTime()` moves its clock and fires the timers due.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::Context;
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_ai::types::{Message, StopReason, UserMessageContent};
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AnyTask, CommitValue, ContextView, Conversation, ConversationCreateOptions, Harness,
    HarnessModels, HarnessOptions, HarnessSettings, HarnessSettingsSource, Registry,
    ToolRegistration, downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitResult, ContextEdit, ContextEditAction, ConversationId, ConversationOwnership,
    ConversationQuery, ConversationRecord, Cursor, DocumentAddress, DocumentPoint, DocumentQuery,
    DocumentRecord, DraftHead, EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker,
    JoinPolicy, NextTaskState, Page, PhaseHandler, Seq, Session, SetTimer, Storage, StorageWrite,
    StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOutcome, TaskOwnership, TaskQuery, TaskRecord,
    TaskRuntime, TimerCallback, Tx,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::harness_support::{
    AssistantOptions, OpenHarnessOptions, add_task, assistant, describe_message, open_harness,
    system, tool_result, user,
};
use crate::session_support::context;
use crate::task_support::{Promise, completed, deferred, eventually};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Phase = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

fn u(text: &str) -> Message {
    user(text).into()
}

fn a(text: &str) -> Message {
    assistant(text, AssistantOptions::default()).into()
}

fn a_with(text: &str, calls: &[&str], stop_reason: Option<StopReason>) -> Message {
    assistant(text, AssistantOptions { calls, stop_reason }).into()
}

fn stopped(text: &str, stop_reason: StopReason) -> Message {
    a_with(text, &[], Some(stop_reason))
}

fn sys(sections: &[(&str, Option<&str>)]) -> Message {
    system(sections).into()
}

fn res(id: &str) -> Message {
    tool_result(id, None).into()
}

fn message_draft(model: Message, kind: &str) -> EntryDraft {
    EntryDraft {
        model: Some(vec![model]),
        ..EntryDraft::new(kind)
    }
}

fn head_draft(kind: &str, head: DraftHead, model: Option<Message>) -> EntryDraft {
    EntryDraft {
        model: model.map(|model| vec![model]),
        head: Some(head),
        ..EntryDraft::new(kind)
    }
}

fn edits_draft(edits: Vec<ContextEdit>) -> EntryDraft {
    EntryDraft {
        edits: Some(edits),
        ..EntryDraft::new("edit")
    }
}

fn note_draft(data: JsonValue) -> EntryDraft {
    EntryDraft {
        data: Some(data),
        ..EntryDraft::new("note")
    }
}

fn replace(target: EntryId, messages: Vec<Message>) -> ContextEdit {
    ContextEdit {
        target,
        action: ContextEditAction::Replace { messages },
    }
}

fn omit(target: EntryId) -> ContextEdit {
    ContextEdit {
        target,
        action: ContextEditAction::Omit,
    }
}

fn ownerless() -> ConversationCreateOptions {
    ConversationCreateOptions {
        ownership: ConversationOwnership::Ownerless,
        agent: None,
        init: None,
    }
}

fn described(messages: &[Message]) -> Vec<String> {
    messages.iter().map(describe_message).collect()
}

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// `harness.commit(change, context)`.
fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
}

async fn append_to(conversation: &dyn Conversation, draft: EntryDraft) -> EntryRecord {
    let id = conversation.id();
    commit(conversation, move |tx| {
        async move { tx.append_entry(id, draft).await }.boxed()
    })
    .await
    .unwrap()
}

struct Setup {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
}

impl Setup {
    async fn append(&self, draft: EntryDraft) -> EntryRecord {
        append_to(self.root.as_ref(), draft).await
    }

    async fn message(&self, model: Message) -> EntryRecord {
        self.message_of(model, "message").await
    }

    async fn message_of(&self, model: Message, kind: &str) -> EntryRecord {
        self.append(message_draft(model, kind)).await
    }

    async fn context(&self) -> ContextView {
        self.root.context(&context(), None).await.unwrap()
    }
}

async fn setup() -> Setup {
    let opened = open_harness(
        Arc::new(MemoryStorage::new()),
        &[],
        OpenHarnessOptions::default(),
    )
    .await
    .unwrap();
    let root = opened.harness.root(&context(), None).await.unwrap();
    Setup {
        harness: opened.harness,
        root,
    }
}

/// Upstream's Proxy over MemoryStorage: counts the entry rows `scan_entries` returns, and holds the next range scan
/// on `hold`.
struct CountingStorage {
    inner: Arc<MemoryStorage>,
    scanned: Arc<AtomicUsize>,
    hold: Arc<Mutex<Option<Promise<()>>>>,
}

#[async_trait]
impl Storage for CountingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.inner.commit(batches, receive, commit_context).await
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
        // Bounds probes (one row, on the Session line) do not wait.
        let held = if limit > 1 {
            self.hold.lock().take()
        } else {
            None
        };
        if let Some(held) = held {
            held.await?;
        }
        let page = self
            .inner
            .scan_entries(query, limit, cursor, call_context)
            .await?;
        self.scanned.fetch_add(page.items.len(), Ordering::SeqCst);
        Ok(page)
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
        id: pi_durable::types::DocumentId,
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

/// The options of [`counting_setup`].
#[derive(Default)]
struct CountingOptions {
    settings: Option<HarnessSettings>,
    now: Option<Arc<dyn Fn() -> f64 + Send + Sync>>,
    set_timer: Option<SetTimer>,
}

/// A Harness over MemoryStorage that counts scanned entry rows, with a 21-entry root transcript.
struct Counting {
    harness: Arc<dyn Harness>,
    registry: Arc<dyn Registry>,
    root: Arc<dyn Conversation>,
    first: EntryRecord,
    scanned: Arc<AtomicUsize>,
    /// When set, the next range scan waits for it; bounds probes (one row, on the Session line) do not.
    hold: Arc<Mutex<Option<Promise<()>>>>,
    reports: Arc<Mutex<Vec<AbortReason>>>,
}

impl Counting {
    fn rows(&self) -> usize {
        self.scanned.load(Ordering::SeqCst)
    }
}

async fn counting_setup(options: CountingOptions) -> Counting {
    let scanned = Arc::new(AtomicUsize::new(0));
    let hold: Arc<Mutex<Option<Promise<()>>>> = Arc::default();
    let storage = Arc::new(CountingStorage {
        inner: Arc::new(MemoryStorage::new()),
        scanned: scanned.clone(),
        hold: hold.clone(),
    });
    let (harness, registry, reports) = open_counted(storage, options).await;
    let root = harness.root(&context(), None).await.unwrap();
    let first = append_to(root.as_ref(), message_draft(u("first"), "message")).await;
    for index in 0..20 {
        append_to(
            root.as_ref(),
            message_draft(a(&format!("old {index}")), "message"),
        )
        .await;
    }
    Counting {
        harness,
        registry,
        root,
        first,
        scanned,
        hold,
        reports,
    }
}

async fn open_counted(
    storage: Arc<dyn Storage>,
    options: CountingOptions,
) -> (
    Arc<dyn Harness>,
    Arc<dyn Registry>,
    Arc<Mutex<Vec<AbortReason>>>,
) {
    let registry = create_registry::<ToolRegistration>();
    let reports: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
    let kept = reports.clone();
    let harness = <dyn Harness>::open(
        storage,
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(create_models(None)),
            identity: None,
            registry: registry.clone(),
            settings: options.settings.map(HarnessSettingsSource::Settings),
            env: None,
            conversation_created: None,
            now: options.now.map(|now| {
                Arc::new(move || Ok(now()))
                    as Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync>
            }),
            set_timer: options.set_timer,
            on_wake: None,
            on_report: Some(Arc::new(move |report: pi_durable::types::Report| {
                kept.lock().push(report.error);
                Ok(())
            })),
            read_only: None,
        },
        &context(),
    )
    .await
    .unwrap();
    (harness, registry, reports)
}

fn ids(entries: &[EntryRecord]) -> Vec<EntryId> {
    entries.iter().map(|entry| entry.id).collect()
}

fn done<S>() -> NextTaskState<S, JsonValue> {
    completed(JsonValue::Null)
}

fn done_outcome() -> TaskOutcome {
    TaskOutcome::Completed {
        result: JsonValue::Null,
    }
}

/// Commit `next` as the task's state.
async fn finish(
    runtime: &Runtime,
    next: NextTaskState<JsonValue, JsonValue>,
    task_context: &Context,
) -> Result<(), AbortReason> {
    runtime
        .commit(
            Box::new(move |_tx, _current| async move { Ok(Some(next)) }.boxed()),
            task_context,
            None,
        )
        .await
}

/// Append `draft` to `conversation_id` in a commit of the task.
async fn write(
    runtime: &Runtime,
    conversation_id: ConversationId,
    draft: EntryDraft,
    task_context: &Context,
) -> EntryRecord {
    let written: Arc<Mutex<Option<EntryRecord>>> = Arc::default();
    let kept = written.clone();
    runtime
        .commit(
            Box::new(move |tx, _current| {
                async move {
                    let entry = tx.append_entry(conversation_id, draft).await?;
                    *kept.lock() = Some(entry);
                    Ok(None)
                }
                .boxed()
            }),
            task_context,
            None,
        )
        .await
        .unwrap();
    written.lock().take().expect("the appended entry")
}

/// A task of one or more phases, aborting with `{ status: "aborted" }`.
fn task(name: &str, initial: &str, phases: Vec<(&str, Phase)>) -> JsonTask {
    let initial = initial.to_owned();
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(move |_| Ok(json!({ "phase": initial }))),
        phases: phases
            .into_iter()
            .map(|(name, phase)| (name.to_owned(), phase))
            .collect(),
        abort: Arc::new(|_task, runtime, task_context| {
            async move {
                let next = NextTaskState::Terminal {
                    outcome: TaskOutcome::Aborted {
                        reason: None,
                        result: None,
                    },
                };
                finish(&runtime, next, &task_context).await
            }
            .boxed()
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

fn phase<F, Fut>(run: F) -> Phase
where
    F: Fn(TaskRecord, Runtime, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |task, runtime, task_context| run(task, runtime, task_context).boxed())
}

fn conversation_task(conversation_id: ConversationId) -> TaskOptions {
    TaskOptions {
        conversation_id: Some(conversation_id),
        ..TaskOptions::new(TaskOwnership::Conversation)
    }
}

async fn create(
    harness: &dyn Harness,
    task: &JsonTask,
    input: JsonValue,
    options: TaskOptions,
) -> TaskId {
    let task = task.clone();
    harness_commit(harness, move |tx| {
        async move { tx.create_task(&task, input, options).await }.boxed()
    })
    .await
    .unwrap()
}

/// `harness.waitForTask(id)`'s outcome; a report, such as a failed `expect` inside a phase, fails the test.
async fn wait_done(
    harness: &dyn Harness,
    id: TaskId,
    reports: &Arc<Mutex<Vec<AbortReason>>>,
) -> Option<TaskOutcome> {
    let mut waiting = harness.wait_for_task(id, &context());
    loop {
        tokio::select! {
            settled = &mut waiting => return settled.unwrap().state.outcome().cloned(),
            () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {
                if let Some(report) = reports.lock().first() {
                    panic!("a task failed: {report}");
                }
            }
        }
    }
}

/// A task that reads its conversation's context once, named by its input.
type Read = Arc<
    dyn Fn(
            String,
            BoxFuture<'static, Result<ContextView, AbortReason>>,
            Context,
        ) -> BoxFuture<'static, ()>
        + Send
        + Sync,
>;

fn probe_task(read: Read) -> JsonTask {
    task(
        "test.context-probe",
        "run",
        vec![(
            "run",
            phase(move |task, runtime, task_context| {
                let read = read.clone();
                async move {
                    let name = task.input["name"].as_str().unwrap().to_owned();
                    let load = {
                        let runtime = runtime.clone();
                        let task_context = task_context.clone();
                        async move {
                            runtime
                                .context(runtime.conversation_id(), &task_context, None)
                                .await
                        }
                        .boxed()
                    };
                    read(name, load, task_context.clone()).await;
                    finish(&runtime, done(), &task_context).await
                }
            }),
        )],
    )
}

/// The late read of "does not keep a read that finishes after its task ended".
type LateRead = tokio::task::JoinHandle<Result<ContextView, AbortReason>>;

/// A fake `setTimeout` and `Date`: pending timers fire only when the clock advances past them.
struct FakeTimers {
    clock: Arc<Mutex<f64>>,
    timers: Arc<Mutex<Vec<FakeTimer>>>,
    next: AtomicUsize,
}

struct FakeTimer {
    id: usize,
    at: f64,
    callback: TimerCallback,
}

impl FakeTimers {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            clock: Arc::new(Mutex::new(1_000_000.0)),
            timers: Arc::default(),
            next: AtomicUsize::new(0),
        })
    }

    fn now(&self) -> f64 {
        *self.clock.lock()
    }

    fn set_timer(self: &Arc<Self>) -> SetTimer {
        let this = self.clone();
        Arc::new(move |callback, delay_ms, _options| {
            let id = this.next.fetch_add(1, Ordering::SeqCst);
            let at = this.now() + delay_ms.max(0.0);
            this.timers.lock().push(FakeTimer { id, at, callback });
            let timers = this.timers.clone();
            Ok(Some(Box::new(move || {
                timers.lock().retain(|timer| timer.id != id);
            })))
        })
    }

    /// `vi.getTimerCount()`.
    fn count(&self) -> usize {
        self.timers.lock().len()
    }

    /// `vi.advanceTimersByTime(ms)`: fire each timer due by then, in time order, the clock at its time.
    fn advance(&self, ms: f64) {
        let until = self.now() + ms;
        loop {
            let due = {
                let mut timers = self.timers.lock();
                let next = timers
                    .iter()
                    .enumerate()
                    .filter(|(_, timer)| timer.at <= until)
                    .min_by(|(_, x), (_, y)| x.at.total_cmp(&y.at).then(x.id.cmp(&y.id)))
                    .map(|(index, _)| index);
                next.map(|index| timers.remove(index))
            };
            let Some(timer) = due else { break };
            {
                let mut clock = self.clock.lock();
                *clock = clock.max(timer.at);
            }
            (timer.callback)();
        }
        *self.clock.lock() = until;
    }
}

mod conversation_context {
    use super::*;

    #[tokio::test]
    async fn returns_the_whole_transcript_without_a_head_and_excludes_model_less_entries_from_messages()
     {
        let setup = setup().await;
        let first = setup.message(u("hi")).await;
        let note = setup
            .append(note_draft(json!({ "text": "display only" })))
            .await;
        let answer = setup.message(a("hello")).await;
        let view = setup.context().await;
        assert!(view.head.is_none());
        assert_eq!(ids(&view.entries), [first.id, note.id, answer.id]);
        assert_eq!(described(&view.messages), ["user:hi", "assistant:hello"]);
        setup.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn excludes_aborted_error_and_deferred_assistant_messages_but_keeps_their_raw_entries() {
        let setup = setup().await;
        setup.message(u("q")).await;
        let aborted = setup.message(stopped("partial", StopReason::Aborted)).await;
        setup.message(stopped("failed", StopReason::Error)).await;
        setup.message(stopped("later", StopReason::Deferred)).await;
        setup.message(stopped("done", StopReason::Length)).await;
        let view = setup.context().await;
        assert_eq!(view.entries.len(), 5);
        assert_eq!(view.entries[1].id, aborted.id);
        assert_eq!(described(&view.messages), ["user:q", "assistant:done"]);
        setup.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resolves_self_heads_and_uses_the_newest_head_marker() {
        let setup = setup().await;
        setup.message(u("old")).await;
        let reset = setup
            .append(head_draft(
                "reset",
                DraftHead::SelfEntry,
                Some(u("fresh start")),
            ))
            .await;
        assert_eq!(reset.head, Some(reset.id));
        let after = setup.message(a("after reset")).await;
        let mut view = setup.context().await;
        assert_eq!(view.head.as_ref().map(|head| head.id), Some(reset.id));
        assert_eq!(ids(&view.entries), [reset.id, after.id]);
        assert_eq!(
            described(&view.messages),
            ["user:fresh start", "assistant:after reset"]
        );

        // A compaction summary heads an earlier kept entry; older head markers in range drop out.
        let summary = setup
            .append(head_draft(
                "summary",
                DraftHead::Entry(after.id),
                Some(u("summary")),
            ))
            .await;
        let tail = setup.message(u("next")).await;
        view = setup.context().await;
        assert_eq!(view.head.as_ref().map(|head| head.id), Some(summary.id));
        assert_eq!(ids(&view.entries), [summary.id, after.id, tail.id]);
        assert_eq!(
            described(&view.messages),
            ["user:summary", "assistant:after reset", "user:next"]
        );
        setup.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn applies_the_newest_edit_per_target_within_the_active_range() {
        let setup = setup().await;
        let first = setup.message(u("first")).await;
        let second = setup.message(u("second")).await;
        setup
            .append(edits_draft(vec![replace(first.id, vec![u("first v2")])]))
            .await;
        setup
            .append(edits_draft(vec![replace(first.id, vec![u("first v3")])]))
            .await;
        setup.append(edits_draft(vec![omit(second.id)])).await;
        let mut view = setup.context().await;
        assert_eq!(view.entries.len(), 5);
        assert_eq!(described(&view.messages), ["user:first v3"]);

        // Edits before the active range no longer apply.
        let reset = setup
            .append(head_draft("reset", DraftHead::Entry(second.id), None))
            .await;
        view = setup.context().await;
        assert_eq!(view.head.as_ref().map(|head| head.id), Some(reset.id));
        assert_eq!(described(&view.messages), Vec::<String>::new());
        setup
            .append(edits_draft(vec![replace(second.id, vec![u("second v2")])]))
            .await;
        view = setup.context().await;
        assert_eq!(described(&view.messages), ["user:second v2"]);
        setup.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_positional_system_messages_and_orders_tool_results_by_call_order() {
        let setup = setup().await;
        setup
            .message_of(sys(&[("preamble", Some("You help."))]), "pi.system")
            .await;
        setup.message(u("run tools")).await;
        setup.message(a_with("calling", &["b", "a"], None)).await;
        setup.message(res("a")).await;
        setup
            .append(message_draft(sys(&[("cwd", Some("/repo"))]), "pi.system"))
            .await;
        setup.message(res("b")).await;
        setup.message(res("zz")).await;
        setup.message(a("done")).await;
        let view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "system:preamble",
                "user:run tools",
                "assistant:calling",
                "result:b:result b",
                "result:a:result a",
                "system:cwd",
                "assistant:done",
            ]
        );
        setup.harness.close(&context()).await.unwrap();
    }

    // #10542
    #[tokio::test]
    async fn leads_with_a_system_message_that_only_user_messages_precede_and_keeps_later_ones_in_place()
     {
        let setup = setup().await;
        setup.message(u("first")).await;
        setup.message(u("steered")).await;
        setup
            .message_of(sys(&[("preamble", Some("You help."))]), "pi.system")
            .await;
        setup.message(a("answer")).await;
        setup.message(u("next")).await;
        setup
            .message_of(sys(&[("cwd", Some("/repo"))]), "pi.system")
            .await;
        let mut view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "system:preamble",
                "user:first",
                "user:steered",
                "assistant:answer",
                "user:next",
                "system:cwd",
            ]
        );
        // Stored order and contributions stay as committed.
        let contributed: Vec<Message> = view.contributions.iter().flatten().cloned().collect();
        assert_eq!(
            described(&contributed)[..3],
            ["user:first", "user:steered", "system:preamble"]
        );

        // After a reset, the baseline written after the handoff leads too.
        setup
            .append(head_draft(
                "reset",
                DraftHead::SelfEntry,
                Some(u("handoff")),
            ))
            .await;
        setup
            .message_of(sys(&[("preamble", Some("Baseline."))]), "pi.system")
            .await;
        view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            ["system:preamble", "user:handoff"]
        );
        setup.harness.close(&context()).await.unwrap();
    }

    // #10904
    #[tokio::test]
    async fn leads_with_the_baseline_after_a_compaction_that_keeps_assistant_messages() {
        let setup = setup().await;
        setup.message(u("old")).await;
        let kept = setup.message(u("kept")).await;
        setup.message(a_with("calling", &["a"], None)).await;
        setup.message(res("a")).await;
        setup.message(a("answer")).await;
        setup
            .append(head_draft(
                "summary",
                DraftHead::Entry(kept.id),
                Some(u("summary")),
            ))
            .await;
        setup.message(u("next")).await;
        setup
            .message_of(sys(&[("preamble", Some("Baseline."))]), "pi.system")
            .await;
        let mut view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "system:preamble",
                "user:summary",
                "user:kept",
                "assistant:calling",
                "result:a:result a",
                "assistant:answer",
                "user:next",
            ]
        );

        // Later system messages stay in place.
        setup.message(a("done")).await;
        setup
            .message_of(sys(&[("cwd", Some("/repo"))]), "pi.system")
            .await;
        view = setup.context().await;
        let messages = described(&view.messages);
        assert_eq!(messages[..2], ["system:preamble", "user:summary"]);
        assert_eq!(
            messages[messages.len() - 2..],
            ["assistant:done", "system:cwd"]
        );
        setup.harness.close(&context()).await.unwrap();
    }

    // #10904
    #[tokio::test]
    async fn leads_with_a_baseline_written_after_the_first_answers_when_the_agent_had_no_section_or_tool_before()
     {
        let setup = setup().await;
        setup.message_of(u("first"), "pi.user").await;
        setup.message_of(a("answer"), "pi.assistant").await;
        setup.message_of(u("next"), "pi.user").await;
        setup
            .message_of(sys(&[("plan", Some("Plan."))]), "pi.system")
            .await;
        let view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            ["system:plan", "user:first", "assistant:answer", "user:next"]
        );
        setup.harness.close(&context()).await.unwrap();
    }

    // #10904
    #[tokio::test]
    async fn keeps_system_messages_other_than_the_baseline_in_place_once_an_assistant_message_precedes_them()
     {
        let setup = setup().await;
        setup.message(u("first")).await;
        setup.message(a("answer")).await;
        // Another kind's system message is positional; the baseline after it is not the first system message.
        setup
            .message_of(sys(&[("note", Some("From here on."))]), "host.note")
            .await;
        setup
            .message_of(sys(&[("preamble", Some("Baseline."))]), "pi.system")
            .await;
        let mut view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "user:first",
                "assistant:answer",
                "system:note",
                "system:preamble",
            ]
        );

        // After a compaction that keeps the other kind's system message, the new baseline does not move ahead of it.
        let kept = setup.message(u("kept")).await;
        setup.message(a("kept answer")).await;
        setup
            .message_of(sys(&[("mode", Some("plan"))]), "host.note")
            .await;
        setup
            .append(head_draft(
                "summary",
                DraftHead::Entry(kept.id),
                Some(u("summary")),
            ))
            .await;
        setup.message(u("next")).await;
        setup
            .message_of(sys(&[("preamble", Some("Baseline."))]), "pi.system")
            .await;
        view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "user:summary",
                "user:kept",
                "assistant:kept answer",
                "system:mode",
                "user:next",
                "system:preamble",
            ]
        );
        setup.harness.close(&context()).await.unwrap();
    }

    // #10904
    #[tokio::test]
    async fn does_not_lead_with_a_first_system_entry_written_after_another_system_message_even_once_that_is_omitted()
     {
        let setup = setup().await;
        let host = setup
            .message_of(
                sys(&[("legacy", Some("Use the legacy format."))]),
                "host.system",
            )
            .await;
        setup.message(u("first")).await;
        setup.message(a("answer")).await;
        // Generation wrote this entry against the host's message: it only removes a section, so it is no baseline.
        setup
            .message_of(sys(&[("legacy", None)]), "pi.system")
            .await;
        setup.append(edits_draft(vec![omit(host.id)])).await;
        let mut view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            ["user:first", "assistant:answer", "system:legacy"]
        );

        // The same holds for a system message an edit put before it.
        let other = super::setup().await;
        let first = other.message(u("first")).await;
        other
            .append(edits_draft(vec![replace(
                first.id,
                vec![u("first"), sys(&[("note", Some("Note."))])],
            )]))
            .await;
        other.message(a("answer")).await;
        other.message_of(sys(&[("note", None)]), "pi.system").await;
        other
            .append(edits_draft(vec![replace(first.id, vec![u("first")])]))
            .await;
        view = other.context().await;
        assert_eq!(
            described(&view.messages),
            ["user:first", "assistant:answer", "system:note"]
        );
        setup.harness.close(&context()).await.unwrap();
        other.harness.close(&context()).await.unwrap();
    }

    // #10904
    #[tokio::test]
    async fn does_not_lead_with_a_retained_edited_or_later_system_entry_in_place_of_the_baseline() {
        let setup = setup().await;
        let kept = setup.message(u("kept")).await;
        setup.message(a("answer")).await;
        let retained = setup
            .message_of(sys(&[("cwd", Some("/repo"))]), "pi.system")
            .await;
        // Before generation writes the baseline after the head marker, a retained system entry stays in place.
        setup
            .append(head_draft(
                "summary",
                DraftHead::Entry(kept.id),
                Some(u("summary")),
            ))
            .await;
        setup.message(u("next")).await;
        let mut view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "user:summary",
                "user:kept",
                "assistant:answer",
                "system:cwd",
                "user:next",
            ]
        );

        // The baseline omits the retained entry, as generation writes it, and leads.
        let baseline = setup
            .append(EntryDraft {
                model: Some(vec![sys(&[("preamble", Some("Baseline."))])]),
                edits: Some(vec![omit(retained.id)]),
                ..EntryDraft::new("pi.system")
            })
            .await;
        setup.message(a("done")).await;
        setup
            .message_of(sys(&[("preamble", None)]), "pi.system")
            .await;
        view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "system:preamble",
                "user:summary",
                "user:kept",
                "assistant:answer",
                "user:next",
                "assistant:done",
                "system:preamble",
            ]
        );

        // An omitted baseline leaves no message to lead; the delta after it is not a baseline and stays in place.
        setup.append(edits_draft(vec![omit(baseline.id)])).await;
        view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "user:summary",
                "user:kept",
                "assistant:answer",
                "user:next",
                "assistant:done",
                "system:preamble",
            ]
        );

        // A replacement of the baseline is not one either.
        setup
            .append(edits_draft(vec![replace(
                baseline.id,
                vec![sys(&[("other", Some("Other."))])],
            )]))
            .await;
        view = setup.context().await;
        assert_eq!(
            described(&view.messages),
            [
                "user:summary",
                "user:kept",
                "assistant:answer",
                "user:next",
                "system:other",
                "assistant:done",
                "system:preamble",
            ]
        );
        setup.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn synthesizes_missing_tool_results_after_a_fork_and_drops_results_cut_from_their_call() {
        let setup = setup().await;
        setup.message(u("go")).await;
        let call = setup.message(a_with("calling", &["x", "y"], None)).await;
        setup.message(res("x")).await;
        let second = setup.message(res("y")).await;
        let child = setup
            .root
            .fork(call.id, ownerless(), &context())
            .await
            .unwrap();
        let child_view = child.context(&context(), None).await.unwrap();
        assert_eq!(
            described(&child_view.messages),
            [
                "user:go",
                "assistant:calling",
                "result:x:error",
                "result:y:error",
            ]
        );
        let missing = serde_json::to_value(&child_view.messages[2]).unwrap();
        assert_eq!(missing["role"], "toolResult");
        assert_eq!(missing["toolName"], "tool-x");
        assert_eq!(missing["details"]["reason"], "missing_result");

        // A head between a call and its results leaves stray results that are not sent.
        setup
            .append(head_draft("reset", DraftHead::Entry(second.id), None))
            .await;
        let parent_view = setup.context().await;
        assert_eq!(described(&parent_view.messages), Vec::<String>::new());
        assert_eq!(
            parent_view
                .entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["reset", "message"]
        );
        setup.harness.close(&context()).await.unwrap();
    }

    // #10512
    #[tokio::test]
    async fn reads_the_context_as_of_an_earlier_entry_as_a_fork_at_that_entry_starts() {
        let setup = setup().await;
        let root = setup.root.clone();
        let first = setup.message(u("first")).await;
        let call = setup.message(a_with("calling", &["x", "y"], None)).await;
        let result = setup.message(res("x")).await;
        setup.message(res("y")).await;
        let edit = setup
            .append(edits_draft(vec![replace(first.id, vec![u("first v2")])]))
            .await;
        let reset = setup
            .append(head_draft(
                "reset",
                DraftHead::SelfEntry,
                Some(u("fresh start")),
            ))
            .await;
        let tail = setup.message(a("after reset")).await;

        for at in [&first, &call, &result, &edit, &reset, &tail] {
            let fork = root.fork(at.id, ownerless(), &context()).await.unwrap();
            assert_eq!(
                root.context(&context(), Some(at.id)).await.unwrap(),
                fork.context(&context(), None).await.unwrap()
            );
        }
        // Stepped back before the edit and the reset: neither applies, and a cut call gets synthesized results.
        assert_eq!(
            described(
                &root
                    .context(&context(), Some(call.id))
                    .await
                    .unwrap()
                    .messages
            ),
            [
                "user:first",
                "assistant:calling",
                "result:x:error",
                "result:y:error",
            ]
        );
        assert_eq!(
            root.context(&context(), Some(tail.id)).await.unwrap(),
            setup.context().await
        );
        assert_eq!(
            root.context(&context(), None).await.unwrap(),
            setup.context().await
        );

        let other = root.fork(first.id, ownerless(), &context()).await.unwrap();
        let error = other
            .context(&context(), Some(tail.id))
            .await
            .expect_err("the entry is not visible");
        assert!(error.to_string().contains("is not visible"), "{error}");
        setup.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn extends_a_task_s_context_read_with_only_newer_entries() {
        let counting = counting_setup(CountingOptions::default()).await;
        let root = counting.root.clone();
        let root_id = root.id();
        let first = counting.first.clone();
        let scanned = counting.scanned.clone();
        let reads = task(
            "test.context-reads",
            "run",
            vec![(
                "run",
                phase(move |_task, runtime, task_context| {
                    let (root, first, scanned) = (root.clone(), first.clone(), scanned.clone());
                    async move {
                        let read = |at: Option<EntryId>| {
                            let (runtime, scanned, task_context) =
                                (runtime.clone(), scanned.clone(), task_context.clone());
                            async move {
                                let before = scanned.load(Ordering::SeqCst);
                                let view =
                                    runtime.context(root_id, &task_context, at).await.unwrap();
                                (view, scanned.load(Ordering::SeqCst) - before)
                            }
                        };
                        let whole = || {
                            let (root, task_context) = (root.clone(), task_context.clone());
                            async move { root.context(&task_context, None).await.unwrap() }
                        };
                        let (initial, _) = read(None).await;
                        assert_eq!(initial, whole().await);

                        // Three new entries: the kept range took them as they were committed, so the read scans
                        // nothing.
                        write(
                            &runtime,
                            root_id,
                            message_draft(u("new"), "message"),
                            &task_context,
                        )
                        .await;
                        write(
                            &runtime,
                            root_id,
                            note_draft(json!({ "text": "display only" })),
                            &task_context,
                        )
                        .await;
                        write(
                            &runtime,
                            root_id,
                            message_draft(a("answer"), "message"),
                            &task_context,
                        )
                        .await;
                        let extended = read(None).await;
                        assert_eq!(extended.1, 0);
                        assert_eq!(extended.0, whole().await);

                        // A newer edit of an older entry applies to the extended range.
                        write(
                            &runtime,
                            root_id,
                            edits_draft(vec![omit(first.id)]),
                            &task_context,
                        )
                        .await;
                        let edited = read(None).await;
                        assert_eq!(edited.1, 0);
                        assert_eq!(edited.0, whole().await);
                        assert!(!described(&edited.0.messages).contains(&"user:first".to_owned()));

                        // An earlier cutoff reuses the range.
                        let cutoff = read(Some(extended.0.entries.last().unwrap().id)).await;
                        assert_eq!(cutoff.1, 0);
                        assert_eq!(cutoff.0, extended.0);

                        // A new head marker changes the range: read it whole.
                        write(
                            &runtime,
                            root_id,
                            head_draft("reset", DraftHead::SelfEntry, Some(u("fresh"))),
                            &task_context,
                        )
                        .await;
                        let reset = read(None).await;
                        assert_eq!(reset.0, whole().await);
                        assert_eq!(described(&reset.0.messages), ["user:fresh"]);

                        finish(&runtime, done(), &task_context).await
                    }
                }),
            )],
        );
        add_task(&counting.registry, AnyTask::new(reads.clone()), None);
        let id = create(
            counting.harness.as_ref(),
            &reads,
            json!({}),
            conversation_task(root_id),
        )
        .await;
        counting.harness.resume().unwrap();
        let outcome = wait_done(counting.harness.as_ref(), id, &counting.reports).await;
        assert_eq!(outcome, Some(done_outcome()));
        counting.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_conversation_s_context_read_across_its_tasks_and_for_the_retention_period_once_idle()
     {
        let clock = Arc::new(Mutex::new(1_000.0));
        let now = {
            let clock = clock.clone();
            Arc::new(move || *clock.lock()) as Arc<dyn Fn() -> f64 + Send + Sync>
        };
        let counting = counting_setup(CountingOptions {
            now: Some(now),
            ..CountingOptions::default()
        })
        .await;
        let root = counting.root.clone();
        let root_id = root.id();
        let rows: Arc<Mutex<IndexMap<String, usize>>> = Arc::default();
        let read: Read = {
            let (rows, scanned, root) = (rows.clone(), counting.scanned.clone(), root.clone());
            Arc::new(move |name, load, task_context| {
                let (rows, scanned, root) = (rows.clone(), scanned.clone(), root.clone());
                async move {
                    let before = scanned.load(Ordering::SeqCst);
                    let view = load.await.unwrap();
                    rows.lock()
                        .insert(name, scanned.load(Ordering::SeqCst) - before);
                    assert_eq!(view, root.context(&task_context, None).await.unwrap());
                }
                .boxed()
            })
        };
        let context_of = move |runtime: &Runtime, task_context: &Context| {
            let (runtime, task_context) = (runtime.clone(), task_context.clone());
            async move { runtime.context(root_id, &task_context, None).await }.boxed()
        };
        let child = task(
            "test.context-child",
            "run",
            vec![(
                "run",
                phase({
                    let read = read.clone();
                    move |_task, runtime, task_context| {
                        let read = read.clone();
                        async move {
                            write(
                                &runtime,
                                root_id,
                                message_draft(u("from child"), "message"),
                                &task_context,
                            )
                            .await;
                            read(
                                "child".to_owned(),
                                context_of(&runtime, &task_context),
                                task_context.clone(),
                            )
                            .await;
                            finish(&runtime, done(), &task_context).await
                        }
                    }
                }),
            )],
        );
        let parent = task(
            "test.context-parent",
            "start",
            vec![
                (
                    "start",
                    phase({
                        let (read, child) = (read.clone(), child.clone());
                        move |_task, runtime, task_context| {
                            let (read, child) = (read.clone(), child.clone());
                            async move {
                                read(
                                    "parent".to_owned(),
                                    context_of(&runtime, &task_context),
                                    task_context.clone(),
                                )
                                .await;
                                let task_id = runtime.task_id();
                                runtime
                                    .commit(
                                        Box::new(move |tx, _current| {
                                            async move {
                                                let child = tx
                                                    .create_task(
                                                        &child,
                                                        json!({}),
                                                        TaskOptions {
                                                            conversation_id: Some(root_id),
                                                            ..TaskOptions::new(
                                                                TaskOwnership::Task { task_id },
                                                            )
                                                        },
                                                    )
                                                    .await?;
                                                Ok(Some(NextTaskState::Waiting {
                                                    checkpoint: json!({ "phase": "after" }),
                                                    on: vec![child],
                                                    policy: JoinPolicy::AllSettled,
                                                }))
                                            }
                                            .boxed()
                                        }),
                                        &task_context,
                                        None,
                                    )
                                    .await
                            }
                        }
                    }),
                ),
                (
                    "after",
                    phase({
                        let read = read.clone();
                        move |_task, runtime, task_context| {
                            let read = read.clone();
                            async move {
                                read(
                                    "after".to_owned(),
                                    context_of(&runtime, &task_context),
                                    task_context.clone(),
                                )
                                .await;
                                finish(&runtime, done(), &task_context).await
                            }
                        }
                    }),
                ),
            ],
        );
        let probe = probe_task(read.clone());
        for each in [&child, &parent, &probe] {
            add_task(&counting.registry, AnyTask::new(each.clone()), None);
        }
        counting.harness.resume().unwrap();
        let harness = counting.harness.clone();
        let parent_id = create(
            harness.as_ref(),
            &parent,
            json!({}),
            conversation_task(root_id),
        )
        .await;
        assert_eq!(
            wait_done(harness.as_ref(), parent_id, &counting.reports).await,
            Some(done_outcome())
        );
        root.wait_for_idle(&context()).await.unwrap();
        let probe_run = |name: &'static str| {
            let (harness, probe, root, reports) = (
                harness.clone(),
                probe.clone(),
                root.clone(),
                counting.reports.clone(),
            );
            async move {
                let id = create(
                    harness.as_ref(),
                    &probe,
                    json!({ "name": name }),
                    conversation_task(root_id),
                )
                .await;
                assert_eq!(
                    wait_done(harness.as_ref(), id, &reports).await,
                    Some(done_outcome())
                );
                root.wait_for_idle(&context()).await.unwrap();
            }
        };
        probe_run("idle").await;
        *clock.lock() += 600_000.0;
        probe_run("expired").await;
        // The Session knows the bounds, and the kept range takes each committed entry, so only a first read scans:
        // the parent's, and the probe's after the retention period, which reads the whole transcript again.
        let expected: IndexMap<String, usize> = [
            ("parent", 21),
            ("child", 0),
            ("after", 0),
            ("idle", 0),
            ("expired", 22),
        ]
        .into_iter()
        .map(|(name, rows)| (name.to_owned(), rows))
        .collect();
        assert_eq!(*rows.lock(), expected);
        harness.close(&context()).await.unwrap();
    }

    /// Deterministic pseudo-random numbers (32-bit LCG, high bits).
    struct Lcg(u32);

    impl Lcg {
        fn random(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            ((f64::from(self.0) / 2f64.powi(32)) * n as f64).floor() as usize
        }
    }

    /// What one step of the random transcript wrote, and the state it draws from.
    struct Steps {
        random: Lcg,
        seen: IndexMap<String, usize>,
        written: Vec<EntryRecord>,
        calls: Vec<String>,
        next: usize,
    }

    impl Steps {
        fn count(&mut self, category: &str) {
            *self.seen.entry(category.to_owned()).or_default() += 1;
        }

        fn next_id(&mut self) -> usize {
            let next = self.next;
            self.next += 1;
            next
        }

        fn draft(&mut self) -> EntryDraft {
            let pick = self.random.random(14);
            if pick < 3 {
                self.count("user");
                let text = format!("u{}", self.next_id());
                return message_draft(u(&text), "message");
            }
            if pick < 5 {
                let length = self.random.random(3);
                let ids: Vec<String> = (0..length)
                    .map(|_| format!("c{}", self.next_id()))
                    .collect();
                self.calls.extend(ids.iter().cloned());
                let stop_reason = [StopReason::Aborted, StopReason::Error, StopReason::Deferred]
                    .get(self.random.random(9))
                    .copied();
                self.count(match stop_reason {
                    Some(StopReason::Aborted) => "aborted",
                    Some(StopReason::Error) => "error",
                    Some(StopReason::Deferred) => "deferred",
                    _ => "assistant",
                });
                let text = format!("a{}", self.next_id());
                let calls: Vec<&str> = ids.iter().map(String::as_str).collect();
                return message_draft(a_with(&text, &calls, stop_reason), "message");
            }
            if pick < 8 {
                let matched = !self.calls.is_empty() && self.random.random(5) > 0;
                self.count(if matched { "result" } else { "stray result" });
                let id = if matched {
                    let index = self.random.random(self.calls.len());
                    self.calls.remove(index)
                } else {
                    format!("stray{}", self.next_id())
                };
                return message_draft(res(&id), "message");
            }
            if pick < 9 {
                // `pi.system` entries can be the baseline that leads the context (#10904).
                let kind = if self.random.random(2) == 0 {
                    "pi.system"
                } else {
                    "message"
                };
                self.count(if kind == "pi.system" {
                    "baseline system"
                } else {
                    "system"
                });
                let text = format!("v{}", self.next_id());
                return message_draft(sys(&[("s", Some(&text))]), kind);
            }
            if pick < 10 {
                self.count("note");
                let n = self.next_id();
                return note_draft(json!({ "n": n }));
            }
            let index = self.random.random(self.written.len());
            let target = self.written.get(index).map(|entry| entry.id);
            if pick < 12
                && let Some(target) = target
            {
                let omitted = self.random.random(2) == 0;
                self.count(if omitted { "omit" } else { "replace" });
                let edit = if omitted {
                    omit(target)
                } else {
                    let text = format!("r{}", self.next_id());
                    replace(target, vec![u(&text)])
                };
                return edits_draft(vec![edit]);
            }
            if pick < 13
                && let Some(target) = target
            {
                self.count("head");
                let text = format!("h{}", self.next_id());
                return head_draft("summary", DraftHead::Entry(target), Some(u(&text)));
            }
            self.count("user");
            let text = format!("u{}", self.next_id());
            message_draft(u(&text), "message")
        }
    }

    #[tokio::test]
    async fn derives_the_same_view_from_extended_reads_as_from_whole_reads() {
        let counting = counting_setup(CountingOptions::default()).await;
        let root = counting.root.clone();
        let root_id = root.id();
        let state = Arc::new(Mutex::new(Steps {
            random: Lcg(7),
            seen: IndexMap::new(),
            written: Vec::new(),
            calls: Vec::new(),
            next: 0,
        }));
        let steps = task(
            "test.context-steps",
            "run",
            vec![(
                "run",
                phase({
                    let (root, state) = (root.clone(), state.clone());
                    move |_task, runtime, task_context| {
                        let (root, state) = (root.clone(), state.clone());
                        async move {
                            let append = |conversation_id: ConversationId| {
                                let (runtime, state, task_context) =
                                    (runtime.clone(), state.clone(), task_context.clone());
                                async move {
                                    let kept = state.clone();
                                    runtime
                                        .commit(
                                            Box::new(move |tx, _current| {
                                                async move {
                                                    let added = 1 + kept.lock().random.random(3);
                                                    for _ in 0..added {
                                                        let draft = kept.lock().draft();
                                                        let entry = tx
                                                            .append_entry(conversation_id, draft)
                                                            .await?;
                                                        kept.lock().written.push(entry);
                                                    }
                                                    Ok(None)
                                                }
                                                .boxed()
                                            }),
                                            &task_context,
                                            None,
                                        )
                                        .await
                                        .unwrap();
                                }
                            };
                            for step in 0..150 {
                                append(root_id).await;
                                let whole = root.context(&task_context, None).await.unwrap();
                                assert_eq!(
                                    runtime.context(root_id, &task_context, None).await.unwrap(),
                                    whole
                                );
                                let contributed: Vec<Message> =
                                    whole.contributions.iter().flatten().cloned().collect();
                                let first = contributed
                                    .iter()
                                    .position(|message| matches!(message, Message::System(_)));
                                if let Some(first) = first
                                    && first > 0
                                    && whole.messages.first() == Some(&contributed[first])
                                    && contributed[..first]
                                        .iter()
                                        .any(|message| matches!(message, Message::Assistant(_)))
                                {
                                    state.lock().count("baseline past assistant");
                                }
                                if step % 10 == 9 {
                                    // Overlapping reads, one with an earlier cutoff, share the kept range.
                                    let at = {
                                        let state = &mut *state.lock();
                                        let index = state.random.random(state.written.len());
                                        state.written[index].id
                                    };
                                    let (whole, cut) = futures::join!(
                                        runtime.context(root_id, &task_context, None),
                                        runtime.context(root_id, &task_context, Some(at)),
                                    );
                                    assert_eq!(
                                        whole.unwrap(),
                                        root.context(&task_context, None).await.unwrap()
                                    );
                                    assert_eq!(
                                        cut.unwrap(),
                                        root.context(&task_context, Some(at)).await.unwrap()
                                    );
                                }
                            }
                            // A fork sees its parent's entries through the fork point and extends with its own.
                            let at = {
                                let state = &mut *state.lock();
                                let index = state.random.random(state.written.len());
                                state.written[index].id
                            };
                            let fork = root.fork(at, ownerless(), &task_context).await.unwrap();
                            for _ in 0..20 {
                                assert_eq!(
                                    runtime
                                        .context(fork.id(), &task_context, None)
                                        .await
                                        .unwrap(),
                                    fork.context(&task_context, None).await.unwrap()
                                );
                                append(fork.id()).await;
                            }
                            finish(&runtime, done(), &task_context).await
                        }
                    }
                }),
            )],
        );
        add_task(&counting.registry, AnyTask::new(steps.clone()), None);
        counting.harness.resume().unwrap();
        let id = create(
            counting.harness.as_ref(),
            &steps,
            json!({}),
            conversation_task(root_id),
        )
        .await;
        assert_eq!(
            wait_done(counting.harness.as_ref(), id, &counting.reports).await,
            Some(done_outcome())
        );
        let categories = [
            "user",
            "assistant",
            "aborted",
            "error",
            "deferred",
            "result",
            "stray result",
            "system",
            "baseline system",
            "baseline past assistant",
            "note",
            "omit",
            "replace",
            "head",
        ];
        let seen = state.lock().seen.clone();
        for category in categories {
            assert!(
                seen.get(category).copied().unwrap_or(0) > 0,
                "{category} in {seen:?}"
            );
        }
        counting.harness.close(&context()).await.unwrap();
    }

    // #10904
    #[tokio::test]
    async fn finds_the_baseline_among_the_entries_an_extended_read_adds() {
        let counting = counting_setup(CountingOptions::default()).await;
        let root = counting.root.clone();
        let root_id = root.id();
        let first = counting.first.clone();
        let scanned = counting.scanned.clone();
        let steps = task(
            "test.context-baseline",
            "run",
            vec![(
                "run",
                phase(move |_task, runtime, task_context| {
                    let (root, first, scanned) = (root.clone(), first.clone(), scanned.clone());
                    async move {
                        let append = |conversation_id: ConversationId, draft: EntryDraft| {
                            let (runtime, task_context) = (runtime.clone(), task_context.clone());
                            async move { write(&runtime, conversation_id, draft, &task_context).await }
                        };
                        let read = |conversation: Arc<dyn Conversation>| {
                            let (runtime, task_context, scanned) =
                                (runtime.clone(), task_context.clone(), scanned.clone());
                            async move {
                                let before = scanned.load(Ordering::SeqCst);
                                let view = runtime
                                    .context(conversation.id(), &task_context, None)
                                    .await
                                    .unwrap();
                                let rows = scanned.load(Ordering::SeqCst) - before;
                                assert_eq!(
                                    view,
                                    conversation.context(&task_context, None).await.unwrap()
                                );
                                (described(&view.messages), rows)
                            }
                        };

                        // The cached range has answers and no system message; the baseline arrives in a later read.
                        assert_eq!(read(root.clone()).await.0[0], "user:first");
                        append(
                            root_id,
                            message_draft(sys(&[("plan", Some("Plan."))]), "pi.system"),
                        )
                        .await;
                        let mut read2 = read(root.clone()).await;
                        // Nothing: the kept range took the added entry as it was committed.
                        assert_eq!(read2.1, 0);
                        assert_eq!(
                            read2.0[..3],
                            ["system:plan", "user:first", "assistant:old 0"]
                        );

                        // A system message the cached range already has keeps a later first `pi.system` entry in
                        // place.
                        let fork = root
                            .fork(first.id, ownerless(), &task_context)
                            .await
                            .unwrap();
                        append(fork.id(), message_draft(a("answer"), "message")).await;
                        append(
                            fork.id(),
                            message_draft(sys(&[("note", Some("Note."))]), "host.system"),
                        )
                        .await;
                        assert_eq!(
                            read(fork.clone()).await.0,
                            ["user:first", "assistant:answer", "system:note"]
                        );
                        append(
                            fork.id(),
                            message_draft(sys(&[("note", None)]), "pi.system"),
                        )
                        .await;
                        read2 = read(fork.clone()).await;
                        assert_eq!(read2.1, 0);
                        assert_eq!(
                            read2.0,
                            [
                                "user:first",
                                "assistant:answer",
                                "system:note",
                                "system:note"
                            ]
                        );

                        // An omitted system message still rules out a later baseline; the extended read keeps that.
                        let omitted = root
                            .fork(first.id, ownerless(), &task_context)
                            .await
                            .unwrap();
                        append(omitted.id(), message_draft(a("answer"), "message")).await;
                        let host = append(
                            omitted.id(),
                            message_draft(sys(&[("legacy", Some("Legacy."))]), "host.system"),
                        )
                        .await;
                        append(omitted.id(), edits_draft(vec![omit(host.id)])).await;
                        assert_eq!(
                            read(omitted.clone()).await.0,
                            ["user:first", "assistant:answer"]
                        );
                        append(
                            omitted.id(),
                            message_draft(sys(&[("legacy", None)]), "pi.system"),
                        )
                        .await;
                        read2 = read(omitted.clone()).await;
                        assert_eq!(read2.1, 0);
                        assert_eq!(read2.0, ["user:first", "assistant:answer", "system:legacy"]);

                        // A first `pi.system` entry without a system message leaves no baseline for a later one to
                        // take.
                        let empty = root
                            .fork(first.id, ownerless(), &task_context)
                            .await
                            .unwrap();
                        append(empty.id(), EntryDraft::new("pi.system")).await;
                        append(empty.id(), message_draft(a("answer"), "message")).await;
                        assert_eq!(
                            read(empty.clone()).await.0,
                            ["user:first", "assistant:answer"]
                        );
                        append(
                            empty.id(),
                            message_draft(sys(&[("s", Some("Delta."))]), "pi.system"),
                        )
                        .await;
                        read2 = read(empty.clone()).await;
                        assert_eq!(read2.1, 0);
                        assert_eq!(read2.0, ["user:first", "assistant:answer", "system:s"]);
                        finish(&runtime, done(), &task_context).await
                    }
                }),
            )],
        );
        add_task(&counting.registry, AnyTask::new(steps.clone()), None);
        counting.harness.resume().unwrap();
        let id = create(
            counting.harness.as_ref(),
            &steps,
            json!({}),
            conversation_task(root_id),
        )
        .await;
        assert_eq!(
            wait_done(counting.harness.as_ref(), id, &counting.reports).await,
            Some(done_outcome())
        );
        counting.harness.close(&context()).await.unwrap();
    }

    /// Change a returned view as upstream tries to, and check that the next read is unchanged.
    fn change_view(view: &mut ContextView) {
        view.messages.clear();
        view.entries.pop();
        if let Some(Message::User(message)) = view
            .contributions
            .first_mut()
            .and_then(|contribution| contribution.first_mut())
        {
            message.content = UserMessageContent::Text("changed".to_owned());
        }
    }

    #[tokio::test]
    async fn keeps_returned_views_and_kept_ranges_apart() {
        let counting = counting_setup(CountingOptions::default()).await;
        let root = counting.root.clone();
        let root_id = root.id();
        let mutate = task(
            "test.context-mutate",
            "run",
            vec![(
                "run",
                phase(move |_task, runtime, task_context| {
                    let root = root.clone();
                    async move {
                        let mut view = runtime.context(root_id, &task_context, None).await.unwrap();
                        change_view(&mut view);
                        assert_eq!(
                            runtime.context(root_id, &task_context, None).await.unwrap(),
                            root.context(&task_context, None).await.unwrap()
                        );
                        finish(&runtime, done(), &task_context).await
                    }
                }),
            )],
        );
        add_task(&counting.registry, AnyTask::new(mutate.clone()), None);
        counting.harness.resume().unwrap();
        let id = create(
            counting.harness.as_ref(),
            &mutate,
            json!({}),
            conversation_task(root_id),
        )
        .await;
        assert_eq!(
            wait_done(counting.harness.as_ref(), id, &counting.reports).await,
            Some(done_outcome())
        );
        counting.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn freezes_kept_entries_deeply_even_when_storage_freezes_them_shallowly() {
        // Fresh copies of every record: Rust reads never share the stored values.
        let storage = Arc::new(CountingStorage {
            inner: Arc::new(MemoryStorage::new()),
            scanned: Arc::default(),
            hold: Arc::default(),
        });
        let (harness, registry, reports) = open_counted(storage, CountingOptions::default()).await;
        let root = harness.root(&context(), None).await.unwrap();
        let root_id = root.id();
        append_to(root.as_ref(), message_draft(u("hello"), "message")).await;
        let mutate = task(
            "test.context-shallow",
            "run",
            vec![(
                "run",
                phase(move |_task, runtime, task_context| async move {
                    let mut view = runtime.context(root_id, &task_context, None).await.unwrap();
                    if let Some(Message::User(message)) = view.messages.first_mut() {
                        message.content = UserMessageContent::Text("changed".to_owned());
                    }
                    let again = runtime.context(root_id, &task_context, None).await.unwrap();
                    assert_eq!(described(&again.messages), ["user:hello"]);
                    finish(&runtime, done(), &task_context).await
                }),
            )],
        );
        add_task(&registry, AnyTask::new(mutate.clone()), None);
        harness.resume().unwrap();
        let id = create(
            harness.as_ref(),
            &mutate,
            json!({}),
            conversation_task(root_id),
        )
        .await;
        assert_eq!(
            wait_done(harness.as_ref(), id, &reports).await,
            Some(done_outcome())
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn does_not_keep_a_read_that_finishes_after_its_task_ended() {
        let counting = counting_setup(CountingOptions {
            settings: Some(HarnessSettings {
                context_retention_ms: Some(0.0),
                ..HarnessSettings::default()
            }),
            ..CountingOptions::default()
        })
        .await;
        let root = counting.root.clone();
        let root_id = root.id();
        let scans = deferred::<()>();
        let probe_start = deferred::<()>();
        let late: Arc<Mutex<Option<LateRead>>> = Arc::default();
        let late_task = task(
            "test.context-late",
            "run",
            vec![(
                "run",
                phase({
                    let (hold, scans, late) = (counting.hold.clone(), scans.clone(), late.clone());
                    move |_task, runtime, task_context| {
                        let (hold, scans, late) = (hold.clone(), scans.clone(), late.clone());
                        async move {
                            *hold.lock() = Some(scans.promise.clone());
                            let reading = {
                                let (runtime, task_context) =
                                    (runtime.clone(), task_context.clone());
                                tokio::spawn(async move {
                                    runtime.context(root_id, &task_context, None).await
                                })
                            };
                            *late.lock() = Some(reading);
                            // Upstream's call starts the read at once; here it starts once spawned. The range scan
                            // takes the hold when it begins.
                            eventually(|| hold.lock().is_none()).await;
                            finish(&runtime, done(), &task_context).await
                        }
                    }
                }),
            )],
        );
        let rows: Arc<Mutex<IndexMap<String, usize>>> = Arc::default();
        let probe = probe_task({
            let (rows, scanned, probe_start) =
                (rows.clone(), counting.scanned.clone(), probe_start.clone());
            Arc::new(move |name, load, _task_context| {
                let (rows, scanned, probe_start) =
                    (rows.clone(), scanned.clone(), probe_start.clone());
                async move {
                    probe_start.promise.clone().await.unwrap();
                    let before = scanned.load(Ordering::SeqCst);
                    load.await.unwrap();
                    rows.lock()
                        .insert(name, scanned.load(Ordering::SeqCst) - before);
                }
                .boxed()
            })
        });
        for each in [&late_task, &probe] {
            add_task(&counting.registry, AnyTask::new(each.clone()), None);
        }
        counting.harness.resume().unwrap();
        let harness = counting.harness.clone();
        let late_id = create(
            harness.as_ref(),
            &late_task,
            json!({}),
            conversation_task(root_id),
        )
        .await;
        assert_eq!(
            wait_done(harness.as_ref(), late_id, &counting.reports).await,
            Some(done_outcome())
        );
        // The conversation is busy again when the late read finishes; its range must not be kept.
        let probe_id = create(
            harness.as_ref(),
            &probe,
            json!({ "name": "probe" }),
            conversation_task(root_id),
        )
        .await;
        scans.resolve(());
        let reading = late.lock().take().expect("the late read");
        let _ = reading.await.unwrap();
        probe_start.resolve(());
        assert_eq!(
            wait_done(harness.as_ref(), probe_id, &counting.reports).await,
            Some(done_outcome())
        );
        let expected: IndexMap<String, usize> = [("probe".to_owned(), 21)].into_iter().collect();
        assert_eq!(*rows.lock(), expected);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_an_idle_conversation_s_context_read_on_a_timer_when_nothing_else_runs() {
        let timers = FakeTimers::new();
        let counting = counting_setup(CountingOptions {
            settings: Some(HarnessSettings {
                context_retention_ms: Some(1_000.0),
                ..HarnessSettings::default()
            }),
            now: Some({
                let timers = timers.clone();
                Arc::new(move || timers.now())
            }),
            set_timer: Some(timers.set_timer()),
        })
        .await;
        let root = counting.root.clone();
        let root_id = root.id();
        let rows: Arc<Mutex<IndexMap<String, usize>>> = Arc::default();
        let probe = probe_task({
            let (rows, scanned) = (rows.clone(), counting.scanned.clone());
            Arc::new(move |name, load, _task_context| {
                let (rows, scanned) = (rows.clone(), scanned.clone());
                async move {
                    let before = scanned.load(Ordering::SeqCst);
                    load.await.unwrap();
                    rows.lock()
                        .insert(name, scanned.load(Ordering::SeqCst) - before);
                }
                .boxed()
            })
        });
        add_task(&counting.registry, AnyTask::new(probe.clone()), None);
        counting.harness.resume().unwrap();
        let harness = counting.harness.clone();
        let probe_run = |name: &'static str| {
            let (harness, probe, root, reports) = (
                harness.clone(),
                probe.clone(),
                root.clone(),
                counting.reports.clone(),
            );
            async move {
                let id = create(
                    harness.as_ref(),
                    &probe,
                    json!({ "name": name }),
                    conversation_task(root_id),
                )
                .await;
                assert_eq!(
                    wait_done(harness.as_ref(), id, &reports).await,
                    Some(done_outcome())
                );
                root.wait_for_idle(&context()).await.unwrap();
            }
        };
        let idle = timers.count();
        probe_run("first").await;
        assert_eq!(timers.count(), idle + 1);
        timers.advance(1_000.0);
        assert_eq!(timers.count(), idle);
        probe_run("second").await;
        let expected: IndexMap<String, usize> = [("first", 21), ("second", 21)]
            .into_iter()
            .map(|(name, rows)| (name.to_owned(), rows))
            .collect();
        assert_eq!(*rows.lock(), expected);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_a_conversation_s_context_read_once_idle_with_zero_retention() {
        let counting = counting_setup(CountingOptions {
            settings: Some(HarnessSettings {
                context_retention_ms: Some(0.0),
                ..HarnessSettings::default()
            }),
            ..CountingOptions::default()
        })
        .await;
        let root = counting.root.clone();
        let root_id = root.id();
        let rows: Arc<Mutex<IndexMap<String, usize>>> = Arc::default();
        let probe = probe_task({
            let (rows, scanned) = (rows.clone(), counting.scanned.clone());
            Arc::new(move |name, load, _task_context| {
                let (rows, scanned) = (rows.clone(), scanned.clone());
                async move {
                    let before = scanned.load(Ordering::SeqCst);
                    load.await.unwrap();
                    rows.lock()
                        .insert(name, scanned.load(Ordering::SeqCst) - before);
                }
                .boxed()
            })
        });
        add_task(&counting.registry, AnyTask::new(probe.clone()), None);
        counting.harness.resume().unwrap();
        for name in ["first", "second"] {
            let id = create(
                counting.harness.as_ref(),
                &probe,
                json!({ "name": name }),
                conversation_task(root_id),
            )
            .await;
            assert_eq!(
                wait_done(counting.harness.as_ref(), id, &counting.reports).await,
                Some(done_outcome())
            );
            root.wait_for_idle(&context()).await.unwrap();
        }
        let expected: IndexMap<String, usize> = [("first", 21), ("second", 21)]
            .into_iter()
            .map(|(name, rows)| (name.to_owned(), rows))
            .collect();
        assert_eq!(*rows.lock(), expected);
        counting.harness.close(&context()).await.unwrap();
    }
}
