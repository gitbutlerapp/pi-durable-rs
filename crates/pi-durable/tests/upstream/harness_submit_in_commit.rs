//! Port of packages/durable/test/harness-submit-in-commit.test.ts at upstream 0b251093e.
//!
//! Admission for hosts that must not start runs: `whenIdle: "reject"`, and `submit(tx, draft)` inside the caller's
//! commit (#11149).
//!
//! Deviations from upstream:
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle (`harness_impl`), with the caller's
//!   context where upstream passes `withTelemetry(caller, context)`.
//! - Submission records, `pi.live`, `pi.inbox` and recorded spans are compared as JSON with numbers written as
//!   JavaScript writes them (`crate::harness_inbox::js`); `expect.any(Number)` checks that the member is a number.
//! - `rejects.toBeInstanceOf(X)` downcasts the error to `X`; `rejects.toBe(failure)` compares the errors with
//!   `AbortReason::ptr_eq`.
//! - `new Proxy(tx, {})` is a [`Wrapped`] transaction that forwards every method to the commit's, and
//!   `{ doc: tx.doc.bind(tx) }` one that forwards only `doc` and fails the others as a missing method would. Rust has
//!   no Proxies; either is a transaction the Session did not make.
//! - `telemetry.startSpan(options, callback)` is `TelemetryContextExt::start_span`; the callback returns its value in
//!   `Ok`, as the commit's outcome is checked by the test, not by the span.
//! - The `test.admitting` task is typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`): its result is the
//!   submission ID as a JSON number. `tx.entry(UserEntry, id)` is `tx.entry(id)` kept only when `USER_ENTRY.is` it.
//! - A promise upstream creates and awaits later (`harness.abortTask()`) is a spawned task, so it runs from the same
//!   point.

use std::convert::Infallible;
use std::sync::{Arc, LazyLock};

use chord::context::{Context, with_telemetry};
use chord::delta::{Draft, Json};
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::{FauxResponseStep, RegisterFauxProviderOptions};
use pi_ai::types::{Message, UserMessageContent};
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::entries::USER_ENTRY;
use pi_durable::errors::{ConversationBusy, ConversationIdle, ReadAfterWrite};
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::types::{
    AgentChange, CommitValue, Conversation, ConversationCreateOptions, ConversationHandle, Harness,
    HarnessModels, HarnessOptions, HarnessSettingsSource, ModelRef, RootOptions, ToolReturn,
    downcast_commit,
};
use pi_durable::ids::id_from_number;
use pi_durable::signals::{SignalResult, SignalToken};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::Id as _;
use pi_durable::types::{
    CommonDocDefinition, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, CreatableTask, Cursor, DocArgs, DocDefinition, DocumentFork,
    DocumentHistory, DocumentSemantics, EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker,
    JsonObject, NextTaskState, Page, PhaseHandler, Session, SubmissionCreate, SubmissionId,
    SubmissionRecord, SubmissionSettlement, Task, TaskDefinition, TaskId, TaskOptions, TaskOutcome,
    TaskOwnership, TaskQuery, TaskRecord, Tx,
};
use pi_js::AbortReason;
use pi_telemetry::{
    InMemoryTelemetryContext, RecordedTelemetryLink, RecordedTelemetrySpan, SpanOptions,
    TelemetryContext, TelemetryContextExt,
};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, unanswered,
    wait_for,
};
use crate::harness_inbox::{
    answer, calls, commit, draft, failure as failed_answer, inbox_items, js, json_of, live, tool,
    tool_result,
};
use crate::harness_support::{add_task, add_tool};
use crate::session_support::{
    ControlledStorage, assert_match_object, assert_throws, context, message, plain_error,
};
use crate::task_support::{Deferred, completed, deferred};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

fn model() -> ModelRef {
    ModelRef {
        provider: "faux".to_owned(),
        model_id: "faux-1".to_owned(),
    }
}

fn agent() -> AgentChange {
    AgentChange {
        model: Some(Some(model())),
        ..AgentChange::default()
    }
}

/// `{ ownership: { kind: "ownerless" }, agent: { model: MODEL } }`.
fn ownerless() -> ConversationCreateOptions {
    ConversationCreateOptions {
        ownership: ConversationOwnership::Ownerless,
        agent: Some(agent()),
        init: None,
    }
}

fn setup() -> ChatSetup {
    chat_setup(RegisterFauxProviderOptions::default())
}

fn failure() -> FauxResponseStep {
    failed_answer("Invalid request").into()
}

/// A host's own conversation document.
static SENT: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define_doc(DocDefinition::<JsonObject> {
        common: CommonDocDefinition {
            kind: "test.sent".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(|| Ok(Json::from(json!({ "ids": [] })))),
        _value: std::marker::PhantomData,
    })
    .unwrap()
    .erased()
});

/// `harness.commit(change, commitContext)`, its outcome taken at the call.
fn harness_commit_in<T: Send + 'static>(
    harness: &dyn Harness,
    commit_context: &Context,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), commit_context, None)
}

/// `harness.commit(change, context)`.
fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_commit_in(harness, &context(), f)
}

/// `harness.commit((tx) => conversation.admit(tx, draft), context)`.
fn admit_in_commit(
    harness: &dyn Harness,
    conversation: &Arc<dyn Conversation>,
    value: JsonValue,
) -> BoxFuture<'static, Result<SubmissionId, AbortReason>> {
    let conversation = conversation.clone();
    harness_commit(harness, move |tx| {
        async move { conversation.admit(tx, draft(value)).await }.boxed()
    })
}

/// `pi.live`'s `run`, `None` when the document has no `run` member. A stored `"run": null` is `Some(Null)`, so
/// `assert_eq!(run_of(..), None)` fails on it as upstream's `toBeUndefined()` does.
async fn run_of(harness: &dyn Harness, conversation: ConversationId) -> Option<JsonValue> {
    live(harness, conversation)
        .await
        .and_then(|live| live.get("run").cloned())
}

#[track_caller]
fn assert_idle_error(error: &AbortReason) -> &ConversationIdle {
    error
        .downcast_ref::<ConversationIdle>()
        .unwrap_or_else(|| panic!("not ConversationIdle: {}", message(error)))
}

#[track_caller]
fn assert_read_after_write(error: &AbortReason) {
    assert!(
        error.downcast_ref::<ReadAfterWrite>().is_some(),
        "not ReadAfterWrite: {}",
        message(error)
    );
}

fn commit_count(storage: &ControlledStorage) -> usize {
    storage.commits.lock().len()
}

/// What [`open_busy`] opened.
struct Busy {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    storage: Arc<ControlledStorage>,
    first: Arc<dyn pi_durable::harness::types::Submission>,
}

/// Open a chat whose run hangs until aborted, and wait until it works on its first input.
async fn open_busy() -> Busy {
    let storage = Arc::new(ControlledStorage::new());
    let setup = setup();
    let busy = unanswered();
    setup.faux.set_responses(vec![busy.step]);
    let OpenedChat { harness, root } =
        open_chat(storage.clone(), &setup, OpenChatOptions::default())
            .await
            .unwrap();
    let first = root
        .submit(
            draft(json!({ "type": "input", "content": "work" })),
            &context(),
        )
        .await
        .unwrap();
    busy.reached.clone().await.unwrap();
    Busy {
        harness,
        root,
        storage,
        first,
    }
}

/// Open a chat whose Harness records telemetry.
async fn open_traced(
    setup: &ChatSetup,
    telemetry: &Arc<InMemoryTelemetryContext>,
) -> (Arc<dyn Harness>, Arc<dyn Conversation>) {
    let settings = setup.settings.clone();
    let harness = <dyn Harness>::open(
        Arc::new(MemoryStorage::new()),
        HarnessOptions {
            telemetry: Some(telemetry.clone() as Arc<dyn TelemetryContext>),
            models: HarnessModels::Models(setup.models.clone()),
            identity: None,
            registry: setup.registry.clone(),
            settings: Some(HarnessSettingsSource::Current(Arc::new(move || {
                Some(settings.lock().clone())
            }))),
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake: None,
            on_report: None,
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
                agent: Some(agent()),
                init: None,
            }),
        )
        .await
        .unwrap();
    (harness, root)
}

/// What [`add_hold`] installed.
struct Hold {
    reached: Deferred,
    release: Deferred,
    call: FauxResponseStep,
}

/// Install tool `hold`, which reports its call and waits for `release`; its first call answers `tool`.
fn add_hold(setup: &ChatSetup) -> Hold {
    let reached = deferred::<()>();
    let release = deferred::<()>();
    let (reach, released) = (reached.clone(), release.promise.clone());
    add_tool(
        &setup.registry,
        tool(
            "hold",
            "Holds until released",
            Arc::new(move |_, _, _| {
                let (reach, released) = (reach.clone(), released.clone());
                async move {
                    reach.resolve(());
                    released.await?;
                    Ok(ToolReturn::Result(tool_result(json!({ "output": [] }))))
                }
                .boxed()
            }),
        ),
        None,
    );
    Hold {
        reached,
        release,
        call: calls(&[("hold", "c1")]).into(),
    }
}

/// Settled status of submission `id`, polled without asking for progress (`Submission.wait()` would).
async fn settled_status(harness: &dyn Harness, id: SubmissionId) -> SubmissionRecord {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("the submission exists");
    let polled = submission.clone();
    wait_for(
        move || -> BoxFuture<'static, bool> {
            let polled = polled.clone();
            async move {
                let status = json_of(&polled.status(&context()).await.unwrap());
                status["status"] == "done" || status["status"] == "unanswered"
            }
            .boxed()
        },
        None,
    )
    .await;
    submission.status(&context()).await.unwrap()
}

/// The entry a settled input was placed at.
fn placed_entry(status: &SubmissionRecord) -> EntryId {
    let status = json_of(status);
    if status["type"] != "input" || status["status"] != "done" {
        panic!("Unexpected {}", status["status"]);
    }
    serde_json::from_value(status["entry"].clone()).expect("an entry ID")
}

/// `root.commit((tx) => tx.entry(UserEntry, id), context)`.
async fn user_entry(conversation: &dyn Conversation, id: EntryId) -> Option<EntryRecord> {
    commit(conversation, move |tx| {
        async move {
            Ok(tx
                .entry(id)
                .await?
                .filter(|entry| USER_ENTRY.is(Some(entry))))
        }
        .boxed()
    })
    .await
    .unwrap()
}

/// The `pi.durable.submit` span of submission `id`.
fn submit_span(spans: &[RecordedTelemetrySpan], id: SubmissionId) -> RecordedTelemetrySpan {
    spans
        .iter()
        .find(|span| {
            span.name == "pi.durable.submit"
                && js(&json!(span.attributes))["submission.id"] == json!(id.get())
        })
        .cloned()
        .expect("the submission's span")
}

fn span_named(spans: &[RecordedTelemetrySpan], name: &str) -> RecordedTelemetrySpan {
    spans
        .iter()
        .find(|span| span.name == name)
        .cloned()
        .unwrap_or_else(|| panic!("a span named {name}"))
}

/// The live task of `kind`.
async fn live_task(harness: &dyn Harness, kind: &str) -> TaskRecord {
    harness
        .inspect(&context())
        .await
        .unwrap()
        .tasks
        .into_iter()
        .find(|task| task.record.kind == kind)
        .unwrap_or_else(|| panic!("a live {kind} task"))
        .record
}

/// A transaction the Session did not make: `new Proxy(tx, {})`, which forwards every method, or
/// `{ doc: tx.doc.bind(tx) }` (`doc_only`), which has only `doc`.
struct Wrapped<'a> {
    tx: &'a dyn Tx,
    doc_only: bool,
}

/// What a wrapped transaction answers `as_any()` with: not a Session transaction.
static NOT_A_TRANSACTION: () = ();

impl Wrapped<'_> {
    fn method(&self, name: &str) -> Result<&dyn Tx, AbortReason> {
        if self.doc_only {
            return Err(plain_error(&format!("tx.{name} is not a function")));
        }
        Ok(self.tx)
    }
}

impl Tx for Wrapped<'_> {
    fn conversation(
        &self,
        id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<ConversationRecord>, AbortReason>> {
        match self.method("conversation") {
            Ok(tx) => tx.conversation(id),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn entry(&self, id: EntryId) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        match self.method("entry") {
            Ok(tx) => tx.entry(id),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn task(&self, id: TaskId) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>> {
        match self.method("task") {
            Ok(tx) => tx.task(id),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn scan_conversations(
        &self,
        query: ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<ConversationRecord, Cursor>, AbortReason>> {
        match self.method("scanConversations") {
            Ok(tx) => tx.scan_conversations(query, limit, cursor),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn scan_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        match self.method("scanEntries") {
            Ok(tx) => tx.scan_entries(query, limit, cursor),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn latest_head_marker(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<HeadMarker>, AbortReason>> {
        match self.method("latestHeadMarker") {
            Ok(tx) => tx.latest_head_marker(conversation_id),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn latest_entry_id(
        &self,
        conversation_id: ConversationId,
    ) -> BoxFuture<'static, Result<Option<EntryId>, AbortReason>> {
        match self.method("latestEntryId") {
            Ok(tx) => tx.latest_entry_id(conversation_id),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn scan_tasks(
        &self,
        query: TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> BoxFuture<'static, Result<Page<TaskRecord, Cursor>, AbortReason>> {
        match self.method("scanTasks") {
            Ok(tx) => tx.scan_tasks(query, limit, cursor),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn submission(
        &self,
        id: SubmissionId,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>> {
        match self.method("submission") {
            Ok(tx) => tx.submission(id),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>> {
        match self.method("submissionByRequest") {
            Ok(tx) => tx.submission_by_request(conversation_id, request_id),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn create_conversation(
        &self,
        ownership: ConversationOwnership,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
        match self.method("createConversation") {
            Ok(tx) => tx.create_conversation(ownership),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn fork_conversation(
        &self,
        parent_conversation_id: ConversationId,
        at: EntryId,
        ownership: ConversationOwnership,
    ) -> BoxFuture<'static, Result<ConversationRecord, AbortReason>> {
        match self.method("forkConversation") {
            Ok(tx) => tx.fork_conversation(parent_conversation_id, at, ownership),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn append_entry(
        &self,
        conversation_id: ConversationId,
        value: EntryDraft,
    ) -> BoxFuture<'static, Result<EntryRecord, AbortReason>> {
        match self.method("appendEntry") {
            Ok(tx) => tx.append_entry(conversation_id, value),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn create_task(
        &self,
        task: &dyn CreatableTask,
        input: JsonValue,
        options: TaskOptions,
    ) -> BoxFuture<'static, Result<TaskId, AbortReason>> {
        match self.method("createTask") {
            Ok(tx) => tx.create_task(task, input, options),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn create_submission(
        &self,
        create: SubmissionCreate,
    ) -> BoxFuture<'static, Result<SubmissionRecord, AbortReason>> {
        match self.method("createSubmission") {
            Ok(tx) => tx.create_submission(create),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn settle_submission(&self, id: SubmissionId, settlement: SubmissionSettlement) {
        self.tx.settle_submission(id, settlement);
    }

    fn place_submission(&self, id: SubmissionId, entry: EntryId) {
        self.tx.place_submission(id, entry);
    }

    fn signal(
        &self,
        task_id: TaskId,
        token: &SignalToken,
        key: &str,
        value: JsonValue,
    ) -> BoxFuture<'static, Result<SignalResult, AbortReason>> {
        match self.method("signal") {
            Ok(tx) => tx.signal(task_id, token, key, value),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        seed: Option<JsonValue>,
    ) -> BoxFuture<'static, Result<Draft, AbortReason>> {
        self.tx.doc(token, args, seed)
    }

    fn retire_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        match self.method("retireDoc") {
            Ok(tx) => tx.retire_doc(token, args),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        &NOT_A_TRANSACTION
    }
}

mod whenidle_reject {
    use super::*;

    // #11149
    #[tokio::test]
    async fn rejects_input_to_an_idle_conversation_without_writing() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedChat { harness, root } =
            open_chat(storage.clone(), &setup(), OpenChatOptions::default())
                .await
                .unwrap();
        let commits = commit_count(&storage);
        let rejected = root
            .submit(
                draft(json!({
                    "type": "input", "content": "hi", "whenBusy": "steer", "whenIdle": "reject",
                })),
                &context(),
            )
            .await;
        let error = rejected.err().expect("the input is rejected");
        assert_eq!(assert_idle_error(&error).conversation_id, root.id());
        assert_eq!(commit_count(&storage), commits);
        assert_eq!(run_of(harness.as_ref(), root.id()).await, None);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn rejects_input_to_an_idle_conversation_that_keeps_queued_items_after_a_failed_run() {
        let setup = setup();
        let failing = deferred::<()>();
        let requested = deferred::<()>();
        let (fail, request) = (failing.promise.clone(), requested.clone());
        setup
            .faux
            .set_responses(vec![FauxResponseStep::async_factory(
                move |_request, _options, _state, _model| {
                    request.resolve(());
                    let fail = fail.clone();
                    async move {
                        let _ = fail.await;
                        Ok(failed_answer("Invalid request"))
                    }
                },
            )]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let first = root
            .submit(
                draft(json!({ "type": "input", "content": "first" })),
                &context(),
            )
            .await
            .unwrap();
        requested.promise.clone().await.unwrap();
        let queued = root
            .submit(
                draft(json!({ "type": "input", "content": "queued" })),
                &context(),
            )
            .await
            .unwrap();
        failing.resolve(());
        assert_match_object(
            &json_of(&first.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );
        harness.wait_for_idle(&context()).await.unwrap();
        let rejected = root
            .submit(
                draft(json!({
                    "type": "input", "content": "steer", "whenBusy": "steer", "whenIdle": "reject",
                })),
                &context(),
            )
            .await;
        assert_idle_error(&rejected.err().expect("the input is rejected"));
        assert_match_object(
            &json_of(&queued.status(&context()).await.unwrap()),
            &json!({ "status": "queued" }),
        );
        assert_eq!(run_of(harness.as_ref(), root.id()).await, None);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn steers_a_working_run() {
        let Busy {
            harness,
            root,
            first,
            ..
        } = open_busy().await;
        let steer = root
            .submit(
                draft(json!({
                    "type": "input", "content": "also this", "whenBusy": "steer", "whenIdle": "reject",
                })),
                &context(),
            )
            .await
            .unwrap();
        assert_match_object(
            &json_of(&steer.status(&context()).await.unwrap()),
            &json!({ "type": "input", "status": "queued" }),
        );
        assert_eq!(
            inbox_items(harness.as_ref(), root.as_ref()).await,
            vec![json!({ "id": steer.id(), "mode": "steer", "content": "also this" })]
        );
        assert_eq!(
            run_of(harness.as_ref(), root.id()).await.unwrap()["inputs"],
            json!([first.id()])
        );
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn returns_the_submission_of_a_known_request_id_also_once_idle() {
        let setup = setup();
        setup.faux.set_responses(vec![answer("done").into()]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let first = root
            .submit(
                draft(json!({ "type": "input", "content": "work", "requestId": "r1" })),
                &context(),
            )
            .await
            .unwrap();
        first.wait(&context()).await.unwrap();
        let value = json!({
            "type": "input", "content": "work", "requestId": "r1", "whenBusy": "steer", "whenIdle": "reject",
        });
        assert_eq!(
            root.submit(draft(value.clone()), &context())
                .await
                .unwrap()
                .id(),
            first.id()
        );
        // Deduplication runs before the idle rejection in the caller's commit too.
        assert_eq!(
            admit_in_commit(harness.as_ref(), &root, value)
                .await
                .unwrap(),
            first.id()
        );
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn rejects_through_a_tool_s_conversation_handle() {
        let setup = setup();
        let other: Arc<Mutex<Option<ConversationId>>> = Arc::default();
        let rejection: Arc<Mutex<Option<Result<(), AbortReason>>>> = Arc::default();
        let (target, seen) = (other.clone(), rejection.clone());
        add_tool(
            &setup.registry,
            tool(
                "nudge",
                "Steers another conversation",
                Arc::new(move |_, api, call_context| {
                    let (target, seen) = (target.clone(), seen.clone());
                    async move {
                        let id = target.lock().expect("the other conversation");
                        let handle = api
                            .conversation(id, &call_context)
                            .await?
                            .expect("a handle");
                        let value = json!({
                            "type": "input", "content": "nudge", "whenBusy": "steer", "whenIdle": "reject",
                        });
                        let outcome = handle.submit(draft(value), &call_context).await;
                        *seen.lock() = Some(outcome.map(|_| ()));
                        Ok(ToolReturn::Result(tool_result(
                            json!({ "output": [{ "type": "text", "text": "nudged" }] }),
                        )))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup
            .faux
            .set_responses(vec![calls(&[("nudge", "c1")]).into(), answer("ok").into()]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let created = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        *other.lock() = Some(created.id());
        root.submit(
            draft(json!({ "type": "input", "content": "go" })),
            &context(),
        )
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
        let rejection = rejection.lock().take().expect("the tool ran");
        assert_idle_error(&rejection.expect_err("the nudge is rejected"));
        assert_eq!(run_of(harness.as_ref(), created.id()).await, None);
        harness.close(&context()).await.unwrap();
    }
}

mod submit_inside_the_caller_s_commit {
    use super::*;

    // #11149
    #[tokio::test]
    async fn admits_with_the_host_s_own_check_and_writes_in_one_commit() {
        let Busy {
            harness,
            root,
            storage,
            first,
        } = open_busy().await;
        let commits = commit_count(&storage);
        let conversation = root.clone();
        let id = harness_commit(harness.as_ref(), move |tx| {
            async move {
                let root_id = conversation.id();
                let live = tx
                    .doc(
                        &pi_durable::harness::live::LIVE_DOC.erased(),
                        DocArgs::owned(root_id),
                        None,
                    )
                    .await?;
                if live.get("run").map_err(AbortReason::error)?.is_none() {
                    return Err(plain_error("not working"));
                }
                // The host's own document write may come before the admission.
                let sent = tx.doc(&SENT, DocArgs::owned(root_id), None).await?;
                let admitted = conversation
                    .admit(
                        tx,
                        draft(json!({ "type": "input", "content": "steer", "whenBusy": "steer" })),
                    )
                    .await?;
                sent.at("ids")
                    .and_then(|ids| ids.push([Json::from(json!(admitted))]))
                    .map_err(AbortReason::error)?;
                // The host's own table write comes after it.
                let mut entry = EntryDraft::new("app.sent");
                entry.data = Some(json!({ "submission": admitted }));
                tx.append_entry(root_id, entry).await?;
                Ok(admitted)
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(commit_count(&storage), commits + 1);
        let writes = storage.last_commit();
        let writes: Vec<JsonValue> = writes.iter().map(json_of).collect();
        assert!(
            writes
                .iter()
                .any(|write| write["type"] == "submission" && write["value"]["id"] == json!(id))
        );
        assert!(
            writes
                .iter()
                .any(|write| write["type"] == "entry" && write["value"]["kind"] == "app.sent")
        );
        let sent = harness
            .snapshot(&SENT, DocArgs::owned(root.id()), &context())
            .await
            .unwrap()
            .map(|value| js(&value.to_value()));
        assert_eq!(sent.unwrap()["ids"], json!([id]));
        assert_eq!(
            inbox_items(harness.as_ref(), root.as_ref()).await,
            vec![json!({ "id": id, "mode": "steer", "content": "steer" })]
        );
        assert_eq!(
            run_of(harness.as_ref(), root.id()).await.unwrap()["inputs"],
            json!([first.id()])
        );
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn is_rolled_back_with_the_commit_when_the_callback_throws_later() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedChat { harness, root } =
            open_chat(storage.clone(), &setup(), OpenChatOptions::default())
                .await
                .unwrap();
        let commits = commit_count(&storage);
        let conversation = root.clone();
        let failed = harness_commit(harness.as_ref(), move |tx| {
            async move {
                conversation
                    .admit(
                        tx,
                        draft(json!({ "type": "input", "content": "hi", "requestId": "r1" })),
                    )
                    .await?;
                Err::<(), _>(plain_error("host check failed"))
            }
            .boxed()
        })
        .await;
        assert_throws(failed, "host check failed");
        assert_eq!(commit_count(&storage), commits);
        assert_eq!(run_of(harness.as_ref(), root.id()).await, None);
        let root_id = root.id();
        let found = harness_commit(harness.as_ref(), move |tx| {
            async move { tx.submission_by_request(root_id, "r1").await }.boxed()
        })
        .await
        .unwrap();
        assert_eq!(found, None);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn leaves_no_submission_and_no_run_when_storage_fails_the_commit_also_after_reopening() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = setup();
        let OpenedChat { harness, root } =
            open_chat(storage.clone(), &setup, OpenChatOptions::default())
                .await
                .unwrap();
        let failure = plain_error("disk full");
        storage.fail_next_commit(failure.clone());
        let conversation = root.clone();
        let failed = harness_commit(harness.as_ref(), move |tx| {
            async move {
                conversation
                    .admit(
                        tx,
                        draft(json!({ "type": "input", "content": "hi", "requestId": "r1" })),
                    )
                    .await?;
                tx.append_entry(conversation.id(), EntryDraft::new("app.sent"))
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await;
        assert!(failed.unwrap_err().ptr_eq(&failure));
        harness.closed().await;
        storage.reopen();
        let reopened = open_chat(storage.clone(), &setup, OpenChatOptions::default())
            .await
            .unwrap();
        assert_eq!(reopened.root.id(), root.id());
        let root_id = root.id();
        let (submission, tasks, entries) = harness_commit(reopened.harness.as_ref(), move |tx| {
            async move {
                let submission = tx.submission_by_request(root_id, "r1").await?;
                let tasks = tx
                    .scan_tasks(
                        TaskQuery {
                            conversation_id: Some(root_id),
                            ..TaskQuery::default()
                        },
                        10,
                        None,
                    )
                    .await?;
                let entries = tx
                    .scan_entries(
                        EntryQuery {
                            conversation_id: root_id,
                            min_entry_id: None,
                            max_entry_id: None,
                            order: None,
                        },
                        10,
                        None,
                    )
                    .await?;
                Ok((submission, tasks.items, entries.items))
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(submission, None);
        assert_eq!(tasks, Vec::new());
        assert_eq!(entries, Vec::new());
        assert_eq!(run_of(reopened.harness.as_ref(), root.id()).await, None);
        reopened.harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn starts_the_run_of_an_idle_input_once_the_commit_is_stored() {
        let setup = setup();
        setup.faux.set_responses(vec![answer("answer").into()]);
        // No `resume()`: the admission asks for progress itself.
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let id = admit_in_commit(
            harness.as_ref(),
            &root,
            json!({ "type": "input", "content": "hi" }),
        )
        .await
        .unwrap();
        assert_match_object(
            &json_of(&settled_status(harness.as_ref(), id).await),
            &json!({ "type": "input", "status": "done" }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_a_submission_by_id_in_a_commit_with_the_entry_its_input_was_placed_at() {
        let setup = setup();
        setup.faux.set_responses(vec![answer("answer").into()]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let id = admit_in_commit(
            harness.as_ref(),
            &root,
            json!({ "type": "input", "content": "hi" }),
        )
        .await
        .unwrap();
        settled_status(harness.as_ref(), id).await;
        let found = harness_commit(harness.as_ref(), move |tx| {
            async move {
                let submission = tx.submission(id).await?.map(|record| json_of(&record));
                let entry = match submission
                    .as_ref()
                    .and_then(|record| record.get("entry"))
                    .filter(|entry| !entry.is_null())
                {
                    Some(entry) => {
                        tx.entry(serde_json::from_value(entry.clone()).expect("an entry ID"))
                            .await?
                    }
                    None => None,
                };
                Ok(json!({
                    "status": submission.and_then(|record| record.get("status").cloned()),
                    "conversationId": entry.as_ref().map(|entry| entry.conversation_id),
                    "kind": entry.map(|entry| entry.kind),
                }))
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(
            js(&found),
            json!({ "status": "done", "conversationId": root.id(), "kind": "pi.user" })
        );
        let missing = harness_commit(harness.as_ref(), move |tx| {
            async move { tx.submission(id_from_number(999_999)).await }.boxed()
        })
        .await
        .unwrap();
        assert_eq!(missing, None);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn queues_a_model_visible_write_while_busy_and_places_it_at_the_next_boundary() {
        let setup = setup();
        let hold = add_hold(&setup);
        setup
            .faux
            .set_responses(vec![hold.call.clone(), answer("answer").into()]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let first = root
            .submit(
                draft(json!({ "type": "input", "content": "work" })),
                &context(),
            )
            .await
            .unwrap();
        hold.reached.promise.clone().await.unwrap();
        let note = json!({ "role": "user", "content": "a note the model sees", "timestamp": 1 });
        let id = admit_in_commit(
            harness.as_ref(),
            &root,
            json!({ "type": "write", "entry": { "kind": "test.note", "model": [note] } }),
        )
        .await
        .unwrap();
        let ids: Vec<JsonValue> = inbox_items(harness.as_ref(), root.as_ref())
            .await
            .into_iter()
            .map(|item| item["id"].clone())
            .collect();
        assert_eq!(ids, vec![json!(id)]);
        hold.release.resolve(());
        assert_match_object(
            &json_of(&first.wait(&context()).await.unwrap()),
            &json!({ "status": "done" }),
        );
        let settled = json_of(&settled_status(harness.as_ref(), id).await);
        assert_match_object(&settled, &json!({ "type": "write", "status": "done" }));
        assert!(settled["entry"].is_number(), "entry: {}", settled["entry"]);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn deduplicates_request_ids() {
        let Busy {
            harness,
            root,
            storage,
            ..
        } = open_busy().await;
        let value =
            json!({ "type": "input", "content": "steer", "whenBusy": "steer", "requestId": "r1" });
        let first = admit_in_commit(harness.as_ref(), &root, value.clone())
            .await
            .unwrap();
        let commits = commit_count(&storage);
        let again = admit_in_commit(harness.as_ref(), &root, value)
            .await
            .unwrap();
        assert_eq!(again, first);
        assert_eq!(commit_count(&storage), commits);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn rejects_before_any_write_so_the_callback_may_catch_the_rejection() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedChat { harness, root } =
            open_chat(storage.clone(), &setup(), OpenChatOptions::default())
                .await
                .unwrap();
        let commits = commit_count(&storage);
        let conversation = root.clone();
        let outcome = harness_commit(harness.as_ref(), move |tx| {
            async move {
                let admitted = conversation
                    .admit(
                        tx,
                        draft(json!({
                            "type": "input", "content": "hi", "whenBusy": "steer", "whenIdle": "reject",
                        })),
                    )
                    .await;
                Ok(match admitted {
                    Ok(_) => "admitted",
                    Err(error) if error.downcast_ref::<ConversationIdle>().is_some() => "idle",
                    Err(_) => "other",
                })
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(outcome, "idle");
        assert_eq!(commit_count(&storage), commits);
        assert_eq!(run_of(harness.as_ref(), root.id()).await, None);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn throws_readafterwrite_after_a_table_write_of_the_commit_on_every_path() {
        let Busy { harness, root, .. } = open_busy().await;
        // A busy input without request ID or trace reads no table, and is still refused.
        let conversation = root.clone();
        let after_append = harness_commit(harness.as_ref(), move |tx| {
            async move {
                tx.append_entry(conversation.id(), EntryDraft::new("app.note"))
                    .await?;
                conversation
                    .admit(
                        tx,
                        draft(json!({ "type": "input", "content": "steer", "whenBusy": "steer" })),
                    )
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await;
        let error = after_append.unwrap_err();
        assert_read_after_write(&error);
        assert_throws(
            Err::<(), _>(error),
            "submit(tx, draft) cannot read tables after the first table write",
        );
        let conversation = root.clone();
        let second = harness_commit(harness.as_ref(), move |tx| {
            async move {
                conversation
                    .admit(
                        tx,
                        draft(json!({ "type": "input", "content": "one", "whenBusy": "steer" })),
                    )
                    .await?;
                conversation
                    .admit(
                        tx,
                        draft(json!({ "type": "input", "content": "two", "whenBusy": "steer" })),
                    )
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await;
        assert_read_after_write(&second.unwrap_err());
        assert_eq!(
            inbox_items(harness.as_ref(), root.as_ref()).await,
            Vec::<JsonValue>::new()
        );

        let idle = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup(),
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let conversation = idle.root.clone();
        let late = harness_commit(idle.harness.as_ref(), move |tx| {
            async move {
                tx.append_entry(conversation.id(), EntryDraft::new("app.note"))
                    .await?;
                conversation
                    .admit(tx, draft(json!({ "type": "input", "content": "hi" })))
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await;
        assert_read_after_write(&late.unwrap_err());
        idle.harness.close(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn continues_a_failed_run_and_must_precede_the_commit_s_table_writes() {
        let setup = setup();
        setup
            .faux
            .set_responses(vec![failure(), answer("recovered").into()]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let first = root
            .submit(
                draft(json!({ "type": "input", "content": "Analyze this" })),
                &context(),
            )
            .await
            .unwrap();
        assert_match_object(
            &json_of(&first.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );

        let conversation = root.clone();
        let late = harness_commit(harness.as_ref(), move |tx| {
            async move {
                tx.append_entry(conversation.id(), EntryDraft::new("app.note"))
                    .await?;
                conversation
                    .admit(tx, draft(json!({ "type": "continue" })))
                    .await?;
                Ok(())
            }
            .boxed()
        })
        .await;
        assert_read_after_write(&late.unwrap_err());

        let conversation = root.clone();
        let id = harness_commit(harness.as_ref(), move |tx| {
            async move {
                let continued = conversation
                    .admit(tx, draft(json!({ "type": "continue" })))
                    .await?;
                tx.append_entry(conversation.id(), EntryDraft::new("app.note"))
                    .await?;
                Ok(continued)
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_match_object(
            &json_of(&settled_status(harness.as_ref(), id).await),
            &json!({ "type": "continue", "status": "done" }),
        );
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn rejects_a_busy_continue_and_steers_with_whenidle_inside_the_commit() {
        let Busy { harness, root, .. } = open_busy().await;
        let busy = admit_in_commit(harness.as_ref(), &root, json!({ "type": "continue" })).await;
        let error = busy.unwrap_err();
        assert!(
            error.downcast_ref::<ConversationBusy>().is_some(),
            "not ConversationBusy: {}",
            message(&error)
        );
        let steer = admit_in_commit(
            harness.as_ref(),
            &root,
            json!({ "type": "input", "content": "steer", "whenBusy": "steer", "whenIdle": "reject" }),
        )
        .await
        .unwrap();
        let ids: Vec<JsonValue> = inbox_items(harness.as_ref(), root.as_ref())
            .await
            .into_iter()
            .map(|item| item["id"].clone())
            .collect();
        assert_eq!(ids, vec![json!(steer)]);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn throws_for_a_transaction_of_another_session_or_a_wrapped_one() {
        let a = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup(),
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let b = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup(),
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let value = json!({ "type": "input", "content": "hi" });
        let foreign = admit_in_commit(b.harness.as_ref(), &a.root, value.clone()).await;
        assert_throws(foreign, "The transaction belongs to another Session");
        let (conversation, proxied_value) = (a.root.clone(), value.clone());
        let proxied = harness_commit(a.harness.as_ref(), move |tx| {
            async move {
                let wrapped = Wrapped {
                    tx,
                    doc_only: false,
                };
                conversation.admit(&wrapped, draft(proxied_value)).await
            }
            .boxed()
        })
        .await;
        assert_throws(proxied, "The transaction belongs to another Session");
        let conversation = a.root.clone();
        let plain = harness_commit(a.harness.as_ref(), move |tx| {
            async move {
                let wrapped = Wrapped { tx, doc_only: true };
                conversation.admit(&wrapped, draft(value)).await
            }
            .boxed()
        })
        .await;
        assert_throws(plain, "The transaction belongs to another Session");
        assert_eq!(run_of(a.harness.as_ref(), a.root.id()).await, None);
        a.harness.close(&context()).await.unwrap();
        b.harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn records_the_trace_carrier_and_links_a_steer_to_its_caller_and_the_running_trace() {
        let setup = setup();
        let telemetry = InMemoryTelemetryContext::new();
        let busy = unanswered();
        setup.faux.set_responses(vec![busy.step]);
        let (harness, root) = open_traced(&setup, &telemetry).await;
        root.submit(
            draft(json!({ "type": "input", "content": "work" })),
            &context(),
        )
        .await
        .unwrap();
        busy.reached.clone().await.unwrap();
        let run = live_task(harness.as_ref(), "pi.generation").await;
        let (traced, conversation) = (harness.clone(), root.clone());
        let id = telemetry
            .start_span(SpanOptions::new("caller"), move |caller| async move {
                let admitted = harness_commit_in(
                    traced.as_ref(),
                    &with_telemetry(caller, &context()),
                    move |tx| {
                        async move {
                            conversation
                                .admit(
                                    tx,
                                    draft(json!({
                                        "type": "input", "content": "steer", "whenBusy": "steer",
                                    })),
                                )
                                .await
                        }
                        .boxed()
                    },
                )
                .await;
                Ok::<_, Infallible>(admitted)
            })
            .await
            .unwrap()
            .unwrap();
        let spans = telemetry.get_spans();
        let caller = span_named(&spans, "caller");
        let submit = submit_span(&spans, id);
        assert_match_object(
            &json_of(&submit),
            &json!({ "parentId": null, "attributes": { "result": "queued" } }),
        );
        assert_eq!(
            submit.links,
            vec![
                RecordedTelemetryLink {
                    context: caller.context.clone(),
                    attributes: IndexMap::new(),
                },
                RecordedTelemetryLink {
                    context: run.trace.clone().expect("the run's trace"),
                    attributes: IndexMap::new(),
                },
            ]
        );
        let record = harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("the submission")
            .status(&context())
            .await
            .unwrap();
        assert_eq!(record.trace, Some(submit.context));
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn starts_an_idle_input_s_run_in_the_admission_s_trace() {
        let setup = setup();
        let telemetry = InMemoryTelemetryContext::new();
        let busy = unanswered();
        setup.faux.set_responses(vec![busy.step]);
        let (harness, root) = open_traced(&setup, &telemetry).await;
        let (traced, conversation) = (harness.clone(), root.clone());
        let id = telemetry
            .start_span(SpanOptions::new("caller"), move |caller| async move {
                let admitted = harness_commit_in(
                    traced.as_ref(),
                    &with_telemetry(caller, &context()),
                    move |tx| {
                        async move {
                            conversation
                                .admit(tx, draft(json!({ "type": "input", "content": "hi" })))
                                .await
                        }
                        .boxed()
                    },
                )
                .await;
                Ok::<_, Infallible>(admitted)
            })
            .await
            .unwrap()
            .unwrap();
        busy.reached.clone().await.unwrap();
        let submit = submit_span(&telemetry.get_spans(), id);
        let record = harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("the submission")
            .status(&context())
            .await
            .unwrap();
        assert_eq!(record.trace, Some(submit.context));
        let run = live_task(harness.as_ref(), "pi.generation").await;
        assert_eq!(run.trace, record.trace);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn makes_a_write_a_child_of_its_caller_and_leaves_the_commit_s_events_to_the_caller_s_commit()
     {
        let setup = setup();
        let telemetry = InMemoryTelemetryContext::new();
        let (harness, root) = open_traced(&setup, &telemetry).await;
        let (traced, conversation) = (harness.clone(), root.clone());
        let id = telemetry
            .start_span(SpanOptions::new("caller"), move |caller| async move {
                let admitted = harness_commit_in(
                    traced.as_ref(),
                    &with_telemetry(caller, &context()),
                    move |tx| {
                        async move {
                            conversation
                                .admit(
                                    tx,
                                    draft(
                                        json!({ "type": "write", "entry": { "kind": "app.note" } }),
                                    ),
                                )
                                .await
                        }
                        .boxed()
                    },
                )
                .await;
                Ok::<_, Infallible>(admitted)
            })
            .await
            .unwrap()
            .unwrap();
        let spans = telemetry.get_spans();
        let caller = span_named(&spans, "caller");
        let submit = span_named(&spans, "pi.durable.submit");
        assert_match_object(
            &json_of(&submit),
            &json!({
                "parentContext": caller.context,
                "settled": true,
                "attributes": { "submission.id": id, "result": "done" },
                "events": [],
            }),
        );
        let names: Vec<&str> = caller
            .events
            .iter()
            .map(|event| event.name.as_str())
            .collect();
        assert_eq!(names, ["pi.durable.entry", "pi.durable.submission"]);
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn ends_its_span_before_the_commit_and_a_later_throw_leaves_no_submission() {
        let setup = setup();
        let telemetry = InMemoryTelemetryContext::new();
        let (harness, root) = open_traced(&setup, &telemetry).await;
        let (traced, conversation) = (harness.clone(), root.clone());
        telemetry
            .start_span(SpanOptions::new("caller"), move |caller| async move {
                let failed = harness_commit_in(
                    traced.as_ref(),
                    &with_telemetry(caller, &context()),
                    move |tx| {
                        async move {
                            conversation
                                .admit(
                                    tx,
                                    draft(
                                        json!({ "type": "write", "entry": { "kind": "app.note" } }),
                                    ),
                                )
                                .await?;
                            Err::<(), _>(plain_error("later"))
                        }
                        .boxed()
                    },
                )
                .await;
                assert_throws(failed, "later");
                Ok::<_, Infallible>(())
            })
            .await
            .unwrap();
        let spans = telemetry.get_spans();
        let submit = span_named(&spans, "pi.durable.submit");
        // The span reported an admission the commit then discarded.
        let recorded = json_of(&submit);
        assert_match_object(
            &recorded,
            &json!({ "settled": true, "attributes": { "result": "done" } }),
        );
        let id: SubmissionId =
            serde_json::from_value(recorded["attributes"]["submission.id"].clone())
                .expect("a submission ID");
        assert!(harness.submission(id, &context()).await.unwrap().is_none());
        assert_eq!(span_named(&spans, "caller").events, Vec::new());
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn admits_atomically_from_a_tool_s_commit_through_its_conversation_handle() {
        let setup = setup();
        let other: Arc<Mutex<Option<ConversationId>>> = Arc::default();
        let tool_task: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let (target, seen_task) = (other.clone(), tool_task.clone());
        add_tool(
            &setup.registry,
            tool(
                "delegate",
                "Delegates to another conversation",
                Arc::new(move |_, api, call_context| {
                    let (target, seen_task) = (target.clone(), seen_task.clone());
                    async move {
                        *seen_task.lock() = Some(api.task_id());
                        let other_id = target.lock().expect("the other conversation");
                        let handle = api
                            .conversation(other_id, &call_context)
                            .await?
                            .expect("a handle");
                        let value = api
                            .commit(
                                Box::new(move |tx| {
                                    async move {
                                        let admitted = handle
                                            .admit(
                                                tx,
                                                draft(json!({
                                                    "type": "input", "content": "from the tool",
                                                })),
                                            )
                                            .await?;
                                        let mut entry = EntryDraft::new("app.delegated");
                                        entry.data = Some(json!({ "submission": admitted }));
                                        tx.append_entry(other_id, entry).await?;
                                        Ok(Box::new(admitted) as CommitValue)
                                    }
                                    .boxed()
                                }),
                                &call_context,
                                None,
                            )
                            .await?;
                        let id = downcast_commit::<SubmissionId>(value).expect("a submission ID");
                        Ok(ToolReturn::Result(tool_result(json!({
                            "output": [{ "type": "text", "text": format!("submitted {}", id.get()) }],
                        }))))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        let reply = FauxResponseStep::factory(|request, _options, _state, _model| {
            let delegate = matches!(
                request.messages.last(),
                Some(Message::User(user))
                    if matches!(&user.content, UserMessageContent::Text(text) if text == "delegate")
            );
            Ok(if delegate {
                calls(&[("delegate", "c1")])
            } else {
                answer("ok")
            })
        });
        setup
            .faux
            .set_responses(vec![reply.clone(), reply.clone(), reply]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let created = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        *other.lock() = Some(created.id());
        let run = root
            .submit(
                draft(json!({ "type": "input", "content": "delegate" })),
                &context(),
            )
            .await
            .unwrap();
        assert_match_object(
            &json_of(&run.wait(&context()).await.unwrap()),
            &json!({ "status": "done" }),
        );
        harness.wait_for_idle(&context()).await.unwrap();
        let entries = all_entries(created.as_ref(), None).await.unwrap();
        let delegated = entries
            .iter()
            .find(|entry| entry.kind == "app.delegated")
            .expect("the delegated entry");
        let submission: SubmissionId = serde_json::from_value(
            delegated.data.as_ref().expect("the entry's data")["submission"].clone(),
        )
        .expect("a submission ID");
        let settled = settled_status(harness.as_ref(), submission).await;
        let entry = placed_entry(&settled);
        // The placed input carries the tool task's byTaskId, as the commit's own appends do.
        let user = user_entry(created.as_ref(), entry).await;
        assert_eq!(user.and_then(|user| user.by_task_id), *tool_task.lock());
        harness.close(&context()).await.unwrap();
    }

    /// `test.admitting`: admits an input to its conversation in its terminal commit and completes with its ID.
    fn admitting_task() -> JsonTask {
        let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
            IndexMap::new();
        phases.insert(
            "run".to_owned(),
            Arc::new(|_task, runtime, task_context| {
                async move {
                    let handle = runtime
                        .conversation(runtime.conversation_id(), &task_context)
                        .await?
                        .expect("the task's conversation");
                    runtime
                        .commit(
                            Box::new(move |tx, _current| {
                                async move {
                                    let id = handle
                                        .admit(
                                            tx,
                                            draft(json!({
                                                "type": "input", "content": "from the task",
                                            })),
                                        )
                                        .await?;
                                    Ok(Some(completed(json!(id))))
                                }
                                .boxed()
                            }),
                            &task_context,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        define_task(TaskDefinition {
            name: "test.admitting".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
            phases,
            abort: Arc::new(|_task, runtime, task_context| {
                async move {
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async {
                                    Ok(Some(NextTaskState::Terminal {
                                        outcome: TaskOutcome::Aborted {
                                            reason: None,
                                            result: None,
                                        },
                                    }))
                                }
                                .boxed()
                            }),
                            &task_context,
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

    // #11149
    #[tokio::test]
    async fn admits_inside_a_task_s_terminal_commit() {
        let setup = setup();
        setup.faux.set_responses(vec![answer("answer").into()]);
        let admitting = admitting_task();
        add_task(&setup.registry, admitting.clone().into(), None);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let task = commit(root.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &admitting,
                    JsonValue::Null,
                    TaskOptions::new(TaskOwnership::Conversation),
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        harness.resume().unwrap();
        let settled = harness.wait_for_task(task, &context()).await.unwrap();
        let result = match settled.state.outcome() {
            Some(TaskOutcome::Completed { result }) => result.clone(),
            outcome => panic!("{outcome:?}"),
        };
        let submission: SubmissionId = serde_json::from_value(result).expect("a submission ID");
        let status = settled_status(harness.as_ref(), submission).await;
        let entry = placed_entry(&status);
        let user = user_entry(root.as_ref(), entry).await;
        assert_eq!(user.and_then(|user| user.by_task_id), Some(task));
        harness.close(&context()).await.unwrap();
    }

    // #11149
    #[tokio::test]
    async fn rejects_through_a_handle_once_its_invocation_is_aborted_and_once_it_ended() {
        let setup = setup();
        let other: Arc<Mutex<Option<ConversationId>>> = Arc::default();
        let handle: Arc<Mutex<Option<Arc<dyn ConversationHandle>>>> = Arc::default();
        let started = deferred::<()>();
        let abort_seen = deferred::<()>();
        let release = deferred::<()>();
        let (target, kept, start, seen, released) = (
            other.clone(),
            handle.clone(),
            started.clone(),
            abort_seen.clone(),
            release.promise.clone(),
        );
        add_tool(
            &setup.registry,
            tool(
                "hold",
                "Holds until released, also when aborted",
                Arc::new(move |_, api, call_context| {
                    let (target, kept, start, seen, released) = (
                        target.clone(),
                        kept.clone(),
                        start.clone(),
                        seen.clone(),
                        released.clone(),
                    );
                    async move {
                        let other_id = target.lock().expect("the other conversation");
                        *kept.lock() = Some(
                            api.conversation(other_id, &call_context)
                                .await?
                                .expect("a handle"),
                        );
                        call_context
                            .abort_signal()
                            .expect("a tool call has a signal")
                            .add_abort_listener(move || seen.resolve(()));
                        start.resolve(());
                        released.await?;
                        Ok(ToolReturn::Result(tool_result(json!({ "output": [] }))))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup
            .faux
            .set_responses(vec![calls(&[("hold", "c1")]).into(), answer("ok").into()]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(ControlledStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let created = harness
            .create_conversation(ownerless(), &context())
            .await
            .unwrap();
        *other.lock() = Some(created.id());
        let run = root
            .submit(
                draft(json!({ "type": "input", "content": "go" })),
                &context(),
            )
            .await
            .unwrap();
        started.promise.clone().await.unwrap();
        let tool = live_task(harness.as_ref(), "pi.tool").await;
        let aborting = tokio::spawn(harness.abort_task(tool.id, &context()));
        abort_seen.promise.clone().await.unwrap();
        let handle = handle.lock().clone().expect("the tool's handle");
        let value = json!({ "type": "input", "content": "late" });
        assert!(
            handle
                .submit(draft(value.clone()), &context())
                .await
                .is_err()
        );
        let admit = |handle: Arc<dyn ConversationHandle>, value: JsonValue| {
            harness_commit(harness.as_ref(), move |tx| {
                async move { handle.admit(tx, draft(value)).await }.boxed()
            })
        };
        assert!(admit(handle.clone(), value.clone()).await.is_err());
        assert_eq!(run_of(harness.as_ref(), created.id()).await, None);
        release.resolve(());
        aborting.await.unwrap().unwrap();
        run.wait(&context()).await.unwrap();
        assert!(admit(handle.clone(), value).await.is_err());
        assert_eq!(run_of(harness.as_ref(), created.id()).await, None);
        harness.close(&context()).await.unwrap();
    }
}
