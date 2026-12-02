//! Port of packages/durable/test/harness-lifecycle.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//! - A JavaScript promise starts at its call. Rust's `async fn` methods start at their first poll, so calls upstream
//!   leaves running in the background, or queues before a later call, are spawned and given a flush to reach the
//!   Session line first ([`spawn`]).
//! - `harness.commit()` is `Session::commit` of the Harness behind the handle ([`harness_commit`]), and
//!   `(harness as SessionImpl).unloadDocuments()` calls it on the Harness's Session.
//! - The cancelled watch case counts commit followers with `SessionImpl::commit_follower_count()` before and after,
//!   where upstream wraps `followCommits` to count them. Upstream checks that a later view watch is a new mount by
//!   comparing view values by identity; Rust counts the mounts with `ConversationViews::mount_count()`.
//! - `FailingClose` wraps `ControlledStorage` and delegates every Storage method, where upstream subclasses it.
//! - The provider resource cleanup is process-wide and Rust runs the tests of this binary in parallel, so the test
//!   cleanup records only the session IDs its own faux answers allocated; other tests' Harnesses clean theirs too.
//! - `toBe` on a watch's document value compares `Json` identity with `same()`.

use std::collections::HashSet;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::{Context, with_abort_signal};
use chord::delta::Json;
use chord::json::JsonValue;
use chord::watch::{WatchCall, WatchEnd};
use futures::FutureExt;
use futures::future::{BoxFuture, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::session_resources::register_session_resource_cleanup;
use pi_ai::types::StopReason;
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::harness::define::define_tool;
use pi_durable::harness::generation::GENERATION_TASK;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::provider::PROVIDER_DOC;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::scheduler::BlockedReason;
use pi_durable::harness::types::{
    AgentChange, AnyTask, CommitValue, Conversation, ConversationCreateOptions, GenerationHooks,
    Harness, HarnessModels, HarnessOptions, ModelRef, Scheduling, SubmissionDraft,
    TaskInspectionState, ToolExecutionResult, ToolRegistration, ToolReturn, downcast_commit,
};
use pi_durable::harness::view::conversation_views;
use pi_durable::ids::id_from_number;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    CommitResult, CommonDocDefinition, ConversationId, ConversationOwnership, ConversationQuery,
    ConversationRecord, Cursor, DocArgs, DocDefinition, DocumentAddress, DocumentPoint,
    DocumentQuery, DocumentRecord, DocumentSemantics, EntryDraft, EntryId, EntryQuery, EntryRecord,
    HeadMarker, Page, PhaseHandler, Seq, Session, SessionEnd, Storage, StorageWrite,
    StoredDocument, StoredEntry, SubmissionCreate, SubmissionId, SubmissionQuery, SubmissionRecord,
    Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, Tx,
};
use pi_js::{AbortController, AbortReason};
use pi_schema::builders::{Property, obj};
use serde_json::json;

use crate::chat_support::{OpenChatOptions, chat_setup, open_chat};
use crate::harness_support::{add_hooks, add_task, add_tool};
use crate::session_support::{ControlledStorage, context, flush, message, plain_error};
use crate::task_support::{
    OpenTasksOptions, OpenedTasks, completed, counting_reader, deferred, eventually, open_tasks,
    settled,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

/// What a one-step task runs before it completes.
type Run = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// A one-phase task running `run` and completing with null.
fn one_step(name: &str, run: Option<Run>) -> JsonTask {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert(
        "run".to_owned(),
        Arc::new(move |_task, runtime, ctx| {
            let run = run.clone();
            async move {
                if let Some(run) = run {
                    run().await;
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
    );
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases,
        abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

fn run(f: impl Fn() -> BoxFuture<'static, ()> + Send + Sync + 'static) -> Option<Run> {
    Some(Arc::new(f))
}

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
    commit_context: &Context,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            commit_context,
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// `harness.commit(change, context)`; the commit takes its place on the line at the call.
fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
}

async fn start(conversation: &dyn Conversation, task: &JsonTask, background: bool) -> TaskId {
    let task = task.clone();
    commit(
        conversation,
        move |tx| {
            async move {
                let mut options = TaskOptions::new(TaskOwnership::Conversation);
                options.background = Some(background);
                tx.create_task(&task, JsonValue::Null, options).await
            }
            .boxed()
        },
        &context(),
    )
    .await
    .unwrap()
}

/// Drop the loaded trackers, so the next acquisition reads Storage on the line.
async fn unload_documents(harness: &dyn Harness) {
    harness_impl(harness)
        .unwrap()
        .session()
        .unload_documents()
        .await
        .unwrap();
}

fn commit_followers(harness: &dyn Harness) -> usize {
    harness_impl(harness)
        .unwrap()
        .session()
        .commit_follower_count()
}

fn with_signal(controller: &AbortController) -> Context {
    with_abort_signal(controller.signal(), &context())
}

/// Start `future` as a JavaScript call would, and let it run up to its first wait.
async fn spawn<T: Send + 'static>(
    future: impl std::future::Future<Output = T> + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let handle = tokio::spawn(future);
    flush().await;
    handle
}

/// The session resources faux answers allocate, and what the process-wide cleanup released.
struct ProviderResources {
    live: Arc<Mutex<HashSet<String>>>,
    cleaned: Arc<Mutex<Vec<String>>>,
    unregister: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}

impl ProviderResources {
    fn new() -> Self {
        let live: Arc<Mutex<HashSet<String>>> = Arc::default();
        let cleaned: Arc<Mutex<Vec<String>>> = Arc::default();
        let (kept_live, kept_cleaned) = (live.clone(), cleaned.clone());
        let unregister = register_session_resource_cleanup(Arc::new(move |session_id| {
            let targets: Vec<String> = match session_id {
                None => kept_live.lock().iter().cloned().collect(),
                Some(id) => vec![id.to_owned()],
            };
            // Only this test's allocations: other tests' Harnesses run this cleanup too.
            let ours =
                |id: &String| kept_live.lock().contains(id) || kept_cleaned.lock().contains(id);
            let targets: Vec<String> = targets.into_iter().filter(|id| ours(id)).collect();
            kept_cleaned.lock().extend(targets.iter().cloned());
            for target in &targets {
                kept_live.lock().remove(target);
            }
            Ok(())
        }));
        Self {
            live,
            cleaned,
            unregister: Mutex::new(Some(Box::new(unregister))),
        }
    }

    fn answer(&self, text: &str) -> FauxResponseStep {
        let live = self.live.clone();
        let text = text.to_owned();
        FauxResponseStep::factory(move |_request, options, _state, _model| {
            let session_id = options
                .and_then(|options| options.base.session_id.clone())
                .expect("Provider request has no session ID");
            live.lock().insert(session_id);
            Ok(faux_assistant_message(
                text.as_str(),
                FauxAssistantMessageOptions::default(),
            ))
        })
    }

    fn unregister(&self) {
        if let Some(unregister) = self.unregister.lock().take() {
            unregister();
        }
    }

    fn live(&self) -> HashSet<String> {
        self.live.lock().clone()
    }

    fn cleaned(&self) -> Vec<String> {
        self.cleaned.lock().clone()
    }
}

/// Whether a raw Storage read still succeeds, as code of a joined invocation relies on.
async fn storage_open(storage: &dyn Storage) -> bool {
    storage.task(id_from_number(1), &context()).await.is_ok()
}

/// Commit a conversation with a `running` task, as a crash leaves it, so open has a reconciliation commit to fail.
async fn seed_running_task(storage: &dyn Storage) {
    let conversation_id = storage.mint_id().await.unwrap();
    let id = storage.mint_id().await.unwrap();
    let writes: Vec<StorageWrite> = serde_json::from_value(json!([
        { "type": "conversation", "value": { "id": conversation_id } },
        {
            "type": "task",
            "value": {
                "id": id,
                "conversationId": conversation_id,
                "kind": "test.seeded",
                "version": 1,
                "input": null,
                "background": false,
                "state": { "status": "running", "checkpoint": { "phase": "run" } },
                "abortRequested": false,
            },
        },
    ]))
    .expect("seed writes");
    commit_writes(storage, writes, &context()).await.unwrap();
}

fn session_doc(kind: &str) -> AnyDocToken {
    define_doc(DocDefinition::<JsonValue> {
        common: CommonDocDefinition {
            kind: kind.to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| false),
        },
        semantics: DocumentSemantics::Session,
        initial: Arc::new(|| Ok(Json::from(json!({ "text": "" })))),
        _value: std::marker::PhantomData,
    })
    .unwrap()
    .erased()
}

async fn set_text(tx: &dyn Tx, token: &AnyDocToken, text: &str) -> Result<(), AbortReason> {
    let draft = tx.doc(token, DocArgs::session(), None).await?;
    draft
        .set("text", Json::from(json!(text)))
        .map_err(AbortReason::error)
}

fn note() -> EntryDraft {
    EntryDraft::new("note")
}

fn draft(value: serde_json::Value) -> SubmissionDraft {
    serde_json::from_value(value).expect("a submission draft")
}

fn all_entries_query() -> EntryQuery {
    EntryQuery {
        conversation_id: ROOT,
        min_entry_id: None,
        max_entry_id: None,
        order: None,
    }
}

const ROOT: ConversationId = pi_durable::types::ROOT_CONVERSATION_ID;

/// `"closed"` when the error says closed, else the error.
fn outcome<T>(result: Result<T, AbortReason>) -> String {
    match result {
        Ok(_) => "resolved".to_owned(),
        Err(error) => {
            let text = message(&error);
            if text.contains("closed") {
                "closed".to_owned()
            } else {
                text
            }
        }
    }
}

/// A Storage whose close fails after closing.
struct FailingClose {
    controlled: ControlledStorage,
}

#[async_trait]
impl Storage for FailingClose {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.controlled
            .commit(batches, receive, commit_context)
            .await
    }

    fn publishing(&self, publish: Box<dyn FnOnce() + Send>, publish_context: &Context) {
        self.controlled.publishing(publish, publish_context);
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.controlled.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.controlled.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.controlled.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.controlled
            .entry_in(conversation_id, id, call_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.controlled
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
        self.controlled
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.controlled.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.controlled.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.controlled
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.controlled
            .find_document(address, at, call_context)
            .await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.controlled.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.controlled
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.controlled.close(close_context).await?;
        Err(plain_error("close failed"))
    }
}

fn harness_options(
    registry: Arc<dyn pi_durable::harness::types::RegistryReader>,
) -> HarnessOptions {
    HarnessOptions {
        telemetry: None,
        models: HarnessModels::Models(create_models(None)),
        identity: None,
        registry,
        settings: None,
        env: None,
        conversation_created: None,
        now: None,
        set_timer: None,
        on_wake: None,
        on_report: None,
        read_only: None,
    }
}

fn faux_model() -> ModelRef {
    ModelRef {
        provider: "faux".to_owned(),
        model_id: "faux-1".to_owned(),
    }
}

async fn provider_session_id(harness: &dyn Harness, id: ConversationId) -> String {
    harness
        .snapshot(&PROVIDER_DOC.erased(), DocArgs::owned(id), &context())
        .await
        .unwrap()
        .expect("a provider document")
        .to_value()["sessionId"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn submit_and_wait(conversation: &dyn Conversation, content: &str) {
    conversation
        .submit(
            draft(json!({ "type": "input", "content": content })),
            &context(),
        )
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
}

fn set(ids: &[&str]) -> HashSet<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

mod harness_open {
    use super::*;

    #[tokio::test]
    async fn closes_without_a_cancelled_caller_context_and_rethrows_the_original_error_when_open_fails()
     {
        let storage = Arc::new(ControlledStorage::new());
        seed_running_task(storage.as_ref()).await;
        let reader = counting_reader(create_registry::<ToolRegistration>());
        let held = storage.hold_commits();
        storage.fail_next_commit(plain_error("disk full"));
        let controller = AbortController::new();
        let opening = {
            let (storage, reader) = (storage.clone(), reader.clone());
            let open_context = with_signal(&controller);
            spawn(async move {
                <dyn Harness>::open(storage, harness_options(reader), &open_context)
                    .await
                    .map(|_| ())
            })
            .await
        };
        held.entered().await;
        controller.abort(Some(plain_error("caller gave up")));
        held.release();
        match opening.await.unwrap() {
            Ok(_) => panic!("expected open to fail"),
            Err(error) => assert!(message(&error).contains("disk full"), "{error}"),
        }
        assert_eq!(reader.subscriptions(), 0);
        assert!(!storage_open(storage.as_ref()).await);
    }

    #[tokio::test]
    async fn rethrows_the_open_error_and_reports_it_once_though_closing_then_fails_too() {
        let storage = Arc::new(FailingClose {
            controlled: ControlledStorage::new(),
        });
        seed_running_task(storage.as_ref()).await;
        storage
            .controlled
            .fail_next_commit(plain_error("disk full"));
        let reports: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
        let kept = reports.clone();
        let mut options = harness_options(create_registry::<ToolRegistration>());
        options.on_report = Some(Arc::new(move |report| kept.lock().push(report.error)));
        match <dyn Harness>::open(storage, options, &context()).await {
            Ok(_) => panic!("expected open to fail"),
            Err(error) => assert!(message(&error).contains("disk full"), "{error}"),
        }
        // The storage failure that failed open is the cause; the close that fails after it adds no report.
        assert_eq!(
            reports.lock().iter().map(message).collect::<Vec<_>>(),
            ["disk full"]
        );
    }
}

mod harness_close {
    use super::*;

    #[tokio::test]
    async fn joins_a_task_handler_that_ignores_its_signal_before_closing_storage() {
        let storage = Arc::new(MemoryStorage::new());
        let reached = deferred::<()>();
        let gate = deferred::<()>();
        let read_after_release: Arc<Mutex<Option<bool>>> = Arc::default();
        let stubborn = {
            let (reached, gate) = (reached.clone(), gate.clone());
            let (storage, read) = (storage.clone(), read_after_release.clone());
            one_step(
                "test.close-stubborn",
                run(move || {
                    let (reached, gate) = (reached.clone(), gate.clone());
                    let (storage, read) = (storage.clone(), read.clone());
                    async move {
                        reached.resolve(());
                        let _ = gate.promise.await;
                        *read.lock() = Some(storage_open(storage.as_ref()).await);
                    }
                    .boxed()
                }),
            )
        };
        let OpenedTasks { harness, .. } = open_tasks(
            storage.clone(),
            vec![AnyTask::new(stubborn.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        start(
            harness.root(&context(), None).await.unwrap().as_ref(),
            &stubborn,
            false,
        )
        .await;
        harness.resume().unwrap();
        reached.promise.clone().await.unwrap();
        let mut closing = pin!(maybe_done(harness.close(&context())));
        assert!(!settled(closing.as_mut()).await);
        assert!(storage_open(storage.as_ref()).await);
        gate.resolve(());
        closing.as_mut().await;
        closing.as_mut().take_output().unwrap().unwrap();
        assert_eq!(*read_after_release.lock(), Some(true));
        assert!(!storage_open(storage.as_ref()).await);
    }

    #[tokio::test]
    async fn joins_a_tool_execute_and_a_hook_that_ignore_their_signal_before_closing_storage() {
        for in_tool in [true, false] {
            let setup = chat_setup(RegisterFauxProviderOptions::default());
            let storage = Arc::new(MemoryStorage::new());
            let reached = deferred::<()>();
            let gate = deferred::<()>();
            let read_after_release: Arc<Mutex<Option<bool>>> = Arc::default();
            let stubborn: Run = {
                let (reached, gate) = (reached.clone(), gate.clone());
                let (storage, read) = (storage.clone(), read_after_release.clone());
                Arc::new(move || {
                    let (reached, gate) = (reached.clone(), gate.clone());
                    let (storage, read) = (storage.clone(), read.clone());
                    async move {
                        reached.resolve(());
                        let _ = gate.promise.await;
                        *read.lock() = Some(storage_open(storage.as_ref()).await);
                    }
                    .boxed()
                })
            };
            let in_execute = stubborn.clone();
            add_tool(
                &setup.registry,
                define_tool(ToolRegistration {
                    name: "wait".to_owned(),
                    description: "wait".to_owned(),
                    parameters: obj(Vec::<(String, Property)>::new()).into_value(),
                    constrained_sampling: None,
                    replay: None,
                    execution_mode: None,
                    prepare_arguments: None,
                    structured_output_schema: None,
                    callers: None,
                    deferred: false,
                    output_limits: None,
                    execute: Arc::new(move |_, _, _| {
                        let stubborn = in_execute.clone();
                        async move {
                            if in_tool {
                                stubborn().await;
                            }
                            Ok(ToolReturn::Result(ToolExecutionResult {
                                output: Some(Vec::new()),
                                ..Default::default()
                            }))
                        }
                        .boxed()
                    }),
                    cancel: None,
                }),
                None,
            );
            let in_hook = stubborn.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    before_request: Some(Arc::new(move |_, _, _| {
                        let stubborn = in_hook.clone();
                        async move {
                            if !in_tool {
                                stubborn().await;
                            }
                            Ok(None)
                        }
                        .boxed()
                    })),
                    ..Default::default()
                },
                None,
            );
            setup.faux.set_responses(vec![
                faux_assistant_message(
                    faux_tool_call(
                        "wait",
                        Default::default(),
                        FauxToolCallOptions {
                            id: Some("c1".to_owned()),
                        },
                    ),
                    FauxAssistantMessageOptions {
                        stop_reason: Some(StopReason::ToolUse),
                        ..Default::default()
                    },
                )
                .into(),
                faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default())
                    .into(),
            ]);
            let opened = open_chat(storage.clone(), &setup, OpenChatOptions::default())
                .await
                .unwrap();
            opened
                .root
                .submit(
                    draft(json!({ "type": "input", "content": "go" })),
                    &context(),
                )
                .await
                .unwrap();
            reached.promise.clone().await.unwrap();
            let mut closing = pin!(maybe_done(opened.harness.close(&context())));
            assert!(!settled(closing.as_mut()).await);
            assert!(storage_open(storage.as_ref()).await);
            gate.resolve(());
            closing.as_mut().await;
            closing.as_mut().take_output().unwrap().unwrap();
            assert_eq!(*read_after_release.lock(), Some(true));
            assert!(!storage_open(storage.as_ref()).await);
        }
    }

    // Regression coverage for #11676.
    #[tokio::test]
    async fn cleans_up_provider_session_resources_after_running_tasks_join() {
        let resources = ProviderResources::new();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.faux.set_responses(vec![resources.answer("ok")]);
        let reached = deferred::<()>();
        let gate = deferred::<()>();
        let stubborn = {
            let (reached, gate) = (reached.clone(), gate.clone());
            one_step(
                "test.provider-cleanup-order",
                run(move || {
                    let (reached, gate) = (reached.clone(), gate.clone());
                    async move {
                        reached.resolve(());
                        let _ = gate.promise.await;
                    }
                    .boxed()
                }),
            )
        };
        add_task(&setup.registry, AnyTask::new(stubborn.clone()), None);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let session_id = provider_session_id(harness.as_ref(), root.id()).await;
        submit_and_wait(root.as_ref(), "allocate").await;
        start(root.as_ref(), &stubborn, false).await;
        harness.resume().unwrap();
        reached.promise.clone().await.unwrap();
        let mut closing = pin!(maybe_done(harness.close(&context())));
        let closed_before_join = settled(closing.as_mut()).await;
        assert!(!closed_before_join);
        assert!(resources.cleaned().is_empty());
        assert_eq!(resources.live(), set(&[&session_id]));
        gate.resolve(());
        closing.as_mut().await;
        closing.as_mut().take_output().unwrap().unwrap();
        resources.unregister();
        assert_eq!(resources.cleaned(), [session_id]);
        assert!(resources.live().is_empty());
    }

    #[tokio::test]
    async fn cleans_up_provider_session_resources_when_the_harness_fails() {
        let resources = ProviderResources::new();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.faux.set_responses(vec![resources.answer("ok")]);
        let storage = Arc::new(ControlledStorage::new());
        let opened = open_chat(storage.clone(), &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let session_id = provider_session_id(harness.as_ref(), root.id()).await;
        submit_and_wait(root.as_ref(), "allocate").await;
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        let id = root.id();
        let result = commit(
            root.as_ref(),
            move |tx| async move { tx.append_entry(id, note()).await }.boxed(),
            &context(),
        )
        .await;
        assert!(result.unwrap_err().ptr_eq(&failure));
        let closed = harness.closed().await;
        resources.unregister();
        match closed {
            SessionEnd::Failed { error } => assert!(error.ptr_eq(&failure)),
            SessionEnd::Closed => panic!("expected a failed end"),
        }
        assert_eq!(resources.cleaned(), [session_id]);
        assert!(resources.live().is_empty());
    }

    #[tokio::test]
    async fn does_not_clean_up_provider_session_resources_owned_by_another_harness() {
        let resources = ProviderResources::new();
        let first_setup = chat_setup(RegisterFauxProviderOptions::default());
        let second_setup = chat_setup(RegisterFauxProviderOptions::default());
        first_setup.faux.set_responses(vec![
            resources.answer("first root"),
            resources.answer("first child"),
        ]);
        second_setup
            .faux
            .set_responses(vec![resources.answer("second")]);
        let first = open_chat(
            Arc::new(MemoryStorage::new()),
            &first_setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let first_child = first
            .harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: Some(AgentChange {
                        model: Some(Some(faux_model())),
                        ..Default::default()
                    }),
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        let second = open_chat(
            Arc::new(MemoryStorage::new()),
            &second_setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let first_id = provider_session_id(first.harness.as_ref(), first.root.id()).await;
        let first_child_id = provider_session_id(first.harness.as_ref(), first_child.id()).await;
        let second_id = provider_session_id(second.harness.as_ref(), second.root.id()).await;
        submit_and_wait(first.root.as_ref(), "allocate first root").await;
        submit_and_wait(first_child.as_ref(), "allocate first child").await;
        submit_and_wait(second.root.as_ref(), "allocate second").await;
        first.harness.close(&context()).await.unwrap();
        let cleaned_after_first = resources.cleaned();
        let live_after_first = resources.live();
        second.harness.close(&context()).await.unwrap();
        resources.unregister();
        assert_eq!(
            cleaned_after_first.iter().cloned().collect::<HashSet<_>>(),
            set(&[&first_id, &first_child_id])
        );
        assert_eq!(cleaned_after_first.len(), 2);
        assert_eq!(live_after_first, set(&[&second_id]));
        assert_eq!(
            resources.cleaned().into_iter().collect::<HashSet<_>>(),
            set(&[&first_id, &first_child_id, &second_id])
        );
        assert_eq!(resources.cleaned().len(), 3);
        assert!(resources.live().is_empty());
    }

    #[tokio::test]
    async fn lets_a_new_harness_open_the_same_storage_once_close_resolved_no_old_invocation_code_runs()
     {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-lifecycle-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let log: Arc<Mutex<Vec<String>>> = Arc::default();
        let gate = deferred::<()>();
        let generation = Arc::new(AtomicUsize::new(1));
        let stubborn = {
            let (log, gate, generation) = (log.clone(), gate.clone(), generation.clone());
            one_step(
                "test.generations",
                run(move || {
                    let (log, gate, generation) = (log.clone(), gate.clone(), generation.clone());
                    async move {
                        let mine = generation.load(Ordering::SeqCst);
                        log.lock().push(format!("start {mine}"));
                        if mine == 1 {
                            let _ = gate.promise.await;
                        }
                        log.lock().push(format!("end {mine}"));
                    }
                    .boxed()
                }),
            )
        };
        let storage = |path: std::path::PathBuf| async move {
            Arc::new(
                open_node_sqlite_storage(path, Default::default())
                    .await
                    .unwrap(),
            ) as Arc<dyn Storage>
        };
        let first = open_tasks(
            storage(path.clone()).await,
            vec![AnyTask::new(stubborn.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let id = start(
            first.harness.root(&context(), None).await.unwrap().as_ref(),
            &stubborn,
            false,
        )
        .await;
        first.harness.resume().unwrap();
        {
            let log = log.clone();
            eventually(move || log.lock().len() == 1).await;
        }
        let closing_log = log.clone();
        let close = first.harness.close(&context());
        let mut closing = pin!(maybe_done(async move {
            close.await.unwrap();
            closing_log.lock().push("closed".to_owned());
        }));
        assert!(!settled(closing.as_mut()).await);
        gate.resolve(());
        closing.as_mut().await;
        assert_eq!(*log.lock(), ["start 1", "end 1", "closed"]);
        generation.store(2, Ordering::SeqCst);
        let second = open_tasks(
            storage(path.clone()).await,
            vec![AnyTask::new(stubborn.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        second.harness.resume().unwrap();
        second.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            *log.lock(),
            ["start 1", "end 1", "closed", "start 2", "end 2"]
        );
        second.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_shutting_down_after_a_cancelled_close_and_a_second_close_awaits_the_same_shutdown()
     {
        let storage = Arc::new(MemoryStorage::new());
        let reached = deferred::<()>();
        let gate = deferred::<()>();
        let stubborn = {
            let (reached, gate) = (reached.clone(), gate.clone());
            one_step(
                "test.close-cancelled",
                run(move || {
                    let (reached, gate) = (reached.clone(), gate.clone());
                    async move {
                        reached.resolve(());
                        let _ = gate.promise.await;
                    }
                    .boxed()
                }),
            )
        };
        let OpenedTasks { harness, .. } = open_tasks(
            storage.clone(),
            vec![AnyTask::new(stubborn.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        start(
            harness.root(&context(), None).await.unwrap().as_ref(),
            &stubborn,
            false,
        )
        .await;
        harness.resume().unwrap();
        reached.promise.clone().await.unwrap();
        let controller = AbortController::new();
        let cancelled = harness.close(&with_signal(&controller));
        controller.abort(Some(plain_error("stop waiting")));
        let error = cancelled.await.unwrap_err();
        assert!(message(&error).contains("stop waiting"), "{error}");
        // Admission stays sealed and the invocation still holds Storage open.
        let error = harness_commit(harness.as_ref(), |_tx| async { Ok(()) }.boxed())
            .await
            .unwrap_err();
        assert!(message(&error).contains("closed"), "{error}");
        assert!(storage_open(storage.as_ref()).await);
        let mut second = pin!(maybe_done(harness.close(&context())));
        assert!(!settled(second.as_mut()).await);
        gate.resolve(());
        second.as_mut().await;
        second.as_mut().take_output().unwrap().unwrap();
        assert!(!storage_open(storage.as_ref()).await);
    }

    #[tokio::test]
    async fn settles_durably_a_commit_whose_committer_was_cancelled_while_it_was_in_storage() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let held = storage.hold_commits();
        let controller = AbortController::new();
        let id = root.id();
        let committing = root.commit(
            Box::new(move |tx| {
                async move {
                    let entry = tx.append_entry(id, note()).await?;
                    Ok(Box::new(entry.id) as CommitValue)
                }
                .boxed()
            }),
            &with_signal(&controller),
            None,
        );
        held.entered().await;
        controller.abort(Some(plain_error("committer gave up")));
        held.release();
        let entry_id = downcast_commit::<EntryId>(committing.await.unwrap()).unwrap();
        let page = root
            .entries(all_entries_query(), 10, None, &context())
            .await
            .unwrap();
        assert_eq!(
            page.items.iter().map(|entry| entry.id).collect::<Vec<_>>(),
            [entry_id]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn publishes_no_frame_to_watches_from_a_commit_that_settles_during_close() {
        let notes = session_doc("test.close-frames");
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        {
            let notes = notes.clone();
            harness_commit(harness.as_ref(), move |tx| {
                async move { set_text(tx, &notes, "before").await }.boxed()
            })
            .await
            .unwrap();
        }
        let doc_watch = harness
            .watch_doc(&notes, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap();
        let view_watch = root.watch(&context(), None).await.unwrap();
        let graph_watch = harness.watch_task_graph(&context()).await.unwrap();
        let frames: Arc<Mutex<Vec<String>>> = Arc::default();
        fn frame<T: Send + 'static>(
            frames: &Arc<Mutex<Vec<String>>>,
            name: &'static str,
        ) -> chord::watch::Listener<WatchCall<T>> {
            let frames = frames.clone();
            Arc::new(move |_call, _context| {
                frames.lock().push(name.to_owned());
                async { Ok(()) }.boxed()
            })
        }
        graph_watch.start(frame(&frames, "graphWatch")).unwrap();
        doc_watch.start(frame(&frames, "docWatch")).unwrap();
        view_watch.start(frame(&frames, "viewWatch")).unwrap();
        let doc_value = doc_watch.value();
        let view_value = view_watch.value();

        let held = storage.hold_commits();
        let committing = {
            let notes = notes.clone();
            let id = root.id();
            harness_commit(harness.as_ref(), move |tx| {
                async move {
                    set_text(tx, &notes, "during close").await?;
                    tx.append_entry(id, note()).await?;
                    let mut options = TaskOptions::new(TaskOwnership::Conversation);
                    options.conversation_id = Some(id);
                    tx.create_task(
                        &one_step("test.close-graph", None),
                        JsonValue::Null,
                        options,
                    )
                    .await?;
                    Ok(())
                }
                .boxed()
            })
        };
        held.entered().await;
        let closing = harness.close(&context());
        held.release();
        committing.await.unwrap();
        closing.await.unwrap();
        flush().await;
        assert!(frames.lock().is_empty(), "frames {:?}", frames.lock());
        assert!(doc_watch.value().same(&doc_value));
        assert_eq!(view_watch.value(), view_value);
        assert!(graph_watch.value().tasks.is_empty());
        assert!(matches!(graph_watch.closed().await, WatchEnd::Ended));
        assert!(matches!(doc_watch.closed().await, WatchEnd::Ended));
        assert!(matches!(view_watch.closed().await, WatchEnd::Ended));
        // The commit itself settled.
        let last = storage.commits.lock().last().cloned().unwrap();
        assert!(
            last.iter()
                .any(|write| matches!(write, StorageWrite::Entry { .. }))
        );
    }

    #[tokio::test]
    async fn leaves_no_subscription_behind_a_watch_acquisition_cancelled_on_the_line() {
        let notes = session_doc("test.cancelled-watch");
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        {
            let notes = notes.clone();
            harness_commit(harness.as_ref(), move |tx| {
                async move { set_text(tx, &notes, "x").await }.boxed()
            })
            .await
            .unwrap();
        }
        // Count commit subscriptions of document observers.
        let subscriptions = commit_followers(harness.as_ref());

        // Cancel a document watch while its acquisition loads the document on the line.
        unload_documents(harness.as_ref()).await;
        let find = storage.hold_find_document();
        let controller = AbortController::new();
        let doc_watch = harness.watch_doc(&notes, DocArgs::session(), &with_signal(&controller));
        find.entered().await;
        controller.abort(Some(plain_error("cancelled")));
        find.release();
        let error = doc_watch.await.err().expect("the watch is cancelled");
        assert!(message(&error).contains("cancelled"), "{error}");
        assert_eq!(commit_followers(harness.as_ref()), subscriptions);

        // Cancel a view watch while it builds its mount on the line.
        unload_documents(harness.as_ref()).await;
        let find = storage.hold_find_document();
        let controller = AbortController::new();
        let view_watch = {
            let root = root.clone();
            let watch_context = with_signal(&controller);
            spawn(async move { root.watch(&watch_context, None).await.map(|_| ()) }).await
        };
        find.entered().await;
        controller.abort(Some(plain_error("cancelled")));
        find.release();
        let error = view_watch.await.unwrap().unwrap_err();
        assert!(message(&error).contains("cancelled"), "{error}");
        // No observer kept the mount: the next observer builds a new one, and the one after that another.
        let views = conversation_views(&harness).unwrap();
        assert_eq!(views.mount_count(), 0);
        let first = root.watch(&context(), None).await.unwrap();
        assert_eq!(views.mount_count(), 1);
        first.stop().await;
        assert_eq!(views.mount_count(), 0);
        let second = root.watch(&context(), None).await.unwrap();
        assert_eq!(views.mount_count(), 1);
        second.stop().await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_conversation_and_harness_operations_once_close_begins_inspect_queued_before_reports_closing()
     {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let id = root.id();
        let entry = commit(
            root.as_ref(),
            move |tx| async move { tx.append_entry(id, note()).await }.boxed(),
            &context(),
        )
        .await
        .unwrap();
        let submission = root
            .submit(
                draft(json!({ "type": "write", "entry": { "kind": "note" } })),
                &context(),
            )
            .await
            .unwrap();

        let held = storage.hold_commits();
        let blocking = harness_commit(harness.as_ref(), move |tx| {
            async move {
                tx.append_entry(id, EntryDraft::new("blocker")).await?;
                Ok(())
            }
            .boxed()
        });
        held.entered().await;
        let queued_inspect = {
            let harness = harness.clone();
            spawn(async move { harness.inspect(&context()).await }).await
        };
        let closing = harness.close(&context());
        let task: TaskId = id_from_number(1);
        let ctx = context();
        let mut outcomes: IndexMap<&str, String> = IndexMap::new();
        outcomes.insert(
            "submit",
            outcome(
                root.submit(draft(json!({ "type": "input", "content": "x" })), &ctx)
                    .await,
            ),
        );
        outcomes.insert("agent", outcome(root.agent(&ctx).await));
        outcomes.insert(
            "configure",
            outcome(
                root.configure(
                    AgentChange {
                        thinking_level: Some(Some(pi_ai::types::ModelThinkingLevel::Low)),
                        ..Default::default()
                    },
                    &ctx,
                )
                .await,
            ),
        );
        outcomes.insert(
            "commit",
            outcome(
                root.commit(
                    Box::new(|_tx| async { Ok(Box::new(()) as CommitValue) }.boxed()),
                    &ctx,
                    None,
                )
                .await,
            ),
        );
        outcomes.insert("context", outcome(root.context(&ctx, None).await));
        outcomes.insert(
            "entries",
            outcome(root.entries(all_entries_query(), 10, None, &ctx).await),
        );
        outcomes.insert(
            "fork",
            outcome(
                root.fork(
                    entry.id,
                    ConversationCreateOptions {
                        ownership: ConversationOwnership::Ownerless,
                        agent: None,
                        init: None,
                    },
                    &ctx,
                )
                .await,
            ),
        );
        outcomes.insert("compact", outcome(root.compact(None, &ctx).await));
        outcomes.insert("reset", outcome(root.reset(None, &ctx).await));
        outcomes.insert("abort", outcome(root.abort(&ctx, None).await));
        outcomes.insert("conversationIdle", outcome(root.wait_for_idle(&ctx).await));
        outcomes.insert("watch", outcome(root.watch(&ctx, None).await));
        outcomes.insert(
            "watchTaskGraph",
            outcome(harness.watch_task_graph(&ctx).await),
        );
        outcomes.insert("status", outcome(submission.status(&ctx).await));
        outcomes.insert("wait", outcome(submission.wait(&ctx).await));
        outcomes.insert("abortSubmission", outcome(submission.abort(&ctx).await));
        outcomes.insert("root", outcome(harness.root(&ctx, None).await));
        outcomes.insert(
            "conversation",
            outcome(harness.conversation(id, &ctx).await),
        );
        outcomes.insert(
            "createConversation",
            outcome(
                harness
                    .create_conversation(
                        ConversationCreateOptions {
                            ownership: ConversationOwnership::Ownerless,
                            agent: None,
                            init: None,
                        },
                        &ctx,
                    )
                    .await,
            ),
        );
        outcomes.insert("getTask", outcome(harness.get_task(task, &ctx).await));
        outcomes.insert("inspect", outcome(harness.inspect(&ctx).await));
        outcomes.insert(
            "submission",
            outcome(harness.submission(submission.id(), &ctx).await),
        );
        outcomes.insert("abortTask", outcome(harness.abort_task(task, &ctx).await));
        outcomes.insert(
            "waitForTask",
            outcome(harness.wait_for_task(task, &ctx).await),
        );
        outcomes.insert("harnessIdle", outcome(harness.wait_for_idle(&ctx).await));
        outcomes.insert("usage", outcome(harness.usage(&ctx).await));
        let expected: IndexMap<&str, String> = outcomes
            .keys()
            .map(|name| (*name, "closed".to_owned()))
            .collect();
        assert_eq!(outcomes, expected);
        assert_eq!(outcome(harness.resume()), "closed");
        held.release();
        blocking.await.unwrap();
        assert_eq!(
            queued_inspect.await.unwrap().unwrap().scheduling,
            Scheduling::Closing
        );
        closing.await.unwrap();
    }

    #[tokio::test]
    async fn completes_reads_queued_at_the_seal_and_rejects_queued_waits_and_acquisitions_that_would_follow_commits()
     {
        let notes = session_doc("test.queued-at-seal");
        let absent = session_doc("test.queued-absent");
        let pending = one_step("test.queued-pending", None);
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        {
            let notes = notes.clone();
            harness_commit(harness.as_ref(), move |tx| {
                async move {
                    tx.doc(&notes, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        let task_id = start(root.as_ref(), &pending, false).await;
        let write = root
            .submit(
                draft(json!({ "type": "write", "entry": { "kind": "note" } })),
                &context(),
            )
            .await
            .unwrap();
        write.wait(&context()).await.unwrap();

        let held = storage.hold_commits();
        let id = root.id();
        let blocking = harness_commit(harness.as_ref(), move |tx| {
            async move {
                tx.append_entry(id, EntryDraft::new("blocker")).await?;
                Ok(())
            }
            .boxed()
        });
        held.entered().await;
        /// `"undefined"` for an absent value, `"resolved"` for another, `"closed"` for a closed rejection.
        fn settle<T>(result: Result<Option<T>, AbortReason>) -> String {
            match result {
                Ok(None) => "undefined".to_owned(),
                other => outcome(other),
            }
        }
        let mut queued: Vec<(&str, tokio::task::JoinHandle<String>)> = Vec::new();
        {
            let root = root.clone();
            queued.push((
                "context",
                spawn(async move { outcome(root.context(&context(), None).await) }).await,
            ));
        }
        let snapshot = harness.snapshot(&notes, DocArgs::session(), &context());
        queued.push((
            "snapshot",
            spawn(async move { settle(snapshot.await) }).await,
        ));
        {
            let write = write.clone();
            queued.push((
                "settledWait",
                spawn(async move { outcome(write.wait(&context()).await) }).await,
            ));
        }
        let absent_watch = harness.watch_doc(&absent, DocArgs::session(), &context());
        queued.push((
            "absentWatch",
            spawn(async move { settle(absent_watch.await) }).await,
        ));
        {
            let harness = harness.clone();
            queued.push((
                "waitForTask",
                spawn(async move { outcome(harness.wait_for_task(task_id, &context()).await) })
                    .await,
            ));
        }
        let watch_doc = harness.watch_doc(&notes, DocArgs::session(), &context());
        queued.push((
            "watchDoc",
            spawn(async move { settle(watch_doc.await) }).await,
        ));
        {
            let root = root.clone();
            queued.push((
                "watch",
                spawn(async move { outcome(root.watch(&context(), None).await) }).await,
            ));
        }
        {
            let harness = harness.clone();
            queued.push((
                "watchTaskGraph",
                spawn(async move { outcome(harness.watch_task_graph(&context()).await) }).await,
            ));
        }
        let closing = harness.close(&context());
        held.release();
        blocking.await.unwrap();
        let mut outcomes: IndexMap<&str, String> = IndexMap::new();
        for (name, handle) in queued {
            outcomes.insert(name, handle.await.unwrap());
        }
        let expected: IndexMap<&str, String> = [
            ("context", "resolved"),
            ("snapshot", "resolved"),
            ("settledWait", "resolved"),
            ("absentWatch", "undefined"),
            ("waitForTask", "closed"),
            ("watchDoc", "closed"),
            ("watch", "closed"),
            ("watchTaskGraph", "closed"),
        ]
        .into_iter()
        .map(|(name, value)| (name, value.to_owned()))
        .collect();
        assert_eq!(outcomes, expected);
        closing.await.unwrap();
    }
}

mod scheduling_on_a_paused_harness {
    use super::*;

    /// A paused Harness with one background task pending and a queued write submission.
    struct Paused {
        harness: Arc<dyn Harness>,
        root: Arc<dyn Conversation>,
        id: TaskId,
        submission_id: SubmissionId,
        ran: Arc<AtomicBool>,
    }

    impl Paused {
        fn ran(&self) -> bool {
            self.ran.load(Ordering::SeqCst)
        }
    }

    async fn paused() -> Paused {
        let ran = Arc::new(AtomicBool::new(false));
        let marker = {
            let ran = ran.clone();
            one_step(
                "test.marker",
                run(move || {
                    ran.store(true, Ordering::SeqCst);
                    async {}.boxed()
                }),
            )
        };
        let OpenedTasks { harness, .. } = open_tasks(
            Arc::new(MemoryStorage::new()),
            vec![AnyTask::new(marker.clone())],
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        // Background, so idle waits and conversation abort leave it alone.
        let id = start(root.as_ref(), &marker, true).await;
        let conversation_id = root.id();
        let submission_id = harness_commit(harness.as_ref(), move |tx| {
            async move {
                let create: SubmissionCreate = serde_json::from_value(json!({
                    "conversationId": conversation_id,
                    "type": "write",
                    "status": "queued",
                }))
                .expect("a submission");
                Ok(tx.create_submission(create).await?.id)
            }
            .boxed()
        })
        .await
        .unwrap();
        Paused {
            harness,
            root,
            id,
            submission_id,
            ran,
        }
    }

    #[tokio::test]
    async fn never_schedules_from_a_read_only_viewer() {
        let opened = paused().await;
        let (harness, root) = (&opened.harness, &opened.root);
        let notes = session_doc("test.viewer-notes");
        {
            let notes = notes.clone();
            harness_commit(harness.as_ref(), move |tx| {
                async move {
                    tx.doc(&notes, DocArgs::session(), None).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        harness.inspect(&context()).await.unwrap();
        harness.get_task(opened.id, &context()).await.unwrap();
        harness.usage(&context()).await.unwrap();
        harness.conversation(root.id(), &context()).await.unwrap();
        harness
            .snapshot(&notes, DocArgs::session(), &context())
            .await
            .unwrap();
        harness
            .watch_doc(&notes, DocArgs::session(), &context())
            .await
            .unwrap()
            .unwrap()
            .stop()
            .await;
        let submission = harness
            .submission(opened.submission_id, &context())
            .await
            .unwrap()
            .unwrap();
        submission.status(&context()).await.unwrap();
        root.agent(&context()).await.unwrap();
        root.context(&context(), None).await.unwrap();
        root.entries(all_entries_query(), 10, None, &context())
            .await
            .unwrap();
        root.watch(&context(), None).await.unwrap().stop().await;
        harness
            .watch_task_graph(&context())
            .await
            .unwrap()
            .stop()
            .await;
        flush().await;
        flush().await;
        assert!(!opened.ran());
        assert_eq!(
            harness.inspect(&context()).await.unwrap().scheduling,
            Scheduling::Paused
        );
        harness.close(&context()).await.unwrap();
    }

    type Call = fn(&Paused) -> BoxFuture<'static, Result<(), AbortReason>>;

    #[tokio::test]
    async fn schedules_from_every_progress_call() {
        let calls: Vec<(&str, Call)> = vec![
            ("submit", |opened| {
                let root = opened.root.clone();
                async move {
                    root.submit(
                        draft(json!({ "type": "write", "entry": { "kind": "note" } })),
                        &context(),
                    )
                    .await
                    .map(|_| ())
                }
                .boxed()
            }),
            ("compact", |opened| {
                let root = opened.root.clone();
                async move { root.compact(None, &context()).await.map(|_| ()) }.boxed()
            }),
            ("abort", |opened| {
                let root = opened.root.clone();
                async move { root.abort(&context(), None).await }.boxed()
            }),
            ("conversationIdle", |opened| {
                let root = opened.root.clone();
                async move { root.wait_for_idle(&context()).await }.boxed()
            }),
            ("submissionWait", |opened| {
                let harness = opened.harness.clone();
                let id = opened.submission_id;
                async move {
                    harness
                        .submission(id, &context())
                        .await?
                        .expect("the submission")
                        .wait(&context())
                        .await
                        .map(|_| ())
                }
                .boxed()
            }),
            ("waitForTask", |opened| {
                let harness = opened.harness.clone();
                let id = opened.id;
                async move { harness.wait_for_task(id, &context()).await.map(|_| ()) }.boxed()
            }),
            ("harnessIdle", |opened| {
                let harness = opened.harness.clone();
                async move { harness.wait_for_idle(&context()).await }.boxed()
            }),
        ];
        for (name, call) in calls {
            let opened = paused().await;
            // A queued write's wait settles only on placement; close rejects it.
            let pending = tokio::spawn(call(&opened));
            let ran = opened.ran.clone();
            let reached = tokio::spawn(async move {
                eventually(move || ran.load(Ordering::SeqCst)).await;
            })
            .await;
            assert!(reached.is_ok(), "{name} did not enable scheduling");
            opened.harness.close(&context()).await.unwrap();
            let _ = pending.await;
        }
    }
}

mod registry_changes_before_resume {
    use super::*;

    #[tokio::test]
    async fn runs_what_the_registry_holds_at_resume_a_definition_installed_or_replaced_after_open()
    {
        let log: Arc<Mutex<Vec<String>>> = Arc::default();
        let define = |label: &'static str| {
            let log = log.clone();
            one_step(
                "test.late-definition",
                run(move || {
                    log.lock().push(label.to_owned());
                    async {}.boxed()
                }),
            )
        };
        let storage = Arc::new(MemoryStorage::new());
        let first = open_tasks(storage, Vec::new(), OpenTasksOptions::default())
            .await
            .unwrap();
        let root = first.harness.root(&context(), None).await.unwrap();
        let missing = start(root.as_ref(), &define("unused"), false).await;
        let tasks = first.harness.inspect(&context()).await.unwrap().tasks;
        assert_eq!(tasks.len(), 1);
        assert!(matches!(
            tasks[0].state,
            TaskInspectionState::Blocked {
                reason: BlockedReason::MissingTask,
                ..
            }
        ));
        let installed = add_task(&first.registry, AnyTask::new(define("v1")), None);
        let tasks = first.harness.inspect(&context()).await.unwrap().tasks;
        assert_eq!(tasks.len(), 1);
        assert!(matches!(
            tasks[0].state,
            TaskInspectionState::Pending { .. }
        ));
        // The same extension name replaces the definition in place, still before resume.
        installed.dispose();
        add_task(&first.registry, AnyTask::new(define("v2")), None);
        first.harness.resume().unwrap();
        first
            .harness
            .wait_for_task(missing, &context())
            .await
            .unwrap();
        assert_eq!(*log.lock(), ["v2"]);
        first.harness.close(&context()).await.unwrap();
    }
}
