//! Port of packages/durable/test/harness-restart-failure.test.ts at upstream 0b251093e.
//!
//! What a crash (a host that dies, is evicted, or is reset) does to work that was running: a generation's interrupted
//! request is a failed attempt under the retry policy, and every other task ends visibly once it was cut off
//! `settings.restartLimit` times in a row (#11139).
//!
//! Deviations from upstream:
//! - The `Proxy` that kills a storage is [`Killable`], a Storage that delegates until killed and then leaves every
//!   call pending. The storages of killed Harnesses are closed when the test ends ([`Sqlite::cleanup`]), as upstream's
//!   `afterEach` does; the temporary directory goes with the [`Sqlite`] value.
//! - The `Proxy` over `models` that replaces `fetchDeferred` or `cancelDeferred` is [`OverridingModels`]. Rust's
//!   `fetch_deferred` returns a message, not a promise that rejects, so the first fetch of [`deferred_setup`] waits for
//!   its signal and then returns an aborted message.
//! - The `Proxy` over the settings that counts reads of `extensions` counts calls of the settings source instead, which
//!   a resolution makes once, as upstream's reads `extensions` once. The Session's calls to read one field
//!   (`documentRetentionMs`, `progress`) read no `extensions` upstream, so the count leaves them out, told apart by
//!   the caller's stack frame.
//! - Calls upstream starts without awaiting (`void root.abort(...)`) are spawned on the test's runtime.
//! - Records, `pi.live` values and settlements are compared as their JSON, with numbers written as JavaScript writes
//!   them ([`js_of`]).
//! - "resolves the settings no more often than before" runs its body after the open through `Harness::run_on_core`,
//!   as upstream's runs on the Harness's event loop, so the count does not depend on how the test's calls interleave
//!   with the core's passes.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chord::context::Context;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::auth::resolve::AuthResolutionOverrides;
use pi_ai::auth::types::{
    AuthCheck, AuthError, AuthInteraction, AuthOperationOptions, AuthResult, AuthType, Credential,
    LoginOptions,
};
use pi_ai::models::{
    AuthTarget, Models, ModelsApiStreamOptions, ModelsClassifierOptions,
    ModelsDeferredCancelOptions, ModelsDeferredFetchOptions, ModelsImagesOptions,
    ModelsRefreshOptions, ModelsRefreshResult, ModelsSimpleStreamOptions, MutableModels, Provider,
};
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxDeferredOptions, FauxResponseStep, FauxTokenSize,
    FauxToolCallOptions, RegisterFauxProviderOptions, faux_assistant_message, faux_text,
    faux_tool_call,
};
use pi_ai::types::{
    AnyModel, AssistantContent, AssistantImages, AssistantMessage, ClassifierContext,
    ClassifierModel, ClassifierResult, Context as AiContext, DeferredHandle, DeferredOption,
    ImageModel, ImagesContext, Message, Model, ModelType, StopReason,
};
use pi_ai::utils::event_stream::AssistantMessageEventStream;
use pi_durable::harness::define::define_tool;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::types::{
    AgentChange, CompactionSettings, Conversation, ConversationStreamOptions, Harness,
    HarnessModels, HarnessOptions, HarnessSettings, HarnessSettingsSource, ModelRef, OutputChunk,
    PartialProgressPolicy, PartialRetryPolicy, RootOptions, SubmissionDraft, ToolExecutionResult,
    ToolReplay, ToolReturn,
};
use pi_durable::session::session::ObservedCommit;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    CommitChange, CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor,
    DocArgs, DocumentAddress, DocumentCommitChange, DocumentPoint, DocumentQuery, DocumentRecord,
    EntryId, EntryQuery, EntryRecord, HeadMarker, Page, ROOT_CONVERSATION_ID, Seq, Session,
    Storage, StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery,
    SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use pi_js::AbortReason;
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat, text_of, unanswered, wait_for,
};
use crate::harness_support::{add_section, add_tool, tool};
use crate::session_support::{assert_match_object, context, follow_commits};
use crate::task_support::{aborted, deferred};

/// A Storage that delegates to `inner` until killed, and leaves every call made after that pending forever.
struct Killable {
    inner: Arc<dyn Storage>,
    dead: AtomicBool,
}

impl Killable {
    async fn alive(&self) {
        if self.dead.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl Storage for Killable {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        call_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.alive().await;
        self.inner.commit(batches, receive, call_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        call_context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, call_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.alive().await;
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.alive().await;
        self.inner.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.alive().await;
        self.inner.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.alive().await;
        self.inner.entry_in(conversation_id, id, call_context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.alive().await;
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
        self.alive().await;
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.alive().await;
        self.inner.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.alive().await;
        self.inner.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.alive().await;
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
        self.alive().await;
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
        self.alive().await;
        self.inner.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.alive().await;
        self.inner.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, call_context: &Context) -> Result<(), AbortReason> {
        self.alive().await;
        self.inner.close(call_context).await
    }
}

/// A SQLite file in a temporary directory, and the storages of the Harnesses killed over it.
struct Sqlite {
    _directory: tempfile::TempDir,
    path: PathBuf,
    /// Storages of killed Harnesses, never closed by them: closed by [`Sqlite::cleanup`].
    killed: Arc<Mutex<Vec<Arc<dyn Storage>>>>,
}

impl Sqlite {
    /// Upstream's `afterEach`: close the storages of killed Harnesses.
    async fn cleanup(self) {
        let killed: Vec<_> = self.killed.lock().drain(..).collect();
        for storage in killed {
            let _ = storage.close(&context()).await;
        }
    }
}

fn sqlite_path() -> Sqlite {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-restart-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    Sqlite {
        _directory: directory,
        path,
        killed: Arc::default(),
    }
}

/// A chat [`open`] opened, with its `kill()`.
struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    storage: Arc<Killable>,
    killed: Arc<Mutex<Vec<Arc<dyn Storage>>>>,
}

impl Opened {
    /// Simulate a crash: every later storage call hangs, so the Harness writes nothing more, not even the `pending`
    /// records a close writes for the tasks it stops.
    fn kill(&self) {
        self.storage.dead.store(true, Ordering::SeqCst);
        self.killed.lock().push(self.storage.inner.clone());
    }
}

/// Open a chat over the SQLite file of `sqlite`. Unlike some other ports, it does not resume.
async fn open(sqlite: &Sqlite, setup: &ChatSetup) -> Opened {
    let inner: Arc<dyn Storage> = Arc::new(
        open_node_sqlite_storage(&sqlite.path, Default::default())
            .await
            .expect("the storage opens"),
    );
    let storage = Arc::new(Killable {
        inner,
        dead: AtomicBool::new(false),
    });
    let opened = open_chat(storage.clone(), setup, OpenChatOptions::default())
        .await
        .unwrap();
    Opened {
        harness: opened.harness,
        root: opened.root,
        storage,
        killed: sqlite.killed.clone(),
    }
}

/// `value` with its numbers as JavaScript writes them, so `1.0` equals `1`.
fn js_of<T: serde::Serialize>(value: &T) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(&serde_json::to_value(value).unwrap())).unwrap()
}

/// `pi.live` of the root conversation, `{}` when absent.
async fn live(harness: &dyn Harness) -> JsonValue {
    harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(ROOT_CONVERSATION_ID),
            &context(),
        )
        .await
        .unwrap()
        .map_or_else(|| json!({}), |value| js_of(&value.to_value()))
}

/// The run task of the root conversation's `pi.live`.
async fn run_task(harness: &dyn Harness) -> TaskId {
    serde_json::from_value(live(harness).await["run"]["taskId"].clone()).expect("a run")
}

/// Every `pi.live` value from now on, as memory adopts it.
fn live_values(harness: &dyn Harness) -> Arc<Mutex<Vec<JsonValue>>> {
    let values: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
    let kept = values.clone();
    let detach = follow_commits(
        harness_impl(harness).expect("a Harness").session(),
        move |publication, _| {
            let documents: Vec<&DocumentCommitChange> = match publication {
                ObservedCommit::Stored { changes, .. } => changes
                    .iter()
                    .filter_map(|change| match change {
                        CommitChange::Document(document) => Some(document),
                        _ => None,
                    })
                    .collect(),
                ObservedCommit::Memory { changes } => changes.iter().collect(),
            };
            for document in documents {
                if let DocumentCommitChange::Change { record, value, .. } = document
                    && record.kind == "pi.live"
                {
                    kept.lock().push(js_of(&value.to_value()));
                }
            }
        },
    );
    // Upstream never detaches: the follower lives as long as the Session.
    std::mem::forget(detach);
    values
}

/// Let deferred progress commits (`persistWithinMs: 0`) reach Storage before a crash.
async fn stored() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}

fn answer(text: &str) -> AssistantMessage {
    faux_assistant_message(text, FauxAssistantMessageOptions::default())
}

fn retry(
    enabled: bool,
    max_retries: Option<f64>,
    base_delay_ms: Option<f64>,
) -> PartialRetryPolicy {
    PartialRetryPolicy {
        enabled: Some(enabled),
        max_retries,
        base_delay_ms,
        ..Default::default()
    }
}

fn set_retry(setup: &ChatSetup, policy: PartialRetryPolicy) {
    setup.settings.lock().retry = Some(policy);
}

/// A setup whose model streams a long answer slowly; partials are stored as soon as they are committed.
fn streaming() -> ChatSetup {
    let setup = chat_setup(RegisterFauxProviderOptions {
        tokens_per_second: Some(20.0),
        token_size: Some(FauxTokenSize {
            min: Some(1.0),
            max: Some(1.0),
        }),
        ..Default::default()
    });
    setup
        .faux
        .set_responses(vec![answer(&"z".repeat(400)).into()]);
    setup.settings.lock().progress = Some(PartialProgressPolicy {
        persist_within_ms: Some(0.0),
        ..Default::default()
    });
    setup
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

async fn submit(root: &dyn Conversation, content: &str) -> SubmissionId {
    root.submit(input(content), &context()).await.unwrap().id()
}

/// Whether the generation in `pi.live` has a streamed message.
async fn has_message(harness: &dyn Harness) -> bool {
    !live(harness).await["generation"]["message"].is_null()
}

/// Submit an input to a fresh chat at `sqlite` and crash once its streamed partial is stored.
async fn crash_while_streaming(sqlite: &Sqlite, setup: &ChatSetup) -> (SubmissionId, TaskId) {
    let opened = open(sqlite, setup).await;
    opened.harness.resume().unwrap();
    let id = submit(opened.root.as_ref(), "hi").await;
    let harness = opened.harness.clone();
    wait_for(
        move || {
            let harness = harness.clone();
            async move { has_message(harness.as_ref()).await }.boxed()
        },
        None,
    )
    .await;
    let task_id = run_task(opened.harness.as_ref()).await;
    stored().await;
    opened.kill();
    (id, task_id)
}

async fn get_task(harness: &dyn Harness, id: TaskId) -> Option<TaskRecord> {
    harness.get_task(id, &context()).await.unwrap()
}

async fn task_state(harness: &dyn Harness, id: TaskId) -> JsonValue {
    get_task(harness, id)
        .await
        .map_or(JsonValue::Null, |task| js_of(&task.state))
}

/// Wait until the task's state matches `check`.
async fn wait_for_state(harness: &Arc<dyn Harness>, id: TaskId, check: fn(&JsonValue) -> bool) {
    let harness = harness.clone();
    wait_for(
        move || {
            let harness = harness.clone();
            async move { check(&task_state(harness.as_ref(), id).await) }.boxed()
        },
        None,
    )
    .await;
}

/// Reopen after a crash in the middle of a request, with another streaming answer, and crash again.
async fn crash_again(sqlite: &Sqlite, setup: &ChatSetup, task_id: TaskId) {
    let opened = open(sqlite, setup).await;
    opened.harness.resume().unwrap();
    // The first attempt was charged; the second one streams.
    wait_for_state(&opened.harness, task_id, |state| {
        state["status"] == "running"
            && state["checkpoint"]["phase"] == "request"
            && state["checkpoint"]["attempt"] == 2
    })
    .await;
    let harness = opened.harness.clone();
    wait_for(
        move || {
            let harness = harness.clone();
            async move { has_message(harness.as_ref()).await }.boxed()
        },
        None,
    )
    .await;
    stored().await;
    opened.kill();
}

async fn settled(harness: &dyn Harness, id: SubmissionId) -> JsonValue {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("the submission");
    js_of(&submission.wait(&context()).await.unwrap())
}

fn kinds(entries: &[EntryRecord]) -> Vec<String> {
    entries.iter().map(|entry| entry.kind.clone()).collect()
}

fn first_model(entry: &EntryRecord) -> &Message {
    &entry.model.as_ref().expect("a model message")[0]
}

fn stop_reason(entry: &EntryRecord) -> StopReason {
    match first_model(entry) {
        Message::Assistant(message) => message.stop_reason,
        other => panic!("expected an assistant message, got {other:?}"),
    }
}

fn message_text(value: &JsonValue) -> Option<String> {
    serde_json::from_value::<Message>(value.clone())
        .ok()
        .and_then(|message| text_of(Some(&message)))
}

fn role(message: &Message) -> &'static str {
    match message {
        Message::System(_) => "system",
        Message::User(_) => "user",
        Message::Assistant(_) => "assistant",
        Message::ToolResult(_) => "toolResult",
    }
}

fn tool_call(name: &str, id: &str) -> AssistantMessage {
    faux_assistant_message(
        vec![AssistantContent::ToolCall(faux_tool_call(
            name,
            Default::default(),
            FauxToolCallOptions {
                id: Some(id.to_owned()),
            },
        ))],
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    )
}

fn done_text(text: &str) -> AssistantMessage {
    faux_assistant_message(
        vec![AssistantContent::Text(faux_text(text))],
        FauxAssistantMessageOptions::default(),
    )
}

fn infos(setup: &ChatSetup) -> Vec<JsonValue> {
    setup.infos.lock().iter().map(js_of).collect()
}

/// Whether `infos` has an element matching `expected` (`expect.objectContaining`).
fn contains_matching(infos: &[JsonValue], expected: &JsonValue) -> bool {
    infos.iter().any(|info| {
        expected
            .as_object()
            .unwrap()
            .iter()
            .all(|(key, value)| &info[key] == value)
    })
}

/// A wait for `setup.infos` to have an element matching `check`.
async fn wait_for_info(setup: &ChatSetup, check: impl Fn(&[JsonValue]) -> bool + 'static) {
    let infos_of = setup.infos.clone();
    wait_for(
        move || {
            let infos: Vec<JsonValue> = infos_of.lock().iter().map(js_of).collect();
            check(&infos)
        },
        None,
    )
    .await;
}

type FetchDeferred = Arc<
    dyn Fn(
            Model,
            DeferredHandle,
            Option<ModelsDeferredFetchOptions>,
        ) -> BoxFuture<'static, AssistantMessage>
        + Send
        + Sync,
>;

type CancelDeferred = Arc<dyn Fn() -> BoxFuture<'static, Result<(), AuthError>> + Send + Sync>;

/// `models` with `fetchDeferred` or `cancelDeferred` replaced.
struct OverridingModels {
    inner: Arc<dyn MutableModels>,
    fetch_deferred: Option<FetchDeferred>,
    cancel_deferred: Option<CancelDeferred>,
}

#[async_trait]
impl Models for OverridingModels {
    fn get_providers(&self) -> Vec<Arc<Provider>> {
        self.inner.get_providers()
    }
    fn get_provider(&self, id: &str) -> Option<Arc<Provider>> {
        self.inner.get_provider(id)
    }
    fn get_models(&self, provider: Option<&str>) -> Vec<Model> {
        self.inner.get_models(provider)
    }
    fn get_model(&self, provider: &str, id: &str) -> Option<Model> {
        self.inner.get_model(provider, id)
    }
    fn get_models_of_type(&self, r#type: ModelType, provider: Option<&str>) -> Vec<AnyModel> {
        self.inner.get_models_of_type(r#type, provider)
    }
    fn get_model_of_type(&self, r#type: ModelType, provider: &str, id: &str) -> Option<AnyModel> {
        self.inner.get_model_of_type(r#type, provider, id)
    }
    fn get_all_models(&self, provider: Option<&str>) -> Vec<AnyModel> {
        self.inner.get_all_models(provider)
    }
    async fn refresh(&self, options: ModelsRefreshOptions) -> ModelsRefreshResult {
        self.inner.refresh(options).await
    }
    async fn check_auth(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<AuthCheck>, AuthError> {
        self.inner.check_auth(provider_id, options).await
    }
    async fn get_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<Model>, AuthError> {
        self.inner.get_available(provider_id, options).await
    }
    async fn get_available_of_type(
        &self,
        r#type: ModelType,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        self.inner
            .get_available_of_type(r#type, provider_id, options)
            .await
    }
    async fn get_all_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        self.inner.get_all_available(provider_id, options).await
    }
    async fn get_auth(
        &self,
        target: AuthTarget<'_>,
        overrides: Option<AuthResolutionOverrides>,
    ) -> Result<Option<AuthResult>, AuthError> {
        self.inner.get_auth(target, overrides).await
    }
    async fn login(
        &self,
        provider_id: &str,
        r#type: AuthType,
        interaction: AuthInteraction,
        options: Option<LoginOptions>,
    ) -> Result<Credential, AuthError> {
        self.inner
            .login(provider_id, r#type, interaction, options)
            .await
    }
    async fn logout(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError> {
        self.inner.logout(provider_id, options).await
    }
    fn stream(
        &self,
        model: &Model,
        context: &AiContext,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessageEventStream {
        self.inner.stream(model, context, options)
    }
    async fn complete(
        &self,
        model: &Model,
        context: &AiContext,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessage {
        self.inner.complete(model, context, options).await
    }
    fn stream_simple(
        &self,
        model: &Model,
        context: &AiContext,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessageEventStream {
        self.inner.stream_simple(model, context, options)
    }
    async fn complete_simple(
        &self,
        model: &Model,
        context: &AiContext,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessage {
        self.inner.complete_simple(model, context, options).await
    }
    fn stream_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessageEventStream {
        self.inner.stream_deferred(model, handle, options)
    }
    async fn fetch_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessage {
        match &self.fetch_deferred {
            Some(fetch_deferred) => fetch_deferred(model.clone(), handle.clone(), options).await,
            None => self.inner.fetch_deferred(model, handle, options).await,
        }
    }
    async fn cancel_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredCancelOptions>,
    ) -> Result<(), AuthError> {
        match &self.cancel_deferred {
            Some(cancel_deferred) => cancel_deferred().await,
            None => self.inner.cancel_deferred(model, handle, options).await,
        }
    }
    async fn generate_images(
        &self,
        model: &ImageModel,
        context: &ImagesContext,
        options: Option<ModelsImagesOptions>,
    ) -> AssistantImages {
        self.inner.generate_images(model, context, options).await
    }
    async fn classify(
        &self,
        model: &ClassifierModel,
        context: &ClassifierContext,
        options: Option<ModelsClassifierOptions>,
    ) -> ClassifierResult {
        self.inner.classify(model, context, options).await
    }
}

impl MutableModels for OverridingModels {
    fn set_provider(&self, provider: Provider) {
        self.inner.set_provider(provider);
    }
    fn delete_provider(&self, id: &str) {
        self.inner.delete_provider(id);
    }
    fn clear_providers(&self) {
        self.inner.clear_providers();
    }
}

/// `setup` with `models` in place of its own.
fn with_models(base: ChatSetup, models: Arc<dyn MutableModels>) -> ChatSetup {
    ChatSetup { models, ..base }
}

/// What [`deferred_setup`] made.
struct DeferredSetup {
    setup: ChatSetup,
    fetching: crate::task_support::Deferred,
    fetches: Arc<AtomicUsize>,
}

/// A setup whose model answers deferred, and whose first fetch of each deferred response is in flight until the
/// Harness stops; later fetches answer. `fetching` resolves when the first fetch began.
fn deferred_setup(poll_after_ms: f64) -> DeferredSetup {
    let base = chat_setup(RegisterFauxProviderOptions {
        deferred: Some(FauxDeferredOptions {
            poll_after_ms: Some(poll_after_ms),
            pending_fetches: None,
        }),
        ..Default::default()
    });
    base.settings.lock().stream = Some(ConversationStreamOptions {
        deferred: Some(DeferredOption::Enabled(true)),
        ..Default::default()
    });
    base.faux
        .set_responses(vec![answer("deferred answer").into()]);
    let fetching = deferred::<()>();
    let fetches = Arc::new(AtomicUsize::new(0));
    let inner = base.models.clone();
    let fetch_deferred: FetchDeferred = {
        let (inner, fetching, fetches) = (inner.clone(), fetching.clone(), fetches.clone());
        Arc::new(move |model, handle, options| {
            let (inner, fetching) = (inner.clone(), fetching.clone());
            let fetch = fetches.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                if fetch > 1 {
                    return inner.fetch_deferred(&model, &handle, options).await;
                }
                fetching.resolve(());
                let signal = options
                    .and_then(|options| options.base.base.signal.clone())
                    .expect("a fetch has a signal");
                signal.wait().await;
                faux_assistant_message(
                    Vec::<AssistantContent>::new(),
                    FauxAssistantMessageOptions {
                        stop_reason: Some(StopReason::Aborted),
                        error_message: signal.reason().map(|reason| reason.to_string()),
                        ..Default::default()
                    },
                )
            }
            .boxed()
        })
    };
    let models = Arc::new(OverridingModels {
        inner,
        fetch_deferred: Some(fetch_deferred),
        cancel_deferred: None,
    });
    DeferredSetup {
        setup: with_models(base, models),
        fetching,
        fetches,
    }
}

/// Submit to a fresh chat at `sqlite`, let its deferred response be fetched, and crash during that fetch.
async fn crash_while_polling(
    sqlite: &Sqlite,
    setup: &ChatSetup,
    fetching: &crate::task_support::Deferred,
) -> (SubmissionId, TaskId) {
    let opened = open(sqlite, setup).await;
    opened.harness.resume().unwrap();
    let id = submit(opened.root.as_ref(), "hi").await;
    fetching.promise.clone().await.unwrap();
    let task_id = run_task(opened.harness.as_ref()).await;
    assert_match_object(
        &task_state(opened.harness.as_ref(), task_id).await,
        &json!({ "status": "running", "checkpoint": { "phase": "poll" } }),
    );
    opened.kill();
    (id, task_id)
}

/// `runFailure` of `pi.live` with any `first`.
fn assert_run_failure(
    live: &JsonValue,
    task_id: TaskId,
    id: SubmissionId,
    reason: &str,
    detail: &str,
) {
    let keys: Vec<&String> = live.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["runFailure"], "{live}");
    assert!(live["runFailure"]["first"].is_number(), "{live}");
    let mut failure = live["runFailure"].clone();
    failure.as_object_mut().unwrap().remove("first");
    assert_eq!(
        failure,
        json!({ "taskId": task_id, "inputs": [id], "reason": reason, "detail": detail })
    );
}

/// `generation` of a `pi.live` value with a retry, its `at` checked by `at`.
fn assert_retry(generation: &JsonValue, at: Option<f64>, error: &str) {
    let mut generation = generation.clone();
    let retry_at = generation["retry"]
        .as_object_mut()
        .unwrap()
        .remove("at")
        .expect("a retry time");
    assert!(retry_at.is_number());
    if let Some(at) = at {
        assert_eq!(retry_at.as_f64(), Some(at));
    }
    assert_eq!(
        generation,
        json!({ "attempt": 1, "retry": { "error": error } })
    );
}

mod a_generation_interrupted_while_the_model_answers_11139 {
    use super::*;

    #[tokio::test]
    async fn charges_the_attempt_keeps_the_partial_waits_for_the_retry_backoff_and_answers_on_the_next_attempt()
     {
        let path = sqlite_path();
        let first = streaming();
        set_retry(&first, retry(true, Some(2.0), Some(1.0)));
        let (id, task_id) = crash_while_streaming(&path, &first).await;

        let setup = chat_setup(Default::default());
        set_retry(&setup, retry(true, Some(2.0), Some(1.0)));
        let sent: Arc<Mutex<Vec<Vec<&'static str>>>> = Arc::default();
        {
            let sent = sent.clone();
            setup
                .faux
                .set_responses(vec![FauxResponseStep::factory(move |request, _, _, _| {
                    sent.lock()
                        .push(request.messages.iter().map(role).collect());
                    Ok(answer("answer"))
                })]);
        }
        let opened = open(&path, &setup).await;
        let values = live_values(opened.harness.as_ref());
        let partial =
            message_text(&live(opened.harness.as_ref()).await["generation"]["message"]).unwrap();
        assert_eq!(
            get_task(opened.harness.as_ref(), task_id)
                .await
                .unwrap()
                .restarts,
            Some(1)
        );
        opened.harness.resume().unwrap();
        assert_eq!(
            settled(opened.harness.as_ref(), id).await["status"],
            json!("done")
        );
        // The backoff showed in `pi.live` with why.
        let retry = values
            .lock()
            .iter()
            .find(|value| !value["generation"]["retry"].is_null())
            .map(|value| value["generation"].clone())
            .expect("a retry");
        assert_retry(
            &retry,
            None,
            "The host stopped while the model was answering, on attempt 1",
        );
        assert!(
            values
                .lock()
                .iter()
                .any(|value| value["generation"]["attempt"] == 2)
        );
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(kinds(&entries), ["pi.user", "pi.assistant", "pi.assistant"]);
        assert_eq!(stop_reason(&entries[1]), StopReason::Aborted);
        assert_eq!(text_of(Some(first_model(&entries[1]))), Some(partial));
        // The aborted partial is excluded from the next request.
        assert_eq!(*sent.lock(), [["user"]]);
        assert_eq!(live(opened.harness.as_ref()).await, json!({}));
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn sleeps_the_backoff_of_settings_retry_before_the_next_attempt() {
        let path = sqlite_path();
        let first = streaming();
        set_retry(&first, retry(true, Some(2.0), Some(60_000.0)));
        let (_, task_id) = crash_while_streaming(&path, &first).await;

        let setup = chat_setup(Default::default());
        set_retry(&setup, retry(true, Some(2.0), Some(60_000.0)));
        let now = 1_000_000.0;
        setup.set_now(move || now);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        wait_for_state(&opened.harness, task_id, |state| {
            state["status"] == "sleeping"
        })
        .await;
        let record = get_task(opened.harness.as_ref(), task_id).await.unwrap();
        assert_match_object(
            &js_of(&record.state),
            &js_of(
                &json!({ "status": "sleeping", "until": now + 60_000.0, "checkpoint": { "phase": "retry" } }),
            ),
        );
        assert_eq!(record.restarts, None);
        assert_retry(
            &live(opened.harness.as_ref()).await["generation"],
            Some(now + 60_000.0),
            "The host stopped while the model was answering, on attempt 1",
        );
        assert_eq!(
            js_of(&opened.harness.wake()),
            js_of(&json!({ "active": false, "at": now + 60_000.0 }))
        );
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn ends_the_run_interrupted_once_no_retry_is_left_keeping_every_partial() {
        let path = sqlite_path();
        let first = streaming();
        set_retry(&first, retry(true, Some(1.0), Some(1.0)));
        let (id, task_id) = crash_while_streaming(&path, &first).await;
        // Attempt 2 is interrupted too.
        let second = streaming();
        set_retry(&second, retry(true, Some(1.0), Some(1.0)));
        crash_again(&path, &second, task_id).await;

        let setup = chat_setup(Default::default());
        set_retry(&setup, retry(true, Some(1.0), Some(1.0)));
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let text = "The host stopped while the model was answering, on attempt 2";
        assert_match_object(
            &settled(opened.harness.as_ref(), id).await,
            &json!({ "status": "unanswered", "reason": "interrupted", "detail": text }),
        );
        assert_run_failure(
            &live(opened.harness.as_ref()).await,
            task_id,
            id,
            "interrupted",
            text,
        );
        let receipt = opened
            .harness
            .wait_for_task(task_id, &context())
            .await
            .unwrap();
        assert_eq!(
            js_of(&receipt)["state"]["outcome"],
            json!({ "status": "failed", "error": { "message": text, "detail": { "reason": "interrupted" } } })
        );
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(kinds(&entries), ["pi.user", "pi.assistant", "pi.assistant"]);
        assert_eq!(
            entries[1..].iter().map(stop_reason).collect::<Vec<_>>(),
            [StopReason::Aborted, StopReason::Aborted]
        );
        // No request was sent after the second crash.
        assert_eq!(setup.faux.state.lock().call_count, 0);
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn ends_the_run_at_once_when_retries_are_disabled() {
        let path = sqlite_path();
        let first = streaming();
        let (id, _) = crash_while_streaming(&path, &first).await;
        let setup = chat_setup(Default::default());
        set_retry(&setup, retry(false, None, None));
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        assert_match_object(
            &settled(opened.harness.as_ref(), id).await,
            &json!({ "status": "unanswered", "reason": "interrupted" }),
        );
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn resends_after_a_clean_close_a_close_is_not_a_crash() {
        let path = sqlite_path();
        let first = streaming();
        set_retry(&first, retry(false, None, None));
        let opened = open(&path, &first).await;
        opened.harness.resume().unwrap();
        let id = submit(opened.root.as_ref(), "hi").await;
        let harness = opened.harness.clone();
        wait_for(
            move || {
                let harness = harness.clone();
                async move { has_message(harness.as_ref()).await }.boxed()
            },
            None,
        )
        .await;
        let task_id = run_task(opened.harness.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();

        let setup = chat_setup(Default::default());
        set_retry(&setup, retry(false, None, None));
        setup.faux.set_responses(vec![answer("answer").into()]);
        let reopened = open(&path, &setup).await;
        assert_eq!(
            get_task(reopened.harness.as_ref(), task_id)
                .await
                .unwrap()
                .restarts,
            None
        );
        reopened.harness.resume().unwrap();
        assert_eq!(
            settled(reopened.harness.as_ref(), id).await["status"],
            json!("done")
        );
        reopened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn does_not_charge_a_generation_that_sleeps_in_a_retry_or_waits_for_its_tools() {
        let path = sqlite_path();
        let setup = chat_setup(Default::default());
        set_retry(&setup, retry(true, Some(1.0), Some(60_000.0)));
        let gate = deferred::<()>();
        let started = deferred::<()>();
        let mut hold = tool("hold", Some("Waits"));
        hold.replay = Some(ToolReplay::Safe);
        {
            let (gate, started) = (gate.clone(), started.clone());
            hold.execute = Arc::new(move |_args, _api, _ctx| {
                let (gate, started) = (gate.clone(), started.clone());
                async move {
                    started.resolve(());
                    let _ = gate.promise.await;
                    Ok(ToolReturn::Result(ToolExecutionResult::default()))
                }
                .boxed()
            });
        }
        add_tool(&setup.registry, define_tool(hold), None);
        let error = faux_assistant_message(
            Vec::<AssistantContent>::new(),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::Error),
                error_message: Some("503 Service Unavailable".to_owned()),
                ..Default::default()
            },
        );
        setup.faux.set_responses(vec![error.into()]);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let id = submit(opened.root.as_ref(), "hi").await;
        let task_id = run_task(opened.harness.as_ref()).await;
        wait_for_state(&opened.harness, task_id, |state| {
            state["status"] == "sleeping"
        })
        .await;
        opened.kill();

        // Asleep in its retry: not running, so not cut off.
        let later = chat_setup(Default::default());
        set_retry(&later, retry(true, Some(1.0), Some(60_000.0)));
        later.set_now(|| pi_js::globals::date_now() + 120_000.0);
        add_tool(
            &later.registry,
            setup.registry.snapshot().tools()[0].tool.clone(),
            None,
        );
        later.faux.set_responses(vec![
            tool_call("hold", "c1").into(),
            done_text("done").into(),
        ]);
        let opened = open(&path, &later).await;
        assert_eq!(
            get_task(opened.harness.as_ref(), task_id)
                .await
                .unwrap()
                .restarts,
            None
        );
        opened.harness.resume().unwrap();
        // Waiting for its tool round: not running either.
        started.promise.clone().await.unwrap();
        assert_match_object(
            &task_state(opened.harness.as_ref(), task_id).await,
            &json!({ "status": "waiting", "checkpoint": { "phase": "tools" } }),
        );
        opened.kill();

        let opened = open(&path, &later).await;
        assert_eq!(
            get_task(opened.harness.as_ref(), task_id)
                .await
                .unwrap()
                .restarts,
            None
        );
        gate.resolve(());
        opened.harness.resume().unwrap();
        assert_eq!(
            settled(opened.harness.as_ref(), id).await["status"],
            json!("done")
        );
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn ends_a_run_whose_generation_is_cut_off_restartlimit_times_outside_a_request() {
        let path = sqlite_path();
        let setup = chat_setup(Default::default());
        setup.settings.lock().restart_limit = Some(1.0);
        let reached = deferred::<()>();
        // Preparation never finishes, as one that exhausts the host's memory would not.
        {
            let reached = reached.clone();
            add_section(
                &setup.registry,
                "preamble",
                Arc::new(move |_input, section_context: Context| {
                    let reached = reached.clone();
                    async move {
                        reached.resolve(());
                        aborted(section_context.abort_signal().unwrap().clone()).await
                    }
                    .boxed()
                }),
                None,
                None,
            );
        }
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let id = submit(opened.root.as_ref(), "hi").await;
        reached.promise.clone().await.unwrap();
        let task_id = run_task(opened.harness.as_ref()).await;
        opened.kill();

        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let text = "The generation was interrupted once in its prepare phase";
        assert_match_object(
            &settled(opened.harness.as_ref(), id).await,
            &json!({ "status": "unanswered", "reason": "restart_limit", "detail": text }),
        );
        assert_run_failure(
            &live(opened.harness.as_ref()).await,
            task_id,
            id,
            "restart_limit",
            text,
        );
        wait_for_info(&setup, |infos| !infos.is_empty()).await;
        assert!(contains_matching(
            &infos(&setup),
            &json!({ "kind": "task_interrupted", "reason": "restart_limit", "restarts": 1 })
        ));
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }
}

mod other_tasks_cut_off_restartlimit_times_in_a_row_11139 {
    use super::*;

    #[tokio::test]
    async fn ends_a_tool_call_with_an_error_result_instead_of_running_it_again() {
        let path = sqlite_path();
        let setup = chat_setup(Default::default());
        {
            let mut settings = setup.settings.lock();
            settings.restart_limit = Some(2.0);
            settings.progress = Some(PartialProgressPolicy {
                output_interval_ms: Some(0.0),
                persist_within_ms: Some(0.0),
                ..Default::default()
            });
        }
        let runs = Arc::new(AtomicUsize::new(0));
        let running: Arc<Mutex<crate::task_support::Deferred>> = Arc::new(Mutex::new(deferred()));
        let mut heavy = tool("heavy", Some("Never finishes"));
        heavy.replay = Some(ToolReplay::Safe);
        {
            let (runs, running) = (runs.clone(), running.clone());
            heavy.execute = Arc::new(move |_args, api, call_context| {
                runs.fetch_add(1, Ordering::SeqCst);
                let running = running.lock().clone();
                async move {
                    api.output(OutputChunk::Text("partial\n"), None)?;
                    running.resolve(());
                    aborted(call_context.abort_signal().unwrap().clone()).await
                }
                .boxed()
            });
        }
        add_tool(&setup.registry, define_tool(heavy), None);
        setup.faux.set_responses(vec![
            FauxResponseStep::factory(|_, _, _, _| Ok(tool_call("heavy", "c1"))),
            FauxResponseStep::factory(|request, _, _, _| {
                let result = request.messages.last();
                Ok(answer(&format!(
                    "saw: {}",
                    text_of(result).unwrap_or_default()
                )))
            }),
        ]);
        let mut opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let id = submit(opened.root.as_ref(), "go").await;
        for _crash in 1..=2 {
            let current = running.lock().clone();
            current.promise.clone().await.unwrap();
            *running.lock() = deferred();
            stored().await;
            opened.kill();
            opened = open(&path, &setup).await;
            opened.harness.resume().unwrap();
        }
        assert_eq!(
            settled(opened.harness.as_ref(), id).await["status"],
            json!("done")
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let result = entries
            .iter()
            .find(|entry| entry.kind == "pi.tool-result")
            .expect("a tool result");
        let Message::ToolResult(message) = first_model(result) else {
            panic!("expected a tool result message");
        };
        assert!(message.is_error);
        assert_match_object(
            &js_of(&result.data),
            &json!({
                "diagnostics": [{
                    "severity": "error",
                    "code": "restart_limit",
                    "message": "Tool heavy was interrupted 2 times in a row; it is not run again",
                }],
            }),
        );
        // The slot's partial output is kept, as for an interrupted call.
        assert!(
            text_of(Some(first_model(result)))
                .unwrap()
                .contains("partial")
        );
        let page = harness_impl(opened.harness.as_ref())
            .unwrap()
            .commit(
                Box::new(|tx| {
                    async move {
                        tx.scan_tasks(
                            TaskQuery {
                                kind: Some("pi.tool".to_owned()),
                                ..Default::default()
                            },
                            10,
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
        let tool_task = &page.items[0];
        assert_match_object(
            &js_of(&tool_task.state),
            &json!({
                "status": "terminal",
                "outcome": { "status": "failed", "error": { "detail": { "reason": "restart_limit" } } },
            }),
        );
        assert!(infos(&setup).contains(&json!({
            "kind": "task_interrupted",
            "task": { "id": tool_task.id, "kind": "pi.tool", "conversationId": ROOT_CONVERSATION_ID },
            "reason": "restart_limit",
            "restarts": 2,
        })));
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn fails_a_compaction_into_compactionfailure() {
        let path = sqlite_path();
        let setup = chat_setup(Default::default());
        {
            let mut settings = setup.settings.lock();
            settings.restart_limit = Some(1.0);
            // Little recent context is kept, so the first turn is summarized.
            settings.compaction = Some(CompactionSettings {
                enabled: Some(false),
                keep_recent_tokens: Some(10.0),
                ..Default::default()
            });
        }
        setup
            .faux
            .set_responses(vec![answer("a1").into(), answer("a2").into()]);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        for content in ["u1 ".repeat(200), "u2 ".repeat(200)] {
            opened
                .root
                .submit(input(&content), &context())
                .await
                .unwrap()
                .wait(&context())
                .await
                .unwrap();
        }
        // The summary request never returns.
        let hanging = unanswered();
        setup.faux.set_responses(vec![hanging.step]);
        let compaction = opened.root.compact(None, &context()).await.unwrap();
        hanging.reached.clone().await.unwrap();
        opened.kill();

        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let error = "Compaction was interrupted once";
        let receipt = opened
            .harness
            .wait_for_task(compaction, &context())
            .await
            .unwrap();
        assert_eq!(
            js_of(&receipt)["state"]["outcome"],
            json!({ "status": "failed", "error": { "message": error, "detail": { "reason": "restart_limit" } } })
        );
        let state = live(opened.harness.as_ref()).await;
        assert_eq!(
            state["compactionFailure"],
            json!({ "taskId": compaction, "trigger": "manual", "error": error })
        );
        assert!(state.get("compactions").is_none(), "{state}");
        wait_for_info(&setup, |infos| !infos.is_empty()).await;
        assert!(infos(&setup).contains(&json!({
            "kind": "task_interrupted",
            "task": { "id": compaction, "kind": "pi.compaction", "conversationId": ROOT_CONVERSATION_ID },
            "reason": "restart_limit",
            "restarts": 1,
        })));
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }
}

mod crash_edges_11139 {
    use super::*;

    #[tokio::test]
    async fn charges_a_crash_during_a_poll_s_fetch_then_polls_the_same_deferred_response_again() {
        let path = sqlite_path();
        let DeferredSetup {
            setup,
            fetching,
            fetches,
        } = deferred_setup(10.0);
        set_retry(&setup, retry(true, Some(2.0), Some(1.0)));
        let (id, task_id) = crash_while_polling(&path, &setup, &fetching).await;

        let opened = open(&path, &setup).await;
        let values = live_values(opened.harness.as_ref());
        assert_eq!(
            get_task(opened.harness.as_ref(), task_id)
                .await
                .unwrap()
                .restarts,
            Some(1)
        );
        opened.harness.resume().unwrap();
        let settlement = settled(opened.harness.as_ref(), id).await;
        assert_eq!(settlement["status"], json!("done"));
        let retry = values
            .lock()
            .iter()
            .find(|value| !value["generation"]["retry"].is_null())
            .map(|value| value["generation"].clone())
            .expect("a retry");
        assert_retry(
            &retry,
            None,
            "The host stopped while the deferred answer was fetched, on attempt 1",
        );
        assert!(values.lock().iter().any(|value| {
            value["generation"]["attempt"] == 2 && !value["generation"]["deferred"].is_null()
        }));
        // One request, polled twice: the provider's job is neither dropped nor submitted again.
        assert_eq!(setup.faux.state.lock().call_count, 1);
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        assert!(setup.faux.state.lock().cancelled_deferred.is_empty());
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(
            text_of(Some(first_model(entries.last().unwrap()))),
            Some("deferred answer".to_owned())
        );
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn cancels_the_deferred_response_when_a_crash_during_its_poll_ends_the_run() {
        let path = sqlite_path();
        let DeferredSetup {
            setup, fetching, ..
        } = deferred_setup(10.0);
        set_retry(&setup, retry(false, None, None));
        let (id, task_id) = crash_while_polling(&path, &setup, &fetching).await;
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let text = "The host stopped while the deferred answer was fetched, on attempt 1";
        assert_match_object(
            &settled(opened.harness.as_ref(), id).await,
            &json!({ "status": "unanswered", "reason": "interrupted", "detail": text }),
        );
        assert_run_failure(
            &live(opened.harness.as_ref()).await,
            task_id,
            id,
            "interrupted",
            text,
        );
        assert_eq!(setup.faux.state.lock().cancelled_deferred.len(), 1);
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn charges_an_interrupted_poll_even_when_the_clock_moved_backwards() {
        let path = sqlite_path();
        let DeferredSetup {
            setup, fetching, ..
        } = deferred_setup(10.0);
        let now = Arc::new(Mutex::new(1000.0));
        {
            let now = now.clone();
            setup.set_now(move || *now.lock());
        }
        set_retry(&setup, retry(false, None, None));
        let first = open(&path, &setup).await;
        first.harness.resume().unwrap();
        let id = submit(first.root.as_ref(), "hi").await;
        let harness = first.harness.clone();
        wait_for(
            move || {
                let harness = harness.clone();
                async move { !live(harness.as_ref()).await["generation"]["deferred"].is_null() }
                    .boxed()
            },
            None,
        )
        .await;
        *now.lock() = 1010.0;
        first.harness.resume().unwrap();
        fetching.promise.clone().await.unwrap();
        first.kill();
        // A replacement host whose clock is behind: the poll looks not due yet, but its fetch was cut off.
        *now.lock() = 1000.0;
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        assert_match_object(
            &settled(opened.harness.as_ref(), id).await,
            &json!({ "status": "unanswered", "reason": "interrupted" }),
        );
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn charges_a_request_once_when_a_crash_is_followed_by_a_clean_close_before_the_charge() {
        let path = sqlite_path();
        let first = streaming();
        set_retry(&first, retry(true, Some(3.0), Some(1.0)));
        let (id, task_id) = crash_while_streaming(&path, &first).await;
        let setup = chat_setup(Default::default());
        set_retry(&setup, retry(true, Some(3.0), Some(1.0)));
        setup.faux.set_responses(vec![answer("answer").into()]);
        let opened = open(&path, &setup).await;
        opened.harness.close(&context()).await.unwrap();
        let opened = open(&path, &setup).await;
        assert_eq!(
            get_task(opened.harness.as_ref(), task_id)
                .await
                .unwrap()
                .restarts,
            Some(1)
        );
        let values = live_values(opened.harness.as_ref());
        opened.harness.resume().unwrap();
        assert_eq!(
            settled(opened.harness.as_ref(), id).await["status"],
            json!("done")
        );
        let charged: Vec<JsonValue> = values
            .lock()
            .iter()
            .filter(|value| !value["generation"]["retry"].is_null())
            .map(|value| value["generation"]["attempt"].clone())
            .collect();
        assert_eq!(charged, [json!(1)]);
        assert_eq!(
            kinds(&all_entries(opened.root.as_ref(), None).await.unwrap()),
            ["pi.user", "pi.assistant", "pi.assistant"]
        );
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn ends_a_run_restart_limit_when_charging_the_interrupted_request_keeps_being_cut_off() {
        let path = sqlite_path();
        let first = streaming();
        first.settings.lock().restart_limit = Some(1.0);
        let (id, task_id) = crash_while_streaming(&path, &first).await;
        // At the limit: the partial is still kept.
        let setup = chat_setup(Default::default());
        setup.settings.lock().restart_limit = Some(1.0);
        let opened = open(&path, &setup).await;
        let partial =
            message_text(&live(opened.harness.as_ref()).await["generation"]["message"]).unwrap();
        opened.harness.resume().unwrap();
        let text = "The generation was interrupted once in its request phase";
        assert_match_object(
            &settled(opened.harness.as_ref(), id).await,
            &json!({ "status": "unanswered", "reason": "restart_limit", "detail": text }),
        );
        assert_run_failure(
            &live(opened.harness.as_ref()).await,
            task_id,
            id,
            "restart_limit",
            text,
        );
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(kinds(&entries), ["pi.user", "pi.assistant"]);
        assert_eq!(text_of(Some(first_model(&entries[1]))), Some(partial));
        assert_eq!(setup.faux.state.lock().call_count, 0);
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn drops_the_partial_past_the_limit_where_converting_it_may_be_what_keeps_failing() {
        let path = sqlite_path();
        let first = streaming();
        let (id, task_id) = crash_while_streaming(&path, &first).await;
        // As if the charge had been cut off twice before: the open after this crash counts 3, past the limit of 2.
        let raw = open_node_sqlite_storage(&path.path, Default::default())
            .await
            .unwrap();
        let record = raw.task(task_id, &context()).await.unwrap().unwrap();
        commit_writes(
            &raw,
            vec![StorageWrite::Task {
                value: Box::new(TaskRecord {
                    restarts: Some(2),
                    ..record
                }),
            }],
            &context(),
        )
        .await
        .unwrap();
        raw.close(&context()).await.unwrap();
        let setup = chat_setup(Default::default());
        setup.settings.lock().restart_limit = Some(2.0);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        assert_match_object(
            &settled(opened.harness.as_ref(), id).await,
            &json!({
                "status": "unanswered",
                "reason": "restart_limit",
                "detail": "The generation was interrupted 3 times in a row in its request phase",
            }),
        );
        assert_eq!(
            kinds(&all_entries(opened.root.as_ref(), None).await.unwrap()),
            ["pi.user"]
        );
        assert!(
            live(opened.harness.as_ref())
                .await
                .get("generation")
                .is_none()
        );
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }

    #[tokio::test]
    async fn ends_a_run_someone_aborted_as_aborted_when_its_abort_handler_is_cut_off_restartlimit_times()
     {
        let path = sqlite_path();
        let base = chat_setup(RegisterFauxProviderOptions {
            deferred: Some(FauxDeferredOptions {
                poll_after_ms: Some(3_600_000.0),
                pending_fetches: None,
            }),
            ..Default::default()
        });
        {
            let mut settings = base.settings.lock();
            settings.restart_limit = Some(2.0);
            settings.stream = Some(ConversationStreamOptions {
                deferred: Some(DeferredOption::Enabled(true)),
                ..Default::default()
            });
        }
        base.faux.set_responses(vec![answer("never").into()]);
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
        let setup = with_models(base, models);
        let mut opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let id = submit(opened.root.as_ref(), "hi").await;
        let task_id = run_task(opened.harness.as_ref()).await;
        wait_for_state(&opened.harness, task_id, |state| {
            state["status"] == "sleeping"
        })
        .await;
        {
            let aborting = opened.root.abort(&context(), None);
            tokio::spawn(async move {
                let _ = aborting.await;
            });
        }
        for crash in 1..=2 {
            let counted = cancels.clone();
            wait_for(move || counted.load(Ordering::SeqCst) == crash, None).await;
            opened.kill();
            opened = open(&path, &setup).await;
            assert_eq!(
                get_task(opened.harness.as_ref(), task_id)
                    .await
                    .unwrap()
                    .restarts,
                Some(crash as u32)
            );
            opened.harness.resume().unwrap();
        }
        let detail = format!("Abort handler of task {task_id} (pi.generation) was cut off 2 times");
        assert_match_object(
            &settled(opened.harness.as_ref(), id).await,
            &json!({ "status": "unanswered", "reason": "aborted", "detail": detail }),
        );
        assert_run_failure(
            &live(opened.harness.as_ref()).await,
            task_id,
            id,
            "aborted",
            &detail,
        );
        let receipt = opened
            .harness
            .wait_for_task(task_id, &context())
            .await
            .unwrap();
        assert_match_object(
            &js_of(&receipt)["state"]["outcome"],
            &json!({ "status": "faulted", "error": { "detail": { "reason": "restart_limit" } } }),
        );
        wait_for_info(&setup, |infos| {
            infos.iter().any(|info| info["kind"] == "task_faulted")
        })
        .await;
        assert!(contains_matching(
            &infos(&setup),
            &json!({ "kind": "task_faulted", "reason": "restart_limit" })
        ));
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }
}

mod reports_of_work_crashes_ended_11139 {
    use super::*;

    #[tokio::test]
    async fn reports_task_interrupted_for_a_run_that_ends_interrupted_and_for_a_task_that_ends_at_the_limit()
     {
        let path = sqlite_path();
        let first = streaming();
        set_retry(&first, retry(false, None, None));
        let (_, task_id) = crash_while_streaming(&path, &first).await;
        let setup = chat_setup(Default::default());
        set_retry(&setup, retry(false, None, None));
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        opened
            .harness
            .wait_for_task(task_id, &context())
            .await
            .unwrap();
        wait_for_info(&setup, |infos| !infos.is_empty()).await;
        assert_eq!(
            infos(&setup),
            [json!({
                "kind": "task_interrupted",
                "task": { "id": task_id, "kind": "pi.generation", "conversationId": ROOT_CONVERSATION_ID },
                "reason": "interrupted",
                "restarts": 1,
            })]
        );
        assert!(
            setup.reports.lock()[0]
                .to_string()
                .contains("The host stopped while the model was answering, on attempt 1")
        );
        opened.harness.close(&context()).await.unwrap();
        path.cleanup().await;
    }
}

mod the_restart_limit_on_the_normal_path_11139 {
    use super::*;

    /// Whether the settings source was called by the Session's read of one field (`SessionImpl::retention`,
    /// `SessionImpl::persist_within_ms`), not by a resolution of the settings. Told by the caller's frame, which test
    /// builds keep. A frame's name has one of two forms: the debug info's short name (`retention`), or, where the
    /// debug info cannot be read, such as a test binary whose object files a later build replaced, the symbol's path
    /// (`<pi_durable::session::session::SessionImpl>::retention`, or `...SessionImpl::retention::h0123456789abcdef`
    /// with legacy mangling). Both count, so the result does not depend on the debug info being there.
    fn from_session_field_read() -> bool {
        let stack = std::backtrace::Backtrace::force_capture().to_string();
        stack.lines().any(|line| {
            line.trim().split_once(": ").is_some_and(|(_, name)| {
                let name = without_symbol_hash(name);
                ["retention", "persist_within_ms"].iter().any(|field| {
                    name == *field
                        || name.ends_with(&format!("SessionImpl::{field}"))
                        || name.ends_with(&format!("SessionImpl>::{field}"))
                })
            })
        })
    }

    /// `name` without the `::h` and 16 hex digits that legacy symbol mangling appends.
    fn without_symbol_hash(name: &str) -> &str {
        match name.rsplit_once("::h") {
            Some((path, hash))
                if hash.len() == 16 && hash.chars().all(|c| c.is_ascii_hexdigit()) =>
            {
                path
            }
            _ => name,
        }
    }

    #[tokio::test]
    async fn resolves_the_settings_no_more_often_than_before_only_a_task_that_was_cut_off_reads_the_limit()
     {
        let setup = chat_setup(Default::default());
        let resolutions = Arc::new(AtomicUsize::new(0));
        let mut t = tool("t", Some("t"));
        t.replay = Some(ToolReplay::Safe);
        add_tool(&setup.registry, define_tool(t), None);
        let rounds = 5;
        let mut responses: Vec<FauxResponseStep> = Vec::new();
        for round in 0..=rounds {
            let id = format!("c{round}");
            responses.push(FauxResponseStep::factory(move |_, _, _, _| {
                Ok(tool_call("t", &id))
            }));
            responses.push(FauxResponseStep::factory(|_, _, _, _| {
                Ok(done_text("done"))
            }));
        }
        setup.faux.set_responses(responses);
        // Every resolution of the host settings calls the source once. The Session also calls it on its commits, to read
        // `documentRetentionMs` and `progress` only; upstream's count of `extensions` reads leaves those out, and so
        // does this count (`from_session_field_read`).
        let counted = resolutions.clone();
        let harness = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(setup.models.clone()),
                identity: None,
                registry: setup.registry.clone(),
                settings: Some(HarnessSettingsSource::Current(Arc::new(move || {
                    if !from_session_field_read() {
                        counted.fetch_add(1, Ordering::SeqCst);
                    }
                    Some(HarnessSettings::default())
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
        // The body runs on the Harness's core, as upstream's runs on its event loop: each `submit()` after the awaited
        // `wait()` comes before the core's next step, so the passes the count covers are the ones upstream runs.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let root = harness
                    .root(
                        &context(),
                        Some(RootOptions {
                            agent: Some(AgentChange {
                                model: Some(Some(ModelRef {
                                    provider: "faux".to_owned(),
                                    model_id: "faux-1".to_owned(),
                                })),
                                ..AgentChange::default()
                            }),
                            init: None,
                        }),
                    )
                    .await
                    .unwrap();
                root.submit(input("warm up"), &context())
                    .await
                    .unwrap()
                    .wait(&context())
                    .await
                    .unwrap();
                resolutions.store(0, Ordering::SeqCst);
                for round in 0..rounds {
                    root.submit(input(&format!("round {round}")), &context())
                        .await
                        .unwrap()
                        .wait(&context())
                        .await
                        .unwrap();
                }
                // One generation round with one tool call, no more often than before the restart limit applied to every kind
                // (#11327: 49; group commit coalesces some reconcile passes).
                let per_round = resolutions.load(Ordering::SeqCst) as f64 / rounds as f64;
                // Upstream's bound, and the count it has at the pin, 35 per round on every run: Rust resolves the
                // settings exactly where upstream does.
                assert!(per_round <= 49.0, "{per_round} resolutions per round");
                assert_eq!(per_round, 35.0, "resolutions per round");
                harness.close(&context()).await.unwrap();
            })
            .await;
    }
}
