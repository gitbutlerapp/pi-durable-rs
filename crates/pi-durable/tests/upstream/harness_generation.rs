//! Port of packages/durable/test/harness-generation.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Documents, task states, submissions, and messages are compared as JSON with numbers written as JavaScript writes
//!   them ([`js`]), so `1.0` equals `1`; `expect.any(Number)` checks that the member is a number.
//! - `withStream()` and the `cancelDeferred` Proxy are [`OverridingModels`], which delegates every `Models` method
//!   but the ones it replaces.
//! - `invalidFinalStream()` ends with a final message that holds a non-finite number, since a Rust message cannot
//!   hold a function: the classification commit then throws `copyJson()`'s non-finite number error, where upstream's
//!   throws its non-JSON function error, and the test checks for that message.
//! - The streams that replace `streamSimple` push their start event, wait 300 ms, and then end with their final
//!   message, where upstream's iterator ends after the wait and `result()` resolves at once.
//! - `livePublications()` follows commits through the Session behind the Harness (`harness_impl`).
//! - `harness as unknown as SessionImpl` is the Session behind the Harness; the newer generation definition is a
//!   `CreatableTask` naming `pi.generation` at the next version.
//! - `expect(seen[0]!.signal).toBeInstanceOf(AbortSignal)` checks that the request has a signal.

pub(crate) mod generation {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock};

    use async_trait::async_trait;
    use chord::delta::Json;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use indexmap::IndexMap;
    use parking_lot::Mutex;
    use pi_ai::auth::resolve::AuthResolutionOverrides;
    use pi_ai::auth::types::{
        AuthCheck, AuthError, AuthInteraction, AuthOperationOptions, AuthResult, AuthType,
        Credential, LoginOptions, auth_error,
    };
    use pi_ai::models::{
        AuthTarget, Models, ModelsApiStreamOptions, ModelsClassifierOptions,
        ModelsDeferredCancelOptions, ModelsDeferredFetchOptions, ModelsImagesOptions,
        ModelsRefreshOptions, ModelsRefreshResult, ModelsSimpleStreamOptions, MutableModels,
        Provider,
    };
    use pi_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxDeferredOptions, FauxResponseStep, FauxTokenSize,
        RegisterFauxProviderOptions, faux_assistant_message,
    };
    use pi_ai::types::{
        AnyModel, AssistantContent, AssistantImages, AssistantMessage, AssistantMessageEvent,
        ClassifierContext, ClassifierModel, ClassifierResult, Context as AiContext, DeferredHandle,
        ImageModel, ImagesContext, Message, Model, ModelThinkingLevel, ModelType,
        SimpleStreamOptions, StopReason,
    };
    use pi_ai::utils::event_stream::AssistantMessageEventStream;
    use pi_ai::utils::identity::{
        ClientAttribution, ClientIdentity, PI_ATTRIBUTION, UserAgentMode,
    };
    use pi_durable::documents::{AnyDocToken, define_doc};
    use pi_durable::entries::{ASSISTANT_ENTRY, USER_ENTRY};
    use pi_durable::harness::agent::resolve_settings;
    use pi_durable::harness::define::{SectionOptions, define_extension, wrap_section};
    use pi_durable::harness::generation::GENERATION_TASK;
    use pi_durable::harness::harness::harness_impl;
    use pi_durable::harness::live::LIVE_DOC;
    use pi_durable::harness::provider::PROVIDER_DOC;
    use pi_durable::harness::registry::create_registry;
    use pi_durable::harness::types::{
        AbortTaskResult, AgentChange, AnyTask, CommitValue, Conversation,
        ConversationCreateOptions, ConversationStreamOptions, Extension, ExtensionSection,
        ExtensionTool, Harness, HarnessModels, HarnessOptions, HarnessSettings,
        HarnessSettingsSource, ModelRef, PartialProgressPolicy, PartialRetryPolicy, PromptSection,
        RegistryListener, RegistryReader, RegistrySnapshot, RenderSection, RootOptions,
        SubmissionDraft, ToolRegistration, Unsubscribe, downcast_commit,
    };
    use pi_durable::session::session::ObservedCommit;
    use pi_durable::storage::memory::MemoryStorage;
    use pi_durable::types::Session;
    use pi_durable::types::{
        CommitChange, CommonDocDefinition, ConversationId, ConversationOwnership, CreatableTask,
        DocArgs, DocDefinition, DocumentCommitChange, DocumentFork, DocumentHistory,
        DocumentSemantics, EntryDraft, EntryId, EntryRecord, JsonObject, StorageWrite,
        SubmissionCreate, SubmissionSettlement, TaskId, TaskOptions, TaskOwnership, TaskQuery,
        TaskRecord, Tx,
    };
    use pi_js::AbortReason;
    use serde_json::{Value as JsonValue, json};

    use crate::chat_support::{
        ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat, text_of, unanswered,
        wait_for,
    };
    use crate::harness_support::add_section;
    use crate::session_support::{
        ControlledStorage, assert_match_object, assert_throws, change, context, follow_commits,
        message, plain_error,
    };

    /// `value` with its numbers as JavaScript writes them, so `1.0` equals `1`.
    fn js(value: &JsonValue) -> JsonValue {
        serde_json::from_str(&pi_js::stringify(value)).unwrap()
    }

    fn json_of<T: serde::Serialize>(value: &T) -> JsonValue {
        js(&serde_json::to_value(value).unwrap())
    }

    fn error_503() -> AssistantMessage {
        faux_assistant_message(
            Vec::<AssistantContent>::new(),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::Error),
                error_message: Some("503 Service Unavailable".to_owned()),
                ..Default::default()
            },
        )
    }

    fn answer(text: &str) -> AssistantMessage {
        faux_assistant_message(text, FauxAssistantMessageOptions::default())
    }

    fn pending(text: &str) -> AssistantMessage {
        faux_assistant_message(
            text,
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::Pending),
                ..Default::default()
            },
        )
    }

    fn input(content: &str) -> SubmissionDraft {
        serde_json::from_value(json!({ "type": "input", "content": content }))
            .expect("an input draft")
    }

    fn setup() -> ChatSetup {
        chat_setup(RegisterFauxProviderOptions::default())
    }

    fn slow_setup(tokens_per_second: f64) -> ChatSetup {
        chat_setup(RegisterFauxProviderOptions {
            tokens_per_second: Some(tokens_per_second),
            token_size: Some(FauxTokenSize {
                min: Some(1.0),
                max: Some(1.0),
            }),
            ..Default::default()
        })
    }

    fn deferred_setup(pending_fetches: f64, poll_after_ms: f64) -> ChatSetup {
        chat_setup(RegisterFauxProviderOptions {
            deferred: Some(FauxDeferredOptions {
                pending_fetches: Some(pending_fetches),
                poll_after_ms: Some(poll_after_ms),
            }),
            ..Default::default()
        })
    }

    fn stream(options: JsonValue) -> Option<ConversationStreamOptions> {
        Some(serde_json::from_value(options).expect("stream options"))
    }

    fn untagged() -> Option<SectionOptions> {
        Some(SectionOptions { tag: Some(false) })
    }

    fn text(text: &'static str) -> RenderSection<ToolRegistration> {
        Arc::new(move |_, _| async move { Ok(Some(text.to_owned())) }.boxed())
    }

    fn faux_model() -> ModelRef {
        ModelRef::new("faux", "faux-1")
    }

    async fn open(setup: &ChatSetup) -> (Arc<dyn Harness>, Arc<dyn Conversation>) {
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        (opened.harness, opened.root)
    }

    async fn live(harness: &dyn Harness, conversation: ConversationId) -> Option<JsonValue> {
        harness
            .snapshot(&LIVE_DOC.erased(), DocArgs::owned(conversation), &context())
            .await
            .unwrap()
            .map(|value| js(&value.to_value()))
    }

    async fn run_task(harness: &Arc<dyn Harness>, conversation: ConversationId) -> TaskId {
        let found: Arc<Mutex<Option<TaskId>>> = Arc::default();
        {
            let (harness, found) = (harness.clone(), found.clone());
            wait_for(
                move || -> BoxFuture<'static, bool> {
                    let (harness, found) = (harness.clone(), found.clone());
                    async move {
                        let task = live(harness.as_ref(), conversation).await.and_then(|live| {
                            serde_json::from_value::<TaskId>(live["run"]["taskId"].clone()).ok()
                        });
                        *found.lock() = task;
                        task.is_some()
                    }
                    .boxed()
                },
                None,
            )
            .await;
        }
        let task = *found.lock();
        task.unwrap()
    }

    /// `harness.commit(change, context)`.
    async fn harness_commit<T: Send + 'static>(
        harness: &dyn Harness,
        f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
    ) -> Result<T, AbortReason> {
        harness_impl(harness)
            .expect("a Harness")
            .commit(Box::new(f), &context(), None)
            .await
    }

    /// A commit through a conversation handle, its value taken back as `T`.
    async fn commit<T: Send + 'static>(
        conversation: &dyn Conversation,
        f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
    ) -> Result<T, AbortReason> {
        let value = conversation
            .commit(
                Box::new(move |tx| {
                    async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()
                }),
                &context(),
                None,
            )
            .await?;
        Ok(downcast_commit::<T>(value).expect("the commit's value"))
    }

    /// `tx.scanTasks({ conversationId }, 10)` in a Harness commit.
    async fn tasks(harness: &dyn Harness, conversation: ConversationId) -> Vec<TaskRecord> {
        harness_commit(harness, move |tx| {
            async move {
                Ok(tx
                    .scan_tasks(
                        TaskQuery {
                            conversation_id: Some(conversation),
                            ..Default::default()
                        },
                        10,
                        None,
                    )
                    .await?
                    .items)
            }
            .boxed()
        })
        .await
        .unwrap()
    }

    /// `root.commit((tx) => tx.entry(AssistantEntry, id))`.
    async fn assistant_entry(root: &dyn Conversation, id: EntryId) -> Option<EntryRecord> {
        commit(root, move |tx| async move { tx.entry(id).await }.boxed())
            .await
            .unwrap()
            .filter(|entry| ASSISTANT_ENTRY.is(Some(entry)))
    }

    async fn submit(conversation: &dyn Conversation, content: &str) -> JsonValue {
        let submission = conversation
            .submit(input(content), &context())
            .await
            .unwrap();
        json_of(&submission.wait(&context()).await.unwrap())
    }

    fn answer_of(settled: &JsonValue) -> EntryId {
        assert!(
            settled["status"] == "done" && settled["type"] == "input",
            "Unexpected {}",
            settled["status"]
        );
        serde_json::from_value(settled["answer"].clone()).unwrap()
    }

    fn first_model(entry: Option<&EntryRecord>) -> Option<&Message> {
        entry?.model.as_ref()?.first()
    }

    async fn kinds(conversation: &dyn Conversation) -> Vec<String> {
        all_entries(conversation, None)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.kind)
            .collect()
    }

    fn message_text(value: &JsonValue) -> Option<String> {
        serde_json::from_value::<Message>(value.clone())
            .ok()
            .and_then(|message| text_of(Some(&message)))
    }

    /// Every `pi.live` value a commit changed, as memory adopted it.
    fn live_publications(harness: &dyn Harness) -> Arc<Mutex<Vec<JsonValue>>> {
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
                        kept.lock().push(js(&value.to_value()));
                    }
                }
            },
        );
        // Upstream never detaches: the follower lives as long as the Session.
        std::mem::forget(detach);
        values
    }

    fn some_value(values: &Arc<Mutex<Vec<JsonValue>>>, check: impl Fn(&JsonValue) -> bool) -> bool {
        values.lock().iter().any(check)
    }

    pub(crate) type StreamSimple = Arc<
        dyn Fn(&Model, &AiContext, Option<ModelsSimpleStreamOptions>) -> AssistantMessageEventStream
            + Send
            + Sync,
    >;

    type CancelDeferred = Arc<dyn Fn() -> Result<(), AuthError> + Send + Sync>;

    /// `models` with `streamSimple` or `cancelDeferred` replaced.
    struct OverridingModels {
        inner: Arc<dyn MutableModels>,
        stream_simple: Option<StreamSimple>,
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
        fn get_model_of_type(
            &self,
            r#type: ModelType,
            provider: &str,
            id: &str,
        ) -> Option<AnyModel> {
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
            match &self.stream_simple {
                Some(stream_simple) => stream_simple(model, context, options),
                None => self.inner.stream_simple(model, context, options),
            }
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
            self.inner.fetch_deferred(model, handle, options).await
        }
        async fn cancel_deferred(
            &self,
            model: &Model,
            handle: &DeferredHandle,
            options: Option<ModelsDeferredCancelOptions>,
        ) -> Result<(), AuthError> {
            match &self.cancel_deferred {
                Some(cancel_deferred) => cancel_deferred(),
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
    pub(crate) fn with_models(base: &ChatSetup, models: Arc<dyn MutableModels>) -> ChatSetup {
        ChatSetup {
            faux: base.faux.clone(),
            models,
            registry: base.registry.clone(),
            reports: base.reports.clone(),
            infos: base.infos.clone(),
            settings: base.settings.clone(),
            now: base.now.clone(),
            identity: base.identity.clone(),
        }
    }

    /// `models` with `streamSimple` replaced.
    pub(crate) fn with_stream(
        models: &Arc<dyn MutableModels>,
        stream_simple: StreamSimple,
    ) -> Arc<dyn MutableModels> {
        Arc::new(OverridingModels {
            inner: models.clone(),
            stream_simple: Some(stream_simple),
            cancel_deferred: None,
        })
    }

    /// A stream that yields a start event with `start`, waits 300 ms, and ends with `final_message`.
    fn short_stream(
        start: AssistantMessage,
        final_message: AssistantMessage,
    ) -> AssistantMessageEventStream {
        let stream = AssistantMessageEventStream::new();
        let pushing = stream.clone();
        tokio::spawn(async move {
            pushing.push(AssistantMessageEvent::Start { partial: start });
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            pushing.end(Some(final_message));
        });
        stream
    }

    /// A stream that commits one partial and then ends with a final message that is not strict JSON, so the
    /// classification commit throws and the scheduler faults the task.
    pub(crate) fn invalid_final_stream() -> StreamSimple {
        Arc::new(|_, _, _| {
            let mut final_message = answer("final");
            final_message.usage.cost.total = f64::NAN;
            short_stream(pending("partial"), final_message)
        })
    }

    #[tokio::test]
    async fn answers_an_input_and_settles_its_submission() {
        let setup = setup();
        add_section(
            &setup.registry,
            "preamble",
            text("You are helpful."),
            untagged(),
            None,
        );
        setup.faux.set_responses(vec![answer("Hello there").into()]);
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        let settled = submit(root.as_ref(), "hi").await;
        let answer_id = answer_of(&settled);

        let answer = assistant_entry(root.as_ref(), answer_id).await;
        assert_eq!(
            text_of(first_model(answer.as_ref())),
            Some("Hello there".to_owned())
        );
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["pi.user", "pi.system", "pi.assistant"]
        );
        assert_eq!(json_of(&entries[0].id), settled["entry"]);
        let system = json_of(entries[1].model.as_ref().unwrap());
        assert!(system[0]["timestamp"].is_number());
        assert_eq!(
            system,
            json!([{
                "role": "system",
                "content": "",
                "sections": { "preamble": "You are helpful." },
                "timestamp": system[0]["timestamp"],
            }])
        );
        assert_eq!(live(harness.as_ref(), root.id()).await, Some(json!({})));
        let task = tasks(harness.as_ref(), root.id()).await.remove(0);
        assert_eq!(task.kind, "pi.generation");
        // Entries written by the generation are attributed to it; the admitted user entry is not task work.
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.by_task_id)
                .collect::<Vec<_>>(),
            [None, Some(task.id), Some(task.id)]
        );
        assert_eq!(
            json_of(&task)["state"],
            json!({
                "status": "terminal",
                "outcome": { "status": "completed", "result": { "entryId": answer_id } },
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stores_partials_as_deltas_and_a_complete_base_once_nothing_is_in_flight() {
        let setup = slow_setup(200.0);
        setup
            .faux
            .set_responses(vec![answer(&"w".repeat(200)).into()]);
        // Store deferred partials well within the stream, so some reach Storage before the answer.
        setup.settings.lock().progress = Some(PartialProgressPolicy {
            persist_within_ms: Some(100.0),
            ..Default::default()
        });
        let storage = Arc::new(ControlledStorage::new());
        let opened = open_chat(storage.clone(), &setup, OpenChatOptions::default())
            .await
            .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let record = pi_durable::types::Storage::find_document(
            &*storage,
            &pi_durable::types::DocumentAddress {
                kind: "pi.live".to_owned(),
                scope: pi_durable::types::DocumentScope::Conversation {
                    conversation_id: root.id(),
                },
                key: None,
            },
            pi_durable::types::DocumentPoint::Current,
            &context(),
        )
        .await
        .unwrap()
        .expect("a live document");
        harness.resume().unwrap();
        submit(root.as_ref(), "hi").await;
        let contents: Vec<String> = storage
            .commits
            .lock()
            .iter()
            .flat_map(|writes| {
                writes
                    .iter()
                    .filter_map(|write| match write {
                        StorageWrite::DocumentChange { id, content, .. } if *id == record.id => {
                            Some(json_of(content)["kind"].as_str().unwrap().to_owned())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        // Streaming writes deltas; the commit that settles the answer clears generation and writes a base.
        assert!(contents.iter().any(|kind| kind == "delta"), "{contents:?}");
        assert_eq!(contents.last().map(String::as_str), Some("base"));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn still_ends_a_run_whose_input_something_else_already_settled() {
        let setup = setup();
        let busy = unanswered();
        setup.faux.set_responses(vec![busy.step]);
        let (harness, root) = open(&setup).await;
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        busy.reached.clone().await.unwrap();
        let id = submission.id();
        commit(root.as_ref(), move |tx| {
            async move {
                tx.settle_submission(
                    id,
                    SubmissionSettlement::Unanswered {
                        reason: "withdrawn".to_owned(),
                        detail: None,
                    },
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let task_id = run_task(&harness, root.id()).await;
        harness.abort_task(task_id, &context()).await.unwrap();
        assert_eq!(
            json_of(&harness.wait_for_task(task_id, &context()).await.unwrap())["state"]["outcome"],
            json!({ "status": "aborted" })
        );
        // The earlier settlement stays; the run's own settlement leaves it unchanged.
        assert_match_object(
            &json_of(&submission.status(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "withdrawn" }),
        );
        // A run ends without an answer even when its inputs were settled already.
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        assert!(current["runFailure"]["first"].is_number());
        assert_eq!(
            current,
            json!({
                "runFailure": {
                    "taskId": task_id,
                    "inputs": [submission.id()],
                    "reason": "aborted",
                    "first": current["runFailure"]["first"],
                },
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_with_no_model_when_no_model_is_configured_or_the_model_is_unknown() {
        let setup = setup();
        let (harness, root) = open(&setup).await;
        let plain = harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        harness.resume().unwrap();
        let unset = submit(plain.as_ref(), "hi").await;
        assert_match_object(
            &unset,
            &json!({ "status": "unanswered", "reason": "no_model" }),
        );

        root.configure(
            AgentChange {
                model: Some(Some(ModelRef::new("faux", "missing"))),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        let unknown = submit(root.as_ref(), "hi").await;
        assert_match_object(
            &unknown,
            &json!({ "status": "unanswered", "reason": "no_model" }),
        );
        assert!(unknown["entry"].is_number());
        assert_eq!(kinds(root.as_ref()).await, ["pi.user"]);
        let tasks = tasks(harness.as_ref(), root.id()).await;
        assert_eq!(
            json_of(&tasks[0])["state"],
            json!({
                "status": "terminal",
                "outcome": {
                    "status": "failed",
                    "error": { "message": "Model faux/missing is not available", "detail": { "reason": "no_model" } },
                },
            })
        );
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        assert!(current["runFailure"]["inputs"][0].is_number());
        assert!(current["runFailure"]["first"].is_number());
        assert_eq!(
            current,
            json!({
                "runFailure": {
                    "taskId": tasks[0].id,
                    "inputs": [current["runFailure"]["inputs"][0]],
                    "reason": "no_model",
                    "detail": "Model faux/missing is not available",
                    "first": current["runFailure"]["first"],
                },
            })
        );
        assert_match_object(
            &live(harness.as_ref(), plain.id()).await.unwrap()["runFailure"],
            &json!({ "reason": "no_model", "detail": "No model is configured" }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn retries_a_retryable_error_after_a_durable_backoff_and_then_answers() {
        let setup = setup();
        add_section(&setup.registry, "preamble", text("p"), untagged(), None);
        setup
            .faux
            .set_responses(vec![error_503().into(), answer("recovered").into()]);
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(3.0),
            base_delay_ms: Some(1.0),
            max_agent_delay_ms: None,
        });
        let (harness, root) = open(&setup).await;
        let values = live_publications(harness.as_ref());
        harness.resume().unwrap();
        let settled = submit(root.as_ref(), "hi").await;
        assert_eq!(settled["status"], "done");
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["pi.user", "pi.system", "pi.assistant", "pi.assistant"]
        );
        let Some(Message::Assistant(failed)) = first_model(Some(&entries[2])) else {
            panic!("expected an assistant message");
        };
        assert_eq!(failed.stop_reason, StopReason::Error);
        assert!(some_value(
            &values,
            |value| value["generation"]["retry"]["error"] == "503 Service Unavailable"
        ));
        assert!(some_value(&values, |value| value["generation"]["attempt"] == 2));
        assert_eq!(live(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_with_model_error_once_retries_are_exhausted() {
        let setup = setup();
        setup.faux.set_responses(vec![
            error_503().into(),
            error_503().into(),
            answer("never").into(),
        ]);
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(1.0),
            base_delay_ms: Some(1.0),
            max_agent_delay_ms: None,
        });
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        let settled = submit(root.as_ref(), "hi").await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "model_error", "detail": "503 Service Unavailable" }),
        );
        assert_eq!(
            kinds(root.as_ref()).await,
            ["pi.user", "pi.assistant", "pi.assistant"]
        );
        assert_eq!(setup.faux.get_pending_response_count(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_a_retryable_error_without_retrying_when_the_retry_policy_is_disabled() {
        let setup = setup();
        setup
            .faux
            .set_responses(vec![error_503().into(), answer("never").into()]);
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(false),
            ..Default::default()
        });
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        let settled = submit(root.as_ref(), "hi").await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );
        assert_eq!(setup.faux.state.lock().call_count, 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_section_wrapper_failures_while_preparing() {
        let setup = setup();
        add_section(&setup.registry, "cwd", text("/repo"), None, None);
        let mut broken = Extension::new("broken");
        broken.wraps = Some(vec![wrap_section(
            "cwd",
            |_: PromptSection<ToolRegistration>| Err(plain_error("wrapper failed")),
        )]);
        setup
            .registry
            .install(Arc::new(define_extension(broken)))
            .unwrap();
        setup.faux.set_responses(vec![answer("ok").into()]);
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        assert_eq!(submit(root.as_ref(), "hi").await["status"], "done");
        assert!(
            setup
                .reports
                .lock()
                .iter()
                .any(|error| message(error) == "wrapper failed")
        );
        // The failed section is absent, so nothing was rendered.
        assert_eq!(kinds(root.as_ref()).await, ["pi.user", "pi.assistant"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_a_non_retryable_error_without_retrying() {
        let setup = setup();
        setup.faux.set_responses(vec![
            faux_assistant_message(
                Vec::<AssistantContent>::new(),
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::Error),
                    error_message: Some("Invalid request".to_owned()),
                    ..Default::default()
                },
            )
            .into(),
            answer("never").into(),
        ]);
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        let settled = submit(root.as_ref(), "hi").await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "model_error", "detail": "Invalid request" }),
        );
        let tasks = tasks(harness.as_ref(), root.id()).await;
        assert_match_object(
            &json_of(&tasks[0])["state"],
            &json!({
                "outcome": {
                    "status": "failed",
                    "error": { "message": "Invalid request", "detail": { "reason": "model_error" } },
                },
            }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn polls_a_deferred_response_until_it_is_ready() {
        let setup = deferred_setup(1.0, 1.0);
        setup
            .faux
            .set_responses(vec![answer("deferred answer").into()]);
        setup.settings.lock().stream = stream(json!({ "deferred": true }));
        let (harness, root) = open(&setup).await;
        let values = live_publications(harness.as_ref());
        harness.resume().unwrap();
        let settled = submit(root.as_ref(), "hi").await;
        let answer_id = answer_of(&settled);
        assert_eq!(setup.faux.state.lock().deferred_fetch_count, 2);
        let poll_times: Vec<f64> = values
            .lock()
            .iter()
            .filter_map(|value| value["generation"]["deferred"]["pollAt"].as_f64())
            .collect();
        assert_eq!(poll_times.len(), 2);
        assert!(poll_times[1] > poll_times[0]);
        let answer = assistant_entry(root.as_ref(), answer_id).await;
        assert_eq!(
            text_of(first_model(answer.as_ref())),
            Some("deferred answer".to_owned())
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn converts_the_committed_partial_when_aborted_during_streaming() {
        let setup = slow_setup(20.0);
        setup
            .faux
            .set_responses(vec![answer(&"x".repeat(400)).into()]);
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        let task_id = run_task(&harness, root.id()).await;
        {
            let harness = harness.clone();
            let id = root.id();
            wait_for(
                move || -> BoxFuture<'static, bool> {
                    let harness = harness.clone();
                    async move {
                        live(harness.as_ref(), id).await.is_some_and(|live| {
                            message_text(&live["generation"]["message"]).is_some()
                        })
                    }
                    .boxed()
                },
                None,
            )
            .await;
        }
        let partial =
            live(harness.as_ref(), root.id()).await.unwrap()["generation"]["message"].clone();
        assert_eq!(
            harness.abort_task(task_id, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_match_object(
            &json_of(&submission.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["pi.user", "pi.assistant"]
        );
        let converted = first_model(Some(&entries[1])).unwrap();
        let Message::Assistant(assistant) = converted else {
            panic!("expected an assistant message");
        };
        assert_eq!(assistant.stop_reason, StopReason::Aborted);
        assert!(
            text_of(Some(converted))
                .unwrap()
                .starts_with(&message_text(&partial).unwrap())
        );
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        assert!(current["runFailure"]["first"].is_number());
        assert_eq!(
            current,
            json!({
                "runFailure": {
                    "taskId": task_id,
                    "inputs": [submission.id()],
                    "reason": "aborted",
                    "first": current["runFailure"]["first"],
                },
            })
        );
        assert_eq!(
            json_of(&harness.wait_for_task(task_id, &context()).await.unwrap())["state"]["outcome"],
            json!({ "status": "aborted" })
        );
        harness.close(&context()).await.unwrap();
    }

    async fn wait_deferred(harness: &Arc<dyn Harness>, id: ConversationId) {
        let harness = harness.clone();
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let harness = harness.clone();
                async move {
                    live(harness.as_ref(), id)
                        .await
                        .is_some_and(|live| live["generation"].get("deferred").is_some())
                }
                .boxed()
            },
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn cancels_a_deferred_response_when_aborted_during_polling() {
        let setup = deferred_setup(100.0, 60_000.0);
        setup.faux.set_responses(vec![answer("never").into()]);
        setup.settings.lock().stream = stream(json!({ "deferred": true }));
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        let task_id = run_task(&harness, root.id()).await;
        wait_deferred(&harness, root.id()).await;
        harness.abort_task(task_id, &context()).await.unwrap();
        assert_match_object(
            &json_of(&submission.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert_eq!(setup.faux.state.lock().cancelled_deferred.len(), 1);
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        assert_eq!(
            current,
            json!({
                "runFailure": {
                    "taskId": task_id,
                    "inputs": [submission.id()],
                    "reason": "aborted",
                    "first": current["runFailure"]["first"],
                },
            })
        );
        assert!(current["runFailure"]["first"].is_number());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_failed_deferred_cancellation_and_still_ends_the_run_aborted() {
        let base = deferred_setup(100.0, 60_000.0);
        base.faux.set_responses(vec![answer("never").into()]);
        let models: Arc<dyn MutableModels> = Arc::new(OverridingModels {
            inner: base.models.clone(),
            stream_simple: None,
            cancel_deferred: Some(Arc::new(|| Err(auth_error("cancel failed")))),
        });
        let setup = with_models(&base, models);
        setup.settings.lock().stream = stream(json!({ "deferred": true }));
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        let task_id = run_task(&harness, root.id()).await;
        wait_deferred(&harness, root.id()).await;
        harness.abort_task(task_id, &context()).await.unwrap();
        assert_match_object(
            &json_of(&submission.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert!(
            setup
                .reports
                .lock()
                .iter()
                .any(|error| message(error) == "cancel failed"),
            "{:?}",
            setup.reports.lock().iter().map(message).collect::<Vec<_>>()
        );
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        assert_eq!(
            current,
            json!({
                "runFailure": {
                    "taskId": task_id,
                    "inputs": [submission.id()],
                    "reason": "aborted",
                    "first": current["runFailure"]["first"],
                },
            })
        );
        assert!(current["runFailure"]["first"].is_number());
        harness.close(&context()).await.unwrap();
    }

    /// A faux step that records the request's options, then answers `text`.
    fn recording(
        seen: &Arc<Mutex<Vec<Option<SimpleStreamOptions>>>>,
        text: &'static str,
    ) -> FauxResponseStep {
        let seen = seen.clone();
        FauxResponseStep::factory(move |_request, options, _state, _model| {
            seen.lock().push(options.cloned());
            Ok(answer(text))
        })
    }

    #[tokio::test]
    async fn forwards_stream_options_and_the_thinking_level() {
        let setup = setup();
        let seen: Arc<Mutex<Vec<Option<SimpleStreamOptions>>>> = Arc::default();
        setup
            .faux
            .set_responses(vec![recording(&seen, "a"), recording(&seen, "b")]);
        setup.settings.lock().stream = stream(json!({
            "timeoutMs": 1234,
            "headers": { "x-test": "1" },
            "websocketConnectTimeoutMs": 5678,
            "thinkingBudgets": { "minimal": 128, "low": 512, "medium": 2048, "high": 8192 },
        }));
        let (harness, root) = open(&setup).await;
        root.configure(
            AgentChange {
                thinking_level: Some(Some(ModelThinkingLevel::High)),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        harness.resume().unwrap();
        submit(root.as_ref(), "one").await;
        // Both are read at the next preparation: the thinking level from pi.agent, the stream options live from
        // settings.
        root.configure(
            AgentChange {
                thinking_level: Some(None),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        setup.settings.lock().stream = stream(json!({ "timeoutMs": 99 }));
        submit(root.as_ref(), "two").await;
        let session_id = harness
            .snapshot(
                &PROVIDER_DOC.erased(),
                DocArgs::owned(root.id()),
                &context(),
            )
            .await
            .unwrap()
            .unwrap()
            .to_value()["sessionId"]
            .as_str()
            .unwrap()
            .to_owned();
        let seen = seen.lock().clone();
        let first = seen[0].as_ref().unwrap();
        assert_eq!(first.base.base.timeout_ms, Some(1234.0));
        assert_eq!(
            first.base.base.headers,
            Some(IndexMap::from([(
                "x-test".to_owned(),
                Some("1".to_owned())
            )]))
        );
        assert_eq!(json_of(&first.reasoning), json!("high"));
        assert_eq!(first.base.session_id.as_deref(), Some(session_id.as_str()));
        assert_eq!(first.base.websocket_connect_timeout_ms, Some(5678.0));
        assert_eq!(
            json_of(&first.thinking_budgets),
            json!({ "minimal": 128, "low": 512, "medium": 2048, "high": 8192 })
        );
        assert!(first.base.base.signal.is_some());
        let second = seen[1].as_ref().unwrap();
        assert!(second.reasoning.is_none());
        assert_eq!(second.base.base.timeout_ms, Some(99.0));
        assert_eq!(second.base.session_id.as_deref(), Some(session_id.as_str()));
        assert!(second.base.base.headers.is_none());
        assert!(second.base.websocket_connect_timeout_ms.is_none());
        assert!(second.thinking_budgets.is_none());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_the_requested_thinking_level_on_answers_streamed_and_polled() {
        let setup = deferred_setup(1.0, 1.0);
        setup
            .faux
            .set_responses(vec![answer("streamed").into(), answer("polled").into()]);
        let (harness, root) = open(&setup).await;
        harness.resume().unwrap();
        let answer_to = |content: &'static str| {
            let root = root.clone();
            async move {
                let settled = submit(root.as_ref(), content).await;
                let entry = assistant_entry(root.as_ref(), answer_of(&settled)).await;
                json_of(first_model(entry.as_ref()).unwrap())
            }
        };
        root.configure(
            AgentChange {
                thinking_level: Some(Some(ModelThinkingLevel::High)),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        assert_match_object(&answer_to("one").await, &json!({ "thinkingLevel": "high" }));
        setup.settings.lock().stream = stream(json!({ "deferred": true }));
        assert_match_object(&answer_to("two").await, &json!({ "thinkingLevel": "high" }));
        assert_eq!(setup.faux.state.lock().deferred_fetch_count, 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn attributes_model_requests_to_pi_by_default_and_merges_the_harness_identity_over_it() {
        let seen: Arc<Mutex<Vec<Option<ClientIdentity>>>> = Arc::default();
        let acme = ClientAttribution {
            name: "acme".to_owned(),
            url: "https://acme.example".to_owned(),
            categories: None,
        };
        for identity in [
            None,
            Some(ClientIdentity {
                user_agent: Some(UserAgentMode::Short),
                attribution: Some(Some(acme.clone())),
                version: None,
            }),
        ] {
            let mut setup = setup();
            setup.identity = identity;
            let capture = seen.clone();
            setup
                .faux
                .set_responses(vec![FauxResponseStep::factory(move |_, options, _, _| {
                    capture
                        .lock()
                        .push(options.and_then(|options| options.base.base.identity.clone()));
                    Ok(answer("ok"))
                })]);
            let (harness, root) = open(&setup).await;
            harness.resume().unwrap();
            submit(root.as_ref(), "hi").await;
            harness.close(&context()).await.unwrap();
        }
        assert_eq!(
            json_of(&*seen.lock()),
            json!([
                { "attribution": json_of(&*PI_ATTRIBUTION) },
                { "attribution": json_of(&acme), "userAgent": "short" },
            ])
        );
    }

    /// The text of the last user message of `messages`.
    fn last_user_text(messages: &[Message]) -> String {
        messages
            .iter()
            .rev()
            .find_map(|candidate| match candidate {
                Message::User(user) => Some(match &user.content {
                    pi_ai::types::UserMessageContent::Text(text) => text.clone(),
                    pi_ai::types::UserMessageContent::Blocks(_) => String::new(),
                }),
                _ => None,
            })
            .unwrap_or_default()
    }

    async fn provider_session_id(harness: &dyn Harness, id: ConversationId) -> Option<String> {
        harness
            .snapshot(&PROVIDER_DOC.erased(), DocArgs::owned(id), &context())
            .await
            .unwrap()
            .map(|value| value.to_value()["sessionId"].as_str().unwrap().to_owned())
    }

    // Regression coverage for #10424.
    #[tokio::test]
    async fn keeps_provider_session_ids_request_local_across_concurrent_conversations() {
        let setup = setup();
        let seen: Arc<Mutex<HashMap<String, Vec<String>>>> = Arc::default();
        let capture = {
            let seen = seen.clone();
            FauxResponseStep::factory(move |request, options, _, _| {
                let text = last_user_text(&request.messages);
                seen.lock().entry(text.clone()).or_default().push(
                    options
                        .and_then(|options| options.base.session_id.clone())
                        .unwrap_or_default(),
                );
                Ok(answer(&format!("answer:{text}")))
            })
        };
        setup.faux.set_responses(vec![
            capture.clone(),
            capture.clone(),
            capture.clone(),
            capture,
        ]);
        let (harness, root) = open(&setup).await;
        let child = harness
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
        harness.resume().unwrap();
        let conversations = [root.clone(), child.clone()];
        futures::future::join_all(
            conversations
                .iter()
                .enumerate()
                .map(|(index, conversation)| {
                    let content = format!("first-{index}");
                    async move {
                        submit(conversation.as_ref(), &content).await;
                    }
                }),
        )
        .await;
        futures::future::join_all(
            conversations
                .iter()
                .enumerate()
                .map(|(index, conversation)| {
                    let content = format!("second-{index}");
                    async move {
                        submit(conversation.as_ref(), &content).await;
                    }
                }),
        )
        .await;
        let root_id = provider_session_id(harness.as_ref(), root.id())
            .await
            .unwrap();
        let child_id = provider_session_id(harness.as_ref(), child.id())
            .await
            .unwrap();
        assert_ne!(root_id, child_id);
        let seen = seen.lock().clone();
        assert_eq!(seen["first-0"], std::slice::from_ref(&root_id));
        assert_eq!(seen["second-0"], [root_id]);
        assert_eq!(seen["first-1"], std::slice::from_ref(&child_id));
        assert_eq!(seen["second-1"], [child_id]);
        harness.close(&context()).await.unwrap();
    }

    // Regression coverage for #10424.
    #[tokio::test]
    async fn creates_and_persists_provider_state_before_a_legacy_conversation_s_request() {
        let setup = setup();
        let sent: Arc<Mutex<Option<String>>> = Arc::default();
        {
            let sent = sent.clone();
            setup
                .faux
                .set_responses(vec![FauxResponseStep::factory(move |_, options, _, _| {
                    *sent.lock() = options.and_then(|options| options.base.session_id.clone());
                    Ok(answer("ok"))
                })]);
        }
        let (harness, root) = open(&setup).await;
        let id = root.id();
        commit(root.as_ref(), move |tx| {
            async move {
                tx.retire_doc(&PROVIDER_DOC.erased(), DocArgs::owned(id))
                    .await
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(provider_session_id(harness.as_ref(), root.id()).await, None);
        harness.resume().unwrap();
        submit(root.as_ref(), "legacy").await;
        let stored = provider_session_id(harness.as_ref(), root.id()).await;
        let pattern = regex::Regex::new(
            "^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
        )
        .unwrap();
        assert!(pattern.is_match(stored.as_deref().unwrap()));
        assert_eq!(*sent.lock(), stored);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_settings_through_getters_at_every_decision() {
        let setup = setup();
        let timeout_ms = Arc::new(Mutex::new(111.0));
        let seen: Arc<Mutex<Vec<Option<f64>>>> = Arc::default();
        {
            let (first_seen, timeout) = (seen.clone(), timeout_ms.clone());
            let second_seen = seen.clone();
            setup.faux.set_responses(vec![
                FauxResponseStep::factory(move |_, options, _, _| {
                    first_seen
                        .lock()
                        .push(options.and_then(|options| options.base.base.timeout_ms));
                    // The user changes the setting while the first attempt runs.
                    *timeout.lock() = 222.0;
                    Ok(error_503())
                }),
                FauxResponseStep::factory(move |_, options, _, _| {
                    second_seen
                        .lock()
                        .push(options.and_then(|options| options.base.base.timeout_ms));
                    Ok(answer("ok"))
                }),
            ]);
        }
        let settings = {
            let timeout_ms = timeout_ms.clone();
            HarnessSettingsSource::Current(Arc::new(move || {
                Some(HarnessSettings {
                    stream: Some(ConversationStreamOptions {
                        timeout_ms: Some(*timeout_ms.lock()),
                        ..Default::default()
                    }),
                    retry: Some(PartialRetryPolicy {
                        base_delay_ms: Some(1.0),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            }))
        };
        let harness = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(setup.models.clone()),
                identity: None,
                registry: setup.registry.clone(),
                settings: Some(settings),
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
                    agent: Some(AgentChange {
                        model: Some(Some(faux_model())),
                        ..Default::default()
                    }),
                    init: None,
                }),
            )
            .await
            .unwrap();
        harness.resume().unwrap();
        assert_eq!(submit(root.as_ref(), "hi").await["status"], "done");
        // The retry prepares again, so it resolves the settings again and sends the new timeout.
        assert_eq!(*seen.lock(), [Some(111.0), Some(222.0)]);
        harness.close(&context()).await.unwrap();
    }

    // patched: resolves settings over the built-in defaults: 05-context-retention: the resolved settings gain contextRetentionBytes, Infinity by default
    #[test]
    fn resolves_settings_over_the_built_in_defaults() {
        let settings = resolve_settings(None);
        assert_eq!(json_of(&settings.stream), json!({}));
        assert_eq!(
            json_of(&settings.retry),
            json!({ "enabled": true, "maxRetries": 3, "baseDelayMs": 2000, "maxAgentDelayMs": 60000 })
        );
        assert_eq!(
            (
                settings.compaction.enabled,
                settings.compaction.reserve_tokens,
                settings.compaction.keep_recent_tokens,
                settings.compaction.background_tokens,
                settings.compaction.model_overrides.is_none(),
            ),
            (true, 16384.0, 20000.0, 32768.0, true)
        );
        assert_eq!(
            (
                settings.progress.partial_interval_ms,
                settings.progress.output_interval_ms,
                settings.progress.persist_within_ms,
            ),
            (100.0, 100.0, 1000.0)
        );
        assert_eq!(json_of(&settings.tool_execution), json!("parallel"));
        assert_eq!(json_of(&settings.steering_mode), json!("one-at-a-time"));
        assert_eq!(json_of(&settings.follow_up_mode), json!("one-at-a-time"));
        assert_eq!(settings.context_retention_ms, 600_000.0);
        // With change 5 of the app's patch (05-context-retention): no byte limit by default.
        assert_eq!(settings.context_retention_bytes, f64::INFINITY);
        // `documentRetentionMs: expect.any(Number)`.
        let _: f64 = settings.document_retention_ms;
        assert_eq!(json_of(&settings.after_failed_run), json!("keep"));
        assert_eq!(settings.restart_limit, 5.0);
        assert!(settings.extensions.is_none());

        let restart = |restart_limit: f64| {
            resolve_settings(Some(&HarnessSettings {
                restart_limit: Some(restart_limit),
                ..Default::default()
            }))
            .restart_limit
        };
        assert_eq!(restart(0.0), 5.0);
        assert_eq!(restart(f64::INFINITY), f64::INFINITY);
        let merged = resolve_settings(Some(&HarnessSettings {
            retry: Some(PartialRetryPolicy {
                enabled: Some(false),
                ..Default::default()
            }),
            compaction: Some(serde_json::from_value(json!({ "backgroundTokens": 0 })).unwrap()),
            ..Default::default()
        }));
        assert_match_object(
            &json_of(&merged.retry),
            &json!({ "enabled": false, "maxRetries": 3, "baseDelayMs": 2000 }),
        );
        assert!(merged.compaction.enabled);
        assert_eq!(merged.compaction.background_tokens, 0.0);
        let progress = |progress: PartialProgressPolicy| {
            resolve_settings(Some(&HarnessSettings {
                progress: Some(progress),
                ..Default::default()
            }))
            .progress
        };
        let output = progress(PartialProgressPolicy {
            output_interval_ms: Some(500.0),
            ..Default::default()
        });
        assert_eq!(
            (
                output.partial_interval_ms,
                output.output_interval_ms,
                output.persist_within_ms
            ),
            (100.0, 500.0, 1000.0)
        );
        // Not a number of milliseconds, 0 or more: the default.
        assert_eq!(
            progress(PartialProgressPolicy {
                persist_within_ms: Some(-1.0),
                ..Default::default()
            })
            .persist_within_ms,
            1000.0
        );
        assert_eq!(
            progress(PartialProgressPolicy {
                persist_within_ms: Some(0.0),
                ..Default::default()
            })
            .persist_within_ms,
            0.0
        );
    }

    #[tokio::test]
    async fn commits_partials_no_more_often_than_progress_partialintervalms() {
        async fn published_partial(settings: HarnessSettings) -> bool {
            let base = setup();
            *base.settings.lock() = settings;
            let models = with_stream(
                &base.models,
                Arc::new(|_, _, _| short_stream(pending("partial"), answer("final"))),
            );
            let setup = with_models(&base, models);
            let (harness, root) = open(&setup).await;
            let values = live_publications(harness.as_ref());
            harness.resume().unwrap();
            let submission = root.submit(input("hi"), &context()).await.unwrap();
            assert_match_object(
                &json_of(&submission.wait(&context()).await.unwrap()),
                &json!({ "status": "done" }),
            );
            harness.close(&context()).await.unwrap();
            some_value(&values, |value| {
                message_text(&value["generation"]["message"]).as_deref() == Some("partial")
            })
        }
        assert!(published_partial(HarnessSettings::default()).await);
        assert!(
            !published_partial(HarnessSettings {
                progress: Some(PartialProgressPolicy {
                    partial_interval_ms: Some(5000.0),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
        );
    }

    static AGENT: LazyLock<AnyDocToken> = LazyLock::new(|| {
        define_doc(DocDefinition::<JsonObject> {
            common: CommonDocDefinition {
                kind: "test.agent".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(false)),
            },
            semantics: DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Current,
            },
            initial: Arc::new(|| Ok(Json::from(json!({ "cwd": "/", "kind": "main" })))),
            _value: std::marker::PhantomData,
        })
        .unwrap()
        .erased()
    });

    /// A section that renders a field of the conversation's `test.agent` document.
    fn agent_field(
        render: impl Fn(Option<JsonValue>) -> Option<String> + Send + Sync + 'static,
    ) -> RenderSection<ToolRegistration> {
        let render = Arc::new(render);
        Arc::new(move |input, ctx| {
            let render = render.clone();
            async move {
                let agent = input
                    .read
                    .snapshot(&AGENT, DocArgs::owned(input.conversation_id), &ctx)
                    .await?;
                Ok(render(agent.map(|agent| agent.to_value())))
            }
            .boxed()
        })
    }

    #[tokio::test]
    async fn renders_sections_that_read_conversation_documents_through_input_read() {
        let setup = setup();
        add_section(
            &setup.registry,
            "cwd",
            agent_field(|agent| agent?["cwd"].as_str().map(str::to_owned)),
            None,
            None,
        );
        add_section(
            &setup.registry,
            "agents",
            agent_field(|agent| {
                if agent.is_some_and(|agent| agent["kind"] == "sub") {
                    None
                } else {
                    Some("Read AGENTS.md".to_owned())
                }
            }),
            None,
            None,
        );
        setup
            .faux
            .set_responses(vec![answer("a").into(), answer("b").into()]);
        let (harness, root) = open(&setup).await;
        let id = root.id();
        commit(root.as_ref(), move |tx| {
            async move {
                let draft = tx.doc(&AGENT, DocArgs::owned(id), None).await?;
                draft
                    .set("cwd", Json::from(json!("/repo")))
                    .map_err(AbortReason::error)
            }
            .boxed()
        })
        .await
        .unwrap();
        let sub = harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: Some(AgentChange {
                        model: Some(Some(faux_model())),
                        ..Default::default()
                    }),
                    init: Some(Arc::new(|tx, id| {
                        async move {
                            let agent = tx.doc(&AGENT, DocArgs::owned(id), None).await?;
                            agent
                                .set("kind", Json::from(json!("sub")))
                                .map_err(AbortReason::error)?;
                            agent
                                .set("cwd", Json::from(json!("/sub")))
                                .map_err(AbortReason::error)
                        }
                        .boxed()
                    })),
                },
                &context(),
            )
            .await
            .unwrap();
        harness.resume().unwrap();
        submit(root.as_ref(), "one").await;
        submit(sub.as_ref(), "two").await;
        async fn sections(conversation: &dyn Conversation) -> Option<JsonValue> {
            all_entries(conversation, None)
                .await
                .unwrap()
                .iter()
                .find(|entry| entry.kind == "pi.system")
                .and_then(|entry| first_model(Some(entry)).map(json_of))
        }
        assert_match_object(
            &sections(root.as_ref()).await.unwrap(),
            &json!({
                "sections": { "cwd": "<cwd>\n/repo\n</cwd>", "agents": "<agents>\nRead AGENTS.md\n</agents>" },
            }),
        );
        let sub_sections = sections(sub.as_ref()).await.unwrap();
        assert!(sub_sections["timestamp"].is_number());
        assert_eq!(
            sub_sections,
            json!({
                "role": "system",
                "content": "",
                "sections": { "cwd": "<cwd>\n/sub\n</cwd>" },
                "timestamp": sub_sections["timestamp"],
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn commits_no_partial_for_a_response_that_turns_deferred_after_an_empty_start_event() {
        let base = setup();
        let handle: DeferredHandle = serde_json::from_value(json!({
            "provider": "faux", "modelId": "faux-1", "api": "faux", "id": "handle-1", "pollAfterMs": 60_000,
        }))
        .unwrap();
        let models = with_stream(
            &base.models,
            Arc::new(move |_, _, _| {
                // Longer than the partial throttle: an empty partial would be committed here.
                short_stream(
                    faux_assistant_message(
                        Vec::<AssistantContent>::new(),
                        FauxAssistantMessageOptions {
                            stop_reason: Some(StopReason::Pending),
                            ..Default::default()
                        },
                    ),
                    faux_assistant_message(
                        Vec::<AssistantContent>::new(),
                        FauxAssistantMessageOptions {
                            stop_reason: Some(StopReason::Deferred),
                            deferred: Some(handle.clone()),
                            ..Default::default()
                        },
                    ),
                )
            }),
        );
        let setup = with_models(&base, models);
        let (harness, root) = open(&setup).await;
        let values = live_publications(harness.as_ref());
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        wait_deferred(&harness, root.id()).await;
        assert!(!some_value(&values, |value| value["generation"]
            .get("message")
            .is_some()));
        let task_id = run_task(&harness, root.id()).await;
        harness.abort_task(task_id, &context()).await.unwrap();
        assert_match_object(
            &json_of(&submission.wait(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert_eq!(kinds(root.as_ref()).await, ["pi.user"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn faults_a_run_task_settling_its_inputs_and_converting_the_committed_partial() {
        let base = setup();
        let models = with_stream(&base.models, invalid_final_stream());
        let setup = with_models(&base, models);
        let (harness, root) = open(&setup).await;
        let values = live_publications(harness.as_ref());
        harness.resume().unwrap();
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        let settled = json_of(&submission.wait(&context()).await.unwrap());
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "faulted" }),
        );
        assert!(
            settled["detail"]
                .as_str()
                .unwrap()
                .contains("non-finite number"),
            "{settled}"
        );
        assert!(some_value(&values, |value| {
            message_text(&value["generation"]["message"]).as_deref() == Some("partial")
        }));
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["pi.user", "pi.assistant"]
        );
        let converted = first_model(Some(&entries[1]));
        assert_match_object(
            &json_of(converted.unwrap()),
            &json!({ "role": "assistant", "stopReason": "aborted" }),
        );
        assert_eq!(text_of(converted), Some("partial".to_owned()));
        let current = live(harness.as_ref(), root.id()).await.unwrap();
        assert!(current["runFailure"]["taskId"].is_number());
        assert!(current["runFailure"]["first"].is_number());
        assert!(
            current["runFailure"]["detail"]
                .as_str()
                .unwrap()
                .contains("non-finite number")
        );
        assert_eq!(
            current,
            json!({
                "runFailure": {
                    "taskId": current["runFailure"]["taskId"],
                    "inputs": [submission.id()],
                    "reason": "faulted",
                    "detail": current["runFailure"]["detail"],
                    "first": current["runFailure"]["first"],
                },
            })
        );
        let tasks = tasks(harness.as_ref(), root.id()).await;
        assert_match_object(
            &json_of(&tasks[0])["state"],
            &json!({ "status": "terminal", "outcome": { "status": "faulted" } }),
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
    async fn orphans_a_blocked_run_task_with_full_run_cleanup() {
        let setup = setup();
        let (harness, root) = open(&setup).await;
        let id = root.id();
        // A run whose task was stored by a newer generation definition this process cannot run.
        let (task_id, submission_id) = harness_impl(harness.as_ref())
            .unwrap()
            .session()
            .commit_with(
                change(move |tx| {
                    async move {
                        let mut draft = EntryDraft::new(USER_ENTRY.kind.clone());
                        draft.model = Some(vec![
                            serde_json::from_value(
                                json!({ "role": "user", "content": "hi", "timestamp": 1 }),
                            )
                            .unwrap(),
                        ]);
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
                        Ok((task_id, submission.id))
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
        let busy = root
            .submit(
                serde_json::from_value(
                    json!({ "type": "input", "content": "busy", "whenBusy": "reject" }),
                )
                .unwrap(),
                &context(),
            )
            .await;
        assert_throws(busy.map(|submission| submission.id()), "is busy");
        assert_eq!(
            harness.abort_task(task_id, &context()).await.unwrap(),
            AbortTaskResult::Marked
        );
        assert_eq!(
            json_of(&harness.wait_for_task(task_id, &context()).await.unwrap())["state"]["outcome"],
            json!({ "status": "orphaned", "reason": "task_too_old" })
        );
        let submission = harness
            .submission(submission_id, &context())
            .await
            .unwrap()
            .unwrap();
        assert_match_object(
            &json_of(&submission.status(&context()).await.unwrap()),
            &json!({ "status": "unanswered", "reason": "task_too_old" }),
        );
        assert_eq!(
            live(harness.as_ref(), root.id()).await,
            Some(json!({
                "runFailure": {
                    "taskId": task_id,
                    "inputs": [submission_id],
                    "reason": "orphaned",
                    "detail": "task_too_old",
                },
            }))
        );
        harness.close(&context()).await.unwrap();
    }

    /// A registry snapshot without `pi.generation`.
    struct WithoutGeneration {
        empty: Arc<dyn RegistrySnapshot>,
    }

    impl RegistrySnapshot for WithoutGeneration {
        fn installed(&self) -> Vec<Arc<Extension>> {
            Vec::new()
        }
        fn extension(&self, _name: &str) -> Option<Arc<Extension>> {
            None
        }
        fn tools(&self) -> Vec<ExtensionTool> {
            Vec::new()
        }
        fn sections(&self) -> Vec<ExtensionSection> {
            Vec::new()
        }
        fn tasks(&self) -> Vec<AnyTask> {
            self.empty
                .tasks()
                .into_iter()
                .filter(|task| task.definition.name() != "pi.generation")
                .collect()
        }
        fn task(&self, name: &str) -> Option<AnyTask> {
            if name == "pi.generation" {
                None
            } else {
                self.empty.task(name)
            }
        }
    }

    struct SnapshotReader(Arc<dyn RegistrySnapshot>);

    impl RegistryReader for SnapshotReader {
        fn snapshot(&self) -> Arc<dyn RegistrySnapshot> {
            self.0.clone()
        }

        fn subscribe(&self, _listener: RegistryListener) -> Unsubscribe {
            Arc::new(|| Ok(()))
        }
    }

    #[tokio::test]
    async fn rejects_a_registry_without_the_built_in_tasks() {
        let empty = create_registry::<ToolRegistration>().snapshot();
        let snapshot: Arc<dyn RegistrySnapshot> = Arc::new(WithoutGeneration { empty });
        let result = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(setup().models.clone()),
                identity: None,
                registry: Arc::new(SnapshotReader(snapshot)),
                settings: None,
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
        .await;
        assert_throws(
            result.map(|_| ()),
            "Registry lacks built-in tasks pi.generation",
        );
    }

    /// The app's patch change 4, cache-retention (patches/README.md): a conversation's own `cacheRetention` over the
    /// harness's `stream.cacheRetention`. Not an upstream case; the app's own test of it (`server/test/factory.ts`, commit
    /// ad83a586e "Keep the prompt cache for an hour in chat conversations") runs the whole app.
    mod app_cache_retention {
        use pi_ai::types::CacheRetention;
        use pi_durable::harness::agent::AGENT_DOC;

        use super::*;

        #[tokio::test]
        async fn a_conversation_s_cache_retention_overrides_the_harness_s_and_null_clears_it() {
            let setup = setup();
            let seen: Arc<Mutex<Vec<Option<SimpleStreamOptions>>>> = Arc::default();
            setup.faux.set_responses(vec![
                recording(&seen, "a"),
                recording(&seen, "b"),
                recording(&seen, "c"),
            ]);
            setup.settings.lock().stream =
                stream(json!({ "timeoutMs": 1234, "cacheRetention": "short" }));
            let (harness, root) = open(&setup).await;
            harness.resume().unwrap();
            submit(root.as_ref(), "one").await;
            root.configure(
                AgentChange {
                    cache_retention: Some(Some(CacheRetention::Long)),
                    ..Default::default()
                },
                &context(),
            )
            .await
            .unwrap();
            let stored = harness
                .snapshot(&AGENT_DOC.erased(), DocArgs::owned(root.id()), &context())
                .await
                .unwrap()
                .unwrap()
                .to_value();
            // Set last, so stored after the fields the conversation was opened with.
            assert_eq!(
                stored
                    .as_object()
                    .unwrap()
                    .keys()
                    .next_back()
                    .map(String::as_str),
                Some("cacheRetention")
            );
            assert_eq!(stored["cacheRetention"], "long");
            submit(root.as_ref(), "two").await;
            root.configure(
                AgentChange {
                    cache_retention: Some(None),
                    ..Default::default()
                },
                &context(),
            )
            .await
            .unwrap();
            let stored = harness
                .snapshot(&AGENT_DOC.erased(), DocArgs::owned(root.id()), &context())
                .await
                .unwrap()
                .unwrap()
                .to_value();
            assert!(stored.get("cacheRetention").is_none());
            submit(root.as_ref(), "three").await;
            let seen = seen.lock().clone();
            let retention = |index: usize| seen[index].as_ref().unwrap().base.cache_retention;
            assert_eq!(retention(0), Some(CacheRetention::Short));
            assert_eq!(retention(1), Some(CacheRetention::Long));
            assert_eq!(retention(2), Some(CacheRetention::Short));
            // The other stream options stay the harness's.
            assert_eq!(seen[1].as_ref().unwrap().base.base.timeout_ms, Some(1234.0));
            harness.close(&context()).await.unwrap();
        }
    }

    /// The app's patch change 6, hooks-each (patches/README.md): a `beforeRequest` hook's request carries the model it
    /// goes to and the stream options it is sent with. Not an upstream case; the app reads both in
    /// `server/src/modelImages.ts`, whose tests run the whole app.
    mod app_hooks_each {
        use pi_ai::types::CacheRetention;
        use pi_durable::harness::types::{BeforeRequest, GenerationHooks, RequestMessages};

        use super::*;
        use crate::harness_support::add_hooks;

        #[tokio::test]
        async fn a_before_request_hook_gets_the_request_s_model_and_stream_options() {
            let setup = setup();
            setup.faux.set_responses(vec![answer("a").into()]);
            setup.settings.lock().stream =
                stream(json!({ "timeoutMs": 1234, "cacheRetention": "short" }));
            let seen: Arc<Mutex<Vec<BeforeRequest>>> = Arc::default();
            {
                let seen = seen.clone();
                add_hooks(
                    &setup.registry,
                    &GENERATION_TASK,
                    GenerationHooks {
                        before_request: Some(Arc::new(move |request: BeforeRequest, _, _| {
                            seen.lock().push(request.clone());
                            let messages = request.messages;
                            async move { Ok(Some(RequestMessages { messages })) }.boxed()
                        })),
                        ..GenerationHooks::default()
                    },
                    None,
                );
            }
            let (harness, root) = open(&setup).await;
            harness.resume().unwrap();
            root.configure(
                AgentChange {
                    cache_retention: Some(Some(CacheRetention::Long)),
                    ..Default::default()
                },
                &context(),
            )
            .await
            .unwrap();
            submit(root.as_ref(), "one").await;
            let seen = seen.lock().clone();
            assert_eq!(seen.len(), 1);
            assert_eq!(
                (seen[0].model.provider.as_str(), seen[0].model.id.as_str()),
                ("faux", "faux-1")
            );
            // The conversation's cache retention over the harness's, in the harness's key order.
            assert_eq!(
                pi_js::stringify(&serde_json::to_value(&seen[0].stream_options).unwrap()),
                r#"{"timeoutMs":1234,"cacheRetention":"long"}"#
            );
            assert_eq!(
                seen[0]
                    .messages
                    .iter()
                    .map(|message| text_of(Some(message)).unwrap_or_default())
                    .collect::<Vec<_>>(),
                ["one"]
            );
            harness.close(&context()).await.unwrap();
        }
    }
}
