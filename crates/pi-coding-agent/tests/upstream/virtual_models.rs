//! Port of packages/coding-agent/test/virtual-models.test.ts at upstream 0b251093e.
//!
//! Not ported, out of scope (PLAN.md section 2, sync/paths.toml "rest of the coding agent"): `SessionManager`
//! (src/core/session-manager.ts), `createAgentSession` (src/core/sdk.ts), `AgentSession` (src/core/agent-session.ts)
//! and `createTestResourceLoader` (test/utilities.ts). The cases need only a little of them, so [`stand_in`] has
//! that part, written from upstream's code at the pin:
//! - `SessionManager.inMemory()`: a tree of entries with a leaf; `appendModelChange`, `appendMessage`,
//!   `appendThinkingLevelChange`, `appendCustomEntry`, `getBranch` and `getLeafId`.
//! - `createAgentSession({ modelRuntime, sessionManager, model })`: the model and thinking level restore and the
//!   initial entries of sdk.ts. `findInitialModel` (model-resolver.ts) is the first available model, and settings
//!   are their defaults (`DEFAULT_THINKING_LEVEL` is "medium").
//! - `AgentSession`: `model`, `routedModel`, `messages`, `setModel`, `navigateTree` to an assistant entry without a
//!   summary, and `prompt`, which records the selection (`_recordModelSelection`), runs the request projection
//!   (`_installAgentRequestProjection`, through `agent.prepareRequest`) and streams one response through the
//!   runtime. Tools, compaction, retries, extensions and thinking level recording are left out.
//!
//! The resource loader, `cwd` and `agentDir` are not needed by the stand-in, so the cases pass none.
//!
//! `getBranchSelection` reads pi-coding-agent's local `SessionEntry` (virtual_models.rs); the stand-in session
//! manager stores those. The router closes over the runtime, which owns the router: the cycle keeps both alive
//! until the test process ends.

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use serde_json::json;

use pi_ai::auth::types::AuthOperationOptions;
use pi_ai::models::{Models, ModelsRefreshOptions};
use pi_ai::models_store::InMemoryModelsStore;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxModelDefinition, FauxProviderHandle,
    RegisterFauxProviderOptions, faux_assistant_message as faux_message, faux_provider,
};
use pi_ai::types::{AssistantMessage, Message, Model, ModelInputModality, ModelThinkingLevel};
use pi_coding_agent::core::auth_storage::AuthStorage;
use pi_coding_agent::core::model_runtime::{CreateModelRuntimeOptions, ModelRuntime};
use pi_coding_agent::core::virtual_models::{
    ModelRoute, ModelRouteRequest, VirtualModelDefinition,
};

fn faux_assistant_message(text: &str) -> AssistantMessage {
    faux_message(text, FauxAssistantMessageOptions::default())
}

fn user(text: &str, timestamp: f64) -> Message {
    serde_json::from_value(json!({ "role": "user", "content": text, "timestamp": timestamp }))
        .unwrap()
}

struct TestRuntime {
    runtime: ModelRuntime,
    faux: FauxProviderHandle,
    definition: VirtualModelDefinition,
    r#virtual: Model,
}

async fn create_runtime(requests: Option<Arc<Mutex<Vec<ModelRouteRequest>>>>) -> TestRuntime {
    let requests = requests.unwrap_or_default();
    let runtime = ModelRuntime::create(CreateModelRuntimeOptions {
        credentials: Some(Arc::new(AuthStorage::in_memory(None))),
        models_store: Some(Arc::new(InMemoryModelsStore::new())),
        models_path: Some(None),
        allow_model_network: Some(false),
        ..CreateModelRuntimeOptions::default()
    })
    .await
    .unwrap();
    let faux = faux_provider(RegisterFauxProviderOptions {
        models: Some(vec![
            FauxModelDefinition {
                context_window: Some(1000.0),
                max_tokens: Some(100.0),
                input: Some(vec![ModelInputModality::Text]),
                ..FauxModelDefinition::new("small")
            },
            FauxModelDefinition {
                context_window: Some(50_000.0),
                max_tokens: Some(5000.0),
                input: Some(vec![ModelInputModality::Text, ModelInputModality::Image]),
                reasoning: Some(true),
                ..FauxModelDefinition::new("large")
            },
        ]),
        ..RegisterFauxProviderOptions::default()
    });
    runtime
        .register_native_provider(faux.provider.clone())
        .unwrap();
    let definition = VirtualModelDefinition {
        provider: "router".into(),
        id: "auto".into(),
        name: "Auto".into(),
        thinking_levels: Some(vec![ModelThinkingLevel::Low, ModelThinkingLevel::High]),
        context_window: None,
        max_tokens: None,
        input: None,
        route: {
            let runtime = runtime.clone();
            Arc::new(move |request: ModelRouteRequest| {
                let model = runtime
                    .get_model(
                        "faux",
                        if request.thinking_level == ModelThinkingLevel::High {
                            "large"
                        } else {
                            "small"
                        },
                    )
                    .unwrap();
                requests.lock().push(request);
                async move {
                    Ok(ModelRoute {
                        model,
                        thinking_level: ModelThinkingLevel::High,
                        state: None,
                    })
                }
                .boxed()
            })
        },
    };
    runtime.register_virtual_model(definition.clone()).unwrap();
    runtime
        .refresh(ModelsRefreshOptions {
            allow_network: Some(false),
            ..ModelsRefreshOptions::default()
        })
        .await;
    let r#virtual = runtime.get_model("router", "auto").unwrap();
    TestRuntime {
        runtime,
        faux,
        definition,
        r#virtual,
    }
}

fn assistant_from(model: &Model, text: &str) -> AssistantMessage {
    AssistantMessage {
        api: model.api.clone(),
        provider: model.provider.clone(),
        model: model.id.clone(),
        ..faux_assistant_message(text)
    }
}

/// The parts of session-manager.ts, sdk.ts and agent-session.ts the cases use (see the file header).
mod stand_in {
    use std::sync::Arc;

    use futures::FutureExt;
    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use serde_json::{Value, json};

    use pi_ai::auth::types::{AuthError, AuthOperationOptions};
    use pi_ai::models::{Models, ModelsOptions, ModelsSimpleStreamOptions, clamp_thinking_level};
    use pi_ai::types::{
        AssistantMessage, Context, Message, Model, ModelThinkingLevel, SimpleStreamOptions,
        ThinkingLevel,
    };
    use pi_coding_agent::core::model_runtime::{ModelRuntime, ResolveModelOptions};
    use pi_coding_agent::core::virtual_models::{
        BranchSelection, ModelRouteReason, SessionEntry, VIRTUAL_MODEL_STATE_ENTRY,
        find_latest_response, get_branch_selection, get_virtual_model_state, is_virtual_model,
    };

    struct TreeEntry {
        id: String,
        parent_id: Option<String>,
        entry: SessionEntry,
    }

    #[derive(Default)]
    struct SessionTree {
        entries: Vec<TreeEntry>,
        leaf_id: Option<String>,
        next_id: u64,
    }

    /// `SessionManager.inMemory()`: one handle shared by the test and the session, as the JavaScript object is.
    #[derive(Clone, Default)]
    pub struct SessionManager(Arc<Mutex<SessionTree>>);

    impl SessionManager {
        /// `SessionManager.inMemory` of session-manager.ts.
        pub fn in_memory() -> Self {
            Self::default()
        }

        fn append(&self, entry: SessionEntry) -> String {
            let mut tree = self.0.lock();
            tree.next_id += 1;
            let id = format!("{:08x}", tree.next_id);
            let parent_id = tree.leaf_id.clone();
            tree.entries.push(TreeEntry {
                id: id.clone(),
                parent_id,
                entry,
            });
            tree.leaf_id = Some(id.clone());
            id
        }

        /// `SessionManager.appendModelChange` of session-manager.ts.
        pub fn append_model_change(&self, provider: &str, model_id: &str) -> String {
            self.append(SessionEntry::ModelChange {
                provider: provider.to_owned(),
                model_id: model_id.to_owned(),
            })
        }

        /// `SessionManager.appendMessage` of session-manager.ts.
        pub fn append_message(&self, message: impl Into<Message>) -> String {
            self.append(SessionEntry::Message {
                message: message.into(),
            })
        }

        /// `SessionManager.appendThinkingLevelChange` of session-manager.ts: an entry `getBranchSelection` skips.
        pub fn append_thinking_level_change(&self) -> String {
            self.append(SessionEntry::Other)
        }

        /// `SessionManager.appendCustomEntry` of session-manager.ts.
        pub fn append_custom_entry(&self, custom_type: &str, data: Value) -> String {
            self.append(SessionEntry::Custom {
                custom_type: custom_type.to_owned(),
                data: Some(data),
            })
        }

        /// `SessionManager.getBranch` of session-manager.ts: the entries from the root to the leaf.
        pub fn get_branch(&self) -> Vec<SessionEntry> {
            let tree = self.0.lock();
            let mut branch = Vec::new();
            let mut next = tree.leaf_id.clone();
            while let Some(id) = next {
                let entry = tree.entries.iter().find(|entry| entry.id == id).unwrap();
                branch.push(entry.entry.clone());
                next = entry.parent_id.clone();
            }
            branch.reverse();
            branch
        }

        /// `SessionManager.getLeafId` of session-manager.ts.
        pub fn get_leaf_id(&self) -> Option<String> {
            self.0.lock().leaf_id.clone()
        }

        fn branch_to(&self, id: &str) {
            self.0.lock().leaf_id = Some(id.to_owned());
        }

        /// `SessionManager.buildSessionContext` of session-manager.ts, as `buildSessionContext().messages`.
        fn messages(&self) -> Vec<Message> {
            self.get_branch()
                .into_iter()
                .filter_map(|entry| match entry {
                    SessionEntry::Message { message } => Some(message),
                    _ => None,
                })
                .collect()
        }
    }

    /// `AgentState`: the selection and the conversation.
    pub struct AgentState {
        pub model: Option<Model>,
        pub thinking_level: ModelThinkingLevel,
        pub messages: Vec<Message>,
    }

    /// The request `agent.prepareRequest` receives and returns.
    #[derive(Clone)]
    pub struct AgentRequest {
        pub messages: Vec<Message>,
        pub model: Model,
        pub thinking_level: ModelThinkingLevel,
    }

    pub type PrepareRequestFn = Arc<
        dyn Fn(AgentRequest) -> BoxFuture<'static, Result<AgentRequest, AuthError>> + Send + Sync,
    >;

    pub struct Agent {
        pub state: Mutex<AgentState>,
        pub prepare_request: Mutex<PrepareRequestFn>,
    }

    pub struct AgentSession {
        runtime: ModelRuntime,
        session_manager: SessionManager,
        pub agent: Arc<Agent>,
    }

    pub struct CreateAgentSessionOptions {
        pub model_runtime: ModelRuntime,
        pub session_manager: SessionManager,
        pub model: Option<Model>,
    }

    pub struct CreateAgentSessionResult {
        pub session: AgentSession,
        pub model_fallback_message: Option<String>,
    }

    fn request_thinking_level(level: ModelThinkingLevel) -> Option<ThinkingLevel> {
        match level {
            ModelThinkingLevel::Off => None,
            ModelThinkingLevel::Minimal => Some(ThinkingLevel::Minimal),
            ModelThinkingLevel::Low => Some(ThinkingLevel::Low),
            ModelThinkingLevel::Medium => Some(ThinkingLevel::Medium),
            ModelThinkingLevel::High => Some(ThinkingLevel::High),
            ModelThinkingLevel::Xhigh => Some(ThinkingLevel::Xhigh),
            ModelThinkingLevel::Max => Some(ThinkingLevel::Max),
        }
    }

    /// `createAgentSession` (sdk.ts): the model and thinking level of a new or resumed session.
    pub async fn create_agent_session(
        options: CreateAgentSessionOptions,
    ) -> CreateAgentSessionResult {
        let CreateAgentSessionOptions {
            model_runtime,
            session_manager,
            model,
        } = options;
        let existing_messages = session_manager.messages();
        let has_existing_session = !existing_messages.is_empty();
        let mut model = model;
        let mut model_fallback_message = None;

        // Assistant messages name the physical model that answered, so a virtual selection is only in
        // model_change entries.
        let session_model =
            get_branch_selection(&session_manager.get_branch(), |provider, model_id| {
                model_runtime.get_model(provider, model_id)
            });
        if model.is_none()
            && has_existing_session
            && let Some(session_model) = &session_model
        {
            let restored =
                model_runtime.get_model(&session_model.provider, &session_model.model_id);
            if let Some(restored) = restored
                && model_runtime.has_configured_auth(&restored.provider)
            {
                model = Some(restored);
            }
            if model.is_none() {
                model_fallback_message = Some(format!(
                    "Could not restore model {}/{}",
                    session_model.provider, session_model.model_id
                ));
            }
        }
        // findInitialModel: the first available model.
        if model.is_none() {
            model = model_runtime.get_available_snapshot().into_iter().next();
            match (&model, &mut model_fallback_message) {
                (None, message) => *message = Some("No models available".to_owned()),
                (Some(model), Some(message)) => {
                    message.push_str(&format!(". Using {}/{}", model.provider, model.id))
                }
                (Some(_), None) => {}
            }
        }

        // DEFAULT_THINKING_LEVEL, clamped to the model.
        let thinking_level = match &model {
            None => ModelThinkingLevel::Off,
            Some(model) => clamp_thinking_level(model, ModelThinkingLevel::Medium),
        };

        // Restore missing settings metadata for older sessions.
        if has_existing_session {
            session_manager.append_thinking_level_change();
        } else {
            // Save initial model and thinking level for new sessions so they can be restored on resume
            if let Some(model) = &model {
                session_manager.append_model_change(&model.provider, &model.id);
            }
            session_manager.append_thinking_level_change();
        }

        let agent = Arc::new(Agent {
            state: Mutex::new(AgentState {
                model,
                thinking_level,
                messages: existing_messages,
            }),
            prepare_request: Mutex::new(Arc::new(|request| async move { Ok(request) }.boxed())),
        });
        let session = AgentSession {
            runtime: model_runtime,
            session_manager,
            agent,
        };
        session.install_agent_request_projection();
        CreateAgentSessionResult {
            session,
            model_fallback_message,
        }
    }

    impl AgentSession {
        /// `AgentSession.model` of agent-session.ts.
        pub fn model(&self) -> Option<Model> {
            self.agent.state.lock().model.clone()
        }

        /// `AgentSession.messages` of agent-session.ts.
        pub fn messages(&self) -> Vec<Message> {
            self.agent.state.lock().messages.clone()
        }

        /// `AgentSession.routedModel` of agent-session.ts.
        ///
        /// Under a virtual selection, the physical model and thinking level of the latest successful response.
        pub fn routed_model(&self) -> Option<(Model, Option<ModelThinkingLevel>)> {
            let state = self.agent.state.lock();
            let model = state.model.as_ref()?;
            if !is_virtual_model(model) {
                return None;
            }
            let latest = find_latest_response(&state.messages)?;
            let model = self
                .runtime
                .get_physical_model(&latest.provider, &latest.model)?;
            Some((model, latest.thinking_level))
        }

        pub fn dispose(&self) {}

        /// `AgentSession._installAgentRequestProjection` of agent-session.ts: route a virtual selection for each request.
        fn install_agent_request_projection(&self) {
            let previous_prepare_request = self.agent.prepare_request.lock().clone();
            let runtime = self.runtime.clone();
            let session_manager = self.session_manager.clone();
            *self.agent.prepare_request.lock() = Arc::new(move |request: AgentRequest| {
                let previous_prepare_request = previous_prepare_request.clone();
                let runtime = runtime.clone();
                let session_manager = session_manager.clone();
                async move {
                    let previous = previous_prepare_request(AgentRequest {
                        messages: session_manager.messages(),
                        ..request
                    })
                    .await?;
                    if !is_virtual_model(&previous.model) {
                        return Ok(previous);
                    }
                    let last_response = previous
                        .messages
                        .iter()
                        .rposition(|message| matches!(message, Message::Assistant(_)));
                    let user_turn = previous.messages[last_response.map_or(0, |index| index + 1)..]
                        .iter()
                        .any(|message| matches!(message, Message::User(_)));
                    let model = &previous.model;
                    let state =
                        get_virtual_model_state(&session_manager.get_branch(), &model.provider, &model.id);
                    let route = runtime
                        .resolve_model(
                            model,
                            &previous.messages,
                            ResolveModelOptions {
                                reason: if user_turn {
                                    ModelRouteReason::User
                                } else {
                                    ModelRouteReason::Continuation
                                },
                                thinking_level: previous.thinking_level,
                                signal: None,
                                failed: None,
                                state: state.clone(),
                            },
                        )
                        .await?;
                    if route.state.is_some() && route.state != state {
                        session_manager.append_custom_entry(
                            VIRTUAL_MODEL_STATE_ENTRY,
                            json!({ "provider": model.provider, "modelId": model.id, "state": route.state }),
                        );
                    }
                    Ok(AgentRequest {
                        model: route.model,
                        thinking_level: route.thinking_level,
                        ..previous
                    })
                }
                .boxed()
            });
        }

        /// `AgentSession._recordModelSelection` of agent-session.ts: record the model on the current branch when the branch implies another one.
        fn record_model_selection(&self) {
            let Some(model) = self.model() else { return };
            let get_model =
                |provider: &str, model_id: &str| self.runtime.get_model(provider, model_id);
            let recorded = get_branch_selection(&self.session_manager.get_branch(), get_model);
            let Some(recorded) = recorded else { return };
            if recorded
                == (BranchSelection {
                    provider: model.provider.clone(),
                    model_id: model.id.clone(),
                })
            {
                return;
            }
            let recorded_model = get_model(&recorded.provider, &recorded.model_id);
            if !is_virtual_model(&model)
                && !recorded_model.is_some_and(|model| is_virtual_model(&model))
            {
                return;
            }
            self.session_manager
                .append_model_change(&model.provider, &model.id);
        }

        /// `AgentSession.prompt` of agent-session.ts, as `prompt(text)`: one user message and one response.
        pub async fn prompt(&self, text: &str) {
            self.record_model_selection();
            let message = super::user(text, pi_js::globals::date_now());
            self.session_manager.append_message(message.clone());
            let (model, thinking_level) = {
                let mut state = self.agent.state.lock();
                state.messages.push(message);
                (state.model.clone().unwrap(), state.thinking_level)
            };
            let prepare_request = self.agent.prepare_request.lock().clone();
            let request = prepare_request(AgentRequest {
                messages: self.messages(),
                model,
                thinking_level,
            })
            .await;
            let response = match request {
                Ok(request) => {
                    let options = ModelsSimpleStreamOptions {
                        base: SimpleStreamOptions {
                            reasoning: request_thinking_level(request.thinking_level),
                            ..SimpleStreamOptions::default()
                        },
                        ..ModelsOptions::default()
                    };
                    let context = Context {
                        messages: request.messages,
                        ..Context::default()
                    };
                    AssistantMessage {
                        thinking_level: Some(request.thinking_level),
                        ..self
                            .runtime
                            .complete_simple(&request.model, &context, Some(options))
                            .await
                    }
                }
                Err(error) => panic!("request failed: {error}"),
            };
            self.session_manager.append_message(response.clone());
            self.agent
                .state
                .lock()
                .messages
                .push(Message::Assistant(response));
        }

        /// `AgentSession.setModel` of agent-session.ts, as `setModel(model)`: select the model and record it.
        pub async fn set_model(&self, model: &Model) {
            let configured = self
                .runtime
                .check_auth(&model.provider, AuthOperationOptions::default())
                .await
                .unwrap();
            assert!(
                configured.is_some(),
                "No API key for {}/{}",
                model.provider,
                model.id
            );
            self.agent.state.lock().model = Some(model.clone());
            self.session_manager
                .append_model_change(&model.provider, &model.id);
        }

        /// `navigateTree(targetId)` to an assistant entry, without a summary: the target becomes the leaf.
        pub async fn navigate_tree(&self, target_id: &str) {
            self.session_manager.branch_to(target_id);
            self.agent.state.lock().messages = self.session_manager.messages();
        }
    }
}

use stand_in::{CreateAgentSessionOptions, SessionManager, create_agent_session};

mod getbranchselection {
    use super::*;

    use pi_coding_agent::core::virtual_models::{BranchSelection, get_branch_selection};

    fn selection(provider: &str, model_id: &str) -> BranchSelection {
        BranchSelection {
            provider: provider.into(),
            model_id: model_id.into(),
        }
    }

    fn select(
        build: impl FnOnce(&SessionManager),
        runtime: &ModelRuntime,
    ) -> (Option<BranchSelection>, Vec<String>) {
        let session_manager = SessionManager::in_memory();
        build(&session_manager);
        let lookups = Mutex::new(Vec::new());
        let selection =
            get_branch_selection(&session_manager.get_branch(), |provider, model_id| {
                lookups.lock().push(format!("{provider}/{model_id}"));
                runtime.get_model(provider, model_id)
            });
        (selection, lookups.into_inner())
    }

    // #10198: the selection must not cost one catalog lookup per assistant message.
    #[tokio::test]
    async fn looks_up_only_the_last_model_change() {
        let TestRuntime {
            runtime, r#virtual, ..
        } = create_runtime(None).await;
        let small = runtime.get_model("faux", "small").unwrap();
        let large = runtime.get_model("faux", "large").unwrap();

        let physical = select(
            |session_manager| {
                session_manager.append_model_change(&small.provider, &small.id);
                for _ in 0..100 {
                    session_manager.append_message(assistant_from(&large, "ok"));
                }
            },
            &runtime,
        );
        assert_eq!(physical.0, Some(selection("faux", "large")));
        assert_eq!(physical.1, ["faux/small"]);

        let routed = select(
            |session_manager| {
                session_manager.append_model_change(&small.provider, &small.id);
                session_manager.append_message(assistant_from(&small, "ok"));
                session_manager.append_model_change(&r#virtual.provider, &r#virtual.id);
                for _ in 0..100 {
                    session_manager.append_message(assistant_from(&large, "ok"));
                }
            },
            &runtime,
        );
        assert_eq!(routed.0, Some(selection("router", "auto")));
        assert_eq!(routed.1, ["router/auto"]);
    }

    #[tokio::test]
    async fn uses_the_last_model_change_without_responses_after_it() {
        let TestRuntime {
            runtime, r#virtual, ..
        } = create_runtime(None).await;
        let small = runtime.get_model("faux", "small").unwrap();
        let (selection_, lookups) = select(
            |session_manager| {
                session_manager.append_model_change(&r#virtual.provider, &r#virtual.id);
                session_manager.append_message(assistant_from(&small, "ok"));
                session_manager.append_model_change(&small.provider, &small.id);
            },
            &runtime,
        );
        assert_eq!(selection_, Some(selection("faux", "small")));
        assert_eq!(lookups, Vec::<String>::new());
    }

    #[tokio::test]
    async fn uses_the_latest_physical_response_without_a_model_change() {
        let TestRuntime {
            runtime, r#virtual, ..
        } = create_runtime(None).await;
        let small = runtime.get_model("faux", "small").unwrap();
        let large = runtime.get_model("faux", "large").unwrap();
        let (selection_, lookups) = select(
            |session_manager| {
                session_manager.append_message(assistant_from(&small, "ok"));
                session_manager.append_message(assistant_from(&large, "ok"));
                // Failed routing leaves the virtual model on its message.
                session_manager.append_message(AssistantMessage {
                    stop_reason: pi_ai::types::StopReason::Error,
                    ..assistant_from(&r#virtual, "")
                });
            },
            &runtime,
        );
        assert_eq!(selection_, Some(selection("faux", "large")));
        assert_eq!(lookups, Vec::<String>::new());
    }
}

mod modelruntime_virtual_models {
    use super::*;

    use pi_ai::models::{ModelsOptions, ModelsSimpleStreamOptions, get_supported_thinking_levels};
    use pi_ai::providers::faux::FauxResponseStep;
    use pi_ai::types::{
        Context, ProviderHeaders, SimpleStreamOptions, StopReason, StreamOptions, ThinkingLevel,
    };
    use pi_coding_agent::core::model_runtime::ResolveModelOptions;
    use pi_coding_agent::core::virtual_models::{FailedRoute, ModelRouteReason, PreviousRoute};

    fn options(
        reason: ModelRouteReason,
        thinking_level: ModelThinkingLevel,
    ) -> ResolveModelOptions {
        ResolveModelOptions {
            reason,
            thinking_level,
            signal: None,
            failed: None,
            state: None,
        }
    }

    fn context() -> Context {
        Context {
            messages: vec![user("hi", 1.0)],
            ..Context::default()
        }
    }

    #[tokio::test]
    async fn lists_a_virtual_model_and_routes_it_to_a_physical_model_with_a_clamped_thinking_level()
    {
        let requests: Arc<Mutex<Vec<ModelRouteRequest>>> = Arc::default();
        let TestRuntime {
            runtime, r#virtual, ..
        } = create_runtime(Some(requests.clone())).await;
        assert_eq!(r#virtual.provider, "router");
        assert_eq!(r#virtual.id, "auto");
        assert_eq!(r#virtual.context_window, 0.0);
        assert_eq!(r#virtual.max_tokens, 0.0);
        assert_eq!(
            r#virtual.input,
            [ModelInputModality::Text, ModelInputModality::Image]
        );
        assert_eq!(
            get_supported_thinking_levels(&r#virtual),
            [ModelThinkingLevel::Low, ModelThinkingLevel::High]
        );
        let large = runtime.get_model("faux", "large").unwrap();
        let messages = vec![
            user("first", 1.0),
            Message::Assistant(AssistantMessage {
                thinking_level: Some(ModelThinkingLevel::Medium),
                ..assistant_from(&large, "answer")
            }),
            user("second", 2.0),
        ];

        let low = runtime
            .resolve_model(
                &r#virtual,
                &messages,
                options(ModelRouteReason::User, ModelThinkingLevel::Low),
            )
            .await
            .unwrap();
        assert_eq!(low.model.id, "small");
        // The router asked for "high", but the small model does not reason.
        assert_eq!(low.thinking_level, ModelThinkingLevel::Off);
        assert_eq!(
            requests.lock()[0].previous,
            Some(PreviousRoute {
                model: large.clone(),
                thinking_level: Some(ModelThinkingLevel::Medium),
            })
        );

        let high = runtime
            .resolve_model(
                &r#virtual,
                &messages,
                options(ModelRouteReason::User, ModelThinkingLevel::High),
            )
            .await
            .unwrap();
        assert_eq!(high.model, large);
        assert_eq!(high.thinking_level, ModelThinkingLevel::High);
        assert_eq!(high.state, None);
    }

    #[tokio::test]
    async fn reports_the_failed_request_of_a_retry_separately_from_the_latest_successful_response()
    {
        let requests: Arc<Mutex<Vec<ModelRouteRequest>>> = Arc::default();
        let TestRuntime {
            runtime, r#virtual, ..
        } = create_runtime(Some(requests.clone())).await;
        let small = runtime.get_model("faux", "small").unwrap();
        let large = runtime.get_model("faux", "large").unwrap();
        let failed = AssistantMessage {
            thinking_level: Some(ModelThinkingLevel::High),
            stop_reason: StopReason::Error,
            error_message: Some("overloaded_error".into()),
            ..assistant_from(&large, "")
        };
        let messages = vec![
            user("first", 1.0),
            Message::Assistant(assistant_from(&small, "answer")),
            user("second", 2.0),
        ];

        runtime
            .resolve_model(
                &r#virtual,
                &messages,
                ResolveModelOptions {
                    failed: Some(failed.clone()),
                    ..options(ModelRouteReason::Retry, ModelThinkingLevel::Low)
                },
            )
            .await
            .unwrap();
        // A routing failure names the virtual model, so there is no failed physical request to report.
        let failed_route = AssistantMessage {
            stop_reason: StopReason::Error,
            ..assistant_from(&r#virtual, "")
        };
        runtime
            .resolve_model(
                &r#virtual,
                &messages,
                ResolveModelOptions {
                    failed: Some(failed_route),
                    ..options(ModelRouteReason::Retry, ModelThinkingLevel::Low)
                },
            )
            .await
            .unwrap();

        let requests = requests.lock();
        assert_eq!(
            requests[0]
                .previous
                .as_ref()
                .map(|previous| &previous.model),
            Some(&small)
        );
        assert_eq!(
            requests[0].failed,
            Some(FailedRoute {
                model: large,
                thinking_level: Some(ModelThinkingLevel::High),
                message: failed,
            })
        );
        assert_eq!(requests[1].failed, None);
    }

    #[tokio::test]
    async fn lists_several_virtual_models_under_a_provider_with_physical_models() {
        let TestRuntime {
            runtime,
            definition,
            ..
        } = create_runtime(None).await;
        let route: pi_coding_agent::core::virtual_models::ModelRouteFn = {
            let runtime = runtime.clone();
            Arc::new(move |_| {
                let model = runtime.get_model("faux", "small").unwrap();
                async move {
                    Ok(ModelRoute {
                        model,
                        thinking_level: ModelThinkingLevel::Off,
                        state: None,
                    })
                }
                .boxed()
            })
        };
        runtime
            .register_virtual_model(VirtualModelDefinition {
                provider: "faux".into(),
                id: "auto".into(),
                route: route.clone(),
                ..definition.clone()
            })
            .unwrap();
        runtime
            .register_virtual_model(VirtualModelDefinition {
                provider: "faux".into(),
                id: "fast".into(),
                name: "Fast".into(),
                route: route.clone(),
                ..definition.clone()
            })
            .unwrap();
        runtime
            .register_virtual_model(VirtualModelDefinition {
                id: "second".into(),
                name: "Second".into(),
                ..definition.clone()
            })
            .unwrap();

        let ids = |provider: &str| -> Vec<String> {
            runtime
                .get_models(Some(provider))
                .into_iter()
                .map(|model| model.id)
                .collect()
        };
        assert_eq!(ids("faux"), ["small", "large", "auto", "fast"]);
        assert_eq!(ids("router"), ["auto", "second"]);
        // Virtual models on a physical provider are available when the provider is.
        let available = runtime
            .get_available(None, AuthOperationOptions::default())
            .await
            .unwrap();
        assert_eq!(
            available
                .iter()
                .filter(|model| model.provider == "faux")
                .map(|model| model.id.as_str())
                .collect::<Vec<_>>(),
            ["small", "large", "auto", "fast"]
        );
        let fast = runtime.get_model("faux", "fast").unwrap();
        let routed = runtime
            .resolve_model(
                &fast,
                &[],
                options(ModelRouteReason::User, ModelThinkingLevel::Off),
            )
            .await
            .unwrap();
        assert_eq!(routed.model.provider, "faux");
        assert_eq!(routed.model.id, "small");

        let error = runtime
            .register_virtual_model(VirtualModelDefinition {
                provider: "faux".into(),
                id: "large".into(),
                ..definition.clone()
            })
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("conflicts with a physical model"),
            "{error}"
        );
        runtime.unregister_virtual_model("faux", "fast");
        runtime.unregister_virtual_model("router", "auto");
        assert_eq!(ids("faux"), ["small", "large", "auto"]);
        assert_eq!(ids("router"), ["second"]);
    }

    #[tokio::test]
    async fn rejects_routes_to_virtual_or_unknown_models() {
        let TestRuntime {
            runtime,
            definition,
            r#virtual,
            ..
        } = create_runtime(None).await;
        let unknown = Model {
            provider: "faux".into(),
            id: "missing".into(),
            ..r#virtual.clone()
        };

        for model in [r#virtual.clone(), unknown] {
            runtime
                .register_virtual_model(VirtualModelDefinition {
                    route: Arc::new(move |_| {
                        let model = model.clone();
                        async move {
                            Ok(ModelRoute {
                                model,
                                thinking_level: ModelThinkingLevel::Off,
                                state: None,
                            })
                        }
                        .boxed()
                    }),
                    ..definition.clone()
                })
                .unwrap();
            let error = runtime
                .resolve_model(
                    &r#virtual,
                    &[],
                    options(ModelRouteReason::User, ModelThinkingLevel::Low),
                )
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("which is not a physical model"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn routes_direct_streamsimple_calls_within_the_routed_model_s_limits() {
        let requests: Arc<Mutex<Vec<ModelRouteRequest>>> = Arc::default();
        let TestRuntime {
            runtime,
            faux,
            r#virtual,
            ..
        } = create_runtime(Some(requests.clone())).await;
        let max_tokens: Arc<Mutex<Option<f64>>> = Arc::default();
        faux.set_responses(vec![FauxResponseStep::factory({
            let max_tokens = max_tokens.clone();
            move |_context, options, _state, _model| {
                *max_tokens.lock() = options.and_then(|options| options.base.max_tokens);
                Ok(faux_assistant_message("hello"))
            }
        })]);

        // The caller sized the request without knowing the routed model.
        let message = runtime
            .complete_simple(
                &r#virtual,
                &context(),
                Some(ModelsSimpleStreamOptions {
                    base: SimpleStreamOptions {
                        base: StreamOptions {
                            max_tokens: Some(20_000.0),
                            ..StreamOptions::default()
                        },
                        reasoning: Some(ThinkingLevel::High),
                        ..SimpleStreamOptions::default()
                    },
                    ..ModelsOptions::default()
                }),
            )
            .await;

        assert_eq!(
            requests
                .lock()
                .iter()
                .map(|request| request.reason)
                .collect::<Vec<_>>(),
            [ModelRouteReason::Direct]
        );
        assert_eq!(message.provider, "faux");
        assert_eq!(message.model, "large");
        assert_eq!(message.stop_reason, StopReason::Stop);
        assert_eq!(*max_tokens.lock(), Some(5000.0));
    }

    #[tokio::test]
    async fn does_not_forward_caller_credentials_to_a_routed_model_of_another_provider() {
        let TestRuntime {
            runtime,
            faux,
            definition,
            r#virtual,
        } = create_runtime(None).await;
        /// The api key and headers one request had.
        type Seen = (Option<String>, Option<ProviderHeaders>);
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
        let respond = || {
            let seen = seen.clone();
            FauxResponseStep::factory(move |_context, options, _state, _model| {
                seen.lock().push((
                    options.and_then(|options| options.base.base.api_key.clone()),
                    options.and_then(|options| options.base.base.headers.clone()),
                ));
                Ok(faux_assistant_message("hello"))
            })
        };
        faux.set_responses(vec![respond(), respond()]);
        let options = || ModelsSimpleStreamOptions {
            base: SimpleStreamOptions {
                base: StreamOptions {
                    base: pi_ai::types::ProviderRequestOptions {
                        api_key: Some("caller-key".into()),
                        headers: Some(
                            [("x-caller".to_owned(), Some("1".to_owned()))]
                                .into_iter()
                                .collect(),
                        ),
                        ..pi_ai::types::ProviderRequestOptions::default()
                    },
                    ..StreamOptions::default()
                },
                ..SimpleStreamOptions::default()
            },
            ..ModelsOptions::default()
        };
        runtime
            .register_virtual_model(VirtualModelDefinition {
                provider: "faux".into(),
                id: "auto".into(),
                ..definition
            })
            .unwrap();

        runtime
            .complete_simple(&r#virtual, &context(), Some(options()))
            .await;
        runtime
            .complete_simple(
                &runtime.get_model("faux", "auto").unwrap(),
                &context(),
                Some(options()),
            )
            .await;

        // The router provider's credentials stay with it; the faux provider's own virtual model keeps them.
        let seen = seen.lock();
        assert_ne!(seen[0].0.as_deref(), Some("caller-key"));
        assert_eq!(
            seen[0]
                .1
                .as_ref()
                .and_then(|headers| headers.get("x-caller").cloned()),
            None
        );
        assert_eq!(seen[1].0.as_deref(), Some("caller-key"));
        assert_eq!(
            seen[1]
                .1
                .as_ref()
                .and_then(|headers| headers.get("x-caller").cloned()),
            Some(Some("1".to_owned()))
        );
    }

    #[tokio::test]
    async fn fails_unrouted_stream_calls_on_virtual_models() {
        let TestRuntime {
            runtime, r#virtual, ..
        } = create_runtime(None).await;

        let message = runtime.complete(&r#virtual, &context(), None).await;

        assert_eq!(message.stop_reason, StopReason::Error);
        assert!(
            message
                .error_message
                .as_deref()
                .unwrap_or_default()
                .contains("must be routed before streaming"),
            "{:?}",
            message.error_message
        );
    }
}

mod createagentsession_with_virtual_models {
    use super::*;

    use pi_coding_agent::core::virtual_models::SessionEntry;
    use stand_in::AgentSession;

    /// Resume a transcript where the virtual model was selected and the large model answered.
    async fn resume(
        runtime: &ModelRuntime,
        model: Option<Model>,
    ) -> (AgentSession, SessionManager) {
        let session_manager = SessionManager::in_memory();
        session_manager.append_model_change("router", "auto");
        session_manager.append_message(user("hi", 1.0));
        session_manager.append_message(assistant_from(
            &runtime.get_model("faux", "large").unwrap(),
            "hello",
        ));
        let result = create_agent_session(CreateAgentSessionOptions {
            model_runtime: runtime.clone(),
            session_manager: session_manager.clone(),
            model,
        })
        .await;
        (result.session, session_manager)
    }

    fn provider_and_id(model: Option<Model>) -> Option<(String, String)> {
        model.map(|model| (model.provider, model.id))
    }

    fn pair(provider: &str, id: &str) -> Option<(String, String)> {
        Some((provider.to_owned(), id.to_owned()))
    }

    #[tokio::test]
    async fn restores_the_virtual_selection_instead_of_the_physical_model_that_answered() {
        let TestRuntime { runtime, .. } = create_runtime(None).await;

        let (session, _) = resume(&runtime, None).await;

        assert_eq!(provider_and_id(session.model()), pair("router", "auto"));
        assert_eq!(
            provider_and_id(session.routed_model().map(|(model, _)| model)),
            pair("faux", "large")
        );
        session.dispose();
    }

    #[tokio::test]
    async fn restores_a_virtual_selection_registered_right_before_the_session_opens() {
        let TestRuntime {
            runtime,
            definition,
            ..
        } = create_runtime(None).await;
        // Extensions register while the session is created, without waiting for the availability refresh.
        runtime
            .register_virtual_model(VirtualModelDefinition {
                provider: "late".into(),
                ..definition
            })
            .unwrap();
        let session_manager = SessionManager::in_memory();
        session_manager.append_model_change("late", "auto");
        session_manager.append_message(user("hi", 1.0));
        session_manager.append_message(assistant_from(
            &runtime.get_model("faux", "large").unwrap(),
            "hello",
        ));

        let result = create_agent_session(CreateAgentSessionOptions {
            model_runtime: runtime.clone(),
            session_manager,
            model: None,
        })
        .await;

        assert_eq!(result.model_fallback_message, None);
        assert_eq!(
            provider_and_id(result.session.model()),
            pair("late", "auto")
        );
        result.session.dispose();
    }

    #[tokio::test]
    async fn falls_back_to_the_physical_model_when_the_virtual_model_is_not_registered() {
        let TestRuntime { runtime, .. } = create_runtime(None).await;
        runtime.unregister_virtual_model("router", "auto");

        let (session, _) = resume(&runtime, None).await;

        assert_eq!(provider_and_id(session.model()), pair("faux", "large"));
        assert!(session.routed_model().is_none());
        session.dispose();
    }

    #[tokio::test]
    async fn falls_back_to_the_last_physical_response_when_the_transcript_ends_with_a_routing_failure()
     {
        let TestRuntime {
            runtime, r#virtual, ..
        } = create_runtime(None).await;
        let session_manager = SessionManager::in_memory();
        session_manager.append_model_change("router", "auto");
        session_manager.append_message(user("hi", 1.0));
        session_manager.append_message(assistant_from(
            &runtime.get_model("faux", "large").unwrap(),
            "hello",
        ));
        session_manager.append_message(user("again", 2.0));
        session_manager.append_message(AssistantMessage {
            stop_reason: pi_ai::types::StopReason::Error,
            error_message: Some("router failed".into()),
            ..assistant_from(&r#virtual, "")
        });
        runtime.unregister_virtual_model("router", "auto");

        let result = create_agent_session(CreateAgentSessionOptions {
            model_runtime: runtime.clone(),
            session_manager,
            model: None,
        })
        .await;

        assert_eq!(
            provider_and_id(result.session.model()),
            pair("faux", "large")
        );
        assert_eq!(result.model_fallback_message, None);
        result.session.dispose();
    }

    #[tokio::test]
    async fn resumes_the_selection_made_before_tree_navigation_left_its_model_change_on_another_branch()
     {
        let TestRuntime {
            runtime,
            faux,
            r#virtual,
            ..
        } = create_runtime(None).await;
        faux.set_responses(
            (0..6)
                .map(|_| faux_assistant_message("ok").into())
                .collect(),
        );
        let large = runtime.get_model("faux", "large").unwrap();
        let open = |session_manager: &SessionManager, model: Option<Model>| {
            let options = CreateAgentSessionOptions {
                model_runtime: runtime.clone(),
                session_manager: session_manager.clone(),
                model,
            };
            async move { create_agent_session(options).await.session }
        };

        for (before, after) in [
            (r#virtual.clone(), large.clone()),
            (large.clone(), r#virtual.clone()),
        ] {
            let session_manager = SessionManager::in_memory();
            let session = open(&session_manager, Some(before)).await;
            session.prompt("one").await;
            let first_answer = session_manager.get_leaf_id().unwrap();
            session.set_model(&after).await;
            session.prompt("two").await;
            // Navigating back to before the switch keeps `after` selected, but its model_change is on the old branch.
            session.navigate_tree(&first_answer).await;
            session.prompt("three").await;
            session.dispose();

            let resumed = open(&session_manager, None).await;
            assert_eq!(
                provider_and_id(resumed.model()),
                pair(&after.provider, &after.id)
            );
            resumed.dispose();
        }
    }

    #[tokio::test]
    async fn does_not_record_a_physical_selection_on_every_prompt_while_requests_are_redirected() {
        let TestRuntime { runtime, faux, .. } = create_runtime(None).await;
        faux.set_responses(vec![
            faux_assistant_message("ok").into(),
            faux_assistant_message("ok").into(),
        ]);
        let small = runtime.get_model("faux", "small").unwrap();
        let session_manager = SessionManager::in_memory();
        let result = create_agent_session(CreateAgentSessionOptions {
            model_runtime: runtime.clone(),
            session_manager: session_manager.clone(),
            model: runtime.get_model("faux", "large"),
        })
        .await;
        let session = result.session;
        let prepare_request = session.agent.prepare_request.lock().clone();
        *session.agent.prepare_request.lock() = Arc::new(move |request| {
            let prepare_request = prepare_request.clone();
            let small = small.clone();
            async move {
                Ok(stand_in::AgentRequest {
                    model: small,
                    ..prepare_request(request).await?
                })
            }
            .boxed()
        });

        let model_changes = || {
            session_manager
                .get_branch()
                .iter()
                .filter(|entry| matches!(entry, SessionEntry::ModelChange { .. }))
                .count()
        };
        let initial = model_changes();

        session.prompt("one").await;
        session.prompt("two").await;

        let assistant_models: Vec<String> = session
            .messages()
            .into_iter()
            .filter_map(|message| match message {
                Message::Assistant(message) => Some(message.model),
                _ => None,
            })
            .collect();
        assert_eq!(assistant_models, ["small", "small"]);
        assert_eq!(model_changes(), initial);
        session.dispose();
    }

    #[tokio::test]
    async fn records_an_explicit_model_override_on_resume_with_the_next_prompt() {
        let TestRuntime { runtime, faux, .. } = create_runtime(None).await;
        faux.set_responses(vec![faux_assistant_message("ok").into()]);
        let last_model_change = |session_manager: &SessionManager| {
            session_manager
                .get_branch()
                .into_iter()
                .filter_map(|entry| match entry {
                    SessionEntry::ModelChange { provider, model_id } => Some((provider, model_id)),
                    _ => None,
                })
                .last()
        };

        let (session, session_manager) = resume(&runtime, runtime.get_model("faux", "small")).await;
        // Opening the session does not write to it.
        assert_eq!(last_model_change(&session_manager), pair("router", "auto"));

        session.prompt("again").await;
        assert_eq!(last_model_change(&session_manager), pair("faux", "small"));
        session.dispose();
    }
}
