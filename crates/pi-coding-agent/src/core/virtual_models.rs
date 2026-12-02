//! Port of packages/coding-agent/src/core/virtual-models.ts at upstream 0b251093e.
//!
//! Virtual models are catalog entries that route each request to a physical model.
//!
//! The selection (`model_change`, `agent.state.model`, `ctx.model`) may name a virtual model.
//! Everything below the routing step only sees physical models: providers stream them and
//! assistant messages record them. A virtual model never reaches a provider.
//!
//! Virtual models belong to a provider id but are not provider models. `ModelRuntime` keeps them
//! separately and adds them to the provider's catalog with `withVirtualModels()`, so any provider,
//! including one with physical models, can list several virtual models.
//!
//! Partial (tasks.toml): upstream imports only the `SessionEntry` type from session-manager.ts, which is not ported.
//! [`SessionEntry`] below has the entry types and fields this file reads; every other entry is `Other`.
//!
//! Deviations:
//! - `AgentMessage` (pi-agent-core, out of scope) is pi-ai's `Message`: the functions here read only assistant
//!   messages, which both unions share.
//! - Router state (`TState`, any JSON-serializable value) is a `serde_json::Value`; `undefined` is `None`.
//! - `isVirtualModel({ api })` takes anything with an `api` ([`HasApi`]): models and assistant messages.
//! - `createVirtualModel(Omit<VirtualModelDefinition, "route">)` takes the definition and ignores its route.

use std::error::Error;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use pi_ai::auth::types::{ApiKeyAuth, AuthResult, ModelAuth, ProviderAuth};
use pi_ai::models::Provider;
use pi_ai::providers::model_schema::MODEL_THINKING_LEVELS;
use pi_ai::types::{
    AnyModel, AssistantMessage, AssistantMessageEventStream, BaseModel, ClassifierModel,
    ImageModel, Message, Model, ModelCost, ModelInputModality, ModelThinkingLevel, ModelType,
    StopReason, ThinkingLevelMap,
};
use pi_ai::utils::event_stream::lazy_stream;
use pi_ai::utils::model_operations::is_model_type;
use pi_js::abort::AbortSignal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// API id of virtual catalog entries. Requests for it fail unless routed first.
pub const VIRTUAL_MODEL_API: &str = "pi-virtual";

/// Custom entry type that stores router state on the session branch.
pub const VIRTUAL_MODEL_STATE_ENTRY: &str = "pi.virtual-model-state";

/// Data of a `pi.virtual-model-state` custom entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VirtualModelStateData {
    pub provider: String,
    pub model_id: String,
    pub state: Value,
}

const THINKING_LEVELS: [ModelThinkingLevel; 7] = MODEL_THINKING_LEVELS;

/// Why a request is being routed.
/// - `user`: first request after a message the user wrote (prompt, steering, or follow-up)
/// - `continuation`: any other request in the agent loop, e.g. after tool results or extension messages
/// - `retry`: automatic retry after a failed request, including after compaction for a context overflow
/// - `direct`: a request outside the agent loop, e.g. a compaction summary or an extension call
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelRouteReason {
    User,
    Continuation,
    Retry,
    Direct,
}

/// `ModelRouteRequest.previous`.
#[derive(Clone, Debug, PartialEq)]
pub struct PreviousRoute {
    pub model: Model,
    pub thinking_level: Option<ModelThinkingLevel>,
}

/// `ModelRouteRequest.failed`.
#[derive(Clone, Debug, PartialEq)]
pub struct FailedRoute {
    pub model: Model,
    pub thinking_level: Option<ModelThinkingLevel>,
    pub message: AssistantMessage,
}

#[derive(Clone, Debug)]
pub struct ModelRouteRequest {
    /// The selected virtual model.
    pub model: Model,
    /// The selected thinking level. Its meaning is up to the router.
    pub thinking_level: ModelThinkingLevel,
    pub reason: ModelRouteReason,
    /// Physical model and thinking level of the latest successful response in `messages`.
    pub previous: Option<PreviousRoute>,
    /// For `retry`: the failed request, which `messages` no longer contains. `message` carries its
    /// `stopReason` and `errorMessage`. Absent when the router itself failed.
    pub failed: Option<FailedRoute>,
    /// Router state last returned on this session branch. Undefined before the first state and for `direct` requests.
    pub state: Option<Value>,
    /// Conversation for this request, including system messages.
    pub messages: Vec<Message>,
    pub signal: Option<AbortSignal>,
}

/// Physical model and thinking level for one request.
#[derive(Clone, Debug, PartialEq)]
pub struct ModelRoute {
    pub model: Model,
    pub thinking_level: ModelThinkingLevel,
    /// New router state, stored on the session branch unless it is `request.state` itself. Return
    /// `request.state` or undefined to keep the current state. Must be JSON-serializable. Ignored for
    /// `direct` requests.
    pub state: Option<Value>,
}

/// What a router rejects with.
pub type ModelRouteError = Box<dyn Error + Send + Sync>;

/// `route(request)` of a virtual model definition.
pub type ModelRouteFn = Arc<
    dyn Fn(ModelRouteRequest) -> BoxFuture<'static, Result<ModelRoute, ModelRouteError>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct VirtualModelDefinition {
    /// Provider the virtual model is listed under. May be a provider with physical models.
    pub provider: String,
    /// Model id. Must not be the id of a physical model of `provider`.
    pub id: String,
    pub name: String,
    /// Thinking levels offered for selection. Defaults to `["off"]`.
    pub thinking_levels: Option<Vec<ModelThinkingLevel>>,
    /// Limits shown before the first response. Afterwards, Pi uses the limits of the physical model
    /// that answered. Unset limits are unknown (0).
    pub context_window: Option<f64>,
    pub max_tokens: Option<f64>,
    /// Input types accepted for selection. Defaults to text and images; routed models without image support get placeholders.
    pub input: Option<Vec<ModelInputModality>>,
    /// Pick the physical model, which must have credentials, and thinking level for one request.
    pub route: ModelRouteFn,
}

impl std::fmt::Debug for VirtualModelDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VirtualModelDefinition")
            .field("provider", &self.provider)
            .field("id", &self.id)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Anything with an `api`: the argument of `isVirtualModel`.
pub trait HasApi {
    fn api_id(&self) -> &str;
}

impl HasApi for Model {
    fn api_id(&self) -> &str {
        &self.api
    }
}

impl HasApi for ImageModel {
    fn api_id(&self) -> &str {
        &self.api
    }
}

impl HasApi for ClassifierModel {
    fn api_id(&self) -> &str {
        &self.api
    }
}

impl HasApi for AnyModel {
    fn api_id(&self) -> &str {
        self.api()
    }
}

impl HasApi for AssistantMessage {
    fn api_id(&self) -> &str {
        &self.api
    }
}

/// Whether a model or message names a virtual model. Failed routing leaves the virtual model on its message.
pub fn is_virtual_model(model: &(impl HasApi + ?Sized)) -> bool {
    model.api_id() == VIRTUAL_MODEL_API
}

/// Latest successful response. Its model is physical: failed or aborted requests, including failed routing, are skipped.
pub fn find_latest_response(messages: &[Message]) -> Option<&AssistantMessage> {
    messages.iter().rev().find_map(|message| match message {
        Message::Assistant(message)
            if message.stop_reason != StopReason::Error
                && message.stop_reason != StopReason::Aborted =>
        {
            Some(message)
        }
        _ => None,
    })
}

/// The session entries this file reads (`SessionEntry` of session-manager.ts).
#[derive(Clone, Debug, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "entries hold their message by value as upstream does"
)]
pub enum SessionEntry {
    /// `{ type: "model_change", provider, modelId }`.
    ModelChange { provider: String, model_id: String },
    /// `{ type: "message", message }`.
    Message { message: Message },
    /// `{ type: "custom", customType, data }`.
    Custom {
        custom_type: String,
        data: Option<Value>,
    },
    /// Any other entry type.
    Other,
}

/// A model a session branch selects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchSelection {
    pub provider: String,
    pub model_id: String,
}

/// The model selection a session branch records. A virtual `model_change` holds until the next
/// `model_change`, because responses name the physical models it routed to. Otherwise the latest
/// physical response wins, as in sessions without virtual models. A virtual model that is no longer
/// registered does not hold, so the selection falls back to the physical model that answered last.
///
/// Only the last `model_change` can hold, so this looks up at most one model in the catalog.
pub fn get_branch_selection(
    branch: &[SessionEntry],
    get_model: impl Fn(&str, &str) -> Option<Model>,
) -> Option<BranchSelection> {
    for i in (0..branch.len()).rev() {
        match &branch[i] {
            SessionEntry::ModelChange { provider, model_id } => {
                return Some(BranchSelection {
                    provider: provider.clone(),
                    model_id: model_id.clone(),
                });
            }
            SessionEntry::Message {
                message: Message::Assistant(message),
            } if !is_virtual_model(message) => {
                let response = BranchSelection {
                    provider: message.provider.clone(),
                    model_id: message.model.clone(),
                };
                let change = find_last_model_change(branch, i);
                let model = change
                    .as_ref()
                    .and_then(|change| get_model(&change.provider, &change.model_id));
                return match (change, model) {
                    (Some(change), Some(model)) if is_virtual_model(&model) => Some(change),
                    _ => Some(response),
                };
            }
            _ => {}
        }
    }
    None
}

fn find_last_model_change(branch: &[SessionEntry], before: usize) -> Option<BranchSelection> {
    branch[..before].iter().rev().find_map(|entry| match entry {
        SessionEntry::ModelChange { provider, model_id } => Some(BranchSelection {
            provider: provider.clone(),
            model_id: model_id.clone(),
        }),
        _ => None,
    })
}

/// Latest router state a session branch stores for a virtual model.
pub fn get_virtual_model_state(
    branch: &[SessionEntry],
    provider: &str,
    model_id: &str,
) -> Option<Value> {
    for entry in branch.iter().rev() {
        let SessionEntry::Custom { custom_type, data } = entry else {
            continue;
        };
        if custom_type != VIRTUAL_MODEL_STATE_ENTRY {
            continue;
        }
        let Some(data) = data else { continue };
        if data.get("provider").and_then(Value::as_str) == Some(provider)
            && data.get("modelId").and_then(Value::as_str) == Some(model_id)
        {
            return data.get("state").cloned();
        }
    }
    None
}

/// Build the catalog entry of a virtual model.
pub fn create_virtual_model(definition: &VirtualModelDefinition) -> Model {
    let levels = definition
        .thinking_levels
        .clone()
        .unwrap_or_else(|| vec![ModelThinkingLevel::Off]);
    let mut thinking_level_map = ThinkingLevelMap::default();
    for level in THINKING_LEVELS {
        let value = if levels.contains(&level) {
            Some(level_name(level).to_owned())
        } else {
            None
        };
        let slot = match level {
            ModelThinkingLevel::Off => &mut thinking_level_map.off,
            ModelThinkingLevel::Minimal => &mut thinking_level_map.minimal,
            ModelThinkingLevel::Low => &mut thinking_level_map.low,
            ModelThinkingLevel::Medium => &mut thinking_level_map.medium,
            ModelThinkingLevel::High => &mut thinking_level_map.high,
            ModelThinkingLevel::Xhigh => &mut thinking_level_map.xhigh,
            ModelThinkingLevel::Max => &mut thinking_level_map.max,
        };
        *slot = Some(value);
    }
    Model {
        id: definition.id.clone(),
        name: definition.name.clone(),
        api: VIRTUAL_MODEL_API.to_owned(),
        provider: definition.provider.clone(),
        base_url: String::new(),
        reasoning: levels.iter().any(|level| *level != ModelThinkingLevel::Off),
        thinking_level_map: Some(thinking_level_map),
        input: definition
            .input
            .clone()
            .unwrap_or_else(|| vec![ModelInputModality::Text, ModelInputModality::Image]),
        cost: ModelCost::default(),
        context_window: definition.context_window.unwrap_or(0.0),
        max_tokens: definition.max_tokens.unwrap_or(0.0),
        ..Model::default()
    }
}

fn level_name(level: ModelThinkingLevel) -> &'static str {
    match level {
        ModelThinkingLevel::Off => "off",
        ModelThinkingLevel::Minimal => "minimal",
        ModelThinkingLevel::Low => "low",
        ModelThinkingLevel::Medium => "medium",
        ModelThinkingLevel::High => "high",
        ModelThinkingLevel::Xhigh => "xhigh",
        ModelThinkingLevel::Max => "max",
    }
}

/// Stream for a virtual model that was not routed, e.g. `stream()` with API-specific options.
fn unrouted_stream(model: &Model) -> AssistantMessageEventStream {
    let message = format!(
        "Virtual model {}/{} must be routed before streaming",
        model.provider, model.id
    );
    lazy_stream(model, async move { Err(message.into()) }, None, None)
}

fn physical_chat(models: Vec<Model>, ids: &[String]) -> Vec<Model> {
    models
        .into_iter()
        .filter(|model| !is_virtual_model(model) && !ids.contains(&model.id))
        .collect()
}

fn physical_all(models: Vec<AnyModel>, ids: &[String]) -> Vec<AnyModel> {
    models
        .into_iter()
        .filter(|model| {
            !is_virtual_model(model)
                && !(is_model_type(model, ModelType::Chat) && ids.iter().any(|id| id == model.id()))
        })
        .collect()
}

/// Add virtual models to a provider's catalog. Without a provider, the result is a keyless provider
/// that only lists the virtual models. A virtual model hides a physical chat model with the same id,
/// which a catalog refresh can add after registration. Availability follows the provider's auth.
pub fn with_virtual_models(
    provider_id: &str,
    provider: Option<Provider>,
    virtual_models: Vec<Model>,
) -> Provider {
    let Some(provider) = provider else {
        let listed = virtual_models.clone();
        return Provider {
            id: provider_id.to_owned(),
            name: provider_id.to_owned(),
            auth: ProviderAuth {
                api_key: Some(ApiKeyAuth {
                    name: "Virtual model".to_owned(),
                    login: None,
                    check: None,
                    resolve: Arc::new(|_input| {
                        async {
                            Ok(Some(AuthResult {
                                auth: ModelAuth::default(),
                                env: None,
                                source: Some("virtual".to_owned()),
                            }))
                        }
                        .boxed()
                    }),
                }),
                oauth: None,
            },
            get_models: Arc::new(move || listed.clone()),
            stream: Arc::new(|model, _context, _options| unrouted_stream(model)),
            stream_simple: Arc::new(|model, _context, _options| unrouted_stream(model)),
            ..Provider::default()
        };
    };
    let ids: Arc<Vec<String>> = Arc::new(
        virtual_models
            .iter()
            .map(|model| model.id.clone())
            .collect(),
    );
    let virtual_models = Arc::new(virtual_models);
    let base = Arc::new(provider.clone());

    let get_models = {
        let (base, ids, virtual_models) = (base.clone(), ids.clone(), virtual_models.clone());
        Arc::new(move || {
            let mut models = physical_chat((base.get_models)(), &ids);
            models.extend(virtual_models.iter().cloned());
            models
        })
    };
    let get_all_models = {
        let (base, ids, virtual_models) = (base.clone(), ids.clone(), virtual_models.clone());
        Arc::new(move || {
            let all = match &base.get_all_models {
                Some(get_all_models) => get_all_models(),
                None => (base.get_models)()
                    .into_iter()
                    .map(AnyModel::Chat)
                    .collect(),
            };
            let mut models = physical_all(all, &ids);
            models.extend(virtual_models.iter().cloned().map(AnyModel::Chat));
            models
        })
    };
    let filter_models = {
        let (filter_models, ids) = (provider.filter_models.clone(), ids.clone());
        Arc::new(
            move |models: &[Model], credential: Option<&pi_ai::auth::types::Credential>| {
                let real = physical_chat(models.to_vec(), &ids);
                let mut result = match &filter_models {
                    Some(filter_models) => filter_models(&real, credential),
                    None => real,
                };
                result.extend(
                    models
                        .iter()
                        .filter(|model| is_virtual_model(*model))
                        .cloned(),
                );
                result
            },
        )
    };
    let filter_all_models = provider.filter_all_models.clone().map(|filter_all_models| {
        let ids = ids.clone();
        Arc::new(
            move |models: &[AnyModel], credential: Option<&pi_ai::auth::types::Credential>| {
                let mut result =
                    filter_all_models(&physical_all(models.to_vec(), &ids), credential);
                result.extend(
                    models
                        .iter()
                        .filter(|model| is_virtual_model(*model))
                        .cloned(),
                );
                result
            },
        ) as pi_ai::models::FilterAllModelsFn
    });
    let stream = {
        let base = base.clone();
        Arc::new(
            move |model: &Model, context: &_, options| -> AssistantMessageEventStream {
                if is_virtual_model(model) {
                    unrouted_stream(model)
                } else {
                    (base.stream)(model, context, options)
                }
            },
        )
    };
    let stream_simple = {
        let base = base.clone();
        Arc::new(
            move |model: &Model, context: &_, options| -> AssistantMessageEventStream {
                if is_virtual_model(model) {
                    unrouted_stream(model)
                } else {
                    (base.stream_simple)(model, context, options)
                }
            },
        )
    };
    Provider {
        get_models,
        get_all_models: Some(get_all_models),
        filter_models: Some(filter_models),
        filter_all_models,
        stream,
        stream_simple,
        ..provider
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_ai::auth::types::AuthOperationOptions;
    use pi_ai::models::{CreateModelsOptions, create_models};

    fn definition(levels: Option<Vec<ModelThinkingLevel>>) -> VirtualModelDefinition {
        VirtualModelDefinition {
            provider: "router".into(),
            id: "auto".into(),
            name: "Auto".into(),
            thinking_levels: levels,
            context_window: None,
            max_tokens: Some(1000.0),
            input: None,
            route: Arc::new(|_request| async { Err("unused".into()) }.boxed()),
        }
    }

    fn assistant(provider: &str, model: &str, api: &str, stop_reason: StopReason) -> Message {
        Message::Assistant(AssistantMessage {
            provider: provider.into(),
            model: model.into(),
            api: api.into(),
            stop_reason,
            ..AssistantMessage::default()
        })
    }

    #[test]
    fn creates_the_catalog_entry() {
        let model = create_virtual_model(&definition(Some(vec![
            ModelThinkingLevel::Off,
            ModelThinkingLevel::High,
        ])));
        assert!(is_virtual_model(&model));
        assert!(model.reasoning);
        assert_eq!(model.context_window, 0.0);
        assert_eq!(model.max_tokens, 1000.0);
        let json = serde_json::to_value(&model).unwrap();
        assert_eq!(
            json["thinkingLevelMap"],
            serde_json::json!({
                "off": "off", "minimal": null, "low": null, "medium": null,
                "high": "high", "xhigh": null, "max": null
            })
        );
        assert_eq!(json["input"], serde_json::json!(["text", "image"]));
        assert!(!create_virtual_model(&definition(None)).reasoning);
    }

    #[test]
    fn finds_the_latest_successful_response_and_the_branch_selection() {
        let messages = vec![
            assistant("a", "one", "x", StopReason::Stop),
            assistant("a", "two", "x", StopReason::Error),
        ];
        assert_eq!(find_latest_response(&messages).unwrap().model, "one");

        let virtual_model = create_virtual_model(&definition(None));
        let lookup = |provider: &str, id: &str| {
            (provider == "router" && id == "auto").then(|| virtual_model.clone())
        };
        let change = SessionEntry::ModelChange {
            provider: "router".into(),
            model_id: "auto".into(),
        };
        let response = SessionEntry::Message {
            message: assistant("a", "one", "x", StopReason::Stop),
        };
        let selection = get_branch_selection(&[change.clone(), response.clone()], lookup).unwrap();
        assert_eq!(selection.provider, "router");

        let physical_change = SessionEntry::ModelChange {
            provider: "b".into(),
            model_id: "m".into(),
        };
        let selection = get_branch_selection(&[physical_change, response.clone()], lookup).unwrap();
        assert_eq!(
            (selection.provider.as_str(), selection.model_id.as_str()),
            ("a", "one")
        );
        assert_eq!(get_branch_selection(&[], lookup), None);

        let state = SessionEntry::Custom {
            custom_type: VIRTUAL_MODEL_STATE_ENTRY.into(),
            data: Some(
                serde_json::json!({ "provider": "router", "modelId": "auto", "state": { "n": 1 } }),
            ),
        };
        assert_eq!(
            get_virtual_model_state(&[state, response], "router", "auto"),
            Some(serde_json::json!({ "n": 1 }))
        );
    }

    #[tokio::test]
    async fn a_provider_of_only_virtual_models_needs_no_credentials() {
        let virtual_model = create_virtual_model(&definition(None));
        let provider = with_virtual_models("router", None, vec![virtual_model.clone()]);
        let models = create_models(Some(CreateModelsOptions::default()));
        models.set_provider(provider);
        let check = models
            .check_auth("router", AuthOperationOptions::default())
            .await
            .unwrap();
        assert!(check.is_some());
        assert_eq!(
            models.get_models(Some("router")),
            vec![virtual_model.clone()]
        );
        let context = pi_ai::types::Context::default();
        let result = models.complete(&virtual_model, &context, None).await;
        assert_eq!(result.stop_reason, StopReason::Error);
        assert_eq!(
            result.error_message.as_deref(),
            Some("Virtual model router/auto must be routed before streaming")
        );
    }
}
