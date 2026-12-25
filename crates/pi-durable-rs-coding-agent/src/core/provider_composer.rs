//! - The API provider registry that `getApiProvider` reads is below ([`register_api_provider`], [`get_api_provider`],
//!   [`unregister_api_providers`]). It starts with the built-in APIs ([`register_built_in_api_providers`]).
//! - `OAuthLoginCallbacks` and its prompt types are defined below. `OAuthPrompt.allowEmpty` has no field in pi-ai's
//!   text prompt, so it is dropped when a prompt is passed on, and an `OAuthSelectOption` becomes an option without
//!   description.
//! - A function that throws is one that returns `Err(ProviderComposeError)` with the same message.
//! - A composed provider's `getModels()` and `getAllModels()` cannot fail in Rust: they return no models where
//!   the TypeScript pi throws, which `Models` treats as having no models.
//! - Spreads of model fields that are structs (`inputLimits`, `compat`, `samplingParams`) merge their JSON objects.
//! - The refreshed extension models are validated before `publish`, not inside its `update`, since a pi-ai update
//!   cannot fail. A refresh with an invalid list rejects without publishing.
//! - `streamSimple` of an extension receives the `StreamOptions` part of the options `stream()` gets; the
//!   API-specific extra options have no place in `SimpleStreamOptions`.

use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::{IndexMap, IndexSet};
use parking_lot::RwLock;
use pi_durable_rs_ai::auth::types::{
    ApiKeyAuth, ApiKeyAuthInput, ApiKeyCredential, AuthCheck, AuthContext, AuthError, AuthEvent,
    AuthPrompt, AuthPromptKind, AuthResult, AuthSelectOption, AuthType, Credential, ModelAuth,
    OAuthAuth, OAuthCredentials, ProviderAuth, ProviderAuthInteraction,
};
use pi_durable_rs_ai::classifier_api_registry::get_classifier_api_provider;
use pi_durable_rs_ai::images_api_registry::{
    ImagesApiProvider, ImagesError, get_images_api_provider,
};
use pi_durable_rs_ai::models::{
    GetDefaultModelIdFn, ModelsPublication, Provider, RefreshModelsContext,
};
use pi_durable_rs_ai::types::{
    AnyModel, Api, AssistantImages, AssistantMessageEventStream, BaseModel, ChatModelType,
    ClassifierModel, ClassifierModelType, ImageModel, ImageModelOutput, ImageModelType,
    ImagesContext, ImagesOptions, JsonObject, KNOWN_CLASSIFIER_APIS, KNOWN_IMAGE_APIS, Model,
    ModelCost, ModelInputLimits, ModelInputModality, ModelPromptCache, ModelType,
    ProviderClassifier, ProviderEnv, ProviderError, ProviderHeaders, ProviderImages,
    ProviderImagesOptions, ProviderStreamOptions, ProviderStreams, SamplingParams,
    SamplingParamsByThinkingLevel, SimpleStreamOptions, StreamFunction, ThinkingLevelMap,
    TranscriptContext,
};
use pi_durable_rs_ai::utils::event_stream::{LazySource, lazy_stream};
use pi_durable_rs_ai::utils::model_operations::{
    classifier_error_result, image_error_result, is_model_type,
};
use pi_durable_rs_js::abort::AbortSignal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::core::model_config::{
    ModelConfig, ModelsJsonChatModel, ModelsJsonClassifierModel, ModelsJsonClassifierModelOverride,
    ModelsJsonImageModel, ModelsJsonImageModelOverride, ModelsJsonModel, ModelsJsonModelOverride,
    ModelsJsonOAuth, ModelsJsonProvider, PartialModelCost,
};
use crate::core::resolve_config_value::{
    clear_config_value_cache, get_config_value_env_var_names, is_command_config_value,
    is_config_value_configured, resolve_config_value_or_throw, resolve_headers_or_throw,
};

/// An error a composition step throws: `new Error(message)`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ProviderComposeError(pub String);

fn compose_error(message: impl Into<String>) -> ProviderComposeError {
    ProviderComposeError(message.into())
}

// The API provider registry of the legacy global API, which `getApiProvider` reads.

/// `ApiStreamFunction` and `ApiStreamSimpleFunction`: a stream function that throws
/// (`Err`) on a model of another API.
pub type ApiStreamFunction<TOptions> = Arc<
    dyn Fn(
            &Model,
            &TranscriptContext,
            Option<TOptions>,
        ) -> Result<AssistantMessageEventStream, ProviderComposeError>
        + Send
        + Sync,
>;

/// `ApiProvider`: the stream implementation of an API.
#[derive(Clone)]
pub struct ApiProvider {
    pub api: Api,
    pub stream: StreamFunction<ProviderStreamOptions>,
    pub stream_simple: StreamFunction<SimpleStreamOptions>,
}

/// `ApiProviderInternal`: a registered API provider, whose functions check the model's API.
#[derive(Clone)]
pub struct ApiProviderInternal {
    pub api: Api,
    pub stream: ApiStreamFunction<ProviderStreamOptions>,
    pub stream_simple: ApiStreamFunction<SimpleStreamOptions>,
}

/// `RegisteredApiProvider`.
struct RegisteredApiProvider {
    provider: ApiProviderInternal,
    source_id: Option<String>,
}

/// `apiProviderRegistry`: a `Map`, so an `IndexMap` that keeps the order of first registration.
///
/// Its first use registers the built-in APIs, so the registry holds them before anything reads it.
static API_PROVIDER_REGISTRY: LazyLock<RwLock<IndexMap<String, RegisteredApiProvider>>> =
    LazyLock::new(|| {
        let mut registry = IndexMap::new();
        register_built_in_api_providers_in(&mut registry);
        RwLock::new(registry)
    });

/// `wrapStream`.
fn wrap_stream<TOptions: 'static>(
    api: Api,
    stream: StreamFunction<TOptions>,
) -> ApiStreamFunction<TOptions> {
    Arc::new(move |model, context, options| {
        if model.api != api {
            return Err(compose_error(format!(
                "Mismatched api: {} expected {api}",
                model.api
            )));
        }
        Ok(stream(model, context, options))
    })
}

/// `wrapStreamSimple`.
fn wrap_stream_simple(
    api: Api,
    stream_simple: StreamFunction<SimpleStreamOptions>,
) -> ApiStreamFunction<SimpleStreamOptions> {
    wrap_stream(api, stream_simple)
}

/// `registerApiProvider`.
pub fn register_api_provider(provider: ApiProvider, source_id: Option<&str>) {
    register_api_provider_in(&mut API_PROVIDER_REGISTRY.write(), provider, source_id);
}

/// `registerApiProvider` on a registry the caller holds, which the registry's initializer needs before
/// `API_PROVIDER_REGISTRY` exists.
fn register_api_provider_in(
    registry: &mut IndexMap<String, RegisteredApiProvider>,
    provider: ApiProvider,
    source_id: Option<&str>,
) {
    let registered = RegisteredApiProvider {
        provider: ApiProviderInternal {
            api: provider.api.clone(),
            stream: wrap_stream(provider.api.clone(), provider.stream),
            stream_simple: wrap_stream_simple(provider.api.clone(), provider.stream_simple),
        },
        source_id: source_id.map(str::to_owned),
    };
    registry.insert(provider.api, registered);
}

/// `getApiProvider`.
pub fn get_api_provider(api: &str) -> Option<ApiProviderInternal> {
    API_PROVIDER_REGISTRY
        .read()
        .get(api)
        .map(|entry| entry.provider.clone())
}

/// `getApiProviders`.
pub fn get_api_providers() -> Vec<ApiProviderInternal> {
    API_PROVIDER_REGISTRY
        .read()
        .values()
        .map(|entry| entry.provider.clone())
        .collect()
}

/// `unregisterApiProviders`: remove every API provider registered with `source_id`.
pub fn unregister_api_providers(source_id: &str) {
    API_PROVIDER_REGISTRY
        .write()
        .retain(|_, entry| entry.source_id.as_deref() != Some(source_id));
}

/// `BUILTIN_APIS`, the built-in APIs in registration order.
fn builtin_apis() -> [(Api, ProviderStreams); 2] {
    [
        (
            "anthropic-messages".to_owned(),
            pi_durable_rs_ai::providers::anthropic::anthropic_messages_api(None),
        ),
        (
            "openai-codex-responses".to_owned(),
            pi_durable_rs_ai::providers::openai_codex::open_ai_codex_responses_api(),
        ),
    ]
}

/// `registerBuiltInApiProviders`: registers the builtin API implementations into the api-registry without clobbering
/// existing entries, since an extension may already have registered an override for a builtin api id.
pub fn register_built_in_api_providers() {
    register_built_in_api_providers_in(&mut API_PROVIDER_REGISTRY.write());
}

fn register_built_in_api_providers_in(registry: &mut IndexMap<String, RegisteredApiProvider>) {
    for (api, streams) in builtin_apis() {
        if !registry.contains_key(&api) {
            register_api_provider_in(
                registry,
                ApiProvider {
                    api,
                    stream: streams.stream,
                    stream_simple: streams.stream_simple,
                },
                None,
            );
        }
    }
}

/// `OAuthPrompt`.
///
/// Legacy extension OAuth prompt.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthPrompt {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub placeholder: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_empty: Option<bool>,
}

/// `OAuthAuthInfo`.
///
/// Legacy extension OAuth authorization link.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OAuthAuthInfo {
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

/// `OAuthDeviceCodeInfo`.
///
/// Legacy extension OAuth device-code notification.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthDeviceCodeInfo {
    pub user_code: String,
    pub verification_uri: String,
    /// Offer best-effort browser opening on user confirmation. Defaults to true; clients may ignore it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_browser_on_confirm: Option<bool>,
    /// Offer copying of userCode on user confirmation, replacing the clipboard. Defaults to true.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub copy_code_on_confirm: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_in_seconds: Option<f64>,
}

/// `OAuthSelectOption`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OAuthSelectOption {
    pub id: String,
    pub label: String,
}

/// `OAuthSelectPrompt`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OAuthSelectPrompt {
    pub message: String,
    pub options: Vec<OAuthSelectOption>,
}

pub type OAuthPromptCallback =
    Arc<dyn Fn(OAuthPrompt) -> BoxFuture<'static, Result<String, AuthError>> + Send + Sync>;
pub type OAuthManualCodeCallback =
    Arc<dyn Fn() -> BoxFuture<'static, Result<String, AuthError>> + Send + Sync>;
pub type OAuthSelectCallback = Arc<
    dyn Fn(OAuthSelectPrompt) -> BoxFuture<'static, Result<Option<String>, AuthError>>
        + Send
        + Sync,
>;

/// `OAuthLoginCallbacks`.
///
/// Callback surface retained only for coding-agent extension compatibility.
#[derive(Clone)]
pub struct OAuthLoginCallbacks {
    pub on_auth: Arc<dyn Fn(OAuthAuthInfo) + Send + Sync>,
    pub on_device_code: Arc<dyn Fn(OAuthDeviceCodeInfo) + Send + Sync>,
    pub on_prompt: OAuthPromptCallback,
    pub on_progress: Option<Arc<dyn Fn(String) + Send + Sync>>,
    pub on_manual_code_input: Option<OAuthManualCodeCallback>,
    pub on_select: OAuthSelectCallback,
    pub signal: Option<AbortSignal>,
}

pub type ExtensionOAuthLoginFn = Arc<
    dyn Fn(OAuthLoginCallbacks) -> BoxFuture<'static, Result<OAuthCredentials, AuthError>>
        + Send
        + Sync,
>;
pub type ExtensionOAuthRefreshFn = Arc<
    dyn Fn(OAuthCredentials, AbortSignal) -> BoxFuture<'static, Result<OAuthCredentials, AuthError>>
        + Send
        + Sync,
>;
pub type ExtensionModifyModelsFn =
    Arc<dyn Fn(Vec<Model>, &OAuthCredentials) -> Vec<Model> + Send + Sync>;

#[derive(Clone)]
pub struct ExtensionOAuthConfig {
    pub name: String,
    /// Whether access through this auth method is backed by a provider subscription.
    pub is_subscription: Option<bool>,
    /// Deprecated: retained for extension source compatibility; ignored by canonical auth flows.
    pub uses_callback_server: Option<bool>,
    pub login: ExtensionOAuthLoginFn,
    pub refresh_token: ExtensionOAuthRefreshFn,
    pub get_api_key: Arc<dyn Fn(&OAuthCredentials) -> String + Send + Sync>,
    pub modify_models: Option<ExtensionModifyModelsFn>,
}

impl std::fmt::Debug for ExtensionOAuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtensionOAuthConfig")
            .field("name", &self.name)
            .field("is_subscription", &self.is_subscription)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderChatModelConfig {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<Api>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    pub input: Vec<ModelInputModality>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    pub cost: ModelCost,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    /// Place among similar matches in model lists and fuzzy lookups, on one scale across all providers.
    /// Lower sorts first; unset is 0.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank: Option<f64>,
    /// Short note that model lists show next to the model and search.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r#type: Option<ChatModelType>,
    pub reasoning: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_level_map: Option<ThinkingLevelMap>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<ModelPromptCache>,
    pub context_window: f64,
    pub max_tokens: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_params: Option<SamplingParams>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_params_by_thinking_level: Option<SamplingParamsByThinkingLevel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderImageModelConfig {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<Api>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    pub input: Vec<ModelInputModality>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    pub cost: ModelCost,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    /// Place among similar matches in model lists and fuzzy lookups, on one scale across all providers.
    /// Lower sorts first; unset is 0.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank: Option<f64>,
    /// Short note that model lists show next to the model and search.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub r#type: ImageModelType,
    pub output: Vec<ImageModelOutput>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderClassifierModelConfig {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<Api>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    pub input: Vec<ModelInputModality>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    pub cost: ModelCost,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    /// Place among similar matches in model lists and fuzzy lookups, on one scale across all providers.
    /// Lower sorts first; unset is 0.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank: Option<f64>,
    /// Short note that model lists show next to the model and search.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub r#type: ClassifierModelType,
    pub context_window: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
}

#[allow(
    clippy::large_enum_variant,
    reason = "model configs are passed by value"
)]
#[derive(Clone, Debug, PartialEq)]
pub enum ProviderModelConfig {
    Chat(ProviderChatModelConfig),
    Image(ProviderImageModelConfig),
    Classifier(ProviderClassifierModelConfig),
}

impl ProviderModelConfig {
    /// `definition.type ?? "chat"`.
    pub fn model_type(&self) -> ModelType {
        match self {
            Self::Chat(_) => ModelType::Chat,
            Self::Image(_) => ModelType::Image,
            Self::Classifier(_) => ModelType::Classifier,
        }
    }

    pub fn id(&self) -> &str {
        match self {
            Self::Chat(model) => &model.id,
            Self::Image(model) => &model.id,
            Self::Classifier(model) => &model.id,
        }
    }

    pub fn api(&self) -> Option<&str> {
        match self {
            Self::Chat(model) => model.api.as_deref(),
            Self::Image(model) => model.api.as_deref(),
            Self::Classifier(model) => model.api.as_deref(),
        }
    }

    pub fn base_url(&self) -> Option<&str> {
        match self {
            Self::Chat(model) => model.base_url.as_deref(),
            Self::Image(model) => model.base_url.as_deref(),
            Self::Classifier(model) => model.base_url.as_deref(),
        }
    }

    pub fn headers(&self) -> Option<&IndexMap<String, String>> {
        match self {
            Self::Chat(model) => model.headers.as_ref(),
            Self::Image(model) => model.headers.as_ref(),
            Self::Classifier(model) => model.headers.as_ref(),
        }
    }

    fn to_json(&self) -> JsonObject {
        let value = match self {
            Self::Chat(model) => serde_json::to_value(model),
            Self::Image(model) => serde_json::to_value(model),
            Self::Classifier(model) => serde_json::to_value(model),
        };
        match value {
            Ok(Value::Object(object)) => object,
            _ => JsonObject::new(),
        }
    }
}

impl Serialize for ProviderModelConfig {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Chat(model) => model.serialize(serializer),
            Self::Image(model) => model.serialize(serializer),
            Self::Classifier(model) => model.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ProviderModelConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = Value::deserialize(deserializer)?;
        let result = match value.get("type").and_then(Value::as_str) {
            None | Some("chat") => pi_durable_rs_js::from_value(value).map(Self::Chat),
            Some("image") => pi_durable_rs_js::from_value(value).map(Self::Image),
            Some("classifier") => pi_durable_rs_js::from_value(value).map(Self::Classifier),
            Some(other) => return Err(D::Error::custom(format!("unknown model type {other:?}"))),
        };
        result.map_err(D::Error::custom)
    }
}

pub type ExtensionRefreshModelsFn = Arc<
    dyn Fn(
            RefreshModelsContext,
        ) -> BoxFuture<'static, Result<Vec<ProviderModelConfig>, ProviderError>>
        + Send
        + Sync,
>;

/// Input type for the extension registerProvider API.
#[derive(Clone, Default)]
pub struct ProviderConfigInput {
    pub name: Option<String>,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    pub api: Option<Api>,
    pub stream_simple: Option<StreamFunction<SimpleStreamOptions>>,
    pub images: Option<IndexMap<String, ProviderImages>>,
    pub classifiers: Option<IndexMap<String, ProviderClassifier>>,
    pub headers: Option<IndexMap<String, String>>,
    pub auth_header: Option<bool>,
    pub oauth: Option<ExtensionOAuthConfig>,
    pub models: Option<Vec<ProviderModelConfig>>,
    pub refresh_models: Option<ExtensionRefreshModelsFn>,
    /// Optional synchronous getter returning this provider's recommended default chat model id.
    /// Dynamic providers typically populate this in memory during `refresh_models`.
    pub get_default_model_id: Option<GetDefaultModelIdFn>,
}

impl std::fmt::Debug for ProviderConfigInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderConfigInput")
            .field("name", &self.name)
            .field("base_url", &self.base_url)
            .field("api", &self.api)
            .field("models", &self.models)
            .finish_non_exhaustive()
    }
}

/// Where a provider's auth comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthStatusSource {
    Stored,
    Runtime,
    Environment,
    Fallback,
    ModelsJsonKey,
    ModelsJsonCommand,
}

/// Whether and how a provider has auth. `configured: false` with `source: "stored"` is a stored credential that does not resolve.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthStatus {
    pub configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<AuthStatusSource>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

pub fn clear_api_key_cache() {
    clear_config_value_cache();
}

/// A string that is set and not empty: JavaScript's truthiness of `string | undefined`.
fn truthy(value: Option<&str>) -> Option<&str> {
    value.filter(|value| !value.is_empty())
}

/// A provider's models, or what its `getModels()` threw, with the same message.
fn get_all_provider_models(
    provider: Option<&Provider>,
) -> Result<Vec<AnyModel>, ProviderComposeError> {
    match provider {
        Some(provider) => provider
            .all_models()
            .map_err(|error| compose_error(error.to_string())),
        None => Ok(Vec::new()),
    }
}

/// `{ ...value }` of a JSON value: an object's entries, an array's or a string's by index, nothing for the rest.
fn spread_into(target: &mut JsonObject, value: Option<&Value>) {
    match value {
        Some(Value::Object(object)) => {
            for (key, value) in object {
                target.insert(key.clone(), value.clone());
            }
        }
        Some(Value::Array(items)) => {
            for (index, value) in items.iter().enumerate() {
                target.insert(index.to_string(), value.clone());
            }
        }
        Some(Value::String(text)) => {
            for (index, unit) in text.chars().enumerate() {
                target.insert(index.to_string(), Value::String(unit.to_string()));
            }
        }
        _ => {}
    }
}

fn is_js_object(value: Option<&Value>) -> bool {
    matches!(value, Some(Value::Object(_) | Value::Array(_)))
}

fn merge_compat(base: Option<&JsonObject>, override_: Option<&JsonObject>) -> Option<JsonObject> {
    let Some(override_) = override_ else {
        return base.cloned();
    };
    let mut merged = base.cloned().unwrap_or_default();
    for (key, value) in override_ {
        merged.insert(key.clone(), value.clone());
    }
    for key in [
        "openRouterRouting",
        "vercelGatewayRouting",
        "chatTemplateKwargs",
        "chatTemplateArgs",
    ] {
        let base_value = base.and_then(|base| base.get(key));
        let override_value = override_.get(key);
        if is_js_object(base_value) || is_js_object(override_value) {
            let mut nested = JsonObject::new();
            spread_into(&mut nested, base_value);
            spread_into(&mut nested, override_value);
            merged.insert(key.to_owned(), Value::Object(nested));
        }
    }
    Some(merged)
}

fn to_json_object<T: Serialize>(value: Option<&T>) -> Option<JsonObject> {
    match serde_json::to_value(value?) {
        Ok(Value::Object(object)) => Some(object),
        _ => None,
    }
}

fn merge_input_limits(
    base: Option<&ModelInputLimits>,
    override_: Option<&ModelInputLimits>,
) -> Option<ModelInputLimits> {
    let Some(override_) = override_ else {
        return base.cloned();
    };
    let base_json = to_json_object(base);
    let override_json = to_json_object(Some(override_)).unwrap_or_default();
    let mut merged = base_json.clone().unwrap_or_default();
    for (key, value) in &override_json {
        merged.insert(key.clone(), value.clone());
    }
    let base_images = base_json.as_ref().and_then(|base| base.get("images"));
    match override_json.get("images") {
        Some(override_images) => {
            let mut images = JsonObject::new();
            spread_into(&mut images, base_images);
            spread_into(&mut images, Some(override_images));
            let base_resize = base_images.and_then(|images| images.get("resize"));
            match override_images.get("resize") {
                Some(override_resize) => {
                    let mut resize = JsonObject::new();
                    spread_into(&mut resize, base_resize);
                    spread_into(&mut resize, Some(override_resize));
                    images.insert("resize".to_owned(), Value::Object(resize));
                }
                None => match base_resize {
                    Some(base_resize) => {
                        images.insert("resize".to_owned(), base_resize.clone());
                    }
                    None => {
                        images.shift_remove("resize");
                    }
                },
            }
            merged.insert("images".to_owned(), Value::Object(images));
        }
        None => match base_images {
            Some(base_images) => {
                merged.insert("images".to_owned(), base_images.clone());
            }
            None => {
                merged.shift_remove("images");
            }
        },
    }
    pi_durable_rs_js::from_value(Value::Object(merged)).ok()
}

fn merge_sampling_params_by_thinking_level(
    base: Option<&SamplingParamsByThinkingLevel>,
    override_: Option<&SamplingParamsByThinkingLevel>,
) -> Option<SamplingParamsByThinkingLevel> {
    let Some(override_) = override_ else {
        return base.cloned();
    };
    let mut merged = base.cloned().unwrap_or_default();
    for level in pi_durable_rs_ai::providers::model_schema::MODEL_THINKING_LEVELS {
        if let Some(params) = override_.get(&level) {
            let mut level_params = base
                .and_then(|base| base.get(&level))
                .cloned()
                .unwrap_or_default();
            for (key, value) in params {
                level_params.insert(key.clone(), value.clone());
            }
            merged.insert(level, level_params);
        }
    }
    Some(merged)
}

fn merge_thinking_level_map(
    base: Option<&ThinkingLevelMap>,
    override_: &ThinkingLevelMap,
) -> ThinkingLevelMap {
    let base = base.cloned().unwrap_or_default();
    ThinkingLevelMap {
        off: override_.off.clone().or(base.off),
        minimal: override_.minimal.clone().or(base.minimal),
        low: override_.low.clone().or(base.low),
        medium: override_.medium.clone().or(base.medium),
        high: override_.high.clone().or(base.high),
        xhigh: override_.xhigh.clone().or(base.xhigh),
        max: override_.max.clone().or(base.max),
    }
}

/// Applies the override for `model` from the map of its type: `modelOverrides` for chat models,
/// `imageModelOverrides` and `classifierModelOverrides` for the others.
fn apply_model_overrides(model: AnyModel, config: Option<&ModelsJsonProvider>) -> AnyModel {
    let Some(config) = config else {
        return model;
    };
    match model {
        AnyModel::Chat(chat) => match config
            .model_overrides
            .as_ref()
            .and_then(|overrides| overrides.get(&chat.id))
        {
            Some(override_) => AnyModel::Chat(apply_model_override(&chat, override_)),
            None => AnyModel::Chat(chat),
        },
        AnyModel::Image(image) => match config
            .image_model_overrides
            .as_ref()
            .and_then(|overrides| overrides.get(&image.id))
        {
            Some(override_) => AnyModel::Image(apply_image_model_override(&image, override_)),
            None => AnyModel::Image(image),
        },
        AnyModel::Classifier(classifier) => match config
            .classifier_model_overrides
            .as_ref()
            .and_then(|overrides| overrides.get(&classifier.id))
        {
            Some(override_) => {
                AnyModel::Classifier(apply_classifier_model_override(&classifier, override_))
            }
            None => AnyModel::Classifier(classifier),
        },
    }
}

/// An override's cost over a model's, rate by rate.
fn override_cost(cost: &ModelCost, override_: Option<&PartialModelCost>) -> ModelCost {
    match override_ {
        Some(override_) => ModelCost {
            input: override_.input.unwrap_or(cost.input),
            output: override_.output.unwrap_or(cost.output),
            cache_read: override_.cache_read.unwrap_or(cost.cache_read),
            cache_write: override_.cache_write.unwrap_or(cost.cache_write),
            image_output: override_.image_output.or(cost.image_output),
            tiers: override_.tiers.clone().or_else(|| cost.tiers.clone()),
        },
        None => cost.clone(),
    }
}

/// `override_`'s keys over `base`'s.
fn spread_objects(base: Option<&JsonObject>, override_: &JsonObject) -> JsonObject {
    let mut merged = base.cloned().unwrap_or_default();
    merged.extend(override_.clone());
    merged
}

fn apply_image_model_override(
    model: &ImageModel,
    override_: &ModelsJsonImageModelOverride,
) -> ImageModel {
    ImageModel {
        name: override_.name.clone().unwrap_or_else(|| model.name.clone()),
        input: override_
            .input
            .clone()
            .unwrap_or_else(|| model.input.clone()),
        input_limits: merge_input_limits(
            model.input_limits.as_ref(),
            override_.input_limits.as_ref(),
        ),
        cost: override_cost(&model.cost, override_.cost.as_ref()),
        output: override_
            .output
            .clone()
            .unwrap_or_else(|| model.output.clone()),
        ..model.clone()
    }
}

fn apply_classifier_model_override(
    model: &ClassifierModel,
    override_: &ModelsJsonClassifierModelOverride,
) -> ClassifierModel {
    ClassifierModel {
        name: override_.name.clone().unwrap_or_else(|| model.name.clone()),
        input: override_
            .input
            .clone()
            .unwrap_or_else(|| model.input.clone()),
        input_limits: merge_input_limits(
            model.input_limits.as_ref(),
            override_.input_limits.as_ref(),
        ),
        cost: override_cost(&model.cost, override_.cost.as_ref()),
        context_window: override_.context_window.unwrap_or(model.context_window),
        compat: match &override_.compat {
            Some(compat) => Some(spread_objects(model.compat.as_ref(), compat)),
            None => model.compat.clone(),
        },
        ..model.clone()
    }
}

fn apply_model_override(model: &Model, override_: &ModelsJsonModelOverride) -> Model {
    Model {
        name: override_.name.clone().unwrap_or_else(|| model.name.clone()),
        input: override_
            .input
            .clone()
            .unwrap_or_else(|| model.input.clone()),
        input_limits: merge_input_limits(
            model.input_limits.as_ref(),
            override_.input_limits.as_ref(),
        ),
        cost: override_cost(&model.cost, override_.cost.as_ref()),
        reasoning: override_.reasoning.unwrap_or(model.reasoning),
        thinking_level_map: match &override_.thinking_level_map {
            Some(map) => Some(merge_thinking_level_map(
                model.thinking_level_map.as_ref(),
                map,
            )),
            None => model.thinking_level_map.clone(),
        },
        prompt_cache: match &override_.prompt_cache {
            Some(prompt_cache) => {
                let base = model.prompt_cache.clone().unwrap_or_default();
                Some(ModelPromptCache {
                    short: prompt_cache.short.or(base.short),
                    long: prompt_cache.long.or(base.long),
                })
            }
            None => model.prompt_cache.clone(),
        },
        context_window: override_.context_window.unwrap_or(model.context_window),
        max_tokens: override_.max_tokens.unwrap_or(model.max_tokens),
        sampling_params: match &override_.sampling_params {
            Some(params) => {
                let mut merged = model.sampling_params.clone().unwrap_or_default();
                for (key, value) in params {
                    merged.insert(key.clone(), value.clone());
                }
                Some(merged)
            }
            None => model.sampling_params.clone(),
        },
        sampling_params_by_thinking_level: merge_sampling_params_by_thinking_level(
            model.sampling_params_by_thinking_level.as_ref(),
            override_.sampling_params_by_thinking_level.as_ref(),
        ),
        compat: merge_compat(model.compat.as_ref(), override_.compat.as_ref()),
        ..model.clone()
    }
}

/// Builds the model a models entry declares. `models` are the provider's models so far, for defaults.
fn model_from_json(
    provider_id: &str,
    definition: &ModelsJsonModel,
    provider_config: &ModelsJsonProvider,
    models: &[AnyModel],
    extension: Option<&ProviderConfigInput>,
) -> Result<AnyModel, ProviderComposeError> {
    match definition {
        ModelsJsonModel::Chat(definition) => {
            chat_model_from_json(provider_id, definition, provider_config, models, extension)
                .map(AnyModel::Chat)
        }
        ModelsJsonModel::Image(image) => {
            let endpoint =
                non_chat_endpoint(provider_id, definition, provider_config, models, extension)?;
            Ok(AnyModel::Image(image_model_from_json(
                provider_id,
                image,
                endpoint,
            )))
        }
        ModelsJsonModel::Classifier(classifier) => {
            let endpoint =
                non_chat_endpoint(provider_id, definition, provider_config, models, extension)?;
            Ok(AnyModel::Classifier(classifier_model_from_json(
                provider_id,
                classifier,
                provider_config,
                endpoint,
            )))
        }
    }
}

fn chat_model_from_json(
    provider_id: &str,
    definition: &ModelsJsonChatModel,
    provider_config: &ModelsJsonProvider,
    models: &[AnyModel],
    extension: Option<&ProviderConfigInput>,
) -> Result<Model, ProviderComposeError> {
    let defaults = match find_model_defaults(
        models,
        ModelType::Chat,
        &definition.id,
        definition.api.as_deref().or(provider_config.api.as_deref()),
    ) {
        Some(AnyModel::Chat(model)) => Some(model),
        _ => None,
    };
    let api = truthy(definition.api.as_deref())
        .or(truthy(provider_config.api.as_deref()))
        .or(defaults.and_then(|defaults| truthy(Some(&defaults.api))));
    let Some(api) = api else {
        return Err(compose_error(format!(
            "Provider {provider_id}, model {}: no \"api\" specified. Set at provider or model level.",
            definition.id
        )));
    };
    check_api_type(provider_id, &definition.id, ModelType::Chat, api, extension)?;
    let base_url = definition
        .base_url
        .as_deref()
        .or(provider_config.base_url.as_deref())
        .or(defaults.map(|defaults| defaults.base_url.as_str()));
    let Some(base_url) = truthy(base_url) else {
        return Err(compose_error(format!(
            "Provider {provider_id}: \"baseUrl\" is required when defining custom models."
        )));
    };
    if definition
        .context_window
        .is_some_and(|window| window <= 0.0)
    {
        return Err(compose_error(format!(
            "Provider {provider_id}, model {}: invalid contextWindow",
            definition.id
        )));
    }
    if definition
        .max_tokens
        .is_some_and(|max_tokens| max_tokens <= 0.0)
    {
        return Err(compose_error(format!(
            "Provider {provider_id}, model {}: invalid maxTokens",
            definition.id
        )));
    }
    Ok(Model {
        id: definition.id.clone(),
        name: definition
            .name
            .clone()
            .unwrap_or_else(|| definition.id.clone()),
        api: api.to_owned(),
        provider: provider_id.to_owned(),
        base_url: base_url.to_owned(),
        reasoning: definition.reasoning.unwrap_or(false),
        thinking_level_map: definition.thinking_level_map.clone(),
        input: definition
            .input
            .clone()
            .unwrap_or_else(|| vec![ModelInputModality::Text]),
        input_limits: definition.input_limits.clone(),
        cost: definition.cost.clone().unwrap_or_default(),
        prompt_cache: definition.prompt_cache.clone(),
        context_window: definition.context_window.unwrap_or(128_000.0),
        max_tokens: definition.max_tokens.unwrap_or(16_384.0),
        sampling_params: definition.sampling_params.clone(),
        sampling_params_by_thinking_level: definition.sampling_params_by_thinking_level.clone(),
        headers: None,
        rank: None,
        label: None,
        compat: merge_compat(provider_config.compat.as_ref(), definition.compat.as_ref()),
        r#type: None,
    })
}

/// Where an image or classifier entry sends requests: its api and base URL. They come from the entry or provider
/// config, or from the model of the same type and ID it replaces; never from another model, which a catalog
/// refresh may drop.
struct NonChatEndpoint {
    api: String,
    base_url: String,
}

fn non_chat_endpoint(
    provider_id: &str,
    definition: &ModelsJsonModel,
    provider_config: &ModelsJsonProvider,
    models: &[AnyModel],
    extension: Option<&ProviderConfigInput>,
) -> Result<NonChatEndpoint, ProviderComposeError> {
    let model_type = definition.model_type();
    let id = definition.id();
    let replaced = models
        .iter()
        .find(|model| is_model_type(model, model_type) && model.id() == id);
    let Some(api) = truthy(definition.api()).or(replaced.map(BaseModel::api)) else {
        return Err(compose_error(format!(
            "Provider {provider_id}, model {id}: no \"api\" specified. Set it on the {} model.",
            model_type_name(model_type)
        )));
    };
    check_api_type(provider_id, id, model_type, api, extension)?;
    let base_url = truthy(definition.base_url())
        .or(truthy(provider_config.base_url.as_deref()))
        .or(replaced.map(BaseModel::base_url));
    let Some(base_url) = base_url else {
        return Err(compose_error(format!(
            "Provider {provider_id}, model {id}: no \"baseUrl\" specified. Set it on the model or the provider."
        )));
    };
    Ok(NonChatEndpoint {
        api: api.to_owned(),
        base_url: base_url.to_owned(),
    })
}

fn image_model_from_json(
    provider_id: &str,
    definition: &ModelsJsonImageModel,
    endpoint: NonChatEndpoint,
) -> ImageModel {
    ImageModel {
        id: definition.id.clone(),
        name: definition
            .name
            .clone()
            .unwrap_or_else(|| definition.id.clone()),
        api: endpoint.api,
        provider: provider_id.to_owned(),
        base_url: endpoint.base_url,
        input: definition
            .input
            .clone()
            .unwrap_or_else(|| vec![ModelInputModality::Text]),
        input_limits: definition.input_limits.clone(),
        cost: definition.cost.clone().unwrap_or_default(),
        headers: None,
        rank: None,
        label: None,
        r#type: ImageModelType::Image,
        output: definition
            .output
            .clone()
            .unwrap_or_else(|| vec![ImageModelOutput::Image]),
    }
}

fn classifier_model_from_json(
    provider_id: &str,
    definition: &ModelsJsonClassifierModel,
    provider_config: &ModelsJsonProvider,
    endpoint: NonChatEndpoint,
) -> ClassifierModel {
    let provider_compat = system_one_compat(provider_config.compat.as_ref());
    let compat = match (provider_compat, &definition.compat) {
        (None, None) => None,
        (provider_compat, Some(compat)) => Some(spread_objects(provider_compat.as_ref(), compat)),
        (Some(provider_compat), None) => Some(provider_compat),
    };
    ClassifierModel {
        id: definition.id.clone(),
        name: definition
            .name
            .clone()
            .unwrap_or_else(|| definition.id.clone()),
        api: endpoint.api,
        provider: provider_id.to_owned(),
        base_url: endpoint.base_url,
        input: definition
            .input
            .clone()
            .unwrap_or_else(|| vec![ModelInputModality::Text]),
        input_limits: definition.input_limits.clone(),
        cost: definition.cost.clone().unwrap_or_default(),
        headers: None,
        rank: None,
        label: None,
        r#type: ClassifierModelType::Classifier,
        context_window: definition.context_window,
        compat,
    }
}

/// The System One fields of a provider's compat, the only ones classifier models read; `None` without any.
fn system_one_compat(compat: Option<&JsonObject>) -> Option<JsonObject> {
    // ProviderCompat is the union of every API's compat; these two fields are System One's.
    let compat = compat?;
    let picked: JsonObject = ["imageInput", "sendImageOptInHeader"]
        .into_iter()
        .filter_map(|key| Some((key.to_owned(), compat.get(key)?.clone())))
        .collect();
    (!picked.is_empty()).then_some(picked)
}

fn model_type_name(model_type: ModelType) -> &'static str {
    match model_type {
        ModelType::Chat => "chat",
        ModelType::Image => "image",
        ModelType::Classifier => "classifier",
    }
}

/// Whether pi-ai's registry or the extension implements `api` for models of `model_type`. A known image or
/// classifier API counts for its type even without a registered implementation, since the name alone says
/// which type of model it serves.
fn implements_api_for(
    model_type: ModelType,
    api: &str,
    extension: Option<&ProviderConfigInput>,
) -> bool {
    match model_type {
        ModelType::Chat => {
            get_api_provider(api).is_some()
                || extension.is_some_and(|extension| {
                    extension.stream_simple.is_some() && extension.api.as_deref() == Some(api)
                })
        }
        ModelType::Image => {
            KNOWN_IMAGE_APIS.contains(&api)
                || get_images_api_provider(api).is_some()
                || extension
                    .and_then(|extension| extension.images.as_ref())
                    .is_some_and(|images| images.contains_key(api))
        }
        ModelType::Classifier => {
            KNOWN_CLASSIFIER_APIS.contains(&api)
                || get_classifier_api_provider(api).is_some()
                || extension
                    .and_then(|extension| extension.classifiers.as_ref())
                    .is_some_and(|classifiers| classifiers.contains_key(api))
        }
    }
}

/// Rejects a model whose api is a built-in API of another model type, unless the extension implements it
/// for this type: `{ "type": "image", "api": "typesafe-system-one" }` could never generate an image.
fn check_api_type(
    provider_id: &str,
    model_id: &str,
    model_type: ModelType,
    api: &str,
    extension: Option<&ProviderConfigInput>,
) -> Result<(), ProviderComposeError> {
    if implements_api_for(model_type, api, extension) {
        return Ok(());
    }
    let other_type = [ModelType::Chat, ModelType::Image, ModelType::Classifier]
        .into_iter()
        .find(|candidate| {
            *candidate != model_type && implements_api_for(*candidate, api, extension)
        });
    let Some(other_type) = other_type else {
        return Ok(());
    };
    let (article, fix) = match other_type {
        ModelType::Chat => ("a chat", "Remove \"type\" or set it to \"chat\""),
        ModelType::Image => ("an image", "Set \"type\": \"image\""),
        ModelType::Classifier => ("a classifier", "Set \"type\": \"classifier\""),
    };
    Err(compose_error(format!(
        "Provider {provider_id}, model {model_id}: \"{api}\" is {article} API. {fix}."
    )))
}

/// The provider model a new definition takes missing fields from: same type and ID, else same api, else any.
fn find_model_defaults<'a>(
    models: &'a [AnyModel],
    model_type: ModelType,
    model_id: &str,
    api: Option<&str>,
) -> Option<&'a AnyModel> {
    let candidates: Vec<&AnyModel> = models
        .iter()
        .filter(|model| is_model_type(model, model_type))
        .collect();
    candidates
        .iter()
        .find(|model| model.id() == model_id)
        .or_else(|| truthy(api).and_then(|api| candidates.iter().find(|model| model.api() == api)))
        .or_else(|| {
            (model_type == ModelType::Chat)
                .then(|| {
                    candidates
                        .iter()
                        .find(|model| model.api() == "openai-completions")
                })
                .flatten()
        })
        .or_else(|| candidates.first())
        .copied()
}

fn extension_model_from_definition(
    provider_id: &str,
    models: &[AnyModel],
    config: &ProviderConfigInput,
    definition: &ProviderModelConfig,
) -> Result<AnyModel, ProviderComposeError> {
    let r#type = definition.model_type();
    let defaults = find_model_defaults(models, r#type, definition.id(), definition.api());
    let api = definition
        .api()
        .or(if r#type == ModelType::Chat {
            config.api.as_deref()
        } else {
            None
        })
        .or(defaults.map(BaseModel::api));
    let Some(api) = truthy(api) else {
        return Err(compose_error(format!(
            "Provider {provider_id}, model {}: no \"api\" specified. Set it at model level{}.",
            definition.id(),
            if r#type == ModelType::Chat {
                " or provider level"
            } else {
                ""
            }
        )));
    };
    check_api_type(provider_id, definition.id(), r#type, api, Some(config))?;
    let base_url = definition
        .base_url()
        .or(config.base_url.as_deref())
        .or(defaults.map(BaseModel::base_url));
    let Some(base_url) = truthy(base_url) else {
        return Err(compose_error(format!(
            "Provider {provider_id}: \"baseUrl\" is required when defining custom models."
        )));
    };
    let mut model = definition.to_json();
    model.insert("api".to_owned(), Value::String(api.to_owned()));
    model.insert("provider".to_owned(), Value::String(provider_id.to_owned()));
    model.insert("baseUrl".to_owned(), Value::String(base_url.to_owned()));
    model.shift_remove("headers");
    pi_durable_rs_js::from_value(Value::Object(model)).map_err(|error| {
        compose_error(format!(
            "Provider {provider_id}, model {}: {error}",
            definition.id()
        ))
    })
}

fn set_base_url(model: &mut AnyModel, base_url: &str) {
    match model {
        AnyModel::Chat(model) => model.base_url = base_url.to_owned(),
        AnyModel::Image(model) => model.base_url = base_url.to_owned(),
        AnyModel::Classifier(model) => model.base_url = base_url.to_owned(),
    }
}

fn apply_models_json(
    provider_id: &str,
    base_models: &[AnyModel],
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
) -> Result<Vec<AnyModel>, ProviderComposeError> {
    let Some(config) = config else {
        return Ok(base_models.to_vec());
    };
    if config.oauth.is_some() && truthy(config.base_url.as_deref()).is_none() {
        return Err(compose_error(format!(
            "Provider {provider_id}: \"baseUrl\" is required when \"oauth\" is set."
        )));
    }
    let has_overrides = config
        .model_overrides
        .as_ref()
        .is_some_and(|overrides| !overrides.is_empty())
        || config
            .image_model_overrides
            .as_ref()
            .is_some_and(|overrides| !overrides.is_empty())
        || config
            .classifier_model_overrides
            .as_ref()
            .is_some_and(|overrides| !overrides.is_empty());
    if config.models.as_ref().is_none_or(Vec::is_empty)
        && truthy(config.base_url.as_deref()).is_none()
        && config.headers.is_none()
        && config.compat.is_none()
        && !has_overrides
        && truthy(config.api_key.as_deref()).is_none()
        && config.oauth.is_none()
        && config.auth_header.is_none()
    {
        return Err(compose_error(format!(
            "Provider {provider_id}: must specify \"baseUrl\", \"headers\", \"compat\", \"modelOverrides\", \"imageModelOverrides\", \"classifierModelOverrides\", or \"models\"."
        )));
    }

    // Classifier APIs read their own compat fields, such as how a System One service takes images.
    let classifier_compat = system_one_compat(config.compat.as_ref());
    let mut models: Vec<AnyModel> = base_models
        .iter()
        .map(|model| {
            let base_url = if config.oauth == Some(ModelsJsonOAuth::Radius) {
                model.base_url().to_owned()
            } else {
                config
                    .base_url
                    .clone()
                    .unwrap_or_else(|| model.base_url().to_owned())
            };
            let mut model = model.clone();
            set_base_url(&mut model, &base_url);
            match &mut model {
                AnyModel::Chat(chat) => {
                    chat.compat = merge_compat(chat.compat.as_ref(), config.compat.as_ref());
                }
                AnyModel::Classifier(classifier) => {
                    if let Some(compat) = &classifier_compat {
                        classifier.compat =
                            Some(spread_objects(classifier.compat.as_ref(), compat));
                    }
                }
                AnyModel::Image(_) => {}
            }
            model
        })
        .collect();
    for definition in config.models.iter().flatten() {
        let existing_index = models.iter().position(|model| {
            is_model_type(model, definition.model_type()) && model.id() == definition.id()
        });
        let model = model_from_json(provider_id, definition, config, &models, extension)?;
        match existing_index {
            Some(index) => models[index] = model,
            None => models.push(model),
        }
    }
    Ok(models)
}

fn apply_extension(
    provider_id: &str,
    models: &[AnyModel],
    config: Option<&ProviderConfigInput>,
    refreshed_models: Option<&[ProviderModelConfig]>,
) -> Result<Vec<AnyModel>, ProviderComposeError> {
    let Some(config) = config else {
        return Ok(models.to_vec());
    };
    let Some(definitions) = refreshed_models.or(config.models.as_deref()) else {
        return Ok(match truthy(config.base_url.as_deref()) {
            Some(base_url) => models
                .iter()
                .map(|model| {
                    let mut model = model.clone();
                    set_base_url(&mut model, base_url);
                    model
                })
                .collect(),
            None => models.to_vec(),
        });
    };
    definitions
        .iter()
        .map(|definition| extension_model_from_definition(provider_id, models, config, definition))
        .collect()
}

fn adapt_oauth(config: &ExtensionOAuthConfig) -> OAuthAuth {
    let login = config.login.clone();
    let refresh_token = config.refresh_token.clone();
    let get_api_key = config.get_api_key.clone();
    OAuthAuth {
        name: config.name.clone(),
        is_subscription: config.is_subscription,
        login_label: None,
        signed_in_label: None,
        login: Arc::new(move |callbacks: ProviderAuthInteraction, _options| {
            let notify_auth = callbacks.clone();
            let notify_device = callbacks.clone();
            let prompt_text = callbacks.clone();
            let notify_progress = callbacks.clone();
            let prompt_manual = callbacks.clone();
            let prompt_select = callbacks.clone();
            login(OAuthLoginCallbacks {
                on_auth: Arc::new(move |info| {
                    notify_auth.notify(AuthEvent::AuthUrl {
                        url: info.url,
                        instructions: info.instructions,
                    });
                }),
                on_device_code: Arc::new(move |info| {
                    notify_device.notify(AuthEvent::DeviceCode {
                        user_code: info.user_code,
                        verification_uri: info.verification_uri,
                        verification_uri_complete: None,
                        open_browser_on_confirm: info.open_browser_on_confirm,
                        copy_code_on_confirm: info.copy_code_on_confirm,
                        interval_seconds: info.interval_seconds,
                        expires_in_seconds: info.expires_in_seconds,
                    });
                }),
                on_prompt: Arc::new(move |prompt| {
                    prompt_text.prompt(AuthPrompt {
                        signal: None,
                        kind: AuthPromptKind::Text {
                            message: prompt.message,
                            placeholder: prompt.placeholder,
                        },
                    })
                }),
                on_progress: Some(Arc::new(move |message| {
                    notify_progress.notify(AuthEvent::Progress { message });
                })),
                on_manual_code_input: Some(Arc::new(move || {
                    prompt_manual.prompt(AuthPrompt {
                        signal: None,
                        kind: AuthPromptKind::ManualCode {
                            message: "Paste the authorization code".to_owned(),
                            placeholder: None,
                        },
                    })
                })),
                on_select: Arc::new(move |prompt| {
                    prompt_select
                        .prompt(AuthPrompt {
                            signal: None,
                            kind: AuthPromptKind::Select {
                                message: prompt.message,
                                options: prompt
                                    .options
                                    .into_iter()
                                    .map(|option| AuthSelectOption {
                                        id: option.id,
                                        label: option.label,
                                        description: None,
                                    })
                                    .collect(),
                                default: None,
                            },
                        })
                        .map(|result| result.map(Some))
                        .boxed()
                }),
                signal: Some(callbacks.signal.clone()),
            })
        }),
        refresh: Arc::new(move |credential, signal| refresh_token(credential, signal)),
        to_auth: Arc::new(move |credential| {
            let api_key = get_api_key(&credential);
            async move {
                Ok(ModelAuth {
                    api_key: Some(api_key),
                    ..ModelAuth::default()
                })
            }
            .boxed()
        }),
    }
}

fn with_configured_auth(
    auth: ModelAuth,
    headers: Option<&ProviderEnv>,
    auth_header: bool,
) -> Result<ModelAuth, AuthError> {
    let mut merged_headers: Option<ProviderHeaders> = if auth.headers.is_some() || headers.is_some()
    {
        let mut merged = auth.headers.clone().unwrap_or_default();
        for (name, value) in headers.into_iter().flatten() {
            merged.insert(name.clone(), Some(value.clone()));
        }
        Some(merged)
    } else {
        None
    };
    if auth_header {
        let Some(api_key) = truthy(auth.api_key.as_deref()) else {
            return Err(Box::new(compose_error(
                "authHeader requires a resolved API key",
            )));
        };
        let mut headers = merged_headers.unwrap_or_default();
        headers.insert(
            "Authorization".to_owned(),
            Some(format!("Bearer {api_key}")),
        );
        merged_headers = Some(headers);
    }
    Ok(ModelAuth {
        headers: merged_headers,
        ..auth
    })
}

fn configured_api_key(
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
) -> Option<String> {
    extension
        .and_then(|extension| extension.api_key.clone())
        .or_else(|| config.and_then(|config| config.api_key.clone()))
}

fn configured_headers(
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
) -> Option<ProviderEnv> {
    let config_headers = config.and_then(|config| config.headers.as_ref());
    let extension_headers = extension.and_then(|extension| extension.headers.as_ref());
    if config_headers.is_none() && extension_headers.is_none() {
        return None;
    }
    let mut headers = ProviderEnv::new();
    for (name, value) in config_headers
        .into_iter()
        .chain(extension_headers)
        .flatten()
    {
        headers.insert(name.clone(), value.clone());
    }
    Some(headers)
}

async fn config_context_env(
    values: &[String],
    ctx: &Arc<dyn AuthContext>,
    explicit: Option<&ProviderEnv>,
) -> Option<ProviderEnv> {
    let mut env = explicit.cloned().unwrap_or_default();
    let names: IndexSet<String> = values
        .iter()
        .flat_map(|value| get_config_value_env_var_names(value))
        .collect();
    for name in names {
        if env.contains_key(&name) {
            continue;
        }
        if let Some(value) = ctx.env(&name).await {
            env.insert(name, value);
        }
    }
    (!env.is_empty()).then_some(env)
}

fn api_key_check(source: Option<String>) -> Option<AuthCheck> {
    Some(AuthCheck {
        type_: AuthType::ApiKey,
        source,
    })
}

fn compose_api_key_auth(
    provider_id: &str,
    base: Option<&Provider>,
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
) -> Option<ApiKeyAuth> {
    let inherited = base.and_then(|base| base.auth.api_key.clone());
    let raw_key = configured_api_key(config, extension);
    let has_oauth = extension.is_some_and(|extension| extension.oauth.is_some())
        || base.is_some_and(|base| base.auth.oauth.is_some());
    // OAuth-only providers get no fabricated API-key login method.
    if inherited.is_none() && raw_key.is_none() && has_oauth {
        return None;
    }
    let raw_headers = configured_headers(config, extension);
    let auth_header = extension
        .and_then(|extension| extension.auth_header)
        .or_else(|| config.and_then(|config| config.auth_header))
        .unwrap_or(false);
    let provider_id = provider_id.to_owned();

    let login = inherited
        .as_ref()
        .and_then(|inherited| inherited.login.clone())
        .unwrap_or_else(|| {
            Arc::new(|interaction: ProviderAuthInteraction| {
                interaction
                    .prompt(AuthPrompt {
                        signal: None,
                        kind: AuthPromptKind::Secret {
                            message: "Enter API key".to_owned(),
                            placeholder: None,
                        },
                    })
                    .map(|key| {
                        key.map(|key| ApiKeyCredential {
                            key: Some(key),
                            ..ApiKeyCredential::default()
                        })
                    })
                    .boxed()
            })
        });

    let check = {
        let inherited = inherited.clone();
        let raw_key = raw_key.clone();
        Arc::new(move |input: ApiKeyAuthInput| {
            let inherited = inherited.clone();
            let raw_key = raw_key.clone();
            async move {
                if let Some(credential) = &input.credential {
                    if let Some(check) = inherited
                        .as_ref()
                        .and_then(|inherited| inherited.check.clone())
                    {
                        return check(input).await;
                    }
                    if truthy(credential.key.as_deref()).is_some() {
                        return Ok(api_key_check(Some("stored credential".to_owned())));
                    }
                    let resolved = match &inherited {
                        Some(inherited) => (inherited.resolve)(input).await?,
                        None => None,
                    };
                    return Ok(resolved.and_then(|resolved| api_key_check(resolved.source)));
                }
                if let Some(raw_key) = &raw_key {
                    if is_command_config_value(raw_key) {
                        return Ok(api_key_check(Some("configured API key".to_owned())));
                    }
                    for name in get_config_value_env_var_names(raw_key) {
                        if input.ctx.env(&name).await.is_none() {
                            return Ok(None);
                        }
                    }
                    return Ok(api_key_check(Some("configured API key".to_owned())));
                }
                if let Some(check) = inherited
                    .as_ref()
                    .and_then(|inherited| inherited.check.clone())
                {
                    return check(input).await;
                }
                let resolved = match &inherited {
                    Some(inherited) => (inherited.resolve)(input).await?,
                    None => None,
                };
                Ok(resolved.and_then(|resolved| api_key_check(resolved.source)))
            }
            .boxed()
        })
    };

    let resolve = {
        let inherited = inherited.clone();
        Arc::new(move |input: ApiKeyAuthInput| {
            let inherited = inherited.clone();
            let raw_key = raw_key.clone();
            let raw_headers = raw_headers.clone();
            let provider_id = provider_id.clone();
            async move {
                let result: Option<AuthResult> = if let Some(credential) = &input.credential {
                    match &inherited {
                        Some(inherited) => (inherited.resolve)(input.clone()).await?,
                        None => truthy(credential.key.as_deref()).map(|key| AuthResult {
                            auth: ModelAuth {
                                api_key: Some(key.to_owned()),
                                ..ModelAuth::default()
                            },
                            env: credential.env.clone(),
                            source: Some("stored credential".to_owned()),
                        }),
                    }
                } else if let Some(raw_key) = &raw_key {
                    let env =
                        config_context_env(std::slice::from_ref(raw_key), &input.ctx, None).await;
                    let key = resolve_config_value_or_throw(
                        raw_key,
                        &format!("API key for provider \"{provider_id}\""),
                        env.as_ref(),
                    )?;
                    match &inherited {
                        Some(inherited) => {
                            (inherited.resolve)(ApiKeyAuthInput {
                                credential: Some(ApiKeyCredential {
                                    key: Some(key),
                                    ..ApiKeyCredential::default()
                                }),
                                ..input.clone()
                            })
                            .await?
                        }
                        None => Some(AuthResult {
                            auth: ModelAuth {
                                api_key: Some(key),
                                ..ModelAuth::default()
                            },
                            env: None,
                            source: Some("configured API key".to_owned()),
                        }),
                    }
                } else {
                    match &inherited {
                        Some(inherited) => (inherited.resolve)(input.clone()).await?,
                        None => None,
                    }
                };
                let Some(result) = result else {
                    return Ok(None);
                };
                let mut explicit_env = input
                    .credential
                    .as_ref()
                    .and_then(|credential| credential.env.clone())
                    .unwrap_or_default();
                explicit_env.extend(result.env.clone().unwrap_or_default());
                let header_values: Vec<String> = raw_headers
                    .iter()
                    .flatten()
                    .map(|(_, value)| value.clone())
                    .collect();
                let header_env =
                    config_context_env(&header_values, &input.ctx, Some(&explicit_env)).await;
                let headers = resolve_headers_or_throw(
                    raw_headers.as_ref(),
                    &format!("provider \"{provider_id}\""),
                    header_env.as_ref(),
                )?;
                let auth =
                    with_configured_auth(result.auth.clone(), headers.as_ref(), auth_header)?;
                Ok(Some(AuthResult { auth, ..result }))
            }
            .boxed()
        })
    };

    Some(ApiKeyAuth {
        name: inherited
            .as_ref()
            .map_or_else(|| "API key".to_owned(), |inherited| inherited.name.clone()),
        login: Some(login),
        check: Some(check),
        resolve,
    })
}

/// `credential.env` of an OAuth credential, when it is an object: its string values.
fn oauth_credential_env(credential: &OAuthCredentials) -> Option<ProviderEnv> {
    let Some(Value::Object(env)) = credential.extra.get("env") else {
        return None;
    };
    Some(
        env.iter()
            .filter_map(|(name, value)| {
                value.as_str().map(|value| (name.clone(), value.to_owned()))
            })
            .collect(),
    )
}

fn compose_oauth_auth(
    provider_id: &str,
    base: Option<&Provider>,
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
) -> Option<OAuthAuth> {
    let oauth = match extension.and_then(|extension| extension.oauth.as_ref()) {
        Some(oauth) => adapt_oauth(oauth),
        None => base.and_then(|base| base.auth.oauth.clone())?,
    };
    let raw_headers = configured_headers(config, extension);
    let auth_header = extension
        .and_then(|extension| extension.auth_header)
        .or_else(|| config.and_then(|config| config.auth_header))
        .unwrap_or(false);
    let provider_id = provider_id.to_owned();
    let inner = oauth.clone();
    Some(OAuthAuth {
        to_auth: Arc::new(move |credential| {
            let inner = inner.clone();
            let raw_headers = raw_headers.clone();
            let provider_id = provider_id.clone();
            async move {
                let env = oauth_credential_env(&credential);
                let auth = inner.to_auth(credential).await?;
                let headers = resolve_headers_or_throw(
                    raw_headers.as_ref(),
                    &format!("provider \"{provider_id}\""),
                    env.as_ref(),
                )?;
                with_configured_auth(auth, headers.as_ref(), auth_header)
            }
            .boxed()
        }),
        ..oauth
    })
}

fn raw_model_headers(
    model: &AnyModel,
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
) -> Option<ProviderEnv> {
    // Definitions are matched by type and id, so a chat and a classifier model with the same id do not
    // share headers; the last definition of a model is the one that builds it. Override headers apply
    // last, as override metadata does.
    let model_type = model.model_type();
    let definition = config
        .and_then(|config| config.models.as_ref())
        .and_then(|models| {
            models
                .iter()
                .rfind(|entry| entry.model_type() == model_type && entry.id() == model.id())
        });
    let extension_model = extension
        .and_then(|extension| extension.models.as_ref())
        .and_then(|models| {
            models
                .iter()
                .rfind(|entry| entry.model_type() == model_type && entry.id() == model.id())
        });
    let override_headers = config.and_then(|config| match model_type {
        ModelType::Chat => config
            .model_overrides
            .as_ref()?
            .get(model.id())?
            .headers
            .as_ref(),
        ModelType::Image => config
            .image_model_overrides
            .as_ref()?
            .get(model.id())?
            .headers
            .as_ref(),
        ModelType::Classifier => config
            .classifier_model_overrides
            .as_ref()?
            .get(model.id())?
            .headers
            .as_ref(),
    });
    let mut headers = ProviderEnv::new();
    for (name, value) in definition
        .and_then(ModelsJsonModel::headers)
        .into_iter()
        .chain(extension_model.and_then(ProviderModelConfig::headers))
        .chain(override_headers)
        .flatten()
    {
        headers.insert(name.clone(), value.clone());
    }
    (!headers.is_empty()).then_some(headers)
}

pub fn validate_extension_provider(
    provider_id: &str,
    base: Option<&Provider>,
    models_config: Option<&ModelsJsonProvider>,
    extension: &ProviderConfigInput,
) -> Result<(), ProviderComposeError> {
    if extension.stream_simple.is_some() && truthy(extension.api.as_deref()).is_none() {
        return Err(compose_error(format!(
            "Provider {provider_id}: \"api\" is required when registering streamSimple."
        )));
    }
    apply_extension(
        provider_id,
        &apply_models_json(
            provider_id,
            &get_all_provider_models(base)?,
            models_config,
            Some(extension),
        )?,
        Some(extension),
        None,
    )?;
    Ok(())
}

/// The layers of one composed provider and the state its refresh publishes.
struct Composition {
    provider_id: String,
    base: Option<Arc<Provider>>,
    config: Option<Arc<ModelsJsonProvider>>,
    extension: Option<Arc<ProviderConfigInput>>,
    extension_oauth_credential: RwLock<Option<OAuthCredentials>>,
    refreshed_extension_models: RwLock<Option<Vec<ProviderModelConfig>>>,
}

impl Composition {
    fn layered_models(
        &self,
        refreshed: Option<&[ProviderModelConfig]>,
    ) -> Result<Vec<AnyModel>, ProviderComposeError> {
        apply_extension(
            &self.provider_id,
            &apply_models_json(
                &self.provider_id,
                &get_all_provider_models(self.base.as_deref())?,
                self.config.as_deref(),
                self.extension.as_deref(),
            )?,
            self.extension.as_deref(),
            refreshed,
        )
    }

    // models.json model overrides are the topmost user-config layer: they apply once,
    // after custom-model upserts, extension model replacement, and legacy OAuth projection.
    fn get_all_models(&self) -> Result<Vec<AnyModel>, ProviderComposeError> {
        let refreshed = self.refreshed_extension_models.read().clone();
        let mut models = self.layered_models(refreshed.as_deref())?;
        let credential = self.extension_oauth_credential.read().clone();
        if let (Some(credential), Some(modify_models)) = (
            credential,
            self.extension
                .as_ref()
                .and_then(|extension| extension.oauth.as_ref())
                .and_then(|oauth| oauth.modify_models.clone()),
        ) {
            // The extension hook is chat-only; other model types pass through untouched.
            let (chat, other): (Vec<AnyModel>, Vec<AnyModel>) = models
                .into_iter()
                .partition(|model| is_model_type(model, ModelType::Chat));
            let chat = chat
                .into_iter()
                .filter_map(|model| match model {
                    AnyModel::Chat(model) => Some(model),
                    _ => None,
                })
                .collect();
            models = modify_models(chat, &credential)
                .into_iter()
                .map(AnyModel::Chat)
                .chain(other)
                .collect();
        }
        Ok(models
            .into_iter()
            .map(|model| apply_model_overrides(model, self.config.as_deref()))
            .collect())
    }

    /// The base implements an api it lists for the model's type, or one it has a model of that type on. The
    /// second check routes a provider that lists no apis by the models it has.
    fn base_implements(&self, model_type: ModelType, api: &str) -> Result<bool, ProviderError> {
        let Some(base) = &self.base else {
            return Ok(false);
        };
        let listed = match model_type {
            ModelType::Chat => base.chat_apis.as_ref(),
            ModelType::Image => base.image_apis.as_ref(),
            ModelType::Classifier => base.classifier_apis.as_ref(),
        };
        if listed.is_some_and(|listed| listed.iter().any(|listed| listed == api)) {
            return Ok(true);
        }
        Ok(base
            .all_models()?
            .iter()
            .any(|entry| entry.model_type() == model_type && entry.api() == api))
    }

    /// Whether a layer can hold models of `model_type`, so the composed provider needs its operation.
    fn holds(&self, model_type: ModelType) -> bool {
        self.config
            .as_ref()
            .and_then(|config| config.models.as_ref())
            .is_some_and(|models| models.iter().any(|entry| entry.model_type() == model_type))
            || self.extension.as_ref().is_some_and(|extension| {
                extension.models.as_ref().is_some_and(|models| {
                    models.iter().any(|entry| entry.model_type() == model_type)
                }) || extension.refresh_models.is_some()
            })
    }
}

/// The options of one stream request: `stream()`'s or `streamSimple()`'s.
enum StreamRequest {
    Full(Option<ProviderStreamOptions>),
    Simple(Option<SimpleStreamOptions>),
}

impl StreamRequest {
    fn signal(&self) -> Option<AbortSignal> {
        match self {
            Self::Full(options) => options
                .as_ref()
                .and_then(|options| options.base.base.signal.clone()),
            Self::Simple(options) => options
                .as_ref()
                .and_then(|options| options.base.base.signal.clone()),
        }
    }

    fn into_simple(self) -> Option<SimpleStreamOptions> {
        match self {
            Self::Full(options) => options.map(|options| SimpleStreamOptions {
                base: options.base,
                ..SimpleStreamOptions::default()
            }),
            Self::Simple(options) => options,
        }
    }
}

fn stream_with(
    composition: &Arc<Composition>,
    model: &Model,
    context: &TranscriptContext,
    request: StreamRequest,
) -> AssistantMessageEventStream {
    let signal = request.signal();
    let composition = composition.clone();
    let requested = model.clone();
    let context = context.clone();
    lazy_stream(
        model,
        async move {
            if let Some(extension) = &composition.extension
                && let Some(stream_simple) = &extension.stream_simple
                && extension.api.as_deref() == Some(requested.api.as_str())
            {
                return Ok(LazySource::from(stream_simple(
                    &requested,
                    &context,
                    request.into_simple(),
                )));
            }
            if let Some(base) = &composition.base
                && composition.base_implements(ModelType::Chat, &requested.api)?
            {
                return Ok(LazySource::from(match request {
                    StreamRequest::Simple(options) => {
                        (base.stream_simple)(&requested, &context, options)
                    }
                    StreamRequest::Full(options) => (base.stream)(&requested, &context, options),
                }));
            }
            let Some(api) = get_api_provider(&requested.api) else {
                return Err(
                    format!("No API provider registered for api: {}", requested.api).into(),
                );
            };
            Ok(LazySource::from(match request {
                StreamRequest::Simple(options) => {
                    (api.stream_simple)(&requested, &context, options)?
                }
                StreamRequest::Full(options) => (api.stream)(&requested, &context, options)?,
            }))
        },
        None,
        signal,
    )
}

/// Generates images through an implementation of pi-ai's image registry, as the provider's `generate_images`.
fn generate_with_images_api(
    implementation: ImagesApiProvider,
    model: &ImageModel,
    context: &ImagesContext,
    options: Option<ImagesOptions>,
) -> BoxFuture<'static, Result<AssistantImages, ProviderError>> {
    let generated = (implementation.generate_images)(
        model.clone(),
        context.clone(),
        options.map(|base| ProviderImagesOptions {
            base,
            extra: JsonObject::new(),
        }),
    );
    async move {
        generated.await.map_err(|error| match error {
            ImagesError::Provider(error) => error,
            error @ (ImagesError::MismatchedApi { .. } | ImagesError::NoProvider(_)) => {
                Box::new(error) as ProviderError
            }
        })
    }
    .boxed()
}

/// Compose built-in, models.json, and extension layers without reading credentials.
pub fn compose_model_provider(
    provider_id: &str,
    base: Option<Arc<Provider>>,
    model_config: &ModelConfig,
    extension: Option<Arc<ProviderConfigInput>>,
) -> Result<Provider, ProviderComposeError> {
    let config = model_config.get_provider(provider_id).cloned();
    let composition = Arc::new(Composition {
        provider_id: provider_id.to_owned(),
        base: base.clone(),
        config: config.clone(),
        extension: extension.clone(),
        extension_oauth_credential: RwLock::new(None),
        refreshed_extension_models: RwLock::new(None),
    });
    // Validate eagerly so registration/reload reports structural errors immediately.
    composition.get_all_models()?;
    let api_key = compose_api_key_auth(
        provider_id,
        base.as_deref(),
        config.as_deref(),
        extension.as_deref(),
    );
    let oauth = compose_oauth_auth(
        provider_id,
        base.as_deref(),
        config.as_deref(),
        extension.as_deref(),
    );
    if api_key.is_none() && oauth.is_none() {
        return Err(compose_error(format!(
            "Provider {provider_id}: no authentication method configured."
        )));
    }

    let extension_oauth = extension
        .as_ref()
        .and_then(|extension| extension.oauth.as_ref());
    let has_modify_models = extension_oauth.is_some_and(|oauth| oauth.modify_models.is_some());
    let extension_refresh = extension
        .as_ref()
        .and_then(|extension| extension.refresh_models.clone());
    let base_refresh = base.as_ref().and_then(|base| base.refresh_models.clone());

    let refresh_models: Option<pi_durable_rs_ai::models::RefreshModelsFn> =
        if base_refresh.is_some() || extension_refresh.is_some() || has_modify_models {
            let composition = composition.clone();
            Some(Arc::new(move |context: RefreshModelsContext| {
                let composition = composition.clone();
                let base_refresh = base_refresh.clone();
                let extension_refresh = extension_refresh.clone();
                async move {
                    if let Some(base_refresh) = &base_refresh {
                        base_refresh(context.clone()).await?;
                    }
                    let refreshed = match &extension_refresh {
                        Some(extension_refresh) => Some(extension_refresh(context.clone()).await?),
                        None => None,
                    };
                    if context.signal.aborted() {
                        return Ok(());
                    }
                    let oauth_credential = match &context.credential {
                        Some(Credential::OAuth(credential)) => Some(credential.clone()),
                        _ => None,
                    };
                    let state = composition.clone();
                    // What the update threw, which rejects the publication. An update runs only for a current refresh,
                    // so a superseded or aborted one ends quietly.
                    let thrown: Arc<parking_lot::Mutex<Option<ProviderComposeError>>> =
                        Arc::default();
                    let update_thrown = thrown.clone();
                    context
                        .publish(ModelsPublication {
                            persist: None,
                            update: Some(Box::new(move || {
                                if let Some(refreshed) = refreshed {
                                    // Validate before publishing the new synchronous list.
                                    if let Err(error) = state.layered_models(Some(&refreshed)) {
                                        *update_thrown.lock() = Some(error);
                                        return;
                                    }
                                    *state.refreshed_extension_models.write() = Some(refreshed);
                                }
                                *state.extension_oauth_credential.write() = oauth_credential;
                            })),
                        })
                        .await?;
                    if let Some(error) = thrown.lock().take() {
                        return Err(Box::new(error) as ProviderError);
                    }
                    Ok(())
                }
                .boxed()
            }))
        } else {
            None
        };

    let get_all_models = {
        let composition = composition.clone();
        Arc::new(move || {
            composition
                .get_all_models()
                .map_err(|error| Box::new(error) as ProviderError)
        })
    };
    let get_models = {
        let composition = composition.clone();
        Arc::new(move || {
            Ok(composition
                .get_all_models()
                .map_err(|error| Box::new(error) as ProviderError)?
                .into_iter()
                .filter_map(|model| match model {
                    AnyModel::Chat(model) => Some(model),
                    _ => None,
                })
                .collect())
        })
    };
    let stream = {
        let composition = composition.clone();
        Arc::new(move |model: &Model, context: &TranscriptContext, options| {
            stream_with(&composition, model, context, StreamRequest::Full(options))
        })
    };
    let stream_simple = {
        let composition = composition.clone();
        Arc::new(move |model: &Model, context: &TranscriptContext, options| {
            stream_with(&composition, model, context, StreamRequest::Simple(options))
        })
    };

    let extension_default = extension
        .as_ref()
        .and_then(|extension| extension.get_default_model_id.clone());
    let base_default = base
        .as_ref()
        .and_then(|base| base.get_default_model_id.clone());
    let get_default_model_id: Option<GetDefaultModelIdFn> =
        if extension_default.is_some() || base_default.is_some() {
            Some(Arc::new(move || {
                // A failed extension must not hide the base provider's recommendation.
                if let Some(Ok(Some(id))) = extension_default.as_ref().map(|get| get()) {
                    return Ok(Some(id));
                }
                match &base_default {
                    Some(get) => get(),
                    None => Ok(None),
                }
            }))
        } else {
            None
        };

    let mut provider = Provider {
        id: provider_id.to_owned(),
        name: extension
            .as_ref()
            .and_then(|extension| extension.name.clone())
            .or_else(|| config.as_ref().and_then(|config| config.name.clone()))
            .or_else(|| base.as_ref().map(|base| base.name.clone()))
            .or_else(|| extension_oauth.map(|oauth| oauth.name.clone()))
            .unwrap_or_else(|| provider_id.to_owned()),
        base_url: extension
            .as_ref()
            .and_then(|extension| extension.base_url.clone())
            .or_else(|| config.as_ref().and_then(|config| config.base_url.clone()))
            .or_else(|| base.as_ref().and_then(|base| base.base_url.clone())),
        headers: base.as_ref().and_then(|base| base.headers.clone()),
        auth: ProviderAuth { api_key, oauth },
        get_models,
        get_all_models: Some(get_all_models),
        get_default_model_id,
        // Extension hooks read context.credential, so they need the default credential refresh.
        refresh_models_auth: if extension
            .as_ref()
            .is_some_and(|extension| extension.refresh_models.is_some())
            || has_modify_models
        {
            None
        } else {
            base.as_ref().and_then(|base| base.refresh_models_auth)
        },
        refresh_models,
        filter_models: base.as_ref().and_then(|base| base.filter_models.clone()),
        filter_all_models: base
            .as_ref()
            .and_then(|base| base.filter_all_models.clone()),
        stream,
        stream_simple,
        fetch_deferred: base.as_ref().and_then(|base| base.fetch_deferred.clone()),
        cancel_deferred: base.as_ref().and_then(|base| base.cancel_deferred.clone()),
        chat_apis: None,
        image_apis: None,
        generate_images: None,
        classifier_apis: None,
        classify: None,
    };

    // Order, as for chat: the extension's implementation of the model's api, the base provider's if it
    // implements that api (it may adapt requests, such as Cloudflare's account placeholder), pi-ai's built-in
    // one. The methods exist only when a layer can hold models of that type, so a chat-only provider has none.
    let extension_images = extension
        .as_ref()
        .and_then(|extension| extension.images.clone())
        .unwrap_or_default();
    let generate_images = base.as_ref().and_then(|base| base.generate_images.clone());
    if generate_images.is_some()
        || !extension_images.is_empty()
        || composition.holds(ModelType::Image)
    {
        let provider_id = provider_id.to_owned();
        let composition = composition.clone();
        provider.generate_images = Some(Arc::new(move |model, context, options| {
            if let Some(implementation) = extension_images.get(&model.api) {
                return (implementation.generate_images)(model, context, options);
            }
            if let Some(generate_images) = &generate_images {
                match composition.base_implements(ModelType::Image, &model.api) {
                    Ok(true) => return generate_images(model, context, options),
                    Ok(false) => {}
                    Err(error) => return async move { Err(error) }.boxed(),
                }
            }
            if let Some(implementation) = get_images_api_provider(&model.api) {
                return generate_with_images_api(implementation, model, context, options);
            }
            let error = compose_error(format!(
                "Provider {provider_id} has no image implementation for \"{}\"",
                model.api
            ));
            let result = image_error_result(model, &error, false);
            async move { Ok(result) }.boxed()
        }));
    }
    let extension_classifiers = extension
        .as_ref()
        .and_then(|extension| extension.classifiers.clone())
        .unwrap_or_default();
    let classify = base.as_ref().and_then(|base| base.classify.clone());
    if classify.is_some()
        || !extension_classifiers.is_empty()
        || composition.holds(ModelType::Classifier)
    {
        let provider_id = provider_id.to_owned();
        let composition = composition.clone();
        provider.classify = Some(Arc::new(move |model, context, options| {
            if let Some(implementation) = extension_classifiers.get(&model.api) {
                return (implementation.classify)(model, context, options);
            }
            if let Some(classify) = &classify {
                match composition.base_implements(ModelType::Classifier, &model.api) {
                    Ok(true) => return classify(model, context, options),
                    Ok(false) => {}
                    Err(error) => return async move { Err(error) }.boxed(),
                }
            }
            if let Some(implementation) = get_classifier_api_provider(&model.api) {
                return (implementation.classify)(model, context, options);
            }
            let error = compose_error(format!(
                "Provider {provider_id} has no classifier implementation for \"{}\"",
                model.api
            ));
            let result = classifier_error_result(model, &error, false);
            async move { Ok(result) }.boxed()
        }));
    }

    Ok(provider)
}

pub fn resolve_configured_model_headers(
    model: &AnyModel,
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
    env: Option<&ProviderEnv>,
) -> Result<Option<ProviderEnv>, ProviderComposeError> {
    resolve_headers_or_throw(
        raw_model_headers(model, config, extension).as_ref(),
        &format!("model \"{}/{}\"", model.provider(), model.id()),
        env,
    )
    .map_err(|error| compose_error(error.0))
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CompatibilityRequestConfig {
    pub headers: Option<ProviderHeaders>,
    pub auth_header: bool,
}

pub fn resolve_compatibility_request_config(
    model: &AnyModel,
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
) -> Result<CompatibilityRequestConfig, ProviderComposeError> {
    let mut raw = configured_headers(config, extension).unwrap_or_default();
    raw.extend(raw_model_headers(model, config, extension).unwrap_or_default());
    let configured = resolve_headers_or_throw(
        Some(&raw),
        &format!("model \"{}/{}\"", model.provider(), model.id()),
        None,
    )
    .map_err(|error| compose_error(error.0))?;
    let model_headers = model.headers();
    let headers = if model_headers.is_some() || configured.is_some() {
        let mut headers = ProviderHeaders::new();
        for (name, value) in model_headers.into_iter().flatten() {
            headers.insert(name.clone(), Some(value.clone()));
        }
        for (name, value) in configured.into_iter().flatten() {
            headers.insert(name, Some(value));
        }
        Some(headers)
    } else {
        None
    };
    Ok(CompatibilityRequestConfig {
        headers,
        auth_header: extension
            .and_then(|extension| extension.auth_header)
            .or_else(|| config.and_then(|config| config.auth_header))
            .unwrap_or(false),
    })
}

pub fn configured_request_auth_status(
    config: Option<&ModelsJsonProvider>,
    extension: Option<&ProviderConfigInput>,
) -> Option<AuthStatus> {
    let value = configured_api_key(config, extension)?;
    if is_command_config_value(&value) {
        return Some(AuthStatus {
            configured: true,
            source: Some(AuthStatusSource::ModelsJsonCommand),
            label: None,
        });
    }
    let names = get_config_value_env_var_names(&value);
    if !names.is_empty() {
        return Some(if is_config_value_configured(&value, None) {
            AuthStatus {
                configured: true,
                source: Some(AuthStatusSource::Environment),
                label: Some(names.join(", ")),
            }
        } else {
            AuthStatus {
                configured: false,
                source: None,
                label: None,
            }
        });
    }
    Some(AuthStatus {
        configured: true,
        source: Some(
            if extension.is_some_and(|extension| extension.api_key.is_some()) {
                AuthStatusSource::Fallback
            } else {
                AuthStatusSource::ModelsJsonKey
            },
        ),
        label: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn chat(id: &str, api: &str) -> Model {
        Model {
            id: id.into(),
            name: id.into(),
            api: api.into(),
            provider: "p".into(),
            base_url: "https://base.example".into(),
            input: vec![ModelInputModality::Text],
            context_window: 1000.0,
            max_tokens: 100.0,
            ..Model::default()
        }
    }

    fn base_provider() -> Provider {
        let models = vec![
            chat("a", "openai-completions"),
            chat("b", "anthropic-messages"),
        ];
        Provider {
            id: "p".into(),
            name: "Base".into(),
            auth: ProviderAuth {
                api_key: Some(ApiKeyAuth {
                    name: "Base key".into(),
                    login: None,
                    check: None,
                    resolve: Arc::new(|_| async { Ok(None) }.boxed()),
                }),
                oauth: None,
            },
            get_models: Arc::new(move || Ok(models.clone())),
            ..Provider::default()
        }
    }

    fn config(json: Value) -> ModelsJsonProvider {
        pi_durable_rs_js::from_value(json).unwrap()
    }

    /// Refreshes a provider whose extension refreshes to a model without an api, with a publish that runs updates
    /// only when `current`.
    async fn refresh_invalid_extension_models(current: bool) -> Result<(), ProviderError> {
        let extension = ProviderConfigInput {
            refresh_models: Some(Arc::new(|_context| {
                let model = json!({
                    "id": "m", "name": "M", "reasoning": false, "input": ["text"],
                    "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                    "contextWindow": 1, "maxTokens": 1
                });
                async move { Ok(vec![pi_durable_rs_js::from_value(model).unwrap()]) }.boxed()
            })),
            ..ProviderConfigInput::default()
        };
        // No base models, so nothing gives the refreshed model an api.
        let base = Provider {
            get_models: Arc::new(|| Ok(Vec::new())),
            ..base_provider()
        };
        let provider = compose_model_provider(
            "p",
            Some(Arc::new(base)),
            &ModelConfig::default(),
            Some(Arc::new(extension)),
        )
        .unwrap();
        let publish: pi_durable_rs_ai::models::PublishFn =
            Arc::new(move |publication: ModelsPublication| {
                if current && let Some(update) = publication.update {
                    update();
                }
                async move { Ok(current) }.boxed()
            });
        let context = RefreshModelsContext {
            credential: None,
            stored: None,
            publish,
            allow_network: true,
            force: None,
            signal: pi_durable_rs_js::abort::AbortController::new()
                .signal()
                .clone(),
            base_url: None,
        };
        (provider.refresh_models.unwrap())(context).await
    }

    #[test]
    fn composed_models_throw_what_composition_throws() {
        let base = Arc::new(base_provider());
        let provider =
            compose_model_provider("p", Some(base), &ModelConfig::default(), None).unwrap();
        assert_eq!((provider.get_models)().unwrap().len(), 2);
        // A base catalog that throws later makes getModels() and getAllModels() throw.
        let broken = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let failing = Arc::new(Provider {
            get_models: {
                let broken = broken.clone();
                Arc::new(move || {
                    if broken.load(std::sync::atomic::Ordering::SeqCst) {
                        Err("catalog broke".into())
                    } else {
                        Ok(Vec::new())
                    }
                })
            },
            ..base_provider()
        });
        let provider =
            compose_model_provider("p", Some(failing), &ModelConfig::default(), None).unwrap();
        broken.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            (provider.get_models)().unwrap_err().to_string(),
            "catalog broke"
        );
        assert_eq!(
            provider.all_models().unwrap_err().to_string(),
            "catalog broke"
        );
    }

    #[tokio::test]
    async fn invalid_refreshed_models_reject_only_a_current_refresh() {
        let error = refresh_invalid_extension_models(true).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Provider p, model m: no \"api\" specified. Set it at model level or provider level."
        );
        // A superseded or aborted refresh publishes nothing, so its update never validates.
        refresh_invalid_extension_models(false).await.unwrap();
    }

    #[test]
    fn models_json_layers_upsert_and_override() {
        let base = base_provider();
        let provider_config = config(json!({
            "baseUrl": "https://proxy.example",
            "compat": { "openRouterRouting": { "only": ["x"] } },
            "models": [{ "id": "c", "api": "anthropic-messages" }, { "id": "a", "name": "A!" }],
        }));
        let models = apply_models_json(
            "p",
            &get_all_provider_models(Some(&base)).unwrap(),
            Some(&provider_config),
            None,
        )
        .unwrap();
        let ids: Vec<&str> = models.iter().map(|model| model.id()).collect();
        assert_eq!(ids, ["a", "b", "c"]);
        let AnyModel::Chat(a) = &models[0] else {
            panic!()
        };
        assert_eq!(a.name, "A!");
        assert_eq!(a.api, "openai-completions");
        assert_eq!(a.base_url, "https://proxy.example");
        assert_eq!(a.context_window, 128_000.0);
        let AnyModel::Chat(b) = &models[1] else {
            panic!()
        };
        assert_eq!(
            b.compat,
            Some(
                json!({ "openRouterRouting": { "only": ["x"] } })
                    .as_object()
                    .unwrap()
                    .clone()
            )
        );

        let error =
            apply_models_json("p", &[], Some(&config(json!({ "name": "x" }))), None).unwrap_err();
        assert_eq!(
            error.0,
            "Provider p: must specify \"baseUrl\", \"headers\", \"compat\", \"modelOverrides\", \"imageModelOverrides\", \"classifierModelOverrides\", or \"models\"."
        );
        let error = apply_models_json(
            "p",
            &[],
            Some(&config(json!({ "models": [{ "id": "m" }] }))),
            None,
        )
        .unwrap_err();
        assert_eq!(
            error.0,
            "Provider p, model m: no \"api\" specified. Set at provider or model level."
        );
        let error = apply_models_json("p", &[], Some(&config(json!({ "oauth": "radius" }))), None)
            .unwrap_err();
        assert_eq!(
            error.0,
            "Provider p: \"baseUrl\" is required when \"oauth\" is set."
        );
    }

    #[test]
    fn extension_models_carry_their_rank_and_label() {
        let definition: ProviderModelConfig = pi_durable_rs_js::from_value(json!({
            "id": "z-lab/draft", "name": "Draft", "api": "openai-completions",
            "baseUrl": "http://localhost:8080/v1", "reasoning": false, "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 1000, "maxTokens": 100,
            "rank": 3, "label": "hf cache · draft for qwen3.8-27b",
        }))
        .unwrap();
        let model = extension_model_from_definition(
            "llama.cpp",
            &[],
            &ProviderConfigInput::default(),
            &definition,
        )
        .unwrap();
        assert_eq!(model.rank(), Some(3.0));
        assert_eq!(model.label(), Some("hf cache · draft for qwen3.8-27b"));
    }

    #[test]
    fn model_overrides_merge_fields() {
        let mut model = chat("a", "openai-completions");
        model.sampling_params = Some(json!({ "temperature": 1 }).as_object().unwrap().clone());
        model.input_limits = Some(
            pi_durable_rs_js::from_value(
                json!({ "images": { "maxPerMessage": 2, "resize": { "maxWidth": 10 } } }),
            )
            .unwrap(),
        );
        let override_: ModelsJsonModelOverride = pi_durable_rs_js::from_value(json!({
            "name": "Renamed",
            "cost": { "input": 3 },
            "samplingParams": { "top_p": 0.5 },
            "inputLimits": { "images": { "resize": { "maxHeight": 20 } } },
            "samplingParamsByThinkingLevel": { "high": { "temperature": 0.2 } },
        }))
        .unwrap();
        let merged = apply_model_override(&model, &override_);
        assert_eq!(merged.name, "Renamed");
        assert_eq!(merged.cost.input, 3.0);
        assert_eq!(merged.cost.output, 0.0);
        assert_eq!(
            serde_json::to_value(&merged.sampling_params).unwrap(),
            json!({ "temperature": 1, "top_p": 0.5 })
        );
        assert_eq!(
            serde_json::to_value(&merged.input_limits).unwrap(),
            json!({ "images": { "resize": { "maxWidth": 10.0, "maxHeight": 20.0 }, "maxPerMessage": 2.0 } })
        );
        assert_eq!(
            serde_json::to_value(&merged.sampling_params_by_thinking_level).unwrap(),
            json!({ "high": { "temperature": 0.2 } })
        );
    }

    #[tokio::test]
    async fn composes_auth_with_configured_key_and_headers() {
        let model_config = ModelConfig::default();
        let extension = ProviderConfigInput {
            api_key: Some("literal-key".into()),
            headers: Some(
                [("X-Team".to_owned(), "team".to_owned())]
                    .into_iter()
                    .collect(),
            ),
            auth_header: Some(true),
            ..ProviderConfigInput::default()
        };
        let provider = compose_model_provider(
            "p",
            Some(Arc::new(base_provider())),
            &model_config,
            Some(Arc::new(extension)),
        )
        .unwrap();
        assert_eq!(provider.name, "Base");
        let api_key = provider.auth.api_key.clone().unwrap();
        let input = ApiKeyAuthInput {
            ctx: pi_durable_rs_ai::auth::context::default_provider_auth_context(),
            credential: None,
            signal: pi_durable_rs_js::abort::AbortController::new()
                .signal()
                .clone(),
        };
        let check = (api_key.check.clone().unwrap())(input.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(check.source.as_deref(), Some("configured API key"));
        // The inherited resolve returns nothing for the configured key.
        assert_eq!((api_key.resolve)(input).await.unwrap(), None);

        let status = configured_request_auth_status(
            None,
            Some(&ProviderConfigInput {
                api_key: Some("literal".into()),
                ..ProviderConfigInput::default()
            }),
        );
        assert_eq!(status.unwrap().source, Some(AuthStatusSource::Fallback));
    }

    #[test]
    fn with_configured_auth_adds_the_bearer_header() {
        let auth = with_configured_auth(
            ModelAuth {
                api_key: Some("k".into()),
                ..ModelAuth::default()
            },
            None,
            true,
        )
        .unwrap();
        assert_eq!(
            auth.headers.unwrap()["Authorization"].as_deref(),
            Some("Bearer k")
        );
        let error = with_configured_auth(ModelAuth::default(), None, true).unwrap_err();
        assert_eq!(error.to_string(), "authHeader requires a resolved API key");
    }

    #[test]
    fn rejects_stream_simple_without_api_and_routes_unknown_apis() {
        let provider = compose_model_provider("q", None, &ModelConfig::default(), None).unwrap();
        // Without a base provider, models.json or an extension key, the fabricated API key auth still exists.
        assert_eq!(provider.auth.api_key.as_ref().unwrap().name, "API key");
        assert!(provider.auth.oauth.is_none());

        let extension = ProviderConfigInput {
            stream_simple: Some(Arc::new(|model, _, _| {
                pi_durable_rs_ai::utils::event_stream::lazy_stream(
                    model,
                    async { Err("unused".into()) },
                    None,
                    None,
                )
            })),
            ..ProviderConfigInput::default()
        };
        let error = validate_extension_provider("q", None, None, &extension).unwrap_err();
        assert_eq!(
            error.0,
            "Provider q: \"api\" is required when registering streamSimple."
        );
    }

    #[tokio::test]
    async fn streams_fail_for_an_api_without_implementation() {
        let provider = compose_model_provider("q", None, &ModelConfig::default(), None).unwrap();
        let model = chat("m", "no-such-api");
        let context = pi_durable_rs_ai::utils::transcript::normalize_context(
            &pi_durable_rs_ai::types::Context::default(),
        );
        let message = (provider.stream_simple)(&model, &context, None)
            .result()
            .await;
        assert_eq!(
            message.error_message.as_deref(),
            Some("No API provider registered for api: no-such-api")
        );
    }

    /// An API provider's stream that ends at once with a message from `model`, whose `responseId` says which of the
    /// provider's functions ran.
    fn finished_stream<TOptions: 'static>(response_id: &'static str) -> StreamFunction<TOptions> {
        Arc::new(
            move |model: &Model, _context: &TranscriptContext, _options| {
                let message = pi_durable_rs_ai::types::AssistantMessage {
                    api: model.api.clone(),
                    provider: model.provider.clone(),
                    model: model.id.clone(),
                    response_id: Some(response_id.to_owned()),
                    stop_reason: pi_durable_rs_ai::types::StopReason::Stop,
                    ..pi_durable_rs_ai::types::AssistantMessage::default()
                };
                let stream = AssistantMessageEventStream::new();
                stream.end(Some(message));
                stream
            },
        )
    }

    fn api_provider(api: &str) -> ApiProvider {
        ApiProvider {
            api: api.to_owned(),
            stream: finished_stream("stream"),
            stream_simple: finished_stream("streamSimple"),
        }
    }

    async fn load_models_json(models_json: Value) -> (tempfile::TempDir, ModelConfig) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        std::fs::write(&path, models_json.to_string()).unwrap();
        let config = ModelConfig::load(path.to_str()).await;
        assert_eq!(config.get_error(), None);
        (dir, config)
    }

    /// A fetch that records each request's URL and answers with one Anthropic Messages SSE response whose text is
    /// "Hello".
    fn anthropic_sse_fetch(
        urls: Arc<parking_lot::Mutex<Vec<String>>>,
    ) -> pi_durable_rs_ai::types::FetchFunction {
        let events = [
            json!({ "type": "message_start", "message": { "id": "msg_test", "usage": { "input_tokens": 1, "output_tokens": 0 } } }),
            json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
            json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "Hello" } }),
            json!({ "type": "content_block_stop", "index": 0 }),
            json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "input_tokens": 1, "output_tokens": 1 } }),
            json!({ "type": "message_stop" }),
        ];
        let body = events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        Arc::new(move |request: reqwest::Request| {
            urls.lock().push(request.url().to_string());
            let response: reqwest::Response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(body.clone())
                .unwrap()
                .into();
            async move { Ok(response) }.boxed()
        })
    }

    /// Streams `model` through `provider` with a fake Anthropic fetch, and returns the message and the URLs fetched.
    async fn stream_through_anthropic_fetch(
        provider: &Provider,
        model: &Model,
    ) -> (pi_durable_rs_ai::types::AssistantMessage, Vec<String>) {
        let urls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut options = SimpleStreamOptions::default();
        options.base.base.api_key = Some("test-key".to_owned());
        options.base.base.fetch = Some(anthropic_sse_fetch(urls.clone()));
        let context = pi_durable_rs_ai::utils::transcript::normalize_context(
            &pi_durable_rs_js::from_value(
                json!({ "messages": [{ "role": "user", "content": "Hi", "timestamp": 1 }] }),
            )
            .unwrap(),
        );
        let message = (provider.stream_simple)(model, &context, Some(options))
            .result()
            .await;
        let urls = urls.lock().clone();
        (message, urls)
    }

    fn text_of(message: &pi_durable_rs_ai::types::AssistantMessage) -> String {
        message
            .content
            .iter()
            .filter_map(|content| match content {
                pi_durable_rs_ai::types::AssistantContent::Text(text) => {
                    Some(text.text.to_string())
                }
                _ => None,
            })
            .collect()
    }

    // The registry starts with the built-in APIs, so a models.json provider with no built-in base streams through the
    // built-in Anthropic Messages API.
    #[tokio::test]
    async fn a_models_json_provider_without_base_streams_through_a_built_in_api() {
        let (_dir, model_config) = load_models_json(json!({
            "providers": {
                "proxy": {
                    "baseUrl": "https://proxy.example",
                    "api": "anthropic-messages",
                    "apiKey": "proxy-key",
                    "models": [{ "id": "claude-proxy" }]
                }
            }
        }))
        .await;
        let provider = compose_model_provider("proxy", None, &model_config, None).unwrap();
        let models = (provider.get_models)().unwrap();
        let model = models
            .iter()
            .find(|model| model.id == "claude-proxy")
            .unwrap();
        assert_eq!(model.api, "anthropic-messages");

        let (message, urls) = stream_through_anthropic_fetch(&provider, model).await;
        assert_eq!(message.error_message, None);
        assert_eq!(
            message.stop_reason,
            pi_durable_rs_ai::types::StopReason::Stop
        );
        assert_eq!(text_of(&message), "Hello");
        assert_eq!(urls, ["https://proxy.example/v1/messages?beta=true"]);
    }

    // A models.json model whose API the base provider has no model of streams through the registered built-in API.
    #[tokio::test]
    async fn a_models_json_model_of_an_api_the_base_lacks_streams_through_a_built_in_api() {
        let (_dir, model_config) = load_models_json(json!({
            "providers": {
                "p": {
                    "baseUrl": "https://proxy.example",
                    "models": [{ "id": "claude-extra", "api": "anthropic-messages" }]
                }
            }
        }))
        .await;
        let base_models = vec![chat("a", "openai-completions")];
        let base = Provider {
            get_models: Arc::new(move || Ok(base_models.clone())),
            ..base_provider()
        };
        let provider =
            compose_model_provider("p", Some(Arc::new(base)), &model_config, None).unwrap();
        let models = (provider.get_models)().unwrap();
        let model = models
            .iter()
            .find(|model| model.id == "claude-extra")
            .unwrap();
        assert_eq!(model.api, "anthropic-messages");

        let (message, urls) = stream_through_anthropic_fetch(&provider, model).await;
        assert_eq!(message.error_message, None);
        assert_eq!(text_of(&message), "Hello");
        assert_eq!(urls, ["https://proxy.example/v1/messages?beta=true"]);
    }

    // `registerBuiltInApiProviders` registers the built-in APIs in BUILTIN_APIS's order and keeps an
    // override registered for a built-in api id.
    #[test]
    fn the_registry_starts_with_the_built_in_apis() {
        let apis = get_api_providers()
            .into_iter()
            .map(|provider| provider.api)
            .filter(|api| !api.starts_with("registry-test-"))
            .collect::<Vec<_>>();
        assert_eq!(apis, ["anthropic-messages", "openai-codex-responses"]);

        // On a registry that already holds an override, the override stays and keeps its place.
        let mut registry = IndexMap::new();
        register_api_provider_in(
            &mut registry,
            api_provider("openai-codex-responses"),
            Some("ext"),
        );
        register_built_in_api_providers_in(&mut registry);
        assert_eq!(
            registry.keys().collect::<Vec<_>>(),
            ["openai-codex-responses", "anthropic-messages"]
        );
        assert_eq!(
            registry["openai-codex-responses"].source_id.as_deref(),
            Some("ext")
        );
    }

    fn registered_apis() -> Vec<Api> {
        get_api_providers()
            .into_iter()
            .map(|provider| provider.api)
            .filter(|api| api.starts_with("registry-test-"))
            .collect()
    }

    // The registry (`registerApiProvider`, `getApiProvider`, `unregisterApiProviders`). The registry is
    // global, so this one test holds every API name starting with `registry-test-`.
    #[tokio::test]
    async fn the_api_provider_registry_follows_compat_ts() {
        let context = pi_durable_rs_ai::utils::transcript::normalize_context(
            &pi_durable_rs_ai::types::Context::default(),
        );

        register_api_provider(api_provider("registry-test-a"), Some("ext-1"));
        register_api_provider(api_provider("registry-test-b"), None);
        register_api_provider(api_provider("registry-test-c"), Some("ext-2"));
        // Registering an API again replaces its provider and keeps its place, as `Map.set` does.
        register_api_provider(api_provider("registry-test-a"), Some("ext-1"));
        assert_eq!(
            registered_apis(),
            ["registry-test-a", "registry-test-b", "registry-test-c"]
        );

        // `wrapStream` and `wrapStreamSimple` throw on a model of another API.
        let provider = get_api_provider("registry-test-a").unwrap();
        let other = chat("m", "registry-test-b");
        let error = (provider.stream)(&other, &context, None).err().unwrap();
        assert_eq!(
            error.0,
            "Mismatched api: registry-test-b expected registry-test-a"
        );
        let error = (provider.stream_simple)(&other, &context, None)
            .err()
            .unwrap();
        assert_eq!(
            error.0,
            "Mismatched api: registry-test-b expected registry-test-a"
        );
        let own = chat("m", "registry-test-a");
        let message = (provider.stream_simple)(&own, &context, None)
            .unwrap()
            .result()
            .await;
        assert_eq!(message.response_id.as_deref(), Some("streamSimple"));

        // A composed provider without a base streams a model of a registered API through it.
        let composed = compose_model_provider("q", None, &ModelConfig::default(), None).unwrap();
        let message = (composed.stream_simple)(&own, &context, None)
            .result()
            .await;
        assert_eq!(message.response_id.as_deref(), Some("streamSimple"));
        let message = (composed.stream)(&own, &context, None).result().await;
        assert_eq!(message.response_id.as_deref(), Some("stream"));

        // `unregisterApiProviders` removes the providers of one source only.
        unregister_api_providers("ext-1");
        assert_eq!(registered_apis(), ["registry-test-b", "registry-test-c"]);
        assert!(get_api_provider("registry-test-a").is_none());
        unregister_api_providers("ext-2");
        assert_eq!(registered_apis(), ["registry-test-b"]);
    }
}
