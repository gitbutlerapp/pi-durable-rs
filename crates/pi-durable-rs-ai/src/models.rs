//! - `Provider` is a struct of shared closures; optional methods are `Option`s. `Provider::default()` has no models
//!   and streams that end with an error, so callers can write `Provider { id, stream, ..Provider::default() }`.
//! - `Models` and `MutableModels` are traits; `create_models` returns an `Arc<dyn MutableModels>`. `get_auth` takes an
//!   [`AuthTarget`]: a provider id or a model.
//! - A provider's `get_models` and `get_all_models` return their error as `Err`. `get_models` and `get_all_models` of
//!   `Models` treat a provider that returns `Err` as having no models; `get_available` and `get_all_available` return
//!   the error.
//! - Chat, image and classifier models are separate types, so the type system rules out a model of the wrong type.
//! - `AnyModel` holds only the types this version knows, so models are filtered where they are read from JSON:
//!   `ModelsStoreEntry` reads its `models` with [`deserialize_known_models`], and a `fetch_models` that parses a remote
//!   catalog reads it with [`known_models`]. Both drop models of unknown types and keep the rest.
//! - `ModelsPublication.persist` is `Option<ModelsPersist>`: `None` leaves storage unchanged, and
//!   `ModelsPersist::Delete` deletes the entry.
//! - The `Models*` options are [`ModelsOptions`] over the provider options type: the options plus
//!   `transform_headers`. Stream options are `ProviderStreamOptions`, whose `extra` holds an API's own options by
//!   name.
//! - Work that keeps running when a caller stops waiting (a refresh phase, a publication, a credential mutation) runs
//!   on a tokio task, so a raced wait that the signal ends does not drop it.
//! - Errors are `ProviderError`s (the same boxed error as `AuthError`): a `ModelsError`, an `AbortedError` with the
//!   signal's reason, or what a provider or store returned.

use std::collections::{HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared, join_all, try_join_all};
use indexmap::{IndexMap, IndexSet};
use parking_lot::{Mutex, RwLock};
use pi_durable_rs_js::abort::{AbortController, AbortSignal};
use serde_json::Value;
use tokio::sync::oneshot;

use crate::auth::context::default_provider_auth_context;
use crate::auth::credential_store::InMemoryCredentialStore;
use crate::auth::resolve::{
    AuthProvider, AuthResolutionOverrides, refresh_stored_oauth_credential, resolve_provider_auth,
};
use crate::auth::types::{
    ApiKeyAuthInput, ApiKeyCredential, AuthCheck, AuthContext, AuthError, AuthInteraction,
    AuthOperationOptions, AuthResult, AuthType, Credential, CredentialStore, LoginOptions,
    OAuthCredential, ProviderAuth, ProviderAuthInteraction, aborted_error, race_with_signal,
    throw_if_aborted,
};
use crate::models_store::{
    InMemoryModelsStore, ModelsStore, ModelsStoreEntry, ModelsStoreOperationOptions,
};
use crate::telemetry::{ObservedRequestOptions, observe_model_request};
use crate::types::{
    AnyModel, Api, AssistantImages, AssistantMessage, AssistantMessageEventStream, BaseModel,
    CancelDeferredFunction, ClassifierApi, ClassifierContext, ClassifierFunction, ClassifierModel,
    ClassifierOptions, ClassifierResult, Context, DeferredCancelOptions, DeferredFetchOptions,
    DeferredHandle, FetchDeferredFunction, ImageApi, ImageModel, ImagesContext, ImagesFunction,
    ImagesOptions, Model, ModelCostRates, ModelThinkingLevel, ModelType, ProviderClassifier,
    ProviderError, ProviderHeaders, ProviderImages, ProviderRequestOptions, ProviderStreamOptions,
    ProviderStreams, SimpleStreamOptions, StreamFunction, ThinkingLevelMap, Usage, UsageCost,
};
use crate::utils::abort::operation_signal;
use crate::utils::event_stream::{LazySource, lazy_stream};
use crate::utils::identity::{
    ClientIdentity, ClientIdentityTarget, get_open_code_session_headers, merge_client_identity,
};
use crate::utils::model_operations::{
    assert_classifier_input_supported, classifier_error_result, image_error_result,
};
use crate::utils::transcript::normalize_context;

pub use crate::auth::resolve::{ModelsError, ModelsErrorCode};
pub use crate::telemetry::AI_TELEMETRY_SCHEMA;
pub use crate::utils::model_operations::{get_model_type, is_model_type};

fn now_ms() -> f64 {
    pi_durable_rs_js::globals::date_now()
}

fn models_error(
    code: ModelsErrorCode,
    message: impl Into<String>,
    cause: Option<AuthError>,
) -> AuthError {
    Box::new(ModelsError::new(code, message, cause.map(Arc::from)))
}

/// What a publication does to the persisted catalog.
#[derive(Clone, Debug, PartialEq)]
pub enum ModelsPersist {
    /// Write this entry.
    Write(ModelsStoreEntry),
    /// Delete the entry.
    Delete,
}

/// Optional synchronous update of provider-private in-memory catalog state.
pub type ModelsUpdateFn = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub struct ModelsPublication {
    /// Provider-selected persisted catalog. Omit to leave storage unchanged; `Delete` deletes it.
    pub persist: Option<ModelsPersist>,
    /// Optional synchronous update of provider-private in-memory catalog state.
    pub update: Option<ModelsUpdateFn>,
}

/// `publish()` of a `RefreshModelsContext`.
pub type PublishFn =
    Arc<dyn Fn(ModelsPublication) -> BoxFuture<'static, Result<bool, ProviderError>> + Send + Sync>;

#[derive(Clone)]
pub struct RefreshModelsContext {
    /// Effective configured credential. OAuth credentials are refreshed before network access.
    pub credential: Option<Credential>,
    /// Immutable provider-scoped catalog snapshot captured before this refresh phase.
    pub stored: Option<ModelsStoreEntry>,
    /// Generation-checked publication. Persistence policy remains provider-owned;
    /// the update runs synchronously only after the selected persistence mutation.
    pub publish: PublishFn,
    /// False during offline/cache-only initialization.
    pub allow_network: bool,
    /// Bypass provider freshness checks and fetch immediately when network access is allowed.
    pub force: Option<bool>,
    /// Always present, including when the public refresh caller omits its optional signal.
    pub signal: AbortSignal,
    /// Base URL of the registered provider, including configuration overrides that wrappers apply
    /// outside the provider receiving this context.
    pub base_url: Option<String>,
}

impl RefreshModelsContext {
    /// `context.publish(publication)`.
    pub fn publish(
        &self,
        publication: ModelsPublication,
    ) -> BoxFuture<'static, Result<bool, ProviderError>> {
        (self.publish)(publication)
    }
}

#[derive(Clone, Debug, Default)]
pub struct ModelsRefreshOptions {
    pub allow_network: Option<bool>,
    /// Restrict refresh to these provider IDs. Unknown and static providers are ignored.
    pub providers: Option<Vec<String>>,
    /// Bypass provider freshness checks and fetch immediately when network access is allowed.
    pub force: Option<bool>,
    pub signal: Option<AbortSignal>,
}

#[derive(Debug, Default)]
pub struct ModelsRefreshResult {
    pub aborted: bool,
    pub errors: IndexMap<String, ProviderError>,
}

/// `transformHeaders` of `ModelsRequestTransforms`.
pub type TransformHeadersFn =
    Arc<dyn Fn(ProviderHeaders) -> BoxFuture<'static, ProviderHeaders> + Send + Sync>;

#[derive(Clone, Default)]
pub struct ModelsRequestTransforms {
    /// Transform fully assembled model/auth/request headers before provider dispatch.
    pub transform_headers: Option<TransformHeadersFn>,
}

/// `TOptions & ModelsRequestTransforms`: request options plus the Models-only transforms.
#[derive(Clone, Default)]
pub struct ModelsOptions<TOptions> {
    pub base: TOptions,
    pub transforms: ModelsRequestTransforms,
}

impl<TOptions> Deref for ModelsOptions<TOptions> {
    type Target = TOptions;

    fn deref(&self) -> &TOptions {
        &self.base
    }
}

impl<TOptions> DerefMut for ModelsOptions<TOptions> {
    fn deref_mut(&mut self) -> &mut TOptions {
        &mut self.base
    }
}

impl<TOptions> From<TOptions> for ModelsOptions<TOptions> {
    fn from(base: TOptions) -> Self {
        Self {
            base,
            transforms: ModelsRequestTransforms::default(),
        }
    }
}

pub type ModelsApiStreamOptions = ModelsOptions<ProviderStreamOptions>;
pub type ModelsSimpleStreamOptions = ModelsOptions<SimpleStreamOptions>;
pub type ModelsDeferredFetchOptions = ModelsOptions<DeferredFetchOptions>;
pub type ModelsDeferredCancelOptions = ModelsOptions<DeferredCancelOptions>;
pub type ModelsImagesOptions = ModelsOptions<ImagesOptions>;
pub type ModelsClassifierOptions = ModelsOptions<ClassifierOptions>;

const KNOWN_MODEL_TYPES: [&str; 3] = ["chat", "image", "classifier"];

/// Models from stores and remote sources may have types that only newer versions know.
pub(crate) fn has_known_model_type(model: &Value) -> bool {
    // `getModelType`: a model without `type` (or with `type: null`) is a chat model.
    match model.get("type") {
        None | Some(Value::Null) => true,
        Some(Value::String(r#type)) => KNOWN_MODEL_TYPES.contains(&r#type.as_str()),
        Some(_) => false,
    }
}

/// Reads models from a store or a remote source, dropping those whose type this version does not know.
pub fn known_models(models: Vec<Value>) -> Result<Vec<AnyModel>, serde_json::Error> {
    models
        .into_iter()
        .filter(has_known_model_type)
        .map(pi_durable_rs_js::from_value)
        .collect()
}

/// `deserialize_with` for a list of stored or fetched models: [`known_models`].
pub fn deserialize_known_models<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<AnyModel>, D::Error> {
    let models = <Vec<Value> as serde::Deserialize>::deserialize(deserializer)?;
    known_models(models).map_err(serde::de::Error::custom)
}

/// What the network phase of `refreshModels` needs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RefreshModelsAuth {
    /// Receives the effective credential, so an expired OAuth token is refreshed first.
    #[default]
    Credential,
    /// For catalogs served by a source other than the provider: the phase still runs only when the provider is
    /// configured, but OAuth is never refreshed for it and `context.credential` is undefined.
    Configured,
}

pub type GetModelsFn = Arc<dyn Fn() -> Result<Vec<Model>, ProviderError> + Send + Sync>;
pub type GetAllModelsFn = Arc<dyn Fn() -> Result<Vec<AnyModel>, ProviderError> + Send + Sync>;
pub type RefreshModelsFn = Arc<
    dyn Fn(RefreshModelsContext) -> BoxFuture<'static, Result<(), ProviderError>> + Send + Sync,
>;
pub type GetDefaultModelIdFn = Arc<dyn Fn() -> Result<Option<String>, ProviderError> + Send + Sync>;
pub type FilterModelsFn = Arc<dyn Fn(&[Model], Option<&Credential>) -> Vec<Model> + Send + Sync>;
pub type FilterAllModelsFn =
    Arc<dyn Fn(&[AnyModel], Option<&Credential>) -> Vec<AnyModel> + Send + Sync>;

/// A provider is the concrete runtime unit. It owns id/name/base metadata,
/// auth methods, model listing, and the operations its models support
/// (streaming, image generation, classification).
#[derive(Clone)]
pub struct Provider {
    pub id: String,
    pub name: String,

    pub base_url: Option<String>,
    pub headers: Option<ProviderHeaders>,

    /// Required: at least one of `apiKey`/`oauth`. Every provider has auth
    /// semantics — even providers with only ambient credentials (env vars, AWS
    /// profiles, ADC files) and keyless local servers provide `apiKey` auth
    /// whose `resolve()` reports whether the provider is configured.
    /// `Models.getAuth()` returns undefined when the provider is unconfigured.
    pub auth: ProviderAuth,

    /// Current known chat models, sync. Static providers return their catalog;
    /// dynamic providers return the list as of the last `refreshModels()` (empty
    /// before the first). Must not throw; `Models` treats a throwing
    /// implementation as having no models.
    pub get_models: GetModelsFn,

    /// Current known models of every type, sync, with the same contract as
    /// `getModels()`. Providers with only chat models may omit it; `Models` then
    /// uses `getModels()`. Model ids are unique within each type; one upstream
    /// model may have separate entries for different operations.
    pub get_all_models: Option<GetAllModelsFn>,

    /// Recommended chat model for the current account, if known. Read synchronously
    /// from memory, without I/O. Dynamic providers update it in [`Provider::refresh_models`].
    pub get_default_model_id: Option<GetDefaultModelIdFn>,

    /// Dynamic providers only: restore `context.stored` and optionally fetch a newer list using
    /// the effective credential. Implementations retain their previous list on failure, publish
    /// persistence and synchronous state changes through `context.publish()`, and honor the
    /// shared abort signal for blocking work.
    pub refresh_models: Option<RefreshModelsFn>,

    /// What the network phase of `refreshModels` needs. "credential" (the default) receives the
    /// effective credential, so an expired OAuth token is refreshed first. "configured" is for catalogs
    /// served by a source other than the provider, such as pi.dev: the phase still runs only when the
    /// provider is configured, but OAuth is never refreshed for it and `context.credential` is undefined.
    pub refresh_models_auth: Option<RefreshModelsAuth>,

    /// Optional provider policy for credential-specific model availability.
    /// `getModels()` remains the complete synchronous chat catalog; `Models.getAvailable()`
    /// applies this filter after confirming that provider auth is configured.
    pub filter_models: Option<FilterModelsFn>,

    /// Optional credential-specific availability policy across every model type.
    /// Without it, `Models.getAllAvailable()` applies `filterModels` to chat models
    /// and keeps every other model.
    pub filter_all_models: Option<FilterAllModelsFn>,

    /// Chat APIs `stream` and `stream_simple` implement, also before the provider lists a model on them.
    /// Callers also treat an api as implemented when the provider lists a chat model on it, so `None` changes
    /// nothing.
    pub chat_apis: Option<Vec<Api>>,

    /// Stream a normalized transcript. `Models` normalizes the caller's `Context` before dispatching here.
    pub stream: StreamFunction<ProviderStreamOptions>,

    pub stream_simple: StreamFunction<SimpleStreamOptions>,
    pub fetch_deferred: Option<FetchDeferredFunction>,
    pub cancel_deferred: Option<CancelDeferredFunction>,

    /// Image APIs `generate_images` implements, also before the provider lists a model on them. Callers
    /// also treat an api as implemented when the provider lists an image model on it, so `None` changes nothing.
    pub image_apis: Option<Vec<ImageApi>>,

    /// Present when the provider supports dedicated image models. Never rejects.
    pub generate_images: Option<ImagesFunction<ImagesOptions>>,

    /// Classifier APIs `classify` implements, also before the provider lists a model on them. Callers
    /// also treat an api as implemented when the provider lists a classifier model on it, so `None` changes
    /// nothing.
    pub classifier_apis: Option<Vec<ClassifierApi>>,

    /// Present when the provider supports structured classifier models. Never rejects.
    pub classify: Option<ClassifierFunction<ClassifierOptions>>,
}

fn missing_stream(model: &Model, signal: Option<AbortSignal>) -> AssistantMessageEventStream {
    let message = format!("Provider {} has no stream implementation", model.provider);
    lazy_stream(
        model,
        async move { Err(models_error(ModelsErrorCode::Stream, message, None)) },
        None,
        signal,
    )
}

impl Default for Provider {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: String::new(),
            base_url: None,
            headers: None,
            auth: ProviderAuth::default(),
            get_models: Arc::new(|| Ok(Vec::new())),
            get_all_models: None,
            get_default_model_id: None,
            refresh_models: None,
            refresh_models_auth: None,
            filter_models: None,
            filter_all_models: None,
            chat_apis: None,
            stream: Arc::new(|model, _context, options| {
                missing_stream(model, options.and_then(|options| options.signal.clone()))
            }),
            stream_simple: Arc::new(|model, _context, options| {
                missing_stream(model, options.and_then(|options| options.signal.clone()))
            }),
            fetch_deferred: None,
            cancel_deferred: None,
            image_apis: None,
            generate_images: None,
            classifier_apis: None,
            classify: None,
        }
    }
}

impl std::fmt::Debug for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Provider")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("base_url", &self.base_url)
            .finish_non_exhaustive()
    }
}

impl Provider {
    /// `provider.getModels()`, with a throw as no models.
    fn models_or_empty(&self) -> Vec<Model> {
        (self.get_models)().unwrap_or_default()
    }

    /// `provider.getAllModels?.() ?? provider.getModels()`, with a throw as no models.
    fn all_models_or_empty(&self) -> Vec<AnyModel> {
        self.all_models().unwrap_or_default()
    }

    /// `provider.getAllModels?.() ?? provider.getModels()`.
    pub fn all_models(&self) -> Result<Vec<AnyModel>, ProviderError> {
        match &self.get_all_models {
            Some(get_all_models) => get_all_models(),
            None => Ok((self.get_models)()?
                .into_iter()
                .map(AnyModel::Chat)
                .collect()),
        }
    }
}

/// The `providerOrModel` argument of `getAuth`: a provider id, or a model whose static headers join the auth.
#[derive(Clone, Copy, Debug)]
pub enum AuthTarget<'a> {
    Provider(&'a str),
    Model(&'a AnyModel),
}

impl<'a> From<&'a str> for AuthTarget<'a> {
    fn from(provider: &'a str) -> Self {
        Self::Provider(provider)
    }
}

impl<'a> From<&'a AnyModel> for AuthTarget<'a> {
    fn from(model: &'a AnyModel) -> Self {
        Self::Model(model)
    }
}

/// Runtime collection of providers plus auth application and request
/// convenience. Providers own request behavior; `Models` resolves auth and
/// delegates each request to the provider that owns the model.
///
/// Read accessors come in three flavors: the unqualified ones (`getModels`,
/// `getModel`, `getAvailable`) return chat models, the `*OfType` accessors
/// return one model type, and `getAllModels`/`getAllAvailable` return every type.
#[async_trait]
pub trait Models: Send + Sync {
    fn get_providers(&self) -> Vec<Arc<Provider>>;
    fn get_provider(&self, id: &str) -> Option<Arc<Provider>>;

    /// Sync read of last-known chat models from one provider or all providers.
    /// Best-effort: a provider whose `getModels()` throws yields no models.
    fn get_models(&self, provider: Option<&str>) -> Vec<Model>;

    /// Sync runtime chat model lookup against last-known lists. Dynamic model lists
    /// are typed as `Model<Api>`; narrow with the `hasApi()` type guard.
    fn get_model(&self, provider: &str, id: &str) -> Option<Model>;

    /// Sync read of last-known models of one type from one provider or all providers.
    fn get_models_of_type(&self, r#type: ModelType, provider: Option<&str>) -> Vec<AnyModel>;

    /// Sync runtime lookup of a model of one type against last-known lists.
    fn get_model_of_type(&self, r#type: ModelType, provider: &str, id: &str) -> Option<AnyModel>;

    /// Sync read of last-known models of every type from one provider or all providers.
    fn get_all_models(&self, provider: Option<&str>) -> Vec<AnyModel>;

    /// Refresh selected configured dynamic providers concurrently (all when `providers` is omitted).
    /// Provider errors and cancellation are returned without rejecting; static, unknown, and
    /// unconfigured providers are skipped.
    async fn refresh(&self, options: ModelsRefreshOptions) -> ModelsRefreshResult;

    /// Check whether a provider has complete auth configuration without refreshing OAuth.
    async fn check_auth(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<AuthCheck>, AuthError>;

    /// Return chat models whose providers have complete auth configuration.
    async fn get_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<Model>, AuthError>;

    /// Return models of one type whose providers have complete auth configuration.
    async fn get_available_of_type(
        &self,
        r#type: ModelType,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError>;

    /// Return models of every type whose providers have complete auth configuration.
    async fn get_all_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError>;

    /// Resolve provider-scoped auth by provider id, or provider auth plus static
    /// model headers when passed a model. Includes a source label for status UI.
    /// Resolves `undefined` when the provider is unknown or unconfigured.
    /// Rejects with `ModelsError`: code "oauth" when a token refresh fails (the
    /// stored credential is preserved for retry; re-login fixes it), code "auth"
    /// when api-key resolution or the credential store fails. Request paths
    /// surface rejections as stream errors.
    async fn get_auth(
        &self,
        target: AuthTarget<'_>,
        overrides: Option<AuthResolutionOverrides>,
    ) -> Result<Option<AuthResult>, AuthError>;

    /// Run a provider-owned login flow and persist its returned credential.
    async fn login(
        &self,
        provider_id: &str,
        r#type: AuthType,
        interaction: AuthInteraction,
        options: Option<LoginOptions>,
    ) -> Result<Credential, AuthError>;

    /// Remove the stored credential for a provider.
    async fn logout(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError>;

    fn stream(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessageEventStream;

    async fn complete(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessage;

    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessageEventStream;

    async fn complete_simple(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessage;

    fn stream_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessageEventStream;

    async fn fetch_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessage;

    async fn cancel_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredCancelOptions>,
    ) -> Result<(), AuthError>;

    /// Generate images through the owning provider with auth resolved like
    /// `stream()`. Never rejects: unknown providers, unconfigured auth, and
    /// providers without `generateImages` return an error `AssistantImages`.
    async fn generate_images(
        &self,
        model: &ImageModel,
        context: &ImagesContext,
        options: Option<ModelsImagesOptions>,
    ) -> AssistantImages;

    /// Classify structured state through the owning provider. Never rejects.
    async fn classify(
        &self,
        model: &ClassifierModel,
        context: &ClassifierContext,
        options: Option<ModelsClassifierOptions>,
    ) -> ClassifierResult;
}

pub trait MutableModels: Models {
    /// Upsert/replace by provider.id. Provider ids are unique.
    fn set_provider(&self, provider: Provider);
    fn delete_provider(&self, id: &str);
    fn clear_providers(&self);
}

#[derive(Clone, Default)]
pub struct CreateModelsOptions {
    pub credentials: Option<Arc<dyn CredentialStore>>,
    pub models_store: Option<Arc<dyn ModelsStore>>,
    pub auth_context: Option<Arc<dyn AuthContext>>,
    /// Default identity of every request; a request's `identity` overrides it field by field.
    pub identity: Option<ClientIdentity>,
}

/// `override_`'s headers over `base`'s, names compared case-insensitively: an override replaces every base header
/// of its name in any case. `None` when both are.
pub fn merge_headers(
    base: Option<&ProviderHeaders>,
    override_: Option<&ProviderHeaders>,
) -> Option<ProviderHeaders> {
    if base.is_none() && override_.is_none() {
        return None;
    }
    let mut merged = base.cloned().unwrap_or_default();
    for (name, value) in override_.into_iter().flatten() {
        let lower_name = name.to_lowercase();
        merged.retain(|existing_name, _| existing_name.to_lowercase() != lower_name);
        merged.insert(name.clone(), value.clone());
    }
    Some(merged)
}

/// Static model headers as `ProviderHeaders`.
fn model_headers(headers: &IndexMap<String, String>) -> ProviderHeaders {
    headers
        .iter()
        .map(|(name, value)| (name.clone(), Some(value.clone())))
        .collect()
}

/// A model `applyAuth` can send a request for: `{ ...model, baseUrl }` sets its base URL.
trait RequestModel: BaseModel + Clone + Send + Sync + 'static {
    fn set_base_url(&mut self, base_url: String);
}

impl RequestModel for Model {
    fn set_base_url(&mut self, base_url: String) {
        self.base_url = base_url;
    }
}

impl RequestModel for ImageModel {
    fn set_base_url(&mut self, base_url: String) {
        self.base_url = base_url;
    }
}

impl RequestModel for ClassifierModel {
    fn set_base_url(&mut self, base_url: String) {
        self.base_url = base_url;
    }
}

/// The `ProviderRequestOptions` fields of a request options type that `applyAuth` reads and sets.
trait RequestOptions: Default + Send + 'static {
    type Model;
    fn request(&self) -> &ProviderRequestOptions<Self::Model>;
    fn request_mut(&mut self) -> &mut ProviderRequestOptions<Self::Model>;
    /// `"sessionId" in options && typeof options.sessionId === "string"`.
    fn session_id(&self) -> Option<&str> {
        None
    }
    /// The `reasoning` option telemetry records.
    fn reasoning(&self) -> Option<Value> {
        None
    }
}

impl RequestOptions for ProviderStreamOptions {
    type Model = Model;
    fn request(&self) -> &ProviderRequestOptions<Model> {
        &self.base.base
    }
    fn request_mut(&mut self) -> &mut ProviderRequestOptions<Model> {
        &mut self.base.base
    }
    fn session_id(&self) -> Option<&str> {
        self.base.session_id.as_deref()
    }
    fn reasoning(&self) -> Option<Value> {
        self.extra.get("reasoning").cloned()
    }
}

impl RequestOptions for SimpleStreamOptions {
    type Model = Model;
    fn request(&self) -> &ProviderRequestOptions<Model> {
        &self.base.base
    }
    fn request_mut(&mut self) -> &mut ProviderRequestOptions<Model> {
        &mut self.base.base
    }
    fn session_id(&self) -> Option<&str> {
        self.base.session_id.as_deref()
    }
    fn reasoning(&self) -> Option<Value> {
        self.reasoning
            .and_then(|reasoning| serde_json::to_value(reasoning).ok())
    }
}

impl RequestOptions for DeferredFetchOptions {
    type Model = Model;
    fn request(&self) -> &ProviderRequestOptions<Model> {
        &self.base
    }
    fn request_mut(&mut self) -> &mut ProviderRequestOptions<Model> {
        &mut self.base
    }
}

impl RequestOptions for ProviderRequestOptions<Model> {
    type Model = Model;
    fn request(&self) -> &ProviderRequestOptions<Model> {
        self
    }
    fn request_mut(&mut self) -> &mut ProviderRequestOptions<Model> {
        self
    }
}

impl RequestOptions for ImagesOptions {
    type Model = ImageModel;
    fn request(&self) -> &ProviderRequestOptions<ImageModel> {
        &self.base
    }
    fn request_mut(&mut self) -> &mut ProviderRequestOptions<ImageModel> {
        &mut self.base
    }
    fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }
}

impl RequestOptions for ClassifierOptions {
    type Model = ClassifierModel;
    fn request(&self) -> &ProviderRequestOptions<ClassifierModel> {
        &self.base
    }
    fn request_mut(&mut self) -> &mut ProviderRequestOptions<ClassifierModel> {
        &mut self.base
    }
    fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }
}

/// What `observeModelRequest` reads of a request's options.
fn observed_options<O: RequestOptions>(
    options: Option<&ModelsOptions<O>>,
) -> Option<ObservedRequestOptions> {
    options.map(|options| ObservedRequestOptions {
        telemetry: options.base.request().telemetry.clone(),
        reasoning: options.base.reasoning(),
    })
}

fn request_signal<O: RequestOptions>(options: Option<&ModelsOptions<O>>) -> Option<AbortSignal> {
    options.and_then(|options| options.base.request().signal.clone())
}

/// One per-provider publication in flight: its token and the future that settles when it does.
type PublicationTail = (u64, Shared<BoxFuture<'static, ()>>);

/// The first half of `supersedeProviderRefresh`: the next generation, and the controller it supersedes, which the
/// caller aborts once the lock is released.
fn bump_refresh_generation(
    state: &mut RefreshState,
    provider_id: &str,
) -> (u64, Option<AbortController>) {
    let generation = state.generations.get(provider_id).copied().unwrap_or(0) + 1;
    state.generations.insert(provider_id.to_owned(), generation);
    (generation, state.controllers.remove(provider_id))
}

#[derive(Default)]
struct RefreshState {
    generations: HashMap<String, u64>,
    controllers: HashMap<String, AbortController>,
    publication_chains: HashMap<String, PublicationTail>,
    next_publication: u64,
}

struct ModelsInner {
    providers: RwLock<IndexMap<String, Arc<Provider>>>,
    credentials: Arc<dyn CredentialStore>,
    models_store: Arc<dyn ModelsStore>,
    auth_context: Arc<dyn AuthContext>,
    identity: Option<ClientIdentity>,
    refresh: Mutex<RefreshState>,
}

/// The shared state of a `ModelsImpl` is behind an `Arc`, so spawned refresh work and lazy streams can hold it.
struct ModelsImpl {
    inner: Arc<ModelsInner>,
}

impl ModelsImpl {
    fn new(options: Option<CreateModelsOptions>) -> Self {
        let options = options.unwrap_or_default();
        Self {
            inner: Arc::new(ModelsInner {
                providers: RwLock::new(IndexMap::new()),
                credentials: options
                    .credentials
                    .unwrap_or_else(|| Arc::new(InMemoryCredentialStore::new())),
                models_store: options
                    .models_store
                    .unwrap_or_else(|| Arc::new(InMemoryModelsStore::new())),
                auth_context: options
                    .auth_context
                    .unwrap_or_else(default_provider_auth_context),
                identity: options.identity,
                refresh: Mutex::new(RefreshState::default()),
            }),
        }
    }
}

impl ModelsInner {
    fn provider(&self, id: &str) -> Option<Arc<Provider>> {
        self.providers.read().get(id).cloned()
    }

    fn providers(&self) -> Vec<Arc<Provider>> {
        self.providers.read().values().cloned().collect()
    }

    fn get_models(&self, provider: Option<&str>) -> Vec<Model> {
        if let Some(provider) = provider {
            let Some(entry) = self.provider(provider) else {
                return Vec::new();
            };
            return entry.models_or_empty();
        }

        let mut models = Vec::new();
        for entry in self.providers() {
            // Best-effort: ill-behaved providers yield no models.
            models.extend(entry.models_or_empty());
        }
        models
    }

    fn get_all_models(&self, provider: Option<&str>) -> Vec<AnyModel> {
        if let Some(provider) = provider {
            let Some(entry) = self.provider(provider) else {
                return Vec::new();
            };
            return entry.all_models_or_empty();
        }

        let mut models = Vec::new();
        for entry in self.providers() {
            // Best-effort: ill-behaved providers yield no models.
            models.extend(entry.all_models_or_empty());
        }
        models
    }

    fn supersede_provider_refresh(&self, provider_id: &str) -> u64 {
        let (generation, previous) = bump_refresh_generation(&mut self.refresh.lock(), provider_id);
        if let Some(previous) = previous {
            previous.abort(None);
        }
        generation
    }

    fn begin_provider_refresh(&self, provider_id: &str) -> (u64, AbortController) {
        let controller = AbortController::new();
        // The new generation and its controller are set under one lock, so a concurrent refresh can't take a
        // generation between them and leave the other's controller current.
        // The previous controller aborts after the lock is released, since its listeners may lock it.
        let (generation, previous) = {
            let mut state = self.refresh.lock();
            let bumped = bump_refresh_generation(&mut state, provider_id);
            state
                .controllers
                .insert(provider_id.to_owned(), controller.clone());
            bumped
        };
        if let Some(previous) = previous {
            previous.abort(None);
        }
        (generation, controller)
    }

    fn is_current_generation(&self, provider_id: &str, generation: u64) -> bool {
        self.refresh.lock().generations.get(provider_id) == Some(&generation)
    }

    fn publish_provider_models(
        self: &Arc<Self>,
        provider_id: String,
        generation: u64,
        signal: AbortSignal,
        publication: ModelsPublication,
    ) -> BoxFuture<'static, Result<bool, ProviderError>> {
        let (settle, settled) = oneshot::channel::<()>();
        let tail = settled.map(|_| ()).boxed().shared();
        let (previous, token) = {
            let mut state = self.refresh.lock();
            let token = state.next_publication;
            state.next_publication += 1;
            let previous = state
                .publication_chains
                .insert(provider_id.clone(), (token, tail))
                .map(|(_, previous)| previous);
            (previous, token)
        };
        let inner = self.clone();
        let task_signal = signal.clone();
        let queued = tokio::spawn(async move {
            if let Some(previous) = previous {
                previous.await;
            }
            let result = inner
                .run_publication(&provider_id, generation, &task_signal, publication)
                .await;
            let _ = settle.send(());
            let mut state = inner.refresh.lock();
            if state
                .publication_chains
                .get(&provider_id)
                .is_some_and(|(current, _)| *current == token)
            {
                state.publication_chains.remove(&provider_id);
            }
            result
        });
        async move {
            race_with_signal(
                async {
                    queued
                        .await
                        .map_err(|error| Box::new(error) as ProviderError)?
                },
                &signal,
            )
            .await
        }
        .boxed()
    }

    async fn run_publication(
        &self,
        provider_id: &str,
        generation: u64,
        signal: &AbortSignal,
        publication: ModelsPublication,
    ) -> Result<bool, ProviderError> {
        if signal.aborted() || !self.is_current_generation(provider_id, generation) {
            return Ok(false);
        }

        let options = ModelsStoreOperationOptions {
            signal: Some(signal.clone()),
        };
        match &publication.persist {
            Some(ModelsPersist::Delete) => {
                self.models_store
                    .delete(provider_id, Some(&options))
                    .await?;
            }
            Some(ModelsPersist::Write(entry)) => {
                self.models_store
                    .write(provider_id, entry, Some(&options))
                    .await?;
            }
            None => {}
        }

        if signal.aborted() || !self.is_current_generation(provider_id, generation) {
            return Ok(false);
        }
        if let Some(update) = publication.update {
            update();
        }
        Ok(true)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the refresh arguments plus the provider's refresh_models"
    )]
    async fn run_provider_refresh_phase(
        self: &Arc<Self>,
        provider: &Provider,
        refresh_models: &RefreshModelsFn,
        credential: Option<Credential>,
        allow_network: bool,
        force: Option<bool>,
        generation: u64,
        signal: &AbortSignal,
    ) -> Result<(), ProviderError> {
        let stored = self
            .models_store
            .read(
                &provider.id,
                Some(&ModelsStoreOperationOptions {
                    signal: Some(signal.clone()),
                }),
            )
            .await?;
        let inner = self.clone();
        let provider_id = provider.id.clone();
        let publish_signal = signal.clone();
        let publish: PublishFn = Arc::new(move |publication| {
            inner.publish_provider_models(
                provider_id.clone(),
                generation,
                publish_signal.clone(),
                publication,
            )
        });
        refresh_models(RefreshModelsContext {
            credential,
            // `withKnownModelTypes` ran when the store read the entry (`deserialize_known_models`).
            stored,
            publish,
            allow_network,
            force: if allow_network { force } else { None },
            signal: signal.clone(),
            base_url: provider.base_url.clone(),
        })
        .await
    }

    async fn refresh(self: &Arc<Self>, options: ModelsRefreshOptions) -> ModelsRefreshResult {
        let allow_network = options.allow_network.unwrap_or(true);
        let caller_signal = operation_signal(options.signal.as_ref());
        let errors: Arc<Mutex<IndexMap<String, ProviderError>>> = Arc::default();
        if caller_signal.aborted() {
            return ModelsRefreshResult {
                aborted: true,
                errors: IndexMap::new(),
            };
        }
        let selected: Option<HashSet<String>> = options
            .providers
            .map(|providers| providers.into_iter().collect());
        let refreshable: Vec<(Arc<Provider>, RefreshModelsFn)> = self
            .providers()
            .into_iter()
            .filter_map(|provider| {
                let refresh_models = provider.refresh_models.clone()?;
                let included = selected
                    .as_ref()
                    .is_none_or(|selected| selected.contains(&provider.id));
                included.then_some((provider, refresh_models))
            })
            .collect();

        let force = options.force;
        let tasks: Vec<_> = refreshable
            .into_iter()
            .map(|(provider, refresh_models)| {
                let (generation, controller) = self.begin_provider_refresh(&provider.id);
                let signal =
                    AbortSignal::any(&[caller_signal.clone(), controller.signal().clone()]);
                let inner = self.clone();
                let operation_signal = signal.clone();
                let operation_provider = provider.clone();
                let operation = tokio::spawn(async move {
                    inner
                        .refresh_provider(
                            &operation_provider,
                            &refresh_models,
                            allow_network,
                            force,
                            generation,
                            &operation_signal,
                        )
                        .await
                });

                let inner = self.clone();
                let errors = errors.clone();
                tokio::spawn(async move {
                    let result = race_with_signal(
                        async {
                            operation
                                .await
                                .map_err(|error| Box::new(error) as ProviderError)?
                        },
                        &signal,
                    )
                    .await;
                    if let Err(error) = result
                        && !signal.aborted()
                    {
                        errors.lock().insert(provider.id.clone(), error);
                    }
                    let mut state = inner.refresh.lock();
                    if state
                        .controllers
                        .get(&provider.id)
                        .is_some_and(|current| current.signal().ptr_eq(controller.signal()))
                    {
                        state.controllers.remove(&provider.id);
                    }
                })
            })
            .collect();

        let refresh = join_all(tasks);
        // A provider's wrapper never fails, so only the caller's abort ends this early.
        let _ = race_with_signal(
            async {
                refresh.await;
                Ok(())
            },
            &caller_signal,
        )
        .await;

        let errors = std::mem::take(&mut *errors.lock());
        ModelsRefreshResult {
            aborted: caller_signal.aborted(),
            errors,
        }
    }

    async fn refresh_provider(
        self: &Arc<Self>,
        provider: &Provider,
        refresh_models: &RefreshModelsFn,
        allow_network: bool,
        force: Option<bool>,
        generation: u64,
        signal: &AbortSignal,
    ) -> Result<(), ProviderError> {
        let (stored_credential, credential_error) =
            match self.read_credential(&provider.id, signal).await {
                Ok(credential) => (credential, None),
                Err(error) => (None, Some(error)),
            };

        // Restore cached provider state before auth resolution or network access.
        self.run_provider_refresh_phase(
            provider,
            refresh_models,
            stored_credential.clone(),
            false,
            None,
            generation,
            signal,
        )
        .await?;
        if let Some(error) = credential_error {
            return Err(error);
        }
        if !allow_network || signal.aborted() {
            return Ok(());
        }

        let Some(network) = self
            .resolve_network_refresh(provider, stored_credential, signal)
            .await?
        else {
            return Ok(());
        };
        self.run_provider_refresh_phase(
            provider,
            refresh_models,
            network,
            true,
            force,
            generation,
            signal,
        )
        .await
    }

    /// The credential for the network refresh phase, or `None` when the provider is not configured. `Some(None)` is
    /// a configured provider whose phase gets no credential.
    async fn resolve_network_refresh(
        &self,
        provider: &Provider,
        stored: Option<Credential>,
        signal: &AbortSignal,
    ) -> Result<Option<Option<Credential>>, AuthError> {
        if provider.refresh_models_auth == Some(RefreshModelsAuth::Configured) {
            let check = self
                .check_provider_auth(provider, stored.as_ref(), signal)
                .await?;
            return Ok(check.map(|_| None));
        }
        let credential = self
            .resolve_refresh_credential(provider, stored, signal)
            .await?;
        Ok(credential.map(Some))
    }

    async fn resolve_refresh_credential(
        &self,
        provider: &Provider,
        stored: Option<Credential>,
        signal: &AbortSignal,
    ) -> Result<Option<Credential>, AuthError> {
        if let Some(Credential::OAuth(stored)) = stored {
            let Some(oauth) = &provider.auth.oauth else {
                return Ok(None);
            };
            if now_ms() < stored.expires {
                return Ok(Some(Credential::OAuth(stored)));
            }
            if signal.aborted() {
                return Ok(None);
            }
            // A refresh that has started survives cancellation or a superseding model refresh, so a
            // rotated refresh token is always persisted. A newer refresh then sees the fresh credential.
            let refreshed = refresh_stored_oauth_credential(
                &*self.credentials,
                &provider.id,
                oauth,
                Arc::new(|current: &OAuthCredential| now_ms() >= current.expires),
                signal,
            )
            .await?;
            return Ok(refreshed.map(Credential::OAuth));
        }

        let Some(api_key) = &provider.auth.api_key else {
            return Ok(None);
        };
        let credential = match stored {
            Some(Credential::ApiKey(credential)) => Some(credential),
            _ => None,
        };
        let result = (api_key.resolve)(ApiKeyAuthInput {
            ctx: self.auth_context.clone(),
            credential,
            signal: signal.clone(),
        })
        .await?;
        Ok(result.map(|result| {
            Credential::ApiKey(ApiKeyCredential {
                key: result.auth.api_key,
                env: result.env,
                ..ApiKeyCredential::default()
            })
        }))
    }

    async fn read_credential(
        &self,
        provider_id: &str,
        signal: &AbortSignal,
    ) -> Result<Option<Credential>, AuthError> {
        self.credentials
            .read(
                provider_id,
                AuthOperationOptions {
                    signal: Some(signal.clone()),
                },
            )
            .await
            .map_err(|error| {
                models_error(
                    ModelsErrorCode::Auth,
                    format!("Credential store read failed for {provider_id}"),
                    Some(error),
                )
            })
    }

    async fn check_provider_auth(
        &self,
        provider: &Provider,
        credential: Option<&Credential>,
        signal: &AbortSignal,
    ) -> Result<Option<AuthCheck>, AuthError> {
        if let Some(Credential::OAuth(_)) = credential {
            return Ok(provider.auth.oauth.as_ref().map(|_| AuthCheck {
                source: Some("OAuth".to_owned()),
                type_: AuthType::OAuth,
            }));
        }
        let Some(api_key) = &provider.auth.api_key else {
            return Ok(None);
        };
        let credential = match credential {
            Some(Credential::ApiKey(credential)) => Some(credential.clone()),
            _ => None,
        };
        let input = ApiKeyAuthInput {
            ctx: self.auth_context.clone(),
            credential,
            signal: signal.clone(),
        };
        if let Some(check) = &api_key.check {
            return check(input).await.map_err(|error| {
                models_error(
                    ModelsErrorCode::Auth,
                    format!("API key auth check failed for provider {}", provider.id),
                    Some(error),
                )
            });
        }

        // Resolve with the credential read above. Reading it again could find an expired OAuth
        // credential written meanwhile and refresh it, which checking auth must never do.
        let resolution = (api_key.resolve)(input).await.map_err(|error| {
            models_error(
                ModelsErrorCode::Auth,
                format!("API key auth failed for provider {}", provider.id),
                Some(error),
            )
        })?;
        Ok(resolution.map(|resolution| AuthCheck {
            source: resolution.source,
            type_: AuthType::ApiKey,
        }))
    }

    async fn get_authenticated_providers(
        &self,
        provider_id: Option<&str>,
        signal: &AbortSignal,
    ) -> Result<Vec<(Arc<Provider>, Option<Credential>)>, AuthError> {
        throw_if_aborted(signal)?;
        let providers = match provider_id {
            Some(provider_id) => self.provider(provider_id).into_iter().collect(),
            None => self.providers(),
        };
        let checks = try_join_all(providers.into_iter().map(|provider| async move {
            let credential = self.read_credential(&provider.id, signal).await?;
            let auth = self
                .check_provider_auth(&provider, credential.as_ref(), signal)
                .await?;
            Ok::<_, AuthError>((provider, credential, auth))
        }))
        .await?;
        Ok(checks
            .into_iter()
            .filter(|(_, _, auth)| auth.is_some())
            .map(|(provider, credential, _)| (provider, credential))
            .collect())
    }

    async fn get_auth(
        &self,
        provider_id: &str,
        headers: Option<&IndexMap<String, String>>,
        overrides: Option<AuthResolutionOverrides>,
    ) -> Result<Option<AuthResult>, AuthError> {
        let mut overrides = overrides.unwrap_or_default();
        overrides.signal = Some(operation_signal(overrides.signal.as_ref()));
        let Some(provider) = self.provider(provider_id) else {
            return Ok(None);
        };
        let result = resolve_provider_auth(
            AuthProvider {
                id: &provider.id,
                auth: &provider.auth,
            },
            &*self.credentials,
            &self.auth_context,
            Some(&overrides),
        )
        .await?;
        let (Some(mut result), Some(headers)) = (result.clone(), headers) else {
            return Ok(result);
        };
        result.auth.headers =
            merge_headers(result.auth.headers.as_ref(), Some(&model_headers(headers)));
        Ok(Some(result))
    }

    fn require_provider(&self, provider_id: &str) -> Result<Arc<Provider>, AuthError> {
        self.provider(provider_id).ok_or_else(|| {
            models_error(
                ModelsErrorCode::Provider,
                format!("Unknown provider: {provider_id}"),
                None,
            )
        })
    }

    fn require_chat_provider(&self, model: &Model) -> Result<Arc<Provider>, AuthError> {
        // A `Model` is a chat model, so `assertChatModel` has nothing to check.
        self.require_provider(&model.provider)
    }

    async fn apply_auth<M: RequestModel, O: RequestOptions>(
        &self,
        model: &M,
        options: Option<ModelsOptions<O>>,
    ) -> Result<(M, O), AuthError> {
        self.require_provider(model.provider())?;
        let request = options.as_ref().map(|options| options.base.request());
        let resolution = self
            .get_auth(
                model.provider(),
                model.headers(),
                Some(AuthResolutionOverrides {
                    api_key: request.and_then(|request| request.api_key.clone()),
                    env: request.and_then(|request| request.env.clone()),
                    signal: request.and_then(|request| request.signal.clone()),
                    min_oauth_validity_ms: None,
                }),
            )
            .await?;
        let Some(resolution) = resolution else {
            return Err(models_error(
                ModelsErrorCode::Auth,
                format!("Provider is not configured: {}", model.provider()),
                None,
            ));
        };
        let auth = resolution.auth;

        // Explicit request options win per-field; the Models-only transform runs last.
        let (mut provider_options, transforms) = match options {
            Some(options) => (options.base, options.transforms),
            None => (O::default(), ModelsRequestTransforms::default()),
        };
        let api_key = provider_options.request().api_key.clone().or(auth.api_key);
        let mut request_model = model.clone();
        // An empty `auth.base_url` keeps the model's base URL.
        if let Some(base_url) = auth.base_url.filter(|base_url| !base_url.is_empty()) {
            request_model.set_base_url(base_url);
        }
        let session_headers = get_open_code_session_headers(
            &ClientIdentityTarget {
                provider: request_model.provider(),
                base_url: request_model.base_url(),
            },
            provider_options.session_id(),
        )
        .map(|headers| {
            headers
                .into_iter()
                .map(|(name, value)| (name, Some(value)))
                .collect::<ProviderHeaders>()
        });
        let mut headers = merge_headers(
            merge_headers(session_headers.as_ref(), auth.headers.as_ref()).as_ref(),
            provider_options.request().headers.as_ref(),
        );
        if let Some(transform_headers) = &transforms.transform_headers {
            headers = Some(transform_headers(headers.unwrap_or_default()).await);
        }
        let request_env = provider_options.request().env.clone();
        let env = if resolution.env.is_some() || request_env.is_some() {
            let mut env = resolution.env.unwrap_or_default();
            env.extend(request_env.unwrap_or_default());
            Some(env)
        } else {
            None
        };
        let identity = merge_client_identity(&[
            self.identity.as_ref(),
            provider_options.request().identity.as_ref(),
        ]);
        let request = provider_options.request_mut();
        request.api_key = api_key;
        request.headers = headers;
        request.env = env;
        if identity.is_some() {
            request.identity = identity;
        }

        Ok((request_model, provider_options))
    }
}

#[async_trait]
impl Models for ModelsImpl {
    fn get_providers(&self) -> Vec<Arc<Provider>> {
        self.inner.providers()
    }

    fn get_provider(&self, id: &str) -> Option<Arc<Provider>> {
        self.inner.provider(id)
    }

    fn get_models(&self, provider: Option<&str>) -> Vec<Model> {
        self.inner.get_models(provider)
    }

    fn get_model(&self, provider: &str, id: &str) -> Option<Model> {
        self.get_models(Some(provider))
            .into_iter()
            .find(|model| model.id == id)
    }

    fn get_models_of_type(&self, r#type: ModelType, provider: Option<&str>) -> Vec<AnyModel> {
        self.get_all_models(provider)
            .into_iter()
            .filter(|model| is_model_type(model, r#type))
            .collect()
    }

    fn get_model_of_type(&self, r#type: ModelType, provider: &str, id: &str) -> Option<AnyModel> {
        self.get_models_of_type(r#type, Some(provider))
            .into_iter()
            .find(|model| model.id() == id)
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
        let signal = operation_signal(options.signal.as_ref());
        let inner = &self.inner;
        let check = async {
            throw_if_aborted(&signal)?;
            let Some(provider) = inner.provider(provider_id) else {
                return Ok(None);
            };
            let credential = inner.read_credential(provider_id, &signal).await?;
            inner
                .check_provider_auth(&provider, credential.as_ref(), &signal)
                .await
        };
        race_with_signal(check, &signal).await
    }

    async fn get_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<Model>, AuthError> {
        let signal = operation_signal(options.signal.as_ref());
        let available = async {
            let providers = self
                .inner
                .get_authenticated_providers(provider_id, &signal)
                .await?;
            let mut available = Vec::new();
            for (provider, credential) in providers {
                let models = (provider.get_models)()?;
                available.extend(match &provider.filter_models {
                    Some(filter_models) => filter_models(&models, credential.as_ref()),
                    None => models,
                });
            }
            Ok(available)
        };
        race_with_signal(available, &signal).await
    }

    async fn get_available_of_type(
        &self,
        r#type: ModelType,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        Ok(self
            .get_all_available(provider_id, options)
            .await?
            .into_iter()
            .filter(|model| is_model_type(model, r#type))
            .collect())
    }

    async fn get_all_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        let signal = operation_signal(options.signal.as_ref());
        let available = async {
            let providers = self
                .inner
                .get_authenticated_providers(provider_id, &signal)
                .await?;
            let mut available = Vec::new();
            for (provider, credential) in providers {
                let models = provider.all_models()?;
                if let Some(filter_all_models) = &provider.filter_all_models {
                    available.extend(filter_all_models(&models, credential.as_ref()));
                    continue;
                }
                let Some(filter_models) = &provider.filter_models else {
                    available.extend(models);
                    continue;
                };
                let available_chat_ids: HashSet<String> =
                    filter_models(&(provider.get_models)()?, credential.as_ref())
                        .into_iter()
                        .map(|model| model.id)
                        .collect();
                available.extend(models.into_iter().filter(|model| {
                    !is_model_type(model, ModelType::Chat)
                        || available_chat_ids.contains(model.id())
                }));
            }
            Ok(available)
        };
        race_with_signal(available, &signal).await
    }

    async fn get_auth(
        &self,
        target: AuthTarget<'_>,
        overrides: Option<AuthResolutionOverrides>,
    ) -> Result<Option<AuthResult>, AuthError> {
        match target {
            AuthTarget::Provider(provider_id) => {
                self.inner.get_auth(provider_id, None, overrides).await
            }
            AuthTarget::Model(model) => {
                self.inner
                    .get_auth(model.provider(), model.headers(), overrides)
                    .await
            }
        }
    }

    async fn login(
        &self,
        provider_id: &str,
        r#type: AuthType,
        interaction: AuthInteraction,
        options: Option<LoginOptions>,
    ) -> Result<Credential, AuthError> {
        let signal = operation_signal(interaction.signal.as_ref());
        throw_if_aborted(&signal)?;
        let Some(provider) = self.inner.provider(provider_id) else {
            return Err(models_error(
                ModelsErrorCode::Provider,
                format!("Unknown provider: {provider_id}"),
                None,
            ));
        };
        let provider_interaction = ProviderAuthInteraction {
            signal: signal.clone(),
            prompt: interaction.prompt.clone(),
            notify: interaction.notify.clone(),
            catch_redirect: interaction.catch_redirect.clone(),
        };
        let login_operation: BoxFuture<'static, Result<Credential, AuthError>> = match r#type {
            AuthType::OAuth => match &provider.auth.oauth {
                Some(oauth) => oauth
                    .login(provider_interaction, options)
                    .map(|result| result.map(Credential::OAuth))
                    .boxed(),
                None => return Err(unsupported_login(&provider, r#type)),
            },
            AuthType::ApiKey => match provider
                .auth
                .api_key
                .as_ref()
                .and_then(|api_key| api_key.login.clone())
            {
                Some(login) => login(provider_interaction)
                    .map(|result| result.map(Credential::ApiKey))
                    .boxed(),
                None => return Err(unsupported_login(&provider, r#type)),
            },
        };
        let credential = race_with_signal(login_operation, &signal).await?;

        let mutation_started = Arc::new(AtomicBool::new(false));
        let (mark_mutation_started, mut started) = oneshot::channel::<()>();
        let stored = credential.clone();
        let started_flag = mutation_started.clone();
        let mutation = self.inner.credentials.modify(
            provider_id,
            Box::new(move |_| {
                async move {
                    started_flag.store(true, Ordering::SeqCst);
                    let _ = mark_mutation_started.send(());
                    Ok(Some(stored))
                }
                .boxed()
            }),
            AuthOperationOptions {
                signal: Some(signal.clone()),
            },
        );
        // The mutation runs whether or not this call keeps waiting for it.
        let mut mutation = tokio::spawn(mutation);
        let outcome: Result<(), AuthError> = async {
            let mut finished = None;
            tokio::select! {
                biased;
                _ = &mut started => {}
                result = &mut mutation => finished = Some(result),
                () = signal.wait(), if !mutation_started.load(Ordering::SeqCst) => {
                    if !mutation_started.load(Ordering::SeqCst) {
                        return Err(aborted_error(signal.reason().unwrap_or_else(default_abort_reason)));
                    }
                }
            }
            let result = match finished {
                Some(result) => result,
                None => mutation.await,
            };
            result
                .map_err(|error| Box::new(error) as AuthError)?
                .map(|_| ())
        }
        .await;
        if let Err(error) = outcome {
            throw_if_aborted(&signal)?;
            return Err(models_error(
                ModelsErrorCode::Auth,
                format!("Credential store modify failed for {provider_id}"),
                Some(error),
            ));
        }
        Ok(credential)
    }

    async fn logout(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError> {
        let signal = operation_signal(options.signal.as_ref());
        throw_if_aborted(&signal)?;
        if let Err(error) = self
            .inner
            .credentials
            .delete(
                provider_id,
                AuthOperationOptions {
                    signal: Some(signal.clone()),
                },
            )
            .await
        {
            throw_if_aborted(&signal)?;
            return Err(models_error(
                ModelsErrorCode::Auth,
                format!("Credential store delete failed for {provider_id}"),
                Some(error),
            ));
        }
        Ok(())
    }

    fn stream(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessageEventStream {
        let transcript = normalize_context(context);
        let observer =
            observe_model_request(model, observed_options(options.as_ref()).as_ref(), false);
        let signal = request_signal(options.as_ref());
        let inner = self.inner.clone();
        let requested = model.clone();
        lazy_stream(
            model,
            async move {
                let provider = inner.require_chat_provider(&requested)?;
                let (request_model, request_options) =
                    inner.apply_auth(&requested, options).await?;
                Ok(LazySource::from((provider.stream)(
                    &request_model,
                    &transcript,
                    Some(request_options),
                )))
            },
            Some(observer),
            signal,
        )
    }

    async fn complete(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessage {
        self.stream(model, context, options).result().await
    }

    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessageEventStream {
        let transcript = normalize_context(context);
        let observer =
            observe_model_request(model, observed_options(options.as_ref()).as_ref(), false);
        let signal = request_signal(options.as_ref());
        let inner = self.inner.clone();
        let requested = model.clone();
        lazy_stream(
            model,
            async move {
                let provider = inner.require_chat_provider(&requested)?;
                let (request_model, request_options) =
                    inner.apply_auth(&requested, options).await?;
                Ok(LazySource::from((provider.stream_simple)(
                    &request_model,
                    &transcript,
                    Some(request_options),
                )))
            },
            Some(observer),
            signal,
        )
    }

    async fn complete_simple(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessage {
        self.stream_simple(model, context, options).result().await
    }

    fn stream_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessageEventStream {
        let observer =
            observe_model_request(model, observed_options(options.as_ref()).as_ref(), true);
        let signal = request_signal(options.as_ref());
        let inner = self.inner.clone();
        let requested = model.clone();
        let handle = handle.clone();
        lazy_stream(
            model,
            async move {
                let provider = inner.require_chat_provider(&requested)?;
                let Some(fetch_deferred) = provider.fetch_deferred.clone() else {
                    return Err(models_error(
                        ModelsErrorCode::Provider,
                        format!(
                            "Provider {} does not support deferred responses",
                            requested.provider
                        ),
                        None,
                    ));
                };
                let (request_model, request_options) =
                    inner.apply_auth(&requested, options).await?;
                Ok(LazySource::from(fetch_deferred(
                    &request_model,
                    &handle,
                    Some(request_options),
                )))
            },
            Some(observer),
            signal,
        )
    }

    async fn fetch_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessage {
        self.stream_deferred(model, handle, options).result().await
    }

    async fn cancel_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredCancelOptions>,
    ) -> Result<(), AuthError> {
        let provider = self.inner.require_chat_provider(model)?;
        let Some(cancel_deferred) = provider.cancel_deferred.clone() else {
            return Err(models_error(
                ModelsErrorCode::Provider,
                format!(
                    "Provider {} does not support deferred responses",
                    model.provider
                ),
                None,
            ));
        };
        let (request_model, request_options) = self.inner.apply_auth(model, options).await?;
        cancel_deferred(&request_model, handle, Some(request_options)).await
    }

    async fn generate_images(
        &self,
        model: &ImageModel,
        context: &ImagesContext,
        options: Option<ModelsImagesOptions>,
    ) -> AssistantImages {
        let aborted = || request_signal(options.as_ref()).is_some_and(|signal| signal.aborted());
        let result: Result<AssistantImages, ProviderError> = async {
            let provider = self.inner.require_provider(&model.provider)?;
            let Some(generate_images) = provider.generate_images.clone() else {
                return Err(models_error(
                    ModelsErrorCode::Provider,
                    format!(
                        "Provider {} does not support image generation",
                        model.provider
                    ),
                    None,
                ));
            };
            let (request_model, request_options) =
                self.inner.apply_auth(model, options.clone()).await?;
            generate_images(&request_model, context, Some(request_options)).await
        }
        .await;
        match result {
            Ok(images) => images,
            Err(error) => image_error_result(model, &*error, aborted()),
        }
    }

    async fn classify(
        &self,
        model: &ClassifierModel,
        context: &ClassifierContext,
        options: Option<ModelsClassifierOptions>,
    ) -> ClassifierResult {
        let aborted = || request_signal(options.as_ref()).is_some_and(|signal| signal.aborted());
        let result: Result<ClassifierResult, ProviderError> = async {
            assert_classifier_input_supported(model, context)?;
            let provider = self.inner.require_provider(&model.provider)?;
            let Some(classify) = provider.classify.clone() else {
                return Err(models_error(
                    ModelsErrorCode::Provider,
                    format!(
                        "Provider {} does not support classification",
                        model.provider
                    ),
                    None,
                ));
            };
            let (request_model, request_options) =
                self.inner.apply_auth(model, options.clone()).await?;
            classify(&request_model, context, Some(request_options)).await
        }
        .await;
        match result {
            Ok(result) => result,
            Err(error) => classifier_error_result(model, &*error, aborted()),
        }
    }
}

impl MutableModels for ModelsImpl {
    fn set_provider(&self, provider: Provider) {
        self.inner.supersede_provider_refresh(&provider.id);
        self.inner
            .providers
            .write()
            .insert(provider.id.clone(), Arc::new(provider));
    }

    fn delete_provider(&self, id: &str) {
        self.inner.supersede_provider_refresh(id);
        self.inner.providers.write().shift_remove(id);
    }

    fn clear_providers(&self) {
        let mut ids: Vec<String> = self.inner.providers.read().keys().cloned().collect();
        for id in self.inner.refresh.lock().controllers.keys() {
            if !ids.contains(id) {
                ids.push(id.clone());
            }
        }
        for id in ids {
            self.inner.supersede_provider_refresh(&id);
        }
        self.inner.providers.write().clear();
    }
}

fn unsupported_login(provider: &Provider, r#type: AuthType) -> AuthError {
    models_error(
        ModelsErrorCode::Auth,
        format!(
            "{} does not support {} login",
            provider.name,
            r#type.as_str()
        ),
        None,
    )
}

fn default_abort_reason() -> pi_durable_rs_js::abort::AbortReason {
    pi_durable_rs_js::abort::AbortReason::error(pi_durable_rs_js::abort::DomException::new(
        "This operation was aborted",
        "AbortError",
    ))
}

pub fn create_models(options: Option<CreateModelsOptions>) -> Arc<dyn MutableModels> {
    Arc::new(ModelsImpl::new(options))
}

/// `fetchModels` of `CreateProviderOptions`.
pub type FetchModelsFn = Arc<
    dyn Fn(RefreshModelsContext) -> BoxFuture<'static, Result<Vec<AnyModel>, ProviderError>>
        + Send
        + Sync,
>;

/// The `api` of `CreateProviderOptions`: one implementation for every chat model, or one per `model.api`.
#[derive(Clone)]
pub enum ProviderApi {
    Single(ProviderStreams),
    ByApi(IndexMap<String, ProviderStreams>),
}

#[derive(Clone, Default)]
pub struct CreateProviderOptions {
    pub id: String,
    /// Display name. Default: `id`.
    pub name: Option<String>,
    pub base_url: Option<String>,
    pub headers: Option<ProviderHeaders>,
    /// Required — every provider has auth semantics, even ambient/keyless ones.
    pub auth: ProviderAuth,
    /// Static baseline models of every type (empty for purely dynamic providers).
    /// Models without `type` are chat models.
    pub models: Vec<AnyModel>,
    /// Fetch a dynamic model overlay of every type. createProvider restores and
    /// publishes it transactionally. A fetcher that parses a remote catalog reads it with [`known_models`], which
    /// drops models of unknown types.
    pub fetch_models: Option<FetchModelsFn>,
    /// Optional provider-recommended default chat model id. See [`Provider::get_default_model_id`].
    pub get_default_model_id: Option<GetDefaultModelIdFn>,
    /// Credential-specific chat model availability. See `Provider.filterModels`.
    pub filter_models: Option<FilterModelsFn>,
    /// Credential-specific availability across every model type. See `Provider.filterAllModels`.
    pub filter_all_models: Option<FilterAllModelsFn>,
    /// Chat implementation: a single one for all chat models, or a map keyed by
    /// `model.api` for mixed-API providers. Optional when `images` or
    /// `classifiers` is given.
    pub api: Option<ProviderApi>,
    /// Image-generation implementations keyed by `model.api`.
    pub images: Option<IndexMap<String, ProviderImages>>,
    /// Classifier implementations keyed by `model.api`.
    pub classifiers: Option<IndexMap<String, ProviderClassifier>>,
}

/// `createProvider` throws when a provider has no implementation at all.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Provider {id}: at least one of \"api\", \"images\", or \"classifiers\" is required.")]
pub struct CreateProviderError {
    pub id: String,
}

/// The catalog state of a provider built by `createProvider`: every model, and the chat models among them.
struct ProviderCatalog {
    all_models: Vec<AnyModel>,
    chat_models: Vec<Model>,
}

fn chat_models_of(models: &[AnyModel]) -> Vec<Model> {
    models
        .iter()
        .filter_map(|model| match model {
            AnyModel::Chat(model) => Some(model.clone()),
            _ => None,
        })
        .collect()
}

/// Builds a provider from parts. Built-in provider factories and models.json
/// custom providers both go through this. A single `api` streams all chat
/// models; an `api` map dispatches on `model.api`, and a model whose api has
/// no entry produces a stream error. One-shot operation maps dispatch on
/// `model.api` the same way. At least one concrete implementation across
/// `api`/`images`/`classifiers` is required; empty maps are rejected.
pub fn create_provider(input: CreateProviderOptions) -> Result<Provider, CreateProviderError> {
    let streams: Vec<ProviderStreams> = match &input.api {
        Some(ProviderApi::Single(single)) => vec![single.clone()],
        Some(ProviderApi::ByApi(by_api)) => by_api.values().cloned().collect(),
        None => Vec::new(),
    };
    let images = input.images.clone().filter(|images| !images.is_empty());
    let classifiers = input
        .classifiers
        .clone()
        .filter(|classifiers| !classifiers.is_empty());
    if streams.is_empty() && images.is_none() && classifiers.is_none() {
        return Err(CreateProviderError { id: input.id });
    }
    // A single implementation carries no api name: it serves the apis of the models it was created with.
    let chat_apis: Vec<Api> = match &input.api {
        Some(ProviderApi::Single(_)) => chat_models_of(&input.models)
            .into_iter()
            .map(|model| model.api)
            .collect::<IndexSet<Api>>()
            .into_iter()
            .collect(),
        Some(ProviderApi::ByApi(by_api)) => by_api.keys().cloned().collect(),
        None => Vec::new(),
    };
    let image_apis: Vec<ImageApi> = images.iter().flat_map(IndexMap::keys).cloned().collect();
    let classifier_apis: Vec<ClassifierApi> = classifiers
        .iter()
        .flat_map(IndexMap::keys)
        .cloned()
        .collect();

    let baseline_models = Arc::new(input.models.clone());
    // Merged once per publish, not per read: getModels() is on hot paths such as Models.getModel() (#12311).
    let catalog = Arc::new(RwLock::new(ProviderCatalog {
        chat_models: chat_models_of(&baseline_models),
        all_models: (*baseline_models).clone(),
    }));
    let set_dynamic_models = {
        let catalog = catalog.clone();
        let baseline_models = baseline_models.clone();
        Arc::new(move |dynamic_models: Vec<AnyModel>| {
            let mut merged = (*baseline_models).clone();
            let mut index_by_key: HashMap<(ModelType, String), usize> = HashMap::new();
            let key_of = |model: &AnyModel| (get_model_type(model), model.id().to_owned());
            for (index, model) in merged.iter().enumerate() {
                index_by_key.entry(key_of(model)).or_insert(index);
            }
            for model in dynamic_models {
                let key = key_of(&model);
                match index_by_key.get(&key) {
                    Some(&index) => merged[index] = model,
                    None => {
                        index_by_key.insert(key, merged.len());
                        merged.push(model);
                    }
                }
            }
            let chat_models = chat_models_of(&merged);
            *catalog.write() = ProviderCatalog {
                all_models: merged,
                chat_models,
            };
        })
    };
    let api = Arc::new(input.api.clone());
    let api_for = {
        let api = api.clone();
        move |model: &Model| -> Option<ProviderStreams> {
            match api.as_ref() {
                Some(ProviderApi::Single(single)) => Some(single.clone()),
                Some(ProviderApi::ByApi(by_api)) => by_api.get(&model.api).cloned(),
                None => None,
            }
        }
    };
    let api_for = Arc::new(api_for);

    let no_api_stream = {
        let id = input.id.clone();
        move |model: &Model, signal: Option<AbortSignal>| {
            let message = format!(
                "Provider {id} has no API implementation for \"{}\"",
                model.api
            );
            lazy_stream(
                model,
                async move { Err(models_error(ModelsErrorCode::Stream, message, None)) },
                None,
                signal,
            )
        }
    };
    let no_api_stream = Arc::new(no_api_stream);

    let refresh_models: Option<RefreshModelsFn> = input.fetch_models.clone().map(|fetch_models| {
        let id = input.id.clone();
        let set_dynamic_models = set_dynamic_models.clone();
        let refresh: RefreshModelsFn = Arc::new(move |context: RefreshModelsContext| {
            let id = id.clone();
            let fetch_models = fetch_models.clone();
            let set_dynamic_models = set_dynamic_models.clone();
            async move {
                if let Some(stored) = &context.stored {
                    let restored: Vec<AnyModel> = stored
                        .models
                        .iter()
                        .filter(|model| model.provider() == id)
                        .cloned()
                        .collect();
                    let update = set_dynamic_models.clone();
                    if !context
                        .publish(ModelsPublication {
                            persist: None,
                            update: Some(Box::new(move || update(restored))),
                        })
                        .await?
                    {
                        return Ok(());
                    }
                }
                if !context.allow_network || context.signal.aborted() {
                    return Ok(());
                }
                // `fetchModels` reads a remote catalog with `known_models`, which drops models of unknown types.
                let refreshed = fetch_models(context.clone()).await?;
                if context.signal.aborted() {
                    return Ok(());
                }
                let persisted = refreshed.clone();
                context
                    .publish(ModelsPublication {
                        persist: Some(ModelsPersist::Write(ModelsStoreEntry {
                            models: persisted,
                            checked_at: Some(now_ms()),
                            ..ModelsStoreEntry::default()
                        })),
                        update: Some(Box::new(move || set_dynamic_models(refreshed))),
                    })
                    .await?;
                Ok(())
            }
            .boxed()
        });
        refresh
    });

    let mut provider = Provider {
        id: input.id.clone(),
        name: input.name.clone().unwrap_or_else(|| input.id.clone()),
        base_url: input.base_url.clone(),
        headers: input.headers.clone(),
        auth: input.auth.clone(),
        get_models: {
            let catalog = catalog.clone();
            Arc::new(move || Ok(catalog.read().chat_models.clone()))
        },
        get_all_models: {
            let catalog = catalog.clone();
            Some(Arc::new(move || Ok(catalog.read().all_models.clone())))
        },
        get_default_model_id: input.get_default_model_id.clone(),
        refresh_models,
        refresh_models_auth: None,
        filter_models: input.filter_models.clone(),
        filter_all_models: input.filter_all_models.clone(),
        chat_apis: (!chat_apis.is_empty()).then_some(chat_apis),
        stream: {
            let api_for = api_for.clone();
            let no_api_stream = no_api_stream.clone();
            Arc::new(
                move |model, context, options: Option<ProviderStreamOptions>| match api_for(model) {
                    Some(streams) => (streams.stream)(model, context, options),
                    None => {
                        no_api_stream(model, options.and_then(|options| options.signal.clone()))
                    }
                },
            )
        },
        stream_simple: {
            let api_for = api_for.clone();
            let no_api_stream = no_api_stream.clone();
            Arc::new(
                move |model, context, options: Option<SimpleStreamOptions>| match api_for(model) {
                    Some(streams) => (streams.stream_simple)(model, context, options),
                    None => {
                        no_api_stream(model, options.and_then(|options| options.signal.clone()))
                    }
                },
            )
        },
        fetch_deferred: None,
        cancel_deferred: None,
        image_apis: (!image_apis.is_empty()).then_some(image_apis),
        generate_images: None,
        classifier_apis: (!classifier_apis.is_empty()).then_some(classifier_apis),
        classify: None,
    };

    if streams.iter().any(|entry| entry.fetch_deferred.is_some()) {
        let api_for = api_for.clone();
        let id = input.id.clone();
        provider.fetch_deferred = Some(Arc::new(
            move |model: &Model, handle: &DeferredHandle, options: Option<DeferredFetchOptions>| {
                let signal = options.as_ref().and_then(|options| options.signal.clone());
                let implementation = api_for(model).and_then(|streams| streams.fetch_deferred);
                let message = format!(
                    "Provider {id} does not support deferred responses for \"{}\"",
                    model.api
                );
                let request_model = model.clone();
                let handle = handle.clone();
                lazy_stream(
                    model,
                    async move {
                        let Some(fetch_deferred) = implementation else {
                            return Err(models_error(ModelsErrorCode::Provider, message, None));
                        };
                        Ok(LazySource::from(fetch_deferred(
                            &request_model,
                            &handle,
                            options,
                        )))
                    },
                    None,
                    signal,
                )
            },
        ));
    }
    if streams.iter().any(|entry| entry.cancel_deferred.is_some()) {
        let api_for = api_for.clone();
        let id = input.id.clone();
        provider.cancel_deferred = Some(Arc::new(
            move |model: &Model,
                  handle: &DeferredHandle,
                  options: Option<DeferredCancelOptions>| {
                let Some(cancel_deferred) =
                    api_for(model).and_then(|streams| streams.cancel_deferred)
                else {
                    let message = format!(
                        "Provider {id} cannot cancel deferred responses for \"{}\"",
                        model.api
                    );
                    return async move { Err(models_error(ModelsErrorCode::Provider, message, None)) }
                        .boxed();
                };
                cancel_deferred(model, handle, options)
            },
        ));
    }
    if let Some(images) = images {
        let id = input.id.clone();
        provider.generate_images = Some(Arc::new(
            move |model: &ImageModel, context: &ImagesContext, options: Option<ImagesOptions>| {
                let Some(implementation) = images.get(&model.api) else {
                    let error = ModelsError::new(
                        ModelsErrorCode::Provider,
                        format!(
                            "Provider {id} has no image generation implementation for \"{}\"",
                            model.api
                        ),
                        None,
                    );
                    let result = image_error_result(model, &error, false);
                    return async move { Ok(result) }.boxed();
                };
                (implementation.generate_images)(model, context, options)
            },
        ));
    }
    if let Some(classifiers) = classifiers {
        let id = input.id.clone();
        provider.classify = Some(Arc::new(
            move |model: &ClassifierModel,
                  context: &ClassifierContext,
                  options: Option<ClassifierOptions>| {
                let Some(implementation) = classifiers.get(&model.api) else {
                    let error = ModelsError::new(
                        ModelsErrorCode::Provider,
                        format!(
                            "Provider {id} has no classifier implementation for \"{}\"",
                            model.api
                        ),
                        None,
                    );
                    let result = classifier_error_result(model, &error, false);
                    return async move { Ok(result) }.boxed();
                };
                (implementation.classify)(model, context, options)
            },
        ));
    }

    Ok(provider)
}

/// Runtime-checked narrowing for dynamically looked-up models:
///
/// ```ignore
/// let model = models.get_model("anthropic", "claude-opus-4-7");
/// if model.is_some_and(|model| has_api(&AnyModel::Chat(model), "anthropic-messages")) { ... }
/// ```
///
/// Non-chat models never match, even when their api id equals `api`.
pub fn has_api(model: &AnyModel, api: &str) -> bool {
    is_model_type(model, ModelType::Chat) && model.api() == api
}

pub fn calculate_cost<M: BaseModel + ?Sized>(model: &M, usage: &mut Usage) -> UsageCost {
    let cost = model.cost();
    let input_tokens = usage.input + usage.cache_read + usage.cache_write;
    let mut rates = ModelCostRates {
        input: cost.input,
        output: cost.output,
        cache_read: cost.cache_read,
        cache_write: cost.cache_write,
    };
    let mut matched_threshold = -1.0;
    for tier in cost.tiers.iter().flatten() {
        if input_tokens > tier.input_tokens_above && tier.input_tokens_above > matched_threshold {
            rates = ModelCostRates {
                input: tier.input,
                output: tier.output,
                cache_read: tier.cache_read,
                cache_write: tier.cache_write,
            };
            matched_threshold = tier.input_tokens_above;
        }
    }

    // Anthropic charges 2x base input for 1h cache writes.
    let long_write = usage.cache_write_1h.unwrap_or(0.0);
    let short_write = usage.cache_write - long_write;
    // Image models price image tokens at `imageOutput` and the rest of output at `output`. Without the
    // provider's split, all output counts as image tokens: the image price never undercharges.
    let image_rate = cost.image_output;
    let image_tokens = match image_rate {
        None => 0.0,
        Some(_) => usage.output.min(usage.image_output.unwrap_or(usage.output)),
    };
    usage.cost.input = (rates.input / 1000000.0) * usage.input;
    usage.cost.output = (rates.output * (usage.output - image_tokens)
        + image_rate.unwrap_or(0.0) * image_tokens)
        / 1000000.0;
    usage.cost.cache_read = (rates.cache_read / 1000000.0) * usage.cache_read;
    usage.cost.cache_write =
        (rates.cache_write * short_write + rates.input * 2.0 * long_write) / 1000000.0;
    usage.cost.total =
        usage.cost.input + usage.cost.output + usage.cost.cache_read + usage.cost.cache_write;
    usage.cost.total_from_provider = Some(false);
    usage.cost.clone()
}

const EXTENDED_THINKING_LEVELS: [ModelThinkingLevel; 7] = [
    ModelThinkingLevel::Off,
    ModelThinkingLevel::Minimal,
    ModelThinkingLevel::Low,
    ModelThinkingLevel::Medium,
    ModelThinkingLevel::High,
    ModelThinkingLevel::Xhigh,
    ModelThinkingLevel::Max,
];

/// `model.thinkingLevelMap?.[level]`: `None` when left out, `Some(None)` for `null`.
fn mapped_level(
    map: Option<&ThinkingLevelMap>,
    level: ModelThinkingLevel,
) -> Option<Option<&String>> {
    let map = map?;
    let entry = match level {
        ModelThinkingLevel::Off => &map.off,
        ModelThinkingLevel::Minimal => &map.minimal,
        ModelThinkingLevel::Low => &map.low,
        ModelThinkingLevel::Medium => &map.medium,
        ModelThinkingLevel::High => &map.high,
        ModelThinkingLevel::Xhigh => &map.xhigh,
        ModelThinkingLevel::Max => &map.max,
    };
    entry.as_ref().map(Option::as_ref)
}

pub fn get_supported_thinking_levels(model: &Model) -> Vec<ModelThinkingLevel> {
    if !model.reasoning {
        return vec![ModelThinkingLevel::Off];
    }

    EXTENDED_THINKING_LEVELS
        .into_iter()
        .filter(|&level| {
            let mapped = mapped_level(model.thinking_level_map.as_ref(), level);
            if mapped == Some(None) {
                return false;
            }
            if level == ModelThinkingLevel::Xhigh || level == ModelThinkingLevel::Max {
                return mapped.is_some();
            }
            true
        })
        .collect()
}

pub fn clamp_thinking_level(model: &Model, level: ModelThinkingLevel) -> ModelThinkingLevel {
    let available_levels = get_supported_thinking_levels(model);
    if available_levels.contains(&level) {
        return level;
    }

    let Some(requested_index) = EXTENDED_THINKING_LEVELS
        .iter()
        .position(|candidate| *candidate == level)
    else {
        return available_levels
            .first()
            .copied()
            .unwrap_or(ModelThinkingLevel::Off);
    };

    for candidate in &EXTENDED_THINKING_LEVELS[requested_index..] {
        if available_levels.contains(candidate) {
            return *candidate;
        }
    }
    for candidate in EXTENDED_THINKING_LEVELS[..requested_index].iter().rev() {
        if available_levels.contains(candidate) {
            return *candidate;
        }
    }
    available_levels
        .first()
        .copied()
        .unwrap_or(ModelThinkingLevel::Off)
}

/// Check if two models are equal by comparing their type, id, and provider.
/// Returns false if either model is null or undefined.
pub fn models_are_equal(a: Option<&AnyModel>, b: Option<&AnyModel>) -> bool {
    let (Some(a), Some(b)) = (a, b) else {
        return false;
    };
    get_model_type(a) == get_model_type(b) && a.id() == b.id() && a.provider() == b.provider()
}

#[cfg(test)]
#[allow(
    clippy::field_reassign_with_default,
    reason = "the options' fields are reached through Deref"
)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::auth::types::{ApiKeyAuth, AuthNotifyFn, AuthPromptFn, OAuthAuth};
    use crate::types::{
        AssistantContent, AssistantMessageEvent, Message, ModelCost, ModelCostTier, StopReason,
        TextContent, UserMessage, UserMessageContent,
    };

    fn test_model(provider: &str, id: &str) -> Model {
        Model {
            id: id.to_owned(),
            name: id.to_owned(),
            api: "test-api".to_owned(),
            provider: provider.to_owned(),
            base_url: "https://example.test/v1".to_owned(),
            context_window: 10000.0,
            max_tokens: 1000.0,
            ..Model::default()
        }
    }

    fn done_message(model: &Model, text: &str) -> AssistantMessage {
        AssistantMessage {
            content: vec![AssistantContent::Text(TextContent::new(text))],
            api: model.api.clone(),
            provider: model.provider.clone(),
            model: model.id.clone(),
            stop_reason: StopReason::Stop,
            timestamp: now_ms(),
            ..AssistantMessage::default()
        }
    }

    fn respond(model: &Model, text: &str) -> AssistantMessageEventStream {
        let stream = AssistantMessageEventStream::new();
        let message = done_message(model, text);
        stream.push(AssistantMessageEvent::Start {
            partial: message.clone(),
        });
        stream.push(AssistantMessageEvent::Done {
            reason: StopReason::Stop,
            message: message.clone(),
        });
        stream.end(Some(message));
        stream
    }

    /// Ambient auth for keyless test providers; reports "configured" with no auth values.
    fn ambient_auth() -> ApiKeyAuth {
        ApiKeyAuth {
            name: "Ambient".to_owned(),
            login: None,
            check: None,
            resolve: Arc::new(|_| async { Ok(Some(AuthResult::default())) }.boxed()),
        }
    }

    fn env_key_auth(key: Option<&'static str>) -> ApiKeyAuth {
        ApiKeyAuth {
            name: "Test API key".to_owned(),
            login: Some(Arc::new(|_| {
                async {
                    Ok(ApiKeyCredential {
                        key: Some("logged-in".to_owned()),
                        ..ApiKeyCredential::default()
                    })
                }
                .boxed()
            })),
            check: None,
            resolve: Arc::new(move |input| {
                async move {
                    let stored = input.credential.and_then(|credential| credential.key);
                    let source = if stored.is_some() { "stored" } else { "env" };
                    let Some(resolved) = stored.or(key.map(str::to_owned)) else {
                        return Ok(None);
                    };
                    Ok(Some(AuthResult {
                        auth: ModelAuth {
                            api_key: Some(resolved),
                            ..ModelAuth::default()
                        },
                        env: None,
                        source: Some(source.to_owned()),
                    }))
                }
                .boxed()
            }),
        }
    }

    use crate::auth::types::ModelAuth;

    type Calls = Arc<Mutex<Vec<(Model, ProviderStreamOptions)>>>;

    fn test_provider(id: &str, auth: Option<ProviderAuth>, calls: Option<Calls>) -> Provider {
        let models = vec![test_model(id, "model-a")];
        let calls = calls.unwrap_or_default();
        Provider {
            id: id.to_owned(),
            name: id.to_owned(),
            auth: auth.unwrap_or(ProviderAuth {
                api_key: Some(ambient_auth()),
                oauth: None,
            }),
            get_models: Arc::new(move || Ok(models.clone())),
            stream: Arc::new(move |model, _context, options| {
                calls
                    .lock()
                    .push((model.clone(), options.unwrap_or_default()));
                respond(model, "ok")
            }),
            stream_simple: Arc::new(|model, _context, _options| respond(model, "ok")),
            ..Provider::default()
        }
    }

    fn context() -> Context {
        Context {
            messages: vec![Message::User(UserMessage {
                content: UserMessageContent::Text("hi".to_owned()),
                timestamp: 1.0,
                ..UserMessage::default()
            })],
            ..Context::default()
        }
    }

    fn no_interaction() -> AuthInteraction {
        let prompt: AuthPromptFn = Arc::new(|_| async { Ok(String::new()) }.boxed());
        let notify: AuthNotifyFn = Arc::new(|_| {});
        AuthInteraction {
            signal: None,
            prompt,
            notify,
            catch_redirect: None,
        }
    }

    #[test]
    fn registers_replaces_and_deletes_providers() {
        let models = create_models(None);
        models.set_provider(test_provider("a", None, None));
        models.set_provider(test_provider("b", None, None));
        let mut replacement = test_provider("a", None, None);
        replacement.name = "A2".to_owned();
        models.set_provider(replacement);
        let ids: Vec<String> = models
            .get_providers()
            .iter()
            .map(|p| p.id.clone())
            .collect();
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(models.get_provider("a").unwrap().name, "A2");
        models.delete_provider("a");
        assert!(models.get_provider("a").is_none());
        models.clear_providers();
        assert!(models.get_providers().is_empty());
    }

    #[tokio::test]
    async fn get_available_rejects_with_a_failing_source() {
        let models = create_models(None);
        models.set_provider(test_provider("a", None, None));
        models.set_provider(Provider {
            get_models: Arc::new(|| Err("source failed".into())),
            ..test_provider("broken", None, None)
        });
        let available = models
            .get_available(None, AuthOperationOptions::default())
            .await
            .unwrap_err();
        assert_eq!(available.to_string(), "source failed");
        let all_available = models
            .get_all_available(Some("broken"), AuthOperationOptions::default())
            .await
            .unwrap_err();
        assert_eq!(all_available.to_string(), "source failed");
        assert_eq!(
            models
                .get_all_available(Some("a"), AuthOperationOptions::default())
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn lists_and_finds_models_and_swallows_failing_sources() {
        let models = create_models(None);
        models.set_provider(test_provider("a", None, None));
        models.set_provider(Provider {
            id: "broken".to_owned(),
            get_models: Arc::new(|| Err("source failed".into())),
            ..Provider::default()
        });
        assert_eq!(models.get_models(None).len(), 1);
        assert!(models.get_models(Some("broken")).is_empty());
        assert!(models.get_all_models(Some("broken")).is_empty());
        assert_eq!(models.get_model("a", "model-a").unwrap().id, "model-a");
        assert!(models.get_model("a", "missing").is_none());
        assert_eq!(models.get_models_of_type(ModelType::Chat, None).len(), 1);
        assert!(models.get_models_of_type(ModelType::Image, None).is_empty());
        assert!(
            models
                .get_model_of_type(ModelType::Chat, "a", "model-a")
                .is_some()
        );
    }

    #[tokio::test]
    async fn streams_through_the_provider_and_merges_auth_into_options() {
        let calls: Calls = Arc::default();
        let models = create_models(Some(CreateModelsOptions {
            identity: Some(ClientIdentity {
                version: Some("9.9.9".to_owned()),
                ..ClientIdentity::default()
            }),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(
            "p",
            Some(ProviderAuth {
                api_key: Some(env_key_auth(Some("env-key"))),
                oauth: None,
            }),
            Some(calls.clone()),
        ));
        let mut model = test_model("p", "model-a");
        model.headers = Some(IndexMap::from([("X-Model".to_owned(), "m".to_owned())]));

        let mut options = ModelsApiStreamOptions::default();
        options.headers = Some(IndexMap::from([(
            "x-model".to_owned(),
            Some("request".to_owned()),
        )]));
        options.transforms.transform_headers = Some(Arc::new(|mut headers: ProviderHeaders| {
            headers.insert("X-Transformed".to_owned(), Some("yes".to_owned()));
            async move { headers }.boxed()
        }));
        let message = models.complete(&model, &context(), Some(options)).await;
        assert_eq!(message.stop_reason, StopReason::Stop);

        let calls = calls.lock();
        let (request_model, request_options) = &calls[0];
        assert_eq!(request_model.id, "model-a");
        assert_eq!(request_options.api_key.as_deref(), Some("env-key"));
        let headers = request_options.headers.as_ref().unwrap();
        assert_eq!(
            headers.keys().map(String::as_str).collect::<Vec<_>>(),
            ["x-model", "X-Transformed"]
        );
        assert_eq!(headers["x-model"].as_deref(), Some("request"));
        assert_eq!(
            request_options
                .identity
                .as_ref()
                .unwrap()
                .version
                .as_deref(),
            Some("9.9.9")
        );
    }

    fn base_url_auth(base_url: &'static str) -> ApiKeyAuth {
        ApiKeyAuth {
            resolve: Arc::new(move |_| {
                async move {
                    Ok(Some(AuthResult {
                        auth: ModelAuth {
                            base_url: Some(base_url.to_owned()),
                            ..ModelAuth::default()
                        },
                        ..AuthResult::default()
                    }))
                }
                .boxed()
            }),
            ..ambient_auth()
        }
    }

    #[tokio::test]
    async fn replaces_the_base_url_only_with_a_non_empty_auth_base_url() {
        for (auth_base_url, expected) in [
            ("https://auth.test/v2", "https://auth.test/v2"),
            ("", "https://example.test/v1"),
        ] {
            let calls: Calls = Arc::default();
            let models = create_models(None);
            models.set_provider(test_provider(
                "p",
                Some(ProviderAuth {
                    api_key: Some(base_url_auth(auth_base_url)),
                    oauth: None,
                }),
                Some(calls.clone()),
            ));
            let message = models
                .complete(&test_model("p", "model-a"), &context(), None)
                .await;
            assert_eq!(message.stop_reason, StopReason::Stop);
            assert_eq!(calls.lock()[0].0.base_url, expected);
        }
    }

    #[tokio::test]
    async fn produces_an_error_stream_for_unknown_or_unconfigured_providers() {
        let models = create_models(None);
        let message = models
            .complete(&test_model("missing", "m"), &context(), None)
            .await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some("Unknown provider: missing")
        );

        models.set_provider(test_provider(
            "p",
            Some(ProviderAuth {
                api_key: Some(env_key_auth(None)),
                oauth: None,
            }),
            None,
        ));
        let message = models
            .complete_simple(&test_model("p", "m"), &context(), None)
            .await;
        assert_eq!(
            message.error_message.as_deref(),
            Some("Provider is not configured: p")
        );
    }

    #[tokio::test]
    async fn resolves_auth_stored_credential_first_then_ambient() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(
            "p",
            Some(ProviderAuth {
                api_key: Some(env_key_auth(Some("env-key"))),
                oauth: None,
            }),
            None,
        ));
        let ambient = models.get_auth("p".into(), None).await.unwrap().unwrap();
        assert_eq!(ambient.auth.api_key.as_deref(), Some("env-key"));
        assert_eq!(ambient.source.as_deref(), Some("env"));
        assert!(
            models
                .get_auth("missing".into(), None)
                .await
                .unwrap()
                .is_none()
        );

        let credential = models
            .login("p", AuthType::ApiKey, no_interaction(), None)
            .await
            .unwrap();
        assert_eq!(
            credential,
            Credential::ApiKey(ApiKeyCredential {
                key: Some("logged-in".to_owned()),
                ..ApiKeyCredential::default()
            })
        );
        let stored = models.get_auth("p".into(), None).await.unwrap().unwrap();
        assert_eq!(stored.auth.api_key.as_deref(), Some("logged-in"));
        assert_eq!(stored.source.as_deref(), Some("stored"));

        let check = models
            .check_auth("p", AuthOperationOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(check.type_, AuthType::ApiKey);
        assert_eq!(
            models
                .get_available(None, AuthOperationOptions::default())
                .await
                .unwrap()
                .len(),
            1
        );

        let oauth_login = models
            .login("p", AuthType::OAuth, no_interaction(), None)
            .await
            .unwrap_err();
        assert_eq!(oauth_login.to_string(), "p does not support oauth login");

        models
            .logout("p", AuthOperationOptions::default())
            .await
            .unwrap();
        assert!(
            credentials
                .read("p", AuthOperationOptions::default())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn an_oauth_credential_without_an_oauth_handler_is_not_configured() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        credentials
            .modify(
                "p",
                Box::new(|_| {
                    async {
                        Ok(Some(Credential::OAuth(OAuthCredential {
                            access: "a".into(),
                            refresh: "r".into(),
                            expires: now_ms() + 3_600_000.0,
                            ..OAuthCredential::default()
                        })))
                    }
                    .boxed()
                }),
                AuthOperationOptions::default(),
            )
            .await
            .unwrap();
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider("p", None, None));
        assert!(
            models
                .check_auth("p", AuthOperationOptions::default())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            models
                .get_available(None, AuthOperationOptions::default())
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// A catalog server on localhost that answers every request with `body` and counts requests.
    async fn catalog_server(body: String) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buffer = [0u8; 4096];
                    let _ = socket.read(&mut buffer).await;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (format!("http://{address}/models"), requests)
    }

    fn catalog_provider(url: String) -> Provider {
        dynamic_provider(url, vec![AnyModel::Chat(test_model("dynamic", "baseline"))])
    }

    /// A provider over `baseline` that fetches its dynamic models from the catalog at `url`.
    fn dynamic_provider(url: String, baseline: Vec<AnyModel>) -> Provider {
        let fetch_models: FetchModelsFn = Arc::new(move |context: RefreshModelsContext| {
            let url = url.clone();
            async move {
                assert!(context.allow_network);
                let body = reqwest::get(&url).await?.text().await?;
                Ok(known_models(serde_json::from_str(&body)?)?)
            }
            .boxed()
        });
        create_provider(CreateProviderOptions {
            id: "dynamic".to_owned(),
            auth: ProviderAuth {
                api_key: Some(ambient_auth()),
                oauth: None,
            },
            models: baseline,
            fetch_models: Some(fetch_models),
            api: Some(ProviderApi::Single(ProviderStreams {
                stream: Arc::new(|model, _context, _options| respond(model, "ok")),
                stream_simple: Arc::new(|model, _context, _options| respond(model, "ok")),
                fetch_deferred: None,
                cancel_deferred: None,
            })),
            ..CreateProviderOptions::default()
        })
        .unwrap()
    }

    #[tokio::test]
    async fn refreshes_from_a_catalog_server_persists_and_restores_offline() {
        let mut fetched = test_model("dynamic", "fetched");
        fetched.name = "Fetched".to_owned();
        let mut replaced = test_model("dynamic", "baseline");
        replaced.name = "Baseline v2".to_owned();
        let body = serde_json::to_string(&[fetched, replaced]).unwrap();
        let (url, requests) = catalog_server(body).await;

        let store: Arc<dyn ModelsStore> = Arc::new(InMemoryModelsStore::new());
        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(store.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(catalog_provider(url.clone()));
        assert_eq!(models.get_models(Some("dynamic")).len(), 1);

        let result = models.refresh(ModelsRefreshOptions::default()).await;
        assert!(!result.aborted);
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        let names: Vec<String> = models
            .get_models(Some("dynamic"))
            .into_iter()
            .map(|model| model.name)
            .collect();
        assert_eq!(names, ["Baseline v2", "Fetched"]);
        let persisted = store.read("dynamic", None).await.unwrap().unwrap();
        assert_eq!(persisted.models.len(), 2);
        assert!(persisted.checked_at.is_some());

        // A new runtime over the same store restores the catalog without network access.
        let offline = create_models(Some(CreateModelsOptions {
            models_store: Some(store),
            ..CreateModelsOptions::default()
        }));
        offline.set_provider(catalog_provider(url));
        let result = offline
            .refresh(ModelsRefreshOptions {
                allow_network: Some(false),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(result.errors.is_empty());
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(offline.get_models(Some("dynamic")).len(), 2);
    }

    #[tokio::test]
    async fn stored_and_fetched_models_of_unknown_types_are_dropped_instead_of_failing_the_refresh()
    {
        let chat = |id: &str| serde_json::to_value(test_model("dynamic", id)).unwrap();
        let image = |id: &str| {
            serde_json::to_value(ImageModel {
                id: id.to_owned(),
                name: id.to_owned(),
                api: "test-images".to_owned(),
                provider: "dynamic".to_owned(),
                ..ImageModel::default()
            })
            .unwrap()
        };
        let with_type = |mut model: Value, r#type: &str| {
            model["type"] = Value::from(r#type);
            model
        };
        let stored: ModelsStoreEntry = pi_durable_rs_js::from_value(serde_json::json!({
            "models": [
                chat("stored-chat"),
                image("stored-image"),
                with_type(chat("future-embedding"), "embedding"),
                with_type(image("future-video"), "video"),
            ],
        }))
        .unwrap();
        let store: Arc<dyn ModelsStore> = Arc::new(InMemoryModelsStore::new());
        store.write("dynamic", &stored, None).await.unwrap();

        let fetched = serde_json::json!([
            chat("fetched-chat"),
            with_type(image("fetched-video"), "video")
        ]);
        let (url, _requests) = catalog_server(fetched.to_string()).await;
        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(store.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(dynamic_provider(url, Vec::new()));

        let ids = |models: &Arc<dyn MutableModels>| -> Vec<String> {
            models
                .get_all_models(Some("dynamic"))
                .iter()
                .map(|model| model.id().to_owned())
                .collect()
        };
        let restored = models
            .refresh(ModelsRefreshOptions {
                allow_network: Some(false),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(restored.errors.is_empty(), "{:?}", restored.errors);
        assert_eq!(ids(&models), ["stored-chat", "stored-image"]);

        let refreshed = models.refresh(ModelsRefreshOptions::default()).await;
        assert!(refreshed.errors.is_empty(), "{:?}", refreshed.errors);
        assert_eq!(ids(&models), ["fetched-chat"]);
        let persisted = store.read("dynamic", None).await.unwrap().unwrap();
        let persisted_ids: Vec<&str> = persisted.models.iter().map(BaseModel::id).collect();
        assert_eq!(persisted_ids, ["fetched-chat"]);
    }

    #[tokio::test]
    async fn refresh_reports_provider_failures_and_returns_aborted_state() {
        let models = create_models(None);
        let failing: RefreshModelsFn = Arc::new(|context: RefreshModelsContext| {
            async move {
                if context.allow_network {
                    return Err(Box::new(ModelsError::new(
                        ModelsErrorCode::ModelSource,
                        "catalog down",
                        None,
                    )) as ProviderError);
                }
                Ok(())
            }
            .boxed()
        });
        let mut provider = test_provider("failing", None, None);
        provider.refresh_models = Some(failing);
        models.set_provider(provider);
        models.set_provider(test_provider("static", None, None));

        let result = models.refresh(ModelsRefreshOptions::default()).await;
        assert!(!result.aborted);
        assert_eq!(
            result.errors.keys().map(String::as_str).collect::<Vec<_>>(),
            ["failing"]
        );
        assert_eq!(result.errors["failing"].to_string(), "catalog down");

        let controller = AbortController::new();
        controller.abort(None);
        let aborted = models
            .refresh(ModelsRefreshOptions {
                signal: Some(controller.signal().clone()),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(aborted.aborted);
        assert!(aborted.errors.is_empty());

        let skipped = models
            .refresh(ModelsRefreshOptions {
                providers: Some(vec!["static".to_owned()]),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(skipped.errors.is_empty());
    }

    #[tokio::test]
    async fn refreshes_expired_oauth_before_refreshing_models() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        credentials
            .modify(
                "p",
                Box::new(|_| {
                    async {
                        Ok(Some(Credential::OAuth(OAuthCredential {
                            access: "old".into(),
                            refresh: "r".into(),
                            expires: 0.0,
                            ..OAuthCredential::default()
                        })))
                    }
                    .boxed()
                }),
                AuthOperationOptions::default(),
            )
            .await
            .unwrap();
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials),
            ..CreateModelsOptions::default()
        }));
        let seen: Arc<Mutex<Vec<Option<Credential>>>> = Arc::default();
        let record = seen.clone();
        let mut provider = test_provider(
            "p",
            Some(ProviderAuth {
                api_key: None,
                oauth: Some(OAuthAuth {
                    name: "Test OAuth".to_owned(),
                    is_subscription: None,
                    login_label: None,
                    signed_in_label: None,
                    login: Arc::new(|_, _| {
                        async { Err(crate::auth::types::auth_error("not used")) }.boxed()
                    }),
                    refresh: Arc::new(|credential, _| {
                        async move {
                            Ok(OAuthCredential {
                                access: "new".into(),
                                expires: now_ms() + 3_600_000.0,
                                ..credential
                            })
                        }
                        .boxed()
                    }),
                    to_auth: Arc::new(|credential| {
                        async move {
                            Ok(ModelAuth {
                                api_key: Some(credential.access),
                                ..ModelAuth::default()
                            })
                        }
                        .boxed()
                    }),
                }),
            }),
            None,
        );
        provider.refresh_models = Some(Arc::new(move |context: RefreshModelsContext| {
            if context.allow_network {
                record.lock().push(context.credential.clone());
            }
            async { Ok(()) }.boxed()
        }));
        models.set_provider(provider);
        let result = models.refresh(ModelsRefreshOptions::default()).await;
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        let seen = seen.lock();
        let Some(Some(Credential::OAuth(credential))) = seen.first() else {
            panic!("the network phase got no OAuth credential: {seen:?}");
        };
        assert_eq!(credential.access, "new");
    }

    #[tokio::test]
    async fn rejects_publication_from_a_superseded_refresh() {
        let models = create_models(None);
        let (release, released) = oneshot::channel::<()>();
        let released = Arc::new(Mutex::new(Some(released)));
        let published: Arc<Mutex<Vec<bool>>> = Arc::default();
        let record = published.clone();
        let entered = Arc::new(tokio::sync::Notify::new());
        let notify_entered = entered.clone();
        let mut provider = test_provider("slow", None, None);
        provider.refresh_models = Some(Arc::new(move |context: RefreshModelsContext| {
            let released = context
                .allow_network
                .then(|| released.lock().take())
                .flatten();
            let record = record.clone();
            let notify_entered = notify_entered.clone();
            async move {
                if !context.allow_network {
                    return Ok(());
                }
                notify_entered.notify_one();
                if let Some(released) = released {
                    let _ = released.await;
                }
                let accepted = context
                    .publish(ModelsPublication::default())
                    .await
                    .unwrap_or(false);
                record.lock().push(accepted);
                Ok(())
            }
            .boxed()
        }));
        models.set_provider(provider.clone());
        let refresh = {
            let models = models.clone();
            tokio::spawn(async move { models.refresh(ModelsRefreshOptions::default()).await })
        };
        entered.notified().await;
        // Replacing the provider supersedes the running refresh.
        models.set_provider(provider);
        let result = refresh.await.unwrap();
        assert!(result.errors.is_empty());
        let _ = release.send(());
        for _ in 0..100 {
            if !published.lock().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(*published.lock(), [false]);
    }

    #[test]
    fn create_provider_requires_an_implementation() {
        let error = create_provider(CreateProviderOptions {
            id: "empty".to_owned(),
            ..CreateProviderOptions::default()
        })
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Provider empty: at least one of \"api\", \"images\", or \"classifiers\" is required."
        );
    }

    #[tokio::test]
    async fn create_provider_dispatches_by_api_and_errors_for_unknown_apis() {
        let provider = create_provider(CreateProviderOptions {
            id: "mixed".to_owned(),
            auth: ProviderAuth {
                api_key: Some(ambient_auth()),
                oauth: None,
            },
            api: Some(ProviderApi::ByApi(IndexMap::from([(
                "test-api".to_owned(),
                ProviderStreams {
                    stream: Arc::new(|model, _context, _options| respond(model, "by api")),
                    stream_simple: Arc::new(|model, _context, _options| respond(model, "by api")),
                    fetch_deferred: None,
                    cancel_deferred: None,
                },
            )]))),
            ..CreateProviderOptions::default()
        })
        .unwrap();
        assert!(provider.fetch_deferred.is_none() && provider.generate_images.is_none());
        let transcript = normalize_context(&context());
        let model = test_model("mixed", "m");
        let message = (provider.stream)(&model, &transcript, None).result().await;
        assert_eq!(message.stop_reason, StopReason::Stop);
        let mut other = model.clone();
        other.api = "other-api".to_owned();
        let message = (provider.stream_simple)(&other, &transcript, None)
            .result()
            .await;
        assert_eq!(
            message.error_message.as_deref(),
            Some("Provider mixed has no API implementation for \"other-api\"")
        );
    }

    #[test]
    fn merges_headers_case_insensitively() {
        let base = IndexMap::from([
            ("Authorization".to_owned(), Some("a".to_owned())),
            ("X-Keep".to_owned(), Some("k".to_owned())),
        ]);
        let override_ = IndexMap::from([("authorization".to_owned(), None)]);
        let merged = merge_headers(Some(&base), Some(&override_)).unwrap();
        assert_eq!(
            merged.into_iter().collect::<Vec<_>>(),
            [
                ("X-Keep".to_owned(), Some("k".to_owned())),
                ("authorization".to_owned(), None)
            ]
        );
        assert_eq!(merge_headers(None, None), None);
    }

    #[test]
    fn applies_request_wide_pricing_tiers_and_cache_write_rates() {
        let mut model = test_model("p", "m");
        model.cost = ModelCost {
            input: 1.0,
            output: 2.0,
            cache_read: 0.1,
            cache_write: 1.25,
            tiers: Some(vec![ModelCostTier {
                input_tokens_above: 1000.0,
                input: 2.0,
                output: 4.0,
                cache_read: 0.2,
                cache_write: 2.5,
            }]),
            ..ModelCost::default()
        };
        let mut usage = Usage {
            input: 500.0,
            output: 100.0,
            cache_read: 400.0,
            cache_write: 200.0,
            cache_write_1h: Some(100.0),
            ..Usage::default()
        };
        let cost = calculate_cost(&model, &mut usage);
        assert_eq!(cost.input, 2.0 * 500.0 / 1e6);
        assert_eq!(cost.output, 4.0 * 100.0 / 1e6);
        assert_eq!(cost.cache_write, (2.5 * 100.0 + 2.0 * 2.0 * 100.0) / 1e6);
        assert_eq!(cost.total_from_provider, Some(false));
        assert_eq!(usage.cost, cost);
    }

    #[test]
    fn supports_and_clamps_thinking_levels() {
        let mut model = test_model("p", "m");
        assert_eq!(
            get_supported_thinking_levels(&model),
            [ModelThinkingLevel::Off]
        );
        model.reasoning = true;
        assert_eq!(get_supported_thinking_levels(&model).len(), 5);
        model.thinking_level_map = Some(ThinkingLevelMap {
            minimal: Some(None),
            xhigh: Some(Some("xhigh".to_owned())),
            ..ThinkingLevelMap::default()
        });
        assert_eq!(
            get_supported_thinking_levels(&model),
            [
                ModelThinkingLevel::Off,
                ModelThinkingLevel::Low,
                ModelThinkingLevel::Medium,
                ModelThinkingLevel::High,
                ModelThinkingLevel::Xhigh
            ]
        );
        assert_eq!(
            clamp_thinking_level(&model, ModelThinkingLevel::Minimal),
            ModelThinkingLevel::Low
        );
        assert_eq!(
            clamp_thinking_level(&model, ModelThinkingLevel::Max),
            ModelThinkingLevel::Xhigh
        );
    }

    #[test]
    fn compares_models_and_narrows_by_api() {
        let a = AnyModel::Chat(test_model("p", "m"));
        let b = AnyModel::Chat(test_model("p", "m"));
        assert!(models_are_equal(Some(&a), Some(&b)));
        assert!(!models_are_equal(Some(&a), None));
        assert!(has_api(&a, "test-api"));
        assert!(!has_api(&a, "other"));
    }
}
