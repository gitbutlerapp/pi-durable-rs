//! - `ModelRuntime` is a handle to shared state (`Arc`), so the background refresh that `registerProvider` and its
//!   siblings start (`void this.refresh(...)`) can hold it. That refresh runs on a tokio task when a tokio runtime
//!   is running, and is skipped otherwise.
//! - The mutable fields live behind one mutex that is never held across an await.
//! - pi-ai has no `radiusProvider` or `personalizeOpenRouterCatalog`, and `builtinProviders()` has neither provider. A
//!   models.json provider with `oauth: "radius"` therefore keeps the provider models.json and extensions define, and
//!   every builtin provider gets the pi.dev catalog overlay of `withRemoteCatalog`.
//! - `create()` returns an error where the TypeScript pi throws: an auth or models path that is a malformed `file:`
//!   URL, or no home directory to find the agent dir in.
//! - `modelsPath: string | null` is `Option<Option<String>>`: `Some(None)` is `null`, no models.json.
//! - `ModelRuntimeAuthOverrides` is pi-ai's `AuthResolutionOverrides`, which has the same fields.
//! - The snapshot's auth map has an entry per checked provider, `None` for one without auth.
//! - Thrown errors are `AuthError`s (boxed errors); functions that throw `new Error(message)` return a
//!   [`ModelRuntimeError`] with the message.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use indexmap::{IndexMap, IndexSet};
use parking_lot::Mutex;
use pi_durable_rs_ai::auth::resolve::AuthResolutionOverrides;
use pi_durable_rs_ai::auth::types::{
    ApiKeyCredential, AuthCheck, AuthError, AuthInteraction, AuthOperationOptions, AuthResult,
    AuthType, Credential, CredentialInfo, CredentialStore, LoginOptions, aborted_error,
};
use pi_durable_rs_ai::models::{
    AuthTarget, CreateModelsOptions, Models, ModelsApiStreamOptions, ModelsClassifierOptions,
    ModelsDeferredCancelOptions, ModelsDeferredFetchOptions, ModelsImagesOptions, ModelsOptions,
    ModelsRefreshOptions, ModelsRefreshResult, ModelsSimpleStreamOptions, MutableModels, Provider,
    clamp_thinking_level, create_models,
};
use pi_durable_rs_ai::models_store::ModelsStore;
use pi_durable_rs_ai::providers::all::{builtin_providers, get_builtin_model_data_generated_at};
use pi_durable_rs_ai::types::{
    AnyModel, AssistantImages, AssistantMessage, AssistantMessageEventStream, BaseModel,
    ClassifierContext, ClassifierModel, ClassifierOptions, ClassifierResult, Context,
    DeferredCancelOptions, DeferredFetchOptions, DeferredHandle, ImageModel, ImagesContext,
    ImagesOptions, Message, Model, ModelThinkingLevel, ModelType, ProviderHeaders,
    ProviderRequestOptions, ProviderStreamOptions, SimpleStreamOptions, ThinkingLevel,
};
use pi_durable_rs_ai::utils::event_stream::{LazySource, lazy_stream};
use pi_durable_rs_ai::utils::identity::{ClientIdentityTarget, get_open_code_session_headers};
use pi_durable_rs_ai::utils::model_operations::{
    assert_classifier_input_supported, classifier_error_result, image_error_result,
};
use pi_durable_rs_ai::utils::models_error::{ModelsError, ModelsErrorCode};
use pi_durable_rs_ai::utils::transcript::normalize_context;
use pi_durable_rs_js::abort::{AbortController, AbortReason, AbortSignal, DomException};

use crate::config::get_agent_dir;
use crate::core::auth_storage::AuthStorage;
use crate::core::model_config::ModelConfig;
use crate::core::models_store::{FileModelsStore, InMemoryCodingAgentModelsStore};
use crate::core::provider_composer::{
    AuthStatus, AuthStatusSource, CompatibilityRequestConfig, ProviderComposeError,
    ProviderConfigInput, compose_model_provider, configured_request_auth_status,
    resolve_compatibility_request_config, resolve_configured_model_headers,
    validate_extension_provider,
};
use crate::core::remote_catalog_provider::with_remote_catalog;
use crate::core::runtime_credentials::RuntimeCredentials;
use crate::core::virtual_models::{
    FailedRoute, ModelRoute, ModelRouteFn, ModelRouteReason, ModelRouteRequest, PreviousRoute,
    VirtualModelDefinition, create_virtual_model, find_latest_response, is_virtual_model,
    with_virtual_models,
};
use crate::utils::abort::operation_signal;
use crate::utils::paths::native;

/// An error ModelRuntime throws as `new Error(message)`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ModelRuntimeError(pub String);

impl From<ProviderComposeError> for ModelRuntimeError {
    fn from(error: ProviderComposeError) -> Self {
        Self(error.0)
    }
}

fn runtime_error(message: impl Into<String>) -> AuthError {
    Box::new(ModelRuntimeError(message.into()))
}

struct RegisteredVirtualModel {
    model: Model,
    route: ModelRouteFn,
}

#[derive(Clone, Default)]
struct ModelRuntimeSnapshot {
    all: Vec<Model>,
    available: Vec<Model>,
    configured_providers: HashSet<String>,
    stored_providers: HashSet<String>,
    auth: HashMap<String, Option<AuthCheck>>,
}

#[derive(Clone, Default)]
pub struct CreateModelRuntimeOptions {
    /// Credential storage. Defaults to the file at authPath.
    pub credentials: Option<Arc<dyn CredentialStore>>,
    pub auth_path: Option<String>,
    /// `Some(None)` is `null`: no models.json.
    pub models_path: Option<Option<String>>,
    pub models_store: Option<Arc<dyn ModelsStore>>,
    pub models_store_path: Option<String>,
    /// Allow create() to refresh model catalogs over the network. Defaults to false.
    pub allow_model_network: Option<bool>,
    /// Timeout for the create-time network model refresh.
    pub model_refresh_timeout_ms: Option<f64>,
    pub catalog_base_url: Option<String>,
    /// Optional caller cancellation for initial cache restoration and availability checks.
    pub signal: Option<AbortSignal>,
    /// Skip initial catalog and availability refresh. Static models remain available.
    pub refresh_on_create: Option<bool>,
}

/// `ModelRuntimeAuthOverrides`: `apiKey`, `env`, `minOAuthValidityMs` and `signal`.
pub type ModelRuntimeAuthOverrides = AuthResolutionOverrides;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CredentialSynchronizationOperation {
    Login,
    Logout,
    SetRuntimeApiKey,
    RemoveRuntimeApiKey,
}

impl CredentialSynchronizationOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Login => "login",
            Self::Logout => "logout",
            Self::SetRuntimeApiKey => "setRuntimeApiKey",
            Self::RemoveRuntimeApiKey => "removeRuntimeApiKey",
        }
    }
}

/// Credentials changed successfully, but the local model/auth snapshot could not be synchronized.
#[derive(Debug, thiserror::Error)]
#[error("Credential {} committed for {provider_id}, but local synchronization failed", operation.as_str())]
pub struct CredentialSynchronizationError {
    pub provider_id: String,
    pub operation: CredentialSynchronizationOperation,
    pub credential: Option<Credential>,
    #[source]
    pub cause: AuthError,
}

impl CredentialSynchronizationError {
    pub const NAME: &'static str = "CredentialSynchronizationError";
}

fn merge_headers(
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

/// `path.dirname(path)`.
fn dirname(path: &str) -> String {
    match std::path::Path::new(path).parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_string_lossy().into_owned(),
        Some(_) => ".".to_owned(),
        None => path.to_owned(),
    }
}

fn to_provider_headers(headers: Option<IndexMap<String, String>>) -> Option<ProviderHeaders> {
    headers.map(|headers| {
        headers
            .into_iter()
            .map(|(name, value)| (name, Some(value)))
            .collect()
    })
}

/// `error instanceof Error ? error.message : String(error)`.
fn error_message(error: &AuthError) -> String {
    error.to_string()
}

fn abort_error(signal: &AbortSignal) -> AuthError {
    aborted_error(signal.reason().unwrap_or_else(|| {
        AbortReason::error(DomException::new(
            "This operation was aborted",
            "AbortError",
        ))
    }))
}

fn throw_if_aborted(signal: &AbortSignal) -> Result<(), AuthError> {
    if signal.aborted() {
        return Err(abort_error(signal));
    }
    Ok(())
}

/// A model `prepareRequest` can send a request for: `{ ...model, baseUrl }` sets its base URL.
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

/// The `ProviderRequestOptions` fields of a request options type that `prepareRequest` reads and sets.
trait RequestOptions: Default + Send + 'static {
    type Model;
    fn request(&self) -> &ProviderRequestOptions<Self::Model>;
    fn request_mut(&mut self) -> &mut ProviderRequestOptions<Self::Model>;
    /// `"sessionId" in options && typeof options.sessionId === "string"`.
    fn session_id(&self) -> Option<&str> {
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

impl RequestOptions for DeferredCancelOptions {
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

fn options_signal<O: RequestOptions>(options: Option<&ModelsOptions<O>>) -> Option<AbortSignal> {
    options.and_then(|options| options.base.request().signal.clone())
}

/// What `prepareRequest` returns.
struct PreparedRequest<M, O> {
    provider: Arc<Provider>,
    model: M,
    options: O,
}

/// Options of `resolveModel`.
#[derive(Clone, Debug)]
pub struct ResolveModelOptions {
    pub reason: ModelRouteReason,
    pub thinking_level: ModelThinkingLevel,
    pub signal: Option<AbortSignal>,
    pub failed: Option<AssistantMessage>,
    pub state: Option<serde_json::Value>,
}

type CredentialOperationTail = (u64, Shared<BoxFuture<'static, ()>>);

struct State {
    builtins: IndexMap<String, Arc<Provider>>,
    native_extension_providers: IndexMap<String, Arc<Provider>>,
    extension_providers: IndexMap<String, Arc<ProviderConfigInput>>,
    /// Virtual models by provider id, then model id.
    virtual_models: IndexMap<String, IndexMap<String, RegisteredVirtualModel>>,
    composition_errors: IndexMap<String, String>,
    config: Arc<ModelConfig>,
    snapshot: ModelRuntimeSnapshot,
    availability_refresh_seq: u64,
    availability_error_seq: u64,
    provider_availability_seq: HashMap<String, u64>,
    availability_error: Option<String>,
}

struct Inner {
    models: Arc<dyn MutableModels>,
    credentials: Arc<RuntimeCredentials>,
    default_builtins: IndexMap<String, Arc<Provider>>,
    models_path: Option<String>,
    model_network_enabled: bool,
    state: Mutex<State>,
    credential_operations: Mutex<HashMap<String, CredentialOperationTail>>,
    next_credential_operation: AtomicU64,
    /// Aborted by dispose(), so a replaced runtime starts no new OAuth refresh.
    lifetime: AbortController,
}

/// Configured pi-ai Models collection used by coding-agent and SDK consumers.
#[derive(Clone)]
pub struct ModelRuntime {
    inner: Arc<Inner>,
}

impl ModelRuntime {
    fn new(
        credentials: Arc<RuntimeCredentials>,
        config: ModelConfig,
        models_path: Option<String>,
        models_store: Arc<dyn ModelsStore>,
        providers: Vec<Provider>,
        model_network_enabled: bool,
    ) -> Self {
        let default_builtins: IndexMap<String, Arc<Provider>> = providers
            .into_iter()
            .map(|provider| (provider.id.clone(), Arc::new(provider)))
            .collect();
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            models_store: Some(models_store),
            ..CreateModelsOptions::default()
        }));
        let runtime = Self {
            inner: Arc::new(Inner {
                models,
                credentials,
                default_builtins: default_builtins.clone(),
                models_path,
                model_network_enabled,
                state: Mutex::new(State {
                    builtins: default_builtins,
                    native_extension_providers: IndexMap::new(),
                    extension_providers: IndexMap::new(),
                    virtual_models: IndexMap::new(),
                    composition_errors: IndexMap::new(),
                    config: Arc::new(config),
                    snapshot: ModelRuntimeSnapshot::default(),
                    availability_refresh_seq: 0,
                    availability_error_seq: 0,
                    provider_availability_seq: HashMap::new(),
                    availability_error: None,
                }),
                credential_operations: Mutex::new(HashMap::new()),
                next_credential_operation: AtomicU64::new(0),
                lifetime: AbortController::new(),
            }),
        };
        runtime.rebuild_providers();
        runtime
    }

    pub async fn create(options: CreateModelRuntimeOptions) -> Result<ModelRuntime, AuthError> {
        let store: Arc<dyn CredentialStore> = match options.credentials.clone() {
            Some(credentials) => credentials,
            None => Arc::new(AuthStorage::create(options.auth_path.as_deref())?),
        };
        let credentials = Arc::new(RuntimeCredentials::new(store));
        let models_path = match options.models_path.clone() {
            Some(None) => None,
            Some(Some(models_path)) => Some(models_path),
            None => Some(native::join(&[&get_agent_dir()?, "models.json"])),
        };
        let config = ModelConfig::load(models_path.as_deref()).await;
        let models_store: Arc<dyn ModelsStore> = match options.models_store.clone() {
            Some(models_store) => models_store,
            None => match &models_path {
                Some(models_path) => {
                    let store_path = match &options.models_store_path {
                        Some(store_path) => store_path.clone(),
                        None => native::join(&[&dirname(models_path), "models-store.json"]),
                    };
                    Arc::new(FileModelsStore::new(Some(&store_path))?)
                }
                None => Arc::new(InMemoryCodingAgentModelsStore::new()),
            },
        };
        let builtin_model_data_generated_at = get_builtin_model_data_generated_at();
        let providers = builtin_providers()
            .into_iter()
            .map(|provider| {
                if provider.id == "radius" {
                    return provider;
                }
                // The TypeScript pi narrows OpenRouter's catalog to the models, limits and prices of the user's key
                // (`withPersonalizedCatalog` with `personalizeOpenRouterCatalog`). `builtinProviders()` has no
                // openrouter provider here.
                with_remote_catalog(
                    provider,
                    options.catalog_base_url.as_deref(),
                    builtin_model_data_generated_at,
                )
            })
            .collect();
        let runtime = ModelRuntime::new(
            credentials,
            config,
            models_path,
            models_store,
            providers,
            std::env::var_os("PI_OFFLINE").is_none(),
        );
        runtime.configure_radius_providers();
        runtime.rebuild_providers();
        let refresh_from_network =
            runtime.inner.model_network_enabled && options.allow_model_network == Some(true);
        let controller = match options.model_refresh_timeout_ms {
            Some(timeout_ms) if refresh_from_network => Some((AbortController::new(), timeout_ms)),
            _ => None,
        };
        let timeout = controller.as_ref().map(|(controller, timeout_ms)| {
            let controller = controller.clone();
            let timeout_ms = *timeout_ms;
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(timeout_ms.max(0.0) as u64)).await;
                controller.abort(None);
            })
        });
        let signal = match &controller {
            Some((controller, _)) => Some(match &options.signal {
                Some(signal) => AbortSignal::any(&[signal.clone(), controller.signal().clone()]),
                None => controller.signal().clone(),
            }),
            None => options.signal.clone(),
        };
        if options.refresh_on_create != Some(false) {
            runtime
                .refresh(ModelsRefreshOptions {
                    allow_network: Some(refresh_from_network),
                    signal,
                    ..ModelsRefreshOptions::default()
                })
                .await;
        }
        if let Some(timeout) = timeout {
            timeout.abort();
        }
        Ok(runtime)
    }

    fn configure_radius_providers(&self) {
        let mut state = self.inner.state.lock();
        state.builtins = self.inner.default_builtins.clone();
        // In the TypeScript pi, a models.json provider with `oauth: "radius"` and a baseUrl gets
        // `radiusProvider({ id, name, gateway })` as its builtin here. pi-ai has no radius provider.
    }

    fn provider_ids(state: &State) -> IndexSet<String> {
        state
            .builtins
            .keys()
            .chain(state.native_extension_providers.keys())
            .cloned()
            .chain(state.config.get_provider_ids())
            .chain(state.extension_providers.keys().cloned())
            .chain(state.virtual_models.keys().cloned())
            .collect()
    }

    /// Returns the provider without virtual models, or undefined when only virtual models define it.
    fn recompose_provider(&self, provider_id: &str) -> Option<Arc<Provider>> {
        let (provider, virtual_models) = {
            let mut state = self.inner.state.lock();
            let provider = Self::compose_provider(&mut state, provider_id);
            let virtual_models: Vec<Model> = state
                .virtual_models
                .get(provider_id)
                .map(|models| models.values().map(|entry| entry.model.clone()).collect())
                .unwrap_or_default();
            (provider, virtual_models)
        };
        if !virtual_models.is_empty() {
            self.inner.models.set_provider(with_virtual_models(
                provider_id,
                provider.as_deref().cloned(),
                virtual_models,
            ));
        } else if let Some(provider) = &provider {
            self.inner.models.set_provider((**provider).clone());
        } else {
            self.inner.models.delete_provider(provider_id);
        }
        provider
    }

    /// The provider without virtual models, or undefined when nothing defines it.
    fn compose_provider(state: &mut State, provider_id: &str) -> Option<Arc<Provider>> {
        let base = state
            .native_extension_providers
            .get(provider_id)
            .or_else(|| state.builtins.get(provider_id))
            .cloned();
        let extension = state.extension_providers.get(provider_id).cloned();
        if state.config.get_provider(provider_id).is_none() && extension.is_none() {
            // No overlays: use the builtin untouched so its auth/login/stream behavior is exact.
            state.composition_errors.shift_remove(provider_id);
            return base;
        }
        match compose_model_provider(provider_id, base.clone(), &state.config, extension) {
            Ok(provider) => {
                state.composition_errors.shift_remove(provider_id);
                Some(Arc::new(provider))
            }
            Err(error) => {
                state
                    .composition_errors
                    .insert(provider_id.to_owned(), error.0);
                base
            }
        }
    }

    fn rebuild_providers(&self) {
        self.inner.models.clear_providers();
        let ids = {
            let mut state = self.inner.state.lock();
            state.composition_errors.clear();
            Self::provider_ids(&state)
        };
        for provider_id in ids {
            self.recompose_provider(&provider_id);
        }
        self.update_model_snapshot();
    }

    fn update_model_snapshot(&self) {
        let all = self.inner.models.get_models(None);
        let mut state = self.inner.state.lock();
        let available = all
            .iter()
            .filter(|model| {
                state
                    .snapshot
                    .configured_providers
                    .contains(&model.provider)
            })
            .cloned()
            .collect();
        state.snapshot.all = all;
        state.snapshot.available = available;
    }

    async fn run_availability_refresh(
        &self,
        seq: u64,
        error_seq: u64,
        signal: AbortSignal,
    ) -> Result<(), AuthError> {
        let models = &self.inner.models;
        let providers = models.get_providers();
        let options = || AuthOperationOptions {
            signal: Some(signal.clone()),
        };
        let (available, checks, credentials) = futures::try_join!(
            models.get_available(None, options()),
            futures::future::try_join_all(providers.iter().map(|provider| {
                let id = provider.id.clone();
                let check = models.check_auth(&provider.id, options());
                async move { Ok::<_, AuthError>((id, check.await?)) }
            })),
            self.inner.credentials.list(options()),
        )?;
        let all = models.get_models(None);
        let mut state = self.inner.state.lock();
        if seq != state.availability_refresh_seq {
            return Ok(());
        }
        let configured_providers = checks
            .iter()
            .filter(|(_, check)| check.is_some())
            .map(|(provider_id, _)| provider_id.clone())
            .collect();
        state.snapshot = ModelRuntimeSnapshot {
            all,
            available,
            configured_providers,
            stored_providers: credentials
                .into_iter()
                .map(|entry: CredentialInfo| entry.provider_id)
                .collect(),
            auth: checks.into_iter().collect(),
        };
        if error_seq == state.availability_error_seq {
            state.availability_error = None;
        }
        Ok(())
    }

    async fn queue_availability_refresh(
        &self,
        signal: Option<AbortSignal>,
    ) -> Result<(), AuthError> {
        let (seq, error_seq) = {
            let mut state = self.inner.state.lock();
            state.availability_refresh_seq += 1;
            for provider_seq in state.provider_availability_seq.values_mut() {
                *provider_seq += 1;
            }
            state.availability_error_seq += 1;
            (state.availability_refresh_seq, state.availability_error_seq)
        };
        let effective_signal = operation_signal(signal.as_ref());
        let result = self
            .run_availability_refresh(seq, error_seq, effective_signal.clone())
            .await;
        if let Err(error) = &result {
            let mut state = self.inner.state.lock();
            if error_seq == state.availability_error_seq && !effective_signal.aborted() {
                state.availability_error = Some(error_message(error));
            }
        }
        result
    }

    /// The models of the current catalog `all` that `approved` lists by provider and ID.
    ///
    /// models.json and a provider refresh can both change the catalog before an availability check runs, and a
    /// cancelled check doesn't roll those changes back. So eligibility follows the provider and ID, not the model: a
    /// removed ID disappears, a kept ID takes its current definition, and a new ID waits for a check to approve it.
    /// Unlike `update_model_snapshot`, this never takes a configured provider's auth as approval.
    fn filtered_catalog(all: &[Model], approved: &[Model]) -> Vec<Model> {
        let mut ids: HashMap<&str, HashSet<&str>> = HashMap::new();
        for model in approved {
            ids.entry(model.provider.as_str())
                .or_default()
                .insert(model.id.as_str());
        }
        all.iter()
            .filter(|model| {
                ids.get(model.provider.as_str())
                    .is_some_and(|ids| ids.contains(model.id.as_str()))
            })
            .cloned()
            .collect()
    }

    /// A scoped check changes eligibility only for its own provider. A configured credential may allow only part of
    /// a provider's catalog, so scoped refreshes and credential changes must not call `update_model_snapshot`: it
    /// lists every model of a configured provider, but only this provider's filter runs again. The last filtered
    /// snapshot stays until this check succeeds, which then merges just this provider's result. A failed or
    /// cancelled check publishes nothing.
    async fn refresh_provider_availability(
        &self,
        provider_id: &str,
        signal: AbortSignal,
    ) -> Result<(), AuthError> {
        let (provider_seq, error_seq) = {
            let mut state = self.inner.state.lock();
            // Invalidate any full availability pass that started before this credential change.
            state.availability_refresh_seq += 1;
            let provider_seq = state
                .provider_availability_seq
                .get(provider_id)
                .copied()
                .unwrap_or(0)
                + 1;
            state
                .provider_availability_seq
                .insert(provider_id.to_owned(), provider_seq);
            state.availability_error_seq += 1;
            (provider_seq, state.availability_error_seq)
        };
        let result = async {
            let models = &self.inner.models;
            let options = || AuthOperationOptions {
                signal: Some(signal.clone()),
            };
            let (available, auth, credential) = futures::try_join!(
                models.get_available(Some(provider_id), options()),
                models.check_auth(provider_id, options()),
                self.inner.credentials.read(provider_id, options()),
            )?;
            throw_if_aborted(&signal)?;
            let all = models.get_models(None);
            let mut state = self.inner.state.lock();
            if state.provider_availability_seq.get(provider_id) != Some(&provider_seq) {
                return Ok(());
            }
            let mut snapshot = state.snapshot.clone();
            match auth {
                Some(auth) => {
                    snapshot.configured_providers.insert(provider_id.to_owned());
                    snapshot.auth.insert(provider_id.to_owned(), Some(auth));
                }
                None => {
                    snapshot.configured_providers.remove(provider_id);
                    snapshot.auth.remove(provider_id);
                }
            }
            if credential.is_some() {
                snapshot.stored_providers.insert(provider_id.to_owned());
            } else {
                snapshot.stored_providers.remove(provider_id);
            }
            let approved: Vec<Model> = snapshot
                .available
                .iter()
                .filter(|model| model.provider != provider_id)
                .cloned()
                .chain(available)
                .collect();
            snapshot.available = Self::filtered_catalog(&all, &approved);
            snapshot.all = all;
            state.snapshot = snapshot;
            if error_seq == state.availability_error_seq {
                state.availability_error = None;
            }
            Ok(())
        }
        .await;
        if let Err(error) = &result {
            let mut state = self.inner.state.lock();
            if state.provider_availability_seq.get(provider_id) == Some(&provider_seq)
                && error_seq == state.availability_error_seq
                && !signal.aborted()
            {
                state.availability_error = Some(error_message(error));
            }
        }
        result
    }

    pub fn get_available_snapshot(&self) -> Vec<Model> {
        self.inner.state.lock().snapshot.available.clone()
    }

    pub fn get_error(&self) -> Option<String> {
        let state = self.inner.state.lock();
        let mut errors: Vec<String> = Vec::new();
        if let Some(config_error) = state.config.get_error() {
            errors.push(config_error.to_owned());
        }
        for (provider_id, error) in &state.composition_errors {
            errors.push(format!("Provider \"{provider_id}\": {error}"));
        }
        if let Some(availability_error) = &state.availability_error {
            errors.push(format!("Availability refresh: {availability_error}"));
        }
        (!errors.is_empty()).then(|| errors.join("\n\n"))
    }

    pub fn get_registered_provider_config(
        &self,
        provider_id: &str,
    ) -> Option<Arc<ProviderConfigInput>> {
        self.inner
            .state
            .lock()
            .extension_providers
            .get(provider_id)
            .cloned()
    }

    pub fn get_registered_provider_ids(&self) -> Vec<String> {
        let state = self.inner.state.lock();
        state
            .extension_providers
            .keys()
            .chain(state.native_extension_providers.keys())
            .cloned()
            .collect::<IndexSet<String>>()
            .into_iter()
            .collect()
    }

    pub fn get_registered_native_provider(&self, provider_id: &str) -> Option<Arc<Provider>> {
        self.inner
            .state
            .lock()
            .native_extension_providers
            .get(provider_id)
            .cloned()
    }

    /// Internal: compatibility fallback for ModelRegistry when provider auth is unconfigured.
    pub fn get_compatibility_request_config(
        &self,
        model: &Model,
    ) -> Result<CompatibilityRequestConfig, ModelRuntimeError> {
        let (config, extension) = self.provider_layers(&model.provider);
        Ok(resolve_compatibility_request_config(
            &AnyModel::Chat(model.clone()),
            config.as_deref(),
            extension.as_deref(),
        )?)
    }

    fn provider_layers(
        &self,
        provider_id: &str,
    ) -> (
        Option<Arc<crate::core::model_config::ModelsJsonProvider>>,
        Option<Arc<ProviderConfigInput>>,
    ) {
        let state = self.inner.state.lock();
        (
            state.config.get_provider(provider_id).cloned(),
            state.extension_providers.get(provider_id).cloned(),
        )
    }

    pub fn is_using_oauth(&self, provider_id: &str) -> bool {
        self.inner
            .state
            .lock()
            .snapshot
            .auth
            .get(provider_id)
            .and_then(Option::as_ref)
            .is_some_and(|check| check.type_ == AuthType::OAuth)
    }

    pub fn is_using_subscription(&self, provider_id: &str) -> bool {
        self.is_using_oauth(provider_id)
            && self
                .inner
                .models
                .get_provider(provider_id)
                .and_then(|provider| {
                    provider
                        .auth
                        .oauth
                        .as_ref()
                        .and_then(|oauth| oauth.is_subscription)
                })
                == Some(true)
    }

    pub fn has_configured_auth(&self, provider_id: &str) -> bool {
        self.inner
            .state
            .lock()
            .snapshot
            .configured_providers
            .contains(provider_id)
    }

    /// `getAuth(providerOrModel, overrides)`.
    pub async fn get_auth_for(
        &self,
        target: AuthTarget<'_>,
        overrides: ModelRuntimeAuthOverrides,
    ) -> Result<Option<AuthResult>, AuthError> {
        // Auth resolution refreshes an expiring OAuth token, so it stops with the runtime.
        let overrides = ModelRuntimeAuthOverrides {
            signal: Some(self.with_lifetime(overrides.signal.as_ref())),
            ..overrides
        };
        let model = match target {
            AuthTarget::Provider(provider_id) => {
                return self
                    .inner
                    .models
                    .get_auth(AuthTarget::Provider(provider_id), Some(overrides))
                    .await;
            }
            AuthTarget::Model(model) => model,
        };
        let override_env = overrides.env.clone();
        let Some(resolution) = self
            .inner
            .models
            .get_auth(AuthTarget::Model(model), Some(overrides))
            .await?
        else {
            return Ok(None);
        };
        let (config, extension) = self.provider_layers(model.provider());
        let mut env = resolution.env.clone().unwrap_or_default();
        env.extend(override_env.unwrap_or_default());
        let configured_headers = resolve_configured_model_headers(
            model,
            config.as_deref(),
            extension.as_deref(),
            Some(&env),
        )?;
        let headers = merge_headers(
            resolution.auth.headers.as_ref(),
            to_provider_headers(configured_headers).as_ref(),
        );
        let mut resolution = resolution;
        resolution.auth.headers = headers;
        Ok(Some(resolution))
    }

    fn enqueue_credential_operation<T, F>(
        &self,
        provider_id: &str,
        signal: AbortSignal,
        task: F,
    ) -> impl Future<Output = Result<T, AuthError>> + Send + 'static
    where
        T: Send + 'static,
        F: Future<Output = Result<T, AuthError>> + Send + 'static,
    {
        let id = self
            .inner
            .next_credential_operation
            .fetch_add(1, Ordering::Relaxed);
        let (mark_started, started) = tokio::sync::oneshot::channel::<()>();
        let (settled_tx, settled_rx) = tokio::sync::oneshot::channel::<()>();
        let tail: Shared<BoxFuture<'static, ()>> = async move {
            let _ = settled_rx.await;
        }
        .boxed()
        .shared();
        let previous = {
            let mut operations = self.inner.credential_operations.lock();
            let previous = operations.get(provider_id).map(|(_, tail)| tail.clone());
            operations.insert(provider_id.to_owned(), (id, tail.clone()));
            previous
        };
        // The operation runs on its own task, so it settles whether or not this call keeps waiting for it.
        let operation_signal = signal.clone();
        let operation = tokio::spawn(async move {
            let result = async {
                if let Some(previous) = previous {
                    previous.await;
                }
                throw_if_aborted(&operation_signal)?;
                let _ = mark_started.send(());
                task.await
            }
            .await;
            let _ = settled_tx.send(());
            result
        });
        let inner = self.inner.clone();
        let cleanup_provider = provider_id.to_owned();
        tokio::spawn(async move {
            tail.await;
            let mut operations = inner.credential_operations.lock();
            if operations
                .get(&cleanup_provider)
                .is_some_and(|(tail_id, _)| *tail_id == id)
            {
                operations.remove(&cleanup_provider);
            }
        });
        async move {
            if signal.aborted() {
                return Err(abort_error(&signal));
            }
            tokio::select! {
                biased;
                // A dropped sender means the operation failed before it started; its result says why.
                _ = started => {}
                () = signal.wait() => return Err(abort_error(&signal)),
            }
            match operation.await {
                Ok(result) => result,
                Err(error) => Err(runtime_error(format!(
                    "Credential operation failed: {error}"
                ))),
            }
        }
    }

    async fn synchronize_credential_state(
        &self,
        provider_id: &str,
        operation: CredentialSynchronizationOperation,
        credential: Option<Credential>,
        signal: &AbortSignal,
    ) -> Result<(), AuthError> {
        let result: Result<(), AuthError> = async {
            throw_if_aborted(signal)?;
            self.recompose_provider(provider_id);
            let composition_error = self
                .inner
                .state
                .lock()
                .composition_errors
                .get(provider_id)
                .cloned();
            if let Some(composition_error) = composition_error {
                return Err(runtime_error(composition_error));
            }
            let mut result = self
                .inner
                .models
                .refresh(ModelsRefreshOptions {
                    allow_network: Some(false),
                    providers: Some(vec![provider_id.to_owned()]),
                    signal: Some(signal.clone()),
                    ..ModelsRefreshOptions::default()
                })
                .await;
            if result.aborted {
                throw_if_aborted(signal)?;
            }
            if let Some(refresh_error) = result.errors.shift_remove(provider_id) {
                return Err(refresh_error);
            }
            self.refresh_provider_availability(provider_id, signal.clone())
                .await
        }
        .await;
        result.map_err(|cause| {
            Box::new(CredentialSynchronizationError {
                provider_id: provider_id.to_owned(),
                operation,
                credential,
                cause,
            }) as AuthError
        })
    }

    pub async fn set_runtime_api_key(
        &self,
        provider_id: &str,
        api_key: &str,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError> {
        let signal = operation_signal(options.signal.as_ref());
        let runtime = self.clone();
        let provider = provider_id.to_owned();
        let key = api_key.to_owned();
        let task_signal = signal.clone();
        self.enqueue_credential_operation(provider_id, signal, async move {
            runtime
                .inner
                .credentials
                .set_runtime_api_key(&provider, &key);
            runtime
                .synchronize_credential_state(
                    &provider,
                    CredentialSynchronizationOperation::SetRuntimeApiKey,
                    Some(Credential::ApiKey(ApiKeyCredential {
                        key: Some(key.clone()),
                        ..ApiKeyCredential::default()
                    })),
                    &task_signal,
                )
                .await
        })
        .await
    }

    pub async fn remove_runtime_api_key(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError> {
        let signal = operation_signal(options.signal.as_ref());
        let runtime = self.clone();
        let provider = provider_id.to_owned();
        let task_signal = signal.clone();
        self.enqueue_credential_operation(provider_id, signal, async move {
            runtime.inner.credentials.remove_runtime_api_key(&provider);
            runtime
                .synchronize_credential_state(
                    &provider,
                    CredentialSynchronizationOperation::RemoveRuntimeApiKey,
                    None,
                    &task_signal,
                )
                .await
        })
        .await
    }

    /// Wait until credential writes already in progress finish, such as an OAuth refresh started by a
    /// background catalog refresh. Call before the process exits so a rotated token is not lost.
    pub async fn settle_credential_writes(&self) {
        self.inner.credentials.settled().await;
    }

    /// Retire this runtime when a session replaces it: its catalog refreshes and auth resolution stop,
    /// so it starts no new OAuth refresh. Resolves when credential writes in progress have finished. pi-ai
    /// finishes and saves an OAuth refresh whose token request has started even when it is aborted, so
    /// exiting after this does not lose a rotated refresh token.
    pub fn dispose(&self) -> impl Future<Output = ()> + Send + 'static {
        self.inner.lifetime.abort(None);
        self.inner.credentials.settled()
    }

    fn with_lifetime(&self, signal: Option<&AbortSignal>) -> AbortSignal {
        let lifetime = self.inner.lifetime.signal();
        match signal {
            Some(signal) => AbortSignal::any(&[signal.clone(), lifetime.clone()]),
            None => lifetime.clone(),
        }
    }

    pub async fn list_credentials(
        &self,
        options: AuthOperationOptions,
    ) -> Result<Vec<CredentialInfo>, AuthError> {
        self.inner.credentials.list(options).await
    }

    pub fn get_provider_auth_status(&self, provider_id: &str) -> AuthStatus {
        if self.inner.credentials.has_runtime_api_key(provider_id) {
            return AuthStatus {
                configured: true,
                source: Some(AuthStatusSource::Runtime),
                label: None,
            };
        }
        let state = self.inner.state.lock();
        // A stored credential owns the provider, so it is configured only when it resolves. A failing
        // `!command` key leaves it unresolved, and requests fail with it (#12164). The source still says
        // that a stored credential exists, so the UI can tell this apart from no credential at all.
        if state.snapshot.stored_providers.contains(provider_id) {
            return AuthStatus {
                configured: state.snapshot.configured_providers.contains(provider_id),
                source: Some(AuthStatusSource::Stored),
                label: None,
            };
        }
        if let Some(configured) = configured_request_auth_status(
            state.config.get_provider(provider_id).map(Arc::as_ref),
            state.extension_providers.get(provider_id).map(Arc::as_ref),
        ) {
            return configured;
        }
        match state
            .snapshot
            .auth
            .get(provider_id)
            .and_then(Option::as_ref)
        {
            Some(check) => AuthStatus {
                configured: true,
                source: Some(AuthStatusSource::Environment),
                label: check.source.clone(),
            },
            None => AuthStatus::default(),
        }
    }

    async fn prepare_request<M, O>(
        &self,
        model: &M,
        options: Option<ModelsOptions<O>>,
        any_model: AnyModel,
    ) -> Result<PreparedRequest<M, O>, AuthError>
    where
        M: RequestModel,
        O: RequestOptions<Model = M>,
    {
        let Some(provider) = self.inner.models.get_provider(model.provider()) else {
            return Err(Box::new(ModelsError::new(
                ModelsErrorCode::Provider,
                format!("Unknown provider: {}", model.provider()),
                None,
            )));
        };
        let request = options.as_ref().map(|options| options.base.request());
        let resolution = self
            .get_auth_for(
                AuthTarget::Model(&any_model),
                AuthResolutionOverrides {
                    api_key: request.and_then(|request| request.api_key.clone()),
                    env: request.and_then(|request| request.env.clone()),
                    signal: request.and_then(|request| request.signal.clone()),
                    min_oauth_validity_ms: None,
                },
            )
            .await?;
        let Some(resolution) = resolution else {
            return Err(Box::new(ModelsError::new(
                ModelsErrorCode::Auth,
                format!("Provider is not configured: {}", model.provider()),
                None,
            )));
        };

        let (mut provider_options, transforms) = match options {
            Some(options) => (options.base, options.transforms),
            None => (O::default(), Default::default()),
        };
        let mut request_model = model.clone();
        if let Some(base_url) = resolution
            .auth
            .base_url
            .clone()
            .filter(|base_url| !base_url.is_empty())
        {
            request_model.set_base_url(base_url);
        }
        let session_headers = to_provider_headers(get_open_code_session_headers(
            &ClientIdentityTarget {
                provider: request_model.provider(),
                base_url: request_model.base_url(),
            },
            provider_options.session_id(),
        ));
        let mut headers = merge_headers(
            merge_headers(session_headers.as_ref(), resolution.auth.headers.as_ref()).as_ref(),
            provider_options.request().headers.as_ref(),
        );
        if let Some(transform_headers) = &transforms.transform_headers {
            headers = Some(transform_headers(headers.unwrap_or_default()).await);
        }
        let request_env = provider_options.request().env.clone();
        let env = if resolution.env.is_some() || request_env.is_some() {
            let mut env = resolution.env.clone().unwrap_or_default();
            env.extend(request_env.unwrap_or_default());
            Some(env)
        } else {
            None
        };
        let request = provider_options.request_mut();
        request.api_key = request.api_key.clone().or(resolution.auth.api_key.clone());
        request.headers = headers;
        request.env = env;
        Ok(PreparedRequest {
            provider,
            model: request_model,
            options: provider_options,
        })
    }

    /// Ask a virtual model's router for the model and thinking level of one request. The router must
    /// return a physical catalog model whose provider has credentials; the thinking level is clamped
    /// to that model. Throws when routing fails.
    ///
    /// `previous` reports the latest successful response in `messages`. A retry passes the failed
    /// response as `options.failed`; `messages` no longer contains it. `options.state` is the router
    /// state stored by the caller, which also stores the returned state.
    pub async fn resolve_model(
        &self,
        model: &Model,
        messages: &[Message],
        options: ResolveModelOptions,
    ) -> Result<ModelRoute, AuthError> {
        let name = format!("Virtual model {}/{}", model.provider, model.id);
        let route_fn = self
            .inner
            .state
            .lock()
            .virtual_models
            .get(&model.provider)
            .and_then(|models| models.get(&model.id))
            .map(|entry| entry.route.clone());
        let Some(route_fn) = route_fn else {
            return Err(runtime_error(format!("{name} is not registered.")));
        };
        let ResolveModelOptions {
            reason,
            thinking_level,
            signal,
            failed,
            state,
        } = options;
        let latest = find_latest_response(messages);
        let previous = latest.and_then(|latest| {
            self.get_physical_model(&latest.provider, &latest.model)
                .map(|model| PreviousRoute {
                    model,
                    thinking_level: latest.thinking_level,
                })
        });
        // A failed routing attempt names the virtual model; there is no physical request to report.
        let failed = failed.and_then(|failed| {
            self.get_physical_model(&failed.provider, &failed.model)
                .map(|model| FailedRoute {
                    model,
                    thinking_level: failed.thinking_level,
                    message: failed,
                })
        });
        let route = route_fn(ModelRouteRequest {
            model: model.clone(),
            thinking_level,
            reason,
            previous,
            failed,
            state,
            messages: messages.to_vec(),
            signal,
        })
        .await?;
        let target = self.get_physical_model(&route.model.provider, &route.model.id);
        let routed = format!(
            "{name} routed to {}/{}",
            route.model.provider, route.model.id
        );
        let Some(target) = target else {
            return Err(runtime_error(format!(
                "{routed}, which is not a physical model."
            )));
        };
        if !self.has_configured_auth(&target.provider) {
            return Err(runtime_error(format!(
                "{routed}, which has no credentials."
            )));
        }
        let thinking_level = clamp_thinking_level(&target, route.thinking_level);
        Ok(ModelRoute {
            model: target,
            thinking_level,
            state: route.state,
        })
    }

    /// A catalog chat model that is not virtual.
    pub fn get_physical_model(&self, provider_id: &str, model_id: &str) -> Option<Model> {
        self.inner
            .models
            .get_model(provider_id, model_id)
            .filter(|model| !is_virtual_model(model))
    }

    fn refresh_in_background(&self) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let runtime = self.clone();
            handle.spawn(async move {
                runtime
                    .refresh(ModelsRefreshOptions {
                        allow_network: Some(false),
                        ..ModelsRefreshOptions::default()
                    })
                    .await;
            });
        }
    }

    pub fn register_native_provider(&self, provider: Provider) -> Result<(), ModelRuntimeError> {
        if pi_durable_rs_js::trim(&provider.id).is_empty() {
            return Err(ModelRuntimeError(
                "Provider id must not be empty.".to_owned(),
            ));
        }
        let provider_id = provider.id.clone();
        let auth_type = if provider.auth.oauth.is_some() && provider.auth.api_key.is_none() {
            AuthType::OAuth
        } else {
            AuthType::ApiKey
        };
        {
            let mut state = self.inner.state.lock();
            state.extension_providers.shift_remove(&provider_id);
            state
                .native_extension_providers
                .insert(provider_id.clone(), Arc::new(provider));
        }
        self.recompose_provider(&provider_id);
        self.update_model_snapshot();
        let configured = {
            let state = self.inner.state.lock();
            configured_request_auth_status(
                state.config.get_provider(&provider_id).map(Arc::as_ref),
                None,
            )
        };
        self.mark_provisionally_configured(&provider_id, configured.as_ref(), auth_type);
        self.refresh_in_background();
        Ok(())
    }

    /// Mark a newly registered provider as configured when it has a stored credential or a configured
    /// API key. Availability checks run asynchronously, and callers such as initial model selection
    /// read the snapshot before they finish. The next availability pass replaces this entry.
    fn mark_provisionally_configured(
        &self,
        provider_id: &str,
        configured_status: Option<&AuthStatus>,
        r#type: AuthType,
    ) {
        let mut state = self.inner.state.lock();
        if !state.snapshot.stored_providers.contains(provider_id)
            && !configured_status.is_some_and(|status| status.configured)
        {
            return;
        }
        let snapshot = &mut state.snapshot;
        snapshot.configured_providers.insert(provider_id.to_owned());
        // Never clobber a real check result.
        if snapshot
            .auth
            .get(provider_id)
            .and_then(Option::as_ref)
            .is_none()
        {
            snapshot.auth.insert(
                provider_id.to_owned(),
                Some(AuthCheck {
                    type_: r#type,
                    source: Some("configured provider".to_owned()),
                }),
            );
        }
        snapshot.available = snapshot
            .all
            .iter()
            .filter(|model| snapshot.configured_providers.contains(&model.provider))
            .cloned()
            .collect();
    }

    pub fn register_provider(
        &self,
        provider_id: &str,
        config: ProviderConfigInput,
    ) -> Result<(), ModelRuntimeError> {
        let effective = {
            let state = self.inner.state.lock();
            // Validate the incoming registration on its own, like the legacy registry:
            // a broken re-registration must throw without touching the stored config.
            validate_extension_provider(
                provider_id,
                state.builtins.get(provider_id).map(Arc::as_ref),
                state.config.get_provider(provider_id).map(Arc::as_ref),
                &config,
            )?;
            // Re-registration merges defined values over the previous registration and
            // preserves undefined ones, matching the legacy ModelRegistry contract.
            let previous = state
                .extension_providers
                .get(provider_id)
                .map(|previous| (**previous).clone())
                .unwrap_or_default();
            merge_provider_config(previous, config)
        };
        let auth_type = if effective.oauth.is_some() && effective.api_key.is_none() {
            AuthType::OAuth
        } else {
            AuthType::ApiKey
        };
        let effective = Arc::new(effective);
        {
            let mut state = self.inner.state.lock();
            state.native_extension_providers.shift_remove(provider_id);
            state
                .extension_providers
                .insert(provider_id.to_owned(), effective.clone());
        }
        self.recompose_provider(provider_id);
        self.update_model_snapshot();
        let configured = {
            let state = self.inner.state.lock();
            configured_request_auth_status(
                state.config.get_provider(provider_id).map(Arc::as_ref),
                Some(&effective),
            )
        };
        self.mark_provisionally_configured(provider_id, configured.as_ref(), auth_type);
        self.refresh_in_background();
        Ok(())
    }

    pub fn unregister_provider(&self, provider_id: &str) {
        {
            let mut state = self.inner.state.lock();
            state.extension_providers.shift_remove(provider_id);
            state.native_extension_providers.shift_remove(provider_id);
        }
        self.recompose_provider(provider_id);
        self.update_model_snapshot();
        self.refresh_in_background();
    }

    /// Register a virtual model under `definition.provider`, which may also list physical models or
    /// several virtual models. Re-registering the same provider and id replaces the virtual model.
    /// Throws when the id belongs to a physical model of that provider.
    pub fn register_virtual_model(
        &self,
        definition: VirtualModelDefinition,
    ) -> Result<(), ModelRuntimeError> {
        let provider_id = definition.provider.clone();
        let id = definition.id.clone();
        if pi_durable_rs_js::trim(&provider_id).is_empty() || pi_durable_rs_js::trim(&id).is_empty()
        {
            return Err(ModelRuntimeError(
                "Virtual model provider and id must not be empty.".to_owned(),
            ));
        }
        if let Some(existing) = self.inner.models.get_model(&provider_id, &id)
            && !is_virtual_model(&existing)
        {
            return Err(ModelRuntimeError(format!(
                "Virtual model {provider_id}/{id} conflicts with a physical model."
            )));
        }
        {
            let mut state = self.inner.state.lock();
            state
                .virtual_models
                .entry(provider_id.clone())
                .or_default()
                .insert(
                    id,
                    RegisteredVirtualModel {
                        model: create_virtual_model(&definition),
                        route: definition.route.clone(),
                    },
                );
        }
        if self.recompose_provider(&provider_id).is_none() {
            let mut state = self.inner.state.lock();
            if !state.snapshot.configured_providers.contains(&provider_id) {
                // A provider of only virtual models needs no credentials. Mark it configured now: session
                // restore checks auth before the refresh below lands.
                state.snapshot.auth.insert(
                    provider_id.clone(),
                    Some(AuthCheck {
                        type_: AuthType::ApiKey,
                        source: Some("virtual".to_owned()),
                    }),
                );
                state
                    .snapshot
                    .configured_providers
                    .insert(provider_id.clone());
            }
        }
        self.update_model_snapshot();
        self.refresh_in_background();
        Ok(())
    }

    pub fn unregister_virtual_model(&self, provider_id: &str, id: &str) {
        {
            let mut state = self.inner.state.lock();
            let Some(models) = state.virtual_models.get_mut(provider_id) else {
                return;
            };
            if models.shift_remove(id).is_none() {
                return;
            }
            if models.is_empty() {
                state.virtual_models.shift_remove(provider_id);
            }
        }
        self.recompose_provider(provider_id);
        self.update_model_snapshot();
        self.refresh_in_background();
    }
}

/// `{ ...previous }` with every defined value of `config` written over it.
fn merge_provider_config(
    previous: ProviderConfigInput,
    config: ProviderConfigInput,
) -> ProviderConfigInput {
    ProviderConfigInput {
        name: config.name.or(previous.name),
        base_url: config.base_url.or(previous.base_url),
        api_key: config.api_key.or(previous.api_key),
        api: config.api.or(previous.api),
        stream_simple: config.stream_simple.or(previous.stream_simple),
        images: config.images.or(previous.images),
        classifiers: config.classifiers.or(previous.classifiers),
        headers: config.headers.or(previous.headers),
        auth_header: config.auth_header.or(previous.auth_header),
        oauth: config.oauth.or(previous.oauth),
        models: config.models.or(previous.models),
        refresh_models: config.refresh_models.or(previous.refresh_models),
        get_default_model_id: config
            .get_default_model_id
            .or(previous.get_default_model_id),
    }
}

fn model_thinking_level(level: ThinkingLevel) -> ModelThinkingLevel {
    match level {
        ThinkingLevel::Minimal => ModelThinkingLevel::Minimal,
        ThinkingLevel::Low => ModelThinkingLevel::Low,
        ThinkingLevel::Medium => ModelThinkingLevel::Medium,
        ThinkingLevel::High => ModelThinkingLevel::High,
        ThinkingLevel::Xhigh => ModelThinkingLevel::Xhigh,
        ThinkingLevel::Max => ModelThinkingLevel::Max,
    }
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

#[async_trait]
impl Models for ModelRuntime {
    fn get_providers(&self) -> Vec<Arc<Provider>> {
        self.inner.models.get_providers()
    }

    fn get_provider(&self, id: &str) -> Option<Arc<Provider>> {
        self.inner.models.get_provider(id)
    }

    fn get_models(&self, provider: Option<&str>) -> Vec<Model> {
        self.inner.models.get_models(provider)
    }

    fn get_model(&self, provider: &str, id: &str) -> Option<Model> {
        self.inner.models.get_model(provider, id)
    }

    fn get_models_of_type(&self, r#type: ModelType, provider: Option<&str>) -> Vec<AnyModel> {
        self.inner.models.get_models_of_type(r#type, provider)
    }

    fn get_model_of_type(&self, r#type: ModelType, provider: &str, id: &str) -> Option<AnyModel> {
        self.inner.models.get_model_of_type(r#type, provider, id)
    }

    fn get_all_models(&self, provider: Option<&str>) -> Vec<AnyModel> {
        self.inner.models.get_all_models(provider)
    }

    async fn refresh(&self, options: ModelsRefreshOptions) -> ModelsRefreshResult {
        // A catalog refresh resolves (and so refreshes) expired OAuth credentials; it stops with the runtime.
        let signal = self.with_lifetime(options.signal.as_ref());
        if self.inner.lifetime.signal().aborted() {
            return ModelsRefreshResult {
                aborted: true,
                errors: Default::default(),
            };
        }
        let config = ModelConfig::load(self.inner.models_path.as_deref()).await;
        self.inner.state.lock().config = Arc::new(config);
        self.configure_radius_providers();
        let providers: Option<IndexSet<String>> = options
            .providers
            .as_ref()
            .map(|providers| providers.iter().cloned().collect());
        match &providers {
            Some(providers) => {
                for provider_id in providers {
                    self.recompose_provider(provider_id);
                }
            }
            None => self.rebuild_providers(),
        }
        let refresh_options = ModelsRefreshOptions {
            signal: Some(signal.clone()),
            allow_network: Some(
                options
                    .allow_network
                    .unwrap_or(self.inner.model_network_enabled),
            ),
            ..options.clone()
        };
        let result = self.inner.models.refresh(refresh_options).await;
        let mut errors = result.errors;
        match &providers {
            Some(providers) => {
                let all = self.inner.models.get_models(None);
                {
                    let mut state = self.inner.state.lock();
                    state.snapshot.available =
                        Self::filtered_catalog(&all, &state.snapshot.available);
                    state.snapshot.all = all;
                }
                let signal = &signal;
                let refreshed =
                    futures::future::join_all(providers.iter().map(|provider_id| async move {
                        let result = self
                            .refresh_provider_availability(provider_id, signal.clone())
                            .await;
                        (provider_id.clone(), result)
                    }))
                    .await;
                for (provider_id, result) in refreshed {
                    if let Err(error) = result
                        && !signal.aborted()
                    {
                        errors.insert(provider_id, error);
                    }
                }
            }
            None => {
                self.update_model_snapshot();
                // Availability errors are recorded by the latest pass; refreshed models remain usable.
                let _ = self.queue_availability_refresh(Some(signal.clone())).await;
            }
        }
        ModelsRefreshResult {
            aborted: result.aborted || signal.aborted(),
            errors,
        }
    }

    async fn check_auth(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<AuthCheck>, AuthError> {
        self.inner.models.check_auth(provider_id, options).await
    }

    async fn get_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<Model>, AuthError> {
        if let Some(provider_id) = provider_id.filter(|provider_id| !provider_id.is_empty()) {
            let error_seq = {
                let mut state = self.inner.state.lock();
                state.availability_error_seq += 1;
                state.availability_error_seq
            };
            let aborted = || options.signal.as_ref().is_some_and(AbortSignal::aborted);
            let result = self
                .inner
                .models
                .get_available(Some(provider_id), options.clone())
                .await;
            let mut state = self.inner.state.lock();
            match &result {
                Ok(_) => {
                    if error_seq == state.availability_error_seq {
                        state.availability_error = None;
                    }
                }
                Err(error) => {
                    if error_seq == state.availability_error_seq && !aborted() {
                        state.availability_error = Some(error_message(error));
                    }
                }
            }
            return result;
        }
        self.queue_availability_refresh(options.signal).await?;
        Ok(self.inner.state.lock().snapshot.available.clone())
    }

    async fn get_available_of_type(
        &self,
        r#type: ModelType,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        self.inner
            .models
            .get_available_of_type(r#type, provider_id, options)
            .await
    }

    async fn get_all_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        self.inner
            .models
            .get_all_available(provider_id, options)
            .await
    }

    async fn get_auth(
        &self,
        target: AuthTarget<'_>,
        overrides: Option<AuthResolutionOverrides>,
    ) -> Result<Option<AuthResult>, AuthError> {
        self.get_auth_for(target, overrides.unwrap_or_default())
            .await
    }

    async fn login(
        &self,
        provider_id: &str,
        r#type: AuthType,
        interaction: AuthInteraction,
        options: Option<LoginOptions>,
    ) -> Result<Credential, AuthError> {
        let signal = operation_signal(interaction.signal.as_ref());
        let runtime = self.clone();
        let provider = provider_id.to_owned();
        let task_signal = signal.clone();
        self.enqueue_credential_operation(provider_id, signal, async move {
            let credential = runtime
                .inner
                .models
                .login(
                    &provider,
                    r#type,
                    AuthInteraction {
                        signal: Some(task_signal.clone()),
                        ..interaction
                    },
                    options,
                )
                .await?;
            runtime
                .synchronize_credential_state(
                    &provider,
                    CredentialSynchronizationOperation::Login,
                    Some(credential.clone()),
                    &task_signal,
                )
                .await?;
            Ok(credential)
        })
        .await
    }

    async fn logout(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError> {
        let signal = operation_signal(options.signal.as_ref());
        let runtime = self.clone();
        let provider = provider_id.to_owned();
        let task_signal = signal.clone();
        self.enqueue_credential_operation(provider_id, signal, async move {
            runtime
                .inner
                .models
                .logout(
                    &provider,
                    AuthOperationOptions {
                        signal: Some(task_signal.clone()),
                    },
                )
                .await?;
            runtime
                .synchronize_credential_state(
                    &provider,
                    CredentialSynchronizationOperation::Logout,
                    None,
                    &task_signal,
                )
                .await
        })
        .await
    }

    fn stream(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessageEventStream {
        let transcript = normalize_context(context);
        let signal = options_signal(options.as_ref());
        let runtime = self.clone();
        let requested = model.clone();
        lazy_stream(
            model,
            async move {
                // A `Model` is a chat model, so `assertChatModel` has nothing to check.
                let prepared = runtime
                    .prepare_request(&requested, options, AnyModel::Chat(requested.clone()))
                    .await?;
                Ok(LazySource::from((prepared.provider.stream)(
                    &prepared.model,
                    &transcript,
                    Some(prepared.options),
                )))
            },
            None,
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
        let signal = options_signal(options.as_ref());
        let runtime = self.clone();
        let requested = model.clone();
        if is_virtual_model(model) {
            // Requests outside the agent loop are routed here. Callers sized them before routing, so
            // cap the output budget to the routed model.
            let context = context.clone();
            let route_signal = signal.clone();
            return lazy_stream(
                model,
                async move {
                    let reasoning = options.as_ref().and_then(|options| options.base.reasoning);
                    let route = runtime
                        .resolve_model(
                            &requested,
                            &transcript.messages,
                            ResolveModelOptions {
                                reason: ModelRouteReason::Direct,
                                thinking_level: reasoning
                                    .map(model_thinking_level)
                                    .unwrap_or(ModelThinkingLevel::Off),
                                signal: route_signal,
                                failed: None,
                                state: None,
                            },
                        )
                        .await?;
                    let limit = route.model.max_tokens;
                    let mut options = options.unwrap_or_default();
                    let requested_max_tokens = options.base.base.max_tokens;
                    let max_tokens = match requested_max_tokens {
                        Some(max_tokens)
                            if max_tokens != 0.0 && !max_tokens.is_nan() && limit > 0.0 =>
                        {
                            Some(max_tokens.min(limit))
                        }
                        other => other,
                    };
                    options.base.base.max_tokens = max_tokens;
                    options.base.reasoning = request_thinking_level(route.thinking_level);
                    // Caller credentials were resolved for the virtual model's provider. Another provider
                    // resolves its own, so they are not sent to the wrong vendor.
                    if route.model.provider != requested.provider {
                        let request = &mut options.base.base.base;
                        request.api_key = None;
                        request.headers = None;
                        request.env = None;
                    }
                    Ok(LazySource::from(runtime.stream_simple(
                        &route.model,
                        &context,
                        Some(options),
                    )))
                },
                None,
                signal,
            );
        }
        lazy_stream(
            model,
            async move {
                let prepared = runtime
                    .prepare_request(&requested, options, AnyModel::Chat(requested.clone()))
                    .await?;
                Ok(LazySource::from((prepared.provider.stream_simple)(
                    &prepared.model,
                    &transcript,
                    Some(prepared.options),
                )))
            },
            None,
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
        let signal = options_signal(options.as_ref());
        let runtime = self.clone();
        let requested = model.clone();
        let handle = handle.clone();
        lazy_stream(
            model,
            async move {
                let prepared = runtime
                    .prepare_request(&requested, options, AnyModel::Chat(requested.clone()))
                    .await?;
                let Some(fetch_deferred) = prepared.provider.fetch_deferred.clone() else {
                    return Err(Box::new(ModelsError::new(
                        ModelsErrorCode::Provider,
                        format!(
                            "Provider {} does not support deferred responses",
                            requested.provider
                        ),
                        None,
                    )) as AuthError);
                };
                Ok(LazySource::from(fetch_deferred(
                    &prepared.model,
                    &handle,
                    Some(prepared.options),
                )))
            },
            None,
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
        let prepared = self
            .prepare_request(model, options, AnyModel::Chat(model.clone()))
            .await?;
        let Some(cancel_deferred) = prepared.provider.cancel_deferred.clone() else {
            return Err(Box::new(ModelsError::new(
                ModelsErrorCode::Provider,
                format!(
                    "Provider {} does not support deferred responses",
                    model.provider
                ),
                None,
            )));
        };
        cancel_deferred(&prepared.model, handle, Some(prepared.options)).await
    }

    async fn generate_images(
        &self,
        model: &ImageModel,
        context: &ImagesContext,
        options: Option<ModelsImagesOptions>,
    ) -> AssistantImages {
        let signal = options_signal(options.as_ref());
        let result: Result<AssistantImages, AuthError> = async {
            let prepared = self
                .prepare_request(model, options, AnyModel::Image(model.clone()))
                .await?;
            let Some(generate_images) = prepared.provider.generate_images.clone() else {
                return Err(Box::new(ModelsError::new(
                    ModelsErrorCode::Provider,
                    format!(
                        "Provider {} does not support image generation",
                        model.provider
                    ),
                    None,
                )) as AuthError);
            };
            generate_images(&prepared.model, context, Some(prepared.options)).await
        }
        .await;
        match result {
            Ok(images) => images,
            Err(error) => image_error_result(
                model,
                &*error,
                signal.is_some_and(|signal| signal.aborted()),
            ),
        }
    }

    async fn classify(
        &self,
        model: &ClassifierModel,
        context: &ClassifierContext,
        options: Option<ModelsClassifierOptions>,
    ) -> ClassifierResult {
        let signal = options_signal(options.as_ref());
        let result: Result<ClassifierResult, AuthError> = async {
            assert_classifier_input_supported(model, context)?;
            let prepared = self
                .prepare_request(model, options, AnyModel::Classifier(model.clone()))
                .await?;
            let Some(classify) = prepared.provider.classify.clone() else {
                return Err(Box::new(ModelsError::new(
                    ModelsErrorCode::Provider,
                    format!(
                        "Provider {} does not support classification",
                        model.provider
                    ),
                    None,
                )) as AuthError);
            };
            classify(&prepared.model, context, Some(prepared.options)).await
        }
        .await;
        match result {
            Ok(result) => result,
            Err(error) => classifier_error_result(
                model,
                &*error,
                signal.is_some_and(|signal| signal.aborted()),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_durable_rs_ai::auth::types::{ApiKeyAuth, ProviderAuth};
    use pi_durable_rs_ai::types::StopReason;

    fn chat(provider: &str, id: &str) -> Model {
        Model {
            id: id.into(),
            name: id.into(),
            api: "test-api".into(),
            provider: provider.into(),
            base_url: "http://127.0.0.1:1".into(),
            input: vec![pi_durable_rs_ai::types::ModelInputModality::Text],
            context_window: 1000.0,
            max_tokens: 100.0,
            ..Model::default()
        }
    }

    fn keyless_provider(id: &str, models: Vec<Model>) -> Provider {
        Provider {
            id: id.into(),
            name: id.into(),
            auth: ProviderAuth {
                api_key: Some(ApiKeyAuth {
                    name: "Local".into(),
                    login: None,
                    check: None,
                    resolve: Arc::new(|_| {
                        async {
                            Ok(Some(AuthResult {
                                source: Some("local".into()),
                                ..AuthResult::default()
                            }))
                        }
                        .boxed()
                    }),
                }),
                oauth: None,
            },
            get_models: Arc::new(move || Ok(models.clone())),
            ..Provider::default()
        }
    }

    async fn runtime() -> ModelRuntime {
        ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(Arc::new(AuthStorage::in_memory(None))),
            models_path: Some(None),
            refresh_on_create: Some(false),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap()
    }

    #[test]
    fn merge_headers_replaces_names_case_insensitively() {
        let base: ProviderHeaders = [("X-Key".to_owned(), Some("a".to_owned()))]
            .into_iter()
            .collect();
        let override_: ProviderHeaders = [("x-key".to_owned(), Some("b".to_owned()))]
            .into_iter()
            .collect();
        let merged = merge_headers(Some(&base), Some(&override_)).unwrap();
        assert_eq!(merged.len(), 1);
        assert_eq!(merged["x-key"].as_deref(), Some("b"));
        assert_eq!(merge_headers(None, None), None);
    }

    #[test]
    fn synchronization_error_message() {
        let error = CredentialSynchronizationError {
            provider_id: "p".into(),
            operation: CredentialSynchronizationOperation::SetRuntimeApiKey,
            credential: None,
            cause: runtime_error("boom"),
        };
        assert_eq!(
            error.to_string(),
            "Credential setRuntimeApiKey committed for p, but local synchronization failed"
        );
    }

    #[tokio::test]
    async fn registers_providers_and_reports_their_auth() {
        let runtime = runtime().await;
        assert_eq!(
            runtime.register_native_provider(keyless_provider(" ", vec![])),
            Err(ModelRuntimeError("Provider id must not be empty.".into()))
        );
        runtime
            .register_native_provider(keyless_provider("local", vec![chat("local", "m")]))
            .unwrap();
        assert_eq!(runtime.get_registered_provider_ids(), ["local"]);
        assert_eq!(runtime.get_models(Some("local")), vec![chat("local", "m")]);
        let available = runtime
            .get_available(None, AuthOperationOptions::default())
            .await
            .unwrap();
        assert_eq!(available, vec![chat("local", "m")]);
        assert!(runtime.has_configured_auth("local"));
        assert_eq!(
            runtime.get_provider_auth_status("local"),
            AuthStatus {
                configured: true,
                source: Some(AuthStatusSource::Environment),
                label: Some("local".into()),
            }
        );
        runtime.unregister_provider("local");
        assert!(runtime.get_models(Some("local")).is_empty());
    }

    #[tokio::test]
    async fn routes_virtual_models_to_physical_models() {
        let runtime = runtime().await;
        runtime
            .register_native_provider(keyless_provider("local", vec![chat("local", "m")]))
            .unwrap();
        runtime.refresh(ModelsRefreshOptions::default()).await;
        let definition = |target: &'static str| VirtualModelDefinition {
            provider: "router".into(),
            id: "auto".into(),
            name: "Auto".into(),
            thinking_levels: None,
            context_window: None,
            max_tokens: None,
            input: None,
            route: Arc::new(move |request: ModelRouteRequest| {
                let target = chat("local", target);
                async move {
                    assert_eq!(request.reason, ModelRouteReason::Direct);
                    Ok(ModelRoute {
                        model: target,
                        thinking_level: ModelThinkingLevel::High,
                        state: None,
                    })
                }
                .boxed()
            }),
        };
        let error = runtime
            .register_virtual_model(VirtualModelDefinition {
                provider: "local".into(),
                id: "m".into(),
                ..definition("m")
            })
            .unwrap_err();
        assert_eq!(
            error.0,
            "Virtual model local/m conflicts with a physical model."
        );

        runtime.register_virtual_model(definition("m")).unwrap();
        assert!(runtime.has_configured_auth("router"));
        let virtual_model = runtime.get_model("router", "auto").unwrap();
        let options = ResolveModelOptions {
            reason: ModelRouteReason::Direct,
            thinking_level: ModelThinkingLevel::Off,
            signal: None,
            failed: None,
            state: None,
        };
        let route = runtime
            .resolve_model(&virtual_model, &[], options.clone())
            .await
            .unwrap();
        assert_eq!(route.model, chat("local", "m"));
        // A model without reasoning clamps every level to off.
        assert_eq!(route.thinking_level, ModelThinkingLevel::Off);

        runtime
            .register_virtual_model(definition("missing"))
            .unwrap();
        let error = runtime
            .resolve_model(&virtual_model, &[], options.clone())
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Virtual model router/auto routed to local/missing, which is not a physical model."
        );

        runtime.unregister_virtual_model("router", "auto");
        let error = runtime
            .resolve_model(&virtual_model, &[], options)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Virtual model router/auto is not registered."
        );
    }

    #[tokio::test]
    async fn requests_to_unknown_providers_fail_in_the_stream() {
        let runtime = runtime().await;
        let message = runtime
            .complete_simple(&chat("nowhere", "m"), &Context::default(), None)
            .await;
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some("Unknown provider: nowhere")
        );
    }

    #[tokio::test]
    async fn runtime_api_keys_synchronize_and_report_status() {
        let runtime = runtime().await;
        runtime
            .set_runtime_api_key("anthropic", "sk-test", AuthOperationOptions::default())
            .await
            .unwrap();
        assert_eq!(
            runtime.get_provider_auth_status("anthropic").source,
            Some(AuthStatusSource::Runtime)
        );
        assert!(runtime.has_configured_auth("anthropic"));
        runtime
            .remove_runtime_api_key("anthropic", AuthOperationOptions::default())
            .await
            .unwrap();
        assert_ne!(
            runtime.get_provider_auth_status("anthropic").source,
            Some(AuthStatusSource::Runtime)
        );
    }
}
