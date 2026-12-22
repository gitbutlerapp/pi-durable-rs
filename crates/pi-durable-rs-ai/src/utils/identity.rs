//! - The detailed `User-Agent` describes the Rust process: `pi/<version> (<platform>; rust; <arch>)`, with Node's
//!   names for the platform (`darwin`, `linux`, `win32`) and architecture (`arm64`, `x64`).
//! - `ClientIdentityTarget` borrows the provider and base URL of a model.

use serde::{Deserialize, Serialize};

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use indexmap::IndexMap;

use crate::auth::resolve::AuthResolutionOverrides;
use crate::auth::types::{
    AuthCheck, AuthError, AuthInteraction, AuthOperationOptions, AuthResult, AuthType, Credential,
    LoginOptions,
};
use crate::models::{
    AuthTarget, Models, ModelsApiStreamOptions, ModelsClassifierOptions,
    ModelsDeferredCancelOptions, ModelsDeferredFetchOptions, ModelsImagesOptions,
    ModelsRefreshOptions, ModelsRefreshResult, ModelsSimpleStreamOptions, MutableModels, Provider,
};
use crate::types::{
    AnyModel, AssistantImages, AssistantMessage, AssistantMessageEventStream, ClassifierContext,
    ClassifierModel, ClassifierResult, Context, DeferredHandle, ImageModel, ImagesContext, Model,
    ModelType, ProviderRequestOptions, deserialize_some,
};
use crate::utils::version::PI_AI_VERSION;

/// The `User-Agent` sent to providers:
/// - `Detailed`: `pi/<version> (<platform>; rust; <arch>)`.
/// - `Short`: `pi`.
/// - `Custom`: the given value.
///
/// First-party requests (pi.dev and its subdomains, such as Radius) add `ClientIdentity::client` to the detailed and
/// short forms.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UserAgentMode {
    Short,
    Detailed,
    Custom(String),
}

/// Who requests are attributed to. `getAttributionHeaders()` maps the fields to each provider's headers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientAttribution {
    /// App name: OpenRouter app title, NVIDIA invoke origin (first letter upper-cased), OpenCode client.
    pub name: String,
    /// App URL: OpenRouter `HTTP-Referer`, the app's identity in OpenRouter's rankings, grouped by origin.
    pub url: String,
    /// App categories, e.g. `["cli-agent"]`: OpenRouter `X-OpenRouter-Categories`, comma-separated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub categories: Option<Vec<String>>,
}

/// How pi-ai identifies the calling app to providers. Every field is optional; absent fields use pi-ai's defaults:
/// a detailed `User-Agent` with pi-ai's version and no attribution headers. Plain JSON, so it can be persisted.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientIdentity {
    /// Default: `"detailed"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<UserAgentMode>,
    /// Provider attribution headers. Absent or `null`: none; `null` also turns off attribution set by a merged
    /// identity. `Some(None)` is `null`.
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub attribution: Option<Option<ClientAttribution>>,
    /// Version in the detailed `User-Agent`. Default: the pi-ai version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Trailing product token of `Detailed` and `Short` `User-Agent` values in first-party requests (pi.dev and its
    /// subdomains, such as Radius) and of [`format_user_agent`]: one token without spaces, optionally with a version
    /// (`my-app`, `my-app/1.2`). Second- and third-party requests never carry it. An empty string appends none.
    /// Default: `"pi-ai"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
}

/// pi's attribution, used by pi-agent-core, pi-durable, and the coding agent.
pub static PI_ATTRIBUTION: LazyLock<ClientAttribution> = LazyLock::new(|| ClientAttribution {
    name: "pi".to_owned(),
    url: "https://pi.dev".to_owned(),
    categories: Some(vec!["cli-agent".to_owned()]),
});

/// The provider and endpoint a request goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientIdentityTarget<'a> {
    pub provider: &'a str,
    pub base_url: &'a str,
}

const NVIDIA_NIM_HOST: &str = "integrate.api.nvidia.com";
const OPENCODE_HOST: &str = "opencode.ai";

/// Merge identities field by field; later sources win and undefined fields are skipped.
pub fn merge_client_identity(sources: &[Option<&ClientIdentity>]) -> Option<ClientIdentity> {
    let mut merged: Option<ClientIdentity> = None;
    for source in sources.iter().flatten() {
        let mut next = merged.unwrap_or_default();
        if source.user_agent.is_some() {
            next.user_agent = source.user_agent.clone();
        }
        if source.attribution.is_some() {
            next.attribution = source.attribution.clone();
        }
        if source.version.is_some() {
            next.version = source.version.clone();
        }
        if source.client.is_some() {
            next.client = source.client.clone();
        }
        merged = Some(next);
    }
    merged
}

const DEFAULT_CLIENT: &str = "pi-ai";

/// The version in the detailed `User-Agent`.
pub fn get_client_version(identity: Option<&ClientIdentity>) -> String {
    identity
        .and_then(|identity| identity.version.clone())
        .unwrap_or_else(|| PI_AI_VERSION.to_owned())
}

fn client_token(identity: Option<&ClientIdentity>) -> &str {
    identity
        .and_then(|identity| identity.client.as_deref())
        .unwrap_or(DEFAULT_CLIENT)
}

fn runtime_description() -> Option<String> {
    Some("rust".to_owned())
}

/// `process.platform`.
fn platform() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    }
}

/// `process.arch`.
fn arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        "x86" => "ia32",
        other => other,
    }
}

/// The `User-Agent` value of an identity, with its client token, for an app's own requests to pi.dev.
pub fn format_user_agent(identity: Option<&ClientIdentity>) -> String {
    format_user_agent_with_client(identity, client_token(identity))
}

fn format_user_agent_with_client(identity: Option<&ClientIdentity>, client: &str) -> String {
    let mode = identity
        .and_then(|identity| identity.user_agent.clone())
        .unwrap_or(UserAgentMode::Detailed);
    let suffix = if client.is_empty() {
        String::new()
    } else {
        format!(" {client}")
    };
    match mode {
        UserAgentMode::Custom(custom) => custom,
        UserAgentMode::Short => format!("pi{suffix}"),
        UserAgentMode::Detailed => {
            let product = format!("pi/{}", get_client_version(identity));
            let base = match runtime_description() {
                Some(runtime) => format!("{product} ({}; {runtime}; {})", platform(), arch()),
                None => format!("{product} (browser)"),
            };
            format!("{base}{suffix}")
        }
    }
}

fn matches_host(base_url: &str, expected_host: &str) -> bool {
    url::Url::parse(base_url)
        .ok()
        .and_then(|url| url.host_str().map(|host| host == expected_host))
        .unwrap_or(false)
}

/// Whether a request goes to pi's own services: pi.dev and its subdomains, such as Radius.
fn is_first_party(target: &ClientIdentityTarget<'_>) -> bool {
    url::Url::parse(target.base_url).is_ok_and(|url| {
        url.host_str()
            .is_some_and(|host| host == "pi.dev" || host.ends_with(".pi.dev"))
    })
}

fn is_open_router(target: &ClientIdentityTarget<'_>) -> bool {
    target.provider == "openrouter" || target.base_url.contains("openrouter.ai")
}

fn is_nvidia_nim(target: &ClientIdentityTarget<'_>) -> bool {
    target.provider == "nvidia" || matches_host(target.base_url, NVIDIA_NIM_HOST)
}

fn is_open_code(target: &ClientIdentityTarget<'_>) -> bool {
    target.provider == "opencode"
        || target.provider == "opencode-go"
        || matches_host(target.base_url, OPENCODE_HOST)
}

/// `name.charAt(0).toUpperCase() + name.slice(1)`.
fn capitalize(name: &str) -> String {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// Provider attribution headers of an identity for a request target. Empty when attribution is off.
pub fn get_attribution_headers(
    target: &ClientIdentityTarget<'_>,
    identity: Option<&ClientIdentity>,
) -> IndexMap<String, String> {
    let Some(attribution) = identity
        .and_then(|identity| identity.attribution.as_ref())
        .and_then(Option::as_ref)
    else {
        return IndexMap::new();
    };
    let ClientAttribution {
        name,
        url,
        categories,
    } = attribution;
    if is_open_router(target) {
        let mut headers = IndexMap::from([
            ("HTTP-Referer".to_owned(), url.clone()),
            ("X-OpenRouter-Title".to_owned(), name.clone()),
        ]);
        if let Some(categories) = categories
            && !categories.is_empty()
        {
            headers.insert("X-OpenRouter-Categories".to_owned(), categories.join(","));
        }
        return headers;
    }
    // NVIDIA expects a capitalized origin, such as `Pi`.
    if is_nvidia_nim(target) {
        return IndexMap::from([("X-BILLING-INVOKE-ORIGIN".to_owned(), capitalize(name))]);
    }
    if is_open_code(target) {
        return IndexMap::from([("x-opencode-client".to_owned(), name.clone())]);
    }
    IndexMap::new()
}

/// OpenCode's per-conversation routing header for requests to OpenCode, including custom providers pointing at it.
/// Undefined without a session or for other targets.
pub fn get_open_code_session_headers(
    target: &ClientIdentityTarget<'_>,
    session_id: Option<&str>,
) -> Option<IndexMap<String, String>> {
    match session_id {
        Some(session_id) if !session_id.is_empty() && is_open_code(target) => Some(IndexMap::from(
            [("x-opencode-session".to_owned(), session_id.to_owned())],
        )),
        _ => None,
    }
}

/// Default headers an identity adds to a request: `User-Agent` and provider attribution. APIs apply them below model,
/// provider, and request headers, so configured headers override them and `null` request headers remove them.
pub fn get_identity_headers(
    target: &ClientIdentityTarget<'_>,
    identity: Option<&ClientIdentity>,
) -> IndexMap<String, String> {
    // Only pi's own services learn which app built on pi-ai sent a request; second and third parties get pi's version
    // and platform alone.
    let client = if is_first_party(target) {
        client_token(identity)
    } else {
        ""
    };
    let mut headers = IndexMap::from([(
        "User-Agent".to_owned(),
        format_user_agent_with_client(identity, client),
    )]);
    headers.extend(get_attribution_headers(target, identity));
    headers
}

/// `models` with `identity` as the default identity of its requests (`withClientIdentity`).
struct WithClientIdentity<M: ?Sized> {
    models: Arc<M>,
    identity: ClientIdentity,
}

impl<M: ?Sized> WithClientIdentity<M> {
    fn with_identity<TModel>(&self, options: &mut ProviderRequestOptions<TModel>) {
        options.identity =
            merge_client_identity(&[Some(&self.identity), options.identity.as_ref()]);
    }
}

macro_rules! with_identity {
    ($self:ident, $options:ident, $request:expr) => {{
        let mut $options = $options.unwrap_or_default();
        $self.with_identity($request);
        Some($options)
    }};
}

#[async_trait]
impl<M: Models + ?Sized> Models for WithClientIdentity<M> {
    fn get_providers(&self) -> Vec<Arc<Provider>> {
        self.models.get_providers()
    }

    fn get_provider(&self, id: &str) -> Option<Arc<Provider>> {
        self.models.get_provider(id)
    }

    fn get_models(&self, provider: Option<&str>) -> Vec<Model> {
        self.models.get_models(provider)
    }

    fn get_model(&self, provider: &str, id: &str) -> Option<Model> {
        self.models.get_model(provider, id)
    }

    fn get_models_of_type(&self, r#type: ModelType, provider: Option<&str>) -> Vec<AnyModel> {
        self.models.get_models_of_type(r#type, provider)
    }

    fn get_model_of_type(&self, r#type: ModelType, provider: &str, id: &str) -> Option<AnyModel> {
        self.models.get_model_of_type(r#type, provider, id)
    }

    fn get_all_models(&self, provider: Option<&str>) -> Vec<AnyModel> {
        self.models.get_all_models(provider)
    }

    async fn refresh(&self, options: ModelsRefreshOptions) -> ModelsRefreshResult {
        self.models.refresh(options).await
    }

    async fn check_auth(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<Option<AuthCheck>, AuthError> {
        self.models.check_auth(provider_id, options).await
    }

    async fn get_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<Model>, AuthError> {
        self.models.get_available(provider_id, options).await
    }

    async fn get_available_of_type(
        &self,
        r#type: ModelType,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        self.models
            .get_available_of_type(r#type, provider_id, options)
            .await
    }

    async fn get_all_available(
        &self,
        provider_id: Option<&str>,
        options: AuthOperationOptions,
    ) -> Result<Vec<AnyModel>, AuthError> {
        self.models.get_all_available(provider_id, options).await
    }

    async fn get_auth(
        &self,
        target: AuthTarget<'_>,
        overrides: Option<AuthResolutionOverrides>,
    ) -> Result<Option<AuthResult>, AuthError> {
        self.models.get_auth(target, overrides).await
    }

    async fn login(
        &self,
        provider_id: &str,
        r#type: AuthType,
        interaction: AuthInteraction,
        options: Option<LoginOptions>,
    ) -> Result<Credential, AuthError> {
        self.models
            .login(provider_id, r#type, interaction, options)
            .await
    }

    async fn logout(
        &self,
        provider_id: &str,
        options: AuthOperationOptions,
    ) -> Result<(), AuthError> {
        self.models.logout(provider_id, options).await
    }

    fn stream(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessageEventStream {
        let options = with_identity!(self, options, &mut options.base.base.base);
        self.models.stream(model, context, options)
    }

    async fn complete(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsApiStreamOptions>,
    ) -> AssistantMessage {
        let options = with_identity!(self, options, &mut options.base.base.base);
        self.models.complete(model, context, options).await
    }

    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessageEventStream {
        let options = with_identity!(self, options, &mut options.base.base.base);
        self.models.stream_simple(model, context, options)
    }

    async fn complete_simple(
        &self,
        model: &Model,
        context: &Context,
        options: Option<ModelsSimpleStreamOptions>,
    ) -> AssistantMessage {
        let options = with_identity!(self, options, &mut options.base.base.base);
        self.models.complete_simple(model, context, options).await
    }

    fn stream_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessageEventStream {
        let options = with_identity!(self, options, &mut options.base.base);
        self.models.stream_deferred(model, handle, options)
    }

    async fn fetch_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredFetchOptions>,
    ) -> AssistantMessage {
        let options = with_identity!(self, options, &mut options.base.base);
        self.models.fetch_deferred(model, handle, options).await
    }

    async fn cancel_deferred(
        &self,
        model: &Model,
        handle: &DeferredHandle,
        options: Option<ModelsDeferredCancelOptions>,
    ) -> Result<(), AuthError> {
        let options = with_identity!(self, options, &mut options.base);
        self.models.cancel_deferred(model, handle, options).await
    }

    async fn generate_images(
        &self,
        model: &ImageModel,
        context: &ImagesContext,
        options: Option<ModelsImagesOptions>,
    ) -> AssistantImages {
        let options = with_identity!(self, options, &mut options.base.base);
        self.models.generate_images(model, context, options).await
    }

    async fn classify(
        &self,
        model: &ClassifierModel,
        context: &ClassifierContext,
        options: Option<ModelsClassifierOptions>,
    ) -> ClassifierResult {
        let options = with_identity!(self, options, &mut options.base.base);
        self.models.classify(model, context, options).await
    }
}

impl<M: MutableModels + ?Sized> MutableModels for WithClientIdentity<M> {
    fn set_provider(&self, provider: Provider) {
        self.models.set_provider(provider)
    }

    fn delete_provider(&self, id: &str) {
        self.models.delete_provider(id)
    }

    fn clear_providers(&self) {
        self.models.clear_providers()
    }
}

/// `models` with `identity` as the default identity of its requests: a request's `identity` overrides it field by
/// field, and it overrides the identity `models` was created with. Everything else is delegated unchanged.
pub fn with_client_identity(models: Arc<dyn Models>, identity: ClientIdentity) -> Arc<dyn Models> {
    Arc::new(WithClientIdentity { models, identity })
}

/// `withClientIdentity` for a `MutableModels`, which stays mutable.
pub fn with_client_identity_mutable(
    models: Arc<dyn MutableModels>,
    identity: ClientIdentity,
) -> Arc<dyn MutableModels> {
    Arc::new(WithClientIdentity { models, identity })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{CreateModelsOptions, create_models};

    fn target<'a>(provider: &'a str, base_url: &'a str) -> ClientIdentityTarget<'a> {
        ClientIdentityTarget { provider, base_url }
    }

    fn with_attribution() -> ClientIdentity {
        ClientIdentity {
            attribution: Some(Some(ClientAttribution {
                name: "acme".to_owned(),
                url: "https://acme.example".to_owned(),
                categories: Some(vec!["cli-agent".to_owned(), "ide".to_owned()]),
            })),
            ..ClientIdentity::default()
        }
    }

    #[test]
    fn formats_user_agents() {
        let detailed = format!(
            "pi/{PI_AI_VERSION} ({}; rust; {}) pi-ai",
            platform(),
            arch()
        );
        assert_eq!(format_user_agent(None), detailed);
        let versioned = ClientIdentity {
            version: Some("9.9.9".to_owned()),
            ..ClientIdentity::default()
        };
        assert!(format_user_agent(Some(&versioned)).starts_with("pi/9.9.9 ("));
        let short = ClientIdentity {
            user_agent: Some(UserAgentMode::Short),
            version: Some("9.9.9".to_owned()),
            ..ClientIdentity::default()
        };
        assert_eq!(format_user_agent(Some(&short)), "pi pi-ai");
        let custom = ClientIdentity {
            user_agent: Some(UserAgentMode::Custom("acme/1.0".to_owned())),
            ..ClientIdentity::default()
        };
        assert_eq!(format_user_agent(Some(&custom)), "acme/1.0");
    }

    #[test]
    fn maps_attribution_to_each_providers_headers() {
        let identity = with_attribution();
        assert_eq!(
            get_attribution_headers(&target("openrouter", "https://x"), Some(&identity)),
            IndexMap::from([
                ("HTTP-Referer".to_owned(), "https://acme.example".to_owned()),
                ("X-OpenRouter-Title".to_owned(), "acme".to_owned()),
                (
                    "X-OpenRouter-Categories".to_owned(),
                    "cli-agent,ide".to_owned()
                ),
            ])
        );
        assert_eq!(
            get_attribution_headers(
                &target("custom", "https://integrate.api.nvidia.com/v1"),
                Some(&identity)
            ),
            IndexMap::from([("X-BILLING-INVOKE-ORIGIN".to_owned(), "Acme".to_owned())])
        );
        assert_eq!(
            get_attribution_headers(&target("opencode-go", "https://x"), Some(&identity)),
            IndexMap::from([("x-opencode-client".to_owned(), "acme".to_owned())])
        );
        assert!(
            get_attribution_headers(
                &target("anthropic", "https://api.anthropic.com"),
                Some(&identity)
            )
            .is_empty()
        );
        assert!(get_attribution_headers(&target("openrouter", "https://x"), None).is_empty());

        let headers = get_identity_headers(&target("opencode", "https://x"), Some(&identity));
        assert_eq!(
            headers.keys().collect::<Vec<_>>(),
            ["User-Agent", "x-opencode-client"]
        );
    }

    #[test]
    fn adds_open_code_session_headers_only_for_open_code() {
        assert_eq!(
            get_open_code_session_headers(
                &target("custom", "https://opencode.ai/zen/v1"),
                Some("s1")
            ),
            Some(IndexMap::from([(
                "x-opencode-session".to_owned(),
                "s1".to_owned()
            )]))
        );
        assert_eq!(
            get_open_code_session_headers(&target("opencode", "https://x"), Some("")),
            None
        );
        assert_eq!(
            get_open_code_session_headers(&target("openai", "https://x"), Some("s1")),
            None
        );
    }

    #[test]
    fn merges_identities_field_by_field() {
        let base = with_attribution();
        let version = ClientIdentity {
            version: Some("1.2.3".to_owned()),
            ..ClientIdentity::default()
        };
        let off = ClientIdentity {
            attribution: Some(None),
            ..ClientIdentity::default()
        };
        assert_eq!(merge_client_identity(&[None, None]), None);
        let merged = merge_client_identity(&[Some(&base), None, Some(&version)]).unwrap();
        assert_eq!(merged.version.as_deref(), Some("1.2.3"));
        assert_eq!(merged.attribution, base.attribution);
        let merged = merge_client_identity(&[Some(&base), Some(&off)]).unwrap();
        assert_eq!(merged.attribution, Some(None));
        assert_eq!(PI_ATTRIBUTION.name, "pi");
    }

    #[test]
    fn wraps_models_and_delegates_reads() {
        let models = create_models(Some(CreateModelsOptions::default()));
        let wrapped = with_client_identity_mutable(models.clone(), with_attribution());
        wrapped.set_provider(crate::models::Provider {
            id: "p".to_owned(),
            ..crate::models::Provider::default()
        });
        assert!(models.get_provider("p").is_some());
        let read_only = with_client_identity(models, with_attribution());
        assert_eq!(read_only.get_providers().len(), 1);
    }
}
