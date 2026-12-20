//! - `Models` returns models and providers by value, so the cases that check identity compare values, or the `Arc`
//!   of a provider's closure where the identity is the point ("registers, replaces, and deletes providers").
//!   "merges fetched models over the baseline once per publish" checks that the merged catalog is stable across
//!   reads and has the right contents; that it is built once per publish is not observable from outside without
//!   object identity.
//! - Promises that tests resolve by hand are [`Latch`]es, call counters are atomics, and [`wait_for`] retries a check
//!   for a second.
//! - Provider callbacks record what they saw, and the test asserts it afterwards, so a failure fails the test instead
//!   of a spawned task.
//! - Provider options have no `transformHeaders` field: `Models` keeps the transforms apart from the options it
//!   passes on (`ModelsOptions::transforms`).

#![allow(
    clippy::field_reassign_with_default,
    reason = "options set fields of the base options they deref to, which struct update syntax cannot reach"
)]

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs_ai::auth::resolve::AuthResolutionOverrides;
use pi_durable_rs_ai::{
    AbortedError, AnyModel, ApiKeyAuth, ApiKeyAuthInput, ApiKeyCredential, AssistantContent,
    AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, AuthCheck, AuthError,
    AuthInteraction, AuthNotifyFn, AuthOperationOptions, AuthPromptFn, AuthRedirectAccepts,
    AuthRedirectRequest, AuthResult, AuthTarget, AuthType, Context, CreateModelsOptions,
    CreateProviderOptions, Credential, CredentialInfo, CredentialStore, CredentialType,
    FetchModelsFn, GetModelsFn, InMemoryCredentialStore, InMemoryModelsStore, Message, Model,
    ModelAuth, ModelCost, ModelCostTier, ModelInputModality, ModelsError, ModelsErrorCode,
    ModelsPersist, ModelsPublication, ModelsRefreshOptions, ModelsSimpleStreamOptions, ModelsStore,
    ModelsStoreEntry, ModelsStoreError, ModelsStoreOperationOptions, ModifyCredentialFn,
    MutableModels, OAuthAuth, OAuthCredential, Provider, ProviderApi, ProviderAuth,
    ProviderAuthInteraction, ProviderEnv, ProviderError, ProviderHeaders, ProviderStreams,
    RefreshModelsAuth, RefreshModelsContext, RefreshModelsFn, StopReason, StreamOptions,
    TextContent, Usage, UsageCost, UserMessage, UserMessageContent, auth_error, calculate_cost,
    create_models, create_provider, has_api,
};
use pi_durable_rs_js::abort::{AbortController, AbortSignal, DomException};
use tokio::sync::Notify;

fn test_model(provider: &str, id: &str) -> Model {
    Model {
        id: id.to_owned(),
        name: id.to_owned(),
        api: "test-api".to_owned(),
        provider: provider.to_owned(),
        base_url: "https://example.test/v1".to_owned(),
        reasoning: false,
        input: vec![ModelInputModality::Text],
        cost: ModelCost::default(),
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
        usage: Usage::default(),
        stop_reason: StopReason::Stop,
        timestamp: pi_durable_rs_js::globals::date_now(),
        ..AssistantMessage::default()
    }
}

#[derive(Clone)]
struct ProviderCall {
    model: Model,
    options: Option<StreamOptions>,
}

type Calls = Arc<Mutex<Vec<ProviderCall>>>;

/// Ambient auth for keyless test providers; reports "configured" with no auth values.
fn ambient_auth() -> ApiKeyAuth {
    ApiKeyAuth {
        name: "Ambient".to_owned(),
        login: None,
        check: None,
        resolve: Arc::new(|_| async { Ok(Some(AuthResult::default())) }.boxed()),
    }
}

fn api_key_auth(auth: ApiKeyAuth) -> ProviderAuth {
    ProviderAuth {
        api_key: Some(auth),
        oauth: None,
    }
}

fn oauth_auth(auth: OAuthAuth) -> ProviderAuth {
    ProviderAuth {
        api_key: None,
        oauth: Some(auth),
    }
}

/// The input of `test_provider`.
#[derive(Default)]
struct TestProviderInput {
    id: String,
    models: Option<Vec<Model>>,
    auth: Option<ProviderAuth>,
    get_models: Option<GetModelsFn>,
    refresh_models: Option<RefreshModelsFn>,
    calls: Option<Calls>,
}

fn input(id: &str) -> TestProviderInput {
    TestProviderInput {
        id: id.to_owned(),
        ..TestProviderInput::default()
    }
}

fn respond(
    calls: &Option<Calls>,
    model: &Model,
    options: Option<StreamOptions>,
) -> AssistantMessageEventStream {
    if let Some(calls) = calls {
        calls.lock().push(ProviderCall {
            model: model.clone(),
            options,
        });
    }
    let stream = AssistantMessageEventStream::new();
    let message = done_message(model, "ok");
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

fn test_provider(input: TestProviderInput) -> Provider {
    let models = input
        .models
        .unwrap_or_else(|| vec![test_model(&input.id, "model-a")]);
    let stream_calls = input.calls.clone();
    let simple_calls = input.calls;
    Provider {
        id: input.id.clone(),
        name: input.id,
        auth: input.auth.unwrap_or_else(|| api_key_auth(ambient_auth())),
        get_models: input
            .get_models
            .unwrap_or_else(|| Arc::new(move || Ok(models.clone()))),
        refresh_models: input.refresh_models,
        stream: Arc::new(move |model, _context, options| {
            respond(&stream_calls, model, options.map(|options| options.base))
        }),
        stream_simple: Arc::new(move |model, _context, options| {
            respond(&simple_calls, model, options.map(|options| options.base))
        }),
        ..Provider::default()
    }
}

fn context() -> Context {
    Context {
        messages: vec![Message::User(UserMessage {
            content: UserMessageContent::Text("hi".to_owned()),
            timestamp: pi_durable_rs_js::globals::date_now(),
            ..UserMessage::default()
        })],
        ..Context::default()
    }
}

fn env_key_auth(key: Option<&'static str>) -> ApiKeyAuth {
    ApiKeyAuth {
        name: "Test API key".to_owned(),
        login: None,
        check: None,
        resolve: Arc::new(move |input: ApiKeyAuthInput| {
            async move {
                let stored = input.credential.is_some();
                let resolved = input
                    .credential
                    .and_then(|credential| credential.key)
                    .or(key.map(str::to_owned));
                let Some(resolved) = resolved else {
                    return Ok(None);
                };
                Ok(Some(AuthResult {
                    auth: ModelAuth {
                        api_key: Some(resolved),
                        ..ModelAuth::default()
                    },
                    env: None,
                    source: Some(if stored { "stored" } else { "env" }.to_owned()),
                }))
            }
            .boxed()
        }),
    }
}

fn test_oauth() -> OAuthAuth {
    OAuthAuth {
        name: "Test OAuth".to_owned(),
        is_subscription: None,
        login_label: None,
        signed_in_label: None,
        login: Arc::new(|_, _| async { Err(auth_error("not used")) }.boxed()),
        refresh: Arc::new(|credential, _| async move { Ok(credential) }.boxed()),
        to_auth: Arc::new(|credential: OAuthCredential| {
            async move {
                Ok(ModelAuth {
                    api_key: Some(credential.access),
                    ..ModelAuth::default()
                })
            }
            .boxed()
        }),
    }
}

fn test_oauth_with_refresh<F, Fut>(refresh: F) -> OAuthAuth
where
    F: Fn(OAuthCredential) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<OAuthCredential, AuthError>> + Send + 'static,
{
    OAuthAuth {
        refresh: Arc::new(move |credential, _signal| refresh(credential).boxed()),
        ..test_oauth()
    }
}

fn refresh_fn<F, Fut>(f: F) -> RefreshModelsFn
where
    F: Fn(RefreshModelsContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), ProviderError>> + Send + 'static,
{
    Arc::new(move |context| f(context).boxed())
}

fn oauth(access: &str, refresh: &str, expires: f64) -> Credential {
    Credential::OAuth(OAuthCredential {
        access: access.to_owned(),
        refresh: refresh.to_owned(),
        expires,
        ..OAuthCredential::default()
    })
}

fn api_key(key: &str) -> Credential {
    Credential::ApiKey(ApiKeyCredential {
        key: Some(key.to_owned()),
        ..ApiKeyCredential::default()
    })
}

fn now() -> f64 {
    pi_durable_rs_js::globals::date_now()
}

async fn store(credentials: &dyn CredentialStore, provider_id: &str, credential: Credential) {
    credentials
        .modify(
            provider_id,
            Box::new(move |_| async move { Ok(Some(credential)) }.boxed()),
            AuthOperationOptions::default(),
        )
        .await
        .unwrap();
}

async fn read(credentials: &dyn CredentialStore, provider_id: &str) -> Option<Credential> {
    credentials
        .read(provider_id, AuthOperationOptions::default())
        .await
        .unwrap()
}

/// The stored OAuth credential, which the test expects.
async fn read_oauth(credentials: &dyn CredentialStore, provider_id: &str) -> OAuthCredential {
    match read(credentials, provider_id).await {
        Some(Credential::OAuth(credential)) => credential,
        other => panic!("expected an OAuth credential, got {other:?}"),
    }
}

fn no_interaction(signal: Option<AbortSignal>) -> AuthInteraction {
    let prompt: AuthPromptFn = Arc::new(|_| async { Ok("unused".to_owned()) }.boxed());
    let notify: AuthNotifyFn = Arc::new(|_| {});
    AuthInteraction {
        signal,
        prompt,
        notify,
        catch_redirect: None,
    }
}

fn with_signal(signal: &AbortSignal) -> AuthOperationOptions {
    AuthOperationOptions {
        signal: Some(signal.clone()),
    }
}

fn overrides_with_signal(signal: &AbortSignal) -> Option<AuthResolutionOverrides> {
    Some(AuthResolutionOverrides {
        signal: Some(signal.clone()),
        ..AuthResolutionOverrides::default()
    })
}

fn is_abort_error(error: &AuthError) -> bool {
    error
        .downcast_ref::<AbortedError>()
        .and_then(|aborted| aborted.0.downcast_ref::<DomException>())
        .is_some_and(|exception| exception.name == "AbortError")
}

/// The code of a `ModelsError`.
fn models_error_code(error: &AuthError) -> Option<ModelsErrorCode> {
    error.downcast_ref::<ModelsError>().map(|error| error.code)
}

/// Asserts that `actual` matches `expected` to `digits` decimal places.
fn assert_close(actual: f64, expected: f64, digits: i32) {
    assert!(
        (actual - expected).abs() < 10f64.powi(-digits) / 2.0,
        "{actual} is not close to {expected}"
    );
}

/// Retries `check` every 50ms for a second.
async fn wait_for<F, Fut>(mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..20 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(check().await, "the condition did not hold within a second");
}

/// A promise that a test resolves by hand: `wait()` settles once `open()` ran, also when it ran first.
#[derive(Clone, Default)]
struct Latch(Arc<(AtomicBool, Notify)>);

impl Latch {
    fn open(&self) {
        self.0.0.store(true, Ordering::SeqCst);
        self.0.1.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let notified = self.0.1.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.0.0.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

/// Lets spawned work run.
async fn next_tick() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

fn empty_streams() -> ProviderApi {
    ProviderApi::Single(ProviderStreams {
        stream: Arc::new(|_, _, _| AssistantMessageEventStream::new()),
        stream_simple: Arc::new(|_, _, _| AssistantMessageEventStream::new()),
        fetch_deferred: None,
        cancel_deferred: None,
    })
}

fn sorted_headers(headers: &ProviderHeaders) -> Vec<(String, Option<String>)> {
    let mut entries: Vec<_> = headers
        .iter()
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    entries.sort();
    entries
}

fn header_list(entries: &[(&str, &str)]) -> Vec<(String, Option<String>)> {
    let mut entries: Vec<_> = entries
        .iter()
        .map(|(name, value)| ((*name).to_owned(), Some((*value).to_owned())))
        .collect();
    entries.sort();
    entries
}

fn ids(models: &[Model]) -> Vec<&str> {
    models.iter().map(|model| model.id.as_str()).collect()
}

type StoreOptions<'a> = Option<&'a ModelsStoreOperationOptions>;
type StoreReadFn = Box<dyn Fn(StoreOptions) -> Option<ModelsStoreEntry> + Send + Sync>;
type StoreWriteFn = Box<dyn Fn(&ModelsStoreEntry, StoreOptions) + Send + Sync>;
type StoreDeleteFn = Box<dyn Fn(StoreOptions) + Send + Sync>;

/// A `ModelsStore` whose methods are the test's closures.
struct FnModelsStore {
    read: StoreReadFn,
    write: StoreWriteFn,
    delete: StoreDeleteFn,
}

#[async_trait]
impl ModelsStore for FnModelsStore {
    async fn read(
        &self,
        _provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<Option<ModelsStoreEntry>, ModelsStoreError> {
        Ok((self.read)(options))
    }

    async fn write(
        &self,
        _provider_id: &str,
        entry: &ModelsStoreEntry,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError> {
        (self.write)(entry, options);
        Ok(())
    }

    async fn delete(
        &self,
        _provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError> {
        (self.delete)(options);
        Ok(())
    }
}

/// A `CredentialStore` whose methods are the test's closures.
type CredentialReadFn = Box<dyn Fn(&str) -> Result<Option<Credential>, AuthError> + Send + Sync>;
type CredentialListFn = Box<dyn Fn() -> Result<Vec<CredentialInfo>, AuthError> + Send + Sync>;
type CredentialModifyFn = Box<
    dyn Fn(&str, ModifyCredentialFn) -> BoxFuture<'static, Result<Option<Credential>, AuthError>>
        + Send
        + Sync,
>;
type CredentialDeleteFn =
    Box<dyn Fn(&str) -> BoxFuture<'static, Result<(), AuthError>> + Send + Sync>;

struct FnCredentialStore {
    read: CredentialReadFn,
    list: CredentialListFn,
    modify: CredentialModifyFn,
    delete: CredentialDeleteFn,
}

#[async_trait]
impl CredentialStore for FnCredentialStore {
    async fn read(
        &self,
        provider_id: &str,
        _options: AuthOperationOptions,
    ) -> Result<Option<Credential>, AuthError> {
        (self.read)(provider_id)
    }

    async fn list(&self, _options: AuthOperationOptions) -> Result<Vec<CredentialInfo>, AuthError> {
        (self.list)()
    }

    fn modify(
        &self,
        provider_id: &str,
        f: ModifyCredentialFn,
        _options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
        (self.modify)(provider_id, f)
    }

    fn delete(
        &self,
        provider_id: &str,
        _options: AuthOperationOptions,
    ) -> BoxFuture<'static, Result<(), AuthError>> {
        (self.delete)(provider_id)
    }
}

mod models_runtime {
    use super::*;

    #[tokio::test]
    async fn enumerates_credential_metadata_without_exposing_secrets() {
        let credentials = InMemoryCredentialStore::new();
        store(&credentials, "api-provider", api_key("secret")).await;
        store(
            &credentials,
            "oauth-provider",
            oauth("access", "refresh", now() + 60_000.0),
        )
        .await;

        assert_eq!(
            credentials
                .list(AuthOperationOptions::default())
                .await
                .unwrap(),
            vec![
                CredentialInfo {
                    provider_id: "api-provider".to_owned(),
                    type_: CredentialType::ApiKey,
                },
                CredentialInfo {
                    provider_id: "oauth-provider".to_owned(),
                    type_: CredentialType::OAuth,
                },
            ]
        );
    }

    #[test]
    fn applies_request_wide_pricing_tiers_above_the_configured_input_threshold() {
        let mut model = test_model("openai", "gpt-5.6-sol");
        model.cost = ModelCost {
            input: 5.0,
            output: 30.0,
            cache_read: 0.5,
            cache_write: 6.25,
            tiers: Some(vec![ModelCostTier {
                input_tokens_above: 272000.0,
                input: 10.0,
                output: 45.0,
                cache_read: 1.0,
                cache_write: 12.5,
            }]),
            ..ModelCost::default()
        };
        let create_usage = |cache_write: f64| Usage {
            input: 200000.0,
            output: 100000.0,
            cache_read: 72000.0,
            cache_write,
            total_tokens: 372000.0 + cache_write,
            cost: UsageCost::default(),
            ..Usage::default()
        };

        let short = calculate_cost(&model, &mut create_usage(0.0));
        assert_eq!(short.input, 1.0);
        assert_eq!(short.output, 3.0);
        assert_eq!(short.cache_read, 0.036);
        assert_eq!(short.cache_write, 0.0);

        let long = calculate_cost(&model, &mut create_usage(1.0));
        assert_eq!(long.input, 2.0);
        assert_eq!(long.output, 4.5);
        assert_eq!(long.cache_read, 0.072);
        assert_eq!(long.cache_write, 0.0000125);
    }

    #[test]
    fn prices_image_output_tokens_at_the_image_rate_and_the_rest_of_output_at_the_output_rate() {
        let mut model = test_model("openrouter", "google/gemini-3-pro-image");
        model.cost = ModelCost {
            input: 2.0,
            output: 12.0,
            image_output: Some(120.0),
            cache_read: 0.2,
            cache_write: 0.375,
            tiers: None,
        };
        let create_usage = |image_output: Option<f64>| Usage {
            input: 10.0,
            output: 1370.0,
            cache_read: 0.0,
            cache_write: 0.0,
            reasoning: Some(250.0),
            image_output,
            total_tokens: 1380.0,
            cost: UsageCost::default(),
            ..Usage::default()
        };

        // 1120 image tokens at $120/M and 250 reasoning tokens at $12/M, as OpenRouter bills them.
        assert_close(
            calculate_cost(&model, &mut create_usage(Some(1120.0))).total,
            0.13742,
            9,
        );
        // Without the provider's split, all output counts as image tokens.
        assert_close(
            calculate_cost(&model, &mut create_usage(None)).output,
            0.1644,
            9,
        );
        // A count above output cannot price more tokens than were produced.
        assert_close(
            calculate_cost(&model, &mut create_usage(Some(5000.0))).output,
            0.1644,
            9,
        );

        model.cost.image_output = None;
        assert_close(
            calculate_cost(&model, &mut create_usage(Some(1120.0))).output,
            0.01644,
            9,
        );
    }

    #[test]
    fn marks_catalog_derived_totals_as_not_provider_reported() {
        let mut usage = Usage {
            input: 1_000_000.0,
            output: 0.0,
            cache_read: 0.0,
            cache_write: 0.0,
            total_tokens: 1_000_000.0,
            cost: UsageCost {
                total: 9.0,
                total_from_provider: Some(true),
                ..UsageCost::default()
            },
            ..Usage::default()
        };
        calculate_cost(&test_model("openai", "gpt-5.6-sol"), &mut usage);
        assert_eq!(usage.cost.total_from_provider, Some(false));
    }

    #[test]
    fn registers_replaces_and_deletes_providers() {
        let models = create_models(None);
        models.set_provider(test_provider(input("p1")));
        models.set_provider(test_provider(input("p2")));
        let provider_ids = |models: &Arc<dyn MutableModels>| -> Vec<String> {
            models
                .get_providers()
                .iter()
                .map(|provider| provider.id.clone())
                .collect()
        };
        assert_eq!(provider_ids(&models), ["p1", "p2"]);

        let replacement = test_provider(input("p1"));
        let replacement_get_models = replacement.get_models.clone();
        models.set_provider(replacement);
        assert!(Arc::ptr_eq(
            &models.get_provider("p1").unwrap().get_models,
            &replacement_get_models
        ));
        assert_eq!(models.get_providers().len(), 2);

        models.delete_provider("p1");
        assert!(models.get_provider("p1").is_none());

        models.clear_providers();
        assert_eq!(models.get_providers().len(), 0);
    }

    #[tokio::test]
    async fn lists_and_finds_models_per_provider() {
        let models = create_models(None);
        models.set_provider(test_provider(TestProviderInput {
            models: Some(vec![test_model("p1", "m1"), test_model("p1", "m2")]),
            ..input("p1")
        }));
        models.set_provider(test_provider(TestProviderInput {
            models: Some(vec![test_model("p2", "m3")]),
            ..input("p2")
        }));

        assert_eq!(ids(&models.get_models(None)), ["m1", "m2", "m3"]);
        assert_eq!(ids(&models.get_models(Some("p1"))), ["m1", "m2"]);
        assert_eq!(models.get_models(Some("nope")).len(), 0);
        assert_eq!(
            models
                .get_model("p2", "m3")
                .map(|model| model.id)
                .as_deref(),
            Some("m3")
        );
        assert!(models.get_model("p2", "missing").is_none());

        // hasApi() narrows dynamically looked-up models with a runtime check
        let found = models.get_model("p2", "m3").map(AnyModel::Chat);
        assert!(
            !found
                .as_ref()
                .is_some_and(|found| has_api(found, "openai-completions"))
        );
        assert!(
            found
                .as_ref()
                .is_some_and(|found| has_api(found, "test-api"))
        );
        if let Some(AnyModel::Chat(typed)) = &found
            && has_api(found.as_ref().unwrap(), "test-api")
        {
            assert_eq!(typed.id, "m3");
        }
    }

    #[tokio::test]
    async fn keeps_chat_reads_independent_from_the_all_model_catalog() {
        let mut provider = test_provider(input("chat-only"));
        provider.get_all_models = Some(Arc::new(|| Err("all models unavailable".into())));
        let models = create_models(None);
        models.set_provider(provider);

        assert_eq!(ids(&models.get_models(Some("chat-only"))), ["model-a"]);
        assert_eq!(
            models
                .get_model("chat-only", "model-a")
                .map(|model| model.id)
                .as_deref(),
            Some("model-a")
        );
        assert_eq!(
            ids(&models
                .get_available(Some("chat-only"), AuthOperationOptions::default())
                .await
                .unwrap()),
            ["model-a"]
        );
        assert_eq!(
            models.get_all_models(Some("chat-only")),
            Vec::<AnyModel>::new()
        );
    }

    #[test]
    fn swallows_provider_source_failures_for_both_all_provider_and_single_provider_listing() {
        let models = create_models(None);
        models.set_provider(test_provider(TestProviderInput {
            get_models: Some(Arc::new(|| Err("boom".into()))),
            ..input("broken")
        }));
        models.set_provider(test_provider(TestProviderInput {
            models: Some(vec![test_model("ok", "m1")]),
            ..input("ok")
        }));

        assert_eq!(ids(&models.get_models(None)), ["m1"]);
        assert_eq!(models.get_models(Some("broken")), Vec::<Model>::new());
        // precise failures come from the provider directly
        let broken = models.get_provider("broken").unwrap();
        let error = (broken.get_models)().unwrap_err();
        assert!(error.to_string().contains("boom"));
    }

    #[tokio::test]
    async fn refresh_updates_every_configured_dynamic_provider_and_reports_failures() {
        let list = Arc::new(Mutex::new(vec![test_model("dyn", "before")]));
        let refreshes = Arc::new(AtomicUsize::new(0));
        let models = create_models(None);
        let source = list.clone();
        let target = list.clone();
        let counter = refreshes.clone();
        models.set_provider(test_provider(TestProviderInput {
            get_models: Some(Arc::new(move || Ok(source.lock().clone()))),
            refresh_models: Some(refresh_fn(move |refresh: RefreshModelsContext| {
                let target = target.clone();
                let counter = counter.clone();
                async move {
                    if !refresh.allow_network {
                        return Ok(());
                    }
                    counter.fetch_add(1, Ordering::SeqCst);
                    refresh
                        .publish(ModelsPublication {
                            update: Some(Box::new(move || {
                                *target.lock() = vec![test_model("dyn", "after")];
                            })),
                            ..ModelsPublication::default()
                        })
                        .await?;
                    Ok(())
                }
            })),
            ..input("dyn")
        }));
        models.set_provider(test_provider(TestProviderInput {
            models: Some(vec![test_model("static", "s1")]),
            ..input("static")
        }));

        assert!(models.get_model("dyn", "before").is_some());
        let first = models.refresh(ModelsRefreshOptions::default()).await;
        assert_eq!(first.errors.len(), 0, "{:?}", first.errors);
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        assert!(models.get_model("dyn", "after").is_some());
        assert!(models.get_model("dyn", "before").is_none());

        models.set_provider(test_provider(TestProviderInput {
            refresh_models: Some(refresh_fn(|context: RefreshModelsContext| async move {
                if context.allow_network {
                    return Err("fetch failed".into());
                }
                Ok(())
            })),
            ..input("flaky")
        }));
        let second = models.refresh(ModelsRefreshOptions::default()).await;
        assert_eq!(refreshes.load(Ordering::SeqCst), 2);
        assert_eq!(
            second
                .errors
                .get("flaky")
                .map(ToString::to_string)
                .as_deref(),
            Some("fetch failed")
        );
    }

    #[test]
    fn forwards_get_default_model_id_through_create_provider() {
        let provider = create_provider(CreateProviderOptions {
            id: "custom".to_owned(),
            auth: api_key_auth(env_key_auth(Some("key"))),
            models: vec![
                AnyModel::Chat(test_model("custom", "model-a")),
                AnyModel::Chat(test_model("custom", "model-b")),
            ],
            get_default_model_id: Some(Arc::new(|| Ok(Some("model-b".to_owned())))),
            api: Some(empty_streams()),
            ..CreateProviderOptions::default()
        })
        .unwrap();

        let get_default_model_id = provider.get_default_model_id.expect("a getter");
        assert_eq!(get_default_model_id().unwrap().as_deref(), Some("model-b"));
    }

    #[tokio::test]
    async fn restricts_refresh_work_to_selected_providers() {
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let models = create_models(None);
        for id in ["one", "two"] {
            let calls = calls.clone();
            models.set_provider(test_provider(TestProviderInput {
                refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                    calls.lock().push(format!(
                        "{id}:{}",
                        if context.allow_network {
                            "network"
                        } else {
                            "cache"
                        }
                    ));
                    async { Ok(()) }
                })),
                ..input(id)
            }));
        }

        let result = models
            .refresh(ModelsRefreshOptions {
                providers: Some(vec!["two".to_owned(), "unknown".to_owned()]),
                ..ModelsRefreshOptions::default()
            })
            .await;

        assert_eq!(result.errors.len(), 0);
        assert_eq!(*calls.lock(), ["two:cache", "two:network"]);
    }

    #[tokio::test]
    async fn restores_cached_models_before_waiting_for_network_auth() {
        let store = Arc::new(InMemoryModelsStore::new());
        store
            .write(
                "dynamic",
                &ModelsStoreEntry {
                    models: vec![AnyModel::Chat(test_model("dynamic", "cached"))],
                    ..ModelsStoreEntry::default()
                },
                None,
            )
            .await
            .unwrap();
        let auth_started = Latch::default();
        let blocked_auth = Latch::default();
        let (mark_auth_started, finish_auth) = (auth_started.clone(), blocked_auth.clone());
        let fetch_models: FetchModelsFn =
            Arc::new(|_| async { Err("must not fetch".into()) }.boxed());
        let provider = create_provider(CreateProviderOptions {
            id: "dynamic".to_owned(),
            auth: api_key_auth(ApiKeyAuth {
                name: "Blocked auth".to_owned(),
                login: None,
                check: None,
                resolve: Arc::new(move |_| {
                    let mark_auth_started = mark_auth_started.clone();
                    let blocked_auth = blocked_auth.clone();
                    async move {
                        mark_auth_started.open();
                        blocked_auth.wait().await;
                        Ok(Some(AuthResult {
                            auth: ModelAuth {
                                api_key: Some("key".to_owned()),
                                ..ModelAuth::default()
                            },
                            ..AuthResult::default()
                        }))
                    }
                    .boxed()
                }),
            }),
            models: Vec::new(),
            fetch_models: Some(fetch_models),
            api: Some(empty_streams()),
            ..CreateProviderOptions::default()
        })
        .unwrap();
        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(store),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(provider);
        let controller = AbortController::new();
        let pending = {
            let models = models.clone();
            let signal = controller.signal().clone();
            tokio::spawn(async move {
                models
                    .refresh(ModelsRefreshOptions {
                        providers: Some(vec!["dynamic".to_owned()]),
                        signal: Some(signal),
                        ..ModelsRefreshOptions::default()
                    })
                    .await
            })
        };
        auth_started.wait().await;

        assert!(models.get_model("dynamic", "cached").is_some());
        controller.abort(None);
        assert!(pending.await.unwrap().aborted);
        finish_auth.open();
    }

    #[tokio::test]
    async fn lets_providers_choose_persistent_deletion_and_ephemeral_publication_atomically() {
        let entry: Arc<Mutex<Option<ModelsStoreEntry>>> =
            Arc::new(Mutex::new(Some(ModelsStoreEntry {
                models: vec![AnyModel::Chat(test_model("dynamic", "stored"))],
                ..ModelsStoreEntry::default()
            })));
        let (read_entry, write_entry, delete_entry) = (entry.clone(), entry.clone(), entry.clone());
        let store = FnModelsStore {
            read: Box::new(move |_| read_entry.lock().clone()),
            write: Box::new(move |next, _| *write_entry.lock() = Some(next.clone())),
            delete: Box::new(move |_| *delete_entry.lock() = None),
        };
        let state = Arc::new(Mutex::new("initial".to_owned()));
        let stored_ids: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        let deleted_before_update: Arc<Mutex<Vec<bool>>> = Arc::default();
        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(Arc::new(store)),
            ..CreateModelsOptions::default()
        }));
        let (state_in, entry_in) = (state.clone(), entry.clone());
        let (stored_ids_in, deleted_in) = (stored_ids.clone(), deleted_before_update.clone());
        models.set_provider(test_provider(TestProviderInput {
            refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                let (state, entry) = (state_in.clone(), entry_in.clone());
                let (stored_ids, deleted) = (stored_ids_in.clone(), deleted_in.clone());
                async move {
                    stored_ids.lock().push(
                        context
                            .stored
                            .as_ref()
                            .and_then(|stored| stored.models.first())
                            .map(|model| pi_durable_rs_ai::BaseModel::id(model).to_owned()),
                    );
                    let deleted_state = state.clone();
                    context
                        .publish(ModelsPublication {
                            persist: Some(ModelsPersist::Delete),
                            update: Some(Box::new(move || {
                                deleted.lock().push(entry.lock().is_none());
                                *deleted_state.lock() = "deleted".to_owned();
                            })),
                        })
                        .await?;
                    context
                        .publish(ModelsPublication {
                            update: Some(Box::new(move || {
                                *state.lock() = "ephemeral".to_owned();
                            })),
                            ..ModelsPublication::default()
                        })
                        .await?;
                    Ok(())
                }
            })),
            ..input("dynamic")
        }));

        let result = models
            .refresh(ModelsRefreshOptions {
                allow_network: Some(false),
                ..ModelsRefreshOptions::default()
            })
            .await;

        assert_eq!(result.errors.len(), 0, "{:?}", result.errors);
        assert_eq!(*stored_ids.lock(), [Some("stored".to_owned())]);
        assert_eq!(*deleted_before_update.lock(), [true]);
        assert!(entry.lock().is_none());
        assert_eq!(*state.lock(), "ephemeral");
    }

    #[tokio::test]
    async fn persists_dynamic_catalogs_and_restores_them_without_network_access() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let models_store = Arc::new(InMemoryModelsStore::new());
        store(credentials.as_ref(), "dynamic", api_key("key")).await;
        let create_dynamic_provider = |fetch_models: FetchModelsFn| {
            create_provider(CreateProviderOptions {
                id: "dynamic".to_owned(),
                auth: api_key_auth(env_key_auth(None)),
                models: Vec::new(),
                fetch_models: Some(fetch_models),
                api: Some(empty_streams()),
                ..CreateProviderOptions::default()
            })
            .unwrap()
        };

        let online = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            models_store: Some(models_store.clone()),
            ..CreateModelsOptions::default()
        }));
        online.set_provider(create_dynamic_provider(Arc::new(|_| {
            async { Ok(vec![AnyModel::Chat(test_model("dynamic", "fetched"))]) }.boxed()
        })));
        let result = online.refresh(ModelsRefreshOptions::default()).await;
        assert_eq!(result.errors.len(), 0, "{:?}", result.errors);
        assert!(online.get_model("dynamic", "fetched").is_some());

        let offline = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials),
            models_store: Some(models_store),
            ..CreateModelsOptions::default()
        }));
        offline.set_provider(create_dynamic_provider(Arc::new(|_| {
            async { Err("must not fetch".into()) }.boxed()
        })));
        let result = offline
            .refresh(ModelsRefreshOptions {
                allow_network: Some(false),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert_eq!(result.errors.len(), 0, "{:?}", result.errors);
        assert!(offline.get_model("dynamic", "fetched").is_some());
    }

    // #12311: the merged catalog is built once per publish, not on every read.
    #[tokio::test]
    async fn merges_fetched_models_over_the_baseline_once_per_publish() {
        let baseline = [test_model("dynamic", "a"), test_model("dynamic", "b")];
        let fetched_b = Model {
            name: "fetched b".to_owned(),
            ..test_model("dynamic", "b")
        };
        let fetched_c = test_model("dynamic", "c");
        let fetched = vec![
            AnyModel::Chat(fetched_c.clone()),
            AnyModel::Chat(fetched_b.clone()),
        ];
        let provider = create_provider(CreateProviderOptions {
            id: "dynamic".to_owned(),
            auth: api_key_auth(env_key_auth(Some("key"))),
            models: baseline.iter().cloned().map(AnyModel::Chat).collect(),
            fetch_models: Some(Arc::new(move |_| {
                let fetched = fetched.clone();
                async move { Ok(fetched) }.boxed()
            })),
            api: Some(empty_streams()),
            ..CreateProviderOptions::default()
        })
        .unwrap();
        let models = create_models(None);
        models.set_provider(provider.clone());
        assert_eq!(
            (provider.get_models)().unwrap(),
            (provider.get_models)().unwrap()
        );

        let result = models.refresh(ModelsRefreshOptions::default()).await;
        assert_eq!(result.errors.len(), 0, "{:?}", result.errors);

        assert_eq!(
            (provider.get_models)().unwrap(),
            vec![baseline[0].clone(), fetched_b, fetched_c]
        );
        assert_eq!(
            (provider.get_models)().unwrap(),
            (provider.get_models)().unwrap()
        );
        let get_all_models = provider.get_all_models.as_ref().unwrap();
        assert_eq!(get_all_models().unwrap(), get_all_models().unwrap());
    }

    #[tokio::test]
    async fn passes_effective_api_key_credentials_and_refresh_options_while_skipping_unconfigured_providers()
     {
        let effective_credential: Arc<Mutex<Option<Option<Credential>>>> = Arc::default();
        let force_refresh: Arc<Mutex<Option<Option<bool>>>> = Arc::default();
        let unconfigured_refreshes = Arc::new(AtomicUsize::new(0));
        let models = create_models(None);
        let (credential_in, force_in) = (effective_credential.clone(), force_refresh.clone());
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(env_key_auth(Some("ambient-key")))),
            refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                if context.allow_network {
                    *credential_in.lock() = Some(context.credential.clone());
                    *force_in.lock() = Some(context.force);
                }
                async { Ok(()) }
            })),
            ..input("configured")
        }));
        let counter = unconfigured_refreshes.clone();
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(env_key_auth(None))),
            refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                if context.allow_network {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                async { Ok(()) }
            })),
            ..input("unconfigured")
        }));

        models
            .refresh(ModelsRefreshOptions {
                force: Some(true),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert_eq!(
            *effective_credential.lock(),
            Some(Some(Credential::ApiKey(ApiKeyCredential {
                key: Some("ambient-key".to_owned()),
                env: None,
                ..ApiKeyCredential::default()
            })))
        );
        assert_eq!(*force_refresh.lock(), Some(Some(true)));
        assert_eq!(unconfigured_refreshes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn passes_the_registered_provider_s_base_url_including_wrapper_overrides_to_refreshmodels()
     {
        // A models.json baseUrl (e.g. a regional OpenRouter host) is applied by a wrapper around the
        // built-in provider. The built-in refresh must still request that URL.
        let base_urls: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        let record = base_urls.clone();
        let inner = Provider {
            base_url: Some("https://default.example.test/v1".to_owned()),
            ..test_provider(TestProviderInput {
                refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                    record.lock().push(context.base_url.clone());
                    async { Ok(()) }
                })),
                ..input("dynamic")
            })
        };
        let models = create_models(None);
        models.set_provider(Provider {
            base_url: Some("https://regional.example.test/v1".to_owned()),
            ..inner
        });

        models.refresh(ModelsRefreshOptions::default()).await;
        assert_eq!(
            *base_urls.lock(),
            [
                Some("https://regional.example.test/v1".to_owned()),
                Some("https://regional.example.test/v1".to_owned())
            ]
        );
    }

    #[tokio::test]
    async fn refreshes_expired_oauth_before_refreshing_models() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let model_refresh_credential: Arc<Mutex<Option<Credential>>> = Arc::default();
        store(
            credentials.as_ref(),
            "oauth-dynamic",
            oauth("expired", "refresh", 0.0),
        )
        .await;
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        let record = model_refresh_credential.clone();
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(test_oauth_with_refresh(|_| async {
                Ok(OAuthCredential {
                    access: "fresh".to_owned(),
                    refresh: "rotated".to_owned(),
                    expires: now() + 60_000.0,
                    ..OAuthCredential::default()
                })
            }))),
            refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                if context.allow_network {
                    *record.lock() = context.credential.clone();
                }
                async { Ok(()) }
            })),
            ..input("oauth-dynamic")
        }));

        let result = models.refresh(ModelsRefreshOptions::default()).await;
        assert_eq!(result.errors.len(), 0, "{:?}", result.errors);
        let Some(Credential::OAuth(credential)) = model_refresh_credential.lock().clone() else {
            panic!("the network phase got no OAuth credential");
        };
        assert_eq!(credential.access, "fresh");
        assert_eq!(credential.refresh, "rotated");
        let stored = read_oauth(credentials.as_ref(), "oauth-dynamic").await;
        assert_eq!(stored.access, "fresh");
        assert_eq!(stored.refresh, "rotated");
    }

    #[tokio::test]
    async fn refreshes_catalogs_that_need_only_configured_auth_without_refreshing_oauth() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        store(
            credentials.as_ref(),
            "catalog-oauth",
            oauth("expired", "revoked", 0.0),
        )
        .await;
        let oauth_refresh_calls = Arc::new(AtomicUsize::new(0));
        let network_credentials: Arc<Mutex<Vec<Option<Credential>>>> = Arc::default();
        let unconfigured_refreshes = Arc::new(AtomicUsize::new(0));
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        let (calls, record) = (oauth_refresh_calls.clone(), network_credentials.clone());
        models.set_provider(Provider {
            refresh_models_auth: Some(RefreshModelsAuth::Configured),
            ..test_provider(TestProviderInput {
                auth: Some(oauth_auth(test_oauth_with_refresh(move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    async { Err(auth_error("invalid_grant")) }
                }))),
                refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                    if context.allow_network {
                        record.lock().push(context.credential.clone());
                    }
                    async { Ok(()) }
                })),
                ..input("catalog-oauth")
            })
        });
        let counter = unconfigured_refreshes.clone();
        models.set_provider(Provider {
            refresh_models_auth: Some(RefreshModelsAuth::Configured),
            ..test_provider(TestProviderInput {
                auth: Some(api_key_auth(env_key_auth(None))),
                refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                    if context.allow_network {
                        counter.fetch_add(1, Ordering::SeqCst);
                    }
                    async { Ok(()) }
                })),
                ..input("catalog-unconfigured")
            })
        });

        let result = models.refresh(ModelsRefreshOptions::default()).await;
        assert_eq!(result.errors.len(), 0, "{:?}", result.errors);
        assert_eq!(oauth_refresh_calls.load(Ordering::SeqCst), 0);
        assert_eq!(*network_credentials.lock(), [None]);
        assert_eq!(unconfigured_refreshes.load(Ordering::SeqCst), 0);
        let stored = read_oauth(credentials.as_ref(), "catalog-oauth").await;
        assert_eq!(stored.access, "expired");
        assert_eq!(stored.refresh, "revoked");
    }

    #[tokio::test]
    async fn persists_an_oauth_refresh_that_started_before_the_model_refresh_was_cancelled() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        store(credentials.as_ref(), "p1", oauth("old", "old-refresh", 0.0)).await;
        let controller = AbortController::new();
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        let abort = controller.clone();
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(test_oauth_with_refresh(move |credential| {
                abort.abort(None);
                async move {
                    Ok(OAuthCredential {
                        access: "new".to_owned(),
                        refresh: "new-refresh".to_owned(),
                        expires: now() + 60_000.0,
                        ..credential
                    })
                }
            }))),
            refresh_models: Some(refresh_fn(|_| async { Ok(()) })),
            ..input("p1")
        }));

        let result = models
            .refresh(ModelsRefreshOptions {
                signal: Some(controller.signal().clone()),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(result.aborted);
        wait_for(|| {
            let credentials = credentials.clone();
            async move {
                matches!(read(credentials.as_ref(), "p1").await,
                    Some(Credential::OAuth(credential)) if credential.refresh == "new-refresh")
            }
        })
        .await;
    }

    #[tokio::test]
    async fn always_gives_providers_a_concrete_signal() {
        let received_signal: Arc<Mutex<Option<AbortSignal>>> = Arc::default();
        let models = create_models(None);
        let record = received_signal.clone();
        models.set_provider(test_provider(TestProviderInput {
            refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                *record.lock() = Some(context.signal.clone());
                async { Ok(()) }
            })),
            ..input("dynamic")
        }));

        let result = models.refresh(ModelsRefreshOptions::default()).await;
        assert!(!result.aborted);
        let received = received_signal.lock().clone();
        assert!(received.is_some());
        assert!(!received.unwrap().aborted());
    }

    #[tokio::test]
    async fn binds_model_store_waits_to_the_provider_refresh_signal() {
        let storage_signals: Arc<Mutex<Vec<Option<AbortSignal>>>> = Arc::default();
        let signal_of = |options: Option<&ModelsStoreOperationOptions>| {
            options.and_then(|options| options.signal.clone())
        };
        let (on_read, on_write, on_delete) = (
            storage_signals.clone(),
            storage_signals.clone(),
            storage_signals.clone(),
        );
        let store = FnModelsStore {
            read: Box::new(move |options| {
                on_read.lock().push(signal_of(options));
                None
            }),
            write: Box::new(move |_, options| on_write.lock().push(signal_of(options))),
            delete: Box::new(move |options| on_delete.lock().push(signal_of(options))),
        };
        let provider_signal: Arc<Mutex<Option<AbortSignal>>> = Arc::default();
        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(Arc::new(store)),
            ..CreateModelsOptions::default()
        }));
        let record = provider_signal.clone();
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(env_key_auth(Some("key")))),
            refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                *record.lock() = Some(context.signal.clone());
                async move {
                    if !context.allow_network {
                        return Ok(());
                    }
                    context
                        .publish(ModelsPublication {
                            persist: Some(ModelsPersist::Write(ModelsStoreEntry {
                                models: vec![AnyModel::Chat(test_model("dynamic", "fresh"))],
                                ..ModelsStoreEntry::default()
                            })),
                            ..ModelsPublication::default()
                        })
                        .await?;
                    Ok(())
                }
            })),
            ..input("dynamic")
        }));

        let result = models
            .refresh(ModelsRefreshOptions {
                providers: Some(vec!["dynamic".to_owned()]),
                ..ModelsRefreshOptions::default()
            })
            .await;

        assert_eq!(result.errors.len(), 0, "{:?}", result.errors);
        let storage_signals = storage_signals.lock();
        assert_eq!(storage_signals.len(), 3);
        let provider_signal = provider_signal.lock().clone().unwrap();
        assert!(storage_signals.iter().all(|signal| {
            signal
                .as_ref()
                .is_some_and(|signal| signal.ptr_eq(&provider_signal))
        }));
    }

    #[tokio::test]
    async fn returns_aborted_state_without_reporting_cancellation_as_a_provider_error() {
        let controller = AbortController::new();
        let models = create_models(None);
        let abort = controller.clone();
        models.set_provider(test_provider(TestProviderInput {
            refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                abort.abort(None);
                async move {
                    if context.signal.aborted() {
                        return Ok(());
                    }
                    Ok(())
                }
            })),
            ..input("dynamic")
        }));

        let result = models
            .refresh(ModelsRefreshOptions {
                signal: Some(controller.signal().clone()),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(result.aborted);
        assert_eq!(result.errors.len(), 0);
    }

    #[tokio::test]
    async fn stops_waiting_on_abort_when_a_provider_ignores_its_signal() {
        let controller = AbortController::new();
        let started = Latch::default();
        let stalled = Latch::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let models = create_models(None);
        let (mark_started, reject_refresh) = (started.clone(), stalled.clone());
        models.set_provider(test_provider(TestProviderInput {
            refresh_models: Some(refresh_fn(move |_| {
                let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                let (mark_started, stalled) = (mark_started.clone(), stalled.clone());
                async move {
                    if call != 1 {
                        return Ok(());
                    }
                    mark_started.open();
                    stalled.wait().await;
                    Err("late provider failure".into())
                }
            })),
            ..input("dynamic")
        }));

        let pending = {
            let models = models.clone();
            let signal = controller.signal().clone();
            tokio::spawn(async move {
                models
                    .refresh(ModelsRefreshOptions {
                        signal: Some(signal),
                        ..ModelsRefreshOptions::default()
                    })
                    .await
            })
        };
        started.wait().await;
        controller.abort(None);

        let result = pending.await.unwrap();
        assert!(result.aborted);
        assert_eq!(result.errors.len(), 0);

        reject_refresh.open();
        next_tick().await;
        assert_eq!(result.errors.len(), 0);
    }

    #[tokio::test]
    async fn rejects_late_publication_from_a_superseded_non_cooperative_provider() {
        let store = Arc::new(InMemoryModelsStore::new());
        let state = Arc::new(Mutex::new("initial".to_owned()));
        let calls = Arc::new(AtomicUsize::new(0));
        let first_started = Latch::default();
        let first_blocked = Latch::default();
        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(store.clone()),
            ..CreateModelsOptions::default()
        }));
        let (mark_first_started, finish_first) = (first_started.clone(), first_blocked.clone());
        let state_in = state.clone();
        models.set_provider(test_provider(TestProviderInput {
            refresh_models: Some(refresh_fn(move |context: RefreshModelsContext| {
                let current = context
                    .allow_network
                    .then(|| calls.fetch_add(1, Ordering::SeqCst) + 1);
                let (mark_first_started, first_blocked) =
                    (mark_first_started.clone(), first_blocked.clone());
                let state = state_in.clone();
                async move {
                    let Some(current) = current else {
                        return Ok(());
                    };
                    if current == 1 {
                        mark_first_started.open();
                        first_blocked.wait().await;
                    }
                    let value = format!("generation-{current}");
                    let update_value = value.clone();
                    context
                        .publish(ModelsPublication {
                            persist: Some(ModelsPersist::Write(ModelsStoreEntry {
                                models: vec![AnyModel::Chat(test_model("dynamic", &value))],
                                ..ModelsStoreEntry::default()
                            })),
                            update: Some(Box::new(move || {
                                *state.lock() = update_value;
                            })),
                        })
                        .await?;
                    Ok(())
                }
            })),
            ..input("dynamic")
        }));

        let refresh_dynamic = || {
            let models = models.clone();
            tokio::spawn(async move {
                models
                    .refresh(ModelsRefreshOptions {
                        providers: Some(vec!["dynamic".to_owned()]),
                        ..ModelsRefreshOptions::default()
                    })
                    .await
            })
        };
        let first = refresh_dynamic();
        first_started.wait().await;
        let second = refresh_dynamic();
        second.await.unwrap();
        first.await.unwrap();
        finish_first.open();
        next_tick().await;

        assert_eq!(*state.lock(), "generation-2");
        let stored = store.read("dynamic", None).await.unwrap().unwrap();
        assert_eq!(
            stored.models.first().map(pi_durable_rs_ai::BaseModel::id),
            Some("generation-2")
        );
    }

    #[tokio::test]
    async fn passes_caller_signals_to_provider_auth_callbacks() {
        let controller = AbortController::new();
        let received: Arc<Mutex<Vec<AbortSignal>>> = Arc::default();
        let (on_login, on_check, on_resolve) =
            (received.clone(), received.clone(), received.clone());
        let api_key = ApiKeyAuth {
            name: "Signal auth".to_owned(),
            login: Some(Arc::new(move |interaction| {
                on_login.lock().push(interaction.signal.clone());
                async {
                    Ok(ApiKeyCredential {
                        key: Some("saved".to_owned()),
                        ..ApiKeyCredential::default()
                    })
                }
                .boxed()
            })),
            check: Some(Arc::new(move |input: ApiKeyAuthInput| {
                on_check.lock().push(input.signal.clone());
                async {
                    Ok(Some(AuthCheck {
                        source: None,
                        type_: AuthType::ApiKey,
                    }))
                }
                .boxed()
            })),
            resolve: Arc::new(move |input: ApiKeyAuthInput| {
                on_resolve.lock().push(input.signal.clone());
                async {
                    Ok(Some(AuthResult {
                        auth: ModelAuth {
                            api_key: Some("resolved".to_owned()),
                            ..ModelAuth::default()
                        },
                        ..AuthResult::default()
                    }))
                }
                .boxed()
            }),
        };
        let models = create_models(None);
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(api_key)),
            ..input("p1")
        }));

        let signal = controller.signal();
        models.check_auth("p1", with_signal(signal)).await.unwrap();
        models
            .get_auth(AuthTarget::Provider("p1"), overrides_with_signal(signal))
            .await
            .unwrap();
        models
            .login(
                "p1",
                AuthType::ApiKey,
                no_interaction(Some(signal.clone())),
                None,
            )
            .await
            .unwrap();

        let received = received.lock();
        assert_eq!(received.len(), 3);
        assert!(received.iter().all(|received| received.ptr_eq(signal)));
    }

    #[tokio::test]
    async fn stops_waiting_for_non_cooperative_auth_callbacks() {
        let check_started = Latch::default();
        let blocked_check = Latch::default();
        let resolve_started = Latch::default();
        let blocked_resolve = Latch::default();
        let (start_check, finish_check) = (check_started.clone(), blocked_check.clone());
        let (start_resolve, finish_resolve) = (resolve_started.clone(), blocked_resolve.clone());
        let models = create_models(None);
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(ApiKeyAuth {
                name: "Blocked auth".to_owned(),
                login: None,
                check: Some(Arc::new(move |_| {
                    let (start_check, blocked_check) = (start_check.clone(), blocked_check.clone());
                    async move {
                        start_check.open();
                        blocked_check.wait().await;
                        Ok(Some(AuthCheck {
                            source: None,
                            type_: AuthType::ApiKey,
                        }))
                    }
                    .boxed()
                })),
                resolve: Arc::new(move |_| {
                    let (start_resolve, blocked_resolve) =
                        (start_resolve.clone(), blocked_resolve.clone());
                    async move {
                        start_resolve.open();
                        blocked_resolve.wait().await;
                        Ok(Some(AuthResult {
                            auth: ModelAuth {
                                api_key: Some("key".to_owned()),
                                ..ModelAuth::default()
                            },
                            ..AuthResult::default()
                        }))
                    }
                    .boxed()
                }),
            })),
            ..input("p1")
        }));

        let available_controller = AbortController::new();
        let available = {
            let models = models.clone();
            let options = with_signal(available_controller.signal());
            tokio::spawn(async move { models.get_available(None, options).await })
        };
        check_started.wait().await;
        available_controller.abort(None);
        let error = available.await.unwrap().unwrap_err();
        assert!(is_abort_error(&error), "{error:?}");

        let auth_controller = AbortController::new();
        let auth = {
            let models = models.clone();
            let overrides = overrides_with_signal(auth_controller.signal());
            tokio::spawn(
                async move { models.get_auth(AuthTarget::Provider("p1"), overrides).await },
            )
        };
        resolve_started.wait().await;
        auth_controller.abort(None);
        let error = auth.await.unwrap().unwrap_err();
        assert!(is_abort_error(&error), "{error:?}");

        finish_check.open();
        finish_resolve.open();
    }

    #[tokio::test]
    async fn cancels_queued_credential_mutations_without_running_them_later() {
        let credentials = InMemoryCredentialStore::new();
        let first_blocked = Latch::default();
        let finish_first = first_blocked.clone();
        let second_ran = Arc::new(AtomicBool::new(false));
        let first = credentials.modify(
            "p1",
            Box::new(move |_| {
                async move {
                    first_blocked.wait().await;
                    Ok(Some(api_key("first")))
                }
                .boxed()
            }),
            AuthOperationOptions::default(),
        );
        let controller = AbortController::new();
        let ran = second_ran.clone();
        let second = credentials.modify(
            "p1",
            Box::new(move |_| {
                async move {
                    ran.store(true, Ordering::SeqCst);
                    Ok(Some(api_key("second")))
                }
                .boxed()
            }),
            with_signal(controller.signal()),
        );

        controller.abort(None);
        let error = second.await.unwrap_err();
        assert!(is_abort_error(&error), "{error:?}");
        finish_first.open();
        first.await.unwrap();
        next_tick().await;

        assert!(!second_ran.load(Ordering::SeqCst));
        assert_eq!(read(&credentials, "p1").await, Some(api_key("first")));
    }

    // Radius bug report 01a10855-43d8-7447-a710-2acf5ee0b2ee: refresh_token_invalidated after a cancelled refresh.
    #[tokio::test]
    async fn persists_an_oauth_refresh_that_started_before_the_request_was_cancelled() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        store(credentials.as_ref(), "p1", oauth("old", "old-refresh", 0.0)).await;
        let controller = AbortController::new();
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        let abort = controller.clone();
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(test_oauth_with_refresh(move |credential| {
                // The provider has rotated old-refresh by the time the request is cancelled.
                abort.abort(None);
                async move {
                    Ok(OAuthCredential {
                        access: "new".to_owned(),
                        refresh: "new-refresh".to_owned(),
                        expires: now() + 60_000.0,
                        ..credential
                    })
                }
            }))),
            ..input("p1")
        }));

        let error = models
            .get_auth(
                AuthTarget::Provider("p1"),
                overrides_with_signal(controller.signal()),
            )
            .await
            .unwrap_err();
        assert!(is_abort_error(&error), "{error:?}");
        wait_for(|| {
            let credentials = credentials.clone();
            async move {
                matches!(read(credentials.as_ref(), "p1").await,
                    Some(Credential::OAuth(credential)) if credential.refresh == "new-refresh")
            }
        })
        .await;
    }

    #[tokio::test]
    async fn resolves_auth_stored_credential_owns_the_provider_ambient_only_when_nothing_stored() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(ProviderAuth {
                api_key: Some(env_key_auth(Some("env-key"))),
                oauth: Some(test_oauth()),
            }),
            ..input("p1")
        }));
        let model = AnyModel::Chat(test_model("p1", "model-a"));
        let api_key_of = |resolution: Option<AuthResult>| {
            resolution.and_then(|resolution| resolution.auth.api_key)
        };

        // model and provider-id overloads resolve the same provider-scoped auth
        assert_eq!(
            api_key_of(
                models
                    .get_auth(AuthTarget::Model(&model), None)
                    .await
                    .unwrap()
            )
            .as_deref(),
            Some("env-key")
        );
        assert_eq!(
            api_key_of(
                models
                    .get_auth(AuthTarget::Provider("p1"), None)
                    .await
                    .unwrap()
            )
            .as_deref(),
            Some("env-key")
        );
        assert_eq!(
            api_key_of(
                models
                    .get_auth(
                        AuthTarget::Model(&model),
                        Some(AuthResolutionOverrides {
                            api_key: Some("explicit-key".to_owned()),
                            ..AuthResolutionOverrides::default()
                        })
                    )
                    .await
                    .unwrap()
            )
            .as_deref(),
            Some("explicit-key")
        );

        // stored oauth credential (persisted via the single write path): beats ambient env
        store(
            credentials.as_ref(),
            "p1",
            oauth("oauth-token", "r", now() + 10.0 * 60_000.0),
        )
        .await;
        let resolution = models
            .get_auth(AuthTarget::Provider("p1"), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resolution.auth.api_key.as_deref(), Some("oauth-token"));
        assert_eq!(resolution.source.as_deref(), Some("OAuth"));

        // stored api-key credential resolves through apiKey auth, beats env
        store(credentials.as_ref(), "p1", api_key("stored-key")).await;
        let api_key_resolution = models
            .get_auth(AuthTarget::Provider("p1"), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            api_key_resolution.auth.api_key.as_deref(),
            Some("stored-key")
        );
        assert_eq!(api_key_resolution.source.as_deref(), Some("stored"));
    }

    #[tokio::test]
    async fn checks_provider_auth_without_refreshing_oauth_and_filters_available_models() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let refreshes = Arc::new(AtomicUsize::new(0));
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(env_key_auth(Some("env-key")))),
            ..input("ambient")
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(env_key_auth(None))),
            ..input("missing")
        }));
        let counter = refreshes.clone();
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(test_oauth_with_refresh(move |credential| {
                counter.fetch_add(1, Ordering::SeqCst);
                async move { Ok(credential) }
            }))),
            ..input("oauth")
        }));
        store(
            credentials.as_ref(),
            "oauth",
            oauth("expired", "refresh", 0.0),
        )
        .await;

        let check = |provider_id: &'static str| {
            let models = models.clone();
            async move {
                models
                    .check_auth(provider_id, AuthOperationOptions::default())
                    .await
                    .unwrap()
            }
        };
        assert_eq!(
            check("ambient").await,
            Some(AuthCheck {
                source: Some("env".to_owned()),
                type_: AuthType::ApiKey,
            })
        );
        assert_eq!(check("missing").await, None);
        assert_eq!(
            check("oauth").await,
            Some(AuthCheck {
                source: Some("OAuth".to_owned()),
                type_: AuthType::OAuth,
            })
        );
        assert_eq!(refreshes.load(Ordering::SeqCst), 0);
        let providers = |models: Vec<Model>| -> Vec<String> {
            models.into_iter().map(|model| model.provider).collect()
        };
        assert_eq!(
            providers(
                models
                    .get_available(None, AuthOperationOptions::default())
                    .await
                    .unwrap()
            ),
            ["ambient", "oauth"]
        );
        assert_eq!(
            providers(
                models
                    .get_available(Some("ambient"), AuthOperationOptions::default())
                    .await
                    .unwrap()
            ),
            ["ambient"]
        );
    }

    // A second read inside the check could find an expired OAuth credential written after the first read and
    // refresh it.
    #[tokio::test]
    async fn checks_api_key_auth_with_the_credential_it_read_without_reading_it_again() {
        let stored = InMemoryCredentialStore::new();
        store(&stored, "both", oauth("expired", "refresh", 0.0)).await;
        let reads = Arc::new(AtomicUsize::new(0));
        let (read_base, list_base, modify_base, delete_base) = (
            stored.clone(),
            stored.clone(),
            stored.clone(),
            stored.clone(),
        );
        let counter = reads.clone();
        let credentials = FnCredentialStore {
            // The first read misses the OAuth credential, as when it is written between two reads.
            read: Box::new(move |provider_id| {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Ok(None);
                }
                read_base
                    .read(provider_id, AuthOperationOptions::default())
                    .now_or_never()
                    .expect("the in-memory store reads synchronously")
            }),
            list: Box::new(move || {
                list_base
                    .list(AuthOperationOptions::default())
                    .now_or_never()
                    .expect("the in-memory store lists synchronously")
            }),
            modify: Box::new(move |provider_id, f| {
                modify_base.modify(provider_id, f, AuthOperationOptions::default())
            }),
            delete: Box::new(move |provider_id| {
                delete_base.delete(provider_id, AuthOperationOptions::default())
            }),
        };
        let refreshes = Arc::new(AtomicUsize::new(0));
        let refresh_counter = refreshes.clone();
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(Arc::new(credentials)),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(ProviderAuth {
                api_key: Some(env_key_auth(Some("env-key"))),
                oauth: Some(test_oauth_with_refresh(move |credential| {
                    refresh_counter.fetch_add(1, Ordering::SeqCst);
                    async move { Ok(credential) }
                })),
            }),
            ..input("both")
        }));

        assert_eq!(
            models
                .check_auth("both", AuthOperationOptions::default())
                .await
                .unwrap(),
            Some(AuthCheck {
                source: Some("env".to_owned()),
                type_: AuthType::ApiKey,
            })
        );
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        assert_eq!(refreshes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn runs_provider_login_and_logout_through_the_credential_store() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let api_key_auth_with_login = ApiKeyAuth {
            login: Some(Arc::new(|_| {
                async {
                    Ok(ApiKeyCredential {
                        key: Some("logged-in".to_owned()),
                        ..ApiKeyCredential::default()
                    })
                }
                .boxed()
            })),
            ..env_key_auth(None)
        };
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(api_key_auth_with_login)),
            ..input("p1")
        }));

        let credential = models
            .login("p1", AuthType::ApiKey, no_interaction(None), None)
            .await
            .unwrap();
        assert_eq!(credential, api_key("logged-in"));
        assert_eq!(read(credentials.as_ref(), "p1").await, Some(credential));

        models
            .logout("p1", AuthOperationOptions::default())
            .await
            .unwrap();
        assert_eq!(read(credentials.as_ref(), "p1").await, None);
    }

    #[tokio::test]
    async fn forwards_the_apps_redirect_catcher_to_the_login_flow() {
        let requests = Arc::new(Mutex::new(Vec::<AuthRedirectAccepts>::new()));
        let seen = Arc::new(Mutex::new(Vec::<bool>::new()));
        let models = create_models(None);
        let login_seen = seen.clone();
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(OAuthAuth {
                login: Arc::new(move |interaction: ProviderAuthInteraction, _| {
                    let seen = login_seen.clone();
                    async move {
                        seen.lock().push(interaction.catch_redirect.is_some());
                        if let Some(catch_redirect) = &interaction.catch_redirect {
                            catch_redirect(AuthRedirectRequest {
                                accepts: AuthRedirectAccepts::Loopback { path: None },
                                state: None,
                                signal: interaction.signal.clone(),
                            })
                            .await?;
                        }
                        Ok(OAuthCredential {
                            access: "a".to_owned(),
                            refresh: "r".to_owned(),
                            expires: now() + 60_000.0,
                            ..OAuthCredential::default()
                        })
                    }
                    .boxed()
                }),
                ..test_oauth()
            })),
            ..input("p1")
        }));

        let recorded = requests.clone();
        let app = AuthInteraction {
            catch_redirect: Some(Arc::new(move |request: AuthRedirectRequest| {
                recorded.lock().push(request.accepts);
                async { Ok(None) }.boxed()
            })),
            ..no_interaction(None)
        };
        models
            .login("p1", AuthType::OAuth, app, None)
            .await
            .unwrap();
        models
            .login("p1", AuthType::OAuth, no_interaction(None), None)
            .await
            .unwrap();

        assert_eq!(
            *requests.lock(),
            [AuthRedirectAccepts::Loopback { path: None }]
        );
        assert_eq!(*seen.lock(), [true, false]);
    }

    #[tokio::test]
    async fn a_stored_credential_without_a_matching_handler_blocks_ambient_fallback() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        // provider has only apiKey auth, but an oauth credential is stored (stale config)
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(env_key_auth(Some("env-key")))),
            ..input("p1")
        }));
        store(credentials.as_ref(), "p1", oauth("a", "r", 0.0)).await;

        assert_eq!(
            models
                .get_auth(AuthTarget::Provider("p1"), None)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn refreshes_expired_oauth_credentials_and_persists_the_rotated_credential() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let oauth_handler = test_oauth_with_refresh(|credential| async move {
            Ok(OAuthCredential {
                access: "new-token".to_owned(),
                expires: now() + 60.0 * 60_000.0,
                ..credential
            })
        });
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(oauth_handler)),
            ..input("p1")
        }));
        store(credentials.as_ref(), "p1", oauth("old-token", "r", 0.0)).await;

        let resolution = models
            .get_auth(AuthTarget::Provider("p1"), None)
            .await
            .unwrap();
        assert_eq!(
            resolution
                .and_then(|resolution| resolution.auth.api_key)
                .as_deref(),
            Some("new-token")
        );
        assert_eq!(
            read_oauth(credentials.as_ref(), "p1").await.access,
            "new-token"
        );
    }

    /// A `refresh` that counts its calls and rotates the access token, for the next two cases.
    fn counting_refresh(calls: Arc<AtomicUsize>) -> OAuthAuth {
        test_oauth_with_refresh(move |credential| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move {
                Ok(OAuthCredential {
                    access: "new-token".to_owned(),
                    expires: now() + 60.0 * 60_000.0,
                    ..credential
                })
            }
        })
    }

    #[tokio::test]
    async fn refreshes_oauth_credentials_with_less_than_five_minutes_remaining() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let refresh = Arc::new(AtomicUsize::new(0));
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(counting_refresh(refresh.clone()))),
            ..input("p1")
        }));
        store(
            credentials.as_ref(),
            "p1",
            oauth("old-token", "r", now() + 60_000.0),
        )
        .await;

        assert_eq!(
            models
                .get_auth(AuthTarget::Provider("p1"), None)
                .await
                .unwrap()
                .and_then(|resolution| resolution.auth.api_key)
                .as_deref(),
            Some("new-token")
        );
        assert_eq!(refresh.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn honors_a_caller_s_longer_oauth_minimum_validity() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let refresh = Arc::new(AtomicUsize::new(0));
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(counting_refresh(refresh.clone()))),
            ..input("p1")
        }));
        store(
            credentials.as_ref(),
            "p1",
            oauth("old-token", "r", now() + 10.0 * 60_000.0),
        )
        .await;

        assert_eq!(
            models
                .get_auth(
                    AuthTarget::Provider("p1"),
                    Some(AuthResolutionOverrides {
                        min_oauth_validity_ms: Some(30.0 * 60_000.0),
                        ..AuthResolutionOverrides::default()
                    })
                )
                .await
                .unwrap()
                .and_then(|resolution| resolution.auth.api_key)
                .as_deref(),
            Some("new-token")
        );
        assert_eq!(refresh.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn rejects_with_code_oauth_when_refresh_fails_preserving_the_stored_credential() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        let oauth_handler = test_oauth_with_refresh(|_| async { Err(auth_error("invalid_grant")) });
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(oauth_handler)),
            ..input("p1")
        }));
        store(credentials.as_ref(), "p1", oauth("old", "r", 0.0)).await;

        let error = models
            .get_auth(AuthTarget::Provider("p1"), None)
            .await
            .unwrap_err();
        assert_eq!(models_error_code(&error), Some(ModelsErrorCode::Oauth));
        // credential preserved for retry / re-login
        assert_eq!(read_oauth(credentials.as_ref(), "p1").await.access, "old");
    }

    #[tokio::test]
    async fn serializes_concurrent_oauth_refreshes_through_store_modify_no_double_refresh() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        store(credentials.as_ref(), "p1", oauth("old", "r1", 0.0)).await;

        let refreshes = Arc::new(AtomicUsize::new(0));
        let counter = refreshes.clone();
        let oauth_handler = test_oauth_with_refresh(move |_| {
            let refreshes = counter.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Ok(OAuthCredential {
                    access: format!("new-{refreshes}"),
                    refresh: "r2".to_owned(),
                    expires: now() + 60.0 * 60_000.0,
                    ..OAuthCredential::default()
                })
            }
        });
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(oauth_handler)),
            ..input("p1")
        }));
        let model = test_model("p1", "model-a");

        let (a, b) = futures::join!(
            models.get_auth(AuthTarget::Provider(&model.provider), None),
            models.get_auth(AuthTarget::Provider(&model.provider), None)
        );
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        assert_eq!(
            a.unwrap()
                .and_then(|resolution| resolution.auth.api_key)
                .as_deref(),
            Some("new-1")
        );
        assert_eq!(
            b.unwrap()
                .and_then(|resolution| resolution.auth.api_key)
                .as_deref(),
            Some("new-1")
        );
    }

    #[tokio::test]
    async fn valid_oauth_tokens_resolve_without_touching_modify() {
        let modifies = Arc::new(AtomicUsize::new(0));
        let base = InMemoryCredentialStore::new();
        let (read_base, list_base, modify_base, delete_base) =
            (base.clone(), base.clone(), base.clone(), base.clone());
        let counter = modifies.clone();
        let credentials = FnCredentialStore {
            read: Box::new(move |provider_id| {
                // The in-memory store reads synchronously; `now_or_never` takes its value.
                read_base
                    .read(provider_id, AuthOperationOptions::default())
                    .now_or_never()
                    .expect("the in-memory store reads synchronously")
            }),
            list: Box::new(move || {
                list_base
                    .list(AuthOperationOptions::default())
                    .now_or_never()
                    .expect("the in-memory store lists synchronously")
            }),
            modify: Box::new(move |provider_id, f| {
                counter.fetch_add(1, Ordering::SeqCst);
                modify_base.modify(provider_id, f, AuthOperationOptions::default())
            }),
            delete: Box::new(move |provider_id| {
                delete_base.delete(provider_id, AuthOperationOptions::default())
            }),
        };
        store(&base, "p1", oauth("valid", "r", now() + 10.0 * 60_000.0)).await;
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(Arc::new(credentials)),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(test_oauth())),
            ..input("p1")
        }));

        assert_eq!(
            models
                .get_auth(AuthTarget::Provider("p1"), None)
                .await
                .unwrap()
                .and_then(|resolution| resolution.auth.api_key)
                .as_deref(),
            Some("valid")
        );
        assert_eq!(modifies.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn wraps_credential_store_failures_in_modelserror() {
        // read failure
        let read_failing = FnCredentialStore {
            read: Box::new(|_| Err(auth_error("disk on fire"))),
            list: Box::new(|| Ok(Vec::new())),
            modify: Box::new(|_, _| async { Ok(None) }.boxed()),
            delete: Box::new(|_| async { Ok(()) }.boxed()),
        };
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(Arc::new(read_failing)),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(env_key_auth(Some("env-key")))),
            ..input("p1")
        }));
        let error = models
            .get_auth(AuthTarget::Provider("p1"), None)
            .await
            .unwrap_err();
        assert_eq!(models_error_code(&error), Some(ModelsErrorCode::Auth));

        // modify failure during refresh
        let modify_failing = FnCredentialStore {
            read: Box::new(|_| Ok(Some(oauth("old", "r", 0.0)))),
            list: Box::new(|| {
                Ok(vec![CredentialInfo {
                    provider_id: "p1".to_owned(),
                    type_: CredentialType::OAuth,
                }])
            }),
            modify: Box::new(|_, _| async { Err(auth_error("disk on fire")) }.boxed()),
            delete: Box::new(|_| async { Ok(()) }.boxed()),
        };
        let oauth_models = create_models(Some(CreateModelsOptions {
            credentials: Some(Arc::new(modify_failing)),
            ..CreateModelsOptions::default()
        }));
        oauth_models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(test_oauth())),
            ..input("p1")
        }));
        let error = oauth_models
            .get_auth(AuthTarget::Provider("p1"), None)
            .await
            .unwrap_err();
        assert_eq!(models_error_code(&error), Some(ModelsErrorCode::Auth));
    }

    #[tokio::test]
    async fn keeps_the_underlying_reason_in_wrapped_oauth_refresh_errors() {
        let credentials = Arc::new(InMemoryCredentialStore::new());
        store(credentials.as_ref(), "p1", oauth("old", "r", 0.0)).await;
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(oauth_auth(test_oauth_with_refresh(|_| async {
                Err(auth_error("token refresh failed (400): invalid_grant"))
            }))),
            ..input("p1")
        }));

        let error = models
            .get_auth(AuthTarget::Provider("p1"), None)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("OAuth refresh failed for p1: token refresh failed (400): invalid_grant"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn wraps_api_key_auth_failures_in_modelserror() {
        let failing = ApiKeyAuth {
            name: "Failing".to_owned(),
            login: None,
            check: None,
            resolve: Arc::new(|_| async { Err(auth_error("nope")) }.boxed()),
        };
        let models = create_models(None);
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(failing)),
            ..input("p1")
        }));
        let error = models
            .get_auth(AuthTarget::Provider("p1"), None)
            .await
            .unwrap_err();
        assert_eq!(models_error_code(&error), Some(ModelsErrorCode::Auth));
    }

    #[tokio::test]
    async fn uses_explicit_request_api_key_and_env_during_provider_auth_resolution() {
        let calls: Calls = Arc::default();
        let api_key = ApiKeyAuth {
            name: "Scoped".to_owned(),
            login: None,
            check: None,
            resolve: Arc::new(|input: ApiKeyAuthInput| {
                async move {
                    let account = match input
                        .credential
                        .as_ref()
                        .and_then(|credential| credential.env.as_ref())
                        .and_then(|env| env.get("ACCOUNT_ID"))
                    {
                        Some(account) => Some(account.clone()),
                        None => input.ctx.env("ACCOUNT_ID").await,
                    };
                    let (Some(key), Some(account)) = (
                        input.credential.and_then(|credential| credential.key),
                        account,
                    ) else {
                        return Ok(None);
                    };
                    Ok(Some(AuthResult {
                        auth: ModelAuth {
                            api_key: Some(key),
                            base_url: Some(format!("https://example.test/{account}")),
                            ..ModelAuth::default()
                        },
                        env: Some(ProviderEnv::from([("ACCOUNT_ID".to_owned(), account)])),
                        source: None,
                    }))
                }
                .boxed()
            }),
        };
        let models = create_models(None);
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(api_key)),
            calls: Some(calls.clone()),
            ..input("p1")
        }));
        let model = test_model("p1", "model-a");

        let mut options = ModelsSimpleStreamOptions::default();
        options.api_key = Some("explicit-key".to_owned());
        options.env = Some(ProviderEnv::from([(
            "ACCOUNT_ID".to_owned(),
            "acct".to_owned(),
        )]));
        models
            .complete_simple(&model, &context(), Some(options))
            .await;

        let calls = calls.lock();
        assert_eq!(calls[0].model.base_url, "https://example.test/acct");
        let options = calls[0].options.as_ref().unwrap();
        assert_eq!(options.api_key.as_deref(), Some("explicit-key"));
        assert_eq!(
            options.env,
            Some(ProviderEnv::from([(
                "ACCOUNT_ID".to_owned(),
                "acct".to_owned()
            )]))
        );
    }

    #[tokio::test]
    async fn merges_resolved_auth_into_stream_options_explicit_options_win_per_field() {
        let calls: Calls = Arc::default();
        let api_key = ApiKeyAuth {
            name: "Test".to_owned(),
            login: None,
            check: None,
            resolve: Arc::new(|_| {
                async {
                    Ok(Some(AuthResult {
                        auth: ModelAuth {
                            api_key: Some("resolved-key".to_owned()),
                            headers: Some(ProviderHeaders::from([
                                (
                                    "Authorization".to_owned(),
                                    Some("Bearer resolved-key".to_owned()),
                                ),
                                ("x-a".to_owned(), Some("auth".to_owned())),
                                ("x-b".to_owned(), Some("auth".to_owned())),
                            ])),
                            base_url: Some("https://auth.test/v1".to_owned()),
                        },
                        ..AuthResult::default()
                    }))
                }
                .boxed()
            }),
        };
        let models = create_models(None);
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(api_key)),
            calls: Some(calls.clone()),
            ..input("p1")
        }));
        let model = test_model("p1", "model-a");

        let mut options = ModelsSimpleStreamOptions::default();
        options.api_key = Some("explicit-key".to_owned());
        options.headers = Some(ProviderHeaders::from([
            (
                "authorization".to_owned(),
                Some("Explicit token".to_owned()),
            ),
            ("x-b".to_owned(), Some("explicit".to_owned())),
        ]));
        let result = models
            .complete_simple(&model, &context(), Some(options))
            .await;
        assert_eq!(result.stop_reason, StopReason::Stop);
        {
            let calls = calls.lock();
            assert_eq!(calls.len(), 1);
            let options = calls[0].options.as_ref().unwrap();
            assert_eq!(options.api_key.as_deref(), Some("explicit-key"));
            assert_eq!(
                sorted_headers(options.headers.as_ref().unwrap()),
                header_list(&[
                    ("authorization", "Explicit token"),
                    ("x-a", "auth"),
                    ("x-b", "explicit")
                ])
            );
            assert_eq!(calls[0].model.base_url, "https://auth.test/v1");
        }

        // without explicit options, resolved auth applies
        let result2 = models.complete_simple(&model, &context(), None).await;
        assert_eq!(result2.stop_reason, StopReason::Stop);
        assert_eq!(
            calls.lock()[1].options.as_ref().unwrap().api_key.as_deref(),
            Some("resolved-key")
        );
    }

    #[tokio::test]
    async fn adds_model_headers_only_for_model_auth_and_transforms_assembled_headers_once() {
        let calls: Calls = Arc::default();
        let models = create_models(None);
        models.set_provider(test_provider(TestProviderInput {
            auth: Some(api_key_auth(env_key_auth(Some("key")))),
            calls: Some(calls.clone()),
            ..input("p1")
        }));
        let mut model = test_model("p1", "model-a");
        model.headers = Some(
            [("x-model", "model"), ("x-shared", "model")]
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
        );
        let any_model = AnyModel::Chat(model.clone());

        assert_eq!(
            models
                .get_auth(AuthTarget::Provider("p1"), None)
                .await
                .unwrap()
                .unwrap()
                .auth
                .headers,
            None
        );
        assert_eq!(
            sorted_headers(
                &models
                    .get_auth(AuthTarget::Model(&any_model), None)
                    .await
                    .unwrap()
                    .unwrap()
                    .auth
                    .headers
                    .unwrap()
            ),
            header_list(&[("x-model", "model"), ("x-shared", "model")])
        );

        let transforms = Arc::new(AtomicUsize::new(0));
        let transformed_inputs: Arc<Mutex<Vec<ProviderHeaders>>> = Arc::default();
        let mut options = ModelsSimpleStreamOptions::default();
        options.headers = Some(ProviderHeaders::from([
            ("x-explicit".to_owned(), Some("explicit".to_owned())),
            ("X-Shared".to_owned(), Some("explicit".to_owned())),
        ]));
        let (counter, record) = (transforms.clone(), transformed_inputs.clone());
        options.transforms.transform_headers = Some(Arc::new(move |headers: ProviderHeaders| {
            counter.fetch_add(1, Ordering::SeqCst);
            record.lock().push(headers.clone());
            let mut headers = headers;
            headers.insert("x-transformed".to_owned(), Some("yes".to_owned()));
            async move { headers }.boxed()
        }));
        models
            .complete_simple(&model, &context(), Some(options))
            .await;

        assert_eq!(transforms.load(Ordering::SeqCst), 1);
        assert_eq!(
            sorted_headers(&transformed_inputs.lock()[0]),
            header_list(&[
                ("x-model", "model"),
                ("x-explicit", "explicit"),
                ("X-Shared", "explicit")
            ])
        );
        assert_eq!(
            sorted_headers(
                calls.lock()[0]
                    .options
                    .as_ref()
                    .unwrap()
                    .headers
                    .as_ref()
                    .unwrap()
            ),
            header_list(&[
                ("x-model", "model"),
                ("x-explicit", "explicit"),
                ("X-Shared", "explicit"),
                ("x-transformed", "yes"),
            ])
        );
    }

    #[tokio::test]
    async fn produces_an_error_stream_for_unknown_providers_instead_of_throwing() {
        let models = create_models(None);
        let result = models
            .complete_simple(&test_model("ghost", "model-a"), &context(), None)
            .await;
        assert_eq!(result.stop_reason, StopReason::Error);
        assert!(
            result
                .error_message
                .as_deref()
                .unwrap_or_default()
                .contains("Unknown provider: ghost")
        );
    }

    #[tokio::test]
    async fn streams_through_the_provider() {
        let models = create_models(None);
        models.set_provider(test_provider(input("p1")));
        let model = test_model("p1", "model-a");

        let mut events: Vec<&'static str> = Vec::new();
        let stream = models.stream_simple(&model, &context(), None);
        let mut iterator = stream.iter();
        while let Some(event) = iterator.next().await {
            events.push(match event {
                AssistantMessageEvent::Start { .. } => "start",
                AssistantMessageEvent::Done { .. } => "done",
                _ => "other",
            });
        }
        assert_eq!(events, ["start", "done"]);
        let message = stream.result().await;
        assert_eq!(message.stop_reason, StopReason::Stop);
    }
}
