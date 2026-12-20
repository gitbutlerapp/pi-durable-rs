//! [`FetchSpy`] stubs fetch through pi-ai's `stub_global_fetch`, which serializes the cases that stub it, and records
//! each request's URL and headers. The stub guard's drop at the end of each case restores fetch.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use serde_json::{Value, json};

use pi_durable_rs_ai::auth::types::{
    ApiKeyAuth, ApiKeyCredential, AuthResult, Credential, ProviderAuth,
};
use pi_durable_rs_ai::models::{
    CreateProviderOptions, ModelsPersist, ModelsPublication, Provider, ProviderApi,
    RefreshModelsContext, create_provider,
};
use pi_durable_rs_ai::models_store::{InMemoryModelsStore, ModelsStore, ModelsStoreEntry};
use pi_durable_rs_ai::types::{
    AnyModel, AssistantMessageEventStream, BaseModel, GlobalFetchStub, Model, ProviderError,
    ProviderStreams, stub_global_fetch,
};
use pi_durable_rs_js::abort::{AbortController, AbortSignal};

fn never_aborted_signal() -> AbortSignal {
    AbortController::new().signal().clone()
}

fn model_json(id: &str) -> Value {
    json!({
        "id": id,
        "name": id,
        "api": "openai-completions",
        "provider": "test-provider",
        "baseUrl": "https://example.test/v1",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 1000,
        "maxTokens": 100,
    })
}

fn model(id: &str) -> Model {
    pi_durable_rs_js::from_value(model_json(id)).unwrap()
}

fn any_model(value: Value) -> AnyModel {
    pi_durable_rs_js::from_value(value).unwrap()
}

/// `stream` and `streamSimple` that throw "not used".
fn unused_streams() -> ProviderApi {
    ProviderApi::Single(ProviderStreams {
        stream: Arc::new(|_, _, _| panic!("not used")),
        stream_simple: Arc::new(|_, _, _| -> AssistantMessageEventStream { panic!("not used") }),
        fetch_deferred: None,
        cancel_deferred: None,
    })
}

fn builtin_provider() -> Provider {
    create_provider(CreateProviderOptions {
        id: "test-provider".into(),
        auth: ProviderAuth {
            api_key: Some(ApiKeyAuth {
                name: "Test".into(),
                login: None,
                check: None,
                resolve: Arc::new(|_| async { Ok(Some(AuthResult::default())) }.boxed()),
            }),
            oauth: None,
        },
        models: vec![AnyModel::Chat(model("static"))],
        api: Some(unused_streams()),
        ..CreateProviderOptions::default()
    })
    .unwrap()
}

fn test_provider(local_generated_at: Option<f64>) -> Provider {
    pi_durable_rs_coding_agent::core::remote_catalog_provider::with_remote_catalog(
        builtin_provider(),
        Some("https://pi.dev"),
        local_generated_at,
    )
}

/// The overrides `refreshProvider` takes.
#[derive(Default)]
struct RefreshOverrides {
    allow_network: Option<bool>,
    force: Option<bool>,
    signal: Option<AbortSignal>,
}

async fn refresh_provider(
    provider: &Provider,
    store: &Arc<InMemoryModelsStore>,
    overrides: RefreshOverrides,
) -> Result<(), ProviderError> {
    let publish = {
        let store = store.clone();
        let provider_id = provider.id.clone();
        Arc::new(
            move |publication: ModelsPublication| -> BoxFuture<'static, Result<bool, ProviderError>> {
                let store = store.clone();
                let provider_id = provider_id.clone();
                async move {
                    match publication.persist {
                        Some(ModelsPersist::Delete) => store.delete(&provider_id, None).await?,
                        Some(ModelsPersist::Write(entry)) => {
                            store.write(&provider_id, &entry, None).await?
                        }
                        None => {}
                    }
                    if let Some(update) = publication.update {
                        update();
                    }
                    Ok(true)
                }
                .boxed()
            },
        )
    };
    let Some(refresh_models) = &provider.refresh_models else {
        return Ok(());
    };
    refresh_models(RefreshModelsContext {
        credential: Some(Credential::ApiKey(ApiKeyCredential::default())),
        stored: store.read(&provider.id, None).await?,
        publish,
        allow_network: overrides.allow_network.unwrap_or(true),
        force: overrides.force,
        signal: overrides.signal.unwrap_or_else(never_aborted_signal),
        base_url: None,
    })
    .await
}

/// `new Response(body, { status, headers })`.
fn response(
    status: u16,
    headers: &[(&str, &str)],
    body: impl Into<reqwest::Body>,
) -> reqwest::Response {
    let mut builder = http::Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    reqwest::Response::from(builder.body(body.into()).unwrap())
}

fn json_response(body: Value, headers: &[(&str, &str)]) -> reqwest::Response {
    response(200, headers, pi_durable_rs_js::stringify(&body))
}

const JSON_CONTENT_TYPE: (&str, &str) = ("content-type", "application/json");

/// The URL and headers of one fetch call.
struct FetchCall {
    url: String,
    headers: reqwest::header::HeaderMap,
}

/// Stubs fetch with `respond`, which gets the call's index.
struct FetchSpy {
    calls: Arc<Mutex<Vec<FetchCall>>>,
    _stub: GlobalFetchStub,
}

impl FetchSpy {
    fn install(
        respond: impl Fn(usize) -> BoxFuture<'static, reqwest::Response> + Send + Sync + 'static,
    ) -> Self {
        let calls: Arc<Mutex<Vec<FetchCall>>> = Arc::default();
        let recorded = calls.clone();
        let stub = stub_global_fetch(Arc::new(move |request: reqwest::Request| {
            let index = {
                let mut calls = recorded.lock();
                calls.push(FetchCall {
                    url: request.url().to_string(),
                    headers: request.headers().clone(),
                });
                calls.len() - 1
            };
            let response = respond(index);
            async move { Ok(response.await) }.boxed()
        }));
        Self { calls, _stub: stub }
    }

    /// `mockImplementation(async () => responses.shift())`.
    fn responses(responses: Vec<reqwest::Response>) -> Self {
        let responses = Arc::new(Mutex::new(std::collections::VecDeque::from(responses)));
        Self::install(move |_| {
            let response = responses.lock().pop_front().expect("no response left");
            async move { response }.boxed()
        })
    }

    /// `mockImplementation(async () => <a new response each call>)` or `mockResolvedValue`.
    fn always(make: impl Fn() -> reqwest::Response + Send + Sync + 'static) -> Self {
        Self::install(move |_| {
            let response = make();
            async move { response }.boxed()
        })
    }

    fn call_count(&self) -> usize {
        self.calls.lock().len()
    }

    fn url(&self, index: usize) -> String {
        self.calls.lock()[index].url.clone()
    }

    fn header(&self, index: usize, name: &str) -> Option<String> {
        self.calls.lock()[index]
            .headers
            .get(name)
            .map(|value| value.to_str().unwrap().to_owned())
    }
}

fn ids_of<M: BaseModel>(models: &[M]) -> Vec<String> {
    models.iter().map(|model| model.id().to_owned()).collect()
}

fn get_model_ids(provider: &Provider) -> Vec<String> {
    ids_of(&(provider.get_models)().unwrap())
}

fn stored_ids(entry: &Option<ModelsStoreEntry>) -> Option<Vec<String>> {
    entry.as_ref().map(|entry| ids_of(&entry.models))
}

/// `new Date(ms).toUTCString()`.
fn to_utc_string(ms: f64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

/// `Date.parse` of an ISO or HTTP date.
fn date_parse(text: &str) -> f64 {
    chrono::DateTime::parse_from_rfc3339(text)
        .or_else(|_| chrono::DateTime::parse_from_rfc2822(text))
        .unwrap()
        .timestamp_millis() as f64
}

mod remote_catalog_provider {
    use super::*;

    use pi_durable_rs_ai::auth::credential_store::InMemoryCredentialStore;
    use pi_durable_rs_ai::auth::types::CredentialStore;
    use pi_durable_rs_ai::auth::types::{
        AuthOperationOptions, ModelAuth, OAuthAuth, OAuthCredential,
    };
    use pi_durable_rs_ai::models::{
        CreateModelsOptions, Models, ModelsRefreshOptions, MutableModels, create_models,
    };
    use pi_durable_rs_ai::types::ModelType;
    use pi_durable_rs_coding_agent::config::VERSION;
    use pi_durable_rs_coding_agent::core::model_runtime::{
        CreateModelRuntimeOptions, ModelRuntime,
    };
    use pi_durable_rs_coding_agent::core::remote_catalog_provider::{
        REMOTE_CATALOG_MODEL_TYPES, with_remote_catalog,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn parses_keyed_catalogs_sends_version_headers_observes_the_refresh_ttl_and_supports_forced_refreshes()
     {
        let fetch_spy = FetchSpy::always(|| {
            json_response(
                json!({ "dynamic": model_json("dynamic") }),
                &[JSON_CONTENT_TYPE],
            )
        });
        let provider = test_provider(None);
        let store = Arc::new(InMemoryModelsStore::new());
        refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap();
        refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap();
        refresh_provider(
            &provider,
            &store,
            RefreshOverrides {
                force: Some(true),
                ..RefreshOverrides::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(get_model_ids(&provider), ["static", "dynamic"]);
        assert_eq!(
            stored_ids(&store.read(&provider.id, None).await.unwrap()),
            Some(vec!["dynamic".to_owned()])
        );
        assert_eq!(fetch_spy.call_count(), 2);
        assert!(
            fetch_spy
                .header(0, "User-Agent")
                .unwrap()
                .contains(&format!("pi/{VERSION}"))
        );
        let requested = reqwest::Url::parse(&fetch_spy.url(0)).unwrap();
        assert_eq!(requested.path(), "/api/models/providers/test-provider");
        let types = requested
            .query_pairs()
            .find(|(name, _)| name == "types")
            .map(|(_, value)| value.into_owned());
        let expected = REMOTE_CATALOG_MODEL_TYPES
            .iter()
            .map(|r#type| match r#type {
                ModelType::Chat => "chat",
                ModelType::Image => "image",
                ModelType::Classifier => "classifier",
            })
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(types, Some(expected));
    }

    #[tokio::test]
    async fn overlays_image_and_classifier_models_and_drops_unknown_model_types() {
        let mut chat = model_json("chat");
        chat["type"] = json!("chat");
        let mut clip = model_json("clip");
        clip["type"] = json!("video");
        let body = json!({
            "chat": chat,
            "flux": {
                "type": "image",
                "id": "flux",
                "name": "FLUX",
                "api": "openrouter-chat-images",
                "provider": "test-provider",
                "baseUrl": "https://example.test/v1",
                "input": ["text"],
                "output": ["image"],
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            },
            "jev": {
                "type": "classifier",
                "id": "jev",
                "name": "Jev",
                "api": "typesafe-system-one",
                "provider": "test-provider",
                "baseUrl": "https://example.test/v1",
                "input": ["text"],
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                "contextWindow": 64000,
            },
            "clip": clip,
        });
        let _fetch_spy =
            FetchSpy::always(move || json_response(body.clone(), &[JSON_CONTENT_TYPE]));
        let provider = test_provider(None);
        let store = Arc::new(InMemoryModelsStore::new());
        refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap();

        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(store.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(provider.clone());
        assert_eq!(
            ids_of(&models.get_all_models(Some("test-provider"))),
            ["static", "chat", "flux", "jev"]
        );
        assert_eq!(
            models
                .get_model_of_type(ModelType::Image, "test-provider", "flux")
                .map(|model| model.model_type()),
            Some(ModelType::Image)
        );
        assert_eq!(
            models
                .get_model_of_type(ModelType::Classifier, "test-provider", "jev")
                .map(|model| model.model_type()),
            Some(ModelType::Classifier)
        );
        assert_eq!(models.get_model("test-provider", "flux"), None);
        let stored = store.read(&provider.id, None).await.unwrap();
        assert_eq!(
            stored_ids(&stored),
            Some(vec!["chat".to_owned(), "flux".to_owned(), "jev".to_owned()])
        );
    }

    #[tokio::test]
    async fn prefers_the_newer_of_the_generated_and_remote_catalogs() {
        let local_generated_at = date_parse("2026-07-23T10:00:00.000Z");
        let newer_header = to_utc_string(local_generated_at + 60_000.0);
        let older_header = to_utc_string(local_generated_at - 60_000.0);
        let _fetch_spy = FetchSpy::responses(vec![
            json_response(
                json!({ "old": model_json("old") }),
                &[("last-modified", &older_header)],
            ),
            json_response(
                json!({ "newer": model_json("newer") }),
                &[("last-modified", &newer_header)],
            ),
        ]);
        let provider = test_provider(Some(local_generated_at));
        let store = Arc::new(InMemoryModelsStore::new());

        refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap();
        assert_eq!(get_model_ids(&provider), ["static"]);

        refresh_provider(
            &provider,
            &store,
            RefreshOverrides {
                force: Some(true),
                ..RefreshOverrides::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(get_model_ids(&provider), ["static", "newer"]);
        assert_eq!(
            store
                .read(&provider.id, None)
                .await
                .unwrap()
                .and_then(|entry| entry.last_modified),
            Some(date_parse(&newer_header))
        );
    }

    #[tokio::test]
    async fn revalidates_a_stored_catalog_with_its_etag_and_keeps_the_overlay_on_304() {
        let fetch_spy = FetchSpy::responses(vec![
            json_response(
                json!({ "dynamic": model_json("dynamic") }),
                &[JSON_CONTENT_TYPE, ("etag", "\"catalog-1\"")],
            ),
            response(304, &[("etag", "\"catalog-1\"")], ""),
        ]);
        let provider = test_provider(None);
        let store = Arc::new(InMemoryModelsStore::new());

        refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap();
        assert_eq!(fetch_spy.header(0, "if-none-match"), None);
        assert_eq!(
            store
                .read(&provider.id, None)
                .await
                .unwrap()
                .and_then(|entry| entry.etag),
            Some("\"catalog-1\"".to_owned())
        );

        let checked_at = store
            .read(&provider.id, None)
            .await
            .unwrap()
            .and_then(|entry| entry.checked_at);
        refresh_provider(
            &provider,
            &store,
            RefreshOverrides {
                force: Some(true),
                ..RefreshOverrides::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(
            fetch_spy.header(1, "if-none-match"),
            Some("\"catalog-1\"".to_owned())
        );
        assert_eq!(get_model_ids(&provider), ["static", "dynamic"]);
        let stored = store.read(&provider.id, None).await.unwrap();
        assert_eq!(stored_ids(&stored), Some(vec!["dynamic".to_owned()]));
        let stored = stored.unwrap();
        assert_eq!(stored.etag.as_deref(), Some("\"catalog-1\""));
        assert!(stored.checked_at.unwrap() >= checked_at.unwrap_or(0.0));
    }

    #[tokio::test]
    async fn drops_a_stale_etag_when_the_overlay_becomes_unavailable() {
        let _fetch_spy = FetchSpy::responses(vec![
            json_response(
                json!({ "dynamic": model_json("dynamic") }),
                &[JSON_CONTENT_TYPE, ("etag", "\"catalog-1\"")],
            ),
            response(501, &[], "not implemented"),
        ]);
        let provider = test_provider(None);
        let store = Arc::new(InMemoryModelsStore::new());

        refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap();
        refresh_provider(
            &provider,
            &store,
            RefreshOverrides {
                force: Some(true),
                ..RefreshOverrides::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(
            store
                .read(&provider.id, None)
                .await
                .unwrap()
                .and_then(|entry| entry.etag),
            None
        );
    }

    #[tokio::test]
    async fn keeps_the_etag_and_overlay_after_a_transient_failure() {
        let fetch_spy = FetchSpy::responses(vec![
            json_response(
                json!({ "dynamic": model_json("dynamic") }),
                &[JSON_CONTENT_TYPE, ("etag", "\"catalog-1\"")],
            ),
            response(429, &[], "rate limited"),
            response(429, &[], "rate limited"),
            response(429, &[], "rate limited"),
            response(304, &[("etag", "\"catalog-1\"")], ""),
        ]);
        let provider = test_provider(None);
        let store = Arc::new(InMemoryModelsStore::new());

        refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap();
        let error = refresh_provider(
            &provider,
            &store,
            RefreshOverrides {
                force: Some(true),
                ..RefreshOverrides::default()
            },
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("429"), "{error}");

        let stored = store.read(&provider.id, None).await.unwrap();
        assert_eq!(
            stored.as_ref().and_then(|entry| entry.etag.as_deref()),
            Some("\"catalog-1\"")
        );
        assert_eq!(stored_ids(&stored), Some(vec!["dynamic".to_owned()]));

        refresh_provider(
            &provider,
            &store,
            RefreshOverrides {
                force: Some(true),
                ..RefreshOverrides::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            fetch_spy.header(4, "if-none-match"),
            Some("\"catalog-1\"".to_owned())
        );
        assert_eq!(get_model_ids(&provider), ["static", "dynamic"]);
    }

    #[test]
    fn keeps_the_providers_recommended_model() {
        let provider = with_remote_catalog(
            Provider {
                get_default_model_id: Some(Arc::new(|| Ok(Some("static".to_owned())))),
                ..builtin_provider()
            },
            Some("https://pi.dev"),
            None,
        );

        let get_default_model_id = provider.get_default_model_id.expect("a getter");
        assert_eq!(get_default_model_id().unwrap().as_deref(), Some("static"));
    }

    #[tokio::test]
    async fn keeps_a_discovered_model_available_when_the_next_scoped_catalog_request_times_out() {
        let runtime = ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(Arc::new(InMemoryCredentialStore::new())),
            models_store: Some(Arc::new(InMemoryModelsStore::new())),
            models_path: Some(None),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap();
        runtime
            .set_runtime_api_key("anthropic", "test-key", AuthOperationOptions::default())
            .await
            .unwrap();
        let mut discovered = model("remote-only");
        discovered.provider = "anthropic".into();
        let options = || ModelsRefreshOptions {
            providers: Some(vec![discovered.provider.clone()]),
            allow_network: Some(true),
            force: Some(true),
            ..ModelsRefreshOptions::default()
        };
        let controller = AbortController::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let _stub = stub_global_fetch({
            let discovered = discovered.clone();
            let controller = controller.clone();
            let calls = calls.clone();
            Arc::new(move |_| {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    let response = json_response(
                        json!([discovered]),
                        &[(
                            "last-modified",
                            &to_utc_string(date_parse("2100-01-01T00:00:00Z")),
                        )],
                    );
                    return async move { Ok(response) }.boxed();
                }
                controller.abort(None);
                async { Err("Catalog timeout".into()) }.boxed()
            })
        });

        assert_eq!(
            runtime.get_model(&discovered.provider, &discovered.id),
            None
        );
        assert!(runtime.refresh(options()).await.errors.is_empty());
        assert!(runtime.get_available_snapshot().contains(&discovered));

        let result = runtime
            .refresh(ModelsRefreshOptions {
                signal: Some(controller.signal().clone()),
                ..options()
            })
            .await;
        assert!(result.aborted);
        assert_eq!(
            runtime.get_model(&discovered.provider, &discovered.id),
            Some(discovered.clone())
        );
        assert!(runtime.get_available_snapshot().contains(&discovered));
    }

    #[tokio::test]
    async fn lets_a_newer_catalog_request_bypass_a_stalled_older_request_without_stale_publication()
    {
        let (mark_first_started, first_started) = oneshot::channel::<()>();
        let (finish_first, first_response) = oneshot::channel::<reqwest::Response>();
        let mark_first_started = Mutex::new(Some(mark_first_started));
        let first_response = Mutex::new(Some(first_response));
        let _fetch_spy = FetchSpy::install(move |index| {
            if index == 0 {
                if let Some(mark) = mark_first_started.lock().take() {
                    let _ = mark.send(());
                }
                let first_response = first_response.lock().take().unwrap();
                return async move { first_response.await.unwrap() }.boxed();
            }
            async move {
                json_response(
                    json!({ "newer": model_json("newer") }),
                    &[JSON_CONTENT_TYPE],
                )
            }
            .boxed()
        });
        let provider = test_provider(None);
        let store = Arc::new(InMemoryModelsStore::new());
        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(store.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(provider.clone());

        let refresh = |models: Arc<dyn MutableModels>| {
            let options = ModelsRefreshOptions {
                providers: Some(vec![provider.id.clone()]),
                force: Some(true),
                ..ModelsRefreshOptions::default()
            };
            tokio::spawn(async move { models.refresh(options).await })
        };
        let first = refresh(models.clone());
        first_started.await.unwrap();
        let second = refresh(models.clone());
        second.await.unwrap();
        first.await.unwrap();
        assert_eq!(get_model_ids(&provider), ["static", "newer"]);

        let _ = finish_first.send(json_response(
            json!({ "older": model_json("older") }),
            &[JSON_CONTENT_TYPE],
        ));
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;

        assert_eq!(get_model_ids(&provider), ["static", "newer"]);
        assert_eq!(
            stored_ids(&store.read(&provider.id, None).await.unwrap()),
            Some(vec!["newer".to_owned()])
        );
    }

    #[tokio::test]
    async fn fetches_the_pi_dev_catalog_without_refreshing_a_stale_oauth_login() {
        let fetch_spy = FetchSpy::always(|| {
            json_response(
                json!({ "dynamic": model_json("dynamic") }),
                &[JSON_CONTENT_TYPE],
            )
        });
        let oauth_refresh = Arc::new(AtomicUsize::new(0));
        let refresh_calls = oauth_refresh.clone();
        let provider = with_remote_catalog(
            Provider {
                auth: ProviderAuth {
                    api_key: None,
                    oauth: Some(OAuthAuth {
                        name: "Test OAuth".into(),
                        is_subscription: None,
                        login_label: None,
                        signed_in_label: None,
                        login: Arc::new(|_, _| {
                            async { Err(pi_durable_rs_ai::auth::types::auth_error("not used")) }
                                .boxed()
                        }),
                        refresh: Arc::new(move |_, _| {
                            refresh_calls.fetch_add(1, Ordering::SeqCst);
                            async {
                                Err(pi_durable_rs_ai::auth::types::auth_error("invalid_grant"))
                            }
                            .boxed()
                        }),
                        to_auth: Arc::new(|credential: OAuthCredential| {
                            async move {
                                Ok(ModelAuth {
                                    api_key: Some(credential.access),
                                    ..ModelAuth::default()
                                })
                            }
                            .boxed()
                        }),
                    }),
                },
                ..builtin_provider()
            },
            None,
            None,
        );
        let credentials = Arc::new(InMemoryCredentialStore::new());
        credentials
            .modify(
                &provider.id,
                Box::new(|_| {
                    async {
                        Ok(Some(
                            serde_json::from_value::<Credential>(json!({
                                "type": "oauth",
                                "access": "expired",
                                "refresh": "revoked",
                                "expires": 0,
                            }))
                            .unwrap(),
                        ))
                    }
                    .boxed()
                }),
                AuthOperationOptions::default(),
            )
            .await
            .unwrap();
        let models = create_models(Some(CreateModelsOptions {
            credentials: Some(credentials),
            models_store: Some(Arc::new(InMemoryModelsStore::new())),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(provider.clone());

        let result = models
            .refresh(ModelsRefreshOptions {
                force: Some(true),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert_eq!(result.errors.len(), 0, "{:?}", result.errors);
        assert_eq!(oauth_refresh.load(Ordering::SeqCst), 0);
        assert_eq!(fetch_spy.call_count(), 1);
        assert_eq!(get_model_ids(&provider), ["static", "dynamic"]);
    }

    #[tokio::test]
    async fn treats_unimplemented_pi_dev_catalog_routes_as_an_unavailable_overlay() {
        let _fetch_spy = FetchSpy::always(|| response(501, &[], "not implemented"));
        let provider = test_provider(None);
        let store = Arc::new(InMemoryModelsStore::new());

        refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap();
        assert_eq!(get_model_ids(&provider), ["static"]);
        let stored = store.read(&provider.id, None).await.unwrap().unwrap();
        assert!(stored.models.is_empty());
        assert!(stored.checked_at.is_some());
    }
}

mod personalized_catalog_provider {
    use super::*;

    use pi_durable_rs_coding_agent::core::remote_catalog_provider::{
        PersonalizeCatalog, with_personalized_catalog,
    };

    fn image_model_json() -> Value {
        json!({
            "type": "image",
            "id": "image",
            "name": "image",
            "api": "openrouter-chat-images",
            "provider": "test-provider",
            "baseUrl": "https://example.test/v1",
            "input": ["text"],
            "output": ["image"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        })
    }

    fn image_model() -> AnyModel {
        any_model(image_model_json())
    }

    fn with_api(mut model: Value, api: &str) -> Value {
        model["api"] = json!(api);
        model
    }

    fn failing_personalize(message: &'static str) -> PersonalizeCatalog {
        Arc::new(move |_, _| async move { Err(message.into()) }.boxed())
    }

    fn entry(models: Vec<AnyModel>, checked_at: f64) -> ModelsStoreEntry {
        ModelsStoreEntry {
            models,
            checked_at: Some(checked_at),
            ..ModelsStoreEntry::default()
        }
    }

    fn offline() -> RefreshOverrides {
        RefreshOverrides {
            allow_network: Some(false),
            ..RefreshOverrides::default()
        }
    }

    fn all_models(provider: &Provider) -> Option<Vec<AnyModel>> {
        provider
            .get_all_models
            .as_ref()
            .map(|get_all_models| get_all_models().unwrap())
    }

    #[tokio::test]
    async fn keeps_the_saved_list_and_saves_nothing_when_personalization_fails() {
        // Saving the catalog without personalization would replace the key's list with every model.
        let _fetch_spy = FetchSpy::always(|| response(404, &[], "not found"));
        let store = Arc::new(InMemoryModelsStore::new());
        let saved = entry(vec![AnyModel::Chat(model("allowed"))], 1.0);
        store.write("test-provider", &saved, None).await.unwrap();
        let personalize = failing_personalize("user models request failed");
        let provider = with_personalized_catalog(builtin_provider(), personalize, None, None);

        let error = refresh_provider(&provider, &store, RefreshOverrides::default())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("user models request failed"),
            "{error}"
        );
        assert_eq!(get_model_ids(&provider), ["allowed"]);
        assert_eq!(store.read(&provider.id, None).await.unwrap(), Some(saved));
    }

    #[tokio::test]
    async fn restores_a_saved_list_as_is_and_falls_back_to_the_built_in_models_only_when_it_is_empty()
     {
        let personalize = failing_personalize("not used offline");
        let store = Arc::new(InMemoryModelsStore::new());
        let provider = with_personalized_catalog(builtin_provider(), personalize, None, None);

        // pi versions before per-key lists stored the plain pi.dev catalog here, and saved an empty list
        // after a missing pi.dev catalog or a failed first request. Only such an entry can be empty.
        store
            .write(&provider.id, &entry(vec![], 1.0), None)
            .await
            .unwrap();
        refresh_provider(&provider, &store, offline())
            .await
            .unwrap();
        assert_eq!(get_model_ids(&provider), ["static"]);

        // A key that may use no chat models keeps its image models and shows no chat models.
        store
            .write(&provider.id, &entry(vec![image_model()], 1.0), None)
            .await
            .unwrap();
        refresh_provider(&provider, &store, offline())
            .await
            .unwrap();
        assert_eq!((provider.get_models)().unwrap(), Vec::<Model>::new());
        assert_eq!(
            all_models(&provider).map(|models| ids_of(&models)),
            Some(vec!["image".to_owned()])
        );
    }

    #[tokio::test]
    async fn restores_image_models_saved_by_pi_1_7_0_with_the_chat_completions_image_api() {
        // pi 1.7.0 saved chat completions image models as openrouter-images, which now means POST /images.
        let personalize = failing_personalize("not used offline");
        let store = Arc::new(InMemoryModelsStore::new());
        let provider = with_personalized_catalog(builtin_provider(), personalize, None, None);
        let old_image_model = any_model(with_api(image_model_json(), "openrouter-images"));

        store
            .write(
                &provider.id,
                &entry(vec![AnyModel::Chat(model("allowed")), old_image_model], 1.0),
                None,
            )
            .await
            .unwrap();
        refresh_provider(&provider, &store, offline())
            .await
            .unwrap();
        assert_eq!(
            all_models(&provider),
            Some(vec![AnyModel::Chat(model("allowed")), image_model()])
        );
    }

    #[tokio::test]
    async fn restores_a_list_saved_after_the_rename_unchanged_keeping_openrouter_images_for_post_images()
     {
        let personalize = failing_personalize("not used offline");
        let store = Arc::new(InMemoryModelsStore::new());
        let provider = with_personalized_catalog(builtin_provider(), personalize, None, None);
        let mut images_endpoint_json = with_api(image_model_json(), "openrouter-images");
        images_endpoint_json["id"] = json!("images-endpoint");
        let images_endpoint_model = any_model(images_endpoint_json);

        store
            .write(
                &provider.id,
                &entry(vec![image_model(), images_endpoint_model.clone()], 1.0),
                None,
            )
            .await
            .unwrap();
        refresh_provider(&provider, &store, offline())
            .await
            .unwrap();
        assert_eq!(
            all_models(&provider),
            Some(vec![image_model(), images_endpoint_model])
        );
    }

    #[tokio::test]
    async fn migrates_a_pre_rename_remote_catalog_so_it_does_not_overwrite_chat_image_models_with_openrouter_images()
     {
        let old_image_model = with_api(image_model_json(), "openrouter-images");
        let body = json!([model_json("remote"), old_image_model]);
        let _fetch_spy = FetchSpy::always(move || {
            json_response(
                body.clone(),
                &[("last-modified", "Tue, 01 Dec 2026 12:00:00 GMT")],
            )
        });
        let personalize: PersonalizeCatalog =
            Arc::new(|catalog, _| async move { Ok(catalog) }.boxed());
        let store = Arc::new(InMemoryModelsStore::new());
        let provider = with_personalized_catalog(builtin_provider(), personalize, None, None);

        refresh_provider(
            &provider,
            &store,
            RefreshOverrides {
                allow_network: Some(true),
                ..RefreshOverrides::default()
            },
        )
        .await
        .unwrap();
        let expected = vec![
            AnyModel::Chat(model("static")),
            AnyModel::Chat(model("remote")),
            image_model(),
        ];
        assert_eq!(all_models(&provider), Some(expected.clone()));
        assert_eq!(
            store
                .read(&provider.id, None)
                .await
                .unwrap()
                .map(|entry| entry.models),
            Some(expected)
        );
    }
}
