//! There is no `ModelRegistry`. Its methods forward to the runtime (`getProvider`, `getRegisteredNativeProvider`,
//! `getRegisteredProviderIds`, `find` is `getModel`, `getProviderAuth` is `getAuth`, `unregisterProvider`), so the
//! first case calls the runtime directly. `toBe(provider)` on the provider the runtime lists is the same `getModels`
//! function: the runtime hands pi-ai's `Models` a copy of the provider, which shares its functions. A provider `stream`
//! that throws "unused" panics, since no case calls it. Assertions inside callbacks record what the callback saw, and
//! the case asserts on it afterwards.

mod extension_provider_model_lifecycle {
    use std::sync::Arc;

    use futures::FutureExt;
    use parking_lot::Mutex;
    use serde_json::{Value, json};

    use pi_durable_rs_ai::auth::types::{
        ApiKeyAuth, ApiKeyCredential, AuthCheck, AuthError, AuthInteraction, AuthOperationOptions,
        AuthPrompt, AuthPromptKind, AuthResult, AuthType, ModelAuth, OAuthAuth, OAuthCredentials,
        ProviderAuth, auth_error,
    };
    use pi_durable_rs_ai::models::{
        AuthTarget, Models, ModelsDeferredCancelOptions, ModelsDeferredFetchOptions,
        ModelsRefreshOptions, ModelsRequestTransforms, Provider,
    };
    use pi_durable_rs_ai::models_store::{InMemoryModelsStore, ModelsStore};
    use pi_durable_rs_ai::types::{
        AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
        DeferredCancelOptions, DeferredFetchOptions, DeferredHandle, Model, ProviderHeaders,
        ProviderRequestOptions, StopReason,
    };
    use pi_durable_rs_coding_agent::core::auth_storage::{AuthStorage, AuthStorageData};
    use pi_durable_rs_coding_agent::core::model_runtime::{
        CreateModelRuntimeOptions, ModelRuntime,
    };
    use pi_durable_rs_coding_agent::core::provider_composer::{
        ExtensionOAuthConfig, ProviderConfigInput, ProviderModelConfig,
    };
    use pi_durable_rs_js::abort::AbortController;

    fn model_json(id: &str) -> Value {
        json!({
            "id": id,
            "name": id,
            "api": "openai-completions",
            "provider": "extension-oauth",
            "baseUrl": "https://example.test/v1",
            "reasoning": false,
            "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 1000,
            "maxTokens": 100,
        })
    }

    /// `{ ...model(id), ...overrides }`.
    fn model_with(id: &str, overrides: Value) -> Model {
        let mut model = model_json(id);
        for (key, value) in overrides.as_object().unwrap() {
            model[key] = value.clone();
        }
        pi_durable_rs_js::from_value(model).unwrap()
    }

    fn model_config(value: Value) -> ProviderModelConfig {
        serde_json::from_value(value).unwrap()
    }

    fn data(value: Value) -> Option<AuthStorageData> {
        Some(value.as_object().unwrap().clone().into())
    }

    fn date_now() -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as f64
    }

    async fn create_runtime(
        credentials: AuthStorage,
        models_store: Arc<InMemoryModelsStore>,
        models_path: Option<String>,
    ) -> ModelRuntime {
        ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(Arc::new(credentials)),
            models_store: Some(models_store),
            models_path: Some(models_path),
            allow_model_network: Some(false),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap()
    }

    fn offline() -> ModelsRefreshOptions {
        ModelsRefreshOptions {
            allow_network: Some(false),
            ..ModelsRefreshOptions::default()
        }
    }

    /// A provider whose `getModels` lists `model`, with `stream` and `streamSimple` that throw "unused".
    fn native_provider(id: &str, name: &str, auth: ProviderAuth, model: Model) -> Provider {
        Provider {
            id: id.into(),
            name: name.into(),
            auth,
            get_models: Arc::new(move || Ok(vec![model.clone()])),
            stream: Arc::new(|_, _, _| panic!("unused")),
            stream_simple: Arc::new(|_, _, _| panic!("unused")),
            ..Provider::default()
        }
    }

    /// `apiKey.resolve: async () => ({ auth: { apiKey: "key" }, source: "native" })`.
    fn native_key_auth() -> ProviderAuth {
        ProviderAuth {
            api_key: Some(ApiKeyAuth {
                name: "Native key".into(),
                login: None,
                check: None,
                resolve: Arc::new(|_| {
                    async {
                        Ok(Some(AuthResult {
                            auth: ModelAuth {
                                api_key: Some("key".into()),
                                ..ModelAuth::default()
                            },
                            source: Some("native".into()),
                            ..AuthResult::default()
                        }))
                    }
                    .boxed()
                }),
            }),
            oauth: None,
        }
    }

    /// A temporary directory with models.json, removed when it drops.
    fn write_models_json(prefix: &str, content: Value) -> (tempfile::TempDir, String) {
        let temp_dir = tempfile::Builder::new().prefix(prefix).tempdir().unwrap();
        let models_path = temp_dir
            .path()
            .join("models.json")
            .to_string_lossy()
            .into_owned();
        std::fs::write(&models_path, pi_durable_rs_js::stringify(&content)).unwrap();
        (temp_dir, models_path)
    }

    #[tokio::test]
    async fn registers_native_pi_ai_providers_with_their_auth_implementation() {
        let runtime = create_runtime(
            AuthStorage::in_memory(None),
            Arc::new(InMemoryModelsStore::new()),
            None,
        )
        .await;
        let native_model = model_with(
            "native",
            json!({ "provider": "extension-native", "baseUrl": "https://fallback.test/v1" }),
        );
        let provider = native_provider(
            "extension-native",
            "Extension Native",
            ProviderAuth {
                api_key: Some(ApiKeyAuth {
                    name: "Native setup".into(),
                    login: Some(Arc::new(|interaction| {
                        async move {
                            let key = (interaction.prompt)(AuthPrompt {
                                signal: None,
                                kind: AuthPromptKind::Secret {
                                    message: "API key".into(),
                                    placeholder: None,
                                },
                            })
                            .await?;
                            Ok(ApiKeyCredential {
                                key: Some(key),
                                ..ApiKeyCredential::default()
                            })
                        }
                        .boxed()
                    })),
                    check: Some(Arc::new(|input| {
                        async move {
                            Ok(input
                                .credential
                                .and_then(|credential| credential.key)
                                .filter(|key| !key.is_empty())
                                .map(|_| AuthCheck {
                                    type_: AuthType::ApiKey,
                                    source: Some("stored native key".into()),
                                }))
                        }
                        .boxed()
                    })),
                    resolve: Arc::new(|input| {
                        async move {
                            Ok(input
                                .credential
                                .and_then(|credential| credential.key)
                                .filter(|key| !key.is_empty())
                                .map(|key| AuthResult {
                                    auth: ModelAuth {
                                        api_key: Some(key),
                                        base_url: Some("https://resolved.test/v1".into()),
                                        ..ModelAuth::default()
                                    },
                                    source: Some("stored native key".into()),
                                    ..AuthResult::default()
                                }))
                        }
                        .boxed()
                    }),
                }),
                oauth: None,
            },
            native_model,
        );
        let get_models = provider.get_models.clone();

        runtime.register_native_provider(provider).unwrap();
        // `new ModelRegistry(runtime)` forwards these calls to the runtime.
        let registered = runtime.get_provider("extension-native").unwrap();
        assert!(Arc::ptr_eq(&registered.get_models, &get_models));
        let native = runtime
            .get_registered_native_provider("extension-native")
            .unwrap();
        assert!(Arc::ptr_eq(&native.get_models, &get_models));
        assert!(
            runtime
                .get_registered_provider_ids()
                .contains(&"extension-native".to_owned())
        );
        assert!(runtime.get_model("extension-native", "native").is_some());

        runtime
            .login(
                "extension-native",
                AuthType::ApiKey,
                AuthInteraction {
                    signal: None,
                    prompt: Arc::new(|_| async { Ok("secret".to_owned()) }.boxed()),
                    notify: Arc::new(|_| {}),
                    catch_redirect: None,
                },
                None,
            )
            .await
            .unwrap();
        let auth = runtime
            .get_auth(AuthTarget::Provider("extension-native"), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(auth.auth.api_key.as_deref(), Some("secret"));
        assert_eq!(
            auth.auth.base_url.as_deref(),
            Some("https://resolved.test/v1")
        );

        runtime.unregister_provider("extension-native");
        assert!(runtime.get_provider("extension-native").is_none());
    }

    // Regression for #9962: initial model selection reads the snapshot before the async refresh finishes.
    #[tokio::test]
    async fn marks_a_native_provider_with_a_stored_credential_as_configured_when_it_registers() {
        let runtime = create_runtime(
            AuthStorage::in_memory(data(json!({
                "extension-native": {
                    "type": "oauth",
                    "access": "access",
                    "refresh": "refresh",
                    "expires": date_now() + 3_600_000.0,
                },
            }))),
            Arc::new(InMemoryModelsStore::new()),
            None,
        )
        .await;
        let native_model = model_with("native", json!({ "provider": "extension-native" }));
        let provider = native_provider(
            "extension-native",
            "Extension Native",
            ProviderAuth {
                api_key: None,
                oauth: Some(OAuthAuth {
                    name: "Native OAuth".into(),
                    is_subscription: None,
                    login_label: None,
                    signed_in_label: None,
                    login: Arc::new(|_, _| panic!("unused")),
                    refresh: Arc::new(|credential, _| async move { Ok(credential) }.boxed()),
                    to_auth: Arc::new(|credential: OAuthCredentials| {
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
            native_model,
        );

        runtime.register_native_provider(provider).unwrap();

        assert!(runtime.has_configured_auth("extension-native"));
        assert!(runtime.is_using_oauth("extension-native"));
        assert!(
            runtime
                .get_available_snapshot()
                .iter()
                .map(|model| format!("{}/{}", model.provider, model.id))
                .any(|id| id == "extension-native/native")
        );
        runtime.refresh(offline()).await;
        assert!(runtime.has_configured_auth("extension-native"));
    }

    #[tokio::test]
    async fn preserves_native_deferred_methods_through_provider_overlays() {
        let (_temp_dir, models_path) = write_models_json(
            "pi-native-provider-deferred-",
            json!({
                "providers": {
                    "extension-native-deferred": { "baseUrl": "https://overlay.test/v1" },
                },
            }),
        );
        let runtime = create_runtime(
            AuthStorage::in_memory(None),
            Arc::new(InMemoryModelsStore::new()),
            Some(models_path),
        )
        .await;
        let native_model = model_with(
            "native-deferred",
            json!({
                "provider": "extension-native-deferred",
                "baseUrl": "https://native.test/v1",
            }),
        );
        let fetched_base_url: Arc<Mutex<Option<String>>> = Arc::default();
        let fetched_options: Arc<Mutex<Option<DeferredFetchOptions>>> = Arc::default();
        let cancelled_id: Arc<Mutex<Option<String>>> = Arc::default();
        let cancelled_options: Arc<Mutex<Option<DeferredCancelOptions>>> = Arc::default();
        let mut provider = native_provider(
            "extension-native-deferred",
            "Extension Native Deferred",
            native_key_auth(),
            native_model.clone(),
        );
        provider.fetch_deferred = Some({
            let (fetched_base_url, fetched_options) =
                (fetched_base_url.clone(), fetched_options.clone());
            Arc::new(move |request_model, _handle, options| {
                *fetched_base_url.lock() = Some(request_model.base_url.clone());
                *fetched_options.lock() = options;
                let message: AssistantMessage = serde_json::from_value(json!({
                    "role": "assistant",
                    "content": [],
                    "api": request_model.api,
                    "provider": request_model.provider,
                    "model": request_model.id,
                    "usage": {
                        "input": 0,
                        "output": 0,
                        "cacheRead": 0,
                        "cacheWrite": 0,
                        "totalTokens": 0,
                        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
                    },
                    "stopReason": "stop",
                    "timestamp": 0,
                }))
                .unwrap();
                let stream = AssistantMessageEventStream::new();
                stream.push(AssistantMessageEvent::Start {
                    partial: message.clone(),
                });
                stream.push(AssistantMessageEvent::Done {
                    reason: StopReason::Stop,
                    message: message.clone(),
                });
                stream.end(Some(message));
                stream
            })
        });
        provider.cancel_deferred = Some({
            let (cancelled_id, cancelled_options) =
                (cancelled_id.clone(), cancelled_options.clone());
            Arc::new(move |_request_model, handle, options| {
                *cancelled_id.lock() = Some(handle.id.clone());
                *cancelled_options.lock() = options;
                async { Ok(()) }.boxed()
            })
        });
        let provider_id = provider.id.clone();

        runtime.register_native_provider(provider).unwrap();
        let composed_model = runtime.get_model(&provider_id, &native_model.id);
        assert!(composed_model.is_some());
        let composed_model = composed_model.unwrap();

        let transform = |value: &'static str| ModelsRequestTransforms {
            transform_headers: Some(Arc::new(move |mut headers: ProviderHeaders| {
                headers.insert("X-Transformed".into(), Some(value.into()));
                async move { headers }.boxed()
            })),
        };
        runtime
            .fetch_deferred(
                &composed_model,
                &DeferredHandle {
                    provider: provider_id.clone(),
                    model_id: native_model.id.clone(),
                    api: native_model.api.clone(),
                    id: "fetch-id".into(),
                    ..DeferredHandle::default()
                },
                Some(ModelsDeferredFetchOptions {
                    base: DeferredFetchOptions {
                        base: ProviderRequestOptions {
                            headers: Some(
                                [("X-Fetch".to_owned(), Some("fetch".to_owned()))]
                                    .into_iter()
                                    .collect(),
                            ),
                            ..ProviderRequestOptions::default()
                        },
                        wait: Some(25.0),
                    },
                    transforms: transform("fetch"),
                }),
            )
            .await;
        runtime
            .cancel_deferred(
                &composed_model,
                &DeferredHandle {
                    provider: provider_id.clone(),
                    model_id: native_model.id.clone(),
                    api: native_model.api.clone(),
                    id: "cancel-id".into(),
                    ..DeferredHandle::default()
                },
                Some(ModelsDeferredCancelOptions {
                    base: ProviderRequestOptions {
                        timeout_ms: Some(100.0),
                        ..ProviderRequestOptions::default()
                    },
                    transforms: transform("cancel"),
                }),
            )
            .await
            .unwrap();

        assert_eq!(
            fetched_base_url.lock().as_deref(),
            Some("https://overlay.test/v1")
        );
        let fetched_options = fetched_options.lock().clone().unwrap();
        assert_eq!(fetched_options.base.api_key.as_deref(), Some("key"));
        assert_eq!(fetched_options.wait, Some(25.0));
        let headers = fetched_options.base.headers.clone().unwrap();
        assert_eq!(headers.get("X-Fetch"), Some(&Some("fetch".to_owned())));
        assert_eq!(
            headers.get("X-Transformed"),
            Some(&Some("fetch".to_owned()))
        );
        assert_eq!(cancelled_id.lock().as_deref(), Some("cancel-id"));
        let cancelled_options = cancelled_options.lock().clone().unwrap();
        assert_eq!(cancelled_options.api_key.as_deref(), Some("key"));
        assert_eq!(cancelled_options.timeout_ms, Some(100.0));
        assert_eq!(
            cancelled_options
                .headers
                .as_ref()
                .and_then(|headers| headers.get("X-Transformed")),
            Some(&Some("cancel".to_owned()))
        );
    }

    /// models.json with a `gateway` provider at `base_url` that lists `ids`.
    fn gateway_catalog(base_url: &str, ids: &[&str]) -> Value {
        let models: Vec<Value> = ids.iter().map(|id| json!({ "id": id })).collect();
        json!({
            "providers": {
                "gateway": {
                    "baseUrl": base_url,
                    "api": "openai-completions",
                    "apiKey": "test-key",
                    "models": models,
                },
            },
        })
    }

    /// The `gateway` models of the available snapshot, with their base URLs.
    fn available_gateway_models(runtime: &ModelRuntime) -> Vec<(String, String)> {
        runtime
            .get_available_snapshot()
            .into_iter()
            .filter(|model| model.provider == "gateway")
            .map(|model| (model.id, model.base_url))
            .collect()
    }

    #[tokio::test]
    async fn keeps_only_previously_available_ids_with_current_definitions_after_a_cancelled_scoped_refresh()
     {
        let (_temp_dir, models_path) = write_models_json(
            "pi-scoped-catalog-",
            gateway_catalog("https://old.example/v1", &["removed", "kept"]),
        );
        let runtime = create_runtime(
            AuthStorage::in_memory(None),
            Arc::new(InMemoryModelsStore::new()),
            Some(models_path.clone()),
        )
        .await;
        assert_eq!(
            available_gateway_models(&runtime),
            [
                ("removed".to_owned(), "https://old.example/v1".to_owned()),
                ("kept".to_owned(), "https://old.example/v1".to_owned()),
            ]
        );

        std::fs::write(
            &models_path,
            pi_durable_rs_js::stringify(&gateway_catalog(
                "https://new.example/v1",
                &["kept", "added"],
            )),
        )
        .unwrap();
        let controller = AbortController::new();
        controller.abort(None);
        let result = runtime
            .refresh(ModelsRefreshOptions {
                providers: Some(vec!["gateway".into()]),
                signal: Some(controller.signal().clone()),
                ..offline()
            })
            .await;
        assert!(result.aborted);
        let ids: Vec<String> = runtime
            .get_models(Some("gateway"))
            .into_iter()
            .map(|model| model.id)
            .collect();
        assert_eq!(ids, ["kept", "added"]);
        assert_eq!(
            available_gateway_models(&runtime),
            [("kept".to_owned(), "https://new.example/v1".to_owned())]
        );

        runtime
            .refresh(ModelsRefreshOptions {
                providers: Some(vec!["gateway".into()]),
                ..offline()
            })
            .await;
        let ids: Vec<String> = available_gateway_models(&runtime)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(ids, ["kept", "added"]);
    }

    #[tokio::test]
    async fn applies_models_json_overrides_above_native_providers() {
        let (_temp_dir, models_path) = write_models_json(
            "pi-native-provider-",
            json!({
                "providers": {
                    "extension-native": {
                        "modelOverrides": {
                            "native": { "contextWindow": 4242 },
                        },
                    },
                },
            }),
        );
        let runtime = create_runtime(
            AuthStorage::in_memory(None),
            Arc::new(InMemoryModelsStore::new()),
            Some(models_path),
        )
        .await;
        let native_model = model_with(
            "native",
            json!({ "provider": "extension-native", "baseUrl": "https://native.test/v1" }),
        );
        runtime
            .register_native_provider(native_provider(
                "extension-native",
                "Extension Native",
                native_key_auth(),
                native_model,
            ))
            .unwrap();

        assert_eq!(
            runtime
                .get_model("extension-native", "native")
                .map(|model| model.context_window),
            Some(4242.0)
        );
    }

    #[tokio::test]
    async fn publishes_refreshmodels_results_without_forcing_modelsstore_persistence() {
        let models_store = Arc::new(InMemoryModelsStore::new());
        let runtime =
            create_runtime(AuthStorage::in_memory(None), models_store.clone(), None).await;
        runtime
            .register_provider(
                "extension-dynamic",
                ProviderConfigInput {
                    base_url: Some("http://localhost:8080/v1".into()),
                    api_key: Some("local".into()),
                    api: Some("openai-completions".into()),
                    refresh_models: Some(Arc::new(|_| {
                        async {
                            let mut live = model_json("live");
                            live["provider"] = json!("extension-dynamic");
                            live["baseUrl"] = json!("http://localhost:8080/v1");
                            Ok(vec![model_config(live)])
                        }
                        .boxed()
                    })),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();

        runtime.refresh(offline()).await;
        assert!(runtime.get_model("extension-dynamic", "live").is_some());
        assert_eq!(
            models_store.read("extension-dynamic", None).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn applies_legacy_oauth_modifymodels_after_async_credential_initialization() {
        let runtime = create_runtime(
            AuthStorage::in_memory(data(json!({
                "extension-oauth": {
                    "type": "oauth",
                    "access": "access",
                    "refresh": "refresh",
                    "expires": date_now() + 60_000.0,
                },
            }))),
            Arc::new(InMemoryModelsStore::new()),
            None,
        )
        .await;
        runtime
            .register_provider(
                "extension-oauth",
                ProviderConfigInput {
                    base_url: Some("https://example.test/v1".into()),
                    api: Some("openai-completions".into()),
                    models: Some(vec![model_config(model_json("base"))]),
                    oauth: Some(ExtensionOAuthConfig {
                        name: "Extension OAuth".into(),
                        is_subscription: None,
                        uses_callback_server: None,
                        login: Arc::new(|_| {
                            async { Err::<OAuthCredentials, AuthError>(auth_error("not used")) }
                                .boxed()
                        }),
                        refresh_token: Arc::new(|credential, _| {
                            async move { Ok(credential) }.boxed()
                        }),
                        get_api_key: Arc::new(|credential| credential.access.clone()),
                        modify_models: Some(Arc::new(|models, credential| {
                            if credential.access == "access" {
                                let mut models = models;
                                models.push(
                                    pi_durable_rs_js::from_value(model_json("credential-model"))
                                        .unwrap(),
                                );
                                models
                            } else {
                                models
                            }
                        })),
                    }),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();

        runtime.refresh(offline()).await;
        assert!(runtime.get_model("extension-oauth", "base").is_some());
        assert!(
            runtime
                .get_model("extension-oauth", "credential-model")
                .is_some()
        );

        runtime
            .logout("extension-oauth", AuthOperationOptions::default())
            .await
            .unwrap();
        assert!(
            runtime
                .get_model("extension-oauth", "credential-model")
                .is_none()
        );
    }
}
