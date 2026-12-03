//! Port of packages/coding-agent/test/model-runtime-auth-options.test.ts at upstream 0b251093e.
//!
//! The `CredentialStore` object literal that wraps an `InMemoryCredentialStore` is `RecordingStore`. A provider
//! `streamSimple` that throws is one whose stream fails in its setup. Assertions upstream makes inside callbacks
//! (`transformHeaders`, `streamSimple`) record what the callback saw, and the test asserts on it afterwards.

mod modelruntime_auth_options {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use futures::FutureExt;
    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use serde_json::{Value, json};

    use pi_ai::auth::credential_store::InMemoryCredentialStore;
    use pi_ai::auth::resolve::AuthResolutionOverrides;
    use pi_ai::auth::types::{
        ApiKeyAuth, ApiKeyCredential, AuthError, AuthOperationOptions, AuthType, Credential,
        CredentialInfo, CredentialStore, ModifyCredentialFn, OAuthAuth, OAuthCredentials,
    };
    use pi_ai::models::{
        AuthTarget, Models, ModelsOptions, ModelsRequestTransforms, ModelsSimpleStreamOptions,
        Provider,
    };
    use pi_ai::types::{Context, ProviderHeaders, SimpleStreamOptions};
    use pi_ai::utils::event_stream::lazy_stream;
    use pi_coding_agent::core::auth_storage::{AuthStorage, AuthStorageData};
    use pi_coding_agent::core::model_runtime::{CreateModelRuntimeOptions, ModelRuntime};
    use pi_coding_agent::core::provider_composer::{
        ExtensionOAuthConfig, ProviderConfigInput, ProviderModelConfig,
    };
    use pi_js::abort::{AbortController, AbortReason, AbortSignal};

    /// A method of a provider's auth: `provider.auth.oauth` or `provider.auth.apiKey`.
    #[derive(Clone)]
    enum Method {
        OAuth(OAuthAuth),
        ApiKey(ApiKeyAuth),
    }

    impl Method {
        fn name(&self) -> &str {
            match self {
                Method::OAuth(method) => &method.name,
                Method::ApiKey(method) => &method.name,
            }
        }
    }

    #[derive(Clone)]
    struct AuthOption {
        r#type: AuthType,
        provider: Arc<Provider>,
        method: Method,
    }

    fn auth_options(runtime: &ModelRuntime, r#type: Option<AuthType>) -> Vec<AuthOption> {
        runtime
            .get_providers()
            .into_iter()
            .flat_map(|provider| {
                let mut options = Vec::new();
                if (r#type.is_none() || r#type == Some(AuthType::OAuth))
                    && let Some(oauth) = &provider.auth.oauth
                {
                    options.push(AuthOption {
                        r#type: AuthType::OAuth,
                        provider: provider.clone(),
                        method: Method::OAuth(oauth.clone()),
                    });
                }
                if (r#type.is_none() || r#type == Some(AuthType::ApiKey))
                    && let Some(api_key) = &provider.auth.api_key
                {
                    options.push(AuthOption {
                        r#type: AuthType::ApiKey,
                        provider: provider.clone(),
                        method: Method::ApiKey(api_key.clone()),
                    });
                }
                options
            })
            .collect()
    }

    fn test_model(id: &str) -> Value {
        json!({
            "id": id,
            "name": id,
            "reasoning": false,
            "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 10000,
            "maxTokens": 1000,
        })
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

    fn none() -> AuthOperationOptions {
        AuthOperationOptions::default()
    }

    async fn create(credentials: Arc<dyn CredentialStore>) -> ModelRuntime {
        ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(credentials),
            models_path: Some(None),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap()
    }

    fn headers(value: Value) -> ProviderHeaders {
        serde_json::from_value(value).unwrap()
    }

    /// `streamSimple: (_model, _context, options) => { capturedHeaders = options?.headers; throw ... }`.
    fn capturing_stream_simple(
        captured: Arc<Mutex<Option<Option<ProviderHeaders>>>>,
    ) -> pi_ai::types::StreamFunction<SimpleStreamOptions> {
        Arc::new(move |model, _context, options| {
            *captured.lock() = Some(options.and_then(|options| options.base.base.headers));
            lazy_stream(model, async { Err("captured".into()) }, None, None)
        })
    }

    /// The object literal store of "scopes provider availability reads and records refresh failures".
    struct RecordingStore {
        base: InMemoryCredentialStore,
        reads: Arc<Mutex<Vec<String>>>,
        fail_reads: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl CredentialStore for RecordingStore {
        async fn read(
            &self,
            provider_id: &str,
            options: AuthOperationOptions,
        ) -> Result<Option<Credential>, AuthError> {
            self.reads.lock().push(provider_id.to_owned());
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(format!("read failed for {provider_id}").into());
            }
            self.base.read(provider_id, options).await
        }

        async fn list(
            &self,
            options: AuthOperationOptions,
        ) -> Result<Vec<CredentialInfo>, AuthError> {
            self.base.list(options).await
        }

        fn modify(
            &self,
            provider_id: &str,
            f: ModifyCredentialFn,
            options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<Option<Credential>, AuthError>> {
            self.base.modify(provider_id, f, options)
        }

        fn delete(
            &self,
            provider_id: &str,
            options: AuthOperationOptions,
        ) -> BoxFuture<'static, Result<(), AuthError>> {
            self.base.delete(provider_id, options)
        }
    }

    #[tokio::test]
    async fn accepts_a_pi_ai_credentialstore() {
        let credentials = InMemoryCredentialStore::new();
        credentials
            .modify(
                "anthropic",
                Box::new(|_| {
                    async {
                        Ok(Some(Credential::ApiKey(ApiKeyCredential {
                            key: Some("stored-key".into()),
                            ..ApiKeyCredential::default()
                        })))
                    }
                    .boxed()
                }),
                none(),
            )
            .await
            .unwrap();
        let runtime = create(Arc::new(credentials)).await;

        assert_eq!(
            runtime
                .get_auth_for(AuthTarget::Provider("anthropic"), Default::default())
                .await
                .unwrap()
                .and_then(|auth| auth.auth.api_key),
            Some("stored-key".to_owned())
        );
    }

    #[tokio::test]
    async fn scopes_provider_availability_reads_and_records_refresh_failures() {
        let reads = Arc::new(Mutex::new(Vec::new()));
        let fail_reads = Arc::new(AtomicBool::new(false));
        let credentials = RecordingStore {
            base: InMemoryCredentialStore::new(),
            reads: reads.clone(),
            fail_reads: fail_reads.clone(),
        };
        let runtime = create(Arc::new(credentials)).await;

        reads.lock().clear();
        runtime
            .get_available(Some("anthropic"), none())
            .await
            .unwrap();
        let read_set: std::collections::HashSet<String> = reads.lock().iter().cloned().collect();
        assert_eq!(read_set, ["anthropic".to_owned()].into_iter().collect());

        fail_reads.store(true, Ordering::SeqCst);
        let error = runtime
            .get_available(Some("anthropic"), none())
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Credential store read failed for anthropic"),
            "{error}"
        );
        let runtime_error = runtime.get_error().unwrap_or_default();
        assert!(
            runtime_error
                .contains("Availability refresh: Credential store read failed for anthropic"),
            "{runtime_error}"
        );

        fail_reads.store(false, Ordering::SeqCst);
        runtime.get_available(None, none()).await.unwrap();
        assert_eq!(runtime.get_error(), None);
    }

    #[tokio::test]
    #[ignore = "phase 7: amazon-bedrock, google-vertex, cloudflare-ai-gateway and cloudflare-workers-ai providers; port with their provider tasks; the app never lists auth options"]
    async fn projects_provider_owned_methods_names_and_status() {
        let runtime = create(Arc::new(AuthStorage::in_memory(None))).await;
        let options = auth_options(&runtime, None);

        let has = |r#type: AuthType, id: &str, name: &str, method: Option<&str>| {
            options.iter().any(|option| {
                option.r#type == r#type
                    && option.provider.id == id
                    && option.provider.name == name
                    && method.is_none_or(|method| option.method.name() == method)
            })
        };
        assert!(has(
            AuthType::ApiKey,
            "amazon-bedrock",
            "Amazon Bedrock",
            Some("AWS credentials or bearer token")
        ));
        assert!(has(
            AuthType::ApiKey,
            "google-vertex",
            "Google Vertex AI",
            Some("Google Cloud credentials")
        ));
        assert!(has(AuthType::OAuth, "anthropic", "Anthropic", None));
        assert!(has(
            AuthType::ApiKey,
            "cloudflare-ai-gateway",
            "Cloudflare AI Gateway",
            None
        ));
        assert!(has(
            AuthType::ApiKey,
            "cloudflare-workers-ai",
            "Cloudflare Workers AI",
            None
        ));
        assert!(
            auth_options(&runtime, Some(AuthType::ApiKey))
                .iter()
                .all(|option| option.r#type == AuthType::ApiKey)
        );
        assert!(
            auth_options(&runtime, Some(AuthType::OAuth))
                .iter()
                .all(|option| option.r#type == AuthType::OAuth)
        );
        assert!(!options.iter().any(
            |option| option.provider.id == "openai-codex" && option.r#type == AuthType::ApiKey
        ));
    }

    #[tokio::test]
    async fn attaches_the_provider_s_active_auth_status_to_every_method_option() {
        let runtime = create(Arc::new(AuthStorage::in_memory(data(json!({
            "anthropic": {
                "type": "oauth",
                "access": "access",
                "refresh": "refresh",
                "expires": date_now() + 60_000.0,
            },
        })))))
        .await;

        let options: Vec<AuthOption> = auth_options(&runtime, None)
            .into_iter()
            .filter(|option| option.provider.id == "anthropic")
            .collect();
        assert_eq!(options.len(), 2);
        let check = runtime.check_auth("anthropic", none()).await.unwrap();
        assert_eq!(check.map(|check| check.type_), Some(AuthType::OAuth));
    }

    #[tokio::test]
    #[ignore = "phase 7: openrouter and radius providers; port with their provider and OAuth flow tasks; the app never asks isUsingSubscription"]
    async fn distinguishes_subscription_oauth_from_generic_oauth_sign_in() {
        let runtime = create(Arc::new(AuthStorage::in_memory(data(json!({
            "anthropic": {
                "type": "oauth",
                "access": "anthropic-access",
                "refresh": "anthropic-refresh",
                "expires": date_now() + 60.0 * 60_000.0,
            },
            "openrouter": {
                "type": "oauth",
                "access": "openrouter-key",
                "refresh": "",
                "expires": 9_007_199_254_740_991_f64,
            },
            "radius": {
                "type": "oauth",
                "access": "radius-access",
                "refresh": "radius-refresh",
                "expires": date_now() + 60.0 * 60_000.0,
            },
        })))))
        .await;

        assert!(runtime.is_using_oauth("anthropic"));
        assert!(runtime.is_using_subscription("anthropic"));
        assert!(runtime.is_using_oauth("openrouter"));
        assert!(!runtime.is_using_subscription("openrouter"));
        assert!(runtime.is_using_oauth("radius"));
        assert!(!runtime.is_using_subscription("radius"));
    }

    #[tokio::test]
    async fn constructs_an_api_key_method_for_an_extension_api_key_provider() {
        let runtime = create(Arc::new(AuthStorage::in_memory(None))).await;
        runtime
            .register_provider(
                "extension-api-key",
                ProviderConfigInput {
                    name: Some("Extension API Key".into()),
                    base_url: Some("https://example.test/v1".into()),
                    api_key: Some("$EXTENSION_TEST_API_KEY".into()),
                    api: Some("openai-completions".into()),
                    models: Some(vec![model_config(test_model("extension-model"))]),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();

        let options: Vec<AuthOption> = auth_options(&runtime, None)
            .into_iter()
            .filter(|option| option.provider.id == "extension-api-key")
            .collect();
        assert_eq!(options.len(), 1);
        let option = &options[0];
        assert_eq!(option.r#type, AuthType::ApiKey);
        assert_eq!(option.provider.id, "extension-api-key");
        assert_eq!(option.provider.name, "Extension API Key");
        assert_eq!(option.method.name(), "API key");
        let Method::ApiKey(method) = &option.method else {
            panic!("expected an API key method");
        };
        assert!(method.login.is_some());
    }

    #[tokio::test]
    async fn resolves_configured_auth_from_request_scoped_environment_overrides() {
        let runtime = create(Arc::new(AuthStorage::in_memory(None))).await;
        runtime
            .register_provider(
                "request-env-provider",
                ProviderConfigInput {
                    base_url: Some("https://example.test/v1".into()),
                    api_key: Some("$REQUEST_SCOPED_API_KEY".into()),
                    headers: Some(
                        [(
                            "x-request-value".to_owned(),
                            "$REQUEST_SCOPED_HEADER".to_owned(),
                        )]
                        .into_iter()
                        .collect(),
                    ),
                    api: Some("openai-completions".into()),
                    models: Some(vec![model_config(test_model("request-env-model"))]),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();

        let auth = runtime
            .get_auth_for(
                AuthTarget::Provider("request-env-provider"),
                AuthResolutionOverrides {
                    env: Some(
                        [
                            (
                                "REQUEST_SCOPED_API_KEY".to_owned(),
                                "request-key".to_owned(),
                            ),
                            (
                                "REQUEST_SCOPED_HEADER".to_owned(),
                                "request-header".to_owned(),
                            ),
                        ]
                        .into_iter()
                        .collect(),
                    ),
                    ..AuthResolutionOverrides::default()
                },
            )
            .await
            .unwrap();

        assert_eq!(
            serde_json::to_value(auth.map(|auth| auth.auth)).unwrap(),
            json!({ "apiKey": "request-key", "headers": { "x-request-value": "request-header" } })
        );
    }

    #[tokio::test]
    async fn lets_an_explicit_authorization_header_override_authheader_case_insensitively() {
        let runtime = create(Arc::new(AuthStorage::in_memory(None))).await;
        let captured_headers = Arc::new(Mutex::new(None));
        runtime
            .register_provider(
                "auth-header-provider",
                ProviderConfigInput {
                    base_url: Some("https://example.test/v1".into()),
                    api_key: Some("generated-key".into()),
                    auth_header: Some(true),
                    api: Some("openai-completions".into()),
                    stream_simple: Some(capturing_stream_simple(captured_headers.clone())),
                    models: Some(vec![model_config(test_model("auth-header-model"))]),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();
        let model = runtime.get_model("auth-header-provider", "auth-header-model");
        assert!(model.is_some());

        let mut options = SimpleStreamOptions::default();
        options.base.base.headers = Some(headers(json!({ "authorization": "Explicit token" })));
        runtime
            .complete_simple(
                &model.unwrap(),
                &Context::default(),
                Some(ModelsOptions::from(options)),
            )
            .await;

        assert_eq!(
            captured_headers.lock().clone().flatten(),
            Some(headers(json!({ "authorization": "Explicit token" })))
        );
    }

    #[tokio::test]
    async fn transforms_fully_assembled_headers_once_without_forwarding_the_transform() {
        let runtime = create(Arc::new(AuthStorage::in_memory(None))).await;
        let captured_headers = Arc::new(Mutex::new(None));
        let transforms = Arc::new(AtomicUsize::new(0));
        let transform_inputs: Arc<Mutex<Vec<ProviderHeaders>>> = Arc::default();
        let mut model = test_model("header-model");
        model["headers"] = json!({ "x-model": "model" });
        runtime
            .register_provider(
                "header-provider",
                ProviderConfigInput {
                    base_url: Some("https://example.test/v1".into()),
                    api_key: Some("generated-key".into()),
                    auth_header: Some(true),
                    headers: Some(
                        [("x-provider".to_owned(), "provider".to_owned())]
                            .into_iter()
                            .collect(),
                    ),
                    api: Some("openai-completions".into()),
                    // `expect(options).not.toHaveProperty("transformHeaders")`: the provider's options type,
                    // `SimpleStreamOptions`, has no transforms; they live only on `ModelsOptions`.
                    stream_simple: Some(capturing_stream_simple(captured_headers.clone())),
                    models: Some(vec![model_config(model)]),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();
        let model = runtime.get_model("header-provider", "header-model");
        assert!(model.is_some());

        let mut base = SimpleStreamOptions::default();
        base.base.base.headers = Some(headers(json!({ "x-explicit": "explicit" })));
        let options: ModelsSimpleStreamOptions = ModelsOptions {
            base,
            transforms: ModelsRequestTransforms {
                transform_headers: Some({
                    let transforms = transforms.clone();
                    let transform_inputs = transform_inputs.clone();
                    Arc::new(move |headers: ProviderHeaders| {
                        transforms.fetch_add(1, Ordering::SeqCst);
                        transform_inputs.lock().push(headers.clone());
                        async move {
                            let mut headers = headers;
                            headers.insert("x-transformed".into(), Some("yes".into()));
                            headers
                        }
                        .boxed()
                    })
                }),
            },
        };
        runtime
            .complete_simple(&model.unwrap(), &Context::default(), Some(options))
            .await;

        assert_eq!(transforms.load(Ordering::SeqCst), 1);
        assert_eq!(
            transform_inputs.lock().clone(),
            vec![headers(json!({
                "Authorization": "Bearer generated-key",
                "x-provider": "provider",
                "x-model": "model",
                "x-explicit": "explicit",
            }))]
        );
        assert_eq!(
            captured_headers.lock().clone().flatten(),
            Some(headers(json!({
                "Authorization": "Bearer generated-key",
                "x-provider": "provider",
                "x-model": "model",
                "x-explicit": "explicit",
                "x-transformed": "yes",
            })))
        );
    }

    #[tokio::test]
    async fn does_not_cancel_an_extension_oauth_refresh_with_the_request() {
        let credentials = AuthStorage::in_memory(data(json!({
            "extension-oauth": {
                "type": "oauth",
                "access": "expired",
                "refresh": "refresh",
                "expires": 0,
            },
        })));
        let runtime = create(Arc::new(credentials)).await;
        let refresh_signal: Arc<Mutex<Option<AbortSignal>>> = Arc::default();
        runtime
            .register_provider(
                "extension-oauth",
                ProviderConfigInput {
                    name: Some("Extension OAuth".into()),
                    base_url: Some("https://example.test/v1".into()),
                    api: Some("openai-completions".into()),
                    oauth: Some(ExtensionOAuthConfig {
                        name: "Extension subscription".into(),
                        is_subscription: None,
                        uses_callback_server: None,
                        login: Arc::new(|_| {
                            async {
                                Ok(OAuthCredentials {
                                    access: "access".into(),
                                    refresh: "refresh".into(),
                                    expires: date_now() + 60_000.0,
                                    ..OAuthCredentials::default()
                                })
                            }
                            .boxed()
                        }),
                        refresh_token: {
                            let refresh_signal = refresh_signal.clone();
                            Arc::new(move |credential, signal| {
                                *refresh_signal.lock() = Some(signal);
                                async move {
                                    Ok(OAuthCredentials {
                                        expires: date_now() + 60_000.0,
                                        ..credential
                                    })
                                }
                                .boxed()
                            })
                        },
                        get_api_key: Arc::new(|credential| credential.access.clone()),
                        modify_models: None,
                    }),
                    models: Some(vec![model_config(test_model("extension-model"))]),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();
        let controller = AbortController::new();

        runtime
            .get_auth_for(
                AuthTarget::Provider("extension-oauth"),
                AuthResolutionOverrides {
                    signal: Some(controller.signal().clone()),
                    ..AuthResolutionOverrides::default()
                },
            )
            .await
            .unwrap();
        let signal = refresh_signal.lock().clone();
        assert!(signal.is_some());
        controller.abort(Some(AbortReason::error(std::io::Error::other("cancelled"))));
        // A started refresh may already have rotated the refresh token and must be persisted.
        assert!(!signal.unwrap().aborted());
    }

    #[tokio::test]
    async fn does_not_fabricate_an_api_key_method_for_an_extension_oauth_only_provider() {
        let runtime = create(Arc::new(AuthStorage::in_memory(None))).await;
        runtime
            .register_provider(
                "extension-oauth",
                ProviderConfigInput {
                    name: Some("Extension OAuth".into()),
                    base_url: Some("https://example.test/v1".into()),
                    api: Some("openai-completions".into()),
                    oauth: Some(ExtensionOAuthConfig {
                        name: "Extension subscription".into(),
                        is_subscription: Some(true),
                        uses_callback_server: None,
                        login: Arc::new(|_| {
                            async {
                                Ok(OAuthCredentials {
                                    access: "access".into(),
                                    refresh: "refresh".into(),
                                    expires: date_now() + 60_000.0,
                                    ..OAuthCredentials::default()
                                })
                            }
                            .boxed()
                        }),
                        refresh_token: Arc::new(|credentials, _signal| {
                            async move { Ok(credentials) }.boxed()
                        }),
                        get_api_key: Arc::new(|credentials| credentials.access.clone()),
                        modify_models: None,
                    }),
                    models: Some(vec![model_config(test_model("extension-model"))]),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();

        let options: Vec<AuthOption> = auth_options(&runtime, None)
            .into_iter()
            .filter(|option| option.provider.id == "extension-oauth")
            .collect();
        assert_eq!(options.len(), 1);
        let option = &options[0];
        assert_eq!(option.r#type, AuthType::OAuth);
        assert_eq!(option.provider.id, "extension-oauth");
        assert_eq!(option.provider.name, "Extension OAuth");
        let Method::OAuth(method) = &option.method else {
            panic!("expected an OAuth method");
        };
        assert_eq!(method.name, "Extension subscription");
        assert_eq!(method.is_subscription, Some(true));
    }
}
