//! The typesafe cases run against the typesafe provider of `builtinProviders()`. The openrouter case needs the
//! openrouter provider, which pi-ai does not have, so it is ignored. The cases remove TYPESAFE_API_KEY from the process
//! environment first, so a shell that exports it cannot configure the provider. The `fetch` option is a closure that
//! records each `reqwest::Request` and answers with a JSON response; `createRuntime(modelsJson)` writes models.json
//! into a `tempfile` directory that lives as long as the returned `TestRuntime`.

mod modelruntime_classifiers {
    use std::sync::Arc;

    use futures::FutureExt;
    use parking_lot::Mutex;
    use serde_json::{Map, Value, json};

    use indexmap::IndexMap;
    use pi_durable_rs_ai::auth::types::{
        ApiKeyAuth, AuthOperationOptions, AuthResult, ModelAuth, ProviderAuth,
    };
    use pi_durable_rs_ai::models::{CreateProviderOptions, Models, ModelsOptions, create_provider};
    use pi_durable_rs_ai::models_store::InMemoryModelsStore;
    use pi_durable_rs_ai::types::{
        AnyModel, BaseModel, ClassifierContext, ClassifierModel, ClassifierOptions,
        ClassifierResult, ClassifierStopReason, FetchFunction, ModelType, ProviderClassifier,
    };
    use pi_durable_rs_coding_agent::core::auth_storage::AuthStorage;
    use pi_durable_rs_coding_agent::core::model_runtime::{
        CreateModelRuntimeOptions, ModelRuntime,
    };
    use pi_durable_rs_coding_agent::core::provider_composer::{
        ProviderConfigInput, ProviderModelConfig,
    };

    fn context_json() -> Value {
        json!({
            "state": { "text": "Looks good" },
            "questions": {
                "approved": {
                    "type": "bool",
                    "instructions": "Does this express approval?",
                    "criteria": { "true": "Approval", "false": "No approval" },
                },
            },
        })
    }

    fn context() -> ClassifierContext {
        serde_json::from_value(context_json()).unwrap()
    }

    fn image() -> Value {
        json!({ "type": "image", "data": "cG5n", "mimeType": "image/png" })
    }

    fn none() -> AuthOperationOptions {
        AuthOperationOptions::default()
    }

    struct TestRuntime {
        runtime: ModelRuntime,
        _dir: Option<tempfile::TempDir>,
    }

    impl std::ops::Deref for TestRuntime {
        type Target = ModelRuntime;
        fn deref(&self) -> &ModelRuntime {
            &self.runtime
        }
    }

    /// Removes TYPESAFE_API_KEY from the process environment, once. The case expects the typesafe provider to be
    /// unconfigured until it sets a runtime key; a developer or agent shell that exports the key would otherwise
    /// configure it and send the unconfigured request to the real service.
    fn without_typesafe_env_key() {
        static REMOVED: std::sync::Once = std::sync::Once::new();
        // SAFETY: no test of this target writes TYPESAFE_API_KEY, and the runtimes read it only through
        // `std::env::var`, which takes the same lock of std's as `remove_var`.
        REMOVED.call_once(|| unsafe { std::env::remove_var("TYPESAFE_API_KEY") });
    }

    async fn create_runtime(models_json: Option<Value>) -> TestRuntime {
        without_typesafe_env_key();
        let mut dir = None;
        let mut models_path = None;
        if let Some(models_json) = models_json {
            let temp = tempfile::Builder::new()
                .prefix("pi-classifiers-")
                .tempdir()
                .unwrap();
            let path = temp.path().join("models.json");
            std::fs::write(&path, pi_durable_rs_js::stringify(&models_json)).unwrap();
            models_path = Some(path.to_string_lossy().into_owned());
            dir = Some(temp);
        }
        let runtime = ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(Arc::new(AuthStorage::in_memory(None))),
            models_store: Some(Arc::new(InMemoryModelsStore::new())),
            models_path: Some(models_path),
            allow_model_network: Some(false),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap();
        TestRuntime { runtime, _dir: dir }
    }

    /// `Response.json(body)`.
    fn json_response(body: Value) -> reqwest::Response {
        http::Response::builder()
            .status(200)
            .header("Content-Type", "application/json")
            .body(pi_durable_rs_js::stringify(&body))
            .unwrap()
            .into()
    }

    /// What the service received: the URL, the JSON body and the headers.
    #[derive(Clone, Debug)]
    struct CapturedRequest {
        url: String,
        body: Map<String, Value>,
        headers: reqwest::header::HeaderMap,
    }

    /// A `fetch` that records every request and answers with an approval.
    fn recording_fetch(requests: Arc<Mutex<Vec<CapturedRequest>>>) -> FetchFunction {
        Arc::new(move |request: reqwest::Request| {
            let body = request
                .body()
                .and_then(reqwest::Body::as_bytes)
                .map(|bytes| serde_json::from_slice::<Value>(bytes).unwrap())
                .and_then(|body| body.as_object().cloned())
                .unwrap_or_default();
            requests.lock().push(CapturedRequest {
                url: request.url().to_string(),
                body,
                headers: request.headers().clone(),
            });
            async {
                Ok(json_response(
                    json!({ "answers": { "approved": { "type": "noul", "noul": 0.8 } } }),
                ))
            }
            .boxed()
        })
    }

    fn classifier(runtime: &ModelRuntime, provider: &str, id: &str) -> ClassifierModel {
        match runtime.get_model_of_type(ModelType::Classifier, provider, id) {
            Some(AnyModel::Classifier(model)) => model,
            other => panic!("expected the classifier model {provider}/{id}, got {other:?}"),
        }
    }

    /// Classifies one image and returns the request body and headers the service received.
    async fn capture_image_request(
        runtime: &ModelRuntime,
        provider: &str,
        id: &str,
    ) -> CapturedRequest {
        runtime
            .set_runtime_api_key(provider, "secret", none())
            .await
            .unwrap();
        let model = classifier(runtime, provider, id);
        let requests: Arc<Mutex<Vec<CapturedRequest>>> = Arc::default();
        let mut classify_context = context_json();
        classify_context["images"] = json!([image()]);
        let mut options = ClassifierOptions::default();
        options.base.fetch = Some(recording_fetch(requests.clone()));
        let result = runtime
            .classify(
                &model,
                &serde_json::from_value(classify_context).unwrap(),
                Some(ModelsOptions::from(options)),
            )
            .await;
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        let requests = requests.lock().clone();
        assert_eq!(requests.len(), 1);
        requests.into_iter().next().unwrap()
    }

    #[tokio::test]
    async fn lists_jev_separately_and_classifies_with_runtime_resolved_auth() {
        let runtime = create_runtime(None).await;
        let jev = classifier(&runtime, "typesafe", "jev-latest");
        assert_eq!(
            AnyModel::Classifier(jev.clone()).model_type(),
            ModelType::Classifier
        );
        assert_eq!(runtime.get_model("typesafe", "jev-latest"), None);

        let unconfigured = runtime.classify(&jev, &context(), None).await;
        assert_eq!(unconfigured.stop_reason, ClassifierStopReason::Error);
        assert!(
            unconfigured
                .error_message
                .as_deref()
                .unwrap_or_default()
                .contains("not configured")
        );

        runtime
            .set_runtime_api_key("typesafe", "sk-typesafe", none())
            .await
            .unwrap();
        assert_eq!(
            runtime
                .get_available_of_type(ModelType::Classifier, Some("typesafe"), none())
                .await
                .unwrap(),
            vec![AnyModel::Classifier(jev.clone())]
        );
        let authorizations: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        let fetch: FetchFunction = {
            let authorizations = authorizations.clone();
            Arc::new(move |request: reqwest::Request| {
                authorizations.lock().push(
                    request
                        .headers()
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned),
                );
                async {
                    Ok(json_response(
                        json!({ "answers": { "approved": { "type": "noul", "noul": 0.8 } } }),
                    ))
                }
                .boxed()
            })
        };
        let mut options = ClassifierOptions::default();
        options.base.fetch = Some(fetch);
        let result = runtime
            .classify(&jev, &context(), Some(ModelsOptions::from(options)))
            .await;
        for authorization in authorizations.lock().iter() {
            assert_eq!(authorization.as_deref(), Some("Bearer sk-typesafe"));
        }
        assert_eq!(
            serde_json::to_value(&result.answers["approved"]).unwrap(),
            json!({ "type": "bool", "probability": 0.8 })
        );
    }

    #[tokio::test]
    #[ignore = "needs the openrouter provider, which pi-ai does not have"]
    async fn keeps_openrouter_s_image_form_when_models_json_routes_openrouter_through_a_proxy() {
        let runtime = create_runtime(Some(json!({
            "providers": { "openrouter": { "baseUrl": "https://proxy.example.com/v1" } },
        })))
        .await;

        let request = capture_image_request(&runtime, "openrouter", "typesafe/jev-1.14").await;

        // OpenRouter answers TypeSafe `assets` with 200 but drops the images.
        assert_eq!(request.url, "https://proxy.example.com/v1/systemone");
        assert_eq!(
            request.body.get("state"),
            Some(&json!([
                { "type": "image_url", "image_url": { "url": "data:image/png;base64,cG5n" } },
                context_json()["state"],
            ]))
        );
        assert!(!request.body.contains_key("assets"));
        assert!(!request.headers.contains_key("typesafe-danger-zone-images"));
    }

    #[tokio::test]
    async fn applies_provider_compat_from_models_json_to_classifier_models() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "typesafe": {
                    "baseUrl": "https://proxy.example.com/v1",
                    "compat": { "imageInput": "state-image-urls", "sendImageOptInHeader": false },
                },
            },
        })))
        .await;

        let request = capture_image_request(&runtime, "typesafe", "jev-latest").await;

        assert_eq!(request.url, "https://proxy.example.com/v1/systemone");
        assert_eq!(
            request.body.get("state"),
            Some(&json!([
                { "type": "image_url", "image_url": { "url": "data:image/png;base64,cG5n" } },
                context_json()["state"],
            ]))
        );
        assert!(!request.headers.contains_key("typesafe-danger-zone-images"));
    }

    fn approval_fetch(urls: Arc<Mutex<Vec<String>>>) -> FetchFunction {
        Arc::new(move |request: reqwest::Request| {
            urls.lock().push(request.url().to_string());
            async {
                Ok(json_response(
                    json!({ "answers": { "approved": { "type": "noul", "noul": 0.8 } } }),
                ))
            }
            .boxed()
        })
    }

    fn fetch_options(fetch: FetchFunction) -> Option<ModelsOptions<ClassifierOptions>> {
        let mut options = ClassifierOptions::default();
        options.base.fetch = Some(fetch);
        Some(ModelsOptions::from(options))
    }

    fn compat(value: Value) -> Option<Map<String, Value>> {
        value.as_object().cloned()
    }

    // #12140
    #[tokio::test]
    async fn declares_a_classifier_on_a_custom_provider_next_to_a_chat_model_with_the_same_id() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "home": {
                    "baseUrl": "http://grace:4000/v1",
                    "api": "openai-completions",
                    "apiKey": "home-key",
                    "models": [
                        { "id": "gemma4" },
                        { "type": "classifier", "id": "gemma4", "api": "typesafe-system-one", "contextWindow": 32768 },
                    ],
                },
            },
        })))
        .await;
        assert_eq!(runtime.get_error(), None);
        assert_eq!(
            runtime.get_model("home", "gemma4").map(|model| model.api),
            Some("openai-completions".to_owned())
        );
        let gemma = classifier(&runtime, "home", "gemma4");
        assert_eq!(gemma.api, "typesafe-system-one");
        assert_eq!(gemma.context_window, 32768.0);

        // pi-ai's built-in typesafe-system-one implementation serves a provider that has none.
        let requests: Arc<Mutex<Vec<CapturedRequest>>> = Arc::default();
        let result = runtime
            .classify(
                &gemma,
                &context(),
                fetch_options(recording_fetch(requests.clone())),
            )
            .await;
        assert_eq!(result.error_message, None);
        assert_eq!(
            serde_json::to_value(&result.answers["approved"]).unwrap(),
            json!({ "type": "bool", "probability": 0.8 })
        );
        let requests = requests.lock().clone();
        let sent: Vec<(&str, Option<&str>)> = requests
            .iter()
            .map(|request| {
                (
                    request.url.as_str(),
                    request
                        .headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok()),
                )
            })
            .collect();
        assert_eq!(
            sent,
            [("http://grace:4000/v1/systemone", Some("Bearer home-key"))]
        );
    }

    /// The error of a runtime created with `models_json`.
    async fn models_json_error(models_json: Value) -> String {
        create_runtime(Some(models_json))
            .await
            .get_error()
            .unwrap_or_default()
    }

    // #12140
    #[tokio::test]
    async fn rejects_an_entry_without_type_on_a_classifier_api() {
        let error = models_json_error(json!({
            "providers": {
                "home": {
                    "baseUrl": "http://grace:4000/v1",
                    "apiKey": "home-key",
                    "models": [{ "id": "my-jev", "api": "typesafe-system-one" }],
                },
            },
        }))
        .await;
        assert!(
            error.contains(
                "\"typesafe-system-one\" is a classifier API. Set \"type\": \"classifier\"."
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rejects_an_entry_without_type_on_a_classifier_api_without_an_implementation() {
        let error = models_json_error(json!({
            "providers": {
                "home": {
                    "baseUrl": "http://h/v1",
                    "apiKey": "k",
                    "models": [{ "id": "x", "api": "llama-cpp-classify" }],
                },
            },
        }))
        .await;
        assert!(
            error.contains(
                "Provider home, model x: \"llama-cpp-classify\" is a classifier API. Set \"type\": \"classifier\"."
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn replaces_a_built_in_classifier_with_an_entry_of_the_same_type_and_id() {
        let built_in = classifier(
            &create_runtime(None).await.runtime,
            "typesafe",
            "jev-latest",
        );
        let runtime = create_runtime(Some(json!({
            "providers": {
                "typesafe": {
                    "models": [
                        { "type": "classifier", "id": "jev-latest", "name": "Jev (local)", "contextWindow": 1000 },
                    ],
                },
            },
        })))
        .await;
        let jevs: Vec<AnyModel> = runtime
            .get_models_of_type(ModelType::Classifier, Some("typesafe"))
            .into_iter()
            .filter(|model| model.id() == "jev-latest")
            .collect();
        assert_eq!(jevs.len(), 1);
        // api and baseUrl come from the built-in model it replaces.
        let jev = classifier(&runtime, "typesafe", "jev-latest");
        assert_eq!(jev.name, "Jev (local)");
        assert_eq!(jev.api, built_in.api);
        assert_eq!(jev.base_url, built_in.base_url);
        assert_eq!(jev.context_window, 1000.0);
    }

    // #11223
    #[tokio::test]
    async fn applies_classifier_model_overrides_including_headers() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "typesafe": {
                    "classifierModelOverrides": {
                        "jev-latest": {
                            "name": "Jev (renamed)",
                            "contextWindow": 2000,
                            "inputLimits": { "images": { "maxPerRequest": 2 } },
                            "headers": { "X-Classifier": "yes" },
                        },
                    },
                },
            },
        })))
        .await;
        let jev = classifier(&runtime, "typesafe", "jev-latest");
        assert_eq!(jev.name, "Jev (renamed)");
        assert_eq!(jev.context_window, 2000.0);
        assert_eq!(
            jev.input_limits
                .and_then(|limits| limits.images)
                .and_then(|images| images.max_per_request),
            Some(2.0)
        );

        let request = capture_image_request(&runtime, "typesafe", "jev-latest").await;
        assert_eq!(
            request
                .headers
                .get("x-classifier")
                .and_then(|value| value.to_str().ok()),
            Some("yes")
        );
    }

    #[tokio::test]
    async fn applies_model_overrides_to_chat_models_only() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "typesafe": {
                    "modelOverrides": { "jev-latest": { "name": "Chat name", "headers": { "X-Chat": "yes" } } },
                },
            },
        })))
        .await;
        assert_ne!(
            classifier(&runtime, "typesafe", "jev-latest").name,
            "Chat name"
        );

        let request = capture_image_request(&runtime, "typesafe", "jev-latest").await;
        assert!(!request.headers.contains_key("x-chat"));
    }

    #[tokio::test]
    async fn requires_api_on_a_new_classifier_entry() {
        let error = models_json_error(json!({
            "providers": {
                "typesafe": { "models": [{ "type": "classifier", "id": "jev-next", "contextWindow": 1000 }] },
            },
        }))
        .await;
        assert!(
            error.contains("no \"api\" specified. Set it on the classifier model."),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rejects_a_built_in_api_of_another_model_type() {
        let error = models_json_error(json!({
            "providers": {
                "home": {
                    "baseUrl": "http://grace:4000/v1",
                    "apiKey": "home-key",
                    "models": [
                        { "type": "classifier", "id": "chatty", "api": "anthropic-messages", "contextWindow": 1000 },
                    ],
                },
            },
        }))
        .await;
        assert!(
            error.contains(
                "\"anthropic-messages\" is a chat API. Remove \"type\" or set it to \"chat\"."
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn leaves_built_in_classifier_compat_alone_for_provider_compat_without_system_one_fields()
    {
        let before = classifier(
            &create_runtime(None).await.runtime,
            "typesafe",
            "jev-latest",
        );
        let runtime = create_runtime(Some(json!({
            "providers": { "typesafe": { "compat": { "supportsStore": false } } },
        })))
        .await;
        assert_eq!(
            classifier(&runtime, "typesafe", "jev-latest").compat,
            before.compat
        );
    }

    #[tokio::test]
    async fn rejects_an_extension_chat_model_on_a_classifier_api_without_its_own_stream_simple() {
        let runtime = create_runtime(None).await;
        let error = runtime
            .register_provider(
                "ext-chat",
                ProviderConfigInput {
                    base_url: Some("https://ext.test/v1".to_owned()),
                    api_key: Some("ext-key".to_owned()),
                    api: Some("typesafe-system-one".to_owned()),
                    models: Some(Vec::from([serde_json::from_value::<ProviderModelConfig>(
                        json!({
                            "id": "jev",
                            "name": "Jev",
                            "reasoning": false,
                            "input": ["text"],
                            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                            "contextWindow": 1000,
                            "maxTokens": 100,
                        }),
                    )
                    .unwrap()])),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap_err();
        assert!(
            error.0.contains(
                "\"typesafe-system-one\" is a classifier API. Set \"type\": \"classifier\"."
            ),
            "{}",
            error.0
        );
    }

    #[tokio::test]
    async fn gives_classifier_models_only_the_system_one_fields_of_the_provider_compat() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "home": {
                    "baseUrl": "http://grace:4000/v1",
                    "apiKey": "home-key",
                    "compat": { "supportsStore": false, "imageInput": "state-image-urls" },
                    "models": [
                        { "type": "classifier", "id": "jev", "api": "typesafe-system-one", "contextWindow": 1000 },
                    ],
                },
            },
        })))
        .await;
        assert_eq!(
            classifier(&runtime, "home", "jev").compat,
            compat(json!({ "imageInput": "state-image-urls" }))
        );
    }

    #[tokio::test]
    async fn reports_an_unknown_classifier_api_instead_of_sending_it_to_the_base_provider() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "typesafe": {
                    "models": [
                        {
                            "type": "classifier",
                            "id": "typo",
                            "api": "openai-decision",
                            "baseUrl": "https://x.test",
                            "contextWindow": 1000,
                        },
                    ],
                },
            },
        })))
        .await;
        runtime
            .set_runtime_api_key("typesafe", "secret", none())
            .await
            .unwrap();
        let urls: Arc<Mutex<Vec<String>>> = Arc::default();
        let result = runtime
            .classify(
                &classifier(&runtime, "typesafe", "typo"),
                &context(),
                fetch_options(approval_fetch(urls.clone())),
            )
            .await;
        assert!(urls.lock().is_empty());
        let error = result.error_message.unwrap_or_default();
        assert!(
            error.contains("has no classifier implementation for \"openai-decision\""),
            "{error}"
        );
    }

    #[tokio::test]
    async fn lets_override_headers_win_over_extension_model_headers() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "ext-jev": { "classifierModelOverrides": { "jev": { "headers": { "X-Route": "replacement" } } } },
            },
        })))
        .await;
        // The extension brings no classifiers map: pi-ai's built-in typesafe-system-one serves the model.
        runtime
            .register_provider(
                "ext-jev",
                ProviderConfigInput {
                    base_url: Some("https://ext.test/v1".to_owned()),
                    api_key: Some("ext-key".to_owned()),
                    models: Some(Vec::from([serde_json::from_value::<ProviderModelConfig>(
                        json!({
                            "type": "classifier",
                            "id": "jev",
                            "name": "Jev",
                            "api": "typesafe-system-one",
                            "input": ["text", "image"],
                            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                            "contextWindow": 1000,
                            "headers": { "X-Route": "original" },
                        }),
                    )
                    .unwrap()])),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();

        let request = capture_image_request(&runtime, "ext-jev", "jev").await;
        assert_eq!(request.url, "https://ext.test/v1/systemone");
        assert_eq!(
            request
                .headers
                .get("x-route")
                .and_then(|value| value.to_str().ok()),
            Some("replacement")
        );
    }

    /// An api-key auth method that always resolves `key`.
    fn fixed_key_auth(key: &'static str) -> ProviderAuth {
        ProviderAuth {
            api_key: Some(ApiKeyAuth {
                name: "Native key".to_owned(),
                login: None,
                check: None,
                resolve: Arc::new(move |_input| {
                    async move {
                        Ok(Some(AuthResult {
                            auth: ModelAuth {
                                api_key: Some(key.to_owned()),
                                ..ModelAuth::default()
                            },
                            ..AuthResult::default()
                        }))
                    }
                    .boxed()
                }),
            }),
            oauth: None,
        }
    }

    #[tokio::test]
    async fn uses_the_base_provider_s_classifier_implementation_only_for_the_apis_it_lists() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "native": {
                    "models": [
                        {
                            "type": "classifier",
                            "id": "tuned",
                            "api": "test-native-classifier",
                            "baseUrl": "https://native.test/v1",
                            "contextWindow": 1000,
                        },
                        {
                            "type": "classifier",
                            "id": "jev-direct",
                            "api": "typesafe-system-one",
                            "baseUrl": "https://jev.test/v1",
                            "contextWindow": 1000,
                        },
                    ],
                },
            },
        })))
        .await;
        let native_calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let recorded = native_calls.clone();
        runtime
            .register_native_provider(
                create_provider(CreateProviderOptions {
                    id: "native".to_owned(),
                    auth: fixed_key_auth("native-key"),
                    classifiers: Some(IndexMap::from([(
                        "test-native-classifier".to_owned(),
                        ProviderClassifier {
                            classify: Arc::new(move |model, _context, _options| {
                                recorded.lock().push(model.id.clone());
                                let result = ClassifierResult {
                                    api: model.api.clone(),
                                    provider: model.provider.clone(),
                                    model: model.id.clone(),
                                    ..ClassifierResult::default()
                                };
                                async move { Ok(result) }.boxed()
                            }),
                        },
                    )])),
                    ..CreateProviderOptions::default()
                })
                .unwrap(),
            )
            .unwrap();
        let urls: Arc<Mutex<Vec<String>>> = Arc::default();
        let tuned = runtime
            .classify(
                &classifier(&runtime, "native", "tuned"),
                &context(),
                fetch_options(approval_fetch(urls.clone())),
            )
            .await;
        assert_eq!(tuned.error_message, None);
        let direct = runtime
            .classify(
                &classifier(&runtime, "native", "jev-direct"),
                &context(),
                fetch_options(approval_fetch(urls.clone())),
            )
            .await;
        assert_eq!(direct.error_message, None);
        assert_eq!(*native_calls.lock(), ["tuned"]);
        assert_eq!(*urls.lock(), ["https://jev.test/v1/systemone"]);
    }
}
