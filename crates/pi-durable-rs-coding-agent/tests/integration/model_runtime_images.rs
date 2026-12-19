//! `createRuntime(modelsJson)` writes models.json into a `tempfile` directory that lives as long as the returned
//! `TestRuntime`, which stands in for the `afterEach` cleanup.

mod modelruntime_image_generation {
    use std::sync::Arc;

    use futures::FutureExt;
    use indexmap::IndexMap;
    use parking_lot::Mutex;
    use serde_json::{Value, json};

    use pi_durable_rs_ai::auth::types::{
        ApiKeyAuth, AuthOperationOptions, AuthResult, ModelAuth, ProviderAuth,
    };
    use pi_durable_rs_ai::images_api_registry::{ImagesApiProvider, register_images_api_provider};
    use pi_durable_rs_ai::models::{
        AuthTarget, CreateProviderOptions, Models, ModelsOptions, create_provider,
    };
    use pi_durable_rs_ai::models_store::InMemoryModelsStore;
    use pi_durable_rs_ai::types::{
        AnyModel, AssistantImages, BaseModel, ClassifierContext, ClassifierModel, ClassifierResult,
        ClassifierStopReason, ImageModel, ImageModelOutput, ImagesContext, ImagesOptions,
        ImagesStopReason, Model, ModelType, ProviderClassifier, ProviderHeaders, ProviderImages,
    };
    use pi_durable_rs_ai::utils::model_operations::is_model_type;
    use pi_durable_rs_coding_agent::core::auth_storage::AuthStorage;
    use pi_durable_rs_coding_agent::core::model_runtime::{
        CreateModelRuntimeOptions, ModelRuntime,
    };
    use pi_durable_rs_coding_agent::core::provider_composer::{
        ProviderConfigInput, ProviderModelConfig,
    };
    use pi_durable_rs_js::abort::AbortController;

    fn image_model_json(provider: &str, id: &str) -> Value {
        json!({
            "type": "image",
            "id": id,
            "name": id,
            "api": "test-images",
            "provider": provider,
            "baseUrl": "https://images.test/v1",
            "input": ["text"],
            "output": ["image"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        })
    }

    fn image_model(provider: &str, id: &str) -> ImageModel {
        serde_json::from_value(image_model_json(provider, id)).unwrap()
    }

    fn classifier_model_json(provider: &str, id: &str) -> Value {
        json!({
            "type": "classifier",
            "id": id,
            "name": id,
            "api": "test-classifier",
            "provider": provider,
            "baseUrl": "https://classifier.test/v1",
            "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 1000,
        })
    }

    fn classifier_model(provider: &str, id: &str) -> ClassifierModel {
        serde_json::from_value(classifier_model_json(provider, id)).unwrap()
    }

    fn context() -> ImagesContext {
        serde_json::from_value(json!({ "input": [{ "type": "text", "text": "a red circle" }] }))
            .unwrap()
    }

    fn classifier_context() -> ClassifierContext {
        serde_json::from_value(json!({
            "state": { "text": "Looks good" },
            "questions": {
                "approved": {
                    "type": "bool",
                    "instructions": "Does this express approval?",
                    "criteria": { "true": "Approval", "false": "No approval" },
                },
            },
        }))
        .unwrap()
    }

    fn ok_image_result(model: &ImageModel) -> AssistantImages {
        serde_json::from_value(json!({
            "api": model.api,
            "provider": model.provider,
            "model": model.id,
            "output": [{ "type": "image", "data": "aGk=", "mimeType": "image/png" }],
            "stopReason": "stop",
            "timestamp": 0,
        }))
        .unwrap()
    }

    fn none() -> AuthOperationOptions {
        AuthOperationOptions::default()
    }

    /// An api-key auth method that resolves a stored or runtime key.
    fn key_auth(name: &str) -> ProviderAuth {
        ProviderAuth {
            api_key: Some(ApiKeyAuth {
                name: name.into(),
                login: None,
                check: None,
                resolve: Arc::new(|input| {
                    async move {
                        Ok(input
                            .credential
                            .and_then(|credential| credential.key)
                            .filter(|key| !key.is_empty())
                            .map(|key| AuthResult {
                                auth: ModelAuth {
                                    api_key: Some(key),
                                    ..ModelAuth::default()
                                },
                                source: Some("stored".into()),
                                ..AuthResult::default()
                            }))
                    }
                    .boxed()
                }),
            }),
            oauth: None,
        }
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

    async fn create_runtime(models_json: Option<Value>) -> TestRuntime {
        let mut dir = None;
        let mut models_path = None;
        if let Some(models_json) = models_json {
            let temp = tempfile::Builder::new()
                .prefix("pi-images-")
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

    fn model_type_name(model: &AnyModel) -> &'static str {
        match model.model_type() {
            ModelType::Chat => "chat",
            ModelType::Image => "image",
            ModelType::Classifier => "classifier",
        }
    }

    #[tokio::test]
    #[ignore = "needs the openrouter provider, which pi-ai does not have"]
    async fn lists_built_in_openrouter_image_models_separately_from_chat_models() {
        let runtime = create_runtime(None).await;
        let images = runtime.get_models_of_type(ModelType::Image, Some("openrouter"));
        assert!(!images.is_empty());
        assert!(
            runtime
                .get_models(Some("openrouter"))
                .into_iter()
                .all(|model| is_model_type(&AnyModel::Chat(model), ModelType::Chat))
        );
        assert_eq!(
            runtime.get_model_of_type(ModelType::Image, "openrouter", images[0].id()),
            Some(images[0].clone())
        );
        assert_eq!(
            runtime
                .get_model("openrouter", "google/gemini-3-pro-image")
                .map(|model| model.api),
            Some("openai-completions".to_owned())
        );
        assert_eq!(
            runtime
                .get_model_of_type(ModelType::Image, "openrouter", "google/gemini-3-pro-image")
                .map(|model| model.model_type()),
            Some(ModelType::Image)
        );
        let classifiers = runtime.get_models_of_type(ModelType::Classifier, Some("openrouter"));
        assert_eq!(
            runtime.get_all_models(Some("openrouter")).len(),
            runtime.get_models(Some("openrouter")).len() + images.len() + classifiers.len()
        );
    }

    #[tokio::test]
    async fn extension_model_lists_replace_undeclared_models_of_every_operation() {
        let runtime = create_runtime(None).await;
        let chat_json = json!({
            "id": "built-in-chat",
            "name": "Built-in chat",
            "api": "test-chat",
            "provider": "mixed",
            "baseUrl": "https://built-in.test/v1",
            "reasoning": false,
            "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 1000,
            "maxTokens": 100,
        });
        let chat: Model = serde_json::from_value(chat_json.clone()).unwrap();
        let images: IndexMap<String, ProviderImages> = [(
            "test-images".to_owned(),
            ProviderImages {
                generate_images: Arc::new(|model, _context, _options| {
                    let result = ok_image_result(model);
                    async move { Ok(result) }.boxed()
                }),
            },
        )]
        .into_iter()
        .collect();
        runtime
            .register_native_provider(
                create_provider(CreateProviderOptions {
                    id: "mixed".into(),
                    auth: ProviderAuth {
                        api_key: Some(ApiKeyAuth {
                            name: "Mixed key".into(),
                            login: None,
                            check: None,
                            resolve: Arc::new(|_| {
                                async { Ok(Some(AuthResult::default())) }.boxed()
                            }),
                        }),
                        oauth: None,
                    },
                    models: vec![
                        AnyModel::Chat(chat),
                        AnyModel::Image(image_model("mixed", "built-in-image")),
                        AnyModel::Classifier(classifier_model("mixed", "built-in-classifier")),
                    ],
                    images: Some(images),
                    ..CreateProviderOptions::default()
                })
                .unwrap(),
            )
            .unwrap();

        let mut extension_chat = chat_json;
        extension_chat["id"] = json!("extension-chat");
        extension_chat["name"] = json!("Extension chat");
        extension_chat["baseUrl"] = json!("https://chat-proxy.test/v1");
        runtime
            .register_provider(
                "mixed",
                ProviderConfigInput {
                    api_key: Some("extension-secret".into()),
                    models: Some(vec![
                        serde_json::from_value::<ProviderModelConfig>(extension_chat).unwrap(),
                    ]),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();

        assert_eq!(
            runtime
                .get_all_models(Some("mixed"))
                .iter()
                .map(|model| (model_type_name(model), model.id().to_owned()))
                .collect::<Vec<_>>(),
            vec![("chat", "extension-chat".to_owned())]
        );
        assert_eq!(
            runtime
                .get_model("mixed", "extension-chat")
                .map(|model| model.base_url),
            Some("https://chat-proxy.test/v1".to_owned())
        );
        assert_eq!(
            runtime.get_models_of_type(ModelType::Image, Some("mixed")),
            vec![]
        );
        assert_eq!(
            runtime.get_models_of_type(ModelType::Classifier, Some("mixed")),
            vec![]
        );
    }

    #[tokio::test]
    async fn registers_extension_image_and_classifier_models_with_their_implementations() {
        let runtime = create_runtime(None).await;
        type Observed = (Option<String>, Option<ProviderHeaders>);
        let observed: Arc<Mutex<Vec<Observed>>> = Arc::default();
        let mut image_json = image_model_json("ignored", "shared");
        image_json["headers"] = json!({ "X-Operation": "image" });
        let mut classifier_json = classifier_model_json("ignored", "shared");
        classifier_json["headers"] = json!({ "X-Operation": "classifier" });
        runtime
            .register_provider(
                "extension-operations",
                ProviderConfigInput {
                    api_key: Some("extension-secret".into()),
                    models: Some(vec![
                        serde_json::from_value(image_json).unwrap(),
                        serde_json::from_value(classifier_json).unwrap(),
                    ]),
                    images: Some(
                        [(
                            "test-images".to_owned(),
                            ProviderImages {
                                generate_images: {
                                    let observed = observed.clone();
                                    Arc::new(move |model, _context, options| {
                                        let options = options.unwrap_or_default();
                                        observed.lock().push((
                                            options.base.api_key.clone(),
                                            options.base.headers.clone(),
                                        ));
                                        let result = ok_image_result(model);
                                        async move { Ok(result) }.boxed()
                                    })
                                },
                            },
                        )]
                        .into_iter()
                        .collect(),
                    ),
                    classifiers: Some(
                        [(
                            "test-classifier".to_owned(),
                            ProviderClassifier {
                                classify: {
                                    let observed = observed.clone();
                                    Arc::new(move |model, _context, options| {
                                        let options = options.unwrap_or_default();
                                        observed.lock().push((
                                            options.base.api_key.clone(),
                                            options.base.headers.clone(),
                                        ));
                                        let result: ClassifierResult =
                                            serde_json::from_value(json!({
                                                "api": model.api,
                                                "provider": model.provider,
                                                "model": model.id,
                                                "answers": {
                                                    "approved": { "type": "bool", "probability": 0.9 },
                                                },
                                                "stopReason": "stop",
                                                "timestamp": 0,
                                            }))
                                            .unwrap();
                                        async move { Ok(result) }.boxed()
                                    })
                                },
                            },
                        )]
                        .into_iter()
                        .collect(),
                    ),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();

        let Some(AnyModel::Image(image)) =
            runtime.get_model_of_type(ModelType::Image, "extension-operations", "shared")
        else {
            panic!("expected the image model");
        };
        let Some(AnyModel::Classifier(classifier)) =
            runtime.get_model_of_type(ModelType::Classifier, "extension-operations", "shared")
        else {
            panic!("expected the classifier model");
        };
        assert_eq!(
            runtime
                .generate_images(&image, &context(), None)
                .await
                .stop_reason,
            ImagesStopReason::Stop
        );
        assert_eq!(
            runtime
                .classify(&classifier, &classifier_context(), None)
                .await
                .stop_reason,
            ClassifierStopReason::Stop
        );
        let headers = |value: Value| -> Option<ProviderHeaders> {
            Some(serde_json::from_value(value).unwrap())
        };
        assert_eq!(
            observed.lock().clone(),
            vec![
                (
                    Some("extension-secret".to_owned()),
                    headers(json!({ "X-Operation": "image" }))
                ),
                (
                    Some("extension-secret".to_owned()),
                    headers(json!({ "X-Operation": "classifier" }))
                ),
            ]
        );
    }

    #[tokio::test]
    async fn generates_images_through_a_native_provider_with_runtime_resolved_auth() {
        let runtime = create_runtime(None).await;
        type Call = (AnyModel, Option<ImagesOptions>);
        let calls: Arc<Mutex<Vec<Call>>> = Arc::default();
        runtime
            .register_native_provider(
                create_provider(CreateProviderOptions {
                    id: "pixels".into(),
                    auth: key_auth("Pixels key"),
                    models: vec![AnyModel::Image(image_model("pixels", "flux"))],
                    images: Some(
                        [(
                            "test-images".to_owned(),
                            ProviderImages {
                                generate_images: {
                                    let calls = calls.clone();
                                    Arc::new(move |model, _context, options| {
                                        calls
                                            .lock()
                                            .push((AnyModel::Image(model.clone()), options));
                                        let result = ok_image_result(model);
                                        async move { Ok(result) }.boxed()
                                    })
                                },
                            },
                        )]
                        .into_iter()
                        .collect(),
                    ),
                    ..CreateProviderOptions::default()
                })
                .unwrap(),
            )
            .unwrap();
        let Some(AnyModel::Image(model)) =
            runtime.get_model_of_type(ModelType::Image, "pixels", "flux")
        else {
            panic!("expected the image model");
        };

        let unconfigured = runtime.generate_images(&model, &context(), None).await;
        assert_eq!(unconfigured.stop_reason, ImagesStopReason::Error);
        assert!(
            unconfigured
                .error_message
                .as_deref()
                .unwrap_or_default()
                .contains("not configured")
        );
        assert!(calls.lock().is_empty());

        let controller = AbortController::new();
        controller.abort(None);
        let mut options = ImagesOptions::default();
        options.base.signal = Some(controller.signal().clone());
        let cancelled = runtime
            .generate_images(&model, &context(), Some(ModelsOptions::from(options)))
            .await;
        assert_eq!(cancelled.stop_reason, ImagesStopReason::Aborted);
        assert!(calls.lock().is_empty());

        runtime
            .set_runtime_api_key("pixels", "sk-pixels", none())
            .await
            .unwrap();
        assert_eq!(
            runtime
                .get_available_of_type(ModelType::Image, Some("pixels"), none())
                .await
                .unwrap()
                .iter()
                .map(|entry| entry.id().to_owned())
                .collect::<Vec<_>>(),
            vec!["flux".to_owned()]
        );
        let result = runtime.generate_images(&model, &context(), None).await;
        assert_eq!(result.stop_reason, ImagesStopReason::Stop);
        assert_eq!(
            calls.lock()[0]
                .1
                .as_ref()
                .and_then(|options| options.base.api_key.clone()),
            Some("sk-pixels".to_owned())
        );
    }

    #[tokio::test]
    #[ignore = "needs the openrouter provider, which pi-ai does not have"]
    async fn keeps_image_generation_on_a_built_in_provider_composed_with_models_json_overrides() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "openrouter": {
                    "headers": { "X-Title": "pi" },
                    "modelOverrides": {
                        "openrouter/auto": { "name": "Auto (renamed)" },
                        "google/gemini-3-pro-image": { "headers": { "X-Chat-Only": "yes" } },
                    },
                },
            },
        })))
        .await;
        let provider = runtime.get_provider("openrouter").unwrap();
        assert!(provider.generate_images.is_some());
        assert_eq!(
            runtime
                .get_model("openrouter", "openrouter/auto")
                .map(|model| model.name),
            Some("Auto (renamed)".to_owned())
        );
        assert!(
            !runtime
                .get_models_of_type(ModelType::Image, Some("openrouter"))
                .is_empty()
        );

        // Auth is provider-scoped: the same key serves chat and image models.
        runtime
            .set_runtime_api_key("openrouter", "sk-or", none())
            .await
            .unwrap();
        let chat = AnyModel::Chat(
            runtime
                .get_model("openrouter", "google/gemini-3-pro-image")
                .unwrap(),
        );
        let image = runtime
            .get_model_of_type(ModelType::Image, "openrouter", "google/gemini-3-pro-image")
            .unwrap();
        let chat_auth = runtime
            .get_auth_for(AuthTarget::Model(&chat), Default::default())
            .await
            .unwrap();
        let image_auth = runtime
            .get_auth_for(AuthTarget::Model(&image), Default::default())
            .await
            .unwrap();
        assert_eq!(
            image_auth
                .as_ref()
                .and_then(|auth| auth.auth.api_key.clone()),
            Some("sk-or".to_owned())
        );
        let chat_headers = chat_auth.and_then(|auth| auth.auth.headers).unwrap();
        assert_eq!(chat_headers.get("X-Title"), Some(&Some("pi".to_owned())));
        assert_eq!(
            chat_headers.get("X-Chat-Only"),
            Some(&Some("yes".to_owned()))
        );
        assert_eq!(
            serde_json::to_value(image_auth.and_then(|auth| auth.auth.headers)).unwrap(),
            json!({ "X-Title": "pi" })
        );
    }

    #[tokio::test]
    #[ignore = "needs the openrouter provider, which pi-ai does not have"]
    async fn does_not_add_image_generation_or_classification_to_composed_chat_only_providers() {
        let runtime = create_runtime(Some(json!({
            "providers": { "anthropic": { "headers": { "X-Title": "pi" } } },
        })))
        .await;
        let provider = runtime.get_provider("anthropic").unwrap();
        assert!(provider.generate_images.is_none());
        assert!(provider.classify.is_none());
        assert!(
            runtime
                .get_provider("openrouter")
                .is_some_and(|provider| provider.generate_images.is_some())
        );
        assert!(
            runtime
                .get_provider("typesafe")
                .is_some_and(|provider| provider.classify.is_some())
        );
    }

    /// Registers `api` in pi-ai's image registry with an implementation that records the base URL of each model it
    /// generates for.
    fn register_recording_images_api(api: &str) -> Arc<Mutex<Vec<String>>> {
        let base_urls: Arc<Mutex<Vec<String>>> = Arc::default();
        let recorded = base_urls.clone();
        register_images_api_provider(
            ImagesApiProvider {
                api: api.to_owned(),
                generate_images: Arc::new(move |model, _context, _options| {
                    recorded.lock().push(model.base_url.clone());
                    let result = ok_image_result(&model);
                    async move { Ok(result) }.boxed()
                }),
            },
            None,
        );
        base_urls
    }

    fn image(runtime: &ModelRuntime, provider: &str, id: &str) -> ImageModel {
        match runtime.get_model_of_type(ModelType::Image, provider, id) {
            Some(AnyModel::Image(model)) => model,
            other => panic!("expected the image model {provider}/{id}, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn declares_an_image_model_on_a_custom_provider() {
        let base_urls = register_recording_images_api("test-studio-images");
        let runtime = create_runtime(Some(json!({
            "providers": {
                "studio": {
                    "baseUrl": "https://studio.test/api/v1",
                    "apiKey": "studio-key",
                    "models": [
                        {
                            "type": "image",
                            "id": "flux",
                            "api": "test-studio-images",
                            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                        },
                    ],
                },
            },
        })))
        .await;
        assert_eq!(runtime.get_error(), None);
        assert_eq!(runtime.get_models(Some("studio")), Vec::<Model>::new());
        let flux = image(&runtime, "studio", "flux");
        assert_eq!(flux.api, "test-studio-images");
        assert_eq!(flux.output, [ImageModelOutput::Image]);

        // pi-ai's image registry serves a provider that has no implementation of its own.
        let result = runtime.generate_images(&flux, &context(), None).await;
        assert_eq!(result.error_message, None);
        assert_eq!(
            serde_json::to_value(&result.output).unwrap(),
            json!([{ "type": "image", "data": "aGk=", "mimeType": "image/png" }])
        );
        assert_eq!(*base_urls.lock(), ["https://studio.test/api/v1"]);
    }

    #[tokio::test]
    async fn overrides_a_chat_model_and_an_image_model_with_the_same_id_separately() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "studio": {
                    "baseUrl": "https://studio.test/api/v1",
                    "apiKey": "studio-key",
                    "models": [
                        { "id": "shared", "api": "openai-completions" },
                        { "type": "image", "id": "shared", "api": "test-images" },
                    ],
                    "modelOverrides": { "shared": { "name": "Renamed chat" } },
                    "imageModelOverrides": { "shared": { "name": "Renamed image" } },
                },
            },
        })))
        .await;
        assert_eq!(runtime.get_error(), None);
        assert_eq!(image(&runtime, "studio", "shared").name, "Renamed image");
        assert_eq!(
            runtime
                .get_model("studio", "shared")
                .map(|model| model.name),
            Some("Renamed chat".to_owned())
        );
    }

    #[tokio::test]
    async fn rejects_an_image_model_on_a_classifier_api() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "studio": {
                    "baseUrl": "https://studio.test/api/v1",
                    "apiKey": "studio-key",
                    "models": [{ "type": "image", "id": "flux", "api": "typesafe-system-one" }],
                },
            },
        })))
        .await;
        let error = runtime.get_error().unwrap_or_default();
        assert!(
            error.contains(
                "\"typesafe-system-one\" is a classifier API. Set \"type\": \"classifier\"."
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rejects_an_entry_without_type_on_an_image_api() {
        let runtime = create_runtime(Some(json!({
            "providers": {
                "home": {
                    "baseUrl": "http://h/v1",
                    "apiKey": "k",
                    "models": [{ "id": "x", "api": "openrouter-images" }],
                },
            },
        })))
        .await;
        let error = runtime.get_error().unwrap_or_default();
        assert!(
            error.contains(
                "Provider home, model x: \"openrouter-images\" is an image API. Set \"type\": \"image\"."
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn falls_back_to_registered_image_apis_for_extension_image_models_without_an_implementation()
     {
        let base_urls = register_recording_images_api("test-extension-fallback-images");
        let runtime = create_runtime(None).await;
        let mut flux = image_model_json("ignored", "flux");
        flux["api"] = json!("test-extension-fallback-images");
        flux.as_object_mut().unwrap().shift_remove("baseUrl");
        runtime
            .register_provider(
                "ext-images",
                ProviderConfigInput {
                    base_url: Some("https://ext.test/v1".to_owned()),
                    api_key: Some("ext-key".to_owned()),
                    models: Some(Vec::from([serde_json::from_value::<ProviderModelConfig>(
                        flux,
                    )
                    .unwrap()])),
                    ..ProviderConfigInput::default()
                },
            )
            .unwrap();
        let result = runtime
            .generate_images(&image(&runtime, "ext-images", "flux"), &context(), None)
            .await;
        assert_eq!(result.error_message, None);
        assert_eq!(*base_urls.lock(), ["https://ext.test/v1"]);
    }

    #[tokio::test]
    async fn uses_the_base_provider_s_classifier_for_an_api_it_lists_even_with_no_model_on_it_yet()
    {
        // A provider that discovers its models later starts with none; its own implementation must still win
        // over pi-ai's generic one for a models.json entry on that api.
        let runtime = create_runtime(Some(json!({
            "providers": {
                "native": {
                    "baseUrl": "https://native.test/v1",
                    "models": [
                        { "type": "classifier", "id": "jev", "api": "typesafe-system-one", "contextWindow": 1000 },
                    ],
                },
            },
        })))
        .await;
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let recorded = calls.clone();
        runtime
            .register_native_provider(
                create_provider(CreateProviderOptions {
                    id: "native".to_owned(),
                    auth: ProviderAuth {
                        api_key: Some(ApiKeyAuth {
                            name: "Native key".to_owned(),
                            login: None,
                            check: None,
                            resolve: Arc::new(|_input| {
                                async { Ok(Some(AuthResult::default())) }.boxed()
                            }),
                        }),
                        oauth: None,
                    },
                    classifiers: Some(IndexMap::from([(
                        "typesafe-system-one".to_owned(),
                        ProviderClassifier {
                            classify: Arc::new(move |model, _context, _options| {
                                recorded.lock().push(model.id.clone());
                                let result = ClassifierResult {
                                    api: model.api.clone(),
                                    provider: model.provider.clone(),
                                    model: model.id.clone(),
                                    stop_reason: ClassifierStopReason::Stop,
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
        let Some(AnyModel::Classifier(jev)) =
            runtime.get_model_of_type(ModelType::Classifier, "native", "jev")
        else {
            panic!("expected the classifier model");
        };
        let result = runtime.classify(&jev, &classifier_context(), None).await;
        assert_eq!(result.error_message, None);
        assert_eq!(*calls.lock(), ["jev"]);
    }
}
