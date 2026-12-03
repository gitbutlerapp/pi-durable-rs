//! Port of packages/coding-agent/test/model-runtime-classifiers.test.ts at upstream 0b251093e.
//!
//! The typesafe cases run against the typesafe provider of `builtinProviders()`. The openrouter case needs the
//! openrouter provider, which comes in phase 7, so it is ported and ignored. The cases remove TYPESAFE_API_KEY from
//! the process environment first, so a shell that exports it cannot configure the provider. The `fetch` option is a closure that records each
//! `reqwest::Request` and answers with a JSON response; `createRuntime(modelsJson)` writes models.json into a
//! `tempfile` directory that lives as long as the returned `TestRuntime`.

mod modelruntime_classifiers {
    use std::sync::Arc;

    use futures::FutureExt;
    use parking_lot::Mutex;
    use serde_json::{Map, Value, json};

    use pi_ai::auth::types::AuthOperationOptions;
    use pi_ai::models::{Models, ModelsOptions};
    use pi_ai::models_store::InMemoryModelsStore;
    use pi_ai::types::{
        AnyModel, ClassifierContext, ClassifierModel, ClassifierOptions, ClassifierStopReason,
        FetchFunction, ModelType,
    };
    use pi_coding_agent::core::auth_storage::AuthStorage;
    use pi_coding_agent::core::model_runtime::{CreateModelRuntimeOptions, ModelRuntime};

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

    /// Removes TYPESAFE_API_KEY from the process environment, once. Upstream's case expects the typesafe provider to
    /// be unconfigured until it sets a runtime key, as it is in upstream's CI; a developer or agent shell that exports
    /// the key would otherwise configure it and send the unconfigured request to the real service.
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
            std::fs::write(&path, pi_js::stringify(&models_json)).unwrap();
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
            .body(pi_js::stringify(&body))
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
    #[ignore = "phase 7: openrouter provider; stays: the app classifies only with typesafe and has credentials for no image model"]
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
}
