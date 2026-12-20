mod provider_composer_chat_routing {
    use std::sync::Arc;

    use futures::FutureExt;
    use indexmap::IndexMap;
    use parking_lot::Mutex;
    use serde_json::json;

    use pi_durable_rs_ai::auth::types::{ApiKeyAuth, AuthResult, ProviderAuth};
    use pi_durable_rs_ai::models::{
        CreateProviderOptions, Models, Provider, ProviderApi, create_provider,
    };
    use pi_durable_rs_ai::models_store::InMemoryModelsStore;
    use pi_durable_rs_ai::types::{
        AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, Context, Model,
        ProviderStreams, StopReason, StreamFunction,
    };
    use pi_durable_rs_coding_agent::core::auth_storage::AuthStorage;
    use pi_durable_rs_coding_agent::core::model_config::ModelConfig;
    use pi_durable_rs_coding_agent::core::model_runtime::{
        CreateModelRuntimeOptions, ModelRuntime,
    };
    use pi_durable_rs_coding_agent::core::provider_composer::{
        ProviderConfigInput, compose_model_provider,
    };

    /// A stream function that records the models it streams and answers at once.
    fn recording_stream<TOptions: 'static>(
        calls: Arc<Mutex<Vec<String>>>,
    ) -> StreamFunction<TOptions> {
        Arc::new(move |model: &Model, _context, _options| {
            calls.lock().push(model.id.clone());
            let message: AssistantMessage = serde_json::from_value(json!({
                "role": "assistant",
                "content": [{ "type": "text", "text": "from base" }],
                "api": model.api,
                "provider": model.provider,
                "model": model.id,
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
            stream.push(AssistantMessageEvent::Done {
                reason: StopReason::Stop,
                message: message.clone(),
            });
            stream.end(Some(message));
            stream
        })
    }

    fn recording_streams(calls: &Arc<Mutex<Vec<String>>>) -> ProviderStreams {
        ProviderStreams {
            stream: recording_stream(calls.clone()),
            stream_simple: recording_stream(calls.clone()),
            fetch_deferred: None,
            cancel_deferred: None,
        }
    }

    fn auth() -> ProviderAuth {
        ProviderAuth {
            api_key: Some(ApiKeyAuth {
                name: "Key".to_owned(),
                login: None,
                check: None,
                resolve: Arc::new(|_input| {
                    async {
                        Ok(Some(AuthResult {
                            source: Some("test".to_owned()),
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
        _dir: tempfile::TempDir,
    }

    /// A runtime whose models.json adds the chat model `local` on openai-completions to provider `native`.
    async fn create_runtime() -> TestRuntime {
        let dir = tempfile::Builder::new()
            .prefix("pi-routing-")
            .tempdir()
            .unwrap();
        let models_path = dir.path().join("models.json");
        std::fs::write(
            &models_path,
            pi_durable_rs_js::stringify(&json!({
                "providers": {
                    "native": {
                        "baseUrl": "http://127.0.0.1:9/v1",
                        "models": [{ "id": "local", "api": "openai-completions" }],
                    },
                },
            })),
        )
        .unwrap();
        let runtime = ModelRuntime::create(CreateModelRuntimeOptions {
            credentials: Some(Arc::new(AuthStorage::in_memory(None))),
            models_store: Some(Arc::new(InMemoryModelsStore::new())),
            models_path: Some(Some(models_path.to_string_lossy().into_owned())),
            allow_model_network: Some(false),
            ..CreateModelRuntimeOptions::default()
        })
        .await
        .unwrap();
        TestRuntime { runtime, _dir: dir }
    }

    async fn complete_local(runtime: &ModelRuntime) -> AssistantMessage {
        let model = runtime.get_model("native", "local").unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            runtime.complete_simple(&model, &Context::default(), None),
        )
        .await
        .expect("the request ends")
    }

    #[tokio::test]
    async fn keeps_the_base_recommendation_when_the_extension_getter_fails() {
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let base = create_provider(CreateProviderOptions {
            id: "native".to_owned(),
            auth: auth(),
            api: Some(ProviderApi::ByApi(IndexMap::from([(
                "openai-completions".to_owned(),
                recording_streams(&calls),
            )]))),
            get_default_model_id: Some(Arc::new(|| Ok(Some("account".to_owned())))),
            ..CreateProviderOptions::default()
        })
        .unwrap();
        let provider = compose_model_provider(
            &base.id.clone(),
            Some(Arc::new(base)),
            &ModelConfig::load(None).await,
            Some(Arc::new(ProviderConfigInput {
                get_default_model_id: Some(Arc::new(|| Err("extension failed".into()))),
                ..ProviderConfigInput::default()
            })),
        )
        .unwrap();

        let get_default_model_id = provider.get_default_model_id.expect("a getter");
        assert_eq!(get_default_model_id().unwrap().as_deref(), Some("account"));
    }

    #[tokio::test]
    async fn prefers_the_extension_recommendation_over_the_base_one() {
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let base = create_provider(CreateProviderOptions {
            id: "native".to_owned(),
            auth: auth(),
            api: Some(ProviderApi::ByApi(IndexMap::from([(
                "openai-completions".to_owned(),
                recording_streams(&calls),
            )]))),
            get_default_model_id: Some(Arc::new(|| Ok(Some("account".to_owned())))),
            ..CreateProviderOptions::default()
        })
        .unwrap();
        let provider = compose_model_provider(
            &base.id.clone(),
            Some(Arc::new(base)),
            &ModelConfig::load(None).await,
            Some(Arc::new(ProviderConfigInput {
                get_default_model_id: Some(Arc::new(|| Ok(Some("extension".to_owned())))),
                ..ProviderConfigInput::default()
            })),
        )
        .unwrap();

        let get_default_model_id = provider.get_default_model_id.expect("a getter");
        assert_eq!(
            get_default_model_id().unwrap().as_deref(),
            Some("extension")
        );
    }

    #[tokio::test]
    async fn uses_the_base_provider_for_a_chat_api_it_lists_also_before_it_has_a_model_on_it() {
        // A provider that discovers its models later starts with none; its own client must still serve a
        // models.json model on its api.
        let test = create_runtime().await;
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        test.runtime
            .register_native_provider(
                create_provider(CreateProviderOptions {
                    id: "native".to_owned(),
                    auth: auth(),
                    api: Some(ProviderApi::ByApi(IndexMap::from([(
                        "openai-completions".to_owned(),
                        recording_streams(&calls),
                    )]))),
                    ..CreateProviderOptions::default()
                })
                .unwrap(),
            )
            .unwrap();

        let result = complete_local(&test.runtime).await;

        assert_eq!(result.error_message, None);
        assert_eq!(*calls.lock(), ["local"]);
    }

    #[tokio::test]
    async fn routes_as_before_for_a_base_provider_that_lists_no_chat_apis() {
        // Without a list or a model on the api, the model goes to pi-ai's openai-completions implementation.
        let test = create_runtime().await;
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let streams = recording_streams(&calls);
        test.runtime
            .register_native_provider(Provider {
                id: "native".to_owned(),
                name: "native".to_owned(),
                auth: auth(),
                stream: streams.stream,
                stream_simple: streams.stream_simple,
                ..Provider::default()
            })
            .unwrap();

        let result = complete_local(&test.runtime).await;

        assert!(calls.lock().is_empty());
        assert_eq!(result.stop_reason, StopReason::Error);
    }
}
