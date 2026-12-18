//! Stored and fetched models are JSON: the store entry is read from JSON, and `fetch_models` reads the fetched list
//! with `known_models`, as a provider that parses a remote catalog does.

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable_rs_ai::providers::all::get_builtin_model;
use pi_durable_rs_ai::{
    AnyModel, ApiKeyAuth, AssistantMessageEventStream, AuthResult, BaseModel, ChatModelType,
    Context, CreateModelsOptions, CreateProviderOptions, FauxAssistantMessageOptions,
    FetchModelsFn, ImageModel, ImageModelOutput, ImageModelType, InMemoryModelsStore, Message,
    Model, ModelCost, ModelInputModality, ModelType, ModelsRefreshOptions, ModelsStore,
    ModelsStoreEntry, MutableModels, Provider, ProviderApi, ProviderAuth, ProviderStreams,
    RefreshModelsContext, RegisterFauxProviderOptions, StopReason, UserMessage, UserMessageContent,
    create_models, create_provider, faux_assistant_message, faux_provider, get_model_type, has_api,
    is_model_type, known_models, models_are_equal,
};
use serde_json::{Value, json};

fn chat_model(provider: &str, id: &str) -> Model {
    Model {
        id: id.to_owned(),
        name: id.to_owned(),
        api: "test-chat".to_owned(),
        provider: provider.to_owned(),
        base_url: "https://example.test/v1".to_owned(),
        reasoning: false,
        input: vec![ModelInputModality::Text],
        cost: ModelCost::default(),
        context_window: 1000.0,
        max_tokens: 100.0,
        ..Model::default()
    }
}

fn image_model(provider: &str, id: &str) -> ImageModel {
    ImageModel {
        r#type: ImageModelType::Image,
        id: id.to_owned(),
        name: id.to_owned(),
        api: "test-images".to_owned(),
        provider: provider.to_owned(),
        base_url: "https://example.test/v1".to_owned(),
        input: vec![ModelInputModality::Text],
        output: vec![ImageModelOutput::Image],
        cost: ModelCost::default(),
        ..ImageModel::default()
    }
}

fn no_auth() -> ProviderAuth {
    ProviderAuth {
        api_key: Some(ApiKeyAuth {
            name: "Test".to_owned(),
            login: None,
            check: None,
            resolve: Arc::new(|_| async { Ok(Some(AuthResult::default())) }.boxed()),
        }),
        oauth: None,
    }
}

fn chat_streams() -> ProviderApi {
    ProviderApi::Single(ProviderStreams {
        stream: Arc::new(|_, _, _| AssistantMessageEventStream::new()),
        stream_simple: Arc::new(|_, _, _| AssistantMessageEventStream::new()),
        fetch_deferred: None,
        cancel_deferred: None,
    })
}

/// `{ ...model, type }` of a model as JSON.
fn with_type(model: impl serde::Serialize, r#type: &str) -> Value {
    let mut model = serde_json::to_value(model).unwrap();
    model["type"] = Value::from(r#type);
    model
}

mod chat_models_without_a_type {
    use super::*;

    #[tokio::test]
    async fn work_through_a_handwritten_provider_without_getallmodels() {
        let faux = faux_provider(RegisterFauxProviderOptions {
            provider: Some("handwritten".to_owned()),
            ..RegisterFauxProviderOptions::default()
        });
        let faux_models = faux.models.clone();
        let handwritten = Provider {
            id: "handwritten".to_owned(),
            name: "Handwritten".to_owned(),
            auth: faux.provider.auth.clone(),
            get_models: Arc::new(move || Ok(faux_models.clone())),
            stream: faux.provider.stream.clone(),
            stream_simple: faux.provider.stream_simple.clone(),
            ..Provider::default()
        };
        assert!(handwritten.get_all_models.is_none());
        let models = create_models(None);
        models.set_provider(handwritten);

        let model = models.get_model("handwritten", &faux.models[0].id);
        assert!(model.is_some());
        let model = model.unwrap();
        assert_eq!(model.r#type, None);
        let any = AnyModel::Chat(model.clone());
        assert_eq!(get_model_type(&any), ModelType::Chat);
        assert!(has_api(&any, &model.api));
        let typed = AnyModel::Chat(Model {
            r#type: Some(ChatModelType::Chat),
            ..model.clone()
        });
        assert!(models_are_equal(Some(&any), Some(&typed)));
        let image = AnyModel::Image(image_model(&model.provider, &model.id));
        assert!(!models_are_equal(Some(&any), Some(&image)));
        let chat: Vec<AnyModel> = faux.models.iter().cloned().map(AnyModel::Chat).collect();
        assert_eq!(
            models.get_models_of_type(ModelType::Chat, Some("handwritten")),
            chat
        );
        assert_eq!(models.get_all_models(Some("handwritten")), chat);
        assert_eq!(
            models.get_models_of_type(ModelType::Image, Some("handwritten")),
            Vec::<AnyModel>::new()
        );

        faux.set_responses(vec![
            faux_assistant_message("hi", FauxAssistantMessageOptions::default()).into(),
        ]);
        let result = models
            .complete(
                &model,
                &Context {
                    messages: vec![Message::User(UserMessage {
                        content: UserMessageContent::Text("hi".to_owned()),
                        timestamp: 0.0,
                        ..UserMessage::default()
                    })],
                    ..Context::default()
                },
                None,
            )
            .await;
        assert_eq!(result.stop_reason, StopReason::Stop);
    }

    #[test]
    fn narrow_mixed_lists_with_ismodeltype() {
        let mixed = [
            AnyModel::Chat(chat_model("p", "c")),
            AnyModel::Chat(Model {
                r#type: Some(ChatModelType::Chat),
                ..chat_model("p", "typed")
            }),
            AnyModel::Image(image_model("p", "i")),
        ];
        let ids = |r#type: ModelType| -> Vec<&str> {
            mixed
                .iter()
                .filter(|model| is_model_type(model, r#type))
                .map(BaseModel::id)
                .collect()
        };
        assert_eq!(ids(ModelType::Chat), ["c", "typed"]);
        assert_eq!(ids(ModelType::Image), ["i"]);
        assert!(ids(ModelType::Classifier).is_empty());
    }
}

mod built_in_catalog_getters {
    use super::*;

    #[test]
    fn return_model_shapes_that_can_be_reassigned_within_one_api() {
        // The return type must not carry literal model ids. `Model` carries none, so both getters return the same
        // type for every id.
        let get_compat_model = get_builtin_model;
        let mut model = get_builtin_model("openai", "gpt-4o-mini").unwrap();
        assert_eq!(model.id, "gpt-4o-mini");
        model = get_builtin_model("openai", "gpt-4o").unwrap();
        let mut compat = get_compat_model("openai", "gpt-4o-mini").unwrap();
        assert_eq!(compat.id, "gpt-4o-mini");
        compat = get_compat_model("openai", "gpt-4o").unwrap();

        assert_eq!(model.id, "gpt-4o");
        assert_eq!(compat.id, "gpt-4o");
    }
}

mod stored_and_fetched_models_of_unknown_types {
    use super::*;

    #[tokio::test]
    async fn are_dropped_instead_of_failing_the_refresh() {
        let models_store = Arc::new(InMemoryModelsStore::new());
        let stored: ModelsStoreEntry = serde_json::from_value(json!({
            "models": [
                chat_model("dyn", "stored-chat"),
                image_model("dyn", "stored-image"),
                with_type(chat_model("dyn", "future-embedding"), "embedding"),
                with_type(image_model("dyn", "future-video"), "video"),
            ],
        }))
        .unwrap();
        models_store.write("dyn", &stored, None).await.unwrap();

        let fetched: Arc<Mutex<Vec<Value>>> = Arc::default();
        let source = fetched.clone();
        let fetch_models: FetchModelsFn = Arc::new(move |_context: RefreshModelsContext| {
            let fetched = source.lock().clone();
            async move { Ok(known_models(fetched)?) }.boxed()
        });
        let models = create_models(Some(CreateModelsOptions {
            models_store: Some(models_store.clone()),
            ..CreateModelsOptions::default()
        }));
        models.set_provider(
            create_provider(CreateProviderOptions {
                id: "dyn".to_owned(),
                auth: no_auth(),
                models: Vec::new(),
                fetch_models: Some(fetch_models),
                api: Some(chat_streams()),
                ..CreateProviderOptions::default()
            })
            .unwrap(),
        );

        let ids = |models: &Arc<dyn MutableModels>| -> Vec<String> {
            models
                .get_all_models(Some("dyn"))
                .iter()
                .map(|model| model.id().to_owned())
                .collect()
        };
        let restored = models
            .refresh(ModelsRefreshOptions {
                providers: Some(vec!["dyn".to_owned()]),
                allow_network: Some(false),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(restored.errors.is_empty(), "{:?}", restored.errors);
        assert_eq!(ids(&models), ["stored-chat", "stored-image"]);

        *fetched.lock() = vec![
            serde_json::to_value(chat_model("dyn", "fetched-chat")).unwrap(),
            with_type(image_model("dyn", "fetched-video"), "video"),
        ];
        let refreshed = models
            .refresh(ModelsRefreshOptions {
                providers: Some(vec!["dyn".to_owned()]),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(refreshed.errors.is_empty(), "{:?}", refreshed.errors);
        assert_eq!(ids(&models), ["fetched-chat"]);
        let persisted = models_store.read("dyn", None).await.unwrap().unwrap();
        let persisted_ids: Vec<&str> = persisted.models.iter().map(BaseModel::id).collect();
        assert_eq!(persisted_ids, ["fetched-chat"]);
    }
}

mod created_providers {
    use super::*;
    use indexmap::IndexMap;
    use pi_durable_rs_ai::{
        AssistantImages, ClassifierModel, ClassifierModelType, ClassifierResult,
        ProviderClassifier, ProviderImages,
    };

    fn classifier_model(provider: &str, id: &str) -> ClassifierModel {
        ClassifierModel {
            r#type: ClassifierModelType::Classifier,
            id: id.to_owned(),
            name: id.to_owned(),
            api: "test-classifier".to_owned(),
            provider: provider.to_owned(),
            base_url: "https://example.test/v1".to_owned(),
            input: Vec::from([ModelInputModality::Text]),
            cost: ModelCost::default(),
            context_window: 1000.0,
            ..ClassifierModel::default()
        }
    }

    fn classifier() -> ProviderClassifier {
        ProviderClassifier {
            classify: Arc::new(|model, _context, _options| {
                let result = ClassifierResult {
                    api: model.api.clone(),
                    provider: model.provider.clone(),
                    model: model.id.clone(),
                    ..ClassifierResult::default()
                };
                async move { Ok(result) }.boxed()
            }),
        }
    }

    fn images() -> ProviderImages {
        ProviderImages {
            generate_images: Arc::new(|_model, _context, _options| {
                async { Ok(AssistantImages::default()) }.boxed()
            }),
        }
    }

    fn streams() -> ProviderStreams {
        ProviderStreams {
            stream: Arc::new(|_, _, _| AssistantMessageEventStream::new()),
            stream_simple: Arc::new(|_, _, _| AssistantMessageEventStream::new()),
            fetch_deferred: None,
            cancel_deferred: None,
        }
    }

    #[test]
    fn list_the_classifier_apis_they_implement() {
        let provider = create_provider(CreateProviderOptions {
            id: "lister".to_owned(),
            auth: no_auth(),
            classifiers: Some(IndexMap::from([(
                "test-classifier".to_owned(),
                classifier(),
            )])),
            ..CreateProviderOptions::default()
        })
        .unwrap();
        assert_eq!(
            provider.classifier_apis,
            Some(Vec::from(["test-classifier".to_owned()]))
        );
        assert_eq!(provider.image_apis, None);
    }

    #[test]
    fn list_the_image_apis_they_implement() {
        let provider = create_provider(CreateProviderOptions {
            id: "painter".to_owned(),
            auth: no_auth(),
            images: Some(IndexMap::from([("test-images".to_owned(), images())])),
            ..CreateProviderOptions::default()
        })
        .unwrap();
        assert_eq!(
            provider.image_apis,
            Some(Vec::from(["test-images".to_owned()]))
        );
        assert_eq!(provider.classifier_apis, None);
        assert_eq!(provider.chat_apis, None);
    }

    #[test]
    fn list_the_keys_of_their_chat_api_map() {
        let provider = create_provider(CreateProviderOptions {
            id: "mapped".to_owned(),
            auth: no_auth(),
            api: Some(ProviderApi::ByApi(IndexMap::from([(
                "test-chat".to_owned(),
                streams(),
            )]))),
            ..CreateProviderOptions::default()
        })
        .unwrap();
        assert_eq!(
            provider.chat_apis,
            Some(Vec::from(["test-chat".to_owned()]))
        );
    }

    #[tokio::test]
    async fn with_a_single_chat_implementation_list_the_apis_of_their_creation_time_models() {
        let fetch_models: FetchModelsFn = Arc::new(|_context: RefreshModelsContext| {
            let fetched = Model {
                api: "other-chat".to_owned(),
                ..chat_model("single", "d")
            };
            async move { Ok(Vec::from([AnyModel::Chat(fetched)])) }.boxed()
        });
        let models = create_models(None);
        models.set_provider(
            create_provider(CreateProviderOptions {
                id: "single".to_owned(),
                auth: no_auth(),
                models: Vec::from([
                    AnyModel::Chat(chat_model("single", "a")),
                    AnyModel::Chat(chat_model("single", "b")),
                    AnyModel::Classifier(classifier_model("single", "c")),
                ]),
                fetch_models: Some(fetch_models),
                api: Some(ProviderApi::Single(streams())),
                ..CreateProviderOptions::default()
            })
            .unwrap(),
        );
        let provider = models.get_provider("single").unwrap();
        assert_eq!(
            provider.chat_apis,
            Some(Vec::from(["test-chat".to_owned()]))
        );

        let refreshed = models
            .refresh(ModelsRefreshOptions {
                providers: Some(Vec::from(["single".to_owned()])),
                ..ModelsRefreshOptions::default()
            })
            .await;
        assert!(refreshed.errors.is_empty(), "{:?}", refreshed.errors);
        assert!(
            models
                .get_models(Some("single"))
                .iter()
                .any(|model| model.id == "d")
        );
        // A catalog refresh adds models but not apis: the list says what the code was built for.
        assert_eq!(
            models.get_provider("single").unwrap().chat_apis,
            Some(Vec::from(["test-chat".to_owned()]))
        );
    }
}
