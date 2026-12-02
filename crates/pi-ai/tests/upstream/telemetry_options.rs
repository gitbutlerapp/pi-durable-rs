//! Port of packages/ai/test/telemetry-options.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The first case also checks that each Rust option type carries `telemetry`, since Rust has no structural
//!   `satisfies`. The `@ts-expect-error` check of the removed `telemetryContext` field is a TypeScript type check: a
//!   Rust struct has no such field, so code that sets it does not compile.

#![allow(
    clippy::field_reassign_with_default,
    reason = "options set `telemetry` on the base options they deref to, which struct update syntax cannot reach"
)]

use std::sync::Arc;

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::api::simple_options::build_base_options;
use pi_ai::auth::types::{ApiKeyAuth, AuthResult, ProviderAuth};
use pi_ai::images::generate_images;
use pi_ai::images_api_registry::{ImagesApiProvider, register_images_api_provider};
use pi_ai::models::{CreateProviderOptions, ProviderApi, create_models, create_provider};
use pi_ai::types::{
    AnyModel, AssistantImages, AssistantMessage, AssistantMessageEvent, Context,
    DeferredCancelOptions, DeferredFetchOptions, DeferredHandle, ImageModel, ImageModelOutput,
    ImagesContext, ImagesOptions, ImagesStopReason, Model, ModelInputModality, ProviderImages,
    ProviderImagesOptions, ProviderRequestOptions, ProviderStreamOptions, ProviderStreams,
    SimpleStreamOptions, StopReason, StreamOptions, TextContent, TextOrImageContent,
    TranscriptContext,
};
use pi_ai::utils::event_stream::AssistantMessageEventStream;
use pi_ai::utils::transcript::normalize_context;
use pi_telemetry::{NOOP_TELEMETRY_CONTEXT, TelemetrySpan};

fn telemetry() -> Arc<dyn TelemetrySpan> {
    NOOP_TELEMETRY_CONTEXT.clone()
}

fn context() -> TranscriptContext {
    normalize_context(&Context::default())
}

/// `{ apiKey: { name: "Test", resolve: async () => ({ auth: {} }) } }`.
fn test_auth() -> ProviderAuth {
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

fn images_context() -> ImagesContext {
    ImagesContext {
        input: vec![TextOrImageContent::Text(TextContent::new("circle"))],
    }
}

fn model() -> Model {
    Model {
        id: "model".to_owned(),
        name: "Model".to_owned(),
        api: "telemetry-test".to_owned(),
        provider: "telemetry-provider".to_owned(),
        base_url: "https://example.test".to_owned(),
        reasoning: false,
        input: vec![ModelInputModality::Text],
        context_window: 1000.0,
        max_tokens: 100.0,
        ..Model::default()
    }
}

fn image_model() -> ImageModel {
    ImageModel {
        id: "image-model".to_owned(),
        name: "Image Model".to_owned(),
        api: "telemetry-test-images".to_owned(),
        provider: "telemetry-image-provider".to_owned(),
        base_url: "https://example.test".to_owned(),
        input: vec![ModelInputModality::Text],
        output: vec![ImageModelOutput::Image],
        ..ImageModel::default()
    }
}

fn completed_stream(request_model: &Model) -> AssistantMessageEventStream {
    let stream = AssistantMessageEventStream::new();
    let message = AssistantMessage {
        api: request_model.api.clone(),
        provider: request_model.provider.clone(),
        model: request_model.id.clone(),
        stop_reason: StopReason::Stop,
        timestamp: 0.0,
        ..AssistantMessage::default()
    };
    let target = stream.clone();
    tokio::spawn(async move {
        target.push(AssistantMessageEvent::Done {
            reason: StopReason::Stop,
            message,
        });
    });
    stream
}

fn images_result(request_model: &ImageModel) -> AssistantImages {
    AssistantImages {
        api: request_model.api.clone(),
        provider: request_model.provider.clone(),
        model: request_model.id.clone(),
        output: Vec::new(),
        stop_reason: ImagesStopReason::Stop,
        timestamp: 0.0,
        ..AssistantImages::default()
    }
}

fn same(observed: &Option<Arc<dyn TelemetrySpan>>, expected: &Arc<dyn TelemetrySpan>) -> bool {
    observed
        .as_ref()
        .is_some_and(|observed| Arc::ptr_eq(observed, expected))
}

/// The telemetry span each dispatched request received.
type Observed = Arc<Mutex<Vec<Option<Arc<dyn TelemetrySpan>>>>>;

mod providerrequestoptions_telemetry {
    use super::*;

    #[test]
    fn is_inherited_by_every_request_option_surface_and_simple_stream_conversion() {
        let telemetry = telemetry();
        let options = ProviderRequestOptions::<Model> {
            telemetry: Some(telemetry.clone()),
            ..ProviderRequestOptions::default()
        };
        assert!(same(&options.telemetry, &telemetry));
        let mut simple_options = SimpleStreamOptions::default();
        simple_options.telemetry = Some(telemetry.clone());
        assert!(same(
            &build_base_options(&model(), &context(), Some(&simple_options), None).telemetry,
            &telemetry
        ));
        let mut stream_options = StreamOptions::default();
        stream_options.telemetry = Some(telemetry.clone());
        let simple = SimpleStreamOptions {
            base: stream_options.clone(),
            ..SimpleStreamOptions::default()
        };
        assert!(same(&simple.telemetry, &telemetry));
        let provider_stream = ProviderStreamOptions {
            base: stream_options,
            extra: serde_json::Map::new(),
        };
        assert!(same(&provider_stream.telemetry, &telemetry));
        let mut deferred = DeferredFetchOptions::default();
        deferred.telemetry = Some(telemetry.clone());
        assert!(same(&deferred.clone().telemetry, &telemetry));
        let mut images = ImagesOptions::default();
        images.telemetry = Some(telemetry.clone());
        assert!(same(&images.clone().telemetry, &telemetry));
    }

    #[tokio::test]
    async fn survives_provider_and_models_stream_deferred_dispatch() {
        let telemetry = telemetry();
        let observed: Observed = Arc::new(Mutex::new(Vec::new()));
        let handle = DeferredHandle {
            provider: model().provider,
            model_id: model().id,
            api: model().api,
            id: "response".to_owned(),
            ..DeferredHandle::default()
        };
        let record = |observed: &Observed| {
            let observed = observed.clone();
            move |telemetry: Option<Arc<dyn TelemetrySpan>>| observed.lock().push(telemetry)
        };
        let (on_stream, on_simple, on_fetch, on_cancel) = (
            record(&observed),
            record(&observed),
            record(&observed),
            record(&observed),
        );
        let provider = create_provider(CreateProviderOptions {
            id: model().provider,
            auth: test_auth(),
            models: vec![AnyModel::Chat(model())],
            api: Some(ProviderApi::Single(ProviderStreams {
                stream: Arc::new(move |request_model, _context, options| {
                    on_stream(options.and_then(|options| options.telemetry.clone()));
                    completed_stream(request_model)
                }),
                stream_simple: Arc::new(move |request_model, _context, options| {
                    on_simple(options.and_then(|options| options.telemetry.clone()));
                    completed_stream(request_model)
                }),
                fetch_deferred: Some(Arc::new(move |request_model, _handle, options| {
                    on_fetch(options.and_then(|options| options.telemetry.clone()));
                    completed_stream(request_model)
                })),
                cancel_deferred: Some(Arc::new(move |_request_model, _handle, options| {
                    on_cancel(options.and_then(|options| options.telemetry.clone()));
                    async { Ok(()) }.boxed()
                })),
            })),
            ..CreateProviderOptions::default()
        })
        .expect("the provider has an API");

        let mut stream_options = ProviderStreamOptions::default();
        stream_options.telemetry = Some(telemetry.clone());
        let mut simple_options = SimpleStreamOptions::default();
        simple_options.telemetry = Some(telemetry.clone());
        let mut fetch_options = DeferredFetchOptions::default();
        fetch_options.telemetry = Some(telemetry.clone());
        let cancel_options = DeferredCancelOptions {
            telemetry: Some(telemetry.clone()),
            ..DeferredCancelOptions::default()
        };

        (provider.stream)(&model(), &context(), Some(stream_options.clone()))
            .result()
            .await;
        (provider.stream_simple)(&model(), &context(), Some(simple_options.clone()))
            .result()
            .await;
        (provider.fetch_deferred.clone().expect("fetchDeferred"))(
            &model(),
            &handle,
            Some(fetch_options.clone()),
        )
        .result()
        .await;
        (provider.cancel_deferred.clone().expect("cancelDeferred"))(
            &model(),
            &handle,
            Some(cancel_options.clone()),
        )
        .await
        .expect("cancelDeferred resolves");

        let models = create_models(None);
        models.set_provider(provider);
        let messages = Context::default();
        models
            .stream(&model(), &messages, Some(stream_options.into()))
            .result()
            .await;
        models
            .stream_simple(&model(), &messages, Some(simple_options.into()))
            .result()
            .await;
        models
            .fetch_deferred(&model(), &handle, Some(fetch_options.into()))
            .await;
        models
            .cancel_deferred(&model(), &handle, Some(cancel_options.into()))
            .await
            .expect("cancelDeferred resolves");

        let observed = observed.lock();
        assert_eq!(observed.len(), 8);
        assert!(observed.iter().all(|value| same(value, &telemetry)));
    }

    #[tokio::test]
    async fn survives_direct_and_models_image_dispatch() {
        let telemetry = telemetry();
        let observed: Observed = Arc::new(Mutex::new(Vec::new()));
        let recorded = observed.clone();
        register_images_api_provider(
            ImagesApiProvider {
                api: image_model().api,
                generate_images: Arc::new(move |request_model, _context, options| {
                    recorded
                        .lock()
                        .push(options.and_then(|options| options.telemetry.clone()));
                    Box::pin(async move { Ok(images_result(&request_model)) })
                }),
            },
            None,
        );
        let mut direct = ProviderImagesOptions::default();
        direct.telemetry = Some(telemetry.clone());
        generate_images(image_model(), images_context(), Some(direct))
            .await
            .expect("the registered provider generates images");

        let models = create_models(None);
        let recorded = observed.clone();
        models.set_provider(
            create_provider(CreateProviderOptions {
                id: image_model().provider,
                auth: test_auth(),
                models: vec![AnyModel::Image(image_model())],
                images: Some(IndexMap::from([(
                    image_model().api,
                    ProviderImages {
                        generate_images: Arc::new(move |request_model, _context, options| {
                            recorded
                                .lock()
                                .push(options.and_then(|options| options.telemetry.clone()));
                            let result = images_result(request_model);
                            Box::pin(async move { Ok(result) })
                        }),
                    },
                )])),
                ..CreateProviderOptions::default()
            })
            .expect("the provider has images"),
        );
        let mut options = ImagesOptions::default();
        options.telemetry = Some(telemetry.clone());
        models
            .generate_images(&image_model(), &images_context(), Some(options.into()))
            .await;

        let observed = observed.lock();
        assert_eq!(observed.len(), 2);
        assert!(observed.iter().all(|value| same(value, &telemetry)));
    }
}
