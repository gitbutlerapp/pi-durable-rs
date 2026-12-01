//! Port of packages/ai/test/telemetry-options.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The provider and Models dispatch goes through the stand-in of `crate::telemetry::stand_in` until task
//!   ai-api-shared moves these cases to `pi_ai::models`. The Models half of the image dispatch is a stand-in here
//!   that passes the options as `ModelsImpl.generateImages` does. The direct half registers a provider with
//!   `register_images_api_provider` and calls `pi_ai::images::generate_images`, as upstream does.
//! - `buildBaseOptions` (api/simple-options.ts, task ai-api-shared) is not ported yet, so the first case checks the
//!   option types only, until ai-api-shared restores the check. The `@ts-expect-error` check of the removed `telemetryContext` field is a TypeScript type
//!   check: a Rust struct has no such field, so code that sets it does not compile.

#![allow(
    clippy::field_reassign_with_default,
    reason = "options set `telemetry` on the base options they deref to, which struct update syntax cannot reach"
)]

use std::sync::Arc;

use parking_lot::Mutex;
use pi_ai::images::generate_images;
use pi_ai::images_api_registry::{
    ImagesApiProvider, ImagesError, ImagesFunction, register_images_api_provider,
};
use pi_ai::types::{
    AssistantImages, AssistantMessage, AssistantMessageEvent, DeferredCancelOptions,
    DeferredFetchOptions, DeferredHandle, ImageModel, ImageModelOutput, ImagesContext,
    ImagesOptions, ImagesStopReason, Model, ModelInputModality, ProviderImagesOptions,
    ProviderRequestOptions, ProviderStreamOptions, SimpleStreamOptions, StopReason, StreamOptions,
    TextContent, TextOrImageContent,
};
use pi_ai::utils::event_stream::AssistantMessageEventStream;
use pi_telemetry::{NOOP_TELEMETRY_CONTEXT, TelemetrySpan};

use crate::telemetry::stand_in::{Models, Provider, ProviderApi};

fn telemetry() -> Arc<dyn TelemetrySpan> {
    NOOP_TELEMETRY_CONTEXT.clone()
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

fn same(observed: &Option<Arc<dyn TelemetrySpan>>, expected: &Arc<dyn TelemetrySpan>) -> bool {
    observed
        .as_ref()
        .is_some_and(|observed| Arc::ptr_eq(observed, expected))
}

/// The telemetry span each dispatched request received.
type Observed = Arc<Mutex<Vec<Option<Arc<dyn TelemetrySpan>>>>>;

// stand-in until ai-api-shared: `Models.generateImages()`, which passes the provider's implementation the request
// options with the caller's fields.
async fn models_generate_images(
    provider_images: &ImagesFunction,
    model: &ImageModel,
    context: &ImagesContext,
    options: &ImagesOptions,
) -> Result<AssistantImages, ImagesError> {
    let request_options = ProviderImagesOptions {
        base: options.clone(),
        extra: serde_json::Map::new(),
    };
    provider_images(model.clone(), context.clone(), Some(request_options)).await
}

mod providerrequestoptions_telemetry {
    use super::*;

    // stand-in until ai-api-shared: `buildBaseOptions(model, context, { telemetry }).telemetry` is not checked, since
    // api/simple-options.rs is a stub.
    #[test]
    fn is_inherited_by_every_request_option_surface_and_simple_stream_conversion() {
        let telemetry = telemetry();
        let options = ProviderRequestOptions::<Model> {
            telemetry: Some(telemetry.clone()),
            ..ProviderRequestOptions::default()
        };
        assert!(same(&options.telemetry, &telemetry));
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

    // stand-in until ai-api-shared: `createProvider` and `createModels` are `crate::telemetry::stand_in`.
    #[tokio::test]
    async fn survives_provider_and_models_stream_deferred_dispatch() {
        let telemetry = telemetry();
        let observed = Arc::new(Mutex::new(Vec::<Option<Arc<dyn TelemetrySpan>>>::new()));
        let handle = DeferredHandle {
            provider: model().provider,
            model_id: model().id,
            api: model().api,
            id: "response".to_owned(),
            ..DeferredHandle::default()
        };
        let record = |observed: &Observed| {
            let observed = observed.clone();
            move |telemetry: &Option<Arc<dyn TelemetrySpan>>| {
                observed.lock().push(telemetry.clone())
            }
        };
        let (on_stream, on_simple, on_fetch, on_cancel) = (
            record(&observed),
            record(&observed),
            record(&observed),
            record(&observed),
        );
        let api = ProviderApi {
            stream: Arc::new(move |request_model, options| {
                on_stream(&options.telemetry);
                completed_stream(request_model)
            }),
            stream_simple: Arc::new(move |request_model, options| {
                on_simple(&options.telemetry);
                completed_stream(request_model)
            }),
            fetch_deferred: Some(Arc::new(move |request_model, _handle, options| {
                on_fetch(&options.telemetry);
                completed_stream(request_model)
            })),
            cancel_deferred: Some(Arc::new(move |_request_model, _handle, options| {
                on_cancel(&options.telemetry);
            })),
        };
        let provider = Provider {
            id: model().provider,
            models: vec![model()],
            api: api.clone(),
        };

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

        provider.stream(&model(), &stream_options).result().await;
        provider
            .stream_simple(&model(), &simple_options)
            .result()
            .await;
        provider
            .fetch_deferred(&model(), &handle, &fetch_options)
            .result()
            .await;
        provider.cancel_deferred(&model(), &handle, &cancel_options);

        let mut models = Models::new();
        models.set_provider(Provider {
            id: model().provider,
            models: vec![model()],
            api,
        });
        models
            .stream(&model(), stream_options.clone())
            .result()
            .await;
        models
            .stream_simple(&model(), simple_options.clone())
            .result()
            .await;
        models
            .fetch_deferred(&model(), &handle, fetch_options.clone())
            .await;
        models.cancel_deferred(&model(), &handle, &cancel_options);

        let observed = observed.lock();
        assert_eq!(observed.len(), 8);
        assert!(observed.iter().all(|value| same(value, &telemetry)));
    }

    #[tokio::test]
    async fn survives_direct_and_models_image_dispatch() {
        let telemetry = telemetry();
        let observed = Arc::new(Mutex::new(Vec::<Option<Arc<dyn TelemetrySpan>>>::new()));
        let implementation = |observed: &Observed| -> ImagesFunction {
            let observed = observed.clone();
            Arc::new(move |request_model, _context, options| {
                observed
                    .lock()
                    .push(options.and_then(|options| options.telemetry.clone()));
                Box::pin(async move {
                    Ok(AssistantImages {
                        api: request_model.api.clone(),
                        provider: request_model.provider.clone(),
                        model: request_model.id.clone(),
                        output: Vec::new(),
                        stop_reason: ImagesStopReason::Stop,
                        timestamp: 0.0,
                        ..AssistantImages::default()
                    })
                })
            })
        };
        register_images_api_provider(
            ImagesApiProvider {
                api: image_model().api,
                generate_images: implementation(&observed),
            },
            None,
        );
        let mut direct = ProviderImagesOptions::default();
        direct.telemetry = Some(telemetry.clone());
        generate_images(image_model(), images_context(), Some(direct))
            .await
            .expect("the registered provider generates images");

        // stand-in until ai-api-shared: `createModels().setProvider(createProvider({ images }))`.
        let mut options = ImagesOptions::default();
        options.telemetry = Some(telemetry.clone());
        models_generate_images(
            &implementation(&observed),
            &image_model(),
            &images_context(),
            &options,
        )
        .await
        .expect("the provider generates images");

        let observed = observed.lock();
        assert_eq!(observed.len(), 2);
        assert!(observed.iter().all(|value| same(value, &telemetry)));
    }
}
