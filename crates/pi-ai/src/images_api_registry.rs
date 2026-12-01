//! Port of packages/ai/src/images-api-registry.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `ImagesFunction` (types.ts) is defined here until types.rs has it. Its options type parameter is erased:
//!   every images function takes `ProviderImagesOptions` (`ImagesOptions & Record<string, unknown>`), and a
//!   provider reads its own options from it.
//! - A rejected promise is an `ImagesError`. The error a provider throws is `ImagesError::Provider`.
//! - `ImagesApiProvider` and its internal form are one struct: the registry stores the provider with its function
//!   wrapped in the API check.

use std::collections::HashMap;
use std::error::Error;
use std::sync::{Arc, LazyLock};

use futures::future::BoxFuture;
use parking_lot::RwLock;

use crate::types::{AssistantImages, ImageApi, ImageModel, ImagesContext, ProviderImagesOptions};

/// Why an image generation call failed before or instead of returning a result.
#[derive(Debug, thiserror::Error)]
pub enum ImagesError {
    #[error("Mismatched api: {api} expected {expected}")]
    MismatchedApi { api: ImageApi, expected: ImageApi },
    #[error("No API provider registered for api: {0}")]
    NoProvider(ImageApi),
    #[error(transparent)]
    Provider(Box<dyn Error + Send + Sync>),
}

/// `ImagesFunction` of types.ts: generates images for a model.
pub type ImagesFunction = Arc<
    dyn Fn(
            ImageModel,
            ImagesContext,
            Option<ProviderImagesOptions>,
        ) -> BoxFuture<'static, Result<AssistantImages, ImagesError>>
        + Send
        + Sync,
>;

pub type ImagesApiFunction = ImagesFunction;

#[derive(Clone)]
pub struct ImagesApiProvider {
    pub api: ImageApi,
    pub generate_images: ImagesFunction,
}

#[derive(Clone)]
struct RegisteredImagesApiProvider {
    provider: ImagesApiProvider,
    #[allow(dead_code, reason = "kept as upstream keeps it; nothing reads it yet")]
    source_id: Option<String>,
}

static IMAGES_API_PROVIDER_REGISTRY: LazyLock<
    RwLock<HashMap<String, RegisteredImagesApiProvider>>,
> = LazyLock::new(|| RwLock::new(HashMap::new()));

fn wrap_generate_images(api: ImageApi, generate_images: ImagesFunction) -> ImagesApiFunction {
    Arc::new(move |model, context, options| {
        if model.api != api {
            let error = ImagesError::MismatchedApi {
                api: model.api.clone(),
                expected: api.clone(),
            };
            return Box::pin(async move { Err(error) });
        }
        generate_images(model, context, options)
    })
}

pub fn register_images_api_provider(provider: ImagesApiProvider, source_id: Option<String>) {
    let api = provider.api.clone();
    let registered = RegisteredImagesApiProvider {
        provider: ImagesApiProvider {
            api: api.clone(),
            generate_images: wrap_generate_images(api.clone(), provider.generate_images),
        },
        source_id,
    };
    IMAGES_API_PROVIDER_REGISTRY.write().insert(api, registered);
}

pub fn get_images_api_provider(api: &str) -> Option<ImagesApiProvider> {
    IMAGES_API_PROVIDER_REGISTRY
        .read()
        .get(api)
        .map(|registered| registered.provider.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn registered_functions_check_the_model_api() {
        let api = "test-registry-images".to_owned();
        let generate: ImagesFunction = Arc::new(|model, _context, _options| {
            Box::pin(async move {
                Ok(AssistantImages {
                    api: model.api,
                    model: model.id,
                    ..Default::default()
                })
            })
        });
        register_images_api_provider(
            ImagesApiProvider {
                api: api.clone(),
                generate_images: generate,
            },
            None,
        );
        let provider = get_images_api_provider(&api).unwrap();
        let model = ImageModel {
            id: "m".to_owned(),
            api: api.clone(),
            ..Default::default()
        };
        let result = (provider.generate_images)(model, ImagesContext::default(), None)
            .await
            .unwrap();
        assert_eq!(result.model, "m");

        let other = ImageModel {
            api: "other".to_owned(),
            ..Default::default()
        };
        let error = (provider.generate_images)(other, ImagesContext::default(), None)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Mismatched api: other expected test-registry-images"
        );
        assert!(get_images_api_provider("unregistered").is_none());
    }
}
