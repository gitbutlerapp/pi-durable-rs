//! Port of packages/ai/src/images.ts at upstream 0b251093e.
//!
//! Not ported: the side-effect import of `providers/images/register-builtins.ts`: the built-in image providers come
//! in phase 7 and register themselves with `register_images_api_provider` then.

use crate::images_api_registry::{ImagesApiProvider, ImagesError, get_images_api_provider};
use crate::types::{AssistantImages, ImageModel, ImagesContext, ProviderImagesOptions};

fn resolve_images_api_provider(api: &str) -> Result<ImagesApiProvider, ImagesError> {
    get_images_api_provider(api).ok_or_else(|| ImagesError::NoProvider(api.to_owned()))
}

/// Global image generation dispatched on `model.api` through the images api
/// registry. Auth must be passed explicitly via `options.apiKey`; prefer
/// `Models.generateImages()`, which resolves provider auth.
pub async fn generate_images(
    model: ImageModel,
    context: ImagesContext,
    options: Option<ProviderImagesOptions>,
) -> Result<AssistantImages, ImagesError> {
    let provider = resolve_images_api_provider(&model.api)?;
    (provider.generate_images)(model, context, options).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_an_api_without_a_provider() {
        let model = ImageModel {
            api: "no-such-image-api".to_owned(),
            ..Default::default()
        };
        let error = generate_images(model, ImagesContext::default(), None)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "No API provider registered for api: no-such-image-api"
        );
    }
}
