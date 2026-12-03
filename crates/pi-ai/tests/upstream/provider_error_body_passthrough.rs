//! Port of packages/ai/test/provider-error-body-passthrough.test.ts at upstream 0b251093e.
//!
//! Regression test for issues/provider-error-body-passthrough
//!
//! When an endpoint behind a proxy / gateway returns a non-2xx response with a
//! body, the provider catch block must surface both the status and the body
//! reason rather than collapsing to an opaque status-only message.
//!
//! Deviations: the OpenRouter chat images API comes in phase 7 and registers itself with the images API registry
//! then (images.rs), so the case is ignored until it lands.

use std::sync::Arc;

use pi_ai::images::generate_images;
use pi_ai::types::{
    FetchFunction, ImageModel, ImagesContext, ImagesOptions, ImagesStopReason,
    ProviderImagesOptions, ProviderRequestOptions,
};
use serde_json::json;

mod provider_error_body_passthrough {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: openrouter-chat-images; port with a provider task: api/openrouter-chat-images.ts, openrouter-images.ts, openrouter-images-shared.ts, 302 lines; the app's providers have no image models"]
    async fn surfaces_the_http_body_reason_instead_of_an_opaque_status_message_openrouter_chat_images()
     {
        let model: ImageModel = serde_json::from_value(json!({
            "type": "image",
            "id": "google/gemini-2.5-flash-image",
            "name": "Gemini 2.5 Flash Image",
            "api": "openrouter-chat-images",
            "provider": "openrouter",
            "baseUrl": "https://openrouter.ai/api/v1",
            "input": ["text", "image"],
            "output": ["image", "text"],
            "cost": { "input": 0.3, "output": 2.5, "cacheRead": 0.03, "cacheWrite": 0.083333 },
        }))
        .unwrap();
        let context: ImagesContext = serde_json::from_value(json!({
            "input": [{ "type": "text", "text": "Generate a dog" }],
        }))
        .unwrap();

        // vi.fn<typeof fetch>().mockResolvedValue(new Response(..., { status: 403 }))
        let fetch: FetchFunction = Arc::new(|_request| {
            Box::pin(async {
                let response = http::Response::builder()
                    .status(403)
                    .header("content-type", "application/json")
                    .body(pi_js::stringify(
                        &json!({ "error": "blocked by gateway WAF" }),
                    ))
                    .unwrap();
                Ok(reqwest::Response::from(response))
            })
        });
        let output = generate_images(
            model,
            context,
            Some(ProviderImagesOptions {
                base: ImagesOptions {
                    base: ProviderRequestOptions {
                        api_key: Some("test".to_owned()),
                        max_retries: Some(0.0),
                        fetch: Some(fetch),
                        ..ProviderRequestOptions::default()
                    },
                    ..ImagesOptions::default()
                },
                ..ProviderImagesOptions::default()
            }),
        )
        .await
        .unwrap();

        assert_eq!(output.stop_reason, ImagesStopReason::Error);
        let error_message = output.error_message.unwrap_or_default();
        // The status should be surfaced.
        assert!(error_message.contains("403"), "{error_message}");
        // The body reason must not be swallowed.
        assert!(
            error_message.contains("blocked by gateway WAF"),
            "{error_message}"
        );
        assert_ne!(error_message, "403 status code (no body)");
    }
}
