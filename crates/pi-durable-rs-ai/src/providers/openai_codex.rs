use std::sync::Arc;

use futures::FutureExt;

use crate::api::openai_codex_responses;
use crate::auth::helpers::{LazyOAuthInput, lazy_oauth};
use crate::auth::oauth::load::load_openai_codex_oauth;
use crate::auth::types::ProviderAuth;
use crate::models::{CreateProviderOptions, Provider, ProviderApi, create_provider};
use crate::providers::openai_codex_models::OPENAI_CODEX_MODELS;
use crate::types::{AnyModel, ProviderStreams};

/// The `openai-codex-responses` API module as `ProviderStreams`.
pub fn open_ai_codex_responses_api() -> ProviderStreams {
    ProviderStreams {
        stream: Arc::new(openai_codex_responses::stream),
        stream_simple: Arc::new(openai_codex_responses::stream_simple),
        fetch_deferred: None,
        cancel_deferred: None,
    }
}

pub fn openai_codex_provider() -> Provider {
    create_provider(CreateProviderOptions {
        id: "openai-codex".to_owned(),
        name: Some("OpenAI Codex".to_owned()),
        base_url: Some("https://chatgpt.com/backend-api".to_owned()),
        auth: ProviderAuth {
            api_key: None,
            oauth: Some(lazy_oauth(LazyOAuthInput {
                name: "OpenAI (ChatGPT Plus/Pro)".to_owned(),
                is_subscription: Some(true),
                login_label: None,
                signed_in_label: None,
                load: Arc::new(|| load_openai_codex_oauth().boxed()),
            })),
        },
        models: OPENAI_CODEX_MODELS
            .values()
            .cloned()
            .map(AnyModel::Chat)
            .collect(),
        api: Some(ProviderApi::Single(open_ai_codex_responses_api())),
        ..CreateProviderOptions::default()
    })
    .expect("the openai-codex provider has an API")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_the_codex_catalog_with_oauth_only() {
        let provider = openai_codex_provider();
        assert_eq!(provider.id, "openai-codex");
        assert_eq!(provider.name, "OpenAI Codex");
        assert!(provider.auth.api_key.is_none());
        let oauth = provider.auth.oauth.as_ref().unwrap();
        assert_eq!(oauth.name, "OpenAI (ChatGPT Plus/Pro)");
        assert_eq!(oauth.is_subscription, Some(true));
        let models = (provider.get_models)().unwrap();
        assert_eq!(models.len(), OPENAI_CODEX_MODELS.len());
        assert!(
            models
                .iter()
                .all(|model| model.api == "openai-codex-responses")
        );
    }
}
