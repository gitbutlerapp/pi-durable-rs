//! An empty environment value or stored key counts as unset.

use std::sync::Arc;

use futures::FutureExt;
use indexmap::IndexMap;

use crate::api::anthropic_messages::{self, AnthropicMessagesSettings};
use crate::auth::helpers::{LazyOAuthInput, lazy_oauth};
use crate::auth::oauth::load::load_anthropic_oauth;
use crate::auth::types::{
    ApiKeyAuth, ApiKeyAuthInput, ApiKeyCredential, AuthPrompt, AuthPromptKind, AuthResult,
    ModelAuth, ProviderAuth, throw_if_aborted,
};
use crate::env_api_keys::{
    ANTHROPIC_API_KEY_ENV, ANTHROPIC_AUTH_TOKEN_ENV, ANTHROPIC_FEDERATION_RULE_ID_ENV,
    ANTHROPIC_IDENTITY_TOKEN_FILE_ENV, ANTHROPIC_OAUTH_TOKEN_ENV, ANTHROPIC_ORGANIZATION_ID_ENV,
    ANTHROPIC_SERVICE_ACCOUNT_ID_ENV, ANTHROPIC_WORKSPACE_ID_ENV,
};
use crate::models::{CreateProviderOptions, Provider, ProviderApi, create_provider};
use crate::providers::anthropic_models::ANTHROPIC_MODELS;
use crate::types::{AnyModel, ProviderEnv, ProviderStreams};

/// The `anthropic-messages` API module as `ProviderStreams`; `settings` apply to every request.
pub fn anthropic_messages_api(settings: Option<AnthropicMessagesSettings>) -> ProviderStreams {
    match settings {
        Some(settings) => anthropic_messages::anthropic_messages_streams(settings),
        None => ProviderStreams {
            stream: Arc::new(anthropic_messages::stream),
            stream_simple: Arc::new(anthropic_messages::stream_simple),
            fetch_deferred: None,
            cancel_deferred: None,
        },
    }
}

/// `await ctx.env(name)`, with `""` as unset.
async fn env(input: &ApiKeyAuthInput, name: &str) -> Option<String> {
    input.ctx.env(name).await.filter(|value| !value.is_empty())
}

fn anthropic_api_key_auth() -> ApiKeyAuth {
    ApiKeyAuth {
        name: "Anthropic API key".to_owned(),
        login: Some(Arc::new(|interaction| {
            async move {
                throw_if_aborted(&interaction.signal)?;
                let key = interaction
                    .prompt(AuthPrompt {
                        signal: None,
                        kind: AuthPromptKind::Secret {
                            message: "Enter Anthropic API key".to_owned(),
                            placeholder: None,
                        },
                    })
                    .await?;
                throw_if_aborted(&interaction.signal)?;
                Ok(ApiKeyCredential {
                    key: Some(key),
                    ..ApiKeyCredential::default()
                })
            }
            .boxed()
        })),
        check: None,
        resolve: Arc::new(|input| {
            async move {
                let signal = input.signal.clone();
                throw_if_aborted(&signal)?;
                if let Some(credential) = &input.credential
                    && let Some(key) = credential.key.as_ref().filter(|key| !key.is_empty())
                {
                    return Ok(Some(AuthResult {
                        auth: ModelAuth {
                            api_key: Some(key.clone()),
                            ..ModelAuth::default()
                        },
                        env: credential.env.clone(),
                        source: Some("stored credential".to_owned()),
                    }));
                }

                let auth_token = env(&input, ANTHROPIC_AUTH_TOKEN_ENV).await;
                throw_if_aborted(&signal)?;
                if let Some(auth_token) = auth_token {
                    return Ok(Some(AuthResult {
                        auth: ModelAuth {
                            headers: Some(IndexMap::from([(
                                "Authorization".to_owned(),
                                Some(format!("Bearer {auth_token}")),
                            )])),
                            ..ModelAuth::default()
                        },
                        env: None,
                        source: Some(ANTHROPIC_AUTH_TOKEN_ENV.to_owned()),
                    }));
                }

                for env_var in [ANTHROPIC_OAUTH_TOKEN_ENV, ANTHROPIC_API_KEY_ENV] {
                    let api_key = env(&input, env_var).await;
                    throw_if_aborted(&signal)?;
                    if let Some(api_key) = api_key {
                        return Ok(Some(AuthResult {
                            auth: ModelAuth {
                                api_key: Some(api_key),
                                ..ModelAuth::default()
                            },
                            env: None,
                            source: Some(env_var.to_owned()),
                        }));
                    }
                }

                // Workload identity federation: the Anthropic SDK exchanges the identity
                // token for a short-lived access token and refreshes it itself. Last in
                // line so keys and ANTHROPIC_AUTH_TOKEN keep winning, as in the SDK. The
                // ids are provider config rather than auth, so they travel in `env`.
                let mut federation = ProviderEnv::new();
                for env_var in [
                    ANTHROPIC_FEDERATION_RULE_ID_ENV,
                    ANTHROPIC_ORGANIZATION_ID_ENV,
                    ANTHROPIC_IDENTITY_TOKEN_FILE_ENV,
                ] {
                    let value = env(&input, env_var).await;
                    throw_if_aborted(&signal)?;
                    let Some(value) = value else {
                        return Ok(None);
                    };
                    federation.insert(env_var.to_owned(), value);
                }
                for env_var in [ANTHROPIC_SERVICE_ACCOUNT_ID_ENV, ANTHROPIC_WORKSPACE_ID_ENV] {
                    let value = env(&input, env_var).await;
                    throw_if_aborted(&signal)?;
                    if let Some(value) = value {
                        federation.insert(env_var.to_owned(), value);
                    }
                }
                Ok(Some(AuthResult {
                    auth: ModelAuth::default(),
                    env: Some(federation),
                    source: Some("workload identity federation".to_owned()),
                }))
            }
            .boxed()
        }),
    }
}

/// The Anthropic provider; `settings` apply to every request, such as `claude_code_tool_names: Some(false)`.
pub fn anthropic_provider(settings: Option<AnthropicMessagesSettings>) -> Provider {
    create_provider(CreateProviderOptions {
        id: "anthropic".to_owned(),
        name: Some("Anthropic".to_owned()),
        base_url: Some("https://api.anthropic.com".to_owned()),
        auth: ProviderAuth {
            api_key: Some(anthropic_api_key_auth()),
            oauth: Some(lazy_oauth(LazyOAuthInput {
                name: "Anthropic (Claude Pro/Max)".to_owned(),
                is_subscription: Some(true),
                login_label: None,
                signed_in_label: None,
                load: Arc::new(|| load_anthropic_oauth().boxed()),
            })),
        },
        models: ANTHROPIC_MODELS
            .values()
            .cloned()
            .map(AnyModel::Chat)
            .collect(),
        api: Some(ProviderApi::Single(anthropic_messages_api(settings))),
        ..CreateProviderOptions::default()
    })
    .expect("the anthropic provider has an API")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use async_trait::async_trait;
    use pi_durable_rs_js::abort::AbortController;

    use super::*;
    use crate::auth::types::AuthContext;

    struct Env(HashMap<&'static str, &'static str>);

    #[async_trait]
    impl AuthContext for Env {
        async fn env(&self, name: &str) -> Option<String> {
            self.0.get(name).map(|value| (*value).to_owned())
        }

        async fn file_exists(&self, _path: &str) -> bool {
            false
        }
    }

    async fn resolve(
        vars: &[(&'static str, &'static str)],
        credential: Option<ApiKeyCredential>,
    ) -> Option<AuthResult> {
        let auth = anthropic_api_key_auth();
        (auth.resolve)(ApiKeyAuthInput {
            ctx: Arc::new(Env(vars.iter().copied().collect())),
            credential,
            signal: AbortController::new().signal().clone(),
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn resolves_keys_in_typescript_order() {
        assert_eq!(resolve(&[], None).await, None);

        let stored = resolve(
            &[(ANTHROPIC_API_KEY_ENV, "env-key")],
            Some(ApiKeyCredential {
                key: Some("stored-key".into()),
                ..ApiKeyCredential::default()
            }),
        )
        .await
        .unwrap();
        assert_eq!(stored.auth.api_key.as_deref(), Some("stored-key"));
        assert_eq!(stored.source.as_deref(), Some("stored credential"));

        let token = resolve(
            &[
                (ANTHROPIC_AUTH_TOKEN_ENV, "tok"),
                (ANTHROPIC_API_KEY_ENV, "env-key"),
            ],
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            token.auth.headers.unwrap()["Authorization"].as_deref(),
            Some("Bearer tok")
        );

        let key = resolve(&[(ANTHROPIC_API_KEY_ENV, "env-key")], None)
            .await
            .unwrap();
        assert_eq!(key.auth.api_key.as_deref(), Some("env-key"));
        assert_eq!(key.source.as_deref(), Some(ANTHROPIC_API_KEY_ENV));
    }

    #[tokio::test]
    async fn resolves_workload_identity_federation_last() {
        let partial = resolve(&[(ANTHROPIC_FEDERATION_RULE_ID_ENV, "rule")], None).await;
        assert_eq!(partial, None);

        let federation = resolve(
            &[
                (ANTHROPIC_FEDERATION_RULE_ID_ENV, "rule"),
                (ANTHROPIC_ORGANIZATION_ID_ENV, "org"),
                (ANTHROPIC_IDENTITY_TOKEN_FILE_ENV, "/token"),
                (ANTHROPIC_WORKSPACE_ID_ENV, "ws"),
            ],
            None,
        )
        .await
        .unwrap();
        assert_eq!(federation.auth, ModelAuth::default());
        assert_eq!(
            federation.source.as_deref(),
            Some("workload identity federation")
        );
        let env = federation.env.unwrap();
        assert_eq!(
            env.keys().map(String::as_str).collect::<Vec<_>>(),
            [
                ANTHROPIC_FEDERATION_RULE_ID_ENV,
                ANTHROPIC_ORGANIZATION_ID_ENV,
                ANTHROPIC_IDENTITY_TOKEN_FILE_ENV,
                ANTHROPIC_WORKSPACE_ID_ENV
            ]
        );
    }

    #[test]
    fn lists_the_anthropic_catalog() {
        let provider = anthropic_provider(None);
        assert_eq!(provider.name, "Anthropic");
        assert_eq!(
            provider.base_url.as_deref(),
            Some("https://api.anthropic.com")
        );
        assert_eq!(
            (provider.get_models)().unwrap().len(),
            ANTHROPIC_MODELS.len()
        );
        assert!(provider.auth.api_key.is_some() && provider.auth.oauth.is_some());
    }
}
