//! Port of packages/ai/src/auth/helpers.ts at upstream 0b251093e.
//!
//! `lazyOAuth` caches the loader's future like upstream caches its promise, a rejection included. A cached rejection
//! is shared, so later calls get an `AuthError` that wraps it (same message, `source()` is the original).

use std::error::Error;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;

use crate::auth::types::{
    ApiKeyAuth, ApiKeyCredential, AuthError, AuthPrompt, AuthPromptKind, AuthResult, ModelAuth,
    OAuthAuth, throw_if_aborted,
};

/// Standard api-key auth: a stored credential key wins, otherwise the first
/// set env var resolves. Includes a `login` that prompts for the key.
/// Providers with non-standard resolution (provider env, ambient files, IAM)
/// write their own `ApiKeyAuth`.
pub fn env_api_key_auth(name: &str, env_vars: &[&str]) -> ApiKeyAuth {
    let login_name = name.to_owned();
    let env_vars: Arc<[String]> = env_vars.iter().map(|var| (*var).to_owned()).collect();
    ApiKeyAuth {
        name: name.to_owned(),
        login: Some(Arc::new(move |interaction| {
            let name = login_name.clone();
            async move {
                throw_if_aborted(&interaction.signal)?;
                let key = interaction
                    .prompt(AuthPrompt {
                        signal: None,
                        kind: AuthPromptKind::Secret {
                            message: format!("Enter {name}"),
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
        resolve: Arc::new(move |input| {
            let env_vars = env_vars.clone();
            async move {
                throw_if_aborted(&input.signal)?;
                if let Some(credential) = &input.credential
                    && let Some(key) = credential.key.as_ref().filter(|key| !key.is_empty())
                {
                    return Ok(Some(AuthResult {
                        auth: ModelAuth {
                            api_key: Some(key.clone()),
                            ..ModelAuth::default()
                        },
                        env: credential.env.clone(),
                        source: Some("stored credential".into()),
                    }));
                }
                for env_var in env_vars.iter() {
                    let value = input.ctx.env(env_var).await;
                    throw_if_aborted(&input.signal)?;
                    if let Some(value) = value.filter(|value| !value.is_empty()) {
                        return Ok(Some(AuthResult {
                            auth: ModelAuth {
                                api_key: Some(value),
                                ..ModelAuth::default()
                            },
                            env: None,
                            source: Some(env_var.clone()),
                        }));
                    }
                }
                Ok(None)
            }
            .boxed()
        }),
    }
}

/// Loads an `OAuthAuth` implementation, as `lazyOAuth`'s `load`.
pub type OAuthLoader =
    Arc<dyn Fn() -> BoxFuture<'static, Result<OAuthAuth, AuthError>> + Send + Sync>;

/// The input of `lazy_oauth`.
pub struct LazyOAuthInput {
    pub name: String,
    pub is_subscription: Option<bool>,
    pub login_label: Option<String>,
    pub load: OAuthLoader,
}

type SharedLoadError = Arc<dyn Error + Send + Sync>;
type Loading = Shared<BoxFuture<'static, Result<OAuthAuth, SharedLoadError>>>;

/// Wraps a dynamically imported `OAuthAuth` so provider definitions can
/// advertise OAuth without importing the implementation. The flow loads on
/// first `login`/`refresh`/`toAuth` call; callers keep Node-only flow code out
/// of bundles by loading through a bundler-opaque dynamic import (variable
/// specifier, see the bedrock lazy wrapper).
pub fn lazy_oauth(input: LazyOAuthInput) -> OAuthAuth {
    let promise: Arc<Mutex<Option<Loading>>> = Arc::new(Mutex::new(None));
    let load = input.load;
    let loaded = move || -> BoxFuture<'static, Result<OAuthAuth, AuthError>> {
        let loading = promise
            .lock()
            .get_or_insert_with(|| {
                let load = load.clone();
                async move { load().await.map_err(SharedLoadError::from) }
                    .boxed()
                    .shared()
            })
            .clone();
        async move { loading.await.map_err(|error| Box::new(error) as AuthError) }.boxed()
    };
    let loaded = Arc::new(loaded);
    let login_loaded = loaded.clone();
    let refresh_loaded = loaded.clone();
    let to_auth_loaded = loaded;
    OAuthAuth {
        name: input.name,
        is_subscription: input.is_subscription,
        login_label: input.login_label,
        login: Arc::new(move |interaction, options| {
            let loaded = login_loaded();
            async move { loaded.await?.login(interaction, options).await }.boxed()
        }),
        refresh: Arc::new(move |credential, signal| {
            let loaded = refresh_loaded();
            async move { loaded.await?.refresh(credential, signal).await }.boxed()
        }),
        to_auth: Arc::new(move |credential| {
            let loaded = to_auth_loaded();
            async move { loaded.await?.to_auth(credential).await }.boxed()
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::auth::context::default_provider_auth_context;
    use crate::auth::types::{ApiKeyAuthInput, OAuthCredential};
    use pi_js::abort::AbortController;

    #[tokio::test]
    async fn env_api_key_auth_prefers_the_stored_key() {
        let auth = env_api_key_auth("Example API key", &["PI_AI_HELPERS_TEST_UNSET"]);
        let input = |credential| ApiKeyAuthInput {
            ctx: default_provider_auth_context(),
            credential,
            signal: AbortController::new().signal().clone(),
        };
        let stored = (auth.resolve)(input(Some(ApiKeyCredential {
            key: Some("stored".into()),
            ..ApiKeyCredential::default()
        })))
        .await
        .unwrap()
        .unwrap();
        assert_eq!(stored.auth.api_key.as_deref(), Some("stored"));
        assert_eq!(stored.source.as_deref(), Some("stored credential"));
        assert!((auth.resolve)(input(None)).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn lazy_oauth_loads_once() {
        let loads = Arc::new(AtomicUsize::new(0));
        let counter = loads.clone();
        let oauth = lazy_oauth(LazyOAuthInput {
            name: "Example".into(),
            is_subscription: Some(true),
            login_label: None,
            load: Arc::new(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                async {
                    Ok(OAuthAuth {
                        name: "Example".into(),
                        is_subscription: None,
                        login_label: None,
                        login: Arc::new(|_, _| {
                            async { Err(crate::auth::types::auth_error("no")) }.boxed()
                        }),
                        refresh: Arc::new(|credential, _| async move { Ok(credential) }.boxed()),
                        to_auth: Arc::new(|credential: OAuthCredential| {
                            async move {
                                Ok(ModelAuth {
                                    api_key: Some(credential.access),
                                    ..ModelAuth::default()
                                })
                            }
                            .boxed()
                        }),
                    })
                }
                .boxed()
            }),
        });
        let credential = OAuthCredential {
            access: "token".into(),
            ..OAuthCredential::default()
        };
        for _ in 0..2 {
            let auth = oauth.to_auth(credential.clone()).await.unwrap();
            assert_eq!(auth.api_key.as_deref(), Some("token"));
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);
    }
}
