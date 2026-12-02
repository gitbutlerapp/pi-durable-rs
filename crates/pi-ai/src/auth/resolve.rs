//! Port of packages/ai/src/auth/resolve.ts at upstream 0b251093e.
//!
//! Rejections are `AuthError`s: a boxed `ModelsError`, or an `AbortedError` with the signal's reason when the signal
//! aborts.
//! `AbortSignal.timeout()` is `timeout_signal`, a signal a tokio timer aborts with a `TimeoutError`.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::FutureExt;

pub use crate::utils::models_error::{ModelsError, ModelsErrorCode};

use crate::auth::types::{
    ApiKeyAuth, ApiKeyAuthInput, ApiKeyCredential, AuthContext, AuthError, AuthOperationOptions,
    AuthResult, Credential, CredentialStore, OAuthAuth, OAuthCredential, ProviderAuth,
    race_with_signal, throw_if_aborted,
};
use crate::types::ProviderEnv;
use crate::utils::abort::operation_signal;
use pi_js::abort::{AbortController, AbortReason, AbortSignal, DomException};

#[derive(Clone, Debug, Default)]
pub struct AuthResolutionOverrides {
    pub api_key: Option<String>,
    pub env: Option<ProviderEnv>,
    /// Require this much remaining OAuth-token validity; defaults to five minutes.
    pub min_oauth_validity_ms: Option<f64>,
    pub signal: Option<AbortSignal>,
}

/// The `provider` argument of `resolve_provider_auth`: `{ id, auth }`.
#[derive(Clone, Copy, Debug)]
pub struct AuthProvider<'a> {
    pub id: &'a str,
    pub auth: &'a ProviderAuth,
}

fn models_error(code: ModelsErrorCode, message: String, cause: Option<AuthError>) -> AuthError {
    Box::new(ModelsError::new(code, message, cause.map(Arc::from)))
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as f64)
        .unwrap_or(0.0)
}

/// `AbortSignal.timeout(ms)`: a signal that aborts with a `TimeoutError` after `ms` milliseconds.
pub fn timeout_signal(ms: u64) -> AbortSignal {
    let controller = AbortController::new();
    let signal = controller.signal().clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        controller.abort(Some(AbortReason::error(DomException::new(
            "The operation was aborted due to timeout",
            "TimeoutError",
        ))));
    });
    signal
}

/// Auth resolution shared by all operations in a `Models` collection.
/// A stored credential owns the provider: ambient/env is consulted only when
/// nothing is stored. No silent env fallback after a failed refresh or for a
/// credential type without a matching handler.
pub async fn resolve_provider_auth(
    provider: AuthProvider<'_>,
    credentials: &dyn CredentialStore,
    auth_context: &Arc<dyn AuthContext>,
    overrides: Option<&AuthResolutionOverrides>,
) -> Result<Option<AuthResult>, AuthError> {
    let signal = operation_signal(overrides.and_then(|overrides| overrides.signal.as_ref()));
    race_with_signal(
        resolve_provider_auth_with_signal(provider, credentials, auth_context, overrides, &signal),
        &signal,
    )
    .await
}

async fn resolve_provider_auth_with_signal(
    provider: AuthProvider<'_>,
    credentials: &dyn CredentialStore,
    auth_context: &Arc<dyn AuthContext>,
    overrides: Option<&AuthResolutionOverrides>,
    signal: &AbortSignal,
) -> Result<Option<AuthResult>, AuthError> {
    throw_if_aborted(signal)?;
    let override_env = overrides.and_then(|overrides| overrides.env.as_ref());
    let request_auth_context = match override_env {
        Some(env) => overlay_env_auth_context(auth_context.clone(), env.clone()),
        None => auth_context.clone(),
    };

    if let Some(api_key) = overrides.and_then(|overrides| overrides.api_key.as_ref())
        && let Some(api_key_auth) = &provider.auth.api_key
    {
        return resolve_api_key(
            request_auth_context,
            api_key_auth,
            provider.id,
            Some(ApiKeyCredential {
                key: Some(api_key.clone()),
                env: override_env.cloned(),
                ..ApiKeyCredential::default()
            }),
            signal,
        )
        .await;
    }

    let stored = read_credential(credentials, provider.id, signal).await?;
    if let Some(stored) = stored {
        match (stored, &provider.auth.oauth, &provider.auth.api_key) {
            (Credential::OAuth(stored), Some(oauth), _) => {
                return resolve_stored_oauth(
                    credentials,
                    provider.id,
                    oauth,
                    stored,
                    signal,
                    overrides.and_then(|overrides| overrides.min_oauth_validity_ms),
                )
                .await;
            }
            (Credential::ApiKey(stored), _, Some(api_key_auth)) => {
                let credential = match override_env {
                    Some(env) => {
                        let mut merged = stored.env.clone().unwrap_or_default();
                        merged.extend(env.iter().map(|(key, value)| (key.clone(), value.clone())));
                        ApiKeyCredential {
                            env: Some(merged),
                            ..stored
                        }
                    }
                    None => stored,
                };
                return resolve_api_key(
                    request_auth_context,
                    api_key_auth,
                    provider.id,
                    Some(credential),
                    signal,
                )
                .await;
            }
            _ => return Ok(None),
        }
    }

    // Ambient (env vars, AWS profiles, ADC files).
    match &provider.auth.api_key {
        Some(api_key_auth) => {
            resolve_api_key(
                request_auth_context,
                api_key_auth,
                provider.id,
                None,
                signal,
            )
            .await
        }
        None => Ok(None),
    }
}

struct OverlayEnvAuthContext {
    base: Arc<dyn AuthContext>,
    env: ProviderEnv,
}

#[async_trait::async_trait]
impl AuthContext for OverlayEnvAuthContext {
    async fn env(&self, name: &str) -> Option<String> {
        match self.env.get(name).filter(|value| !value.is_empty()) {
            Some(value) => Some(value.clone()),
            None => self.base.env(name).await,
        }
    }

    async fn file_exists(&self, path: &str) -> bool {
        self.base.file_exists(path).await
    }
}

fn overlay_env_auth_context(base: Arc<dyn AuthContext>, env: ProviderEnv) -> Arc<dyn AuthContext> {
    Arc::new(OverlayEnvAuthContext { base, env })
}

const DEFAULT_OAUTH_MINIMUM_VALIDITY_MS: f64 = 5.0 * 60.0 * 1000.0;
const DEFAULT_OAUTH_REFRESH_TIMEOUT_MS: u64 = 15_000;

/// Refresh a stored OAuth credential under the credential-store lock and persist
/// the result before the lock is released. `needsRefresh` is re-checked under
/// the lock, so concurrent callers and processes refresh only once.
///
/// `signal` cancels only the wait for the lock. Once a refresh starts, the
/// provider may already have rotated the refresh token, so the refresh and its
/// persistence ignore `signal` and are bounded only by a timeout. Otherwise a
/// cancelled caller could discard the only valid refresh token. Callers that
/// must return promptly on cancellation race this promise with their signal.
///
/// Resolves with the stored OAuth credential after the operation, or undefined
/// when the provider no longer has an OAuth credential.
pub async fn refresh_stored_oauth_credential(
    credentials: &dyn CredentialStore,
    provider_id: &str,
    oauth: &OAuthAuth,
    needs_refresh: Arc<dyn Fn(&OAuthCredential) -> bool + Send + Sync>,
    signal: &AbortSignal,
) -> Result<Option<OAuthCredential>, AuthError> {
    let lock_wait = AbortController::new();
    let cancel = lock_wait.clone();
    let reason_signal = signal.clone();
    // Removed when this future ends or is dropped: upstream's `finally { signal.removeEventListener(...) }`.
    let cancel_lock_wait_guard =
        signal.add_abort_listener_guard(move || cancel.abort(reason_signal.reason()));
    let cancel_lock_wait = cancel_lock_wait_guard.id();
    if signal.aborted() {
        lock_wait.abort(signal.reason());
    }
    let task_signal = signal.clone();
    let task_oauth = oauth.clone();
    let task_provider_id = provider_id.to_owned();
    let result = credentials
        .modify(
            provider_id,
            Box::new(move |current| {
                async move {
                    task_signal.remove_abort_listener(cancel_lock_wait);
                    throw_if_aborted(&task_signal)?;
                    // logged out meanwhile
                    let Some(Credential::OAuth(current)) = current else {
                        return Ok(None);
                    };
                    // another process/request refreshed
                    if !needs_refresh(&current) {
                        return Ok(None);
                    }
                    match task_oauth
                        .refresh(current, timeout_signal(DEFAULT_OAUTH_REFRESH_TIMEOUT_MS))
                        .await
                    {
                        Ok(refreshed) => Ok(Some(Credential::OAuth(refreshed))),
                        Err(error) => Err(models_error(
                            ModelsErrorCode::Oauth,
                            format!("OAuth refresh failed for {task_provider_id}"),
                            Some(error),
                        )),
                    }
                }
                .boxed()
            }),
            AuthOperationOptions {
                signal: Some(lock_wait.signal().clone()),
            },
        )
        .await;
    drop(cancel_lock_wait_guard);
    match result {
        Ok(Some(Credential::OAuth(post))) => Ok(Some(post)),
        Ok(_) => Ok(None),
        Err(error) => {
            if error.is::<ModelsError>() {
                return Err(error);
            }
            throw_if_aborted(signal)?;
            Err(models_error(
                ModelsErrorCode::Auth,
                format!("Credential store modify failed for {provider_id}"),
                Some(error),
            ))
        }
    }
}

/// OAuth resolution with double-checked locking: tokens with less than five
/// minutes remaining are refreshed through `refreshStoredOAuthCredential`.
async fn resolve_stored_oauth(
    credentials: &dyn CredentialStore,
    provider_id: &str,
    oauth: &OAuthAuth,
    stored: OAuthCredential,
    signal: &AbortSignal,
    min_oauth_validity_ms: Option<f64>,
) -> Result<Option<AuthResult>, AuthError> {
    let minimum_validity_ms =
        DEFAULT_OAUTH_MINIMUM_VALIDITY_MS.max(min_oauth_validity_ms.unwrap_or(0.0));
    let expires_soon = Arc::new(move |credential: &OAuthCredential| {
        now_ms() + minimum_validity_ms >= credential.expires
    });
    let mut credential = stored;

    if expires_soon(&credential) {
        // Optimistic check said expired; the authoritative check runs under the lock.
        let post = refresh_stored_oauth_credential(
            credentials,
            provider_id,
            oauth,
            expires_soon.clone(),
            signal,
        )
        .await?;
        // logged out meanwhile
        let Some(post) = post else { return Ok(None) };
        credential = post;
        // The normal five-minute window triggers a refresh but does not impose a
        // provider contract. Explicit callers (such as bearer-token export) do
        // require the requested minimum after the refresh.
        if min_oauth_validity_ms.is_some() && expires_soon(&credential) {
            return Err(models_error(
                ModelsErrorCode::Oauth,
                format!("OAuth refresh returned a token that expires too soon for {provider_id}"),
                None,
            ));
        }
    }

    match oauth.to_auth(credential).await {
        Ok(auth) => Ok(Some(AuthResult {
            auth,
            env: None,
            source: Some("OAuth".into()),
        })),
        Err(error) => Err(models_error(
            ModelsErrorCode::Oauth,
            format!("OAuth auth derivation failed for {provider_id}"),
            Some(error),
        )),
    }
}

async fn resolve_api_key(
    auth_context: Arc<dyn AuthContext>,
    api_key: &ApiKeyAuth,
    provider_id: &str,
    credential: Option<ApiKeyCredential>,
    signal: &AbortSignal,
) -> Result<Option<AuthResult>, AuthError> {
    (api_key.resolve)(ApiKeyAuthInput {
        ctx: auth_context,
        credential,
        signal: signal.clone(),
    })
    .await
    .map_err(|error| {
        models_error(
            ModelsErrorCode::Auth,
            format!("API key auth failed for provider {provider_id}"),
            Some(error),
        )
    })
}

async fn read_credential(
    credentials: &dyn CredentialStore,
    provider_id: &str,
    signal: &AbortSignal,
) -> Result<Option<Credential>, AuthError> {
    credentials
        .read(
            provider_id,
            AuthOperationOptions {
                signal: Some(signal.clone()),
            },
        )
        .await
        .map_err(|error| {
            models_error(
                ModelsErrorCode::Auth,
                format!("Credential store read failed for {provider_id}"),
                Some(error),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::context::default_provider_auth_context;
    use crate::auth::credential_store::InMemoryCredentialStore;
    use crate::auth::helpers::env_api_key_auth;
    use crate::auth::types::{ModelAuth, auth_error};

    fn oauth(refresh_fails: bool) -> OAuthAuth {
        OAuthAuth {
            name: "Example".into(),
            is_subscription: None,
            login_label: None,
            login: Arc::new(|_, _| async { Err(auth_error("no login")) }.boxed()),
            refresh: Arc::new(move |credential, _| {
                async move {
                    if refresh_fails {
                        return Err(auth_error("invalid_grant"));
                    }
                    Ok(OAuthCredential {
                        access: "fresh".into(),
                        expires: now_ms() + 3_600_000.0,
                        ..credential
                    })
                }
                .boxed()
            }),
            to_auth: Arc::new(|credential| {
                async move {
                    Ok(ModelAuth {
                        api_key: Some(credential.access),
                        ..ModelAuth::default()
                    })
                }
                .boxed()
            }),
        }
    }

    async fn store_expired() -> InMemoryCredentialStore {
        let store = InMemoryCredentialStore::new();
        store
            .modify(
                "p",
                Box::new(|_| {
                    async {
                        Ok(Some(Credential::OAuth(OAuthCredential {
                            access: "stale".into(),
                            refresh: "r".into(),
                            expires: 0.0,
                            ..OAuthCredential::default()
                        })))
                    }
                    .boxed()
                }),
                AuthOperationOptions::default(),
            )
            .await
            .unwrap();
        store
    }

    #[tokio::test]
    async fn refreshes_an_expiring_oauth_credential_and_persists_it() {
        let store = store_expired().await;
        let auth = ProviderAuth {
            api_key: Some(env_api_key_auth("Example", &["PI_AI_RESOLVE_TEST_UNSET"])),
            oauth: Some(oauth(false)),
        };
        let provider = AuthProvider {
            id: "p",
            auth: &auth,
        };
        let result =
            resolve_provider_auth(provider, &store, &default_provider_auth_context(), None)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(result.auth.api_key.as_deref(), Some("fresh"));
        assert_eq!(result.source.as_deref(), Some("OAuth"));
        let stored = store
            .read("p", AuthOperationOptions::default())
            .await
            .unwrap();
        assert!(matches!(stored, Some(Credential::OAuth(c)) if c.access == "fresh"));

        let overrides = AuthResolutionOverrides {
            api_key: Some("override".into()),
            ..AuthResolutionOverrides::default()
        };
        let result = resolve_provider_auth(
            provider,
            &store,
            &default_provider_auth_context(),
            Some(&overrides),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.auth.api_key.as_deref(), Some("override"));
    }

    #[tokio::test]
    async fn a_dropped_refresh_removes_its_abort_listener_from_the_callers_signal() {
        let store = store_expired().await;
        // Hold the provider's lock, so the refresh waits for it with its listener on the caller's signal.
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let holder = store.modify(
            "p",
            Box::new(|_| {
                async move {
                    let _ = held.await;
                    Ok(None)
                }
                .boxed()
            }),
            AuthOperationOptions::default(),
        );
        let holder = tokio::spawn(holder);
        let caller = AbortController::new();
        let oauth = oauth(false);
        let refresh = refresh_stored_oauth_credential(
            &store,
            "p",
            &oauth,
            Arc::new(|_| true),
            caller.signal(),
        );
        let timed_out = tokio::time::timeout(Duration::from_millis(20), refresh).await;
        assert!(timed_out.is_err());
        assert_eq!(caller.signal().listener_count(), 0);
        let _ = release.send(());
        holder.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_failed_refresh_is_an_oauth_models_error() {
        let store = store_expired().await;
        let auth = ProviderAuth {
            api_key: None,
            oauth: Some(oauth(true)),
        };
        let error = resolve_provider_auth(
            AuthProvider {
                id: "p",
                auth: &auth,
            },
            &store,
            &default_provider_auth_context(),
            None,
        )
        .await
        .unwrap_err();
        let error = error.downcast::<ModelsError>().unwrap();
        assert_eq!(error.code, ModelsErrorCode::Oauth);
        assert_eq!(error.message, "OAuth refresh failed for p: invalid_grant");
    }
}
