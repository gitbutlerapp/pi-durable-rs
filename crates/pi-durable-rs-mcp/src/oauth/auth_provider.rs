//! The auth provider for connections to an OAuth-protected MCP server: it sends the stored access token
//! and refreshes it, but never starts a browser flow. When the user has to sign in, it fails with
//! `McpOAuthAuthorizationRequiredError` and the application runs `start_mcp_sign_in`.
//!
//! - `McpAuthProvider` holds the `AuthProvider` (`auth`) and has `settled()`. `token()` and `on_unauthorized()` call
//!   the provider's callbacks.
//! - `settings` returns a `Result`: a secret that fails to resolve fails the refresh.
//! - The shared refresh runs as a tokio task (`InFlight`, flow.rs), as a promise runs whether or not anyone
//!   awaits it.

use std::sync::Arc;

use crate::auth_provider::{AuthProvider, McpFetch, UnauthorizedContext};
use crate::oauth::client_settings::{
    DEFAULT_REDIRECT_URL, McpClientMetadataDocuments, McpOAuthClientOptions, McpOAuthServerStore,
    McpOAuthSettings, create_oauth_client_provider, loopback_settings, registered_redirect_urls,
    timed_fetch,
};
use crate::oauth::discovery::parse_www_authenticate;
use crate::oauth::errors::{McpOAuthAuthorizationRequiredError, McpOAuthError};
use crate::oauth::flow::{InFlight, OAuthFlowOptions, OAuthFlowResult, authorize_mcp, header};
use crate::oauth::provider::{McpOAuthState, date_now};
use crate::oauth::types::OAuthChallenge;
use crate::transports::streamable_http::default_fetch;
use crate::transports::transport::McpTransportError;

/// An `AuthProvider` that can say when its refreshes have finished.
#[derive(Clone)]
pub struct McpAuthProvider {
    pub auth: AuthProvider,
    refreshing: InFlight,
}

impl McpAuthProvider {
    /// `token()`.
    pub async fn token(&self) -> Result<Option<String>, McpTransportError> {
        (self.auth.token)().await
    }

    /// `onUnauthorized(context)`.
    pub async fn on_unauthorized(
        &self,
        context: UnauthorizedContext,
    ) -> Result<(), McpTransportError> {
        match &self.auth.on_unauthorized {
            Some(on_unauthorized) => on_unauthorized(context).await,
            None => Ok(()),
        }
    }

    /// Resolves when no refresh is running, so shutdown does not drop rotated tokens before they are saved.
    pub async fn settled(&self) {
        if let Some(refreshing) = self.refreshing.current() {
            let _ = refreshing.await;
        }
    }
}

/// Access tokens this close to expiry are refreshed before they are sent.
const REFRESH_SKEW_MS: f64 = 30_000.0;

/// `settings()`.
pub type McpOAuthSettingsFn =
    Arc<dyn Fn() -> Result<McpOAuthSettings, McpOAuthError> + Send + Sync>;

/// `onChallenge(challenge)`.
pub type OnChallengeFn = Arc<dyn Fn(OAuthChallenge) + Send + Sync>;

/// `Omit<McpOAuthClientOptions, "settings"> & { settings, onChallenge, redirectUrl }`.
#[derive(Clone)]
pub struct McpAuthProviderOptions {
    pub server_url: String,
    pub store: Arc<dyn McpOAuthServerStore>,
    pub client_name: String,
    pub client_metadata_documents: Option<McpClientMetadataDocuments>,
    pub settings: McpOAuthSettingsFn,
    pub on_challenge: OnChallengeFn,
    /// A redirect URI the application signs in with, such as its https callback route. Refreshing tokens
    /// from a sign-in with a Client ID Metadata Document needs a redirect URI the documents list; a
    /// refresh never redirects, so any listed one works. Default: the loopback redirect URI of `settings`.
    pub redirect_url: Option<String>,
    /// The fetch a refresh before the token expires goes through. Default: `default_fetch()`. A refresh
    /// after a 401 uses the transport's fetch.
    pub fetch: Option<McpFetch>,
}

/// Auth provider for MCP connections: sends the stored access token and refreshes it when it is about
/// to expire or after a 401. Fails with `McpOAuthAuthorizationRequiredError` when the user has to sign in,
/// including when the server asks for more scope (`insufficient_scope`). `on_challenge` receives the
/// server's `WWW-Authenticate` challenge so sign-in can use its resource metadata URL and scope.
/// `settings` is only called when a refresh is needed, so a secret that fails to resolve fails the
/// refresh instead of the whole connection setup.
///
/// Many servers rotate refresh tokens, so two refreshes with the same refresh token lose the grant.
/// Requests in this process share one refresh, and other processes are kept out by the store's
/// refresh lock, held from reading the tokens to saving new ones. Tokens that changed meanwhile
/// (another process refreshed them, or the user signed in) are used without refreshing.
pub fn create_mcp_auth_provider(options: McpAuthProviderOptions) -> McpAuthProvider {
    let refreshing = InFlight::default();

    // Replace `stale_token`, the access token that expired or was rejected.
    let refresh = {
        let options = options.clone();
        let refreshing = refreshing.clone();
        move |stale_token: Option<String>, fetch: McpFetch, challenge: Option<OAuthChallenge>| {
            let options = options.clone();
            refreshing.get_or_start(move || {
                Box::pin(async move {
                    let store = options.store.clone();
                    store
                        .with_refresh_lock(async move {
                            let store = options.store.clone();
                            let state = store.load().await?;
                            let tokens = state.as_ref().and_then(|state| state.tokens.as_ref());
                            if tokens.map(|tokens| &tokens.access_token) != stale_token.as_ref() {
                                return Ok(());
                            }
                            let refreshable = tokens
                                .and_then(|tokens| tokens.refresh_token.as_deref())
                                .is_some_and(|token| !token.is_empty());
                            let Some(state) = state.filter(|_| refreshable) else {
                                return Err(McpOAuthAuthorizationRequiredError.into());
                            };
                            let client = McpOAuthClientOptions {
                                server_url: options.server_url.clone(),
                                store,
                                settings: (options.settings)()?,
                                client_name: options.client_name.clone(),
                                client_metadata_documents: options
                                    .client_metadata_documents
                                    .clone(),
                            };
                            let result = refresh_stored_tokens(
                                &client,
                                &state,
                                RefreshStoredTokensOptions {
                                    fetch: Some(fetch),
                                    challenge,
                                    redirect_url: options.redirect_url.clone(),
                                },
                            )
                            .await?;
                            if result == OAuthFlowResult::Redirect {
                                return Err(McpOAuthAuthorizationRequiredError.into());
                            }
                            Ok(())
                        })
                        .await
                })
            })
        }
    };
    let refresh = Arc::new(refresh);

    let token = {
        let refresh = refresh.clone();
        let refreshing = refreshing.clone();
        let store = options.store.clone();
        let fetch = options.fetch.clone().unwrap_or_else(default_fetch);
        Arc::new(move || {
            let refresh = refresh.clone();
            let refreshing = refreshing.clone();
            let store = store.clone();
            let fetch = fetch.clone();
            Box::pin(async move {
                if let Some(current) = refreshing.current() {
                    let _ = current.await;
                }
                let state = store.load().await?;
                let token = state
                    .as_ref()
                    .and_then(|state| state.tokens.as_ref())
                    .map(|tokens| tokens.access_token.clone());
                let expired = state
                    .as_ref()
                    .and_then(|state| state.tokens_expire_at)
                    .is_some_and(|expire_at| expire_at - REFRESH_SKEW_MS <= date_now());
                let refreshable = state
                    .as_ref()
                    .and_then(|state| state.tokens.as_ref())
                    .and_then(|tokens| tokens.refresh_token.as_deref())
                    .is_some_and(|token| !token.is_empty());
                if !expired || !refreshable {
                    return Ok(token);
                }
                // Failures fall through: the request goes out with the old token and a 401 decides what happens.
                let _ = refresh(token, fetch, None).await;
                Ok(store
                    .load()
                    .await?
                    .and_then(|state| state.tokens)
                    .map(|tokens| tokens.access_token))
            })
                as futures::future::BoxFuture<'static, Result<Option<String>, McpOAuthError>>
        })
    };

    let on_challenge = options.on_challenge.clone();
    McpAuthProvider {
        auth: AuthProvider {
            token: Arc::new(move || {
                let token = token();
                Box::pin(async move { token.await.map_err(McpTransportError::from) })
            }),
            on_unauthorized: Some(Arc::new(move |context: UnauthorizedContext| {
                let refresh = refresh.clone();
                let on_challenge = on_challenge.clone();
                Box::pin(async move {
                    let challenge = parse_www_authenticate(
                        header(context.response.headers(), "www-authenticate").as_deref(),
                    );
                    on_challenge(challenge.clone());
                    // A refresh keeps the granted scope, so more scope needs a new sign-in.
                    if challenge.error.as_deref() == Some("insufficient_scope") {
                        return Err(McpOAuthError::from(McpOAuthAuthorizationRequiredError).into());
                    }
                    let UnauthorizedContext { fetch, token, .. } = context;
                    refresh(token, fetch, Some(challenge))
                        .await
                        .map_err(McpTransportError::from)
                })
            })),
        },
        refreshing,
    }
}

#[derive(Clone, Default)]
pub struct RefreshStoredTokensOptions {
    pub fetch: Option<McpFetch>,
    pub challenge: Option<OAuthChallenge>,
    pub redirect_url: Option<String>,
}

/// Refresh the tokens of `state` with the stored client (or the document it signed in with), or report
/// `Redirect` when that is not possible. `options.redirect_url` is a redirect URI the application signs in
/// with, tried before the loopback ones of the settings and the stored client. Never registers a client or
/// prepares an authorization request, so a pending sign-in stays usable. Call while holding the store's
/// refresh lock. Not cancellable: a refresh the server answered may have rotated the refresh token, so its
/// answer must be saved.
pub async fn refresh_stored_tokens(
    client: &McpOAuthClientOptions,
    state: &McpOAuthState,
    options: RefreshStoredTokensOptions,
) -> Result<OAuthFlowResult, McpOAuthError> {
    // Refreshing never redirects the user; the redirect URI only decides whether tokens without a stored
    // client can be refreshed with a Client ID Metadata Document, so any URI the documents list works.
    let candidates: Vec<String> = [
        options.redirect_url.clone(),
        loopback_settings(&client.settings)?.fixed_redirect_url,
        registered_redirect_urls(state.client_information.as_ref())
            .into_iter()
            .next(),
    ]
    .into_iter()
    .flatten()
    .collect();
    let redirect_url = candidates
        .into_iter()
        .find(|url| {
            client
                .client_metadata_documents
                .as_ref()
                .is_some_and(|documents| documents.lists_redirect_url(url))
        })
        .unwrap_or_else(|| DEFAULT_REDIRECT_URL.to_string());
    let provider = create_oauth_client_provider(client, &redirect_url, None)?;
    authorize_mcp(
        &provider,
        &OAuthFlowOptions {
            server_url: client.server_url.clone(),
            resource_metadata_url: options
                .challenge
                .and_then(|challenge| challenge.resource_metadata_url),
            authorization_server_metadata_url: client.settings.auth_server_metadata_url.clone(),
            fetch: Some(timed_fetch(options.fetch)),
            refresh_only: true,
            ..OAuthFlowOptions::default()
        },
    )
    .await
}
