//! Sign-in to an OAuth-protected MCP server, in two halves so an application can complete it in another
//! request with the same state store: `start_mcp_sign_in` refreshes the stored tokens when it can, or else
//! prepares the browser step and returns the authorization URL; `complete_mcp_sign_in` exchanges the
//! authorization code. The code arrives through a loopback callback server (`loopback.rs`), the
//! application's own https callback route, or a redirect URL the user pastes.
//!
//! - `McpSignInOptions extends McpOAuthClientOptions` holds them as `client`.
//! - `complete_mcp_sign_in` takes `authorization` and `response` as arguments next to the options.
//! - `McpSignInRedirect` serializes with its `kind`, so it stores as the TypeScript pi's object does; `McpSignInStart`
//!   is `{ kind: "authorized" }` or the redirect. Both read only an object whose `kind` matches, as a discriminated
//!   union does.
//! - The refresh before a sign-in runs as a tokio task, so it completes and saves its tokens when the sign-in
//!   is cancelled.

use std::sync::Arc;

use parking_lot::Mutex;
use pi_durable_rs_js::AbortSignal;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use url::Url;

use crate::auth_provider::McpFetch;
use crate::oauth::auth_provider::{RefreshStoredTokensOptions, refresh_stored_tokens};
use crate::oauth::callback::OAuthCallback;
use crate::oauth::client_settings::{
    ClientRegistration, McpOAuthClientOptions, create_oauth_client_provider,
    offers_client_metadata_document, registered_redirect_urls, timed_fetch,
};
use crate::oauth::errors::McpOAuthError;
use crate::oauth::flow::{
    OAuthFlowOptions, OAuthFlowResult, authorize_mcp, search_param, step_up_scope,
};
use crate::oauth::provider::McpOAuthState;
use crate::oauth::types::{KeyOrder, OAuthChallenge};

/// Options of both halves of a sign-in. Pass the same values to `start_mcp_sign_in` and `complete_mcp_sign_in`.
#[derive(Clone)]
pub struct McpSignInOptions {
    pub client: McpOAuthClientOptions,
    /// Redirect URI chosen by the caller: a loopback one (`listen_for_loopback_sign_in`) or an https callback
    /// route of the application. Pass the same one to both halves: the authorization request may use a
    /// variant specific to the MCP server (`McpSignInRedirect::redirect_url`), which the flow derives from it.
    pub redirect_url: String,
    /// The server's challenge that asked for the sign-in; its resource metadata URL and scope apply.
    pub challenge: Option<OAuthChallenge>,
    /// Aborting stops the sign-in at once with `McpSignInCancelledError`, also while `start_mcp_sign_in` waits
    /// for the store's refresh lock. A refresh already sent still completes and saves its tokens.
    pub signal: Option<AbortSignal>,
    /// The fetch every request of the sign-in goes through: discovery on the MCP server, the authorization
    /// server's metadata, client registration, the code exchange and a refresh. Default: `default_fetch()`.
    /// An application whose requests must leave from another machine passes that machine's fetch.
    pub fetch: Option<McpFetch>,
}

/// The browser step of a sign-in, from `start_mcp_sign_in`. Plain data, so an application can persist it.
/// It serializes with `"kind": "redirect"` first, as the TypeScript pi's object does, and reads only an object with
/// that `kind`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    remote = "Self",
    tag = "kind",
    rename = "redirect",
    rename_all = "camelCase"
)]
pub struct McpSignInRedirect {
    /// Open in the user's browser.
    pub authorization_url: String,
    /// The redirect URI of the authorization request; the authorization response must arrive on it.
    pub redirect_url: String,
    /// The `state` parameter the authorization response must carry.
    pub state: String,
    /// The scope requested, if any. Saved with the tokens when the token response names none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

// serde writes a struct's `tag` but does not check it on input, so the inherent `deserialize` that
// `remote = "Self"` generates reads the fields only, and `kind` is checked through `McpSignInStart`.
impl Serialize for McpSignInRedirect {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        McpSignInRedirect::serialize(self, serializer)
    }
}

impl<'de> Deserialize<'de> for McpSignInRedirect {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match McpSignInStart::deserialize(deserializer)? {
            McpSignInStart::Redirect(redirect) => Ok(redirect),
            McpSignInStart::Authorized => Err(serde::de::Error::invalid_value(
                serde::de::Unexpected::Str("authorized"),
                &"kind \"redirect\"",
            )),
        }
    }
}

/// Result of `start_mcp_sign_in`: signed in by refreshing the stored tokens, or the browser step. `kind`
/// tells them apart.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum McpSignInStart {
    /// `{ kind: "authorized" }`.
    Authorized,
    /// Serializes with its own `kind`.
    #[serde(deserialize_with = "McpSignInRedirect::deserialize")]
    Redirect(McpSignInRedirect),
}

impl Serialize for McpSignInStart {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            McpSignInStart::Authorized => {
                let mut object = serializer.serialize_struct("McpSignInStart", 1)?;
                object.serialize_field("kind", "authorized")?;
                object.end()
            }
            McpSignInStart::Redirect(redirect) => redirect.serialize(serializer),
        }
    }
}

/// An authorization response: from a callback server, a callback route, or `response_from_redirect_url`.
pub type McpAuthorizationResponse = OAuthCallback;

/// The user or the application cancelled a sign-in (its `signal` was aborted, or the user gave up).
#[derive(Clone, Debug, Default, PartialEq, Eq, thiserror::Error)]
#[error("Sign-in cancelled")]
pub struct McpSignInCancelledError;

impl McpSignInCancelledError {
    pub fn name(&self) -> &'static str {
        "McpSignInCancelledError"
    }
}

/// First half of a sign-in. Without a step-up (`insufficient_scope`), it first tries to refresh the stored
/// tokens with the stored client, whatever `redirect_url` is (`Authorized`). The refresh takes the store's
/// refresh lock, so never call this while holding it; when another process holds the lock for the whole
/// wait (`McpRefreshLockBusyError`), the refresh is skipped, and any other failure of the lock fails the
/// sign-in. Otherwise it prepares the browser step (`Redirect`): a fresh `state`, and a stored client that
/// cannot use `redirect_url` is dropped with its tokens. Requests to the authorization server are
/// time-limited.
pub async fn start_mcp_sign_in(
    options: &McpSignInOptions,
) -> Result<McpSignInStart, McpOAuthError> {
    if options.signal.as_ref().is_some_and(AbortSignal::aborted) {
        return Err(McpSignInCancelledError.into());
    }
    // A refresh keeps the granted scope; a server asking for more needs the browser step.
    let step_up = options
        .challenge
        .as_ref()
        .is_some_and(|challenge| challenge.error.as_deref() == Some("insufficient_scope"));
    if !step_up && refresh_before_sign_in(options).await? == OAuthFlowResult::Authorized {
        return Ok(McpSignInStart::Authorized);
    }
    cancellable(options.signal.as_ref(), async {
        start_browser_step(options, step_up)
            .await
            .map(McpSignInStart::Redirect)
    })
    .await
}

/// Refresh the stored tokens, unless `cimd` is to replace a registered client. The refresh uses
/// `redirect_url` when the tokens came from a Client ID Metadata Document whose documents list it.
async fn refresh_before_sign_in(
    options: &McpSignInOptions,
) -> Result<OAuthFlowResult, McpOAuthError> {
    let client = options.client.clone();
    let challenge = options.challenge.clone();
    let redirect_url = options.redirect_url.clone();
    let signal = options.signal.clone();
    let fetch = options.fetch.clone();
    let store = client.store.clone();
    let refreshed = tokio::spawn(async move {
        let locked_store = store.clone();
        store
            .with_refresh_lock(async move {
                // The lock may arrive after the sign-in was cancelled: return at once, so it is released.
                if signal.as_ref().is_some_and(AbortSignal::aborted) {
                    return Ok(OAuthFlowResult::Redirect);
                }
                let Some(state) = locked_store.load().await? else {
                    return Ok(OAuthFlowResult::Redirect);
                };
                if state
                    .tokens
                    .as_ref()
                    .and_then(|tokens| tokens.refresh_token.as_deref())
                    .is_none_or(str::is_empty)
                {
                    return Ok(OAuthFlowResult::Redirect);
                }
                let settings = &client.settings;
                if settings.client_registration == Some(ClientRegistration::Cimd)
                    && state.client_information.is_some()
                    && settings.client_id.as_deref().is_none_or(str::is_empty)
                {
                    return Ok(OAuthFlowResult::Redirect);
                }
                refresh_stored_tokens(
                    &client,
                    &state,
                    RefreshStoredTokensOptions {
                        fetch,
                        challenge,
                        redirect_url: Some(redirect_url),
                    },
                )
                .await
            })
            .await
    });
    let refreshed = async move {
        refreshed
            .await
            .unwrap_or_else(|error| Err(McpOAuthError::message(error.to_string())))
    };
    match until_aborted(options.signal.as_ref(), refreshed).await {
        // Another process is refreshing and took too long. The user signs in instead.
        Err(McpOAuthError::RefreshLockBusy(_)) => Ok(OAuthFlowResult::Redirect),
        result => result,
    }
}

/// `future`, or `McpSignInCancelledError` as soon as `signal` aborts. The caller runs the work as a task
/// that keeps running: a refresh the server answered must save its tokens.
async fn until_aborted<T>(
    signal: Option<&AbortSignal>,
    future: impl Future<Output = Result<T, McpOAuthError>>,
) -> Result<T, McpOAuthError> {
    let Some(signal) = signal else {
        return future.await;
    };
    tokio::select! {
        biased;
        () = signal.wait() => Err(McpSignInCancelledError.into()),
        result = future => result,
    }
}

async fn start_browser_step(
    options: &McpSignInOptions,
    step_up: bool,
) -> Result<McpSignInRedirect, McpOAuthError> {
    let McpOAuthClientOptions {
        store, settings, ..
    } = &options.client;
    let stored = store.load().await?;
    if let Some(stored) = &stored {
        store.save(state_for_sign_in(stored, options)).await?;
    }
    let authorization_url: Arc<Mutex<Option<Url>>> = Arc::default();
    let recorded = authorization_url.clone();
    let provider = create_oauth_client_provider(
        &options.client,
        &options.redirect_url,
        Some(Arc::new(move |url| {
            *recorded.lock() = Some(url);
            Box::pin(async { Ok(()) })
        })),
    )?;
    // A server asking for more scope gets it on top of the configured scope and, since the challenge
    // may list only the missing scopes, on top of the scope granted so far.
    let challenge_scope = options
        .challenge
        .as_ref()
        .and_then(|challenge| challenge.scope.clone());
    let scope = merge_scopes(&[
        settings.scope.clone(),
        if step_up {
            step_up_scope(
                stored
                    .as_ref()
                    .and_then(|stored| stored.tokens.as_ref())
                    .and_then(|tokens| tokens.scope.as_deref()),
                challenge_scope.as_deref(),
            )
        } else {
            challenge_scope
        },
    ]);
    authorize_mcp(
        &provider,
        &OAuthFlowOptions {
            scope,
            skip_refresh: true,
            ..flow_options(options)
        },
    )
    .await?;
    let Some(authorization_url) = authorization_url.lock().take() else {
        return Err(McpOAuthError::message(
            "OAuth flow did not produce an authorization URL",
        ));
    };
    let requested_scope =
        search_param(&authorization_url, "scope").filter(|scope| !scope.is_empty());
    Ok(McpSignInRedirect {
        // The flow picks the redirect URI, which may be specific to the MCP server.
        redirect_url: search_param(&authorization_url, "redirect_uri")
            .unwrap_or_else(|| options.redirect_url.clone()),
        authorization_url: authorization_url.to_string(),
        state: provider.oauth_state().await?,
        scope: requested_scope,
    })
}

/// The stored state for a browser step: without the last sign-in's `state`, and without a client that
/// cannot use `redirect_url`, along with its tokens.
fn state_for_sign_in(stored: &McpOAuthState, options: &McpSignInOptions) -> McpOAuthState {
    let settings = &options.client.settings;
    let redirect_url = &options.redirect_url;
    let mut next = McpOAuthState {
        oauth_state: None,
        ..stored.clone()
    };
    // A registered client cannot use another redirect URI, and its tokens belong to it. `cimd` replaces a
    // registered client; `auto` keeps it. A Client ID Metadata Document is not stored, so tokens without
    // a stored client belong to the document.
    let keep_client = settings
        .client_id
        .as_deref()
        .is_some_and(|id| !id.is_empty())
        || match &stored.client_information {
            Some(client) => {
                settings.client_registration != Some(ClientRegistration::Cimd)
                    && registered_redirect_urls(Some(client)).contains(redirect_url)
            }
            None => offers_client_metadata_document(
                settings,
                options.client.client_metadata_documents.as_ref(),
                redirect_url,
            ),
        };
    if !keep_client {
        next.client_information = None;
        next.tokens = None;
        next.tokens_expire_at = None;
    }
    // As the TypeScript pi spreads `stored` and deletes keys: a key set again later goes last.
    next.key_order = KeyOrder::of(&next);
    next
}

/// Scopes of both lists, each once.
fn merge_scopes(scopes: &[Option<String>]) -> Option<String> {
    let mut merged: Vec<&str> = Vec::new();
    for scope in scopes.iter().flatten() {
        for item in scope
            .split(pi_durable_rs_js::is_js_whitespace)
            .filter(|item| !item.is_empty())
        {
            if !merged.contains(&item) {
                merged.push(item);
            }
        }
    }
    (!merged.is_empty()).then(|| merged.join(" "))
}

/// Second half of a sign-in: exchanges the authorization code of `response` and saves the tokens. Pass
/// the options given to `start_mcp_sign_in`, including its `redirect_url` (not `authorization.redirect_url`).
/// Fails when the response carries another `state`, when another sign-in started with the store since, or
/// when the exchange would use another redirect URI than the authorization request (the options changed).
/// A redirect URL the user pasted goes through `response_from_redirect_url` first, which checks its path.
pub async fn complete_mcp_sign_in(
    options: &McpSignInOptions,
    authorization: &McpSignInRedirect,
    response: &McpAuthorizationResponse,
) -> Result<(), McpOAuthError> {
    cancellable(options.signal.as_ref(), async {
        if response.state != authorization.state {
            return Err(McpOAuthError::message(
                "The authorization response belongs to a different sign-in",
            ));
        }
        // The stored PKCE verifier belongs to the latest sign-in; exchanging with it would fail with
        // `invalid_grant`, which discards the stored tokens.
        let stored_state = options
            .client
            .store
            .load()
            .await?
            .and_then(|state| state.oauth_state);
        if stored_state.as_deref() != Some(authorization.state.as_str()) {
            return Err(McpOAuthError::message(
                "Another sign-in to this MCP server started since; sign in again",
            ));
        }
        let provider = create_oauth_client_provider(&options.client, &options.redirect_url, None)?;
        authorize_mcp(
            &provider,
            &OAuthFlowOptions {
                // Saved with the tokens when the token response names no scope, so it must be the requested one.
                scope: authorization.scope.clone(),
                authorization_redirect_url: Some(authorization.redirect_url.clone()),
                authorization_code: Some(response.code.clone()),
                iss: response.iss.clone(),
                ..flow_options(options)
            },
        )
        .await?;
        Ok(())
    })
    .await
}

/// `authorize_mcp` options of a sign-in, without the scope.
fn flow_options(options: &McpSignInOptions) -> OAuthFlowOptions {
    OAuthFlowOptions {
        server_url: options.client.server_url.clone(),
        fetch: Some(timed_fetch(options.fetch.clone())),
        signal: options.signal.clone(),
        resource_metadata_url: options
            .challenge
            .as_ref()
            .and_then(|challenge| challenge.resource_metadata_url.clone()),
        authorization_server_metadata_url: options.client.settings.auth_server_metadata_url.clone(),
        ..OAuthFlowOptions::default()
    }
}

/// Run `future`, reporting an abort of `signal` as `McpSignInCancelledError`.
pub async fn cancellable<T>(
    signal: Option<&AbortSignal>,
    future: impl Future<Output = Result<T, McpOAuthError>>,
) -> Result<T, McpOAuthError> {
    if signal.is_some_and(AbortSignal::aborted) {
        return Err(McpSignInCancelledError.into());
    }
    match future.await {
        Ok(value) => Ok(value),
        // Aborted requests fail with the signal's reason; report them as the cancellation they are.
        Err(_) if signal.is_some_and(AbortSignal::aborted) => Err(McpSignInCancelledError.into()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;

    use async_trait::async_trait;
    use serde_json::{Value, json};

    use super::*;
    use crate::oauth::client_settings::{McpOAuthServerStore, McpOAuthSettings, RefreshLockTask};
    use crate::oauth::provider::{McpOAuthStateStore, MemoryOAuthStateStore};

    fn redirect() -> McpSignInRedirect {
        McpSignInRedirect {
            authorization_url: "https://auth.example/authorize".to_string(),
            redirect_url: "https://app.example/callback".to_string(),
            state: "state-1".to_string(),
            scope: None,
        }
    }

    fn redirect_json(kind: Option<&str>) -> Value {
        let mut value = json!({
            "authorizationUrl": "https://auth.example/authorize",
            "redirectUrl": "https://app.example/callback",
            "state": "state-1",
        });
        if let Some(kind) = kind {
            value["kind"] = json!(kind);
        }
        value
    }

    #[test]
    fn sign_in_starts_read_back_by_their_kind() {
        let authorized = serde_json::to_value(McpSignInStart::Authorized).unwrap();
        assert_eq!(authorized, json!({ "kind": "authorized" }));
        assert_eq!(
            serde_json::from_value::<McpSignInStart>(authorized).unwrap(),
            McpSignInStart::Authorized
        );
        let redirect_text = serde_json::to_string(&McpSignInStart::Redirect(redirect())).unwrap();
        assert!(redirect_text.starts_with(r#"{"kind":"redirect","#));
        assert_eq!(
            serde_json::from_str::<McpSignInStart>(&redirect_text).unwrap(),
            McpSignInStart::Redirect(redirect())
        );
        // A persisted redirect is not `authorized`.
        assert_eq!(
            serde_json::from_value::<McpSignInStart>(redirect_json(Some("redirect"))).unwrap(),
            McpSignInStart::Redirect(redirect())
        );
    }

    #[test]
    fn sign_in_starts_without_a_known_kind_are_refused() {
        for kind in [None, Some("other"), Some("Redirect")] {
            assert!(
                serde_json::from_value::<McpSignInStart>(redirect_json(kind)).is_err(),
                "{kind:?}"
            );
        }
        assert!(serde_json::from_value::<McpSignInStart>(json!({})).is_err());
        assert!(serde_json::from_value::<McpSignInStart>(json!({ "kind": "other" })).is_err());
    }

    #[test]
    fn redirects_read_only_with_kind_redirect() {
        assert_eq!(
            serde_json::from_value::<McpSignInRedirect>(redirect_json(Some("redirect"))).unwrap(),
            redirect()
        );
        let text = serde_json::to_string(&redirect()).unwrap();
        assert!(text.starts_with(r#"{"kind":"redirect","#));
        assert_eq!(
            serde_json::from_str::<McpSignInRedirect>(&text).unwrap(),
            redirect()
        );
        for kind in [None, Some("authorized"), Some("other")] {
            assert!(
                serde_json::from_value::<McpSignInRedirect>(redirect_json(kind)).is_err(),
                "{kind:?}"
            );
        }
    }

    /// A store that runs refresh-lock tasks at once; `state_for_sign_in` reads only the options' settings.
    #[derive(Default)]
    struct UnlockedStore(MemoryOAuthStateStore);

    #[async_trait]
    impl McpOAuthStateStore for UnlockedStore {
        async fn load(&self) -> Result<Option<McpOAuthState>, McpOAuthError> {
            self.0.load().await
        }

        async fn save(&self, state: McpOAuthState) -> Result<(), McpOAuthError> {
            self.0.save(state).await
        }
    }

    #[async_trait]
    impl McpOAuthServerStore for UnlockedStore {
        async fn with_refresh_lock_dyn(
            &self,
            task: RefreshLockTask,
        ) -> Result<Box<dyn Any + Send>, McpOAuthError> {
            task.await
        }
    }

    #[test]
    fn keys_set_again_after_a_sign_in_starts_go_last() {
        let stored: McpOAuthState = serde_json::from_value(json!({
            "serverUrl": "https://mcp.example/mcp",
            "oauthState": "old-state",
            "clientInformation": {
                "client_id": "registered",
                "redirect_uris": ["http://127.0.0.1:1/callback"],
            },
            "tokens": { "access_token": "access", "token_type": "Bearer" },
            "codeVerifier": "verifier",
        }))
        .unwrap();
        let options = McpSignInOptions {
            client: McpOAuthClientOptions {
                server_url: "https://mcp.example/mcp".to_string(),
                store: Arc::new(UnlockedStore::default()),
                settings: McpOAuthSettings::default(),
                client_name: "Test".to_string(),
                client_metadata_documents: None,
            },
            // Another redirect URI than the registered client's: the client and its tokens go too.
            redirect_url: "https://app.example/callback".to_string(),
            challenge: None,
            signal: None,
            fetch: None,
        };
        let mut next = state_for_sign_in(&stored, &options);
        assert_eq!(
            serde_json::to_value(&next).unwrap(),
            json!({ "serverUrl": "https://mcp.example/mcp", "codeVerifier": "verifier" })
        );
        // As `{ ...next, oauthState }` orders them: the new key goes last.
        next.oauth_state = Some("new-state".to_string());
        assert_eq!(keys(&next), ["serverUrl", "codeVerifier", "oauthState"]);
        // Keys a later update adds follow in the order they are added.
        next.key_order = KeyOrder::of(&next);
        next.client_information = stored.client_information.clone();
        assert_eq!(
            keys(&next),
            [
                "serverUrl",
                "codeVerifier",
                "oauthState",
                "clientInformation"
            ]
        );
    }

    fn keys(state: &McpOAuthState) -> Vec<String> {
        match serde_json::to_value(state).unwrap() {
            Value::Object(object) => object.keys().cloned().collect(),
            _ => Vec::new(),
        }
    }
}
