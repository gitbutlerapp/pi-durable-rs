//! Port of packages/mcp/src/oauth/loopback.ts at upstream 0b251093e.
//!
//! How the authorization response of a sign-in reaches a local application: a loopback callback server
//! the browser redirects to, or a redirect URL the user pastes from the browser address bar.
//!
//! Deviations:
//! - `wait_for_loopback_sign_in` is a plain function that does what upstream's async function does before its
//!   first `await` at once (it registers the callback's `state` and calls `prompt_for_redirect_url`), and
//!   returns the future of the rest, as a promise runs whether or not anyone awaits it. The prompt runs as
//!   a tokio task, so it keeps running until it sees its signal aborted, as upstream's promise does. Its signal
//!   aborts once the race settles, as upstream's `finally` does, and also when the returned future is dropped
//!   before that, so a dropped wait does not leave the prompt running.

use std::sync::Arc;

use futures::future::BoxFuture;
use pi_js::{AbortOnDrop, AbortSignal};
use url::Url;

use crate::oauth::callback::{OAuthCallbackServer, OAuthCallbackServerOptions, RenderPageFn};
use crate::oauth::client_settings::{
    McpClientMetadataDocuments, McpOAuthServerStore, McpOAuthSettings, loopback_settings,
    offers_client_metadata_document, registered_redirect_urls, server_specific_path,
};
use crate::oauth::discovery::{origin, parse_url};
use crate::oauth::errors::McpOAuthError;
use crate::oauth::flow::search_param;
use crate::oauth::sign_in::{
    McpAuthorizationResponse, McpSignInCancelledError, McpSignInRedirect, cancellable,
};

/// A loopback callback server and the redirect URI it serves.
pub struct McpLoopbackCallback {
    pub callback: OAuthCallbackServer,
    /// Pass to `start_mcp_sign_in` and `complete_mcp_sign_in`.
    pub redirect_url: String,
}

/// The options of `listen_for_loopback_sign_in`.
#[derive(Clone)]
pub struct ListenForLoopbackSignInOptions {
    pub server_url: String,
    pub store: Arc<dyn McpOAuthServerStore>,
    pub settings: McpOAuthSettings,
    pub client_metadata_documents: Option<McpClientMetadataDocuments>,
    /// Renders the browser page after the redirect. Default: plain text.
    pub render_page: Option<RenderPageFn>,
}

/// Listen for the authorization response of a sign-in on loopback, where `settings` say: `callback_url`
/// and `callback_port`, else the port of the stored client's redirect URI (so that client stays valid) or
/// a free one. Pass the sign-in's `client_metadata_documents`, so the callback server also serves the
/// server-specific redirect URI. Close the callback server when the sign-in ends.
pub async fn listen_for_loopback_sign_in(
    options: ListenForLoopbackSignInOptions,
) -> Result<McpLoopbackCallback, McpOAuthError> {
    let settings = &options.settings;
    let loopback = loopback_settings(settings)?;
    let stored = options.store.load().await?;
    let registered = registered_redirect_urls(
        stored
            .as_ref()
            .and_then(|state| state.client_information.as_ref()),
    )
    .into_iter()
    .next();
    let port = match loopback.port {
        Some(port) => Some(port),
        // `Number(url.port) || undefined`: no port and port 0 both mean none.
        None => match &registered {
            Some(registered) => parse_url(registered)?.port().filter(|port| *port != 0),
            None => None,
        },
    };
    let offers_document = offers_client_metadata_document(
        settings,
        options.client_metadata_documents.as_ref(),
        &loopback.url,
    );
    let listen_options = OAuthCallbackServerOptions {
        host: Some(loopback.host.clone()),
        redirect_host: Some(loopback.redirect_host.clone()),
        path: Some(loopback.path.clone()),
        // The redirect URI of a server-specific Client ID Metadata Document.
        extra_paths: Some(if offers_document {
            vec![server_specific_path(&loopback.path, &options.server_url)?]
        } else {
            Vec::new()
        }),
        render_page: options.render_page.clone(),
        ..OAuthCallbackServerOptions::default()
    };
    let callback = match OAuthCallbackServer::listen(OAuthCallbackServerOptions {
        port: Some(port.unwrap_or(0)),
        ..listen_options.clone()
    })
    .await
    {
        Ok(callback) => callback,
        Err(error) => {
            // A configured port is required; the stored client's port is only preferred.
            if loopback.port.is_some() || port.is_none() {
                return Err(error);
            }
            OAuthCallbackServer::listen(listen_options).await?
        }
    };
    let redirect_url = loopback
        .fixed_redirect_url
        .unwrap_or_else(|| callback.redirect_url.clone());
    Ok(McpLoopbackCallback {
        callback,
        redirect_url,
    })
}

/// `promptForRedirectUrl(signal)`.
pub type PromptForRedirectUrlFn = Arc<
    dyn Fn(AbortSignal) -> BoxFuture<'static, Result<Option<String>, McpOAuthError>> + Send + Sync,
>;

/// The options of `wait_for_loopback_sign_in`.
pub struct WaitForLoopbackSignInOptions<'a> {
    pub callback: &'a OAuthCallbackServer,
    /// The `Redirect` result of `start_mcp_sign_in`.
    pub authorization: McpSignInRedirect,
    /// Ask for the redirect URL, for when the browser cannot reach the loopback callback (for example over
    /// SSH). Aborted once the callback arrives or the sign-in is cancelled. Resolving to `None` or an
    /// empty string cancels the sign-in.
    pub prompt_for_redirect_url: Option<PromptForRedirectUrlFn>,
    pub signal: Option<AbortSignal>,
}

/// Wait for the authorization response on a loopback callback server, or for a redirect URL the user
/// pastes from the browser address bar, whichever comes first. Aborting `signal` stops the wait with
/// `McpSignInCancelledError`.
pub fn wait_for_loopback_sign_in(
    options: WaitForLoopbackSignInOptions<'_>,
) -> BoxFuture<'static, Result<McpAuthorizationResponse, McpOAuthError>> {
    let WaitForLoopbackSignInOptions {
        callback,
        authorization,
        prompt_for_redirect_url,
        signal: outer,
    } = options;
    // Aborts once the race settles or the returned future is dropped, as upstream's `finally`.
    let controller = AbortOnDrop::new();
    let signal = match &outer {
        Some(outer) => AbortSignal::any(&[controller.signal().clone(), outer.clone()]),
        None => controller.signal().clone(),
    };
    let path = match parse_url(&authorization.redirect_url) {
        Ok(url) => url.path().to_string(),
        Err(error) => return Box::pin(async move { Err(error) }),
    };
    let from_browser = match callback.wait_for_callback(&authorization.state, Some(&path)) {
        Ok(from_browser) => from_browser,
        Err(error) => return Box::pin(async move { Err(error) }),
    };
    let from_user: BoxFuture<'static, Result<McpAuthorizationResponse, McpOAuthError>> =
        match prompt_for_redirect_url {
            Some(prompt) => {
                let prompted = tokio::spawn(prompt(signal.clone()));
                let authorization = authorization.clone();
                Box::pin(async move {
                    let input = prompted
                        .await
                        .map_err(|error| McpOAuthError::message(error.to_string()))??;
                    match input.filter(|input| !pi_js::trim(input).is_empty()) {
                        None => Err(McpSignInCancelledError.into()),
                        Some(input) => response_from_redirect_url(&input, &authorization),
                    }
                })
            }
            None => {
                let signal = signal.clone();
                Box::pin(async move {
                    signal.wait().await;
                    Err(McpSignInCancelledError.into())
                })
            }
        };
    Box::pin(async move {
        let result = cancellable(outer.as_ref(), async {
            tokio::select! {
                biased;
                result = from_browser => result,
                result = from_user => result,
            }
        })
        .await;
        // The losing side ends once the prompt is aborted or the callback server closes.
        drop(controller);
        result
    })
}

/// The authorization response in a redirect URL the user pasted from the browser address bar. Fails when
/// the URL is not on the sign-in's redirect URI, carries another `state`, or reports an error.
pub fn response_from_redirect_url(
    input: &str,
    authorization: &McpSignInRedirect,
) -> Result<McpAuthorizationResponse, McpOAuthError> {
    let Ok(url) = Url::parse(pi_js::trim(input)) else {
        return Err(McpOAuthError::message(
            "Expected the full redirect URL from the browser address bar",
        ));
    };
    let redirect_url = parse_url(&authorization.redirect_url)?;
    // A server-specific redirect URI tells authorization servers apart, so it must match exactly.
    if origin(&url) != origin(&redirect_url) || url.path() != redirect_url.path() {
        return Err(McpOAuthError::message(
            "The redirect URL does not match this sign-in's redirect URI",
        ));
    }
    if let Some(error) = search_param(&url, "error").filter(|error| !error.is_empty()) {
        return Err(McpOAuthError::message(
            search_param(&url, "error_description").unwrap_or(error),
        ));
    }
    let state = search_param(&url, "state");
    if state.as_deref() != Some(authorization.state.as_str()) {
        return Err(McpOAuthError::message(
            "The redirect URL belongs to a different sign-in",
        ));
    }
    let Some(code) = search_param(&url, "code").filter(|code| !code.is_empty()) else {
        return Err(McpOAuthError::message(
            "The redirect URL does not contain an authorization code",
        ));
    };
    let iss = search_param(&url, "iss").filter(|iss| !iss.is_empty());
    Ok(McpAuthorizationResponse {
        code,
        state: authorization.state.clone(),
        iss,
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::oneshot;

    use super::*;

    /// A prompt that waits for its signal and reports when it saw the abort.
    fn prompt_until_aborted() -> (PromptForRedirectUrlFn, oneshot::Receiver<()>) {
        let (ended, on_end) = oneshot::channel::<()>();
        let ended = Arc::new(parking_lot::Mutex::new(Some(ended)));
        let prompt: PromptForRedirectUrlFn = Arc::new(move |signal: AbortSignal| {
            let ended = ended.clone();
            Box::pin(async move {
                signal.wait().await;
                if let Some(ended) = ended.lock().take() {
                    let _ = ended.send(());
                }
                Ok(None)
            })
        });
        (prompt, on_end)
    }

    fn authorization(callback: &OAuthCallbackServer, state: &str) -> McpSignInRedirect {
        McpSignInRedirect {
            authorization_url: "https://auth.example/authorize".to_string(),
            redirect_url: callback.redirect_url.clone(),
            state: state.to_string(),
            scope: None,
        }
    }

    #[tokio::test]
    async fn dropping_the_wait_aborts_the_prompt() {
        let callback = OAuthCallbackServer::listen(OAuthCallbackServerOptions::default())
            .await
            .unwrap();

        // Dropped before its first poll: the prompt already runs, since it starts at once.
        let (prompt, ended) = prompt_until_aborted();
        let waiting = wait_for_loopback_sign_in(WaitForLoopbackSignInOptions {
            callback: &callback,
            authorization: authorization(&callback, "state-1"),
            prompt_for_redirect_url: Some(prompt),
            signal: None,
        });
        drop(waiting);
        tokio::time::timeout(Duration::from_secs(5), ended)
            .await
            .expect("the prompt sees its signal aborted")
            .unwrap();

        // Dropped while it waits, as a timeout does.
        let (prompt, ended) = prompt_until_aborted();
        let waiting = wait_for_loopback_sign_in(WaitForLoopbackSignInOptions {
            callback: &callback,
            authorization: authorization(&callback, "state-2"),
            prompt_for_redirect_url: Some(prompt),
            signal: None,
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(20), waiting)
                .await
                .is_err()
        );
        tokio::time::timeout(Duration::from_secs(5), ended)
            .await
            .expect("the prompt sees its signal aborted")
            .unwrap();
        callback.close().await;
    }
}
