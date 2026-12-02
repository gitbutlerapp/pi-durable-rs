//! Port of packages/mcp/src/oauth/client-settings.ts at upstream 0b251093e.
//!
//! The OAuth client that sign-in and refreshes use for one MCP server: its settings, how it identifies
//! itself (a pre-registered client, a Client ID Metadata Document, or dynamic client registration), and
//! the `McpOAuthProvider` built from them.
//!
//! Deviations:
//! - `withRefreshLock<T>(fn)` is `with_refresh_lock_dyn`, which runs a boxed future whose output is boxed as
//!   `Any`, since a generic method would make the trait unusable as `dyn McpOAuthServerStore`.
//!   `<dyn McpOAuthServerStore>::with_refresh_lock` is the typed call.
//! - `timedFetch` bounds the fetch until its response headers with `tokio::time::timeout`, failing with a
//!   `TimeoutError` `DOMException` as `AbortSignal.timeout` does; reading the body is not bounded.

use std::any::Any;
use std::error::Error;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::future::BoxFuture;
use sha2::{Digest, Sha256};
use url::Url;

use crate::auth_provider::McpFetch;
use crate::oauth::discovery::parse_url;
use crate::oauth::errors::McpOAuthError;
use crate::oauth::flow::OAuthClientMetadataDocument;
use crate::oauth::provider::{
    ClientMetadataDocumentFn, McpOAuthProvider, McpOAuthProviderOptions, McpOAuthStateStore,
    OnRedirectFn,
};
use crate::oauth::types::{
    AuthorizationServerMetadata, OAuthClientInformationMixed, OAuthClientMetadata,
};
use crate::transports::streamable_http::default_fetch;

/// `"auto" | "dcr" | "cimd"`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientRegistration {
    #[default]
    Auto,
    Dcr,
    Cimd,
}

/// Client settings of one MCP server, usually from the application's configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct McpOAuthSettings {
    /// Pre-registered client id. Without it, sign-in uses a Client ID Metadata Document or registers a client.
    pub client_id: Option<String>,
    /// Already resolved.
    pub client_secret: Option<String>,
    /// Port of the loopback callback server, for clients registered with a fixed redirect URI. Without
    /// `callback_url`, the redirect URI is `http://127.0.0.1:<port>/callback`. Only `listen_for_loopback_sign_in`
    /// and the redirect URI of refreshes use it; `start_mcp_sign_in` and `complete_mcp_sign_in` take theirs from
    /// the caller.
    pub callback_port: Option<u16>,
    /// Loopback redirect URI registered for `client_id`, for example `http://localhost:8080/oauth/callback`.
    /// Without a port, the callback server listens on `callback_port` or a free port, which is added to the
    /// URI (RFC 8252). Default: `http://127.0.0.1/callback`. Like `callback_port`, only
    /// `listen_for_loopback_sign_in` and refreshes use it.
    pub callback_url: Option<String>,
    /// Scopes to request, separated by spaces. Default: the scopes the server advertises.
    pub scope: Option<String>,
    /// `client_name` for dynamic client registration. Default: the application's `client_name`.
    pub client_name: Option<String>,
    /// How to identify without `client_id`. `Auto` (default): a Client ID Metadata Document when the
    /// authorization server supports them for public clients and the documents list the redirect URI,
    /// otherwise dynamic client registration; with `client_name`, always dynamic client registration.
    /// `Cimd`: always the document, and sign-in fails without support. `Dcr`: always dynamic client
    /// registration.
    pub client_registration: Option<ClientRegistration>,
    /// Authorization server metadata document to use instead of discovery through the server, for servers
    /// that advertise a wrong authorization server or none. It is trusted as configured.
    pub auth_server_metadata_url: Option<Url>,
}

/// The Client ID Metadata Documents an application publishes: `<base_url>/client.json`, and for each MCP
/// server `<base_url>/<callback ID>/client.json`, whose redirect URIs carry the path `<path>/<callback ID>`.
#[derive(Clone)]
pub struct McpClientMetadataDocuments {
    /// For example `https://pi.dev/oauth`.
    pub base_url: String,
    /// Whether the documents list `redirect_url`. Loopback redirect URIs match on any port (RFC 8252).
    pub lists_redirect_url: Arc<dyn Fn(&str) -> bool + Send + Sync>,
}

impl McpClientMetadataDocuments {
    pub fn lists_redirect_url(&self, redirect_url: &str) -> bool {
        (self.lists_redirect_url)(redirect_url)
    }
}

/// What `with_refresh_lock_dyn` runs.
pub type RefreshLockTask = BoxFuture<'static, Result<Box<dyn Any + Send>, McpOAuthError>>;

/// State store of one MCP server, with a lock that keeps other processes from refreshing at the same time.
#[async_trait]
pub trait McpOAuthServerStore: McpOAuthStateStore {
    /// Run `task` while no other process refreshes the server's tokens. Not reentrant: `start_mcp_sign_in` and
    /// `create_mcp_auth_provider` take it themselves, so never call them from `task`. Fail with
    /// `McpRefreshLockBusyError` when another process holds the lock for the whole wait: `start_mcp_sign_in`
    /// then goes to the browser step. Any other error fails the sign-in or refresh.
    async fn with_refresh_lock_dyn(
        &self,
        task: RefreshLockTask,
    ) -> Result<Box<dyn Any + Send>, McpOAuthError>;
}

impl dyn McpOAuthServerStore {
    /// `withRefreshLock(fn)`.
    pub async fn with_refresh_lock<T: Send + 'static>(
        &self,
        task: impl Future<Output = Result<T, McpOAuthError>> + Send + 'static,
    ) -> Result<T, McpOAuthError> {
        let output = self
            .with_refresh_lock_dyn(Box::pin(async move {
                task.await
                    .map(|value| Box::new(value) as Box<dyn Any + Send>)
            }))
            .await?;
        output.downcast::<T>().map(|value| *value).map_err(|_| {
            McpOAuthError::message("withRefreshLock returned another value than its function")
        })
    }
}

/// The OAuth client of one MCP server: where its state lives, its settings, and the application's identity.
#[derive(Clone)]
pub struct McpOAuthClientOptions {
    pub server_url: String,
    pub store: Arc<dyn McpOAuthServerStore>,
    pub settings: McpOAuthSettings,
    /// `client_name` for dynamic client registration unless `settings.client_name` names another: the application.
    pub client_name: String,
    /// `None`: dynamic client registration only.
    pub client_metadata_documents: Option<McpClientMetadataDocuments>,
}

/// An `McpOAuthProvider` for the client, redirecting to `redirect_url` or the document's variant of it.
pub fn create_oauth_client_provider(
    options: &McpOAuthClientOptions,
    redirect_url: &str,
    on_redirect: Option<OnRedirectFn>,
) -> Result<McpOAuthProvider, McpOAuthError> {
    let McpOAuthClientOptions {
        server_url,
        settings,
        client_metadata_documents: documents,
        ..
    } = options;
    let client_metadata_document: Option<ClientMetadataDocumentFn> =
        if offers_client_metadata_document(settings, documents.as_ref(), redirect_url) {
            let documents = documents.clone();
            let server_url = server_url.clone();
            let redirect_url = redirect_url.to_string();
            let registration = settings.client_registration;
            Some(Arc::new(
                move |metadata: Option<&AuthorizationServerMetadata>| {
                    let Some(documents) = documents
                        .as_ref()
                        .filter(|documents| documents.lists_redirect_url(&redirect_url))
                    else {
                        return Err(McpOAuthError::message(format!(
                            "oauth.clientRegistration \"cimd\" needs Client ID Metadata Documents that list the redirect URI {redirect_url}"
                        )));
                    };
                    let document = client_metadata_document(
                        &server_url,
                        &redirect_url,
                        metadata,
                        &documents.base_url,
                    )?;
                    if document.is_none() && registration == Some(ClientRegistration::Cimd) {
                        return Err(McpOAuthError::message(
                            "The authorization server does not support Client ID Metadata Documents for public clients; remove oauth.clientRegistration \"cimd\"",
                        ));
                    }
                    Ok(document)
                },
            ))
        } else {
            None
        };
    McpOAuthProvider::new(McpOAuthProviderOptions {
        server_url: server_url.clone(),
        redirect_url: redirect_url.to_string(),
        client_metadata: OAuthClientMetadata {
            client_name: Some(
                settings
                    .client_name
                    .clone()
                    .unwrap_or_else(|| options.client_name.clone()),
            ),
            ..OAuthClientMetadata::default()
        },
        client_metadata_document,
        client_id: settings.client_id.clone(),
        client_secret: settings.client_secret.clone(),
        store: Some(options.store.clone()),
        on_redirect: on_redirect.unwrap_or_else(|| Arc::new(|_| Box::pin(async { Ok(()) }))),
    })
}

/// Whether the client may identify with a Client ID Metadata Document instead of registering. `Auto`
/// registers when the user asked for a client name or the documents do not list the redirect URI.
pub fn offers_client_metadata_document(
    settings: &McpOAuthSettings,
    documents: Option<&McpClientMetadataDocuments>,
    redirect_url: &str,
) -> bool {
    let registration = settings.client_registration.unwrap_or_default();
    if registration != ClientRegistration::Auto {
        return registration == ClientRegistration::Cimd;
    }
    settings.client_id.as_deref().is_none_or(str::is_empty)
        && settings.client_name.as_deref().is_none_or(str::is_empty)
        && documents.is_some_and(|documents| documents.lists_redirect_url(redirect_url))
}

/// The Client ID Metadata Document to use, chosen like Codex chooses its own, or `None` when the
/// authorization server does not support documents for public clients. Without the `iss` parameter in
/// authorization responses (RFC 9207), the redirect URI and the document are specific to the MCP server,
/// so a response cannot be mixed up with one from another authorization server (RFC 9700 section 4.4.2.2).
fn client_metadata_document(
    server_url: &str,
    redirect_url: &str,
    metadata: Option<&AuthorizationServerMetadata>,
    base_url: &str,
) -> Result<Option<OAuthClientMetadataDocument>, McpOAuthError> {
    let Some(metadata) = metadata.filter(|metadata| {
        metadata.client_id_metadata_document_supported == Some(true)
            && metadata
                .token_endpoint_auth_methods_supported
                .as_ref()
                .is_some_and(|methods| methods.iter().any(|method| method == "none"))
    }) else {
        return Ok(None);
    };
    if metadata.authorization_response_iss_parameter_supported == Some(true) {
        return Ok(Some(OAuthClientMetadataDocument {
            url: format!("{base_url}/client.json"),
            redirect_url: redirect_url.to_string(),
        }));
    }
    let mut redirect = parse_url(redirect_url)?;
    let path = server_specific_path(redirect.path(), server_url)?;
    redirect.set_path(&path);
    Ok(Some(OAuthClientMetadataDocument {
        url: format!("{base_url}/{}/client.json", callback_id(server_url)?),
        redirect_url: redirect.to_string(),
    }))
}

/// The path of the redirect URI of a server-specific Client ID Metadata Document: `<path>/<callback ID>`.
pub fn server_specific_path(path: &str, server_url: &str) -> Result<String, McpOAuthError> {
    Ok(format!(
        "{}/{}",
        path.strip_suffix('/').unwrap_or(path),
        callback_id(server_url)?
    ))
}

/// 12 characters identifying an MCP server URL in callback paths, computed like Codex does.
fn callback_id(server_url: &str) -> Result<String, McpOAuthError> {
    let mut url = parse_url(server_url)?;
    url.set_fragment(None);
    let digest = Sha256::digest(url.as_str().as_bytes());
    Ok(URL_SAFE_NO_PAD.encode(&digest[..9]))
}

/// Redirect URIs a stored client was registered with.
pub fn registered_redirect_urls(client: Option<&OAuthClientInformationMixed>) -> Vec<String> {
    client
        .and_then(OAuthClientInformationMixed::metadata)
        .and_then(|metadata| metadata.redirect_uris.clone())
        .unwrap_or_default()
}

/// Bounds each request to the authorization server, so an unresponsive one cannot hold the refresh lock,
/// delay shutdown, or keep a sign-in waiting for long.
const OAUTH_REQUEST_TIMEOUT_MS: u64 = 15_000;

/// `fetch` with `OAUTH_REQUEST_TIMEOUT_MS` per request, on top of the request's own signal.
pub fn timed_fetch(fetch: Option<McpFetch>) -> McpFetch {
    let fetch = fetch.unwrap_or_else(default_fetch);
    Arc::new(move |request| {
        let fetch = fetch.clone();
        Box::pin(async move {
            match tokio::time::timeout(
                Duration::from_millis(OAUTH_REQUEST_TIMEOUT_MS),
                fetch(request),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(Box::new(pi_js::DomException::new(
                    "The operation was aborted due to timeout",
                    "TimeoutError",
                )) as Box<dyn Error + Send + Sync>),
            }
        })
    })
}

const CALLBACK_HOST: &str = "127.0.0.1";

/// Redirect URI when the settings name none and no client is stored: `http://<CALLBACK_HOST><CALLBACK_PATH>`,
/// spelled out since Rust constants cannot be formatted.
pub const DEFAULT_REDIRECT_URL: &str = "http://127.0.0.1/callback";

/// Where the loopback callback server listens and the redirect URI it serves, from `callback_url` and `callback_port`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoopbackSettings {
    /// The redirect URI, without the port unless one is configured.
    pub url: String,
    /// Address to listen on.
    pub host: String,
    /// Host name in the redirect URI.
    pub redirect_host: String,
    pub port: Option<u16>,
    pub path: String,
    /// The exact redirect URI, when the port is fixed.
    pub fixed_redirect_url: Option<String>,
}

/// The loopback callback settings of `settings`.
pub fn loopback_settings(settings: &McpOAuthSettings) -> Result<LoopbackSettings, McpOAuthError> {
    let configured = settings
        .callback_url
        .clone()
        .unwrap_or_else(|| DEFAULT_REDIRECT_URL.to_string());
    let mut url = parse_url(&configured)?;
    let hostname = url.host_str().unwrap_or("");
    let address = hostname.strip_prefix('[').unwrap_or(hostname);
    let address = address.strip_suffix(']').unwrap_or(address).to_string();
    let port = url.port().or(settings.callback_port);
    let mut fixed_redirect_url = None;
    // A configured URI with a port is sent exactly as written, since servers compare it as a string.
    if url.port().is_some() {
        fixed_redirect_url = settings.callback_url.clone();
    } else if let Some(port) = port {
        let _ = url.set_port(Some(port));
        fixed_redirect_url = Some(url.to_string());
    }
    Ok(LoopbackSettings {
        url: configured,
        // `localhost` is served on 127.0.0.1; browsers fall back to it when ::1 refuses.
        host: if address == "localhost" {
            CALLBACK_HOST.to_string()
        } else {
            address.clone()
        },
        redirect_host: address,
        port,
        path: url.path().to_string(),
        fixed_redirect_url,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_settings_fix_the_port() {
        let settings = loopback_settings(&McpOAuthSettings {
            callback_url: Some("http://localhost/oauth/callback".to_string()),
            callback_port: Some(8080),
            ..McpOAuthSettings::default()
        })
        .unwrap();
        assert_eq!(settings.host, CALLBACK_HOST);
        assert_eq!(settings.redirect_host, "localhost");
        assert_eq!(settings.path, "/oauth/callback");
        assert_eq!(
            settings.fixed_redirect_url.as_deref(),
            Some("http://localhost:8080/oauth/callback")
        );
        assert_eq!(callback_id("https://a.example/mcp").unwrap().len(), 12);
    }
}
