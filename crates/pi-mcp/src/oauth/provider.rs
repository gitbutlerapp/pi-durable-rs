//! Port of packages/mcp/src/oauth/provider.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `McpOAuthStateStore` is an async trait whose methods may fail, as upstream's may throw or reject.
//! - `clientMetadata` is an `OAuthClientMetadata` whose `redirect_uris` may be `None`, the omitted field.
//! - `onRedirect` returns a future that `redirect_to_authorization` awaits, as upstream awaits its promise.
//! - `McpOAuthState` carries a `KeyOrder` (types.rs): each update writes its keys in the order upstream's spreads
//!   give, a key it adds after the others and a key it keeps in its place.
//! - The `writes` promise chain is a mutex held for each update's load and save; `load()` waits for it.
//! - `structuredClone` is `Clone`.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use url::Url;

use crate::oauth::discovery::parse_url;
use crate::oauth::errors::McpOAuthError;
use crate::oauth::flow::{
    InvalidateCredentialsKind, OAuthClientMetadataDocument, OAuthClientProvider,
};
use crate::oauth::types::{
    AuthorizationServerMetadata, KeyOrder, OAuthClientInformation, OAuthClientInformationMixed,
    OAuthClientMetadata, OAuthDiscoveryState, OAuthTokens, keyed_serde,
};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self", rename_all = "camelCase")]
pub struct McpOAuthState {
    pub server_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_information: Option<OAuthClientInformationMixed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<OAuthTokens>,
    /// When the access token expires, in milliseconds since the epoch, from `expires_in` at the time it was saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_expire_at: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_verifier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovery: Option<OAuthDiscoveryState>,
    #[serde(skip)]
    pub key_order: KeyOrder,
}

keyed_serde!(McpOAuthState);

#[async_trait]
pub trait McpOAuthStateStore: Send + Sync {
    async fn load(&self) -> Result<Option<McpOAuthState>, McpOAuthError>;
    async fn save(&self, state: McpOAuthState) -> Result<(), McpOAuthError>;
}

/// `(metadata) => OAuthClientMetadataDocument | undefined`; see `OAuthClientProvider::client_metadata_document`.
pub type ClientMetadataDocumentFn = Arc<
    dyn Fn(
            Option<&AuthorizationServerMetadata>,
        ) -> Result<Option<OAuthClientMetadataDocument>, McpOAuthError>
        + Send
        + Sync,
>;

/// `onRedirect(url)`, whose result `redirect_to_authorization` awaits.
pub type OnRedirectFn =
    Arc<dyn Fn(Url) -> BoxFuture<'static, Result<(), McpOAuthError>> + Send + Sync>;

#[derive(Clone)]
pub struct McpOAuthProviderOptions {
    /// `string | URL`.
    pub server_url: String,
    /// `string | URL`.
    pub redirect_url: String,
    pub client_metadata: OAuthClientMetadata,
    /// See `OAuthClientProvider::client_metadata_document`.
    pub client_metadata_document: Option<ClientMetadataDocumentFn>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub store: Option<Arc<dyn McpOAuthStateStore>>,
    pub on_redirect: OnRedirectFn,
}

#[derive(Debug, Default)]
pub struct MemoryOAuthStateStore {
    value: Mutex<Option<McpOAuthState>>,
}

impl MemoryOAuthStateStore {
    pub fn new() -> MemoryOAuthStateStore {
        MemoryOAuthStateStore::default()
    }
}

#[async_trait]
impl McpOAuthStateStore for MemoryOAuthStateStore {
    async fn load(&self) -> Result<Option<McpOAuthState>, McpOAuthError> {
        Ok(self.value.lock().clone())
    }

    async fn save(&self, state: McpOAuthState) -> Result<(), McpOAuthError> {
        *self.value.lock() = Some(state);
        Ok(())
    }
}

/// `Date.now()`.
pub(crate) fn date_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as f64)
        .unwrap_or(0.0)
}

/// Default stateful provider for one exact MCP server URL. Applications inject durable storage if needed.
pub struct McpOAuthProvider {
    pub redirect_url: String,
    pub client_metadata: OAuthClientMetadata,
    pub client_metadata_document: Option<ClientMetadataDocumentFn>,
    server_url: String,
    configured_client: Option<OAuthClientInformationMixed>,
    store: Arc<dyn McpOAuthStateStore>,
    on_redirect: OnRedirectFn,
    writes: tokio::sync::Mutex<()>,
}

impl McpOAuthProvider {
    pub fn new(options: McpOAuthProviderOptions) -> Result<McpOAuthProvider, McpOAuthError> {
        let server_url = parse_url(&options.server_url)?.to_string();
        let redirect_url = options.redirect_url;
        let metadata = options.client_metadata;
        // `{ ...options.clientMetadata, redirect_uris, grant_types, response_types, token_endpoint_auth_method }`.
        let key_order = KeyOrder::new(
            KeyOrder::of(&metadata)
                .keys()
                .chain([
                    "redirect_uris",
                    "grant_types",
                    "response_types",
                    "token_endpoint_auth_method",
                ])
                .collect::<Vec<_>>(),
        );
        let client_metadata = OAuthClientMetadata {
            redirect_uris: Some(
                metadata
                    .redirect_uris
                    .clone()
                    .unwrap_or_else(|| vec![redirect_url.clone()]),
            ),
            grant_types: Some(metadata.grant_types.clone().unwrap_or_else(|| {
                vec![
                    "authorization_code".to_string(),
                    "refresh_token".to_string(),
                ]
            })),
            response_types: Some(
                metadata
                    .response_types
                    .clone()
                    .unwrap_or_else(|| vec!["code".to_string()]),
            ),
            token_endpoint_auth_method: Some(
                metadata
                    .token_endpoint_auth_method
                    .clone()
                    .unwrap_or_else(|| {
                        if options
                            .client_secret
                            .as_deref()
                            .is_some_and(|secret| !secret.is_empty())
                        {
                            "client_secret_post".to_string()
                        } else {
                            "none".to_string()
                        }
                    }),
            ),
            key_order,
            ..metadata
        };
        let configured_client = options
            .client_id
            .filter(|client_id| !client_id.is_empty())
            .map(|client_id| {
                OAuthClientInformationMixed::Information(OAuthClientInformation {
                    client_id,
                    client_secret: options.client_secret.filter(|secret| !secret.is_empty()),
                    ..OAuthClientInformation::default()
                })
            });
        Ok(McpOAuthProvider {
            redirect_url,
            client_metadata,
            client_metadata_document: options.client_metadata_document,
            server_url,
            configured_client,
            store: options
                .store
                .unwrap_or_else(|| Arc::new(MemoryOAuthStateStore::new())),
            on_redirect: options.on_redirect,
            writes: tokio::sync::Mutex::new(()),
        })
    }

    /// `state()`: the pending authorization's `state`, or a new one.
    pub async fn oauth_state(&self) -> Result<String, McpOAuthError> {
        if let Some(existing) = self
            .load()
            .await?
            .oauth_state
            .filter(|state| !state.is_empty())
        {
            return Ok(existing);
        }
        let mut bytes = [0u8; 32];
        rand::fill(&mut bytes);
        let state: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        let saved = state.clone();
        self.update(move |value| McpOAuthState {
            oauth_state: Some(saved),
            ..value
        })
        .await?;
        Ok(state)
    }

    async fn load(&self) -> Result<McpOAuthState, McpOAuthError> {
        drop(self.writes.lock().await);
        Ok(self.own(self.store.load().await?))
    }

    async fn update(
        &self,
        update: impl FnOnce(McpOAuthState) -> McpOAuthState + Send,
    ) -> Result<(), McpOAuthError> {
        let _writing = self.writes.lock().await;
        let state = self.own(self.store.load().await?);
        let mut next = update(state);
        // The keys as upstream's spread and deletes leave them: a key the update added goes last.
        next.key_order = KeyOrder::of(&next);
        self.store.save(next).await
    }

    /// Stored state for another server URL is ignored so credentials never leak across servers.
    fn own(&self, state: Option<McpOAuthState>) -> McpOAuthState {
        match state {
            Some(state) if state.server_url == self.server_url => state,
            _ => McpOAuthState {
                server_url: self.server_url.clone(),
                ..McpOAuthState::default()
            },
        }
    }
}

#[async_trait]
impl OAuthClientProvider for McpOAuthProvider {
    fn redirect_url(&self) -> String {
        self.redirect_url.clone()
    }

    fn client_metadata(&self) -> OAuthClientMetadata {
        self.client_metadata.clone()
    }

    fn client_metadata_document(
        &self,
        metadata: Option<&AuthorizationServerMetadata>,
    ) -> Result<Option<OAuthClientMetadataDocument>, McpOAuthError> {
        match &self.client_metadata_document {
            Some(document) => document(metadata),
            None => Ok(None),
        }
    }

    async fn state(&self) -> Result<Option<String>, McpOAuthError> {
        self.oauth_state().await.map(Some)
    }

    async fn client_information(
        &self,
    ) -> Result<Option<OAuthClientInformationMixed>, McpOAuthError> {
        if let Some(configured) = &self.configured_client {
            return Ok(Some(configured.clone()));
        }
        Ok(self.load().await?.client_information)
    }

    fn saves_client_information(&self) -> bool {
        true
    }

    async fn save_client_information(
        &self,
        information: OAuthClientInformationMixed,
    ) -> Result<(), McpOAuthError> {
        if self.configured_client.is_some() {
            return Ok(());
        }
        self.update(move |value| McpOAuthState {
            client_information: Some(information),
            ..value
        })
        .await
    }

    async fn tokens(&self) -> Result<Option<OAuthTokens>, McpOAuthError> {
        Ok(self.load().await?.tokens)
    }

    async fn save_tokens(&self, tokens: OAuthTokens) -> Result<(), McpOAuthError> {
        let expires_at = tokens
            .expires_in
            .map(|expires_in| date_now() + expires_in * 1000.0);
        self.update(move |value| McpOAuthState {
            tokens: Some(tokens),
            tokens_expire_at: expires_at,
            ..value
        })
        .await
    }

    async fn redirect_to_authorization(&self, url: Url) -> Result<(), McpOAuthError> {
        (self.on_redirect)(url).await
    }

    async fn save_code_verifier(&self, verifier: String) -> Result<(), McpOAuthError> {
        self.update(move |value| McpOAuthState {
            code_verifier: Some(verifier),
            ..value
        })
        .await
    }

    async fn code_verifier(&self) -> Result<String, McpOAuthError> {
        match self.load().await?.code_verifier {
            Some(verifier) if !verifier.is_empty() => Ok(verifier),
            _ => Err(McpOAuthError::message(
                "No OAuth PKCE code verifier is stored",
            )),
        }
    }

    async fn invalidate_credentials(
        &self,
        kind: InvalidateCredentialsKind,
    ) -> Result<(), McpOAuthError> {
        use InvalidateCredentialsKind::{All, Client, Discovery, Tokens, Verifier};
        self.update(move |mut next| {
            if matches!(kind, All | Client) {
                next.client_information = None;
            }
            if matches!(kind, All | Tokens) {
                next.tokens = None;
                next.tokens_expire_at = None;
            }
            if matches!(kind, All | Verifier) {
                next.code_verifier = None;
            }
            if matches!(kind, All | Discovery) {
                next.discovery = None;
            }
            if kind == All {
                next.oauth_state = None;
            }
            next
        })
        .await
    }

    async fn save_discovery_state(
        &self,
        discovery: OAuthDiscoveryState,
    ) -> Result<(), McpOAuthError> {
        self.update(move |value| McpOAuthState {
            discovery: Some(discovery),
            ..value
        })
        .await
    }

    async fn discovery_state(&self) -> Result<Option<OAuthDiscoveryState>, McpOAuthError> {
        Ok(self.load().await?.discovery)
    }
}
