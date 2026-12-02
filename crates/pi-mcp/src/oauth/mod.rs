//! Port of packages/mcp/src/oauth/index.ts at upstream 0b251093e.

pub mod auth_provider;
pub mod callback;
pub mod client_settings;
pub mod discovery;
pub mod errors;
pub mod flow;
pub mod loopback;
pub mod provider;
pub mod sign_in;
pub mod types;

pub use auth_provider::{McpAuthProvider, create_mcp_auth_provider};
pub use callback::{
    OAuthCallback, OAuthCallbackPage, OAuthCallbackServer, OAuthCallbackServerOptions,
};
pub use client_settings::{
    McpClientMetadataDocuments, McpOAuthClientOptions, McpOAuthServerStore, McpOAuthSettings,
};
pub use discovery::{
    build_authorization_server_discovery_urls, discover_authorization_server_metadata,
    discover_oauth_server_info, discover_protected_resource_metadata, parse_www_authenticate,
    resource_url_from_server_url, select_resource,
};
pub use errors::{
    McpOAuthAuthorizationRequiredError, McpRefreshLockBusyError, OAuthError,
    OAuthInsecureEndpointError, OAuthIssuerMismatchError, OAuthRegistrationError,
};
pub use flow::{
    AddClientAuthentication, OAuthClientMetadataDocument, OAuthClientProvider, OAuthFlowOptions,
    OAuthFlowResult, TokenRequestOptions, adapt_oauth_provider, authorize_mcp,
    exchange_authorization_code, refresh_authorization, register_client, start_authorization,
    step_up_scope,
};
pub use loopback::{
    ListenForLoopbackSignInOptions, McpLoopbackCallback, PromptForRedirectUrlFn,
    WaitForLoopbackSignInOptions, listen_for_loopback_sign_in, response_from_redirect_url,
    wait_for_loopback_sign_in,
};
pub use provider::{
    McpOAuthProvider, McpOAuthProviderOptions, McpOAuthState, McpOAuthStateStore,
    MemoryOAuthStateStore,
};
pub use sign_in::{
    McpAuthorizationResponse, McpSignInCancelledError, McpSignInOptions, McpSignInRedirect,
    McpSignInStart, complete_mcp_sign_in, start_mcp_sign_in,
};
pub use types::{
    AuthorizationServerMetadata, OAuthChallenge, OAuthClientInformation,
    OAuthClientInformationFull, OAuthClientInformationMixed, OAuthClientMetadata,
    OAuthDiscoveryState, OAuthProtectedResourceMetadata, OAuthServerInfo, OAuthTokens,
};
