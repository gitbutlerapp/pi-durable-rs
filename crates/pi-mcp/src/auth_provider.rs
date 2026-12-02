//! Port of packages/mcp/src/auth-provider.ts at upstream 0b251093e.
//!
//! early: needed by mcp-streamable-http. Task mcp-client owns this file.
//!
//! Deviations:
//! - `McpFetch` has the shape of pi-ai's `FetchFunction`: it sends a `reqwest::Request` and resolves to its
//!   `reqwest::Response`. The request carries no signal; callers race the fetch against their signal and drop the
//!   response to cancel its body.
//! - `AuthProvider` is a struct of callbacks, as upstream's object literal with an optional `onUnauthorized`.
//! - `UnauthorizedContext` owns the response: the provider may read it, and dropping it discards it, which the
//!   transport does after `onUnauthorized` upstream.

use std::error::Error;
use std::sync::Arc;

use futures::future::BoxFuture;
use url::Url;

use crate::transports::transport::McpTransportError;

/// `(input, init) => Promise<Response>`: sends a request and resolves to its response.
pub type McpFetch = Arc<
    dyn Fn(
            reqwest::Request,
        ) -> BoxFuture<'static, Result<reqwest::Response, Box<dyn Error + Send + Sync>>>
        + Send
        + Sync,
>;

pub struct UnauthorizedContext {
    /// The 401 response, or a 403 response whose challenge reports `insufficient_scope`.
    pub response: reqwest::Response,
    pub server_url: Url,
    pub fetch: McpFetch,
    /// Access token the rejected request carried, if any. A different current token means another request already refreshed it.
    pub token: Option<String>,
}

/// `token()`.
pub type AuthTokenFn =
    Arc<dyn Fn() -> BoxFuture<'static, Result<Option<String>, McpTransportError>> + Send + Sync>;

/// `onUnauthorized(context)`.
pub type OnUnauthorizedFn = Arc<
    dyn Fn(UnauthorizedContext) -> BoxFuture<'static, Result<(), McpTransportError>> + Send + Sync,
>;

/// Supplies bearer tokens to an MCP HTTP transport and may refresh them after a 401 response.
#[derive(Clone)]
pub struct AuthProvider {
    /// Token for the next request. May refresh it over the network first, so the transport calls it only
    /// before requests whose answer it waits for. Closing a session reuses the token of the last request.
    pub token: AuthTokenFn,
    pub on_unauthorized: Option<OnUnauthorizedFn>,
}

impl std::fmt::Debug for AuthProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthProvider")
            .field("on_unauthorized", &self.on_unauthorized.is_some())
            .finish_non_exhaustive()
    }
}
