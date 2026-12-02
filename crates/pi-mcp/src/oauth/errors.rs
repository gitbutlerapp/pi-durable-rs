//! Port of packages/mcp/src/oauth/errors.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Each error class is a struct with `name()` returning upstream's `error.name`.
//! - `McpOAuthError` is not in errors.ts. It is every error the OAuth code fails with, one variant per class,
//!   plus `Message` for `new Error(message)`, `Fetch` for the `TypeError` fetch fails with, `Abort` for an
//!   aborted request, `Syntax` for `JSON.parse` and `Other` for errors of other code, such as an application's
//!   store. `instanceof OAuthError` is a match on its variant.
//! - Through an `AuthProvider`, an `McpOAuthError` reaches the transport as `McpTransportError::Other` (or
//!   `Abort` and `Fetch` as themselves); `McpOAuthError::from_transport` reads it back.

use std::error::Error;
use std::sync::Arc;

use crate::oauth::sign_in::McpSignInCancelledError;
use crate::protocol::jsonrpc::McpAbortError;
use crate::transports::streamable_http::McpFetchError;
use crate::transports::transport::McpTransportError;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct OAuthError {
    pub code: String,
    pub message: String,
    pub error_uri: Option<String>,
}

impl OAuthError {
    pub fn new(
        code: impl Into<String>,
        message: impl Into<String>,
        error_uri: Option<String>,
    ) -> OAuthError {
        let code = code.into();
        let message = message.into();
        OAuthError {
            message: if message.is_empty() {
                code.clone()
            } else {
                message
            },
            code,
            error_uri,
        }
    }

    pub fn name(&self) -> &'static str {
        "OAuthError"
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("OAuth issuer mismatch: expected {}, received {}", format_issuer(.expected), format_issuer(.received))]
pub struct OAuthIssuerMismatchError {
    /// `None` when no authorization server metadata was discovered.
    pub expected: Option<String>,
    /// `None` when an authorization response lacks the `iss` parameter its server promised (RFC 9207).
    pub received: Option<String>,
}

fn format_issuer(issuer: &Option<String>) -> String {
    match issuer {
        None => "none".to_string(),
        Some(issuer) => pi_js::stringify(&serde_json::Value::String(issuer.clone())),
    }
}

impl OAuthIssuerMismatchError {
    pub fn new(expected: Option<String>, received: Option<String>) -> OAuthIssuerMismatchError {
        OAuthIssuerMismatchError { expected, received }
    }

    pub fn name(&self) -> &'static str {
        "OAuthIssuerMismatchError"
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Refusing to send OAuth credentials to non-HTTPS endpoint {endpoint}")]
pub struct OAuthInsecureEndpointError {
    pub endpoint: String,
}

impl OAuthInsecureEndpointError {
    pub fn new(endpoint: impl Into<String>) -> OAuthInsecureEndpointError {
        OAuthInsecureEndpointError {
            endpoint: endpoint.into(),
        }
    }

    pub fn name(&self) -> &'static str {
        "OAuthInsecureEndpointError"
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("OAuth dynamic client registration failed with status {status}: {body}")]
pub struct OAuthRegistrationError {
    pub status: u16,
    pub body: String,
}

impl OAuthRegistrationError {
    pub fn new(status: u16, body: impl Into<String>) -> OAuthRegistrationError {
        OAuthRegistrationError {
            status,
            body: body.into(),
        }
    }

    pub fn name(&self) -> &'static str {
        "OAuthRegistrationError"
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, thiserror::Error)]
#[error("MCP OAuth authorization requires user interaction")]
pub struct McpOAuthAuthorizationRequiredError;

impl McpOAuthAuthorizationRequiredError {
    pub fn name(&self) -> &'static str {
        "McpOAuthAuthorizationRequiredError"
    }
}

/// Returned by `McpOAuthServerStore::with_refresh_lock()` when another process holds the refresh lock for the
/// whole wait. `start_mcp_sign_in()` then skips the refresh and goes to the browser step.
#[derive(Clone, Debug, Default, PartialEq, Eq, thiserror::Error)]
#[error("Another process is refreshing the MCP server's tokens")]
pub struct McpRefreshLockBusyError;

impl McpRefreshLockBusyError {
    pub fn name(&self) -> &'static str {
        "McpRefreshLockBusyError"
    }
}

/// Every error the OAuth code fails with.
#[derive(Clone, Debug, thiserror::Error)]
pub enum McpOAuthError {
    #[error(transparent)]
    OAuth(#[from] OAuthError),
    #[error(transparent)]
    IssuerMismatch(#[from] OAuthIssuerMismatchError),
    #[error(transparent)]
    InsecureEndpoint(#[from] OAuthInsecureEndpointError),
    #[error(transparent)]
    Registration(#[from] OAuthRegistrationError),
    #[error(transparent)]
    AuthorizationRequired(#[from] McpOAuthAuthorizationRequiredError),
    #[error(transparent)]
    RefreshLockBusy(#[from] McpRefreshLockBusyError),
    #[error(transparent)]
    SignInCancelled(#[from] McpSignInCancelledError),
    /// A request aborted by its signal (`AbortError`).
    #[error(transparent)]
    Abort(#[from] McpAbortError),
    /// The `TypeError` fetch fails with.
    #[error(transparent)]
    Fetch(#[from] McpFetchError),
    /// `JSON.parse` rejected a response body.
    #[error("{}", .0.message)]
    Syntax(pi_js::JsonSyntaxError),
    /// `new Error(message)`.
    #[error("{0}")]
    Message(String),
    /// An error of other code, such as a state store or a fetch function.
    #[error(transparent)]
    Other(Arc<dyn Error + Send + Sync>),
}

impl McpOAuthError {
    /// `new Error(message)`.
    pub fn message(message: impl Into<String>) -> McpOAuthError {
        McpOAuthError::Message(message.into())
    }

    pub fn other(error: impl Error + Send + Sync + 'static) -> McpOAuthError {
        McpOAuthError::Other(Arc::new(error))
    }

    /// `error.name`.
    pub fn name(&self) -> String {
        match self {
            McpOAuthError::OAuth(error) => error.name().to_string(),
            McpOAuthError::IssuerMismatch(error) => error.name().to_string(),
            McpOAuthError::InsecureEndpoint(error) => error.name().to_string(),
            McpOAuthError::Registration(error) => error.name().to_string(),
            McpOAuthError::AuthorizationRequired(error) => error.name().to_string(),
            McpOAuthError::RefreshLockBusy(error) => error.name().to_string(),
            McpOAuthError::SignInCancelled(error) => error.name().to_string(),
            McpOAuthError::Abort(error) => error.name().to_string(),
            McpOAuthError::Fetch(error) => error.name().to_string(),
            McpOAuthError::Syntax(_) => "SyntaxError".to_string(),
            McpOAuthError::Message(_) => "Error".to_string(),
            McpOAuthError::Other(error) => match error.downcast_ref::<pi_js::DomException>() {
                Some(exception) => exception.name.clone(),
                None => "Error".to_string(),
            },
        }
    }

    /// The error a fetch function failed with: an `McpOAuthError` or `McpTransportError` it returned as is, a
    /// `DOMException` (a timeout) as `Other`, anything else as the `TypeError` fetch fails with.
    pub fn from_fetch(error: Box<dyn Error + Send + Sync>) -> McpOAuthError {
        let error = match error.downcast::<McpOAuthError>() {
            Ok(error) => return *error,
            Err(error) => error,
        };
        let error = match error.downcast::<McpTransportError>() {
            Ok(error) => return McpOAuthError::from_transport(*error),
            Err(error) => error,
        };
        let error = match error.downcast::<McpFetchError>() {
            Ok(error) => return McpOAuthError::Fetch(*error),
            Err(error) => error,
        };
        match error.downcast::<pi_js::DomException>() {
            Ok(exception) => McpOAuthError::Other(Arc::new(*exception)),
            Err(error) => {
                McpOAuthError::Fetch(McpFetchError::new("fetch failed", Some(Arc::from(error))))
            }
        }
    }

    /// The `McpOAuthError` an `McpTransportError` carries, or the transport error as `Other`.
    pub fn from_transport(error: McpTransportError) -> McpOAuthError {
        match error {
            McpTransportError::Abort(error) => McpOAuthError::Abort(error),
            McpTransportError::Fetch(error) => McpOAuthError::Fetch(error),
            McpTransportError::Message(message) => McpOAuthError::Message(message),
            McpTransportError::Other(error) => match error.downcast_ref::<McpOAuthError>() {
                Some(error) => error.clone(),
                None => McpOAuthError::Other(error),
            },
            error => McpOAuthError::Other(Arc::new(error)),
        }
    }

    /// The `McpOAuthError` a transport error carries, if any, for `instanceof` checks on an error an
    /// `AuthProvider` failed with.
    pub fn in_transport_error(error: &McpTransportError) -> Option<&McpOAuthError> {
        match error {
            McpTransportError::Other(error) => error.downcast_ref::<McpOAuthError>(),
            _ => None,
        }
    }
}

impl From<McpOAuthError> for McpTransportError {
    fn from(error: McpOAuthError) -> McpTransportError {
        match error {
            McpOAuthError::Abort(error) => McpTransportError::Abort(error),
            McpOAuthError::Fetch(error) => McpTransportError::Fetch(error),
            error => McpTransportError::Other(Arc::new(error)),
        }
    }
}
