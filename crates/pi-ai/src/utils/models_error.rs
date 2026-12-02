//! Port of packages/ai/src/utils/models-error.ts at upstream 0b251093e.

use std::error::Error;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::utils::diagnostics::format_thrown_value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelsErrorCode {
    ModelSource,
    ModelValidation,
    Provider,
    Stream,
    Auth,
    Oauth,
}

impl ModelsErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ModelSource => "model_source",
            Self::ModelValidation => "model_validation",
            Self::Provider => "provider",
            Self::Stream => "stream",
            Self::Auth => "auth",
            Self::Oauth => "oauth",
        }
    }
}

/// The underlying error of a `ModelsError`.
pub type ModelsErrorCause = Arc<dyn Error + Send + Sync>;

#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct ModelsError {
    pub code: ModelsErrorCode,
    pub message: String,
    #[source]
    pub cause: Option<ModelsErrorCause>,
}

impl ModelsError {
    pub fn new(
        code: ModelsErrorCode,
        message: impl Into<String>,
        cause: Option<ModelsErrorCause>,
    ) -> Self {
        let message = with_cause_detail(message.into(), cause.as_deref());
        Self {
            code,
            message,
            cause,
        }
    }
}

/// Callers surface `error.message` only, so keep the underlying reason in it.
fn with_cause_detail(
    message: String,
    cause: Option<&(dyn Error + Send + Sync + 'static)>,
) -> String {
    let Some(cause) = cause else { return message };
    let detail = format_thrown_value(cause);
    let detail = pi_js::trim(&detail);
    if detail.is_empty() || message.contains(detail) {
        return message;
    }
    format!("{message}: {detail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_cause_in_the_message() {
        let cause: ModelsErrorCause = Arc::new(std::io::Error::other(" socket closed "));
        let error = ModelsError::new(
            ModelsErrorCode::Provider,
            "Request failed",
            Some(cause.clone()),
        );
        assert_eq!(error.to_string(), "Request failed: socket closed");
        let error = ModelsError::new(
            ModelsErrorCode::Provider,
            "Request failed: socket closed",
            Some(cause),
        );
        assert_eq!(error.message, "Request failed: socket closed");
        assert_eq!(
            ModelsError::new(ModelsErrorCode::Auth, "no key", None).message,
            "no key"
        );
    }

    #[test]
    fn trims_the_cause_as_javascript_does() {
        // `String.prototype.trim` strips U+FEFF and keeps U+0085, unlike `str::trim`.
        let error = |detail: &str| {
            let cause: ModelsErrorCause = Arc::new(std::io::Error::other(detail.to_owned()));
            ModelsError::new(ModelsErrorCode::Provider, "Request failed", Some(cause)).message
        };
        assert_eq!(error("\u{feff}closed\u{feff}"), "Request failed: closed");
        assert_eq!(error(" \u{feff} "), "Request failed");
        assert_eq!(error("\u{85}"), "Request failed: \u{85}");
    }
}
