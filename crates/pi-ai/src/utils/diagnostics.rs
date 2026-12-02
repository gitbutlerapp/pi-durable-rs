//! Port of packages/ai/src/utils/diagnostics.ts at upstream 0b251093e.
//!
//! Deviation: thrown values are Rust errors. An error's `name` is the upstream class name for the error types that
//! have one (`ModelsError`, a `DomException`'s own name such as `AbortError`, the Codex errors) and `Error` for the
//! rest; `stack` is always absent. The `code` comes from the error types that have one (`ModelsError`, `CodexError`).

use std::error::Error;

use serde::{Deserialize, Serialize};

use pi_js::abort::DomException;

use crate::api::openai_codex_responses::CodexError;
use crate::types::{AssistantMessage, JsonObject};
use crate::utils::models_error::ModelsError;

/// `code?: string | number`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DiagnosticErrorCode {
    String(String),
    Number(f64),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DiagnosticErrorInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<DiagnosticErrorCode>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AssistantMessageDiagnostic {
    pub r#type: String,
    pub timestamp: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<DiagnosticErrorInfo>,
    /// What the provider reported, such as the input transformations a response lists, which nests as deep as
    /// `JSON.parse` reads, so it is held in a `DropDeep`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<pi_js::DropDeep<JsonObject>>,
}

/// `error.name` of a thrown error.
fn error_name(error: &(dyn Error + 'static)) -> String {
    if error.downcast_ref::<ModelsError>().is_some() {
        return "ModelsError".to_owned();
    }
    if let Some(exception) = error.downcast_ref::<DomException>() {
        return exception.name.clone();
    }
    if let Some(error) = error.downcast_ref::<CodexError>() {
        return error.name().to_owned();
    }
    "Error".to_owned()
}

pub fn format_thrown_value(value: &(dyn Error + 'static)) -> String {
    let message = value.to_string();
    if message.is_empty() {
        error_name(value)
    } else {
        message
    }
}

pub fn extract_diagnostic_error(error: &(dyn Error + 'static)) -> DiagnosticErrorInfo {
    let name = error_name(error);
    let message = error.to_string();
    let code = error
        .downcast_ref::<ModelsError>()
        .map(|error| DiagnosticErrorCode::String(error.code.as_str().to_owned()))
        .or_else(|| error.downcast_ref::<CodexError>()?.code());
    DiagnosticErrorInfo {
        message: if message.is_empty() {
            name.clone()
        } else {
            message
        },
        name: Some(name),
        stack: None,
        code,
    }
}

/// `Date.now()`.
fn now_ms() -> f64 {
    pi_js::globals::date_now()
}

pub fn create_assistant_message_diagnostic(
    r#type: &str,
    error: &(dyn Error + 'static),
    details: Option<JsonObject>,
) -> AssistantMessageDiagnostic {
    AssistantMessageDiagnostic {
        r#type: r#type.to_owned(),
        timestamp: now_ms(),
        error: Some(extract_diagnostic_error(error)),
        details: details.map(pi_js::DropDeep),
    }
}

/// A value with `diagnostics?: AssistantMessageDiagnostic[]`.
pub trait HasDiagnostics {
    fn diagnostics_mut(&mut self) -> &mut Option<Vec<AssistantMessageDiagnostic>>;
}

impl HasDiagnostics for AssistantMessage {
    fn diagnostics_mut(&mut self) -> &mut Option<Vec<AssistantMessageDiagnostic>> {
        // `message.diagnostics = [...]` puts the key last when the message did not have it.
        self.json.set_key("diagnostics");
        &mut self.diagnostics
    }
}

pub fn append_assistant_message_diagnostic<T: HasDiagnostics + ?Sized>(
    message: &mut T,
    diagnostic: AssistantMessageDiagnostic,
) {
    message
        .diagnostics_mut()
        .get_or_insert_with(Vec::new)
        .push(diagnostic);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::models_error::ModelsErrorCode;

    #[test]
    fn extracts_error_info() {
        let error = ModelsError::new(ModelsErrorCode::Auth, "no key", None);
        let info = extract_diagnostic_error(&error);
        assert_eq!(info.name.as_deref(), Some("ModelsError"));
        assert_eq!(info.message, "no key");
        assert_eq!(
            info.code,
            Some(DiagnosticErrorCode::String("auth".to_owned()))
        );

        let mut message = AssistantMessage::default();
        let diagnostic = create_assistant_message_diagnostic(
            "retry",
            &DomException::new("This operation was aborted", "AbortError"),
            None,
        );
        append_assistant_message_diagnostic(&mut message, diagnostic);
        let diagnostics = message.diagnostics.unwrap();
        assert_eq!(
            diagnostics[0].error.as_ref().unwrap().name.as_deref(),
            Some("AbortError")
        );
        assert!(diagnostics[0].timestamp > 0.0);
    }
}
