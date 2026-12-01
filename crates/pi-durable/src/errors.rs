//! Port of packages/durable/src/errors.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Each error class is a struct whose `Display` is upstream's message and whose `name()` is upstream's `name`.
//!   Code that throws one returns it in an [`AbortReason`] (`AbortReason::error`), and code that catches one downcasts.
//! - `errorMessage(unknown)` takes the thrown value as an [`AbortReason`]. Rust values cannot throw while formatting,
//!   so the fallback to `Object.prototype.toString` is the reason's `Display`.

use std::fmt;

use pi_js::AbortReason;

use crate::types::ConversationId;

/// The message of a thrown value: an error's message, or the value as text.
pub fn error_message(error: &AbortReason) -> String {
    match error.as_error() {
        Some(error) => error.to_string(),
        None => error.to_string(),
    }
}

/// A transaction read a table after its first table write, or admitted a submission (`submit(tx, draft)`) after it.
/// Read every required row, and admit, before writing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{operation} cannot read tables after the first table write")]
pub struct ReadAfterWrite {
    /// The call, such as `Tx.task()`.
    pub operation: String,
}

impl ReadAfterWrite {
    pub fn new(operation: impl Into<String>) -> Self {
        Self {
            operation: operation.into(),
        }
    }

    pub fn name(&self) -> &'static str {
        "ReadAfterWrite"
    }
}

/// A Storage read rejected an invalid request, such as an unknown conversation or a cursor from another scan, with no
/// durable effect. Unlike any other error a Storage returns, it fails only that read, not the Session; from `commit()`
/// it is fatal like any other.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct StorageRequestError {
    pub message: String,
}

impl StorageRequestError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn name(&self) -> &'static str {
        "StorageRequestError"
    }
}

/// The Session failed, so nothing runs or commits any more. It fails when a Storage method fails, a commit cannot be
/// adopted, or the Harness's own bookkeeping fails (a scheduler commit, an internal commit listener, a registry whose
/// `snapshot()` fails). `cause` is that first error. Reopen the Session; reopening recovers from what was committed.
#[derive(Clone)]
pub struct SessionFailed {
    pub cause: AbortReason,
}

impl SessionFailed {
    pub fn new(cause: AbortReason) -> Self {
        Self { cause }
    }

    pub fn name(&self) -> &'static str {
        "SessionFailed"
    }
}

impl fmt::Debug for SessionFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionFailed")
            .field("cause", &self.cause)
            .finish()
    }
}

impl fmt::Display for SessionFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Session failed after a storage error; close and reopen it")
    }
}

impl std::error::Error for SessionFailed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_error()
            .map(|error| error as &(dyn std::error::Error + 'static))
    }
}

/// The Harness was opened read-only (`HarnessOptions.readOnly`): a commit with writes, or a call that would run tasks,
/// was refused. Nothing was written, and the Harness stays usable for reads.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Read-only Harness: {what} refused")]
pub struct ReadOnlySession {
    pub what: String,
}

impl ReadOnlySession {
    pub fn new(what: impl Into<String>) -> Self {
        Self { what: what.into() }
    }

    pub fn name(&self) -> &'static str {
        "ReadOnlySession"
    }
}

/// A submission reached a busy conversation and was not admitted.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Conversation {conversation_id} is busy")]
pub struct ConversationBusy {
    pub conversation_id: ConversationId,
}

impl ConversationBusy {
    pub fn new(conversation_id: ConversationId) -> Self {
        Self { conversation_id }
    }

    pub fn name(&self) -> &'static str {
        "ConversationBusy"
    }
}

/// An input with `whenIdle: "reject"` reached an idle conversation and was not admitted.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Conversation {conversation_id} is idle")]
pub struct ConversationIdle {
    pub conversation_id: ConversationId,
}

impl ConversationIdle {
    pub fn new(conversation_id: ConversationId) -> Self {
        Self { conversation_id }
    }

    pub fn name(&self) -> &'static str {
        "ConversationIdle"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_match_upstream() {
        assert_eq!(
            ReadAfterWrite::new("Tx.task()").to_string(),
            "Tx.task() cannot read tables after the first table write"
        );
        assert_eq!(
            StorageRequestError::new("unknown conversation 3").to_string(),
            "unknown conversation 3"
        );
        assert_eq!(
            SessionFailed::new(AbortReason::value("boom")).to_string(),
            "Session failed after a storage error; close and reopen it"
        );
        assert_eq!(
            ReadOnlySession::new("commit").to_string(),
            "Read-only Harness: commit refused"
        );
        assert_eq!(
            ConversationBusy::new(ConversationId(4)).to_string(),
            "Conversation 4 is busy"
        );
        assert_eq!(
            ConversationIdle::new(ConversationId(4)).to_string(),
            "Conversation 4 is idle"
        );
        assert_eq!(
            ConversationIdle::new(ConversationId(4)).name(),
            "ConversationIdle"
        );
    }

    #[test]
    fn error_message_reads_errors_and_values() {
        assert_eq!(
            error_message(&AbortReason::error(ReadOnlySession::new("x"))),
            "Read-only Harness: x refused"
        );
        assert_eq!(error_message(&AbortReason::value("plain")), "plain");
        assert_eq!(error_message(&AbortReason::value(5_u8)), "5");
        assert_eq!(error_message(&AbortReason::value(false)), "false");
        assert_eq!(
            error_message(&AbortReason::value(serde_json::json!({ "code": 1 }))),
            "[object Object]"
        );
    }

    #[test]
    fn session_failed_keeps_its_cause() {
        let cause = AbortReason::error(StorageRequestError::new("disk"));
        let failed = SessionFailed::new(cause.clone());
        assert!(failed.cause.ptr_eq(&cause));
        assert_eq!(
            std::error::Error::source(&failed).unwrap().to_string(),
            "disk"
        );
    }
}
