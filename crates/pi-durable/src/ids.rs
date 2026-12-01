//! Port of packages/durable/src/ids.ts at upstream 0b251093e.
//!
//! Durable's identifiers: numeric record IDs and seqs given their brands at a trusted boundary, and the strings
//! Storage indexes as plain text (task kinds, request IDs, document kinds and keys) with what they may hold.
//!
//! Deviations from upstream:
//! - A Rust `String` cannot hold a lone surrogate, so of `identityProblem`'s text checks only NUL can fail; the
//!   message keeps upstream's wording.
//! - `checkIdentity` returns the `TypeError` instead of throwing it.

use chord::json::TypeError;

use crate::types::{Id, Seq};

/// Apply an erased ID brand at a trusted numeric allocation or decoding boundary.
pub fn id_from_number<I: Id>(value: u64) -> I {
    I::from_number(value)
}

/// Apply the erased commit-sequence brand at a trusted storage boundary.
pub fn seq_from_number(value: u64) -> Seq {
    Seq(value)
}

/// An identity string, by what it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Identity {
    TaskKind,
    RequestId,
    DocumentKind,
    DocumentKey,
}

impl Identity {
    /// The name upstream uses in messages: `Task kind`, `Request ID`, `Document kind`, `Document key`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TaskKind => "Task kind",
            Self::RequestId => "Request ID",
            Self::DocumentKind => "Document kind",
            Self::DocumentKey => "Document key",
        }
    }
}

/// Why `value` cannot be the identity `what`, or `None` when it can. Backends keep identities as plain text: a lone
/// surrogate becomes U+FFFD in some SQLite bindings and Chord's store refuses NUL. An empty request ID or document key
/// would match Chord's `""` for an absent one.
pub fn identity_problem(what: Identity, value: &str) -> Option<String> {
    if value.is_empty() && matches!(what, Identity::RequestId | Identity::DocumentKey) {
        return Some(format!("{} must not be empty", what.as_str()));
    }
    if value.contains('\0') {
        let quoted = pi_js::stringify(&serde_json::Value::String(value.to_owned()));
        return Some(format!(
            "{} {quoted} contains a lone surrogate or NUL",
            what.as_str()
        ));
    }
    None
}

/// The `TypeError` for an identity `identity_problem` refuses, where it enters Durable.
pub fn check_identity(what: Identity, value: &str) -> Result<(), TypeError> {
    match identity_problem(what, value) {
        Some(message) => Err(TypeError { message }),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ConversationId, TaskId};

    #[test]
    fn brands_numbers() {
        let id: TaskId = id_from_number(7);
        assert_eq!(id, TaskId(7));
        assert_eq!(id_from_number::<ConversationId>(1), ConversationId(1));
        assert_eq!(seq_from_number(3), Seq(3));
    }

    #[test]
    fn refuses_empty_keys_and_nul() {
        assert_eq!(identity_problem(Identity::TaskKind, ""), None);
        assert_eq!(
            identity_problem(Identity::RequestId, ""),
            Some("Request ID must not be empty".to_owned())
        );
        assert_eq!(
            identity_problem(Identity::DocumentKey, ""),
            Some("Document key must not be empty".to_owned())
        );
        assert_eq!(
            check_identity(Identity::DocumentKind, "a\0b")
                .unwrap_err()
                .message,
            "Document kind \"a\\u0000b\" contains a lone surrogate or NUL"
        );
        assert!(check_identity(Identity::TaskKind, "pi.tool").is_ok());
    }
}
