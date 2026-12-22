//! The set of sessions is an `IndexSet` behind a mutex, which keeps insertion order. The session resource cleanup is
//! registered on the first use of the set, which is before any session can be in it.

use std::sync::{Arc, LazyLock};

use indexmap::IndexSet;
use parking_lot::Mutex;
use serde::Serialize;

use crate::session_resources::register_session_resource_cleanup;

/// Why Claude refused a request's strict tools, as recorded in a fallback diagnostic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StrictToolRejectionReason {
    /// The strict tools exceed Claude's limits.
    StrictToolLimitsExceeded,
    /// A strict tool schema has a keyword that is not part of JSON Schema, which Claude 5.6 and later reject.
    StrictToolSchemaUnsupported,
    /// The reply stopped because Claude could not produce output matching a strict schema.
    SchemaEnforcementFailed,
}

/// Claude rejects (on the Anthropic API and on Bedrock) a request whose strict tools exceed its limits with one of these
/// messages. Observed limits: 20 strict tools, and 16 optional or union-typed parameters across all strict tools.
const STRICT_TOOL_LIMIT_ERROR_MESSAGES: [&str; 3] = [
    "The compiled grammar is too large",
    "Too many strict tools (",
    "Schemas contains too many parameters with union types (",
];

// Claude 5.6 and later reject keywords outside JSON Schema in strict schemas, such as OpenAPI's `nullable`. Observed:
// "tools.create_ticket.input_schema: property 'x-order' at '#/properties/title' is not supported, because it is not
// a JSON Schema keyword. Remove it."
const STRICT_TOOL_SCHEMA_ERROR_MESSAGE: &str =
    "is not supported, because it is not a JSON Schema keyword";

/// Returns why a provider error message rejects the request's strict tools, or `None` for any other error.
pub fn strict_tool_rejection_reason(message: &str) -> Option<StrictToolRejectionReason> {
    if STRICT_TOOL_LIMIT_ERROR_MESSAGES
        .iter()
        .any(|limit_message| message.contains(limit_message))
    {
        return Some(StrictToolRejectionReason::StrictToolLimitsExceeded);
    }
    message
        .contains(STRICT_TOOL_SCHEMA_ERROR_MESSAGE)
        .then_some(StrictToolRejectionReason::StrictToolSchemaUnsupported)
}

/// Sessions whose strict tools Claude rejected or could not follow. Their later requests send `strict: "prefer"` tools
/// non-strict right away: the tool set rarely changes between turns, so trying strict again would only repeat the
/// failure, and switching back to strict later would rewrite the tool definitions and miss the prompt cache.
/// Shared by the Anthropic and Bedrock providers, which run the same Claude checks.
static SESSIONS_WITH_REJECTED_STRICT_TOOLS: LazyLock<Mutex<IndexSet<String>>> =
    LazyLock::new(|| {
        let unregister = register_session_resource_cleanup(Arc::new(|session_id: Option<&str>| {
            let mut sessions = SESSIONS_WITH_REJECTED_STRICT_TOOLS.lock();
            match session_id {
                Some(session_id) if !session_id.is_empty() => {
                    sessions.shift_remove(session_id);
                }
                _ => sessions.clear(),
            }
            Ok(())
        }));
        // Registered for the life of the process.
        std::mem::forget(unregister);
        Mutex::new(IndexSet::new())
    });
const MAX_SESSIONS_WITH_REJECTED_STRICT_TOOLS: usize = 10_000;

/// Records that Claude rejected a session's strict tools; does nothing without a session. Keeps at most
/// `MAX_SESSIONS_WITH_REJECTED_STRICT_TOOLS` sessions.
///
/// Entries are normally freed by `cleanup_session_resources` when a session ends. The cap bounds memory for
/// library users that never call it; a dropped session just pays one more rejection.
pub fn mark_strict_tools_rejected(session_id: Option<&str>) {
    let Some(session_id) = session_id else {
        return;
    };
    let mut sessions = SESSIONS_WITH_REJECTED_STRICT_TOOLS.lock();
    sessions.insert(session_id.to_owned());
    if sessions.len() > MAX_SESSIONS_WITH_REJECTED_STRICT_TOOLS {
        sessions.shift_remove_index(0);
    }
}

/// Returns true when Claude rejected the strict tools of an earlier request of this session.
pub fn have_strict_tools_been_rejected(session_id: Option<&str>) -> bool {
    session_id.is_some_and(|session_id| {
        SESSIONS_WITH_REJECTED_STRICT_TOOLS
            .lock()
            .contains(session_id)
    })
}
