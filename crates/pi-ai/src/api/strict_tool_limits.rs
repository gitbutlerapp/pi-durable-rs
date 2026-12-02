//! Port of packages/ai/src/api/strict-tool-limits.ts at upstream 0b251093e.
//!
//! Deviations: the set of sessions is an `IndexSet` behind a mutex, which keeps insertion order as a JavaScript `Set`
//! does. Upstream registers its session resource cleanup when the module loads; Rust registers it on the first use of
//! the set, which is before any session can be in it.

use std::sync::{Arc, LazyLock};

use indexmap::IndexSet;
use parking_lot::Mutex;

use crate::session_resources::register_session_resource_cleanup;

/// Claude rejects (on the Anthropic API and on Bedrock) a request whose strict tools exceed its limits with one of these
/// messages. Observed limits: 20 strict tools, and 16 optional or union-typed parameters across all strict tools.
const STRICT_TOOL_LIMIT_ERROR_MESSAGES: [&str; 3] = [
    "The compiled grammar is too large",
    "Too many strict tools (",
    "Schemas contains too many parameters with union types (",
];

/// Returns true when a provider error message says the request's strict tools exceed the provider's limits.
pub fn is_strict_tool_limit_error_message(message: &str) -> bool {
    STRICT_TOOL_LIMIT_ERROR_MESSAGES
        .iter()
        .any(|limit_message| message.contains(limit_message))
}

/// Sessions whose strict tools Claude rejected for exceeding its limits. Their later requests send `strict: "prefer"`
/// tools non-strict right away: the tool set rarely changes between turns, so trying strict again would only repeat
/// the rejection, and switching back to strict later would rewrite the tool definitions and miss the prompt cache.
/// Shared by the Anthropic and Bedrock providers, which run the same Claude limits.
static SESSIONS_OVER_STRICT_TOOL_LIMITS: LazyLock<Mutex<IndexSet<String>>> = LazyLock::new(|| {
    let unregister = register_session_resource_cleanup(Arc::new(|session_id: Option<&str>| {
        let mut sessions = SESSIONS_OVER_STRICT_TOOL_LIMITS.lock();
        match session_id {
            Some(session_id) if !session_id.is_empty() => {
                sessions.shift_remove(session_id);
            }
            _ => sessions.clear(),
        }
        Ok(())
    }));
    // Registered for the life of the process, as upstream's module-level registration.
    std::mem::forget(unregister);
    Mutex::new(IndexSet::new())
});
const MAX_SESSIONS_OVER_STRICT_TOOL_LIMITS: usize = 10_000;

/// Records that a session's strict tools exceeded Claude's limits; does nothing without a session. Keeps at most
/// `MAX_SESSIONS_OVER_STRICT_TOOL_LIMITS` sessions.
///
/// Entries are normally freed by `cleanupSessionResources(sessionId)` when a session ends. The cap bounds memory for
/// library users that never call it; a dropped session just pays one more rejection.
pub fn mark_strict_tool_limits_exceeded(session_id: Option<&str>) {
    let Some(session_id) = session_id else {
        return;
    };
    let mut sessions = SESSIONS_OVER_STRICT_TOOL_LIMITS.lock();
    sessions.insert(session_id.to_owned());
    if sessions.len() > MAX_SESSIONS_OVER_STRICT_TOOL_LIMITS {
        sessions.shift_remove_index(0);
    }
}

/// Returns true when an earlier request of this session had its strict tools rejected for exceeding Claude's limits.
pub fn has_exceeded_strict_tool_limits(session_id: Option<&str>) -> bool {
    session_id
        .is_some_and(|session_id| SESSIONS_OVER_STRICT_TOOL_LIMITS.lock().contains(session_id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_strict_tool_limit_messages() {
        assert!(is_strict_tool_limit_error_message(
            "400: Too many strict tools (21 > 20)"
        ));
        assert!(is_strict_tool_limit_error_message(
            "The compiled grammar is too large, simplify the tools"
        ));
        assert!(!is_strict_tool_limit_error_message("rate limited"));
    }
}
