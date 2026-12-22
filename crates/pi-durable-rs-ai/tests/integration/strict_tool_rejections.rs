//! The sessions are process-wide and Rust runs tests in parallel, so the cases of this file take the environment
//! lock (env_lock.rs). The Anthropic stream tests that keep strict tool and thread state per session also hold it,
//! since these cases clean every session.

mod strict_tool_rejection_reasons {
    use pi_durable_rs_ai::api::strict_tool_rejections::{
        StrictToolRejectionReason, strict_tool_rejection_reason,
    };

    #[track_caller]
    fn classifies(message: &str, reason: Option<StrictToolRejectionReason>) {
        assert_eq!(strict_tool_rejection_reason(message), reason);
    }

    #[test]
    fn classifies_a_compiled_grammar_that_is_too_large() {
        classifies(
            "The compiled grammar is too large, which would cause performance issues.",
            Some(StrictToolRejectionReason::StrictToolLimitsExceeded),
        );
    }

    #[test]
    fn classifies_too_many_strict_tools() {
        classifies(
            "Too many strict tools (32). The maximum number of strict tools supported is 20.",
            Some(StrictToolRejectionReason::StrictToolLimitsExceeded),
        );
    }

    #[test]
    fn classifies_too_many_union_parameters() {
        classifies(
            "Schemas contains too many parameters with union types (480 parameters with type arrays or anyOf).",
            Some(StrictToolRejectionReason::StrictToolLimitsExceeded),
        );
    }

    #[test]
    fn classifies_a_keyword_outside_json_schema() {
        classifies(
            "tools.create_ticket.input_schema: property 'x-order' at '#/properties/title' is not supported, because it is not a JSON Schema keyword. Remove it.",
            Some(StrictToolRejectionReason::StrictToolSchemaUnsupported),
        );
    }

    #[test]
    fn classifies_no_other_error() {
        classifies("Invalid tool schema", None);
    }
}

mod strict_tool_rejection_sessions {
    use pi_durable_rs_ai::api::strict_tool_rejections::{
        have_strict_tools_been_rejected, mark_strict_tools_rejected,
    };
    use pi_durable_rs_ai::session_resources::cleanup_session_resources;

    use crate::env_lock::lock_env;

    /// `afterEach(() => cleanupSessionResources())`.
    struct AfterEach;

    impl Drop for AfterEach {
        fn drop(&mut self) {
            let _ = cleanup_session_resources(None);
        }
    }

    #[test]
    fn remembers_marked_sessions_until_their_cleanup() {
        let _sequential = lock_env();
        let _after_each = AfterEach;
        mark_strict_tools_rejected(Some("a"));
        mark_strict_tools_rejected(Some("b"));
        mark_strict_tools_rejected(None);
        assert!(have_strict_tools_been_rejected(Some("a")));
        assert!(!have_strict_tools_been_rejected(Some("c")));
        assert!(!have_strict_tools_been_rejected(None));

        cleanup_session_resources(Some("a")).unwrap();
        assert!(!have_strict_tools_been_rejected(Some("a")));
        assert!(have_strict_tools_been_rejected(Some("b")));

        cleanup_session_resources(None).unwrap();
        assert!(!have_strict_tools_been_rejected(Some("b")));
    }

    #[test]
    fn drops_the_oldest_session_beyond_10_000() {
        let _sequential = lock_env();
        let _after_each = AfterEach;
        for index in 0..=10_000 {
            mark_strict_tools_rejected(Some(&format!("session-{index}")));
        }
        assert!(!have_strict_tools_been_rejected(Some("session-0")));
        assert!(have_strict_tools_been_rejected(Some("session-1")));
        assert!(have_strict_tools_been_rejected(Some("session-10000")));
    }
}
