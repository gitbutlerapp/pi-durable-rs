//! Port of packages/ai/test/strict-tool-limits.test.ts at upstream 0b251093e.
//!
//! The sessions are process-wide and Rust runs tests in parallel, so the cases of this file take a lock that
//! upstream's sequential file does not need: the environment lock (env_lock.rs), which the Anthropic stream tests
//! that keep strict tool and thread state per session also hold, since these cases clean every session.

mod strict_tool_limit_sessions {
    use pi_ai::api::strict_tool_limits::{
        has_exceeded_strict_tool_limits, mark_strict_tool_limits_exceeded,
    };
    use pi_ai::session_resources::cleanup_session_resources;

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
        mark_strict_tool_limits_exceeded(Some("a"));
        mark_strict_tool_limits_exceeded(Some("b"));
        mark_strict_tool_limits_exceeded(None);
        assert!(has_exceeded_strict_tool_limits(Some("a")));
        assert!(!has_exceeded_strict_tool_limits(Some("c")));
        assert!(!has_exceeded_strict_tool_limits(None));

        cleanup_session_resources(Some("a")).unwrap();
        assert!(!has_exceeded_strict_tool_limits(Some("a")));
        assert!(has_exceeded_strict_tool_limits(Some("b")));

        cleanup_session_resources(None).unwrap();
        assert!(!has_exceeded_strict_tool_limits(Some("b")));
    }

    #[test]
    fn drops_the_oldest_session_beyond_10_000() {
        let _sequential = lock_env();
        let _after_each = AfterEach;
        for index in 0..=10_000 {
            mark_strict_tool_limits_exceeded(Some(&format!("session-{index}")));
        }
        assert!(!has_exceeded_strict_tool_limits(Some("session-0")));
        assert!(has_exceeded_strict_tool_limits(Some("session-1")));
        assert!(has_exceeded_strict_tool_limits(Some("session-10000")));
    }
}
