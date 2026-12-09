/// `/^<prefix>_[0-9a-f]{8}$/` for a literal `prefix`.
fn has_hash_suffix(name: &str, prefix: &str) -> bool {
    let Some(hash) = name
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_prefix('_'))
    else {
        return false;
    };
    hash.len() == 8
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

mod createmcptoolname {
    use pi_durable_rs_mcp::naming::create_mcp_tool_name;

    use super::has_hash_suffix;

    #[test]
    fn joins_server_and_tool_and_replaces_characters_outside_a_za_z0_9() {
        assert_eq!(
            create_mcp_tool_name("docs", "search", None),
            "mcp__docs__search"
        );
        assert_eq!(
            create_mcp_tool_name("my-server", "get.item/v2", None),
            "mcp__my_server__get_item_v2"
        );
    }

    #[test]
    fn shortens_names_over_64_characters_with_a_hash_of_server_and_tool() {
        let long = create_mcp_tool_name("server", &"x".repeat(100), None);
        assert_eq!(long.len(), 64);
        // `/^mcp__server__x+_[0-9a-f]{8}$/`.
        let xs = &long["mcp__server__".len()..long.len() - 9];
        assert!(!xs.is_empty() && xs.bytes().all(|byte| byte == b'x'));
        assert!(has_hash_suffix(&long, &format!("mcp__server__{xs}")));
        // Names that share their first 55 characters still differ.
        assert_ne!(
            create_mcp_tool_name("server", &format!("{}y", "x".repeat(100)), None),
            long
        );
        // The hash covers the unsanitized names, and is stable.
        assert_eq!(create_mcp_tool_name("server", &"x".repeat(100), None), long);
        assert_ne!(
            create_mcp_tool_name("ser-ver", &"x".repeat(100), None),
            create_mcp_tool_name("ser_ver", &"x".repeat(100), None)
        );
    }

    #[test]
    fn adds_the_hash_suffix_when_the_sanitized_name_is_taken() {
        let taken = create_mcp_tool_name("s", "a_b", None);
        assert_eq!(taken, "mcp__s__a_b");
        let is_taken = |name: &str| name == taken;
        let second = create_mcp_tool_name("s", "a-b", Some(&is_taken));
        assert!(has_hash_suffix(&second, "mcp__s__a_b"));
        assert_ne!(create_mcp_tool_name("s", "a_b", Some(&is_taken)), second);
    }
}

mod mcpnamespace {
    use pi_durable_rs_mcp::naming::{create_mcp_tool_name, mcp_namespace};

    #[test]
    fn is_mcp_server_with_replaced_by_the_prefix_of_the_server_s_tool_names() {
        assert_eq!(mcp_namespace("docs"), "mcp__docs");
        assert_eq!(mcp_namespace("my-server"), "mcp__my_server");
        assert_eq!(mcp_namespace("my-server"), mcp_namespace("my_server"));
        assert!(
            create_mcp_tool_name("my-server", "search", None)
                .starts_with(&format!("{}__", mcp_namespace("my-server")))
        );
    }
}

mod mcpserversummary {
    use pi_durable_rs_mcp::naming::mcp_server_summary;

    #[test]
    fn takes_the_first_line_of_the_configured_description_else_of_the_instructions() {
        assert_eq!(
            mcp_server_summary(Some(" Docs search.\nMore. "), Some("Ignored.")),
            "Docs search."
        );
        assert_eq!(
            mcp_server_summary(
                None,
                Some("\n  Web search for current information.\nDetails.")
            ),
            "Web search for current information."
        );
        assert_eq!(
            mcp_server_summary(Some("  "), Some("From instructions.")),
            "From instructions."
        );
        assert_eq!(mcp_server_summary(None, None), "");
    }

    #[test]
    fn skips_heading_lines_that_end_in_a_colon() {
        assert_eq!(
            mcp_server_summary(
                None,
                Some("Azure MCP server usage rules:\n- Use azd for deployments.")
            ),
            "- Use azd for deployments."
        );
        assert_eq!(
            mcp_server_summary(None, Some("Only a heading:")),
            "Only a heading:"
        );
    }
}
