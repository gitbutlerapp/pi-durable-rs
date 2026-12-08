mod parsefrontmatter {
    use pi_durable_rs_coding_agent::utils::frontmatter::parse_frontmatter;
    use saphyr::YamlOwned;

    #[test]
    fn parses_keys_strips_quotes_and_returns_body() {
        let input =
            "---\nname: \"skill-name\"\ndescription: 'A desc'\nfoo-bar: value\n---\n\nBody text";
        let parsed = parse_frontmatter(input).unwrap();
        assert_eq!(
            parsed.frontmatter.get("name").and_then(YamlOwned::as_str),
            Some("skill-name")
        );
        assert_eq!(
            parsed
                .frontmatter
                .get("description")
                .and_then(YamlOwned::as_str),
            Some("A desc")
        );
        assert_eq!(
            parsed
                .frontmatter
                .get("foo-bar")
                .and_then(YamlOwned::as_str),
            Some("value")
        );
        assert_eq!(parsed.body, "Body text");
    }

    #[test]
    fn normalizes_newlines_and_handles_crlf() {
        let input = "---\r\nname: test\r\n---\r\nLine one\r\nLine two";
        let parsed = parse_frontmatter(input).unwrap();
        assert_eq!(parsed.body, "Line one\nLine two");
    }

    #[test]
    fn throws_on_invalid_yaml_frontmatter() {
        let input = "---\nfoo: [bar\n---\nBody";
        assert!(parse_frontmatter(input).is_err());
    }

    #[test]
    fn parses_multiline_yaml_syntax() {
        let input = "---\ndescription: |\n  Line one\n  Line two\n---\n\nBody";
        let parsed = parse_frontmatter(input).unwrap();
        assert_eq!(
            parsed
                .frontmatter
                .get("description")
                .and_then(YamlOwned::as_str),
            Some("Line one\nLine two\n")
        );
        assert_eq!(parsed.body, "Body");
    }

    #[test]
    fn returns_original_content_when_frontmatter_is_missing_or_unterminated() {
        let no_frontmatter = "Just text\nsecond line";
        let missing_end = "---\nname: test\nBody without terminator";
        let result_no_frontmatter = parse_frontmatter(no_frontmatter).unwrap();
        let result_missing_end = parse_frontmatter(missing_end).unwrap();
        assert_eq!(result_no_frontmatter.body, "Just text\nsecond line");
        assert_eq!(
            result_missing_end.body,
            "---\nname: test\nBody without terminator"
                .replace("\r\n", "\n")
                .replace('\r', "\n")
        );
    }

    #[test]
    fn returns_no_fields_for_comment_only_frontmatter() {
        let input = "---\n# just a comment\n---\nBody";
        let parsed = parse_frontmatter(input).unwrap();
        assert!(parsed.frontmatter.document().is_null());
        assert_eq!(parsed.frontmatter.get("name"), None);
    }
}

mod stripfrontmatter {
    use pi_durable_rs_coding_agent::utils::frontmatter::strip_frontmatter;

    #[test]
    fn removes_frontmatter_and_trims_body() {
        let input = "---\nkey: value\n---\n\nBody\n";
        assert_eq!(strip_frontmatter(input).unwrap(), "Body");
    }

    #[test]
    fn returns_body_when_no_frontmatter_present() {
        let input = "\n  No frontmatter body  \n";
        assert_eq!(
            strip_frontmatter(input).unwrap(),
            "\n  No frontmatter body  \n"
        );
    }
}
