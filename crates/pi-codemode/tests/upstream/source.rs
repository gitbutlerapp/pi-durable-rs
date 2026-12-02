//! Port of packages/codemode/test/source.test.ts at upstream 0b251093e.

mod parsecodemodesource {
    use pi_codemode::source::{CodemodeSourceOptions, ParsedCodemodeSource, parse_codemode_source};

    /// `expect(() => parseCodemodeSource(input)).toThrow(CodemodeSourceError)` and `.toThrow(message)`: the
    /// message contains `message` (upstream's regular expressions here match literal text).
    fn assert_rejects(input: &str, message: &str) {
        let error = parse_codemode_source(input).expect_err(input);
        assert!(
            error.message().contains(message),
            "{input:?}: {:?} does not contain {message:?}",
            error.message()
        );
    }

    #[test]
    fn returns_plain_code_unchanged() {
        assert_eq!(
            parse_codemode_source("text('hi')").unwrap(),
            ParsedCodemodeSource {
                code: "text('hi')".to_owned(),
                options: CodemodeSourceOptions::default(),
            }
        );
        assert_eq!(
            parse_codemode_source("// just a comment\nreturn 1").unwrap(),
            ParsedCodemodeSource {
                code: "// just a comment\nreturn 1".to_owned(),
                options: CodemodeSourceOptions::default(),
            }
        );
    }

    #[test]
    fn parses_the_options_line_and_keeps_line_numbers() {
        assert_eq!(
            parse_codemode_source("// @options: {\"timeout_ms\": 10}\nconst a = 1;\ntext(a)")
                .unwrap(),
            ParsedCodemodeSource {
                code: "\nconst a = 1;\ntext(a)".to_owned(),
                options: CodemodeSourceOptions {
                    max_output_tokens: None,
                    timeout_ms: Some(10),
                },
            }
        );
        assert_eq!(
            parse_codemode_source(
                "  // @options:{\"max_output_tokens\":0,\"timeout_ms\":1500}\r\ntext(1)"
            )
            .unwrap()
            .options,
            CodemodeSourceOptions {
                max_output_tokens: Some(0),
                timeout_ms: Some(1500),
            }
        );
        assert_eq!(
            parse_codemode_source("// @options: {}\ntext(1)").unwrap(),
            ParsedCodemodeSource {
                code: "\ntext(1)".to_owned(),
                options: CodemodeSourceOptions::default(),
            }
        );
    }

    #[test]
    fn only_treats_the_first_line_as_an_options_line() {
        assert_eq!(
            parse_codemode_source("// @optionsx {}\ntext(1)")
                .unwrap()
                .options,
            CodemodeSourceOptions::default()
        );
        assert_eq!(
            parse_codemode_source("text(\"// @options: {}\")")
                .unwrap()
                .options,
            CodemodeSourceOptions::default()
        );
    }

    // #10631: an options line after the first line used to be ignored, so its timeout never applied.
    #[test]
    fn rejects_an_options_line_that_is_not_the_first_line() {
        let message =
            "The // @options: line must be the first line of the input; found one on line";
        assert_rejects(
            "// count things\n// @options: {\"timeout_ms\": 1000}\nwhile (true) {}",
            &format!("{message} 2"),
        );
        assert_rejects(
            "\n  // @options: {\"timeout_ms\": 1000}\nwhile (true) {}",
            &format!("{message} 2"),
        );
        assert_rejects(
            "text(1)\r\n// @options: {\"timeout_ms\": 1}",
            &format!("{message} 2"),
        );
        assert_rejects(
            "// @options: {\"timeout_ms\": 1}\ntext(1)\n// @options: {\"timeout_ms\": 2}",
            &format!("{message} 3"),
        );
    }

    #[test]
    fn rejects_empty_input_and_invalid_options() {
        assert_rejects("", "Expected JavaScript source text (non-empty)");
        assert_rejects("  \n", "Expected JavaScript source text (non-empty)");
        assert_rejects(
            "// @options:\ntext(1)",
            "@options must be a JSON object with supported fields",
        );
        assert_rejects(
            "// @options: {timeout_ms: 1}\ntext(1)",
            "@options must be valid JSON with supported fields",
        );
        assert_rejects(
            "// @options: [1]\ntext(1)",
            "@options must be a JSON object with supported fields",
        );
        assert_rejects(
            "// @options: {\"yield\": 1}\ntext(1)",
            "@options only supports `max_output_tokens` and `timeout_ms`; got `yield`",
        );
        assert_rejects(
            "// @options: {\"max_output_tokens\": 1.5}\ntext(1)",
            "@options field `max_output_tokens` must be a non-negative safe integer",
        );
        assert_rejects(
            "// @options: {\"timeout_ms\": 0}\ntext(1)",
            "@options field `timeout_ms` must be a positive integer",
        );
        assert_rejects(
            "// @options: {\"timeout_ms\": 1}",
            "The @options line must be followed by JavaScript source on subsequent lines",
        );
        assert_rejects(
            "// @options: {\"timeout_ms\": 1}\n  \n",
            "The @options line must be followed by JavaScript source on subsequent lines",
        );
    }
}
