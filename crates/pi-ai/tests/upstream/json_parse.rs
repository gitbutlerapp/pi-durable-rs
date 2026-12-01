//! Port of packages/ai/test/json-parse.test.ts at upstream 0b251093e.

use pi_ai::utils::json_parse::{
    ParsedToolCallArguments, parse_streaming_json, parse_tool_call_arguments,
};
use serde_json::{Map, Value, json};

fn object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        other => panic!("not an object: {other}"),
    }
}

mod parsestreamingjson {
    use super::*;

    // #10868
    #[test]
    fn keeps_invalid_u_escapes_as_literal_text_without_dropping_fields() {
        assert_eq!(
            parse_streaming_json(Some(r#"{"text":"\url{x}"}"#)),
            json!({ "text": "\\url{x}" })
        );
        assert_eq!(
            parse_streaming_json(Some(
                r#"{"path":"a.tex","content":"\usepackage{x}","mode":"w"}"#
            )),
            json!({
                "path": "a.tex",
                "content": "\\usepackage{x}",
                "mode": "w",
            })
        );
    }

    #[test]
    fn decodes_valid_u_escapes() {
        assert_eq!(
            parse_streaming_json(Some(r#"{"text":"caf\u00e9 \url"}"#)),
            json!({ "text": "café \\url" })
        );
    }

    #[test]
    fn omits_a_u_escape_that_is_cut_off_mid_stream() {
        assert_eq!(
            parse_streaming_json(Some(r#"{"text":"ab\u00"#)),
            json!({ "text": "ab" })
        );
    }
}

// #10897
mod parsetoolcallarguments {
    use super::*;

    #[test]
    fn parses_complete_json_and_repairs_invalid_escapes() {
        assert_eq!(
            parse_tool_call_arguments(Some(r#"{"kind":"seek","note":"\url"}"#)),
            ParsedToolCallArguments {
                arguments: object(json!({ "kind": "seek", "note": "\\url" })),
                arguments_error: None,
            }
        );
    }

    #[test]
    fn uses_empty_arguments_for_empty_text() {
        assert_eq!(
            parse_tool_call_arguments(Some("")),
            ParsedToolCallArguments {
                arguments: Map::new(),
                arguments_error: None,
            }
        );
    }

    #[test]
    fn does_not_keep_the_valid_prefix_of_malformed_json() {
        let raw = r#"{"action":"apply","actions":[{"kind":"seek","time":.5}]}"#;
        let result = parse_tool_call_arguments(Some(raw));
        assert_eq!(result.arguments, Map::new());
        let arguments_error = result.arguments_error.expect("argumentsError");
        assert!(arguments_error.contains("\n\nReceived arguments:\n"));
        assert!(arguments_error.ends_with(raw));
    }

    #[test]
    fn does_not_complete_cut_off_json() {
        let raw = r#"{"kind":"seek","clipId":"clip-fl"#;
        let result = parse_tool_call_arguments(Some(raw));
        assert_eq!(result.arguments, Map::new());
        assert!(
            result
                .arguments_error
                .is_some_and(|error| error.ends_with(raw))
        );
    }

    #[test]
    fn rejects_json_that_is_not_an_object() {
        assert_eq!(
            parse_tool_call_arguments(Some("[1,2]")),
            ParsedToolCallArguments {
                arguments: Map::new(),
                arguments_error: Some(
                    "Tool arguments must be a JSON object\n\nReceived arguments:\n[1,2]".to_owned()
                ),
            }
        );
    }
}
