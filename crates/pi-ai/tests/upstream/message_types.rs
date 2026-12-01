//! Port of packages/ai/test/message-types.test.ts at upstream 0b251093e.
//!
//! Upstream checks that `ToolResultMessage<TDetails>` accepts JSON-compatible detail types. In Rust `details` is a
//! JSON value; typed details become one through serde, as below.

use pi_ai::types::{Context, Message, ToolResultMessage};
use serde::Serialize;
use serde_json::{Value, json};

fn base() -> ToolResultMessage {
    ToolResultMessage {
        tool_call_id: "call-1".to_owned(),
        tool_name: "read".to_owned(),
        content: vec![],
        is_error: false,
        timestamp: 1.0,
        ..ToolResultMessage::default()
    }
}

fn details(value: impl Serialize) -> Option<Value> {
    Some(serde_json::to_value(value).expect("JSON details"))
}

mod message_json_types {
    use super::*;

    #[test]
    fn preserves_json_compatible_detail_types_without_requiring_index_signatures() {
        #[derive(Serialize)]
        struct Summary {
            #[serde(skip_serializing_if = "Option::is_none")]
            lines: Option<f64>,
        }

        #[derive(Serialize)]
        struct Details {
            path: String,
            items: Vec<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            summary: Option<Summary>,
        }

        #[derive(Serialize)]
        struct Count {
            #[serde(skip_serializing_if = "Option::is_none")]
            count: Option<f64>,
        }

        let object_message = ToolResultMessage {
            details: details(Details {
                path: "a.ts".to_owned(),
                items: vec!["first".to_owned()],
                summary: Some(Summary { lines: Some(3.0) }),
            }),
            ..base()
        };
        let array_message = ToolResultMessage {
            details: details(["a", "b"]),
            ..base()
        };
        let readonly_array_message = ToolResultMessage {
            details: details(("a", Count { count: Some(1.0) })),
            ..base()
        };
        let primitive_message = ToolResultMessage {
            details: details("diagnostic"),
            ..base()
        };
        let null_message = ToolResultMessage {
            details: details(()),
            ..base()
        };
        let transcript_message = Message::from(object_message.clone());
        let readonly_transcript_message = Message::from(readonly_array_message.clone());
        let context = Context {
            messages: vec![
                object_message.clone().into(),
                readonly_array_message.clone().into(),
            ],
            ..Context::default()
        };

        assert_eq!(
            object_message
                .details
                .as_ref()
                .and_then(|details| details.pointer("/summary/lines"))
                .and_then(Value::as_f64),
            Some(3.0)
        );
        assert_eq!(array_message.details, Some(json!(["a", "b"])));
        assert_eq!(
            readonly_array_message
                .details
                .as_ref()
                .map(pi_js::stringify)
                .as_deref(),
            Some(r#"["a",{"count":1}]"#)
        );
        assert_eq!(primitive_message.details, Some(json!("diagnostic")));
        assert_eq!(null_message.details, Some(Value::Null));
        assert_eq!(
            transcript_message,
            Message::ToolResult(object_message.clone())
        );
        assert_eq!(
            readonly_transcript_message,
            Message::ToolResult(readonly_array_message.clone())
        );
        assert_eq!(
            context.messages,
            [
                Message::ToolResult(object_message),
                Message::ToolResult(readonly_array_message)
            ]
        );
        // expectTypeOf<ToolResultMessage["details"]>().toEqualTypeOf<JsonValue | undefined>(): `details` is an
        // `Option<JsonValue>`, which the struct literals above already check. A `null` detail survives a round trip.
        let null_json = pi_js::to_string(&null_message).unwrap();
        assert!(null_json.contains(r#""details":null"#), "{null_json}");
        let round_trip: ToolResultMessage = serde_json::from_str(&null_json).unwrap();
        assert_eq!(round_trip.details, Some(Value::Null));
    }

    // skip: rejects non-JSON detail types: js-only: checks TypeScript types with expectTypeOf; Rust has no type-level JSON check
}
