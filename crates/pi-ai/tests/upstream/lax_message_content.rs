//! Port of packages/ai/test/lax-message-content.test.ts at upstream 0b251093e.
//!
//! The Message types require `content` to always be present, but untyped
//! callers (custom tools, hand-built histories, old session files) can violate
//! that contract. `transformMessages` is the choke point before every provider
//! request and is intentionally lax: it normalizes null/missing content to an
//! empty array (issues #6259, #6276). In Rust the laxness is in reading the messages: null or missing content
//! deserializes as empty.

use pi_ai::api::transform_messages::transform_messages;
use pi_ai::types::{Message, Model, ModelCost, ModelInputModality, UserMessageContent};
use serde_json::json;

// Text-only model so the image downgrade path (replaceImagesWithPlaceholder) runs,
// which was the primary crash site for null tool result content.
fn make_text_only_model() -> Model {
    Model {
        id: "test-model".to_owned(),
        name: "Test Model".to_owned(),
        api: "openai-completions".to_owned(),
        provider: "openai".to_owned(),
        base_url: "https://example.invalid/v1".to_owned(),
        reasoning: false,
        input: vec![ModelInputModality::Text],
        cost: ModelCost {
            input: 0.0,
            output: 0.0,
            cache_read: 0.0,
            cache_write: 0.0,
            ..ModelCost::default()
        },
        context_window: 128000.0,
        max_tokens: 16000.0,
        ..Model::default()
    }
}

mod lax_message_content_handling {
    use super::*;

    #[test]
    fn normalizes_null_missing_content_to_an_empty_array_instead_of_crashing() {
        let now = 1_700_000_000_000_u64;
        let messages: Vec<Message> = serde_json::from_value(json!([
            { "role": "user", "content": null, "timestamp": now },
            {
                "role": "assistant",
                "content": null,
                "api": "openai-completions",
                "provider": "openai",
                "model": "test-model",
                "usage": {
                    "input": 0,
                    "output": 0,
                    "cacheRead": 0,
                    "cacheWrite": 0,
                    "totalTokens": 0,
                    "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
                },
                "stopReason": "stop",
                "timestamp": now,
            },
            {
                "role": "toolResult",
                "toolCallId": "call_1",
                "toolName": "web_search",
                "isError": false,
                "timestamp": now,
            },
        ]))
        .expect("lax messages deserialize");

        let result = transform_messages(&messages, &make_text_only_model(), None);

        assert_eq!(result.len(), 3);
        for msg in &result {
            match msg {
                Message::User(msg) => assert_eq!(msg.content, UserMessageContent::Blocks(vec![])),
                Message::Assistant(msg) => assert!(msg.content.is_empty()),
                Message::ToolResult(msg) => assert!(msg.content.is_empty()),
                Message::System(msg) => panic!("unexpected system message {msg:?}"),
            }
            assert_eq!(serde_json::to_value(msg).unwrap()["content"], json!([]));
        }
    }
}
