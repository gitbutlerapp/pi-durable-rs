//! Port of packages/ai/test/text.test.ts at upstream 0b251093e.

use pi_ai::types::{
    AssistantContent, ImageContent, TextContent, TextOrImageContent, ThinkingContent, ToolCall,
};
use pi_ai::utils::text::content_text;
use serde_json::Map;

fn content() -> Vec<AssistantContent> {
    vec![
        AssistantContent::Thinking(ThinkingContent::new("reasoning")),
        AssistantContent::Text(TextContent::new("first")),
        AssistantContent::ToolCall(ToolCall::new("1", "read", Map::new())),
        AssistantContent::Text(TextContent::new("second")),
    ]
}

mod contenttext {
    use super::*;

    #[test]
    fn extracts_assistant_text_blocks() {
        assert_eq!(content_text(&content(), None), "first\nsecond");
    }

    #[test]
    fn supports_custom_separators() {
        assert_eq!(content_text(&content(), Some("")), "firstsecond");
    }

    #[test]
    fn passes_string_content_through() {
        assert_eq!(content_text("hello", None), "hello");
    }

    #[test]
    fn extracts_text_from_tool_result_content() {
        let tool_result_content = vec![
            TextOrImageContent::Text(TextContent::new("first")),
            TextOrImageContent::Image(ImageContent::new("...", "image/png")),
            TextOrImageContent::Text(TextContent::new("second")),
        ];

        assert_eq!(content_text(&tool_result_content, Some("")), "firstsecond");
    }
}
