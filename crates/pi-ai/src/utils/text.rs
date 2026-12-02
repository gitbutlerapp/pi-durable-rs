//! Port of packages/ai/src/utils/text.ts at upstream 0b251093e.
//!
//! Deviations: `contentText` takes any content that implements `ContentText` (a string, or a slice of any of the
//! content block types), and its separator is an `Option` for upstream's default `"\n"`. `ownedSlice` works around
//! V8 keeping sliced strings alive; a Rust slice copied into a `String` owns its bytes already, so it only slices, in
//! UTF-16 code units.

use crate::types::{
    AssistantContent, SystemMessage, SystemMessageContent, TextContent, TextOrImageContent,
    UserMessageContent,
};

/// A content block: `TextContent | ImageContent | ThinkingContent | ToolCall`. Only text blocks have text.
pub trait Content {
    /// The text of a text block.
    fn text_block(&self) -> Option<&str>;
}

impl Content for TextContent {
    fn text_block(&self) -> Option<&str> {
        Some(&self.text)
    }
}

impl Content for TextOrImageContent {
    fn text_block(&self) -> Option<&str> {
        match self {
            Self::Text(block) => Some(&block.text),
            Self::Image(_) | Self::Unknown(_) => None,
        }
    }
}

impl Content for AssistantContent {
    fn text_block(&self) -> Option<&str> {
        match self {
            Self::Text(block) => Some(&block.text),
            Self::Thinking(_) | Self::ToolCall(_) | Self::Unknown(_) => None,
        }
    }
}

/// `string | readonly Content[]`.
pub trait ContentText {
    fn content_text(&self, separator: &str) -> String;
}

impl ContentText for str {
    fn content_text(&self, _separator: &str) -> String {
        self.to_owned()
    }
}

impl ContentText for String {
    fn content_text(&self, _separator: &str) -> String {
        self.clone()
    }
}

impl<C: Content> ContentText for [C] {
    fn content_text(&self, separator: &str) -> String {
        self.iter()
            .filter_map(Content::text_block)
            .collect::<Vec<_>>()
            .join(separator)
    }
}

impl<C: Content> ContentText for Vec<C> {
    fn content_text(&self, separator: &str) -> String {
        self.as_slice().content_text(separator)
    }
}

impl ContentText for UserMessageContent {
    fn content_text(&self, separator: &str) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Blocks(blocks) => blocks.content_text(separator),
        }
    }
}

impl ContentText for SystemMessageContent {
    fn content_text(&self, separator: &str) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Blocks(blocks) => blocks.content_text(separator),
        }
    }
}

/// Extract and join text from message content. The separator defaults to `"\n"`.
pub fn content_text<C: ContentText + ?Sized>(content: &C, separator: Option<&str>) -> String {
    content.content_text(separator.unwrap_or("\n"))
}

/// Render a system message as a complete prompt: its content followed by its sections.
pub fn get_system_message_text(message: &SystemMessage) -> String {
    let mut parts = vec![content_text(&message.content, None)];
    for text in message
        .sections
        .iter()
        .flat_map(|sections| sections.values())
        .flatten()
    {
        parts.push(text.clone());
    }
    parts
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Render a later system message for APIs that accept system messages mid-conversation.
/// Section changes are framed by name so the model can relate them to the leading prompt.
/// This framing is request-time only and may change between versions.
pub fn render_system_message_update(message: &SystemMessage) -> String {
    let mut parts: Vec<String> = Vec::new();
    let text = content_text(&message.content, None);
    if !text.is_empty() {
        parts.push(text);
    }
    for (name, value) in message.sections.iter().flatten() {
        parts.push(match value {
            None => format!("Removed system prompt section \"{name}\"."),
            Some(value) => format!("Updated system prompt section \"{name}\":\n\n{value}"),
        });
    }
    parts.join("\n\n")
}

/// `text.slice(start, end)` as a string of its own, in UTF-16 code units. `end` defaults to the text's length.
pub fn owned_slice(text: &str, start: isize, end: Option<isize>) -> String {
    pi_js::utf16_slice(text, start, end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use indexmap::IndexMap;

    #[test]
    fn renders_system_messages() {
        let message = SystemMessage {
            content: SystemMessageContent::Text("base".to_owned()),
            sections: Some(IndexMap::from([
                ("a".to_owned(), Some("section a".to_owned())),
                ("b".to_owned(), None),
            ])),
            ..SystemMessage::default()
        };
        assert_eq!(get_system_message_text(&message), "base\n\nsection a");
        assert_eq!(
            render_system_message_update(&message),
            "base\n\nUpdated system prompt section \"a\":\n\nsection a\n\nRemoved system prompt section \"b\"."
        );
        assert_eq!(owned_slice("héllo", 1, Some(3)), "él");
    }
}
