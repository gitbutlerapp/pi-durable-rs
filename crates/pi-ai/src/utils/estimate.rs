//! Port of packages/ai/src/utils/estimate.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Character counts are UTF-16 code units, as JavaScript's `.length` counts them.
//! - `string | Array<TextContent | ImageContent>` is the `TextAndImageContent` trait, implemented for strings, block
//!   slices and `UserMessageContent`. `TranscriptContext | readonly Message[]` is the `ContextMessages` trait.
//! - `safeJsonStringify` writes with `pi_js::to_string`; Rust values always serialize, so `"[unserializable]"` only
//!   stands for a serializer error.

use serde::Serialize;

use pi_js::utf16_len;

use crate::types::{
    AssistantContent, Message, StopReason, TextOrImageContent, TranscriptContext, Usage,
    UserMessageContent,
};
use crate::utils::text::get_system_message_text;

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextUsageEstimate {
    /// Estimated total context tokens.
    pub tokens: f64,
    /// Tokens reported by the most recent applicable assistant usage block.
    pub usage_tokens: f64,
    /// Estimated tokens after the most recent applicable assistant usage block.
    pub trailing_tokens: f64,
    /// Index of the applicable message that provided usage, or null when none exists.
    pub last_usage_index: Option<usize>,
}

const CHARS_PER_TOKEN: f64 = 3.5;
const ESTIMATED_IMAGE_CHARS: f64 = 4800.0;

pub fn calculate_context_tokens(usage: &Usage) -> f64 {
    // `usage.totalTokens || ...`: 0 and NaN fall through.
    if usage.total_tokens != 0.0 && !usage.total_tokens.is_nan() {
        return usage.total_tokens;
    }
    usage.input + usage.output + usage.cache_read + usage.cache_write
}

fn safe_json_stringify<T: Serialize + ?Sized>(value: &T) -> String {
    pi_js::to_string(value).unwrap_or_else(|_| "[unserializable]".to_owned())
}

/// `string | Array<TextContent | ImageContent>`.
pub trait TextAndImageContent {
    /// The estimated characters of the content: text length, and a fixed size per image.
    fn estimated_chars(&self) -> f64;
}

impl TextAndImageContent for str {
    fn estimated_chars(&self) -> f64 {
        utf16_len(self) as f64
    }
}

impl TextAndImageContent for String {
    fn estimated_chars(&self) -> f64 {
        self.as_str().estimated_chars()
    }
}

impl TextAndImageContent for [TextOrImageContent] {
    fn estimated_chars(&self) -> f64 {
        let mut chars = 0.0;
        for block in self {
            chars += match block {
                TextOrImageContent::Text(block) => utf16_len(&block.text) as f64,
                // `block.type === "text" ? ... : ESTIMATED_IMAGE_CHARS`: a block of another type counts as an image.
                TextOrImageContent::Image(_) | TextOrImageContent::Unknown(_) => {
                    ESTIMATED_IMAGE_CHARS
                }
            };
        }
        chars
    }
}

impl TextAndImageContent for Vec<TextOrImageContent> {
    fn estimated_chars(&self) -> f64 {
        self.as_slice().estimated_chars()
    }
}

impl TextAndImageContent for UserMessageContent {
    fn estimated_chars(&self) -> f64 {
        match self {
            Self::Text(text) => text.estimated_chars(),
            Self::Blocks(blocks) => blocks.estimated_chars(),
        }
    }
}

fn estimate_text_and_image_content_chars<C: TextAndImageContent + ?Sized>(content: &C) -> f64 {
    content.estimated_chars()
}

pub fn estimate_text_tokens(text: &str) -> f64 {
    (utf16_len(text) as f64 / CHARS_PER_TOKEN).ceil()
}

pub fn estimate_text_and_image_content_tokens<C: TextAndImageContent + ?Sized>(content: &C) -> f64 {
    (estimate_text_and_image_content_chars(content) / CHARS_PER_TOKEN).ceil()
}

pub fn estimate_message_tokens(message: &Message) -> f64 {
    let mut chars = 0.0;

    let assistant = match message {
        Message::System(message) => {
            return estimate_text_tokens(&get_system_message_text(message))
                + estimate_tools_tokens(message.tools_added.as_deref())
                + estimate_tools_tokens(message.tools_removed.as_deref());
        }
        Message::User(message) => return estimate_text_and_image_content_tokens(&message.content),
        Message::ToolResult(message) => {
            return estimate_text_and_image_content_tokens(&message.content);
        }
        Message::Assistant(message) => message,
    };

    for block in &assistant.content {
        match block {
            AssistantContent::Text(block) => chars += utf16_len(&block.text) as f64,
            AssistantContent::Thinking(block) => chars += utf16_len(&block.thinking) as f64,
            AssistantContent::ToolCall(block) => {
                chars += (utf16_len(&block.name)
                    + utf16_len(&safe_json_stringify(&block.arguments)))
                    as f64;
            }
            // The `else` branch: a block of another type counts as a tool call.
            AssistantContent::Unknown(block) => chars += unknown_block_tool_call_chars(block),
        }
    }
    (chars / CHARS_PER_TOKEN).ceil()
}

/// `block.name.length + safeJsonStringify(block.arguments).length` for an assistant block of a type the port does not
/// model. A missing `arguments` stringifies as `"undefined"`. A `name` without a length (a number, an object) makes
/// the sum NaN, as in JavaScript; a missing or null `name`, where JavaScript throws a TypeError, gives NaN too.
fn unknown_block_tool_call_chars(block: &serde_json::Value) -> f64 {
    let name = match block.get("name") {
        Some(serde_json::Value::String(name)) => utf16_len(name) as f64,
        Some(serde_json::Value::Array(items)) => items.len() as f64,
        _ => f64::NAN,
    };
    let arguments = match block.get("arguments") {
        Some(arguments) => utf16_len(&safe_json_stringify(arguments)),
        None => utf16_len("undefined"),
    };
    name + arguments as f64
}

fn get_last_assistant_usage_info(messages: &[Message]) -> Option<(&Usage, usize)> {
    let mut latest_prefix_timestamp = f64::NEG_INFINITY;
    let mut usage_info = None;

    for (i, message) in messages.iter().enumerate() {
        if let Message::Assistant(assistant) = message {
            // A newer prefix message was inserted after this response (for example, a
            // compaction summary), so its usage cannot describe the current prefix.
            let usage_applies_to_prefix = assistant.timestamp >= latest_prefix_timestamp;
            if usage_applies_to_prefix
                && assistant.stop_reason != StopReason::Aborted
                && assistant.stop_reason != StopReason::Error
                && calculate_context_tokens(&assistant.usage) > 0.0
            {
                usage_info = Some((&assistant.usage, i));
            }
        }
        // `Math.max`: a NaN timestamp makes every later comparison false.
        latest_prefix_timestamp = js_max(latest_prefix_timestamp, message_timestamp(message));
    }

    usage_info
}

fn js_max(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        f64::NAN
    } else {
        a.max(b)
    }
}

fn message_timestamp(message: &Message) -> f64 {
    match message {
        Message::System(message) => message.timestamp,
        Message::User(message) => message.timestamp,
        Message::Assistant(message) => message.timestamp,
        Message::ToolResult(message) => message.timestamp,
    }
}

/// `TranscriptContext | readonly Message[]`.
pub trait ContextMessages {
    fn context_messages(&self) -> &[Message];
}

impl ContextMessages for TranscriptContext {
    fn context_messages(&self) -> &[Message] {
        &self.messages
    }
}

impl ContextMessages for [Message] {
    fn context_messages(&self) -> &[Message] {
        self
    }
}

impl ContextMessages for Vec<Message> {
    fn context_messages(&self) -> &[Message] {
        self
    }
}

pub fn estimate_context_tokens<C: ContextMessages + ?Sized>(context: &C) -> ContextUsageEstimate {
    let messages = context.context_messages();
    if let Some((usage, index)) = get_last_assistant_usage_info(messages) {
        let usage_tokens = calculate_context_tokens(usage);
        let mut trailing_tokens = 0.0;
        for message in &messages[index + 1..] {
            trailing_tokens += estimate_message_tokens(message);
        }
        return ContextUsageEstimate {
            tokens: usage_tokens + trailing_tokens,
            usage_tokens,
            trailing_tokens,
            last_usage_index: Some(index),
        };
    }

    let mut tokens = 0.0;
    for message in messages {
        tokens += estimate_message_tokens(message);
    }
    ContextUsageEstimate {
        tokens,
        usage_tokens: 0.0,
        trailing_tokens: tokens,
        last_usage_index: None,
    }
}

fn estimate_tools_tokens<T: Serialize>(tools: Option<&[T]>) -> f64 {
    match tools {
        Some(tools) if !tools.is_empty() => estimate_text_tokens(&safe_json_stringify(tools)),
        _ => 0.0,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    const MODULE: &str = "packages/ai/dist/utils/estimate.js";

    fn usage(total_tokens: f64) -> Value {
        json!({
            "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": total_tokens,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        })
    }

    /// Blocks of types pi-ai does not model, such as the agent app's `file` attachments, count as upstream's `if`s
    /// count them: a user or tool result block as an image, an assistant block as a tool call.
    #[test]
    fn blocks_of_unknown_types_estimate_as_upstream() {
        let file = json!({
            "type": "file", "file": "594f5228.csv", "name": "Visa.csv", "mimeType": "text/csv", "size": 83080,
            "number": 1,
        });
        let messages = json!([
            { "role": "user", "content": [{ "type": "text", "text": "see the file" }, file], "timestamp": 1 },
            {
                "role": "assistant",
                "content": [
                    { "type": "serverToolUse", "name": "web_search", "arguments": { "q": "visa" } },
                    { "type": "serverToolUse", "name": "web_search" },
                    { "type": "text", "text": "done" },
                ],
                "api": "faux", "provider": "faux", "model": "m", "usage": usage(10.0), "stopReason": "stop",
                "timestamp": 2,
            },
            {
                "role": "toolResult", "toolCallId": "c1", "toolName": "read", "content": [file],
                "isError": false, "timestamp": 3,
            },
            { "role": "user", "content": [file, file], "timestamp": 4 },
        ]);
        let oracle = pi_oracle::Oracle::shared();
        let typed: Vec<Message> = serde_json::from_value(messages.clone()).unwrap();
        for (message, value) in typed.iter().zip(messages.as_array().unwrap()) {
            let expected = oracle
                .call(MODULE, "estimateMessageTokens", std::slice::from_ref(value))
                .unwrap();
            assert_eq!(
                Some(estimate_message_tokens(message)),
                expected.as_f64(),
                "{value}"
            );
        }
        let expected = oracle
            .call(MODULE, "estimateContextTokens", &[messages])
            .unwrap();
        assert_eq!(
            pi_js::to_string(&estimate_context_tokens(&typed)).unwrap(),
            pi_js::stringify(&expected)
        );
    }

    /// An assistant block of an unknown type without a `name`: upstream's `block.name.length` throws a TypeError,
    /// Rust counts NaN (estimate_message_tokens's docs).
    #[test]
    fn an_unknown_assistant_block_without_a_name_throws_upstream_and_is_nan_here() {
        let message = json!({
            "role": "assistant", "content": [{ "type": "redacted", "data": "x" }], "api": "faux",
            "provider": "faux", "model": "m", "usage": usage(0.0), "stopReason": "stop", "timestamp": 1,
        });
        let oracle = pi_oracle::Oracle::shared();
        let thrown = oracle
            .call(
                MODULE,
                "estimateMessageTokens",
                std::slice::from_ref(&message),
            )
            .unwrap_err();
        assert!(thrown.to_string().contains("reading 'length'"), "{thrown}");
        let typed: Message = serde_json::from_value(message).unwrap();
        assert!(estimate_message_tokens(&typed).is_nan());
    }
}
