//! Port of packages/ai/src/api/transform-messages.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream normalizes `null` or missing message content from untyped callers; deserializing a Rust message reads
//!   them as empty content already (types.rs).
//! - `replaceImagesWithPlaceholder` and `SplitErrorToolResult.content` are typed `TextContent[]`, but upstream pushes
//!   every block that is not an image, so a block of a type pi-ai does not model passes through. Rust returns
//!   `TextOrImageContent` blocks to keep such a block (`TextOrImageContent::Unknown`); the others are text.

use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::types::{
    AssistantContent, AssistantMessage, ImageContent, Message, Model, ModelInputModality,
    StopReason, TextContent, TextOrImageContent, ToolCall, ToolResultMessage, ToolResultRole,
    UserMessageContent,
};

const NON_VISION_USER_IMAGE_PLACEHOLDER: &str = "(image omitted: model does not support images)";
const NON_VISION_TOOL_IMAGE_PLACEHOLDER: &str =
    "(tool image omitted: model does not support images)";
const ERROR_TOOL_IMAGE_PLACEHOLDER: &str = "(image attached after the tool results)";

/// An error tool result split into a text-only result and the images to send after the tool results.
#[derive(Clone, Debug, PartialEq)]
pub struct SplitErrorToolResult {
    /// The result content with each run of images replaced by a note.
    pub content: Vec<TextOrImageContent>,
    /// Text naming the tool call, to send before `images`.
    pub caption: String,
    pub images: Vec<ImageContent>,
}

/// Split the images out of an error tool result, for APIs that reject images in error results
/// (Anthropic, and Claude on Bedrock). Send the returned content as the tool result and the caption and
/// images after all tool results of the turn, in the same user message. Returns undefined for results
/// that need no split (#10794).
pub fn split_error_tool_result_images(msg: &ToolResultMessage) -> Option<SplitErrorToolResult> {
    if !msg.is_error {
        return None;
    }
    let images: Vec<ImageContent> = msg
        .content
        .iter()
        .filter_map(|block| match block {
            TextOrImageContent::Image(image) => Some(image.clone()),
            TextOrImageContent::Text(_) | TextOrImageContent::Unknown(_) => None,
        })
        .collect();
    if images.is_empty() {
        return None;
    }
    Some(SplitErrorToolResult {
        content: replace_images_with_placeholder(&msg.content, ERROR_TOOL_IMAGE_PLACEHOLDER),
        caption: format!(
            "Images from the error result of tool call {} ({}):",
            msg.tool_call_id, msg.tool_name
        ),
        images,
    })
}

fn replace_images_with_placeholder(
    content: &[TextOrImageContent],
    placeholder: &str,
) -> Vec<TextOrImageContent> {
    let mut result = Vec::new();
    let mut previous_was_placeholder = false;

    for block in content {
        match block {
            TextOrImageContent::Image(_) => {
                if !previous_was_placeholder {
                    result.push(TextOrImageContent::Text(TextContent::new(placeholder)));
                }
                previous_was_placeholder = true;
            }
            TextOrImageContent::Text(text) => {
                result.push(block.clone());
                previous_was_placeholder = text.text == placeholder;
            }
            // `result.push(block)`: a block of another type passes through, and `block.text === placeholder` holds
            // only for a string `text`.
            TextOrImageContent::Unknown(unknown) => {
                result.push(block.clone());
                previous_was_placeholder =
                    unknown.get("text").and_then(serde_json::Value::as_str) == Some(placeholder);
            }
        }
    }

    result
}

fn downgrade_unsupported_images(messages: Vec<Message>, model: &Model) -> Vec<Message> {
    if model.input.contains(&ModelInputModality::Image) {
        return messages;
    }

    messages
        .into_iter()
        .map(|msg| match msg {
            Message::User(mut msg) => {
                if let UserMessageContent::Blocks(blocks) = &msg.content {
                    msg.content = UserMessageContent::Blocks(replace_images_with_placeholder(
                        blocks,
                        NON_VISION_USER_IMAGE_PLACEHOLDER,
                    ));
                }
                Message::User(msg)
            }
            Message::ToolResult(mut msg) => {
                msg.content = replace_images_with_placeholder(
                    &msg.content,
                    NON_VISION_TOOL_IMAGE_PLACEHOLDER,
                );
                Message::ToolResult(msg)
            }
            msg => msg,
        })
        .collect()
}

/// `normalizeToolCallId`: maps a tool call id of another model's message to one `model` accepts.
pub type NormalizeToolCallId<'a> = &'a dyn Fn(&str, &Model, &AssistantMessage) -> String;

/// Normalize tool call ID for cross-provider compatibility.
/// OpenAI Responses API generates IDs that are 450+ chars with special characters like `|`.
/// Anthropic APIs require IDs matching ^[a-zA-Z0-9_-]+$ (max 64 chars).
pub fn transform_messages(
    messages: &[Message],
    model: &Model,
    normalize_tool_call_id: Option<NormalizeToolCallId<'_>>,
) -> Vec<Message> {
    // Build a map of original tool call IDs to normalized IDs
    let mut tool_call_id_map: HashMap<String, String> = HashMap::new();
    // Normalize null/undefined content from untyped callers (custom tools, hand-built
    // histories, old session files) so downstream code can rely on the type contract.
    // In Rust, deserializing a message does this already (types.rs).
    let image_aware_messages = downgrade_unsupported_images(messages.to_vec(), model);

    // First pass: transform messages (unsupported image downgrade, thinking blocks, tool call ID normalization)
    let transformed: Vec<Message> = image_aware_messages
        .into_iter()
        .map(|msg| match msg {
            // System and user messages pass through unchanged
            Message::System(_) | Message::User(_) => msg,
            // Handle toolResult messages - normalize toolCallId if we have a mapping
            Message::ToolResult(mut msg) => {
                if let Some(normalized_id) = tool_call_id_map.get(&msg.tool_call_id)
                    && !normalized_id.is_empty()
                    && *normalized_id != msg.tool_call_id
                {
                    msg.tool_call_id = normalized_id.clone();
                }
                Message::ToolResult(msg)
            }
            // Assistant messages need transformation check
            Message::Assistant(assistant_msg) => {
                let is_same_model = assistant_msg.provider == model.provider
                    && assistant_msg.api == model.api
                    && assistant_msg.model == model.id;

                let transformed_content = assistant_msg
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        AssistantContent::Thinking(thinking) => {
                            // Thinking from another model is dropped. Signatures and encrypted reasoning are
                            // only valid for the model that produced them, and sending readable thinking as
                            // plain text makes the new model treat it as part of the visible reply.
                            if !is_same_model {
                                return None;
                            }
                            // Keep redacted and signed blocks even if the thinking text is empty
                            // (OpenAI encrypted reasoning); they are needed for replay.
                            if thinking.redacted == Some(true)
                                || thinking
                                    .thinking_signature
                                    .as_deref()
                                    .is_some_and(|signature| !signature.is_empty())
                            {
                                return Some(block.clone());
                            }
                            if pi_js::trim(&thinking.thinking).is_empty() {
                                return None;
                            }
                            Some(block.clone())
                        }
                        AssistantContent::Text(text) => {
                            if is_same_model {
                                return Some(block.clone());
                            }
                            Some(AssistantContent::Text(TextContent::new(text.text.clone())))
                        }
                        AssistantContent::ToolCall(tool_call) => {
                            let mut normalized_tool_call = tool_call.clone();

                            if !is_same_model
                                && tool_call
                                    .thought_signature
                                    .as_deref()
                                    .is_some_and(|signature| !signature.is_empty())
                            {
                                normalized_tool_call.thought_signature = None;
                            }

                            if !is_same_model
                                && let Some(normalize_tool_call_id) = normalize_tool_call_id
                            {
                                let normalized_id =
                                    normalize_tool_call_id(&tool_call.id, model, &assistant_msg);
                                if normalized_id != tool_call.id {
                                    tool_call_id_map
                                        .insert(tool_call.id.clone(), normalized_id.clone());
                                    normalized_tool_call.id = normalized_id;
                                }
                            }

                            Some(AssistantContent::ToolCall(normalized_tool_call))
                        }
                        AssistantContent::Unknown(_) => Some(block.clone()),
                    })
                    .collect();

                Message::Assistant(AssistantMessage {
                    content: transformed_content,
                    ..assistant_msg
                })
            }
        })
        .collect();

    // Second pass: insert synthetic empty tool results for orphaned tool calls
    // This preserves thinking signatures and satisfies API requirements
    let mut result: Vec<Message> = Vec::new();
    let mut pending_tool_calls: Vec<ToolCall> = Vec::new();
    let mut existing_tool_result_ids: HashSet<String> = HashSet::new();
    // System messages are transparent to tool-call accounting: one that lands between a tool
    // call and its results is held back and emitted after the results (synthetic ones
    // included), so it never causes a duplicate result for a call that is answered later.
    let mut held_system_messages: Vec<Message> = Vec::new();
    let close_pending_tool_calls =
        |result: &mut Vec<Message>,
         pending_tool_calls: &mut Vec<ToolCall>,
         existing_tool_result_ids: &mut HashSet<String>,
         held_system_messages: &mut Vec<Message>| {
            if !pending_tool_calls.is_empty() {
                for tc in pending_tool_calls.iter() {
                    if !existing_tool_result_ids.contains(&tc.id) {
                        result.push(Message::ToolResult(ToolResultMessage {
                            role: ToolResultRole::ToolResult,
                            tool_call_id: tc.id.clone(),
                            tool_name: tc.name.clone(),
                            content: vec![TextOrImageContent::Text(TextContent::new(
                                "No result provided",
                            ))],
                            is_error: true,
                            timestamp: now_ms(),
                            ..ToolResultMessage::default()
                        }));
                    }
                }
                pending_tool_calls.clear();
                existing_tool_result_ids.clear();
            }
            result.append(held_system_messages);
        };

    for msg in transformed {
        match msg {
            Message::Assistant(assistant_msg) => {
                // If we have pending orphaned tool calls from a previous assistant, insert synthetic results now
                close_pending_tool_calls(
                    &mut result,
                    &mut pending_tool_calls,
                    &mut existing_tool_result_ids,
                    &mut held_system_messages,
                );

                // Skip errored/aborted assistant messages entirely.
                // These are incomplete turns that shouldn't be replayed:
                // - May have partial content (reasoning without message, incomplete tool calls)
                // - Replaying them can cause API errors (e.g., OpenAI "reasoning without following item")
                // - The model should retry from the last valid state
                if matches!(
                    assistant_msg.stop_reason,
                    StopReason::Error | StopReason::Aborted
                ) {
                    continue;
                }

                // Track tool calls from this assistant message
                let tool_calls: Vec<ToolCall> = assistant_msg
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        AssistantContent::ToolCall(tool_call) => Some(tool_call.clone()),
                        _ => None,
                    })
                    .collect();
                if !tool_calls.is_empty() {
                    pending_tool_calls = tool_calls;
                    existing_tool_result_ids = HashSet::new();
                }

                result.push(Message::Assistant(assistant_msg));
            }
            Message::ToolResult(msg) => {
                existing_tool_result_ids.insert(msg.tool_call_id.clone());
                result.push(Message::ToolResult(msg));
            }
            Message::System(msg) => {
                if !pending_tool_calls.is_empty() {
                    held_system_messages.push(Message::System(msg));
                } else {
                    result.push(Message::System(msg));
                }
            }
            Message::User(msg) => {
                // A new user turn interrupts tool flow - insert synthetic results for orphaned calls
                close_pending_tool_calls(
                    &mut result,
                    &mut pending_tool_calls,
                    &mut existing_tool_result_ids,
                    &mut held_system_messages,
                );
                result.push(Message::User(msg));
            }
        }
    }

    // If the conversation ends with unresolved tool calls, synthesize results now.
    close_pending_tool_calls(
        &mut result,
        &mut pending_tool_calls,
        &mut existing_tool_result_ids,
        &mut held_system_messages,
    );

    result
}

/// `Date.now()`.
fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as f64)
        .unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn splits_images_out_of_error_tool_results() {
        let result: ToolResultMessage = serde_json::from_value(json!({
            "role": "toolResult",
            "toolCallId": "call_1",
            "toolName": "screenshot",
            "content": [
                { "type": "text", "text": "failed" },
                { "type": "image", "data": "AAAA", "mimeType": "image/png" },
                { "type": "image", "data": "BBBB", "mimeType": "image/png" },
            ],
            "isError": true,
            "timestamp": 1,
        }))
        .unwrap();
        let split = split_error_tool_result_images(&result).unwrap();
        assert_eq!(
            split.content,
            [
                TextOrImageContent::Text(TextContent::new("failed")),
                TextOrImageContent::Text(TextContent::new(ERROR_TOOL_IMAGE_PLACEHOLDER))
            ]
        );
        assert_eq!(
            split.caption,
            "Images from the error result of tool call call_1 (screenshot):"
        );
        assert_eq!(split.images.len(), 2);

        let ok = ToolResultMessage {
            is_error: false,
            ..result
        };
        assert_eq!(split_error_tool_result_images(&ok), None);
    }

    /// A block of a type pi-ai does not model, such as the agent app's `file` attachment, passes through
    /// `transformMessages` as upstream passes it: kept in user and tool result content when images are downgraded,
    /// and kept in assistant content from another model. The output is upstream's byte for byte, up to the
    /// timestamps of synthetic tool results, which this case has none of.
    #[test]
    fn blocks_of_unknown_types_pass_through_as_upstream() {
        let file = json!({
            "type": "file", "file": "594f5228.csv", "name": "Visa.csv", "mimeType": "text/csv", "size": 83080,
            "number": 1,
        });
        let usage = json!({
            "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        });
        let messages = json!([
            {
                "role": "user",
                "content": [
                    { "type": "text", "text": "see" },
                    file,
                    { "type": "image", "data": "AA", "mimeType": "image/png" },
                    { "type": "image", "data": "BB", "mimeType": "image/png" },
                ],
                "timestamp": 1,
            },
            {
                "role": "assistant",
                "content": [
                    { "type": "serverToolUse", "id": "s1", "input": {} },
                    { "type": "toolCall", "id": "c1", "name": "read", "arguments": {} },
                ],
                "api": "other", "provider": "other", "model": "o", "usage": usage, "stopReason": "toolUse",
                "timestamp": 2,
            },
            {
                "role": "toolResult", "toolCallId": "c1", "toolName": "read",
                "content": [{ "type": "image", "data": "AA", "mimeType": "image/png" }, file],
                "isError": true, "timestamp": 3,
            },
        ]);
        let oracle = pi_oracle::Oracle::shared();
        for input in [json!(["text"]), json!(["text", "image"])] {
            let model = json!({
                "id": "m", "name": "M", "api": "faux", "provider": "faux", "baseUrl": "http://localhost",
                "reasoning": false, "input": input,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                "contextWindow": 1000, "maxTokens": 100,
            });
            let expected = oracle
                .call(
                    "packages/ai/dist/api/transform-messages.js",
                    "transformMessages",
                    &[messages.clone(), model.clone()],
                )
                .unwrap();
            let typed: Vec<Message> = serde_json::from_value(messages.clone()).unwrap();
            let model: Model = serde_json::from_value(model).unwrap();
            assert_eq!(
                pi_js::to_string(&transform_messages(&typed, &model, None)).unwrap(),
                pi_js::stringify(&expected),
                "{input}"
            );
        }
        let typed: Message = serde_json::from_value(messages[2].clone()).unwrap();
        let Message::ToolResult(result) = typed else {
            unreachable!()
        };
        let expected = oracle
            .call(
                "packages/ai/dist/api/transform-messages.js",
                "splitErrorToolResultImages",
                &[messages[2].clone()],
            )
            .unwrap();
        let split = split_error_tool_result_images(&result).unwrap();
        assert_eq!(
            pi_js::to_string(&split.content).unwrap(),
            pi_js::stringify(&expected["content"])
        );
    }
}
