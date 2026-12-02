//! Port of packages/mcp/src/protocol/content.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `ContentBlock` is an enum tagged by `type`. A block of another type, or one whose fields do not match its
//!   type, reads as `ContentBlock::Unsupported` with its JSON, which `to_llm_content` reports as upstream's
//!   `default` branch does.
//! - `TextResourceContents | BlobResourceContents` is `ResourceContents`: a resource with `text` is a text resource,
//!   as upstream's `"text" in resource` decides.
//! - `structuredContent?: unknown` is `Option<Value>`: `None` is a missing field, `Some(Value::Null)` is `null`.
//! - `toLlmContent` takes the whole `CallToolResult` (upstream's `Pick` of `content` and `structuredContent`).

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::protocol::jsonrpc::js_string;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    User,
    Assistant,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContentAnnotations {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<Vec<Role>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TextContent {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<ContentAnnotations>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageContent {
    pub data: String,
    pub mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<ContentAnnotations>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AudioContent {
    pub data: String,
    pub mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<ContentAnnotations>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceLinkContent {
    pub uri: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<ContentAnnotations>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextResourceContents {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    pub text: String,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobResourceContents {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    pub blob: String,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Map<String, Value>>,
}

/// `TextResourceContents | BlobResourceContents`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ResourceContents {
    Text(TextResourceContents),
    Blob(BlobResourceContents),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EmbeddedResourceContent {
    pub resource: ResourceContents,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<ContentAnnotations>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ContentBlock {
    #[serde(rename = "text")]
    Text(TextContent),
    #[serde(rename = "image")]
    Image(ImageContent),
    #[serde(rename = "audio")]
    Audio(AudioContent),
    #[serde(rename = "resource_link")]
    ResourceLink(ResourceLinkContent),
    #[serde(rename = "resource")]
    Resource(EmbeddedResourceContent),
    /// A block this client does not know (wire input), as it was sent.
    #[serde(untagged)]
    Unsupported(Value),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CallToolResult {
    #[serde(default)]
    pub content: Vec<ContentBlock>,
    /// Any JSON value, including arrays and `null` (MCP 2026-07-28; earlier revisions allowed only objects).
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub structured_content: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Map<String, Value>>,
}

/// For `field?: unknown`: a present `null` is `Some(Value::Null)`, a missing field `None`.
fn deserialize_some<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

/// Tool result content in the shape LLM APIs accept: text and base64 images. Matches the
/// `TextContent` and `ImageContent` types of `@earendil-works/pi-ai`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum LlmContent {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "image", rename_all = "camelCase")]
    Image { data: String, mime_type: String },
}

impl LlmContent {
    pub fn text(text: impl Into<String>) -> LlmContent {
        LlmContent::Text { text: text.into() }
    }

    pub fn image(data: impl Into<String>, mime_type: impl Into<String>) -> LlmContent {
        LlmContent::Image {
            data: data.into(),
            mime_type: mime_type.into(),
        }
    }
}

fn block_to_llm_content(block: &ContentBlock) -> LlmContent {
    match block {
        ContentBlock::Text(block) => LlmContent::text(block.text.clone()),
        ContentBlock::Image(block) => {
            LlmContent::image(block.data.clone(), block.mime_type.clone())
        }
        ContentBlock::Audio(block) => {
            LlmContent::text(format!("[audio {} omitted]", block.mime_type))
        }
        ContentBlock::ResourceLink(block) => {
            LlmContent::text(format!("{}: {}", block.name, block.uri))
        }
        ContentBlock::Resource(block) => match &block.resource {
            ResourceContents::Text(resource) => LlmContent::text(resource.text.clone()),
            ResourceContents::Blob(resource) => match &resource.mime_type {
                Some(mime_type) if mime_type.starts_with("image/") => {
                    LlmContent::image(resource.blob.clone(), mime_type.clone())
                }
                Some(_) | None => LlmContent::text(format!(
                    "[binary resource {} ({}) omitted]",
                    resource.uri,
                    resource.mime_type.as_deref().unwrap_or("unknown type")
                )),
            },
        },
        ContentBlock::Unsupported(block) => LlmContent::text(format!(
            "[unsupported MCP content {}]",
            block
                .get("type")
                .map_or_else(|| "undefined".to_string(), js_string)
        )),
    }
}

/// Convert a tool result to text and image content for a model. Text and images pass through,
/// embedded text resources become text, embedded image resources become images, and other blocks
/// (audio, resource links, binary resources) become a short text placeholder. A result without
/// content blocks but with `structuredContent` becomes its JSON, since servers should, but do not
/// always, mirror structured results as text.
pub fn to_llm_content(result: &CallToolResult) -> Vec<LlmContent> {
    let mut content: Vec<LlmContent> = result.content.iter().map(block_to_llm_content).collect();
    if content.is_empty()
        && let Some(structured_content) = &result.structured_content
    {
        content.push(LlmContent::text(pi_js::stringify_pretty(
            structured_content,
            2,
        )));
    }
    content
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{CallToolResult, ContentBlock, LlmContent, to_llm_content};

    #[test]
    fn reads_unknown_blocks_as_unsupported() {
        let result: CallToolResult = serde_json::from_value(json!({
            "content": [{ "type": "video", "url": "x" }, { "type": "text", "text": "a" }],
            "structuredContent": null,
        }))
        .unwrap();
        assert!(matches!(result.content[0], ContentBlock::Unsupported(_)));
        assert_eq!(result.structured_content, Some(serde_json::Value::Null));
        assert_eq!(
            to_llm_content(&result),
            Vec::from([
                LlmContent::text("[unsupported MCP content video]"),
                LlmContent::text("a")
            ])
        );
    }
}
