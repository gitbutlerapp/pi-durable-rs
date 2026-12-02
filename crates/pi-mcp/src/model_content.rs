//! Port of packages/mcp/src/model-content.ts at upstream 0b251093e.
//!
//! The model-facing content of an MCP result as pi's coding agent shows it: text and images, embedded text resources
//! as text, binary resources saved where the model can read them, and resource links that name the tool reading them.
//!
//! Deviations:
//! - `Buffer.from(blob, "base64")` is `decode_base64`, which decodes as Node does: characters outside the base64 and
//!   base64url alphabets are skipped, decoding stops at the first `=`, and a partial last group keeps its whole
//!   bytes. `toString("utf8")` is `String::from_utf8_lossy`.
//! - `URL.canParse` and `new URL(uri).pathname` are the `url` crate's WHATWG parser and `Url::path`.

use futures::future::join_all;

use crate::output_limit::{McpOutputData, McpOutputSaver};
use crate::protocol::content::{
    CallToolResult, ContentBlock, LlmContent, ResourceContents, block_to_llm_content,
    to_llm_content,
};

/// How `to_mcp_model_content` handles what the model cannot read inline.
#[derive(Clone, Default)]
pub struct McpModelContentOptions {
    /// Saves binary resources other than images where the model can read them. Without it they are left out.
    pub save_output: Option<McpOutputSaver>,
    /// The tool that reads the server's resources, which resource links then name.
    pub read_resource_tool: Option<String>,
}

/// Model-facing content of `server`'s result, before the output limit (`limit_mcp_content`). A result without
/// content blocks becomes its structured content as JSON, as in `to_llm_content`.
pub async fn to_mcp_model_content(
    server: &str,
    result: &CallToolResult,
    options: &McpModelContentOptions,
) -> Vec<LlmContent> {
    let content = result.content();
    if content.is_empty() {
        return to_llm_content(result);
    }
    join_all(
        content
            .iter()
            .map(|block| block_to_content(server, block, options)),
    )
    .await
    .into_iter()
    .flatten()
    .collect()
}

/// `toLlmContent({ content: [block] })`, without writing the block to JSON and reading it back.
fn single_block(block: &ContentBlock) -> Vec<LlmContent> {
    Vec::from([block_to_llm_content(block)])
}

/// Model-facing content of one block of `server`'s result.
async fn block_to_content(
    server: &str,
    block: &ContentBlock,
    options: &McpModelContentOptions,
) -> Vec<LlmContent> {
    if let ContentBlock::ResourceLink(block) = block {
        let details: Vec<String> = [
            block
                .mime_type
                .clone()
                .filter(|mime_type| !mime_type.is_empty()),
            block.size.map(format_size),
        ]
        .into_iter()
        .flatten()
        .collect();
        let read = match &options.read_resource_tool {
            Some(tool) if !tool.is_empty() => {
                format!(". Read it with {tool} (server \"{server}\")")
            }
            Some(_) | None => String::new(),
        };
        let description = match &block.description {
            Some(description) if !description.is_empty() => format!(": {description}"),
            Some(_) | None => String::new(),
        };
        let details = if details.is_empty() {
            String::new()
        } else {
            format!(" ({})", details.join(", "))
        };
        let title = block.title.as_deref().unwrap_or(&block.name);
        return Vec::from([LlmContent::text(format!(
            "[Resource {} \"{title}\"{details}{description}{read}]",
            block.uri
        ))]);
    }
    if let ContentBlock::Resource(embedded) = block
        && let ResourceContents::Blob(resource) = &embedded.resource
        && !resource
            .mime_type
            .as_deref()
            .is_some_and(|mime_type| mime_type.starts_with("image/"))
    {
        let uri = &resource.uri;
        let mime_type = resource.mime_type.as_deref();
        let data = decode_base64(&resource.blob);
        if is_text_mime_type(mime_type) {
            return Vec::from([LlmContent::text(
                String::from_utf8_lossy(&data).into_owned(),
            )]);
        }
        let Some(save_output) = &options.save_output else {
            return single_block(block);
        };
        let kind = format!(
            "{}, {}",
            mime_type.unwrap_or("unknown type"),
            format_size(data.len() as f64)
        );
        return match save_output(McpOutputData::Bytes(data), extension_of(uri)).await {
            Ok(path) => Vec::from([LlmContent::text(format!(
                "[Binary resource {uri} ({kind}) saved to {path}]"
            ))]),
            Err(error) => Vec::from([LlmContent::text(format!(
                "[Binary resource {uri} ({kind}) could not be saved: {error}]"
            ))]),
        };
    }
    single_block(block)
}

/// A byte count as pi's coding agent shows sizes: `512B`, `2.0KB`, `1.5MB`.
fn format_size(bytes: f64) -> String {
    if bytes < 1024.0 {
        return format!("{}B", pi_js::number_to_string(bytes));
    }
    if bytes < 1024.0 * 1024.0 {
        return format!("{}KB", pi_js::number_to_fixed(bytes / 1024.0, 1));
    }
    format!("{}MB", pi_js::number_to_fixed(bytes / (1024.0 * 1024.0), 1))
}

/// Blobs of these types are shown as text.
fn is_text_mime_type(mime_type: Option<&str>) -> bool {
    let Some(mime_type) = mime_type.filter(|mime_type| !mime_type.is_empty()) else {
        return false;
    };
    let kind = pi_js::trim(mime_type.split(';').next().unwrap_or_default()).to_lowercase();
    kind.starts_with("text/")
        || kind == "application/json"
        || kind.ends_with("+json")
        || kind.ends_with("+xml")
}

/// File extension for a saved binary resource: the one its URI ends in, else `.bin`.
fn extension_of(uri: &str) -> String {
    let parsed = url::Url::parse(uri).ok();
    let path = parsed.as_ref().map_or(uri, url::Url::path);
    // `/\.[A-Za-z0-9]{1,8}$/`: a dot and 1 to 8 letters or digits at the end.
    let suffix = path.len()
        - path
            .bytes()
            .rev()
            .take_while(u8::is_ascii_alphanumeric)
            .count();
    let extension = &path[suffix..];
    if (1..=8).contains(&extension.len()) && path[..suffix].ends_with('.') {
        return format!(".{extension}");
    }
    ".bin".to_string()
}

/// `Buffer.from(text, "base64")`: Node's lenient decoder.
fn decode_base64(text: &str) -> Vec<u8> {
    let mut sextets = Vec::with_capacity(text.len());
    for byte in text.bytes() {
        let sextet = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' => break,
            _ => continue,
        };
        sextets.push(sextet);
    }
    let mut bytes = Vec::with_capacity(sextets.len() * 3 / 4);
    for group in sextets.chunks(4) {
        let mut word: u32 = 0;
        for (index, sextet) in group.iter().enumerate() {
            word |= u32::from(*sextet) << (18 - 6 * index);
        }
        let [_, first, second, third] = word.to_be_bytes();
        bytes.extend_from_slice(&[first, second, third][..group.len().saturating_sub(1)]);
    }
    bytes
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        McpModelContentOptions, decode_base64, extension_of, format_size, to_mcp_model_content,
    };
    use crate::protocol::content::{CallToolResult, LlmContent};

    #[test]
    fn keeps_the_text_of_a_block_whose_meta_nests_past_json_stringify() {
        let mut meta = json!([]);
        for _ in 0..pi_js::depth::MAX_DEPTH {
            meta = serde_json::Value::Array(vec![meta]);
        }
        let mut block = json!({ "type": "text", "text": "a", "_meta": {} });
        block["_meta"]
            .as_object_mut()
            .unwrap()
            .insert("deep".to_string(), meta);
        let mut result = json!({ "content": [] });
        result["content"].as_array_mut().unwrap().push(block);
        let result = CallToolResult::try_from(result).unwrap();
        let content = futures::executor::block_on(to_mcp_model_content(
            "s",
            &result,
            &McpModelContentOptions::default(),
        ));
        assert_eq!(content, Vec::from([LlmContent::text("a")]));
    }

    #[test]
    fn decodes_like_node() {
        assert_eq!(decode_base64("JVBERg=="), b"%PDF");
        assert_eq!(decode_base64("JVBE Rg"), b"%PDF");
        assert_eq!(decode_base64("AAAA"), [0, 0, 0]);
        assert_eq!(decode_base64("QQ=QQ"), b"A");
    }

    #[test]
    fn names_extensions_and_sizes() {
        assert_eq!(extension_of("file:///r/report.pdf"), ".pdf");
        assert_eq!(extension_of("docs://raw"), ".bin");
        assert_eq!(extension_of("x.abcdefghi"), ".bin");
        assert_eq!(format_size(2048.0), "2.0KB");
        assert_eq!(format_size(3.0), "3B");
    }
}
