//! Port of packages/mcp/src/output-limit.ts at upstream 0b251093e.
//!
//! The size limit of the model-facing text of MCP results. Longer text keeps its start and end with the
//! middle cut out, like Codex does, and the caller may save the full text where the model can read it.
//!
//! Deviations:
//! - `McpOutputSaver` is a shared async closure; `string | Uint8Array` is `McpOutputData`, and a thrown error is
//!   the boxed error it returns, whose `to_string()` is upstream's `error.message`.
//! - `limitMcpContent` takes the content by value and returns it unchanged when it fits, the Rust form of
//!   returning the same array.

use std::sync::Arc;

use futures::future::BoxFuture;

use crate::protocol::content::LlmContent;

/// Model-facing text of an MCP result beyond this is cut in the middle.
pub const MCP_OUTPUT_MAX_BYTES: usize = 20 * 1024;

/// What an `McpOutputSaver` saves: text, or the bytes of a binary resource.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpOutputData {
    Text(String),
    Bytes(Vec<u8>),
}

/// Why an `McpOutputSaver` could not save; its message is shown to the model.
pub type McpOutputSaveError = Box<dyn std::error::Error + Send + Sync>;

/// Saves data the model cannot get in full, such as the full text of a truncated result, and returns
/// where it was saved (a path the model can read). `extension` includes the dot, for example `.txt`.
pub type McpOutputSaver = Arc<
    dyn Fn(McpOutputData, String) -> BoxFuture<'static, Result<String, McpOutputSaveError>>
        + Send
        + Sync,
>;

/// Model-facing content within the limit, and where the full text went when it was saved.
#[derive(Clone, Debug, PartialEq)]
pub struct LimitedMcpContent {
    pub content: Vec<LlmContent>,
    pub full_output_path: Option<String>,
}

/// Keep model-facing text within `MCP_OUTPUT_MAX_BYTES`. Longer text becomes one text block in
/// Codex's truncation format, followed by the path of the file with the full text when `save_output`
/// is given; images follow it. Content within the limit is returned as it is.
pub async fn limit_mcp_content(
    content: Vec<LlmContent>,
    save_output: Option<&McpOutputSaver>,
) -> LimitedMcpContent {
    let combined = content
        .iter()
        .filter_map(|block| match block {
            LlmContent::Text { text } => Some(text.as_str()),
            LlmContent::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    let Some(truncation) = truncate_middle(&combined, MCP_OUTPUT_MAX_BYTES) else {
        return LimitedMcpContent {
            content,
            full_output_path: None,
        };
    };
    let mut full_output_path = None;
    let mut location = String::new();
    if let Some(save_output) = save_output {
        match save_output(McpOutputData::Text(combined.clone()), ".txt".to_string()).await {
            Ok(path) => {
                location = format!("\n\n[Full output: {path} (read it with offset/limit)]");
                full_output_path = Some(path);
            }
            Err(error) => {
                location = format!("\n\n[Could not save the full output: {error}]");
            }
        }
    }
    let tokens = truncation.total_bytes.div_ceil(4);
    let text = format!(
        "Warning: truncated output (original token count: {tokens})\nTotal output lines: {}\n\n{}{location}",
        truncation.total_lines, truncation.content
    );
    let mut limited = Vec::from([LlmContent::Text { text }]);
    limited.extend(
        content
            .into_iter()
            .filter(|block| matches!(block, LlmContent::Image { .. })),
    );
    // `...(fullOutputPath ? { fullOutputPath } : {})`: an empty path counts as none.
    LimitedMcpContent {
        content: limited,
        full_output_path: full_output_path.filter(|path| !path.is_empty()),
    }
}

/// Text cut in the middle, with the size of the whole text.
struct MiddleTruncation {
    /// The start and the end of the text with a `…N chars truncated…` marker between them.
    content: String,
    total_bytes: usize,
    total_lines: usize,
}

/// Keep the start and the end of `text`, half of `max_bytes` each, and replace the middle with a
/// `…N chars truncated…` marker. Cuts only at character boundaries. `None` when `text` fits.
fn truncate_middle(text: &str, max_bytes: usize) -> Option<MiddleTruncation> {
    let length = text.len();
    if length <= max_bytes {
        return None;
    }
    let mut head_end = max_bytes / 2;
    while head_end > 0 && !text.is_char_boundary(head_end) {
        head_end -= 1;
    }
    let mut tail_start = length - (max_bytes - max_bytes / 2);
    while tail_start < length && !text.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    let head = &text[..head_end];
    let tail = &text[tail_start..];
    let removed_chars = text[head_end..tail_start].chars().count();
    // A final newline ends the last line instead of starting another.
    let lines = text.split('\n').count() - usize::from(text.ends_with('\n'));
    Some(MiddleTruncation {
        content: format!("{head}…{removed_chars} chars truncated…{tail}"),
        total_bytes: length,
        total_lines: lines,
    })
}

#[cfg(test)]
mod tests {
    use super::truncate_middle;

    #[test]
    fn leaves_short_text_alone() {
        assert!(truncate_middle("abc", 3).is_none());
        let cut = truncate_middle("abcdef\n", 4).unwrap();
        assert_eq!(cut.content, "ab…3 chars truncated…f\n");
        assert_eq!(cut.total_lines, 1);
    }
}
