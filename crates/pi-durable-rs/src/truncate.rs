//! Shared truncation utilities for tool outputs.
//!
//! Truncation is based on two independent limits, whichever is hit first wins:
//! - Line limit (default: 2000 lines)
//! - Byte limit (default: 50KB)
//!
//! Never returns partial lines. Tool output streams are bounded by `OutputBuffer` from `pi_durable_rs_chord::output` instead.

use serde::{Deserialize, Serialize};

pub use pi_durable_rs_chord::output::utf8_byte_length;

pub const DEFAULT_MAX_LINES: usize = 2000;
pub const DEFAULT_MAX_BYTES: usize = 50 * 1024; // 50KB

/// The most text a tool returns, the defaults filled in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TextLimits {
    pub(crate) max_lines: usize,
    pub(crate) max_bytes: usize,
}

impl TextLimits {
    pub(crate) fn of(max_lines: Option<usize>, max_bytes: Option<usize>) -> Self {
        Self {
            max_lines: max_lines.unwrap_or(DEFAULT_MAX_LINES),
            max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
        }
    }
}

/// Which limit a truncation hit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TruncatedBy {
    Lines,
    Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TruncationResult {
    /// The truncated content
    pub content: String,
    /// Whether truncation occurred
    pub truncated: bool,
    /// Which limit was hit: "lines", "bytes", or null if not truncated
    pub truncated_by: Option<TruncatedBy>,
    /// Total number of lines in the original content
    pub total_lines: usize,
    /// Total number of bytes in the original content
    pub total_bytes: usize,
    /// Number of complete lines in the truncated output
    pub output_lines: usize,
    /// Number of bytes in the truncated output
    pub output_bytes: usize,
    /// Whether the last line was partially truncated (only for tail truncation edge case)
    pub last_line_partial: bool,
    /// Whether the first line exceeded the byte limit (for head truncation)
    pub first_line_exceeds_limit: bool,
    /// The max lines limit that was applied
    pub max_lines: usize,
    /// The max bytes limit that was applied
    pub max_bytes: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TruncationOptions {
    /// Maximum number of lines (default: 2000)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lines: Option<usize>,
    /// Maximum number of bytes (default: 50KB)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<usize>,
}

/// The totals `truncate_head_of` is given for its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextTotals {
    pub lines: usize,
    pub bytes: usize,
}

fn split_lines_for_counting(content: &str) -> Vec<&str> {
    if content.is_empty() {
        return Vec::new();
    }
    let mut lines: Vec<&str> = content.split('\n').collect();
    if content.ends_with('\n') {
        lines.pop();
    }
    lines
}

/// Format bytes as human-readable size.
pub fn format_size(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes}B")
    } else if bytes < 1024 * 1024 {
        format!(
            "{}KB",
            pi_durable_rs_js::number_to_fixed(bytes as f64 / 1024.0, 1)
        )
    } else {
        format!(
            "{}MB",
            pi_durable_rs_js::number_to_fixed(bytes as f64 / (1024.0 * 1024.0), 1)
        )
    }
}

/// A byte limit as tools' descriptions say it: whole kilobytes as `50KB`, any other size as `format_size` does.
pub fn format_limit(bytes: usize) -> String {
    if bytes.is_multiple_of(1024) && bytes >= 1024 {
        format!("{}KB", bytes / 1024)
    } else {
        format_size(bytes)
    }
}

/// Truncate content from the head (keep first N lines/bytes).
/// Suitable for file reads where you want to see the beginning.
///
/// Never returns partial lines. If first line exceeds byte limit,
/// returns empty content with first_line_exceeds_limit=true.
pub fn truncate_head(content: &str, options: TruncationOptions) -> TruncationResult {
    truncate_head_of(
        content,
        TextTotals {
            lines: split_lines_for_counting(content).len(),
            bytes: utf8_byte_length(content),
        },
        options,
    )
}

/// `truncate_head` of a text known by a prefix and its totals (`lines` counted like `truncate_head`, ignoring a
/// trailing newline). The prefix must be the whole text, or longer than `max_bytes + 1` UTF-8 bytes, or hold at least
/// `max_lines` newlines; then the result equals `truncate_head` of the whole text.
pub fn truncate_head_of(
    prefix: &str,
    totals: TextTotals,
    options: TruncationOptions,
) -> TruncationResult {
    let max_lines = options.max_lines.unwrap_or(DEFAULT_MAX_LINES);
    let max_bytes = options.max_bytes.unwrap_or(DEFAULT_MAX_BYTES);

    let total_bytes = totals.bytes;
    let lines = split_lines_for_counting(prefix);
    let total_lines = totals.lines;

    // Check if no truncation needed
    if total_lines <= max_lines && total_bytes <= max_bytes {
        return TruncationResult {
            content: prefix.to_owned(),
            truncated: false,
            truncated_by: None,
            total_lines,
            total_bytes,
            output_lines: total_lines,
            output_bytes: total_bytes,
            last_line_partial: false,
            first_line_exceeds_limit: false,
            max_lines,
            max_bytes,
        };
    }

    // Check if first line alone exceeds byte limit
    let first_line_bytes = utf8_byte_length(lines.first().copied().unwrap_or(""));
    if first_line_bytes > max_bytes {
        return TruncationResult {
            content: String::new(),
            truncated: true,
            truncated_by: Some(TruncatedBy::Bytes),
            total_lines,
            total_bytes,
            output_lines: 0,
            output_bytes: 0,
            last_line_partial: false,
            first_line_exceeds_limit: true,
            max_lines,
            max_bytes,
        };
    }

    // Collect complete lines that fit
    let mut output_lines_arr: Vec<&str> = Vec::new();
    let mut output_bytes_count = 0;
    let mut truncated_by = TruncatedBy::Lines;

    for (i, line) in lines.iter().enumerate().take(max_lines) {
        let line_bytes = utf8_byte_length(line) + usize::from(i > 0); // +1 for newline

        if output_bytes_count + line_bytes > max_bytes {
            truncated_by = TruncatedBy::Bytes;
            break;
        }

        output_lines_arr.push(line);
        output_bytes_count += line_bytes;
    }

    // Without a byte break, only omitted lines prove the line limit was reached; otherwise a trailing newline
    // exceeded bytes.
    if truncated_by != TruncatedBy::Bytes {
        truncated_by = if output_lines_arr.len() < total_lines {
            TruncatedBy::Lines
        } else {
            TruncatedBy::Bytes
        };
    }

    let output_content = output_lines_arr.join("\n");
    let final_output_bytes = utf8_byte_length(&output_content);

    TruncationResult {
        content: output_content,
        truncated: true,
        truncated_by: Some(truncated_by),
        total_lines,
        total_bytes,
        output_lines: output_lines_arr.len(),
        output_bytes: final_output_bytes,
        last_line_partial: false,
        first_line_exceeds_limit: false,
        max_lines,
        max_bytes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    fn limits(max_lines: usize, max_bytes: usize) -> TruncationOptions {
        TruncationOptions {
            max_lines: Some(max_lines),
            max_bytes: Some(max_bytes),
        }
    }

    #[test]
    fn formats_sizes_as_typescript() {
        assert_eq!(format_size(1023), "1023B");
        assert_eq!(format_size(1024), "1.0KB");
        // 1.25 rounds up, as `toFixed` rounds the exact binary value.
        assert_eq!(format_size(1280), "1.3KB");
        assert_eq!(format_size(5 * 1024 * 1024), "5.0MB");
    }

    #[test]
    fn keeps_short_content() {
        let result = truncate_head("a\nb\n", TruncationOptions::default());
        assert!(!result.truncated);
        assert_eq!(result.total_lines, 2);
        assert_eq!(result.total_bytes, 4);
        assert_eq!(result.content, "a\nb\n");
        assert_eq!(result.max_lines, DEFAULT_MAX_LINES);
        assert_eq!(result.max_bytes, DEFAULT_MAX_BYTES);
    }

    #[test]
    fn truncates_by_lines_and_bytes() {
        let result = truncate_head("1\n2\n3\n4", limits(2, 100));
        assert_eq!(result.content, "1\n2");
        assert_eq!(result.truncated_by, Some(TruncatedBy::Lines));
        assert_eq!(result.output_lines, 2);
        assert_eq!(result.output_bytes, 3);

        let result = truncate_head("aaaa\nbbbb\ncccc", limits(10, 9));
        assert_eq!(result.content, "aaaa\nbbbb");
        assert_eq!(result.truncated_by, Some(TruncatedBy::Bytes));

        let result = truncate_head("ééé\nx", limits(10, 5));
        assert_eq!(result.content, "");
        assert!(result.first_line_exceeds_limit);
        assert_eq!(result.truncated_by, Some(TruncatedBy::Bytes));

        // Every line fits but the trailing newline does not: the byte limit was hit.
        let result = truncate_head("ab\n", limits(10, 2));
        assert_eq!(result.content, "ab");
        assert_eq!(result.truncated_by, Some(TruncatedBy::Bytes));
    }

    #[test]
    fn serializes_results_as_typescript() {
        let result = truncate_head("x", TruncationOptions::default());
        assert_eq!(
            serde_json::to_value(&result).unwrap(),
            serde_json::json!({
                "content": "x", "truncated": false, "truncatedBy": null, "totalLines": 1, "totalBytes": 1,
                "outputLines": 1, "outputBytes": 1, "lastLinePartial": false, "firstLineExceedsLimit": false,
                "maxLines": 2000, "maxBytes": 51200
            })
        );
    }

    #[test]
    fn head_of_a_prefix_uses_the_totals() {
        let whole = "1\n2\n3\n4\n5";
        let result = truncate_head_of("1\n2\n3", TextTotals { lines: 5, bytes: 9 }, limits(2, 100));
        assert_eq!(result, truncate_head(whole, limits(2, 100)));
    }
}
