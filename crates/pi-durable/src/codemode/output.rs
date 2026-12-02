//! Port of packages/durable/src/codemode/output.ts at upstream 0b251093e.
//!
//! A script's result as the model reads it, copied from the coding agent's code mode: a "Script completed/failed"
//! header with the wall time, the script's text items (`==> text N/M <==` when there are several), its `console` lines
//! in one `<console_output>` block, the returned value, and on failure the error with the calls already made. Text past
//! the token budget is cut to its start and end, with the complete text in a temp file; images are saved to temp files
//! too, with their path next to them, because a script has no other way to hand their bytes on.
//!
//! Deviations from upstream: `OutputFile` is a boxed async closure that takes [`OutputData`], a string or bytes.
//! Lengths and slices of the text are UTF-16 code units, as upstream's. Images are saved one after another in item
//! order; upstream starts their writes in the same order and awaits them together. An image whose data is not base64
//! fails `format_result` with `atob`'s error, as upstream's `fromBase64` throws.

use std::sync::Arc;

use chord::json::JsonValue;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use pi_ai::types::{ImageContent, TextContent, TextOrImageContent};
use pi_codemode::{CodemodeErrorKind, CodemodeOutputItem, CodemodeResult};
use pi_js::{AbortReason, utf16_len, utf16_slice};

use crate::tools::image_processor::from_base64;

type Item = TextOrImageContent;

/// What `OutputFile` writes: a string or bytes (`string | Uint8Array`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputData {
    Text(String),
    Bytes(Vec<u8>),
}

/// The path of a written file, or why it could not be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputFileResult {
    Saved { path: String },
    Failed { error: String },
}

/// Writes a file of the result under a fixed name; its path, or why it could not be written.
pub type OutputFile =
    Arc<dyn Fn(String, OutputData) -> BoxFuture<'static, OutputFileResult> + Send + Sync>;

/// The tool's output limits, which the Harness enforces by cutting without a spill file: results stay inside them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    pub max_bytes: f64,
    pub max_lines: f64,
}

/// Lines of the result besides the script's text: the header, markers, notes.
const LINE_MARGIN: f64 = 100.0;

/// Default token budget for script output.
pub const DEFAULT_MAX_OUTPUT_TOKENS: f64 = 10_000.0;
/// Characters per token when estimating.
const CHARS_PER_TOKEN: f64 = 4.0;

/// File extensions of the image types `image()` accepts.
fn image_extension(mime_type: &str) -> Option<&'static str> {
    match mime_type {
        "image/png" => Some(".png"),
        "image/jpeg" => Some(".jpg"),
        "image/gif" => Some(".gif"),
        "image/webp" => Some(".webp"),
        _ => None,
    }
}

/// Like the script's `text()`: strings as is, other values as compact JSON.
fn value_text(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => text.clone(),
        other => pi_js::stringify(other),
    }
}

fn text_item(text: String) -> Item {
    TextOrImageContent::Text(TextContent::new(text))
}

/// Lay out the script's output so the model can tell items apart: with more than one text item, each starts with a
/// `==> text N/M <==` line; `console` lines follow all other output in one `<console_output>` block.
fn format_items(output: &[CodemodeOutputItem]) -> Vec<Item> {
    let total = output
        .iter()
        .filter(|item| matches!(item, CodemodeOutputItem::Text { console: None, .. }))
        .count();
    let mut items = Vec::new();
    let mut console_lines: Vec<&str> = Vec::new();
    let mut index = 0;
    for item in output {
        match item {
            CodemodeOutputItem::Image { data, mime_type } => {
                items.push(TextOrImageContent::Image(ImageContent::new(
                    data.clone(),
                    mime_type.clone(),
                )));
            }
            CodemodeOutputItem::Text {
                text,
                console: Some(_),
            } => console_lines.push(text),
            CodemodeOutputItem::Text {
                text,
                console: None,
            } => {
                index += 1;
                items.push(text_item(if total > 1 {
                    format!("==> text {index}/{total} <==\n{text}")
                } else {
                    text.clone()
                }));
            }
        }
    }
    if !console_lines.is_empty() {
        items.push(text_item(format!(
            "<console_output>\n{}\n</console_output>",
            console_lines.join("\n")
        )));
    }
    items
}

/// Join adjacent text items into one, each part starting on its own line. The separator check looks at the last
/// non-empty part, not the joined text.
fn join_adjacent_text(items: Vec<Item>) -> Vec<Item> {
    let mut joined = Vec::new();
    let mut parts: Vec<String> = Vec::new();
    let mut last_ends_line = true;
    let mut last_empty = true;
    let flush = |joined: &mut Vec<Item>, parts: &mut Vec<String>| {
        if !parts.is_empty() {
            joined.push(text_item(parts.concat()));
        }
        parts.clear();
    };
    for item in items {
        let TextOrImageContent::Text(text) = item else {
            flush(&mut joined, &mut parts);
            last_ends_line = true;
            last_empty = true;
            joined.push(item);
            continue;
        };
        if !last_empty && !last_ends_line {
            parts.push("\n".to_owned());
            last_ends_line = true;
        }
        if !text.text.is_empty() {
            last_empty = false;
            last_ends_line = text.text.ends_with('\n');
        }
        parts.push(text.text.to_string());
    }
    flush(&mut joined, &mut parts);
    joined
}

fn js_slice(text: &str, start: isize, end: Option<isize>) -> String {
    utf16_slice(text, start, end)
}

/// The first `count` lines of `text` (`split("\n").slice(0, count)`), joined again.
fn first_lines(text: &str, count: usize) -> String {
    text.split('\n').take(count).collect::<Vec<_>>().join("\n")
}

/// The last `count` lines of `text` (`split("\n").slice(-count)`), joined again. `slice(-0)` keeps every line.
fn last_lines(text: &str, count: usize) -> String {
    let lines: Vec<&str> = text.split('\n').collect();
    let start = if count == 0 {
        0
    } else {
        lines.len().saturating_sub(count)
    };
    lines[start..].join("\n")
}

/// What `truncate` returns.
struct Truncated {
    items: Vec<Item>,
    full_output_path: Option<String>,
}

/// Apply the token budget: when the combined text exceeds it, the text items become one item that keeps the start and
/// end of the text, and images follow it. The complete text is written to a temp file.
async fn truncate(
    items: Vec<Item>,
    max_tokens: f64,
    limits: Limits,
    write: &OutputFile,
) -> Truncated {
    let texts: Vec<&str> = items
        .iter()
        .filter_map(|item| match item {
            TextOrImageContent::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect();
    let combined = texts.join("\n");
    // Within the limits too: a UTF-16 unit is at most 3 UTF-8 bytes, and the rest of the result is a few short lines.
    let budget = (max_tokens * CHARS_PER_TOKEN).min((limits.max_bytes / 4.0).floor());
    let line_budget = ((limits.max_lines - LINE_MARGIN) / 2.0).floor();
    let length = utf16_len(&combined) as f64;
    let lines = combined.split('\n').count() as f64;
    if texts.is_empty() || (length <= budget && lines <= 2.0 * line_budget) {
        return Truncated {
            items,
            full_output_path: None,
        };
    }
    let head_chars = (budget / 2.0).floor();
    let tail_chars = budget - head_chars;
    let line_count = line_budget.max(0.0) as usize;
    let head = first_lines(
        &js_slice(&combined, 0, Some(head_chars as isize)),
        line_count,
    );
    let tail = if tail_chars > 0.0 {
        last_lines(
            &js_slice(&combined, -(tail_chars as isize), None),
            line_count,
        )
    } else {
        String::new()
    };
    let removed = length - utf16_len(&head) as f64 - utf16_len(&tail) as f64;
    let mut text = format!(
        "Warning: truncated output (original token count: {})\nTotal output lines: {}\n\n{head}…{} tokens truncated…{tail}",
        pi_js::number_to_string((length / CHARS_PER_TOKEN).ceil()),
        combined.split('\n').count(),
        pi_js::number_to_string((removed / CHARS_PER_TOKEN).ceil()),
    );
    let spilled = write("output.txt".to_owned(), OutputData::Text(combined)).await;
    match &spilled {
        OutputFileResult::Saved { path } => {
            text.push_str(&format!(
                "\n\n[Full output: {path} (read with offset/limit)]"
            ));
        }
        OutputFileResult::Failed { error } => {
            text.push_str(&format!("\n\n[Could not save the full output: {error}]"));
        }
    }
    let mut truncated = vec![text_item(text)];
    truncated.extend(
        items
            .into_iter()
            .filter(|item| matches!(item, TextOrImageContent::Image(_))),
    );
    Truncated {
        items: truncated,
        full_output_path: match spilled {
            OutputFileResult::Saved { path } => Some(path),
            OutputFileResult::Failed { .. } => None,
        },
    }
}

/// Save each image to a file and put a text item with its path before it; an image shown twice is saved once.
async fn save_images(items: Vec<Item>, write: &OutputFile) -> Result<Vec<Item>, AbortReason> {
    // Keyed by `data`, which is `undefined` (`None`) for an image read without it.
    let mut labels: IndexMap<Option<String>, String> = IndexMap::new();
    let mut result = Vec::new();
    for item in items {
        let TextOrImageContent::Image(image) = &item else {
            result.push(item);
            continue;
        };
        let label = match labels.get(&image.data) {
            Some(label) => label.clone(),
            None => {
                let index = labels.len() + 1;
                // `atob(undefined)` decodes the string "undefined", which is not base64, and throws.
                let bytes = from_base64(image.data.as_deref().unwrap_or("undefined"))
                    .map_err(AbortReason::error)?;
                let kind = format!("{}, {} bytes", image.mime_type, bytes.len());
                // A failed write must not discard the result of a script whose calls already ran: it becomes part
                // of the label.
                let name = format!(
                    "image-{index}{}",
                    image_extension(&image.mime_type).unwrap_or(".bin")
                );
                let label = match write(name, OutputData::Bytes(bytes)).await {
                    OutputFileResult::Saved { path } => {
                        format!("[Image saved to {path} ({kind})]")
                    }
                    OutputFileResult::Failed { error } => {
                        format!("[Image ({kind}) could not be saved: {error}]")
                    }
                };
                labels.insert(image.data.clone(), label.clone());
                label
            }
        };
        result.push(text_item(label));
        result.push(item);
    }
    Ok(result)
}

/// A tool call of the script, as the failure summary names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallSummary {
    pub name: String,
    pub status: String,
}

fn format_error(result: &pi_codemode::types::CodemodeResultErr, calls: &[CallSummary]) -> String {
    let error = &result.error;
    let head = match error.kind {
        CodemodeErrorKind::Script => error.stack.clone().unwrap_or_else(|| {
            format!(
                "{}: {}",
                error.name.as_deref().unwrap_or("Error"),
                error.message
            )
        }),
        CodemodeErrorKind::Timeout => format!("Script timed out: {}", error.message),
        CodemodeErrorKind::Aborted => format!("Script aborted: {}", error.message),
        CodemodeErrorKind::Sandbox => format!("Script sandbox failed: {}", error.message),
    };
    let summary = if calls.is_empty() {
        "No tool calls were made.".to_owned()
    } else {
        format!(
            "Tool calls made before the failure (they are not undone): {}",
            calls
                .iter()
                .map(|call| format!("{} ({})", call.name, call.status))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    format!("{head}\n\n{summary}")
}

/// The options of `format_result`.
pub struct FormatOptions {
    /// Images `models.generateImages()` returned; when the script showed none, the result says so.
    pub generated_images: usize,
    pub wall_ms: f64,
    pub max_output_tokens: f64,
    pub calls: Vec<CallSummary>,
    pub limits: Limits,
    pub write: OutputFile,
}

/// What `format_result` returns.
#[derive(Debug, Clone, PartialEq)]
pub struct Formatted {
    pub content: Vec<Item>,
    pub full_output_path: Option<String>,
}

/// The tool result's content for a script's result, and the path of the complete text when it was cut.
pub async fn format_result(
    result: &CodemodeResult,
    options: FormatOptions,
) -> Result<Formatted, AbortReason> {
    let mut output = result.output().to_vec();
    if let CodemodeResult::Ok(ok) = result
        && let Some(value) = &ok.value
    {
        output.push(CodemodeOutputItem::Text {
            text: value_text(value),
            console: None,
        });
    }
    let mut items = format_items(&output);
    if let CodemodeResult::Err(failed) = result {
        items.push(text_item(format!(
            "Script error:\n{}",
            format_error(failed, &options.calls)
        )));
    }
    let generated = options.generated_images;
    if generated > 0
        && !items
            .iter()
            .any(|item| matches!(item, TextOrImageContent::Image(_)))
    {
        items.push(text_item(format!(
            "Note: models.generateImages() returned {generated} image{} that the script did not show. Show each image block of result.output with image(block).",
            if generated == 1 { "" } else { "s" }
        )));
    }
    let truncated = truncate(
        join_adjacent_text(items),
        options.max_output_tokens,
        options.limits,
        &options.write,
    )
    .await;
    // After truncation, which joins the text items and moves images after them, so each path stays next to its image.
    let content = join_adjacent_text(save_images(truncated.items, &options.write).await?);
    let header = format!(
        "{}\nWall time {} seconds\nOutput:\n",
        if result.ok() {
            "Script completed"
        } else {
            "Script failed"
        },
        pi_js::number_to_fixed(options.wall_ms / 1000.0, 1)
    );
    let mut all = vec![text_item(header)];
    all.extend(content);
    Ok(Formatted {
        content: all,
        full_output_path: truncated.full_output_path,
    })
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use parking_lot::Mutex;
    use pi_codemode::types::{CodemodeResultErr, CodemodeResultOk, False, True};
    use pi_codemode::{CodemodeError, CodemodeStoreWrites};
    use serde_json::json;

    use super::*;

    fn texts(content: &[Item]) -> Vec<String> {
        content
            .iter()
            .map(|item| match item {
                TextOrImageContent::Text(text) => text.text.to_string(),
                TextOrImageContent::Image(image) => format!("<image {}>", image.mime_type),
                TextOrImageContent::Unknown(value) => value.to_string(),
            })
            .collect()
    }

    fn recording() -> (OutputFile, Arc<Mutex<Vec<String>>>) {
        let written: Arc<Mutex<Vec<String>>> = Arc::default();
        let record = written.clone();
        let write: OutputFile = Arc::new(move |name, _data| {
            record.lock().push(name.clone());
            async move {
                OutputFileResult::Saved {
                    path: format!("/tmp/out/{name}"),
                }
            }
            .boxed()
        });
        (write, written)
    }

    fn options(write: OutputFile, max_output_tokens: f64) -> FormatOptions {
        FormatOptions {
            generated_images: 0,
            wall_ms: 1234.0,
            max_output_tokens,
            calls: Vec::new(),
            limits: Limits {
                max_bytes: 4.0 * 1024.0 * 1024.0,
                max_lines: 100_000.0,
            },
            write,
        }
    }

    fn text(text: &str, console: bool) -> CodemodeOutputItem {
        CodemodeOutputItem::Text {
            text: text.to_owned(),
            console: console.then_some(True),
        }
    }

    #[tokio::test]
    async fn texts_are_marked_and_console_lines_follow() {
        let (write, _) = recording();
        let result = CodemodeResult::Ok(CodemodeResultOk {
            ok: True,
            value: Some(json!({ "a": 1 })),
            output: vec![text("one", false), text("log", true), text("two", false)],
            calls: Vec::new(),
            store_writes: CodemodeStoreWrites::default(),
            during: None,
        });
        let formatted = format_result(&result, options(write, DEFAULT_MAX_OUTPUT_TOKENS))
            .await
            .unwrap();
        assert_eq!(
            texts(&formatted.content),
            vec![
                "Script completed\nWall time 1.2 seconds\nOutput:\n".to_owned(),
                "==> text 1/3 <==\none\n==> text 2/3 <==\ntwo\n==> text 3/3 <==\n{\"a\":1}\n<console_output>\nlog\n</console_output>".to_owned(),
            ]
        );
        assert_eq!(formatted.full_output_path, None);
    }

    #[tokio::test]
    async fn long_text_is_cut_and_spilled() {
        let (write, written) = recording();
        let long = "x".repeat(100);
        let result = CodemodeResult::Ok(CodemodeResultOk {
            ok: True,
            value: None,
            output: vec![text(&long, false)],
            calls: Vec::new(),
            store_writes: CodemodeStoreWrites::default(),
            during: None,
        });
        let formatted = format_result(&result, options(write, 5.0)).await.unwrap();
        assert_eq!(
            texts(&formatted.content)[1],
            format!(
                "Warning: truncated output (original token count: 25)\nTotal output lines: 1\n\n{}…20 tokens truncated…{}\n\n[Full output: /tmp/out/output.txt (read with offset/limit)]",
                "x".repeat(10),
                "x".repeat(10)
            )
        );
        assert_eq!(
            formatted.full_output_path.as_deref(),
            Some("/tmp/out/output.txt")
        );
        assert_eq!(*written.lock(), vec!["output.txt".to_owned()]);
    }

    #[tokio::test]
    async fn images_are_saved_once_and_failures_list_the_calls() {
        let (write, written) = recording();
        let image = CodemodeOutputItem::Image {
            data: "aGk=".to_owned(),
            mime_type: "image/png".to_owned(),
        };
        let result = CodemodeResult::Err(CodemodeResultErr {
            ok: False,
            error: CodemodeError {
                kind: CodemodeErrorKind::Script,
                name: Some("TypeError".to_owned()),
                message: "boom".to_owned(),
                stack: None,
            },
            output: vec![image.clone(), image],
            calls: Vec::new(),
            during: None,
        });
        let mut options = options(write, DEFAULT_MAX_OUTPUT_TOKENS);
        options.calls = vec![CallSummary {
            name: "read".to_owned(),
            status: "ok".to_owned(),
        }];
        let formatted = format_result(&result, options).await.unwrap();
        assert_eq!(
            texts(&formatted.content),
            vec![
                "Script failed\nWall time 1.2 seconds\nOutput:\n".to_owned(),
                "[Image saved to /tmp/out/image-1.png (image/png, 2 bytes)]".to_owned(),
                "<image image/png>".to_owned(),
                "[Image saved to /tmp/out/image-1.png (image/png, 2 bytes)]".to_owned(),
                "<image image/png>".to_owned(),
                "Script error:\nTypeError: boom\n\nTool calls made before the failure (they are not undone): read (ok)".to_owned(),
            ]
        );
        assert_eq!(*written.lock(), vec!["image-1.png".to_owned()]);
    }
}
