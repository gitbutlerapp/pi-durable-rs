use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use futures::FutureExt;
use pi_durable_rs_ai::providers::model_schema::ModelInputModality;
use pi_durable_rs_ai::types::{ImageContent, TextContent, TextOrImageContent};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_chord::output::character_end;
use pi_durable_rs_js::{AbortReason, Utf8Decoder, number_to_string};
use pi_durable_rs_schema::builders::{lit, num, obj, opt, str, union};
use serde::{Deserialize, Serialize};

use crate::env::{BinaryReader, FileInfo, LineScan, ScanLinesOptions, starts_with_bom};
use crate::harness::define::define_tool;
use crate::harness::types::{
    ToolDiagnostic, ToolDiagnosticSeverity, ToolExecutionApi, ToolExecutionResult,
    ToolOutputLimits, ToolRegistration, ToolReturn,
};
use crate::tools::env::{ToolError, require_env};
use crate::tools::image::{ByteSource, detect_supported_image_mime_type_of, image_dimensions};
use crate::tools::image_processor::{
    INLINE_IMAGE_TYPES, ImageLimits, ImageProcessor, base64_length, image_limits, prepared_notes,
    to_base64,
};
use crate::tools::path_utils::{ToolPath, resolve_read_tool_path};
use crate::truncate::{
    DEFAULT_MAX_BYTES, DEFAULT_MAX_LINES, TextTotals, TruncatedBy, TruncationOptions,
    TruncationResult, format_limit, format_size, truncate_head_of, utf8_byte_length,
};

static READ_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([
        (
            "path",
            str()
                .description("Path to the file to read (relative or absolute)")
                .into(),
        ),
        (
            "offset",
            opt(num().description("Line number to start reading from (1-indexed)")).into(),
        ),
        (
            "limit",
            opt(num().description("Maximum number of lines to read")).into(),
        ),
    ])
    .open()
    .into_value()
});

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReadToolInput {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
}

/// What programs such as code mode scripts get: the text of a text file, or the image block of an image, which code
/// mode's `image()` shows.
static READ_STRUCTURED_OUTPUT_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    union([
        str().into_value(),
        obj([
            ("type", lit("image").into()),
            ("data", str().into()),
            ("mimeType", str().into()),
        ])
        .open()
        .into_value(),
    ])
    .into_value()
});

/// `TruncationResult` without `content`: how the shown text was cut.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadTruncation {
    pub truncated: bool,
    pub truncated_by: Option<TruncatedBy>,
    pub total_lines: usize,
    pub total_bytes: usize,
    pub output_lines: usize,
    pub output_bytes: usize,
    pub last_line_partial: bool,
    pub first_line_exceeds_limit: bool,
    pub max_lines: usize,
    pub max_bytes: usize,
}

impl ReadTruncation {
    /// `const { content, ...truncation } = result`.
    fn split(result: TruncationResult) -> (String, Self) {
        let TruncationResult {
            content,
            truncated,
            truncated_by,
            total_lines,
            total_bytes,
            output_lines,
            output_bytes,
            last_line_partial,
            first_line_exceeds_limit,
            max_lines,
            max_bytes,
        } = result;
        (
            content,
            Self {
                truncated,
                truncated_by,
                total_lines,
                total_bytes,
                output_lines,
                output_bytes,
                last_line_partial,
                first_line_exceeds_limit,
                max_lines,
                max_bytes,
            },
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadToolDetails {
    /// How the shown text was cut; the text itself is the result content.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncation: Option<ReadTruncation>,
    /// Id of the conversation's model when the image was read, if it has no image input. For UIs only: the model gets
    /// pi-ai's placeholder per request, so the stored result stays right after a switch to a vision model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_unsupported_by_model: Option<String>,
}

impl ReadToolDetails {
    fn to_json(&self) -> JsonValue {
        serde_json::to_value(self).expect("read details are JSON")
    }
}

const READ_CHUNK: f64 = 64.0 * 1024.0;

/// `Array.prototype.slice`'s conversion of an index: NaN is 0, other values truncate toward zero.
fn slice_index(value: f64) -> f64 {
    if value.is_nan() { 0.0 } else { value.trunc() }
}

/// `Number.isSafeInteger`.
fn is_safe_integer(value: f64) -> bool {
    value.is_finite() && value.trunc() == value && value.abs() <= 9_007_199_254_740_991.0
}

/// `Math.min` of two numbers: NaN if either is.
fn js_min(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        f64::NAN
    } else {
        a.min(b)
    }
}

/// `Math.max` of two numbers: NaN if either is.
fn js_max(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        f64::NAN
    } else {
        a.max(b)
    }
}

/// The decoded start of bytes `[start, end)` of the file, decoded as part of the whole file: all of it, or enough for
/// `truncate_head_of` within `limits` (more than `max_bytes + 1` bytes, or `max_lines` newlines).
async fn read_head(
    reader: &dyn BinaryReader,
    start: u64,
    end: u64,
    skip_bom: bool,
    limits: ReadLimits,
    context: &Context,
) -> Result<String, AbortReason> {
    let mut decoder = Utf8Decoder::keeping_bom();
    let mut text = String::new();
    let mut newlines = 0;
    let mut position = if skip_bom && start == 0 { 3 } else { start };
    while position < end {
        let bytes = reader
            .read(
                position as f64,
                READ_CHUNK.min((end - position) as f64),
                context,
            )
            .await
            .map_err(AbortReason::error)?;
        if bytes.is_empty() {
            break;
        }
        position += bytes.len() as u64;
        let decoded = decoder.decode(&bytes);
        text.push_str(&decoded);
        newlines += decoded.matches('\n').count();
        if newlines >= limits.max_lines || utf8_byte_length(&text) > limits.max_bytes + 1 {
            return Ok(text);
        }
    }
    text.push_str(&decoder.finish());
    Ok(text)
}

#[derive(Clone, Default)]
pub struct ReadToolOptions {
    /// Resizes and converts images; without one, images within `DEFAULT_IMAGE_LIMITS.max_bytes` pass through as they
    /// are.
    pub images: Option<Arc<dyn ImageProcessor>>,
    /// The most lines of text one read returns; default `DEFAULT_MAX_LINES`.
    pub max_lines: Option<usize>,
    /// The most bytes of text one read returns; default `DEFAULT_MAX_BYTES`.
    pub max_bytes: Option<usize>,
}

/// The text a read returns at most, the defaults filled in.
#[derive(Debug, Clone, Copy)]
struct ReadLimits {
    max_lines: usize,
    max_bytes: usize,
}

impl ReadLimits {
    fn of(options: &ReadToolOptions) -> Self {
        Self {
            max_lines: options.max_lines.unwrap_or(DEFAULT_MAX_LINES),
            max_bytes: options.max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
        }
    }
}

/// The open file as a `ByteSource` of `size` bytes, its reads failing as `getOrThrow` throws.
struct ReaderSource<'a> {
    reader: &'a dyn BinaryReader,
    size: u64,
    context: &'a Context,
}

#[async_trait]
impl ByteSource for ReaderSource<'_> {
    fn size(&self) -> u64 {
        self.size
    }

    async fn read(&self, offset: u64, length: u64) -> Result<Vec<u8>, AbortReason> {
        self.reader
            .read(offset as f64, length as f64, self.context)
            .await
            .map_err(AbortReason::error)
    }
}

/// Reads text files and images. Remarks about truncation, continuation, and image processing are diagnostics; the
/// content is only file text, or one image. Programs get the text, or the image's `ImageContent`.
pub fn create_read_tool(options: ReadToolOptions) -> ToolRegistration {
    let formats = if options.images.is_none() {
        "jpg, png, gif, webp"
    } else {
        "jpg, png, gif, webp, bmp"
    };
    let limits = ReadLimits::of(&options);
    define_tool(ToolRegistration {
        name: "read".to_owned(),
        description: format!(
            "Read the contents of a file. Supports text files and images ({formats}). Images are sent as attachments. For text files, output is truncated to {} lines or {} (whichever is hit first). Use offset/limit for large files. When you need the full file, continue with offset until complete.",
            limits.max_lines,
            format_limit(limits.max_bytes)
        ),
        parameters: READ_SCHEMA.clone(),
        constrained_sampling: None,
        namespace: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: Some(READ_STRUCTURED_OUTPUT_SCHEMA.clone()),
        subject: None,
        callers: None,
        deferred: false,
        // The Harness bounds the result by the same limits: what the read cut to them passes whole.
        output_limits: Some(ToolOutputLimits {
            max_bytes: Some(limits.max_bytes as f64),
            max_lines: Some(limits.max_lines as f64),
            retain: None,
        }),
        execute: Arc::new(move |args, api, context| {
            let options = options.clone();
            async move {
                let input: ReadToolInput = pi_durable_rs_js::from_value(args)
                    .map_err(|error| AbortReason::error(ToolError::new(error.to_string())))?;
                execute_read(&options, input, api, context).await
            }
            .boxed()
        }),
        cancel: None,
    })
}

/// The body of the `read` tool's `execute`.
pub async fn execute_read(
    options: &ReadToolOptions,
    args: ReadToolInput,
    api: Arc<dyn ToolExecutionApi>,
    context: Context,
) -> Result<ToolReturn, AbortReason> {
    let ReadToolInput {
        path: given,
        offset,
        limit,
    } = args;
    let env = require_env(&*api)?;
    // Messages name the spelling found.
    let ToolPath {
        spelling: path,
        absolute_path,
    } = resolve_read_tool_path(&*env, &given, &context).await?;
    let reader = env
        .open_binary_reader(&absolute_path, None, &context)
        .await
        .map_err(AbortReason::error)?;
    let result = read_opened(&*reader, options, &path, offset, limit, &*api, &context).await;
    reader.close(&context).await;
    result.map(ToolReturn::Result)
}

async fn read_opened(
    reader: &dyn BinaryReader,
    options: &ReadToolOptions,
    path: &str,
    offset: Option<f64>,
    limit: Option<f64>,
    api: &dyn ToolExecutionApi,
    context: &Context,
) -> Result<ToolExecutionResult, AbortReason> {
    // A concurrent writer can change the file between the scan and the reads. Appending (a growing log) leaves the
    // scanned text as it was; an image must be whole. Otherwise the file is read again once.
    for attempt in 0.. {
        let before = reader.info(context).await.map_err(AbortReason::error)?;
        let mime_type = detect_supported_image_mime_type_of(&ReaderSource {
            reader,
            size: before.size,
            context,
        })
        .await?;
        let result = match mime_type {
            None => {
                let limits = ReadLimits::of(options);
                read_text(reader, path, offset, limit, limits, context).await?
            }
            Some(mime_type) => {
                read_image(
                    reader,
                    &before,
                    path,
                    mime_type,
                    options.images.as_deref(),
                    image_model(api, context).await?,
                    context,
                )
                .await?
            }
        };
        let after = reader.info(context).await.map_err(AbortReason::error)?;
        let unchanged = after.size == before.size && after.mtime_ms == before.mtime_ms;
        if unchanged || (mime_type.is_none() && after.size > before.size) {
            return Ok(result);
        }
        if attempt == 1 {
            return Err(ToolError::new(format!("{path} changed while it was read")).into());
        }
    }
    unreachable!("the loop returns by its second attempt")
}

/// One image block, prepared by `processor` or, without one, as it is when its format is inline and it fits the
/// limits (its size is checked before reading it, its dimensions from its header); otherwise an error result saying
/// why. What happened to the image is an `info` diagnostic, so programs get the bare `ImageContent`. A model without
/// image input sees pi-ai's placeholder instead, decided per request; `details` names it for UIs.
async fn read_image(
    reader: &dyn BinaryReader,
    info: &FileInfo,
    path: &str,
    mime_type: &str,
    processor: Option<&dyn ImageProcessor>,
    ImageModel {
        limits,
        image_unsupported_by_model,
    }: ImageModel,
    context: &Context,
) -> Result<ToolExecutionResult, AbortReason> {
    let (data, image_mime_type);
    let mut notes: Vec<String> = Vec::new();
    if let Some(processor) = processor {
        let bytes = reader
            .read(0.0, info.size as f64, context)
            .await
            .map_err(AbortReason::error)?;
        let Some(prepared) = processor.prepare(bytes, mime_type, limits).await? else {
            return Ok(image_error(format!(
                "{path} is an image ({mime_type}) that cannot be prepared for the model"
            )));
        };
        notes.extend(prepared_notes(&prepared));
        data = prepared.data;
        image_mime_type = prepared.mime_type;
    } else {
        if !INLINE_IMAGE_TYPES.contains(&mime_type) {
            return Ok(image_error(format!(
                "{path} is an image ({mime_type}) that needs converting, and no image processor is configured"
            )));
        }
        let unshrinkable = "and no image processor is configured to shrink it";
        if base64_length(info.size) as f64 > limits.max_bytes {
            return Ok(image_error(format!(
                "{path} is an image ({mime_type}) of {}, too large to send, {unshrinkable}",
                format_size(info.size as usize)
            )));
        }
        let bytes = reader
            .read(0.0, info.size as f64, context)
            .await
            .map_err(AbortReason::error)?;
        let Some(size) = image_dimensions(&bytes, mime_type) else {
            return Ok(image_error(format!(
                "{path} is an image ({mime_type}) whose size cannot be read"
            )));
        };
        if f64::from(size.width) > limits.max_width || f64::from(size.height) > limits.max_height {
            return Ok(image_error(format!(
                "{path} is an image ({mime_type}) of {}x{}, larger than {}x{}, {unshrinkable}",
                size.width,
                size.height,
                number_to_string(limits.max_width),
                number_to_string(limits.max_height)
            )));
        }
        data = to_base64(&bytes);
        image_mime_type = mime_type.to_owned();
    }
    let message = std::iter::once(format!("Read image file {path} [{image_mime_type}]."))
        .chain(notes)
        .collect::<Vec<_>>()
        .join(" ");
    let diagnostics = vec![ToolDiagnostic {
        severity: ToolDiagnosticSeverity::Info,
        code: Some("image".to_owned()),
        message,
        key_order: Default::default(),
    }];
    let block = ImageContent::new(data, image_mime_type);
    let structured_output = serde_json::to_value(&block).expect("an image block is JSON");
    Ok(ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Image(block)].into()),
        structured_output: Some(structured_output),
        details: image_unsupported_by_model.map(|image_unsupported_by_model| {
            ReadToolDetails {
                truncation: None,
                image_unsupported_by_model: Some(image_unsupported_by_model),
            }
            .to_json()
        }),
        diagnostics: Some(diagnostics),
        ..ToolExecutionResult::default()
    })
}

/// The conversation's model as images see it: its limits, and its id if it has no image input.
struct ImageModel {
    limits: ImageLimits,
    image_unsupported_by_model: Option<String>,
}

/// The conversation model's image limits (`image_limits`), and its id if it has no image input. Without a resolvable
/// model, the defaults and no id.
async fn image_model(
    api: &dyn ToolExecutionApi,
    context: &Context,
) -> Result<ImageModel, AbortReason> {
    let reference = api.agent(context).await?.model;
    let model = reference.and_then(|reference| {
        api.models()
            .get_model(&reference.provider, &reference.model_id)
    });
    Ok(ImageModel {
        image_unsupported_by_model: model
            .as_ref()
            .filter(|model| !model.input.contains(&ModelInputModality::Image))
            .map(|model| model.id.clone()),
        limits: image_limits(model.as_ref()),
    })
}

fn image_error(message: String) -> ToolExecutionResult {
    ToolExecutionResult {
        output: Some(Vec::new().into()),
        is_error: Some(true),
        diagnostics: Some(vec![ToolDiagnostic {
            severity: ToolDiagnosticSeverity::Error,
            code: Some("unsupported_image".to_owned()),
            message,
            key_order: Default::default(),
        }]),
        ..ToolExecutionResult::default()
    }
}

/// The decoded text of valid UTF-8, which drops a leading byte-order mark.
fn decode_dropping_bom(text: &str) -> String {
    text.strip_prefix('\u{feff}').unwrap_or(text).to_owned()
}

/// The read result for the opened file. It equals decoding the whole file as UTF-8, splitting it on `\n`,
/// and bounding the selected lines with `truncate_head`, while reading only one scan's worth of the file plus the head.
async fn read_text(
    reader: &dyn BinaryReader,
    path: &str,
    offset: Option<f64>,
    limit: Option<f64>,
    limits: ReadLimits,
    context: &Context,
) -> Result<ToolExecutionResult, AbortReason> {
    let start_line = match offset {
        Some(offset) if offset != 0.0 && !offset.is_nan() => js_max(0.0, offset - 1.0),
        _ => 0.0,
    };
    let start_line_display = start_line + 1.0;
    // Lines are selected like `allLines.slice(startLine, endLine)`, which truncates fractional indices.
    let slice_start = slice_index(start_line);
    // One pass finds the line count and the selection; a selection past the last line ends with it, as `slice` does,
    // and an empty one (a zero or negative limit) is scanned as one line and then ignored.
    // A start beyond any file is scanned from 0 only to count lines; the offset check below then fails as before.
    let scan_start = if is_safe_integer(slice_start) {
        slice_start
    } else {
        0.0
    };
    let requested_end =
        limit.map(|limit| js_max(scan_start + 1.0, slice_index(start_line + limit)));
    let scan_end = requested_end.filter(|end| is_safe_integer(*end));
    let scan_of = |end_line: Option<f64>| async move {
        reader
            .scan_lines(
                ScanLinesOptions {
                    start_line: scan_start,
                    end_line,
                },
                context,
            )
            .await
            .map_err(AbortReason::error)
    };
    let mut scan: LineScan = scan_of(scan_end).await?;
    let total_file_lines = scan.newlines as f64 + 1.0;
    if start_line >= total_file_lines {
        return Err(ToolError::new(format!(
            "Offset {} is beyond end of file ({} lines total)",
            offset.map_or_else(|| "undefined".to_owned(), number_to_string),
            number_to_string(total_file_lines)
        ))
        .into());
    }

    let mut user_limited_lines: Option<f64> = None;
    let mut selected_line_count = total_file_lines - slice_start;
    if let Some(limit) = limit {
        let end_line = js_min(start_line + limit, total_file_lines);
        user_limited_lines = Some(end_line - start_line);
        // `slice` counts a negative end from the end of the lines, which only the line count tells; scan again for it.
        let relative_end = slice_index(end_line);
        let slice_end = if relative_end < 0.0 {
            js_max(total_file_lines + relative_end, 0.0)
        } else {
            relative_end
        };
        selected_line_count = js_max(0.0, slice_end - slice_start);
        if selected_line_count > 0.0 && relative_end < 0.0 {
            scan = scan_of(Some(slice_end)).await?;
        }
    }
    let empty = selected_line_count == 0.0;
    // Counted like `truncateHead`: a trailing newline adds no line, and empty text has none.
    let ends_with_newline =
        !empty && scan.last_line_start == scan.end && scan.last_line_start > scan.start;
    let totals = TextTotals {
        lines: if empty || scan.selected_bytes == 0 {
            0
        } else {
            (selected_line_count - if ends_with_newline { 1.0 } else { 0.0 }) as usize
        },
        bytes: if empty {
            0
        } else {
            scan.selected_bytes as usize
        },
    };
    let first_bytes = reader
        .read(0.0, 3.0, context)
        .await
        .map_err(AbortReason::error)?;
    let head = if empty {
        String::new()
    } else {
        read_head(
            reader,
            scan.start,
            scan.end,
            starts_with_bom(&first_bytes),
            limits,
            context,
        )
        .await?
    };

    let (head_text, truncation) = ReadTruncation::split(truncate_head_of(
        &head,
        totals,
        TruncationOptions {
            max_lines: Some(limits.max_lines),
            max_bytes: Some(limits.max_bytes),
        },
    ));
    let mut diagnostics: Vec<ToolDiagnostic> = Vec::new();
    let mut output_text = head_text;
    let mut details: Option<ReadToolDetails> = None;
    let start_line_text = number_to_string(start_line_display);
    if truncation.first_line_exceeds_limit {
        // Show the start of the line, cut at the byte limit on a character boundary. Like `allLines[startLine]`, a
        // fractional start line names no line.
        let integral = start_line.trunc() == start_line;
        let line = if integral {
            head.split('\n').next().unwrap_or_default()
        } else {
            ""
        };
        let line_size = if integral { scan.first_line_bytes } else { 0 };
        let end = character_end(line.as_bytes(), limits.max_bytes);
        output_text = decode_dropping_bom(&line[..end.min(line.len())]);
        diagnostics.push(ToolDiagnostic {
            severity: ToolDiagnosticSeverity::Warn,
            code: Some("truncated".to_owned()),
            message: format!(
                "Line {start_line_text} is {}, exceeds the {} limit; showing its first {}. Use bash: sed -n '{start_line_text}p' {path} | tail -c +{}",
                format_size(line_size as usize),
                format_size(limits.max_bytes),
                format_size(end),
                end + 1
            ),
            key_order: Default::default(),
        });
        details = Some(ReadToolDetails {
            truncation: Some(ReadTruncation {
                output_bytes: end,
                output_lines: 1,
                ..truncation
            }),
            image_unsupported_by_model: None,
        });
    } else if truncation.truncated {
        let end_line_display = start_line_display + truncation.output_lines as f64 - 1.0;
        let next_offset = end_line_display + 1.0;
        let limit_text = if truncation.truncated_by == Some(TruncatedBy::Lines) {
            String::new()
        } else {
            format!(" ({} limit)", format_size(limits.max_bytes))
        };
        diagnostics.push(ToolDiagnostic {
            severity: ToolDiagnosticSeverity::Info,
            code: Some("truncated".to_owned()),
            message: format!(
                "Showing lines {start_line_text}-{} of {}{limit_text}. Use offset={} to continue.",
                number_to_string(end_line_display),
                number_to_string(total_file_lines),
                number_to_string(next_offset)
            ),
            key_order: Default::default(),
        });
        details = Some(ReadToolDetails {
            truncation: Some(truncation),
            image_unsupported_by_model: None,
        });
    } else if let Some(user_limited_lines) = user_limited_lines
        && start_line + user_limited_lines < total_file_lines
    {
        let remaining = total_file_lines - (start_line + user_limited_lines);
        let next_offset = start_line + user_limited_lines + 1.0;
        diagnostics.push(ToolDiagnostic {
            severity: ToolDiagnosticSeverity::Info,
            code: None,
            message: format!(
                "{} more lines in file. Use offset={} to continue.",
                number_to_string(remaining),
                number_to_string(next_offset)
            ),
            key_order: Default::default(),
        });
    }

    Ok(ToolExecutionResult {
        output: Some(if output_text.is_empty() {
            Vec::new().into()
        } else {
            vec![TextOrImageContent::Text(TextContent::new(
                output_text.clone(),
            ))]
            .into()
        }),
        structured_output: Some(JsonValue::String(output_text)),
        details: details.as_ref().map(ReadToolDetails::to_json),
        diagnostics: Some(diagnostics),
        ..ToolExecutionResult::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_follow_javascript() {
        assert_eq!(slice_index(f64::NAN), 0.0);
        assert_eq!(slice_index(-2.5), -2.0);
        assert!(is_safe_integer(3.0));
        assert!(!is_safe_integer(1e20));
        assert!(!is_safe_integer(1.5));
        assert!(js_min(f64::NAN, 1.0).is_nan());
        assert!(js_max(1.0, f64::NAN).is_nan());
    }

    #[test]
    fn describes_the_formats_it_reads() {
        let tool = create_read_tool(ReadToolOptions::default());
        assert!(tool.description.contains("(jpg, png, gif, webp)"));
        assert!(tool.description.contains("2000 lines or 50KB"));
    }
}
