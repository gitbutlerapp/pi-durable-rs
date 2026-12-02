//! Port of packages/durable/test/tools-read-differential.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream: the tool runs through `execute_read`, the body of its `execute`, so the trials can pass
//! offsets and limits JSON cannot carry (NaN), as upstream passes them to `execute`.

use std::sync::Arc;

use chord::context::BACKGROUND_CONTEXT;
use chord::output::character_end;
use pi_ai::types::{ImageContent, TextContent, TextOrImageContent};
use pi_durable::env::ExecutionEnv;
use pi_durable::env::decode::TextDecoder;
use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
use pi_durable::harness::types::{
    ToolDiagnostic, ToolDiagnosticSeverity, ToolExecutionApi, ToolExecutionResult, ToolReturn,
};
use pi_durable::tools::image::detect_supported_image_mime_type;
use pi_durable::tools::image_processor::to_base64;
use pi_durable::tools::read::{ReadToolInput, ReadToolOptions, execute_read};
use pi_durable::truncate::{
    DEFAULT_MAX_BYTES, TruncatedBy, TruncationOptions, format_size, truncate_head,
};
use pi_js::number_to_string;
use serde_json::json;

use crate::tools::fake_api;

/// `new TextDecoder().decode(bytes)`: the WHATWG decoder, dropping a leading byte-order mark.
fn decode(bytes: &[u8]) -> String {
    TextDecoder::default().decode(bytes, false)
}

/// `Array.prototype.slice`'s relative index: NaN is 0, fractions truncate, negatives count from the end.
fn relative_index(value: f64, length: usize) -> usize {
    let value = if value.is_nan() { 0.0 } else { value.trunc() };
    if value < 0.0 {
        (length as f64 + value).max(0.0) as usize
    } else {
        value.min(length as f64) as usize
    }
}

fn js_min(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        f64::NAN
    } else {
        a.min(b)
    }
}

/// The `read` tool before bounded reads, kept as the reference: it decodes the whole file, splits it into lines, and
/// truncates the selection. The tool must give the same result while reading only a bounded part of the file.
fn reference_read(
    bytes: &[u8],
    path: &str,
    offset: Option<f64>,
    limit: Option<f64>,
) -> Result<ToolExecutionResult, String> {
    if let Some(mime_type) = detect_supported_image_mime_type(bytes) {
        let block = ImageContent::new(to_base64(bytes), mime_type);
        return Ok(ToolExecutionResult {
            structured_output: Some(serde_json::to_value(&block).unwrap()),
            output: Some(vec![TextOrImageContent::Image(block)].into()),
            diagnostics: Some(vec![ToolDiagnostic {
                severity: ToolDiagnosticSeverity::Info,
                code: Some("image".to_owned()),
                message: format!("Read image file [{mime_type}]."),
                key_order: Default::default(),
            }]),
            ..ToolExecutionResult::default()
        });
    }
    let text_content = decode(bytes);
    let all_lines: Vec<&str> = text_content.split('\n').collect();
    let total_file_lines = all_lines.len() as f64;
    let start_line = match offset {
        Some(offset) if offset != 0.0 && !offset.is_nan() => (offset - 1.0).max(0.0),
        _ => 0.0,
    };
    let start_line_display = number_to_string(start_line + 1.0);
    if start_line >= total_file_lines {
        return Err(format!(
            "Offset {} is beyond end of file ({} lines total)",
            number_to_string(offset.unwrap()),
            all_lines.len()
        ));
    }
    let slice = |end: f64| {
        let from = relative_index(start_line, all_lines.len());
        let to = relative_index(end, all_lines.len());
        if from < to {
            all_lines[from..to].join("\n")
        } else {
            String::new()
        }
    };
    let selected_content;
    let mut user_limited_lines = None;
    if let Some(limit) = limit {
        let end_line = js_min(start_line + limit, total_file_lines);
        selected_content = slice(end_line);
        user_limited_lines = Some(end_line - start_line);
    } else {
        selected_content = slice(total_file_lines);
    }
    let truncated = truncate_head(&selected_content, TruncationOptions::default());
    let mut truncation = serde_json::to_value(&truncated).unwrap();
    truncation.as_object_mut().unwrap().shift_remove("content");
    let mut diagnostics = Vec::new();
    let mut output_text = truncated.content.clone();
    let mut details = None;
    if truncated.first_line_exceeds_limit {
        let line = if start_line.trunc() == start_line {
            all_lines[start_line as usize]
        } else {
            ""
        };
        let line_bytes = line.as_bytes();
        let end = character_end(line_bytes, DEFAULT_MAX_BYTES);
        output_text = decode(&line_bytes[..end.min(line_bytes.len())]);
        diagnostics.push(ToolDiagnostic {
            severity: ToolDiagnosticSeverity::Warn,
            code: Some("truncated".to_owned()),
            message: format!(
                "Line {start_line_display} is {}, exceeds the {} limit; showing its first {}. Use bash: sed -n '{start_line_display}p' {path} | tail -c +{}",
                format_size(line_bytes.len()),
                format_size(DEFAULT_MAX_BYTES),
                format_size(end),
                end + 1
            ),
            key_order: Default::default(),
        });
        truncation["outputBytes"] = json!(end);
        truncation["outputLines"] = json!(1);
        details = Some(json!({ "truncation": truncation }));
    } else if truncated.truncated {
        let end_line_display = start_line + 1.0 + truncated.output_lines as f64 - 1.0;
        let next_offset = end_line_display + 1.0;
        let limit_text = if truncated.truncated_by == Some(TruncatedBy::Lines) {
            String::new()
        } else {
            format!(" ({} limit)", format_size(DEFAULT_MAX_BYTES))
        };
        diagnostics.push(ToolDiagnostic {
            severity: ToolDiagnosticSeverity::Info,
            code: Some("truncated".to_owned()),
            message: format!(
                "Showing lines {start_line_display}-{} of {}{limit_text}. Use offset={} to continue.",
                number_to_string(end_line_display),
                number_to_string(total_file_lines),
                number_to_string(next_offset)
            ),
            key_order: Default::default(),
        });
        details = Some(json!({ "truncation": truncation }));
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
        structured_output: Some(json!(output_text)),
        details,
        diagnostics: Some(diagnostics),
        ..ToolExecutionResult::default()
    })
}

/// mulberry32, as upstream's `random(seed)`.
fn random(seed: u32) -> impl FnMut() -> f64 {
    let mut state = seed;
    move || {
        state = state.wrapping_add(0x6d2b79f5);
        let mut t = state;
        t = (t ^ (t >> 15)).wrapping_mul(t | 1);
        t ^= t.wrapping_add((t ^ (t >> 7)).wrapping_mul(t | 61));
        f64::from(t ^ (t >> 14)) / 4_294_967_296.0
    }
}

const PIECES: &[&[u8]] = &[
    &[0x0a],
    &[0x0a],
    &[0x61],
    &[0x62, 0x63, 0x64, 0x65],
    &[0xef, 0xbb, 0xbf],
    &[0xc3, 0xa9],
    &[0xe2, 0x82, 0xac],
    &[0xf0, 0x9f, 0x98, 0x80],
    &[0xe2, 0x82],
    &[0xff],
    &[0x0d, 0x0a],
];

/// `Math.floor(next() * length)`.
fn pick(next: &mut impl FnMut() -> f64, length: usize) -> usize {
    (next() * length as f64).floor() as usize
}

/// Mostly small files, some over the line limit, some over the byte limit, some with one huge line.
fn random_file(next: &mut impl FnMut() -> f64) -> Vec<u8> {
    let kind = next();
    if kind < 0.1 {
        let mut bytes = vec![0xef, 0xbb, 0xbf];
        bytes.extend("x\n".repeat(2100).as_bytes());
        return bytes;
    }
    if kind < 0.2 {
        let mut line = vec![0x61; DEFAULT_MAX_BYTES + 200 + pick(next, 400)];
        let index = DEFAULT_MAX_BYTES - 1 + pick(next, 3);
        line[index] = 0xc3;
        line.extend([0x0a, 0x62]);
        return line;
    }
    if kind < 0.3 {
        return format!("{}\n", "0123456789".repeat(30))
            .repeat(200)
            .into_bytes();
    }
    let mut bytes = Vec::new();
    let pieces = pick(next, 80);
    for _ in 0..pieces {
        bytes.extend_from_slice(PIECES[pick(next, PIECES.len())]);
    }
    bytes
}

const OFFSETS: [Option<f64>; 12] = [
    None,
    Some(0.0),
    Some(1.0),
    Some(2.0),
    Some(3.0),
    Some(2.5),
    Some(-4.0),
    Some(50.0),
    Some(2001.0),
    Some(3000.0),
    Some(1e20),
    Some(f64::NAN),
];
const LIMITS: [Option<f64>; 12] = [
    None,
    Some(0.0),
    Some(1.0),
    Some(2.0),
    Some(-3.0),
    Some(-1e20),
    Some(1.5),
    Some(7.0),
    Some(2000.0),
    Some(2500.0),
    Some(1e20),
    Some(f64::NAN),
];

fn api_for(env: &Arc<NodeExecutionEnv>) -> Arc<dyn ToolExecutionApi> {
    let env: Arc<dyn ExecutionEnv> = env.clone();
    fake_api(Some(env))
}

async fn actual(
    env: &Arc<NodeExecutionEnv>,
    path: &str,
    offset: Option<f64>,
    limit: Option<f64>,
) -> Result<ToolExecutionResult, String> {
    let input = ReadToolInput {
        path: path.to_owned(),
        offset,
        limit,
    };
    match execute_read(
        &ReadToolOptions::default(),
        input,
        api_for(env),
        BACKGROUND_CONTEXT.clone(),
    )
    .await
    {
        Ok(ToolReturn::Result(result)) => Ok(result),
        Ok(_) => panic!("read never parks"),
        Err(error) => Err(error.to_string()),
    }
}

fn node_env(cwd: &std::path::Path) -> Arc<NodeExecutionEnv> {
    Arc::new(NodeExecutionEnv::new(NodeExecutionEnvOptions {
        cwd: cwd.to_string_lossy().into_owned(),
        ..NodeExecutionEnvOptions::default()
    }))
}

mod read_tool {
    use super::*;

    #[tokio::test]
    async fn returns_exactly_what_reading_the_whole_file_returned() {
        let cwd = tempfile::Builder::new()
            .prefix("pi-durable-read-")
            .tempdir()
            .unwrap();
        let env = node_env(cwd.path());
        for seed in 1..=400 {
            let mut next = random(seed);
            let file = random_file(&mut next);
            std::fs::write(cwd.path().join("f.txt"), &file).unwrap();
            for _ in 0..4 {
                let offset = OFFSETS[pick(&mut next, OFFSETS.len())];
                let limit = LIMITS[pick(&mut next, LIMITS.len())];
                let actual = actual(&env, "f.txt", offset, limit).await;
                let expected = reference_read(&file, "f.txt", offset, limit);
                assert_eq!(
                    actual, expected,
                    "seed {seed} offset {offset:?} limit {limit:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn detects_animated_pngs_whose_actl_chunk_lies_far_beyond_the_header() {
        let cwd = tempfile::Builder::new()
            .prefix("pi-durable-read-")
            .tempdir()
            .unwrap();
        let chunk = |kind: &str, length: u32| {
            let mut bytes = length.to_be_bytes().to_vec();
            bytes.extend(kind.as_bytes());
            bytes.extend(vec![0; length as usize + 4]);
            bytes
        };
        let mut png = vec![0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
        png.extend(chunk("IHDR", 13));
        png.extend(chunk("iCCP", 200_000));
        png.extend(chunk("acTL", 8));
        png.extend(chunk("IDAT", 10));
        std::fs::write(cwd.path().join("a.png"), &png).unwrap();
        let env = node_env(cwd.path());
        let actual = actual(&env, "a.png", None, None).await;
        assert_eq!(actual, reference_read(&png, "a.png", None, None));
    }
}
