//! Port of yaml 2.9.0 dist/compose/resolve-block-scalar.js.

use super::composer::{ComposeContext, ErrorSource, OnError, len};
use super::resolve_flow_scalar::ResolvedScalar;
use crate::nodes::node::ScalarType;
use crate::parse::cst::{Token, TokenType};

pub fn resolve_block_scalar(
    ctx: &ComposeContext,
    scalar: &Token,
    on_error: &mut OnError,
) -> ResolvedScalar {
    let start = scalar.offset;
    let Some(header) = parse_block_scalar_header(scalar, ctx.strict, on_error) else {
        return ResolvedScalar {
            value: String::new(),
            ty: None,
            comment: String::new(),
            range: [start, start, start],
        };
    };
    let ty = if header.mode == '>' {
        ScalarType::BlockFolded
    } else {
        ScalarType::BlockLiteral
    };
    let lines = if scalar.source.is_empty() {
        Vec::new()
    } else {
        split_lines(&scalar.source)
    };
    let mut chomp_start = lines.len();
    for i in (0..lines.len()).rev() {
        let content = &lines[i].1;
        if content.is_empty() || content == "\r" {
            chomp_start = i;
        } else {
            break;
        }
    }
    if chomp_start == 0 {
        let value = if header.chomp == Some('+') && !lines.is_empty() {
            "\n".repeat(1.max(lines.len() - 1))
        } else {
            String::new()
        };
        let mut end = start + header.length;
        if !scalar.source.is_empty() {
            end += len(&scalar.source);
        }
        return ResolvedScalar {
            value,
            ty: Some(ty),
            comment: header.comment,
            range: [start, end, end],
        };
    }
    let mut trim_indent = scalar.indent + header.indent;
    let mut offset = scalar.offset + header.length;
    let mut content_start = 0;
    for (i, (indent, content)) in lines.iter().enumerate().take(chomp_start) {
        let indent_len = indent.len();
        if content.is_empty() || content == "\r" {
            if header.indent == 0 && indent_len > trim_indent {
                trim_indent = indent_len;
            }
        } else {
            if indent_len < trim_indent {
                on_error.error(
                    ErrorSource::Offset(offset + indent_len),
                    "MISSING_CHAR",
                    "Block scalars with more-indented leading empty lines must use an explicit indentation indicator",
                );
            }
            if header.indent == 0 {
                trim_indent = indent_len;
            }
            content_start = i;
            if trim_indent == 0 && !ctx.at_root {
                on_error.error(
                    ErrorSource::Offset(offset),
                    "BAD_INDENT",
                    "Block scalar values in collections must be indented",
                );
            }
            break;
        }
        offset += indent_len + len(content) + 1;
    }
    // Include trailing more-indented empty lines in content. The loop bound reads the updated `chompStart`.
    let mut i = lines.len();
    while i > chomp_start {
        i -= 1;
        if lines[i].0.len() > trim_indent {
            chomp_start = i + 1;
        }
    }
    let slice = |s: &str, from: usize| -> String { s.get(from..).unwrap_or("").to_owned() };
    let mut value = String::new();
    let mut sep = "";
    let mut prev_more_indented = false;
    for line in lines.iter().take(content_start) {
        value += &slice(&line.0, trim_indent);
        value.push('\n');
    }
    for line in lines.iter().take(chomp_start).skip(content_start) {
        let (mut indent, mut content) = (line.0.as_str(), line.1.as_str());
        offset += indent.len() + len(content) + 1;
        let crlf = content.ends_with('\r');
        if crlf {
            content = &content[..content.len() - 1];
        }
        if !content.is_empty() && indent.len() < trim_indent {
            let src = if header.indent != 0 {
                "explicit indentation indicator"
            } else {
                "first line"
            };
            on_error.error(
                ErrorSource::Offset(offset - len(content) - if crlf { 2 } else { 1 }),
                "BAD_INDENT",
                format!("Block scalar lines must not be less indented than their {src}"),
            );
            indent = "";
        }
        if ty == ScalarType::BlockLiteral {
            value += sep;
            value += &slice(indent, trim_indent);
            value += content;
            sep = "\n";
        } else if indent.len() > trim_indent || content.starts_with('\t') {
            if sep == " " {
                sep = "\n";
            } else if !prev_more_indented && sep == "\n" {
                sep = "\n\n";
            }
            value += sep;
            value += &slice(indent, trim_indent);
            value += content;
            sep = "\n";
            prev_more_indented = true;
        } else if content.is_empty() {
            if sep == "\n" {
                value.push('\n');
            } else {
                sep = "\n";
            }
        } else {
            value += sep;
            value += content;
            sep = " ";
            prev_more_indented = false;
        }
    }
    match header.chomp {
        Some('-') => {}
        Some('+') => {
            for line in lines.iter().skip(chomp_start) {
                value.push('\n');
                value += &slice(&line.0, trim_indent);
            }
            if !value.ends_with('\n') {
                value.push('\n');
            }
        }
        _ => value.push('\n'),
    }
    let end = start + header.length + len(&scalar.source);
    ResolvedScalar {
        value,
        ty: Some(ty),
        comment: header.comment,
        range: [start, end, end],
    }
}

struct BlockScalarHeader {
    mode: char,
    indent: usize,
    chomp: Option<char>,
    comment: String,
    length: usize,
}

fn parse_block_scalar_header(
    scalar: &Token,
    strict: bool,
    on_error: &mut OnError,
) -> Option<BlockScalarHeader> {
    let props = &scalar.props;
    if props.first().map(|p| p.ty) != Some(TokenType::BlockScalarHeader) {
        if let Some(first) = props.first() {
            on_error.error(
                ErrorSource::Token(first),
                "IMPOSSIBLE",
                "Block scalar header not found",
            );
        }
        return None;
    }
    let source = &props[0].source;
    let chars: Vec<char> = source.chars().collect();
    let mode = chars[0];
    let mut indent = 0;
    let mut chomp: Option<char> = None;
    let mut error: Option<usize> = None;
    for (i, &ch) in chars.iter().enumerate().skip(1) {
        if chomp.is_none() && (ch == '-' || ch == '+') {
            chomp = Some(ch);
        } else {
            // Number(ch): a digit, or 0 for whitespace, or NaN.
            let n = ch.to_digit(10).map(|d| d as usize).unwrap_or(0);
            if indent == 0 && n != 0 {
                indent = n;
            } else if error.is_none() {
                error = Some(scalar.offset + i);
            }
        }
    }
    if let Some(error) = error {
        on_error.error(
            ErrorSource::Offset(error),
            "UNEXPECTED_TOKEN",
            format!("Block scalar header includes extra characters: {source}"),
        );
    }
    let mut has_space = false;
    let mut comment = String::new();
    let mut length = chars.len();
    for token in &props[1..] {
        match token.ty {
            TokenType::Space => {
                has_space = true;
                length += len(&token.source);
            }
            TokenType::Newline => length += len(&token.source),
            TokenType::Comment => {
                if strict && !has_space {
                    on_error.error(
                        ErrorSource::Token(token),
                        "MISSING_CHAR",
                        "Comments must be separated from other tokens by white space characters",
                    );
                }
                length += len(&token.source);
                comment = token.source.chars().skip(1).collect();
            }
            TokenType::Error => {
                on_error.error(
                    ErrorSource::Token(token),
                    "UNEXPECTED_TOKEN",
                    token.message.clone(),
                );
                length += len(&token.source);
            }
            _ => {
                on_error.error(
                    ErrorSource::Token(token),
                    "UNEXPECTED_TOKEN",
                    format!(
                        "Unexpected token in block scalar header: {}",
                        token.ty.as_str()
                    ),
                );
                length += len(&token.source);
            }
        }
    }
    Some(BlockScalarHeader {
        mode,
        indent,
        chomp,
        comment,
        length,
    })
}

/// `splitLines`: lines as `[indent, content]`, split at `\n` followed by spaces.
fn split_lines(source: &str) -> Vec<(String, String)> {
    let mut lines = Vec::new();
    let mut parts = source.split('\n');
    let first = parts.next().unwrap_or("");
    let n = first.len() - first.trim_start_matches(' ').len();
    lines.push((first[..n].to_owned(), first[n..].to_owned()));
    for part in parts {
        let n = part.len() - part.trim_start_matches(' ').len();
        lines.push((part[..n].to_owned(), part[n..].to_owned()));
    }
    lines
}
