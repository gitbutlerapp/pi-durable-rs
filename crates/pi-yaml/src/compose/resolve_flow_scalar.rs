//! Port of yaml 2.9.0 dist/compose/resolve-flow-scalar.js.
//!
//! Deviation: JavaScript strings can hold lone surrogates, Rust strings can't. A `\uD83D\uDE00` escape pair still
//! makes one character; a lone surrogate escape gives U+FFFD.

use super::composer::{ErrorSource, OnError, len};
use super::resolve_end::resolve_end;
use crate::nodes::node::ScalarType;
use crate::parse::cst::{Token, TokenType};

pub struct ResolvedScalar {
    pub value: String,
    pub ty: Option<ScalarType>,
    pub comment: String,
    pub range: [usize; 3],
}

pub fn resolve_flow_scalar(scalar: &Token, strict: bool, on_error: &mut OnError) -> ResolvedScalar {
    let offset = scalar.offset;
    let source = &scalar.source;
    let mut rel_error = |rel: usize, code: &'static str, msg: String| {
        on_error.error(ErrorSource::Offset(offset + rel), code, msg)
    };
    let (ty, value) = match scalar.ty {
        TokenType::Scalar => (ScalarType::Plain, plain_value(source, &mut rel_error)),
        TokenType::SingleQuotedScalar => (
            ScalarType::QuoteSingle,
            single_quoted_value(source, &mut rel_error),
        ),
        TokenType::DoubleQuotedScalar => (
            ScalarType::QuoteDouble,
            double_quoted_value(source, &mut rel_error),
        ),
        _ => {
            on_error.error(
                ErrorSource::Token(scalar),
                "UNEXPECTED_TOKEN",
                format!(
                    "Expected a flow scalar value, but found: {}",
                    scalar.ty.as_str()
                ),
            );
            let end = offset + len(source);
            return ResolvedScalar {
                value: String::new(),
                ty: None,
                comment: String::new(),
                range: [offset, end, end],
            };
        }
    };
    let value_end = offset + len(source);
    let re = resolve_end(scalar.end.as_deref(), value_end, strict, on_error);
    ResolvedScalar {
        value,
        ty: Some(ty),
        comment: re.comment,
        range: [offset, value_end, re.offset],
    }
}

type RelError<'a> = dyn FnMut(usize, &'static str, String) + 'a;

fn plain_value(source: &str, on_error: &mut RelError<'_>) -> String {
    let first = source.chars().next();
    let bad_char = match first {
        Some('\t') => "a tab character".to_owned(),
        Some(',') => "flow indicator character ,".to_owned(),
        Some('%') => "directive indicator character %".to_owned(),
        Some(c @ ('|' | '>')) => format!("block scalar indicator {c}"),
        Some(c @ ('@' | '`')) => format!("reserved character {c}"),
        _ => String::new(),
    };
    if !bad_char.is_empty() {
        on_error(
            0,
            "BAD_SCALAR_START",
            format!("Plain value cannot start with {bad_char}"),
        );
    }
    fold_lines(source)
}

fn single_quoted_value(source: &str, on_error: &mut RelError<'_>) -> String {
    let chars: Vec<char> = source.chars().collect();
    if chars.last() != Some(&'\'') || chars.len() == 1 {
        on_error(
            chars.len(),
            "MISSING_CHAR",
            "Missing closing 'quote".to_owned(),
        );
    }
    // source.slice(1, -1)
    let inner: String = if chars.len() >= 2 {
        chars[1..chars.len() - 1].iter().collect()
    } else {
        String::new()
    };
    fold_lines(&inner).replace("''", "'")
}

fn is_ws(c: char) -> bool {
    c == ' ' || c == '\t'
}

/// `foldLines`: the three regular expressions of upstream, as loops.
fn fold_lines(source: &str) -> String {
    let chars: Vec<char> = source.chars().collect();
    // first = /(.*?)(?<![ \t])[ \t]*\r?\n/sy: the text up to the first \n, without trailing [ \t] and a \r.
    let Some(nl) = chars.iter().position(|&c| c == '\n') else {
        return source.to_owned();
    };
    // `(.*?)` is lazy and `.` with the s flag matches \r too, so the \r is only dropped when it directly precedes
    // the \n after the trailing spaces: "a \r\n" gives "a", "a\r \n" gives "a\r".
    let first_end = {
        let mut end = nl;
        if end > 0 && chars[end - 1] == '\r' {
            end -= 1;
        }
        let mut e = end;
        while e > 0 && is_ws(chars[e - 1]) {
            e -= 1;
        }
        e
    };
    let mut res: String = chars[..first_end].iter().collect();
    let mut sep = " ".to_owned();
    let mut pos = nl + 1;
    // line = /[ \t]*(.*?)(?:(?<![ \t])[ \t]*)?\r?\n/sy
    while let Some(off) = chars[pos..].iter().position(|&c| c == '\n') {
        let nl = pos + off;
        let mut start = pos;
        while start < nl && is_ws(chars[start]) {
            start += 1;
        }
        let mut end = nl;
        if end > start && chars[end - 1] == '\r' {
            end -= 1;
        }
        while end > start && is_ws(chars[end - 1]) {
            end -= 1;
        }
        if start == end {
            if sep == "\n" {
                res += &sep;
            } else {
                sep = "\n".to_owned();
            }
        } else {
            res += &sep;
            res.extend(&chars[start..end]);
            sep = " ".to_owned();
        }
        pos = nl + 1;
    }
    // last = /[ \t]*(.*)/sy
    let mut start = pos;
    while start < chars.len() && is_ws(chars[start]) {
        start += 1;
    }
    res += &sep;
    res.extend(&chars[start..]);
    res
}

fn double_quoted_value(source: &str, on_error: &mut RelError<'_>) -> String {
    let src: Vec<char> = source.chars().collect();
    let at = |i: usize| src.get(i).copied();
    let mut res = String::new();
    let mut pending_high: Option<u32> = None;
    let push_str = |res: &mut String, pending_high: &mut Option<u32>, s: &str| {
        if pending_high.take().is_some() {
            res.push('\u{FFFD}');
        }
        res.push_str(s);
    };
    let mut i = 1;
    while i + 1 < src.len() {
        let ch = src[i];
        if ch == '\r' && at(i + 1) == Some('\n') {
            i += 1;
            continue;
        }
        if ch == '\n' {
            let (fold, offset) = fold_newline(&src, i);
            push_str(&mut res, &mut pending_high, &fold);
            i = offset;
        } else if ch == '\\' {
            i += 1;
            let mut next = at(i);
            if let Some(cc) = next.and_then(escape_code) {
                push_str(&mut res, &mut pending_high, cc);
            } else if next == Some('\n') {
                next = at(i + 1);
                while next == Some(' ') || next == Some('\t') {
                    i += 1;
                    next = at(i + 1);
                }
            } else if next == Some('\r') && at(i + 1) == Some('\n') {
                i += 1;
                next = at(i + 1);
                while next == Some(' ') || next == Some('\t') {
                    i += 1;
                    next = at(i + 1);
                }
            } else if matches!(next, Some('x' | 'u' | 'U')) {
                let length = match next {
                    Some('x') => 2,
                    Some('u') => 4,
                    _ => 8,
                };
                match parse_char_code(&src, i + 1, length, on_error) {
                    CharCode::Code(code) => {
                        if (0xDC00..0xE000).contains(&code)
                            && let Some(high) = pending_high.take()
                        {
                            let c = 0x10000 + ((high - 0xD800) << 10) + (code - 0xDC00);
                            res.push(char::from_u32(c).unwrap_or('\u{FFFD}'));
                        } else if (0xD800..0xDC00).contains(&code) {
                            if pending_high.replace(code).is_some() {
                                res.push('\u{FFFD}');
                            }
                        } else {
                            let s = char::from_u32(code).unwrap_or('\u{FFFD}').to_string();
                            push_str(&mut res, &mut pending_high, &s);
                        }
                    }
                    CharCode::Raw(raw) => push_str(&mut res, &mut pending_high, &raw),
                }
                i += length;
            } else {
                // source.substr(i - 1, 2)
                let raw: String = src[i - 1..(i + 1).min(src.len())].iter().collect();
                on_error(
                    i - 1,
                    "BAD_DQ_ESCAPE",
                    format!("Invalid escape sequence {raw}"),
                );
                push_str(&mut res, &mut pending_high, &raw);
            }
        } else if ch == ' ' || ch == '\t' {
            let ws_start = i;
            let mut next = at(i + 1);
            while next == Some(' ') || next == Some('\t') {
                i += 1;
                next = at(i + 1);
            }
            if next != Some('\n') && !(next == Some('\r') && at(i + 2) == Some('\n')) {
                let s: String = if i > ws_start {
                    src[ws_start..=i].iter().collect()
                } else {
                    ch.to_string()
                };
                push_str(&mut res, &mut pending_high, &s);
            }
        } else {
            push_str(&mut res, &mut pending_high, &ch.to_string());
        }
        i += 1;
    }
    if pending_high.is_some() {
        res.push('\u{FFFD}');
    }
    if src.last() != Some(&'"') || src.len() == 1 {
        on_error(
            src.len(),
            "MISSING_CHAR",
            "Missing closing \"quote".to_owned(),
        );
    }
    res
}

/// Fold a single newline into a space, multiple newlines to N - 1 newlines. Presumes `source[offset] === '\n'`.
fn fold_newline(source: &[char], mut offset: usize) -> (String, usize) {
    let mut fold = String::new();
    let mut ch = source.get(offset + 1).copied();
    while matches!(ch, Some(' ' | '\t' | '\n' | '\r')) {
        if ch == Some('\r') && source.get(offset + 2) != Some(&'\n') {
            break;
        }
        if ch == Some('\n') {
            fold.push('\n');
        }
        offset += 1;
        ch = source.get(offset + 1).copied();
    }
    if fold.is_empty() {
        fold.push(' ');
    }
    (fold, offset)
}

fn escape_code(c: char) -> Option<&'static str> {
    Some(match c {
        '0' => "\0",
        'a' => "\x07",
        'b' => "\x08",
        'e' => "\x1b",
        'f' => "\x0c",
        'n' => "\n",
        'r' => "\r",
        't' => "\t",
        'v' => "\x0b",
        'N' => "\u{0085}",
        '_' => "\u{00a0}",
        'L' => "\u{2028}",
        'P' => "\u{2029}",
        ' ' => " ",
        '"' => "\"",
        '/' => "/",
        '\\' => "\\",
        '\t' => "\t",
        _ => return None,
    })
}

enum CharCode {
    Code(u32),
    Raw(String),
}

fn parse_char_code(
    source: &[char],
    offset: usize,
    length: usize,
    on_error: &mut RelError<'_>,
) -> CharCode {
    let cc: String = source.iter().skip(offset).take(length).collect();
    let ok = cc.chars().count() == length && cc.chars().all(|c| c.is_ascii_hexdigit());
    let code = if ok {
        u32::from_str_radix(&cc, 16).ok()
    } else {
        None
    };
    match code {
        Some(code) if code <= 0x10FFFF => CharCode::Code(code),
        _ => {
            let raw: String = source.iter().skip(offset - 2).take(length + 2).collect();
            on_error(
                offset - 2,
                "BAD_DQ_ESCAPE",
                format!("Invalid escape sequence {raw}"),
            );
            CharCode::Raw(raw)
        }
    }
}
