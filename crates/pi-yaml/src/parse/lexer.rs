//! Port of yaml 2.9.0 dist/parse/lexer.js.
//!
//! The buffer holds the source as UTF-16 code units, as a JavaScript string does, so every lookup such as
//! `this.buffer[i + 1]` sees what upstream sees: after an emoji that is its low surrogate, not the next character.
//! The lexemes it returns never split a surrogate pair, since the lexer only cuts the input next to ASCII
//! characters, so the parser can count their lengths in chars. `unit` reads a code unit as a `char`, with
//! U+FFFD for a surrogate (no lexer test matches either), and `None` stands for JavaScript's `undefined` when an
//! index is past either end of the buffer.
//!
//! `lex` always runs on the complete input, as `lex(source, incomplete = false)` does, so `atEnd` is always true.
//! The paths that buffer incomplete input (`setNext`, `next`, `atEnd` checks) can't run then and are left out.

use super::cst;

/*
START -> stream

stream
  directive -> line-end -> stream
  indent + line-end -> stream
  [else] -> line-start

line-end
  comment -> line-end
  newline -> .
  input-end -> END

line-start
  doc-start -> doc
  doc-end -> stream
  [else] -> indent -> block-start

block-start
  seq-item-start -> block-start
  explicit-key-start -> block-start
  map-value-start -> block-start
  [else] -> doc

doc
  line-end -> line-start
  spaces -> doc
  anchor -> doc
  tag -> doc
  flow-start -> flow -> doc
  flow-end -> error -> doc
  seq-item-start -> error -> doc
  explicit-key-start -> error -> doc
  map-value-start -> doc
  alias -> doc
  quote-start -> quoted-scalar -> doc
  block-scalar-header -> line-end -> block-scalar(min) -> line-start
  [else] -> plain-scalar(false, min) -> doc

flow
  line-end -> flow
  spaces -> flow
  anchor -> flow
  tag -> flow
  flow-start -> flow -> flow
  flow-end -> .
  seq-item-start -> error -> flow
  explicit-key-start -> flow
  map-value-start -> flow
  alias -> flow
  quote-start -> quoted-scalar -> flow
  comma -> flow
  [else] -> plain-scalar(true, 0) -> flow

quoted-scalar
  quote-end -> .
  [else] -> quoted-scalar

block-scalar(min)
  newline + peek(indent < min) -> .
  [else] -> block-scalar(min)

plain-scalar(is-flow, min)
  scalar-end(is-flow) -> .
  peek(newline + (indent < min)) -> .
  [else] -> plain-scalar(min)
*/

fn is_empty(ch: Option<char>) -> bool {
    matches!(ch, None | Some(' ' | '\n' | '\r' | '\t'))
}

fn is_hex_digit(ch: Option<char>) -> bool {
    ch.is_some_and(|ch| ch.is_ascii_hexdigit())
}

fn is_tag_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || "-#;/?:@&=+$_.!~*'()".contains(ch)
}

fn is_flow_indicator_char(ch: Option<char>) -> bool {
    matches!(ch, Some(',' | '[' | ']' | '{' | '}'))
}

fn is_invalid_anchor_char(ch: char) -> bool {
    matches!(ch, ' ' | ',' | '[' | ']' | '{' | '}' | '\n' | '\r' | '\t')
}

fn is_not_anchor_char(ch: Option<char>) -> bool {
    ch.is_none_or(is_invalid_anchor_char)
}

/// The lexer's states, upstream's `next` strings. `line-start`, `quoted-scalar`, `block-scalar` and
/// `plain-scalar` are only returned by `setNext` on incomplete input, so they are left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Stream,
    BlockStart,
    Doc,
    Flow,
}

/// A line `getLine` returned: the buffer from `start` up to `end`, without the line break.
#[derive(Debug, Clone, Copy)]
struct Line {
    start: usize,
    end: usize,
}

impl Line {
    fn len(&self) -> usize {
        self.end - self.start
    }
}

/// Splits an input string into lexical tokens, i.e. smaller strings that are easily identifiable by
/// `cst::token_type`.
///
/// Lexing starts always in a "stream" context.
///
/// In addition to slices of the original input, the following control characters may also be emitted:
///
/// - `\x02` (Start of Text): A document starts with the next token
/// - `\x18` (Cancel): Unexpected end of flow-mode (indicates an error)
/// - `\x1f` (Unit Separator): Next token is a scalar value
/// - `\u{FEFF}` (Byte order mark): Emitted separately outside documents
#[derive(Debug, Default)]
pub struct Lexer {
    /// Explicit indent set in block scalar header, as an offset from the current minimum indent, so e.g. set to 1
    /// from a header `|2+`. Set to -1 if not explicitly set.
    block_scalar_indent: isize,
    /// Block scalars that include a + (keep) chomping indicator in their header include trailing empty lines, which
    /// are otherwise excluded from the scalar's contents.
    block_scalar_keep: bool,
    /// Current input.
    buffer: Vec<u16>,
    /// Flag noting whether the map value indicator : can immediately follow this node within a flow context.
    flow_key: bool,
    /// Count of surrounding flow collection levels.
    flow_level: usize,
    /// Minimum level of indentation required for next lines to be parsed as a part of the current scalar value.
    indent_next: usize,
    /// Indentation level of the current line.
    indent_value: usize,
    /// Position of the next \n character: `None` before it is looked up, `Some(None)` where upstream has -1.
    line_end_pos: Option<Option<usize>>,
    /// A pointer to `buffer`; the current position of the lexer.
    pos: usize,
    /// The lexemes emitted so far, upstream's `yield`s.
    out: Vec<String>,
}

impl Lexer {
    pub fn new() -> Self {
        Lexer {
            block_scalar_indent: -1,
            ..Lexer::default()
        }
    }

    /// Generate YAML tokens from the `source` string.
    pub fn lex(&mut self, source: &str) -> Vec<String> {
        if !source.is_empty() {
            self.buffer.extend(source.encode_utf16());
            self.line_end_pos = None;
        }
        let mut next = State::Stream;
        while self.has_chars(1) {
            next = self.parse_next(next);
        }
        std::mem::take(&mut self.out)
    }

    /// `this.buffer[i]`, `None` past the end.
    fn unit(&self, i: usize) -> Option<char> {
        self.buffer
            .get(i)
            .map(|&unit| char::from_u32(u32::from(unit)).unwrap_or('\u{FFFD}'))
    }

    /// `this.buffer[i]`, `None` past either end.
    fn at(&self, i: isize) -> Option<char> {
        if i < 0 { None } else { self.unit(i as usize) }
    }

    /// `this.buffer.indexOf(ch, from)`.
    fn index_of(&self, ch: char, from: usize) -> Option<usize> {
        self.buffer
            .get(from..)
            .and_then(|rest| rest.iter().position(|&c| u32::from(c) == u32::from(ch)))
            .map(|i| i + from)
    }

    /// `this.buffer.substring(start, end)` or `substr`, clamped to the buffer.
    fn text(&self, start: usize, end: usize) -> String {
        let end = end.min(self.buffer.len());
        if start >= end {
            return String::new();
        }
        String::from_utf16_lossy(&self.buffer[start..end])
    }

    /// `line[n]`.
    fn line_at(&self, line: Line, n: usize) -> Option<char> {
        if n < line.len() {
            self.unit(line.start + n)
        } else {
            None
        }
    }

    fn yield_(&mut self, lexeme: impl Into<String>) {
        self.out.push(lexeme.into());
    }

    fn at_line_end(&self) -> bool {
        let mut i = self.pos as isize;
        let mut ch = self.at(i);
        while ch == Some(' ') || ch == Some('\t') {
            i += 1;
            ch = self.at(i);
        }
        if ch.is_none() || ch == Some('#') || ch == Some('\n') {
            return true;
        }
        if ch == Some('\r') {
            return self.at(i + 1) == Some('\n');
        }
        false
    }

    fn char_at(&self, n: usize) -> Option<char> {
        self.unit(self.pos + n)
    }

    /// Returns `None` where upstream returns -1.
    fn continue_scalar(&self, offset: usize) -> Option<usize> {
        let mut ch = self.unit(offset);
        if self.indent_next > 0 {
            let mut indent = 0;
            while ch == Some(' ') {
                indent += 1;
                ch = self.unit(indent + offset);
            }
            if ch == Some('\r') {
                let next = self.unit(indent + offset + 1);
                if next == Some('\n') {
                    return Some(offset + indent + 1);
                }
            }
            return if ch == Some('\n') || indent >= self.indent_next {
                Some(offset + indent)
            } else {
                None
            };
        }
        if ch == Some('-') || ch == Some('.') {
            let dt = self.text(offset, offset + 3);
            if (dt == "---" || dt == "...") && is_empty(self.unit(offset + 3)) {
                return None;
            }
        }
        Some(offset)
    }

    fn get_line(&mut self) -> Line {
        let end = match self.line_end_pos {
            Some(end) if end.is_none_or(|end| end >= self.pos) => end,
            _ => {
                let end = self.index_of('\n', self.pos);
                self.line_end_pos = Some(end);
                end
            }
        };
        let Some(mut end) = end else {
            return Line {
                start: self.pos,
                end: self.buffer.len().max(self.pos),
            };
        };
        if end > 0 && self.unit(end - 1) == Some('\r') {
            end -= 1;
        }
        // `substring` swaps its arguments when the end comes first.
        Line {
            start: self.pos.min(end),
            end: end.max(self.pos),
        }
    }

    fn has_chars(&self, n: usize) -> bool {
        self.pos + n <= self.buffer.len()
    }

    fn peek(&self, n: usize) -> String {
        self.text(self.pos, self.pos + n)
    }

    fn parse_next(&mut self, next: State) -> State {
        match next {
            State::Stream => self.parse_stream(),
            State::BlockStart => self.parse_block_start(),
            State::Doc => self.parse_document(),
            State::Flow => self.parse_flow_collection(),
        }
    }

    fn parse_stream(&mut self) -> State {
        let mut line = self.get_line();
        if self.line_at(line, 0) == Some('\u{FEFF}') {
            self.push_count(1);
            line.start += 1;
        }
        if self.line_at(line, 0) == Some('%') {
            let mut dir_end = line.len() as isize;
            let line_index_of = |from: isize| -> Option<isize> {
                (from.max(0) as usize..line.len())
                    .find(|&i| self.unit(line.start + i) == Some('#'))
                    .map(|i| i as isize)
            };
            let line_char = |i: isize| -> Option<char> {
                if i < 0 {
                    None
                } else {
                    self.line_at(line, i as usize)
                }
            };
            let mut cs = line_index_of(0);
            while let Some(c) = cs {
                let ch = line_char(c - 1);
                if ch == Some(' ') || ch == Some('\t') {
                    dir_end = c - 1;
                    break;
                } else {
                    cs = line_index_of(c + 1);
                }
            }
            loop {
                let ch = line_char(dir_end - 1);
                if ch == Some(' ') || ch == Some('\t') {
                    dir_end -= 1;
                } else {
                    break;
                }
            }
            let n = self.push_count(dir_end) + self.push_spaces(true);
            self.push_count(line.len() as isize - n as isize); // possible comment
            // Upstream calls `this.pushNewline()` here without `yield*`, which runs nothing; the next `stream`
            // state pushes the newline.
            return State::Stream;
        }
        if self.at_line_end() {
            let sp = self.push_spaces(true);
            self.push_count(line.len() as isize - sp as isize);
            self.push_newline();
            return State::Stream;
        }
        self.yield_(cst::DOCUMENT);
        self.parse_line_start()
    }

    fn parse_line_start(&mut self) -> State {
        let ch = self.char_at(0);
        if ch == Some('-') || ch == Some('.') {
            let s = self.peek(3);
            if (s == "---" || s == "...") && is_empty(self.char_at(3)) {
                self.push_count(3);
                self.indent_value = 0;
                self.indent_next = 0;
                return if s == "---" {
                    State::Doc
                } else {
                    State::Stream
                };
            }
        }
        self.indent_value = self.push_spaces(false);
        if self.indent_next > self.indent_value && !is_empty(self.char_at(1)) {
            self.indent_next = self.indent_value;
        }
        self.parse_block_start()
    }

    fn parse_block_start(&mut self) -> State {
        let ch0 = self.char_at(0);
        let ch1 = self.char_at(1);
        if matches!(ch0, Some('-' | '?' | ':')) && is_empty(ch1) {
            let n = self.push_count(1) + self.push_spaces(true);
            self.indent_next = self.indent_value + 1;
            self.indent_value += n;
            return State::BlockStart;
        }
        State::Doc
    }

    fn parse_document(&mut self) -> State {
        self.push_spaces(true);
        let line = self.get_line();
        let mut n = self.push_indicators();
        match self.line_at(line, n) {
            Some('#') | None => {
                if self.line_at(line, n) == Some('#') {
                    self.push_count(line.len() as isize - n as isize);
                }
                self.push_newline();
                self.parse_line_start()
            }
            Some('{' | '[') => {
                self.push_count(1);
                self.flow_key = false;
                self.flow_level = 1;
                State::Flow
            }
            Some('}' | ']') => {
                // this is an error
                self.push_count(1);
                State::Doc
            }
            Some('*') => {
                self.push_until(is_not_anchor_char);
                State::Doc
            }
            Some('"' | '\'') => self.parse_quoted_scalar(),
            Some('|' | '>') => {
                n += self.parse_block_scalar_header();
                n += self.push_spaces(true);
                self.push_count(line.len() as isize - n as isize);
                self.push_newline();
                self.parse_block_scalar()
            }
            _ => self.parse_plain_scalar(),
        }
    }

    fn parse_flow_collection(&mut self) -> State {
        let mut nl;
        let mut sp;
        let mut indent: isize = -1;
        loop {
            nl = self.push_newline();
            if nl > 0 {
                sp = self.push_spaces(false);
                self.indent_value = sp;
                indent = sp as isize;
            } else {
                sp = 0;
            }
            sp += self.push_spaces(true);
            if nl + sp == 0 {
                break;
            }
        }
        let line = self.get_line();
        let starts_with = |prefix: &str| {
            prefix
                .chars()
                .enumerate()
                .all(|(i, ch)| self.line_at(line, i) == Some(ch))
        };
        let first = self.line_at(line, 0);
        if (indent != -1 && indent < self.indent_next as isize && first != Some('#'))
            || (indent == 0
                && (starts_with("---") || starts_with("..."))
                && is_empty(self.line_at(line, 3)))
        {
            // Allowing for the terminal ] or } at the same (rather than greater)
            // indent level as the initial [ or { is technically invalid, but
            // failing here would be surprising to users.
            let at_flow_end_marker = indent == self.indent_next as isize - 1
                && self.flow_level == 1
                && (first == Some(']') || first == Some('}'));
            if !at_flow_end_marker {
                // this is an error
                self.flow_level = 0;
                self.yield_(cst::FLOW_END);
                return self.parse_line_start();
            }
        }
        let mut n = 0;
        while self.line_at(line, n) == Some(',') {
            n += self.push_count(1);
            n += self.push_spaces(true);
            self.flow_key = false;
        }
        n += self.push_indicators();
        match self.line_at(line, n) {
            None => State::Flow,
            Some('#') => {
                self.push_count(line.len() as isize - n as isize);
                State::Flow
            }
            Some('{' | '[') => {
                self.push_count(1);
                self.flow_key = false;
                self.flow_level += 1;
                State::Flow
            }
            Some('}' | ']') => {
                self.push_count(1);
                self.flow_key = true;
                self.flow_level = self.flow_level.saturating_sub(1);
                if self.flow_level > 0 {
                    State::Flow
                } else {
                    State::Doc
                }
            }
            Some('*') => {
                self.push_until(is_not_anchor_char);
                State::Flow
            }
            Some('"' | '\'') => {
                self.flow_key = true;
                self.parse_quoted_scalar()
            }
            Some(ch) => {
                if ch == ':' {
                    let next = self.char_at(1);
                    if self.flow_key || is_empty(next) || next == Some(',') {
                        self.flow_key = false;
                        self.push_count(1);
                        self.push_spaces(true);
                        return State::Flow;
                    }
                }
                self.flow_key = false;
                self.parse_plain_scalar()
            }
        }
    }

    fn parse_quoted_scalar(&mut self) -> State {
        let quote = self.char_at(0).unwrap_or('"');
        let mut end = self.index_of(quote, self.pos + 1);
        if quote == '\'' {
            while let Some(e) = end {
                if self.unit(e + 1) != Some('\'') {
                    break;
                }
                end = self.index_of('\'', e + 2);
            }
        } else {
            // double-quote
            while let Some(e) = end {
                let mut n = 0;
                while e > n && self.unit(e - 1 - n) == Some('\\') {
                    n += 1;
                }
                if n % 2 == 0 {
                    break;
                }
                end = self.index_of('"', e + 1);
            }
        }
        // Only looking for newlines within the quotes. `substring(0, -1)` is empty.
        let qb_len = end.unwrap_or(0);
        let qb_index_of = |from: usize| self.index_of('\n', from).filter(|&i| i < qb_len);
        let mut nl = qb_index_of(self.pos);
        if nl.is_some() {
            while let Some(n) = nl {
                let Some(cs) = self.continue_scalar(n + 1) else {
                    break;
                };
                nl = qb_index_of(cs);
            }
            if let Some(n) = nl {
                // this is an error caused by an unexpected unindent
                end = Some(n - if self.unit(n - 1) == Some('\r') { 2 } else { 1 });
            }
        }
        let end = end.unwrap_or(self.buffer.len());
        self.push_to_index(end + 1, false);
        if self.flow_level > 0 {
            State::Flow
        } else {
            State::Doc
        }
    }

    fn parse_block_scalar_header(&mut self) -> usize {
        self.block_scalar_indent = -1;
        self.block_scalar_keep = false;
        let mut i = self.pos;
        loop {
            i += 1;
            let ch = self.unit(i);
            if ch == Some('+') {
                self.block_scalar_keep = true;
            } else if let Some(d @ '1'..='9') = ch {
                self.block_scalar_indent = d as isize - '0' as isize - 1;
            } else if ch != Some('-') {
                break;
            }
        }
        self.push_until(|ch| is_empty(ch) || ch == Some('#'))
    }

    fn parse_block_scalar(&mut self) -> State {
        let mut nl = self.pos as isize - 1; // may be -1 if this.pos === 0
        let mut indent = 0;
        let mut i = self.pos as isize;
        'scan: while let Some(ch) = self.at(i) {
            match ch {
                ' ' => indent += 1,
                '\n' => {
                    nl = i;
                    indent = 0;
                }
                '\r' if self.at(i + 1) == Some('\n') => {}
                _ => break 'scan,
            }
            i += 1;
        }
        if indent >= self.indent_next {
            if self.block_scalar_indent == -1 {
                self.indent_next = indent;
            } else {
                self.indent_next = (self.block_scalar_indent
                    + if self.indent_next == 0 {
                        1
                    } else {
                        self.indent_next as isize
                    }) as usize;
            }
            let mut found = Some(nl);
            while let Some(n) = found {
                let Some(cs) = self.continue_scalar((n + 1) as usize) else {
                    break;
                };
                found = self.index_of('\n', cs).map(|i| i as isize);
            }
            nl = found.unwrap_or(self.buffer.len() as isize);
        }
        // Trailing insufficiently indented tabs are invalid.
        // To catch that during parsing, we include them in the block scalar value.
        let mut i = nl + 1;
        let mut ch = self.at(i);
        while ch == Some(' ') {
            i += 1;
            ch = self.at(i);
        }
        if ch == Some('\t') {
            while matches!(ch, Some('\t' | ' ' | '\r' | '\n')) {
                i += 1;
                ch = self.at(i);
            }
            nl = i - 1;
        } else if !self.block_scalar_keep {
            loop {
                let mut i = nl - 1;
                let mut ch = self.at(i);
                if ch == Some('\r') {
                    i -= 1;
                    ch = self.at(i);
                }
                let last_char = i; // Drop the line if last char not more indented
                while ch == Some(' ') {
                    i -= 1;
                    ch = self.at(i);
                }
                if ch == Some('\n') && i >= self.pos as isize && i + 1 + indent as isize > last_char
                {
                    nl = i;
                } else {
                    break;
                }
            }
        }
        self.yield_(cst::SCALAR);
        self.push_to_index_allow_empty((nl + 1).max(0) as usize);
        self.parse_line_start()
    }

    fn parse_plain_scalar(&mut self) -> State {
        let in_flow = self.flow_level > 0;
        let mut end = self.pos as isize - 1;
        let mut i = self.pos as isize - 1;
        loop {
            i += 1;
            let Some(mut ch) = self.at(i) else {
                break;
            };
            if ch == ':' {
                let next = self.at(i + 1);
                if is_empty(next) || (in_flow && is_flow_indicator_char(next)) {
                    break;
                }
                end = i;
            } else if is_empty(Some(ch)) {
                let mut next = self.at(i + 1);
                if ch == '\r' {
                    if next == Some('\n') {
                        i += 1;
                        ch = '\n';
                        next = self.at(i + 1);
                    } else {
                        end = i;
                    }
                }
                if next == Some('#') || (in_flow && is_flow_indicator_char(next)) {
                    break;
                }
                if ch == '\n' {
                    let Some(cs) = self.continue_scalar((i + 1) as usize) else {
                        break;
                    };
                    i = i.max(cs as isize - 2); // to advance, but still account for ' #'
                }
            } else {
                if in_flow && is_flow_indicator_char(Some(ch)) {
                    break;
                }
                end = i;
            }
        }
        self.yield_(cst::SCALAR);
        self.push_to_index_allow_empty((end + 1) as usize);
        if in_flow { State::Flow } else { State::Doc }
    }

    /// Takes an `isize` because upstream passes differences that may be negative; those push nothing.
    fn push_count(&mut self, n: isize) -> usize {
        if n > 0 {
            let n = n as usize;
            let s = self.text(self.pos, self.pos + n);
            self.yield_(s);
            self.pos += n;
            return n;
        }
        0
    }

    /// `pushToIndex(i, false)`.
    fn push_to_index(&mut self, i: usize, allow_empty: bool) -> usize {
        let s = self.text(self.pos, i);
        if !s.is_empty() {
            let len = i.min(self.buffer.len()) - self.pos;
            self.yield_(s);
            self.pos += len;
            return len;
        } else if allow_empty {
            self.yield_("");
        }
        0
    }

    /// `pushToIndex(i, true)`.
    fn push_to_index_allow_empty(&mut self, i: usize) -> usize {
        self.push_to_index(i, true)
    }

    fn push_indicators(&mut self) -> usize {
        let mut n = 0;
        loop {
            match self.char_at(0) {
                Some('!') => {
                    n += self.push_tag();
                    n += self.push_spaces(true);
                    continue;
                }
                Some('&') => {
                    n += self.push_until(is_not_anchor_char);
                    n += self.push_spaces(true);
                    continue;
                }
                // '-' is an error, '?' is an error outside flow collections
                Some('-' | '?' | ':') => {
                    let in_flow = self.flow_level > 0;
                    let ch1 = self.char_at(1);
                    if is_empty(ch1) || (in_flow && is_flow_indicator_char(ch1)) {
                        if !in_flow {
                            self.indent_next = self.indent_value + 1;
                        } else if self.flow_key {
                            self.flow_key = false;
                        }
                        n += self.push_count(1);
                        n += self.push_spaces(true);
                        continue;
                    }
                }
                _ => {}
            }
            break;
        }
        n
    }

    fn push_tag(&mut self) -> usize {
        if self.char_at(1) == Some('<') {
            let mut i = self.pos + 2;
            let mut ch = self.unit(i);
            while !is_empty(ch) && ch != Some('>') {
                i += 1;
                ch = self.unit(i);
            }
            self.push_to_index(if ch == Some('>') { i + 1 } else { i }, false)
        } else {
            let mut i = self.pos + 1;
            let mut ch = self.unit(i);
            while let Some(c) = ch {
                if is_tag_char(c) {
                    i += 1;
                    ch = self.unit(i);
                } else if c == '%'
                    && is_hex_digit(self.unit(i + 1))
                    && is_hex_digit(self.unit(i + 2))
                {
                    i += 3;
                    ch = self.unit(i);
                } else {
                    break;
                }
            }
            self.push_to_index(i, false)
        }
    }

    fn push_newline(&mut self) -> usize {
        let ch = self.unit(self.pos);
        if ch == Some('\n') {
            self.push_count(1)
        } else if ch == Some('\r') && self.char_at(1) == Some('\n') {
            self.push_count(2)
        } else {
            0
        }
    }

    fn push_spaces(&mut self, allow_tabs: bool) -> usize {
        let mut i = self.pos;
        loop {
            let ch = self.unit(i);
            if ch == Some(' ') || (allow_tabs && ch == Some('\t')) {
                i += 1;
            } else {
                break;
            }
        }
        let n = i - self.pos;
        if n > 0 {
            let s = self.text(self.pos, i);
            self.yield_(s);
            self.pos = i;
        }
        n
    }

    fn push_until(&mut self, test: impl Fn(Option<char>) -> bool) -> usize {
        let mut i = self.pos;
        let mut ch = self.unit(i);
        while !test(ch) {
            i += 1;
            ch = self.unit(i);
        }
        self.push_to_index(i, false)
    }
}
