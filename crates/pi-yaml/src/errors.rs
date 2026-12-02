//! Port of yaml 2.9.0 dist/errors.js.
//!
//! Positions in [`YamlError::pos`] count chars of the source, as the whole crate does. [`prettify_error`] converts
//! them to UTF-16 code units before it computes the line and column, so the message matches upstream's.

use crate::parse::line_counter::LineCounter;

/// `YAMLParseError` (and `YAMLError`): `code` is upstream's error code, `message` the text `YAML.parse` throws.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct YamlError {
    pub name: &'static str,
    pub code: &'static str,
    pub message: String,
    /// `[start, end]`, or `None` where upstream's `pos[0]` is -1.
    pub pos: Option<(usize, ErrorEnd)>,
}

/// The end of an error's range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorEnd {
    /// A char offset.
    At(usize),
    /// Upstream's `offset + 1` for an error at one offset: one UTF-16 code unit after the start, which is inside a
    /// character outside the Basic Multilingual Plane.
    NextUnit,
}

impl YamlError {
    pub fn parse_error(
        pos: (usize, ErrorEnd),
        code: &'static str,
        message: impl Into<String>,
    ) -> Self {
        YamlError {
            name: "YAMLParseError",
            code,
            message: message.into(),
            pos: Some(pos),
        }
    }

    /// An error JavaScript throws as a plain `Error` or `ReferenceError` from `toJS`, without a position.
    pub fn thrown(name: &'static str, message: impl Into<String>) -> Self {
        YamlError {
            name,
            code: "",
            message: message.into(),
            pos: None,
        }
    }
}

/// The source as UTF-16 code units, with the UTF-16 offset of every char index.
struct Utf16Source {
    units: Vec<u16>,
    /// `offsets[i]` is the UTF-16 offset of char `i`; one more entry for the end.
    offsets: Vec<usize>,
}

impl Utf16Source {
    fn new(src: &str) -> Self {
        let mut units = Vec::with_capacity(src.len());
        let mut offsets = Vec::with_capacity(src.len() + 1);
        for ch in src.chars() {
            offsets.push(units.len());
            let mut buf = [0u16; 2];
            units.extend_from_slice(ch.encode_utf16(&mut buf));
        }
        offsets.push(units.len());
        Utf16Source { units, offsets }
    }

    fn offset(&self, char_index: usize) -> usize {
        self.offsets
            .get(char_index)
            .copied()
            .unwrap_or_else(|| self.units.len() + (char_index + 1 - self.offsets.len()))
    }

    /// `src.substring(start, end)` in UTF-16 units, with `end` clamped as JavaScript clamps it.
    fn substring(&self, start: usize, end: Option<usize>) -> Vec<u16> {
        let len = self.units.len();
        let (mut a, mut b) = (start.min(len), end.unwrap_or(len).min(len));
        if a > b {
            std::mem::swap(&mut a, &mut b);
        }
        self.units[a..b].to_vec()
    }
}

fn units_substring(units: &[u16], start: usize, end: Option<usize>) -> Vec<u16> {
    let len = units.len();
    let (mut a, mut b) = (start.min(len), end.unwrap_or(len).min(len));
    if a > b {
        std::mem::swap(&mut a, &mut b);
    }
    units[a..b].to_vec()
}

fn units(s: &str) -> Vec<u16> {
    s.encode_utf16().collect()
}

/// `prettifyError(src, lc)(error)`: appends ` at line L, column C` and a source excerpt with a pointer.
pub fn prettify_error(src: &str, lc: &LineCounter, error: &mut YamlError) {
    let Some((start, end)) = error.pos else {
        return;
    };
    let src16 = Utf16Source::new(src);
    // The line counter holds char offsets; convert them and the error range to UTF-16.
    let mut lc16 = LineCounter::default();
    for &start in &lc.line_starts {
        lc16.add_new_line(src16.offset(start));
    }
    let lp0 = lc16.line_pos(src16.offset(start));
    let end16 = match end {
        ErrorEnd::At(end) => src16.offset(end),
        ErrorEnd::NextUnit => src16.offset(start) + 1,
    };
    let lp1 = lc16.line_pos(end16);
    let (line, col) = (lp0.line, lp0.col);
    error.message += &format!(" at line {line}, column {col}");
    let mut ci = col as isize - 1;
    let line_start = |n: usize| lc16.line_starts.get(n).copied();
    let mut line_str = if line == 0 {
        // `lc.lineStarts[-1]` is undefined: substring(undefined, lineStarts[0]) is substring(0, ...).
        src16.substring(0, line_start(0))
    } else {
        src16.substring(line_start(line - 1).unwrap_or(0), line_start(line))
    };
    // .replace(/[\n\r]+$/, '')
    while matches!(line_str.last(), Some(&c) if c == '\n' as u16 || c == '\r' as u16) {
        line_str.pop();
    }
    // Trim to max 80 chars, keeping col position near the middle
    if ci >= 60 && line_str.len() > 80 {
        let trim_start = (ci - 39).min(line_str.len() as isize - 79);
        let mut trimmed = units("…");
        trimmed.extend(units_substring(&line_str, trim_start.max(0) as usize, None));
        line_str = trimmed;
        ci -= trim_start - 1;
    }
    if line_str.len() > 80 {
        let mut trimmed = units_substring(&line_str, 0, Some(79));
        trimmed.extend(units("…"));
        line_str = trimmed;
    }
    // Include previous line in context if pointing at line start
    let before = units_substring(&line_str, 0, Some(ci.max(0) as usize));
    if line > 1 && before.iter().all(|&c| c == ' ' as u16) {
        let mut prev = src16.substring(line_start(line - 2).unwrap_or(0), line_start(line - 1));
        if prev.len() > 80 {
            prev = units_substring(&prev, 0, Some(79));
            prev.extend(units("…\n"));
        }
        prev.extend(line_str);
        line_str = prev;
    }
    if line_str.iter().any(|&c| c != ' ' as u16) {
        let mut count: isize = 1;
        if lp1.line == line && lp1.col > col {
            count = 1.max((lp1.col as isize - col as isize).min(80 - ci));
        }
        let pointer = format!(
            "{}{}",
            " ".repeat(ci.max(0) as usize),
            "^".repeat(count.max(0) as usize)
        );
        error.message += &format!(":\n\n{}\n{pointer}\n", String::from_utf16_lossy(&line_str));
    }
}
