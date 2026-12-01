//! Port of packages/durable/src/env/line-scan.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The constructor returns `Err(RangeError)` where upstream throws a `RangeError`. It takes JavaScript numbers and
//!   checks them as upstream does; `end_line` `None` is upstream's default, `Number.POSITIVE_INFINITY`.
//! - `finish` consumes the scanner; upstream calls it once.

use super::LineScan;
use super::decode::{TextDecoder, range_decoder, starts_with_bom};

const NEWLINE: u8 = 0x0a;

/// The largest integer a JavaScript number holds exactly, `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// What upstream throws for a line range it cannot scan.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct RangeError {
    pub message: String,
}

impl RangeError {
    fn invalid_line_range() -> Self {
        Self {
            message: "Invalid line range".to_owned(),
        }
    }
}

/// `Number.isSafeInteger`.
fn is_safe_integer(value: f64) -> bool {
    value.is_finite() && value.trunc() == value && value.abs() <= MAX_SAFE_INTEGER
}

/// UTF-8 byte length of decoded text.
fn decoded_bytes(text: &str) -> u64 {
    text.len() as u64
}

/// Computes a `LineScan` from a file's bytes fed in order, so an environment can scan any size in bounded memory. Decoded
/// sizes use the same streaming WHATWG decoder as decoding the whole file at once.
#[derive(Debug, Clone)]
pub struct LineScanner {
    start_line: u64,
    /// `None`: to the end, upstream's `Number.POSITIVE_INFINITY`.
    end_line: Option<u64>,
    position: u64,
    newlines: u64,
    line_start: u64,
    start: Option<u64>,
    end: Option<u64>,
    first_line_end: Option<u64>,
    last_line_start: Option<u64>,
    selected_bytes: u64,
    first_line_bytes: u64,
    selection: Option<TextDecoder>,
    first_line: Option<TextDecoder>,
    /// The first bytes, held until it is known whether they are a byte-order mark.
    head: Option<Vec<u8>>,
    bom: bool,
}

impl LineScanner {
    /// `start_line` and `end_line` must be non-negative integers with `end_line > start_line`; `end_line` absent: to the
    /// end.
    pub fn new(start_line: f64, end_line: Option<f64>) -> Result<Self, RangeError> {
        let end_line = end_line.unwrap_or(f64::INFINITY);
        // Upstream's `!(endLine > startLine)`, which a NaN `endLine` fails too.
        if !is_safe_integer(start_line)
            || start_line < 0.0
            || end_line.is_nan()
            || end_line <= start_line
        {
            return Err(RangeError::invalid_line_range());
        }
        if end_line != f64::INFINITY && !is_safe_integer(end_line) {
            return Err(RangeError::invalid_line_range());
        }
        // Both are checked to be safe non-negative integers, so the casts are exact.
        let start_line = start_line as u64;
        let mut scanner = Self {
            start_line,
            end_line: (end_line != f64::INFINITY).then_some(end_line as u64),
            position: 0,
            newlines: 0,
            line_start: 0,
            start: None,
            end: None,
            first_line_end: None,
            last_line_start: None,
            selected_bytes: 0,
            first_line_bytes: 0,
            selection: None,
            first_line: None,
            head: Some(Vec::with_capacity(3)),
            bom: false,
        };
        if start_line == 0 {
            scanner.begin(0);
        }
        Ok(scanner)
    }

    /// Whether `line` is `endLine - 1`, the last selected line.
    fn is_last_line(&self, line: u64) -> bool {
        self.end_line == Some(line + 1)
    }

    pub fn push(&mut self, chunk: &[u8]) {
        let mut chunk = chunk;
        if let Some(head) = &mut self.head {
            let take = (3 - head.len()).min(chunk.len());
            head.extend_from_slice(&chunk[..take]);
            if head.len() < 3 {
                return;
            }
            self.release_head();
            chunk = &chunk[take..];
        }
        self.process(chunk);
    }

    fn release_head(&mut self) {
        let head = self.head.take().unwrap_or_default();
        self.bom = starts_with_bom(&head);
        self.process(&head);
    }

    fn process(&mut self, chunk: &[u8]) {
        let base = self.position;
        let mut from = 0;
        let mut search = 0;
        while let Some(found) = chunk[search..].iter().position(|&byte| byte == NEWLINE) {
            let index = search + found;
            // The newline ends line `self.newlines`. It belongs to the selection between selected lines only.
            self.feed(chunk, base, from, index);
            let line = self.newlines;
            let position = base + index as u64;
            if line == self.start_line {
                self.end_first_line(position);
            }
            if self.is_last_line(line) {
                self.end_selection(position);
            }
            self.feed(chunk, base, index, index + 1);
            from = index + 1;
            self.newlines += 1;
            self.line_start = position + 1;
            if self.newlines == self.start_line {
                self.begin(self.line_start);
            }
            if self.is_last_line(self.newlines) {
                self.last_line_start = Some(self.line_start);
            }
            search = index + 1;
        }
        self.feed(chunk, base, from, chunk.len());
        self.position += chunk.len() as u64;
    }

    pub fn finish(mut self) -> LineScan {
        if self.head.is_some() {
            self.release_head();
        }
        let size = self.position;
        let Some(start) = self.start else {
            return LineScan {
                newlines: self.newlines,
                start: size,
                end: size,
                first_line_end: size,
                last_line_start: size,
                selected_bytes: 0,
                first_line_bytes: 0,
            };
        };
        if self.first_line_end.is_none() {
            self.end_first_line(size);
        }
        if self.end.is_none() {
            self.end_selection(size);
        }
        LineScan {
            newlines: self.newlines,
            start,
            end: self.end.unwrap_or(size),
            first_line_end: self.first_line_end.unwrap_or(size),
            // A selection that reaches past the last line ends with the last line.
            last_line_start: self.last_line_start.unwrap_or(self.line_start),
            selected_bytes: self.selected_bytes,
            first_line_bytes: self.first_line_bytes,
        }
    }

    fn begin(&mut self, start: u64) {
        self.start = Some(start);
        if self.is_last_line(self.start_line) {
            self.last_line_start = Some(start);
        }
        self.selection = Some(range_decoder());
        self.first_line = Some(range_decoder());
    }

    fn end_first_line(&mut self, position: u64) {
        self.first_line_end = Some(position);
        if let Some(mut first_line) = self.first_line.take() {
            self.first_line_bytes += decoded_bytes(&first_line.decode(&[], false));
        }
    }

    fn end_selection(&mut self, position: u64) {
        self.end = Some(position);
        if let Some(mut selection) = self.selection.take() {
            self.selected_bytes += decoded_bytes(&selection.decode(&[], false));
        }
    }

    /// Feed `chunk[from, to)`, which starts at file offset `base`, to the decoders of the ranges still open.
    fn feed(&mut self, chunk: &[u8], base: u64, from: usize, to: usize) {
        let mut from = from;
        // Decoding the whole file drops a leading byte-order mark.
        if self.bom && base + (from as u64) < 3 {
            from = to.min((3 - base) as usize);
        }
        if to <= from {
            return;
        }
        let bytes = &chunk[from..to];
        if let Some(selection) = &mut self.selection {
            self.selected_bytes += decoded_bytes(&selection.decode(bytes, true));
        }
        if let Some(first_line) = &mut self.first_line {
            self.first_line_bytes += decoded_bytes(&first_line.decode(bytes, true));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locates_a_middle_line() {
        let mut scanner = LineScanner::new(1.0, Some(2.0)).unwrap();
        scanner.push("ab\ncd\u{e9}\nef".as_bytes());
        let scan = scanner.finish();
        assert_eq!(
            scan,
            LineScan {
                newlines: 2,
                start: 3,
                end: 7,
                first_line_end: 7,
                last_line_start: 3,
                selected_bytes: 4,
                first_line_bytes: 4,
            }
        );
    }
}
