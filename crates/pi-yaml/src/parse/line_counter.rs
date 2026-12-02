//! Port of yaml 2.9.0 dist/parse/line-counter.js.
//!
//! Offsets count chars of the source, as the parser's do.

/// A one-indexed position that `LineCounter::line_pos` returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinePos {
    pub line: usize,
    pub col: usize,
}

/// Tracks newlines during parsing in order to provide an efficient API for determining the one-indexed
/// `{ line, col }` position for any offset within the input.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LineCounter {
    pub line_starts: Vec<usize>,
}

impl LineCounter {
    pub fn new() -> Self {
        LineCounter::default()
    }

    /// Should be called in ascending order. Otherwise, sort `line_starts` before calling `line_pos()`.
    pub fn add_new_line(&mut self, offset: usize) {
        self.line_starts.push(offset);
    }

    /// Performs a binary search and returns the 1-indexed `{ line, col }` position of `offset`. If `line == 0`,
    /// `add_new_line` has never been called or `offset` is before the first known newline.
    pub fn line_pos(&self, offset: usize) -> LinePos {
        let mut low = 0;
        let mut high = self.line_starts.len();
        while low < high {
            let mid = (low + high) >> 1; // Math.floor((low + high) / 2)
            if self.line_starts[mid] < offset {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        if self.line_starts.get(low) == Some(&offset) {
            return LinePos {
                line: low + 1,
                col: 1,
            };
        }
        if low == 0 {
            return LinePos {
                line: 0,
                col: offset,
            };
        }
        let start = self.line_starts[low - 1];
        LinePos {
            line: low,
            col: offset - start + 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_pos_finds_lines_and_columns() {
        let mut lc = LineCounter::new();
        assert_eq!(lc.line_pos(3), LinePos { line: 0, col: 3 });
        lc.add_new_line(0);
        lc.add_new_line(4);
        lc.add_new_line(9);
        assert_eq!(lc.line_pos(0), LinePos { line: 1, col: 1 });
        assert_eq!(lc.line_pos(2), LinePos { line: 1, col: 3 });
        assert_eq!(lc.line_pos(4), LinePos { line: 2, col: 1 });
        assert_eq!(lc.line_pos(8), LinePos { line: 2, col: 5 });
        assert_eq!(lc.line_pos(12), LinePos { line: 3, col: 4 });
    }
}
