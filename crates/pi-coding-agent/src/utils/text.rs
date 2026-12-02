//! Port of packages/coding-agent/src/utils/text.ts at upstream 0b251093e.
//!
//! Deviations: `splitBom` returns a [`SplitBom`] that borrows the text from its input instead of a copied string.

/// What [`split_bom`] returns: the byte order mark, `"\u{FEFF}"` or empty, and the text after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitBom<'a> {
    pub bom: &'static str,
    pub text: &'a str,
}

/// Split a leading UTF-8 byte order mark from decoded text.
pub fn split_bom(content: &str) -> SplitBom<'_> {
    match content.strip_prefix('\u{FEFF}') {
        Some(text) => SplitBom {
            bom: "\u{FEFF}",
            text,
        },
        None => SplitBom {
            bom: "",
            text: content,
        },
    }
}

/// Remove a leading UTF-8 byte order mark from decoded text.
pub fn strip_bom(content: &str) -> &str {
    split_bom(content).text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_a_leading_byte_order_mark() {
        assert_eq!(
            split_bom("\u{FEFF}{\"a\":1}"),
            SplitBom {
                bom: "\u{FEFF}",
                text: "{\"a\":1}"
            }
        );
        assert_eq!(
            split_bom("{\"a\":1}"),
            SplitBom {
                bom: "",
                text: "{\"a\":1}"
            }
        );
    }

    #[test]
    fn strips_only_one_leading_byte_order_mark() {
        assert_eq!(strip_bom("\u{FEFF}\u{FEFF}x"), "\u{FEFF}x");
        assert_eq!(strip_bom("x\u{FEFF}"), "x\u{FEFF}");
        assert_eq!(strip_bom(""), "");
    }
}
