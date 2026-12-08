//! String methods whose behaviour differs between JavaScript and Rust.

/// JavaScript's WhiteSpace and LineTerminator code points, which `String.prototype.trim` strips. They include
/// U+FEFF and leave out U+0085, unlike `char::is_whitespace`.
pub fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\u{9}' | '\u{a}' | '\u{b}' | '\u{c}' | '\u{d}' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

/// `String.prototype.trim`.
pub fn trim(s: &str) -> &str {
    s.trim_matches(is_js_whitespace)
}

/// `String.prototype.trimStart`.
pub fn trim_start(s: &str) -> &str {
    s.trim_start_matches(is_js_whitespace)
}

/// `String.prototype.trimEnd`.
pub fn trim_end(s: &str) -> &str {
    s.trim_end_matches(is_js_whitespace)
}

/// JavaScript's regular expression `\s` as a `regex` crate class: the code points of [`is_js_whitespace`]. The
/// `regex` crate's own `\s` is Unicode's White_Space, which takes U+0085 and leaves out U+FEFF.
pub const REGEX_WHITESPACE: &str = r"[\t\n\x0B\x0C\r \u{A0}\u{1680}\u{2000}-\u{200A}\u{2028}\u{2029}\u{202F}\u{205F}\u{3000}\u{FEFF}]";

/// JavaScript's regular expression `\S` as a `regex` crate class: every code point [`REGEX_WHITESPACE`] leaves out.
pub const REGEX_NOT_WHITESPACE: &str = r"[^\t\n\x0B\x0C\r \u{A0}\u{1680}\u{2000}-\u{200A}\u{2028}\u{2029}\u{202F}\u{205F}\u{3000}\u{FEFF}]";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trims_javascript_whitespace() {
        assert_eq!(trim(" \t\n\u{feff}a b\u{3000}\u{2028}"), "a b");
        assert_eq!(trim("\u{85}a\u{85}"), "\u{85}a\u{85}");
        assert_eq!(trim("\u{a0}\u{202f}\u{205f}"), "");
        assert_eq!(trim("\u{200b}x"), "\u{200b}x");
    }

    #[test]
    fn trims_one_side_as_javascript_does() {
        assert_eq!(trim_start("\u{feff} a\u{feff} "), "a\u{feff} ");
        assert_eq!(trim_start("\u{85}a"), "\u{85}a");
        assert_eq!(trim_end(" \u{feff}a \u{feff}"), " \u{feff}a");
        assert_eq!(trim_end("a\u{85}"), "a\u{85}");
    }

    #[test]
    fn regex_classes_match_javascript_whitespace() {
        let whitespace = regex::Regex::new(&format!("^{REGEX_WHITESPACE}$")).unwrap();
        let not_whitespace = regex::Regex::new(&format!("^{REGEX_NOT_WHITESPACE}$")).unwrap();
        for c in (0..=0x10ffff).filter_map(char::from_u32) {
            let text = c.to_string();
            assert_eq!(whitespace.is_match(&text), is_js_whitespace(c), "{c:?}");
            assert_eq!(
                not_whitespace.is_match(&text),
                !is_js_whitespace(c),
                "{c:?}"
            );
        }
    }
}
