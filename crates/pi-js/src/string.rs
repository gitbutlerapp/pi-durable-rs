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
}
