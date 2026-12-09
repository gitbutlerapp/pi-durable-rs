//! String methods whose behaviour differs between JavaScript and Rust.

use std::cmp::Ordering;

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

/// `s.replace(/\s+/g, " ")`: every run of JavaScript whitespace as one space.
pub fn collapse_whitespace(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_run = false;
    for c in s.chars() {
        if is_js_whitespace(c) {
            if !in_run {
                out.push(' ');
            }
            in_run = true;
        } else {
            out.push(c);
            in_run = false;
        }
    }
    out
}

/// The primary weight of an ASCII character in ICU's root collation: controls and spaces, punctuation and symbols in
/// CLDR order, digits, then letters.
fn primary_weight(c: char) -> (u32, u32) {
    const PUNCTUATION: &str = "_-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$";
    if c.is_ascii_control() || c == ' ' {
        return (0, c as u32);
    }
    if let Some(index) = PUNCTUATION.find(c) {
        return (1, index as u32);
    }
    if c.is_ascii_digit() {
        return (2, c as u32);
    }
    if c.is_ascii_alphabetic() {
        return (3, c.to_ascii_lowercase() as u32);
    }
    (4, c as u32)
}

/// `a.localeCompare(b)` for names such as namespaces': ICU's root collation for ASCII (punctuation, then digits, then
/// letters case-insensitively, lower case first on a tie), and other characters by code point.
pub fn locale_compare(a: &str, b: &str) -> Ordering {
    let primary = |text: &str| text.chars().map(primary_weight).collect::<Vec<_>>();
    primary(a)
        .cmp(&primary(b))
        // Lower case first at the tertiary level.
        .then_with(|| {
            let tertiary = |text: &str| {
                text.chars()
                    .map(|c| c.is_ascii_uppercase())
                    .collect::<Vec<_>>()
            };
            tertiary(a).cmp(&tertiary(b))
        })
        .then_with(|| a.cmp(b))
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

    #[test]
    fn collapses_javascript_whitespace_runs() {
        assert_eq!(
            collapse_whitespace(" a\t\n b\u{feff}c\u{85}"),
            " a b c\u{85}"
        );
    }

    #[test]
    fn sorts_names_as_locale_compare_does() {
        let mut names = vec!["beta", "Alpha", "alpha", "a_b", "a-b", "a1", "ab"];
        names.sort_by(|a, b| locale_compare(a, b));
        assert_eq!(
            names,
            vec!["a_b", "a-b", "a1", "ab", "alpha", "Alpha", "beta"]
        );
    }
}
