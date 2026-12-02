//! Port of packages/schema/src/formats/typebox/regex.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: `new RegExp(value, "u")` is `regress` with the `u` flag, the ECMAScript engine of `crate::shared`.
//! `regress` accepts a quantifier after `\b` or `\B`, which JavaScript rejects with the `u` flag;
//! `has_quantified_word_boundary` rejects it first.

/// Whether `\b` or `\B` outside a character class is followed by a quantifier (`*`, `+`, `?` or `{`). With the `u`
/// flag an assertion takes no quantifier, and a `{` that starts none is a syntax error too.
fn has_quantified_word_boundary(value: &str) -> bool {
    let mut chars = value.chars().peekable();
    let mut in_class = false;
    while let Some(char) = chars.next() {
        match char {
            '\\' => {
                let escaped = chars.next();
                if !in_class
                    && matches!(escaped, Some('b' | 'B'))
                    && matches!(chars.peek(), Some('*' | '+' | '?' | '{'))
                {
                    return true;
                }
            }
            '[' => in_class = true,
            ']' => in_class = false,
            _ => {}
        }
    }
    false
}

/// Returns true if the value is a regular expression string pattern (<https://ecma-international.org/ecma-262>).
pub fn is_regex(value: &str) -> bool {
    !has_quantified_word_boundary(value) && regress::Regex::with_flags(value, "u").is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `regex.json`, `ecmascript-regex.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("([abc])+\\s+$", true, "a valid regular expression"),
        (
            "^(abc]",
            false,
            "a regular expression with unclosed parens is invalid",
        ),
        (
            "*a",
            false,
            "a quantifier with nothing to repeat is invalid",
        ),
        (
            "[z-a]",
            false,
            "a character class range in reverse order is invalid",
        ),
        ("\\", false, "a trailing backslash is invalid"),
        ("a)", false, "an unmatched closing parenthesis is invalid"),
        ("[abc", false, "an unterminated character class is invalid"),
        ("", true, "an empty regular expression is valid"),
        ("a|b", true, "alternation is valid"),
        ("a{2,3}", true, "a bounded quantifier is valid"),
        ("[^a-z]", true, "a negated range character class is valid"),
        ("a+?", true, "a lazy quantifier is valid"),
        ("\\a", false, "when used as a pattern"),
        (
            "(?P<name>x)",
            false,
            "Python named group (?P<name>...) is not ECMA 262",
        ),
        (
            "(?P<n>a)(?P=n)",
            false,
            "Python named backreference (?P=name) is not ECMA 262",
        ),
        (
            "(?#comment)a",
            false,
            "inline comment group (?#...) is not ECMA 262",
        ),
        ("(?i)abc", false, "a single global inline flag (?i)"),
        ("(?ims)abc", false, "multiple global inline flags (?ims)"),
        ("(?<name>x)", true, "an ECMA 262 named group (?<name>...)"),
        (
            "(?<n>a)\\k<n>",
            true,
            "an ECMA 262 named backreference \\k<name>",
        ),
        ("(?<=a+)b", true, "a variable-width lookbehind (ES2018)"),
        ("[]", true, "an empty character class is valid ECMA 262"),
        (
            "[^]",
            true,
            "a negated empty character class is valid ECMA 262",
        ),
        ("\\cA", true, "a control escape \\cA is valid ECMA 262"),
    ];

    #[test]
    fn word_boundaries_take_no_quantifier() {
        for pattern in [r"\B+", r"\b*", r"\b?", r"\b{2}", r"a\B{1,}"] {
            assert!(!is_regex(pattern), "{pattern}");
        }
        for pattern in [r"\b", r"[\b]+", r"\\b+", r"\bfoo\b"] {
            assert!(is_regex(pattern), "{pattern}");
        }
    }

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_regex(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
