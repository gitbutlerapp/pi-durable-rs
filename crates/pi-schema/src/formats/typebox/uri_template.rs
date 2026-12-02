//! Port of packages/schema/src/formats/typebox/uri_template.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: the `i` flag regex runs through `test_ignore_case`, which matches JavaScript's case folding.

use std::sync::LazyLock;

use regress::Regex;

use crate::formats::test_ignore_case;

static URI_TEMPLATE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::with_flags(
        r#"^(?:(?:[^\x00-\x20"<>%\\^`{|}\x7f]|%[0-9a-f]{2})|\{[+#./;?&=,!@|]?(?:[a-z0-9_]|%[0-9a-f]{2})+(?:\.(?:[a-z0-9_]|%[0-9a-f]{2})+)*(?::[1-9]\d{0,3}|\*)?(?:,(?:[a-z0-9_]|%[0-9a-f]{2})+(?:\.(?:[a-z0-9_]|%[0-9a-f]{2})+)*(?::[1-9]\d{0,3}|\*)?)*\})*$"#,
        "i",
    )
    .expect("valid pattern")
});

/// Returns true if the value is a valid Uri Template (<https://datatracker.ietf.org/doc/html/rfc6570>).
pub fn is_uri_template(value: &str) -> bool {
    test_ignore_case(&URI_TEMPLATE, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `uri-template.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        (
            "http://example.com/dictionary/{term:1}/{term}",
            true,
            "a valid uri-template",
        ),
        (
            "http://example.com/dictionary/{term:1}/{term",
            false,
            "an invalid uri-template",
        ),
        (
            "http://example.com/dictionary",
            true,
            "a valid uri-template without variables",
        ),
        (
            "dictionary/{term:1}/{term}",
            true,
            "a valid relative uri-template",
        ),
        ("{}", false, "an empty expression is invalid"),
        (
            "{a,,b}",
            false,
            "an empty varspec inside the variable list is invalid",
        ),
        ("{v:0}", false, "a zero prefix max-length is invalid"),
        (
            "{v:10000}",
            false,
            "a five-digit prefix max-length is invalid",
        ),
        ("", true, "an empty string is a valid uri-template"),
        ("foo}bar", false, "an unmatched closing brace is invalid"),
        (
            "a%41b",
            true,
            "a percent-encoded triplet in a literal is valid",
        ),
        ("a%", false, "a literal with a lone percent sign is invalid"),
        (
            "a%4",
            false,
            "a literal with an incomplete percent-encoded triplet is invalid",
        ),
        (
            "a%GG",
            false,
            "a literal with non-hex percent encoding is invalid",
        ),
        (
            "a\u{1f600}b",
            true,
            "a supplementary plane character in a literal is valid",
        ),
        (
            "a\u{e000}b",
            true,
            "a private-use character in a literal is valid",
        ),
        (
            "a\u{f0000}b",
            true,
            "a supplementary private-use character in a literal is valid",
        ),
        ("{+var}", true, "reserved expansion operator"),
        ("{#var}", true, "fragment expansion operator"),
        ("{.var}", true, "label expansion operator"),
        ("{/var}", true, "path segment expansion operator"),
        ("{;var}", true, "path style parameter expansion operator"),
        ("{?var}", true, "form style query expansion operator"),
        ("{&var}", true, "form style query continuation operator"),
        ("{var*}", true, "the explode modifier is valid"),
        (
            "{var:1*}",
            false,
            "combined prefix and explode modifiers are invalid",
        ),
        (
            "{x,y}",
            true,
            "a variable list with more than one varspec is valid",
        ),
        ("{a.b}", true, "a dotted variable name is valid"),
        (
            "{a.}",
            false,
            "a trailing dot in a variable name is invalid",
        ),
        (
            "{a..b}",
            false,
            "a double dot in a variable name is invalid",
        ),
        (
            "{%41}",
            true,
            "a variable name may start with a percent-encoded triplet",
        ),
        (
            "{%}",
            false,
            "a variable name with a lone percent sign is invalid",
        ),
        (
            "{%4}",
            false,
            "a variable name with an incomplete percent-encoded triplet is invalid",
        ),
        (
            "{%GG}",
            false,
            "a variable name with non-hex percent encoding is invalid",
        ),
        ("{v:1000}", true, "a four-digit prefix max-length is valid"),
        (
            "{v:01}",
            false,
            "a leading zero in the prefix max-length is invalid",
        ),
        ("a b", false, "a space in a literal is invalid"),
        (
            "a\u{7f}b",
            false,
            "a delete character in a literal is invalid",
        ),
        (
            "{a,}",
            false,
            "a trailing comma in the variable list is invalid",
        ),
        (
            "{var=def}",
            false,
            "a default value in a varspec is invalid",
        ),
        (
            "{,+var}",
            false,
            "an operator in place of the first varspec is invalid",
        ),
        ("a'b", true, "an apostrophe in a literal is valid"),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_uri_template(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
