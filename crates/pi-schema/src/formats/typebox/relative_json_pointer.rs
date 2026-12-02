//! Port of packages/schema/src/formats/typebox/relative_json_pointer.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use std::sync::LazyLock;

use regress::Regex;

static RELATIVE_JSON_POINTER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::with_flags(r#"^(?:0|[1-9][0-9]*)(?:#|(?:\/(?:[^~/]|~0|~1)*)*)$"#, "")
        .expect("valid pattern")
});

/// Returns true if the value is a relative json pointer (<https://datatracker.ietf.org/doc/html/rfc6901>, after
/// ajv-formats).
pub fn is_relative_json_pointer(value: &str) -> bool {
    RELATIVE_JSON_POINTER.find(value).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `relative-json-pointer.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("1", true, "a valid upwards RJP"),
        ("0/foo/bar", true, "a valid downwards RJP"),
        (
            "2/0/baz/1/zip",
            true,
            "a valid up and then down RJP, with array index",
        ),
        ("0#", true, "a valid RJP taking the member or index name"),
        (
            "/foo/bar",
            false,
            "an invalid RJP that is a valid JSON Pointer",
        ),
        (
            "1foo",
            false,
            "a json-pointer part that does not start with a slash is invalid",
        ),
        ("-1/foo/bar", false, "negative prefix"),
        ("+1/foo/bar", false, "explicit positive prefix"),
        (
            "\u{661}/foo",
            false,
            "non-ASCII digit in the prefix is not allowed",
        ),
        ("0##", false, "## is not a valid json-pointer"),
        (
            "01/a",
            false,
            "zero cannot be followed by other digits, plus json-pointer",
        ),
        (
            "01#",
            false,
            "zero cannot be followed by other digits, plus octothorpe",
        ),
        ("", false, "empty string"),
        ("120/foo/bar", true, "multi-digit integer prefix"),
        (
            "100",
            true,
            "multi-digit prefix with a zero followed by another digit",
        ),
        (
            "0/~2",
            false,
            "tilde not followed by 0 or 1 in the json-pointer part",
        ),
        (
            "0/foo/bar~",
            false,
            "unescaped tilde at the end of the json-pointer part",
        ),
        ("1#/foo/bar", false, "octothorpe followed by a json-pointer"),
        (
            "0//",
            true,
            "empty reference tokens in the json-pointer part",
        ),
        (
            "1\n",
            false,
            "trailing newline after the non-negative integer",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_relative_json_pointer(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
