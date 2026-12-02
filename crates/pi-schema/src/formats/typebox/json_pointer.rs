//! Port of packages/schema/src/formats/typebox/json_pointer.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use std::sync::LazyLock;

use regress::Regex;

static JSON_POINTER: LazyLock<Regex> =
    LazyLock::new(|| Regex::with_flags(r#"^(?:\/(?:[^~/]|~0|~1)*)*$"#, "").expect("valid pattern"));

/// Returns true if the value is a json pointer (<https://datatracker.ietf.org/doc/html/rfc6901>, after ajv-formats).
pub fn is_json_pointer(value: &str) -> bool {
    JSON_POINTER.find(value).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `json-pointer.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("/foo/bar~0/baz~1/%a", true, "a valid JSON-pointer"),
        (
            "/foo/bar~",
            false,
            "not a valid JSON-pointer (~ not escaped)",
        ),
        ("/foo//bar", true, "valid JSON-pointer with empty segment"),
        (
            "/foo/bar/",
            true,
            "valid JSON-pointer with the last empty segment",
        ),
        ("", true, "valid JSON-pointer as stated in RFC 6901 #1"),
        ("/foo", true, "valid JSON-pointer as stated in RFC 6901 #2"),
        (
            "/foo/0",
            true,
            "valid JSON-pointer as stated in RFC 6901 #3",
        ),
        ("/", true, "valid JSON-pointer as stated in RFC 6901 #4"),
        ("/a~1b", true, "valid JSON-pointer as stated in RFC 6901 #5"),
        ("/c%d", true, "valid JSON-pointer as stated in RFC 6901 #6"),
        ("/e^f", true, "valid JSON-pointer as stated in RFC 6901 #7"),
        ("/g|h", true, "valid JSON-pointer as stated in RFC 6901 #8"),
        ("/i\\j", true, "valid JSON-pointer as stated in RFC 6901 #9"),
        (
            "/k\"l",
            true,
            "valid JSON-pointer as stated in RFC 6901 #10",
        ),
        ("/ ", true, "valid JSON-pointer as stated in RFC 6901 #11"),
        (
            "/m~0n",
            true,
            "valid JSON-pointer as stated in RFC 6901 #12",
        ),
        (
            "/foo/-",
            true,
            "valid JSON-pointer used adding to the last array position",
        ),
        (
            "/foo/-/bar",
            true,
            "valid JSON-pointer (- used as object member name)",
        ),
        (
            "/~1~0~0~1~1",
            true,
            "valid JSON-pointer (multiple escaped characters)",
        ),
        (
            "/~1.1",
            true,
            "valid JSON-pointer (escaped with fraction part) #1",
        ),
        (
            "/~0.1",
            true,
            "valid JSON-pointer (escaped with fraction part) #2",
        ),
        (
            "#",
            false,
            "not a valid JSON-pointer (URI Fragment Identifier) #1",
        ),
        (
            "#/",
            false,
            "not a valid JSON-pointer (URI Fragment Identifier) #2",
        ),
        (
            "#a",
            false,
            "not a valid JSON-pointer (URI Fragment Identifier) #3",
        ),
        (
            "/~0~",
            false,
            "not a valid JSON-pointer (some escaped, but not all) #1",
        ),
        (
            "/~0/~",
            false,
            "not a valid JSON-pointer (some escaped, but not all) #2",
        ),
        (
            "/~2",
            false,
            "not a valid JSON-pointer (wrong escape character) #1",
        ),
        (
            "/~-1",
            false,
            "not a valid JSON-pointer (wrong escape character) #2",
        ),
        (
            "/~~",
            false,
            "not a valid JSON-pointer (multiple characters not escaped)",
        ),
        (
            "a",
            false,
            "not a valid JSON-pointer (isn't empty nor starts with /) #1",
        ),
        (
            "0",
            false,
            "not a valid JSON-pointer (isn't empty nor starts with /) #2",
        ),
        (
            "a/a",
            false,
            "not a valid JSON-pointer (isn't empty nor starts with /) #3",
        ),
        (
            "/foo/bar/\u{1f60e}",
            true,
            "valid JSON-pointer (Unicode characters allowed by RFC 6901)",
        ),
        (
            "/foo\u{0}bar\n\tbaz",
            true,
            "valid JSON-pointer (control characters allowed after JSON unescaping)",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_json_pointer(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
