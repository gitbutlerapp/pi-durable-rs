//! Port of packages/schema/src/formats/typebox/uuid.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: the `i` flag regex runs through `test_ignore_case`, which matches JavaScript's case folding.

use std::sync::LazyLock;

use regress::Regex;

use crate::formats::test_ignore_case;

static UUID: LazyLock<Regex> = LazyLock::new(|| {
    Regex::with_flags(r#"^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$"#, "i")
        .expect("valid pattern")
});

/// Returns true if the value is a uuid (<https://www.rfc-editor.org/info/rfc4122/>,
/// <https://www.rfc-editor.org/info/rfc9562/>).
pub fn is_uuid(value: &str) -> bool {
    test_ignore_case(&UUID, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `uuid.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        (
            "2EB8AA08-AA98-11EA-B4AA-73B441D16380",
            true,
            "all upper-case",
        ),
        (
            "2eb8aa08-aa98-11ea-b4aa-73b441d16380",
            true,
            "all lower-case",
        ),
        ("2eb8aa08-AA98-11ea-B4Aa-73B441D16380", true, "mixed case"),
        (
            "00000000-0000-0000-0000-000000000000",
            true,
            "all zeroes is valid",
        ),
        ("2eb8aa08-aa98-11ea-b4aa-73b441d1638", false, "wrong length"),
        ("2eb8aa08-aa98-11ea-73b441d16380", false, "missing section"),
        (
            "2eb8aa08-aa98-11ea-b4ga-73b441d16380",
            false,
            "bad characters (not hex)",
        ),
        ("2eb8aa08aa9811eab4aa73b441d16380", false, "no dashes"),
        (
            "2eb8aa08aa98-11ea-b4aa73b441d16380",
            false,
            "too few dashes",
        ),
        (
            "2eb8-aa08-aa98-11ea-b4aa73b44-1d16380",
            false,
            "too many dashes",
        ),
        (
            "2eb8aa08aa9811eab4aa73b441d16380----",
            false,
            "dashes in the wrong spot",
        ),
        (
            "2eb8aa0-8aa98-11e-ab4aa7-3b441d16380",
            false,
            "shifted dashes",
        ),
        (
            "98d80576-482e-427f-8434-7f86890ab222",
            true,
            "valid version 4",
        ),
        (
            "99c17cbb-656f-564a-940f-1a4568f03487",
            true,
            "valid version 5",
        ),
        (
            "99c17cbb-656f-664a-940f-1a4568f03487",
            true,
            "hypothetical version 6",
        ),
        (
            "99c17cbb-656f-f64a-940f-1a4568f03487",
            true,
            "hypothetical version 15",
        ),
        (
            "urn:uuid:2eb8aa08-aa98-11ea-b4aa-73b441d16380",
            false,
            "URN prefixed UUID is invalid",
        ),
        (
            "{2eb8aa08-aa98-11ea-b4aa-73b441d16380}",
            false,
            "a UUID wrapped in curly braces is invalid",
        ),
        (
            "2eb8aa08-aa98-11ea-b4aa-73b441d16380-",
            false,
            "trailing hyphen after a complete UUID is invalid",
        ),
        (
            "\u{9e8}eb8aa08-aa98-11ea-b4aa-73b441d16380",
            false,
            "non-ASCII digit '\u{9e8}' (a Bengali 2) is invalid",
        ),
        (
            "2eb8aa08-aa98-11ea-b4aa-73b441d1_380",
            false,
            "an underscore in place of a hex digit is invalid",
        ),
        (
            "2eb8aa08-aa98-11ea-b4aa-73b441d16380\n",
            false,
            "a trailing newline after a complete UUID is invalid",
        ),
        (
            "2eb8aa08-aa98-11ea-f4aa-73b441d16380",
            true,
            "a variant nibble not defined by RFC 4122 is valid",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_uuid(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
