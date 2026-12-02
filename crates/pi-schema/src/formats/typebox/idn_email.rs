//! Port of packages/schema/src/formats/typebox/idn_email.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: NFC normalization is `icu_normalizer`.

use std::sync::LazyLock;

use regress::Regex;

static IDN_EMAIL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::with_flags(
        r#"^(?:[A-Za-z0-9!#$%&'*+/=?^_`{|}~\u{0080}-\u{10FFFF}-]+(?:\.[A-Za-z0-9!#$%&'*+/=?^_`{|}~\u{0080}-\u{10FFFF}-]+)*|"(?:[^"\\]|\\.)*")@[\p{L}\p{N}](?:[\p{L}\p{N}-]{0,62})(?<!-)(?:\.[\p{L}\p{N}](?:[\p{L}\p{N}-]{0,62})(?<!-))*$"#,
        "iu",
    )
    .expect("valid pattern")
});

/// Returns true if the value is an IdnEmail (<https://datatracker.ietf.org/doc/html/rfc4952>).
pub fn is_idn_email(value: &str) -> bool {
    IDN_EMAIL
        .find(&icu_normalizer::ComposingNormalizerBorrowed::new_nfc().normalize(value))
        .is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `idn-email.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        (
            "\u{c2e4}\u{b840}@\u{c2e4}\u{b840}.\u{d14c}\u{c2a4}\u{d2b8}",
            true,
            "a valid idn e-mail (example@example.test in Hangul)",
        ),
        ("2962", false, "an invalid e-mail/idn e-mail address"),
        ("joe.bloggs@example.com", true, "a valid e-mail address"),
        (
            "\u{3b4}\u{3bf}\u{3ba}\u{3b9}\u{3bc}\u{3ae}@example.com",
            true,
            "a non-ASCII local part with an ASCII domain is valid",
        ),
        (
            "\"\u{3b4}\u{3bf}\u{3ba}\u{3b9}\u{3bc}\u{3ae}\"@example.com",
            true,
            "a non-ASCII quoted local part is valid",
        ),
        (
            "user@cafe\u{301}.com",
            true,
            "a domain label that is not in Unicode NFC is valid",
        ),
        (
            "cafe\u{301}@example.com",
            true,
            "a local part that is not in Unicode NFC is valid",
        ),
        (
            "\u{85}@example.com",
            true,
            "a C1 control in the local part is valid",
        ),
        (
            "\u{ffff}@example.com",
            true,
            "a noncharacter in the local part is valid",
        ),
        (
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa@example.com",
            true,
            "a local part at the 64-octet limit is valid",
        ),
        (
            "user\u{ff20}example.com",
            false,
            "a fullwidth commercial at is not a local-part separator",
        ),
        (
            "\u{1d54f}@example.com",
            true,
            "a local part with a supplementary-plane character is valid",
        ),
        (
            "\u{3b4}\u{3bf}\u{3ba}\u{3b9}\u{3bc}\u{3ae}@-example.com",
            false,
            "a domain label starting with a hyphen is not valid",
        ),
        (
            "\u{3b4}\u{3bf}\u{3ba}\u{3b9}\u{3bc}\u{3ae}@example-.com",
            false,
            "a domain label ending with a hyphen is not valid",
        ),
        (
            "\u{3b4}\u{3bf}\u{3ba}\u{3b9}\u{3bc}\u{3ae}@.example.com",
            false,
            "a domain starting with a dot is not valid",
        ),
        (
            "\u{3b4}\u{3bf}\u{3ba}\u{3b9}\u{3bc}\u{3ae}@example.com.",
            false,
            "a domain ending with a dot is not valid",
        ),
        (
            "\u{3b4}\u{3bf}\u{3ba}\u{3b9}\u{3bc}\u{3ae}@example..com",
            false,
            "two subsequent dots inside the domain are not valid",
        ),
        (
            "\u{3b4}\u{3bf}\u{3ba}\u{3b9}\u{3bc}\u{3ae}@",
            false,
            "domain is required",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_idn_email(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
