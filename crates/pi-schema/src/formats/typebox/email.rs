//! Port of packages/schema/src/formats/typebox/email.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: the `i` flag regex runs through `test_ignore_case`, which matches JavaScript's case folding.

use std::sync::LazyLock;

use regress::Regex;

use crate::formats::test_ignore_case;

static EMAIL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::with_flags(
        r#"^(?:[a-z0-9!#$%&'*+/=?^_`{|}~-]+(?:\.[a-z0-9!#$%&'*+/=?^_`{|}~-]+)*|"(?:[^"\\]|\\[\x20-\x7e])*")@(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*|\[(?:IPv6:[a-f0-9:]+|(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])(?:\.(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])){3})\])$"#,
        "i",
    )
    .expect("valid pattern")
});

/// Returns true if the value is an Email (<https://datatracker.ietf.org/doc/html/rfc5322>).
pub fn is_email(value: &str) -> bool {
    test_ignore_case(&EMAIL, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `email.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("joe.bloggs@example.com", true, "a valid e-mail address"),
        ("2962", false, "an invalid e-mail address"),
        ("te~st@example.com", true, "tilde in local part is valid"),
        (
            "~test@example.com",
            true,
            "tilde before local part is valid",
        ),
        ("test~@example.com", true, "tilde after local part is valid"),
        (
            "\"joe bloggs\"@example.com",
            true,
            "a quoted string with a space in the local part is valid",
        ),
        (
            "\"joe..bloggs\"@example.com",
            true,
            "a quoted string with a double dot in the local part is valid",
        ),
        (
            "\"joe@bloggs\"@example.com",
            true,
            "a quoted string with a @ in the local part is valid",
        ),
        (
            "joe.bloggs@[127.0.0.1]",
            true,
            "an IPv4-address-literal after the @ is valid",
        ),
        (
            "joe.bloggs@[IPv6:::1]",
            true,
            "an IPv6-address-literal after the @ is valid",
        ),
        (
            ".test@example.com",
            false,
            "dot before local part is not valid",
        ),
        (
            "test.@example.com",
            false,
            "dot after local part is not valid",
        ),
        (
            "te.s.t@example.com",
            true,
            "two separated dots inside local part are valid",
        ),
        (
            "te..st@example.com",
            false,
            "two subsequent dots inside local part are not valid",
        ),
        ("joe.bloggs@invalid=domain.com", false, "an invalid domain"),
        (
            "joe.bloggs@[127.0.0.300]",
            false,
            "an invalid IPv4-address-literal",
        ),
        (
            "user1@oceania.org, user2@oceania.org",
            false,
            "two email addresses is not valid",
        ),
        (
            "\"Winston Smith\" <winston.smith@recdep.minitrue> (Records Department)",
            false,
            "full \"From\" header is invalid",
        ),
        ("@example.com", false, "local part is required"),
        ("joe.bloggs@", false, "domain is required"),
        (
            "joe bloggs@example.com",
            false,
            "unquoted space in local part is invalid",
        ),
        (
            "test@255.255.255.255",
            true,
            "a domain that looks like an IPv4 address without brackets is valid",
        ),
        (
            "\"\"@iana.org",
            true,
            "an empty quoted string in the local part is valid",
        ),
        (
            "\" \"@iana.org",
            true,
            "a quoted string containing only a space in the local part is valid",
        ),
        (
            "test@c--n.com",
            true,
            "consecutive hyphens inside a domain label are valid",
        ),
        (
            "test@123.com",
            true,
            "a domain label starting with a digit is valid",
        ),
        (
            "a\u{e9}@iana.org",
            false,
            "a non-ASCII character in the local part is not valid",
        ),
        (
            "a@\u{e9}.org",
            false,
            "a non-ASCII character in the domain is not valid",
        ),
        (
            "a\u{ff20}iana.org",
            false,
            "a fullwidth commercial at is not a valid separator",
        ),
        (
            "\"test\\\u{a9}\"@iana.org",
            false,
            "a non-ASCII character in a quoted pair is not valid",
        ),
        (
            "test@iana.org\n",
            false,
            "a trailing line feed is not valid",
        ),
        (
            "test@iana.org\r",
            false,
            "a trailing carriage return is not valid",
        ),
        ("a@iana.org ", false, "a trailing space is not valid"),
        (" a@iana.org", false, "a leading space is not valid"),
        (
            "a\tb@iana.org",
            false,
            "a tab in the local part is not valid",
        ),
        (
            "\u{7f}@iana.org",
            false,
            "a delete character in the local part is not valid",
        ),
        (
            "\"test\"@iana.org",
            true,
            "a quoted string with no special characters in the local part is valid",
        ),
        (
            "\"\\a\"@iana.org",
            true,
            "a quoted pair in the local part is valid",
        ),
        (
            "\"\\\"\"@iana.org",
            true,
            "an escaped double quote in the local part is valid",
        ),
        (
            "\"\\\\\"@iana.org",
            true,
            "an escaped backslash in the local part is valid",
        ),
        (
            "test\"@iana.org",
            false,
            "an unescaped double quote in an unquoted local part is not valid",
        ),
        (
            "\"test\"test@iana.org",
            false,
            "text after the closing double quote in the local part is not valid",
        ),
        (
            "\"test@iana.org",
            false,
            "an unclosed double quote in the local part is not valid",
        ),
        ("a@b@c.org", false, "two unquoted @ signs are not valid"),
        (
            "test\\@test@iana.org",
            false,
            "a backslash-escaped @ in an unquoted local part is not valid",
        ),
        (
            "[1.2.3.4]@iana.org",
            false,
            "an address literal in the local part position is not valid",
        ),
        ("", false, "an empty string is not valid"),
        (
            "test@-iana.org",
            false,
            "a domain label starting with a hyphen is not valid",
        ),
        (
            "test@iana-.com",
            false,
            "a domain label ending with a hyphen is not valid",
        ),
        (
            "test@.iana.org",
            false,
            "a domain starting with a dot is not valid",
        ),
        (
            "test@iana.org.",
            false,
            "a domain ending with a dot is not valid",
        ),
        (
            "test@iana..com",
            false,
            "two subsequent dots inside the domain are not valid",
        ),
        ("test@io", true, "a single-label domain is valid"),
        (
            "test@[1.2.3.4",
            false,
            "an unclosed address literal is not valid",
        ),
        ("a@[]", false, "empty brackets after the @ are not valid"),
        (
            "a@[1.2.3]",
            false,
            "an IPv4-address-literal with three octets is not valid",
        ),
        (
            "a@[1.2.3.4.5]",
            false,
            "an IPv4-address-literal with five octets is not valid",
        ),
        (
            "test@[RFC-5322-domain-literal]",
            false,
            "bracketed content that is not an address is not valid",
        ),
        (
            "test@a[255.255.255.255]",
            false,
            "a domain label before the opening bracket is not valid",
        ),
        (
            "a@[ipv6:::1]",
            true,
            "a lowercase IPv6 tag in an address literal is valid",
        ),
        (
            "a,b@iana.org",
            false,
            "a comma in an unquoted local part is not valid",
        ),
        (
            "a;b@iana.org",
            false,
            "a semicolon in an unquoted local part is not valid",
        ),
        (
            "a:b@iana.org",
            false,
            "a colon in an unquoted local part is not valid",
        ),
        (
            "test(comment)@iana.org",
            false,
            "a parenthesis in an unquoted local part is not valid",
        ),
        (
            "a@b(c).org",
            false,
            "a parenthesis in the domain is not valid",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_email(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
