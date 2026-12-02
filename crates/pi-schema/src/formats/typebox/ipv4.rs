//! Port of packages/schema/src/formats/typebox/ipv4.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use std::sync::LazyLock;

use regress::Regex;

static IPV4: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)$")
        .expect("valid pattern")
});

/// Returns true if the value is a IPV4 address (<http://tools.ietf.org/html/rfc2673#section-3.2>).
pub fn is_ipv4(value: &str) -> bool {
    IPV4.find(value).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `ipv4.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("192.168.0.1", true, "a valid IP address"),
        (
            "127.0.0.0.1",
            false,
            "an IP address with too many components",
        ),
        (
            "256.256.256.256",
            false,
            "an IP address with out-of-range values",
        ),
        ("127.0", false, "an IP address without 4 components"),
        (
            "127.1",
            false,
            "a 2-part address resolving to a routable IP (inet_aton shorthand)",
        ),
        (
            "127.0.1",
            false,
            "a 3-part address resolving to a routable IP (inet_aton shorthand)",
        ),
        ("0x7f000001", false, "an IP address as an integer"),
        ("2130706433", false, "an IP address as an integer (decimal)"),
        (
            "1\u{9e8}7.0.0.1",
            false,
            "invalid non-ASCII '\u{9e8}' (a Bengali 2)",
        ),
        (
            "\u{ff11}\u{ff19}\u{ff12}.\u{ff11}\u{ff16}\u{ff18}.\u{ff11}.\u{ff11}",
            false,
            "invalid fullwidth digits (non-ASCII)",
        ),
        (
            "\u{1d7cf}\u{1d7d7}\u{1d7d0}.\u{1d7cf}\u{1d7d4}\u{1d7d6}.\u{1d7cf}.\u{1d7cf}",
            false,
            "invalid mathematical bold digits (non-ASCII)",
        ),
        (
            "192.168.1.0/24",
            false,
            "netmask is not a part of ipv4 address",
        ),
        (" 192.168.0.1", false, "leading whitespace is invalid"),
        ("192.168.0.1 ", false, "trailing whitespace is invalid"),
        ("192.168.0.1\n", false, "trailing newline is invalid"),
        ("0x7f.0.0.1", false, "hexadecimal notation is invalid"),
        ("0o10.0.0.1", false, "octal notation explicit is invalid"),
        ("192.168..1", false, "empty part (double dot) is invalid"),
        (".192.168.0.1", false, "leading dot is invalid"),
        ("192.168.0.1.", false, "trailing dot is invalid"),
        ("0.0.0.0", true, "minimum valid IPv4 address"),
        ("255.255.255.255", true, "maximum valid IPv4 address"),
        (
            "200.0.0.0",
            true,
            "valid IPv4 with an octet in the 200 to 249 range",
        ),
        ("10.20.30.40", true, "valid IPv4 with two-digit octets"),
        ("", false, "empty string is invalid"),
        ("+1.2.3.4", false, "plus sign is invalid"),
        ("-1.2.3.4", false, "negative sign is invalid"),
        ("1e2.0.0.1", false, "exponential notation is invalid"),
        ("192.168.a.1", false, "alpha characters are invalid"),
        ("192. 168.0.1", false, "internal whitespace is invalid"),
        ("192.168.0.1\t", false, "tab character is invalid"),
        (
            "192.168.0.1\u{0}.evil.com",
            false,
            "additional content after an embedded NUL byte",
        ),
        ("192.168.0.1:80", false, "with port number is invalid"),
        (
            "::ffff:192.168.0.1",
            false,
            "an IPv4-mapped IPv6 address is invalid",
        ),
        (
            "192.168.0.256",
            false,
            "single octet out of range in last position",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_ipv4(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
