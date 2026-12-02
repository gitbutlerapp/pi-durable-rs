//! Port of packages/schema/src/formats/typebox/ipv6.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: the `i` flag regex runs through `test_ignore_case`, which matches JavaScript's case folding.

use std::sync::LazyLock;

use regress::Regex;

use crate::formats::test_ignore_case;

static IPV6: LazyLock<Regex> = LazyLock::new(|| {
    Regex::with_flags(
        r"^(?:(?:(?:[0-9a-f]{1,4}:){6}|::(?:[0-9a-f]{1,4}:){5}|(?:[0-9a-f]{1,4})?::(?:[0-9a-f]{1,4}:){4}|(?:(?:[0-9a-f]{1,4}:)?[0-9a-f]{1,4})?::(?:[0-9a-f]{1,4}:){3}|(?:(?:[0-9a-f]{1,4}:){0,2}[0-9a-f]{1,4})?::(?:[0-9a-f]{1,4}:){2}|(?:(?:[0-9a-f]{1,4}:){0,3}[0-9a-f]{1,4})?::[0-9a-f]{1,4}:|(?:(?:[0-9a-f]{1,4}:){0,4}[0-9a-f]{1,4})?::)(?:[0-9a-f]{1,4}:[0-9a-f]{1,4}|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d))|(?:(?:[0-9a-f]{1,4}:){0,5}[0-9a-f]{1,4})?::[0-9a-f]{1,4}|(?:(?:[0-9a-f]{1,4}:){0,6}[0-9a-f]{1,4})?::)$",
        "i",
    )
    .expect("valid pattern")
});

/// Returns true if the value is an IPv6 address (<http://tools.ietf.org/html/rfc2373#section-2.2>).
pub fn is_ipv6(value: &str) -> bool {
    test_ignore_case(&IPV6, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `ipv6.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("::1", true, "a valid IPv6 address"),
        ("12345::", false, "a group with 5 hex digits is invalid"),
        ("::abef", true, "trailing 4 hex symbols is valid"),
        ("::abcef", false, "trailing 5 hex symbols is invalid"),
        (
            "1:1:1:1:1:1:1:1:1:1:1:1:1:1:1:1",
            false,
            "an IPv6 address with too many components",
        ),
        (
            "::laptop",
            false,
            "an IPv6 address containing illegal characters",
        ),
        ("::", true, "no digits is valid"),
        ("::42:ff:1", true, "leading colons is valid"),
        ("d6::", true, "trailing colons is valid"),
        (":2:3:4:5:6:7:8", false, "missing leading octet is invalid"),
        ("1:2:3:4:5:6:7:", false, "missing trailing octet is invalid"),
        (
            ":2:3:4::8",
            false,
            "missing leading octet with omitted octets later",
        ),
        (
            "1:d6::42",
            true,
            "single set of double colons in the middle is valid",
        ),
        ("1::d6::42", false, "two sets of double colons is invalid"),
        (
            "1::d6:192.168.0.1",
            true,
            "mixed format with the ipv4 section as decimal octets",
        ),
        (
            "1:2::192.168.0.1",
            true,
            "mixed format with double colons between the sections",
        ),
        (
            "1::2:192.168.256.1",
            false,
            "mixed format with ipv4 section with octet out of range",
        ),
        (
            "1::2:192.168.ff.1",
            false,
            "mixed format with ipv4 section with a hex octet",
        ),
        (
            "::ffff:192.168.0.1",
            true,
            "mixed format with leading double colons (ipv4-mapped ipv6 address)",
        ),
        ("1:2:3:4:5:::8", false, "triple colons is invalid"),
        ("1:2:3:4:5:6:7:8", true, "8 octets"),
        (
            "1:2:3:4:5:6:7",
            false,
            "insufficient octets without double colons",
        ),
        ("1", false, "no colons is invalid"),
        ("127.0.0.1", false, "ipv4 is not ipv6"),
        ("1:2:3:4:1.2.3", false, "ipv4 segment must have 4 octets"),
        ("  ::1", false, "leading whitespace is invalid"),
        ("::1  ", false, "trailing whitespace is invalid"),
        ("fe80::/64", false, "netmask is not a part of ipv6 address"),
        (
            "fe80::a%eth1",
            false,
            "zone id is not a part of ipv6 address",
        ),
        (
            "1000:1000:1000:1000:1000:1000:255.255.255.255",
            true,
            "a long valid ipv6",
        ),
        (
            "100:100:100:100:100:100:255.255.255.255.255",
            false,
            "a long invalid ipv6, below length limit, first",
        ),
        (
            "100:100:100:100:100:100:100:255.255.255.255",
            false,
            "a long invalid ipv6, below length limit, second",
        ),
        (
            "1:2:3:4:5:6:7:\u{9ea}",
            false,
            "invalid non-ASCII '\u{9ea}' (a Bengali 4)",
        ),
        (
            "1:2::192.16\u{9ea}.0.1",
            false,
            "invalid non-ASCII '\u{9ea}' (a Bengali 4) in the IPv4 portion",
        ),
        ("[::1]", false, "a bracketed address is invalid"),
        (
            "::ffff:192.168.0.01",
            false,
            "a leading zero in the last IPv4 octet is invalid",
        ),
        ("2001:DB8::1", true, "uppercase hex digits are valid"),
        (
            "2001:0db8:0000:0000:0000:0000:0000:0001",
            true,
            "leading zeros in every group are valid",
        ),
        (
            "1:2::3:4:5:6",
            true,
            "two groups before '::' and four groups after is valid",
        ),
        (
            "1:2:3:4:5:6:7:8::",
            false,
            "eight groups alongside '::' is invalid",
        ),
        ("::1\n", false, "trailing newline is invalid"),
        (
            "::ffff:256.1.1.1",
            false,
            "an out-of-range first octet in the embedded IPv4 is invalid",
        ),
        (
            "1::2:3:4:5:6",
            true,
            "one group before '::' and five groups after is valid",
        ),
        (
            "::1:2:3:4:5:6",
            true,
            "'::' followed by six groups is valid",
        ),
        (
            "::1:2:3:4:5:1.2.3.4",
            true,
            "leading '::' before five groups and an embedded IPv4 is valid",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_ipv6(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
