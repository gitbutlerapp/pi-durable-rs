//! Port of packages/schema/src/formats/typebox/iri.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: `URL.canParse` is `url::can_parse`. The length guard counts UTF-16 code units,
//! as upstream's `.length`.

use std::sync::LazyLock;

use pi_js::utf16_len;
use regress::Regex;

use super::url::can_parse;

const IPV_FUTURE_MATCH_MAX_LENGTH: usize = 2048;
// Guarded By IPV_FUTURE_MATCH_MAX_LENGTH
static IPV_FUTURE_MATCH: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\[[vV][0-9a-fA-F]+\.[^\]]+\]").expect("valid pattern"));
static INVALID_IRI_CHARS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[\x00-\x20<>^`{|}\\]").expect("valid pattern"));
static INVALID_PERCENT_ENCODING: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"%(?![0-9a-fA-F]{2})").expect("valid pattern"));

// ------------------------------------------------------------------
// NarrowIpvFuture
//
// Substitutes an IPvFuture address with a standard IPv6 loopback
// address ([::1]). We do this because the native URL.canParse
// (WHATWG standard) rejects IPvFuture literals, which are
// otherwise valid in RFC 3987. Because regex substitution can
// be expensive on large strings, this operation is strictly
// limited to inputs under a defined length threshold.
//
// (review-optimization)
//
// ------------------------------------------------------------------
fn narrow_ipv_future(value: &str) -> String {
    if utf16_len(value) < IPV_FUTURE_MATCH_MAX_LENGTH {
        IPV_FUTURE_MATCH.replace(value, "[::1]")
    } else {
        value.to_string()
    }
}
/// Returns true if the value is a valid Internationalized Resource Identifier
/// (<https://datatracker.ietf.org/doc/html/rfc3987>).
pub fn is_iri(value: &str) -> bool {
    // 1. Reject strings containing unencoded whitespace or illegal control characters.
    if INVALID_IRI_CHARS.find(value).is_some() {
        return false;
    }
    // 2. Reject malformed percent-encoding triplets.
    if INVALID_PERCENT_ENCODING.find(value).is_some() {
        return false;
    }
    // 3. Delegate to the native URL parser, patching the IPvFuture edge case beforehand.
    can_parse(&narrow_ipv_future(value), None)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `iri.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/?\u{2202}\u{e9}\u{153}=\u{3c0}\u{ee}x#\u{3c0}\u{ee}\u{fc}x",
            true,
            "a valid IRI with anchor tag",
        ),
        (
            "http://\u{192}\u{f8}\u{f8}.com/blah_(w\u{ee}k\u{ef}p\u{e9}di\u{e5})_blah#\u{df}it\u{e9}-1",
            true,
            "a valid IRI with anchor tag and parentheses",
        ),
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/?q=Test%20URL-encoded%20stuff",
            true,
            "a valid IRI with URL-encoded stuff",
        ),
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/%6G",
            false,
            "invalid percent-encoding with non-hex digits",
        ),
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/%A",
            false,
            "incomplete percent-encoding triplet",
        ),
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/%",
            false,
            "lone percent sign is invalid",
        ),
        (
            "http://-.~_!$&'()*+,;=:%40:80%2f::::::@example.com",
            true,
            "a valid IRI with many special characters",
        ),
        (
            "http://[2001:0db8:85a3:0000:0000:8a2e:0370:7334]",
            true,
            "a valid IRI based on IPv6",
        ),
        (
            "http://2001:0db8:85a3:0000:0000:8a2e:0370:7334",
            false,
            "an IPv6 address without enclosing brackets is invalid",
        ),
        ("/abc", false, "an invalid relative IRI Reference"),
        (
            "\\\\WINDOWS\\fil\u{eb}\u{df}\u{e5}r\u{e9}",
            false,
            "an invalid IRI",
        ),
        (
            "\u{e2}\u{3c0}\u{3c0}",
            false,
            "an invalid IRI though valid IRI reference",
        ),
        (
            "http://[::ffff:192.168.0.01]",
            false,
            "an IPv6 host whose embedded IPv4 has a leading zero is invalid",
        ),
        (
            "http://[2001:db8::1]",
            true,
            "a valid IRI with a compressed IPv6 host",
        ),
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/\n",
            false,
            "a trailing newline after a valid IRI is invalid",
        ),
        (
            "http://192.168.0.1/p",
            true,
            "a valid IRI with an IPv4 host",
        ),
        (
            "urn:example:resource",
            true,
            "a valid IRI with no authority and a rootless path",
        ),
        (
            "file:/etc/hosts",
            true,
            "a valid IRI with no authority and an absolute path",
        ),
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/\u{10300}",
            true,
            "a valid IRI with a supplementary-plane character in the path",
        ),
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/?q=\u{f0000}",
            true,
            "a valid IRI with a supplementary-plane private-use char in query",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_iri(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
