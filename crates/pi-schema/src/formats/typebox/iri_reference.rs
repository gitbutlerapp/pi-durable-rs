//! Port of packages/schema/src/formats/typebox/iri_reference.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: `URL.canParse(value, base)` is `url::can_parse`.

use std::sync::LazyLock;

use regress::Regex;

use super::url::can_parse;

// Rejects unencoded spaces (0x20), backslashes, control characters (0x00-0x1F, 0x7F), or malformed percent-encodings
static INVALID_IRI_CHARS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[\x00-\x20\x7F\\]|%(?![0-9a-fA-F]{2})").expect("valid pattern"));
// Detects malformed scheme/authority patterns lacking a colon (e.g. "httpx//example.com")
static MALFORMED_SCHEME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z][a-zA-Z0-9+\-.]*\/\/").expect("valid pattern"));
static BASE: LazyLock<url::Url> =
    LazyLock::new(|| url::Url::parse("http://example.com").expect("valid base"));

/// Returns true if the value is an IRI reference (<https://tools.ietf.org/html/rfc3987>).
pub fn is_iri_reference(value: &str) -> bool {
    INVALID_IRI_CHARS.find(value).is_none()
        && MALFORMED_SCHEME.find(value).is_none()
        && can_parse(value, Some(&BASE))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `iri-reference.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        (
            "http://\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/?\u{2202}\u{e9}\u{153}=\u{3c0}\u{ee}x#\u{3c0}\u{ee}\u{fc}x",
            true,
            "a valid IRI",
        ),
        (
            "//\u{192}\u{f8}\u{f8}.\u{df}\u{e5}r/?\u{2202}\u{e9}\u{153}=\u{3c0}\u{ee}x#\u{3c0}\u{ee}\u{fc}x",
            true,
            "a valid protocol-relative IRI Reference",
        ),
        (
            "/\u{e2}\u{3c0}\u{3c0}",
            true,
            "a valid relative IRI Reference",
        ),
        (
            "\\\\WINDOWS\\fil\u{eb}\u{df}\u{e5}r\u{e9}",
            false,
            "an invalid IRI Reference",
        ),
        ("\u{e2}\u{3c0}\u{3c0}", true, "a valid IRI Reference"),
        ("#\u{192}r\u{e4}gm\u{ea}nt", true, "a valid IRI fragment"),
        (
            "#\u{192}r\u{e4}g\\m\u{ea}nt",
            false,
            "an invalid IRI fragment",
        ),
        (
            "//[::ffff:192.168.0.01]/p",
            false,
            "an embedded IPv4 with a leading zero is invalid",
        ),
        (
            "//[2001:db8::1]/p",
            true,
            "a valid protocol-relative IRI Reference with a compressed IPv6 host",
        ),
        (
            "/\u{e2}\u{3c0}\u{3c0}/\u{10300}",
            true,
            "a valid relative IRI Reference with a supplementary-plane character",
        ),
        (
            "?q=\u{f0000}",
            true,
            "a query-only IRI Reference with a supplementary private-use char",
        ),
        (
            "/\u{e2}\u{3c0}\u{3c0}\n",
            false,
            "a trailing newline after a valid IRI Reference is invalid",
        ),
        (
            "/%6G",
            false,
            "invalid percent-encoding with non-hex digits",
        ),
        ("/%A", false, "incomplete percent-encoding triplet"),
        ("/%", false, "lone percent sign is invalid"),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_iri_reference(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
