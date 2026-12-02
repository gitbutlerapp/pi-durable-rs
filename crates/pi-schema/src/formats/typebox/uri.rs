//! Port of packages/schema/src/formats/typebox/uri.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: the `i` flag regex runs through `test_ignore_case`, which matches JavaScript's case folding.

use std::sync::LazyLock;

use regress::Regex;

use crate::formats::test_ignore_case;

static URI: LazyLock<Regex> = LazyLock::new(|| {
    Regex::with_flags(
        r#"^[a-z][a-z0-9+\-.]*:(?:\/\/(?:(?:[-a-z0-9._~!$&'()*+,;=:]|%[0-9a-f]{2})*@)?(?:\[(?:(?:(?:[\da-f]{1,4}:){6}(?:[\da-f]{1,4}:[\da-f]{1,4}|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d))|::(?:[\da-f]{1,4}:){5}(?:[\da-f]{1,4}:[\da-f]{1,4}|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d))|(?:[\da-f]{1,4})?::(?:[\da-f]{1,4}:){4}(?:[\da-f]{1,4}:[\da-f]{1,4}|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d))|(?:(?:[\da-f]{1,4}:){0,1}[\da-f]{1,4})?::(?:[\da-f]{1,4}:){3}(?:[\da-f]{1,4}:[\da-f]{1,4}|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d))|(?:(?:[\da-f]{1,4}:){0,2}[\da-f]{1,4})?::(?:[\da-f]{1,4}:){2}(?:[\da-f]{1,4}:[\da-f]{1,4}|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d))|(?:(?:[\da-f]{1,4}:){0,3}[\da-f]{1,4})?::[\da-f]{1,4}:(?:[\da-f]{1,4}:[\da-f]{1,4}|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d))|(?:(?:[\da-f]{1,4}:){0,4}[\da-f]{1,4})?::(?:[\da-f]{1,4}:[\da-f]{1,4}|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d))|(?:(?:[\da-f]{1,4}:){0,5}[\da-f]{1,4})?::[\da-f]{1,4}|(?:(?:[\da-f]{1,4}:){0,6}[\da-f]{1,4})?::)|v[0-9a-f]+\.[-a-z0-9._~!$&'()*+,;=:]+)\]|(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)|(?:[-a-z0-9._~!$&'()*+,;=]|%[0-9a-f]{2})*)(?::\d*)?(?:\/(?:[-a-z0-9._~!$&'()*+,;=:@]|%[0-9a-f]{2})*)*|\/(?:(?:[-a-z0-9._~!$&'()*+,;=:@]|%[0-9a-f]{2})+(?:\/(?:[-a-z0-9._~!$&'()*+,;=:@]|%[0-9a-f]{2})*)*)?|(?:[-a-z0-9._~!$&'()*+,;=:@]|%[0-9a-f]{2})+(?:\/(?:[-a-z0-9._~!$&'()*+,;=:@]|%[0-9a-f]{2})*)*)?(?:\?(?:[-a-z0-9._~!$&'()*+,;=:@/?]|%[0-9a-f]{2})*)?(?:#(?:[-a-z0-9._~!$&'()*+,;=:@/?]|%[0-9a-f]{2})*)?$"#,
        "i",
    )
    .expect("valid pattern")
});

/// Returns true if the value is a valid Uniform Resource Identifier (<https://tools.ietf.org/html/rfc3986>).
pub fn is_uri(value: &str) -> bool {
    test_ignore_case(&URI, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `uri.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        (
            "http://foo.bar/?baz=qux#quux",
            true,
            "a valid URL with anchor tag",
        ),
        (
            "http://foo.com/blah_(wikipedia)_blah#cite-1",
            true,
            "a valid URL with anchor tag and parentheses",
        ),
        (
            "http://foo.bar/?q=Test%20URL-encoded%20stuff",
            true,
            "a valid URL with URL-encoded stuff",
        ),
        (
            "http://xn--nw2a.xn--j6w193g/",
            true,
            "a valid puny-coded URL ",
        ),
        (
            "http://-.~_!$&'()*+,;=:%40:80%2f::::::@example.com",
            true,
            "a valid URL with many special characters",
        ),
        ("http://223.255.255.254", true, "a valid URL based on IPv4"),
        (
            "ftp://ftp.is.co.za/rfc/rfc1808.txt",
            true,
            "a valid URL with ftp scheme",
        ),
        (
            "http://www.ietf.org/rfc/rfc2396.txt",
            true,
            "a valid URL for a simple text file",
        ),
        (
            "ldap://[2001:db8::7]/c=GB?objectClass?one",
            true,
            "a valid URL",
        ),
        ("mailto:John.Doe@example.com", true, "a valid mailto URI"),
        (
            "news:comp.infosystems.www.servers.unix",
            true,
            "a valid newsgroup URI",
        ),
        ("tel:+1-816-555-1212", true, "a valid tel URI"),
        (
            "urn:oasis:names:specification:docbook:dtd:xml:4.1.2",
            true,
            "a valid URN",
        ),
        (
            "//foo.bar/?baz=qux#quux",
            false,
            "an invalid protocol-relative URI Reference",
        ),
        ("/abc", false, "an invalid relative URI Reference"),
        ("\\\\WINDOWS\\fileshare", false, "an invalid URI"),
        ("abc", false, "an invalid URI though valid URI reference"),
        (
            "http:// shouldfail.com",
            false,
            "an invalid URI with spaces",
        ),
        (
            ":// should fail",
            false,
            "an invalid URI with spaces and missing scheme",
        ),
        ("bar,baz:foo", false, "an invalid URI with comma in scheme"),
        ("https://[@example.org/test.txt", false, "invalid userinfo"),
        (
            "https://example.org/foobar\u{ae}.txt",
            false,
            "unescaped non US-ASCII characters",
        ),
        (
            "https://example.org/foobar\\.txt",
            false,
            "invalid backslash character",
        ),
        (
            "https://example.org/foobar\".txt",
            false,
            "invalid \" character",
        ),
        (
            "https://example.org/foobar<>.txt",
            false,
            "invalid <> characters",
        ),
        (
            "https://example.org/foobar{}.txt",
            false,
            "invalid {} characters",
        ),
        (
            "https://example.org/foobar^.txt",
            false,
            "invalid ^ character",
        ),
        (
            "https://example.org/foobar`.txt",
            false,
            "invalid ` character",
        ),
        (
            "https://example.org/foo bar.txt",
            false,
            "invalid SPACE character",
        ),
        (
            "https://example.org/foobar|.txt",
            false,
            "invalid | character",
        ),
        (
            "http://087.10.0.1/",
            true,
            "URI with leading-zero IPv4 is structurally valid as a reg-name",
        ),
        (
            "http://999.999.999.999/",
            true,
            "URI with out-of-bounds IPv4 is structurally valid as a reg-name",
        ),
        (
            "http://example.com/%6G",
            false,
            "invalid percent-encoding with non-hex digits",
        ),
        (
            "http://example.com/%A",
            false,
            "incomplete percent-encoding triplet",
        ),
        (
            "http://example.com/%",
            false,
            "lone percent sign is invalid",
        ),
        (
            "1http://example.com",
            false,
            "scheme must start with a letter",
        ),
        ("ht_tp://example.com", false, "invalid character in scheme"),
        (
            "http://example.com:abc/path",
            false,
            "non-numeric port is invalid",
        ),
        (
            "http://[::ffff:01.2.3.4]",
            false,
            "leading zero in an embedded IPv4 address is invalid",
        ),
        (
            "http:/[::1]",
            false,
            "square brackets are not allowed in a path segment",
        ),
        (
            "http://foo.bar/\n",
            false,
            "a trailing newline after a valid URI is invalid",
        ),
        (
            "http://2001:0db8:85a3:0000:0000:8a2e:0370:7334",
            false,
            "an IPv6 address without enclosing brackets is invalid",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_uri(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
