//! Port of packages/schema/src/formats/typebox/url.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: `URL.canParse` is `can_parse`, the WHATWG URL parser of the `url` crate with two differences from
//! Node's parser (ada) worked around, see `can_parse`. One difference remains: the `url` crate applies the Bidi rule
//! (RFC 5893) to a host with right-to-left characters, as the WHATWG URL standard asks, and Node does not, so
//! `https://-a.\u{628}` parses in Node and not here.

use std::sync::LazyLock;

use url::{ParseError, Url};

static ACE_PREFIX: LazyLock<regress::Regex> = LazyLock::new(|| {
    regress::Regex::with_flags(r"(?:x|%78)(n|%6e)(?:-|%2d){2}", "i").expect("valid pattern")
});

/// `URL.canParse(value, base)` as Node computes it.
///
/// A relative value of three or more slashes, such as `///a` against `http://example.com`, makes the `url` crate
/// fail with an empty host where the WHATWG standard skips the extra slashes: Node gives `http://a/`. For a special
/// base other than `file`, a value that starts with two slashes or backslashes is parsed again behind the base's
/// scheme (`http:///a`), which the standard reads the same way and the `url` crate parses.
pub(crate) fn can_parse(value: &str, base: Option<&Url>) -> bool {
    if parse_ace_tolerant(value, base) {
        return true;
    }
    let Some(base) = base else {
        return false;
    };
    let special = matches!(base.scheme(), "http" | "https" | "ws" | "wss" | "ftp");
    special
        && value.starts_with(['/', '\\'])
        && value[1..].starts_with(['/', '\\'])
        && parse_ace_tolerant(&format!("{}:{value}", base.scheme()), Some(base))
}

/// Node accepts a host that is ASCII after percent decoding without checking its `xn--` labels: `http://xn--abc.com`
/// parses. The `url` crate decodes such labels as punycode and fails on an invalid one. On that failure the value is
/// parsed again with every `xn--` (in any case, or with percent escapes such as `%78n--`) turned into `xx--`, which
/// leaves every other part of the URL valid or invalid as before. Tabs and newlines go first, as the parser removes
/// them before it reads the value, so `x\tn--` is an `xn--` too. The host was ASCII if the narrowed value still
/// parses with every non-ASCII character and every percent escape of a byte from 0x80 up replaced by `^`, a
/// forbidden host code point that the other parts of a URL take. A host with other characters, which UTS 46 mapped
/// or removed, then fails, and Node checks such a host in full, so that value stays rejected.
fn parse_ace_tolerant(value: &str, base: Option<&Url>) -> bool {
    let parse = |value: &str| Url::options().base_url(base).parse(value);
    match parse(value) {
        Ok(_) => true,
        Err(ParseError::IdnaError) => {
            let value: String = value
                .chars()
                .filter(|char| !matches!(char, '\t' | '\n' | '\r'))
                .collect();
            // The `n` of every `xn--`, also when written with percent escapes, becomes `x`.
            let narrowed = ACE_PREFIX.replace_all_with(&value, |found| {
                let n = found.group(1).expect("group 1 always takes part");
                format!(
                    "{}x{}",
                    &value[found.start()..n.start],
                    &value[n.end..found.end()]
                )
            });
            narrowed != value
                && parse(&narrowed).is_ok()
                && parse(&hide_non_ascii(&narrowed)).is_ok()
        }
        Err(_) => false,
    }
}

/// The value with every non-ASCII character and every percent escape of a byte from 0x80 up (`%80` to `%FF`, which
/// percent decoding turns into non-ASCII) replaced by `^`.
fn hide_non_ascii(value: &str) -> String {
    let mut hidden = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(char) = rest.chars().next() {
        let bytes = rest.as_bytes();
        let non_ascii_escape = char == '%'
            && bytes.len() >= 3
            && matches!(bytes[1], b'8' | b'9' | b'a'..=b'f' | b'A'..=b'F')
            && bytes[2].is_ascii_hexdigit();
        let skip = if non_ascii_escape {
            3
        } else if !char.is_ascii() {
            char.len_utf8()
        } else {
            hidden.push(char);
            rest = &rest[1..];
            continue;
        };
        hidden.push('^');
        rest = &rest[skip..];
    }
    hidden
}

/// Returns true if the value is a valid Uniform Resource Locator (<https://datatracker.ietf.org/doc/html/rfc3986>,
/// <https://datatracker.ietf.org/doc/html/rfc3987>).
pub fn is_url(value: &str) -> bool {
    can_parse(value, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        assert!(is_url("https://example.com/path?q=1#frag"));
        assert!(is_url("mailto:joe@example.com"));
        assert!(is_url("urn:isbn:0451450523"));
        assert!(is_url("http://[::1]:8080/"));
        assert!(!is_url("example.com"));
        assert!(!is_url("/relative/path"));
        assert!(!is_url("http://exa mple.com"));
        assert!(!is_url("https://[v1.fe]/"));
    }

    #[test]
    fn ascii_hosts_keep_their_xn_labels_unchecked() {
        assert!(is_url("http://xn--abc.com"));
        assert!(is_url("http://XN--.com/xn--"));
        assert!(is_url("http://xn--mnchen-3ya.de"));
        assert!(is_url("http://\u{fc}.xn--zca.com"));
        assert!(!is_url("http://\u{fc}.xn--abc.com"));
        assert!(!is_url("http://xn--abc\u{ad}.com"));
        assert!(is_url("http://%78N%2D-abc.com"));
    }

    // Each value's result is Node 22's `URL.canParse`.
    #[test]
    fn only_the_host_decides_whether_xn_labels_go_unchecked() {
        assert!(!is_url("http://xn--abc\u{ad}.com/xx--abc.com"));
        assert!(!is_url("http://a%C3%BC.xn--abc.com"));
        assert!(!is_url("file://xn--abc\u{ad}.com/xx--abc.com"));
        assert!(is_url("http://x\tn--abc.com"));
        assert!(is_url("http://xn--abc.com/\u{fc}"));
        assert!(is_url("http://\u{fc}@xn--abc.com/"));
        assert!(is_url("http://xn--abc.com?\u{fc}#\u{fc}"));
        assert!(is_url("http://xn--abc.com/%C3%BC"));
        assert!(is_url("http:xn--abc.com"));
        assert!(is_url("file://xn--abc.com/"));
        let base = Url::parse("http://e.com").expect("valid base");
        assert!(!can_parse("//xn--abc\u{ad}.com/xx--abc.com", Some(&base)));
        assert!(can_parse("//xn--abc.com/\u{fc}", Some(&base)));
    }

    #[test]
    fn extra_slashes_against_a_special_base() {
        let base = Url::parse("http://example.com").expect("valid base");
        for value in ["///a", "////a.com", "/\\\\a", "///&"] {
            assert!(can_parse(value, Some(&base)), "{value}");
        }
        assert!(!can_parse("///", Some(&base)));
        assert!(!can_parse("///a", None));
    }
}
