//! Port of packages/schema/src/formats/typebox/hostname.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use super::idna as Idna;

/// Returns true if the value is a valid hostname (RFC 1123, RFC 5891, RFC 5892).
pub fn is_hostname(value: &str) -> bool {
    Idna::is_hostname(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `hostname.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("www.example.com", true, "a valid host name"),
        ("hostname", true, "single label"),
        ("h0stn4me", true, "single label with digits"),
        ("1host", true, "single label starting with digit"),
        ("hostnam3", true, "single label ending with digit"),
        ("", false, "empty string"),
        (".", false, "single dot"),
        (".example", false, "leading dot"),
        ("example.", false, "trailing dot"),
        ("example\u{ff0e}com", false, "IDN label separator"),
        ("host-name", true, "single label with hyphen"),
        ("-hostname", false, "starts with hyphen"),
        ("hostname-", false, "ends with hyphen"),
        ("host_name", false, "contains underscore"),
        (
            "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijk.abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijk.abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijk.abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijk.com",
            false,
            "exceeds maximum overall length (256)",
        ),
        (
            "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijk.com",
            true,
            "maximum label length (63)",
        ),
        (
            "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkl.com",
            false,
            "exceeds maximum label length (63)",
        ),
        ("example.com\n", false, "trailing newline is invalid"),
        (" example.com", false, "leading space is invalid"),
        ("ex ample.com", false, "space inside a label is invalid"),
        (
            "\u{212a}elvin.example.com",
            false,
            "invalid non-ASCII KELVIN SIGN (U+212A)",
        ),
        ("a--b.com", true, "consecutive hyphens inside a label"),
        ("xn--X", false, "invalid Punycode"),
        (
            "xn--9n2bp8q.xn--9t4b11yi5a",
            true,
            "a valid host name (example.test in Hangul)",
        ),
        (
            "xn--07jt112bpxg.xn--9t4b11yi5a",
            false,
            "contains illegal char U+302E Hangul single dot tone mark",
        ),
        (
            "xn--hello-txk",
            false,
            "Begins with a Spacing Combining Mark",
        ),
        ("xn--hello-zed", false, "Begins with a Nonspacing Mark"),
        ("xn--hello-6bf", false, "Begins with an Enclosing Mark"),
        (
            "xn--zca29lwxobi7a",
            true,
            "Exceptions that are PVALID, left-to-right chars",
        ),
        (
            "xn--qmbc",
            true,
            "Exceptions that are PVALID, right-to-left chars",
        ),
        (
            "xn--chb89f",
            false,
            "Exceptions that are DISALLOWED, right-to-left chars",
        ),
        (
            "xn--07jceefgh4c",
            false,
            "Exceptions that are DISALLOWED, left-to-right chars",
        ),
        ("xn--al-0ea", false, "MIDDLE DOT with no preceding 'l'"),
        ("xn--l-fda", false, "MIDDLE DOT with nothing preceding"),
        ("xn--la-0ea", false, "MIDDLE DOT with no following 'l'"),
        ("xn--l-gda", false, "MIDDLE DOT with nothing following"),
        ("xn--ll-0ea", true, "MIDDLE DOT with surrounding 'l's"),
        ("xn--S-jib3p", false, "Greek KERAIA not followed by Greek"),
        ("xn--wva3j", false, "Greek KERAIA not followed by anything"),
        ("xn--wva3je", true, "Greek KERAIA followed by Greek"),
        ("xn--A-2hc5h", false, "Hebrew GERESH not preceded by Hebrew"),
        ("xn--5db1e", false, "Hebrew GERESH not preceded by anything"),
        ("xn--4dbc5h", true, "Hebrew GERESH preceded by Hebrew"),
        (
            "xn--A-2hc8h",
            false,
            "Hebrew GERSHAYIM not preceded by Hebrew",
        ),
        (
            "xn--5db3e",
            false,
            "Hebrew GERSHAYIM not preceded by anything",
        ),
        ("xn--4dbc8h", true, "Hebrew GERSHAYIM preceded by Hebrew"),
        (
            "xn--defabc-k64e",
            false,
            "KATAKANA MIDDLE DOT with no Hiragana, Katakana, or Han",
        ),
        (
            "xn--vek",
            false,
            "KATAKANA MIDDLE DOT with no other characters",
        ),
        ("xn--k8j5u", true, "KATAKANA MIDDLE DOT with Hiragana"),
        ("xn--bck0j", true, "KATAKANA MIDDLE DOT with Katakana"),
        ("xn--vek778f", true, "KATAKANA MIDDLE DOT with Han"),
        (
            "xn--ngb6iyr",
            false,
            "Arabic-Indic digits mixed with Extended Arabic-Indic digits",
        ),
        (
            "xn--ngba1o",
            true,
            "Arabic-Indic digits not mixed with Extended Arabic-Indic digits",
        ),
        (
            "xn--0-gyc",
            true,
            "Extended Arabic-Indic digits not mixed with Arabic-Indic digits",
        ),
        (
            "xn--11b2er09f",
            false,
            "ZERO WIDTH JOINER not preceded by Virama",
        ),
        (
            "xn--02b508i",
            false,
            "ZERO WIDTH JOINER not preceded by anything",
        ),
        (
            "xn--11b2ezcw70k",
            true,
            "ZERO WIDTH JOINER preceded by Virama",
        ),
        (
            "xn--11b2ezcs70k",
            true,
            "ZERO WIDTH NON-JOINER preceded by Virama",
        ),
        (
            "xn--ngba5hb2804a",
            true,
            "ZERO WIDTH NON-JOINER not preceded by Virama but matches regexp",
        ),
        (
            "XN--aa---o47jg78q",
            false,
            "contains \"--\" in the 3rd and 4th position",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_hostname(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
