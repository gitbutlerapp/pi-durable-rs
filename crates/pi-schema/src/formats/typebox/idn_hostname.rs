//! Port of packages/schema/src/formats/typebox/idn_hostname.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use super::idna as Idna;

/// Returns true if the value is a valid internationalized (IDN) hostname (RFC 3490, RFC 5891, RFC 5892, RFC 5893).
pub fn is_idn_hostname(value: &str) -> bool {
    Idna::is_idn_hostname(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `idn-hostname.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        (
            "\u{c2e4}\u{b840}.\u{d14c}\u{c2a4}\u{d2b8}",
            true,
            "a valid host name (example.test in Hangul)",
        ),
        (
            "\u{302e}\u{c2e4}\u{b840}.\u{d14c}\u{c2a4}\u{d2b8}",
            false,
            "illegal first char U+302E Hangul single dot tone mark",
        ),
        (
            "\u{c2e4}\u{302e}\u{b840}.\u{d14c}\u{c2a4}\u{d2b8}",
            false,
            "contains illegal char U+302E Hangul single dot tone mark",
        ),
        (
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            true,
            "a single label of 63 characters is valid",
        ),
        (
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            false,
            "a single label of 64 characters is too long",
        ),
        ("-> $1.00 <--", false, "invalid label, correct Punycode"),
        (
            "xn--ihqwcrb4cv8a8dqg056pqjye",
            true,
            "valid Chinese Punycode",
        ),
        ("xn--X", false, "invalid Punycode"),
        (
            "XN--aa---o47jg78q",
            false,
            "U-label contains \"--\" in the 3rd and 4th position",
        ),
        ("-hello", false, "U-label starts with a dash"),
        ("hello-", false, "U-label ends with a dash"),
        ("-hello-", false, "U-label starts and ends with a dash"),
        (
            "\u{903}hello",
            false,
            "Begins with a Spacing Combining Mark",
        ),
        ("\u{300}hello", false, "Begins with a Nonspacing Mark"),
        ("\u{488}hello", false, "Begins with an Enclosing Mark"),
        (
            "\u{df}\u{3c2}\u{f0b}\u{3007}",
            true,
            "Exceptions that are PVALID, left-to-right chars",
        ),
        (
            "\u{6fd}\u{6fe}",
            true,
            "Exceptions that are PVALID, right-to-left chars",
        ),
        (
            "\u{640}\u{7fa}",
            false,
            "Exceptions that are DISALLOWED, right-to-left chars",
        ),
        (
            "\u{3031}\u{3032}\u{3033}\u{3034}\u{3035}\u{302e}\u{302f}\u{303b}",
            false,
            "Exceptions that are DISALLOWED, left-to-right chars",
        ),
        ("a\u{b7}l", false, "MIDDLE DOT with no preceding 'l'"),
        ("\u{b7}l", false, "MIDDLE DOT with nothing preceding"),
        ("l\u{b7}a", false, "MIDDLE DOT with no following 'l'"),
        ("l\u{b7}", false, "MIDDLE DOT with nothing following"),
        ("l\u{b7}l", true, "MIDDLE DOT with surrounding 'l's"),
        (
            "\u{3b1}\u{375}S",
            false,
            "Greek KERAIA not followed by Greek",
        ),
        (
            "\u{3b1}\u{375}",
            false,
            "Greek KERAIA not followed by anything",
        ),
        (
            "\u{3b1}\u{375}\u{3b2}",
            true,
            "Greek KERAIA followed by Greek",
        ),
        (
            "A\u{5f3}\u{5d1}",
            false,
            "Hebrew GERESH not preceded by Hebrew",
        ),
        (
            "\u{5f3}\u{5d1}",
            false,
            "Hebrew GERESH not preceded by anything",
        ),
        (
            "\u{5d0}\u{5f3}\u{5d1}",
            true,
            "Hebrew GERESH preceded by Hebrew",
        ),
        (
            "A\u{5f4}\u{5d1}",
            false,
            "Hebrew GERSHAYIM not preceded by Hebrew",
        ),
        (
            "\u{5f4}\u{5d1}",
            false,
            "Hebrew GERSHAYIM not preceded by anything",
        ),
        (
            "\u{5d0}\u{5f4}\u{5d1}",
            true,
            "Hebrew GERSHAYIM preceded by Hebrew",
        ),
        (
            "def\u{30fb}abc",
            false,
            "KATAKANA MIDDLE DOT with no Hiragana, Katakana, or Han",
        ),
        (
            "\u{30fb}",
            false,
            "KATAKANA MIDDLE DOT with no other characters",
        ),
        (
            "\u{30fb}\u{3041}",
            true,
            "KATAKANA MIDDLE DOT with Hiragana",
        ),
        (
            "\u{30fb}\u{30a1}",
            true,
            "KATAKANA MIDDLE DOT with Katakana",
        ),
        ("\u{30fb}\u{4e08}", true, "KATAKANA MIDDLE DOT with Han"),
        (
            "\u{628}\u{660}\u{6f0}",
            false,
            "Arabic-Indic digits mixed with Extended Arabic-Indic digits",
        ),
        (
            "\u{628}\u{660}\u{628}",
            true,
            "Arabic-Indic digits not mixed with Extended Arabic-Indic digits",
        ),
        (
            "\u{6f0}0",
            true,
            "Extended Arabic-Indic digits not mixed with Arabic-Indic digits",
        ),
        (
            "\u{915}\u{200d}\u{937}",
            false,
            "ZERO WIDTH JOINER not preceded by Virama",
        ),
        (
            "\u{200d}\u{937}",
            false,
            "ZERO WIDTH JOINER not preceded by anything",
        ),
        (
            "\u{915}\u{94d}\u{200d}\u{937}",
            true,
            "ZERO WIDTH JOINER preceded by Virama",
        ),
        (
            "\u{915}\u{94d}\u{200c}\u{937}",
            true,
            "ZERO WIDTH NON-JOINER preceded by Virama",
        ),
        (
            "\u{628}\u{64a}\u{200c}\u{628}\u{64a}",
            true,
            "ZERO WIDTH NON-JOINER not preceded by Virama but matches regexp",
        ),
        ("hostname", true, "single label"),
        ("host-name", true, "single label with hyphen"),
        ("h0stn4me", true, "single label with digits"),
        ("1host", true, "single label starting with digit"),
        ("hostnam3", true, "single label ending with digit"),
        ("", false, "empty string"),
        ("example.com\n", false, "trailing newline is invalid"),
        (" example.com", false, "leading space is invalid"),
        ("ex ample.com", false, "space inside a label is invalid"),
        (
            "\u{ff11}\u{ff12}\u{ff13}",
            true,
            "fullwidth digits are mapped to ASCII digits",
        ),
        (
            "a\u{200b}b",
            true,
            "a zero width space is ignored by the mapping",
        ),
        (
            "xn--NXASMQ6B",
            true,
            "an A-label with an uppercase Punycode body is valid",
        ),
        (
            "\u{628}\u{660}.\u{628}\u{6f0}",
            true,
            "the two Arabic-Indic digit blocks may appear in different labels",
        ),
        (
            "\u{660}\u{661}",
            false,
            "a label of only Arabic-Indic digits is invalid",
        ),
        (
            "cafe\u{301}.com",
            true,
            "a non-NFC U-label is valid after UTS 46 normalisation",
        ),
        (
            "\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}\u{ff41}",
            true,
            "a label of 63 fullwidth characters is valid after mapping",
        ),
        (
            "\u{ff58}\u{ff4e}--nxasmq6b",
            true,
            "an ACE prefix produced by the mapping step is decoded as an A-label",
        ),
        (
            "\u{915}\u{94d}\u{200c}\u{937}x\u{200c}y",
            false,
            "zero width non-joiner must pass at every occurrence",
        ),
        (
            "0a.\u{5d0}",
            false,
            "Bidi domain name with a digit-first label is invalid",
        ),
        (
            "0\u{627}",
            false,
            "label starting with a digit before a right-to-left letter is invalid",
        ),
        (
            "a\u{5d0}",
            false,
            "left-to-right label containing a right-to-left letter is invalid",
        ),
        (
            "\u{5d0}0\u{660}",
            false,
            "right-to-left label mixing both digit types is invalid",
        ),
        (
            "xn--7a",
            false,
            "A-label that decodes to a disallowed code point is invalid",
        ),
        (
            "xn--0ca24w",
            false,
            "A-label that decodes to a Bidi rule violation is invalid",
        ),
        (
            "\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}\u{fc}",
            false,
            "a U-label whose A-label form is longer than 63 octets is invalid",
        ),
        ("a..b", false, "empty label between two dots is invalid"),
        (
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            false,
            "a name longer than 253 characters is invalid",
        ),
        (
            "xn--example-",
            false,
            "A-label that decodes to only ASCII is invalid",
        ),
        (
            "xn---9uc",
            false,
            "non-canonical Punycode that does not re-encode to itself is invalid",
        ),
        (".", false, "single dot"),
        ("\u{3002}", false, "single ideographic full stop"),
        ("\u{ff0e}", false, "single fullwidth full stop"),
        ("\u{ff61}", false, "single halfwidth ideographic full stop"),
        ("a.b", true, "dot as label separator"),
        (
            "a\u{3002}b",
            true,
            "ideographic full stop as label separator",
        ),
        ("a\u{ff0e}b", true, "fullwidth full stop as label separator"),
        (
            "a\u{ff61}b",
            true,
            "halfwidth ideographic full stop as label separator",
        ),
        (".example", false, "leading dot"),
        ("\u{3002}example", false, "leading ideographic full stop"),
        ("\u{ff0e}example", false, "leading fullwidth full stop"),
        (
            "\u{ff61}example",
            false,
            "leading halfwidth ideographic full stop",
        ),
        ("example.", false, "trailing dot"),
        ("example\u{3002}", false, "trailing ideographic full stop"),
        ("example\u{ff0e}", false, "trailing fullwidth full stop"),
        (
            "example\u{ff61}",
            false,
            "trailing halfwidth ideographic full stop",
        ),
        (
            "\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}.com",
            true,
            "label too long if separator ignored (full stop)",
        ),
        (
            "\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3002}com",
            true,
            "label too long if separator ignored (ideographic full stop)",
        ),
        (
            "\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{ff0e}com",
            true,
            "label too long if separator ignored (fullwidth full stop)",
        ),
        (
            "\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{3c1}\u{3ac}\u{3b4}\u{3b5}\u{3b9}\u{3b3}\u{3bc}\u{3b1}\u{3c0}\u{3b1}\u{ff61}com",
            true,
            "label too long if separator ignored (halfwidth ideographic full stop)",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_idn_hostname(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
