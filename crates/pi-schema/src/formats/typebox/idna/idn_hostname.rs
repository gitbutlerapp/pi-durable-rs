//! Port of packages/schema/src/formats/typebox/idna/idn-hostname.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: NFC normalization is `icu_normalizer`. The three character replacements of `NormalizeHostname` map
//! characters directly instead of running global regular expressions; they replace the same sets. Lengths are UTF-16
//! code units, as upstream's `.length`.

use pi_js::utf16_len;

use super::format::bidi as FormatBidi;
use super::label::puny as LabelPuny;
use super::label::unicode as LabelUnicode;

// ------------------------------------------------------------------
// IsLabel
// ------------------------------------------------------------------
fn is_valid_label_length(value: &str) -> bool {
    let length = utf16_len(value);
    length > 0 && length <= 63
}
fn is_label(value: &str) -> bool {
    is_valid_label_length(value)
        && (LabelPuny::is_puny_label(value) || LabelUnicode::is_unicode_label(value))
}
// ------------------------------------------------------------------
// NormalizeHostname
//
// Normalizes a hostname for label validation. Maps fullwidth
// codepoints to their ASCII equivalent (e.g. 'ａ' U+FF41 maps to
// 'a'), then normalizes for NFC such that equivalent codepoint
// sequences can be uniformly compared. It also removes codepoints
// that IDNA mapping ignores, and converts full stop variants to
// ASCII '.' so the hostname can be split into labels.
// ------------------------------------------------------------------
fn normalize_hostname(value: &str) -> String {
    // RE_FULLWIDTH_MAPPING: /[\uff01-\uff5e]/g
    let fullwidth: String = value
        .chars()
        .map(|char| match char {
            '\u{ff01}'..='\u{ff5e}' => char::from_u32(u32::from(char) - 0xfee0).unwrap_or(char),
            _ => char,
        })
        .collect();
    icu_normalizer::ComposingNormalizerBorrowed::new_nfc()
        .normalize(&fullwidth)
        .chars()
        // RE_IGNORED_MAPPING: /[\u00ad\u034f\u180b-\u180d\u200b\ufe00-\ufe0f\u{e0100}-\u{e01ef}]/gu
        .filter(|char| {
            !matches!(
                char,
                '\u{00ad}'
                    | '\u{034f}'
                    | '\u{180b}'..='\u{180d}'
                    | '\u{200b}'
                    | '\u{fe00}'..='\u{fe0f}'
                    | '\u{e0100}'..='\u{e01ef}'
            )
        })
        // RE_FULL_STOP_MAPPING: /[\u002E\u3002\uFF0E\uFF61]/g
        .map(|char| match char {
            '\u{3002}' | '\u{ff0e}' | '\u{ff61}' => '.',
            _ => char,
        })
        .collect()
}
// ------------------------------------------------------------------
// IsIdnHostname
// ------------------------------------------------------------------
pub fn is_idn_hostname(value: &str) -> bool {
    if value.is_empty() || value.contains(' ') {
        return false;
    }
    let normalized = normalize_hostname(value);
    if utf16_len(&normalized) > 253 {
        return false;
    }
    let labels: Vec<&str> = normalized.split('.').collect();
    let has_bidi_chars = labels.iter().any(|label| FormatBidi::has_bidi_chars(label));
    labels
        .iter()
        .all(|label| is_label(label) && (!has_bidi_chars || FormatBidi::satisfies_bidi_rule(label)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_fullwidth_ignored_and_full_stops() {
        assert_eq!(normalize_hostname("ａｂ\u{3002}c\u{00ad}d"), "ab.cd");
        assert_eq!(normalize_hostname("e\u{0301}"), "é");
    }

    #[test]
    fn idn_hostnames() {
        assert!(is_idn_hostname("실례.테스트"));
        assert!(is_idn_hostname("example.com"));
        assert!(!is_idn_hostname(""));
        assert!(!is_idn_hostname("a b"));
        assert!(!is_idn_hostname("〮실례.테스트"));
    }
}
