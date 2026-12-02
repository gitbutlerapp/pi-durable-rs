//! Port of packages/schema/src/formats/typebox/idna/label/unicode.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use super::super::format::bidi as FormatBidi;
use super::super::format::puny as FormatPuny;
use super::super::pattern::pattern as Pattern;

// ------------------------------------------------------------------
// ExceedsMaxALabelLength
//
// RFC 5890 §2.3.2.1: an A-label (the ACE-encoded form of a label,
// "xn--" + punycode) must not exceed 63 octets. Only labels
// containing non-ASCII characters need checking - a pure-ASCII label
// has no "xn--" prefix and is used as-is, so its punycode-encoded
// length is irrelevant. The ASCII check is a cheap short-circuit that
// avoids running the punycode encoder on labels that don't need it.
// ------------------------------------------------------------------
fn exceeds_max_a_label_length(value: &str) -> bool {
    Pattern::RE_NON_ASCII.test(value) && FormatPuny::encode(value).len() + 4 > 63
}
// ------------------------------------------------------------------
// HasInvalidHyphens
//
// RFC 5891 §4.2.3.2: label must not start or end with a hyphen, and
// must not have hyphens in the 3rd and 4th codepoint positions (the
// ACE prefix reservation, e.g. "xn--"). Operates on `chars` (the
// per-codepoint array) rather than raw string indices so
// supplementary-plane characters earlier in the label don't throw
// off the codepoint-position count.
// ------------------------------------------------------------------
fn has_invalid_hyphens(chars: &[char]) -> bool {
    if chars.first() == Some(&'-') || chars.last() == Some(&'-') {
        return true;
    }
    chars
        .get(2..)
        .is_some_and(|rest| rest.starts_with(&['-', '-']))
}
// ------------------------------------------------------------------
// IsUnicodeLabel
// ------------------------------------------------------------------
pub fn is_unicode_label(value: &str) -> bool {
    // RFC 5890 §2.3.2.1: Ensure Max Length
    if exceeds_max_a_label_length(value) {
        return false;
    }
    // RFC 5893 - Bidi Rule (applies whenever this label itself is RTL)
    if FormatBidi::has_right_to_left_characters(value) && !FormatBidi::satisfies_bidi_rule(value) {
        return false;
    }
    let chars: Vec<char> = value.chars().collect();
    let code_points: Vec<u32> = chars.iter().map(|&c| u32::from(c)).collect();
    let length = code_points.len();
    // RFC 5891 §4.2.3.2: Hyphen rules
    if has_invalid_hyphens(&chars) {
        return false;
    }
    // RFC 5891 §4.2.3.2 - Must not begin with a combining mark
    if chars
        .first()
        .is_some_and(|&c| Pattern::RE_COMBINING_MARK.test_char(c))
    {
        return false;
    }
    let mut has_japanese = false;
    // let hasArabicIndic = false // (no-spec-coverage)
    // let hasExtendedArabicIndic = false // (no-spec-coverage)
    for i in 0..length {
        let code_point = code_points[i];
        let char = chars[i];
        // 1. DISALLOWED exceptions
        if Pattern::RE_RFC5892_DISALLOWED.test_char(char) {
            return false;
        }
        // 1b. General category (PVALID) enforcement
        if !Pattern::RE_PERMITTED_CATEGORY.test_char(char) {
            return false;
        }
        // 2. Collect Flags
        if Pattern::RE_SCRIPT_JAPANESE.test_char(char) {
            has_japanese = true;
        }
        // if (Pattern.RE_ARABIC_INDIC_DIGIT.test(char)) hasArabicIndic = true  // (no-spec-coverage)
        // if (Pattern.RE_EXT_ARABIC_INDIC_DIGIT.test(char)) hasExtendedArabicIndic = true  // (no-spec-coverage)
        // 3. CONTEXTO / CONTEXTJ Neighbor Rules
        // Upstream reads `undefined` past either end, and a code point of 0 is falsy there too.
        let prev = i.checked_sub(1).map(|p| code_points[p]).filter(|&p| p != 0);
        let next = code_points.get(i + 1).copied().filter(|&n| n != 0);
        match code_point {
            // MIDDLE DOT (Catalan)
            0x00b7 => {
                if prev != Some(0x006c) || next != Some(0x006c) {
                    return false;
                }
            }
            // Greek KERAIA
            0x0375 => {
                if next.is_none() || !Pattern::RE_SCRIPT_GREEK.test_char(chars[i + 1]) {
                    return false;
                }
            }
            // Hebrew GERESH
            0x05f3 | 0x05f4 => {
                if prev.is_none() || !Pattern::RE_SCRIPT_HEBREW.test_char(chars[i - 1]) {
                    return false;
                }
            }
            // ZWNJ - RFC 5892 Appendix A.1
            0x200c => {
                // Note: Full validation requires a Unicode joining type table. We reject
                // only when preceded by ASCII (U+0000-U+007F), which can never satisfy
                // the Virama or cursive-joining rules.
                if prev
                    .is_none_or(|prev| prev < 0x0080 && !Pattern::RE_VIRAMA.test_char(chars[i - 1]))
                {
                    return false;
                }
            }
            // ZWJ: RFC 5892 Appendix A.2
            0x200d => {
                if prev.is_none() || !Pattern::RE_VIRAMA.test_char(chars[i - 1]) {
                    return false;
                }
            }
            // KATAKANA MIDDLE DOT: checked at end via has_japanese
            0x30fb => {}
            _ => {}
        }
    }
    // 4. Global Context Validations (Post-loop)
    // RFC 5892 Appendix A.7 - Katakana Middle Dot requirement
    if value.contains('\u{30fb}') && !has_japanese {
        return false;
    }
    // RFC 5892 Appendix A.8/A.9 - Mixing Arabic Digits
    // if (hasArabicIndic && hasExtendedArabicIndic) return false // (no-spec-coverage)
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unicode_labels() {
        assert!(is_unicode_label("münchen"));
        assert!(is_unicode_label("l\u{00b7}l"));
        assert!(!is_unicode_label("a\u{00b7}l"));
        assert!(!is_unicode_label("\u{0301}a"));
        assert!(!is_unicode_label("-ab"));
        assert!(!is_unicode_label("ab--c"));
        assert!(!is_unicode_label("a\u{0640}"));
        assert!(!is_unicode_label("a\u{30fb}b"));
        assert!(is_unicode_label("\u{30a2}\u{30fb}\u{30a2}"));
        assert!(!is_unicode_label(&"ü".repeat(60)));
    }
}
