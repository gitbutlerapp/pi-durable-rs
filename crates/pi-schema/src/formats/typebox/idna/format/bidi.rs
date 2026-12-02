//! Port of packages/schema/src/formats/typebox/idna/format/bidi.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use std::sync::LazyLock;

use super::super::pattern::pattern as Pattern;
use super::puny as FormatPuny;

// ------------------------------------------------------------------
// LOCAL REGEX: Allowed Bidi classes per direction (RFC 5893)
// ------------------------------------------------------------------
static RE_RTL_ALLOWED: LazyLock<regress::Regex> = LazyLock::new(|| {
    regress::Regex::new(r"^(?:R|AL|AN|EN|ES|CS|ET|ON|BN|NSM)$").expect("valid pattern")
});
static RE_LTR_ALLOWED: LazyLock<regress::Regex> =
    LazyLock::new(|| regress::Regex::new(r"^(?:L|EN|ES|CS|ET|ON|BN|NSM)$").expect("valid pattern"));
static RE_RTL_CLASSES: LazyLock<regress::Regex> =
    LazyLock::new(|| regress::Regex::new(r"^(?:R|AL|AN)$").expect("valid pattern"));

// ------------------------------------------------------------------
// HasBidiChars
//
// Decodes a punycode label to its Unicode form (if it is one) and
// checks whether the result is an RTL label per RFC 5893 §1.4.
// ------------------------------------------------------------------
pub fn has_bidi_chars(value: &str) -> bool {
    if FormatPuny::is_ace_prefixed(value) {
        return match FormatPuny::decode(&value[4..].to_lowercase()) {
            Ok(decoded) => has_right_to_left_characters(&decoded),
            Err(_) => false,
        };
    }
    has_right_to_left_characters(value)
}
// ------------------------------------------------------------------
// GetBidiClass
// ------------------------------------------------------------------
fn get_bidi_class(char: char) -> &'static str {
    if Pattern::RE_EUROPEAN_NUMBER.test_char(char) {
        "EN"
    } else if Pattern::RE_ARABIC_INDIC_DIGIT.test_char(char) {
        "AN"
    // } else if Pattern::RE_EUROPEAN_SEPARATOR.test_char(char) { "ES" // (no-spec-coverage)
    // } else if Pattern::RE_COMMON_SEPARATOR.test_char(char) { "CS" // (no-spec-coverage)
    } else if Pattern::RE_MARK_NONSPACING.test_char(char) {
        "NSM"
    } else if Pattern::RE_SCRIPT_HEBREW.test_char(char) {
        "R"
    } else if Pattern::RE_SCRIPT_ARABIC_LETTER.test_char(char) {
        "AL"
    } else if Pattern::RE_LETTER.test_char(char) {
        "L"
    } else {
        "ON"
    }
}
// ------------------------------------------------------------------
// HasRightToLeftCharacters
//
// Per RFC 5893 §1.4: "An RTL label is a label that contains at least
// one character of type R, AL, or AN." Used to determine whether a
// domain name is a "Bidi domain name" (RFC 5893 §1.4), in which case
// the Bidi Rule applies to every label in the domain.
// ------------------------------------------------------------------
pub fn has_right_to_left_characters(value: &str) -> bool {
    value
        .chars()
        .any(|ch| RE_RTL_CLASSES.find(get_bidi_class(ch)).is_some())
}
// ------------------------------------------------------------------
// SatisfiesBidiRule
// ------------------------------------------------------------------
pub fn satisfies_bidi_rule(value: &str) -> bool {
    let mut is_rtl = false;
    let mut allowed: &regress::Regex = &RE_LTR_ALLOWED;
    let mut saw_en = false;
    let mut saw_an = false;
    let mut is_first = true;
    // let lastClass: string | null = null // (no-spec-coverage)
    for ch in value.chars() {
        let bidi_class = get_bidi_class(ch);
        if is_first {
            // 1. The first character must be a character with Bidi property L, R, or AL.
            if bidi_class != "L" && bidi_class != "R" && bidi_class != "AL" {
                return false;
            }
            is_rtl = bidi_class == "R" || bidi_class == "AL";
            allowed = if is_rtl {
                &RE_RTL_ALLOWED
            } else {
                &RE_LTR_ALLOWED
            };
            is_first = false;
        }
        // 2 / 5. Only characters in the allowed set for this direction may appear.
        if allowed.find(bidi_class).is_none() {
            return false;
        }
        if bidi_class == "EN" {
            saw_en = true;
        } else if bidi_class == "AN" {
            saw_an = true;
        }
        // if (bidiClass !== 'NSM') lastClass = bidiClass // (no-spec-coverage)
    }
    if is_rtl && saw_en && saw_an {
        return false; // spec coverage path
    }
    // (no-spec-coverage)
    // if (isRtl) {
    //   // 3. The end of the label must be R, AL, EN, or AN (ignoring trailing NSM).
    //   // if (lastClass !== 'R' && lastClass !== 'AL' && lastClass !== 'EN' && lastClass !== 'AN') return false
    //   // 4. If an EN is present, no AN may be present, and vice versa.
    //   if (sawEN && sawAN) return false
    // } else {
    //   // 6. The end of the label must be L or EN (ignoring trailing NSM).
    //   // if (lastClass !== 'L' && lastClass !== 'EN') return false
    // }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classes() {
        assert_eq!(get_bidi_class('1'), "EN");
        assert_eq!(get_bidi_class('\u{0661}'), "AN");
        assert_eq!(get_bidi_class('\u{05d0}'), "R");
        assert_eq!(get_bidi_class('\u{0628}'), "AL");
        assert_eq!(get_bidi_class('a'), "L");
        assert_eq!(get_bidi_class('-'), "ON");
    }

    #[test]
    fn right_to_left_labels() {
        assert!(has_right_to_left_characters("\u{05d0}\u{05d1}"));
        assert!(!has_right_to_left_characters("abc"));
        // "xn--4dbrk0ce" is the punycode of a Hebrew label.
        assert!(has_bidi_chars("xn--4dbrk0ce"));
        assert!(!has_bidi_chars("xn--A"));
    }

    #[test]
    fn bidi_rule() {
        assert!(satisfies_bidi_rule("abc"));
        assert!(satisfies_bidi_rule("\u{05d0}\u{05d1}"));
        assert!(!satisfies_bidi_rule("1abc"));
        assert!(!satisfies_bidi_rule("a\u{05d0}"));
        assert!(!satisfies_bidi_rule("\u{0628}1\u{0661}"));
    }
}
