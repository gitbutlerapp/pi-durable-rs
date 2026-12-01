//! Port of packages/schema/src/formats/typebox/idna/label/puny.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use super::super::format::puny as FormatPuny;
use super::super::pattern::pattern as Pattern;
use super::unicode as LabelUnicode;

// ------------------------------------------------------------------
// IsPunyLabel
// ------------------------------------------------------------------
pub fn is_puny_label(value: &str) -> bool {
    if !FormatPuny::is_ace_prefixed(value) {
        return false;
    }
    let body = value[4..].to_lowercase();
    // A payload consisting of only a hyphen, or starting with the delimiter
    // (like "-9uc"), has 0 basic ASCII characters preceding it and is malformed.
    if body.rfind('-') == Some(0) {
        return false;
    }
    let Ok(decoded) = FormatPuny::decode(&body) else {
        return false;
    };
    // RFC 5890 §2.3.2.1 - a U-label must contain at least one non-ASCII
    // character.
    if !Pattern::RE_NON_ASCII.test(&decoded) {
        return false;
    }
    LabelUnicode::is_unicode_label(&decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn puny_labels() {
        assert!(is_puny_label("xn--mnchen-3ya"));
        assert!(is_puny_label("XN--MNCHEN-3YA"));
        assert!(!is_puny_label("mnchen-3ya"));
        assert!(!is_puny_label("xn---9uc"));
        assert!(!is_puny_label("xn--abc-"));
        assert!(!is_puny_label("xn--abc-9"));
    }
}
