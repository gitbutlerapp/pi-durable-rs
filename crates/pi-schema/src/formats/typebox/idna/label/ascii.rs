//! Port of packages/schema/src/formats/typebox/idna/label/ascii.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use super::super::pattern::pattern as Pattern;

// -------------------------------------------------------------------
// Validates an ASCII LDH label per RFC 5891 §4.2.3.1
// -------------------------------------------------------------------
pub fn is_ascii_label(value: &str) -> bool {
    Pattern::RE_RULE_HYPHEN_PLACEMENT.test(value)
        && Pattern::RE_RULE_NOT_RESERVED_ACE.test(value)
        && Pattern::RE_ASCII_LDH.test(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ldh_labels() {
        assert!(is_ascii_label("example"));
        assert!(is_ascii_label("ex-ample1"));
        assert!(!is_ascii_label("-example"));
        assert!(!is_ascii_label("example-"));
        assert!(!is_ascii_label("ex--ample"));
        assert!(!is_ascii_label("ex_ample"));
        assert!(!is_ascii_label("exämple"));
    }
}
