//! Port of packages/schema/src/formats/typebox/idna/pattern/pattern.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: every pattern is a `Pattern`, the ECMAScript source and flags compiled with `regress` on first use.
//! The composite patterns join the sources of their parts as upstream does. Rust strings hold no lone surrogates, so
//! `RE_HIGH_SURROGATE` never matches.

use std::sync::LazyLock;

/// An ECMAScript regular expression: its source and the compiled `regress` regex.
pub struct Pattern {
    source: String,
    re: regress::Regex,
}

impl Pattern {
    fn new(source: impl Into<String>, flags: &str) -> Self {
        let source = source.into();
        let re = regress::Regex::with_flags(&source, flags).expect("valid pattern");
        Self { source, re }
    }

    /// Whether the pattern matches somewhere in `value`, as `RegExp.prototype.test` without the `g` flag.
    pub fn test(&self, value: &str) -> bool {
        self.re.find(value).is_some()
    }

    /// Whether the pattern matches somewhere in the one character `ch`.
    pub fn test_char(&self, ch: char) -> bool {
        self.test(ch.encode_utf8(&mut [0; 4]))
    }

    /// The pattern's source, as `RegExp.prototype.source`.
    pub fn source(&self) -> &str {
        &self.source
    }

    /// The compiled regex.
    pub fn regex(&self) -> &regress::Regex {
        &self.re
    }
}

macro_rules! pattern {
    ($name:ident, $source:expr, $flags:expr) => {
        pub static $name: LazyLock<Pattern> = LazyLock::new(|| Pattern::new($source, $flags));
    };
}

// -------------------------------------------------------------------
// Validation Rules
// -------------------------------------------------------------------
pattern!(RE_RULE_HYPHEN_PLACEMENT, r"^(?!-).*(?<!-)$", "");
pattern!(RE_RULE_NOT_RESERVED_ACE, r"^(?!..--)", "");
pattern!(RE_ASCII_LDH, r"^[a-zA-Z0-9-]*$", "");

// -------------------------------------------------------------------
// ASCII & Encoding
// -------------------------------------------------------------------
pattern!(RE_ASCII, r"^\p{ASCII}*$", "u");
pattern!(RE_NON_ASCII, r"[^\p{ASCII}]", "u");

// -------------------------------------------------------------------
// Structural & Unicode Controls
// -------------------------------------------------------------------
pattern!(RE_HIGH_SURROGATE, r"[\u{d800}-\u{dbff}]", "u");
pattern!(RE_REGIONAL_INDICATOR, r"[\u{1f1e6}-\u{1f1ff}]", "u");
pattern!(RE_VARIATION_SELECTOR, r"[\u{fe00}-\u{fe0f}]", "u");
pattern!(RE_ZERO_WIDTH_JOINER, r"\u{200d}", "u");

// -------------------------------------------------------------------
// Numbers & Digits
// -------------------------------------------------------------------
pattern!(RE_ASCII_DIGIT, r"[0-9]", "");
pattern!(RE_ARABIC_INDIC_DIGIT, r"[\u{0660}-\u{0669}]", "u");
pattern!(RE_EXT_ARABIC_INDIC_DIGIT, r"[\u{06f0}-\u{06f9}]", "u");

// -------------------------------------------------------------------
// Separators
// -------------------------------------------------------------------
pattern!(
    RE_COMMON_SEPARATOR,
    r"[\u{002e}\u{002c}\u{003a}\u{002f}]",
    "u"
);
pattern!(RE_EUROPEAN_SEPARATOR, r"[\u{002d}\u{002b}]", "u");

// -------------------------------------------------------------------
// General Categories
// -------------------------------------------------------------------
pattern!(RE_MARK_NONSPACING, r"\p{Mn}", "u");
pattern!(RE_MARK_SPACING_COMBINING, r"\p{Mc}", "u");
pattern!(RE_MARK_ENCLOSING, r"\p{Me}", "u");
pattern!(RE_COMBINING_MARK, r"[\p{Mn}\p{Mc}\p{Me}]", "u");
pattern!(RE_LETTER, r"\p{L}", "u");
pattern!(RE_NUMBER_DECIMAL, r"\p{Nd}", "u");

// -------------------------------------------------------------------
// Scripts
// -------------------------------------------------------------------
pattern!(RE_SCRIPT_GREEK, r"\p{Script=Greek}", "u");
pattern!(RE_SCRIPT_HEBREW, r"\p{Script=Hebrew}", "u");
pattern!(
    RE_SCRIPT_JAPANESE,
    r"[\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Han}]",
    "u"
);
pattern!(
    RE_SCRIPT_ARABIC_LETTER,
    r"[\p{Script=Arabic}\p{Script=Syriac}\p{Script=Thaana}\p{Script=Mandaic}]",
    "u"
);

// -------------------------------------------------------------------
// RFC Specifications & Context Exceptions
// -------------------------------------------------------------------
pattern!(
    RE_VIRAMA,
    r"[\u{094d}\u{09cd}\u{0a4d}\u{0acd}\u{0b4d}\u{0bcd}\u{0c4d}\u{0ccd}\u{0d3b}\u{0d3c}\u{0d4d}\u{0dca}\u{1b44}\u{1baa}\u{1bab}\u{a9c0}\u{11046}\u{1107f}\u{110b9}\u{11133}\u{11134}\u{111c0}\u{11235}\u{1134d}\u{11442}\u{114c2}\u{115bf}\u{1163f}\u{116b6}\u{11c3f}\u{11d44}\u{11d45}]",
    "u"
);
pattern!(
    RE_RFC5892_DISALLOWED,
    r"[\u{0640}\u{07fa}\u{302e}\u{302f}\u{3031}\u{3032}\u{3033}\u{3034}\u{3035}\u{303b}]",
    "u"
);
pattern!(
    RE_CONTEXTO_EXCEPTIONS,
    r"[\u{00b7}\u{0375}\u{05f3}\u{05f4}\u{200c}\u{200d}\u{30fb}]",
    "u"
);
pattern!(
    RE_PVALID_EXCEPTIONS,
    r"[\u{00df}\u{03c2}\u{06fd}\u{06fe}\u{0f0b}\u{3007}]",
    "u"
);

// -------------------------------------------------------------------
// Composite Patterns
// -------------------------------------------------------------------
pattern!(
    RE_EUROPEAN_NUMBER,
    [&RE_ASCII_DIGIT, &RE_EXT_ARABIC_INDIC_DIGIT]
        .map(|regexp| regexp.source())
        .join("|"),
    "u"
);

pattern!(
    RE_PERMITTED_CATEGORY,
    [
        &RE_LETTER,
        &RE_EUROPEAN_SEPARATOR,
        &RE_COMMON_SEPARATOR,
        &RE_NUMBER_DECIMAL,
        &RE_MARK_NONSPACING,
        &RE_MARK_SPACING_COMBINING,
        &RE_CONTEXTO_EXCEPTIONS,
        &RE_PVALID_EXCEPTIONS,
    ]
    .map(|regexp| regexp.source())
    .join("|"),
    "u"
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_pattern_compiles() {
        for pattern in [
            &RE_RULE_HYPHEN_PLACEMENT,
            &RE_RULE_NOT_RESERVED_ACE,
            &RE_ASCII_LDH,
            &RE_ASCII,
            &RE_NON_ASCII,
            &RE_HIGH_SURROGATE,
            &RE_REGIONAL_INDICATOR,
            &RE_VARIATION_SELECTOR,
            &RE_ZERO_WIDTH_JOINER,
            &RE_ASCII_DIGIT,
            &RE_ARABIC_INDIC_DIGIT,
            &RE_EXT_ARABIC_INDIC_DIGIT,
            &RE_COMMON_SEPARATOR,
            &RE_EUROPEAN_SEPARATOR,
            &RE_MARK_NONSPACING,
            &RE_MARK_SPACING_COMBINING,
            &RE_MARK_ENCLOSING,
            &RE_COMBINING_MARK,
            &RE_LETTER,
            &RE_NUMBER_DECIMAL,
            &RE_SCRIPT_GREEK,
            &RE_SCRIPT_HEBREW,
            &RE_SCRIPT_JAPANESE,
            &RE_SCRIPT_ARABIC_LETTER,
            &RE_VIRAMA,
            &RE_RFC5892_DISALLOWED,
            &RE_CONTEXTO_EXCEPTIONS,
            &RE_PVALID_EXCEPTIONS,
            &RE_EUROPEAN_NUMBER,
            &RE_PERMITTED_CATEGORY,
        ] {
            assert!(!pattern.source().is_empty());
            pattern.test("a");
        }
    }

    #[test]
    fn composite_sources_join_their_parts() {
        assert_eq!(RE_EUROPEAN_NUMBER.source(), r"[0-9]|[\u{06f0}-\u{06f9}]");
        assert!(RE_EUROPEAN_NUMBER.test_char('\u{06f3}'));
        assert!(!RE_EUROPEAN_NUMBER.test_char('\u{0663}'));
        assert!(RE_PERMITTED_CATEGORY.test_char('ß'));
        assert!(RE_PERMITTED_CATEGORY.test_char('-'));
        assert!(!RE_PERMITTED_CATEGORY.test_char('$'));
    }

    #[test]
    fn scripts_and_categories() {
        assert!(RE_SCRIPT_GREEK.test_char('α'));
        assert!(RE_SCRIPT_HEBREW.test_char('א'));
        assert!(RE_SCRIPT_JAPANESE.test_char('ひ'));
        assert!(RE_SCRIPT_ARABIC_LETTER.test_char('ب'));
        assert!(RE_COMBINING_MARK.test_char('\u{0301}'));
        assert!(RE_NON_ASCII.test("aé"));
        assert!(!RE_NON_ASCII.test("ae"));
        assert!(RE_RULE_HYPHEN_PLACEMENT.test("a-b"));
        assert!(!RE_RULE_HYPHEN_PLACEMENT.test("-ab"));
        assert!(!RE_RULE_NOT_RESERVED_ACE.test("ab--c"));
    }
}
