//! Port of packages/ai/src/utils/sanitize-unicode.ts at upstream 0b251093e.
//!
//! Deviation: a Rust `String` is valid UTF-8 and holds no unpaired surrogates, so there is nothing to remove; text
//! that reaches Rust from JSON or bytes had them replaced with U+FFFD on the way in.

/// Removes unpaired Unicode surrogate characters from a string.
///
/// Unpaired surrogates (high surrogates 0xD800-0xDBFF without matching low surrogates 0xDC00-0xDFFF,
/// or vice versa) cause JSON serialization errors in many API providers.
///
/// Valid emoji and other characters outside the Basic Multilingual Plane use properly paired
/// surrogates and will NOT be affected by this function.
pub fn sanitize_surrogates(text: &str) -> String {
    text.to_owned()
}

#[cfg(test)]
mod tests {
    #[test]
    fn keeps_valid_text() {
        assert_eq!(
            super::sanitize_surrogates("Hello 🙈 World"),
            "Hello 🙈 World"
        );
    }
}
