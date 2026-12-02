//! Port of packages/schema/src/formats/typebox/idna/hostname.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Lengths are UTF-16 code units, as upstream's `.length`.

use pi_js::utf16_len;

use super::label::ascii as LabelAscii;
use super::label::puny as LabelPuny;

fn is_valid_label_length(value: &str) -> bool {
    let length = utf16_len(value);
    length > 0 && length <= 63
}
fn is_label(value: &str) -> bool {
    is_valid_label_length(value)
        && (LabelPuny::is_puny_label(value) || LabelAscii::is_ascii_label(value))
}
pub fn is_hostname(value: &str) -> bool {
    let length = utf16_len(value);
    if length == 0 || length > 253 {
        return false;
    }
    if value.ends_with('.') {
        return false;
    }
    value.split('.').all(is_label)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hostnames() {
        assert!(is_hostname("www.example.com"));
        assert!(is_hostname("xn--4gbwdl.xn--wgbh1c"));
        assert!(!is_hostname("www.example.com."));
        assert!(!is_hostname(""));
        assert!(!is_hostname("a..b"));
        assert!(!is_hostname(&"a".repeat(64)));
        assert!(!is_hostname(&["a".repeat(63).as_str(); 5].join(".")));
    }
}
