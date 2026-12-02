//! Port of packages/durable/test/setup-document-retention.ts at upstream 0b251093e.
//!
//! Vitest loads the upstream file for every test file: `PI_DURABLE_DOCUMENT_RETENTION_MS` sets the document retention
//! of every Session that keeps the default, so the suite can run with each unattached document evicted right after use
//! (`npm run test:evicting`). Rust has no per-file setup hook, so `session_support::open_test_session()` calls
//! [`setup`], which applies the variable once per test binary.

use std::sync::Once;

use pi_durable::session::session::set_default_document_retention;

static SETUP: Once = Once::new();

/// Apply `PI_DURABLE_DOCUMENT_RETENTION_MS`, once.
pub fn setup() {
    SETUP.call_once(|| {
        let Ok(forced) = std::env::var("PI_DURABLE_DOCUMENT_RETENTION_MS") else {
            return;
        };
        set_default_document_retention(number(&forced));
    });
}

/// JavaScript's `Number(string)`: blank text is 0, `0x`, `0o` and `0b` prefixes are integers in that radix, and text
/// that is no numeric literal is NaN. The same conversion as `js_to_number` in crates/pi-schema/src/coerce.rs, which
/// that crate does not export.
fn number(text: &str) -> f64 {
    let text = pi_js::trim(text);
    if text.is_empty() {
        return 0.0;
    }
    for (prefix, radix) in [
        ("0x", 16),
        ("0X", 16),
        ("0o", 8),
        ("0O", 8),
        ("0b", 2),
        ("0B", 2),
    ] {
        if let Some(digits) = text.strip_prefix(prefix) {
            if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
                return f64::NAN;
            }
            return digits.chars().fold(0.0, |n, c| {
                n * f64::from(radix) + f64::from(c.to_digit(radix).unwrap_or(0))
            });
        }
    }
    let (sign, unsigned) = match text.as_bytes()[0] {
        b'+' => (1.0, &text[1..]),
        b'-' => (-1.0, &text[1..]),
        _ => (1.0, text),
    };
    if unsigned == "Infinity" {
        return sign * f64::INFINITY;
    }
    if !is_decimal_literal(unsigned) {
        return f64::NAN;
    }
    unsigned.parse::<f64>().map_or(f64::NAN, |n| sign * n)
}

/// StrUnsignedDecimalLiteral: digits with an optional fraction, or a fraction alone, then an optional exponent.
fn is_decimal_literal(text: &str) -> bool {
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(i) => (&text[..i], Some(&text[i + 1..])),
        None => (text, None),
    };
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    let (int, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if !digits(int) || !digits(fraction) || (int.is_empty() && fraction.is_empty()) {
        return false;
    }
    match exponent {
        None => true,
        Some(exponent) => {
            let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            !exponent.is_empty() && digits(exponent)
        }
    }
}
