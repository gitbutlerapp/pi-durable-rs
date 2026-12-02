//! Number to text conversions as JavaScript performs them.

/// `String(n)`, `n.toString()` and `` `${n}` ``: the shortest text that reads back as the same number, integers
/// without `.0`, exponents from `1e+21` and below `1e-6` (`1e-7`), `-0` as `0`, and `NaN`, `Infinity`, `-Infinity`.
pub fn number_to_string(n: f64) -> String {
    ryu_js::Buffer::new().format(n).to_owned()
}

/// `n.toFixed(digits)`: rounds the exact binary value (`(1.005).toFixed(2)` is `"1.00"`), keeps the sign of a
/// negative number that rounds to zero (`"-0.00"`) but not of `-0`, and falls back to `number_to_string` from
/// `1e21` up. JavaScript throws a `RangeError` for more than 100 digits; this clamps to 100.
pub fn number_to_fixed(n: f64, digits: u8) -> String {
    if n.is_finite() && n.abs() >= 1e21 {
        return number_to_string(n);
    }
    ryu_js::Buffer::new().format_to_fixed(n, digits).to_owned()
}

/// `Number(text)` for a string (StringToNumber): the text trimmed as `String.prototype.trim` does, blank text is 0,
/// `0x`, `0o` and `0b` prefixes (either case, no sign) read the digits in that radix, `Infinity` takes an optional
/// sign, and otherwise a signed decimal literal with an optional fraction and exponent. Anything else is NaN.
pub fn string_to_number(text: &str) -> f64 {
    let text = crate::trim(text);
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

#[cfg(test)]
mod tests {
    use super::*;

    // Expected outputs from Node 24: `Number(text)`.
    #[test]
    fn string_to_number_reads_blank_text_as_zero() {
        assert_eq!(string_to_number(""), 0.0);
        assert_eq!(string_to_number("   "), 0.0);
        assert_eq!(string_to_number("\t\n\u{feff}\u{3000}"), 0.0);
    }

    #[test]
    fn string_to_number_trims_javascript_whitespace() {
        assert_eq!(string_to_number(" 12 "), 12.0);
        assert_eq!(string_to_number("\n\t12\u{a0}\u{2028}"), 12.0);
        assert!(string_to_number("\u{85}12").is_nan());
        assert!(string_to_number("1 2").is_nan());
    }

    #[test]
    fn string_to_number_reads_signs() {
        assert_eq!(string_to_number("+5"), 5.0);
        assert_eq!(string_to_number("-5"), -5.0);
        let negative_zero = string_to_number("-0");
        assert!(negative_zero == 0.0 && negative_zero.is_sign_negative());
        assert!(string_to_number("--5").is_nan());
        assert!(string_to_number("+-5").is_nan());
        assert!(string_to_number("+").is_nan());
        assert!(string_to_number("-").is_nan());
    }

    #[test]
    fn string_to_number_reads_infinity() {
        assert_eq!(string_to_number("Infinity"), f64::INFINITY);
        assert_eq!(string_to_number("+Infinity"), f64::INFINITY);
        assert_eq!(string_to_number("-Infinity"), f64::NEG_INFINITY);
        assert_eq!(string_to_number("1e400"), f64::INFINITY);
        assert!(string_to_number("infinity").is_nan());
        assert!(string_to_number("inf").is_nan());
        assert!(string_to_number("NaN").is_nan());
    }

    #[test]
    fn string_to_number_reads_radix_prefixes() {
        assert_eq!(string_to_number("0x1A"), 26.0);
        assert_eq!(string_to_number("0X1a"), 26.0);
        assert_eq!(string_to_number("0o17"), 15.0);
        assert_eq!(string_to_number("0O17"), 15.0);
        assert_eq!(string_to_number("0b101"), 5.0);
        assert_eq!(string_to_number("0B101"), 5.0);
        assert_eq!(string_to_number(" 0x10 "), 16.0);
        assert!(string_to_number("0x").is_nan());
        assert!(string_to_number("0xG").is_nan());
        assert!(string_to_number("0o8").is_nan());
        assert!(string_to_number("0b2").is_nan());
        assert!(string_to_number("-0x10").is_nan());
        assert!(string_to_number("+0x10").is_nan());
        assert!(string_to_number("0x1.5").is_nan());
    }

    #[test]
    fn string_to_number_reads_decimals_and_exponents() {
        assert_eq!(string_to_number("1.5"), 1.5);
        assert_eq!(string_to_number(".5"), 0.5);
        assert_eq!(string_to_number("5."), 5.0);
        assert_eq!(string_to_number("007"), 7.0);
        assert_eq!(string_to_number("1e3"), 1000.0);
        assert_eq!(string_to_number("1E3"), 1000.0);
        assert_eq!(string_to_number("1e+3"), 1000.0);
        assert_eq!(string_to_number("1e-3"), 0.001);
        assert_eq!(string_to_number(".5e1"), 5.0);
        assert_eq!(string_to_number("-2.5e-1"), -0.25);
        assert!(string_to_number("1e").is_nan());
        assert!(string_to_number("1e+").is_nan());
        assert!(string_to_number("e3").is_nan());
        assert!(string_to_number(".e3").is_nan());
        assert!(string_to_number(".").is_nan());
        assert!(string_to_number("1e3.5").is_nan());
    }

    #[test]
    fn string_to_number_rejects_invalid_text() {
        assert!(string_to_number("abc").is_nan());
        assert!(string_to_number("12px").is_nan());
        assert!(string_to_number("1_000").is_nan());
        assert!(string_to_number("1,000").is_nan());
        assert!(string_to_number("1.2.3").is_nan());
        assert!(string_to_number("12n").is_nan());
        assert!(string_to_number("\u{661}").is_nan());
    }

    // Expected outputs from Node 24: `String(n)`.
    #[test]
    fn number_to_string_matches_javascript() {
        let cases: &[(f64, &str)] = &[
            (0.0, "0"),
            (-0.0, "0"),
            (1.0, "1"),
            (-1.0, "-1"),
            (1.5, "1.5"),
            (0.1, "0.1"),
            (0.1 + 0.2, "0.30000000000000004"),
            (100.0, "100"),
            (1e21, "1e+21"),
            (1e20, "100000000000000000000"),
            (123456789012345680000.0, "123456789012345680000"),
            (1e-6, "0.000001"),
            (1e-7, "1e-7"),
            (1.5e-7, "1.5e-7"),
            (-1e-7, "-1e-7"),
            (9007199254740992.0, "9007199254740992"),
            (9007199254740994.0, "9007199254740994"),
            (5e-324, "5e-324"),
            (1.7976931348623157e308, "1.7976931348623157e+308"),
            (12345678901234567890.0, "12345678901234567000"),
            (0.000001234, "0.000001234"),
            (123e-20, "1.23e-18"),
            (1.0 / 3.0, "0.3333333333333333"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
        ];
        for (n, expected) in cases {
            assert_eq!(number_to_string(*n), *expected, "String({n:e})");
        }
    }

    // Expected outputs from Node 24: `n.toFixed(digits)`.
    #[test]
    fn number_to_fixed_matches_javascript() {
        let cases: &[(f64, u8, &str)] = &[
            (1.005, 2, "1.00"),
            (1.5, 0, "2"),
            (2.5, 0, "3"),
            (0.5, 0, "1"),
            (-1.5, 0, "-2"),
            (1234.5678, 2, "1234.57"),
            (0.0, 2, "0.00"),
            (-0.0, 1, "0.0"),
            (1e21, 2, "1e+21"),
            (1.45, 1, "1.4"),
            (0.000001, 3, "0.000"),
            (-0.0001, 2, "-0.00"),
            (123.456, 10, "123.4560000000"),
            (f64::NAN, 2, "NaN"),
            (f64::INFINITY, 1, "Infinity"),
            (10.235, 2, "10.23"),
            (99.995, 2, "100.00"),
        ];
        for (n, digits, expected) in cases {
            assert_eq!(
                number_to_fixed(*n, *digits),
                *expected,
                "({n:e}).toFixed({digits})"
            );
        }
    }
}
