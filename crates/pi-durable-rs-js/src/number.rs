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

/// `n.toString(radix)` for a radix from 2 to 36, as V8's `DoubleToRadixCString` writes it: the fraction gets digits
/// only up to the number's precision. It stops once the rest is below half the gap to the next double, and rounds the
/// last digit half to even, carrying into earlier digits. Integer digits a double cannot represent are zeros. Radix
/// 10 is `number_to_string`. Panics for a radix outside 2 to 36, where JavaScript throws a `RangeError`.
pub fn number_to_radix_string(n: f64, radix: u32) -> String {
    const CHARS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    assert!(
        (2..=36).contains(&radix),
        "radix {radix} is not from 2 to 36"
    );
    if radix == 10 || !n.is_finite() {
        return number_to_string(n);
    }
    let digit_value = |c: u8| (c as char).to_digit(36).expect("a digit");
    // `Double(x).NextDouble()` of a non-negative finite x.
    let next_double = |x: f64| f64::from_bits(x.to_bits() + 1);
    // `Double(x).Exponent()`: x is the 53-bit significand times 2 to this.
    let exponent = |x: f64| match ((x.to_bits() >> 52) & 0x7ff) as i32 {
        0 => -1074,
        biased => biased - 1075,
    };
    let negative = n < 0.0;
    let value = n.abs();
    let radix_f = f64::from(radix);
    let mut integer = value.floor();
    let mut fraction = value - integer;
    let mut delta = (0.5 * (next_double(value) - value)).max(next_double(0.0));
    let mut fraction_digits: Vec<u8> = Vec::new();
    if fraction >= delta {
        loop {
            fraction *= radix_f;
            delta *= radix_f;
            let digit = fraction as u32;
            fraction_digits.push(CHARS[digit as usize]);
            fraction -= f64::from(digit);
            if (fraction > 0.5 || (fraction == 0.5 && digit & 1 == 1)) && fraction + delta > 1.0 {
                // Round up, carrying over digits that are already the radix's highest.
                loop {
                    match fraction_digits.pop() {
                        None => {
                            integer += 1.0;
                            break;
                        }
                        Some(c) if digit_value(c) + 1 < radix => {
                            fraction_digits.push(CHARS[digit_value(c) as usize + 1]);
                            break;
                        }
                        Some(_) => {}
                    }
                }
                break;
            }
            if fraction < delta {
                break;
            }
        }
    }
    // Integer digits, last first.
    let mut integer_digits: Vec<u8> = Vec::new();
    while exponent(integer / radix_f) > 0 {
        integer /= radix_f;
        integer_digits.push(b'0');
    }
    loop {
        let remainder = integer % radix_f;
        integer_digits.push(CHARS[remainder as usize]);
        integer = (integer - remainder) / radix_f;
        if integer <= 0.0 {
            break;
        }
    }
    let mut text = String::new();
    if negative {
        text.push('-');
    }
    text.extend(integer_digits.iter().rev().map(|&c| c as char));
    if !fraction_digits.is_empty() {
        text.push('.');
        text.extend(fraction_digits.iter().map(|&c| c as char));
    }
    text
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

    // Expected outputs from Node: `n.toString(radix)`. The implementation also matched Node on 132,108 cases: 22,018
    // values, `Math.random()` ones and others from 2^-60 to 2^60, in radixes 2, 3, 7, 8, 16 and 36.
    #[test]
    fn number_to_radix_string_matches_v8() {
        let tiny = format!("0.{}1", "0".repeat(1073));
        let cases: [(f64, u32, &str); 13] = [
            (0.1, 36, "0.3lllllllllm"),
            (0.5, 2, "0.1"),
            (1.0 / 3.0, 3, "0.1"),
            (2.0 / 3.0, 36, "0.o"),
            (123.456, 16, "7b.74bc6a7ef9dc"),
            (-7.75, 2, "-111.11"),
            (1e21, 36, "5v1j4f4ds7c000"),
            (9007199254740994.0, 7, "5350140446150306056"),
            (0.9999999999999999, 36, "0.zzzzzzzzzza"),
            (5e-324, 2, &tiny),
            (255.0, 16, "ff"),
            (0.8459542081, 36, "0.ugcu8199069"),
            (-0.0, 36, "0"),
        ];
        for (n, radix, expected) in cases {
            assert_eq!(
                number_to_radix_string(n, radix),
                expected,
                "({n}).toString({radix})"
            );
        }
        assert_eq!(number_to_radix_string(f64::NAN, 36), "NaN");
        assert_eq!(number_to_radix_string(f64::NEG_INFINITY, 2), "-Infinity");
        assert_eq!(number_to_radix_string(0.25, 10), "0.25");
    }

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
