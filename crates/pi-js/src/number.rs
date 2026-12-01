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

#[cfg(test)]
mod tests {
    use super::*;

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
