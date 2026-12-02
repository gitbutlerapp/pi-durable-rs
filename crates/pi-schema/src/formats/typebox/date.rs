//! Port of packages/schema/src/formats/typebox/date.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use std::sync::LazyLock;

use regress::Regex;

const DAYS: [u32; 13] = [0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
static DATE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(\d\d\d\d)-(\d\d)-(\d\d)$").expect("valid pattern"));

fn is_leap_year(year: u32) -> bool {
    year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400))
}
/// Returns true if the value is a ISO8601 Date component string
/// (<https://datatracker.ietf.org/doc/html/rfc3339>), such as `2020-12-12`.
pub fn is_date(value: &str) -> bool {
    let Some(matches) = DATE.find(value) else {
        return false;
    };
    let group = |index: usize| {
        matches
            .group(index)
            .map_or(0, |range| value[range].parse::<u32>().unwrap_or(0))
    };
    let year = group(1);
    let month = group(2);
    let day = group(3);
    (1..=12).contains(&month)
        && day >= 1
        && day
            <= (if month == 2 && is_leap_year(year) {
                29
            } else {
                DAYS[month as usize]
            })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `date.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("1963-06-19", true, "a valid date string"),
        (
            "2020-01-31",
            true,
            "a valid date string with 31 days in January",
        ),
        (
            "2020-01-32",
            false,
            "a invalid date string with 32 days in January",
        ),
        (
            "2021-02-28",
            true,
            "a valid date string with 28 days in February (normal)",
        ),
        (
            "2020-02-30",
            false,
            "a invalid date string with 30 days in February (leap)",
        ),
        (
            "2020-03-31",
            true,
            "a valid date string with 31 days in March",
        ),
        (
            "2020-03-32",
            false,
            "a invalid date string with 32 days in March",
        ),
        (
            "2020-04-30",
            true,
            "a valid date string with 30 days in April",
        ),
        (
            "2020-04-31",
            false,
            "a invalid date string with 31 days in April",
        ),
        (
            "2020-05-31",
            true,
            "a valid date string with 31 days in May",
        ),
        (
            "2020-05-32",
            false,
            "a invalid date string with 32 days in May",
        ),
        (
            "2020-06-30",
            true,
            "a valid date string with 30 days in June",
        ),
        (
            "2020-06-31",
            false,
            "a invalid date string with 31 days in June",
        ),
        (
            "2020-07-31",
            true,
            "a valid date string with 31 days in July",
        ),
        (
            "2020-07-32",
            false,
            "a invalid date string with 32 days in July",
        ),
        (
            "2020-08-31",
            true,
            "a valid date string with 31 days in August",
        ),
        (
            "2020-08-32",
            false,
            "a invalid date string with 32 days in August",
        ),
        (
            "2020-09-30",
            true,
            "a valid date string with 30 days in September",
        ),
        (
            "2020-09-31",
            false,
            "a invalid date string with 31 days in September",
        ),
        (
            "2020-10-31",
            true,
            "a valid date string with 31 days in October",
        ),
        (
            "2020-10-32",
            false,
            "a invalid date string with 32 days in October",
        ),
        (
            "2020-11-30",
            true,
            "a valid date string with 30 days in November",
        ),
        (
            "2020-11-31",
            false,
            "a invalid date string with 31 days in November",
        ),
        (
            "2020-12-31",
            true,
            "a valid date string with 31 days in December",
        ),
        (
            "2020-12-32",
            false,
            "a invalid date string with 32 days in December",
        ),
        ("06/19/1963", false, "an invalid date string"),
        (
            "2013-350",
            false,
            "only RFC3339 not all of ISO 8601 are valid",
        ),
        ("1998-1-20", false, "non-padded month dates are not valid"),
        ("1998-01-1", false, "non-padded day dates are not valid"),
        ("1998-13-01", false, "invalid month"),
        ("2021-02-29", false, "2021 is not a leap year"),
        ("2020-02-29", true, "2020 is a leap year"),
        (
            "1963-06-1\u{9ea}",
            false,
            "invalid non-ASCII '\u{9ea}' (a Bengali 4)",
        ),
        (
            "2020-0\u{9ea}-01",
            false,
            "invalid: non-ASCII Bengali digit in month field",
        ),
        (
            "20230328",
            false,
            "ISO8601 / non-RFC3339: YYYYMMDD without dashes (2023-03-28)",
        ),
        (
            "2023-W01",
            false,
            "ISO8601 / non-RFC3339: week number implicit day of week (2023-01-02)",
        ),
        (
            "2023-W13-2",
            false,
            "ISO8601 / non-RFC3339: week number with day of week (2023-03-28)",
        ),
        (
            "2022W527",
            false,
            "ISO8601 / non-RFC3339: week number rollover to next year (2023-01-01)",
        ),
        (
            "2020-11-28T23:55:45Z",
            false,
            "an invalid time string in date-time format",
        ),
        ("0100-02-29", false, "century year 0100 is not a leap year"),
        ("0400-02-29", true, "century year 0400 is a leap year"),
        ("2100-02-29", false, "century year 2100 is not a leap year"),
        (
            " 2024-01-15",
            false,
            "invalid: leading whitespace is not permitted",
        ),
        (
            "2024-01-15 ",
            false,
            "invalid: trailing whitespace is not permitted",
        ),
        (
            "2024-00-15",
            false,
            "invalid: month 00 is not valid per date-month range 01-12",
        ),
        (
            "2024-01-00",
            false,
            "invalid: day 00 is not valid per date-mday minimum of 01",
        ),
        ("", false, "invalid: empty string"),
        (
            "2020 -01-01",
            false,
            "invalid: embedded whitespace between year and month",
        ),
        (
            "2020-01-01X",
            false,
            "invalid: trailing character after valid full-date",
        ),
        ("2020-01-01Z", false, "invalid: trailing Z after full-date"),
        (
            "2020-01-01 00:00:00Z",
            false,
            "invalid: full-date followed by space and time component",
        ),
        ("0001-01-01", true, "valid: four-digit year 0001"),
        ("20-01-01", false, "invalid: two-digit year (N-2 digits)"),
        ("998-01-01", false, "invalid: three-digit year (N-1 digits)"),
        (
            "12020-01-01",
            false,
            "invalid: five-digit year (N+1 digits)",
        ),
        (
            "+2020-01-01",
            false,
            "invalid: positive sign prefix on year",
        ),
        (
            "-2020-01-01",
            false,
            "invalid: negative sign prefix on year",
        ),
        (
            "\u{9e8}020-01-01",
            false,
            "invalid: non-ASCII Bengali digit in year field",
        ),
        (
            "YYYY-01-01",
            false,
            "invalid: alphabetic characters in year field",
        ),
        (
            "2020-001-01",
            false,
            "invalid: three-digit month (N+1 digits)",
        ),
        (
            "2020-MM-01",
            false,
            "invalid: alphabetic characters in month field",
        ),
        (
            "2020-01-001",
            false,
            "invalid: three-digit day (N+1 digits)",
        ),
        (
            "2020-01-DD",
            false,
            "invalid: alphabetic characters in day field",
        ),
        ("2020:01:01", false, "invalid: colon separators"),
        ("2020.01.01", false, "invalid: dot separators"),
        ("2020 01 01", false, "invalid: space separators"),
        (
            "2020-01/01",
            false,
            "invalid: mixed slash and hyphen separators",
        ),
        ("2020--01-01", false, "invalid: duplicated first hyphen"),
        ("2020-01--01", false, "invalid: duplicated second hyphen"),
        (
            "1582-10-10",
            true,
            "valid: date inside the Julian to Gregorian reform gap",
        ),
        (
            "2147483648-01-01",
            false,
            "invalid: year field numerically larger than a 32-bit signed integer",
        ),
        (
            "2020-01-0:",
            false,
            "invalid: character just above '9' as the second digit of the day",
        ),
        (
            "\u{9e8}0-01-01",
            false,
            "invalid: non-ASCII digit leaving ten UTF-8 bytes but eight characters",
        ),
        (
            "2020\u{2013}01\u{2013}01",
            false,
            "invalid: en dash separators instead of hyphen-minus",
        ),
        (
            "2020-01-01\u{0}",
            false,
            "invalid: NUL character after an otherwise valid full-date",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_date(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
