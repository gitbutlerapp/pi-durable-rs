//! Port of packages/schema/src/formats/typebox/date_time.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use super::date::is_date;
use super::time::is_time;

/// Returns true if the value is a ISO8601 DateTime string
/// (<https://datatracker.ietf.org/doc/html/rfc3339>), such as `2020-12-12T20:20:40+00:00`.
pub fn is_date_time(value: &str) -> bool {
    // value.split(/T/i)
    let date_time: Vec<&str> = value.split(['T', 't']).collect();
    date_time.len() == 2 && is_date(date_time[0]) && is_time(date_time[1], true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `date-time.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        (
            "1963-06-19T08:30:06.283185Z",
            true,
            "a valid date-time string",
        ),
        (
            "1963-06-19T08:30:06Z",
            true,
            "a valid date-time string without second fraction",
        ),
        (
            "1937-01-01T12:00:27.87+00:20",
            true,
            "a valid date-time string with plus offset",
        ),
        (
            "1990-12-31T15:59:50.123-08:00",
            true,
            "a valid date-time string with minus offset",
        ),
        (
            "1998-12-31T23:59:60Z",
            true,
            "a valid date-time with a leap second, UTC",
        ),
        (
            "1998-12-31T15:59:60.123-08:00",
            true,
            "a valid date-time with a leap second, with minus offset",
        ),
        (
            "1998-12-31T23:59:61Z",
            false,
            "an invalid date-time past leap second, UTC",
        ),
        (
            "1998-12-31T23:58:60Z",
            false,
            "an invalid date-time with leap second on a wrong minute, UTC",
        ),
        (
            "1998-12-31T22:59:60Z",
            false,
            "an invalid date-time with leap second on a wrong hour, UTC",
        ),
        (
            "1990-02-31T15:59:59.123-08:00",
            false,
            "an invalid day in date-time string",
        ),
        (
            "1990-12-31T15:59:59-24:00",
            false,
            "an invalid offset in date-time string",
        ),
        (
            "1963-06-19T08:30:06.28123+01:00Z",
            false,
            "an invalid closing Z after time-zone offset",
        ),
        (
            "1990-12-31T24:00:00Z",
            false,
            "an invalid hour in date-time string",
        ),
        (
            "1990-12-31T15:60:00Z",
            false,
            "an invalid minute in date-time string",
        ),
        (
            "1990-12-31T10:00:00+10:60",
            false,
            "an invalid offset minute in date-time string",
        ),
        (
            "06/19/1963 08:30:06 PST",
            false,
            "an invalid date-time string",
        ),
        (
            "1963-06-19t08:30:06.283185z",
            true,
            "case-insensitive T and Z",
        ),
        (
            "2013-350T01:01:01",
            false,
            "only RFC3339 not all of ISO 8601 are valid",
        ),
        (
            "1963-6-19T08:30:06.283185Z",
            false,
            "invalid non-padded month dates",
        ),
        (
            "1963-06-1T08:30:06.283185Z",
            false,
            "invalid non-padded day dates",
        ),
        (
            "1963-06-1\u{9ea}T00:00:00Z",
            false,
            "invalid non-ASCII '\u{9ea}' (a Bengali 4) in date portion",
        ),
        (
            "1963-06-11T0\u{9ea}:00:00Z",
            false,
            "invalid non-ASCII '\u{9ea}' (a Bengali 4) in time portion",
        ),
        (
            "+11963-06-19T08:30:06.283185Z",
            false,
            "invalid extended year",
        ),
        (
            "1985-04-12T23:20:50+01",
            false,
            "a numeric offset without minutes is invalid",
        ),
        (
            "2016-12-31T24:59:60+01:00",
            false,
            "hour 24 is invalid even with a leap second",
        ),
        (
            "1985-04-12T00:59:59.999999999999999Z",
            true,
            "a second fraction of fifteen nines is valid",
        ),
        (
            "1985-04-12T23:20:50Z\n",
            false,
            "a trailing newline is invalid",
        ),
        (
            "1985-04-12T23:20Z",
            false,
            "an invalid date-time string without seconds",
        ),
        (
            "1985-04-12T23:20:50Ztail",
            false,
            "an invalid date-time string with trailing content after the offset",
        ),
        (
            "1985-04-12T23:60:00+00:01",
            false,
            "an invalid minute in date-time string, with a numeric offset",
        ),
        (
            "2021-02-28T00:00:00Z",
            true,
            "a valid date-time string with 28 days in February (normal)",
        ),
        (
            "2020-02-30T00:00:00Z",
            false,
            "an invalid date-time string with 30 days in February (leap)",
        ),
        ("2021-02-29T00:00:00Z", false, "2021 is not a leap year"),
        ("2020-02-29T00:00:00Z", true, "2020 is a leap year"),
        (
            "0100-02-29T00:00:00Z",
            false,
            "century year 0100 is not a leap year",
        ),
        (
            "0400-02-29T00:00:00Z",
            true,
            "century year 0400 is a leap year",
        ),
        (
            "2100-02-29T00:00:00Z",
            false,
            "century year 2100 is not a leap year",
        ),
        (
            "1985-04-12T23:20:50.Z",
            false,
            "a second fraction with no digits",
        ),
        (
            "1985-04-12T23:20:50,5Z",
            false,
            "a comma decimal separator with a time-offset",
        ),
        (
            " 1985-04-12T23:20:50Z",
            false,
            "leading whitespace before a valid date-time",
        ),
        (
            "1985-04-12T23:20:50Z ",
            false,
            "trailing whitespace after a valid date-time",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_date_time(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
