//! Port of packages/schema/src/formats/typebox/time.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: upstream's optional `strictTimeZone` (default `true`) is a required argument.

use std::sync::LazyLock;

use regress::Regex;

static TIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(\d\d):(\d\d):(\d\d)(?:\.\d+)?(?:([Zz])|([+-])(\d\d):(\d\d))?$")
        .expect("valid pattern")
});

/// Returns true if the value is an ISO time string (<https://datatracker.ietf.org/doc/html/rfc3339>).
pub fn is_time(value: &str, strict_time_zone: bool) -> bool {
    let Some(matches) = TIME.find(value) else {
        return false;
    };
    let group = |index: usize| matches.group(index).map(|range| &value[range]);
    let number = |index: usize| group(index).map_or(0, |digits| digits.parse::<i32>().unwrap_or(0));
    // Require timezone offset or 'Z'/'z' when strictTimeZone is true
    if strict_time_zone && group(4).is_none() && group(5).is_none() {
        return false;
    }
    let hr = number(1);
    let min = number(2);
    let sec = number(3);
    if hr > 23 || min > 59 || sec > 60 {
        return false;
    }
    if group(5).is_some() {
        let tz_h = number(6);
        let tz_m = number(7);
        if tz_h > 23 || tz_m > 59 {
            return false;
        }
    }
    if sec < 60 {
        return true;
    }
    // Leap second handling: must normalize to 23:59:60 UTC (1439 total UTC minutes)
    let tz_sign = if group(5) == Some("-") { -1 } else { 1 };
    let tz_h = number(6);
    let tz_m = number(7);
    let total_utc_min = hr * 60 + min - tz_sign * (tz_h * 60 + tz_m);
    total_utc_min.rem_euclid(1440) == 1439
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `time.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("08:30:06Z", true, "a valid time string"),
        (
            "008:030:006Z",
            false,
            "invalid time string with extra leading zeros",
        ),
        (
            "8:3:6Z",
            false,
            "invalid time string with no leading zero for single digit",
        ),
        (
            "8:0030:6Z",
            false,
            "hour, minute, second must be two digits",
        ),
        (
            "23:59:60Z",
            true,
            "a valid time string with leap second, Zulu",
        ),
        ("22:59:60Z", false, "invalid leap second, Zulu (wrong hour)"),
        (
            "23:58:60Z",
            false,
            "invalid leap second, Zulu (wrong minute)",
        ),
        (
            "23:59:60+00:00",
            true,
            "valid leap second, zero time-offset",
        ),
        (
            "22:59:60+00:00",
            false,
            "invalid leap second, zero time-offset (wrong hour)",
        ),
        (
            "23:58:60+00:00",
            false,
            "invalid leap second, zero time-offset (wrong minute)",
        ),
        (
            "01:29:60+01:30",
            true,
            "valid leap second, positive time-offset",
        ),
        (
            "23:29:60+23:30",
            true,
            "valid leap second, large positive time-offset",
        ),
        (
            "23:59:60+01:00",
            false,
            "invalid leap second, positive time-offset (wrong hour)",
        ),
        (
            "23:59:60+00:30",
            false,
            "invalid leap second, positive time-offset (wrong minute)",
        ),
        (
            "15:59:60-08:00",
            true,
            "valid leap second, negative time-offset",
        ),
        (
            "00:29:60-23:30",
            true,
            "valid leap second, large negative time-offset",
        ),
        (
            "23:59:60-01:00",
            false,
            "invalid leap second, negative time-offset (wrong hour)",
        ),
        (
            "23:59:60-00:30",
            false,
            "invalid leap second, negative time-offset (wrong minute)",
        ),
        (
            "23:20:50.52Z",
            true,
            "a valid time string with second fraction",
        ),
        (
            "08:30:06.283185Z",
            true,
            "a valid time string with precise second fraction",
        ),
        (
            "08:30:06+00:20",
            true,
            "a valid time string with plus offset",
        ),
        (
            "08:30:06-08:00",
            true,
            "a valid time string with minus offset",
        ),
        (
            "12:34:56-00:00",
            true,
            "time with unknown local offset is valid",
        ),
        (
            "08:30:06-8:000",
            false,
            "hour, minute in time-offset must be two digits",
        ),
        (
            "08:30:06z",
            true,
            "a valid time string with case-insensitive Z",
        ),
        (
            "24:00:00Z",
            false,
            "an invalid time string with invalid hour",
        ),
        (
            "00:60:00Z",
            false,
            "an invalid time string with invalid minute",
        ),
        (
            "00:00:61Z",
            false,
            "an invalid time string with invalid second",
        ),
        (
            "01:02:03+24:00",
            false,
            "an invalid time string with invalid time numoffset hour",
        ),
        (
            "01:02:03+00:60",
            false,
            "an invalid time string with invalid time numoffset minute",
        ),
        (
            "01:02:03Z+00:30",
            false,
            "an invalid time string with invalid time with both Z and numoffset",
        ),
        ("08:30:06 PST", false, "an invalid offset indicator"),
        (
            "01:01:01,1111",
            false,
            "only RFC3339 not all of ISO 8601 are valid",
        ),
        ("12:00:00", false, "no time offset"),
        ("12:00:00.52", false, "no time offset with second fraction"),
        (
            "1\u{9e8}:00:00Z",
            false,
            "invalid non-ASCII '\u{9e8}' (a Bengali 2)",
        ),
        (
            "08:30:06#00:20",
            false,
            "offset not starting with plus or minus",
        ),
        ("ab:cd:ef", false, "contains letters"),
        (
            "2020-11-28T23:55:45Z",
            false,
            "an invalid time string in date-time format",
        ),
        (
            "08:30:06+0130",
            false,
            "a numeric time-offset requires the colon separator",
        ),
        (
            "08:30:06+01",
            false,
            "a numeric time-offset requires the minutes component",
        ),
        (
            "08:30:06Z\n",
            false,
            "a trailing newline after a valid time",
        ),
        (
            "24:59:00+01:00",
            false,
            "hour 24 is invalid with a numeric time-offset",
        ),
        (
            "23:60:00+00:01",
            false,
            "minute 60 is invalid with a numeric time-offset",
        ),
        (
            "00:59:59.999999999999999Z",
            true,
            "a valid time string with a 15 digit second fraction",
        ),
        ("08:30:06.Z", false, "a second fraction with no digits"),
        (
            "12:00Z",
            false,
            "partial-time requires the seconds component",
        ),
        (
            "08:30:06,5Z",
            false,
            "a comma decimal separator with a time-offset",
        ),
        (
            " 08:30:06Z",
            false,
            "leading whitespace before a valid time",
        ),
        (
            "08:30:06Z ",
            false,
            "trailing whitespace after a valid time",
        ),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_time(value, true) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
