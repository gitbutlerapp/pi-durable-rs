//! Port of packages/schema/src/formats/typebox/duration.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

use std::sync::LazyLock;

use regress::Regex;

static DURATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^P((\d+Y(\d+M(\d+D)?)?|\d+M(\d+D)?|\d+D)(T(\d+H(\d+M(\d+S)?)?|\d+M(\d+S)?|\d+S))?|T(\d+H(\d+M(\d+S)?)?|\d+M(\d+S)?|\d+S)|\d+W)$",
    )
    .expect("valid pattern")
});

/// Returns true if the value is a valid ISO-8601 duration (<https://tools.ietf.org/html/rfc3339>).
pub fn is_duration(value: &str) -> bool {
    DURATION.find(value).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The string cases of the JSON-Schema-Test-Suite's `optional/format/` `duration.json`, drafts 2020-12 and 7, as
    /// (value, valid, description).
    const SUITE: &[(&str, bool, &str)] = &[
        ("P4DT12H30M5S", true, "a valid duration string"),
        ("PT1D", false, "an invalid duration string"),
        ("4DT12H30M5S", false, "must start with P"),
        ("P", false, "no elements present"),
        ("P1YT", false, "no time elements present"),
        ("PT", false, "no date or time elements present"),
        ("P2D1Y", false, "elements out of order"),
        ("P1D2H", false, "missing time separator"),
        ("P2S", false, "time element in the date position"),
        ("P4Y", true, "four years duration"),
        ("PT0S", true, "zero time, in seconds"),
        ("P0D", true, "zero time, in days"),
        ("P1M", true, "one month duration"),
        ("PT1M", true, "one minute duration"),
        ("PT36H", true, "one and a half days, in hours"),
        ("P1DT12H", true, "one and a half days, in days and hours"),
        ("P2W", true, "two weeks"),
        ("P1Y2W", false, "weeks cannot be combined with other units"),
        (
            "P\u{9e8}Y",
            false,
            "invalid non-ASCII '\u{9e8}' (a Bengali 2)",
        ),
        ("P1", false, "element without unit"),
        ("P1Y2M3DT4H5M6S", true, "all date and time components"),
        ("P1Y2M3D", true, "date components only"),
        ("PT1H2M3S", true, "time components only"),
        ("P1M2D", true, "month and day"),
        ("PT1H30M", true, "hour and minute"),
        (
            "P10Y10M10DT10H10M10S",
            true,
            "multi-digit values in all components",
        ),
        (
            "PT0.5S",
            false,
            "fractional duration is not allowed by RFC 3339 ABNF",
        ),
        (" P1D", false, "leading whitespace is invalid"),
        ("P1D ", false, "trailing whitespace is invalid"),
        ("", false, "empty string is invalid"),
        ("P1Y2M", true, "years and months can appear without days"),
        (
            "P1Y2D",
            false,
            "years and days cannot appear without months",
        ),
        (
            "PT1H2M",
            true,
            "hours and minutes can appear without seconds",
        ),
        (
            "PT1H2S",
            false,
            "hours and seconds cannot appear without minutes",
        ),
        (
            "PT1M2S",
            true,
            "minutes and seconds can appear without hour",
        ),
        ("-P1D", false, "a leading sign is not allowed"),
        (
            "P1D2T3H",
            false,
            "a number before the time separator has no unit",
        ),
        (
            "P1e2D",
            false,
            "exponent notation is not allowed in a component",
        ),
        ("P1D\n", false, "a trailing newline is invalid"),
        (
            "P1WT1H",
            false,
            "weeks cannot be combined with a time component",
        ),
        (
            "P0Y1W",
            false,
            "weeks cannot be combined with a zero-valued component",
        ),
        ("P01D", true, "a leading zero in a component is valid"),
        (
            "P999999999999999999999999999999999999999999999999999999999999999999999999999999D",
            true,
            "a component with many digits is valid",
        ),
        (
            "PT0,5S",
            false,
            "a comma as the decimal separator is invalid",
        ),
        ("P-1D", false, "a sign inside a component is invalid"),
    ];

    #[test]
    fn json_schema_test_suite() {
        let failures: Vec<_> = SUITE
            .iter()
            .filter(|&&(value, valid, _)| is_duration(value) != valid)
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
