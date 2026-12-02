//! Port of packages/schema/src/formats/index.ts at upstream 0b251093e.
//!
//! The format checks of JSON Schema 2020-12, for compile()'s `formats` option. Schemas compiled without it treat
//! `format` as an annotation.
//!
//! Deviations: upstream's frozen `formats` record is the static map `FORMATS`; pass `Some(FORMATS.clone())` as
//! `CompileOptions::formats`. `test_ignore_case` works around a difference of `regress` from JavaScript in regular
//! expressions with the `i` flag and without `u`.
//!
//! The checks in `typebox` are adapted from TypeBox 1.3.27, under this license:
//!
//! ```text
//! The MIT License (MIT)
//!
//! Copyright (c) 2017-2026 Haydn Paterson
//!
//! Permission is hereby granted, free of charge, to any person obtaining a copy
//! of this software and associated documentation files (the "Software"), to deal
//! in the Software without restriction, including without limitation the rights
//! to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
//! copies of the Software, and to permit persons to whom the Software is
//! furnished to do so, subject to the following conditions:
//!
//! The above copyright notice and this permission notice shall be included in
//! all copies or substantial portions of the Software.
//!
//! THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
//! IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
//! FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
//! AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
//! LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
//! OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
//! THE SOFTWARE.
//! ```

pub mod typebox;

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use crate::types::FormatCheck;
use typebox::date::is_date;
use typebox::date_time::is_date_time;
use typebox::duration::is_duration;
use typebox::email::is_email;
use typebox::hostname::is_hostname;
use typebox::idn_email::is_idn_email;
use typebox::idn_hostname::is_idn_hostname;
use typebox::ipv4::is_ipv4;
use typebox::ipv6::is_ipv6;
use typebox::iri::is_iri;
use typebox::iri_reference::is_iri_reference;
use typebox::json_pointer::is_json_pointer;
use typebox::json_pointer_uri_fragment::is_json_pointer_uri_fragment;
use typebox::regex::is_regex;
use typebox::relative_json_pointer::is_relative_json_pointer;
use typebox::time::is_time;
use typebox::uri::is_uri;
use typebox::uri_reference::is_uri_reference;
use typebox::uri_template::is_uri_template;
use typebox::url::is_url;
use typebox::uuid::is_uuid;

/// Every format JSON Schema 2020-12 defines, by name, plus `url` and `json-pointer-uri-fragment`, which TypeBox and
/// ajv-formats also check. The checks are adapted from TypeBox 1.3.27 (MIT).
pub static FORMATS: LazyLock<HashMap<String, FormatCheck>> = LazyLock::new(|| {
    let entries: [(&str, FormatCheck); 21] = [
        ("date", Arc::new(is_date)),
        ("date-time", Arc::new(is_date_time)),
        ("duration", Arc::new(is_duration)),
        ("email", Arc::new(is_email)),
        ("hostname", Arc::new(is_hostname)),
        ("idn-email", Arc::new(is_idn_email)),
        ("idn-hostname", Arc::new(is_idn_hostname)),
        ("ipv4", Arc::new(is_ipv4)),
        ("ipv6", Arc::new(is_ipv6)),
        ("iri", Arc::new(is_iri)),
        ("iri-reference", Arc::new(is_iri_reference)),
        ("json-pointer", Arc::new(is_json_pointer)),
        (
            "json-pointer-uri-fragment",
            Arc::new(is_json_pointer_uri_fragment),
        ),
        ("regex", Arc::new(is_regex)),
        ("relative-json-pointer", Arc::new(is_relative_json_pointer)),
        ("time", Arc::new(|value: &str| is_time(value, true))),
        ("uri", Arc::new(is_uri)),
        ("uri-reference", Arc::new(is_uri_reference)),
        ("uri-template", Arc::new(is_uri_template)),
        ("url", Arc::new(is_url)),
        ("uuid", Arc::new(is_uuid)),
    ];
    entries
        .into_iter()
        .map(|(name, check)| (name.to_string(), check))
        .collect()
});

/// `RegExp.prototype.test` of a regular expression with the `i` flag and without `u`, whose pattern holds only ASCII.
///
/// Without `u`, JavaScript folds case with `toUpperCase` and never maps a non-ASCII character to an ASCII one, so the
/// Kelvin sign (U+212A), the long s (U+017F) and the dotless i (U+0131) match no ASCII letter. `regress` folds them to
/// `k`, `s` and `i`. All three become U+FFFD, which like them matches only negated classes and `.` of an ASCII
/// pattern.
pub(crate) fn test_ignore_case(re: &regress::Regex, value: &str) -> bool {
    const FOLDS_TO_ASCII: [char; 3] = ['\u{212a}', '\u{17f}', '\u{131}'];
    if !value.contains(FOLDS_TO_ASCII) {
        return re.find(value).is_some();
    }
    let value: String = value
        .chars()
        .map(|char| {
            if FOLDS_TO_ASCII.contains(&char) {
                char::REPLACEMENT_CHARACTER
            } else {
                char
            }
        })
        .collect();
    re.find(&value).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignore_case_keeps_non_ascii_apart_from_ascii() {
        let letter = regress::Regex::with_flags("^[a-z]$", "i").expect("valid pattern");
        let other = regress::Regex::with_flags("^[^a-z]$", "i").expect("valid pattern");
        for char in ["\u{212a}", "\u{17f}", "\u{131}"] {
            assert!(!test_ignore_case(&letter, char), "{char}");
            assert!(test_ignore_case(&other, char), "{char}");
        }
        assert!(test_ignore_case(&letter, "K"));
        assert!(!test_ignore_case(&other, "k"));
    }

    // Node: `/^[a-z]$/i` matches no character from U+0080 up, and the email check rejects a dotless i in `IPv6:`.
    #[test]
    fn ignore_case_matches_no_non_ascii_character_against_an_ascii_letter() {
        let letter = regress::Regex::with_flags("^[a-z]$", "i").expect("valid pattern");
        let letters: Vec<regress::Regex> = ('a'..='z')
            .map(|char| {
                regress::Regex::with_flags(&format!("^{char}$"), "i").expect("valid pattern")
            })
            .collect();
        for char in (0x80..=0x10ffff).filter_map(char::from_u32) {
            let value = char.to_string();
            assert!(!test_ignore_case(&letter, &value), "U+{:04X}", char as u32);
            for re in &letters {
                assert!(!test_ignore_case(re, &value), "U+{:04X}", char as u32);
            }
        }
        assert!(!typebox::email::is_email("a@[\u{131}Pv6:::1]"));
        assert!(typebox::email::is_email("a@[iPv6:::1]"));
    }

    #[test]
    fn has_every_format() {
        assert_eq!(FORMATS.len(), 21);
        assert!(FORMATS["date"]("2020-12-12"));
        assert!(!FORMATS["time"]("08:30:06"));
        assert!(FORMATS["time"]("08:30:06Z"));
        assert!(FORMATS["url"]("https://example.com"));
    }

    #[test]
    fn compile_asserts_formats_with_them() {
        let options = crate::CompileOptions {
            formats: Some(FORMATS.clone()),
            ..Default::default()
        };
        let validator =
            crate::compile(&serde_json::json!({ "format": "email" }), &options).expect("compiles");
        assert!(
            validator
                .check(&serde_json::json!("joe.bloggs@example.com"))
                .unwrap()
        );
        assert!(!validator.check(&serde_json::json!("2962")).unwrap());
        assert!(validator.check(&serde_json::json!(12)).unwrap());
    }
}
