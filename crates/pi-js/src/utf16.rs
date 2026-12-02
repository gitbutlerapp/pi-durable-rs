//! String lengths and offsets in UTF-16 code units, as JavaScript's `.length`, `.slice` and `.substring` count them.
//!
//! A cut inside a surrogate pair (a character above U+FFFF, two code units) leaves JavaScript with a lone surrogate.
//! A Rust string cannot hold one, so each half that a cut keeps becomes U+FFFD (PLAN.md, section 3, item 6: Rust
//! never writes lone surrogates). `"a😀".slice(0, 2)` is `"a\ud83d"` in JavaScript and `"a\u{FFFD}"` here.
//!
//! Written as UTF-8 text (`Buffer.from`, `TextEncoder`, a file, SQLite), both give the bytes `61 ef bf bd`. Written
//! through `JSON.stringify` they differ: JavaScript writes the escape `"a\ud83d"` (bytes `22 61 5c 75 64 38 33 64 22`)
//! and `pi_js::stringify` writes `"a\u{FFFD}"` (bytes `22 61 ef bf bd 22`). JavaScript also gets the character back
//! when it joins the two halves again, and Rust doesn't. The test
//! `json_of_a_split_pair_matches_javascript` records this as deferred.

/// `s.length`: the number of UTF-16 code units.
pub fn utf16_len(s: &str) -> usize {
    s.chars().map(char::len_utf16).sum()
}

/// `s.slice(start, end)`: negative offsets count from the end, offsets clamp to the string, and `start >= end` gives
/// an empty string. `None` for `end` is the end of the string.
pub fn utf16_slice(s: &str, start: isize, end: Option<isize>) -> String {
    let len = utf16_len(s);
    let resolve = |offset: isize| {
        if offset < 0 {
            len.saturating_sub(offset.unsigned_abs())
        } else {
            offset.unsigned_abs().min(len)
        }
    };
    let start = resolve(start);
    let end = end.map_or(len, resolve);
    units(s, start, end)
}

/// `s.substring(start, end)`: offsets clamp to the string and swap when `start > end`. `None` for `end` is the end of
/// the string. (JavaScript treats negative offsets as 0; pass 0.)
pub fn utf16_substring(s: &str, start: usize, end: Option<usize>) -> String {
    let len = utf16_len(s);
    let start = start.min(len);
    let end = end.map_or(len, |end| end.min(len));
    units(s, start.min(end), start.max(end))
}

/// The byte offset in `s` of the character at UTF-16 offset `index`, for slicing `s` with JavaScript's offsets.
/// An offset inside a surrogate pair gives the start of that character; one at or past the end gives `s.len()`.
pub fn utf16_to_byte_offset(s: &str, index: usize) -> usize {
    let mut units = 0;
    for (byte, c) in s.char_indices() {
        units += c.len_utf16();
        if units > index {
            return byte;
        }
    }
    s.len()
}

/// The UTF-16 offset of byte offset `byte` in `s`, such as a match position from `str::find` or `regex`, as
/// JavaScript's `indexOf` or `match.index` would report it. `byte` must be a character boundary.
pub fn byte_to_utf16_offset(s: &str, byte: usize) -> usize {
    utf16_len(&s[..byte])
}

/// Code units `start..end` of `s`, with each kept half of a split surrogate pair as U+FFFD.
fn units(s: &str, start: usize, end: usize) -> String {
    let mut out = String::new();
    if start >= end {
        return out;
    }
    let mut pos = 0;
    for c in s.chars() {
        let next = pos + c.len_utf16();
        if next <= start {
            pos = next;
            continue;
        }
        if pos >= end {
            break;
        }
        if pos >= start && next <= end {
            out.push(c);
        } else {
            out.push(char::REPLACEMENT_CHARACTER);
        }
        pos = next;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    // Expected outputs from Node 24, with lone surrogates shown as U+FFFD.

    #[test]
    fn length_counts_code_units() {
        assert_eq!(utf16_len(""), 0);
        assert_eq!(utf16_len("abc"), 3);
        assert_eq!(utf16_len("é"), 1);
        assert_eq!(utf16_len("a😀bé"), 5);
        assert_eq!(utf16_len("👨‍👩‍👧"), 8);
    }

    #[test]
    fn slice_matches_javascript() {
        let s = "a😀bé";
        // s.slice(0, 2) is "a\ud83d", s.slice(2) is "\ude00bé".
        assert_eq!(utf16_slice(s, 0, Some(2)), "a\u{FFFD}");
        assert_eq!(utf16_slice(s, 2, None), "\u{FFFD}bé");
        assert_eq!(utf16_slice(s, 1, Some(3)), "😀");
        assert_eq!(utf16_slice(s, -2, None), "bé");
        assert_eq!(utf16_slice(s, 3, Some(1)), "");
        assert_eq!(utf16_slice(s, 0, Some(-1)), "a😀b");
        assert_eq!(utf16_slice(s, -100, Some(100)), s);
        assert_eq!(utf16_slice(s, 5, None), "");
        assert_eq!(utf16_slice(s, 2, Some(2)), "");
    }

    #[test]
    fn substring_matches_javascript() {
        let s = "a😀bé";
        // s.substring(3, 1) is "😀", s.substring(2, 4) is "\ude00b".
        assert_eq!(utf16_substring(s, 3, Some(1)), "😀");
        assert_eq!(utf16_substring(s, 2, Some(4)), "\u{FFFD}b");
        assert_eq!(utf16_substring(s, 4, None), "é");
        assert_eq!(utf16_substring(s, 0, Some(100)), s);
    }

    #[test]
    fn a_split_pair_written_as_utf8_matches_javascript() {
        // Buffer.from("a😀".slice(0, 2)).toString("hex") is "61efbfbd".
        assert_eq!(
            utf16_slice("a😀", 0, Some(2)).as_bytes(),
            [0x61, 0xef, 0xbf, 0xbd]
        );
    }

    #[test]
    #[ignore = "deferred: a Rust String cannot hold a lone surrogate (PLAN.md, section 3, item 6), so JSON of a split pair differs"]
    fn json_of_a_split_pair_matches_javascript() {
        // JSON.stringify("a😀".slice(0, 2)) is "a\ud83d" as 6 ASCII bytes, hex 22615c756438336422 (Node 24).
        let json = crate::stringify(&serde_json::Value::String(utf16_slice("a😀", 0, Some(2))));
        assert_eq!(json, r#""a\ud83d""#);
        // JSON.stringify({ t: "a😀bé".substring(2, 4) }) is {"t":"\ude00b"}.
        let json =
            crate::stringify(&serde_json::json!({ "t": utf16_substring("a😀bé", 2, Some(4)) }));
        assert_eq!(json, r#"{"t":"\ude00b"}"#);
        // "a😀".slice(0, 2) + "a😀".slice(2) is "a😀".
        assert_eq!(
            utf16_slice("a😀", 0, Some(2)) + &utf16_slice("a😀", 2, None),
            "a😀"
        );
    }

    #[test]
    fn byte_offsets() {
        let s = "a😀bé";
        // "a😀bé".indexOf("b") is 3.
        assert_eq!(byte_to_utf16_offset(s, s.find('b').unwrap()), 3);
        assert_eq!(utf16_to_byte_offset(s, 0), 0);
        assert_eq!(utf16_to_byte_offset(s, 1), 1);
        assert_eq!(utf16_to_byte_offset(s, 2), 1);
        assert_eq!(utf16_to_byte_offset(s, 3), 5);
        assert_eq!(utf16_to_byte_offset(s, 4), 6);
        assert_eq!(utf16_to_byte_offset(s, 5), s.len());
        assert_eq!(utf16_to_byte_offset(s, 50), s.len());
    }

    proptest! {
        #[test]
        fn slice_agrees_with_lossy_utf16(s in any::<String>(), start in -20isize..40, end in -20isize..40) {
            let units: Vec<u16> = s.encode_utf16().collect();
            prop_assert_eq!(utf16_len(&s), units.len());
            let len = units.len() as isize;
            let clamp = |o: isize| (if o < 0 { (len + o).max(0) } else { o.min(len) }) as usize;
            let (a, b) = (clamp(start), clamp(end));
            let expected = if a < b { String::from_utf16_lossy(&units[a..b]) } else { String::new() };
            prop_assert_eq!(utf16_slice(&s, start, Some(end)), expected);
        }

        #[test]
        fn byte_offsets_round_trip(s in any::<String>()) {
            for (byte, _) in s.char_indices() {
                prop_assert_eq!(utf16_to_byte_offset(&s, byte_to_utf16_offset(&s, byte)), byte);
            }
        }
    }
}
