//! Port of packages/schema/src/formats/typebox/idna/format/puny.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: `Decode` returns `Err(DontCare)` where upstream throws `null`. Arithmetic runs on `f64` as
//! JavaScript numbers do, with `>>` on a 32-bit integer. A decoded surrogate code point, which JavaScript keeps as a
//! lone surrogate, becomes U+FFFD: both fail every label check and neither is right-to-left. The input is read byte
//! by byte: every accepted character is ASCII, so byte and UTF-16 positions agree until the first rejected one.

use super::super::pattern::pattern as Pattern;

// ------------------------------------------------------------------
// PunyCode (RFC 3492)
// ------------------------------------------------------------------
const PUNYCODE_BASE: f64 = 36.0;
const PUNYCODE_TMIN: f64 = 1.0;
const PUNYCODE_TMAX: f64 = 26.0;
const PUNYCODE_SKEW: f64 = 38.0;
const PUNYCODE_DAMP: f64 = 700.0;
const PUNYCODE_INITIAL_BIAS: f64 = 72.0;
const PUNYCODE_INITIAL_N: f64 = 128.0;

// ------------------------------------------------------------------
// ThrowDontCare
// ------------------------------------------------------------------
/// A malformed punycode payload. Upstream throws `null`; callers only catch it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DontCare;

fn throw_dont_care<T>() -> Result<T, DontCare> {
    Err(DontCare)
}
// ------------------------------------------------------------------
// IsAcePrefixed
// ------------------------------------------------------------------
pub fn is_ace_prefixed(value: &str) -> bool {
    value.to_lowercase().starts_with("xn--")
}
// ------------------------------------------------------------------
// Adapt
// ------------------------------------------------------------------
/// `delta >> 1` of JavaScript: ToInt32, then an arithmetic shift.
fn shift_right_one(delta: f64) -> f64 {
    let int32 = delta.trunc().rem_euclid(4_294_967_296.0) as u32 as i32;
    f64::from(int32 >> 1)
}
fn adapt(delta: f64, num_points: f64, first_time: bool) -> f64 {
    let mut delta = if first_time {
        (delta / PUNYCODE_DAMP).floor()
    } else {
        shift_right_one(delta)
    };
    delta += (delta / num_points).floor();
    let mut k = 0.0;
    // ((BASE - TMIN) * TMAX) >> 1 is 455.
    while delta > ((PUNYCODE_BASE - PUNYCODE_TMIN) * PUNYCODE_TMAX / 2.0).floor() {
        delta = (delta / (PUNYCODE_BASE - PUNYCODE_TMIN)).floor();
        k += PUNYCODE_BASE;
    }
    k + (((PUNYCODE_BASE - PUNYCODE_TMIN + 1.0) * delta) / (delta + PUNYCODE_SKEW)).floor()
}
// ------------------------------------------------------------------
// Decode
// ------------------------------------------------------------------
pub fn decode(value: &str) -> Result<String, DontCare> {
    let bytes = value.as_bytes();
    let mut output: Vec<f64> = Vec::new();
    let mut n = PUNYCODE_INITIAL_N;
    let mut i = 0.0;
    let mut bias = PUNYCODE_INITIAL_BIAS;
    let delim_idx = value.rfind('-');
    if let Some(delim_idx) = delim_idx.filter(|&idx| idx > 0) {
        for &cp in &bytes[..delim_idx] {
            if cp >= 128 {
                return throw_dont_care(); // throw new Error('Invalid punycode: non-basic before delimiter')
            }
            output.push(f64::from(cp));
        }
    }
    let mut in_idx = delim_idx.map_or(0, |idx| idx + 1);
    while in_idx < bytes.len() {
        let oldi = i;
        let mut w = 1.0;
        let mut k = PUNYCODE_BASE;
        loop {
            if in_idx >= bytes.len() {
                return throw_dont_care(); // throw new Error('Invalid punycode: unexpected end of input')
            }
            let ch = bytes[in_idx];
            in_idx += 1;
            let digit = match ch {
                0x61..=0x7a => f64::from(ch - 0x61),      // a-z => 0-25
                0x30..=0x39 => f64::from(ch - 0x30 + 26), // 0-9 => 26-35
                // 0x41..=0x5a => ch - 0x41, // A-Z => 0-25 // (no-spec-coverage)
                _ => return throw_dont_care(), // throw new Error('Invalid punycode: bad digit character')
            };
            i += digit * w;
            let t = if k <= bias {
                PUNYCODE_TMIN
            } else if k >= bias + PUNYCODE_TMAX {
                PUNYCODE_TMAX
            } else {
                k - bias
            };
            if digit < t {
                break;
            }
            w *= PUNYCODE_BASE - t;
            k += PUNYCODE_BASE;
        }
        let out_len = (output.len() + 1) as f64;
        bias = adapt(i - oldi, out_len, oldi == 0.0);
        n += (i / out_len).floor();
        i %= out_len;
        output.insert(i as usize, n);
        i += 1.0;
    }
    // String.fromCodePoint throws a RangeError for anything that is no code point.
    output
        .into_iter()
        .map(|cp| {
            if cp.fract() != 0.0 || !(0.0..=1_114_111.0).contains(&cp) {
                return throw_dont_care();
            }
            Ok(char::from_u32(cp as u32).unwrap_or(char::REPLACEMENT_CHARACTER))
        })
        .collect()
}
// ------------------------------------------------------------------
// DigitToChar
// ------------------------------------------------------------------
fn digit_to_char(digit: u64) -> char {
    if digit < 26 {
        char::from(digit as u8 + 0x61)
    } else {
        char::from((digit - 26) as u8 + 0x30)
    }
}
// ------------------------------------------------------------------
// Encode
//
// Encodes a Unicode string into its Punycode payload (the part that
// follows the 'xn--' ACE prefix). Used to compute the true A-label
// length of a U-label, since the 63-octet label length limit (RFC
// 5891 §4.2.4) applies to the encoded form, not the code point count.
// ------------------------------------------------------------------
pub fn encode(input: &str) -> String {
    // Extract basic ASCII characters and set initial output array state
    let basic = Pattern::RE_NON_ASCII.regex().replace_all(input, "");
    let basic_length = basic.len() as u64;
    let mut result = String::new();
    if basic_length > 0 {
        result.push_str(&basic);
        result.push('-');
    }
    // Extract unicode codepoints
    let code_points: Vec<u64> = input.chars().map(u64::from).collect();
    let base = PUNYCODE_BASE as u64;
    let (tmin, tmax) = (PUNYCODE_TMIN as u64, PUNYCODE_TMAX as u64);
    let mut n = PUNYCODE_INITIAL_N as u64;
    let mut delta: u64 = 0;
    let mut bias = PUNYCODE_INITIAL_BIAS as u64;
    let mut handled_cp_count = basic_length;
    while handled_cp_count < code_points.len() as u64 {
        let mut m = u64::MAX;
        for &cp in &code_points {
            if cp >= n && cp < m {
                m = cp;
            }
        }
        delta += (m - n) * (handled_cp_count + 1);
        n = m;
        for &cp in &code_points {
            if cp < n {
                delta += 1;
            }
            if cp == n {
                let mut q = delta;
                let mut k = base;
                loop {
                    let t = if k <= bias {
                        tmin
                    } else if k >= bias + tmax {
                        tmax
                    } else {
                        k - bias
                    };
                    if q < t {
                        break;
                    }
                    let digit = t + ((q - t) % (base - t));
                    result.push(digit_to_char(digit));
                    q = (q - t) / (base - t);
                    k += base;
                }
                result.push(digit_to_char(q));
                bias = adapt(
                    delta as f64,
                    (handled_cp_count + 1) as f64,
                    handled_cp_count == basic_length,
                ) as u64;
                delta = 0;
                handled_cp_count += 1;
            }
        }
        delta += 1;
        n += 1;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ace_prefix_ignores_case() {
        assert!(is_ace_prefixed("xn--abc"));
        assert!(is_ace_prefixed("XN--abc"));
        assert!(!is_ace_prefixed("xn-abc"));
    }

    #[test]
    fn decodes_rfc_3492_samples() {
        assert_eq!(decode("mnchen-3ya"), Ok("münchen".to_string()));
        assert_eq!(decode("bcher-kva"), Ok("bücher".to_string()));
        assert_eq!(decode("wgv71a119e"), Ok("日本語".to_string()));
        assert_eq!(
            decode("ihqwcrb4cv8a8dqg056pqjye"),
            Ok("他们为什么不说中文".to_string())
        );
    }

    #[test]
    fn rejects_malformed_payloads() {
        assert_eq!(decode("ü-abc"), Err(DontCare));
        assert_eq!(decode("abc-A"), Err(DontCare));
        assert_eq!(decode("abc-9"), Err(DontCare));
    }

    #[test]
    fn encodes_round_trip() {
        for value in ["münchen", "bücher", "日本語", "他们为什么不说中文", "ab"] {
            assert_eq!(decode(&encode(value)), Ok(value.to_string()), "{value}");
        }
        assert_eq!(encode("münchen"), "mnchen-3ya");
        assert_eq!(encode("日本語"), "wgv71a119e");
    }
}
