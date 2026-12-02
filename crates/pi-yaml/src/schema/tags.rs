//! Port of yaml 2.9.0 dist/schema/tags.js and Schema.js with the tags `YAML.parse` resolves by default: the core
//! schema (dist/schema/common/{map,seq,string,null}.js, dist/schema/core/{bool,int,float}.js) and the known tags of
//! `coreKnownTags` that only an explicit tag selects (dist/schema/yaml-1.1/{binary,merge,omap,pairs,set,timestamp}.js).
//!
//! Not ported: the `json`, `failsafe` and `yaml-1.1` schemas, custom tags, and every tag's `identify`, `createNode`
//! and `stringify`, which only `YAML.stringify` and `doc.createNode` use. A `%YAML 1.1` directive therefore still
//! resolves with the core schema here (frontmatter can't hold one: the directive's `---` line would end it).

use crate::nodes::node::ScalarValue;

/// `tag.default`: `true` for tags plain scalars resolve by test, `Key` for the merge tag (only with the `merge`
/// option, which `YAML.parse` leaves off).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagDefault {
    No,
    Yes,
}

/// What a scalar tag's `resolve` gives: the value and the `minFractionDigits` the float tag sets.
pub struct Resolved {
    pub value: ScalarValue,
    pub min_fraction_digits: usize,
}

impl From<ScalarValue> for Resolved {
    fn from(value: ScalarValue) -> Self {
        Resolved {
            value,
            min_fraction_digits: 0,
        }
    }
}

/// A scalar tag. `resolve` returns `Err(message)` where upstream's throws.
pub struct ScalarTag {
    pub tag: &'static str,
    pub default: TagDefault,
    pub format: Option<&'static str>,
    pub test: Option<fn(&str) -> bool>,
    pub resolve: fn(&str) -> Result<Resolved, String>,
}

/// The collection of a collection tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectionType {
    Map,
    Seq,
}

impl CollectionType {
    pub fn as_str(self) -> &'static str {
        match self {
            CollectionType::Map => "map",
            CollectionType::Seq => "seq",
        }
    }
}

/// A collection tag; its `resolve` lives in compose_collection.rs, which owns the nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollectionTag {
    pub tag: &'static str,
    pub collection: CollectionType,
}

pub const MAP_TAG: &str = "tag:yaml.org,2002:map";
pub const SEQ_TAG: &str = "tag:yaml.org,2002:seq";
pub const STR_TAG: &str = "tag:yaml.org,2002:str";
pub const SET_TAG: &str = "tag:yaml.org,2002:set";
pub const OMAP_TAG: &str = "tag:yaml.org,2002:omap";
pub const PAIRS_TAG: &str = "tag:yaml.org,2002:pairs";

// ------------------------------------------------------------------------------------------------------------
// common/string.js, common/null.js, core/bool.js, core/int.js, core/float.js
// ------------------------------------------------------------------------------------------------------------

pub static STRING: ScalarTag = ScalarTag {
    tag: STR_TAG,
    default: TagDefault::Yes,
    format: None,
    test: None,
    resolve: |str| Ok(ScalarValue::String(str.to_owned()).into()),
};

/// `/^(?:~|[Nn]ull|NULL)?$/`
fn null_test(s: &str) -> bool {
    matches!(s, "" | "~" | "null" | "Null" | "NULL")
}

pub static NULL_TAG: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:null",
    default: TagDefault::Yes,
    format: None,
    test: Some(null_test),
    resolve: |_| Ok(ScalarValue::Null.into()),
};

/// `/^(?:[Tt]rue|TRUE|[Ff]alse|FALSE)$/`
fn bool_test(s: &str) -> bool {
    matches!(s, "true" | "True" | "TRUE" | "false" | "False" | "FALSE")
}

pub static BOOL_TAG: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:bool",
    default: TagDefault::Yes,
    format: None,
    test: Some(bool_test),
    resolve: |str| Ok(ScalarValue::Bool(str.starts_with(['t', 'T'])).into()),
};

fn all_digits(s: &str, radix: u32) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_digit(radix))
}

fn strip_sign(s: &str) -> &str {
    s.strip_prefix(['-', '+']).unwrap_or(s)
}

pub static INT_OCT: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:int",
    default: TagDefault::Yes,
    format: Some("OCT"),
    // /^0o[0-7]+$/
    test: Some(|s| s.strip_prefix("0o").is_some_and(|d| all_digits(d, 8))),
    resolve: |str| Ok(ScalarValue::Number(parse_int_pow2(&str[2..], 3)).into()),
};

pub static INT: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:int",
    default: TagDefault::Yes,
    format: None,
    // /^[-+]?[0-9]+$/
    test: Some(|s| all_digits(strip_sign(s), 10)),
    resolve: |str| Ok(ScalarValue::Number(parse_float(str)).into()),
};

pub static INT_HEX: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:int",
    default: TagDefault::Yes,
    format: Some("HEX"),
    // /^0x[0-9a-fA-F]+$/
    test: Some(|s| s.strip_prefix("0x").is_some_and(|d| all_digits(d, 16))),
    resolve: |str| Ok(ScalarValue::Number(parse_int_pow2(&str[2..], 4)).into()),
};

pub static FLOAT_NAN: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:float",
    default: TagDefault::Yes,
    format: None,
    // /^(?:[-+]?\.(?:inf|Inf|INF)|\.nan|\.NaN|\.NAN)$/
    test: Some(|s| {
        matches!(strip_sign(s), ".inf" | ".Inf" | ".INF") || matches!(s, ".nan" | ".NaN" | ".NAN")
    }),
    resolve: |str| {
        let value = if str.ends_with(['n', 'N']) && str.to_lowercase().ends_with("nan") {
            f64::NAN
        } else if str.starts_with('-') {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        };
        Ok(ScalarValue::Number(value).into())
    },
};

/// `[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)` (with `exp`) or `[-+]?(?:\.[0-9]+|[0-9]+\.[0-9]*)` (without); returns the
/// rest of the string.
fn float_mantissa(s: &str, dot_required: bool) -> Option<&str> {
    let s = strip_sign(s);
    let int_len = s.bytes().take_while(u8::is_ascii_digit).count();
    let rest = &s[int_len..];
    if int_len == 0 {
        let frac = rest.strip_prefix('.')?;
        let n = frac.bytes().take_while(u8::is_ascii_digit).count();
        return (n > 0).then(|| &frac[n..]);
    }
    match rest.strip_prefix('.') {
        Some(frac) => {
            let n = frac.bytes().take_while(u8::is_ascii_digit).count();
            Some(&frac[n..])
        }
        None if dot_required => None,
        None => Some(rest),
    }
}

pub static FLOAT_EXP: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:float",
    default: TagDefault::Yes,
    format: Some("EXP"),
    // /^[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)[eE][-+]?[0-9]+$/
    test: Some(|s| {
        float_mantissa(s, false)
            .and_then(|rest| rest.strip_prefix(['e', 'E']))
            .is_some_and(|exp| all_digits(strip_sign(exp), 10))
    }),
    resolve: |str| Ok(ScalarValue::Number(parse_float(str)).into()),
};

pub static FLOAT: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:float",
    default: TagDefault::Yes,
    format: None,
    // /^[-+]?(?:\.[0-9]+|[0-9]+\.[0-9]*)$/
    test: Some(|s| float_mantissa(s, true).is_some_and(str::is_empty)),
    resolve: |str| {
        let mut min_fraction_digits = 0;
        if let Some(dot) = str.find('.')
            && str.ends_with('0')
        {
            min_fraction_digits = str.len() - dot - 1;
        }
        Ok(Resolved {
            value: ScalarValue::Number(parse_float(str)),
            min_fraction_digits,
        })
    },
};

/// `parseFloat` and `parseInt(str, 10)` of strings the tests above accepted: both round the decimal value once.
fn parse_float(s: &str) -> f64 {
    let t = s.strip_prefix('+').unwrap_or(s);
    let (neg, digits) = match t.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, t),
    };
    // Rust's parser takes "5." and ".5" as JavaScript's does.
    let value: f64 = digits.parse().unwrap_or(f64::NAN);
    if neg { -value } else { value }
}

/// `parseInt(digits, 2 ** bits)` for hex and octal digits: V8 rounds the exact value once, half to even.
fn parse_int_pow2(digits: &str, bits: u32) -> f64 {
    let mut all_bits: Vec<bool> = Vec::with_capacity(digits.len() * bits as usize);
    for c in digits.chars() {
        let d = c.to_digit(1 << bits).unwrap_or(0);
        for i in (0..bits).rev() {
            all_bits.push(d >> i & 1 == 1);
        }
    }
    let first = all_bits.iter().position(|&b| b).unwrap_or(all_bits.len());
    let bits = &all_bits[first..];
    if bits.len() <= 53 {
        return bits.iter().fold(0u64, |acc, &b| acc << 1 | b as u64) as f64;
    }
    let mut mantissa = bits[..53].iter().fold(0u64, |acc, &b| acc << 1 | b as u64);
    let half = bits[53];
    let sticky = bits[54..].iter().any(|&b| b);
    if half && (sticky || mantissa & 1 == 1) {
        mantissa += 1;
    }
    let exp = (bits.len() - 53) as i32;
    mantissa as f64 * 2f64.powi(exp)
}

/// The core schema's scalar tags in schema order (map and seq are collection tags).
pub static CORE_SCALAR_TAGS: [&ScalarTag; 9] = [
    &STRING, &NULL_TAG, &BOOL_TAG, &INT_OCT, &INT, &INT_HEX, &FLOAT_NAN, &FLOAT_EXP, &FLOAT,
];

pub static CORE_COLLECTION_TAGS: [CollectionTag; 2] = [
    CollectionTag {
        tag: MAP_TAG,
        collection: CollectionType::Map,
    },
    CollectionTag {
        tag: SEQ_TAG,
        collection: CollectionType::Seq,
    },
];

// ------------------------------------------------------------------------------------------------------------
// yaml-1.1/binary.js, merge.js, timestamp.js, set.js, omap.js, pairs.js: `coreKnownTags`
// ------------------------------------------------------------------------------------------------------------

pub static BINARY: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:binary",
    default: TagDefault::No,
    format: None,
    test: None,
    resolve: |src| Ok(ScalarValue::Buffer(buffer_from_base64(src)).into()),
};

/// `Buffer.from(src, 'base64')`: Node skips characters outside the base64 and base64url alphabets and stops at the
/// first `=`.
fn buffer_from_base64(src: &str) -> Vec<u8> {
    let mut sextets = Vec::new();
    for c in src.chars() {
        let v = match c {
            'A'..='Z' => c as u32 - 'A' as u32,
            'a'..='z' => c as u32 - 'a' as u32 + 26,
            '0'..='9' => c as u32 - '0' as u32 + 52,
            '+' | '-' => 62,
            '/' | '_' => 63,
            '=' => break,
            _ => continue,
        };
        sextets.push(v);
    }
    let mut out = Vec::with_capacity(sextets.len() * 3 / 4);
    for chunk in sextets.chunks(4) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |acc, (i, v)| acc | v << (18 - 6 * i));
        let bytes = [(n >> 16) as u8, (n >> 8) as u8, n as u8];
        let count = match chunk.len() {
            4 => 3,
            3 => 2,
            2 => 1,
            _ => 0,
        };
        out.extend_from_slice(&bytes[..count]);
    }
    out
}

pub static MERGE: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:merge",
    default: TagDefault::No,
    format: None,
    test: Some(|s| s == "<<"),
    resolve: |_| Ok(ScalarValue::Merge.into()),
};

pub static TIMESTAMP: ScalarTag = ScalarTag {
    tag: "tag:yaml.org,2002:timestamp",
    default: TagDefault::No,
    format: None,
    test: Some(|s| timestamp_match(s).is_some()),
    resolve: |str| {
        let m = timestamp_match(str)
            .ok_or_else(|| "!!timestamp expects a date, starting with yyyy-mm-dd".to_owned())?;
        let num = |s: Option<&str>| s.map_or(0.0, |s| s.parse::<f64>().unwrap_or(f64::NAN));
        let (year, month, day) = (num(Some(m.year)), num(Some(m.month)), num(Some(m.day)));
        let (hour, minute, second) = (num(m.hour), num(m.minute), num(m.second));
        let millisec = match m.fraction {
            // Number((match[7] + '00').substr(1, 3))
            Some(fraction) => {
                let padded: String = format!("{fraction}00").chars().skip(1).take(3).collect();
                padded.parse::<f64>().unwrap_or(0.0)
            }
            None => 0.0,
        };
        let mut date = date_utc(year, month - 1.0, day, hour, minute, second, millisec);
        if let Some(tz) = m.tz
            && tz != "Z"
        {
            let mut d = parse_sexagesimal(tz);
            if d.abs() < 30.0 {
                d *= 60.0;
            }
            date -= 60000.0 * d;
        }
        Ok(ScalarValue::Date(time_clip(date)).into())
    },
};

struct TimestampMatch<'a> {
    year: &'a str,
    month: &'a str,
    day: &'a str,
    hour: Option<&'a str>,
    minute: Option<&'a str>,
    second: Option<&'a str>,
    fraction: Option<&'a str>,
    tz: Option<&'a str>,
}

/// The timestamp regular expression: `^([0-9]{4})-([0-9]{1,2})-([0-9]{1,2})` then optionally
/// `(?:t|T|[ \t]+)([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2}(\.[0-9]+)?)(?:[ \t]*(Z|[-+][012]?[0-9](?::[0-9]{2})?))?`,
/// then `$`.
fn timestamp_match(s: &str) -> Option<TimestampMatch<'_>> {
    struct Cursor<'a> {
        s: &'a str,
        pos: usize,
    }
    impl<'a> Cursor<'a> {
        fn digits(&mut self, min: usize, max: usize) -> Option<&'a str> {
            let n = self.s[self.pos..]
                .bytes()
                .take(max)
                .take_while(u8::is_ascii_digit)
                .count();
            if n < min {
                return None;
            }
            let out = &self.s[self.pos..self.pos + n];
            self.pos += n;
            Some(out)
        }
        fn lit(&mut self, c: u8) -> Option<()> {
            (self.s.as_bytes().get(self.pos) == Some(&c)).then(|| self.pos += 1)
        }
    }
    let mut c = Cursor { s, pos: 0 };
    let year = c.digits(4, 4)?;
    c.lit(b'-')?;
    // [0-9]{1,2} followed by more must still allow backtracking: "2001-1-1" or "2001-12-1".
    let month = c.digits(1, 2)?;
    c.lit(b'-')?;
    let day = c.digits(1, 2)?;
    let mut m = TimestampMatch {
        year,
        month,
        day,
        hour: None,
        minute: None,
        second: None,
        fraction: None,
        tz: None,
    };
    if c.pos == s.len() {
        return Some(m);
    }
    // (?:t|T|[ \t]+)
    let rest = &s[c.pos..];
    if rest.starts_with(['t', 'T']) {
        c.pos += 1;
    } else {
        let n = rest
            .bytes()
            .take_while(|b| *b == b' ' || *b == b'\t')
            .count();
        if n == 0 {
            return None;
        }
        c.pos += n;
    }
    m.hour = Some(c.digits(1, 2)?);
    c.lit(b':')?;
    m.minute = Some(c.digits(1, 2)?);
    c.lit(b':')?;
    let second_start = c.pos;
    c.digits(1, 2)?;
    if c.s[c.pos..].starts_with('.') {
        let frac_start = c.pos;
        c.pos += 1;
        if c.digits(1, usize::MAX).is_some() {
            m.fraction = Some(&s[frac_start..c.pos]);
        } else {
            c.pos = frac_start;
        }
    }
    m.second = Some(&s[second_start..c.pos]);
    if c.pos == s.len() {
        return Some(m);
    }
    // (?:[ \t]*(Z|[-+][012]?[0-9](?::[0-9]{2})?))?$
    let n = s[c.pos..]
        .bytes()
        .take_while(|b| *b == b' ' || *b == b'\t')
        .count();
    c.pos += n;
    let tz_start = c.pos;
    let rest = &s[c.pos..];
    if rest == "Z" {
        m.tz = Some("Z");
        return Some(m);
    }
    let sign = rest.bytes().next()?;
    if sign != b'-' && sign != b'+' {
        return None;
    }
    c.pos += 1;
    // [012]?[0-9]: one or two digits, the first of two being 0 to 2.
    let digits = c.s[c.pos..]
        .bytes()
        .take(2)
        .take_while(u8::is_ascii_digit)
        .count();
    let two = digits == 2 && matches!(s.as_bytes()[c.pos], b'0'..=b'2');
    let tail_ok = |pos: usize| -> bool {
        let tail = &s[pos..];
        tail.is_empty() || (tail.len() == 3 && tail.starts_with(':') && all_digits(&tail[1..], 10))
    };
    if !(two && tail_ok(c.pos + 2) || digits >= 1 && tail_ok(c.pos + 1)) {
        return None;
    }
    m.tz = Some(&s[tz_start..]);
    Some(m)
}

/// `parseSexagesimal(str, false)` of timestamp.js.
fn parse_sexagesimal(s: &str) -> f64 {
    let sign = s.chars().next();
    let parts = if matches!(sign, Some('-' | '+')) {
        &s[1..]
    } else {
        s
    };
    let res = parts
        .replace('_', "")
        .split(':')
        .fold(0.0, |res, p| res * 60.0 + pi_js::string_to_number(p));
    if sign == Some('-') { -res } else { res }
}

/// `Date.UTC(year, month, day, h, min, s, ms)` (MakeDay, MakeTime and MakeDate, without TimeClip).
fn date_utc(year: f64, month: f64, day: f64, h: f64, min: f64, s: f64, ms: f64) -> f64 {
    let all = [year, month, day, h, min, s, ms];
    if all.iter().any(|v| !v.is_finite()) {
        return f64::NAN;
    }
    let [mut year, month, day, h, min, s, ms] = all.map(f64::trunc);
    if (0.0..=99.0).contains(&year) {
        year += 1900.0;
    }
    let ym = year + (month / 12.0).floor();
    let mn = month.rem_euclid(12.0);
    if ym.abs() > 400_000.0 {
        return f64::NAN;
    }
    let days = crate::value::days_from_civil(ym as i64, mn as i64 + 1, 1) as f64 + day - 1.0;
    days * 86_400_000.0 + h * 3_600_000.0 + min * 60_000.0 + s * 1000.0 + ms
}

fn time_clip(t: f64) -> f64 {
    if !t.is_finite() || t.abs() > 8.64e15 {
        f64::NAN
    } else {
        t.trunc() + 0.0
    }
}

/// `coreKnownTags`: the scalar ones.
pub static KNOWN_SCALAR_TAGS: [&ScalarTag; 3] = [&BINARY, &MERGE, &TIMESTAMP];

/// `coreKnownTags`: the collection ones.
pub static KNOWN_COLLECTION_TAGS: [CollectionTag; 3] = [
    CollectionTag {
        tag: OMAP_TAG,
        collection: CollectionType::Seq,
    },
    CollectionTag {
        tag: PAIRS_TAG,
        collection: CollectionType::Seq,
    },
    CollectionTag {
        tag: SET_TAG,
        collection: CollectionType::Map,
    },
];

/// `schema.knownTags[tagName]`, as either kind.
pub enum KnownTag {
    Scalar(&'static ScalarTag),
    Collection(CollectionTag),
}

pub fn known_tag(name: &str) -> Option<KnownTag> {
    if let Some(tag) = KNOWN_SCALAR_TAGS.iter().find(|tag| tag.tag == name) {
        return Some(KnownTag::Scalar(tag));
    }
    KNOWN_COLLECTION_TAGS
        .iter()
        .find(|tag| tag.tag == name)
        .map(|tag| KnownTag::Collection(*tag))
}
