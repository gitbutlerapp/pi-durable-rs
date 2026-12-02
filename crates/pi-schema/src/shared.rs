//! Port of packages/schema/src/shared.ts at upstream 0b251093e.
//!
//! Regular expressions shared across all compiled schemas while one still uses them: tool schemas repeat a few
//! patterns many times, and a compiled regex is large. The cache holds its values weakly and drops an entry once its
//! regex is dropped, so it keeps nothing alive.
//!
//! Deviations: the regex engine is `regress`, which implements ECMAScript regular expressions. Upstream's `WeakRef`
//! and `FinalizationRegistry` become `Weak` and the `Drop` of `SharedRegex`. An invalid pattern is an error
//! (`InvalidRegex`) where upstream's `RegExp` constructor throws a SyntaxError. Its message is V8's: `v8_reason` maps
//! regress's reason to the text V8 gives for the same pattern, for the errors both engines report; a reason with no
//! V8 counterpart (regress's own nesting and size limits) keeps regress's text.
//!
//! Rust-only: `js_keys` and `js_entries` enumerate a JSON object in JavaScript's own-key order. Every walk over a schema
//! or value object where upstream calls `Object.keys`, `Object.entries` or for...in uses them, since the order shows:
//! in the order of errors, the first discriminating key of a union, the order coercion applies patterns in, the first
//! compile error, and which of two subschemas with one `$id` the resolver keeps.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, Weak};

use pi_js::array_index;
use serde_json::{Map, Value};

/// The members of `map` in JavaScript's own-key order (`OrdinaryOwnPropertyKeys`): array-index keys first, ascending,
/// then the other keys in insertion order. A `serde_json` map keeps the order its keys were inserted or parsed in,
/// where `JSON.parse` and object literals in JavaScript put index keys first. It copies nothing for a map without an
/// index key, as the checks walk every object they validate.
pub fn js_entries(map: &Map<String, Value>) -> JsEntries<'_> {
    if map.keys().any(|key| array_index(key).is_some()) {
        let mut entries: Vec<(&String, &Value)> = map.iter().collect();
        js_order(&mut entries);
        JsEntries::Sorted(entries.into_iter())
    } else {
        JsEntries::Insertion(map.iter())
    }
}

/// The keys of `map` in JavaScript's own-key order, as `js_entries` gives them.
pub fn js_keys(map: &Map<String, Value>) -> impl Iterator<Item = &String> {
    js_entries(map).map(|(key, _)| key)
}

/// The iterator `js_entries` returns.
pub enum JsEntries<'a> {
    /// No key is an array index, so insertion order is JavaScript's order.
    Insertion(serde_json::map::Iter<'a>),
    Sorted(std::vec::IntoIter<(&'a String, &'a Value)>),
}

impl<'a> Iterator for JsEntries<'a> {
    type Item = (&'a String, &'a Value);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            JsEntries::Insertion(entries) => entries.next(),
            JsEntries::Sorted(entries) => entries.next(),
        }
    }
}

/// Sorts `entries` into JavaScript's own-key order, keeping the order of keys that are no array index.
pub fn js_order<K: AsRef<str>, V>(entries: &mut [(K, V)]) {
    if entries
        .iter()
        .any(|(key, _)| array_index(key.as_ref()).is_some())
    {
        entries.sort_by_key(|(key, _)| array_index(key.as_ref()).map_or(u64::MAX, u64::from));
    }
}

/// A compiled `pattern`, shared by source.
pub struct SharedRegex {
    source: String,
    re: regress::Regex,
}

impl SharedRegex {
    /// Whether the regex matches somewhere in `s`, as `RegExp.prototype.test` without the `g` flag.
    pub fn test(&self, s: &str) -> bool {
        self.re.find(s).is_some()
    }

    /// The pattern's source.
    pub fn source(&self) -> &str {
        &self.source
    }
}

impl std::fmt::Debug for SharedRegex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "/{}/", self.source)
    }
}

/// A `pattern` that is no valid regular expression, with or without the `u` flag.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Invalid regular expression: /{pattern}/: {reason}")]
pub struct InvalidRegex {
    pub pattern: String,
    pub reason: String,
}

/// The regular expression of a `pattern` source, shared by source. Patterns are ECMAScript regular expressions with
/// the `u` flag; a source that is invalid with it (some older schemas escape characters `u` rejects) compiles
/// without it.
pub fn shared_regex(source: &str) -> Result<Arc<SharedRegex>, InvalidRegex> {
    let hit = REGEXES
        .lock()
        .expect("regex cache")
        .get(source)
        .and_then(Weak::upgrade);
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let re = match regress::Regex::with_flags(source, "u") {
        Ok(re) => re,
        Err(_) => regress::Regex::with_flags(source, "").map_err(|error| InvalidRegex {
            pattern: source.to_string(),
            reason: v8_reason(source, &error.text),
        })?,
    };
    let shared = Arc::new(SharedRegex {
        source: source.to_string(),
        re,
    });
    REGEXES
        .lock()
        .expect("regex cache")
        .insert(source.to_string(), Arc::downgrade(&shared));
    Ok(shared)
}

static REGEXES: LazyLock<Mutex<HashMap<String, Weak<SharedRegex>>>> =
    LazyLock::new(Default::default);

// The FinalizationRegistry's cleanup: the entry goes once its regex is gone, unless another took its place.
//
// It reads the entry's strong count instead of upgrading it: an upgraded `Arc` dropped here, while the lock is held,
// could be the last one of the regex that replaced this one, whose own `Drop` would then lock again and deadlock.
impl Drop for SharedRegex {
    fn drop(&mut self) {
        let mut regexes = REGEXES.lock().expect("regex cache");
        if regexes
            .get(&self.source)
            .is_some_and(|entry| entry.strong_count() == 0)
        {
            regexes.remove(&self.source);
        }
    }
}

/// The reason V8 gives for an invalid `pattern` (compiled without flags), from the reason regress gives.
///
/// Some regress reasons stand for several V8 ones (an unbalanced parenthesis is an unterminated group or an unmatched
/// `)`), which `PatternScan` tells apart.
fn v8_reason(pattern: &str, regress: &str) -> String {
    let reason = match regress {
        "Unbalanced parenthesis" if PatternScan::new(pattern).unmatched_close => "Unmatched ')'",
        "Unbalanced parenthesis" => "Unterminated group",
        "Unbalanced bracket" => "Unterminated character class",
        "Invalid atom character" | "Invalid braced quantifier" => "Nothing to repeat",
        "Quantifier not allowed here" if PatternScan::new(pattern).quantified_lookbehind => {
            "Invalid quantifier"
        }
        "Quantifier not allowed here" => "Nothing to repeat",
        "Invalid quantifier" => "numbers out of order in {} quantifier",
        "Incomplete escape" => "\\ at end of pattern",
        "Invalid group modifier" => PatternScan::new(pattern).modifier_reason(),
        "Invalid token at named capture group identifier" => {
            PatternScan::new(pattern).group_name_reason()
        }
        "Invalid named backreference syntax" => PatternScan::new(pattern).named_reference_reason(),
        "Duplicate capture group name" => "Duplicate capture group name",
        _ if regress.starts_with("Range values reversed") => {
            "Range out of order in character class"
        }
        _ if regress.starts_with("Backreference to invalid named capture group") => {
            "Invalid named capture referenced"
        }
        _ => regress,
    };
    reason.to_string()
}

/// Where a pattern's groups and named references are, outside character classes and escapes.
struct PatternScan {
    chars: Vec<char>,
    /// The index of every `(?` that opens a group.
    special_groups: Vec<usize>,
    /// The index of the `k` of every `\k`.
    named_references: Vec<usize>,
    /// A `)` closes no group.
    unmatched_close: bool,
    /// A quantifier follows a lookbehind.
    quantified_lookbehind: bool,
}

impl PatternScan {
    fn new(pattern: &str) -> Self {
        let chars: Vec<char> = pattern.chars().collect();
        let mut scan = PatternScan {
            chars: Vec::new(),
            special_groups: Vec::new(),
            named_references: Vec::new(),
            unmatched_close: false,
            quantified_lookbehind: false,
        };
        // Per open group, whether it is a lookbehind.
        let mut open: Vec<bool> = Vec::new();
        let mut in_class = false;
        let mut i = 0;
        while i < chars.len() {
            match chars[i] {
                '\\' => {
                    if !in_class && chars.get(i + 1) == Some(&'k') {
                        scan.named_references.push(i + 1);
                    }
                    i += 1;
                }
                ']' if in_class => in_class = false,
                _ if in_class => {}
                '[' => in_class = true,
                '(' => {
                    if chars.get(i + 1) == Some(&'?') {
                        scan.special_groups.push(i);
                    }
                    let rest: String = chars[i..chars.len().min(i + 4)].iter().collect();
                    open.push(rest == "(?<=" || rest == "(?<!");
                }
                ')' => match open.pop() {
                    None => {
                        scan.unmatched_close = true;
                        break;
                    }
                    Some(lookbehind) => {
                        let quantifier = matches!(chars.get(i + 1), Some('*' | '+' | '?'))
                            || (chars.get(i + 1) == Some(&'{')
                                && chars.get(i + 2).is_some_and(char::is_ascii_digit));
                        scan.quantified_lookbehind |= lookbehind && quantifier;
                    }
                },
                _ => {}
            }
            i += 1;
        }
        scan.chars = chars;
        scan
    }

    /// The text after index `i`.
    fn after(&self, i: usize) -> &[char] {
        self.chars.get(i + 1..).unwrap_or(&[])
    }

    /// V8's reason for the first `(?` group that is no lookaround, named or non-capturing group and no valid group
    /// with modifiers, such as `(?i:a)`.
    fn modifier_reason(&self) -> &'static str {
        for &i in &self.special_groups {
            let rest = &self.after(i)[1..];
            if matches!(rest.first(), Some(':' | '=' | '!' | '<')) {
                continue;
            }
            let flags: Vec<char> = rest
                .iter()
                .copied()
                .take_while(|c| matches!(c, 'i' | 'm' | 's' | '-'))
                .collect();
            if rest.get(flags.len()) != Some(&':') {
                return "Invalid group";
            }
            let letters: Vec<char> = flags.iter().copied().filter(|c| *c != '-').collect();
            let dashes = flags.len() - letters.len();
            if dashes > 1 {
                return "Multiple dashes in flag group";
            }
            if letters
                .iter()
                .enumerate()
                .any(|(n, c)| letters[..n].contains(c))
            {
                return "Repeated flag in flag group";
            }
            if letters.is_empty() {
                return "Invalid flag group";
            }
        }
        "Invalid group"
    }

    /// V8's reason for the first `(?` that opens no valid group: a bad name after `(?<`, or nothing after `(?`.
    fn group_name_reason(&self) -> &'static str {
        for &i in &self.special_groups {
            let rest = &self.after(i)[1..];
            match rest.first() {
                None => return "Invalid group",
                Some('<')
                    if !matches!(rest.get(1), Some('=' | '!')) && !valid_group_name(&rest[1..]) =>
                {
                    return "Invalid capture group name";
                }
                _ => {}
            }
        }
        "Invalid capture group name"
    }

    /// V8's reason for the first `\k` with no well-formed `<name>` after it.
    fn named_reference_reason(&self) -> &'static str {
        for &i in &self.named_references {
            let rest = self.after(i);
            match rest.first() {
                Some('<') if valid_group_name(&rest[1..]) => {}
                Some('<') => return "Invalid capture group name",
                _ => return "Invalid named reference",
            }
        }
        "Invalid named reference"
    }
}

/// Whether `rest` starts with a group name and its closing `>`: an identifier start (a letter, `$`, `_`) followed by
/// identifier parts.
fn valid_group_name(rest: &[char]) -> bool {
    let Some(end) = rest.iter().position(|c| *c == '>') else {
        return false;
    };
    let name = &rest[..end];
    name.first()
        .is_some_and(|c| c.is_alphabetic() || matches!(c, '$' | '_'))
        && name
            .iter()
            .all(|c| c.is_alphanumeric() || matches!(c, '$' | '_' | '\u{200c}' | '\u{200d}'))
}

/// The number of cached regular expressions (for tests).
pub fn shared_regex_count() -> usize {
    REGEXES.lock().expect("regex cache").len()
}

/// The number of cached regular expressions whose source starts with `prefix` (for tests, which run in parallel in
/// one process, so the total count also moves with other tests' schemas).
pub fn shared_regex_count_with_prefix(prefix: &str) -> usize {
    REGEXES
        .lock()
        .expect("regex cache")
        .keys()
        .filter(|k| k.starts_with(prefix))
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_invalid_pattern_s_error_is_v8_s() {
        // Each message is what `new RegExp(pattern)` throws in Node 24 (V8) for the pattern.
        let cases = [
            ("(", "Unterminated group"),
            ("((a)", "Unterminated group"),
            ("(?!a", "Unterminated group"),
            (")", "Unmatched ')'"),
            ("a)(", "Unmatched ')'"),
            ("[a", "Unterminated character class"),
            ("*", "Nothing to repeat"),
            ("a**", "Nothing to repeat"),
            ("{1}", "Nothing to repeat"),
            ("a{1,2}{3}", "Nothing to repeat"),
            ("^*", "Nothing to repeat"),
            ("(?<=a)*", "Invalid quantifier"),
            ("(?<!a){2}", "Invalid quantifier"),
            ("a{2,1}", "numbers out of order in {} quantifier"),
            ("[z-a]", "Range out of order in character class"),
            ("a\\", "\\ at end of pattern"),
            ("(?x)", "Invalid group"),
            ("(?i)", "Invalid group"),
            ("(?)", "Invalid group"),
            ("(?", "Invalid group"),
            ("(?-:a)", "Invalid flag group"),
            ("(?i-m-s:a)", "Multiple dashes in flag group"),
            ("(?im-i:a)", "Repeated flag in flag group"),
            ("(?<a", "Invalid capture group name"),
            ("(?<1a>x)", "Invalid capture group name"),
            ("(?<a>x)(?<a>y)", "Duplicate capture group name"),
            ("(?<a>x)\\k<b>", "Invalid named capture referenced"),
            ("(?<a>x)\\k", "Invalid named reference"),
            ("(?<a>.)\\k<a", "Invalid capture group name"),
        ];
        for (pattern, reason) in cases {
            let error = shared_regex(pattern).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("Invalid regular expression: /{pattern}/: {reason}")
            );
        }
    }
}
