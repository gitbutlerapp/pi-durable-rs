//! Port of packages/ai/test/streaming-json.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Text is split into pieces at UTF-16 positions as upstream splits it, except that a piece never ends between the
//!   two halves of a surrogate pair: a Rust string can't hold half a pair, so such a piece takes the whole pair.
//! - Strings the reference reads are UTF-16 code units turned into a string with `String::from_utf16_lossy`, so a lone
//!   surrogate is U+FFFD on both sides (see streaming_json.rs).
//! - `JSON.parse` is `json_parse()`, which reads numbers as `serde_json` does, like the parser; documents it rejects and
//!   V8 accepts (lone surrogate escapes, nesting deeper than 128) are checked as rejected ones.
//! - `allocatedBytes()` of upstream's test/memory-helpers.ts, which has no task, is a counting global allocator below
//!   that counts the bytes the current thread allocates. `WeakRef` and garbage collection are `Weak` and drop.
//! - Prototype checks of the `__proto__` case are JavaScript only; the case checks the own `__proto__` member.
//! - Snapshots are `SharedJson`; the cases compare them as `serde_json::Value`s (`value_of`).
//! - `shows_partial_arguments_on_the_same_deltas_as_upstream_for_a_large_open_string` is not an upstream case: it
//!   checks the preview's cadence against a run recorded from upstream.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::{Arc, LazyLock};

use base64::Engine as _;
use regex::Regex;
use serde_json::{Map, Value, json};

use pi_ai::utils::json_parse::{json_parse, parse_streaming_json, parse_tool_call_arguments};
use pi_ai::utils::streaming_json::{
    JsonChange, JsonPathSegment, SharedJson, StreamingJsonParser, ToolCallArgumentsStream,
    shared_object_value,
};

// #9265: streamed tool-call arguments were re-parsed in full on every delta.

/// Seeded random numbers, so every run checks the same documents. The multiplication is a JavaScript number's, so the
/// sequence is upstream's.
struct Random {
    state: f64,
}

impl Random {
    fn next(&mut self) -> f64 {
        let product = self.state * 1103515245.0 + 12345.0;
        // `& 0x7fffffff` on a double: ToInt32, then the mask.
        let int = product.rem_euclid(4294967296.0) as u64 as u32;
        self.state = f64::from(int & 0x7fff_ffff);
        self.state / f64::from(0x7fff_ffff)
    }
}

fn random(seed: u32) -> Random {
    Random {
        state: f64::from(seed),
    }
}

fn pick<'a, T>(rand: &mut Random, items: &'a [T]) -> &'a T {
    &items[(rand.next() * items.len() as f64).floor() as usize]
}

const STRING_PIECES: &[&str] = &[
    "a", "b", "x y", " ", "\n", "\t", "\\", "\"", "/", "é", "😀", "\u{0001}", "\u{001f}",
    "\u{2028}", "{", "]", ",",
];

fn random_string(rand: &mut Random) -> String {
    let mut text = String::new();
    let length = (rand.next() * 6.0).floor() as usize;
    for _ in 0..length {
        text.push_str(pick(rand, STRING_PIECES));
    }
    text
}

fn number(value: f64) -> Value {
    Value::from(value)
}

fn random_scalar(rand: &mut Random) -> Value {
    match (rand.next() * 10.0).floor() as usize {
        0 => Value::String(random_string(rand)),
        1 => number((rand.next() * 2000.0).floor() - 1000.0),
        2 => number(rand.next() * 100.0),
        3 => number(1e21),
        4 => number(-5e-8),
        5 => number(-0.0),
        6 => number(0.0),
        7 => Value::Bool(true),
        8 => Value::Bool(false),
        _ => Value::Null,
    }
}

fn random_value(rand: &mut Random, depth: usize) -> Value {
    let roll = rand.next();
    if depth > 3 || roll < 0.3 {
        return random_scalar(rand);
    }
    if roll < 0.65 {
        let mut members = Map::new();
        let count = (rand.next() * 4.0).floor() as usize;
        for _ in 0..count {
            let key = random_string(rand);
            let value = random_value(rand, depth + 1);
            members.insert(key, value);
        }
        return Value::Object(members);
    }
    let length = (rand.next() * 4.0).floor() as usize;
    Value::Array((0..length).map(|_| random_value(rand, depth + 1)).collect())
}

/// JSON text of `value`, with random insignificant whitespace when `spaced`.
fn render(value: &Value, rand: &mut Random, spaced: bool) -> String {
    fn space(rand: &mut Random, spaced: bool) -> String {
        if spaced {
            (*pick(rand, &["", "", " ", "\n  ", "\t", "\r\n"])).to_owned()
        } else {
            String::new()
        }
    }
    match value {
        Value::Array(elements) => {
            let open = space(rand, spaced);
            let items: Vec<String> = elements
                .iter()
                .map(|item| render(item, rand, spaced))
                .collect();
            let separator = format!("{},{}", space(rand, spaced), space(rand, spaced));
            let close = space(rand, spaced);
            format!("[{open}{}{close}]", items.join(&separator))
        }
        Value::Object(members) => {
            let items: Vec<String> = members
                .iter()
                .map(|(key, item)| {
                    let key = pi_js::stringify(&Value::String(key.clone()));
                    let before = space(rand, spaced);
                    let after = space(rand, spaced);
                    format!("{key}{before}:{after}{}", render(item, rand, spaced))
                })
                .collect();
            let open = space(rand, spaced);
            let separator = format!("{},{}", space(rand, spaced), space(rand, spaced));
            let close = space(rand, spaced);
            format!("{{{open}{}{close}}}", items.join(&separator))
        }
        // JSON.stringify(-0) is "0"; keep the sign so the text parses back to the same value.
        Value::Number(n) if n.as_f64().is_some_and(|n| n == 0.0 && n.is_sign_negative()) => {
            "-0".to_owned()
        }
        _ => pi_js::stringify(value),
    }
}

fn random_documents(seed: u32, count: usize, spaced: bool) -> Vec<String> {
    let mut rand = random(seed);
    (0..count)
        .map(|_| {
            let value = if rand.next() < 0.8 {
                let path = random_string(&mut rand);
                let args = random_value(&mut rand, 0);
                json!({ "path": path, "args": args })
            } else {
                random_value(&mut rand, 0)
            };
            render(&value, &mut rand, spaced)
        })
        .collect()
}

/// Reference for `StreamingJsonParser` on a prefix of valid JSON (strings may also hold raw control characters and
/// invalid escapes): a plain recursive-descent reading of the whole prefix that follows the documented rules. It is
/// written independently of the incremental parser so the two check each other.
fn reference_snapshot(text: &str) -> Option<Value> {
    reference_snapshot_with(text, true)
}

/// `referenceSnapshot(text, { pendingScalars })`: whether the reference shows unterminated numbers and literals, as
/// snapshots do; changes leave them out.
fn reference_snapshot_with(text: &str, pending_scalars: bool) -> Option<Value> {
    let reference = Reference {
        text: text.chars().collect(),
        pending_scalars,
    };
    let start = reference.skip_space(0);
    reference.read_value(start).map(|read| read.value)
}

struct Read {
    value: Value,
    complete: bool,
    end: usize,
}

struct Reference {
    text: Vec<char>,
    pending_scalars: bool,
}

static NUMBER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$").unwrap());
static NUMBER_WITHOUT_EXPONENT_DIGITS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(-?(?:0|[1-9]\d*)(?:\.\d+)?)[eE][+-]?$").unwrap());

const SPACE: &[char] = &[' ', '\t', '\n', '\r'];

fn simple(char: char) -> Option<char> {
    Some(match char {
        '"' => '"',
        '\\' => '\\',
        '/' => '/',
        'b' => '\u{8}',
        'f' => '\u{c}',
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        _ => return None,
    })
}

impl Reference {
    fn len(&self) -> usize {
        self.text.len()
    }

    fn skip_space(&self, start: usize) -> usize {
        let mut index = start;
        while index < self.len() && SPACE.contains(&self.text[index]) {
            index += 1;
        }
        index
    }

    fn read_value(&self, start: usize) -> Option<Read> {
        if start >= self.len() {
            return None;
        }
        match self.text[start] {
            '"' => Some(self.read_string(start)),
            '{' => Some(self.read_object(start)),
            '[' => Some(self.read_array(start)),
            _ => self.read_scalar(start),
        }
    }

    fn read_string(&self, start: usize) -> Read {
        let mut value: Vec<u16> = Vec::new();
        let string = |value: &[u16]| Value::String(String::from_utf16_lossy(value));
        let push = |value: &mut Vec<u16>, char: char| {
            let mut buffer = [0; 2];
            value.extend_from_slice(char.encode_utf16(&mut buffer));
        };
        let mut index = start + 1;
        while index < self.len() {
            let char = self.text[index];
            if char == '"' {
                return Read {
                    value: string(&value),
                    complete: true,
                    end: index + 1,
                };
            }
            if char != '\\' {
                push(&mut value, char);
                index += 1;
                continue;
            }
            let Some(&next) = self.text.get(index + 1) else {
                return Read {
                    value: string(&value),
                    complete: false,
                    end: self.len(),
                };
            };
            if let Some(decoded) = simple(next) {
                push(&mut value, decoded);
                index += 2;
                continue;
            }
            if next == 'u' {
                let mut end = index + 2;
                while end < index + 6 && end < self.len() && self.text[end].is_ascii_hexdigit() {
                    end += 1;
                }
                if end == index + 6 {
                    let hex: String = self.text[index + 2..end].iter().collect();
                    value.push(u16::from_str_radix(&hex, 16).unwrap());
                    index = end;
                    continue;
                }
                if end == self.len() {
                    return Read {
                        value: string(&value),
                        complete: false,
                        end,
                    };
                }
                // Not four hex digits: the escape stays literal and the next character is read normally.
                for &char in &self.text[index..end] {
                    push(&mut value, char);
                }
                index = end;
                continue;
            }
            // Invalid escape: the backslash stays literal and the next character is read normally.
            push(&mut value, '\\');
            index += 1;
        }
        Read {
            value: string(&value),
            complete: false,
            end: self.len(),
        }
    }

    fn read_object(&self, start: usize) -> Read {
        let mut members = Map::new();
        let partial = |members: Map<String, Value>| Read {
            value: Value::Object(members),
            complete: false,
            end: self.len(),
        };
        let complete = |members: Map<String, Value>, end: usize| Read {
            value: Value::Object(members),
            complete: true,
            end,
        };
        let mut index = self.skip_space(start + 1);
        if index >= self.len() {
            return partial(members);
        }
        if self.text[index] == '}' {
            return complete(members, index + 1);
        }
        loop {
            assert_eq!(
                self.text[index],
                '"',
                "reference reads valid JSON only: {:?}",
                self.text.iter().collect::<String>()
            );
            let key = self.read_string(index);
            if !key.complete {
                return partial(members);
            }
            index = self.skip_space(key.end);
            if index >= self.len() {
                return partial(members);
            }
            index = self.skip_space(index + 1);
            let Some(member) = self.read_value(index) else {
                return partial(members);
            };
            let Value::String(key) = key.value else {
                unreachable!()
            };
            members.insert(key, member.value);
            if !member.complete {
                return partial(members);
            }
            index = self.skip_space(member.end);
            if index >= self.len() {
                return partial(members);
            }
            if self.text[index] == '}' {
                return complete(members, index + 1);
            }
            index = self.skip_space(index + 1);
            if index >= self.len() {
                return partial(members);
            }
        }
    }

    fn read_array(&self, start: usize) -> Read {
        let mut elements = Vec::new();
        let partial = |elements: Vec<Value>| Read {
            value: Value::Array(elements),
            complete: false,
            end: self.len(),
        };
        let mut index = self.skip_space(start + 1);
        if index >= self.len() {
            return partial(elements);
        }
        if self.text[index] == ']' {
            return Read {
                value: Value::Array(elements),
                complete: true,
                end: index + 1,
            };
        }
        loop {
            let Some(element) = self.read_value(index) else {
                return partial(elements);
            };
            elements.push(element.value);
            if !element.complete {
                return partial(elements);
            }
            index = self.skip_space(element.end);
            if index >= self.len() {
                return partial(elements);
            }
            if self.text[index] == ']' {
                return Read {
                    value: Value::Array(elements),
                    complete: true,
                    end: index + 1,
                };
            }
            index = self.skip_space(index + 1);
            if index >= self.len() {
                return partial(elements);
            }
        }
    }

    fn read_scalar(&self, start: usize) -> Option<Read> {
        let mut end = start;
        while end < self.len() && !" \t\n\r,:{}[]\"".contains(self.text[end]) {
            end += 1;
        }
        let token: String = self.text[start..end].iter().collect();
        if end < self.len() {
            return Some(Read {
                value: json_parse(&token).unwrap(),
                complete: true,
                end,
            });
        }
        if !self.pending_scalars {
            return None;
        }
        // At the end of the text: a literal prefix, a number, or a number whose exponent has no digits yet.
        for (literal, value) in [
            ("true", json!(true)),
            ("false", json!(false)),
            ("null", Value::Null),
        ] {
            if literal.starts_with(&token) {
                return Some(Read {
                    value,
                    complete: false,
                    end,
                });
            }
        }
        if NUMBER.is_match(&token) {
            return Some(Read {
                value: json_parse(&token).unwrap(),
                complete: false,
                end,
            });
        }
        let mantissa = NUMBER_WITHOUT_EXPONENT_DIGITS.captures(&token)?;
        Some(Read {
            value: json_parse(&mantissa[1]).unwrap(),
            complete: false,
            end,
        })
    }
}

/// A piece size: a fixed number of UTF-16 code units, or random from 1 to 12.
enum ChunkSize {
    Fixed(usize),
    Random(Random),
}

impl ChunkSize {
    fn next(&mut self) -> usize {
        match self {
            Self::Fixed(size) => *size,
            Self::Random(rand) => 1 + (rand.next() * 12.0).floor() as usize,
        }
    }
}

/// Split `text` into pieces of `size` UTF-16 code units; a piece that would end inside a surrogate pair takes the
/// whole pair.
fn pieces(text: &str, mut size: ChunkSize) -> Vec<&str> {
    let mut pieces = Vec::new();
    let mut start = 0;
    let mut chars = text.char_indices().peekable();
    while start < text.len() {
        let wanted = size.next();
        let mut units = 0;
        let mut end = start;
        while units < wanted {
            let Some((index, char)) = chars.next() else {
                break;
            };
            units += char.len_utf16();
            end = index + char.len_utf8();
        }
        pieces.push(&text[start..end]);
        start = end;
    }
    pieces
}

struct Step {
    read: String,
    snapshot: Option<Value>,
}

/// Feed `text` in pieces; returns the snapshot after each piece and the text read by then.
fn stream(text: &str, size: ChunkSize) -> Vec<Step> {
    let mut parser = StreamingJsonParser::new();
    let mut steps = Vec::new();
    let mut read = String::new();
    for piece in pieces(text, size) {
        parser.append(piece);
        read.push_str(piece);
        steps.push(Step {
            read: read.clone(),
            snapshot: value_of(parser.snapshot()),
        });
    }
    steps
}

/// A snapshot as a `serde_json::Value`, to compare with expected values.
fn value_of(snapshot: Option<&SharedJson>) -> Option<Value> {
    snapshot.map(SharedJson::to_value)
}

fn final_snapshot(text: &str) -> Option<Value> {
    final_snapshot_by(text, text.len().max(1))
}

fn final_snapshot_by(text: &str, size: usize) -> Option<Value> {
    stream(text, ChunkSize::Fixed(size))
        .pop()
        .and_then(|step| step.snapshot)
}

#[derive(Clone, Copy, Debug)]
enum Chunk {
    Size(usize),
    Random,
}

const CHUNK_SIZES: [Chunk; 5] = [
    Chunk::Size(1),
    Chunk::Size(2),
    Chunk::Size(3),
    Chunk::Size(7),
    Chunk::Random,
];

fn chunk_size(chunk: Chunk, text: &str) -> ChunkSize {
    match chunk {
        Chunk::Size(size) => ChunkSize::Fixed(size),
        Chunk::Random => ChunkSize::Random(random(read32(text))),
    }
}

/// A stable seed from the text, so random chunk sizes differ per document.
fn read32(text: &str) -> u32 {
    let mut hash: i32 = 7;
    for unit in text.encode_utf16() {
        hash = hash.wrapping_mul(31).wrapping_add(i32::from(unit));
    }
    hash.unsigned_abs() + 1
}

fn label(text: &str) -> String {
    pi_js::stringify(&Value::String(text.to_owned()))
}

/// JavaScript's `\s` at the end of the text.
fn ends_with_space(text: &str) -> bool {
    text.chars()
        .last()
        .is_some_and(|char| char.is_whitespace() || char == '\u{feff}')
}

mod streamingjsonparser_differential_fuzzing {
    use super::*;

    #[test]
    fn matches_the_reference_after_every_piece_at_every_chunk_size_with_insignificant_whitespace() {
        for text in random_documents(1, 250, true) {
            for size in CHUNK_SIZES {
                for Step { read, snapshot } in stream(&text, chunk_size(size, &text)) {
                    assert_eq!(
                        snapshot,
                        reference_snapshot(&read),
                        "{} (chunk size {size:?})",
                        label(&read)
                    );
                }
            }
        }
    }

    #[test]
    fn matches_today_s_parsestreamingjson_at_every_prefix_of_compact_documents() {
        for text in random_documents(2, 400, false) {
            for Step { read, snapshot } in stream(&text, ChunkSize::Fixed(1)) {
                // Documented differences: parseStreamingJson trims trailing whitespace, and shows an unfinished root
                // `null` as {}.
                if ends_with_space(&read) {
                    continue;
                }
                let expected = parse_streaming_json(Some(&read));
                if snapshot == Some(Value::Null) && "null".starts_with(read.as_str()) {
                    continue;
                }
                assert_eq!(
                    snapshot.unwrap_or_else(|| json!({})),
                    expected,
                    "{}",
                    label(&read)
                );
            }
        }
    }

    #[test]
    fn reads_complete_documents_exactly_like_json_parse() {
        let documents = random_documents(3, 300, true)
            .into_iter()
            .chain(random_documents(4, 300, false));
        for text in documents {
            let expected = json_parse(&text).unwrap();
            for size in CHUNK_SIZES {
                let size = match size {
                    Chunk::Size(size) => size,
                    Chunk::Random => 5,
                };
                assert_eq!(
                    final_snapshot_by(&text, size),
                    Some(expected.clone()),
                    "{text}"
                );
            }
        }
    }

    #[test]
    fn never_changes_a_snapshot_once_it_is_returned() {
        for text in random_documents(5, 150, true) {
            let mut parser = StreamingJsonParser::new();
            let mut steps = Vec::new();
            for piece in pieces(&text, ChunkSize::Random(random(read32(&text)))) {
                parser.append(piece);
                let snapshot = parser.snapshot().cloned();
                // `structuredClone` of the snapshot when it was returned.
                let copy = value_of(snapshot.as_ref());
                steps.push((snapshot, copy));
            }
            for (snapshot, copy) in steps {
                assert_eq!(value_of(snapshot.as_ref()), copy, "{}", label(&text));
            }
        }
    }

    #[test]
    fn repairs_raw_control_characters_and_invalid_escapes_like_parsestreamingjson_and_shows_them_while_streaming()
     {
        let mut rand = random(6);
        let malformed = [
            "\n", "\t", "\u{0000}", "\\d", "\\x41", "\\u12", "\\uZZZZ", "\\u00e9", "\\\\", "\\q",
        ];
        let choices: Vec<&str> = malformed.iter().copied().chain(["a", " ", "é"]).collect();
        for round in 0..300 {
            let mut content = String::new();
            for _ in 0..6 {
                content.push_str(pick(&mut rand, &choices));
            }
            let text = format!("{{\"path\":\"p\",\"content\":\"{content}\",\"n\":{round}}}");
            // Complete text: the same repaired value as today's parser.
            assert_eq!(
                final_snapshot_by(&text, 1),
                Some(parse_streaming_json(Some(&text))),
                "{}",
                label(&text)
            );
            for Step { read, snapshot } in stream(&text, ChunkSize::Fixed(1)) {
                assert_eq!(snapshot, reference_snapshot(&read), "{}", label(&read));
            }
        }
    }
}

mod streamingjsonparser_strings {
    use super::*;

    #[test]
    fn holds_an_escape_back_until_it_is_complete_at_every_split_position() {
        for (text, value) in [
            (r#"{"a":"x\u00e9y"}"#, "xéy"),
            (r#"{"a":"x\ny"}"#, "x\ny"),
            (r#"{"a":"x\\y"}"#, "x\\y"),
            (r#"{"a":"x\"y"}"#, "x\"y"),
            (r#"{"a":"x\/y"}"#, "x/y"),
        ] {
            for split in 0..=text.len() {
                let mut parser = StreamingJsonParser::new();
                parser.append(&text[..split]);
                assert_eq!(
                    value_of(parser.snapshot()),
                    reference_snapshot(&text[..split]),
                    "{}",
                    &text[..split]
                );
                parser.append(&text[split..]);
                assert_eq!(value_of(parser.snapshot()), Some(json!({ "a": value })));
            }
        }
    }

    #[test]
    fn joins_surrogate_pairs_split_across_pieces_escaped_or_raw() {
        let escaped = r#"{"a":"\ud83d\ude00!"}"#;
        let raw = "{\"a\":\"😀!\"}";
        for text in [escaped, raw] {
            // A Rust string splits only between characters, so the raw pair is never split.
            for split in (0..=text.len()).filter(|&split| text.is_char_boundary(split)) {
                let mut parser = StreamingJsonParser::new();
                parser.append(&text[..split]);
                parser.snapshot();
                parser.append(&text[split..]);
                assert_eq!(value_of(parser.snapshot()), Some(json!({ "a": "😀!" })));
            }
        }
        // A high surrogate whose low half has not arrived shows alone, like JSON.parse() of the escape; a Rust string
        // shows the lone half as U+FFFD.
        let mut parser = StreamingJsonParser::new();
        parser.append(r#"{"a":"\ud83d"#);
        assert_eq!(
            value_of(parser.snapshot()),
            Some(json!({ "a": "\u{FFFD}" }))
        );
    }

    #[test]
    fn keeps_trailing_whitespace_of_an_unterminated_string() {
        let mut parser = StreamingJsonParser::new();
        parser.append("{\"code\":\"x\t\t  ");
        assert_eq!(
            value_of(parser.snapshot()),
            Some(json!({ "code": "x\t\t  " }))
        );
    }

    #[test]
    fn keeps_raw_control_characters_and_invalid_escapes_visible_while_streaming() {
        let mut parser = StreamingJsonParser::new();
        parser.append("{\"a\":\"x\ny \\d \\u12\"");
        assert_eq!(
            value_of(parser.snapshot()),
            Some(json!({ "a": "x\ny \\d \\u12" }))
        );
    }

    #[test]
    fn keeps_invalid_u_escapes_literal_without_dropping_fields_10868() {
        assert_eq!(
            final_snapshot_by(
                r#"{"path":"a.tex","content":"\usepackage{x}","mode":"w"}"#,
                1
            ),
            Some(json!({
                "path": "a.tex",
                "content": "\\usepackage{x}",
                "mode": "w",
            }))
        );
        assert_eq!(
            final_snapshot_by(r#"{"text":"caf\u00e9 \url"}"#, 3),
            Some(json!({ "text": "café \\url" }))
        );
        let mut parser = StreamingJsonParser::new();
        parser.append(r#"{"text":"ab\u00"#);
        assert_eq!(value_of(parser.snapshot()), Some(json!({ "text": "ab" })));
    }

    #[test]
    fn makes_proto_an_own_member_as_json_parse_does() {
        let text = r#"{"__proto__":{"polluted":true},"b":{"__proto__":"x"}}"#;
        for split in 0..=text.len() {
            let mut parser = StreamingJsonParser::new();
            parser.append(&text[..split]);
            if let Some(partial) = parser.snapshot() {
                assert!(partial.is_object() || partial.is_null() || partial.is_string());
            }
            parser.append(&text[split..]);
            let value = value_of(parser.snapshot()).unwrap();
            assert_eq!(value, json_parse(text).unwrap());
            assert!(value.as_object().unwrap().contains_key("__proto__"));
        }
    }

    #[test]
    fn keeps_the_last_value_of_a_duplicate_key_in_the_first_key_s_position_as_json_parse_does() {
        let text = r#"{"a":1,"b":2,"a":"three"}"#;
        let keys = |value: &Value| {
            value
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        let expected = json_parse(text).unwrap();
        assert_eq!(keys(&final_snapshot_by(text, 1).unwrap()), keys(&expected));
        assert_eq!(final_snapshot_by(text, 1), Some(expected));
    }
}

/// Expected values of the inputs, from other partial-JSON parsers' public test suites (see each table's source).
fn check_vector(input: &str, expected: Option<Value>) {
    for size in [input.len().max(1), 1, 2] {
        assert_eq!(
            final_snapshot_by(input, size),
            expected,
            "{} (chunk size {size})",
            label(input)
        );
    }
}

macro_rules! vectors {
    ($($name:ident: $input:expr => $expected:expr;)*) => {
        $(
            #[test]
            fn $name() {
                check_vector($input, $expected);
            }
        )*
    };
}

/// `it.each([...PARTIAL_JSON_VECTORS, ...FIX_JSON_VECTORS])("reads %j")`, one test per vector.
mod streamingjsonparser_ported_test_vectors {
    use super::*;

    // partial-json (MIT, https://github.com/promplate/partial-json-parser-js/blob/main/tests/examples.test.js), with
    // every partial type allowed, as parseStreamingJson uses it.
    vectors! {
        reads_partial_json_quote: "\"" => Some(json!(""));
        reads_partial_json_array_quote: "[\"" => Some(json!([""]));
        reads_partial_json_object_empty_key_quote: "{\"\": \"" => Some(json!({ "": "" }));
        reads_partial_json_n: "n" => Some(Value::Null);
        reads_partial_json_t: "t" => Some(json!(true));
        reads_partial_json_f: "f" => Some(json!(false));
        reads_partial_json_0: "0" => Some(json!(0));
        reads_partial_json_minus_1_25e_plus_4: "-1.25e+4" => Some(json!(-1.25e4));
        reads_partial_json_minus_1_25e_plus: "-1.25e+" => Some(json!(-1.25));
        reads_partial_json_minus_1_25e: "-1.25e" => Some(json!(-1.25));
        // Differences, documented in streaming-json.ts: an invalid escape stays visible (partial-json cuts the string
        // at the backslash), and `Infinity`/`NaN` words are not JSON and are dropped.
        reads_partial_json_invalid_escape_x12: "\" \\x12" => Some(json!(" \\x12"));
        reads_partial_json_i: "I" => None;
        reads_partial_json_minus_i: "-I" => None;
        reads_partial_json_capital_n: "N" => None;
    }

    // Vercel AI SDK fixJson (Apache-2.0, https://github.com/vercel/ai/blob/main/packages/ai/src/util/fix-json.test.ts):
    // the expected values are JSON.parse() of its repaired texts.
    vectors! {
        reads_fix_json_empty: "" => None;
        reads_fix_json_nul: "nul" => Some(Value::Null);
        reads_fix_json_t: "t" => Some(json!(true));
        reads_fix_json_fals: "fals" => Some(json!(false));
        reads_fix_json_12_2: "12.2" => Some(json!(12.2));
        reads_fix_json_minus_12: "-12" => Some(json!(-12));
        reads_fix_json_minus: "-" => None;
        reads_fix_json_2_5e: "2.5e" => Some(json!(2.5));
        reads_fix_json_2_5e_minus: "2.5e-" => Some(json!(2.5));
        reads_fix_json_2_5e3: "2.5e3" => Some(json!(2.5e3));
        reads_fix_json_minus_2_5e3: "-2.5e3" => Some(json!(-2.5e3));
        reads_fix_json_2_5_capital_e: "2.5E" => Some(json!(2.5));
        reads_fix_json_2_5_capital_e_minus: "2.5E-" => Some(json!(2.5));
        reads_fix_json_2_5_capital_e3: "2.5E3" => Some(json!(2.5e3));
        reads_fix_json_minus_2_5_capital_e3: "-2.5E3" => Some(json!(-2.5e3));
        reads_fix_json_12_34e: "12.34e" => Some(json!(12.34));
        reads_fix_json_5e: "5e" => Some(json!(5));
        reads_fix_json_string_abc: "\"abc" => Some(json!("abc"));
        reads_fix_json_string_with_escaped_quotes_and_backslash:
            "\"value with \\\"quoted\\\" text and \\\\ escape" => Some(json!("value with \"quoted\" text and \\ escape"));
        reads_fix_json_string_ending_in_backslash: "\"value with \\" => Some(json!("value with "));
        reads_fix_json_string_backslash_u: "\"\\u" => Some(json!(""));
        reads_fix_json_string_backslash_u12: "\"\\u12" => Some(json!(""));
        reads_fix_json_string_text_backslash_u00: "\"text \\u00" => Some(json!("text "));
        reads_fix_json_object_backslash_u12: "{\"a\":\"\\u12" => Some(json!({ "a": "" }));
        reads_fix_json_string_with_unicode: "\"value with unicode \u{003C}\"" => Some(json!("value with unicode <"));
        reads_fix_json_open_array: "[" => Some(json!([]));
        reads_fix_json_nested_number_arrays: "[[1], [2" => Some(json!([[1], [2]]));
        reads_fix_json_nested_string_arrays: "[[\"1\"], [\"2" => Some(json!([["1"], ["2"]]));
        reads_fix_json_nested_literal_arrays: "[[false], [nu" => Some(json!([[false], [null]]));
        reads_fix_json_nested_empty_arrays: "[[[]], [[]" => Some(json!([[[]], [[]]]));
        reads_fix_json_nested_object_arrays: "[[{}], [{" => Some(json!([[{}], [{}]]));
        reads_fix_json_array_trailing_comma: "[1, " => Some(json!([1]));
        reads_fix_json_array_empty_then_number: "[[], 123" => Some(json!([[], 123]));
        reads_fix_json_object_key_colon: "{\"key\":" => Some(json!({}));
        reads_fix_json_nested_objects_number: "{\"a\": {\"b\": 1}, \"c\": {\"d\": 2" => Some(json!({ "a": { "b": 1 }, "c": { "d": 2 } }));
        reads_fix_json_nested_objects_string: "{\"a\": {\"b\": \"1\"}, \"c\": {\"d\": 2" => Some(json!({ "a": { "b": "1" }, "c": { "d": 2 } }));
        reads_fix_json_nested_objects_false: "{\"a\": {\"b\": false}, \"c\": {\"d\": 2" => Some(json!({ "a": { "b": false }, "c": { "d": 2 } }));
        reads_fix_json_nested_objects_array: "{\"a\": {\"b\": []}, \"c\": {\"d\": 2" => Some(json!({ "a": { "b": [] }, "c": { "d": 2 } }));
        reads_fix_json_nested_objects_object: "{\"a\": {\"b\": {}}, \"c\": {\"d\": 2" => Some(json!({ "a": { "b": {} }, "c": { "d": 2 } }));
        reads_fix_json_partial_key: "{\"ke" => Some(json!({}));
        reads_fix_json_second_partial_key: "{\"k1\": 1, \"k2" => Some(json!({ "k1": 1 }));
        reads_fix_json_second_key_colon: "{\"k1\": 1, \"k2\":" => Some(json!({ "k1": 1 }));
        reads_fix_json_trailing_spaces: "{\"key\": \"value\"  " => Some(json!({ "key": "value" }));
        reads_fix_json_nested_empty_object: "{\"a\": {\"b\": {}" => Some(json!({ "a": { "b": {} } }));
        reads_fix_json_nested_open_arrays: "[1, [2, 3, [" => Some(json!([1, [2, 3, []]]));
        reads_fix_json_nested_open_literal_arrays: "[false, [true, [" => Some(json!([false, [true, []]]));
        reads_fix_json_nested_key_colon: "{\"key\": {\"subKey\":" => Some(json!({ "key": {} }));
        reads_fix_json_number_then_nested_key_colon: "{\"key\": 123, \"key2\": {\"subKey\":" => Some(json!({ "key": 123, "key2": {} }));
        reads_fix_json_null_then_nested_key_colon: "{\"key\": null, \"key2\": {\"subKey\":" => Some(json!({ "key": null, "key2": {} }));
        reads_fix_json_array_open_object: "{\"key\": [1, 2, {" => Some(json!({ "key": [1, 2, {}] }));
        reads_fix_json_object_trailing_comma_in_array: "[1, 2, {\"key\": \"value\"," => Some(json!([1, 2, { "key": "value" }]));
        reads_fix_json_deep_trailing_comma: "{\"a\": {\"b\": [\"c\", {\"d\": \"e\"," => Some(json!({ "a": { "b": ["c", { "d": "e" }] } }));
        reads_fix_json_deep_key_colon: "{\"a\": {\"b\": {\"c\": {\"d\":" => Some(json!({ "a": { "b": { "c": {} } } }));
        reads_fix_json_member_open_array: "{\"a\": 1, \"b\": [" => Some(json!({ "a": 1, "b": [] }));
        reads_fix_json_member_open_object: "{\"a\": 1, \"b\": {" => Some(json!({ "a": 1, "b": {} }));
        reads_fix_json_member_open_string: "{\"a\": 1, \"b\": \"" => Some(json!({ "a": 1, "b": "" }));
        reads_fix_json_pretty_printed:
            "{\n  \"a\": [\n    {\n      \"a1\": \"v1\",\n      \"a2\": \"v2\",\n      \"a3\": \"v3\"\n    }\n  ],\n  \"b\": [\n    {\n      \"b1\": \"n"
            => Some(json!({ "a": [{ "a1": "v1", "a2": "v2", "a3": "v3" }], "b": [{ "b1": "n" }] }));
        reads_fix_json_component_tree: "{\"type\":\"div\",\"children\":[{\"type\":\"Card\",\"props\":{}" => Some(json!({ "type": "div", "children": [{ "type": "Card", "props": {} }] }));
        // Difference: fixJson completes `12.` to 12; like parseStreamingJson, a number cut after its dot is omitted.
        reads_fix_json_12_dot: "12." => None;
        reads_fix_json_12_dot_e: "12.e" => None;
    }

    #[test]
    fn reads_every_jsontestsuite_document_json_parse_accepts_exactly_like_it_and_never_throws_on_the_rest()
     {
        let suite: Value = serde_json::from_str(include_str!("data/json-test-suite.json")).unwrap();
        for (name, base64) in suite["files"].as_object().unwrap() {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(base64.as_str().unwrap())
                .unwrap();
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let expected = json_parse(&text).ok();
            for size in [pi_js::utf16_len(&text).max(1), 1, 3] {
                let snapshot = final_snapshot_by(&text, size);
                match &expected {
                    Some(expected) => assert_eq!(snapshot.as_ref(), Some(expected), "{name}"),
                    None => expect_json(snapshot.as_ref(), name),
                }
            }
        }
    }
}

/// Asserts `value` is plain, finite JSON data: what consumers such as Durable's strict JSON copy accept.
fn expect_json(value: Option<&Value>, label: &str) {
    let mut stack: Vec<&Value> = value.into_iter().collect();
    while let Some(value) = stack.pop() {
        match value {
            Value::Number(n) => assert!(n.as_f64().is_some_and(f64::is_finite), "{label}"),
            Value::Array(elements) => stack.extend(elements),
            Value::Object(members) => stack.extend(members.values()),
            _ => {}
        }
    }
}

mod streamingjsonparser_malformed_text {
    use super::*;

    const MALFORMED: &[&str] = &[
        r#"{"a":1 "b":2}"#,
        r#"{"a" 1, "b": 2}"#,
        "{a:1, 'b': 2}",
        r#"{"a":1,,"b":2,}"#,
        "[1 2, , 3,]",
        r#"{"a":[1,2}, "b":3]"#,
        "]]]}}}{",
        r#"{"a":NaN,"b":Infinity,"c":-Infinity,"d":undefined,"e":1}"#,
        r#"{"a":01,"b":1.,"c":.5,"d":+1,"e":0x10,"f":1e}"#,
        r#"{"a":"x"} trailing garbage {"b":2}"#,
        r#"{"a": tru, "b": nulll, "c": falsey}"#,
        r#"{"a":{"b":{"c":"#,
        r#"{"a\": 1}"#,
        r#""unterminated \"#,
        "// comment\n{\"a\":1}",
        "\u{0000}{\u{0001}\"a\"\u{0002}:\u{0003}1}",
        r#"{"a":"x"}}}]]]"#,
    ];

    #[test]
    fn never_throws_keeps_snapshots_plain_json_and_unchanged_at_every_chunk_size() {
        for text in MALFORMED {
            for size in CHUNK_SIZES {
                let steps = stream(text, chunk_size(size, text));
                for Step { snapshot, .. } in &steps {
                    expect_json(snapshot.as_ref(), text);
                }
                // Every chunk size reads malformed text the same way.
                assert_eq!(
                    steps.last().and_then(|step| step.snapshot.clone()),
                    final_snapshot(text),
                    "{text}"
                );
            }
        }
    }

    #[test]
    fn tolerates_missing_commas_and_colons_and_drops_values_in_invalid_positions() {
        assert_eq!(
            final_snapshot(r#"{"a":1 "b":2}"#),
            Some(json!({ "a": 1, "b": 2 }))
        );
        assert_eq!(
            final_snapshot(r#"{"a" 1, "b": 2}"#),
            Some(json!({ "a": 1, "b": 2 }))
        );
        assert_eq!(final_snapshot("[1 2, , 3,]"), Some(json!([1, 2, 3])));
        assert_eq!(
            final_snapshot(r#"{"a":NaN,"b":Infinity,"e":1}"#),
            Some(json!({ "e": 1 }))
        );
        assert_eq!(
            final_snapshot(r#"{"a":"x"} trailing garbage {"b":2}"#),
            Some(json!({ "a": "x" }))
        );
    }

    #[test]
    fn survives_random_corruption_of_valid_documents() {
        let mut rand = random(7);
        let noise = [
            "\"", "\\", "{", "}", "[", "]", ",", ":", "x", "1", "-", "\n", "t",
        ];
        for text in random_documents(8, 300, true) {
            let mut characters: Vec<String> = text.chars().map(String::from).collect();
            for _ in 0..3 {
                let at = (rand.next() * (characters.len() + 1) as f64).floor() as usize;
                if rand.next() < 0.5 {
                    if at < characters.len() {
                        characters.remove(at);
                    }
                } else {
                    let piece = (*pick(&mut rand, &noise)).to_owned();
                    characters.insert(at, piece);
                }
            }
            let corrupted = characters.concat();
            for Step { snapshot, .. } in
                stream(&corrupted, ChunkSize::Random(random(read32(&corrupted))))
            {
                expect_json(snapshot.as_ref(), &corrupted);
            }
            // The changes keep a copy equal to the parser's own value, malformed or not.
            let mut parser = StreamingJsonParser::new();
            let mut mirror = Mirror::default();
            for piece in pieces(&corrupted, ChunkSize::Fixed(4)) {
                mirror.apply(parser.append(piece));
            }
            // A space ends a number or literal at the end, which snapshots show and changes do not report yet.
            mirror.apply(parser.append(" "));
            assert_eq!(mirror.value, value_of(parser.snapshot()), "{corrupted}");
        }
    }
}

/// A copy of a value kept current by applying the parser's changes, as a writer such as Durable keeps one.
#[derive(Default)]
struct Mirror {
    value: Option<Value>,
}

impl Mirror {
    fn apply(&mut self, changes: &[JsonChange]) {
        for change in changes {
            let path = match change {
                JsonChange::Set { path, .. } | JsonChange::Append { path, .. } => path,
            };
            let Some((key, parents)) = path.split_last() else {
                match change {
                    JsonChange::Set { value, .. } => self.value = Some(value.clone()),
                    JsonChange::Append { text, .. } => {
                        let Some(Value::String(value)) = &mut self.value else {
                            panic!("append to a non-string root");
                        };
                        value.push_str(text);
                    }
                }
                continue;
            };
            let mut parent = self.value.as_mut().unwrap();
            for segment in parents {
                parent = match segment {
                    JsonPathSegment::Key(key) => parent.get_mut(key.as_str()).unwrap(),
                    JsonPathSegment::Index(index) => parent.get_mut(*index).unwrap(),
                };
            }
            match change {
                JsonChange::Set { value, .. } => match (key, parent) {
                    (JsonPathSegment::Key(key), Value::Object(members)) => {
                        members.insert(key.clone(), value.clone());
                    }
                    (JsonPathSegment::Index(index), Value::Array(elements)) => {
                        if *index < elements.len() {
                            elements[*index] = value.clone();
                        } else {
                            elements.resize(*index, Value::Null);
                            elements.push(value.clone());
                        }
                    }
                    _ => panic!("set in a parent of another kind"),
                },
                JsonChange::Append { text, .. } => {
                    let slot = match key {
                        JsonPathSegment::Key(key) => parent.get_mut(key.as_str()),
                        JsonPathSegment::Index(index) => parent.get_mut(*index),
                    };
                    let Some(Value::String(value)) = slot else {
                        panic!("append to a non-string");
                    };
                    value.push_str(text);
                }
            }
        }
    }
}

/// Feed `text` in pieces into a parser and a mirror of its changes; checks the mirror after each piece.
fn mirror_stream(text: &str, size: ChunkSize) -> Mirror {
    let mut parser = StreamingJsonParser::new();
    let mut mirror = Mirror::default();
    let mut read = String::new();
    for piece in pieces(text, size) {
        mirror.apply(parser.append(piece));
        read.push_str(piece);
        // Changes leave out unterminated numbers and literals, which snapshots show.
        assert_eq!(
            mirror.value,
            reference_snapshot_with(&read, false),
            "{}",
            label(&read)
        );
    }
    mirror
}

fn changes(parser: &mut StreamingJsonParser, text: &str) -> Value {
    serde_json::to_value(parser.append(text)).unwrap()
}

mod streamingjsonparser_changes {
    use super::*;

    #[test]
    fn keep_a_copy_equal_to_the_value_read_so_far_at_every_chunk_size_and_to_json_parse_at_the_end()
    {
        for text in random_documents(9, 200, true) {
            for size in CHUNK_SIZES {
                let mirror = mirror_stream(&text, chunk_size(size, &text));
                assert_eq!(mirror.value, Some(json_parse(&text).unwrap()), "{text}");
            }
        }
    }

    #[test]
    fn report_a_number_that_ends_and_a_string_that_starts_in_one_piece_in_order() {
        let mut parser = StreamingJsonParser::new();
        assert_eq!(
            changes(&mut parser, r#"{"n":1"#),
            json!([{ "kind": "set", "path": [], "value": {} }])
        );
        assert_eq!(
            changes(&mut parser, r#"2,"s":"ab"#),
            json!([
                { "kind": "set", "path": ["n"], "value": 12 },
                { "kind": "set", "path": ["s"], "value": "ab" },
            ])
        );
        assert_eq!(
            changes(&mut parser, r#"c","t":tru"#),
            json!([{ "kind": "append", "path": ["s"], "text": "c" }])
        );
        assert_eq!(
            changes(&mut parser, "e}"),
            json!([{ "kind": "set", "path": ["t"], "value": true }])
        );
        assert_eq!(changes(&mut parser, r#" {"ignored":1}"#), json!([]));
    }

    #[test]
    fn report_nested_objects_and_arrays_as_empty_containers_then_their_members_and_items() {
        let mut parser = StreamingJsonParser::new();
        assert_eq!(
            changes(&mut parser, r#"{"a":[1,{"b":["x""#),
            json!([
                { "kind": "set", "path": [], "value": {} },
                { "kind": "set", "path": ["a"], "value": [] },
                { "kind": "set", "path": ["a", 0], "value": 1 },
                { "kind": "set", "path": ["a", 1], "value": {} },
                { "kind": "set", "path": ["a", 1, "b"], "value": [] },
                { "kind": "set", "path": ["a", 1, "b", 0], "value": "x" },
            ])
        );
        assert_eq!(
            changes(&mut parser, r#","y"#),
            json!([{ "kind": "set", "path": ["a", 1, "b", 1], "value": "y" }])
        );
        assert_eq!(
            changes(&mut parser, r#"z"]}],"a":"again"}"#),
            json!([
                { "kind": "append", "path": ["a", 1, "b", 1], "text": "z" },
                { "kind": "set", "path": ["a"], "value": "again" },
            ])
        );
    }

    #[test]
    fn hold_split_escapes_back_and_report_their_decoded_text_once_complete() {
        let text = r#"{"a":"x\u00e9\n\\\"\ud83d\ude00\q"}"#;
        let expected = json_parse(r#"{"a":"x\u00e9\n\\\"\ud83d\ude00\\q"}"#).unwrap()["a"].clone();
        for first in 1..text.len() {
            for second in first..text.len() {
                let mut parser = StreamingJsonParser::new();
                let mut mirror = Mirror::default();
                for piece in [&text[..first], &text[first..second], &text[second..]] {
                    mirror.apply(parser.append(piece));
                }
                assert_eq!(mirror.value, Some(json!({ "a": expected })));
            }
        }
        let mut parser = StreamingJsonParser::new();
        parser.append(r#"{"a":"x"#);
        assert_eq!(changes(&mut parser, "\\u00"), json!([]));
        assert_eq!(
            changes(&mut parser, "e9"),
            json!([{ "kind": "append", "path": ["a"], "text": "é" }])
        );
    }

    #[test]
    fn report_a_container_nested_deeper_than_32_levels_once_whole_when_it_closes() {
        let depth = 40;
        let text = format!("{}\"deep\"{}", r#"{"a":"#.repeat(depth), "}".repeat(depth));
        let mut parser = StreamingJsonParser::new();
        let mut mirror = Mirror::default();
        for piece in pieces(&text, ChunkSize::Fixed(3)) {
            mirror.apply(parser.append(piece));
        }
        assert_eq!(mirror.value, Some(json_parse(&text).unwrap()));
        let mut parser = StreamingJsonParser::new();
        let changes = parser.append(&text);
        // The containers down to path length 32, then the one at length 32 again, whole, as it closes.
        assert_eq!(changes.len(), 34);
        let Some(JsonChange::Set { path, value }) = changes.last() else {
            panic!("the last change is a set");
        };
        assert_eq!(path.len(), 32);
        assert_eq!(value, &json_parse(&text[32 * 5..text.len() - 32]).unwrap());
    }

    #[test]
    fn report_nothing_for_values_in_invalid_positions_and_text_after_the_root() {
        let mut parser = StreamingJsonParser::new();
        assert_eq!(
            changes(&mut parser, r#"{"a":1 2, "b" "x"}"#),
            json!([
                { "kind": "set", "path": [], "value": {} },
                { "kind": "set", "path": ["a"], "value": 1 },
                { "kind": "set", "path": ["b"], "value": "x" },
            ])
        );
        assert_eq!(changes(&mut parser, r#"{"c":3}"#), json!([]));
    }
}

// The part of upstream's test/memory-helpers.ts these tests use: bytes a function allocates. A global allocator counts
// the bytes the current thread allocates while counting is on.
struct CountingAllocator;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
}

fn record(size: usize) {
    let _ = COUNTING.try_with(|counting| {
        if counting.get() {
            let _ = ALLOCATED.try_with(|allocated| allocated.set(allocated.get() + size));
        }
    });
}

// SAFETY: every call goes to `System` unchanged; the counters are const thread locals without destructors, so
// touching them never allocates.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        // SAFETY: the caller's contract for `alloc` holds for `System.alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        // SAFETY: as for `alloc`.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `System` with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record(new_size);
        // SAFETY: `ptr` came from `System` with `layout`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Bytes `run` allocates on this thread, including what it frees again. For a current-thread runtime, which runs the
/// tasks `run` spawns on this thread too.
pub(crate) async fn allocated_bytes_async<T>(run: impl std::future::Future<Output = T>) -> usize {
    ALLOCATED.with(|allocated| allocated.set(0));
    COUNTING.with(|counting| counting.set(true));
    let result = run.await;
    COUNTING.with(|counting| counting.set(false));
    drop(result);
    ALLOCATED.with(Cell::get)
}

/// Bytes `run` allocates on this thread, including what it frees again.
fn allocated_bytes<T>(run: impl FnOnce() -> T) -> usize {
    ALLOCATED.with(|allocated| allocated.set(0));
    COUNTING.with(|counting| counting.set(true));
    let result = run();
    COUNTING.with(|counting| counting.set(false));
    drop(result);
    ALLOCATED.with(Cell::get)
}

mod streamingjsonparser_cost {
    use super::*;

    fn content() -> String {
        (0..20_000)
            .map(|line| format!("const line{line} = \"value {line}\"; // \\ done\n"))
            .collect()
    }

    /// `write`-style arguments with `size` characters of file content, streamed in 32-character deltas.
    fn write_arguments(content: &str, size: usize) -> String {
        pi_js::stringify(&json!({ "path": "/src/file.ts", "content": &content[..size] }))
    }

    fn stream_allocation(text: &str, delta: usize) -> usize {
        allocated_bytes(|| {
            let mut args = ToolCallArgumentsStream::new();
            for piece in pieces(text, ChunkSize::Fixed(delta)) {
                args.append(piece);
            }
            args.finish()
        })
    }

    #[test]
    fn allocates_linearly_in_the_streamed_text_never_per_accumulated_text() {
        let content = content();
        let small = write_arguments(&content, 50_000);
        let large = write_arguments(&content, 500_000);
        let small_bytes = stream_allocation(&small, 32);
        let large_bytes = stream_allocation(&large, 32);
        // Measured about 15 bytes per character upstream; re-parsing the accumulated text cost about 1 MB per
        // character.
        assert!(
            (large_bytes as f64 / large.len() as f64) < 200.0,
            "{large_bytes} bytes for {} characters",
            large.len()
        );
        // Ten times the text: linear growth is about 10x, quadratic about 100x.
        assert!(
            (large_bytes as f64 / small_bytes as f64) < 20.0,
            "{large_bytes} / {small_bytes}"
        );
    }

    #[test]
    fn keeps_very_large_open_arrays_linear_by_letting_their_preview_lag() {
        let elements =
            |count: usize| pi_js::stringify(&json!({ "items": (0..count).collect::<Vec<_>>() }));
        let small = elements(10_000);
        let large = elements(100_000);
        let small_bytes = stream_allocation(&small, 16);
        let large_bytes = stream_allocation(&large, 16);
        assert!(
            (large_bytes as f64 / large.len() as f64) < 2000.0,
            "{large_bytes} bytes for {} characters",
            large.len()
        );
        assert!(
            (large_bytes as f64 / small_bytes as f64) < 20.0,
            "{large_bytes} / {small_bytes}"
        );

        let mut parser = StreamingJsonParser::new();
        let mut shown = 0;
        for piece in pieces(&large, ChunkSize::Fixed(16)) {
            parser.append(piece);
            let items = parser
                .snapshot()
                .and_then(|snapshot| snapshot.get("items"))
                .and_then(SharedJson::as_array)
                .map_or(0, <[_]>::len);
            // The preview only moves forward.
            assert!(items >= shown);
            shown = items;
        }
        assert_eq!(
            value_of(parser.snapshot()),
            Some(json_parse(&large).unwrap())
        );
    }

    #[test]
    fn reads_deep_nesting_without_recursion_and_in_linear_time() {
        // Bytes allocated reading `depth` nested arrays in 7-character pieces with a snapshot after each. Snapshots copy
        // the open path, so the allocations measure the copy work; a parser that copied the whole path every time
        // would allocate quadratically in the depth. Counting work instead of timing it keeps the test independent of
        // machine load: it once took 5.66 s against a 5 s limit while four slots built at once.
        let nested_allocation = |depth: usize| {
            let text = format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
            allocated_bytes(|| {
                let mut parser = StreamingJsonParser::new();
                for piece in pieces(&text, ChunkSize::Fixed(7)) {
                    parser.append(piece);
                    parser.snapshot();
                }
                let mut value = parser.snapshot().unwrap();
                for _ in 0..depth {
                    value = &value.as_array().unwrap()[0];
                }
                assert_eq!(value.to_value(), json!(1));
                parser
            })
        };
        let small_bytes = nested_allocation(20_000);
        let large_bytes = nested_allocation(200_000);
        // Ten times the depth: linear growth is about 10x, quadratic about 100x.
        assert!(
            (large_bytes as f64 / small_bytes as f64) < 20.0,
            "{large_bytes} / {small_bytes}"
        );
    }

    #[test]
    fn reads_one_huge_piece_such_as_a_provider_s_complete_arguments_in_linear_time() {
        let text = write_arguments(&content(), 500_000);
        let bytes = allocated_bytes(|| {
            let mut parser = StreamingJsonParser::new();
            parser.append(&text);
            parser.snapshot();
            parser
        });
        assert!(
            (bytes as f64 / text.len() as f64) < 100.0,
            "{bytes} bytes for {} characters",
            text.len()
        );
    }

    /// Runs of deltas, alternating between deltas whose partial arguments changed and deltas whose did not, starting
    /// with a change. Recorded with upstream's `ToolCallArgumentsStream` at the pin, from the oracle build:
    ///
    /// ```js
    /// const args = new ToolCallArgumentsStream();
    /// let previous;
    /// const changed = [];
    /// for (let index = 0; index < text.length; index += 32) {
    ///     const partial = args.append(text.slice(index, index + 32));
    ///     changed.push(partial !== previous);
    ///     previous = partial;
    /// }
    /// ```
    fn changed_runs(text: &str) -> Vec<usize> {
        let mut args = ToolCallArgumentsStream::new();
        let mut previous: Option<Arc<pi_ai::utils::streaming_json::SharedObject>> = None;
        let mut runs: Vec<usize> = Vec::new();
        let mut last = None;
        for piece in pieces(text, ChunkSize::Fixed(32)) {
            let partial = args.append(piece);
            let changed = previous
                .as_ref()
                .is_none_or(|previous| !Arc::ptr_eq(previous, &partial));
            previous = Some(partial);
            if last == Some(changed) {
                *runs.last_mut().unwrap() += 1;
            } else {
                runs.push(1);
                last = Some(changed);
            }
        }
        runs
    }

    // Not an upstream case: the partial arguments of toolcall_delta events change on the same deltas as upstream's,
    // so a snapshot costs what upstream's costs and the preview of a large open string moves on every delta.
    #[test]
    fn shows_partial_arguments_on_the_same_deltas_as_upstream_for_a_large_open_string() {
        let content = content();
        let open_string = write_arguments(&content, 250_000);
        assert_eq!(open_string.len(), 274642);
        // Every one of the 8583 deltas changes the preview.
        assert_eq!(changed_runs(&open_string), vec![8583]);

        // A large open string at the end of an open array of 3000 numbers: the open array costs a copy per snapshot,
        // so the preview moves on some deltas only.
        let open_array = pi_js::stringify(&json!({
            "items": (0..3000)
                .map(Value::from)
                .chain([Value::from(&content[..100_000])])
                .collect::<Vec<_>>(),
        }));
        assert_eq!(open_array.len(), 123876);
        const OPEN_ARRAY_RUNS: &str = concat!(
            "120,1,1,1,1,1,1,1,1,1,1,1,1,2,1,1,1,1,1,1,1,1,1,2,1,1,1,1,1,2,1,1,1,1,1,2,1,1,1,2,1,1,1,2,1,1,1,2,1,",
            "2,1,1,1,2,1,2,1,2,1,1,1,2,1,2,1,2,1,2,1,2,1,2,1,2,1,2,1,3,1,2,1,2,1,2,1,3,1,2,1,2,1,3,1,2,1,3,1,3,1,",
            "2,1,3,1,3,1,2,1,3,1,3,1,3,1,3,1,3,1,3,1,3,1,3,1,4,1,3,1,3,1,4,1,3,1,4,1,3,1,4,1,3,1,4,1,4,1,4,1,4,1,",
            "4,1,4,1,4,1,4,1,4,1,5,1,4,1,4,1,5,1,5,1,4,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,",
            "5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,",
            "5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,",
            "5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,",
            "5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,",
            "5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,",
            "5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,",
            "5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,",
            "5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,",
            "4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,",
            "5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,",
            "5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,",
            "4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,",
            "5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,",
            "5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,",
            "4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,",
            "5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,",
            "5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,",
            "5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,",
            "5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,",
            "5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,",
            "5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,",
            "5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,",
            "5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,5,1,5,1,5,1,4,1,5,1,5,1,5,1,5,1,4,1",
        );
        let expected: Vec<usize> = OPEN_ARRAY_RUNS
            .split(',')
            .map(|run| run.parse().unwrap())
            .collect();
        assert_eq!(expected.iter().sum::<usize>(), 3872);
        assert_eq!(changed_runs(&open_array), expected);
    }
}

mod toolcallargumentsstream {
    use super::*;

    #[test]
    fn shows_partial_arguments_as_an_object_and_finishes_with_one_full_parse() {
        let mut args = ToolCallArgumentsStream::new();
        assert_eq!(shared_object_value(&args.append("  ")), Map::new());
        assert_eq!(
            Value::Object(shared_object_value(
                &args.append(r#"{"path":"a.ts","content":"x"#)
            )),
            json!({ "path": "a.ts", "content": "x" })
        );
        let before = args.append("y");
        assert!(Arc::ptr_eq(&args.append(""), &before));
        assert_eq!(args.text(), r#"  {"path":"a.ts","content":"xy"#);
        assert_eq!(
            args.finish(),
            parse_tool_call_arguments(Some(r#"  {"path":"a.ts","content":"xy"#))
        );
        args.append(r#""}"#);
        let finished = args.finish();
        assert_eq!(
            Value::Object(finished.arguments),
            json!({ "path": "a.ts", "content": "xy" })
        );
        assert_eq!(finished.arguments_error, None);
    }

    #[test]
    fn shows_non_object_roots_as_no_arguments_yet() {
        let mut args = ToolCallArgumentsStream::new();
        assert_eq!(shared_object_value(&args.append("[1,2")), Map::new());
        args.append("]");
        let error = args.finish().arguments_error.unwrap();
        assert!(
            error.starts_with("Tool arguments must be a JSON object"),
            "{error}"
        );
    }

    #[test]
    fn replaces_the_text_with_the_provider_s_complete_text_returning_the_missing_piece() {
        let mut args = ToolCallArgumentsStream::new();
        args.append(r#"{"a":"x"#);
        let replaced = args.replace(r#"{"a":"xyz"}"#);
        assert_eq!(replaced.delta.as_deref(), Some(r#"yz"}"#));
        assert_eq!(
            Value::Object(shared_object_value(&replaced.arguments)),
            json!({ "a": "xyz" })
        );
        let replaced = args.replace(r#"{"b":2}"#);
        assert_eq!(replaced.delta, None);
        assert_eq!(
            Value::Object(shared_object_value(&replaced.arguments)),
            json!({ "b": 2 })
        );
        assert_eq!(args.text(), r#"{"b":2}"#);
    }

    #[test]
    fn is_collected_with_its_snapshots_once_the_stream_is_dropped() {
        let mut references = Vec::new();
        let stream_reference = {
            let args = Rc::new(RefCell::new(ToolCallArgumentsStream::new()));
            for index in 0..100 {
                let partial = args
                    .borrow_mut()
                    .append(&format!(r#"{{"a{index}":"{index}"#));
                references.push(Arc::downgrade(&partial));
            }
            Rc::downgrade(&args)
        };
        assert!(stream_reference.upgrade().is_none());
        let alive: Vec<_> = references
            .iter()
            .filter(|reference| reference.upgrade().is_some())
            .collect();
        assert!(alive.is_empty(), "{} snapshots alive", alive.len());
    }
}
