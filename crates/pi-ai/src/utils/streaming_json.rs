//! Port of packages/ai/src/utils/streaming-json.ts at upstream 0b251093e.
//!
//! Incremental, tolerant parsing of JSON text that arrives in pieces, such as streamed tool-call arguments.
//!
//! `StreamingJsonParser::append()` reads each piece once, so a stream costs time and memory linear in its length, and
//! `snapshot()` returns the value of the text read so far. The rules for incomplete text follow
//! `parse_streaming_json()`:
//!
//! - An unterminated string shows the characters read so far; an unterminated escape is held back until complete.
//! - An unterminated container shows the members and elements read so far.
//! - A member whose key or value has not started is omitted.
//! - An unterminated literal shows its value once it is a prefix of `true`, `false` or `null`; an unterminated number
//!   shows its value when the digits read so far form a number (an exponent without digits is ignored).
//!
//! Malformed text is read leniently, the way `repair_json()` and `parse_streaming_json()` treat it: raw control
//! characters in strings are kept, an invalid escape such as `\d` stays literal text, missing commas and colons are
//! tolerated, values in invalid positions and unknown words are dropped, and text after the root value is ignored. The
//! parser never panics. Callers that need the exact value of the finished text parse it once, e.g. with
//! `parse_tool_call_arguments()`.
//!
//! Differences from `parse_streaming_json()` on incomplete text: trailing whitespace inside an unterminated string is
//! kept (it was trimmed), a string that contains a raw control character or an invalid escape stays visible while it
//! streams (it was dropped until the document was complete), and `NaN` and `Infinity` words are dropped.
//!
//! `append()` also returns the changes the piece made, for a writer that keeps its own copy of the value and applies
//! them instead of re-assigning snapshots: `Set` when a key, an array item or a finished value appears (a new string is
//! set once with its first text, a container empty), `Append` when the piece extended an open string. Unterminated
//! numbers and literals are not reported until they end. A container nested more than 32 levels deep is reported as one
//! `Set` of its whole value when it closes, so paths stay short.
//!
//! Cost: each `append()` earns copy credit proportional to its length plus a constant; `snapshot()` spends it and
//! returns the previous snapshot while a fresh copy costs more than the credit. So a document that keeps a very large
//! container open shows a preview that lags a little behind the text, and no input makes the total work grow faster
//! than the text.
//!
//! Deviations:
//! - Snapshots are `serde_json::Value`s, which can't share completed containers and strings as JavaScript objects do.
//!   A fresh snapshot copies the whole value read so far, so its cost counts every value in it, and a string costs one
//!   plus one per 8 UTF-16 code units, where upstream counts only the members and elements of the open containers.
//!   A large document's preview therefore lags more than upstream's, and the total work stays linear in the text.
//!   `snapshot()` returns a reference: the borrow checker keeps it from changing, and a caller that keeps it clones it.
//! - `append()` returns the changes as a slice the parser owns until the next piece.
//! - A Rust string can't hold a lone surrogate. A `\uXXXX` escape of a high surrogate waits for the low half; changes
//!   report the pair once it is complete, and an unpaired half becomes U+FFFD, as `String::from_utf16_lossy` writes
//!   it. A snapshot shows a high surrogate whose low half has not arrived as U+FFFD, where upstream shows the lone half.
//! - Numbers are the values `serde_json` reads from the token, so they equal what `json_parse()` returns for the same
//!   text. A number out of the `f64` range, `Infinity` in JavaScript, reads as `null`, as `JSON.stringify` writes it.
//! - `ToolCallArgumentsStream` returns the partial arguments as an `Arc`, a new one whenever they changed, so callers
//!   can tell (upstream compares object identity).
//! - Values are cloned and dropped without recursion, so a document nested 200,000 levels deep doesn't overflow the
//!   stack.
//! - `__proto__` is an ordinary key in a Rust map; upstream's `setMember` works around JavaScript prototypes.

use std::sync::Arc;

use serde::Serialize;
use serde_json::{Map, Value};

use pi_js::utf16_len;

use crate::types::{JsonObject, JsonValue};
use crate::utils::json_parse::{ParsedToolCallArguments, parse_tool_call_arguments};

/// Where a value sits in its parent; absent for a value in an invalid position, which is read but dropped.
#[derive(Clone, Debug)]
enum Slot {
    Root,
    Member(String),
    Element(usize),
}

/// One segment of a `JsonPath`: a member key or an array index.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(untagged)]
pub enum JsonPathSegment {
    Key(String),
    Index(usize),
}

/// A path from the root value: member keys and array indices.
pub type JsonPath = Vec<JsonPathSegment>;

/// One change a piece of text made to the value; see the module comment.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum JsonChange {
    Set { path: JsonPath, value: JsonValue },
    Append { path: JsonPath, text: String },
}

/// An open object or array.
#[derive(Debug)]
enum JsonContainer {
    Object(Map<String, Value>),
    Array(Vec<Value>),
}

impl JsonContainer {
    fn into_value(self) -> Value {
        match self {
            Self::Object(members) => Value::Object(members),
            Self::Array(elements) => Value::Array(elements),
        }
    }

    fn is_array(&self) -> bool {
        matches!(self, Self::Array(_))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Key,
    Colon,
    Value,
    Comma,
}

/// An open object or array. Its `container` is never handed out while open; snapshots get copies.
#[derive(Debug)]
struct Frame {
    /// The members or elements read so far. The open child, if any, sits in it as a placeholder.
    container: JsonContainer,
    slot: Option<Slot>,
    /// Where the container sits, when its changes are reported.
    path: Option<JsonPath>,
    /// Whether changes inside it are reported; when not, its whole value is reported as it closes.
    reports_inside: bool,
    /// What a copy of the container costs; see `value_cost`.
    cost: usize,
    /// Objects: the key read last, where the member value goes.
    key: Option<String>,
    phase: Phase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Key,
    Value,
}

/// An unterminated string.
#[derive(Debug)]
struct OpenString {
    target: Target,
    slot: Option<Slot>,
    text: String,
    /// `text` in UTF-16 code units.
    units: usize,
    /// Escape read so far: "" for none, otherwise a backslash and up to five more characters.
    escape: String,
    /// A decoded high surrogate waiting for its low half.
    high_surrogate: Option<u16>,
    /// Where a value string sits, when its changes are reported.
    path: Option<JsonPath>,
    /// The index in the piece's changes of the change this string extends, while it is the newest change.
    change: Option<usize>,
}

/// The value of an unterminated number or literal at the end of the text.
struct Pending {
    slot: Slot,
    value: Value,
}

// Changes are reported at most this deep, so a path costs O(1) to build.
const MAX_REPORTED_DEPTH: usize = 32;

// Copy credit per append and per appended character. The floor keeps small documents fresh at every snapshot.
const CREDIT_PER_APPEND: usize = 256;
const CREDIT_PER_CHARACTER: usize = 8;
// A string's copy costs one plus one per this many UTF-16 code units (Rust only; see the module comment).
const STRING_UNITS_PER_COST: usize = 8;
// An unterminated number longer than this is not shown until it ends, so `snapshot()` stays cheap.
const MAX_PENDING_SCALAR_LENGTH: usize = 64;

const REPLACEMENT_CHARACTER: &str = "\u{FFFD}";

/// Incremental, tolerant JSON parser; see the module comment for its rules and costs.
#[derive(Debug, Default)]
pub struct StreamingJsonParser {
    root: Option<Value>,
    done: bool,
    stack: Vec<Frame>,
    string: Option<OpenString>,
    scalar: String,
    scalar_slot: Option<Slot>,
    /// Sum of the frames' `cost` over the open path: what a fresh snapshot copies.
    path_cost: usize,
    credit: usize,
    dirty: bool,
    snapshot: Option<Value>,
    /// Changes of the piece being read.
    changes: Vec<JsonChange>,
}

impl StreamingJsonParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Read the next piece of text; returns the changes it made, in order. Costs time linear in the piece's length.
    pub fn append(&mut self, text: &str) -> &[JsonChange] {
        self.credit += CREDIT_PER_APPEND + CREDIT_PER_CHARACTER * utf16_len(text);
        for change in self.changes.drain(..) {
            if let JsonChange::Set { value, .. } = change {
                drop_deep(value);
            }
        }
        if let Some(open) = &mut self.string {
            open.change = None;
        }
        let mut index = 0;
        while index < text.len() && !self.done {
            if let Some(open) = self.string.take() {
                index = self.read_string(open, text, index);
            } else if !self.scalar.is_empty() {
                index = self.read_scalar(text, index);
            } else {
                let Some(char) = text[index..].chars().next() else {
                    break;
                };
                index += char.len_utf8();
                self.structural(char);
            }
        }
        &self.changes
    }

    /// The value of the text read so far: `None` before a value starts. Returns the previous snapshot while the text
    /// read since did not change the value, or while a fresh copy is not yet paid for (see the module comment).
    pub fn snapshot(&mut self) -> Option<&JsonValue> {
        if let Some(fresh) = self.fresh_snapshot()
            && let Some(old) = std::mem::replace(&mut self.snapshot, fresh)
        {
            drop_deep(old);
        }
        self.snapshot.as_ref()
    }

    /// A fresh snapshot when the value changed and the copy is paid for; `None` to keep the previous one.
    fn fresh_snapshot(&mut self) -> Option<Option<Value>> {
        if !self.dirty {
            return None;
        }
        let pending = self.pending_scalar();
        let cost = self.path_cost
            + usize::from(pending.is_some())
            + self
                .string
                .as_ref()
                .filter(|open| open.target == Target::Value && open.slot.is_some())
                .map_or(0, |open| open.units / STRING_UNITS_PER_COST);
        if cost > self.credit {
            return None;
        }
        self.credit -= cost;
        self.dirty = false;
        Some(self.copy_open_path(pending))
    }

    /// Read string characters from `start` until the string ends or the text does; returns the next index.
    fn read_string(&mut self, mut open: OpenString, text: &str, start: usize) -> usize {
        let bytes = text.as_bytes();
        let mut run_start = start;
        let mut index = start;
        while index < bytes.len() {
            if !open.escape.is_empty() {
                let Some(char) = text[index..].chars().next() else {
                    break;
                };
                if self.continue_escape(&mut open, char) {
                    index += char.len_utf8();
                    run_start = index;
                    continue;
                }
                // Not part of the escape: read it as a normal string character below.
                run_start = index;
            }
            let code = bytes[index];
            if code == b'"' {
                if index > run_start {
                    self.append_string(&mut open, &text[run_start..index]);
                }
                self.end_string(open);
                return index + 1;
            }
            if code == b'\\' {
                if index > run_start {
                    self.append_string(&mut open, &text[run_start..index]);
                }
                open.escape.push('\\');
                run_start = index + 1;
            }
            index += 1;
        }
        if text.len() > run_start {
            self.append_string(&mut open, &text[run_start..]);
        }
        self.string = Some(open);
        text.len()
    }

    /// Read number or literal characters from `start` up to the next delimiter; returns the delimiter's index.
    fn read_scalar(&mut self, text: &str, start: usize) -> usize {
        let bytes = text.as_bytes();
        let mut end = start;
        while end < bytes.len() && !is_delimiter(bytes[end]) {
            end += 1;
        }
        if end > start {
            self.scalar.push_str(&text[start..end]);
            if self.scalar_slot.is_some() {
                self.dirty = true;
            }
        }
        if end < bytes.len() {
            self.end_scalar();
        }
        end
    }

    /// Handle one character outside strings.
    fn structural(&mut self, char: char) {
        match char {
            ' ' | '\t' | '\n' | '\r' => {}
            '"' => self.start_string(),
            '{' => self.open_container(JsonContainer::Object(Map::new())),
            '[' => self.open_container(JsonContainer::Array(Vec::new())),
            '}' | ']' => self.close_container(),
            ':' => {
                if let Some(frame) = self.stack.last_mut()
                    && !frame.container.is_array()
                    && frame.phase == Phase::Colon
                {
                    frame.phase = Phase::Value;
                }
            }
            ',' => {
                if let Some(frame) = self.stack.last_mut() {
                    frame.phase = if frame.container.is_array() {
                        Phase::Value
                    } else {
                        Phase::Key
                    };
                }
            }
            _ => {
                self.scalar = char.to_string();
                self.scalar_slot = self.value_slot();
                if self.scalar_slot.is_some() {
                    self.dirty = true;
                }
            }
        }
    }

    /// Where a value starting now goes, or `None` when this position takes no value.
    fn value_slot(&self) -> Option<Slot> {
        let Some(frame) = self.stack.last() else {
            return self.root.is_none().then_some(Slot::Root);
        };
        if let JsonContainer::Array(elements) = &frame.container {
            return Some(Slot::Element(elements.len()));
        }
        // A missing colon is tolerated: `{"a" 1}` reads as `{"a": 1}`.
        if matches!(frame.phase, Phase::Value | Phase::Colon)
            && let Some(key) = &frame.key
        {
            return Some(Slot::Member(key.clone()));
        }
        None
    }

    fn start_string(&mut self) {
        // A missing comma is tolerated: `{"a": 1 "b": 2}` reads the second member.
        if let Some(frame) = self.stack.last()
            && !frame.container.is_array()
            && matches!(frame.phase, Phase::Key | Phase::Comma)
        {
            self.string = Some(OpenString {
                target: Target::Key,
                slot: None,
                text: String::new(),
                units: 0,
                escape: String::new(),
                high_surrogate: None,
                path: None,
                change: None,
            });
            return;
        }
        let slot = self.value_slot();
        let path = self.reported_path(slot.as_ref());
        self.place(slot.as_ref(), Value::String(String::new()), 1);
        let change = path.clone().map(|path| {
            self.report(JsonChange::Set {
                path,
                value: Value::String(String::new()),
            })
        });
        self.string = Some(OpenString {
            target: Target::Value,
            slot,
            text: String::new(),
            units: 0,
            escape: String::new(),
            high_surrogate: None,
            path,
            change,
        });
    }

    /// The path of a value at `slot` in the innermost open container, when its changes are reported.
    fn reported_path(&self, slot: Option<&Slot>) -> Option<JsonPath> {
        let segment = match slot? {
            Slot::Root => return Some(Vec::new()),
            Slot::Member(key) => JsonPathSegment::Key(key.clone()),
            Slot::Element(index) => JsonPathSegment::Index(*index),
        };
        let frame = self.stack.last()?;
        if !frame.reports_inside {
            return None;
        }
        let mut path = frame.path.clone()?;
        path.push(segment);
        Some(path)
    }

    /// Record `change`; returns its index among the piece's changes.
    fn report(&mut self, change: JsonChange) -> usize {
        self.changes.push(change);
        self.changes.len() - 1
    }

    /// Continue an escape with `char`; returns false when `char` is not part of it and must be read normally.
    fn continue_escape(&mut self, open: &mut OpenString, char: char) -> bool {
        if open.escape == "\\" {
            if let Some(decoded) = simple_escape(char) {
                open.escape.clear();
                self.append_string(open, decoded);
                return true;
            }
            if char == 'u' {
                open.escape.push('u');
                return true;
            }
            // Invalid escape: keep the backslash as text and read the character normally, as repair_json() does.
            open.escape.clear();
            self.append_string(open, "\\");
            return false;
        }
        if char.is_ascii_hexdigit() {
            open.escape.push(char);
            if open.escape.len() < 6 {
                return true;
            }
            let code = u16::from_str_radix(&open.escape[2..], 16).unwrap_or(0xfffd);
            open.escape.clear();
            self.append_code_unit(open, code);
            return true;
        }
        // `\u` without four hex digits: keep it as text and read the character normally, as repair_json() does.
        let literal = std::mem::take(&mut open.escape);
        self.append_string(open, &literal);
        false
    }

    /// Append one decoded `\uXXXX` code unit, joining surrogate pairs; an unpaired half becomes U+FFFD.
    fn append_code_unit(&mut self, open: &mut OpenString, code: u16) {
        if let Some(high) = open.high_surrogate.take() {
            if is_low_surrogate(code) {
                let scalar =
                    0x10000 + ((u32::from(high) - 0xd800) << 10) + (u32::from(code) - 0xdc00);
                let mut buffer = [0; 4];
                let decoded = char::from_u32(scalar).map_or(REPLACEMENT_CHARACTER, |char| {
                    &*char.encode_utf8(&mut buffer)
                });
                self.push_string(open, decoded);
                return;
            }
            self.push_string(open, REPLACEMENT_CHARACTER);
        }
        if is_high_surrogate(code) {
            open.high_surrogate = Some(code);
            // Snapshots show the waiting half as U+FFFD.
            if open.target == Target::Value && open.slot.is_some() {
                self.dirty = true;
            }
            return;
        }
        let mut buffer = [0; 4];
        let decoded = char::from_u32(u32::from(code)).map_or(REPLACEMENT_CHARACTER, |char| {
            &*char.encode_utf8(&mut buffer)
        });
        self.push_string(open, decoded);
    }

    fn append_string(&mut self, open: &mut OpenString, text: &str) {
        self.flush_surrogate(open);
        self.push_string(open, text);
    }

    /// A high surrogate that no low half follows becomes U+FFFD.
    fn flush_surrogate(&mut self, open: &mut OpenString) {
        if open.high_surrogate.take().is_some() {
            self.push_string(open, REPLACEMENT_CHARACTER);
        }
    }

    fn push_string(&mut self, open: &mut OpenString, text: &str) {
        open.text.push_str(text);
        open.units += utf16_len(text);
        if open.target != Target::Value {
            return;
        }
        if open.slot.is_some() {
            self.dirty = true;
        }
        let Some(path) = &open.path else {
            return;
        };
        // Extend this string's newest change while nothing came after it; otherwise report an append.
        if let Some(index) = open.change
            && index + 1 == self.changes.len()
        {
            match &mut self.changes[index] {
                JsonChange::Set {
                    value: Value::String(value),
                    ..
                } => value.push_str(text),
                JsonChange::Append { text: appended, .. } => appended.push_str(text),
                JsonChange::Set { .. } => {}
            }
            return;
        }
        open.change = Some(self.report(JsonChange::Append {
            path: path.clone(),
            text: text.to_owned(),
        }));
    }

    fn end_string(&mut self, mut open: OpenString) {
        self.flush_surrogate(&mut open);
        self.string = None;
        if open.target == Target::Key {
            if let Some(frame) = self.stack.last_mut() {
                frame.key = Some(open.text);
                frame.phase = Phase::Colon;
            }
            return;
        }
        let cost = string_cost(open.units);
        self.place(open.slot.as_ref(), Value::String(open.text), cost);
        self.value_ended();
    }

    fn end_scalar(&mut self) {
        let token = std::mem::take(&mut self.scalar);
        let slot = self.scalar_slot.take();
        if let Some(value) = scalar_value(&token) {
            let path = self.reported_path(slot.as_ref());
            if let Some(path) = path {
                self.report(JsonChange::Set {
                    path,
                    value: value.clone(),
                });
            }
            self.place(slot.as_ref(), value, 1);
        }
        self.value_ended();
    }

    /// The value of the unterminated scalar at the end of the text, if it shows.
    fn pending_scalar(&self) -> Option<Pending> {
        let slot = self.scalar_slot.as_ref()?;
        let token = &self.scalar;
        if token.is_empty() || utf16_len(token) > MAX_PENDING_SCALAR_LENGTH {
            return None;
        }
        let value = pending_scalar_value(token)?;
        Some(Pending {
            slot: slot.clone(),
            value,
        })
    }

    fn open_container(&mut self, container: JsonContainer) {
        let slot = self.value_slot();
        let path = self.reported_path(slot.as_ref());
        let is_array = container.is_array();
        // A placeholder until the container closes; snapshots put a copy of the open container there.
        self.place(slot.as_ref(), Value::Null, 1);
        let reports_inside = path
            .as_ref()
            .is_some_and(|path| path.len() < MAX_REPORTED_DEPTH);
        // A fresh container: the working one keeps changing, and a change never does.
        if let Some(path) = &path {
            let value = if is_array {
                Value::Array(Vec::new())
            } else {
                Value::Object(Map::new())
            };
            self.report(JsonChange::Set {
                path: path.clone(),
                value,
            });
        }
        self.stack.push(Frame {
            container,
            slot,
            path,
            reports_inside,
            cost: 1,
            key: None,
            phase: if is_array { Phase::Value } else { Phase::Key },
        });
        self.path_cost += 1;
        self.dirty = true;
    }

    fn close_container(&mut self) {
        // A stray closer outside any container is ignored.
        let Some(frame) = self.stack.pop() else {
            return;
        };
        self.path_cost -= frame.cost;
        self.dirty = true;
        let value = frame.container.into_value();
        // Too deep to report inside: the whole value, final now that it is closed.
        if let Some(path) = frame.path
            && !frame.reports_inside
        {
            self.report(JsonChange::Set {
                path,
                value: clone_deep(&value),
            });
        }
        self.place(frame.slot.as_ref(), value, frame.cost);
        self.value_ended();
    }

    /// A value in the innermost open container, or the root value when there is none, has ended.
    fn value_ended(&mut self) {
        match self.stack.last_mut() {
            // Text after the root value is ignored, but only once a root value exists.
            None => {
                if self.root.is_some() {
                    self.done = true;
                }
            }
            Some(frame) => frame.phase = Phase::Comma,
        }
    }

    /// Set the value at `slot` in the open path; nothing for a value in an invalid position. `cost` is the value's
    /// `value_cost`.
    fn place(&mut self, slot: Option<&Slot>, value: Value, cost: usize) {
        let Some(slot) = slot else {
            drop_deep(value);
            return;
        };
        self.dirty = true;
        let frame = match slot {
            Slot::Root => {
                if let Some(old) = self.root.replace(value) {
                    drop_deep(old);
                }
                return;
            }
            _ => match self.stack.last_mut() {
                Some(frame) => frame,
                None => {
                    drop_deep(value);
                    return;
                }
            },
        };
        let (added, removed, old) = match (slot, &mut frame.container) {
            (Slot::Element(index), JsonContainer::Array(elements)) => {
                if *index >= elements.len() {
                    elements.push(value);
                    (cost, 0, None)
                } else {
                    let old = std::mem::replace(&mut elements[*index], value);
                    (cost, value_cost(&old), Some(old))
                }
            }
            (Slot::Member(key), JsonContainer::Object(members)) => match members.get_mut(key) {
                Some(existing) => {
                    let old = std::mem::replace(existing, value);
                    (cost, value_cost(&old), Some(old))
                }
                None => {
                    let key_cost = utf16_len(key) / STRING_UNITS_PER_COST;
                    members.insert(key.clone(), value);
                    (cost + key_cost, 0, None)
                }
            },
            _ => {
                drop_deep(value);
                return;
            }
        };
        frame.cost = frame.cost + added - removed;
        self.path_cost = self.path_cost + added - removed;
        if let Some(old) = old {
            drop_deep(old);
        }
    }

    /// A fresh snapshot: copies of the open containers, innermost first, each holding the copy of its open child.
    fn copy_open_path(&mut self, pending: Option<Pending>) -> Option<Value> {
        let open_string = self
            .string
            .as_ref()
            .filter(|open| open.target == Target::Value)
            .and_then(|open| {
                let slot = open.slot.clone()?;
                let mut text = open.text.clone();
                if open.high_surrogate.is_some() {
                    text.push_str(REPLACEMENT_CHARACTER);
                }
                Some((slot, Value::String(text)))
            });
        if self.stack.is_empty() {
            if let Some(Pending {
                slot: Slot::Root,
                value,
            }) = pending
            {
                return Some(value);
            }
            if let Some((Slot::Root, value)) = open_string {
                return Some(value);
            }
            // A finished root is final: nothing is read after it, so it moves into the snapshot.
            if self.done {
                return self.root.take();
            }
            return self.root.as_ref().map(clone_deep);
        }
        let mut child: Option<Value> = None;
        let mut child_slot: Option<Slot> = None;
        let mut innermost = Some((pending, open_string));
        for frame in self.stack.iter().rev() {
            let mut copy = match &frame.container {
                JsonContainer::Object(members) => JsonContainer::Object(clone_members(members)),
                JsonContainer::Array(elements) => JsonContainer::Array(clone_elements(elements)),
            };
            if let Some((pending, open_string)) = innermost.take() {
                if let Some(pending) = pending {
                    set_slot(&mut copy, &pending.slot, pending.value);
                }
                if let Some((slot, value)) = open_string {
                    set_slot(&mut copy, &slot, value);
                }
            }
            match (child.take(), &child_slot) {
                (Some(value), Some(slot)) => set_slot(&mut copy, slot, value),
                (Some(value), None) => drop_deep(value),
                (None, _) => {}
            }
            child = Some(copy.into_value());
            child_slot = frame.slot.clone();
        }
        // The outermost open container is the root unless it sits in an invalid position.
        if matches!(child_slot, Some(Slot::Root)) {
            return child;
        }
        if let Some(child) = child {
            drop_deep(child);
        }
        self.root.as_ref().map(clone_deep)
    }
}

impl Drop for StreamingJsonParser {
    fn drop(&mut self) {
        if let Some(root) = self.root.take() {
            drop_deep(root);
        }
        if let Some(snapshot) = self.snapshot.take() {
            drop_deep(snapshot);
        }
        for frame in self.stack.drain(..) {
            drop_deep(frame.container.into_value());
        }
        for change in self.changes.drain(..) {
            if let JsonChange::Set { value, .. } = change {
                drop_deep(value);
            }
        }
    }
}

/// What `ToolCallArgumentsStream::replace` returns.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolCallArgumentsReplacement {
    /// The missing piece, when the complete text continues the text so far.
    pub delta: Option<String>,
    pub arguments: Arc<JsonObject>,
}

/// The arguments of one streaming tool call: the raw text, for the one full parse when the call ends, and a
/// `StreamingJsonParser` for the partial arguments in between. Providers keep one per call in their own stream state,
/// never on the content block, so the raw text never reaches partial messages or transcripts.
#[derive(Debug, Default)]
pub struct ToolCallArgumentsStream {
    text: String,
    parser: StreamingJsonParser,
    arguments: Arc<JsonObject>,
}

impl ToolCallArgumentsStream {
    pub fn new() -> Self {
        Self::default()
    }

    /// The raw argument text received so far.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Append a piece of argument text; returns the partial arguments, a new `Arc` whenever they changed.
    pub fn append(&mut self, delta: &str) -> Arc<JsonObject> {
        self.text.push_str(delta);
        self.parser.append(delta);
        self.partial()
    }

    /// Take the provider's complete argument text. When it continues the text so far, returns the missing piece as
    /// `delta`; otherwise starts over with `text`. Either way returns the partial arguments of `text`.
    pub fn replace(&mut self, text: &str) -> ToolCallArgumentsReplacement {
        if let Some(delta) = text.strip_prefix(self.text.as_str()) {
            let arguments = if delta.is_empty() {
                self.partial()
            } else {
                self.append(delta)
            };
            return ToolCallArgumentsReplacement {
                delta: Some(delta.to_owned()),
                arguments,
            };
        }
        self.text = String::new();
        self.parser = StreamingJsonParser::new();
        ToolCallArgumentsReplacement {
            delta: None,
            arguments: self.append(text),
        }
    }

    /// The final arguments: one full parse of the complete text, which reports malformed arguments.
    pub fn finish(&self) -> ParsedToolCallArguments {
        parse_tool_call_arguments(Some(&self.text))
    }

    fn partial(&mut self) -> Arc<JsonObject> {
        if let Some(snapshot) = self.parser.fresh_snapshot() {
            // Tool arguments are an object; any other partial value shows as no arguments yet.
            let arguments = match snapshot {
                Some(Value::Object(members)) => members,
                other => {
                    if let Some(other) = other {
                        drop_deep(other);
                    }
                    Map::new()
                }
            };
            let old = std::mem::replace(&mut self.arguments, Arc::new(arguments));
            if let Ok(old) = Arc::try_unwrap(old) {
                drop_deep(Value::Object(old));
            }
        }
        Arc::clone(&self.arguments)
    }
}

impl Drop for ToolCallArgumentsStream {
    fn drop(&mut self) {
        let arguments = std::mem::take(&mut self.arguments);
        if let Ok(arguments) = Arc::try_unwrap(arguments) {
            drop_deep(Value::Object(arguments));
        }
    }
}

fn simple_escape(char: char) -> Option<&'static str> {
    Some(match char {
        '"' => "\"",
        '\\' => "\\",
        '/' => "/",
        'b' => "\u{8}",
        'f' => "\u{c}",
        'n' => "\n",
        'r' => "\r",
        't' => "\t",
        _ => return None,
    })
}

fn is_delimiter(byte: u8) -> bool {
    matches!(
        byte,
        b' ' | b'\t' | b'\n' | b'\r' | b',' | b':' | b'{' | b'}' | b'[' | b']' | b'"'
    )
}

fn is_high_surrogate(code: u16) -> bool {
    (0xd800..0xdc00).contains(&code)
}

fn is_low_surrogate(code: u16) -> bool {
    (0xdc00..0xe000).contains(&code)
}

/// How a token reads as a number: `-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?`, or that pattern's mantissa followed
/// by an exponent without digits (the mantissa's end), or neither.
enum NumberToken {
    Complete,
    WithoutExponentDigits(usize),
    Invalid,
}

fn number_token(token: &str) -> NumberToken {
    let bytes = token.as_bytes();
    let digits = |mut index: usize| {
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        index
    };
    let mut index = 0;
    if bytes.first() == Some(&b'-') {
        index += 1;
    }
    match bytes.get(index) {
        Some(b'0') => index += 1,
        Some(b'1'..=b'9') => index = digits(index + 1),
        _ => return NumberToken::Invalid,
    }
    if bytes.get(index) == Some(&b'.') {
        let end = digits(index + 1);
        if end == index + 1 {
            return NumberToken::Invalid;
        }
        index = end;
    }
    let mantissa = index;
    if index == bytes.len() {
        return NumberToken::Complete;
    }
    if !matches!(bytes[index], b'e' | b'E') {
        return NumberToken::Invalid;
    }
    index += 1;
    if matches!(bytes.get(index), Some(b'+' | b'-')) {
        index += 1;
    }
    if index == bytes.len() {
        return NumberToken::WithoutExponentDigits(mantissa);
    }
    let end = digits(index);
    if end == index || end != bytes.len() {
        return NumberToken::Invalid;
    }
    NumberToken::Complete
}

/// `Number(token)` for a valid JSON number token, as `json_parse()` reads it; `null` beyond the `f64` range.
fn number_value(token: &str) -> Value {
    serde_json::from_str(token).unwrap_or(Value::Null)
}

fn literal_value(literal: &str) -> Option<Value> {
    match literal {
        "true" => Some(Value::Bool(true)),
        "false" => Some(Value::Bool(false)),
        "null" => Some(Value::Null),
        _ => None,
    }
}

const LITERALS: [&str; 3] = ["true", "false", "null"];

/// The value of a complete number or literal token; `None` for anything else, which is dropped.
fn scalar_value(token: &str) -> Option<Value> {
    if let Some(value) = literal_value(token) {
        return Some(value);
    }
    match number_token(token) {
        NumberToken::Complete => Some(number_value(token)),
        _ => None,
    }
}

/// The value an unterminated number or literal token shows.
fn pending_scalar_value(token: &str) -> Option<Value> {
    for literal in LITERALS {
        if literal.starts_with(token) {
            return literal_value(literal);
        }
    }
    match number_token(token) {
        NumberToken::Complete => Some(number_value(token)),
        NumberToken::WithoutExponentDigits(mantissa) => Some(number_value(&token[..mantissa])),
        NumberToken::Invalid => None,
    }
}

fn set_slot(container: &mut JsonContainer, slot: &Slot, value: Value) {
    match (slot, container) {
        (Slot::Element(index), JsonContainer::Array(elements)) => {
            if *index < elements.len() {
                drop_deep(std::mem::replace(&mut elements[*index], value));
            } else {
                elements.push(value);
            }
        }
        (Slot::Member(key), JsonContainer::Object(members)) => {
            if let Some(old) = members.insert(key.clone(), value) {
                drop_deep(old);
            }
        }
        _ => drop_deep(value),
    }
}

fn string_cost(units: usize) -> usize {
    1 + units / STRING_UNITS_PER_COST
}

/// What a copy of `value` costs: one per value, plus the string costs of its strings and keys.
fn value_cost(value: &Value) -> usize {
    let mut cost = 0;
    let mut stack = vec![value];
    while let Some(value) = stack.pop() {
        match value {
            Value::String(text) => cost += string_cost(utf16_len(text)),
            Value::Array(elements) => {
                cost += 1;
                stack.extend(elements);
            }
            Value::Object(members) => {
                cost += 1;
                for (key, member) in members {
                    cost += utf16_len(key) / STRING_UNITS_PER_COST;
                    stack.push(member);
                }
            }
            _ => cost += 1,
        }
    }
    cost
}

/// A copy of an open array's elements, with room for the pending element a snapshot adds.
fn clone_elements(elements: &[Value]) -> Vec<Value> {
    let mut copy = Vec::with_capacity(elements.len() + 1);
    copy.extend(elements.iter().map(clone_deep));
    copy
}

fn clone_members(members: &Map<String, Value>) -> Map<String, Value> {
    let mut copy = Map::with_capacity(members.len() + 1);
    for (key, member) in members {
        copy.insert(key.clone(), clone_deep(member));
    }
    copy
}

/// `value.clone()` without recursion.
fn clone_deep(value: &Value) -> Value {
    enum Task<'a> {
        Visit(&'a Value),
        Array(usize),
        Object(&'a Map<String, Value>),
    }
    match value {
        Value::Array(elements) if elements.iter().all(is_leaf) => return value.clone(),
        Value::Object(members) if members.values().all(is_leaf) => return value.clone(),
        Value::Array(_) | Value::Object(_) => {}
        _ => return value.clone(),
    }
    let mut tasks = vec![Task::Visit(value)];
    let mut built: Vec<Value> = Vec::new();
    while let Some(task) = tasks.pop() {
        match task {
            Task::Visit(Value::Array(elements)) => {
                tasks.push(Task::Array(elements.len()));
                tasks.extend(elements.iter().rev().map(Task::Visit));
            }
            Task::Visit(Value::Object(members)) => {
                tasks.push(Task::Object(members));
                tasks.extend(members.values().rev().map(Task::Visit));
            }
            Task::Visit(leaf) => built.push(leaf.clone()),
            Task::Array(length) => {
                let elements = built.split_off(built.len() - length);
                built.push(Value::Array(elements));
            }
            Task::Object(members) => {
                let values = built.split_off(built.len() - members.len());
                built.push(Value::Object(members.keys().cloned().zip(values).collect()));
            }
        }
    }
    built.pop().unwrap_or(Value::Null)
}

fn is_leaf(value: &Value) -> bool {
    !matches!(value, Value::Array(_) | Value::Object(_))
}

/// Drop `value` without recursion, so a deeply nested value doesn't overflow the stack.
fn drop_deep(value: Value) {
    match &value {
        Value::Array(elements) if elements.iter().all(is_leaf) => return,
        Value::Object(members) if members.values().all(is_leaf) => return,
        Value::Array(_) | Value::Object(_) => {}
        _ => return,
    }
    let mut stack = vec![value];
    while let Some(mut value) = stack.pop() {
        match &mut value {
            Value::Array(elements) => {
                stack.extend(elements.drain(..).filter(|value| !is_leaf(value)))
            }
            Value::Object(members) => stack.extend(
                std::mem::take(members)
                    .into_iter()
                    .map(|(_, member)| member)
                    .filter(|value| !is_leaf(value)),
            ),
            _ => {}
        }
    }
}
