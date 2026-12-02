//! Port of packages/ai/src/utils/streaming-json.ts at upstream 0b251093e.
//!
//! Incremental, tolerant parsing of JSON text that arrives in pieces, such as streamed tool-call arguments.
//!
//! `StreamingJsonParser::append()` reads each piece once, so a stream costs time and memory linear in its length, and
//! `snapshot()` returns the value of the text read so far. Snapshots are `SharedJson` values and never change once
//! returned: the parser copies the containers that are still open (the "open path") into every new snapshot and shares
//! completed containers and strings. The rules for incomplete text follow `parse_streaming_json()`:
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
//! Cost: copying the open path costs its member and element count. Each `append()` earns copy credit proportional to
//! its length plus a constant; `snapshot()` spends it and returns the previous snapshot while the open path costs more
//! than the credit. So a document that keeps a very large container open (thousands of elements) shows a preview that
//! lags a little behind the text, and no input makes the total work grow faster than the text.
//!
//! Deviations:
//! - Snapshots are `SharedJson`, not `serde_json::Value`: a JSON tree whose containers sit behind `Arc` and whose
//!   strings are prefixes of shared append-only buffers, so a snapshot shares what JavaScript shares (finished
//!   containers, every string, the unterminated one included) and costs what upstream's costs. `SharedJson::to_value()`
//!   converts a snapshot to a `serde_json::Value` at the edge, in time linear in its size.
//!   `ToolCallArgumentsStream` returns the partial arguments as an `Arc<SharedObject>`, the same `Arc` while they did
//!   not change (upstream compares object identity).
//! - `append()` returns the changes as a slice the parser owns until the next piece. Their values are
//!   `serde_json::Value`s.
//! - A Rust string can't hold a lone surrogate. A `\uXXXX` escape of a high surrogate waits for the low half; changes
//!   report the pair once it is complete, and an unpaired half becomes U+FFFD, as `String::from_utf16_lossy` writes
//!   it. A snapshot shows a high surrogate whose low half has not arrived as U+FFFD, where upstream shows the lone half.
//! - Numbers are the values `serde_json` reads from the token, so they equal what `json_parse()` returns for the same
//!   text. A number out of the `f64` range, `Infinity` in JavaScript, reads as `null`, as `JSON.stringify` writes it.
//! - Values are converted and dropped without recursion, so a document nested 200,000 levels deep doesn't overflow
//!   the stack.
//! - `__proto__` is an ordinary key in a Rust map; upstream's `setMember` works around JavaScript prototypes.

use std::fmt;
use std::sync::Arc;

use indexmap::IndexMap;
use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

pub(crate) use pi_js::drop_deep;
use pi_js::utf16_len;

use crate::types::{JsonObject, JsonValue, SharedText};
use crate::utils::json_parse::{ParsedToolCallArguments, parse_tool_call_arguments};

/// The members of a `SharedJson` object, in insertion order.
pub type SharedObject = IndexMap<Arc<str>, SharedJson>;

/// A JSON value whose containers and strings are shared, so a new snapshot shares everything the text read since did
/// not change, as JavaScript objects are shared. A snapshot never changes once returned.
#[derive(Clone, Default)]
pub enum SharedJson {
    #[default]
    Null,
    Bool(bool),
    Number(serde_json::Number),
    String(SharedString),
    Array(Arc<Vec<SharedJson>>),
    Object(Arc<SharedObject>),
}

/// A string of a snapshot: a [`SharedText`] that the parser extends while the string is open, so every snapshot of an
/// open string shares one buffer. The prefix never changes.
#[derive(Clone)]
pub struct SharedString {
    text: SharedText,
    /// A high surrogate whose low half has not arrived ends the string, shown as U+FFFD (see the module comment).
    lone_surrogate: bool,
}

impl SharedString {
    /// A finished string.
    pub fn new(text: impl Into<SharedText>) -> Self {
        Self {
            text: text.into(),
            lone_surrogate: false,
        }
    }

    /// Run `read` on the text. A string that ends with a waiting high surrogate shows it as U+FFFD.
    pub fn with_str<R>(&self, read: impl FnOnce(&str) -> R) -> R {
        if self.lone_surrogate {
            read(&format!("{}{REPLACEMENT_CHARACTER}", self.text))
        } else {
            read(&self.text)
        }
    }

    /// The text, a clone that shares its buffer, unless it ends with a waiting high surrogate.
    pub fn shared_text(&self) -> SharedText {
        if self.lone_surrogate {
            SharedText::from(format!("{}{REPLACEMENT_CHARACTER}", self.text))
        } else {
            self.text.clone()
        }
    }
}

impl From<SharedText> for SharedString {
    fn from(text: SharedText) -> Self {
        Self::new(text)
    }
}

impl fmt::Display for SharedString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)?;
        if self.lone_surrogate {
            f.write_str(REPLACEMENT_CHARACTER)?;
        }
        Ok(())
    }
}

impl fmt::Debug for SharedString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.to_string(), f)
    }
}

impl PartialEq for SharedString {
    fn eq(&self, other: &Self) -> bool {
        // Two prefixes of one buffer are equal exactly when they are equally long.
        self.lone_surrogate == other.lone_surrogate
            && (self.text.ptr_eq(&other.text) || self.text == other.text)
    }
}

impl PartialEq<str> for SharedString {
    fn eq(&self, other: &str) -> bool {
        self.with_str(|text| text == other)
    }
}

impl SharedJson {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn is_object(&self) -> bool {
        matches!(self, Self::Object(_))
    }

    pub fn is_string(&self) -> bool {
        matches!(self, Self::String(_))
    }

    pub fn as_array(&self) -> Option<&[SharedJson]> {
        match self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&SharedObject> {
        match self {
            Self::Object(members) => Some(members),
            _ => None,
        }
    }

    pub fn as_string(&self) -> Option<&SharedString> {
        match self {
            Self::String(text) => Some(text),
            _ => None,
        }
    }

    /// The member `key` of an object.
    pub fn get(&self, key: &str) -> Option<&SharedJson> {
        self.as_object()?.get(key)
    }

    /// JavaScript's `===`: containers by identity, primitives by value.
    pub fn same(&self, other: &SharedJson) -> bool {
        match (self, other) {
            (Self::Array(left), Self::Array(right)) => Arc::ptr_eq(left, right),
            (Self::Object(left), Self::Object(right)) => Arc::ptr_eq(left, right),
            (Self::Array(_) | Self::Object(_), _) | (_, Self::Array(_) | Self::Object(_)) => false,
            _ => self == other,
        }
    }

    /// The `serde_json::Value` with the same content, built without recursion.
    pub fn to_value(&self) -> Value {
        build_value(Visit::Value(self))
    }

    fn from_scalar(value: Value) -> Self {
        match value {
            Value::Bool(value) => Self::Bool(value),
            Value::Number(number) => Self::Number(number),
            Value::String(text) => Self::String(SharedString::new(text)),
            // Scalars only: containers never come through here.
            Value::Null | Value::Array(_) | Value::Object(_) => Self::Null,
        }
    }
}

impl From<Value> for SharedJson {
    /// The same content with shared containers and strings, built without recursion.
    fn from(value: Value) -> Self {
        enum Task {
            Visit(Value),
            Array(usize),
            Object(Vec<String>),
        }
        let mut tasks = vec![Task::Visit(value)];
        let mut built: Vec<SharedJson> = Vec::new();
        while let Some(task) = tasks.pop() {
            match task {
                Task::Visit(Value::Array(items)) => {
                    tasks.push(Task::Array(items.len()));
                    tasks.extend(items.into_iter().rev().map(Task::Visit));
                }
                Task::Visit(Value::Object(members)) => {
                    let (keys, values): (Vec<String>, Vec<Value>) = members.into_iter().unzip();
                    tasks.push(Task::Object(keys));
                    tasks.extend(values.into_iter().rev().map(Task::Visit));
                }
                Task::Visit(scalar) => built.push(Self::from_scalar(scalar)),
                Task::Array(length) => {
                    let items = built.split_off(built.len() - length);
                    built.push(Self::Array(Arc::new(items)));
                }
                Task::Object(keys) => {
                    let values = built.split_off(built.len() - keys.len());
                    built.push(Self::Object(Arc::new(
                        keys.into_iter().map(Arc::from).zip(values).collect(),
                    )));
                }
            }
        }
        built.pop().unwrap_or_default()
    }
}

/// The members of `members` as a `SharedObject`, built without recursion.
pub fn shared_object_from(members: JsonObject) -> SharedObject {
    match &mut SharedJson::from(Value::Object(members)) {
        SharedJson::Object(members) => Arc::unwrap_or_clone(std::mem::take(members)),
        _ => SharedObject::new(),
    }
}

/// The members of `members` as a `JsonObject`, built without recursion.
pub fn shared_object_value(members: &SharedObject) -> JsonObject {
    match build_value(Visit::Object(members)) {
        Value::Object(members) => members,
        _ => Map::new(),
    }
}

#[derive(Clone, Copy)]
enum Visit<'a> {
    Value(&'a SharedJson),
    Object(&'a SharedObject),
}

fn build_value(root: Visit<'_>) -> Value {
    enum Task<'a> {
        Visit(Visit<'a>),
        Array(usize),
        Object(&'a SharedObject),
    }
    let mut tasks = vec![Task::Visit(root)];
    let mut built: Vec<Value> = Vec::new();
    while let Some(task) = tasks.pop() {
        match task {
            Task::Visit(Visit::Value(SharedJson::Array(items))) => {
                tasks.push(Task::Array(items.len()));
                tasks.extend(
                    items
                        .iter()
                        .rev()
                        .map(|item| Task::Visit(Visit::Value(item))),
                );
            }
            Task::Visit(Visit::Value(SharedJson::Object(members))) => {
                tasks.push(Task::Visit(Visit::Object(members)));
            }
            Task::Visit(Visit::Object(members)) => {
                tasks.push(Task::Object(members));
                tasks.extend(
                    members
                        .values()
                        .rev()
                        .map(|member| Task::Visit(Visit::Value(member))),
                );
            }
            Task::Visit(Visit::Value(leaf)) => built.push(match leaf {
                SharedJson::Bool(value) => Value::Bool(*value),
                SharedJson::Number(number) => Value::Number(number.clone()),
                SharedJson::String(text) => Value::String(text.to_string()),
                _ => Value::Null,
            }),
            Task::Array(length) => {
                let items = built.split_off(built.len() - length);
                built.push(Value::Array(items));
            }
            Task::Object(members) => {
                let values = built.split_off(built.len() - members.len());
                built.push(Value::Object(
                    members
                        .keys()
                        .map(|key| key.to_string())
                        .zip(values)
                        .collect(),
                ));
            }
        }
    }
    built.pop().unwrap_or(Value::Null)
}

impl PartialEq for SharedJson {
    /// Deep equality as `toEqual` checks it, found without recursion: a value nests as deep as the text it was read
    /// from.
    fn eq(&self, other: &Self) -> bool {
        let mut pending = vec![(self, other)];
        while let Some(pair) = pending.pop() {
            let equal = match pair {
                (Self::Null, Self::Null) => true,
                (Self::Bool(left), Self::Bool(right)) => left == right,
                (Self::Number(left), Self::Number(right)) => left == right,
                (Self::String(left), Self::String(right)) => left == right,
                (Self::Array(left), Self::Array(right)) => {
                    if !Arc::ptr_eq(left, right) {
                        if left.len() != right.len() {
                            return false;
                        }
                        pending.extend(left.iter().zip(right.iter()));
                    }
                    true
                }
                (Self::Object(left), Self::Object(right)) => {
                    Arc::ptr_eq(left, right) || push_members(left, right, &mut pending)
                }
                _ => false,
            };
            if !equal {
                return false;
            }
        }
        true
    }
}

/// Whether two objects have the same keys, whatever their order, with each pair of members pushed onto `pending` to
/// compare.
fn push_members<'v>(
    left: &'v SharedObject,
    right: &'v SharedObject,
    pending: &mut Vec<(&'v SharedJson, &'v SharedJson)>,
) -> bool {
    if left.len() != right.len() {
        return false;
    }
    for (key, member) in left {
        match right.get(key) {
            Some(other) => pending.push((member, other)),
            None => return false,
        }
    }
    true
}

/// Deep equality of two objects as `toEqual` checks it, found without recursion.
pub fn shared_objects_equal(left: &SharedObject, right: &SharedObject) -> bool {
    let mut pending = Vec::new();
    push_members(left, right, &mut pending)
        && pending.into_iter().all(|(member, other)| member == other)
}

impl fmt::Debug for SharedJson {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = self.to_value();
        let text = pi_js::stringify(&value);
        drop_deep(value);
        f.write_str(&text)
    }
}

impl Serialize for SharedJson {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_value().serialize(serializer)
    }
}

impl Drop for SharedJson {
    /// Drop without recursion, so a deeply nested value doesn't overflow the stack: the children of containers only
    /// this value holds move onto a list and drop one by one.
    fn drop(&mut self) {
        let mut stack = Vec::new();
        detach_children(self, &mut stack);
        while let Some(mut value) = stack.pop() {
            detach_children(&mut value, &mut stack);
        }
    }
}

fn detach_children(value: &mut SharedJson, stack: &mut Vec<SharedJson>) {
    match value {
        SharedJson::Array(items) => {
            if let Some(items) = Arc::get_mut(items) {
                stack.extend(items.drain(..).filter(is_container));
            }
        }
        SharedJson::Object(members) => {
            if let Some(members) = Arc::get_mut(members) {
                stack.extend(
                    members
                        .drain(..)
                        .map(|(_, member)| member)
                        .filter(is_container),
                );
            }
        }
        _ => {}
    }
}

fn is_container(value: &SharedJson) -> bool {
    matches!(value, SharedJson::Array(_) | SharedJson::Object(_))
}

/// Where a value sits in its parent; absent for a value in an invalid position, which is read but dropped.
#[derive(Clone, Debug)]
enum Slot {
    Root,
    Member(Arc<str>),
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
    Object(SharedObject),
    Array(Vec<SharedJson>),
}

impl JsonContainer {
    fn into_value(self) -> SharedJson {
        match self {
            Self::Object(members) => SharedJson::Object(Arc::new(members)),
            Self::Array(elements) => SharedJson::Array(Arc::new(elements)),
        }
    }

    fn is_array(&self) -> bool {
        matches!(self, Self::Array(_))
    }

    /// `container.slice()` or `{ ...container }`: the members and elements are shared, so it costs their count. An
    /// array gets room for the pending element a snapshot adds.
    fn copy(&self) -> Self {
        match self {
            Self::Object(members) => Self::Object(members.clone()),
            Self::Array(elements) => {
                let mut copy = Vec::with_capacity(elements.len() + 1);
                copy.extend_from_slice(elements);
                Self::Array(copy)
            }
        }
    }

    /// `setSlot`: set the value at `slot`; nothing for a slot of the other kind of container.
    fn set(&mut self, slot: &Slot, value: SharedJson) {
        match (slot, self) {
            (Slot::Element(index), Self::Array(elements)) => {
                if let Some(element) = elements.get_mut(*index) {
                    *element = value;
                } else {
                    elements.push(value);
                }
            }
            (Slot::Member(key), Self::Object(members)) => {
                members.insert(Arc::clone(key), value);
            }
            _ => {}
        }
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
    /// Members or elements; what a copy of the container costs.
    size: usize,
    /// Objects: the key read last, where the member value goes.
    key: Option<Arc<str>>,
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
    /// The text read so far, shared with the snapshots that show it.
    text: SharedText,
    /// Escape read so far: "" for none, otherwise a backslash and up to five more characters.
    escape: String,
    /// A decoded high surrogate waiting for its low half.
    high_surrogate: Option<u16>,
    /// Where a value string sits, when its changes are reported.
    path: Option<JsonPath>,
    /// The index in the piece's changes of the change this string extends, while it is the newest change.
    change: Option<usize>,
}

impl OpenString {
    fn new(target: Target, slot: Option<Slot>, path: Option<JsonPath>) -> Self {
        Self {
            target,
            slot,
            text: SharedText::new(),
            escape: String::new(),
            high_surrogate: None,
            path,
            change: None,
        }
    }

    /// The text read so far, as a snapshot shows it.
    fn view(&self) -> SharedString {
        SharedString {
            text: self.text.clone(),
            lone_surrogate: self.high_surrogate.is_some(),
        }
    }
}

/// The value of an unterminated number or literal at the end of the text.
struct Pending {
    slot: Slot,
    value: SharedJson,
}

// Changes are reported at most this deep, so a path costs O(1) to build.
const MAX_REPORTED_DEPTH: usize = 32;

// Copy credit per append and per appended character. The floor keeps small documents fresh at every snapshot.
const CREDIT_PER_APPEND: usize = 256;
const CREDIT_PER_CHARACTER: usize = 8;
// An unterminated number longer than this is not shown until it ends, so `snapshot()` stays cheap.
const MAX_PENDING_SCALAR_LENGTH: usize = 64;

const REPLACEMENT_CHARACTER: &str = "\u{FFFD}";

/// Incremental, tolerant JSON parser; see the module comment for its rules and costs.
#[derive(Debug, Default)]
pub struct StreamingJsonParser {
    root: Option<SharedJson>,
    done: bool,
    stack: Vec<Frame>,
    string: Option<OpenString>,
    scalar: String,
    scalar_slot: Option<Slot>,
    /// Sum of `size + 1` over the open path: what a fresh snapshot copies.
    path_cost: usize,
    credit: usize,
    dirty: bool,
    snapshot: Option<SharedJson>,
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

    /// The value of the text read so far: `None` before a value starts, otherwise a value that never changes
    /// afterwards. Returns the previous snapshot while the text read since did not change the value, or while a fresh
    /// copy of the open path is not yet paid for (see the module comment).
    pub fn snapshot(&mut self) -> Option<&SharedJson> {
        if self.dirty {
            let pending = self.pending_scalar();
            let cost = self.path_cost + usize::from(pending.is_some());
            if cost <= self.credit {
                self.credit -= cost;
                self.dirty = false;
                self.snapshot = self.copy_open_path(pending);
            }
        }
        self.snapshot.as_ref()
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
            '{' => self.open_container(JsonContainer::Object(SharedObject::new())),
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
            return Some(Slot::Member(Arc::clone(key)));
        }
        None
    }

    fn start_string(&mut self) {
        // A missing comma is tolerated: `{"a": 1 "b": 2}` reads the second member.
        if let Some(frame) = self.stack.last()
            && !frame.container.is_array()
            && matches!(frame.phase, Phase::Key | Phase::Comma)
        {
            self.string = Some(OpenString::new(Target::Key, None, None));
            return;
        }
        let slot = self.value_slot();
        let path = self.reported_path(slot.as_ref());
        let mut open = OpenString::new(Target::Value, slot, path);
        self.place(open.slot.as_ref(), SharedJson::String(open.view()));
        open.change = open.path.clone().map(|path| {
            self.report(JsonChange::Set {
                path,
                value: Value::String(String::new()),
            })
        });
        self.string = Some(open);
    }

    /// The path of a value at `slot` in the innermost open container, when its changes are reported.
    fn reported_path(&self, slot: Option<&Slot>) -> Option<JsonPath> {
        let segment = match slot? {
            Slot::Root => return Some(Vec::new()),
            Slot::Member(key) => JsonPathSegment::Key(key.to_string()),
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
        // Snapshots hold prefixes of the text, so it only grows.
        open.text.push_str(text);
        if open.target != Target::Value {
            return;
        }
        // Upstream places the longer text in the open path here; a snapshot takes `open.view()` instead.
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
                frame.key = Some(Arc::from(open.text.as_str()));
                frame.phase = Phase::Colon;
            }
            return;
        }
        self.place(open.slot.as_ref(), SharedJson::String(open.view()));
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
            self.place(slot.as_ref(), SharedJson::from_scalar(value));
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
            value: SharedJson::from_scalar(value),
        })
    }

    fn open_container(&mut self, container: JsonContainer) {
        let slot = self.value_slot();
        let path = self.reported_path(slot.as_ref());
        let is_array = container.is_array();
        // A placeholder until the container closes; snapshots put a copy of the open container there.
        self.place(slot.as_ref(), SharedJson::Null);
        let reports_inside = path
            .as_ref()
            .is_some_and(|path| path.len() < MAX_REPORTED_DEPTH);
        self.stack.push(Frame {
            container,
            slot,
            path: path.clone(),
            reports_inside,
            size: 0,
            key: None,
            phase: if is_array { Phase::Value } else { Phase::Key },
        });
        self.path_cost += 1;
        self.dirty = true;
        // A fresh container: the working one keeps changing, and a change never does.
        if let Some(path) = path {
            let value = if is_array {
                Value::Array(Vec::new())
            } else {
                Value::Object(Map::new())
            };
            self.report(JsonChange::Set { path, value });
        }
    }

    fn close_container(&mut self) {
        // A stray closer outside any container is ignored.
        let Some(frame) = self.stack.pop() else {
            return;
        };
        self.path_cost -= frame.size + 1;
        self.dirty = true;
        let value = frame.container.into_value();
        // Too deep to report inside: the whole value, final now that it is closed.
        if let Some(path) = frame.path
            && !frame.reports_inside
        {
            self.report(JsonChange::Set {
                path,
                value: value.to_value(),
            });
        }
        // Upstream's open path holds the container itself; here it replaces the placeholder.
        self.place(frame.slot.as_ref(), value);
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

    /// Set the value at `slot` in the open path; nothing for a value in an invalid position.
    fn place(&mut self, slot: Option<&Slot>, value: SharedJson) {
        let Some(slot) = slot else {
            return;
        };
        self.dirty = true;
        if let Slot::Root = slot {
            self.root = Some(value);
            return;
        }
        let Some(frame) = self.stack.last_mut() else {
            return;
        };
        let added = match (slot, &mut frame.container) {
            (Slot::Element(index), JsonContainer::Array(elements)) => {
                match elements.get_mut(*index) {
                    Some(element) => {
                        *element = value;
                        false
                    }
                    None => {
                        elements.push(value);
                        true
                    }
                }
            }
            (Slot::Member(key), JsonContainer::Object(members)) => match members.get_mut(&**key) {
                Some(member) => {
                    *member = value;
                    false
                }
                None => {
                    members.insert(Arc::clone(key), value);
                    true
                }
            },
            _ => false,
        };
        if added {
            frame.size += 1;
            self.path_cost += 1;
        }
    }

    /// A fresh snapshot: copies of the open containers, innermost first, each holding the copy of its open child.
    fn copy_open_path(&self, pending: Option<Pending>) -> Option<SharedJson> {
        // Upstream keeps the open string's text in the open path; here the snapshot takes a view of it.
        let open_string = self
            .string
            .as_ref()
            .filter(|open| open.target == Target::Value)
            .and_then(|open| Some((open.slot.clone()?, SharedJson::String(open.view()))));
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
            return self.root.clone();
        }
        let mut child: Option<SharedJson> = None;
        let mut child_slot: Option<Slot> = None;
        let mut innermost = Some((pending, open_string));
        for frame in self.stack.iter().rev() {
            let mut copy = frame.container.copy();
            if let Some((pending, open_string)) = innermost.take() {
                if let Some(pending) = pending {
                    copy.set(&pending.slot, pending.value);
                }
                if let Some((slot, value)) = open_string {
                    copy.set(&slot, value);
                }
            }
            if let (Some(value), Some(slot)) = (child.take(), &child_slot) {
                copy.set(slot, value);
            }
            child = Some(copy.into_value());
            child_slot = frame.slot.clone();
        }
        // The outermost open container is the root unless it sits in an invalid position.
        if matches!(child_slot, Some(Slot::Root)) {
            return child;
        }
        self.root.clone()
    }
}

impl Drop for StreamingJsonParser {
    fn drop(&mut self) {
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
    pub arguments: Arc<SharedObject>,
}

/// The arguments of one streaming tool call: the raw text, for the one full parse when the call ends, and a
/// `StreamingJsonParser` for the partial arguments in between. Providers keep one per call in their own stream state,
/// never on the content block, so the raw text never reaches partial messages or transcripts.
#[derive(Debug, Default)]
pub struct ToolCallArgumentsStream {
    text: String,
    parser: StreamingJsonParser,
    snapshot: Option<SharedJson>,
    arguments: Arc<SharedObject>,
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
    pub fn append(&mut self, delta: &str) -> Arc<SharedObject> {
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

    fn partial(&mut self) -> Arc<SharedObject> {
        let snapshot = self.parser.snapshot();
        let unchanged = match (snapshot, &self.snapshot) {
            (None, None) => true,
            (Some(snapshot), Some(previous)) => snapshot.same(previous),
            _ => false,
        };
        if !unchanged {
            self.snapshot = snapshot.cloned();
            // Tool arguments are an object; any other partial value shows as no arguments yet.
            self.arguments = match snapshot {
                Some(SharedJson::Object(members)) => Arc::clone(members),
                _ => Arc::default(),
            };
        }
        Arc::clone(&self.arguments)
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
    pi_js::from_str(token).unwrap_or(Value::Null)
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
