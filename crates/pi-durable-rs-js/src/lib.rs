//! JSON text, numbers and string lengths exactly as JavaScript computes them.
//!
//! The other crates call it wherever the TypeScript pi uses `JSON.stringify`, `JSON.parse`, `Number(string)`,
//! `Number.prototype.toString`, `Number.prototype.toFixed`, `String.prototype.trim` (and `trimStart`, `trimEnd`, the
//! regular expression `\s`), or `.length`, `.slice` and `.substring` on strings, and
//! `AbortController` and `AbortSignal` wherever it uses those globals, and `Date.now()`, `performance.now()`,
//! `Math.random()` and `crypto.getRandomValues()` (`globals`), so a test runner can fix the clock and randomness.
//! [`SharedText`] is the append-only shared string that pi-ai's streamed partials and chord's JSON strings hold, where
//! JavaScript keeps immutable strings that concatenation does not copy.
//!
//! # Features
//!
//! - `test-hooks`: unstable, and only for the tests of this workspace. It adds test hooks, `globals::set_globals` and
//!   `globals::set_thread_globals`, which these docs hide. It has no semver guarantee and may change or go away in any
//!   release.

#![warn(missing_docs)]

pub mod abort;
pub mod depth;
pub mod globals;
mod json;
mod json_parse;
mod number;
mod shared_text;
mod string;
mod utf16;
mod utf8_decoder;

pub use abort::{
    AbortController, AbortOnDrop, AbortReason, AbortSignal, DomException, RemoveListenerOnDrop,
};
pub use depth::{DropDeep, MAX_DEPTH, StackOverflow, drop_deep, from_value};
pub use json::{
    array_index, js_string, object_entries, stringify, stringify_pretty, stringify_with_gap,
    to_string, to_string_pretty, try_stringify,
};
pub use json_parse::{JsonSyntaxError, from_slice, from_str, json_parse};
pub use number::{number_to_fixed, number_to_radix_string, number_to_string, string_to_number};
pub use shared_text::{SharedText, WeakText};
pub use string::{
    REGEX_NOT_WHITESPACE, REGEX_WHITESPACE, collapse_whitespace, is_js_whitespace, locale_compare,
    trim, trim_end, trim_start,
};
pub use utf8_decoder::Utf8Decoder;
pub use utf16::{
    byte_to_utf16_offset, utf16_len, utf16_slice, utf16_substring, utf16_to_byte_offset,
};

/// Runs the README's example as a doctest.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
