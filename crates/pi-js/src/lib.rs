//! JSON text, numbers and string lengths exactly as JavaScript computes them.
//!
//! No upstream counterpart: this crate is a deviation from the upstream mirror (PORTING.md, "Deviations from
//! upstream"). Ported code calls it wherever TypeScript uses `JSON.stringify`, `JSON.parse`, `Number(string)`,
//! `Number.prototype.toString`, `Number.prototype.toFixed`, `String.prototype.trim` (and `trimStart`, `trimEnd`, the regular expression `\s`), or `.length`, `.slice` and
//! `.substring` on strings, `TextDecoder` for UTF-8, and `AbortController` and `AbortSignal` wherever TypeScript uses
//! those globals, and `Date.now()`, `performance.now()`, `Math.random()` and `crypto.getRandomValues()` (`globals`), so a
//! test runner can fix the clock and randomness. [`SharedText`] is the append-only shared string that pi-ai's streamed
//! partials and chord's JSON strings hold, where JavaScript keeps immutable strings that concatenation does not copy.

pub mod abort;
pub mod depth;
pub mod globals;
mod json;
mod json_parse;
mod number;
mod shared_text;
mod string;
mod text_decoder;
mod utf16;

pub use abort::{
    AbortController, AbortOnDrop, AbortReason, AbortSignal, DomException, RemoveListenerOnDrop,
};
pub use depth::{DropDeep, MAX_DEPTH, StackOverflow, drop_deep, from_value};
pub use json::{
    array_index, stringify, stringify_pretty, stringify_with_gap, to_string, to_string_pretty,
    try_stringify,
};
pub use json_parse::{JsonSyntaxError, from_slice, from_str, json_parse};
pub use number::{number_to_fixed, number_to_radix_string, number_to_string, string_to_number};
pub use shared_text::{SharedText, WeakText};
pub use string::{
    REGEX_NOT_WHITESPACE, REGEX_WHITESPACE, is_js_whitespace, trim, trim_end, trim_start,
};
pub use text_decoder::{TextDecoder, TextDecoderOptions};
pub use utf16::{
    byte_to_utf16_offset, utf16_len, utf16_slice, utf16_substring, utf16_to_byte_offset,
};
