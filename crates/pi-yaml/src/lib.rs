//! A port of the parse path of the `yaml` npm package 2.9.0 (`YAML.parse(src)` with default options), which
//! pi-coding-agent's frontmatter.ts uses. One Rust file per upstream file of `yaml/dist` where practical; the module
//! docs name each source.
//!
//! [`parse`] returns what `YAML.parse` returns, as a [`Value`], or the error it throws, with the same message.
//!
//! Types JavaScript has but JSON does not:
//! - `.inf`, `-.inf` and `.nan` are `Value::Number` with the f64 infinities and NaN; [`Value::to_json`] makes them
//!   `null`, as `JSON.stringify` does.
//! - `!!timestamp` gives `Value::Date` (milliseconds), `!!binary` a `Value::Buffer`, `!!set` a `Value::Set`, `!!omap`
//!   a `Value::Map`, and an explicit `!!merge` key outside a map `Value::Symbol`. [`Value::to_json`] writes them as
//!   `JSON.stringify` does: the ISO date string, `{"type":"Buffer","data":[...]}`, `{}` and `{}`, and leaves a symbol
//!   out. pi-coding-agent's frontmatter.rs maps them its own way, so that none reads as a string (see its docs).
//!
//! Positions count chars internally; error messages give lines and columns in UTF-16 code units, as upstream's.
//!
//! Deviations from upstream:
//! - Nodes keep only the comments and blank lines that the stringify of collection keys writes, and warnings are
//!   dropped (`YAML.parse` only logs them).
//! - Every alias holds a copy of its anchor's value rather than the same object, and an alias inside its own anchor
//!   (`&a [*a]`) gives an empty collection where JavaScript gives a cyclic object; see value.rs.
//! - A `%YAML 1.1` directive does not switch to the yaml-1.1 schema (schema/tags.rs).
//! - `Date` keys are written in UTC, where JavaScript's `Date.toString` uses the local time zone (nodes/to_js.rs).
//! - Lone surrogate escapes in double-quoted scalars become U+FFFD (compose/resolve_flow_scalar.rs).
//! - Nesting deeper than [`MAX_DEPTH`] collections fails with a resource exhaustion error, where JavaScript's limit
//!   is its call stack.

pub mod compose;
pub mod doc;
pub mod errors;
pub mod nodes;
pub mod parse;
pub mod public_api;
pub mod schema;
pub mod stringify;
pub mod value;

pub use errors::YamlError;
pub use public_api::parse;
pub use value::Value;

/// The deepest nesting of collections the composer accepts. Upstream composes collections until JavaScript's call
/// stack runs out, at about 900 to 1,700 levels on Node, and reports a `RESOURCE_EXHAUSTION` error with the message
/// "Maximum call stack size exceeded" at the collection it was composing; the port does the same at this depth.
pub const MAX_DEPTH: usize = 1000;

/// Runs a step of a recursion on a stack with room for it: deep documents recurse more than a thread's stack holds.
pub(crate) fn with_stack<R>(f: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, f)
}
