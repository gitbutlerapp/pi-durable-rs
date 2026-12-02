//! Port of packages/schema/src/types.ts at upstream 0b251093e.
//!
//! Public types: the schema accepted by compile(), its options, and the errors a failed value produces.
//!
//! Deviations: values are `serde_json::Value`, so a check takes `&Value`; JavaScript-only values (`undefined`, a
//! bigint, a Uint8Array) do not exist in Rust and no check sees one. `Check` is an `Arc` closure, so a shared check
//! is compared with `Arc::ptr_eq` where upstream compares functions with `===`.

use std::collections::HashMap;
use std::sync::Arc;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A JSON Schema: `true`, `false` or a schema object. Schemas come from tool definitions, MCP servers and other
/// untrusted sources, so compile() reads every keyword defensively instead of trusting a static shape.
pub type JsonSchema = Value;

/// A format check: whether `value` (a string) has the format.
pub type FormatCheck = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// The draft whose semantics apply.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Draft {
    /// "2020-12", the default.
    #[default]
    Draft2020_12,
    /// "7".
    Draft7,
}

/// What a `$ref` that names nothing does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UnresolvedRefs {
    /// compile() fails (the default).
    #[default]
    Throw,
    /// The reference compiles as `false`, so only values at that place fail, with the error "unresolved reference".
    Reject,
}

/// Options of compile().
#[derive(Clone, Default)]
pub struct CompileOptions {
    /// The draft whose semantics apply: "2020-12" (default) or "7".
    pub draft: Option<Draft>,
    /// Format name to check. Without it `format` is an annotation, as draft 2020-12 specifies. The standard formats
    /// are in `pi_schema::formats`.
    pub formats: Option<HashMap<String, FormatCheck>>,
    /// Schema documents by URI, for `$ref`s to other documents.
    pub schemas: Option<IndexMap<String, JsonSchema>>,
    /// Add `coerce()` and `parse()` to the validator, for loosely typed input (see the README's Coercion section).
    pub coerce: bool,
    /// What a `$ref` that names nothing (a missing definition, a document not in `schemas`) does: `Throw` (default)
    /// makes compile() fail; `Reject` compiles it as `false`, so only values at that place fail, with the error
    /// "unresolved reference".
    pub unresolved_refs: Option<UnresolvedRefs>,
}

/// The result of `parse()`: the coerced value when it is valid, else the errors of the coerced value.
#[derive(Clone, Debug, PartialEq)]
pub enum ParseResult<T> {
    /// `{ ok: true, value }`.
    Ok { value: T },
    /// `{ ok: false, errors }`.
    Err { errors: Vec<ValidationError> },
}

/// One failure of a value: where it is (a JSON Pointer, "" for the value itself), the failing keyword and a message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationError {
    pub path: String,
    pub keyword: String,
    pub message: String,
}

/// A schema object as compile() reads it: any keyword, of any value, checked where it is used.
pub type SchemaObject = serde_json::Map<String, Value>;

/// A compiled boolean check.
pub type Check = Arc<dyn Fn(&Value) -> bool + Send + Sync>;

/// Why compile() failed: the `Error` upstream throws, with its message.
///
/// Rust-only: upstream throws `Error`s (and a regex `SyntaxError`) with these messages; the compiler's internal
/// restart for `$dynamicRef` (upstream's thrown `RESTART` symbol) is the variant `Restart`, which never leaves
/// compile().
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CompileError {
    /// A malformed schema or a `$ref` that names nothing.
    #[error("{0}")]
    Invalid(String),
    /// A `pattern` or `patternProperties` key that is no regular expression.
    #[error(transparent)]
    Regex(#[from] crate::shared::InvalidRegex),
    /// Compile again, tracking the dynamic scope.
    #[error("restart")]
    Restart,
}

/// Rust-only: upstream's `RangeError: Maximum call stack size exceeded`, which check(), errors(), coerce() and parse()
/// throw for a `$ref` cycle that consumes nothing (`{ "$ref": "#" }`) or a value nested deeper than the call stack
/// holds. Rust counts the depth instead of overflowing its stack (`checks::MAX_DEPTH`) and returns this.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Maximum call stack size exceeded")]
pub struct StackOverflow;
