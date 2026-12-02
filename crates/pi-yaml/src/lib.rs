//! A port of the parse path of the `yaml` npm package 2.9.0 (`YAML.parse(src)` with default options), which
//! pi-coding-agent's frontmatter.ts uses. One Rust file per upstream file of `yaml/dist` where practical; the module
//! docs name each source.
//!
//! [`parse`] returns what `YAML.parse` returns, as a [`Parsed`] value with the heap of objects it refers to, or the
//! error it throws, with the same message. Every alias of an anchor refers to the same object, as in JavaScript
//! (value.rs).
//!
//! Types JavaScript has but JSON does not:
//! - `.inf`, `-.inf` and `.nan` are `Value::Number` with the f64 infinities and NaN; [`Parsed::to_json`] makes them
//!   `null`, as `JSON.stringify` does.
//! - `!!timestamp` gives a `Date` object (milliseconds), `!!binary` a `Buffer`, `!!set` a `Set`, `!!omap` a `Map`,
//!   and an explicit `!!merge` key outside a map `Value::Symbol`. [`Parsed::to_json`] writes them as
//!   `JSON.stringify` does: the ISO date string, `{"type":"Buffer","data":[...]}`, `{}` and `{}`, and leaves a symbol
//!   out.
//!
//! Positions count chars internally; error messages give lines and columns in UTF-16 code units, as upstream's.
//!
//! Deviations from upstream:
//! - Nodes keep only the comments and blank lines that the stringify of collection keys writes, and warnings are
//!   dropped (`YAML.parse` only logs them).
//! - A `%YAML 1.1` directive does not switch to the yaml-1.1 schema (schema/tags.rs).
//! - `Date` keys are written in UTC, where JavaScript's `Date.toString` uses the local time zone (nodes/to_js.rs).
//! - Lone surrogate escapes in double-quoted scalars become U+FFFD (compose/resolve_flow_scalar.rs).
//! - Upstream composes nested collections until JavaScript's call stack runs out. The port models that stack with
//!   the depths Node 24 reached ([`STACK_SIZE`]); merges have their own limit (nodes/to_js.rs).
//! - `Alias.resolve` and `getAliasCount` find alias targets in one pass instead of one scan per alias
//!   (nodes/to_js.rs).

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
pub use value::{Heap, Object, ObjectId, Parsed, Property, Value};

/// The call stack of upstream's composer, in units of [`StackFrame::cost`].
///
/// Upstream composes nested collections recursively (`composeNode`, `composeCollection`, `resolveBlockMap` and
/// the others). When the call stack runs out, V8 throws `RangeError: Maximum call stack size exceeded`, and the
/// `try` in `composeNode` of an enclosing collection catches it and reports a `RESOURCE_EXHAUSTION` error with
/// that message at its collection token. `YAML.parse` throws that error.
///
/// How deep that is depends on V8's frame sizes, which depend on how warm its compiled code is, and on how deep
/// the caller already is. The port uses what Node 24.22.3 did with its default stack on the real call path: a fresh
/// process that calls the skills loader (`loadSkillsFromDir`) from a module's top level on one SKILL.md whose
/// frontmatter is one nested collection. Each depth ran in a fresh process five times
/// (`evidence/yaml-stack-depth.txt` has the script and the results):
///
/// | Collection | Deepest that always parsed | Reported at, for deeper documents |
/// | --- | --- | --- |
/// | Flow sequence `[[...]]` | 727 | The collection at depth 727, one level up |
/// | Flow map `{a: {a: ...}}` | 744 | The collection that overflowed |
/// | Block sequence `- - - x` | 855 | The collection that overflowed |
/// | Block map, one key per line, each nested in the one before | 836 | The collection one level up |
///
/// Each collection costs `STACK_SIZE / deepest`, so a document of one kind fails one level past that kind's depth,
/// and a document that mixes kinds fails where its costs add up past the stack. Node's own limit varied: a flow map
/// of 745 levels parsed in three runs of five, the block map that overflowed was reported at depths 835 to 838,
/// and the flow map at 744 or 745, and an earlier script that differed only in its file names parsed flow
/// sequences one level deeper. At 855 levels of block sequences Node reported a different error, `Invalid regular
/// expression: /(.*?)(?<![ \t])[ \t]*\r?\n/sy: Stack overflow`, where the port parses. Mixing kinds changes V8's
/// frames: alternating flow sequences and flow maps parsed to 727 levels, where this model allows 735.
pub const STACK_SIZE: u64 = 1_000_000_000;

/// What a collection costs on upstream's call stack, and which enclosing collection catches an overflow in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StackFrame {
    pub cost: u64,
    /// How many levels up from the collection that overflows the `composeNode` that catches it is.
    pub catch_back: usize,
}

const FLOW_SEQ_FRAME: StackFrame = StackFrame {
    cost: STACK_SIZE / 727,
    catch_back: 1,
};
const FLOW_MAP_FRAME: StackFrame = StackFrame {
    cost: STACK_SIZE / 744,
    catch_back: 0,
};
const BLOCK_SEQ_FRAME: StackFrame = StackFrame {
    cost: STACK_SIZE / 855,
    catch_back: 0,
};
const BLOCK_MAP_FRAME: StackFrame = StackFrame {
    cost: STACK_SIZE / 836,
    catch_back: 1,
};

/// The frame of a collection token (`block-map`, `block-seq` or `flow-collection`).
pub(crate) fn stack_frame(token: &parse::cst::Token) -> StackFrame {
    use parse::cst::TokenType;
    match token.ty {
        TokenType::BlockMap => BLOCK_MAP_FRAME,
        TokenType::BlockSeq => BLOCK_SEQ_FRAME,
        _ if token
            .flow_start
            .as_ref()
            .is_some_and(|start| start.source == "{") =>
        {
            FLOW_MAP_FRAME
        }
        _ => FLOW_SEQ_FRAME,
    }
}

/// Runs a step of a recursion on a stack with room for it: deep documents recurse more than a thread's stack holds.
pub(crate) fn with_stack<R>(f: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(128 * 1024, 4 * 1024 * 1024, f)
}
