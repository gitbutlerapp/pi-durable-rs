//! JSON Schema validation (drafts 2020-12 and 7) without eval: compile() builds a schema into plain closures once.
//! The builders return plain JSON Schema objects typed with the values they accept.

pub mod annotations;
pub mod builders;
pub mod checks;
pub mod coerce;
pub mod compiler;
pub mod explain;
pub mod formats;
pub mod resolver;
pub mod shared;
pub mod typebox_errors;
pub mod typebox_static;
pub mod types;
pub mod validator;

pub use builders::{
    HasStatic, Optional, Properties, Property, Schema, Static, arr, bigint, bool, bytes, int, lit,
    map, nul, nullable, num, obj, one_of, opt, recursive, str, tuple, union, unknown, unsafe_,
};
pub use checks::deep_equal as equal;
pub use types::{
    Check, CompileError, CompileOptions, Draft, FormatCheck, JsonSchema, ParseResult,
    StackOverflow, ValidationError,
};
pub use validator::{CoercingValidator, Validator, compile};

/// Runs the README's example as a doctest.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
