//! Port of packages/schema/src/index.ts at upstream 0b251093e.
//!
//! JSON Schema validation (drafts 2020-12 and 7) without eval: compile() builds a schema into plain closures once.
//! The builders return plain JSON Schema objects typed with the values they accept.
//!
//! Not exported yet: `CoercingValidator` (task schema-coerce ports coerce.ts).

pub mod annotations;
pub mod builders;
pub mod checks;
pub mod coerce;
pub mod compiler;
pub mod explain;
pub mod formats;
pub mod resolver;
pub mod shared;
pub mod typebox_static;
pub mod types;
pub mod validator;

pub use builders::{
    HasStatic, Optional, Properties, Property, Schema, Static, arr, bigint, bool, bytes, int, lit, map, nul, nullable,
    num, obj, one_of, opt, recursive, str, tuple, union, unknown, unsafe_,
};
pub use checks::deep_equal as equal;
pub use types::{Check, CompileError, CompileOptions, Draft, FormatCheck, JsonSchema, ParseResult, ValidationError};
pub use validator::{Validator, compile};
