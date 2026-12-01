//! Port of packages/schema/src/typebox-static.ts at upstream 0b251093e.
//!
//! Upstream: the static types of TypeBox-built schemas, read from the type shapes TypeBox 1.x declares (`'~kind'`,
//! `'~optional'`, `'~readonly'`, `'~unsafe'`) without importing TypeBox, so `Static` also types tool arguments of
//! TypeBox schemas. Only the common kinds are mapped; every other kind (Intersect, Cyclic, Ref, ...) is `unknown`.
//!
//! Rust has no TypeBox: a TypeBox-built schema reaches Rust as JSON (a tool definition, a stored schema), and the
//! TypeScript type it computes has no Rust counterpart, so the value type of such a schema is the JSON value itself.
//! What the mapping says about valid values still holds at run time and is what the tests check: a schema of kind
//! `String` accepts exactly strings, `'~optional'` properties may be omitted, and so on.
//!
//! Not ported: `KindStatic`, `Primitives`, `ObjectStatic`, `Optional`, `Readonly`, `Simplify`, `RecordKey`: they are
//! TypeScript types with no run-time part.

use serde_json::Value;

/// The value type of a TypeBox schema: a JSON value (upstream maps the common kinds to TypeScript types).
pub type TypeBoxStatic = Value;
