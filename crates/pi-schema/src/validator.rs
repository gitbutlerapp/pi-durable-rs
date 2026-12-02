//! Port of packages/schema/src/validator.ts at upstream 0b251093e.
//!
//! compile(): a schema to a Validator, whose `check` is the fast boolean path and whose `errors` explains failures.
//!
//! Deviations:
//! - compile() returns a `Result` where upstream throws.
//! - The Validator owns a copy of its schema and options. Its explainer borrows them, so it is built per errors()
//!   call instead of kept (upstream resets the explainer's memo per call too, so the errors are the same).
//! - `Validator<T>`'s static type is not carried: a valid value is a `serde_json::Value`, and a builder's
//!   `Schema<T>` names the Rust type it deserializes into.
//! - compile() returns a `Validator` whatever the options; with `coerce: true` it is a `CoercingValidator` that
//!   `into_coercing()` returns, where upstream returns the subclass directly (TypeScript picks the type by an
//!   overload). `CoercingValidator` derefs to its `Validator`.
//! - The coercer is built per coerce() call, as the explainer is per errors() call (upstream resets its memo per call).

use std::sync::Arc;

use serde_json::Value;

use crate::coerce::Coercer;
use crate::compiler::Compiler;
use crate::explain::Explainer;
use crate::types::{Check, CompileError, CompileOptions, JsonSchema, ParseResult, ValidationError};

/// Compiles `schema` into a Validator. Fails if the schema is malformed or a `$ref` names nothing (register other
/// documents with `options.schemas`). The schema is read, never modified. With `coerce: true` the validator also
/// coerces and parses loosely typed input (see `Validator::into_coercing`).
pub fn compile(schema: &JsonSchema, options: &CompileOptions) -> Result<Validator, CompileError> {
    let check = compile_check(schema, options)?;
    Ok(Validator::new(schema.clone(), options.clone(), check))
}

/// A compiled schema.
#[derive(Clone)]
pub struct Validator {
    /// Whether `value` is valid. A plain function: it may be passed around without its validator.
    pub check: Check,
    schema: Arc<JsonSchema>,
    options: Arc<CompileOptions>,
}

impl std::fmt::Debug for Validator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Validator")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl Validator {
    pub fn new(schema: JsonSchema, options: CompileOptions, check: Check) -> Self {
        Validator {
            check,
            schema: Arc::new(schema),
            options: Arc::new(options),
        }
    }

    /// Whether `value` is valid.
    pub fn check(&self, value: &Value) -> bool {
        (self.check)(value)
    }

    /// Why `value` is invalid: one error per failing keyword, `[]` when it is valid.
    pub fn errors(&self, value: &Value) -> Vec<ValidationError> {
        if self.check(value) {
            return Vec::new();
        }
        let compiler = compiler(&self.schema, &self.options).expect("the schema compiled");
        let mut explainer = Explainer::new(compiler, &self.schema).expect("the schema compiled");
        explainer.errors(value)
    }

    /// `value` itself when it is valid, else its errors: check() and errors() in one result, without coercion.
    ///
    /// Not TypeBox's `Value.Parse`, which also clones, fills defaults, converts and strips undeclared properties
    /// before it checks. This only checks: the strict replacement where `Value.Parse` is used to validate (its other
    /// steps change nothing for a valid value of a schema without defaults or extra properties).
    pub fn validate(&self, value: &Value) -> ParseResult<Value> {
        if self.check(value) {
            ParseResult::Ok {
                value: value.clone(),
            }
        } else {
            ParseResult::Err {
                errors: self.errors(value),
            }
        }
    }

    /// The schema this validator was compiled from.
    pub fn schema(&self) -> &JsonSchema {
        &self.schema
    }

    /// The options this validator was compiled with.
    pub fn options(&self) -> &CompileOptions {
        &self.options
    }

    /// The validator as a `CoercingValidator` when it was compiled with `coerce: true`, else `None` (upstream's
    /// validator then has no `coerce` or `parse`).
    pub fn into_coercing(self) -> Option<CoercingValidator> {
        self.options
            .coerce
            .then_some(CoercingValidator { validator: self })
    }
}

/// A validator compiled with `coerce: true`: it also coerces loosely typed input towards the schema.
#[derive(Clone, Debug)]
pub struct CoercingValidator {
    validator: Validator,
}

impl std::ops::Deref for CoercingValidator {
    type Target = Validator;

    fn deref(&self) -> &Validator {
        &self.validator
    }
}

impl CoercingValidator {
    /// `value` coerced towards the schema: numeric strings to numbers, `"true"` to `true`, a single value to a
    /// one-item array, an optional `null` dropped, the first union branch the value converts to (the README lists
    /// every rule). Only the changed paths are copied, and `value` is never modified. Values that cannot be coerced
    /// stay as they are.
    pub fn coerce(&self, value: &Value) -> Value {
        let schema = &self.validator.schema;
        let compiler = compiler(schema, &self.validator.options).expect("the schema compiled");
        let mut coercer = Coercer::new(compiler, schema).expect("the schema compiled");
        coercer.coerce(value)
    }

    /// Coerces `value`, then checks it: the coerced value when it is valid, else its errors.
    pub fn parse(&self, value: &Value) -> ParseResult<Value> {
        self.validate(&self.coerce(value))
    }
}

fn compile_check(schema: &JsonSchema, options: &CompileOptions) -> Result<Check, CompileError> {
    compiler(schema, options)?.root()
}

/// Most schemas compile without tracking the dynamic scope; one with a bookended `$dynamicRef` compiles again with
/// it.
pub fn compiler<'a>(
    schema: &'a JsonSchema,
    options: &'a CompileOptions,
) -> Result<Compiler<'a>, CompileError> {
    let mut plain = Compiler::new(schema, options, false);
    match plain.root() {
        Ok(_) => Ok(plain),
        Err(CompileError::Restart) => Ok(Compiler::new(schema, options, true)),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_and_explains() {
        let validator = compile(&json!({ "type": "string" }), &CompileOptions::default()).unwrap();
        assert!(validator.check(&json!("a")));
        assert_eq!(
            validator.validate(&json!("a")),
            ParseResult::Ok { value: json!("a") }
        );
        assert!(compile(&json!(1), &CompileOptions::default()).is_err());
    }
}
