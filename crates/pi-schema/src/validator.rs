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
//! - check(), errors(), validate(), coerce() and parse() return `Err(StackOverflow)` where upstream's throw
//!   `RangeError: Maximum call stack size exceeded`: for a `$ref` cycle that consumes nothing, a value that recurses
//!   through more than `checks::MAX_DEPTH` references, and a value nested more than `MAX_DEPTH` levels deep given to
//!   coerce() or parse(). Upstream's `check` is a property holding a plain function; Rust's is a method, and
//!   check_fn() returns the plain function, which also returns the error.

use std::sync::Arc;

use serde_json::Value;

use crate::checks::{MAX_DEPTH, catch_overflow, clone_value, deeper_than};
use crate::coerce::Coercer;
use crate::compiler::Compiler;
use crate::explain::Explainer;
use crate::types::{
    Check, CompileError, CompileOptions, JsonSchema, ParseResult, StackOverflow, ValidationError,
};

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
    /// The compiled check. Call it through `check()`, which turns a walk past `MAX_DEPTH` into its error.
    check: Check,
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

    /// Whether `value` is valid. Fails with `StackOverflow` where upstream's throws a RangeError.
    pub fn check(&self, value: &Value) -> Result<bool, StackOverflow> {
        catch_overflow(|| (self.check)(value))
    }

    /// check() as a plain function: it may be passed around without its validator.
    pub fn check_fn(
        &self,
    ) -> impl Fn(&Value) -> Result<bool, StackOverflow> + Clone + Send + Sync + 'static {
        let check = self.check.clone();
        move |value: &Value| catch_overflow(|| check(value))
    }

    /// The compiled check, for telling which checks are shared (`Arc::ptr_eq`). Run it through check() or
    /// check_fn(): called directly, a walk past `MAX_DEPTH` gives false instead of its error.
    pub fn compiled_check(&self) -> &Check {
        &self.check
    }

    /// Why `value` is invalid: one error per failing keyword, `[]` when it is valid.
    pub fn errors(&self, value: &Value) -> Result<Vec<ValidationError>, StackOverflow> {
        if self.check(value)? {
            return Ok(Vec::new());
        }
        let compiler = compiler(&self.schema, &self.options).expect("the schema compiled");
        let mut explainer = Explainer::new(compiler, &self.schema).expect("the schema compiled");
        catch_overflow(|| explainer.errors(value))
    }

    /// `value` itself when it is valid, else its errors: check() and errors() in one result, without coercion.
    ///
    /// Not TypeBox's `Value.Parse`, which also clones, fills defaults, converts and strips undeclared properties
    /// before it checks. This only checks: the strict replacement where `Value.Parse` is used to validate (its other
    /// steps change nothing for a valid value of a schema without defaults or extra properties).
    pub fn validate(&self, value: &Value) -> Result<ParseResult<Value>, StackOverflow> {
        Ok(if self.check(value)? {
            ParseResult::Ok {
                value: clone_value(value),
            }
        } else {
            ParseResult::Err {
                errors: self.errors(value)?,
            }
        })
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
    ///
    /// Rust-only: a value nested more than `MAX_DEPTH` levels deep fails with `StackOverflow`. The coercer copies and
    /// compares the subtrees it walks, recursively, so it bounds their depth before it starts; upstream walks until
    /// V8's stack runs out.
    pub fn coerce(&self, value: &Value) -> Result<Value, StackOverflow> {
        if deeper_than(value, MAX_DEPTH) {
            return Err(StackOverflow);
        }
        let schema = &self.validator.schema;
        let compiler = compiler(schema, &self.validator.options).expect("the schema compiled");
        let mut coercer = Coercer::new(compiler, schema).expect("the schema compiled");
        catch_overflow(|| coercer.coerce(value))
    }

    /// Coerces `value`, then checks it: the coerced value when it is valid, else its errors.
    pub fn parse(&self, value: &Value) -> Result<ParseResult<Value>, StackOverflow> {
        self.validate(&self.coerce(value)?)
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
        assert_eq!(validator.check(&json!("a")), Ok(true));
        assert_eq!(
            validator.validate(&json!("a")),
            Ok(ParseResult::Ok { value: json!("a") })
        );
        assert!(compile(&json!(1), &CompileOptions::default()).is_err());
    }

    fn coercing(schema: &Value) -> CoercingValidator {
        let options = CompileOptions {
            coerce: true,
            ..CompileOptions::default()
        };
        compile(schema, &options).unwrap().into_coercing().unwrap()
    }

    /// `levels` arrays nested inside one another, built without recursion.
    fn nested_arrays(levels: usize) -> Value {
        let mut value = json!([]);
        for _ in 1..levels {
            value = Value::Array(vec![value]);
        }
        value
    }

    /// Drops `value` without recursion: dropping 100,000 nested arrays recursively overflows a test thread's stack.
    fn drop_nested(value: Value) {
        let mut stack = vec![value];
        while let Some(mut value) = stack.pop() {
            match &mut value {
                Value::Array(items) => stack.append(items),
                Value::Object(members) => {
                    stack.extend(std::mem::take(members).into_iter().map(|(_, v)| v))
                }
                _ => {}
            }
        }
    }

    // Upstream's check() throws `RangeError: Maximum call stack size exceeded` for each of these, and so do errors()
    // and parse(); coerce() cuts the cycle at its re-entry point and returns the value (Node 24 at the pin).
    #[test]
    fn a_ref_cycle_that_consumes_nothing_fails_with_a_stack_overflow() {
        for schema in [
            json!({ "$ref": "#" }),
            json!({ "$defs": { "a": { "$ref": "#/$defs/a" } }, "$ref": "#/$defs/a" }),
            json!({ "$dynamicAnchor": "a", "$dynamicRef": "#a" }),
            json!({ "$ref": "#", "unevaluatedProperties": false }),
            json!({ "not": { "$ref": "#" } }),
        ] {
            let validator = coercing(&schema);
            for value in [json!(1), json!("s"), json!({ "a": 1 }), json!(null)] {
                assert_eq!(
                    validator.check(&value),
                    Err(StackOverflow),
                    "{schema} {value}"
                );
                assert_eq!(validator.check_fn()(&value), Err(StackOverflow));
                assert_eq!(validator.errors(&value), Err(StackOverflow));
                assert_eq!(validator.validate(&value), Err(StackOverflow));
                assert_eq!(validator.coerce(&value), Ok(value.clone()));
                assert_eq!(validator.parse(&value), Err(StackOverflow));
                assert_eq!(
                    StackOverflow.to_string(),
                    "Maximum call stack size exceeded"
                );
            }
        }
        // A cycle that a branch never reaches fails only the values that reach it.
        let validator = coercing(&json!({ "anyOf": [{ "type": "string" }, { "$ref": "#" }] }));
        assert_eq!(validator.check(&json!("s")), Ok(true));
        assert_eq!(validator.check(&json!(1)), Err(StackOverflow));
        assert_eq!(
            validator.parse(&json!(1)),
            Ok(ParseResult::Ok { value: json!("1") })
        );
        // The thread's next call starts over.
        let plain = compile(
            &json!({ "items": { "$ref": "#" } }),
            &CompileOptions::default(),
        )
        .unwrap();
        assert_eq!(plain.check(&json!([[[]]])), Ok(true));
        assert_eq!(plain.check(&json!([[1, []]])), Ok(true));
    }

    #[test]
    fn a_value_nested_past_the_limit_fails_with_a_stack_overflow() {
        let validator =
            coercing(&json!({ "type": "array", "items": { "$ref": "#" }, "minItems": 1 }));
        let deep = nested_arrays(100_000);
        assert_eq!(validator.check(&deep), Err(StackOverflow));
        assert_eq!(validator.errors(&deep), Err(StackOverflow));
        assert_eq!(validator.validate(&deep), Err(StackOverflow));
        assert_eq!(validator.coerce(&deep), Err(StackOverflow));
        assert_eq!(validator.parse(&deep), Err(StackOverflow));
        drop_nested(deep);
        // Within the limit the walks recurse as deep as the value, on a stack that grows as they need.
        let within = nested_arrays(MAX_DEPTH - 1);
        assert_eq!(validator.check(&within), Ok(false));
        let errors = validator.errors(&within).unwrap();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].keyword, "minItems");
        // The innermost, empty array is the one that fails.
        assert_eq!(errors[0].path, "/0".repeat(MAX_DEPTH - 2));
        assert_eq!(validator.coerce(&within), Ok(within.clone()));
        assert!(matches!(
            validator.parse(&within),
            Ok(ParseResult::Err { .. })
        ));
        let open = coercing(&json!({ "type": "array", "items": { "$ref": "#" } }));
        assert_eq!(open.check(&within), Ok(true));
        assert_eq!(
            open.parse(&within),
            Ok(ParseResult::Ok {
                value: within.clone()
            })
        );
        // A schema that does not recurse into the value checks it at any depth.
        let any = compile(&json!({ "type": "array" }), &CompileOptions::default()).unwrap();
        let deep = nested_arrays(100_000);
        assert_eq!(any.check(&deep), Ok(true));
        let Ok(ParseResult::Ok { value }) = any.validate(&deep) else {
            panic!("a deep array is an array");
        };
        drop_nested(value);
        drop_nested(deep);
    }

    #[test]
    fn unique_items_compares_deeply_nested_items() {
        let validator =
            compile(&json!({ "uniqueItems": true }), &CompileOptions::default()).unwrap();
        let pair = Value::Array(vec![nested_arrays(100_000), nested_arrays(100_000)]);
        assert_eq!(validator.check(&pair), Ok(false));
        drop_nested(pair);
    }
}
