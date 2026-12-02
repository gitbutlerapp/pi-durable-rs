//! Port of packages/ai/src/utils/validation.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream caches one compiled validator per schema object in a `WeakMap`. A Rust tool owns its schema as a JSON
//!   value, with no identity to key on, so the cache keys on the schema's JSON text and holds at most
//!   `VALIDATOR_CACHE_LIMIT` validators, dropping all of them when it is full.
//! - The thrown `Error`s are [`ToolValidationError`], with the same messages. A schema pi-schema cannot compile
//!   fails with its compile error, as upstream's `compile()` throws, and a parse() that recurses too deeply fails
//!   with pi-schema's `StackOverflow`, as upstream's throws its RangeError.
//! - `ToolCall.arguments` holds only objects, while upstream validates whatever a caller put there (a tool's
//!   `prepareArguments` repair may return any value). [`validate_tool_argument_value`] validates such a value in
//!   place of the call's arguments.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use pi_schema::formats::FORMATS;
use pi_schema::types::UnresolvedRefs;
use pi_schema::{
    CoercingValidator, CompileError, CompileOptions, ParseResult, StackOverflow, compile,
};

use crate::types::{JsonValue, Tool, ToolCall};
use crate::utils::streaming_json::drop_deep;

/// Why a tool call's arguments were refused.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ToolValidationError {
    #[error("Tool \"{0}\" not found")]
    NotFound(String),
    #[error("Invalid arguments for tool \"{name}\": {error}")]
    InvalidArguments { name: String, error: String },
    #[error("{0}")]
    ValidationFailed(String),
    #[error(transparent)]
    Compile(#[from] CompileError),
    /// Upstream's `RangeError: Maximum call stack size exceeded` from parse(): a schema whose `$ref`s cycle without
    /// consuming the value, or arguments nested deeper than the validator walks.
    #[error(transparent)]
    StackOverflow(#[from] StackOverflow),
}

const VALIDATOR_CACHE_LIMIT: usize = 512;

// One compiled validator per schema: tool schemas are long-lived, so most calls find theirs.
static VALIDATOR_CACHE: LazyLock<Mutex<HashMap<String, Arc<CoercingValidator>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn get_validator(schema: &JsonValue) -> Result<Arc<CoercingValidator>, CompileError> {
    let key = pi_js::stringify(schema);
    if let Some(cached) = VALIDATOR_CACHE.lock().get(&key) {
        return Ok(cached.clone());
    }
    // A $ref that names nothing (a dangling definition in an MCP server's schema) rejects only values at its place,
    // instead of making every call of the tool fail.
    let options = CompileOptions {
        formats: Some(FORMATS.clone()),
        coerce: true,
        unresolved_refs: Some(UnresolvedRefs::Reject),
        ..CompileOptions::default()
    };
    let validator = Arc::new(
        compile(schema, &options)?
            .into_coercing()
            .expect("compiled with coerce: true"),
    );
    let mut cache = VALIDATOR_CACHE.lock();
    if cache.len() >= VALIDATOR_CACHE_LIMIT {
        cache.clear();
    }
    cache.insert(key, validator.clone());
    Ok(validator)
}

/// A pi-schema error path (a JSON Pointer) as the dotted path the model sees: `/edits/0/oldText` -> `edits.0.oldText`.
fn format_validation_path(pointer: &str) -> String {
    if pointer.is_empty() {
        return "root".to_owned();
    }
    pointer[1..]
        .split('/')
        .map(|segment| segment.replace("~1", "/").replace("~0", "~"))
        .collect::<Vec<_>>()
        .join(".")
}

/// Finds a tool by name and validates the tool call arguments against its JSON Schema.
/// Returns the validated arguments; fails if the tool is not found or validation fails.
pub fn validate_tool_call(
    tools: &[Tool],
    tool_call: &ToolCall,
) -> Result<JsonValue, ToolValidationError> {
    let Some(tool) = tools.iter().find(|tool| tool.name == tool_call.name) else {
        return Err(ToolValidationError::NotFound(tool_call.name.clone()));
    };
    validate_tool_arguments(tool, tool_call)
}

/// Validates tool call arguments against the tool's JSON Schema (any JSON Schema: pi-schema's builders, TypeBox, plain
/// objects). The arguments are coerced first (pi-schema's `parse()`): models often send `"42"` for a number, a single
/// value for an array, or `null` for an omitted optional property.
/// Returns the validated (and potentially coerced) arguments; fails with a formatted message if validation fails.
pub fn validate_tool_arguments(
    tool: &Tool,
    tool_call: &ToolCall,
) -> Result<JsonValue, ToolValidationError> {
    let arguments = tool_call.arguments.to_value();
    let result = validate_tool_argument_value(tool, tool_call, &arguments);
    // The arguments may nest deeper than a recursive drop has stack for.
    drop_deep(arguments);
    result
}

/// [`validate_tool_arguments`] of the call with `arguments` in place of its own, which may be any JSON value.
pub fn validate_tool_argument_value(
    tool: &Tool,
    tool_call: &ToolCall,
    arguments: &JsonValue,
) -> Result<JsonValue, ToolValidationError> {
    if let Some(error) = &tool_call.arguments_error {
        return Err(ToolValidationError::InvalidArguments {
            name: tool_call.name.clone(),
            error: error.clone(),
        });
    }
    // parse() returns a new value, so tools that modify their arguments never modify the tool call in the transcript.
    let errors = match get_validator(&tool.parameters)?.parse(arguments)? {
        ParseResult::Ok { value } => return Ok(value),
        ParseResult::Err { errors } => errors,
    };

    let errors = errors
        .iter()
        .map(|error| {
            format!(
                "  - {}: {}",
                format_validation_path(&error.path),
                error.message
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let error_message = format!(
        "Validation failed for tool \"{}\":\n{errors}\n\nReceived arguments:\n{}",
        tool_call.name,
        pi_js::stringify_pretty(arguments, 2)
    );

    Err(ToolValidationError::ValidationFailed(error_message))
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;

    fn tool(parameters: JsonValue) -> Tool {
        Tool {
            name: "t".into(),
            description: String::new(),
            parameters,
            constrained_sampling: None,
        }
    }

    /// `{ "a": [[...]] }` with `levels` arrays nested inside one another, built without recursion.
    fn nested(levels: usize) -> JsonValue {
        let mut value = json!([]);
        for _ in 1..levels {
            value = JsonValue::Array(vec![value]);
        }
        // Not `json!`, which serializes an expression it is given, recursively.
        JsonValue::Object(serde_json::Map::from_iter([("a".to_owned(), value)]))
    }

    fn call(arguments: JsonValue) -> ToolCall {
        let JsonValue::Object(arguments) = arguments else {
            panic!("arguments are an object");
        };
        ToolCall::new("c", "t", arguments)
    }

    // Upstream's parse() throws `RangeError: Maximum call stack size exceeded`, and validateToolArguments lets it
    // through to its caller, which reports its message.
    #[test]
    fn a_ref_cycle_that_consumes_nothing_fails_with_a_stack_overflow() {
        for parameters in [
            json!({ "$ref": "#" }),
            json!({ "$defs": { "a": { "$ref": "#/$defs/a" } }, "$ref": "#/$defs/a" }),
        ] {
            let error =
                validate_tool_arguments(&tool(parameters), &call(json!({ "a": 1 }))).unwrap_err();
            assert_eq!(error, ToolValidationError::StackOverflow(StackOverflow));
            assert_eq!(error.to_string(), "Maximum call stack size exceeded");
        }
    }

    #[test]
    fn arguments_nested_past_the_limit_fail_with_a_stack_overflow() {
        let parameters = json!({
            "type": "object",
            "properties": { "a": { "$ref": "#/$defs/list" } },
            "$defs": { "list": { "type": "array", "items": { "$ref": "#/$defs/list" } } },
        });
        let deep = call(nested(100_000));
        let error = validate_tool_arguments(&tool(parameters.clone()), &deep).unwrap_err();
        assert_eq!(error.to_string(), "Maximum call stack size exceeded");
        drop(deep);
        let within = nested(500);
        let valid = validate_tool_arguments(&tool(parameters), &call(within.clone())).unwrap();
        assert_eq!(valid, within);
    }

    #[test]
    fn formats_pointers_as_dotted_paths() {
        assert_eq!(format_validation_path(""), "root");
        assert_eq!(format_validation_path("/edits/0/a~1b~0c"), "edits.0.a/b~c");
    }
}
