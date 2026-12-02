//! Differential tests against TypeScript at the pin through pi-oracle.
//!
//! pi-schema's validation errors reach models as tool errors and its coerced values reach tools, so Rust must give
//! what upstream gives. Each test compiles a schema with the same options in Rust and in upstream's pi-schema
//! (`oracle/adapters/schema.mjs`) and compares, per value, `check()`, `errors()` and, with `coerce: true`,
//! `coerce()` and `parse()`; a schema that does not compile must fail with the same error name and message.
//!
//! The schemas are the JSON-Schema-Test-Suite's (every group of drafts 2020-12 and 7, with the options the
//! conformance tests use) and schemas proptest generates from the keywords tool schemas use. The values are the
//! suite's test values, mutated (a member replaced, removed or added, a number turned into its string, a value
//! wrapped in an array, ...), and generated values whose strings are the ones coercion reads ("42", "true", "null").
//!
//! Both sides compare as JSON text in JavaScript's form: the oracle returns `JSON.stringify` text, and the Rust
//! results go through `pi_js::stringify`. Values cross to TypeScript as `pi_js::stringify` text, so it reads the
//! numbers JavaScript would (`1.0` is `1`).
//!
//! `keyed_objects_match_typescript` and `index_keys_walk_first_as_in_typescript` give objects whose keywords and values
//! hold array-index keys after other keys, which JavaScript enumerates first.
//!
//! `typebox_errors_match_typebox` compares `pi_schema::typebox_errors` with TypeBox 1.3.27's `Compile(schema).Check`
//! and `.Errors`, as upstream's model-config.ts calls them, on generated schemas with only the keywords that file
//! ports.
//!
//! The property tests run `PROPTEST_CASES` cases, 2000 when it is not set; `scripts/deep-diff.sh` runs 100,000.
//! `PI_DIFF_TRACE=1` prints every generated case to stderr.
#![allow(dead_code)]

#[path = "../upstream/suite.rs"]
mod suite;

use std::sync::LazyLock;

use indexmap::IndexMap;
use pi_schema::formats::FORMATS;
use pi_schema::typebox_errors;
use pi_schema::types::{StackOverflow, UnresolvedRefs};
use pi_schema::{CompileError, CompileOptions, Draft, JsonSchema, ParseResult, compile};
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::{Config, TestCaseError};
use serde_json::{Map, Value, json};

use suite::{SuiteFile, suite_files, suite_schemas};

static FILES: LazyLock<Vec<SuiteFile>> = LazyLock::new(suite_files);
static SCHEMAS: LazyLock<IndexMap<String, JsonSchema>> = LazyLock::new(suite_schemas);

/// Every suite group as (file, group) indices into `FILES`.
static GROUPS: LazyLock<Vec<(usize, usize)>> = LazyLock::new(|| {
    FILES
        .iter()
        .enumerate()
        .flat_map(|(file, f)| (0..f.groups.len()).map(move |group| (file, group)))
        .collect()
});

const ADAPTER: &str = "./adapters/schema.mjs";

/// The compile options of one run, as both sides build them.
#[derive(Clone, Copy, Debug)]
struct Options {
    draft: Draft,
    /// pi-schema's standard formats (`FORMATS`, upstream's `formats`).
    formats: bool,
    /// The suite's remote documents and meta-schemas by URI.
    schemas: bool,
    coerce: bool,
    /// `unresolvedRefs: "reject"`, as pi-ai's tool validation compiles.
    reject: bool,
}

impl Options {
    /// The options the conformance tests compile a suite file with, plus `coerce` and `reject`.
    fn suite(file: &SuiteFile, coerce: bool, reject: bool) -> Self {
        Options {
            draft: file.draft,
            formats: file.name.contains("/optional/format/"),
            schemas: true,
            coerce,
            reject,
        }
    }

    fn rust(&self) -> CompileOptions {
        CompileOptions {
            draft: Some(self.draft),
            formats: self.formats.then(|| FORMATS.clone()),
            schemas: self.schemas.then(|| SCHEMAS.clone()),
            coerce: self.coerce,
            unresolved_refs: self.reject.then_some(UnresolvedRefs::Reject),
        }
    }

    fn upstream(&self) -> Value {
        json!({
            "draft": match self.draft {
                Draft::Draft2020_12 => "2020-12",
                Draft::Draft7 => "7",
            },
            "formats": self.formats,
            "schemas": self.schemas,
            "coerce": self.coerce,
            "unresolvedRefs": if self.reject { "reject" } else { "throw" },
        })
    }
}

fn errors_value(errors: &[pi_schema::ValidationError]) -> Value {
    serde_json::to_value(errors).expect("errors serialize")
}

/// The result, or `{threw: {name, message}}` for `StackOverflow`, where upstream's operation throws its RangeError.
fn or_threw(result: Result<Value, StackOverflow>) -> Value {
    result.unwrap_or_else(
        |error| json!({ "threw": { "name": "RangeError", "message": error.to_string() } }),
    )
}

/// What `run` returns, or `{threw: {name: "panic", message}}` if it panics, where upstream's operation would throw.
fn attempt(run: impl FnOnce() -> Value) -> Value {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
        Ok(value) => value,
        Err(payload) => {
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            json!({ "threw": { "name": "panic", "message": message } })
        }
    }
}

/// What the adapter's `run` returns, computed by Rust.
fn rust_run(schema: &JsonSchema, values: &[Value], options: Options) -> Value {
    let validator = match compile(schema, &options.rust()) {
        Ok(validator) => validator,
        Err(error) => {
            // Upstream throws an `Error`, and the `RegExp` constructor a `SyntaxError`.
            let name = match error {
                CompileError::Regex(_) => "SyntaxError",
                CompileError::Invalid(_) | CompileError::Restart => "Error",
            };
            return json!({
                "compiled": false,
                "error": { "name": name, "message": error.to_string() },
            });
        }
    };
    let coercing = validator.clone().into_coercing();
    let results: Vec<Value> = values
        .iter()
        .map(|value| {
            let mut result = Map::new();
            result.insert(
                "check".into(),
                attempt(|| or_threw(validator.check(value).map(|valid| json!(valid)))),
            );
            result.insert(
                "errors".into(),
                attempt(|| or_threw(validator.errors(value).map(|errors| errors_value(&errors)))),
            );
            if let Some(coercing) = &coercing {
                result.insert(
                    "coerced".into(),
                    attempt(|| or_threw(coercing.coerce(value))),
                );
                let parse = attempt(|| {
                    or_threw(coercing.parse(value).map(|parsed| match parsed {
                        ParseResult::Ok { value } => json!({ "ok": true, "value": value }),
                        ParseResult::Err { errors } => {
                            json!({ "ok": false, "errors": errors_value(&errors) })
                        }
                    }))
                });
                result.insert("parse".into(), parse);
            }
            Value::Object(result)
        })
        .collect();
    json!({ "compiled": true, "results": results })
}

/// Hands the suite's documents to the adapter once per test process.
fn upstream_documents() {
    static SET: LazyLock<()> = LazyLock::new(|| {
        let text = serde_json::to_string(&*SCHEMAS).expect("documents serialize");
        pi_oracle::Oracle::shared()
            .call(ADAPTER, "setSchemas", &[json!(text)])
            .expect("the oracle runs setSchemas");
    });
    LazyLock::force(&SET);
}

/// The adapter's `run` on upstream at the pin.
fn upstream_run(schema: &JsonSchema, values: &[Value], options: Options) -> Value {
    if options.schemas {
        upstream_documents();
    }
    let mut request = options.upstream();
    request["schema"] = schema.clone();
    request["values"] = Value::Array(values.to_vec());
    let text = pi_oracle::Oracle::shared()
        .call(ADAPTER, "run", &[json!(pi_js::stringify(&request))])
        .expect("the oracle runs run");
    serde_json::from_str(text.as_str().expect("JSON text")).expect("valid JSON")
}

/// Removes from both runs what differs by a deviation pi-schema's headers record:
/// - coerce.rs: a `patternProperties` key that is no regular expression, under a keyword compile() does not read
///   (`prefixItems` under draft 7), makes upstream's coerce() and parse() throw its SyntaxError; Rust skips it.
/// - checks.rs: where Rust's walk passes `MAX_DEPTH` and fails with `StackOverflow`, upstream's runs until V8's stack
///   runs out, and the RangeError may come up inside one of its catch-alls (the resolver's `resolve` with
///   `unresolvedRefs: "reject"`, `resolveUri`, `sharedRegex`) instead of failing the call: the walk then goes on with a
///   fallback, and what it returns depends on how much stack the oracle's process had left. The same schema and
///   value throw the RangeError in a fresh Node process. An operation that failed with `StackOverflow` in Rust is not
///   compared when upstream's did not throw.
fn without_known_deviations(rust: &mut Value, upstream: &mut Value) {
    let (Some(rust), Some(upstream)) = (
        rust.get_mut("results").and_then(Value::as_array_mut),
        upstream.get_mut("results").and_then(Value::as_array_mut),
    ) else {
        return;
    };
    for (rust, upstream) in rust.iter_mut().zip(upstream.iter_mut()) {
        let threw = |key: &str| {
            upstream.pointer(&format!("/{key}/threw/name")) == Some(&json!("SyntaxError"))
        };
        if threw("coerced") && threw("parse") {
            for result in [&mut *rust, &mut *upstream] {
                if let Some(result) = result.as_object_mut() {
                    result.shift_remove("coerced");
                    result.shift_remove("parse");
                }
            }
        }
        for key in ["check", "errors", "coerced", "parse"] {
            let range_error = |result: &Value| {
                result.pointer(&format!("/{key}/threw/name")) == Some(&json!("RangeError"))
            };
            if range_error(rust) && !range_error(upstream) {
                for result in [&mut *rust, &mut *upstream] {
                    if let Some(result) = result.as_object_mut() {
                        result.shift_remove(key);
                    }
                }
            }
        }
    }
}

/// Where Rust and TypeScript differ for `schema` and `values`, as a readable report, or `None`.
fn difference(schema: &JsonSchema, values: &[Value], options: Options) -> Option<String> {
    let mut rust = rust_run(schema, values, options);
    let mut upstream = upstream_run(schema, values, options);
    without_known_deviations(&mut rust, &mut upstream);
    report(schema, values, &rust, &upstream).map(|report| format!("options: {options:?}\n{report}"))
}

fn check(schema: &JsonSchema, values: &[Value], options: Options) -> Result<(), TestCaseError> {
    if std::env::var_os("PI_DIFF_TRACE").is_some() {
        eprintln!(
            "CASE {} {options:?} {}",
            pi_js::stringify(schema),
            pi_js::stringify(&json!(values))
        );
    }
    match difference(schema, values, options) {
        None => Ok(()),
        Some(report) => Err(TestCaseError::fail(report)),
    }
}

/// What the adapter's `typebox` returns, computed by `pi_schema::typebox_errors`.
fn rust_typebox(schema: &JsonSchema, values: &[Value]) -> Value {
    let results: Vec<Value> = values
        .iter()
        .map(|value| {
            json!({
                "check": attempt(|| json!(typebox_errors::check(schema, value))),
                "errors": attempt(|| {
                    Value::Array(
                        typebox_errors::errors(schema, value)
                            .into_iter()
                            .map(|error| {
                                json!({
                                    "keyword": error.keyword,
                                    "schemaPath": error.schema_path,
                                    "instancePath": error.instance_path,
                                    "params": error.params,
                                    "message": error.message,
                                })
                            })
                            .collect(),
                    )
                }),
            })
        })
        .collect();
    json!({ "compiled": true, "results": results })
}

/// `value` as the adapter reads it from `pi_js::stringify` text: `-0` becomes `0`.
fn as_javascript_reads(value: &Value) -> Value {
    pi_js::json_parse(&pi_js::stringify(value)).expect("stringify writes JSON")
}

/// The adapter's `typebox` on TypeBox 1.3.27, as upstream installs it at the pin.
fn upstream_typebox(schema: &JsonSchema, values: &[Value]) -> Value {
    let request = json!({ "schema": schema, "values": values });
    let text = pi_oracle::Oracle::shared()
        .call(ADAPTER, "typebox", &[json!(pi_js::stringify(&request))])
        .expect("the oracle runs typebox");
    serde_json::from_str(text.as_str().expect("JSON text")).expect("valid JSON")
}

/// A report of the values whose TypeBox results differ, or `None`.
fn report(schema: &JsonSchema, values: &[Value], rust: &Value, upstream: &Value) -> Option<String> {
    if pi_js::stringify(rust) == pi_js::stringify(upstream) {
        return None;
    }
    let mut report = format!("schema: {}\n", pi_js::stringify(schema));
    let results = |run: &Value| run.get("results").and_then(Value::as_array).cloned();
    match (results(rust), results(upstream)) {
        (Some(rust), Some(upstream)) => {
            for (index, value) in values.iter().enumerate() {
                let (rust, upstream) = (&rust[index], &upstream[index]);
                if pi_js::stringify(rust) != pi_js::stringify(upstream) {
                    report += &format!(
                        "value: {}\n  rust:       {}\n  typescript: {}\n",
                        pi_js::stringify(value),
                        pi_js::stringify(rust),
                        pi_js::stringify(upstream),
                    );
                }
            }
        }
        _ => {
            report += &format!(
                "rust:       {}\ntypescript: {}\n",
                pi_js::stringify(rust),
                pi_js::stringify(upstream)
            );
        }
    }
    Some(report)
}

/// Every group of the suite with its own test values, unchanged, with `coerce` as given. Collects every difference
/// before failing, so one run lists them all.
fn suite_values(coerce: bool, reject: bool) {
    let mut differences = Vec::new();
    for &(file, group) in GROUPS.iter() {
        let file = &FILES[file];
        let group = &file.groups[group];
        let values: Vec<Value> = group.tests.iter().map(|test| test.data.clone()).collect();
        if let Some(report) =
            difference(&group.schema, &values, Options::suite(file, coerce, reject))
        {
            differences.push(format!("{} > {}\n{report}", file.name, group.description));
        }
    }
    assert!(
        differences.is_empty(),
        "{} of {} groups differ:\n\n{}",
        differences.len(),
        GROUPS.len(),
        differences.join("\n")
    );
}

#[test]
fn suite_values_match_typescript() {
    suite_values(false, false);
}

#[test]
fn suite_values_coerced_match_typescript() {
    suite_values(true, true);
}

/// `$ref` cycles that consume nothing, directly, through definitions, `$dynamicRef`, an annotating schema and the
/// keywords that apply a subschema to the same value: upstream's check(), errors() and parse() throw
/// `RangeError: Maximum call stack size exceeded`, and Rust's return `StackOverflow`, which the comparison writes as
/// that RangeError. A cycle that only some values reach fails only those.
#[test]
fn consuming_nothing_cycles_match_typescript() {
    let schemas = [
        json!({ "$ref": "#" }),
        json!({ "$defs": { "a": { "$ref": "#/$defs/a" } }, "$ref": "#/$defs/a" }),
        json!({ "$defs": { "a": { "$ref": "#/$defs/b" }, "b": { "allOf": [{ "$ref": "#/$defs/a" }] } }, "$ref": "#/$defs/a" }),
        json!({ "$dynamicAnchor": "a", "$dynamicRef": "#a" }),
        json!({ "$ref": "#", "unevaluatedProperties": false }),
        json!({ "not": { "$ref": "#" } }),
        json!({ "anyOf": [{ "type": "string" }, { "$ref": "#" }] }),
        json!({ "oneOf": [{ "type": "integer" }, { "$ref": "#" }] }),
        json!({ "if": { "type": "object" }, "then": { "$ref": "#" } }),
        json!({ "type": "array", "items": { "anyOf": [{ "type": "integer" }, { "$ref": "#/items" }] } }),
        json!({ "properties": { "a": { "$ref": "#" } }, "allOf": [{ "$ref": "#/properties/a" }] }),
    ];
    let values = [
        json!(1),
        json!("s"),
        json!("3"),
        json!(null),
        json!({ "a": 1 }),
        json!({ "a": { "a": "x" } }),
        json!([1, "2", [3]]),
    ];
    let mut differences = Vec::new();
    for schema in &schemas {
        for (coerce, reject) in [(false, false), (true, true)] {
            let options = Options {
                draft: Draft::Draft2020_12,
                formats: false,
                schemas: false,
                coerce,
                reject,
            };
            if let Some(report) = difference(schema, &values, options) {
                differences.push(report);
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// Schemas and values whose objects hold an array-index key after another key. JavaScript enumerates the index key
/// first wherever upstream walks an object with `Object.keys`, `Object.entries` or for...in; `json!` keeps the
/// written order, so each case differs if Rust walks the map in insertion order.
#[test]
fn index_keys_walk_first_as_in_typescript() {
    let cases = [
        // Coercion converts a key by every matching pattern, in pattern order.
        (
            json!({ "patternProperties": { "x": { "type": "array" }, "1": { "type": "string" } } }),
            vec![json!({ "x1": 5 }), json!({ "x1": "5" })],
        ),
        // The first pattern that fails to compile gives the compile error.
        (
            json!({ "patternProperties": { "(": {}, "0": { "type": "strin" } } }),
            vec![json!({})],
        ),
        // Errors come in property order, and coercion follows it.
        (
            json!({
                "type": "object",
                "properties": { "b": { "type": "integer" }, "0": { "type": "string" } },
                "additionalProperties": { "type": "boolean" },
            }),
            vec![json!({ "b": "x", "0": 1, "c": 1, "2": 2 })],
        ),
        (
            json!({
                "dependentSchemas": { "b": { "required": ["x"] }, "1": { "required": ["y"] } },
                "dependentRequired": { "c": ["z"], "2": ["w"] },
            }),
            vec![json!({ "b": 1, "1": 2, "c": 3, "2": 4 })],
        ),
        // Two definitions with one `$id`: the one indexed last names it.
        (
            json!({
                "$defs": {
                    "a": { "$id": "http://example.com/s", "type": "string" },
                    "0": { "$id": "http://example.com/s", "type": "number" },
                },
                "$ref": "http://example.com/s",
            }),
            vec![json!("x"), json!(1), json!("1")],
        ),
        // Unevaluated properties and pattern errors in key order.
        (
            json!({
                "patternProperties": { "^b": { "type": "string" }, "1": { "type": "number" } },
                "unevaluatedProperties": { "type": "null" },
            }),
            vec![json!({ "b1": true, "c": 1, "1": "x", "3": 1 })],
        ),
    ];
    let mut differences = Vec::new();
    for (schema, values) in &cases {
        for options in [
            Options {
                draft: Draft::Draft2020_12,
                formats: false,
                schemas: false,
                coerce: true,
                reject: false,
            },
            Options {
                draft: Draft::Draft7,
                formats: false,
                schemas: false,
                coerce: true,
                reject: true,
            },
        ] {
            if let Some(report) = difference(schema, values, options) {
                differences.push(report);
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

// Values.

/// Strings coercion reads, strings formats and patterns test, and strings that are JSON Pointer escapes.
const STRINGS: &[&str] = &[
    "",
    "0",
    "1",
    "42",
    "-3",
    "1.5",
    "-0",
    "1e3",
    "1e400",
    " 7 ",
    "0x10",
    "Infinity",
    "NaN",
    "true",
    "false",
    "null",
    "TRUE",
    "yes",
    "abc",
    "foo",
    "bar",
    "[1]",
    "{}",
    "a/b",
    "~",
    "~1",
    "\u{e9}",
    "\u{1f600}",
    "2024-01-31",
    "2024-01-31T12:00:00Z",
    "12:00:00Z",
    "foo@example.com",
    "example.com",
    "127.0.0.1",
    "::1",
    "http://example.com/a?b#c",
    "550e8400-e29b-41d4-a716-446655440000",
    "P1D",
    "/a/b",
    "0/a",
    "^a+$",
    "\u{1f600}\u{1f600}",
    "e\u{301}",
    "\u{1f468}\u{200d}\u{1f469}",
    "\u{ffff}",
    "2024-02-30",
    "1.2.3.4.5",
    "a@b",
    "http://[::1]/",
    "+1",
    "1_000",
    "9007199254740993",
    "-1e-7",
    ".5",
    "5.",
    "0b11",
];

/// Object keys: the suite's and generated schemas' property names, pointer escapes and JavaScript `Object.prototype`
/// names.
const KEYS: &[&str] = &[
    "a",
    "b",
    "foo",
    "bar",
    "baz",
    "name",
    "count",
    "items",
    "tags",
    "enabled",
    "0",
    "1",
    "10",
    "",
    "a/b",
    "~1",
    "type",
    "constructor",
    "toString",
    "01",
    "2",
    "\u{e9}",
];

const NUMBERS: &[f64] = &[
    0.0,
    -0.0,
    1.0,
    2.0,
    -1.0,
    0.5,
    1.5,
    -2.5,
    3.0,
    10.0,
    100.0,
    1e21,
    1e-7,
    0.1,
    9007199254740993.0,
    1.7976931348623157e308,
    4294967296.0,
    1e16,
    0.30000000000000004,
    5e-324,
];

fn string() -> impl Strategy<Value = String> {
    prop_oneof![
        3 => prop::sample::select(STRINGS).prop_map(str::to_owned),
        1 => "[a-z0-9 .\\-]{0,5}",
    ]
}

fn number() -> impl Strategy<Value = Value> {
    prop_oneof![
        2 => (-5i64..20).prop_map(|n| json!(n)),
        // A whole f64 such as 1.0 stays a float in the Rust value; JavaScript has one number type.
        1 => prop::sample::select(NUMBERS).prop_map(|n| json!(n)),
    ]
}

fn leaf() -> impl Strategy<Value = Value> {
    prop_oneof![
        1 => Just(Value::Null),
        1 => any::<bool>().prop_map(Value::Bool),
        3 => number(),
        4 => string().prop_map(Value::String),
    ]
}

fn key() -> impl Strategy<Value = String> {
    prop::sample::select(KEYS).prop_map(str::to_owned)
}

fn value() -> impl Strategy<Value = Value> {
    leaf().prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            prop::collection::vec((key(), inner), 0..4)
                .prop_map(|members| Value::Object(members.into_iter().collect())),
        ]
    })
}

// Mutations of a value.

#[derive(Clone, Debug)]
enum Mutation {
    /// The node becomes this value.
    Replace(Value),
    /// A number, boolean or null becomes its string, as a model sends `"42"` for 42.
    Stringify,
    /// A numeric or boolean string becomes the number or boolean.
    Parse,
    /// The node becomes a one-item array of itself.
    Wrap,
    /// A non-empty array becomes its first item.
    Unwrap,
    /// A member of an object or an item of an array is removed.
    Remove(Index),
    /// An object gets this member, an array this item at its end.
    Insert(String, Value),
    /// A number changes by this much.
    Add(f64),
}

fn mutation() -> impl Strategy<Value = Mutation> {
    prop_oneof![
        3 => value().prop_map(Mutation::Replace),
        2 => Just(Mutation::Stringify),
        1 => Just(Mutation::Parse),
        1 => Just(Mutation::Wrap),
        1 => Just(Mutation::Unwrap),
        2 => any::<Index>().prop_map(Mutation::Remove),
        2 => (key(), value()).prop_map(|(key, value)| Mutation::Insert(key, value)),
        1 => prop::sample::select(&[1.0, -1.0, 0.5, 0.1, -0.5, 1e10][..]).prop_map(Mutation::Add),
    ]
}

/// The number of nodes of `value`, itself included, in pre-order.
fn node_count(value: &Value) -> usize {
    1 + match value {
        Value::Array(items) => items.iter().map(node_count).sum(),
        Value::Object(members) => members.values().map(node_count).sum(),
        _ => 0,
    }
}

/// The `n`th node of `value` in pre-order.
fn node_mut(value: &mut Value, mut n: usize) -> &mut Value {
    if n == 0 {
        return value;
    }
    n -= 1;
    let children: Vec<&mut Value> = match value {
        Value::Array(items) => items.iter_mut().collect(),
        Value::Object(members) => members.values_mut().collect(),
        _ => unreachable!("a leaf has no node {n}"),
    };
    for child in children {
        let count = node_count(child);
        if n < count {
            return node_mut(child, n);
        }
        n -= count;
    }
    unreachable!("no node {n}")
}

fn mutate(value: &mut Value, at: &Index, mutation: &Mutation) {
    let node = node_mut(value, at.index(node_count(value)));
    match mutation {
        Mutation::Replace(value) => *node = value.clone(),
        Mutation::Stringify => match node {
            Value::Number(n) => *node = json!(pi_js::number_to_string(n.as_f64().unwrap_or(0.0))),
            Value::Bool(b) => *node = json!(b.to_string()),
            Value::Null => *node = json!("null"),
            _ => {}
        },
        Mutation::Parse => {
            if let Value::String(s) = node {
                let parsed = match s.as_str() {
                    "true" => Some(json!(true)),
                    "false" => Some(json!(false)),
                    text => text
                        .parse::<f64>()
                        .ok()
                        .filter(|n| n.is_finite())
                        .map(|n| json!(n)),
                };
                if let Some(parsed) = parsed {
                    *node = parsed;
                }
            }
        }
        Mutation::Wrap => *node = json!([node.take()]),
        Mutation::Unwrap => {
            if let Value::Array(items) = node
                && !items.is_empty()
            {
                *node = items.swap_remove(0);
            }
        }
        Mutation::Remove(index) => match node {
            Value::Array(items) if !items.is_empty() => {
                items.remove(index.index(items.len()));
            }
            Value::Object(members) if !members.is_empty() => {
                let key = members
                    .keys()
                    .nth(index.index(members.len()))
                    .cloned()
                    .expect("a member");
                members.shift_remove(&key);
            }
            _ => {}
        },
        Mutation::Insert(key, value) => match node {
            Value::Array(items) => items.push(value.clone()),
            Value::Object(members) => {
                members.insert(key.clone(), value.clone());
            }
            _ => {}
        },
        Mutation::Add(delta) => {
            if let Value::Number(n) = node
                && let Some(n) = serde_json::Number::from_f64(n.as_f64().unwrap_or(0.0) + delta)
            {
                *node = Value::Number(n);
            }
        }
    }
}

fn mutations() -> impl Strategy<Value = Vec<(Index, Mutation)>> {
    prop::collection::vec((any::<Index>(), mutation()), 0..4)
}

fn mutated(mut value: Value, mutations: &[(Index, Mutation)]) -> Value {
    for (at, mutation) in mutations {
        mutate(&mut value, at, mutation);
    }
    value
}

// Generated schemas.

const TYPES: &[&str] = &[
    "string", "number", "integer", "boolean", "null", "array", "object",
];

/// Patterns that compile in both engines, and one that compiles in neither. "0" and "1" are array-index keys,
/// which JavaScript enumerates before the others in `patternProperties`.
const PATTERNS: &[&str] = &[
    "^a",
    "^[0-9]+$",
    "b$",
    "^\\p{L}+$",
    "\\d",
    "^.{2}$",
    "(",
    "0",
    "1",
];

const FORMATS_NAMES: &[&str] = &[
    "date",
    "date-time",
    "time",
    "email",
    "hostname",
    "ipv4",
    "ipv6",
    "uri",
    "uuid",
    "regex",
    "json-pointer",
    "duration",
    "unknown-format",
];

/// Schemas that are malformed or name nothing, for compile errors and `unresolvedRefs`.
fn odd_schema() -> impl Strategy<Value = Value> {
    prop::sample::select(vec![
        json!({ "type": "strin" }),
        json!({ "type": ["string", "strin"] }),
        json!({ "type": 1 }),
        json!({ "minLength": -1 }),
        json!({ "minLength": 1.5 }),
        json!({ "maximum": "1" }),
        json!({ "required": "a" }),
        json!({ "properties": 1 }),
        json!({ "items": 1 }),
        json!({ "items": [{ "type": "string" }] }),
        json!({ "enum": [] }),
        json!({ "enum": 1 }),
        json!({ "multipleOf": 0 }),
        json!({ "anyOf": [] }),
        json!({ "allOf": {} }),
        json!({ "format": 1 }),
        json!({ "pattern": 1 }),
        json!({ "$ref": "#/$defs/missing" }),
        json!({ "$ref": "#/definitions/missing" }),
        json!({ "$ref": "http://example.com/missing.json" }),
        json!({ "$ref": 1 }),
        json!({ "additionalProperties": 1 }),
        json!(1),
        json!(null),
        json!("string"),
    ])
}

fn type_schema() -> impl Strategy<Value = Value> {
    prop_oneof![
        3 => prop::sample::select(TYPES).prop_map(|t| json!({ "type": t })),
        1 => prop::collection::vec(prop::sample::select(TYPES), 1..3).prop_map(|types| json!({ "type": types })),
    ]
}

fn string_schema() -> impl Strategy<Value = Value> {
    (
        prop::option::of(0u32..4),
        prop::option::of(0u32..6),
        prop::option::weighted(0.3, prop::sample::select(PATTERNS)),
        prop::option::weighted(0.4, prop::sample::select(FORMATS_NAMES)),
    )
        .prop_map(|(min, max, pattern, format)| {
            let mut schema = Map::new();
            schema.insert("type".into(), json!("string"));
            if let Some(min) = min {
                schema.insert("minLength".into(), json!(min));
            }
            if let Some(max) = max {
                schema.insert("maxLength".into(), json!(max));
            }
            if let Some(pattern) = pattern {
                schema.insert("pattern".into(), json!(pattern));
            }
            if let Some(format) = format {
                schema.insert("format".into(), json!(format));
            }
            Value::Object(schema)
        })
}

fn number_schema() -> impl Strategy<Value = Value> {
    (
        prop::sample::select(&["number", "integer"][..]),
        prop::option::of(number()),
        prop::option::of(number()),
        prop::option::weighted(0.3, number()),
        prop::option::weighted(0.3, prop::sample::select(&[0.5, 2.0, 3.0, 0.1][..])),
    )
        .prop_map(|(kind, minimum, maximum, exclusive, multiple)| {
            let mut schema = Map::new();
            schema.insert("type".into(), json!(kind));
            if let Some(minimum) = minimum {
                schema.insert("minimum".into(), minimum);
            }
            if let Some(maximum) = maximum {
                schema.insert("maximum".into(), maximum);
            }
            if let Some(exclusive) = exclusive {
                schema.insert("exclusiveMinimum".into(), exclusive);
            }
            if let Some(multiple) = multiple {
                schema.insert("multipleOf".into(), json!(multiple));
            }
            Value::Object(schema)
        })
}

/// A schema without subschemas; with `odd`, also malformed ones.
fn leaf_schema(odd: bool) -> impl Strategy<Value = Value> {
    prop_oneof![
        4 => type_schema(),
        3 => string_schema(),
        3 => number_schema(),
        1 => leaf().prop_map(|value| json!({ "const": value })),
        1 => prop::collection::vec(leaf(), 1..4).prop_map(|values| json!({ "enum": values })),
        1 => any::<bool>().prop_map(Value::Bool),
        1 => Just(json!({})),
        // A string enum as pi-ai's `StringEnum` writes it.
        1 => prop::collection::vec(prop::sample::select(STRINGS), 1..4)
            .prop_map(|values| json!({ "type": "string", "enum": values })),
        1 => (number(), number()).prop_map(|(min, max)| {
            json!({ "type": "number", "exclusiveMinimum": min, "exclusiveMaximum": max })
        }),
        // OpenAPI's nullable and annotations, which JSON Schema ignores.
        1 => (prop::sample::select(TYPES), leaf()).prop_map(|(t, default)| {
            json!({ "type": t, "nullable": true, "default": default, "description": "d" })
        }),
        1 => odd_schema().prop_map(move |schema| if odd { schema } else { json!({}) }),
    ]
}

/// A union of objects that each have a property `type` with a distinct `const`, as tool schemas describe actions.
fn tagged_union(inner: BoxedStrategy<Value>) -> impl Strategy<Value = Value> {
    (
        prop::sample::subsequence(&["foo", "bar", "a", "b", "1"][..], 1..4),
        prop::collection::vec((key(), inner, any::<bool>()), 3),
        prop::sample::select(&["anyOf", "oneOf"][..]),
        any::<bool>(),
    )
        .prop_map(|(tags, members, keyword, closed)| {
            let branches: Vec<Value> = tags
                .iter()
                .zip(members)
                .map(|(tag, (key, schema, required))| {
                    let mut properties = Map::new();
                    properties.insert("type".into(), json!({ "const": tag }));
                    properties.insert(key.clone(), schema);
                    let mut required_keys = vec![json!("type")];
                    if required && key != "type" {
                        required_keys.push(json!(key));
                    }
                    let mut branch = json!({
                        "type": "object",
                        "properties": properties,
                        "required": required_keys,
                    });
                    if closed {
                        branch["additionalProperties"] = json!(false);
                    }
                    branch
                })
                .collect();
            json!({ keyword: branches })
        })
}

/// A map of up to three generated members, in generated order: an index-like key (`KEYS`, `PATTERNS`) among them
/// shows whether a walk over the map enumerates it first, as JavaScript does.
fn members(
    names: impl Strategy<Value = String>,
    member: impl Strategy<Value = Value>,
) -> impl Strategy<Value = Value> {
    prop::collection::vec((names, member), 1..4)
        .prop_map(|members| Value::Object(members.into_iter().collect()))
}

/// Object keywords besides `properties`: patterns, names, dependencies, counts and unevaluated members.
fn object_extras(inner: BoxedStrategy<Value>) -> impl Strategy<Value = Value> {
    let required = prop::collection::vec(key(), 0..3).prop_map(|keys| json!(keys));
    (
        prop::option::weighted(
            0.4,
            members(
                prop::sample::select(PATTERNS).prop_map(str::to_owned),
                inner.clone(),
            ),
        ),
        prop::option::weighted(0.3, inner.clone()),
        prop::option::weighted(0.3, members(key(), required)),
        prop::option::weighted(0.2, members(key(), inner.clone())),
        prop::option::weighted(0.2, 0u32..3),
        prop::option::weighted(0.3, prop_oneof![any::<bool>().prop_map(Value::Bool), inner]),
    )
        .prop_map(|(patterns, names, required, dependent, max, unevaluated)| {
            let mut schema = Map::new();
            if let Some(patterns) = patterns {
                schema.insert("patternProperties".into(), patterns);
            }
            if let Some(names) = names {
                schema.insert("propertyNames".into(), names);
            }
            if let Some(required) = required {
                schema.insert("dependentRequired".into(), required.clone());
                schema.insert("dependencies".into(), required);
            }
            if let Some(dependent) = dependent {
                schema.insert("dependentSchemas".into(), dependent);
            }
            if let Some(max) = max {
                schema.insert("maxProperties".into(), json!(max));
            }
            if let Some(unevaluated) = unevaluated {
                schema.insert("unevaluatedProperties".into(), unevaluated);
            }
            Value::Object(schema)
        })
}

/// Array keywords besides `items`: `contains` with its counts, draft 7's `additionalItems`, unevaluated items.
fn array_extras(inner: BoxedStrategy<Value>) -> impl Strategy<Value = Value> {
    (
        prop::option::weighted(
            0.5,
            (
                inner.clone(),
                prop::option::of(0u32..3),
                prop::option::of(0u32..3),
            ),
        ),
        prop::option::weighted(0.3, prop::collection::vec(inner.clone(), 1..3)),
        prop::option::weighted(0.3, inner.clone()),
        prop::option::weighted(0.3, prop_oneof![any::<bool>().prop_map(Value::Bool), inner]),
    )
        .prop_map(|(contains, tuple, additional, unevaluated)| {
            let mut schema = Map::new();
            schema.insert("type".into(), json!("array"));
            if let Some((contains, min, max)) = contains {
                schema.insert("contains".into(), contains);
                if let Some(min) = min {
                    schema.insert("minContains".into(), json!(min));
                }
                if let Some(max) = max {
                    schema.insert("maxContains".into(), json!(max));
                }
            }
            if let Some(tuple) = tuple {
                schema.insert("items".into(), Value::Array(tuple));
            }
            if let Some(additional) = additional {
                schema.insert("additionalItems".into(), additional);
            }
            if let Some(unevaluated) = unevaluated {
                schema.insert("unevaluatedItems".into(), unevaluated);
            }
            Value::Object(schema)
        })
}

fn object_schema(inner: BoxedStrategy<Value>) -> impl Strategy<Value = Value> {
    (
        prop::collection::vec((key(), inner.clone(), any::<bool>()), 0..4),
        prop::option::of(prop_oneof![any::<bool>().prop_map(Value::Bool), inner]),
        prop::option::weighted(0.2, 0u32..3),
    )
        .prop_map(|(properties, additional, min)| {
            let mut schema = Map::new();
            schema.insert("type".into(), json!("object"));
            let mut members = Map::new();
            let mut required = Vec::new();
            for (key, property, is_required) in properties {
                if is_required && !required.contains(&key) {
                    required.push(key.clone());
                }
                members.insert(key, property);
            }
            schema.insert("properties".into(), Value::Object(members));
            if !required.is_empty() {
                schema.insert("required".into(), json!(required));
            }
            if let Some(additional) = additional {
                schema.insert("additionalProperties".into(), additional);
            }
            if let Some(min) = min {
                schema.insert("minProperties".into(), json!(min));
            }
            Value::Object(schema)
        })
}

fn array_schema(inner: BoxedStrategy<Value>) -> impl Strategy<Value = Value> {
    (
        inner.clone(),
        prop::option::weighted(0.2, prop::collection::vec(inner, 1..3)),
        prop::option::weighted(0.3, 0u32..3),
        prop::option::weighted(0.3, 0u32..4),
        prop::option::weighted(0.2, any::<bool>()),
    )
        .prop_map(|(items, prefix, min, max, unique)| {
            let mut schema = Map::new();
            schema.insert("type".into(), json!("array"));
            if let Some(prefix) = prefix {
                schema.insert("prefixItems".into(), Value::Array(prefix));
            }
            schema.insert("items".into(), items);
            if let Some(min) = min {
                schema.insert("minItems".into(), json!(min));
            }
            if let Some(max) = max {
                schema.insert("maxItems".into(), json!(max));
            }
            if let Some(unique) = unique {
                schema.insert("uniqueItems".into(), json!(unique));
            }
            Value::Object(schema)
        })
}

fn schema() -> impl Strategy<Value = Value> {
    (schema_tree(true), prop::bool::weighted(0.1)).prop_map(|(mut schema, cyclic)| {
        if !cyclic {
            point_refs_at_own_defs(&mut schema, "#");
        }
        schema
    })
}

/// Keywords `typebox_errors` does not port (its header), and the invalid pattern, which TypeBox rejects when it
/// compiles and the port does not see.
const TYPEBOX_UNPORTED: &[&str] = &[
    "$ref",
    "$defs",
    "format",
    "unevaluatedProperties",
    "unevaluatedItems",
];

/// The keys of `KEYS` that name `Object.prototype` members.
const PROTOTYPE_KEYS: &[&str] = &["constructor", "toString"];

/// A well-formed schema with only the keywords `typebox_errors` ports.
fn typebox_schema() -> impl Strategy<Value = Value> {
    schema_tree(false).prop_map(|mut schema| {
        strip_unported(&mut schema);
        schema
    })
}

fn strip_unported(node: &mut Value) {
    match node {
        Value::Object(members) => {
            for keyword in TYPEBOX_UNPORTED {
                members.shift_remove(*keyword);
            }
            if members.get("pattern") == Some(&json!("(")) {
                members.shift_remove("pattern");
            }
            if let Some(Value::Object(patterns)) = members.get_mut("patternProperties") {
                patterns.shift_remove("(");
            }
            // `key in value` also finds `Object.prototype`'s members, which the port does not (its header).
            for keyword in [
                "properties",
                "dependentRequired",
                "dependencies",
                "dependentSchemas",
            ] {
                if let Some(Value::Object(named)) = members.get_mut(keyword) {
                    named.retain(|key, _| !PROTOTYPE_KEYS.contains(&key.as_str()));
                    for list in named.values_mut().filter_map(Value::as_array_mut) {
                        list.retain(|key| !PROTOTYPE_KEYS.iter().any(|name| key == name));
                    }
                }
            }
            if let Some(Value::Array(required)) = members.get_mut("required") {
                required.retain(|key| !PROTOTYPE_KEYS.iter().any(|name| key == name));
            }
            members.values_mut().for_each(strip_unported);
        }
        Value::Array(items) => items.iter_mut().for_each(strip_unported),
        _ => {}
    }
}

/// Generated schemas; with `odd`, some of their subschemas are malformed.
fn schema_tree(odd: bool) -> impl Strategy<Value = Value> {
    leaf_schema(odd).prop_recursive(3, 24, 4, |inner| {
        let inner = inner.boxed();
        prop_oneof![
            3 => object_schema(inner.clone()),
            2 => array_schema(inner.clone()),
            2 => tagged_union(inner.clone()),
            2 => (object_schema(inner.clone()), object_extras(inner.clone())).prop_map(|(mut schema, extras)| {
                if let (Some(schema), Value::Object(extras)) = (schema.as_object_mut(), extras) {
                    schema.extend(extras);
                }
                schema
            }),
            1 => array_extras(inner.clone()),
            1 => (inner.clone(), inner.clone()).prop_map(|(a, b)| {
                json!({ "allOf": [a], "properties": { "a": b }, "unevaluatedProperties": false })
            }),
            1 => prop::collection::vec(inner.clone(), 1..4).prop_map(|all| json!({ "anyOf": all })),
            1 => prop::collection::vec(inner.clone(), 1..4).prop_map(|all| json!({ "oneOf": all })),
            1 => prop::collection::vec(inner.clone(), 1..3).prop_map(|all| json!({ "allOf": all })),
            1 => inner.clone().prop_map(|not| json!({ "not": not })),
            // A nullable schema as the builders and TypeBox write it.
            2 => inner.clone().prop_map(|schema| json!({ "anyOf": [schema, { "type": "null" }] })),
            1 => (inner.clone(), inner.clone(), inner.clone())
                .prop_map(|(i, t, e)| json!({ "if": i, "then": t, "else": e })),
            // A reference to the root: a cycle, which consumes nothing unless a keyword between moves into a member.
            1 => Just(json!({ "$ref": "#" })),
            // A second definition under an index key, which JavaScript indexes first.
            1 => (inner.clone(), prop::option::of(inner)).prop_map(|(def, other)| {
                let mut defs = Map::new();
                defs.insert("d".into(), def);
                if let Some(other) = other {
                    defs.insert("0".into(), other);
                }
                json!({ "$defs": defs, "$ref": "#/$defs/d" })
            }),
        ]
    })
}

/// Rewrites each `"$ref": "#/$defs/d"` of a node with its own `$defs.d` to the JSON Pointer of that definition from the
/// root. As generated, the ref resolves against the root's `$defs`, so a nested one can name itself: a cycle that
/// consumes nothing. `schema()` leaves one schema in ten as generated, so such cycles are compared too.
fn point_refs_at_own_defs(node: &mut Value, pointer: &str) {
    match node {
        Value::Object(members) => {
            if members.get("$ref") == Some(&json!("#/$defs/d"))
                && members
                    .get("$defs")
                    .and_then(|defs| defs.get("d"))
                    .is_some()
            {
                members.insert("$ref".into(), json!(format!("{pointer}/$defs/d")));
            }
            for (key, child) in members.iter_mut() {
                let token = key.replace('~', "~0").replace('/', "~1");
                point_refs_at_own_defs(child, &format!("{pointer}/{token}"));
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter_mut().enumerate() {
                point_refs_at_own_defs(child, &format!("{pointer}/{index}"));
            }
        }
        _ => {}
    }
}

/// The node a local `$ref` (`#/...`) of `root` points at, if any.
fn local_target<'a>(root: &'a Value, reference: &str) -> Option<&'a Value> {
    let pointer = reference.strip_prefix('#')?;
    root.pointer(pointer)
}

/// Values made to fit `schema` (a member of `root`) where it is easy: the type it names, its constants, its members.
/// They are mutated afterwards, so many fit only partly, which is what coercion and errors are about.
fn example(root: &Value, schema: &Value, depth: u32) -> BoxedStrategy<Value> {
    let Some(node) = schema.as_object() else {
        return value().boxed();
    };
    if depth > 4 {
        return leaf().boxed();
    }
    let recurse = |child: &Value| example(root, child, depth + 1);
    if let Some(reference) = node.get("$ref").and_then(Value::as_str)
        && let Some(target) = local_target(root, reference)
    {
        return recurse(target);
    }
    if let Some(constant) = node.get("const") {
        return Just(constant.clone()).boxed();
    }
    if let Some(Value::Array(values)) = node.get("enum")
        && !values.is_empty()
    {
        return prop::sample::select(values.clone()).boxed();
    }
    for keyword in ["anyOf", "oneOf", "allOf"] {
        if let Some(Value::Array(branches)) = node.get(keyword)
            && !branches.is_empty()
        {
            let branches: Vec<BoxedStrategy<Value>> = branches.iter().map(recurse).collect();
            return prop::strategy::Union::new(branches).boxed();
        }
    }
    if let (Some(then), Some(otherwise)) = (node.get("then"), node.get("else")) {
        return prop_oneof![recurse(then), recurse(otherwise)].boxed();
    }
    let types: Vec<&str> = match node.get("type") {
        Some(Value::String(t)) => vec![t.as_str()],
        Some(Value::Array(types)) => types.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let Some(&first) = types.first() else {
        return value().boxed();
    };
    let one = |t: &str| -> BoxedStrategy<Value> {
        match t {
            "string" => string().prop_map(Value::String).boxed(),
            "number" => number().boxed(),
            "integer" => (-5i64..20).prop_map(|n| json!(n)).boxed(),
            "boolean" => any::<bool>().prop_map(Value::Bool).boxed(),
            "null" => Just(Value::Null).boxed(),
            "array" => {
                let prefix: Vec<BoxedStrategy<Value>> =
                    match node.get("prefixItems").or(node.get("items")) {
                        Some(Value::Array(prefix)) => prefix.iter().map(recurse).collect(),
                        _ => Vec::new(),
                    };
                let rest = match node.get("items") {
                    Some(items) if items.is_object() => recurse(items),
                    _ => value().boxed(),
                };
                (prefix, prop::collection::vec(rest, 0..3))
                    .prop_map(|(mut prefix, rest)| {
                        prefix.extend(rest);
                        Value::Array(prefix)
                    })
                    .boxed()
            }
            "object" => {
                let members: Vec<BoxedStrategy<Option<(String, Value)>>> = node
                    .get("properties")
                    .and_then(Value::as_object)
                    .into_iter()
                    .flatten()
                    .map(|(key, property)| {
                        let key = key.clone();
                        prop::option::weighted(0.8, recurse(property))
                            .prop_map(move |value| value.map(|value| (key.clone(), value)))
                            .boxed()
                    })
                    .collect();
                // The keys the dependency keywords name, so that several of them apply at once and their order
                // shows.
                let dependents: Vec<BoxedStrategy<Option<(String, Value)>>> =
                    ["dependentSchemas", "dependentRequired", "dependencies"]
                        .into_iter()
                        .filter_map(|keyword| node.get(keyword).and_then(Value::as_object))
                        .flat_map(|named| named.keys().cloned())
                        .map(|key| {
                            prop::option::weighted(0.5, value())
                                .prop_map(move |value| value.map(|value| (key.clone(), value)))
                                .boxed()
                        })
                        .collect();
                // Other members, often index-like keys (`KEYS`) that patterns match.
                let extra = prop_oneof![
                    3 => Just(Vec::new()),
                    2 => prop::collection::vec((key(), value()), 1..4),
                ];
                (members, dependents, extra)
                    .prop_map(|(members, dependents, extra)| {
                        Value::Object(
                            members
                                .into_iter()
                                .chain(dependents)
                                .flatten()
                                .chain(extra)
                                .collect(),
                        )
                    })
                    .boxed()
            }
            _ => value().boxed(),
        }
    };
    if types.len() == 1 {
        one(first)
    } else {
        prop::strategy::Union::new(types.iter().map(|t| one(t))).boxed()
    }
}

/// Keys of `keyed_object`: array-index keys and others that the patterns of `KEYED_PATTERNS` match together.
const KEYED_KEYS: &[&str] = &["a", "b", "x1", "b0", "0", "1", "10", "01"];

const KEYED_PATTERNS: &[&str] = &["0", "1", "\\d", "^[0-9]+$", "^b", "x", "("];

fn keyed_key() -> impl Strategy<Value = String> {
    prop::sample::select(KEYED_KEYS).prop_map(str::to_owned)
}

/// An object schema whose keywords name members by key, from a few keys that often coincide, so that a value has
/// members several of them apply to. JavaScript walks each of these maps, and the value, with array-index keys
/// first; generated maps hold them anywhere.
fn keyed_object() -> impl Strategy<Value = Value> {
    let inner = || leaf_schema(true).boxed();
    let required = || prop::collection::vec(keyed_key(), 0..3).prop_map(|keys| json!(keys));
    (
        prop::option::weighted(0.6, members(keyed_key(), inner())),
        prop::option::weighted(
            0.8,
            members(
                prop::sample::select(KEYED_PATTERNS).prop_map(str::to_owned),
                inner(),
            ),
        ),
        prop::option::weighted(0.3, inner()),
        prop::option::weighted(0.4, members(keyed_key(), required())),
        prop::option::weighted(
            0.4,
            members(
                keyed_key(),
                prop_oneof![
                    required().prop_map(|keys| json!({ "required": keys })),
                    inner()
                ],
            ),
        ),
        prop::option::weighted(0.3, inner()),
        any::<bool>(),
    )
        .prop_map(
            |(properties, patterns, additional, required, dependent, unevaluated, typed)| {
                let mut schema = Map::new();
                if typed {
                    schema.insert("type".into(), json!("object"));
                }
                for (keyword, value) in [
                    ("properties", properties),
                    ("patternProperties", patterns),
                    ("additionalProperties", additional),
                    ("dependentRequired", required.clone()),
                    ("dependencies", required),
                    ("dependentSchemas", dependent),
                    ("unevaluatedProperties", unevaluated),
                ] {
                    if let Some(value) = value {
                        schema.insert(keyword.into(), value);
                    }
                }
                Value::Object(schema)
            },
        )
}

/// Objects with members from `KEYED_KEYS`, in any order.
fn keyed_value() -> impl Strategy<Value = Value> {
    prop::collection::vec((keyed_key(), leaf()), 0..6)
        .prop_map(|members| Value::Object(members.into_iter().collect()))
}

/// A generated schema with values: most made by `example`, some at random, all mutated.
fn schema_and_values() -> impl Strategy<Value = (Value, Vec<Value>)> {
    schema().prop_flat_map(with_values)
}

fn with_values(schema: Value) -> impl Strategy<Value = (Value, Vec<Value>)> {
    {
        let one = prop_oneof![3 => example(&schema, &schema, 0), 1 => value()];
        (
            Just(schema),
            prop::collection::vec((one, mutations()), 1..6).prop_map(|values| {
                values
                    .into_iter()
                    .map(|(value, mutations)| mutated(value, &mutations))
                    .collect()
            }),
        )
    }
}

fn options() -> impl Strategy<Value = Options> {
    (any::<bool>(), any::<bool>(), any::<bool>(), any::<bool>()).prop_map(
        |(draft7, formats, coerce, reject)| Options {
            draft: if draft7 {
                Draft::Draft7
            } else {
                Draft::Draft2020_12
            },
            formats,
            schemas: false,
            coerce,
            reject,
        },
    )
}

/// `PROPTEST_CASES`, else 2000.
fn config() -> Config {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(2000);
    Config {
        cases,
        failure_persistence: None,
        ..Config::default()
    }
}

/// A suite group and values made from its test values by mutations.
fn suite_case() -> impl Strategy<Value = (usize, Vec<Value>)> {
    (
        any::<Index>(),
        prop::collection::vec((any::<Index>(), mutations()), 1..5),
    )
        .prop_map(|(group, values)| {
            let group = group.index(GROUPS.len());
            let (file, index) = GROUPS[group];
            let tests = &FILES[file].groups[index].tests;
            let values = values
                .iter()
                .map(|(test, mutations)| {
                    mutated(tests[test.index(tests.len())].data.clone(), mutations)
                })
                .collect();
            (group, values)
        })
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn mutated_suite_values_match_typescript(
        (group, values) in suite_case(),
        coerce in any::<bool>(),
        reject in any::<bool>(),
    ) {
        let (file, index) = GROUPS[group];
        let file = &FILES[file];
        check(&file.groups[index].schema, &values, Options::suite(file, coerce, reject))?;
    }

    #[test]
    fn generated_schemas_match_typescript(
        (schema, values) in schema_and_values(),
        options in options(),
    ) {
        check(&schema, &values, options)?;
    }

    #[test]
    fn keyed_objects_match_typescript(
        schema in keyed_object(),
        values in prop::collection::vec(keyed_value(), 1..6),
        options in options(),
    ) {
        check(&schema, &values, options)?;
    }

    #[test]
    fn typebox_errors_match_typebox((schema, values) in typebox_schema().prop_flat_map(with_values)) {
        // TypeScript reads `-0` as `0` from the request's text, and TypeBox's hash tells the two apart.
        let values: Vec<Value> = values.iter().map(as_javascript_reads).collect();
        let rust = rust_typebox(&schema, &values);
        let upstream = upstream_typebox(&schema, &values);
        if let Some(report) = report(&schema, &values, &rust, &upstream) {
            return Err(TestCaseError::fail(report));
        }
    }
}
