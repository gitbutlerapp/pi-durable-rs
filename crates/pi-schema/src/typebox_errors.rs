//! TypeBox 1.3.27's validation errors with their en_US messages: `Errors(schema, value)` of typebox/value (the
//! engine in typebox/build/schema/engine, the messages of typebox/build/system/locale/en_US.mjs).
//!
//! Upstream code that validates with TypeBox (`Compile(schema).Errors(value)`) prints these errors, so a port that
//! prints them needs TypeBox's error list, not the one pi-schema's `errors()` gives: TypeBox reports one `required`
//! error per object naming every missing property, walks every keyword of a failing schema instead of stopping at the
//! first, adds the errors of every failing `anyOf` branch before the `anyOf` error, and stops at 8 errors
//! (`Settings.maxErrors`).
//!
//! Each keyword follows its engine file: `error_schema` is `ErrorSchema` of schema.mjs with the keywords in the same
//! order, and `check_schema` answers what `CheckSchema` answers. Values are JSON, so:
//! - `HasPropertyKey(value, key)` (`key in value`) is an own key of the object. JavaScript also finds keys of
//!   `Object.prototype` (`toString`, `valueOf`) on any object; a schema that names one of those as a property is not
//!   supported.
//! - The bigint, `undefined` and exact optional branches never apply.
//! - Object keys are enumerated in JavaScript's order (array indices first, ascending), as `Object.entries` gives them.
//!
//! Not ported: `$ref`, `$recursiveRef` and `$dynamicRef` (they need TypeBox's schema stack), `format` (it needs
//! TypeBox's format registry), `unevaluatedItems` and `unevaluatedProperties` (they need the evaluated keys the
//! check context collects) and `~refine`. These keywords pass here. No caller's schema uses them yet.
//!
//! Without `$ref` the walks recurse only as deep as the schema, so no cycle can make them recurse without end; the
//! walks over values (`hash`, `deep_equal`) add stack as the value nests (`checks::grow`), where TypeBox's throw a
//! RangeError past V8's stack.

use serde_json::{Map, Value, json};

use crate::checks::{deep_equal, grow};
use crate::shared::{js_entries, shared_regex};

/// `Settings.Get().maxErrors`, TypeBox's default.
pub const MAX_ERRORS: usize = 8;

/// One `TLocalizedValidationError`.
#[derive(Clone, Debug, PartialEq)]
pub struct TypeBoxError {
    pub keyword: String,
    pub schema_path: String,
    pub instance_path: String,
    pub params: Map<String, Value>,
    pub message: String,
}

/// `Errors(schema, value)`: the errors of `value`, with en_US messages, at most [`MAX_ERRORS`]. Empty when `value`
/// passes.
pub fn errors(schema: &Value, value: &Value) -> Vec<TypeBoxError> {
    let mut context = ErrorContext::default();
    error_schema(&mut context, "#", "", schema, value);
    context
        .errors
        .into_iter()
        .map(|error| {
            let message = en_us(&error.keyword, &error.params);
            TypeBoxError {
                keyword: error.keyword,
                schema_path: error.schema_path,
                instance_path: error.instance_path,
                params: error.params,
                message,
            }
        })
        .collect()
}

/// `Check(schema, value)`: whether `value` passes, as TypeBox's checker decides (graphemes for string lengths, `u`
/// regular expressions). True exactly when [`errors`] is empty.
pub fn check(schema: &Value, value: &Value) -> bool {
    check_schema(schema, value)
}

/// `en_US(error)` of system/locale/en_US.mjs.
pub fn en_us(keyword: &str, params: &Map<String, Value>) -> String {
    let param = |name: &str| params.get(name).cloned().unwrap_or(Value::Null);
    let text = |name: &str| js_text(&param(name));
    let join = |name: &str| match param(name) {
        Value::Array(items) => items.iter().map(js_text).collect::<Vec<_>>().join(", "),
        other => js_text(&other),
    };
    match keyword {
        "additionalProperties" => "must not have additional properties".into(),
        "anyOf" => "must match a schema in anyOf".into(),
        "boolean" => "schema is false".into(),
        "const" => "must be equal to constant".into(),
        "contains" => "must contain at least 1 valid item".into(),
        "dependencies" | "dependentRequired" => format!(
            "must have properties {} when property {} is present",
            join("dependencies"),
            text("property")
        ),
        "enum" => "must be equal to one of the allowed values".into(),
        "exclusiveMaximum" | "exclusiveMinimum" | "maximum" | "minimum" => {
            format!("must be {} {}", text("comparison"), text("limit"))
        }
        "format" => format!("must match format \"{}\"", text("format")),
        "if" => format!("must match \"{}\" schema", text("failingKeyword")),
        "maxItems" => format!("must not have more than {} items", text("limit")),
        "maxLength" => format!("must not have more than {} characters", text("limit")),
        "maxProperties" => format!("must not have more than {} properties", text("limit")),
        "minItems" => format!("must not have fewer than {} items", text("limit")),
        "minLength" => format!("must not have fewer than {} characters", text("limit")),
        "minProperties" => format!("must not have fewer than {} properties", text("limit")),
        "multipleOf" => format!("must be multiple of {}", text("multipleOf")),
        "not" => "must not be valid".into(),
        "oneOf" => "must match exactly one schema in oneOf".into(),
        "pattern" => format!("must match pattern \"{}\"", text("pattern")),
        "propertyNames" => format!("property names {} are invalid", join("propertyNames")),
        "required" => format!(
            "must have required properties {}",
            join("requiredProperties")
        ),
        "type" => match param("type") {
            Value::String(name) => format!("must be {name}"),
            Value::Array(names) => format!(
                "must be either {}",
                names.iter().map(js_text).collect::<Vec<_>>().join(" or ")
            ),
            other => format!("must be {}", js_text(&other)),
        },
        "unevaluatedItems" => "must not have unevaluated items".into(),
        "unevaluatedProperties" => "must not have unevaluated properties".into(),
        "uniqueItems" => "must not have duplicate items".into(),
        "~refine" => text("message"),
        _ => "an unknown validation error occurred".into(),
    }
}

/// A value in a template literal (`${value}`).
fn js_text(value: &Value) -> String {
    crate::checks::js_string(value)
}

struct RawError {
    keyword: String,
    schema_path: String,
    instance_path: String,
    params: Map<String, Value>,
}

/// `ErrorContext` of _context.mjs: the errors found so far, up to [`MAX_ERRORS`].
#[derive(Default)]
struct ErrorContext {
    errors: Vec<RawError>,
}

impl ErrorContext {
    fn at_capacity(&self) -> bool {
        self.errors.len() >= MAX_ERRORS
    }

    /// Adds the error if there is room. Always false, so `check || context.add_error(...)` is the keyword's result.
    fn add_error(
        &mut self,
        keyword: &str,
        schema_path: &str,
        instance_path: &str,
        params: Value,
    ) -> bool {
        if !self.at_capacity() {
            self.errors.push(RawError {
                keyword: keyword.to_owned(),
                schema_path: schema_path.to_owned(),
                instance_path: instance_path.to_owned(),
                params: match params {
                    Value::Object(params) => params,
                    _ => Map::new(),
                },
            });
        }
        false
    }

    fn add_errors(&mut self, errors: Vec<RawError>) {
        for error in errors {
            if !self.at_capacity() {
                self.errors.push(error);
            }
        }
    }
}

/// `CheckSchema`: whether `value` passes `schema`. `ErrorSchema` with a context of its own gives the same answer: it
/// returns false exactly when a keyword fails, and stops early only once errors were found.
fn check_schema(schema: &Value, value: &Value) -> bool {
    error_schema(&mut ErrorContext::default(), "#", "", schema, value)
}

// Schema guards (schema/types).

fn is_schema(value: &Value) -> bool {
    value.is_object() || value.is_boolean()
}

fn keyword<'a>(schema: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    schema.get(name)
}

fn number_keyword(schema: &Map<String, Value>, name: &str) -> Option<f64> {
    keyword(schema, name).and_then(Value::as_f64)
}

fn schema_keyword<'a>(schema: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    keyword(schema, name).filter(|value| is_schema(value))
}

fn schema_map_keyword<'a>(
    schema: &'a Map<String, Value>,
    name: &str,
) -> Option<&'a Map<String, Value>> {
    match keyword(schema, name) {
        Some(Value::Object(map)) if map.values().all(is_schema) => Some(map),
        _ => None,
    }
}

fn schema_list_keyword<'a>(schema: &'a Map<String, Value>, name: &str) -> Option<&'a Vec<Value>> {
    match keyword(schema, name) {
        Some(Value::Array(list)) if list.iter().all(is_schema) => Some(list),
        _ => None,
    }
}

fn is_type(schema: &Map<String, Value>) -> bool {
    match keyword(schema, "type") {
        Some(Value::String(_)) => true,
        Some(Value::Array(types)) => types.iter().all(Value::is_string),
        _ => false,
    }
}

fn required_keyword(schema: &Map<String, Value>) -> Option<Vec<&str>> {
    match keyword(schema, "required") {
        Some(Value::Array(keys)) => keys.iter().map(Value::as_str).collect(),
        _ => None,
    }
}

/// `IsItems`: a schema, or a list of schemas (the sized form).
fn items_keyword(schema: &Map<String, Value>) -> Option<&Value> {
    keyword(schema, "items").filter(|items| match items {
        Value::Array(list) => list.iter().all(is_schema),
        items => is_schema(items),
    })
}

// Value guards (guard/guard.mjs).

fn is_object_not_array(value: &Value) -> bool {
    value.is_object()
}

/// `G.Keys(value)` / `G.Entries(value)`: the own keys in `OrdinaryOwnPropertyKeys` order.
fn entries(map: &Map<String, Value>) -> Vec<(&String, &Value)> {
    js_entries(map).collect()
}

fn has_property_key(value: &Map<String, Value>, key: &str) -> bool {
    value.contains_key(key)
}

/// `G.IsEqual(value, constant)` for a value-like constant (`===`).
fn strict_equal(a: &Value, b: &Value) -> bool {
    crate::checks::strict_equal(a, b)
}

/// `G.IsValueLike(value)`.
fn is_value_like(value: &Value) -> bool {
    !value.is_object() && !value.is_array()
}

fn utf16(value: &str) -> Vec<u16> {
    value.encode_utf16().collect()
}

/// `String.prototype.codePointAt(index)`.
fn code_point_at(units: &[u16], index: usize) -> u32 {
    let first = u32::from(units[index]);
    if (0xD800..=0xDBFF).contains(&first)
        && let Some(&second) = units.get(index + 1)
        && (0xDC00..=0xDFFF).contains(&second)
    {
        return 0x10000 + ((first - 0xD800) << 10) + (u32::from(second) - 0xDC00);
    }
    first
}

fn is_combining_mark(point: u32) -> bool {
    (0x0300..=0x036F).contains(&point)
        || (0x1AB0..=0x1AFF).contains(&point)
        || (0x1DC0..=0x1DFF).contains(&point)
        || (0xFE20..=0xFE2F).contains(&point)
}

fn is_variation_selector(point: u32) -> bool {
    (0xFE00..=0xFE0F).contains(&point)
}

fn is_regional_indicator(point: u32) -> bool {
    (0x1F1E6..=0x1F1FF).contains(&point)
}

fn code_point_length(point: u32) -> usize {
    if point > 0xFFFF { 2 } else { 1 }
}

fn consume_modifiers(units: &[u16], mut index: usize) -> usize {
    while index < units.len() {
        let point = code_point_at(units, index);
        if is_combining_mark(point) || is_variation_selector(point) {
            index += code_point_length(point);
        } else {
            break;
        }
    }
    index
}

/// `NextGraphemeClusterIndex` of guard/string.mjs.
fn next_grapheme_cluster_index(units: &[u16], cluster_start: usize) -> usize {
    let start = code_point_at(units, cluster_start);
    let mut cluster_end = consume_modifiers(units, cluster_start + code_point_length(start));
    while cluster_end + 1 < units.len() && code_point_at(units, cluster_end) == 0x200D {
        let next = code_point_at(units, cluster_end + 1);
        cluster_end = consume_modifiers(units, cluster_end + 1 + code_point_length(next));
    }
    if is_regional_indicator(start)
        && cluster_end < units.len()
        && is_regional_indicator(code_point_at(units, cluster_end))
    {
        cluster_end += code_point_length(code_point_at(units, cluster_end));
    }
    cluster_end
}

fn is_grapheme_code_point(unit: u16) -> bool {
    let unit = u32::from(unit);
    unit >= 0x0300
        && ((0xD800..=0xDBFF).contains(&unit)
            || is_combining_mark(unit)
            || is_variation_selector(unit)
            || unit == 0x200D)
}

/// `String.IsMinLength`: whether the string has at least `min_length` grapheme clusters.
fn is_min_length(value: &str, min_length: f64) -> bool {
    if min_length == 0.0 {
        return true;
    }
    let units = utf16(value);
    if (units.len() as f64) < min_length {
        return false;
    }
    let mut index = 0;
    loop {
        if is_grapheme_code_point(units[index]) {
            let mut count = 0.0;
            let mut index = 0;
            while index < units.len() {
                index = next_grapheme_cluster_index(&units, index);
                count += 1.0;
                if count >= min_length {
                    return true;
                }
            }
            return false;
        }
        index += 1;
        if index as f64 >= min_length {
            return true;
        }
    }
}

/// `String.IsMaxLength`: whether the string has at most `max_length` grapheme clusters.
fn is_max_length(value: &str, max_length: f64) -> bool {
    let units = utf16(value);
    if units.len() as f64 <= max_length {
        return true;
    }
    let mut index = 0;
    loop {
        if is_grapheme_code_point(units[index]) {
            let mut count = 0.0;
            let mut index = 0;
            while index < units.len() {
                index = next_grapheme_cluster_index(&units, index);
                count += 1.0;
                if count > max_length {
                    return false;
                }
            }
            return true;
        }
        index += 1;
        if index as f64 > max_length {
            return false;
        }
    }
}

/// `G.IsMultipleOf(dividend, divisor)` for numbers.
fn is_multiple_of(dividend: f64, divisor: f64) -> bool {
    if dividend.fract() == 0.0 && (1.0 / divisor) % 1.0 == 0.0 {
        return true;
    }
    let modulo = dividend % divisor;
    modulo
        .abs()
        .min((modulo - divisor).abs())
        .min((modulo + divisor).abs())
        < 1e-10
}

/// `new RegExp(pattern, "u").test(text)`. A pattern that does not compile matches nothing here, where TypeBox
/// throws.
fn regexp_test(pattern: &str, text: &str) -> bool {
    shared_regex(pattern).is_ok_and(|regex| regex.test(text))
}

/// `GetPropertiesPattern` of additionalProperties.mjs.
fn properties_pattern(schema: &Map<String, Value>) -> String {
    let mut patterns: Vec<String> = Vec::new();
    if let Some(pattern_properties) = schema_map_keyword(schema, "patternProperties") {
        patterns.extend(
            entries(pattern_properties)
                .into_iter()
                .map(|(key, _)| key.clone()),
        );
    }
    if let Some(properties) = schema_map_keyword(schema, "properties") {
        patterns.extend(entries(properties).into_iter().map(|(key, _)| {
            let mut escaped = String::with_capacity(key.len() + 2);
            escaped.push('^');
            for c in key.chars() {
                if ".*+?^${}()|[]\\".contains(c) {
                    escaped.push('\\');
                }
                escaped.push(c);
            }
            escaped.push('$');
            escaped
        }));
    }
    if patterns.is_empty() {
        "(?!)".to_owned()
    } else {
        format!("({})", patterns.join("|"))
    }
}

/// `ErrorSchema` of schema.mjs. Every keyword runs, so all of a schema's failures are reported.
fn error_schema(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    schema: &Value,
    value: &Value,
) -> bool {
    if context.at_capacity() {
        return false;
    }
    let schema_map = match schema {
        Value::Bool(true) => return true,
        Value::Bool(false) => {
            return context.add_error("boolean", schema_path, instance_path, json!({}));
        }
        Value::Object(schema) => schema,
        // Not a schema: TypeBox's guards find no keyword on it.
        _ => return true,
    };
    let s = schema_map;
    let mut result = true;
    if is_type(s) {
        result &= error_type(context, schema_path, instance_path, s, value);
    }
    if let Value::Object(object) = value {
        let mut object_result = true;
        if let Some(required) = required_keyword(s) {
            object_result &= error_required(context, schema_path, instance_path, &required, object);
        }
        if let Some(additional) = schema_keyword(s, "additionalProperties") {
            object_result &= error_additional_properties(
                context,
                schema_path,
                instance_path,
                s,
                additional,
                object,
            );
        }
        if let Some(Value::Object(dependencies)) = keyword(s, "dependencies")
            && dependencies.values().all(|value| {
                is_schema(value)
                    || value
                        .as_array()
                        .is_some_and(|keys| keys.iter().all(Value::is_string))
            })
        {
            object_result &= error_dependencies(
                context,
                schema_path,
                instance_path,
                dependencies,
                value,
                object,
            );
        }
        if let Some(Value::Object(dependent_required)) = keyword(s, "dependentRequired")
            && dependent_required.values().all(|keys| {
                keys.as_array()
                    .is_some_and(|keys| keys.iter().all(Value::is_string))
            })
        {
            object_result &= error_dependent_required(
                context,
                schema_path,
                instance_path,
                dependent_required,
                object,
            );
        }
        if let Some(dependent_schemas) = schema_map_keyword(s, "dependentSchemas") {
            let is_length = object.is_empty();
            let mut is_every = true;
            for (key, dependent) in entries(dependent_schemas) {
                let next_schema_path = format!("{schema_path}/dependentSchemas/{key}");
                is_every &= !has_property_key(object, key)
                    || error_schema(context, &next_schema_path, instance_path, dependent, value);
            }
            object_result &= is_length || is_every;
        }
        if let Some(pattern_properties) = schema_map_keyword(s, "patternProperties") {
            object_result &= error_pattern_properties(
                context,
                schema_path,
                instance_path,
                pattern_properties,
                object,
            );
        }
        if let Some(properties) = schema_map_keyword(s, "properties") {
            object_result &=
                error_properties(context, schema_path, instance_path, properties, object);
        }
        if let Some(property_names) =
            keyword(s, "propertyNames").filter(|names| names.is_object() || is_schema(names))
        {
            object_result &=
                error_property_names(context, schema_path, instance_path, property_names, object);
        }
        if let Some(limit) = number_keyword(s, "minProperties") {
            object_result &= object.len() as f64 >= limit
                || context.add_error(
                    "minProperties",
                    schema_path,
                    instance_path,
                    json!({ "limit": limit_value(s, "minProperties") }),
                );
        }
        if let Some(limit) = number_keyword(s, "maxProperties") {
            object_result &= object.len() as f64 <= limit
                || context.add_error(
                    "maxProperties",
                    schema_path,
                    instance_path,
                    json!({ "limit": limit_value(s, "maxProperties") }),
                );
        }
        result &= object_result;
    }
    if let Value::Array(items) = value {
        let mut array_result = true;
        // additionalItems applies only next to the sized form of items.
        if let (Some(additional), Some(Value::Array(sized))) =
            (schema_keyword(s, "additionalItems"), items_keyword(s))
        {
            // TypeBox's ErrorAdditionalItems stops at the first failing item (G.Every).
            let mut is_additional = true;
            for (index, item) in items.iter().enumerate() {
                if index < sized.len() {
                    continue;
                }
                let next_instance_path = format!("{instance_path}/{index}");
                if !error_schema(
                    context,
                    &format!("{schema_path}/additionalItems"),
                    &next_instance_path,
                    additional,
                    item,
                ) {
                    is_additional = false;
                    break;
                }
            }
            array_result &= is_additional;
        }
        let contains = schema_keyword(s, "contains");
        let min_contains = number_keyword(s, "minContains");
        let contains_valid = min_contains != Some(0.0);
        if let Some(contains) = contains {
            let is_contains = !contains_valid
                || (!items.is_empty() && items.iter().any(|item| check_schema(contains, item)));
            array_result &= is_contains
                || context.add_error(
                    "contains",
                    schema_path,
                    instance_path,
                    json!({ "minContains": 1 }),
                );
        }
        if let Some(items_schema) = items_keyword(s) {
            array_result &=
                error_items(context, schema_path, instance_path, s, items_schema, items);
        }
        if let Some(max_contains) = number_keyword(s, "maxContains") {
            // maxContains.mjs's `IsValid` asks only for `contains`, whatever `minContains` is.
            let is_max = match contains {
                Some(contains) => {
                    items
                        .iter()
                        .filter(|item| check_schema(contains, item))
                        .count() as f64
                        <= max_contains
                }
                _ => true,
            };
            let min = match keyword(s, "minContains").filter(|value| value.is_number()) {
                Some(min) => min.clone(),
                None => json!(1),
            };
            array_result &= is_max
                || context.add_error(
                    "contains",
                    schema_path,
                    instance_path,
                    json!({ "minContains": min, "maxContains": limit_value(s, "maxContains") }),
                );
        }
        if let Some(limit) = number_keyword(s, "maxItems") {
            array_result &= items.len() as f64 <= limit
                || context.add_error(
                    "maxItems",
                    schema_path,
                    instance_path,
                    json!({ "limit": limit_value(s, "maxItems") }),
                );
        }
        if let Some(min) = min_contains {
            // minContains.mjs's `IsValid` asks only for `contains`, whatever `minContains` is.
            let is_min = match contains {
                Some(contains) => {
                    items
                        .iter()
                        .filter(|item| check_schema(contains, item))
                        .count() as f64
                        >= min
                }
                _ => true,
            };
            array_result &= is_min
                || context.add_error(
                    "contains",
                    schema_path,
                    instance_path,
                    json!({ "minContains": limit_value(s, "minContains") }),
                );
        }
        if let Some(limit) = number_keyword(s, "minItems") {
            array_result &= items.len() as f64 >= limit
                || context.add_error(
                    "minItems",
                    schema_path,
                    instance_path,
                    json!({ "limit": limit_value(s, "minItems") }),
                );
        }
        if let Some(prefix_items) = schema_list_keyword(s, "prefixItems") {
            let mut is_prefix = true;
            if !items.is_empty() {
                for (index, prefix) in prefix_items.iter().enumerate() {
                    if items.len() <= index {
                        continue;
                    }
                    is_prefix &= error_schema(
                        context,
                        &format!("{schema_path}/prefixItems/{index}"),
                        &format!("{instance_path}/{index}"),
                        prefix,
                        &items[index],
                    );
                }
            }
            array_result &= is_prefix;
        }
        if let Some(Value::Bool(unique)) = keyword(s, "uniqueItems") {
            array_result &= error_unique_items(context, schema_path, instance_path, *unique, items);
        }
        result &= array_result;
    }
    if let Value::String(text) = value {
        let mut string_result = true;
        if let Some(limit) = number_keyword(s, "maxLength") {
            string_result &= is_max_length(text, limit)
                || context.add_error(
                    "maxLength",
                    schema_path,
                    instance_path,
                    json!({ "limit": limit_value(s, "maxLength") }),
                );
        }
        if let Some(limit) = number_keyword(s, "minLength") {
            string_result &= is_min_length(text, limit)
                || context.add_error(
                    "minLength",
                    schema_path,
                    instance_path,
                    json!({ "limit": limit_value(s, "minLength") }),
                );
        }
        if let Some(Value::String(pattern)) = keyword(s, "pattern") {
            string_result &= regexp_test(pattern, text)
                || context.add_error(
                    "pattern",
                    schema_path,
                    instance_path,
                    json!({ "pattern": pattern }),
                );
        }
        result &= string_result;
    }
    if let Some(number) = value.as_f64() {
        let mut number_result = true;
        if let Some(limit) = number_keyword(s, "exclusiveMaximum") {
            number_result &= number < limit
                || context.add_error(
                    "exclusiveMaximum",
                    schema_path,
                    instance_path,
                    json!({ "comparison": "<", "limit": limit_value(s, "exclusiveMaximum") }),
                );
        }
        if let Some(limit) = number_keyword(s, "exclusiveMinimum") {
            number_result &= number > limit
                || context.add_error(
                    "exclusiveMinimum",
                    schema_path,
                    instance_path,
                    json!({ "comparison": ">", "limit": limit_value(s, "exclusiveMinimum") }),
                );
        }
        if let Some(limit) = number_keyword(s, "maximum") {
            number_result &= number <= limit
                || context.add_error(
                    "maximum",
                    schema_path,
                    instance_path,
                    json!({ "comparison": "<=", "limit": limit_value(s, "maximum") }),
                );
        }
        if let Some(limit) = number_keyword(s, "minimum") {
            number_result &= number >= limit
                || context.add_error(
                    "minimum",
                    schema_path,
                    instance_path,
                    json!({ "comparison": ">=", "limit": limit_value(s, "minimum") }),
                );
        }
        if let Some(divisor) = number_keyword(s, "multipleOf") {
            number_result &= is_multiple_of(number, divisor)
                || context.add_error(
                    "multipleOf",
                    schema_path,
                    instance_path,
                    json!({ "multipleOf": limit_value(s, "multipleOf") }),
                );
        }
        result &= number_result;
    }
    if let Some(constant) = keyword(s, "const") {
        let is_const = if is_value_like(constant) {
            strict_equal(value, constant)
        } else {
            deep_equal(value, constant)
        };
        result &= is_const
            || context.add_error(
                "const",
                schema_path,
                instance_path,
                json!({ "allowedValue": constant }),
            );
    }
    if let Some(Value::Array(options)) = keyword(s, "enum") {
        let is_enum = options.iter().any(|option| {
            if is_value_like(option) {
                strict_equal(value, option)
            } else {
                deep_equal(value, option)
            }
        });
        result &= is_enum
            || context.add_error(
                "enum",
                schema_path,
                instance_path,
                json!({ "allowedValues": options }),
            );
    }
    if let Some(if_schema) = schema_keyword(s, "if") {
        result &= error_if(context, schema_path, instance_path, s, if_schema, value);
    }
    if let Some(not) = schema_keyword(s, "not") {
        result &= !check_schema(not, value)
            || context.add_error("not", schema_path, instance_path, json!({}));
    }
    if let Some(all_of) = schema_list_keyword(s, "allOf") {
        let mut failed = Vec::new();
        for (index, operand) in all_of.iter().enumerate() {
            let mut next = ErrorContext::default();
            if !error_schema(
                &mut next,
                &format!("{schema_path}/allOf/{index}"),
                instance_path,
                operand,
                value,
            ) {
                failed.push(next);
            }
        }
        let is_all_of = failed.is_empty();
        if !is_all_of {
            for failed in failed {
                context.add_errors(failed.errors);
            }
        }
        result &= is_all_of;
    }
    if let Some(any_of) = schema_list_keyword(s, "anyOf") {
        let mut failed = Vec::new();
        let mut passed = 0;
        for (index, operand) in any_of.iter().enumerate() {
            let mut next = ErrorContext::default();
            if error_schema(
                &mut next,
                &format!("{schema_path}/anyOf/{index}"),
                instance_path,
                operand,
                value,
            ) {
                passed += 1;
            } else {
                failed.push(next);
            }
        }
        let is_any_of = passed > 0;
        if !is_any_of {
            for failed in failed {
                context.add_errors(failed.errors);
            }
        }
        result &= is_any_of || context.add_error("anyOf", schema_path, instance_path, json!({}));
    }
    if let Some(one_of) = schema_list_keyword(s, "oneOf") {
        let mut failed = Vec::new();
        let mut passing = Vec::new();
        for (index, operand) in one_of.iter().enumerate() {
            let mut next = ErrorContext::default();
            if error_schema(
                &mut next,
                &format!("{schema_path}/oneOf/{index}"),
                instance_path,
                operand,
                value,
            ) {
                passing.push(index);
            } else {
                failed.push(next);
            }
        }
        let is_one_of = passing.len() == 1;
        if !is_one_of && passing.is_empty() {
            for failed in failed {
                context.add_errors(failed.errors);
            }
        }
        result &= is_one_of
            || context.add_error(
                "oneOf",
                schema_path,
                instance_path,
                json!({ "passingSchemas": passing }),
            );
    }
    result
}

/// The keyword's value as the schema holds it, for `params.limit`.
fn limit_value(schema: &Map<String, Value>, name: &str) -> Value {
    schema.get(name).cloned().unwrap_or(Value::Null)
}

/// `ErrorType` of type.mjs.
fn error_type(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    schema: &Map<String, Value>,
    value: &Value,
) -> bool {
    let type_value = &schema["type"];
    let is_type_name = |name: &str| match name {
        "object" => is_object_not_array(value),
        "array" => value.is_array(),
        "boolean" => value.is_boolean(),
        "integer" => value.as_f64().is_some_and(|number| number.fract() == 0.0),
        "number" => value.is_number(),
        "null" => value.is_null(),
        "string" => value.is_string(),
        // bigint, constructor, function, symbol: no JSON value has these types.
        "bigint" | "constructor" | "function" | "symbol" => false,
        // undefined and void: a JSON value is never undefined.
        "undefined" | "void" => false,
        _ => true,
    };
    let is_type = match type_value {
        Value::Array(names) => names.iter().filter_map(Value::as_str).any(is_type_name),
        Value::String(name) => is_type_name(name),
        _ => true,
    };
    is_type
        || context.add_error(
            "type",
            schema_path,
            instance_path,
            json!({ "type": type_value }),
        )
}

/// `ErrorRequired` of required.mjs: one error naming every missing property.
fn error_required(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    required: &[&str],
    object: &Map<String, Value>,
) -> bool {
    let missing: Vec<&str> = required
        .iter()
        .copied()
        .filter(|key| !has_property_key(object, key))
        .collect();
    missing.is_empty()
        || context.add_error(
            "required",
            schema_path,
            instance_path,
            json!({ "requiredProperties": missing }),
        )
}

/// `ErrorAdditionalProperties` of additionalProperties.mjs.
fn error_additional_properties(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    schema: &Map<String, Value>,
    additional: &Value,
    object: &Map<String, Value>,
) -> bool {
    let pattern = properties_pattern(schema);
    let mut additional_properties = Vec::new();
    for (key, value) in entries(object) {
        let next_schema_path = format!("{schema_path}/additionalProperties");
        let next_instance_path = format!("{instance_path}/{key}");
        let is_additional = regexp_test(&pattern, key)
            || error_schema(
                context,
                &next_schema_path,
                &next_instance_path,
                additional,
                value,
            );
        if !is_additional {
            additional_properties.push(key.clone());
        }
    }
    additional_properties.is_empty()
        || context.add_error(
            "additionalProperties",
            schema_path,
            instance_path,
            json!({ "additionalProperties": additional_properties }),
        )
}

/// `ErrorDependencies` of dependencies.mjs.
fn error_dependencies(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    dependencies: &Map<String, Value>,
    value: &Value,
    object: &Map<String, Value>,
) -> bool {
    let is_length = object.is_empty();
    let mut is_every = true;
    for (key, dependency) in entries(dependencies) {
        if !has_property_key(object, key) {
            continue;
        }
        is_every &= match dependency {
            // `schema.every(...)` stops at the first missing dependency.
            Value::Array(keys) => keys.iter().filter_map(Value::as_str).all(|dependency_key| {
                has_property_key(object, dependency_key)
                    || context.add_error(
                        "dependencies",
                        schema_path,
                        instance_path,
                        json!({ "property": key, "dependencies": keys }),
                    )
            }),
            schema => error_schema(
                context,
                &format!("{schema_path}/dependencies/{key}"),
                instance_path,
                schema,
                value,
            ),
        };
    }
    is_length || is_every
}

/// `ErrorDependentRequired` of dependentRequired.mjs.
fn error_dependent_required(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    dependent_required: &Map<String, Value>,
    object: &Map<String, Value>,
) -> bool {
    let is_length = object.is_empty();
    let mut is_every = true;
    for (key, keys) in entries(dependent_required) {
        if !has_property_key(object, key) {
            continue;
        }
        let list = keys.as_array().map(Vec::as_slice).unwrap_or_default();
        for dependency in list.iter().filter_map(Value::as_str) {
            is_every &= has_property_key(object, dependency)
                || context.add_error(
                    "dependentRequired",
                    schema_path,
                    instance_path,
                    json!({ "property": key, "dependencies": keys }),
                );
        }
    }
    is_length || is_every
}

/// `ErrorPatternProperties` of patternProperties.mjs.
fn error_pattern_properties(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    pattern_properties: &Map<String, Value>,
    object: &Map<String, Value>,
) -> bool {
    let mut result = true;
    for (pattern, schema) in entries(pattern_properties) {
        let next_schema_path = format!("{schema_path}/patternProperties/{pattern}");
        for (key, value) in entries(object) {
            let next_instance_path = format!("{instance_path}/{key}");
            result &= !regexp_test(pattern, key)
                || error_schema(
                    context,
                    &next_schema_path,
                    &next_instance_path,
                    schema,
                    value,
                );
        }
    }
    result
}

/// `ErrorProperties` of properties.mjs.
fn error_properties(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    properties: &Map<String, Value>,
    object: &Map<String, Value>,
) -> bool {
    let mut result = true;
    for (key, schema) in entries(properties) {
        let Some(value) = object.get(key.as_str()) else {
            continue;
        };
        let next_schema_path = format!("{schema_path}/properties/{key}");
        let next_instance_path = format!("{instance_path}/{key}");
        result &= error_schema(
            context,
            &next_schema_path,
            &next_instance_path,
            schema,
            value,
        );
    }
    result
}

/// `ErrorPropertyNames` of propertyNames.mjs.
fn error_property_names(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    property_names: &Value,
    object: &Map<String, Value>,
) -> bool {
    let mut invalid = Vec::new();
    for (key, _) in entries(object) {
        let next_instance_path = format!("{instance_path}/{key}");
        let next_schema_path = format!("{schema_path}/propertyNames");
        if !error_schema(
            context,
            &next_schema_path,
            &next_instance_path,
            property_names,
            &Value::String(key.clone()),
        ) {
            invalid.push(key.clone());
        }
    }
    invalid.is_empty()
        || context.add_error(
            "propertyNames",
            schema_path,
            instance_path,
            json!({ "propertyNames": invalid }),
        )
}

/// `ErrorItems` of items.mjs.
fn error_items(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    schema: &Map<String, Value>,
    items_schema: &Value,
    items: &[Value],
) -> bool {
    let mut result = true;
    match items_schema {
        Value::Array(sized) => {
            for (index, item_schema) in sized.iter().enumerate() {
                if items.len() <= index {
                    continue;
                }
                result &= error_schema(
                    context,
                    &format!("{schema_path}/items/{index}"),
                    &format!("{instance_path}/{index}"),
                    item_schema,
                    &items[index],
                );
            }
        }
        item_schema => {
            let offset = schema_list_keyword(schema, "prefixItems").map_or(0, Vec::len);
            for (index, item) in items.iter().enumerate().skip(offset) {
                result &= error_schema(
                    context,
                    &format!("{schema_path}/items"),
                    &format!("{instance_path}/{index}"),
                    item_schema,
                    item,
                );
            }
        }
    }
    result
}

/// `ErrorUniqueItems` of uniqueItems.mjs. TypeBox compares items by hash; this compares them as `IsDeepEqual` does.
fn error_unique_items(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    unique: bool,
    items: &[Value],
) -> bool {
    if !unique {
        return true;
    }
    // Items are the same when their `Hashing.Hash` is: an object's `constructor` member does not count.
    let mut seen = std::collections::HashSet::new();
    let mut duplicate_items = Vec::new();
    for (index, item) in items.iter().enumerate() {
        if !seen.insert(hash(item)) {
            duplicate_items.push(index);
        }
    }
    duplicate_items.is_empty()
        || context.add_error(
            "uniqueItems",
            schema_path,
            instance_path,
            json!({ "duplicateItems": duplicate_items }),
        )
}

/// `Hashing.Hash` of system/hashing/hash.mjs for a JSON value: FNV-1a 64 over a type marker per value, a number's
/// little-endian f64 bytes, a string's UTF-8 bytes, an array's items, and an object's keys (sorted by UTF-16 code
/// units, without `constructor`) each followed by its value.
fn hash(value: &Value) -> u64 {
    const ARRAY: u8 = 0;
    const BOOLEAN: u8 = 2;
    const NULL: u8 = 6;
    const NUMBER: u8 = 7;
    const OBJECT: u8 = 8;
    const STRING: u8 = 10;
    fn op(state: &mut u64, byte: u8) {
        *state ^= u64::from(byte);
        *state = state.wrapping_mul(1_099_511_628_211);
    }
    fn string(state: &mut u64, text: &str) {
        op(state, STRING);
        text.bytes().for_each(|byte| op(state, byte));
    }
    fn walk(state: &mut u64, value: &Value) {
        match value {
            Value::Null => op(state, NULL),
            Value::Bool(b) => {
                op(state, BOOLEAN);
                op(state, u8::from(*b));
            }
            Value::Number(n) => {
                op(state, NUMBER);
                let n = n.as_f64().unwrap_or(f64::NAN);
                n.to_le_bytes().into_iter().for_each(|byte| op(state, byte));
            }
            Value::String(text) => string(state, text),
            Value::Array(items) => {
                op(state, ARRAY);
                grow(|| items.iter().for_each(|item| walk(state, item)));
            }
            Value::Object(members) => {
                op(state, OBJECT);
                let mut keys: Vec<&String> =
                    members.keys().filter(|key| *key != "constructor").collect();
                keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
                grow(|| {
                    for key in keys {
                        string(state, key);
                        walk(state, &members[key]);
                    }
                });
            }
        }
    }
    let mut state = 14_695_981_039_346_656_037;
    walk(&mut state, value);
    state
}

/// `ErrorIf` of if.mjs.
fn error_if(
    context: &mut ErrorContext,
    schema_path: &str,
    instance_path: &str,
    schema: &Map<String, Value>,
    if_schema: &Value,
    value: &Value,
) -> bool {
    let then_schema = schema_keyword(schema, "then").unwrap_or(&Value::Bool(true));
    let else_schema = schema_keyword(schema, "else").unwrap_or(&Value::Bool(true));
    let mut true_context = ErrorContext::default();
    if error_schema(
        &mut true_context,
        &format!("{schema_path}/if"),
        instance_path,
        if_schema,
        value,
    ) {
        error_schema(
            &mut true_context,
            &format!("{schema_path}/then"),
            instance_path,
            then_schema,
            value,
        ) || context.add_error(
            "if",
            schema_path,
            instance_path,
            json!({ "failingKeyword": "then" }),
        )
    } else {
        error_schema(
            context,
            &format!("{schema_path}/else"),
            instance_path,
            else_schema,
            value,
        ) || context.add_error(
            "if",
            schema_path,
            instance_path,
            json!({ "failingKeyword": "else" }),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(schema: &Value, value: &Value) -> Vec<String> {
        errors(schema, value)
            .into_iter()
            .map(|error| {
                format!(
                    "{} {}: {}",
                    error.instance_path, error.keyword, error.message
                )
            })
            .collect()
    }

    #[test]
    fn reports_every_missing_property_in_one_required_error() {
        let schema = json!({
            "type": "object",
            "properties": { "a": { "type": "string" }, "b": { "type": "number", "exclusiveMinimum": 0 } },
            "required": ["a", "b", "c"]
        });
        assert_eq!(
            lines(&schema, &json!({ "b": 0 })),
            [
                " required: must have required properties a, c",
                "/b exclusiveMinimum: must be > 0"
            ]
        );
        assert!(errors(&schema, &json!({ "a": "x", "b": 1, "c": null })).is_empty());
    }

    #[test]
    fn reports_type_and_const_and_any_of_branches() {
        let schema = json!({ "const": "radius", "type": "string" });
        assert_eq!(
            lines(&schema, &json!(5)),
            [" type: must be string", " const: must be equal to constant"]
        );
        let schema = json!({ "anyOf": [{ "type": "string" }, { "type": "number", "minimum": 1 }] });
        assert_eq!(
            lines(&schema, &json!(0)),
            [
                " type: must be string",
                " minimum: must be >= 1",
                " anyOf: must match a schema in anyOf"
            ]
        );
        assert_eq!(
            lines(&json!({ "type": ["string", "null"] }), &json!(1)),
            [" type: must be either string or null"]
        );
    }

    #[test]
    fn stops_at_eight_errors() {
        let schema = json!({ "type": "array", "items": { "type": "string" } });
        assert_eq!(
            errors(&schema, &json!([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])).len(),
            MAX_ERRORS
        );
    }

    /// TypeBox's `Errors(schema, value)` at the pin, as `[keyword, schemaPath, instancePath, params, message]`.
    fn upstream(schema: &Value, value: &Value) -> Vec<Value> {
        let errors = pi_oracle::Oracle::shared()
            .call("typebox/value", "Errors", &[schema.clone(), value.clone()])
            .expect("the oracle runs TypeBox");
        errors
            .as_array()
            .expect("an error list")
            .iter()
            .map(|error| {
                json!([
                    error["keyword"],
                    error["schemaPath"],
                    error["instancePath"],
                    error["params"],
                    error["message"]
                ])
            })
            .collect()
    }

    fn rust(schema: &Value, value: &Value) -> Vec<Value> {
        errors(schema, value)
            .into_iter()
            .map(|error| {
                json!([
                    error.keyword,
                    error.schema_path,
                    error.instance_path,
                    error.params,
                    error.message
                ])
            })
            .collect()
    }

    #[test]
    fn errors_match_typebox() {
        let cases = [
            (
                json!({ "type": "object", "properties": { "a": { "type": "string" } }, "required": ["a", "b"] }),
                json!({ "a": 1 }),
            ),
            (json!({ "type": "object", "required": ["x"] }), json!([])),
            (json!({ "type": ["string", "null"] }), json!(1)),
            (json!({ "type": "integer" }), json!(1.5)),
            (json!({ "const": { "a": [1] } }), json!({ "a": [2] })),
            (json!({ "enum": ["a", 1, null] }), json!("b")),
            (
                json!({ "type": "string", "minLength": 2, "maxLength": 3, "pattern": "^a" }),
                json!("b"),
            ),
            (
                json!({ "type": "string", "maxLength": 1 }),
                json!("e\u{301}x"),
            ),
            (
                json!({ "type": "string", "minLength": 2 }),
                json!("e\u{301}"),
            ),
            (
                json!({ "type": "number", "minimum": 1, "maximum": 0, "exclusiveMinimum": 2, "exclusiveMaximum": -1, "multipleOf": 0.3 }),
                json!(1.5),
            ),
            (
                json!({ "anyOf": [{ "type": "string" }, { "type": "object", "required": ["a"] }] }),
                json!({}),
            ),
            (
                json!({ "oneOf": [{ "type": "number" }, { "minimum": 0 }] }),
                json!(1),
            ),
            (
                json!({ "oneOf": [{ "type": "string" }, { "type": "boolean" }] }),
                json!(1),
            ),
            (
                json!({ "allOf": [{ "type": "number" }, { "minimum": 5 }] }),
                json!(1),
            ),
            (json!({ "not": { "type": "number" } }), json!(1)),
            (
                json!({ "if": { "type": "number" }, "then": { "minimum": 5 }, "else": { "type": "string" } }),
                json!(1),
            ),
            (
                json!({ "if": { "type": "number" }, "then": { "minimum": 5 }, "else": { "type": "string" } }),
                json!(true),
            ),
            (
                json!({ "properties": { "a": {} }, "patternProperties": { "^x": { "type": "number" } }, "additionalProperties": false }),
                json!({ "a": 1, "xa": "s", "b": 2, "c": 3 }),
            ),
            (
                json!({ "additionalProperties": { "type": "string" } }),
                json!({ "a": 1, "10": 2, "2": 3 }),
            ),
            (
                json!({ "dependencies": { "a": ["b", "c"], "d": { "required": ["e"] } } }),
                json!({ "a": 1, "d": 2 }),
            ),
            (
                json!({ "dependentRequired": { "a": ["b", "c"] } }),
                json!({ "a": 1 }),
            ),
            (
                json!({ "dependentSchemas": { "a": { "required": ["z"] } } }),
                json!({ "a": 1 }),
            ),
            (
                json!({ "propertyNames": { "minLength": 2 } }),
                json!({ "a": 1, "bb": 2, "c": 3 }),
            ),
            (
                json!({ "minProperties": 2, "maxProperties": 0 }),
                json!({ "a": 1 }),
            ),
            (
                json!({ "type": "array", "minItems": 3, "maxItems": 0, "uniqueItems": true, "items": { "type": "number" } }),
                json!([1, 1, "x"]),
            ),
            (json!({ "contains": { "type": "string" } }), json!([1, 2])),
            (
                json!({ "contains": { "type": "string" }, "minContains": 2, "maxContains": 0 }),
                json!(["a"]),
            ),
            (
                json!({ "prefixItems": [{ "type": "string" }, { "type": "number" }], "items": { "type": "boolean" } }),
                json!([1, "a", 3]),
            ),
            (
                json!({ "items": [{ "type": "string" }], "additionalItems": { "type": "number" } }),
                json!([1, "a", "b"]),
            ),
            (
                json!({ "type": "array", "items": { "type": "string" } }),
                json!([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
            ),
            (json!(false), json!(1)),
            (json!({ "properties": { "a": false } }), json!({ "a": 1 })),
        ];
        for (schema, value) in cases {
            assert_eq!(
                rust(&schema, &value),
                upstream(&schema, &value),
                "schema: {schema}, value: {value}"
            );
        }
    }

    #[test]
    fn counts_min_length_in_graphemes() {
        assert!(is_min_length("e\u{301}", 1.0));
        assert!(!is_min_length("e\u{301}", 2.0));
        assert!(is_max_length("e\u{301}", 1.0));
        assert!(!is_min_length("", 1.0));
    }
}
